package main

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestV252_P01_ColdRollupTailConcurrentReadAndPrune(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "v252_p01_cold_tail.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	now := time.Now()
	const totalSids = 64
	baseTs := now.Add(-48 * time.Hour).Unix()
	cutoffSec := now.Add(-24 * time.Hour).Unix()
	gwSids := make(map[string]bool, totalSids)

	for i := 0; i < totalSids; i++ {
		sid := fmt.Sprintf("c2520000-0000-4000-8000-%012d", i+1)
		gwSids[sid] = true
		stepTs := baseTs + int64(i)*10
		if _, err := st.persistUsageBatch(sid, cursorMeta{lastStepIdx: 1}, []ParsedModelStep{
			{
				SessionID: sid,
				StepIdx:   1,
				TsSec:     stepTs,
				ModelID:   "gemini-4-neon",
				RawIn:     1000,
				RawCr:     200,
				OutTok:    100,
			},
		}); err != nil {
			t.Fatalf("persistUsageBatch(%s): %v", sid, err)
		}
	}

	agg, initialTail, _, ok := st.QueryColdWindowRollup(gwSids, cutoffSec)
	if !ok || agg.StepsCount != totalSids || len(initialTail) != totalSids {
		t.Fatalf("unexpected initial cold rollup: ok=%v steps=%d tailLen=%d", ok, agg.StepsCount, len(initialTail))
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	const readers = 8
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for !stop.Load() {
				// Iterate both the initial published snapshot and freshly fetched cached snapshots without holding coldMu.
				sum := 0
				for sid, step := range initialTail {
					if sid != "" && step.TsSec > 0 {
						sum++
					}
				}
				_, tail, _, okQ := st.QueryColdWindowRollup(gwSids, cutoffSec)
				if okQ {
					for sid, step := range tail {
						if sid != "" && step.TsSec > 0 {
							sum++
						}
					}
				}
				_ = sum
			}
		}(r)
	}

	// Progressively advance rollingFloorSec so every iteration prunes entries from coldRollupTail.
	for i := 0; i < totalSids; i++ {
		floor := baseTs + int64(i)*10 + 1
		st.pruneColdRollupTailLocked(st.db, floor)
		time.Sleep(100 * time.Microsecond)
	}
	stop.Store(true)
	wg.Wait()

	st.coldMu.Lock()
	remaining := len(st.coldRollupTail)
	st.coldMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected all stale entries pruned from coldRollupTail, remaining=%d", remaining)
	}
}

func TestV252_P110_AsyncSnapshotPreservesCodecKeyAfterPrune(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "v252_p110_codec_prune.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	const (
		convKey   = "sid:v252-codec-prune:u:1"
		sid       = "a2520000-0000-4000-8000-000000000001"
		tenantKey = "tk-v252-tenant-01"
		codecKey  = "ck-v252-workspace-secret-01"
	)

	s := NewAcpProjectSession(convKey, dir, "sys prompt v252")
	s.Store = st
	s.SessionID = sid
	s.TenantKey = tenantKey
	s.CodecKey = codecKey
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.MessageCount = 2
	s.LastUsedAt = time.Now()

	snap, ok := captureSessionSnapshotForStore(s, st)
	if !ok {
		t.Fatal("captureSessionSnapshotForStore returned ok=false")
	}

	// Hold st.mu so the async flusher cannot commit until after PruneCommittedSessionKey runs.
	st.mu.Lock()
	st.UpsertSessionSnapshotAsync(snap)
	st.PruneCommittedSessionKey(convKey)
	st.mu.Unlock()

	st.Flush()

	if gotCK := st.LookupSessionCodecKey(convKey); gotCK != codecKey {
		t.Fatalf("LookupSessionCodecKey after async flush+prune mismatch: got=%q want=%q", gotCK, codecKey)
	}

	restored := st.RestoreSingleSession(convKey)
	if restored == nil {
		t.Fatal("RestoreSingleSession returned nil")
	}
	if restored.CodecKey != codecKey {
		t.Fatalf("restored CodecKey lost after PruneCommittedSessionKey before async flush: got=%q want=%q (tenantKey=%q)", restored.CodecKey, codecKey, restored.TenantKey)
	}
	if restored.TenantKey != tenantKey {
		t.Fatalf("restored TenantKey mismatch: got=%q want=%q", restored.TenantKey, tenantKey)
	}
}

func TestV252_P110_ClearCleanedConversationSidsBlocksStaleResurrection(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "v252_p110_clear_stale.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	const (
		convKey = "sid:v252-clear-stale:u:1"
		oldSid  = "a2520000-0000-4000-8000-000000000002"
		newSid  = "a2520000-0000-4000-8000-000000000003"
	)

	tools := []ToolDef{
		{Name: "read_file", Description: "Read a file", Parameters: map[string]any{"type": "object"}},
		{Name: "write_file", Description: "Write a file", Parameters: map[string]any{"type": "object"}},
	}

	s := NewAcpProjectSession(convKey, dir, "sys prompt clear stale")
	s.Store = st
	s.SessionID = oldSid
	s.TenantKey = "tk-v252-clear"
	s.CodecKey = "ck-v252-clear"
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.InitialToolsCatalog = tools
	s.ToolsCatalog = tools
	s.ToolFingerprint = toolCatalogFingerprint(tools)
	s.MessageCount = 2
	s.LastUsedAt = time.Now()

	// Turn 1: full commit establishes committedBlobGen and committedSnapSeq.
	st.UpsertSession(s)

	// Turn 2: capture a hot snapshot (empty InitToolsJSON) BEFORE ClearCleanedConversationSids runs.
	s.mu.Lock()
	s.MessageCount = 4
	s.LastUsedAt = time.Now().Add(time.Second)
	s.mu.Unlock()
	staleHotSnap, ok := captureSessionSnapshotForStore(s, st)
	if !ok {
		t.Fatal("captureSessionSnapshotForStore(staleHotSnap) returned ok=false")
	}
	if staleHotSnap.InitToolsJSON != "" {
		t.Fatalf("expected committed hot snapshot to omit InitToolsJSON, got len=%d", len(staleHotSnap.InitToolsJSON))
	}
	if staleHotSnap.SnapSeq == 0 {
		t.Fatal("expected non-zero SnapSeq on staleHotSnap")
	}

	// Evict/clean oldSid from SQLite.
	if err := st.ClearCleanedConversationSids([]string{oldSid}); err != nil {
		t.Fatalf("ClearCleanedConversationSids failed: %v", err)
	}

	// Attempt to resurrect oldSid via both async and sync stale hot snapshot writes.
	st.UpsertSessionSnapshotAsync(staleHotSnap)
	st.Flush()
	st.UpsertSessionSnapshot(staleHotSnap)

	var dbSid, dbInitTools, dbInitToolsCAS string
	var hotCnt int
	st.mu.Lock()
	_ = st.db.QueryRow(`SELECT agy_session_id, init_tools_json, init_tools_cas FROM conversations WHERE conv_key = ?`, convKey).Scan(&dbSid, &dbInitTools, &dbInitToolsCAS)
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM conversation_hot WHERE conv_key = ?`, convKey).Scan(&hotCnt)
	st.mu.Unlock()

	if dbSid != "" || hotCnt != 0 {
		t.Fatalf("stale hot snapshot resurrected cleaned session: dbSid=%q hotCnt=%d initToolsLen=%d cas=%q", dbSid, hotCnt, len(dbInitTools), dbInitToolsCAS)
	}

	// Verify a genuinely newer snapshot captured AFTER ClearCleanedConversationSids is still accepted.
	s.mu.Lock()
	s.SessionID = newSid
	s.MessageCount = 6
	s.LastUsedAt = time.Now().Add(2 * time.Second)
	s.mu.Unlock()
	freshSnap, ok := captureSessionSnapshotForStore(s, st)
	if !ok {
		t.Fatal("captureSessionSnapshotForStore(freshSnap) returned ok=false")
	}
	if freshSnap.InitToolsJSON == "" {
		t.Fatal("expected fresh snapshot after clear to re-include InitToolsJSON")
	}
	st.UpsertSessionSnapshot(freshSnap)

	restored := st.RestoreSingleSession(convKey)
	if restored == nil || restored.HibernatedSessionID != newSid || len(restored.InitialToolsCatalog) != len(tools) {
		t.Fatalf("expected post-clear fresh session to persist and restore cleanly: %+v", restored)
	}
}
