package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agy-acp-gateway-go/internal/acp"
	gwcfg "agy-acp-gateway-go/internal/config"
)

type w2BlockingCloseEngine struct {
	*mockAcpEngine
	closeGate    chan struct{}
	closeStarted chan struct{}
	closeOnce    sync.Once
	closeErr     error
	cancelCalls  atomic.Int32
	closeCalls   atomic.Int32
	resumeCalls  atomic.Int32
	promptCalls  atomic.Int32
	orderMu      sync.Mutex
	orderEvents  []string
}

func newW2BlockingCloseEngine() *w2BlockingCloseEngine {
	return &w2BlockingCloseEngine{
		mockAcpEngine: newMockAcpEngine(),
		closeGate:     make(chan struct{}),
		closeStarted:  make(chan struct{}),
	}
}

func (e *w2BlockingCloseEngine) recordEvent(ev string) {
	e.orderMu.Lock()
	e.orderEvents = append(e.orderEvents, ev)
	e.orderMu.Unlock()
}

func (e *w2BlockingCloseEngine) CancelSession(sid string) {
	e.cancelCalls.Add(1)
	e.recordEvent("cancel:" + sid)
	e.mockAcpEngine.CancelSession(sid)
}

func (e *w2BlockingCloseEngine) CloseSession(sid string) error {
	e.closeCalls.Add(1)
	e.recordEvent("close_begin:" + sid)
	e.closeOnce.Do(func() { close(e.closeStarted) })
	<-e.closeGate
	e.recordEvent("close_end:" + sid)
	if e.closeErr != nil {
		return e.closeErr
	}
	return e.mockAcpEngine.CloseSession(sid)
}

func (e *w2BlockingCloseEngine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	switch method {
	case "session/resume", "session/load":
		e.resumeCalls.Add(1)
		pm, _ := params.(map[string]any)
		sid, _ := pm["sessionId"].(string)
		e.recordEvent("resume:" + sid)
		return json.RawMessage(`{"configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"low"},{"value":"medium"},{"value":"high"}]}]}`), nil
	case "session/prompt":
		e.promptCalls.Add(1)
		pm, _ := params.(map[string]any)
		sid, _ := pm["sessionId"].(string)
		e.mockAcpEngine.mu.Lock()
		lst := e.mockAcpEngine.listeners[sid]
		e.mockAcpEngine.mu.Unlock()
		if lst != nil {
			lst.HandleSessionUpdate(map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": "w2-ok"},
			})
		}
		return json.RawMessage(`{"stopReason":"end_turn"}`), nil
	}
	return e.mockAcpEngine.RPC(method, params, timeout)
}

type w2SecretStoreStub struct {
	*StateStore
	ready  bool
	secret string
}

func (s *w2SecretStoreStub) IsReady() bool { return s.ready }

func (s *w2SecretStoreStub) GetOrCreateAccountCodecSecret() string { return s.secret }

type w2SecretErrStoreStub struct {
	*StateStore
	ready  bool
	secret string
}

func (s *w2SecretErrStoreStub) IsReady() bool { return s.ready }

func (s *w2SecretErrStoreStub) GetOrCreateAccountCodecSecret() (string, error) { return s.secret, nil }

func seedW2SessionSQLiteDB(t *testing.T, dir, sid string, stepIndices []int, genIndices []int) string {
	t.Helper()
	dbPath := filepath.Join(dir, sid+".db")
	wdb, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open temp sqlite: %v", err)
	}
	defer wdb.Close()
	if _, err := wdb.Exec(`
		CREATE TABLE IF NOT EXISTS steps (
			idx INTEGER PRIMARY KEY,
			step_type INTEGER,
			data BLOB
		);
		CREATE TABLE IF NOT EXISTS gen_metadata (
			idx INTEGER PRIMARY KEY,
			metadata BLOB
		);
	`); err != nil {
		t.Fatalf("create tables: %v", err)
	}
	for _, idx := range stepIndices {
		if _, err := wdb.Exec(
			`INSERT OR REPLACE INTO steps(idx, step_type, data) VALUES (?, 15, x'00')`,
			idx,
		); err != nil {
			t.Fatalf("insert step %d: %v", idx, err)
		}
	}
	for _, idx := range genIndices {
		if _, err := wdb.Exec(
			`INSERT OR REPLACE INTO gen_metadata(idx, metadata) VALUES (?, x'00')`,
			idx,
		); err != nil {
			t.Fatalf("insert gen_metadata %d: %v", idx, err)
		}
	}
	return dbPath
}

func TestW204_ImmediateHibernateAsyncClose(t *testing.T) {
	t.Run("idle_eviction_transitions_immediately_and_serializes_same_session_wake", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("AGY_CONV_DIR", tmp)
		initConfig()
		t.Cleanup(initConfig)

		sid := "00000000-0000-4000-8000-000000020401"
		seedW2SessionSQLiteDB(t, tmp, sid, []int{1}, []int{0})

		eng := newW2BlockingCloseEngine()
		s := NewAcpProjectSession("sid:w204-async-idle", "/workspace/repo-a", "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.MessageCount = 2
		s.LastSeenDbStepIdx = 1
		s.LastSeenGenMetaIdx = 0
		s.ModelID = "gemini-4-hydrogen"
		s.syncPhaseLocked()

		var gaugeMu sync.Mutex
		var lastGauge sessionGaugeContrib
		s.onGaugeChange = func(_ *AcpProjectSession, c sessionGaugeContrib, _ uint64) {
			gaugeMu.Lock()
			lastGauge = c
			gaugeMu.Unlock()
		}

		if db := s.getReadOnlySessionDB(sid); db == nil {
			t.Fatal("expected roDB to open before async hibernate")
		}

		var queuedEng acp.Engine
		var queuedSid string
		var queuedRun func()
		t0 := time.Now()
		ok := hibernateWorkerAsyncClose(s, "lru_cap_12", func(e acp.Engine, id string, runClose func()) {
			queuedEng = e
			queuedSid = id
			queuedRun = runClose
		})
		elapsed := time.Since(t0)
		if !ok {
			t.Fatal("expected hibernateWorkerAsyncClose to return true")
		}
		if elapsed > 200*time.Millisecond {
			t.Fatalf("expected immediate return without waiting on CloseSession, took %v", elapsed)
		}
		if queuedEng != eng || queuedSid != sid || queuedRun == nil {
			t.Fatalf("expected async close callback with (eng, %q, runClose), got (%T, %q, nil=%v)", sid, queuedEng, queuedSid, queuedRun == nil)
		}
		if eng.closeCalls.Load() != 0 {
			t.Fatalf("CloseSession must not run synchronously before queue executes runClose, got %d", eng.closeCalls.Load())
		}

		// Session state, phase, gauges, and roDB must be updated IMMEDIATELY.
		s.mu.Lock()
		gotSid := s.SessionID
		gotHib := s.HibernatedSessionID
		occupied := s.isEngineSlotOccupiedLocked()
		s.mu.Unlock()
		if gotSid != "" || gotHib != sid || s.Phase() != PhaseHibernated || occupied {
			t.Fatalf("expected immediate hibernated state (sid=%q hib=%q phase=%q occupied=%v)", gotSid, gotHib, s.Phase(), occupied)
		}
		gaugeMu.Lock()
		g := lastGauge
		gaugeMu.Unlock()
		if g.live != 0 || g.hib != 1 {
			t.Fatalf("expected gauge contrib {live:0 hib:1}, got %+v", g)
		}
		s.roDBMu.RLock()
		roAfter := s.roDB
		s.roDBMu.RUnlock()
		if roAfter != nil {
			t.Fatal("expected s.roDB to be closed immediately on async hibernate")
		}

		// Start the async close worker (which blocks on eng.closeGate), and simultaneously try
		// waking the SAME session via ensureBooted: ensureBooted MUST wait for CloseSession to finish
		// before issuing session/resume.
		go queuedRun()
		<-eng.closeStarted

		wakeDone := make(chan error, 1)
		go func() {
			wakeDone <- s.ensureBooted(nil, "medium")
		}()

		select {
		case err := <-wakeDone:
			t.Fatalf("ensureBooted woke before async CloseSession completed (err=%v)", err)
		case <-time.After(40 * time.Millisecond):
		}

		close(eng.closeGate)
		if err := <-wakeDone; err != nil {
			t.Fatalf("ensureBooted after async close failed: %v", err)
		}

		eng.orderMu.Lock()
		events := append([]string(nil), eng.orderEvents...)
		eng.orderMu.Unlock()
		closeEndIdx, resumeIdx := -1, -1
		for i, ev := range events {
			if ev == "close_end:"+sid {
				closeEndIdx = i
			}
			if ev == "resume:"+sid {
				resumeIdx = i
			}
		}
		if closeEndIdx < 0 || resumeIdx < 0 || closeEndIdx >= resumeIdx {
			t.Fatalf("expected close_end before resume, got events=%v", events)
		}
	})

	t.Run("parked_async_eviction_defers_mcp_result_reply_until_after_close", func(t *testing.T) {
		eng := newW2BlockingCloseEngine()
		sid := "00000000-0000-4000-8000-000000020402"
		s := NewAcpProjectSession("sid:w204-async-parked", "/workspace/repo-a", "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.MessageCount = 3
		s.PromptInFlight = true
		resCh := make(chan map[string]any, 1)
		s.ParkedCalls["call_1"] = &ParkedMcpCall{
			Call:       ToolCallItem{ID: "call_1", Name: "Bash", Input: map[string]any{"command": "echo hi"}},
			ResultChan: resCh,
		}
		s.syncPhaseLocked()

		var runClose func()
		if !s.HibernateIfSessionAsync(sid, "compaction_pending_preempt", func(_ acp.Engine, _ string, fn func()) {
			runClose = fn
		}) {
			t.Fatal("expected HibernateIfSessionAsync to succeed")
		}
		if s.Phase() != PhaseHibernated || s.HibernatedSessionID != sid || !s.HibernatedParkedCallIDs["call_1"] {
			t.Fatalf("expected immediate hibernated parked metadata, phase=%q hib=%q parked=%v", s.Phase(), s.HibernatedSessionID, s.HibernatedParkedCallIDs)
		}

		go runClose()
		<-eng.closeStarted

		// ResultChan must NOT receive "Session hibernated." before CloseSession returns.
		select {
		case msg := <-resCh:
			t.Fatalf("ResultChan notified before CloseSession completed: %v", msg)
		case <-time.After(30 * time.Millisecond):
		}

		close(eng.closeGate)
		select {
		case msg := <-resCh:
			if isErr, _ := msg["isError"].(bool); !isErr {
				t.Fatalf("expected isError=true on parked cancel reply, got %v", msg)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for parked ResultChan reply after CloseSession")
		}
		if eng.cancelCalls.Load() != 1 || eng.closeCalls.Load() != 1 {
			t.Fatalf("expected 1 cancel + 1 close, got cancel=%d close=%d", eng.cancelCalls.Load(), eng.closeCalls.Load())
		}
	})
}

func TestW204_DeferredResumeRoDBOpen(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("AGY_CONV_DIR", tmp)
	initConfig()
	t.Cleanup(initConfig)

	t.Run("skips_roDB_open_when_both_watermarks_known", func(t *testing.T) {
		sid := "00000000-0000-4000-8000-000000020410"
		seedW2SessionSQLiteDB(t, tmp, sid, []int{1, 5, 9}, []int{0, 1, 2})

		eng := newW2BlockingCloseEngine()
		close(eng.closeGate)
		s := NewAcpProjectSession("sid:w204-deferred-rodb", "/workspace/repo-a", "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.HibernatedSessionID = sid
		s.MessageCount = 4
		s.ModelID = "gemini-4-hydrogen"
		s.LastSeenDbStepIdx = 5
		s.LastSeenGenMetaIdx = 2
		s.LastPlannerBatchIdx = 2
		s.LastPlannerBatchNextPos = 3
		s.LastPlannerBatchTotal = 7

		if err := s.reloadHibernatedSession(sid, nil, "medium"); err != nil {
			t.Fatalf("reloadHibernatedSession failed: %v", err)
		}

		s.roDBMu.RLock()
		ro := s.roDB
		s.roDBMu.RUnlock()
		if ro != nil {
			t.Fatal("expected s.roDB to remain nil (deferred) when LastSeenDbStepIdx >= 0 && LastSeenGenMetaIdx >= 0")
		}
		s.mu.Lock()
		gotDbIdx := s.LastSeenDbStepIdx
		gotGenIdx := s.LastSeenGenMetaIdx
		gotBatchIdx := s.LastPlannerBatchIdx
		gotNext := s.LastPlannerBatchNextPos
		gotTotal := s.LastPlannerBatchTotal
		s.mu.Unlock()
		if gotDbIdx != 5 || gotGenIdx != 2 {
			t.Fatalf("expected existing watermarks preserved (5, 2), got (%d, %d)", gotDbIdx, gotGenIdx)
		}
		if gotBatchIdx != 5 || gotNext != 0 || gotTotal != 0 {
			t.Fatalf("expected planner cursor floored to 5 and reset to (0,0), got (%d, %d, %d)", gotBatchIdx, gotNext, gotTotal)
		}
	})

	t.Run("reads_watermarks_when_missing", func(t *testing.T) {
		sid := "00000000-0000-4000-8000-000000020411"
		seedW2SessionSQLiteDB(t, tmp, sid, []int{2, 8}, []int{0, 4})

		eng := newW2BlockingCloseEngine()
		close(eng.closeGate)
		s := NewAcpProjectSession("sid:w204-missing-wm", "/workspace/repo-a", "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.HibernatedSessionID = sid
		s.MessageCount = 2
		s.ModelID = "gemini-4-hydrogen"
		s.LastSeenDbStepIdx = -1
		s.LastSeenGenMetaIdx = -1
		defer s.closeReadOnlyDB()

		if err := s.reloadHibernatedSession(sid, nil, "medium"); err != nil {
			t.Fatalf("reloadHibernatedSession failed: %v", err)
		}
		s.mu.Lock()
		gotDbIdx := s.LastSeenDbStepIdx
		gotGenIdx := s.LastSeenGenMetaIdx
		gotBatchIdx := s.LastPlannerBatchIdx
		s.mu.Unlock()
		if gotDbIdx != 8 || gotGenIdx != 4 || gotBatchIdx != 8 {
			t.Fatalf("expected watermarks hydrated from SQLite (8, 4, 8), got (%d, %d, %d)", gotDbIdx, gotGenIdx, gotBatchIdx)
		}
	})
}

func TestW206_WorkspaceDeterministicCodecKey(t *testing.T) {
	t.Run("same_workspace_and_client_share_CodecKey_with_distinct_TenantKeys", func(t *testing.T) {
		st := &w2SecretStoreStub{StateStore: &StateStore{}, ready: true, secret: "acct-codec-secret-hex-0123456789"}

		s1 := NewAcpProjectSessionWithStore("sid:w206-1", "/workspace/my-project/", "sys", "client-a", st)
		s2 := NewAcpProjectSessionWithStore("sid:w206-2", "/workspace/my-project/./", "sys", "client-a", st)
		sOtherClient := NewAcpProjectSessionWithStore("sid:w206-3", "/workspace/my-project", "sys", "client-b", st)
		sOtherRepo := NewAcpProjectSessionWithStore("sid:w206-4", "/workspace/other-project", "sys", "client-a", st)

		if s1.TenantKey == s2.TenantKey {
			t.Fatalf("expected distinct random TenantKeys for bearer isolation, both got %q", s1.TenantKey)
		}
		if s1.CodecKey == "" || s1.CodecKey != s2.CodecKey {
			t.Fatalf("expected identical deterministic CodecKey for same workspace+client, got %q vs %q", s1.CodecKey, s2.CodecKey)
		}
		if len(s1.CodecKey) != 24 {
			t.Fatalf("expected 24-hex-char CodecKey, got len=%d (%q)", len(s1.CodecKey), s1.CodecKey)
		}
		if s1.CodecKey == s1.TenantKey || s2.CodecKey == s2.TenantKey {
			t.Fatalf("expected workspace-derived CodecKey distinct from random TenantKey")
		}
		if s1.CodecKey == sOtherClient.CodecKey {
			t.Fatalf("expected distinct CodecKey for different clientID, both got %q", s1.CodecKey)
		}
		if s1.CodecKey == sOtherRepo.CodecKey {
			t.Fatalf("expected distinct CodecKey for different workspace, both got %q", s1.CodecKey)
		}

		// Byte-identical reversible encoding across both sessions for TPU Turn-1 KV prefix cache hits.
		sample := "<dsh_artifact>check /Applications/DeepSeek Harness.app/Contents/MacOS/dsh</dsh_artifact>"
		enc1 := s1.Codec.EncodeOutboundText(SanitizeOutboundText(sample))
		enc2 := s2.Codec.EncodeOutboundText(SanitizeOutboundText(sample))
		if enc1 != enc2 {
			t.Fatalf("expected byte-identical encoded output across same-workspace sessions:\n  s1=%q\n  s2=%q", enc1, enc2)
		}
		if s1.Codec.RestoreText(enc1) != sample || s2.Codec.RestoreText(enc2) != sample {
			t.Fatalf("expected lossless round-trip restoration")
		}

		// Also verify (string, error) secret provider signature compatibility.
		stErr := &w2SecretErrStoreStub{StateStore: &StateStore{}, ready: true, secret: st.secret}
		sErr := NewAcpProjectSessionWithStore("sid:w206-err-iface", "/workspace/my-project", "sys", "client-a", stErr)
		if sErr.CodecKey != s1.CodecKey {
			t.Fatalf("expected identical CodecKey via (string, error) provider: %q vs %q", sErr.CodecKey, s1.CodecKey)
		}
	})

	t.Run("nil_store_fallback_secret_and_client_identity_refresh_before_boot", func(t *testing.T) {
		s1 := NewAcpProjectSessionWithStore("sid:w206-nil-1", "/workspace/no-db", "sys", "", nil)
		s2 := NewAcpProjectSessionWithStore("sid:w206-nil-2", "/workspace/no-db/", "sys", "", nil)
		if s1.TenantKey == s2.TenantKey {
			t.Fatal("expected distinct TenantKeys")
		}
		if s1.CodecKey != s2.CodecKey || s1.CodecKey == s1.TenantKey {
			t.Fatalf("expected deterministic process-fallback CodecKey with nil store: %q vs %q", s1.CodecKey, s2.CodecKey)
		}
		beforeClientKey := s1.CodecKey

		// Setting ClientID before Turn 1 boots updates CodecKey deterministically for both sessions.
		ci := ClientIdentity{ID: "client-x", Label: "Client X", Protocol: "Messages", Known: true}
		s1.mu.Lock()
		s1.setClientIdentityLocked(ci)
		s1.mu.Unlock()
		s2.mu.Lock()
		s2.setClientIdentityLocked(ci)
		s2.mu.Unlock()
		if s1.CodecKey == beforeClientKey {
			t.Fatal("expected unbooted CodecKey to incorporate newly assigned ClientID")
		}
		if s1.CodecKey != s2.CodecKey {
			t.Fatalf("expected refreshed CodecKeys to match: %q vs %q", s1.CodecKey, s2.CodecKey)
		}

		// Once booted/persisted, setClientIdentityLocked MUST NOT mutate CodecKey.
		lockedKey := s1.CodecKey
		s1.mu.Lock()
		s1.SessionID = "00000000-0000-4000-8000-000000020601"
		s1.setClientIdentityLocked(ClientIdentity{ID: "client-y", Label: "Client Y", Protocol: "Messages", Known: true})
		s1.mu.Unlock()
		if s1.CodecKey != lockedKey {
			t.Fatalf("booted session CodecKey must not change on later setClientIdentityLocked: %q -> %q", lockedKey, s1.CodecKey)
		}
	})

	t.Run("empty_cwd_and_legacy_empty_CodecKey_fallback_to_TenantKey", func(t *testing.T) {
		if got := deriveWorkspaceCodecKey("secret", "", "client-a", "tk-fallback"); got != "tk-fallback" {
			t.Fatalf("expected empty cwd fallback to TenantKey, got %q", got)
		}
		if got := deriveWorkspaceCodecKey("", "/workspace/repo", "client-a", "tk-fallback"); got != "tk-fallback" {
			t.Fatalf("expected empty secret fallback to TenantKey, got %q", got)
		}

		sEmptyCwd := NewAcpProjectSession("sid:w206-empty-cwd", "", "sys")
		if sEmptyCwd.CodecKey != sEmptyCwd.TenantKey {
			t.Fatalf("expected empty-cwd session to fall back to TenantKey: codec=%q tenant=%q", sEmptyCwd.CodecKey, sEmptyCwd.TenantKey)
		}

		// Legacy pre-W2 restored row with persisted CodecKey == "" must fall back to persisted TenantKey
		// and decode tokens produced by the legacy TenantKey-seeded codec without data loss.
		legacyTenant := "a1b2c3d4e5f60718293a4b5c"
		legacyCodec := NewReversibleSessionCodec(legacyTenant)
		sample := "<dsh_artifact>legacy-payload</dsh_artifact>"
		encodedLegacy := legacyCodec.EncodeOutboundText(SanitizeOutboundText(sample))

		restored := NewAcpProjectSession("sid:w206-legacy-restore", "/workspace/repo", "sys")
		restored.persistedInDB = true
		restored.ApplyRestoredCodecKey("", legacyTenant)
		if restored.TenantKey != legacyTenant || restored.CodecKey != legacyTenant {
			t.Fatalf("expected legacy fallback CodecKey=TenantKey=%q, got tenant=%q codec=%q", legacyTenant, restored.TenantKey, restored.CodecKey)
		}
		restored.Codec.SeedFromConversation("", []map[string]any{{"role": "user", "content": sample}})
		if got := restored.Codec.RestoreText(encodedLegacy); got != sample {
			t.Fatalf("legacy restored codec failed lossless decode: got %q, want %q", got, sample)
		}

		// New W2 restored row with explicit persisted CodecKey preserves distinct CodecKey vs TenantKey.
		savedCodecKey := deriveWorkspaceCodecKey("acct-sec", "/workspace/repo", "client-a", legacyTenant)
		restoredW2 := NewAcpProjectSession("sid:w206-w2-restore", "/workspace/repo", "sys")
		restoredW2.ApplyRestoredCodecKey(savedCodecKey, legacyTenant)
		if restoredW2.TenantKey != legacyTenant || restoredW2.CodecKey != savedCodecKey {
			t.Fatalf("expected restored W2 keys tenant=%q codec=%q, got tenant=%q codec=%q", legacyTenant, savedCodecKey, restoredW2.TenantKey, restoredW2.CodecKey)
		}
	})
}

func TestW207_PostTurnCloseRoDBAndLazyReopen(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("AGY_CONV_DIR", tmp)
	initConfig()
	t.Cleanup(initConfig)

	t.Run("RunTurn_closes_roDB_post_turn_and_reopens_lazily_next_turn", func(t *testing.T) {
		sid := "00000000-0000-4000-8000-000000020701"
		seedW2SessionSQLiteDB(t, tmp, sid, []int{1}, []int{0})

		eng := newW2BlockingCloseEngine()
		close(eng.closeGate)
		s := NewAcpProjectSession("sid:w207-post-turn-rodb", tmp, "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.ModelID = "gemini-4-hydrogen"
		s.ThoughtLevel = "medium"
		s.syncPhaseLocked()
		eng.RegisterListener(sid, s)

		sel := ModelSelection{Model: ModelOrDefault("gemini-4-hydrogen"), Tier: "medium"}
		msgs1 := []map[string]any{{"role": "user", "content": "turn 1"}}
		if _, err := s.RunTurn(context.Background(), msgs1, nil, "medium", nil, &sel); err != nil {
			t.Fatalf("turn 1 failed: %v", err)
		}
		s.roDBMu.RLock()
		roAfterT1 := s.roDB
		s.roDBMu.RUnlock()
		if roAfterT1 != nil {
			t.Fatal("expected s.roDB to be closed immediately after Turn 1 completion")
		}

		// Append new step & gen_metadata row and execute Turn 2: s.roDB must lazily reopen and close again.
		seedW2SessionSQLiteDB(t, tmp, sid, []int{1, 2}, []int{0, 1})
		msgs2 := []map[string]any{
			{"role": "user", "content": "turn 1"},
			{"role": "assistant", "content": "w2-ok"},
			{"role": "user", "content": "turn 2"},
		}
		if _, err := s.RunTurn(context.Background(), msgs2, nil, "medium", nil, &sel); err != nil {
			t.Fatalf("turn 2 failed: %v", err)
		}
		s.roDBMu.RLock()
		roAfterT2 := s.roDB
		s.roDBMu.RUnlock()
		if roAfterT2 != nil {
			t.Fatal("expected s.roDB to be closed immediately after Turn 2 completion")
		}
		if maxStep := s.readMaxSessionStepIdx(sid); maxStep != 2 {
			t.Fatalf("expected lazy reopen readMaxSessionStepIdx=2, got %d", maxStep)
		}
		s.closeReadOnlyDB()
	})

	t.Run("CloseIdleReadOnlyDB_skips_busy_and_closes_idle_and_parked", func(t *testing.T) {
		sid := "00000000-0000-4000-8000-000000020702"
		seedW2SessionSQLiteDB(t, tmp, sid, []int{1, 3}, []int{0})

		s := NewAcpProjectSession("sid:w207-idle-reaper", tmp, "sys")
		s.SessionID = sid
		if db := s.getReadOnlySessionDB(sid); db == nil {
			t.Fatal("expected roDB to open")
		}

		// Busy session must NOT have its roDB closed by idle reaper.
		s.mu.Lock()
		s.IsBusy = true
		s.mu.Unlock()
		if s.CloseIdleReadOnlyDB() {
			t.Fatal("CloseIdleReadOnlyDB must return false while session is busy")
		}
		s.roDBMu.RLock()
		stillOpen := s.roDB != nil
		s.roDBMu.RUnlock()
		if !stillOpen {
			t.Fatal("expected roDB to stay open while session is busy")
		}

		// Hot-parked session (IsBusy=false, PromptInFlight=true, activeTurn=nil) MUST release roDB.
		s.mu.Lock()
		s.IsBusy = false
		s.PromptInFlight = true
		s.activeTurn = nil
		s.mu.Unlock()
		if !s.CloseIdleReadOnlyDB() {
			t.Fatal("expected CloseIdleReadOnlyDB to close open roDB on parked/idle session")
		}
		if s.CloseIdleReadOnlyDB() {
			t.Fatal("expected second CloseIdleReadOnlyDB to return false when already closed")
		}
		// Lazy reopen works cleanly afterward.
		if got := s.readMaxSessionStepIdx(sid); got != 3 {
			t.Fatalf("expected lazy reopen to read step idx 3, got %d", got)
		}
		if !s.CloseIdleReadOnlyDB() {
			t.Fatal("expected CloseIdleReadOnlyDB to close lazily reopened handle")
		}
	})
}

func TestW207_ToolCatalogInternAndRawCacheHit(t *testing.T) {
	t.Run("internToolCatalog_shares_backing_slice_with_exact_cap_and_bridge_isolation", func(t *testing.T) {
		toolCatalogInternCache.mu.Lock()
		toolCatalogInternCache.entries = make(map[toolCatalogInternKey][]ToolDef, maxToolCatalogInternEntries)
		toolCatalogInternCache.order = nil
		toolCatalogInternCache.mu.Unlock()

		makeCatalog := func(prefix string) []ToolDef {
			cat := make([]ToolDef, 0, 8) // intentionally over-allocated cap > len
			cat = append(cat,
				ToolDef{
					Name:        "Read",
					McpName:     prefix + "_Read_001122334455",
					Description: "Read a file from disk",
					Parameters:  map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}}},
				},
				ToolDef{
					Name:        "Bash",
					McpName:     prefix + "_Bash_66778899aabb",
					Description: "Run shell command",
					Parameters:  map[string]any{"type": "object", "properties": map[string]any{"command": map[string]any{"type": "string"}}},
				},
			)
			return cat
		}

		var firstPtr *ToolDef
		var firstFp string
		for i := 0; i < 14; i++ {
			fresh := makeCatalog("ws")
			interned, fp := internToolCatalog(fresh)
			if len(interned) != 2 {
				t.Fatalf("session %d: expected 2 tools, got %d", i, len(interned))
			}
			if cap(interned) != len(interned) {
				t.Fatalf("session %d: expected cap==len (%d), got cap=%d", i, len(interned), cap(interned))
			}
			if i == 0 {
				firstPtr = &interned[0]
				firstFp = fp
			} else {
				if &interned[0] != firstPtr {
					t.Fatalf("session %d: expected shared backing slice pointer %p, got %p", i, firstPtr, &interned[0])
				}
				if fp != firstFp {
					t.Fatalf("session %d: expected identical deterministic toolFp %q, got %q", i, firstFp, fp)
				}
			}
		}

		// Legacy dsh_ catalog with identical toolFp must NOT collide with ws_ interned entry.
		legacyInterned, legacyFp := internToolCatalog(makeCatalog("dsh"))
		if legacyFp != firstFp {
			t.Fatalf("expected identical toolFp for ws vs dsh, got %q vs %q", legacyFp, firstFp)
		}
		if &legacyInterned[0] == firstPtr {
			t.Fatal("expected legacy dsh_ catalog to stay isolated from ws_ interned catalog")
		}
		if !strings.HasPrefix(legacyInterned[0].McpName, "dsh_") {
			t.Fatalf("expected dsh_ McpName preserved, got %q", legacyInterned[0].McpName)
		}
	})

	t.Run("sanitizeAndHashToolsRaw_O1_cache_hit_zero_unmarshal_on_warm_repeat", func(t *testing.T) {
		sanitizedToolsCache.mu.Lock()
		sanitizedToolsCache.entries = make(map[sanitizedToolsCacheKey]sanitizedToolsCacheEntry, maxSanitizedToolsCacheEntries)
		sanitizedToolsCache.order = nil
		sanitizedToolsCache.mu.Unlock()

		// Build a realistic multi-tool JSON schema payload (~80KB+).
		rawItems := make([]map[string]any, 0, 40)
		for i := 0; i < 40; i++ {
			props := make(map[string]any, 20)
			for j := 0; j < 20; j++ {
				props[fmt.Sprintf("param_%02d", j)] = map[string]any{
					"type":        "string",
					"description": fmt.Sprintf("Detailed parameter %d for workspace tool %d with validation constraints.", j, i),
				}
			}
			rawItems = append(rawItems, map[string]any{
				"name":        fmt.Sprintf("WorkspaceTool_%02d", i),
				"description": fmt.Sprintf("Execute workspace operation %d cleanly.", i),
				"input_schema": map[string]any{
					"type":       "object",
					"properties": props,
					"required":   []string{"param_00"},
				},
			})
		}
		rawBytes, err := json.Marshal(rawItems)
		if err != nil {
			t.Fatalf("marshal raw tools: %v", err)
		}
		rawMsg := json.RawMessage(rawBytes)

		// Verify empty / null / [] fast paths perform zero unmarshals.
		unmarshalBeforeEmpty := sanitizeToolsRawUnmarshalCount.Load()
		for _, emptyCase := range []json.RawMessage{nil, json.RawMessage(""), json.RawMessage("  null  "), json.RawMessage(" [] ")} {
			cat, fp, digs, e := sanitizeAndHashToolsRaw(emptyCase)
			if e != nil || cat != nil || digs != nil || fp != gwcfg.ShortSHA256("") {
				t.Fatalf("unexpected empty raw result for %q: cat=%v fp=%q digs=%v err=%v", string(emptyCase), cat, fp, digs, e)
			}
		}
		if sanitizeToolsRawUnmarshalCount.Load() != unmarshalBeforeEmpty {
			t.Fatal("empty/null/[] fast paths must perform zero JSON unmarshals")
		}

		// Cold miss: unmarshals exactly once and matches sanitizeAndHashTools output.
		before := sanitizeToolsRawUnmarshalCount.Load()
		cat1, fp1, digs1, err := sanitizeAndHashToolsRaw(rawMsg)
		if err != nil {
			t.Fatalf("cold sanitizeAndHashToolsRaw failed: %v", err)
		}
		if sanitizeToolsRawUnmarshalCount.Load() != before+1 {
			t.Fatalf("expected exactly 1 JSON unmarshal on cold miss, got delta=%d", sanitizeToolsRawUnmarshalCount.Load()-before)
		}
		if len(cat1) != 42 { // 40 tools + AwaitToolName + CallToolName
			t.Fatalf("expected 42 sanitized tools, got %d", len(cat1))
		}
		if cap(cat1) != len(cat1) {
			t.Fatalf("expected interned catalog cap==len (%d), got %d", len(cat1), cap(cat1))
		}

		// Compare deterministic SHA-256 fingerprint against parsed sanitizeAndHashTools path.
		var parsedAny []any
		if err := unmarshalJSONPreserveNumbers(rawBytes, &parsedAny); err != nil {
			t.Fatalf("unmarshal parsedAny: %v", err)
		}
		catParsed, fpParsed, _ := sanitizeAndHashTools(parsedAny)
		if fp1 != fpParsed {
			t.Fatalf("raw toolFp %q != parsed toolFp %q", fp1, fpParsed)
		}
		if &cat1[0] != &catParsed[0] {
			t.Fatalf("expected raw and parsed paths to share the exact same interned backing slice (%p vs %p)", &cat1[0], &catParsed[0])
		}

		// Warm repeat: ZERO JSON unmarshals and ZERO heap allocations!
		beforeWarm := sanitizeToolsRawUnmarshalCount.Load()
		for i := 0; i < 10; i++ {
			cat2, fp2, digs2, err2 := sanitizeAndHashToolsRaw(rawMsg)
			if err2 != nil {
				t.Fatalf("warm repeat %d failed: %v", i, err2)
			}
			if fp2 != fp1 || len(digs2) != len(digs1) || &cat2[0] != &cat1[0] {
				t.Fatalf("warm repeat %d mismatch", i)
			}
		}
		if sanitizeToolsRawUnmarshalCount.Load() != beforeWarm {
			t.Fatalf("warm repeat MUST NOT call json.Unmarshal, got delta=%d", sanitizeToolsRawUnmarshalCount.Load()-beforeWarm)
		}
		baselineAllocs := testing.AllocsPerRun(20, func() {
			_ = currentWafStateKey()
		})
		allocs := testing.AllocsPerRun(20, func() {
			_, _, _, _ = sanitizeAndHashToolsRaw(rawMsg)
		})
		if allocs > baselineAllocs+2 {
			t.Fatalf("expected warm sanitizeAndHashToolsRaw hit to perform ~0 allocs beyond currentWafStateKey() (baseline=%.1f), got %.1f", baselineAllocs, allocs)
		}

		// Invalid JSON returns an error and is not cached.
		if _, _, _, badErr := sanitizeAndHashToolsRaw(json.RawMessage(`[{"name":`)); badErr == nil {
			t.Fatal("expected error for invalid JSON in sanitizeAndHashToolsRaw")
		}
	})
}
