package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func explainQueryPlanLines(t *testing.T, db *sql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := db.Query("EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN failed for %q: %v", query, err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatalf("scan explain row: %v", err)
		}
		lines = append(lines, detail)
	}
	return lines
}

func TestW1_01_SQLitePragmasPoolSizingAndWALCheckpointGate(t *testing.T) {
	t.Run("PrimaryPragmasAndPool", func(t *testing.T) {
		t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
		initConfig()

		dbPath := filepath.Join(t.TempDir(), "primary.db")
		st := &StateStore{}
		st.Init(dbPath)
		defer st.Close()

		if !st.IsReady() {
			t.Fatal("expected primary StateStore ready")
		}
		var tempStore, syncMode, cacheSize int
		var journalMode string
		st.mu.Lock()
		_ = st.db.QueryRow(`PRAGMA temp_store`).Scan(&tempStore)
		_ = st.db.QueryRow(`PRAGMA synchronous`).Scan(&syncMode)
		_ = st.db.QueryRow(`PRAGMA cache_size`).Scan(&cacheSize)
		_ = st.db.QueryRow(`PRAGMA journal_mode`).Scan(&journalMode)
		st.mu.Unlock()
		if tempStore != 2 {
			t.Fatalf("write DB temp_store = %d, want 2 (MEMORY)", tempStore)
		}
		if syncMode != 1 {
			t.Fatalf("write DB synchronous = %d, want 1 (NORMAL)", syncMode)
		}
		if strings.ToLower(journalMode) != "wal" {
			t.Fatalf("write DB journal_mode = %q, want wal", journalMode)
		}
		if cacheSize != -8000 {
			t.Fatalf("primary write DB cache_size = %d, want -8000", cacheSize)
		}

		rDB, rel := st.acquireReadDB()
		defer rel()
		var rTempStore, rSyncMode, rCacheSize int
		_ = rDB.QueryRow(`PRAGMA temp_store`).Scan(&rTempStore)
		_ = rDB.QueryRow(`PRAGMA synchronous`).Scan(&rSyncMode)
		_ = rDB.QueryRow(`PRAGMA cache_size`).Scan(&rCacheSize)
		if rTempStore != 2 || rSyncMode != 1 || rCacheSize != -8000 {
			t.Fatalf("primary read DB pragmas mismatch: temp_store=%d sync=%d cache_size=%d", rTempStore, rSyncMode, rCacheSize)
		}
		if got := rDB.Stats().MaxOpenConnections; got != 4 {
			t.Fatalf("primary read DB MaxOpenConnections = %d, want 4", got)
		}

		// WAL checkpoint gate: clean immediately after Init, dirty after write, clean after CheckpointWALPassive.
		if st.ShouldCheckpointWAL() {
			t.Fatal("expected ShouldCheckpointWAL=false right after Init")
		}
		if st.CheckpointWALPassive() {
			t.Fatal("expected CheckpointWALPassive=false when no dirty writes")
		}
		st.InsertTurn("conv-wal-gate", TurnHistoryEntry{
			TurnIndex:     1,
			CompletedAtMs: time.Now().UnixMilli(),
			SessionID:     "10000000-0000-4000-8000-000000000001",
			Mode:          "cold_start",
			Model:         "gemini-4-neon",
			StopReason:    "end_turn",
		})
		if !st.ShouldCheckpointWAL() {
			t.Fatal("expected ShouldCheckpointWAL=true after InsertTurn")
		}
		if !st.CheckpointWALPassive() {
			t.Fatal("expected CheckpointWALPassive=true after dirty write")
		}
		if st.ShouldCheckpointWAL() {
			t.Fatal("expected ShouldCheckpointWAL=false after CheckpointWALPassive")
		}
		st.InsertTurn("conv-wal-gate", TurnHistoryEntry{
			TurnIndex:     2,
			CompletedAtMs: time.Now().UnixMilli(),
			SessionID:     "10000000-0000-4000-8000-000000000001",
			Mode:          "warm_reuse",
			Model:         "gemini-4-neon",
			StopReason:    "end_turn",
		})
		if !st.ShouldCheckpointWAL() {
			t.Fatal("expected ShouldCheckpointWAL=true after second InsertTurn")
		}
		st.MarkWALCheckpointed()
		if st.ShouldCheckpointWAL() {
			t.Fatal("expected ShouldCheckpointWAL=false after MarkWALCheckpointed")
		}
	})

	t.Run("ChildWorkerPragmasAndPool", func(t *testing.T) {
		t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "1")
		initConfig()
		t.Cleanup(func() {
			t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
			initConfig()
		})

		dbPath := filepath.Join(t.TempDir(), "child.db")
		st := &StateStore{}
		st.Init(dbPath)
		defer st.Close()

		var wCache, wTemp, wSync int
		st.mu.Lock()
		_ = st.db.QueryRow(`PRAGMA cache_size`).Scan(&wCache)
		_ = st.db.QueryRow(`PRAGMA temp_store`).Scan(&wTemp)
		_ = st.db.QueryRow(`PRAGMA synchronous`).Scan(&wSync)
		st.mu.Unlock()
		if wCache != -4000 || wTemp != 2 || wSync != 1 {
			t.Fatalf("child write DB pragmas mismatch: cache=%d temp=%d sync=%d", wCache, wTemp, wSync)
		}

		rDB, rel := st.acquireReadDB()
		defer rel()
		var rCache, rTemp int
		_ = rDB.QueryRow(`PRAGMA cache_size`).Scan(&rCache)
		_ = rDB.QueryRow(`PRAGMA temp_store`).Scan(&rTemp)
		if rCache != -4000 || rTemp != 2 {
			t.Fatalf("child read DB pragmas mismatch: cache=%d temp=%d", rCache, rTemp)
		}
		if got := rDB.Stats().MaxOpenConnections; got != 2 {
			t.Fatalf("child read DB MaxOpenConnections = %d, want 2", got)
		}
	})
}

func TestW1_01_ExplainQueryPlanZeroTempBTree(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "plan.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	// Seed rows so SQLite query planner has non-empty tables.
	now := time.Now()
	s := NewAcpProjectSession("conv-plan-1", t.TempDir(), "sys")
	s.SessionID = "20000000-0000-4000-8000-000000000001"
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.MessageCount = 2
	s.SessionReuses = 3
	s.CompactionRollovers = 1
	s.LastUsedAt = now
	st.InsertTurnAndUpsertSession(s, TurnHistoryEntry{
		TurnIndex:      1,
		CompletedAtMs:  now.UnixMilli(),
		SessionID:      s.SessionID,
		Mode:           "cold_start",
		Model:          s.ModelID,
		StopReason:     "end_turn",
		ThinkingTokens: 50,
		Usage: &TurnUsage{
			InputTokens:      1000,
			CachedReadTokens: 500,
			OutputTokens:     200,
			UsageSource:      "db",
		},
	})
	_, err := st.persistUsageBatch(s.SessionID, cursorMeta{lastStepIdx: 1}, []ParsedModelStep{
		{SessionID: s.SessionID, StepIdx: 1, SourceCategory: "CLAUDE_GW", TsSec: now.Unix(), ModelID: s.ModelID},
	})
	if err != nil {
		t.Fatalf("persistUsageBatch: %v", err)
	}

	rDB, rel := st.acquireReadDB()
	defer rel()

	checkNoTempBTree := func(name, query string, expectedIdx string, args ...any) {
		t.Helper()
		lines := explainQueryPlanLines(t, rDB, query, args...)
		joined := strings.Join(lines, " | ")
		if strings.Contains(strings.ToUpper(joined), "TEMP B-TREE") {
			t.Fatalf("%s unexpectedly used TEMP B-TREE: %s", name, joined)
		}
		if expectedIdx != "" && !strings.Contains(joined, expectedIdx) {
			t.Fatalf("%s did not use expected index %q: %s", name, expectedIdx, joined)
		}
	}

	checkNoTempBTree("promTurnsAggregateSQL", promTurnsAggregateSQL, "idx_turns_prom_cover")
	checkNoTempBTree("promConvCountersSQL", promConvCountersSQL, "idx_conv_prom_cover")
	checkNoTempBTree("promConvCountersSQL(hot)", promConvCountersSQL, "idx_hot_prom_cover")
	checkNoTempBTree("usageStepsActiveWindow", `SELECT session_id, step_idx FROM usage_steps WHERE ts_sec >= ? ORDER BY ts_sec ASC, step_idx ASC`, "idx_steps_ts_step", now.Unix()-3600)
	checkNoTempBTree("clearSidFindConv", `SELECT conv_key FROM conversations WHERE agy_session_id = ?`, "idx_conv_sid", s.SessionID)
	checkNoTempBTree("clearSidFindHot", `SELECT conv_key FROM conversation_hot WHERE agy_session_id = ?`, "idx_hot_sid", s.SessionID)
}

func TestW1_01_ConversationHotVolatileFieldsAndUnparkSentinel(t *testing.T) {
	t.Run("RepeatedTurnsAndHibernateUnparkAvoidFullRewrite", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "hot_volatile.db")
		st := &StateStore{}
		st.Init(dbPath)
		defer st.Close()

		toolsV1 := []ToolDef{
			{Name: "Bash", McpName: "ws_bash_1", Description: "Run bash", Parameters: map[string]any{"type": "object"}},
			{Name: "Read", McpName: "ws_read_1", Description: "Read file", Parameters: map[string]any{"type": "object"}},
		}
		sysV1 := "Initial stable system prompt v1."
		s := NewAcpProjectSession("conv-hot-volatile", dir, sysV1)
		s.SessionID = "30000000-0000-4000-8000-000000000001"
		s.ModelID = "gemini-4-neon"
		s.ThoughtLevel = "medium"
		s.InitialSystemText = sysV1
		s.InitialToolsCatalog = append([]ToolDef(nil), toolsV1...)
		s.ToolsCatalog = append([]ToolDef(nil), toolsV1...)
		s.ToolFingerprint = toolCatalogFingerprint(toolsV1)
		s.HistoryFingerprint = "hfp-1"
		s.MessageCount = 2
		s.HibernatedParkedCalls = map[string]HibernatedCallMeta{
			"call-parked-1": {Seq: 1, ToolName: "Bash"},
		}
		s.HibernatedParkedCallIDs = map[string]bool{"call-parked-1": true}
		s.LastUsedAt = time.Now()

		// Cold Turn 1: full upsert into conversations + conversation_hot (including call-parked-1).
		st.InsertTurnAndUpsertSession(s, TurnHistoryEntry{
			TurnIndex:     1,
			CompletedAtMs: time.Now().UnixMilli(),
			SessionID:     s.SessionID,
			Mode:          "cold_start",
			Model:         s.ModelID,
			ThoughtLevel:  s.ThoughtLevel,
			StopReason:    "tool_use",
		})

		// Turn 2: reallocate ToolsCatalog with identical content (different slice ptr!),
		// change volatile fields (ThoughtLevel, Cwd, SystemText), AND clear HibernatedParkedCalls (unpark!).
		reallocatedTools := append([]ToolDef(nil), toolsV1...)
		if toolSliceDataPtr(reallocatedTools) == toolSliceDataPtr(s.ToolsCatalog) {
			t.Fatal("expected distinct backing array pointer for reallocatedTools")
		}
		newCwd := filepath.Join(dir, "subdir")
		sysV2 := "Updated volatile system prompt v2."
		s.mu.Lock()
		s.ToolsCatalog = reallocatedTools
		s.ThoughtLevel = "high"
		s.Cwd = newCwd
		s.SystemText = sysV2
		s.HibernatedParkedCalls = nil
		s.HibernatedParkedCallIDs = nil
		s.MessageCount = 4
		s.SessionReuses = 1
		s.LastUsedAt = time.Now().Add(time.Second)
		s.mu.Unlock()
		st.InsertTurnAndUpsertSession(s, TurnHistoryEntry{
			TurnIndex:     2,
			CompletedAtMs: time.Now().UnixMilli() + 1000,
			SessionID:     s.SessionID,
			Mode:          "warm_reuse",
			Model:         s.ModelID,
			ThoughtLevel:  s.ThoughtLevel,
			StopReason:    "end_turn",
		})

		// Verify conversations row was NOT rewritten (still has Turn 1's msg_count=2 and stale call-parked-1).
		var baseMsg int
		var baseParked, hotParked, hotTier, hotCwd, hotSys string
		st.mu.Lock()
		_ = st.db.QueryRow(`SELECT msg_count, hibernated_parked_json FROM conversations WHERE conv_key = ?`, s.ConvKey).Scan(&baseMsg, &baseParked)
		_ = st.db.QueryRow(`SELECT hibernated_parked_json, thought_level, cwd, latest_system_text FROM conversation_hot WHERE conv_key = ?`, s.ConvKey).Scan(&hotParked, &hotTier, &hotCwd, &hotSys)
		st.mu.Unlock()
		if baseMsg != 2 {
			t.Fatalf("expected conversations.msg_count=2 (not rewritten on volatile hot turn), got %d", baseMsg)
		}
		if !strings.Contains(baseParked, "call-parked-1") {
			t.Fatalf("expected stale call-parked-1 still in conversations base row, got %q", baseParked)
		}
		if hotParked != hotHibernatedParkedEmptySentinel {
			t.Fatalf("expected conversation_hot.hibernated_parked_json sentinel %q, got %q", hotHibernatedParkedEmptySentinel, hotParked)
		}
		if hotTier != "high" || hotCwd != newCwd || hotSys != sysV2 {
			t.Fatalf("unexpected conversation_hot volatile fields: tier=%q cwd=%q sys=%q", hotTier, hotCwd, hotSys)
		}

		// Reload via RestoreSingleSession: clearing HibernatedParkedCalls MUST NOT fall back to stale conversations row!
		restored := st.RestoreSingleSession(s.ConvKey)
		if restored == nil {
			t.Fatal("RestoreSingleSession returned nil")
		}
		if len(restored.HibernatedParkedCalls) != 0 || len(restored.HibernatedParkedCallIDs) != 0 {
			t.Fatalf("expected unparked session to restore with empty HibernatedParkedCalls, got calls=%+v ids=%+v",
				restored.HibernatedParkedCalls, restored.HibernatedParkedCallIDs)
		}
		if restored.ThoughtLevel != "high" || restored.Cwd != newCwd || restored.SystemText != sysV2 || restored.MessageCount != 4 {
			t.Fatalf("restored volatile hot fields mismatch: tier=%q cwd=%q sys=%q msg=%d",
				restored.ThoughtLevel, restored.Cwd, restored.SystemText, restored.MessageCount)
		}

		// Turn 3: hibernate again with a new parked call AND revert SystemText back to sysV1 (matches base hash -> hot latest_system_text='').
		s.mu.Lock()
		s.SystemText = sysV1
		s.HibernatedParkedCalls = map[string]HibernatedCallMeta{
			"call-parked-2": {Seq: 2, ToolName: "Read"},
		}
		s.HibernatedParkedCallIDs = map[string]bool{"call-parked-2": true}
		s.MessageCount = 6
		s.SessionReuses = 2
		s.LastUsedAt = time.Now().Add(2 * time.Second)
		s.mu.Unlock()
		st.UpsertSession(s)

		st.mu.Lock()
		_ = st.db.QueryRow(`SELECT msg_count FROM conversations WHERE conv_key = ?`, s.ConvKey).Scan(&baseMsg)
		_ = st.db.QueryRow(`SELECT latest_system_text FROM conversation_hot WHERE conv_key = ?`, s.ConvKey).Scan(&hotSys)
		st.mu.Unlock()
		if baseMsg != 2 {
			t.Fatalf("expected conversations.msg_count still 2 on re-hibernate, got %d", baseMsg)
		}
		if hotSys != "" {
			t.Fatalf("expected conversation_hot.latest_system_text='' when SystemText matches base, got %q", hotSys)
		}
		restored3 := st.RestoreSingleSession(s.ConvKey)
		if restored3 == nil || len(restored3.HibernatedParkedCalls) != 1 || restored3.HibernatedParkedCalls["call-parked-2"].ToolName != "Read" || restored3.SystemText != sysV1 {
			t.Fatalf("unexpected Turn 3 restore: %+v", restored3)
		}

		// Turn 4: actual tool catalog change MUST trigger a full conversations rewrite.
		toolsV2 := append(append([]ToolDef(nil), toolsV1...), ToolDef{Name: "Write", McpName: "ws_write_1", Description: "Write file"})
		s.mu.Lock()
		s.ToolsCatalog = toolsV2
		s.ToolFingerprint = toolCatalogFingerprint(toolsV2)
		s.MessageCount = 8
		s.LastUsedAt = time.Now().Add(3 * time.Second)
		s.mu.Unlock()
		st.UpsertSession(s)

		st.mu.Lock()
		_ = st.db.QueryRow(`SELECT msg_count FROM conversations WHERE conv_key = ?`, s.ConvKey).Scan(&baseMsg)
		st.mu.Unlock()
		if baseMsg != 8 {
			t.Fatalf("expected actual tool catalog change to rewrite conversations (msg_count=8), got %d", baseMsg)
		}
	})

	t.Run("LegacyPreW1DBUpgradePreservesParkedCallsThenUnparks", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "legacy.db")
		rawDB, err := sql.Open("sqlite", sqliteFileURI(dbPath, "_pragma=journal_mode(WAL)"))
		if err != nil {
			t.Fatalf("open legacy db: %v", err)
		}
		nowMs := time.Now().UnixMilli()
		legacySchema := `
CREATE TABLE conversations (
	conv_key TEXT PRIMARY KEY, agy_session_id TEXT NOT NULL, tenant_key TEXT NOT NULL,
	cwd TEXT NOT NULL, model_id TEXT NOT NULL, thought_level TEXT NOT NULL,
	tool_fp TEXT NOT NULL, system_text TEXT NOT NULL DEFAULT '',
	msg_count INTEGER NOT NULL, history_fp TEXT NOT NULL,
	last_cached_tok INTEGER NOT NULL DEFAULT 0, last_db_step_idx INTEGER NOT NULL DEFAULT -1,
	session_reuses INTEGER NOT NULL DEFAULT 0, compaction_rollovers INTEGER NOT NULL DEFAULT 0,
	state TEXT NOT NULL, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
	init_tools_json TEXT NOT NULL DEFAULT '', cur_tools_json TEXT NOT NULL DEFAULT '',
	init_system_text TEXT NOT NULL DEFAULT '', init_append_prompt TEXT NOT NULL DEFAULT '',
	session_agent_mode TEXT NOT NULL DEFAULT '', hibernated_parked_json TEXT NOT NULL DEFAULT '',
	last_gen_meta_idx INTEGER NOT NULL DEFAULT -1, client_id TEXT NOT NULL DEFAULT '',
	client_label TEXT NOT NULL DEFAULT '', protocol TEXT NOT NULL DEFAULT ''
);
CREATE TABLE conversation_hot (
	conv_key TEXT PRIMARY KEY, agy_session_id TEXT NOT NULL DEFAULT '',
	msg_count INTEGER NOT NULL DEFAULT 0, history_fp TEXT NOT NULL DEFAULT '',
	last_cached_tok INTEGER NOT NULL DEFAULT 0, last_db_step_idx INTEGER NOT NULL DEFAULT -1,
	last_gen_meta_idx INTEGER NOT NULL DEFAULT -1, client_id TEXT NOT NULL DEFAULT '',
	client_label TEXT NOT NULL DEFAULT '', protocol TEXT NOT NULL DEFAULT '',
	session_reuses INTEGER NOT NULL DEFAULT 0, compaction_rollovers INTEGER NOT NULL DEFAULT 0,
	state TEXT NOT NULL DEFAULT 'LiveIdle', updated_at_ms INTEGER NOT NULL DEFAULT 0
);
`
		if _, err := rawDB.Exec(legacySchema); err != nil {
			t.Fatalf("create legacy schema: %v", err)
		}
		legacyParked := `{"legacy-call-1":{"seq":1,"toolName":"Bash"}}`
		_, err = rawDB.Exec(`
INSERT INTO conversations (
	conv_key, agy_session_id, tenant_key, cwd, model_id, thought_level, tool_fp, system_text,
	msg_count, history_fp, state, created_at_ms, updated_at_ms, hibernated_parked_json
) VALUES ('conv-legacy', '31000000-0000-4000-8000-000000000001', 't1', ?, 'gemini-4-neon', 'medium', 'fp1', 'legacy sys', 4, 'h1', 'Detached', ?, ?, ?)
`, dir, nowMs, nowMs, legacyParked)
		if err != nil {
			t.Fatalf("insert legacy conv: %v", err)
		}
		_, err = rawDB.Exec(`
INSERT INTO conversation_hot (conv_key, agy_session_id, msg_count, history_fp, state, updated_at_ms)
VALUES ('conv-legacy', '31000000-0000-4000-8000-000000000001', 6, 'h1', 'Detached', ?)
`, nowMs+1000)
		if err != nil {
			t.Fatalf("insert legacy hot: %v", err)
		}
		_ = rawDB.Close()

		// Open legacy DB with W1 StateStore: migration must preserve legacyParked from conversations!
		st := &StateStore{}
		st.Init(dbPath)
		defer st.Close()

		restored := st.RestoreSingleSession("conv-legacy")
		if restored == nil {
			t.Fatal("RestoreSingleSession on upgraded legacy DB returned nil")
		}
		if len(restored.HibernatedParkedCalls) != 1 || restored.HibernatedParkedCalls["legacy-call-1"].ToolName != "Bash" {
			t.Fatalf("expected legacy parked call preserved after W1 migration, got %+v", restored.HibernatedParkedCalls)
		}
		if restored.ThoughtLevel != "medium" || restored.Cwd != dir || restored.SystemText != "legacy sys" || restored.MessageCount != 6 {
			t.Fatalf("unexpected upgraded restore fields: tier=%q cwd=%q sys=%q msg=%d", restored.ThoughtLevel, restored.Cwd, restored.SystemText, restored.MessageCount)
		}

		// Now unpark and persist; reload must stay unparked.
		restored.HibernatedParkedCalls = nil
		restored.HibernatedParkedCallIDs = nil
		restored.LastUsedAt = time.Now().Add(2 * time.Second)
		st.UpsertSession(restored)
		afterUnpark := st.RestoreSingleSession("conv-legacy")
		if afterUnpark == nil || len(afterUnpark.HibernatedParkedCalls) != 0 {
			t.Fatalf("expected unpark after legacy upgrade to persist cleanly, got %+v", afterUnpark)
		}
	})
}

func TestW1_02_ClearCleanedConversationSidsTargetedAndPreservesCounters(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "clear_sids.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	makeSess := func(convKey, sid string, reuses, rolls int) *AcpProjectSession {
		s := NewAcpProjectSession(convKey, dir, "sys-"+convKey)
		s.SessionID = sid
		s.ModelID = "gemini-4-neon"
		s.ThoughtLevel = "medium"
		s.MessageCount = 2
		s.LastUsedAt = time.Now()
		st.UpsertSession(s)
		// Hot update bumping counters in conversation_hot only.
		s.mu.Lock()
		s.MessageCount = 6
		s.SessionReuses = reuses
		s.CompactionRollovers = rolls
		s.LastUsedAt = time.Now().Add(time.Second)
		s.mu.Unlock()
		st.UpsertSession(s)
		return s
	}

	sKeep := makeSess("conv-keep", "40000000-0000-4000-8000-000000000001", 4, 1)
	sEvict1 := makeSess("conv-evict-1", "40000000-0000-4000-8000-000000000002", 7, 2)
	sEvict2 := makeSess("conv-evict-2", "40000000-0000-4000-8000-000000000003", 9, 3)

	// Record cursors for all 3 SIDs.
	for _, sid := range []string{sKeep.SessionID, sEvict1.SessionID, sEvict2.SessionID} {
		if _, err := st.persistUsageBatch(sid, cursorMeta{lastStepIdx: 1}, nil); err != nil {
			t.Fatalf("persistUsageBatch(%s): %v", sid, err)
		}
	}

	st.mu.Lock()
	keepBlobGenBefore := st.committedBlobGen[sKeep.ConvKey]
	st.mu.Unlock()
	if keepBlobGenBefore == 0 {
		t.Fatal("expected non-zero committedBlobGen for conv-keep before eviction")
	}

	// Batch-clear sEvict1 and sEvict2 (passing uppercase for sEvict2 to verify normalization).
	if err := st.ClearCleanedConversationSids([]string{sEvict1.SessionID, strings.ToUpper(sEvict2.SessionID)}); err != nil {
		t.Fatalf("ClearCleanedConversationSids failed: %v", err)
	}

	st.mu.Lock()
	keepBlobGenAfter := st.committedBlobGen[sKeep.ConvKey]
	_, hasEvict1Gen := st.committedBlobGen[sEvict1.ConvKey]
	_, hasEvict2Gen := st.committedBlobGen[sEvict2.ConvKey]
	st.mu.Unlock()
	if keepBlobGenAfter != keepBlobGenBefore {
		t.Fatalf("committedBlobGen for unaffected conv-keep was wiped/changed: before=%d after=%d", keepBlobGenBefore, keepBlobGenAfter)
	}
	if hasEvict1Gen || hasEvict2Gen {
		t.Fatalf("expected evicted conv_keys deleted from committedBlobGen, got evict1=%v evict2=%v", hasEvict1Gen, hasEvict2Gen)
	}

	// Verify evicted conversations cleared agy_session_id, deleted conversation_hot, AND preserved monotonic counters!
	for _, tc := range []struct {
		convKey string
		reuses  int
		rolls   int
	}{
		{sEvict1.ConvKey, 7, 2},
		{sEvict2.ConvKey, 9, 3},
	} {
		var dbSid, dbParked string
		var dbReuses, dbRolls, hotCnt int
		st.mu.Lock()
		_ = st.db.QueryRow(`SELECT agy_session_id, hibernated_parked_json, session_reuses, compaction_rollovers FROM conversations WHERE conv_key = ?`, tc.convKey).Scan(&dbSid, &dbParked, &dbReuses, &dbRolls)
		_ = st.db.QueryRow(`SELECT COUNT(*) FROM conversation_hot WHERE conv_key = ?`, tc.convKey).Scan(&hotCnt)
		st.mu.Unlock()
		if dbSid != "" || dbParked != "" || hotCnt != 0 {
			t.Fatalf("%s not cleaned properly: sid=%q parked=%q hotCnt=%d", tc.convKey, dbSid, dbParked, hotCnt)
		}
		if dbReuses != tc.reuses || dbRolls != tc.rolls {
			t.Fatalf("%s lost hot counters on cleanup: got reuses=%d rolls=%d, want %d/%d", tc.convKey, dbReuses, dbRolls, tc.reuses, tc.rolls)
		}
	}

	// Next hot turn on unaffected conv-keep MUST still use conversation_hot without rewriting conversations!
	sKeep.mu.Lock()
	sKeep.MessageCount = 10
	sKeep.SessionReuses = 5
	sKeep.LastUsedAt = time.Now().Add(2 * time.Second)
	sKeep.mu.Unlock()
	st.UpsertSession(sKeep)

	var keepBaseMsg, keepHotMsg int
	st.mu.Lock()
	_ = st.db.QueryRow(`SELECT msg_count FROM conversations WHERE conv_key = ?`, sKeep.ConvKey).Scan(&keepBaseMsg)
	_ = st.db.QueryRow(`SELECT msg_count FROM conversation_hot WHERE conv_key = ?`, sKeep.ConvKey).Scan(&keepHotMsg)
	st.mu.Unlock()
	if keepBaseMsg != 2 || keepHotMsg != 10 {
		t.Fatalf("expected conv-keep to remain on hot path after peer eviction: baseMsg=%d hotMsg=%d", keepBaseMsg, keepHotMsg)
	}
}

func TestW1_03_IncrementalPrometheusCountersMatchSQLiteWithZeroScrapeQueries(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "prom_inc.db")

	// Phase 1: Seed initial rows and close store so we verify startup hydration + incremental updates.
	seedStore := &StateStore{}
	seedStore.Init(dbPath)
	s1 := NewAcpProjectSession("conv-prom-1", dir, "sys1")
	s1.SessionID = "50000000-0000-4000-8000-000000000001"
	s1.ModelID = "gemini-4-neon"
	s1.ThoughtLevel = "medium"
	s1.MessageCount = 2
	s1.SessionReuses = 2
	s1.CompactionRollovers = 1
	s1.LastUsedAt = time.Now()
	seedStore.InsertTurnAndUpsertSession(s1, TurnHistoryEntry{
		TurnIndex:      1,
		CompletedAtMs:  time.Now().UnixMilli(),
		SessionID:      s1.SessionID,
		Mode:           "cold_start",
		Model:          "gemini-4-neon",
		StopReason:     "end_turn",
		ThinkingTokens: 40,
		Usage: &TurnUsage{
			InputTokens:      1000,
			CachedReadTokens: 200,
			OutputTokens:     150,
			UsageSource:      "db",
		},
	})
	seedStore.Close()

	// Phase 2: Reopen store -> hydrates ONCE at Init.
	origGlobal := GlobalStore
	st := &StateStore{}
	st.Init(dbPath)
	GlobalStore = st
	t.Cleanup(func() {
		GlobalStore = origGlobal
		st.Close()
	})

	if got := st.promDBQueries.Load(); got != 1 {
		t.Fatalf("expected exactly 1 DB hydration query at Init, got %d", got)
	}

	// Phase 3: Perform incremental writes across InsertTurn, InsertTurnWithSnapshot (hot & cold),
	// UpsertSession (rollover + out-of-order lower value), and ClearCleanedConversationSids.
	st.InsertTurn("conv-prom-1", TurnHistoryEntry{
		TurnIndex:      2,
		CompletedAtMs:  time.Now().UnixMilli() + 100,
		SessionID:      s1.SessionID,
		Mode:           "warm_reuse",
		Model:          "gemini-4-neon",
		StopReason:     "tool_use",
		ThinkingTokens: 25,
		Usage: &TurnUsage{
			InputTokens:      500,
			CachedReadTokens: 1200,
			OutputTokens:     80,
			UsageSource:      "acp",
		},
	})

	s2 := NewAcpProjectSession("conv-prom-2", dir, "sys2")
	s2.SessionID = "50000000-0000-4000-8000-000000000002"
	s2.ModelID = "gemini-4-carbon"
	s2.ThoughtLevel = "high"
	s2.MessageCount = 2
	s2.SessionReuses = 0
	s2.CompactionRollovers = 0
	s2.LastUsedAt = time.Now()
	st.InsertTurnAndUpsertSession(s2, TurnHistoryEntry{
		TurnIndex:      1,
		CompletedAtMs:  time.Now().UnixMilli() + 200,
		SessionID:      s2.SessionID,
		Mode:           "cold_start",
		Model:          "gemini-4-carbon",
		StopReason:     "end_turn",
		ThinkingTokens: 100,
		Usage: &TurnUsage{
			InputTokens:      2000,
			CachedReadTokens: 0,
			OutputTokens:     300,
			UsageSource:      "db",
		},
	})

	// Hot reuse update + compaction rollover on s2.
	s2.mu.Lock()
	s2.MessageCount = 4
	s2.SessionReuses = 5
	s2.CompactionRollovers = 2
	s2.LastUsedAt = time.Now().Add(time.Second)
	s2.mu.Unlock()
	st.InsertTurnAndUpsertSession(s2, TurnHistoryEntry{
		TurnIndex:      2,
		CompletedAtMs:  time.Now().UnixMilli() + 300,
		SessionID:      s2.SessionID,
		Mode:           "compaction_rollover",
		Model:          "gemini-4-carbon",
		StopReason:     "end_turn",
		ThinkingTokens: 10,
		Usage: &TurnUsage{
			InputTokens:      800,
			CachedReadTokens: 400,
			OutputTokens:     90,
			UsageSource:      "estimate",
		},
	})

	// Regression guard: lower reuse/rollover snapshot must NOT reduce or double-count totals.
	s2Lower, okSnap := captureSessionSnapshot(s2)
	if !okSnap {
		t.Fatal("captureSessionSnapshot failed")
	}
	s2Lower.SessionReuses = 3
	s2Lower.Rollovers = 1
	st.UpsertSessionSnapshot(s2Lower)

	// Cleanup evicted s2 SID -> hot counters flushed to conversations, totals unchanged.
	if err := st.ClearCleanedConversationSids([]string{s2.SessionID}); err != nil {
		t.Fatalf("ClearCleanedConversationSids: %v", err)
	}

	// Render metrics 5 times with custom atomic session gauges hook and verify ZERO additional SQLite queries!
	origHook := prometheusSessionGaugesHook
	var hookCalls atomic.Int32
	prometheusSessionGaugesHook = func(_ *GatewayServer) PrometheusSessionGauges {
		hookCalls.Add(1)
		return PrometheusSessionGauges{
			LiveWorkers:            3,
			HibernatedSessions:     7,
			ParkedCalls:            2,
			CapacityFallbackActive: 1,
		}
	}
	t.Cleanup(func() { prometheusSessionGaugesHook = origHook })

	gs := &GatewayServer{}
	var rendered string
	for i := 0; i < 5; i++ {
		rendered = RenderPrometheusMetrics(gs)
	}
	if hookCalls.Load() != 5 {
		t.Fatalf("expected prometheusSessionGaugesHook called 5 times, got %d", hookCalls.Load())
	}
	if !strings.Contains(rendered, "agy_gateway_live_workers 3\n") ||
		!strings.Contains(rendered, "agy_gateway_hibernated_sessions 7\n") ||
		!strings.Contains(rendered, "agy_gateway_parked_calls 2\n") ||
		!strings.Contains(rendered, "agy_gateway_capacity_fallback_active_sessions 1\n") {
		t.Fatalf("rendered metrics missing hook gauge values:\n%s", rendered)
	}

	// Assert ZERO SQLite queries ran during all scrapes and writes after Init hydration!
	if got := st.promDBQueries.Load(); got != 1 {
		t.Fatalf("expected promDBQueries to stay at 1 after writes and 5 scrapes, got %d", got)
	}

	// Compare in-memory Prometheus counters against direct SQLite ground truth!
	memTurns, memTokens, memComp, memReuses, memOk := st.queryPrometheusTotals()
	if !memOk {
		t.Fatal("expected queryPrometheusTotals ok=true")
	}
	if got := st.promDBQueries.Load(); got != 1 {
		t.Fatalf("expected queryPrometheusTotals to perform 0 DB queries, got %d", got)
	}

	rDB, rel := st.acquireReadDB()
	defer rel()
	sqlTurns := make(map[string]int)
	sqlTokens := make(map[string]int64)
	rows, err := rDB.Query(promTurnsAggregateSQL)
	if err != nil {
		t.Fatalf("ground truth turns query: %v", err)
	}
	for rows.Next() {
		var m, mode, stop, src string
		var cnt int
		var sIn, sCr, sOut, sTh int64
		if err := rows.Scan(&m, &mode, &stop, &src, &cnt, &sIn, &sCr, &sOut, &sTh); err != nil {
			t.Fatalf("scan ground truth turns: %v", err)
		}
		addPromTurnMetrics(sqlTurns, sqlTokens, m, mode, stop, src, cnt, sIn, sCr, sOut, sTh)
	}
	_ = rows.Close()

	var sqlComp, sqlReuses int
	if err := rDB.QueryRow(`
SELECT COALESCE(SUM(MAX(c.compaction_rollovers, COALESCE(h.compaction_rollovers, 0))), 0),
       COALESCE(SUM(MAX(c.session_reuses, COALESCE(h.session_reuses, 0))), 0)
FROM conversations c
LEFT JOIN conversation_hot h ON h.conv_key = c.conv_key AND h.agy_session_id = c.agy_session_id
`).Scan(&sqlComp, &sqlReuses); err != nil {
		t.Fatalf("ground truth conv counters query: %v", err)
	}

	if !reflect.DeepEqual(memTurns, sqlTurns) {
		t.Fatalf("in-memory promTurns mismatch:\n got=%v\nwant=%v", memTurns, sqlTurns)
	}
	if !reflect.DeepEqual(memTokens, sqlTokens) {
		t.Fatalf("in-memory promTokens mismatch:\n got=%v\nwant=%v", memTokens, sqlTokens)
	}
	if memComp != sqlComp || memReuses != sqlReuses {
		t.Fatalf("in-memory conv counters mismatch: got comp=%d reuses=%d, want comp=%d reuses=%d",
			memComp, memReuses, sqlComp, sqlReuses)
	}
	if !strings.Contains(rendered, fmt.Sprintf("agy_gateway_compaction_rollovers_total %d\n", sqlComp)) ||
		!strings.Contains(rendered, fmt.Sprintf("agy_gateway_session_reuses_total %d\n", sqlReuses)) {
		t.Fatalf("rendered metrics missing expected comp/reuse totals:\n%s", rendered)
	}
}

func TestW1_03_ChildMetricsLiteEndpointAndHealthFallback(t *testing.T) {
	t.Run("PrefersMetricsLite", func(t *testing.T) {
		var hitLite, hitHealth atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/internal/metrics-lite":
				hitLite.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"liveWorkers":        2,
					"maxLiveWorkers":     6,
					"hibernatedSessions": 4,
					"promptsInFlight":    1,
					"parkedCalls":        3,
				})
			case "/health":
				hitHealth.Add(1)
				http.Error(w, "should not hit health", http.StatusInternalServerError)
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		snap := scrapeChildWorkerHealthSnap(gwcfg.DashboardPeerConfig{BaseURL: srv.URL}, "")
		if snap.up != 1 || snap.liveWorkers != 2 || snap.maxWorkers != 6 || snap.hibernated != 4 || snap.promptsFlight != 1 || snap.parkedCalls != 3 {
			t.Fatalf("unexpected metrics-lite snap: %+v", snap)
		}
		if hitLite.Load() != 1 || hitHealth.Load() != 0 {
			t.Fatalf("expected 1 metrics-lite hit and 0 health hits, got lite=%d health=%d", hitLite.Load(), hitHealth.Load())
		}
	})

	t.Run("FallsBackToHealthOn404", func(t *testing.T) {
		var hitLite, hitHealth atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/internal/metrics-lite":
				hitLite.Add(1)
				http.NotFound(w, r)
			case "/health":
				hitHealth.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"liveWorkers":             1,
					"maxLiveWorkers":          4,
					"hibernatedSessionsCount": 5,
					"promptsInFlight":         0,
					"parkedCalls":             2,
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		snap := scrapeChildWorkerHealthSnap(gwcfg.DashboardPeerConfig{BaseURL: srv.URL}, "")
		if snap.up != 1 || snap.liveWorkers != 1 || snap.maxWorkers != 4 || snap.hibernated != 5 || snap.parkedCalls != 2 {
			t.Fatalf("unexpected fallback health snap: %+v", snap)
		}
		if hitLite.Load() != 1 || hitHealth.Load() != 1 {
			t.Fatalf("expected 1 metrics-lite hit and 1 health fallback hit, got lite=%d health=%d", hitLite.Load(), hitHealth.Load())
		}
	})
}

func BenchmarkProm_RenderMetrics(b *testing.B) {
	origStore := GlobalStore
	dir := b.TempDir()
	st := &StateStore{}
	st.Init(filepath.Join(dir, "bench_prom.db"))
	GlobalStore = st
	defer func() {
		st.Close()
		GlobalStore = origStore
	}()

	s := NewAcpProjectSession("conv-bench-prom", dir, "sys")
	s.SessionID = "60000000-0000-4000-8000-000000000001"
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.MessageCount = 20
	s.SessionReuses = 10
	s.LastUsedAt = time.Now()
	st.InsertTurnAndUpsertSession(s, TurnHistoryEntry{
		TurnIndex:     1,
		CompletedAtMs: time.Now().UnixMilli(),
		SessionID:     s.SessionID,
		Mode:          "cold_start",
		Model:         "gemini-4-neon",
		StopReason:    "end_turn",
		Usage: &TurnUsage{
			InputTokens:      5000,
			CachedReadTokens: 40000,
			OutputTokens:     500,
			UsageSource:      "db",
		},
	})

	gs := NewGatewayServerWithDeps(nil, st)
	defer gs.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = RenderPrometheusMetrics(gs)
	}
}

func BenchmarkStore_HotTurnUpsert(b *testing.B) {
	dir := b.TempDir()
	st := &StateStore{}
	st.Init(filepath.Join(dir, "bench_store.db"))
	defer st.Close()

	s := NewAcpProjectSession("conv-bench-hot", dir, strings.Repeat("Rule line.\n", 200))
	s.SessionID = "60000000-0000-4000-8000-000000000002"
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.ToolsCatalog = []ToolDef{{Name: "Read", McpName: "ws_read_1", Description: "Read file"}}
	s.InitialToolsCatalog = s.ToolsCatalog
	s.ToolFingerprint = toolCatalogFingerprint(s.ToolsCatalog)
	s.MessageCount = 2
	s.LastUsedAt = time.Now()
	st.UpsertSession(s)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.mu.Lock()
		s.MessageCount = 4 + i*2
		s.SessionReuses = i + 1
		s.ThoughtLevel = "high"
		s.LastUsedAt = time.Now()
		s.mu.Unlock()
		st.UpsertSession(s)
	}
}

func TestW1_A01_HotSystemTextClearSentinelAndLegacyFallback(t *testing.T) {
	dir := t.TempDir()
	st := &StateStore{}
	st.Init(filepath.Join(dir, "w1_a01.db"))
	defer st.Close()

	// Turn 1: persist SystemText = "Role A" into conversations + conversation_hot.
	s := NewAcpProjectSession("conv-a01-clear", dir, "Role A")
	s.SessionID = "70000000-0000-4000-8000-000000000001"
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.MessageCount = 2
	s.LastUsedAt = time.Now()
	st.InsertTurnAndUpsertSession(s, TurnHistoryEntry{
		TurnIndex:     1,
		CompletedAtMs: time.Now().UnixMilli(),
		SessionID:     s.SessionID,
		Mode:          "cold_start",
		Model:         s.ModelID,
		StopReason:    "end_turn",
	})

	// Turn 2: clear SystemText = "" via conversation_hot only (blob sig unchanged).
	s.mu.Lock()
	s.SystemText = ""
	s.MessageCount = 4
	s.SessionReuses = 1
	s.LastUsedAt = time.Now().Add(time.Second)
	s.mu.Unlock()
	st.UpsertSession(s)

	// Verify conversations base row was NOT rewritten (still has "Role A" and msg_count=2),
	// while conversation_hot recorded the explicit empty sentinel.
	var baseMsg int
	var baseSys, hotSys string
	st.mu.Lock()
	_ = st.db.QueryRow(`SELECT msg_count, system_text FROM conversations WHERE conv_key = ?`, s.ConvKey).Scan(&baseMsg, &baseSys)
	_ = st.db.QueryRow(`SELECT latest_system_text FROM conversation_hot WHERE conv_key = ?`, s.ConvKey).Scan(&hotSys)
	st.mu.Unlock()
	if baseMsg != 2 || baseSys != "Role A" {
		t.Fatalf("expected base row untouched (msg=2, sys='Role A'), got msg=%d sys=%q", baseMsg, baseSys)
	}
	if hotSys != hotSystemTextEmptySentinel {
		t.Fatalf("expected conversation_hot.latest_system_text=%q sentinel, got %q", hotSystemTextEmptySentinel, hotSys)
	}

	// Reload via RestoreSingleSession: SystemText MUST be "" (NOT resurrected "Role A").
	restoredSingle := st.RestoreSingleSession(s.ConvKey)
	if restoredSingle == nil {
		t.Fatal("RestoreSingleSession returned nil")
	}
	if restoredSingle.SystemText != "" {
		t.Fatalf("RestoreSingleSession resurrected stale SystemText=%q, want empty", restoredSingle.SystemText)
	}

	// Reload via RestoreDetachedSessions: SystemText MUST also be "".
	gs1 := &GatewayServer{
		Engine:       newMockAcpEngine(),
		Store:        st,
		sessions:     make(map[string]*AcpProjectSession),
		tenants:      make(map[string]*AcpProjectSession),
		cleaningSids: make(map[string]bool),
	}
	if n := st.RestoreDetachedSessions(gs1); n != 1 {
		t.Fatalf("RestoreDetachedSessions restored %d sessions, want 1", n)
	}
	if got := gs1.sessions[s.ConvKey].SystemText; got != "" {
		t.Fatalf("RestoreDetachedSessions resurrected stale SystemText=%q, want empty", got)
	}

	// Legacy row compatibility: h.latest_system_text = '' MUST still fall back to c.system_text = "Role A".
	sLegacy := NewAcpProjectSession("conv-a01-legacy", dir, "Role A")
	sLegacy.SessionID = "70000000-0000-4000-8000-000000000002"
	sLegacy.ModelID = "gemini-4-neon"
	sLegacy.ThoughtLevel = "medium"
	sLegacy.MessageCount = 2
	sLegacy.LastUsedAt = time.Now()
	st.UpsertSession(sLegacy)
	st.mu.Lock()
	_, err := st.db.Exec(`UPDATE conversation_hot SET latest_system_text = '' WHERE conv_key = ?`, sLegacy.ConvKey)
	st.mu.Unlock()
	if err != nil {
		t.Fatalf("update legacy hot row: %v", err)
	}

	restoredLegacy := st.RestoreSingleSession(sLegacy.ConvKey)
	if restoredLegacy == nil {
		t.Fatal("RestoreSingleSession returned nil for legacy row")
	}
	if restoredLegacy.SystemText != "Role A" {
		t.Fatalf("legacy row with empty latest_system_text got SystemText=%q, want 'Role A'", restoredLegacy.SystemText)
	}
	gs2 := &GatewayServer{
		Engine:       newMockAcpEngine(),
		Store:        st,
		sessions:     make(map[string]*AcpProjectSession),
		tenants:      make(map[string]*AcpProjectSession),
		cleaningSids: make(map[string]bool),
	}
	if n := st.RestoreDetachedSessions(gs2); n != 2 {
		t.Fatalf("RestoreDetachedSessions restored %d sessions, want 2", n)
	}
	if got := gs2.sessions[sLegacy.ConvKey].SystemText; got != "Role A" {
		t.Fatalf("RestoreDetachedSessions legacy row got SystemText=%q, want 'Role A'", got)
	}
}

func TestW1_A02_AtomicSessionGaugesEvictionRaceAndMidTurnSync(t *testing.T) {
	t.Run("ConcurrentGetStatsAndReapEvictionZeroZombieLeak", func(t *testing.T) {
		eng := newMockAcpEngine()
		gs := &GatewayServer{
			Engine:       eng,
			Store:        &StateStore{},
			sessions:     make(map[string]*AcpProjectSession),
			tenants:      make(map[string]*AcpProjectSession),
			cleaningSids: make(map[string]bool),
		}

		const nEvict = 24
		evictTargets := make([]*AcpProjectSession, 0, nEvict)
		oldTime := time.Now().Add(-30 * time.Minute)
		gs.mu.Lock()
		for i := 0; i < nEvict; i++ {
			s := NewAcpProjectSession(fmt.Sprintf("conv-a02-evict-%d", i), t.TempDir(), "sys")
			s.HibernatedSessionID = fmt.Sprintf("80000000-0000-4000-8000-%012d", i+1)
			s.persistedInDB = true
			s.LastUsedAt = oldTime
			gs.bindSessionDeps(s)
			gs.sessions[s.ConvKey] = s
			gs.tenants[s.TenantKey] = s
			evictTargets = append(evictTargets, s)
		}
		gs.mu.Unlock()
		gs.reconcileSessionGauges()

		if g := gs.AtomicSessionGauges(); g.HibernatedSessions != nEvict {
			t.Fatalf("initial HibernatedSessions = %d, want %d", g.HibernatedSessions, nEvict)
		}

		// Hammer GetStats, CollectDashboardTelemetry, AtomicSessionGauges, and reapIdleWorkers concurrently.
		var wg sync.WaitGroup
		stopCh := make(chan struct{})
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stopCh:
						return
					default:
						_ = gs.GetStats()
						_, _ = gs.CollectDashboardTelemetry(map[string]bool{})
						_ = gs.AtomicSessionGauges()
					}
				}
			}()
		}

		for i := 0; i < 6; i++ {
			gs.reapIdleWorkers()
			time.Sleep(2 * time.Millisecond)
		}
		close(stopCh)
		wg.Wait()

		// Explicit late stale apply after eviction MUST be rejected (zero zombie resurrection).
		for _, s := range evictTargets {
			if !s.evictedFromPool.Load() {
				t.Fatalf("expected evictedFromPool=true for %s", s.ConvKey)
			}
			gs.applySessionGaugeContrib(s, sessionGaugeContrib{hib: 1}, 999999)
		}

		after := gs.AtomicSessionGauges()
		if after.LiveWorkers != 0 || after.HibernatedSessions != 0 || after.ParkedCalls != 0 || after.CapacityFallbackActive != 0 {
			t.Fatalf("zombie gauge leak detected after eviction: %+v", after)
		}
		gs.gaugeMu.Lock()
		remEntries := len(gs.gaugeBySess)
		gs.gaugeMu.Unlock()
		if remEntries != 0 {
			t.Fatalf("expected 0 gaugeBySess entries after eviction, got %d", remEntries)
		}
	})

	t.Run("MidTurnSyncPhaseAndCapacityFallbackImmediateGaugeUpdate", func(t *testing.T) {
		eng := newMockAcpEngine()
		gs := &GatewayServer{
			Engine:       eng,
			Store:        &StateStore{},
			sessions:     make(map[string]*AcpProjectSession),
			tenants:      make(map[string]*AcpProjectSession),
			cleaningSids: make(map[string]bool),
		}
		s := NewAcpProjectSession("conv-a02-live", t.TempDir(), "sys")
		gs.mu.Lock()
		gs.bindSessionDeps(s)
		gs.sessions[s.ConvKey] = s
		gs.tenants[s.TenantKey] = s
		gs.mu.Unlock()

		// Mid-turn spawn: syncPhaseLocked immediately increments LiveWorkers.
		s.mu.Lock()
		s.SessionID = "81000000-0000-4000-8000-000000000001"
		s.MessageCount = 2
		s.syncPhaseLocked()
		staleSeq := s.gaugeSeq
		s.mu.Unlock()
		if g := gs.AtomicSessionGauges(); g.LiveWorkers != 1 || g.HibernatedSessions != 0 {
			t.Fatalf("expected LiveWorkers=1 immediately after syncPhaseLocked, got %+v", g)
		}

		// Mid-turn parking: syncPhaseLocked immediately updates ParkedCalls even within same/new phase.
		s.mu.Lock()
		s.ParkedCalls["call_1"] = &ParkedMcpCall{Call: ToolCallItem{ID: "call_1", Name: "Bash"}, ResultChan: make(chan map[string]any, 1)}
		s.ParkedCalls["call_2"] = &ParkedMcpCall{Call: ToolCallItem{ID: "call_2", Name: "Read"}, ResultChan: make(chan map[string]any, 1)}
		s.syncPhaseLocked()
		s.mu.Unlock()
		if g := gs.AtomicSessionGauges(); g.ParkedCalls != 2 || g.LiveWorkers != 1 {
			t.Fatalf("expected ParkedCalls=2 immediately after syncPhaseLocked, got %+v", g)
		}

		// Out-of-order older seq MUST NOT overwrite newer ParkedCalls=2 contrib!
		gs.applySessionGaugeContrib(s, sessionGaugeContrib{live: 1, parked: 0}, staleSeq)
		if g := gs.AtomicSessionGauges(); g.ParkedCalls != 2 {
			t.Fatalf("out-of-order stale seq overwrote ParkedCalls: got %+v", g)
		}

		// Capacity fallback arm & clear immediately update CapacityFallbackActive.
		s.mu.Lock()
		s.armCapacityFallbackLocked(s.SessionID, "medium", "capacity_429", time.Now())
		s.mu.Unlock()
		if g := gs.AtomicSessionGauges(); g.CapacityFallbackActive != 1 {
			t.Fatalf("expected CapacityFallbackActive=1 immediately after armCapacityFallbackLocked, got %+v", g)
		}
		s.mu.Lock()
		s.clearCapacityFallbackLocked(true)
		s.mu.Unlock()
		if g := gs.AtomicSessionGauges(); g.CapacityFallbackActive != 0 {
			t.Fatalf("expected CapacityFallbackActive=0 immediately after clearCapacityFallbackLocked, got %+v", g)
		}

		// onEngineExited demotes live session -> hibernated and clears parked calls immediately.
		s.onEngineExited("81000000-0000-4000-8000-000000000001", 0)
		if g := gs.AtomicSessionGauges(); g.LiveWorkers != 0 || g.HibernatedSessions != 1 || g.ParkedCalls != 0 {
			t.Fatalf("expected immediate demotion after onEngineExited, got %+v", g)
		}

		// RestoreDetachedSessions wires onGaugeChange so restored sessions update gauges immediately.
		dir := t.TempDir()
		st := &StateStore{}
		st.Init(filepath.Join(dir, "w1_a02_restore.db"))
		defer st.Close()
		sDisk := NewAcpProjectSession("conv-a02-restored", dir, "sys")
		sDisk.SessionID = "82000000-0000-4000-8000-000000000001"
		sDisk.MessageCount = 2
		sDisk.LastUsedAt = time.Now()
		st.UpsertSession(sDisk)

		gs2 := &GatewayServer{
			Engine:       newMockAcpEngine(),
			Store:        st,
			sessions:     make(map[string]*AcpProjectSession),
			tenants:      make(map[string]*AcpProjectSession),
			cleaningSids: make(map[string]bool),
		}
		if restored := st.RestoreDetachedSessions(gs2); restored != 1 {
			t.Fatalf("RestoreDetachedSessions = %d, want 1", restored)
		}
		if g := gs2.AtomicSessionGauges(); g.HibernatedSessions != 1 || g.LiveWorkers != 0 {
			t.Fatalf("expected HibernatedSessions=1 immediately after RestoreDetachedSessions, got %+v", g)
		}
		rs := gs2.sessions["conv-a02-restored"]
		rs.mu.Lock()
		rs.SessionID = rs.HibernatedSessionID
		rs.HibernatedSessionID = ""
		rs.syncPhaseLocked()
		rs.mu.Unlock()
		if g := gs2.AtomicSessionGauges(); g.LiveWorkers != 1 || g.HibernatedSessions != 0 {
			t.Fatalf("expected restored session syncPhaseLocked to immediately update LiveWorkers=1, got %+v", g)
		}
	})
}

func TestW1_A03_ZeroTurnPersistedCountersAndLockFreeMetrics(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "w1_a03.db")

	// Phase 1: seed 0 rows in `turns`, but persisted compaction_rollovers=4 & session_reuses=9 in conversations/hot.
	seed := &StateStore{}
	seed.Init(dbPath)
	s := NewAcpProjectSession("conv-a03-zero-turns", dir, "sys")
	s.SessionID = "90000000-0000-4000-8000-000000000001"
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.MessageCount = 2
	s.CompactionRollovers = 4
	s.SessionReuses = 9
	s.LastUsedAt = time.Now()
	seed.UpsertSession(s)
	seed.Close()

	// Phase 2: reopen StateStore (hydrates under st.mu in Init) and verify 0-turn persisted counters are kept.
	origGlobal := GlobalStore
	st := &StateStore{}
	st.Init(dbPath)
	GlobalStore = st
	t.Cleanup(func() {
		GlobalStore = origGlobal
		st.Close()
	})

	if got := st.promDBQueries.Load(); got != 1 {
		t.Fatalf("expected exactly 1 DB query at Init hydration, got %d", got)
	}
	_, _, comp, reuses, ok := st.queryPrometheusTotals()
	if !ok {
		t.Fatal("expected queryPrometheusTotals ok=true when hydrated with 0 turns and non-zero conv counters")
	}
	if comp != 4 || reuses != 9 {
		t.Fatalf("expected comp=4 reuses=9, got comp=%d reuses=%d", comp, reuses)
	}

	// RenderPrometheusMetrics must render persisted 4/9 AND live session gauges via lock-free path (0 extra DB queries).
	gs := &GatewayServer{
		Engine:       newMockAcpEngine(),
		Store:        st,
		sessions:     make(map[string]*AcpProjectSession),
		tenants:      make(map[string]*AcpProjectSession),
		cleaningSids: make(map[string]bool),
	}
	sLive := NewAcpProjectSession("conv-a03-live", dir, "sys")
	sLive.SessionID = "90000000-0000-4000-8000-000000000002"
	sLive.CompactionRollovers = 99 // unpersisted in-memory value MUST NOT override hydrated DB totals
	sLive.SessionReuses = 88
	gs.mu.Lock()
	gs.bindSessionDeps(sLive)
	gs.sessions[sLive.ConvKey] = sLive
	gs.tenants[sLive.TenantKey] = sLive
	gs.mu.Unlock()
	gs.syncSessionGauge(sLive)

	rendered := RenderPrometheusMetrics(gs)
	if !strings.Contains(rendered, "agy_gateway_compaction_rollovers_total 4\n") {
		t.Fatalf("missing persisted compaction_rollovers_total 4:\n%s", rendered)
	}
	if !strings.Contains(rendered, "agy_gateway_session_reuses_total 9\n") {
		t.Fatalf("missing persisted session_reuses_total 9:\n%s", rendered)
	}
	if !strings.Contains(rendered, "agy_gateway_live_workers 1\n") {
		t.Fatalf("missing live_workers 1:\n%s", rendered)
	}
	if got := st.promDBQueries.Load(); got != 1 {
		t.Fatalf("expected 0 additional DB queries during RenderPrometheusMetrics, got %d", got)
	}

	// Phase 3: completely empty DB (0 turns, 0 conversations) MUST still return ok=true from queryPrometheusTotals
	// so zero-turn deployments never fall back to scanning gs.sessions.
	emptySt := &StateStore{}
	emptySt.Init(filepath.Join(dir, "w1_a03_empty.db"))
	defer emptySt.Close()
	_, _, eComp, eReuses, eOk := emptySt.queryPrometheusTotals()
	if !eOk || eComp != 0 || eReuses != 0 {
		t.Fatalf("expected empty hydrated DB ok=true comp=0 reuses=0, got ok=%v comp=%d reuses=%d", eOk, eComp, eReuses)
	}
	sNew := NewAcpProjectSession("conv-a03-new", dir, "sys")
	sNew.SessionID = "90000000-0000-4000-8000-000000000003"
	sNew.MessageCount = 2
	sNew.CompactionRollovers = 2
	sNew.SessionReuses = 5
	sNew.LastUsedAt = time.Now()
	emptySt.UpsertSession(sNew)
	_, _, eComp2, eReuses2, eOk2 := emptySt.queryPrometheusTotals()
	if !eOk2 || eComp2 != 2 || eReuses2 != 5 {
		t.Fatalf("expected incremental conv counters ok=true comp=2 reuses=5, got ok=%v comp=%d reuses=%d", eOk2, eComp2, eReuses2)
	}
	if got := emptySt.promDBQueries.Load(); got != 1 {
		t.Fatalf("expected 1 total DB query on empty store after UpsertSession, got %d", got)
	}
}

type failNewSessionMockEngine struct {
	*mockAcpEngine
}

func (e *failNewSessionMockEngine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	if method == "session/new" {
		return nil, errors.New("simulated session/new failure")
	}
	return e.mockAcpEngine.RPC(method, params, timeout)
}

func TestW1_A04_FailedRolloverAndLegacyToolFpDoNotPoisonCache(t *testing.T) {
	catA := []ToolDef{
		{Name: "Bash", McpName: "ws_bash_1", Description: "Run shell"},
	}
	catB := []ToolDef{
		{Name: "Bash", McpName: "ws_bash_1", Description: "Run shell"},
		{Name: "Read", McpName: "ws_read_1", Description: "Read file"},
	}
	fpA := toolCatalogFingerprint(catA)
	fpB := toolCatalogFingerprint(catB)
	if fpA == fpB {
		t.Fatal("expected distinct fingerprints for catA and catB")
	}

	t.Run("LegacyToolFpDoesNotPoisonCachedCurToolsFp", func(t *testing.T) {
		s := NewAcpProjectSession("conv-a04-legacy", t.TempDir(), "sys")
		s.SessionID = "a0000000-0000-4000-8000-000000000001"
		s.MessageCount = 2
		s.InitialToolsCatalog = append([]ToolDef(nil), catA...)
		s.ToolsCatalog = append([]ToolDef(nil), catB...)
		s.ToolFingerprint = "legacy-non-sha-fp-v0" // stale/legacy fp!

		snap, ok := captureSessionSnapshot(s)
		if !ok {
			t.Fatal("captureSessionSnapshot returned false")
		}
		if s.cachedCurToolsFp != fpB {
			t.Fatalf("cachedCurToolsFp poisoned by legacy ToolFingerprint: got %q, want %q", s.cachedCurToolsFp, fpB)
		}
		if !strings.Contains(snap.CurToolsJSON, "ws_read_1") {
			t.Fatalf("expected CurToolsJSON to serialize catB, got %q", snap.CurToolsJSON)
		}

		// Even when ToolsCatalog matches InitialToolsCatalog with stale ToolFingerprint=fpB,
		// captureSessionSnapshot must compute true fpA and deduplicate CurToolsJSON.
		s.mu.Lock()
		s.ToolsCatalog = append([]ToolDef(nil), catA...)
		s.ToolFingerprint = fpB // intentionally mismatched stale ToolFingerprint
		s.mu.Unlock()
		snap2, ok2 := captureSessionSnapshot(s)
		if !ok2 {
			t.Fatal("captureSessionSnapshot (2) returned false")
		}
		if s.cachedCurToolsFp != fpA {
			t.Fatalf("cachedCurToolsFp poisoned on identical catalog: got %q, want %q", s.cachedCurToolsFp, fpA)
		}
		if snap2.CurToolsJSON != "" {
			t.Fatalf("expected deduplicated CurToolsJSON='' when matching InitialToolsCatalog, got %q", snap2.CurToolsJSON)
		}
	})

	t.Run("FailedOpenFreshSessionUpdatesToolFingerprintImmediately", func(t *testing.T) {
		eng := &failNewSessionMockEngine{mockAcpEngine: newMockAcpEngine()}
		s := NewAcpProjectSession("conv-a04-fail-rollover", t.TempDir(), "sys")
		s.Engine = eng
		s.SessionID = "a0000000-0000-4000-8000-000000000002"
		s.MessageCount = 2
		s.InitialToolsCatalog = append([]ToolDef(nil), catA...)
		s.ToolsCatalog = append([]ToolDef(nil), catA...)
		s.ToolFingerprint = fpA

		err := s.openFreshSession(catB, "medium")
		if err == nil {
			t.Fatal("expected openFreshSession to fail with simulated error")
		}
		s.mu.Lock()
		gotToolFp := s.ToolFingerprint
		s.mu.Unlock()
		if gotToolFp != fpB {
			t.Fatalf("failed openFreshSession left stale ToolFingerprint=%q, want %q", gotToolFp, fpB)
		}
		// Subsequent snapshot capture must also cache fpB cleanly (not poisoned by old fpA).
		s.mu.Lock()
		s.HibernatedSessionID = "a0000000-0000-4000-8000-000000000002"
		s.mu.Unlock()
		if _, ok := captureSessionSnapshot(s); !ok {
			t.Fatal("captureSessionSnapshot after failed rollover returned false")
		}
		if s.cachedCurToolsFp != fpB || s.cachedInitToolsFp != fpB {
			t.Fatalf("expected cached init/cur fp=%q after failed rollover, got init=%q cur=%q", fpB, s.cachedInitToolsFp, s.cachedCurToolsFp)
		}
	})
}
