package main

import (
	"bytes"
	"compress/gzip"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func makeW2LargeToolCatalog(count int) []ToolDef {
	tools := make([]ToolDef, count)
	pad := strings.Repeat("parameter_schema_description_block_", 40)
	for i := range tools {
		tools[i] = ToolDef{
			Name:        fmt.Sprintf("tool_op_%02d", i),
			McpName:     fmt.Sprintf("ws_op_%02d_abcdef012345", i),
			Description: fmt.Sprintf("Execute workspace operation %d. %s", i, pad),
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path": map[string]any{"type": "string", "description": pad},
					"mode": map[string]any{"type": "string", "enum": []any{"read", "write", "check"}},
				},
			},
		}
	}
	return tools
}

func TestW2_02_VersionSplittingAndFastLoadKnownGatewaySids(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "w2_versions.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	conv0 := st.ConvVersion()
	turns0 := st.TurnsVersion()
	usage0 := st.UsageVersion()
	sid0 := st.SidSetVersion()
	tu0 := st.TurnsAndUsageVersion()
	if st.Version() != conv0+turns0+usage0+sid0 {
		t.Fatalf("Version()=%d != sum(%d,%d,%d,%d)", st.Version(), conv0, turns0, usage0, sid0)
	}
	if tu0 != turns0+usage0 {
		t.Fatalf("TurnsAndUsageVersion()=%d != turns(%d)+usage(%d)", tu0, turns0, usage0)
	}

	// Cold upsert of a session bumps convVersion and sidSetVersion (brand-new SID),
	// and MUST NOT bump turnsVersion or usageVersion.
	s := NewAcpProjectSession("sid:w2-ver:u:1", dir, "system prompt")
	s.SessionID = "a1000000-0000-4000-8000-000000000001"
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.MessageCount = 1
	s.LastUsedAt = time.Now()
	st.UpsertSession(s)

	if st.ConvVersion() <= conv0 {
		t.Fatalf("expected ConvVersion to advance after UpsertSession: %d -> %d", conv0, st.ConvVersion())
	}
	if st.SidSetVersion() <= sid0 {
		t.Fatalf("expected SidSetVersion to advance for brand-new SID: %d -> %d", sid0, st.SidSetVersion())
	}
	if st.TurnsVersion() != turns0 || st.UsageVersion() != usage0 || st.TurnsAndUsageVersion() != tu0 {
		t.Fatalf("UpsertSession unexpectedly bumped turns/usage versions: turns=%d/%d usage=%d/%d tu=%d/%d",
			st.TurnsVersion(), turns0, st.UsageVersion(), usage0, st.TurnsAndUsageVersion(), tu0)
	}

	// 25 subsequent hot session snapshots MUST bump ConvVersion ONLY, leaving
	// TurnsVersion, UsageVersion, TurnsAndUsageVersion, and SidSetVersion untouched.
	sidAfterCold := st.SidSetVersion()
	convBeforeHot := st.ConvVersion()
	for i := 2; i <= 26; i++ {
		s.mu.Lock()
		s.MessageCount = i
		s.SessionReuses = i - 1
		s.LastUsedAt = time.Now().Add(time.Duration(i) * time.Millisecond)
		s.mu.Unlock()
		st.UpsertSession(s)
	}
	if st.ConvVersion() <= convBeforeHot {
		t.Fatalf("expected hot snapshots to bump ConvVersion: before=%d after=%d", convBeforeHot, st.ConvVersion())
	}
	if st.TurnsAndUsageVersion() != tu0 {
		t.Fatalf("hot snapshots MUST NOT bust TurnsAndUsageVersion: got %d want %d", st.TurnsAndUsageVersion(), tu0)
	}
	if st.SidSetVersion() != sidAfterCold {
		t.Fatalf("hot snapshots with existing SID MUST NOT bump SidSetVersion: got %d want %d", st.SidSetVersion(), sidAfterCold)
	}

	// InsertTurn bumps TurnsVersion + TurnsAndUsageVersion without bumping UsageVersion.
	st.InsertTurn(s.ConvKey, TurnHistoryEntry{
		TurnIndex:     1,
		CompletedAtMs: time.Now().UnixMilli(),
		SessionID:     s.SessionID,
		Mode:          "warm_reuse",
		Model:         s.ModelID,
		StopReason:    "end_turn",
	})
	if st.TurnsVersion() != turns0+1 || st.UsageVersion() != usage0 || st.TurnsAndUsageVersion() != tu0+1 {
		t.Fatalf("InsertTurn version mismatch: turns=%d usage=%d tu=%d", st.TurnsVersion(), st.UsageVersion(), st.TurnsAndUsageVersion())
	}

	// persistUsageBatch bumps UsageVersion + TurnsAndUsageVersion without bumping ConvVersion/TurnsVersion.
	convPreUsage := st.ConvVersion()
	turnsPreUsage := st.TurnsVersion()
	tuPreUsage := st.TurnsAndUsageVersion()
	tsSec := time.Now().Unix()
	if _, err := st.persistUsageBatch(s.SessionID, cursorMeta{lastStepIdx: 1}, []ParsedModelStep{
		{
			SessionID:      s.SessionID,
			StepIdx:        1,
			SourceCategory: "CLAUDE_GW",
			TsSec:          tsSec,
			ModelID:        "gemini-4-neon",
			RawIn:          1000,
			RawCr:          500,
			OutTok:         200,
			CostUsd:        0.05,
			SavedUsd:       0.02,
		},
	}); err != nil {
		t.Fatalf("persistUsageBatch: %v", err)
	}
	if st.UsageVersion() != usage0+1 || st.TurnsAndUsageVersion() != tuPreUsage+1 {
		t.Fatalf("persistUsageBatch did not advance UsageVersion/TurnsAndUsageVersion: usage=%d tu=%d", st.UsageVersion(), st.TurnsAndUsageVersion())
	}
	if st.ConvVersion() != convPreUsage || st.TurnsVersion() != turnsPreUsage {
		t.Fatalf("persistUsageBatch unexpectedly bumped conv/turns versions")
	}

	// Verify idempotent usage_hourly_rollup helper.
	n1, err := st.RefreshUsageHourlyRollup(0)
	if err != nil || n1 != 1 {
		t.Fatalf("RefreshUsageHourlyRollup #1: n=%d err=%v", n1, err)
	}
	n2, err := st.RefreshUsageHourlyRollup(tsSec)
	if err != nil || n2 != 1 {
		t.Fatalf("RefreshUsageHourlyRollup #2: n=%d err=%v", n2, err)
	}
	var rollSteps int
	var rollIn int64
	st.mu.Lock()
	err = st.db.QueryRow(`SELECT steps_count, raw_in FROM usage_hourly_rollup WHERE source_cat = 'CLAUDE_GW' AND model_id = 'gemini-4-neon'`).Scan(&rollSteps, &rollIn)
	st.mu.Unlock()
	if err != nil || rollSteps != 1 || rollIn != 1000 {
		t.Fatalf("unexpected usage_hourly_rollup row: steps=%d rawIn=%d err=%v", rollSteps, rollIn, err)
	}

	// Verify LoadKnownGatewaySids sees unflushed pendingKnownSids + pendingSnaps WITHOUT calling Flush()!
	unflushedSid := "a1000000-0000-4000-8000-000000000099"
	unflushedSnapSid := "a1000000-0000-4000-8000-000000000098"
	st.snapMu.Lock()
	if st.pendingKnownSids == nil {
		st.pendingKnownSids = make(map[string]struct{})
	}
	st.pendingKnownSids[unflushedSid] = struct{}{}
	if st.pendingSnaps == nil {
		st.pendingSnaps = make(map[string]SessionSnapshot)
	}
	st.pendingSnaps["sid:unflushed:u:1"] = SessionSnapshot{
		ConvKey:   "sid:unflushed:u:1",
		SessionID: unflushedSnapSid,
	}
	st.snapMu.Unlock()

	known := make(map[string]bool)
	st.LoadKnownGatewaySids(known)
	if !known[s.SessionID] || !known[unflushedSid] || !known[unflushedSnapSid] {
		t.Fatalf("LoadKnownGatewaySids missing expected SIDs: got=%+v", known)
	}
	// Prove LoadKnownGatewaySids did NOT call Flush() (pending maps remain untouched).
	st.snapMu.Lock()
	stillPendingKnown := len(st.pendingKnownSids)
	stillPendingSnaps := len(st.pendingSnaps)
	delete(st.pendingKnownSids, unflushedSid)
	delete(st.pendingSnaps, "sid:unflushed:u:1")
	st.snapMu.Unlock()
	if stillPendingKnown == 0 || stillPendingSnaps == 0 {
		t.Fatalf("LoadKnownGatewaySids unexpectedly flushed pending queues: known=%d snaps=%d", stillPendingKnown, stillPendingSnaps)
	}

	// Verify query plan on known_gateway_sids has ZERO UNION and ZERO TEMP B-TREE.
	rDB, rel := st.acquireReadDB()
	defer rel()
	plan := strings.Join(explainQueryPlanLines(t, rDB, `SELECT session_id FROM known_gateway_sids WHERE session_id != ''`), " | ")
	if strings.Contains(strings.ToUpper(plan), "TEMP B-TREE") || strings.Contains(strings.ToUpper(plan), "COMPOUND") {
		t.Fatalf("expected simple direct scan on known_gateway_sids, got plan: %s", plan)
	}
}

func TestW2_03_BlobCASDeduplicationCompressionRoundTripAndLegacyFallback(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "w2_cas.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	tools := makeW2LargeToolCatalog(25)
	sysPrompt := strings.Repeat("System instruction line for deterministic CAS deduplication verification.\n", 250) // ~18 KB
	appendPrompt := strings.Repeat("Append instruction context block for session bootstrap.\n", 80)                 // ~4.5 KB

	// Persist 200 sessions sharing the same tool catalog, system prompt, and append prompt.
	const numSessions = 200
	now := time.Now()
	var totalRawBytes int64
	var sampleConvKey string
	for i := 0; i < numSessions; i++ {
		ck := fmt.Sprintf("sid:cas-shared-%03d:u:1", i)
		if i == 0 {
			sampleConvKey = ck
		}
		s := NewAcpProjectSession(ck, dir, sysPrompt)
		s.SessionID = fmt.Sprintf("b2000000-0000-4000-8000-%012d", i+1)
		s.ModelID = "gemini-4-neon"
		s.ThoughtLevel = "medium"
		s.InitialSystemText = sysPrompt
		s.InitialAppendPrompt = appendPrompt
		s.InitialToolsCatalog = tools
		s.ToolsCatalog = tools
		s.ToolFingerprint = toolCatalogFingerprint(tools)
		s.HistoryFingerprint = fmt.Sprintf("hfp-%03d", i)
		s.MessageCount = 2
		s.LastUsedAt = now
		snap, ok := captureSessionSnapshotForStore(s, st)
		if !ok {
			t.Fatalf("captureSessionSnapshotForStore failed on session %d", i)
		}
		totalRawBytes += int64(len(snap.InitToolsJSON) + len(snap.SystemText) + len(snap.InitSystemText) + len(snap.InitAppendPrompt))
		st.UpsertSessionSnapshot(snap)
	}

	// Checkpoint WAL so the main DB file reflects exact persisted size.
	st.mu.Lock()
	_, _ = st.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE);`)
	var casCount int
	var inlineInitTools, casInitTools, inlineSys, casSys string
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM blob_cas`).Scan(&casCount)
	_ = st.db.QueryRow(`SELECT init_tools_json, init_tools_cas, system_text, system_text_cas FROM conversations WHERE conv_key = ?`, sampleConvKey).
		Scan(&inlineInitTools, &casInitTools, &inlineSys, &casSys)
	st.mu.Unlock()

	if casCount != 3 {
		t.Fatalf("expected exactly 3 deduplicated blob_cas rows (tools, sysPrompt, appendPrompt), got %d", casCount)
	}
	if inlineInitTools != "" || len(casInitTools) != 64 || inlineSys != "" || len(casSys) != 64 {
		t.Fatalf("expected large blobs offloaded to CAS with empty inline columns: inlineTools=%d casTools=%q inlineSys=%d casSys=%q",
			len(inlineInitTools), casInitTools, len(inlineSys), casSys)
	}
	if casSys != sha256HexString(sysPrompt) {
		t.Fatalf("system_text_cas is not deterministic SHA-256: got=%q want=%q", casSys, sha256HexString(sysPrompt))
	}

	info, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat db: %v", err)
	}
	ratio := float64(totalRawBytes) / float64(info.Size())
	t.Logf("blob_cas 200-session size ratio: raw=%d bytes vs sqlite_db=%d bytes (%.1fx smaller, blob_cas_rows=%d)",
		totalRawBytes, info.Size(), ratio, casCount)
	if ratio < 10.0 {
		t.Fatalf("expected >10x DB size reduction for 200 shared sessions, got %.2fx (raw=%d db=%d)", ratio, totalRawBytes, info.Size())
	}

	// Lossless round-trip restore.
	restored := st.RestoreSingleSession(sampleConvKey)
	if restored == nil {
		t.Fatal("RestoreSingleSession returned nil")
	}
	if restored.SystemText != sysPrompt || restored.InitialSystemText != sysPrompt || restored.InitialAppendPrompt != appendPrompt {
		t.Fatalf("restored prompts mismatch: sys=%d initSys=%d append=%d",
			len(restored.SystemText), len(restored.InitialSystemText), len(restored.InitialAppendPrompt))
	}
	if len(restored.InitialToolsCatalog) != len(tools) || len(restored.ToolsCatalog) != len(tools) {
		t.Fatalf("restored tool catalogs mismatch: init=%d cur=%d want=%d",
			len(restored.InitialToolsCatalog), len(restored.ToolsCatalog), len(tools))
	}

	// Hot turn volatile large SystemText (>=512B) + W1-A-01 empty sentinel compatibility on CAS base!
	sHot := NewAcpProjectSession("sid:cas-hot-sentinel:u:1", dir, sysPrompt)
	sHot.SessionID = "b2000000-0000-4000-8000-999999999901"
	sHot.ModelID = "gemini-4-neon"
	sHot.ThoughtLevel = "medium"
	sHot.InitialSystemText = sysPrompt
	sHot.MessageCount = 2
	sHot.LastUsedAt = now
	st.UpsertSession(sHot)

	volatileLargeSys := strings.Repeat("Volatile dynamic turn system text payload.\n", 40)
	sHot.mu.Lock()
	sHot.SystemText = volatileLargeSys
	sHot.MessageCount = 4
	sHot.LastUsedAt = now.Add(time.Second)
	sHot.mu.Unlock()
	st.UpsertSession(sHot)

	restoredVolatile := st.RestoreSingleSession(sHot.ConvKey)
	if restoredVolatile == nil || restoredVolatile.SystemText != volatileLargeSys {
		t.Fatalf("volatile large hot SystemText restore mismatch: gotLen=%d wantLen=%d", len(restoredVolatile.SystemText), len(volatileLargeSys))
	}

	// Clear SystemText to "" on hot turn -> W1-A-01 sentinel MUST win over CAS base!
	sHot.mu.Lock()
	sHot.SystemText = ""
	sHot.MessageCount = 6
	sHot.LastUsedAt = now.Add(2 * time.Second)
	sHot.mu.Unlock()
	st.UpsertSession(sHot)

	restoredCleared := st.RestoreSingleSession(sHot.ConvKey)
	if restoredCleared == nil || restoredCleared.SystemText != "" {
		t.Fatalf("W1-A-01 cleared SystemText sentinel failed against CAS base: got=%q", restoredCleared.SystemText)
	}

	// ClearCleanedConversationSids MUST clear BOTH inline blobs and *_cas refs.
	if err := st.ClearCleanedConversationSids([]string{sHot.SessionID}); err != nil {
		t.Fatalf("ClearCleanedConversationSids: %v", err)
	}
	var cSysInline, cSysCAS, cInitSysCAS string
	st.mu.Lock()
	_ = st.db.QueryRow(`SELECT system_text, system_text_cas, init_system_text_cas FROM conversations WHERE conv_key = ?`, sHot.ConvKey).
		Scan(&cSysInline, &cSysCAS, &cInitSysCAS)
	st.mu.Unlock()
	if cSysInline != "" || cSysCAS != "" || cInitSysCAS != "" {
		t.Fatalf("ClearCleanedConversationSids left blobs/cas behind: inline=%q cas=%q initCas=%q", cSysInline, cSysCAS, cInitSysCAS)
	}

	// Legacy pre-W2 inline row fallback (empty *_cas, populated inline text).
	legacySys := strings.Repeat("Legacy pre-W2 inline system prompt text.\n", 30)
	legacyTools := `[{"name":"LegacyRead","mcpName":"ws_legacy_read"}]`
	st.mu.Lock()
	_, err = st.db.Exec(`
INSERT INTO conversations (
	conv_key, agy_session_id, tenant_key, cwd, model_id, thought_level, tool_fp,
	init_tools_json, cur_tools_json, system_text, init_system_text, init_append_prompt,
	msg_count, history_fp, state, created_at_ms, updated_at_ms
) VALUES ('sid:legacy-inline:u:1', 'b2000000-0000-4000-8000-999999999902', 'tk-legacy', ?, 'gemini-4-neon', 'medium', 'fp-leg', ?, ?, ?, ?, '', 2, 'hfp-leg', 'Detached', ?, ?)
`, dir, legacyTools, legacyTools, legacySys, legacySys, now.UnixMilli(), now.UnixMilli())
	st.mu.Unlock()
	if err != nil {
		t.Fatalf("insert legacy inline row: %v", err)
	}
	restoredLegacy := st.RestoreSingleSession("sid:legacy-inline:u:1")
	if restoredLegacy == nil || restoredLegacy.SystemText != legacySys || len(restoredLegacy.InitialToolsCatalog) != 1 || restoredLegacy.InitialToolsCatalog[0].Name != "LegacyRead" {
		t.Fatalf("legacy inline fallback failed: %+v", restoredLegacy)
	}

	// Bounded decompression guard rejects zip-bomb payloads exceeding maxBlobCASDecompressedBytes.
	var bombBuf bytes.Buffer
	gz, _ := gzip.NewWriterLevel(&bombBuf, gzip.BestCompression)
	chunk := bytes.Repeat([]byte("A"), 1<<20)
	for i := 0; i < 17; i++ {
		_, _ = gz.Write(chunk)
	}
	_ = gz.Close()
	if _, dErr := decompressBlobCAS(bombBuf.Bytes()); dErr == nil {
		t.Fatal("expected decompressBlobCAS to reject oversized payload (>16 MiB)")
	}
}

func TestW2_03_CompactExpired7dRetentionCASGCAndVacuumMigration(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "w2_compact.db")
	st := &StateStore{}
	st.Init(dbPath)

	// Fresh DB must enable auto_vacuum=INCREMENTAL (2) and drop dead turns indexes.
	var avMode int
	var deadIdxCnt int
	st.mu.Lock()
	_ = st.db.QueryRow(`PRAGMA auto_vacuum`).Scan(&avMode)
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name IN ('idx_turns_completed', 'idx_turns_conv')`).Scan(&deadIdxCnt)
	st.mu.Unlock()
	if avMode != 2 {
		t.Fatalf("expected fresh DB auto_vacuum=2 (INCREMENTAL), got %d", avMode)
	}
	if deadIdxCnt != 0 {
		t.Fatalf("expected dead indexes idx_turns_completed/idx_turns_conv dropped, found %d", deadIdxCnt)
	}

	now := time.Now()
	oldSys := strings.Repeat("Expired 8-day system prompt blob for GC test.\n", 30)
	keepSys := strings.Repeat("Active 5-day system prompt blob to retain.\n", 30)
	recentUnrefSys := strings.Repeat("Freshly inserted unreferenced blob within 5m safety window.\n", 30)

	// 8-day-old row (expired under 7d floor, would NOT have been compacted under old 14d floor).
	st.UpsertSessionSnapshot(SessionSnapshot{
		ConvKey:        "sid:exp-8d:u:1",
		SessionID:      "c3000000-0000-4000-8000-000000000001",
		TenantKey:      "tk-exp",
		Cwd:            dir,
		ModelID:        "gemini-4-neon",
		ThoughtLevel:   "medium",
		SystemText:     oldSys,
		InitSystemText: oldSys,
		MsgCount:       2,
		HistoryFp:      "hfp-exp",
		State:          "Detached",
		CreatedAtMs:    now.Add(-8 * 24 * time.Hour).UnixMilli(),
		UpdatedAtMs:    now.Add(-8 * 24 * time.Hour).UnixMilli(),
	})
	// 5-day-old row (within 7d floor -> MUST be retained!).
	st.UpsertSessionSnapshot(SessionSnapshot{
		ConvKey:        "sid:keep-5d:u:1",
		SessionID:      "c3000000-0000-4000-8000-000000000002",
		TenantKey:      "tk-keep",
		Cwd:            dir,
		ModelID:        "gemini-4-neon",
		ThoughtLevel:   "medium",
		SystemText:     keepSys,
		InitSystemText: keepSys,
		MsgCount:       2,
		HistoryFp:      "hfp-keep",
		State:          "Detached",
		CreatedAtMs:    now.Add(-5 * 24 * time.Hour).UnixMilli(),
		UpdatedAtMs:    now.Add(-5 * 24 * time.Hour).UnixMilli(),
	})

	// Age oldSys's blob_cas last_ref_ms past the 5m safety margin and insert a fresh unreferenced
	// blob within the 5m safety margin to verify GC respects both reference liveness and margin.
	oldHash := sha256HexString(oldSys)
	keepHash := sha256HexString(keepSys)
	freshHash := sha256HexString(recentUnrefSys)
	freshZ, _ := compressBlobCAS(recentUnrefSys)
	st.mu.Lock()
	_, _ = st.db.Exec(`UPDATE blob_cas SET last_ref_ms = ? WHERE sha256 = ?`, now.Add(-10*time.Minute).UnixMilli(), oldHash)
	_, _ = st.db.Exec(`UPDATE blob_cas SET last_ref_ms = ? WHERE sha256 = ?`, now.Add(-10*time.Minute).UnixMilli(), keepHash)
	_, _ = st.db.Exec(`INSERT INTO blob_cas (sha256, zblob, last_ref_ms) VALUES (?, ?, ?)`, freshHash, freshZ, now.Add(-1*time.Minute).UnixMilli())
	st.mu.Unlock()

	// keepDays=3 enforces the 7-day floor (not 14d!): 8d row compacted, 5d row kept.
	compacted, err := st.CompactExpiredData(now, 3)
	if err != nil || compacted != 1 {
		t.Fatalf("CompactExpiredData(now, 3): compacted=%d err=%v, want 1", compacted, err)
	}

	var hasOld, hasKeep, hasFresh int
	st.mu.Lock()
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM blob_cas WHERE sha256 = ?`, oldHash).Scan(&hasOld)
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM blob_cas WHERE sha256 = ?`, keepHash).Scan(&hasKeep)
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM blob_cas WHERE sha256 = ?`, freshHash).Scan(&hasFresh)
	st.mu.Unlock()
	if hasOld != 0 {
		t.Fatal("expected unreferenced expired blob_cas entry to be garbage collected")
	}
	if hasKeep != 1 {
		t.Fatal("expected referenced 5d blob_cas entry to be preserved")
	}
	if hasFresh != 1 {
		t.Fatal("expected unreferenced blob_cas entry within 5m safety margin to be preserved")
	}
	st.Close()

	// Verify boot migration upgrades a fragmented legacy auto_vacuum=0 DB (>25% freelist) to INCREMENTAL.
	legacyPath := filepath.Join(dir, "legacy_av0.db")
	rawDB, err := sql.Open("sqlite", sqliteFileURI(legacyPath, "_pragma=journal_mode(WAL)&_pragma=auto_vacuum(NONE)"))
	if err != nil {
		t.Fatalf("open legacy_av0.db: %v", err)
	}
	_, _ = rawDB.Exec(`CREATE TABLE scratch (id INTEGER PRIMARY KEY, payload TEXT);`)
	_, _ = rawDB.Exec(`
CREATE TABLE turns (
	id INTEGER PRIMARY KEY, conv_key TEXT NOT NULL, agy_session_id TEXT NOT NULL,
	turn_idx INTEGER NOT NULL, mode TEXT NOT NULL, model_id TEXT NOT NULL,
	thought_level TEXT NOT NULL, stop_reason TEXT NOT NULL, elapsed_ms INTEGER NOT NULL,
	ttft_ms INTEGER NOT NULL, tps REAL NOT NULL, in_tok INTEGER NOT NULL,
	cached_tok INTEGER NOT NULL, out_tok INTEGER NOT NULL, thinking_tok INTEGER NOT NULL,
	steps_in_prompt INTEGER NOT NULL, usage_source TEXT NOT NULL, completed_at_ms INTEGER NOT NULL
);`)
	_, _ = rawDB.Exec(`CREATE INDEX idx_turns_completed ON turns(completed_at_ms DESC);`)
	_, _ = rawDB.Exec(`CREATE INDEX idx_turns_conv ON turns(conv_key, turn_idx);`)
	bigVal := strings.Repeat("Z", 8192)
	tx, _ := rawDB.Begin()
	for i := 0; i < 64; i++ {
		_, _ = tx.Exec(`INSERT INTO scratch (payload) VALUES (?)`, bigVal)
	}
	_ = tx.Commit()
	// Delete >75% of rows to create >25% freelist pages.
	_, _ = rawDB.Exec(`DELETE FROM scratch WHERE id <= 55;`)
	_, _ = rawDB.Exec(`PRAGMA wal_checkpoint(TRUNCATE);`)
	var preAV int
	var preFree, prePages int64
	_ = rawDB.QueryRow(`PRAGMA auto_vacuum`).Scan(&preAV)
	_ = rawDB.QueryRow(`PRAGMA freelist_count`).Scan(&preFree)
	_ = rawDB.QueryRow(`PRAGMA page_count`).Scan(&prePages)
	_ = rawDB.Close()
	if preAV != 0 || preFree*4 <= prePages {
		t.Fatalf("expected legacy test DB auto_vacuum=0 with >25%% freelist, got av=%d free=%d pages=%d", preAV, preFree, prePages)
	}

	origMin := autoVacuumMigrateMinBytes
	autoVacuumMigrateMinBytes = 64 * 1024 // 64 KiB for fast unit test
	t.Cleanup(func() { autoVacuumMigrateMinBytes = origMin })

	stMig := &StateStore{}
	stMig.Init(legacyPath)
	defer stMig.Close()
	var postAV int
	var postFree int64
	var postDeadIdx int
	stMig.mu.Lock()
	_ = stMig.db.QueryRow(`PRAGMA auto_vacuum`).Scan(&postAV)
	_ = stMig.db.QueryRow(`PRAGMA freelist_count`).Scan(&postFree)
	_ = stMig.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name IN ('idx_turns_completed', 'idx_turns_conv')`).Scan(&postDeadIdx)
	stMig.mu.Unlock()
	if postAV != 2 || postFree != 0 {
		t.Fatalf("expected legacy DB migrated to auto_vacuum=2 with 0 freelist, got av=%d free=%d", postAV, postFree)
	}
	if postDeadIdx != 0 {
		t.Fatalf("expected legacy dead indexes dropped on Init, found %d", postDeadIdx)
	}
}

func TestW2_04_TwoPhaseCoveringIndexRestoreAndPendingSnapsNoFlush(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "w2_restore.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	now := time.Now()
	// Seed committed explicit sid: and headerless fp: sessions.
	st.UpsertSessionSnapshot(SessionSnapshot{
		ConvKey:      "sid:proj-alpha:u:1111",
		SessionID:    "d4000000-0000-4000-8000-000000000001",
		TenantKey:    "tk-alpha",
		Cwd:          dir,
		ModelID:      "gemini-4-neon",
		ThoughtLevel: "medium",
		SystemText:   "alpha sys",
		MsgCount:     4,
		HistoryFp:    "hfp-alpha-committed",
		State:        "Detached",
		CreatedAtMs:  now.Add(-time.Hour).UnixMilli(),
		UpdatedAtMs:  now.Add(-time.Minute).UnixMilli(),
	})
	st.UpsertSessionSnapshot(SessionSnapshot{
		ConvKey:      "fp:hash1:ag:code:u:2222",
		SessionID:    "d4000000-0000-4000-8000-000000000002",
		TenantKey:    "tk-fp",
		Cwd:          dir,
		ModelID:      "gemini-4-carbon",
		ThoughtLevel: "high",
		SystemText:   "fp sys",
		MsgCount:     3,
		HistoryFp:    "hfp-fp-committed",
		State:        "Detached",
		CreatedAtMs:  now.Add(-time.Hour).UnixMilli(),
		UpdatedAtMs:  now.Add(-time.Minute).UnixMilli(),
	})

	// 1. Verify EXPLAIN QUERY PLAN uses COVERING INDEX idx_conv_hot_lookup with ZERO full table scan & ZERO temp B-tree!
	rDB, rel := st.acquireReadDB()
	cutoffMs := now.Add(-7 * 24 * time.Hour).UnixMilli()
	for _, tc := range []struct {
		name  string
		query string
		args  []any
	}{
		{"restoreIdentityHotLookupSQL", restoreIdentityHotLookupSQL, []any{"hfp-alpha-committed", dir, cutoffMs}},
		{"restoreFpHotLookupSQL", restoreFpHotLookupSQL, []any{"hfp-fp-committed", dir, cutoffMs, 10}},
	} {
		lines := explainQueryPlanLines(t, rDB, tc.query, tc.args...)
		joined := strings.Join(lines, " | ")
		upper := strings.ToUpper(joined)
		if !strings.Contains(joined, "idx_conv_hot_lookup") {
			rel()
			t.Fatalf("%s did not use idx_conv_hot_lookup: %s", tc.name, joined)
		}
		if !strings.Contains(upper, "COVERING INDEX") {
			rel()
			t.Fatalf("%s did not use COVERING INDEX: %s", tc.name, joined)
		}
		if strings.Contains(upper, "TEMP B-TREE") {
			rel()
			t.Fatalf("%s unexpectedly used TEMP B-TREE: %s", tc.name, joined)
		}
		if strings.Contains(upper, "SCAN ") {
			rel()
			t.Fatalf("%s unexpectedly performed table/index SCAN: %s", tc.name, joined)
		}
	}
	rel()

	// 2. Verify committed 2-phase restores return exact sessions.
	gotIdent := st.RestoreSessionByIdentityFingerprint("sid:proj-alpha", dir, "", "hfp-alpha-committed")
	if gotIdent == nil || gotIdent.HibernatedSessionID != "d4000000-0000-4000-8000-000000000001" || gotIdent.SystemText != "alpha sys" {
		t.Fatalf("RestoreSessionByIdentityFingerprint committed failed: %+v", gotIdent)
	}
	gotFp := st.RestoreFpSessionByHistoryFingerprint("code", dir, "hfp-fp-committed", 6)
	if gotFp == nil || gotFp.HibernatedSessionID != "d4000000-0000-4000-8000-000000000002" || gotFp.SystemText != "fp sys" {
		t.Fatalf("RestoreFpSessionByHistoryFingerprint committed failed: %+v", gotFp)
	}

	// 3. Verify unflushed pendingSnaps hits WITHOUT calling blocking st.Flush()!
	pendingIdentSnap := SessionSnapshot{
		ConvKey:      "sid:proj-pending:u:3333",
		SessionID:    "d4000000-0000-4000-8000-000000000003",
		TenantKey:    "tk-pending-ident",
		Cwd:          dir,
		ModelID:      "gemini-4-neon",
		ThoughtLevel: "medium",
		SystemText:   "pending ident sys",
		MsgCount:     2,
		HistoryFp:    "hfp-ident-pending",
		State:        "LiveIdle",
		CreatedAtMs:  now.UnixMilli(),
		UpdatedAtMs:  now.UnixMilli(),
	}
	pendingFpSnap := SessionSnapshot{
		ConvKey:      "fp:hash2:ag:plan:u:4444",
		SessionID:    "d4000000-0000-4000-8000-000000000004",
		TenantKey:    "tk-pending-fp",
		Cwd:          dir,
		ModelID:      "gemini-4-neon",
		ThoughtLevel: "low",
		SystemText:   "pending fp sys",
		MsgCount:     2,
		HistoryFp:    "hfp-fp-pending",
		State:        "LiveIdle",
		CreatedAtMs:  now.UnixMilli(),
		UpdatedAtMs:  now.UnixMilli(),
	}
	st.snapMu.Lock()
	if st.pendingSnaps == nil {
		st.pendingSnaps = make(map[string]SessionSnapshot)
	}
	st.pendingSnaps[pendingIdentSnap.ConvKey] = pendingIdentSnap
	st.pendingSnaps[pendingFpSnap.ConvKey] = pendingFpSnap
	st.snapMu.Unlock()

	hitIdent := st.RestoreSessionByIdentityFingerprint("sid:proj-pending", dir, "", "hfp-ident-pending")
	if hitIdent == nil || hitIdent.HibernatedSessionID != pendingIdentSnap.SessionID || hitIdent.SystemText != "pending ident sys" {
		t.Fatalf("RestoreSessionByIdentityFingerprint missed pendingSnaps: %+v", hitIdent)
	}
	hitFp := st.RestoreFpSessionByHistoryFingerprint("plan", dir, "hfp-fp-pending", 5)
	if hitFp == nil || hitFp.HibernatedSessionID != pendingFpSnap.SessionID || hitFp.SystemText != "pending fp sys" {
		t.Fatalf("RestoreFpSessionByHistoryFingerprint missed pendingSnaps: %+v", hitFp)
	}

	// Prove st.Flush() was NOT called: both snapshots are still in pendingSnaps and NOT in SQLite yet!
	st.snapMu.Lock()
	remPending := len(st.pendingSnaps)
	delete(st.pendingSnaps, pendingIdentSnap.ConvKey)
	delete(st.pendingSnaps, pendingFpSnap.ConvKey)
	st.snapMu.Unlock()
	var dbCnt int
	st.mu.Lock()
	_ = st.db.QueryRow(`SELECT COUNT(*) FROM conversations WHERE conv_key IN (?, ?)`, pendingIdentSnap.ConvKey, pendingFpSnap.ConvKey).Scan(&dbCnt)
	st.mu.Unlock()
	if remPending != 2 || dbCnt != 0 {
		t.Fatalf("expected pendingSnaps restore without Flush(): remPending=%d dbCnt=%d", remPending, dbCnt)
	}
}

func TestW2_06_AccountCodecSecretAndCodecKeyRoundTrip(t *testing.T) {
	dir := t.TempDir()
	dbPath1 := filepath.Join(dir, "account1.db")
	dbPath2 := filepath.Join(dir, "account2.db")

	st1 := &StateStore{}
	st1.Init(dbPath1)

	secretA := st1.GetOrCreateAccountCodecSecret()
	if len(secretA) != 64 {
		t.Fatalf("expected 64-char hex account_codec_secret, got len=%d (%q)", len(secretA), secretA)
	}
	if _, err := hex.DecodeString(secretA); err != nil {
		t.Fatalf("account_codec_secret is not valid hex: %v", err)
	}
	if secretAgain := st1.GetOrCreateAccountCodecSecret(); secretAgain != secretA {
		t.Fatalf("expected stable secret within same session: %q vs %q", secretAgain, secretA)
	}

	// Persist a session with an explicit codec_key distinct from tenant_key, and a legacy row without codec_key.
	now := time.Now()
	st1.SetSessionCodecKey("sid:codec-v2:u:1", "ck-derived-secret-01")
	st1.UpsertSessionSnapshot(SessionSnapshot{
		ConvKey:      "sid:codec-v2:u:1",
		SessionID:    "e5000000-0000-4000-8000-000000000001",
		TenantKey:    "tk-legacy-01",
		Cwd:          dir,
		ModelID:      "gemini-4-neon",
		ThoughtLevel: "medium",
		SystemText:   "sys",
		MsgCount:     2,
		HistoryFp:    "hfp-ck-1",
		State:        "Detached",
		CreatedAtMs:  now.UnixMilli(),
		UpdatedAtMs:  now.UnixMilli(),
	})
	st1.UpsertSessionSnapshot(SessionSnapshot{
		ConvKey:      "sid:codec-legacy:u:1",
		SessionID:    "e5000000-0000-4000-8000-000000000002",
		TenantKey:    "tk-legacy-02",
		Cwd:          dir,
		ModelID:      "gemini-4-neon",
		ThoughtLevel: "medium",
		SystemText:   "sys",
		MsgCount:     2,
		HistoryFp:    "hfp-ck-2",
		State:        "Detached",
		CreatedAtMs:  now.UnixMilli(),
		UpdatedAtMs:  now.UnixMilli(),
	})
	st1.Close()

	// Reopen DB: secret MUST persist identically and codec_key MUST round-trip!
	stReopen := &StateStore{}
	stReopen.Init(dbPath1)
	defer stReopen.Close()

	if secretAfterReopen := stReopen.GetOrCreateAccountCodecSecret(); secretAfterReopen != secretA {
		t.Fatalf("account_codec_secret did not persist across reopen: before=%q after=%q", secretA, secretAfterReopen)
	}
	if gotCK := stReopen.LookupSessionCodecKey("sid:codec-v2:u:1"); gotCK != "ck-derived-secret-01" {
		t.Fatalf("LookupSessionCodecKey mismatch: got=%q want=%q", gotCK, "ck-derived-secret-01")
	}
	if gotLegacyCK := stReopen.LookupSessionCodecKey("sid:codec-legacy:u:1"); gotLegacyCK != "" {
		t.Fatalf("expected empty codec_key on legacy row, got=%q", gotLegacyCK)
	}

	// Verify restored Codec uses codec_key when present and falls back to tenant_key when absent.
	restoredV2 := stReopen.RestoreSingleSession("sid:codec-v2:u:1")
	restoredLeg := stReopen.RestoreSingleSession("sid:codec-legacy:u:1")
	if restoredV2 == nil || restoredLeg == nil {
		t.Fatalf("failed to restore codec test sessions: v2=%v leg=%v", restoredV2 != nil, restoredLeg != nil)
	}
	probe := "claude-sonnet-4-5"
	refV2 := NewReversibleSessionCodec("ck-derived-secret-01")
	refLeg := NewReversibleSessionCodec("tk-legacy-02")
	if got, want := restoredV2.Codec.EncodeOutboundText(probe), refV2.EncodeOutboundText(probe); got != want {
		t.Fatalf("restored codec_key session encoded differently from codec_key reference: got=%q want=%q", got, want)
	}
	if got, want := restoredLeg.Codec.EncodeOutboundText(probe), refLeg.EncodeOutboundText(probe); got != want {
		t.Fatalf("restored legacy session did not fall back to tenant_key: got=%q want=%q", got, want)
	}

	// Also verify AcpProjectSession.CodecKey persists directly via UpsertSession -> RestoreSingleSession.
	sDirect := NewAcpProjectSession("sid:codec-direct:u:1", dir, "sys direct")
	sDirect.Store = stReopen
	sDirect.SessionID = "e5000000-0000-4000-8000-000000000003"
	sDirect.TenantKey = "tk-direct-03"
	sDirect.CodecKey = "ck-direct-field-03"
	sDirect.ModelID = "gemini-4-neon"
	sDirect.ThoughtLevel = "medium"
	sDirect.MessageCount = 2
	sDirect.LastUsedAt = time.Now()
	stReopen.UpsertSession(sDirect)
	restoredDirect := stReopen.RestoreSingleSession("sid:codec-direct:u:1")
	if restoredDirect == nil || restoredDirect.CodecKey != "ck-direct-field-03" || restoredDirect.TenantKey != "tk-direct-03" {
		t.Fatalf("direct AcpProjectSession.CodecKey round-trip failed: %+v", restoredDirect)
	}

	// Distinct account DB gets a distinct secret.
	st2 := &StateStore{}
	st2.Init(dbPath2)
	defer st2.Close()
	if secretB := st2.GetOrCreateAccountCodecSecret(); secretB == "" || secretB == secretA {
		t.Fatalf("expected distinct random secret for second account DB, got=%q", secretB)
	}
}

func TestW2_07_MemoryTrimCommittedPruneAndColdRollupTailBound(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "w2_mem.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	tools := makeW2LargeToolCatalog(15)
	s := NewAcpProjectSession("sid:mem-trim:u:1", dir, "mem trim sys")
	s.Store = st
	s.SessionID = "f6000000-0000-4000-8000-000000000001"
	s.ModelID = "gemini-4-neon"
	s.ThoughtLevel = "medium"
	s.InitialToolsCatalog = tools
	s.ToolsCatalog = tools
	s.ToolFingerprint = toolCatalogFingerprint(tools)
	s.MessageCount = 2
	s.LastUsedAt = time.Now()

	// Turn 1 (uncommitted): snapshot contains InitToolsJSON, while s does NOT retain cachedInitToolsJSON.
	snap1, ok := captureSessionSnapshotForStore(s, st)
	if !ok || snap1.InitToolsJSON == "" {
		t.Fatalf("expected cold snapshot InitToolsJSON populated, ok=%v len=%d", ok, len(snap1.InitToolsJSON))
	}
	s.mu.Lock()
	cachedAfterSnap1 := s.cachedInitToolsJSON
	s.mu.Unlock()
	if cachedAfterSnap1 != "" {
		t.Fatalf("expected s.cachedInitToolsJSON not retained after snapshot, got len=%d", len(cachedAfterSnap1))
	}
	st.UpsertSessionSnapshot(snap1)
	if !st.IsBlobGenCommitted(s.ConvKey, snap1.BlobGen) {
		t.Fatal("expected IsBlobGenCommitted=true after UpsertSessionSnapshot")
	}

	// Turn 2 (committed blobGen): captureSessionSnapshot skips marshaling tool JSON completely!
	s.mu.Lock()
	s.cachedInitToolsJSON = "stale-manual-cache"
	s.cachedCurToolsJSON = "stale-manual-cur"
	s.MessageCount = 4
	s.mu.Unlock()
	st.ReleaseCommittedJSONCaches(s)
	s.mu.Lock()
	if s.cachedInitToolsJSON != "" || s.cachedCurToolsJSON != "" {
		s.mu.Unlock()
		t.Fatal("ReleaseCommittedJSONCaches did not clear cached JSON strings")
	}
	s.mu.Unlock()

	snap2, ok := captureSessionSnapshotForStore(s, st)
	if !ok || snap2.InitToolsJSON != "" || snap2.CurToolsJSON != "" {
		t.Fatalf("expected committed hot snapshot to omit tool JSON, got initLen=%d curLen=%d", len(snap2.InitToolsJSON), len(snap2.CurToolsJSON))
	}

	// PruneCommittedSessionKey removes convKey from committedBlobGen, committedSnapSeq, committedBaseSysHash, sessionCodecKeys.
	st.SetSessionCodecKey(s.ConvKey, "ck-temp")
	st.PruneCommittedSessionKey(s.ConvKey)
	st.committedMu.RLock()
	_, hasGen := st.committedBlobGen[s.ConvKey]
	_, hasSeq := st.committedSnapSeq[s.ConvKey]
	_, hasSys := st.committedBaseSysHash[s.ConvKey]
	_, hasCK := st.sessionCodecKeys[s.ConvKey]
	st.committedMu.RUnlock()
	if hasGen || hasSeq || hasSys || hasCK {
		t.Fatalf("PruneCommittedSessionKey left stale entries: gen=%v seq=%v sys=%v ck=%v", hasGen, hasSeq, hasSys, hasCK)
	}

	// Verify coldRollupTail is bounded to sessions active within the 8-day rolling window.
	now := time.Now()
	sidAncient := "f6000000-0000-4000-8000-000000000011"
	sidSpanning := "f6000000-0000-4000-8000-000000000012"
	gwSids := map[string]bool{sidAncient: true, sidSpanning: true}
	if _, err := st.persistUsageBatch(sidAncient, cursorMeta{lastStepIdx: 1}, []ParsedModelStep{
		{SessionID: sidAncient, StepIdx: 1, SourceCategory: "CLAUDE_GW", TsSec: now.Add(-30 * 24 * time.Hour).Unix(), ModelID: "gemini-4-neon", RawIn: 1000, OutTok: 100},
	}); err != nil {
		t.Fatalf("persist ancient: %v", err)
	}
	if _, err := st.persistUsageBatch(sidSpanning, cursorMeta{lastStepIdx: 2}, []ParsedModelStep{
		{SessionID: sidSpanning, StepIdx: 1, SourceCategory: "CLAUDE_GW", TsSec: now.Add(-10 * 24 * time.Hour).Unix(), ModelID: "gemini-4-neon", RawIn: 2000, OutTok: 150},
		{SessionID: sidSpanning, StepIdx: 2, SourceCategory: "CLAUDE_GW", TsSec: now.Add(-24 * time.Hour).Unix(), ModelID: "gemini-4-neon", RawIn: 500, RawCr: 1500, OutTok: 120},
	}); err != nil {
		t.Fatalf("persist spanning: %v", err)
	}

	cutoffSec := now.Unix() - activeUsageStepsWindowSec
	coldAgg, coldTail, _, okCold := st.QueryColdWindowRollup(gwSids, cutoffSec)
	if !okCold || coldAgg.StepsCount != 2 {
		t.Fatalf("expected 2 cold steps rolled up, ok=%v steps=%d", okCold, coldAgg.StepsCount)
	}
	if _, hasAncient := coldTail[sidAncient]; hasAncient {
		t.Fatalf("expected 30d-old inactive session pruned from coldRollupTail, got keys=%v", coldTail)
	}
	if _, hasSpanning := coldTail[sidSpanning]; !hasSpanning {
		t.Fatalf("expected spanning session active within 8d preserved in coldRollupTail, got keys=%v", coldTail)
	}

	// CompactExpiredData also prunes manually stale coldRollupTail entries.
	st.coldMu.Lock()
	st.coldRollupTail["stale-extra-sid"] = ParsedModelStep{SessionID: "stale-extra-sid", TsSec: now.Add(-20 * 24 * time.Hour).Unix()}
	st.coldMu.Unlock()
	if _, err := st.CompactExpiredData(now, 7); err != nil {
		t.Fatalf("CompactExpiredData: %v", err)
	}
	st.coldMu.Lock()
	_, hasStaleExtra := st.coldRollupTail["stale-extra-sid"]
	_, stillHasSpanning := st.coldRollupTail[sidSpanning]
	st.coldMu.Unlock()
	if hasStaleExtra || !stillHasSpanning {
		t.Fatalf("CompactExpiredData coldRollupTail prune mismatch: staleExtra=%v spanning=%v", hasStaleExtra, stillHasSpanning)
	}
}

func BenchmarkW2_BlobCASShared200Sessions(b *testing.B) {
	tools := makeW2LargeToolCatalog(20)
	sysPrompt := strings.Repeat("Shared workspace system prompt line for benchmark.\n", 200)
	toolFp := toolCatalogFingerprint(tools)
	nowMs := time.Now().UnixMilli()

	// Pre-capture template snapshot once to isolate storage engine write path.
	tmpl := NewAcpProjectSession("sid:bench-tmpl:u:1", "/tmp/bench", sysPrompt)
	tmpl.SessionID = "bb000000-0000-4000-8000-000000000000"
	tmpl.ModelID = "gemini-4-neon"
	tmpl.ThoughtLevel = "medium"
	tmpl.InitialSystemText = sysPrompt
	tmpl.InitialToolsCatalog = tools
	tmpl.ToolsCatalog = tools
	tmpl.ToolFingerprint = toolFp
	tmpl.MessageCount = 2
	tmpl.LastUsedAt = time.UnixMilli(nowMs)
	baseSnap, _ := captureSessionSnapshot(tmpl)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dir := b.TempDir()
		st := &StateStore{}
		st.Init(filepath.Join(dir, "bench.db"))
		for j := 0; j < 200; j++ {
			snap := baseSnap
			snap.ConvKey = fmt.Sprintf("sid:bench-%03d:u:1", j)
			snap.SessionID = fmt.Sprintf("bb000000-0000-4000-8000-%012d", j+1)
			snap.HistoryFp = fmt.Sprintf("hfp-%03d", j)
			snap.BlobGen = uint64(j + 1)
			snap.SnapSeq = uint64(j + 1)
			st.UpsertSessionSnapshot(snap)
		}
		st.Close()
	}
}

func BenchmarkW2_Restore2PhaseCoveringIndex(b *testing.B) {
	dir := b.TempDir()
	st := &StateStore{}
	st.Init(filepath.Join(dir, "bench_restore.db"))
	defer st.Close()

	nowMs := time.Now().UnixMilli()
	for i := 0; i < 200; i++ {
		st.UpsertSessionSnapshot(SessionSnapshot{
			ConvKey:      fmt.Sprintf("fp:h%03d:ag:code:u:1", i),
			SessionID:    fmt.Sprintf("bc000000-0000-4000-8000-%012d", i+1),
			TenantKey:    fmt.Sprintf("tk-%03d", i),
			Cwd:          dir,
			ModelID:      "gemini-4-neon",
			ThoughtLevel: "medium",
			SystemText:   "benchmark system prompt",
			MsgCount:     2,
			HistoryFp:    fmt.Sprintf("hfp-bench-%03d", i),
			State:        "Detached",
			CreatedAtMs:  nowMs,
			UpdatedAtMs:  nowMs,
		})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i % 200
		if got := st.RestoreFpSessionByHistoryFingerprint("code", dir, fmt.Sprintf("hfp-bench-%03d", idx), 4); got == nil {
			b.Fatalf("expected restored session for idx=%d", idx)
		}
	}
}

func BenchmarkW2_LoadKnownGatewaySids(b *testing.B) {
	dir := b.TempDir()
	st := &StateStore{}
	st.Init(filepath.Join(dir, "bench_sids.db"))
	defer st.Close()

	for i := 0; i < 500; i++ {
		st.EnqueueKnownGatewaySid(fmt.Sprintf("bd000000-0000-4000-8000-%012d", i+1))
	}
	st.Flush()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dest := make(map[string]bool, 512)
		st.LoadKnownGatewaySids(dest)
		if len(dest) < 500 {
			b.Fatalf("expected >=500 known sids, got %d", len(dest))
		}
	}
}

func TestW2A03_SyncSnapshotWriteVisibilityGapEliminated(t *testing.T) {
	waitForSyncFlushing := func(t *testing.T, st *StateStore, convKey string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			st.snapMu.Lock()
			_, present := st.syncFlushingSnaps[convKey]
			st.snapMu.Unlock()
			if present {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %q to appear in syncFlushingSnaps", convKey)
	}

	t.Run("upsert_session_snapshot_inflight_visible_and_blocks_restore_single", func(t *testing.T) {
		dir := t.TempDir()
		st := &StateStore{}
		st.Init(filepath.Join(dir, "w2a03_upsert.db"))
		defer st.Close()

		convKey := "fp:w2a03up:ag:code:u:1"
		oldSid := "a3000000-0000-4000-8000-000000000001"
		newSid := "a3000000-0000-4000-8000-000000000002"
		nowMs := time.Now().UnixMilli()

		// Seed initial committed row in SQLite.
		st.UpsertSessionSnapshot(SessionSnapshot{
			ConvKey:      convKey,
			SessionID:    oldSid,
			TenantKey:    "tk-w2a03-1",
			Cwd:          dir,
			ModelID:      "gemini-4-hydrogen",
			ThoughtLevel: "medium",
			SystemText:   "sys",
			MsgCount:     1,
			HistoryFp:    "hfp-old-1",
			State:        "Detached",
			SnapSeq:      1,
			CreatedAtMs:  nowMs,
			UpdatedAtMs:  nowMs,
		})

		// Hold st.mu to deterministically freeze a synchronous UpsertSessionSnapshot AFTER
		// snapMu.Unlock() and BEFORE tx.Commit().
		st.mu.Lock()
		upsertDone := make(chan struct{})
		go func() {
			defer close(upsertDone)
			st.UpsertSessionSnapshot(SessionSnapshot{
				ConvKey:      convKey,
				SessionID:    newSid,
				TenantKey:    "tk-w2a03-1",
				Cwd:          dir,
				ModelID:      "gemini-4-hydrogen",
				ThoughtLevel: "high",
				SystemText:   "sys",
				MsgCount:     4,
				HistoryFp:    "hfp-new-2",
				State:        "Detached",
				SnapSeq:      2,
				CreatedAtMs:  nowMs,
				UpdatedAtMs:  nowMs + 100,
			})
		}()
		waitForSyncFlushing(t, st, convKey)

		// 1. 2-phase restore must immediately see the in-flight synchronous snapshot (NOT stale SQLite row).
		restored2Phase := st.RestoreFpSessionByHistoryFingerprint("code", dir, "hfp-new-2", 6)
		if restored2Phase == nil || restored2Phase.HibernatedSessionID != newSid || restored2Phase.MessageCount != 4 {
			st.mu.Unlock()
			t.Fatalf("expected 2-phase restore to see in-flight sync snapshot sid=%q msgCnt=4, got %+v", newSid, restored2Phase)
		}

		// 2. LoadKnownGatewaySids must immediately include newSid during the in-flight commit window.
		sids := make(map[string]bool)
		st.LoadKnownGatewaySids(sids)
		if !sids[newSid] {
			st.mu.Unlock()
			t.Fatalf("expected LoadKnownGatewaySids to include in-flight sync sid %q, got %v", newSid, sids)
		}

		// 3. RestoreSingleSession must wait on syncFlushingSnaps[convKey].done rather than returning stale oldSid.
		singleCh := make(chan *AcpProjectSession, 1)
		go func() {
			singleCh <- st.RestoreSingleSession(convKey)
		}()
		select {
		case got := <-singleCh:
			st.mu.Unlock()
			t.Fatalf("RestoreSingleSession returned prematurely before sync commit finished: %+v", got)
		case <-time.After(40 * time.Millisecond):
		}

		// Release st.mu so tx.Commit() finishes; RestoreSingleSession must unblock with newSid.
		st.mu.Unlock()
		<-upsertDone

		select {
		case got := <-singleCh:
			if got == nil || got.HibernatedSessionID != newSid || got.MessageCount != 4 {
				t.Fatalf("expected RestoreSingleSession to read committed newSid=%q msgCnt=4, got %+v", newSid, got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for RestoreSingleSession after sync commit completed")
		}
	})

	t.Run("insert_turn_with_snapshot_inflight_visible_and_blocks_restore_single", func(t *testing.T) {
		dir := t.TempDir()
		st := &StateStore{}
		st.Init(filepath.Join(dir, "w2a03_turn.db"))
		defer st.Close()

		convKey := "fp:w2a03turn:ag:code:u:1"
		newSid := "a3000000-0000-4000-8000-000000000011"
		nowMs := time.Now().UnixMilli()

		st.mu.Lock()
		insertDone := make(chan struct{})
		go func() {
			defer close(insertDone)
			st.InsertTurnWithSnapshot(SessionSnapshot{
				ConvKey:      convKey,
				SessionID:    newSid,
				TenantKey:    "tk-w2a03-turn",
				Cwd:          dir,
				ModelID:      "gemini-4-hydrogen",
				ThoughtLevel: "medium",
				SystemText:   "sys",
				MsgCount:     2,
				HistoryFp:    "hfp-turn-1",
				State:        "Detached",
				SnapSeq:      10,
				CreatedAtMs:  nowMs,
				UpdatedAtMs:  nowMs,
			}, true, convKey, TurnHistoryEntry{
				TurnIndex:     1,
				CompletedAtMs: nowMs,
				SessionID:     newSid,
				Mode:          "fresh",
				Model:         "gemini-4-hydrogen",
				StopReason:    "end_turn",
			})
		}()
		waitForSyncFlushing(t, st, convKey)

		if got := st.RestoreFpSessionByHistoryFingerprint("code", dir, "hfp-turn-1", 4); got == nil || got.HibernatedSessionID != newSid {
			st.mu.Unlock()
			t.Fatalf("expected 2-phase restore to observe in-flight InsertTurnWithSnapshot sid=%q, got %+v", newSid, got)
		}
		sids := make(map[string]bool)
		st.LoadKnownGatewaySids(sids)
		if !sids[newSid] {
			st.mu.Unlock()
			t.Fatalf("expected LoadKnownGatewaySids to observe in-flight InsertTurnWithSnapshot sid=%q", newSid)
		}

		singleCh := make(chan *AcpProjectSession, 1)
		go func() {
			singleCh <- st.RestoreSingleSession(convKey)
		}()
		select {
		case got := <-singleCh:
			st.mu.Unlock()
			t.Fatalf("RestoreSingleSession returned before InsertTurnWithSnapshot commit completed: %+v", got)
		case <-time.After(40 * time.Millisecond):
		}

		st.mu.Unlock()
		<-insertDone
		select {
		case got := <-singleCh:
			if got == nil || got.HibernatedSessionID != newSid || got.MessageCount != 2 {
				t.Fatalf("expected committed RestoreSingleSession sid=%q msgCnt=2, got %+v", newSid, got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for RestoreSingleSession after InsertTurnWithSnapshot commit")
		}
	})

	t.Run("async_overflow_sync_write_inflight_visible", func(t *testing.T) {
		dir := t.TempDir()
		st := &StateStore{}
		st.Init(filepath.Join(dir, "w2a03_overflow.db"))
		defer st.Close()

		// Pre-fill pendingSnaps to maxPendingSessionSnapshots without starting flusher
		// so the next UpsertSessionSnapshotAsync hits the synchronous overflow branch.
		nowMs := time.Now().UnixMilli()
		st.snapMu.Lock()
		st.pendingSnaps = make(map[string]SessionSnapshot, maxPendingSessionSnapshots)
		for i := 0; i < maxPendingSessionSnapshots; i++ {
			ck := fmt.Sprintf("sid:fill-%04d:u:1", i)
			st.pendingSnaps[ck] = SessionSnapshot{ConvKey: ck, SessionID: fmt.Sprintf("a3000000-0000-4000-9000-%012d", i+1), CreatedAtMs: nowMs, UpdatedAtMs: nowMs}
		}
		st.snapMu.Unlock()

		overflowKey := "fp:w2a03ovf:ag:code:u:1"
		overflowSid := "a3000000-0000-4000-8000-000000000099"

		st.mu.Lock()
		ovfDone := make(chan struct{})
		go func() {
			defer close(ovfDone)
			st.UpsertSessionSnapshotAsync(SessionSnapshot{
				ConvKey:      overflowKey,
				SessionID:    overflowSid,
				TenantKey:    "tk-ovf",
				Cwd:          dir,
				ModelID:      "gemini-4-hydrogen",
				ThoughtLevel: "medium",
				SystemText:   "sys",
				MsgCount:     3,
				HistoryFp:    "hfp-ovf-1",
				State:        "Detached",
				SnapSeq:      5,
				CreatedAtMs:  nowMs,
				UpdatedAtMs:  nowMs,
			})
		}()
		waitForSyncFlushing(t, st, overflowKey)

		sids := make(map[string]bool)
		st.LoadKnownGatewaySids(sids)
		if !sids[overflowSid] {
			st.mu.Unlock()
			t.Fatalf("expected LoadKnownGatewaySids to observe in-flight overflow sync sid %q", overflowSid)
		}
		if got := st.RestoreFpSessionByHistoryFingerprint("code", dir, "hfp-ovf-1", 5); got == nil || got.HibernatedSessionID != overflowSid {
			st.mu.Unlock()
			t.Fatalf("expected 2-phase restore to observe in-flight overflow sync sid %q, got %+v", overflowSid, got)
		}

		// Clear artificial filler entries before releasing st.mu so Close() drains fast.
		st.snapMu.Lock()
		st.pendingSnaps = nil
		st.snapMu.Unlock()
		st.mu.Unlock()
		<-ovfDone
	})

	t.Run("snapshotInMemoryPendingSnaps_merges_by_highest_SnapSeq", func(t *testing.T) {
		st := &StateStore{}
		ck := "sid:merge-seq:u:1"
		st.snapMu.Lock()
		st.flushingSnaps = map[string]SessionSnapshot{
			ck: {ConvKey: ck, SessionID: "sid-seq-5", SnapSeq: 5},
		}
		st.syncFlushingSnaps = map[string]syncFlushingEntry{
			ck: {snap: SessionSnapshot{ConvKey: ck, SessionID: "sid-seq-9", SnapSeq: 9}, done: make(chan struct{})},
		}
		st.pendingSnaps = map[string]SessionSnapshot{
			ck: {ConvKey: ck, SessionID: "sid-seq-7", SnapSeq: 7},
		}
		st.snapMu.Unlock()

		merged := st.snapshotInMemoryPendingSnaps()
		if got := merged[ck]; got.SessionID != "sid-seq-9" || got.SnapSeq != 9 {
			t.Fatalf("expected highest SnapSeq=9 (sid-seq-9) to win merge, got sid=%q seq=%d", got.SessionID, got.SnapSeq)
		}
	})
}
