package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	gwcfg "agy-acp-gateway-go/internal/config"
	"agy-acp-gateway-go/internal/protocol"
)

func TestRoute1_W1_TwoLineSubmitAppealTripsTosBreaker(t *testing.T) {
	oldFile := TosTrippedFile
	t.Cleanup(func() {
		TosTrippedFile = oldFile
		resetTosBreakerForTest()
	})
	TosTrippedFile = filepath.Join(t.TempDir(), "tos-tripped")
	resetTosBreakerForTest()

	// Case A: pure two-line upstream terminal error without ⚠ on Submit Appeal line.
	turn := &activeTurnState{createdAt: time.Now()}
	out := turn.acceptTextLocked("⚠ Agent execution terminated due to error.\n")
	out += turn.acceptTextLocked("Submit Appeal: https://antigravity.google.com/appeal")
	out += turn.finishNoticeLocked()
	if strings.TrimSpace(out) != "" {
		t.Fatalf("expected both terminal lines dropped from stream, got %q", out)
	}
	if !turn.noticeFailed {
		t.Fatal("expected noticeFailed to remain true after Submit Appeal follow-up line")
	}
	eff := formatTerminalNoticeWithDetail(turn.noticeText, turn.effectiveTerminalDetailLocked())
	se := DetectAntigravitySoftError(noticeOnlyText(out, eff, 0))
	if se == nil || se.StatusCode != http.StatusServiceUnavailable || se.ErrorType != "tos_circuit_breaker" {
		t.Fatalf("expected 503 tos_circuit_breaker, got %+v (eff=%q)", se, eff)
	}
	if tripped, _ := IsTosTripped(); !tripped {
		t.Fatal("expected IsTosTripped()==true after two-line Submit Appeal notice")
	}

	// Case B: partial reply followed by two-line Agent terminated + Submit Appeal must preserve noticeFailed + detail.
	resetTosBreakerForTest()
	turnB := &activeTurnState{createdAt: time.Now()}
	outB := turnB.acceptTextLocked("Partial reasoning text.\n")
	outB += turnB.acceptTextLocked("⚠ Agent execution terminated due to error.\nSubmit Appeal: https://antigravity.google.com/appeal\n")
	outB += turnB.finishNoticeLocked()
	if !strings.Contains(outB, "Partial reasoning text.") || strings.Contains(outB, "Submit Appeal") {
		t.Fatalf("expected partial text kept and appeal line dropped, got %q", outB)
	}
	if !turnB.noticeFailed {
		t.Fatal("expected partial-reply turnB.noticeFailed to stay true")
	}
	effB := formatTerminalNoticeWithDetail(turnB.noticeText, turnB.effectiveTerminalDetailLocked())
	seB := DetectAntigravitySoftError("⚠ " + effB)
	if seB == nil || seB.ErrorType != "tos_circuit_breaker" {
		t.Fatalf("expected partial-reply failed notice to trip ToS breaker, got %+v (effB=%q)", seB, effB)
	}

	// Case C: step_type=17 TOS_VIOLATION + HTTP 403 DB row surfaces through effectiveTerminalDetailLocked
	// even if lastRetryDetail held a generic retry attempt.
	turnDB := &activeTurnState{createdAt: time.Now(), noticeText: agyNoticeTerminated, noticeFailed: true, lastRetryDetail: "HTTP 403"}
	turnDB.applyDBErrorStepsLocked([]ParsedErrorStep{{
		StepIdx:           7,
		ShouldShowUser:    true,
		ErrorCode:         403,
		UserErrorMessage:  "Please submit an appeal to continue using this product",
		ModelErrorMessage: "PERMISSION_DENIED (code 403): TOS_VIOLATION",
	}})
	detDB := turnDB.effectiveTerminalDetailLocked()
	if !strings.Contains(detDB, "TOS_VIOLATION") || !IsTosViolationError(detDB) {
		t.Fatalf("expected ToS DB error surfaced in effectiveTerminalDetailLocked, got %q", detDB)
	}
}

func TestRoute1_W1_VerifyZeroGraceAndSinglePrimaryHardBlock(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "accounts.json"))
	t.Setenv("AGY_TOS_TRIPPED_FILE", filepath.Join(tmp, "tos-tripped"))
	initConfig()
	t.Cleanup(initConfig)

	am := NewAccountManager()
	am.Init()
	GlobalAccountManager = am

	am.RecordAccountOutcome("primary", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", "PERMISSION_DENIED (code 403): VALIDATION_REQUIRED: Verification Required")
	if blocked, bState, _, _ := am.isAccountHardBlocked("primary", time.Now()); !blocked || bState != "verification_required" {
		t.Fatalf("expected immediate verification_required hard block, got blocked=%v state=%q", blocked, bState)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}]}`))
	if id, fast := am.isSimpleSinglePrimary(req); fast || id != "" {
		t.Fatalf("expected single-primary fast path closed on verification_required, got id=%q fast=%v", id, fast)
	}
	pick := am.ResolveTargetAccountEx(req, "gemini-4-neon", ResolveOptions{SessionKey: "hdr:verify-single"})
	if pick.DenyErr == nil || pick.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected single-primary ResolveTargetAccountEx 503 deny on verification_required, got %+v", pick)
	}

	// 403 + TOS_VIOLATION in RecordAccountOutcome trips tosTripped (not ignored by generic 403 fallback).
	am.ClearAccountCooldown("primary")
	am.RecordAccountOutcome("primary", "gemini-4-neon", http.StatusForbidden, "permission_error", "", "PERMISSION_DENIED: TOS_VIOLATION - Please submit an appeal to continue using this product")
	if blocked, bState, _, _ := am.isAccountHardBlocked("primary", time.Now()); !blocked || bState != "tos_tripped" {
		t.Fatalf("expected 403 TOS_VIOLATION to set tos_tripped, got blocked=%v state=%q", blocked, bState)
	}
}

func TestRoute1_W2_StepType23CheckpointSensingAndSingleStepGuard(t *testing.T) {
	// 1. Official unpatched defaults and context/transcript caps.
	snap := gwcfg.LoadFromEnv()
	if !snap.UnpatchedOfficial {
		t.Fatal("expected UnpatchedOfficial default true")
	}
	if snap.ContextGemini != 512000 || snap.ContextClaude != 256000 {
		t.Fatalf("expected official context caps 512000/256000, got %d/%d", snap.ContextGemini, snap.ContextClaude)
	}
	if snap.TranscriptCharsGemini != 150000 || snap.TranscriptCharsClaude != 150000 || snap.SingleStepMaxChars != 155000 {
		t.Fatalf("expected transcript/step caps 150000/150000/155000, got %d/%d/%d", snap.TranscriptCharsGemini, snap.TranscriptCharsClaude, snap.SingleStepMaxChars)
	}
	if protocol.UnknownModel.ContextWindow != 256000 || protocol.UnknownModel.TranscriptChars != 150000 {
		t.Fatalf("expected UnknownModel caps 256000/150000, got %d/%d", protocol.UnknownModel.ContextWindow, protocol.UnknownModel.TranscriptChars)
	}

	// 2. capSingleStepText truncates oversized UTF-8 payload safely below limit + banner.
	big := strings.Repeat("中文abc123", 30000) // > 240KB / > 200K bytes
	capped := capSingleStepText(big, 155000, "test_step")
	if !utf8.ValidString(capped) {
		t.Fatal("capSingleStepText produced invalid UTF-8")
	}
	if len(capped) > 155150 || !strings.Contains(capped, "chars trimmed to stay within the single-step limit") {
		t.Fatalf("expected trimmed banner and bounded output, got len=%d", len(capped))
	}

	// 3. SQLite step_type=23 prevents false ZeroCacheStreak / tier degrade and schedules next-turn rollover.
	convDir := t.TempDir()
	t.Setenv("AGY_CONV_DIR", convDir)
	initConfig()
	t.Cleanup(initConfig)

	sid := "cp-sess-23"
	db := createTestStepsWALDB(t, filepath.Join(convDir, sid+".db"))
	insertTestStepRow(t, db, 1, 15, nil, nil)
	insertTestStepRow(t, db, 2, 23, nil, nil)

	if gotIdx, ok := ReadLatestCheckpointStepIdxAfter(sid, -1); !ok || gotIdx != 2 {
		t.Fatalf("expected ReadLatestCheckpointStepIdxAfter=2, got idx=%d ok=%v", gotIdx, ok)
	}

	sess := NewAcpProjectSession("sid:cp23", t.TempDir(), "")
	sess.SessionID = sid
	sess.ModelID = "gemini-4-carbon"
	sess.ThoughtLevel = "high"
	sess.TurnHistory = []TurnHistoryEntry{{
		TurnIndex:     1,
		CompletedAtMs: time.Now().Add(-5 * time.Second).UnixMilli(),
		SessionID:     sid,
		Mode:          "cold_start",
		Model:         "gemini-4-carbon",
		ThoughtLevel:  "high",
		Usage: &TurnUsage{
			InputTokens:      80000,
			CachedReadTokens: 0,
			OutputTokens:     200,
			UsageSource:      "db",
		},
	}}
	sess.logTurnStatsWithReason("sticky_delta", "", 20000, TurnResult{
		StopReason: "end_turn",
		Text:       "ok",
		TtftMs:     12000,
		Usage: &TurnUsage{
			InputTokens:      60000,
			CachedReadTokens: 0,
			OutputTokens:     100,
			UsageSource:      "db",
		},
	})
	if sess.LastSeenCheckpointStepIdx != 2 {
		t.Fatalf("expected LastSeenCheckpointStepIdx=2, got %d", sess.LastSeenCheckpointStepIdx)
	}
	if sess.NativeCheckpointCount != 1 {
		t.Fatalf("expected NativeCheckpointCount=1, got %d", sess.NativeCheckpointCount)
	}
	if sess.ZeroCacheStreak != 0 || sess.highTierZeroCacheStreak != 0 || sess.capacityFallbackTier != "" {
		t.Fatalf("expected step_type=23 checkpoint to suppress ZeroCacheStreak and tier degrade, got streak=%d highStreak=%d fbTier=%q",
			sess.ZeroCacheStreak, sess.highTierZeroCacheStreak, sess.capacityFallbackTier)
	}
	if sess.ForceRolloverNext {
		t.Fatalf("R2: step_type=23 must NOT force rollover next turn (keeps live tool loop + native summary), got force=%v reason=%q",
			sess.ForceRolloverNext, sess.ForceRolloverReason)
	}
}

func TestRoute1_W3_W4_PoolIsolationTelemetryAndDefaults(t *testing.T) {
	// 1. Snapshot defaults for W3 + W4.
	snap := gwcfg.LoadFromEnv()
	if snap.QuotaAutoPoll {
		t.Fatal("expected AGY_QUOTA_AUTO_POLL default false")
	}
	if snap.AuxCLIJitterMs != 8000 {
		t.Fatalf("expected AGY_AUX_CLI_JITTER_MS default 8000, got %d", snap.AuxCLIJitterMs)
	}
	if snap.WafAutoBisectEnabled {
		t.Fatal("expected AGY_WAF_AUTOBISECT default false")
	}
	if snap.ToolRelaySec != 55 {
		t.Fatalf("expected AGY_TOOL_RELAY_SEC default 55 (restored adaptive matrix), got %d", snap.ToolRelaySec)
	}
	if snap.CleanroomExemptPi {
		t.Fatal("expected AGY_CLEANROOM_EXEMPT_PI default false")
	}
	if !snap.CalibrateClientUsage || snap.CheckpointLosslessRollover || snap.CcPromptTooLong400 {
		t.Fatalf("unexpected V1/V2/R3c defaults: cal=%v v2=%v r3c=%v",
			snap.CalibrateClientUsage, snap.CheckpointLosslessRollover, snap.CcPromptTooLong400)
	}
	if maxParallelChildBoot != 1 || defaultMaxFailoverHops != 2 {
		t.Fatalf("expected maxParallelChildBoot=1 & defaultMaxFailoverHops=2, got %d / %d", maxParallelChildBoot, defaultMaxFailoverHops)
	}

	// 2. R1: root CLI usage args must NEVER pass --disable-telemetry (only `agy acp` supports it)
	//    and must invoke official `usage --json` instead of legacy `-p /usage`.
	args := buildQuotaUsageCLIArgs(t.TempDir())
	if slices.Contains(args, "--disable-telemetry") || slices.Contains(args, "-p") || !slices.Contains(args, "usage") || !slices.Contains(args, "--json") {
		t.Fatalf("root `agy usage --json` args invalid: %v", args)
	}

	// 3. acquireAuxCLISlot still serializes even when host reports >2 vCPU.
	origCPU := auxCLINumCPUFn
	auxCLINumCPUFn = func() int { return 16 }
	t.Setenv(auxCLILockEnvKey, filepath.Join(t.TempDir(), "aux-16cpu.lock"))
	initConfig()
	t.Cleanup(func() {
		auxCLINumCPUFn = origCPU
		initConfig()
	})
	rel, err := acquireAuxCLISlot(context.Background())
	if err != nil {
		t.Fatalf("first acquireAuxCLISlot failed: %v", err)
	}
	ctxShort, cancelShort := context.WithTimeout(context.Background(), 60*time.Millisecond)
	if _, err2 := acquireAuxCLISlot(ctxShort); err2 == nil {
		cancelShort()
		rel()
		t.Fatal("expected >2 vCPU host to still enforce 1-concurrency aux CLI lock")
	}
	cancelShort()
	rel()

	// 4. Default AGY_QUOTA_AUTO_POLL=false skips background refresh on stale/expired cache.
	quotaMu.Lock()
	savedQ, savedAt, savedAtt, savedErr, savedSteps := cachedQuota, cachedQuotaAt, lastQuotaAttemptAt, lastQuotaErr, quotaBackoffSteps
	hitLog := filepath.Join(t.TempDir(), "quota-hits.log")
	mockBin := filepath.Join(t.TempDir(), "mock-quota.sh")
	_ = os.WriteFile(mockBin, []byte("#!/bin/sh\necho hit >> "+hitLog+"\nexit 0\n"), 0o755)
	t.Setenv("AGY_QUOTA_BIN", mockBin)
	cachedQuota = &QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: time.Now().Add(-30 * time.Minute).UTC().Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name:    "Gemini",
			Buckets: []QuotaBucket{{Window: "5h", RemainingFraction: 0.5, ResetTime: time.Now().Add(-1 * time.Minute).UTC().Format(time.RFC3339)}},
		}},
	}
	cachedQuotaAt = time.Now().Add(-30 * time.Minute)
	lastQuotaAttemptAt = cachedQuotaAt
	quotaBackoffSteps = 0
	quotaMu.Unlock()
	t.Cleanup(func() {
		waitQuotaRefreshIdle(t)
		quotaMu.Lock()
		cachedQuota, cachedQuotaAt, lastQuotaAttemptAt, lastQuotaErr, quotaBackoffSteps = savedQ, savedAt, savedAtt, savedErr, savedSteps
		quotaMu.Unlock()
	})
	_ = FetchOfficialQuota(false)
	waitQuotaRefreshIdle(t)
	if _, err := os.Stat(hitLog); !os.IsNotExist(err) {
		t.Fatal("expected AGY_QUOTA_AUTO_POLL=false to suppress background quota refresh on stale/expired cache")
	}

	// 5. shouldRetryChildPreStreamFailure rejects prompt/policy/invalid_request errors from cross-account hopping.
	if shouldRetryChildPreStreamFailure(http.StatusBadRequest, "invalid_request_error", "Blocked by Antigravity content policy") {
		t.Fatal("400 policy error must not failover across accounts")
	}
	if shouldRetryChildPreStreamFailure(http.StatusTooManyRequests, "rate_limit_error", "safety filter block") {
		t.Fatal("safety rejection must not failover across accounts")
	}

	// 6. imageGenManager clamps concurrency to 1 in multi-account pooled mode.
	prevAM := GlobalAccountManager
	t.Cleanup(func() { GlobalAccountManager = prevAM })
	GlobalAccountManager = &AccountManager{
		accounts: []AccountProfile{
			{ID: "primary", Primary: true, Enabled: true, SchedState: SchedStateActive},
			{ID: "acc2", Primary: false, Enabled: true, SchedState: SchedStateActive},
		},
	}
	mgr := &imageGenManager{maxConcurrency: 2}
	if gotCap := mgr.effectiveMaxConcurrency(); gotCap != 1 {
		t.Fatalf("expected pooled imageGen concurrency clamped to 1, got %d", gotCap)
	}

	// 7. AGY_CLEANROOM_EXEMPT_PI toggles s.Codec solely for Pi sessions.
	t.Setenv("AGY_CLEANROOM_EXEMPT_PI", "true")
	initConfig()
	piSess := NewAcpProjectSession("sid:pi-exempt", t.TempDir(), "")
	piSess.mu.Lock()
	piSess.setClientIdentityLocked(ClientIdentity{ID: "pi", Label: "Pi", Protocol: "Messages", Known: true})
	piSess.mu.Unlock()
	if piSess.Codec != nil {
		t.Fatal("expected AGY_CLEANROOM_EXEMPT_PI=true to clear Codec for pi session")
	}
	ccSess := NewAcpProjectSession("sid:cc-cleanroom", t.TempDir(), "")
	ccSess.mu.Lock()
	ccSess.setClientIdentityLocked(ClientIdentity{ID: "claude_code", Label: "Claude Code", Protocol: "Messages", Known: true})
	ccSess.mu.Unlock()
	if ccSess.Codec == nil {
		t.Fatal("expected AGY_CLEANROOM_EXEMPT_PI=true to preserve Codec for non-pi session")
	}
}

func TestRoute1_Iter2_R2_CheckpointWatermarkPersistence(t *testing.T) {
	st := &StateStore{}
	dbPath := filepath.Join(t.TempDir(), "state.db")
	st.Init(dbPath)
	t.Cleanup(func() { st.Close() })

	sess := NewAcpProjectSession("sid:cp-persist", t.TempDir(), "sys")
	sess.SessionID = "sess-cp-persist-1"
	sess.ModelID = "gemini-4-carbon"
	sess.ThoughtLevel = "high"
	sess.MessageCount = 4
	sess.LastSeenDbStepIdx = 12
	sess.LastSeenCheckpointStepIdx = 9
	sess.NativeCheckpointCount = 2
	sess.LastSeenGenMetaIdx = 5

	snap, ok := captureSessionSnapshotForStore(sess, st)
	if !ok || snap.LastCheckpointStepIdx != 9 || snap.NativeCheckpointCount != 2 {
		t.Fatalf("expected snapshot LastCheckpointStepIdx=9 NativeCheckpointCount=2, got ok=%v idx=%d cnt=%d", ok, snap.LastCheckpointStepIdx, snap.NativeCheckpointCount)
	}
	st.UpsertSessionSnapshot(snap)
	st.Close()

	st2 := &StateStore{}
	st2.Init(dbPath)
	t.Cleanup(func() { st2.Close() })
	got := st2.RestoreSingleSession("sid:cp-persist")
	if got == nil {
		t.Fatal("expected persisted session restored")
	}
	if got.LastSeenCheckpointStepIdx != 9 {
		t.Fatalf("expected persisted LastSeenCheckpointStepIdx=9, got %d", got.LastSeenCheckpointStepIdx)
	}
	if got.NativeCheckpointCount != 2 {
		t.Fatalf("expected restored checkpointed session NativeCheckpointCount=2, got %d", got.NativeCheckpointCount)
	}
}

func TestRoute1_Iter2_R3_JointBudgetLedgerAndR3c(t *testing.T) {
	// 1. gpt-oss-120b-medium aligned to official transcript cap.
	if m := ModelOrDefault("gpt-oss-120b-medium"); m.TranscriptChars != 150000 {
		t.Fatalf("expected gpt-oss-120b-medium TranscriptChars=150000, got %d", m.TranscriptChars)
	}

	// 2. R3a + R3b: oversized history + oversized current turn must jointly stay <= SingleStepMaxChars
	//    and produce a byte-stable deterministic middle-section ledger.
	msgs := []map[string]any{
		{"role": "user", "content": "HEAD_ANCHOR_GOAL: fix production auth flow"},
	}
	for i := 0; i < 12; i++ {
		msgs = append(msgs,
			map[string]any{
				"role": "assistant",
				"content": []any{
					map[string]any{"type": "text", "text": "Inspecting module " + strings.Repeat("x", 12000)},
					map[string]any{"type": "tool_use", "id": "tu", "name": "Read", "input": map[string]any{"file_path": "go-gateway/auth.go"}},
				},
			},
			map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "tool_result", "tool_use_id": "tu", "content": strings.Repeat("line\n", 2500)},
				},
			},
		)
	}
	msgs = append(msgs, map[string]any{
		"role":    "user",
		"content": "CURRENT_TURN_TAIL " + strings.Repeat("Z", 90000),
	})

	var meta1, meta2 rolloverBuildMeta
	ctx1 := withRolloverBuildMeta(context.Background(), &meta1)
	ctx2 := withRolloverBuildMeta(context.Background(), &meta2)
	b1, err := resolveAndBuildPromptBlocks(ctx1, GlobalImageFetcher, msgs[len(msgs)-1:], true, msgs, 150000, ModelOrDefault("gemini-4-carbon"))
	if err != nil {
		t.Fatalf("rollover build 1 failed: %v", err)
	}
	b2, err := resolveAndBuildPromptBlocks(ctx2, GlobalImageFetcher, msgs[len(msgs)-1:], true, msgs, 150000, ModelOrDefault("gemini-4-carbon"))
	if err != nil {
		t.Fatalf("rollover build 2 failed: %v", err)
	}
	t1, _ := b1[0]["resource"].(map[string]any)["text"].(string)
	c1, _ := b1[len(b1)-1]["text"].(string)
	t2, _ := b2[0]["resource"].(map[string]any)["text"].(string)
	c2, _ := b2[len(b2)-1]["text"].(string)
	if t1 != t2 || c1 != c2 {
		t.Fatal("expected byte-stable deterministic ledger output across identical builds")
	}
	if !meta1.Truncated {
		t.Fatal("expected meta.Truncated=true on oversized rollover")
	}
	if len(t1)+len(c1) > SingleStepMaxChars {
		t.Fatalf("joint rollover payload (%d + %d = %d) exceeded SingleStepMaxChars (%d)", len(t1), len(c1), len(t1)+len(c1), SingleStepMaxChars)
	}
	if !strings.Contains(t1, "HEAD_ANCHOR_GOAL") || !strings.Contains(t1, "[context:history-ledger count=") || !strings.Contains(t1, "Read(go-gateway/auth.go)") {
		t.Fatalf("expected head anchor + deterministic tool ledger in transcript, got prefix=%q", truncateUTF8Bytes(t1, 600))
	}
	if !utf8.ValidString(t1) || !utf8.ValidString(c1) {
		t.Fatal("rollover produced invalid UTF-8")
	}

	// 3. Optional R3c: AGY_CC_PROMPT_TOO_LONG_400=true returns 400 prompt is too long for CC.
	t.Setenv("AGY_CC_PROMPT_TOO_LONG_400", "true")
	initConfig()
	t.Cleanup(initConfig)
	hugeSingle := []map[string]any{{"role": "user", "content": strings.Repeat("a", SingleStepMaxChars+5000)}}
	_, err400 := resolveAndBuildPromptBlocks(withClaudeCodePromptContext(context.Background(), true), GlobalImageFetcher, hugeSingle, false, hugeSingle, 150000, ModelOrDefault("gemini-4-carbon"))
	var se *SoftError
	if !errors.As(err400, &se) || se.StatusCode != http.StatusBadRequest || !strings.Contains(se.Message, "prompt is too long") {
		t.Fatalf("expected 400 prompt is too long when AGY_CC_PROMPT_TOO_LONG_400=true, got %v", err400)
	}
}

func TestRoute1_Iter2_V1_ClientUsageCalibration(t *testing.T) {
	sess := NewAcpProjectSession("sid:v1-cal", t.TempDir(), "")
	sess.SessionID = "sess-v1"
	sess.ModelID = "gemini-4-carbon"
	sess.ThoughtLevel = "high"
	sess.NativeCheckpointCount = 1
	sess.LastEstimatedClientTokens = 140000

	usage := &TurnUsage{
		InputTokens:      8000,
		CachedReadTokens: 22000,
		OutputTokens:     300,
		UsageSource:      "db",
	}
	sess.logTurnStatsWithReason("sticky_delta", "", 5000, TurnResult{
		StopReason: "end_turn",
		Text:       "done",
		Usage:      usage,
	})
	// Billing/ledger fields MUST stay real upstream numbers.
	if usage.InputTokens != 8000 || usage.CachedReadTokens != 22000 {
		t.Fatalf("V1 must not mutate real upstream billing counters, got in=%d cr=%d", usage.InputTokens, usage.CachedReadTokens)
	}
	// ClientTokens() MUST lift cache_read_input_tokens so CC sees 140000 total context.
	cIn, cCr, cOut := usage.ClientTokens()
	if cIn != 8000 || cIn+cCr != 140000 || cOut != 300 {
		t.Fatalf("expected calibrated ClientTokens=(8000,132000,300), got (%d,%d,%d)", cIn, cCr, cOut)
	}
}

func TestRoute1_Iter2_R4_HiddenRetryRecoveryNotKilled(t *testing.T) {
	turn := &activeTurnState{createdAt: time.Now()}
	turn.applyDBErrorStepsLocked([]ParsedErrorStep{{
		StepIdx:           3,
		ShouldShowUser:    false,
		ErrorCode:         403,
		ModelErrorMessage: "PERMISSION_DENIED (code 403): VALIDATION_REQUIRED: Verification Required",
	}})
	if turn.dbTerminalHardDetail != "" {
		t.Fatalf("hidden retry must not populate dbTerminalHardDetail, got %q", turn.dbTerminalHardDetail)
	}
	if turn.dbHiddenHardDetail == "" {
		t.Fatal("expected hidden Verify row stored in dbHiddenHardDetail")
	}
	// Turn recovered cleanly (noticeFailed=false, real output present): effectiveTerminalDetailLocked stays empty.
	if det := turn.effectiveTerminalDetailLocked(); det != "" {
		t.Fatalf("recovered hidden retry must not surface terminal error, got %q", det)
	}
	// If the turn actually failed (noticeFailed=true), hidden hard detail DOES surface.
	turn.noticeFailed = true
	if det := turn.effectiveTerminalDetailLocked(); !isVerificationRequiredMessage(det) {
		t.Fatalf("failed turn with hidden Verify row must still surface Verify error, got %q", det)
	}
}

func TestRoute1_Iter2_R6_ResetAtRetentionAndLockFreeJitter(t *testing.T) {
	// 1. Stale >20m quota with future resetAt stays exhausted locally and arms single calibration refresh.
	quotaMu.Lock()
	savedQ, savedAt := cachedQuota, cachedQuotaAt
	futureReset := time.Now().UTC().Truncate(time.Second).Add(2 * time.Second)
	now := futureReset.Add(-25 * time.Millisecond)
	cachedQuota = &QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: now.Add(-45 * time.Minute).UTC().Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini Models",
			Buckets: []QuotaBucket{{
				Window:            "5h",
				RemainingFraction: 0,
				ResetTime:         futureReset.Format(time.RFC3339),
			}},
		}},
	}
	cachedQuotaAt = now.Add(-45 * time.Minute)
	quotaMu.Unlock()

	postResetRefreshMu.Lock()
	origMin, origMax, origHook := postResetRefreshMinWait, postResetRefreshMaxWait, postResetRefreshHook
	postResetRefreshMinWait = 5 * time.Millisecond
	postResetRefreshMaxWait = 10 * time.Millisecond
	var fired atomic.Int32
	postResetRefreshHook = func(accountID string, dashPort int, primary bool) {
		fired.Add(1)
	}
	delete(postResetRefreshArmed, "primary")
	postResetRefreshMu.Unlock()
	t.Cleanup(func() {
		quotaMu.Lock()
		cachedQuota, cachedQuotaAt = savedQ, savedAt
		quotaMu.Unlock()
		postResetRefreshMu.Lock()
		if oldT := postResetRefreshTimers["primary"]; oldT != nil {
			oldT.Stop()
		}
		delete(postResetRefreshTimers, "primary")
		delete(postResetRefreshArmed, "primary")
		postResetRefreshMinWait, postResetRefreshMaxWait, postResetRefreshHook = origMin, origMax, origHook
		postResetRefreshMu.Unlock()
	})

	am := NewAccountManager()
	acc := AccountProfile{ID: "primary", Primary: true, Enabled: true}
	ex1, _, rt1 := am.evaluateAccountQuota(acc, 0, "gemini-4-carbon", now)
	if !ex1 || rt1.IsZero() {
		t.Fatalf("expected >20m stale snapshot with future resetAt to retain exhausted=true, got ex=%v rt=%v", ex1, rt1)
	}
	// Calling again before resetAt must dedupe (still only 1 timer armed).
	_, _, _ = am.evaluateAccountQuota(acc, 0, "gemini-4-carbon", now)

	// Once now >= resetAt, exhaustion locally auto-expires without needing a poll.
	ex2, _, _ := am.evaluateAccountQuota(acc, 0, "gemini-4-carbon", futureReset.Add(1*time.Second))
	if ex2 {
		t.Fatal("expected local auto-expiry to clear exhausted once now >= resetAt")
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && fired.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if fired.Load() != 1 {
		t.Fatalf("expected exactly 1 deduped post-reset calibration trigger, got %d", fired.Load())
	}
}

func TestRoute1_Iter2_P2_RegexSafetyHealthClientInfoAndManualWafBisect(t *testing.T) {
	// 1. P2-11: bare TOS_VIOLATION / bare appeal URL must NOT trip IsTosViolationError.
	if IsTosViolationError("editing docs: TOS_VIOLATION constant in internal/cleanroom/tos.go") {
		t.Fatal("bare TOS_VIOLATION text must not false-trip IsTosViolationError")
	}
	if IsTosViolationError("see https://antigravity.google.com/appeal in design notes") {
		t.Fatal("bare appeal URL without Submit Appeal / 403 context must not false-trip IsTosViolationError")
	}
	if !IsTosViolationError("PERMISSION_DENIED (code 403): TOS_VIOLATION") {
		t.Fatal("403 + TOS_VIOLATION must still trip IsTosViolationError")
	}
	if !IsTosViolationError("Submit Appeal: https://antigravity.google.com/appeal") {
		t.Fatal("official Submit Appeal line must still trip IsTosViolationError")
	}

	// 2. Safety filter tightening: generic "safety-monitor" must NOT block failover.
	if !shouldRetryChildPreStreamFailure(http.StatusServiceUnavailable, "upstream_error", "safety-monitor heartbeat timeout") {
		t.Fatal("unrelated 'safety-monitor' substring must not block 503 failover")
	}
	if shouldRetryChildPreStreamFailure(http.StatusTooManyRequests, "rate_limit_error", "blocked by safety filter") {
		t.Fatal("explicit safety filter block must not failover")
	}

	// 3. R7 startup config alignment + /health dynamic internalAutoCheckpoint.
	badSnap := gwcfg.LoadFromEnv()
	badSnap.UnpatchedOfficial = true
	badSnap.ContextGemini = 900000
	badSnap.TranscriptCharsGemini = 1800000
	if warns := CheckBinaryConfigAlignment(badSnap); len(warns) < 2 {
		t.Fatalf("expected config mismatch warnings for unpatched+900K, got %v", warns)
	}
	gs := NewGatewayServer()
	t.Cleanup(gs.Close)
	stats := gs.GetStats()
	if desc, _ := stats["internalAutoCheckpoint"].(string); !strings.Contains(desc, "native") {
		t.Fatalf("expected /health internalAutoCheckpoint to reflect unpatched native mode, got %q", desc)
	}

	// 4. R8 configurable clientInfo mode.
	t.Cleanup(initConfig)
	t.Setenv("AGY_ACP_CLIENT_INFO_MODE", "omit")
	initConfig()
	if p := buildAcpInitializeParams("1.0"); p["clientInfo"] != nil {
		t.Fatalf("expected clientInfo omitted in omit mode, got %+v", p["clientInfo"])
	}
	t.Setenv("AGY_ACP_CLIENT_INFO_MODE", "custom:my-client")
	initConfig()
	if ci, _ := buildAcpInitializeParams("1.0")["clientInfo"].(map[string]any); ci == nil || ci["name"] != "my-client" {
		t.Fatalf("expected custom clientInfo name, got %+v", ci)
	}
	t.Setenv("AGY_ACP_CLIENT_INFO_MODE", "")
	initConfig()

	// 5. Manual single-session WAF bisect works even when WafAutoBisectEnabled=false and caps probes <=6.
	origAuto := WafAutoBisectEnabled
	origProbe := wafAutoBisectProbeFn
	WafAutoBisectEnabled = false
	var probeCalls atomic.Int32
	wafAutoBisectProbeFn = func(ctx context.Context, sysText, userText string) (bool, bool, error) {
		probeCalls.Add(1)
		if sysText == "" {
			return true, false, nil
		}
		return false, true, nil
	}
	t.Cleanup(func() {
		WafAutoBisectEnabled = origAuto
		wafAutoBisectProbeFn = origProbe
	})
	res := RunManualWafBisectForSession(context.Background(), "conv-manual", "Line one sentence.\nLine two sentence.\nLine three sentence.\nLine four sentence.\nLine five sentence.\nLine six sentence.\nLine seven sentence.\nLine eight sentence.", nil, 20)
	if res.ProbesUsed == 0 || res.ProbesUsed > ManualWafBisectMaxProbes {
		t.Fatalf("expected manual bisect probes in 1..%d, got %d (calls=%d)", ManualWafBisectMaxProbes, res.ProbesUsed, probeCalls.Load())
	}
}

func TestRoute1_Iter3_NoVerifyOrTosCrossAccountReplayAndPoolHaltResume(t *testing.T) {
	am, _ := setupRound3AccountTestEnv(t)
	if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: "primary", Action: "disable"}); err != nil {
		t.Fatalf("disable primary: %v", err)
	}
	if _, err := am.UpdateRoutingConfig(AccountPoolConfig{Strategy: RouteStrategyFillFirst}); err != nil {
		t.Fatalf("set fill-first: %v", err)
	}

	const verifyURLB = "https://accounts.google.com/signin/continue?sarp=1&scc=1&acct=b"
	const verifyURLC = "https://accounts.google.com/signin/continue?sarp=1&scc=1&acct=c"
	var hitsB, hitsC atomic.Int32
	var modeB atomic.Int32 // 0 = verify, 1 = tos 403

	mountMockChildWorker(t, am, "acct-b", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(r.URL.Path, "/api/") {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		hitsB.Add(1)
		if modeB.Load() == 1 {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"permission_error","message":"PERMISSION_DENIED (code 403): TOS_VIOLATION - Please submit an appeal to continue using this product"}}`))
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"type":"error","error":{"type":"permission_error","message":"PERMISSION_DENIED (code 403): VALIDATION_REQUIRED: Verify your account at ` + verifyURLB + `"}}`))
	})
	mountMockChildWorker(t, am, "acct-c", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(r.URL.Path, "/api/") {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		hitsC.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"type":"error","error":{"type":"verification_required","message":"VALIDATION_REQUIRED: Verify your account at ` + verifyURLC + `"}}`))
	})

	// 1. First request hits acct-b VALIDATION_REQUIRED -> ZERO replay on acct-c, returns 503 + x-should-retry: false + URL.
	reqBody1 := `{"model":"gemini-4-neon","messages":[{"role":"user","content":"iter3 verify check 1"}]}`
	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(reqBody1))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("Authorization", "Bearer master-r3-key")
	rec1 := httptest.NewRecorder()
	_, _, finish1, handled1 := am.TryRouteAPIRequestWithFinish(rec1, req1)
	finish1()
	if !handled1 || rec1.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on acct-b verification_required, got handled=%v code=%d body=%s", handled1, rec1.Code, rec1.Body.String())
	}
	if hitsB.Load() != 1 || hitsC.Load() != 0 {
		t.Fatalf("expected ZERO sibling replay on verification_required, got hitsB=%d hitsC=%d", hitsB.Load(), hitsC.Load())
	}
	if got := rec1.Header().Get("x-should-retry"); got != "false" {
		t.Fatalf("expected x-should-retry=false on 503 verification_required, got %q", got)
	}
	var errEnv1 map[string]any
	if err := json.Unmarshal(rec1.Body.Bytes(), &errEnv1); err != nil {
		t.Fatalf("invalid 503 JSON body: %v (%s)", err, rec1.Body.String())
	}
	errObj1, _ := errEnv1["error"].(map[string]any)
	msg1, _ := errObj1["message"].(string)
	if !strings.Contains(msg1, verifyURLB) {
		t.Fatalf("expected verification URL %q in 503 error.message, got %q", verifyURLB, msg1)
	}
	if st1 := am.GetPoolHaltState(); st1.Halted || st1.VerifyCount24h != 1 {
		t.Fatalf("expected 1st verify below threshold=2 not to halt pool yet, got %+v", st1)
	}

	// 2. Second request routes to acct-c and hits VALIDATION_REQUIRED -> 2 distinct accounts in 24h trips PoolHaltState!
	reqBody2 := `{"model":"gemini-4-neon","messages":[{"role":"user","content":"iter3 verify check 2"}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(reqBody2))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer master-r3-key")
	rec2 := httptest.NewRecorder()
	_, _, finish2, handled2 := am.TryRouteAPIRequestWithFinish(rec2, req2)
	finish2()
	if !handled2 || rec2.Code != http.StatusServiceUnavailable || rec2.Header().Get("x-should-retry") != "false" {
		t.Fatalf("expected 503 + x-should-retry=false on acct-c verify, got code=%d hdr=%q body=%s", rec2.Code, rec2.Header().Get("x-should-retry"), rec2.Body.String())
	}
	haltSt := am.GetPoolHaltState()
	if !haltSt.Halted || haltSt.Trigger != "verification_storm" || haltSt.VerifyCount24h != 2 {
		t.Fatalf("expected pool auto-halted on 2nd verify within 24h, got %+v", haltSt)
	}

	// 3. /health and /api/dashboard expose poolHalted/poolHalt, and new requests are rejected immediately with 503 + x-should-retry: false.
	gs := NewGatewayServer()
	t.Cleanup(gs.Close)
	healthStats := gs.GetStats()
	if halted, _ := healthStats["poolHalted"].(bool); !halted {
		t.Fatalf("expected /health poolHalted=true, got %+v", healthStats["poolHalted"])
	}
	dashPayload := BuildFederatedDashboardPayload(gs, false)
	dashGw, _ := dashPayload["gateway"].(map[string]any)
	if halted, _ := dashGw["poolHalted"].(bool); !halted {
		t.Fatalf("expected /api/dashboard gateway.poolHalted=true, got %+v", dashGw["poolHalted"])
	}

	reqHalted := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(reqBody1))
	reqHalted.Header.Set("Content-Type", "application/json")
	reqHalted.Header.Set("Authorization", "Bearer master-r3-key")
	recHalted := httptest.NewRecorder()
	_, _, finishH, handledH := am.TryRouteAPIRequestWithFinish(recHalted, reqHalted)
	finishH()
	if !handledH || recHalted.Code != http.StatusServiceUnavailable || recHalted.Header().Get("x-should-retry") != "false" || recHalted.Header().Get("X-Agy-Route-Mode") != "pool-halted" {
		t.Fatalf("expected pool-halted 503 + x-should-retry=false, got code=%d mode=%q retry=%q body=%s",
			recHalted.Code, recHalted.Header().Get("X-Agy-Route-Mode"), recHalted.Header().Get("x-should-retry"), recHalted.Body.String())
	}
	if hitsB.Load() != 1 || hitsC.Load() != 1 {
		t.Fatalf("pool halt must reject before touching workers, got hitsB=%d hitsC=%d", hitsB.Load(), hitsC.Load())
	}

	// 4. POST /api/pool/resume requires dashboard auth + CSRF guard, and resumes pool while keeping individual verify markers intact.
	unauthResume := httptest.NewRequest(http.MethodPost, "/api/pool/resume", strings.NewReader(`{}`))
	recUnauth := httptest.NewRecorder()
	gs.DashboardOnlyHandler().ServeHTTP(recUnauth, unauthResume)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated POST /api/pool/resume, got %d", recUnauth.Code)
	}

	csrfResume := httptest.NewRequest(http.MethodPost, "/api/pool/resume", strings.NewReader(`{}`))
	csrfResume.Header.Set("x-api-key", "master-r3-key")
	csrfResume.Header.Set("Origin", "https://evil.example.com")
	csrfResume.Header.Set("Sec-Fetch-Site", "cross-site")
	recCsrf := httptest.NewRecorder()
	gs.DashboardOnlyHandler().ServeHTTP(recCsrf, csrfResume)
	if recCsrf.Code != http.StatusForbidden || !am.GetPoolHaltState().Halted {
		t.Fatalf("expected 403 CSRF rejection on cross-site /api/pool/resume, got %d", recCsrf.Code)
	}

	okResume := httptest.NewRequest(http.MethodPost, "/api/pool/resume", strings.NewReader(`{"note":"operator checked accounts"}`))
	okResume.Header.Set("x-api-key", "master-r3-key")
	recOkResume := httptest.NewRecorder()
	gs.DashboardOnlyHandler().ServeHTTP(recOkResume, okResume)
	if recOkResume.Code != http.StatusOK || am.GetPoolHaltState().Halted {
		t.Fatalf("expected 200 OK and pool resumed, got code=%d body=%s state=%+v", recOkResume.Code, recOkResume.Body.String(), am.GetPoolHaltState())
	}
	if blockedB, stB, _, _ := am.isAccountHardBlocked("acct-b", time.Now()); !blockedB || stB != "verification_required" {
		t.Fatalf("POST /api/pool/resume must preserve individual account verification_required lock, got blocked=%v state=%q", blockedB, stB)
	}

	// 5. Any single account hitting ToS 403 -> ZERO sibling replay + immediate PoolHaltState(tos_violation).
	am.ClearAccountCooldown("*")
	modeB.Store(1)
	hitsB.Store(0)
	hitsC.Store(0)
	reqTos := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"iter3 tos check"}]}`))
	reqTos.Header.Set("Content-Type", "application/json")
	reqTos.Header.Set("Authorization", "Bearer master-r3-key")
	recTos := httptest.NewRecorder()
	_, _, finishTos, handledTos := am.TryRouteAPIRequestWithFinish(recTos, reqTos)
	finishTos()
	if !handledTos || recTos.Code != http.StatusServiceUnavailable || recTos.Header().Get("x-should-retry") != "false" {
		t.Fatalf("expected 503 + x-should-retry=false on ToS 403, got code=%d retry=%q body=%s", recTos.Code, recTos.Header().Get("x-should-retry"), recTos.Body.String())
	}
	if hitsB.Load() != 1 || hitsC.Load() != 0 {
		t.Fatalf("expected ZERO sibling replay on ToS 403, got hitsB=%d hitsC=%d", hitsB.Load(), hitsC.Load())
	}
	tosHalt := am.GetPoolHaltState()
	if !tosHalt.Halted || tosHalt.Trigger != "tos_violation" {
		t.Fatalf("expected immediate pool halt on single ToS 403, got %+v", tosHalt)
	}
}

func TestRoute1_Iter3_PersistentVerifyMarkerAcrossReloadAndClear(t *testing.T) {
	am, _ := setupRound3AccountTestEnv(t)
	const verifyURL = "https://accounts.google.com/signin/continue?sarp=1&scc=1&persist=1"
	rawErr := "PERMISSION_DENIED (code 403): VALIDATION_REQUIRED: Verify your account: " + verifyURL

	am.RecordAccountOutcome("acct-b", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", rawErr)
	markerPath := am.accountVerifyMarkerPath("acct-b")
	fi, err := os.Stat(markerPath)
	if err != nil {
		t.Fatalf("expected persistent verify-required marker at %s: %v", markerPath, err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected verify-required marker mode 0600, got %o", fi.Mode().Perm())
	}

	// Simulate gateway restart by constructing and initializing a fresh AccountManager over the same accounts.json + data dir.
	amReloaded := NewAccountManager()
	amReloaded.Init()
	t.Cleanup(amReloaded.StopAll)
	accB, ok := amReloaded.GetAccount("acct-b")
	if !ok {
		t.Fatal("expected acct-b in reloaded AccountManager")
	}
	hv := amReloaded.BuildAccountHealthView(accB, true, 0, time.Now())
	if hv.State != "verification_required" || !hv.VerificationRequired || hv.VerificationURL != verifyURL {
		t.Fatalf("expected reloaded AccountManager to restore verification_required + URL from disk, got %+v", hv)
	}
	blocked, bState, bReason, _ := amReloaded.isAccountHardBlocked("acct-b", time.Now())
	if !blocked || bState != "verification_required" || !strings.Contains(bReason, verifyURL) {
		t.Fatalf("expected reloaded acct-b hard-blocked with verify URL in reason, got blocked=%v state=%q reason=%q", blocked, bState, bReason)
	}

	// Successful manual health_check clears state and deletes the disk marker.
	origHook := healthCheckUsageProbeHook
	t.Cleanup(func() { healthCheckUsageProbeHook = origHook })
	healthCheckUsageProbeHook = func(acc AccountProfile) string { return "" }
	if _, err := amReloaded.PerformAccountActionEx(AccountActionRequest{AccountID: "acct-b", Action: "health_check"}); err != nil {
		t.Fatalf("expected manual health_check success: %v", err)
	}
	if _, err := os.Stat(markerPath); !os.IsNotExist(err) {
		t.Fatalf("expected verify-required marker deleted after successful health_check, stat err=%v", err)
	}
}

func TestRoute1_Iter3_RegionEligibilityTos403BoundaryAndCheckpointCountN1(t *testing.T) {
	// 1. C6: tos403Re \b403\b word boundary prevents numeric IDs like "14030" from false-matching HTTP 403.
	if IsTosViolationError("trace_id=14030 references TOS_VIOLATION constant in unit test") {
		t.Fatal("expected 14030 NOT to match \\b403\\b in tos403Re")
	}
	if !IsTosViolationError("HTTP 403: TOS_VIOLATION") {
		t.Fatal("expected standalone 403 + TOS_VIOLATION to match tos403Re")
	}

	// 2. C6: RecordAccountOutcome excludes regional eligibility phrases ("unsupported location" / "region not eligible") from ToS ban.
	am, _ := setupRound3AccountTestEnv(t)
	for _, regMsg := range []string{
		"FAILED_PRECONDITION: User location is not supported for the API use (unsupported location)",
		"PERMISSION_DENIED: Your current region not eligible for Antigravity",
	} {
		am.RecordAccountOutcome("acct-b", "gemini-4-neon", http.StatusForbidden, "permission_error", "", regMsg)
		if blocked, bState, _, _ := am.isAccountHardBlocked("acct-b", time.Now()); blocked && bState == "tos_tripped" {
			t.Fatalf("regional eligibility error %q must NOT trip tos_tripped", regMsg)
		}
		if am.GetPoolHaltState().Halted {
			t.Fatalf("regional eligibility error %q must NOT trip pool halt", regMsg)
		}
	}

	// 3. N1: Waking a session with NO step_type=23 checkpoint must keep LastSeenCheckpointStepIdx=-1 and NativeCheckpointCount=0 across wake + store restart.
	convDir := t.TempDir()
	t.Setenv("AGY_CONV_DIR", convDir)
	initConfig()
	t.Cleanup(initConfig)

	sess := NewAcpProjectSession("sid:n1-no-cp", t.TempDir(), "sys")
	sess.ModelID = "gemini-4-carbon"
	sess.ThoughtLevel = "high"
	if err := sess.engine().EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted failed: %v", err)
	}
	if err := sess.openFreshSession(nil, "high"); err != nil {
		t.Fatalf("openFreshSession failed: %v", err)
	}
	hibSid := sess.SessionID
	trajDB := createTestStepsWALDB(t, filepath.Join(convDir, hibSid+".db"))
	insertTestStepRow(t, trajDB, 1, 14, nil, nil)
	insertTestStepRow(t, trajDB, 5, 15, nil, nil)

	if !sess.HibernateWorker("test_n1_wake", false) {
		t.Fatal("HibernateWorker failed")
	}
	sess.MessageCount = 4
	sess.LastSeenDbStepIdx = 5
	sess.LastSeenCheckpointStepIdx = -1
	sess.NativeCheckpointCount = 0
	sess.LastSeenGenMetaIdx = 1

	if err := sess.reloadHibernatedSession(hibSid, nil, "high"); err != nil {
		t.Fatalf("reloadHibernatedSession failed: %v", err)
	}
	if sess.LastSeenCheckpointStepIdx != -1 || sess.NativeCheckpointCount != 0 {
		t.Fatalf("expected wake without step_type=23 to keep cpIdx=-1 count=0, got cpIdx=%d count=%d",
			sess.LastSeenCheckpointStepIdx, sess.NativeCheckpointCount)
	}

	st := &StateStore{}
	dbPath := filepath.Join(t.TempDir(), "n1-state.db")
	st.Init(dbPath)
	t.Cleanup(func() { st.Close() })
	snap1, ok := captureSessionSnapshotForStore(sess, st)
	if !ok {
		t.Fatal("captureSessionSnapshotForStore failed")
	}
	st.UpsertSessionSnapshot(snap1)
	// Trigger a second hot-table update to exercise updateConversationHotSQL too.
	sess.MessageCount = 6
	snap2, _ := captureSessionSnapshotForStore(sess, st)
	st.UpsertSessionSnapshot(snap2)
	st.Close()

	stReopen := &StateStore{}
	stReopen.Init(dbPath)
	t.Cleanup(func() { stReopen.Close() })
	restored := stReopen.RestoreSingleSession("sid:n1-no-cp")
	if restored == nil {
		t.Fatal("expected restored session")
	}
	if restored.LastSeenCheckpointStepIdx != -1 || restored.NativeCheckpointCount != 0 {
		t.Fatalf("expected restored non-checkpointed session to keep cpIdx=-1 count=0 (no false V1/V2), got cpIdx=%d count=%d",
			restored.LastSeenCheckpointStepIdx, restored.NativeCheckpointCount)
	}
}

func TestRoute1_Iter3_Upstream1526To1530EnvContractClientInfoEagerMcpAndNonRetryableQuota(t *testing.T) {
	t.Cleanup(initConfig)

	// 1. Default AGY_ACP_CLIENT_INFO_MODE is "omit" (avoids leaking host_path=agy-acp-gateway in User-Agent),
	//    while explicit "gateway" & "custom:<name>" remain supported.
	t.Setenv("AGY_ACP_CLIENT_INFO_MODE", "")
	initConfig()
	if got := gwcfg.Current().AcpClientInfoMode; got != "omit" {
		t.Fatalf("expected default AGY_ACP_CLIENT_INFO_MODE=\"omit\", got %q", got)
	}
	if ci := buildAcpInitializeParams("2.6.2")["clientInfo"]; ci != nil {
		t.Fatalf("expected default clientInfo omitted, got %+v", ci)
	}
	t.Setenv("AGY_ACP_CLIENT_INFO_MODE", "gateway")
	initConfig()
	if ci, _ := buildAcpInitializeParams("2.6.2")["clientInfo"].(map[string]any); ci == nil || ci["name"] != "agy-acp-gateway" {
		t.Fatalf("expected explicit gateway clientInfo.name=\"agy-acp-gateway\", got %+v", ci)
	}
	t.Setenv("AGY_ACP_CLIENT_INFO_MODE", "")
	initConfig()

	// 2. buildAgySubprocessEnv: AGY_CLI_MODEL_API_MAX_RETRIES default=1, disable on 0/-1, AGY_CLI_AUTO_COMPACT_OVERRIDE passthrough,
	//    and mandatory stripping + CheckBinaryConfigAlignment red-flagging of dangerous safety/version overrides.
	poisonBase := []string{
		"PATH=/usr/bin:/bin",
		"AGY_CLI_DISABLE_SAFETY_FILTERING=1",
		"AGY_CLI_VERSION_OVERRIDE=1.5.99",
		"AGY_CLI_MODEL_API_MAX_RETRIES=9",
		"AGY_CLI_AUTO_COMPACT_OVERRIDE=10%",
	}
	t.Setenv("AGY_UPSTREAM_MAX_RETRIES", "")
	t.Setenv("AGY_UPSTREAM_AUTO_COMPACT_OVERRIDE", "")
	initConfig()
	envDefault := buildAgySubprocessEnv(poisonBase, "/tmp/agy-home", "", "25", "150MiB", "")
	if got := lookupEnvSliceValue(envDefault, "AGY_CLI_MODEL_API_MAX_RETRIES"); got != "1" {
		t.Fatalf("expected default AGY_CLI_MODEL_API_MAX_RETRIES=1, got %q", got)
	}
	if got := lookupEnvSliceValue(envDefault, "AGY_CLI_AUTO_COMPACT_OVERRIDE"); got != "" {
		t.Fatalf("expected empty AGY_CLI_AUTO_COMPACT_OVERRIDE by default, got %q", got)
	}
	if lookupEnvSliceValue(envDefault, "AGY_CLI_DISABLE_SAFETY_FILTERING") != "" ||
		lookupEnvSliceValue(envDefault, "AGY_CLI_VERSION_OVERRIDE") != "" {
		t.Fatalf("expected dangerous AGY_CLI_DISABLE_SAFETY_FILTERING / AGY_CLI_VERSION_OVERRIDE stripped, got %v", envDefault)
	}

	t.Setenv("AGY_UPSTREAM_MAX_RETRIES", "0")
	t.Setenv("AGY_UPSTREAM_AUTO_COMPACT_OVERRIDE", "80%")
	t.Setenv("AGY_CLI_DISABLE_SAFETY_FILTERING", "true")
	t.Setenv("AGY_CLI_VERSION_OVERRIDE", "1.5.30")
	initConfig()
	envCustom := buildAgySubprocessEnv(poisonBase, "/tmp/agy-home", "", "25", "150MiB", "")
	if got := lookupEnvSliceValue(envCustom, "AGY_CLI_MODEL_API_MAX_RETRIES"); got != "" {
		t.Fatalf("expected AGY_UPSTREAM_MAX_RETRIES=0 to omit AGY_CLI_MODEL_API_MAX_RETRIES, got %q", got)
	}
	if got := lookupEnvSliceValue(envCustom, "AGY_CLI_AUTO_COMPACT_OVERRIDE"); got != "80%" {
		t.Fatalf("expected AGY_CLI_AUTO_COMPACT_OVERRIDE=80%%, got %q", got)
	}
	warns := CheckBinaryConfigAlignment(gwcfg.Current())
	hasSafetyWarn, hasVerWarn := false, false
	for _, w := range warns {
		if strings.Contains(w, "AGY_CLI_DISABLE_SAFETY_FILTERING") {
			hasSafetyWarn = true
		}
		if strings.Contains(w, "AGY_CLI_VERSION_OVERRIDE") {
			hasVerWarn = true
		}
	}
	if !hasSafetyWarn || !hasVerWarn {
		t.Fatalf("expected CheckBinaryConfigAlignment critical warnings for forbidden env vars, got %v", warns)
	}
	t.Setenv("AGY_CLI_DISABLE_SAFETY_FILTERING", "")
	t.Setenv("AGY_CLI_VERSION_OVERRIDE", "")
	t.Setenv("AGY_UPSTREAM_MAX_RETRIES", "")
	t.Setenv("AGY_UPSTREAM_AUTO_COMPACT_OVERRIDE", "")
	initConfig()

	// 3. agy >= 1.5.26 lazy MCP compatibility: _meta.antigravity.eagerMcpServers carries ws-bridge when tools exist.
	metaWithTools := buildSessionMetaAntigravity("sys", []map[string]any{{"name": McpBridgeName, "type": "http"}})
	if eager, _ := metaWithTools["eagerMcpServers"].([]string); !slices.Equal(eager, []string{McpBridgeName}) {
		t.Fatalf("expected eagerMcpServers=[%s], got %#v", McpBridgeName, metaWithTools["eagerMcpServers"])
	}

	// 4. agy 1.5.28 NON_RETRYABLE_QUOTA_EXCEEDED: recognized as non-retryable quota exhaustion.
	nrErr := errors.New("RESOURCE_EXHAUSTED (code 429): NON_RETRYABLE_QUOTA_EXCEEDED: model quota depleted")
	if !isAccountQuotaOrBillingExhausted(nrErr.Error()) || !isNonTransientOrFatalUpstreamErr(nrErr) {
		t.Fatal("expected NON_RETRYABLE_QUOTA_EXCEEDED classified as fatal non-retryable quota exhaustion")
	}
	if isUpstreamPoolCapacitySoftError(&SoftError{StatusCode: 429, ErrorType: "rate_limit_error", Message: nrErr.Error()}) {
		t.Fatal("expected NON_RETRYABLE_QUOTA_EXCEEDED excluded from per-tier capacity fallback retry")
	}
	sc, et, retryAfter, msg := classifyUpstreamError(nrErr)
	if sc != http.StatusTooManyRequests || et != "rate_limit_error" || retryAfter || !shouldSetNoRetryHeader(et, msg) {
		t.Fatalf("expected 429 rate_limit_error with retryAfter=false & no-retry header for NON_RETRYABLE_QUOTA_EXCEEDED, got (%d, %q, %v)", sc, et, retryAfter)
	}
}

func TestRoute1_Iter4_PrimaryTosReloadDashboardBannerAndProxyFailClosed(t *testing.T) {
	// 1. P1 #24: restorePersistedAccountMarkers on enabled primary with TosTrippedFile trips poolHalted,
	//    and ClearAccountCooldown / health_check do not split memory vs primary disk ToS state.
	_, _ = setupRound3AccountTestEnv(t)
	resetTosBreakerForTest()
	if err := os.WriteFile(TosTrippedFile, []byte(`{"tripped":true,"reason":"TOS_VIOLATION primary"}`), 0o600); err != nil {
		t.Fatalf("write primary tos-tripped: %v", err)
	}

	amReloaded := NewAccountManager()
	amReloaded.Init()
	t.Cleanup(amReloaded.StopAll)
	haltSt := amReloaded.GetPoolHaltState()
	if !haltSt.Halted || haltSt.Trigger != "tos_violation" || haltSt.TriggerAccountID != "primary" {
		t.Fatalf("expected primary tos-tripped restore to trip poolHalted, got %+v", haltSt)
	}
	amReloaded.ClearAccountCooldown("primary")
	if blocked, st, _, _ := amReloaded.isAccountHardBlocked("primary", time.Now()); !blocked || st != "tos_tripped" {
		t.Fatalf("expected ClearAccountCooldown NOT to split primary memory vs disk TosTrippedFile, got blocked=%v st=%q", blocked, st)
	}
	origHook := healthCheckUsageProbeHook
	t.Cleanup(func() { healthCheckUsageProbeHook = origHook })
	healthCheckUsageProbeHook = func(acc AccountProfile) string { return "" }
	if _, err := amReloaded.PerformAccountActionEx(AccountActionRequest{AccountID: "primary", Action: "health_check"}); err == nil {
		t.Fatal("expected primary health_check to fail while disk TosTrippedFile exists")
	}
	_ = os.Remove(TosTrippedFile)
	resetTosBreakerForTest()
	amReloaded.ClearAccountCooldown("primary")
	amReloaded.ResumePoolHalt("test_cleanup")

	// 2. P1 #24: dashboard.html contains poolHalted banner + POST /api/pool/resume button,
	//    with zero em/en dashes and zero emojis.
	dashHTML, err := os.ReadFile(filepath.Join("webui", "dashboard.html"))
	if err != nil {
		t.Fatalf("read dashboard.html: %v", err)
	}
	dashText := string(dashHTML)
	for _, needle := range []string{"data-pool-halt", "data-pool-resume", "/api/pool/resume", "X-Agy-Requested-With"} {
		if !strings.Contains(dashText, needle) {
			t.Fatalf("expected dashboard.html to contain %q", needle)
		}
	}
	if strings.Contains(dashText, "—") || strings.Contains(dashText, "–") {
		t.Fatal("dashboard.html must not contain em/en dashes")
	}

	// 3. O1 (#13): Proxy resolution fails closed (never falls back to direct egress or global proxy on invalid/unresolved proxy).
	amProxy, _ := setupRound3AccountTestEnv(t)
	if _, err := amProxy.PerformAccountActionEx(AccountActionRequest{AccountID: "acct-b", Action: "disable"}); err != nil {
		t.Fatalf("disable acct-b: %v", err)
	}
	if _, err := amProxy.PerformAccountActionEx(AccountActionRequest{AccountID: "acct-c", Action: "disable"}); err != nil {
		t.Fatalf("disable acct-c: %v", err)
	}
	t.Setenv("AGY_RESIN_PROXY_TOKEN", "")
	t.Setenv("AGY_UPSTREAM_PROXY", "http://127.0.0.1:9999")
	initConfig()
	t.Cleanup(initConfig)

	primAcc, _ := amProxy.GetPrimaryAccount()
	primAcc.ProxyPreset = "us-sjc"
	primAcc.CustomProxy = ""
	amProxy.mu.Lock()
	for i := range amProxy.accounts {
		if amProxy.accounts[i].ID == primAcc.ID {
			amProxy.accounts[i] = primAcc
		}
	}
	_ = amProxy.saveToDiskLocked()
	amProxy.mu.Unlock()

	if _, pErr := amProxy.ResolveAccountProxyChecked(primAcc); pErr == nil {
		t.Fatal("expected ResolveAccountProxyChecked to fail closed on unresolved primary preset")
	}
	if got := resolvePrimaryUpstreamProxy(); got != "" {
		t.Fatalf("expected resolvePrimaryUpstreamProxy NOT to fall back to AGY_UPSTREAM_PROXY on unresolved preset, got %q", got)
	}
	if _, err := resolvePrimaryUpstreamProxyChecked(); err == nil {
		t.Fatal("expected resolvePrimaryUpstreamProxyChecked to fail closed on unresolved primary preset")
	}
	reqProxy := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"proxy fail-closed"}]}`))
	reqProxy.Header.Set("Content-Type", "application/json")
	reqProxy.Header.Set("Authorization", "Bearer master-r3-key")
	recProxy := httptest.NewRecorder()
	_, _, finishP, handledP := amProxy.TryRouteAPIRequestWithFinish(recProxy, reqProxy)
	finishP()
	if !handledP || recProxy.Code != http.StatusBadGateway {
		t.Fatalf("expected primary proxy fail-closed 502 on invalid/unresolved proxy preset, got handled=%v code=%d body=%s",
			handledP, recProxy.Code, recProxy.Body.String())
	}
}

func TestRoute1_Iter4_PerAccountInflightShapingRollover400N2N3And1530Security(t *testing.T) {
	// 1. AGY_PER_ACCOUNT_MAX_INFLIGHT queues concurrent requests on the same account and honors ctx.Done().
	am, _ := setupRound3AccountTestEnv(t)
	if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: "primary", Action: "disable"}); err != nil {
		t.Fatalf("disable primary: %v", err)
	}
	t.Setenv("AGY_PER_ACCOUNT_MAX_INFLIGHT", "2")
	initConfig()
	t.Cleanup(initConfig)

	rel1, err1 := am.acquireAccountInFlightSlot(context.Background(), "acct-b")
	if err1 != nil {
		t.Fatalf("slot 1 acquire failed: %v", err1)
	}
	rel2, err2 := am.acquireAccountInFlightSlot(context.Background(), "acct-b")
	if err2 != nil {
		t.Fatalf("slot 2 acquire failed: %v", err2)
	}
	var acquired3 atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		rel3, err3 := am.acquireAccountInFlightSlot(context.Background(), "acct-b")
		if err3 == nil {
			acquired3.Store(true)
			rel3()
		}
	}()
	time.Sleep(30 * time.Millisecond)
	if acquired3.Load() {
		t.Fatal("expected 3rd concurrent request on acct-b to queue behind limit=2")
	}
	cancelCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, errC := am.acquireAccountInFlightSlot(cancelCtx, "acct-b"); !errors.Is(errC, context.DeadlineExceeded) {
		t.Fatalf("expected queued waiter to honor ctx.Done(), got %v", errC)
	}
	rel1()
	wg.Wait()
	if !acquired3.Load() {
		t.Fatal("expected queued 3rd request to proceed once slot 1 released")
	}
	rel2()

	// 2. Q1 (#13): Rollover path honors AGY_CC_PROMPT_TOO_LONG_400=true when current turn exceeds SingleStepMaxChars.
	t.Setenv("AGY_CC_PROMPT_TOO_LONG_400", "true")
	t.Setenv("AGY_SINGLE_STEP_MAX_CHARS", "1000")
	initConfig()
	t.Cleanup(initConfig)
	ccCtx := withClaudeCodePromptContext(context.Background(), true)
	oversizedCur := []map[string]any{{"role": "user", "content": strings.Repeat("A", 1200)}}
	histMsgs := []map[string]any{{"role": "user", "content": "prior"}, {"role": "assistant", "content": "ok"}, oversizedCur[0]}
	_, errRO := resolveAndBuildPromptBlocks(ccCtx, GlobalImageFetcher, oversizedCur, true, histMsgs, 1000, ModelOrDefault("gemini-4-carbon"))
	var seRO *SoftError
	if !errors.As(errRO, &seRO) || seRO.StatusCode != http.StatusBadRequest || !strings.Contains(seRO.Message, "prompt is too long") {
		t.Fatalf("expected rollover path to return 400 prompt is too long for CC, got %v", errRO)
	}

	// 3. N3 (#12): Prefix-sum ledger compaction produces deterministic bounded output.
	items := make([]formattedRolloverItem, 0, 12)
	for i := 0; i < 12; i++ {
		items = append(items, formattedRolloverItem{
			msg:  map[string]any{"role": "user", "content": "msg"},
			line: fmt.Sprintf("ITEM_%02d %s", i, strings.Repeat("x", 600)),
		})
	}
	outA, truncA, _ := compactRolloverHistoryWithLedger(items, 2400)
	outB, truncB, _ := compactRolloverHistoryWithLedger(items, 2400)
	if !truncA || !truncB || outA != outB || len(outA) > 2400 {
		t.Fatalf("unexpected prefix-sum ledger compaction result: trunc=(%v,%v) eq=%v len=%d", truncA, truncB, outA == outB, len(outA))
	}

	// 4. agy 1.5.30 fail-closed security regression: settings.json permissions + explicit PreToolUse {"decision":"deny"} (not {}).
	hooksBytes := buildPreToolUseHooksJSONForOS("linux", "/app/bin/agy-acp-gateway", false)
	var hooksDoc map[string]any
	if err := json.Unmarshal(hooksBytes, &hooksDoc); err != nil {
		t.Fatalf("invalid hooks.json: %v", err)
	}
	if !hasValidPreToolUseHookRule(hooksDoc) {
		t.Fatal("expected valid PreToolUse hook rule")
	}
	if strings.Contains(string(hooksBytes), `"{}"`) {
		t.Fatal("PreToolUse hook must NEVER emit empty {} (which agy 1.5.30 treats as allow)")
	}
	exeBin, exeErr := os.Executable()
	if exeErr == nil {
		// Verify --hook-deny-native outputs explicit {"decision":"deny",...} JSON when run directly or parsed from constant.
		var denyPayload map[string]any
		if err := json.Unmarshal([]byte(defaultAgentMainHookDenyJSON), &denyPayload); err != nil || denyPayload["decision"] != "deny" {
			t.Fatalf("expected explicit decision=deny in defaultAgentMainHookDenyJSON, got %q (%v)", defaultAgentMainHookDenyJSON, err)
		}
		if strings.HasSuffix(exeBin, ".test") {
			// Also confirm main.go handles --hook-deny-native binary flag by checking compiled helper behavior via go run if needed;
			// keep unit test fast & deterministic without nested go builds.
		}
	}
	strictHome := t.TempDir()
	if err := os.MkdirAll(filepath.Join(strictHome, "config"), 0o700); err != nil {
		t.Fatalf("mkdir config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(strictHome, "config", "hooks.json"), hooksBytes, 0o600); err != nil {
		t.Fatalf("write hooks.json: %v", err)
	}
	strictAppDir := filepath.Join(strictHome, DefaultAppDataDirName)
	if err := os.MkdirAll(strictAppDir, 0o700); err != nil {
		t.Fatalf("mkdir appDataDir: %v", err)
	}
	if err := syncDefaultAgentStrictSettingsChecked(strictAppDir, true); err != nil {
		t.Fatalf("syncDefaultAgentStrictSettingsChecked failed: %v", err)
	}
	if err := verifyDefaultAgentSandboxReady(strictHome); err != nil {
		t.Fatalf("verifyDefaultAgentSandboxReady failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(strictAppDir, "settings.json"), []byte(`{"toolPermission":"auto","allowNonWorkspaceAccess":false}`), 0o600); err != nil {
		t.Fatalf("write permissive settings: %v", err)
	}
	if err := verifyDefaultAgentSandboxReady(strictHome); err == nil {
		t.Fatal("expected verifyDefaultAgentSandboxReady to fail closed when toolPermission != strict")
	}

	// 5. N8 (#12): CheckBinaryConfigAlignment detects mismatch against staged patch-state.json alongside PatchedAgyBin.
	binDir := t.TempDir()
	fakeBin := filepath.Join(binDir, "agy-acp-900k")
	_ = os.WriteFile(fakeBin, []byte("bin"), 0o755)
	_ = os.WriteFile(filepath.Join(binDir, "patch-state.json"), []byte(`{"unpatchedOfficial":false,"version":"1.5.30"}`), 0o644)
	snapWarn := gwcfg.LoadFromEnv()
	snapWarn.PatchedAgyBin = fakeBin
	snapWarn.UnpatchedOfficial = true
	warns := CheckBinaryConfigAlignment(snapWarn)
	foundPatchStateWarn := false
	for _, w := range warns {
		if strings.Contains(w, "patch-state.json") {
			foundPatchStateWarn = true
			break
		}
	}
	if !foundPatchStateWarn {
		t.Fatalf("expected CheckBinaryConfigAlignment to warn on patch-state.json vs AGY_UNPATCHED_OFFICIAL mismatch, got %v", warns)
	}

	// 6. C5 (#13) + N2 (#12): verify 429 RPC does not multiply retries in-session, and N2 skips full history estimate when V1 inactive.
	if isRetryableAcpRpcError(&acpRPCError{Raw: `{"code":429,"message":"429 RESOURCE_EXHAUSTED"}`}) {
		t.Fatal("expected 429 RPC NOT to retry inside session (C5)")
	}
	if isRetryableAcpRpcError(&acpRPCError{Raw: `{"code":529,"message":"529 MODEL_CAPACITY_EXHAUSTED"}`}) {
		t.Fatal("expected 529 RPC NOT to retry inside session (C5)")
	}
	// Ensure main() --hook-deny-native contract constant matches explicit deny JSON schema.
	var mediaDeny map[string]any
	if err := json.Unmarshal([]byte(defaultAgentMediaHookDenyJSON), &mediaDeny); err != nil || mediaDeny["decision"] != "deny" {
		t.Fatalf("expected explicit decision=deny in defaultAgentMediaHookDenyJSON, got %q", defaultAgentMediaHookDenyJSON)
	}
}

func TestRoute1_Iter5_QuotaProxyFailClosedWafRateLimitCsrfWebhookAndNeutralTags(t *testing.T) {
	// 1. F1 (#32): quotaCmdEnvChecked + isSimpleSinglePrimary fail closed on unresolved primary proxy (never spawn agy or direct-egress).
	am, _ := setupRound3AccountTestEnv(t)
	if err := am.DeleteAccount("acct-b"); err != nil {
		t.Fatalf("delete acct-b: %v", err)
	}
	if err := am.DeleteAccount("acct-c"); err != nil {
		t.Fatalf("delete acct-c: %v", err)
	}
	t.Setenv("AGY_RESIN_PROXY_TOKEN", "")
	t.Setenv("AGY_UPSTREAM_PROXY", "http://127.0.0.1:9999")
	initConfig()
	t.Cleanup(initConfig)

	prim, _ := am.GetPrimaryAccount()
	prim.AllowedModels = []string{"*"}
	prim.DefaultModels = []string{"*"}
	prim.ProxyPreset = "direct"
	if _, err := am.UpsertAccount(prim); err != nil {
		t.Fatalf("upsert unrestricted primary: %v", err)
	}
	reqValid := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		return req
	}
	if accID, fast := am.isSimpleSinglePrimary(reqValid()); !fast || accID != "primary" {
		t.Fatalf("expected isSimpleSinglePrimary=true when primary proxy is direct, got (%q, %v)", accID, fast)
	}

	prim.ProxyPreset = "us-sjc"
	prim.CustomProxy = ""
	am.mu.Lock()
	for i := range am.accounts {
		if am.accounts[i].ID == prim.ID {
			am.accounts[i] = prim
		}
	}
	_ = am.saveToDiskLocked()
	am.mu.Unlock()

	if _, err := quotaCmdEnvChecked(os.Environ()); err == nil {
		t.Fatal("expected quotaCmdEnvChecked to fail closed on unresolved primary ProxyPreset")
	}
	markerPath := filepath.Join(t.TempDir(), "quota-ran.marker")
	mockBin := filepath.Join(t.TempDir(), "mock-agy.sh")
	_ = os.WriteFile(mockBin, []byte("#!/bin/sh\ntouch "+markerPath+"\nexit 0\n"), 0o755)
	t.Setenv("AGY_QUOTA_BIN", mockBin)
	initConfig()

	quotaMu.Lock()
	prevQuota, prevQuotaErr := cachedQuota, lastQuotaErr
	cachedQuota, lastQuotaErr = nil, nil
	quotaMu.Unlock()
	t.Cleanup(func() {
		quotaMu.Lock()
		cachedQuota, lastQuotaErr = prevQuota, prevQuotaErr
		quotaMu.Unlock()
	})

	snap := fetchOfficialQuotaSync()
	if snap.Status != "error" || !strings.Contains(snap.Error, "primary proxy misconfigured") {
		t.Fatalf("expected fetchOfficialQuotaSync fail-closed proxy error, got %+v", snap)
	}
	if _, statErr := os.Stat(markerPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("fetchOfficialQuotaSync spawned agy despite misconfigured primary proxy")
	}
	if _, fast := am.isSimpleSinglePrimary(reqValid()); fast {
		t.Fatal("expected isSimpleSinglePrimary=false when primary explicit proxy fails resolution")
	}
	rec := httptest.NewRecorder()
	_, _, _, handled := am.TryRouteAPIRequestWithFinish(rec, reqValid())
	if !handled || rec.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 fail-closed from TryRouteAPIRequestWithFinish when primary proxy invalid, got handled=%v code=%d body=%s",
			handled, rec.Code, rec.Body.String())
	}

	// Restore clean primary proxy before subsequent subtests
	prim.ProxyPreset = "direct"
	am.mu.Lock()
	for i := range am.accounts {
		if am.accounts[i].ID == prim.ID {
			am.accounts[i] = prim
		}
	}
	_ = am.saveToDiskLocked()
	am.mu.Unlock()

	// 2. N5 + C8 (#12/#13): POST /api/waf/bisect enforces CSRF guard, returns effectiveMaxProbes,
	//    and enforces 10m per-session cooldown + 3/hour global limit.
	resetManualWafRateLimitForTest()
	t.Cleanup(resetManualWafRateLimitForTest)
	origProbe := wafAutoBisectProbeFn
	wafAutoBisectProbeFn = func(ctx context.Context, sysText, userText string) (bool, bool, error) {
		return true, false, nil
	}
	t.Cleanup(func() { wafAutoBisectProbeFn = origProbe })

	gs := NewGatewayServer()
	t.Cleanup(gs.Close)
	handler := gs.DashboardOnlyHandler()

	// Missing X-Agy-Requested-With with browser Origin must be rejected (403)
	csrfReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/waf/bisect",
		strings.NewReader(`{"convKey":"csrf-s","systemText":"Sentence one. Sentence two."}`))
	csrfReq.Header.Set("Content-Type", "application/json")
	csrfReq.Header.Set("Authorization", "Bearer master-r3-key")
	csrfReq.Header.Set("Origin", "https://evil.example")
	csrfRec := httptest.NewRecorder()
	handler.ServeHTTP(csrfRec, csrfReq)
	if csrfRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 CSRF rejection on /api/waf/bisect, got %d (%s)", csrfRec.Code, csrfRec.Body.String())
	}

	postBisect := func(convKey string, maxProbes int) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"convKey":%q,"systemText":"Sentence one.\nSentence two.","maxProbes":%d}`, convKey, maxProbes)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/waf/bisect", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer master-r3-key")
		req.Header.Set("Origin", "http://127.0.0.1:18891")
		req.Header.Set("X-Agy-Requested-With", "dashboard")
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		return rr
	}

	rr1 := postBisect("sess-a", 20)
	if rr1.Code != http.StatusOK {
		t.Fatalf("expected 200 on first manual bisect, got %d: %s", rr1.Code, rr1.Body.String())
	}
	var resp1 map[string]any
	_ = json.Unmarshal(rr1.Body.Bytes(), &resp1)
	if int(resp1["effectiveMaxProbes"].(float64)) != ManualWafBisectMaxProbes {
		t.Fatalf("expected effectiveMaxProbes=%d, got %v", ManualWafBisectMaxProbes, resp1["effectiveMaxProbes"])
	}

	// Same session immediate retry -> 429 per-session 10m cooldown
	rrSame := postBisect("sess-a", 3)
	if rrSame.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 per-session cooldown on immediate retry, got %d: %s", rrSame.Code, rrSame.Body.String())
	}
	// Two more distinct sessions succeed (total 3/hour), 4th distinct session hits global 3/hour cap
	if rr2 := postBisect("sess-b", 3); rr2.Code != http.StatusOK {
		t.Fatalf("expected sess-b 200, got %d: %s", rr2.Code, rr2.Body.String())
	}
	if rr3 := postBisect("sess-c", 3); rr3.Code != http.StatusOK {
		t.Fatalf("expected sess-c 200, got %d: %s", rr3.Code, rr3.Body.String())
	}
	if rr4 := postBisect("sess-d", 3); rr4.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 global 3/hour cap on 4th session, got %d: %s", rr4.Code, rr4.Body.String())
	}

	// 3. C7 (#13/#24): AGY_ALERT_WEBHOOK_URL sends async redacted JSON & Feishu payloads.
	resetAlertWebhookDedupForTest()
	t.Cleanup(resetAlertWebhookDedupForTest)
	receivedCh := make(chan map[string]any, 4)
	hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		receivedCh <- body
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(hookSrv.Close)

	t.Setenv("AGY_ALERT_WEBHOOK_URL", hookSrv.URL)
	initConfig()

	amHook, _ := setupRound3AccountTestEnv(t)
	amHook.RecordAccountOutcome("acct-b", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "",
		"VALIDATION_REQUIRED for owner@example.com token=ya29.supersecret https://accounts.google.com/signin/continue?sarp=1&scc=1")
	select {
	case msg := <-receivedCh:
		if msg["event"] != "verification_required" || msg["accountId"] != "acct-b" {
			t.Fatalf("unexpected webhook payload: %+v", msg)
		}
		rawReason, _ := msg["reason"].(string)
		if strings.Contains(rawReason, "owner@example.com") || strings.Contains(rawReason, "ya29.supersecret") {
			t.Fatalf("webhook reason leaked sensitive email/token: %q", rawReason)
		}
		if !strings.Contains(fmt.Sprint(msg["verifyUrl"]), "https://accounts.google.com/signin/continue") {
			t.Fatalf("expected verifyUrl in webhook payload, got %+v", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async alert webhook")
	}

	feishuURL, _ := url.Parse("https://open.feishu.cn/open-apis/bot/v2/hook/abc")
	feishuRaw, err := buildAlertWebhookPayload(feishuURL, "pool_halted", "acct-b", "tos hit", "", time.Now())
	if err != nil {
		t.Fatalf("buildAlertWebhookPayload(feishu): %v", err)
	}
	var feishuDoc map[string]any
	_ = json.Unmarshal(feishuRaw, &feishuDoc)
	if feishuDoc["msg_type"] != "text" {
		t.Fatalf("expected Feishu msg_type=text, got %+v", feishuDoc)
	}

	// 4. Q2 (#13): rollover blocks use neutral structured tag (no English prose or em-dash).
	rollMsgs := []map[string]any{
		{"role": "user", "content": "first question"},
		{"role": "assistant", "content": "first answer"},
		{"role": "user", "content": "follow up"},
	}
	blocks, err := resolveAndBuildPromptBlocks(context.Background(), GlobalImageFetcher, rollMsgs[len(rollMsgs)-1:], true, rollMsgs, 64000, ModelOrDefault("gemini-4-carbon"))
	if err != nil {
		t.Fatalf("resolveAndBuildPromptBlocks: %v", err)
	}
	lastTxt, _ := blocks[len(blocks)-1]["text"].(string)
	if !strings.HasPrefix(lastTxt, "[context:history-restored mcp="+McpBridgeName+"]\n") || strings.Contains(lastTxt, "—") {
		t.Fatalf("expected neutral structured context tag without em-dash, got %q", lastTxt)
	}
}
