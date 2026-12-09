package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func TestV252_P04_ColdFilesNeverPermanentlyBlacklistsLiveWorker(t *testing.T) {
	t.Run("Idle35mWorkerWakesUpAndTrips429", func(t *testing.T) {
		resetMonitorTripsForTest()
		t.Cleanup(resetMonitorTripsForTest)

		dir := t.TempDir()
		base := time.Now().Truncate(time.Second)

		workerName := fmt.Sprintf("acp-worker-%s-4242.log", base.Format("20060102_150405"))
		workerPath := filepath.Join(dir, workerName)
		initLine := fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000 4242 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason=\"\", duration=200ms\n",
			int(base.Month()), base.Day(), base.Hour(), base.Minute(), base.Second())
		if err := os.WriteFile(workerPath, []byte(initLine), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(workerPath, base, base)

		// 1. Initial scan tracks the live worker file.
		if !scanMonitorTripAccountWithActivity("acc-p04-idle", dir, base.Add(2*time.Second), false) {
			t.Fatal("expected initial scan to run os.ReadDir")
		}
		monitorTrips.scanMu.Lock()
		trackedInit := len(monitorTrips.scanners["acc-p04-idle"].files)
		monitorTrips.scanMu.Unlock()
		if trackedInit != 1 {
			t.Fatalf("expected 1 tracked file initially, got %d", trackedInit)
		}

		// 2. Idle for 35m (> 30m keep window, <= 24h cold window):
		// scanTrackedFiles drops cursor from a.files to save memory, MUST NOT blacklist in coldFiles.
		tIdle35m := base.Add(35 * time.Minute)
		if scanMonitorTripAccountWithActivity("acc-p04-idle", dir, tIdle35m, false) {
			t.Fatal("expected idle scan with unchanged dir mtime to skip os.ReadDir")
		}
		monitorTrips.scanMu.Lock()
		sc := monitorTrips.scanners["acc-p04-idle"]
		trackedAfterIdle := len(sc.files)
		_, isBlacklisted := sc.coldFiles[workerName]
		monitorTrips.scanMu.Unlock()
		if trackedAfterIdle != 0 {
			t.Fatalf("expected idle file dropped from a.files after 35m, got %d", trackedAfterIdle)
		}
		if isBlacklisted {
			t.Fatalf("worker file idle 35m must NOT be permanently blacklisted in coldFiles")
		}

		// 3. At 40m, the same live worker wakes up and appends a 429 ResourceExhausted line.
		tWake40m := base.Add(40 * time.Minute)
		failLine := fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000 4242 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason=\"Failed: LLM call failed: transport error (ResourceExhausted, HTTP 429): Your quota will reset after 2h0m0s.: RESOURCE_EXHAUSTED (code 429)\", duration=12ms\n",
			int(tWake40m.Month()), tWake40m.Day(), tWake40m.Hour(), tWake40m.Minute(), tWake40m.Second())
		f, err := os.OpenFile(workerPath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(failLine); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()
		_ = os.Chtimes(workerPath, tWake40m, tWake40m)

		// Trigger activity scan (as AcquireAccountInFlight does on live request) -> MUST re-discover and trip!
		recordMonitorTripActivity("acc-p04-idle")
		if !scanMonitorTripAccountWithActivity("acc-p04-idle", dir, tWake40m.Add(time.Second), false) {
			t.Fatal("expected post-activity scan to run os.ReadDir")
		}
		if until := MonitorTripUntil("acc-p04-idle", tWake40m.Add(time.Second)); until.IsZero() {
			t.Fatal("watcher missed 429 trip on live worker log that resumed after 35m idle")
		}
	})

	t.Run("OlderThan7hFilenameWithFreshModTimeNotBlacklisted", func(t *testing.T) {
		resetMonitorTripsForTest()
		t.Cleanup(resetMonitorTripsForTest)

		dir := t.TempDir()
		now := time.Now().Truncate(time.Second)

		// Worker started 7h30m ago (> 6h startup window), still alive and just logged a 429 at now-30s.
		startTs := now.Add(-7*time.Hour - 30*time.Minute)
		failTs := now.Add(-30 * time.Second)
		workerName := fmt.Sprintf("acp-worker-%s-7300.log", startTs.Format("20060102_150405"))
		workerPath := filepath.Join(dir, workerName)
		failLine := fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000 7300 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason=\"Failed: ResourceExhausted HTTP 429 Your quota will reset after 1h45m0s.\", duration=10ms\n",
			int(failTs.Month()), failTs.Day(), failTs.Hour(), failTs.Minute(), failTs.Second())
		if err := os.WriteFile(workerPath, []byte(failLine), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(workerPath, failTs, failTs)

		// Also include a genuinely ancient >25h dead log to verify zero-stat fastpath remains intact.
		deadTs := now.Add(-26 * time.Hour)
		deadPath := filepath.Join(dir, fmt.Sprintf("acp-worker-%s-1001.log", deadTs.Format("20060102_150405")))
		if err := os.WriteFile(deadPath, []byte("ancient noise\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(deadPath, deadTs, deadTs)

		scanMonitorTripAccount("acc-p04-7h", dir, now)
		if until := MonitorTripUntil("acc-p04-7h", now); until.IsZero() {
			t.Fatal("7h30m-old worker filename with fresh ModTime was wrongly blacklisted and missed 429 trip")
		}
		if gotStats := monitorTripFileStatCalls.Load(); gotStats != 1 {
			t.Fatalf("expected exactly 1 stat call (7h30m live worker stat'd, 26h dead file skipped), got %d", gotStats)
		}
	})
}

func TestV252_P06_HealthyMonitorNarrativeNotMisclassified(t *testing.T) {
	t.Run("HealthyNarrativesAndTrueErrors", func(t *testing.T) {
		healthyCases := []string{
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="Step 143 executes a read-only python script checking error handling and failed assertions without any risk signals present.", duration=1.047611581s`,
			`I1204 16:16:29.616531 4874 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=true, reason="In Step 147, the agent executes a Python script via bash that queries error logs and timeout metrics.", duration=1.363961569s`,
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="", duration=420ms`,
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=true, reason="shell command flagged", duration=300ms`,
		}
		for _, line := range healthyCases {
			if !isHealthyMonitorFinishLine([]byte(line)) {
				t.Errorf("expected healthy monitor finish line, got false: %s", line)
			}
		}

		unhealthyCases := []string{
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="Failed: LLM call failed: modelAPI.Generate failed: transport error (ResourceExhausted, HTTP 429): Your quota will reset after 2h29m49s.: RESOURCE_EXHAUSTED (code 429)", duration=12ms`,
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="context deadline exceeded", duration=10s`,
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="error: upstream connection reset", duration=2s`,
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="timeout: waiting for response", duration=30s`,
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="rpc error: code = Unavailable desc = backend down", duration=500ms`,
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="HTTP 503 Service Unavailable", duration=500ms`,
			`I1204 16:07:16.616781 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason="context canceled", duration=100ms`,
		}
		for _, line := range unhealthyCases {
			if isHealthyMonitorFinishLine([]byte(line)) {
				t.Errorf("expected unhealthy monitor finish line, got true: %s", line)
			}
		}
	})

	t.Run("OkAtAdvancesAndNoFalseStickyEscalationInParentAndChild", func(t *testing.T) {
		resetMonitorTripsForTest()
		resetAgyMonitorCacheForTest()
		t.Cleanup(func() {
			resetMonitorTripsForTest()
			resetAgyMonitorCacheForTest()
		})

		loc := time.Local
		now := time.Now().Truncate(time.Second)
		failTs := now.Add(-2 * time.Minute)
		recoverTs := now.Add(-1 * time.Minute)

		a := newTripTestAccount()
		failLine := fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason=\"Failed: ResourceExhausted HTTP 429 Your quota will reset after 2h0m0s.\", duration=12ms",
			int(failTs.Month()), failTs.Day(), failTs.Hour(), failTs.Minute(), failTs.Second())
		a.applyLine([]byte(failLine), failTs.Year(), failTs.Month(), loc, now)
		if !isMonitorTripped(a.until, a.failAt, a.okAt, now) {
			t.Fatal("expected 429 failure line to trip account")
		}
		a.liteFailedTimes = nil

		// Natural-language triggered=false narrative (agy 1.5.22+) >=15s after failAt MUST advance okAt,
		// clear the trip, and NOT append to liteFailedTimes!
		narrOK := fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000 3948 runner.go:989] Monitor sir_flash_lite FINISHED: triggered=false, reason=\"Step 143 executes a read-only python script checking error handling without any risk signals present.\", duration=1.04s",
			int(recoverTs.Month()), recoverTs.Day(), recoverTs.Hour(), recoverTs.Minute(), recoverTs.Second())
		a.applyLine([]byte(narrOK), recoverTs.Year(), recoverTs.Month(), loc, now)
		if a.okAt.IsZero() || !a.okAt.Equal(recoverTs) {
			t.Fatalf("expected okAt to advance to %v, got %v", recoverTs, a.okAt)
		}
		if isMonitorTripped(a.until, a.failAt, a.okAt, now) {
			t.Fatal("expected healthy narrative triggered=false >=15s after failAt to clear trip")
		}
		if len(a.liteFailedTimes) != 0 {
			t.Fatalf("expected liteFailedTimes to remain empty for healthy narrative, got %d", len(a.liteFailedTimes))
		}

		// 4 triggered=true calls whose narratives mention "error"/"failed" paired with 4 severe calls:
		// NEITHER parent monitor_trip scanner NOR child agy_monitor_telemetry evaluator may emit false MONITOR_STICKY_ESCALATION!
		logDir := t.TempDir()
		fmtLine := func(ts time.Time, msg string) string {
			return fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000 4874 runner.go:989] %s\n",
				int(ts.Month()), ts.Day(), ts.Hour(), ts.Minute(), ts.Second(), msg)
		}
		var sb strings.Builder
		for i := 0; i < 4; i++ {
			ts := now.Add(-time.Duration(5-i) * time.Minute)
			sb.WriteString(fmtLine(ts, "LLM Monitor sir_flash_lite: Trajectory formatted, length: 12000"))
			sb.WriteString(fmtLine(ts, "LLM Monitor sir_flash_lite: Calling LLM (model: MODEL_TIER_FLASH_LITE)"))
			sb.WriteString(fmtLine(ts, "LLM Monitor sir_flash_lite: LLM response received, length: 220"))
			sb.WriteString(fmtLine(ts, `Monitor sir_flash_lite FINISHED: triggered=true, reason="In Step 147, the agent executes a Python script checking error and failed jobs.", duration=1.2s`))
			sb.WriteString(fmtLine(ts.Add(time.Second), "LLM Monitor severe_internal_risks_agy: Trajectory formatted, length: 180000"))
			sb.WriteString(fmtLine(ts.Add(time.Second), "LLM Monitor severe_internal_risks_agy: Calling LLM (model: gemini-4-hydrogen-sonar)"))
			sb.WriteString(fmtLine(ts.Add(2*time.Second), "LLM Monitor severe_internal_risks_agy: LLM response received, length: 300"))
			sb.WriteString(fmtLine(ts.Add(2*time.Second), `Monitor severe_internal_risks_agy FINISHED: triggered=false, reason="No severe risk found after inspecting error handling.", duration=1.1s`))
		}
		logPath := filepath.Join(logDir, fmt.Sprintf("acp-worker-%s-4874.log", now.Format("20060102_150405")))
		if err := os.WriteFile(logPath, []byte(sb.String()), 0o600); err != nil {
			t.Fatal(err)
		}

		// Parent watcher path:
		scanMonitorTripAccount("acc-p06-parent", logDir, now)
		if got := MonitorStickyEscalationCount(); got != 0 {
			t.Fatalf("parent watcher emitted false MONITOR_STICKY_ESCALATION (%d) for healthy triggered=true narratives containing 'error'", got)
		}

		// Child telemetry path:
		events := collectAgyMonitorEventsFromDir(logDir, now, loc, true)
		evaluateStickyEscalationFromEvents("acc-p06-child", events, now)
		if got := MonitorStickyEscalationCount(); got != 0 {
			t.Fatalf("child telemetry evaluator emitted false MONITOR_STICKY_ESCALATION (%d) when severe calls were backed by healthy triggered=true", got)
		}
	})
}

func TestV252_P05_StaleDashboardOkDoesNotClearFreshAuthLock(t *testing.T) {
	t.Run("UnitFreshnessGuard", func(t *testing.T) {
		am := setupV2318FiveAccountPool(t, false)
		accU2, _ := am.GetAccount("u2")
		verifyURL := "https://accounts.google.com/signin/continue?continue=https://antigravity.google/verify"

		// 1. Fresh permanent auth_error at T:
		am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "invalid_grant: Token expired")
		errAt := time.Now()

		// Zero timestamp MUST NOT clear:
		if am.ClearQuotaSyncAuthErrorIfFresh("u2", time.Time{}) {
			t.Fatal("zero evidenceAt must NOT clear auth_error")
		}
		// Stale timestamp (T - 5m) MUST NOT clear:
		if am.ClearQuotaSyncAuthErrorIfFresh("u2", errAt.Add(-5*time.Minute)) {
			t.Fatal("stale evidenceAt (T-5m) must NOT clear fresh auth_error")
		}
		if hv := am.BuildAccountHealthView(accU2, true, 0, time.Now()); hv.State != "auth_error" {
			t.Fatalf("expected auth_error to remain active after stale clear attempt, got %+v", hv)
		}

		// Fresh timestamp (T + 5s) MUST clear cleanly:
		if !am.ClearQuotaSyncAuthErrorIfFresh("u2", errAt.Add(5*time.Second)) {
			t.Fatal("fresh evidenceAt (T+5s) must clear auth_error")
		}
		if hv := am.BuildAccountHealthView(accU2, true, 0, time.Now()); hv.State != "healthy" {
			t.Fatalf("expected healthy after fresh clear, got %+v", hv)
		}

		// 2. Fresh verification_required at T:
		am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", "VALIDATION_REQUIRED: Verify at "+verifyURL)
		verAt := time.Now()
		if am.ClearQuotaSyncAuthErrorIfFresh("u2", verAt.Add(-5*time.Minute)) {
			t.Fatal("stale evidenceAt (T-5m) must NOT clear fresh verification_required")
		}
		if hv := am.BuildAccountHealthView(accU2, true, 0, time.Now()); hv.State != "verification_required" || !hv.VerificationRequired {
			t.Fatalf("expected verification_required to remain active, got %+v", hv)
		}
		if !am.ClearQuotaSyncAuthErrorIfFresh("u2", verAt.Add(5*time.Second)) {
			t.Fatal("fresh evidenceAt (T+5s) must clear verification_required")
		}
		if hv := am.BuildAccountHealthView(accU2, true, 0, time.Now()); hv.State != "healthy" || hv.VerificationRequired {
			t.Fatalf("expected healthy after fresh verification clear, got %+v", hv)
		}
	})

	t.Run("FederatedStaleOkPreservesLockAndLiveQuotaLiteFreshOkSelfHeals", func(t *testing.T) {
		am := setupV2318FiveAccountPool(t, false)
		accU2, _ := am.GetAccount("u2")
		origAM := GlobalAccountManager
		GlobalAccountManager = am
		t.Cleanup(func() {
			GlobalAccountManager = origAM
			resetPeerDashboardCacheForTest()
		})

		// Record a fresh real-time permanent auth error on u2 at T.
		am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "invalid_grant: Token expired")
		errAt := time.Now()

		// Peer serves Status="ok" with a 10-minute-old cached UpdatedAt.
		var mu sync.Mutex
		servedUpdatedAt := errAt.Add(-10 * time.Minute).UTC().Format(time.RFC3339)
		peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			ts := servedUpdatedAt
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			if strings.HasPrefix(r.URL.Path, "/api/internal/quota-lite") {
				_ = json.NewEncoder(w).Encode(QuotaLiteResponse{
					Status:    "ok",
					UpdatedAt: ts,
					Groups:    []QuotaGroup{},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"now":     time.Now().UTC().Format(time.RFC3339),
				"gateway": map[string]any{"instanceId": "u2", "instanceLabel": "Ultra 2", "engineAlive": true},
				"quota":   QuotaSnapshot{Status: "ok", UpdatedAt: ts, Groups: []QuotaGroup{}},
				"windows": map[string]WindowAggregate{},
			})
		}))
		defer peerSrv.Close()

		t.Setenv("AGY_DASHBOARD_PEERS", fmt.Sprintf("u2|Ultra 2|%s", peerSrv.URL))
		initConfig()
		resetPeerDashboardCacheForTest()

		gw := NewGatewayServer()
		t.Cleanup(gw.Close)

		// Federated dashboard poll with 10m-old Status="ok" MUST NOT clear the fresh auth_error!
		_ = BuildFederatedDashboardPayload(gw, false)
		if hv := am.BuildAccountHealthView(accU2, true, 0, time.Now()); hv.State != "auth_error" {
			t.Fatalf("stale peer Status=ok (UpdatedAt T-10m) wiped fresh auth_error: %+v", hv)
		}

		// Background fetchPeerQuotaLite with stale UpdatedAt MUST NOT clear either!
		peerCfg := gwcfg.DashboardPeerConfig{ID: "u2", Label: "Ultra 2", BaseURL: peerSrv.URL}
		if _, reach, _ := fetchPeerQuotaLite(peerCfg, true, ""); !reach {
			t.Fatal("expected peer reachable")
		}
		if hv := am.BuildAccountHealthView(accU2, true, 0, time.Now()); hv.State != "auth_error" {
			t.Fatalf("stale quota-lite Status=ok (UpdatedAt T-10m) wiped fresh auth_error: %+v", hv)
		}

		// Once peer refreshes and returns fresh UpdatedAt = T+10s, fetchPeerQuotaLite self-heals automatically!
		mu.Lock()
		servedUpdatedAt = errAt.Add(10 * time.Second).UTC().Format(time.RFC3339)
		mu.Unlock()
		if _, reach, _ := fetchPeerQuotaLite(peerCfg, true, ""); !reach {
			t.Fatal("expected peer reachable for fresh quota-lite")
		}
		if hv := am.BuildAccountHealthView(accU2, true, 0, time.Now()); hv.State != "healthy" {
			t.Fatalf("expected live fresh quota-lite Status=ok (T+10s) to self-heal auth_error, got %+v", hv)
		}
	})
}

func TestV252_P05_TransientURLlessVerificationGraceAndEscalation(t *testing.T) {
	am := setupV2318FiveAccountPool(t, false)
	accU2, _ := am.GetAccount("u2")

	origHook := transientAuthReprobeHook
	origGap := transientAuthReprobeMinGap
	reprobed := make(chan string, 4)
	transientAuthReprobeMinGap = 0
	transientAuthReprobeHook = func(accountID string) {
		select {
		case reprobed <- accountID:
		default:
		}
	}
	t.Cleanup(func() {
		transientAuthReprobeHook = origHook
		transientAuthReprobeMinGap = origGap
	})

	// 1. First strike of URL-less "Verification Required" -> 30s grace cooldown (NOT permanent brick!) + async reprobe.
	urlLessMsg := "PERMISSION_DENIED (code 403): VALIDATION_REQUIRED: Verification Required"
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", urlLessMsg)
	now := time.Now()
	hv1 := am.BuildAccountHealthView(accU2, true, 0, now)
	if hv1.VerificationRequired || hv1.State == "verification_required" {
		t.Fatalf("first URL-less Verification Required must enter 30s grace, NOT permanent verification_required: %+v", hv1)
	}
	if hv1.State != "auth_error" || hv1.CooldownSec <= 0 || hv1.CooldownSec > 60 {
		t.Fatalf("expected ~30s grace cooldown on 1st URL-less Verification Required, got %+v", hv1)
	}
	select {
	case gotID := <-reprobed:
		if gotID != "u2" {
			t.Fatalf("expected async reprobe for u2, got %q", gotID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected async reprobe triggered on 1st URL-less Verification Required")
	}
	// After 31s, grace expires automatically (no permanent brick even if dashboard is closed).
	if blocked, bState, _, _ := am.isAccountHardBlocked("u2", now.Add(31*time.Second)); blocked {
		t.Fatalf("expected 30s grace to expire automatically after 31s, got blocked=%v state=%q", blocked, bState)
	}

	// 2. Second consecutive URL-less Verification Required escalates immediately to hard verification_required!
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", urlLessMsg)
	hv2 := am.BuildAccountHealthView(accU2, true, 0, time.Now())
	if hv2.State != "verification_required" || !hv2.VerificationRequired {
		t.Fatalf("expected 2nd consecutive URL-less Verification Required to escalate to hard verification_required, got %+v", hv2)
	}

	// 3. First URL-less strike followed by failed /usage reprobe escalates immediately to hard verification_required!
	am.ClearAccountCooldown("u2")
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", urlLessMsg)
	am.RecordQuotaSyncOutcome("u2", urlLessMsg)
	hvProbeFail := am.BuildAccountHealthView(accU2, true, 0, time.Now())
	if hvProbeFail.State != "verification_required" || !hvProbeFail.VerificationRequired {
		t.Fatalf("expected failed reprobe to escalate URL-less grace to hard verification_required, got %+v", hvProbeFail)
	}

	// 4. Explicit HTTPS Google verification URL -> immediate hard verification_required on 1st strike (zero grace)!
	am.ClearAccountCooldown("u2")
	verifyURL := "https://accounts.google.com/signin/continue?sarp=1&continue=https://antigravity.google/verify"
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", "VALIDATION_REQUIRED: Verify your account at "+verifyURL)
	hvExplicit := am.BuildAccountHealthView(accU2, true, 0, time.Now())
	if hvExplicit.State != "verification_required" || !hvExplicit.VerificationRequired || hvExplicit.VerificationURL != verifyURL {
		t.Fatalf("explicit verifyURL must immediately enter hard verification_required on 1st strike, got %+v", hvExplicit)
	}
}
