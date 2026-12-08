package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func TestW1_01_WALCheckpointPassiveGate(t *testing.T) {
	st := &StateStore{}
	dbPath := filepath.Join(t.TempDir(), "ckpt.db")
	st.Init(dbPath)
	defer st.Close()

	// Freshly initialized store should not require redundant WAL checkpoints once marked clean.
	st.MarkWALCheckpointed()
	if st.ShouldCheckpointWAL() {
		t.Fatal("expected ShouldCheckpointWAL() == false after MarkWALCheckpointed()")
	}
	if st.CheckpointWALPassive() {
		t.Fatal("expected CheckpointWALPassive() == false on clean DB")
	}

	// Write a turn -> marks WAL dirty -> CheckpointWALPassive runs once and resets dirty state.
	st.InsertTurn("sid:ckpt:u:1", TurnHistoryEntry{
		TurnIndex:     1,
		CompletedAtMs: time.Now().UnixMilli(),
		SessionID:     "11111111-1111-4000-8000-000000000001",
		Model:         "gemini-4-carbon",
		Mode:          "fresh",
		StopReason:    "end_turn",
	})
	st.Flush()
	if !st.ShouldCheckpointWAL() {
		t.Fatal("expected ShouldCheckpointWAL() == true after InsertTurn + Flush")
	}
	if !st.CheckpointWALPassive() {
		t.Fatal("expected CheckpointWALPassive() == true on dirty DB")
	}
	if st.ShouldCheckpointWAL() {
		t.Fatal("expected ShouldCheckpointWAL() == false immediately after CheckpointWALPassive()")
	}
	if st.CheckpointWALPassive() {
		t.Fatal("expected second CheckpointWALPassive() == false with no intervening writes")
	}
}

func TestW1_02_CleanupExpiredAcpLogsHysteresisAndUsageCliCap(t *testing.T) {
	prevPure := PureApiHome
	prevKeep := AcpLogKeepDays
	prevConvKeep := ConvKeepDays
	prevMaxMB := AcpLogMaxMB
	t.Cleanup(func() {
		PureApiHome = prevPure
		AcpLogKeepDays = prevKeep
		ConvKeepDays = prevConvKeep
		AcpLogMaxMB = prevMaxMB
	})

	tmp := t.TempDir()
	PureApiHome = tmp
	AcpLogKeepDays = 0
	ConvKeepDays = 0
	AcpLogMaxMB = 1 // 1 MiB budget; 85% low-watermark = 870.4 KiB

	mainLogDir := filepath.Join(tmp, "antigravity-cli", "log")
	usageLogDir := filepath.Join(tmp, UsageAppDataDirName, "log")
	for _, d := range []string{mainLogDir, usageLogDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	now := time.Now().Truncate(time.Second)
	writeFile := func(dir, name string, size int, age time.Duration) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
		mt := now.Add(-age)
		if err := os.Chtimes(p, mt, mt); err != nil {
			t.Fatal(err)
		}
		return p
	}

	// 4 x 300 KiB old (>24h) ACP logs = 1200 KiB (> 1024 KiB).
	// Without 85% hysteresis, deleting 1 file (900 KiB <= 1024 KiB) would stop early;
	// with 85% hysteresis (870.4 KiB), 2 oldest files must be deleted (down to 600 KiB).
	p1 := writeFile(mainLogDir, "acp-worker-20261120_100000-1.log", 300*1024, 96*time.Hour)
	p2 := writeFile(mainLogDir, "acp-worker-20261121_100000-2.log", 300*1024, 72*time.Hour)
	p3 := writeFile(mainLogDir, "acp-worker-20261122_100000-3.log", 300*1024, 48*time.Hour)
	p4 := writeFile(mainLogDir, "acp-worker-20261123_100000-4.log", 300*1024, 30*time.Hour)

	// 5 fresh (<24h!) cli-*.log files in antigravity-cli-usage/log + 1 older symlink-protected cli-*.log.
	// Newest 3 must be kept, symlink target must be kept, and the other 2 fresh files must be pruned
	// immediately (exempt from 24h protectCutoff).
	uSym := writeFile(usageLogDir, "cli-20261208_010000-100.log", 1024, 6*time.Hour)
	if err := os.Symlink(filepath.Join("log", filepath.Base(uSym)), filepath.Join(tmp, UsageAppDataDirName, "cli.log")); err != nil {
		t.Fatal(err)
	}
	uPrune1 := writeFile(usageLogDir, "cli-20261208_020000-101.log", 1024, 5*time.Hour)
	uPrune2 := writeFile(usageLogDir, "cli-20261208_030000-102.log", 1024, 4*time.Hour)
	uKeep3 := writeFile(usageLogDir, "cli-20261208_040000-103.log", 1024, 3*time.Hour)
	uKeep2 := writeFile(usageLogDir, "cli-20261208_050000-104.log", 1024, 2*time.Hour)
	uKeep1 := writeFile(usageLogDir, "cli-20261208_060000-105.log", 1024, 1*time.Hour)

	gs := &GatewayServer{}
	cleaned := gs.CleanupExpiredAcpLogs(now)
	if cleaned != 4 {
		t.Fatalf("CleanupExpiredAcpLogs cleaned=%d, want 4 (2 by 85%% size hysteresis + 2 by usage cli cap)", cleaned)
	}
	for _, gone := range []string{p1, p2, uPrune1, uPrune2} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be deleted, stat err=%v", gone, err)
		}
	}
	for _, kept := range []string{p3, p4, uSym, uKeep1, uKeep2, uKeep3} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("expected %s to be preserved, stat err=%v", kept, err)
		}
	}
}

func TestW1_02_CleanupExpiredConversationsBatchedSidCleanup(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "batch.db")
	convDir := filepath.Join(tmp, "convs")
	if err := os.MkdirAll(convDir, 0o700); err != nil {
		t.Fatal(err)
	}

	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()
	origStore := GlobalStore
	GlobalStore = st
	t.Cleanup(func() { GlobalStore = origStore })

	origConvKeep := ConvKeepDays
	origConvMax := ConvMaxMB
	t.Cleanup(func() {
		ConvKeepDays = origConvKeep
		ConvMaxMB = origConvMax
		initConfig()
	})
	t.Setenv("AGY_STATE_DB", dbPath)
	t.Setenv("AGY_CONV_DIR", convDir)
	t.Setenv("AGY_APP_CONV_DIR", "off")
	initConfig()
	GlobalStore = st
	ConvKeepDays = 1
	ConvMaxMB = 0

	now := time.Now().Truncate(time.Second)
	oldMt := now.Add(-72 * time.Hour)
	sids := []string{
		"11111111-1111-4000-8000-000000000101",
		"11111111-1111-4000-8000-000000000102",
		"11111111-1111-4000-8000-000000000103",
	}
	for i, sid := range sids {
		s := NewAcpProjectSession("sid:batch:"+sid, tmp, "sys")
		s.HibernatedSessionID = sid
		s.SessionReuses = i + 2
		s.LastUsedAt = oldMt
		st.UpsertSession(s)
		st.EnqueueKnownGatewaySid(sid)
		p := filepath.Join(convDir, sid+".pb")
		if err := os.WriteFile(p, []byte("pb-data"), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, oldMt, oldMt)
	}
	st.Flush()

	gs := NewGatewayServerWithDeps(nil, st)
	defer gs.Close()

	cleaned := gs.CleanupExpiredConversations(now)
	if cleaned != 3 {
		t.Fatalf("CleanupExpiredConversations = %d, want 3", cleaned)
	}
	// Verify all 3 conversations cleared in SQLite while known_gateway_sids preserved.
	known := make(map[string]bool)
	st.LoadKnownGatewaySids(known)
	for _, sid := range sids {
		if !known[sid] {
			t.Fatalf("expected known_gateway_sids to preserve %s", sid)
		}
		if restored := st.RestoreSingleSession("sid:batch:" + sid); restored != nil && restored.HibernatedSessionID != "" {
			t.Fatalf("expected cleared HibernatedSessionID for %s, got %q", sid, restored.HibernatedSessionID)
		}
	}
}

func TestW1_02_PrimaryDisabledShortCircuitAndSteadyStateSuspension(t *testing.T) {
	origAM := GlobalAccountManager
	t.Cleanup(func() { GlobalAccountManager = origAM })

	GlobalAccountManager = &AccountManager{
		accounts: []AccountProfile{
			{ID: "primary", Primary: true, Enabled: false, MaxLiveWorkers: 8},
			{ID: "acc2", Primary: false, Enabled: true, MaxLiveWorkers: 8},
		},
	}
	if !primaryAccountDisabled() {
		t.Fatal("expected primaryAccountDisabled() == true")
	}
	if shouldRunStartupUsageSync() {
		t.Fatal("expected shouldRunStartupUsageSync() == false when primaryAccountDisabled() is true")
	}
	// Verify disabled-primary dashboard skeleton preserves QuotaSnapshot pool state contract
	// ("geminiPool" and "thirdPartyPool" serialized in JSON for release probes & UI consumers).
	skel := buildDisabledPrimaryDashboardSkeleton()
	skelJSON, err := json.Marshal(skel)
	if err != nil {
		t.Fatalf("marshal disabled primary skeleton: %v", err)
	}
	if !strings.Contains(string(skelJSON), `"geminiPool"`) || !strings.Contains(string(skelJSON), `"thirdPartyPool"`) {
		t.Fatalf("expected disabled primary dashboard skeleton JSON to contain geminiPool and thirdPartyPool, got: %s", string(skelJSON))
	}
	if qSnap, ok := skel["quota"].(QuotaSnapshot); !ok || qSnap.GeminiPool == nil || qSnap.GeminiPool.State != QuotaStateNotEnabled || qSnap.ThirdPartyPool == nil || qSnap.ThirdPartyPool.State != QuotaStateNotEnabled || qSnap.ThirdPartyPool.Available {
		t.Fatalf("unexpected disabled primary quota pool states: %+v", skel["quota"])
	}

	// Re-enabling primary restores startup usage sync.
	GlobalAccountManager.accounts[0].Enabled = true
	if shouldRunStartupUsageSync() {
		// ok
	} else {
		t.Fatal("expected shouldRunStartupUsageSync() == true when primary is enabled")
	}

	// Disable again and verify reapIdleWorkers reaches steady-state suspension after clean sweep.
	GlobalAccountManager.accounts[0].Enabled = false
	prevPure := PureApiHome
	prevLogMax := AcpLogMaxMB
	prevConvKeep := ConvKeepDays
	prevConvMax := ConvMaxMB
	t.Cleanup(func() {
		PureApiHome = prevPure
		AcpLogMaxMB = prevLogMax
		ConvKeepDays = prevConvKeep
		ConvMaxMB = prevConvMax
	})
	PureApiHome = t.TempDir()
	AcpLogMaxMB = 64
	ConvKeepDays = 0
	ConvMaxMB = 0

	gs := NewGatewayServerWithDeps(&stubEngine{}, &StateStore{})
	defer gs.Close()

	// First reap runs async cleanup -> 0 cleaned -> sets primaryDisabledDiskClean=true.
	gs.reapIdleWorkers()
	gs.cleanupWg.Wait()
	if !gs.primaryDisabledDiskClean.Load() {
		t.Fatal("expected primaryDisabledDiskClean=true after clean sweep on disabled primary with 0 live workers")
	}
	// Resetting lastAcpLogCleanupUnix to 0 and reaping again must NOT re-trigger cleanup while suspended.
	gs.lastAcpLogCleanupUnix.Store(0)
	gs.reapIdleWorkers()
	gs.cleanupWg.Wait()
	if gs.lastAcpLogCleanupUnix.Load() != 0 {
		t.Fatalf("expected disk cleanup to stay suspended while primaryDisabledDiskClean=true, lastAcpLogCleanupUnix=%d", gs.lastAcpLogCleanupUnix.Load())
	}

	// Re-enabling primary clears suspension immediately on next reap.
	GlobalAccountManager.accounts[0].Enabled = true
	gs.reapIdleWorkers()
	gs.cleanupWg.Wait()
	if gs.primaryDisabledDiskClean.Load() {
		t.Fatal("expected primaryDisabledDiskClean cleared once primary is re-enabled")
	}
}

func TestW1_03_AtomicSessionGaugesMetricsLiteAndGzip(t *testing.T) {
	st := &StateStore{}
	st.Init(filepath.Join(t.TempDir(), "prom.db"))
	defer st.Close()
	origStore := GlobalStore
	GlobalStore = st
	t.Cleanup(func() { GlobalStore = origStore })

	gs := NewGatewayServerWithDeps(nil, st)
	defer gs.Close()

	sLive := NewAcpProjectSession("sid:live:u:1", t.TempDir(), "sys")
	sLive.SessionID = "11111111-1111-4000-8000-000000000201"
	sLive.ParkedCalls["call_1"] = &ParkedMcpCall{Call: ToolCallItem{ID: "call_1", Name: "Bash"}}
	sLive.capacityFallbackSid = sLive.SessionID
	sLive.capacityFallbackTier = "medium"

	sHib := NewAcpProjectSession("sid:hib:u:1", t.TempDir(), "sys")
	sHib.HibernatedSessionID = "11111111-1111-4000-8000-000000000202"

	gs.mu.Lock()
	gs.sessions[sLive.ConvKey] = sLive
	gs.sessions[sHib.ConvKey] = sHib
	gs.mu.Unlock()
	gs.reconcileSessionGauges()

	// Prove AtomicSessionGauges() is 100% lock-free: hold BOTH gs.mu.Lock() and sLive.mu.Lock()
	// while calling AtomicSessionGauges()!
	gs.mu.Lock()
	sLive.mu.Lock()
	g := gs.AtomicSessionGauges()
	sLive.mu.Unlock()
	gs.mu.Unlock()

	if g.LiveWorkers != 1 || g.HibernatedSessions != 1 || g.ParkedCalls != 1 || g.CapacityFallbackActive != 1 {
		t.Fatalf("unexpected AtomicSessionGauges: %+v", g)
	}

	// Verify /api/internal/metrics-lite rejects non-loopback and serves ~120B JSON on loopback.
	reqNonLoop := httptest.NewRequest(http.MethodGet, "/api/internal/metrics-lite", nil)
	reqNonLoop.RemoteAddr = "10.0.0.5:55555"
	rrNonLoop := httptest.NewRecorder()
	gs.DashboardOnlyHandler().ServeHTTP(rrNonLoop, reqNonLoop)
	if rrNonLoop.Code != http.StatusForbidden {
		t.Fatalf("non-loopback /api/internal/metrics-lite status = %d, want 403", rrNonLoop.Code)
	}

	reqLoop := httptest.NewRequest(http.MethodGet, "/api/internal/metrics-lite", nil)
	reqLoop.RemoteAddr = "127.0.0.1:54321"
	reqLoop.Host = "127.0.0.1:18891"
	rrLoop := httptest.NewRecorder()
	gs.DashboardOnlyHandler().ServeHTTP(rrLoop, reqLoop)
	if rrLoop.Code != http.StatusOK {
		t.Fatalf("loopback /api/internal/metrics-lite status = %d, want 200; body=%s", rrLoop.Code, rrLoop.Body.String())
	}
	if rrLoop.Body.Len() > 220 {
		t.Fatalf("expected compact ~120-byte metrics-lite JSON, got %d bytes: %s", rrLoop.Body.Len(), rrLoop.Body.String())
	}
	var lite struct {
		LiveWorkers            int `json:"liveWorkers"`
		MaxLiveWorkers         int `json:"maxLiveWorkers"`
		HibernatedSessions     int `json:"hibernatedSessions"`
		PromptsInFlight        int `json:"promptsInFlight"`
		ParkedCalls            int `json:"parkedCalls"`
		CapacityFallbackActive int `json:"capacityFallbackActive"`
	}
	if err := json.Unmarshal(rrLoop.Body.Bytes(), &lite); err != nil {
		t.Fatalf("unmarshal metrics-lite: %v", err)
	}
	if lite.LiveWorkers != 1 || lite.HibernatedSessions != 1 || lite.ParkedCalls != 1 || lite.CapacityFallbackActive != 1 || lite.MaxLiveWorkers <= 0 {
		t.Fatalf("unexpected metrics-lite payload: %+v", lite)
	}

	// Verify scrapeChildWorkerHealthSnap consumes live /api/internal/metrics-lite endpoint directly.
	srv := httptest.NewServer(gs.DashboardOnlyHandler())
	defer srv.Close()
	snap := scrapeChildWorkerHealthSnap(gwcfg.DashboardPeerConfig{ID: "child-1", BaseURL: srv.URL}, "")
	if snap.up != 1 || snap.liveWorkers != 1 || snap.hibernated != 1 || snap.parkedCalls != 1 {
		t.Fatalf("scrapeChildWorkerHealthSnap via /api/internal/metrics-lite = %+v", snap)
	}

	// Verify /metrics supports pooled gzip.BestSpeed with Vary: Accept-Encoding.
	reqPlain := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	reqPlain.RemoteAddr = "127.0.0.1:54321"
	reqPlain.Host = "127.0.0.1:18891"
	rrPlain := httptest.NewRecorder()
	gs.DashboardOnlyHandler().ServeHTTP(rrPlain, reqPlain)
	if rrPlain.Code != http.StatusOK {
		t.Fatalf("plain /metrics status = %d", rrPlain.Code)
	}
	if rrPlain.Header().Get("Content-Encoding") != "" {
		t.Fatalf("unexpected Content-Encoding on plain /metrics: %q", rrPlain.Header().Get("Content-Encoding"))
	}
	if !strings.Contains(rrPlain.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("plain /metrics missing Vary: Accept-Encoding, got %q", rrPlain.Header().Get("Vary"))
	}

	reqGzip := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	reqGzip.RemoteAddr = "127.0.0.1:54321"
	reqGzip.Host = "127.0.0.1:18891"
	reqGzip.Header.Set("Accept-Encoding", "br, gzip;q=0.8")
	rrGzip := httptest.NewRecorder()
	gs.DashboardOnlyHandler().ServeHTTP(rrGzip, reqGzip)
	if rrGzip.Code != http.StatusOK {
		t.Fatalf("gzip /metrics status = %d", rrGzip.Code)
	}
	if rrGzip.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected Content-Encoding: gzip, got %q", rrGzip.Header().Get("Content-Encoding"))
	}
	if !strings.Contains(rrGzip.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("gzip /metrics missing Vary: Accept-Encoding, got %q", rrGzip.Header().Get("Vary"))
	}
	zr, err := gzip.NewReader(bytes.NewReader(rrGzip.Body.Bytes()))
	if err != nil {
		t.Fatalf("gzip.NewReader failed: %v", err)
	}
	unzipped, err := io.ReadAll(zr)
	_ = zr.Close()
	if err != nil {
		t.Fatalf("gzip read failed: %v", err)
	}
	unzippedStr := string(unzipped)
	if rrGzip.Body.Len() >= len(unzipped) {
		t.Fatalf("expected gzipped /metrics (%d bytes) to be smaller than unzipped (%d bytes)", rrGzip.Body.Len(), len(unzipped))
	}
	for _, wantLine := range []string{
		"agy_gateway_live_workers 1\n",
		"agy_gateway_hibernated_sessions 1\n",
		"agy_gateway_parked_calls 1\n",
		"agy_gateway_capacity_fallback_active_sessions 1\n",
	} {
		if !strings.Contains(unzippedStr, wantLine) {
			t.Fatalf("unzipped gzip /metrics missing %q:\n%s", wantLine, unzippedStr)
		}
	}

	// Verify gzip;q=0 is NOT gzipped.
	reqNoGzip := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	reqNoGzip.RemoteAddr = "127.0.0.1:54321"
	reqNoGzip.Host = "127.0.0.1:18891"
	reqNoGzip.Header.Set("Accept-Encoding", "gzip;q=0")
	rrNoGzip := httptest.NewRecorder()
	gs.DashboardOnlyHandler().ServeHTTP(rrNoGzip, reqNoGzip)
	if rrNoGzip.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected no gzip when Accept-Encoding: gzip;q=0, got %q", rrNoGzip.Header().Get("Content-Encoding"))
	}
}

func TestW1_06_WorkerScalingFormulasAndLowRamIdleTtlWidening(t *testing.T) {
	// Formula checks:
	// autoGlobalIdleTarget(memLimitMB) = clamp((memLimitMB - 1100) / 360, 4, 16)
	idleCases := []struct {
		memMB int
		want  int
	}{
		{0, 8},
		{2048, 4},
		{4096, 8},
		{6144, 14},
		{8192, 16},
	}
	for _, tc := range idleCases {
		if got := autoGlobalIdleTarget(tc.memMB); got != tc.want {
			t.Fatalf("autoGlobalIdleTarget(%d) = %d, want %d", tc.memMB, got, tc.want)
		}
	}

	// autoGlobalBurstMaxLiveWorkers(memLimitMB, idleTarget) = clamp((memLimitMB - 1100) / 250, idleTarget, 22)
	burstCases := []struct {
		memMB int
		idle  int
		want  int
	}{
		{6144, 14, 20},
		{2048, 8, 8},
		{4096, 8, 11},
		{16384, 16, 22},
		{6144, 25, 25},
	}
	for _, tc := range burstCases {
		if got := autoGlobalBurstMaxLiveWorkers(tc.memMB, tc.idle); got != tc.want {
			t.Fatalf("autoGlobalBurstMaxLiveWorkers(%d, %d) = %d, want %d", tc.memMB, tc.idle, got, tc.want)
		}
	}

	// Low-RAM IdleWorkerTtl auto-widening: <55% && globalLive <= idleTarget -> 900s.
	t.Cleanup(initConfig)
	t.Setenv("AGY_IDLE_WORKER_TTL_SEC", "")
	initConfig()

	gs := &GatewayServer{}
	lowMem := CgroupMemoryStatus{Version: 2, LimitBytes: 6144 << 20, WorkingSetBytes: 2400 << 20, UsagePct: 39.0, HasLiveUsage: true}
	highMem := CgroupMemoryStatus{Version: 2, LimitBytes: 6144 << 20, WorkingSetBytes: 3800 << 20, UsagePct: 61.8, HasLiveUsage: true}

	if got := gs.effectiveNonUtilIdleWorkerTtl(4, lowMem); got != 900*time.Second {
		t.Fatalf("lowMem within target: effectiveNonUtilIdleWorkerTtl = %v, want 900s", got)
	}
	if got := gs.effectiveNonUtilIdleWorkerTtl(4, highMem); got != 180*time.Second {
		t.Fatalf("highMem (>=55%%): effectiveNonUtilIdleWorkerTtl = %v, want 180s", got)
	}
	if got := gs.effectiveNonUtilIdleWorkerTtl(effectiveMaxLiveWorkers()+5, lowMem); got != 180*time.Second {
		t.Fatalf("over target live workers: effectiveNonUtilIdleWorkerTtl = %v, want 180s", got)
	}

	// Explicit AGY_IDLE_WORKER_TTL_SEC override must be honored without widening.
	t.Setenv("AGY_IDLE_WORKER_TTL_SEC", "120")
	initConfig()
	if got := gs.effectiveNonUtilIdleWorkerTtl(2, lowMem); got != 120*time.Second {
		t.Fatalf("explicit AGY_IDLE_WORKER_TTL_SEC=120: got %v, want 120s", got)
	}
}

type mockReadDeadlineWriter struct {
	*httptest.ResponseRecorder
	deadlines []time.Time
}

func (m *mockReadDeadlineWriter) SetReadDeadline(t time.Time) error {
	m.deadlines = append(m.deadlines, t)
	return nil
}

func TestW1_09_SplitSlotUsageTrailer_ReadDeadline_AndNoLockNesting(t *testing.T) {
	t.Run("SplitInitialHeaderAndFinalTrailer", func(t *testing.T) {
		gs := NewGatewayServerWithDeps(nil, &StateStore{})
		defer gs.Close()

		s1 := NewAcpProjectSession("sid:slot:1", t.TempDir(), "sys")
		s1.SessionID = "slot-sid-1"
		s1.IsBusy = true
		gs.mu.Lock()
		gs.sessions[s1.ConvKey] = s1
		gs.mu.Unlock()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cw := &childSlotHeaderWriter{ResponseWriter: w, gs: gs}
			defer cw.finish()
			cw.Header().Set("Content-Type", "text/plain")
			cw.WriteHeader(http.StatusOK)
			_, _ = cw.Write([]byte("chunk-1\n"))
			cw.Flush()
			// Release slot before request completes so final trailer differs from initial header!
			s1.mu.Lock()
			s1.IsBusy = false
			s1.SessionID = ""
			s1.mu.Unlock()
			_, _ = cw.Write([]byte("chunk-2\n"))
		}))
		defer srv.Close()

		resp, err := http.Get(srv.URL)
		if err != nil {
			t.Fatalf("http.Get: %v", err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		wantInit := "1/" + strings.Split(resp.Header.Get(internalSlotUsageHeader), "/")[1]
		if got := resp.Header.Get(internalSlotUsageHeader); !strings.HasPrefix(got, "1/") {
			t.Fatalf("initial %s header = %q, want prefix 1/ (must NOT be stripped by Trailer!)", internalSlotUsageHeader, got)
		} else if got != wantInit {
			t.Fatalf("unexpected initial header: %q", got)
		}
		if gotFinal := resp.Trailer.Get(childSlotUsageFinalTrailer); !strings.HasPrefix(gotFinal, "0/") {
			t.Fatalf("final trailer %s = %q, want prefix 0/ (all trailers=%+v)", childSlotUsageFinalTrailer, gotFinal, resp.Trailer)
		}
		if resp.Trailer.Get(internalSlotUsageHeader) != "" {
			t.Fatalf("%s must NEVER be registered as a Trailer; got %+v", internalSlotUsageHeader, resp.Trailer)
		}
	})

	t.Run("PostBodyReadDeadlineSetAndClearedBeforeSSE", func(t *testing.T) {
		mw := &mockReadDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"ok":true}`))
		raw, err := readBoundedRequestBody(mw, req, 1024)
		if err != nil || string(raw) != `{"ok":true}` {
			t.Fatalf("readBoundedRequestBody = (%q, %v)", string(raw), err)
		}
		if len(mw.deadlines) != 2 {
			t.Fatalf("expected 2 SetReadDeadline calls (set + clear), got %d: %+v", len(mw.deadlines), mw.deadlines)
		}
		if mw.deadlines[0].IsZero() || time.Until(mw.deadlines[0]) < 50*time.Second || time.Until(mw.deadlines[0]) > 65*time.Second {
			t.Fatalf("expected initial read deadline ~60s from now, got %v", mw.deadlines[0])
		}
		if !mw.deadlines[1].IsZero() {
			t.Fatalf("expected read deadline cleared to zero time.Time{} after body read, got %v", mw.deadlines[1])
		}
	})

	t.Run("GetStatsAndCollectDashboardTelemetryDoNotHoldGsMuWhileLockingSession", func(t *testing.T) {
		gs := NewGatewayServerWithDeps(nil, &StateStore{})
		defer gs.Close()

		s := NewAcpProjectSession("sid:nolocknest:1", t.TempDir(), "sys")
		s.SessionID = "sid-nest-1"
		gs.mu.Lock()
		gs.sessions[s.ConvKey] = s
		gs.mu.Unlock()

		// Hold s.mu.Lock() while GetStats() runs in a goroutine; gs.mu.Lock() MUST succeed immediately
		// (would deadlock if GetStats held gs.mu.RLock() while waiting on s.mu.Lock()).
		s.mu.Lock()
		statsDone := make(chan struct{})
		go func() {
			_ = gs.GetStats()
			close(statsDone)
		}()
		time.Sleep(15 * time.Millisecond)

		writerAcquired := make(chan struct{})
		go func() {
			gs.mu.Lock()
			gs.mu.Unlock()
			close(writerAcquired)
		}()

		select {
		case <-writerAcquired:
			// Success! gs.mu writer was not starved/blocked by GetStats waiting on s.mu!
		case <-time.After(1 * time.Second):
			s.mu.Unlock()
			t.Fatal("gs.mu.Lock() blocked while GetStats() waited on s.mu.Lock() -> gs.mu.RLock() was nested!")
		}
		s.mu.Unlock()
		<-statsDone

		// Same verification for CollectDashboardTelemetry.
		s.mu.Lock()
		dashDone := make(chan struct{})
		go func() {
			_, _ = gs.CollectDashboardTelemetry(map[string]bool{})
			close(dashDone)
		}()
		time.Sleep(15 * time.Millisecond)

		writerAcquired2 := make(chan struct{})
		go func() {
			gs.mu.Lock()
			gs.mu.Unlock()
			close(writerAcquired2)
		}()

		select {
		case <-writerAcquired2:
		case <-time.After(1 * time.Second):
			s.mu.Unlock()
			t.Fatal("gs.mu.Lock() blocked while CollectDashboardTelemetry() waited on s.mu.Lock()!")
		}
		s.mu.Unlock()
		<-dashDone
	})
}

func TestW1_10_LazyReqFpSkippedOnIdleAndResolvedOnActiveCoalesce(t *testing.T) {
	gs := NewGatewayServerWithDeps(nil, &StateStore{})
	defer gs.Close()

	cwd := t.TempDir()
	idleSess := NewAcpProjectSession("sid:lazy:u:1", cwd, "sys")
	idleSess.SessionID = "sid-lazy-idle"
	gs.mu.Lock()
	gs.sessions[idleSess.ConvKey] = idleSess
	gs.mu.Unlock()

	var calls atomic.Int32
	lazyFn := func() string {
		calls.Add(1)
		return "lazy-fp-123"
	}

	// Normal idle session: neither detached nor active lookup should evaluate lazyFn!
	if det, matched := gs.findSessionWithDetachedTurnLazy(idleSess.ConvKey, cwd, "sys", "tfp", lazyFn, "fufp", 1); det != nil || matched {
		t.Fatalf("unexpected detached match on idle session: %v %v", det, matched)
	}
	if act, cancel := gs.findSessionWithActiveTurnLazy(idleSess.ConvKey, cwd, lazyFn); act != nil || cancel != nil {
		t.Fatalf("unexpected active match on idle session: %v %v", act, cancel)
	}
	if calls.Load() != 0 {
		t.Fatalf("expected 0 lazyReqFp evaluations on idle session, got %d", calls.Load())
	}

	// Arm an active soft-detachable turn with a lazy provider on Request 1.
	var req1Calls atomic.Int32
	req1Lazy := func() string {
		req1Calls.Add(1)
		return "lazy-fp-match"
	}
	var req2Calls atomic.Int32
	req2Lazy := func() string {
		req2Calls.Add(1)
		return "lazy-fp-match"
	}
	cancelled := false
	idleSess.mu.Lock()
	idleSess.activeTurn = &activeTurnState{}
	idleSess.activeReqCancel = func() { cancelled = true }
	idleSess.activeTurnReqFp = ""
	idleSess.mu.Unlock()
	tok := gs.setActiveReqFpFn(idleSess, req1Lazy)
	defer gs.clearActiveReqFpFn(idleSess, tok)

	act, cancelPrev := gs.findSessionWithActiveTurnLazy(idleSess.ConvKey, cwd, req2Lazy)
	if act != idleSess || cancelPrev == nil {
		t.Fatalf("expected lazy active-turn coalesce match, got act=%v cancel=%v", act, cancelPrev)
	}
	if req1Calls.Load() != 1 || req2Calls.Load() != 1 {
		t.Fatalf("expected both lazy providers evaluated once on coalesce, got req1=%d req2=%d", req1Calls.Load(), req2Calls.Load())
	}
	cancelPrev()
	if !cancelled {
		t.Fatal("expected cancelPrev to invoke Request 1 cancel func")
	}
	idleSess.mu.Lock()
	if !idleSess.coalesceHandoff || idleSess.activeTurnReqFp != "lazy-fp-match" {
		t.Fatalf("expected coalesceHandoff=true and activeTurnReqFp populated, got handoff=%v fp=%q", idleSess.coalesceHandoff, idleSess.activeTurnReqFp)
	}
	idleSess.releaseTurnClaimLocked()
	idleSess.mu.Unlock()
}
