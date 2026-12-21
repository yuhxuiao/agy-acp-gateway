package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func TestTrack2B_W109_ConcurrentBuildFederatedDashboardPeerDashCacheRaceFree(t *testing.T) {
	waitQuotaRefreshIdle(t)
	resetPeerDashboardCacheForTest()
	resetCreditsTierCacheForTest()
	origAM := GlobalAccountManager
	origDB := GatewayStateDB
	t.Cleanup(func() {
		waitQuotaRefreshIdle(t)
		GlobalAccountManager.StopAll()
		GlobalAccountManager = origAM
		resetPeerDashboardCacheForTest()
		resetCreditsTierCacheForTest()
		initConfig()
		InitGlobalStore(origDB)
	})

	tmp := t.TempDir()
	accFile := filepath.Join(tmp, "accounts.json")

	capUsed := 40.0
	capRem := 160.0
	tpUsed := 5.0
	tpRem := 45.0
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"now": time.Now().UTC().Format(time.RFC3339),
			"gateway": map[string]any{
				"instanceId":           "acct-race",
				"instanceLabel":        "Race Peer",
				"engineAlive":          true,
				"activeSessionsCount":  1,
				"maxLiveWorkers":       4,
				"maxConcurrentPrompts": 2,
			},
			"quota": QuotaSnapshot{
				Status:    "ok",
				UpdatedAt: time.Now().UTC().Format(time.RFC3339),
				PlanTier:  "ultra",
				PlanLabel: "Ultra 20x",
				Groups: []QuotaGroup{
					{
						Name: "Gemini Models",
						Buckets: []QuotaBucket{
							{Window: "5h", RemainingFraction: 0.8},
						},
					},
				},
				Deduction: &QuotaDeduction{
					Cap5hUsd:          200,
					CapWeeklyUsd:      800,
					PoolUsed5hUsd:     &capUsed,
					PoolRem5hUsd:      &capRem,
					PoolUsedWeeklyUsd: &capUsed,
					PoolRemWeeklyUsd:  &capRem,
					EffectiveRemUsd:   &capRem,
					BurnAnomaly5h:     &QuotaBurnAnomaly{Kind: "multiplier_anomaly", Severity: "warn"},
				},
				ThirdPartyPool: &ThirdPartyPool{
					GroupName:         "3p",
					Available:         true,
					State:             QuotaStateKnown,
					Cap5hUsd:          50,
					CapWeeklyUsd:      200,
					PoolUsed5hUsd:     &tpUsed,
					PoolRem5hUsd:      &tpRem,
					PoolUsedWeeklyUsd: &tpUsed,
					PoolRemWeeklyUsd:  &tpRem,
					EffectiveRemUsd:   &tpRem,
				},
			},
			"windows": map[string]WindowAggregate{
				"allTime": {StepsCount: 2, CostUsd: 0.42},
			},
		})
	}))
	defer peerSrv.Close()

	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "gateway.db"))
	t.Setenv("AGY_ACCOUNTS_FILE", accFile)
	t.Setenv("AGY_INSTANCE_ID", "primary")
	t.Setenv("AGY_INSTANCE_LABEL", "Primary")
	t.Setenv("AGY_DASHBOARD_PEERS", "acct-race|Race Peer|"+peerSrv.URL)
	initConfig()

	GlobalAccountManager = NewAccountManager()
	GlobalAccountManager.Init()
	if _, err := GlobalAccountManager.UpsertAccount(AccountProfile{
		ID:                "acct-race",
		Label:             "Race Peer",
		Enabled:           true,
		ProxyPreset:       "direct",
		MaxLiveWorkers:    4,
		PlanTierOverride:  "ultra_5x",
		IgnoreBurnAnomaly: true,
		AllowedModels:     []string{"gemini-4-neon"},
	}); err != nil {
		t.Fatalf("upsert acct-race: %v", err)
	}
	if _, err := GlobalAccountManager.PerformAccountActionEx(AccountActionRequest{AccountID: "primary", Action: "disable"}); err != nil {
		t.Fatalf("disable primary: %v", err)
	}

	gs := NewGatewayServer()
	defer gs.Close()

	// Warm peerDashCache once so all goroutines share the exact same cached *peerDashboardDecoded.
	warm := BuildFederatedDashboardPayload(gs, false)
	if warm == nil {
		t.Fatal("warm federated payload nil")
	}

	const workers = 16
	const iters = 15
	var wg sync.WaitGroup
	errCh := make(chan error, workers*iters)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				p := BuildFederatedDashboardPayload(gs, false)
				insts, _ := p["instances"].([]map[string]any)
				if len(insts) < 2 {
					errCh <- fmt.Errorf("expected >=2 instances, got %d", len(insts))
					return
				}
				pq, ok := insts[1]["quota"].(QuotaSnapshot)
				if !ok {
					errCh <- fmt.Errorf("peer quota wrong type: %T", insts[1]["quota"])
					return
				}
				if pq.PlanTier != "ultra_5x" || pq.PlanLabel != "Ultra 5x" {
					errCh <- fmt.Errorf("expected ultra_5x override on cloned peerQuota, got tier=%q label=%q", pq.PlanTier, pq.PlanLabel)
					return
				}
				if pq.Deduction == nil || pq.Deduction.Cap5hUsd != 0 || pq.Deduction.BurnAnomaly5h != nil {
					errCh <- fmt.Errorf("expected zeroed Deduction caps & cleared burn anomaly, got %+v", pq.Deduction)
					return
				}
				if pq.ThirdPartyPool == nil || pq.ThirdPartyPool.Cap5hUsd != 0 {
					errCh <- fmt.Errorf("expected zeroed ThirdPartyPool caps, got %+v", pq.ThirdPartyPool)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify the cached peerDashCache entry itself was never mutated in-place.
	peerDashCacheMu.Lock()
	var cached *peerDashboardDecoded
	for _, entry := range peerDashCache {
		cached = entry.decoded
		break
	}
	peerDashCacheMu.Unlock()
	if cached == nil {
		t.Fatal("expected peerDashCache entry")
	}
	if cached.Quota.PlanTier != "ultra" || cached.Quota.Deduction == nil || cached.Quota.Deduction.Cap5hUsd != 200 {
		t.Fatalf("peerDashCache entry was mutated in place: tier=%q deduction=%+v", cached.Quota.PlanTier, cached.Quota.Deduction)
	}
}

func TestTrack2B_W104_NonBlockingRefreshAndDebounce(t *testing.T) {
	waitQuotaRefreshIdle(t)
	resetPeerDashboardCacheForTest()
	resetCreditsTierCacheForTest()
	quotaMu.Lock()
	prevQuota, prevAt, prevErr, prevAtt, prevSteps := cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps
	cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps = nil, time.Time{}, nil, time.Time{}, 0
	quotaMu.Unlock()
	origAM := GlobalAccountManager
	origDB := GatewayStateDB
	t.Cleanup(func() {
		waitQuotaRefreshIdle(t)
		GlobalAccountManager = origAM
		resetPeerDashboardCacheForTest()
		resetCreditsTierCacheForTest()
		quotaMu.Lock()
		cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps = prevQuota, prevAt, prevErr, prevAtt, prevSteps
		quotaMu.Unlock()
		initConfig()
		InitGlobalStore(origDB)
	})

	tmp := t.TempDir()
	callLog := filepath.Join(tmp, "quota-calls.txt")
	slowBin := filepath.Join(tmp, "agy-slow-usage")
	r5 := time.Now().Add(3 * time.Hour).UTC().Format(time.RFC3339)
	rw := time.Now().Add(4 * 24 * time.Hour).UTC().Format(time.RFC3339)
	script := "#!/bin/sh\n" +
		"echo hit >> '" + callLog + "'\n" +
		"sleep 0.35\n" +
		"echo '{\"command\":{\"data\":{\"description\":\"Google AI Ultra\",\"groups\":[{\"name\":\"Gemini Models\",\"buckets\":[{\"window\":\"5h\",\"remaining_fraction\":0.9,\"reset_time\":\"" + r5 + "\"},{\"window\":\"weekly\",\"remaining_fraction\":0.95,\"reset_time\":\"" + rw + "\"}]}]}}}'\n"
	if err := os.WriteFile(slowBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "gateway.db"))
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "accounts.json"))
	t.Setenv("AGY_QUOTA_BIN", slowBin)
	initConfig()
	GlobalAccountManager = NewAccountManager()

	gs := NewGatewayServer()
	defer gs.Close()

	// 1. Cold ?refresh=1 via BuildDashboardPayload must return in <50ms with quota.refreshing=true
	// while the 350ms CLI runs asynchronously in the background.
	t0 := time.Now()
	payload := BuildDashboardPayload(gs, true)
	elapsed := time.Since(t0)
	if elapsed >= 50*time.Millisecond {
		t.Fatalf("expected non-blocking ?refresh=1 to return in <50ms, took %v", elapsed)
	}
	q, ok := payload["quota"].(QuotaSnapshot)
	if !ok {
		t.Fatalf("unexpected quota type %T", payload["quota"])
	}
	if !q.Refreshing {
		t.Fatalf("expected quota.Refreshing=true on async refresh trigger, got %+v", q)
	}
	rawJSON, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rawJSON), `"refreshing":true`) {
		t.Fatalf("expected JSON to include \"refreshing\":true, got %s", string(rawJSON))
	}

	// Wait for the background CLI refresh to complete.
	waitQuotaRefreshIdle(t)
	rawCalls, _ := os.ReadFile(callLog)
	if cnt := strings.Count(string(rawCalls), "hit"); cnt != 1 {
		t.Fatalf("expected exactly 1 background /usage call, got %d", cnt)
	}

	// 2. Freshness debounce (<15s): another ?refresh=1 immediately after a fresh "ok" reading
	// must return immediately without spawning a second CLI subprocess.
	t1 := time.Now()
	payload2 := BuildDashboardPayload(gs, true)
	if d := time.Since(t1); d >= 50*time.Millisecond {
		t.Fatalf("debounced ?refresh=1 took %v, want <50ms", d)
	}
	q2, _ := payload2["quota"].(QuotaSnapshot)
	if q2.Status != "ok" || q2.Refreshing {
		t.Fatalf("expected debounced fresh ok quota with refreshing=false, got %+v", q2)
	}
	waitQuotaRefreshIdle(t)
	rawCalls2, _ := os.ReadFile(callLog)
	if cnt := strings.Count(string(rawCalls2), "hit"); cnt != 1 {
		t.Fatalf("15s freshness debounce failed: expected still 1 /usage call, got %d", cnt)
	}
}

func TestTrack2B_W102_DisabledPrimaryShortCircuitAndTenMinInterval(t *testing.T) {
	waitQuotaRefreshIdle(t)
	resetPeerDashboardCacheForTest()
	quotaMu.Lock()
	prevQuota, prevAt, prevErr, prevAtt, prevSteps := cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps
	cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps = nil, time.Time{}, nil, time.Time{}, 0
	quotaMu.Unlock()
	origAM := GlobalAccountManager
	origDB := GatewayStateDB
	t.Cleanup(func() {
		waitQuotaRefreshIdle(t)
		GlobalAccountManager.StopAll()
		GlobalAccountManager = origAM
		resetPeerDashboardCacheForTest()
		quotaMu.Lock()
		cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps = prevQuota, prevAt, prevErr, prevAtt, prevSteps
		quotaMu.Unlock()
		initConfig()
		InitGlobalStore(origDB)
	})

	tmp := t.TempDir()
	callLog := filepath.Join(tmp, "should-not-run.txt")
	mockBin := filepath.Join(tmp, "agy-mock")
	r5 := time.Now().Add(3 * time.Hour).UTC().Format(time.RFC3339)
	script := "#!/bin/sh\ncase \" $* \" in *\" usage --json \"*) echo hit >> '" + callLog + "' ;; esac\necho '{\"command\":{\"data\":{\"description\":\"Google AI Ultra\",\"groups\":[{\"name\":\"Gemini Models\",\"buckets\":[{\"window\":\"5h\",\"remaining_fraction\":0.8,\"reset_time\":\"" + r5 + "\"}]}]}}}'\n"
	if err := os.WriteFile(mockBin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "gateway.db"))
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "accounts.json"))
	t.Setenv("AGY_QUOTA_BIN", mockBin)
	initConfig()

	GlobalAccountManager = NewAccountManager()
	GlobalAccountManager.Init()
	if _, err := GlobalAccountManager.PerformAccountActionEx(AccountActionRequest{AccountID: "primary", Action: "disable"}); err != nil {
		t.Fatalf("disable primary: %v", err)
	}

	gs := NewGatewayServer()
	defer gs.Close()

	// Disabled primary short-circuits BuildDashboardPayload, FetchOfficialQuota, and BuildQuotaLitePayload.
	p := BuildDashboardPayload(gs, true)
	q, ok := p["quota"].(QuotaSnapshot)
	if !ok || q.Status != QuotaStateNotEnabled {
		t.Fatalf("expected disabled primary BuildDashboardPayload quota.status=not_enabled, got %#v", p["quota"])
	}
	if _, okWins := p["windows"].(map[string]WindowAggregate); !okWins {
		t.Fatalf("expected disabled primary skeleton to include windows map, got %T", p["windows"])
	}
	if qf := FetchOfficialQuota(true); qf.Status != QuotaStateNotEnabled {
		t.Fatalf("expected FetchOfficialQuota(true) not_enabled when disabled, got %+v", qf)
	}
	if ql := BuildQuotaLitePayload(true); ql.Status != QuotaStateNotEnabled {
		t.Fatalf("expected BuildQuotaLitePayload(true) not_enabled when disabled, got %+v", ql)
	}
	waitQuotaRefreshIdle(t)
	if _, err := os.Stat(callLog); !os.IsNotExist(err) {
		t.Fatal("disabled primary must never spawn /usage CLI")
	}

	// Re-enable primary and verify 10m active background refresh interval when AGY_QUOTA_AUTO_POLL=true.
	t.Setenv("AGY_QUOTA_AUTO_POLL", "true")
	initConfig()
	t.Cleanup(func() { initConfig() })
	if _, err := GlobalAccountManager.PerformAccountActionEx(AccountActionRequest{AccountID: "primary", Action: "enable"}); err != nil {
		t.Fatalf("enable primary: %v", err)
	}
	seedSnap := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: time.Now().Add(-5 * time.Minute).UTC().Format(time.RFC3339),
		Groups: []QuotaGroup{
			{Name: "Gemini Models", Buckets: []QuotaBucket{{Window: "5h", RemainingFraction: 0.7, ResetTime: r5}}},
		},
	}
	quotaMu.Lock()
	cachedQuota = &seedSnap
	cachedQuotaAt = time.Now().Add(-5 * time.Minute)
	lastQuotaAttemptAt = cachedQuotaAt
	quotaBackoffSteps = 0
	quotaMu.Unlock()
	lastGatewayTurn.Store(time.Now().Unix())

	_ = FetchOfficialQuota(false)
	waitQuotaRefreshIdle(t)
	if _, err := os.Stat(callLog); !os.IsNotExist(err) {
		t.Fatal("active background FetchOfficialQuota must not refresh at 5m (<10m interval)")
	}

	quotaMu.Lock()
	cachedQuotaAt = time.Now().Add(-11 * time.Minute)
	lastQuotaAttemptAt = cachedQuotaAt
	quotaMu.Unlock()

	_ = FetchOfficialQuota(false)
	waitQuotaRefreshIdle(t)
	raw, _ := os.ReadFile(callLog)
	if cnt := strings.Count(string(raw), "hit"); cnt != 1 {
		t.Fatalf("expected active background FetchOfficialQuota to refresh at 11m (>=10m interval), got %d calls", cnt)
	}
}

func TestTrack2B_W109_IsWorkerRunningAndDashPortsBootReadiness(t *testing.T) {
	am := NewAccountManager()
	am.accounts = []AccountProfile{
		{ID: "primary", Label: "Primary", Primary: true, Enabled: false, SchedState: SchedStateDisabled},
		{ID: "child-boot", Label: "Booting Child", Primary: false, Enabled: true, AllowedModels: []string{"gemini-4-neon"}},
		{ID: "child-ready", Label: "Ready Child", Primary: false, Enabled: true, AllowedModels: []string{"gemini-4-neon"}},
		{ID: "child-synth", Label: "Synthetic Child", Primary: false, Enabled: true, AllowedModels: []string{"gemini-4-neon"}},
	}
	am.enabledAccountCount.Store(3)

	// 1. Booting worker: cmd != nil && healthyAt.IsZero() -> IsWorkerRunning MUST return false.
	bootProc := &accountWorkerProc{
		id:        "child-boot",
		gwPort:    28910,
		dashPort:  28911,
		cmd:       exec.Command("true"),
		transport: &http.Transport{},
		readyCh:   make(chan struct{}),
		done:      make(chan struct{}),
	}
	// 2. Healthy worker: cmd != nil && !healthyAt.IsZero() -> IsWorkerRunning MUST return true.
	readyProc := &accountWorkerProc{
		id:        "child-ready",
		gwPort:    28912,
		dashPort:  28913,
		cmd:       exec.Command("true"),
		transport: &http.Transport{},
		readyCh:   make(chan struct{}),
		done:      make(chan struct{}),
		healthyAt: time.Now(),
	}
	// 3. Synthetic test worker: readyCh == nil && cmd == nil -> IsWorkerRunning MUST return true.
	synthProc := &accountWorkerProc{
		id:        "child-synth",
		gwPort:    28914,
		dashPort:  28915,
		transport: &http.Transport{},
	}

	am.mu.Lock()
	am.workers["child-boot"] = bootProc
	am.workers["child-ready"] = readyProc
	am.workers["child-synth"] = synthProc
	am.mu.Unlock()

	if running, gwP, dashP := am.IsWorkerRunning("child-boot"); running || gwP != 0 || dashP != 0 {
		t.Fatalf("expected IsWorkerRunning(child-boot)=false while healthyAt.IsZero() && cmd!=nil, got running=%v gw=%d dash=%d", running, gwP, dashP)
	}
	if running, gwP, dashP := am.IsWorkerRunning("child-ready"); !running || gwP != 28912 || dashP != 28913 {
		t.Fatalf("expected IsWorkerRunning(child-ready)=true once healthyAt set, got running=%v gw=%d dash=%d", running, gwP, dashP)
	}
	if running, gwP, dashP := am.IsWorkerRunning("child-synth"); !running || gwP != 28914 || dashP != 28915 {
		t.Fatalf("expected IsWorkerRunning(child-synth)=true for synthetic worker, got running=%v gw=%d dash=%d", running, gwP, dashP)
	}

	// Verify isReadyForLoopback mirrors the exact guard used by ResolveTargetAccountEx dashPorts.
	if bootProc.isReadyForLoopback() {
		t.Fatal("booting worker must not be ready for loopback dashPort")
	}
	if !readyProc.isReadyForLoopback() || !synthProc.isReadyForLoopback() {
		t.Fatal("healthy and synthetic workers must be ready for loopback dashPort")
	}

	// Once healthyAt is populated on bootProc, IsWorkerRunning transitions to true.
	am.mu.Lock()
	bootProc.healthyAt = time.Now()
	am.mu.Unlock()
	if running, gwP, dashP := am.IsWorkerRunning("child-boot"); !running || gwP != 28910 || dashP != 28911 {
		t.Fatalf("expected IsWorkerRunning(child-boot)=true after healthyAt set, got running=%v gw=%d dash=%d", running, gwP, dashP)
	}
}

func TestTrack2B_W106_GovernorRespects30sIdleGraceUnder60PctAndChildGCEnv(t *testing.T) {
	origAM := GlobalAccountManager
	origDB := GatewayStateDB
	t.Cleanup(func() {
		GlobalAccountManager = origAM
		initConfig()
		InitGlobalStore(origDB)
	})

	tmp := t.TempDir()
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "gov.db"))
	t.Setenv("AGY_GLOBAL_IDLE_TARGET", "3")
	t.Setenv("AGY_GLOBAL_BURST_MAX_LIVE_WORKERS", "8")
	t.Setenv("AGY_GLOBAL_MAX_LIVE_WORKERS", "")
	initConfig()

	var memUsagePct atomic.Int64
	memUsagePct.Store(35) // 35% (< 60%)
	restoreMem := setCgroupMemoryReaderForTest(func() CgroupMemoryStatus {
		pct := float64(memUsagePct.Load())
		limit := int64(6144) * 1024 * 1024 // 6 GiB
		ws := int64(float64(limit) * pct / 100.0)
		return CgroupMemoryStatus{
			Version:         2,
			CurrentBytes:    ws,
			WorkingSetBytes: ws,
			LimitBytes:      limit,
			UsagePct:        pct,
			HasLiveUsage:    true,
		}
	})
	defer restoreMem()

	gs := NewGatewayServer()
	defer gs.Close()

	now := time.Now()
	// 3 BUSY + 1 T1 young IDLE (10s < 30s) + 1 T1 mature IDLE (45s >= 30s) + 1 T0 util young IDLE (5s) = 6 live (> idleTarget 3, excess=3).
	v2322SeedSession(gs, "sid:busy-1", "00000000-0000-4000-8000-000000090001", "BUSY", now.Add(-5*time.Second), 20000)
	v2322SeedSession(gs, "sid:busy-2", "00000000-0000-4000-8000-000000090002", "BUSY", now.Add(-5*time.Second), 20000)
	v2322SeedSession(gs, "sid:busy-3", "00000000-0000-4000-8000-000000090003", "BUSY", now.Add(-5*time.Second), 20000)
	sYoungT1 := v2322SeedSession(gs, "sid:t1-young-10s", "00000000-0000-4000-8000-000000090004", "IDLE", now.Add(-10*time.Second), 12000)
	sMatureT1 := v2322SeedSession(gs, "sid:t1-mature-45s", "00000000-0000-4000-8000-000000090005", "IDLE", now.Add(-45*time.Second), 12000)
	sYoungT0 := v2322SeedSession(gs, "util:t0-young-5s", "00000000-0000-4000-8000-000000090006", "IDLE", now.Add(-5*time.Second), 5000)

	am := NewAccountManager()
	am.accounts = []AccountProfile{{ID: "primary", Label: "Primary", Primary: true, Enabled: true, MaxLiveWorkers: 8}}
	am.enabledAccountCount.Store(1)
	am.setPrimaryGatewayForTest(gs)
	GlobalAccountManager = am

	res := am.runGlobalMemoryGovernorTick(now)
	if res.HibernatedByCap != 2 {
		t.Fatalf("expected exactly 2 evictions (T0 util + T1>=30s) while T1<30s is protected at 35%% mem, got %+v", res)
	}
	if sYoungT0.SessionID != "" {
		t.Fatalf("expected T0 util session evicted immediately, still live: %q", sYoungT0.SessionID)
	}
	if sMatureT1.SessionID != "" {
		t.Fatalf("expected T1 mature (45s) session evicted, still live: %q", sMatureT1.SessionID)
	}
	if sYoungT1.SessionID == "" {
		t.Fatalf("expected T1 young (10s < 30s) session protected under mem < 60%%, but it was hibernated")
	}

	// Verify estChildGatewayRssMB == 120 and >=4GiB right-sized child gateway & leaf worker GC env defaults.
	if estChildGatewayRssMB != 120 {
		t.Fatalf("estChildGatewayRssMB = %d, want 120", estChildGatewayRssMB)
	}
	t.Setenv("GOGC", "")
	t.Setenv("AGY_CHILD_GOMEMLIMIT", "")
	t.Setenv("AGY_CHILD_GOGC", "")
	t.Setenv("AGY_CHILD_GATEWAY_GOMEMLIMIT", "")
	acc := AccountProfile{ID: "acct-gc", Label: "GC Child", Enabled: true, MaxLiveWorkers: 8}
	env6G := buildAccountWorkerEnvEx(acc, filepath.Join(tmp, "gc6"), "", "", 28920, 28921, 8, 8, 8, 14, 18891, false)
	for k, want := range map[string]string{
		"GOGC":                 "75",
		"GOMEMLIMIT":           "144MiB",
		"AGY_CHILD_GOGC":       "60",
		"AGY_CHILD_GOMEMLIMIT": "220MiB",
	} {
		if got := lookupEnvSliceValue(env6G, k); got != want {
			t.Fatalf("6GiB child env %s = %q, want %q", k, got, want)
		}
	}

	// Verify auxiliary CLI subprocess env defaults (GOGC=100, GOMEMLIMIT=192MiB).
	qEnv := quotaCmdEnv([]string{"PATH=/usr/bin", "GOGC=25", "GOMEMLIMIT=80MiB"})
	if got := lookupEnvSliceValue(qEnv, "GOGC"); got != "100" {
		t.Fatalf("quotaCmdEnv GOGC = %q, want 100", got)
	}
	if got := lookupEnvSliceValue(qEnv, "GOMEMLIMIT"); got != "192MiB" {
		t.Fatalf("quotaCmdEnv GOMEMLIMIT = %q, want 192MiB", got)
	}
	accSubEnv := buildAccountSubprocessEnvForGOOS([]string{"PATH=/usr/bin"}, "linux", filepath.Join(tmp, "h"), "")
	if got := lookupEnvSliceValue(accSubEnv, "GOGC"); got != "100" {
		t.Fatalf("buildAccountSubprocessEnvForGOOS GOGC = %q, want 100", got)
	}
	if got := lookupEnvSliceValue(accSubEnv, "GOMEMLIMIT"); got != "192MiB" {
		t.Fatalf("buildAccountSubprocessEnvForGOOS GOMEMLIMIT = %q, want 192MiB", got)
	}
}

func TestTrack2B_W109_SlotHeaderInitialAndFinalTrailerRoundTrip(t *testing.T) {
	origAM := GlobalAccountManager
	origDB := GatewayStateDB
	t.Cleanup(func() {
		GlobalAccountManager = origAM
		initConfig()
		InitGlobalStore(origDB)
	})

	tmp := t.TempDir()
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "slot_trailer.db"))
	t.Setenv("AGY_GW_LOG", filepath.Join(tmp, "gateway.log"))
	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
	initConfig()

	// Verify copyCleanProxyResponseHeaders strips both X-Agy-Slot-Usage and X-Agy-Slot-Usage-Final.
	srcHdr := make(http.Header)
	srcHdr.Set(internalSlotUsageHeader, "3/8")
	srcHdr.Set(internalSlotUsageFinalHeader, "1/8")
	srcHdr.Set("Content-Type", "text/event-stream")
	dstHdr := make(http.Header)
	copyCleanProxyResponseHeaders(dstHdr, srcHdr)
	if dstHdr.Get(internalSlotUsageHeader) != "" || dstHdr.Get(internalSlotUsageFinalHeader) != "" {
		t.Fatalf("internal slot headers leaked to client: %+v", dstHdr)
	}

	var mode atomic.Int32 // 0 = X-Agy-Slot-Usage-Final trailer, 1 = legacy X-Agy-Slot-Usage trailer fallback
	midStreamRelease := make(chan struct{})
	firstChunkSent := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set(internalSlotUsageHeader, "5/8")
		if mode.Load() == 0 {
			w.Header().Add("Trailer", internalSlotUsageFinalHeader)
		} else {
			w.Header().Add("Trailer", internalSlotUsageHeader)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("data: {\"type\":\"ping\"}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		if mode.Load() == 0 {
			close(firstChunkSent)
			<-midStreamRelease
			w.Header().Set(internalSlotUsageFinalHeader, "2/8")
		} else {
			w.Header().Set(internalSlotUsageHeader, "1/8")
		}
	}))
	defer srv.Close()

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}

	am := NewAccountManager()
	am.baseDataDir = tmp
	GlobalAccountManager = am
	am.accounts = []AccountProfile{
		{ID: "primary", Label: "Primary", Primary: true, Enabled: false, SchedState: SchedStateDisabled},
		{ID: "child-slot", Label: "Child Slot", Primary: false, Enabled: true, Priority: 10, AllowedModels: []string{"gemini-4-carbon"}},
	}
	am.enabledAccountCount.Store(1)
	am.routing = AccountPoolConfig{Strategy: RouteStrategyFillFirst}.Normalized()
	if err := writeTestDummyOAuth(am, "child-slot"); err != nil {
		t.Fatal(err)
	}
	proc := &accountWorkerProc{
		id:        "child-slot",
		gwPort:    port,
		dashPort:  port,
		transport: &http.Transport{},
		done:      make(chan struct{}),
		readyCh:   make(chan struct{}),
		healthyAt: time.Now(),
	}
	proc.finishReady(nil)
	am.workers["child-slot"] = proc

	// Case 1: Initial X-Agy-Slot-Usage=5/8 recorded mid-stream, then final trailer X-Agy-Slot-Usage-Final=2/8 recorded after EOF.
	reqBody := []byte(`{"model":"gemini-4-carbon","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	doneCh := make(chan bool, 1)
	go func() {
		_, _, finish, handled := am.TryRouteAPIRequestWithFinish(rr, req)
		finish()
		doneCh <- handled
	}()

	<-firstChunkSent
	// Give RoundTrip header processing a tiny beat to record initial header hint while body is still streaming.
	deadline := time.Now().Add(2 * time.Second)
	var midOcc int64 = -1
	for time.Now().Before(deadline) {
		am.healthMu.RLock()
		if st := am.healthStates["child-slot"]; st != nil {
			midOcc = st.recentOccupiedSlots
		}
		am.healthMu.RUnlock()
		if midOcc == 5 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if midOcc != 5 {
		close(midStreamRelease)
		t.Fatalf("expected initial X-Agy-Slot-Usage=5/8 recorded mid-stream, got %d", midOcc)
	}
	close(midStreamRelease)
	if handled := <-doneCh; !handled {
		t.Fatal("expected request handled by child-slot")
	}

	am.healthMu.RLock()
	finalOcc := am.healthStates["child-slot"].recentOccupiedSlots
	am.healthMu.RUnlock()
	if finalOcc != 2 {
		t.Fatalf("expected final X-Agy-Slot-Usage-Final=2/8 trailer to update slot hint, got %d", finalOcc)
	}
	if rr.Header().Get(internalSlotUsageHeader) != "" || rr.Header().Get(internalSlotUsageFinalHeader) != "" {
		t.Fatalf("internal slot usage headers must not leak into client response: %+v", rr.Header())
	}

	// Case 2: Rolling-upgrade fallback when child sends legacy Trailer: X-Agy-Slot-Usage=1/8.
	mode.Store(1)
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(reqBody))
	req2.Header.Set("Content-Type", "application/json")
	rr2 := httptest.NewRecorder()
	_, _, finish2, handled2 := am.TryRouteAPIRequestWithFinish(rr2, req2)
	finish2()
	if !handled2 {
		t.Fatal("expected rolling-upgrade request handled")
	}
	am.healthMu.RLock()
	fallbackOcc := am.healthStates["child-slot"].recentOccupiedSlots
	am.healthMu.RUnlock()
	if fallbackOcc != 1 {
		t.Fatalf("expected rolling-upgrade Trailer X-Agy-Slot-Usage=1/8 fallback, got %d", fallbackOcc)
	}
}

type deadlineTrackingResponseWriter struct {
	hdr       http.Header
	buf       bytes.Buffer
	deadlines []time.Time
	mu        sync.Mutex
}

func (d *deadlineTrackingResponseWriter) Header() http.Header {
	if d.hdr == nil {
		d.hdr = make(http.Header)
	}
	return d.hdr
}
func (d *deadlineTrackingResponseWriter) WriteHeader(int) {}
func (d *deadlineTrackingResponseWriter) Write(p []byte) (int, error) {
	return d.buf.Write(p)
}
func (d *deadlineTrackingResponseWriter) Flush() {}
func (d *deadlineTrackingResponseWriter) SetWriteDeadline(t time.Time) error {
	d.mu.Lock()
	d.deadlines = append(d.deadlines, t)
	d.mu.Unlock()
	return nil
}

func TestTrack2B_W109_StreamProxyWriteDeadlineThrottledRenewal(t *testing.T) {
	origTimeout := proxySSEWriteTimeout
	proxySSEWriteTimeout = 30 * time.Second
	t.Cleanup(func() { proxySSEWriteTimeout = origTimeout })

	pr, pw := io.Pipe()
	w := &deadlineTrackingResponseWriter{}
	done := make(chan bool, 1)
	go func() {
		ok, _, _, _ := streamProxyBodyAndRecordOutcome(w, pr, true)
		done <- ok
	}()

	for i := 0; i < 5; i++ {
		_, _ = pw.Write([]byte("data: chunk\n\n"))
		time.Sleep(5 * time.Millisecond)
	}
	_ = pw.Close()
	if ok := <-done; !ok {
		t.Fatal("expected streamProxyBodyAndRecordOutcome to complete cleanly")
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	// Expect 1 non-zero write deadline renewal (throttled across the 5 rapid chunks within <1s) + 1 zero reset on defer exit.
	nonZero := 0
	for _, dl := range w.deadlines {
		if !dl.IsZero() {
			nonZero++
		}
	}
	if nonZero != 1 {
		t.Fatalf("expected throttled write deadline renewal count=1 across rapid chunks, got %d (all=%v)", nonZero, w.deadlines)
	}
	if len(w.deadlines) < 2 || !w.deadlines[len(w.deadlines)-1].IsZero() {
		t.Fatalf("expected write deadline cleared on exit, got %v", w.deadlines)
	}
}

func TestTrack2B_W104_HostWideAuxCLISemaphoreSerialization(t *testing.T) {
	origNumCPU := auxCLINumCPUFn
	auxCLINumCPUFn = func() int { return 2 }
	t.Cleanup(func() { auxCLINumCPUFn = origNumCPU })

	lockPath := filepath.Join(t.TempDir(), "aux-cli.lock")
	t.Setenv(auxCLILockEnvKey, lockPath)
	gwcfg.Reload()
	t.Cleanup(func() { gwcfg.Reload() })

	rel1, err := acquireAuxCLISlot(context.Background())
	if err != nil {
		t.Fatalf("acquire slot 1: %v", err)
	}

	// Second caller with short timeout must block and fail with DeadlineExceeded while slot 1 is held.
	ctxShort, cancelShort := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancelShort()
	if _, err := acquireAuxCLISlot(ctxShort); err == nil {
		rel1()
		t.Fatal("expected second acquireAuxCLISlot to block while first holds 1-concurrency slot")
	}

	// Concurrent waiter must acquire promptly once slot 1 releases.
	acquired := make(chan struct{})
	go func() {
		rel2, err2 := acquireAuxCLISlot(context.Background())
		if err2 == nil {
			close(acquired)
			rel2()
		}
	}()
	rel1()
	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("expected second waiter to acquire aux CLI slot after release")
	}
}

func TestTrack2B_W104_QuotaLiteRefreshTimeoutDecoupled(t *testing.T) {
	resetPeerDashboardCacheForTest()
	t.Cleanup(resetPeerDashboardCacheForTest)

	if peerFetchRefreshTimeout != 3*time.Second {
		t.Fatalf("peerFetchRefreshTimeout = %v, want 3s for non-blocking peer dashboard refresh", peerFetchRefreshTimeout)
	}
	if peerQuotaLiteRefreshTimeout < 25*time.Second {
		t.Fatalf("peerQuotaLiteRefreshTimeout = %v, want >= 25s for synchronous quota-lite refresh", peerQuotaLiteRefreshTimeout)
	}

	var sawRefresh atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/internal/quota-lite" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("refresh") == "1" {
			sawRefresh.Store(true)
			// Sleep strictly past peerFetchRefreshTimeout (3s) to prove quota-lite refresh uses peerQuotaLiteRefreshTimeout.
			select {
			case <-time.After(3200 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(QuotaLiteResponse{
			Status: "error",
			Error:  "VALIDATION_REQUIRED: account verification needed",
		})
	}))
	defer srv.Close()

	peer := gwcfg.DashboardPeerConfig{
		ID:      "child-ql-timeout",
		Label:   "Child QuotaLite",
		BaseURL: srv.URL,
	}
	q, reachable, errMsg := fetchPeerQuotaLite(peer, true, "")
	if !sawRefresh.Load() {
		t.Fatal("expected fetchPeerQuotaLite(..., true, ...) to request ?refresh=1")
	}
	if !reachable || q == nil {
		t.Fatalf("expected fetchPeerQuotaLite(force=true) to survive >3s refresh, got reachable=%v q=%+v err=%q", reachable, q, errMsg)
	}
	if !strings.Contains(q.Error, "VALIDATION_REQUIRED") {
		t.Fatalf("expected VALIDATION_REQUIRED error preserved from quota-lite response, got %+v", q)
	}
}

func TestTrack2B_W104_AuxCLISemQueueBudgetDecoupledFromExecTimeout(t *testing.T) {
	waitQuotaRefreshIdle(t)
	origNumCPU := auxCLINumCPUFn
	origQuotaTimeout := officialQuotaTimeout
	origCreditsTimeout := creditsProbeTimeout
	origBgQueueTimeout := auxCLIQueueTimeoutBackground
	auxCLINumCPUFn = func() int { return 2 }

	quotaMu.Lock()
	prevQuota, prevAt, prevErr, prevAtt, prevSteps := cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps
	cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps = nil, time.Time{}, nil, time.Time{}, 0
	quotaMu.Unlock()
	resetCreditsTierCacheForTest()

	t.Cleanup(func() {
		waitQuotaRefreshIdle(t)
		auxCLINumCPUFn = origNumCPU
		officialQuotaTimeout = origQuotaTimeout
		creditsProbeTimeout = origCreditsTimeout
		auxCLIQueueTimeoutBackground = origBgQueueTimeout
		quotaMu.Lock()
		cachedQuota, cachedQuotaAt, lastQuotaErr, lastQuotaAttemptAt, quotaBackoffSteps = prevQuota, prevAt, prevErr, prevAtt, prevSteps
		quotaMu.Unlock()
		resetCreditsTierCacheForTest()
		gwcfg.Reload()
	})

	tmp := t.TempDir()
	t.Setenv(auxCLILockEnvKey, filepath.Join(tmp, "aux-cli.lock"))
	gwcfg.Reload()

	mockBin := filepath.Join(tmp, "mock-agy.sh")
	script := `#!/bin/sh
sleep 0.04
for arg in "$@"; do
  if [ "$arg" = "/credits" ]; then
    printf '{"status":"SUCCESS","command":{"name":"credits","data":{"plan_name":"Ultra"}}}'
    exit 0
  fi
done
printf '{"command":{"data":{"groups":[{"name":"Gemini Models","buckets":[{"id":"b5h","name":"5h","window":"5h","remaining_fraction":0.75}]}]}}}'
`
	if err := os.WriteFile(mockBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write mock script: %v", err)
	}

	// 1. Slot 1 holds aux CLI lock for 220ms while slot 2 (/usage) has a 120ms exec timeout.
	// Slot 2 must wait in the queue and still receive its FULL 120ms exec timeout after acquiring the slot.
	officialQuotaTimeout = 120 * time.Millisecond
	auxCLIQueueTimeoutBackground = 2 * time.Second

	rel1, err := acquireAuxCLISlot(context.Background())
	if err != nil {
		t.Fatalf("acquire slot 1: %v", err)
	}
	go func() {
		time.Sleep(220 * time.Millisecond)
		rel1()
	}()

	start := time.Now()
	snap := fetchOfficialQuotaDoWithHome(mockBin, os.Environ(), filepath.Join(tmp, "home-usage"))
	elapsed := time.Since(start)
	if elapsed < 200*time.Millisecond {
		t.Fatalf("expected slot 2 to wait for slot 1 (~220ms), elapsed=%v", elapsed)
	}
	if snap.Status != "ok" || len(snap.Groups) == 0 {
		t.Fatalf("expected /usage to succeed with full exec timeout after queue wait, got status=%q err=%q groups=%d", snap.Status, snap.Error, len(snap.Groups))
	}

	// 2. Same decoupling check for /credits probe.
	creditsProbeTimeout = 120 * time.Millisecond
	rel2, err := acquireAuxCLISlot(context.Background())
	if err != nil {
		t.Fatalf("acquire slot for credits test: %v", err)
	}
	go func() {
		time.Sleep(220 * time.Millisecond)
		rel2()
	}()
	tier := resolveAuthoritativePlanTierFromCredits(mockBin, os.Environ(), filepath.Join(tmp, "home-credits"))
	if tier != "ultra" {
		t.Fatalf("expected /credits to succeed after queue wait with tier=ultra, got %q", tier)
	}

	// 3. Queue timeout must NOT misclassify as upstream /usage auth/proxy timeout or increment quotaBackoffSteps.
	auxCLIQueueTimeoutBackground = 60 * time.Millisecond
	officialQuotaTimeout = 500 * time.Millisecond
	quotaMu.Lock()
	quotaBackoffSteps = 0
	quotaMu.Unlock()

	relHold, err := acquireAuxCLISlot(context.Background())
	if err != nil {
		t.Fatalf("acquire hold slot: %v", err)
	}
	defer relHold()

	// With existing cachedQuota, queue contention preserves last good snapshot and leaves quotaBackoffSteps at 0.
	snapCached := fetchOfficialQuotaDoWithHome(mockBin, os.Environ(), filepath.Join(tmp, "home-busy-cached"))
	if snapCached.Status != "ok" {
		t.Fatalf("expected cached ok snapshot preserved on local queue busy, got status=%q err=%q", snapCached.Status, snapCached.Error)
	}
	quotaMu.Lock()
	stepsAfterCached := quotaBackoffSteps
	cachedQuota = nil
	lastQuotaErr = nil
	quotaMu.Unlock()
	if stepsAfterCached != 0 {
		t.Fatalf("expected quotaBackoffSteps=0 on local queue busy, got %d", stepsAfterCached)
	}

	// Without cachedQuota, queue contention returns a local queue busy error (NOT auth/proxy timeout) and does not increment backoff.
	snapCold := fetchOfficialQuotaDoWithHome(mockBin, os.Environ(), filepath.Join(tmp, "home-busy-cold"))
	if strings.Contains(strings.ToLower(snapCold.Error), "auth/proxy") || strings.Contains(snapCold.Error, "running /usage") {
		t.Fatalf("queue timeout misclassified as upstream /usage auth/proxy error: %q", snapCold.Error)
	}
	if !strings.Contains(snapCold.Error, "local aux CLI queue busy") {
		t.Fatalf("expected local aux CLI queue busy error, got %q", snapCold.Error)
	}
	quotaMu.Lock()
	stepsAfterCold := quotaBackoffSteps
	quotaMu.Unlock()
	if stepsAfterCold != 0 {
		t.Fatalf("expected quotaBackoffSteps=0 on cold local queue busy, got %d", stepsAfterCold)
	}
}

func TestTrack2B_W104_UnreachableOrStalePeerClearsRefreshingAndUIWiring(t *testing.T) {
	waitQuotaRefreshIdle(t)
	resetPeerDashboardCacheForTest()
	resetCreditsTierCacheForTest()
	origAM := GlobalAccountManager
	origDB := GatewayStateDB
	t.Cleanup(func() {
		waitQuotaRefreshIdle(t)
		GlobalAccountManager.StopAll()
		GlobalAccountManager = origAM
		resetPeerDashboardCacheForTest()
		resetCreditsTierCacheForTest()
		initConfig()
		InitGlobalStore(origDB)
	})

	tmp := t.TempDir()
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"now": time.Now().UTC().Format(time.RFC3339),
			"gateway": map[string]any{
				"instanceId":          "peer-spin",
				"instanceLabel":       "Peer Spin",
				"engineAlive":         true,
				"activeSessionsCount": 0,
				"maxLiveWorkers":      2,
			},
			"quota": QuotaSnapshot{
				Status:     "ok",
				UpdatedAt:  time.Now().UTC().Format(time.RFC3339),
				Refreshing: true,
			},
			"windows": map[string]WindowAggregate{},
		})
	}))

	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "gateway.db"))
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "accounts.json"))
	t.Setenv("AGY_INSTANCE_ID", "primary")
	t.Setenv("AGY_INSTANCE_LABEL", "Primary")
	t.Setenv("AGY_DASHBOARD_PEERS", "peer-spin|Peer Spin|"+peerSrv.URL)
	initConfig()

	GlobalAccountManager = NewAccountManager()
	GlobalAccountManager.Init()
	gs := NewGatewayServer()
	defer gs.Close()

	// Warm cache while peer is reachable and reports refreshing=true.
	p1 := BuildFederatedDashboardPayload(gs, false)
	insts1, _ := p1["instances"].([]map[string]any)
	if len(insts1) < 2 {
		t.Fatalf("expected >=2 instances, got %d", len(insts1))
	}
	if pq1, _ := insts1[1]["quota"].(QuotaSnapshot); !pq1.Refreshing {
		t.Fatalf("expected reachable peer refreshing=true initially, got %+v", pq1)
	}

	// Shut down peer and age cache entry past fresh TTL so next build falls back to stale cache (reachable=false, stale=true).
	peerSrv.Close()
	peerDashCacheMu.Lock()
	for k, v := range peerDashCache {
		v.fetchedAt = time.Now().Add(-10 * time.Second)
		peerDashCache[k] = v
	}
	peerDashCacheMu.Unlock()

	p2 := BuildFederatedDashboardPayload(gs, false)
	insts2, _ := p2["instances"].([]map[string]any)
	if len(insts2) < 2 {
		t.Fatalf("expected >=2 instances on stale fallback, got %d", len(insts2))
	}
	if reach, _ := insts2[1]["reachable"].(bool); reach {
		t.Fatalf("expected closed peer reachable=false")
	}
	if stale, _ := insts2[1]["stale"].(bool); !stale {
		t.Fatalf("expected closed peer stale=true")
	}
	if pq2, _ := insts2[1]["quota"].(QuotaSnapshot); pq2.Refreshing {
		t.Fatalf("expected peerQuota.Refreshing cleared to false when unreachable/stale, got %+v", pq2)
	}

	// Verify dashboard.html UI wiring & typography invariants (zero em-dash, zero en-dash).
	htmlBytes, err := os.ReadFile(filepath.Join("webui", "dashboard.html"))
	if err != nil {
		t.Fatalf("read webui/dashboard.html: %v", err)
	}
	htmlStr := string(htmlBytes)
	if !strings.Contains(htmlStr, "inst.reachable !== false && !inst.stale") {
		t.Fatal("dashboard.html hasAnyVisibleQuotaRefreshing must require inst.reachable !== false && !inst.stale")
	}
	if !strings.Contains(htmlStr, "visibilitychange") {
		t.Fatal("dashboard.html must wire visibilitychange to resume refresh polling when tab becomes visible")
	}
	toggleIdx := strings.Index(htmlStr, "function toggleAuto()")
	if toggleIdx < 0 || !strings.Contains(htmlStr[toggleIdx:toggleIdx+320], "updateSyncBtnSpin(state.data)") {
		t.Fatal("dashboard.html toggleAuto() must call updateSyncBtnSpin(state.data)")
	}
	if strings.ContainsRune(htmlStr, '—') || strings.ContainsRune(htmlStr, '–') {
		t.Fatal("dashboard.html must contain ZERO em-dash (U+2014) and ZERO en-dash (U+2013)")
	}
}

type w109ReadDeadlineWriter struct {
	*httptest.ResponseRecorder
	mu        sync.Mutex
	deadlines []time.Time
}

func (w *w109ReadDeadlineWriter) SetReadDeadline(t time.Time) error {
	w.mu.Lock()
	w.deadlines = append(w.deadlines, t)
	w.mu.Unlock()
	return nil
}

func assertW109PostDeadlineSetAndCleared(t *testing.T, name string, w *w109ReadDeadlineWriter) {
	t.Helper()
	w.mu.Lock()
	dls := append([]time.Time(nil), w.deadlines...)
	w.mu.Unlock()
	if len(dls) != 2 {
		t.Fatalf("%s: expected 2 SetReadDeadline calls (set + clear), got %d: %v", name, len(dls), dls)
	}
	if dls[0].IsZero() || time.Until(dls[0]) < 45*time.Second || time.Until(dls[0]) > 65*time.Second {
		t.Fatalf("%s: expected initial POST read deadline ~60s from now, got %v", name, dls[0])
	}
	if !dls[1].IsZero() {
		t.Fatalf("%s: expected read deadline cleared to zero time.Time{} after body read, got %v", name, dls[1])
	}
}

func TestW1_09_PostBodyDeadlineEnforcedAcrossDataPlaneReaders(t *testing.T) {
	t.Run("readGeminiJSONBody", func(t *testing.T) {
		mw := &w109ReadDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		req := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-neon:generateContent", strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`))
		body, ok := readGeminiJSONBody(mw, req)
		if !ok || body == nil {
			t.Fatalf("readGeminiJSONBody failed: ok=%v status=%d body=%s", ok, mw.Code, mw.Body.String())
		}
		assertW109PostDeadlineSetAndCleared(t, "readGeminiJSONBody", mw)
	})

	t.Run("readGatewayJSONBody", func(t *testing.T) {
		mw := &w109ReadDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"sunset"}`))
		raw, status, msg := readGatewayJSONBody(mw, req)
		if status != 0 || msg != "" || string(raw) != `{"prompt":"sunset"}` {
			t.Fatalf("readGatewayJSONBody = (%q, %d, %q)", string(raw), status, msg)
		}
		assertW109PostDeadlineSetAndCleared(t, "readGatewayJSONBody", mw)
	})

	t.Run("extractRequestRoutingHintsV2WithWriter", func(t *testing.T) {
		mw := &w109ReadDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"gemini-4-neon","messages":[]}`))
		hints := extractRequestRoutingHintsV2WithWriter(mw, req)
		if hints.readErr != nil || hints.malformedJSON || hints.canonicalModel != "gemini-4-neon" {
			t.Fatalf("unexpected routing hints: %+v", hints)
		}
		assertW109PostDeadlineSetAndCleared(t, "extractRequestRoutingHintsV2WithWriter", mw)

		// Pre-read body in context must reuse cached bytes without re-arming read deadlines.
		mw2 := &w109ReadDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		req2 := withPreReadBody(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), hints.rawBody)
		hints2 := extractRequestRoutingHintsV2WithWriter(mw2, req2)
		if hints2.canonicalModel != "gemini-4-neon" {
			t.Fatalf("unexpected pre-read hints: %+v", hints2)
		}
		if len(mw2.deadlines) != 0 {
			t.Fatalf("expected 0 SetReadDeadline calls when body already pre-read, got %v", mw2.deadlines)
		}
	})

	t.Run("enforceClientKeyModelAllowlist", func(t *testing.T) {
		t.Setenv("AGY_CLIENT_KEYS_FILE", filepath.Join(t.TempDir(), "client_keys.json"))
		gwcfg.Reload()
		GlobalClientKeys.ResetForTest()
		t.Cleanup(func() {
			GlobalClientKeys.ResetForTest()
			gwcfg.Reload()
		})
		_, plain, err := GlobalClientKeys.Create(ClientKeyInput{
			Name:          "w109-test-key",
			AllowedModels: []string{"gemini-4-neon"},
		})
		if err != nil {
			t.Fatalf("create client key: %v", err)
		}
		mw := &w109ReadDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"gemini-4-neon","messages":[]}`))
		req.Header.Set("x-api-key", plain)
		nextReq, allowed := enforceClientKeyModelAllowlist(mw, req)
		if !allowed || nextReq == nil {
			t.Fatalf("expected enforceClientKeyModelAllowlist allowed=true, status=%d body=%s", mw.Code, mw.Body.String())
		}
		assertW109PostDeadlineSetAndCleared(t, "enforceClientKeyModelAllowlist", mw)
	})

	t.Run("parseImageEditsMultipart", func(t *testing.T) {
		mw := &w109ReadDeadlineWriter{ResponseRecorder: httptest.NewRecorder()}
		boundary := "w109boundary"
		mpBody := "--" + boundary + "\r\nContent-Disposition: form-data; name=\"prompt\"\r\n\r\na cat\r\n--" + boundary + "--\r\n"
		req := httptest.NewRequest(http.MethodPost, "/v1/images/edits", strings.NewReader(mpBody))
		req.Header.Set("Content-Type", "multipart/form-data; boundary="+boundary)
		// Missing image part returns 400 after reading multipart stream; deadline must still be set and cleared.
		_, _, _, code, _ := parseImageEditsMultipart(mw, req, 1)
		if code == 0 {
			t.Fatal("expected missing image error code from parseImageEditsMultipart")
		}
		assertW109PostDeadlineSetAndCleared(t, "parseImageEditsMultipart", mw)
	})
}
