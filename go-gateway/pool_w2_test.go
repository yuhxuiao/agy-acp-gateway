package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type w204SlowCloseEngine struct {
	*stubEngine
	closeDelay    time.Duration
	closeStarted  atomic.Int32
	closeFinished atomic.Int32
	unregCount    atomic.Int32
	blockCh       chan struct{}

	mu         sync.Mutex
	closedSids []string
	unregSids  []string
}

func newW204SlowCloseEngine(delay time.Duration) *w204SlowCloseEngine {
	base := &stubEngine{}
	base.alive.Store(true)
	return &w204SlowCloseEngine{
		stubEngine: base,
		closeDelay: delay,
	}
}

func (e *w204SlowCloseEngine) CloseSession(sid string) error {
	e.closeStarted.Add(1)
	if e.blockCh != nil {
		<-e.blockCh
	}
	if e.closeDelay > 0 {
		time.Sleep(e.closeDelay)
	}
	e.mu.Lock()
	e.closedSids = append(e.closedSids, sid)
	e.mu.Unlock()
	e.closeFinished.Add(1)
	return e.stubEngine.CloseSession(sid)
}

func (e *w204SlowCloseEngine) UnregisterSession(sid string) {
	e.unregCount.Add(1)
	e.mu.Lock()
	e.unregSids = append(e.unregSids, sid)
	e.mu.Unlock()
	e.stubEngine.UnregisterSession(sid)
}

func (e *w204SlowCloseEngine) hasClosed(sid string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, s := range e.closedSids {
		if s == sid {
			return true
		}
	}
	return false
}

func (e *w204SlowCloseEngine) hasUnregistered(sid string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, s := range e.unregSids {
		if s == sid {
			return true
		}
	}
	return false
}

func TestW204_AsyncVictimEvictionFastAdmitAndCleanCloseDrain(t *testing.T) {
	t.Run("reserveWorkerSlot_returns_under_20ms_while_CloseSession_sleeps_200ms", func(t *testing.T) {
		t.Cleanup(initConfig)
		t.Setenv("AGY_MAX_LIVE_WORKERS", "1")
		initConfig()

		// Ensure no cross-process global admit interferes with this local pool test.
		origAM := GlobalAccountManager
		GlobalAccountManager = nil
		t.Cleanup(func() { GlobalAccountManager = origAM })

		eng := newW204SlowCloseEngine(200 * time.Millisecond)
		st := &StateStore{}

		runtime.GC()
		baseGoroutines := runtime.NumGoroutine()

		gs := NewGatewayServerWithDeps(eng, st)

		victim := NewAcpProjectSession("sid:w204-victim:u:1", t.TempDir(), "")
		victim.SessionID = "00000000-0000-4000-8000-000000020401"
		victim.MessageCount = 2
		victim.LastUsedAt = time.Now().Add(-60 * time.Second)
		gs.bindSessionDeps(victim)

		incoming := NewAcpProjectSession("sid:w204-incoming:u:1", t.TempDir(), "")
		gs.bindSessionDeps(incoming)

		gs.mu.Lock()
		gs.sessions[victim.ConvKey] = victim
		gs.sessions[incoming.ConvKey] = incoming
		gs.mu.Unlock()
		gs.syncSessionGauge(victim)

		start := time.Now()
		err := gs.reserveWorkerSlot(incoming)
		elapsed := time.Since(start)
		if err != nil {
			gs.Close()
			t.Fatalf("reserveWorkerSlot failed: %v", err)
		}
		if elapsed >= 20*time.Millisecond {
			gs.Close()
			t.Fatalf("expected async eviction admission <20ms while CloseSession sleeps 200ms, took %v", elapsed)
		}

		// Victim must already be transitioned to PhaseHibernated before CloseSession finishes.
		victim.mu.Lock()
		vSid := victim.SessionID
		vHib := victim.HibernatedSessionID
		victim.mu.Unlock()
		if vSid != "" || vHib != "00000000-0000-4000-8000-000000020401" {
			gs.Close()
			t.Fatalf("expected victim immediately hibernated: sid=%q hib=%q", vSid, vHib)
		}
		if finished := eng.closeFinished.Load(); finished != 0 {
			gs.Close()
			t.Fatalf("expected CloseSession (200ms) to still be running asynchronously, finished=%d", finished)
		}

		// Release incoming spawn mark, then Close() must cleanly drain the in-flight 200ms CloseSession.
		incoming.mu.Lock()
		incoming.endSpawnLocked(false)
		incoming.mu.Unlock()

		gs.Close()
		// Calling Close() a second time must be idempotent and safe.
		gs.Close()

		if !eng.hasClosed("00000000-0000-4000-8000-000000020401") || eng.closeFinished.Load() != 1 {
			t.Fatalf("expected gs.Close() to drain queued CloseSession cleanly, finished=%d", eng.closeFinished.Load())
		}

		// Verify all 4 eviction workers and reaper exited without leaking goroutines.
		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) {
			runtime.GC()
			if runtime.NumGoroutine() <= baseGoroutines+2 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if after := runtime.NumGoroutine(); after > baseGoroutines+4 {
			t.Fatalf("potential goroutine leak after gs.Close(): before=%d after=%d", baseGoroutines, after)
		}
	})

	t.Run("hibernate_lru_capacity_eviction_async_returns_under_20ms", func(t *testing.T) {
		eng := newW204SlowCloseEngine(200 * time.Millisecond)
		gs := NewGatewayServerWithDeps(eng, &StateStore{})

		victim := NewAcpProjectSession("sid:w204-hlru:u:1", t.TempDir(), "")
		victim.SessionID = "00000000-0000-4000-8000-000000020402"
		victim.MessageCount = 2
		victim.LastUsedAt = time.Now().Add(-90 * time.Second)
		gs.bindSessionDeps(victim)

		gs.mu.Lock()
		gs.sessions[victim.ConvKey] = victim
		gs.mu.Unlock()

		start := time.Now()
		resp := gs.HibernateLRU(HibernateLRURequest{
			Count:  1,
			Reason: "global_worker_cap",
		})
		elapsed := time.Since(start)
		if resp.Hibernated != 1 || resp.RemainingLiveWorkers != 0 {
			gs.Close()
			t.Fatalf("unexpected HibernateLRU response: %+v", resp)
		}
		if elapsed >= 20*time.Millisecond {
			gs.Close()
			t.Fatalf("expected async HibernateLRU(global_worker_cap) <20ms, took %v", elapsed)
		}
		gs.Close()
		if !eng.hasClosed("00000000-0000-4000-8000-000000020402") {
			t.Fatalf("expected gs.Close() to drain HibernateLRU async close")
		}
	})

	t.Run("backpressure_queue_full_falls_back_to_synchronous_close", func(t *testing.T) {
		eng := newW204SlowCloseEngine(0)
		gs := &GatewayServer{
			Engine:       eng,
			Store:        &StateStore{},
			sessions:     make(map[string]*AcpProjectSession),
			tenants:      make(map[string]*AcpProjectSession),
			cleaningSids: make(map[string]bool),
			evictCloseCh: make(chan evictCloseTask, 2),
		}
		gs.startEvictCloseWorkers()

		workerStarted := make(chan struct{}, evictCloseWorkerCount)
		releaseWorkers := make(chan struct{})
		var queuedRan atomic.Int32

		// Occupy all 4 workers one by one so evictCloseCh cannot drain while we fill the buffer.
		for i := 0; i < evictCloseWorkerCount; i++ {
			gs.enqueueEvictClose(eng, fmt.Sprintf("sid-busy-%d", i), func() {
				workerStarted <- struct{}{}
				<-releaseWorkers
				queuedRan.Add(1)
			})
			<-workerStarted
		}

		// Fill the 2-slot buffer completely.
		for i := 0; i < 2; i++ {
			gs.enqueueEvictClose(eng, fmt.Sprintf("sid-buf-%d", i), func() {
				queuedRan.Add(1)
			})
		}

		// Next enqueue sees a full queue and MUST fall back to synchronous execution immediately.
		var syncFallbackRan atomic.Bool
		gs.enqueueEvictClose(eng, "sid-overflow", func() {
			syncFallbackRan.Store(true)
		})
		if !syncFallbackRan.Load() {
			close(releaseWorkers)
			gs.Close()
			t.Fatal("expected full eviction queue to fall back to synchronous execution")
		}

		close(releaseWorkers)
		gs.Close()
		if got := queuedRan.Load(); got != evictCloseWorkerCount+2 {
			t.Fatalf("expected all %d queued tasks to drain cleanly on Close(), got %d", evictCloseWorkerCount+2, got)
		}
	})

	t.Run("bounded_timeout_unblocks_wedged_close_and_unregisters_session", func(t *testing.T) {
		eng := newW204SlowCloseEngine(0)
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		gs.evictCloseTimeoutOverride = 40 * time.Millisecond

		unblock := make(chan struct{})
		defer close(unblock)

		gs.enqueueEvictClose(eng, "sid-wedged", func() {
			<-unblock
		})

		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) {
			if eng.hasUnregistered("sid-wedged") {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if !eng.hasUnregistered("sid-wedged") {
			gs.Close()
			t.Fatal("expected bounded eviction timeout to unregister wedged session")
		}
		gs.Close()
	})
}

func TestW206_LongToolParkedRelayResilienceAndOrphanCapStreakAccuracy(t *testing.T) {
	t.Cleanup(initConfig)
	t.Setenv("AGY_ACP_BIN", filepath.Join(t.TempDir(), "nonexistent-agy-bin"))
	t.Setenv("AGY_MAX_TOOL_RELAYS", "")
	t.Setenv("AGY_PARKED_TTL_SEC", "")
	initConfig()

	origAM := GlobalAccountManager
	GlobalAccountManager = nil
	t.Cleanup(func() { GlobalAccountManager = origAM })

	setCgroupMem := func(st CgroupMemoryStatus) {
		cgroupMemReaderMu.Lock()
		cgroupMemReaderOverride = func() CgroupMemoryStatus { return st }
		cgroupMemReaderMu.Unlock()
	}
	t.Cleanup(func() {
		cgroupMemReaderMu.Lock()
		cgroupMemReaderOverride = nil
		cgroupMemReaderMu.Unlock()
	})

	lowMem := CgroupMemoryStatus{Version: 2, LimitBytes: 6144 << 20, WorkingSetBytes: 2500 << 20, UsagePct: 40.7, HasLiveUsage: true}
	highMem := CgroupMemoryStatus{Version: 2, LimitBytes: 6144 << 20, WorkingSetBytes: 4000 << 20, UsagePct: 65.1, HasLiveUsage: true}
	greenSnap := MonitorBudgetSnapshot{Zone: monitorZoneGreen, Tripped: false}
	yellowSnap := MonitorBudgetSnapshot{Zone: monitorZoneYellow, Tripped: false}
	redSnap := MonitorBudgetSnapshot{Zone: monitorZoneRed, Tripped: false}

	t.Run("policy_matrix_low_ram_green_vs_high_ram_or_yellow_red", func(t *testing.T) {
		relays, ttl := effectiveParkedPolicyForSession(true, lowMem, greenSnap)
		if relays != 4 || ttl != 480*time.Second {
			t.Fatalf("long-exec + lowMem + Green: got (%d, %v), want (4, 480s)", relays, ttl)
		}
		relays, ttl = effectiveParkedPolicyForSession(false, lowMem, greenSnap)
		if relays != 2 || ttl != 300*time.Second {
			t.Fatalf("short tool + lowMem + Green: got (%d, %v), want (2, 300s)", relays, ttl)
		}
		relays, ttl = effectiveParkedPolicyForSession(true, highMem, greenSnap)
		if relays != 2 || ttl != 300*time.Second {
			t.Fatalf("long-exec + highMem (>=60%%): got (%d, %v), want (2, 300s)", relays, ttl)
		}
		relays, ttl = effectiveParkedPolicyForSession(true, lowMem, yellowSnap)
		if relays != 2 || ttl != 300*time.Second {
			t.Fatalf("long-exec + Yellow zone: got (%d, %v), want (2, 300s)", relays, ttl)
		}
		relays, ttl = effectiveParkedPolicyForSession(true, lowMem, redSnap)
		if relays != 2 || ttl != 300*time.Second {
			t.Fatalf("long-exec + Red zone: got (%d, %v), want (2, 300s)", relays, ttl)
		}
	})

	t.Run("reapIdleWorkers_allows_480s_and_4_relays_for_Agent_Task_Bash_under_low_ram_green", func(t *testing.T) {
		resetMonitorTripsForTest()
		t.Cleanup(resetMonitorTripsForTest)
		setCgroupMem(lowMem)
		now := time.Now()
		accID := currentProcessAccountID()
		// Ensure process monitor budget is firmly in Green zone.
		SyncMonitorBudgetCalls(accID, 50, now.Add(4*time.Hour).Format(time.RFC3339), now)

		eng := newW204SlowCloseEngine(0)
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		defer gs.Close()

		makeParked := func(key, sid, toolName string, idleAgo time.Duration, hops int) *AcpProjectSession {
			s := NewAcpProjectSession(key, t.TempDir(), "")
			s.SessionID = sid
			s.MessageCount = 2
			s.LastUsedAt = now.Add(-idleAgo)
			s.orphanRelayHops = hops
			s.lastOrphanRelayAt = now.Add(-120 * time.Second)
			s.ParkedCalls["acp_"+key] = &ParkedMcpCall{
				Call:       ToolCallItem{ID: "acp_" + key, Name: toolName},
				SessionID:  sid,
				ResultChan: make(chan map[string]any, 1),
			}
			gs.bindSessionDeps(s)
			gs.mu.Lock()
			gs.sessions[s.ConvKey] = s
			gs.mu.Unlock()
			return s
		}

		// Within 480s & <4 relays: Agent, Task, Bash MUST stay live with orphanCapStreak == 0.
		sAgent := makeParked("sid:w206-agent:u:1", "00000000-0000-4000-8000-000000020601", "Agent", 360*time.Second, 3)
		sTask := makeParked("sid:w206-task:u:1", "00000000-0000-4000-8000-000000020602", "Task", 420*time.Second, 3)
		sBash := makeParked("sid:w206-bash:u:1", "00000000-0000-4000-8000-000000020603", "Bash", 400*time.Second, 2)

		// Short tool (Read) past default 300s MUST be reaped with orphanCapStreak == 1.
		sRead := makeParked("sid:w206-read:u:1", "00000000-0000-4000-8000-000000020604", "Read", 360*time.Second, 1)

		// Genuinely abandoned Bash past 480s MUST be reaped with orphanCapStreak == 1.
		sBashExpired := makeParked("sid:w206-bash-exp:u:1", "00000000-0000-4000-8000-000000020605", "Bash", 495*time.Second, 1)

		// Genuinely abandoned Agent at 4 relays (>=4) with silent relay window >=90s MUST be reaped with orphanCapStreak == 1.
		sAgentCap4 := makeParked("sid:w206-agent-cap4:u:1", "00000000-0000-4000-8000-000000020606", "Agent", 200*time.Second, 4)

		gs.reapIdleWorkers()

		for _, tc := range []struct {
			name string
			s    *AcpProjectSession
			sid  string
		}{
			{"Agent", sAgent, "00000000-0000-4000-8000-000000020601"},
			{"Task", sTask, "00000000-0000-4000-8000-000000020602"},
			{"Bash", sBash, "00000000-0000-4000-8000-000000020603"},
		} {
			tc.s.mu.Lock()
			gotSid, gotStreak := tc.s.SessionID, tc.s.orphanCapStreak
			tc.s.mu.Unlock()
			if gotSid != tc.sid || gotStreak != 0 {
				t.Fatalf("%s within 480s/4-relay allowance was reaped or penalized: sid=%q streak=%d", tc.name, gotSid, gotStreak)
			}
		}

		for _, tc := range []struct {
			name string
			s    *AcpProjectSession
		}{
			{"Read_360s", sRead},
			{"Bash_495s", sBashExpired},
			{"Agent_4relays", sAgentCap4},
		} {
			tc.s.mu.Lock()
			gotSid, gotStreak := tc.s.SessionID, tc.s.orphanCapStreak
			tc.s.mu.Unlock()
			if gotSid != "" || gotStreak != 1 {
				t.Fatalf("%s expected reaped with orphanCapStreak=1, got sid=%q streak=%d", tc.name, gotSid, gotStreak)
			}
		}

		// Under Yellow monitor budget zone (even with low RAM <60%), sTask at 420s (>300s default) MUST be reaped.
		SyncMonitorBudgetCalls(accID, 3500, now.Add(4*time.Hour).Format(time.RFC3339), now)
		gs.reapIdleWorkers()
		sTask.mu.Lock()
		taskSidYellow := sTask.SessionID
		sTask.mu.Unlock()
		if taskSidYellow != "" {
			t.Fatalf("expected Task at 420s to be reaped when monitor budget zone is Yellow, still live sid=%q", taskSidYellow)
		}

		// Reset back to Green zone and raise RAM >=60%: sBash at 400s (>300s default) MUST now be reaped.
		resetMonitorTripsForTest()
		SyncMonitorBudgetCalls(accID, 50, now.Add(4*time.Hour).Format(time.RFC3339), now)
		setCgroupMem(highMem)
		gs.reapIdleWorkers()
		sBash.mu.Lock()
		bashSidHighMem := sBash.SessionID
		sBash.mu.Unlock()
		if bashSidHighMem != "" {
			t.Fatalf("expected Bash at 400s to be reaped when cgroup RAM >= 60%%, still live sid=%q", bashSidHighMem)
		}
	})

	t.Run("early_lru_parked_preemption_spares_orphanCapStreak_and_matching_tool_result_resets_it", func(t *testing.T) {
		t.Setenv("AGY_MAX_LIVE_WORKERS", "1")
		initConfig()
		setCgroupMem(highMem) // default 300s TTL so 200s >= 150s (ParkedTtl/2) and < 300s.

		eng := newW204SlowCloseEngine(0)
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		defer gs.Close()

		now := time.Now()
		sSlow := NewAcpProjectSession("sid:w206-slow-lru:u:1", t.TempDir(), "")
		sSlow.SessionID = "00000000-0000-4000-8000-000000020610"
		sSlow.MessageCount = 2
		sSlow.LastUsedAt = now.Add(-200 * time.Second)
		sSlow.orphanRelayHops = 0
		sSlow.ParkedCalls["acp_slow_001"] = &ParkedMcpCall{
			Call:       ToolCallItem{ID: "acp_slow_001", Name: "Bash"},
			SessionID:  sSlow.SessionID,
			ResultChan: make(chan map[string]any, 1),
		}
		gs.bindSessionDeps(sSlow)

		incoming := NewAcpProjectSession("sid:w206-in:u:1", t.TempDir(), "")
		gs.bindSessionDeps(incoming)

		gs.mu.Lock()
		gs.sessions[sSlow.ConvKey] = sSlow
		gs.sessions[incoming.ConvKey] = incoming
		gs.mu.Unlock()

		// Pass-2 early preemption at ParkedTtl/2 preserves HibernatedParkedCallIDs WITHOUT incrementing orphanCapStreak.
		gs.enforceWorkerCap(incoming)
		sSlow.mu.Lock()
		sid := sSlow.SessionID
		hib := sSlow.HibernatedSessionID
		streak := sSlow.orphanCapStreak
		hasCall := sSlow.HibernatedParkedCallIDs["acp_slow_001"]
		sSlow.mu.Unlock()
		if sid != "" || hib != "00000000-0000-4000-8000-000000020610" || !hasCall || streak != 0 {
			t.Fatalf("early Pass-2 preemption must preserve resume state with orphanCapStreak=0, got sid=%q hib=%q hasCall=%v streak=%d",
				sid, hib, hasCall, streak)
		}

		// Even if a hibernated session had orphanCapStreak=1 from an earlier timeout, receiving a matching tool_result resets it to 0.
		sSlow.mu.Lock()
		sSlow.orphanCapStreak = 1
		sSlow.mu.Unlock()
		msgs := []map[string]any{
			{
				"role": "user",
				"content": []any{
					map[string]any{"type": "tool_result", "tool_use_id": "acp_slow_001", "content": "done"},
				},
			},
		}
		matched := gs.findSessionWithParkedToolResult(sSlow.ConvKey, msgs)
		if matched != sSlow {
			t.Fatalf("expected findSessionWithParkedToolResult to match sSlow, got %v", matched)
		}
		sSlow.mu.Lock()
		streakAfterResult := sSlow.orphanCapStreak
		sSlow.mu.Unlock()
		sSlow.releaseTurnClaim()
		if streakAfterResult != 0 {
			t.Fatalf("expected matching tool_result to reset orphanCapStreak=0, got %d", streakAfterResult)
		}
	})
}

func TestW207_ReaperClosesIdleRoDBAndPrunesCommittedKeysOnEviction(t *testing.T) {
	t.Run("reapIdleWorkers_closes_idle_roDB_after_15s_and_spares_fresh_or_busy", func(t *testing.T) {
		tmp := t.TempDir()
		t.Cleanup(initConfig)
		// Point AGY_ACP_BIN to a nonexistent path so stubEngine.BinaryInfo() does not trigger prepareBinarySwitch.
		t.Setenv("AGY_ACP_BIN", filepath.Join(tmp, "nonexistent-agy-bin"))
		initConfig()

		openTestSQLite := func(name string) *sql.DB {
			p := filepath.Join(tmp, name)
			db, err := sql.Open("sqlite", p)
			if err != nil {
				t.Fatalf("sql.Open(%s): %v", p, err)
			}
			if _, err := db.Exec(`CREATE TABLE t(x INTEGER); INSERT INTO t VALUES (1);`); err != nil {
				_ = db.Close()
				t.Fatalf("init sqlite %s: %v", p, err)
			}
			return db
		}

		eng := newW204SlowCloseEngine(0)
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		defer gs.Close()

		now := time.Now()
		mkSessWithRoDB := func(key, sid string, idleAgo time.Duration, busy bool) *AcpProjectSession {
			s := NewAcpProjectSession(key, tmp, "")
			s.SessionID = sid
			s.LastUsedAt = now.Add(-idleAgo)
			s.IsBusy = busy
			db := openTestSQLite(sid + ".sqlite")
			s.roDBMu.Lock()
			s.roDB = db
			s.roDBSid = sid
			s.roDBPath = filepath.Join(tmp, sid+".sqlite")
			s.roDBMu.Unlock()
			gs.bindSessionDeps(s)
			gs.mu.Lock()
			gs.sessions[s.ConvKey] = s
			gs.mu.Unlock()
			return s
		}

		sIdle20s := mkSessWithRoDB("sid:w207-idle20:u:1", "00000000-0000-4000-8000-000000020701", 20*time.Second, false)
		sFresh5s := mkSessWithRoDB("sid:w207-fresh5:u:1", "00000000-0000-4000-8000-000000020702", 5*time.Second, false)
		sBusy30s := mkSessWithRoDB("sid:w207-busy30:u:1", "00000000-0000-4000-8000-000000020703", 30*time.Second, true)
		defer func() {
			sIdle20s.closeReadOnlyDB()
			sFresh5s.closeReadOnlyDB()
			sBusy30s.closeReadOnlyDB()
		}()

		gs.reapIdleWorkers()

		hasRoDB := func(s *AcpProjectSession) bool {
			s.roDBMu.RLock()
			defer s.roDBMu.RUnlock()
			return s.roDB != nil
		}
		if hasRoDB(sIdle20s) {
			t.Fatal("expected reapIdleWorkers to close roDB on session idle >= 15s")
		}
		if !hasRoDB(sFresh5s) {
			t.Fatal("reapIdleWorkers closed roDB prematurely on session idle < 15s")
		}
		if !hasRoDB(sBusy30s) {
			t.Fatal("reapIdleWorkers must NOT close roDB on busy session")
		}
	})

	t.Run("reapIdleWorkers_eviction_calls_PruneCommittedSessionKey_on_StateStore", func(t *testing.T) {
		tmp := t.TempDir()
		st := &StateStore{}
		st.Init(filepath.Join(tmp, "w207-prune.db"))
		if !st.IsReady() {
			t.Fatalf("StateStore.Init failed")
		}
		defer st.Close()

		eng := newW204SlowCloseEngine(0)
		gs := NewGatewayServerWithDeps(eng, st)
		defer gs.Close()

		sOld := NewAcpProjectSessionWithStore("sid:w207-evict:u:1", tmp, "You are a helpful test assistant.", "client-w207", st)
		sOld.SessionID = ""
		sOld.HibernatedSessionID = "00000000-0000-4000-8000-000000020799"
		sOld.MessageCount = 4
		sOld.persistedInDB = true
		sOld.LastUsedAt = time.Now().Add(-30 * time.Minute)
		gs.bindSessionDeps(sOld)

		// Persist session snapshot and flush so StateStore populates committedBlobGen / committedSnapSeq / committedBaseSysHash / sessionCodecKeys.
		st.SetSessionCodecKey(sOld.ConvKey, sOld.CodecKey)
		sOld.persistSession()
		st.Flush()

		st.committedMu.RLock()
		_, hasGenBefore := st.committedBlobGen[sOld.ConvKey]
		_, hasSeqBefore := st.committedSnapSeq[sOld.ConvKey]
		_, hasSysBefore := st.committedBaseSysHash[sOld.ConvKey]
		_, hasCkBefore := st.sessionCodecKeys[sOld.ConvKey]
		st.committedMu.RUnlock()
		if !hasGenBefore || !hasSeqBefore || !hasSysBefore || !hasCkBefore {
			t.Fatalf("precondition failed: expected StateStore committed maps populated before eviction (gen=%v seq=%v sys=%v ck=%v)",
				hasGenBefore, hasSeqBefore, hasSysBefore, hasCkBefore)
		}

		gs.mu.Lock()
		gs.sessions[sOld.ConvKey] = sOld
		gs.tenants[sOld.TenantKey] = sOld
		gs.mu.Unlock()

		gs.reapIdleWorkers()

		gs.mu.RLock()
		_, stillInPool := gs.sessions[sOld.ConvKey]
		gs.mu.RUnlock()
		if stillInPool {
			t.Fatal("expected reapIdleWorkers to evict persisted hibernated session idle 30m from gs.sessions")
		}

		st.committedMu.RLock()
		_, hasGenAfter := st.committedBlobGen[sOld.ConvKey]
		_, hasSeqAfter := st.committedSnapSeq[sOld.ConvKey]
		_, hasSysAfter := st.committedBaseSysHash[sOld.ConvKey]
		_, hasCkAfter := st.sessionCodecKeys[sOld.ConvKey]
		st.committedMu.RUnlock()
		if hasGenAfter || hasSeqAfter || hasSysAfter || hasCkAfter {
			t.Fatalf("expected PruneCommittedSessionKey to clear StateStore maps on eviction, got gen=%v seq=%v sys=%v ck=%v",
				hasGenAfter, hasSeqAfter, hasSysAfter, hasCkAfter)
		}
	})
}

func TestW2A01_AsyncVictimCloseVsRapidResumeRace(t *testing.T) {
	t.Run("slow_close_300ms_turn_n_plus_1_waits_and_never_races_close", func(t *testing.T) {
		eng := newW2BlockingCloseEngine()
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		defer gs.Close()

		sid := "00000000-0000-4000-8000-0000000a0101"
		s := NewAcpProjectSession("sid:w2a01-slow:u:1", t.TempDir(), "sys")
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.MessageCount = 3
		s.ModelID = "gemini-4-hydrogen"
		s.LastUsedAt = time.Now().Add(-30 * time.Second)
		gs.bindSessionDeps(s)
		gs.mu.Lock()
		gs.sessions[s.ConvKey] = s
		gs.mu.Unlock()

		if !s.HibernateWorkerAsync("lru_cap_1", false, gs.enqueueEvictCloseForSession(s)) {
			t.Fatal("expected HibernateWorkerAsync to succeed")
		}

		// Wait until async CloseSession has started, then release it after 300ms.
		select {
		case <-eng.closeStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async CloseSession to start")
		}
		go func() {
			time.Sleep(300 * time.Millisecond)
			close(eng.closeGate)
		}()

		// Immediately attempt Turn N+1 wake via ensureBooted while CloseSession(sid) is still running.
		wakeStart := time.Now()
		if err := s.ensureBooted(nil, "medium"); err != nil {
			t.Fatalf("expected Turn N+1 wake to wait cleanly for CloseSession and succeed, got %v", err)
		}
		wakeElapsed := time.Since(wakeStart)
		if wakeElapsed < 200*time.Millisecond {
			t.Fatalf("expected Turn N+1 wake to wait for slow CloseSession (~300ms), returned too early in %v", wakeElapsed)
		}

		// Verify strict ordering: close_end:<sid> MUST precede resume:<sid>.
		eng.orderMu.Lock()
		events := append([]string(nil), eng.orderEvents...)
		eng.orderMu.Unlock()
		closeEndIdx, resumeIdx := -1, -1
		for i, ev := range events {
			if ev == "close_end:"+sid && closeEndIdx < 0 {
				closeEndIdx = i
			}
			if ev == "resume:"+sid && resumeIdx < 0 {
				resumeIdx = i
			}
		}
		if closeEndIdx < 0 || resumeIdx < 0 || closeEndIdx >= resumeIdx {
			t.Fatalf("expected close_end strictly before resume, got events=%v", events)
		}
		if eng.cancelCalls.Load() != 0 {
			t.Fatalf("expected 0 CancelSession calls on resumed live session, got %d", eng.cancelCalls.Load())
		}
	})

	t.Run("close_wait_exceeded_returns_529_never_races_resume", func(t *testing.T) {
		eng := newW2BlockingCloseEngine()
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		defer func() {
			close(eng.closeGate)
			gs.Close()
		}()

		sid := "00000000-0000-4000-8000-0000000a0102"
		s := NewAcpProjectSession("sid:w2a01-529:u:1", t.TempDir(), "sys")
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.MessageCount = 3
		s.ModelID = "gemini-4-hydrogen"
		s.closeWaitTimeoutOverride = 60 * time.Millisecond
		gs.bindSessionDeps(s)
		gs.mu.Lock()
		gs.sessions[s.ConvKey] = s
		gs.mu.Unlock()

		if !s.HibernateWorkerAsync("lru_cap_1", false, gs.enqueueEvictCloseForSession(s)) {
			t.Fatal("expected HibernateWorkerAsync to succeed")
		}
		select {
		case <-eng.closeStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async CloseSession to start")
		}

		err := s.ensureBooted(nil, "medium")
		var softErr *SoftError
		if !errors.As(err, &softErr) || softErr.StatusCode != 529 {
			t.Fatalf("expected HTTP 529 SoftError while async close is still running, got %v", err)
		}
		if eng.resumeCalls.Load() != 0 {
			t.Fatalf("ensureBooted MUST NOT race session/resume while async CloseSession is unfinished, resumeCalls=%d", eng.resumeCalls.Load())
		}
	})

	t.Run("evict_close_timeout_clears_asyncClosingDone_and_never_unregisters_resumed_live_session", func(t *testing.T) {
		eng := newW2BlockingCloseEngine()
		eng.closeErr = errors.New("late close error after timeout")
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		gs.evictCloseTimeoutOverride = 80 * time.Millisecond
		defer gs.Close()

		sid := "00000000-0000-4000-8000-0000000a0103"
		s := NewAcpProjectSession("sid:w2a01-timeout:u:1", t.TempDir(), "sys")
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.MessageCount = 3
		s.ModelID = "gemini-4-hydrogen"
		gs.bindSessionDeps(s)
		gs.mu.Lock()
		gs.sessions[s.ConvKey] = s
		gs.mu.Unlock()

		if !s.HibernateWorkerAsync("lru_cap_1", false, gs.enqueueEvictCloseForSession(s)) {
			t.Fatal("expected HibernateWorkerAsync to succeed")
		}
		select {
		case <-eng.closeStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async CloseSession to start")
		}

		// Turn N+1 calls ensureBooted: it must unblock once evictCloseTimeout (80ms) clears & closes asyncClosingDone.
		doneWake := make(chan error, 1)
		go func() {
			doneWake <- s.ensureBooted(nil, "medium")
		}()
		select {
		case err := <-doneWake:
			if err != nil {
				t.Fatalf("expected Turn N+1 wake to succeed after evict close timeout cleared asyncClosingDone, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Turn N+1 hung waiting on asyncClosingDone after evict close timeout")
		}

		s.mu.Lock()
		liveSid := s.SessionID
		asyncLeft := s.asyncClosingDone
		s.mu.Unlock()
		if liveSid != sid || asyncLeft != nil {
			t.Fatalf("expected resumed live session %q with nil asyncClosingDone, got sid=%q async=%v", sid, liveSid, asyncLeft)
		}

		// Record listener state before releasing the wedged CloseSession so we verify late error does NOT unregister the live session.
		eng.mockAcpEngine.mu.Lock()
		_, regBefore := eng.mockAcpEngine.listeners[sid]
		eng.mockAcpEngine.mu.Unlock()
		if !regBefore {
			t.Fatal("expected resumed live session to be registered on engine")
		}

		close(eng.closeGate)
		time.Sleep(60 * time.Millisecond)

		eng.mockAcpEngine.mu.Lock()
		_, regAfter := eng.mockAcpEngine.listeners[sid]
		eng.mockAcpEngine.mu.Unlock()
		if !regAfter {
			t.Fatal("late CloseSession error MUST NOT unregister a re-registered live session")
		}
	})

	t.Run("findSessionWithParkedToolResult_waits_on_asyncClosingDone", func(t *testing.T) {
		eng := newW2BlockingCloseEngine()
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		defer gs.Close()

		sid := "00000000-0000-4000-8000-0000000a0104"
		callID := "acp_0123456789abcdef0123456789abcdef"
		s := NewAcpProjectSession("sid:w2a01-parked:u:1", t.TempDir(), "sys")
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.MessageCount = 2
		s.ModelID = "gemini-4-hydrogen"
		s.ParkedCalls[callID] = &ParkedMcpCall{
			Call:       ToolCallItem{ID: callID, Name: "Read"},
			SessionID:  sid,
			ResultChan: make(chan map[string]any, 1),
		}
		s.PromptInFlight = true
		s.syncPhaseLocked()
		gs.bindSessionDeps(s)
		gs.mu.Lock()
		gs.sessions[s.ConvKey] = s
		gs.mu.Unlock()

		if !s.HibernateIfSessionAsync(sid, "hibernate_lru_parked_preempt", gs.enqueueEvictCloseForSession(s)) {
			t.Fatal("expected HibernateIfSessionAsync to succeed")
		}
		select {
		case <-eng.closeStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async CloseSession to start")
		}

		msgs := []map[string]any{
			{
				"role": "user",
				"content": []any{
					map[string]any{"type": "tool_result", "tool_use_id": callID, "content": "ok"},
				},
			},
		}
		foundCh := make(chan *AcpProjectSession, 1)
		go func() {
			foundCh <- gs.findSessionWithParkedToolResult(s.ConvKey, msgs)
		}()

		select {
		case got := <-foundCh:
			t.Fatalf("findSessionWithParkedToolResult returned %v before asyncClosingDone finished", got)
		case <-time.After(80 * time.Millisecond):
		}

		close(eng.closeGate)
		select {
		case got := <-foundCh:
			if got != s {
				t.Fatalf("expected parked session %p after async close finished, got %p", s, got)
			}
			got.releaseTurnClaim()
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for findSessionWithParkedToolResult after async close finished")
		}
	})
}

func TestW2A02_BorrowReadOnlySessionDBConcurrentCloseAndNoIdleReopen(t *testing.T) {
	t.Run("concurrent_borrow_sync_and_close_idle_rodb_zero_race_zero_closed_db_err", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("AGY_CONV_DIR", tmp)
		initConfig()
		t.Cleanup(initConfig)

		sid := "00000000-0000-4000-8000-0000000a0201"
		seedW2SessionSQLiteDB(t, tmp, sid, []int{1, 2}, []int{0})

		st := &StateStore{}
		st.Init(filepath.Join(tmp, "w2a02.db"))
		defer st.Close()

		eng := newW204SlowCloseEngine(0)
		gs := NewGatewayServerWithDeps(eng, st)
		defer gs.Close()

		s := NewAcpProjectSession("sid:w2a02-race:u:1", tmp, "sys")
		s.SessionID = sid
		gs.bindSessionDeps(s)
		gs.mu.Lock()
		gs.sessions[s.ConvKey] = s
		gs.mu.Unlock()

		if db := s.getReadOnlySessionDB(sid); db == nil {
			t.Fatal("expected initial roDB open")
		}

		var closedErrs atomic.Int64
		var borrowHits atomic.Int64
		stop := make(chan struct{})
		var wg sync.WaitGroup

		// Readers borrowing via BorrowReadOnlySessionDB and querying SQLite.
		for r := 0; r < 4; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					db, release := gs.BorrowReadOnlySessionDB(sid)
					if db != nil {
						borrowHits.Add(1)
						var cnt int
						if err := db.QueryRow(`SELECT COUNT(*) FROM steps`).Scan(&cnt); err != nil {
							if strings.Contains(err.Error(), "database is closed") {
								closedErrs.Add(1)
							}
						}
					}
					release()
				}
			}()
		}

		// Concurrent SyncUsageStepsFromDirWithRODBBorrow scanner.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				st.SyncUsageStepsFromDirWithRODBBorrow(tmp, map[string]bool{sid: true}, gs.BorrowReadOnlySessionDB)
			}
		}()

		// Writers rapidly toggling CloseIdleReadOnlyDB / closeReadOnlyDB and reopening via getReadOnlySessionDB.
		for w := 0; w < 2; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					s.CloseIdleReadOnlyDB()
					_ = s.getReadOnlySessionDB(sid)
					s.closeReadOnlyDB()
					_ = s.getReadOnlySessionDB(sid)
				}
			}()
		}

		time.Sleep(250 * time.Millisecond)
		close(stop)
		wg.Wait()

		if got := closedErrs.Load(); got != 0 {
			t.Fatalf("expected 0 'database is closed' errors under BorrowReadOnlySessionDB, got %d", got)
		}
		if borrowHits.Load() == 0 {
			t.Fatal("expected BorrowReadOnlySessionDB to observe open roDB handles during stress")
		}
	})

	t.Run("idle_session_with_nil_rodb_never_reopens_during_borrow_or_sync", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("AGY_CONV_DIR", tmp)
		initConfig()
		t.Cleanup(initConfig)

		sid := "00000000-0000-4000-8000-0000000a0202"
		seedW2SessionSQLiteDB(t, tmp, sid, []int{1}, []int{0})

		st := &StateStore{}
		st.Init(filepath.Join(tmp, "w2a02_idle.db"))
		defer st.Close()

		eng := newW204SlowCloseEngine(0)
		gs := NewGatewayServerWithDeps(eng, st)
		defer gs.Close()

		s := NewAcpProjectSession("sid:w2a02-idle:u:1", tmp, "sys")
		s.SessionID = sid
		gs.bindSessionDeps(s)
		gs.mu.Lock()
		gs.sessions[s.ConvKey] = s
		gs.mu.Unlock()

		// Open then close via CloseIdleReadOnlyDB so s.roDB == nil.
		if db := s.getReadOnlySessionDB(sid); db == nil {
			t.Fatal("expected initial roDB open")
		}
		if !s.CloseIdleReadOnlyDB() {
			t.Fatal("expected CloseIdleReadOnlyDB to close idle handle")
		}

		db, release := gs.BorrowReadOnlySessionDB(sid)
		release()
		if db != nil {
			t.Fatal("BorrowReadOnlySessionDB must return nil when s.roDB is nil")
		}
		st.SyncUsageStepsFromDirWithRODBBorrow(tmp, map[string]bool{sid: true}, gs.BorrowReadOnlySessionDB)

		s.roDBMu.RLock()
		reopened := s.roDB != nil
		s.roDBMu.RUnlock()
		if reopened {
			t.Fatal("BorrowReadOnlySessionDB / SyncUsageStepsFromDirWithRODBBorrow MUST NOT re-open persistent s.roDB on idle session")
		}
	})
}

func TestW201B2_PrecomputedToolsCatalogConsumersAndPostDecodeReplacement(t *testing.T) {
	rawReq := []byte(`{
		"model": "gemini-4-hydrogen",
		"messages": [{"role": "user", "content": "hi"}],
		"tools": [
			{"name": "Read", "description": "Read a file", "input_schema": {"type": "object", "properties": {"path": {"type": "string"}}, "required": ["path"]}},
			{"name": "Grep", "description": "Search code", "input_schema": {"type": "object", "properties": {"pattern": {"type": "string"}}}}
		]
	}`)
	body, precomp, err := decodeHotAPIRequestBody(rawReq, "/v1/messages")
	if err != nil || precomp == nil {
		t.Fatalf("decodeHotAPIRequestBody failed: err=%v precomp=%v", err, precomp)
	}
	req := httptest.NewRequest("POST", "/v1/messages", nil)
	req = withPrecomputedToolsCatalog(req, *precomp)

	// Unmodified body["tools"] hits O(1) fastpath.
	if !precomputedToolsCatalogMatchesBody(*precomp, body["tools"]) {
		t.Fatal("expected precomputedToolsCatalogMatchesBody=true for unmodified decoded body")
	}
	if !requestHasClientToolsForMediaWithContext(req.Context(), body, nil) {
		t.Fatal("expected requestHasClientToolsForMediaWithContext=true for precomputed tools")
	}

	// Replacing body["tools"] post-decode with nil, empty, or different tool invalidates match.
	bodyNil := map[string]any{"tools": nil}
	if precomputedToolsCatalogMatchesBody(*precomp, bodyNil["tools"]) {
		t.Fatal("expected precomputedToolsCatalogMatchesBody=false when body[tools] cleared to nil")
	}
	if requestHasClientToolsForMediaWithContext(req.Context(), bodyNil, nil) {
		t.Fatal("expected requestHasClientToolsForMediaWithContext=false after tools cleared to nil")
	}

	bodyReplaced := map[string]any{
		"tools": []any{
			map[string]any{"name": "DifferentTool", "description": "Other", "input_schema": map[string]any{"type": "object"}},
		},
	}
	if precomputedToolsCatalogMatchesBody(*precomp, bodyReplaced["tools"]) {
		t.Fatal("expected precomputedToolsCatalogMatchesBody=false when body[tools] replaced")
	}

	// Web-only tools (web_search) must NOT count as client tools in O(1) rawToolsHasClientTool.
	webOnlyBody := map[string]any{
		"tools": []any{
			map[string]any{"name": "web_search", "type": "web_search_20250305"},
		},
	}
	if requestHasClientToolsForMedia(webOnlyBody, nil) {
		t.Fatal("expected web-only tool to return false from requestHasClientToolsForMedia")
	}

	// OpenAI function wrapper must count as client tool.
	openAIBody := map[string]any{
		"tools": []any{
			map[string]any{"type": "function", "function": map[string]any{"name": "get_weather", "parameters": map[string]any{"type": "object"}}},
		},
	}
	if !requestHasClientToolsForMedia(openAIBody, nil) {
		t.Fatal("expected OpenAI function tool to return true from requestHasClientToolsForMedia")
	}
}

func TestW2C01_ClaimTurnAndHandleMessagesBumpMonitorTripActivitySeq(t *testing.T) {
	before := currentMonitorTripActivitySeq("")
	s := NewAcpProjectSession("sid:w2c01-hook:u:1", t.TempDir(), "sys")
	s.mu.Lock()
	s.claimTurnLocked()
	s.releaseTurnClaimLocked()
	s.mu.Unlock()
	afterClaim := currentMonitorTripActivitySeq("")
	if afterClaim < before+2 {
		t.Fatalf("expected claimTurnLocked+releaseTurnClaimLocked to bump monitor activity seq by >=2, before=%d after=%d", before, afterClaim)
	}

	// HandleMessagesRequest fast-path (e.g. context canceled before spawn) still bumps global activity seq.
	eng := newW204SlowCloseEngine(0)
	gs := NewGatewayServerWithDeps(eng, &StateStore{})
	defer gs.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest("POST", "/v1/messages", nil).WithContext(ctx)
	beforeReq := currentMonitorTripActivitySeq("")
	_, _ = gs.HandleMessagesRequest(req, map[string]any{"model": "gemini-4-hydrogen"}, []map[string]any{{"role": "user", "content": "ping"}}, nil)
	afterReq := currentMonitorTripActivitySeq("")
	if afterReq < beforeReq+2 {
		t.Fatalf("expected HandleMessagesRequest to bump monitor activity seq on entry/exit, before=%d after=%d", beforeReq, afterReq)
	}
}
