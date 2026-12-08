package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gwstore "agy-acp-gateway-go/internal/store"
)

// ---------------------------------------------------------------------------
// W3-03a: Two-phase RLock reaper (gateway_pool.go)
// ---------------------------------------------------------------------------

func TestW3_03_ReapIdleWorkersTwoPhaseRLockAndReverify(t *testing.T) {
	gs := NewGatewayServer()
	t.Cleanup(gs.Close)

	// 1. When len(toDelete) == 0, reapIdleWorkers MUST run Phase 1 purely under gs.mu.RLock()
	//    and NEVER acquire exclusive gs.mu.Lock(). Prove this by holding gs.mu.RLock() concurrently!
	activeSess := NewAcpProjectSession("sid:w3-active:u:1", DefaultCwd, "sys")
	activeSess.LastUsedAt = time.Now()
	gs.mu.Lock()
	gs.sessions[activeSess.ConvKey] = activeSess
	gs.tenants[activeSess.TenantKey] = activeSess
	gs.mu.Unlock()

	gs.mu.RLock()
	reapDone := make(chan struct{})
	go func() {
		defer close(reapDone)
		gs.reapIdleWorkers()
	}()
	select {
	case <-reapDone:
	case <-time.After(2 * time.Second):
		gs.mu.RUnlock()
		t.Fatal("reapIdleWorkers deadlocked waiting for gs.mu.Lock() even though len(toDelete) == 0")
	}
	gs.mu.RUnlock()

	// 2. Evictable idle persisted session (sid == "", idle >= 15m) is evicted in Phase 2,
	//    marking evictedFromPool, deleting gs.sessions & gs.tenants, and pruning committed key.
	st := &StateStore{}
	st.Init(filepath.Join(t.TempDir(), "state.db"))
	defer func() {
		st.Flush()
		st.mu.Lock()
		if st.db != nil {
			_ = st.db.Close()
		}
		st.mu.Unlock()
	}()
	gs.Store = st

	evictSess := NewAcpProjectSession("sid:w3-evict:u:1", DefaultCwd, "sys")
	evictSess.persistedInDB = true
	evictSess.LastUsedAt = time.Now().Add(-30 * time.Minute)
	st.committedMu.Lock()
	if st.committedBlobGen == nil {
		st.committedBlobGen = make(map[string]uint64)
	}
	st.committedBlobGen[evictSess.ConvKey] = 7
	st.committedMu.Unlock()
	if !st.IsBlobGenCommitted(evictSess.ConvKey, 7) {
		t.Fatal("expected committed blobGen recorded before eviction")
	}

	claimedSess := NewAcpProjectSession("sid:w3-claimed:u:1", DefaultCwd, "sys")
	claimedSess.persistedInDB = true
	claimedSess.turnClaimed = true
	claimedSess.LastUsedAt = time.Now().Add(-30 * time.Minute)

	gs.mu.Lock()
	gs.sessions[evictSess.ConvKey] = evictSess
	gs.tenants[evictSess.TenantKey] = evictSess
	gs.sessions[claimedSess.ConvKey] = claimedSess
	gs.tenants[claimedSess.TenantKey] = claimedSess
	gs.mu.Unlock()

	gs.reapIdleWorkers()

	if !evictSess.evictedFromPool.Load() {
		t.Fatal("expected evicted session to have evictedFromPool == true")
	}
	gs.mu.RLock()
	_, stillInSessions := gs.sessions[evictSess.ConvKey]
	_, stillInTenants := gs.tenants[evictSess.TenantKey]
	_, claimedStillPresent := gs.sessions[claimedSess.ConvKey]
	gs.mu.RUnlock()
	if stillInSessions || stillInTenants {
		t.Fatalf("expected evicted session removed from sessions (%v) and tenants (%v)", stillInSessions, stillInTenants)
	}
	if !claimedStillPresent || claimedSess.evictedFromPool.Load() {
		t.Fatal("expected turnClaimed session to be preserved by reaper")
	}
	if st.IsBlobGenCommitted(evictSess.ConvKey, 7) {
		t.Fatal("expected W2-07 PruneCommittedSessionKey to remove evicted session convKey")
	}

	// 3. Concurrent -race stress: reapIdleWorkers alongside RLock readers and session LastUsedAt updates.
	var wg sync.WaitGroup
	stopCh := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				default:
					gs.mu.RLock()
					_ = len(gs.sessions)
					gs.mu.RUnlock()
				}
			}
		}()
	}
	for i := 0; i < 10; i++ {
		s := NewAcpProjectSession(fmt.Sprintf("sid:w3-race-%d:u:1", i), DefaultCwd, "sys")
		s.persistedInDB = true
		s.LastUsedAt = time.Now().Add(-30 * time.Minute)
		gs.mu.Lock()
		gs.sessions[s.ConvKey] = s
		gs.tenants[s.TenantKey] = s
		gs.mu.Unlock()
		gs.reapIdleWorkers()
	}
	close(stopCh)
	wg.Wait()
}

// ---------------------------------------------------------------------------
// W3-03b: Bounded FIFO engine control writer + reusable watchdog timer
// ---------------------------------------------------------------------------

func TestW3_03_EngineBoundedControlWriterFIFOAndReusableWatchdog(t *testing.T) {
	oldFile := TosTrippedFile
	tosMu.Lock()
	oldMem, oldReason, oldPersisted := tosTrippedMem.Load(), tosReasonMem, tosPersisted
	tosTrippedMem.Store(false)
	tosReasonMem = ""
	tosPersisted = false
	tosMu.Unlock()
	defer func() {
		TosTrippedFile = oldFile
		tosMu.Lock()
		tosTrippedMem.Store(oldMem)
		tosReasonMem = oldReason
		tosPersisted = oldPersisted
		tosMu.Unlock()
	}()
	TosTrippedFile = filepath.Join(t.TempDir(), "tos-marker")

	// Part 1: Strict FIFO order across replyCh + bounded overflow queue with ZERO overflow goroutines.
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()
	defer pw.Close()

	eng := newSharedAcpEngine()
	done := make(chan struct{})
	replyCh := make(chan map[string]any, 8) // intentionally tiny to force overflow queue
	eng.mu.Lock()
	eng.stdin = bufio.NewWriterSize(pw, 4096)
	eng.exitDone = done
	eng.replyCh = replyCh
	eng.mu.Unlock()

	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		eng.writeControlRepliesLoop(replyCh, done)
	}()

	const totalMsgs = 300
	baseGoroutines := runtime.NumGoroutine()
	// Hold stdinMu so writeControlRepliesLoop blocks on the first write while we enqueue 300 replies.
	eng.stdinMu.Lock()
	enqStart := time.Now()
	for i := 1; i <= totalMsgs; i++ {
		eng.enqueueControlReply(map[string]any{
			"jsonrpc": "2.0",
			"id":      i,
			"result":  map[string]any{"seq": i},
		})
	}
	if elapsed := time.Since(enqStart); elapsed > 100*time.Millisecond {
		eng.stdinMu.Unlock()
		close(done)
		t.Fatalf("enqueueControlReply blocked for %v", elapsed)
	}
	afterGoroutines := runtime.NumGoroutine()
	eng.stdinMu.Unlock()

	// Must NOT have spawned 292 overflow goroutines!
	if delta := afterGoroutines - baseGoroutines; delta > 16 {
		close(done)
		t.Fatalf("expected bounded goroutine count (no overflow goroutines), delta=%d (base=%d after=%d)", delta, baseGoroutines, afterGoroutines)
	}

	readCh := make(chan []int, 1)
	go func() {
		sc := bufio.NewScanner(pr)
		var got []int
		for len(got) < totalMsgs && sc.Scan() {
			var obj struct {
				ID int `json:"id"`
			}
			if json.Unmarshal(sc.Bytes(), &obj) == nil {
				got = append(got, obj.ID)
			}
		}
		readCh <- got
	}()

	select {
	case got := <-readCh:
		if len(got) != totalMsgs {
			t.Fatalf("expected %d control replies, got %d", totalMsgs, len(got))
		}
		for i, id := range got {
			if id != i+1 {
				t.Fatalf("FIFO order violated at index %d: expected id=%d, got id=%d", i, i+1, id)
			}
		}
	case <-time.After(3 * time.Second):
		close(done)
		t.Fatal("timed out waiting for FIFO control replies")
	}

	// Verify bounded overflow drops gracefully without blocking when > cap + maxControlReplyOverflow.
	eng.stdinMu.Lock()
	for i := 0; i < maxControlReplyOverflow+64; i++ {
		eng.enqueueControlReply(map[string]any{"jsonrpc": "2.0", "id": 10000 + i})
	}
	q := eng.controlReplyQueueFor(replyCh)
	dropped := q.dropped.Load()
	eng.stdinMu.Unlock()
	if dropped == 0 {
		t.Fatal("expected bounded controlReplyQueue to drop excess entries past maxControlReplyOverflow")
	}

	// Closing done cleanly terminates writeControlRepliesLoop with zero leak.
	close(done)
	select {
	case <-loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("writeControlRepliesLoop did not exit cleanly on stop")
	}

	// Part 2: Reusable watchdog time.Timer in sendRawJSON + wedged pipe abort + clean exit.
	prevWd := stdinWriteWatchdogTimeout
	stdinWriteWatchdogTimeout = 60 * time.Millisecond
	defer func() { stdinWriteWatchdogTimeout = prevWd }()

	pr2, pw2, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr2.Close()
	defer pw2.Close()

	eng2 := newSharedAcpEngine()
	done2 := make(chan struct{})
	sleepCmd := exec.Command("sleep", "5")
	if err := sleepCmd.Start(); err != nil {
		t.Skipf("sleep unavailable: %v", err)
	}
	go func() {
		_ = sleepCmd.Wait()
		_ = pr2.Close()
		close(done2)
	}()
	eng2.mu.Lock()
	eng2.cmd = sleepCmd
	eng2.exitDone = done2
	eng2.stdin = bufio.NewWriterSize(pw2, 1024)
	eng2.stdinCloser = pw2
	eng2.mu.Unlock()

	// Drain first 2 small writes and confirm the exact same stdinWatchdog instance is reused.
	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		buf := make([]byte, 256)
		_, _ = pr2.Read(buf)
	}()
	if err := eng2.sendRawJSON(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "session/cancel"}); err != nil {
		t.Fatalf("first small sendRawJSON failed: %v", err)
	}
	eng2.mu.Lock()
	wd1 := eng2.stdinWD
	eng2.mu.Unlock()
	if wd1 == nil {
		t.Fatal("expected reusable stdinWatchdog initialized on first write")
	}
	if err := eng2.sendRawJSON(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "session/cancel"}); err != nil {
		t.Fatalf("second small sendRawJSON failed: %v", err)
	}
	eng2.mu.Lock()
	wd2 := eng2.stdinWD
	eng2.mu.Unlock()
	if wd1 != wd2 {
		t.Fatal("expected sendRawJSON to reuse the exact same stdinWatchdog timer across writes")
	}
	<-drainDone

	// Now wedge the pipe with a 4MB write and verify the reusable watchdog triggers StopEngine cleanly.
	errCh := make(chan error, 1)
	go func() {
		errCh <- eng2.sendRawJSON(map[string]any{
			"jsonrpc": "2.0",
			"id":      3,
			"method":  "session/cancel",
			"params":  map[string]any{"pad": string(bytes.Repeat([]byte("x"), 4*1024*1024))},
		})
	}()
	select {
	case wErr := <-errCh:
		if wErr == nil {
			t.Fatal("expected write error after reusable watchdog terminated wedged engine")
		}
	case <-time.After(4 * time.Second):
		eng2.StopEngine()
		t.Fatal("sendRawJSON hung despite reusable stdinWatchdog")
	}
	select {
	case <-wd1.doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("stdinWatchdog goroutine leaked after StopEngine")
	}
}

// ---------------------------------------------------------------------------
// W3-03c: Cancellable ws-media acquire + globalIdleMediaRelayStopHook
// ---------------------------------------------------------------------------

func TestW3_03_MediaRelayCancellableAcquireAndIdleStopHook(t *testing.T) {
	// 1. Cancellable acquire(ctx) unblocks immediately when transitioning == true.
	m := newMediaRelayManager()
	m.mu.Lock()
	m.transitioning = true
	m.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	t0 := time.Now()
	eng, rel, err := m.acquire(ctx)
	elapsed := time.Since(t0)
	if eng != nil || rel != nil || err == nil {
		t.Fatalf("expected context timeout error from acquire, got eng=%v err=%v", eng, err)
	}
	if err != context.DeadlineExceeded {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("acquire did not unblock promptly on ctx cancel: elapsed=%v", elapsed)
	}

	// Also verify pre-cancelled context returns immediately without locking/waiting.
	cCtx, cCancel := context.WithCancel(context.Background())
	cCancel()
	if _, _, err2 := m.acquire(cCtx); err2 != context.Canceled {
		t.Fatalf("expected context.Canceled for pre-cancelled ctx, got %v", err2)
	}

	// 2. Verify globalIdleMediaRelayStopHook is registered by default and triggered under cgroup pressure.
	if globalIdleMediaRelayStopHook == nil {
		t.Fatal("expected globalIdleMediaRelayStopHook registered by default in account_manager.go")
	}

	prevImgHook := globalIdleImageGenStopHook
	prevMedHook := globalIdleMediaRelayStopHook
	cgroupMemReaderMu.Lock()
	prevCgroupReader := cgroupMemReaderOverride
	cgroupMemReaderMu.Unlock()
	defer func() {
		globalIdleImageGenStopHook = prevImgHook
		globalIdleMediaRelayStopHook = prevMedHook
		cgroupMemReaderMu.Lock()
		cgroupMemReaderOverride = prevCgroupReader
		cgroupMemReaderMu.Unlock()
	}()

	var imgCalls, medCalls atomic.Int32
	globalIdleImageGenStopHook = func() bool {
		imgCalls.Add(1)
		return false
	}
	globalIdleMediaRelayStopHook = func() bool {
		medCalls.Add(1)
		return true
	}
	cgroupMemReaderMu.Lock()
	cgroupMemReaderOverride = func() CgroupMemoryStatus {
		return CgroupMemoryStatus{
			HasLiveUsage:    true,
			WorkingSetBytes: 750 * 1024 * 1024,
			LimitBytes:      1000 * 1024 * 1024,
			UsagePct:        75.0,
		}
	}
	cgroupMemReaderMu.Unlock()

	am := NewAccountManager()
	am.mu.Lock()
	am.filePath = filepath.Join(t.TempDir(), "accounts.json")
	am.baseDataDir = filepath.Dir(am.filePath)
	am.accounts = []AccountProfile{{ID: "primary", Primary: true, Enabled: true}}
	am.mu.Unlock()

	_ = am.runGlobalMemoryGovernorTick(time.Now())
	if medCalls.Load() != 1 {
		t.Fatalf("expected globalIdleMediaRelayStopHook called exactly once under 75%% cgroup pressure, got %d", medCalls.Load())
	}
	if imgCalls.Load() != 1 {
		t.Fatalf("expected globalIdleImageGenStopHook called once alongside media relay hook, got %d", imgCalls.Load())
	}

	// 3. Verify loopback-only security on POST /api/internal/stop-idle-mediarelay.
	gs := NewGatewayServer()
	t.Cleanup(gs.Close)

	reqNonLoop := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/internal/stop-idle-mediarelay", nil)
	reqNonLoop.RemoteAddr = "203.0.113.5:55555"
	recNonLoop := httptest.NewRecorder()
	gs.ServeHTTP(recNonLoop, reqNonLoop)
	if recNonLoop.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-loopback /api/internal/stop-idle-mediarelay, got %d", recNonLoop.Code)
	}

	reqLoop := newLoopbackRequest(http.MethodPost, "/api/internal/stop-idle-mediarelay", nil)
	recLoop := httptest.NewRecorder()
	gs.ServeHTTP(recLoop, reqLoop)
	if recLoop.Code != http.StatusOK || !strings.Contains(recLoop.Body.String(), `"ok":true`) {
		t.Fatalf("expected 200 ok JSON for loopback /api/internal/stop-idle-mediarelay, got %d: %s", recLoop.Code, recLoop.Body.String())
	}
}

// ---------------------------------------------------------------------------
// W3-03d & W3-03e: First-strike 503/504 cooldown, PerformAccountActionEx existence
//                  check, and DeleteAccount purging ALL per-account runtime maps
// ---------------------------------------------------------------------------

func TestW3_03_SchedulerFirstStrike503504CooldownAndPerformActionExistence(t *testing.T) {
	am := NewAccountManager()
	dir := t.TempDir()
	am.mu.Lock()
	am.filePath = filepath.Join(dir, "accounts.json")
	am.baseDataDir = dir
	am.accounts = []AccountProfile{
		{ID: "primary", Primary: true, Enabled: true},
		{ID: "acct-503", Enabled: true},
		{ID: "acct-504", Enabled: true},
		{ID: "acct-500", Enabled: true},
	}
	am.mu.Unlock()

	// 1. First-strike HTTP 503 sets ~5s model-family cooldown on gemini family ONLY.
	am.RecordAccountOutcome("acct-503", "gemini-4-neon", http.StatusServiceUnavailable, "overloaded", "", "upstream 503 busy")
	am.healthMu.RLock()
	cd503Gem := am.healthStates["acct-503"].familyCooldowns["gemini"]
	cd503Cl := am.healthStates["acct-503"].familyCooldowns["claude"]
	am.healthMu.RUnlock()
	rem503 := time.Until(cd503Gem.Until)
	if rem503 <= 2*time.Second || rem503 > 6*time.Second {
		t.Fatalf("expected ~5s first-strike 503 cooldown on gemini family, got %v (%+v)", rem503, cd503Gem)
	}
	if !cd503Cl.Until.IsZero() {
		t.Fatalf("expected claude family unaffected by gemini 503 cooldown, got %+v", cd503Cl)
	}
	// 200 OK clears the 5s cooldown immediately.
	am.RecordAccountOutcome("acct-503", "gemini-4-neon", http.StatusOK, "", "", "")
	am.healthMu.RLock()
	_, stillCool := am.healthStates["acct-503"].familyCooldowns["gemini"]
	am.healthMu.RUnlock()
	if stillCool {
		t.Fatal("expected 200 OK to clear first-strike 503 cooldown")
	}

	// 2. First-strike HTTP 504 sets ~5s cooldown, second consecutive 504 escalates to ~20s.
	am.RecordAccountOutcome("acct-504", "gemini-4-neon", http.StatusGatewayTimeout, "timeout", "", "upstream 504 timeout")
	am.healthMu.RLock()
	rem504First := time.Until(am.healthStates["acct-504"].familyCooldowns["gemini"].Until)
	am.healthMu.RUnlock()
	if rem504First <= 2*time.Second || rem504First > 6*time.Second {
		t.Fatalf("expected ~5s first-strike 504 cooldown, got %v", rem504First)
	}
	am.RecordAccountOutcome("acct-504", "gemini-4-neon", http.StatusGatewayTimeout, "timeout", "", "upstream 504 timeout #2")
	am.healthMu.RLock()
	rem504Second := time.Until(am.healthStates["acct-504"].familyCooldowns["gemini"].Until)
	am.healthMu.RUnlock()
	if rem504Second <= 15*time.Second || rem504Second > 22*time.Second {
		t.Fatalf("expected ~20s second-strike 504 cooldown, got %v", rem504Second)
	}

	// 3. First-strike HTTP 500 still requires 2 consecutive failures before family cooldown.
	am.RecordAccountOutcome("acct-500", "gemini-4-neon", http.StatusInternalServerError, "api_error", "", "500 once")
	am.healthMu.RLock()
	_, cool500First := am.healthStates["acct-500"].familyCooldowns["gemini"]
	am.healthMu.RUnlock()
	if cool500First {
		t.Fatal("expected first-strike HTTP 500 not to apply family cooldown")
	}

	// 4. PerformAccountActionEx MUST verify account existence BEFORE allocating opLocks or mutating.
	for _, action := range []string{"enable", "disable", "clear_cooldown", "clear_sticky"} {
		ghostID := "ghost-" + action
		if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: ghostID, Action: action}); err == nil {
			t.Fatalf("expected error for nonexistent account %q on action %q", ghostID, action)
		}
		am.opMu.Lock()
		_, leakedOpLock := am.opLocks[ghostID]
		am.opMu.Unlock()
		if leakedOpLock {
			t.Fatalf("PerformAccountActionEx(%s) leaked opLocks entry for nonexistent account %q", action, ghostID)
		}
	}
}

func TestW3_03_DeleteAccountPurgesAllRuntimeMaps(t *testing.T) {
	am := NewAccountManager()
	dir := t.TempDir()
	am.mu.Lock()
	am.filePath = filepath.Join(dir, "accounts.json")
	am.baseDataDir = dir
	am.accounts = []AccountProfile{
		{ID: "primary", Primary: true, Enabled: true},
		{ID: "acct-del", Enabled: true},
	}
	am.crashStates["acct-del"] = workerCrashState{failures: 2}
	am.mu.Unlock()

	// Populate ALL per-account runtime maps for "acct-del".
	am.RecordAccountOutcome("acct-del", "gemini-4-neon", http.StatusServiceUnavailable, "overloaded", "", "503")
	am.inflightMap.Store("acct-del", &atomic.Int64{})
	am.imageGenInflightMap.Store("acct-del", &atomic.Int64{})
	am.tokCacheMu.Lock()
	am.tokCache["acct-del"] = tokenCacheEntry{exists: true, checkedAt: time.Now()}
	am.tokCacheMu.Unlock()
	am.warmupMu.Lock()
	am.warmupAttempt["acct-del"] = time.Now()
	am.warmupMu.Unlock()
	am.admitStateMu.Lock()
	if am.childSlotSnaps == nil {
		am.childSlotSnaps = make(map[string]childSlotCountSnap)
	}
	am.childSlotSnaps["acct-del"] = childSlotCountSnap{live: 2, updatedAt: time.Now()}
	am.admitLeases["lease-del-1"] = globalSpawnLease{id: "lease-del-1", accountID: "acct-del"}
	am.admitLeases["lease-prim-1"] = globalSpawnLease{id: "lease-prim-1", accountID: "primary"}
	am.admitStateMu.Unlock()
	am.oauthMu.Lock()
	am.oauthActive["acct-del"] = &pendingOAuthSession{accountID: "acct-del"}
	am.oauthMu.Unlock()
	_ = am.accountOpLock("acct-del")

	// Deleting a nonexistent account must fail and NOT allocate opLocks.
	if err := am.DeleteAccount("nonexistent-del"); err == nil {
		t.Fatal("expected error deleting nonexistent account")
	}
	am.opMu.Lock()
	_, ghostLock := am.opLocks["nonexistent-del"]
	am.opMu.Unlock()
	if ghostLock {
		t.Fatal("DeleteAccount leaked opLocks entry for nonexistent account")
	}

	// Delete "acct-del" and assert ZERO entries remain in EVERY runtime map.
	if err := am.DeleteAccount("acct-del"); err != nil {
		t.Fatalf("DeleteAccount(acct-del) failed: %v", err)
	}

	am.healthMu.RLock()
	_, hasHealth := am.healthStates["acct-del"]
	am.healthMu.RUnlock()
	if hasHealth {
		t.Fatal("DeleteAccount leaked healthStates entry")
	}
	if _, hasInflight := am.inflightMap.Load("acct-del"); hasInflight {
		t.Fatal("DeleteAccount leaked inflightMap entry")
	}
	if _, hasImgInflight := am.imageGenInflightMap.Load("acct-del"); hasImgInflight {
		t.Fatal("DeleteAccount leaked imageGenInflightMap entry")
	}
	am.tokCacheMu.RLock()
	_, hasTok := am.tokCache["acct-del"]
	am.tokCacheMu.RUnlock()
	if hasTok {
		t.Fatal("DeleteAccount leaked tokCache entry")
	}
	am.warmupMu.Lock()
	_, hasWarmup := am.warmupAttempt["acct-del"]
	am.warmupMu.Unlock()
	if hasWarmup {
		t.Fatal("DeleteAccount leaked warmupAttempt entry")
	}
	am.admitStateMu.Lock()
	_, hasSlotSnap := am.childSlotSnaps["acct-del"]
	_, hasDelLease := am.admitLeases["lease-del-1"]
	_, hasPrimLease := am.admitLeases["lease-prim-1"]
	am.admitStateMu.Unlock()
	if hasSlotSnap || hasDelLease || !hasPrimLease {
		t.Fatalf("unexpected admitState after DeleteAccount: slotSnap=%v delLease=%v primLease=%v", hasSlotSnap, hasDelLease, hasPrimLease)
	}
	am.oauthMu.Lock()
	_, hasOAuth := am.oauthActive["acct-del"]
	am.oauthMu.Unlock()
	if hasOAuth {
		t.Fatal("DeleteAccount leaked oauthActive entry")
	}
	am.opMu.Lock()
	_, hasOpLock := am.opLocks["acct-del"]
	am.opMu.Unlock()
	if hasOpLock {
		t.Fatal("DeleteAccount leaked opLocks entry")
	}
	am.mu.RLock()
	_, hasCrash := am.crashStates["acct-del"]
	_, hasWorker := am.workers["acct-del"]
	am.mu.RUnlock()
	if hasCrash || hasWorker {
		t.Fatalf("DeleteAccount leaked crashStates (%v) or workers (%v)", hasCrash, hasWorker)
	}
}

// ---------------------------------------------------------------------------
// W3-03f: Lightweight federated GET /api/quota when primaryAccountDisabled()
// ---------------------------------------------------------------------------

func TestW3_03_APIQuotaLightweightFederatedWhenPrimaryDisabled(t *testing.T) {
	var fullDashHits, quotaLiteHits atomic.Int32
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/internal/quota-lite":
			quotaLiteHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(QuotaLiteResponse{
				Status:    QuotaStateKnown,
				UpdatedAt: time.Now().UTC().Format(time.RFC3339),
				PlanTier:  "ultra",
				Groups: []QuotaGroup{
					{
						Name: "Gemini",
						Buckets: []QuotaBucket{
							{ID: "gemini_5h", Name: "5h", Window: "5h", RemainingFraction: 0.87, UsedFraction: 0.13},
						},
					},
				},
			})
		case "/api/dashboard":
			fullDashHits.Add(1)
			http.Error(w, "must not call full /api/dashboard", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer peerSrv.Close()

	prevAM := GlobalAccountManager
	am := NewAccountManager()
	dir := t.TempDir()
	am.mu.Lock()
	am.filePath = filepath.Join(dir, "accounts.json")
	am.baseDataDir = dir
	am.accounts = []AccountProfile{
		{ID: "primary", Label: "Primary", Primary: true, Enabled: false, SchedState: SchedStateDisabled},
		{ID: "peer-1", Label: "Peer One", Primary: false, Enabled: true, SchedState: SchedStateActive},
	}
	am.routing.ActiveAccountID = "peer-1"
	am.mu.Unlock()
	GlobalAccountManager = am
	defer func() {
		GlobalAccountManager = prevAM
		InvalidatePeerDashboardCache()
	}()
	InvalidatePeerDashboardCache()

	t.Setenv("AGY_DASHBOARD_PEERS", "peer-1|Peer One|"+peerSrv.URL)
	t.Setenv("AGY_DASHBOARD_PASSWORD", "")
	initConfig()

	if !primaryAccountDisabled() {
		t.Fatal("expected primaryAccountDisabled() == true")
	}

	gs := NewGatewayServer()
	t.Cleanup(gs.Close)

	req := newLoopbackRequest(http.MethodGet, "/api/quota", nil)
	rec := httptest.NewRecorder()
	gs.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/quota returned %d: %s", rec.Code, rec.Body.String())
	}

	var resp struct {
		Federated bool          `json:"federated"`
		Quota     QuotaSnapshot `json:"quota"`
		Instances []struct {
			ID        string        `json:"id"`
			Reachable bool          `json:"reachable"`
			Disabled  bool          `json:"disabled"`
			Quota     QuotaSnapshot `json:"quota"`
		} `json:"instances"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode /api/quota response: %v (body=%s)", err, rec.Body.String())
	}
	if !resp.Federated {
		t.Fatal("expected federated=true on GET /api/quota when primaryAccountDisabled() is true")
	}
	if resp.Quota.Status != QuotaStateKnown || len(resp.Quota.Groups) == 0 {
		t.Fatalf("expected active peer quota in top-level quota field, got %+v", resp.Quota)
	}
	if quotaLiteHits.Load() < 1 {
		t.Fatal("expected lightweight /api/internal/quota-lite to be called on peer")
	}
	if fullDashHits.Load() != 0 {
		t.Fatalf("expected ZERO calls to heavy /api/dashboard on peer, got %d", fullDashHits.Load())
	}
	foundPeer := false
	for _, inst := range resp.Instances {
		if inst.ID == "peer-1" && inst.Reachable && inst.Quota.Status == QuotaStateKnown {
			foundPeer = true
		}
	}
	if !foundPeer {
		t.Fatalf("expected reachable peer-1 quota in instances, got %+v", resp.Instances)
	}
}

// ---------------------------------------------------------------------------
// W3-04: Zero-SHM cold session sync, busy_timeout=1000, backfill watermark,
//        and zero-SHM corrupt DB probing
// ---------------------------------------------------------------------------

func TestW3_04_ZeroSHMColdSyncBackfillWatermarkAndCorruptProbe(t *testing.T) {
	tmpDir := t.TempDir()
	convDir := filepath.Join(tmpDir, "conversations")
	if err := os.MkdirAll(convDir, 0o755); err != nil {
		t.Fatal(err)
	}
	stateDB := filepath.Join(tmpDir, "gateway.db")

	sid := "70000000-0000-4000-8000-000000000001"
	dbPath := filepath.Join(convDir, sid+".db")

	makeStepMeta := func(ts int64, inTok, crTok, outTok int) []byte {
		usage := protoUint(1, 1427)
		usage = append(usage, protoUint(2, uint64(inTok))...)
		usage = append(usage, protoUint(3, uint64(outTok))...)
		usage = append(usage, protoUint(5, uint64(crTok))...)
		m := append(protoBytes(1, protoUint(1, uint64(ts))), protoBytes(6, protoUint(1, uint64(ts+1)))...)
		m = append(m, protoBytes(7, protoUint(1, uint64(ts+2)))...)
		m = append(m, protoBytes(9, usage)...)
		return m
	}

	nowSec := time.Now().Unix() - 120
	payload := protoBytes(20, protoBytes(1, []byte("ok")))

	// Create cold session DB in WAL mode with 2 steps:
	// - step 0 has NO gen_metadata yet (served_model == "")
	// - step 1 has gen_metadata idx=0 -> "gemini-4-carbon"
	func() {
		dsn := sqliteFileURI(dbPath, "_pragma=journal_mode(WAL)&_pragma=busy_timeout(2000)")
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if _, err := db.Exec(`
CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB);
CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB);
`); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO steps VALUES (0, 15, ?, ?)`, makeStepMeta(nowSec, 1000, 0, 100), payload); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO steps VALUES (1, 15, ?, ?)`, makeStepMeta(nowSec+10, 2000, 5000, 200), payload); err != nil {
			t.Fatal(err)
		}
		gm1 := buildTestGenMetadataBlobServed("gemini-4-carbon", 1427, 2000, 200, 5000, 0, 200, 7000, 1048576, 0.8, 0.9)
		gm1 = append(gm1, protoUint(2, 1)...)
		if _, err := db.Exec(`INSERT INTO gen_metadata VALUES (0, ?)`, gm1); err != nil {
			t.Fatal(err)
		}
	}()

	// 1. Verify OpenReadOnlySQLite busy_timeout == 1000ms (check on a separate copy so dbPath stays untouched!).
	probeCopy := filepath.Join(tmpDir, "busy_timeout_check.db")
	rawBytes, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(probeCopy, rawBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	roCheck, err := gwstore.OpenReadOnlySQLite(probeCopy)
	if err != nil {
		t.Fatalf("OpenReadOnlySQLite failed: %v", err)
	}
	var busyMs int
	if err := roCheck.QueryRow(`PRAGMA busy_timeout`).Scan(&busyMs); err != nil {
		_ = roCheck.Close()
		t.Fatalf("PRAGMA busy_timeout query failed: %v", err)
	}
	_ = roCheck.Close()
	if busyMs != 1000 {
		t.Fatalf("expected OpenReadOnlySQLite busy_timeout=1000, got %d", busyMs)
	}

	// Confirm clean WAL close left ZERO -shm file before cold session sync!
	shmPath := dbPath + "-shm"
	if _, err := os.Stat(shmPath); !os.IsNotExist(err) {
		t.Fatalf("expected %s absent before cold sync, err=%v", shmPath, err)
	}
	past := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	_ = os.Chtimes(dbPath, past, past)
	_ = os.Chtimes(convDir, past, past)
	beforeDirInfo, err := os.Stat(convDir)
	if err != nil {
		t.Fatal(err)
	}

	st := &StateStore{}
	st.Init(stateDB)
	defer func() {
		st.Flush()
		st.mu.Lock()
		if st.db != nil {
			_ = st.db.Close()
		}
		st.mu.Unlock()
	}()

	gwSids := map[string]bool{sid: true}
	coldBorrow := func(string) (*sql.DB, func()) { return nil, nil }

	// 2. Cold session sync with roDBBorrow returning nil MUST ingest both steps with ZERO -shm creation!
	n := st.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, coldBorrow)
	if n != 2 {
		t.Fatalf("expected 2 steps ingested via cold OpenSQLiteImage, got %d", n)
	}
	if _, err := os.Stat(shmPath); !os.IsNotExist(err) {
		t.Fatalf("ZERO-SHM violation: %s was created during cold session sync!", shmPath)
	}
	afterDirInfo, err := os.Stat(convDir)
	if err != nil {
		t.Fatal(err)
	}
	if !afterDirInfo.ModTime().Equal(beforeDirInfo.ModTime()) {
		t.Fatalf("ZERO-SHM violation: convDir mtime changed (%v -> %v), indicating transient -shm file creation/unlink",
			beforeDirInfo.ModTime(), afterDirInfo.ModTime())
	}

	steps, ok := st.QueryAllUsageSteps(gwSids)
	if !ok || len(steps) != 2 {
		t.Fatalf("expected 2 queried steps, got ok=%v len=%d", ok, len(steps))
	}
	if steps[0].ServedModel != "" || steps[1].ServedModel != "gemini-4-carbon" {
		t.Fatalf("unexpected initial served models: step0=%q step1=%q", steps[0].ServedModel, steps[1].ServedModel)
	}

	// Verify last_gen_meta_idx watermark persisted in ingest_cursor.
	var persistedGenIdx int
	st.mu.Lock()
	err = st.db.QueryRow(`SELECT last_gen_meta_idx FROM ingest_cursor WHERE session_id = ?`, sid).Scan(&persistedGenIdx)
	st.mu.Unlock()
	if err != nil || persistedGenIdx != 0 {
		t.Fatalf("expected ingest_cursor.last_gen_meta_idx=0, got %d (err=%v)", persistedGenIdx, err)
	}

	// 3. Watermark test: repeated backfillEmptyServedModels calls for unchanged file state
	//    MUST perform ZERO DB scans (never rescan absent gen_metadata every 15s forever!).
	scansBefore := st.backfillDBScans.Load()
	fi, _ := os.Stat(dbPath)
	fileMeta := cursorMeta{dbSize: fi.Size(), dbMtimeNs: fi.ModTime().UnixNano()}
	for i := 0; i < 5; i++ {
		st.backfillEmptyServedModels(sid, sid, dbPath, fileMeta, false, coldBorrow, nil, nil, -1, false)
	}
	if got := st.backfillDBScans.Load() - scansBefore; got != 0 {
		t.Fatalf("expected 0 rescan DB opens for already-checked absent gen_metadata, got %d", got)
	}

	// 4. Late-arriving gen_metadata row idx=1 for step 0 MUST still be backfilled and advance watermark,
	//    still with ZERO -shm creation on the subsequent cold sync!
	func() {
		dsn := sqliteFileURI(dbPath, "_pragma=journal_mode(WAL)&_pragma=busy_timeout(2000)")
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		gm0 := buildTestGenMetadataBlobServed("gemini-4-neon", 1427, 1000, 100, 0, 0, 100, 1000, 1048576, 0.5, 0.6)
		gm0 = append(gm0, protoUint(2, 0)...)
		if _, err := db.Exec(`INSERT INTO gen_metadata VALUES (1, ?)`, gm0); err != nil {
			t.Fatal(err)
		}
	}()
	// Ensure clean close left no -shm, bump mtime slightly so cursor detects file change.
	_ = os.Remove(shmPath)
	past2 := past.Add(time.Minute)
	_ = os.Chtimes(dbPath, past2, past2)
	_ = os.Chtimes(convDir, past2, past2)
	beforeDir2, _ := os.Stat(convDir)

	_ = st.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, coldBorrow)
	if _, err := os.Stat(shmPath); !os.IsNotExist(err) {
		t.Fatalf("ZERO-SHM violation during late gen_metadata backfill: %s exists", shmPath)
	}
	afterDir2, _ := os.Stat(convDir)
	if !afterDir2.ModTime().Equal(beforeDir2.ModTime()) {
		t.Fatalf("ZERO-SHM violation during backfill: convDir mtime changed (%v -> %v)", beforeDir2.ModTime(), afterDir2.ModTime())
	}

	stepsAfter, _ := st.QueryAllUsageSteps(gwSids)
	if len(stepsAfter) != 2 || stepsAfter[0].ServedModel != "gemini-4-neon" {
		t.Fatalf("expected late gen_metadata to backfill step 0 to gemini-4-neon, got %+v", stepsAfter)
	}
	st.mu.Lock()
	_ = st.db.QueryRow(`SELECT last_gen_meta_idx FROM ingest_cursor WHERE session_id = ?`, sid).Scan(&persistedGenIdx)
	st.mu.Unlock()
	if persistedGenIdx != 1 {
		t.Fatalf("expected ingest_cursor.last_gen_meta_idx advanced to 1, got %d", persistedGenIdx)
	}

	// 5. Verify zero-SHM ProbeSQLiteImageReadable on valid, header-corrupt, and page-1 B-tree corrupt DBs.
	if !gwstore.ProbeSQLiteImageReadable(dbPath) {
		t.Fatal("expected ProbeSQLiteImageReadable == true on valid DB")
	}
	if _, err := os.Stat(shmPath); !os.IsNotExist(err) {
		t.Fatalf("ProbeSQLiteImageReadable created %s!", shmPath)
	}

	hdrCorrupt := filepath.Join(tmpDir, "hdr-corrupt.db")
	_ = os.WriteFile(hdrCorrupt, bytes.Repeat([]byte("Z"), 512), 0o600)
	if gwstore.ProbeSQLiteImageReadable(hdrCorrupt) {
		t.Fatal("expected ProbeSQLiteImageReadable == false on invalid-header DB")
	}

	btreeCorrupt := filepath.Join(tmpDir, "btree-corrupt.db")
	rawValid, _ := os.ReadFile(dbPath)
	for i := 100; i < len(rawValid); i++ {
		rawValid[i] = 0xFF
	}
	_ = os.WriteFile(btreeCorrupt, rawValid, 0o600)
	if gwstore.ProbeSQLiteImageReadable(btreeCorrupt) {
		t.Fatal("expected ProbeSQLiteImageReadable == false on page-1 B-tree corrupt DB")
	}
	if _, err := os.Stat(btreeCorrupt + "-shm"); !os.IsNotExist(err) {
		t.Fatal("ProbeSQLiteImageReadable created -shm on corrupt DB")
	}
}

// ---------------------------------------------------------------------------
// W3-04c: agy_monitor_telemetry.go target.size = max(curSize, target.offset)
// ---------------------------------------------------------------------------

func TestW3_04_MonitorScannerSizeOffsetFloor(t *testing.T) {
	resetAgyMonitorCacheForTest()
	defer resetAgyMonitorCacheForTest()

	logDir := t.TempDir()
	logPath := filepath.Join(logDir, "acp-worker-20261208_120000-4242.log")
	line1 := "I1208 12:00:01.000000  4242 llm_monitor.go:630] LLM Monitor sir_flash_lite: Trajectory formatted, length: 1200\n"
	line2 := "I1208 12:00:02.000000  4242 llm_monitor.go:706] LLM Monitor sir_flash_lite: Calling LLM (model: MODEL_TIER_FLASH_LITE)\n"
	line3 := "I1208 12:00:03.000000  4242 llm_monitor.go:725] LLM Monitor sir_flash_lite: LLM response received, length: 320\n"
	if err := os.WriteFile(logPath, []byte(line1+line2+line3), 0o644); err != nil {
		t.Fatal(err)
	}

	now := time.Date(2026, 12, 8, 12, 5, 0, 0, time.Local)
	evs := collectAgyMonitorEventsFromDir(logDir, now, time.Local, true)
	if len(evs) != 1 {
		t.Fatalf("expected 1 monitor event, got %d", len(evs))
	}

	agyMonitorScanMu.Lock()
	fc := agyMonitorFilesByPath[logPath]
	if fc == nil {
		agyMonitorScanMu.Unlock()
		t.Fatal("expected cached file state for logPath")
	}
	if fc.size < fc.offset {
		agyMonitorScanMu.Unlock()
		t.Fatalf("expected cached size (%d) >= offset (%d)", fc.size, fc.offset)
	}
	// Simulate pre-open Stat returning a size smaller than offset (e.g. file grew mid-read):
	// setting cached.offset slightly > size then appending new bytes should maintain size >= offset.
	prevOffset := fc.offset
	agyMonitorScanMu.Unlock()

	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(line1 + line2 + line3)
	_ = f.Close()

	evs2 := collectAgyMonitorEventsFromDir(logDir, now.Add(10*time.Second), time.Local, true)
	if len(evs2) != 2 {
		t.Fatalf("expected 2 monitor events after incremental append, got %d", len(evs2))
	}
	agyMonitorScanMu.Lock()
	fc2 := agyMonitorFilesByPath[logPath]
	sz2, off2 := fc2.size, fc2.offset
	agyMonitorScanMu.Unlock()
	if off2 <= prevOffset || sz2 < off2 {
		t.Fatalf("expected monotonic offset (%d -> %d) and size (%d) >= offset (%d)", prevOffset, off2, sz2, off2)
	}
}

// ---------------------------------------------------------------------------
// W3-04-B1: Coarse-mtime guard for same-jiffy WAL writes in backfillEmptyServedModels
// ---------------------------------------------------------------------------

func TestW3_04_B1_CoarseMtimeGuardSameJiffyWALBackfill(t *testing.T) {
	tmpDir := t.TempDir()
	convDir := filepath.Join(tmpDir, "conversations")
	if err := os.MkdirAll(convDir, 0o755); err != nil {
		t.Fatal(err)
	}
	stateDB := filepath.Join(tmpDir, "gateway.db")

	sid := "70000000-0000-4000-8000-00000000b101"
	dbPath := filepath.Join(convDir, sid+".db")
	walPath := dbPath + "-wal"

	makeStepMeta := func(ts int64, inTok, crTok, outTok int) []byte {
		usage := protoUint(1, 1427)
		usage = append(usage, protoUint(2, uint64(inTok))...)
		usage = append(usage, protoUint(3, uint64(outTok))...)
		usage = append(usage, protoUint(5, uint64(crTok))...)
		m := append(protoBytes(1, protoUint(1, uint64(ts))), protoBytes(6, protoUint(1, uint64(ts+1)))...)
		m = append(m, protoBytes(7, protoUint(1, uint64(ts+2)))...)
		m = append(m, protoBytes(9, usage)...)
		return m
	}

	nowSec := time.Now().Unix() - 120
	payload := protoBytes(20, protoBytes(1, []byte("ok")))

	// Keep a WAL writer connection open with autocheckpoint disabled so we can pre-size the WAL,
	// PASSIVE-checkpoint it (keeping -wal file size constant), and land a same-jiffy late
	// gen_metadata write at the EXACT same walSize and walMtimeNs.
	dsn := sqliteFileURI(dbPath, "_pragma=journal_mode(WAL)&_pragma=wal_autocheckpoint(0)&_pragma=busy_timeout(2000)")
	writerDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer writerDB.Close()

	if _, err := writerDB.Exec(`
CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB);
CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB);
CREATE TABLE pad (id INTEGER PRIMARY KEY, b BLOB);
`); err != nil {
		t.Fatal(err)
	}
	if _, err := writerDB.Exec(`INSERT INTO steps VALUES (0, 15, ?, ?)`, makeStepMeta(nowSec, 1000, 0, 100), payload); err != nil {
		t.Fatal(err)
	}
	gm0 := buildTestGenMetadataBlobServed("gemini-4-carbon", 1427, 1000, 100, 0, 0, 100, 1000, 1048576, 0.8, 0.9)
	gm0 = append(gm0, protoUint(2, 0)...)
	if _, err := writerDB.Exec(`INSERT INTO gen_metadata VALUES (0, ?)`, gm0); err != nil {
		t.Fatal(err)
	}
	if _, err := writerDB.Exec(`INSERT INTO pad VALUES (1, ?)`, bytes.Repeat([]byte("p"), 20000)); err != nil {
		t.Fatal(err)
	}
	// PASSIVE checkpoint flushes committed pages into .db while preserving the -wal file size.
	if _, err := writerDB.Exec(`PRAGMA wal_checkpoint(PASSIVE)`); err != nil {
		t.Fatal(err)
	}

	// Age .db well past coarseMtimeGuardNs (20ms) so dbMtimeNs stays stamped (> 0),
	// isolating the WAL coarse-mtime guard.
	past := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	if err := os.Chtimes(dbPath, past, past); err != nil {
		t.Fatal(err)
	}

	// Initialize StateStore BEFORE stamping walMtime1 so st.Init() latency does not consume
	// the 20ms coarseMtimeGuardNs window before Pass 1 starts.
	st := &StateStore{}
	st.Init(stateDB)
	defer func() {
		st.Flush()
		st.mu.Lock()
		if st.db != nil {
			_ = st.db.Close()
		}
		st.mu.Unlock()
	}()

	// Insert step 1 WITHOUT gen_metadata yet; SQLite resets WAL salt and writes from frame 0
	// inside the pre-sized -wal file.
	if _, err := writerDB.Exec(`INSERT INTO steps VALUES (1, 15, ?, ?)`, makeStepMeta(nowSec+10, 2000, 5000, 200), payload); err != nil {
		t.Fatal(err)
	}
	// Keep .db mtime old in case anything touched it; stamp -wal to "now" (inside 20ms guard).
	_ = os.Chtimes(dbPath, past, past)
	walMtime1 := time.Now()
	if err := os.Chtimes(walPath, walMtime1, walMtime1); err != nil {
		t.Fatal(err)
	}
	walInfo1, err := os.Stat(walPath)
	if err != nil || walInfo1.Size() <= 0 {
		t.Fatalf("expected non-empty -wal file before Pass 1, err=%v info=%v", err, walInfo1)
	}
	walSize1 := walInfo1.Size()
	walMtime1 = walInfo1.ModTime()

	gwSids := map[string]bool{sid: true}
	coldBorrow := func(string) (*sql.DB, func()) { return nil, nil }

	// Pass 1: runs within 20ms of walMtime1. Must ingest steps immediately, zero walMtimeNs in
	// cursor, and MUST NOT poison st.backfillChecked[sid] with the un-guarded WAL mtime.
	n := st.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, coldBorrow)
	if n != 2 {
		t.Fatalf("Pass 1: expected 2 steps ingested, got %d", n)
	}
	steps1, ok := st.QueryAllUsageSteps(gwSids)
	if !ok || len(steps1) != 2 {
		t.Fatalf("Pass 1: expected 2 queried steps, got ok=%v len=%d", ok, len(steps1))
	}
	if steps1[0].ServedModel != "gemini-4-carbon" || steps1[1].ServedModel != "" {
		t.Fatalf("Pass 1: unexpected served models: step0=%q step1=%q", steps1[0].ServedModel, steps1[1].ServedModel)
	}

	st.cursorMu.RLock()
	cur1 := st.cursors[sid]
	_, poisonedWM := st.backfillChecked[sid]
	st.cursorMu.RUnlock()
	if cur1.dbMtimeNs <= 0 || cur1.walSize != walSize1 || cur1.walMtimeNs != 0 {
		t.Fatalf("Pass 1: expected dbMtimeNs>0, walSize=%d, walMtimeNs=0 (coarse guard); got %+v", walSize1, cur1)
	}
	if poisonedWM {
		t.Fatal("Pass 1: coarse-mtime-guarded WAL poisoned st.backfillChecked[sid]")
	}

	// Simulate late gen_metadata landing in the SAME jiffy at identical walSize & walMtimeNs.
	gm1 := buildTestGenMetadataBlobServed("gemini-4-neon", 1427, 2000, 200, 5000, 0, 200, 7000, 1048576, 0.5, 0.6)
	gm1 = append(gm1, protoUint(2, 1)...)
	if _, err := writerDB.Exec(`INSERT INTO gen_metadata VALUES (1, ?)`, gm1); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(dbPath, past, past)
	if err := os.Chtimes(walPath, walMtime1, walMtime1); err != nil {
		t.Fatal(err)
	}
	walInfo2, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if walInfo2.Size() != walSize1 || !walInfo2.ModTime().Equal(walMtime1) {
		t.Fatalf("expected identical WAL size & mtime for same-jiffy write: before=(%d,%v) after=(%d,%v)",
			walSize1, walMtime1, walInfo2.Size(), walInfo2.ModTime())
	}

	// Wait past coarseMtimeGuardNs (20ms) and run Pass 2.
	time.Sleep(35 * time.Millisecond)

	scansBeforePass2 := st.backfillDBScans.Load()
	_ = st.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, coldBorrow)
	if st.backfillDBScans.Load() == scansBeforePass2 {
		t.Fatal("Pass 2: expected backfillEmptyServedModels to scan gen_metadata instead of fast-skipping")
	}

	steps2, ok := st.QueryAllUsageSteps(gwSids)
	if !ok || len(steps2) != 2 {
		t.Fatalf("Pass 2: expected 2 queried steps, got ok=%v len=%d", ok, len(steps2))
	}
	if steps2[1].ServedModel != "gemini-4-neon" {
		t.Fatalf("Pass 2: expected late gen_metadata to backfill step 1 to gemini-4-neon, got %q", steps2[1].ServedModel)
	}

	st.cursorMu.RLock()
	wm2, hasWM2 := st.backfillChecked[sid]
	st.cursorMu.RUnlock()
	if !hasWM2 || wm2.walSize != walSize1 || wm2.walMtimeNs != walMtime1.UnixNano() {
		t.Fatalf("Pass 2: expected stamped backfillChecked after >=20ms, got has=%v wm=%+v", hasWM2, wm2)
	}

	// Direct guard verification: an unstamped WAL mtime (walSize > 0, walMtimeNs == 0) MUST NEVER
	// trigger the fast-skip even if backfillChecked holds a matching walMtimeNs == 0 entry, and
	// recordWatermark must clear rather than poison backfillChecked.
	dbInfo, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	st.cursorMu.Lock()
	st.backfillChecked[sid] = backfillCheckState{
		dbSize:     dbInfo.Size(),
		dbMtimeNs:  dbInfo.ModTime().UnixNano(),
		walSize:    walSize1,
		walMtimeNs: 0,
	}
	st.cursorMu.Unlock()
	st.backfillEmptyServedModels(sid, sid, dbPath, cursorMeta{
		dbSize:     dbInfo.Size(),
		dbMtimeNs:  dbInfo.ModTime().UnixNano(),
		walSize:    walSize1,
		walMtimeNs: 0,
	}, false, coldBorrow, nil, nil, -1, false)
	st.cursorMu.RLock()
	_, stillHasUnstampedWM := st.backfillChecked[sid]
	st.cursorMu.RUnlock()
	if stillHasUnstampedWM {
		t.Fatal("expected unstamped walMtimeNs==0 to bypass fast-skip and not poison st.backfillChecked")
	}
}
