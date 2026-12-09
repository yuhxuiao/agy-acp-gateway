package main

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agy-acp-gateway-go/internal/acp"
)

type v252P03TestEngine struct {
	*mockAcpEngine
	closeGate     chan struct{}
	closeStarted  chan struct{}
	closeOnce     sync.Once
	resumeGate    chan struct{}
	resumeStarted chan struct{}
	resumeOnce    sync.Once

	closeCalls  atomic.Int32
	cancelCalls atomic.Int32
	unregCalls  atomic.Int32
	resumeCalls atomic.Int32

	orderMu     sync.Mutex
	orderEvents []string
}

func newV252P03TestEngine() *v252P03TestEngine {
	base := newMockAcpEngine()
	_ = base.EnsureStarted()
	return &v252P03TestEngine{
		mockAcpEngine: base,
		closeGate:     make(chan struct{}),
		closeStarted:  make(chan struct{}),
	}
}

func (e *v252P03TestEngine) record(ev string) {
	e.orderMu.Lock()
	e.orderEvents = append(e.orderEvents, ev)
	e.orderMu.Unlock()
}

func (e *v252P03TestEngine) eventsSnapshot() []string {
	e.orderMu.Lock()
	defer e.orderMu.Unlock()
	out := make([]string, len(e.orderEvents))
	copy(out, e.orderEvents)
	return out
}

func (e *v252P03TestEngine) CancelSession(sid string) {
	e.cancelCalls.Add(1)
	e.record("cancel:" + sid)
	e.mockAcpEngine.CancelSession(sid)
}

func (e *v252P03TestEngine) UnregisterSession(sid string) {
	e.unregCalls.Add(1)
	e.record("unreg:" + sid)
	e.mockAcpEngine.UnregisterSession(sid)
}

func (e *v252P03TestEngine) CloseSession(sid string) error {
	e.closeCalls.Add(1)
	e.record("close_begin:" + sid)
	e.closeOnce.Do(func() { close(e.closeStarted) })
	if e.closeGate != nil {
		<-e.closeGate
	}
	e.record("close_end:" + sid)
	return e.mockAcpEngine.CloseSession(sid)
}

func (e *v252P03TestEngine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	switch method {
	case "session/resume", "session/load":
		e.resumeCalls.Add(1)
		pm, _ := params.(map[string]any)
		sid, _ := pm["sessionId"].(string)
		e.record("resume_begin:" + sid)
		if e.resumeStarted != nil {
			e.resumeOnce.Do(func() { close(e.resumeStarted) })
		}
		if e.resumeGate != nil {
			<-e.resumeGate
		}
		e.record("resume:" + sid)
		return json.RawMessage(`{"configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"low"},{"value":"medium"},{"value":"high"}]}]}`), nil
	}
	return e.mockAcpEngine.RPC(method, params, timeout)
}

func TestV252_P03_ReaperDoesNotEvictWhileAsyncClosing(t *testing.T) {
	t.Cleanup(initConfig)
	t.Setenv("AGY_ENGINE_IDLE_GRACE_SEC", "0")
	initConfig()

	eng := newV252P03TestEngine()
	gs := NewGatewayServerWithDeps(eng, &StateStore{})
	var closeGateOnce sync.Once
	releaseClose := func() { closeGateOnce.Do(func() { close(eng.closeGate) }) }
	defer func() {
		releaseClose()
		gs.Close()
	}()

	sid := "00000000-0000-4000-8000-000000252001"
	s := NewAcpProjectSession("sid:v252-p03-reap:u:1", t.TempDir(), "sys")
	s.SessionID = sid
	s.engineGen = eng.CurrentGen()
	s.MessageCount = 3
	s.ModelID = "gemini-4-hydrogen"
	s.persistedInDB = true
	// Old enough to exceed the 15m persisted-session eviction TTL as soon as SessionID == "".
	s.LastUsedAt = time.Now().Add(-30 * time.Minute)
	gs.bindSessionDeps(s)

	gs.mu.Lock()
	gs.sessions[s.ConvKey] = s
	gs.tenants[s.TenantKey] = s
	gs.mu.Unlock()

	if !s.HibernateWorkerAsync("lru_cap_1", false, gs.enqueueEvictCloseForSession(s)) {
		t.Fatal("expected HibernateWorkerAsync to succeed")
	}

	select {
	case <-eng.closeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async CloseSession to start")
	}

	// While async CloseSession is still blocked:
	// 1) Busy/spawning checks across pool and engine recycle paths MUST treat it as busy.
	if !gs.hasBusyOrSpawningSessions() {
		t.Fatal("expected hasBusyOrSpawningSessions() == true while async CloseSession is draining")
	}
	if !gatewayHasBusyOrSpawningSessionsExcluding(gs, nil) {
		t.Fatal("expected gatewayHasBusyOrSpawningSessionsExcluding == true while async CloseSession is draining")
	}
	if !gatewayHasOtherActiveSessionsForRecycle(gs, nil) {
		t.Fatal("expected gatewayHasOtherActiveSessionsForRecycle == true while async CloseSession is draining")
	}

	// 2) reapIdleWorkers MUST NOT evict s from gs.sessions or idle-stop the engine.
	gs.reapIdleWorkers()

	gs.mu.RLock()
	curSess, inSessions := gs.sessions[s.ConvKey]
	curTenant, inTenants := gs.tenants[s.TenantKey]
	gs.mu.RUnlock()
	if !inSessions || curSess != s {
		t.Fatalf("reapIdleWorkers evicted session while async CloseSession was in flight (inSessions=%v)", inSessions)
	}
	if !inTenants || curTenant != s {
		t.Fatalf("reapIdleWorkers deleted tenant entry while async CloseSession was in flight (inTenants=%v)", inTenants)
	}
	if s.evictedFromPool.Load() {
		t.Fatal("reapIdleWorkers set evictedFromPool=true while async CloseSession was in flight")
	}
	if !eng.IsAlive() {
		t.Fatal("reapIdleWorkers stopped engine while async CloseSession was still draining")
	}

	// 3) Unblock CloseSession and wait for async close barrier to finish.
	releaseClose()
	s.waitIfClosing(2 * time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !gs.hasBusyOrSpawningSessions() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if gs.hasBusyOrSpawningSessions() {
		t.Fatal("expected hasBusyOrSpawningSessions() == false once async CloseSession finished")
	}

	// 4) Once async close is complete, reapIdleWorkers MUST evict the idle persisted session normally.
	gs.reapIdleWorkers()

	gs.mu.RLock()
	_, stillInSessions := gs.sessions[s.ConvKey]
	_, stillInTenants := gs.tenants[s.TenantKey]
	gs.mu.RUnlock()
	if stillInSessions || stillInTenants || !s.evictedFromPool.Load() {
		t.Fatalf("expected reaper to evict session after async close completed (inSessions=%v inTenants=%v evicted=%v)",
			stillInSessions, stillInTenants, s.evictedFromPool.Load())
	}
	if eng.IsAlive() {
		t.Fatal("expected reaper to idle-stop engine once async close drained and grace == 0")
	}
}

func TestV252_P03_QueuedAsyncCloseNeverKillsResumedSession(t *testing.T) {
	t.Run("waitClosingSid_serializes_s2_resume_after_s1_async_close", func(t *testing.T) {
		eng := newV252P03TestEngine()
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		var closeGateOnce sync.Once
		releaseClose := func() { closeGateOnce.Do(func() { close(eng.closeGate) }) }
		defer func() {
			releaseClose()
			gs.Close()
		}()

		sid := "00000000-0000-4000-8000-000000252010"
		s1 := NewAcpProjectSession("sid:v252-p03-ser:u:1", t.TempDir(), "sys")
		s1.SessionID = sid
		s1.engineGen = eng.CurrentGen()
		s1.MessageCount = 3
		s1.ModelID = "gemini-4-hydrogen"
		gs.bindSessionDeps(s1)

		gs.mu.Lock()
		gs.sessions[s1.ConvKey] = s1
		gs.mu.Unlock()

		if !s1.HibernateWorkerAsync("lru_cap_1", false, gs.enqueueEvictCloseForSession(s1)) {
			t.Fatal("expected s1.HibernateWorkerAsync to succeed")
		}
		select {
		case <-eng.closeStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for s1 CloseSession to start")
		}

		// Simulate a fresh s2 restored for the same sid (s2.asyncClosingDone == nil).
		s2 := NewAcpProjectSession("sid:v252-p03-ser-s2:u:1", t.TempDir(), "sys")
		s2.HibernatedSessionID = sid
		s2.MessageCount = 3
		s2.ModelID = "gemini-4-hydrogen"
		gs.bindSessionDeps(s2)
		gs.mu.Lock()
		gs.sessions[s2.ConvKey] = s2
		gs.mu.Unlock()

		resumeErrCh := make(chan error, 1)
		go func() {
			resumeErrCh <- s2.reloadHibernatedSession(sid, nil, "medium")
		}()

		// s2 MUST wait on waitClosingSid while s1's CloseSession(sid) is still blocked.
		time.Sleep(80 * time.Millisecond)
		if got := eng.resumeCalls.Load(); got != 0 {
			t.Fatalf("s2 invoked session/resume while s1 CloseSession(sid) was still in flight (resumeCalls=%d)", got)
		}

		releaseClose()

		select {
		case err := <-resumeErrCh:
			if err != nil {
				t.Fatalf("expected s2.reloadHibernatedSession to succeed after s1 close finished, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for s2.reloadHibernatedSession")
		}

		events := eng.eventsSnapshot()
		closeEndIdx, resumeBeginIdx := -1, -1
		for i, ev := range events {
			if ev == "close_end:"+sid && closeEndIdx < 0 {
				closeEndIdx = i
			}
			if ev == "resume_begin:"+sid && resumeBeginIdx < 0 {
				resumeBeginIdx = i
			}
		}
		if closeEndIdx < 0 || resumeBeginIdx < 0 || closeEndIdx >= resumeBeginIdx {
			t.Fatalf("expected close_end strictly before resume_begin, got events=%v", events)
		}
		s2.mu.Lock()
		gotSid := s2.SessionID
		s2.mu.Unlock()
		if gotSid != sid {
			t.Fatalf("expected s2.SessionID == %q, got %q", sid, gotSid)
		}
	})

	t.Run("late_queued_runClose_skips_CloseSession_when_s2_owns_sid", func(t *testing.T) {
		eng := newV252P03TestEngine()
		close(eng.closeGate)
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		defer gs.Close()

		sid := "00000000-0000-4000-8000-000000252011"
		s1 := NewAcpProjectSession("sid:v252-p03-late:u:1", t.TempDir(), "sys")
		s1.SessionID = sid
		s1.engineGen = eng.CurrentGen()
		s1.MessageCount = 3
		s1.ModelID = "gemini-4-hydrogen"
		gs.bindSessionDeps(s1)

		var capturedRunClose func()
		captureFn := func(_ acp.Engine, _ string, runClose func()) {
			capturedRunClose = runClose
		}
		if !s1.HibernateWorkerAsync("lru_cap_1", false, captureFn) {
			t.Fatal("expected s1.HibernateWorkerAsync to succeed")
		}
		if capturedRunClose == nil {
			t.Fatal("expected runClose callback to be captured")
		}

		// Fresh s2 is now in gs.sessions and actively owns sid.
		s2 := NewAcpProjectSession("sid:v252-p03-late:u:1", t.TempDir(), "sys")
		s2.SessionID = sid
		s2.engineGen = eng.CurrentGen()
		s2.MessageCount = 4
		s2.ModelID = "gemini-4-hydrogen"
		gs.bindSessionDeps(s2)

		gs.mu.Lock()
		gs.sessions[s2.ConvKey] = s2
		gs.mu.Unlock()

		// Now s1's delayed runClose executes. It MUST detect active s2 in gs.sessions and SKIP CloseSession!
		capturedRunClose()

		if got := eng.closeCalls.Load(); got != 0 {
			t.Fatalf("delayed s1 runClose MUST NOT call CloseSession against active s2 (closeCalls=%d)", got)
		}
		if got := eng.cancelCalls.Load(); got != 0 {
			t.Fatalf("delayed s1 runClose MUST NOT call CancelSession against active s2 (cancelCalls=%d)", got)
		}
		if got := eng.unregCalls.Load(); got != 0 {
			t.Fatalf("delayed s1 runClose MUST NOT call UnregisterSession against active s2 (unregCalls=%d)", got)
		}

		s1.mu.Lock()
		s1ClosingLeft := s1.isClosingOrAsyncLocked()
		s1.mu.Unlock()
		if s1ClosingLeft {
			t.Fatal("expected skipped runClose to still release s1.asyncClosingDone cleanly")
		}
	})

	t.Run("late_queued_runClose_skips_CloseSession_while_s2_is_mid_resume", func(t *testing.T) {
		eng := newV252P03TestEngine()
		close(eng.closeGate)
		eng.resumeStarted = make(chan struct{})
		eng.resumeGate = make(chan struct{})
		gs := NewGatewayServerWithDeps(eng, &StateStore{})
		var resumeGateOnce sync.Once
		releaseResume := func() { resumeGateOnce.Do(func() { close(eng.resumeGate) }) }
		defer func() {
			releaseResume()
			gs.Close()
		}()

		sid := "00000000-0000-4000-8000-000000252012"
		s1 := NewAcpProjectSession("sid:v252-p03-midres:u:1", t.TempDir(), "sys")
		s1.SessionID = sid
		s1.engineGen = eng.CurrentGen()
		s1.MessageCount = 3
		s1.ModelID = "gemini-4-hydrogen"
		gs.bindSessionDeps(s1)

		var capturedRunClose func()
		captureFn := func(_ acp.Engine, _ string, runClose func()) {
			capturedRunClose = runClose
		}
		if !s1.HibernateWorkerAsync("lru_cap_1", false, captureFn) {
			t.Fatal("expected s1.HibernateWorkerAsync to succeed")
		}

		s2 := NewAcpProjectSession("sid:v252-p03-midres:u:1", t.TempDir(), "sys")
		s2.HibernatedSessionID = sid
		s2.MessageCount = 3
		s2.ModelID = "gemini-4-hydrogen"
		gs.bindSessionDeps(s2)

		gs.mu.Lock()
		gs.sessions[s2.ConvKey] = s2
		gs.mu.Unlock()

		resumeErrCh := make(chan error, 1)
		go func() {
			resumeErrCh <- s2.reloadHibernatedSession(sid, nil, "medium")
		}()

		select {
		case <-eng.resumeStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for s2 session/resume RPC to start")
		}

		// Fire s1's delayed runClose while s2 is mid-session/resume (before s2.SessionID is set).
		capturedRunClose()

		if got := eng.closeCalls.Load(); got != 0 {
			t.Fatalf("delayed s1 runClose MUST NOT call CloseSession while s2 is resuming sid (closeCalls=%d)", got)
		}
		if got := eng.cancelCalls.Load(); got != 0 {
			t.Fatalf("delayed s1 runClose MUST NOT call CancelSession while s2 is resuming sid (cancelCalls=%d)", got)
		}

		releaseResume()
		select {
		case err := <-resumeErrCh:
			if err != nil {
				t.Fatalf("expected s2.reloadHibernatedSession to finish cleanly, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for s2.reloadHibernatedSession")
		}
	})
}

func TestV252_P03_ClosingSidWaitRespectsContextCancel(t *testing.T) {
	eng := newV252P03TestEngine()
	gs := NewGatewayServerWithDeps(eng, &StateStore{})
	var closeGateOnce sync.Once
	releaseClose := func() { closeGateOnce.Do(func() { close(eng.closeGate) }) }
	defer func() {
		releaseClose()
		gs.Close()
	}()

	sid := "00000000-0000-4000-8000-000000252020"
	started := make(chan struct{})
	gs.enqueueEvictClose(eng, sid, func() {
		close(started)
		<-eng.closeGate
	})
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for enqueued close task to start")
	}

	// 1. In-flight wait returns immediately when ctx is canceled (does NOT wait 5s).
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(25 * time.Millisecond)
		cancel()
	}()
	t0 := time.Now()
	err := gs.waitClosingSid(ctx, sid, 5*time.Second)
	elapsed := time.Since(t0)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from waitClosingSid, got %v", err)
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("waitClosingSid did not return promptly on ctx cancel (took %v)", elapsed)
	}

	// 2. Already-canceled context returns immediately.
	t1 := time.Now()
	err = gs.waitClosingSid(ctx, sid, 5*time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected immediate context.Canceled for pre-canceled ctx, got %v", err)
	}
	if time.Since(t1) >= 100*time.Millisecond {
		t.Fatalf("pre-canceled waitClosingSid took too long: %v", time.Since(t1))
	}

	// 3. ensureBooted / reloadHibernatedSession honors admitCtx cancel and preserves HibernatedSessionID.
	s2 := NewAcpProjectSession("sid:v252-p03-cancel:u:1", t.TempDir(), "sys")
	s2.HibernatedSessionID = sid
	s2.MessageCount = 3
	s2.ModelID = "gemini-4-hydrogen"
	gs.bindSessionDeps(s2)

	ctx2, cancel2 := context.WithCancel(context.Background())
	s2.setAdmitContext(ctx2)
	go func() {
		time.Sleep(25 * time.Millisecond)
		cancel2()
	}()
	t2 := time.Now()
	bootErr := s2.ensureBooted(nil, "medium")
	if !errors.Is(bootErr, context.Canceled) {
		t.Fatalf("expected ensureBooted to return context.Canceled, got %v", bootErr)
	}
	if time.Since(t2) >= 500*time.Millisecond {
		t.Fatalf("ensureBooted took too long after ctx cancel: %v", time.Since(t2))
	}
	if eng.resumeCalls.Load() != 0 {
		t.Fatalf("expected 0 session/resume calls on canceled wait, got %d", eng.resumeCalls.Load())
	}
	s2.mu.Lock()
	hibLeft := s2.HibernatedSessionID
	s2.mu.Unlock()
	if hibLeft != sid {
		t.Fatalf("expected canceled ensureBooted to preserve HibernatedSessionID=%q, got %q", sid, hibLeft)
	}
}
