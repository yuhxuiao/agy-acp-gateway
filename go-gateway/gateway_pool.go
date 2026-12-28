package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agy-acp-gateway-go/internal/acp"
	gwcfg "agy-acp-gateway-go/internal/config"
	"agy-acp-gateway-go/internal/session"
	gwstore "agy-acp-gateway-go/internal/store"
)

var strictLowerUUIDRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

type sessionWarnHookKey struct{}
type httpReqStartKey struct{}
type reqFingerprintKey struct{}
type firstUserFpKey struct{}
type toolCatalogFpKey struct{}

func withRequestFingerprint(ctx context.Context, fp string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fp == "" {
		return ctx
	}
	return context.WithValue(ctx, reqFingerprintKey{}, fp)
}

func requestFingerprintFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	fp, _ := ctx.Value(reqFingerprintKey{}).(string)
	return fp
}

func withFirstUserFingerprint(ctx context.Context, fp string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fp == "" {
		return ctx
	}
	return context.WithValue(ctx, firstUserFpKey{}, fp)
}

func firstUserFingerprintFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	fp, _ := ctx.Value(firstUserFpKey{}).(string)
	return fp
}

func withToolCatalogFp(ctx context.Context, fp string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fp == "" {
		return ctx
	}
	return context.WithValue(ctx, toolCatalogFpKey{}, fp)
}

func toolCatalogFpFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	fp, _ := ctx.Value(toolCatalogFpKey{}).(string)
	return fp
}

func withHttpRequestStart(r *http.Request, t time.Time) *http.Request {
	if r == nil || t.IsZero() {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), httpReqStartKey{}, t))
}

func httpRequestStartFromContext(ctx context.Context) (time.Time, bool) {
	if ctx == nil {
		return time.Time{}, false
	}
	t, ok := ctx.Value(httpReqStartKey{}).(time.Time)
	return t, ok && !t.IsZero()
}

func withSessionWarnHook(r *http.Request, fn func(string)) *http.Request {
	if r == nil || fn == nil {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), sessionWarnHookKey{}, fn))
}

func notifySessionWarn(ctx context.Context, s *AcpProjectSession) {
	if ctx == nil || s == nil {
		return
	}
	fn, ok := ctx.Value(sessionWarnHookKey{}).(func(string))
	if !ok || fn == nil {
		return
	}
	s.mu.Lock()
	warn := s.LastCacheWarning
	s.mu.Unlock()
	if warn != "" {
		fn(warn)
	}
}

var _ prometheusSessionGaugeProvider = (*GatewayServer)(nil)

type sessionGaugeContrib struct {
	live   int32
	hib    int32
	parked int32
	capFb  int32
}

type sessionGaugeEntry struct {
	contrib sessionGaugeContrib
	seq     uint64
}

type activeReqFpEntry struct {
	token uint64
	fn    func() string
}

type sessionSnapEntry struct {
	key  string
	sess *AcpProjectSession
}

func computeSessionGaugeContribLocked(s *AcpProjectSession) sessionGaugeContrib {
	var c sessionGaugeContrib
	if s == nil {
		return c
	}
	if s.SessionID != "" {
		c.live = 1
	} else if s.HibernatedSessionID != "" {
		c.hib = 1
	}
	c.parked = int32(len(s.ParkedCalls))
	if s.capacityFallbackSid != "" && s.capacityFallbackSid == s.SessionID && s.capacityFallbackTier != "" {
		c.capFb = 1
	}
	return c
}

type GatewayServer struct {
	Engine                      acp.Engine
	Store                       gwstore.SessionStore
	stopReaper                  chan struct{}
	reaperDone                  chan struct{}
	closeOnce                   sync.Once
	workerAdmitMu               sync.Mutex
	activeProbeWorkers          atomic.Int32
	mu                          sync.RWMutex
	sessions                    map[string]*AcpProjectSession
	tenants                     map[string]*AcpProjectSession
	cleaningSids                map[string]bool
	cleanupRunning              atomic.Bool
	cleanupMu                   sync.Mutex
	cleanupClosed               bool
	cleanupWg                   sync.WaitGroup
	reqCounter                  atomic.Int64
	lastConvCleanupUnix         atomic.Int64
	lastAcpLogCleanupUnix       atomic.Int64
	lastDbCompactUnix           atomic.Int64
	lastWalCheckpointUnix       atomic.Int64
	primaryDisabledDiskClean    atomic.Bool
	engineIdleSinceNs           atomic.Int64
	shuttingDown                atomic.Bool
	liveWorkersCount            atomic.Int64
	hibernatedCount             atomic.Int64
	parkedCallsCount            atomic.Int64
	capacityFallbackActiveCount atomic.Int64
	gaugeMu                     sync.Mutex
	gaugeBySess                 map[*AcpProjectSession]sessionGaugeEntry
	activeReqFpMu               sync.Mutex
	activeReqFpSeq              atomic.Uint64
	activeReqFpByS              map[*AcpProjectSession]activeReqFpEntry
	evictCloseMu                sync.Mutex
	evictCloseCh                chan evictCloseTask
	evictCloseStarted           bool
	evictCloseClosed            bool
	evictCloseWg                sync.WaitGroup
	evictCloseTimeoutOverride   time.Duration
	closingSidsMu               sync.Mutex
	closingSids                 map[string]*closingSidEntry
}

type closingSidEntry struct {
	done chan struct{}
	refs int
}

const (
	evictCloseWorkerCount = 4
	evictCloseQueueCap    = 64
	evictCloseTaskTimeout = 10 * time.Second
)

type evictCloseTask struct {
	sess           *AcpProjectSession
	eng            acp.Engine
	sid            string
	runClose       func()
	releaseClosing func()
}

// registerClosingSid records an in-flight async CloseSession barrier for sid and returns a
// sync.Once-guarded release callback. closingSidsMu is strictly a leaf lock.
func (gs *GatewayServer) registerClosingSid(sid string) func() {
	if gs == nil || sid == "" {
		return func() {}
	}
	gs.closingSidsMu.Lock()
	if gs.closingSids == nil {
		gs.closingSids = make(map[string]*closingSidEntry)
	}
	entry := gs.closingSids[sid]
	if entry == nil {
		entry = &closingSidEntry{done: make(chan struct{}), refs: 1}
		gs.closingSids[sid] = entry
	} else {
		entry.refs++
	}
	gs.closingSidsMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			gs.closingSidsMu.Lock()
			if cur, ok := gs.closingSids[sid]; ok && cur == entry {
				cur.refs--
				if cur.refs <= 0 {
					delete(gs.closingSids, sid)
					close(cur.done)
				}
			}
			gs.closingSidsMu.Unlock()
		})
	}
}

func (gs *GatewayServer) hasClosingSids() bool {
	if gs == nil {
		return false
	}
	gs.closingSidsMu.Lock()
	n := len(gs.closingSids)
	gs.closingSidsMu.Unlock()
	return n > 0
}

// waitClosingSid waits for any in-flight async CloseSession(sid) to finish, bounded by both
// ctx.Done() and maxWait so it can never deadlock.
func (gs *GatewayServer) waitClosingSid(ctx context.Context, sid string, maxWait time.Duration) error {
	if gs == nil || sid == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	gs.closingSidsMu.Lock()
	var ch chan struct{}
	if entry := gs.closingSids[sid]; entry != nil {
		ch = entry.done
	}
	gs.closingSidsMu.Unlock()
	if ch == nil || maxWait <= 0 {
		return nil
	}
	t := time.NewTimer(maxWait)
	defer t.Stop()
	for ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			return nil
		}
		gs.closingSidsMu.Lock()
		var next chan struct{}
		if entry := gs.closingSids[sid]; entry != nil {
			next = entry.done
		}
		gs.closingSidsMu.Unlock()
		if next == ch {
			return nil
		}
		ch = next
	}
	return nil
}

// isSessionIDActive reports whether any live or actively resuming session in gs.sessions owns sid.
// Lock order: gs.mu.RLock() -> s.mu.Lock() (standard order, never inverted).
func (gs *GatewayServer) isSessionIDActive(sid string) bool {
	if gs == nil || sid == "" {
		return false
	}
	gs.mu.RLock()
	defer gs.mu.RUnlock()
	for _, s := range gs.sessions {
		if s == nil {
			continue
		}
		s.mu.Lock()
		active := s.SessionID == sid || s.resumingSid == sid
		s.mu.Unlock()
		if active {
			return true
		}
	}
	return false
}

func (gs *GatewayServer) startEvictCloseWorkers() {
	if gs == nil {
		return
	}
	gs.evictCloseMu.Lock()
	if gs.evictCloseClosed || gs.evictCloseStarted {
		gs.evictCloseMu.Unlock()
		return
	}
	if gs.evictCloseCh == nil {
		gs.evictCloseCh = make(chan evictCloseTask, evictCloseQueueCap)
	}
	ch := gs.evictCloseCh
	gs.evictCloseStarted = true
	gs.evictCloseWg.Add(evictCloseWorkerCount)
	gs.evictCloseMu.Unlock()

	for i := 0; i < evictCloseWorkerCount; i++ {
		go func() {
			defer gs.evictCloseWg.Done()
			for task := range ch {
				gs.runEvictCloseWithTimeout(task.sess, task.eng, task.sid, task.runClose, task.releaseClosing)
			}
		}()
	}
}

func (gs *GatewayServer) stopEvictCloseWorkers() {
	if gs == nil {
		return
	}
	gs.evictCloseMu.Lock()
	if !gs.evictCloseClosed {
		gs.evictCloseClosed = true
		if gs.evictCloseCh != nil {
			close(gs.evictCloseCh)
		}
	}
	gs.evictCloseMu.Unlock()
	gs.evictCloseWg.Wait()
}

func (gs *GatewayServer) evictCloseTimeout() time.Duration {
	if gs != nil && gs.evictCloseTimeoutOverride > 0 {
		return gs.evictCloseTimeoutOverride
	}
	return evictCloseTaskTimeout
}

func (gs *GatewayServer) runEvictCloseWithTimeout(sess *AcpProjectSession, eng acp.Engine, sid string, runClose func(), releaseClosing func()) {
	if releaseClosing != nil {
		defer releaseClosing()
	}
	if runClose == nil {
		return
	}
	timeout := gs.evictCloseTimeout()
	if timeout <= 0 {
		runClose()
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		runClose()
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		var finishAsync func()
		liveNow := false
		if sess != nil && sid != "" {
			sess.mu.Lock()
			if sess.SessionID == sid || sess.resumingSid == sid {
				liveNow = true
			}
			if sess.asyncClosingSid == sid && sess.asyncClosingFinish != nil {
				finishAsync = sess.asyncClosingFinish
			}
			sess.mu.Unlock()
		}
		if gs != nil && sid != "" {
			gs.mu.RLock()
			cands := make([]*AcpProjectSession, 0, len(gs.sessions))
			for _, s := range gs.sessions {
				if s != nil && s != sess {
					cands = append(cands, s)
				}
			}
			gs.mu.RUnlock()
			for _, s := range cands {
				s.mu.Lock()
				if s.SessionID == sid || s.resumingSid == sid {
					liveNow = true
				}
				if finishAsync == nil && s.asyncClosingSid == sid && s.asyncClosingFinish != nil {
					finishAsync = s.asyncClosingFinish
				}
				s.mu.Unlock()
			}
		}
		if eng != nil && sid != "" && !liveNow {
			eng.UnregisterSession(sid)
		}
		if releaseClosing != nil {
			releaseClosing()
		}
		if finishAsync != nil {
			finishAsync()
		}
		LogEvent("ACP_CLOSE_TIMEOUT", "Async victim close exceeded bounded timeout; unregistered session", map[string]any{
			"sessionId":  sid,
			"timeoutMs":  timeout.Milliseconds(),
			"liveInPool": liveNow,
		})
	}
}

func (gs *GatewayServer) enqueueEvictCloseForSession(sess *AcpProjectSession) func(eng acp.Engine, sid string, runClose func()) {
	return func(eng acp.Engine, sid string, runClose func()) {
		gs.enqueueEvictCloseTask(sess, eng, sid, runClose)
	}
}

func (gs *GatewayServer) enqueueEvictClose(eng acp.Engine, sid string, runClose func()) {
	gs.enqueueEvictCloseTask(nil, eng, sid, runClose)
}

func (gs *GatewayServer) enqueueEvictCloseTask(sess *AcpProjectSession, eng acp.Engine, sid string, runClose func()) {
	if runClose == nil {
		return
	}
	if sess != nil && gs != nil {
		sess.setGatewayPoolIfNil(gs)
	}
	releaseClosing := gs.registerClosingSid(sid)
	if gs == nil || gs.IsShuttingDown() {
		gs.runEvictCloseWithTimeout(sess, eng, sid, runClose, releaseClosing)
		return
	}
	gs.evictCloseMu.Lock()
	ch := gs.evictCloseCh
	closed := gs.evictCloseClosed
	started := gs.evictCloseStarted
	if ch == nil || closed || !started {
		gs.evictCloseMu.Unlock()
		gs.runEvictCloseWithTimeout(sess, eng, sid, runClose, releaseClosing)
		return
	}
	select {
	case ch <- evictCloseTask{sess: sess, eng: eng, sid: sid, runClose: runClose, releaseClosing: releaseClosing}:
		gs.evictCloseMu.Unlock()
		return
	default:
		// Backpressure safety: queue is full, fall back to synchronous close so sessions never leak unboundedly.
		gs.evictCloseMu.Unlock()
		gs.runEvictCloseWithTimeout(sess, eng, sid, runClose, releaseClosing)
		return
	}
}

func (gs *GatewayServer) pruneStoreCommittedKey(convKey string) {
	if gs == nil || convKey == "" {
		return
	}
	if stateSt, ok := gs.stateStore(); ok {
		stateSt.PruneCommittedSessionKey(convKey)
		return
	}
	if pruner, ok := gs.store().(interface{ PruneCommittedSessionKey(string) }); ok && pruner != nil {
		pruner.PruneCommittedSessionKey(convKey)
	}
}

// AtomicSessionGauges returns O(1) lock-free Prometheus session gauges without acquiring gs.mu or s.mu.
func (gs *GatewayServer) AtomicSessionGauges() PrometheusSessionGauges {
	if gs == nil {
		return PrometheusSessionGauges{}
	}
	live := gs.liveWorkersCount.Load()
	hib := gs.hibernatedCount.Load()
	parked := gs.parkedCallsCount.Load()
	capFb := gs.capacityFallbackActiveCount.Load()
	if live < 0 {
		live = 0
	}
	if hib < 0 {
		hib = 0
	}
	if parked < 0 {
		parked = 0
	}
	if capFb < 0 {
		capFb = 0
	}
	return PrometheusSessionGauges{
		LiveWorkers:            int(live),
		HibernatedSessions:     int(hib),
		ParkedCalls:            int(parked),
		CapacityFallbackActive: int(capFb),
	}
}

func (gs *GatewayServer) applySessionGaugeContrib(s *AcpProjectSession, next sessionGaugeContrib, seq uint64) {
	if gs == nil || s == nil {
		return
	}
	gs.gaugeMu.Lock()
	if s.evictedFromPool.Load() {
		gs.gaugeMu.Unlock()
		return
	}
	if gs.gaugeBySess == nil {
		gs.gaugeBySess = make(map[*AcpProjectSession]sessionGaugeEntry)
	}
	prev, exists := gs.gaugeBySess[s]
	if exists && seq < prev.seq {
		gs.gaugeMu.Unlock()
		return
	}
	if exists && prev.contrib == next {
		if seq > prev.seq {
			gs.gaugeBySess[s] = sessionGaugeEntry{contrib: next, seq: seq}
		}
		gs.gaugeMu.Unlock()
		return
	}
	gs.gaugeBySess[s] = sessionGaugeEntry{contrib: next, seq: seq}
	if d := int64(next.live - prev.contrib.live); d != 0 {
		gs.liveWorkersCount.Add(d)
	}
	if d := int64(next.hib - prev.contrib.hib); d != 0 {
		gs.hibernatedCount.Add(d)
	}
	if d := int64(next.parked - prev.contrib.parked); d != 0 {
		gs.parkedCallsCount.Add(d)
	}
	if d := int64(next.capFb - prev.contrib.capFb); d != 0 {
		gs.capacityFallbackActiveCount.Add(d)
	}
	gs.gaugeMu.Unlock()
}

func (gs *GatewayServer) syncSessionGauge(s *AcpProjectSession) {
	if gs == nil || s == nil {
		return
	}
	s.mu.Lock()
	next, seq := s.captureGaugeContribLocked()
	s.mu.Unlock()
	gs.applySessionGaugeContrib(s, next, seq)
}

func (gs *GatewayServer) removeSessionGauge(s *AcpProjectSession) {
	if gs == nil || s == nil {
		return
	}
	gs.gaugeMu.Lock()
	prev, ok := gs.gaugeBySess[s]
	if ok {
		delete(gs.gaugeBySess, s)
		if prev.contrib.live != 0 {
			gs.liveWorkersCount.Add(-int64(prev.contrib.live))
		}
		if prev.contrib.hib != 0 {
			gs.hibernatedCount.Add(-int64(prev.contrib.hib))
		}
		if prev.contrib.parked != 0 {
			gs.parkedCallsCount.Add(-int64(prev.contrib.parked))
		}
		if prev.contrib.capFb != 0 {
			gs.capacityFallbackActiveCount.Add(-int64(prev.contrib.capFb))
		}
	}
	gs.gaugeMu.Unlock()
}

// reconcileSessionGauges refreshes atomic gauges from the current session map without nesting gs.mu -> s.mu.
func (gs *GatewayServer) reconcileSessionGauges() {
	if gs == nil {
		return
	}
	gs.mu.RLock()
	snap := make([]*AcpProjectSession, 0, len(gs.sessions))
	for _, s := range gs.sessions {
		if s != nil {
			snap = append(snap, s)
		}
	}
	gs.mu.RUnlock()

	for _, s := range snap {
		s.mu.Lock()
		c, seq := s.captureGaugeContribLocked()
		s.mu.Unlock()
		gs.applySessionGaugeContrib(s, c, seq)
	}

	// Lock order strictly follows gs.mu -> gs.gaugeMu (never acquiring s.mu).
	gs.mu.RLock()
	gs.gaugeMu.Lock()
	for s, prev := range gs.gaugeBySess {
		if s == nil || s.evictedFromPool.Load() || gs.sessions[s.ConvKey] != s {
			delete(gs.gaugeBySess, s)
			if prev.contrib.live != 0 {
				gs.liveWorkersCount.Add(-int64(prev.contrib.live))
			}
			if prev.contrib.hib != 0 {
				gs.hibernatedCount.Add(-int64(prev.contrib.hib))
			}
			if prev.contrib.parked != 0 {
				gs.parkedCallsCount.Add(-int64(prev.contrib.parked))
			}
			if prev.contrib.capFb != 0 {
				gs.capacityFallbackActiveCount.Add(-int64(prev.contrib.capFb))
			}
		}
	}
	gs.gaugeMu.Unlock()
	gs.mu.RUnlock()
}

func (gs *GatewayServer) setActiveReqFpFn(s *AcpProjectSession, fn func() string) uint64 {
	if gs == nil || s == nil || fn == nil {
		return 0
	}
	tok := gs.activeReqFpSeq.Add(1)
	gs.activeReqFpMu.Lock()
	if gs.activeReqFpByS == nil {
		gs.activeReqFpByS = make(map[*AcpProjectSession]activeReqFpEntry)
	}
	gs.activeReqFpByS[s] = activeReqFpEntry{token: tok, fn: fn}
	gs.activeReqFpMu.Unlock()
	return tok
}

func (gs *GatewayServer) getActiveReqFpEntry(s *AcpProjectSession) (uint64, func() string) {
	if gs == nil || s == nil {
		return 0, nil
	}
	gs.activeReqFpMu.Lock()
	ent := gs.activeReqFpByS[s]
	gs.activeReqFpMu.Unlock()
	return ent.token, ent.fn
}

func (gs *GatewayServer) activeReqFpTokenMatches(s *AcpProjectSession, token uint64) bool {
	if gs == nil || s == nil || token == 0 {
		return false
	}
	gs.activeReqFpMu.Lock()
	ent := gs.activeReqFpByS[s]
	gs.activeReqFpMu.Unlock()
	return ent.token == token
}

func (gs *GatewayServer) clearActiveReqFpFn(s *AcpProjectSession, token uint64) {
	if gs == nil || s == nil || token == 0 {
		return
	}
	gs.activeReqFpMu.Lock()
	if ent, ok := gs.activeReqFpByS[s]; ok && ent.token == token {
		delete(gs.activeReqFpByS, s)
	}
	gs.activeReqFpMu.Unlock()
}

// IsShuttingDown reports whether BeginShutdown has been triggered.
func (gs *GatewayServer) IsShuttingDown() bool {
	return gs != nil && gs.shuttingDown.Load()
}

// BeginShutdown marks the server as shutting down (causing new non-health HTTP requests to receive 503)
// and immediately unblocks idle HotParked MCP tools/call handlers (!s.IsBusy && s.activeTurn == nil)
// so http.Server.Shutdown drains cleanly in milliseconds without disturbing active streaming SSE turns.
func (gs *GatewayServer) BeginShutdown() int {
	if gs == nil {
		return 0
	}
	gs.shuttingDown.Store(true)
	eng := gs.engine()

	gs.mu.RLock()
	targets := make([]*AcpProjectSession, 0, len(gs.sessions))
	for _, s := range gs.sessions {
		if s != nil {
			targets = append(targets, s)
		}
	}
	gs.mu.RUnlock()

	unblocked := 0
	for _, s := range targets {
		var cancelSid string
		var cancelPrompt context.CancelFunc
		var shouldPersist bool
		var pendingResultChans []chan map[string]any

		s.mu.Lock()
		// Never disturb an active streaming SSE turn or claimed in-flight request.
		if s.IsBusy || s.activeTurn != nil || s.turnClaimed {
			s.mu.Unlock()
			continue
		}
		hasParked := len(s.ParkedCalls) > 0 || len(s.RelayedCalls) > 0 || len(s.PendingSiblingCalls) > 0
		if !hasParked {
			s.mu.Unlock()
			continue
		}
		sid := s.SessionID
		keepResume := sid != "" && s.MessageCount > 0 && !strings.HasPrefix(s.ConvKey, "util:")
		if keepResume {
			s.recordHibernatedParkedCallsLocked()
		}
		// Detach pending MCP ResultChans under s.mu, and push shutdown errors ONLY AFTER
		// eng.CancelSession(cancelSid) so agy --worker cannot trigger ghost follow-up steps during shutdown.
		seenChan := make(map[chan map[string]any]bool, len(s.ParkedCalls)+len(s.RelayedCalls)+len(s.PendingSiblingCalls))
		collectChan := func(ch chan map[string]any) {
			if ch != nil && !seenChan[ch] {
				seenChan[ch] = true
				pendingResultChans = append(pendingResultChans, ch)
			}
		}
		for k, p := range s.ParkedCalls {
			if p != nil {
				collectChan(p.ResultChan)
			}
			delete(s.ParkedCalls, k)
		}
		for k, p := range s.RelayedCalls {
			if p != nil {
				collectChan(p.ResultChan)
			}
			delete(s.RelayedCalls, k)
		}
		for _, sib := range s.PendingSiblingCalls {
			if sib != nil {
				collectChan(sib.ResultChan)
			}
		}
		s.LastDeliveredCallIDs = nil
		s.PendingSiblingCalls = nil
		s.abortedSiblingCalls = nil
		s.ParkedSince = time.Time{}
		cancelPrompt = s.promptCancel
		if cancelPrompt != nil {
			s.promptGen++
		}
		s.promptCancel = nil
		s.promptLastActivityNs = nil
		s.promptStart = time.Time{}
		if sid != "" {
			cancelSid = sid
			hibSid := ""
			if keepResume {
				hibSid = sid
			}
			s.demoteToHibernatedLocked(hibSid)
			shouldPersist = true
		} else {
			s.syncPhaseLocked()
		}
		s.mu.Unlock()

		unblocked++
		if cancelPrompt != nil {
			cancelPrompt()
		}
		if cancelSid != "" && eng != nil {
			eng.CancelSession(cancelSid)
		}
		errMsg := mcpToolError("Gateway is shutting down; session hibernated.")
		for _, ch := range pendingResultChans {
			select {
			case ch <- errMsg:
			default:
			}
		}
		if shouldPersist {
			s.persistSessionAsync()
		}
		gs.syncSessionGauge(s)
	}
	return unblocked
}

func (gs *GatewayServer) engine() acp.Engine {
	if gs != nil && gs.Engine != nil {
		return gs.Engine
	}
	return GlobalEngine
}

func (gs *GatewayServer) store() gwstore.SessionStore {
	if gs != nil && gs.Store != nil {
		return gs.Store
	}
	return GlobalStore
}

// BorrowReadOnlySessionDB borrows an already-open persistent read-only SQLite handle for sid
// while holding s.roDBMu.RLock() so closeReadOnlyDB()/CloseIdleReadOnlyDB() serialize cleanly.
// When s.roDB is nil (idle session), it returns (nil, noop) WITHOUT re-opening a handle.
func (gs *GatewayServer) BorrowReadOnlySessionDB(sid string) (*sql.DB, func()) {
	noop := func() {}
	if gs == nil || sid == "" {
		return nil, noop
	}
	gs.mu.RLock()
	cands := make([]*AcpProjectSession, 0, len(gs.sessions))
	for _, s := range gs.sessions {
		if s != nil {
			cands = append(cands, s)
		}
	}
	gs.mu.RUnlock()
	for _, s := range cands {
		s.mu.Lock()
		match := strings.EqualFold(s.SessionID, sid)
		s.mu.Unlock()
		if !match {
			continue
		}
		s.roDBMu.RLock()
		if s.roDB != nil && strings.EqualFold(s.roDBSid, sid) {
			return s.roDB, s.roDBMu.RUnlock
		}
		s.roDBMu.RUnlock()
	}
	return nil, noop
}

// LookupReadOnlySessionDB is deprecated (W2-A-02): returning an unguarded *sql.DB races with
// closeReadOnlyDB()/CloseIdleReadOnlyDB(). Callers must use BorrowReadOnlySessionDB with
// SyncUsageStepsFromDirWithRODBBorrow. Returns nil so legacy callers safely fall back to
// temporary read-only handles without racing or re-opening idle session handles.
func (gs *GatewayServer) LookupReadOnlySessionDB(sid string) *sql.DB {
	return nil
}

func (gs *GatewayServer) stateStore() (*StateStore, bool) {
	st, ok := gs.store().(*StateStore)
	return st, ok && st != nil
}

func (gs *GatewayServer) bindSessionDeps(s *AcpProjectSession) {
	if gs == nil || s == nil {
		return
	}
	s.mu.Lock()
	s.pool = gs
	s.onBeforeSpawn = gs.reserveWorkerSlot
	s.onGaugeChange = gs.applySessionGaugeContrib
	s.hasLastGaugeContrib = false
	if s.Engine == nil && gs.Engine != nil {
		s.Engine = gs.Engine
	}
	if s.Store == nil && gs.Store != nil {
		s.Store = gs.Store
	}
	s.mu.Unlock()
}

var activeGatewayPool atomic.Pointer[GatewayServer]

func reserveGlobalProbeWorkerSlot(s *AcpProjectSession) (func(), error) {
	gs := activeGatewayPool.Load()
	if gs == nil {
		return func() {}, nil
	}
	return gs.reserveProbeWorkerSlot(s)
}

func NewGatewayServer() *GatewayServer {
	return NewGatewayServerWithDeps(GlobalEngine, GlobalStore)
}

func NewGatewayServerWithDeps(eng acp.Engine, st gwstore.SessionStore) *GatewayServer {
	if st == nil {
		st = GlobalStore
	}
	if eng == nil {
		eng = GlobalEngine
	}
	if st == GlobalStore && !GlobalStore.IsReady() && GatewayStateDB != "" {
		GlobalStore.Init(GatewayStateDB)
	}
	gs := &GatewayServer{
		Engine:       eng,
		Store:        st,
		stopReaper:   make(chan struct{}),
		reaperDone:   make(chan struct{}),
		sessions:     make(map[string]*AcpProjectSession),
		tenants:      make(map[string]*AcpProjectSession),
		cleaningSids: make(map[string]bool),
		evictCloseCh: make(chan evictCloseTask, evictCloseQueueCap),
		closingSids:  make(map[string]*closingSidEntry),
	}
	gs.startEvictCloseWorkers()
	activeGatewayPool.Store(gs)
	if stateSt, ok := gs.stateStore(); ok {
		if restored := stateSt.RestoreDetachedSessions(gs); restored > 0 {
			LogEvent("STATE_STORE_RESTORE", fmt.Sprintf("Restored %d detached sessions from gateway.db", restored), map[string]any{
				"db": GatewayStateDB,
			})
		}
	}
	gs.reconcileSessionGauges()
	go func() {
		defer close(gs.reaperDone)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-gs.stopReaper:
				return
			case <-ticker.C:
				gs.reapIdleWorkers()
			}
		}
	}()
	return gs
}

func (gs *GatewayServer) Close() {
	activeGatewayPool.CompareAndSwap(gs, nil)
	gs.mu.RLock()
	var targets []*AcpProjectSession
	for _, s := range gs.sessions {
		if s != nil {
			targets = append(targets, s)
		}
	}
	gs.mu.RUnlock()
	for _, s := range targets {
		if s.HasDetachedTurn() {
			s.AbortDetachedTurn("server_close")
		}
	}
	gs.cleanupMu.Lock()
	gs.cleanupClosed = true
	gs.cleanupMu.Unlock()
	if gs.stopReaper != nil {
		gs.closeOnce.Do(func() { close(gs.stopReaper) })
		<-gs.reaperDone
	}
	gs.cleanupWg.Wait()
	gs.stopEvictCloseWorkers()
	gs.store().Flush()
}

func isNonPreemptiveSession(s *AcpProjectSession) bool {
	return s != nil && (s.isWafBisectProbe || strings.HasPrefix(s.ConvKey, "util:"))
}

func (gs *GatewayServer) countPoolWorkers() int {
	gs.mu.RLock()
	defer gs.mu.RUnlock()
	cnt := 0
	for _, s := range gs.sessions {
		s.mu.Lock()
		if s.isEngineSlotOccupiedLocked() {
			cnt++
		}
		s.mu.Unlock()
	}
	return cnt
}

func (gs *GatewayServer) countLiveWorkers() int {
	return gs.countPoolWorkers() + int(gs.activeProbeWorkers.Load())
}

func (gs *GatewayServer) countTotalLiveWorkers() int {
	return gs.countLiveWorkers()
}

func (gs *GatewayServer) hasBusyOrSpawningSessions() bool {
	if gs == nil {
		return false
	}
	if gs.activeProbeWorkers.Load() > 0 || gs.hasClosingSids() {
		return true
	}
	gs.mu.RLock()
	defer gs.mu.RUnlock()
	for _, s := range gs.sessions {
		s.mu.Lock()
		busy := s.SessionID != "" || s.spawning || s.IsBusy || s.turnClaimed || s.PromptInFlight || s.isClosingOrAsyncLocked()
		s.mu.Unlock()
		if busy {
			return true
		}
	}
	return false
}

// routingSessionKeyToExplicitIdent converts a router sticky sessionKey ("hdr:<id>", "pck:<id>",
// "meta:<id>", optionally with ":ag:<agent>") into the canonical "sid:<id>[:ag:<agent>]" prefix
// used by explicitConversationIdentity(s.ConvKey).
func routingSessionKeyToExplicitIdent(sessionKey string) string {
	sk := strings.TrimSpace(sessionKey)
	if sk == "" {
		return ""
	}
	if strings.HasPrefix(sk, "sid:") {
		if ident := explicitConversationIdentity(stripSlotSuffix(sk)); ident != "" {
			return ident
		}
		return stripSlotSuffix(sk)
	}
	var rest string
	switch {
	case strings.HasPrefix(sk, "hdr:"):
		rest = sk[4:]
	case strings.HasPrefix(sk, "pck:"):
		rest = sk[4:]
	case strings.HasPrefix(sk, "meta:"):
		rest = sk[5:]
	case strings.HasPrefix(sk, "usr:"):
		rest = sk[4:]
	default:
		return ""
	}
	agentID := ""
	if idx := strings.Index(rest, ":ag:"); idx >= 0 {
		agentID = strings.TrimSpace(rest[idx+4:])
		rest = rest[:idx]
	}
	rest = strings.TrimSpace(rest)
	if rest == "" {
		return ""
	}
	if strings.HasPrefix(rest, "{") {
		var parsed struct {
			SessionID string `json:"session_id"`
			AgentID   string `json:"agent_id"`
		}
		if json.Unmarshal([]byte(rest), &parsed) == nil {
			if sid := strings.TrimSpace(parsed.SessionID); sid != "" {
				rest = sid
			}
			if agentID == "" {
				agentID = strings.TrimSpace(parsed.AgentID)
			}
		}
	} else if m := userIDSessionUUIDRe.FindStringSubmatch(rest); len(m) > 1 {
		rest = m[1]
	}
	if agentID != "" {
		return "sid:" + rest + ":ag:" + agentID
	}
	return "sid:" + rest
}

// CancelParkedConversation forcefully hibernates/cancels any live parked or idle session belonging
// to sessionKey or owning any of callIDs. Used when MONITOR_TRIP_HOP re-routes an active conversation
// away from a tripped/red account so zombie ws_await_result relays cannot keep burning 80x quota.
func (gs *GatewayServer) CancelParkedConversation(sessionKey string, callIDs []string, reason string) int {
	if gs == nil || (strings.TrimSpace(sessionKey) == "" && len(callIDs) == 0) {
		return 0
	}
	if strings.TrimSpace(reason) == "" {
		reason = "monitor_trip_hop_cancel"
	}
	targetIdent := routingSessionKeyToExplicitIdent(sessionKey)
	callIDSet := make(map[string]bool, len(callIDs))
	for _, cid := range callIDs {
		if cid = strings.TrimSpace(cid); cid != "" {
			callIDSet[cid] = true
		}
	}

	gs.mu.RLock()
	candidates := make([]*AcpProjectSession, 0, len(gs.sessions))
	for _, s := range gs.sessions {
		if s != nil {
			candidates = append(candidates, s)
		}
	}
	gs.mu.RUnlock()

	var matched []*AcpProjectSession
	for _, s := range candidates {
		s.mu.Lock()
		live := s.SessionID != ""
		hasParked := len(s.ParkedCalls) > 0 || len(s.RelayedCalls) > 0 || len(s.PendingSiblingCalls) > 0
		isHit := false
		if live {
			for cid := range callIDSet {
				if _, ok := s.ParkedCalls[cid]; ok {
					isHit = true
					break
				}
				if _, ok := s.RelayedCalls[cid]; ok {
					isHit = true
					break
				}
			}
			if !isHit && len(callIDSet) > 0 {
				for _, deliv := range s.LastDeliveredCallIDs {
					if callIDSet[deliv] {
						isHit = true
						break
					}
				}
			}
			if !isHit && sessionKey != "" {
				stripped := stripSlotSuffix(s.ConvKey)
				if stripped == sessionKey || s.ConvKey == sessionKey {
					isHit = true
				} else if targetIdent != "" && explicitConversationIdentity(stripped) == targetIdent {
					isHit = true
				}
			}
		}
		shouldCancel := isHit && (hasParked || !s.IsBusy || s.detachedTurn != nil)
		s.mu.Unlock()
		if shouldCancel {
			matched = append(matched, s)
		}
	}

	cancelled := 0
	for _, s := range matched {
		if s.HibernateWorker(reason, true) {
			cancelled++
		}
		gs.syncSessionGauge(s)
	}
	if cancelled > 0 {
		LogEvent("MONITOR_TRIP_HOP_CANCELLED", "Cancelled orphaned parked session(s) on hopped-off account", map[string]any{
			"sessionKey": sessionKey,
			"cancelled":  cancelled,
			"reason":     reason,
		})
	}
	return cancelled
}

// CountOccupiedWorkerSlots returns the number of live engine slots that cannot currently
// be Pass-1 evicted (spawning, busy, hot-parked, or active probes). Used for slot-aware
// Turn-1 routing across multi-account workers without misclassifying evictable idle sessions.
func (gs *GatewayServer) CountOccupiedWorkerSlots() int {
	if gs == nil {
		return 0
	}
	gs.mu.RLock()
	cnt := 0
	for _, s := range gs.sessions {
		if s == nil {
			continue
		}
		s.mu.Lock()
		if s.isEngineSlotOccupiedLocked() && !s.canPass1EvictLocked() {
			cnt++
		}
		s.mu.Unlock()
	}
	gs.mu.RUnlock()
	return cnt + int(gs.activeProbeWorkers.Load())
}

// WorkerSlotCandidate describes an evictable (IDLE or PARKED) live worker on this gateway instance.
// BUSY/Spawning/Detached sessions are never returned as eviction candidates.
type WorkerSlotCandidate struct {
	ConvKey        string  `json:"convKey"`
	SessionID      string  `json:"sessionId,omitempty"`
	Status         string  `json:"status"` // "IDLE" or "PARKED"
	IdleSec        float64 `json:"idleSec"`
	ContextTokens  int     `json:"contextTokens"`
	ModelID        string  `json:"modelId,omitempty"`
	LruWeight      float64 `json:"lruWeight,omitempty"`
	LruScore       float64 `json:"lruScore"`
	Disposable     bool    `json:"disposable,omitempty"`
	IsUtil         bool    `json:"isUtil,omitempty"`
	ProtectedWarm  bool    `json:"protectedWarm,omitempty"`
	CacheWarm      bool    `json:"cacheWarm,omitempty"`
	ParkedToolName string  `json:"parkedToolName,omitempty"`
	ParkedLongExec bool    `json:"parkedLongExec,omitempty"`
	ParkedForSec   float64 `json:"parkedForSec,omitempty"`
	EvictTier      int     `json:"evictTier"`
	LastUsedMs     int64   `json:"lastUsedMs,omitempty"`
}

// WorkerSlotsSnapshot summarizes live/logical/hibernated session counts and ordered LRU candidates.
type WorkerSlotsSnapshot struct {
	InstanceID         string                `json:"instanceId"`
	LiveWorkers        int                   `json:"liveWorkers"`
	BusyWorkers        int                   `json:"busyWorkers"`
	IdleWorkers        int                   `json:"idleWorkers"`
	ParkedWorkers      int                   `json:"parkedWorkers"`
	MaxLiveWorkers     int                   `json:"maxLiveWorkers"`
	LogicalSessions    int                   `json:"logicalSessions"`
	HibernatedSessions int                   `json:"hibernatedSessions"`
	Candidates         []WorkerSlotCandidate `json:"candidates"`
}

// HibernateLRURequest configures a local or internal cross-account LRU hibernation request.
type HibernateLRURequest struct {
	Count         int      `json:"count"`
	IncludeParked bool     `json:"includeParked"`
	MinIdleSec    float64  `json:"minIdleSec"`
	MinParkedSec  float64  `json:"minParkedSec,omitempty"`
	ConvKeys      []string `json:"convKeys,omitempty"`
	Reason        string   `json:"reason"`
}

// HibernateLRUResponse reports how many sessions were hibernated and remaining live workers.
type HibernateLRUResponse struct {
	OK                   bool     `json:"ok"`
	Hibernated           int      `json:"hibernated"`
	HibernatedConvKeys   []string `json:"hibernatedConvKeys,omitempty"`
	RemainingLiveWorkers int      `json:"remainingLiveWorkers"`
}

const (
	elasticParkedHotProtectSec = 15.0
	elasticParkedRelayRaceSec  = 45.0
	elasticParkedSmallCtxMax   = 64000
	smallSubagentCtxMax        = 32000
	largeMainSessionCtxMin     = 100000
)

// computeWorkerEvictTier assigns a candidate to one of the 5 watermark-driven LRU tiers:
//   - T0: util:/Disposable (ForceRolloverNext / compactionPending) IDLE sessions
//   - T1: <32K IDLE sessions
//   - T2: PARKED sessions (eligibility gated by isElasticParkedOffloadEligible)
//   - T3: 32K..100K IDLE sessions (Carbon 4x protection via LruScore)
//   - T4: >=100K IDLE main sessions (evicted only under >=80% high pressure)
func computeWorkerEvictTier(cand WorkerSlotCandidate) int {
	if cand.Status == "PARKED" {
		return 2
	}
	if cand.IsUtil || cand.Disposable {
		return 0
	}
	if cand.ContextTokens < smallSubagentCtxMax {
		return 1
	}
	if cand.ContextTokens < largeMainSessionCtxMin {
		return 3
	}
	return 4
}

// isElasticParkedOffloadEligible reports whether a PARKED candidate can be offloaded cleanly
// while preserving 15s hot protection for fast tools:
//   - Normal/warn/burst pressure (allowHighCtx=false):
//     (a) long-exec tool (Bash/Agent/Task/...) parked >=15s with ctx <64K, or
//     (b) any tool parked >=45s (ahead of 55s ws_await_result relay) with ctx <64K.
//   - High cgroup pressure (>=80%, allowHighCtx=true):
//     also allows >=45s parked sessions with >=64K context.
func isElasticParkedOffloadEligible(cand WorkerSlotCandidate, allowHighCtx bool) bool {
	if cand.Status != "PARKED" {
		return false
	}
	parkedSec := cand.ParkedForSec
	if parkedSec <= 0 {
		parkedSec = cand.IdleSec
	}
	if parkedSec < elasticParkedHotProtectSec {
		return false
	}
	if cand.ParkedLongExec && cand.ContextTokens < elasticParkedSmallCtxMax {
		return true
	}
	if parkedSec >= elasticParkedRelayRaceSec {
		if allowHighCtx || cand.ContextTokens < elasticParkedSmallCtxMax {
			return true
		}
	}
	return false
}

func computeWorkerLruScore(isUtil, disposable, cacheWarm, protectedWarm bool, costScore, idleSec float64, isParked bool) float64 {
	if isParked {
		return 2e9 - idleSec
	}
	if isUtil {
		return -2e9 - idleSec
	}
	if disposable {
		return -1e9 - idleSec
	}
	if !cacheWarm {
		return -idleSec
	}
	if protectedWarm {
		return 1e9 + costScore - idleSec
	}
	return costScore - idleSec
}

// CollectWorkerSlots returns live worker counts, logical/hibernated session counts, and
// LRU-ordered IDLE/PARKED candidates (never including BUSY sessions).
func (gs *GatewayServer) CollectWorkerSlots(now time.Time) WorkerSlotsSnapshot {
	snap := WorkerSlotsSnapshot{
		InstanceID:     gwcfg.Current().InstanceID,
		MaxLiveWorkers: effectiveMaxLiveWorkers(),
		Candidates:     []WorkerSlotCandidate{},
	}
	if gs == nil {
		return snap
	}
	if now.IsZero() {
		now = time.Now()
	}
	gs.mu.RLock()
	for _, s := range gs.sessions {
		if s == nil {
			continue
		}
		snap.LogicalSessions++
		s.mu.Lock()
		occupied := s.isEngineSlotOccupiedLocked()
		if !occupied {
			if s.HibernatedSessionID != "" {
				snap.HibernatedSessions++
			}
			s.mu.Unlock()
			continue
		}
		snap.LiveWorkers++
		lastUsed := s.LastUsedAt
		idleSec := 0.0
		if !lastUsed.IsZero() {
			idleSec = now.Sub(lastUsed).Seconds()
			if idleSec < 0 {
				idleSec = 0
			}
		}
		ctxTok := s.LastCachedReadTokens
		if s.LastReportedContextUsed > ctxTok {
			ctxTok = s.LastReportedContextUsed
		}
		convKey := s.ConvKey
		sid := s.SessionID
		modelID := s.ModelID
		if s.canPass1EvictLocked() {
			snap.IdleWorkers++
			compPending := s.hasActiveCompactionPendingLocked(now)
			disposable := s.ForceRolloverNext || compPending
			s.mu.Unlock()

			isUtil := strings.HasPrefix(convKey, "util:")
			weight := GetModel(modelID).LruProtectionWeight()
			weightedTok := float64(ctxTok) * weight
			age := now.Sub(lastUsed)
			cacheWarm := !disposable && age < 300*time.Second
			protectedWarm := !disposable && cacheWarm && weightedTok >= 64000
			costScore := 0.0
			if cacheWarm {
				ageMin := age.Minutes()
				if ageMin < 1.0 {
					ageMin = 1.0
				}
				costScore = weightedTok / ageMin
			}
			score := computeWorkerLruScore(isUtil, disposable, cacheWarm, protectedWarm, costScore, idleSec, false)
			cand := WorkerSlotCandidate{
				ConvKey:       convKey,
				SessionID:     sid,
				Status:        "IDLE",
				IdleSec:       roundTo(idleSec, 1),
				ContextTokens: ctxTok,
				ModelID:       modelID,
				LruWeight:     weight,
				LruScore:      roundTo(score, 2),
				Disposable:    disposable,
				IsUtil:        isUtil,
				ProtectedWarm: protectedWarm,
				CacheWarm:     cacheWarm,
				LastUsedMs:    lastUsed.UnixMilli(),
			}
			cand.EvictTier = computeWorkerEvictTier(cand)
			snap.Candidates = append(snap.Candidates, cand)
		} else if s.canPass2ParkedEvictLocked() && sid != "" {
			snap.ParkedWorkers++
			parkedForSec := idleSec
			if !s.ParkedSince.IsZero() {
				if d := now.Sub(s.ParkedSince).Seconds(); d >= 0 {
					parkedForSec = d
				}
			}
			parkedToolName := ""
			parkedLongExec := false
			inspectParked := func(p *ParkedMcpCall) {
				if p == nil {
					return
				}
				name := strings.TrimSpace(p.Call.Name)
				if name != "" {
					if parkedToolName == "" {
						parkedToolName = name
					}
					if isLongExecToolName(name) {
						parkedLongExec = true
						parkedToolName = name
					}
				}
			}
			for _, cid := range s.LastDeliveredCallIDs {
				if p, ok := s.ParkedCalls[cid]; ok {
					inspectParked(p)
				}
			}
			for _, p := range s.ParkedCalls {
				inspectParked(p)
			}
			for _, p := range s.RelayedCalls {
				inspectParked(p)
			}
			s.mu.Unlock()
			weight := GetModel(modelID).LruProtectionWeight()
			score := computeWorkerLruScore(false, false, false, false, 0, parkedForSec, true)
			cand := WorkerSlotCandidate{
				ConvKey:        convKey,
				SessionID:      sid,
				Status:         "PARKED",
				IdleSec:        roundTo(idleSec, 1),
				ContextTokens:  ctxTok,
				ModelID:        modelID,
				LruWeight:      weight,
				LruScore:       roundTo(score, 2),
				ParkedToolName: parkedToolName,
				ParkedLongExec: parkedLongExec,
				ParkedForSec:   roundTo(parkedForSec, 1),
				EvictTier:      2,
				LastUsedMs:     lastUsed.UnixMilli(),
			}
			snap.Candidates = append(snap.Candidates, cand)
		} else {
			snap.BusyWorkers++
			s.mu.Unlock()
		}
	}
	gs.mu.RUnlock()

	probes := int(gs.activeProbeWorkers.Load())
	snap.LiveWorkers += probes
	snap.BusyWorkers += probes

	sort.Slice(snap.Candidates, func(i, j int) bool {
		a, b := snap.Candidates[i], snap.Candidates[j]
		aParked := a.Status == "PARKED"
		bParked := b.Status == "PARKED"
		if aParked != bParked {
			return !aParked
		}
		if a.LruScore != b.LruScore {
			return a.LruScore < b.LruScore
		}
		if a.IdleSec != b.IdleSec {
			return a.IdleSec > b.IdleSec
		}
		return a.ConvKey < b.ConvKey
	})
	return snap
}

// HibernateLRU hibernates the lowest-value LRU IDLE (and optionally PARKED) live sessions
// matching the request criteria, while never evicting BUSY sessions.
func (gs *GatewayServer) HibernateLRU(req HibernateLRURequest) HibernateLRUResponse {
	resp := HibernateLRUResponse{OK: true}
	if gs == nil {
		return resp
	}
	now := time.Now()
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "hibernate_lru"
	}
	parkedReason := reason
	if !isMemoryGovernorHibernateReason(parkedReason) {
		parkedReason = "hibernate_lru_parked_" + parkedReason
	}
	minParkedSec := req.MinParkedSec
	if minParkedSec <= 0 {
		minParkedSec = req.MinIdleSec
	}

	snap := gs.CollectWorkerSlots(now)
	var targetSet map[string]bool
	if len(req.ConvKeys) > 0 {
		targetSet = make(map[string]bool, len(req.ConvKeys))
		for _, k := range req.ConvKeys {
			if k = strings.TrimSpace(k); k != "" {
				targetSet[k] = true
			}
		}
	}
	limit := req.Count
	if limit <= 0 {
		if len(targetSet) > 0 {
			limit = len(targetSet)
		} else if req.MinIdleSec > 0 || req.MinParkedSec > 0 {
			limit = len(snap.Candidates)
		} else {
			limit = 1
		}
	}

	for _, cand := range snap.Candidates {
		if resp.Hibernated >= limit {
			break
		}
		if len(targetSet) > 0 && !targetSet[cand.ConvKey] {
			continue
		}
		isParked := cand.Status == "PARKED"
		if isParked {
			if !req.IncludeParked {
				continue
			}
			if minParkedSec > 0 && cand.IdleSec < minParkedSec {
				continue
			}
		} else {
			if req.MinIdleSec > 0 && cand.IdleSec < req.MinIdleSec {
				continue
			}
		}

		gs.mu.RLock()
		sess := gs.sessions[cand.ConvKey]
		gs.mu.RUnlock()
		if sess == nil {
			continue
		}
		var ok bool
		// Use non-blocking async victim close for capacity/admission LRU eviction (e.g. /api/internal/global-admit),
		// while keeping memory-governor pressure ticks (global_mem_*) synchronous so RSS re-checks observe freed RAM.
		useAsyncClose := !strings.HasPrefix(reason, "global_mem_")
		if isParked {
			if cand.SessionID != "" {
				if useAsyncClose {
					ok = sess.HibernateIfSessionAsync(cand.SessionID, parkedReason, gs.enqueueEvictCloseForSession(sess))
				} else {
					ok = sess.HibernateIfSession(cand.SessionID, parkedReason)
				}
			}
		} else {
			if useAsyncClose {
				ok = sess.HibernateWorkerAsync(reason, false, gs.enqueueEvictCloseForSession(sess))
			} else {
				ok = sess.HibernateWorker(reason, false)
			}
		}
		if ok {
			resp.Hibernated++
			resp.HibernatedConvKeys = append(resp.HibernatedConvKeys, cand.ConvKey)
		}
		gs.syncSessionGauge(sess)
	}
	resp.RemainingLiveWorkers = gs.countLiveWorkers()
	return resp
}

func acquireGlobalSlotLease(admitCtx context.Context, excl, priorityHint string) (func(), error) {
	if !isChildAccountWorker() && GlobalAccountManager != nil {
		primID := "primary"
		if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok && prim.ID != "" {
			primID = prim.ID
		}
		leaseID, admitErr := GlobalAccountManager.AcquireGlobalWorkerSlotExcluding(admitCtx, primID, excl, priorityHint)
		if admitErr != nil {
			return nil, admitErr
		}
		if leaseID != "" {
			amRef := GlobalAccountManager
			return func() { amRef.ReleaseGlobalWorkerSlot(leaseID) }, nil
		}
		return nil, nil
	}
	if isChildAccountWorker() {
		cfgSnap := gwcfg.Current()
		if cfgSnap.ParentDashPort > 0 {
			apiKey := defaultPeerAPIKey(cfgSnap)
			leaseID, admitErr := acquireGlobalWorkerSlotFromParent(admitCtx, cfgSnap.ParentDashPort, apiKey, cfgSnap.InstanceID, excl, priorityHint)
			if admitErr != nil {
				return nil, admitErr
			}
			if leaseID != "" {
				pPort := cfgSnap.ParentDashPort
				return func() { releaseGlobalWorkerSlotToParent(pPort, apiKey, leaseID) }, nil
			}
		}
	}
	return nil, nil
}

// Lock order: global admit gate (admitExecMu) -> workerAdmitMu -> gs.mu -> s.mu. Never enter with s.mu held.
func (gs *GatewayServer) reserveWorkerSlot(s *AcpProjectSession) error {
	nonPreemptive := isNonPreemptiveSession(s)
	excl := ""
	priorityHint := "normal"
	admitCtx := context.Background()
	if s != nil {
		excl = s.ConvKey
		admitCtx = s.getAdmitContext()
		if strings.HasPrefix(excl, "util:") {
			priorityHint = "util"
		} else if nonPreemptive {
			priorityHint = "probe"
		}
	}
	releaseGlobalLease, admitErr := acquireGlobalSlotLease(admitCtx, excl, priorityHint)
	if admitErr != nil {
		if !errors.Is(admitErr, context.Canceled) {
			workerCapRejectionsTotal.Add(1)
			if nonPreemptive {
				probeSlotRejectionsTotal.Add(1)
			}
		}
		return admitErr
	}
	if releaseGlobalLease != nil {
		// Deferred before workerAdmitMu.Lock() so workerAdmitMu.Unlock() runs first (LIFO).
		// By the time this runs on success, s.beginSpawnLocked() is already visible in CollectWorkerSlots().
		defer releaseGlobalLease()
	}
	gs.workerAdmitMu.Lock()
	defer gs.workerAdmitMu.Unlock()
	maxW := effectiveMaxLiveWorkers()
	gs.enforceWorkerCapWithLimit(s, !nonPreemptive, maxW)
	if gs.countLiveWorkers() >= maxW {
		workerCapRejectionsTotal.Add(1)
		if nonPreemptive {
			probeSlotRejectionsTotal.Add(1)
		}
		return &SoftError{StatusCode: 529, ErrorType: "overloaded_error", Message: "All live worker slots are busy; retry shortly"}
	}
	s.mu.Lock()
	s.beginSpawnLocked()
	s.mu.Unlock()
	return nil
}

// reserveProbeWorkerSlot isolates background WAF bisect probes into a non-preemptive
// sub-budget (MaxProbeWorkers) within both the global dual-layer admission gate and the
// local effectiveMaxLiveWorkers ceiling so probes never evict warm interactive or parked workers.
func (gs *GatewayServer) reserveProbeWorkerSlot(s *AcpProjectSession) (func(), error) {
	maxProbes := MaxProbeWorkers
	if maxProbes < 1 {
		maxProbes = 1
	}
	if int(gs.activeProbeWorkers.Load()) >= maxProbes {
		probeSlotRejectionsTotal.Add(1)
		workerCapRejectionsTotal.Add(1)
		return nil, &SoftError{StatusCode: 529, ErrorType: "overloaded_error", Message: "WAF probe worker slot busy; retry shortly"}
	}

	excl := ""
	admitCtx := context.Background()
	if s != nil {
		excl = s.ConvKey
		admitCtx = s.getAdmitContext()
	}
	releaseGlobalLease, admitErr := acquireGlobalSlotLease(admitCtx, excl, "probe")
	if admitErr != nil {
		if !errors.Is(admitErr, context.Canceled) {
			probeSlotRejectionsTotal.Add(1)
			workerCapRejectionsTotal.Add(1)
		}
		return nil, admitErr
	}
	var leaseOnce sync.Once
	releaseLease := func() {
		if releaseGlobalLease != nil {
			leaseOnce.Do(releaseGlobalLease)
		}
	}
	// Deferred before workerAdmitMu.Lock() so workerAdmitMu.Unlock() runs first (LIFO).
	// On success, activeProbeWorkers.Add(1) is already visible in CollectWorkerSlots() before releaseLease() runs.
	defer releaseLease()

	gs.workerAdmitMu.Lock()
	defer gs.workerAdmitMu.Unlock()
	maxW := effectiveMaxLiveWorkers()
	if int(gs.activeProbeWorkers.Load()) >= maxProbes {
		probeSlotRejectionsTotal.Add(1)
		workerCapRejectionsTotal.Add(1)
		return nil, &SoftError{StatusCode: 529, ErrorType: "overloaded_error", Message: "WAF probe worker slot busy; retry shortly"}
	}
	gs.enforceWorkerCapWithLimit(s, false, maxW)
	if gs.countLiveWorkers() >= maxW {
		probeSlotRejectionsTotal.Add(1)
		workerCapRejectionsTotal.Add(1)
		return nil, &SoftError{StatusCode: 529, ErrorType: "overloaded_error", Message: "All live worker slots are busy; retry shortly"}
	}
	gs.activeProbeWorkers.Add(1)
	if s != nil {
		s.mu.Lock()
		s.beginSpawnLocked()
		s.mu.Unlock()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if s != nil {
				s.mu.Lock()
				s.endSpawnLocked(false)
				s.mu.Unlock()
			}
			gs.activeProbeWorkers.Add(-1)
			notifyGlobalWorkerSlotFreed()
		})
	}, nil
}

type lruWorkerCandidate struct {
	sess              *AcpProjectSession
	isUtil            bool
	disposable        bool
	compactionPending bool
	lastUsed          time.Time
	ctxTok            int
	weightedTok       float64
	protectedWarm     bool
	cacheWarm         bool
	costScore         float64
	convKey           string
}

func compareLruWorkerCandidates(a, b lruWorkerCandidate) bool {
	return session.CompareLruCandidates(session.LruCandidate{
		IsUtil:        a.isUtil,
		Disposable:    a.disposable,
		LastUsed:      a.lastUsed,
		ProtectedWarm: a.protectedWarm,
		CacheWarm:     a.cacheWarm,
		CostScore:     a.costScore,
		ConvKey:       a.convKey,
	}, session.LruCandidate{
		IsUtil:        b.isUtil,
		Disposable:    b.disposable,
		LastUsed:      b.lastUsed,
		ProtectedWarm: b.protectedWarm,
		CacheWarm:     b.cacheWarm,
		CostScore:     b.costScore,
		ConvKey:       b.convKey,
	})
}

type parkedVictimCandidate struct {
	sess     *AcpProjectSession
	sid      string
	lastUsed time.Time
	convKey  string
	reason   string
}

func (gs *GatewayServer) enforceWorkerCap(exclude *AcpProjectSession) {
	gs.enforceWorkerCapMode(exclude, true)
}

func (gs *GatewayServer) enforceWorkerCapMode(exclude *AcpProjectSession, allowPreemptWarm bool) {
	gs.enforceWorkerCapWithLimit(exclude, allowPreemptWarm, effectiveMaxLiveWorkers())
}

func (gs *GatewayServer) enforceWorkerCapWithLimit(exclude *AcpProjectSession, allowPreemptWarm bool, maxW int) {
	if gs.countLiveWorkers() < maxW {
		return
	}
	evictNow := time.Now()
	gs.mu.RLock()
	var pass1a []lruWorkerCandidate
	var pass1bParked []parkedVictimCandidate
	var pass1c []lruWorkerCandidate
	for _, s := range gs.sessions {
		if s == nil || s == exclude {
			continue
		}
		s.mu.Lock()
		avail := s.canPass1EvictLocked()
		compPending := s.hasActiveCompactionPendingLocked(evictNow)
		if !avail {
			if allowPreemptWarm && compPending && s.canPass2ParkedEvictLocked() && s.SessionID != "" {
				pass1bParked = append(pass1bParked, parkedVictimCandidate{
					sess:     s,
					sid:      s.SessionID,
					lastUsed: s.LastUsedAt,
					convKey:  s.ConvKey,
				})
			}
			s.mu.Unlock()
			continue
		}
		lastUsed := s.LastUsedAt
		ctxTok := s.LastCachedReadTokens
		if s.LastReportedContextUsed > ctxTok {
			ctxTok = s.LastReportedContextUsed
		}
		modelID := s.ModelID
		convKey := s.ConvKey
		disposable := s.ForceRolloverNext || compPending
		s.mu.Unlock()

		isUtil := strings.HasPrefix(convKey, "util:")
		weight := GetModel(modelID).LruProtectionWeight()
		weightedTok := float64(ctxTok) * weight
		age := evictNow.Sub(lastUsed)
		cacheWarm := !disposable && age < 300*time.Second
		if !allowPreemptWarm && !isUtil && !disposable && cacheWarm {
			continue
		}
		protectedWarm := !disposable && cacheWarm && weightedTok >= 64000
		costScore := 0.0
		if cacheWarm {
			ageMin := age.Minutes()
			if ageMin < 1.0 {
				ageMin = 1.0
			}
			costScore = weightedTok / ageMin
		}
		cand := lruWorkerCandidate{
			sess:              s,
			isUtil:            isUtil,
			disposable:        disposable,
			compactionPending: compPending,
			lastUsed:          lastUsed,
			ctxTok:            ctxTok,
			weightedTok:       weightedTok,
			protectedWarm:     protectedWarm,
			cacheWarm:         cacheWarm,
			costScore:         costScore,
			convKey:           convKey,
		}
		if isUtil || disposable {
			pass1a = append(pass1a, cand)
		} else {
			pass1c = append(pass1c, cand)
		}
	}
	gs.mu.RUnlock()

	// Pass 1a: util: and disposable (ForceRolloverNext / compactionPending) idle sessions first.
	sort.Slice(pass1a, func(i, j int) bool {
		return compareLruWorkerCandidates(pass1a[i], pass1a[j])
	})
	for gs.countLiveWorkers() >= maxW && len(pass1a) > 0 {
		victim := pass1a[0]
		pass1a = pass1a[1:]
		reason := fmt.Sprintf("lru_cap_%d", maxW)
		if victim.compactionPending {
			reason = "lru_cap_compaction_pending"
		}
		victim.sess.HibernateWorkerAsync(reason, false, gs.enqueueEvictCloseForSession(victim.sess))
		gs.syncSessionGauge(victim.sess)
	}

	// Pass 1b: compactionPending hot-parked sessions before evicting any innocent warm idle session,
	// preserving HibernatedSessionID + HibernatedParkedCallIDs (keepResumeState=true, no orphanCapStreak).
	if gs.countLiveWorkers() >= maxW && allowPreemptWarm && len(pass1bParked) > 0 {
		sort.Slice(pass1bParked, func(i, j int) bool {
			if !pass1bParked[i].lastUsed.Equal(pass1bParked[j].lastUsed) {
				return pass1bParked[i].lastUsed.Before(pass1bParked[j].lastUsed)
			}
			return pass1bParked[i].convKey < pass1bParked[j].convKey
		})
		for gs.countLiveWorkers() >= maxW && len(pass1bParked) > 0 {
			victim := pass1bParked[0]
			pass1bParked = pass1bParked[1:]
			if victim.sid != "" {
				victim.sess.HibernateIfSessionAsync(victim.sid, "compaction_pending_preempt", gs.enqueueEvictCloseForSession(victim.sess))
				gs.syncSessionGauge(victim.sess)
			}
		}
	}

	// Pass 1c: regular cold/warm idle sessions ordered by cost-aware LRU.
	if gs.countLiveWorkers() >= maxW && len(pass1c) > 0 {
		sort.Slice(pass1c, func(i, j int) bool {
			return compareLruWorkerCandidates(pass1c[i], pass1c[j])
		})
		for gs.countLiveWorkers() >= maxW && len(pass1c) > 0 {
			victim := pass1c[0].sess
			pass1c = pass1c[1:]
			victim.HibernateWorkerAsync(fmt.Sprintf("lru_cap_%d", maxW), false, gs.enqueueEvictCloseForSession(victim))
			gs.syncSessionGauge(victim)
		}
	}

	if gs.countLiveWorkers() < maxW || !allowPreemptWarm {
		return
	}
	// Pass 2: remaining idle parked workers that already hit MaxToolRelays or half of ParkedTtl,
	// preserving HibernatedSessionID + HibernatedParkedCallIDs for resume.
	now := time.Now()
	mem := readCgroupMemoryStatus()
	monSnap := currentProcessMonitorBudget(now)
	gs.mu.RLock()
	var parkedVictims []parkedVictimCandidate
	for _, s := range gs.sessions {
		if s == nil || s == exclude {
			continue
		}
		s.mu.Lock()
		hasLongExec := sessionHasLongExecParkedToolLocked(s)
		sessMaxRelays, sessParkedTtl := effectiveParkedPolicyForSession(hasLongExec, mem, monSnap)
		if sessMaxRelays > 0 && s.orphanCapStreak >= 1 {
			sessMaxRelays = 0
		}
		idleDur := now.Sub(s.LastUsedAt)
		hitRelayCap := sessMaxRelays >= 0 && s.orphanRelayHops > 0 && s.orphanRelayHops >= sessMaxRelays
		timedOut := sessParkedTtl > 0 && idleDur >= sessParkedTtl
		halfTtlExceeded := sessParkedTtl > 0 && idleDur >= sessParkedTtl/2
		eligible := s.canPass2ParkedEvictLocked() && (hitRelayCap || halfTtlExceeded)
		sid := s.SessionID
		lastUsed := s.LastUsedAt
		convKey := s.ConvKey
		s.mu.Unlock()
		if eligible {
			// Only increment orphanCapStreak (via reap_orphan_parked* reason) when the session
			// genuinely hit its relay cap or timed out past ParkedTtl; early LRU preemption at
			// ParkedTtl/2 preserves resume state without penalizing a normal slow tool.
			reason := "hibernate_lru_parked_preempt"
			if hitRelayCap || timedOut {
				reason = "reap_orphan_parked_lru"
			}
			parkedVictims = append(parkedVictims, parkedVictimCandidate{
				sess:     s,
				sid:      sid,
				lastUsed: lastUsed,
				convKey:  convKey,
				reason:   reason,
			})
		}
	}
	gs.mu.RUnlock()

	sort.Slice(parkedVictims, func(i, j int) bool {
		if !parkedVictims[i].lastUsed.Equal(parkedVictims[j].lastUsed) {
			return parkedVictims[i].lastUsed.Before(parkedVictims[j].lastUsed)
		}
		return parkedVictims[i].convKey < parkedVictims[j].convKey
	})

	for gs.countLiveWorkers() >= maxW && len(parkedVictims) > 0 {
		victim := parkedVictims[0]
		parkedVictims = parkedVictims[1:]
		if victim.sid != "" {
			victim.sess.HibernateIfSessionAsync(victim.sid, victim.reason, gs.enqueueEvictCloseForSession(victim.sess))
			gs.syncSessionGauge(victim.sess)
		}
	}
}

const (
	lowRamIdleWorkerTTL          = 900 * time.Second
	lowRamIdleMemUsageMaxPct     = 55.0
	longExecParkedMaxRelays      = 4
	longExecParkedTTL            = 480 * time.Second
	longExecParkedMemUsageMaxPct = 60.0
	idleReadOnlyDBCloseMin       = 15 * time.Second
	activeDiskCleanupSec         = 600
	idleAcpLogCleanupSec         = 3600
	usageCliLogKeepNewest        = 3
)

// sessionHasLongExecParkedToolLocked reports whether s currently has any parked or relayed tool
// matching IsLongExecToolName (e.g., Agent, Task, Bash). Caller must hold s.mu.
func sessionHasLongExecParkedToolLocked(s *AcpProjectSession) bool {
	if s == nil {
		return false
	}
	for _, p := range s.ParkedCalls {
		if p != nil && IsLongExecToolName(p.Call.Name) {
			return true
		}
	}
	for _, p := range s.RelayedCalls {
		if p != nil && IsLongExecToolName(p.Call.Name) {
			return true
		}
	}
	return false
}

// effectiveParkedPolicyForSession widens default MaxToolRelays to 4 and ParkedTtl to 480s
// for sessions parked on long-running execution tools (Agent, Task, Bash, etc.) whenever
// cgroup memory UsagePct < 60% and the monitor budget zone is Green (non-yellow/red),
// while preserving explicit AGY_MAX_TOOL_RELAYS / AGY_PARKED_TTL_SEC overrides.
func effectiveParkedPolicyForSession(hasLongExec bool, mem CgroupMemoryStatus, monSnap MonitorBudgetSnapshot) (int, time.Duration) {
	maxRelays := effectiveMaxToolRelays()
	parkedTtl := effectiveParkedTtl()
	if !hasLongExec {
		return maxRelays, parkedTtl
	}
	lowMem := mem.HasLiveUsage && mem.LimitBytes > 0 && mem.UsagePct < longExecParkedMemUsageMaxPct
	greenBudget := monSnap.Zone == monitorZoneGreen && !monSnap.Tripped
	if !lowMem || !greenBudget {
		return maxRelays, parkedTtl
	}
	cfg := gwcfg.Current()
	if !cfg.MaxToolRelaysEnvSet && MaxToolRelays == cfg.MaxToolRelays && maxRelays < longExecParkedMaxRelays {
		maxRelays = longExecParkedMaxRelays
	}
	if !cfg.ParkedTtlEnvSet && ParkedTtl == cfg.ParkedTtl && parkedTtl < longExecParkedTTL {
		parkedTtl = longExecParkedTTL
	}
	return maxRelays, parkedTtl
}

// effectiveNonUtilIdleWorkerTtl widens the non-util IdleWorkerTtl to max(IdleWorkerTtl, 900s)
// when cgroup memory UsagePct < 55% and globalLive <= idleTarget, while preserving explicit
// AGY_IDLE_WORKER_TTL_SEC overrides (or direct test mutations of IdleWorkerTtl).
func (gs *GatewayServer) effectiveNonUtilIdleWorkerTtl(localLive int, mem CgroupMemoryStatus) time.Duration {
	base := IdleWorkerTtl
	if base <= 0 {
		return base
	}
	if IdleWorkerTtl != idleWorkerTtlBoot || gwcfg.Current().IdleWorkerTtlEnvSet {
		return base
	}
	if !mem.HasLiveUsage || mem.LimitBytes <= 0 || mem.UsagePct >= lowRamIdleMemUsageMaxPct {
		return base
	}
	idleTarget := effectiveGlobalIdleTarget()
	globalLive := localLive
	if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		if snap := GlobalAccountManager.LatestGlobalMemorySnapshot(); !snap.UpdatedAt.IsZero() {
			globalLive = snap.GlobalLiveWorkers
			if snap.GlobalIdleTarget > 0 {
				idleTarget = snap.GlobalIdleTarget
			}
		}
	}
	if idleTarget <= 0 {
		idleTarget = effectiveMaxLiveWorkers()
	}
	if idleTarget > 0 && globalLive <= idleTarget && lowRamIdleWorkerTTL > base {
		return lowRamIdleWorkerTTL
	}
	return base
}

func (gs *GatewayServer) reapIdleWorkers() {
	gs.prepareBinarySwitch()
	gs.prepareAgentModeSwitch()
	gs.preparePoisonedEngineRecycle(nil)
	now := time.Now()
	eng := gs.engine()
	anyBusy := eng.IsBooting() || gs.hasClosingSids()
	mem := readCgroupMemoryStatus()
	monSnap := currentProcessMonitorBudget(now)

	type idleCheckCandidate struct {
		sess          *AcpProjectSession
		sid           string
		idleDur       time.Duration
		isUtil        bool
		forceRollover bool
	}
	type evictCandidate struct {
		key  string
		sess *AcpProjectSession
	}

	// W3-03: Phase 1 scans idle/evictable session candidates under shared gs.mu.RLock().
	// Exclusive gs.mu.Lock() is acquired in Phase 2 ONLY when len(toDelete) > 0.
	gs.mu.RLock()
	var toHibernate []struct {
		sess   *AcpProjectSession
		sid    string
		reason string
		force  bool
	}
	var idleChecks []idleCheckCandidate
	var expiredCompRefs []*compactionTargetRef
	var toDelete []evictCandidate
	var evictedSessions []*AcpProjectSession
	var idleRoDBClose []*AcpProjectSession
	localLive := 0
	for k, s := range gs.sessions {
		s.mu.Lock()
		isActive := s.isActivelyWorkingLocked()
		isClosing := s.isClosingOrAsyncLocked()
		if isActive || isClosing {
			anyBusy = true
		}
		if !isActive && !isClosing && !s.turnClaimed && s.lastCompletedReqFp != "" && (s.lastCompletedAt.IsZero() || now.Sub(s.lastCompletedAt) >= 15*time.Second) {
			if s.lastCompletedCompactionTarget != nil {
				expiredCompRefs = append(expiredCompRefs, s.lastCompletedCompactionTarget)
				s.lastCompletedCompactionTarget = nil
			}
			s.lastCompletedReqFp = ""
			s.lastCompletedResult = TurnResult{}
			s.lastCompletedAt = time.Time{}
		}
		idleDur := now.Sub(s.LastUsedAt)
		sid := s.SessionID
		busy := isActive
		turnClaimed := s.turnClaimed
		persistedInDB := s.persistedInDB
		parkedCnt := len(s.ParkedCalls)
		hibParkedCnt := len(s.HibernatedParkedCallIDs)
		orphanHops := s.orphanRelayHops
		orphanStreak := s.orphanCapStreak
		var sinceRelay time.Duration
		if !s.lastOrphanRelayAt.IsZero() {
			sinceRelay = now.Sub(s.lastOrphanRelayAt)
		}
		forceRollover := s.ForceRolloverNext
		onlyStruct := parkedCnt > 0
		for _, p := range s.ParkedCalls {
			if p.Call.Name != "StructuredOutput" {
				onlyStruct = false
				break
			}
		}
		hasLongExec := sessionHasLongExecParkedToolLocked(s)
		s.mu.Unlock()
		if sid == "" {
			evictTTL := 7200 * time.Second
			if persistedInDB && parkedCnt == 0 && hibParkedCnt == 0 {
				if isChildAccountWorker() {
					evictTTL = 10 * time.Minute
				} else {
					evictTTL = 15 * time.Minute
				}
			}
			if !busy && !isClosing && !turnClaimed && parkedCnt == 0 && idleDur >= evictTTL {
				toDelete = append(toDelete, evictCandidate{key: k, sess: s})
			} else if !busy && !isClosing && !turnClaimed && idleDur >= idleReadOnlyDBCloseMin {
				idleRoDBClose = append(idleRoDBClose, s)
			}
			continue
		}
		localLive++
		if !busy && !turnClaimed && idleDur >= idleReadOnlyDBCloseMin {
			idleRoDBClose = append(idleRoDBClose, s)
		}

		if !s.IsAvailableForNewTurn() {
			maxRelays, parkedTtl := effectiveParkedPolicyForSession(hasLongExec, mem, monSnap)
			if maxRelays > 0 && orphanStreak >= 1 {
				maxRelays = 0
			}
			relayCapIdle := !busy && maxRelays >= 0 && orphanHops > 0 && orphanHops >= maxRelays && sinceRelay >= 90*time.Second
			if (onlyStruct && idleDur >= 5*time.Second) || (!busy && idleDur >= parkedTtl) || relayCapIdle {
				reason := fmt.Sprintf("reap_orphan_parked_%ds", int(idleDur.Seconds()))
				if onlyStruct {
					reason = "reap_structured_output"
				} else if relayCapIdle && idleDur < parkedTtl {
					reason = "reap_orphan_parked_relay_cap"
				}
				toHibernate = append(toHibernate, struct {
					sess   *AcpProjectSession
					sid    string
					reason string
					force  bool
				}{s, sid, reason, true})
			}
			continue
		}

		idleChecks = append(idleChecks, idleCheckCandidate{
			sess:          s,
			sid:           sid,
			idleDur:       idleDur,
			isUtil:        strings.HasPrefix(s.ConvKey, "util:"),
			forceRollover: forceRollover,
		})
	}
	gs.mu.RUnlock()

	// W3-03: Phase 2 acquires exclusive gs.mu.Lock() ONLY when evictable candidates exist,
	// re-verifying every candidate under cur.mu.Lock() before marking evictedFromPool and deleting.
	if len(toDelete) > 0 {
		gs.mu.Lock()
		for _, cand := range toDelete {
			cur, ok := gs.sessions[cand.key]
			if !ok || cur != cand.sess {
				continue
			}
			cur.mu.Lock()
			busy := cur.isActivelyWorkingLocked()
			isClosing := cur.isClosingOrAsyncLocked()
			turnClaimed := cur.turnClaimed
			sid := cur.SessionID
			parkedCnt := len(cur.ParkedCalls)
			hibParkedCnt := len(cur.HibernatedParkedCallIDs)
			persistedInDB := cur.persistedInDB
			idleDur := now.Sub(cur.LastUsedAt)
			evictTTL := 7200 * time.Second
			if persistedInDB && parkedCnt == 0 && hibParkedCnt == 0 {
				if isChildAccountWorker() {
					evictTTL = 10 * time.Minute
				} else {
					evictTTL = 15 * time.Minute
				}
			}
			stillEligible := sid == "" && !busy && !isClosing && !turnClaimed && parkedCnt == 0 && idleDur >= evictTTL
			if stillEligible {
				cur.evictedFromPool.Store(true)
			}
			cur.mu.Unlock()
			if stillEligible {
				delete(gs.sessions, cand.key)
				if gs.tenants[cur.TenantKey] == cur {
					delete(gs.tenants, cur.TenantKey)
				}
				evictedSessions = append(evictedSessions, cur)
			}
		}
		gs.mu.Unlock()
	}
	for _, s := range evictedSessions {
		gs.removeSessionGauge(s)
		s.CloseIdleReadOnlyDB()
		gs.pruneStoreCommittedKey(s.ConvKey)
	}
	for _, s := range idleRoDBClose {
		s.CloseIdleReadOnlyDB()
	}
	for _, ref := range expiredCompRefs {
		ref.release()
	}

	nonUtilTTL := gs.effectiveNonUtilIdleWorkerTtl(localLive, mem)
	for _, c := range idleChecks {
		ttl := nonUtilTTL
		if c.isUtil || (c.forceRollover && UtilWorkerTtl < ttl) {
			ttl = UtilWorkerTtl
		}
		if c.idleDur >= ttl {
			toHibernate = append(toHibernate, struct {
				sess   *AcpProjectSession
				sid    string
				reason string
				force  bool
			}{c.sess, c.sid, fmt.Sprintf("idle_%ds", int(c.idleDur.Seconds())), false})
		}
	}

	for _, item := range toHibernate {
		if item.force && item.sid != "" {
			item.sess.HibernateIfSession(item.sid, item.reason)
		} else {
			item.sess.HibernateWorker(item.reason, item.force)
		}
	}
	gs.reconcileSessionGauges()

	if !anyBusy && promptsInFlightCount() == 0 && eng.IsAlive() {
		gs.workerAdmitMu.Lock()
		zeroLive := promptsInFlightCount() == 0 && eng.IsAlive() && gs.countTotalLiveWorkers() == 0 && !gs.hasBusyOrSpawningSessions()
		shouldStop := false
		var switching bool
		var modeSwitching bool
		var poisonRecycling bool
		if !zeroLive {
			gs.engineIdleSinceNs.Store(0)
		} else {
			switching = acpBinarySwitchPendingOn(eng)
			if se, ok := eng.(*SharedAcpEngine); ok && se != nil {
				modeSwitching = se.ModeSwitchPending() && !se.hasPendingRPCs() && !se.hasSessionListeners()
				poisonRecycling = se.RecyclePending() && !se.hasPendingRPCs() && !se.hasSessionListeners()
			}
			grace := effectiveEngineIdleGrace()
			if switching || modeSwitching || poisonRecycling || grace <= 0 {
				shouldStop = true
			} else {
				nowNs := now.UnixNano()
				sinceNs := gs.engineIdleSinceNs.Load()
				if sinceNs == 0 {
					gs.engineIdleSinceNs.Store(nowNs)
				} else if time.Duration(nowNs-sinceNs) >= grace {
					shouldStop = true
				}
			}
			if shouldStop {
				gs.engineIdleSinceNs.Store(0)
				eng.StopEngine()
			}
		}
		gs.workerAdmitMu.Unlock()
		if shouldStop {
			if modeSwitching {
				EnsurePureApiHomeForMode(effectiveAgyAgentMode())
				LogEvent("AGENT_MODE_SWITCHED", "Stopped drained engine for runtime ACP agent mode switch; next request starts new mode", map[string]any{
					"agentMode": effectiveAgyAgentMode(),
				})
				publishEngineInfo()
			}
			if poisonRecycling {
				LogEvent("ENGINE_POISON_RECYCLED", "Stopped drained poisoned ACP engine; next request starts fresh generation", nil)
				publishEngineInfo()
			}
			if switching {
				LogEvent("ACP_BINARY_SWITCHED", "Stopped the engine for a new agy binary; the next request starts it", eng.BinaryInfo())
				publishEngineInfo()
			} else if !modeSwitching && !poisonRecycling {
				LogEvent("ACP_ENGINE_IDLE_STOP", "Stopped shared agy-acp-900k engine (0 active sessions, 0 MB Go child RAM)", nil)
			}
		}
	} else {
		gs.engineIdleSinceNs.Store(0)
	}

	syncWaitingIdleEngineSignal()
	EvictStaleDashboardCache(now)

	primDisabled := primaryAccountDisabled()
	isIdlePool := !anyBusy && promptsInFlightCount() == 0 && gs.countTotalLiveWorkers() == 0
	if !primDisabled || !isIdlePool {
		gs.primaryDisabledDiskClean.Store(false)
	}

	// Suspend periodic disk-cleanup ticks once primaryAccountDisabled() is true and steady-state
	// 0 live workers / 0 pending logs have been observed.
	if !(primDisabled && isIdlePool && gs.primaryDisabledDiskClean.Load()) {
		wantConv := ConvKeepDays > 0 || ConvMaxMB > 0
		wantLogs := AcpLogKeepDays > 0 || AcpLogMaxMB > 0 || ConvKeepDays > 0
		logCadenceSec := int64(activeDiskCleanupSec)
		if isIdlePool && gs.lastAcpLogCleanupUnix.Load() > 0 {
			logCadenceSec = idleAcpLogCleanupSec
		}
		dueConv := wantConv && now.Unix()-gs.lastConvCleanupUnix.Load() >= activeDiskCleanupSec
		dueLogs := wantLogs && now.Unix()-gs.lastAcpLogCleanupUnix.Load() >= logCadenceSec
		if (dueConv || dueLogs) && !gs.cleanupRunning.Load() {
			prevConv := gs.lastConvCleanupUnix.Load()
			prevLog := gs.lastAcpLogCleanupUnix.Load()
			if dueConv {
				gs.lastConvCleanupUnix.Store(now.Unix())
			}
			if dueLogs {
				gs.lastAcpLogCleanupUnix.Store(now.Unix())
			}
			if !gs.triggerAsyncDiskCleanupEx(now, dueConv, dueLogs, primDisabled && isIdlePool) {
				if dueConv {
					gs.lastConvCleanupUnix.Store(prevConv)
				}
				if dueLogs {
					gs.lastAcpLogCleanupUnix.Store(prevLog)
				}
			}
		}
	}

	if !testing.Testing() {
		if stateSt, ok := gs.stateStore(); ok && stateSt.IsReady() {
			if !(primDisabled && isIdlePool && !stateSt.ShouldCheckpointWAL()) {
				prevCompact := gs.lastDbCompactUnix.Load()
				if prevCompact == 0 {
					// Defer first daily compaction by 1h after boot to avoid startup I/O contention.
					gs.lastDbCompactUnix.CompareAndSwap(0, now.Unix()-23*3600)
				} else if now.Unix()-prevCompact >= 86400 && gs.lastDbCompactUnix.CompareAndSwap(prevCompact, now.Unix()) {
					go func(st *StateStore, ts time.Time, keep int) {
						_, _ = st.CompactExpiredData(ts, keep)
					}(stateSt, now, ConvKeepDays)
				}
			}
			prevCkpt := gs.lastWalCheckpointUnix.Load()
			if prevCkpt == 0 {
				gs.lastWalCheckpointUnix.CompareAndSwap(0, now.Unix())
			} else if now.Unix()-prevCkpt >= 900 && stateSt.ShouldCheckpointWAL() && gs.lastWalCheckpointUnix.CompareAndSwap(prevCkpt, now.Unix()) {
				go func(st *StateStore) {
					st.CheckpointWALPassive()
				}(stateSt)
			}
		}
	}
}

var (
	strictAcpTimestampLogRe = regexp.MustCompile(`^acp-(worker|front|server)-\d{8}_\d{6}-\d+\.log$`)
	strictCliTimestampLogRe = regexp.MustCompile(`^cli-\d{8}_\d{6}(?:-\d+)?\.log$`)
)

func (gs *GatewayServer) isCleanupCanceled() bool {
	if gs == nil || gs.IsShuttingDown() {
		return true
	}
	if gs.stopReaper != nil {
		select {
		case <-gs.stopReaper:
			return true
		default:
		}
	}
	gs.cleanupMu.Lock()
	closed := gs.cleanupClosed
	gs.cleanupMu.Unlock()
	return closed
}

func (gs *GatewayServer) triggerAsyncDiskCleanup(now time.Time) bool {
	return gs.triggerAsyncDiskCleanupEx(now, ConvKeepDays > 0 || ConvMaxMB > 0, true, false)
}

func (gs *GatewayServer) triggerAsyncDiskCleanupEx(now time.Time, runConv, runLogs, markPrimaryDisabledClean bool) bool {
	if gs == nil || gs.IsShuttingDown() {
		return false
	}
	if !gs.cleanupRunning.CompareAndSwap(false, true) {
		return false
	}
	gs.cleanupMu.Lock()
	if gs.cleanupClosed || gs.IsShuttingDown() {
		gs.cleanupMu.Unlock()
		gs.cleanupRunning.Store(false)
		return false
	}
	gs.cleanupWg.Add(1)
	gs.cleanupMu.Unlock()

	go func(ts time.Time) {
		defer gs.cleanupWg.Done()
		defer gs.cleanupRunning.Store(false)
		if gs.isCleanupCanceled() {
			return
		}
		cleanedConvs := 0
		if runConv && (ConvKeepDays > 0 || ConvMaxMB > 0) {
			cleanedConvs = gs.CleanupExpiredConversations(ts)
		}
		if gs.isCleanupCanceled() {
			return
		}
		cleanedLogs := 0
		if runLogs {
			cleanedLogs = gs.CleanupExpiredAcpLogs(ts)
		}
		if markPrimaryDisabledClean && cleanedConvs == 0 && cleanedLogs == 0 &&
			primaryAccountDisabled() && gs.countTotalLiveWorkers() == 0 && promptsInFlightCount() == 0 {
			gs.primaryDisabledDiskClean.Store(true)
		}
	}(now)
	return true
}

func effectiveEngineIdleGrace() time.Duration {
	if EngineIdleGrace != engineIdleGraceBoot {
		if EngineIdleGrace < 0 {
			return 0
		}
		return EngineIdleGrace
	}
	cfg := gwcfg.Current()
	if cfg.EngineIdleGraceEnvSet {
		if cfg.EngineIdleGraceSec <= 0 {
			return 0
		}
		return time.Duration(cfg.EngineIdleGraceSec) * time.Second
	}
	if testing.Testing() {
		return 0
	}
	if cfg.EngineIdleGraceSec <= 0 {
		return 0
	}
	return time.Duration(cfg.EngineIdleGraceSec) * time.Second
}

// isDedicatedSandboxAppRoot reports whether appRoot is an isolated, non-symlinked container/worker
// sandbox directory (never a symlinked local developer host directory or Desktop App directory).
func isDedicatedSandboxAppRoot(appRoot string) bool {
	if appRoot == "" || isWindowsCDrivePath(appRoot) {
		return false
	}
	if strings.TrimSpace(gwcfg.Current().AppDataLink) != "" {
		return false
	}
	info, err := os.Lstat(appRoot)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return false
	}
	resolvedRoot := appRoot
	if eval, errEval := filepath.EvalSymlinks(appRoot); errEval == nil && eval != "" {
		resolvedRoot = eval
	}
	if isWindowsCDrivePath(resolvedRoot) || strings.EqualFold(filepath.Base(resolvedRoot), "antigravity") {
		return false
	}
	if appDir := rawConfiguredOrDiscoveredAppConvDir(); appDir != "" {
		appParent := filepath.Dir(appDir)
		if sameDirOrPath(appRoot, appDir) || sameDirOrPath(resolvedRoot, appDir) ||
			sameDirOrPath(appRoot, appParent) || sameDirOrPath(resolvedRoot, appParent) {
			return false
		}
	}
	return true
}

func isPureApiHomeIsolatedFromAppConv() bool {
	if PureApiHome == "" || isWindowsCDrivePath(PureApiHome) {
		return false
	}
	appRoot := filepath.Join(PureApiHome, "antigravity-cli")
	if isWindowsCDrivePath(appRoot) {
		return false
	}
	resolvedRoot := appRoot
	if eval, err := filepath.EvalSymlinks(appRoot); err == nil && eval != "" {
		resolvedRoot = eval
	}
	if isWindowsCDrivePath(resolvedRoot) || strings.EqualFold(filepath.Base(resolvedRoot), "antigravity") {
		return false
	}
	if appDir := rawConfiguredOrDiscoveredAppConvDir(); appDir != "" {
		appParent := filepath.Dir(appDir)
		if sameDirOrPath(appRoot, appDir) || sameDirOrPath(resolvedRoot, appDir) ||
			sameDirOrPath(appRoot, appParent) || sameDirOrPath(resolvedRoot, appParent) ||
			sameDirOrPath(PureApiHome, appDir) || sameDirOrPath(PureApiHome, appParent) {
			return false
		}
	}
	return true
}

func isolatedPureApiSubdir(sub string) string {
	if !isPureApiHomeIsolatedFromAppConv() {
		return ""
	}
	appRoot := filepath.Join(PureApiHome, "antigravity-cli")
	target := filepath.Join(appRoot, sub)
	if isWindowsCDrivePath(target) {
		return ""
	}
	if info, err := os.Lstat(target); err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return ""
	}
	return target
}

func isolatedAuxAppSubdir(parentVerifyDir, auxRoot, sub string) string {
	if !isPureApiHomeIsolatedFromAppConv() {
		return ""
	}
	if parentVerifyDir != "" {
		if isWindowsCDrivePath(parentVerifyDir) {
			return ""
		}
		if pInfo, errP := os.Lstat(parentVerifyDir); errP != nil || pInfo.Mode()&os.ModeSymlink != 0 || !pInfo.IsDir() {
			return ""
		}
	}
	if auxRoot == "" || isWindowsCDrivePath(auxRoot) {
		return ""
	}
	if rInfo, errR := os.Lstat(auxRoot); errR != nil || rInfo.Mode()&os.ModeSymlink != 0 || !rInfo.IsDir() {
		return ""
	}
	if appDir := rawConfiguredOrDiscoveredAppConvDir(); appDir != "" {
		appParent := filepath.Dir(appDir)
		if sameDirOrPath(auxRoot, appDir) || sameDirOrPath(auxRoot, appParent) {
			return ""
		}
	}
	target := filepath.Join(auxRoot, sub)
	if isWindowsCDrivePath(target) {
		return ""
	}
	if tInfo, errT := os.Lstat(target); errT != nil || tInfo.Mode()&os.ModeSymlink != 0 || !tInfo.IsDir() {
		return ""
	}
	return target
}

// CleanupExpiredAcpLogs removes expired or over-budget timestamped acp-(worker|front|server)-*.log
// (and cli-*.log in dedicated sandboxes and isolated auxiliary homes) under PureApiHome when
// AGY_ACP_LOG_KEEP_DAYS (or AGY_CONV_KEEP_DAYS) > 0 or AGY_ACP_LOG_MAX_MB > 0.
// Enforces a hard >= 24h floor, active cli.log symlink protection, non-symlink check, and PureApiHome isolation.
func (gs *GatewayServer) CleanupExpiredAcpLogs(now time.Time) int {
	keepDays := AcpLogKeepDays
	if keepDays <= 0 {
		keepDays = ConvKeepDays
	}
	maxMB := AcpLogMaxMB
	if keepDays <= 0 && maxMB <= 0 {
		return 0
	}
	if !isPureApiHomeIsolatedFromAppConv() {
		return 0
	}

	type logScanTarget struct {
		dirRoot    string
		logDir     string
		allowCli   bool
		isUsageDir bool
	}
	var targets []logScanTarget
	appRoot := filepath.Join(PureApiHome, "antigravity-cli")
	if mainLogDir := isolatedPureApiSubdir("log"); mainLogDir != "" {
		targets = append(targets, logScanTarget{
			dirRoot:  appRoot,
			logDir:   mainLogDir,
			allowCli: isDedicatedSandboxAppRoot(appRoot),
		})
	}
	for _, auxName := range []string{UsageAppDataDirName, ImageGenAppDataDirName} {
		auxRoot := filepath.Join(PureApiHome, auxName)
		if auxLogDir := isolatedAuxAppSubdir("", auxRoot, "log"); auxLogDir != "" {
			targets = append(targets, logScanTarget{
				dirRoot:    auxRoot,
				logDir:     auxLogDir,
				allowCli:   true,
				isUsageDir: auxName == UsageAppDataDirName,
			})
		}
	}
	mediaHome := filepath.Join(PureApiHome, MediaRelayHomeSubdir)
	mediaRoot := filepath.Join(mediaHome, MediaRelayAppDataDirName)
	if mediaLogDir := isolatedAuxAppSubdir(mediaHome, mediaRoot, "log"); mediaLogDir != "" {
		targets = append(targets, logScanTarget{
			dirRoot:  mediaRoot,
			logDir:   mediaLogDir,
			allowCli: true,
		})
	}
	if len(targets) == 0 {
		return 0
	}

	if now.IsZero() {
		now = time.Now()
	}
	protectCutoff := now.Add(-24 * time.Hour)
	var ageCutoff time.Time
	if keepDays > 0 {
		age := time.Duration(keepDays) * 24 * time.Hour
		if age < 24*time.Hour {
			age = 24 * time.Hour
		}
		ageCutoff = now.Add(-age)
	}

	type logFileEntry struct {
		path      string
		size      int64
		modTime   time.Time
		protected bool
	}
	var remaining []logFileEntry
	var totalBytes int64
	cleanedByAge := 0
	cleanedByUsageCap := 0
	cleanedBySize := 0

	for _, tgt := range targets {
		entries, err := os.ReadDir(tgt.logDir)
		if err != nil {
			continue
		}
		protectedPaths := make(map[string]bool)
		protectedNames := make(map[string]bool)
		if tgt.allowCli {
			for _, linkPath := range []string{
				filepath.Join(tgt.dirRoot, "cli.log"),
				filepath.Join(tgt.logDir, "cli.log"),
			} {
				if dest, errL := os.Readlink(linkPath); errL == nil && dest != "" {
					protectedNames[filepath.Base(dest)] = true
					resolved := dest
					if !filepath.IsAbs(resolved) {
						resolved = filepath.Join(filepath.Dir(linkPath), resolved)
					}
					protectedPaths[filepath.Clean(resolved)] = true
				}
			}
		}

		var usageCliEntries []logFileEntry
		for _, e := range entries {
			name := e.Name()
			isAcp := strictAcpTimestampLogRe.MatchString(name)
			isCli := !isAcp && tgt.allowCli && strictCliTimestampLogRe.MatchString(name)
			if !isAcp && !isCli {
				continue
			}
			fp := filepath.Join(tgt.logDir, name)
			info, errL := os.Lstat(fp)
			if errL != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
				continue
			}
			mt := info.ModTime()
			protected := isCli && (protectedPaths[filepath.Clean(fp)] || protectedNames[name])
			if keepDays > 0 && !protected && mt.Before(ageCutoff) && mt.Before(protectCutoff) {
				if remErr := os.Remove(fp); remErr == nil {
					cleanedByAge++
					continue
				}
			}
			entry := logFileEntry{
				path:      fp,
				size:      info.Size(),
				modTime:   mt,
				protected: protected,
			}
			if tgt.isUsageDir && isCli {
				usageCliEntries = append(usageCliEntries, entry)
				continue
			}
			remaining = append(remaining, entry)
			totalBytes += info.Size()
		}

		// Cap antigravity-cli-usage/log/cli-*.log retention to the newest 3 files (exempt from 24h protectCutoff;
		// active cli.log symlink target remains protected).
		if len(usageCliEntries) > usageCliLogKeepNewest {
			sort.Slice(usageCliEntries, func(i, j int) bool {
				if !usageCliEntries[i].modTime.Equal(usageCliEntries[j].modTime) {
					return usageCliEntries[i].modTime.After(usageCliEntries[j].modTime)
				}
				return usageCliEntries[i].path > usageCliEntries[j].path
			})
			for idx, lf := range usageCliEntries {
				if idx < usageCliLogKeepNewest || lf.protected {
					remaining = append(remaining, lf)
					totalBytes += lf.size
					continue
				}
				if remErr := os.Remove(lf.path); remErr == nil {
					cleanedByUsageCap++
				} else {
					remaining = append(remaining, lf)
					totalBytes += lf.size
				}
			}
		} else {
			for _, lf := range usageCliEntries {
				remaining = append(remaining, lf)
				totalBytes += lf.size
			}
		}
	}

	if maxMB > 0 {
		maxBytes := int64(maxMB) * 1024 * 1024
		lowWatermarkBytes := (maxBytes * 85) / 100
		if totalBytes > maxBytes {
			sort.Slice(remaining, func(i, j int) bool {
				if !remaining[i].modTime.Equal(remaining[j].modTime) {
					return remaining[i].modTime.Before(remaining[j].modTime)
				}
				return remaining[i].path < remaining[j].path
			})
			for _, lf := range remaining {
				if totalBytes <= lowWatermarkBytes {
					break
				}
				// Hard 24h floor and active cli.log symlink target protection.
				if lf.protected || !lf.modTime.Before(protectCutoff) {
					continue
				}
				if remErr := os.Remove(lf.path); remErr == nil {
					totalBytes -= lf.size
					cleanedBySize++
				}
			}
		}
	}

	cleaned := cleanedByAge + cleanedByUsageCap + cleanedBySize
	if cleaned > 0 {
		LogEvent("ACP_LOG_CLEANUP", fmt.Sprintf("Cleaned %d ACP log file(s) (age=%d, usageCap=%d, size=%d, keepDays=%d, maxMB=%d)", cleaned, cleanedByAge, cleanedByUsageCap, cleanedBySize, keepDays, maxMB), map[string]any{
			"cleaned":           cleaned,
			"cleanedByAge":      cleanedByAge,
			"cleanedByUsageCap": cleanedByUsageCap,
			"cleanedBySize":     cleanedBySize,
			"keepDays":          keepDays,
			"maxMB":             maxMB,
		})
	}
	return cleaned
}

func extractUUIDArtifactStem(name string) (string, bool) {
	if len(name) < 36 {
		return "", false
	}
	stem := name[:36]
	if !strictLowerUUIDRe.MatchString(stem) {
		return "", false
	}
	if len(name) == 36 || name[36] == '.' || name[36] == '-' || name[36] == '_' {
		return stem, true
	}
	return "", false
}

func statTreeNoFollow(target string, maxDepth int, countBytes bool) (bytes int64, latestMtime time.Time, ok bool) {
	if target == "" || isWindowsCDrivePath(target) || maxDepth < 0 {
		return 0, time.Time{}, false
	}
	fi, err := os.Lstat(target)
	if err != nil || fi.Mode()&os.ModeSymlink != 0 {
		return 0, time.Time{}, false
	}
	latestMtime = fi.ModTime()
	if fi.Mode().IsRegular() {
		return fi.Size(), latestMtime, true
	}
	if !fi.IsDir() {
		return 0, time.Time{}, false
	}
	if maxDepth > 0 {
		if entries, errR := os.ReadDir(target); errR == nil {
			for _, ent := range entries {
				child := filepath.Join(target, ent.Name())
				cb, cm, cok := statTreeNoFollow(child, maxDepth-1, countBytes)
				if !cok {
					continue
				}
				if countBytes {
					bytes += cb
				}
				if cm.After(latestMtime) {
					latestMtime = cm
				}
			}
		}
	}
	return bytes, latestMtime, true
}

// CleanupExpiredConversations evicts gateway conversation bundles across conversations, brain,
// annotations, and implicit using two-phase eviction:
//   - Phase 1 (age): bundles older than ConvKeepDays*24h (when ConvKeepDays > 0).
//   - Phase 2 (size): when ConvMaxMB > 0 and remaining conversations+brain+annotations bytes exceed
//     ConvMaxMB*1MiB, oldest-mtime-first eviction down to the 90% low-watermark with a hard 2h floor.
//
// AppConversationsDir() is strictly read-only and is NEVER touched by cleanup.
func (gs *GatewayServer) CleanupExpiredConversations(now time.Time) int {
	convDir := ConversationsDir()
	st := gs.store()
	keepDays := ConvKeepDays
	maxMB := ConvMaxMB
	if gs == nil || (keepDays <= 0 && maxMB <= 0) || convDir == "" || isWindowsCDrivePath(convDir) || !st.IsReady() {
		return 0
	}
	if appDir := rawConfiguredOrDiscoveredAppConvDir(); appDir != "" && sameDirOrPath(convDir, appDir) {
		return 0
	}

	brainDir := ""
	annotationsDir := ""
	implicitDir := ""
	dedicatedSandbox := false
	if PureApiHome != "" && sameDirOrPath(convDir, filepath.Join(PureApiHome, "antigravity-cli", "conversations")) {
		appRoot := filepath.Join(PureApiHome, "antigravity-cli")
		brainDir = isolatedPureApiSubdir("brain")
		annotationsDir = isolatedPureApiSubdir("annotations")
		implicitDir = isolatedPureApiSubdir("implicit")
		dedicatedSandbox = isDedicatedSandboxAppRoot(appRoot)
	}

	convEntries, errConv := os.ReadDir(convDir)
	if errConv != nil && (!os.IsNotExist(errConv) || (brainDir == "" && annotationsDir == "")) {
		return 0
	}

	candidates := make(map[string]bool)
	var nonCandidateConvBytes int64
	for _, e := range convEntries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		var stem string
		switch {
		case strings.HasSuffix(name, ".pb"):
			stem = strings.TrimSuffix(name, ".pb")
		case strings.HasSuffix(name, ".db"):
			stem = strings.TrimSuffix(name, ".db")
		case strings.HasSuffix(name, ".db-wal"):
			stem = strings.TrimSuffix(name, ".db-wal")
		case strings.HasSuffix(name, ".db-shm"):
			stem = strings.TrimSuffix(name, ".db-shm")
		}
		// Gate 1: strict lowercase UUID stem only.
		if stem != "" && strictLowerUUIDRe.MatchString(stem) {
			candidates[stem] = true
		} else if maxMB > 0 {
			if info, errI := os.Lstat(filepath.Join(convDir, name)); errI == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
				nonCandidateConvBytes += info.Size()
			}
		}
	}

	if brainDir != "" {
		if bEntries, errB := os.ReadDir(brainDir); errB == nil {
			for _, e := range bEntries {
				name := e.Name()
				if strictLowerUUIDRe.MatchString(name) {
					candidates[name] = true
				}
			}
		}
	}

	annotationsBySid := make(map[string][]string)
	if annotationsDir != "" {
		if aEntries, errA := os.ReadDir(annotationsDir); errA == nil {
			for _, e := range aEntries {
				name := e.Name()
				if stem, ok := extractUUIDArtifactStem(name); ok {
					candidates[stem] = true
					annotationsBySid[stem] = append(annotationsBySid[stem], filepath.Join(annotationsDir, name))
				}
			}
		}
	}

	implicitBySid := make(map[string][]string)
	if implicitDir != "" {
		if iEntries, errI := os.ReadDir(implicitDir); errI == nil {
			for _, e := range iEntries {
				name := e.Name()
				if stem, ok := extractUUIDArtifactStem(name); ok {
					implicitBySid[stem] = append(implicitBySid[stem], filepath.Join(implicitDir, name))
				}
			}
		}
	}

	if len(candidates) == 0 {
		return 0
	}

	// Gate 2: only clean session IDs recorded as owned by the gateway, except in a verified
	// dedicated sandbox where unrecorded orphan UUIDs older than >= 24h may also be reclaimed.
	gwSids := getKnownGatewaySids()
	if len(gwSids) == 0 && !dedicatedSandbox {
		return 0
	}

	// Gate 3: exclude any SID referenced by live or hibernated in-memory sessions.
	activeSids := make(map[string]bool)
	gs.mu.RLock()
	for _, s := range gs.sessions {
		if s == nil {
			continue
		}
		s.mu.Lock()
		if s.SessionID != "" {
			activeSids[strings.ToLower(s.SessionID)] = true
		}
		if s.HibernatedSessionID != "" {
			activeSids[strings.ToLower(s.HibernatedSessionID)] = true
		}
		s.mu.Unlock()
	}
	gs.mu.RUnlock()

	if now.IsZero() {
		now = time.Now()
	}
	const minProtectAge = 2 * time.Hour
	protect2hCutoff := now.Add(-minProtectAge)
	protect24hCutoff := now.Add(-24 * time.Hour)

	lstatRegular := func(p string) (os.FileInfo, bool, bool) {
		info, errL := os.Lstat(p)
		if errL != nil {
			if os.IsNotExist(errL) {
				return nil, false, true
			}
			return nil, false, false
		}
		if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
			return nil, true, false
		}
		return info, true, true
	}

	syncedUsage := false
	syncUsageOnce := func() {
		if syncedUsage {
			return
		}
		syncedUsage = true
		if stateSt, ok := gs.stateStore(); ok {
			stateSt.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, gs.BorrowReadOnlySessionDB)
		} else {
			st.SyncUsageStepsFromDir(convDir, gwSids)
		}
	}

	isUnreadableCorruptDB := func(path string) bool {
		// W3-04: probe cold expired conversation DBs strictly via pure-Go OpenSQLiteImage
		// without calling OpenReadOnlySQLite, avoiding temporary <sid>.db-shm creation and
		// cleanup TOCTOU races.
		if !gwstore.ProbeSQLiteImageReadable(path) {
			return true
		}
		_, okPure := ReadModelStepsFromSQLiteAfter(path, "HOST", gwSids, -1)
		return !okPure
	}

	type bundleMeta struct {
		hasPB         bool
		hasDB         bool
		hasWAL        bool
		hasSHM        bool
		hasBrain      bool
		hasAnnotation bool
		pbInfo        os.FileInfo
		dbInfo        os.FileInfo
		walInfo       os.FileInfo
		mtime         time.Time
		bytes         int64
		valid         bool
	}

	inspectBundle := func(sid string, countBytes bool) bundleMeta {
		pbPath := filepath.Join(convDir, sid+".pb")
		dbPath := filepath.Join(convDir, sid+".db")
		walPath := filepath.Join(convDir, sid+".db-wal")
		shmPath := filepath.Join(convDir, sid+".db-shm")

		pbInfo, hasPB, okPB := lstatRegular(pbPath)
		dbInfo, hasDB, okDB := lstatRegular(dbPath)
		walInfo, hasWAL, okWAL := lstatRegular(walPath)
		shmInfo, hasSHM, okSHM := lstatRegular(shmPath)
		if !okPB || !okDB || !okWAL || !okSHM {
			return bundleMeta{}
		}

		var total int64
		if countBytes {
			if hasPB {
				total += pbInfo.Size()
			}
			if hasDB {
				total += dbInfo.Size()
			}
			if hasWAL {
				total += walInfo.Size()
			}
			if hasSHM {
				total += shmInfo.Size()
			}
		}

		hasBrain := false
		var brainMtime time.Time
		if brainDir != "" {
			brainPath := filepath.Join(brainDir, sid)
			needTreeScan := countBytes || (!hasPB && !hasDB)
			if needTreeScan {
				bBytes, bMt, bOk := statTreeNoFollow(brainPath, 12, countBytes)
				if bOk {
					if bInfo, errB := os.Lstat(brainPath); errB == nil && bInfo.Mode()&os.ModeSymlink == 0 && bInfo.IsDir() {
						hasBrain = true
						brainMtime = bMt
						total += bBytes
					}
				}
			} else if bInfo, errB := os.Lstat(brainPath); errB == nil && bInfo.Mode()&os.ModeSymlink == 0 && bInfo.IsDir() {
				hasBrain = true
				brainMtime = bInfo.ModTime()
			}
		}

		hasAnnotation := false
		var annMtime time.Time
		for _, ap := range annotationsBySid[sid] {
			aBytes, aMt, aOk := statTreeNoFollow(ap, 4, countBytes)
			if !aOk {
				continue
			}
			hasAnnotation = true
			total += aBytes
			if aMt.After(annMtime) {
				annMtime = aMt
			}
		}

		if !hasPB && !hasDB && !hasBrain && !hasAnnotation {
			return bundleMeta{}
		}

		var latest time.Time
		if hasPB || hasDB {
			if hasPB && pbInfo.ModTime().After(latest) {
				latest = pbInfo.ModTime()
			}
			if hasDB && dbInfo.ModTime().After(latest) {
				latest = dbInfo.ModTime()
			}
			if hasWAL && walInfo.ModTime().After(latest) {
				latest = walInfo.ModTime()
			}
		} else {
			if hasBrain && brainMtime.After(latest) {
				latest = brainMtime
			}
			if hasAnnotation && annMtime.After(latest) {
				latest = annMtime
			}
		}

		return bundleMeta{
			hasPB:         hasPB,
			hasDB:         hasDB,
			hasWAL:        hasWAL,
			hasSHM:        hasSHM,
			hasBrain:      hasBrain,
			hasAnnotation: hasAnnotation,
			pbInfo:        pbInfo,
			dbInfo:        dbInfo,
			walInfo:       walInfo,
			mtime:         latest,
			bytes:         total,
			valid:         true,
		}
	}

	cleanedBrains := 0
	var cleanedGwSids []string
	var cleanedOrphanSids []string
	flushCleanedSids := func() {
		if len(cleanedGwSids) > 0 {
			if stateSt, ok := gs.stateStore(); ok {
				_ = stateSt.ClearCleanedConversationSids(cleanedGwSids)
			} else {
				for _, sid := range cleanedGwSids {
					st.ClearCleanedConversationSid(sid)
				}
			}
			cleanedGwSids = nil
		}
		if len(cleanedOrphanSids) > 0 {
			if stateSt, ok := gs.stateStore(); ok {
				for _, sid := range cleanedOrphanSids {
					stateSt.clearIngestCursorOnly(sid)
				}
			}
			cleanedOrphanSids = nil
		}
	}
	defer flushCleanedSids()

	evictBundle := func(sid string, bm bundleMeta, cutoff time.Time) bool {
		low := strings.ToLower(sid)
		pbPath := filepath.Join(convDir, sid+".pb")
		dbPath := filepath.Join(convDir, sid+".db")
		walPath := filepath.Join(convDir, sid+".db-wal")
		shmPath := filepath.Join(convDir, sid+".db-shm")

		// Gate 4b: if a non-empty analytics DB exists, ensure ingest_cursor is caught up first
		// (syncing usage steps at most ONCE per cleanup pass, and unwedging corrupt >24h DBs).
		if bm.hasDB && bm.dbInfo.Size() >= 100 {
			var walSize, walMtime int64
			if bm.hasWAL {
				walSize = bm.walInfo.Size()
				walMtime = bm.walInfo.ModTime().UnixNano()
			}
			if !st.IsCursorUpToDate(sid, bm.dbInfo.Size(), bm.dbInfo.ModTime().UnixNano(), walSize, walMtime) {
				syncUsageOnce()
				dbInfo2, hasDB2, okDB2 := lstatRegular(dbPath)
				walInfo2, hasWAL2, okWAL2 := lstatRegular(walPath)
				if !okDB2 || !okWAL2 || !hasDB2 {
					return false
				}
				var wSz2, wMt2 int64
				if hasWAL2 {
					wSz2 = walInfo2.Size()
					wMt2 = walInfo2.ModTime().UnixNano()
				}
				if !st.IsCursorUpToDate(sid, dbInfo2.Size(), dbInfo2.ModTime().UnixNano(), wSz2, wMt2) {
					if !dbInfo2.ModTime().Before(protect24hCutoff) || (hasWAL2 && !walInfo2.ModTime().Before(protect24hCutoff)) {
						return false
					}
					if !isUnreadableCorruptDB(dbPath) {
						return false
					}
					LogEvent("CONV_CLEANUP_CORRUPT_DB", "Unwedging unreadable expired conversation SQLite DB (>24h)", map[string]any{
						"sid":   sid,
						"bytes": dbInfo2.Size(),
					})
				}
			}
		}

		// Close the restore-vs-delete TOCTOU window under gs.mu.Lock(): re-verify active/hibernated
		// session references (case-insensitive, including HibernatedParkedCalls), re-Lstat primary/WAL
		// mtimes, and mark gs.cleaningSids[low] = true BEFORE releasing gs.mu to unlink files.
		gs.mu.Lock()
		isNowActive := false
		for _, s := range gs.sessions {
			if s == nil {
				continue
			}
			s.mu.Lock()
			if strings.EqualFold(s.SessionID, low) ||
				strings.EqualFold(s.HibernatedSessionID, low) ||
				((len(s.HibernatedParkedCalls) > 0 || len(s.HibernatedParkedCallIDs) > 0) && strings.EqualFold(s.HibernatedSessionID, low)) {
				isNowActive = true
			}
			s.mu.Unlock()
			if isNowActive {
				break
			}
		}
		if isNowActive {
			gs.mu.Unlock()
			return false
		}
		rePB, reHasPB, reOkPB := lstatRegular(pbPath)
		reDB, reHasDB, reOkDB := lstatRegular(dbPath)
		reWAL, reHasWAL, reOkWAL := lstatRegular(walPath)
		_, reHasSHM, reOkSHM := lstatRegular(shmPath)
		if !reOkPB || !reOkDB || !reOkWAL || !reOkSHM {
			gs.mu.Unlock()
			return false
		}
		if reHasPB || reHasDB {
			if (reHasPB && !rePB.ModTime().Before(cutoff)) ||
				(reHasDB && !reDB.ModTime().Before(cutoff)) ||
				(reHasWAL && !reWAL.ModTime().Before(cutoff)) {
				gs.mu.Unlock()
				return false
			}
		} else {
			reBM := inspectBundle(sid, false)
			if !reBM.valid || !reBM.mtime.Before(cutoff) {
				gs.mu.Unlock()
				return false
			}
		}
		if gs.cleaningSids == nil {
			gs.cleaningSids = make(map[string]bool)
		}
		gs.cleaningSids[low] = true
		gs.mu.Unlock()

		defer func() {
			gs.mu.Lock()
			delete(gs.cleaningSids, low)
			gs.mu.Unlock()
		}()

		removedConvAny := false
		removedAllPrimary := true
		for _, target := range []struct {
			path      string
			exists    bool
			isPrimary bool
		}{
			{pbPath, reHasPB, true},
			{dbPath, reHasDB, true},
			{walPath, reHasWAL, false},
			{shmPath, reHasSHM, false},
		} {
			if !target.exists {
				continue
			}
			if remErr := os.Remove(target.path); remErr == nil || os.IsNotExist(remErr) {
				removedConvAny = true
			} else if target.isPrimary {
				removedAllPrimary = false
			}
		}
		if reHasDB {
			GlobalDBCache.Delete(dbPath)
		}

		removedAuxAny := false
		if removedAllPrimary {
			if brainDir != "" {
				brainPath := filepath.Join(brainDir, sid)
				if !isWindowsCDrivePath(brainPath) {
					if bInfo, errB := os.Lstat(brainPath); errB == nil && bInfo.Mode()&os.ModeSymlink == 0 && bInfo.IsDir() {
						removeTreeNoFollow(brainPath, 12)
						if _, errAfter := os.Lstat(brainPath); os.IsNotExist(errAfter) {
							cleanedBrains++
							removedAuxAny = true
						}
					}
				}
			}
			unlinkExtra := func(paths []string) {
				for _, p := range paths {
					if isWindowsCDrivePath(p) {
						continue
					}
					fi, errL := os.Lstat(p)
					if errL != nil || fi.Mode()&os.ModeSymlink != 0 {
						continue
					}
					if fi.IsDir() {
						removeTreeNoFollow(p, 4)
						if _, errAfter := os.Lstat(p); os.IsNotExist(errAfter) {
							removedAuxAny = true
						}
					} else if fi.Mode().IsRegular() {
						if errR := os.Remove(p); errR == nil || os.IsNotExist(errR) {
							removedAuxAny = true
						}
					}
				}
			}
			unlinkExtra(annotationsBySid[sid])
			unlinkExtra(implicitBySid[sid])
		}

		succeeded := false
		if reHasPB || reHasDB {
			succeeded = removedConvAny && removedAllPrimary
		} else {
			succeeded = removedAuxAny
		}
		if succeeded {
			if gwSids[low] {
				cleanedGwSids = append(cleanedGwSids, sid)
			} else {
				cleanedOrphanSids = append(cleanedOrphanSids, sid)
			}
		}
		return succeeded
	}

	candList := make([]string, 0, len(candidates))
	for sid := range candidates {
		candList = append(candList, sid)
	}
	sort.Strings(candList)

	evicted := make(map[string]bool)
	cleanedByAge := 0
	cleanedBySize := 0

	// Phase 1: age-based cleanup (ConvKeepDays > 0).
	if keepDays > 0 {
		ageCutoff := now.Add(-time.Duration(keepDays) * 24 * time.Hour)
		if protect2hCutoff.Before(ageCutoff) {
			ageCutoff = protect2hCutoff
		}
		orphanAgeCutoff := ageCutoff
		if protect24hCutoff.Before(orphanAgeCutoff) {
			orphanAgeCutoff = protect24hCutoff
		}
		for _, sid := range candList {
			if gs.cleanupRunning.Load() && gs.isCleanupCanceled() {
				break
			}
			if activeSids[sid] {
				continue
			}
			var sidCutoff time.Time
			if gwSids[sid] {
				sidCutoff = ageCutoff
			} else if dedicatedSandbox {
				sidCutoff = orphanAgeCutoff
			} else {
				continue
			}
			bm := inspectBundle(sid, false)
			if !bm.valid || !bm.mtime.Before(sidCutoff) {
				continue
			}
			if evictBundle(sid, bm, sidCutoff) {
				evicted[sid] = true
				cleanedByAge++
			}
		}
	}

	// Phase 2: size-budget eviction (ConvMaxMB > 0) down to 90% low-watermark with hard 2h floor.
	if maxMB > 0 && !(gs.cleanupRunning.Load() && gs.isCleanupCanceled()) {
		maxBytes := int64(maxMB) * 1024 * 1024
		lowWatermarkBytes := (maxBytes * 9) / 10

		type sizeCandidate struct {
			sid    string
			bm     bundleMeta
			cutoff time.Time
		}
		var totalBytes = nonCandidateConvBytes
		var evictable []sizeCandidate

		for _, sid := range candList {
			if evicted[sid] {
				continue
			}
			bm := inspectBundle(sid, true)
			if !bm.valid {
				continue
			}
			totalBytes += bm.bytes
			if activeSids[sid] {
				continue
			}
			var sidFloor time.Time
			if gwSids[sid] {
				sidFloor = protect2hCutoff
			} else if dedicatedSandbox {
				sidFloor = protect24hCutoff
			} else {
				continue
			}
			// Hard minProtectAge = 2h floor (24h for unrecorded sandbox orphans): never evict hot sessions.
			if !bm.mtime.Before(sidFloor) {
				continue
			}
			evictable = append(evictable, sizeCandidate{sid: sid, bm: bm, cutoff: sidFloor})
		}

		if totalBytes > maxBytes && len(evictable) > 0 {
			sort.Slice(evictable, func(i, j int) bool {
				if !evictable[i].bm.mtime.Equal(evictable[j].bm.mtime) {
					return evictable[i].bm.mtime.Before(evictable[j].bm.mtime)
				}
				return evictable[i].sid < evictable[j].sid
			})
			for _, sc := range evictable {
				if totalBytes <= lowWatermarkBytes {
					break
				}
				if gs.cleanupRunning.Load() && gs.isCleanupCanceled() {
					break
				}
				if evictBundle(sc.sid, sc.bm, sc.cutoff) {
					totalBytes -= sc.bm.bytes
					evicted[sc.sid] = true
					cleanedBySize++
				}
			}
		}
	}

	cleaned := cleanedByAge + cleanedBySize
	if cleaned > 0 {
		LogEvent("CONV_CLEANUP", fmt.Sprintf("Cleaned %d gateway conversation bundle(s) (age=%d, size=%d, keepDays=%d, maxMB=%d)", cleaned, cleanedByAge, cleanedBySize, keepDays, maxMB), map[string]any{
			"cleaned":       cleaned,
			"cleanedByAge":  cleanedByAge,
			"cleanedBySize": cleanedBySize,
			"cleanedBrains": cleanedBrains,
			"keepDays":      keepDays,
			"maxMB":         maxMB,
		})
	}
	return cleaned
}

// Remove only the mutable history suffix; never infer identity from content.
func explicitConversationIdentity(key string) string {
	if !strings.HasPrefix(key, "sid:") {
		return ""
	}
	if i := strings.LastIndex(key, ":u:"); i > 4 {
		return key[:i]
	}
	return ""
}

// stripSlotSuffix removes the "#N" concurrency-slot suffix that getOrCreateAvailableSession adds
// when the base slot is busy/parked. Slot sessions belong to the same conversation as the base key;
// without this their parked tool results never match, so every tool_use turn on a slot session
// spawns yet another cold-start slot and leaves the previous one orphaned (hot until ParkedTtl).
func stripSlotSuffix(key string) string {
	if i := strings.LastIndex(key, "#"); i > 0 {
		return key[:i]
	}
	return key
}

func sameConversationIdentity(a, b string) bool {
	a, b = stripSlotSuffix(a), stripSlotSuffix(b)
	if a == b {
		return true
	}
	id := explicitConversationIdentity(a)
	return id != "" && id == explicitConversationIdentity(b)
}

func extractFpAgentScope(key string) string {
	k := stripSlotSuffix(key)
	if !strings.HasPrefix(k, "fp:") {
		return "\x00"
	}
	if i := strings.Index(k, ":ag:"); i > 3 {
		rest := k[i+4:]
		if j := strings.LastIndex(rest, ":u:"); j >= 0 {
			return rest[:j]
		}
		return rest
	}
	return ""
}

func isCryptographicAcpToolCallID(id string) bool {
	if len(id) != 36 || !strings.HasPrefix(id, "acp_") {
		return false
	}
	for i := 4; i < len(id); i++ {
		c := id[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func (gs *GatewayServer) attachRestoredSessionLocked(restored *AcpProjectSession) *AcpProjectSession {
	if restored == nil {
		return nil
	}
	if existing, ok := gs.sessions[restored.ConvKey]; ok {
		return existing
	}
	targetSid := strings.ToLower(restored.HibernatedSessionID)
	if targetSid != "" {
		if gs.cleaningSids[targetSid] {
			restored.mu.Lock()
			restored.HibernatedSessionID = ""
			restored.clearHibernatedParkedCallsLocked()
			restored.syncPhaseLocked()
			restored.mu.Unlock()
			return nil
		}
		for _, s := range gs.sessions {
			if s == nil {
				continue
			}
			s.mu.Lock()
			dup := strings.EqualFold(s.SessionID, targetSid) || strings.EqualFold(s.HibernatedSessionID, targetSid)
			s.mu.Unlock()
			if dup {
				return nil
			}
		}
	}
	gs.bindSessionDeps(restored)
	restored.mu.Lock()
	restored.LastUsedAt = time.Now()
	contrib, seq := restored.captureGaugeContribLocked()
	restored.mu.Unlock()
	gs.sessions[restored.ConvKey] = restored
	gs.tenants[restored.TenantKey] = restored
	gs.applySessionGaugeContrib(restored, contrib, seq)
	if restored.HibernatedSessionID != "" {
		RegisterGatewaySessionID(restored.HibernatedSessionID)
	}
	return restored
}

func markSessionClaimedIfRequested(s *AcpProjectSession, claim bool) *AcpProjectSession {
	if s != nil && claim {
		s.mu.Lock()
		s.claimTurnLocked()
		s.mu.Unlock()
	}
	return s
}

func (gs *GatewayServer) getOrCreateAvailableSession(baseKey, cwd, sysText string, historyFp ...string) *AcpProjectSession {
	return gs.getOrCreateSessionWithMessages(baseKey, cwd, sysText, false, false, nil, historyFp...)
}

func (gs *GatewayServer) getOrCreateClaimedSession(baseKey, cwd, sysText string, historyFp ...string) *AcpProjectSession {
	return gs.getOrCreateSessionWithMessages(baseKey, cwd, sysText, true, false, nil, historyFp...)
}

func (gs *GatewayServer) getOrCreateClaimedSessionForMessages(baseKey, cwd, sysText, firstUserFp string, messages []map[string]any) *AcpProjectSession {
	return gs.getOrCreateSessionWithMessages(baseKey, cwd, sysText, true, false, messages, firstUserFp)
}

func (gs *GatewayServer) getOrCreateClaimedSessionForMessagesWithCompaction(baseKey, cwd, sysText, firstUserFp string, messages []map[string]any, isOneShotCompaction bool) *AcpProjectSession {
	return gs.getOrCreateSessionWithMessages(baseKey, cwd, sysText, true, isOneShotCompaction, messages, firstUserFp)
}

func (gs *GatewayServer) getOrCreateSessionInternal(baseKey, cwd, sysText string, claim bool, historyFp ...string) *AcpProjectSession {
	return gs.getOrCreateSessionWithMessages(baseKey, cwd, sysText, claim, false, nil, historyFp...)
}

func (gs *GatewayServer) getOrCreateSessionWithMessages(baseKey, cwd, sysText string, claim, isOneShotCompaction bool, messages []map[string]any, historyFp ...string) *AcpProjectSession {
	gs.mu.RLock()
	needBaseRestore := gs.sessions[baseKey] == nil
	gs.mu.RUnlock()

	var preRestoredBase *AcpProjectSession
	queriedBase := false
	if needBaseRestore {
		if stateSt, ok := gs.stateStore(); ok {
			preRestoredBase = stateSt.RestoreSingleSession(baseKey)
		}
		queriedBase = true
	}

	locked := false
	lock := func() {
		if !locked {
			gs.mu.Lock()
			locked = true
		}
	}
	unlock := func() {
		if locked {
			locked = false
			gs.mu.Unlock()
		}
	}
	defer unlock()

	lock()
	if preRestoredBase != nil && gs.sessions[baseKey] == nil {
		gs.attachRestoredSessionLocked(preRestoredBase)
	}

	// Parked compaction or mid-conversation system prompt drift updates HistoryFingerprint/SystemText, not ConvKey.
	// Only a unique FULL fingerprint within the same explicit identity can reuse that canonical session.
	if gs.sessions[baseKey] == nil && explicitConversationIdentity(baseKey) != "" && len(historyFp) > 0 && historyFp[0] != "" {
		fp0 := historyFp[0]
		turn1SingleFp := ""
		if len(messages) >= 2 && messages[1]["role"] == "user" {
			turn1SingleFp = computeFirstUserFingerprint(messages[:1])
		}
		findUniqueFpCandidateLocked := func() (*AcpProjectSession, bool) {
			var cand *AcpProjectSession
			for key, s := range gs.sessions {
				if !sameConversationIdentity(key, baseKey) {
					continue
				}
				s.mu.Lock()
				matchesTurn1 := turn1SingleFp != "" &&
					s.MessageCount == 2 && s.lastTurnAssistant &&
					(len(s.ParkedCalls) > 0 || len(s.HibernatedParkedCallIDs) > 0) &&
					s.HistoryFingerprint == turn1SingleFp
				matches := (s.HistoryFingerprint == fp0 || matchesTurn1) && s.MessageCount > 0 && s.Cwd == cwd
				s.mu.Unlock()
				if matches {
					if cand != nil {
						return nil, true
					}
					cand = s
				}
			}
			return cand, false
		}

		candidate, ambiguous := findUniqueFpCandidateLocked()
		if candidate == nil && !ambiguous {
			ident := explicitConversationIdentity(baseKey)
			unlock()
			var restored *AcpProjectSession
			if stateSt, ok := gs.stateStore(); ok {
				restored = stateSt.RestoreSessionByIdentityFingerprint(ident, cwd, sysText, fp0)
			}
			lock()
			if gs.sessions[baseKey] == nil {
				candidate, ambiguous = findUniqueFpCandidateLocked()
				if candidate == nil && !ambiguous && restored != nil {
					candidate = gs.attachRestoredSessionLocked(restored)
				}
			}
		}
		if candidate != nil && !ambiguous && candidate.IsAvailableForNewTurn() {
			LogEvent("SESSION_CONTINUITY", "Reused same-identity session after history key changed", map[string]any{"reason": "full_history_fingerprint_match"})
			return markSessionClaimedIfRequested(candidate, claim)
		}
		// Post-compaction continuation for explicit sid: clients (dual-locked by
		// isPostCompactionContinuation + recent rollover_compaction marker).
		if candidate == nil && !ambiguous && !isOneShotCompaction && isPostCompactionContinuation(messages) {
			now := time.Now()
			var compCand *AcpProjectSession
			compAmbiguous := false
			for key, s := range gs.sessions {
				if s == nil || !sameConversationIdentity(key, baseKey) {
					continue
				}
				s.mu.Lock()
				matchesComp := s.Cwd == cwd &&
					s.ForceRolloverNext &&
					s.ForceRolloverReason == "rollover_compaction" &&
					!s.lastCompactedAt.IsZero() &&
					now.Sub(s.lastCompactedAt) < 15*time.Minute
				s.mu.Unlock()
				if matchesComp {
					if compCand != nil {
						compAmbiguous = true
						break
					}
					compCand = s
				}
			}
			if compCand != nil && !compAmbiguous {
				compCand.mu.Lock()
				avail := compCand.isAvailableForNewTurnLocked()
				if avail && claim {
					compCand.claimTurnLocked()
				}
				compCand.mu.Unlock()
				if avail {
					LogEvent("SESSION_CONTINUITY", "Reused canonical sid session after compaction", map[string]any{
						"reason":  "post_compaction_sid_reuse",
						"convKey": compCand.ConvKey,
					})
					return compCand
				}
			}
		}
	}
	// Headerless ("fp:") clients hash the first 4KB of system prompt into ConvKey; if dynamic dates,
	// git status, or editor state mutate system on Turn 2+ (len(messages) >= 3), match the unique
	// headerless session sharing (agentScope, Cwd, HistoryFingerprint) and consistent message history.
	if gs.sessions[baseKey] == nil && strings.HasPrefix(baseKey, "fp:") && len(messages) >= 3 && len(historyFp) > 0 && historyFp[0] != "" {
		fp0 := historyFp[0]
		fpScope := extractFpAgentScope(baseKey)
		findUniqueHeaderlessCandidateLocked := func() (*AcpProjectSession, bool) {
			var cand *AcpProjectSession
			for key, s := range gs.sessions {
				if s == nil || !strings.HasPrefix(key, "fp:") || extractFpAgentScope(key) != fpScope {
					continue
				}
				s.mu.Lock()
				msgCnt := s.MessageCount
				lastAsst := s.lastTurnAssistant
				cancFp := s.cancelledHistoryFp
				matches := s.HistoryFingerprint == fp0 && msgCnt > 0 && len(messages) >= msgCnt && s.Cwd == cwd
				s.mu.Unlock()
				if !matches {
					continue
				}
				if lastAsst && messages[msgCnt-1]["role"] != "assistant" {
					continue
				}
				if cancelledHistoryDiverged(messages, msgCnt, lastAsst, cancFp) {
					continue
				}
				if cand != nil {
					return nil, true
				}
				cand = s
			}
			return cand, false
		}

		candidate, ambiguous := findUniqueHeaderlessCandidateLocked()
		if candidate == nil && !ambiguous {
			unlock()
			var restored *AcpProjectSession
			if stateSt, ok := gs.stateStore(); ok {
				restored = stateSt.RestoreFpSessionByHistoryFingerprint(fpScope, cwd, fp0, len(messages))
			}
			lock()
			if gs.sessions[baseKey] == nil {
				candidate, ambiguous = findUniqueHeaderlessCandidateLocked()
				if candidate == nil && !ambiguous && restored != nil {
					restored.mu.Lock()
					rCnt := restored.MessageCount
					rLastAsst := restored.lastTurnAssistant
					rCancFp := restored.cancelledHistoryFp
					restored.mu.Unlock()
					if rCnt > 0 && len(messages) >= rCnt && (!rLastAsst || messages[rCnt-1]["role"] == "assistant") && !cancelledHistoryDiverged(messages, rCnt, rLastAsst, rCancFp) {
						candidate = gs.attachRestoredSessionLocked(restored)
					}
				}
			}
		}
		if candidate != nil && !ambiguous && candidate.IsAvailableForNewTurn() {
			LogEvent("SESSION_CONTINUITY", "Reused headerless session after system prompt drift", map[string]any{"reason": "fp_history_continuity"})
			return markSessionClaimedIfRequested(candidate, claim)
		}
	}

	// Tier-3 reusable utility pool sessions (util:pool:*) intentionally serialize concurrent bursts
	// onto a single warm session via acquireTurnQueue instead of cloning #2..#8 cold workers.
	if isReusableUtilityConvKey(baseKey) {
		if existing, ok := gs.sessions[baseKey]; ok && existing != nil {
			return markSessionClaimedIfRequested(existing, claim)
		}
		created := NewAcpProjectSession(baseKey, cwd, sysText)
		gs.bindSessionDeps(created)
		gs.sessions[baseKey] = created
		gs.tenants[created.TenantKey] = created
		return markSessionClaimedIfRequested(created, claim)
	}

	for slot := 0; slot < 8; slot++ {
		slotKey := baseKey
		if slot > 0 {
			slotKey = fmt.Sprintf("%s#%d", baseKey, slot+1)
		}
		existing, ok := gs.sessions[slotKey]
		if !ok && (slot > 0 || !queriedBase) {
			if slot == 0 {
				queriedBase = true
			}
			unlock()
			var restored *AcpProjectSession
			if stateSt, ok := gs.stateStore(); ok {
				restored = stateSt.RestoreSingleSession(slotKey)
			}
			lock()
			existing, ok = gs.sessions[slotKey]
			if !ok && restored != nil {
				if attached := gs.attachRestoredSessionLocked(restored); attached != nil {
					existing, ok = attached, true
				}
			}
		}
		if !ok {
			created := NewAcpProjectSession(slotKey, cwd, sysText)
			gs.bindSessionDeps(created)
			gs.sessions[slotKey] = created
			gs.tenants[created.TenantKey] = created
			return markSessionClaimedIfRequested(created, claim)
		}
		if existing.IsAvailableForNewTurn() {
			return markSessionClaimedIfRequested(existing, claim)
		}
	}
	fallbackKey := fmt.Sprintf("%s#%s", baseKey, randomHex(2))
	fallback := NewAcpProjectSession(fallbackKey, cwd, sysText)
	gs.bindSessionDeps(fallback)
	gs.sessions[fallbackKey] = fallback
	gs.tenants[fallback.TenantKey] = fallback
	return markSessionClaimedIfRequested(fallback, claim)
}

func (gs *GatewayServer) findSessionWithParkedToolResult(baseKey string, messages []map[string]any) *AcpProjectSession {
	if len(messages) == 0 {
		return nil
	}
	trs := extractToolResultsFromMessages(messages)
	if len(trs) == 0 {
		return nil
	}
	basePrefix := stripSlotSuffix(baseKey)

	claimMatchedParked := func(s *AcpProjectSession) *AcpProjectSession {
		if s != nil {
			s.mu.Lock()
			s.orphanCapStreak = 0
			s.claimTurnLocked()
			s.mu.Unlock()
		}
		return s
	}

	waitAndRecheckClosing := func(closingCand *AcpProjectSession, requireCrypto bool) *AcpProjectSession {
		if closingCand == nil {
			return nil
		}
		closingCand.waitIfClosing(closingCand.effectiveCloseWaitTimeout())
		closingCand.mu.Lock()
		matched := false
		if closingCand.canResumeHibernatedParkedLocked() && !closingCand.isClosingOrAsyncLocked() {
			for _, tr := range trs {
				if requireCrypto && !isCryptographicAcpToolCallID(tr.ToolCallID) {
					continue
				}
				if closingCand.HibernatedParkedCallIDs[tr.ToolCallID] {
					matched = true
					break
				}
			}
		}
		if matched {
			closingCand.orphanCapStreak = 0
			closingCand.claimTurnLocked()
		}
		closingCand.mu.Unlock()
		if !matched {
			return nil
		}
		return closingCand
	}

	gs.mu.Lock()
	var candidate *AcpProjectSession
	for key, s := range gs.sessions {
		if s == nil || (stripSlotSuffix(key) != basePrefix && !sameConversationIdentity(key, baseKey)) {
			continue
		}
		s.mu.Lock()
		matched := false
		if !s.isClosingOrAsyncLocked() {
			for _, tr := range trs {
				if _, ok := s.ParkedCalls[tr.ToolCallID]; ok {
					matched = true
					break
				}
			}
		}
		s.mu.Unlock()
		if matched {
			if candidate != nil {
				gs.mu.Unlock()
				return nil
			}
			candidate = s
		}
	}
	if candidate != nil {
		claimed := claimMatchedParked(candidate)
		gs.mu.Unlock()
		return claimed
	}

	// Second pass: match parked tool IDs preserved when a slot session hibernated with keepResumeState
	// (or is currently in the CloseSession / async closing window with HibernatedParkedCallIDs already recorded).
	var closingCand *AcpProjectSession
	closingAmbiguous := false
	for key, s := range gs.sessions {
		if s == nil || (stripSlotSuffix(key) != basePrefix && !sameConversationIdentity(key, baseKey)) {
			continue
		}
		s.mu.Lock()
		matched := false
		matchedClosing := false
		if s.canResumeHibernatedParkedLocked() && !s.isClosingOrAsyncLocked() {
			for _, tr := range trs {
				if s.HibernatedParkedCallIDs[tr.ToolCallID] {
					matched = true
					break
				}
			}
		} else if s.isClosingOrAsyncLocked() && len(s.HibernatedParkedCallIDs) > 0 {
			for _, tr := range trs {
				if s.HibernatedParkedCallIDs[tr.ToolCallID] {
					matchedClosing = true
					break
				}
			}
		}
		s.mu.Unlock()
		if matched {
			if candidate != nil {
				gs.mu.Unlock()
				return nil
			}
			candidate = s
		} else if matchedClosing {
			if closingCand != nil {
				closingAmbiguous = true
			} else {
				closingCand = s
			}
		}
	}
	if candidate != nil {
		claimed := claimMatchedParked(candidate)
		gs.mu.Unlock()
		return claimed
	}
	if closingCand != nil && !closingAmbiguous {
		gs.mu.Unlock()
		if resumed := waitAndRecheckClosing(closingCand, false); resumed != nil {
			return resumed
		}
		gs.mu.Lock()
	}

	// Third/fourth pass for headerless ("fp:") sessions whose system prompt drifted while a
	// cryptographic gateway-issued "acp_<32hex>" tool_use ID was parked on the client.
	if strings.HasPrefix(baseKey, "fp:") {
		hasCryptoID := false
		for _, tr := range trs {
			if isCryptographicAcpToolCallID(tr.ToolCallID) {
				hasCryptoID = true
				break
			}
		}
		if hasCryptoID {
			fpScope := extractFpAgentScope(baseKey)
			for key, s := range gs.sessions {
				if s == nil || !strings.HasPrefix(key, "fp:") || extractFpAgentScope(key) != fpScope {
					continue
				}
				s.mu.Lock()
				matched := false
				if !s.isClosingOrAsyncLocked() {
					for _, tr := range trs {
						if isCryptographicAcpToolCallID(tr.ToolCallID) {
							if _, ok := s.ParkedCalls[tr.ToolCallID]; ok {
								matched = true
								break
							}
						}
					}
				}
				s.mu.Unlock()
				if matched {
					if candidate != nil {
						gs.mu.Unlock()
						return nil
					}
					candidate = s
				}
			}
			if candidate != nil {
				claimed := claimMatchedParked(candidate)
				gs.mu.Unlock()
				return claimed
			}
			closingCand = nil
			closingAmbiguous = false
			for key, s := range gs.sessions {
				if s == nil || !strings.HasPrefix(key, "fp:") || extractFpAgentScope(key) != fpScope {
					continue
				}
				s.mu.Lock()
				matched := false
				matchedClosing := false
				if s.canResumeHibernatedParkedLocked() && !s.isClosingOrAsyncLocked() {
					for _, tr := range trs {
						if isCryptographicAcpToolCallID(tr.ToolCallID) && s.HibernatedParkedCallIDs[tr.ToolCallID] {
							matched = true
							break
						}
					}
				} else if s.isClosingOrAsyncLocked() && len(s.HibernatedParkedCallIDs) > 0 {
					for _, tr := range trs {
						if isCryptographicAcpToolCallID(tr.ToolCallID) && s.HibernatedParkedCallIDs[tr.ToolCallID] {
							matchedClosing = true
							break
						}
					}
				}
				s.mu.Unlock()
				if matched {
					if candidate != nil {
						gs.mu.Unlock()
						return nil
					}
					candidate = s
				} else if matchedClosing {
					if closingCand != nil {
						closingAmbiguous = true
					} else {
						closingCand = s
					}
				}
			}
			if candidate != nil {
				claimed := claimMatchedParked(candidate)
				gs.mu.Unlock()
				return claimed
			}
			if closingCand != nil && !closingAmbiguous {
				gs.mu.Unlock()
				return waitAndRecheckClosing(closingCand, true)
			}
		}
	}
	claimed := claimMatchedParked(candidate)
	gs.mu.Unlock()
	return claimed
}

// findAbandonedParkedSessionForExplicitIdentity reclaims a unique idle-parked session for an
// explicit-identity client ("sid:...") when the client aborted its pending tool_use and sent a
// new user turn without matching tool_result, preventing orphaned relay burn and slot sharding.
// Requires matching Cwd and first-user HistoryFingerprint (unless compacted) so parallel subagents
// sharing a parent x-claude-code-session-id never hijack or kill the parent's parked tool session,
// while dirty git-status / timestamp drift in SystemText still reclaims cleanly.
func (gs *GatewayServer) findAbandonedParkedSessionForExplicitIdentity(baseKey, cwd, sysText, firstUserFp, turn1SingleFp string, isExplicitCompacted bool) *AcpProjectSession {
	if explicitConversationIdentity(baseKey) == "" {
		return nil
	}
	gs.mu.Lock()
	defer gs.mu.Unlock()
	var parkedCand *AcpProjectSession
	for key, s := range gs.sessions {
		if s == nil || !sameConversationIdentity(key, baseKey) {
			continue
		}
		s.mu.Lock()
		turn1Match := turn1SingleFp != "" && s.MessageCount == 2 && s.lastTurnAssistant && len(s.ParkedCalls) > 0 && s.HistoryFingerprint == turn1SingleFp
		sameScope := s.Cwd == cwd && (isExplicitCompacted ||
			(firstUserFp != "" && s.HistoryFingerprint == firstUserFp) ||
			turn1Match ||
			(s.MessageCount <= 2 && (stripSlotSuffix(key) == stripSlotSuffix(baseKey) || s.SystemText == sysText || s.InitialSystemText == sysText)))
		busy := s.isActivelyWorkingLocked()
		hasParked := len(s.ParkedCalls) > 0
		s.mu.Unlock()
		if !sameScope {
			continue
		}
		if busy {
			return nil
		}
		if hasParked {
			if parkedCand != nil {
				return nil
			}
			parkedCand = s
		}
	}
	return markSessionClaimedIfRequested(parkedCand, true)
}

func isKeepalivePingRequest(messages []map[string]any) bool {
	if len(messages) == 0 {
		return false
	}
	lastMsg := messages[len(messages)-1]
	role, _ := lastMsg["role"].(string)
	if role != "user" || messagesContainToolBlocks(messages[len(messages)-1:]) {
		return false
	}
	txt := strings.TrimSpace(formatSingleMessageText(lastMsg))
	return len(txt) <= 200 && strings.HasPrefix(txt, "Automated prompt-cache keep-alive ping")
}

func (gs *GatewayServer) findSessionWithDetachedTurn(baseKey, cwd, sysText, toolFp, reqFp, firstUserFp string, msgCount int) (*AcpProjectSession, bool) {
	var fn func() string
	if reqFp != "" {
		fn = func() string { return reqFp }
	}
	return gs.findSessionWithDetachedTurnLazy(baseKey, cwd, sysText, toolFp, fn, firstUserFp, msgCount)
}

func (gs *GatewayServer) findSessionWithDetachedTurnLazy(baseKey, cwd, sysText, toolFp string, reqFpFn func() string, firstUserFp string, msgCount int) (*AcpProjectSession, bool) {
	baseStripped := stripSlotSuffix(baseKey)
	isFpBase := strings.HasPrefix(baseKey, "fp:")
	baseFpScope := ""
	if isFpBase {
		baseFpScope = extractFpAgentScope(baseKey)
	}

	type detachedScopeCand struct {
		key    string
		sess   *AcpProjectSession
		sameId bool
	}

	gs.mu.RLock()
	var scopeCands []detachedScopeCand
	for key, s := range gs.sessions {
		if s == nil {
			continue
		}
		sameId := sameConversationIdentity(key, baseKey)
		sameFpScope := !sameId && isFpBase && strings.HasPrefix(key, "fp:") && extractFpAgentScope(key) == baseFpScope && reqFpFn != nil
		if !sameId && !sameFpScope {
			continue
		}
		scopeCands = append(scopeCands, detachedScopeCand{key: key, sess: s, sameId: sameId})
	}
	gs.mu.RUnlock()
	if len(scopeCands) == 0 {
		return nil, false
	}

	type detachedHit struct {
		key       string
		sess      *AcpProjectSession
		sameId    bool
		detReqFp  string
		detMsgCnt int
		cwd       string
		msgCount  int
		histFp    string
		sysText   string
		initSys   string
		toolFp    string
	}
	var detHits []detachedHit
	for _, sc := range scopeCands {
		s := sc.sess
		s.mu.Lock()
		det := s.detachedTurn
		if det != nil {
			detHits = append(detHits, detachedHit{
				key:       sc.key,
				sess:      s,
				sameId:    sc.sameId,
				detReqFp:  det.reqFp,
				detMsgCnt: det.msgCount,
				cwd:       s.Cwd,
				msgCount:  s.MessageCount,
				histFp:    s.HistoryFingerprint,
				sysText:   s.SystemText,
				initSys:   s.InitialSystemText,
				toolFp:    s.ToolFingerprint,
			})
		}
		s.mu.Unlock()
	}
	if len(detHits) == 0 {
		return nil, false
	}

	reqFp := ""
	if reqFpFn != nil {
		reqFp = reqFpFn()
	}
	var supersedeCand *AcpProjectSession
	for _, h := range detHits {
		if reqFp != "" && h.detReqFp == reqFp && h.cwd == cwd {
			return h.sess, true
		}
		if supersedeCand == nil && h.sameId {
			sameEntryKey := stripSlotSuffix(h.key) == baseStripped
			sameHist := firstUserFp != "" && h.histFp != "" && firstUserFp == h.histFp
			sameTurn1Harness := h.msgCount == 0 && h.detMsgCnt <= 1 &&
				h.cwd == cwd && (h.sysText == sysText || h.initSys == sysText) &&
				(h.toolFp == "" || h.toolFp == toolFp)
			if sameEntryKey || sameHist || sameTurn1Harness {
				supersedeCand = h.sess
			}
		}
	}
	if supersedeCand != nil {
		return supersedeCand, false
	}
	return nil, false
}

func (gs *GatewayServer) findSessionWithActiveTurn(baseKey, cwd, reqFp string) (*AcpProjectSession, context.CancelFunc) {
	if reqFp == "" {
		return nil, nil
	}
	return gs.findSessionWithActiveTurnLazy(baseKey, cwd, func() string { return reqFp })
}

func (gs *GatewayServer) findSessionWithActiveTurnLazy(baseKey, cwd string, reqFpFn func() string) (*AcpProjectSession, context.CancelFunc) {
	if reqFpFn == nil {
		return nil, nil
	}
	baseStripped := stripSlotSuffix(baseKey)
	isFpBase := strings.HasPrefix(baseKey, "fp:")
	baseFpScope := ""
	if isFpBase {
		baseFpScope = extractFpAgentScope(baseKey)
	}

	gs.mu.RLock()
	var cands []*AcpProjectSession
	for key, s := range gs.sessions {
		if s == nil {
			continue
		}
		sameScope := stripSlotSuffix(key) == baseStripped || sameConversationIdentity(key, baseKey) ||
			(isFpBase && strings.HasPrefix(key, "fp:") && extractFpAgentScope(key) == baseFpScope)
		if sameScope {
			cands = append(cands, s)
		}
	}
	gs.mu.RUnlock()
	if len(cands) == 0 {
		return nil, nil
	}

	var reqFp string
	reqFpResolved := false
	for _, s := range cands {
		s.mu.Lock()
		eligible := s.Cwd == cwd && s.detachedTurn == nil && s.activeTurn != nil &&
			s.activeTurn.CanSoftDetach() && s.activeReqCancel != nil && !s.closing
		eagerFp := s.activeTurnReqFp
		s.mu.Unlock()
		if !eligible {
			continue
		}
		var activeTok uint64
		var activeFp string
		if eagerFp != "" {
			activeFp = eagerFp
		} else {
			tok, fn := gs.getActiveReqFpEntry(s)
			if fn == nil {
				continue
			}
			activeTok = tok
			activeFp = fn()
		}
		if activeFp == "" {
			continue
		}
		if !reqFpResolved {
			reqFp = reqFpFn()
			reqFpResolved = true
		}
		if reqFp == "" || activeFp != reqFp {
			continue
		}

		s.mu.Lock()
		stillEligible := s.Cwd == cwd && s.detachedTurn == nil && s.activeTurn != nil &&
			s.activeTurn.CanSoftDetach() && s.activeReqCancel != nil && !s.closing
		sameTurn := false
		if stillEligible {
			if eagerFp != "" {
				sameTurn = s.activeTurnReqFp == reqFp
			} else {
				sameTurn = s.activeTurnReqFp == reqFp || (s.activeTurnReqFp == "" && gs.activeReqFpTokenMatches(s, activeTok))
			}
		}
		var cancelFn context.CancelFunc
		if stillEligible && sameTurn {
			if s.activeTurnReqFp == "" {
				s.activeTurnReqFp = reqFp
			}
			s.coalesceHandoff = true
			s.claimTurnLocked()
			cancelFn = s.activeReqCancel
		}
		s.mu.Unlock()
		if stillEligible && sameTurn && cancelFn != nil {
			return s, cancelFn
		}
	}
	return nil, nil
}

func setSessionPendingSystemLocked(s *AcpProjectSession, rawSys, sysText string) {
	if sysText != s.SystemText {
		s.pendingSystemText = sysText
		s.pendingRawSystemText = rawSys
		s.hasPendingSystem = true
		return
	}
	s.pendingSystemText = ""
	s.pendingRawSystemText = ""
	s.hasPendingSystem = false
	if s.RawSystemText == "" && rawSys != "" {
		s.RawSystemText = rawSys
	}
}

func maybeHibernateStandaloneCompaction(sess *AcpProjectSession, res TurnResult, err error) {
	finishOneShotCompaction(sess, res, err, false, true, nil)
}

func finishOneShotCompaction(sess *AcpProjectSession, res TurnResult, err error, handedOff, isStandalone bool, targetRef *compactionTargetRef) {
	if handedOff {
		return
	}
	clean := sess != nil && err == nil && !isSoftDetachedErr(err) && !sess.HasDetachedTurn() &&
		len(res.ToolCalls) == 0 && res.FailedNotice == "" && DetectAntigravitySoftError(res.Text) == nil &&
		res.SessionID != ""
	if !clean {
		if !isSoftDetachedErr(err) {
			targetRef.release()
		}
		return
	}
	keepInPlaceSidMarker := !isStandalone && targetRef == nil && explicitConversationIdentity(sess.ConvKey) != ""
	hibReason := "oneshot_compaction_summary"
	if keepInPlaceSidMarker {
		hibReason = "oneshot_compaction_summary_sid"
	}
	sess.HibernateIfSession(res.SessionID, hibReason)
	if targetRef != nil {
		targetRef.release()
		targetRef.sess.supersedeAsCompactionTarget(targetRef.sid, targetRef.markSidRollover)
	}
}

func (gs *GatewayServer) findPreCompactionTarget(compSess *AcpProjectSession, baseKey, cwd, firstUserFp string, isStandalone bool, clientIdent ClientIdentity, messages []map[string]any) *compactionTargetRef {
	if gs == nil || compSess == nil || len(messages) == 0 {
		return nil
	}
	type candInfo struct {
		sess      *AcpProjectSession
		convKey   string
		sid       string
		cwd       string
		historyFp string
		clientID  string
		anchors   sessionContentAnchors
	}
	gs.mu.RLock()
	rawSessions := make([]*AcpProjectSession, 0, len(gs.sessions))
	for key, s := range gs.sessions {
		if s == nil || s == compSess || strings.HasPrefix(key, "util:") {
			continue
		}
		rawSessions = append(rawSessions, s)
	}
	gs.mu.RUnlock()

	cands := make([]candInfo, 0, len(rawSessions))
	for _, s := range rawSessions {
		s.mu.Lock()
		p := s.syncPhaseLocked()
		eligible := !s.isWafBisectProbe && s.SessionID != "" && s.MessageCount >= 2 && (p == PhaseIdle || p == PhaseHotParked)
		if !eligible {
			s.mu.Unlock()
			continue
		}
		info := candInfo{
			sess:      s,
			convKey:   s.ConvKey,
			sid:       s.SessionID,
			cwd:       s.Cwd,
			historyFp: s.HistoryFingerprint,
			clientID:  s.ClientID,
			anchors:   s.contentAnchors,
		}
		s.mu.Unlock()
		cands = append(cands, info)
	}
	if len(cands) == 0 {
		return nil
	}

	// Branch 1: explicit sid: non-standalone compaction (e.g. Claude Code / Codex) ->
	// deterministic match by sameConversationIdentity + Cwd + HistoryFingerprint.
	if explicitConversationIdentity(baseKey) != "" && !isStandalone {
		if firstUserFp == "" {
			return nil
		}
		var matched *candInfo
		for i := range cands {
			c := &cands[i]
			if sameConversationIdentity(c.convKey, baseKey) && c.cwd == cwd && c.historyFp == firstUserFp {
				if matched != nil {
					return nil
				}
				matched = c
			}
		}
		if matched == nil {
			return nil
		}
		return matched.sess.addCompactionPendingLease(matched.sid, 5*time.Minute, true)
	}

	// Branch 1b: headerless fp: non-standalone compaction (e.g. headerless Claude Code / Roo / Cline
	// / OpenCode splitting onto #2 while S1 is parked) -> deterministic unique match by fpScope + Cwd + HistoryFingerprint.
	if explicitConversationIdentity(baseKey) == "" && strings.HasPrefix(baseKey, "fp:") && !isStandalone && firstUserFp != "" {
		fpScope := extractFpAgentScope(baseKey)
		var matched *candInfo
		ambiguous := false
		for i := range cands {
			c := &cands[i]
			if !strings.HasPrefix(c.convKey, "fp:") || extractFpAgentScope(c.convKey) != fpScope {
				continue
			}
			if clientIdent.Known && isKnownSpecificClientID(c.clientID) && c.clientID != clientIdent.ID {
				continue
			}
			if c.cwd == cwd && c.historyFp == firstUserFp {
				if matched != nil {
					ambiguous = true
					break
				}
				matched = c
			}
		}
		if ambiguous {
			return nil
		}
		if matched != nil {
			return matched.sess.addCompactionPendingLease(matched.sid, 5*time.Minute, false)
		}
	}

	// Branch 2 & 3: content-anchor unique matching inside the compaction corpus.
	corpus := extractCompactionSearchCorpus(messages)
	if corpus == "" {
		return nil
	}
	var filtered []candInfo
	markSid := false
	if explicitConversationIdentity(baseKey) != "" {
		// Branch 2: explicit sid: standalone compaction -> restrict to sameConversationIdentity
		// and require content-anchor match so a shared-sid parked parent is never hijacked.
		markSid = true
		for _, c := range cands {
			if sameConversationIdentity(c.convKey, baseKey) && len(c.anchors.Anchors) > 0 {
				filtered = append(filtered, c)
			}
		}
	} else if strings.HasPrefix(baseKey, "fp:") {
		// Branch 3: headerless fp: compaction (e.g. Pi) -> scope to same fp agentScope and
		// non-conflicting known specific ClientID; ignore Cwd on standalone compaction (often /tmp).
		fpScope := extractFpAgentScope(baseKey)
		for _, c := range cands {
			if !strings.HasPrefix(c.convKey, "fp:") || extractFpAgentScope(c.convKey) != fpScope {
				continue
			}
			if clientIdent.Known && isKnownSpecificClientID(c.clientID) && c.clientID != clientIdent.ID {
				continue
			}
			if !isStandalone && c.cwd != cwd {
				continue
			}
			if len(c.anchors.Anchors) > 0 {
				filtered = append(filtered, c)
			}
		}
	}
	if len(filtered) == 0 {
		return nil
	}

	// Deduplicate shared template anchors appearing across >=2 live candidates.
	anchorFreq := make(map[string]int, len(filtered)*4)
	for _, c := range filtered {
		seen := make(map[string]bool, len(c.anchors.Anchors))
		for _, a := range c.anchors.Anchors {
			if !seen[a] {
				seen[a] = true
				anchorFreq[a]++
			}
		}
	}

	var winner *candInfo
	for i := range filtered {
		c := &filtered[i]
		primaryHits := 0
		totalHits := 0
		for idx, a := range c.anchors.Anchors {
			if anchorFreq[a] >= 2 {
				continue
			}
			if strings.Contains(corpus, a) {
				totalHits++
				if idx < c.anchors.PrimaryCount {
					primaryHits++
				}
			}
		}
		if primaryHits >= 1 || totalHits >= 2 {
			if winner != nil {
				return nil // ambiguous: never risk killing a sibling session
			}
			winner = c
		}
	}
	if winner == nil {
		return nil
	}
	return winner.sess.addCompactionPendingLease(winner.sid, 5*time.Minute, markSid)
}

// precomputedToolsCatalogMatchesBody verifies that body["tools"] has not been replaced post-decode
// so consumers can safely reuse PrecomputedToolsCatalog without re-hashing the map tree.
func precomputedToolsCatalogMatchesBody(tc PrecomputedToolsCatalog, rawTools any) bool {
	if tc.ToolFp == "" {
		return false
	}
	if rawTools == nil {
		return len(tc.Catalog) == 0
	}
	arr, ok := rawTools.([]any)
	if !ok {
		return false
	}
	if len(arr) == 0 {
		return len(tc.Catalog) == 0
	}
	proj := projectedToolsBodyForCatalog(tc.Catalog, tc.ToolFp)
	if len(arr) != len(proj) || len(proj) == 0 {
		return false
	}
	// O(1) fast path: exact slice backing-array match from decodeHotAPIRequestBody.
	if &arr[0] == &proj[0] {
		return true
	}
	// Secondary path: copied projected slice (/v1/responses without custom tools) or Gemini
	// pre-normalized tools where each element is an untyped {name, description, input_schema} map.
	for i, item := range arr {
		m, okM := item.(map[string]any)
		if !okM {
			return false
		}
		if m["type"] != nil || m["parameters"] != nil {
			return false
		}
		if _, hasIS := m["input_schema"]; !hasIS {
			return false
		}
		pm, _ := proj[i].(map[string]any)
		if pm == nil {
			return false
		}
		n1, _ := m["name"].(string)
		n2, _ := pm["name"].(string)
		if n1 == "" || strings.TrimSpace(n1) != n2 {
			return false
		}
	}
	return true
}

func (gs *GatewayServer) tryDrainAndStopEngineForBinarySwitch(eng acp.Engine) bool {
	if gs == nil || eng == nil || !acpBinarySwitchPendingOn(eng) {
		return false
	}
	gs.prepareBinarySwitch()
	gs.workerAdmitMu.Lock()
	canStop := acpBinarySwitchPendingOn(eng) &&
		promptsInFlightCount() == 0 &&
		eng.IsAlive() &&
		!eng.IsBooting() &&
		gs.countTotalLiveWorkers() == 0 &&
		!gs.hasBusyOrSpawningSessions()
	if canStop {
		if se, ok := eng.(*SharedAcpEngine); ok && se != nil {
			canStop = !se.hasPendingRPCs() && !se.hasSessionListeners()
		}
	}
	if canStop {
		gs.engineIdleSinceNs.Store(0)
		eng.StopEngine()
	}
	gs.workerAdmitMu.Unlock()
	if canStop {
		LogEvent("ACP_BINARY_SWITCHED", "Stopped the engine for a new agy binary; the next request starts it", eng.BinaryInfo())
		publishEngineInfo()
	}
	return canStop
}

func (gs *GatewayServer) HandleMessagesRequest(r *http.Request, body map[string]any, messages []map[string]any, onDelta func(DeltaChunk)) (outRes TurnResult, outErr error) {
	recordMonitorTripActivity("")
	defer recordMonitorTripActivity("")
	ctx := context.Background()
	if r != nil {
		ctx = r.Context()
	}
	var finishDeltaGuard func()
	ctx, onDelta, finishDeltaGuard = guardDeltaCallback(ctx, onDelta)
	defer finishDeltaGuard()
	rawSys := rawSystemText(body["system"])
	var sysText string
	if CleanroomExemptPi && DetectClientIdentity(r, body, "", rawSys, rawSys, body["tools"]).ID == "pi" {
		sysText = rawSys
	} else {
		sysText = PruneClientSystemPrompt(rawSys)
	}
	cwd := extractCwdFromSystem(sysText, messages)
	var toolsCatalog []ToolDef
	var toolFp string
	var toolDigests []string
	if precomp, ok := precomputedToolsCatalogFromContext(ctx); ok && precomputedToolsCatalogMatchesBody(precomp, body["tools"]) {
		toolsCatalog, toolFp, toolDigests = precomp.Catalog, precomp.ToolFp, precomp.ToolDigests
	} else {
		toolsCatalog, toolFp, toolDigests = sanitizeAndHashTools(body["tools"])
	}
	isStandaloneCompaction := isStandaloneCompactionSummary(sysText, toolsCatalog, messages)
	ctx = withStandaloneCompaction(ctx, isStandaloneCompaction)
	modelStr, _ := body["model"].(string)
	sel := ResolveRequestedModel(modelStr, body)
	if isSessionNamingUtility(sysText, toolsCatalog, messages) && !sel.ExplicitTier && (sel.Model == nil || sel.Model.FixedTier == "") {
		sel.Tier = "low"
	}
	thoughtLevel := sel.Tier
	modelID := modelStr
	if sel.Model != nil && sel.Model.ID != "" {
		modelID = sel.Model.ID
	}
	defer func() {
		if meta, ok := routedAccountMetaFromRequest(r); ok && !meta.skipHealth.Load() {
			checkErr := outErr
			if checkErr == nil {
				if softErr := DetectAntigravitySoftError(outRes.Text); softErr != nil {
					checkErr = softErr
				}
			}
			meta.outcomeRecorded.Store(true)
			if checkErr != nil {
				sc, eType, rAfter, eMsg := classifyUpstreamError(checkErr)
				hdrVal := ""
				if rAfter {
					hdrVal = extractRetryAfterHeaderValue(eMsg)
				}
				GlobalAccountManager.RecordAccountOutcome(meta.accountID, modelID, sc, eType, hdrVal, eMsg)
			} else {
				GlobalAccountManager.RecordAccountOutcome(meta.accountID, modelID, http.StatusOK, "", "", "")
			}
		}
	}()
	if allAttachments := collectCanonicalMediaRelayAttachments(messages); len(allAttachments) > 0 {
		latestAttachments := collectLatestTurnMediaRelayAttachments(messages)
		latestMediaBytes := 0
		latestExceedsSingle20MiB := false
		maxSingleLatestMediaBytes := 0
		for _, att := range latestAttachments {
			n := att.decodedBytes
			if n <= 0 && len(att.rawBytes) > 0 {
				n = len(att.rawBytes)
			}
			if n > maxSingleLatestMediaBytes {
				maxSingleLatestMediaBytes = n
			}
			if n > nativeAcpMaxSingleMediaBytes {
				latestExceedsSingle20MiB = true
			}
			latestMediaBytes += n
		}
		latestImgBytes := 0
		startIdx := latestTurnStartIndex(messages)
		for i := startIdx; i < len(messages); i++ {
			_, b := countMessageImagesAndBytes(messages[i])
			latestImgBytes += b
		}
		latestCombinedBytes := latestImgBytes + latestMediaBytes
		latestCombinedOver30MiB := len(latestAttachments) > 0 && latestCombinedBytes > nativeAcpMaxPromptMediaBytes
		latestFitsNative := !latestExceedsSingle20MiB && !latestCombinedOver30MiB

		hasTools := len(toolsCatalog) > 0 || requestHasClientToolsForMediaWithContext(ctx, body, messages)
		isGemini := isGeminiModelInfo(sel.Model)
		nativeEnabled := isGemini && effectiveNativeAcpMultimodalEnabled()

		probeNativeSupported := func() (bool, error) {
			eng := gs.engine()
			if eng == nil {
				return false, nil
			}
			gs.tryDrainAndStopEngineForBinarySwitch(eng)
			if bootErr := eng.EnsureStarted(); bootErr != nil {
				return false, bootErr
			}
			return eng.Capabilities().SupportsNativeMultimodal(), nil
		}

		totalAllBytes := 0
		allPDF := true
		for _, att := range allAttachments {
			n := att.decodedBytes
			if n <= 0 && len(att.rawBytes) > 0 {
				n = len(att.rawBytes)
			}
			totalAllBytes += n
			if normalizeMimeBase(att.mimeType) != "application/pdf" {
				allPDF = false
			}
		}

		if latestCombinedOver30MiB && !latestExceedsSingle20MiB {
			nativeSupported := false
			if nativeEnabled {
				var bootErr error
				nativeSupported, bootErr = probeNativeSupported()
				if bootErr != nil {
					return TurnResult{}, bootErr
				}
			}
			wsMediaCanAccept := !hasTools && effectiveMediaRelayEnabled() && isGemini &&
				(effectiveMediaRelayMaxBytes() <= 0 || totalAllBytes <= effectiveMediaRelayMaxBytes())
			if nativeSupported || !wsMediaCanAccept {
				return TurnResult{}, newMMError(http.StatusRequestEntityTooLarge, "messages",
					fmt.Sprintf("latest turn combined media and images (%d bytes) exceed %d byte prompt limit", latestCombinedBytes, nativeAcpMaxPromptMediaBytes))
			}
		}
		if latestExceedsSingle20MiB && (!effectiveMediaRelayEnabled() || hasTools || !isGemini) {
			return TurnResult{}, newMMError(http.StatusRequestEntityTooLarge, "messages",
				fmt.Sprintf("media attachment (%d bytes) exceeds %d byte native single-item limit", maxSingleLatestMediaBytes, nativeAcpMaxSingleMediaBytes))
		}

		canUseNative := false
		if nativeEnabled && latestFitsNative {
			var bootErr error
			canUseNative, bootErr = probeNativeSupported()
			if bootErr != nil {
				return TurnResult{}, bootErr
			}
		}

		if canUseNative {
			mimes := make([]string, 0, len(latestAttachments))
			for _, att := range latestAttachments {
				mimes = append(mimes, att.mimeType)
			}
			LogEvent("NATIVE_MULTIMODAL_USED", "Dispatching Gemini multimodal request via native ACP prompt blocks", map[string]any{
				"count":      len(latestAttachments),
				"totalBytes": latestMediaBytes,
				"mimes":      mimes,
				"hasTools":   hasTools,
				"model":      modelID,
			})
		} else {
			if !hasTools && effectiveMediaRelayEnabled() && isGemini {
				if maxFiles := effectiveMediaRelayMaxFiles(); maxFiles > 0 && len(allAttachments) > maxFiles {
					return TurnResult{}, newMMError(http.StatusBadRequest, "messages",
						fmt.Sprintf("media attachment count (%d) exceeds limit of %d files", len(allAttachments), maxFiles))
				}
				if maxBytes := effectiveMediaRelayMaxBytes(); maxBytes > 0 && totalAllBytes > maxBytes {
					return TurnResult{}, newMMError(http.StatusRequestEntityTooLarge, "messages",
						fmt.Sprintf("total media attachments size (%d bytes) exceeds %d byte limit", totalAllBytes, maxBytes))
				}
				return gs.RunMediaRelayTurn(ctx, r, body, messages, sysText, sel, allAttachments, onDelta)
			}
			if allPDF {
				if maxBytes := effectiveMediaRelayMaxBytes(); maxBytes > 0 && totalAllBytes > maxBytes {
					return TurnResult{}, newMMError(http.StatusRequestEntityTooLarge, "messages",
						fmt.Sprintf("total PDF attachment size (%d bytes) exceeds %d byte limit", totalAllBytes, maxBytes))
				}
				if effectivePdfTextFastpathEnabled() {
					replacedMsgs, repErr := replaceCanonicalMediaRelayPDFsWithText(messages)
					if repErr != nil {
						return TurnResult{}, repErr
					}
					messages = replacedMsgs
					cwd = extractCwdFromSystem(sysText, messages)
				} else {
					return TurnResult{}, newMMError(http.StatusBadRequest, "messages",
						"native multimodal PDF requires agy 1.5.27+ with promptCapabilities.audio & embeddedContext (or AGY_MEDIA_RELAY=1 without client tools)")
				}
			} else {
				return TurnResult{}, newMMError(http.StatusBadRequest, "messages",
					"native multimodal audio/video/PDF requires agy 1.5.27+ with promptCapabilities.audio & embeddedContext (or AGY_MEDIA_RELAY=1 without client tools)")
			}
		}
	}
	compactionHdr := ""
	compactedHdr := ""
	reqClass := ""
	if r != nil {
		compactionHdr = strings.ToLower(strings.TrimSpace(r.Header.Get("x-claude-code-compaction")))
		compactedHdr = strings.ToLower(strings.TrimSpace(r.Header.Get("x-claude-code-context-compacted")))
		reqClass = strings.ToLower(strings.TrimSpace(r.Header.Get("x-claude-code-request-class")))
	}
	isExplicitCompaction := compactionHdr == "1" || compactionHdr == "true" || reqClass == "compaction"
	isExplicitCompacted := compactedHdr == "1" || compactedHdr == "true"
	isInConvCompaction := isCompactionSummaryRequestWithSystem(sysText, messages)
	isOneShotCompaction := isStandaloneCompaction || isExplicitCompaction || isInConvCompaction

	firstUserFp := computeFirstUserFingerprint(messages)
	baseKey := deriveConversationKeyWithFirstFp(r, body, sysText, toolsCatalog, messages, firstUserFp)
	// Tier 3 (ACP fallback for unhandled utility calls): collapse bursty per-call util: keys onto
	// a persistent warm util:pool:<hash> session keyed by (systemPrefix, model, tier) so requests
	// serialize via acquireTurnQueue and reuse the warm system-prompt KV prefix.
	if strings.HasPrefix(baseKey, "util:") && !strings.HasPrefix(baseKey, "util:waf-bisect") && gwcfg.Current().UtilityReuseSession {
		baseKey = deriveReusableUtilityPoolKey(r, sysText, modelID, thoughtLevel)
	}
	clientIdent := DetectClientIdentity(r, body, baseKey, rawSys, sysText, body["tools"])
	if CleanroomExemptPi && clientIdent.ID == "pi" {
		sysText = rawSys
	}
	turnDir := extractTurnPromptDirectiveWithCatalog(body, toolsCatalog)
	ctx = withTurnDirective(ctx, turnDir)
	ctx = withFirstUserFingerprint(ctx, firstUserFp)
	ctx = withToolCatalogFp(ctx, toolFp)
	lazyReqFp := sync.OnceValue(func() string {
		return computeTurnRequestFingerprintPrecomputed(modelID, thoughtLevel, cwd, toolDigests, messages, turnDir.FingerprintToken())
	})
	ctx = withLazyRequestFingerprint(ctx, lazyReqFp)

	if detSess, matched := gs.findSessionWithDetachedTurnLazy(baseKey, cwd, sysText, toolFp, lazyReqFp, firstUserFp, len(messages)); detSess != nil {
		if err := detSess.acquireTurnQueue(ctx); err != nil {
			return TurnResult{}, err
		}
		if matched {
			reqFp := lazyReqFp()
			detSess.mu.Lock()
			detSess.setClientIdentityLocked(clientIdent)
			detSess.mu.Unlock()
			res, compRef, joined, err := detSess.JoinDetachedTurnWithCompaction(ctx, reqFp, messages, onDelta)
			detSess.releaseTurnQueue()
			if joined {
				if isOneShotCompaction {
					finishOneShotCompaction(detSess, res, err, false, isStandaloneCompaction, compRef)
				} else {
					compRef.release()
				}
				gs.syncSessionGauge(detSess)
				return res, err
			}
			compRef.release()
			gs.syncSessionGauge(detSess)
		} else {
			detSess.AbortDetachedTurn("superseded_by_new_request")
			detSess.releaseTurnQueue()
			gs.syncSessionGauge(detSess)
		}
	}

	if actSess, cancelPrev := gs.findSessionWithActiveTurnLazy(baseKey, cwd, lazyReqFp); actSess != nil {
		reqFp := lazyReqFp()
		actClaimReleased := false
		releaseActClaim := func() {
			if !actClaimReleased {
				actClaimReleased = true
				actSess.releaseTurnClaim()
			}
		}
		defer releaseActClaim()
		defer gs.syncSessionGauge(actSess)
		cancelPrev()
		if err := actSess.acquireTurnQueue(ctx); err != nil {
			var orphanRes TurnResult
			var orphanRef *compactionTargetRef
			orphanCompleted := false
			actSess.mu.Lock()
			if !actClaimReleased {
				actClaimReleased = true
				actSess.releaseTurnClaimLocked()
			}
			if actSess.turnClaimCount == 0 {
				actSess.coalesceHandoff = false
				if actSess.lastCompletedReqFp == reqFp {
					orphanRes = actSess.lastCompletedResult
					orphanRef = actSess.lastCompletedCompactionTarget
					orphanCompleted = true
					actSess.lastCompletedReqFp = ""
					actSess.lastCompletedResult = TurnResult{}
					actSess.lastCompletedAt = time.Time{}
					actSess.lastCompletedCompactionTarget = nil
				}
			} else if actSess.turnClaimCount == 1 && actSess.activeTurnReqFp == reqFp {
				// Only Request 1 remains; clear coalesceHandoff so Request 1 finishes cleanup itself.
				actSess.coalesceHandoff = false
			}
			actSess.mu.Unlock()
			if orphanCompleted {
				if isOneShotCompaction {
					finishOneShotCompaction(actSess, orphanRes, nil, false, isStandaloneCompaction, orphanRef)
				} else {
					orphanRef.release()
				}
			}
			return TurnResult{}, err
		}
		actSess.mu.Lock()
		actSess.setClientIdentityLocked(clientIdent)
		actSess.mu.Unlock()
		res, compRef, joined, err := actSess.JoinDetachedTurnWithCompaction(ctx, reqFp, messages, onDelta)
		if joined {
			releaseActClaim()
			actSess.releaseTurnQueue()
			if isOneShotCompaction {
				finishOneShotCompaction(actSess, res, err, false, isStandaloneCompaction, compRef)
			} else {
				compRef.release()
			}
			return res, err
		}
		compRef.release()
		if repRes, repCompRef, okRep := actSess.tryReplayRecentCompletedTurnWithCompaction(reqFp, onDelta); okRep {
			releaseActClaim()
			actSess.releaseTurnQueue()
			if isOneShotCompaction {
				finishOneShotCompaction(actSess, repRes, nil, false, isStandaloneCompaction, repCompRef)
			} else {
				repCompRef.release()
			}
			return repRes, nil
		}
		releaseActClaim()
		actSess.releaseTurnQueue()
	}

	runMatchedParkedSession := func(parkedSess *AcpProjectSession) (TurnResult, error) {
		parkedClaimReleased := false
		releaseParkedClaim := func() {
			if !parkedClaimReleased {
				parkedClaimReleased = true
				parkedSess.releaseTurnClaim()
			}
		}
		defer releaseParkedClaim()
		if err := parkedSess.acquireTurnQueue(ctx); err != nil {
			return TurnResult{}, err
		}
		parkedQueueReleased := false
		releaseParkedQueue := func() {
			if !parkedQueueReleased {
				parkedQueueReleased = true
				parkedSess.releaseTurnQueue()
			}
		}
		defer releaseParkedQueue()
		turnCtx, cancelActive := context.WithCancel(ctx)
		defer cancelActive()
		var staleParkedCompRef *compactionTargetRef
		parkedSess.mu.Lock()
		parkedSess.setClientIdentityLocked(clientIdent)
		if isExplicitCompacted {
			parkedSess.ForceRolloverNext = true
		}
		parkedSess.explicitCompactionReq = isExplicitCompaction || isInConvCompaction
		if parkedSess.lastCompletedReqFp != "" {
			staleParkedCompRef = parkedSess.lastCompletedCompactionTarget
			parkedSess.lastCompletedReqFp = ""
			parkedSess.lastCompletedResult = TurnResult{}
			parkedSess.lastCompletedAt = time.Time{}
			parkedSess.lastCompletedCompactionTarget = nil
		}
		setSessionPendingSystemLocked(parkedSess, rawSys, sysText)
		parkedSess.activeTurnReqFp = ""
		parkedSess.activeReqCancel = cancelActive
		parkedSess.coalesceHandoff = false
		parkedSess.mu.Unlock()
		staleParkedCompRef.release()
		activeFpTok := gs.setActiveReqFpFn(parkedSess, lazyReqFp)
		defer gs.clearActiveReqFpFn(parkedSess, activeFpTok)
		defer gs.syncSessionGauge(parkedSess)

		res, err := parkedSess.RunTurn(turnCtx, messages, toolsCatalog, thoughtLevel, onDelta, &sel)
		var leftoverParkedRef *compactionTargetRef
		var displacedParkedRef *compactionTargetRef
		parkedSess.mu.Lock()
		handedOff := parkedSess.coalesceHandoff || parkedSess.turnClaimCount > 1
		var reqFp string
		if handedOff || parkedSess.lastCompletedReqFp != "" {
			reqFp = lazyReqFp()
		}
		if handedOff && err == nil && parkedSess.lastCompletedReqFp != reqFp && reqFp != "" &&
			len(res.ToolCalls) == 0 && res.FailedNotice == "" && DetectAntigravitySoftError(res.Text) == nil {
			parkedSess.lastCompletedReqFp = reqFp
			parkedSess.lastCompletedResult = res
			parkedSess.lastCompletedAt = time.Now()
			if parkedSess.activeCompactionTarget != nil {
				displacedParkedRef = parkedSess.lastCompletedCompactionTarget
				parkedSess.lastCompletedCompactionTarget = parkedSess.activeCompactionTarget
				parkedSess.activeCompactionTarget = nil
			}
		}
		handoffActive := handedOff && (isSoftDetachedErr(err) || (err == nil && reqFp != "" && parkedSess.lastCompletedReqFp == reqFp))
		if !handoffActive {
			leftoverParkedRef = parkedSess.activeCompactionTarget
			parkedSess.activeCompactionTarget = nil
			if parkedSess.lastCompletedReqFp == reqFp && reqFp != "" {
				if leftoverParkedRef == nil {
					leftoverParkedRef = parkedSess.lastCompletedCompactionTarget
				} else if parkedSess.lastCompletedCompactionTarget != nil {
					displacedParkedRef = parkedSess.lastCompletedCompactionTarget
				}
				parkedSess.lastCompletedReqFp = ""
				parkedSess.lastCompletedResult = TurnResult{}
				parkedSess.lastCompletedAt = time.Time{}
				parkedSess.lastCompletedCompactionTarget = nil
			}
		}
		parkedSess.activeTurnReqFp = ""
		parkedSess.activeReqCancel = nil
		parkedSess.coalesceHandoff = false
		if !parkedClaimReleased {
			parkedClaimReleased = true
			parkedSess.releaseTurnClaimLocked()
		}
		parkedSess.mu.Unlock()
		gs.clearActiveReqFpFn(parkedSess, activeFpTok)
		displacedParkedRef.release()
		releaseParkedQueue()
		if isOneShotCompaction {
			finishOneShotCompaction(parkedSess, res, err, handoffActive, isStandaloneCompaction, leftoverParkedRef)
		} else {
			leftoverParkedRef.release()
		}
		gs.syncSessionGauge(parkedSess)
		return res, err
	}

	if parkedSess := gs.findSessionWithParkedToolResult(baseKey, messages); parkedSess != nil {
		return runMatchedParkedSession(parkedSess)
	}

	if isKeepalivePingRequest(messages) {
		gs.mu.RLock()
		existing := gs.sessions[baseKey]
		gs.mu.RUnlock()
		if existing != nil {
			return existing.RunKeepalivePing(onDelta), nil
		}
	}

	gs.mu.RLock()
	var closingTargets []*AcpProjectSession
	for key, s := range gs.sessions {
		if sameConversationIdentity(key, baseKey) {
			closingTargets = append(closingTargets, s)
		}
	}
	gs.mu.RUnlock()
	waitedClosing := false
	for _, s := range closingTargets {
		s.mu.Lock()
		isClosing := s.isClosingOrAsyncLocked()
		s.mu.Unlock()
		if isClosing {
			waitedClosing = true
			s.waitIfClosing(s.effectiveCloseWaitTimeout())
		}
	}
	if waitedClosing && len(extractToolResultsFromMessages(messages)) > 0 {
		if parkedSess := gs.findSessionWithParkedToolResult(baseKey, messages); parkedSess != nil {
			return runMatchedParkedSession(parkedSess)
		}
	}

	if !isStandaloneCompaction {
		turn1SingleFp := ""
		if explicitConversationIdentity(baseKey) != "" && len(messages) >= 2 && messages[1]["role"] == "user" {
			turn1SingleFp = computeFirstUserFingerprint(messages[:1])
		}
		if abortedParked := gs.findAbandonedParkedSessionForExplicitIdentity(baseKey, cwd, sysText, firstUserFp, turn1SingleFp, isExplicitCompacted); abortedParked != nil {
			abortedClaimReleased := false
			releaseAbortedClaim := func() {
				if !abortedClaimReleased {
					abortedClaimReleased = true
					abortedParked.releaseTurnClaim()
				}
			}
			defer releaseAbortedClaim()
			if err := abortedParked.acquireTurnQueue(ctx); err != nil {
				return TurnResult{}, err
			}
			abortedQueueReleased := false
			releaseAbortedQueue := func() {
				if !abortedQueueReleased {
					abortedQueueReleased = true
					abortedParked.releaseTurnQueue()
				}
			}
			defer releaseAbortedQueue()
			turnCtx, cancelActive := context.WithCancel(ctx)
			defer cancelActive()
			abortedParked.mu.Lock()
			abortedParked.setClientIdentityLocked(clientIdent)
			canHotResume := !isExplicitCompacted &&
				abortedParked.SessionID != "" &&
				abortedParked.PromptInFlight &&
				len(abortedParked.ParkedCalls) > 0
			if !abortedParked.ForceRolloverNext && !canHotResume {
				abortedParked.ForceRolloverNext = true
				if !isExplicitCompacted && abortedParked.ForceRolloverReason == "" {
					abortedParked.ForceRolloverReason = "rollover_aborted_tool"
				}
			}
			var staleAbortedCompRef *compactionTargetRef
			if abortedParked.lastCompletedReqFp != "" {
				staleAbortedCompRef = abortedParked.lastCompletedCompactionTarget
				abortedParked.lastCompletedReqFp = ""
				abortedParked.lastCompletedResult = TurnResult{}
				abortedParked.lastCompletedAt = time.Time{}
				abortedParked.lastCompletedCompactionTarget = nil
			}
			setSessionPendingSystemLocked(abortedParked, rawSys, sysText)
			abortedParked.explicitCompactionReq = isExplicitCompaction || isInConvCompaction
			abortedParked.activeTurnReqFp = ""
			abortedParked.activeReqCancel = cancelActive
			abortedParked.coalesceHandoff = false
			abortedParked.mu.Unlock()
			staleAbortedCompRef.release()
			abortedFpTok := gs.setActiveReqFpFn(abortedParked, lazyReqFp)
			defer gs.clearActiveReqFpFn(abortedParked, abortedFpTok)
			defer gs.syncSessionGauge(abortedParked)
			res, err := abortedParked.RunTurn(turnCtx, messages, toolsCatalog, thoughtLevel, onDelta, &sel)
			abortedParked.mu.Lock()
			abortedParked.explicitCompactionReq = false
			handedOff := abortedParked.coalesceHandoff || abortedParked.turnClaimCount > 1
			var reqFp string
			if handedOff || abortedParked.lastCompletedReqFp != "" {
				reqFp = lazyReqFp()
			}
			var displacedAbortedRef, leftoverAbortedRef *compactionTargetRef
			if err == nil && handedOff && reqFp != "" && abortedParked.lastCompletedReqFp != reqFp &&
				len(res.ToolCalls) == 0 && res.FailedNotice == "" && DetectAntigravitySoftError(res.Text) == nil {
				abortedParked.lastCompletedReqFp = reqFp
				abortedParked.lastCompletedResult = res
				abortedParked.lastCompletedAt = time.Now()
				if abortedParked.activeCompactionTarget != nil {
					displacedAbortedRef = abortedParked.lastCompletedCompactionTarget
					abortedParked.lastCompletedCompactionTarget = abortedParked.activeCompactionTarget
					abortedParked.activeCompactionTarget = nil
				}
			}
			handoffActive := handedOff && (isSoftDetachedErr(err) || (err == nil && reqFp != "" && abortedParked.lastCompletedReqFp == reqFp))
			if !handoffActive {
				leftoverAbortedRef = abortedParked.activeCompactionTarget
				abortedParked.activeCompactionTarget = nil
				if abortedParked.lastCompletedReqFp == reqFp && reqFp != "" {
					if leftoverAbortedRef == nil {
						leftoverAbortedRef = abortedParked.lastCompletedCompactionTarget
					} else if abortedParked.lastCompletedCompactionTarget != nil {
						displacedAbortedRef = abortedParked.lastCompletedCompactionTarget
					}
					abortedParked.lastCompletedReqFp = ""
					abortedParked.lastCompletedResult = TurnResult{}
					abortedParked.lastCompletedAt = time.Time{}
					abortedParked.lastCompletedCompactionTarget = nil
				}
			}
			abortedParked.activeTurnReqFp = ""
			abortedParked.activeReqCancel = nil
			abortedParked.coalesceHandoff = false
			if !abortedClaimReleased {
				abortedClaimReleased = true
				abortedParked.releaseTurnClaimLocked()
			}
			abortedParked.mu.Unlock()
			gs.clearActiveReqFpFn(abortedParked, abortedFpTok)
			displacedAbortedRef.release()
			releaseAbortedQueue()
			if isOneShotCompaction {
				finishOneShotCompaction(abortedParked, res, err, handoffActive, isStandaloneCompaction, leftoverAbortedRef)
			} else {
				leftoverAbortedRef.release()
			}
			gs.syncSessionGauge(abortedParked)
			return res, err
		}
	}

	sess := gs.getOrCreateClaimedSessionForMessagesWithCompaction(baseKey, cwd, sysText, firstUserFp, messages, isOneShotCompaction)
	sessClaimReleased := false
	releaseSessClaim := func() {
		if !sessClaimReleased {
			sessClaimReleased = true
			sess.releaseTurnClaim()
		}
	}
	defer releaseSessClaim()
	if err := sess.acquireTurnQueue(ctx); err != nil {
		return TurnResult{}, err
	}
	sessQueueReleased := false
	releaseSessQueue := func() {
		if !sessQueueReleased {
			sessQueueReleased = true
			sess.releaseTurnQueue()
		}
	}
	defer releaseSessQueue()
	var boundTargetRef *compactionTargetRef
	if isOneShotCompaction {
		boundTargetRef = gs.findPreCompactionTarget(sess, baseKey, cwd, firstUserFp, isStandaloneCompaction, clientIdent, messages)
	}
	turnCtx, cancelActive := context.WithCancel(ctx)
	defer cancelActive()
	sess.mu.Lock()
	sess.setClientIdentityLocked(clientIdent)
	if isExplicitCompacted {
		sess.ForceRolloverNext = true
	}
	// A compaction summary only marks the session that answers it (sub-agents and sibling slots
	// keep their caches); the compacted follow-up is also caught by the prefix/length checks.
	sess.explicitCompactionReq = isExplicitCompaction || isInConvCompaction
	var staleCompletedRef *compactionTargetRef
	if sess.lastCompletedReqFp != "" {
		staleCompletedRef = sess.lastCompletedCompactionTarget
		sess.lastCompletedReqFp = ""
		sess.lastCompletedResult = TurnResult{}
		sess.lastCompletedAt = time.Time{}
		sess.lastCompletedCompactionTarget = nil
	}
	displacedCompRef := sess.activeCompactionTarget
	sess.activeCompactionTarget = boundTargetRef
	setSessionPendingSystemLocked(sess, rawSys, sysText)
	sess.activeTurnReqFp = ""
	sess.activeReqCancel = cancelActive
	sess.coalesceHandoff = false
	sess.mu.Unlock()
	staleCompletedRef.release()
	displacedCompRef.release()
	activeFpTok := gs.setActiveReqFpFn(sess, lazyReqFp)
	defer gs.clearActiveReqFpFn(sess, activeFpTok)
	defer gs.syncSessionGauge(sess)

	res, err := sess.RunTurn(turnCtx, messages, toolsCatalog, thoughtLevel, onDelta, &sel)
	var leftoverCompRef *compactionTargetRef
	var displacedCompletedRef *compactionTargetRef
	sess.mu.Lock()
	handedOff := sess.coalesceHandoff || sess.turnClaimCount > 1
	var reqFp string
	if handedOff || sess.lastCompletedReqFp != "" {
		reqFp = lazyReqFp()
	}
	if handedOff && err == nil && sess.lastCompletedReqFp != reqFp && reqFp != "" &&
		len(res.ToolCalls) == 0 && res.FailedNotice == "" && DetectAntigravitySoftError(res.Text) == nil {
		// Coalesce handoff arrived after finalizeCompletedTurn -> recordRecentCompletedTurn;
		// populate replay state atomically so Request 2 replays and receives compaction target ownership.
		sess.lastCompletedReqFp = reqFp
		sess.lastCompletedResult = res
		sess.lastCompletedAt = time.Now()
		if sess.activeCompactionTarget != nil {
			displacedCompletedRef = sess.lastCompletedCompactionTarget
			sess.lastCompletedCompactionTarget = sess.activeCompactionTarget
			sess.activeCompactionTarget = nil
		}
	}
	handoffActive := handedOff && (isSoftDetachedErr(err) || (err == nil && reqFp != "" && sess.lastCompletedReqFp == reqFp))
	if !handoffActive {
		leftoverCompRef = sess.activeCompactionTarget
		sess.activeCompactionTarget = nil
		if sess.lastCompletedReqFp == reqFp && reqFp != "" {
			if leftoverCompRef == nil {
				leftoverCompRef = sess.lastCompletedCompactionTarget
			} else if sess.lastCompletedCompactionTarget != nil {
				displacedCompletedRef = sess.lastCompletedCompactionTarget
			}
			sess.lastCompletedReqFp = ""
			sess.lastCompletedResult = TurnResult{}
			sess.lastCompletedAt = time.Time{}
			sess.lastCompletedCompactionTarget = nil
		}
	}
	sess.activeTurnReqFp = ""
	sess.activeReqCancel = nil
	sess.coalesceHandoff = false
	if !sessClaimReleased {
		sessClaimReleased = true
		sess.releaseTurnClaimLocked()
	}
	sess.mu.Unlock()
	gs.clearActiveReqFpFn(sess, activeFpTok)
	displacedCompletedRef.release()
	releaseSessQueue()
	if isOneShotCompaction {
		finishOneShotCompaction(sess, res, err, handoffActive, isStandaloneCompaction, leftoverCompRef)
	} else {
		leftoverCompRef.release()
	}
	gs.syncSessionGauge(sess)
	return res, err
}

func (gs *GatewayServer) GetStats() map[string]any {
	gs.mu.RLock()
	snapSessions := make([]sessionSnapEntry, 0, len(gs.sessions))
	for key, s := range gs.sessions {
		if s != nil {
			snapSessions = append(snapSessions, sessionSnapEntry{key: key, sess: s})
		}
	}
	gs.mu.RUnlock()

	var projects []map[string]any
	liveWorkers := 0
	hibernatedCount := 0
	parkedCalls := 0
	for _, entry := range snapSessions {
		key := entry.key
		s := entry.sess
		s.mu.Lock()
		contrib, seq := s.captureGaugeContribLocked()
		if s.SessionID != "" {
			liveWorkers++
			parkedCalls += len(s.ParkedCalls)
		} else if s.HibernatedSessionID != "" {
			hibernatedCount++
		}
		if s.SessionID == "" && !s.IsBusy {
			s.mu.Unlock()
			gs.applySessionGaugeContrib(s, contrib, seq)
			continue
		}
		turnsCopy := append([]TurnHistoryEntry(nil), s.TurnHistory...)
		pendingTier := ""
		if s.PendingThoughtLevel != "" && s.PendingThoughtLevel != s.ThoughtLevel {
			pendingTier = s.PendingThoughtLevel
		}
		fbTier, fbRemSec, fbStrikes, fbReason := s.capacityFallbackTelemetryLocked(capacityFallbackNow())
		proj := map[string]any{
			"convKey":             key,
			"cwd":                 s.Cwd,
			"sessionId":           s.SessionID,
			"clientId":            s.ClientID,
			"clientLabel":         s.ClientLabel,
			"protocol":            s.Protocol,
			"model":               s.ModelID,
			"thoughtLevel":        s.ThoughtLevel,
			"pendingThoughtLevel": pendingTier,
			"messageCount":        s.MessageCount,
			"sessionReuses":       s.SessionReuses,
			"compactionRollovers": s.CompactionRollovers,
			"createdAtMs":         s.CreatedAt.UnixMilli(),
			"lastUsedAt":          s.LastUsedAt.UTC().Format(time.RFC3339),
			"turns":               turnsCopy,
		}
		if fbTier != "" {
			proj["capacityFallbackTier"] = fbTier
			proj["capacityFallbackRemainingSec"] = fbRemSec
			proj["capacityFallbackStrikes"] = fbStrikes
			proj["capacityFallbackReason"] = fbReason
		}
		projects = append(projects, proj)
		s.mu.Unlock()
		gs.applySessionGaugeContrib(s, contrib, seq)
	}

	sort.Slice(projects, func(i, j int) bool {
		ci, _ := projects[i]["createdAtMs"].(int64)
		cj, _ := projects[j]["createdAtMs"].(int64)
		if ci != cj {
			return ci < cj
		}
		ki, _ := projects[i]["convKey"].(string)
		kj, _ := projects[j]["convKey"].(string)
		return ki < kj
	})

	snap := gwcfg.Current()
	gogc := snap.GoGC
	gomem := snap.GoMemLimit

	tosTripped, tosReason := IsTosTripped()
	poolHalt := CurrentPoolHaltState()
	autoCheckpointDesc := "disabled (patched binary, delegated to host client)"
	if snap.UnpatchedOfficial {
		autoCheckpointDesc = "native (step_type=23 observed, client usage calibrated)"
	}
	cfgWarnings := CheckBinaryConfigAlignment(snap)

	stats := map[string]any{
		"activeProjects":            len(projects),
		"liveWorkers":               liveWorkers,
		"hibernatedSessionsCount":   hibernatedCount,
		"hibernatedSessions":        hibernatedCount,
		"promptsInFlight":           promptsInFlightCount(),
		"parkedCalls":               parkedCalls,
		"storeReady":                gs.store().IsReady(),
		"maxLiveWorkers":            effectiveMaxLiveWorkers(),
		"maxConcurrentPrompts":      effectiveMaxConcurrentPrompts(),
		"maxProbeWorkers":           MaxProbeWorkers,
		"idleWorkerTtlMs":           int(IdleWorkerTtl.Milliseconds()),
		"parkedTtlMs":               int(effectiveParkedTtl().Milliseconds()),
		"maxToolRelays":             effectiveMaxToolRelays(),
		"orphanRelayCaps":           orphanRelayCapsTotal.Load(),
		"engineExitsTotal":          engineExitsTotal.Load(),
		"workerCapRejectionsTotal":  workerCapRejectionsTotal.Load(),
		"probeSlotRejectionsTotal":  probeSlotRejectionsTotal.Load(),
		"softDetachJoined":          softDetachJoinedTotal.Load(),
		"softDetachExpired":         softDetachExpiredTotal.Load(),
		"softDetachSuperseded":      softDetachSupersededTotal.Load(),
		"binary":                    PatchedAgyBin,
		"unpatchedOfficial":         snap.UnpatchedOfficial,
		"engine":                    "Go Native Single-Binary Gateway",
		"contextWindowMax":          ModelOrDefault(DefaultModelID).ContextWindow,
		"internalAutoCheckpoint":    autoCheckpointDesc,
		"defaultModel":              DefaultModelID,
		"models":                    AgyModels,
		"gogc":                      gogc,
		"gomemlimit":                gomem,
		"tosTripped":                tosTripped,
		"tosTrippedReason":          tosReason,
		"poolHalted":                poolHalt.Halted,
		"poolHaltReason":            poolHalt.Reason,
		"poolHalt":                  poolHalt,
		"argonDegradationDetected":  argonDegradationDetectedTotal.Load(),
		"argonDegradationRecovered": argonDegradationRecoveredTotal.Load(),
		"wafAutoBisectHealed":       WafBisectHealedTotal.Load(),
		"cacheBurnWarnings":         cacheBurnWarningsTotal.Load(),
		"logFile":                   GatewayLogFile,
		"tmpLogFile":                TmpLogFile,
		"piUltra":                   GlobalPiUltraManager.StatusSnapshot(),
		"projects":                  projects,
	}
	if len(cfgWarnings) > 0 {
		stats["configWarnings"] = cfgWarnings
	}
	return stats
}

// CheckBinaryConfigAlignment verifies that AGY_UNPATCHED_OFFICIAL, context/transcript/single-step
// caps, and any staged patch-state.json alongside PatchedAgyBin are mutually consistent so operators
// immediately catch stale .env overrides or binary drift on startup or /health.
func CheckBinaryConfigAlignment(snap *gwcfg.Snapshot) []string {
	if snap == nil {
		return nil
	}
	var warnings []string
	if binPath := strings.TrimSpace(snap.PatchedAgyBin); binPath != "" {
		patchStatePath := filepath.Join(filepath.Dir(binPath), "patch-state.json")
		if raw, err := os.ReadFile(patchStatePath); err == nil {
			var ps struct {
				UnpatchedOfficial *bool  `json:"unpatchedOfficial"`
				Version           string `json:"version"`
			}
			if json.Unmarshal(raw, &ps) == nil && ps.UnpatchedOfficial != nil {
				if *ps.UnpatchedOfficial != snap.UnpatchedOfficial {
					warnings = append(warnings, fmt.Sprintf(
						"binary patch-state.json (%s, version=%s) reports unpatchedOfficial=%v but AGY_UNPATCHED_OFFICIAL=%v",
						patchStatePath, ps.Version, *ps.UnpatchedOfficial, snap.UnpatchedOfficial,
					))
				}
			}
		}
	}
	if snap.UnpatchedOfficial {
		if snap.ContextGemini > 512000 {
			warnings = append(warnings, fmt.Sprintf("AGY_UNPATCHED_OFFICIAL=true but AGY_CONTEXT_GEMINI=%d exceeds official 512000 cap", snap.ContextGemini))
		}
		if snap.ContextClaude > 256000 {
			warnings = append(warnings, fmt.Sprintf("AGY_UNPATCHED_OFFICIAL=true but AGY_CONTEXT_CLAUDE=%d exceeds official 256000 cap", snap.ContextClaude))
		}
		if snap.TranscriptCharsGemini > 200000 {
			warnings = append(warnings, fmt.Sprintf("AGY_UNPATCHED_OFFICIAL=true but AGY_TRANSCRIPT_CHARS_GEMINI=%d exceeds official single-step ceiling (~192KB)", snap.TranscriptCharsGemini))
		}
		if snap.TranscriptCharsClaude > 200000 {
			warnings = append(warnings, fmt.Sprintf("AGY_UNPATCHED_OFFICIAL=true but AGY_TRANSCRIPT_CHARS_CLAUDE=%d exceeds official single-step ceiling (~192KB)", snap.TranscriptCharsClaude))
		}
		if snap.SingleStepMaxChars > 200000 {
			warnings = append(warnings, fmt.Sprintf("AGY_UNPATCHED_OFFICIAL=true but AGY_SINGLE_STEP_MAX_CHARS=%d exceeds official 64K-token (~192KB) step cap", snap.SingleStepMaxChars))
		}
	}
	if snap.SingleStepMaxChars > 0 {
		if snap.TranscriptCharsGemini > snap.SingleStepMaxChars {
			warnings = append(warnings, fmt.Sprintf("AGY_TRANSCRIPT_CHARS_GEMINI=%d exceeds AGY_SINGLE_STEP_MAX_CHARS=%d", snap.TranscriptCharsGemini, snap.SingleStepMaxChars))
		}
		if snap.TranscriptCharsClaude > snap.SingleStepMaxChars {
			warnings = append(warnings, fmt.Sprintf("AGY_TRANSCRIPT_CHARS_CLAUDE=%d exceeds AGY_SINGLE_STEP_MAX_CHARS=%d", snap.TranscriptCharsClaude, snap.SingleStepMaxChars))
		}
	}
	if snap.ForbiddenDisableSafetyFilterSet {
		warnings = append(warnings, "[CRITICAL] AGY_CLI_DISABLE_SAFETY_FILTERING is forbidden and stripped from agy subprocesses; remove it from environment")
	}
	if snap.ForbiddenVersionOverrideSet {
		warnings = append(warnings, "[CRITICAL] AGY_CLI_VERSION_OVERRIDE is forbidden and stripped from agy subprocesses; remove it from environment")
	}
	if _, valid := NormalizeTelemetryProxyMode(snap.TelemetryProxyMode); !valid {
		warnings = append(warnings, fmt.Sprintf("AGY_TELEMETRY_PROXY_MODE=%q is unrecognized; defaulting to \"selective\" (valid: selective | off)", snap.TelemetryProxyMode))
	}
	return warnings
}

func (gs *GatewayServer) CollectDashboardTelemetry(gwSids map[string]bool) ([]map[string]any, []map[string]any) {
	gs.mu.RLock()
	snapSessions := make([]sessionSnapEntry, 0, len(gs.sessions))
	for key, s := range gs.sessions {
		if s != nil {
			snapSessions = append(snapSessions, sessionSnapEntry{key: key, sess: s})
		}
	}
	gs.mu.RUnlock()

	type dashTurnCandidate struct {
		convKey      string
		sClientID    string
		sClientLabel string
		sProtocol    string
		entry        TurnHistoryEntry
	}

	var liveSessions []map[string]any
	var turnCandidates []dashTurnCandidate

	for _, entry := range snapSessions {
		key := entry.key
		s := entry.sess
		s.mu.Lock()
		contrib, seq := s.captureGaugeContribLocked()
		lastSid := ""
		if s.SessionID != "" {
			gwSids[strings.ToLower(s.SessionID)] = true
			lastSid = s.SessionID
		}
		var lastTurn *TurnHistoryEntry
		var lastMeasured *TurnHistoryEntry
		if len(s.TurnHistory) > 0 {
			lt := s.TurnHistory[len(s.TurnHistory)-1]
			lastTurn = &lt
			for i := len(s.TurnHistory) - 1; i >= 0; i-- {
				h := s.TurnHistory[i]
				if h.Usage != nil && (h.Usage.UsageSource == "db" || h.Usage.UsageSource == "acp") {
					hm := h
					lastMeasured = &hm
					break
				}
			}
		}
		ctxTokens := s.LastCachedReadTokens
		if ctxTokens == 0 && lastMeasured != nil && lastMeasured.Usage != nil {
			ctxTokens = lastMeasured.Usage.ContextTotal()
		} else if ctxTokens == 0 && lastTurn != nil && lastTurn.Usage != nil {
			ctxTokens = lastTurn.Usage.ContextTotal()
		}
		if ctxTokens == 0 && s.LastReportedContextUsed > 0 {
			ctxTokens = s.LastReportedContextUsed
		}
		phase := s.syncPhaseLocked()
		if s.SessionID != "" || s.IsBusy {
			status := "IDLE"
			switch phase {
			case PhaseHotParked:
				status = "PARKED"
			case PhaseStreaming, PhaseSpawning, PhaseDetached:
				status = "BUSY"
			}
			var parkedTools []string
			for _, p := range s.ParkedCalls {
				parkedTools = append(parkedTools, p.Call.Name)
			}
			sort.Strings(parkedTools)
			lastHit := "N/A"
			if lastMeasured != nil && lastMeasured.CacheHitRate != "" {
				lastHit = lastMeasured.CacheHitRate
			} else if lastTurn != nil {
				lastHit = lastTurn.CacheHitRate
			}
			lastServed := ""
			if lastMeasured != nil && lastMeasured.ServedModel != "" {
				lastServed = lastMeasured.ServedModel
			} else if lastTurn != nil && lastTurn.ServedModel != "" {
				lastServed = lastTurn.ServedModel
			}
			totalTurns := s.TotalTurns
			if len(s.TurnHistory) > totalTurns {
				totalTurns = len(s.TurnHistory)
			}
			sm := ModelOrRetiredOrDefault(s.ModelID)
			pendingTier := ""
			if s.PendingThoughtLevel != "" && s.PendingThoughtLevel != s.ThoughtLevel {
				pendingTier = s.PendingThoughtLevel
			}
			fbTier, fbRemSec, fbStrikes, fbReason := s.capacityFallbackTelemetryLocked(capacityFallbackNow())
			ls := map[string]any{
				"convKey":             key,
				"sessionId":           s.SessionID,
				"clientId":            s.ClientID,
				"clientLabel":         s.ClientLabel,
				"protocol":            s.Protocol,
				"model":               sm.ID,
				"modelLabel":          sm.Label,
				"thoughtLevel":        s.ThoughtLevel,
				"pendingThoughtLevel": pendingTier,
				"servedModel":         lastServed,
				"servedMismatch":      isServedModelMismatch(sm.ID, s.ThoughtLevel, lastServed),
				"contextWindow":       sm.ContextWindow,
				"reportedContextUsed": s.LastReportedContextUsed,
				"reportedContextSize": s.LastReportedContextSize,
				"cwd":                 s.Cwd,
				"status":              status,
				"parkedTools":         parkedTools,
				"messageCount":        s.MessageCount,
				"sessionReuses":       s.SessionReuses,
				"compactionRollovers": s.CompactionRollovers,
				"contextTokens":       ctxTokens,
				"contextPct":          roundTo(float64(ctxTokens)/float64(sm.ContextWindow)*100.0, 2),
				"createdAtMs":         s.CreatedAt.UnixMilli(),
				"lastUsedAt":          s.LastUsedAt.UTC().Format(time.RFC3339),
				"turnsCount":          totalTurns,
				"lastHitRate":         lastHit,
				"zeroCacheStreak":     s.ZeroCacheStreak,
				"zeroCacheTokens":     s.ZeroCacheUncachedTokens,
				"cacheWarning":        s.LastCacheWarning != "",
				"cacheWarningDetail":  s.LastCacheWarning,
			}
			if fbTier != "" {
				ls["capacityFallbackTier"] = fbTier
				ls["capacityFallbackRemainingSec"] = fbRemSec
				ls["capacityFallbackStrikes"] = fbStrikes
				ls["capacityFallbackReason"] = fbReason
			}
			liveSessions = append(liveSessions, ls)
		}

		for _, t := range s.TurnHistory {
			if t.SessionID != "" && t.SessionID != lastSid {
				gwSids[strings.ToLower(t.SessionID)] = true
				lastSid = t.SessionID
			}
			turnCandidates = append(turnCandidates, dashTurnCandidate{
				convKey:      key,
				sClientID:    s.ClientID,
				sClientLabel: s.ClientLabel,
				sProtocol:    s.Protocol,
				entry:        t,
			})
		}
		s.mu.Unlock()
		gs.applySessionGaugeContrib(s, contrib, seq)
	}

	// Sort liveSessions deterministically by creation time (then convKey) so cards never jump around on refresh
	sort.Slice(liveSessions, func(i, j int) bool {
		ci, _ := liveSessions[i]["createdAtMs"].(int64)
		cj, _ := liveSessions[j]["createdAtMs"].(int64)
		if ci != cj {
			return ci < cj
		}
		ki, _ := liveSessions[i]["convKey"].(string)
		kj, _ := liveSessions[j]["convKey"].(string)
		return ki < kj
	})

	// Sort lightweight turn candidates chronologically (newest first) and materialize maps ONLY for the top 60,
	// avoiding tens of thousands of 35-key map allocations across hundreds of restored sessions on every poll.
	sort.Slice(turnCandidates, func(i, j int) bool {
		ti := turnCandidates[i].entry.CompletedAtMs
		tj := turnCandidates[j].entry.CompletedAtMs
		if ti != tj {
			return ti > tj
		}
		if turnCandidates[i].convKey != turnCandidates[j].convKey {
			return turnCandidates[i].convKey < turnCandidates[j].convKey
		}
		return turnCandidates[i].entry.TurnIndex > turnCandidates[j].entry.TurnIndex
	})
	if len(turnCandidates) > 60 {
		turnCandidates = turnCandidates[:60]
	}

	gatewayTurns := make([]map[string]any, 0, len(turnCandidates))
	for _, c := range turnCandidates {
		t := c.entry
		inT := 0
		crT := 0
		rawIn := 0
		rawCr := 0
		outT := 0
		usageSrc := ""
		gens := 0
		ctxTok := 0
		if t.Usage != nil {
			inT = t.Usage.InputTokens
			crT = t.Usage.CachedReadTokens
			rawIn = t.Usage.RawUncachedInputTokens
			if rawIn == 0 {
				rawIn = inT
			}
			rawCr = t.Usage.RawTpuCachedTokens
			if rawCr == 0 {
				rawCr = crT
			}
			outT = t.Usage.OutputTokens
			usageSrc = t.Usage.UsageSource
			gens = t.Usage.Generations
			ctxTok = t.Usage.ContextTotal()
		}
		tm := ModelOrRetiredOrDefault(t.Model)
		stepCost := PriceUsageAt(tm, t.CompletedAtMs/1000, rawIn, rawCr, outT, 0, 0).CostUsd
		cID, cLbl, cProto := t.ClientID, t.ClientLabel, t.Protocol
		if cID == "" {
			cID = c.sClientID
			cLbl = c.sClientLabel
		}
		if cProto == "" {
			cProto = c.sProtocol
		}
		visStreamMs := t.StreamMs - t.ThinkingMs
		if visStreamMs < 0 {
			visStreamMs = 0
		}
		gatewayTurns = append(gatewayTurns, map[string]any{
			"model":            tm.ID,
			"modelLabel":       tm.Label,
			"thoughtLevel":     t.ThoughtLevel,
			"convKey":          c.convKey,
			"sessionId":        t.SessionID,
			"clientId":         cID,
			"clientLabel":      cLbl,
			"protocol":         cProto,
			"turnIndex":        t.TurnIndex,
			"completedAtMs":    t.CompletedAtMs,
			"ts":               t.Ts,
			"mode":             t.Mode,
			"stopReason":       t.StopReason,
			"elapsedMs":        t.ElapsedMs,
			"ttftMs":           t.TtftMs,
			"upstreamTtftMs":   t.UpstreamTtftMs,
			"streamMs":         t.StreamMs,
			"thinkingMs":       t.ThinkingMs,
			"visibleStreamMs":  visStreamMs,
			"retryCount":       t.RetryCount,
			"tps":              t.Tps,
			"decodeTps":        t.DecodeTps,
			"hasThinking":      t.HasThinking,
			"thinkingTokens":   t.ThinkingTokens,
			"inputTokens":      inT,
			"cachedReadTokens": crT,
			"contextTokens":    ctxTok,
			"outputTokens":     outT,
			"usageSource":      usageSrc,
			"generations":      gens,
			"cacheHitRate":     t.CacheHitRate,
			"costUsd":          roundTo(stepCost, 4),
			"servedModel":      t.ServedModel,
			"servedMismatch":   isServedModelMismatch(tm.ID, t.ThoughtLevel, t.ServedModel),
			"cacheMiss":        t.CacheMiss,
		})
	}
	return liveSessions, gatewayTurns
}
