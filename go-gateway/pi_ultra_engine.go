package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

//go:embed pi_ultra_bridge.js
var embeddedPiUltraBridgeJS []byte

// piToolDef is a dynamically registered external client tool passed to pi_ultra_bridge.js.
type piToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

// piImageInput matches Pi's RPC prompt `images` / `ImageContent` schema.
type piImageInput struct {
	Type     string `json:"type"`
	Data     string `json:"data"`
	MimeType string `json:"mimeType"`
}

// piToolResultInput is delivered back to a parked pi bridge tool call.
type piToolResultInput struct {
	ToolCallID string           `json:"toolCallId"`
	ToolName   string           `json:"toolName,omitempty"`
	Text       string           `json:"text,omitempty"`
	Content    []map[string]any `json:"content,omitempty"`
	IsError    bool             `json:"isError,omitempty"`
}

// piEmittedToolCall represents a complete tool call emitted by Pi in a turn.
type piEmittedToolCall struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// piUsageSummary carries authoritative usage reported by Pi on `message_end`.
type piUsageSummary struct {
	Input       int64 `json:"input"`
	Output      int64 `json:"output"`
	CacheRead   int64 `json:"cacheRead"`
	CacheWrite  int64 `json:"cacheWrite"`
	Reasoning   int64 `json:"reasoning"`
	TotalTokens int64 `json:"totalTokens"`
}

// piStreamEvent is emitted from a PiUltraWorker turn to the HTTP protocol adapter.
type piStreamEvent struct {
	Kind       string // text_delta | thinking_delta | toolcall_start | toolcall_delta | toolcall_end | turn_done | error
	Index      int
	Delta      string
	ToolCallID string
	ToolName   string
	ToolCall   *piEmittedToolCall
	StopReason string // stop | length | toolUse | error | aborted
	ToolCalls  []piEmittedToolCall
	Usage      piUsageSummary
	ErrorMsg   string
}

type piTurnConfigPayload struct {
	SystemPrompt   string           `json:"systemPrompt"`
	Tools          []piToolDef      `json:"tools"`
	InjectMessages []map[string]any `json:"injectMessages,omitempty"`
	ResetSession   bool             `json:"resetSession,omitempty"`
}

type piParkedToolCall struct {
	toolCallID string
	toolName   string
	args       map[string]any
	waiting    bool
	resCh      chan piToolResultInput
	abortCh    chan struct{}
	createdAt  time.Time
}

type piActiveTurn struct {
	mu               sync.Mutex
	ch               chan piStreamEvent
	consumerDone     chan struct{}
	consumerOff      bool
	closed           bool
	emittedOutput    bool
	firstStepStartAt time.Time
	lastErrorMsg     string
	sawToolUse       bool
	lastUsage        piUsageSummary
}

func newPiActiveTurn() *piActiveTurn {
	return &piActiveTurn{
		ch:           make(chan piStreamEvent, 1024),
		consumerDone: make(chan struct{}),
	}
}

func (t *piActiveTurn) noteStepStart(ts time.Time) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.firstStepStartAt.IsZero() {
		t.firstStepStartAt = ts
	}
	t.mu.Unlock()
}

func (t *piActiveTurn) FirstStepStartAt() time.Time {
	if t == nil {
		return time.Time{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.firstStepStartAt
}

func (t *piActiveTurn) noteOutput() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.emittedOutput = true
	t.mu.Unlock()
}

func (t *piActiveTurn) HasEmittedOutput() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.emittedOutput
}

func (t *piActiveTurn) CloseConsumer() {
	t.mu.Lock()
	if !t.consumerOff {
		t.consumerOff = true
		close(t.consumerDone)
	}
	t.mu.Unlock()
}

func (t *piActiveTurn) emit(ev piStreamEvent) {
	t.mu.Lock()
	if t.closed || t.consumerOff {
		t.mu.Unlock()
		return
	}
	ch := t.ch
	done := t.consumerDone
	t.mu.Unlock()

	// Deliver reliably without dropping deltas or terminal events while never deadlocking
	// if the HTTP consumer disconnects (CloseConsumer closes done immediately).
	select {
	case ch <- ev:
	case <-done:
	}
}

func (t *piActiveTurn) closeOnce() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.closed {
		t.closed = true
		close(t.ch)
	}
}

// PiUltraWorker wraps one live `pi --mode rpc` subprocess bound to one isolated account.
type PiUltraWorker struct {
	id             string
	bridgeToken    string
	accountID      string
	callerScope    string
	sessionKey     string
	sessionSlotKey string
	agentDir       string
	proxyURL       string
	modelID        string
	thinking       string

	cmd     *exec.Cmd
	stdin   io.WriteCloser
	stdinMu sync.Mutex
	doneCh  chan struct{}

	mu                sync.Mutex
	dead              bool
	busy              bool
	lastUsed          time.Time
	spawnMs           int64
	lastHistoryHashes []string
	lastMsgCount      int
	clientID          string
	clientLabel       string
	protocol          string
	turnsCount        int
	sessionReuses     int
	lastContextTokens int64
	lastHitRate       float64
	hasLastHitRate    bool
	pendingCfg        *piTurnConfigPayload
	activeTurn        *piActiveTurn
	settledCh         chan struct{}
	parked            map[string]*piParkedToolCall
	earlyToolResults  map[string]piToolResultInput
	cmdRespWaiters    map[string]chan piRPCResponse
	cmdSeq            atomic.Int64
	stderrTail        bytes.Buffer
}

type piRPCResponse struct {
	ID      string          `json:"id"`
	Command string          `json:"command"`
	Success bool            `json:"success"`
	Error   string          `json:"error"`
	Data    json.RawMessage `json:"data"`
}

// PiUltraWorkerPool manages warm `pi --mode rpc` workers and their loopback bridge control server.
type PiUltraWorkerPool struct {
	mgr        *PiUltraManager
	piBin      string
	baseDir    string
	bridgePath string
	maxWorkers int
	idleTTL    time.Duration

	mu         sync.Mutex
	bridgeSrv  *http.Server
	bridgeURL  string
	workers    map[string]*PiUltraWorker // by workerID
	bySession  map[string]*PiUltraWorker // by accountID + "\x00" + callerScope + "\x00" + sessionKey
	byToolCall map[string]*PiUltraWorker // by parked toolCallID
	spawning   int
	reaperStop chan struct{}
	reaperOnce sync.Once
	closed     bool
}

func NewPiUltraWorkerPool(mgr *PiUltraManager, piBin, baseDir string, maxWorkers int, idleTTL time.Duration) *PiUltraWorkerPool {
	if maxWorkers < 1 {
		maxWorkers = 24
	}
	if idleTTL < 30*time.Second {
		idleTTL = 600 * time.Second
	}
	return &PiUltraWorkerPool{
		mgr:        mgr,
		piBin:      piBin,
		baseDir:    baseDir,
		maxWorkers: maxWorkers,
		idleTTL:    idleTTL,
		workers:    make(map[string]*PiUltraWorker),
		bySession:  make(map[string]*PiUltraWorker),
		byToolCall: make(map[string]*PiUltraWorker),
		reaperStop: make(chan struct{}),
	}
}

func (p *PiUltraWorkerPool) ensureBridgeServerLocked() (string, string, error) {
	if p.closed {
		return "", "", errors.New("pi-ultra worker pool is shutting down")
	}
	if p.bridgePath == "" {
		bridgeDir := filepath.Join(p.baseDir, "bridge")
		if err := os.MkdirAll(bridgeDir, 0700); err != nil {
			return "", "", fmt.Errorf("create pi bridge dir: %w", err)
		}
		bp := filepath.Join(bridgeDir, "pi_ultra_bridge.js")
		if err := os.WriteFile(bp, embeddedPiUltraBridgeJS, 0644); err != nil {
			return "", "", fmt.Errorf("write pi bridge extension: %w", err)
		}
		p.bridgePath = bp
	}
	if p.bridgeSrv == nil {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return "", "", fmt.Errorf("listen pi bridge server: %w", err)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("/internal/pi-bridge/", p.handleBridgeHTTP)
		srv := &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		p.bridgeSrv = srv
		p.bridgeURL = "http://" + ln.Addr().String()
		go func() {
			_ = srv.Serve(ln)
		}()
		p.reaperOnce.Do(func() {
			go p.reaperLoop()
		})
	}
	return p.bridgeURL, p.bridgePath, nil
}

func (p *PiUltraWorkerPool) reaperLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-p.reaperStop:
			return
		case <-ticker.C:
			p.reapIdleWorkers(time.Now())
		}
	}
}

func (p *PiUltraWorkerPool) reapIdleWorkers(now time.Time) {
	type evicted struct {
		w      *PiUltraWorker
		reason string
		model  string
		turns  int
		reuses int
	}
	var toStop []evicted
	stuckBusyTTL := maxDuration(PromptMaxDuration, 30*time.Minute)
	p.mu.Lock()
	for id, w := range p.workers {
		w.mu.Lock()
		idle := !w.busy && len(w.parked) == 0 && now.Sub(w.lastUsed) >= p.idleTTL
		parkedExpired := len(w.parked) > 0 && now.Sub(w.lastUsed) >= maxDuration(ParkedTtl, 10*time.Minute)
		stuckSettling := w.busy && w.activeTurn == nil && len(w.parked) == 0 && now.Sub(w.lastUsed) >= 30*time.Second
		stuckBusy := w.busy && now.Sub(w.lastUsed) >= stuckBusyTTL
		dead := w.dead
		modelID, turns, reuses := w.modelID, w.turnsCount, w.sessionReuses
		w.mu.Unlock()
		reason := ""
		switch {
		case dead:
			reason = "dead"
		case stuckBusy:
			reason = "stuck_busy"
		case stuckSettling:
			reason = "stuck_settling"
		case parkedExpired:
			reason = "parked_expired"
		case idle:
			reason = "idle_ttl"
		}
		if reason != "" {
			delete(p.workers, id)
			p.unlinkWorkerLocked(w)
			toStop = append(toStop, evicted{w: w, reason: reason, model: modelID, turns: turns, reuses: reuses})
		}
	}
	p.mu.Unlock()
	for _, ev := range toStop {
		LogEvent("PIU_WORKER_EVICT", fmt.Sprintf("Evicted pi-ultra worker %s (%s)", ev.w.id, ev.reason), map[string]any{
			"workerId":   ev.w.id,
			"accountId":  ev.w.accountID,
			"model":      ev.model,
			"sessionKey": ev.w.sessionKey,
			"reason":     ev.reason,
			"turns":      ev.turns,
			"reuses":     ev.reuses,
		})
		ev.w.Close()
	}
}

func maxDuration(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}

func piSessionCompositeKey(accountID, callerScope, sessionKey, convRootHash, upstreamModel string) string {
	return accountID + "\x00" + callerScope + "\x00" + sessionKey + "\x00" + convRootHash + "\x00" + upstreamModel
}

func (p *PiUltraWorkerPool) unlinkWorkerLocked(w *PiUltraWorker) {
	if w.sessionSlotKey != "" {
		if p.bySession[w.sessionSlotKey] == w {
			delete(p.bySession, w.sessionSlotKey)
		}
	}
	for tcID, owner := range p.byToolCall {
		if owner == w {
			delete(p.byToolCall, tcID)
		}
	}
}

func (p *PiUltraWorkerPool) LiveWorkerCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.workers)
}

// EvictWorker unlinks and closes a single worker (e.g. after a malformed response) so future
// retries start cleanly instead of reusing a poisoned session state.
func (p *PiUltraWorkerPool) EvictWorker(w *PiUltraWorker, reason string) {
	if p == nil || w == nil {
		return
	}
	removed := false
	p.mu.Lock()
	if cur, ok := p.workers[w.id]; ok && cur == w {
		delete(p.workers, w.id)
		p.unlinkWorkerLocked(w)
		removed = true
	}
	p.mu.Unlock()
	if !removed {
		go w.Close()
		return
	}
	w.mu.Lock()
	model, turns, reuses := w.modelID, w.turnsCount, w.sessionReuses
	w.mu.Unlock()
	LogEvent("PIU_WORKER_EVICT", fmt.Sprintf("Evicted pi-ultra worker %s (%s)", w.id, reason), map[string]any{
		"workerId":   w.id,
		"accountId":  w.accountID,
		"model":      model,
		"sessionKey": w.sessionKey,
		"reason":     reason,
		"turns":      turns,
		"reuses":     reuses,
	})
	go w.Close()
}

func (p *PiUltraWorkerPool) StopAccountWorkers(accountID string) {
	var toStop []*PiUltraWorker
	p.mu.Lock()
	for id, w := range p.workers {
		if w.accountID == accountID {
			delete(p.workers, id)
			p.unlinkWorkerLocked(w)
			toStop = append(toStop, w)
		}
	}
	p.mu.Unlock()
	for _, w := range toStop {
		w.Close()
	}
}

func (p *PiUltraWorkerPool) StopAll() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.reaperStop)
	srv := p.bridgeSrv
	p.bridgeSrv = nil
	toStop := make([]*PiUltraWorker, 0, len(p.workers))
	for id, w := range p.workers {
		delete(p.workers, id)
		p.unlinkWorkerLocked(w)
		toStop = append(toStop, w)
	}
	p.mu.Unlock()

	var closeWg sync.WaitGroup
	for _, w := range toStop {
		closeWg.Add(1)
		go func(wk *PiUltraWorker) {
			defer closeWg.Done()
			wk.Close()
		}(w)
	}
	closeWg.Wait()
	if srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(ctx)
		cancel()
	}
}

// FindParkedWorker finds a live worker currently holding at least one of the given parked toolCallIDs,
// strictly matching callerScope, optional preferredAccount, and verifying the account is still resumable.
func (p *PiUltraWorkerPool) FindParkedWorker(toolCallIDs []string, callerScope, preferredAccount string) *PiUltraWorker {
	if len(toolCallIDs) == 0 {
		return nil
	}
	pref := sanitizePiAccountID(preferredAccount)
	p.mu.Lock()
	var match *PiUltraWorker
	for _, id := range toolCallIDs {
		if w, ok := p.byToolCall[id]; ok && w != nil {
			if w.callerScope != callerScope {
				continue
			}
			if pref != "" && w.accountID != pref {
				continue
			}
			w.mu.Lock()
			alive := !w.dead
			w.mu.Unlock()
			if alive {
				match = w
				break
			}
		}
	}
	p.mu.Unlock()
	if match != nil && p.mgr != nil && !p.mgr.IsAccountResumable(match.accountID) {
		return nil
	}
	return match
}

// AcquireWorker returns an existing warm idle worker for (accountID, callerScope, sessionKey, convRootHash, upstreamModel) or spawns a new one.
func (p *PiUltraWorkerPool) AcquireWorker(ctx context.Context, acc *PiUltraAccount, proxyURL, callerScope, sessionKey, convRootHash, upstreamModel, thinking string) (*PiUltraWorker, bool, error) {
	return p.AcquireWorkerOpts(ctx, acc, proxyURL, callerScope, sessionKey, convRootHash, upstreamModel, thinking, false)
}

// AcquireWorkerOpts behaves like AcquireWorker, except when forceFresh is true it bypasses warm session reuse and always spawns a brand-new worker.
func (p *PiUltraWorkerPool) AcquireWorkerOpts(ctx context.Context, acc *PiUltraAccount, proxyURL, callerScope, sessionKey, convRootHash, upstreamModel, thinking string, forceFresh bool) (*PiUltraWorker, bool, error) {
	expectedDir := ""
	if !acc.ImplicitDefault && strings.TrimSpace(acc.AgentDir) != "" && !strings.EqualFold(strings.TrimSpace(acc.AgentDir), "default") {
		expectedDir = acc.AgentDir
	}

	p.mu.Lock()
	bridgeURL, bridgePath, err := p.ensureBridgeServerLocked()
	if err != nil {
		p.mu.Unlock()
		return nil, false, err
	}
	sk := piSessionCompositeKey(acc.ID, callerScope, sessionKey, convRootHash, upstreamModel)
	if !forceFresh && sessionKey != "" {
		if existing, ok := p.bySession[sk]; ok && existing != nil && existing.proxyURL == proxyURL && existing.agentDir == expectedDir && existing.callerScope == callerScope {
			existing.mu.Lock()
			settlingWait := !existing.dead && existing.busy && existing.activeTurn == nil && len(existing.parked) == 0 && existing.settledCh != nil
			waitCh := existing.settledCh
			reusable := !existing.dead && !existing.busy && len(existing.parked) == 0
			if reusable {
				existing.busy = true
				existing.sessionReuses++
				existing.lastUsed = time.Now()
			}
			existing.mu.Unlock()
			if reusable {
				p.mu.Unlock()
				return existing, true, nil
			}
			if settlingWait && waitCh != nil {
				p.mu.Unlock()
				select {
				case <-waitCh:
				case <-time.After(250 * time.Millisecond):
				case <-ctx.Done():
					return nil, false, ctx.Err()
				}
				p.mu.Lock()
				if p.closed {
					p.mu.Unlock()
					return nil, false, errors.New("pi-ultra worker pool is shutting down")
				}
				if existing2, ok2 := p.bySession[sk]; ok2 && existing2 != nil && existing2.proxyURL == proxyURL && existing2.agentDir == expectedDir && existing2.callerScope == callerScope {
					existing2.mu.Lock()
					reusable2 := !existing2.dead && !existing2.busy && len(existing2.parked) == 0
					if reusable2 {
						existing2.busy = true
						existing2.sessionReuses++
						existing2.lastUsed = time.Now()
					}
					existing2.mu.Unlock()
					if reusable2 {
						p.mu.Unlock()
						return existing2, true, nil
					}
				}
			}
		}
	}

	// Enforce worker cap atomically including in-flight spawns (zero spawn TOCTOU).
	for attempt := 0; attempt < 2 && len(p.workers)+p.spawning >= p.maxWorkers; attempt++ {
		var victim *PiUltraWorker
		var victimLastUsed time.Time
		var settlingCh chan struct{}
		for _, w := range p.workers {
			w.mu.Lock()
			idle := !w.busy && len(w.parked) == 0
			settling := w.busy && w.activeTurn == nil && len(w.parked) == 0 && w.settledCh != nil
			wCh := w.settledCh
			lu := w.lastUsed
			w.mu.Unlock()
			if idle && (victim == nil || lu.Before(victimLastUsed)) {
				victim = w
				victimLastUsed = lu
			} else if settling && settlingCh == nil {
				settlingCh = wCh
			}
		}
		if victim != nil {
			delete(p.workers, victim.id)
			p.unlinkWorkerLocked(victim)
			victim.mu.Lock()
			vModel, vTurns, vReuses := victim.modelID, victim.turnsCount, victim.sessionReuses
			victim.mu.Unlock()
			LogEvent("PIU_WORKER_EVICT", fmt.Sprintf("Evicted idle pi-ultra worker %s for pool capacity", victim.id), map[string]any{
				"workerId":   victim.id,
				"accountId":  victim.accountID,
				"model":      vModel,
				"sessionKey": victim.sessionKey,
				"reason":     "cap_lru",
				"turns":      vTurns,
				"reuses":     vReuses,
			})
			go victim.Close()
			break
		}
		if attempt == 0 && settlingCh != nil {
			p.mu.Unlock()
			select {
			case <-settlingCh:
			case <-time.After(250 * time.Millisecond):
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				return nil, false, errors.New("pi-ultra worker pool is shutting down")
			}
			continue
		}
		curActive := len(p.workers) + p.spawning
		maxW := p.maxWorkers
		p.mu.Unlock()
		return nil, false, fmt.Errorf("pi-ultra worker pool full (%d/%d active); retry shortly", curActive, maxW)
	}
	p.spawning++
	p.mu.Unlock()

	w, err := p.spawnWorker(ctx, acc, proxyURL, callerScope, sessionKey, upstreamModel, thinking, bridgeURL, bridgePath)
	if err != nil {
		p.mu.Lock()
		p.spawning--
		p.mu.Unlock()
		return nil, false, err
	}

	p.mu.Lock()
	p.spawning--
	if p.closed {
		p.mu.Unlock()
		w.Close()
		return nil, false, errors.New("pi-ultra worker pool closed")
	}
	p.workers[w.id] = w
	if sessionKey != "" {
		bindSlot := true
		if prev, hasPrev := p.bySession[sk]; hasPrev && prev != nil {
			prev.mu.Lock()
			prevActive := !prev.dead && (prev.busy || len(prev.parked) > 0)
			prev.mu.Unlock()
			if prevActive {
				bindSlot = false
			}
		}
		if bindSlot {
			w.sessionSlotKey = sk
			p.bySession[sk] = w
		}
	}
	activeCount := len(p.workers)
	p.mu.Unlock()
	LogEvent("PIU_WORKER_SPAWN", fmt.Sprintf("Spawned pi-ultra worker %s (%s)", w.id, upstreamModel), map[string]any{
		"workerId":    w.id,
		"accountId":   acc.ID,
		"model":       upstreamModel,
		"thinking":    thinking,
		"sessionKey":  sessionKey,
		"convRoot":    convRootHash,
		"spawnMs":     w.spawnMs,
		"liveWorkers": activeCount,
	})
	return w, false, nil
}

func (p *PiUltraWorkerPool) spawnWorker(ctx context.Context, acc *PiUltraAccount, proxyURL, callerScope, sessionKey, upstreamModel, thinking, bridgeURL, bridgePath string) (*PiUltraWorker, error) {
	tSpawn := time.Now()
	workerID := "piw_" + randomHex(8)
	token := randomHex(32)

	args := make([]string, 0, 20)
	agentDir := ""
	if !acc.ImplicitDefault && strings.TrimSpace(acc.AgentDir) != "" && !strings.EqualFold(strings.TrimSpace(acc.AgentDir), "default") {
		agentDir = acc.AgentDir
		_ = os.MkdirAll(agentDir, 0700)
		args = append(args, "--agent-dir", agentDir)
	}
	args = append(args,
		"--mode", "rpc",
		"--no-session",
		"--no-builtin-tools",
		"-ne", "-e", bridgePath,
		"-ns", "-np", "-nc", "--no-mcp",
		"--provider", PiUltraProviderID,
		"--model", upstreamModel,
		"--thinking", thinking,
	)

	cmd := exec.Command(p.piBin, args...)
	cmd.Dir = DefaultCwd
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	contVal := "1"
	if !gwcfg.Current().PiInteractionContinuation {
		contVal = "0"
	}
	extraEnv := map[string]string{
		"PI_BRIDGE_CONTROL_URL":           bridgeURL + "/internal/pi-bridge/" + workerID,
		"PI_BRIDGE_TOKEN":                 token,
		"NO_COLOR":                        "1",
		"AGY_PI_INTERACTION_CONTINUATION": contVal,
	}
	if agentDir != "" {
		extraEnv["PI_CODING_AGENT_DIR"] = agentDir
	}
	cmd.Env = p.mgr.buildPiSubprocessEnv(acc, proxyURL, extraEnv)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("pi stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("pi stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("pi stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start pi --mode rpc: %w", err)
	}

	w := &PiUltraWorker{
		id:               workerID,
		bridgeToken:      token,
		accountID:        acc.ID,
		callerScope:      callerScope,
		sessionKey:       sessionKey,
		agentDir:         agentDir,
		proxyURL:         proxyURL,
		modelID:          upstreamModel,
		thinking:         thinking,
		cmd:              cmd,
		stdin:            stdin,
		doneCh:           make(chan struct{}),
		busy:             true,
		lastUsed:         time.Now(),
		parked:           make(map[string]*piParkedToolCall),
		earlyToolResults: make(map[string]piToolResultInput),
		cmdRespWaiters:   make(map[string]chan piRPCResponse),
	}

	go w.drainStderr(stderr)
	go w.readStdoutLoop(stdout, p)

	// Confirm worker RPC loop is live via get_state, then unconditionally disable pi's internal
	// auto_retry so pre-stream failover is controlled strictly by the gateway and mid-stream retries
	// can never splice a second response onto an already-started SSE stream.
	initCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if _, err := w.sendCommand(initCtx, map[string]any{"type": "get_state"}); err != nil {
		w.Close()
		return nil, fmt.Errorf("pi worker failed startup handshake: %w (stderr: %s)", err, w.recentStderr())
	}
	if _, arErr := w.sendCommand(initCtx, map[string]any{"type": "set_auto_retry", "enabled": false}); arErr != nil {
		w.mu.Lock()
		dead := w.dead
		w.mu.Unlock()
		if dead || ctx.Err() != nil || errors.Is(arErr, context.Canceled) || errors.Is(arErr, context.DeadlineExceeded) {
			w.Close()
			return nil, fmt.Errorf("pi worker failed auto_retry disable during startup: %w", arErr)
		}
		LogEvent("PIU_AUTO_RETRY_DISABLE_WARN", fmt.Sprintf("pi worker %s set_auto_retry=false failed: %v", w.id, arErr), map[string]any{
			"workerId":  w.id,
			"accountId": acc.ID,
			"err":       redactAccountErrorString(arErr.Error(), w.proxyURL),
		})
	}
	w.spawnMs = time.Since(tSpawn).Milliseconds()
	return w, nil
}

func (w *PiUltraWorker) matchesHistoryHashLocked(h string) bool {
	if h == "" || len(w.lastHistoryHashes) == 0 {
		return false
	}
	for _, cand := range w.lastHistoryHashes {
		if cand == h {
			return true
		}
	}
	return false
}

func (w *PiUltraWorker) drainStderr(r io.Reader) {
	buf := make([]byte, 4096)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			w.mu.Lock()
			if w.stderrTail.Len() > 8192 {
				keep := w.stderrTail.Bytes()
				w.stderrTail.Reset()
				w.stderrTail.Write(keep[len(keep)-4096:])
			}
			w.stderrTail.Write(buf[:n])
			w.mu.Unlock()
		}
		if err != nil {
			return
		}
	}
}

func (w *PiUltraWorker) recentStderr() string {
	w.mu.Lock()
	raw := strings.TrimSpace(w.stderrTail.String())
	w.mu.Unlock()
	if len(raw) > 400 {
		raw = raw[len(raw)-400:]
	}
	return redactAccountErrorString(raw, w.proxyURL)
}

func (w *PiUltraWorker) sendCommand(ctx context.Context, payload map[string]any) (piRPCResponse, error) {
	reqID := fmt.Sprintf("c%d", w.cmdSeq.Add(1))
	payload["id"] = reqID
	ch := make(chan piRPCResponse, 1)

	w.mu.Lock()
	if w.dead {
		w.mu.Unlock()
		return piRPCResponse{}, errors.New("pi worker process exited")
	}
	w.cmdRespWaiters[reqID] = ch
	w.mu.Unlock()

	defer func() {
		w.mu.Lock()
		delete(w.cmdRespWaiters, reqID)
		w.mu.Unlock()
	}()

	raw, err := json.Marshal(payload)
	if err != nil {
		return piRPCResponse{}, err
	}
	raw = append(raw, '\n')

	w.stdinMu.Lock()
	_, werr := w.stdin.Write(raw)
	w.stdinMu.Unlock()
	if werr != nil {
		return piRPCResponse{}, fmt.Errorf("write pi stdin: %w", werr)
	}

	select {
	case resp := <-ch:
		if !resp.Success {
			msg := resp.Error
			if msg == "" {
				msg = "pi RPC command failed"
			}
			return resp, errors.New(msg)
		}
		return resp, nil
	case <-w.doneCh:
		return piRPCResponse{}, fmt.Errorf("pi worker exited during %v", payload["type"])
	case <-ctx.Done():
		return piRPCResponse{}, ctx.Err()
	}
}

func (w *PiUltraWorker) Close() {
	w.mu.Lock()
	wasDead := w.dead
	w.dead = true
	turn := w.activeTurn
	w.activeTurn = nil
	for id, slot := range w.parked {
		close(slot.abortCh)
		delete(w.parked, id)
	}
	w.mu.Unlock()

	if turn != nil {
		turn.emit(piStreamEvent{Kind: "error", ErrorMsg: "pi worker closed"})
		turn.closeOnce()
	}
	if !wasDead {
		w.stdinMu.Lock()
		if w.stdin != nil {
			_ = w.stdin.Close()
		}
		w.stdinMu.Unlock()
		if w.doneCh != nil {
			select {
			case <-w.doneCh:
			case <-time.After(3 * time.Second):
				if w.cmd != nil && w.cmd.Process != nil {
					_ = syscall.Kill(-w.cmd.Process.Pid, syscall.SIGKILL)
					_ = w.cmd.Process.Kill()
				}
				<-w.doneCh
			}
		}
	}
}

func (w *PiUltraWorker) readStdoutLoop(r io.Reader, pool *PiUltraWorkerPool) {
	defer func() {
		if w.cmd != nil {
			_ = w.cmd.Wait()
		}
		w.mu.Lock()
		w.dead = true
		w.busy = false
		if w.settledCh != nil {
			close(w.settledCh)
			w.settledCh = nil
		}
		turn := w.activeTurn
		w.activeTurn = nil
		for id, slot := range w.parked {
			close(slot.abortCh)
			delete(w.parked, id)
		}
		w.mu.Unlock()
		if turn != nil {
			turn.emit(piStreamEvent{Kind: "error", ErrorMsg: "pi worker exited unexpectedly: " + w.recentStderr()})
			turn.closeOnce()
		}
		pool.mu.Lock()
		delete(pool.workers, w.id)
		pool.unlinkWorkerLocked(w)
		pool.mu.Unlock()
		close(w.doneCh)
	}()

	br := bufio.NewReaderSize(r, 256*1024)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(trimmed) > 0 && trimmed[0] == '{' {
				w.handleRPCLine(trimmed, pool)
			}
		}
		if err != nil {
			return
		}
	}
}

func (w *PiUltraWorker) handleRPCLine(raw []byte, pool *PiUltraWorkerPool) {
	var env struct {
		Type                  string          `json:"type"`
		ID                    string          `json:"id"`
		Command               string          `json:"command"`
		Success               bool            `json:"success"`
		Error                 string          `json:"error"`
		Data                  json.RawMessage `json:"data"`
		AssistantMessageEvent json.RawMessage `json:"assistantMessageEvent"`
		Message               json.RawMessage `json:"message"`
		Aborted               bool            `json:"aborted"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return
	}

	switch env.Type {
	case "response":
		w.mu.Lock()
		ch := w.cmdRespWaiters[env.ID]
		w.mu.Unlock()
		if ch != nil {
			select {
			case ch <- piRPCResponse{ID: env.ID, Command: env.Command, Success: env.Success, Error: env.Error, Data: env.Data}:
			default:
			}
		}

	case "message_update":
		w.mu.Lock()
		turn := w.activeTurn
		w.mu.Unlock()
		if turn == nil || len(env.AssistantMessageEvent) == 0 {
			return
		}
		var ame struct {
			Type         string             `json:"type"`
			ContentIndex int                `json:"contentIndex"`
			Delta        string             `json:"delta"`
			ID           string             `json:"id"`
			ToolName     string             `json:"toolName"`
			ToolCall     *piEmittedToolCall `json:"toolCall"`
		}
		if err := json.Unmarshal(env.AssistantMessageEvent, &ame); err != nil {
			return
		}
		switch ame.Type {
		case "thinking_start", "text_start":
			// Track when upstream finishes prefill and opens its first step without flushing HTTP 200 SSE headers early.
			turn.noteStepStart(time.Now())
		case "text_delta":
			if ame.Delta != "" {
				turn.noteStepStart(time.Now())
				turn.noteOutput()
				turn.emit(piStreamEvent{Kind: "text_delta", Index: ame.ContentIndex, Delta: ame.Delta})
			}
		case "thinking_delta":
			if ame.Delta != "" {
				turn.noteStepStart(time.Now())
				turn.noteOutput()
				turn.emit(piStreamEvent{Kind: "thinking_delta", Index: ame.ContentIndex, Delta: ame.Delta})
			}
		case "toolcall_start":
			turn.noteStepStart(time.Now())
			turn.noteOutput()
			turn.emit(piStreamEvent{Kind: "toolcall_start", Index: ame.ContentIndex, ToolCallID: ame.ID, ToolName: ame.ToolName})
		case "toolcall_delta":
			if ame.Delta != "" {
				turn.noteOutput()
				turn.emit(piStreamEvent{Kind: "toolcall_delta", Index: ame.ContentIndex, Delta: ame.Delta})
			}
		case "toolcall_end":
			if ame.ToolCall != nil {
				turn.noteOutput()
				turn.emit(piStreamEvent{Kind: "toolcall_end", Index: ame.ContentIndex, ToolCallID: ame.ToolCall.ID, ToolName: ame.ToolCall.Name, ToolCall: ame.ToolCall})
			}
		}

	case "auto_retry_start":
		var ar struct {
			Attempt      int    `json:"attempt"`
			MaxAttempts  int    `json:"maxAttempts"`
			DelayMs      int64  `json:"delayMs"`
			ErrorMessage string `json:"errorMessage"`
		}
		_ = json.Unmarshal(raw, &ar)
		safeErr := redactAccountErrorString(strings.TrimSpace(ar.ErrorMessage), w.proxyURL)
		if safeErr == "" {
			safeErr = "pi internal auto_retry triggered"
		}
		w.mu.Lock()
		turn := w.activeTurn
		w.activeTurn = nil
		w.lastHistoryHashes = nil
		w.lastMsgCount = 0
		modelID := w.modelID
		w.lastUsed = time.Now()
		w.mu.Unlock()

		// Unlink from pool (preserving p.mu -> w.mu lock order) and retire the worker so an
		// unexpected retry can neither race with nor splice onto any subsequent session turn.
		pool.mu.Lock()
		if pool.workers[w.id] == w {
			delete(pool.workers, w.id)
		}
		pool.unlinkWorkerLocked(w)
		pool.mu.Unlock()

		emitted := turn != nil && turn.HasEmittedOutput()
		LogEvent("PIU_AUTO_RETRY", fmt.Sprintf("pi worker %s emitted unexpected auto_retry_start (attempt %d/%d, delay %dms); retiring worker", w.id, ar.Attempt, ar.MaxAttempts, ar.DelayMs), map[string]any{
			"workerId":      w.id,
			"accountId":     w.accountID,
			"model":         modelID,
			"attempt":       ar.Attempt,
			"maxAttempts":   ar.MaxAttempts,
			"delayMs":       ar.DelayMs,
			"emittedOutput": emitted,
			"hadActiveTurn": turn != nil,
			"err":           safeErr,
		})
		if turn != nil {
			turn.mu.Lock()
			if turn.lastErrorMsg == "" {
				turn.lastErrorMsg = safeErr
			}
			usage := turn.lastUsage
			turn.mu.Unlock()
			turn.emit(piStreamEvent{Kind: "error", ErrorMsg: safeErr, Usage: usage})
			turn.closeOnce()
		}
		go w.Close()

	case "auto_retry_end":
		var arEnd struct {
			Success    bool   `json:"success"`
			Attempt    int    `json:"attempt"`
			FinalError string `json:"finalError"`
		}
		_ = json.Unmarshal(raw, &arEnd)
		LogEvent("PIU_AUTO_RETRY_END", fmt.Sprintf("pi worker %s auto_retry_end (success=%v, attempt=%d)", w.id, arEnd.Success, arEnd.Attempt), map[string]any{
			"workerId":  w.id,
			"accountId": w.accountID,
			"success":   arEnd.Success,
			"attempt":   arEnd.Attempt,
			"err":       redactAccountErrorString(strings.TrimSpace(arEnd.FinalError), w.proxyURL),
		})

	case "message_end":
		var msg struct {
			Role         string         `json:"role"`
			StopReason   string         `json:"stopReason"`
			ErrorMessage string         `json:"errorMessage"`
			Usage        piUsageSummary `json:"usage"`
			Content      []struct {
				Type      string         `json:"type"`
				ID        string         `json:"id"`
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"content"`
		}
		if err := json.Unmarshal(env.Message, &msg); err != nil || msg.Role != "assistant" {
			return
		}
		w.mu.Lock()
		turn := w.activeTurn
		if turn == nil {
			w.mu.Unlock()
			return
		}
		turn.mu.Lock()
		turn.lastUsage = msg.Usage
		prevErr := turn.lastErrorMsg
		turn.mu.Unlock()

		// Terminate activeTurn immediately on error/aborted so no subsequent retry deltas can
		// splice onto the client stream and pre-stream failover fires without waiting for agent_settled.
		if msg.StopReason == "error" || msg.StopReason == "aborted" {
			errMsg := strings.TrimSpace(msg.ErrorMessage)
			if errMsg == "" {
				errMsg = prevErr
			}
			if errMsg == "" {
				if msg.StopReason == "aborted" {
					errMsg = "pi turn aborted"
				} else {
					errMsg = "pi upstream returned stopReason=error"
				}
			}
			safeErr := redactAccountErrorString(errMsg, w.proxyURL)
			turn.mu.Lock()
			turn.lastErrorMsg = safeErr
			turn.mu.Unlock()
			w.activeTurn = nil
			w.lastHistoryHashes = nil
			w.lastMsgCount = 0
			w.lastUsed = time.Now()
			w.mu.Unlock()
			turn.emit(piStreamEvent{
				Kind:     "error",
				ErrorMsg: safeErr,
				Usage:    msg.Usage,
			})
			turn.closeOnce()
			return
		}

		if msg.StopReason == "toolUse" {
			toolCalls := make([]piEmittedToolCall, 0, len(msg.Content))
			for _, b := range msg.Content {
				if b.Type == "toolCall" && b.ID != "" && b.Name != "" {
					args := b.Arguments
					if args == nil {
						args = map[string]any{}
					}
					tc := piEmittedToolCall{ID: b.ID, Name: b.Name, Arguments: args}
					toolCalls = append(toolCalls, tc)
					if _, exists := w.parked[b.ID]; !exists {
						w.parked[b.ID] = &piParkedToolCall{
							toolCallID: b.ID,
							toolName:   b.Name,
							args:       args,
							resCh:      make(chan piToolResultInput, 1),
							abortCh:    make(chan struct{}),
							createdAt:  time.Now(),
						}
					}
				}
			}
			turn.mu.Lock()
			turn.sawToolUse = true
			turn.mu.Unlock()
			w.activeTurn = nil
			w.busy = false
			w.lastUsed = time.Now()
			w.mu.Unlock()

			// Register parked toolCallIDs in pool index so next HTTP request routes back here.
			pool.mu.Lock()
			for _, tc := range toolCalls {
				pool.byToolCall[tc.ID] = w
			}
			pool.mu.Unlock()

			turn.emit(piStreamEvent{
				Kind:       "turn_done",
				StopReason: "toolUse",
				ToolCalls:  toolCalls,
				Usage:      msg.Usage,
			})
			turn.closeOnce()
			return
		}

		// For normal terminal stop / length: emit turn_done right away, keep busy until agent_settled.
		if msg.StopReason == "stop" || msg.StopReason == "length" {
			w.activeTurn = nil
			w.lastHistoryHashes = nil
			w.lastMsgCount = 0
			w.lastUsed = time.Now()
			w.mu.Unlock()
			turn.emit(piStreamEvent{
				Kind:       "turn_done",
				StopReason: msg.StopReason,
				Usage:      msg.Usage,
			})
			turn.closeOnce()
			return
		}
		w.mu.Unlock()

	case "extension_error":
		var extErr struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(raw, &extErr)
		w.mu.Lock()
		turn := w.activeTurn
		if turn != nil && extErr.Error != "" {
			turn.mu.Lock()
			if turn.lastErrorMsg == "" {
				turn.lastErrorMsg = redactAccountErrorString("pi extension error: "+extErr.Error, w.proxyURL)
			}
			turn.mu.Unlock()
		}
		w.mu.Unlock()

	case "agent_settled":
		w.mu.Lock()
		turn := w.activeTurn
		w.activeTurn = nil
		w.busy = false
		w.lastUsed = time.Now()
		if w.settledCh != nil {
			close(w.settledCh)
			w.settledCh = nil
		}
		// Clean up any stray parked slots if agent settled cleanly.
		var staleIDs []string
		for id, slot := range w.parked {
			close(slot.abortCh)
			delete(w.parked, id)
			staleIDs = append(staleIDs, id)
		}
		clear(w.earlyToolResults)
		w.mu.Unlock()

		if len(staleIDs) > 0 {
			pool.mu.Lock()
			for _, id := range staleIDs {
				if pool.byToolCall[id] == w {
					delete(pool.byToolCall, id)
				}
			}
			pool.mu.Unlock()
		}
		if turn != nil {
			turn.mu.Lock()
			errMsg := turn.lastErrorMsg
			usage := turn.lastUsage
			turn.mu.Unlock()
			if errMsg != "" {
				turn.emit(piStreamEvent{Kind: "error", ErrorMsg: errMsg, Usage: usage})
			} else if env.Aborted {
				turn.emit(piStreamEvent{Kind: "error", ErrorMsg: "pi turn aborted", Usage: usage})
			} else {
				turn.emit(piStreamEvent{Kind: "turn_done", StopReason: "stop", Usage: usage})
			}
			turn.closeOnce()
		}
	}
}

func (p *PiUltraWorkerPool) handleBridgeHTTP(w http.ResponseWriter, r *http.Request) {
	if !isLoopbackRemoteAddr(r.RemoteAddr) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/internal/pi-bridge/")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	workerID, action := parts[0], parts[1]

	p.mu.Lock()
	worker := p.workers[workerID]
	p.mu.Unlock()
	if worker == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	gotTok := r.Header.Get("X-Bridge-Token")
	if subtle.ConstantTimeCompare([]byte(gotTok), []byte(worker.bridgeToken)) != 1 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}

	switch action {
	case "turn-config":
		worker.mu.Lock()
		cfg := worker.pendingCfg
		worker.mu.Unlock()
		if cfg == nil {
			cfg = &piTurnConfigPayload{}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(cfg)

	case "tool-park":
		var req struct {
			ToolCallID string         `json:"toolCallId"`
			ToolName   string         `json:"toolName"`
			Args       map[string]any `json:"args"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 4*1024*1024)).Decode(&req); err != nil || req.ToolCallID == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		worker.mu.Lock()
		if worker.dead {
			worker.mu.Unlock()
			w.WriteHeader(http.StatusGone)
			return
		}
		// Fast path: client already submitted tool_result before pi's execute() reached /tool-park.
		if earlyRes, hasEarly := worker.earlyToolResults[req.ToolCallID]; hasEarly {
			delete(worker.earlyToolResults, req.ToolCallID)
			worker.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(earlyRes)
			return
		}
		slot, ok := worker.parked[req.ToolCallID]
		needRegister := false
		if !ok {
			slot = &piParkedToolCall{
				toolCallID: req.ToolCallID,
				toolName:   req.ToolName,
				args:       req.Args,
				waiting:    true,
				resCh:      make(chan piToolResultInput, 1),
				abortCh:    make(chan struct{}),
				createdAt:  time.Now(),
			}
			worker.parked[req.ToolCallID] = slot
			needRegister = true
		} else {
			slot.waiting = true
		}
		worker.mu.Unlock()

		// Preserve strict lock ordering (p.mu -> worker.mu): register outside worker.mu.
		if needRegister {
			p.mu.Lock()
			if p.workers[worker.id] == worker {
				p.byToolCall[req.ToolCallID] = worker
			}
			p.mu.Unlock()
		}

		cleanupStaleSlot := func() {
			worker.mu.Lock()
			if worker.parked[req.ToolCallID] == slot {
				delete(worker.parked, req.ToolCallID)
			}
			worker.mu.Unlock()
			p.mu.Lock()
			if p.byToolCall[req.ToolCallID] == worker {
				delete(p.byToolCall, req.ToolCallID)
			}
			p.mu.Unlock()
		}

		parkTTL := maxDuration(ParkedTtl, 10*time.Minute)
		timer := time.NewTimer(parkTTL)
		defer timer.Stop()

		select {
		case res := <-slot.resCh:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(res)
		case <-slot.abortCh:
			cleanupStaleSlot()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(piToolResultInput{IsError: true, Text: "tool call canceled"})
		case <-timer.C:
			cleanupStaleSlot()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(piToolResultInput{IsError: true, Text: "tool call timed out waiting for client result"})
		case <-r.Context().Done():
			cleanupStaleSlot()
			return
		}

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// ResumeParkedTools delivers client tool_results into a parked worker and returns the next turn stream.
func (p *PiUltraWorkerPool) ResumeParkedTools(w *PiUltraWorker, results []piToolResultInput) (*piActiveTurn, error) {
	w.mu.Lock()
	if w.dead || w.busy {
		w.mu.Unlock()
		return nil, errors.New("parked pi worker is busy or dead")
	}
	if len(w.parked) == 0 {
		w.mu.Unlock()
		return nil, errors.New("pi worker has no parked tool calls")
	}

	turn := newPiActiveTurn()
	w.activeTurn = turn
	w.busy = true
	w.lastHistoryHashes = nil
	w.lastMsgCount = 0
	w.sessionReuses++
	if w.settledCh == nil {
		w.settledCh = make(chan struct{})
	}
	w.lastUsed = time.Now()

	byID := make(map[string]piToolResultInput, len(results))
	for _, r := range results {
		byID[r.ToolCallID] = r
	}
	slots := make([]*piParkedToolCall, 0, len(w.parked))
	idsToRemove := make([]string, 0, len(w.parked))
	for id, slot := range w.parked {
		idsToRemove = append(idsToRemove, id)
		delete(w.parked, id)
		res, ok := byID[slot.toolCallID]
		if !ok {
			res = piToolResultInput{
				ToolCallID: slot.toolCallID,
				ToolName:   slot.toolName,
				IsError:    true,
				Text:       "Client did not supply a result for this tool call.",
			}
		}
		if slot.waiting {
			slots = append(slots, slot)
			select {
			case slot.resCh <- res:
			default:
			}
		} else {
			// /tool-park HTTP call from pi_ultra_bridge.js hasn't arrived yet; buffer for instant pickup.
			w.earlyToolResults[slot.toolCallID] = res
		}
	}
	_ = slots
	w.mu.Unlock()

	p.mu.Lock()
	for _, id := range idsToRemove {
		if p.byToolCall[id] == w {
			delete(p.byToolCall, id)
		}
	}
	p.mu.Unlock()
	return turn, nil
}

// StartTurn configures model/thinking/systemPrompt/tools/history on an acquired idle worker and sends `prompt`.
func (w *PiUltraWorker) StartTurn(ctx context.Context, upstreamModel, thinking string, cfg *piTurnConfigPayload, promptText string, images []piImageInput, resetSession bool) (*piActiveTurn, error) {
	if resetSession {
		w.mu.Lock()
		w.lastHistoryHashes = nil
		w.lastMsgCount = 0
		w.mu.Unlock()
		if _, err := w.sendCommand(ctx, map[string]any{"type": "new_session"}); err != nil {
			w.releaseIdle()
			return nil, fmt.Errorf("pi new_session: %w", err)
		}
	}
	w.mu.Lock()
	curModelID := w.modelID
	curThinking := w.thinking
	w.mu.Unlock()

	if upstreamModel != "" && upstreamModel != curModelID {
		if _, err := w.sendCommand(ctx, map[string]any{
			"type":     "set_model",
			"provider": PiUltraProviderID,
			"modelId":  upstreamModel,
		}); err != nil {
			w.releaseIdle()
			return nil, fmt.Errorf("pi set_model(%s): %w", upstreamModel, err)
		}
		w.mu.Lock()
		w.modelID = upstreamModel
		w.mu.Unlock()
	}
	if thinking != "" && thinking != curThinking {
		if _, err := w.sendCommand(ctx, map[string]any{
			"type":  "set_thinking_level",
			"level": thinking,
		}); err != nil {
			w.releaseIdle()
			return nil, fmt.Errorf("pi set_thinking_level(%s): %w", thinking, err)
		}
		w.mu.Lock()
		w.thinking = thinking
		w.mu.Unlock()
	}

	turn := newPiActiveTurn()
	w.mu.Lock()
	w.pendingCfg = cfg
	w.activeTurn = turn
	w.lastHistoryHashes = nil
	w.lastMsgCount = 0
	clear(w.earlyToolResults)
	if w.settledCh == nil {
		w.settledCh = make(chan struct{})
	}
	w.lastUsed = time.Now()
	w.mu.Unlock()

	if strings.TrimSpace(promptText) == "" && len(images) == 0 {
		promptText = "Continue."
	}
	cmdPayload := map[string]any{
		"type":    "prompt",
		"message": promptText,
	}
	if len(images) > 0 {
		cmdPayload["images"] = images
	}
	if _, err := w.sendCommand(ctx, cmdPayload); err != nil {
		turn.closeOnce()
		// If caller ctx canceled after prompt was written, retire the worker so in-flight
		// pi output cannot bleed into the next session turn.
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			go w.Close()
		} else {
			w.mu.Lock()
			w.activeTurn = nil
			w.busy = false
			if w.settledCh != nil {
				close(w.settledCh)
				w.settledCh = nil
			}
			w.mu.Unlock()
		}
		return nil, fmt.Errorf("pi prompt: %w", err)
	}
	return turn, nil
}

func (w *PiUltraWorker) releaseIdle() {
	w.mu.Lock()
	w.busy = false
	w.lastUsed = time.Now()
	w.mu.Unlock()
}

// Overridable in unit tests.
var piAbortSettleTimeout = 4 * time.Second

func (w *PiUltraWorker) AbortBestEffort(expectedTurn *piActiveTurn) {
	if w == nil {
		return
	}
	w.mu.Lock()
	if w.dead || (!w.busy && w.settledCh == nil) || (expectedTurn != nil && w.activeTurn != expectedTurn) {
		w.mu.Unlock()
		return
	}
	w.lastHistoryHashes = nil
	w.lastMsgCount = 0
	settledCh := w.settledCh
	w.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, err := w.sendCommand(ctx, map[string]any{"type": "abort"}); err != nil {
		go w.Close()
		return
	}
	if settledCh != nil && piAbortSettleTimeout > 0 {
		go func(ch <-chan struct{}, done <-chan struct{}, timeout time.Duration) {
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			select {
			case <-ch:
			case <-done:
			case <-timer.C:
				select {
				case <-ch:
					return
				case <-done:
					return
				default:
					w.Close()
				}
			}
		}(settledCh, w.doneCh, piAbortSettleTimeout)
	}
}
