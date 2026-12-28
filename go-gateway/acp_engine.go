package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"agy-acp-gateway-go/internal/acp"
	gwcfg "agy-acp-gateway-go/internal/config"
	"agy-acp-gateway-go/internal/protocol"
	gwstore "agy-acp-gateway-go/internal/store"
)

type ToolDef = protocol.ToolDef
type ToolCallItem = protocol.ToolCallItem
type ToolResultInput = protocol.ToolResultInput
type TurnUsage = gwstore.TurnUsage
type TurnHistoryEntry = gwstore.TurnHistoryEntry

var _ acp.Engine = (*SharedAcpEngine)(nil)

type ParkedMcpCall struct {
	Call          ToolCallItem
	RawArgsJSON   json.RawMessage
	SessionID     string
	ResultChan    chan map[string]any
	Delivered     bool
	PreDispatched bool
	PlannerIdx    int
	CanonicalSig  string
	ParkedAt      time.Time
	RelayCount    int
	ActiveWaiters int
}

// IsLongExecToolName reports whether toolName is a long-running execution tool
// (e.g., Agent, Task, Bash, PowerShell, run_command, execute-command).
func IsLongExecToolName(toolName string) bool {
	return isLongExecToolName(toolName)
}

func isLongExecToolName(toolName string) bool {
	low := strings.ToLower(strings.TrimSpace(toolName))
	if low == "" {
		return false
	}
	switch low {
	case "bash", "powershell", "run_command", "agent", "task", "command_status":
		return true
	}
	return strings.Contains(low, "execute-command") ||
		strings.Contains(low, "execute_command") ||
		strings.HasSuffix(low, "__bash") ||
		strings.HasSuffix(low, "__run_command")
}

// toolRelayInterval is how long one MCP tools/call waits for a host result before relaying the
// model to ws_await_result. Upstream implicit KV cache survival stays near 100% inside 30-90s
// before decaying past 90-135s, so the default is 55s (AGY_TOOL_RELAY_SEC). When neither
// AGY_TOOL_RELAY_SEC nor AGY_TOOL_RELAY_MS is explicitly set:
//   - Yellow or Red zone widens to 135s (45s below agy's verified 180s MCP hard timeout) with a
//     150s cap after 30+ minutes parked, eliminating most ws_await_result extra monitor calls.
//   - Green long-running exec tools (Bash/PowerShell/run_command/execute-command/Agent/Task):
//     ctxTokens >= 32K stays capped at 80s (safely <90s KV cliff); ctxTokens < 32K widens to 135s.
//   - Green <50% small/read tools stay at 55s (protects KV cache); Green >=50% widens to 75s.
func toolRelayInterval(parkedFor time.Duration) time.Duration {
	return toolRelayIntervalForTool(parkedFor, "", 0)
}

func toolRelayIntervalForTool(parkedFor time.Duration, toolName string, ctxTokens int) time.Duration {
	cfg := gwcfg.Current()
	if cfg.ToolRelayMs > 0 {
		return time.Duration(cfg.ToolRelayMs) * time.Millisecond
	}
	base := time.Duration(cfg.ToolRelaySec) * time.Second
	pressureHold := false
	if !cfg.ToolRelaySecEnvSet && base == 55*time.Second {
		snap := currentProcessMonitorBudget(time.Now())
		switch {
		case snap.Zone == monitorZoneYellow || snap.Zone == monitorZoneRed:
			base = 135 * time.Second
			pressureHold = true
		case isLongExecToolName(toolName):
			if ctxTokens >= 32000 {
				base = 80 * time.Second
			} else {
				base = 135 * time.Second
			}
		case snap.HardCap > 0 && float64(snap.Calls5h)/float64(snap.HardCap) >= 0.50:
			base = 75 * time.Second
		}
	}
	if base < 15*time.Second {
		base = 15 * time.Second
	}
	if base > 300*time.Second {
		base = 300 * time.Second
	}
	switch {
	case parkedFor >= 30*time.Minute:
		cap30m := 120 * time.Second
		if pressureHold {
			cap30m = 150 * time.Second
		}
		if base < cap30m {
			return cap30m
		}
	case parkedFor >= 10*time.Minute && base < 85*time.Second:
		return 85 * time.Second
	}
	return base
}

type TurnResult struct {
	StopReason    string         `json:"stopReason"`
	Text          string         `json:"text"`
	Thinking      string         `json:"thinking"`
	ToolCalls     []ToolCallItem `json:"toolCalls"`
	Usage         *TurnUsage     `json:"usage"`
	SessionID     string         `json:"sessionId"`
	ConvKey       string         `json:"convKey"`
	ElapsedMs     int            `json:"elapsedMs"`
	TtftMs        int            `json:"ttftMs"`
	ThinkingMs    int            `json:"thinkingMs,omitempty"`
	RetryCount    int            `json:"retryCount,omitempty"`
	Mode          string         `json:"mode"`
	EmittedDeltas int            `json:"-"`
	FirstChunkAt  time.Time      `json:"-"`
	// FailedNotice is set when agy ended the turn on a terminal failure notice after some reply
	// text; the HTTP layer turns it into a protocol error instead of a successful end_turn.
	FailedNotice string `json:"-"`
	// HadImages marks whether the prompt sent to agy for this turn contained image blocks.
	HadImages bool `json:"-"`
}

type DeltaChunk struct {
	Type     string
	Text     string
	Thinking string
}

// acpRPCError is a JSON-RPC error object returned by agy (as opposed to a transport failure or
// timeout). Error() keeps the raw JSON so existing substring classification still applies.
var (
	acpSessionUpdateMethodBytes = []byte(`"session/update"`)
	acpMsgChunkBytes            = []byte(`"agent_message_chunk"`)
	acpThoughtChunkBytes        = []byte(`"agent_thought_chunk"`)
)

// acpTextChunkListener is an optional zero-map fast-path implemented by AcpProjectSession
// for streaming text and thought delta chunks.
type acpTextChunkListener interface {
	HandleSessionTextChunk(updType, text string)
}

// acpPreChunkGuard is an optional pre-dispatch guard implemented by AcpProjectSession to detect
// runaway delta loops (e.g. agy#1849 >4096 consecutive '\r') before chunks are buffered or emitted.
type acpPreChunkGuard interface {
	ObservePreChunkGuard(updType, text string) bool
}

// acpUpdateActivityToucher is an optional hook implemented by AcpProjectSession so non-text
// updates (tool_call, tool_call_update, usage_update) also reset the post-chunk stream idle clock.
type acpUpdateActivityToucher interface {
	TouchPromptActivityForUpdate(updType string)
}

type acpUpdateActivityToucherWithPayload interface {
	TouchPromptActivityForUpdateMap(updType string, u map[string]any)
}

// acpCancelObserver is an optional hook notified when CancelSession is sent to the ACP engine.
type acpCancelObserver interface {
	OnEngineCancelSession(sid string)
}

const maxAcpPeerStringBytes = 1024

// boundPeerStringUTF8 bounds an untrusted/peer string to at most maxBytes at a valid UTF-8 rune
// boundary so logged/echoed peer fields never bloat logs or split multi-byte UTF-8 sequences.
func boundPeerStringUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		maxBytes = maxAcpPeerStringBytes
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

type acpSessionUpdateEnvelope struct {
	SessionID string          `json:"sessionId"`
	Update    json.RawMessage `json:"update"`
}

type acpUpdatePayload struct {
	SessionUpdate string `json:"sessionUpdate"`
	Content       struct {
		Text string `json:"text"`
	} `json:"content"`
}

type acpFlatSessionUpdateParams struct {
	SessionID string           `json:"sessionId"`
	Update    acpUpdatePayload `json:"update"`
}

type acpFastTextUpdateMsg struct {
	ID     any                        `json:"id"`
	Method string                     `json:"method"`
	Params acpFlatSessionUpdateParams `json:"params"`
}

func dispatchAcpTextChunk(e *SharedAcpEngine, sessionID, updType, text string) {
	v, ok := e.sessionListeners.Load(sessionID)
	if !ok {
		return
	}
	l, okL := v.(acp.SessionListener)
	if !okL || l == nil {
		return
	}
	if guard, okG := l.(acpPreChunkGuard); okG {
		if !guard.ObservePreChunkGuard(updType, text) {
			return
		}
	}
	if fast, okFast := l.(acpTextChunkListener); okFast {
		fast.HandleSessionTextChunk(updType, text)
		return
	}
	l.HandleSessionUpdate(map[string]any{
		"sessionUpdate": updType,
		"content":       map[string]any{"text": text},
	})
}

func dispatchAcpSessionUpdate(e *SharedAcpEngine, rawParams json.RawMessage) {
	if bytes.Contains(rawParams, acpMsgChunkBytes) || bytes.Contains(rawParams, acpThoughtChunkBytes) {
		var flat acpFlatSessionUpdateParams
		if json.Unmarshal(rawParams, &flat) == nil &&
			flat.SessionID != "" &&
			(flat.Update.SessionUpdate == "agent_message_chunk" || flat.Update.SessionUpdate == "agent_thought_chunk") {
			dispatchAcpTextChunk(e, flat.SessionID, flat.Update.SessionUpdate, flat.Update.Content.Text)
			return
		}
	}
	var env acpSessionUpdateEnvelope
	if json.Unmarshal(rawParams, &env) != nil || env.SessionID == "" || len(env.Update) == 0 {
		return
	}
	v, ok := e.sessionListeners.Load(env.SessionID)
	if !ok {
		return
	}
	l, okL := v.(acp.SessionListener)
	if !okL || l == nil {
		return
	}
	var generic map[string]any
	if json.Unmarshal(env.Update, &generic) == nil {
		if updType, _ := generic["sessionUpdate"].(string); updType == "tool_call" || updType == "tool_call_update" || updType == "usage_update" {
			if toucherMap, okM := l.(acpUpdateActivityToucherWithPayload); okM {
				toucherMap.TouchPromptActivityForUpdateMap(updType, generic)
			} else if toucher, okT := l.(acpUpdateActivityToucher); okT {
				toucher.TouchPromptActivityForUpdate(updType)
			}
		}
		l.HandleSessionUpdate(generic)
	}
}

type acpRPCError struct{ Raw string }

func (e *acpRPCError) Error() string { return e.Raw }

type rpcResult struct {
	Result json.RawMessage
	Err    error
}

type SharedAcpEngine struct {
	agentName         string
	appDataDir        string
	auxiliary         bool
	capsMu            sync.RWMutex
	caps              acpCapabilities
	capsReady         bool
	mu                sync.Mutex
	modeStopMu        sync.Mutex
	cmd               *exec.Cmd
	startedBin        string
	startedHome       string
	startedTZ         string
	startedAgentMode  string
	bootingAgentMode  string
	stoppingAgentMode string
	exitDone          chan struct{}
	replyCh           chan map[string]any
	replyMu           sync.Mutex
	replyQueue        *controlReplyQueue
	stdin             *bufio.Writer
	stdinCloser       io.Closer
	stdinMu           sync.Mutex
	stdinWD           *stdinWatchdog
	gen               atomic.Uint64
	poisonedGen       atomic.Uint64
	nextID            atomic.Int64
	pending           sync.Map // int64 -> chan rpcResult
	sessionListeners  sync.Map // sessionId -> acp.SessionListener
	booting           bool
	stopping          bool
	bootCond          *sync.Cond
}

var GlobalEngine = newSharedAcpEngine()

func newSharedAcpEngine() *SharedAcpEngine {
	e := &SharedAcpEngine{agentName: McpBridgeName, appDataDir: DefaultAppDataDirName}
	e.bootCond = sync.NewCond(&e.mu)
	return e
}

func newAuxiliaryAcpEngine(agentName string) *SharedAcpEngine {
	if strings.TrimSpace(agentName) == "" {
		agentName = McpBridgeName
	}
	appDir := DefaultAppDataDirName
	switch agentName {
	case ImageGenAgentName:
		appDir = ImageGenAppDataDirName
	case MediaRelayAgentName:
		appDir = MediaRelayAppDataDirName
	}
	e := &SharedAcpEngine{agentName: agentName, appDataDir: appDir, auxiliary: true}
	e.bootCond = sync.NewCond(&e.mu)
	return e
}

func (e *SharedAcpEngine) pipeBufSize() int {
	if e != nil && (e.auxiliary || isChildAccountWorker()) {
		return 64 * 1024
	}
	return 256 * 1024
}

func (e *SharedAcpEngine) CurrentGen() uint64 {
	return e.gen.Load()
}

func (e *SharedAcpEngine) IsAlive() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cmd != nil && e.cmd.Process != nil
}

func (e *SharedAcpEngine) StartedBinaryAndHome() (bin, home string, alive bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.startedBin, e.startedHome, e.cmd != nil && e.cmd.Process != nil
}

func (e *SharedAcpEngine) StartedTZ() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.startedTZ
}

// buildAcpProbeCmdArgs constructs `agy acp [--gemini-dir ... --app-data-dir ...] --disable-telemetry`
// for isolated 0-token ACP metadata/health probes (single source of truth for ACP-only telemetry flags).
func buildAcpProbeCmdArgs(geminiDir string) []string {
	args := []string{"acp"}
	if cleanGem := strings.TrimSpace(geminiDir); cleanGem != "" && !isWindowsCDrivePath(cleanGem) {
		if absGem, absErr := filepath.Abs(cleanGem); absErr == nil && absGem != "" && !isWindowsCDrivePath(absGem) {
			if ensureIsolatedAppDataDir(absGem, UsageAppDataDirName) != "" {
				args = append(args, "--gemini-dir", absGem, "--app-data-dir", UsageAppDataDirName)
			}
		}
	}
	return append(args, "--disable-telemetry")
}

// ActiveAgentMode returns the effective agent mode ("custom" or "default") of this engine.
// When the engine is alive it reports the mode it was actually booted with; otherwise it
// resolves the mode that the next EnsureStarted() will use.
func (e *SharedAcpEngine) ActiveAgentMode() string {
	if e != nil {
		if e.agentName == ImageGenAgentName {
			return AgentModeCustom
		}
		e.mu.Lock()
		mode := e.startedAgentMode
		alive := e.cmd != nil && e.cmd.Process != nil
		e.mu.Unlock()
		if alive && mode != "" {
			return mode
		}
	}
	return effectiveAgyAgentMode()
}

func (e *SharedAcpEngine) hasSessionListeners() bool {
	if e == nil {
		return false
	}
	hasAny := false
	e.sessionListeners.Range(func(_, _ any) bool {
		hasAny = true
		return false
	})
	return hasAny
}

func (e *SharedAcpEngine) hasPendingRPCs() bool {
	if e == nil {
		return false
	}
	hasAny := false
	e.pending.Range(func(_, _ any) bool {
		hasAny = true
		return false
	})
	return hasAny
}

// RequiresDefaultAgentHooks reports whether this engine currently requires <home>/config/hooks.json
// to remain on disk (alive in default mode, booting into default mode, or stopping from default mode).
func (e *SharedAcpEngine) RequiresDefaultAgentHooks() bool {
	if e == nil || e.agentName == ImageGenAgentName {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	alive := e.cmd != nil && e.cmd.Process != nil
	return (alive && e.startedAgentMode == AgentModeDefault) ||
		(e.booting && e.bootingAgentMode == AgentModeDefault) ||
		(e.stopping && e.stoppingAgentMode == AgentModeDefault)
}

// ModeSwitchPending reports whether a live or transitioning non-imagegen ACP engine was booted
// (or is booting/stopping) under a different agent mode than effectiveAgyAgentMode().
func (e *SharedAcpEngine) ModeSwitchPending() bool {
	if e == nil || e.agentName == ImageGenAgentName {
		return false
	}
	e.mu.Lock()
	alive := e.cmd != nil && e.cmd.Process != nil
	started := e.startedAgentMode
	booting := e.booting
	bootMode := e.bootingAgentMode
	stopping := e.stopping
	stopMode := e.stoppingAgentMode
	e.mu.Unlock()
	target := effectiveAgyAgentMode()
	if booting && bootMode != "" && bootMode != target {
		return true
	}
	if stopping && stopMode != "" && stopMode != target {
		return true
	}
	if !alive || started == "" {
		return false
	}
	return started != target
}

func gatewayHasBusyOrSpawningSessionsExcluding(gs *GatewayServer, exclude *AcpProjectSession) bool {
	if gs == nil {
		return false
	}
	if exclude == nil {
		return gs.hasBusyOrSpawningSessions()
	}
	if gs.activeProbeWorkers.Load() > 0 || gs.hasClosingSids() {
		return true
	}
	gs.mu.RLock()
	defer gs.mu.RUnlock()
	for _, s := range gs.sessions {
		if s == exclude {
			s.mu.Lock()
			busy := s.SessionID != "" || s.spawning || s.PromptInFlight || s.isClosingOrAsyncLocked()
			s.mu.Unlock()
			if busy {
				return true
			}
			continue
		}
		s.mu.Lock()
		busy := s.SessionID != "" || s.spawning || s.IsBusy || s.turnClaimed || s.PromptInFlight || s.isClosingOrAsyncLocked()
		s.mu.Unlock()
		if busy {
			return true
		}
	}
	return false
}

// StopIfAgentModeChanged stops the primary engine immediately if its booted agent mode differs from
// effectiveAgyAgentMode() and there are 0 active session listeners, 0 pending RPCs, 0 in-flight
// prompts, and 0 busy/spawning gateway sessions; otherwise returns pending=true so the engine
// restarts safely once active work drains. Auxiliary engines (ws-media / ws-imagegen) are managed
// under their own managers and are not stopped directly here.
func (e *SharedAcpEngine) StopIfAgentModeChanged() (stopped bool, pending bool) {
	return e.stopIfAgentModeChangedExcluding(nil)
}

func (e *SharedAcpEngine) stopIfAgentModeChangedExcluding(exclude *AcpProjectSession) (stopped bool, pending bool) {
	if e == nil || e.auxiliary || e.agentName == ImageGenAgentName {
		return false, false
	}
	e.modeStopMu.Lock()
	defer e.modeStopMu.Unlock()
	e.mu.Lock()
	alive := e.cmd != nil && e.cmd.Process != nil
	started := e.startedAgentMode
	booting := e.booting
	bootMode := e.bootingAgentMode
	stopping := e.stopping
	stopMode := e.stoppingAgentMode
	e.mu.Unlock()
	target := effectiveAgyAgentMode()
	if booting && bootMode != "" && bootMode != target {
		return false, true
	}
	if stopping && stopMode != "" && stopMode != target {
		return false, true
	}
	if !alive || started == "" || started == target {
		return false, false
	}
	if booting || stopping || e.hasSessionListeners() || e.hasPendingRPCs() || promptsInFlightCount() > 0 {
		return false, true
	}
	if gs := activeGatewayPool.Load(); gs != nil && gs.engine() == e {
		gs.workerAdmitMu.Lock()
		if !e.ModeSwitchPending() {
			gs.workerAdmitMu.Unlock()
			return false, false
		}
		if e.IsBooting() || e.hasSessionListeners() || e.hasPendingRPCs() || promptsInFlightCount() > 0 || gatewayHasBusyOrSpawningSessionsExcluding(gs, exclude) {
			gs.workerAdmitMu.Unlock()
			return false, true
		}
		e.StopEngine()
		gs.workerAdmitMu.Unlock()
	} else {
		e.StopEngine()
	}
	if e.ModeSwitchPending() {
		return false, true
	}
	// Now that the previous engine has stopped, it is safe to sync PureApiHome hooks/settings
	// for the target mode (e.g., removing hooks.json after a default -> custom switch), unless
	// another engine transition still requires Default Agent hooks.
	if targetNow := effectiveAgyAgentMode(); targetNow == AgentModeDefault || !e.RequiresDefaultAgentHooks() {
		EnsurePureApiHomeForMode(targetNow)
	}
	publishEngineInfo()
	return true, false
}

// WaitModeSwitchIdle waits for any in-flight StopIfAgentModeChanged drain goroutine to finish.
func (e *SharedAcpEngine) WaitModeSwitchIdle() {
	if e == nil {
		return
	}
	e.modeStopMu.Lock()
	e.modeStopMu.Unlock()
}

// RecyclePending reports whether the live primary engine generation was flagged for recycle
// (e.g. after booting with zero advertised models during a transient upstream loadCodeAssist 503).
func (e *SharedAcpEngine) RecyclePending() bool {
	if e == nil || e.auxiliary {
		return false
	}
	pg := e.poisonedGen.Load()
	if pg == 0 || pg != e.gen.Load() {
		return false
	}
	e.mu.Lock()
	alive := e.cmd != nil && e.cmd.Process != nil
	e.mu.Unlock()
	return alive
}

func gatewayHasOtherActiveSessionsForRecycle(gs *GatewayServer, exclude *AcpProjectSession) bool {
	if gs == nil {
		return false
	}
	if gs.activeProbeWorkers.Load() > 0 || gs.hasClosingSids() {
		return true
	}
	gs.mu.RLock()
	defer gs.mu.RUnlock()
	for _, s := range gs.sessions {
		if s == exclude {
			// The failing caller has already closed/unregistered its failed sid and is returning an
			// error; ignore its transient spawning/IsBusy/turnClaimed flags so an otherwise idle
			// poisoned engine recycles immediately.
			s.mu.Lock()
			busy := s.SessionID != "" || s.PromptInFlight || s.isClosingOrAsyncLocked()
			s.mu.Unlock()
			if busy {
				return true
			}
			continue
		}
		s.mu.Lock()
		busy := s.SessionID != "" || s.spawning || s.IsBusy || s.turnClaimed || s.PromptInFlight || s.isClosingOrAsyncLocked()
		s.mu.Unlock()
		if busy {
			return true
		}
	}
	return false
}

// StopIfPoisoned stops the primary engine if its current generation was flagged for recycle
// and no active session listeners, pending RPCs, in-flight prompts, or busy/spawning sessions
// remain on it; otherwise returns pending=true so it stops automatically once active work drains.
func (e *SharedAcpEngine) StopIfPoisoned() (stopped bool, pending bool) {
	return e.stopIfPoisonedExcluding(nil)
}

func (e *SharedAcpEngine) stopIfPoisonedExcluding(exclude *AcpProjectSession) (stopped bool, pending bool) {
	if e == nil || e.auxiliary {
		return false, false
	}
	e.modeStopMu.Lock()
	defer e.modeStopMu.Unlock()
	pg := e.poisonedGen.Load()
	if pg == 0 || pg != e.gen.Load() {
		return false, false
	}
	e.mu.Lock()
	alive := e.cmd != nil && e.cmd.Process != nil
	booting := e.booting
	stopping := e.stopping
	e.mu.Unlock()
	if !alive {
		e.poisonedGen.CompareAndSwap(pg, 0)
		return false, false
	}
	if booting || stopping || e.hasSessionListeners() || e.hasPendingRPCs() || promptsInFlightCount() > 0 {
		return false, true
	}
	if gs := activeGatewayPool.Load(); gs != nil && gs.engine() == e {
		gs.workerAdmitMu.Lock()
		if !e.RecyclePending() {
			gs.workerAdmitMu.Unlock()
			return false, false
		}
		if e.IsBooting() || e.hasSessionListeners() || e.hasPendingRPCs() || promptsInFlightCount() > 0 || gatewayHasOtherActiveSessionsForRecycle(gs, exclude) {
			gs.workerAdmitMu.Unlock()
			return false, true
		}
		e.StopEngine()
		gs.workerAdmitMu.Unlock()
	} else {
		e.StopEngine()
	}
	publishEngineInfo()
	return true, false
}

// MarkPoisonedForRecycle flags the specified engine generation (or the current generation when
// gen == 0) for safe recycle and attempts an immediate idle stop, ignoring exclude's transient
// spawn flags.
func (e *SharedAcpEngine) MarkPoisonedForRecycle(gen uint64, exclude *AcpProjectSession) (stopped bool, pending bool) {
	if e == nil || e.auxiliary {
		return false, false
	}
	curGen := e.gen.Load()
	if curGen == 0 {
		return false, false
	}
	if gen == 0 {
		gen = curGen
	}
	if gen != curGen {
		return false, false
	}
	e.poisonedGen.Store(gen)
	if gs := activeGatewayPool.Load(); gs != nil && gs.engine() == e {
		gs.preparePoisonedEngineRecycle(exclude)
	}
	stopped, pending = e.stopIfPoisonedExcluding(exclude)
	if !stopped && !pending {
		// preparePoisonedEngineRecycle's UnregisterSession drain goroutine (or a concurrent drainer)
		// may have already stopped this poisoned generation.
		if !e.IsAlive() || e.gen.Load() != gen {
			return true, false
		}
	}
	return stopped, pending
}

func (e *SharedAcpEngine) IsBooting() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.booting || e.stopping
}

var (
	acpSemverRe   = regexp.MustCompile(`\b(\d+\.\d+\.\d+)\b`)
	semverCacheMu sync.Mutex
	semverCache   = map[string]string{}
)

func detectAgySemver(binPath string) string {
	const fallback = "1.5.10"
	if strings.TrimSpace(binPath) == "" {
		return fallback
	}
	cacheKey := binPath
	resolvedPath := binPath
	if resolved, err := filepath.EvalSymlinks(binPath); err == nil && resolved != "" {
		resolvedPath = resolved
		if st, sErr := os.Stat(resolved); sErr == nil {
			cacheKey = fmt.Sprintf("%s|%d|%d", resolved, st.Size(), st.ModTime().UnixNano())
		} else {
			cacheKey = resolved
		}
	}
	if testing.Testing() {
		if fakeVer := gwcfg.Current().FakeAcpVersion; fakeVer != "" {
			cacheKey += "|fake=" + fakeVer
		}
	}
	semverCacheMu.Lock()
	if v, ok := semverCache[cacheKey]; ok {
		semverCacheMu.Unlock()
		return v
	}
	semverCacheMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, binPath, "--version").Output()
	if err == nil {
		if m := acpSemverRe.FindStringSubmatch(string(out)); len(m) == 2 {
			ver := m[1]
			semverCacheMu.Lock()
			semverCache[cacheKey] = ver
			semverCacheMu.Unlock()
			return ver
		}
	}
	// Fallback 1: infer from versioned install directory (e.g. /data/agy/1.5.16-8996aedf/agy-acp-900k)
	// without permanently poisoning semverCache if --version timed out under cold-boot CPU contention.
	if parent := filepath.Base(filepath.Dir(resolvedPath)); parent != "" {
		if m := acpSemverRe.FindStringSubmatch(parent); len(m) == 2 {
			return m[1]
		}
	}
	return fallback
}

func (e *SharedAcpEngine) EnsureStarted() error {
	if err := circuitError(); err != nil {
		return err
	}
	agentName := e.agentName
	if agentName == "" {
		agentName = McpBridgeName
	}
	appDataDir := strings.TrimSpace(e.appDataDir)
	if appDataDir == "" {
		appDataDir = DefaultAppDataDirName
	}
	isImageGen := agentName == ImageGenAgentName
	isMediaRelay := agentName == MediaRelayAgentName

	e.mu.Lock()
	for e.booting || e.stopping {
		e.bootCond.Wait()
	}
	if e.cmd != nil && e.cmd.Process != nil {
		e.mu.Unlock()
		return circuitError()
	}
	mainMode := effectiveAgyAgentMode()
	effectiveMode := mainMode
	if isImageGen {
		// ws-imagegen uses a dedicated image quota pool (#1680) and requires --agent ws-imagegen.
		// Its plugin frontmatter sets inheritCustomizations: false, so PureApiHome/config/hooks.json
		// must continue reflecting mainMode and never be deleted when ws-imagegen starts.
		effectiveMode = AgentModeCustom
	}
	e.booting = true
	e.bootingAgentMode = effectiveMode
	e.mu.Unlock()

	defer func() {
		e.mu.Lock()
		e.booting = false
		e.bootingAgentMode = ""
		e.bootCond.Broadcast()
		e.mu.Unlock()
	}()

	// Child agy processes keep an isolated 180MiB GOMEMLIMIT rather than inheriting the
	// gateway's 256MiB ceiling so 8 resident workers stay well inside container memory bounds.
	snap := gwcfg.Current()
	gomem := snap.ChildGoMemLimit
	gogc := snap.ChildGoGC
	// Upstream proxy for agy -> Google. Fail closed if primary has an explicit invalid/unresolved proxy config.
	proxy, proxyErr := resolvePrimaryUpstreamProxyChecked()
	if proxyErr != nil {
		LogEvent("ACP_PROXY_CONFIG_ERR", "Refusing to start primary engine with invalid/unresolved account proxy", map[string]any{
			"error": proxyErr.Error(),
		})
		return proxyErr
	}

	pureHomeMode := mainMode
	if (isImageGen || isMediaRelay) && GlobalEngine != nil && GlobalEngine.RequiresDefaultAgentHooks() {
		// Never strip PureApiHome/config/hooks.json while a default-mode main engine is alive, booting, or stopping.
		pureHomeMode = AgentModeDefault
	}
	EnsurePureApiHomeForMode(pureHomeMode)
	geminiDir := PureApiHome
	procCwd := DefaultCwd
	if !isMediaRelay && !isImageGen && effectiveMode == AgentModeDefault {
		if err := verifyDefaultAgentSandboxReady(PureApiHome); err != nil {
			LogEvent("ACP_SANDBOX_VERIFY_FAILED", "Refusing to start Default Agent 1x engine without verified PreToolUse hooks and strict settings", map[string]any{
				"home":  PureApiHome,
				"error": err.Error(),
			})
			return err
		}
		procCwd = ensureDefaultAgentEmptyCwd()
	}
	agyHome := resolveIsolatedAgyHome(PureApiHome)
	mediaTmpDir := ""
	if isMediaRelay {
		mh, mhErr := ensureMediaRelayHomeForMode(PureApiHome, effectiveMode)
		if mhErr != nil {
			return mhErr
		}
		geminiDir = mh
		appDataDir = MediaRelayAppDataDirName
		procCwd = filepath.Join(mh, "empty-cwd")
		agyHome = filepath.Join(mh, "empty-home")
		mediaTmpDir = filepath.Join(mh, "tmp")
		if effectiveMode == AgentModeDefault {
			if err := verifyMediaRelayDefaultSandboxReady(geminiDir); err != nil {
				LogEvent("ACP_SANDBOX_VERIFY_FAILED", "Refusing to start Default Agent 1x ws-media engine without verified PreToolUse hooks and strict settings", map[string]any{
					"home":  geminiDir,
					"error": err.Error(),
				})
				return err
			}
		}
	} else if appDataDir != DefaultAppDataDirName {
		ensureIsolatedAppDataDir(PureApiHome, appDataDir)
	}
	startCat := "ACP_ENGINE_START"
	startMsg := "Starting single shared agy-acp-900k Pure-API engine (Go Native)"
	if isMediaRelay {
		startCat = "ACP_MEDIARELAY_ENGINE_START"
		startMsg = "Starting dedicated agy-acp-900k " + agentName + " engine (Go Native)"
	} else if e.auxiliary {
		startCat = "ACP_IMAGEGEN_ENGINE_START"
		startMsg = "Starting dedicated agy-acp-900k " + agentName + " engine (Go Native)"
	}
	loggedAgent := agentName
	if !isImageGen && effectiveMode == AgentModeDefault {
		loggedAgent = ""
	}
	LogEvent(startCat, startMsg, map[string]any{
		"agent":      loggedAgent,
		"agentMode":  effectiveMode,
		"appDataDir": appDataDir,
		"home":       geminiDir,
		"gomemlimit": gomem,
	})

	clientVer := detectAgySemver(PatchedAgyBin)
	// Note (#1898 / #1890): Do NOT pass --include-default-customizations=false here.
	// In custom mode (<=1.5.16 or AGY_ACP_AGENT_MODE=custom), agent-level isolation is enforced
	// via --agent <name> with `inheritCustomizations: false` + `excludeDefaultComponents: true`.
	// In default mode (>=1.5.17 under auto, or AGY_ACP_AGENT_MODE=default), omitting --agent
	// keeps requestType="agent" (1.000x billing) while isolating tools via <geminiDir>/config/hooks.json
	// RE2 DFA-complement PreToolUse hook, strict settings.json, and neutral read-only empty-cwd.
	args := []string{
		"acp",
		"--gemini-dir", geminiDir,
		"--app-data-dir", appDataDir,
	}
	if isImageGen || effectiveMode != AgentModeDefault {
		args = append(args, "--agent", agentName)
	}
	// Both ws-imagegen and ws-media are single-concurrency auxiliary engines; omitting
	// --process-per-session avoids a ~121 MiB redundant front-router process per engine.
	if !isImageGen && !isMediaRelay {
		args = append(args, "--process-per-session")
	}
	args = append(args,
		"--disable-telemetry",
	)
	cmd := exec.Command(PatchedAgyBin, args...)
	cmd.Dir = procCwd
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Env = wrapLeafAgyEnvWithTelemetryProxy(
		currentProcessAccountID(),
		proxy,
		[]string{PureApiHome, geminiDir, agyHome, mediaTmpDir},
		buildAgySubprocessEnv(os.Environ(), agyHome, mediaTmpDir, gogc, gomem, proxy),
	)

	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	resolvedBin, errEval := filepath.EvalSymlinks(PatchedAgyBin)
	if errEval != nil || resolvedBin == "" {
		resolvedBin = PatchedAgyBin
	}
	startedHome := PureApiHome

	tosMu.Lock()
	if tripped, _ := tosTrippedLocked(); tripped {
		tosMu.Unlock()
		return newCircuitError()
	}
	if !isMediaRelay && !isImageGen && effectiveMode == AgentModeDefault {
		if err := verifyDefaultAgentSandboxReady(PureApiHome); err != nil {
			tosMu.Unlock()
			LogEvent("ACP_SANDBOX_VERIFY_FAILED", "Refusing to start Default Agent 1x engine without verified PreToolUse hooks and strict settings", map[string]any{
				"home":  PureApiHome,
				"error": err.Error(),
			})
			return err
		}
	}
	if isMediaRelay && effectiveMode == AgentModeDefault {
		if err := verifyMediaRelayDefaultSandboxReady(geminiDir); err != nil {
			tosMu.Unlock()
			LogEvent("ACP_SANDBOX_VERIFY_FAILED", "Refusing to start Default Agent 1x ws-media engine without verified PreToolUse hooks and strict settings", map[string]any{
				"home":  geminiDir,
				"error": err.Error(),
			})
			return err
		}
	}
	if !e.auxiliary {
		recordEngineBinary()
	}
	if err := cmd.Start(); err != nil {
		tosMu.Unlock()
		return err
	}

	myGen := e.gen.Add(1)
	e.poisonedGen.Store(0)
	e.mu.Lock()
	e.capsMu.Lock()
	e.caps = acpCapabilities{}
	e.capsReady = false
	e.capsMu.Unlock()
	e.cmd = cmd
	e.startedBin = resolvedBin
	e.startedHome = startedHome
	e.startedTZ = lookupEnvSliceValue(cmd.Env, "TZ")
	e.startedAgentMode = effectiveMode
	done := make(chan struct{})
	replyCh := make(chan map[string]any, 256)
	e.exitDone = done
	e.replyCh = replyCh
	e.stdin = bufio.NewWriterSize(stdinPipe, e.pipeBufSize())
	e.stdinCloser = stdinPipe
	e.stdinWD = nil
	e.mu.Unlock()
	_ = e.controlReplyQueueFor(replyCh)

	go e.writeControlRepliesLoop(replyCh, done)
	go func() { defer close(done); e.readStdoutLoop(stdoutPipe, cmd, myGen) }()
	tosMu.Unlock()

	rawInit, err := e.RPC("initialize", buildAcpInitializeParams(clientVer), 60*time.Second)
	if err != nil {
		e.StopEngine()
		return err
	}
	caps, err := parseAcpCapabilities(rawInit)
	if err != nil {
		e.StopEngine()
		return err
	}
	e.mu.Lock()
	stillSame := e.cmd == cmd
	if stillSame {
		e.capsMu.Lock()
		e.caps = caps
		e.capsReady = true
		e.capsMu.Unlock()
	}
	e.mu.Unlock()
	if !stillSame {
		return errors.New("shared ACP engine exited during initialize")
	}
	if !e.auxiliary {
		recordObservedNativeMultimodal(resolvedBin, caps.SupportsNativeMultimodal())
		publishEngineInfo()
	}
	return nil
}

func processGroupAlive(pgid int) bool {
	if pgid <= 0 {
		return false
	}
	err := syscall.Kill(-pgid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func ensureProcessGroupStopped(pgid int, grace time.Duration) {
	if !processGroupAlive(pgid) {
		return
	}
	if grace > 0 {
		deadline := time.Now().Add(grace)
		for time.Now().Before(deadline) {
			if !processGroupAlive(pgid) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if processGroupAlive(pgid) {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
	}
}

func (e *SharedAcpEngine) StopEngine() {
	e.mu.Lock()
	for e.stopping {
		e.bootCond.Wait()
	}
	e.stopping = true
	prevMode := e.startedAgentMode
	e.stoppingAgentMode = prevMode
	cmd, done, stdinCloser, wd := e.cmd, e.exitDone, e.stdinCloser, e.stdinWD
	e.cmd, e.startedBin, e.startedHome, e.startedTZ, e.startedAgentMode, e.stdin, e.stdinCloser, e.replyCh, e.stdinWD = nil, "", "", "", "", nil, nil, nil, nil
	e.capsMu.Lock()
	e.caps = acpCapabilities{}
	e.capsReady = false
	e.capsMu.Unlock()
	e.poisonedGen.Store(0)
	e.mu.Unlock()
	e.replyMu.Lock()
	e.replyQueue = nil
	e.replyMu.Unlock()
	if wd != nil {
		wd.closeOwned()
	}
	defer func() {
		e.mu.Lock()
		e.stopping = false
		e.stoppingAgentMode = ""
		e.bootCond.Broadcast()
		e.mu.Unlock()
	}()
	if stdinCloser != nil {
		_ = stdinCloser.Close()
	}
	pgid := 0
	if cmd != nil && cmd.Process != nil {
		pgid = cmd.Process.Pid
		if processGroupAlive(pgid) {
			_ = syscall.Kill(-pgid, syscall.SIGTERM)
		} else {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
	}
	if done != nil {
		select {
		case <-done:
			ensureProcessGroupStopped(pgid, 150*time.Millisecond)
			return
		case <-time.After(2 * time.Second):
		}
		if processGroupAlive(pgid) {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		} else if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		<-done
		ensureProcessGroupStopped(pgid, 0)
	}
}

const (
	maxAcpOutboundJSONBytes = 56 * 1024 * 1024
	maxAcpInboundLineBytes  = 128 * 1024 * 1024
)

var stdinWriteWatchdogTimeout = 15 * time.Second

var errAcpStdoutLineTooLong = errors.New("ACP stdout JSON-RPC line exceeded 128MB limit")

func lookupEnvSliceValue(baseEnv []string, key string) string {
	prefix := key + "="
	val := ""
	for _, kv := range baseEnv {
		if strings.HasPrefix(kv, prefix) {
			val = strings.TrimSpace(kv[len(prefix):])
		}
	}
	return val
}

// resolveGlibcMallocEnv resolves glibc ptmalloc2 arena/trim/mmap defaults for leaf agy subprocesses,
// honoring any explicit non-empty override inherited from parent env.
func resolveGlibcMallocEnv(baseEnv []string) (arenaMax, trimThresh, mmapThresh string) {
	arenaMax = lookupEnvSliceValue(baseEnv, "MALLOC_ARENA_MAX")
	if arenaMax == "" {
		arenaMax = "2"
	}
	trimThresh = lookupEnvSliceValue(baseEnv, "MALLOC_TRIM_THRESHOLD_")
	if trimThresh == "" {
		trimThresh = "65536"
	}
	mmapThresh = lookupEnvSliceValue(baseEnv, "MALLOC_MMAP_THRESHOLD_")
	if mmapThresh == "" {
		mmapThresh = "65536"
	}
	return arenaMax, trimThresh, mmapThresh
}

func buildAgySubprocessEnv(baseEnv []string, agyHome, mediaTmpDir, gogc, gomem, proxy string) []string {
	arenaMax, trimThresh, mmapThresh := resolveGlibcMallocEnv(baseEnv)
	env := make([]string, 0, len(baseEnv)+20)
	hasSSH := false
	for _, kv := range baseEnv {
		if isStrippedLeafAgySubprocessEnv(kv) {
			continue
		}
		if agyHome != "" && strings.HasPrefix(kv, "HOME=") {
			continue
		}
		if mediaTmpDir != "" && strings.HasPrefix(kv, "TMPDIR=") {
			continue
		}
		if strings.HasPrefix(kv, "SSH_CONNECTION=") {
			hasSSH = true
		}
		env = append(env, kv)
	}
	if agyHome != "" {
		env = append(env, "HOME="+agyHome)
		if runtime.GOOS == "darwin" && !hasSSH {
			env = append(env, "SSH_CONNECTION=1 1 1 1")
		}
	}
	if mediaTmpDir != "" {
		env = append(env, "TMPDIR="+mediaTmpDir)
	}
	env = append(env,
		"GOGC="+gogc,
		"GOMEMLIMIT="+gomem,
		"MALLOC_ARENA_MAX="+arenaMax,
		"MALLOC_TRIM_THRESHOLD_="+trimThresh,
		"MALLOC_MMAP_THRESHOLD_="+mmapThresh,
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/dev/null",
		"AGY_CLI_DISABLE_AUTO_UPDATE=true",
		"AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1",
		"HTTP_PROXY="+proxy,
		"HTTPS_PROXY="+proxy,
		"http_proxy="+proxy,
		"https_proxy="+proxy,
		"ALL_PROXY=",
		"all_proxy=",
		"NO_PROXY=127.0.0.1,localhost,::1",
		"no_proxy=127.0.0.1,localhost,::1",
	)
	snap := gwcfg.Current()
	maxRetriesRaw := "1"
	compactOv := ""
	if snap != nil {
		maxRetriesRaw = strings.TrimSpace(snap.UpstreamMaxRetries)
		compactOv = strings.TrimSpace(snap.UpstreamAutoCompactOverride)
	}
	if maxRetriesRaw != "" && maxRetriesRaw != "0" && maxRetriesRaw != "-1" {
		if n, err := strconv.Atoi(maxRetriesRaw); err == nil && n > 0 {
			env = append(env, "AGY_CLI_MODEL_API_MAX_RETRIES="+strconv.Itoa(n))
		}
	}
	if compactOv != "" && !strings.ContainsAny(compactOv, "\r\n\x00") {
		env = append(env, "AGY_CLI_AUTO_COMPACT_OVERRIDE="+compactOv)
	}
	if tz, lang := resolvePrimaryAccountLocaleEnv(proxy); tz != "" || lang != "" {
		env = applyAccountLocaleEnv(env, tz, lang)
	}
	env = appendIsolatedXDGAndTmpEnv(env, agyHome, mediaTmpDir)
	return env
}

func isStrippedAgyEngineEnv(kv string) bool {
	for _, prefix := range []string{
		"GOGC=", "GOMEMLIMIT=",
		"MALLOC_ARENA_MAX=", "MALLOC_TRIM_THRESHOLD_=", "MALLOC_MMAP_THRESHOLD_=",
		"DBUS_SESSION_BUS_ADDRESS=", "AGY_CLI_DISABLE_AUTO_UPDATE=",
		"AGY_CLI_FORCE_FILE_TOKEN_STORAGE=",
		"AGY_CLI_DISABLE_SAFETY_FILTERING=", "AGY_CLI_VERSION_OVERRIDE=",
		"AGY_CLI_MODEL_API_MAX_RETRIES=", "AGY_CLI_AUTO_COMPACT_OVERRIDE=",
		"HTTP_PROXY=", "HTTPS_PROXY=", "http_proxy=", "https_proxy=",
		"ALL_PROXY=", "all_proxy=", "NO_PROXY=", "no_proxy=",
		"AGY_CA_CERT=", "SSL_CERT_FILE=", "SSL_CERT_DIR=",
		"XDG_CONFIG_HOME=", "XDG_CACHE_HOME=", "XDG_DATA_HOME=", "XDG_STATE_HOME=",
		"GEMINI_API_KEY=", "GOOGLE_API_KEY=", "GOOGLE_APPLICATION_CREDENTIALS=",
		"GOOGLE_CLOUD_PROJECT=", "GOOGLE_CLOUD_LOCATION=", "GOOGLE_CLOUD_QUOTA_PROJECT=",
		"GOOGLE_GENAI_USE_VERTEXAI=", "GCLOUD_PROJECT=", "CLOUDSDK_CORE_PROJECT=",
		"AGY_ACP_CCPA_PROJECT=", "GEMINI_HOME=",
		"ELECTRON_RUN_AS_NODE=", "CHROME_CRASHPAD_PIPE_NAME=",
	} {
		if strings.HasPrefix(kv, prefix) {
			return true
		}
	}
	return false
}

// isStrippedLeafAgySubprocessEnv strips gateway secrets and Resin proxy credentials from leaf
// official `agy` subprocesses (`agy acp` and `agy -p /usage`) so they never appear in /proc/<pid>/environ.
func isStrippedLeafAgySubprocessEnv(kv string) bool {
	if isStrippedAgyEngineEnv(kv) {
		return true
	}
	for _, prefix := range []string{
		"AGY_API_KEYS=", "AGY_API_KEYS_FILE=",
		"AGY_DASHBOARD_PASSWORD=", "AGY_DASHBOARD_PASSWORD_FILE=", "AGY_CLIENT_KEYS_FILE=",
		"AGY_RESIN_PROXY_TOKEN=", "AGY_RESIN_HOST=",
		"AGY_PROXY_PRESETS_FILE=", "AGY_UPSTREAM_PROXY=",
		"AGY_DASHBOARD_PEERS=",
		"AGY_ACP_AGENT_MODE=", "AGY_ACP_SHADOW_BUILTIN_SKILLS=",
		"AGY_TELEMETRY_PROXY_MODE=", "AGY_SYSTEM_CA_BUNDLE=",
		"AGY_UPSTREAM_MAX_RETRIES=", "AGY_UPSTREAM_AUTO_COMPACT_OVERRIDE=",
		"AGY_POOL_HALT_ON_TOS=", "AGY_POOL_HALT_VERIFY_THRESHOLD=",
		"AGY_UTILITY_UPSTREAM_API_KEY=", "AGY_UTILITY_UPSTREAM_URL=",
		"AGY_UTILITY_UPSTREAM_MODEL=", "AGY_UTILITY_UPSTREAM_FORMAT=",
	} {
		if strings.HasPrefix(kv, prefix) {
			return true
		}
	}
	return false
}

const maxControlReplyOverflow = 1024

// controlReplyQueue pairs a buffered replyCh with a bounded FIFO overflow queue so
// enqueueControlReply never blocks readStdoutLoop, never spawns unbounded overflow goroutines,
// and preserves strict FIFO ordering of permission / JSON-RPC control replies.
type controlReplyQueue struct {
	mu       sync.Mutex
	ch       chan map[string]any
	overflow []map[string]any
	head     int
	wake     chan struct{}
	dropped  atomic.Uint64
}

func (e *SharedAcpEngine) controlReplyQueueFor(ch chan map[string]any) *controlReplyQueue {
	if ch == nil {
		return nil
	}
	e.replyMu.Lock()
	defer e.replyMu.Unlock()
	if e.replyQueue != nil && e.replyQueue.ch == ch {
		return e.replyQueue
	}
	q := &controlReplyQueue{
		ch:   ch,
		wake: make(chan struct{}, 1),
	}
	e.replyQueue = q
	return q
}

func (q *controlReplyQueue) enqueue(payload map[string]any) bool {
	q.mu.Lock()
	if len(q.overflow)-q.head == 0 {
		select {
		case q.ch <- payload:
			q.mu.Unlock()
			return true
		default:
		}
	}
	if len(q.overflow)-q.head >= maxControlReplyOverflow {
		q.dropped.Add(1)
		q.mu.Unlock()
		return false
	}
	q.overflow = append(q.overflow, payload)
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return true
}

func (q *controlReplyQueue) popNext() (map[string]any, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	// Strict FIFO: replyCh always contains older entries than overflow.
	select {
	case p := <-q.ch:
		return p, true
	default:
	}
	if q.head >= len(q.overflow) {
		q.overflow = q.overflow[:0]
		q.head = 0
		return nil, false
	}
	p := q.overflow[q.head]
	q.overflow[q.head] = nil
	q.head++
	if q.head == len(q.overflow) {
		q.overflow = q.overflow[:0]
		q.head = 0
	} else if q.head >= 64 && q.head*2 >= len(q.overflow) {
		n := copy(q.overflow, q.overflow[q.head:])
		clear(q.overflow[n:])
		q.overflow = q.overflow[:n]
		q.head = 0
	}
	return p, true
}

// stdinWatchdog monitors blocked stdin pipe writes using a single reusable time.Timer per engine
// generation, eliminating per-write time.AfterFunc allocations while keeping clean shutdown and
// race-free arm/disarm semantics.
type stdinWatchdog struct {
	eng       *SharedAcpEngine
	stopCh    <-chan struct{}
	ownedStop chan struct{}
	stopOnce  sync.Once
	kickCh    chan struct{}
	seq       atomic.Uint64 // odd = write in flight, even = disarmed
	deadline  atomic.Int64  // unix nano deadline for active write
	fireAtNs  atomic.Int64  // unix nano currently armed on timer (0 = idle)
	cmd       atomic.Pointer[exec.Cmd]
	doneCh    chan struct{}
}

func newStdinWatchdog(eng *SharedAcpEngine, exitDone <-chan struct{}) *stdinWatchdog {
	wd := &stdinWatchdog{
		eng:    eng,
		stopCh: exitDone,
		kickCh: make(chan struct{}, 1),
		doneCh: make(chan struct{}),
	}
	if wd.stopCh == nil {
		wd.ownedStop = make(chan struct{})
		wd.stopCh = wd.ownedStop
	}
	go wd.run()
	return wd
}

func (wd *stdinWatchdog) closeOwned() {
	if wd != nil && wd.ownedStop != nil {
		wd.stopOnce.Do(func() { close(wd.ownedStop) })
	}
}

func (wd *stdinWatchdog) arm(cmd *exec.Cmd, timeout time.Duration) {
	if wd == nil || cmd == nil || timeout <= 0 {
		return
	}
	dl := time.Now().Add(timeout).UnixNano()
	wd.cmd.Store(cmd)
	wd.deadline.Store(dl)
	wd.seq.Add(1) // odd = active write
	fireAt := wd.fireAtNs.Load()
	if fireAt == 0 || dl < fireAt {
		select {
		case wd.kickCh <- struct{}{}:
		default:
		}
	}
}

func (wd *stdinWatchdog) disarm() {
	if wd == nil {
		return
	}
	wd.seq.Add(1) // even = disarmed
	wd.cmd.Store(nil)
}

func (wd *stdinWatchdog) run() {
	defer close(wd.doneCh)
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()
	timerArmed := false
	disarmTimer := func() {
		if timerArmed {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerArmed = false
		}
	}
	for {
		select {
		case <-wd.stopCh:
			return
		default:
		}
		// Dekker ordering: clear fireAtNs before checking seq so a concurrent arm() never misses wakeup.
		wd.fireAtNs.Store(0)
		seq1 := wd.seq.Load()
		if seq1&1 == 0 {
			disarmTimer()
			select {
			case <-wd.stopCh:
				return
			case <-wd.kickCh:
			}
			continue
		}
		dl := wd.deadline.Load()
		curCmd := wd.cmd.Load()
		if wd.seq.Load() != seq1 || curCmd == nil {
			continue
		}
		nowNs := time.Now().UnixNano()
		if nowNs >= dl {
			disarmTimer()
			wd.eng.mu.Lock()
			same := wd.eng.cmd == curCmd
			wd.eng.mu.Unlock()
			if same {
				LogEvent("ACP_STDIN_WEDGED", "Shared ACP engine stdin blocked past watchdog; restarting engine", nil)
				wd.eng.StopEngine()
				return
			}
			continue
		}
		rem := time.Duration(dl - nowNs)
		disarmTimer()
		wd.fireAtNs.Store(dl)
		if wd.seq.Load() != seq1 {
			continue
		}
		timer.Reset(rem)
		timerArmed = true
		select {
		case <-wd.stopCh:
			return
		case <-wd.kickCh:
		case <-timer.C:
			timerArmed = false
		}
	}
}

func (e *SharedAcpEngine) writeControlRepliesLoop(replyCh chan map[string]any, stop <-chan struct{}) {
	q := e.controlReplyQueueFor(replyCh)
	if q == nil {
		return
	}
	for {
		select {
		case <-stop:
			return
		default:
		}
		if payload, ok := q.popNext(); ok {
			if payload != nil {
				_ = e.sendRawJSON(payload)
			}
			continue
		}
		select {
		case <-stop:
			return
		case payload := <-replyCh:
			if payload != nil {
				_ = e.sendRawJSON(payload)
			}
		case <-q.wake:
		}
	}
}

func (e *SharedAcpEngine) EnqueueControlReply(payload map[string]any) {
	e.enqueueControlReply(payload)
}

func (e *SharedAcpEngine) enqueueControlReply(payload map[string]any) {
	if payload == nil {
		return
	}
	e.mu.Lock()
	ch := e.replyCh
	e.mu.Unlock()
	if ch == nil {
		return
	}
	q := e.controlReplyQueueFor(ch)
	if q == nil {
		return
	}
	if !q.enqueue(payload) {
		dropped := q.dropped.Load()
		if dropped == 1 || dropped%64 == 0 {
			LogEvent("ACP_CONTROL_REPLY_DROPPED", "Bounded ACP control reply queue full; dropping control reply instead of spawning overflow goroutine", map[string]any{
				"droppedTotal": dropped,
			})
		}
	}
}

func (e *SharedAcpEngine) sendRawJSON(payload map[string]any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if len(b)+1 > maxAcpOutboundJSONBytes {
		return &SoftError{
			StatusCode: http.StatusRequestEntityTooLarge,
			ErrorType:  "invalid_request_error",
			Message:    fmt.Sprintf("outbound ACP JSON-RPC payload (%d bytes) exceeds %d byte pipe limit", len(b)+1, maxAcpOutboundJSONBytes),
		}
	}
	recordAcpLine("out", b)
	if McpTrace {
		head := b
		if len(head) > 2048 {
			head = head[:2048]
			for len(head) > 0 && !utf8.Valid(head) {
				head = head[:len(head)-1]
			}
		}
		pv := boundPeerStringUTF8(redactSecretsInString(string(head)), 400)
		LogEvent("ACP_OUT", pv, nil)
	}
	e.stdinMu.Lock()
	defer e.stdinMu.Unlock()
	if method, _ := payload["method"].(string); method != "" && method != "session/close" && method != "session/cancel" {
		if tripped, _ := IsTosTripped(); tripped {
			return newCircuitError()
		}
	}
	wdTimeout := stdinWriteWatchdogTimeout
	e.mu.Lock()
	w := e.stdin
	curCmd := e.cmd
	var wd *stdinWatchdog
	if w != nil && wdTimeout > 0 && curCmd != nil {
		exitDone := e.exitDone
		if e.stdinWD == nil || (exitDone != nil && e.stdinWD.stopCh != exitDone) {
			if e.stdinWD != nil {
				e.stdinWD.closeOwned()
			}
			e.stdinWD = newStdinWatchdog(e, exitDone)
		}
		wd = e.stdinWD
	}
	e.mu.Unlock()
	if w == nil {
		return errors.New("shared ACP engine not running")
	}
	if wd != nil {
		wd.arm(curCmd, wdTimeout)
		defer wd.disarm()
	}
	if _, err := w.Write(b); err != nil {
		return err
	}
	if err := w.WriteByte('\n'); err != nil {
		return err
	}
	return w.Flush()
}

type activityRPCEngine interface {
	RPCWithActivity(ctx context.Context, method string, params any, idleTimeout, maxDuration time.Duration, lastActivityElapsedNs *atomic.Int64, start time.Time) (json.RawMessage, error)
}

type promptIdlePhase struct {
	timeout   time.Duration
	phaseName string
	since     time.Time
	wakeCap   time.Duration
}

type splitActivityRPCEngine interface {
	RPCWithSplitActivity(ctx context.Context, method string, params any, maxDuration time.Duration, lastActivityElapsedNs *atomic.Int64, start time.Time, phaseFn func() promptIdlePhase) (json.RawMessage, error)
}

func (e *SharedAcpEngine) sendPendingRPC(method string, params any) (int64, chan rpcResult, error) {
	if method != "session/close" && method != "session/cancel" {
		if err := circuitError(); err != nil {
			return 0, nil, err
		}
	}
	id := e.nextID.Add(1)
	ch := make(chan rpcResult, 1)
	e.pending.Store(id, ch)
	err := e.sendRawJSON(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		e.pending.Delete(id)
		return 0, nil, err
	}
	return id, ch, nil
}

func unwrapRPCResult(res rpcResult) (json.RawMessage, error) {
	if res.Err != nil && IsTosViolationError(res.Err.Error()) {
		TripTosCircuitBreaker(res.Err.Error())
		return nil, newCircuitError()
	}
	return res.Result, res.Err
}

func (e *SharedAcpEngine) RPCWithSplitActivity(ctx context.Context, method string, params any, maxDuration time.Duration, lastActivityElapsedNs *atomic.Int64, start time.Time, phaseFn func() promptIdlePhase) (json.RawMessage, error) {
	if phaseFn == nil {
		return e.RPCWithActivity(ctx, method, params, PromptIdleTimeout, maxDuration, lastActivityElapsedNs, start)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id, ch, err := e.sendPendingRPC(method, params)
	if err != nil {
		return nil, err
	}
	defer e.pending.Delete(id)

	if start.IsZero() {
		start = time.Now()
	}
	initPhase := phaseFn()
	initTO := initPhase.timeout
	if initTO <= 0 {
		initTO = 1800 * time.Second
	}
	if maxDuration <= 0 {
		maxDuration = 43200 * time.Second
	}
	if maxDuration < initTO {
		maxDuration = initTO
	}
	firstWait := initTO
	if initPhase.wakeCap > 0 && initPhase.wakeCap < firstWait {
		firstWait = initPhase.wakeCap
	}
	if firstWait < time.Millisecond {
		firstWait = time.Millisecond
	}

	idleTimer := time.NewTimer(firstWait)
	defer idleTimer.Stop()
	hardTimer := time.NewTimer(maxDuration)
	defer hardTimer.Stop()

	for {
		select {
		case res := <-ch:
			return unwrapRPCResult(res)
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-hardTimer.C:
			return nil, fmt.Errorf("ACP RPC %s timed out after max duration %v", method, maxDuration)
		case <-idleTimer.C:
			ph := phaseFn()
			curTO := ph.timeout
			if curTO <= 0 {
				curTO = 1800 * time.Second
			}
			lastActTime := start
			if lastActivityElapsedNs != nil {
				if ns := lastActivityElapsedNs.Load(); ns > 0 {
					lastActTime = start.Add(time.Duration(ns))
				}
			}
			if !ph.since.IsZero() && ph.since.After(lastActTime) {
				lastActTime = ph.since
			}
			idle := time.Since(lastActTime)
			if idle < curTO {
				rem := curTO - idle
				if ph.wakeCap > 0 && rem > ph.wakeCap {
					rem = ph.wakeCap
				}
				if rem < time.Millisecond {
					rem = time.Millisecond
				}
				idleTimer.Reset(rem)
				continue
			}
			phaseTag := ph.phaseName
			if phaseTag == "" {
				phaseTag = "idle"
			}
			return nil, fmt.Errorf("ACP RPC %s timed out after %v %s idle (total %v)", method, curTO, phaseTag, time.Since(start).Round(time.Millisecond))
		}
	}
}

func (e *SharedAcpEngine) RPCWithActivity(ctx context.Context, method string, params any, idleTimeout, maxDuration time.Duration, lastActivityElapsedNs *atomic.Int64, start time.Time) (json.RawMessage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	id, ch, err := e.sendPendingRPC(method, params)
	if err != nil {
		return nil, err
	}
	defer e.pending.Delete(id)

	if idleTimeout <= 0 {
		idleTimeout = 1800 * time.Second
	}
	if maxDuration <= 0 {
		maxDuration = 43200 * time.Second
	}
	if maxDuration < idleTimeout {
		maxDuration = idleTimeout
	}
	if start.IsZero() {
		start = time.Now()
	}

	idleTimer := time.NewTimer(idleTimeout)
	defer idleTimer.Stop()
	hardTimer := time.NewTimer(maxDuration)
	defer hardTimer.Stop()

	for {
		select {
		case res := <-ch:
			return unwrapRPCResult(res)
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-hardTimer.C:
			return nil, fmt.Errorf("ACP RPC %s timed out after max duration %v", method, maxDuration)
		case <-idleTimer.C:
			if lastActivityElapsedNs != nil {
				elapsed := time.Since(start)
				last := time.Duration(lastActivityElapsedNs.Load())
				if last < 0 {
					last = 0
				}
				idle := elapsed - last
				if idle < idleTimeout {
					rem := idleTimeout - idle
					if rem < time.Millisecond {
						rem = time.Millisecond
					}
					idleTimer.Reset(rem)
					continue
				}
			}
			return nil, fmt.Errorf("ACP RPC %s timed out after %v idle (total %v)", method, idleTimeout, time.Since(start).Round(time.Millisecond))
		}
	}
}

func (e *SharedAcpEngine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	id, ch, err := e.sendPendingRPC(method, params)
	if err != nil {
		return nil, err
	}
	defer e.pending.Delete(id)

	if timeout <= 0 {
		timeout = 180 * time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return unwrapRPCResult(res)
	case <-timer.C:
		return nil, fmt.Errorf("ACP RPC %s timed out after %v", method, timeout)
	}
}

func isBenignCloseSessionErr(err error) bool {
	if err == nil {
		return true
	}
	if isSessionNotFoundRPCError(err) {
		return true
	}
	low := strings.ToLower(err.Error())
	return strings.Contains(low, "not found") ||
		strings.Contains(low, "unknown session") ||
		strings.Contains(low, "no such session") ||
		strings.Contains(low, "session does not exist") ||
		strings.Contains(low, "shared acp engine not running") ||
		strings.Contains(low, "shared acp engine exited")
}

func (e *SharedAcpEngine) RegisterListener(sid string, listener acp.SessionListener) {
	if listener != nil {
		listener.SetEngineGen(e.CurrentGen())
	}
	e.sessionListeners.Store(sid, listener)
	RegisterGatewaySessionID(sid)
}

func (e *SharedAcpEngine) RegisterSession(sid string, sess *AcpProjectSession) {
	if sess == nil {
		e.RegisterListener(sid, nil)
		return
	}
	e.RegisterListener(sid, sess)
}

func (e *SharedAcpEngine) UnregisterSession(sid string) {
	if sid == "" {
		return
	}
	e.sessionListeners.Delete(sid)
	if !e.auxiliary && !e.hasSessionListeners() && !e.hasPendingRPCs() && promptsInFlightCount() == 0 {
		if e.ModeSwitchPending() {
			go func() {
				_, _ = e.StopIfAgentModeChanged()
			}()
		} else if e.RecyclePending() {
			go func() {
				_, _ = e.StopIfPoisoned()
			}()
		}
	}
}

func (e *SharedAcpEngine) UnregisterListener(sid string) {
	e.UnregisterSession(sid)
}

func (e *SharedAcpEngine) CloseSession(sid string) error {
	if sid == "" || !e.IsAlive() {
		e.UnregisterSession(sid)
		return nil
	}
	_, err := e.RPC("session/close", map[string]any{"sessionId": sid}, 10*time.Second)
	if isBenignCloseSessionErr(err) {
		e.UnregisterSession(sid)
		return nil
	}
	return err
}

func (e *SharedAcpEngine) CancelSession(sid string) {
	if sid == "" {
		return
	}
	if v, ok := e.sessionListeners.Load(sid); ok {
		if obs, okO := v.(acpCancelObserver); okO && obs != nil {
			obs.OnEngineCancelSession(sid)
		}
	}
	if !e.IsAlive() {
		return
	}
	_ = e.sendRawJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  "session/cancel",
		"params":  map[string]any{"sessionId": sid},
	})
}

const maxAcpReuseLineBufBytes = 1024 * 1024

func readJSONRPCLine(br *bufio.Reader, maxBytes int) ([]byte, error) {
	line, _, err := readJSONRPCLineReuse(br, maxBytes, nil)
	return line, err
}

func readJSONRPCLineReuse(br *bufio.Reader, maxBytes int, reuseBuf []byte) ([]byte, []byte, error) {
	if maxBytes <= 0 {
		maxBytes = maxAcpInboundLineBytes
	}
	buf := reuseBuf[:0]
	usedBuf := false
	for {
		frag, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if len(buf)+len(frag) > maxBytes {
				return nil, nil, errAcpStdoutLineTooLong
			}
			buf = append(buf, frag...)
			usedBuf = true
			continue
		}
		if !usedBuf {
			trimmed := bytes.TrimRight(frag, "\r\n")
			if len(trimmed) > maxBytes {
				return nil, nil, errAcpStdoutLineTooLong
			}
			return trimmed, reuseBuf, err
		}
		if len(buf)+len(frag) > maxBytes {
			return nil, nil, errAcpStdoutLineTooLong
		}
		buf = append(buf, frag...)
		trimmed := bytes.TrimRight(buf, "\r\n")
		nextBuf := buf
		if cap(nextBuf) > maxAcpReuseLineBufBytes {
			nextBuf = nil
		}
		return trimmed, nextBuf, err
	}
}

func waitCmdWithKill(cmd *exec.Cmd, killOnWait bool) {
	if cmd == nil {
		return
	}
	pgid := 0
	if cmd.Process != nil {
		pgid = cmd.Process.Pid
	}
	if killOnWait && processGroupAlive(pgid) {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
	}
	var reaped atomic.Bool
	waitCh := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		reaped.Store(true)
		close(waitCh)
	}()
	timer := time.NewTimer(1 * time.Second)
	defer timer.Stop()
	select {
	case <-waitCh:
	case <-timer.C:
		if !reaped.Load() || processGroupAlive(pgid) {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
		<-waitCh
	}
	if killOnWait {
		ensureProcessGroupStopped(pgid, 0)
	}
}

// extractMalformedRPCResponseID recovers the top-level JSON-RPC response ID when full message
// decoding fails (coder/acp-go-sdk #160) so pending callers fail immediately with -32603 instead
// of hanging until timeout. It never returns an ID when a non-empty "method" is present.
func extractMalformedRPCResponseID(line []byte) (int64, bool) {
	var probe struct {
		ID     any    `json:"id"`
		Method string `json:"method"`
	}
	if json.Unmarshal(line, &probe) == nil {
		if probe.ID != nil && probe.Method == "" {
			if numID, ok := toInt(probe.ID); ok {
				return int64(numID), true
			}
		}
		return 0, false
	}
	// Streaming fallback for truncated or syntax-corrupt JSON lines carrying a top-level numeric "id"
	// and no non-empty "method" before the syntax error.
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return 0, false
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return 0, false
	}
	var (
		foundID   bool
		idVal     int64
		hasMethod bool
	)
	for dec.More() {
		keyTok, kErr := dec.Token()
		if kErr != nil {
			break
		}
		key, okK := keyTok.(string)
		if !okK {
			break
		}
		switch key {
		case "id":
			var rawVal json.RawMessage
			if vErr := dec.Decode(&rawVal); vErr != nil {
				break
			}
			d2 := json.NewDecoder(bytes.NewReader(rawVal))
			d2.UseNumber()
			if tok2, err2 := d2.Token(); err2 == nil {
				if num, okN := tok2.(json.Number); okN {
					if n, pErr := num.Int64(); pErr == nil {
						idVal = n
						foundID = true
					}
				}
			}
		case "method":
			var rawVal json.RawMessage
			if vErr := dec.Decode(&rawVal); vErr != nil {
				return 0, false
			}
			trimmed := bytes.TrimSpace(rawVal)
			if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) && !bytes.Equal(trimmed, []byte(`""`)) {
				hasMethod = true
			}
		default:
			var skip json.RawMessage
			if sErr := dec.Decode(&skip); sErr != nil {
				if foundID && !hasMethod {
					return idVal, true
				}
				return 0, false
			}
		}
	}
	if foundID && !hasMethod {
		return idVal, true
	}
	return 0, false
}

func (e *SharedAcpEngine) readStdoutLoop(stdoutPipe any, cmd *exec.Cmd, myGen uint64) {
	r, ok := stdoutPipe.(io.Reader)
	if !ok {
		return
	}
	br := bufio.NewReaderSize(r, e.pipeBufSize())
	var lineBuf []byte
	var loopErr error

	for {
		var line []byte
		var readErr error
		line, lineBuf, readErr = readJSONRPCLineReuse(br, maxAcpInboundLineBytes, lineBuf)
		if len(line) > 0 {
			recordAcpLine("in", line)
			if McpTrace {
				pv := boundPeerStringUTF8(redactSecretsInString(string(line)), 400)
				LogEvent("ACP_IN", pv, nil)
			}
			if bytes.Contains(line, acpSessionUpdateMethodBytes) &&
				(bytes.Contains(line, acpMsgChunkBytes) || bytes.Contains(line, acpThoughtChunkBytes)) {
				var fast acpFastTextUpdateMsg
				if json.Unmarshal(line, &fast) == nil &&
					fast.ID == nil &&
					fast.Method == "session/update" &&
					fast.Params.SessionID != "" &&
					(fast.Params.Update.SessionUpdate == "agent_message_chunk" || fast.Params.Update.SessionUpdate == "agent_thought_chunk") {
					dispatchAcpTextChunk(e, fast.Params.SessionID, fast.Params.Update.SessionUpdate, fast.Params.Update.Content.Text)
					if readErr != nil {
						if !errors.Is(readErr, io.EOF) {
							loopErr = readErr
						}
						break
					}
					continue
				}
			}
			var msg struct {
				ID     any             `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
				Result json.RawMessage `json:"result"`
				Error  json.RawMessage `json:"error"`
			}
			if err := json.Unmarshal(line, &msg); err == nil {
				if msg.ID != nil && msg.Method != "" && len(msg.Result) == 0 && len(msg.Error) == 0 {
					if msg.Method == "session/request_permission" {
						var p struct {
							SessionID string                 `json:"sessionId"`
							Options   []acp.PermissionOption `json:"options"`
							ToolCall  map[string]any         `json:"toolCall"`
						}
						_ = json.Unmarshal(msg.Params, &p)
						if v, ok := e.sessionListeners.Load(p.SessionID); ok {
							if l, okL := v.(acp.SessionListener); okL && l != nil {
								l.HandlePermissionRequest(msg.ID, p.Options, p.ToolCall)
							} else {
								replyPermissionOutcomeWithEngine(e, msg.ID, p.Options, false)
							}
						} else {
							replyPermissionOutcomeWithEngine(e, msg.ID, p.Options, false)
						}
					} else {
						// The gateway advertises no fs/terminal/elicitation client capabilities. Answer any other
						// agent->client request asynchronously so readStdoutLoop never blocks on stdinPipe.
						safeMethod := boundPeerStringUTF8(msg.Method, maxAcpPeerStringBytes)
						LogEvent("ACP_CLIENT_REQUEST_REJECTED", boundPeerStringUTF8("Rejected unsupported agent->client request: "+safeMethod, maxAcpPeerStringBytes), nil)
						e.enqueueControlReply(map[string]any{
							"jsonrpc": "2.0",
							"id":      msg.ID,
							"error":   map[string]any{"code": -32601, "message": boundPeerStringUTF8("method not supported by agy-acp-gateway: "+safeMethod, maxAcpPeerStringBytes)},
						})
					}
				} else if msg.Method == "session/update" {
					dispatchAcpSessionUpdate(e, msg.Params)
				} else if msg.ID != nil {
					if numID, ok := toInt(msg.ID); ok {
						if v, okP := e.pending.LoadAndDelete(int64(numID)); okP {
							ch := v.(chan rpcResult)
							var res rpcResult
							if len(msg.Error) > 0 && string(msg.Error) != "null" {
								res = rpcResult{Err: &acpRPCError{Raw: string(msg.Error)}}
							} else {
								res = rpcResult{Result: msg.Result}
							}
							select {
							case ch <- res:
							default:
							}
						}
					}
				}
			} else {
				// coder/acp-go-sdk #160 & #142: bound decode error logs to <=1024B UTF-8 and fail any
				// matching pending RPC with -32603 immediately instead of stalling until timeout.
				boundedErr := boundPeerStringUTF8(err.Error(), maxAcpPeerStringBytes)
				boundedSnippet := boundPeerStringUTF8(redactSecretsInString(string(line)), maxAcpPeerStringBytes)
				if numID, okID := extractMalformedRPCResponseID(line); okID {
					LogEvent("ACP_DECODE_ERR", "Failed to decode ACP JSON-RPC response; failing pending RPC immediately", map[string]any{
						"rpcId":   numID,
						"error":   boundedErr,
						"snippet": boundedSnippet,
					})
					if v, okP := e.pending.LoadAndDelete(numID); okP {
						ch := v.(chan rpcResult)
						errPayload, _ := json.Marshal(map[string]any{
							"code":    -32603,
							"message": boundPeerStringUTF8("failed to decode ACP JSON-RPC response: "+boundedErr, maxAcpPeerStringBytes),
						})
						select {
						case ch <- rpcResult{Err: &acpRPCError{Raw: string(errPayload)}}:
						default:
						}
					}
				} else {
					LogEvent("ACP_DECODE_ERR", "Failed to decode inbound ACP JSON-RPC line", map[string]any{
						"error":   boundedErr,
						"snippet": boundedSnippet,
					})
				}
			}
		}
		if readErr != nil {
			if !errors.Is(readErr, io.EOF) {
				loopErr = readErr
			}
			break
		}
	}

	// Gate concurrent EnsureStarted() / StopEngine() while reaping the dead engine and draining
	// its pending RPCs & sessionListeners so a gen+1 engine cannot boot and have its state wiped.
	e.mu.Lock()
	ownStopping := false
	if !e.stopping {
		e.stopping = true
		if e.cmd == cmd {
			e.stoppingAgentMode = e.startedAgentMode
		}
		ownStopping = true
	}
	e.mu.Unlock()

	killChild := loopErr != nil
	if killChild {
		LogEvent("ACP_STDOUT_ERR", boundPeerStringUTF8("Aborted ACP stdout read loop: "+loopErr.Error(), maxAcpPeerStringBytes), nil)
		if rc, okC := stdoutPipe.(io.Closer); okC {
			_ = rc.Close()
		}
	}
	waitCmdWithKill(cmd, killChild)
	if !e.auxiliary {
		engineExitsTotal.Add(1)
	}

	e.pending.Range(func(k, v any) bool {
		ch := v.(chan rpcResult)
		select {
		case ch <- rpcResult{Err: errors.New("shared ACP engine exited")}:
		default:
		}
		e.pending.Delete(k)
		return true
	})
	e.sessionListeners.Range(func(k, v any) bool {
		sid, _ := k.(string)
		e.sessionListeners.Delete(k)
		if l, okS := v.(acp.SessionListener); okS && l != nil {
			l.OnEngineExited(sid, myGen)
		}
		return true
	})

	var exitedWD *stdinWatchdog
	e.mu.Lock()
	if e.cmd == cmd {
		e.cmd = nil
		e.startedBin = ""
		e.startedHome = ""
		e.startedTZ = ""
		e.startedAgentMode = ""
		e.stdin = nil
		e.stdinCloser = nil
		e.replyCh = nil
		e.exitDone = nil
		exitedWD = e.stdinWD
		e.stdinWD = nil
		e.capsMu.Lock()
		e.caps = acpCapabilities{}
		e.capsReady = false
		e.capsMu.Unlock()
	}
	if ownStopping {
		e.stopping = false
		e.stoppingAgentMode = ""
		e.bootCond.Broadcast()
	}
	e.mu.Unlock()
	if exitedWD != nil {
		exitedWD.closeOwned()
	}
	if e.auxiliary {
		if e.agentName == MediaRelayAgentName {
			LogEvent("ACP_MEDIARELAY_ENGINE_EXIT", "Dedicated agy-acp-900k "+e.agentName+" engine exited", nil)
		} else {
			LogEvent("ACP_IMAGEGEN_ENGINE_EXIT", "Dedicated agy-acp-900k "+e.agentName+" engine exited", nil)
		}
	} else {
		LogEvent("ACP_ENGINE_EXIT", "Shared agy-acp-900k engine exited", nil)
	}
}

const (
	maxTurnDeltaCoalesceBytes = 32 * 1024 * 1024
	maxSubscriberSpareCap     = 64
)

type turnSubscriber struct {
	cb           func(DeltaChunk)
	onBatchFlush func()
	queue        []DeltaChunk
	queueBytes   int
	draining     bool
	wake         chan struct{}
	stop         chan struct{}
	stopOnce     sync.Once
	done         chan struct{}
}

func (sub *turnSubscriber) signalStop() {
	if sub != nil {
		sub.stopOnce.Do(func() { close(sub.stop) })
	}
}

const maxSingleDeltaChunkBytes = 4096

func appendOrCoalesceDelta(buf []DeltaChunk, curBytes int, c DeltaChunk, maxBytes int) ([]DeltaChunk, int, bool) {
	n := len(c.Text) + len(c.Thinking)
	if curBytes+n > maxBytes {
		return buf, curBytes, false
	}
	if ln := len(buf); ln > 0 && buf[ln-1].Type == c.Type {
		if c.Type == "text" && len(buf[ln-1].Text)+len(c.Text) <= maxSingleDeltaChunkBytes {
			buf[ln-1].Text += c.Text
			return buf, curBytes + n, true
		}
		if c.Type == "thinking" && len(buf[ln-1].Thinking)+len(c.Thinking) <= maxSingleDeltaChunkBytes {
			buf[ln-1].Thinking += c.Thinking
			return buf, curBytes + n, true
		}
	}
	return append(buf, c), curBytes + n, true
}

type deltaGuardKey struct{}

// guardDeltaCallback wraps a non-nil HTTP/caller streaming callback with an uncontended per-request
// mutex + closed latch so session locks/queues release in O(1) nanoseconds on soft-detach while the
// departing HTTP ServeHTTP goroutine waits for any in-flight ResponseWriter Flush() before returning.
func guardDeltaCallback(ctx context.Context, onDelta func(DeltaChunk)) (context.Context, func(DeltaChunk), func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	if onDelta == nil {
		return ctx, nil, func() {}
	}
	if already, _ := ctx.Value(deltaGuardKey{}).(bool); already {
		return ctx, onDelta, func() {}
	}
	var cbMu sync.Mutex
	cbClosed := false
	wrapped := func(c DeltaChunk) {
		cbMu.Lock()
		defer cbMu.Unlock()
		if cbClosed {
			return
		}
		onDelta(c)
	}
	finish := func() {
		cbMu.Lock()
		cbClosed = true
		cbMu.Unlock()
	}
	return context.WithValue(ctx, deltaGuardKey{}, true), wrapped, finish
}

type activeTurnState struct {
	mu                     sync.Mutex
	createdAt              time.Time
	turnCtx                context.Context
	cancelTurn             context.CancelFunc
	deltaSubMu             sync.Mutex
	activeSub              *turnSubscriber
	replayedDeltas         []DeltaChunk
	replayBytes            int
	replayCapped           bool
	softDetachCount        int
	firstChunk             time.Time
	firstThoughtAt         time.Time
	lastThoughtAt          time.Time
	firstTextAt            time.Time
	lastTextAt             time.Time
	textChunks             []string
	thoughtChks            []string
	noticeHold             string // text that may still be (part of) an agy status line
	noticeSettled          bool   // model content was seen; unmarked text is no longer a notice candidate
	noticeText             string // last agy terminal notice seen in this turn (canonical text)
	noticeFailed           bool   // a terminal notice was not followed by model content (agy did not recover)
	noticeInfo             int    // dropped retry/info status lines
	apiRetryCount          int    // count of API error (attempt N) lines dropped in this turn
	lastRetryAttempt       int    // attempt number from the latest dropped API error status line
	lastRetryDetail        string // redacted detail from the latest dropped API error status line
	startAllStepIdx        int    // max steps.idx before this turn started (-1 if DB absent/empty)
	dbRetryCount           int    // count of hidden step_type=17 retry steps observed from <sid>.db
	dbLastRetryAttempt     int    // max attempt N observed from <sid>.db step_type=17 rows
	dbLastRetryDetail      string // redacted detail from latest hidden <sid>.db step_type=17 retry row
	dbLastTerminalDetail   string // redacted detail from latest visible (ShouldShowUser) step_type=17 row
	dbTerminalHardDetail   string // redacted ToS / Verification detail seen in visible (ShouldShowUser) step_type=17 row
	dbHiddenHardDetail     string // redacted ToS / Verification detail seen in hidden (!ShouldShowUser) retry row
	dbSeenErrorStepIdx     int    // highest step_type=17 idx already processed by poller/backfill
	dbLoggedRetryCount     int    // silent DB retry count already logged via RETRY_NOTICE_FILTERED
	onRetryNotice          func(attempt int, detail string)
	fastCancelledForBisect bool
	fastCancelDetail       string
	eofRetryCount          int    // count of #1882/#1877 unexpected EOF / keep-alive retry steps observed
	fastCancelledForEOF    bool   // true when fast-aborted to stop #1882/#1877 blind EOF retry loop
	fastCancelEOFDetail    string // detail from blind EOF retry loop abort
	consecutiveCRText      int    // trailing consecutive '\r' bytes seen in text deltas (#1849)
	consecutiveCRThink     int    // trailing consecutive '\r' bytes seen in thinking deltas (#1849)
	crCheckedInDispatch    bool   // true when dispatchAcpSessionUpdate already checked raw chunks
	runawayCRAborted       bool   // true once RUNAWAY_CR_LOOP_ABORT fired on this turn
	onRunawayCR            func(streamType string, count int)
	consecutiveHookDenials int             // consecutive PreToolUse hook denials in this turn
	hookLoopAborted        bool            // true once BUILTIN_TOOL_LOOP_ABORTED fired on this turn
	seenHookDeniedCallIDs  map[string]bool // deduplicates multiple tool_call_update frames per denied call
	suppressToolStreamIdle bool            // true on compaction/AUTO_CONTINUE turns that must stay on stream_idle
	onFailedCancel         func(visibleTextLen int)
	failedCancelOnce       sync.Once
	midLine                bool // the streamed text currently ends inside a line
	emittedText            bool // some model text was accepted
	lastTurnUsage          map[string]any
	toolCalls              []ToolCallItem
	batchTimer             *time.Timer
	resolved               bool
	failed                 bool
	upstreamDone           bool
	resultConsumed         bool
	deltaEnabled           bool
	deltaBuf               []DeltaChunk
	deltaBufBytes          int
	deltaWake              chan struct{}
	deltaClosed            bool
	deltaDone              chan struct{}
	emittedDeltas          atomic.Int64
	bgDone                 chan struct{}
	resolveChan            chan TurnResult
	errChan                chan error
	releaseOnce            sync.Once
	releaseSem             func()
}

func newActiveTurnState(onDelta func(DeltaChunk), releaseSem func()) *activeTurnState {
	return newActiveTurnStateWithCodec(onDelta, releaseSem, nil)
}

func (t *activeTurnState) startSubscriberLocked(cb func(DeltaChunk), onBatchFlush func(), initial []DeltaChunk, initialBytes int) *turnSubscriber {
	if cb == nil {
		return nil
	}
	q := make([]DeltaChunk, len(initial))
	copy(q, initial)
	sub := &turnSubscriber{
		cb:           cb,
		onBatchFlush: onBatchFlush,
		queue:        q,
		queueBytes:   initialBytes,
		wake:         make(chan struct{}, 1),
		stop:         make(chan struct{}),
		done:         make(chan struct{}),
	}
	if len(q) > 0 {
		sub.wake <- struct{}{}
	}
	t.activeSub = sub
	go t.runSubscriber(sub)
	return sub
}

func (t *activeTurnState) runSubscriber(sub *turnSubscriber) {
	defer close(sub.done)
	var spare []DeltaChunk
	for {
		t.deltaSubMu.Lock()
		if t.activeSub != sub {
			t.deltaSubMu.Unlock()
			return
		}
		if len(sub.queue) == 0 {
			if sub.draining {
				sub.queue = nil
				sub.queueBytes = 0
				t.activeSub = nil
				t.deltaSubMu.Unlock()
				return
			}
			t.deltaSubMu.Unlock()
			select {
			case <-sub.wake:
				continue
			case <-sub.stop:
				return
			}
		}
		batch := sub.queue
		sub.queue = spare[:0]
		sub.queueBytes = 0
		t.deltaSubMu.Unlock()

		// Deliver the entire queued batch outside deltaSubMu and s.mu so a slow/stalled
		// TCP Flush never blocks readStdoutLoop, DetachSubscriber, or singleflight AttachSubscriber.
		stopped := false
		for i := range batch {
			select {
			case <-sub.stop:
				stopped = true
			default:
			}
			if stopped {
				break
			}
			sub.cb(batch[i])
			batch[i] = DeltaChunk{}
		}
		if stopped {
			clear(batch)
			return
		}
		if sub.onBatchFlush != nil {
			sub.onBatchFlush()
		}
		if cap(batch) <= maxSubscriberSpareCap {
			spare = batch[:0]
		} else {
			spare = nil
		}
	}
}

func (t *activeTurnState) emitSubscriberDelta(c DeltaChunk) {
	if t == nil {
		return
	}
	t.deltaSubMu.Lock()
	if !t.replayCapped {
		var ok bool
		t.replayedDeltas, t.replayBytes, ok = appendOrCoalesceDelta(t.replayedDeltas, t.replayBytes, c, maxTurnDeltaCoalesceBytes)
		if !ok {
			t.replayCapped = true
			t.replayedDeltas = nil
			t.replayBytes = 0
		}
	}
	if sub := t.activeSub; sub != nil {
		var ok bool
		sub.queue, sub.queueBytes, ok = appendOrCoalesceDelta(sub.queue, sub.queueBytes, c, maxTurnDeltaCoalesceBytes)
		if ok {
			select {
			case sub.wake <- struct{}{}:
			default:
			}
		}
	}
	t.deltaSubMu.Unlock()
}

func (t *activeTurnState) computeThinkingMsLocked() int {
	if t == nil || t.firstThoughtAt.IsZero() {
		return 0
	}
	endAt := t.lastThoughtAt
	if !t.firstTextAt.IsZero() && t.firstTextAt.After(t.firstThoughtAt) {
		endAt = t.firstTextAt
	}
	if endAt.Before(t.firstThoughtAt) {
		return 0
	}
	ms := int(endAt.Sub(t.firstThoughtAt).Milliseconds())
	if ms < 0 {
		return 0
	}
	return ms
}

func (t *activeTurnState) setStartAllStepIdx(idx int) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.startAllStepIdx = idx
	if idx > t.dbSeenErrorStepIdx {
		t.dbSeenErrorStepIdx = idx
	}
	t.mu.Unlock()
}

func (t *activeTurnState) retryCountLocked() int {
	if t == nil {
		return 0
	}
	n := t.apiRetryCount
	if t.lastRetryAttempt > n {
		n = t.lastRetryAttempt
	}
	if t.dbRetryCount > n {
		n = t.dbRetryCount
	}
	if t.dbLastRetryAttempt > n {
		n = t.dbLastRetryAttempt
	}
	return n
}

func firstNonEmptyString(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func isGenericTerminalNoticeText(detail, notice string) bool {
	d := strings.TrimSpace(strings.TrimSuffix(detail, "."))
	if d == "" {
		return true
	}
	if notice != "" && strings.EqualFold(d, strings.TrimSpace(strings.TrimSuffix(notice, "."))) {
		return true
	}
	for _, n := range agyTerminalNotices {
		if strings.EqualFold(d, strings.TrimSpace(strings.TrimSuffix(n, "."))) {
			return true
		}
	}
	return false
}

// applyDBErrorStepsLocked merges newly read step_type=17 rows from <sid>.db into turn state
// idempotently. Returns the highest newly observed hidden retry attempt and its sanitized detail.
func (t *activeTurnState) applyDBErrorStepsLocked(steps []ParsedErrorStep) (newHidden bool, maxAttempt int, latestDetail string) {
	if t == nil || len(steps) == 0 {
		return false, 0, ""
	}
	for _, st := range steps {
		if st.StepIdx <= t.dbSeenErrorStepIdx {
			continue
		}
		t.dbSeenErrorStepIdx = st.StepIdx
		rawCombined := strings.TrimSpace(strings.Join([]string{st.ShortError, st.UserErrorMessage, st.ModelErrorMessage}, " "))
		if rawCombined != "" {
			if IsTosViolationError(rawCombined) || isVerificationRequiredMessage(rawCombined) ||
				(st.ErrorCode == 403 && strings.Contains(strings.ToLower(rawCombined), "appeal")) {
				det := sanitizeNoticeDetail(firstNonEmptyString(st.ModelErrorMessage, st.UserErrorMessage, st.ShortError))
				if det == "" && st.ErrorCode > 0 {
					det = fmt.Sprintf("HTTP %d", st.ErrorCode)
				}
				if det != "" {
					if st.ShouldShowUser {
						t.dbTerminalHardDetail = appendTerminalDetail(t.dbTerminalHardDetail, det)
					} else {
						t.dbHiddenHardDetail = appendTerminalDetail(t.dbHiddenHardDetail, det)
					}
				}
			}
		}
		if !st.ShouldShowUser {
			att, det, ok := parseRetryErrorText(st.ShortError)
			if !ok {
				att, det, ok = parseRetryErrorText(st.UserErrorMessage)
			}
			if !ok {
				det = sanitizeNoticeDetail(firstNonEmptyString(st.ShortError, st.UserErrorMessage, st.ModelErrorMessage))
				if det == "" && st.ErrorCode > 0 {
					det = fmt.Sprintf("HTTP %d", st.ErrorCode)
				}
			}
			t.dbRetryCount++
			if att > t.dbLastRetryAttempt {
				t.dbLastRetryAttempt = att
			}
			effAtt := att
			if effAtt <= 0 {
				effAtt = t.dbRetryCount
			}
			if effAtt > maxAttempt {
				maxAttempt = effAtt
			}
			if det != "" {
				t.dbLastRetryDetail = det
				latestDetail = det
			}
			if isBlindStreamEOFRetryDetail(det) ||
				isBlindStreamEOFRetryDetail(st.ShortError) ||
				isBlindStreamEOFRetryDetail(st.UserErrorMessage) ||
				isBlindStreamEOFRetryDetail(st.ModelErrorMessage) {
				t.eofRetryCount++
			}
			newHidden = true
		} else {
			raw := firstNonEmptyString(st.ShortError, st.UserErrorMessage, st.ModelErrorMessage)
			if isGenericTerminalNoticeText(raw, "") {
				raw = firstNonEmptyString(st.ModelErrorMessage, st.UserErrorMessage, st.ShortError)
			}
			det := sanitizeNoticeDetail(raw)
			if det == "" && st.ErrorCode > 0 {
				det = fmt.Sprintf("HTTP %d", st.ErrorCode)
			}
			if det != "" && !isGenericTerminalNoticeText(det, "") {
				t.dbLastTerminalDetail = det
			}
		}
	}
	if latestDetail == "" {
		latestDetail = t.dbLastRetryDetail
	}
	return newHidden, maxAttempt, latestDetail
}

func (t *activeTurnState) effectiveTerminalDetailLocked() string {
	if t == nil {
		return ""
	}
	dbDet := ""
	if t.dbLastTerminalDetail != "" && !isGenericTerminalNoticeText(t.dbLastTerminalDetail, t.noticeText) {
		dbDet = t.dbLastTerminalDetail
	} else if t.dbLastRetryDetail != "" && !isGenericTerminalNoticeText(t.dbLastRetryDetail, t.noticeText) {
		dbDet = t.dbLastRetryDetail
	}
	hardDet := t.dbTerminalHardDetail
	if hardDet == "" && t.noticeFailed {
		hardDet = t.dbHiddenHardDetail
	}
	if t.lastRetryDetail != "" {
		if hardDet != "" {
			return appendTerminalDetail(appendTerminalDetail(dbDet, hardDet), t.lastRetryDetail)
		}
		if dbDet != "" && (IsTosViolationError(dbDet) || isVerificationRequiredMessage(dbDet)) {
			return appendTerminalDetail(dbDet, t.lastRetryDetail)
		}
		return t.lastRetryDetail
	}
	if !t.noticeFailed && hardDet == "" {
		return ""
	}
	if hardDet != "" {
		return appendTerminalDetail(dbDet, hardDet)
	}
	return dbDet
}

// buildAcpInitializeParams constructs ACP initialize RPC parameters honoring AGY_ACP_CLIENT_INFO_MODE.
// Default ("omit" or empty) omits clientInfo so agy does not stamp host_path=agy-acp-gateway into every HTTP User-Agent.
func buildAcpInitializeParams(clientVer string) map[string]any {
	params := map[string]any{
		"protocolVersion": 1,
		"clientCapabilities": map[string]any{
			"fs":       map[string]any{"readTextFile": false, "writeTextFile": false},
			"terminal": false,
		},
	}
	mode := strings.TrimSpace(gwcfg.Current().AcpClientInfoMode)
	low := strings.ToLower(mode)
	switch {
	case low == "" || low == "omit" || low == "none" || low == "off":
		return params
	case low == "gateway":
		params["clientInfo"] = map[string]any{"name": "agy-acp-gateway", "version": clientVer}
		return params
	case strings.HasPrefix(low, "custom:"):
		customName := strings.TrimSpace(mode[len("custom:"):])
		if customName != "" {
			params["clientInfo"] = map[string]any{"name": customName, "version": clientVer}
			return params
		}
	}
	return params
}

func (t *activeTurnState) setLastTurnUsage(raw map[string]any) {
	if t == nil || len(raw) == 0 {
		return
	}
	cp := make(map[string]any, len(raw))
	for k, v := range raw {
		cp[k] = v
	}
	t.mu.Lock()
	t.lastTurnUsage = cp
	t.mu.Unlock()
}

func (t *activeTurnState) snapshotTurnUsage() map[string]any {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.lastTurnUsage) == 0 {
		return nil
	}
	cp := make(map[string]any, len(t.lastTurnUsage))
	for k, v := range t.lastTurnUsage {
		cp[k] = v
	}
	return cp
}

func (t *activeTurnState) detachSubscriberInternal(countAsSoftDetach bool) {
	if t == nil {
		return
	}
	t.deltaSubMu.Lock()
	sub := t.activeSub
	t.activeSub = nil
	if countAsSoftDetach {
		t.softDetachCount++
	}
	t.deltaSubMu.Unlock()
	if sub != nil {
		sub.signalStop()
	}
}

// DetachSubscriber pauses chunk delivery to the departing HTTP subscriber while
// keeping replayedDeltas intact for a singleflight retry. Never call with s.mu held.
func (t *activeTurnState) DetachSubscriber() {
	t.detachSubscriberInternal(true)
}

// CleanupSubscriber stops any active subscriber goroutine without counting as a soft detach.
func (t *activeTurnState) CleanupSubscriber() {
	t.detachSubscriberInternal(false)
}

// DrainAndDetachSubscriber flushes all queued restored chunks to the active subscriber
// before normal turn return so the HTTP handler can safely write terminal SSE frames.
func (t *activeTurnState) DrainAndDetachSubscriber(ctx context.Context) {
	if t == nil {
		return
	}
	t.deltaSubMu.Lock()
	sub := t.activeSub
	if sub == nil {
		t.deltaSubMu.Unlock()
		return
	}
	sub.draining = true
	select {
	case sub.wake <- struct{}{}:
	default:
	}
	t.deltaSubMu.Unlock()

	if ctx == nil {
		<-sub.done
		return
	}
	select {
	case <-sub.done:
	case <-ctx.Done():
		t.CleanupSubscriber()
	}
}

// AttachSubscriber queues any buffered restored chunks in order onto a fresh async
// subscriber without holding deltaSubMu across network Flush() calls.
func (t *activeTurnState) AttachSubscriber(cb func(DeltaChunk)) {
	t.AttachSubscriberWithFlush(cb, nil)
}

// AttachSubscriberWithFlush attaches cb with an optional onBatchFlush invoked once after
// each drained batch of queued chunks, enabling single trailing TCP flushes per batch.
func (t *activeTurnState) AttachSubscriberWithFlush(cb func(DeltaChunk), onBatchFlush func()) {
	if t == nil {
		return
	}
	t.deltaSubMu.Lock()
	prev := t.activeSub
	t.activeSub = nil
	if cb != nil {
		t.startSubscriberLocked(cb, onBatchFlush, t.replayedDeltas, t.replayBytes)
	}
	t.deltaSubMu.Unlock()
	if prev != nil {
		prev.signalStop()
	}
}

func (t *activeTurnState) SoftDetachCount() int {
	if t == nil {
		return 0
	}
	t.deltaSubMu.Lock()
	n := t.softDetachCount
	t.deltaSubMu.Unlock()
	return n
}

func (t *activeTurnState) HasDeltaChannel() bool {
	return t != nil && t.deltaEnabled
}

func (t *activeTurnState) IsResolved() bool {
	if t == nil {
		return true
	}
	t.mu.Lock()
	done := t.resolved
	t.mu.Unlock()
	return done
}

func (t *activeTurnState) CanSoftDetach() bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	ok := !t.resultConsumed && !t.failed && !t.fastCancelledForBisect
	t.mu.Unlock()
	return ok
}

func (t *activeTurnState) MarkResultConsumed() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.resultConsumed = true
	t.mu.Unlock()
}

func (t *activeTurnState) visibleTextLenLocked() int {
	if t == nil {
		return 0
	}
	n := 0
	for _, chk := range t.textChunks {
		n += len(chk)
	}
	return n
}

func (t *activeTurnState) CancelContext() {
	if t == nil {
		return
	}
	var cb func(int)
	visLen := 0
	t.mu.Lock()
	if t.failed && t.onFailedCancel != nil {
		visLen = t.visibleTextLenLocked()
		if visLen > 0 {
			cb = t.onFailedCancel
		}
	}
	t.mu.Unlock()
	if cb != nil {
		t.failedCancelOnce.Do(func() { cb(visLen) })
	}
	if t.cancelTurn != nil {
		t.cancelTurn()
	}
}

func newActiveTurnStateWithCodec(onDelta func(DeltaChunk), releaseSem func(), codec *ReversibleSessionCodec) *activeTurnState {
	turnCtx, cancelTurn := context.WithCancel(context.Background())
	t := &activeTurnState{
		createdAt:          time.Now(),
		turnCtx:            turnCtx,
		cancelTurn:         cancelTurn,
		startAllStepIdx:    -1,
		dbSeenErrorStepIdx: -1,
		bgDone:             make(chan struct{}),
		resolveChan:        make(chan TurnResult, 1),
		errChan:            make(chan error, 1),
		releaseSem:         releaseSem,
	}
	if onDelta != nil {
		t.deltaEnabled = true
		t.deltaWake = make(chan struct{}, 1)
		t.deltaDone = make(chan struct{})
		t.deltaSubMu.Lock()
		t.startSubscriberLocked(onDelta, nil, nil, 0)
		t.deltaSubMu.Unlock()
		cb := func(c DeltaChunk) {
			t.emitSubscriberDelta(c)
		}
		go func(done chan<- struct{}) {
			defer close(done)
			textRestorer := codec.NewStreamRestorer()
			thinkRestorer := codec.NewStreamRestorer()
			var spare []DeltaChunk
			for {
				t.mu.Lock()
				for len(t.deltaBuf) == 0 && !t.deltaClosed {
					wake := t.deltaWake
					t.mu.Unlock()
					<-wake
					t.mu.Lock()
				}
				if len(t.deltaBuf) == 0 && t.deltaClosed {
					t.deltaBuf = nil
					t.deltaBufBytes = 0
					t.mu.Unlock()
					break
				}
				batch := t.deltaBuf
				t.deltaBuf = spare[:0]
				t.deltaBufBytes = 0
				t.mu.Unlock()

				for i := range batch {
					chunk := batch[i]
					batch[i] = DeltaChunk{}
					switch chunk.Type {
					case "text":
						if tailThink := thinkRestorer.Flush(); tailThink != "" {
							t.emittedDeltas.Add(1)
							cb(DeltaChunk{Type: "thinking", Thinking: tailThink})
						}
						chunk.Text = textRestorer.Push(chunk.Text)
						if chunk.Text == "" {
							continue
						}
					case "thinking":
						if tailText := textRestorer.Flush(); tailText != "" {
							t.emittedDeltas.Add(1)
							cb(DeltaChunk{Type: "text", Text: tailText})
						}
						chunk.Thinking = thinkRestorer.Push(chunk.Thinking)
						if chunk.Thinking == "" {
							continue
						}
					}
					t.emittedDeltas.Add(1)
					cb(chunk)
				}
				if cap(batch) <= maxSubscriberSpareCap {
					spare = batch[:0]
				} else {
					spare = nil
				}
			}
			if tailThink := thinkRestorer.Flush(); tailThink != "" {
				t.emittedDeltas.Add(1)
				cb(DeltaChunk{Type: "thinking", Thinking: tailThink})
			}
			if tailText := textRestorer.Flush(); tailText != "" {
				t.emittedDeltas.Add(1)
				cb(DeltaChunk{Type: "text", Text: tailText})
			}
		}(t.deltaDone)
	}
	return t
}

func (t *activeTurnState) pushDelta(chunk DeltaChunk) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pushDeltaLocked(chunk)
}

func (t *activeTurnState) pushDeltaLocked(chunk DeltaChunk) {
	if t.runawayCRAborted || t.resolved {
		return
	}
	if !t.crCheckedInDispatch {
		limit := effectiveRunawayCRMaxConsecutive()
		if limit > 0 {
			var maxStreak int
			switch chunk.Type {
			case "text":
				t.consecutiveCRText, maxStreak = advanceConsecutiveCR(t.consecutiveCRText, chunk.Text)
			case "thinking":
				t.consecutiveCRThink, maxStreak = advanceConsecutiveCR(t.consecutiveCRThink, chunk.Thinking)
			}
			if maxStreak > limit {
				t.runawayCRAborted = true
				cb := t.onRunawayCR
				if cb != nil {
					go cb(chunk.Type, maxStreak)
				}
				return
			}
		}
	}
	if !t.deltaEnabled || t.deltaClosed {
		return
	}
	var ok bool
	t.deltaBuf, t.deltaBufBytes, ok = appendOrCoalesceDelta(t.deltaBuf, t.deltaBufBytes, chunk, maxTurnDeltaCoalesceBytes)
	if !ok {
		return
	}
	select {
	case t.deltaWake <- struct{}{}:
	default:
	}
}

func (t *activeTurnState) closeDelta() {
	t.mu.Lock()
	done := t.deltaDone
	if t.deltaEnabled && !t.deltaClosed {
		t.deltaClosed = true
		select {
		case t.deltaWake <- struct{}{}:
		default:
		}
	}
	t.mu.Unlock()
	if done != nil {
		<-done
	}
}
