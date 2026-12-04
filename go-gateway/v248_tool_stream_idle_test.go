package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func v248SampleToolsCatalog() []ToolDef {
	return sanitizeToolsCatalog([]any{
		map[string]any{
			"name":        "Write",
			"description": "Write a file to disk",
			"input_schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path":    map[string]any{"type": "string"},
					"content": map[string]any{"type": "string"},
				},
				"required": []string{"path", "content"},
			},
		},
		map[string]any{
			"name":        "Bash",
			"description": "Run a shell command",
			"input_schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"command": map[string]any{"type": "string"},
				},
				"required": []string{"command"},
			},
		},
	})
}

func saveAndRestorePromptTimeouts(t *testing.T) {
	t.Helper()
	origIdle := PromptIdleTimeout
	origFirst := PromptFirstChunkTimeout
	origThought := PromptThoughtIdleTimeout
	origStream := PromptStreamIdleTimeout
	origToolStream := PromptToolStreamIdleTimeout
	t.Cleanup(func() {
		PromptIdleTimeout = origIdle
		PromptFirstChunkTimeout = origFirst
		PromptThoughtIdleTimeout = origThought
		PromptStreamIdleTimeout = origStream
		PromptToolStreamIdleTimeout = origToolStream
	})
}

func TestV248_EffectivePromptToolStreamIdleTimeoutAndConfigReload(t *testing.T) {
	saveAndRestorePromptTimeouts(t)
	t.Cleanup(func() { initConfig() })

	// 1. Unset sentinel (0) dynamically inherits effective thoughtIdleTO, including sub-second values.
	PromptToolStreamIdleTimeout = 0
	PromptFirstChunkTimeout = 300 * time.Millisecond
	PromptThoughtIdleTimeout = 520 * time.Millisecond
	PromptStreamIdleTimeout = 80 * time.Millisecond
	_, ti, si := effectivePromptPhaseTimeouts(10 * time.Second)
	if got := effectivePromptToolStreamIdleTimeout(10*time.Second, ti, si); got != 520*time.Millisecond {
		t.Fatalf("expected inherited sub-second thoughtIdleTO 520ms, got %v", got)
	}

	// If streamIdleTO > thoughtIdleTO while toolStreamIdleTO is unset, inherit max(thoughtIdleTO, streamIdleTO).
	if got := effectivePromptToolStreamIdleTimeout(10*time.Second, 100*time.Millisecond, 250*time.Millisecond); got != 250*time.Millisecond {
		t.Fatalf("expected streamIdleTO floor 250ms when > thoughtIdleTO, got %v", got)
	}

	// 2. Raising AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC=600 lifts default thoughtIdleTO to 600s,
	// and unset AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC dynamically inherits 600s via initConfig().
	t.Setenv("AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC", "600")
	t.Setenv("AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC", "")
	t.Setenv("AGY_PROMPT_STREAM_IDLE_TIMEOUT_SEC", "")
	t.Setenv("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", "")
	initConfig()
	if PromptToolStreamIdleTimeout != 0 {
		t.Fatalf("expected PromptToolStreamIdleTimeout == 0 sentinel when unset, got %v", PromptToolStreamIdleTimeout)
	}
	fc, ti, si := effectivePromptPhaseTimeouts(1800 * time.Second)
	if fc != 600*time.Second || ti != 600*time.Second || si != 180*time.Second {
		t.Fatalf("unexpected lifted phase timeouts: first=%v thought=%v stream=%v", fc, ti, si)
	}
	if got := effectivePromptToolStreamIdleTimeout(1800*time.Second, ti, si); got != 600*time.Second {
		t.Fatalf("expected toolStreamIdleTO to inherit 600s lifted thoughtIdleTO, got %v", got)
	}

	// 3. Explicit AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC override via initConfig() + idleTO clamping.
	t.Setenv("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", "320")
	initConfig()
	if PromptToolStreamIdleTimeout != 320*time.Second {
		t.Fatalf("expected initConfig to set PromptToolStreamIdleTimeout=320s, got %v", PromptToolStreamIdleTimeout)
	}
	if got := effectivePromptToolStreamIdleTimeout(1800*time.Second, ti, si); got != 320*time.Second {
		t.Fatalf("expected explicit 320s override, got %v", got)
	}
	if got := effectivePromptToolStreamIdleTimeout(90*time.Second, ti, si); got != 90*time.Second {
		t.Fatalf("expected idleTO clamp to 90s, got %v", got)
	}

	// Negative / 0 resets to sentinel and clamps inherited value to idleTO.
	t.Setenv("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", "-15")
	initConfig()
	if PromptToolStreamIdleTimeout != 0 {
		t.Fatalf("expected negative env to clamp to 0 sentinel, got %v", PromptToolStreamIdleTimeout)
	}
	if got := effectivePromptToolStreamIdleTimeout(120*time.Second, 600*time.Second, 180*time.Second); got != 120*time.Second {
		t.Fatalf("expected inherited value clamped to idleTO 120s, got %v", got)
	}
}

func TestV248_ToolEnabledPostPreambleSurvivesAndGenuineHangAbortsWithRollover(t *testing.T) {
	saveAndRestorePromptTimeouts(t)
	PromptIdleTimeout = 5 * time.Second
	PromptFirstChunkTimeout = 700 * time.Millisecond
	PromptThoughtIdleTimeout = 550 * time.Millisecond
	PromptStreamIdleTimeout = 70 * time.Millisecond
	PromptToolStreamIdleTimeout = 0 // inherit thoughtIdleTO (550ms)

	tools := v248SampleToolsCatalog()

	t.Run("phaseFn_classifies_tool_stream_idle_and_pipe_turn_survives_silence_to_tool_call", func(t *testing.T) {
		// Deterministic phaseFn check via stubSplitAcpEngine.
		var phAfterThought, phAfterPreamble, phAfterToolCall promptIdlePhase
		stubEng := &stubSplitAcpEngine{}
		sStub := NewAcpProjectSession("sid:v248-phase-stub:u:1", t.TempDir(), "")
		sStub.Engine = stubEng
		sStub.SessionID = "00000000-0000-4000-8000-000000024801"
		sStub.engineGen = 1
		sStub.InitialToolsCatalog = append([]ToolDef(nil), tools...)
		sStub.ToolsCatalog = append([]ToolDef(nil), tools...)

		stubEng.splitHook = func(ctx context.Context, method string, params any, maxDuration time.Duration, lastAct *atomic.Int64, start time.Time, phaseFn func() promptIdlePhase) (json.RawMessage, error) {
			sStub.mu.Lock()
			turn := sStub.activeTurn
			sStub.mu.Unlock()

			t0 := time.Now().Add(-100 * time.Millisecond)
			turn.mu.Lock()
			turn.firstChunk = t0
			turn.firstThoughtAt = t0
			turn.lastThoughtAt = t0
			turn.mu.Unlock()
			phAfterThought = phaseFn()

			t1 := time.Now()
			turn.mu.Lock()
			turn.firstTextAt = t1
			turn.lastTextAt = t1
			turn.textChunks = append(turn.textChunks, "Writing files now.\n")
			turn.mu.Unlock()
			phAfterPreamble = phaseFn()

			turn.mu.Lock()
			turn.toolCalls = append(turn.toolCalls, ToolCallItem{ID: "tc_1", Name: "Write"})
			turn.mu.Unlock()
			phAfterToolCall = phaseFn()

			return json.RawMessage(`{"stopReason":"end_turn"}`), nil
		}
		if _, err := sStub.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "write files"}}, nil, 0); err != nil {
			t.Fatalf("stub executePromptOrPark failed: %v", err)
		}
		if phAfterThought.phaseName != "thought_idle" || phAfterThought.timeout != 550*time.Millisecond {
			t.Fatalf("expected thought_idle (550ms), got %+v", phAfterThought)
		}
		if phAfterPreamble.phaseName != "tool_stream_idle" || phAfterPreamble.timeout != 550*time.Millisecond {
			t.Fatalf("expected tool_stream_idle (550ms) after preamble, got %+v", phAfterPreamble)
		}
		if phAfterToolCall.phaseName != "stream_idle" || phAfterToolCall.timeout != 70*time.Millisecond {
			t.Fatalf("expected stream_idle (70ms) after tool_call recorded, got %+v", phAfterToolCall)
		}

		// Real pipe-backed engine: thought -> visible preamble -> silence > 2.5x stream_idle (< thought_idle) -> tool_call + end_turn.
		eng := newPipeBackedSplitEngine(t)
		sid := "00000000-0000-4000-8000-000000024802"
		s := NewAcpProjectSession("sid:v248-pipe-survive:u:1", t.TempDir(), "")
		s.Engine = eng
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
		s.ToolsCatalog = append([]ToolDef(nil), tools...)
		eng.RegisterSession(sid, s)

		go func() {
			waitForActiveTurnAndPendingRPC(t, s, eng)
			s.HandleSessionTextChunk("agent_thought_chunk", "Planning parallel Write payloads...")
			time.Sleep(10 * time.Millisecond)
			s.HandleSessionTextChunk("agent_message_chunk", "I will write the files now.\n")
			// Silence > 2.5x PromptStreamIdleTimeout (70ms -> 200ms), well within 550ms tool_stream_idle.
			time.Sleep(200 * time.Millisecond)
			s.TouchPromptActivityForUpdate("tool_call")
			s.mu.Lock()
			turn := s.activeTurn
			s.mu.Unlock()
			if turn != nil {
				turn.mu.Lock()
				turn.toolCalls = append(turn.toolCalls, ToolCallItem{ID: "tc_pipe_1", Name: "Write"})
				turn.mu.Unlock()
			}
			time.Sleep(15 * time.Millisecond)
			eng.pending.Range(func(_, v any) bool {
				ch := v.(chan rpcResult)
				select {
				case ch <- rpcResult{Result: json.RawMessage(`{"stopReason":"end_turn"}`)}:
				default:
				}
				return true
			})
		}()

		res, err := s.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "write parallel files"}}, nil, 0)
		if err != nil {
			t.Fatalf("expected tool-enabled post-preamble silence to survive under tool_stream_idle, got err=%v", err)
		}
		if res.StopReason != "end_turn" {
			t.Fatalf("expected end_turn, got %+v", res)
		}
		s.mu.Lock()
		forceRoll := s.ForceRolloverNext
		s.mu.Unlock()
		if forceRoll {
			t.Fatal("expected ForceRolloverNext == false after clean tool_stream_idle completion")
		}
	})

	t.Run("genuine_post_preamble_hang_aborts_at_tool_stream_idle_and_sets_rollover", func(t *testing.T) {
		PromptThoughtIdleTimeout = 180 * time.Millisecond
		PromptStreamIdleTimeout = 50 * time.Millisecond
		PromptToolStreamIdleTimeout = 0 // inherits 180ms

		eng := newPipeBackedSplitEngine(t)
		sid := "00000000-0000-4000-8000-000000024803"
		s := NewAcpProjectSession("sid:v248-pipe-hang:u:1", t.TempDir(), "")
		s.Engine = eng
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
		s.ToolsCatalog = append([]ToolDef(nil), tools...)
		eng.RegisterSession(sid, s)

		var preambleAt atomic.Int64
		go func() {
			waitForActiveTurnAndPendingRPC(t, s, eng)
			s.HandleSessionTextChunk("agent_thought_chunk", "Thinking...")
			time.Sleep(10 * time.Millisecond)
			preambleAt.Store(time.Now().UnixNano())
			s.HandleSessionTextChunk("agent_message_chunk", "Starting large write before hang.\n")
			// Genuine hang: never emits tool_call or RPC completion.
		}()

		_, err := s.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "hang after preamble"}}, nil, 0)
		if err == nil || !strings.Contains(err.Error(), "tool_stream_idle idle") {
			t.Fatalf("expected tool_stream_idle timeout error, got %v", err)
		}
		if ts := preambleAt.Load(); ts > 0 {
			elap := time.Since(time.Unix(0, ts))
			if elap < 150*time.Millisecond {
				t.Fatalf("aborted too early at %v (must wait for 180ms tool_stream_idle, not 50ms stream_idle)", elap)
			}
		}
		s.mu.Lock()
		forceRoll := s.ForceRolloverNext
		s.mu.Unlock()
		if !forceRoll {
			t.Fatal("expected ForceRolloverNext == true after post-text tool_stream_idle timeout cancel (agy#1916)")
		}
	})
}

func TestV248_SuppressionMatrixStaysOnStreamIdle(t *testing.T) {
	saveAndRestorePromptTimeouts(t)
	PromptIdleTimeout = 5 * time.Second
	PromptFirstChunkTimeout = 700 * time.Millisecond
	PromptThoughtIdleTimeout = 500 * time.Millisecond
	PromptStreamIdleTimeout = 60 * time.Millisecond
	PromptToolStreamIdleTimeout = 0

	tools := v248SampleToolsCatalog()

	type matrixCase struct {
		name            string
		setupSess       func(s *AcpProjectSession)
		makeCtx         func() context.Context
		contDepth       int
		mutateAfterText func(turn *activeTurnState)
	}

	cases := []matrixCase{
		{
			name: "pure_text_empty_tools_even_with_declared_mcp_tools",
			setupSess: func(s *AcpProjectSession) {
				s.ToolsCatalog = nil
				// DeclaredMcpTools MUST NOT enable tool_stream_idle when ToolsCatalog is empty.
				s.DeclaredMcpTools = map[string]bool{"Write": true, "Bash": true}
			},
			makeCtx: func() context.Context { return context.Background() },
		},
		{
			name: "tool_choice_none",
			setupSess: func(s *AcpProjectSession) {
				s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
				s.ToolsCatalog = append([]ToolDef(nil), tools...)
				s.activeTurnToolChoice = TurnToolChoice{Mode: "none"}
			},
			makeCtx: func() context.Context { return context.Background() },
		},
		{
			name: "compaction_meta_isCompactionReq",
			setupSess: func(s *AcpProjectSession) {
				s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
				s.ToolsCatalog = append([]ToolDef(nil), tools...)
			},
			makeCtx: func() context.Context {
				return withTurnDetachMeta(context.Background(), &turnDetachMeta{isCompactionReq: true})
			},
		},
		{
			name: "compaction_meta_isStandaloneCompaction",
			setupSess: func(s *AcpProjectSession) {
				s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
				s.ToolsCatalog = append([]ToolDef(nil), tools...)
			},
			makeCtx: func() context.Context {
				return withTurnDetachMeta(context.Background(), &turnDetachMeta{isStandaloneCompaction: true})
			},
		},
		{
			name: "compaction_standalone_context",
			setupSess: func(s *AcpProjectSession) {
				s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
				s.ToolsCatalog = append([]ToolDef(nil), tools...)
			},
			makeCtx: func() context.Context {
				return withStandaloneCompaction(context.Background(), true)
			},
		},
		{
			name: "auto_continue_contDepth_gt_0",
			setupSess: func(s *AcpProjectSession) {
				s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
				s.ToolsCatalog = append([]ToolDef(nil), tools...)
			},
			makeCtx:   func() context.Context { return context.Background() },
			contDepth: 1,
		},
		{
			name: "hook_denials_gt_0",
			setupSess: func(s *AcpProjectSession) {
				s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
				s.ToolsCatalog = append([]ToolDef(nil), tools...)
			},
			makeCtx: func() context.Context { return context.Background() },
			mutateAfterText: func(turn *activeTurnState) {
				// Simulate a PreToolUse hook denial arriving after visible preamble text.
				turn.mu.Lock()
				turn.consecutiveHookDenials = 1
				turn.mu.Unlock()
			},
		},
		{
			name: "post_tool_call_recorded",
			setupSess: func(s *AcpProjectSession) {
				s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
				s.ToolsCatalog = append([]ToolDef(nil), tools...)
			},
			makeCtx: func() context.Context { return context.Background() },
			mutateAfterText: func(turn *activeTurnState) {
				turn.mu.Lock()
				turn.toolCalls = append(turn.toolCalls, ToolCallItem{ID: "tc_seen", Name: "Write"})
				turn.mu.Unlock()
			},
		},
		{
			name: "in_place_empty_tools_update",
			setupSess: func(s *AcpProjectSession) {
				s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
				s.ToolsCatalog = append([]ToolDef(nil), tools...)
				s.DeclaredMcpTools = map[string]bool{"Write": true, "Bash": true}
				s.mu.Lock()
				_, _, removed, _ := s.consumeToolCatalogLocked(nil)
				s.mu.Unlock()
				if len(removed) == 0 || s.ToolsCatalog == nil || len(s.ToolsCatalog) != 0 {
					t.Fatalf("expected non-nil empty ToolsCatalog after in-place tools=[], got removed=%v cat=%#v", removed, s.ToolsCatalog)
				}
			},
			makeCtx: func() context.Context { return context.Background() },
		},
	}

	for i, tc := range cases {
		tc := tc
		idx := i
		t.Run(tc.name, func(t *testing.T) {
			eng := newPipeBackedSplitEngine(t)
			sid := "00000000-0000-4000-8000-00000002481" + string(rune('0'+idx))
			s := NewAcpProjectSession("sid:v248-matrix-"+tc.name+":u:1", t.TempDir(), "")
			s.Engine = eng
			s.SessionID = sid
			s.engineGen = eng.CurrentGen()
			tc.setupSess(s)
			eng.RegisterSession(sid, s)

			var textAt atomic.Int64
			go func() {
				waitForActiveTurnAndPendingRPC(t, s, eng)
				textAt.Store(time.Now().UnixNano())
				s.HandleSessionTextChunk("agent_message_chunk", "Visible partial text before stall.\n")
				if tc.mutateAfterText != nil {
					s.mu.Lock()
					turn := s.activeTurn
					s.mu.Unlock()
					if turn != nil {
						tc.mutateAfterText(turn)
					}
				}
			}()

			_, err := s.executePromptOrPark(tc.makeCtx(), []map[string]any{{"type": "text", "text": "check " + tc.name}}, nil, tc.contDepth)
			if err == nil || !strings.Contains(err.Error(), "stream_idle idle") {
				t.Fatalf("%s: expected stream_idle timeout error, got %v", tc.name, err)
			}
			if ts := textAt.Load(); ts > 0 {
				elap := time.Since(time.Unix(0, ts))
				if elap >= 350*time.Millisecond {
					t.Fatalf("%s: aborted too late (%v), should abort near 60ms stream_idle rather than 500ms thought_idle", tc.name, elap)
				}
			}
		})
	}

	// Verify in-place tools=[] -> re-sending InitialToolsCatalog accurately restores s.ToolsCatalog
	// and re-enables tool_stream_idle.
	t.Run("in_place_empty_tools_then_restore_initial_catalog", func(t *testing.T) {
		s := NewAcpProjectSession("sid:v248-restore-cat:u:1", t.TempDir(), "")
		s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
		s.ToolsCatalog = append([]ToolDef(nil), tools...)
		s.DeclaredMcpTools = map[string]bool{"Write": true, "Bash": true}

		s.mu.Lock()
		notice1, added1, removed1, _ := s.consumeToolCatalogLocked(nil)
		s.mu.Unlock()
		if len(added1) != 0 || len(removed1) != 2 || notice1 == "" {
			t.Fatalf("expected both host tools (Bash, Write) removed on tools=[], got added=%v removed=%v notice=%q", added1, removed1, notice1)
		}
		if s.ToolsCatalog == nil || len(s.ToolsCatalog) != 0 {
			t.Fatalf("expected non-nil empty ToolsCatalog, got %#v", s.ToolsCatalog)
		}

		s.mu.Lock()
		notice2, added2, removed2, _ := s.consumeToolCatalogLocked(tools)
		s.mu.Unlock()
		if len(added2) != 2 || len(removed2) != 0 || notice2 == "" {
			t.Fatalf("expected InitialToolsCatalog host tools accurately restored after tools=[], got added=%v removed=%v notice=%q", added2, removed2, notice2)
		}
		if len(s.ToolsCatalog) != len(tools) {
			t.Fatalf("expected ToolsCatalog length %d after restoration, got %d", len(tools), len(s.ToolsCatalog))
		}

		// Confirm phaseFn classifies restored session back to tool_stream_idle.
		var ph promptIdlePhase
		stubEng := &stubSplitAcpEngine{}
		s.Engine = stubEng
		s.SessionID = "00000000-0000-4000-8000-00000002481f"
		s.engineGen = 1
		stubEng.splitHook = func(ctx context.Context, method string, params any, maxDuration time.Duration, lastAct *atomic.Int64, start time.Time, phaseFn func() promptIdlePhase) (json.RawMessage, error) {
			s.mu.Lock()
			turn := s.activeTurn
			s.mu.Unlock()
			now := time.Now()
			turn.mu.Lock()
			turn.firstChunk = now
			turn.firstTextAt = now
			turn.lastTextAt = now
			turn.mu.Unlock()
			ph = phaseFn()
			return json.RawMessage(`{"stopReason":"end_turn"}`), nil
		}
		if _, err := s.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "restored"}}, nil, 0); err != nil {
			t.Fatalf("executePromptOrPark after catalog restoration failed: %v", err)
		}
		if ph.phaseName != "tool_stream_idle" || ph.timeout != 500*time.Millisecond {
			t.Fatalf("expected tool_stream_idle (500ms) after catalog restoration, got %+v", ph)
		}
	})
}

func TestV248_HotParkedTurn2ResumeDynamicPhaseSwitching(t *testing.T) {
	saveAndRestorePromptTimeouts(t)
	PromptIdleTimeout = 5 * time.Second
	PromptFirstChunkTimeout = 700 * time.Millisecond
	PromptThoughtIdleTimeout = 500 * time.Millisecond
	PromptStreamIdleTimeout = 60 * time.Millisecond
	PromptToolStreamIdleTimeout = 0

	tools := v248SampleToolsCatalog()

	// Helper: starts Turn 1 on a pipe-backed engine, parks a tool call so Turn 1 resolves with
	// tool_use while Turn 1's RPC goroutine (and its phaseFn) stays alive in-flight.
	startParkedTurn1 := func(t *testing.T, sid string, initTools []ToolDef, startEmpty bool) (*AcpProjectSession, *SharedAcpEngine, *ParkedMcpCall) {
		t.Helper()
		eng := newPipeBackedSplitEngine(t)
		s := NewAcpProjectSession("sid:v248-parked-"+sid+":u:1", t.TempDir(), "")
		s.Engine = eng
		s.SessionID = sid
		s.engineGen = eng.CurrentGen()
		s.InitialToolsCatalog = append([]ToolDef(nil), initTools...)
		if startEmpty {
			s.ToolsCatalog = make([]ToolDef, 0)
		} else {
			s.ToolsCatalog = append([]ToolDef(nil), initTools...)
		}
		s.DeclaredMcpTools = map[string]bool{"Write": true, "Bash": true}
		eng.RegisterSession(sid, s)

		parked := &ParkedMcpCall{
			Call:       ToolCallItem{ID: "call_parked_1", Name: "Write", Input: map[string]any{"path": "a.txt", "content": "hi"}},
			SessionID:  sid,
			ResultChan: make(chan map[string]any, 1),
			Delivered:  true,
			ParkedAt:   time.Now(),
		}

		go func() {
			waitForActiveTurnAndPendingRPC(t, s, eng)
			s.mu.Lock()
			turn1 := s.activeTurn
			s.ParkedCalls[parked.Call.ID] = parked
			s.LastDeliveredCallIDs = []string{parked.Call.ID}
			s.ParkedSince = time.Now()
			s.mu.Unlock()
			turn1.mu.Lock()
			turn1.toolCalls = append(turn1.toolCalls, parked.Call)
			turn1.resolved = true
			turn1.mu.Unlock()
			select {
			case turn1.resolveChan <- TurnResult{StopReason: "tool_use", ToolCalls: []ToolCallItem{parked.Call}, SessionID: sid}:
			default:
			}
		}()

		res1, err1 := s.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "turn 1"}}, nil, 0)
		if err1 != nil || res1.StopReason != "tool_use" {
			t.Fatalf("Turn 1 expected parked tool_use, got res=%+v err=%v", res1, err1)
		}
		return s, eng, parked
	}

	// Subtest A: Turn 1 tool-enabled -> parked -> Turn 2 tool_choice="none" aborts at 60ms stream_idle.
	t.Run("turn2_tool_choice_none_aborts_at_stream_idle", func(t *testing.T) {
		s, _, parked := startParkedTurn1(t, "00000000-0000-4000-8000-000000024821", tools, false)
		s.mu.Lock()
		s.activeTurnToolChoice = TurnToolChoice{Mode: "none"}
		s.mu.Unlock()

		var textAt atomic.Int64
		go func() {
			<-parked.ResultChan
			textAt.Store(time.Now().UnixNano())
			s.HandleSessionTextChunk("agent_message_chunk", "Turn 2 visible preamble under tool_choice=none.\n")
		}()

		matched := []ToolResultInput{{ToolCallID: parked.Call.ID, Content: "ok"}}
		msgs := []map[string]any{{"role": "user", "content": "turn 1"}}
		_, err := s.resumeParkedTurnInternal(context.Background(), matched, msgs, nil, time.Now(), nil, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "stream_idle idle") {
			t.Fatalf("Turn 2 tool_choice=none: expected stream_idle timeout, got %v", err)
		}
		if ts := textAt.Load(); ts > 0 && time.Since(time.Unix(0, ts)) >= 350*time.Millisecond {
			t.Fatalf("Turn 2 tool_choice=none aborted too late (%v)", time.Since(time.Unix(0, ts)))
		}
	})

	// Subtest B: Turn 1 tool-enabled -> parked -> Turn 2 compaction aborts at 60ms stream_idle.
	t.Run("turn2_compaction_aborts_at_stream_idle", func(t *testing.T) {
		s, _, parked := startParkedTurn1(t, "00000000-0000-4000-8000-000000024822", tools, false)

		var textAt atomic.Int64
		go func() {
			<-parked.ResultChan
			textAt.Store(time.Now().UnixNano())
			s.HandleSessionTextChunk("agent_message_chunk", "Turn 2 compaction summary preamble.\n")
		}()

		ctxComp := withTurnDetachMeta(context.Background(), &turnDetachMeta{isCompactionReq: true})
		matched := []ToolResultInput{{ToolCallID: parked.Call.ID, Content: "ok"}}
		msgs := []map[string]any{{"role": "user", "content": "turn 1"}}
		_, err := s.resumeParkedTurnInternal(ctxComp, matched, msgs, nil, time.Now(), nil, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "stream_idle idle") {
			t.Fatalf("Turn 2 compaction: expected stream_idle timeout, got %v", err)
		}
		if ts := textAt.Load(); ts > 0 && time.Since(time.Unix(0, ts)) >= 350*time.Millisecond {
			t.Fatalf("Turn 2 compaction aborted too late (%v)", time.Since(time.Unix(0, ts)))
		}
	})

	// Subtest C: Turn 1 tool-enabled -> parked -> Turn 2 tools=[] aborts at 60ms stream_idle.
	t.Run("turn2_empty_tools_aborts_at_stream_idle", func(t *testing.T) {
		s, _, parked := startParkedTurn1(t, "00000000-0000-4000-8000-000000024823", tools, false)
		s.mu.Lock()
		s.consumeToolCatalogLocked(nil)
		s.mu.Unlock()

		var textAt atomic.Int64
		go func() {
			<-parked.ResultChan
			textAt.Store(time.Now().UnixNano())
			s.HandleSessionTextChunk("agent_message_chunk", "Turn 2 visible preamble after tools=[].\n")
		}()

		matched := []ToolResultInput{{ToolCallID: parked.Call.ID, Content: "ok"}}
		msgs := []map[string]any{{"role": "user", "content": "turn 1"}}
		_, err := s.resumeParkedTurnInternal(context.Background(), matched, msgs, nil, time.Now(), nil, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "stream_idle idle") {
			t.Fatalf("Turn 2 tools=[]: expected stream_idle timeout, got %v", err)
		}
		if ts := textAt.Load(); ts > 0 && time.Since(time.Unix(0, ts)) >= 350*time.Millisecond {
			t.Fatalf("Turn 2 tools=[] aborted too late (%v)", time.Since(time.Unix(0, ts)))
		}
	})

	// Subtest D (vice versa): Turn 1 starts with tools=[] -> parked -> Turn 2 restores InitialToolsCatalog ->
	// Turn 2 survives post-preamble silence > 2.5x stream_idle (180ms < 500ms tool_stream_idle) and completes cleanly!
	t.Run("turn2_tools_restored_survives_under_tool_stream_idle", func(t *testing.T) {
		s, eng, parked := startParkedTurn1(t, "00000000-0000-4000-8000-000000024824", tools, true)
		s.mu.Lock()
		_, added, _, _ := s.consumeToolCatalogLocked(tools)
		s.mu.Unlock()
		if len(added) != 2 || len(s.ToolsCatalog) != len(tools) {
			t.Fatalf("expected tools restored on Turn 2, got added=%v len=%d", added, len(s.ToolsCatalog))
		}

		go func() {
			<-parked.ResultChan
			s.HandleSessionTextChunk("agent_thought_chunk", "Planning Turn 2 large tool call...")
			time.Sleep(10 * time.Millisecond)
			s.HandleSessionTextChunk("agent_message_chunk", "Turn 2 preamble before slow tool generation.\n")
			// Silence > 2.5x 60ms stream_idle (180ms), survives under 500ms tool_stream_idle.
			time.Sleep(180 * time.Millisecond)
			s.HandleSessionTextChunk("agent_message_chunk", "Turn 2 completed after long silent generation.")
			time.Sleep(15 * time.Millisecond)
			eng.pending.Range(func(_, v any) bool {
				ch := v.(chan rpcResult)
				select {
				case ch <- rpcResult{Result: json.RawMessage(`{"stopReason":"end_turn"}`)}:
				default:
				}
				return true
			})
		}()

		matched := []ToolResultInput{{ToolCallID: parked.Call.ID, Content: "ok"}}
		msgs := []map[string]any{{"role": "user", "content": "turn 1"}}
		res2, err := s.resumeParkedTurnInternal(context.Background(), matched, msgs, nil, time.Now(), nil, nil, nil)
		if err != nil {
			t.Fatalf("Turn 2 tools restored expected clean survival under tool_stream_idle, got err=%v", err)
		}
		if res2.StopReason != "end_turn" || !strings.Contains(res2.Text, "Turn 2 completed") {
			t.Fatalf("unexpected Turn 2 result: %+v", res2)
		}
		s.mu.Lock()
		forceRoll := s.ForceRolloverNext
		s.mu.Unlock()
		if forceRoll {
			t.Fatal("expected ForceRolloverNext == false after clean Turn 2 completion")
		}
	})
}

func TestV248_FakeAcpPreambleSlowToolE2E(t *testing.T) {
	saveAndRestorePromptTimeouts(t)
	origLogFile := GatewayLogFile
	tmpLog := filepath.Join(t.TempDir(), "v248-e2e.log")
	GatewayLogFile = tmpLog
	t.Cleanup(func() {
		GatewayLogFile = origLogFile
	})

	PromptIdleTimeout = 10 * time.Second
	PromptFirstChunkTimeout = 2 * time.Second
	PromptThoughtIdleTimeout = 800 * time.Millisecond
	PromptStreamIdleTimeout = 80 * time.Millisecond
	PromptToolStreamIdleTimeout = 0 // dynamically inherits 800ms thought_idle

	baseURL, cleanup := startTestGateway(t)
	defer cleanup()

	tools := []map[string]any{
		{
			"name":        "Write",
			"description": "Write a file",
			"input_schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path":    map[string]any{"type": "string"},
					"content": map[string]any{"type": "string"},
				},
				"required": []string{"path", "content"},
			},
		},
	}

	// Turn 1: [FAKE_PREAMBLE_SLOW_TOOL_300MS] emits thought -> visible preamble -> 300ms silence
	// (> 3.7x 80ms PromptStreamIdleTimeout, well within 800ms tool_stream_idle) -> MCP tool call -> clean tool_use park.
	t1Msgs := []map[string]any{
		{"role": "user", "content": "[FAKE_PREAMBLE_SLOW_TOOL_300MS] write large parallel files"},
	}
	t1Body, _ := json.Marshal(map[string]any{
		"model":      "gemini-4-carbon",
		"max_tokens": 256,
		"tools":      tools,
		"messages":   t1Msgs,
	})
	resp1, err := http.Post(baseURL+"/v1/messages", "application/json", bytes.NewReader(t1Body))
	if err != nil {
		t.Fatalf("Turn 1 /v1/messages failed: %v", err)
	}
	defer resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		var raw map[string]any
		_ = json.NewDecoder(resp1.Body).Decode(&raw)
		t.Fatalf("Turn 1 expected 200 OK, got %d: %v", resp1.StatusCode, raw)
	}
	var parsed1 struct {
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type  string         `json:"type"`
			Text  string         `json:"text"`
			ID    string         `json:"id"`
			Name  string         `json:"name"`
			Input map[string]any `json:"input"`
		} `json:"content"`
	}
	if err := json.NewDecoder(resp1.Body).Decode(&parsed1); err != nil {
		t.Fatalf("Turn 1 decode failed: %v", err)
	}
	if parsed1.StopReason != "tool_use" {
		t.Fatalf("Turn 1 expected stop_reason=tool_use, got %q (content=%+v)", parsed1.StopReason, parsed1.Content)
	}
	var toolUseID, toolUseName, preambleText string
	var toolUseInput map[string]any
	for _, blk := range parsed1.Content {
		if blk.Type == "text" {
			preambleText += blk.Text
		} else if blk.Type == "tool_use" {
			toolUseID = blk.ID
			toolUseName = blk.Name
			toolUseInput = blk.Input
		}
	}
	if toolUseID == "" || toolUseName != "Write" {
		t.Fatalf("Turn 1 expected Write tool_use block, got id=%q name=%q content=%+v", toolUseID, toolUseName, parsed1.Content)
	}
	if !strings.Contains(preambleText, "I will now write the requested files.") {
		t.Fatalf("Turn 1 expected visible preamble text preserved, got %q", preambleText)
	}

	// Turn 2: supply tool_result -> resumes parked MCP call and finishes cleanly with end_turn.
	t2Msgs := []map[string]any{
		{"role": "user", "content": "[FAKE_PREAMBLE_SLOW_TOOL_300MS] write large parallel files"},
		{
			"role": "assistant",
			"content": []map[string]any{
				{"type": "text", "text": preambleText},
				{"type": "tool_use", "id": toolUseID, "name": toolUseName, "input": toolUseInput},
			},
		},
		{
			"role": "user",
			"content": []map[string]any{
				{"type": "tool_result", "tool_use_id": toolUseID, "content": "WRITE_OK_248"},
			},
		},
	}
	t2Body, _ := json.Marshal(map[string]any{
		"model":      "gemini-4-carbon",
		"max_tokens": 256,
		"tools":      tools,
		"messages":   t2Msgs,
	})
	resp2, err := http.Post(baseURL+"/v1/messages", "application/json", bytes.NewReader(t2Body))
	if err != nil {
		t.Fatalf("Turn 2 /v1/messages failed: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		var raw map[string]any
		_ = json.NewDecoder(resp2.Body).Decode(&raw)
		t.Fatalf("Turn 2 expected 200 OK, got %d: %v", resp2.StatusCode, raw)
	}
	var parsed2 struct {
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.NewDecoder(resp2.Body).Decode(&parsed2); err != nil {
		t.Fatalf("Turn 2 decode failed: %v", err)
	}
	if parsed2.StopReason != "end_turn" {
		t.Fatalf("Turn 2 expected stop_reason=end_turn, got %q", parsed2.StopReason)
	}
	var finalTxt string
	for _, blk := range parsed2.Content {
		if blk.Type == "text" {
			finalTxt += blk.Text
		}
	}
	if !strings.Contains(finalTxt, "PREAMBLE_TOOL_DONE:WRITE_OK_248") {
		t.Fatalf("Turn 2 expected PREAMBLE_TOOL_DONE:WRITE_OK_248, got %q", finalTxt)
	}

	// Verify ZERO CANCEL_POST_TEXT_ROLLOVER events were logged.
	logBytes, err := os.ReadFile(tmpLog)
	if err == nil && strings.Contains(string(logBytes), "CANCEL_POST_TEXT_ROLLOVER") {
		t.Fatalf("expected ZERO CANCEL_POST_TEXT_ROLLOVER events in gateway log, found:\n%s", string(logBytes))
	}
}
