package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestV247_PostTextReenteredThinkingSurvivesPastStreamIdleAndResumesCleanly(t *testing.T) {
	origIdle := PromptIdleTimeout
	origFirst := PromptFirstChunkTimeout
	origThought := PromptThoughtIdleTimeout
	origStream := PromptStreamIdleTimeout
	t.Cleanup(func() {
		PromptIdleTimeout = origIdle
		PromptFirstChunkTimeout = origFirst
		PromptThoughtIdleTimeout = origThought
		PromptStreamIdleTimeout = origStream
	})

	PromptIdleTimeout = 5 * time.Second
	PromptFirstChunkTimeout = 700 * time.Millisecond
	PromptThoughtIdleTimeout = 600 * time.Millisecond
	PromptStreamIdleTimeout = 80 * time.Millisecond

	eng := newPipeBackedSplitEngine(t)
	sid := "00000000-0000-4000-8000-000000024701"
	s := NewAcpProjectSession("sid:v247-post-text-thought-ok:u:1", t.TempDir(), "")
	s.Engine = eng
	s.SessionID = sid
	s.engineGen = eng.CurrentGen()
	eng.RegisterSession(sid, s)

	go func() {
		waitForActiveTurnAndPendingRPC(t, s, eng)
		// 1. Model emits brief visible preamble text (sets firstTextAt & lastTextAt).
		s.HandleSessionTextChunk("agent_message_chunk", "好的，我来整理并写入目标文件。\n")
		time.Sleep(10 * time.Millisecond)
		// 2. Model re-enters deep thinking / large tool-call JSON construction after visible text (lastThoughtAt > lastTextAt).
		s.HandleSessionTextChunk("agent_thought_chunk", "deep mid-turn reasoning and large payload synthesis...")
		// 3. Long silence > 2.2x stream_idle (80ms), well within thought_idle (600ms).
		time.Sleep(180 * time.Millisecond)
		// 4. Model resumes visible text without tripping instant false-positive stream_idle.
		s.HandleSessionTextChunk("agent_message_chunk", "已整理完成。")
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

	res, err := s.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "organize and write"}}, nil, 0)
	if err != nil {
		t.Fatalf("expected post-text re-entered thinking to survive past stream_idle, got err=%v", err)
	}
	if res.StopReason != "end_turn" {
		t.Fatalf("expected end_turn, got %+v", res)
	}
	if !strings.Contains(res.Text, "好的，我来整理并写入目标文件。") || !strings.Contains(res.Text, "已整理完成。") {
		t.Fatalf("expected both preamble and resumed text preserved, got %q", res.Text)
	}
	if !strings.Contains(res.Thinking, "deep mid-turn reasoning") {
		t.Fatalf("expected post-text thinking preserved, got %q", res.Thinking)
	}
}

func TestV247_PostTextThinkingTransitionRaceGuardAndVisibleStallAbort(t *testing.T) {
	origIdle := PromptIdleTimeout
	origFirst := PromptFirstChunkTimeout
	origThought := PromptThoughtIdleTimeout
	origStream := PromptStreamIdleTimeout
	t.Cleanup(func() {
		PromptIdleTimeout = origIdle
		PromptFirstChunkTimeout = origFirst
		PromptThoughtIdleTimeout = origThought
		PromptStreamIdleTimeout = origStream
	})

	// Part 1: Deterministic phaseFn checks for text -> mid-turn thought -> resumed text race window.
	PromptIdleTimeout = 5 * time.Second
	PromptFirstChunkTimeout = 500 * time.Millisecond
	PromptThoughtIdleTimeout = 400 * time.Millisecond
	PromptStreamIdleTimeout = 60 * time.Millisecond

	var phPreamble, phMidThought, phResumedText promptIdlePhase
	stubEng := &stubSplitAcpEngine{}
	sRace := NewAcpProjectSession("sid:v247-post-text-race:u:1", t.TempDir(), "")
	sRace.Engine = stubEng
	sRace.SessionID = "00000000-0000-4000-8000-000000024702"
	sRace.engineGen = 1
	stubEng.splitHook = func(ctx context.Context, method string, params any, maxDuration time.Duration, lastAct *atomic.Int64, start time.Time, phaseFn func() promptIdlePhase) (json.RawMessage, error) {
		sRace.mu.Lock()
		turn := sRace.activeTurn
		sRace.mu.Unlock()

		tPreamble := time.Now().Add(-260 * time.Millisecond)
		turn.mu.Lock()
		turn.firstChunk = tPreamble
		turn.firstTextAt = tPreamble
		turn.lastTextAt = tPreamble
		turn.textChunks = append(turn.textChunks, "preamble")
		turn.mu.Unlock()
		lastAct.Store(0)
		phPreamble = phaseFn()

		tMidThought := time.Now().Add(-180 * time.Millisecond)
		turn.mu.Lock()
		turn.firstThoughtAt = tMidThought
		turn.lastThoughtAt = tMidThought
		turn.thoughtChks = append(turn.thoughtChks, "mid-turn thought")
		turn.mu.Unlock()
		phMidThought = phaseFn()

		// Simulate HandleSessionTextChunk updating lastTextAt BEFORE s.touchPromptActivity() runs.
		tResumed := time.Now()
		turn.mu.Lock()
		turn.lastTextAt = tResumed
		turn.textChunks = append(turn.textChunks, "resumed visible text")
		turn.mu.Unlock()
		phResumedText = phaseFn()

		return json.RawMessage(`{"stopReason":"end_turn"}`), nil
	}
	if _, err := sRace.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "race check"}}, nil, 0); err != nil {
		t.Fatalf("race check executePromptOrPark failed: %v", err)
	}
	if phPreamble.phaseName != "stream_idle" || phPreamble.timeout != 60*time.Millisecond {
		t.Fatalf("expected stream_idle after preamble text, got %+v", phPreamble)
	}
	if phMidThought.phaseName != "thought_idle" || phMidThought.timeout != 400*time.Millisecond {
		t.Fatalf("expected thought_idle after mid-turn thought, got %+v", phMidThought)
	}
	if phResumedText.phaseName != "stream_idle" || phResumedText.timeout != 60*time.Millisecond {
		t.Fatalf("expected stream_idle after resumed visible text, got %+v", phResumedText)
	}
	if age := time.Since(phResumedText.since); age > 50*time.Millisecond {
		t.Fatalf("streamSince failed to advance to lastTextAt on resumed text (age=%v, would false-positive stream_idle!)", age)
	}

	// Part 1b: Back-to-back HandleSessionTextChunk calls (text -> thought -> text) must strictly
	// advance lastThoughtAt > lastTextAt and then lastTextAt > lastThoughtAt even within the same tick.
	sMono := NewAcpProjectSession("sid:v247-mono-ts:u:1", t.TempDir(), "")
	monoTurn := newActiveTurnState(nil, func() {})
	sMono.mu.Lock()
	sMono.activeTurn = monoTurn
	sMono.mu.Unlock()
	sMono.HandleSessionTextChunk("agent_message_chunk", "preamble")
	monoTurn.mu.Lock()
	t1First, t1Last := monoTurn.firstTextAt, monoTurn.lastTextAt
	monoTurn.mu.Unlock()
	if t1First.IsZero() || !t1Last.Equal(t1First) {
		t.Fatalf("expected firstTextAt == lastTextAt non-zero after first text chunk, got first=%v last=%v", t1First, t1Last)
	}
	sMono.HandleSessionTextChunk("agent_thought_chunk", "mid-thought")
	monoTurn.mu.Lock()
	t2Thought := monoTurn.lastThoughtAt
	monoTurn.mu.Unlock()
	if !t2Thought.After(t1Last) {
		t.Fatalf("expected lastThoughtAt (%v) > lastTextAt (%v) after post-text thought chunk", t2Thought, t1Last)
	}
	sMono.HandleSessionTextChunk("agent_message_chunk", "resumed")
	monoTurn.mu.Lock()
	t3Last := monoTurn.lastTextAt
	monoTurn.mu.Unlock()
	if !t3Last.After(t2Thought) {
		t.Fatalf("expected resumed lastTextAt (%v) > lastThoughtAt (%v)", t3Last, t2Thought)
	}

	// Deterministic coarse/same-tick 4+ chunk test (thought -> text -> thought -> thought -> text):
	// Seed lastThoughtAt slightly in the future so time.Now() <= seeded tick for every call,
	// proving !now.After(otherStream) + same-stream clamping never regresses timestamps across 3+ chunks.
	sCoarse := NewAcpProjectSession("sid:v247-coarse-tick:u:1", t.TempDir(), "")
	coarseTurn := newActiveTurnState(nil, func() {})
	sCoarse.mu.Lock()
	sCoarse.activeTurn = coarseTurn
	sCoarse.mu.Unlock()
	baseTick := time.Now().Add(2 * time.Second)
	coarseTurn.mu.Lock()
	coarseTurn.firstChunk = baseTick
	coarseTurn.firstThoughtAt = baseTick
	coarseTurn.lastThoughtAt = baseTick
	coarseTurn.thoughtChks = append(coarseTurn.thoughtChks, "t0")
	coarseTurn.mu.Unlock()

	sCoarse.HandleSessionTextChunk("agent_message_chunk", "m1")
	coarseTurn.mu.Lock()
	m1 := coarseTurn.lastTextAt
	coarseTurn.mu.Unlock()
	if !m1.After(baseTick) {
		t.Fatalf("coarse tick chunk 2 (text): expected lastTextAt (%v) > baseTick (%v)", m1, baseTick)
	}

	sCoarse.HandleSessionTextChunk("agent_thought_chunk", "t2")
	coarseTurn.mu.Lock()
	t2 := coarseTurn.lastThoughtAt
	coarseTurn.mu.Unlock()
	if !t2.After(m1) {
		t.Fatalf("coarse tick chunk 3 (thought): expected lastThoughtAt (%v) > m1 (%v)", t2, m1)
	}

	sCoarse.HandleSessionTextChunk("agent_thought_chunk", "t3")
	coarseTurn.mu.Lock()
	t3 := coarseTurn.lastThoughtAt
	coarseTurn.mu.Unlock()
	if t3.Before(t2) || !t3.After(m1) {
		t.Fatalf("coarse tick chunk 4 (same-stream thought): regressed! t3=%v t2=%v m1=%v", t3, t2, m1)
	}

	sCoarse.HandleSessionTextChunk("agent_message_chunk", "m4")
	coarseTurn.mu.Lock()
	m4 := coarseTurn.lastTextAt
	coarseTurn.mu.Unlock()
	if !m4.After(t3) {
		t.Fatalf("coarse tick chunk 5 (text): expected lastTextAt (%v) > t3 (%v)", m4, t3)
	}

	// Part 2: After surviving mid-turn thought (> stream_idle) and resuming visible text, a stall
	// with no newer thought MUST abort at stream_idle (~70ms), well before thought_idle (550ms).
	PromptFirstChunkTimeout = 700 * time.Millisecond
	PromptThoughtIdleTimeout = 550 * time.Millisecond
	PromptStreamIdleTimeout = 70 * time.Millisecond

	engHang := newPipeBackedSplitEngine(t)
	sidHang := "00000000-0000-4000-8000-000000024703"
	sHang := NewAcpProjectSession("sid:v247-resumed-text-hang:u:1", t.TempDir(), "")
	sHang.Engine = engHang
	sHang.SessionID = sidHang
	sHang.engineGen = engHang.CurrentGen()
	engHang.RegisterSession(sidHang, sHang)

	var resumedSentAt atomic.Int64
	go func() {
		waitForActiveTurnAndPendingRPC(t, sHang, engHang)
		sHang.HandleSessionTextChunk("agent_message_chunk", "Preamble text.\n")
		time.Sleep(10 * time.Millisecond)
		sHang.HandleSessionTextChunk("agent_thought_chunk", "mid-turn reasoning exceeding stream_idle")
		time.Sleep(140 * time.Millisecond) // > 70ms stream_idle, survives in 550ms thought_idle
		resumedSentAt.Store(time.Now().UnixNano())
		sHang.HandleSessionTextChunk("agent_message_chunk", "Resumed visible token before stall.\n")
	}()

	_, err := sHang.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "hang after resumed text"}}, nil, 0)
	if err == nil || !strings.Contains(err.Error(), "stream_idle idle") {
		t.Fatalf("expected stream_idle timeout after resumed visible text stall, got %v", err)
	}
	if ts := resumedSentAt.Load(); ts > 0 {
		sinceText := time.Since(time.Unix(0, ts))
		if sinceText < 45*time.Millisecond || sinceText >= 400*time.Millisecond {
			t.Fatalf("expected stream_idle abort near 70ms after resumed text (well before 550ms thought_idle), got %v", sinceText)
		}
	}
	sHang.mu.Lock()
	forceRoll := sHang.ForceRolloverNext
	sHang.mu.Unlock()
	if !forceRoll {
		t.Fatal("expected ForceRolloverNext == true after post-text stream_idle timeout cancel")
	}

	// Part 3: Visible text stall without any newer thought still aborts at stream_idle and sets ForceRolloverNext=true.
	engTextOnly := newPipeBackedSplitEngine(t)
	sidTextOnly := "00000000-0000-4000-8000-000000024704"
	sTextOnly := NewAcpProjectSession("sid:v247-text-only-hang:u:1", t.TempDir(), "")
	sTextOnly.Engine = engTextOnly
	sTextOnly.SessionID = sidTextOnly
	sTextOnly.engineGen = engTextOnly.CurrentGen()
	engTextOnly.RegisterSession(sidTextOnly, sTextOnly)

	var textOnlyAt atomic.Int64
	go func() {
		waitForActiveTurnAndPendingRPC(t, sTextOnly, engTextOnly)
		textOnlyAt.Store(time.Now().UnixNano())
		sTextOnly.HandleSessionTextChunk("agent_message_chunk", "Visible text then stall without thought.")
	}()
	_, err = sTextOnly.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "text only stall"}}, nil, 0)
	if err == nil || !strings.Contains(err.Error(), "stream_idle idle") {
		t.Fatalf("expected stream_idle timeout for visible text stall without newer thought, got %v", err)
	}
	if ts := textOnlyAt.Load(); ts > 0 {
		if sinceText := time.Since(time.Unix(0, ts)); sinceText >= 400*time.Millisecond {
			t.Fatalf("expected visible text stall abort near 70ms stream_idle, got %v", sinceText)
		}
	}
	sTextOnly.mu.Lock()
	forceRollTextOnly := sTextOnly.ForceRolloverNext
	sTextOnly.mu.Unlock()
	if !forceRollTextOnly {
		t.Fatal("expected ForceRolloverNext == true after visible-text-only stream_idle timeout cancel")
	}

	// Part 4: Genuine hang inside post-text thinking still aborts at thought_idle (and marks rollover since text was emitted).
	PromptFirstChunkTimeout = 600 * time.Millisecond
	PromptThoughtIdleTimeout = 160 * time.Millisecond
	PromptStreamIdleTimeout = 50 * time.Millisecond

	engPostThinkHang := newPipeBackedSplitEngine(t)
	sidPostThinkHang := "00000000-0000-4000-8000-000000024705"
	sPostThinkHang := NewAcpProjectSession("sid:v247-post-text-thought-hang:u:1", t.TempDir(), "")
	sPostThinkHang.Engine = engPostThinkHang
	sPostThinkHang.SessionID = sidPostThinkHang
	sPostThinkHang.engineGen = engPostThinkHang.CurrentGen()
	engPostThinkHang.RegisterSession(sidPostThinkHang, sPostThinkHang)

	var midThoughtAt atomic.Int64
	go func() {
		waitForActiveTurnAndPendingRPC(t, sPostThinkHang, engPostThinkHang)
		sPostThinkHang.HandleSessionTextChunk("agent_message_chunk", "Preamble before hanging in thought.\n")
		time.Sleep(10 * time.Millisecond)
		midThoughtAt.Store(time.Now().UnixNano())
		sPostThinkHang.HandleSessionTextChunk("agent_thought_chunk", "hanging inside post-text thought")
	}()
	_, err = sPostThinkHang.executePromptOrPark(context.Background(), []map[string]any{{"type": "text", "text": "post-text thought hang"}}, nil, 0)
	if err == nil || !strings.Contains(err.Error(), "thought_idle idle") {
		t.Fatalf("expected thought_idle timeout for genuine post-text thought hang, got %v", err)
	}
	if ts := midThoughtAt.Load(); ts > 0 {
		sinceThought := time.Since(time.Unix(0, ts))
		if sinceThought < 115*time.Millisecond || sinceThought >= 450*time.Millisecond {
			t.Fatalf("expected post-text thought hang abort near 160ms thought_idle, got %v", sinceThought)
		}
	}
	sPostThinkHang.mu.Lock()
	forceRollPost := sPostThinkHang.ForceRolloverNext
	sPostThinkHang.mu.Unlock()
	if !forceRollPost {
		t.Fatal("expected ForceRolloverNext == true after post-text thought_idle cancel (visible preamble already emitted)")
	}
}

func TestV247_ParseAdvertisedModelCount(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want int
	}{
		{"nil_empty", "", 0},
		{"malformed_json", "{not-json", 0},
		{"no_config_options", `{"sessionId":"s1"}`, 0},
		{"empty_config_options", `{"sessionId":"s1","configOptions":[]}`, 0},
		{"empty_model_options_and_value", `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"","options":[]}]}`, 0},
		{"whitespace_model_options_and_value", `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"  ","options":[{"value":" "}]}]}`, 0},
		{"only_thought_level", `{"sessionId":"s1","configOptions":[{"id":"thought_level","currentValue":"medium","options":[{"value":"medium"}]}]}`, 0},
		{"model_current_value_only", `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"gemini-4-carbon"}]}`, 0},
		{"model_options_populated", `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-carbon"},{"value":"gemini-4-hydrogen"}]}]}`, 2},
		{"legacy_available_models", `{"sessionId":"s1","models":{"availableModels":[{"id":"gemini-4-carbon"}]}}`, 1},
		{"legacy_current_model_id_only", `{"sessionId":"s1","models":{"currentModelId":"gemini-4-carbon"}}`, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseAdvertisedModelCount(json.RawMessage(tc.raw)); got != tc.want {
				t.Fatalf("parseAdvertisedModelCount(%s) = %d, want %d", tc.raw, got, tc.want)
			}
		})
	}
}

type v247ModelPinMockEngine struct {
	*mockAcpEngine
	newRes      json.RawMessage
	resumeRes   json.RawMessage
	setErr      error
	stopCount   atomic.Int32
	newCalls    atomic.Int32
	setCfgCalls atomic.Int32
}

func (e *v247ModelPinMockEngine) StopEngine() {
	e.stopCount.Add(1)
	e.mockAcpEngine.StopEngine()
}

func (e *v247ModelPinMockEngine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	switch method {
	case "session/new":
		e.newCalls.Add(1)
		if len(e.newRes) > 0 {
			return e.newRes, nil
		}
	case "session/resume", "session/load":
		if len(e.resumeRes) > 0 {
			return e.resumeRes, nil
		}
		return json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000024799"}`), nil
	case "session/set_config_option":
		e.setCfgCalls.Add(1)
		if e.setErr != nil {
			return nil, e.setErr
		}
	}
	return e.mockAcpEngine.RPC(method, params, timeout)
}

func TestV247_EmptyModelCacheBootPoisonRecyclesAndReturns503WithoutBreakingNormal32602(t *testing.T) {
	origDelay := modelPinColdStartRetryDelay
	modelPinColdStartRetryDelay = time.Millisecond
	t.Cleanup(func() { modelPinColdStartRetryDelay = origDelay })

	t.Run("empty_advertised_models_active_catalog_model_recycles_and_returns_retryable_503", func(t *testing.T) {
		origLog := GatewayLogFile
		logPath := filepath.Join(t.TempDir(), "gw.log")
		GatewayLogFile = logPath
		t.Cleanup(func() { GatewayLogFile = origLog })

		eng := &v247ModelPinMockEngine{
			mockAcpEngine: newMockAcpEngine(),
			newRes:        json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000024710","configOptions":[{"id":"model","currentValue":"","options":[]}]}`),
			setErr:        &acpRPCError{Raw: `{"code":-32602,"message":"Unknown model ID: gemini-4-carbon"}`},
		}
		s := NewAcpProjectSession("conv:v247-empty-cache", t.TempDir(), "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-carbon"

		err := s.openFreshSession(nil, "medium")
		if err == nil {
			t.Fatal("expected error when poisoned engine rejects gemini-4-carbon with 0 advertised models")
		}
		var emptyErr *emptyModelCacheBootError
		if !errors.As(err, &emptyErr) {
			t.Fatalf("expected emptyModelCacheBootError, got %T: %v", err, err)
		}
		var softErr *SoftError
		if !errors.As(err, &softErr) || softErr.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected error unwrapping to *SoftError with HTTP 503, got softErr=%+v err=%v", softErr, err)
		}
		var msErr *ModelSwitchError
		if errors.As(err, &msErr) {
			t.Fatalf("emptyModelCacheBootError must NOT wrap ModelSwitchError (would map to permanent 400): %v", err)
		}
		sc, errType, retryAfter, msg := classifyUpstreamError(err)
		if sc != http.StatusServiceUnavailable || errType != "api_error" || !retryAfter {
			t.Fatalf("expected retryable 503 api_error, got status=%d type=%q retryAfter=%v msg=%q", sc, errType, retryAfter, msg)
		}
		if !shouldRetryChildPreStreamFailure(sc, errType, msg) {
			t.Fatalf("expected pool scheduler to treat 503 empty-model-cache recycle as retryable failover error")
		}
		if eng.stopCount.Load() != 1 {
			t.Fatalf("expected poisoned engine StopEngine called once, got %d", eng.stopCount.Load())
		}
		if s.SessionID != "" {
			t.Fatalf("expected failed session closed/cleared, got sid=%q", s.SessionID)
		}
		logBytes, _ := os.ReadFile(logPath)
		if !strings.Contains(string(logBytes), "ENGINE_EMPTY_MODEL_CACHE_RECYCLE") {
			t.Fatalf("expected ENGINE_EMPTY_MODEL_CACHE_RECYCLE in gateway log, got:\n%s", string(logBytes))
		}
	})

	t.Run("advertised_models_present_keeps_normal_400_and_does_not_recycle", func(t *testing.T) {
		eng := &v247ModelPinMockEngine{
			mockAcpEngine: newMockAcpEngine(),
			newRes: json.RawMessage(`{
				"sessionId":"00000000-0000-4000-8000-000000024711",
				"configOptions":[
					{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"},{"value":"gemini-4-carbon"}]}
				]
			}`),
			setErr: &acpRPCError{Raw: `{"code":-32602,"message":"Unknown model ID: gemini-4-carbon"}`},
		}
		s := NewAcpProjectSession("conv:v247-advertised-reject", t.TempDir(), "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-carbon"

		err := s.openFreshSession(nil, "medium")
		if err == nil {
			t.Fatal("expected error on -32602 when models were advertised")
		}
		var msErr *ModelSwitchError
		if !errors.As(err, &msErr) {
			t.Fatalf("expected ModelSwitchError when models WERE advertised, got %T: %v", err, err)
		}
		sc, errType, retryAfter, _ := classifyUpstreamError(err)
		if sc != http.StatusBadRequest || errType != "invalid_request_error" || retryAfter {
			t.Fatalf("expected normal permanent 400 invalid_request_error, got status=%d type=%q retryAfter=%v", sc, errType, retryAfter)
		}
		if eng.stopCount.Load() != 0 {
			t.Fatalf("must NOT recycle engine when models were advertised, stopCount=%d", eng.stopCount.Load())
		}
	})

	t.Run("retired_or_unknown_model_keeps_normal_400_and_does_not_recycle", func(t *testing.T) {
		eng := &v247ModelPinMockEngine{
			mockAcpEngine: newMockAcpEngine(),
			newRes:        json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000024712"}`),
			setErr:        &acpRPCError{Raw: `{"code":-32602,"message":"Unknown model ID: gemini-3.8-flash"}`},
		}
		s := NewAcpProjectSession("conv:v247-retired-reject", t.TempDir(), "sys")
		s.Engine = eng
		s.Store = &StateStore{}

		_, _, err := s.pinSessionConfigWithInitial("00000000-0000-4000-8000-000000024712", &ModelInfo{ID: "gemini-3.8-flash"}, "medium", eng.newRes)
		if err == nil {
			t.Fatal("expected error for retired/unknown model")
		}
		var msErr *ModelSwitchError
		if !errors.As(err, &msErr) {
			t.Fatalf("expected ModelSwitchError for non-active model, got %T: %v", err, err)
		}
		sc, _, retryAfter, _ := classifyUpstreamError(err)
		if sc != http.StatusBadRequest || retryAfter {
			t.Fatalf("expected 400 retryAfter=false for retired/unknown model, got status=%d retryAfter=%v", sc, retryAfter)
		}
		if eng.stopCount.Load() != 0 {
			t.Fatalf("must NOT recycle engine for retired/unknown model, stopCount=%d", eng.stopCount.Load())
		}
	})

	t.Run("hibernated_wake_on_poisoned_engine_preserves_hibernated_state_and_skips_fresh_rollover", func(t *testing.T) {
		hibSid := "00000000-0000-4000-8000-000000024799"
		eng := &v247ModelPinMockEngine{
			mockAcpEngine: newMockAcpEngine(),
			resumeRes:     json.RawMessage(`{"sessionId":"` + hibSid + `","configOptions":[]}`),
			setErr:        &acpRPCError{Raw: `{"code":-32602,"message":"Unknown model ID: gemini-4-carbon"}`},
		}
		s := NewAcpProjectSession("conv:v247-hib-poison", t.TempDir(), "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-carbon"
		s.HibernatedSessionID = hibSid
		s.MessageCount = 4
		s.HibernatedParkedCallIDs = map[string]bool{"call-hib-1": true}

		err := s.ensureBooted(nil, "medium")
		var emptyErr *emptyModelCacheBootError
		if !errors.As(err, &emptyErr) {
			t.Fatalf("expected emptyModelCacheBootError on hibernated wake, got %T: %v", err, err)
		}
		if eng.newCalls.Load() != 0 {
			t.Fatalf("hibernated wake hitting poisoned engine must NOT fall through to session/new, got %d new calls", eng.newCalls.Load())
		}
		if eng.stopCount.Load() != 1 {
			t.Fatalf("expected poisoned engine recycled once, got %d", eng.stopCount.Load())
		}
		s.mu.Lock()
		gotSid, gotHib, gotMsgCnt := s.SessionID, s.HibernatedSessionID, s.MessageCount
		gotParked := s.HibernatedParkedCallIDs["call-hib-1"]
		s.mu.Unlock()
		if gotSid != "" || gotHib != hibSid || gotMsgCnt != 4 || !gotParked {
			t.Fatalf("hibernated state lost on emptyModelCacheBootError: sid=%q hib=%q msgCnt=%d parked=%v", gotSid, gotHib, gotMsgCnt, gotParked)
		}
	})
}

func TestV247_SharedEnginePoisonRecycleImmediateDeferredAndSubprocessRecovery(t *testing.T) {
	origHome := PureApiHome
	origEng := GlobalEngine
	origBin := PatchedAgyBin
	origPool := activeGatewayPool.Load()
	origOverride := GetRuntimeAgentModeOverride()
	origDelay := modelPinColdStartRetryDelay
	modelPinColdStartRetryDelay = time.Millisecond
	t.Cleanup(func() {
		modelPinColdStartRetryDelay = origDelay
		if GlobalEngine != nil && GlobalEngine != origEng {
			GlobalEngine.WaitModeSwitchIdle()
			GlobalEngine.StopEngine()
		}
		activeGatewayPool.Store(origPool)
		GlobalEngine = origEng
		PatchedAgyBin = origBin
		PureApiHome = origHome
		SetRuntimeAgentModeOverride(origOverride)
	})

	// Part 1 & 2: SharedAcpEngine immediate recycle (ignoring caller's own spawning flag) vs deferred
	// recycle when another live session is still active on the engine.
	tmp := t.TempDir()
	PureApiHome = filepath.Join(tmp, "pure-home")
	PatchedAgyBin = fakeAcpBin
	SetRuntimeAgentModeOverride(AgentModeCustom)

	eng := newSharedAcpEngine()
	GlobalEngine = eng
	gs := NewGatewayServer()
	defer gs.Close()
	activeGatewayPool.Store(gs)

	if err := eng.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted(1): %v", err)
	}
	gen1 := eng.CurrentGen()
	sCaller := NewAcpProjectSession("conv:v247-caller", tmp, "sys")
	sCaller.Engine = eng
	sCaller.spawning = true // caller is still inside ensureBooted's spawn guard
	gs.mu.Lock()
	gs.sessions["conv:v247-caller"] = sCaller
	gs.mu.Unlock()

	stopped, pending := eng.MarkPoisonedForRecycle(gen1, sCaller)
	if !stopped || pending || eng.IsAlive() || eng.RecyclePending() {
		t.Fatalf("expected immediate idle recycle ignoring caller's spawning flag, got stopped=%v pending=%v alive=%v recyclePending=%v",
			stopped, pending, eng.IsAlive(), eng.RecyclePending())
	}

	// Reboot -> gen2 clean; warm-idle sibling MUST be hibernated immediately (preserving resume state)
	// so poisoned engine stops without wedging for IdleWorkerTtl (180s).
	if err := eng.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted(2): %v", err)
	}
	gen2 := eng.CurrentGen()
	if gen2 <= gen1 || eng.RecyclePending() {
		t.Fatalf("expected clean gen2 > gen1, got gen1=%d gen2=%d recyclePending=%v", gen1, gen2, eng.RecyclePending())
	}
	sWarmIdle := NewAcpProjectSession("conv:v247-warm-idle", tmp, "sys")
	sWarmIdle.Engine = eng
	sWarmIdle.Store = &StateStore{}
	sWarmIdle.SessionID = "00000000-0000-4000-8000-000000024719"
	sWarmIdle.engineGen = gen2
	sWarmIdle.MessageCount = 4
	eng.RegisterSession(sWarmIdle.SessionID, sWarmIdle)
	gs.mu.Lock()
	gs.sessions["conv:v247-warm-idle"] = sWarmIdle
	gs.mu.Unlock()

	// Stale gen1 must be ignored.
	if stStale, pendStale := eng.MarkPoisonedForRecycle(gen1, sCaller); stStale || pendStale || eng.RecyclePending() {
		t.Fatalf("stale generation must not poison gen2: stopped=%v pending=%v recyclePending=%v", stStale, pendStale, eng.RecyclePending())
	}

	stoppedWarm, pendingWarm := eng.MarkPoisonedForRecycle(gen2, sCaller)
	if !stoppedWarm || pendingWarm || eng.IsAlive() || eng.RecyclePending() {
		t.Fatalf("expected warm-idle sibling to be hibernated and poisoned engine stopped immediately, got stopped=%v pending=%v alive=%v recyclePending=%v",
			stoppedWarm, pendingWarm, eng.IsAlive(), eng.RecyclePending())
	}
	sWarmIdle.mu.Lock()
	warmSid, warmHib := sWarmIdle.SessionID, sWarmIdle.HibernatedSessionID
	sWarmIdle.mu.Unlock()
	if warmSid != "" || warmHib != "00000000-0000-4000-8000-000000024719" {
		t.Fatalf("expected warm-idle sibling hibernated preserving resume sid, got sid=%q hib=%q", warmSid, warmHib)
	}

	// Reboot -> gen3 clean; actively streaming sibling MUST defer recycle until turn finishes, and
	// triggerPendingAgentModeDrain must then hibernate the finished warm-idle sibling and stop gen3!
	if err := eng.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted(3): %v", err)
	}
	gen3 := eng.CurrentGen()
	sOther := NewAcpProjectSession("conv:v247-other", tmp, "sys")
	sOther.Engine = eng
	sOther.Store = &StateStore{}
	sOther.SessionID = "00000000-0000-4000-8000-000000024720"
	sOther.engineGen = gen3
	sOther.MessageCount = 4
	sOther.IsBusy = true
	eng.RegisterSession(sOther.SessionID, sOther)
	gs.mu.Lock()
	gs.sessions["conv:v247-other"] = sOther
	gs.mu.Unlock()

	stopped2, pending2 := eng.MarkPoisonedForRecycle(gen3, sCaller)
	if stopped2 || !pending2 || !eng.IsAlive() || !eng.RecyclePending() {
		t.Fatalf("expected deferred recycle while sibling session is actively streaming, got stopped=%v pending=%v alive=%v recyclePending=%v",
			stopped2, pending2, eng.IsAlive(), eng.RecyclePending())
	}

	// Sibling finishes its turn normally (remains warm-idle with SessionID still set!) and triggers post-turn drain.
	sCaller.mu.Lock()
	sCaller.spawning = false
	sCaller.mu.Unlock()
	sOther.mu.Lock()
	sOther.IsBusy = false
	sOther.mu.Unlock()
	triggerPendingAgentModeDrain(sOther)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !eng.IsAlive() && !eng.RecyclePending() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if eng.IsAlive() || eng.RecyclePending() {
		t.Fatalf("expected triggerPendingAgentModeDrain to hibernate finished warm-idle sibling and stop poisoned engine: alive=%v recyclePending=%v",
			eng.IsAlive(), eng.RecyclePending())
	}
	sOther.mu.Lock()
	otherSidAfter, otherHibAfter := sOther.SessionID, sOther.HibernatedSessionID
	sOther.mu.Unlock()
	if otherSidAfter != "" || otherHibAfter != "00000000-0000-4000-8000-000000024720" {
		t.Fatalf("expected finished sibling hibernated with HibernatedSessionID preserved, got sid=%q hib=%q", otherSidAfter, otherHibAfter)
	}
	eng.WaitModeSwitchIdle()

	// Part 3: End-to-end subprocess recovery — 1st engine boot simulates loadCodeAssist 503
	// (0 advertised models + -32602 Unknown model ID: gemini-4-carbon), gateway recycles it and
	// returns retryable 503, then 2nd request automatically boots a healthy engine generation and succeeds!
	bootCountFile := filepath.Join(tmp, "boot_count")
	stubBin := filepath.Join(tmp, "poison_once_acp.sh")
	script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.5.21"
  exit 0
fi
COUNT=0
if [ -f %q ]; then
  COUNT=$(cat %q)
fi
COUNT=$((COUNT + 1))
echo "$COUNT" > %q
while IFS= read -r line; do
  id=$(printf '%%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"resume":{},"close":{},"load":{}},"mcpCapabilities":{"http":true}}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      if [ "$COUNT" -eq 1 ]; then
        printf '{"jsonrpc":"2.0","id":%%s,"result":{"sessionId":"00000000-0000-4000-8000-000000024751","configOptions":[{"id":"model","currentValue":"","options":[]}]}}\n' "$id"
      else
        printf '{"jsonrpc":"2.0","id":%%s,"result":{"sessionId":"00000000-0000-4000-8000-000000024752","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-carbon"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"medium"}]}]}}\n' "$id"
      fi
      ;;
    *'"method":"session/set_config_option"'*)
      if [ "$COUNT" -eq 1 ]; then
        printf '{"jsonrpc":"2.0","id":%%s,"error":{"code":-32602,"message":"Unknown model ID: gemini-4-carbon"}}\n' "$id"
      else
        printf '{"jsonrpc":"2.0","id":%%s,"result":{"configOptions":[{"id":"model","currentValue":"gemini-4-carbon"},{"id":"thought_level","currentValue":"medium"}]}}\n' "$id"
      fi
      ;;
    *'"method":"session/close"'*)
      printf '{"jsonrpc":"2.0","id":%%s,"result":{}}\n' "$id"
      ;;
  esac
done
`, bootCountFile, bootCountFile, bootCountFile)
	if err := os.WriteFile(stubBin, []byte(script), 0755); err != nil {
		t.Fatalf("write stubBin: %v", err)
	}

	PatchedAgyBin = stubBin
	eng3 := newSharedAcpEngine()
	GlobalEngine = eng3
	gs3 := NewGatewayServer()
	defer gs3.Close()
	activeGatewayPool.Store(gs3)

	sRec := NewAcpProjectSession("conv:v247-e2e-recover", tmp, "sys")
	sRec.Engine = eng3
	sRec.Store = &StateStore{}
	sRec.ModelID = "gemini-4-carbon"
	sRec.onBeforeSpawn = gs3.reserveWorkerSlot
	gs3.mu.Lock()
	gs3.sessions["conv:v247-e2e-recover"] = sRec
	gs3.mu.Unlock()

	// Attempt 1: hits poisoned boot #1 -> returns retryable 503 AND recycles engine!
	err1 := sRec.ensureBooted(nil, "medium")
	var emptyErr *emptyModelCacheBootError
	if !errors.As(err1, &emptyErr) {
		t.Fatalf("attempt 1: expected emptyModelCacheBootError, got %T: %v", err1, err1)
	}
	sc1, _, retry1, _ := classifyUpstreamError(err1)
	if sc1 != http.StatusServiceUnavailable || !retry1 {
		t.Fatalf("attempt 1: expected retryable 503, got status=%d retry=%v", sc1, retry1)
	}
	if eng3.IsAlive() {
		t.Fatal("attempt 1: expected poisoned engine stopped immediately after recycle")
	}
	genAfterPoison := eng3.CurrentGen()

	// Attempt 2: transparently boots clean engine #2 and opens session on gemini-4-carbon!
	if err2 := sRec.ensureBooted(nil, "medium"); err2 != nil {
		t.Fatalf("attempt 2: expected clean recovery after recycle, got %v", err2)
	}
	if eng3.CurrentGen() <= genAfterPoison {
		t.Fatalf("expected fresh engine generation after recycle, got before=%d after=%d", genAfterPoison, eng3.CurrentGen())
	}
	if sRec.SessionID != "00000000-0000-4000-8000-000000024752" || sRec.ModelID != "gemini-4-carbon" {
		t.Fatalf("unexpected recovered session state: sid=%q model=%q", sRec.SessionID, sRec.ModelID)
	}
	eng3.StopEngine()
}

func TestV247_PoisonRecycleReapIdleWorkersAndRunTurnEntry(t *testing.T) {
	origHome := PureApiHome
	origEng := GlobalEngine
	origBin := PatchedAgyBin
	origPool := activeGatewayPool.Load()
	origOverride := GetRuntimeAgentModeOverride()
	t.Cleanup(func() {
		if GlobalEngine != nil && GlobalEngine != origEng {
			GlobalEngine.WaitModeSwitchIdle()
			GlobalEngine.StopEngine()
		}
		activeGatewayPool.Store(origPool)
		GlobalEngine = origEng
		PatchedAgyBin = origBin
		PureApiHome = origHome
		SetRuntimeAgentModeOverride(origOverride)
	})

	tmp := t.TempDir()
	PureApiHome = filepath.Join(tmp, "pure-home")
	PatchedAgyBin = fakeAcpBin
	SetRuntimeAgentModeOverride(AgentModeCustom)

	// Part 1: reapIdleWorkers must immediately hibernate warm-idle workers and bypass EngineIdleGrace
	// when RecyclePending() is true.
	eng := newSharedAcpEngine()
	GlobalEngine = eng
	gs := NewGatewayServer()
	defer gs.Close()
	activeGatewayPool.Store(gs)

	if err := eng.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted: %v", err)
	}
	gen1 := eng.CurrentGen()
	sWarm := NewAcpProjectSession("conv:v247-reap-warm", tmp, "sys")
	sWarm.Engine = eng
	sWarm.Store = &StateStore{}
	sWarm.SessionID = "00000000-0000-4000-8000-000000024761"
	sWarm.engineGen = gen1
	sWarm.MessageCount = 3
	sWarm.LastUsedAt = time.Now() // freshly used, far below 180s IdleWorkerTtl
	eng.RegisterSession(sWarm.SessionID, sWarm)
	gs.mu.Lock()
	gs.sessions["conv:v247-reap-warm"] = sWarm
	gs.mu.Unlock()

	eng.poisonedGen.Store(gen1)
	gs.reapIdleWorkers()

	if eng.IsAlive() || eng.RecyclePending() {
		t.Fatalf("reapIdleWorkers must immediately hibernate warm-idle sessions and stop poisoned engine without waiting EngineIdleGrace: alive=%v recyclePending=%v",
			eng.IsAlive(), eng.RecyclePending())
	}
	sWarm.mu.Lock()
	gotSid, gotHib := sWarm.SessionID, sWarm.HibernatedSessionID
	sWarm.mu.Unlock()
	if gotSid != "" || gotHib != "00000000-0000-4000-8000-000000024761" {
		t.Fatalf("expected reapIdleWorkers to preserve HibernatedSessionID, got sid=%q hib=%q", gotSid, gotHib)
	}
	eng.WaitModeSwitchIdle()

	// Part 2: RunTurn entry when RecyclePending() is true and s itself is a warm non-parked session
	// (plus a warm-idle sibling) must hibernate both preserving resume state (without forcing rollover),
	// recycle the poisoned engine, and resume cleanly on a new generation.
	resumeLog := filepath.Join(tmp, "resume_calls.log")
	stubBin := filepath.Join(tmp, "resume_check_acp.sh")
	stubScript := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.5.21"
  exit 0
fi
while IFS= read -r line; do
  id=$(printf '%%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{"resume":{}}}}}\n' "$id"
      ;;
    *'"method":"session/resume"'*)
      echo "RESUME" >> %q
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"sessionId":"00000000-0000-4000-8000-000000024771","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-carbon"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"medium"}]}]}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      echo "NEW" >> %q
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"sessionId":"00000000-0000-4000-8000-000000024799","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-carbon"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"medium"}]}]}}\n' "$id"
      ;;
    *'"method":"session/prompt"'*)
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"00000000-0000-4000-8000-000000024771","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"RESUMED_ON_CLEAN_ENGINE"}}}}\n'
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"stopReason":"end_turn"}}\n' "$id"
      ;;
    *'"method":"session/close"'*)
      printf '{"jsonrpc":"2.0","id":%%s,"result":{}}\n' "$id"
      ;;
  esac
done
`, resumeLog, resumeLog)
	if err := os.WriteFile(stubBin, []byte(stubScript), 0755); err != nil {
		t.Fatalf("write stubBin: %v", err)
	}
	PatchedAgyBin = stubBin
	eng2 := newSharedAcpEngine()
	GlobalEngine = eng2
	gs2 := NewGatewayServer()
	defer gs2.Close()
	activeGatewayPool.Store(gs2)

	if err := eng2.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted(eng2): %v", err)
	}
	poisonedGen := eng2.CurrentGen()

	histMsgs := []map[string]any{
		{"role": "user", "content": "turn 1"},
		{"role": "assistant", "content": "reply 1"},
		{"role": "user", "content": "turn 2"},
	}
	sSelf := NewAcpProjectSession("conv:v247-runturn-self", tmp, "sys")
	sSelf.Engine = eng2
	sSelf.Store = &StateStore{}
	sSelf.ModelID = "gemini-4-carbon"
	sSelf.ThoughtLevel = "medium"
	sSelf.SessionID = "00000000-0000-4000-8000-000000024771"
	sSelf.engineGen = poisonedGen
	sSelf.MessageCount = 2
	sSelf.lastTurnAssistant = true
	sSelf.HistoryFingerprint = computeFirstUserFingerprint(histMsgs[:2])
	eng2.RegisterSession(sSelf.SessionID, sSelf)

	sSib := NewAcpProjectSession("conv:v247-runturn-sib", tmp, "sys")
	sSib.Engine = eng2
	sSib.Store = &StateStore{}
	sSib.SessionID = "00000000-0000-4000-8000-000000024772"
	sSib.engineGen = poisonedGen
	sSib.MessageCount = 3
	eng2.RegisterSession(sSib.SessionID, sSib)

	gs2.mu.Lock()
	gs2.sessions["conv:v247-runturn-self"] = sSelf
	gs2.sessions["conv:v247-runturn-sib"] = sSib
	gs2.mu.Unlock()

	eng2.poisonedGen.Store(poisonedGen)

	sel := &ModelSelection{Model: ModelOrDefault("gemini-4-carbon"), Tier: "medium"}
	res, err := sSelf.RunTurn(context.Background(), histMsgs, nil, "medium", nil, sel)
	if err != nil {
		t.Fatalf("RunTurn on warm session during RecyclePending failed: %v", err)
	}
	if !strings.Contains(res.Text, "RESUMED_ON_CLEAN_ENGINE") {
		t.Fatalf("unexpected RunTurn reply: %q", res.Text)
	}
	if eng2.CurrentGen() <= poisonedGen {
		t.Fatalf("expected poisoned engine recycled to fresh generation > %d, got %d", poisonedGen, eng2.CurrentGen())
	}
	if eng2.RecyclePending() {
		t.Fatal("expected RecyclePending cleared after recycle")
	}
	logBytes, _ := os.ReadFile(resumeLog)
	if !strings.Contains(string(logBytes), "RESUME") || strings.Contains(string(logBytes), "NEW") {
		t.Fatalf("expected lossless session/resume without rollover, got RPC log: %q", string(logBytes))
	}
	sSib.mu.Lock()
	sibSid, sibHib := sSib.SessionID, sSib.HibernatedSessionID
	sSib.mu.Unlock()
	if sibSid != "" || sibHib != "00000000-0000-4000-8000-000000024772" {
		t.Fatalf("expected sibling hibernated preserving HibernatedSessionID, got sid=%q hib=%q", sibSid, sibHib)
	}
	eng2.StopEngine()
}

func TestV247_AuxiliaryEnginesEmptyModelCacheColdStartRecycleAnd503(t *testing.T) {
	origHome := PureApiHome
	origBin := PatchedAgyBin
	origMedia := GlobalMediaRelay
	origImageGen := GlobalImageGen
	origOverride := GetRuntimeAgentModeOverride()
	origDelay := modelPinColdStartRetryDelay
	modelPinColdStartRetryDelay = time.Millisecond
	t.Cleanup(func() {
		modelPinColdStartRetryDelay = origDelay
		if GlobalMediaRelay != nil && GlobalMediaRelay != origMedia {
			GlobalMediaRelay.Stop()
		}
		if GlobalImageGen != nil && GlobalImageGen != origImageGen {
			GlobalImageGen.Stop()
		}
		GlobalMediaRelay = origMedia
		GlobalImageGen = origImageGen
		PatchedAgyBin = origBin
		PureApiHome = origHome
		SetRuntimeAgentModeOverride(origOverride)
	})

	tmp := t.TempDir()
	PureApiHome = filepath.Join(tmp, "pure-home")
	SetRuntimeAgentModeOverride(AgentModeCustom)

	// Subtest 1: ws-media auxiliary engine boots with 0 advertised models + -32602 -> returns retryable 503
	// (&emptyModelCacheBootError, NOT *ModelSwitchError), recycles on drain, and boots clean generation #2.
	t.Run("ws_media_empty_model_cache_503_and_safe_drain_recycle", func(t *testing.T) {
		t.Setenv("AGY_MEDIA_RELAY", "1")
		initConfig()
		t.Cleanup(initConfig)
		mediaCountFile := filepath.Join(tmp, "media_boot_count")
		stubBin := filepath.Join(tmp, "media_poison_once.sh")
		script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.5.21"
  exit 0
fi
COUNT=0
if [ -f %q ]; then
  COUNT=$(cat %q)
fi
COUNT=$((COUNT + 1))
echo "$COUNT" > %q
while IFS= read -r line; do
  id=$(printf '%%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"protocolVersion":1}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      if [ "$COUNT" -eq 1 ]; then
        printf '{"jsonrpc":"2.0","id":%%s,"result":{"sessionId":"00000000-0000-4000-8000-000000024781","configOptions":[]}}\n' "$id"
      else
        printf '{"jsonrpc":"2.0","id":%%s,"result":{"sessionId":"00000000-0000-4000-8000-000000024782","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-carbon"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"medium"}]}]}}\n' "$id"
      fi
      ;;
    *'"method":"session/set_config_option"'*)
      if [ "$COUNT" -eq 1 ]; then
        printf '{"jsonrpc":"2.0","id":%%s,"error":{"code":-32602,"message":"Unknown model ID: gemini-4-carbon"}}\n' "$id"
      else
        printf '{"jsonrpc":"2.0","id":%%s,"result":{"configOptions":[{"id":"model","currentValue":"gemini-4-carbon"},{"id":"thought_level","currentValue":"medium"}]}}\n' "$id"
      fi
      ;;
    *'"method":"session/prompt"'*)
      printf '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"00000000-0000-4000-8000-000000024782","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"WS_MEDIA_RECOVERED"}}}}\n'
      printf '{"jsonrpc":"2.0","id":%%s,"result":{"stopReason":"end_turn"}}\n' "$id"
      ;;
    *'"method":"session/close"'*)
      printf '{"jsonrpc":"2.0","id":%%s,"result":{}}\n' "$id"
      ;;
  esac
done
`, mediaCountFile, mediaCountFile, mediaCountFile)
		if err := os.WriteFile(stubBin, []byte(script), 0755); err != nil {
			t.Fatalf("write media stub: %v", err)
		}
		PatchedAgyBin = stubBin
		GlobalMediaRelay = newMediaRelayManager()
		gs := NewGatewayServer()
		defer gs.Close()

		sel := ModelSelection{Model: ModelOrDefault("gemini-4-carbon"), Tier: "medium"}
		msgs := []map[string]any{{"role": "user", "content": "describe image"}}
		att := stagedMediaAttachment{
			mimeType: "image/png",
			filename: "test.png",
			rawBytes: []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'},
		}

		// Verify concurrent inFlight safety: hold a concurrent lease while attempt 1 hits poison;
		// engine MUST stay alive while other lease is inFlight, then recycle immediately once drained.
		engHold, relHold, errHold := GlobalMediaRelay.acquire()
		if errHold != nil {
			t.Fatalf("acquire concurrent hold lease: %v", errHold)
		}
		poisonedGen := engHold.CurrentGen()

		_, err1 := gs.RunMediaRelayTurn(context.Background(), nil, nil, msgs, "sys", sel, []stagedMediaAttachment{att}, nil)
		if err1 == nil {
			t.Fatal("attempt 1: expected error on empty-model-cache -32602")
		}
		var emptyErr *emptyModelCacheBootError
		if !errors.As(err1, &emptyErr) {
			t.Fatalf("attempt 1: expected emptyModelCacheBootError, got %T: %v", err1, err1)
		}
		var msErr *ModelSwitchError
		if errors.As(err1, &msErr) {
			t.Fatalf("attempt 1: must NOT return ModelSwitchError (would map to permanent 400): %v", err1)
		}
		sc, errType, retryAfter, _ := classifyUpstreamError(err1)
		if sc != http.StatusServiceUnavailable || errType != "api_error" || !retryAfter {
			t.Fatalf("attempt 1: expected retryable 503 api_error, got status=%d type=%q retryAfter=%v", sc, errType, retryAfter)
		}
		if !engHold.IsAlive() {
			t.Fatal("ws-media engine must NOT be killed mid-flight while another concurrent lease is active")
		}

		// Draining the last concurrent lease must stop the poisoned engine under m.transitioning.
		relHold()
		if GlobalMediaRelay.eng.IsAlive() {
			t.Fatal("expected drained poisoned ws-media engine to stop immediately on final release")
		}

		// Attempt 2: boots clean generation #2 and succeeds!
		att2 := stagedMediaAttachment{
			mimeType: "image/png",
			filename: "test2.png",
			rawBytes: []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'},
		}
		res2, err2 := gs.RunMediaRelayTurn(context.Background(), nil, nil, msgs, "sys", sel, []stagedMediaAttachment{att2}, nil)
		if err2 != nil {
			t.Fatalf("attempt 2: expected ws-media clean recovery after poison recycle, got %v", err2)
		}
		if !strings.Contains(res2.Text, "WS_MEDIA_RECOVERED") {
			t.Fatalf("attempt 2: unexpected reply %q", res2.Text)
		}
		if GlobalMediaRelay.eng.CurrentGen() <= poisonedGen {
			t.Fatalf("expected fresh ws-media generation > %d, got %d", poisonedGen, GlobalMediaRelay.eng.CurrentGen())
		}
		GlobalMediaRelay.Stop()
	})

	// Subtest 2: ws-imagegen auxiliary engine boots with 0 advertised models + -32602 -> returns HTTP 503
	// and immediately recycles on drain without waiting for imageGenMaxConsecErrors consecutive failures.
	t.Run("ws_imagegen_empty_model_cache_503_and_immediate_recycle", func(t *testing.T) {
		stubBin := filepath.Join(tmp, "imagegen_poison.sh")
		script := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.5.21"
  exit 0
fi
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"00000000-0000-4000-8000-000000024783","configOptions":[]}}\n' "$id"
      ;;
    *'"method":"session/set_config_option"'*)
      printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32602,"message":"Unknown model ID: gemini-4-hydrogen"}}\n' "$id"
      ;;
    *'"method":"session/close"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
      ;;
  esac
done
`
		if err := os.WriteFile(stubBin, []byte(script), 0755); err != nil {
			t.Fatalf("write imagegen stub: %v", err)
		}
		PatchedAgyBin = stubBin
		GlobalImageGen = newImageGenManager()

		_, imgErr := GlobalImageGen.generateOne(context.Background(), "a red apple", "apple", "1:1", nil, "jpeg")
		if imgErr == nil {
			t.Fatal("expected imageGenError on empty-model-cache -32602")
		}
		if imgErr.StatusCode != http.StatusServiceUnavailable || imgErr.ErrCode != "engine_empty_model_cache_recycle" {
			t.Fatalf("expected HTTP 503 engine_empty_model_cache_recycle, got %+v", imgErr)
		}
		if GlobalImageGen.IsWarm() {
			t.Fatal("expected poisoned ws-imagegen engine recycled immediately after drain")
		}
	})
}
