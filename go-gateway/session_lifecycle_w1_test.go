package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type w1ModelPinMockEngine struct {
	*mockAcpEngine
	processPerSession bool
	newResponses      []json.RawMessage
	resumeResponses   []json.RawMessage
	setErrs           []error
	newCalls          atomic.Int32
	resumeCalls       atomic.Int32
	setCfgCalls       atomic.Int32
	closeCalls        atomic.Int32
	stopCount         atomic.Int32
}

func (e *w1ModelPinMockEngine) IsProcessPerSession() bool {
	return e.processPerSession
}

func (e *w1ModelPinMockEngine) StopEngine() {
	e.stopCount.Add(1)
	e.mockAcpEngine.StopEngine()
}

func (e *w1ModelPinMockEngine) CloseSession(sid string) error {
	e.closeCalls.Add(1)
	return e.mockAcpEngine.CloseSession(sid)
}

func (e *w1ModelPinMockEngine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	switch method {
	case "session/new":
		idx := int(e.newCalls.Add(1)) - 1
		if len(e.newResponses) > 0 {
			if idx >= len(e.newResponses) {
				idx = len(e.newResponses) - 1
			}
			return e.newResponses[idx], nil
		}
	case "session/resume", "session/load":
		idx := int(e.resumeCalls.Add(1)) - 1
		if len(e.resumeResponses) > 0 {
			if idx >= len(e.resumeResponses) {
				idx = len(e.resumeResponses) - 1
			}
			return e.resumeResponses[idx], nil
		}
	case "session/set_config_option":
		idx := int(e.setCfgCalls.Add(1)) - 1
		if idx < len(e.setErrs) && e.setErrs[idx] != nil {
			return nil, e.setErrs[idx]
		}
		pm, _ := params.(map[string]any)
		cid, _ := pm["configId"].(string)
		val, _ := pm["value"].(string)
		return json.RawMessage(`{"configOptions":[{"id":"` + cid + `","currentValue":"` + val + `"}]}`), nil
	}
	return e.mockAcpEngine.RPC(method, params, timeout)
}

func TestW107_ParseAdvertisedModelCountAndAdvertisedModelsContain(t *testing.T) {
	dec7Payload := `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[]}]}`
	if got := parseAdvertisedModelCount(json.RawMessage(dec7Payload)); got != 0 {
		t.Fatalf("Dec 7 bug regression: parseAdvertisedModelCount(%s) = %d, want 0", dec7Payload, got)
	}
	if advertisedModelsContain(json.RawMessage(dec7Payload), "gemini-4-carbon") {
		t.Fatal("advertisedModelsContain must return false for gemini-4-carbon when options is empty")
	}
	if advertisedModelsContain(json.RawMessage(dec7Payload), "gemini-4-hydrogen") {
		t.Fatal("advertisedModelsContain must ignore currentValue when options is empty")
	}

	cases := []struct {
		name        string
		raw         string
		wantCount   int
		wantCarbon  bool
		wantHydro   bool
		wantRetired bool
	}{
		{
			name:      "empty_raw",
			raw:       "",
			wantCount: 0,
		},
		{
			name:      "options_omitted_with_currentValue_only",
			raw:       `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"gemini-4-carbon"}]}`,
			wantCount: 0,
		},
		{
			name:      "options_blank_entries_with_currentValue",
			raw:       `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"  "},{"value":""}]}]}`,
			wantCount: 0,
		},
		{
			name:       "partial_catalog_missing_carbon",
			raw:        `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"}]}]}`,
			wantCount:  1,
			wantCarbon: false,
			wantHydro:  true,
		},
		{
			name:       "full_catalog_populated",
			raw:        `{"sessionId":"s1","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"},{"value":"gemini-4-carbon"}]}]}`,
			wantCount:  2,
			wantCarbon: true,
			wantHydro:  true,
		},
		{
			name:       "legacy_available_models_objects_and_strings",
			raw:        `{"sessionId":"s1","models":{"currentModelId":"gemini-4-hydrogen","availableModels":[{"id":"gemini-4-carbon"},"gemini-4-hydrogen"]}}`,
			wantCount:  2,
			wantCarbon: true,
			wantHydro:  true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := json.RawMessage(tc.raw)
			if got := parseAdvertisedModelCount(raw); got != tc.wantCount {
				t.Fatalf("parseAdvertisedModelCount = %d, want %d", got, tc.wantCount)
			}
			if got := advertisedModelsContain(raw, "gemini-4-carbon"); got != tc.wantCarbon {
				t.Fatalf("advertisedModelsContain(gemini-4-carbon) = %v, want %v", got, tc.wantCarbon)
			}
			if got := advertisedModelsContain(raw, "gemini-4-hydrogen"); got != tc.wantHydro {
				t.Fatalf("advertisedModelsContain(gemini-4-hydrogen) = %v, want %v", got, tc.wantHydro)
			}
			if got := advertisedModelsContain(raw, "gemini-3.8-flash"); got != tc.wantRetired {
				t.Fatalf("advertisedModelsContain(gemini-3.8-flash) = %v, want %v", got, tc.wantRetired)
			}
		})
	}
}

func TestW107_ProcessPerSessionTransparentRetryAndPoisonThreshold(t *testing.T) {
	origDelay := modelPinColdStartRetryDelay
	modelPinColdStartRetryDelay = time.Millisecond
	t.Cleanup(func() { modelPinColdStartRetryDelay = origDelay })

	dec7NewRes := json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000010701","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[]}]}`)
	healthyNewRes := json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000010702","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-hydrogen"},{"value":"gemini-4-carbon"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"low"},{"value":"medium"},{"value":"high"}]}]}`)
	unknownCarbonErr := &acpRPCError{Raw: `{"code":-32602,"message":"Unknown model ID: gemini-4-carbon"}`}

	t.Run("dec7_bug_pps_1st_failure_retries_fresh_worker_without_poisoning_global_engine", func(t *testing.T) {
		eng := &w1ModelPinMockEngine{
			mockAcpEngine:     newMockAcpEngine(),
			processPerSession: true,
			newResponses:      []json.RawMessage{dec7NewRes, healthyNewRes},
			// Attempt 0 fails both set_config_option tries (initial + 300ms cold-start retry)
			setErrs: []error{unknownCarbonErr, unknownCarbonErr},
		}
		s := NewAcpProjectSession("conv:w107-pps-retry-ok", t.TempDir(), "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-carbon"

		if err := s.openFreshSession(nil, "medium"); err != nil {
			t.Fatalf("expected transparent fresh-worker recovery on 2nd attempt, got %v", err)
		}
		if eng.newCalls.Load() != 2 {
			t.Fatalf("expected 2 session/new calls (1 failed + 1 fresh retry), got %d", eng.newCalls.Load())
		}
		if eng.closeCalls.Load() != 1 {
			t.Fatalf("expected failed worker session closed once, got %d", eng.closeCalls.Load())
		}
		if eng.stopCount.Load() != 0 {
			t.Fatalf("single transient worker blip MUST NOT poison/stop GlobalEngine, stopCount=%d", eng.stopCount.Load())
		}
		if s.SessionID != "00000000-0000-4000-8000-000000010702" || s.ModelID != "gemini-4-carbon" {
			t.Fatalf("unexpected recovered session state: sid=%q model=%q", s.SessionID, s.ModelID)
		}
	})

	t.Run("dec7_bug_pps_both_attempts_fail_poisons_on_2nd_and_returns_retryable_503", func(t *testing.T) {
		origLog := GatewayLogFile
		logPath := filepath.Join(t.TempDir(), "gw.log")
		GatewayLogFile = logPath
		t.Cleanup(func() { GatewayLogFile = origLog })

		eng := &w1ModelPinMockEngine{
			mockAcpEngine:     newMockAcpEngine(),
			processPerSession: true,
			newResponses:      []json.RawMessage{dec7NewRes, dec7NewRes},
			setErrs:           []error{unknownCarbonErr, unknownCarbonErr, unknownCarbonErr, unknownCarbonErr},
		}
		s := NewAcpProjectSession("conv:w107-pps-both-fail", t.TempDir(), "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-carbon"

		err := s.openFreshSession(nil, "medium")
		if err == nil {
			t.Fatal("expected error when both fresh-worker spawns return empty catalog")
		}
		var emptyErr *emptyModelCacheBootError
		if !errors.As(err, &emptyErr) {
			t.Fatalf("expected *emptyModelCacheBootError, got %T: %v", err, err)
		}
		var softErr *SoftError
		if !errors.As(err, &softErr) || softErr.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected retryable HTTP 503 *SoftError, got softErr=%+v err=%v", softErr, err)
		}
		var msErr *ModelSwitchError
		if errors.As(err, &msErr) {
			t.Fatalf("must NOT return permanent 400 *ModelSwitchError: %v", err)
		}
		sc, errType, retryAfter, msg := classifyUpstreamError(err)
		if sc != http.StatusServiceUnavailable || errType != "api_error" || !retryAfter {
			t.Fatalf("expected retryable 503 api_error, got status=%d type=%q retryAfter=%v msg=%q", sc, errType, retryAfter, msg)
		}
		if !shouldRetryChildPreStreamFailure(sc, errType, msg) {
			t.Fatalf("expected 503 empty-model-cache error to enable account-pool failover")
		}
		if eng.newCalls.Load() != 2 {
			t.Fatalf("expected 2 session/new calls before failing, got %d", eng.newCalls.Load())
		}
		if eng.stopCount.Load() != 1 {
			t.Fatalf("expected engine poisoned/stopped once on 2nd consecutive empty-catalog spawn, got %d", eng.stopCount.Load())
		}
		logBytes, _ := os.ReadFile(logPath)
		if !strings.Contains(string(logBytes), "SESSION_NEW_EMPTY_MODEL_CACHE_RETRY") {
			t.Fatalf("expected SESSION_NEW_EMPTY_MODEL_CACHE_RETRY in log, got:\n%s", string(logBytes))
		}
	})

	t.Run("partial_catalog_missing_registered_model_recovers_transparently", func(t *testing.T) {
		partialRes := json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000010703","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"}]}]}`)
		eng := &w1ModelPinMockEngine{
			mockAcpEngine:     newMockAcpEngine(),
			processPerSession: true,
			newResponses:      []json.RawMessage{partialRes, healthyNewRes},
			setErrs:           []error{unknownCarbonErr, unknownCarbonErr},
		}
		s := NewAcpProjectSession("conv:w107-partial-catalog", t.TempDir(), "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-carbon"

		if err := s.openFreshSession(nil, "medium"); err != nil {
			t.Fatalf("expected partial cold-boot catalog to recover on fresh worker, got %v", err)
		}
		if eng.newCalls.Load() != 2 || eng.stopCount.Load() != 0 {
			t.Fatalf("expected 2 spawns and 0 stops, got newCalls=%d stopCount=%d", eng.newCalls.Load(), eng.stopCount.Load())
		}
	})

	t.Run("pps_hibernated_session_resume_retries_once_and_preserves_state_on_double_fail", func(t *testing.T) {
		hibSid := "00000000-0000-4000-8000-000000010709"
		dec7Resume := json.RawMessage(`{"sessionId":"` + hibSid + `","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[]}]}`)
		okResume := json.RawMessage(`{"sessionId":"` + hibSid + `","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-carbon"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"medium"}]}]}`)

		// 1st fails, 2nd succeeds transparently without poisoning
		engOk := &w1ModelPinMockEngine{
			mockAcpEngine:     newMockAcpEngine(),
			processPerSession: true,
			resumeResponses:   []json.RawMessage{dec7Resume, okResume},
			setErrs:           []error{unknownCarbonErr, unknownCarbonErr},
		}
		sOk := NewAcpProjectSession("conv:w107-resume-ok", t.TempDir(), "sys")
		sOk.Engine = engOk
		sOk.Store = &StateStore{}
		sOk.ModelID = "gemini-4-carbon"
		sOk.HibernatedSessionID = hibSid
		sOk.MessageCount = 3
		sOk.HibernatedParkedCallIDs = map[string]bool{"call-1": true}

		if err := sOk.ensureBooted(nil, "medium"); err != nil {
			t.Fatalf("expected hibernated resume transparent recovery, got %v", err)
		}
		if engOk.resumeCalls.Load() != 2 || engOk.newCalls.Load() != 0 || engOk.stopCount.Load() != 0 {
			t.Fatalf("unexpected counts on resume recovery: resume=%d new=%d stop=%d", engOk.resumeCalls.Load(), engOk.newCalls.Load(), engOk.stopCount.Load())
		}

		// Both fail -> preserves HibernatedSessionID + parked calls, poisons on 2nd, returns 503
		engFail := &w1ModelPinMockEngine{
			mockAcpEngine:     newMockAcpEngine(),
			processPerSession: true,
			resumeResponses:   []json.RawMessage{dec7Resume, dec7Resume},
			setErrs:           []error{unknownCarbonErr, unknownCarbonErr, unknownCarbonErr, unknownCarbonErr},
		}
		sFail := NewAcpProjectSession("conv:w107-resume-fail", t.TempDir(), "sys")
		sFail.Engine = engFail
		sFail.Store = &StateStore{}
		sFail.ModelID = "gemini-4-carbon"
		sFail.HibernatedSessionID = hibSid
		sFail.MessageCount = 3
		sFail.HibernatedParkedCallIDs = map[string]bool{"call-2": true}

		err := sFail.ensureBooted(nil, "medium")
		var emptyErr *emptyModelCacheBootError
		if !errors.As(err, &emptyErr) {
			t.Fatalf("expected *emptyModelCacheBootError on double-failed resume, got %T: %v", err, err)
		}
		if engFail.resumeCalls.Load() != 2 || engFail.newCalls.Load() != 0 || engFail.stopCount.Load() != 1 {
			t.Fatalf("unexpected counts on double-failed resume: resume=%d new=%d stop=%d", engFail.resumeCalls.Load(), engFail.newCalls.Load(), engFail.stopCount.Load())
		}
		sFail.mu.Lock()
		gotSid, gotHib, gotParked := sFail.SessionID, sFail.HibernatedSessionID, sFail.HibernatedParkedCallIDs["call-2"]
		sFail.mu.Unlock()
		if gotSid != "" || gotHib != hibSid || !gotParked {
			t.Fatalf("hibernated state lost on double-failed resume: sid=%q hib=%q parked=%v", gotSid, gotHib, gotParked)
		}
	})

	t.Run("target_model_already_advertised_keeps_permanent_400_without_retry_or_poison", func(t *testing.T) {
		advRes := json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000010705","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"},{"value":"gemini-4-carbon"}]}]}`)
		eng := &w1ModelPinMockEngine{
			mockAcpEngine:     newMockAcpEngine(),
			processPerSession: true,
			newResponses:      []json.RawMessage{advRes},
			setErrs:           []error{unknownCarbonErr, unknownCarbonErr},
		}
		s := NewAcpProjectSession("conv:w107-adv-400", t.TempDir(), "sys")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-carbon"

		err := s.openFreshSession(nil, "medium")
		var msErr *ModelSwitchError
		if !errors.As(err, &msErr) {
			t.Fatalf("expected permanent *ModelSwitchError when target model WAS advertised, got %T: %v", err, err)
		}
		if eng.newCalls.Load() != 1 || eng.stopCount.Load() != 0 {
			t.Fatalf("must not retry or poison when target model was advertised: new=%d stop=%d", eng.newCalls.Load(), eng.stopCount.Load())
		}
	})

	t.Run("SharedAcpEngine_IsProcessPerSession_primary_vs_auxiliary", func(t *testing.T) {
		primary := newSharedAcpEngine()
		if !primary.IsProcessPerSession() {
			t.Fatal("primary SharedAcpEngine must report IsProcessPerSession() == true")
		}
		media := newAuxiliaryAcpEngine(MediaRelayAgentName)
		if media.IsProcessPerSession() {
			t.Fatal("ws-media auxiliary SharedAcpEngine must report IsProcessPerSession() == false")
		}
		img := newAuxiliaryAcpEngine(ImageGenAgentName)
		if img.IsProcessPerSession() {
			t.Fatal("ws-imagegen auxiliary SharedAcpEngine must report IsProcessPerSession() == false")
		}
	})
}

func TestW101_OpenFreshSessionSharesToolsSliceAndHibernatePreservesCachedFp(t *testing.T) {
	eng := &w1ModelPinMockEngine{
		mockAcpEngine:     newMockAcpEngine(),
		processPerSession: true,
		newResponses: []json.RawMessage{
			json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000010101","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-carbon"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"medium"}]}]}`),
		},
	}
	s := NewAcpProjectSession("conv:w101-slice-share", t.TempDir(), "workspace system prompt")
	s.Engine = eng
	s.Store = &StateStore{}
	s.ModelID = "gemini-4-carbon"

	tools := sanitizeToolsCatalog([]any{
		map[string]any{
			"name":        "Read",
			"description": "Read a file",
			"input_schema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"file_path": map[string]any{"type": "string"}},
			},
		},
		map[string]any{
			"name":        "Bash",
			"description": "Run shell command",
			"input_schema": map[string]any{
				"type":       "object",
				"properties": map[string]any{"command": map[string]any{"type": "string"}},
			},
		},
	})
	if err := s.openFreshSession(tools, "medium"); err != nil {
		t.Fatalf("openFreshSession: %v", err)
	}

	s.mu.Lock()
	initPtr := toolSliceDataPtr(s.InitialToolsCatalog)
	curPtr := toolSliceDataPtr(s.ToolsCatalog)
	origFp := s.ToolFingerprint
	cachedInitFp := s.cachedInitToolsFp
	cachedInitPtr := s.cachedInitToolsPtr
	cachedInitLen := s.cachedInitToolsLen
	s.MessageCount = 2
	s.mu.Unlock()

	if initPtr == nil || initPtr != curPtr {
		t.Fatalf("expected InitialToolsCatalog and ToolsCatalog to share backing slice: initPtr=%p curPtr=%p", initPtr, curPtr)
	}
	if cachedInitFp == "" || cachedInitFp != origFp {
		t.Fatalf("expected cachedInitToolsFp=%q to equal ToolFingerprint=%q", cachedInitFp, origFp)
	}
	if cachedInitPtr != initPtr || cachedInitLen != len(tools) {
		t.Fatalf("expected cachedInitToolsPtr/Len initialized: ptr=%p want %p len=%d want %d", cachedInitPtr, initPtr, cachedInitLen, len(tools))
	}

	// Capture snapshot before hibernation to populate cachedInitToolsJSON & snapBlobSig
	snapBefore, ok := captureSessionSnapshot(s)
	if !ok {
		t.Fatal("expected captureSessionSnapshot ok=true")
	}
	if snapBefore.InitToolsJSON == "" || snapBefore.CurToolsJSON != "" {
		t.Fatalf("expected InitToolsJSON populated and CurToolsJSON deduplicated, got initLen=%d curLen=%d", len(snapBefore.InitToolsJSON), len(snapBefore.CurToolsJSON))
	}
	s.mu.Lock()
	genBefore := s.snapBlobGen
	s.mu.Unlock()

	// Hibernate worker -> must clear serialized JSON strings while preserving cachedInitToolsFp/Ptr/Len
	if !s.HibernateWorker("idle_ttl", false) {
		t.Fatal("expected HibernateWorker to succeed")
	}
	s.mu.Lock()
	gotInitJSON := s.cachedInitToolsJSON
	gotCurJSON := s.cachedCurToolsJSON
	gotInitFp := s.cachedInitToolsFp
	gotInitPtr := s.cachedInitToolsPtr
	gotInitLen := s.cachedInitToolsLen
	gotCurFp := s.cachedCurToolsFp
	gotCurPtr := s.cachedCurToolsPtr
	gotCurLen := s.cachedCurToolsLen
	genAfter := s.snapBlobGen
	gotSysText := s.SystemText
	s.mu.Unlock()

	if gotInitJSON != "" || gotCurJSON != "" {
		t.Fatalf("expected cached JSON strings cleared on hibernate, got init=%d cur=%d", len(gotInitJSON), len(gotCurJSON))
	}
	if gotInitFp != origFp || gotInitPtr != initPtr || gotInitLen != len(tools) {
		t.Fatalf("expected cachedInitToolsFp/Ptr/Len preserved across hibernate: fp=%q want %q ptr=%p want %p len=%d want %d",
			gotInitFp, origFp, gotInitPtr, initPtr, gotInitLen, len(tools))
	}
	if gotCurFp != origFp || gotCurPtr != curPtr || gotCurLen != len(tools) {
		t.Fatalf("expected cachedCurToolsFp/Ptr/Len preserved across hibernate: fp=%q want %q ptr=%p want %p len=%d want %d",
			gotCurFp, origFp, gotCurPtr, curPtr, gotCurLen, len(tools))
	}
	if genAfter != genBefore {
		t.Fatalf("expected snapBlobGen unchanged across clean hibernation (no redundant full-row rewrite), got before=%d after=%d", genBefore, genAfter)
	}
	if gotSysText != "workspace system prompt" {
		t.Fatalf("expected SystemText preserved across hibernate, got %q", gotSysText)
	}
}
