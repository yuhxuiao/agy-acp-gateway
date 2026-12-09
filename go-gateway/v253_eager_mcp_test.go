package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func assertCleanroomAppendPrompt(t *testing.T, label, appendPrompt string) {
	t.Helper()
	if strings.TrimSpace(appendPrompt) == "" {
		t.Fatalf("%s: expected non-empty appendPrompt", label)
	}
	low := strings.ToLower(appendPrompt)
	for _, forbidden := range []string{"antigravity", "gateway mode"} {
		if strings.Contains(low, forbidden) {
			t.Fatalf("%s: cleanroom violation (%q) in appendPrompt: %q", label, forbidden, appendPrompt)
		}
	}
}

func TestV253_BuildSessionMetaAntigravity(t *testing.T) {
	t.Run("non_empty_ws_bridge", func(t *testing.T) {
		mcpServers := []map[string]any{
			{
				"name": McpBridgeName,
				"type": "http",
				"url":  "http://127.0.0.1:18890/mcp/test-tenant",
			},
		}
		got := buildSessionMetaAntigravity("append-ws", mcpServers)

		sp, ok := got["systemPrompt"].(map[string]any)
		if !ok || sp["append"] != "append-ws" {
			t.Fatalf("expected systemPrompt.append=%q, got %#v", "append-ws", got["systemPrompt"])
		}
		eager, ok := got["eagerMcpServers"].([]string)
		if !ok {
			t.Fatalf("expected eagerMcpServers []string, got %T (%#v)", got["eagerMcpServers"], got["eagerMcpServers"])
		}
		want := []string{McpBridgeName}
		if !reflect.DeepEqual(eager, want) {
			t.Fatalf("eagerMcpServers=%v, want %v", eager, want)
		}
	})

	t.Run("non_empty_legacy_dsh_bridge", func(t *testing.T) {
		mcpServers := []map[string]any{
			{
				"name": LegacyMcpBridgeName,
				"type": "http",
				"url":  "http://127.0.0.1:18890/mcp/legacy-tenant",
			},
		}
		got := buildSessionMetaAntigravity("append-dsh", mcpServers)

		sp, ok := got["systemPrompt"].(map[string]any)
		if !ok || sp["append"] != "append-dsh" {
			t.Fatalf("expected systemPrompt.append=%q, got %#v", "append-dsh", got["systemPrompt"])
		}
		eager, ok := got["eagerMcpServers"].([]string)
		if !ok || !reflect.DeepEqual(eager, []string{LegacyMcpBridgeName}) {
			t.Fatalf("expected eagerMcpServers=[%s], got %#v", LegacyMcpBridgeName, got["eagerMcpServers"])
		}
	})

	t.Run("empty_mcp_servers_omits_eager_key", func(t *testing.T) {
		for _, empty := range [][]map[string]any{nil, {}} {
			got := buildSessionMetaAntigravity("append-empty", empty)
			sp, ok := got["systemPrompt"].(map[string]any)
			if !ok || sp["append"] != "append-empty" {
				t.Fatalf("expected systemPrompt.append=%q, got %#v", "append-empty", got["systemPrompt"])
			}
			if _, exists := got["eagerMcpServers"]; exists {
				t.Fatalf("expected eagerMcpServers omitted when mcpServers is empty, got %#v", got)
			}
			raw, err := json.Marshal(got)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			if strings.Contains(string(raw), "eagerMcpServers") {
				t.Fatalf("serialized _meta.antigravity unexpectedly contains eagerMcpServers: %s", raw)
			}
		}
	})

	t.Run("unnamed_server_entry_omits_eager_key", func(t *testing.T) {
		got := buildSessionMetaAntigravity("append-unnamed", []map[string]any{{"type": "http"}})
		if _, exists := got["eagerMcpServers"]; exists {
			t.Fatalf("expected eagerMcpServers omitted when server has no name, got %#v", got)
		}
	})
}

type v253CapturingAcpEngine struct {
	*mockAcpEngine
	capMu    sync.Mutex
	captured map[string][]map[string]any
}

func newV253CapturingAcpEngine() *v253CapturingAcpEngine {
	return &v253CapturingAcpEngine{
		mockAcpEngine: newMockAcpEngine(),
		captured:      make(map[string][]map[string]any),
	}
}

func (e *v253CapturingAcpEngine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	if raw, err := json.Marshal(params); err == nil {
		var copied map[string]any
		if json.Unmarshal(raw, &copied) == nil {
			e.capMu.Lock()
			e.captured[method] = append(e.captured[method], copied)
			e.capMu.Unlock()
		}
	}
	switch method {
	case "session/new":
		return json.RawMessage(`{"sessionId":"00000000-0000-4000-8000-000000002530","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"low"},{"value":"medium"},{"value":"high"}]}]}`), nil
	case "session/resume", "session/load":
		return json.RawMessage(`{"configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"}]},{"id":"thought_level","currentValue":"medium","options":[{"value":"low"},{"value":"medium"},{"value":"high"}]}]}`), nil
	}
	return e.mockAcpEngine.RPC(method, params, timeout)
}

func (e *v253CapturingAcpEngine) lastParams(t *testing.T, method string) map[string]any {
	t.Helper()
	e.capMu.Lock()
	defer e.capMu.Unlock()
	list := e.captured[method]
	if len(list) == 0 {
		t.Fatalf("expected at least one %s RPC call, got 0", method)
	}
	return list[len(list)-1]
}

func assertSessionMetaRPCParams(t *testing.T, label string, params map[string]any, wantBridge string) {
	t.Helper()
	meta, ok := params["_meta"].(map[string]any)
	if !ok {
		t.Fatalf("%s: missing _meta in params: %#v", label, params)
	}
	ag, ok := meta["antigravity"].(map[string]any)
	if !ok {
		t.Fatalf("%s: missing _meta.antigravity in params: %#v", label, meta)
	}
	sp, ok := ag["systemPrompt"].(map[string]any)
	if !ok {
		t.Fatalf("%s: missing _meta.antigravity.systemPrompt: %#v", label, ag)
	}
	appendPrompt, _ := sp["append"].(string)
	assertCleanroomAppendPrompt(t, label, appendPrompt)

	srvs, _ := params["mcpServers"].([]any)
	if wantBridge == "" {
		if len(srvs) != 0 {
			t.Fatalf("%s: expected empty mcpServers, got %#v", label, srvs)
		}
		if _, exists := ag["eagerMcpServers"]; exists {
			t.Fatalf("%s: expected eagerMcpServers omitted when mcpServers is empty, got %#v", label, ag["eagerMcpServers"])
		}
		return
	}

	if len(srvs) != 1 {
		t.Fatalf("%s: expected 1 mcpServer, got %#v", label, srvs)
	}
	srv0, _ := srvs[0].(map[string]any)
	if srv0["name"] != wantBridge {
		t.Fatalf("%s: expected mcpServers[0].name=%q, got %#v", label, wantBridge, srv0["name"])
	}
	eagerRaw, ok := ag["eagerMcpServers"].([]any)
	if !ok || len(eagerRaw) != 1 || eagerRaw[0] != wantBridge {
		t.Fatalf("%s: expected _meta.antigravity.eagerMcpServers=[%q], got %#v", label, wantBridge, ag["eagerMcpServers"])
	}
}

func TestV253_SessionNewAndResumeEagerMcpMeta_InProcess(t *testing.T) {
	wsTools := []ToolDef{
		{
			Name:        "Read",
			McpName:     mcpToolName("Read"),
			Description: "Read a file",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{"file_path": map[string]any{"type": "string"}}},
		},
	}
	dshTools := []ToolDef{
		{
			Name:        "Read",
			McpName:     "dsh_Read_111122223333",
			Description: "Read a file (legacy bridge)",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{"file_path": map[string]any{"type": "string"}}},
		},
	}

	t.Run("session_new_with_ws_bridge_tools", func(t *testing.T) {
		eng := newV253CapturingAcpEngine()
		s := NewAcpProjectSession("sid:v253-new-ws", "/workspace/v253", "You are a helpful coding assistant.")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-hydrogen"

		if err := s.openFreshSession(wsTools, "medium"); err != nil {
			t.Fatalf("openFreshSession failed: %v", err)
		}
		assertSessionMetaRPCParams(t, "session/new(ws-bridge)", eng.lastParams(t, "session/new"), McpBridgeName)
	})

	t.Run("session_new_with_legacy_dsh_bridge_tools", func(t *testing.T) {
		eng := newV253CapturingAcpEngine()
		s := NewAcpProjectSession("sid:v253-new-dsh", "/workspace/v253", "You are a helpful coding assistant.")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-hydrogen"

		if err := s.openFreshSession(dshTools, "medium"); err != nil {
			t.Fatalf("openFreshSession failed: %v", err)
		}
		assertSessionMetaRPCParams(t, "session/new(dsh-bridge)", eng.lastParams(t, "session/new"), LegacyMcpBridgeName)
	})

	t.Run("session_new_without_tools", func(t *testing.T) {
		eng := newV253CapturingAcpEngine()
		s := NewAcpProjectSession("sid:v253-new-notools", "/workspace/v253", "You are a concise assistant.")
		s.Engine = eng
		s.Store = &StateStore{}
		s.ModelID = "gemini-4-hydrogen"

		if err := s.openFreshSession(nil, "medium"); err != nil {
			t.Fatalf("openFreshSession failed: %v", err)
		}
		assertSessionMetaRPCParams(t, "session/new(no-tools)", eng.lastParams(t, "session/new"), "")
	})

	t.Run("session_resume_with_ws_bridge_tools", func(t *testing.T) {
		eng := newV253CapturingAcpEngine()
		hibSid := "00000000-0000-4000-8000-000000002531"
		s := NewAcpProjectSession("sid:v253-resume-ws", "/workspace/v253", "You are a helpful coding assistant.")
		s.Engine = eng
		s.Store = &StateStore{}
		s.HibernatedSessionID = hibSid
		s.MessageCount = 2
		s.ModelID = "gemini-4-hydrogen"
		s.LastSeenDbStepIdx = 1
		s.LastSeenGenMetaIdx = 0
		s.InitialToolsCatalog = wsTools
		s.ToolsCatalog = wsTools

		if err := s.reloadHibernatedSession(hibSid, wsTools, "medium"); err != nil {
			t.Fatalf("reloadHibernatedSession failed: %v", err)
		}
		assertSessionMetaRPCParams(t, "session/resume(ws-bridge)", eng.lastParams(t, "session/resume"), McpBridgeName)
	})

	t.Run("session_resume_with_legacy_dsh_bridge_tools", func(t *testing.T) {
		eng := newV253CapturingAcpEngine()
		hibSid := "00000000-0000-4000-8000-000000002532"
		s := NewAcpProjectSession("sid:v253-resume-dsh", "/workspace/v253", "You are a helpful coding assistant.")
		s.Engine = eng
		s.Store = &StateStore{}
		s.HibernatedSessionID = hibSid
		s.MessageCount = 2
		s.ModelID = "gemini-4-hydrogen"
		s.LastSeenDbStepIdx = 1
		s.LastSeenGenMetaIdx = 0
		s.InitialToolsCatalog = dshTools
		s.ToolsCatalog = dshTools

		if err := s.reloadHibernatedSession(hibSid, dshTools, "medium"); err != nil {
			t.Fatalf("reloadHibernatedSession failed: %v", err)
		}
		assertSessionMetaRPCParams(t, "session/resume(dsh-bridge)", eng.lastParams(t, "session/resume"), LegacyMcpBridgeName)
	})

	t.Run("session_resume_without_tools", func(t *testing.T) {
		eng := newV253CapturingAcpEngine()
		hibSid := "00000000-0000-4000-8000-000000002533"
		s := NewAcpProjectSession("sid:v253-resume-notools", "/workspace/v253", "You are a concise assistant.")
		s.Engine = eng
		s.Store = &StateStore{}
		s.HibernatedSessionID = hibSid
		s.MessageCount = 2
		s.ModelID = "gemini-4-hydrogen"
		s.LastSeenDbStepIdx = 1
		s.LastSeenGenMetaIdx = 0

		if err := s.reloadHibernatedSession(hibSid, nil, "medium"); err != nil {
			t.Fatalf("reloadHibernatedSession failed: %v", err)
		}
		assertSessionMetaRPCParams(t, "session/resume(no-tools)", eng.lastParams(t, "session/resume"), "")
	})
}

func TestV253_AppendPromptCleanroomInvariant(t *testing.T) {
	wsTools := []ToolDef{
		{
			Name:        "Bash",
			McpName:     mcpToolName("Bash"),
			Description: "Execute shell command",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{"command": map[string]any{"type": "string"}}},
		},
	}

	t.Cleanup(func() { SetRuntimeAgentModeOverride("") })

	for _, mode := range []string{AgentModeCustom, AgentModeDefault} {
		SetRuntimeAgentModeOverride(mode)
		for _, tc := range []struct {
			name  string
			tools []ToolDef
		}{
			{name: "with_tools", tools: wsTools},
			{name: "no_tools", tools: nil},
		} {
			t.Run(mode+"_"+tc.name, func(t *testing.T) {
				s := NewAcpProjectSession("sid:v253-cleanroom-"+mode+"-"+tc.name, "/workspace/repo", "Assist the user concisely.")
				s.Engine = newV253CapturingAcpEngine()
				ap := s.buildAppendSystemPromptWithText(tc.tools, s.SystemText)
				assertCleanroomAppendPrompt(t, mode+"/"+tc.name, ap)
			})
		}
	}
}

func TestV253_FakeACP_WireSessionNewAndResumeEagerMcpServers(t *testing.T) {
	tmp := t.TempDir()
	t.Cleanup(func() { GlobalEngine.StopEngine(); initConfig() })
	t.Setenv("AGY_ACP_BIN", fakeAcpBin)
	t.Setenv("AGY_PURE_API_HOME", filepath.Join(tmp, "pure"))
	t.Setenv("AGY_CONV_DIR", filepath.Join(tmp, "convs"))
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "gateway.db"))
	t.Setenv("AGY_GW_LOG", filepath.Join(tmp, "gateway.log"))
	t.Setenv("AGY_ACP_RECORD", filepath.Join(tmp, "record"))
	t.Setenv("AGY_TOS_TRIPPED_FILE", filepath.Join(tmp, "tos-tripped"))
	initConfig()
	GlobalEngine.StopEngine()

	baseURL, gs := startCarbonTestGateway(t)

	readWireRPCs := func(offset int64, method string) []map[string]any {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(AcpRecordDir, "acp-traffic.ndjson"))
		if err != nil {
			t.Fatalf("read acp-traffic.ndjson: %v", err)
		}
		var out []map[string]any
		for _, line := range strings.Split(string(raw[offset:]), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var rec struct {
				Dir  string `json:"dir"`
				Line string `json:"line"`
			}
			if json.Unmarshal([]byte(line), &rec) != nil || rec.Dir != "out" {
				continue
			}
			var envelope struct {
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			if json.Unmarshal([]byte(rec.Line), &envelope) != nil || envelope.Method != method {
				continue
			}
			out = append(out, envelope.Params)
		}
		return out
	}

	tools := []map[string]any{
		{
			"name":         "Read",
			"description":  "Read workspace file",
			"input_schema": map[string]any{"type": "object", "properties": map[string]any{"file_path": map[string]any{"type": "string"}}},
		},
	}

	// 1. session/new with tools
	offNewTools := acpRecordOffset()
	u1 := map[string]any{"role": "user", "content": "Reply OK"}
	resp1, raw1, err1 := doGatewayJSON(context.Background(), baseURL+"/v1/messages", "x-session-id", "v253-wire-tools", map[string]any{
		"model":      "gemini-4-hydrogen-low",
		"max_tokens": 128,
		"system":     "Primary working directory: " + tmp,
		"tools":      tools,
		"messages":   []map[string]any{u1},
	})
	if err1 != nil || resp1.StatusCode != 200 {
		t.Fatalf("session/new with tools failed: %v %v %s", resp1, err1, raw1)
	}
	newWithToolsParams := readWireRPCs(offNewTools, "session/new")
	if len(newWithToolsParams) == 0 {
		t.Fatal("expected recorded wire session/new RPC for tool-enabled session")
	}
	assertSessionMetaRPCParams(t, "wire session/new(with-tools)", newWithToolsParams[len(newWithToolsParams)-1], McpBridgeName)

	// 2. Hibernate the tool-enabled session and wake it via session/resume
	sess := findSessionByConvPrefix(gs, "sid:v253-wire-tools:")
	if sess == nil {
		t.Fatal("missing session for v253-wire-tools")
	}
	if !sess.HibernateWorker("idle_test_v253_tools", false) {
		t.Fatal("failed to hibernate tool-enabled session")
	}

	var out1 map[string]any
	if err := json.Unmarshal([]byte(raw1), &out1); err != nil {
		t.Fatalf("decode turn 1 response: %v", err)
	}
	asst1 := map[string]any{"role": "assistant", "content": out1["content"]}
	u2 := map[string]any{"role": "user", "content": "Follow-up after hibernate"}

	offResumeTools := acpRecordOffset()
	resp2, raw2, err2 := doGatewayJSON(context.Background(), baseURL+"/v1/messages", "x-session-id", "v253-wire-tools", map[string]any{
		"model":      "gemini-4-hydrogen-low",
		"max_tokens": 128,
		"system":     "Primary working directory: " + tmp,
		"tools":      tools,
		"messages":   []map[string]any{u1, asst1, u2},
	})
	if err2 != nil || resp2.StatusCode != 200 {
		t.Fatalf("session/resume with tools failed: %v %v %s", resp2, err2, raw2)
	}
	resumeWithToolsParams := readWireRPCs(offResumeTools, "session/resume")
	if len(resumeWithToolsParams) == 0 {
		t.Fatal("expected recorded wire session/resume RPC for hibernated tool-enabled session")
	}
	assertSessionMetaRPCParams(t, "wire session/resume(with-tools)", resumeWithToolsParams[len(resumeWithToolsParams)-1], McpBridgeName)

	// 3. session/new without tools -> must omit eagerMcpServers
	offNewNoTools := acpRecordOffset()
	resp3, raw3, err3 := doGatewayJSON(context.Background(), baseURL+"/v1/messages", "x-session-id", "v253-wire-notools", map[string]any{
		"model":      "gemini-4-hydrogen-low",
		"max_tokens": 128,
		"system":     "Primary working directory: " + tmp,
		"messages":   []map[string]any{{"role": "user", "content": "No tools turn"}},
	})
	if err3 != nil || resp3.StatusCode != 200 {
		t.Fatalf("session/new without tools failed: %v %v %s", resp3, err3, raw3)
	}
	newNoToolsParams := readWireRPCs(offNewNoTools, "session/new")
	if len(newNoToolsParams) == 0 {
		t.Fatal("expected recorded wire session/new RPC for tool-less session")
	}
	assertSessionMetaRPCParams(t, "wire session/new(no-tools)", newNoToolsParams[len(newNoToolsParams)-1], "")

	// 4. Hibernate tool-less session and wake via session/resume -> must still omit eagerMcpServers
	sessNoTools := findSessionByConvPrefix(gs, "sid:v253-wire-notools:")
	if sessNoTools == nil {
		t.Fatal("missing session for v253-wire-notools")
	}
	if !sessNoTools.HibernateWorker("idle_test_v253_notools", false) {
		t.Fatal("failed to hibernate tool-less session")
	}

	var out3 map[string]any
	if err := json.Unmarshal([]byte(raw3), &out3); err != nil {
		t.Fatalf("decode no-tools turn 1 response: %v", err)
	}
	offResumeNoTools := acpRecordOffset()
	resp4, raw4, err4 := doGatewayJSON(context.Background(), baseURL+"/v1/messages", "x-session-id", "v253-wire-notools", map[string]any{
		"model":      "gemini-4-hydrogen-low",
		"max_tokens": 128,
		"system":     "Primary working directory: " + tmp,
		"messages": []map[string]any{
			{"role": "user", "content": "No tools turn"},
			{"role": "assistant", "content": out3["content"]},
			{"role": "user", "content": "No tools resume turn"},
		},
	})
	if err4 != nil || resp4.StatusCode != 200 {
		t.Fatalf("session/resume without tools failed: %v %v %s", resp4, err4, raw4)
	}
	resumeNoToolsParams := readWireRPCs(offResumeNoTools, "session/resume")
	if len(resumeNoToolsParams) == 0 {
		t.Fatal("expected recorded wire session/resume RPC for hibernated tool-less session")
	}
	assertSessionMetaRPCParams(t, "wire session/resume(no-tools)", resumeNoToolsParams[len(resumeNoToolsParams)-1], "")
}
