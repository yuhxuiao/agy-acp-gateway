package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agy-acp-gateway-go/internal/acp"
)

type v24MockCancelEngine struct {
	*SharedAcpEngine
	onCancel func(sid string)
}

func (m *v24MockCancelEngine) CancelSession(sid string) {
	if m.onCancel != nil {
		m.onCancel(sid)
	}
}

func TestV24_RE2DFAComplementMatchersAndCleanroomInvariants(t *testing.T) {
	mainRe, err := regexp.Compile(defaultAgentMainHookMatcher)
	if err != nil {
		t.Fatalf("main RE2 complement failed to compile: %v", err)
	}
	mediaRe, err := regexp.Compile(defaultAgentMediaHookMatcher)
	if err != nil {
		t.Fatalf("media RE2 complement failed to compile: %v", err)
	}

	mainAllowed := []string{
		"search_web",
		"mcp_ws-bridge_ws_Read_abc123",
		"mcp_ws-bridge_x",
		"mcp_dsh-bridge_dsh_Bash_deadbeef",
		"mcp_dsh-bridge_a",
	}
	for _, tool := range mainAllowed {
		if mainRe.MatchString(tool) {
			t.Fatalf("main matcher must ALLOW %q (0 forks), but matched it", tool)
		}
	}

	mainBlocked := []string{
		"",
		"s",
		"se",
		"search_we",
		"search_web2",
		"search_web_",
		"m",
		"mcp_",
		"mcp_ws-bridge_",
		"mcp_dsh-bridge_",
		"mcp_other-server_tool",
		"read_file",
		"write_file",
		"edit_file",
		"run_command",
		"generate_image",
		"list_resources",
		"read_resource",
		"define_subagent",
		"invoke_subagent",
		"manage_subagents",
		"run_workflow",
		"swarm",
		"post_message",
		"read_board",
		"swarm_wait",
		"ask_custom_permission",
		"update_steps",
		"manage_task",
		"schedule",
		"send_message",
		"ask_question",
		"future_agy_1_5_20_tool",
	}
	for _, tool := range mainBlocked {
		if !mainRe.MatchString(tool) {
			t.Fatalf("main matcher must BLOCK %q, but did not match", tool)
		}
	}

	if mediaRe.MatchString("read_file") {
		t.Fatal("media matcher must ALLOW read_file")
	}
	for _, tool := range []string{"", "r", "read_fil", "read_file2", "read_file_", "write_file", "run_command", "search_web", "mcp_ws-bridge_Read", "list_resources"} {
		if !mediaRe.MatchString(tool) {
			t.Fatalf("media matcher must BLOCK %q, but did not match", tool)
		}
	}

	// Cleanroom invariant: never transmit "antigravity", "gateway mode", or client vendor brand names
	// in outbound append instructions or hook denial reasons.
	forbiddenCleanroom := []string{
		"antigravity",
		"gateway mode",
		"anthropic",
		"claude",
		"openai",
		"codex",
		"cursor",
		"windsurf",
		"cline",
	}
	for name, txt := range map[string]string{
		"mainHookDeny":  defaultAgentMainHookDenyJSON,
		"mediaHookDeny": defaultAgentMediaHookDenyJSON,
		"semanticOver":  defaultAgentSemanticOverrides,
		"mediaSysInstr": mediaRelayDefaultSystemInstructions,
	} {
		low := strings.ToLower(txt)
		for _, bad := range forbiddenCleanroom {
			if strings.Contains(low, bad) {
				t.Fatalf("cleanroom violation (%q) in %s: %q", bad, name, txt)
			}
		}
	}

	// Size & token budget invariants: defaultAgentSemanticOverrides <1400B & <260 tokens;
	// mediaRelayDefaultSystemInstructions <160 tokens.
	if len(defaultAgentSemanticOverrides) >= 1400 {
		t.Fatalf("defaultAgentSemanticOverrides byte budget exceeded: got %dB, want <1400B", len(defaultAgentSemanticOverrides))
	}
	approxTokens := func(s string) int {
		// Conservative BPE token upper-bound: max(words*1.35, bytes/5).
		words := len(strings.Fields(s))
		byWords := (words*135 + 99) / 100
		byBytes := (len(s) + 4) / 5
		if byBytes > byWords {
			return byBytes
		}
		return byWords
	}
	if tok := approxTokens(defaultAgentSemanticOverrides); tok >= 260 {
		t.Fatalf("defaultAgentSemanticOverrides token budget exceeded: got ~%d tokens, want <260", tok)
	}
	if tok := approxTokens(mediaRelayDefaultSystemInstructions); tok >= 160 {
		t.Fatalf("mediaRelayDefaultSystemInstructions token budget exceeded: got ~%d tokens, want <160", tok)
	}

	// Verify explicit disabled built-in tools and output/hygiene guards in defaultAgentSemanticOverrides.
	for _, must := range []string{
		"[Workspace Context]",
		"<user_information>",
		"update_steps",
		"ask_question",
		"manage_task",
		"schedule",
		"send_message",
		"list_resources",
		"read_resource",
		"generate_image",
		"search_web",
		"tool_choice=none",
		"ws_await_result",
		"dsh_await_result",
		"brain/",
		"file://",
		"conversation://",
		"SKILL.md",
	} {
		if !strings.Contains(defaultAgentSemanticOverrides, must) {
			t.Fatalf("defaultAgentSemanticOverrides missing required guard %q:\n%s", must, defaultAgentSemanticOverrides)
		}
	}
	if strings.Contains(defaultAgentSemanticOverrides, "without calling any tool") {
		t.Fatalf("defaultAgentSemanticOverrides still contains contradictory 0-tool wording:\n%s", defaultAgentSemanticOverrides)
	}

	// Verify ws-media system instructions include SKILL.md, brain/, carousel/slide, slash, and link guards.
	for _, must := range []string{
		"read_file",
		"SKILL.md",
		"brain/",
		"carousel/slide",
		"slash commands",
		"file://",
		"conversation://",
		"persona",
		"output format",
	} {
		if !strings.Contains(mediaRelayDefaultSystemInstructions, must) {
			t.Fatalf("mediaRelayDefaultSystemInstructions missing required guard %q:\n%s", must, mediaRelayDefaultSystemInstructions)
		}
	}
}

func TestV24_P0AutoUpdateTrueAndEnvSanitization(t *testing.T) {
	t.Cleanup(func() {
		SetRuntimeAgentModeOverride("")
	})
	SetRuntimeAgentModeOverride("")

	baseEnv := []string{
		"PATH=/usr/bin",
		"AGY_CLI_DISABLE_AUTO_UPDATE=1",
		"AGY_ACP_AGENT_MODE=default",
		"AGY_ACP_SHADOW_BUILTIN_SKILLS=1",
		"AGY_API_KEYS=secret-key",
	}
	leafEnv := buildAgySubprocessEnv(baseEnv, "/tmp/fake-home", "", "25", "150MiB", "")
	if got := lookupEnvSliceValue(leafEnv, "AGY_CLI_DISABLE_AUTO_UPDATE"); got != "true" {
		t.Fatalf("buildAgySubprocessEnv AGY_CLI_DISABLE_AUTO_UPDATE = %q, want \"true\"", got)
	}
	if got := lookupEnvSliceValue(leafEnv, "AGY_ACP_AGENT_MODE"); got != "" {
		t.Fatalf("leaf agy env must strip AGY_ACP_AGENT_MODE, got %q", got)
	}
	if got := lookupEnvSliceValue(leafEnv, "AGY_ACP_SHADOW_BUILTIN_SKILLS"); got != "" {
		t.Fatalf("leaf agy env must strip AGY_ACP_SHADOW_BUILTIN_SKILLS, got %q", got)
	}

	qEnv := quotaCmdEnv(baseEnv)
	if got := lookupEnvSliceValue(qEnv, "AGY_CLI_DISABLE_AUTO_UPDATE"); got != "true" {
		t.Fatalf("quotaCmdEnv AGY_CLI_DISABLE_AUTO_UPDATE = %q, want \"true\"", got)
	}

	t.Setenv("AGY_ACP_AGENT_MODE", "default")
	t.Setenv("AGY_ACP_SHADOW_BUILTIN_SKILLS", "1")
	childEnv := buildAccountWorkerEnvEx(AccountProfile{ID: "acc1", Label: "Acc 1"}, "/tmp/acc1", "", "80MiB", 18910, 18911, 2, 4, 4, 6, 18891, false)
	if got := lookupEnvSliceValue(childEnv, "AGY_CLI_DISABLE_AUTO_UPDATE"); got != "true" {
		t.Fatalf("child worker env AGY_CLI_DISABLE_AUTO_UPDATE = %q, want \"true\"", got)
	}
	if got := lookupEnvSliceValue(childEnv, "AGY_ACP_AGENT_MODE"); got != "default" {
		t.Fatalf("child worker env must propagate AGY_ACP_AGENT_MODE=default, got %q", got)
	}
	if got := lookupEnvSliceValue(childEnv, "AGY_ACP_SHADOW_BUILTIN_SKILLS"); got != "1" {
		t.Fatalf("child worker env must propagate AGY_ACP_SHADOW_BUILTIN_SKILLS=1, got %q", got)
	}

	// Child worker env builder injects the base configured AGY_ACP_AGENT_MODE (not runtime override)
	// so child agentModeConfig stays aligned with base env while runtime overrides sync over loopback.
	SetRuntimeAgentModeOverride(AgentModeCustom)
	childEnvOverride := buildAccountWorkerEnvEx(AccountProfile{ID: "acc1", Label: "Acc 1"}, "/tmp/acc1", "", "80MiB", 18910, 18911, 2, 4, 4, 6, 18891, false)
	if got := lookupEnvSliceValue(childEnvOverride, "AGY_ACP_AGENT_MODE"); got != AgentModeDefault {
		t.Fatalf("child worker env must preserve base configured AGY_ACP_AGENT_MODE=default despite runtime override, got %q", got)
	}
	modeCount := 0
	for _, kv := range childEnvOverride {
		if strings.HasPrefix(kv, "AGY_ACP_AGENT_MODE=") {
			modeCount++
		}
	}
	if modeCount != 1 {
		t.Fatalf("expected exactly 1 AGY_ACP_AGENT_MODE entry in child env, got %d", modeCount)
	}
	SetRuntimeAgentModeOverride("")

	am := &AccountManager{}
	oauthEnv := am.buildAccountSubprocessEnv("/tmp/acc1", "")
	if got := lookupEnvSliceValue(oauthEnv, "AGY_CLI_DISABLE_AUTO_UPDATE"); got != "true" {
		t.Fatalf("buildAccountSubprocessEnv AGY_CLI_DISABLE_AUTO_UPDATE = %q, want \"true\"", got)
	}

	// Verify 1.5.17/1.5.18 remain always blocked, while 1.5.16 and 1.5.19/1.5.20+ are unblocked
	// in both custom and default modes, and AGY_BLOCKED_VERSIONS=none unblocks all.
	if reason := blockedAgyVersionReason("1.5.17"); reason == "" || !strings.Contains(reason, "1890") || !strings.Contains(reason, "1872") {
		t.Fatalf("expected 1.5.17 to be always blocked with #1890 & #1872, got %q", reason)
	}
	if reason := blockedAgyVersionReason("1.5.18"); reason == "" || !strings.Contains(reason, "1890") || !strings.Contains(reason, "1872") {
		t.Fatalf("expected 1.5.18 to be always blocked with #1890 & #1872, got %q", reason)
	}
	if reason := blockedAgyVersionReason("1.5.19"); reason != "" {
		t.Fatalf("expected 1.5.19 not to be blocked, got %q", reason)
	}
	if reason := blockedAgyVersionReasonForMode("1.5.19", AgentModeCustom); reason != "" {
		t.Fatalf("expected 1.5.19 in custom mode not to be blocked, got %q", reason)
	}
	if reason := blockedAgyVersionReasonForMode("1.5.20", AgentModeCustom); reason != "" {
		t.Fatalf("expected 1.5.20 in custom mode not to be blocked, got %q", reason)
	}
	if reason := blockedAgyVersionReason("1.5.16"); reason != "" {
		t.Fatalf("expected 1.5.16 not to be blocked, got %q", reason)
	}
	t.Setenv("AGY_BLOCKED_VERSIONS", "none")
	if reason := blockedAgyVersionReason("1.5.18"); reason != "" {
		t.Fatalf("expected AGY_BLOCKED_VERSIONS=none to unblock 1.5.18, got %q", reason)
	}
	if reason := blockedAgyVersionReasonForMode("1.5.20", AgentModeCustom); reason != "" {
		t.Fatalf("expected AGY_BLOCKED_VERSIONS=none to unblock custom mode 1.5.20, got %q", reason)
	}
}

func TestV24_AgentModeResolutionHooksC2SettingsAndSkillShadows(t *testing.T) {
	t.Cleanup(func() {
		SetRuntimeAgentModeOverride("")
	})
	SetRuntimeAgentModeOverride("")

	dir := t.TempDir()
	bin16 := writeMockAcpScript(t, dir, "agy-1516", "#!/bin/sh\necho '1.5.16'\n")
	bin17 := writeMockAcpScript(t, dir, "agy-1517", "#!/bin/sh\necho '1.5.17'\n")
	bin19 := writeMockAcpScript(t, dir, "agy-1519", "#!/bin/sh\necho '1.5.19'\n")

	if got := resolveEffectiveAgentMode("auto", bin16); got != AgentModeCustom {
		t.Fatalf("auto + 1.5.16 = %q, want custom", got)
	}
	if got := resolveEffectiveAgentMode("auto", bin17); got != AgentModeCustom {
		t.Fatalf("auto + 1.5.17 = %q, want custom", got)
	}
	if got := resolveEffectiveAgentMode("auto", bin19); got != AgentModeCustom {
		t.Fatalf("auto + 1.5.19 = %q, want custom", got)
	}
	if got := resolveEffectiveAgentMode("custom", bin19); got != AgentModeCustom {
		t.Fatalf("custom + 1.5.19 = %q, want custom", got)
	}
	if got := resolveEffectiveAgentMode("default", bin16); got != AgentModeDefault {
		t.Fatalf("default + 1.5.16 = %q, want default", got)
	}
	if got := resolveEffectiveAgentMode("default", bin19); got != AgentModeDefault {
		t.Fatalf("default + 1.5.19 = %q, want default", got)
	}

	// Hooks file write & cleanup on mode switch
	gemDir := filepath.Join(dir, "pure-api-home")
	if err := syncDefaultAgentHooksFile(gemDir, true, false); err != nil {
		t.Fatalf("syncDefaultAgentHooksFile(true): %v", err)
	}
	hooksPath := filepath.Join(gemDir, "config", "hooks.json")
	rawHooks, err := os.ReadFile(hooksPath)
	if err != nil {
		t.Fatalf("expected hooks.json created: %v", err)
	}
	if !strings.Contains(string(rawHooks), defaultAgentMainHookMatcher) {
		t.Fatalf("hooks.json missing 439B RE2 complement matcher")
	}
	if err := syncDefaultAgentHooksFile(gemDir, false, false); err != nil {
		t.Fatalf("syncDefaultAgentHooksFile(false): %v", err)
	}
	if _, err := os.Stat(hooksPath); !os.IsNotExist(err) {
		t.Fatalf("expected gateway-managed hooks.json removed in custom mode, stat err=%v", err)
	}

	// Windows hook command uses fast-exit gateway binary flags
	winMain := buildPreToolUseHookCommandForOS("windows", `C:\gw\agy-acp-gateway.exe`, false)
	if !strings.Contains(winMain, "--hook-deny-native") {
		t.Fatalf("expected Windows main hook to use --hook-deny-native, got %q", winMain)
	}
	winMedia := buildPreToolUseHookCommandForOS("windows", `C:\gw\agy-acp-gateway.exe`, true)
	if !strings.Contains(winMedia, "--hook-deny-media-nonread") {
		t.Fatalf("expected Windows media hook to use --hook-deny-media-nonread, got %q", winMedia)
	}

	// C2 strict settings.json: writes to regular dir, NEVER mutates symlinked dir
	regApp := filepath.Join(dir, "regular-appdata")
	if err := os.MkdirAll(regApp, 0700); err != nil {
		t.Fatal(err)
	}
	syncDefaultAgentStrictSettings(regApp, true)
	bSettings, err := os.ReadFile(filepath.Join(regApp, "settings.json"))
	if err != nil {
		t.Fatalf("expected strict settings.json in regular appDataDir: %v", err)
	}
	var parsedSettings map[string]any
	if err := json.Unmarshal(bSettings, &parsedSettings); err != nil {
		t.Fatal(err)
	}
	if parsedSettings["toolPermission"] != "strict" || parsedSettings["allowNonWorkspaceAccess"] != false {
		t.Fatalf("unexpected strict settings.json: %+v", parsedSettings)
	}

	userReal := filepath.Join(dir, "user-real-cli")
	if err := os.MkdirAll(userReal, 0700); err != nil {
		t.Fatal(err)
	}
	origUserSettings := `{"toolPermission":"auto","customUserKey":true}`
	if err := os.WriteFile(filepath.Join(userReal, "settings.json"), []byte(origUserSettings), 0600); err != nil {
		t.Fatal(err)
	}
	symApp := filepath.Join(dir, "symlinked-appdata")
	if err := os.Symlink(userReal, symApp); err != nil {
		t.Fatal(err)
	}
	syncDefaultAgentStrictSettings(symApp, true)
	afterUser, _ := os.ReadFile(filepath.Join(userReal, "settings.json"))
	if string(afterUser) != origUserSettings {
		t.Fatalf("C2 VIOLATION: symlinked appDataDir settings.json was modified: %s", string(afterUser))
	}

	// resolveIsolatedAgyHome works even when antigravity-oauth-token does not exist yet
	noTokPure := filepath.Join(dir, "pure-no-token")
	if err := os.MkdirAll(noTokPure, 0700); err != nil {
		t.Fatal(err)
	}
	isoHome := resolveIsolatedAgyHome(noTokPure)
	if isoHome == "" {
		t.Fatal("expected resolveIsolatedAgyHome to return isolated home even without oauth token")
	}
	if linkTarget, err := os.Readlink(filepath.Join(isoHome, ".gemini")); err != nil || linkTarget != noTokPure {
		t.Fatalf("expected .gemini symlink -> %q, got %q (err=%v)", noTokPure, linkTarget, err)
	}

	// Skill shadowing: 16 built-ins + dynamic scan + clean removal preserving user skills
	dynSkillDir := filepath.Join(gemDir, "builtin", "skills", "future_dir_name")
	if err := os.MkdirAll(dynSkillDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dynSkillDir, "SKILL.md"), []byte("---\nname: future-yaml-skill\n---\n"), 0644); err != nil {
		t.Fatal(err)
	}
	userSkillPath := filepath.Join(gemDir, "config", "skills", "my-custom-skill", "SKILL.md")
	writeFileIfChanged(userSkillPath, []byte("---\nname: my-custom-skill\n---\n"), 0644)

	syncBuiltinSkillShadows(gemDir, true)
	for _, mustExist := range []string{"antigravity-guide", "swarm", "future-yaml-skill"} {
		p := filepath.Join(gemDir, "config", "skills", mustExist, "SKILL.md")
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("expected shadowed skill %s: %v", mustExist, err)
		}
		if !strings.Contains(string(b), "disable-model-invocation: true") || !strings.Contains(string(b), "disable-slash-command: true") {
			t.Fatalf("unexpected shadow skill content for %s: %s", mustExist, string(b))
		}
	}
	syncBuiltinSkillShadows(gemDir, false)
	if _, err := os.Stat(filepath.Join(gemDir, "config", "skills", "swarm", "SKILL.md")); !os.IsNotExist(err) {
		t.Fatalf("expected managed shadow skill removed when disabled")
	}
	if _, err := os.Stat(userSkillPath); err != nil {
		t.Fatalf("user-created skill must survive shadow cleanup: %v", err)
	}
}

func TestV24_BoundarySlashEscaping1898(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"/plan", "\u200b/plan"},
		{"/plan build feature", "\u200b/plan build feature"},
		{"  /compact\n", "  \u200b/compact\n"},
		{"please explain /plan", "please explain /plan\u200b"},
		{"please explain /review  ", "please explain /review\u200b  "},
		{"/plan\n/goal", "\u200b/plan\n/goal\u200b"},
		{"/usr/local/bin/go", "/usr/local/bin/go"},
		{"check https://example.com/plan", "check https://example.com/plan"},
		{"read /a/b/c now", "read /a/b/c now"},
		{"normal text without slashes", "normal text without slashes"},
	}
	for _, tc := range cases {
		if got := escapeAcpBoundarySlash(tc.in); got != tc.want {
			t.Errorf("escapeAcpBoundarySlash(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	orig := []map[string]any{{"type": "text", "text": "/plan"}}
	escaped := escapeAcpPromptBlocksForDefaultAgent(orig)
	if escaped[0]["text"] != "\u200b/plan" {
		t.Fatalf("expected escaped block text, got %#v", escaped[0]["text"])
	}
	if orig[0]["text"] != "/plan" {
		t.Fatalf("escapeAcpPromptBlocksForDefaultAgent must not mutate input slice in-place")
	}
}

func TestV24_HookDenialLoopBreakerAndActivityFilter(t *testing.T) {
	var cancelCount atomic.Int32
	mockEng := &v24MockCancelEngine{
		SharedAcpEngine: newSharedAcpEngine(),
		onCancel: func(sid string) {
			cancelCount.Add(1)
		},
	}
	s := NewAcpProjectSession("conv-hook-loop", "/tmp/work", "")
	s.Engine = mockEng
	s.SessionID = "sid-hook-loop"
	s.PromptInFlight = true
	var actNs atomic.Int64
	s.promptLastActivityNs = &actNs
	s.promptStart = time.Now().Add(-5 * time.Second)
	turn := newActiveTurnState(nil, func() {})
	s.activeTurn = turn

	// 1. Hook-denied and unauthorized native tool updates MUST NOT set firstChunk or advance activity.
	deniedUpd := func(callID, toolName string) map[string]any {
		return map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    callID,
			"title":         toolName,
			"status":        "failed",
			"rawOutput":     map[string]any{"error": "Denied by pre-tool hook: This built-in tool is disabled."},
		}
	}
	s.TouchPromptActivityForUpdateMap("tool_call_update", deniedUpd("c1", "read_file"))
	if !turn.firstChunk.IsZero() || actNs.Load() != 0 {
		t.Fatalf("hook-denied tool update must not touch firstChunk or activity clock (firstChunk=%v, actNs=%d)", turn.firstChunk, actNs.Load())
	}

	// Authorized MCP tool update DOES advance activity.
	authUpd := map[string]any{
		"sessionUpdate": "tool_call",
		"toolCallId":    "c-mcp",
		"title":         "mcp_ws-bridge_ws_Read_abc",
		"rawInput":      map[string]any{"file_path": "/tmp/a"},
	}
	s.TouchPromptActivityForUpdateMap("tool_call", authUpd)
	if turn.firstChunk.IsZero() || actNs.Load() == 0 {
		t.Fatalf("authorized MCP tool update must stamp firstChunk and advance activity")
	}

	// 2. Duplicate frames for the same callID count once; 4 distinct consecutive denials trip 502 breaker.
	s.recordReportedToolUpdate(deniedUpd("c1", "read_file"))
	s.recordReportedToolUpdate(deniedUpd("c1", "read_file")) // duplicate callID -> still count 1
	s.recordReportedToolUpdate(deniedUpd("c2", "write_file"))
	s.recordReportedToolUpdate(deniedUpd("c3", "run_command"))
	if turn.IsResolved() {
		t.Fatal("breaker must not trip before 4 distinct consecutive hook denials")
	}
	s.recordReportedToolUpdate(deniedUpd("c4", "edit_file"))
	if !turn.IsResolved() {
		t.Fatal("expected breaker to resolve/abort turn on 4th consecutive hook denial")
	}
	select {
	case err := <-turn.errChan:
		var se *SoftError
		if !errors.As(err, &se) || se.StatusCode != http.StatusBadGateway || se.ErrorType != "builtin_tool_loop_aborted" {
			t.Fatalf("expected 502 builtin_tool_loop_aborted SoftError, got %T (%v)", err, err)
		}
		if !isNonTransientOrFatalUpstreamErr(err) {
			t.Fatal("builtin_tool_loop_aborted must be classified as non-transient")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for hook denial loop breaker error")
	}
	deadline := time.Now().Add(time.Second)
	for cancelCount.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if cancelCount.Load() == 0 {
		t.Fatal("expected hook denial loop breaker to call CancelSession")
	}
}

func TestV24_SessionAgentModePersistenceAndSystemPromptOverrides(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "gateway.db")
	st := &StateStore{}
	st.Init(dbPath)
	defer st.Close()

	s := NewAcpProjectSession("conv-mode-persist", "/workspace/my-project", "User custom system instructions")
	s.SessionID = "sid-mode-1"
	s.SessionAgentMode = AgentModeDefault
	s.MessageCount = 2
	s.LastUsedAt = time.Now()
	s.CreatedAt = time.Now()
	if snap, ok := captureSessionSnapshot(s); ok {
		st.UpsertSessionSnapshot(snap)
	} else {
		t.Fatal("expected valid SessionSnapshot")
	}
	restored := st.RestoreSingleSession("conv-mode-persist")
	if restored == nil {
		t.Fatal("expected restored session")
	}
	if restored.SessionAgentMode != AgentModeDefault {
		t.Fatalf("restored SessionAgentMode = %q, want %q", restored.SessionAgentMode, AgentModeDefault)
	}

	// Verify buildAppendSystemPromptWithText in default mode injects semantic overrides AND real s.Cwd even when customSys != ""
	t.Setenv("AGY_ACP_AGENT_MODE", "default")
	appDefault := s.buildAppendSystemPromptWithText(nil, "User custom system instructions")
	if !strings.Contains(appDefault, "SESSION RUNTIME OVERRIDES") {
		t.Fatalf("default mode append prompt missing semantic overrides: %s", appDefault)
	}
	if !strings.Contains(appDefault, "/workspace/my-project") {
		t.Fatalf("default mode append prompt must inject real s.Cwd even when customSys != empty: %s", appDefault)
	}
	if !strings.Contains(appDefault, "No external workspace tools are attached; answer directly in text and invoke built-in `search_web` only when live web lookup is genuinely needed") {
		t.Fatalf("0-tool summary was not reconciled with defaultAgentSemanticOverrides:\n%s", appDefault)
	}

	// When customSys ALREADY contains s.Cwd (e.g. coding harness), it must still prepend the concise <user_information> override!
	appHarness := s.buildAppendSystemPromptWithText([]ToolDef{{Name: "Read", McpName: "ws_Read_1234", Parameters: map[string]any{}}}, "Primary working directory: /workspace/my-project\nCustom harness rules.")
	if !strings.Contains(appHarness, "Active workspace directory: /workspace/my-project (overrides any placeholder path shown in <user_information>).") {
		t.Fatalf("expected explicit <user_information> cwd override when customSys already contains s.Cwd:\n%s", appHarness)
	}
	if !strings.Contains(appHarness, "Primary working directory: /workspace/my-project") {
		t.Fatalf("expected original customSys cwd line preserved:\n%s", appHarness)
	}

	// Pure-API 0-tool request with custom persona and DefaultCwd must NOT inject synthetic DefaultCwd header.
	sPure := NewAcpProjectSession("conv-pure-persona", DefaultCwd, "You are a concise French translator. Reply in plain French only.")
	appPure := sPure.buildAppendSystemPromptWithText(nil, "You are a concise French translator. Reply in plain French only.")
	if strings.Contains(appPure, "Primary working directory:") || strings.Contains(appPure, "Active workspace directory:") {
		t.Fatalf("0-tool pure-API custom persona with DefaultCwd must NOT get synthetic cwd header:\n%s", appPure)
	}
	if !strings.Contains(appPure, "You are a concise French translator.") {
		t.Fatalf("expected custom persona preserved in [Workspace Context]:\n%s", appPure)
	}

	// buildTurnDirectivePromptTail must emit tool_choice=none constraint even when len(toolsCatalog) == 0.
	zeroToolNoneTail := buildTurnDirectivePromptTail(TurnPromptDirective{ToolChoice: TurnToolChoice{Mode: "none"}}, nil)
	if !strings.Contains(zeroToolNoneTail, "[Turn Constraint: tool_choice=none") {
		t.Fatalf("expected tool_choice=none directive even with 0 declared tools, got %q", zeroToolNoneTail)
	}

	t.Setenv("AGY_ACP_AGENT_MODE", "custom")
	appCustom := s.buildAppendSystemPromptWithText(nil, "User custom system instructions")
	if strings.Contains(appCustom, "SESSION RUNTIME OVERRIDES") {
		t.Fatalf("custom mode append prompt must NOT include default mode overrides")
	}
}

func TestV24_MediaRelayHookDeniedSelfHealAndEngineArgs(t *testing.T) {
	// 1. Media relay listener ignores PreToolUse hook-denied non-read_file updates without aborting,
	//    while still hard-blocking non-denied or in_progress non-read_file tool calls.
	l := newMediaRelaySessionListener(nil, "sid-m1", "/tmp/req", map[string]bool{}, nil, time.Now(), func() {})
	l.HandleSessionUpdate(map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "m1",
		"title":         "run_command",
		"kind":          "execute",
		"status":        "failed",
		"rawOutput":     map[string]any{"error": "Denied by pre-tool hook: Only read_file is enabled for reading the attached media files."},
	})
	if l.violated {
		t.Fatalf("hook-denied non-read_file update in ws-media must NOT trigger MEDIA_RELAY_UNEXPECTED_AUTO_ALLOW (reason=%s)", l.violationReason)
	}
	l.HandleSessionUpdate(map[string]any{
		"sessionUpdate": "tool_call_update",
		"toolCallId":    "m2",
		"title":         "run_command",
		"kind":          "execute",
		"status":        "in_progress",
	})
	if !l.violated {
		t.Fatal("in_progress non-read_file update MUST still trigger MEDIA_RELAY_UNEXPECTED_AUTO_ALLOW")
	}

	// 2. End-to-end engine launch args under FAKE_ACP_VERSION=1.5.19:
	//    auto -> custom (--agent ws-bridge / --agent ws-media), runtime override "default" -> Default Agent 1x + hooks.json,
	//    switching back to "custom" -> cleans hooks.json!
	t.Cleanup(func() {
		SetRuntimeAgentModeOverride("")
	})
	SetRuntimeAgentModeOverride("")
	origBin := PatchedAgyBin
	origPure := PureApiHome
	origCwd := DefaultCwd
	defer func() {
		PatchedAgyBin = origBin
		PureApiHome = origPure
		DefaultCwd = origCwd
	}()

	tmpDir := t.TempDir()
	argsLog := filepath.Join(tmpDir, "args.jsonl")
	PureApiHome = filepath.Join(tmpDir, "pure-api-home")
	DefaultCwd = tmpDir
	PatchedAgyBin = fakeAcpBin
	t.Setenv("AGY_ACP_BIN", fakeAcpBin)
	t.Setenv("AGY_PURE_API_HOME", PureApiHome)
	t.Setenv("FAKE_ACP_ARGS_LOG", argsLog)
	t.Setenv("AGY_ACP_AGENT_MODE", "auto")

	readArgsEntries := func() []struct {
		Agent                string   `json:"agent"`
		AppDataDir           string   `json:"appDataDir"`
		Args                 []string `json:"args"`
		HasProcessPerSession bool     `json:"hasProcessPerSession"`
	} {
		b, err := os.ReadFile(argsLog)
		if err != nil {
			t.Fatalf("read args log: %v", err)
		}
		var out []struct {
			Agent                string   `json:"agent"`
			AppDataDir           string   `json:"appDataDir"`
			Args                 []string `json:"args"`
			HasProcessPerSession bool     `json:"hasProcessPerSession"`
		}
		for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var e struct {
				Agent                string   `json:"agent"`
				AppDataDir           string   `json:"appDataDir"`
				Args                 []string `json:"args"`
				HasProcessPerSession bool     `json:"hasProcessPerSession"`
			}
			if err := json.Unmarshal([]byte(line), &e); err != nil {
				t.Fatalf("decode args log line: %v", err)
			}
			out = append(out, e)
		}
		return out
	}

	// Case A: 1.5.19 + auto -> Custom mode (--agent ws-bridge / --agent ws-media) by default; ws-imagegen keeps --agent ws-imagegen.
	t.Setenv("FAKE_ACP_VERSION", "1.5.19")
	mainEng := newSharedAcpEngine()
	if err := mainEng.EnsureStarted(); err != nil {
		t.Fatalf("mainEng 1.5.19 auto EnsureStarted: %v", err)
	}
	if mainEng.ActiveAgentMode() != AgentModeCustom {
		t.Fatalf("mainEng 1.5.19 auto ActiveAgentMode = %q, want custom", mainEng.ActiveAgentMode())
	}
	mainEng.StopEngine()

	mediaEng := newAuxiliaryAcpEngine(MediaRelayAgentName)
	if err := mediaEng.EnsureStarted(); err != nil {
		t.Fatalf("mediaEng 1.5.19 auto EnsureStarted: %v", err)
	}
	if mediaEng.ActiveAgentMode() != AgentModeCustom {
		t.Fatalf("mediaEng 1.5.19 auto ActiveAgentMode = %q, want custom", mediaEng.ActiveAgentMode())
	}
	mediaEng.StopEngine()

	imgEng := newAuxiliaryAcpEngine(ImageGenAgentName)
	if err := imgEng.EnsureStarted(); err != nil {
		t.Fatalf("imgEng 1.5.19 EnsureStarted: %v", err)
	}
	if imgEng.ActiveAgentMode() != AgentModeCustom {
		t.Fatalf("imgEng 1.5.19 ActiveAgentMode = %q, want custom", imgEng.ActiveAgentMode())
	}
	imgEng.StopEngine()

	entries := readArgsEntries()
	if len(entries) != 3 {
		t.Fatalf("expected 3 args log entries, got %d", len(entries))
	}
	if entries[0].Agent != McpBridgeName || !entries[0].HasProcessPerSession {
		t.Fatalf("1.5.19 auto main engine expected --agent ws-bridge + --process-per-session, got %+v", entries[0])
	}
	if entries[1].Agent != MediaRelayAgentName || entries[1].HasProcessPerSession || entries[1].AppDataDir != MediaRelayAppDataDirName {
		t.Fatalf("1.5.19 auto ws-media expected --agent ws-media + single-process, got %+v", entries[1])
	}
	if entries[2].Agent != ImageGenAgentName || entries[2].HasProcessPerSession {
		t.Fatalf("1.5.19 ws-imagegen expected --agent ws-imagegen + single-process, got %+v", entries[2])
	}
	if _, err := os.Stat(filepath.Join(PureApiHome, "config", "hooks.json")); !os.IsNotExist(err) {
		t.Fatalf("expected no main hooks.json in auto/custom mode")
	}

	// Case B: Runtime override -> Default Agent 1x for main & ws-media; ws-media drops --process-per-session; ws-imagegen keeps --agent ws-imagegen.
	SetRuntimeAgentModeOverride(AgentModeDefault)
	if err := mainEng.EnsureStarted(); err != nil {
		t.Fatalf("mainEng 1.5.19 default EnsureStarted: %v", err)
	}
	if mainEng.ActiveAgentMode() != AgentModeDefault {
		t.Fatalf("mainEng 1.5.19 default ActiveAgentMode = %q, want default", mainEng.ActiveAgentMode())
	}
	mainEng.StopEngine()

	if err := mediaEng.EnsureStarted(); err != nil {
		t.Fatalf("mediaEng 1.5.19 default EnsureStarted: %v", err)
	}
	if mediaEng.ActiveAgentMode() != AgentModeDefault {
		t.Fatalf("mediaEng 1.5.19 default ActiveAgentMode = %q, want default", mediaEng.ActiveAgentMode())
	}
	mediaEng.StopEngine()

	entries = readArgsEntries()
	if len(entries) != 5 {
		t.Fatalf("expected 5 args log entries, got %d", len(entries))
	}
	if entries[3].Agent != "" || !entries[3].HasProcessPerSession {
		t.Fatalf("1.5.19 default main engine expected default agent + --process-per-session, got %+v", entries[3])
	}
	if entries[4].Agent != "" || entries[4].HasProcessPerSession || entries[4].AppDataDir != MediaRelayAppDataDirName {
		t.Fatalf("1.5.19 default ws-media expected default agent + single-process, got %+v", entries[4])
	}
	if _, err := os.Stat(filepath.Join(PureApiHome, "config", "hooks.json")); err != nil {
		t.Fatalf("expected main hooks.json for default mode: %v", err)
	}
	if _, err := os.Stat(filepath.Join(PureApiHome, MediaRelayHomeSubdir, "config", "hooks.json")); err != nil {
		t.Fatalf("expected media hooks.json for default mode: %v", err)
	}

	// Case C: Switch back to custom mode -> cleans both main and media hooks.json!
	SetRuntimeAgentModeOverride(AgentModeCustom)
	if err := mainEng.EnsureStarted(); err != nil {
		t.Fatalf("mainEng 1.5.19 custom EnsureStarted: %v", err)
	}
	if mainEng.ActiveAgentMode() != AgentModeCustom {
		t.Fatalf("mainEng 1.5.19 custom ActiveAgentMode = %q, want custom", mainEng.ActiveAgentMode())
	}
	mainEng.StopEngine()

	if err := mediaEng.EnsureStarted(); err != nil {
		t.Fatalf("mediaEng 1.5.19 custom EnsureStarted: %v", err)
	}
	mediaEng.StopEngine()

	if _, err := os.Stat(filepath.Join(PureApiHome, "config", "hooks.json")); !os.IsNotExist(err) {
		t.Fatalf("expected main hooks.json removed after switching back to custom mode")
	}
	if _, err := os.Stat(filepath.Join(PureApiHome, MediaRelayHomeSubdir, "config", "hooks.json")); !os.IsNotExist(err) {
		t.Fatalf("expected media hooks.json removed after switching back to custom mode")
	}
}

func TestV24_AtomicWriterSymlinkGuardsSettingsRepairAndFailClosedSandbox(t *testing.T) {
	prevDB := GatewayStateDB
	t.Cleanup(func() {
		SetRuntimeAgentModeOverride("")
		GlobalEngine.StopEngine()
		initConfig()
		InitGlobalStore(prevDB)
	})
	SetRuntimeAgentModeOverride("")
	tmp := t.TempDir()
	logPath := filepath.Join(tmp, "gateway.log")
	t.Setenv("AGY_GW_LOG", logPath)
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "state.db"))
	initConfig()

	// 1. resolveAgentModeForVersion matrix (auto -> custom on all versions)
	for _, tc := range []struct {
		cfg  string
		ver  string
		want string
	}{
		{"auto", "1.5.16", AgentModeCustom},
		{"auto", "1.5.17", AgentModeCustom},
		{"auto", "1.5.19", AgentModeCustom},
		{"auto", "1.5.20", AgentModeCustom},
		{"auto", "", AgentModeCustom},
		{"custom", "1.5.19", AgentModeCustom},
		{"default", "1.5.16", AgentModeDefault},
		{"default", "1.5.20", AgentModeDefault},
	} {
		if got := resolveAgentModeForVersion(tc.cfg, tc.ver); got != tc.want {
			t.Fatalf("resolveAgentModeForVersion(%q, %q) = %q, want %q", tc.cfg, tc.ver, got, tc.want)
		}
	}

	// 2. writeAtomicFileWithPerm: regular 0600, rejects symlink when !allowReplaceSymlink, replaces when allowed
	targetFile := filepath.Join(tmp, "real-target.json")
	if err := os.WriteFile(targetFile, []byte(`{"untouched":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	symFile := filepath.Join(tmp, "sym-file.json")
	if err := os.Symlink(targetFile, symFile); err != nil {
		t.Fatal(err)
	}
	if err := writeAtomicFileWithPerm(symFile, []byte(`{"clobbered":true}`), 0600, false); err == nil {
		t.Fatal("expected writeAtomicFileWithPerm(..., false) to reject symlink")
	}
	if b, _ := os.ReadFile(targetFile); string(b) != `{"untouched":true}` {
		t.Fatalf("symlink target modified despite allowReplaceSymlink=false: %s", string(b))
	}
	if err := writeAtomicFileWithPerm(symFile, []byte(`{"replaced":true}`), 0600, true); err != nil {
		t.Fatalf("expected writeAtomicFileWithPerm(..., true) to replace symlink: %v", err)
	}
	if fi, err := os.Lstat(symFile); err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm() != 0600 {
		t.Fatalf("expected regular 0600 file after replacing symlink, got fi=%v err=%v", fi, err)
	}
	if b, _ := os.ReadFile(targetFile); string(b) != `{"untouched":true}` {
		t.Fatalf("symlink target modified when replacing symlink: %s", string(b))
	}

	// 3. AccountManager.saveToDiskLocked refuses to clobber symlinked accounts.json
	symAccPath := filepath.Join(tmp, "sym-accounts.json")
	if err := os.Symlink(targetFile, symAccPath); err != nil {
		t.Fatal(err)
	}
	amSym := &AccountManager{filePath: symAccPath, baseDataDir: tmp}
	if err := amSym.saveToDiskLocked(); err == nil {
		t.Fatal("expected saveToDiskLocked to reject symlinked accounts.json")
	}

	// 4. syncDefaultAgentHooksFile symlink guards on geminiDir, config, and hooks.json
	symGem := filepath.Join(tmp, "sym-gemini")
	realGemTarget := filepath.Join(tmp, "real-gem-target")
	_ = os.MkdirAll(realGemTarget, 0700)
	_ = os.Symlink(realGemTarget, symGem)
	if err := syncDefaultAgentHooksFile(symGem, true, false); err == nil {
		t.Fatal("expected error when geminiDir is a symlink")
	}

	gem2 := filepath.Join(tmp, "gem-sym-config")
	_ = os.MkdirAll(gem2, 0700)
	_ = os.Symlink(realGemTarget, filepath.Join(gem2, "config"))
	if err := syncDefaultAgentHooksFile(gem2, true, false); err == nil {
		t.Fatal("expected error when config dir is a symlink")
	}

	gem3 := filepath.Join(tmp, "gem-sym-hooks")
	_ = os.MkdirAll(filepath.Join(gem3, "config"), 0700)
	_ = os.Symlink(targetFile, filepath.Join(gem3, "config", "hooks.json"))
	if err := syncDefaultAgentHooksFile(gem3, true, false); err == nil {
		t.Fatal("expected error when hooks.json is a symlink")
	}
	if err := syncDefaultAgentHooksFile(gem3, false, false); err != nil {
		t.Fatalf("syncDefaultAgentHooksFile(false) on symlink hooks.json returned err: %v", err)
	}
	if fi, err := os.Lstat(filepath.Join(gem3, "config", "hooks.json")); err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatal("syncDefaultAgentHooksFile(false) must leave user symlink hooks.json intact")
	}

	// 5. syncDefaultAgentStrictSettingsChecked: UTF-8 BOM + >53-bit preservation + corrupt backup once
	appDir := filepath.Join(tmp, "strict-app")
	_ = os.MkdirAll(appDir, 0700)
	settingsPath := filepath.Join(appDir, "settings.json")
	bomWithBigInt := "\xef\xbb\xbf{\"projectNumber\":9007199254740993,\"toolPermission\":\"auto\"}\n"
	if err := os.WriteFile(settingsPath, []byte(bomWithBigInt), 0644); err != nil {
		t.Fatal(err)
	}
	if err := syncDefaultAgentStrictSettingsChecked(appDir, true); err != nil {
		t.Fatalf("syncDefaultAgentStrictSettingsChecked(BOM+bigint): %v", err)
	}
	repaired1, err := os.ReadFile(settingsPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(string(repaired1), "\xef\xbb\xbf") {
		t.Fatal("expected UTF-8 BOM stripped from settings.json")
	}
	if !strings.Contains(string(repaired1), "9007199254740993") || !strings.Contains(string(repaired1), `"toolPermission": "strict"`) {
		t.Fatalf("expected >53-bit number preserved and strict settings written, got:\n%s", string(repaired1))
	}

	// Corrupt settings.json -> backed up once to settings.json.corrupt.bak + SETTINGS_JSON_REPAIRED logged
	if err := os.WriteFile(settingsPath, []byte("{corrupt-first"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := syncDefaultAgentStrictSettingsChecked(appDir, true); err != nil {
		t.Fatalf("syncDefaultAgentStrictSettingsChecked(corrupt-1): %v", err)
	}
	bakBytes, err := os.ReadFile(settingsPath + ".corrupt.bak")
	if err != nil || string(bakBytes) != "{corrupt-first" {
		t.Fatalf("expected settings.json.corrupt.bak == '{corrupt-first', got %q (err=%v)", string(bakBytes), err)
	}
	// Second non-object corruption must NOT overwrite the first .corrupt.bak
	if err := os.WriteFile(settingsPath, []byte(`["non-object-array"]`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := syncDefaultAgentStrictSettingsChecked(appDir, true); err != nil {
		t.Fatalf("syncDefaultAgentStrictSettingsChecked(corrupt-2): %v", err)
	}
	bakBytesAfter, _ := os.ReadFile(settingsPath + ".corrupt.bak")
	if string(bakBytesAfter) != "{corrupt-first" {
		t.Fatalf("expected .corrupt.bak backed up once without overwrite, got %q", string(bakBytesAfter))
	}
	gwLogBytes, _ := os.ReadFile(logPath)
	if !strings.Contains(string(gwLogBytes), "SETTINGS_JSON_REPAIRED") {
		t.Fatalf("expected SETTINGS_JSON_REPAIRED event in gateway.log, got %s", string(gwLogBytes))
	}

	// 6. Fail-closed SharedAcpEngine.EnsureStarted when Default Agent sandbox verification fails
	unhookedPure := filepath.Join(tmp, "unhooked-pure")
	_ = os.MkdirAll(filepath.Join(unhookedPure, "config"), 0700)
	_ = os.MkdirAll(filepath.Join(unhookedPure, DefaultAppDataDirName), 0700)
	// Plant a symlink at hooks.json so syncDefaultAgentHooksFile refuses to clobber and verifyDefaultAgentSandboxReady fails closed
	_ = os.Symlink(targetFile, filepath.Join(unhookedPure, "config", "hooks.json"))

	argsLog := filepath.Join(tmp, "should_never_start.jsonl")
	t.Setenv("AGY_PURE_API_HOME", unhookedPure)
	t.Setenv("AGY_ACP_BIN", fakeAcpBin)
	t.Setenv("AGY_ACP_AGENT_MODE", "default")
	t.Setenv("FAKE_ACP_VERSION", "1.5.19")
	t.Setenv("FAKE_ACP_ARGS_LOG", argsLog)
	initConfig()

	if vErr := verifyDefaultAgentSandboxReady(unhookedPure); vErr == nil {
		t.Fatal("expected verifyDefaultAgentSandboxReady to fail when hooks.json is a symlink")
	}
	eng := newSharedAcpEngine()
	defer eng.StopEngine()
	if sErr := eng.EnsureStarted(); sErr == nil {
		t.Fatal("expected EnsureStarted to fail closed when Default Agent hooks.json is a symlink")
	}
	if _, statErr := os.Stat(argsLog); !os.IsNotExist(statErr) {
		t.Fatal("CRITICAL: agy acp was launched despite failed Default Agent sandbox verification!")
	}
}

func TestV24_ImportOAuthTokenValidationSymlinkGuardAndRollback(t *testing.T) {
	prevDB := GatewayStateDB
	t.Cleanup(func() {
		initConfig()
		InitGlobalStore(prevDB)
	})
	tmp := t.TempDir()
	t.Setenv("AGY_PURE_API_HOME", filepath.Join(tmp, "pure"))
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "state.db"))
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "accounts.json"))
	t.Setenv("AGY_ACP_BIN", filepath.Join(tmp, "nonexistent-agy-bin"))
	initConfig()

	am := NewAccountManager()
	_, err := am.UpsertAccount(AccountProfile{
		ID:      "oauth-test",
		Label:   "OAuth Test",
		Enabled: false,
	})
	if err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	// 1. Reject malformed / empty / non-object / missing-token inputs WITHOUT leaking secret bytes in errors
	secretProbe := "ya29.SUPER_SECRET_RAW_LEAK_CANARY_998877"
	invalidInputs := []string{
		"",
		"   ",
		"not-json-" + secretProbe,
		`["` + secretProbe + `"]`,
		`{"unrelated":"` + secretProbe + `"}`,
		`{"access_token":"   "}`,
		`{"token":{"access_token":""}}`,
		`{"access_token":"` + secretProbe + `"} trailing-junk`,
	}
	for i, bad := range invalidInputs {
		_, _, impErr := am.ImportOAuthToken("oauth-test", bad)
		if impErr == nil {
			t.Fatalf("case %d: expected ImportOAuthToken to reject invalid input", i)
		}
		if strings.Contains(impErr.Error(), secretProbe) || strings.Contains(impErr.Error(), "ya29.") {
			t.Fatalf("case %d: ImportOAuthToken leaked token bytes in error: %v", i, impErr)
		}
	}
	if am.HasOAuthToken("oauth-test") {
		t.Fatal("HasOAuthToken must remain false after rejected imports")
	}

	// 2. Accept UTF-8 BOM + official nested {"token":{"access_token":...}} with >53-bit expiry
	officialTok := "\xef\xbb\xbf  {\"token\":{\"access_token\":\"ya29.valid_official_token_123456\",\"refresh_token\":\"1//valid_ref\",\"expiry_unix\":9007199254740993}}  \n"
	if _, _, err := am.ImportOAuthToken("oauth-test", officialTok); err != nil {
		t.Fatalf("expected official nested token JSON to succeed: %v", err)
	}
	if !am.HasOAuthToken("oauth-test") {
		t.Fatal("expected HasOAuthToken=true after valid import")
	}
	tokPath := am.AccountTokenPath("oauth-test")
	saved1, err := os.ReadFile(tokPath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(string(saved1), "\xef\xbb\xbf") || !strings.Contains(string(saved1), "9007199254740993") {
		t.Fatalf("expected BOM stripped and >53-bit integer preserved, got %q", string(saved1))
	}
	if _, bErr := os.Stat(tokPath + ".oauth-bak"); !os.IsNotExist(bErr) {
		t.Fatal("expected .oauth-bak removed after successful import")
	}

	// 3. Accept flat OAuth JSON (dashboard_federation_test.go compatibility) and preserve previous token on invalid re-import
	if _, _, err := am.ImportOAuthToken("oauth-test", `{bad-reimport}`); err == nil {
		t.Fatal("expected invalid re-import to fail")
	}
	afterBad, _ := os.ReadFile(tokPath)
	if string(afterBad) != string(saved1) {
		t.Fatal("existing token file must remain untouched when pre-stop JSON validation fails")
	}
	flatTok := `{"access_token":"ya29.flat_token_value_1234567890"}`
	if _, _, err := am.ImportOAuthToken("oauth-test", flatTok); err != nil {
		t.Fatalf("expected flat OAuth JSON to succeed: %v", err)
	}
	if _, bErr := os.Stat(tokPath + ".oauth-bak"); !os.IsNotExist(bErr) {
		t.Fatal("expected .oauth-bak cleaned up after second valid import")
	}

	// 4. C2 symlink guard: symlinked tokPath must be rejected without clobbering target
	_ = os.Remove(tokPath)
	extTarget := filepath.Join(tmp, "external-user-token")
	_ = os.WriteFile(extTarget, []byte(`{"access_token":"ya29.do_not_touch_user_token"}`), 0600)
	if err := os.Symlink(extTarget, tokPath); err != nil {
		t.Fatal(err)
	}
	if _, _, err := am.ImportOAuthToken("oauth-test", `{"access_token":"ya29.attacker_overwrite_attempt"}`); err == nil {
		t.Fatal("expected ImportOAuthToken to reject symlinked tokPath")
	}
	afterExt, _ := os.ReadFile(extTarget)
	if !strings.Contains(string(afterExt), "do_not_touch_user_token") {
		t.Fatalf("C2 VIOLATION: symlinked tokPath target was overwritten: %s", string(afterExt))
	}
}

func TestV24_MediaRelayStructuredOutputAndDefaultAgentGuards(t *testing.T) {
	prevDB := GatewayStateDB
	tmp := t.TempDir()
	pureHome := filepath.Join(tmp, "pure-home")
	cliDir := filepath.Join(pureHome, DefaultAppDataDirName)
	if err := os.MkdirAll(filepath.Join(cliDir, "cache"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cliDir, "antigravity-oauth-token"), []byte("dummy-test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cliDir, "installation_id"), []byte("inst-test-01"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cliDir, "cache", "antigravity-keyring-unavailable"), []byte("1"), 0600); err != nil {
		t.Fatal(err)
	}
	recDir := filepath.Join(tmp, "acp-rec")
	t.Setenv("AGY_ACP_BIN", fakeAcpBin)
	t.Setenv("AGY_PURE_API_HOME", pureHome)
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "state.db"))
	t.Setenv("AGY_GW_LOG", filepath.Join(tmp, "gw.log"))
	t.Setenv("AGY_ACP_RECORD", recDir)
	t.Setenv("AGY_TOS_TRIPPED_FILE", filepath.Join(tmp, "tos-tripped"))
	t.Setenv("AGY_MEDIA_RELAY", "1")
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "accounts.json"))
	t.Setenv("FAKE_ACP_VERSION", "1.5.20")
	t.Setenv("AGY_ACP_AGENT_MODE", "default")
	SetRuntimeAgentModeOverride("")
	initConfig()
	StopMediaRelayEngine()

	gs := NewGatewayServer()
	t.Cleanup(func() {
		SetRuntimeAgentModeOverride("")
		gs.Close()
		StopMediaRelayEngine()
		GlobalEngine.StopEngine()
		mh := filepath.Join(pureHome, MediaRelayHomeSubdir)
		for _, sub := range []string{"w", "empty-home", "empty-cwd", "tmp"} {
			_ = os.Chmod(filepath.Join(mh, sub), 0700)
		}
		initConfig()
		InitGlobalStore(prevDB)
	})

	sel := ResolveRequestedModel("gemini-4-hydrogen", nil)
	att := stagedMediaAttachment{
		mimeType: "audio/wav",
		rawBytes: []byte("RIFF\x24\x00\x00\x00WAVEfmt "),
	}
	body := map[string]any{
		"response_format": map[string]any{
			"type": "json_schema",
			"json_schema": map[string]any{
				"name": "ClipSummary",
				"schema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"summary": map[string]any{"type": "string"},
					},
					"required": []any{"summary"},
				},
			},
		},
	}
	msgs := []map[string]any{
		{"role": "user", "content": "/plan"},
	}

	res, err := gs.RunMediaRelayTurn(context.Background(), nil, body, msgs, "Caller JSON extractor persona.", sel, []stagedMediaAttachment{att}, nil)
	if err != nil {
		t.Fatalf("RunMediaRelayTurn failed: %v", err)
	}
	if !strings.Contains(res.Text, "MEDIA_OK") {
		t.Fatalf("unexpected ws-media reply: %q", res.Text)
	}

	recBytes, err := os.ReadFile(filepath.Join(recDir, "acp-traffic.ndjson"))
	if err != nil {
		t.Fatalf("read acp-traffic.ndjson: %v", err)
	}
	var outLines strings.Builder
	for _, rawLine := range strings.Split(strings.TrimSpace(string(recBytes)), "\n") {
		var row struct {
			Dir  string `json:"dir"`
			Line string `json:"line"`
		}
		if json.Unmarshal([]byte(rawLine), &row) == nil && row.Dir == "out" {
			outLines.WriteString(row.Line)
			outLines.WriteByte('\n')
		}
	}
	recStr := outLines.String()
	for _, wantNew := range []string{"SKILL.md", "brain/", "conversation://", "Caller JSON extractor persona."} {
		if !strings.Contains(recStr, wantNew) {
			t.Fatalf("expected %q in ws-media session/new append prompt, got traffic:\n%s", wantNew, recStr)
		}
	}
	if !strings.Contains(recStr, "[Structured Output Requirement: Respond ONLY with valid raw JSON") || !strings.Contains(recStr, `strictly conforming to this JSON Schema: {\"properties\":`) {
		t.Fatalf("expected structured output schema instruction forwarded into ws-media session/prompt, got:\n%s", recStr)
	}
	if !strings.Contains(recStr, `​/plan`) && !strings.Contains(recStr, "​/plan") {
		t.Fatalf("expected Default Agent slash escaping applied AFTER structured output append, got:\n%s", recStr)
	}
}

type v24Rpc32002Engine struct {
	mu               sync.Mutex
	gen              uint64
	alive            bool
	listeners        map[string]acp.SessionListener
	rpcLog           []string
	promptBySid      map[string]string
	nextSeq          int
	failResume       map[string]error
	failLoad         map[string]error
	failSetCfg       map[string]error
	failPromptOnce   map[string]error
	failCloseSession map[string]error
}

func newV24Rpc32002Engine() *v24Rpc32002Engine {
	return &v24Rpc32002Engine{
		gen:              1,
		alive:            true,
		listeners:        make(map[string]acp.SessionListener),
		promptBySid:      make(map[string]string),
		failResume:       make(map[string]error),
		failLoad:         make(map[string]error),
		failSetCfg:       make(map[string]error),
		failPromptOnce:   make(map[string]error),
		failCloseSession: make(map[string]error),
	}
}

func (e *v24Rpc32002Engine) EnsureStarted() error { return nil }
func (e *v24Rpc32002Engine) StopEngine()          {}
func (e *v24Rpc32002Engine) IsAlive() bool        { return e.alive }
func (e *v24Rpc32002Engine) IsBooting() bool      { return false }
func (e *v24Rpc32002Engine) CurrentGen() uint64   { return e.gen }
func (e *v24Rpc32002Engine) Capabilities() acp.Capabilities {
	return acp.Capabilities{Resume: true, Load: true, McpHTTP: true}
}
func (e *v24Rpc32002Engine) RegisterListener(sid string, l acp.SessionListener) {
	e.mu.Lock()
	e.listeners[sid] = l
	gen := e.gen
	e.mu.Unlock()
	if l != nil {
		l.SetEngineGen(gen)
	}
}
func (e *v24Rpc32002Engine) UnregisterSession(sid string) {
	e.mu.Lock()
	delete(e.listeners, sid)
	e.mu.Unlock()
}
func (e *v24Rpc32002Engine) CloseSession(sid string) error {
	e.mu.Lock()
	err := e.failCloseSession[sid]
	delete(e.listeners, sid)
	e.mu.Unlock()
	if isBenignCloseSessionErr(err) {
		return nil
	}
	return err
}
func (e *v24Rpc32002Engine) CancelSession(string)               {}
func (e *v24Rpc32002Engine) EnqueueControlReply(map[string]any) {}
func (e *v24Rpc32002Engine) BinaryInfo() map[string]any         { return map[string]any{} }

func (e *v24Rpc32002Engine) RPC(method string, params any, _ time.Duration) (json.RawMessage, error) {
	p, _ := params.(map[string]any)
	sid, _ := p["sessionId"].(string)
	e.mu.Lock()
	e.rpcLog = append(e.rpcLog, method+":"+sid)
	switch method {
	case "session/new":
		e.nextSeq++
		newSid := fmt.Sprintf("00000000-0000-4000-8000-%012d", 3200200+e.nextSeq)
		e.mu.Unlock()
		return json.Marshal(map[string]any{"sessionId": newSid})
	case "session/resume":
		if err := e.failResume[sid]; err != nil {
			e.mu.Unlock()
			return nil, err
		}
		e.mu.Unlock()
		return json.Marshal(map[string]any{"sessionId": sid})
	case "session/load":
		if err := e.failLoad[sid]; err != nil {
			e.mu.Unlock()
			return nil, err
		}
		e.mu.Unlock()
		return json.Marshal(map[string]any{"sessionId": sid})
	case "session/set_config_option":
		if err := e.failSetCfg[sid]; err != nil {
			e.mu.Unlock()
			return nil, err
		}
		cfgID, _ := p["configId"].(string)
		e.mu.Unlock()
		return json.Marshal(map[string]any{
			"configOptions": []map[string]any{
				{"id": cfgID, "currentValue": p["value"]},
			},
		})
	case "session/prompt":
		if err := e.failPromptOnce[sid]; err != nil {
			e.mu.Unlock()
			return nil, err
		}
		var sb strings.Builder
		if blocks, ok := p["prompt"].([]map[string]any); ok {
			for _, b := range blocks {
				if t, _ := b["text"].(string); t != "" {
					sb.WriteString(t)
					sb.WriteByte('\n')
				} else if resMap, okR := b["resource"].(map[string]any); okR {
					if rt, _ := resMap["text"].(string); rt != "" {
						sb.WriteString(rt)
						sb.WriteByte('\n')
					}
				}
			}
		}
		e.promptBySid[sid] = sb.String()
		l := e.listeners[sid]
		e.mu.Unlock()
		if l != nil {
			l.HandleSessionUpdate(map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": "OK:" + sid},
			})
		}
		return json.Marshal(map[string]any{"stopReason": "end_turn"})
	default:
		e.mu.Unlock()
		return json.Marshal(map[string]any{})
	}
}

func (e *v24Rpc32002Engine) RPCWithSplitActivity(ctx context.Context, method string, params any, maxDuration time.Duration, _ *atomic.Int64, _ time.Time, _ func() promptIdlePhase) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return e.RPC(method, params, maxDuration)
}

func (e *v24Rpc32002Engine) countMethod(prefix string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, entry := range e.rpcLog {
		if strings.HasPrefix(entry, prefix) {
			n++
		}
	}
	return n
}

func (e *v24Rpc32002Engine) promptFor(sid string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.promptBySid[sid]
}

func TestV24_Agy1520Rpc32002SessionNotFoundRollover(t *testing.T) {
	prevDB := GatewayStateDB
	t.Cleanup(func() {
		initConfig()
		InitGlobalStore(prevDB)
	})
	tmp := t.TempDir()
	logPath := filepath.Join(tmp, "rpc32002.log")
	t.Setenv("AGY_GW_LOG", logPath)
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "rpc32002.db"))
	initConfig()

	rpc32002 := &acpRPCError{Raw: `{"code":-32002,"message":"Invalid session identifier"}`}
	rpcResNotFound := &acpRPCError{Raw: `{"code":-32603,"message":"Resource not found: session"}`}
	rpc32602 := &acpRPCError{Raw: `{"code":-32602,"message":"Invalid params: unknown model"}`}

	if !isSessionNotFoundRPCError(rpc32002) || !isSessionNotFoundRPCError(rpcResNotFound) {
		t.Fatal("expected -32002 and 'Resource not found' classified as session-not-found")
	}
	if isSessionNotFoundRPCError(rpc32602) {
		t.Fatal("genuine -32602 model error must NOT be classified as session-not-found")
	}
	if !isBenignCloseSessionErr(rpc32002) {
		t.Fatal("expected -32002 with arbitrary message treated as benign in isBenignCloseSessionErr")
	}
	if !isNonTransientOrFatalUpstreamErr(rpc32002) || isRetryableAcpRpcError(rpc32002) {
		t.Fatal("expected -32002 classified as non-transient so executePromptOrParkWithRetry never retries dead session in-place")
	}

	selFlash := ResolveRequestedModel("gemini-4-hydrogen", nil)
	selCarbon := ResolveRequestedModel("gemini-4-carbon", nil)

	// 1. Hibernated session/resume -32002: skips session/load, opens fresh session, replays full history,
	//    preserves monotonic SessionReuses >= 1, and records mode == "compaction_rollover" (not "sticky_delta").
	eng := newV24Rpc32002Engine()
	eng.failCloseSession["dead-close-sid"] = rpc32002
	if err := eng.CloseSession("dead-close-sid"); err != nil {
		t.Fatalf("expected benign CloseSession on -32002, got %v", err)
	}

	s := NewAcpProjectSession("conv:v24-32002", tmp, "System instructions")
	s.Engine = eng
	s.Store = &StateStore{}

	// Turn 1 + Turn 2 warm -> establishes SessionReuses == 1 and MessageCount == 4.
	msgs1 := []map[string]any{{"role": "user", "content": "Turn 1 alphaunique"}}
	r1, err := s.RunTurn(context.Background(), msgs1, nil, "low", nil, &selFlash)
	if err != nil {
		t.Fatalf("Turn 1 failed: %v", err)
	}
	sid1 := r1.SessionID
	msgs2 := []map[string]any{
		{"role": "user", "content": "Turn 1 alphaunique"},
		{"role": "assistant", "content": r1.Text},
		{"role": "user", "content": "Turn 2 betaunique"},
	}
	r2, err := s.RunTurn(context.Background(), msgs2, nil, "low", nil, &selFlash)
	if err != nil {
		t.Fatalf("Turn 2 failed: %v", err)
	}
	if s.SessionReuses != 1 || r2.Mode != "sticky_delta" {
		t.Fatalf("expected SessionReuses=1 and sticky_delta on Turn 2, got reuses=%d mode=%q", s.SessionReuses, r2.Mode)
	}

	// Hibernate sid1, then make session/resume fail with -32002.
	if !s.HibernateWorker("idle_test", false) {
		t.Fatal("expected HibernateWorker to succeed")
	}
	eng.mu.Lock()
	eng.failResume[sid1] = rpc32002
	eng.mu.Unlock()

	msgs3 := append(append([]map[string]any(nil), msgs2...),
		map[string]any{"role": "assistant", "content": r2.Text},
		map[string]any{"role": "user", "content": "Turn 3 gammaunique"},
	)
	r3, err := s.RunTurn(context.Background(), msgs3, nil, "low", nil, &selFlash)
	if err != nil {
		t.Fatalf("Turn 3 hibernated -32002 rollover failed: %v", err)
	}
	if gotLoad := eng.countMethod("session/load:"); gotLoad != 0 {
		t.Fatalf("expected session/load skipped on -32002, got %d calls", gotLoad)
	}
	if r3.SessionID == sid1 || r3.Mode != "compaction_rollover" {
		t.Fatalf("expected fresh SessionID and mode=compaction_rollover, got sid=%q (old=%q) mode=%q", r3.SessionID, sid1, r3.Mode)
	}
	if s.SessionReuses < 1 || s.CompactionRollovers != 1 {
		t.Fatalf("expected monotonic SessionReuses>=1 and CompactionRollovers=1, got reuses=%d rollovers=%d", s.SessionReuses, s.CompactionRollovers)
	}
	if p3 := eng.promptFor(r3.SessionID); !strings.Contains(p3, "alphaunique") || !strings.Contains(p3, "gammaunique") {
		t.Fatalf("expected full history replayed onto fresh session %s, got prompt:\n%s", r3.SessionID, p3)
	}

	// 2. Hibernated wake where session/resume succeeds, then set_config_option returns -32002 (vs -32602):
	//    -32602 preserves HibernatedSessionID (R5-BUG-07), whereas -32002 clears it and rolls over!
	sid2 := r3.SessionID
	if !s.HibernateWorker("idle_test_2", false) {
		t.Fatal("expected second HibernateWorker to succeed")
	}
	eng.mu.Lock()
	eng.failSetCfg[sid2] = rpc32602
	eng.mu.Unlock()
	msgs4 := append(append([]map[string]any(nil), msgs3...),
		map[string]any{"role": "assistant", "content": r3.Text},
		map[string]any{"role": "user", "content": "Turn 4 deltaunique"},
	)
	if _, err32602 := s.RunTurn(context.Background(), msgs4, nil, "low", nil, &selFlash); err32602 == nil {
		t.Fatal("expected genuine -32602 during set_config_option to return error")
	}
	if s.HibernatedSessionID != sid2 {
		t.Fatalf("R5-BUG-07 regression: genuine -32602 must preserve HibernatedSessionID=%q, got %q", sid2, s.HibernatedSessionID)
	}

	// Now switch sid2 set_config_option failure to -32002 -> must roll over to a fresh session cleanly!
	eng.mu.Lock()
	eng.failSetCfg[sid2] = rpc32002
	eng.mu.Unlock()
	r4, err := s.RunTurn(context.Background(), msgs4, nil, "low", nil, &selFlash)
	if err != nil {
		t.Fatalf("Turn 4 set_config_option -32002 rollover failed: %v", err)
	}
	if r4.SessionID == sid2 || s.HibernatedSessionID != "" || r4.Mode != "compaction_rollover" {
		t.Fatalf("expected fresh session and cleared HibernatedSessionID after set_config_option -32002, got sid=%q hib=%q mode=%q",
			r4.SessionID, s.HibernatedSessionID, r4.Mode)
	}
	if p4 := eng.promptFor(r4.SessionID); !strings.Contains(p4, "alphaunique") || !strings.Contains(p4, "deltaunique") {
		t.Fatalf("expected full history replayed on Turn 4 fresh session, got:\n%s", p4)
	}

	// 3. Warm session applyModelSelection (model switch to Carbon) hits -32002 -> transparent rollover!
	sid3 := r4.SessionID
	eng.mu.Lock()
	eng.failSetCfg[sid3] = rpc32002
	eng.mu.Unlock()
	msgs5 := append(append([]map[string]any(nil), msgs4...),
		map[string]any{"role": "assistant", "content": r4.Text},
		map[string]any{"role": "user", "content": "Turn 5 epsilonunique"},
	)
	r5, err := s.RunTurn(context.Background(), msgs5, nil, "high", nil, &selCarbon)
	if err != nil {
		t.Fatalf("Turn 5 warm applyModelSelection -32002 rollover failed: %v", err)
	}
	if r5.SessionID == sid3 || s.ModelID != "gemini-4-carbon" || r5.Mode != "compaction_rollover" {
		t.Fatalf("expected fresh Carbon session after warm applyModelSelection -32002, got sid=%q model=%q mode=%q",
			r5.SessionID, s.ModelID, r5.Mode)
	}
	if p5 := eng.promptFor(r5.SessionID); !strings.Contains(p5, "alphaunique") || !strings.Contains(p5, "epsilonunique") {
		t.Fatalf("expected full history replayed after warm applyModelSelection -32002, got:\n%s", p5)
	}

	// 4. Warm session executePromptOrParkWithRetry (unchanged model/tier -> 0 pre-prompt RPCs) hits -32002 pre-delta:
	//    0 in-place retries on dead sid4, transparent openFreshSession + full history replay, logs WARM_SESSION_NOT_FOUND_ROLLOVER.
	sid4 := r5.SessionID
	promptsOnSid4Before := eng.countMethod("session/prompt:" + sid4)
	eng.mu.Lock()
	eng.failPromptOnce[sid4] = rpc32002
	eng.mu.Unlock()
	msgs6 := append(append([]map[string]any(nil), msgs5...),
		map[string]any{"role": "assistant", "content": r5.Text},
		map[string]any{"role": "user", "content": "Turn 6 zetaunique"},
	)
	r6, err := s.RunTurn(context.Background(), msgs6, nil, "high", nil, &selCarbon)
	if err != nil {
		t.Fatalf("Turn 6 warm session/prompt -32002 pre-delta rollover failed: %v", err)
	}
	if gotDeadPrompts := eng.countMethod("session/prompt:"+sid4) - promptsOnSid4Before; gotDeadPrompts != 1 {
		t.Fatalf("expected dead warm session %s prompted at most once on Turn 6 (no in-place retry), got %d", sid4, gotDeadPrompts)
	}
	if r6.SessionID == sid4 || r6.Mode != "compaction_rollover" {
		t.Fatalf("expected fresh session and compaction_rollover on Turn 6, got sid=%q mode=%q", r6.SessionID, r6.Mode)
	}
	if p6 := eng.promptFor(r6.SessionID); !strings.Contains(p6, "alphaunique") || !strings.Contains(p6, "zetaunique") {
		t.Fatalf("expected full history replayed on Turn 6 fresh session, got:\n%s", p6)
	}

	logBytes, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read gateway log: %v", err)
	}
	logText := string(logBytes)
	for _, wantLog := range []string{"[HIBERNATED_RESUME_ROLLOVER]", "[WARM_SESSION_NOT_FOUND_ROLLOVER]"} {
		if !strings.Contains(logText, wantLog) {
			t.Fatalf("expected %s in gateway log, got:\n%s", wantLog, logText)
		}
	}
}

type v244StubSessionListener struct{}

func (v244StubSessionListener) HandleSessionUpdate(map[string]any)                                  {}
func (v244StubSessionListener) HandlePermissionRequest(any, []acp.PermissionOption, map[string]any) {}
func (v244StubSessionListener) OnEngineExited(string, uint64)                                       {}
func (v244StubSessionListener) SetEngineGen(uint64)                                                 {}

func TestV244_LiveAgentModeTogglePersistenceChildSyncAndHooks(t *testing.T) {
	prevDB := GatewayStateDB
	prevMgr := GlobalAccountManager
	prevBin := PatchedAgyBin
	prevPure := PureApiHome
	prevCwd := DefaultCwd

	tmp := t.TempDir()
	pureHome := filepath.Join(tmp, "pure-home")
	accPath := filepath.Join(tmp, "accounts.json")
	logPath := filepath.Join(tmp, "gateway.log")

	t.Setenv("AGY_PURE_API_HOME", pureHome)
	t.Setenv("AGY_DEFAULT_CWD", tmp)
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "state.db"))
	t.Setenv("AGY_GW_LOG", logPath)
	t.Setenv("AGY_ACCOUNTS_FILE", accPath)
	t.Setenv("AGY_ACP_BIN", fakeAcpBin)
	t.Setenv("AGY_ACP_AGENT_MODE", "auto")
	t.Setenv("FAKE_ACP_VERSION", "1.5.20")
	t.Setenv("AGY_API_KEYS", "")
	t.Setenv("AGY_DASHBOARD_PASSWORD", "")

	SetRuntimeAgentModeOverride("")
	initConfig()
	PatchedAgyBin = fakeAcpBin
	PureApiHome = pureHome
	DefaultCwd = tmp

	am := NewAccountManager()
	am.Init()
	GlobalAccountManager = am
	gs := NewGatewayServer()

	t.Cleanup(func() {
		SetRuntimeAgentModeOverride("")
		gs.Close()
		GlobalEngine.WaitModeSwitchIdle()
		GlobalEngine.StopEngine()
		StopMediaRelayEngine()
		GlobalAccountManager = prevMgr
		PatchedAgyBin = prevBin
		PureApiHome = prevPure
		DefaultCwd = prevCwd
		initConfig()
		InitGlobalStore(prevDB)
	})

	// 1. Default state under auto is custom, source=default, no hooks.json.
	eff, cfgMode, src := effectiveAgentModeMeta()
	if eff != AgentModeCustom || cfgMode != AgentModeAuto || src != "default" {
		t.Fatalf("initial effectiveAgentModeMeta = (%q, %q, %q), want (custom, auto, default)", eff, cfgMode, src)
	}
	hooksPath := filepath.Join(pureHome, "config", "hooks.json")

	// 2. Spin up loopback mock child worker to verify POST /api/internal/agent-mode propagation + credential.
	var childMu sync.Mutex
	var childModes []string
	var childKeys []string
	childSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/internal/agent-mode" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var b struct {
			Mode string `json:"mode"`
		}
		_ = json.NewDecoder(r.Body).Decode(&b)
		childMu.Lock()
		childModes = append(childModes, b.Mode)
		childKeys = append(childKeys, r.Header.Get("x-api-key"))
		childMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer childSrv.Close()
	parsedChildURL, err := url.Parse(childSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	childPort, err := strconv.Atoi(parsedChildURL.Port())
	if err != nil {
		t.Fatal(err)
	}
	am.mu.Lock()
	am.workers["child1"] = &accountWorkerProc{
		id:       "child1",
		dashPort: childPort,
		stopped:  false,
	}
	am.mu.Unlock()

	// 3. POST /api/accounts/agent-mode rejects cross-origin browser mutation without CSRF header.
	csrfReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"default"}`))
	csrfReq.RemoteAddr = "127.0.0.1:50001"
	csrfReq.Host = "127.0.0.1:8081"
	csrfReq.Header.Set("Origin", "http://evil.example")
	csrfRec := httptest.NewRecorder()
	gs.ServeHTTP(csrfRec, csrfReq)
	if csrfRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for cross-origin POST /api/accounts/agent-mode without CSRF header, got %d (%s)", csrfRec.Code, csrfRec.Body.String())
	}

	// 4. POST /api/accounts/agent-mode rejects unsupported mode.
	badReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"bogus"}`))
	badReq.RemoteAddr = "127.0.0.1:50002"
	badReq.Host = "127.0.0.1:8081"
	badReq.Header.Set("Content-Type", "application/json")
	badRec := httptest.NewRecorder()
	gs.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid mode, got %d (%s)", badRec.Code, badRec.Body.String())
	}

	// 5. POST /api/accounts/agent-mode switches to default -> persists, creates hooks.json, pushes to child,
	//    and exposes agentMode/agentModeConfig/agentModeSource/agentModeSwitchPending in /api/dashboard & /api/upgrade.
	defReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"default"}`))
	defReq.RemoteAddr = "127.0.0.1:50003"
	defReq.Host = "127.0.0.1:8081"
	defReq.Header.Set("Content-Type", "application/json")
	defReq.Header.Set("Origin", "http://127.0.0.1:8081")
	defReq.Header.Set("X-Agy-Requested-With", "dashboard")
	defRec := httptest.NewRecorder()
	gs.ServeHTTP(defRec, defReq)
	if defRec.Code != http.StatusOK {
		t.Fatalf("POST /api/accounts/agent-mode(default) status=%d body=%s", defRec.Code, defRec.Body.String())
	}
	var defResp map[string]any
	if err := json.Unmarshal(defRec.Body.Bytes(), &defResp); err != nil {
		t.Fatalf("decode agent-mode response: %v", err)
	}
	if defResp["ok"] != true || defResp["agentMode"] != AgentModeDefault || defResp["agentModeConfig"] != AgentModeDefault || defResp["agentModeSource"] != "runtime" || defResp["pendingSwitch"] != false {
		t.Fatalf("unexpected POST /api/accounts/agent-mode(default) payload: %+v", defResp)
	}
	if _, err := os.Stat(hooksPath); err != nil {
		t.Fatalf("expected hooks.json created when switched to default mode: %v", err)
	}
	childMu.Lock()
	if len(childModes) != 1 || childModes[0] != AgentModeDefault {
		t.Fatalf("expected child worker to receive mode=default via /api/internal/agent-mode, got %+v", childModes)
	}
	if wantKey := am.childLoopbackCredential(); childKeys[0] != wantKey {
		t.Fatalf("expected child sync x-api-key=%q, got %q", wantKey, childKeys[0])
	}
	childMu.Unlock()

	dashPayload := BuildDashboardPayload(gs, false)
	gwMap, _ := dashPayload["gateway"].(map[string]any)
	if gwMap["agentMode"] != AgentModeDefault || gwMap["agentModeConfig"] != AgentModeDefault || gwMap["agentModeSource"] != "runtime" || gwMap["agentModeSwitchPending"] != false {
		t.Fatalf("unexpected /api/dashboard gateway agentMode fields: %+v", gwMap)
	}
	upPayload := BuildUpgradePayload()
	if upPayload["agentMode"] != AgentModeDefault || upPayload["agentModeConfig"] != AgentModeDefault || upPayload["agentModeSource"] != "runtime" || upPayload["agentModeSwitchPending"] != false {
		t.Fatalf("unexpected /api/upgrade agentMode fields: %+v", upPayload)
	}

	// 6. Persistence across reload: clear runtime override, construct fresh AccountManager, reload accounts.json.
	SetRuntimeAgentModeOverride("")
	if got := GetRuntimeAgentModeOverride(); got != "" {
		t.Fatalf("expected cleared override, got %q", got)
	}
	amReloaded := NewAccountManager()
	amReloaded.Init()
	if got := amReloaded.GetRoutingConfig().AcpAgentMode; got != AgentModeDefault {
		t.Fatalf("reloaded routing.AcpAgentMode = %q, want default", got)
	}
	if got := GetRuntimeAgentModeOverride(); got != AgentModeDefault {
		t.Fatalf("expected AccountManager reload to restore runtime override=default, got %q", got)
	}

	// 7. Live engine ModeSwitchPending + busy pendingSwitch=true + drain stop on UnregisterListener.
	if err := GlobalEngine.EnsureStarted(); err != nil {
		t.Fatalf("GlobalEngine.EnsureStarted (default): %v", err)
	}
	if GlobalEngine.ActiveAgentMode() != AgentModeDefault {
		t.Fatalf("GlobalEngine.ActiveAgentMode = %q, want default", GlobalEngine.ActiveAgentMode())
	}
	GlobalEngine.RegisterListener("sid-busy-1", v244StubSessionListener{})

	custReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"custom"}`))
	custReq.RemoteAddr = "127.0.0.1:50004"
	custReq.Host = "127.0.0.1:8081"
	custReq.Header.Set("Content-Type", "application/json")
	custReq.Header.Set("Origin", "http://127.0.0.1:8081")
	custReq.Header.Set("X-Agy-Requested-With", "dashboard")
	custRec := httptest.NewRecorder()
	gs.ServeHTTP(custRec, custReq)
	if custRec.Code != http.StatusOK {
		t.Fatalf("POST /api/accounts/agent-mode(custom) status=%d body=%s", custRec.Code, custRec.Body.String())
	}
	var custResp map[string]any
	_ = json.Unmarshal(custRec.Body.Bytes(), &custResp)
	if custResp["agentMode"] != AgentModeCustom || custResp["stoppedEngine"] != false || custResp["pendingSwitch"] != true {
		t.Fatalf("expected busy engine switch to return pendingSwitch=true, stoppedEngine=false, got %+v", custResp)
	}
	if !GlobalEngine.ModeSwitchPending() {
		t.Fatal("expected GlobalEngine.ModeSwitchPending() == true while busy listener is registered")
	}
	// P0 security invariant: hooks.json MUST remain present while a default-mode engine is still running!
	if _, err := os.Stat(hooksPath); err != nil {
		t.Fatalf("P0 regression: hooks.json must NOT be removed while default-mode engine is still alive (pendingSwitch=true): %v", err)
	}
	if upPending := BuildUpgradePayload(); upPending["agentModeSwitchPending"] != true {
		t.Fatalf("expected /api/upgrade agentModeSwitchPending=true while busy, got %+v", upPending["agentModeSwitchPending"])
	}

	// Unregistering the last listener drains the engine immediately in a goroutine and then removes hooks.json.
	GlobalEngine.UnregisterListener("sid-busy-1")
	deadline := time.Now().Add(3 * time.Second)
	for (GlobalEngine.IsAlive() || func() bool { _, e := os.Stat(hooksPath); return e == nil }()) && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if GlobalEngine.IsAlive() {
		t.Fatal("expected GlobalEngine to stop automatically once last listener unregistered during pending mode switch")
	}
	if GlobalEngine.ModeSwitchPending() {
		t.Fatal("expected ModeSwitchPending() == false after engine stopped")
	}
	if _, err := os.Stat(hooksPath); !os.IsNotExist(err) {
		t.Fatalf("expected hooks.json removed after default-mode engine drained and stopped")
	}

	// 8. POST /api/internal/agent-mode loopback + child-only + CSRF/Content-Type guards + sync + hooks.json toggle.
	nonLoopReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/internal/agent-mode", strings.NewReader(`{"mode":"default"}`))
	nonLoopReq.RemoteAddr = "203.0.113.42:55555"
	nonLoopReq.Header.Set("Content-Type", "application/json")
	nonLoopRec := httptest.NewRecorder()
	gs.ServeHTTP(nonLoopRec, nonLoopReq)
	if nonLoopRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-loopback POST /api/internal/agent-mode, got %d (%s)", nonLoopRec.Code, nonLoopRec.Body.String())
	}

	// Primary (non-child) must reject /api/internal/agent-mode even on loopback.
	primInternalReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/internal/agent-mode", strings.NewReader(`{"mode":"default"}`))
	primInternalReq.RemoteAddr = "127.0.0.1:55555"
	primInternalReq.Header.Set("Content-Type", "application/json")
	primInternalRec := httptest.NewRecorder()
	gs.ServeHTTP(primInternalRec, primInternalReq)
	if primInternalRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for primary (non-child) POST /api/internal/agent-mode, got %d (%s)", primInternalRec.Code, primInternalRec.Body.String())
	}

	// Switch test process to child worker identity to verify internal child sync + browser/form CSRF guards.
	GlobalEngine.WaitModeSwitchIdle()
	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "1")
	initConfig()

	originInternalReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/internal/agent-mode", strings.NewReader(`{"mode":"default"}`))
	originInternalReq.RemoteAddr = "127.0.0.1:55556"
	originInternalReq.Header.Set("Content-Type", "application/json")
	originInternalReq.Header.Set("Origin", "https://evil.example")
	originInternalRec := httptest.NewRecorder()
	gs.ServeHTTP(originInternalRec, originInternalReq)
	if originInternalRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for Origin header on POST /api/internal/agent-mode, got %d (%s)", originInternalRec.Code, originInternalRec.Body.String())
	}

	formInternalReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/internal/agent-mode", strings.NewReader(`{"mode":"default"}`))
	formInternalReq.RemoteAddr = "127.0.0.1:55556"
	formInternalReq.Header.Set("Content-Type", "text/plain")
	formInternalRec := httptest.NewRecorder()
	gs.ServeHTTP(formInternalRec, formInternalReq)
	if formInternalRec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for text/plain form POST /api/internal/agent-mode, got %d (%s)", formInternalRec.Code, formInternalRec.Body.String())
	}

	loopReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/internal/agent-mode", strings.NewReader(`{"mode":"default"}`))
	loopReq.RemoteAddr = "127.0.0.1:55556"
	loopReq.Header.Set("Content-Type", "application/json")
	loopRec := httptest.NewRecorder()
	gs.ServeHTTP(loopRec, loopReq)
	if loopRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for child loopback JSON POST /api/internal/agent-mode, got %d (%s)", loopRec.Code, loopRec.Body.String())
	}
	if effectiveAgyAgentMode() != AgentModeDefault {
		t.Fatalf("expected effectiveAgyAgentMode=default after internal sync, got %q", effectiveAgyAgentMode())
	}
	if _, err := os.Stat(hooksPath); err != nil {
		t.Fatalf("expected hooks.json restored by POST /api/internal/agent-mode(default): %v", err)
	}

	loopCustomReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/internal/agent-mode", strings.NewReader(`{"mode":"custom"}`))
	loopCustomReq.RemoteAddr = "127.0.0.1:55557"
	loopCustomReq.Header.Set("Content-Type", "application/json")
	loopCustomRec := httptest.NewRecorder()
	gs.ServeHTTP(loopCustomRec, loopCustomReq)
	if loopCustomRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for child loopback JSON POST /api/internal/agent-mode(custom), got %d", loopCustomRec.Code)
	}
	if _, err := os.Stat(hooksPath); !os.IsNotExist(err) {
		t.Fatalf("expected hooks.json removed by POST /api/internal/agent-mode(custom)")
	}
	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
	initConfig()

	// 9. Verify AGENT_MODE_SWITCHED was logged.
	logBytes, _ := os.ReadFile(logPath)
	if !strings.Contains(string(logBytes), "AGENT_MODE_SWITCHED") {
		t.Fatalf("expected AGENT_MODE_SWITCHED event in gateway.log, got:\n%s", string(logBytes))
	}

	// 10. v3 -> v4 allowedModels migration: both gemini-4-hydrogen and retired gemini-3.8-flash trigger
	//     gemini-3.1-flash-image auto-add, while retired model IDs are gracefully tolerated.
	v3Path := filepath.Join(tmp, "v3-accounts.json")
	v3Payload := `{
  "version": 3,
  "accounts": [
    {"id":"primary","label":"Hydro","primary":true,"enabled":true,"allowedModels":["gemini-4-hydrogen","gemini-4-argon","gpt-oss-120b-medium"]},
    {"id":"legacy","label":"LegacyFlash","primary":false,"enabled":true,"allowedModels":["gemini-3.8-flash","gemini-4-carbon"]},
    {"id":"noimg","label":"NoImg","primary":false,"enabled":true,"allowedModels":["gemini-4-neon"]}
  ]
}`
	if err := os.WriteFile(v3Path, []byte(v3Payload), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGY_ACCOUNTS_FILE", v3Path)
	amV3 := NewAccountManager()
	amV3.Init()
	pAcc, ok := amV3.GetAccount("primary")
	if !ok || !pAcc.AllowsModel(imageGenServedModel) || !pAcc.AllowsModel("gemini-4-hydrogen") {
		t.Fatalf("v3->v4 migration must auto-add %s when gemini-4-hydrogen is present and tolerate retired IDs, got %+v", imageGenServedModel, pAcc.AllowedModels)
	}
	lAcc, ok := amV3.GetAccount("legacy")
	if !ok || !lAcc.AllowsModel(imageGenServedModel) || !lAcc.AllowsModel("gemini-4-carbon") {
		t.Fatalf("v3->v4 migration must auto-add %s when retired gemini-3.8-flash was present, got %+v", imageGenServedModel, lAcc.AllowedModels)
	}
	nAcc, ok := amV3.GetAccount("noimg")
	if !ok || nAcc.AllowsModel(imageGenServedModel) {
		t.Fatalf("v3->v4 migration must not add %s when neither hydrogen nor flash was present, got %+v", imageGenServedModel, nAcc.AllowedModels)
	}
}

type coldStartPinMockEngine struct {
	*mockAcpEngine
	mu       sync.Mutex
	calls    int
	failOnce bool
	failErr  error
}

func (e *coldStartPinMockEngine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	if method == "session/set_config_option" {
		e.mu.Lock()
		e.calls++
		callNo := e.calls
		failOnce := e.failOnce
		failErr := e.failErr
		e.mu.Unlock()
		if failErr != nil && (!failOnce || callNo == 1) {
			return nil, failErr
		}
		pm, _ := params.(map[string]any)
		return json.Marshal(map[string]any{
			"configOptions": []map[string]any{
				{"id": fmt.Sprint(pm["configId"]), "currentValue": fmt.Sprint(pm["value"])},
			},
		})
	}
	return e.mockAcpEngine.RPC(method, params, timeout)
}

func TestV244_ModelPinColdStart32602Retry(t *testing.T) {
	origDelay := modelPinColdStartRetryDelay
	modelPinColdStartRetryDelay = time.Millisecond
	t.Cleanup(func() { modelPinColdStartRetryDelay = origDelay })

	// 1. Active catalog model hitting transient -32602 "Unknown model ID" retries once and succeeds.
	eng1 := &coldStartPinMockEngine{
		mockAcpEngine: newMockAcpEngine(),
		failOnce:      true,
		failErr:       &acpRPCError{Raw: `{"code":-32602,"message":"Unknown model ID: gemini-4-hydrogen"}`},
	}
	if _, err := setAndVerifySessionConfigOptionWithRaw(eng1, "s1", "model", "gemini-4-hydrogen", time.Second); err != nil {
		t.Fatalf("expected active model transient -32602 to recover on retry, got: %v", err)
	}
	if eng1.calls != 2 {
		t.Fatalf("expected 2 RPC attempts for transient cold-start active model, got %d", eng1.calls)
	}

	// 2. Retired / unknown model ID must NOT retry on -32602.
	eng2 := &coldStartPinMockEngine{
		mockAcpEngine: newMockAcpEngine(),
		failOnce:      true,
		failErr:       &acpRPCError{Raw: `{"code":-32602,"message":"Unknown model ID: gemini-3.8-flash"}`},
	}
	if _, err := setAndVerifySessionConfigOptionWithRaw(eng2, "s2", "model", "gemini-3.8-flash", time.Second); err == nil {
		t.Fatal("expected retired/unknown model -32602 to fail immediately")
	}
	if eng2.calls != 1 {
		t.Fatalf("expected 1 RPC attempt for non-active model, got %d", eng2.calls)
	}

	// 3. Non-model configId (thought_level) must NOT retry on -32602.
	eng3 := &coldStartPinMockEngine{
		mockAcpEngine: newMockAcpEngine(),
		failOnce:      true,
		failErr:       &acpRPCError{Raw: `{"code":-32602,"message":"Unknown model tier"}`},
	}
	if _, err := setAndVerifySessionConfigOptionWithRaw(eng3, "s3", "thought_level", "low", time.Second); err == nil {
		t.Fatal("expected thought_level -32602 to fail immediately")
	}
	if eng3.calls != 1 {
		t.Fatalf("expected 1 RPC attempt for thought_level -32602, got %d", eng3.calls)
	}
}

func TestV244_CarbonAuditSecurityAndDrainHardening(t *testing.T) {
	origOverride := GetRuntimeAgentModeOverride()
	origHome := PureApiHome
	origEng := GlobalEngine
	origBin := PatchedAgyBin
	origPool := activeGatewayPool.Load()
	origMedia := GlobalMediaRelay
	t.Cleanup(func() {
		if GlobalEngine != nil && GlobalEngine != origEng {
			GlobalEngine.WaitModeSwitchIdle()
			GlobalEngine.StopEngine()
		}
		if GlobalMediaRelay != nil && GlobalMediaRelay != origMedia {
			GlobalMediaRelay.Stop()
		}
		activeGatewayPool.Store(origPool)
		GlobalEngine = origEng
		GlobalMediaRelay = origMedia
		PatchedAgyBin = origBin
		PureApiHome = origHome
		SetRuntimeAgentModeOverride(origOverride)
	})

	fakeBin := fakeAcpBin
	tmp := t.TempDir()
	PureApiHome = filepath.Join(tmp, "pure-home")
	PatchedAgyBin = fakeBin
	t.Setenv("AGY_ACP_AGENT_MODE", "auto")
	t.Setenv("FAKE_ACP_VERSION", "1.5.20")
	SetRuntimeAgentModeOverride(AgentModeDefault)

	// 1. StopIfAgentModeChanged must NOT kill engine while an in-flight RPC is in e.pending
	//    or while a gateway session is spawning.
	eng := &SharedAcpEngine{}
	eng.bootCond = sync.NewCond(&eng.mu)
	GlobalEngine = eng
	gs := NewGatewayServer()
	defer gs.Close()
	activeGatewayPool.Store(gs)
	if err := eng.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted(default): %v", err)
	}
	eng.pending.Store(int64(999999), make(chan rpcResult, 1))
	SetRuntimeAgentModeOverride(AgentModeCustom)
	stopped, pending := eng.StopIfAgentModeChanged()
	if stopped || !pending || !eng.IsAlive() {
		t.Fatalf("StopIfAgentModeChanged must not stop engine while pending RPC exists: stopped=%v pending=%v alive=%v", stopped, pending, eng.IsAlive())
	}
	eng.pending.Delete(int64(999999))

	spawningSess := NewAcpProjectSession("conv:spawning-guard", tmp, "sys")
	spawningSess.spawning = true
	gs.mu.Lock()
	gs.sessions["conv:spawning-guard"] = spawningSess
	gs.mu.Unlock()
	stopped, pending = eng.StopIfAgentModeChanged()
	if stopped || !pending || !eng.IsAlive() {
		t.Fatalf("StopIfAgentModeChanged must not stop engine while a session is spawning: stopped=%v pending=%v alive=%v", stopped, pending, eng.IsAlive())
	}
	spawningSess.mu.Lock()
	spawningSess.spawning = false
	spawningSess.mu.Unlock()

	// 2. Idle warm session is hibernated immediately by prepareAgentModeSwitch() instead of waiting 180s.
	idleSess := NewAcpProjectSession("conv:idle-warm", tmp, "sys")
	idleSess.Engine = eng
	idleSess.SessionID = "sid-idle-warm"
	idleSess.MessageCount = 2
	idleSess.LastUsedAt = time.Now()
	eng.RegisterSession("sid-idle-warm", idleSess)
	gs.mu.Lock()
	gs.sessions["conv:idle-warm"] = idleSess
	gs.mu.Unlock()

	eff, stopped2, pending2 := ApplyRuntimeAgentMode(AgentModeCustom)
	if eff != AgentModeCustom || !stopped2 || pending2 || eng.IsAlive() {
		t.Fatalf("expected idle warm session to hibernate and engine to stop immediately on mode switch, got eff=%q stopped=%v pending=%v alive=%v",
			eff, stopped2, pending2, eng.IsAlive())
	}
	if idleSess.HibernatedSessionID != "sid-idle-warm" || idleSess.SessionID != "" {
		t.Fatalf("expected idle warm session hibernated with resume state preserved, got sid=%q hib=%q", idleSess.SessionID, idleSess.HibernatedSessionID)
	}
	if _, err := os.Stat(filepath.Join(PureApiHome, "config", "hooks.json")); !os.IsNotExist(err) {
		t.Fatal("expected hooks.json removed after idle warm session drained and default engine stopped")
	}

	// 3. ws-media auxiliary engine: UnregisterSession must NOT stop it behind mediaRelayManager.mu,
	//    and ensureMediaRelayHome must preserve media-home/config/hooks.json while default ws-media is alive.
	SetRuntimeAgentModeOverride(AgentModeDefault)
	GlobalMediaRelay = newMediaRelayManager()
	mediaEng, releaseMedia, err := GlobalMediaRelay.acquire()
	if err != nil {
		t.Fatalf("GlobalMediaRelay.acquire(default): %v", err)
	}
	mediaHooksPath := filepath.Join(PureApiHome, MediaRelayHomeSubdir, "config", "hooks.json")
	if _, err := os.Stat(mediaHooksPath); err != nil {
		t.Fatalf("expected media-home/config/hooks.json present in default mode: %v", err)
	}
	mediaEng.RegisterListener("sid-media-1", v244StubSessionListener{})
	SetRuntimeAgentModeOverride(AgentModeCustom)

	// Concurrent request calling ensureMediaRelayHome while Request 1 is still active on default ws-media
	// MUST NOT delete media-home/config/hooks.json.
	if _, err := ensureMediaRelayHome(PureApiHome); err != nil {
		t.Fatalf("ensureMediaRelayHome during active default ws-media: %v", err)
	}
	if _, err := os.Stat(mediaHooksPath); err != nil {
		t.Fatalf("P0 regression: media-home/config/hooks.json deleted while default ws-media engine still alive: %v", err)
	}

	// UnregisterListener on auxiliary ws-media engine must NOT bypass mediaRelayManager.mu to kill it.
	mediaEng.UnregisterListener("sid-media-1")
	time.Sleep(50 * time.Millisecond)
	if !mediaEng.IsAlive() {
		t.Fatal("P1 regression: UnregisterSession on auxiliary ws-media engine must not kill it while inFlight > 0")
	}

	// Releasing the last inFlight media request stops the drained ws-media engine and cleans up media hooks.json.
	releaseMedia()
	if mediaEng.IsAlive() {
		t.Fatal("expected releaseMedia() to stop drained ws-media engine after mode change")
	}
	if _, err := os.Stat(mediaHooksPath); !os.IsNotExist(err) {
		t.Fatal("expected media-home/config/hooks.json removed once drained default ws-media engine stopped")
	}
}

func TestV245_RequiresDefaultAgentHooksBootingStoppingAndMediaRelay(t *testing.T) {
	origOverride := GetRuntimeAgentModeOverride()
	origHome := PureApiHome
	origEng := GlobalEngine
	origMedia := GlobalMediaRelay
	origPool := activeGatewayPool.Load()
	t.Cleanup(func() {
		activeGatewayPool.Store(origPool)
		GlobalEngine = origEng
		GlobalMediaRelay = origMedia
		PureApiHome = origHome
		SetRuntimeAgentModeOverride(origOverride)
		initConfig()
	})

	tmp := t.TempDir()
	PureApiHome = filepath.Join(tmp, "pure-home")
	t.Setenv("AGY_ACP_AGENT_MODE", "auto")
	SetRuntimeAgentModeOverride(AgentModeDefault)
	EnsurePureApiHomeForMode(AgentModeDefault)
	hooksPath := filepath.Join(PureApiHome, "config", "hooks.json")
	if _, err := os.Stat(hooksPath); err != nil {
		t.Fatalf("expected hooks.json created in default mode: %v", err)
	}

	// 1. GlobalEngine booting in default mode protects hooks.json and reports ModeSwitchPending=true on switch to custom.
	eng := &SharedAcpEngine{}
	eng.bootCond = sync.NewCond(&eng.mu)
	GlobalEngine = eng
	activeGatewayPool.Store(nil)

	eng.mu.Lock()
	eng.booting = true
	eng.bootingAgentMode = AgentModeDefault
	eng.mu.Unlock()
	if !eng.RequiresDefaultAgentHooks() {
		t.Fatal("expected GlobalEngine.RequiresDefaultAgentHooks() == true while booting in default mode")
	}
	_, _, pendingBoot := ApplyRuntimeAgentMode(AgentModeCustom)
	if !pendingBoot || !eng.ModeSwitchPending() {
		t.Fatalf("expected pendingSwitch=true while GlobalEngine is booting in default mode, got pending=%v modePending=%v", pendingBoot, eng.ModeSwitchPending())
	}
	if _, err := os.Stat(hooksPath); err != nil {
		t.Fatalf("P0 regression: hooks.json deleted while GlobalEngine was booting in default mode: %v", err)
	}

	// 2. GlobalEngine stopping from default mode ALSO protects hooks.json.
	eng.mu.Lock()
	eng.booting = false
	eng.bootingAgentMode = ""
	eng.stopping = true
	eng.stoppingAgentMode = AgentModeDefault
	eng.mu.Unlock()
	if !eng.RequiresDefaultAgentHooks() {
		t.Fatal("expected GlobalEngine.RequiresDefaultAgentHooks() == true while stopping from default mode")
	}
	_, _, pendingStop := ApplyRuntimeAgentMode(AgentModeCustom)
	if !pendingStop || !eng.ModeSwitchPending() {
		t.Fatalf("expected pendingSwitch=true while GlobalEngine is stopping from default mode, got pending=%v modePending=%v", pendingStop, eng.ModeSwitchPending())
	}
	if _, err := os.Stat(hooksPath); err != nil {
		t.Fatalf("P0 regression: hooks.json deleted while GlobalEngine was stopping from default mode: %v", err)
	}

	// Clearing stopping allows ApplyRuntimeAgentMode(custom) to remove hooks.json cleanly.
	eng.mu.Lock()
	eng.stopping = false
	eng.stoppingAgentMode = ""
	eng.mu.Unlock()
	if eng.RequiresDefaultAgentHooks() {
		t.Fatal("expected GlobalEngine.RequiresDefaultAgentHooks() == false once idle")
	}

	// 3. ws-media booting/stopping in default mode protects media-home/config/hooks.json and surfaces MediaRelayModeSwitchPending().
	SetRuntimeAgentModeOverride(AgentModeDefault)
	if _, err := ensureMediaRelayHomeForMode(PureApiHome, AgentModeDefault); err != nil {
		t.Fatalf("ensureMediaRelayHomeForMode(default): %v", err)
	}
	mediaHooksPath := filepath.Join(PureApiHome, MediaRelayHomeSubdir, "config", "hooks.json")
	if _, err := os.Stat(mediaHooksPath); err != nil {
		t.Fatalf("expected media-home/config/hooks.json present in default mode: %v", err)
	}
	mgr := newMediaRelayManager()
	mediaEng := &SharedAcpEngine{agentName: MediaRelayAgentName, appDataDir: MediaRelayAppDataDirName, auxiliary: true}
	mediaEng.bootCond = sync.NewCond(&mediaEng.mu)
	mgr.eng = mediaEng
	GlobalMediaRelay = mgr

	// Booting ws-media in default mode
	mediaEng.mu.Lock()
	mediaEng.booting = true
	mediaEng.bootingAgentMode = AgentModeDefault
	mediaEng.mu.Unlock()
	if !mediaEng.RequiresDefaultAgentHooks() {
		t.Fatal("expected ws-media RequiresDefaultAgentHooks() == true while booting in default mode")
	}
	_, _, pendingMediaBoot := ApplyRuntimeAgentMode(AgentModeCustom)
	if !pendingMediaBoot || !MediaRelayModeSwitchPending() {
		t.Fatalf("expected MediaRelayModeSwitchPending() == true while ws-media is booting in default mode, got pending=%v mediaPending=%v", pendingMediaBoot, MediaRelayModeSwitchPending())
	}
	if effectiveMediaRelayHomeMode() != AgentModeDefault {
		t.Fatalf("expected effectiveMediaRelayHomeMode() == default while ws-media booting, got %q", effectiveMediaRelayHomeMode())
	}
	if _, err := ensureMediaRelayHome(PureApiHome); err != nil {
		t.Fatalf("ensureMediaRelayHome during booting ws-media: %v", err)
	}
	if _, err := os.Stat(mediaHooksPath); err != nil {
		t.Fatalf("P0 regression: media-home/config/hooks.json removed while ws-media was booting in default mode: %v", err)
	}

	// Stopping ws-media from default mode
	mediaEng.mu.Lock()
	mediaEng.booting = false
	mediaEng.bootingAgentMode = ""
	mediaEng.stopping = true
	mediaEng.stoppingAgentMode = AgentModeDefault
	mediaEng.mu.Unlock()
	if !mediaEng.RequiresDefaultAgentHooks() || !MediaRelayModeSwitchPending() {
		t.Fatal("expected ws-media RequiresDefaultAgentHooks() & MediaRelayModeSwitchPending() == true while stopping")
	}
	if _, err := ensureMediaRelayHome(PureApiHome); err != nil {
		t.Fatalf("ensureMediaRelayHome during stopping ws-media: %v", err)
	}
	if _, err := os.Stat(mediaHooksPath); err != nil {
		t.Fatalf("P0 regression: media-home/config/hooks.json removed while ws-media was stopping from default mode: %v", err)
	}

	// Once idle, ensureMediaRelayHome removes media hooks.json and MediaRelayModeSwitchPending becomes false.
	mediaEng.mu.Lock()
	mediaEng.stopping = false
	mediaEng.stoppingAgentMode = ""
	mediaEng.mu.Unlock()
	if MediaRelayModeSwitchPending() {
		t.Fatal("expected MediaRelayModeSwitchPending() == false once ws-media is idle")
	}
	if _, err := ensureMediaRelayHome(PureApiHome); err != nil {
		t.Fatalf("ensureMediaRelayHome after ws-media idle: %v", err)
	}
	if _, err := os.Stat(mediaHooksPath); !os.IsNotExist(err) {
		t.Fatal("expected media-home/config/hooks.json removed once ws-media idle in custom mode")
	}
}

func TestV245_AgentModeEndpointGuardsAndChildPendingPreservation(t *testing.T) {
	origOverride := GetRuntimeAgentModeOverride()
	origHome := PureApiHome
	origEng := GlobalEngine
	origBin := PatchedAgyBin
	origAM := GlobalAccountManager
	origPool := activeGatewayPool.Load()
	t.Cleanup(func() {
		if GlobalEngine != nil && GlobalEngine != origEng {
			GlobalEngine.WaitModeSwitchIdle()
			GlobalEngine.StopEngine()
		}
		activeGatewayPool.Store(origPool)
		GlobalEngine = origEng
		PatchedAgyBin = origBin
		PureApiHome = origHome
		GlobalAccountManager = origAM
		SetRuntimeAgentModeOverride(origOverride)
		initConfig()
	})

	tmp := t.TempDir()
	PureApiHome = filepath.Join(tmp, "pure-home")
	PatchedAgyBin = fakeAcpBin
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "accounts.json"))
	t.Setenv("AGY_ACP_AGENT_MODE", "auto")
	t.Setenv("FAKE_ACP_VERSION", "1.5.20")
	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
	SetRuntimeAgentModeOverride(AgentModeDefault)
	initConfig()

	var childPendingResp atomic.Bool
	childPendingResp.Store(true)
	childSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/internal/agent-mode" && r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":            true,
				"agentMode":     AgentModeCustom,
				"pendingSwitch": childPendingResp.Load(),
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer childSrv.Close()
	childURL, err := url.Parse(childSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	childPort, err := strconv.Atoi(childURL.Port())
	if err != nil {
		t.Fatal(err)
	}

	am := NewAccountManager()
	am.Init()
	am.mu.Lock()
	am.workers["child-pending"] = &accountWorkerProc{
		id:       "child-pending",
		dashPort: childPort,
		stopped:  false,
	}
	am.mu.Unlock()
	GlobalAccountManager = am

	eng := &SharedAcpEngine{}
	eng.bootCond = sync.NewCond(&eng.mu)
	GlobalEngine = eng
	gs := NewGatewayServer()
	defer gs.Close()
	activeGatewayPool.Store(gs)

	// 1. Child worker must reject POST /api/accounts/agent-mode with 403.
	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "1")
	initConfig()
	childPostReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"custom"}`))
	childPostReq.RemoteAddr = "127.0.0.1:50101"
	childPostReq.Host = "127.0.0.1:8081"
	childPostReq.Header.Set("Content-Type", "application/json")
	childPostRec := httptest.NewRecorder()
	gs.ServeHTTP(childPostRec, childPostReq)
	if childPostRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for POST /api/accounts/agent-mode on child worker, got %d (%s)", childPostRec.Code, childPostRec.Body.String())
	}
	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
	initConfig()

	// 2. Reject text/plain form CSRF with 415.
	textReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"custom"}`))
	textReq.RemoteAddr = "127.0.0.1:50102"
	textReq.Host = "127.0.0.1:8081"
	textReq.Header.Set("Content-Type", "text/plain")
	textRec := httptest.NewRecorder()
	gs.ServeHTTP(textRec, textReq)
	if textRec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for text/plain POST /api/accounts/agent-mode, got %d (%s)", textRec.Code, textRec.Body.String())
	}

	// 3. Reject trailing form bytes (e.g. JSON + trailing form suffix) with 400.
	trailReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"custom"}&x=1`))
	trailReq.RemoteAddr = "127.0.0.1:50103"
	trailReq.Host = "127.0.0.1:8081"
	trailReq.Header.Set("Content-Type", "application/json")
	trailRec := httptest.NewRecorder()
	gs.ServeHTTP(trailRec, trailReq)
	if trailRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for trailing bytes on POST /api/accounts/agent-mode, got %d (%s)", trailRec.Code, trailRec.Body.String())
	}

	// 4. Child pendingSwitch=true MUST be preserved even when Primary's own engine stops immediately!
	SetRuntimeAgentModeOverride(AgentModeDefault)
	if err := eng.EnsureStarted(); err != nil {
		t.Fatalf("eng.EnsureStarted(default): %v", err)
	}
	if eng.ActiveAgentMode() != AgentModeDefault {
		t.Fatalf("expected eng.ActiveAgentMode=default, got %q", eng.ActiveAgentMode())
	}
	req1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"custom"}`))
	req1.RemoteAddr = "127.0.0.1:50104"
	req1.Host = "127.0.0.1:8081"
	req1.Header.Set("Content-Type", "application/json")
	rec1 := httptest.NewRecorder()
	gs.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected 200 on switch to custom, got %d (%s)", rec1.Code, rec1.Body.String())
	}
	var resp1 map[string]any
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("decode resp1: %v", err)
	}
	if resp1["stoppedEngine"] != true || resp1["pendingSwitch"] != true || resp1["agentModeSwitchPending"] != true {
		t.Fatalf("expected stoppedEngine=true AND child pendingSwitch=true preserved, got %+v", resp1)
	}

	// 5. When child returns pendingSwitch=false and Primary stops immediately, pendingSwitch MUST be false.
	childPendingResp.Store(false)
	if err := eng.EnsureStarted(); err != nil {
		t.Fatalf("eng.EnsureStarted(custom): %v", err)
	}
	req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/api/accounts/agent-mode", strings.NewReader(`{"mode":"default"}`))
	req2.RemoteAddr = "127.0.0.1:50105"
	req2.Host = "127.0.0.1:8081"
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	gs.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 on switch to default, got %d (%s)", rec2.Code, rec2.Body.String())
	}
	var resp2 map[string]any
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode resp2: %v", err)
	}
	if resp2["stoppedEngine"] != true || resp2["pendingSwitch"] != false || resp2["agentModeSwitchPending"] != false {
		t.Fatalf("expected stoppedEngine=true and pendingSwitch=false when child is not pending, got %+v", resp2)
	}
}

func TestV245_RetiredAllowlistNoWideningAndTelemetryPricing(t *testing.T) {
	tmp := t.TempDir()

	// 1. v3 and v4 allowedModels containing retired gpt-oss-120b-medium / gemini-4-argon must NOT widen ACL
	//    to gemini-4-hydrogen or auto-grant gemini-3.1-flash-image.
	for _, ver := range []int{3, 4} {
		accPath := filepath.Join(tmp, fmt.Sprintf("v%d-accounts.json", ver))
		payload := fmt.Sprintf(`{
  "version": %d,
  "accounts": [
    {"id":"primary","label":"OnlyRetired","primary":true,"enabled":true,"allowedModels":["gpt-oss-120b-medium","gemini-4-argon"]},
    {"id":"flash-legacy","label":"FlashLegacy","primary":false,"enabled":true,"allowedModels":["gemini-3.8-flash"]}
  ]
}`, ver)
		if err := os.WriteFile(accPath, []byte(payload), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("AGY_ACCOUNTS_FILE", accPath)
		am := NewAccountManager()
		am.Init()
		pAcc, ok := am.GetAccount("primary")
		if !ok {
			t.Fatalf("v%d: missing primary account", ver)
		}
		if pAcc.AllowsModel("gemini-4-hydrogen") {
			t.Fatalf("v%d ACL widening regression: gpt-oss-120b-medium must NOT grant gemini-4-hydrogen, got %+v", ver, pAcc.AllowedModels)
		}
		if pAcc.AllowsModel(imageGenServedModel) {
			t.Fatalf("v%d ACL widening regression: gpt-oss-120b-medium must NOT auto-grant %s, got %+v", ver, imageGenServedModel, pAcc.AllowedModels)
		}
		if len(pAcc.AllowedModels) != 0 {
			t.Fatalf("v%d expected retired cross-pool/tier allowlist entries dropped cleanly, got %+v", ver, pAcc.AllowedModels)
		}

		fAcc, ok := am.GetAccount("flash-legacy")
		if !ok {
			t.Fatalf("v%d: missing flash-legacy account", ver)
		}
		if !fAcc.AllowsModel("gemini-4-hydrogen") {
			t.Fatalf("v%d expected gemini-3.8-flash to migrate to gemini-4-hydrogen, got %+v", ver, fAcc.AllowedModels)
		}
		if ver == 3 && !fAcc.AllowsModel(imageGenServedModel) {
			t.Fatalf("v3 expected gemini-3.8-flash to auto-grant %s during v3->v4 migration, got %+v", imageGenServedModel, fAcc.AllowedModels)
		}
	}

	// 2. CollectDashboardTelemetry preserves retired model pricing and produces zero false servedMismatch.
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "gateway.db"))
	initConfig()
	t.Cleanup(initConfig)
	gs := NewGatewayServer()
	defer gs.Close()
	retiredSess := NewAcpProjectSession("conv:retired-flash", tmp, "")
	retiredSess.SessionID = "sid-retired-flash"
	retiredSess.ModelID = "gemini-3.8-flash"
	retiredSess.ThoughtLevel = "medium"
	retiredSess.CreatedAt = time.Now().Add(-time.Minute)
	retiredSess.LastUsedAt = time.Now()
	retiredSess.TotalTurns = 1
	retiredSess.TurnHistory = []TurnHistoryEntry{
		{
			TurnIndex:     1,
			SessionID:     "sid-retired-flash",
			Model:         "gemini-3.8-flash",
			ServedModel:   "gemini-3.8-flash",
			ThoughtLevel:  "medium",
			CompletedAtMs: time.Now().UnixMilli(),
			Ts:            time.Now().UTC().Format(time.RFC3339),
			Usage: &TurnUsage{
				InputTokens:            100000,
				RawUncachedInputTokens: 100000,
				OutputTokens:           10000,
				UsageSource:            "acp",
			},
		},
	}
	gs.mu.Lock()
	gs.sessions["conv:retired-flash"] = retiredSess
	gs.mu.Unlock()

	liveSessions, gatewayTurns := gs.CollectDashboardTelemetry(map[string]bool{})
	if len(liveSessions) != 1 {
		t.Fatalf("expected 1 liveSession, got %d", len(liveSessions))
	}
	if liveSessions[0]["model"] != "gemini-3.8-flash" {
		t.Fatalf("expected liveSession model=gemini-3.8-flash, got %v", liveSessions[0]["model"])
	}
	if liveSessions[0]["servedMismatch"] != false {
		t.Fatalf("expected zero false servedMismatch for retired gemini-3.8-flash, got %+v", liveSessions[0])
	}
	if len(gatewayTurns) != 1 {
		t.Fatalf("expected 1 gatewayTurn, got %d", len(gatewayTurns))
	}
	if gatewayTurns[0]["model"] != "gemini-3.8-flash" {
		t.Fatalf("expected gatewayTurn model=gemini-3.8-flash, got %v", gatewayTurns[0]["model"])
	}
	wantCost := PriceUsage(GetModelOrRetired("gemini-3.8-flash"), 100000, 0, 10000, 0, 0).CostUsd
	gotCost, _ := gatewayTurns[0]["costUsd"].(float64)
	if math.Abs(gotCost-wantCost) > 1e-6 {
		t.Fatalf("expected retired historical costUsd=%.6f, got %.6f", wantCost, gotCost)
	}
}
