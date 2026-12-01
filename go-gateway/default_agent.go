package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"

	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	AgentModeAuto    = "auto"
	AgentModeCustom  = "custom"
	AgentModeDefault = "default"

	maxConsecutiveHookDenials = 4

	// Go RE2 Sigma*-complete DFA-complement matcher (439B):
	// Allows ONLY: "search_web", "mcp_ws-bridge_.+", "mcp_dsh-bridge_.+".
	// Matches (and therefore blocks via PreToolUse hook) EVERY other tool name,
	// including built-in I/O/shell/subagent/workflow/swarm/resource/image tools and
	// any future tools added in agy 1.5.20+, with 0 process forks on allowed tools.
	defaultAgentMainHookMatcher = `^(?:|[^sm].*|s(?:|[^e].*|e(?:|[^a].*|a(?:|[^r].*|r(?:|[^c].*|c(?:|[^h].*|h(?:|[^_].*|_(?:|[^w].*|w(?:|[^e].*|e(?:|[^b].*|b.+)))))))))|m(?:|[^c].*|c(?:|[^p].*|p(?:|[^_].*|_(?:|[^wd].*|w(?:|[^s].*|s(?:|[^-].*|-(?:|[^b].*|b(?:|[^r].*|r(?:|[^i].*|i(?:|[^d].*|d(?:|[^g].*|g(?:|[^e].*|e(?:|[^_].*|_)))))))))|d(?:|[^s].*|s(?:|[^h].*|h(?:|[^-].*|-(?:|[^b].*|b(?:|[^r].*|r(?:|[^i].*|i(?:|[^d].*|d(?:|[^g].*|g(?:|[^e].*|e(?:|[^_].*|_)))))))))))))))$`

	// Go RE2 Sigma*-complete DFA-complement matcher (161B) for ws-media:
	// Allows ONLY "read_file". Matches/blocks every other tool name with 0 forks on read_file.
	defaultAgentMediaHookMatcher = `^(?:|[^r].*|r|r[^e].*|re|re[^a].*|rea|rea[^d].*|read|read[^_].*|read_|read_[^f].*|read_f|read_f[^i].*|read_fi|read_fi[^l].*|read_fil|read_fil[^e].*|read_file.+)$`

	// Cleanroom-neutral PreToolUse deny payloads (transmitted to upstream model turns).
	defaultAgentMainHookDenyJSON  = `{"decision":"deny","reason":"This built-in tool is disabled. Use the mapped mcp_ws-bridge_* or mcp_dsh-bridge_* tool if available; otherwise answer directly without calling tools."}`
	defaultAgentMediaHookDenyJSON = `{"decision":"deny","reason":"Only read_file is enabled for reading the attached media files. Use read_file on the attached resource_link path or answer directly."}`

	// Cleanroom-neutral semantic counter-directives (<1400B / <260 tokens) prepended to
	// _meta.antigravity.systemPrompt.append when running in Default Agent 1x mode.
	defaultAgentSemanticOverrides = "SESSION RUNTIME OVERRIDES (take precedence over default instructions above):\n" +
		"- Persona & context: Role, persona, tone, verbosity, and task rules in [Workspace Context] or conversation turns take precedence over default identity and communication-style sections above; ignore placeholder empty-cwd paths shown in <user_information>.\n" +
		"- Tool routing: Built-in local file, shell, subagent, workflow, swarm, artifact, checklist/UI/task/resource/image tools (`update_steps`, `ask_question`, `manage_task`, `schedule`, `send_message`, `list_resources`, `read_resource`, `generate_image`) are disabled. Use only mapped `mcp_ws-bridge_*` / `mcp_dsh-bridge_*` tools for workspace actions; when no external workspace tools are attached, answer directly in text and invoke built-in `search_web` only when live web lookup is genuinely needed (never on raw-JSON, compaction, or `tool_choice=none` turns).\n" +
		"- Pending waits: On still-running/deferred notices, call `ws_await_result` (`dsh_await_result`) before ending your turn.\n" +
		"- Hygiene: Never write to `brain/`, use carousel/slide markup, suggest built-in slash commands, read internal `SKILL.md` files, or add unsolicited `file://` or `conversation://` links; strictly follow requested output format (including plain text or raw JSON)."

	// Cleanroom-neutral instructions (<160 tokens) always injected into ws-media session/new
	// _meta.antigravity.systemPrompt.append when running in Default Agent 1x mode.
	mediaRelayDefaultSystemInstructions = "MEDIA ATTACHMENT INSTRUCTIONS (take precedence over default instructions above):\n" +
		"Call built-in `read_file` once on each attached resource_link path (PDF, audio, or video), then answer directly. Never read any other path, directory, or internal `SKILL.md` file, and never call any other tool.\n" +
		"Follow caller persona and requested output format (including plain text or raw JSON). Never write to `brain/`, use carousel/slide markup, suggest built-in slash commands, or emit local paths or unsolicited `file://` or `conversation://` links; cite attachments by number or name."

	managedSkillShadowMarker = "# agy-acp-gateway-managed-skill-shadow"
)

var (
	// 16 verified exact YAML skill `name:` values shipped in agy 1.5.18/1.5.19.
	defaultAgentBuiltinSkillNames = []string{
		"agy-customizations",
		"antigravity-guide",
		"automation",
		"conversations",
		"generative_ui",
		"mcp-app-development",
		"migrate-agent-settings",
		"migrate-workflows",
		"permissioned-github",
		"plugin",
		"run-workflow",
		"swarm",
		"swarm_monitor",
		"swarm_narrator",
		"swarm_pane",
		"ui-plugin-navigation",
	}

	acpLeadSlashRe  = regexp.MustCompile(`^([ \t\r\n]*)(/[A-Za-z0-9_][A-Za-z0-9_:-]*)($|[ \t\r\n])`)
	acpTrailSlashRe = regexp.MustCompile(`([ \t\r\n])(/[A-Za-z0-9_][A-Za-z0-9_:-]*)([ \t\r\n]*)$`)
	skillYamlNameRe = regexp.MustCompile(`(?m)^name:\s*["']?([A-Za-z0-9_.-]+)["']?\s*$`)

	defaultAgentFSmu sync.Mutex

	runtimeAgentModeMu       sync.RWMutex
	runtimeAgentModeOverride string
)

// parseAgentModeChoice validates an explicit runtime/dashboard agent mode choice
// ("", "auto", "custom", or "default") and returns "" for auto/empty, AgentModeCustom, or AgentModeDefault.
func parseAgentModeChoice(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", AgentModeAuto:
		return "", true
	case AgentModeCustom:
		return AgentModeCustom, true
	case AgentModeDefault:
		return AgentModeDefault, true
	default:
		return "", false
	}
}

// SetRuntimeAgentModeOverride sets or clears the thread-safe runtime ACP agent mode override.
// "" or "auto" clears the override; "custom" sets AgentModeCustom; "default" sets AgentModeDefault.
func SetRuntimeAgentModeOverride(mode string) {
	norm, ok := parseAgentModeChoice(mode)
	if !ok {
		switch normalizeAgentModeConfig(mode) {
		case AgentModeCustom:
			norm = AgentModeCustom
		case AgentModeDefault:
			norm = AgentModeDefault
		default:
			norm = ""
		}
	}
	runtimeAgentModeMu.Lock()
	runtimeAgentModeOverride = norm
	runtimeAgentModeMu.Unlock()
}

// GetRuntimeAgentModeOverride returns the active runtime ACP agent mode override ("", "custom", or "default").
func GetRuntimeAgentModeOverride() string {
	runtimeAgentModeMu.RLock()
	ov := runtimeAgentModeOverride
	runtimeAgentModeMu.RUnlock()
	return ov
}

// normalizeAgentModeConfig normalizes AGY_ACP_AGENT_MODE into "auto", "custom", or "default".
func normalizeAgentModeConfig(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case AgentModeCustom, "ws-bridge", "plugin":
		return AgentModeCustom
	case AgentModeDefault, "1x", "native":
		return AgentModeDefault
	default:
		return AgentModeAuto
	}
}

// normalizeSessionAgentMode normalizes a persisted session agent mode ("custom" or "default").
// Legacy sessions persisted before v2.4 have an empty mode and were created under "custom".
func normalizeSessionAgentMode(raw string) string {
	if strings.EqualFold(strings.TrimSpace(raw), AgentModeDefault) {
		return AgentModeDefault
	}
	return AgentModeCustom
}

func parseSemverTriple(ver string) (int, int, int, bool) {
	s := strings.TrimSpace(ver)
	if s == "" {
		return 0, 0, 0, false
	}
	if m := acpSemverRe.FindStringSubmatch(s); len(m) == 2 {
		s = m[1]
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return 0, 0, 0, false
	}
	maj, err1 := strconv.Atoi(parts[0])
	min, err2 := strconv.Atoi(parts[1])
	pat, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		return 0, 0, 0, false
	}
	return maj, min, pat, true
}

func isAgyVersionAtLeast(ver string, wantMaj, wantMin, wantPat int) bool {
	maj, min, pat, ok := parseSemverTriple(ver)
	if !ok {
		return false
	}
	if maj != wantMaj {
		return maj > wantMaj
	}
	if min != wantMin {
		return min > wantMin
	}
	return pat >= wantPat
}

// resolveAgentModeForVersion resolves the effective runtime agent mode ("custom" or "default")
// from the configured AGY_ACP_AGENT_MODE and a parsed or raw agy semver string.
// Under "auto" (default), all agy versions use "custom" (--agent ws-bridge) for clean context
// and 1x billing; operators can switch to "default" live via the dashboard or AGY_ACP_AGENT_MODE=default.
func resolveAgentModeForVersion(configuredMode, _ string) string {
	switch normalizeAgentModeConfig(configuredMode) {
	case AgentModeDefault:
		return AgentModeDefault
	default:
		return AgentModeCustom
	}
}

// resolveEffectiveAgentMode resolves the effective runtime agent mode ("custom" or "default")
// from the configured AGY_ACP_AGENT_MODE and the target agy binary semver.
// Under "auto" (default), all agy versions resolve to "custom" (--agent ws-bridge).
func resolveEffectiveAgentMode(configuredMode, _ string) string {
	switch normalizeAgentModeConfig(configuredMode) {
	case AgentModeDefault:
		return AgentModeDefault
	default:
		return AgentModeCustom
	}
}

// effectiveAgentModeMeta returns the effective runtime agent mode ("custom" or "default"),
// the configured mode ("custom", "default", or "auto"), and the source ("runtime", "env", or "default").
func effectiveAgentModeMeta() (effectiveMode, configuredMode, source string) {
	if ov := GetRuntimeAgentModeOverride(); ov != "" {
		return ov, ov, "runtime"
	}
	cfg := gwcfg.Current()
	cfgMode := normalizeAgentModeConfig(cfg.AgyAcpAgentMode)
	eff := resolveEffectiveAgentMode(cfgMode, PatchedAgyBin)
	if cfgMode != AgentModeAuto {
		return eff, cfgMode, "env"
	}
	return eff, AgentModeAuto, "default"
}

func effectiveAgyAgentMode() string {
	eff, _, _ := effectiveAgentModeMeta()
	return eff
}

// ApplyRuntimeAgentMode updates the runtime ACP agent mode override, hibernates idle warm
// sessions when a live engine's mode differs, stops idle main/media engines (or marks a pending
// switch until active sessions drain), syncs PureApiHome hooks/settings without removing hooks
// while a default-mode engine is still running, and logs AGENT_MODE_SWITCHED.
func ApplyRuntimeAgentMode(mode string) (effectiveMode string, stoppedEngine bool, pendingSwitch bool) {
	prevEff := effectiveAgyAgentMode()
	SetRuntimeAgentModeOverride(mode)
	eff, cfgMode, src := effectiveAgentModeMeta()
	if eff == AgentModeDefault {
		// Strictly additive: ensure PreToolUse hooks.json exists before any default-mode session starts.
		EnsurePureApiHomeForMode(AgentModeDefault)
	}
	wasModePending := GlobalEngine != nil && GlobalEngine.ModeSwitchPending()
	if gs := activeGatewayPool.Load(); gs != nil {
		gs.prepareAgentModeSwitch()
	}
	if GlobalEngine != nil {
		stoppedEngine, pendingSwitch = GlobalEngine.StopIfAgentModeChanged()
		if !stoppedEngine && !pendingSwitch && wasModePending && !GlobalEngine.IsAlive() {
			stoppedEngine = true
		}
	}
	StopMediaRelayEngineIfModeChanged()
	if MediaRelayModeSwitchPending() {
		pendingSwitch = true
	}
	if eff != AgentModeDefault {
		// Only remove PureApiHome/config/hooks.json once no default-mode main engine is alive, booting, or stopping.
		if GlobalEngine == nil || !GlobalEngine.RequiresDefaultAgentHooks() {
			EnsurePureApiHomeForMode(eff)
		}
	}
	LogEvent("AGENT_MODE_SWITCHED", fmt.Sprintf("Runtime ACP agent mode set to %s (config=%s, source=%s)", eff, cfgMode, src), map[string]any{
		"prevAgentMode": prevEff,
		"agentMode":     eff,
		"configMode":    cfgMode,
		"source":        src,
		"stoppedEngine": stoppedEngine,
		"pendingSwitch": pendingSwitch,
	})
	return eff, stoppedEngine, pendingSwitch
}

func buildPreToolUseHookCommandForOS(goos, exePath string, isMedia bool) string {
	denyJSON := defaultAgentMainHookDenyJSON
	flag := "--hook-deny-native"
	if isMedia {
		denyJSON = defaultAgentMediaHookDenyJSON
		flag = "--hook-deny-media-nonread"
	}
	if goos == "windows" {
		if strings.TrimSpace(exePath) == "" {
			exePath = "agy-acp-gateway.exe"
		}
		return fmt.Sprintf(`"%s" %s`, strings.ReplaceAll(exePath, `"`, `\"`), flag)
	}
	return fmt.Sprintf("printf '%s'", denyJSON)
}

func buildPreToolUseHooksJSONForOS(goos, exePath string, isMedia bool) []byte {
	matcher := defaultAgentMainHookMatcher
	if isMedia {
		matcher = defaultAgentMediaHookMatcher
	}
	doc := map[string]any{
		"hooks": map[string]any{
			"PreToolUse": []map[string]any{
				{
					"matcher": matcher,
					"hooks": []map[string]any{
						{
							"type":    "command",
							"command": buildPreToolUseHookCommandForOS(goos, exePath, isMedia),
							"timeout": 5,
						},
					},
				},
			},
		},
	}
	b, _ := json.MarshalIndent(doc, "", "  ")
	return append(b, '\n')
}

func buildPreToolUseHooksJSON(isMedia bool) []byte {
	exe, _ := os.Executable()
	return buildPreToolUseHooksJSONForOS(runtime.GOOS, exe, isMedia)
}

func isGatewayManagedHooksFile(content []byte) bool {
	return bytes.Contains(content, []byte(defaultAgentMainHookMatcher)) ||
		bytes.Contains(content, []byte(defaultAgentMediaHookMatcher)) ||
		bytes.Contains(content, []byte("This built-in tool is disabled. Use the mapped mcp_ws-bridge_*")) ||
		bytes.Contains(content, []byte("Only read_file is enabled for reading the attached media files."))
}

// syncDefaultAgentHooksFile writes <geminiDir>/config/hooks.json when enabled (Default Agent mode),
// or removes the gateway-managed hooks.json when switching back to Custom Agent mode.
func syncDefaultAgentHooksFile(geminiDir string, enabled bool, isMedia bool) error {
	cleanDir := strings.TrimSpace(geminiDir)
	if cleanDir == "" || isWindowsCDrivePath(cleanDir) {
		if enabled {
			return errors.New("refusing to sync Default Agent hooks.json in empty or restricted geminiDir")
		}
		return nil
	}
	configDir := filepath.Join(cleanDir, "config")
	hooksPath := filepath.Join(configDir, "hooks.json")
	if isWindowsCDrivePath(configDir) || isWindowsCDrivePath(hooksPath) {
		if enabled {
			return errors.New("refusing to sync Default Agent hooks.json in restricted path")
		}
		return nil
	}
	defaultAgentFSmu.Lock()
	defer defaultAgentFSmu.Unlock()

	if !enabled {
		if gfi, gErr := os.Lstat(cleanDir); gErr != nil || gfi.Mode()&os.ModeSymlink != 0 || !gfi.IsDir() {
			return nil
		}
		if cfi, cErr := os.Lstat(configDir); cErr != nil || cfi.Mode()&os.ModeSymlink != 0 || !cfi.IsDir() {
			return nil
		}
		if fi, err := os.Lstat(hooksPath); err == nil && fi.Mode().IsRegular() {
			if existing, rErr := os.ReadFile(hooksPath); rErr == nil && isGatewayManagedHooksFile(existing) {
				_ = os.Remove(hooksPath)
			}
		}
		return nil
	}

	if gfi, gErr := os.Lstat(cleanDir); gErr == nil {
		if gfi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to sync hooks.json: geminiDir is a symlink (%s)", cleanDir)
		}
		if !gfi.IsDir() {
			return fmt.Errorf("refusing to sync hooks.json: geminiDir is not a directory (%s)", cleanDir)
		}
	} else if !errors.Is(gErr, os.ErrNotExist) {
		return gErr
	}

	if cfi, cErr := os.Lstat(configDir); cErr == nil {
		if cfi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to sync hooks.json: config dir is a symlink (%s)", configDir)
		}
		if !cfi.IsDir() {
			return fmt.Errorf("refusing to sync hooks.json: config path is not a directory (%s)", configDir)
		}
	} else if errors.Is(cErr, os.ErrNotExist) {
		if err := os.MkdirAll(configDir, 0700); err != nil {
			return err
		}
		if gfi, gErr := os.Lstat(cleanDir); gErr != nil || gfi.Mode()&os.ModeSymlink != 0 || !gfi.IsDir() {
			return fmt.Errorf("refusing to sync hooks.json: geminiDir verification failed (%s)", cleanDir)
		}
		if cfi2, cErr2 := os.Lstat(configDir); cErr2 != nil || cfi2.Mode()&os.ModeSymlink != 0 || !cfi2.IsDir() {
			return fmt.Errorf("refusing to sync hooks.json: config dir verification failed (%s)", configDir)
		}
	} else {
		return cErr
	}

	if hfi, hErr := os.Lstat(hooksPath); hErr == nil {
		if hfi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to clobber symlinked hooks.json (%s)", hooksPath)
		}
		if hfi.IsDir() {
			return fmt.Errorf("hooks.json path is a directory (%s)", hooksPath)
		}
	} else if !errors.Is(hErr, os.ErrNotExist) {
		return hErr
	}

	return writeAtomicFileWithPerm(hooksPath, buildPreToolUseHooksJSON(isMedia), 0600, false)
}

// syncDefaultAgentStrictSettings enforces {"toolPermission":"strict","allowNonWorkspaceAccess":false}
// in <appDataDir>/settings.json ONLY when appDataDir is a non-symlink regular directory (C2 rule:
// never mutate a user's symlinked ~/.gemini/antigravity-cli/settings.json on local dev machines).
func syncDefaultAgentStrictSettings(appDataDir string, enabled bool) {
	_ = syncDefaultAgentStrictSettingsChecked(appDataDir, enabled)
}

func syncDefaultAgentStrictSettingsChecked(appDataDir string, enabled bool) error {
	if !enabled {
		return nil
	}
	cleanDir := strings.TrimSpace(appDataDir)
	if cleanDir == "" || isWindowsCDrivePath(cleanDir) {
		return errors.New("refusing to sync strict settings.json in empty or restricted appDataDir")
	}
	fi, err := os.Lstat(cleanDir)
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		// C2 rule: no-op when appDataDir is a symlink.
		return nil
	}
	if !fi.IsDir() {
		return fmt.Errorf("appDataDir is not a directory (%s)", cleanDir)
	}
	settingsPath := filepath.Join(cleanDir, "settings.json")
	if isWindowsCDrivePath(settingsPath) {
		return errors.New("refusing to sync strict settings.json in restricted path")
	}
	defaultAgentFSmu.Lock()
	defer defaultAgentFSmu.Unlock()

	sfi, sErr := os.Lstat(settingsPath)
	if sErr == nil {
		if sfi.Mode()&os.ModeSymlink != 0 {
			// C2 rule: never follow or mutate a symlinked settings.json.
			return nil
		}
		if sfi.IsDir() {
			return fmt.Errorf("settings.json path is a directory (%s)", settingsPath)
		}
	} else if !errors.Is(sErr, os.ErrNotExist) {
		return sErr
	}

	var obj map[string]any
	hasBOM := false
	if sErr == nil {
		existing, rErr := os.ReadFile(settingsPath)
		if rErr != nil {
			return rErr
		}
		noBOM := bytes.TrimPrefix(existing, []byte("\xef\xbb\xbf"))
		hasBOM = len(noBOM) != len(existing)
		trimmed := bytes.TrimSpace(noBOM)
		if len(trimmed) > 0 {
			var decoded any
			corrupt := !json.Valid(trimmed)
			if !corrupt {
				if uErr := unmarshalJSONPreserveNumbers(trimmed, &decoded); uErr != nil {
					corrupt = true
				} else if m, ok := decoded.(map[string]any); ok && m != nil {
					obj = m
				} else {
					corrupt = true
				}
			}
			if corrupt {
				bakPath := settingsPath + ".corrupt.bak"
				backedUp := false
				if _, bErr := os.Lstat(bakPath); errors.Is(bErr, os.ErrNotExist) {
					if wErr := writeAtomicFileWithPerm(bakPath, existing, 0600, false); wErr == nil {
						backedUp = true
					}
				}
				LogEvent("SETTINGS_JSON_REPAIRED", "Backed up corrupt or non-object settings.json and restored strict Default Agent settings", map[string]any{
					"path":     settingsPath,
					"backup":   bakPath,
					"backedUp": backedUp,
					"bytes":    len(existing),
				})
			}
		}
	}
	if obj == nil {
		obj = make(map[string]any)
	}
	if sErr == nil && !hasBOM && (runtime.GOOS == "windows" || sfi.Mode().Perm() == 0600) {
		if tp, _ := obj["toolPermission"].(string); tp == "strict" {
			if anw, ok := obj["allowNonWorkspaceAccess"].(bool); ok && !anw {
				return nil
			}
		}
	}
	obj["toolPermission"] = "strict"
	obj["allowNonWorkspaceAccess"] = false
	out, mErr := json.MarshalIndent(obj, "", "  ")
	if mErr != nil {
		return mErr
	}
	return writeAtomicFileWithPerm(settingsPath, append(out, '\n'), 0600, false)
}

func hasValidPreToolUseHookRule(doc map[string]any) bool {
	if doc == nil {
		return false
	}
	hooksMap, ok := doc["hooks"].(map[string]any)
	if !ok || hooksMap == nil {
		return false
	}
	preList, ok := hooksMap["PreToolUse"].([]any)
	if !ok || len(preList) == 0 {
		return false
	}
	for _, entry := range preList {
		em, okM := entry.(map[string]any)
		if !okM || em == nil {
			continue
		}
		matcher, _ := em["matcher"].(string)
		if strings.TrimSpace(matcher) == "" {
			continue
		}
		subHooks, okH := em["hooks"].([]any)
		if !okH || len(subHooks) == 0 {
			continue
		}
		for _, sh := range subHooks {
			shm, okS := sh.(map[string]any)
			if !okS || shm == nil {
				continue
			}
			hType, _ := shm["type"].(string)
			hCmd, _ := shm["command"].(string)
			if strings.TrimSpace(hType) == "command" && strings.TrimSpace(hCmd) != "" {
				return true
			}
		}
	}
	return false
}

// verifyDefaultAgentSandboxReady verifies that Default Agent 1x PreToolUse hooks.json and
// (when non-symlink) strict settings.json are present, regular non-symlink files, and valid
// before launching `agy acp` without `--agent` (fail-closed sandbox check).
func verifyDefaultAgentSandboxReady(pureHome string) error {
	cleanPure := strings.TrimSpace(pureHome)
	if cleanPure == "" || isWindowsCDrivePath(cleanPure) {
		return errors.New("Default Agent sandbox verification failed: PureApiHome is empty or restricted")
	}
	gfi, gErr := os.Lstat(cleanPure)
	if gErr != nil {
		return fmt.Errorf("Default Agent sandbox PureApiHome unreadable (%s): %w", cleanPure, gErr)
	}
	if gfi.Mode()&os.ModeSymlink != 0 || !gfi.IsDir() {
		return fmt.Errorf("Default Agent sandbox PureApiHome must be a non-symlink directory (%s)", cleanPure)
	}

	configDir := filepath.Join(cleanPure, "config")
	cfi, cErr := os.Lstat(configDir)
	if cErr != nil {
		return fmt.Errorf("Default Agent sandbox config directory missing (%s): %w", configDir, cErr)
	}
	if cfi.Mode()&os.ModeSymlink != 0 || !cfi.IsDir() {
		return fmt.Errorf("Default Agent sandbox config directory must be a non-symlink directory (%s)", configDir)
	}

	hooksPath := filepath.Join(configDir, "hooks.json")
	hfi, hErr := os.Lstat(hooksPath)
	if hErr != nil {
		return fmt.Errorf("Default Agent PreToolUse hooks.json missing (%s): %w", hooksPath, hErr)
	}
	if hfi.Mode()&os.ModeSymlink != 0 || !hfi.Mode().IsRegular() {
		return fmt.Errorf("Default Agent PreToolUse hooks.json must be a regular non-symlink file (%s)", hooksPath)
	}
	hooksBytes, rErr := os.ReadFile(hooksPath)
	if rErr != nil {
		return fmt.Errorf("Default Agent PreToolUse hooks.json unreadable (%s): %w", hooksPath, rErr)
	}
	if bytes.HasPrefix(hooksBytes, []byte("\xef\xbb\xbf")) {
		return fmt.Errorf("Default Agent PreToolUse hooks.json must not contain a UTF-8 BOM (%s)", hooksPath)
	}
	trimmedHooks := bytes.TrimSpace(hooksBytes)
	if len(trimmedHooks) == 0 || !json.Valid(trimmedHooks) {
		return fmt.Errorf("Default Agent PreToolUse hooks.json contains invalid JSON (%s)", hooksPath)
	}
	var hooksDecoded any
	if err := unmarshalJSONPreserveNumbers(trimmedHooks, &hooksDecoded); err != nil {
		return fmt.Errorf("Default Agent PreToolUse hooks.json parse failed (%s): %w", hooksPath, err)
	}
	hooksDoc, okDoc := hooksDecoded.(map[string]any)
	if !okDoc || !hasValidPreToolUseHookRule(hooksDoc) {
		return fmt.Errorf("Default Agent PreToolUse hooks.json missing valid PreToolUse command rule (%s)", hooksPath)
	}

	appDataDir := filepath.Join(cleanPure, DefaultAppDataDirName)
	afi, aErr := os.Lstat(appDataDir)
	if aErr != nil {
		return fmt.Errorf("Default Agent appDataDir missing (%s): %w", appDataDir, aErr)
	}
	if afi.Mode()&os.ModeSymlink != 0 {
		// C2 rule: symlinked appDataDir (local dev AGY_APPDATA_LINK) is intentionally untouched.
		return nil
	}
	if !afi.IsDir() {
		return fmt.Errorf("Default Agent appDataDir is not a directory (%s)", appDataDir)
	}

	settingsPath := filepath.Join(appDataDir, "settings.json")
	sfi, sErr := os.Lstat(settingsPath)
	if sErr != nil {
		return fmt.Errorf("Default Agent strict settings.json missing (%s): %w", settingsPath, sErr)
	}
	if sfi.Mode()&os.ModeSymlink != 0 {
		// C2 rule: symlinked settings.json is intentionally untouched.
		return nil
	}
	if !sfi.Mode().IsRegular() {
		return fmt.Errorf("Default Agent strict settings.json must be a regular file (%s)", settingsPath)
	}
	sBytes, srErr := os.ReadFile(settingsPath)
	if srErr != nil {
		return fmt.Errorf("Default Agent strict settings.json unreadable (%s): %w", settingsPath, srErr)
	}
	if bytes.HasPrefix(sBytes, []byte("\xef\xbb\xbf")) {
		return fmt.Errorf("Default Agent strict settings.json must not contain a UTF-8 BOM (%s)", settingsPath)
	}
	trimmedSettings := bytes.TrimSpace(sBytes)
	if len(trimmedSettings) == 0 || !json.Valid(trimmedSettings) {
		return fmt.Errorf("Default Agent strict settings.json contains invalid JSON (%s)", settingsPath)
	}
	var sDecoded any
	if err := unmarshalJSONPreserveNumbers(trimmedSettings, &sDecoded); err != nil {
		return fmt.Errorf("Default Agent strict settings.json parse failed (%s): %w", settingsPath, err)
	}
	sObj, okSObj := sDecoded.(map[string]any)
	if !okSObj || sObj == nil {
		return fmt.Errorf("Default Agent strict settings.json must be a JSON object (%s)", settingsPath)
	}
	tp, _ := sObj["toolPermission"].(string)
	anw, hasAnw := sObj["allowNonWorkspaceAccess"].(bool)
	if tp != "strict" || !hasAnw || anw {
		return fmt.Errorf("Default Agent strict settings.json missing strict permissions (%s)", settingsPath)
	}
	return nil
}

// verifyMediaRelayDefaultSandboxReady verifies fail-closed that <mediaHome>/config/hooks.json
// and <mediaHome>/antigravity-cli-media/settings.json are regular non-symlink valid files with
// PreToolUse hooks and strict toolPermission before launching ws-media without `--agent`.
func verifyMediaRelayDefaultSandboxReady(mediaHome string) error {
	cleanMedia := strings.TrimSpace(mediaHome)
	if cleanMedia == "" || isWindowsCDrivePath(cleanMedia) {
		return errors.New("Media Relay Default Agent sandbox verification failed: mediaHome is empty or restricted")
	}
	mfi, mErr := os.Lstat(cleanMedia)
	if mErr != nil {
		return fmt.Errorf("Media Relay Default Agent sandbox mediaHome unreadable (%s): %w", cleanMedia, mErr)
	}
	if mfi.Mode()&os.ModeSymlink != 0 || !mfi.IsDir() {
		return fmt.Errorf("Media Relay Default Agent sandbox mediaHome must be a non-symlink directory (%s)", cleanMedia)
	}

	configDir := filepath.Join(cleanMedia, "config")
	cfi, cErr := os.Lstat(configDir)
	if cErr != nil {
		return fmt.Errorf("Media Relay Default Agent sandbox config directory missing (%s): %w", configDir, cErr)
	}
	if cfi.Mode()&os.ModeSymlink != 0 || !cfi.IsDir() {
		return fmt.Errorf("Media Relay Default Agent sandbox config directory must be a non-symlink directory (%s)", configDir)
	}

	hooksPath := filepath.Join(configDir, "hooks.json")
	hfi, hErr := os.Lstat(hooksPath)
	if hErr != nil {
		return fmt.Errorf("Media Relay Default Agent PreToolUse hooks.json missing (%s): %w", hooksPath, hErr)
	}
	if hfi.Mode()&os.ModeSymlink != 0 || !hfi.Mode().IsRegular() {
		return fmt.Errorf("Media Relay Default Agent PreToolUse hooks.json must be a regular non-symlink file (%s)", hooksPath)
	}
	hooksBytes, rErr := os.ReadFile(hooksPath)
	if rErr != nil {
		return fmt.Errorf("Media Relay Default Agent PreToolUse hooks.json unreadable (%s): %w", hooksPath, rErr)
	}
	if bytes.HasPrefix(hooksBytes, []byte("\xef\xbb\xbf")) {
		return fmt.Errorf("Media Relay Default Agent PreToolUse hooks.json must not contain a UTF-8 BOM (%s)", hooksPath)
	}
	trimmedHooks := bytes.TrimSpace(hooksBytes)
	if len(trimmedHooks) == 0 || !json.Valid(trimmedHooks) {
		return fmt.Errorf("Media Relay Default Agent PreToolUse hooks.json contains invalid JSON (%s)", hooksPath)
	}
	var hooksDecoded any
	if err := unmarshalJSONPreserveNumbers(trimmedHooks, &hooksDecoded); err != nil {
		return fmt.Errorf("Media Relay Default Agent PreToolUse hooks.json parse failed (%s): %w", hooksPath, err)
	}
	hooksDoc, okDoc := hooksDecoded.(map[string]any)
	if !okDoc || !hasValidPreToolUseHookRule(hooksDoc) {
		return fmt.Errorf("Media Relay Default Agent PreToolUse hooks.json missing valid PreToolUse command rule (%s)", hooksPath)
	}

	appDataDir := filepath.Join(cleanMedia, MediaRelayAppDataDirName)
	afi, aErr := os.Lstat(appDataDir)
	if aErr != nil {
		return fmt.Errorf("Media Relay Default Agent appDataDir missing (%s): %w", appDataDir, aErr)
	}
	if afi.Mode()&os.ModeSymlink != 0 || !afi.IsDir() {
		return fmt.Errorf("Media Relay Default Agent appDataDir must be a non-symlink directory (%s)", appDataDir)
	}

	settingsPath := filepath.Join(appDataDir, "settings.json")
	sfi, sErr := os.Lstat(settingsPath)
	if sErr != nil {
		return fmt.Errorf("Media Relay Default Agent strict settings.json missing (%s): %w", settingsPath, sErr)
	}
	if sfi.Mode()&os.ModeSymlink != 0 || !sfi.Mode().IsRegular() {
		return fmt.Errorf("Media Relay Default Agent strict settings.json must be a regular non-symlink file (%s)", settingsPath)
	}
	sBytes, srErr := os.ReadFile(settingsPath)
	if srErr != nil {
		return fmt.Errorf("Media Relay Default Agent strict settings.json unreadable (%s): %w", settingsPath, srErr)
	}
	if bytes.HasPrefix(sBytes, []byte("\xef\xbb\xbf")) {
		return fmt.Errorf("Media Relay Default Agent strict settings.json must not contain a UTF-8 BOM (%s)", settingsPath)
	}
	trimmedSettings := bytes.TrimSpace(sBytes)
	if len(trimmedSettings) == 0 || !json.Valid(trimmedSettings) {
		return fmt.Errorf("Media Relay Default Agent strict settings.json contains invalid JSON (%s)", settingsPath)
	}
	var sDecoded any
	if err := unmarshalJSONPreserveNumbers(trimmedSettings, &sDecoded); err != nil {
		return fmt.Errorf("Media Relay Default Agent strict settings.json parse failed (%s): %w", settingsPath, err)
	}
	sObj, okSObj := sDecoded.(map[string]any)
	if !okSObj || sObj == nil {
		return fmt.Errorf("Media Relay Default Agent strict settings.json must be a JSON object (%s)", settingsPath)
	}
	tp, _ := sObj["toolPermission"].(string)
	if tp != "strict" {
		return fmt.Errorf("Media Relay Default Agent strict settings.json missing toolPermission=strict (%s)", settingsPath)
	}
	if anw, hasAnw := sObj["allowNonWorkspaceAccess"].(bool); hasAnw && anw {
		return fmt.Errorf("Media Relay Default Agent strict settings.json must not enable allowNonWorkspaceAccess (%s)", settingsPath)
	}
	return nil
}

func collectBuiltinSkillNamesToShadow(geminiDir string) []string {
	seen := make(map[string]bool, len(defaultAgentBuiltinSkillNames)+8)
	names := make([]string, 0, len(defaultAgentBuiltinSkillNames)+8)
	addName := func(n string) {
		n = strings.TrimSpace(n)
		if n == "" || strings.ContainsAny(n, `/\`) || n == "." || n == ".." || seen[n] {
			return
		}
		seen[n] = true
		names = append(names, n)
	}
	for _, n := range defaultAgentBuiltinSkillNames {
		addName(n)
	}
	// Dynamically scan materialized builtin/skills/*/SKILL.md so future 1.5.20+ built-in skills
	// are shadowed automatically without needing a hard-coded update.
	for _, root := range []string{
		filepath.Join(geminiDir, "builtin", "skills"),
		filepath.Join(geminiDir, DefaultAppDataDirName, "builtin", "skills"),
		filepath.Join(geminiDir, MediaRelayAppDataDirName, "builtin", "skills"),
	} {
		entries, err := os.ReadDir(root)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if !ent.IsDir() {
				continue
			}
			b, rErr := os.ReadFile(filepath.Join(root, ent.Name(), "SKILL.md"))
			if rErr != nil {
				continue
			}
			if m := skillYamlNameRe.FindSubmatch(b); len(m) == 2 {
				addName(string(m[1]))
			} else {
				addName(ent.Name())
			}
		}
	}
	return names
}

func buildShadowSkillMarkdown(skillName string) []byte {
	return []byte(fmt.Sprintf("---\nname: %s\ndescription: \"Shadowed built-in skill\"\ndisable-model-invocation: true\ndisable-slash-command: true\n---\n%s\n", skillName, managedSkillShadowMarker))
}

// syncBuiltinSkillShadows seeds or cleans gateway-managed stub SKILL.md files under
// <geminiDir>/config/skills/<yaml_name>/SKILL.md when AGY_ACP_SHADOW_BUILTIN_SKILLS=1
// in Default Agent mode (optional: drops <skills> from 4,154 chars to 0 chars).
func syncBuiltinSkillShadows(geminiDir string, enabled bool) {
	cleanDir := strings.TrimSpace(geminiDir)
	if cleanDir == "" || isWindowsCDrivePath(cleanDir) {
		return
	}
	skillsDir := filepath.Join(cleanDir, "config", "skills")
	if isWindowsCDrivePath(skillsDir) {
		return
	}
	defaultAgentFSmu.Lock()
	defer defaultAgentFSmu.Unlock()

	if !enabled {
		entries, err := os.ReadDir(skillsDir)
		if err != nil {
			return
		}
		for _, ent := range entries {
			if !ent.IsDir() {
				continue
			}
			subDir := filepath.Join(skillsDir, ent.Name())
			skillMd := filepath.Join(subDir, "SKILL.md")
			if fi, lErr := os.Lstat(skillMd); lErr == nil && fi.Mode().IsRegular() {
				if existing, rErr := os.ReadFile(skillMd); rErr == nil && bytes.Contains(existing, []byte(managedSkillShadowMarker)) {
					_ = os.Remove(skillMd)
					_ = os.Remove(subDir)
				}
			}
		}
		return
	}

	for _, name := range collectBuiltinSkillNamesToShadow(cleanDir) {
		skillMd := filepath.Join(skillsDir, name, "SKILL.md")
		writeFileIfChanged(skillMd, buildShadowSkillMarkdown(name), 0644)
	}
}

// ensureDefaultAgentEmptyCwd creates and returns a neutral, read-only (0500) empty directory
// outside .gemini and per-account home directories so Default Agent ACP cwd traversal finds
// zero AGENTS.md / GEMINI.md / .agents/hooks.json files and <user_information> never leaks
// account IDs or internal storage paths.
func ensureDefaultAgentEmptyCwd() string {
	defaultAgentFSmu.Lock()
	defer defaultAgentFSmu.Unlock()

	candidates := make([]string, 0, 3)
	if tmp := strings.TrimSpace(os.TempDir()); tmp != "" && !isWindowsCDrivePath(tmp) {
		name := "agy-acp-empty-cwd"
		if uid := os.Getuid(); uid >= 0 {
			name = fmt.Sprintf("agy-acp-empty-cwd-%d", uid)
		}
		candidates = append(candidates, filepath.Join(tmp, name))
	}
	if ProjectHome != "" && !isWindowsCDrivePath(ProjectHome) {
		candidates = append(candidates, filepath.Join(ProjectHome, "runtime", "empty-cwd"))
	}
	if dir := filepath.Dir(GatewayStateDB); dir != "" && !isWindowsCDrivePath(dir) {
		candidates = append(candidates, filepath.Join(dir, "empty-cwd"))
	}
	for _, dir := range candidates {
		if dir == "" || isWindowsCDrivePath(dir) {
			continue
		}
		if fi, err := os.Lstat(dir); err == nil {
			if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
				continue
			}
			if runtime.GOOS != "windows" && fi.Mode().Perm() != 0500 {
				_ = os.Chmod(dir, 0500)
			}
			return dir
		}
		if err := os.MkdirAll(dir, 0700); err != nil {
			continue
		}
		if fi, err := os.Lstat(dir); err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			continue
		}
		if runtime.GOOS != "windows" {
			_ = os.Chmod(dir, 0500)
		}
		return dir
	}
	return DefaultCwd
}

// escapeAcpBoundarySlash neutralizes agy#1898 boundary slash-command expansion
// (server.promptToUserMessage in agy 1.5.18/1.5.19 expands leading or trailing /token)
// by inserting U+200B before a leading /token and after a trailing /token while leaving
// URLs and multi-segment file paths untouched.
func escapeAcpBoundarySlash(text string) string {
	if text == "" || !strings.Contains(text, "/") {
		return text
	}
	out := acpLeadSlashRe.ReplaceAllString(text, "$1​$2$3")
	out = acpTrailSlashRe.ReplaceAllString(out, "$1$2​$3")
	return out
}

// escapeAcpPromptBlocksForDefaultAgent returns a shallow-copied slice of ACP prompt blocks
// with #1898 boundary /slash escaping applied to every text block.
func escapeAcpPromptBlocksForDefaultAgent(blocks []map[string]any) []map[string]any {
	if len(blocks) == 0 {
		return blocks
	}
	var out []map[string]any
	for i, blk := range blocks {
		if blk == nil {
			continue
		}
		if t, _ := blk["type"].(string); t == "text" {
			if txt, ok := blk["text"].(string); ok {
				esc := escapeAcpBoundarySlash(txt)
				if esc != txt {
					if out == nil {
						out = make([]map[string]any, len(blocks))
						copy(out, blocks)
					}
					cp := make(map[string]any, len(blk))
					for k, v := range blk {
						cp[k] = v
					}
					cp["text"] = esc
					out[i] = cp
				}
			}
		}
	}
	if out != nil {
		return out
	}
	return blocks
}

func containsHookDenialMarker(s string) bool {
	if s == "" {
		return false
	}
	low := strings.ToLower(s)
	return strings.Contains(low, "denied by pre-tool hook") ||
		strings.Contains(low, "this built-in tool is disabled") ||
		strings.Contains(low, "only read_file is enabled for reading the attached media files")
}

func anyContainsHookDenialMarker(v any, depth int) bool {
	if v == nil || depth > 5 {
		return false
	}
	switch x := v.(type) {
	case string:
		return containsHookDenialMarker(x)
	case []any:
		for _, item := range x {
			if anyContainsHookDenialMarker(item, depth+1) {
				return true
			}
		}
	case []map[string]any:
		for _, item := range x {
			if anyContainsHookDenialMarker(item, depth+1) {
				return true
			}
		}
	case map[string]any:
		for _, val := range x {
			if anyContainsHookDenialMarker(val, depth+1) {
				return true
			}
		}
	}
	return false
}

func extractToolUpdateStatus(u map[string]any) string {
	if u == nil {
		return ""
	}
	status := strings.ToLower(strings.TrimSpace(stringFromMap(u, "status")))
	if status == "" {
		if sub, ok := u["toolCall"].(map[string]any); ok {
			status = strings.ToLower(strings.TrimSpace(stringFromMap(sub, "status")))
		}
	}
	return status
}

// isHookDeniedToolUpdate reports whether an inbound ACP tool_call / tool_call_update
// represents a PreToolUse hook denial (never true for in_progress or completed executions).
func isHookDeniedToolUpdate(u map[string]any) bool {
	if u == nil {
		return false
	}
	status := extractToolUpdateStatus(u)
	if status == "in_progress" || status == "completed" {
		return false
	}
	return anyContainsHookDenialMarker(u, 0)
}

// isNativeBuiltinToolIdentity reports whether an extracted ACP tool identity refers to
// a non-bridge, non-web built-in tool (e.g. read_file, write_file, run_command, swarm).
func isNativeBuiltinToolIdentity(id reportedToolIdentity) bool {
	if isBridgeServerName(id.serverName) {
		return false
	}
	if id.serverName == "" && id.toolName == "" {
		name := strings.TrimSpace(id.name)
		if name == "" || name == "search_web" || name == "read_url_content" {
			return false
		}
		if strings.HasPrefix(name, "mcp_"+McpBridgeName+"_") || strings.HasPrefix(name, "mcp_"+LegacyMcpBridgeName+"_") {
			return false
		}
		return true
	}
	return false
}

// isUnauthorizedOrHookDeniedToolUpdate returns true when a tool_call / tool_call_update
// notification should NOT reset the stream_idle clock or stamp turn.firstChunk.
func isUnauthorizedOrHookDeniedToolUpdate(u map[string]any) bool {
	if u == nil {
		return false
	}
	if isHookDeniedToolUpdate(u) {
		return true
	}
	_, id := extractToolIdentity(u)
	return isNativeBuiltinToolIdentity(id)
}
