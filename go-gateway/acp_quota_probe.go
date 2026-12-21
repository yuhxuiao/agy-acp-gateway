package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"agy-acp-gateway-go/internal/acp"
)

// acpUsageProbeListener collects streaming agent_message_chunk text for an isolated
// in-ACP `/usage` probe session without touching GatewayServer sessions or SQLite state.
type acpUsageProbeListener struct {
	eng    *SharedAcpEngine
	mu     sync.Mutex
	chunks strings.Builder
	gen    uint64
}

func (l *acpUsageProbeListener) SetEngineGen(gen uint64) {
	l.mu.Lock()
	l.gen = gen
	l.mu.Unlock()
}

func (l *acpUsageProbeListener) HandleSessionTextChunk(updType, text string) {
	if updType != "agent_message_chunk" || text == "" {
		return
	}
	l.mu.Lock()
	l.chunks.WriteString(text)
	l.mu.Unlock()
}

func (l *acpUsageProbeListener) HandleSessionUpdate(u map[string]any) {
	if u == nil {
		return
	}
	updType, _ := u["sessionUpdate"].(string)
	if updType != "agent_message_chunk" {
		return
	}
	if content, ok := u["content"].(map[string]any); ok {
		if text, _ := content["text"].(string); text != "" {
			l.HandleSessionTextChunk(updType, text)
		}
	}
}

func (l *acpUsageProbeListener) HandlePermissionRequest(rpcID any, options []acp.PermissionOption, _ map[string]any) {
	eng := l.eng
	if eng == nil {
		eng = GlobalEngine
	}
	replyPermissionOutcomeWithEngine(eng, rpcID, options, false)
}

func (l *acpUsageProbeListener) OnEngineExited(_ string, _ uint64) {}

func (l *acpUsageProbeListener) Text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.chunks.String()
}

// buildQuotaUsageCLIArgs returns the official `agy [--gemini_dir ... --app_data_dir ...] usage --json`
// arguments, retiring legacy `-p /usage` (which triggered extra github.com/Clearcut requests).
func buildQuotaUsageCLIArgs(pureHome string) []string {
	return append(quotaAppDataArgs(pureHome), "usage", "--json")
}

// parseAdvertisedModelsFromConfigOptions extracts selectable model IDs and thought_level options
// from an ACP session/new response's configOptions (or legacy models.availableModels).
func parseAdvertisedModelsFromConfigOptions(rawRes json.RawMessage) (models []string, thoughtLevels []string) {
	if len(rawRes) == 0 {
		return nil, nil
	}
	var parsed struct {
		ConfigOptions []struct {
			ID      string `json:"id"`
			Options []struct {
				Value any `json:"value"`
			} `json:"options"`
		} `json:"configOptions"`
		Models *struct {
			AvailableModels []json.RawMessage `json:"availableModels"`
		} `json:"models"`
	}
	if json.Unmarshal(rawRes, &parsed) != nil {
		return nil, nil
	}
	seenModel := make(map[string]bool)
	seenTier := make(map[string]bool)
	for _, opt := range parsed.ConfigOptions {
		switch opt.ID {
		case "model":
			for _, item := range opt.Options {
				if item.Value == nil {
					continue
				}
				v := strings.TrimSpace(fmt.Sprint(item.Value))
				if v != "" && !seenModel[v] {
					seenModel[v] = true
					models = append(models, v)
				}
			}
		case "thought_level":
			for _, item := range opt.Options {
				if item.Value == nil {
					continue
				}
				v := strings.TrimSpace(fmt.Sprint(item.Value))
				if v != "" && !seenTier[v] {
					seenTier[v] = true
					thoughtLevels = append(thoughtLevels, v)
				}
			}
		}
	}
	if len(models) == 0 && parsed.Models != nil {
		for _, rawItem := range parsed.Models.AvailableModels {
			var strVal string
			if json.Unmarshal(rawItem, &strVal) == nil {
				v := strings.TrimSpace(strVal)
				if v != "" && !seenModel[v] {
					seenModel[v] = true
					models = append(models, v)
				}
				continue
			}
			var obj struct {
				ID      string `json:"id"`
				ModelID string `json:"modelId"`
				Value   any    `json:"value"`
			}
			if json.Unmarshal(rawItem, &obj) == nil {
				for _, cand := range []string{obj.ID, obj.ModelID, fmt.Sprint(obj.Value)} {
					v := strings.TrimSpace(cand)
					if v != "" && v != "<nil>" && !seenModel[v] {
						seenModel[v] = true
						models = append(models, v)
						break
					}
				}
			}
		}
	}
	return models, thoughtLevels
}

// inferPlanTierFromAdvertisedModels detects account tier cues from ACP session/new model list
// without spawning legacy `agy models` or `agy -p /credits`.
func inferPlanTierFromAdvertisedModels(models []string) string {
	hasCarbon := false
	for _, m := range models {
		low := strings.ToLower(strings.TrimSpace(m))
		if strings.Contains(low, "gemini-pro-orchestrator-g1-pro") {
			return "pro"
		}
		if low == "gemini-4-carbon" || strings.HasPrefix(low, "gemini-4-carbon-") {
			hasCarbon = true
		}
	}
	if hasCarbon {
		return "ultra"
	}
	return ""
}

var (
	acpUsageGroupLineRe  = regexp.MustCompile(`^\s*-\s*\*\*(.+?)\*\*\s*$`)
	acpUsageBucketLineRe = regexp.MustCompile(`^\s*-\s*([^:]+?):\s*([0-9]+(?:\.[0-9]+)?)%(?:\s*\(resets\s+([^)]+)\))?\s*$`)
)

// commonTZAbbrOffsets maps common timezone abbreviations emitted by agy's in-ACP `/usage`
// Markdown formatter when the subprocess TZ location does not match the parsed abbreviation.
var commonTZAbbrOffsets = map[string]int{
	"UTC":  0,
	"GMT":  0,
	"PST":  -8 * 3600,
	"PDT":  -7 * 3600,
	"MST":  -7 * 3600,
	"MDT":  -6 * 3600,
	"CDT":  -5 * 3600,
	"EST":  -5 * 3600,
	"EDT":  -4 * 3600,
	"CET":  1 * 3600,
	"CEST": 2 * 3600,
	"BST":  1 * 3600,
	"IST":  5*3600 + 30*60,
	"SGT":  8 * 3600,
	"HKT":  8 * 3600,
	"CST":  8 * 3600,
	"JST":  9 * 3600,
	"KST":  9 * 3600,
	"AEST": 10 * 3600,
	"AEDT": 11 * 3600,
}

func resolveSubprocessLocation(tzName string) *time.Location {
	tz := strings.TrimSpace(tzName)
	if tz != "" {
		if loc, err := time.LoadLocation(tz); err == nil && loc != nil {
			return loc
		}
	}
	return time.Local
}

func parseAcpUsageResetTime(raw string, subprocessLoc *time.Location) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC().Format(time.RFC3339)
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC().Format(time.RFC3339)
	}
	fields := strings.Fields(s)
	if len(fields) == 3 {
		dtPart := fields[0] + " " + fields[1]
		abbr := strings.ToUpper(strings.TrimSpace(fields[2]))
		if subprocessLoc != nil {
			if t, err := time.ParseInLocation("2006-01-02 15:04", dtPart, subprocessLoc); err == nil {
				locAbbr, _ := t.Zone()
				if strings.EqualFold(locAbbr, abbr) {
					return t.UTC().Format(time.RFC3339)
				}
			}
		}
		if off, ok := commonTZAbbrOffsets[abbr]; ok {
			fixed := time.FixedZone(abbr, off)
			if t, err := time.ParseInLocation("2006-01-02 15:04", dtPart, fixed); err == nil {
				return t.UTC().Format(time.RFC3339)
			}
		}
		if subprocessLoc != nil {
			if t, err := time.ParseInLocation("2006-01-02 15:04", dtPart, subprocessLoc); err == nil {
				return t.UTC().Format(time.RFC3339)
			}
		}
	}
	if len(fields) == 2 {
		loc := subprocessLoc
		if loc == nil {
			loc = time.UTC
		}
		if t, err := time.ParseInLocation("2006-01-02 15:04", s, loc); err == nil {
			return t.UTC().Format(time.RFC3339)
		}
	}
	return ""
}

func classifyAcpUsageBucketWindow(label string) string {
	low := strings.ToLower(strings.TrimSpace(label))
	switch {
	case strings.Contains(low, "week"):
		return "weekly"
	case strings.Contains(low, "five hour") || strings.Contains(low, "5 hour") || strings.Contains(low, "5-hour") || strings.Contains(low, "5h"):
		return "5h"
	default:
		return low
	}
}

func canonicalAcpUsageBucketID(groupName, window string) string {
	gLow := strings.ToLower(strings.TrimSpace(groupName))
	prefix := "quota"
	switch {
	case strings.Contains(gLow, "gemini"):
		prefix = "gemini"
	case strings.Contains(gLow, "claude") || strings.Contains(gLow, "gpt") || strings.Contains(gLow, "assistant") || strings.Contains(gLow, "third"):
		prefix = "3p"
	}
	if window != "" {
		return prefix + "-" + window
	}
	return prefix
}

// parseAcpUsageMarkdown parses official agy 1.6.1+ in-ACP `/usage` Markdown output into QuotaSnapshot.
// Returns (snap, true) only when a `### Quota` section with at least one valid group+bucket is parsed.
func parseAcpUsageMarkdown(md string, now time.Time, subprocessLoc *time.Location) (QuotaSnapshot, bool) {
	if strings.TrimSpace(md) == "" {
		return QuotaSnapshot{}, false
	}
	inQuota := false
	var groups []QuotaGroup
	curIdx := -1
	for _, rawLine := range strings.Split(md, "\n") {
		trimmed := strings.TrimSpace(rawLine)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			heading := strings.ToLower(strings.TrimSpace(strings.TrimLeft(trimmed, "#")))
			if heading == "quota" || strings.HasPrefix(heading, "quota ") {
				inQuota = true
				curIdx = -1
			} else {
				inQuota = false
				curIdx = -1
			}
			continue
		}
		if !inQuota {
			continue
		}
		if m := acpUsageGroupLineRe.FindStringSubmatch(rawLine); len(m) == 2 {
			gName := strings.TrimSpace(m[1])
			if gName == "" {
				continue
			}
			groups = append(groups, QuotaGroup{Name: gName})
			curIdx = len(groups) - 1
			continue
		}
		if curIdx >= 0 {
			if m := acpUsageBucketLineRe.FindStringSubmatch(rawLine); len(m) >= 3 {
				bName := strings.TrimSpace(m[1])
				pct, err := strconv.ParseFloat(strings.TrimSpace(m[2]), 64)
				if err != nil || math.IsNaN(pct) || math.IsInf(pct, 0) {
					continue
				}
				rem := pct / 100.0
				if rem < 0 {
					rem = 0
				} else if rem > 1 {
					rem = 1
				}
				used := math.Max(0, 1.0-rem)
				win := classifyAcpUsageBucketWindow(bName)
				resetISO := ""
				if len(m) >= 4 && strings.TrimSpace(m[3]) != "" {
					resetISO = parseAcpUsageResetTime(m[3], subprocessLoc)
				}
				groups[curIdx].Buckets = append(groups[curIdx].Buckets, QuotaBucket{
					ID:                canonicalAcpUsageBucketID(groups[curIdx].Name, win),
					Name:              bName,
					Window:            win,
					RemainingFraction: rem,
					UsedFraction:      used,
					ResetTime:         resetISO,
				})
			}
		}
	}
	validGroups := make([]QuotaGroup, 0, len(groups))
	for _, g := range groups {
		if len(g.Buckets) > 0 {
			validGroups = append(validGroups, g)
		}
	}
	if len(validGroups) == 0 {
		return QuotaSnapshot{}, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	return QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: now.UTC().Format(time.RFC3339),
		Groups:    validGroups,
	}, true
}

// fetchOfficialQuotaViaActiveACP runs an isolated 0-token `/usage` command over an already-running
// SharedAcpEngine (zero play.googleapis.com, zero github.com, zero extra root CLI spawn) and
// immediately closes the temporary session. Returns (snap, models, true, nil) on success, or
// (_, _, false, nil) when the active engine does not support in-ACP `/usage` (e.g. fakeacp).
func fetchOfficialQuotaViaActiveACP(ctx context.Context, eng *SharedAcpEngine, subprocessTZ string) (QuotaSnapshot, []string, bool, error) {
	if eng == nil || !eng.IsAlive() {
		return QuotaSnapshot{}, nil, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cwd := DefaultCwd
	if eng.ActiveAgentMode() == AgentModeDefault {
		if emptyCwd := strings.TrimSpace(ensureDefaultAgentEmptyCwd()); emptyCwd != "" {
			cwd = emptyCwd
		}
	}
	if strings.TrimSpace(cwd) == "" {
		cwd = os.TempDir()
	}
	rawNew, err := eng.RPCWithActivity(ctx, "session/new", map[string]any{
		"cwd":        cwd,
		"mcpServers": []any{},
	}, 12*time.Second, 15*time.Second, nil, time.Now())
	if err != nil {
		return QuotaSnapshot{}, nil, false, err
	}
	var newResp struct {
		SessionID string `json:"sessionId"`
	}
	if json.Unmarshal(rawNew, &newResp) != nil || strings.TrimSpace(newResp.SessionID) == "" {
		return QuotaSnapshot{}, nil, false, nil
	}
	sid := strings.TrimSpace(newResp.SessionID)
	models, _ := parseAdvertisedModelsFromConfigOptions(rawNew)

	listener := &acpUsageProbeListener{eng: eng}
	eng.RegisterListener(sid, listener)
	defer func() {
		_ = eng.CloseSession(sid)
		eng.UnregisterListener(sid)
	}()

	_, err = eng.RPCWithActivity(ctx, "session/prompt", map[string]any{
		"sessionId": sid,
		"prompt":    []map[string]any{{"type": "text", "text": "/usage"}},
	}, 10*time.Second, 12*time.Second, nil, time.Now())
	if err != nil {
		eng.CancelSession(sid)
		return QuotaSnapshot{}, models, false, err
	}
	md := listener.Text()
	loc := resolveSubprocessLocation(subprocessTZ)
	snap, ok := parseAcpUsageMarkdown(md, time.Now(), loc)
	if !ok {
		return QuotaSnapshot{}, models, false, nil
	}
	return snap, models, true, nil
}

// probeAccountModelsViaACP performs a 0-token ACP initialize + session/new handshake
// (using AGY_ACP_CLIENT_INFO_MODE, AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1, and buildAcpProbeCmdArgs)
// to read the live model catalog and thought_level options from configOptions without spawning
// root `agy models` (which leaks Clearcut telemetry to play.googleapis.com).
func probeAccountModelsViaACP(parentCtx context.Context, binPath, geminiDir, cwd string, cmdEnv []string) (models []string, thoughtLevels []string, rawSummary string, err error) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(parentCtx, 15*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, binPath, buildAcpProbeCmdArgs(geminiDir)...)
	if strings.TrimSpace(cwd) != "" {
		cmd.Dir = cwd
	}
	cmd.Env = cmdEnv
	configureQuotaSubprocess(cmd)
	var stderrBuf boundedTailBuffer
	stderrBuf.max = 4096
	cmd.Stderr = &stderrBuf

	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, "", err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, "", err
	}
	if err := cmd.Start(); err != nil {
		return nil, nil, "", err
	}

	type rpcResp struct {
		id     int64
		result json.RawMessage
		errRaw string
	}
	respCh := make(chan rpcResp, 8)
	readDone := make(chan error, 1)
	stopRead := make(chan struct{})
	go func() {
		br := bufio.NewReaderSize(stdoutPipe, 64*1024)
		var buf []byte
		for {
			line, nextBuf, rErr := readJSONRPCLineReuse(br, 8*1024*1024, buf)
			buf = nextBuf
			if len(line) > 0 {
				var msg struct {
					ID     any             `json:"id"`
					Method string          `json:"method"`
					Result json.RawMessage `json:"result"`
					Error  json.RawMessage `json:"error"`
				}
				// Only match JSON-RPC replies (Method == ""); ignore server-initiated requests.
				if json.Unmarshal(line, &msg) == nil && msg.ID != nil && msg.Method == "" {
					if numID, ok := toInt(msg.ID); ok {
						r := rpcResp{id: int64(numID), result: append(json.RawMessage(nil), msg.Result...)}
						if len(msg.Error) > 0 && string(msg.Error) != "null" {
							r.errRaw = string(msg.Error)
						}
						select {
						case respCh <- r:
						case <-stopRead:
							readDone <- nil
							return
						}
					}
				}
			}
			if rErr != nil {
				readDone <- rErr
				return
			}
		}
	}()

	defer func() {
		close(stopRead)
		_ = stdinPipe.Close()
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		}
		// Drain stdout reader goroutine BEFORE cmd.Wait() to satisfy os/exec.Cmd.StdoutPipe contract.
		select {
		case <-readDone:
		case <-time.After(1200 * time.Millisecond):
			if cmd.Process != nil {
				_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			}
			select {
			case <-readDone:
			case <-time.After(800 * time.Millisecond):
			}
		}
		_ = cmd.Wait()
	}()

	callRPC := func(id int64, method string, params any) (json.RawMessage, error) {
		payload, mErr := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"method":  method,
			"params":  params,
		})
		if mErr != nil {
			return nil, mErr
		}
		if _, wErr := stdinPipe.Write(append(payload, '\n')); wErr != nil {
			return nil, wErr
		}
		for {
			select {
			case resp := <-respCh:
				if resp.id != id {
					continue
				}
				if resp.errRaw != "" {
					return nil, errors.New(resp.errRaw)
				}
				return resp.result, nil
			case rErr := <-readDone:
				detail := strings.TrimSpace(stderrBuf.String())
				if detail != "" {
					return nil, fmt.Errorf("ACP probe exited (%v): %s", rErr, detail)
				}
				return nil, fmt.Errorf("ACP probe exited before %s reply: %v", method, rErr)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}

	clientVer := detectAgySemver(binPath)
	if _, err = callRPC(1, "initialize", buildAcpInitializeParams(clientVer)); err != nil {
		return nil, nil, strings.TrimSpace(stderrBuf.String()), err
	}
	probeCwd := cwd
	if strings.TrimSpace(probeCwd) == "" {
		probeCwd = os.TempDir()
	}
	rawNew, err := callRPC(2, "session/new", map[string]any{
		"cwd":        probeCwd,
		"mcpServers": []any{},
	})
	if err != nil {
		return nil, nil, strings.TrimSpace(stderrBuf.String()), err
	}
	models, thoughtLevels = parseAdvertisedModelsFromConfigOptions(rawNew)
	var newObj struct {
		SessionID string `json:"sessionId"`
	}
	if json.Unmarshal(rawNew, &newObj) == nil && strings.TrimSpace(newObj.SessionID) != "" {
		_, _ = callRPC(3, "session/close", map[string]any{"sessionId": strings.TrimSpace(newObj.SessionID)})
	}
	return models, thoughtLevels, strings.Join(models, "\n"), nil
}
