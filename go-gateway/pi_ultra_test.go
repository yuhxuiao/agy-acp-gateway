package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func TestPiUltraModelResolutionAndIsolation(t *testing.T) {
	cases := []struct {
		in           string
		wantOK       bool
		wantID       string
		wantUpstream string
		wantTier     string
	}{
		{"pi-ultra/gemini-4-neon", true, "pi-ultra/gemini-4-neon", "gemini-4-neon", "medium"},
		{"pi-ultra/gemini-4-carbon-high", true, "pi-ultra/gemini-4-carbon", "gemini-4-carbon", "high"},
		{"pi-ultra/gemini-4-carbon-xhigh", true, "pi-ultra/gemini-4-carbon", "gemini-4-carbon", "high"},
		{"pi-ultra/gemini-4-hydrogen:xhigh", true, "pi-ultra/gemini-4-hydrogen", "gemini-4-hydrogen", "xhigh"},
		{"pi-ultra/gemini-helium", true, "pi-ultra/gemini-helium", "gemini-helium", "medium"},
		{"pi-ultra/gemini-helium-minimal", true, "pi-ultra/gemini-helium", "gemini-helium", "minimal"},
		{"pi-ultra/gemini-helium-xhigh", true, "pi-ultra/gemini-helium", "gemini-helium", "xhigh"},
		{"pi-ultra/helium", true, "pi-ultra/gemini-helium", "gemini-helium", "medium"},
		{"pi-ultra/helium-xhigh", true, "pi-ultra/gemini-helium", "gemini-helium", "xhigh"},
		{"pi-ultra/gemini-4-helium-low", true, "pi-ultra/gemini-helium", "gemini-helium", "low"},
		{"pi-ultra/gemini-4-neon-minimal", true, "pi-ultra/gemini-4-neon", "gemini-4-neon", "low"},
		{"pi-ultra/gemini-3.5-flash-lite-minimal", true, "pi-ultra/gemini-3.5-flash-lite", "gemini-3.5-flash-lite", "minimal"},
		{"models/pi-ultra/gemini-4-neon", true, "pi-ultra/gemini-4-neon", "gemini-4-neon", "medium"},
		{"pi-ultra/neon", true, "pi-ultra/gemini-4-neon", "gemini-4-neon", "medium"},
		{"pi-ultra/flash-lite", true, "pi-ultra/gemini-3.5-flash-lite", "gemini-3.5-flash-lite", "low"},
		// Non pi-ultra models MUST NEVER be intercepted
		{"gemini-4-neon", false, "", "", ""},
		{"gemini-4-carbon", false, "", "", ""},
		{"gemini-helium", false, "", "", ""},
		{"claude-opus-4-6", false, "", "", ""},
		{"pi-ultra/nonexistent-model", false, "", "", ""},
	}
	for _, tc := range cases {
		sel, ok := ResolvePiUltraModel(tc.in)
		if ok != tc.wantOK {
			t.Fatalf("ResolvePiUltraModel(%q) ok=%v, want %v", tc.in, ok, tc.wantOK)
		}
		if !ok {
			continue
		}
		if sel.Spec.ID != tc.wantID || sel.Spec.UpstreamModel != tc.wantUpstream || sel.ThinkingLevel != tc.wantTier {
			t.Fatalf("ResolvePiUltraModel(%q) = (%s, %s, %s), want (%s, %s, %s)",
				tc.in, sel.Spec.ID, sel.Spec.UpstreamModel, sel.ThinkingLevel,
				tc.wantID, tc.wantUpstream, tc.wantTier)
		}
	}

	if d := parsePiAllowanceResetDuration("Monthly Google AI Ultra allowance reached (resets in 2d 5h)"); d != (2*24+5)*time.Hour {
		t.Fatalf("parsePiAllowanceResetDuration(2d 5h) = %v", d)
	}
	if d := parsePiAllowanceResetDuration("resets in 3h 20m"); d != 3*time.Hour+20*time.Minute {
		t.Fatalf("parsePiAllowanceResetDuration(3h 20m) = %v", d)
	}
	if d := parsePiAllowanceResetDuration("resets in 45m"); d != 45*time.Minute {
		t.Fatalf("parsePiAllowanceResetDuration(45m) = %v", d)
	}
}

func writeFakePiBinary(t *testing.T, dir string) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake POSIX pi script runs on Linux/macOS")
	}
	script := `#!/usr/bin/env python3
import json, os, sys, time, urllib.request

args = sys.argv[1:]
agent_dir = ""
pos = []
i = 0
while i < len(args):
    if args[i] == "--agent-dir" and i + 1 < len(args):
        agent_dir = args[i + 1]
        i += 2
        continue
    pos.append(args[i])
    i += 1

if "--version" in pos:
    print("1.10.0-fake")
    sys.exit(0)

if len(pos) >= 2 and pos[0] == "auth" and pos[1] == "check":
    ready = True
    if agent_dir:
        ready = os.path.exists(os.path.join(agent_dir, "auth.ready"))
    status = "ready" if ready else "not_ready"
    payload = {"status": status, "provider": "google-ai-ultra", "authType": "oauth" if ready else "none"}
    if not ready:
        payload["reason"] = "credentials_not_configured"
    print(json.dumps(payload))
    sys.exit(0)

if len(pos) >= 2 and pos[0] == "auth" and pos[1] == "print-bearer-token":
    ready = True
    tok = "ya29.fake-default-secret-token"
    if agent_dir:
        ready = os.path.exists(os.path.join(agent_dir, "auth.ready"))
        tok = "ya29.fake-secret-" + os.path.basename(agent_dir)
        if os.path.exists(os.path.join(agent_dir, "short_ttl_oauth")) and ("--min-expiry" not in pos or "1m" not in pos):
            sys.stderr.write("Error: Failed to resolve credential\n")
            sys.exit(1)
        if os.path.exists(os.path.join(agent_dir, "reject_min_expiry_flag")) and "--min-expiry" in pos:
            sys.stderr.write("Unknown option --min-expiry for \"auth print-bearer-token\".\n")
            sys.exit(1)
    if not ready:
        sys.stderr.write("credentials not configured\n")
        sys.exit(1)
    print(tok)
    sys.exit(0)

if len(pos) >= 2 and pos[0] == "auth" and pos[1] == "login":
    sys.stdout.write("Open this URL to sign in:\n")
    sys.stdout.write("  https://accounts.google.com/o/oauth2/v2/auth?client_id=fake&state=ok123\n")
    sys.stdout.write("Paste callback URL: ")
    sys.stdout.flush()
    line = sys.stdin.readline().strip()
    if "code=" not in line:
        sys.stderr.write("invalid callback URL\n")
        sys.exit(1)
    if agent_dir:
        os.makedirs(agent_dir, exist_ok=True)
        with open(os.path.join(agent_dir, "auth.ready"), "w") as f:
            f.write("ok\n")
    sys.stdout.write("Google AI Ultra plan connected.\n")
    sys.stdout.flush()
    sys.exit(0)

if "--mode" in args and "rpc" in args:
    ctrl_url = os.environ.get("PI_BRIDGE_CONTROL_URL", "")
    ctrl_tok = os.environ.get("PI_BRIDGE_TOKEN", "")
    model = "gemini-3.5-flash-lite"
    thinking = "low"
    for i, a in enumerate(args):
        if a == "--model" and i + 1 < len(args):
            model = args[i + 1]
        elif a == "--thinking" and i + 1 < len(args):
            thinking = args[i + 1]

    def emit(obj):
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()

    def post_bridge(path, payload):
        req = urllib.request.Request(
            ctrl_url + path,
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json", "X-Bridge-Token": ctrl_tok},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))

    if agent_dir and os.path.exists(os.path.join(agent_dir, "slow_startup")):
        time.sleep(2.5)

    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        cmd = json.loads(raw)
        cid = cmd.get("id", "")
        ctype = cmd.get("type", "")
        if ctype == "get_state":
            emit({"type": "response", "id": cid, "command": "get_state", "success": True, "data": {"model": model, "thinkingLevel": thinking}})
        elif ctype == "set_auto_retry":
            if agent_dir:
                try:
                    os.makedirs(agent_dir, exist_ok=True)
                    with open(os.path.join(agent_dir, "auto_retry_setting.txt"), "w") as f:
                        f.write("true" if cmd.get("enabled") else "false")
                except Exception:
                    pass
            emit({"type": "response", "id": cid, "command": "set_auto_retry", "success": True})
        elif ctype == "new_session":
            if agent_dir and os.path.exists(os.path.join(agent_dir, "wedge_rpc_handshake_once")):
                try:
                    os.remove(os.path.join(agent_dir, "wedge_rpc_handshake_once"))
                except OSError:
                    pass
                time.sleep(5.0)
                continue
            emit({"type": "response", "id": cid, "command": "new_session", "success": True})
        elif ctype == "set_model":
            model = cmd.get("modelId", model)
            emit({"type": "response", "id": cid, "command": "set_model", "success": True})
        elif ctype == "set_thinking_level":
            thinking = cmd.get("level", thinking)
            emit({"type": "response", "id": cid, "command": "set_thinking_level", "success": True})
        elif ctype == "abort":
            emit({"type": "response", "id": cid, "command": "abort", "success": True})
        elif ctype == "prompt":
            if agent_dir and os.path.exists(os.path.join(agent_dir, "wedge_rpc_handshake_once")):
                try:
                    os.remove(os.path.join(agent_dir, "wedge_rpc_handshake_once"))
                except OSError:
                    pass
                time.sleep(5.0)
                continue
            emit({"type": "response", "id": cid, "command": "prompt", "success": True})
            cfg = post_bridge("/turn-config", {})
            sys_p = cfg.get("systemPrompt", "")
            tools = cfg.get("tools", []) or []
            inject = cfg.get("injectMessages", []) or []
            msg = cmd.get("message", "")
            imgs = cmd.get("images", []) or []

            if "TRIGGER_429_MONTHLY" in msg or (agent_dir and os.path.exists(os.path.join(agent_dir, "fail_429"))):
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "error",
                    "errorMessage": "Monthly Google AI Ultra allowance reached (resets in 2d 4h)",
                    "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                    "content": []
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if "TRIGGER_403_TOS" in msg or (agent_dir and os.path.exists(os.path.join(agent_dir, "fail_403_tos"))):
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "error",
                    "errorMessage": "Access denied: violation of Terms of Service",
                    "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                    "content": []
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if agent_dir and os.path.exists(os.path.join(agent_dir, "fail_401")):
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "error",
                    "errorMessage": "401 invalid_grant: run /login",
                    "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                    "content": []
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if agent_dir and os.path.exists(os.path.join(agent_dir, "fail_location")):
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "error",
                    "errorMessage": "400 This API is not available in your current location. See https://aistudio.google.com/docs/available-regions.",
                    "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                    "content": []
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if agent_dir and os.path.exists(os.path.join(agent_dir, "fail_503")):
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "error",
                    "errorMessage": "503 gemini-4-neon is currently experiencing high demand, spikes in demand are usually temporary. Please try again later.",
                    "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                    "content": []
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if agent_dir and os.path.exists(os.path.join(agent_dir, "fail_malformed")):
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "error",
                    "errorMessage": "Model generated a malformed response that could not be parsed. Please retry the request.",
                    "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                    "content": []
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if agent_dir and os.path.exists(os.path.join(agent_dir, "crash_mid_turn")):
                sys.exit(2)

            if "TRIGGER_SLOW_FIRST_TOKEN" in msg:
                time.sleep(0.22)
                emit({"type": "message_update", "assistantMessageEvent": {"type": "thinking_delta", "contentIndex": 0, "delta": "deep-thought"}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 1, "delta": "SLOW_OK"}})
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "stop",
                    "usage": {"input": 40, "output": 10, "cacheRead": 20, "cacheWrite": 0, "reasoning": 5, "totalTokens": 75},
                    "content": [{"type": "thinking", "thinking": "deep-thought"}, {"type": "text", "text": "SLOW_OK"}]
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if "TRIGGER_SLOW_PRE_START_ERROR" in msg:
                time.sleep(0.18)
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "error",
                    "errorMessage": "503 slow upstream demand spike",
                    "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                    "content": []
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if "TRIGGER_HANG_AFTER_ABORT" in msg:
                # Return to stdin loop without emitting agent_settled so the abort command
                # succeeds immediately while the turn never settles (exercises watchdog).
                continue

            if "TRIGGER_STALLED_PRE_TOKEN_SETTLE_ON_ABORT" in msg:
                # Stalls at firstStepStartMs=0, ttftMs=0, but responds cleanly to abort + agent_settled
                # (reproducing a wedged LLM transport whose RPC loop is still responsive).
                for raw2 in sys.stdin:
                    raw2 = raw2.strip()
                    if not raw2:
                        continue
                    c2 = json.loads(raw2)
                    if c2.get("type") == "abort":
                        emit({"type": "response", "id": c2.get("id", ""), "command": "abort", "success": True})
                        emit({"type": "agent_settled", "aborted": True})
                        break
                continue

            if "TRIGGER_MIDSTREAM_STALL_SETTLE_ON_ABORT" in msg:
                emit({"type": "message_update", "assistantMessageEvent": {"type": "thinking_start", "contentIndex": 0}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_start", "contentIndex": 1}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 1, "delta": "PARTIAL_BEFORE_STALL"}})
                for raw2 in sys.stdin:
                    raw2 = raw2.strip()
                    if not raw2:
                        continue
                    c2 = json.loads(raw2)
                    if c2.get("type") == "abort":
                        emit({"type": "response", "id": c2.get("id", ""), "command": "abort", "success": True})
                        emit({"type": "agent_settled", "aborted": True})
                        break
                continue

            if "TRIGGER_SLOW_CANCEL" in msg:
                emit({"type": "message_update", "assistantMessageEvent": {"type": "thinking_start", "contentIndex": 0}})
                time.sleep(2.0)
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "aborted",
                    "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                    "content": []
                }})
                emit({"type": "agent_settled", "aborted": True})
                continue

            if "TRIGGER_MIDSTREAM_SPLICE" in msg:
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_start", "contentIndex": 0}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 0, "delta": "PART1"}})
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "error",
                    "errorMessage": "503 midstream upstream reset",
                    "usage": {"input": 50, "output": 5, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 55},
                    "content": [{"type": "text", "text": "PART1"}]
                }})
                emit({"type": "auto_retry_start", "attempt": 1, "maxAttempts": 3, "delayMs": 2000, "errorMessage": "503 midstream upstream reset"})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 0, "delta": "SPLICED_BAD"}})
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "stop",
                    "usage": {"input": 50, "output": 10, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 60},
                    "content": [{"type": "text", "text": "SPLICED_BAD"}]
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            if "TRIGGER_TOOL" in msg and len(tools) > 0:
                tname = tools[0]["name"]
                tcid = "call_fake_park_1"
                tcargs = {"key": "alpha"}
                emit({"type": "message_update", "assistantMessageEvent": {"type": "thinking_start", "contentIndex": 0}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "thinking_delta", "contentIndex": 0, "delta": "need tool"}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "toolcall_start", "contentIndex": 1, "id": tcid, "toolName": tname}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "toolcall_delta", "contentIndex": 1, "delta": json.dumps(tcargs)}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "toolcall_end", "contentIndex": 1, "toolCall": {"id": tcid, "name": tname, "arguments": tcargs}}})
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "toolUse",
                    "usage": {"input": 120, "output": 24, "cacheRead": 40, "cacheWrite": 0, "reasoning": 10, "totalTokens": 184},
                    "content": [{"type": "toolCall", "id": tcid, "name": tname, "arguments": tcargs}]
                }})
                if "TRIGGER_TOOL_DELAYED_PARK" in msg:
                    time.sleep(0.15)
                parked_res = post_bridge("/tool-park", {"toolCallId": tcid, "toolName": tname, "args": tcargs})
                if agent_dir and os.path.exists(os.path.join(agent_dir, "slow_prefill_parked_once")):
                    try:
                        os.remove(os.path.join(agent_dir, "slow_prefill_parked_once"))
                    except OSError:
                        pass
                    time.sleep(0.18)
                if agent_dir and os.path.exists(os.path.join(agent_dir, "fail_parked_429")):
                    emit({"type": "message_end", "message": {
                        "role": "assistant", "stopReason": "error",
                        "errorMessage": "429 You've reached your monthly Google AI Ultra allowance in third-party apps. Switch to a Gemini API key or wait for it to reset.",
                        "usage": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "reasoning": 0, "totalTokens": 0},
                        "content": []
                    }})
                    emit({"type": "agent_settled", "aborted": False})
                    continue
                res_txt = parked_res.get("text", "")
                if not res_txt and parked_res.get("content"):
                    res_txt = " ".join(c.get("text", "") for c in parked_res["content"] if c.get("type") == "text")
                final_txt = "RESUMED:" + res_txt
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_start", "contentIndex": 0}})
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 0, "delta": final_txt}})
                emit({"type": "message_end", "message": {
                    "role": "assistant", "stopReason": "stop",
                    "usage": {"input": 210, "output": 32, "cacheRead": 150, "cacheWrite": 0, "reasoning": 5, "totalTokens": 392},
                    "content": [{"type": "text", "text": final_txt}]
                }})
                emit({"type": "agent_settled", "aborted": False})
                continue

            reply = f"ECHO|m={model}|th={thinking}|sys={sys_p}|msg={msg}|inj={len(inject)}|imgs={len(imgs)}|tools={len(tools)}|rst={1 if cfg.get('resetSession') else 0}"
            emit({"type": "message_update", "assistantMessageEvent": {"type": "thinking_start", "contentIndex": 0}})
            emit({"type": "message_update", "assistantMessageEvent": {"type": "thinking_delta", "contentIndex": 0, "delta": "step1"}})
            emit({"type": "message_update", "assistantMessageEvent": {"type": "text_start", "contentIndex": 1}})
            emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 1, "delta": reply}})
            emit({"type": "message_end", "message": {
                "role": "assistant", "stopReason": "stop",
                "usage": {"input": 80, "output": 20, "cacheRead": 30, "cacheWrite": 0, "reasoning": 8, "totalTokens": 130},
                "content": [{"type": "text", "text": reply}]
            }})
            emit({"type": "agent_settled", "aborted": False})
    sys.exit(0)
sys.exit(2)
`
	binPath := filepath.Join(dir, "pi")
	if err := os.WriteFile(binPath, []byte(script), 0755); err != nil {
		t.Fatalf("write fake pi script: %v", err)
	}
	return binPath
}

func setupIsolatedPiUltraTestEnv(t *testing.T) (*GatewayServer, *PiUltraManager, string) {
	t.Helper()
	tmp := t.TempDir()
	fakePi := writeFakePiBinary(t, tmp)
	accDir := filepath.Join(tmp, "pi-accounts")

	t.Setenv("AGY_PI_ULTRA_ENABLED", "true")
	t.Setenv("AGY_PI_BIN", fakePi)
	t.Setenv("AGY_PI_ACCOUNTS_DIR", accDir)
	t.Setenv("AGY_PI_USE_DEFAULT_AGENT_DIR", "true")
	t.Setenv("AGY_PI_MAX_WORKERS", "3")
	t.Setenv("AGY_PI_IDLE_TTL_SEC", "60")
	t.Setenv("AGY_API_KEYS", "")
	t.Setenv("AGY_DASHBOARD_PASSWORD", "")
	t.Setenv("AGY_UPSTREAM_PROXY", "")
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmp, "agy-accounts.json"))
	t.Setenv("AGY_CLIENT_KEYS_FILE", filepath.Join(tmp, "client-keys.json"))
	gwcfg.Reload()

	prevMgr := GlobalPiUltraManager
	prevUserInfoURL := setPiUltraUserInfoURL("")
	mgr := NewPiUltraManager()
	GlobalPiUltraManager = mgr
	mgr.Init()
	// Wait briefly for startup auth check goroutine.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := mgr.StatusSnapshot()
		if ready, _ := snap["readyCount"].(int); ready >= 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	gs := NewGatewayServer()
	t.Cleanup(func() {
		gs.Close()
		mgr.Close()
		GlobalPiUltraManager = prevMgr
		setPiUltraUserInfoURL(prevUserInfoURL)
		gwcfg.Reload()
	})
	return gs, mgr, tmp
}

func TestPiUltraEndToEndFourProtocolsAndToolParkResume(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()
	dashHandler := gs.DashboardOnlyHandler()

	// 1. /v1/models and /v1beta/models list pi-ultra/* models; /api/pi-ultra blocked on :18890.
	{
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
		gwHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "pi-ultra/gemini-4-neon") {
			t.Fatalf("GET /v1/models missing pi-ultra models: %d %s", rec.Code, rec.Body.String())
		}

		rec2 := httptest.NewRecorder()
		req2 := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1beta/models", nil)
		gwHandler.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "models/pi-ultra/gemini-3.5-flash-lite") {
			t.Fatalf("GET /v1beta/models missing pi-ultra models: %d %s", rec2.Code, rec2.Body.String())
		}

		rec3 := httptest.NewRecorder()
		req3 := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1beta/models/pi-ultra/gemini-4-neon", nil)
		gwHandler.ServeHTTP(rec3, req3)
		if rec3.Code != http.StatusOK || !strings.Contains(rec3.Body.String(), "models/pi-ultra/gemini-4-neon") {
			t.Fatalf("GET /v1beta/models/pi-ultra/gemini-4-neon failed: %d %s", rec3.Code, rec3.Body.String())
		}

		recBlocked := httptest.NewRecorder()
		reqBlocked := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/api/pi-ultra/accounts", nil)
		gwHandler.ServeHTTP(recBlocked, reqBlocked)
		if recBlocked.Code != http.StatusNotFound {
			t.Fatalf("expected 404 for /api/pi-ultra on gateway port, got %d", recBlocked.Code)
		}
	}

	// 2. /v1/messages SSE tool-call park & hot resume + thinking + real usage.
	{
		turn1Body := map[string]any{
			"model":  "pi-ultra/gemini-3.5-flash-lite",
			"stream": true,
			"system": "Be terse.",
			"tools": []map[string]any{{
				"name":        "lookup_code",
				"description": "Lookup secret code",
				"input_schema": map[string]any{
					"type":       "object",
					"properties": map[string]any{"key": map[string]any{"type": "string"}},
				},
			}},
			"messages": []map[string]any{
				{"role": "user", "content": "TRIGGER_TOOL please"},
			},
		}
		raw1, _ := json.Marshal(turn1Body)
		rec1 := httptest.NewRecorder()
		req1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw1))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set("X-Session-Id", "sess-tool-1")
		gwHandler.ServeHTTP(rec1, req1)
		if rec1.Code != http.StatusOK {
			t.Fatalf("turn1 /v1/messages status=%d body=%s", rec1.Code, rec1.Body.String())
		}
		if rec1.Header().Get("X-Agy-Channel") != "pi-ultra" {
			t.Fatalf("expected X-Agy-Channel=pi-ultra, got %q", rec1.Header().Get("X-Agy-Channel"))
		}
		sse1 := rec1.Body.String()
		for _, want := range []string{`"type":"thinking_delta"`, `"type":"tool_use"`, `"id":"call_fake_park_1"`, `"name":"lookup_code"`, `"stop_reason":"tool_use"`} {
			if !strings.Contains(sse1, want) {
				t.Fatalf("turn1 SSE missing %s:\n%s", want, sse1)
			}
		}

		// Turn 2: supply tool_result -> must resume live parked worker!
		turn2Body := map[string]any{
			"model":  "pi-ultra/gemini-3.5-flash-lite",
			"stream": true,
			"system": "Be terse.",
			"tools":  turn1Body["tools"],
			"messages": []map[string]any{
				{"role": "user", "content": "TRIGGER_TOOL please"},
				{"role": "assistant", "content": []map[string]any{
					{"type": "tool_use", "id": "call_fake_park_1", "name": "lookup_code", "input": map[string]any{"key": "alpha"}},
				}},
				{"role": "user", "content": []map[string]any{
					{"type": "tool_result", "tool_use_id": "call_fake_park_1", "content": "SECRET-CODE-8842"},
				}},
			},
		}
		raw2, _ := json.Marshal(turn2Body)
		rec2 := httptest.NewRecorder()
		req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw2))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set("X-Session-Id", "sess-tool-1")
		gwHandler.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusOK {
			t.Fatalf("turn2 /v1/messages status=%d body=%s", rec2.Code, rec2.Body.String())
		}
		sse2 := rec2.Body.String()
		for _, want := range []string{`RESUMED:SECRET-CODE-8842`, `"stop_reason":"end_turn"`, `"cache_read_input_tokens":150`} {
			if !strings.Contains(sse2, want) {
				t.Fatalf("turn2 SSE missing %s:\n%s", want, sse2)
			}
		}

		// Turn 1b + 2b: delayed /tool-park (client Turn 2 arrives BEFORE pi's execute() reaches /tool-park).
		turn1bBody := map[string]any{
			"model":  "pi-ultra/gemini-3.5-flash-lite",
			"stream": false,
			"tools":  turn1Body["tools"],
			"messages": []map[string]any{
				{"role": "user", "content": "TRIGGER_TOOL_DELAYED_PARK please"},
			},
		}
		raw1b, _ := json.Marshal(turn1bBody)
		rec1b := httptest.NewRecorder()
		req1b := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw1b))
		req1b.Header.Set("Content-Type", "application/json")
		req1b.Header.Set("X-Session-Id", "sess-tool-early-2")
		gwHandler.ServeHTTP(rec1b, req1b)
		if rec1b.Code != http.StatusOK || !strings.Contains(rec1b.Body.String(), `"stop_reason":"tool_use"`) {
			t.Fatalf("turn1b failed: %d %s", rec1b.Code, rec1b.Body.String())
		}
		// Turn 2b includes a trailing <system-reminder> text block alongside tool_result (Claude Code pattern) -> must still hot-resume!
		turn2bBody := map[string]any{
			"model":  "pi-ultra/gemini-3.5-flash-lite",
			"stream": false,
			"tools":  turn1Body["tools"],
			"messages": []map[string]any{
				{"role": "user", "content": "TRIGGER_TOOL_DELAYED_PARK please"},
				{"role": "assistant", "content": []map[string]any{
					{"type": "tool_use", "id": "call_fake_park_1", "name": "lookup_code", "input": map[string]any{"key": "alpha"}},
				}},
				{"role": "user", "content": []map[string]any{
					{"type": "tool_result", "tool_use_id": "call_fake_park_1", "content": "EARLY-RESUME-OK"},
					{"type": "text", "text": "<system-reminder>keep terse</system-reminder>"},
				}},
			},
		}
		raw2b, _ := json.Marshal(turn2bBody)
		rec2b := httptest.NewRecorder()
		req2b := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw2b))
		req2b.Header.Set("Content-Type", "application/json")
		req2b.Header.Set("X-Session-Id", "sess-tool-early-2")
		gwHandler.ServeHTTP(rec2b, req2b)
		if rec2b.Code != http.StatusOK || !strings.Contains(rec2b.Body.String(), "RESUMED:EARLY-RESUME-OK") || !strings.Contains(rec2b.Body.String(), "keep terse") {
			t.Fatalf("turn2b early mixed tool_result+text resume failed: %d %s", rec2b.Code, rec2b.Body.String())
		}
	}

	// 3. Warm multi-turn prefix reuse (inj=0) vs diverged history cold replay (inj=3).
	{
		doChat := func(msgs []map[string]any) string {
			b, _ := json.Marshal(map[string]any{
				"model":            "pi-ultra/gemini-4-neon",
				"reasoning_effort": "xhigh",
				"stream":           false,
				"messages":         msgs,
			})
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(b))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Session-Id", "sess-warm-1")
			gwHandler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("chat status=%d body=%s", rec.Code, rec.Body.String())
			}
			var resp struct {
				Choices []struct {
					Message struct {
						Content          string `json:"content"`
						ReasoningContent string `json:"reasoning_content"`
					} `json:"message"`
				} `json:"choices"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || len(resp.Choices) == 0 {
				t.Fatalf("parse chat response: %v body=%s", err, rec.Body.String())
			}
			if resp.Choices[0].Message.ReasoningContent != "step1" {
				t.Fatalf("expected reasoning_content=step1, got %q", resp.Choices[0].Message.ReasoningContent)
			}
			return resp.Choices[0].Message.Content
		}

		reply1 := doChat([]map[string]any{
			{"role": "system", "content": "SYS1"},
			{"role": "user", "content": "hello1"},
		})
		if !strings.Contains(reply1, "m=gemini-4-neon|th=xhigh|sys=SYS1|msg=hello1|inj=0") {
			t.Fatalf("unexpected reply1: %s", reply1)
		}

		// Turn 2 with exact prior history -> warm reuse with inj=0!
		reply2 := doChat([]map[string]any{
			{"role": "system", "content": "SYS1"},
			{"role": "user", "content": "hello1"},
			{"role": "assistant", "content": reply1},
			{"role": "user", "content": "hello2"},
		})
		if !strings.Contains(reply2, "msg=hello2|inj=0") {
			t.Fatalf("expected warm incremental reuse (inj=0) on matching history prefix, got: %s", reply2)
		}

		// Turn 3 with modified history -> new_session + full injectMessages (inj=3)!
		reply3 := doChat([]map[string]any{
			{"role": "system", "content": "SYS1"},
			{"role": "user", "content": "EDITED_HISTORY"},
			{"role": "assistant", "content": "prev"},
			{"role": "user", "content": "hello3"},
		})
		if !strings.Contains(reply3, "msg=hello3|inj=3") {
			t.Fatalf("expected cold history injection (inj=3) on diverged history, got: %s", reply3)
		}
	}

	// 4. OpenAI /v1/responses + Gemini /v1beta generateContent & streamGenerateContent.
	{
		respBody, _ := json.Marshal(map[string]any{
			"model":        "pi-ultra/gemini-4-carbon",
			"instructions": "RESP_SYS",
			"input":        "ping-responses",
			"stream":       true,
		})
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/responses", bytes.NewReader(respBody))
		req.Header.Set("Content-Type", "application/json")
		gwHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "response.completed") || !strings.Contains(rec.Body.String(), "ping-responses") {
			t.Fatalf("/v1/responses SSE failed: %d %s", rec.Code, rec.Body.String())
		}

		gemBody, _ := json.Marshal(map[string]any{
			"systemInstruction": map[string]any{"parts": []map[string]any{{"text": "GEM_SYS"}}},
			"contents":          []map[string]any{{"role": "user", "parts": []map[string]any{{"text": "ping-gemini"}}}},
		})
		recG := httptest.NewRecorder()
		reqG := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/pi-ultra/gemini-4-hydrogen:generateContent", bytes.NewReader(gemBody))
		reqG.Header.Set("Content-Type", "application/json")
		gwHandler.ServeHTTP(recG, reqG)
		if recG.Code != http.StatusOK || !strings.Contains(recG.Body.String(), "m=gemini-4-hydrogen") || !strings.Contains(recG.Body.String(), "ping-gemini") {
			t.Fatalf("/v1beta generateContent failed: %d %s", recG.Code, recG.Body.String())
		}
	}

	// 5. Bridge HTTP security: invalid X-Bridge-Token must return 401.
	{
		mgr.mu.RLock()
		pool := mgr.pool
		mgr.mu.RUnlock()
		pool.mu.Lock()
		bURL := pool.bridgeURL
		var anyWID string
		for wid := range pool.workers {
			anyWID = wid
			break
		}
		pool.mu.Unlock()
		if bURL == "" || anyWID == "" {
			t.Fatalf("expected live bridgeURL and worker, got bURL=%q wid=%q", bURL, anyWID)
		}
		req, _ := http.NewRequest(http.MethodPost, bURL+"/internal/pi-bridge/"+anyWID+"/turn-config", bytes.NewReader([]byte(`{}`)))
		req.Header.Set("X-Bridge-Token", "wrong-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("bridge HTTP call failed: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected 401 for wrong X-Bridge-Token, got %d", resp.StatusCode)
		}
	}

	// 6. Dashboard /api/pi-ultra/* CRUD, CSRF guard, masked proxy privacy, Web OAuth start + submit, 429 cooldown & 403 ToS trip.
	{
		// Browser POST (with Origin) missing X-Agy-Requested-With header must be rejected by CSRF guard!
		recNoCSRF := httptest.NewRecorder()
		reqNoCSRF := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/pi-ultra/accounts", strings.NewReader(`{"id":"ultra-1"}`))
		reqNoCSRF.Header.Set("Content-Type", "application/json")
		reqNoCSRF.Header.Set("Origin", "http://127.0.0.1:18891")
		dashHandler.ServeHTTP(recNoCSRF, reqNoCSRF)
		if recNoCSRF.Code != http.StatusForbidden {
			t.Fatalf("expected 403 CSRF rejection without X-Agy-Requested-With, got %d", recNoCSRF.Code)
		}

		// Create isolated account with custom proxy containing credentials -> MUST mask proxy in response!
		recAdd := httptest.NewRecorder()
		reqAdd := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/pi-ultra/accounts",
			strings.NewReader(`{"id":"ultra-1","label":"Ultra One","proxy":"http://alice:supersecret@127.0.0.1:7890","enabled":true}`))
		reqAdd.Header.Set("Content-Type", "application/json")
		reqAdd.Header.Set("X-Agy-Requested-With", "dashboard")
		dashHandler.ServeHTTP(recAdd, reqAdd)
		if recAdd.Code != http.StatusOK {
			t.Fatalf("POST /api/pi-ultra/accounts failed: %d %s", recAdd.Code, recAdd.Body.String())
		}
		if strings.Contains(recAdd.Body.String(), "supersecret") {
			t.Fatalf("SECURITY VIOLATION: raw proxy secret leaked in /api/pi-ultra/accounts response: %s", recAdd.Body.String())
		}

		// Invalid proxy preset must fail closed!
		recBadProxy := httptest.NewRecorder()
		reqBadProxy := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/pi-ultra/accounts",
			strings.NewReader(`{"id":"ultra-bad","proxyPreset":"jp_nonexistent_resin"}`))
		reqBadProxy.Header.Set("Content-Type", "application/json")
		reqBadProxy.Header.Set("X-Agy-Requested-With", "dashboard")
		dashHandler.ServeHTTP(recBadProxy, reqBadProxy)
		if recBadProxy.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 fail-closed for unconfigured proxyPreset, got %d %s", recBadProxy.Code, recBadProxy.Body.String())
		}

		// Clear custom proxy with "-" so local fake-pi test works without real 127.0.0.1:7890 proxy.
		recClearProxy := httptest.NewRecorder()
		reqClearProxy := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/pi-ultra/accounts",
			strings.NewReader(`{"id":"ultra-1","label":"Ultra One","proxy":"-","enabled":true}`))
		reqClearProxy.Header.Set("Content-Type", "application/json")
		reqClearProxy.Header.Set("X-Agy-Requested-With", "dashboard")
		dashHandler.ServeHTTP(recClearProxy, reqClearProxy)
		if recClearProxy.Code != http.StatusOK {
			t.Fatalf("clear proxy failed: %d %s", recClearProxy.Code, recClearProxy.Body.String())
		}

		// Check auth before OAuth -> not_ready.
		recChk1 := httptest.NewRecorder()
		reqChk1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/pi-ultra/accounts/ultra-1/check", nil)
		reqChk1.Header.Set("X-Agy-Requested-With", "dashboard")
		dashHandler.ServeHTTP(recChk1, reqChk1)
		if recChk1.Code != http.StatusOK || !strings.Contains(recChk1.Body.String(), `"status":"not_ready"`) {
			t.Fatalf("expected not_ready before OAuth, got %d %s", recChk1.Code, recChk1.Body.String())
		}

		// Web OAuth Start + Submit -> becomes ready!
		recOAStart := httptest.NewRecorder()
		reqOAStart := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/pi-ultra/oauth/start", strings.NewReader(`{"id":"ultra-1"}`))
		reqOAStart.Header.Set("Content-Type", "application/json")
		reqOAStart.Header.Set("X-Agy-Requested-With", "dashboard")
		dashHandler.ServeHTTP(recOAStart, reqOAStart)
		if recOAStart.Code != http.StatusOK || !strings.Contains(recOAStart.Body.String(), "accounts.google.com/o/oauth2/v2/auth") {
			t.Fatalf("OAuth start failed: %d %s", recOAStart.Code, recOAStart.Body.String())
		}

		recOASub := httptest.NewRecorder()
		reqOASub := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/pi-ultra/oauth/submit",
			strings.NewReader(`{"id":"ultra-1","code":"http://127.0.0.1:42099/oauth2callback?code=fake_ok&state=ok123"}`))
		reqOASub.Header.Set("Content-Type", "application/json")
		reqOASub.Header.Set("X-Agy-Requested-With", "dashboard")
		dashHandler.ServeHTTP(recOASub, reqOASub)
		if recOASub.Code != http.StatusOK || !strings.Contains(recOASub.Body.String(), `"authStatus":"ready"`) {
			t.Fatalf("OAuth submit failed: %d %s", recOASub.Code, recOASub.Body.String())
		}

		// Trigger 429 monthly allowance cooldown on ultra-1.
		rec429 := httptest.NewRecorder()
		req429 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
			strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":false,"messages":[{"role":"user","content":"TRIGGER_429_MONTHLY"}]}`))
		req429.Header.Set("Content-Type", "application/json")
		req429.Header.Set("X-Agy-Pi-Account", "ultra-1")
		gwHandler.ServeHTTP(rec429, req429)
		if rec429.Code != http.StatusTooManyRequests {
			t.Fatalf("expected 429 on monthly allowance reached, got %d %s", rec429.Code, rec429.Body.String())
		}

		// Clear cooldown via admin API.
		recClr := httptest.NewRecorder()
		reqClr := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891/api/pi-ultra/accounts/ultra-1/clear-cooldown", nil)
		reqClr.Header.Set("X-Agy-Requested-With", "dashboard")
		dashHandler.ServeHTTP(recClr, reqClr)
		if recClr.Code != http.StatusOK {
			t.Fatalf("clear-cooldown failed: %d %s", recClr.Code, recClr.Body.String())
		}

		// Trigger 403 ToS trip -> must return 503 with x-should-retry: false and mark tripped=true!
		rec403 := httptest.NewRecorder()
		req403 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
			strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":true,"messages":[{"role":"user","content":"TRIGGER_403_TOS"}]}`))
		req403.Header.Set("Content-Type", "application/json")
		req403.Header.Set("X-Agy-Pi-Account", "ultra-1")
		gwHandler.ServeHTTP(rec403, req403)
		if rec403.Code != http.StatusServiceUnavailable || rec403.Header().Get("x-should-retry") != "false" {
			t.Fatalf("expected 503 + x-should-retry:false on ToS trip, got code=%d retry=%q body=%s",
				rec403.Code, rec403.Header().Get("x-should-retry"), rec403.Body.String())
		}

		// /health exposes piUltra snapshot with tripped=true.
		recHealth := httptest.NewRecorder()
		reqHealth := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/health", nil)
		dashHandler.ServeHTTP(recHealth, reqHealth)
		bodyHealth, _ := io.ReadAll(recHealth.Body)
		if recHealth.Code != http.StatusOK || !strings.Contains(string(bodyHealth), `"piUltra"`) || !strings.Contains(string(bodyHealth), `"tripped": true`) {
			t.Fatalf("/health missing piUltra tripped snapshot: %d %s", recHealth.Code, string(bodyHealth))
		}

		// Delete account cleanly.
		recDel := httptest.NewRecorder()
		reqDel := httptest.NewRequest(http.MethodDelete, "http://127.0.0.1:18891/api/pi-ultra/accounts/ultra-1", nil)
		reqDel.Header.Set("X-Agy-Requested-With", "dashboard")
		dashHandler.ServeHTTP(recDel, reqDel)
		if recDel.Code != http.StatusOK {
			t.Fatalf("DELETE /api/pi-ultra/accounts/ultra-1 failed: %d %s", recDel.Code, recDel.Body.String())
		}
	}
}

func TestPiUltraClientKeyAllowlistEnforcement(t *testing.T) {
	gs, _, tmp := setupIsolatedPiUltraTestEnv(t)

	// Enable client-key auth + create two keys: one restricted to Antigravity gemini-4-carbon, one allowing pi-ultra/*.
	t.Setenv("AGY_DASHBOARD_PASSWORD", "admin-test-pass")
	t.Setenv("AGY_API_KEYS", "sk-master-test-key")
	t.Setenv("AGY_CLIENT_KEYS_FILE", filepath.Join(tmp, "ck-piu.json"))
	gwcfg.Reload()

	_, agyOnlyKey, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "agy-only",
		Scope:         "global",
		AllowedModels: []string{"gemini-4-carbon"},
	})
	if err != nil {
		t.Fatalf("create agy-only key: %v", err)
	}
	_, piAllowedKey, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "pi-ok",
		Scope:         "global",
		AllowedModels: []string{"pi-ultra/*"},
	})
	if err != nil {
		t.Fatalf("create pi-ok key: %v", err)
	}

	gwHandler := gs.GatewayOnlyHandler()

	// Restricted Antigravity-only key MUST get 403 on pi-ultra/gemini-3.5-flash-lite and MUST NOT see pi-ultra/* in /v1/models.
	recDeny := httptest.NewRecorder()
	reqDeny := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":false,"messages":[{"role":"user","content":"hi"}]}`))
	reqDeny.Header.Set("Content-Type", "application/json")
	reqDeny.Header.Set("x-api-key", agyOnlyKey)
	gwHandler.ServeHTTP(recDeny, reqDeny)
	if recDeny.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for agy-only key calling pi-ultra model, got %d %s", recDeny.Code, recDeny.Body.String())
	}

	recListDeny := httptest.NewRecorder()
	reqListDeny := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqListDeny.Header.Set("x-api-key", agyOnlyKey)
	gwHandler.ServeHTTP(recListDeny, reqListDeny)
	if strings.Contains(recListDeny.Body.String(), "pi-ultra/") {
		t.Fatalf("agy-only key should not see pi-ultra/* in /v1/models: %s", recListDeny.Body.String())
	}

	// pi-ultra/* allowed key MUST succeed on /v1/messages and /v1beta/models/pi-ultra/...
	recAllow := httptest.NewRecorder()
	reqAllow := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":false,"messages":[{"role":"user","content":"allowed-ok"}]}`))
	reqAllow.Header.Set("Content-Type", "application/json")
	reqAllow.Header.Set("x-api-key", piAllowedKey)
	gwHandler.ServeHTTP(recAllow, reqAllow)
	if recAllow.Code != http.StatusOK || !strings.Contains(recAllow.Body.String(), "allowed-ok") {
		t.Fatalf("expected 200 for pi-ultra/* key, got %d %s", recAllow.Code, recAllow.Body.String())
	}

	// Unknown /v1beta/models/pi-ultra/nonexistent MUST return 403 (not 400) for restricted agy-only key!
	recUnknownV1Beta := httptest.NewRecorder()
	reqUnknownV1Beta := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/pi-ultra/nonexistent:generateContent",
		strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`))
	reqUnknownV1Beta.Header.Set("Content-Type", "application/json")
	reqUnknownV1Beta.Header.Set("x-goog-api-key", agyOnlyKey)
	gwHandler.ServeHTTP(recUnknownV1Beta, reqUnknownV1Beta)
	if recUnknownV1Beta.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for agy-only key on unknown pi-ultra v1beta model, got %d %s", recUnknownV1Beta.Code, recUnknownV1Beta.Body.String())
	}

	// Account-scoped client key (even with empty AllowedModels!) MUST be rejected (403) on pi-ultra/* and MUST NOT see pi-ultra/* in /v1/models!
	_, acctScopedKey, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:    "acct-scoped",
		Scope:   "account",
		ScopeID: "primary",
	})
	if err != nil {
		t.Fatalf("create acct-scoped key: %v", err)
	}
	recScopedDeny := httptest.NewRecorder()
	reqScopedDeny := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":false,"messages":[{"role":"user","content":"nope"}]}`))
	reqScopedDeny.Header.Set("Content-Type", "application/json")
	reqScopedDeny.Header.Set("x-api-key", acctScopedKey)
	gwHandler.ServeHTTP(recScopedDeny, reqScopedDeny)
	if recScopedDeny.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for account-scoped key accessing pi-ultra/*, got %d %s", recScopedDeny.Code, recScopedDeny.Body.String())
	}

	recScopedList := httptest.NewRecorder()
	reqScopedList := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18890/v1/models", nil)
	reqScopedList.Header.Set("x-api-key", acctScopedKey)
	gwHandler.ServeHTTP(recScopedList, reqScopedList)
	if strings.Contains(recScopedList.Body.String(), "pi-ultra/") {
		t.Fatalf("account-scoped key must not see pi-ultra/* in /v1/models: %s", recScopedList.Body.String())
	}

	// Cross-client parked-tool hijack check: caller B cannot resume caller A's parked tool call!
	_, piKeyB, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "pi-b",
		Scope:         "global",
		AllowedModels: []string{"pi-ultra/*"},
	})
	if err != nil {
		t.Fatalf("create pi-b key: %v", err)
	}
	recParkA := httptest.NewRecorder()
	reqParkA := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":false,"tools":[{"name":"lookup_code","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"TRIGGER_TOOL"}]}`))
	reqParkA.Header.Set("Content-Type", "application/json")
	reqParkA.Header.Set("x-api-key", piAllowedKey)
	gwHandler.ServeHTTP(recParkA, reqParkA)
	if recParkA.Code != http.StatusOK || !strings.Contains(recParkA.Body.String(), `"stop_reason":"tool_use"`) {
		t.Fatalf("parkA failed: %d %s", recParkA.Code, recParkA.Body.String())
	}

	// Caller B submits same tool_use_id -> MUST NOT hijack caller A's parked worker (should NOT return RESUMED:HIJACK).
	recHijackB := httptest.NewRecorder()
	reqHijackB := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":false,"tools":[{"name":"lookup_code","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"TRIGGER_TOOL"},{"role":"assistant","content":[{"type":"tool_use","id":"call_fake_park_1","name":"lookup_code","input":{"key":"alpha"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_fake_park_1","content":"HIJACK"}]}]}`))
	reqHijackB.Header.Set("Content-Type", "application/json")
	reqHijackB.Header.Set("x-api-key", piKeyB)
	gwHandler.ServeHTTP(recHijackB, reqHijackB)
	if strings.Contains(recHijackB.Body.String(), "RESUMED:HIJACK") {
		t.Fatalf("SECURITY VIOLATION: caller B hijacked caller A's parked worker: %s", recHijackB.Body.String())
	}

	// Caller A's parked worker is STILL intact and resumes cleanly for caller A!
	recResumeA := httptest.NewRecorder()
	reqResumeA := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":false,"tools":[{"name":"lookup_code","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"TRIGGER_TOOL"},{"role":"assistant","content":[{"type":"tool_use","id":"call_fake_park_1","name":"lookup_code","input":{"key":"alpha"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_fake_park_1","content":"OWNER-A-OK"}]}]}`))
	reqResumeA.Header.Set("Content-Type", "application/json")
	reqResumeA.Header.Set("x-api-key", piAllowedKey)
	gwHandler.ServeHTTP(recResumeA, reqResumeA)
	if recResumeA.Code != http.StatusOK || !strings.Contains(recResumeA.Body.String(), "RESUMED:OWNER-A-OK") {
		t.Fatalf("caller A failed to resume own parked worker after blocked hijack: %d %s", recResumeA.Code, recResumeA.Body.String())
	}
}

func markFakePiAccountReady(t *testing.T, mgr *PiUltraManager, id string) {
	t.Helper()
	mgr.mu.RLock()
	acc, ok := mgr.accounts[id]
	var dir string
	if ok && acc != nil {
		dir = acc.AgentDir
	}
	mgr.mu.RUnlock()
	if !ok {
		t.Fatalf("markFakePiAccountReady: account %q not found", id)
	}
	if dir != "" {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
		if err := os.WriteFile(filepath.Join(dir, "auth.ready"), []byte("ok\n"), 0600); err != nil {
			t.Fatalf("write auth.ready: %v", err)
		}
	}
	mgr.mu.Lock()
	if cur := mgr.accounts[id]; cur != nil {
		cur.AuthStatus = "ready"
		cur.LastLoginAt = time.Now().Unix()
		_ = mgr.saveAccountsLocked()
	}
	mgr.mu.Unlock()
}

func postDashJSON(t *testing.T, handler http.Handler, path string, payload any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal %s: %v", path, err)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18891"+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Agy-Requested-With", "dashboard")
	handler.ServeHTTP(rec, req)
	return rec
}

func TestPiUltraDefaultPromotionAndV1V2Persistence(t *testing.T) {
	gs, mgr, tmp := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	// Confirm `default` is ready and uses default ~/.pi/agent dir (AgentDir == "").
	mgr.mu.RLock()
	defBefore := mgr.accounts["default"]
	mgr.mu.RUnlock()
	if defBefore == nil || defBefore.AgentDir != "" {
		t.Fatalf("expected default account with empty AgentDir, got %+v", defBefore)
	}

	// Simulate fresh boot where default is still implicitDefault (before auth check promoted it)
	// and user immediately adds account #2 (`ultra-2`).
	mgr.mu.Lock()
	mgr.accounts["default"].ImplicitDefault = true
	mgr.mu.Unlock()

	recAdd := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":             "ultra-2",
		"label":          "Ultra #2",
		"role":           "primary",
		"priority":       50,
		"weight":         3,
		"maxConcurrency": 4,
		"notes":          "account two",
	})
	if recAdd.Code != http.StatusOK {
		t.Fatalf("add ultra-2 failed: %d %s", recAdd.Code, recAdd.Body.String())
	}

	// CRITICAL: `default` MUST NOT be deleted — must be promoted to persisted slot with AgentDir == ""!
	mgr.mu.RLock()
	defAfter, hasDef := mgr.accounts["default"]
	_, hasU2 := mgr.accounts["ultra-2"]
	mgr.mu.RUnlock()
	if !hasDef || !hasU2 {
		t.Fatalf("expected BOTH default and ultra-2 to exist, hasDef=%v hasU2=%v", hasDef, hasU2)
	}
	if defAfter.ImplicitDefault {
		t.Fatalf("expected default to be promoted (ImplicitDefault=false), still true")
	}
	if defAfter.AgentDir != "" {
		t.Fatalf("expected promoted default to keep AgentDir=\"\", got %q", defAfter.AgentDir)
	}

	// Partial edit on `default` (changing notes & proxy) MUST preserve AgentDir == "" and Proxy on subsequent partial edit!
	recEdit1 := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":    "default",
		"label": "Default Ultra #1",
		"proxy": "http://u1:secretpass@127.0.0.1:7890",
		"notes": "primary host login",
	})
	if recEdit1.Code != http.StatusOK {
		t.Fatalf("edit default #1 failed: %d %s", recEdit1.Code, recEdit1.Body.String())
	}
	if strings.Contains(recEdit1.Body.String(), "secretpass") {
		t.Fatalf("proxy secret leaked in response: %s", recEdit1.Body.String())
	}
	recEdit2 := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":    "default",
		"notes": "updated note only",
	})
	if recEdit2.Code != http.StatusOK {
		t.Fatalf("edit default #2 failed: %d %s", recEdit2.Code, recEdit2.Body.String())
	}
	mgr.mu.RLock()
	defFinal := clonePiAccount(mgr.accounts["default"])
	mgr.mu.RUnlock()
	if defFinal.AgentDir != "" {
		t.Fatalf("partial edit clobbered default AgentDir: got %q", defFinal.AgentDir)
	}
	if defFinal.Proxy != "http://u1:secretpass@127.0.0.1:7890" {
		t.Fatalf("partial edit lost Proxy: got %q", defFinal.Proxy)
	}
	if defFinal.Notes != "updated note only" {
		t.Fatalf("partial edit did not update Notes: got %q", defFinal.Notes)
	}

	// Verify accounts.json v2 persisted routing + both accounts, and survives fresh reload!
	mgr2 := NewPiUltraManager()
	mgr2.Init()
	t.Cleanup(func() { mgr2.Close() })
	mgr2.mu.RLock()
	reloadedDef := mgr2.accounts["default"]
	reloadedU2 := mgr2.accounts["ultra-2"]
	mgr2.mu.RUnlock()
	if reloadedDef == nil || reloadedDef.AgentDir != "" || reloadedDef.ImplicitDefault {
		t.Fatalf("reloaded default invalid: %+v", reloadedDef)
	}
	if reloadedU2 == nil || reloadedU2.Priority != 50 || reloadedU2.Weight != 3 || reloadedU2.MaxConcurrency != 4 {
		t.Fatalf("reloaded ultra-2 fields mismatch: %+v", reloadedU2)
	}

	// Verify backward-compatible loading of legacy accounts.json v1 (no routing block, no new fields).
	v1Path := filepath.Join(tmp, "v1-accounts.json")
	v1Data := `{"version":1,"accounts":[{"id":"legacy-1","label":"Legacy","agentDir":"","enabled":true,"authStatus":"ready"}]}`
	if err := os.WriteFile(v1Path, []byte(v1Data), 0600); err != nil {
		t.Fatalf("write v1 file: %v", err)
	}
	mgrV1 := NewPiUltraManager()
	mgrV1.accountsFile = v1Path
	mgrV1.loadAccountsLocked()
	leg := mgrV1.accounts["legacy-1"]
	if leg == nil || leg.EffectiveRole() != AccountRolePrimary || leg.EffectiveSchedState() != SchedStateActive || leg.EffectivePriority() != 100 || leg.EffectiveWeight() != 1 {
		t.Fatalf("v1 migration failed: %+v", leg)
	}
	if mgrV1.routing.Strategy != PiRouteStrategyRoundRobin || !mgrV1.routing.StickySessionEnabled() || !mgrV1.routing.FailoverOn429Enabled() {
		t.Fatalf("v1 default routing mismatch: %+v", mgrV1.routing)
	}
}

func TestPiUltraTenAccountSchedulerStrategiesAndActions(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	// Build a clean 10-account pool: default (account #1) + ultra-2 .. ultra-10.
	for i := 2; i <= 10; i++ {
		id := fmt.Sprintf("ultra-%d", i)
		rec := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
			"id":    id,
			"label": fmt.Sprintf("Ultra #%d", i),
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("create %s failed: %d %s", id, rec.Code, rec.Body.String())
		}
		markFakePiAccountReady(t, mgr, id)
	}

	// 1. 10-account Round-Robin (stickySession=false to verify pure RR across all 10 accounts).
	f := false
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:      strPtr(PiRouteStrategyRoundRobin),
		StickySession: &f,
	}); err != nil {
		t.Fatalf("set round-robin: %v", err)
	}
	seenRR := make(map[string]int)
	var rrSeq []string
	for i := 0; i < 20; i++ {
		acc, _, rel, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
		if err != nil {
			t.Fatalf("RR pick %d failed: %v", i, err)
		}
		seenRR[acc.ID]++
		rrSeq = append(rrSeq, acc.ID)
		rel()
	}
	if len(seenRR) != 10 {
		t.Fatalf("expected all 10 accounts hit in RR, got %d (%v)", len(seenRR), seenRR)
	}
	for id, cnt := range seenRR {
		if cnt != 2 {
			t.Fatalf("expected each account hit exactly 2x in 20 RR picks, %s got %d (seq=%v)", id, cnt, rrSeq)
		}
	}

	// 2. Least-Loaded across 10 accounts.
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy: strPtr(PiRouteStrategyLeastLoaded),
	}); err != nil {
		t.Fatalf("set least-loaded: %v", err)
	}
	// Hold 1 inflight on 9 accounts (all except ultra-7) -> least-loaded MUST pick ultra-7!
	var held []func()
	for _, id := range []string{"default", "ultra-2", "ultra-3", "ultra-4", "ultra-5", "ultra-6", "ultra-8", "ultra-9", "ultra-10"} {
		held = append(held, mgr.AcquireInflight(id))
	}
	accLL, _, relLL, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil {
		t.Fatalf("least-loaded pick failed: %v", err)
	}
	if accLL.ID != "ultra-7" {
		t.Fatalf("expected least-loaded to pick idle ultra-7, got %s", accLL.ID)
	}
	relLL()
	for _, rel := range held {
		rel()
	}

	// 3. Priority-Weighted (SWRR within lowest numeric priority tier).
	p10, p50, w3, w1 := 10, 50, 3, 1
	_, err = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-2", Priority: &p10, Weight: &w3})
	if err != nil {
		t.Fatalf("upsert ultra-2 prio/weight: %v", err)
	}
	_, err = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-3", Priority: &p10, Weight: &w1})
	if err != nil {
		t.Fatalf("upsert ultra-3 prio/weight: %v", err)
	}
	_, err = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-4", Priority: &p50, Weight: &w3})
	if err != nil {
		t.Fatalf("upsert ultra-4 prio/weight: %v", err)
	}
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy: strPtr(PiRouteStrategyPriorityWeighted),
	}); err != nil {
		t.Fatalf("set priority-weighted: %v", err)
	}
	pwCounts := make(map[string]int)
	for i := 0; i < 8; i++ {
		acc, _, rel, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
		if err != nil {
			t.Fatalf("priority-weighted pick %d failed: %v", i, err)
		}
		pwCounts[acc.ID]++
		rel()
	}
	if pwCounts["ultra-2"] != 6 || pwCounts["ultra-3"] != 2 || len(pwCounts) != 2 {
		t.Fatalf("expected SWRR 6:2 across priority-10 tier (ultra-2, ultra-3), got %v", pwCounts)
	}
	// Reset priorities back to 100.
	p100 := 100
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-2", Priority: &p100, Weight: &w1})
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-3", Priority: &p100, Weight: &w1})
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-4", Priority: &p100, Weight: &w1})

	// 4. Primary vs Standby tiering (priorityTiering=true vs false).
	standby := AccountRoleStandby
	primary := AccountRolePrimary
	for i := 3; i <= 10; i++ {
		_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: fmt.Sprintf("ultra-%d", i), Role: &standby})
	}
	tr := true
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:        strPtr(PiRouteStrategyRoundRobin),
		PriorityTiering: &tr,
	}); err != nil {
		t.Fatalf("enable priorityTiering: %v", err)
	}
	for i := 0; i < 6; i++ {
		acc, _, rel, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
		if err != nil {
			t.Fatalf("primary tier pick %d failed: %v", i, err)
		}
		if acc.ID != "default" && acc.ID != "ultra-2" {
			t.Fatalf("priorityTiering=true leaked into standby account %s while primaries healthy", acc.ID)
		}
		rel()
	}
	// Put both primary accounts in cooldown -> MUST automatically spill to standby!
	mgr.mu.Lock()
	mgr.accounts["default"].CooldownUntil = time.Now().Unix() + 120
	mgr.accounts["ultra-2"].CooldownUntil = time.Now().Unix() + 120
	mgr.mu.Unlock()
	accSpill, _, relSpill, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil {
		t.Fatalf("expected spillover to standby, got err: %v", err)
	}
	if !accSpill.IsStandby() {
		t.Fatalf("expected standby account on spillover, got %s", accSpill.ID)
	}
	relSpill()

	// clear_all_cooldown via POST /api/pi-ultra/action restores primaries!
	recClrAll := postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"action": "clear_all_cooldown"})
	if recClrAll.Code != http.StatusOK || !strings.Contains(recClrAll.Body.String(), `"clearedCount":2`) {
		t.Fatalf("clear_all_cooldown unexpected: %d %s", recClrAll.Code, recClrAll.Body.String())
	}

	// Disable priorityTiering -> standby accounts join flat RR pool.
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{PriorityTiering: &f}); err != nil {
		t.Fatalf("disable priorityTiering: %v", err)
	}
	flatHitStandby := false
	for i := 0; i < 10; i++ {
		acc, _, rel, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
		if err != nil {
			t.Fatalf("flat pick failed: %v", err)
		}
		if acc.IsStandby() {
			flatHitStandby = true
		}
		rel()
	}
	if !flatHitStandby {
		t.Fatal("expected priorityTiering=false to include standby accounts in RR pool")
	}
	// Restore all to primary + priorityTiering=true.
	for i := 3; i <= 10; i++ {
		_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: fmt.Sprintf("ultra-%d", i), Role: &primary})
	}
	_, _ = mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{PriorityTiering: &tr})

	// 5. Manual-Active + set_active + rotate_next + drain_and_rotate.
	recSet := postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{
		"accountId":      "ultra-3",
		"action":         "set_active",
		"switchStrategy": true,
	})
	if recSet.Code != http.StatusOK || !strings.Contains(recSet.Body.String(), `"activeAccountId":"ultra-3"`) {
		t.Fatalf("set_active failed: %d %s", recSet.Code, recSet.Body.String())
	}
	for i := 0; i < 4; i++ {
		acc, _, rel, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
		if err != nil || acc.ID != "ultra-3" {
			t.Fatalf("manual-active expected ultra-3, got acc=%+v err=%v", acc, err)
		}
		rel()
	}

	// Mark ultra-4 as standby so rotate_next from ultra-3 skips standby ultra-4 and lands on primary ultra-5!
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-4", Role: &standby})
	recRot := postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{
		"action": "rotate_next",
	})
	if recRot.Code != http.StatusOK || !strings.Contains(recRot.Body.String(), `"activeAccountId":"ultra-5"`) {
		t.Fatalf("rotate_next should prefer primary ultra-5 over standby ultra-4: %d %s", recRot.Code, recRot.Body.String())
	}

	// drain_and_rotate from ultra-5 -> marks ultra-5 as draining and activates ultra-6!
	recDR := postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{
		"action": "drain_and_rotate",
	})
	if recDR.Code != http.StatusOK || !strings.Contains(recDR.Body.String(), `"drainedAccountId":"ultra-5"`) || !strings.Contains(recDR.Body.String(), `"activeAccountId":"ultra-6"`) {
		t.Fatalf("drain_and_rotate failed: %d %s", recDR.Code, recDR.Body.String())
	}
	mgr.mu.RLock()
	stU5 := mgr.accounts["ultra-5"].EffectiveSchedState()
	mgr.mu.RUnlock()
	if stU5 != SchedStateDraining {
		t.Fatalf("expected ultra-5 schedState=draining, got %q", stU5)
	}

	// 6. StickySession + draining continuation vs new session + disabled eviction.
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:      strPtr(PiRouteStrategyRoundRobin),
		StickySession: &tr,
	}); err != nil {
		t.Fatalf("enable stickySession: %v", err)
	}
	accS1, _, relS1, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{
		ModelID:     "pi-ultra/gemini-4-neon",
		CallerScope: "scopeA",
		SessionKey:  "sticky-conv-1",
	})
	if err != nil {
		t.Fatalf("sticky initial acquire failed: %v", err)
	}
	pinnedID := accS1.ID
	relS1()
	// Drain the pinned account: existing sticky session MUST stay pinned, while a brand-new session MUST NOT pick it!
	recDrain := postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{
		"accountId": pinnedID,
		"action":    "drain",
	})
	if recDrain.Code != http.StatusOK {
		t.Fatalf("drain %s failed: %d %s", pinnedID, recDrain.Code, recDrain.Body.String())
	}
	for i := 0; i < 3; i++ {
		accS2, _, relS2, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{
			ModelID:     "pi-ultra/gemini-4-neon",
			CallerScope: "scopeA",
			SessionKey:  "sticky-conv-1",
		})
		if err != nil || accS2.ID != pinnedID {
			t.Fatalf("expected sticky session to stay pinned to draining %s, got acc=%+v err=%v", pinnedID, accS2, err)
		}
		relS2()
	}
	for i := 0; i < 12; i++ {
		accNew, _, relNew, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{
			ModelID:     "pi-ultra/gemini-4-neon",
			CallerScope: "scopeA",
			SessionKey:  fmt.Sprintf("brand-new-%d", i),
		})
		if err != nil {
			t.Fatalf("new session acquire failed: %v", err)
		}
		if accNew.ID == pinnedID {
			t.Fatalf("draining account %s must NOT accept brand-new sessions", pinnedID)
		}
		relNew()
	}
	// Disable pinned account -> sticky session MUST be evicted & move to a healthy account!
	recDis := postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{
		"accountId": pinnedID,
		"action":    "disable",
	})
	if recDis.Code != http.StatusOK {
		t.Fatalf("disable %s failed: %d %s", pinnedID, recDis.Code, recDis.Body.String())
	}
	accAfterDis, _, relAfterDis, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{
		ModelID:     "pi-ultra/gemini-4-neon",
		CallerScope: "scopeA",
		SessionKey:  "sticky-conv-1",
	})
	if err != nil || accAfterDis.ID == pinnedID {
		t.Fatalf("disabled account %s must not be selected after disable: acc=%+v err=%v", pinnedID, accAfterDis, err)
	}
	relAfterDis()
	// Re-enable pinnedID and ultra-5 for next checks.
	_ = postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"accountId": pinnedID, "action": "enable"})
	_ = postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"accountId": "ultra-5", "action": "enable"})

	// 7. maxConcurrency + allowedModels enforcement.
	// Disable all except ultra-2 and ultra-3 for tight concurrency/model test.
	for _, id := range []string{"default", "ultra-4", "ultra-5", "ultra-6", "ultra-7", "ultra-8", "ultra-9", "ultra-10"} {
		_ = postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"accountId": id, "action": "disable"})
	}
	mc1 := 1
	neonOnly := []string{"pi-ultra/gemini-4-neon"}
	allEmpty := []string{}
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-2", MaxConcurrency: &mc1, AllowedModels: &neonOnly})
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-3", MaxConcurrency: &mc1, AllowedModels: &allEmpty})
	_, _ = mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{Strategy: strPtr(PiRouteStrategyRoundRobin), StickySession: &f})

	// Request for gemini-4-carbon MUST only hit ultra-3 (ultra-2 only allows gemini-4-neon).
	accCarb, _, relCarb, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-carbon"})
	if err != nil || accCarb.ID != "ultra-3" {
		t.Fatalf("allowedModels expected ultra-3 for carbon, got acc=%+v err=%v", accCarb, err)
	}
	// While ultra-3 holds 1/1 inflight, a 2nd concurrent carbon request MUST fail with maxConcurrency!
	if _, _, _, err2 := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-carbon"}); err2 == nil || !strings.Contains(err2.Error(), "max concurrency") {
		t.Fatalf("expected maxConcurrency error when only eligible account is full, got %v", err2)
	}
	// Meanwhile a concurrent neon request spills cleanly to ultra-2!
	accNeon, _, relNeon, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || accNeon.ID != "ultra-2" {
		t.Fatalf("expected concurrent neon request to spill to ultra-2, got acc=%+v err=%v", accNeon, err)
	}
	// Now both ultra-2 (1/1) and ultra-3 (1/1) are full -> 3rd request MUST hit maxConcurrency!
	if _, _, _, err3 := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"}); err3 == nil {
		t.Fatal("expected maxConcurrency rejection when all accounts full")
	}
	relNeon()
	relCarb()

	// 8. check_all action across all 10 accounts + concurrent -race read/write check!
	recChkAll := postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"action": "check_all"})
	if recChkAll.Code != http.StatusOK {
		t.Fatalf("check_all failed: %d %s", recChkAll.Code, recChkAll.Body.String())
	}
	var chkResp struct {
		OK      bool              `json:"ok"`
		Results map[string]string `json:"results"`
	}
	if err := json.Unmarshal(recChkAll.Body.Bytes(), &chkResp); err != nil || !chkResp.OK || len(chkResp.Results) != 10 {
		t.Fatalf("check_all unexpected payload: %+v raw=%s", chkResp, recChkAll.Body.String())
	}
	for id, st := range chkResp.Results {
		if st != "ready" {
			t.Fatalf("check_all expected %s=ready, got %q", id, st)
		}
	}

	// Concurrent -race sanity check: StatusSnapshot + AcquireAccountForRequest in parallel.
	mc0 := 0
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-2", MaxConcurrency: &mc0})
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "ultra-3", MaxConcurrency: &mc0})
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for k := 0; k < 15; k++ {
				_ = mgr.StatusSnapshot()
				if a, _, rel, e := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{
					ModelID:     "pi-ultra/gemini-4-neon",
					CallerScope: "race",
					SessionKey:  fmt.Sprintf("s-%d-%d", idx, k%3),
				}); e == nil && a != nil {
					rel()
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestPiUltraPreStream429FailoverAndNoToSRetry(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()
	dashHandler := gs.DashboardOnlyHandler()

	// Disable `default`, create `acc-fail429` and `acc-healthy` and `acc-tos`.
	_ = postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"accountId": "default", "action": "disable"})
	for _, id := range []string{"acc-fail429", "acc-healthy", "acc-tos"} {
		rec := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{"id": id})
		if rec.Code != http.StatusOK {
			t.Fatalf("create %s failed: %d %s", id, rec.Code, rec.Body.String())
		}
		markFakePiAccountReady(t, mgr, id)
	}
	// Mark acc-fail429 to return 429, acc-tos to return 403 ToS.
	mgr.mu.RLock()
	fail429Dir := mgr.accounts["acc-fail429"].AgentDir
	tosDir := mgr.accounts["acc-tos"].AgentDir
	mgr.mu.RUnlock()
	if err := os.WriteFile(filepath.Join(fail429Dir, "fail_429"), []byte("1"), 0600); err != nil {
		t.Fatalf("write fail_429 marker: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tosDir, "fail_403_tos"), []byte("1"), 0600); err != nil {
		t.Fatalf("write fail_403_tos marker: %v", err)
	}
	// Disable acc-tos initially so 429 failover targets acc-fail429 -> acc-healthy.
	_ = postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"accountId": "acc-tos", "action": "disable"})

	// Force manual-active to acc-fail429 with failoverOn429=true -> SSE stream MUST transparently failover to acc-healthy!
	tr := true
	_, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:        strPtr(PiRouteStrategyManualActive),
		ActiveAccountID: strPtr("acc-fail429"),
		FailoverOn429:   &tr,
	})
	if err != nil {
		t.Fatalf("update routing: %v", err)
	}

	recSSE := httptest.NewRecorder()
	reqSSE := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":true,"messages":[{"role":"user","content":"hello-failover-sse"}]}`))
	reqSSE.Header.Set("Content-Type", "application/json")
	reqSSE.Header.Set("X-Session-Id", "sess-fo-1")
	gwHandler.ServeHTTP(recSSE, reqSSE)
	if recSSE.Code != http.StatusOK {
		t.Fatalf("expected 200 after pre-stream 429 SSE failover, got %d %s", recSSE.Code, recSSE.Body.String())
	}
	if recSSE.Header().Get("X-Agy-Pi-Account") != "acc-healthy" {
		t.Fatalf("expected X-Agy-Pi-Account=acc-healthy after failover, got %q", recSSE.Header().Get("X-Agy-Pi-Account"))
	}
	if !strings.Contains(recSSE.Body.String(), "hello-failover-sse") {
		t.Fatalf("missing payload in failover SSE response: %s", recSSE.Body.String())
	}
	// Verify acc-fail429 was put into cooldown!
	mgr.mu.RLock()
	cdUntil := mgr.accounts["acc-fail429"].CooldownUntil
	mgr.mu.RUnlock()
	if cdUntil <= time.Now().Unix() {
		t.Fatalf("expected acc-fail429 in cooldown after 429 failover, cooldownUntil=%d", cdUntil)
	}

	// Clear cooldown and test explicit X-Agy-Pi-Account header MUST NOT failover!
	_ = mgr.ClearCooldown("acc-fail429")
	recPinned := httptest.NewRecorder()
	reqPinned := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":false,"messages":[{"role":"user","content":"pinned-no-failover"}]}`))
	reqPinned.Header.Set("Content-Type", "application/json")
	reqPinned.Header.Set("X-Agy-Pi-Account", "acc-fail429")
	gwHandler.ServeHTTP(recPinned, reqPinned)
	if recPinned.Code != http.StatusTooManyRequests {
		t.Fatalf("explicit pinned account MUST NOT failover on 429, got %d %s", recPinned.Code, recPinned.Body.String())
	}

	// Test 403 ToS violation MUST NEVER retry across accounts (even without explicit header)!
	_ = postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"accountId": "acc-tos", "action": "enable"})
	_, _ = mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:        strPtr(PiRouteStrategyManualActive),
		ActiveAccountID: strPtr("acc-tos"),
		FailoverOn429:   &tr,
	})
	recTos := httptest.NewRecorder()
	reqTos := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-3.5-flash-lite","stream":true,"messages":[{"role":"user","content":"never-retry-tos"}]}`))
	reqTos.Header.Set("Content-Type", "application/json")
	gwHandler.ServeHTTP(recTos, reqTos)
	if recTos.Code != http.StatusServiceUnavailable || recTos.Header().Get("x-should-retry") != "false" {
		t.Fatalf("ToS 403 MUST NOT failover to healthy peer, got %d retry=%q body=%s",
			recTos.Code, recTos.Header().Get("x-should-retry"), recTos.Body.String())
	}
	if recTos.Header().Get("X-Agy-Pi-Account") != "acc-tos" {
		t.Fatalf("expected ToS failure attributed to acc-tos, got %q", recTos.Header().Get("X-Agy-Pi-Account"))
	}
}

func TestPiUltraProbeIPAndProxyPresetsZeroSecretLeak(t *testing.T) {
	gs, mgr, tmp := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	// Configure a proxy-presets.json file and Resin token to verify LoadProxyPresets() reuse + RFC7617 Resin username.
	presetsPath := filepath.Join(tmp, "proxy-presets.json")
	presetsJSON := `[{"id":"jp_res","label":"日本住宅 (Resin)","region":"JP","description":"JP residential"}]`
	if err := os.WriteFile(presetsPath, []byte(presetsJSON), 0600); err != nil {
		t.Fatalf("write proxy-presets.json: %v", err)
	}
	t.Setenv("AGY_PROXY_PRESETS_FILE", presetsPath)
	t.Setenv("AGY_RESIN_PROXY_TOKEN", "ResinSuperSecretTok777")
	t.Setenv("AGY_RESIN_HOST", "127.0.0.1:2260")
	gwcfg.Reload()

	// GET /api/pi-ultra/accounts MUST include proxyPresets + availableModels + routing + poolStats!
	recGet := httptest.NewRecorder()
	reqGet := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/accounts", nil)
	dashHandler.ServeHTTP(recGet, reqGet)
	if recGet.Code != http.StatusOK {
		t.Fatalf("GET /api/pi-ultra/accounts failed: %d %s", recGet.Code, recGet.Body.String())
	}
	bodyStr := recGet.Body.String()
	for _, want := range []string{`"proxyPresets"`, `"jp_res"`, `"availableModels"`, `"routing"`, `"poolStats"`, `"effectiveProxyPreset"`} {
		if !strings.Contains(bodyStr, want) {
			t.Fatalf("GET /api/pi-ultra/accounts missing %s: %s", want, bodyStr)
		}
	}
	if strings.Contains(bodyStr, "ResinSuperSecretTok777") {
		t.Fatalf("SECURITY VIOLATION: Resin token leaked in GET /api/pi-ultra/accounts")
	}

	// Verify Resin proxy URL uses "piu-<id>" (zero colon in username -> RFC 7617 compliant!).
	resolvedResin, err := resolvePiProxyChecked("ultra-9", "", "jp_res")
	if err != nil {
		t.Fatalf("resolvePiProxyChecked(jp_res) failed: %v", err)
	}
	if !strings.Contains(resolvedResin, "jp_res.piu-ultra-9:ResinSuperSecretTok777@127.0.0.1:2260") {
		t.Fatalf("unexpected Resin URL format (must avoid colon in username): %q", maskProxyURL(resolvedResin))
	}

	// Spin up local httptest origin + local httptest HTTP proxy requiring Basic auth.
	const proxySecret = "TopSecretProxyPass99"
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("probeuser:"+proxySecret))
	var sawProxyAuth bool
	var rejectProxy bool
	var muProxy sync.Mutex

	originSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/json" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ip":"198.51.100.42","country":"JP","region":"Tokyo","city":"Shibuya","org":"AS1234 TestNet"}`))
			return
		}
		if r.URL.Path == "/generate_204" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer originSrv.Close()

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		muProxy.Lock()
		rej := rejectProxy
		muProxy.Unlock()
		if rej || r.Header.Get("Proxy-Authorization") != wantAuth {
			w.WriteHeader(http.StatusProxyAuthRequired)
			_, _ = w.Write([]byte("407 proxy auth required"))
			return
		}
		muProxy.Lock()
		sawProxyAuth = true
		muProxy.Unlock()
		// Forward plain HTTP request to originSrv.
		outReq, _ := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, nil)
		resp, err := http.DefaultClient.Do(outReq)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vv := range resp.Header {
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxySrv.Close()

	origIPURL := piUltraProbeIPURL
	origGoogleURL := piUltraProbeGoogleURL
	piUltraProbeIPURL = originSrv.URL + "/json"
	piUltraProbeGoogleURL = originSrv.URL + "/generate_204"
	t.Cleanup(func() {
		piUltraProbeIPURL = origIPURL
		piUltraProbeGoogleURL = origGoogleURL
	})

	proxyWithCreds := strings.Replace(proxySrv.URL, "http://", "http://probeuser:"+proxySecret+"@", 1)

	// 1. Save account with custom proxy and probe by accountId.
	recCreate := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":          "ultra-probe",
		"proxyPreset": "custom",
		"proxy":       proxyWithCreds,
	})
	if recCreate.Code != http.StatusOK {
		t.Fatalf("create ultra-probe failed: %d %s", recCreate.Code, recCreate.Body.String())
	}

	recProbe := postDashJSON(t, dashHandler, "/api/pi-ultra/probe-ip", map[string]any{
		"accountId": "ultra-probe",
	})
	if recProbe.Code != http.StatusOK {
		t.Fatalf("probe-ip failed: %d %s", recProbe.Code, recProbe.Body.String())
	}
	probeRaw := recProbe.Body.String()
	if strings.Contains(probeRaw, proxySecret) {
		t.Fatalf("SECURITY VIOLATION: proxy secret leaked in probe-ip response: %s", probeRaw)
	}
	var pr struct {
		OK          bool   `json:"ok"`
		IP          string `json:"ip"`
		Country     string `json:"country"`
		Region      string `json:"region"`
		City        string `json:"city"`
		Org         string `json:"org"`
		ProxyMasked string `json:"proxyMasked"`
		Error       string `json:"error"`
	}
	if err := json.Unmarshal(recProbe.Body.Bytes(), &pr); err != nil || !pr.OK {
		t.Fatalf("probe-ip expected ok=true, got %+v raw=%s", pr, probeRaw)
	}
	if pr.IP != "198.51.x.x" || pr.Country != "JP" || pr.Region != "Tokyo" || pr.City != "Shibuya" || pr.Org != "AS1234 TestNet" {
		t.Fatalf("probe-ip parsed fields mismatch: %+v", pr)
	}
	if !strings.Contains(pr.ProxyMasked, "probeuser:") || strings.Contains(pr.ProxyMasked, proxySecret) {
		t.Fatalf("expected masked proxy in probe-ip, got %q", pr.ProxyMasked)
	}
	muProxy.Lock()
	gotAuth := sawProxyAuth
	muProxy.Unlock()
	if !gotAuth {
		t.Fatal("probe-ip did NOT route through local httptest proxy with Proxy-Authorization")
	}
	// Confirm lastProbe cached onto account!
	mgr.mu.RLock()
	cachedProbe := mgr.accounts["ultra-probe"].LastProbe
	mgr.mu.RUnlock()
	if cachedProbe == nil || !cachedProbe.OK || cachedProbe.IP != "198.51.x.x" {
		t.Fatalf("expected lastProbe persisted on account, got %+v", cachedProbe)
	}

	// 2. Ad-hoc probe-ip with failing proxy (407) -> MUST return ok=false with ZERO secret leak!
	muProxy.Lock()
	rejectProxy = true
	muProxy.Unlock()
	recFail := postDashJSON(t, dashHandler, "/api/pi-ultra/probe-ip", map[string]any{
		"proxyPreset": "custom",
		"proxy":       proxyWithCreds,
	})
	failRaw := recFail.Body.String()
	if strings.Contains(failRaw, proxySecret) {
		t.Fatalf("SECURITY VIOLATION: proxy secret leaked in failing probe-ip error: %s", failRaw)
	}
	if !strings.Contains(failRaw, `"ok":false`) {
		t.Fatalf("expected ok:false on 407 proxy failure, got %d %s", recFail.Code, failRaw)
	}

	// 3. Fail-closed probe-ip when Resin token missing -> HTTP 400 with zero leak!
	t.Setenv("AGY_RESIN_PROXY_TOKEN", "")
	gwcfg.Reload()
	recFailClosed := postDashJSON(t, dashHandler, "/api/pi-ultra/probe-ip", map[string]any{
		"proxyPreset": "jp_res",
	})
	if recFailClosed.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 fail-closed when Resin token missing, got %d %s", recFailClosed.Code, recFailClosed.Body.String())
	}
}

func strPtr(s string) *string { return &s }

func TestPiUltraIter2HardeningRegressions(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	// 1. P0: Inherited global proxy must expose hasCustomProxy=false, inheritedProxy=true,
	//    and editing `default` with proxyPreset="" must succeed cleanly with zero secret leak.
	t.Setenv("AGY_UPSTREAM_PROXY", "http://guser:GlobalProxySecret88@127.0.0.1:7890")
	gwcfg.Reload()

	recSnap := httptest.NewRecorder()
	reqSnap := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/accounts", nil)
	dashHandler.ServeHTTP(recSnap, reqSnap)
	if recSnap.Code != http.StatusOK {
		t.Fatalf("GET /api/pi-ultra/accounts failed: %d %s", recSnap.Code, recSnap.Body.String())
	}
	if strings.Contains(recSnap.Body.String(), "GlobalProxySecret88") {
		t.Fatalf("SECURITY VIOLATION: global proxy secret leaked in snapshot")
	}
	var snap struct {
		Accounts []struct {
			ID                   string `json:"id"`
			HasProxy             bool   `json:"hasProxy"`
			HasCustomProxy       bool   `json:"hasCustomProxy"`
			InheritedProxy       bool   `json:"inheritedProxy"`
			ProxyPreset          string `json:"proxyPreset"`
			EffectiveProxyPreset string `json:"effectiveProxyPreset"`
			LastError            string `json:"lastError"`
		} `json:"accounts"`
	}
	if err := json.Unmarshal(recSnap.Body.Bytes(), &snap); err != nil || len(snap.Accounts) != 1 {
		t.Fatalf("parse snapshot failed: %v %s", err, recSnap.Body.String())
	}
	defView := snap.Accounts[0]
	if defView.HasCustomProxy || !defView.InheritedProxy || !defView.HasProxy || defView.ProxyPreset != "" {
		t.Fatalf("expected hasCustomProxy=false, inheritedProxy=true, hasProxy=true, proxyPreset=\"\" on default, got %+v", defView)
	}
	// Editing `default` while keeping proxyPreset="" (inherit) must succeed 200 (not 400 custom proxy empty!).
	recEditDef := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":          "default",
		"label":       "Prod Default #1",
		"proxyPreset": "",
		"proxy":       "",
		"notes":       "edited on prod-1p",
	})
	if recEditDef.Code != http.StatusOK {
		t.Fatalf("editing inherited-proxy default failed: %d %s", recEditDef.Code, recEditDef.Body.String())
	}

	// 2. P1: Switching custom proxy -> "" (inherit) clears stale Proxy, while omitted proxyPreset preserves it.
	recCust := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":          "ultra-cust",
		"proxyPreset": "custom",
		"proxy":       "http://cuser:CustomSecret55@127.0.0.1:7890",
	})
	if recCust.Code != http.StatusOK {
		t.Fatalf("create ultra-cust failed: %d %s", recCust.Code, recCust.Body.String())
	}
	// Partial edit without proxyPreset preserves Proxy and hasCustomProxy=true.
	recKeep := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":    "ultra-cust",
		"notes": "keep custom proxy",
	})
	if recKeep.Code != http.StatusOK {
		t.Fatalf("partial edit ultra-cust failed: %d %s", recKeep.Code, recKeep.Body.String())
	}
	mgr.mu.RLock()
	keptProxy := mgr.accounts["ultra-cust"].Proxy
	mgr.mu.RUnlock()
	if keptProxy != "http://cuser:CustomSecret55@127.0.0.1:7890" {
		t.Fatalf("partial edit without proxyPreset lost Proxy: %q", keptProxy)
	}
	// Explicit switch to inherit ("") clears stale custom Proxy!
	recReset := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":          "ultra-cust",
		"proxyPreset": "",
		"proxy":       "",
	})
	if recReset.Code != http.StatusOK {
		t.Fatalf("reset custom -> inherit failed: %d %s", recReset.Code, recReset.Body.String())
	}
	mgr.mu.RLock()
	clearedProxy := mgr.accounts["ultra-cust"].Proxy
	clearedPreset := mgr.accounts["ultra-cust"].ProxyPreset
	mgr.mu.RUnlock()
	if clearedProxy != "" || clearedPreset != "" {
		t.Fatalf("expected custom -> inherit to clear Proxy and ProxyPreset, got proxy=%q preset=%q", clearedProxy, clearedPreset)
	}

	// 3. P1: Normal unlogged-in `not_ready` with reason="credentials_not_configured" must NOT pollute lastError.
	t.Setenv("AGY_UPSTREAM_PROXY", "")
	gwcfg.Reload()
	st, err := mgr.CheckAccountAuth("ultra-cust")
	if err != nil || st != "not_ready" {
		t.Fatalf("expected not_ready for unlogged ultra-cust, got st=%q err=%v", st, err)
	}
	mgr.mu.RLock()
	unauthLastErr := mgr.accounts["ultra-cust"].LastError
	mgr.mu.RUnlock()
	if unauthLastErr != "" {
		t.Fatalf("credentials_not_configured polluted lastError: %q", unauthLastErr)
	}

	// 4. P1: RecordFailure on ToS (403) and Auth Expired (401) must clear sticky sessions and advance activeAccountId!
	for _, id := range []string{"acc-tos2", "acc-401", "acc-ok"} {
		rec := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{"id": id})
		if rec.Code != http.StatusOK {
			t.Fatalf("create %s failed: %d %s", id, rec.Code, rec.Body.String())
		}
		markFakePiAccountReady(t, mgr, id)
	}
	_ = postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"accountId": "default", "action": "disable"})
	_ = postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"accountId": "ultra-cust", "action": "disable"})

	// Pin sticky + set activeAccountId = acc-tos2, then trigger ToS failure.
	tr := true
	_, _ = mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:        strPtr(PiRouteStrategyManualActive),
		ActiveAccountID: strPtr("acc-tos2"),
		StickySession:   &tr,
	})
	accT, _, relT, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{
		ModelID:     "pi-ultra/gemini-4-neon",
		CallerScope: "s1",
		SessionKey:  "k-tos",
	})
	if err != nil || accT.ID != "acc-tos2" {
		t.Fatalf("expected acquire acc-tos2, got %+v err=%v", accT, err)
	}
	relT()
	mgr.RecordFailure("acc-tos2", "", "Access denied: violation of Terms of Service")
	if gotActive := mgr.GetRoutingConfig().ActiveAccountID; gotActive == "acc-tos2" || gotActive == "" {
		t.Fatalf("expected ActiveAccountID to auto-advance away from tripped acc-tos2, got %q", gotActive)
	}
	mgr.stickyMu.Lock()
	_, byAccAfterTos := mgr.stickyLRU.snapshotCounts(time.Now(), piUltraStickyTTL)
	mgr.stickyMu.Unlock()
	if byAccAfterTos["acc-tos2"] != 0 {
		t.Fatalf("expected sticky sessions cleared for tripped acc-tos2, got %d", byAccAfterTos["acc-tos2"])
	}

	// Pin sticky + set activeAccountId = acc-401, then trigger 401 auth expired failure.
	_, _ = mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:        strPtr(PiRouteStrategyManualActive),
		ActiveAccountID: strPtr("acc-401"),
		StickySession:   &tr,
	})
	acc401, _, rel401, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{
		ModelID:     "pi-ultra/gemini-4-neon",
		CallerScope: "s1",
		SessionKey:  "k-401",
	})
	if err != nil || acc401.ID != "acc-401" {
		t.Fatalf("expected acquire acc-401, got %+v err=%v", acc401, err)
	}
	rel401()
	mgr.RecordFailure("acc-401", "", "401 invalid_grant: run /login")
	if gotActive := mgr.GetRoutingConfig().ActiveAccountID; gotActive != "acc-ok" {
		t.Fatalf("expected ActiveAccountID to auto-advance to acc-ok after 401, got %q", gotActive)
	}
	mgr.stickyMu.Lock()
	_, byAccAfter401 := mgr.stickyLRU.snapshotCounts(time.Now(), piUltraStickyTTL)
	mgr.stickyMu.Unlock()
	if byAccAfter401["acc-401"] != 0 {
		t.Fatalf("expected sticky sessions cleared for invalid acc-401, got %d", byAccAfter401["acc-401"])
	}

	// 5. P2: Invalid custom proxy error in UpsertAccountEx must never echo raw password.
	recBadScheme := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":          "ultra-badscheme",
		"proxyPreset": "custom",
		"proxy":       "ftp://alice:SuperLeakPass999@127.0.0.1:21",
	})
	if recBadScheme.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for ftp proxy scheme, got %d %s", recBadScheme.Code, recBadScheme.Body.String())
	}
	if strings.Contains(recBadScheme.Body.String(), "SuperLeakPass999") {
		t.Fatalf("SECURITY VIOLATION: raw proxy password leaked in UpsertAccountEx error: %s", recBadScheme.Body.String())
	}
}

func TestPiUltraFederatedDashboardWhenPrimaryDisabled(t *testing.T) {
	gs, _, tmp := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	// Configure an isolated AccountManager where the primary AGY account is disabled with 0 peers
	// (matching prod-1p when AGY primary is disabled and only Pi Ultra is active).
	prevAM := GlobalAccountManager
	am := NewAccountManager()
	GlobalAccountManager = am
	t.Cleanup(func() {
		GlobalAccountManager = prevAM
		invalidateAPIDashboardCache()
	})
	am.mu.Lock()
	am.filePath = filepath.Join(tmp, "disabled-primary-accounts.json")
	am.baseDataDir = tmp
	am.accounts = []AccountProfile{{
		ID:         "primary",
		Label:      "主实例",
		Primary:    true,
		Enabled:    false,
		SchedState: SchedStateDisabled,
	}}
	am.mu.Unlock()

	if !primaryAccountDisabled() {
		t.Fatal("expected primaryAccountDisabled() == true for test setup")
	}

	// 1. Direct BuildFederatedDashboardPayload must include non-nil piUltra snapshot.
	payload := BuildFederatedDashboardPayload(gs, false)
	piuMap, ok := payload["piUltra"].(map[string]any)
	if !ok || piuMap == nil {
		t.Fatalf("BuildFederatedDashboardPayload missing piUltra when primary AGY account is disabled: %+v", payload["piUltra"])
	}
	if avail, _ := piuMap["available"].(bool); !avail {
		t.Fatalf("expected piUltra.available=true, got %+v", piuMap)
	}
	if ready, _ := piuMap["readyCount"].(int); ready < 1 {
		t.Fatalf("expected piUltra.readyCount>=1, got %+v", piuMap)
	}

	// 2. HTTP GET /api/dashboard must return non-nil piUltra AND reflect mutations immediately (cache invalidated).
	invalidateAPIDashboardCache()
	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/dashboard", nil)
	dashHandler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("GET /api/dashboard #1 failed: %d %s", rec1.Code, rec1.Body.String())
	}
	var d1 struct {
		PiUltra *struct {
			Available  bool `json:"available"`
			ReadyCount int  `json:"readyCount"`
			TotalCount int  `json:"totalCount"`
		} `json:"piUltra"`
	}
	if err := json.Unmarshal(rec1.Body.Bytes(), &d1); err != nil || d1.PiUltra == nil || !d1.PiUltra.Available || d1.PiUltra.TotalCount != 1 {
		t.Fatalf("GET /api/dashboard #1 unexpected piUltra: %+v raw=%s", d1.PiUltra, rec1.Body.String())
	}

	// Mutate Pi Ultra via admin API -> must invalidate /api/dashboard 2s cache immediately!
	recAdd := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{"id": "ultra-2"})
	if recAdd.Code != http.StatusOK {
		t.Fatalf("POST /api/pi-ultra/accounts failed: %d %s", recAdd.Code, recAdd.Body.String())
	}
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/dashboard", nil)
	dashHandler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET /api/dashboard #2 failed: %d %s", rec2.Code, rec2.Body.String())
	}
	var d2 struct {
		PiUltra *struct {
			Available  bool `json:"available"`
			TotalCount int  `json:"totalCount"`
		} `json:"piUltra"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &d2); err != nil || d2.PiUltra == nil || d2.PiUltra.TotalCount != 2 {
		t.Fatalf("GET /api/dashboard #2 stale cache after pi-ultra mutation: got %+v", d2.PiUltra)
	}
}

func TestPiUltraOfficialQuotaFetchCacheAndExhaustion(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	// Local mock Google :getUsagePerUserQuota server + Basic-Auth HTTP proxy.
	var quotaHits atomic.Int32
	var forceStatus atomic.Int32
	forceStatus.Store(http.StatusOK)
	var seenProxyAuth atomic.Value
	seenProxyAuth.Store("")

	quotaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		quotaHits.Add(1)
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "Bearer ya29.fake-") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if st := int(forceStatus.Load()); st != http.StatusOK {
			w.WriteHeader(st)
			_, _ = w.Write([]byte(`{"error":{"message":"upstream failure with ` + auth + `"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(auth, "ultra-2") {
			_, _ = w.Write([]byte(`{"remainingPercentage":0.0,"resetTime":"2099-01-09T00:00:00Z","modelUsages":[{"modelId":"gemini-4-neon","usedPercentage":70.0},{"modelId":"gemini-4-hydrogen","usedPercentage":30.0}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"remainingPercentage":86.5,"resetTime":"2099-01-09T00:00:00Z","modelUsages":[{"modelId":"gemini-4-neon","usedPercentage":62.5},{"modelId":"gemini-4-hydrogen","usedPercentage":37.5}]}`))
	}))
	defer quotaSrv.Close()

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenProxyAuth.Store(r.Header.Get("Proxy-Authorization"))
		req, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		for k, vs := range r.Header {
			if strings.EqualFold(k, "Proxy-Authorization") || strings.EqualFold(k, "Proxy-Connection") {
				continue
			}
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vs := range resp.Header {
			for _, v := range vs {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxySrv.Close()

	origURL := piUltraQuotaURL
	origDebounce := piUltraQuotaForceDebounce
	origTTL := piUltraQuotaCacheTTL
	piUltraQuotaURL = quotaSrv.URL + "/v1alpha:getUsagePerUserQuota"
	piUltraQuotaForceDebounce = 15 * time.Second
	piUltraQuotaCacheTTL = 10 * time.Minute
	t.Cleanup(func() {
		piUltraQuotaURL = origURL
		piUltraQuotaForceDebounce = origDebounce
		piUltraQuotaCacheTTL = origTTL
	})

	proxyWithSecret := strings.Replace(proxySrv.URL, "http://", "http://qUser:SuperSecretProxyPwd99@", 1)

	// Configure account 1 (default -> 86.5% remaining) & account 2 (ultra-2 -> 0% exhausted, via Basic-Auth proxy).
	recAdd2 := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":          "ultra-2",
		"label":       "Ultra 2",
		"proxyPreset": "custom",
		"proxy":       proxyWithSecret,
	})
	if recAdd2.Code != http.StatusOK {
		t.Fatalf("add ultra-2 failed: %d %s", recAdd2.Code, recAdd2.Body.String())
	}
	u2Dir := filepath.Join(mgr.accountsDir, "ultra-2")
	_ = os.MkdirAll(u2Dir, 0700)
	_ = os.WriteFile(filepath.Join(u2Dir, "auth.ready"), []byte("ok"), 0600)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")
	_, _ = GlobalPiUltraManager.CheckAccountAuth("ultra-2")

	// 1. Singleflight + pool-wide sync_quota via admin action.
	recSync := postDashJSON(t, dashHandler, "/api/pi-ultra/action", map[string]any{"action": "sync_quota"})
	if recSync.Code != http.StatusOK {
		t.Fatalf("POST /api/pi-ultra/action sync_quota failed: %d %s", recSync.Code, recSync.Body.String())
	}
	bodySync := recSync.Body.String()
	if strings.Contains(bodySync, "SuperSecretProxyPwd99") || strings.Contains(bodySync, "ya29.fake-") {
		t.Fatalf("secret leaked in sync_quota response: %s", bodySync)
	}
	wantProxyAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("qUser:SuperSecretProxyPwd99"))
	if got, _ := seenProxyAuth.Load().(string); got != wantProxyAuth {
		t.Fatalf("expected ultra-2 quota fetch to go through custom proxy with auth, got %q", got)
	}
	hitsAfterFirst := quotaHits.Load()
	if hitsAfterFirst != 2 {
		t.Fatalf("expected 2 upstream quota hits (default + ultra-2), got %d", hitsAfterFirst)
	}

	// 2. Verify cached TTL & 30s force debounce prevent spamming Google.
	if _, err := GlobalPiUltraManager.RefreshAccountQuotaCtx(t.Context(), "default", false); err != nil {
		t.Fatalf("cached RefreshAccountQuotaCtx failed: %v", err)
	}
	if _, err := GlobalPiUltraManager.RefreshAccountQuotaCtx(t.Context(), "default", true); err != nil {
		t.Fatalf("debounced force RefreshAccountQuotaCtx failed: %v", err)
	}
	if quotaHits.Load() != hitsAfterFirst {
		t.Fatalf("expected TTL & force debounce to prevent extra upstream calls, got %d vs %d", quotaHits.Load(), hitsAfterFirst)
	}

	// 3. Scheduler MUST avoid 0%-exhausted ultra-2 when healthy default (86.5%) exists.
	for i := 0; i < 4; i++ {
		acc, _, rel, err := GlobalPiUltraManager.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
		if err != nil {
			t.Fatalf("AcquireAccountForRequest #%d failed: %v", i, err)
		}
		if acc.ID != "default" {
			rel()
			t.Fatalf("expected scheduler to avoid 0%%-exhausted ultra-2 and pick default, got %s", acc.ID)
		}
		rel()
	}

	// 4. Transient HTTP 500 after debounce window must preserve last good reading as stale without leaking token.
	piUltraQuotaForceDebounce = 0
	forceStatus.Store(http.StatusInternalServerError)
	snapStale, err := GlobalPiUltraManager.RefreshAccountQuotaCtx(t.Context(), "default", true)
	if err == nil {
		t.Fatal("expected error on HTTP 500 quota fetch")
	}
	if strings.Contains(err.Error(), "ya29.fake-") || strings.Contains(snapStale.Error, "ya29.fake-") {
		t.Fatalf("bearer token leaked in quota error: err=%v snap=%+v", err, snapStale)
	}
	if snapStale == nil || snapStale.Status != PiQuotaStateStale || snapStale.RemainingPercentage == nil || *snapStale.RemainingPercentage != 86.5 {
		t.Fatalf("expected stale preservation of 86.5%% reading on HTTP 500, got %+v", snapStale)
	}
}

func TestPiUltraTelemetryDashboardAndHeaderChannel(t *testing.T) {
	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	apiHandler := gs
	dashHandler := gs.DashboardOnlyHandler()

	// Override quota URL so background hydration in /api/pi-ultra/dashboard never hits real internet.
	quotaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"remainingPercentage":91.0,"resetTime":"2099-01-09T00:00:00Z","modelUsages":[{"modelId":"gemini-4-neon","usedPercentage":100.0}]}`))
	}))
	defer quotaSrv.Close()
	origURL := piUltraQuotaURL
	piUltraQuotaURL = quotaSrv.URL + "/v1alpha:getUsagePerUserQuota"
	t.Cleanup(func() { piUltraQuotaURL = origURL })

	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	// 1. Send a real non-streaming request using explicit X-Agy-Channel: pi-ultra header with UNPREFIXED model name.
	reqBody := `{"model":"gemini-4-neon","max_tokens":64,"messages":[{"role":"user","content":"Say hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Agy-Channel", "pi-ultra")
	req.Header.Set("X-Claude-Code-Session-Id", "sess-piu-hdr-1")
	req.Header.Set("User-Agent", "claude-cli/2.1.0")
	rec := httptest.NewRecorder()
	apiHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("X-Agy-Channel: pi-ultra request failed: %d %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("X-Agy-Channel") != "pi-ultra" {
		t.Fatalf("expected X-Agy-Channel: pi-ultra response header, got %q", rec.Header().Get("X-Agy-Channel"))
	}

	// 2. Verify GET /api/pi-ultra/dashboard returns persisted turn telemetry, windows, liveWorkersList, and accounts.
	recDash := httptest.NewRecorder()
	reqDash := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/dashboard", nil)
	dashHandler.ServeHTTP(recDash, reqDash)
	if recDash.Code != http.StatusOK {
		t.Fatalf("GET /api/pi-ultra/dashboard failed: %d %s", recDash.Code, recDash.Body.String())
	}
	var dash struct {
		OK      bool `json:"ok"`
		Windows map[string]struct {
			StepsCount int64 `json:"stepsCount"`
			AlignedIn  int64 `json:"alignedIn"`
			OutTok     int64 `json:"outTok"`
		} `json:"windows"`
		LiveWorkersList []map[string]any    `json:"liveWorkersList"`
		RecentTurns     []PiUltraTurnRecord `json:"recentTurns"`
	}
	if err := json.Unmarshal(recDash.Body.Bytes(), &dash); err != nil {
		t.Fatalf("decode /api/pi-ultra/dashboard failed: %v", err)
	}
	if !dash.OK || dash.Windows["last24h"].StepsCount < 1 || len(dash.RecentTurns) < 1 {
		t.Fatalf("expected recorded turn in /api/pi-ultra/dashboard, got windows=%+v recent=%d", dash.Windows, len(dash.RecentTurns))
	}
	if dash.RecentTurns[0].ModelID != "pi-ultra/gemini-4-neon" || dash.RecentTurns[0].AccountID != "default" {
		t.Fatalf("unexpected recentTurn[0]: %+v", dash.RecentTurns[0])
	}
	if len(dash.LiveWorkersList) < 1 {
		t.Fatalf("expected at least 1 resident live pi worker, got %+v", dash.LiveWorkersList)
	}

	// 3. Verify telemetry.jsonl persists across store reload.
	GlobalPiUltraManager.mu.RLock()
	telPath := filepath.Join(GlobalPiUltraManager.accountsDir, "telemetry.jsonl")
	GlobalPiUltraManager.mu.RUnlock()
	reloaded := newPiUltraTelemetryStore(telPath)
	poolW, byAcc, recent := reloaded.SnapshotWindowsAndRecent([]string{"default"}, time.Now())
	if len(recent) < 1 || poolW["allTime"].(map[string]any)["stepsCount"].(int64) < 1 {
		t.Fatalf("reloaded telemetry store lost persisted turns: recent=%d poolW=%+v", len(recent), poolW)
	}
	if byAcc["default"]["last24h"].(map[string]any)["stepsCount"].(int64) < 1 {
		t.Fatalf("reloaded per-account window missing default turn: %+v", byAcc["default"])
	}

	// 4. Verify headerless multi-turn requests derive a stable fallback sessionKey (piu_...) and
	//    populate workerId, turnIndex, clientId, contextTokens, and lastHitRate on liveWorkersList.
	reqH1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-hydrogen","max_tokens":64,"system":"You are pi coding agent.","messages":[{"role":"user","content":"Inspect auth module"}]}`))
	reqH1.Header.Set("Content-Type", "application/json")
	recH1 := httptest.NewRecorder()
	apiHandler.ServeHTTP(recH1, reqH1)
	if recH1.Code != http.StatusOK {
		t.Fatalf("headerless turn 1 failed: %d %s", recH1.Code, recH1.Body.String())
	}

	reqH2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-hydrogen","max_tokens":64,"system":"You are pi coding agent.","messages":[{"role":"user","content":"Inspect auth module"},{"role":"assistant","content":"Done"},{"role":"user","content":"Follow up question"}]}`))
	reqH2.Header.Set("Content-Type", "application/json")
	recH2 := httptest.NewRecorder()
	apiHandler.ServeHTTP(recH2, reqH2)
	if recH2.Code != http.StatusOK {
		t.Fatalf("headerless turn 2 failed: %d %s", recH2.Code, recH2.Body.String())
	}

	recDash2 := httptest.NewRecorder()
	dashHandler.ServeHTTP(recDash2, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/dashboard", nil))
	var dash2 struct {
		LiveWorkersList []map[string]any    `json:"liveWorkersList"`
		RecentTurns     []PiUltraTurnRecord `json:"recentTurns"`
	}
	if err := json.Unmarshal(recDash2.Body.Bytes(), &dash2); err != nil {
		t.Fatalf("decode dash2 failed: %v", err)
	}
	if len(dash2.RecentTurns) < 2 {
		t.Fatalf("expected >=2 recent turns, got %d", len(dash2.RecentTurns))
	}
	t2, t1 := dash2.RecentTurns[0], dash2.RecentTurns[1]
	if !strings.HasPrefix(t1.SessionKey, "piu_") || t1.SessionKey != t2.SessionKey {
		t.Fatalf("expected identical derived piu_* sessionKey across headerless turns, got t1=%q t2=%q", t1.SessionKey, t2.SessionKey)
	}
	if t1.WorkerID == "" || t1.WorkerID != t2.WorkerID {
		t.Fatalf("expected same resident worker reused across headerless turns, got t1=%q t2=%q", t1.WorkerID, t2.WorkerID)
	}
	foundWorker := false
	for _, w := range dash2.LiveWorkersList {
		if w["sessionId"] == t1.SessionKey {
			foundWorker = true
			if int(w["turnsCount"].(float64)) < 2 || int(w["sessionReuses"].(float64)) < 1 {
				t.Fatalf("expected worker turnsCount>=2 & sessionReuses>=1, got %+v", w)
			}
			if w["clientId"] == "" || w["clientLabel"] == "" || w["protocol"] == "" {
				t.Fatalf("expected worker client metadata populated, got %+v", w)
			}
		}
	}
	if !foundWorker {
		t.Fatalf("expected derived session %q in liveWorkersList, got %+v", t1.SessionKey, dash2.LiveWorkersList)
	}
}

func TestPiUltraReviewHardeningRegressions(t *testing.T) {
	// 1. P1 #3: Raw bearer token redaction + stdout/stderr split in obtainPiBearerToken.
	const fakeBearer = "ya29.a0SuperSecretOAuthToken999"
	redacted := redactProbeError("upstream rejected "+fakeBearer+" via http://u:MyPass77@127.0.0.1:8080", fakeBearer, "http://u:MyPass77@127.0.0.1:8080")
	if strings.Contains(redacted, fakeBearer) || strings.Contains(redacted, "MyPass77") {
		t.Fatalf("SECURITY VIOLATION: secret survived redactProbeError: %q", redacted)
	}
	if !strings.Contains(redacted, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] marker in redacted string, got %q", redacted)
	}
	if got := gwcfg.RedactSecretsInString("err: " + fakeBearer); strings.Contains(got, fakeBearer) {
		t.Fatalf("SECURITY VIOLATION: ya29 token survived RedactSecretsInString: %q", got)
	}

	// Verify obtainPiBearerToken parses stdout only and errors from stderr only.
	tmpTok := t.TempDir()
	warnScript := filepath.Join(tmpTok, "pi-warn")
	_ = os.WriteFile(warnScript, []byte("#!/bin/sh\necho 'node deprecation warning' >&2\necho '"+fakeBearer+"'\nexit 0\n"), 0755)
	failScript := filepath.Join(tmpTok, "pi-fail")
	_ = os.WriteFile(failScript, []byte("#!/bin/sh\necho '"+fakeBearer+"'\necho 'auth refresh rejected' >&2\nexit 1\n"), 0755)
	mgrUnit := &PiUltraManager{}
	accUnit := &PiUltraAccount{ID: "default"}
	if tok, err := mgrUnit.obtainPiBearerToken(t.Context(), warnScript, "", accUnit, ""); err != nil || tok != fakeBearer {
		t.Fatalf("obtainPiBearerToken with stderr warning failed: tok=%q err=%v", tok, err)
	}
	if _, err := mgrUnit.obtainPiBearerToken(t.Context(), failScript, "", accUnit, ""); err == nil || strings.Contains(err.Error(), fakeBearer) || !strings.Contains(err.Error(), "auth refresh rejected") {
		t.Fatalf("obtainPiBearerToken on failure must report stderr only without leaking stdout token, got err=%v", err)
	}

	// 2. P1 #7: Post-reset failed refresh must back off instead of thrashing every poll.
	now := time.Now()
	resetPast := now.Add(-2 * time.Minute).UTC().Format(time.RFC3339)
	remZero := 0.0
	snapBeforeResetCheck := &PiUltraQuotaSnapshot{
		Status:              PiQuotaStateKnown,
		RemainingPercentage: &remZero,
		ResetTime:           resetPast,
		FetchedAt:           now.Add(-15 * time.Minute).Unix(),
		CheckedAt:           now.Add(-5 * time.Minute).Unix(),
	}
	if !piQuotaNeedsRefresh(snapBeforeResetCheck, now) {
		t.Fatal("expected piQuotaNeedsRefresh=true once after resetTime passes")
	}
	snapAfterFailedResetCheck := &PiUltraQuotaSnapshot{
		Status:              PiQuotaStateStale,
		RemainingPercentage: &remZero,
		ResetTime:           resetPast,
		FetchedAt:           now.Add(-15 * time.Minute).Unix(),
		CheckedAt:           now.Add(-10 * time.Second).Unix(),
		Error:               "HTTP 500",
	}
	if piQuotaNeedsRefresh(snapAfterFailedResetCheck, now) {
		t.Fatal("expected piQuotaNeedsRefresh=false after post-reset failure within cache TTL (no thrashing)")
	}

	// 3. P0 #2: Client-key allowlist parity with X-Agy-Channel: pi-ultra on /v1/messages & /v1beta/models.
	gs, _, tmp := setupIsolatedPiUltraTestEnv(t)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	t.Setenv("AGY_CLIENT_KEYS_FILE", filepath.Join(tmp, "client_keys.json"))
	t.Setenv("AGY_API_KEYS", "master-pi-rev-secret")
	gwcfg.Reload()
	prevKeys := apiKeys
	prevErr := authConfigErr
	apiKeys = loadAPIKeys()
	GlobalClientKeys.ResetForTest()
	t.Cleanup(func() {
		apiKeys = prevKeys
		authConfigErr = prevErr
		GlobalClientKeys.ResetForTest()
		gwcfg.Reload()
	})

	_, agyOnlyPlain, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "agy-only",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"gemini-4-neon"},
	})
	if err != nil {
		t.Fatalf("create agy-only key failed: %v", err)
	}
	_, piuOnlyPlain, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "piu-only",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"pi-ultra/gemini-4-neon"},
	})
	if err != nil {
		t.Fatalf("create piu-only key failed: %v", err)
	}

	// 3a. AGY-only key MUST NOT bypass allowlist into Pi Ultra via X-Agy-Channel: pi-ultra (/v1/messages).
	recBypass1 := httptest.NewRecorder()
	reqBypass1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"gemini-4-neon","max_tokens":32,"messages":[{"role":"user","content":"bypass"}]}`))
	reqBypass1.Header.Set("Content-Type", "application/json")
	reqBypass1.Header.Set("x-api-key", agyOnlyPlain)
	reqBypass1.Header.Set("X-Agy-Channel", "pi-ultra")
	gs.ServeHTTP(recBypass1, reqBypass1)
	if recBypass1.Code != http.StatusForbidden {
		t.Fatalf("SECURITY VIOLATION: AGY-only key bypassed allowlist via X-Agy-Channel: pi-ultra on /v1/messages: code=%d body=%s", recBypass1.Code, recBypass1.Body.String())
	}

	// 3b. AGY-only key MUST NOT bypass allowlist via X-Agy-Channel: pi-ultra on /v1beta/models.
	recBypass2 := httptest.NewRecorder()
	reqBypass2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/gemini-4-neon:generateContent",
		strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"bypass"}]}]}`))
	reqBypass2.Header.Set("Content-Type", "application/json")
	reqBypass2.Header.Set("x-goog-api-key", agyOnlyPlain)
	reqBypass2.Header.Set("X-Agy-Channel", "pi-ultra")
	gs.ServeHTTP(recBypass2, reqBypass2)
	if recBypass2.Code != http.StatusForbidden {
		t.Fatalf("SECURITY VIOLATION: AGY-only key bypassed allowlist via X-Agy-Channel: pi-ultra on /v1beta: code=%d body=%s", recBypass2.Code, recBypass2.Body.String())
	}

	// 3c. Pi-Ultra-only key MUST succeed with unprefixed model + X-Agy-Channel: pi-ultra on /v1/messages.
	recAllow1 := httptest.NewRecorder()
	reqAllow1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"gemini-4-neon","max_tokens":32,"messages":[{"role":"user","content":"hello-piu-ck"}]}`))
	reqAllow1.Header.Set("Content-Type", "application/json")
	reqAllow1.Header.Set("x-api-key", piuOnlyPlain)
	reqAllow1.Header.Set("X-Agy-Channel", "pi-ultra")
	gs.ServeHTTP(recAllow1, reqAllow1)
	if recAllow1.Code != http.StatusOK || recAllow1.Header().Get("X-Agy-Channel") != "pi-ultra" {
		t.Fatalf("Pi-Ultra-only key failed with X-Agy-Channel: pi-ultra on /v1/messages: code=%d ch=%q body=%s",
			recAllow1.Code, recAllow1.Header().Get("X-Agy-Channel"), recAllow1.Body.String())
	}

	// 3d. Pi-Ultra-only key MUST succeed with unprefixed model + X-Agy-Channel: pi-ultra on /v1beta.
	recAllow2 := httptest.NewRecorder()
	reqAllow2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/gemini-4-neon:generateContent",
		strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"hello-piu-gem-ck"}]}]}`))
	reqAllow2.Header.Set("Content-Type", "application/json")
	reqAllow2.Header.Set("x-goog-api-key", piuOnlyPlain)
	reqAllow2.Header.Set("X-Agy-Channel", "pi-ultra")
	gs.ServeHTTP(recAllow2, reqAllow2)
	if recAllow2.Code != http.StatusOK || recAllow2.Header().Get("X-Agy-Channel") != "pi-ultra" {
		t.Fatalf("Pi-Ultra-only key failed with X-Agy-Channel: pi-ultra on /v1beta: code=%d ch=%q body=%s",
			recAllow2.Code, recAllow2.Header().Get("X-Agy-Channel"), recAllow2.Body.String())
	}

	// 4. P1 #8: X-Agy-Channel: pi-ultra MUST fail closed (503) when !HasPiBinary().
	GlobalPiUltraManager.mu.Lock()
	savedBin := GlobalPiUltraManager.piBinPath
	GlobalPiUltraManager.piBinPath = ""
	GlobalPiUltraManager.mu.Unlock()
	t.Cleanup(func() {
		GlobalPiUltraManager.mu.Lock()
		GlobalPiUltraManager.piBinPath = savedBin
		GlobalPiUltraManager.mu.Unlock()
	})
	recNoBin := httptest.NewRecorder()
	reqNoBin := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"gemini-4-neon","max_tokens":32,"messages":[{"role":"user","content":"no-bin"}]}`))
	reqNoBin.Header.Set("Content-Type", "application/json")
	reqNoBin.Header.Set("x-api-key", "master-pi-rev-secret")
	reqNoBin.Header.Set("X-Agy-Channel", "pi-ultra")
	gs.ServeHTTP(recNoBin, reqNoBin)
	if recNoBin.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP 503 fail-closed when !HasPiBinary() with X-Agy-Channel: pi-ultra, got %d body=%s", recNoBin.Code, recNoBin.Body.String())
	}
}

func TestPiUltraOpenAIResponsesStreamLifecycleAndToolResume(t *testing.T) {
	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	parseSSE := func(body string) []map[string]any {
		var out []map[string]any
		for _, line := range strings.Split(body, "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var m map[string]any
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &m); err == nil {
				out = append(out, m)
			}
		}
		return out
	}

	// Turn 1: streaming /v1/responses triggering thinking + tool call (Read)
	body1 := `{
		"model": "pi-ultra/gemini-4-carbon",
		"stream": true,
		"prompt_cache_key": "resp-sess-tool-1",
		"instructions": "Be concise",
		"tools": [{"type": "function", "name": "Read", "description": "Read file", "parameters": {"type": "object", "properties": {"key": {"type": "string"}}}}],
		"input": [{"role": "user", "content": [{"type": "input_text", "text": "TRIGGER_TOOL read alpha"}]}]
	}`
	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/responses", strings.NewReader(body1))
	req1.Header.Set("Content-Type", "application/json")
	gs.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1 /v1/responses failed: %d %s", rec1.Code, rec1.Body.String())
	}
	evs1 := parseSSE(rec1.Body.String())
	seenTypes1 := make(map[string]int)
	prevSeq := -1
	var fcDone map[string]any
	var comp1 map[string]any
	for _, ev := range evs1 {
		tp, _ := ev["type"].(string)
		seenTypes1[tp]++
		if seqF, ok := ev["sequence_number"].(float64); ok {
			if int(seqF) <= prevSeq {
				t.Fatalf("non-monotonic sequence_number: prev=%d cur=%d ev=%+v", prevSeq, int(seqF), ev)
			}
			prevSeq = int(seqF)
		} else {
			t.Fatalf("missing sequence_number on %s: %+v", tp, ev)
		}
		if tp == "response.output_item.done" {
			if item, ok := ev["item"].(map[string]any); ok && item["type"] == "function_call" {
				fcDone = item
			}
		}
		if tp == "response.completed" {
			comp1 = ev
		}
	}
	for _, reqEv := range []string{
		"response.created",
		"response.in_progress",
		"response.output_item.added",
		"response.reasoning_summary_part.added",
		"response.reasoning_summary_text.delta",
		"response.reasoning_summary_text.done",
		"response.reasoning_summary_part.done",
		"response.function_call_arguments.delta",
		"response.function_call_arguments.done",
		"response.output_item.done",
		"response.completed",
	} {
		if seenTypes1[reqEv] == 0 {
			t.Fatalf("turn 1 missing required OpenAI Responses SSE event %q (got %+v)\nraw:\n%s", reqEv, seenTypes1, rec1.Body.String())
		}
	}
	if fcDone == nil || fcDone["call_id"] != "call_fake_park_1" || fcDone["name"] != "Read" || fcDone["status"] != "completed" {
		t.Fatalf("turn 1 function_call output_item.done invalid: %+v", fcDone)
	}
	respObj1, _ := comp1["response"].(map[string]any)
	usageObj1, _ := respObj1["usage"].(map[string]any)
	inDet1, _ := usageObj1["input_tokens_details"].(map[string]any)
	outDet1, _ := usageObj1["output_tokens_details"].(map[string]any)
	if inDet1 == nil || int(inDet1["cached_tokens"].(float64)) != 40 || outDet1 == nil || int(outDet1["reasoning_tokens"].(float64)) != 10 {
		t.Fatalf("turn 1 response.completed usage details mismatch: %+v", usageObj1)
	}

	// Turn 2: resume parked tool via function_call_output (with a replayed reasoning item + array output)
	body2 := `{
		"model": "pi-ultra/gemini-4-carbon",
		"stream": true,
		"prompt_cache_key": "resp-sess-tool-1",
		"instructions": "Be concise",
		"tools": [{"type": "function", "name": "Read", "description": "Read file", "parameters": {"type": "object", "properties": {"key": {"type": "string"}}}}],
		"input": [
			{"role": "user", "content": [{"type": "input_text", "text": "TRIGGER_TOOL read alpha"}]},
			{"type": "reasoning", "id": "rs_prev", "summary": [{"type": "summary_text", "text": "need tool"}]},
			{"type": "function_call", "call_id": "call_fake_park_1", "name": "Read", "arguments": "{\"key\":\"alpha\"}"},
			{"type": "function_call_output", "call_id": "call_fake_park_1", "output": [{"type": "input_text", "text": "FILE_CONTENTS_42"}]}
		]
	}`
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/responses", strings.NewReader(body2))
	req2.Header.Set("Content-Type", "application/json")
	gs.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2 /v1/responses failed: %d %s", rec2.Code, rec2.Body.String())
	}
	evs2 := parseSSE(rec2.Body.String())
	seenTypes2 := make(map[string]int)
	var textDone string
	for _, ev := range evs2 {
		tp, _ := ev["type"].(string)
		seenTypes2[tp]++
		if tp == "response.output_text.done" {
			textDone, _ = ev["text"].(string)
		}
	}
	for _, reqEv := range []string{
		"response.created",
		"response.output_item.added",
		"response.content_part.added",
		"response.output_text.delta",
		"response.output_text.done",
		"response.content_part.done",
		"response.output_item.done",
		"response.completed",
	} {
		if seenTypes2[reqEv] == 0 {
			t.Fatalf("turn 2 missing required OpenAI Responses SSE event %q (got %+v)\nraw:\n%s", reqEv, seenTypes2, rec2.Body.String())
		}
	}
	if textDone != "RESUMED:FILE_CONTENTS_42" {
		t.Fatalf("turn 2 expected parked tool resume text RESUMED:FILE_CONTENTS_42, got %q", textDone)
	}

	// Verify BOTH turns reused the exact same worker + sessionKey with sessionReuses >= 1
	dashHandler := gs.DashboardOnlyHandler()
	recDash := httptest.NewRecorder()
	dashHandler.ServeHTTP(recDash, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/dashboard", nil))
	var dash struct {
		LiveWorkersList []map[string]any    `json:"liveWorkersList"`
		RecentTurns     []PiUltraTurnRecord `json:"recentTurns"`
	}
	if err := json.Unmarshal(recDash.Body.Bytes(), &dash); err != nil {
		t.Fatalf("decode dash failed: %v", err)
	}
	if len(dash.RecentTurns) < 2 {
		t.Fatalf("expected >=2 turns, got %d", len(dash.RecentTurns))
	}
	t2, t1 := dash.RecentTurns[0], dash.RecentTurns[1]
	if t1.SessionKey != "resp-sess-tool-1" || t2.SessionKey != "resp-sess-tool-1" {
		t.Fatalf("expected sessionKey resp-sess-tool-1 on both turns, got t1=%q t2=%q", t1.SessionKey, t2.SessionKey)
	}
	if t1.WorkerID == "" || t1.WorkerID != t2.WorkerID {
		t.Fatalf("expected parked tool resume on SAME worker, got t1=%q t2=%q", t1.WorkerID, t2.WorkerID)
	}
	if len(dash.LiveWorkersList) != 1 || int(dash.LiveWorkersList[0]["sessionReuses"].(float64)) < 1 {
		t.Fatalf("expected 1 reused worker (no orphan), got %+v", dash.LiveWorkersList)
	}
}

func TestPiUltraV286SessionCollisionModelIsolationAndHelperThinkingCap(t *testing.T) {
	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	// 1. Two headerless sessions with identical >2KB boilerplate prefix but different trailing prompt MUST NOT collide.
	sharedBoilerplate := strings.Repeat("workspace-context-rule-line-0123456789\n", 80) // >3KB
	sendAnthro := func(hdrs map[string]string, payload map[string]any) *httptest.ResponseRecorder {
		b, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		gs.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /v1/messages failed: %d %s", rec.Code, rec.Body.String())
		}
		return rec
	}

	sendAnthro(nil, map[string]any{
		"model":      "pi-ultra/gemini-4-carbon",
		"max_tokens": 2048,
		"system":     "shared system prompt",
		"messages":   []map[string]any{{"role": "user", "content": sharedBoilerplate + "\nTask Alpha: audit billing"}},
	})
	sendAnthro(nil, map[string]any{
		"model":      "pi-ultra/gemini-4-carbon",
		"max_tokens": 2048,
		"system":     "shared system prompt",
		"messages":   []map[string]any{{"role": "user", "content": sharedBoilerplate + "\nTask Beta: refactor router"}},
	})

	dashHandler := gs.DashboardOnlyHandler()
	getDash := func() (workers []map[string]any, turns []PiUltraTurnRecord) {
		rec := httptest.NewRecorder()
		dashHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/dashboard", nil))
		var d struct {
			LiveWorkersList []map[string]any    `json:"liveWorkersList"`
			RecentTurns     []PiUltraTurnRecord `json:"recentTurns"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
			t.Fatalf("decode dash: %v", err)
		}
		return d.LiveWorkersList, d.RecentTurns
	}

	_, turns1 := getDash()
	if len(turns1) < 2 {
		t.Fatalf("expected >=2 turns, got %d", len(turns1))
	}
	if turns1[0].SessionKey == turns1[1].SessionKey {
		t.Fatalf("COLLISION: distinct tasks behind >2KB boilerplate shared sessionKey %q", turns1[0].SessionKey)
	}
	if turns1[0].WorkerID == turns1[1].WorkerID {
		t.Fatalf("COLLISION: distinct tasks shared workerId %q", turns1[0].WorkerID)
	}

	// 2. Same explicit session ID calling neon + hydrogen MUST keep separate model workers (no hijacking).
	sendAnthro(map[string]string{"X-Session-Id": "sess-dual-model"}, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"messages":   []map[string]any{{"role": "user", "content": "main coding task"}},
	})
	sendAnthro(map[string]string{"X-Session-Id": "sess-dual-model"}, map[string]any{
		"model":         "pi-ultra/gemini-4-hydrogen",
		"max_tokens":    128,
		"output_config": map[string]any{"effort": "max"},
		"messages":      []map[string]any{{"role": "user", "content": "classify topic"}},
	})
	_, turns2 := getDash()
	hydroTurn, neonTurn := turns2[0], turns2[1]
	if hydroTurn.WorkerID == neonTurn.WorkerID {
		t.Fatalf("cross-model hijack: hydrogen helper reused neon worker %q", neonTurn.WorkerID)
	}
	// 3. Tiny helper (max_tokens<=512, 0 tools, non-explicit tier) MUST cap thinking from xhigh -> low.
	if hydroTurn.ThinkingLevel != "low" {
		t.Fatalf("expected tiny helper thinking capped to low, got %q", hydroTurn.ThinkingLevel)
	}

	// 4. Genuine reasoning request (max_tokens=4096, 0 tools, effort=max) MUST preserve xhigh!
	sendAnthro(map[string]string{"X-Session-Id": "sess-real-reason"}, map[string]any{
		"model":         "pi-ultra/gemini-4-hydrogen",
		"max_tokens":    4096,
		"output_config": map[string]any{"effort": "max"},
		"messages":      []map[string]any{{"role": "user", "content": "prove Fermat little theorem"}},
	})
	_, turns3 := getDash()
	if turns3[0].ThinkingLevel != "xhigh" {
		t.Fatalf("expected genuine reasoning prompt to preserve xhigh, got %q", turns3[0].ThinkingLevel)
	}

	// 5. Session naming utility carrying parent X-Session-Id MUST isolate under util: and cap thinking to low.
	sendAnthro(map[string]string{"X-Session-Id": "sess-parent-cc"}, map[string]any{
		"model":         "pi-ultra/gemini-4-hydrogen",
		"max_tokens":    4096,
		"output_config": map[string]any{"effort": "max"},
		"system":        sessionNamingPrefix + " Write a 5 word title.",
		"messages":      []map[string]any{{"role": "user", "content": "hello world"}},
	})
	_, turns4 := getDash()
	if !strings.HasPrefix(turns4[0].SessionKey, "util:") || turns4[0].ThinkingLevel != "low" {
		t.Fatalf("expected session naming utility isolated under util: with low tier, got sid=%q tier=%q", turns4[0].SessionKey, turns4[0].ThinkingLevel)
	}
}

func TestPiUltraV287SubagentSharedSessionRootIsolation(t *testing.T) {
	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	postAnthroText := func(hdrs map[string]string, payload map[string]any) string {
		b, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		gs.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /v1/messages failed: %d %s", rec.Code, rec.Body.String())
		}
		var resp struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode anthropic response: %v body=%s", err, rec.Body.String())
		}
		for _, c := range resp.Content {
			if c.Type == "text" {
				return c.Text
			}
		}
		return ""
	}

	dashHandler := gs.DashboardOnlyHandler()
	getTurns := func() []PiUltraTurnRecord {
		rec := httptest.NewRecorder()
		dashHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/dashboard", nil))
		var d struct {
			RecentTurns []PiUltraTurnRecord `json:"recentTurns"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
			t.Fatalf("decode dash: %v", err)
		}
		return d.RecentTurns
	}

	// 1. Main Claude Code conversation starts on X-Claude-Code-Session-Id=cc-sess-1 + gemini-4-neon.
	mainReply1 := postAnthroText(map[string]string{"X-Claude-Code-Session-Id": "cc-sess-1"}, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"system":     "You are Claude Code.\nDynamic tail v1",
		"messages": []map[string]any{
			{"role": "user", "content": "<system-reminder>ts=1</system-reminder>\nMain task: audit payment ledger"},
		},
	})
	turns1 := getTurns()
	mainWorkerID := turns1[0].WorkerID
	if mainWorkerID == "" {
		t.Fatalf("expected non-empty mainWorkerID")
	}

	// 2. Agent-id-less Subagent arrives with EXACT SAME X-Claude-Code-Session-Id AND SAME model,
	//    different opening user prompt -> MUST spawn an isolated worker instead of wiping main worker!
	_ = postAnthroText(map[string]string{"X-Claude-Code-Session-Id": "cc-sess-1"}, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"system":     "You are an Explore subagent.",
		"messages": []map[string]any{
			{"role": "user", "content": "Explore: find all auth middleware files"},
		},
	})
	turns2 := getTurns()
	subWorkerID := turns2[0].WorkerID
	if subWorkerID == "" || subWorkerID == mainWorkerID {
		t.Fatalf("SUBAGENT HIJACK: agent-id-less subagent reused/wiped main worker %q (got %q)", mainWorkerID, subWorkerID)
	}

	// 3. Main conversation resumes Turn 2 (with dynamic system tail change + exact prior history) ->
	//    MUST still reuse mainWorkerID cleanly with warm incremental reuse (inj=0)!
	mainReply2 := postAnthroText(map[string]string{"X-Claude-Code-Session-Id": "cc-sess-1"}, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"system":     "You are Claude Code.\nDynamic tail v2",
		"messages": []map[string]any{
			{"role": "user", "content": "<system-reminder>ts=1</system-reminder>\nMain task: audit payment ledger"},
			{"role": "assistant", "content": mainReply1},
			{"role": "user", "content": "Now inspect settlement table"},
		},
	})
	turns3 := getTurns()
	if turns3[0].WorkerID != mainWorkerID {
		t.Fatalf("main turn 2 lost warm worker: expected %q, got %q", mainWorkerID, turns3[0].WorkerID)
	}
	if !strings.Contains(mainReply2, "inj=0") {
		t.Fatalf("expected main turn 2 warm incremental reuse (inj=0) untouched by subagent, got: %s", mainReply2)
	}

	// 4. Explicit X-Claude-Code-Agent-Id subagent gets `:ag:<id>` scoped SessionKey + isolated worker.
	_ = postAnthroText(map[string]string{
		"X-Claude-Code-Session-Id": "cc-sess-1",
		"X-Claude-Code-Agent-Id":   "explore-99",
	}, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"messages": []map[string]any{
			{"role": "user", "content": "Check git status"},
		},
	})
	turns4 := getTurns()
	if turns4[0].SessionKey != "cc-sess-1:ag:explore-99" {
		t.Fatalf("expected agent-scoped sessionKey cc-sess-1:ag:explore-99, got %q", turns4[0].SessionKey)
	}
	if turns4[0].WorkerID == mainWorkerID || turns4[0].WorkerID == subWorkerID {
		t.Fatalf("expected explicit subagent to get its own worker, got %q (main=%q sub=%q)", turns4[0].WorkerID, mainWorkerID, subWorkerID)
	}
}

func TestPiUltraV288InjectedHistoryPreservedAcrossWarmReuse(t *testing.T) {
	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	postAnthro := func(hdrs map[string]string, payload map[string]any) (string, string) {
		b, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		gs.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /v1/messages failed: %d %s", rec.Code, rec.Body.String())
		}
		var resp struct {
			StopReason string `json:"stop_reason"`
			Content    []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode anthropic response: %v body=%s", err, rec.Body.String())
		}
		for _, c := range resp.Content {
			if c.Type == "text" {
				return c.Text, resp.StopReason
			}
		}
		return "", resp.StopReason
	}

	dashHandler := gs.DashboardOnlyHandler()
	getLatestTurn := func() PiUltraTurnRecord {
		rec := httptest.NewRecorder()
		dashHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/dashboard", nil))
		var d struct {
			RecentTurns []PiUltraTurnRecord `json:"recentTurns"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil || len(d.RecentTurns) == 0 {
			t.Fatalf("decode dash: %v len=%d", err, len(d.RecentTurns))
		}
		return d.RecentTurns[0]
	}

	// 1. Cold multi-turn history injection (stop, 0 tools) -> Turn 2 warm_reuse with rst=0, inj=0 on SAME worker.
	hdrs1 := map[string]string{"X-Claude-Code-Session-Id": "cc-inject-warm-1"}
	r1, stop1 := postAnthro(hdrs1, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"messages": []map[string]any{
			{"role": "user", "content": "prior question 1"},
			{"role": "assistant", "content": "prior answer 1"},
			{"role": "user", "content": "follow up after restart"},
		},
	})
	if stop1 != "end_turn" || !strings.Contains(r1, "inj=3|") || !strings.Contains(r1, "|rst=0") {
		t.Fatalf("expected cold inject_history (inj=3, rst=0), got stop=%q reply=%s", stop1, r1)
	}
	w1 := getLatestTurn().WorkerID

	r2, stop2 := postAnthro(hdrs1, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"messages": []map[string]any{
			{"role": "user", "content": "prior question 1"},
			{"role": "assistant", "content": "prior answer 1"},
			{"role": "user", "content": "follow up after restart"},
			{"role": "assistant", "content": r1},
			{"role": "user", "content": "next warm turn"},
		},
	})
	if stop2 != "end_turn" || !strings.Contains(r2, "inj=0|") || !strings.Contains(r2, "|rst=0") {
		t.Fatalf("expected warm_reuse (inj=0, rst=0) after inject_history stop, got stop=%q reply=%s", stop2, r2)
	}
	if gotW := getLatestTurn().WorkerID; gotW != w1 {
		t.Fatalf("expected same worker %q on warm_reuse, got %q", w1, gotW)
	}

	// 2. Diverged history on same root -> MUST send rst=1 + full injectMessages so bridge resets injectedPrefix.
	r3, _ := postAnthro(hdrs1, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"messages": []map[string]any{
			{"role": "user", "content": "prior question 1"},
			{"role": "assistant", "content": "EDITED_MID_HISTORY"},
			{"role": "user", "content": "diverged branch"},
		},
	})
	if !strings.Contains(r3, "inj=3|") || !strings.Contains(r3, "|rst=1") {
		t.Fatalf("expected resetSession (inj=3, rst=1) on diverged history with same root, got: %s", r3)
	}

	// 3. Cold inject_history -> toolUse -> parked_resume (stop) -> next turn warm_reuse (inj=0, rst=0).
	hdrs2 := map[string]string{"X-Claude-Code-Session-Id": "cc-inject-tool-2"}
	_, stopT1 := postAnthro(hdrs2, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"tools":      []map[string]any{{"name": "read_file", "input_schema": map[string]any{"type": "object"}}},
		"messages": []map[string]any{
			{"role": "user", "content": "deep context root"},
			{"role": "assistant", "content": "deep context reply"},
			{"role": "user", "content": "TRIGGER_TOOL"},
		},
	})
	if stopT1 != "tool_use" {
		t.Fatalf("expected tool_use on injected tool turn, got %q", stopT1)
	}
	w2 := getLatestTurn().WorkerID
	resumedTxt, stopT2 := postAnthro(hdrs2, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"tools":      []map[string]any{{"name": "read_file", "input_schema": map[string]any{"type": "object"}}},
		"messages": []map[string]any{
			{"role": "user", "content": "deep context root"},
			{"role": "assistant", "content": "deep context reply"},
			{"role": "user", "content": "TRIGGER_TOOL"},
			{"role": "assistant", "content": []map[string]any{{"type": "tool_use", "id": "call_fake_park_1", "name": "read_file", "input": map[string]any{"key": "alpha"}}}},
			{"role": "user", "content": []map[string]any{{"type": "tool_result", "tool_use_id": "call_fake_park_1", "content": "OK_TOOL_DATA"}}},
		},
	})
	if stopT2 != "end_turn" || resumedTxt != "RESUMED:OK_TOOL_DATA" {
		t.Fatalf("expected parked resume end_turn, got stop=%q txt=%q", stopT2, resumedTxt)
	}
	rAfterTool, _ := postAnthro(hdrs2, map[string]any{
		"model":      "pi-ultra/gemini-4-neon",
		"max_tokens": 2048,
		"tools":      []map[string]any{{"name": "read_file", "input_schema": map[string]any{"type": "object"}}},
		"messages": []map[string]any{
			{"role": "user", "content": "deep context root"},
			{"role": "assistant", "content": "deep context reply"},
			{"role": "user", "content": "TRIGGER_TOOL"},
			{"role": "assistant", "content": []map[string]any{{"type": "tool_use", "id": "call_fake_park_1", "name": "read_file", "input": map[string]any{"key": "alpha"}}}},
			{"role": "user", "content": []map[string]any{{"type": "tool_result", "tool_use_id": "call_fake_park_1", "content": "OK_TOOL_DATA"}}},
			{"role": "assistant", "content": resumedTxt},
			{"role": "user", "content": "post tool follow up"},
		},
	})
	if !strings.Contains(rAfterTool, "inj=0|") || !strings.Contains(rAfterTool, "|rst=0") {
		t.Fatalf("expected warm_reuse (inj=0, rst=0) after inject->parked_resume->stop, got: %s", rAfterTool)
	}
	if gotW2 := getLatestTurn().WorkerID; gotW2 != w2 {
		t.Fatalf("expected same worker %q after inject->parked_resume->stop, got %q", w2, gotW2)
	}
}

func TestPiUltraV289GeoBlockFailoverProxyRecoveryAndProbeBlock(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	// Create 2 accounts: acc-hk (simulates HK geo-blocked exit) + acc-sg (healthy peer).
	for _, id := range []string{"acc-hk", "acc-sg"} {
		rec := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{"id": id, "label": id})
		if rec.Code != http.StatusOK {
			t.Fatalf("create %s: %d %s", id, rec.Code, rec.Body.String())
		}
		markFakePiAccountReady(t, mgr, id)
	}
	f := false
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "default", Enabled: &f}); err != nil {
		t.Fatalf("disable default: %v", err)
	}
	mgr.mu.RLock()
	hkDir := mgr.accounts["acc-hk"].AgentDir
	mgr.mu.RUnlock()
	if err := os.WriteFile(filepath.Join(hkDir, "fail_location"), []byte("1"), 0600); err != nil {
		t.Fatalf("write fail_location marker: %v", err)
	}

	// Route via manual-active -> acc-hk with failover enabled: MUST transparently failover to acc-sg!
	tr := true
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:        strPtr(PiRouteStrategyManualActive),
		ActiveAccountID: strPtr("acc-hk"),
		FailoverOn429:   &tr,
	}); err != nil {
		t.Fatalf("update routing: %v", err)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-carbon","stream":false,"messages":[{"role":"user","content":"geo-failover-check"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Session-Id", "sess-geo-1")
	gs.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 after pre-stream geo-block failover, got %d %s", rec.Code, rec.Body.String())
	}
	if gotAcc := rec.Header().Get("X-Agy-Pi-Account"); gotAcc != "acc-sg" {
		t.Fatalf("expected failover to acc-sg, got %q", gotAcc)
	}

	// Verify acc-hk is cooled with location_not_supported and its stale worker was stopped.
	mgr.mu.RLock()
	cdReason := mgr.accounts["acc-hk"].CooldownReason
	cdUntil := mgr.accounts["acc-hk"].CooldownUntil
	mgr.mu.RUnlock()
	if cdReason != "location_not_supported" || cdUntil <= time.Now().Unix() {
		t.Fatalf("expected acc-hk in location_not_supported cooldown, got reason=%q until=%d", cdReason, cdUntil)
	}

	// Switching acc-hk proxy preset via UpsertAccountEx MUST immediately clear location_not_supported cooldown & LastError!
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{
		ID:          "acc-hk",
		ProxyPreset: strPtr("direct"),
	}); err != nil {
		t.Fatalf("switch proxy preset: %v", err)
	}
	mgr.mu.RLock()
	cdReasonAfter := mgr.accounts["acc-hk"].CooldownReason
	cdUntilAfter := mgr.accounts["acc-hk"].CooldownUntil
	lastErrAfter := mgr.accounts["acc-hk"].LastError
	mgr.mu.RUnlock()
	if cdReasonAfter != "" || cdUntilAfter != 0 || lastErrAfter != "" {
		t.Fatalf("expected proxy change to clear geo cooldown/error, got reason=%q until=%d err=%q", cdReasonAfter, cdUntilAfter, lastErrAfter)
	}

	// ProbeExitIP returning country=HK MUST fail with explicit blocked-region warning.
	prevIPURL, prevGURL := piUltraProbeIPURL, piUltraProbeGoogleURL
	t.Cleanup(func() {
		piUltraProbeIPURL = prevIPURL
		piUltraProbeGoogleURL = prevGURL
	})
	hkSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ip" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ip":"203.0.113.9","country":"HK","region":"Hong Kong","city":"Hong Kong","org":"AS9999 HKNet"}`))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer hkSrv.Close()
	piUltraProbeIPURL = hkSrv.URL + "/ip"
	piUltraProbeGoogleURL = hkSrv.URL + "/g204"

	pr, _, _ := mgr.ProbeExitIP(context.Background(), PiUltraProbeRequest{AccountID: "acc-hk"})
	if pr.OK || !strings.Contains(pr.Error, "HK") {
		t.Fatalf("expected HK exit probe to report OK=false with HK warning, got %+v", pr)
	}
}

func TestPiUltraV2810Overloaded503AndClientCancelHardening(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	for _, id := range []string{"acc-jp", "acc-sg", "acc-cancel", "acc-crash"} {
		rec := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{"id": id, "label": id})
		if rec.Code != http.StatusOK {
			t.Fatalf("create %s: %d %s", id, rec.Code, rec.Body.String())
		}
		markFakePiAccountReady(t, mgr, id)
	}
	f := false
	for _, id := range []string{"default", "acc-cancel", "acc-crash"} {
		if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: id, Enabled: &f}); err != nil {
			t.Fatalf("disable %s: %v", id, err)
		}
	}

	mgr.mu.RLock()
	jpDir := mgr.accounts["acc-jp"].AgentDir
	sgDir := mgr.accounts["acc-sg"].AgentDir
	cancelDir := mgr.accounts["acc-cancel"].AgentDir
	crashDir := mgr.accounts["acc-crash"].AgentDir
	mgr.mu.RUnlock()

	if err := os.WriteFile(filepath.Join(jpDir, "fail_503"), []byte("1"), 0600); err != nil {
		t.Fatalf("write fail_503: %v", err)
	}

	// 1. Fast 503 high demand on acc-jp -> cools acc-jp (upstream_overloaded_503), clears sticky, fails over once to acc-sg (200 OK).
	tr := true
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{
		Strategy:        strPtr(PiRouteStrategyManualActive),
		ActiveAccountID: strPtr("acc-jp"),
		FailoverOn429:   &tr,
		StickySession:   &tr,
	}); err != nil {
		t.Fatalf("update routing: %v", err)
	}

	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-neon","stream":false,"messages":[{"role":"user","content":"overloaded-failover"}]}`))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("X-Session-Id", "sess-503-1")
	gs.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected 200 after fast-503 failover, got %d %s", rec1.Code, rec1.Body.String())
	}
	if gotAcc := rec1.Header().Get("X-Agy-Pi-Account"); gotAcc != "acc-sg" {
		t.Fatalf("expected fast-503 failover to acc-sg, got %q", gotAcc)
	}
	mgr.mu.RLock()
	jpReason := mgr.accounts["acc-jp"].CooldownReason
	jpUntil := mgr.accounts["acc-jp"].CooldownUntil
	mgr.mu.RUnlock()
	if jpReason != "upstream_overloaded_503" || jpUntil <= time.Now().Unix() {
		t.Fatalf("expected acc-jp in upstream_overloaded_503 cooldown, got reason=%q until=%d", jpReason, jpUntil)
	}

	// 2. When ALL accounts hit 503 high demand -> returns HTTP 503 overloaded_error (NOT 502) and does not set x-should-retry=false.
	if err := mgr.ClearCooldown("acc-jp"); err != nil {
		t.Fatalf("clear acc-jp cooldown: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sgDir, "fail_503"), []byte("1"), 0600); err != nil {
		t.Fatalf("write sg fail_503: %v", err)
	}
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-neon","stream":false,"messages":[{"role":"user","content":"all-503"}]}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Session-Id", "sess-503-2")
	gs.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP 503 on overloaded upstream, got %d %s", rec2.Code, rec2.Body.String())
	}
	if !strings.Contains(rec2.Body.String(), `"overloaded_error"`) {
		t.Fatalf("expected overloaded_error type, got %s", rec2.Body.String())
	}
	if rec2.Header().Get("x-should-retry") == "false" {
		t.Fatalf("expected transient 503 overloaded_error to remain retryable")
	}

	// 3. Client disconnect (context.Canceled/DeadlineExceeded) during worker startup MUST NOT pollute acc.LastError
	//    or record a fake 502 upstream error; instead it records a dedicated 499 client_canceled telemetry turn (P0-2).
	if err := os.WriteFile(filepath.Join(cancelDir, "slow_startup"), []byte("1"), 0600); err != nil {
		t.Fatalf("write slow_startup: %v", err)
	}
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "acc-cancel", Enabled: &tr}); err != nil {
		t.Fatalf("enable acc-cancel: %v", err)
	}
	getRecentTurns := func() []PiUltraTurnRecord {
		rec := httptest.NewRecorder()
		dashHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/dashboard", nil))
		var d struct {
			RecentTurns []PiUltraTurnRecord `json:"recentTurns"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
			t.Fatalf("decode dash: %v", err)
		}
		return d.RecentTurns
	}
	turnsBefore := len(getRecentTurns())
	ctxCancel, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	rec3 := httptest.NewRecorder()
	req3 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-carbon","stream":true,"messages":[{"role":"user","content":"cancel-me"}]}`)).WithContext(ctxCancel)
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("X-Agy-Pi-Account", "acc-cancel")
	req3.Header.Set("X-Session-Id", "sess-cancel-1")
	gs.ServeHTTP(rec3, req3)

	mgr.mu.RLock()
	cancelErr := mgr.accounts["acc-cancel"].LastError
	mgr.mu.RUnlock()
	if cancelErr != "" {
		t.Fatalf("client cancel during startup polluted acc.LastError: %q", cancelErr)
	}
	turnsAfter := getRecentTurns()
	if len(turnsAfter) != turnsBefore+1 || turnsAfter[0].HTTPStatus != 499 || turnsAfter[0].StopReason != "client_canceled" {
		t.Fatalf("expected dedicated 499 client_canceled telemetry record (not fake 502): before=%d after=%d latest=%+v", turnsBefore, len(turnsAfter), turnsAfter)
	}

	// 4. Abrupt worker crash before any stream output on streaming /v1/messages MUST return HTTP 502 JSON error (never empty 200).
	if err := os.WriteFile(filepath.Join(crashDir, "crash_mid_turn"), []byte("1"), 0600); err != nil {
		t.Fatalf("write crash_mid_turn: %v", err)
	}
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "acc-crash", Enabled: &tr}); err != nil {
		t.Fatalf("enable acc-crash: %v", err)
	}
	rec4 := httptest.NewRecorder()
	req4 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-carbon","stream":true,"messages":[{"role":"user","content":"crash-me"}]}`))
	req4.Header.Set("Content-Type", "application/json")
	req4.Header.Set("X-Agy-Pi-Account", "acc-crash")
	req4.Header.Set("X-Session-Id", "sess-crash-1")
	gs.ServeHTTP(rec4, req4)
	if rec4.Code != http.StatusBadGateway {
		t.Fatalf("expected HTTP 502 on abrupt pre-stream worker crash, got %d %s", rec4.Code, rec4.Body.String())
	}
}

func TestPiUltraV2811QuotaBalancedMalformedRetryAndImageOnlyGuard(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	for _, id := range []string{"acc-lo", "acc-mid", "acc-hi", "acc-unk"} {
		rec := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{"id": id, "label": id})
		if rec.Code != http.StatusOK {
			t.Fatalf("create %s: %d %s", id, rec.Code, rec.Body.String())
		}
		markFakePiAccountReady(t, mgr, id)
	}
	f := false
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "default", Enabled: &f}); err != nil {
		t.Fatalf("disable default: %v", err)
	}

	// Set remaining quotas: acc-lo=30%, acc-mid=60%, acc-hi=85%, acc-unk=nil (gets avg=58.33%).
	setRem := func(id string, rem float64) {
		r := rem
		u := 100.0 - rem
		mgr.mu.Lock()
		mgr.accounts[id].LastQuota = &PiUltraQuotaSnapshot{
			Status:              PiQuotaStateKnown,
			RemainingPercentage: &r,
			UsedPercentage:      &u,
			CheckedAt:           time.Now().Unix(),
		}
		mgr.mu.Unlock()
	}
	setRem("acc-lo", 30.0)
	setRem("acc-mid", 60.0)
	setRem("acc-hi", 85.0)

	// 1. Update routing to quota-balanced via HTTP API and verify ordering + inflight spread.
	recStrat := postDashJSON(t, dashHandler, "/api/pi-ultra/routing", map[string]any{
		"strategy":      "quota-balanced",
		"stickySession": false,
		"failoverOn429": true,
	})
	if recStrat.Code != http.StatusOK || !strings.Contains(recStrat.Body.String(), `"strategy":"quota-balanced"`) {
		t.Fatalf("set quota-balanced failed: %d %s", recStrat.Code, recStrat.Body.String())
	}

	a1, _, rel1, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a1.ID != "acc-hi" {
		t.Fatalf("expected quota-balanced #1 to pick acc-hi (85%%), got acc=%+v err=%v", a1, err)
	}
	// Hold 5 inflight on acc-hi -> effective score 85 - 25 = 60, tie-broken / beaten when 6th inflight makes 55 < acc-mid(60).
	held := []func(){rel1}
	for i := 0; i < 5; i++ {
		held = append(held, mgr.AcquireInflight("acc-hi"))
	}
	a2, _, rel2, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a2.ID != "acc-mid" {
		t.Fatalf("expected quota-balanced burst spread to pick acc-mid (60%% vs acc-hi 55%%), got acc=%+v err=%v", a2, err)
	}
	rel2()
	// Hold 1 inflight on acc-mid (score 55) -> acc-unk (avg known 58.33%) should beat both acc-mid (55) and acc-hi (55) and acc-lo (30)!
	held = append(held, mgr.AcquireInflight("acc-mid"))
	a3, _, rel3, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a3.ID != "acc-unk" {
		t.Fatalf("expected quota-balanced unknown-quota fallback avg (58.3%%) to pick acc-unk, got acc=%+v err=%v", a3, err)
	}
	rel3()
	for _, rel := range held {
		rel()
	}

	// 2. RecordSuccess MUST clear expired CooldownReason while keeping active future cooldowns intact.
	mgr.mu.Lock()
	mgr.accounts["acc-hi"].CooldownUntil = time.Now().Unix() - 10
	mgr.accounts["acc-hi"].CooldownReason = "upstream_overloaded_503"
	mgr.accounts["acc-lo"].CooldownUntil = time.Now().Unix() + 120
	mgr.accounts["acc-lo"].CooldownReason = "rate_limit_429"
	mgr.mu.Unlock()

	mgr.RecordSuccess("acc-hi", 10, 5, 0, 0)
	mgr.RecordSuccess("acc-lo", 10, 5, 0, 0)

	mgr.mu.RLock()
	hiCD, hiReason := mgr.accounts["acc-hi"].CooldownUntil, mgr.accounts["acc-hi"].CooldownReason
	loCD, loReason := mgr.accounts["acc-lo"].CooldownUntil, mgr.accounts["acc-lo"].CooldownReason
	mgr.mu.RUnlock()
	if hiCD != 0 || hiReason != "" {
		t.Fatalf("expected expired cooldown cleared on RecordSuccess, got until=%d reason=%q", hiCD, hiReason)
	}
	if loCD <= time.Now().Unix() || loReason != "rate_limit_429" {
		t.Fatalf("expected active future cooldown preserved on RecordSuccess, got until=%d reason=%q", loCD, loReason)
	}
	_ = mgr.ClearCooldown("acc-lo")

	// 3. Malformed response (#12987): no account cooldown, fast pre-stream retry recovers 200 OK on healthy peer;
	//    when all accounts fail malformed, returns HTTP 503 transient_upstream_error (retryable).
	mgr.mu.RLock()
	hiDir := mgr.accounts["acc-hi"].AgentDir
	midDir := mgr.accounts["acc-mid"].AgentDir
	mgr.mu.RUnlock()
	if err := os.WriteFile(filepath.Join(hiDir, "fail_malformed"), []byte("1"), 0600); err != nil {
		t.Fatalf("write fail_malformed: %v", err)
	}
	for _, id := range []string{"acc-lo", "acc-unk"} {
		_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: id, Enabled: &f})
	}

	recM1 := httptest.NewRecorder()
	reqM1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-neon","stream":false,"messages":[{"role":"user","content":"malformed-recover"}]}`))
	reqM1.Header.Set("Content-Type", "application/json")
	reqM1.Header.Set("X-Session-Id", "sess-malformed-1")
	gs.ServeHTTP(recM1, reqM1)
	if recM1.Code != http.StatusOK {
		t.Fatalf("expected 200 after fast malformed-response retry, got %d %s", recM1.Code, recM1.Body.String())
	}
	if gotAcc := recM1.Header().Get("X-Agy-Pi-Account"); gotAcc != "acc-mid" {
		t.Fatalf("expected malformed retry to land on acc-mid, got %q", gotAcc)
	}
	mgr.mu.RLock()
	hiCDMal := mgr.accounts["acc-hi"].CooldownUntil
	mgr.mu.RUnlock()
	if hiCDMal > time.Now().Unix() {
		t.Fatalf("malformed response should NOT put account into cooldown, got until=%d", hiCDMal)
	}

	// Both acc-hi and acc-mid fail malformed -> returns HTTP 503 transient_upstream_error (retryable).
	if err := os.WriteFile(filepath.Join(midDir, "fail_malformed"), []byte("1"), 0600); err != nil {
		t.Fatalf("write mid fail_malformed: %v", err)
	}
	recM2 := httptest.NewRecorder()
	reqM2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages",
		strings.NewReader(`{"model":"pi-ultra/gemini-4-neon","stream":false,"messages":[{"role":"user","content":"malformed-all"}]}`))
	reqM2.Header.Set("Content-Type", "application/json")
	reqM2.Header.Set("X-Session-Id", "sess-malformed-2")
	gs.ServeHTTP(recM2, reqM2)
	if recM2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP 503 on persistent malformed response, got %d %s", recM2.Code, recM2.Body.String())
	}
	if !strings.Contains(recM2.Body.String(), `"transient_upstream_error"`) {
		t.Fatalf("expected transient_upstream_error, got %s", recM2.Body.String())
	}
	if recM2.Header().Get("x-should-retry") == "false" {
		t.Fatalf("malformed response 503 must remain retryable")
	}

	// 4. Image-only user turn (#12964 guard): Anthropic + OpenAI Chat MUST inject non-empty placeholder text "[image]".
	_ = os.Remove(filepath.Join(hiDir, "fail_malformed"))
	tinyPNG := base64.StdEncoding.EncodeToString([]byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a})
	recImg := httptest.NewRecorder()
	imgPayload := fmt.Sprintf(`{"model":"pi-ultra/gemini-4-carbon","stream":false,"messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"%s"}}]}]}`, tinyPNG)
	reqImg := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", strings.NewReader(imgPayload))
	reqImg.Header.Set("Content-Type", "application/json")
	reqImg.Header.Set("X-Agy-Pi-Account", "acc-hi")
	gs.ServeHTTP(recImg, reqImg)
	if recImg.Code != http.StatusOK {
		t.Fatalf("image-only Anthropic request failed: %d %s", recImg.Code, recImg.Body.String())
	}
	if !strings.Contains(recImg.Body.String(), "msg=[image]|") || !strings.Contains(recImg.Body.String(), "|imgs=1|") {
		t.Fatalf("expected image-only turn to receive msg=[image] and imgs=1, got %s", recImg.Body.String())
	}

	// Multi-turn history with an earlier image-only user turn MUST also carry non-empty text in PiMessages.
	normReq, err := normalizePiUltraRequest(
		httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", nil),
		"/v1/chat/completions",
		map[string]any{
			"model": "pi-ultra/gemini-4-carbon",
			"messages": []any{
				map[string]any{
					"role": "user",
					"content": []any{
						map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + tinyPNG}},
					},
				},
				map[string]any{"role": "assistant", "content": "I see a PNG."},
				map[string]any{
					"role": "user",
					"content": []any{
						map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + tinyPNG}},
					},
				},
			},
		},
		"",
		false,
	)
	if err != nil {
		t.Fatalf("normalizePiUltraRequest image-only history failed: %v", err)
	}
	if normReq.LastUserText != "[image]" {
		t.Fatalf("expected LastUserText=[image], got %q", normReq.LastUserText)
	}
	firstParts, _ := normReq.PiMessages[0]["content"].([]map[string]any)
	foundPlaceholder := false
	for _, p := range firstParts {
		if p["type"] == "text" && p["text"] == "[image]" {
			foundPlaceholder = true
		}
	}
	if !foundPlaceholder {
		t.Fatalf("expected historical image-only user turn to contain [image] text part, got %+v", firstParts)
	}
}

func TestPiUltraV282OfficialPricingReloadSwapIsolationAndCooldownSnapshot(t *testing.T) {
	// 1. Official Gemini API standard rates (flat across 1M context, 95% cache read discount on Gemini 4).
	checkRate := func(model string, inTok, crTok, outTok int64, wantCost, wantSaved float64) {
		t.Helper()
		gotCost, gotSaved := estimatePiUltraRefCost(model, inTok, crTok, outTok, time.Now().Unix())
		if gotCost != wantCost || gotSaved != wantSaved {
			t.Fatalf("%s pricing mismatch: got cost=%.4f saved=%.4f, want cost=%.4f saved=%.4f",
				model, gotCost, gotSaved, wantCost, wantSaved)
		}
	}
	checkRate("gemini-4-neon", 1_000_000, 1_000_000, 1_000_000, 18.15, 2.85)
	checkRate("pi-ultra/gemini-4-carbon", 1_000_000, 1_000_000, 1_000_000, 24.20, 3.80)
	checkRate("gemini-4-hydrogen", 1_000_000, 1_000_000, 1_000_000, 9.075, 1.425)
	checkRate("gemini-helium", 1_000_000, 1_000_000, 1_000_000, 9.075, 1.425)
	checkRate("pi-ultra/gemini-4-helium", 1_000_000, 1_000_000, 1_000_000, 9.075, 1.425)
	checkRate("gemini-3.5-flash-lite", 1_000_000, 1_000_000, 1_000_000, 2.83, 0.27)

	// 2. Loading legacy telemetry.jsonl MUST re-price old 3x-understated neon/hydrogen records,
	//    and BuildDashboardPayload MUST keep pre-swap history in poolWindows while isolating
	//    per-account windows & counters to turns at or after LastLoginAt.
	tmpDir := t.TempDir()
	telPath := filepath.Join(tmpDir, "telemetry.jsonl")
	now := time.Now()
	swapAt := now.Add(-1 * time.Hour).Unix()
	oldTsMs := now.Add(-2 * time.Hour).UnixMilli()
	newTsMs := now.Add(-10 * time.Minute).UnixMilli()

	// Write a legacy understated neon row (pre-swap old account) and a new hydrogen row (post-swap new account).
	legacyRows := []PiUltraTurnRecord{
		{
			ID: "old-neon-1", TsMs: oldTsMs, AccountID: "slot-a", AccountLabel: "old-user",
			ModelID: "pi-ultra/gemini-4-neon", UpstreamModel: "gemini-4-neon",
			InputTokens: 1_000_000, CacheReadTokens: 0, OutputTokens: 0, TotalTokens: 1_000_000,
			EstCostUsd: 1.0, EstSavedUsd: 0, HTTPStatus: 200,
		},
		{
			ID: "new-hydro-1", TsMs: newTsMs, AccountID: "slot-a", AccountLabel: "new-user",
			ModelID: "pi-ultra/gemini-4-hydrogen", UpstreamModel: "gemini-4-hydrogen",
			InputTokens: 1_000_000, CacheReadTokens: 1_000_000, OutputTokens: 0, TotalTokens: 2_000_000,
			EstCostUsd: 0.525, EstSavedUsd: 0.475, HTTPStatus: 200,
		},
		{
			ID: "other-carbon-1", TsMs: oldTsMs, AccountID: "slot-b", AccountLabel: "slot-b",
			ModelID: "pi-ultra/gemini-4-carbon", UpstreamModel: "gemini-4-carbon",
			InputTokens: 500_000, CacheReadTokens: 0, OutputTokens: 0, TotalTokens: 500_000,
			EstCostUsd: 2.0, EstSavedUsd: 0, HTTPStatus: 200,
		},
	}
	var buf strings.Builder
	for _, r := range legacyRows {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatalf("marshal row: %v", err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(telPath, []byte(buf.String()), 0600); err != nil {
		t.Fatalf("write telemetry.jsonl: %v", err)
	}

	// Write accounts.json with slot-a swapped at swapAt (carrying stale pre-swap requestCount=99)
	// and slot-b carrying an expired cooldownReason that MUST be cleared on load + hidden in snapshot.
	accFile := filepath.Join(tmpDir, "accounts.json")
	disk := piUltraAccountsDisk{
		Version: 2,
		Accounts: []PiUltraAccount{
			{
				ID: "slot-a", Label: "new-user", Enabled: true, AuthStatus: "ready",
				LastLoginAt: swapAt, RequestCount: 99, InputTokens: 9_999_999,
			},
			{
				ID: "slot-b", Label: "slot-b", Enabled: true, AuthStatus: "ready",
				LastLoginAt:    now.Add(-4 * time.Hour).Unix(),
				CooldownUntil:  now.Add(-30 * time.Second).Unix(),
				CooldownReason: "upstream_overloaded_503",
			},
		},
	}
	accBytes, err := json.Marshal(disk)
	if err != nil {
		t.Fatalf("marshal accounts.json: %v", err)
	}
	if err := os.WriteFile(accFile, accBytes, 0600); err != nil {
		t.Fatalf("write accounts.json: %v", err)
	}

	mgr := NewPiUltraManager()
	mgr.accountsDir = tmpDir
	mgr.accountsFile = accFile
	mgr.telemetry = newPiUltraTelemetryStore(telPath)
	mgr.mu.Lock()
	mgr.loadAccountsLocked()
	mgr.mu.Unlock()

	// 3a. loadAccountsLocked MUST clear expired cooldownUntil/cooldownReason immediately.
	mgr.mu.RLock()
	slotB := mgr.accounts["slot-b"]
	bCDUntil, bCDReason := slotB.CooldownUntil, slotB.CooldownReason
	mgr.mu.RUnlock()
	if bCDUntil != 0 || bCDReason != "" {
		t.Fatalf("expected expired cooldown cleared on loadAccountsLocked, got until=%d reason=%q", bCDUntil, bCDReason)
	}

	// 3b. StatusSnapshot MUST hide expired cooldownReason even if mutated in memory without reload,
	//     while keeping an active future cooldownReason visible.
	mgr.mu.Lock()
	mgr.accounts["slot-b"].CooldownUntil = time.Now().Unix() - 5
	mgr.accounts["slot-b"].CooldownReason = "upstream_overloaded_503"
	mgr.accounts["slot-a"].CooldownUntil = time.Now().Unix() + 90
	mgr.accounts["slot-a"].CooldownReason = "rate_limit_429"
	mgr.mu.Unlock()

	payload := mgr.BuildDashboardPayload(false)
	poolAll := payload["windows"].(map[string]any)["allTime"].(map[string]any)
	// Pool total = old-neon ($3.00) + new-hydro ($1.575) + other-carbon ($2.00) = $6.575, steps = 3.
	if got := poolAll["stepsCount"].(int64); got != 3 {
		t.Fatalf("expected pool allTime stepsCount=3 (preserving swapped old account), got %d", got)
	}
	if got := poolAll["costUsd"].(float64); got != 6.575 {
		t.Fatalf("expected pool allTime costUsd=6.575 after official repricing, got %.4f", got)
	}

	accsOut := payload["accounts"].([]map[string]any)
	byID := map[string]map[string]any{}
	for _, item := range accsOut {
		byID[item["id"].(string)] = item
	}
	// slot-a swapped at swapAt: per-account allTime and card counters MUST show ONLY new-hydro-1 (1 step, $1.575).
	slotAAll := byID["slot-a"]["windows"].(map[string]any)["allTime"].(map[string]any)
	if got := slotAAll["stepsCount"].(int64); got != 1 {
		t.Fatalf("expected slot-a post-swap stepsCount=1, got %d", got)
	}
	if got := slotAAll["costUsd"].(float64); got != 1.575 {
		t.Fatalf("expected slot-a post-swap costUsd=1.575, got %.4f", got)
	}
	if got := piMapInt64(byID["slot-a"], "requestCount"); got != 1 {
		t.Fatalf("expected slot-a card requestCount reset to post-swap 1 (not stale 99), got %d", got)
	}
	if got := byID["slot-a"]["cooldownReason"].(string); got != "rate_limit_429" {
		t.Fatalf("expected active cooldownReason=rate_limit_429 preserved in snapshot, got %q", got)
	}
	// slot-b expired cooldownReason MUST be hidden in snapshot.
	if got := byID["slot-b"]["cooldownReason"].(string); got != "" {
		t.Fatalf("expected expired cooldownReason hidden in StatusSnapshot, got %q", got)
	}
	if got := byID["slot-b"]["windows"].(map[string]any)["allTime"].(map[string]any)["costUsd"].(float64); got != 2.0 {
		t.Fatalf("expected slot-b allTime costUsd=2.0, got %.4f", got)
	}
}

func TestPiInteractionContinuationConfigToggle(t *testing.T) {
	t.Setenv("AGY_PI_INTERACTION_CONTINUATION", "")
	t.Setenv("AGY_PI_MAX_WORKERS", "")
	if snap := gwcfg.LoadFromEnv(); snap.PiInteractionContinuation {
		t.Fatalf("expected PiInteractionContinuation default false, got true")
	} else if snap.PiMaxWorkers != 24 {
		t.Fatalf("expected PiMaxWorkers default 24, got %d", snap.PiMaxWorkers)
	}
	t.Setenv("AGY_PI_INTERACTION_CONTINUATION", "0")
	if snap := gwcfg.LoadFromEnv(); snap.PiInteractionContinuation {
		t.Fatalf("expected PiInteractionContinuation=false when env=0, got true")
	}
	t.Setenv("AGY_PI_INTERACTION_CONTINUATION", "false")
	if snap := gwcfg.LoadFromEnv(); snap.PiInteractionContinuation {
		t.Fatalf("expected PiInteractionContinuation=false when env=false, got true")
	}
	t.Setenv("AGY_PI_INTERACTION_CONTINUATION", "true")
	if snap := gwcfg.LoadFromEnv(); !snap.PiInteractionContinuation {
		t.Fatalf("expected PiInteractionContinuation=true when env=true, got false")
	}
	t.Setenv("AGY_PI_INTERACTION_CONTINUATION", "1")
	if snap := gwcfg.LoadFromEnv(); !snap.PiInteractionContinuation {
		t.Fatalf("expected PiInteractionContinuation=true when env=1, got false")
	}
}

func TestPiUltraAutoIdentityOAuthSwapQuotaAndCheck(t *testing.T) {
	// 1. Unit checks for sanitization & auto-label heuristic.
	if got := sanitizePiAccountEmail("  Alice.Test+1@Gmail.com \t"); got != "Alice.Test+1@Gmail.com" {
		t.Fatalf("unexpected sanitizePiAccountEmail result: %q", got)
	}
	for _, bad := range []string{"", "no-at-sign", "a@b", "a@b.", "a@.b", "a b@gmail.com", "a@b@c.com", "x\ny@gmail.com"} {
		if got := sanitizePiAccountEmail(bad); got != "" {
			t.Fatalf("expected sanitizePiAccountEmail(%q) == empty, got %q", bad, got)
		}
	}
	if !shouldAutoFillPiAccountLabel("", "ultra-2", "") ||
		!shouldAutoFillPiAccountLabel("ultra-2", "ultra-2", "") ||
		!shouldAutoFillPiAccountLabel("Google AI Ultra #2", "ultra-2", "") ||
		!shouldAutoFillPiAccountLabel("Ultra #3", "ultra-3", "") ||
		!shouldAutoFillPiAccountLabel("本机默认 Pi (~/.pi/agent)", "default", "") ||
		!shouldAutoFillPiAccountLabel("alice@example.com", "ultra-2", "alice@example.com") ||
		!shouldAutoFillPiAccountLabel("stale-prev@example.com", "ultra-2", "") ||
		!shouldAutoFillPiAccountLabel("alice", "ultra-2", "alice@example.com") {
		t.Fatal("expected generic/default/email/swapped labels to be eligible for auto-fill")
	}
	if shouldAutoFillPiAccountLabel("主力号A", "ultra-2", "alice@example.com") {
		t.Fatal("explicit custom label must NOT be overwritten by auto-fill")
	}

	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	dashHandler := gs.DashboardOnlyHandler()

	var userInfoHits atomic.Int32
	var userInfoMode atomic.Int32 // 0=alice, 1=bob, 2=500, 3=carol, 4=302 redirect
	var redirectHit atomic.Bool
	var seenProxyAuth atomic.Value

	redirectTrap := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectHit.Store(true)
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectTrap.Close()

	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "Bearer ya29.fake-") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1/userinfo") {
			userInfoHits.Add(1)
			if strings.Contains(auth, "ultra-custom") {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"email":"custom@example.com","name":"Custom User","email_verified":true}`))
				return
			}
			switch userInfoMode.Load() {
			case 0:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"email":"alice@example.com","name":"Alice Lin","email_verified":true}`))
			case 1:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"email":"bob@example.com","name":"Bob Chen","email_verified":true}`))
			case 2:
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"userinfo outage ` + auth + `"}`))
			case 3:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"email":"carol@example.com","name":"Carol Wu","email_verified":true}`))
			case 4:
				http.Redirect(w, r, redirectTrap.URL+"/steal", http.StatusFound)
			}
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1alpha:getUsagePerUserQuota") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"remainingPercentage":88.5,"resetTime":"2099-01-09T00:00:00Z","modelUsages":[{"modelId":"gemini-4-neon","usedPercentage":100.0}]}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer upstreamSrv.Close()

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenProxyAuth.Store(r.Header.Get("Proxy-Authorization"))
		req, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		for k, vs := range r.Header {
			if strings.EqualFold(k, "Proxy-Authorization") || strings.EqualFold(k, "Proxy-Connection") {
				continue
			}
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vs := range resp.Header {
			for _, v := range vs {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxySrv.Close()

	origQuotaURL := piUltraQuotaURL
	origUserInfo := setPiUltraUserInfoURL(upstreamSrv.URL + "/v1/userinfo")
	origDebounce := piUltraQuotaForceDebounce
	piUltraQuotaURL = upstreamSrv.URL + "/v1alpha:getUsagePerUserQuota"
	piUltraQuotaForceDebounce = 0
	t.Cleanup(func() {
		piUltraQuotaURL = origQuotaURL
		setPiUltraUserInfoURL(origUserInfo)
		piUltraQuotaForceDebounce = origDebounce
	})

	proxyWithSecret := strings.Replace(proxySrv.URL, "http://", "http://idUser:TopSecretIdPass77@", 1)

	findAccountInSnap := func(snap map[string]any, id string) map[string]any {
		t.Helper()
		rawAccs := snap["accounts"]
		switch accs := rawAccs.(type) {
		case []map[string]any:
			for _, a := range accs {
				if a["id"] == id {
					return a
				}
			}
		case []any:
			for _, item := range accs {
				if m, ok := item.(map[string]any); ok && m["id"] == id {
					return m
				}
			}
		}
		t.Fatalf("account %q not found in snapshot", id)
		return nil
	}

	// 2. Create ultra-2 with blank label + Basic-Auth proxy, then complete OAuth login -> auto-detect email & auto-fill label!
	recAdd := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":          "ultra-2",
		"label":       "",
		"proxyPreset": "custom",
		"proxy":       proxyWithSecret,
	})
	if recAdd.Code != http.StatusOK {
		t.Fatalf("create ultra-2 failed: %d %s", recAdd.Code, recAdd.Body.String())
	}

	runOAuth := func(id string) map[string]any {
		t.Helper()
		recStart := postDashJSON(t, dashHandler, "/api/pi-ultra/oauth/start", map[string]any{"id": id})
		if recStart.Code != http.StatusOK {
			t.Fatalf("oauth/start(%s) failed: %d %s", id, recStart.Code, recStart.Body.String())
		}
		recSub := postDashJSON(t, dashHandler, "/api/pi-ultra/oauth/submit", map[string]any{
			"id":   id,
			"code": "http://127.0.0.1:42099/oauth2callback?state=ok123&code=4/fake-code",
		})
		if recSub.Code != http.StatusOK {
			t.Fatalf("oauth/submit(%s) failed: %d %s", id, recSub.Code, recSub.Body.String())
		}
		bodyStr := recSub.Body.String()
		if strings.Contains(bodyStr, "TopSecretIdPass77") || strings.Contains(bodyStr, "ya29.fake-") {
			t.Fatalf("secret leaked in oauth/submit response: %s", bodyStr)
		}
		var out map[string]any
		if err := json.Unmarshal(recSub.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode oauth/submit failed: %v", err)
		}
		return out
	}

	userInfoMode.Store(0) // alice@example.com
	resAlice := runOAuth("ultra-2")
	if resAlice["email"] != "alice@example.com" || resAlice["accountName"] != "Alice Lin" {
		t.Fatalf("expected alice identity in oauth/submit response, got email=%v name=%v", resAlice["email"], resAlice["accountName"])
	}
	accAlice := findAccountInSnap(resAlice["snapshot"].(map[string]any), "ultra-2")
	if accAlice["email"] != "alice@example.com" || accAlice["label"] != "alice@example.com" || accAlice["accountName"] != "Alice Lin" {
		t.Fatalf("expected auto-filled alice label+email in snapshot, got %+v", accAlice)
	}
	wantProxyAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("idUser:TopSecretIdPass77"))
	if got, _ := seenProxyAuth.Load().(string); got != wantProxyAuth {
		t.Fatalf("expected UserInfo lookup to route via account proxy with auth, got %q", got)
	}

	// 3. In-place OAuth swap to bob@example.com MUST update email AND auto-update previous email label.
	userInfoMode.Store(1) // bob@example.com
	resBob := runOAuth("ultra-2")
	accBob := findAccountInSnap(resBob["snapshot"].(map[string]any), "ultra-2")
	if accBob["email"] != "bob@example.com" || accBob["label"] != "bob@example.com" || accBob["accountName"] != "Bob Chen" {
		t.Fatalf("expected in-place swap to update email+label to bob, got %+v", accBob)
	}

	// 4. In-place OAuth swap during transient UserInfo 500 MUST still succeed and clear stale bob@example.com (email AND label)!
	userInfoMode.Store(2) // HTTP 500
	resOutage := runOAuth("ultra-2")
	accOutage := findAccountInSnap(resOutage["snapshot"].(map[string]any), "ultra-2")
	if accOutage["email"] != "" || accOutage["accountName"] != "" || accOutage["label"] != "ultra-2" {
		t.Fatalf("expected stale email+label cleared on swap when UserInfo fails, got %+v", accOutage)
	}
	if accOutage["lastError"] != "" {
		t.Fatalf("UserInfo outage must not pollute lastError, got %q", accOutage["lastError"])
	}

	// 5. Opportunistic identity backfill inside RefreshAccountQuotaCtx (reuses same bearer token) + skips once cached.
	userInfoMode.Store(3) // carol@example.com
	hitsBeforeQuota := userInfoHits.Load()
	qSnap, err := mgr.RefreshAccountQuotaCtx(t.Context(), "ultra-2", true)
	if err != nil || qSnap == nil || qSnap.RemainingPercentage == nil || *qSnap.RemainingPercentage != 88.5 {
		t.Fatalf("quota refresh failed: snap=%+v err=%v", qSnap, err)
	}
	if gotEmail, gotName := mgr.GetAccountIdentity("ultra-2"); gotEmail != "carol@example.com" || gotName != "Carol Wu" {
		t.Fatalf("expected quota refresh to backfill carol identity, got email=%q name=%q", gotEmail, gotName)
	}
	accCarol := findAccountInSnap(mgr.StatusSnapshot(), "ultra-2")
	if accCarol["label"] != "carol@example.com" {
		t.Fatalf("expected quota backfill after outage to sync label to carol@example.com, got %+v", accCarol)
	}
	hitsAfterBackfill := userInfoHits.Load()
	if hitsAfterBackfill != hitsBeforeQuota+1 {
		t.Fatalf("expected exactly 1 UserInfo hit during quota backfill, got %d -> %d", hitsBeforeQuota, hitsAfterBackfill)
	}
	// Second quota refresh must NOT hit UserInfo again because email is now cached.
	if _, err := mgr.RefreshAccountQuotaCtx(t.Context(), "ultra-2", true); err != nil {
		t.Fatalf("second quota refresh failed: %v", err)
	}
	if userInfoHits.Load() != hitsAfterBackfill {
		t.Fatalf("expected cached email to skip UserInfo on subsequent quota refresh, got %d vs %d", userInfoHits.Load(), hitsAfterBackfill)
	}

	// 6. Explicit custom label MUST be preserved on CheckAccountAuth backfill; removing creds clears email.
	recCust := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":    "ultra-custom",
		"label": "主力号A",
	})
	if recCust.Code != http.StatusOK {
		t.Fatalf("create ultra-custom failed: %d %s", recCust.Code, recCust.Body.String())
	}
	custDir := filepath.Join(mgr.accountsDir, "ultra-custom")
	_ = os.MkdirAll(custDir, 0700)
	_ = os.WriteFile(filepath.Join(custDir, "auth.ready"), []byte("ok\n"), 0600)

	recChk := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts/ultra-custom/check", map[string]any{})
	if recChk.Code != http.StatusOK {
		t.Fatalf("check ultra-custom failed: %d %s", recChk.Code, recChk.Body.String())
	}
	var chkResp map[string]any
	if err := json.Unmarshal(recChk.Body.Bytes(), &chkResp); err != nil {
		t.Fatalf("decode check response failed: %v", err)
	}
	if chkResp["email"] != "custom@example.com" {
		t.Fatalf("expected check response email=custom@example.com, got %v", chkResp["email"])
	}
	accCust := findAccountInSnap(chkResp["snapshot"].(map[string]any), "ultra-custom")
	if accCust["label"] != "主力号A" || accCust["email"] != "custom@example.com" {
		t.Fatalf("expected custom label preserved alongside detected email, got %+v", accCust)
	}
	// 6b. Partial JSON edit omitting "label" MUST preserve custom label "主力号A".
	recPartial := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":   "ultra-custom",
		"role": "standby",
	})
	if recPartial.Code != http.StatusOK {
		t.Fatalf("partial edit ultra-custom failed: %d %s", recPartial.Code, recPartial.Body.String())
	}
	if got := findAccountInSnap(mgr.StatusSnapshot(), "ultra-custom"); got["label"] != "主力号A" || got["role"] != "standby" {
		t.Fatalf("partial edit without label must preserve custom label, got %+v", got)
	}
	// 6c. Explicitly clearing "label": "" MUST revert custom nickname back to detected email.
	recClear := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":    "ultra-custom",
		"label": "",
	})
	if recClear.Code != http.StatusOK {
		t.Fatalf("clear label ultra-custom failed: %d %s", recClear.Code, recClear.Body.String())
	}
	if got := findAccountInSnap(mgr.StatusSnapshot(), "ultra-custom"); got["label"] != "custom@example.com" {
		t.Fatalf("expected clearing label on logged-in account to revert to email, got %+v", got)
	}
	// 6d. Re-set custom nickname, remove creds (not_ready clears email), then clearLabel -> reverts to account ID.
	_ = postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{"id": "ultra-custom", "label": "临时别名"})
	_ = os.Remove(filepath.Join(custDir, "auth.ready"))
	recChkNotReady := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts/ultra-custom/check", map[string]any{})
	if recChkNotReady.Code != http.StatusOK {
		t.Fatalf("second check ultra-custom failed: %d %s", recChkNotReady.Code, recChkNotReady.Body.String())
	}
	if gotEmail, _ := mgr.GetAccountIdentity("ultra-custom"); gotEmail != "" {
		t.Fatalf("expected not_ready check to clear stale email, got %q", gotEmail)
	}
	recClearNoEmail := postDashJSON(t, dashHandler, "/api/pi-ultra/accounts", map[string]any{
		"id":         "ultra-custom",
		"label":      "",
		"clearLabel": true,
	})
	if recClearNoEmail.Code != http.StatusOK {
		t.Fatalf("clear label without email failed: %d %s", recClearNoEmail.Code, recClearNoEmail.Body.String())
	}
	if got := findAccountInSnap(mgr.StatusSnapshot(), "ultra-custom"); got["label"] != "ultra-custom" {
		t.Fatalf("expected clearing label without detected email to revert to id, got %+v", got)
	}

	// 7. Redirect refusal: 302 on UserInfo MUST NOT follow redirect or leak bearer token.
	userInfoMode.Store(4)
	if _, _, err := mgr.RefreshAccountIdentityCtx(t.Context(), "ultra-2", true, ""); err == nil {
		t.Fatal("expected error when UserInfo responds with 302 redirect")
	} else if strings.Contains(err.Error(), "ya29.fake-") || strings.Contains(err.Error(), "TopSecretIdPass77") {
		t.Fatalf("secret leaked in UserInfo redirect error: %v", err)
	}
	if redirectHit.Load() {
		t.Fatal("SECURITY VIOLATION: UserInfo client followed HTTP 302 redirect!")
	}

	// 8. Disk reload self-heal: stale email label != detected email auto-heals on loadAccountsLocked,
	// while explicit non-email custom nicknames stay preserved.
	mgr.mu.Lock()
	mgr.accounts["ultra-2"].Label = "stale-old@example.com"
	mgr.accounts["ultra-2"].Email = "fresh-new@example.com"
	mgr.accounts["ultra-custom"].Label = "保留昵称"
	mgr.accounts["ultra-custom"].Email = "custom2@example.com"
	if err := mgr.saveAccountsLocked(); err != nil {
		mgr.mu.Unlock()
		t.Fatalf("saveAccountsLocked failed: %v", err)
	}
	mgr.loadAccountsLocked()
	gotHealed := mgr.accounts["ultra-2"].Label
	gotPreserved := mgr.accounts["ultra-custom"].Label
	mgr.mu.Unlock()
	if gotHealed != "fresh-new@example.com" {
		t.Fatalf("expected loadAccountsLocked to self-heal stale email label, got %q", gotHealed)
	}
	if gotPreserved != "保留昵称" {
		t.Fatalf("expected loadAccountsLocked to preserve custom non-email label, got %q", gotPreserved)
	}
}

func TestPiUltraParkedResume429FailoverAndExhaustionHardening(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()

	// Disable implicit default and create two isolated accounts: acc-a (will hit monthly 429 on parked_resume) and acc-b (healthy).
	falseVal := false
	trueVal := true
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "default", Enabled: &falseVal}); err != nil {
		t.Fatalf("disable default: %v", err)
	}
	for _, id := range []string{"acc-a", "acc-b"} {
		if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: id, Label: id, Enabled: &trueVal}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		dir := filepath.Join(mgr.accountsDir, id)
		_ = os.MkdirAll(dir, 0700)
		_ = os.WriteFile(filepath.Join(dir, "auth.ready"), []byte("ok\n"), 0600)
		if _, err := mgr.CheckAccountAuth(id); err != nil {
			t.Fatalf("check auth %s: %v", id, err)
		}
	}

	// Seed acc-a with higher remaining quota (90%) and a future ResetTime (10 days out) so quota-balanced picks acc-a first.
	futureReset := time.Now().Add(10 * 24 * time.Hour).UTC().Truncate(time.Second)
	rem90, rem50 := 90.0, 50.0
	mgr.mu.Lock()
	mgr.accounts["acc-a"].LastQuota = &PiUltraQuotaSnapshot{
		Status:              PiQuotaStateKnown,
		RemainingPercentage: &rem90,
		ResetTime:           futureReset.Format(time.RFC3339),
		FetchedAt:           time.Now().Unix(),
		CheckedAt:           time.Now().Unix(),
	}
	mgr.accounts["acc-b"].LastQuota = &PiUltraQuotaSnapshot{
		Status:              PiQuotaStateKnown,
		RemainingPercentage: &rem50,
		ResetTime:           futureReset.Format(time.RFC3339),
		FetchedAt:           time.Now().Unix(),
		CheckedAt:           time.Now().Unix(),
	}
	mgr.mu.Unlock()
	strat := PiRouteStrategyQuotaBalanced
	if _, err := mgr.UpdateRoutingConfig(PiUltraRoutingUpdateInput{Strategy: &strat}); err != nil {
		t.Fatalf("set quota-balanced: %v", err)
	}

	tools := []map[string]any{{
		"name":        "lookup_code",
		"description": "Lookup",
		"input_schema": map[string]any{
			"type":       "object",
			"properties": map[string]any{"key": map[string]any{"type": "string"}},
		},
	}}
	// Turn 1: parks tool call on acc-a.
	raw1, _ := json.Marshal(map[string]any{
		"model":    "pi-ultra/gemini-4-neon",
		"stream":   true,
		"tools":    tools,
		"messages": []map[string]any{{"role": "user", "content": "TRIGGER_TOOL please"}},
	})
	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw1))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("X-Session-Id", "sess-parked-429")
	gwHandler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK || rec1.Header().Get("X-Agy-Pi-Account") != "acc-a" {
		t.Fatalf("expected turn1 200 on acc-a, got code=%d acc=%q body=%s", rec1.Code, rec1.Header().Get("X-Agy-Pi-Account"), rec1.Body.String())
	}

	// Arm acc-a to return Google's monthly allowance 429 (without "resets in" text) on parked_resume!
	_ = os.WriteFile(filepath.Join(mgr.accountsDir, "acc-a", "fail_parked_429"), []byte("1\n"), 0600)

	// Turn 2: submits tool_result; parked_resume hits 429 pre-stream on acc-a and MUST transparently failover to acc-b via inject_history!
	raw2, _ := json.Marshal(map[string]any{
		"model":  "pi-ultra/gemini-4-neon",
		"stream": true,
		"tools":  tools,
		"messages": []map[string]any{
			{"role": "user", "content": "TRIGGER_TOOL please"},
			{"role": "assistant", "content": []map[string]any{
				{"type": "tool_use", "id": "call_fake_park_1", "name": "lookup_code", "input": map[string]any{"key": "alpha"}},
			}},
			{"role": "user", "content": []map[string]any{
				{"type": "tool_result", "tool_use_id": "call_fake_park_1", "content": "VAL42"},
			}},
		},
	})
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw2))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Session-Id", "sess-parked-429")
	gwHandler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected parked_resume 429 to failover seamlessly to HTTP 200 on acc-b, got %d body=%s", rec2.Code, rec2.Body.String())
	}
	if gotAcc := rec2.Header().Get("X-Agy-Pi-Account"); gotAcc != "acc-b" {
		t.Fatalf("expected failover to acc-b, got X-Agy-Pi-Account=%q", gotAcc)
	}
	if !strings.Contains(rec2.Body.String(), "inj=3") {
		t.Fatalf("expected failover fallback to inject full history (inj=3), got body=%s", rec2.Body.String())
	}

	// Verify acc-a exhaustion hardening: CooldownUntil == futureReset (not 6h), IsAccountResumable==false, sticky cleared, workers stopped!
	mgr.mu.RLock()
	accA := mgr.accounts["acc-a"]
	cdUntil := accA.CooldownUntil
	cdReason := accA.CooldownReason
	mgr.mu.RUnlock()
	if cdReason != "monthly_allowance_reached" {
		t.Fatalf("expected acc-a cooldownReason=monthly_allowance_reached, got %q", cdReason)
	}
	if cdUntil != futureReset.Unix() {
		t.Fatalf("expected acc-a CooldownUntil=%d (LastQuota.ResetTime), got %d", futureReset.Unix(), cdUntil)
	}
	if mgr.IsAccountResumable("acc-a") {
		t.Fatal("expected IsAccountResumable(acc-a) == false while exhausted/cooling")
	}
	// Verify sticky/eligibility also blocks a 0%-exhausted account even if CooldownUntil is manually expired.
	mgr.mu.Lock()
	mgr.accounts["acc-a"].CooldownUntil = 0
	mgr.mu.Unlock()
	if mgr.IsAccountResumable("acc-a") {
		t.Fatal("expected IsAccountResumable(acc-a) == false when piQuotaIsExhausted is true")
	}

	// Verify P1 #3: stale past ResetTime is discarded (not copied to break piQuotaIsExhausted),
	// and imminent <10m ResetTime is honored instead of inflating to 6h lockout.
	pastReset := time.Now().Add(-30 * time.Minute).UTC().Format(time.RFC3339)
	mgr.mu.Lock()
	mgr.accounts["acc-a"].LastQuota = &PiUltraQuotaSnapshot{
		Status:              PiQuotaStateKnown,
		RemainingPercentage: &rem90,
		ResetTime:           pastReset,
	}
	mgr.mu.Unlock()
	mgr.RecordFailure("acc-a", "", "429 You've reached your monthly Google AI Ultra allowance in third-party apps.")
	mgr.mu.RLock()
	if mgr.accounts["acc-a"].LastQuota.ResetTime != "" {
		t.Fatalf("expected stale past ResetTime to be cleared, got %q", mgr.accounts["acc-a"].LastQuota.ResetTime)
	}
	if !piQuotaIsExhausted(mgr.accounts["acc-a"].LastQuota, time.Now()) {
		t.Fatal("expected piQuotaIsExhausted==true after discarding stale past ResetTime")
	}
	mgr.mu.RUnlock()

	imminentReset := time.Now().Add(4 * time.Minute).UTC().Truncate(time.Second)
	mgr.mu.Lock()
	mgr.accounts["acc-a"].LastQuota = &PiUltraQuotaSnapshot{
		Status:              PiQuotaStateKnown,
		RemainingPercentage: &rem90,
		ResetTime:           imminentReset.Format(time.RFC3339Nano),
	}
	mgr.mu.Unlock()
	mgr.RecordFailure("acc-a", "", "429 You've reached your monthly Google AI Ultra allowance in third-party apps.")
	mgr.mu.RLock()
	if gotUntil := mgr.accounts["acc-a"].CooldownUntil; gotUntil != imminentReset.Unix() {
		t.Fatalf("expected imminent 4m ResetTime honored (%d), got %d", imminentReset.Unix(), gotUntil)
	}
	mgr.mu.RUnlock()
}

func TestPiUltraClientCanceledTelemetry499(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()

	ctx, cancel := context.WithCancel(context.Background())
	raw, _ := json.Marshal(map[string]any{
		"model":    "pi-ultra/gemini-4-neon",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "TRIGGER_SLOW_CANCEL"}},
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Session-Id", "sess-cancel-499")

	go func() {
		time.Sleep(180 * time.Millisecond)
		cancel()
	}()
	gwHandler.ServeHTTP(rec, req)

	payload := mgr.BuildDashboardPayload(false)
	recent, _ := payload["recentTurns"].([]PiUltraTurnRecord)
	var found *PiUltraTurnRecord
	for i := range recent {
		if recent[i].SessionKey == "sess-cancel-499" {
			found = &recent[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("expected client_canceled telemetry record for sess-cancel-499, got recentTurns=%+v", recent)
	}
	if found.HTTPStatus != 499 || found.StopReason != "client_canceled" || !found.IsError {
		t.Fatalf("expected HTTPStatus=499 StopReason=client_canceled IsError=true, got %+v", found)
	}
	if found.TTFTMs != 0 || found.DurationMs <= 0 {
		t.Fatalf("expected pre-first-token cancel TTFTMs=0 DurationMs>0, got ttft=%d dur=%d", found.TTFTMs, found.DurationMs)
	}
}

func TestPiUltraUnconditionalAutoRetryDisableAndSpliceBlock(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()

	// Create a single isolated account to verify set_auto_retry=false is sent UNCONDITIONALLY (even with 1 account).
	falseVal := false
	trueVal := true
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "default", Enabled: &falseVal})
	_, _ = mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "solo", Label: "solo", Enabled: &trueVal})
	soloDir := filepath.Join(mgr.accountsDir, "solo")
	_ = os.MkdirAll(soloDir, 0700)
	_ = os.WriteFile(filepath.Join(soloDir, "auth.ready"), []byte("ok\n"), 0600)
	_, _ = mgr.CheckAccountAuth("solo")

	raw, _ := json.Marshal(map[string]any{
		"model":    "pi-ultra/gemini-4-neon",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "TRIGGER_MIDSTREAM_SPLICE"}},
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	gwHandler.ServeHTTP(rec, req)

	// 1. Verify spawnWorker unconditionally sent set_auto_retry=false on startup handshake.
	settingBytes, err := os.ReadFile(filepath.Join(soloDir, "auto_retry_setting.txt"))
	if err != nil || strings.TrimSpace(string(settingBytes)) != "false" {
		t.Fatalf("expected unconditional set_auto_retry=false on worker startup, got err=%v content=%q", err, string(settingBytes))
	}
	// 2. Verify mid-stream error terminates turn immediately and blocks SPLICED_BAD retry output.
	body := rec.Body.String()
	if !strings.Contains(body, "PART1") {
		t.Fatalf("expected partial output PART1 before error, got body=%s", body)
	}
	if strings.Contains(body, "SPLICED_BAD") {
		t.Fatalf("SECURITY/DATA CORRUPTION: retry stream SPLICED_BAD leaked into active SSE response: %s", body)
	}
	if !strings.Contains(body, "event: error") {
		t.Fatalf("expected SSE error event after mid-stream failure, got body=%s", body)
	}
}

func TestPiUltraHistoryAnchorWarmReuseWithThinking(t *testing.T) {
	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()

	doAnthropic := func(msgs []map[string]any) (string, string) {
		raw, _ := json.Marshal(map[string]any{
			"model":    "pi-ultra/gemini-4-neon",
			"stream":   false,
			"system":   "SYS_PI",
			"messages": msgs,
		})
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Session-Id", "sess-pi-thinking-anchor")
		gwHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("anthropic status=%d body=%s", rec.Code, rec.Body.String())
		}
		var resp struct {
			Content []struct {
				Type     string `json:"type"`
				Text     string `json:"text"`
				Thinking string `json:"thinking"`
			} `json:"content"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode anthropic resp: %v", err)
		}
		var th, txt string
		for _, blk := range resp.Content {
			if blk.Type == "thinking" {
				th += blk.Thinking
			} else if blk.Type == "text" {
				txt += blk.Text
			}
		}
		return th, txt
	}

	th1, txt1 := doAnthropic([]map[string]any{
		{"role": "user", "content": "turn1"},
	})
	if th1 != "step1" || !strings.Contains(txt1, "msg=turn1|inj=0") {
		t.Fatalf("unexpected turn1 th=%q txt=%q", th1, txt1)
	}

	// Simulate @earendil-works/pi-ai Anthropic client converting unsigned thinking block into a leading text block!
	_, txt2 := doAnthropic([]map[string]any{
		{"role": "user", "content": "turn1"},
		{"role": "assistant", "content": []map[string]any{
			{"type": "text", "text": th1},
			{"type": "text", "text": txt1},
		}},
		{"role": "user", "content": "turn2"},
	})
	if !strings.Contains(txt2, "msg=turn2|inj=0") || !strings.Contains(txt2, "|rst=0") {
		t.Fatalf("expected warm_reuse (inj=0, rst=0) when client echoes unsigned thinking as text block, got: %s", txt2)
	}

	// Turn 3 with same opening user turn (same ConvRootHash -> reuses same worker) but edited assistant history
	// MUST detect divergence and trigger new_session (rst=1) + inject_history (inj=3).
	_, txt3 := doAnthropic([]map[string]any{
		{"role": "user", "content": "turn1"},
		{"role": "assistant", "content": []map[string]any{{"type": "text", "text": "EDITED_ASSISTANT_REPLY"}}},
		{"role": "user", "content": "turn3"},
	})
	if !strings.Contains(txt3, "msg=turn3|inj=3") || !strings.Contains(txt3, "|rst=1") {
		t.Fatalf("expected divergence reset (inj=3, rst=1) on edited history, got: %s", txt3)
	}
}

func TestPiUltraDecodeTpsAndTimingBreakdown(t *testing.T) {
	// 1. With firstStepStartMs present: ALL outputTokens (including reasoningTokens) belong to [firstStepStartMs, durMs].
	// 600 tokens generated across [2000ms, 9000ms] (7s) => 85.7 tok/s (not inflated 600 / 3s = 200 tok/s).
	if got := computePiDecodeTps(600, 400, 9000, 6000, 2000); got != 85.7 {
		t.Fatalf("expected firstStepStartMs decodeTps=85.7, got %.1f", got)
	}
	// 2. Legacy record without firstStepStartMs: reasoningTokens generated before TTFTMs MUST NOT inflate decodeTps.
	// outTok=450, reasonTok=350 (visible=100), durMs=5700, ttftMs=4400 (tail=1300ms) => 100 / 1.3s = 76.9 tok/s (not 346.2).
	if got := computePiDecodeTps(450, 350, 5700, 4400, 0); got != 76.9 {
		t.Fatalf("expected legacy visible decodeTps=76.9, got %.1f", got)
	}
	// 3. No reasoningTokens: outTok / (durMs - ttftMs).
	if got := computePiDecodeTps(200, 0, 5000, 3000, 0); got != 100.0 {
		t.Fatalf("expected non-thinking decodeTps=100.0, got %.1f", got)
	}
	// 3b. P2 #4: aggregatePiWindow MUST exclude <350ms post-prefill micro-turns instead of dragging down avgDecodeTps with durMs fallback.
	agg := aggregatePiWindow([]PiUltraTurnRecord{
		{TsMs: time.Now().UnixMilli(), AccountID: "a1", ModelID: "pi-ultra/gemini-4-neon", UpstreamModel: "gemini-4-neon", OutputTokens: 600, ReasoningTokens: 400, FirstStepStartMs: 2000, TTFTMs: 6000, DurationMs: 9000},
		{TsMs: time.Now().UnixMilli(), AccountID: "a1", ModelID: "pi-ultra/gemini-4-neon", UpstreamModel: "gemini-4-neon", OutputTokens: 30, ReasoningTokens: 0, FirstStepStartMs: 4000, TTFTMs: 4100, DurationMs: 4200},
	}, "", 0, 0)
	if got := agg["avgDecodeTps"].(float64); got != 85.7 {
		t.Fatalf("expected aggregatePiWindow avgDecodeTps=85.7 (micro-turn excluded), got %.1f", got)
	}
	// 4. Verify live turn populates SpawnMs (>=0) and FirstStepStartMs (>0 or <=TTFTMs) in telemetry.
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()
	raw, _ := json.Marshal(map[string]any{
		"model":    "pi-ultra/gemini-4-neon",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "timing-check"}},
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Session-Id", "sess-timing-1")
	gwHandler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("timing-check failed: %d %s", rec.Code, rec.Body.String())
	}
	payload := mgr.BuildDashboardPayload(false)
	recent, _ := payload["recentTurns"].([]PiUltraTurnRecord)
	if len(recent) == 0 || recent[0].SessionKey != "sess-timing-1" {
		t.Fatalf("missing recent turn for sess-timing-1: %+v", recent)
	}
	if recent[0].SpawnMs <= 0 {
		t.Fatalf("expected cold worker SpawnMs > 0, got %d", recent[0].SpawnMs)
	}
	if recent[0].FirstStepStartMs > recent[0].TTFTMs {
		t.Fatalf("expected FirstStepStartMs (%d) <= TTFTMs (%d)", recent[0].FirstStepStartMs, recent[0].TTFTMs)
	}
}

func TestPiUltraBearerTokenMinExpiryAndLegacyFallback(t *testing.T) {
	_, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	tr := true
	for _, id := range []string{"short-ttl", "legacy-cli"} {
		if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: id, Label: id, Enabled: &tr}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
		dir := filepath.Join(mgr.accountsDir, id)
		_ = os.MkdirAll(dir, 0700)
		_ = os.WriteFile(filepath.Join(dir, "auth.ready"), []byte("ok\n"), 0600)
	}
	_ = os.WriteFile(filepath.Join(mgr.accountsDir, "short-ttl", "short_ttl_oauth"), []byte("1\n"), 0600)
	_ = os.WriteFile(filepath.Join(mgr.accountsDir, "legacy-cli", "reject_min_expiry_flag"), []byte("1\n"), 0600)

	mgr.mu.RLock()
	piBin := mgr.piBinPath
	shortAcc := clonePiAccount(mgr.accounts["short-ttl"])
	legacyAcc := clonePiAccount(mgr.accounts["legacy-cli"])
	mgr.mu.RUnlock()

	// 1. Short-TTL OAuth account succeeds because obtainPiBearerToken passes --min-expiry 1m.
	if tok, err := mgr.obtainPiBearerToken(t.Context(), piBin, shortAcc.AgentDir, &shortAcc, ""); err != nil || tok != "ya29.fake-secret-short-ttl" {
		t.Fatalf("short-ttl account should succeed with --min-expiry 1m, got tok=%q err=%v", tok, err)
	}
	// 2. Older pi CLI rejecting --min-expiry automatically retries once without the flag.
	if tok, err := mgr.obtainPiBearerToken(t.Context(), piBin, legacyAcc.AgentDir, &legacyAcc, ""); err != nil || tok != "ya29.fake-secret-legacy-cli" {
		t.Fatalf("legacy CLI fallback without --min-expiry failed, got tok=%q err=%v", tok, err)
	}
}

func TestPiUltraAnthropicTrailingSystemMessagesAndWarmReuse(t *testing.T) {
	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	postAnthro := func(hdrs map[string]string, payload map[string]any) (string, string) {
		t.Helper()
		b, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(b))
		req.Header.Set("Content-Type", "application/json")
		for k, v := range hdrs {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		gs.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /v1/messages failed: %d %s", rec.Code, rec.Body.String())
		}
		var resp struct {
			StopReason string `json:"stop_reason"`
			Content    []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode anthropic response: %v body=%s", err, rec.Body.String())
		}
		for _, c := range resp.Content {
			if c.Type == "text" {
				return c.Text, resp.StopReason
			}
		}
		return "", resp.StopReason
	}

	dashHandler := gs.DashboardOnlyHandler()
	getLatestTurn := func() PiUltraTurnRecord {
		rec := httptest.NewRecorder()
		dashHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18891/api/pi-ultra/dashboard", nil))
		var d struct {
			RecentTurns []PiUltraTurnRecord `json:"recentTurns"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil || len(d.RecentTurns) == 0 {
			t.Fatalf("decode dash: %v len=%d", err, len(d.RecentTurns))
		}
		return d.RecentTurns[0]
	}

	// 1. Unit parse checks: Claude Code 2.1.347 trailing role:"system" (string & block array),
	// leading role:"system", post-tool_result role:"system", and post-assistant role:"system".
	sel, ok := ResolvePiUltraModel("pi-ultra/gemini-4-hydrogen")
	if !ok {
		t.Fatal("failed to resolve pi-ultra/gemini-4-hydrogen")
	}
	req1 := &piNormalizedRequest{Selection: sel}
	parseAnthropicForPi(map[string]any{
		"system": "Top system prompt",
		"messages": []any{
			map[string]any{"role": "system", "content": "Leading system preamble"},
			map[string]any{"role": "user", "content": "What is my question?"},
			map[string]any{"role": "system", "content": "# Environment\nos=linux"},
			map[string]any{"role": "system", "content": []any{map[string]any{"type": "text", "text": "Hook additionalContext"}}},
		},
	}, req1)
	if !strings.Contains(req1.SystemPrompt, "Top system prompt") || !strings.Contains(req1.SystemPrompt, "Leading system preamble") {
		t.Fatalf("expected leading role:system folded into SystemPrompt, got %q", req1.SystemPrompt)
	}
	if len(req1.PiMessages) != 1 {
		t.Fatalf("expected 1 folded user message in PiMessages, got %d: %+v", len(req1.PiMessages), req1.PiMessages)
	}
	wantLast1 := "What is my question?\n# Environment\nos=linux\nHook additionalContext"
	if req1.LastUserText != wantLast1 {
		t.Fatalf("expected LastUserText=%q, got %q", wantLast1, req1.LastUserText)
	}

	// 1b. Post-assistant trailing role:"system" flushes as a user turn so LastUserText is never empty.
	reqPostAsst := &piNormalizedRequest{Selection: sel}
	parseAnthropicForPi(map[string]any{
		"messages": []any{
			map[string]any{"role": "user", "content": "hello"},
			map[string]any{"role": "assistant", "content": "hi"},
			map[string]any{"role": "system", "content": "Follow-up hook notice"},
		},
	}, reqPostAsst)
	if len(reqPostAsst.PiMessages) != 3 || reqPostAsst.LastUserText != "Follow-up hook notice" {
		t.Fatalf("expected trailing post-assistant system flushed as user turn, got len=%d last=%q", len(reqPostAsst.PiMessages), reqPostAsst.LastUserText)
	}

	// 1c. OpenAI Chat & OpenAI Responses trailing system/developer fold into preceding user turn
	// without blanking LastUserText or polluting static SystemPrompt prefix.
	reqOai := &piNormalizedRequest{Selection: sel}
	parseOpenAIChatForPi(map[string]any{
		"messages": []any{
			map[string]any{"role": "user", "content": "check api"},
			map[string]any{"role": "system", "content": "trailing sys"},
		},
	}, reqOai)
	if reqOai.LastUserText != "check api\ntrailing sys" || reqOai.SystemPrompt != "" {
		t.Fatalf("expected OpenAI Chat trailing system folded into user turn without polluting SystemPrompt, got last=%q sys=%q", reqOai.LastUserText, reqOai.SystemPrompt)
	}
	reqResp := &piNormalizedRequest{Selection: sel}
	parseOpenAIResponsesForPi(map[string]any{
		"input": []any{
			map[string]any{"role": "user", "content": "check responses"},
			map[string]any{"role": "developer", "content": "trailing dev"},
		},
	}, reqResp)
	if reqResp.LastUserText != "check responses\ntrailing dev" || reqResp.SystemPrompt != "" {
		t.Fatalf("expected OpenAI Responses trailing developer folded into user turn without polluting SystemPrompt, got last=%q sys=%q", reqResp.LastUserText, reqResp.SystemPrompt)
	}

	// 2. End-to-end Claude Code 2.1.347 multi-turn flow:
	// Turn 1: [user, system(# Environment)] -> model receives BOTH user prompt & # Environment!
	hdrs := map[string]string{"X-Claude-Code-Session-Id": "cc-21347-trailing-sys"}
	r1, stop1 := postAnthro(hdrs, map[string]any{
		"model":      "pi-ultra/gemini-4-hydrogen",
		"max_tokens": 2048,
		"system":     "You are Claude Code.",
		"messages": []map[string]any{
			{"role": "user", "content": "USER_QUESTION_ALPHA"},
			{"role": "system", "content": "# Environment\nCWD=/srv/app"},
		},
	})
	if stop1 != "end_turn" || !strings.Contains(r1, "USER_QUESTION_ALPHA") || !strings.Contains(r1, "# Environment") {
		t.Fatalf("Turn 1 lost user prompt or trailing system context: stop=%q reply=%s", stop1, r1)
	}
	w1 := getLatestTurn().WorkerID

	// Turn 2: [user1, sys1, assistant1, user2, sys2(Hook)] -> MUST hit warm_reuse (inj=0, rst=0) on SAME worker
	// AND deliver BOTH user2 & Hook additionalContext!
	r2, stop2 := postAnthro(hdrs, map[string]any{
		"model":      "pi-ultra/gemini-4-hydrogen",
		"max_tokens": 2048,
		"system":     "You are Claude Code.",
		"messages": []map[string]any{
			{"role": "user", "content": "USER_QUESTION_ALPHA"},
			{"role": "system", "content": "# Environment\nCWD=/srv/app"},
			{"role": "assistant", "content": r1},
			{"role": "user", "content": "USER_FOLLOWUP_BETA"},
			{"role": "system", "content": []map[string]any{{"type": "text", "text": "HOOK_ADDITIONAL_CONTEXT_99"}}},
		},
	})
	if stop2 != "end_turn" || !strings.Contains(r2, "inj=0|") || !strings.Contains(r2, "|rst=0") {
		t.Fatalf("Turn 2 expected warm_reuse (inj=0, rst=0) with folded trailing system, got stop=%q reply=%s", stop2, r2)
	}
	if !strings.Contains(r2, "USER_FOLLOWUP_BETA") || !strings.Contains(r2, "HOOK_ADDITIONAL_CONTEXT_99") {
		t.Fatalf("Turn 2 lost user followup or Hook context: %s", r2)
	}
	if gotW := getLatestTurn().WorkerID; gotW != w1 {
		t.Fatalf("Turn 2 lost warm worker: want %q got %q", w1, gotW)
	}

	// 3. End-to-end PostToolUse Hook: [..., assistant(tool_use), user(tool_result), system(PostToolUse hook)]
	// MUST stay on parked_resume (same worker) AND deliver both tool output & PostToolUse hook context!
	_, stopT1 := postAnthro(hdrs, map[string]any{
		"model":      "pi-ultra/gemini-4-hydrogen",
		"max_tokens": 2048,
		"system":     "You are Claude Code.",
		"tools":      []map[string]any{{"name": "read_file", "input_schema": map[string]any{"type": "object"}}},
		"messages": []map[string]any{
			{"role": "user", "content": "USER_QUESTION_ALPHA"},
			{"role": "system", "content": "# Environment\nCWD=/srv/app"},
			{"role": "assistant", "content": r1},
			{"role": "user", "content": "USER_FOLLOWUP_BETA"},
			{"role": "system", "content": []map[string]any{{"type": "text", "text": "HOOK_ADDITIONAL_CONTEXT_99"}}},
			{"role": "assistant", "content": r2},
			{"role": "user", "content": "TRIGGER_TOOL"},
		},
	})
	if stopT1 != "tool_use" {
		t.Fatalf("Turn 3 expected tool_use, got %q", stopT1)
	}
	rT2, stopT2 := postAnthro(hdrs, map[string]any{
		"model":      "pi-ultra/gemini-4-hydrogen",
		"max_tokens": 2048,
		"system":     "You are Claude Code.",
		"tools":      []map[string]any{{"name": "read_file", "input_schema": map[string]any{"type": "object"}}},
		"messages": []map[string]any{
			{"role": "user", "content": "USER_QUESTION_ALPHA"},
			{"role": "system", "content": "# Environment\nCWD=/srv/app"},
			{"role": "assistant", "content": r1},
			{"role": "user", "content": "USER_FOLLOWUP_BETA"},
			{"role": "system", "content": []map[string]any{{"type": "text", "text": "HOOK_ADDITIONAL_CONTEXT_99"}}},
			{"role": "assistant", "content": r2},
			{"role": "user", "content": "TRIGGER_TOOL"},
			{"role": "assistant", "content": []map[string]any{{"type": "tool_use", "id": "call_fake_park_1", "name": "read_file", "input": map[string]any{"key": "alpha"}}}},
			{"role": "user", "content": []map[string]any{{"type": "tool_result", "tool_use_id": "call_fake_park_1", "content": "TOOL_DATA_OK"}}},
			{"role": "system", "content": "POST_TOOL_HOOK_NOTE"},
		},
	})
	if stopT2 != "end_turn" || !strings.Contains(rT2, "RESUMED:") || !strings.Contains(rT2, "TOOL_DATA_OK") || !strings.Contains(rT2, "POST_TOOL_HOOK_NOTE") {
		t.Fatalf("Turn 3b expected hot parked_resume with PostToolUse hook context, got stop=%q reply=%s", stopT2, rT2)
	}
	if gotW := getLatestTurn().WorkerID; gotW != w1 {
		t.Fatalf("Turn 3b lost warm parked worker: want %q got %q", w1, gotW)
	}
}

func TestPiUltraV293CacheAwareQuotaBalancedAndSwapReset(t *testing.T) {
	tmp := t.TempDir()
	mgr := NewPiUltraManager()
	mgr.mu.Lock()
	mgr.initialized = true
	mgr.piBinPath = "/bin/true"
	mgr.accountsDir = tmp
	mgr.accountsFile = filepath.Join(tmp, "accounts.json")
	mgr.telemetry = newPiUltraTelemetryStore(filepath.Join(tmp, "telemetry.jsonl"))
	strat := PiRouteStrategyQuotaBalanced
	stickyOff := false
	mgr.routing = (PiUltraRoutingConfig{
		Strategy:      strat,
		StickySession: &stickyOff,
	}).Normalized()
	now := time.Now()
	nowUnix := now.Unix()
	makeAcc := func(id, email string, rem float64) *PiUltraAccount {
		r := rem
		u := 100.0 - rem
		return &PiUltraAccount{
			ID:         id,
			Label:      email,
			Email:      email,
			AgentDir:   filepath.Join(tmp, id),
			Enabled:    true,
			Role:       AccountRolePrimary,
			SchedState: SchedStateActive,
			AuthStatus: "ready",
			LastQuota: &PiUltraQuotaSnapshot{
				Status:              PiQuotaStateKnown,
				RemainingPercentage: &r,
				UsedPercentage:      &u,
				FetchedAt:           nowUnix,
				CheckedAt:           nowUnix,
			},
		}
	}
	mgr.accounts["low-cache"] = makeAcc("low-cache", "low@example.com", 80.8)
	mgr.accounts["high-cache"] = makeAcc("high-cache", "high@example.com", 52.2)
	mgr.accounts["fresh-probe"] = makeAcc("fresh-probe", "fresh@example.com", 48.0)
	mgr.order = []string{"low-cache", "high-cache", "fresh-probe"}
	mgr.mu.Unlock()

	// Seed 12 warm turns for low-cache (~25% hit) and 12 warm turns for high-cache (~91% hit).
	// Also add cold starts (TurnIndex=1 / cacheMiss=cold_start) with 0% hit on high-cache to prove cold starts are excluded.
	for i := 0; i < 12; i++ {
		tsMs := now.Add(-time.Duration(20-i) * time.Minute).UnixMilli()
		mgr.telemetry.Append(PiUltraTurnRecord{
			ID:              fmt.Sprintf("lc-%d", i),
			TsMs:            tsMs,
			AccountID:       "low-cache",
			TurnIndex:       i + 2,
			InputTokens:     75000,
			CacheReadTokens: 25000,
			OutputTokens:    500,
		})
		mgr.telemetry.Append(PiUltraTurnRecord{
			ID:              fmt.Sprintf("hc-%d", i),
			TsMs:            tsMs,
			AccountID:       "high-cache",
			TurnIndex:       i + 2,
			InputTokens:     9000,
			CacheReadTokens: 91000,
			OutputTokens:    500,
		})
	}
	for i := 0; i < 10; i++ {
		mgr.telemetry.Append(PiUltraTurnRecord{
			ID:              fmt.Sprintf("hc-cold-%d", i),
			TsMs:            now.Add(-time.Duration(5) * time.Minute).UnixMilli(),
			AccountID:       "high-cache",
			TurnIndex:       1,
			CacheMiss:       "cold_start",
			InputTokens:     100000,
			CacheReadTokens: 0,
			OutputTokens:    500,
		})
	}
	// Seed only 3 warm turns on fresh-probe (< piCacheEffMinSamples=8) so it remains neutral (eff=1.0).
	for i := 0; i < 3; i++ {
		mgr.telemetry.Append(PiUltraTurnRecord{
			ID:              fmt.Sprintf("fp-%d", i),
			TsMs:            now.Add(-time.Duration(10-i) * time.Minute).UnixMilli(),
			AccountID:       "fresh-probe",
			TurnIndex:       2,
			InputTokens:     90000,
			CacheReadTokens: 10000,
			OutputTokens:    200,
		})
	}

	// 1. high-cache (52.2 * 1.0 = 52.2) MUST beat low-cache (80.8 * ~0.506 = ~40.9) and fresh-probe (48.0 * 1.0 = 48.0).
	a1, _, rel1, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a1.ID != "high-cache" {
		t.Fatalf("expected cache-aware quota-balanced to pick high-cache, got acc=%+v err=%v", a1, err)
	}
	// With 1 inflight on high-cache (52.2 - 5 = 47.2), fresh-probe (48.0 * 1.0 = 48.0) beats both high-cache (47.2) and low-cache (~40.9).
	a2, _, rel2, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a2.ID != "fresh-probe" {
		t.Fatalf("expected neutral unmeasured fresh-probe (48.0) to take 2nd slot over penalized low-cache (~40.9), got acc=%+v err=%v", a2, err)
	}
	rel2()
	rel1()

	// 2. StatusSnapshot must expose warmCacheHitRate, warmCacheSamples, and cacheEfficiency.
	snap := mgr.StatusSnapshot()
	accs, _ := snap["accounts"].([]map[string]any)
	byID := map[string]map[string]any{}
	for _, a := range accs {
		byID[a["id"].(string)] = a
	}
	if eff, _ := byID["high-cache"]["cacheEfficiency"].(float64); eff < 0.99 {
		t.Fatalf("expected high-cache efficiency ~1.0, got %v", eff)
	}
	if eff, _ := byID["low-cache"]["cacheEfficiency"].(float64); eff > 0.55 || eff < 0.45 {
		t.Fatalf("expected low-cache efficiency ~0.506, got %v", eff)
	}
	if eff, _ := byID["fresh-probe"]["cacheEfficiency"].(float64); eff != 1.0 {
		t.Fatalf("expected unmeasured fresh-probe efficiency 1.0, got %v", eff)
	}

	// 3. Re-login with SAME email must NOT reset CacheStatsResetAt, whereas swapping to a DIFFERENT email MUST reset it.
	mgr.mu.Lock()
	_ = applyPiAccountIdentityLocked(mgr.accounts["high-cache"], "high@example.com", "High", "high@example.com")
	sameReset := mgr.accounts["high-cache"].CacheStatsResetAt
	_ = applyPiAccountIdentityLocked(mgr.accounts["low-cache"], "brandnew@example.com", "New", "low@example.com")
	swapReset := mgr.accounts["low-cache"].CacheStatsResetAt
	// Push CacheStatsResetAt 1s into the future relative to older seeded telemetry so older turns are excluded.
	mgr.accounts["low-cache"].CacheStatsResetAt = now.Add(1 * time.Second).Unix()
	mgr.mu.Unlock()
	if sameReset != 0 {
		t.Fatalf("same-email re-login must not stamp CacheStatsResetAt, got %d", sameReset)
	}
	if swapReset == 0 {
		t.Fatalf("swapping to a different email must stamp CacheStatsResetAt")
	}
	// Now low-cache has 0 warm samples after swap -> neutral 1.0 -> 80.8 beats high-cache 52.2 for fresh probe window!
	a3, _, rel3, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a3.ID != "low-cache" {
		t.Fatalf("expected swapped account with reset cache stats to get unbiased probe window (80.8), got acc=%+v err=%v", a3, err)
	}
	rel3()
}

func TestPiUltraV293MalformedWorkerEvictAndSessionRotate(t *testing.T) {
	tmp := t.TempDir()
	mgr := NewPiUltraManager()
	mgr.mu.Lock()
	mgr.initialized = true
	mgr.piBinPath = "/bin/true"
	mgr.accountsDir = tmp
	mgr.accountsFile = filepath.Join(tmp, "accounts.json")
	stickyOn := true
	strat := PiRouteStrategyQuotaBalanced
	mgr.routing = (PiUltraRoutingConfig{
		Strategy:      strat,
		StickySession: &stickyOn,
	}).Normalized()
	nowUnix := time.Now().Unix()
	remA, remB := 90.0, 50.0
	usedA, usedB := 10.0, 50.0
	mgr.accounts["acc-a"] = &PiUltraAccount{
		ID: "acc-a", AgentDir: filepath.Join(tmp, "acc-a"), Enabled: true, Role: AccountRolePrimary,
		SchedState: SchedStateActive, AuthStatus: "ready",
		LastQuota: &PiUltraQuotaSnapshot{Status: PiQuotaStateKnown, RemainingPercentage: &remA, UsedPercentage: &usedA, FetchedAt: nowUnix, CheckedAt: nowUnix},
	}
	mgr.accounts["acc-b"] = &PiUltraAccount{
		ID: "acc-b", AgentDir: filepath.Join(tmp, "acc-b"), Enabled: true, Role: AccountRolePrimary,
		SchedState: SchedStateActive, AuthStatus: "ready",
		LastQuota: &PiUltraQuotaSnapshot{Status: PiQuotaStateKnown, RemainingPercentage: &remB, UsedPercentage: &usedB, FetchedAt: nowUnix, CheckedAt: nowUnix},
	}
	mgr.order = []string{"acc-a", "acc-b"}
	mgr.mu.Unlock()

	// Seed a dummy worker in pool to verify EvictWorker removes it cleanly.
	pool := NewPiUltraWorkerPool(mgr, "/bin/true", tmp, 4, time.Minute)
	defer pool.StopAll()
	dummyW := &PiUltraWorker{
		id:             "piw_test_malformed_1",
		accountID:      "acc-a",
		sessionKey:     "sess-rot",
		sessionSlotKey: "scope1\x00sess-rot",
		parked:         make(map[string]*piParkedToolCall),
	}
	pool.mu.Lock()
	pool.workers[dummyW.id] = dummyW
	pool.bySession[dummyW.sessionSlotKey] = dummyW
	pool.mu.Unlock()

	// 1. Initial pick lands on acc-a (90%) and writes sticky key.
	a1, _, rel1, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{CallerScope: "scope1", SessionKey: "sess-rot", ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a1.ID != "acc-a" {
		t.Fatalf("expected initial pick acc-a, got %+v err=%v", a1, err)
	}
	rel1()

	// 2. 1st malformed failure evicts worker, does NOT rotate yet (streak=1), and does NOT cooldown acc-a.
	req := &piNormalizedRequest{CallerScope: "scope1", SessionKey: "sess-rot", Selection: PiUltraModelSelection{Spec: PiUltraModels[0]}}
	handlePiUltraTurnError(mgr, pool, req, dummyW, "acc-a", http.StatusServiceUnavailable, "transient_upstream_error")
	if pool.LiveWorkerCount() != 0 {
		t.Fatalf("expected worker evicted on 1st malformed error, got live=%d", pool.LiveWorkerCount())
	}
	a2, _, rel2, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{CallerScope: "scope1", SessionKey: "sess-rot", ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a2.ID != "acc-a" {
		t.Fatalf("expected 1st malformed to keep sticky acc-a for 1 fresh-worker retry, got %+v err=%v", a2, err)
	}
	rel2()

	// 3. 2nd consecutive malformed failure clears sticky & sets session-scoped avoidance -> next retry rotates to acc-b!
	handlePiUltraTurnError(mgr, pool, req, nil, "acc-a", http.StatusServiceUnavailable, "transient_upstream_error")
	a3, _, rel3, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{CallerScope: "scope1", SessionKey: "sess-rot", ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || a3.ID != "acc-b" {
		t.Fatalf("expected 2nd malformed to rotate sess-rot onto acc-b, got %+v err=%v", a3, err)
	}
	rel3()

	// Unrelated session is unaffected and still picks acc-a (no global cooldown on acc-a).
	aOther, _, relOther, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{CallerScope: "scope1", SessionKey: "sess-other", ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || aOther.ID != "acc-a" {
		t.Fatalf("expected unrelated session to still pick acc-a, got %+v err=%v", aOther, err)
	}
	relOther()

	// 4. Single-account fallback: disable acc-b while sess-rot avoids acc-a -> MUST still fall back to acc-a instead of erroring.
	mgr.mu.Lock()
	mgr.accounts["acc-b"].Enabled = false
	mgr.mu.Unlock()
	mgr.ClearStickyKey("scope1", "sess-rot")
	aFallback, _, relFB, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{CallerScope: "scope1", SessionKey: "sess-rot", ModelID: "pi-ultra/gemini-4-neon"})
	if err != nil || aFallback.ID != "acc-a" {
		t.Fatalf("expected single-account fallback to still use acc-a, got %+v err=%v", aFallback, err)
	}
	relFB()

	// 5. ClearSessionMalformed resets tracking cleanly.
	mgr.ClearSessionMalformed("scope1", "sess-rot")
	mgr.stickyMu.Lock()
	remaining := len(mgr.malformedStreaks)
	mgr.stickyMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected ClearSessionMalformed to clear streak entry, got %d", remaining)
	}
}

func TestPiUltraV293ProxyEnvAndBearerTokenRetry(t *testing.T) {
	mgr := NewPiUltraManager()
	accProxy := &PiUltraAccount{ID: "tw", ProxyPreset: "agy-mix-tw"}
	envProxy := mgr.buildPiSubprocessEnv(accProxy, "http://user:pass@127.0.0.1:2260", nil)
	hasKV := func(env []string, want string) bool {
		for _, kv := range env {
			if kv == want {
				return true
			}
		}
		return false
	}
	if !hasKV(envProxy, "NODE_USE_ENV_PROXY=1") || !hasKV(envProxy, "NODE_NO_WARNINGS=1") || !hasKV(envProxy, "NO_PROXY=127.0.0.1,localhost,::1") {
		t.Fatalf("expected proxy subprocess env to set NODE_USE_ENV_PROXY=1, NODE_NO_WARNINGS=1, and NO_PROXY; got %v", envProxy)
	}
	accDirect := &PiUltraAccount{ID: "direct-acc", ProxyPreset: "direct"}
	envDirect := mgr.buildPiSubprocessEnv(accDirect, "", nil)
	if !hasKV(envDirect, "NODE_USE_ENV_PROXY=0") {
		t.Fatalf("expected direct subprocess env to disable NODE_USE_ENV_PROXY=0; got %v", envDirect)
	}

	// Verify transient opaque "Failed to resolve credential" with [UNDICI-EHPA] banner retries once and succeeds.
	tmp := t.TempDir()
	counterFile := filepath.Join(tmp, "attempts.txt")
	flakyBin := filepath.Join(tmp, "fake-pi-flaky.sh")
	flakyScript := fmt.Sprintf(`#!/bin/sh
count=0
if [ -f %q ]; then count=$(cat %q); fi
count=$((count + 1))
echo "$count" > %q
if [ "$count" -eq 1 ]; then
  echo "(node:1234) [UNDICI-EHPA] Warning: EnvHttpProxyAgent is experimental, expect them to change at any time." >&2
  echo "(Use 'node --trace-warnings ...' to show where the warning was created)" >&2
  echo "Error: Failed to resolve credential" >&2
  exit 1
fi
echo "fake_retry_recovered_token"
`, counterFile, counterFile, counterFile)
	if err := os.WriteFile(flakyBin, []byte(flakyScript), 0700); err != nil {
		t.Fatalf("write flaky script: %v", err)
	}
	tok, err := mgr.obtainPiBearerToken(t.Context(), flakyBin, tmp, accProxy, "http://127.0.0.1:2260")
	if err != nil || tok != "fake_retry_recovered_token" {
		t.Fatalf("expected obtainPiBearerToken retry to recover token, got tok=%q err=%v", tok, err)
	}
	bAttempts, _ := os.ReadFile(counterFile)
	if strings.TrimSpace(string(bAttempts)) != "2" {
		t.Fatalf("expected exactly 2 attempts on transient failure, got %q", strings.TrimSpace(string(bAttempts)))
	}

	// Verify permanent "not configured" error does NOT retry and strips [UNDICI-EHPA] noise.
	permCounter := filepath.Join(tmp, "perm_attempts.txt")
	permBin := filepath.Join(tmp, "fake-pi-perm.sh")
	permScript := fmt.Sprintf(`#!/bin/sh
count=0
if [ -f %q ]; then count=$(cat %q); fi
count=$((count + 1))
echo "$count" > %q
echo "(node:999) [UNDICI-EHPA] Warning: EnvHttpProxyAgent is experimental" >&2
echo "Error: Provider \"google-ai-ultra\" is not configured with an OAuth bearer token" >&2
exit 1
`, permCounter, permCounter, permCounter)
	if err := os.WriteFile(permBin, []byte(permScript), 0700); err != nil {
		t.Fatalf("write perm script: %v", err)
	}
	_, permErr := mgr.obtainPiBearerToken(t.Context(), permBin, tmp, accProxy, "")
	if permErr == nil || strings.Contains(permErr.Error(), "UNDICI-EHPA") || !strings.Contains(permErr.Error(), "not configured") {
		t.Fatalf("expected clean permanent error without UNDICI-EHPA noise, got %v", permErr)
	}
	bPerm, _ := os.ReadFile(permCounter)
	if strings.TrimSpace(string(bPerm)) != "1" {
		t.Fatalf("permanent auth error must not retry (expected 1 attempt), got %q", strings.TrimSpace(string(bPerm)))
	}
}

func TestPiUltraV294PreStreamAuth401Failover(t *testing.T) {
	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	mgr := GlobalPiUltraManager

	// Disable default account and add acc-a (returns 401) + acc-b (healthy).
	mgr.mu.Lock()
	if def, ok := mgr.accounts["default"]; ok {
		def.Enabled = false
	}
	mgr.mu.Unlock()

	for _, tc := range []struct {
		id       string
		priority int
		fail401  bool
	}{
		{"acc-a", 10, true},
		{"acc-b", 20, false},
	} {
		pri := tc.priority
		en := true
		if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{
			ID:       tc.id,
			Label:    tc.id,
			Enabled:  &en,
			Priority: &pri,
		}); err != nil {
			t.Fatalf("upsert %s: %v", tc.id, err)
		}
		dir := filepath.Join(mgr.accountsDir, tc.id)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatalf("mkdir %s: %v", tc.id, err)
		}
		if err := os.WriteFile(filepath.Join(dir, "auth.ready"), []byte("ok\n"), 0600); err != nil {
			t.Fatalf("write auth.ready: %v", err)
		}
		if tc.fail401 {
			if err := os.WriteFile(filepath.Join(dir, "fail_401"), []byte("1\n"), 0600); err != nil {
				t.Fatalf("write fail_401: %v", err)
			}
		}
		if _, err := mgr.CheckAccountAuth(tc.id); err != nil {
			t.Fatalf("check auth %s: %v", tc.id, err)
		}
	}

	// 1. Multi-account pool: pre-stream 401 on acc-a MUST transparently fail over to acc-b.
	raw, _ := json.Marshal(map[string]any{
		"model":    "pi-ultra/gemini-4-neon",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "hello failover 401"}},
	})
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	if _, handled := gs.tryHandlePiUltraAPIRequest(rec, req, 29401); !handled {
		t.Fatalf("expected pi-ultra to handle /v1/messages")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("expected HTTP 200 after 401 failover, got %d body=%s", rec.Code, rec.Body.String())
	}
	if gotAcc := rec.Header().Get("X-Agy-Pi-Account"); gotAcc != "acc-b" {
		t.Fatalf("expected failover to acc-b, got X-Agy-Pi-Account=%q", gotAcc)
	}
	mgr.mu.RLock()
	aStatus := mgr.accounts["acc-a"].AuthStatus
	mgr.mu.RUnlock()
	if aStatus != "invalid" {
		t.Fatalf("expected acc-a authStatus=invalid after 401, got %q", aStatus)
	}

	// 2. Single-account pool hitting 401 MUST still return HTTP 401 with x-should-retry: false.
	mgr.mu.Lock()
	mgr.accounts["acc-b"].Enabled = false
	mgr.accounts["acc-a"].AuthStatus = "ready"
	mgr.mu.Unlock()

	req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw))
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	if _, handled := gs.tryHandlePiUltraAPIRequest(rec2, req2, 29402); !handled {
		t.Fatalf("expected pi-ultra to handle single-account /v1/messages")
	}
	if rec2.Code != http.StatusUnauthorized {
		t.Fatalf("expected HTTP 401 for single-account invalid_grant, got %d body=%s", rec2.Code, rec2.Body.String())
	}
	if rec2.Header().Get("x-should-retry") != "false" {
		t.Fatalf("expected x-should-retry=false on 401, got %q", rec2.Header().Get("x-should-retry"))
	}
}

func TestPiUltraV294StreamingSSEKeepalivePreTTFTAndPostPingError(t *testing.T) {
	origPeek := piPreStreamPeekMaxWait
	origHB := piSSEHeartbeatInterval
	piPreStreamPeekMaxWait = 70 * time.Millisecond
	piSSEHeartbeatInterval = 50 * time.Millisecond
	t.Cleanup(func() {
		piPreStreamPeekMaxWait = origPeek
		piSSEHeartbeatInterval = origHB
	})

	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	// 1. Slow stream=true turns across Anthropic, OpenAI Chat, and Gemini emit `: ping\n\n`
	// before first real token, complete cleanly with HTTP 200, and record real TTFT (>= 150ms).
	slowCases := []struct {
		name     string
		path     string
		body     map[string]any
		wantText string
	}{
		{
			name: "anthropic",
			path: "/v1/messages",
			body: map[string]any{
				"model":    "pi-ultra/gemini-4-carbon",
				"stream":   true,
				"messages": []map[string]any{{"role": "user", "content": "TRIGGER_SLOW_FIRST_TOKEN"}},
			},
			wantText: "SLOW_OK",
		},
		{
			name: "openai_chat",
			path: "/v1/chat/completions",
			body: map[string]any{
				"model":    "pi-ultra/gemini-4-carbon",
				"stream":   true,
				"messages": []map[string]any{{"role": "user", "content": "TRIGGER_SLOW_FIRST_TOKEN"}},
			},
			wantText: "SLOW_OK",
		},
		{
			name: "openai_responses",
			path: "/v1/responses",
			body: map[string]any{
				"model":  "pi-ultra/gemini-4-carbon",
				"stream": true,
				"input":  "TRIGGER_SLOW_FIRST_TOKEN",
			},
			wantText: "SLOW_OK",
		},
		{
			name: "gemini",
			path: "/v1beta/models/pi-ultra/gemini-4-carbon:streamGenerateContent?alt=sse",
			body: map[string]any{
				"contents": []map[string]any{{"role": "user", "parts": []map[string]any{{"text": "TRIGGER_SLOW_FIRST_TOKEN"}}}},
			},
			wantText: "SLOW_OK",
		},
	}

	for i, tc := range slowCases {
		raw, _ := json.Marshal(tc.body)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890"+tc.path, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		if _, handled := gs.tryHandlePiUltraAPIRequest(rec, req, int64(29410+i)); !handled {
			t.Fatalf("%s: expected pi-ultra to handle %s", tc.name, tc.path)
		}
		bodyStr := rec.Body.String()
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected HTTP 200, got %d body=%s", tc.name, rec.Code, bodyStr)
		}
		if !strings.HasPrefix(bodyStr, ": ping\n\n") {
			t.Fatalf("%s: expected SSE keepalive comment prefix ': ping\\n\\n', got %q", tc.name, truncateRunes(bodyStr, 120))
		}
		if !strings.Contains(bodyStr, tc.wantText) {
			t.Fatalf("%s: expected body to contain %q, got %q", tc.name, tc.wantText, bodyStr)
		}
		GlobalPiUltraManager.telemetry.mu.RLock()
		nRecs := len(GlobalPiUltraManager.telemetry.records)
		var lastRec PiUltraTurnRecord
		if nRecs > 0 {
			lastRec = GlobalPiUltraManager.telemetry.records[nRecs-1]
		}
		GlobalPiUltraManager.telemetry.mu.RUnlock()
		if nRecs == 0 || lastRec.TTFTMs < 150 {
			t.Fatalf("%s: expected real TTFT >= 150ms (not skewed by 70ms ping), got %+v", tc.name, lastRec)
		}
	}

	// 2. Error arriving AFTER `: ping\n\n` committed HTTP 200 headers (while started==false) MUST
	// emit a valid SSE error frame across all 4 protocols rather than writing duplicate HTTP headers.
	errCases := []struct {
		name      string
		path      string
		body      map[string]any
		wantFrame string
	}{
		{
			name: "anthropic",
			path: "/v1/messages",
			body: map[string]any{
				"model":    "pi-ultra/gemini-4-carbon",
				"stream":   true,
				"messages": []map[string]any{{"role": "user", "content": "TRIGGER_SLOW_PRE_START_ERROR"}},
			},
			wantFrame: "event: error\n",
		},
		{
			name: "openai_chat",
			path: "/v1/chat/completions",
			body: map[string]any{
				"model":    "pi-ultra/gemini-4-carbon",
				"stream":   true,
				"messages": []map[string]any{{"role": "user", "content": "TRIGGER_SLOW_PRE_START_ERROR"}},
			},
			wantFrame: "data: [DONE]\n\n",
		},
		{
			name: "openai_responses",
			path: "/v1/responses",
			body: map[string]any{
				"model":  "pi-ultra/gemini-4-carbon",
				"stream": true,
				"input":  "TRIGGER_SLOW_PRE_START_ERROR",
			},
			wantFrame: "event: response.failed\n",
		},
		{
			name: "gemini",
			path: "/v1beta/models/pi-ultra/gemini-4-carbon:streamGenerateContent?alt=sse",
			body: map[string]any{
				"contents": []map[string]any{{"role": "user", "parts": []map[string]any{{"text": "TRIGGER_SLOW_PRE_START_ERROR"}}}},
			},
			wantFrame: `"error"`,
		},
	}

	for i, tc := range errCases {
		GlobalPiUltraManager.mu.Lock()
		if def := GlobalPiUltraManager.accounts["default"]; def != nil {
			def.CooldownUntil = 0
			def.CooldownReason = ""
		}
		GlobalPiUltraManager.mu.Unlock()
		raw, _ := json.Marshal(tc.body)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890"+tc.path, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		if _, handled := gs.tryHandlePiUltraAPIRequest(rec, req, int64(29420+i)); !handled {
			t.Fatalf("%s: expected pi-ultra to handle %s", tc.name, tc.path)
		}
		bodyStr := rec.Body.String()
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: expected HTTP 200 after ping committed headers, got %d body=%s", tc.name, rec.Code, bodyStr)
		}
		if !strings.HasPrefix(bodyStr, ": ping\n\n") {
			t.Fatalf("%s: expected leading ': ping\\n\\n', got %q", tc.name, truncateRunes(bodyStr, 120))
		}
		if !strings.Contains(bodyStr, tc.wantFrame) || !strings.Contains(bodyStr, "slow upstream demand spike") {
			t.Fatalf("%s: expected valid SSE error frame %q containing upstream message, got %q", tc.name, tc.wantFrame, bodyStr)
		}
		if tc.name == "openai_responses" {
			idxCreated := strings.Index(bodyStr, "event: response.created\n")
			idxInProg := strings.Index(bodyStr, "event: response.in_progress\n")
			idxFailed := strings.Index(bodyStr, "event: response.failed\n")
			if idxCreated < 0 || idxInProg <= idxCreated || idxFailed <= idxInProg {
				t.Fatalf("openai_responses post-ping error must emit response.created -> response.in_progress -> response.failed in order, got %q", bodyStr)
			}
		}
	}
}

func TestPiUltraV294AbortSettlementWatchdog(t *testing.T) {
	origSettle := piAbortSettleTimeout
	piAbortSettleTimeout = 150 * time.Millisecond
	t.Cleanup(func() { piAbortSettleTimeout = origSettle })

	gs, _, _ := setupIsolatedPiUltraTestEnv(t)
	_, _ = GlobalPiUltraManager.CheckAccountAuth("default")

	// Start a turn that ignores abort (never emits agent_settled), then cancel caller ctx.
	ctx, cancel := context.WithCancel(t.Context())
	raw, _ := json.Marshal(map[string]any{
		"model":    "pi-ultra/gemini-4-neon",
		"stream":   true,
		"messages": []map[string]any{{"role": "user", "content": "TRIGGER_HANG_AFTER_ABORT"}},
	})
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", bytes.NewReader(raw)).WithContext(ctx)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = gs.tryHandlePiUltraAPIRequest(rec, req, 29430)
	}()

	// Wait until worker has an active in-flight turn (activeTurn != nil && settledCh != nil)
	// so cancel() exercises AbortBestEffort()'s settlement watchdog rather than StartTurn's cancel path.
	deadline := time.Now().Add(4 * time.Second)
	turnActive := false
	for time.Now().Before(deadline) {
		GlobalPiUltraManager.mu.RLock()
		pool := GlobalPiUltraManager.pool
		GlobalPiUltraManager.mu.RUnlock()
		if pool != nil {
			pool.mu.Lock()
			for _, w := range pool.workers {
				w.mu.Lock()
				if w.activeTurn != nil && w.settledCh != nil {
					turnActive = true
				}
				w.mu.Unlock()
			}
			pool.mu.Unlock()
			if turnActive {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !turnActive {
		t.Fatalf("timed out waiting for activeTurn + settledCh before cancel")
	}
	cancel()
	<-done

	// Settlement watchdog MUST force-close the wedged worker within ~150ms + process teardown.
	evictDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(evictDeadline) {
		GlobalPiUltraManager.mu.RLock()
		pool := GlobalPiUltraManager.pool
		GlobalPiUltraManager.mu.RUnlock()
		pool.mu.Lock()
		n := len(pool.workers)
		pool.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("expected AbortBestEffort settlement watchdog to close and reap wedged worker")
}

func TestPiUltraV294ProxyNodeOptionsAndThreeAttemptBearerRetry(t *testing.T) {
	origBase := piBearerTokenRetryBase
	piBearerTokenRetryBase = 30 * time.Millisecond
	t.Cleanup(func() { piBearerTokenRetryBase = origBase })

	t.Setenv("NODE_OPTIONS", "--max-old-space-size=2048")
	mgr := NewPiUltraManager()
	accProxy := &PiUltraAccount{ID: "tw", ProxyPreset: "agy-mix-tw"}
	envProxy := mgr.buildPiSubprocessEnv(accProxy, "http://user:pass@127.0.0.1:2260", nil)
	foundNodeOpts := ""
	nodeOptsCount := 0
	for _, kv := range envProxy {
		if strings.HasPrefix(kv, "NODE_OPTIONS=") {
			foundNodeOpts = strings.TrimPrefix(kv, "NODE_OPTIONS=")
			nodeOptsCount++
		}
	}
	if nodeOptsCount != 1 || !strings.Contains(foundNodeOpts, "--max-old-space-size=2048") || !strings.Contains(foundNodeOpts, piNodeAutoSelectFamilyFlag) {
		t.Fatalf("expected merged single NODE_OPTIONS with %q, count=%d val=%q", piNodeAutoSelectFamilyFlag, nodeOptsCount, foundNodeOpts)
	}

	// Verify 3-attempt retry recovers on attempt #3.
	tmp := t.TempDir()
	counter3 := filepath.Join(tmp, "attempts3.txt")
	bin3 := filepath.Join(tmp, "fake-pi-retry3.sh")
	script3 := fmt.Sprintf(`#!/bin/sh
count=0
if [ -f %q ]; then count=$(cat %q); fi
count=$((count + 1))
echo "$count" > %q
if [ "$count" -lt 3 ]; then
  echo "Error: Failed to resolve credential" >&2
  exit 1
fi
echo "fake_third_attempt_token"
`, counter3, counter3, counter3)
	if err := os.WriteFile(bin3, []byte(script3), 0700); err != nil {
		t.Fatalf("write script3: %v", err)
	}
	tok, err := mgr.obtainPiBearerToken(t.Context(), bin3, tmp, accProxy, "http://127.0.0.1:2260")
	if err != nil || tok != "fake_third_attempt_token" {
		t.Fatalf("expected 3rd attempt recovery, got tok=%q err=%v", tok, err)
	}
	b3, _ := os.ReadFile(counter3)
	if strings.TrimSpace(string(b3)) != "3" {
		t.Fatalf("expected 3 attempts, got %q", strings.TrimSpace(string(b3)))
	}

	// Verify exhausted opaque "Failed to resolve credential" includes actionable diagnostic hint.
	failBin := filepath.Join(tmp, "fake-pi-always-fail.sh")
	failScript := "#!/bin/sh\necho 'Error: Failed to resolve credential' >&2\nexit 1\n"
	if err := os.WriteFile(failBin, []byte(failScript), 0700); err != nil {
		t.Fatalf("write fail script: %v", err)
	}
	_, failErr := mgr.obtainPiBearerToken(t.Context(), failBin, tmp, accProxy, "http://127.0.0.1:2260")
	if failErr == nil || !strings.Contains(failErr.Error(), "Failed to resolve credential") || !strings.Contains(failErr.Error(), "OAuth 令牌刷新失败") {
		t.Fatalf("expected diagnostic hint on exhausted Failed to resolve credential, got %v", failErr)
	}
}

func TestPiUltraV295PoisonedCancelEvictionAndReusedStartupRespawn(t *testing.T) {
	origCancelThresh := piCancelStalledEvictThreshold
	origLocalRPC := piLocalRPCHandshakeTimeout
	origPeek := piPreStreamPeekMaxWait
	piCancelStalledEvictThreshold = 120 * time.Millisecond
	piLocalRPCHandshakeTimeout = 160 * time.Millisecond
	piPreStreamPeekMaxWait = 60 * time.Millisecond
	t.Cleanup(func() {
		piCancelStalledEvictThreshold = origCancelThresh
		piLocalRPCHandshakeTimeout = origLocalRPC
		piPreStreamPeekMaxWait = origPeek
	})

	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()

	tr := true
	fl := false
	acc, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{
		ID:            "acc-zombie",
		Label:         "Zombie Guard Account",
		Enabled:       &tr,
		UseDefaultDir: &fl,
	})
	if err != nil {
		t.Fatalf("upsert acc-zombie: %v", err)
	}
	accDir := acc.AgentDir
	markFakePiAccountReady(t, mgr, "acc-zombie")

	latestTurnForSession := func(sess string) *PiUltraTurnRecord {
		payload := mgr.BuildDashboardPayload(false)
		recent, _ := payload["recentTurns"].([]PiUltraTurnRecord)
		for i := range recent {
			if recent[i].SessionKey == sess {
				return &recent[i]
			}
		}
		return nil
	}

	// 1. Mid-stream client cancel (ttftMs > 0) MUST immediately evict & terminate the worker even
	// when its RPC loop responds cleanly to abort + agent_settled (exact REQ #562 regression).
	{
		ctx1, cancel1 := context.WithCancel(t.Context())
		raw1, _ := json.Marshal(map[string]any{
			"model":  "pi-ultra/gemini-4-carbon",
			"stream": true,
			"messages": []map[string]any{
				{"role": "user", "content": "TRIGGER_MIDSTREAM_STALL_SETTLE_ON_ABORT"},
			},
		})
		req1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(raw1)).WithContext(ctx1)
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set("X-Agy-Pi-Account", "acc-zombie")
		req1.Header.Set("X-Session-Id", "sess-midstream-evict")
		rec1 := httptest.NewRecorder()
		go func() {
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				mgr.mu.RLock()
				pool := mgr.pool
				mgr.mu.RUnlock()
				if pool != nil {
					pool.mu.Lock()
					var emitted bool
					for _, w := range pool.workers {
						if w.sessionKey == "sess-midstream-evict" {
							w.mu.Lock()
							if w.activeTurn != nil && w.activeTurn.HasEmittedOutput() {
								emitted = true
							}
							w.mu.Unlock()
						}
					}
					pool.mu.Unlock()
					if emitted {
						time.Sleep(20 * time.Millisecond)
						cancel1()
						return
					}
				}
				time.Sleep(15 * time.Millisecond)
			}
			cancel1()
		}()
		gwHandler.ServeHTTP(rec1, req1)

		recTurn1 := latestTurnForSession("sess-midstream-evict")
		if recTurn1 == nil || recTurn1.StopReason != "client_canceled" || recTurn1.HTTPStatus != 499 || recTurn1.WorkerID == "" {
			t.Fatalf("expected 499 client_canceled telemetry turn, got %+v", recTurn1)
		}
		poisonedWorkerID := recTurn1.WorkerID

		// Next turn on the exact same session MUST spawn a fresh workerId != poisonedWorkerID!
		raw2, _ := json.Marshal(map[string]any{
			"model":  "pi-ultra/gemini-4-carbon",
			"stream": false,
			"messages": []map[string]any{
				{"role": "user", "content": "hello after midstream cancel"},
			},
		})
		req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(raw2))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set("X-Agy-Pi-Account", "acc-zombie")
		req2.Header.Set("X-Session-Id", "sess-midstream-evict")
		rec2 := httptest.NewRecorder()
		gwHandler.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "hello after midstream cancel") {
			t.Fatalf("expected HTTP 200 after midstream-cancel worker eviction, got %d body=%s", rec2.Code, rec2.Body.String())
		}
		recTurn2 := latestTurnForSession("sess-midstream-evict")
		if recTurn2 == nil || recTurn2.WorkerID == poisonedWorkerID {
			t.Fatalf("expected poisoned mid-stream worker %q to be evicted and replaced, got %+v", poisonedWorkerID, recTurn2)
		}
	}

	// 2. Pre-token stalled cancel (firstStepStartMs == 0, ttftMs == 0) after >= threshold MUST evict worker.
	{
		ctxS, cancelS := context.WithCancel(t.Context())
		defer cancelS()
		rawS, _ := json.Marshal(map[string]any{
			"model":  "pi-ultra/gemini-4-carbon",
			"stream": true,
			"messages": []map[string]any{
				{"role": "user", "content": "TRIGGER_STALLED_PRE_TOKEN_SETTLE_ON_ABORT"},
			},
		})
		reqS := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(rawS)).WithContext(ctxS)
		reqS.Header.Set("Content-Type", "application/json")
		reqS.Header.Set("X-Agy-Pi-Account", "acc-zombie")
		reqS.Header.Set("X-Session-Id", "sess-stalled-evict")
		recS := httptest.NewRecorder()
		go func() {
			deadline := time.Now().Add(4 * time.Second)
			for time.Now().Before(deadline) {
				mgr.mu.RLock()
				pool := mgr.pool
				mgr.mu.RUnlock()
				if pool != nil {
					pool.mu.Lock()
					var active bool
					for _, w := range pool.workers {
						if w.sessionKey == "sess-stalled-evict" {
							w.mu.Lock()
							if w.activeTurn != nil {
								active = true
							}
							w.mu.Unlock()
						}
					}
					pool.mu.Unlock()
					if active {
						time.Sleep(piCancelStalledEvictThreshold + 40*time.Millisecond)
						cancelS()
						return
					}
				}
				time.Sleep(15 * time.Millisecond)
			}
			cancelS()
		}()
		gwHandler.ServeHTTP(recS, reqS)

		stalledTurn := latestTurnForSession("sess-stalled-evict")
		if stalledTurn == nil || stalledTurn.StopReason != "client_canceled" || stalledTurn.WorkerID == "" {
			t.Fatalf("expected stalled 499 turn, got %+v", stalledTurn)
		}
		mgr.mu.RLock()
		pool := mgr.pool
		mgr.mu.RUnlock()
		pool.mu.Lock()
		_, stillInPool := pool.workers[stalledTurn.WorkerID]
		pool.mu.Unlock()
		if stillInPool {
			t.Fatalf("expected stalled pre-token worker %q to be evicted immediately on cancel", stalledTurn.WorkerID)
		}
	}

	// 3. Reused worker whose local JSON-RPC StartTurn hangs MUST evict and respawn in-place on
	// the EXACT SAME account without hopping accounts (even with a peer account and StickySession=false).
	{
		if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{
			ID:            "acc-peer-decoy",
			Label:         "Peer Decoy Account",
			Enabled:       &tr,
			UseDefaultDir: &fl,
		}); err != nil {
			t.Fatalf("upsert acc-peer-decoy: %v", err)
		}
		markFakePiAccountReady(t, mgr, "acc-peer-decoy")

		rawWarm, _ := json.Marshal(map[string]any{
			"model":  "pi-ultra/gemini-4-carbon",
			"stream": true,
			"messages": []map[string]any{
				{"role": "user", "content": "turn1-seed"},
			},
		})
		reqWarm := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(rawWarm))
		reqWarm.Header.Set("Content-Type", "application/json")
		reqWarm.Header.Set("X-Agy-Pi-Account", "acc-zombie")
		reqWarm.Header.Set("X-Session-Id", "sess-rpc-respawn")
		recWarm := httptest.NewRecorder()
		gwHandler.ServeHTTP(recWarm, reqWarm)
		if recWarm.Code != http.StatusOK {
			t.Fatalf("turn1 seed failed: %d %s", recWarm.Code, recWarm.Body.String())
		}
		warmTurn := latestTurnForSession("sess-rpc-respawn")
		if warmTurn == nil || warmTurn.WorkerID == "" {
			t.Fatalf("missing turn1 telemetry")
		}
		wedgedID := warmTurn.WorkerID

		// Arm the existing reused worker to hang on its next local JSON-RPC command (new_session/prompt).
		if err := os.WriteFile(filepath.Join(accDir, "wedge_rpc_handshake_once"), []byte("1"), 0600); err != nil {
			t.Fatalf("write wedge_rpc_handshake_once: %v", err)
		}
		rawInj, _ := json.Marshal(map[string]any{
			"model":  "pi-ultra/gemini-4-carbon",
			"stream": true,
			"messages": []map[string]any{
				{"role": "user", "content": "turn1-seed"},
				{"role": "assistant", "content": "divergent-edited-assistant-history"},
				{"role": "user", "content": "turn2-must-respawn-same-account"},
			},
		})
		reqInj := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(rawInj))
		reqInj.Header.Set("Content-Type", "application/json")
		reqInj.Header.Set("X-Agy-Pi-Account", "acc-zombie")
		reqInj.Header.Set("X-Session-Id", "sess-rpc-respawn")
		recInj := httptest.NewRecorder()
		gwHandler.ServeHTTP(recInj, reqInj)
		if recInj.Code != http.StatusOK || !strings.Contains(recInj.Body.String(), "turn2-must-respawn-same-account") {
			t.Fatalf("expected transparent same-account respawn HTTP 200 on hung local RPC, got %d body=%s", recInj.Code, recInj.Body.String())
		}
		if gotAcc := recInj.Header().Get("X-Agy-Pi-Account"); gotAcc != "acc-zombie" {
			t.Fatalf("expected respawn to stay pinned to acc-zombie, got %q", gotAcc)
		}
		respawnedTurn := latestTurnForSession("sess-rpc-respawn")
		if respawnedTurn == nil || respawnedTurn.WorkerID == wedgedID || respawnedTurn.AccountID != "acc-zombie" {
			t.Fatalf("expected fresh respawned worker on acc-zombie != %q, got %+v", wedgedID, respawnedTurn)
		}
	}

	// 4. Slow-prefill parked_resume (> piPreStreamPeekMaxWait) MUST unconditionally flush `: ping\n\n`
	// keepalive on time AND keep the exact same warm workerId without any false-positive respawn!
	{
		toolsDef := []map[string]any{{
			"type": "function",
			"function": map[string]any{
				"name":        "lookup_chapter",
				"description": "Lookup chapter",
				"parameters":  map[string]any{"type": "object", "properties": map[string]any{"key": map[string]any{"type": "string"}}},
			},
		}}
		rawT1, _ := json.Marshal(map[string]any{
			"model":  "pi-ultra/gemini-4-carbon",
			"stream": false,
			"tools":  toolsDef,
			"messages": []map[string]any{
				{"role": "user", "content": "TRIGGER_TOOL"},
			},
		})
		reqT1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(rawT1))
		reqT1.Header.Set("Content-Type", "application/json")
		reqT1.Header.Set("X-Agy-Pi-Account", "acc-zombie")
		reqT1.Header.Set("X-Session-Id", "sess-slow-parked-keepalive")
		recT1 := httptest.NewRecorder()
		gwHandler.ServeHTTP(recT1, reqT1)
		if recT1.Code != http.StatusOK || !strings.Contains(recT1.Body.String(), "call_fake_park_1") {
			t.Fatalf("tool park turn1 failed: %d %s", recT1.Code, recT1.Body.String())
		}
		parkedTurn1 := latestTurnForSession("sess-slow-parked-keepalive")
		if parkedTurn1 == nil || parkedTurn1.WorkerID == "" {
			t.Fatalf("missing parked turn1 telemetry")
		}
		warmParkedID := parkedTurn1.WorkerID

		if err := os.WriteFile(filepath.Join(accDir, "slow_prefill_parked_once"), []byte("1"), 0600); err != nil {
			t.Fatalf("write slow_prefill_parked_once: %v", err)
		}
		rawT2, _ := json.Marshal(map[string]any{
			"model":  "pi-ultra/gemini-4-carbon",
			"stream": true,
			"tools":  toolsDef,
			"messages": []map[string]any{
				{"role": "user", "content": "TRIGGER_TOOL"},
				{
					"role": "assistant",
					"tool_calls": []map[string]any{{
						"id":   "call_fake_park_1",
						"type": "function",
						"function": map[string]any{
							"name":      "lookup_chapter",
							"arguments": `{"key":"alpha"}`,
						},
					}},
				},
				{
					"role":         "tool",
					"tool_call_id": "call_fake_park_1",
					"content":      "CHAPTER_OK_SLOW_PREFILL",
				},
			},
		})
		reqT2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(rawT2))
		reqT2.Header.Set("Content-Type", "application/json")
		reqT2.Header.Set("X-Agy-Pi-Account", "acc-zombie")
		reqT2.Header.Set("X-Session-Id", "sess-slow-parked-keepalive")
		recT2 := httptest.NewRecorder()
		gwHandler.ServeHTTP(recT2, reqT2)
		bodyT2 := recT2.Body.String()
		if recT2.Code != http.StatusOK || !strings.Contains(bodyT2, ": ping\n\n") || !strings.Contains(bodyT2, "RESUMED:CHAPTER_OK_SLOW_PREFILL") {
			t.Fatalf("expected slow-prefill parked_resume to emit SSE keepalive and finish on same worker, got %d body=%s", recT2.Code, bodyT2)
		}
		parkedTurn2 := latestTurnForSession("sess-slow-parked-keepalive")
		if parkedTurn2 == nil || parkedTurn2.WorkerID != warmParkedID {
			t.Fatalf("expected slow-prefill parked_resume to preserve warm workerId %q (no false-positive respawn), got %+v", warmParkedID, parkedTurn2)
		}
	}
}

func TestPiUltraV295OpenAIParseMidSystemAndTrailingUserParkedResume(t *testing.T) {
	sel, ok := ResolvePiUltraModel("pi-ultra/gemini-4-carbon")
	if !ok {
		t.Fatalf("failed to resolve model")
	}

	// 1. OpenAI Chat: leading system stays in SystemPrompt; mid-conversation system/developer
	// folds into adjacent user/toolResult or pendingSys without mutating SystemPrompt;
	// trailing pure-text user after tool preserves TrailingToolResults.
	{
		body := map[string]any{
			"messages": []any{
				map[string]any{"role": "system", "content": "STATIC_SYS_PREFIX"},
				map[string]any{"role": "user", "content": "first question"},
				map[string]any{"role": "system", "content": "MID_HOOK_AFTER_USER"},
				map[string]any{
					"role": "assistant",
					"tool_calls": []any{
						map[string]any{
							"id":   "tc_chat_1",
							"type": "function",
							"function": map[string]any{
								"name":      "read_doc",
								"arguments": `{"id":"1"}`,
							},
						},
					},
				},
				map[string]any{"role": "developer", "content": "DEV_BETWEEN_ASST_AND_TOOL"},
				map[string]any{"role": "tool", "tool_call_id": "tc_chat_1", "content": "TOOL_BODY"},
				map[string]any{"role": "system", "content": "HOOK_AFTER_TOOL"},
				map[string]any{"role": "user", "content": "<system-reminder>FOLLOW_UP_NOTE</system-reminder>"},
				map[string]any{"role": "system", "content": "TRAILING_SYS_AFTER_USER"},
			},
		}
		req := &piNormalizedRequest{Selection: sel}
		parseOpenAIChatForPi(body, req)
		if req.SystemPrompt != "STATIC_SYS_PREFIX" {
			t.Fatalf("expected static SystemPrompt unaffected by mid-convo system/developer, got %q", req.SystemPrompt)
		}
		if len(req.TrailingToolResults) != 1 || req.TrailingToolResults[0].ToolCallID != "tc_chat_1" {
			t.Fatalf("expected preserved TrailingToolResults, got %+v", req.TrailingToolResults)
		}
		trTxt := req.TrailingToolResults[0].Text
		for _, want := range []string{"TOOL_BODY", "DEV_BETWEEN_ASST_AND_TOOL", "HOOK_AFTER_TOOL", "FOLLOW_UP_NOTE", "TRAILING_SYS_AFTER_USER"} {
			if !strings.Contains(trTxt, want) {
				t.Fatalf("expected TrailingToolResults[0].Text to contain %q, got %q", want, trTxt)
			}
		}
		if !strings.Contains(req.LastUserText, "FOLLOW_UP_NOTE") || !strings.Contains(req.LastUserText, "TRAILING_SYS_AFTER_USER") {
			t.Fatalf("expected LastUserText to carry trailing note + trailing system, got %q", req.LastUserText)
		}
		// Ensure PiMessages[toolResult] was NOT mutated with the user note (no aliasing).
		var foundToolMsg map[string]any
		for _, m := range req.PiMessages {
			if m["role"] == "toolResult" {
				foundToolMsg = m
				break
			}
		}
		if foundToolMsg == nil {
			t.Fatalf("missing toolResult in PiMessages")
		}
		toolRaw, _ := json.Marshal(foundToolMsg["content"])
		if strings.Contains(string(toolRaw), "FOLLOW_UP_NOTE") {
			t.Fatalf("toolResult in PiMessages must not alias trailing user note: %s", string(toolRaw))
		}
	}

	// 2. OpenAI Chat edge cases: all-system, trailing assistant->system, tool->image user clears TrailingToolResults.
	{
		reqAllSys := &piNormalizedRequest{Selection: sel}
		parseOpenAIChatForPi(map[string]any{
			"messages": []any{
				map[string]any{"role": "system", "content": "ONLY_SYS"},
			},
		}, reqAllSys)
		if len(reqAllSys.PiMessages) != 1 || reqAllSys.LastUserText != "ONLY_SYS" {
			t.Fatalf("all-system chat failed: msgs=%d last=%q", len(reqAllSys.PiMessages), reqAllSys.LastUserText)
		}

		reqTailSys := &piNormalizedRequest{Selection: sel}
		parseOpenAIChatForPi(map[string]any{
			"messages": []any{
				map[string]any{"role": "user", "content": "hi"},
				map[string]any{"role": "assistant", "content": "hello"},
				map[string]any{"role": "developer", "content": "CONTINUE_NOW"},
			},
		}, reqTailSys)
		if reqTailSys.SystemPrompt != "" || reqTailSys.LastUserText != "CONTINUE_NOW" || len(reqTailSys.PiMessages) != 3 {
			t.Fatalf("assistant->developer tail failed: sys=%q last=%q msgs=%d", reqTailSys.SystemPrompt, reqTailSys.LastUserText, len(reqTailSys.PiMessages))
		}

		reqImg := &piNormalizedRequest{Selection: sel}
		b64 := base64.StdEncoding.EncodeToString([]byte("fakepng"))
		parseOpenAIChatForPi(map[string]any{
			"messages": []any{
				map[string]any{"role": "user", "content": "check"},
				map[string]any{
					"role": "assistant",
					"tool_calls": []any{
						map[string]any{"id": "tc_img", "type": "function", "function": map[string]any{"name": "shot", "arguments": `{}`}},
					},
				},
				map[string]any{"role": "tool", "tool_call_id": "tc_img", "content": "ok"},
				map[string]any{
					"role": "user",
					"content": []any{
						map[string]any{"type": "text", "text": "see image"},
						map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + b64}},
					},
				},
			},
		}, reqImg)
		if len(reqImg.TrailingToolResults) != 0 {
			t.Fatalf("expected image user after tool to clear TrailingToolResults, got %+v", reqImg.TrailingToolResults)
		}
	}

	// 3. OpenAI Responses: mid-conversation developer, empty item_reference, and trailing user note preserve parked_resume.
	{
		body := map[string]any{
			"instructions": "RESP_TOP_SYS",
			"input": []any{
				map[string]any{"role": "developer", "content": "RESP_LEAD_DEV"},
				map[string]any{"role": "user", "content": "start"},
				map[string]any{"type": "function_call", "call_id": "fc_resp_1", "name": "lookup", "arguments": `{"k":"v"}`},
				map[string]any{"role": "developer", "content": "RESP_DEV_BEFORE_OUT"},
				map[string]any{"type": "function_call_output", "call_id": "fc_resp_1", "output": "RESP_TOOL_OUT"},
				map[string]any{"type": "item_reference", "id": "rs_empty_meta"},
				map[string]any{"role": "user", "content": "RESP_USER_REMINDER"},
			},
		}
		req := &piNormalizedRequest{Selection: sel}
		parseOpenAIResponsesForPi(body, req)
		if req.SystemPrompt != "RESP_TOP_SYS\n\nRESP_LEAD_DEV" {
			t.Fatalf("expected leading instructions+developer only in SystemPrompt, got %q", req.SystemPrompt)
		}
		if len(req.TrailingToolResults) != 1 || req.TrailingToolResults[0].ToolCallID != "fc_resp_1" {
			t.Fatalf("expected Responses TrailingToolResults preserved, got %+v", req.TrailingToolResults)
		}
		trTxt := req.TrailingToolResults[0].Text
		if !strings.Contains(trTxt, "RESP_TOOL_OUT") || !strings.Contains(trTxt, "RESP_DEV_BEFORE_OUT") || !strings.Contains(trTxt, "RESP_USER_REMINDER") {
			t.Fatalf("unexpected Responses folded tool text: %q", trTxt)
		}
	}

	// 4. End-to-end parked_resume hit on OpenAI Chat when trailing user reminder follows tool result,
	// followed by warm_reuse anchor consistency on the next user turn.
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()
	tr, fl := true, false
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "acc-park-chat", Enabled: &tr, UseDefaultDir: &fl}); err != nil {
		t.Fatalf("upsert acc-park-chat: %v", err)
	}
	markFakePiAccountReady(t, mgr, "acc-park-chat")

	toolsDef := []map[string]any{{
		"type": "function",
		"function": map[string]any{
			"name":        "lookup_note",
			"description": "Lookup note",
			"parameters":  map[string]any{"type": "object", "properties": map[string]any{"key": map[string]any{"type": "string"}}},
		},
	}}
	raw1, _ := json.Marshal(map[string]any{
		"model":    "pi-ultra/gemini-4-carbon",
		"stream":   false,
		"tools":    toolsDef,
		"messages": []map[string]any{{"role": "user", "content": "TRIGGER_TOOL"}},
	})
	req1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(raw1))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("X-Agy-Pi-Account", "acc-park-chat")
	req1.Header.Set("X-Session-Id", "sess-chat-trailing-user")
	rec1 := httptest.NewRecorder()
	gwHandler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK || !strings.Contains(rec1.Body.String(), "call_fake_park_1") {
		t.Fatalf("turn1 failed: %d %s", rec1.Code, rec1.Body.String())
	}

	raw2, _ := json.Marshal(map[string]any{
		"model":  "pi-ultra/gemini-4-carbon",
		"stream": false,
		"tools":  toolsDef,
		"messages": []map[string]any{
			{"role": "user", "content": "TRIGGER_TOOL"},
			{
				"role": "assistant",
				"tool_calls": []map[string]any{{
					"id":   "call_fake_park_1",
					"type": "function",
					"function": map[string]any{
						"name":      "lookup_note",
						"arguments": `{"key":"alpha"}`,
					},
				}},
			},
			{"role": "tool", "tool_call_id": "call_fake_park_1", "content": "PARKED_TOOL_VAL"},
			{"role": "user", "content": "TRAILING_REMINDER_TEXT"},
		},
	})
	req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(raw2))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Agy-Pi-Account", "acc-park-chat")
	req2.Header.Set("X-Session-Id", "sess-chat-trailing-user")
	rec2 := httptest.NewRecorder()
	gwHandler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "RESUMED:PARKED_TOOL_VAL") || !strings.Contains(rec2.Body.String(), "TRAILING_REMINDER_TEXT") {
		t.Fatalf("expected parked_resume with folded trailing user note, got %d body=%s", rec2.Code, rec2.Body.String())
	}
}

func TestPiUltraV295AntiCorrelationAndPi1120Auth(t *testing.T) {
	gs, mgr, _ := setupIsolatedPiUltraTestEnv(t)
	gwHandler := gs.GatewayOnlyHandler()
	tr, fl := true, false
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "default", Enabled: &fl}); err != nil {
		t.Fatalf("disable default: %v", err)
	}
	accA, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "acc-a", Enabled: &tr, UseDefaultDir: &fl})
	if err != nil {
		t.Fatalf("upsert acc-a: %v", err)
	}
	if _, err := mgr.UpsertAccountEx(PiUltraAccountUpsertInput{ID: "acc-b", Enabled: &tr, UseDefaultDir: &fl}); err != nil {
		t.Fatalf("upsert acc-b: %v", err)
	}
	markFakePiAccountReady(t, mgr, "acc-a")
	markFakePiAccountReady(t, mgr, "acc-b")

	// 1. body.user="closure-retry-*" MUST NOT hijack SessionKey away from deriveFallbackPiSessionKey.
	reqDummy := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", nil)
	if sid := extractPiSessionKey(reqDummy, map[string]any{"user": "closure-retry-abc123"}); sid != "" {
		t.Fatalf("expected closure-retry-* user field to be ignored for session key, got %q", sid)
	}

	// 2. TouchStickyKey keeps parked_resume sessions alive in stickyLRU.
	mgr.TouchStickyKey("scope1", "sess-touch-1", "acc-a", "pi-ultra/gemini-4-carbon")
	mgr.stickyMu.Lock()
	node, hit := mgr.stickyLRU.getFresh("scope1\x00sess-touch-1", time.Now(), piUltraStickyTTL)
	mgr.stickyMu.Unlock()
	if !hit || node == nil || node.accountID != "acc-a" {
		t.Fatalf("expected TouchStickyKey to pin sess-touch-1 -> acc-a, hit=%v node=%+v", hit, node)
	}
	if piUltraStickyTTL < 6*time.Hour {
		t.Fatalf("expected piUltraStickyTTL >= 6h, got %v", piUltraStickyTTL)
	}

	// 3. Multi-turn established conversation hitting 503 high demand MUST NOT failover across
	// accounts or clear sticky binding, and subsequent retry stays on acc-a despite 30s 503 cooldown.
	rawSeed, _ := json.Marshal(map[string]any{
		"model":  "pi-ultra/gemini-4-neon",
		"stream": false,
		"messages": []map[string]any{
			{"role": "user", "content": "turn 1 on acc-a"},
		},
	})
	rSeed := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(rawSeed))
	rSeed.Header.Set("Content-Type", "application/json")
	rSeed.Header.Set("X-Session-Id", "sess-no-503-hop")
	wSeed := httptest.NewRecorder()
	gwHandler.ServeHTTP(wSeed, rSeed)
	if wSeed.Code != http.StatusOK {
		t.Fatalf("seed turn failed: %d %s", wSeed.Code, wSeed.Body.String())
	}
	pinnedAcc := wSeed.Header().Get("X-Agy-Pi-Account")
	if pinnedAcc == "" {
		t.Fatalf("missing X-Agy-Pi-Account on seed turn")
	}
	pinnedDir := accA.AgentDir
	if pinnedAcc != "acc-a" {
		mgr.mu.RLock()
		pinnedDir = mgr.accounts[pinnedAcc].AgentDir
		mgr.mu.RUnlock()
	}

	// Arm 503 high demand on pinnedAcc and send an established multi-turn request (3 messages).
	fail503Path := filepath.Join(pinnedDir, "fail_503")
	if err := os.WriteFile(fail503Path, []byte("1"), 0600); err != nil {
		t.Fatalf("write fail_503: %v", err)
	}
	rawMulti, _ := json.Marshal(map[string]any{
		"model":  "pi-ultra/gemini-4-neon",
		"stream": false,
		"messages": []map[string]any{
			{"role": "user", "content": "turn 1 on acc-a"},
			{"role": "assistant", "content": "reply 1"},
			{"role": "user", "content": "turn 2 must not hop accounts on 503"},
		},
	})
	r503 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(rawMulti))
	r503.Header.Set("Content-Type", "application/json")
	r503.Header.Set("X-Session-Id", "sess-no-503-hop")
	w503 := httptest.NewRecorder()
	gwHandler.ServeHTTP(w503, r503)
	if w503.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected established multi-turn 503 to NOT failover across accounts, got %d acc=%s body=%s", w503.Code, w503.Header().Get("X-Agy-Pi-Account"), w503.Body.String())
	}
	if gotAcc := w503.Header().Get("X-Agy-Pi-Account"); gotAcc != pinnedAcc {
		t.Fatalf("expected 503 to report pinned account %q, got %q", pinnedAcc, gotAcc)
	}

	// Remove transient 503 and retry immediately (while 30s upstream_overloaded_503 cooldown is still active):
	// established session MUST stay pinned to pinnedAcc instead of hopping to the peer!
	_ = os.Remove(fail503Path)
	rRetry := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(rawMulti))
	rRetry.Header.Set("Content-Type", "application/json")
	rRetry.Header.Set("X-Session-Id", "sess-no-503-hop")
	wRetry := httptest.NewRecorder()
	gwHandler.ServeHTTP(wRetry, rRetry)
	if wRetry.Code != http.StatusOK || wRetry.Header().Get("X-Agy-Pi-Account") != pinnedAcc {
		t.Fatalf("expected immediate retry of established session to stay pinned to %q (200 OK), got %d acc=%q body=%s", pinnedAcc, wRetry.Code, wRetry.Header().Get("X-Agy-Pi-Account"), wRetry.Body.String())
	}

	// 4. pi 1.12.0 auth-expired wording classification ("Please sign in again", "Use /login", "No API key found for").
	for _, msg := range []string{
		"403 Caller lacks scope. Please sign in again.",
		"No API key found for google-ai-ultra.\n\nUse /login to log into a provider.",
		"No credentials for provider: google-ai-ultra",
	} {
		markFakePiAccountReady(t, mgr, "acc-b")
		status, errType, _, noRetry := mgr.RecordFailure("acc-b", "", msg)
		if status != http.StatusUnauthorized || errType != "authentication_error" || !noRetry {
			t.Fatalf("RecordFailure(%q) = (%d, %q, noRetry=%v), want (401, authentication_error, true)", msg, status, errType, noRetry)
		}
		mgr.mu.RLock()
		authSt := mgr.accounts["acc-b"].AuthStatus
		mgr.mu.RUnlock()
		if authSt != "invalid" {
			t.Fatalf("expected acc-b AuthStatus=invalid after %q, got %q", msg, authSt)
		}
	}
}
