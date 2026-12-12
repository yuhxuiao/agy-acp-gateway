package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agy-acp-gateway-go/internal/acp"
	gwcfg "agy-acp-gateway-go/internal/config"
)

// --- A1 (#1828): Parked MCP tool_result image visibility via ACP ImageContentBlock ---

func TestV2321A1ParkedToolResultImageDeliveredViaACP(t *testing.T) {
	evLog := filepath.Join(t.TempDir(), "parked_img_events.log")
	logMu.Lock()
	origTmpLog := TmpLogFile
	TmpLogFile = evLog
	logMu.Unlock()
	t.Cleanup(func() {
		logMu.Lock()
		TmpLogFile = origTmpLog
		logMu.Unlock()
	})

	baseURL, cleanup := startTestGateway(t)
	defer cleanup()

	tools := []map[string]any{{
		"name":         "Bash",
		"description":  "Execute bash",
		"input_schema": map[string]any{"type": "object", "properties": map[string]any{"command": map[string]any{"type": "string"}}},
	}}
	sid := "v2321-a1-parked-img"

	post := func(msgs []map[string]any) (int, map[string]any, string) {
		body, _ := json.Marshal(map[string]any{
			"model":      "gemini-3.8-flash",
			"max_tokens": 128,
			"stream":     false,
			"tools":      tools,
			"system":     "Primary working directory: /tmp",
			"messages":   msgs,
		})
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/messages", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-claude-code-session-id", sid)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("HTTP POST failed: %v", err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		var decoded map[string]any
		_ = json.Unmarshal(raw, &decoded)
		return resp.StatusCode, decoded, string(raw)
	}

	// Turn 1: triggers parked MCP tool call.
	turn1Msgs := []map[string]any{
		{"role": "user", "content": "[FAKE_TOOL_CALL_IMAGE_VERIFY] take a screenshot"},
	}
	code1, d1, raw1 := post(turn1Msgs)
	if code1 != http.StatusOK {
		t.Fatalf("turn 1 failed: %d %s", code1, raw1)
	}
	if stopReason, _ := d1["stop_reason"].(string); stopReason != "tool_use" {
		t.Fatalf("turn 1 expected stop_reason=tool_use, got %q (%s)", stopReason, raw1)
	}
	var toolUseID string
	var toolUseBlock map[string]any
	if content, ok := d1["content"].([]any); ok {
		for _, item := range content {
			if bm, ok := item.(map[string]any); ok && bm["type"] == "tool_use" {
				toolUseID, _ = bm["id"].(string)
				toolUseBlock = bm
				break
			}
		}
	}
	if toolUseID == "" {
		t.Fatalf("turn 1 missing tool_use id: %s", raw1)
	}

	// Turn 2a: invalid image inside parked tool_result must fail fast with 400 without corrupting parked state.
	badTurn2Msgs := []map[string]any{
		turn1Msgs[0],
		{"role": "assistant", "content": []any{toolUseBlock}},
		{
			"role": "user",
			"content": []map[string]any{{
				"type":        "tool_result",
				"tool_use_id": toolUseID,
				"content": []map[string]any{
					{"type": "text", "text": "screenshot captured"},
					{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": "not-valid-png-data!!!"}},
				},
			}},
		},
	}
	badCode, _, badRaw := post(badTurn2Msgs)
	if badCode != http.StatusBadRequest {
		t.Fatalf("invalid image in parked tool_result expected 400, got %d: %s", badCode, badRaw)
	}

	// Turn 2b: valid PNG inside parked tool_result must deliver native ACP ImageContentBlock.
	validPNG := validTestPNGBase64()
	turn2Msgs := []map[string]any{
		turn1Msgs[0],
		{"role": "assistant", "content": []any{toolUseBlock}},
		{
			"role": "user",
			"content": []map[string]any{{
				"type":        "tool_result",
				"tool_use_id": toolUseID,
				"content": []map[string]any{
					{"type": "text", "text": "screenshot captured [FAKE_TOOL_CALL_IMAGE_VERIFY]"},
					{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": validPNG}},
				},
			}},
		},
	}
	code2, d2, raw2 := post(turn2Msgs)
	if code2 != http.StatusOK {
		t.Fatalf("turn 2 failed: %d %s", code2, raw2)
	}
	if strings.Contains(raw2, "MCP_IMAGE_OFFLOADED_BUG") {
		t.Fatalf("image was routed through MCP tools/call instead of ACP ImageContentBlock: %s", raw2)
	}
	if !strings.Contains(raw2, "ACP_PROMPT_IMAGES=1") || !strings.Contains(raw2, "mimes=image/png") {
		t.Fatalf("expected model to receive 1 PNG via ACP ImageContentBlock, got: %s", raw2)
	}

	// Turn 3: follow-up turn on the same session must succeed cleanly (no lingering parked/canceled state).
	asst2Text := ""
	if content, ok := d2["content"].([]any); ok && len(content) > 0 {
		if bm, ok := content[0].(map[string]any); ok {
			asst2Text, _ = bm["text"].(string)
		}
	}
	turn3Msgs := append(append([]map[string]any(nil), turn2Msgs...),
		map[string]any{"role": "assistant", "content": asst2Text},
		map[string]any{"role": "user", "content": "follow-up after image tool result"},
	)
	code3, _, raw3 := post(turn3Msgs)
	if code3 != http.StatusOK || !strings.Contains(raw3, "FAKE_OK") {
		t.Fatalf("turn 3 follow-up failed: %d %s", code3, raw3)
	}
	_, sessionID, ok := strings.Cut(asst2Text, "sid=")
	if !ok || strings.TrimSpace(sessionID) == "" {
		t.Fatalf("missing ACP session ID in image response: %s", raw2)
	}
	msgs := append(turn3Msgs, map[string]any{"role": "assistant", "content": "FAKE_OK"})
	for i := 0; i < 4; i++ {
		msgs = append(msgs, map[string]any{"role": "user", "content": "[FAKE_TOOL_CALL_IMAGE_VERIFY] [FAKE_REPEAT_IMAGE_READ] take the same screenshot"})
		code, call, raw := post(msgs)
		if code != http.StatusOK || call["stop_reason"] != "tool_use" {
			t.Fatalf("repeat %d did not park a tool: %d %s", i, code, raw)
		}
		var toolBlock map[string]any
		for _, item := range call["content"].([]any) {
			if block, ok := item.(map[string]any); ok && block["type"] == "tool_use" {
				toolBlock = block
				break
			}
		}
		if toolBlock == nil {
			t.Fatal("missing repeated tool call")
		}
		payload := []map[string]any{
			{"type": "text", "text": "screenshot captured"},
			{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": validPNG}},
		}
		want := "MCP_IMAGE_REFERENCE_OK sid=" + sessionID
		if i == 1 {
			payload[0]["text"] = "screenshot captured [FAKE_TOOL_CALL_IMAGE_VERIFY]"
			payload[1]["source"] = map[string]any{"type": "base64", "media_type": "image/jpeg", "data": validTestJPEGBase64()}
			want = "ACP_PROMPT_IMAGES=1 mimes=image/jpeg sid=" + sessionID
		}
		if i == 3 {
			payload = payload[:1]
			want = "MCP_NO_IMAGE_RETURNED"
		}
		msgs = append(msgs, map[string]any{"role": "assistant", "content": []any{toolBlock}},
			map[string]any{"role": "user", "content": []map[string]any{{"type": "tool_result", "tool_use_id": toolBlock["id"], "content": payload}}})
		code, result, raw := post(msgs)
		if code != http.StatusOK || result["stop_reason"] != "end_turn" || !strings.Contains(raw, want) {
			t.Fatalf("repeat %d did not resume as expected: want %q, got %d %s", i, want, code, raw)
		}
		msgs = append(msgs, map[string]any{"role": "assistant", "content": result["content"]})
	}

	evBytes, err := os.ReadFile(evLog)
	if err != nil {
		t.Fatalf("failed reading event log: %v", err)
	}
	evText := string(evBytes)
	for _, wantEv := range []string{
		"[PARKED_IMAGE_HANDOFF]",
		"[PARKED_IMAGE_REFERENCE_REUSE]",
		`"toolCallCount":1`,
		`"imageCount":1`,
	} {
		if !strings.Contains(evText, wantEv) {
			t.Fatalf("expected %q in event log, got:\n%s", wantEv, evText)
		}
	}
}

// --- A2 (#1091/#1794): Transient mid-session 401 retry & account scheduler grace cooldown ---

func TestV2321A2TransientMidSession401RetryAndPermanentAuthNoRetry(t *testing.T) {
	// Unit classification checks
	transientCases := []error{
		&acpRPCError{Raw: `{"code":401,"message":"UNAUTHENTICATED: access token expired"}`},
		errors.New("UNAUTHENTICATED (code 401): Request had invalid authentication credentials"),
		&SoftError{StatusCode: http.StatusUnauthorized, ErrorType: "authentication_error", Message: "401 Unauthorized"},
	}
	for _, err := range transientCases {
		if !isTransientMidSessionAuthErr(err) {
			t.Fatalf("expected transient mid-session auth error: %v", err)
		}
		if isNonTransientOrFatalUpstreamErr(err) {
			t.Fatalf("expected transient 401 to NOT be marked fatal/non-transient: %v", err)
		}
	}
	permanentCases := []error{
		&acpRPCError{Raw: `{"code":401,"message":"invalid_grant: Token has been expired or revoked."}`},
		errors.New("UNAUTHENTICATED: token revoked"),
		errors.New("401 Unauthorized: login required"),
		errors.New("401 Unauthorized: please log in again"),
		errors.New("Authentication required"),
		errors.New("401 invalid_api_key"),
		errors.New("You do not have a valid license (#3501)"),
		errors.New("PERMISSION_DENIED (code 403): VALIDATION_REQUIRED: Verify your account"),
		errors.New("PERMISSION_DENIED (code 403): forbidden"),
	}
	for _, err := range permanentCases {
		if isTransientMidSessionAuthErr(err) {
			t.Fatalf("permanent auth/permission error must NOT be treated as transient: %v", err)
		}
		if !isNonTransientOrFatalUpstreamErr(err) {
			t.Fatalf("permanent auth/permission error must be marked non-transient/fatal: %v", err)
		}
	}

	// End-to-end fakeacp tests with fast retry backoff.
	origBackoff := transientAuthRetryBackoff
	transientAuthRetryBackoff = 15 * time.Millisecond
	t.Cleanup(func() { transientAuthRetryBackoff = origBackoff })

	baseURL, cleanup := startTestGateway(t)
	defer cleanup()

	post := func(prompt, sid string) (int, string) {
		body, _ := json.Marshal(map[string]any{
			"model":      "gemini-3.8-flash",
			"max_tokens": 64,
			"stream":     false,
			"messages":   []map[string]any{{"role": "user", "content": prompt}},
		})
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/messages", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-claude-code-session-id", sid)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}

	// 1. Transient RPC 401 once -> succeeds on the single short retry.
	code, out := post("[FAKE_RPC_401_ONCE:a2rpc] hello", "v2321-a2-rpc-401")
	if code != http.StatusOK || !strings.Contains(out, "FAKE_OK") {
		t.Fatalf("transient RPC 401 should recover on 1 short retry, got %d: %s", code, out)
	}

	// 2. Transient inline ⚠ UNAUTHENTICATED (code 401) notice once -> succeeds on 1 short retry.
	codeN, outN := post("[FAKE_NOTICE_401_ONCE:a2notice] hello", "v2321-a2-notice-401")
	if codeN != http.StatusOK || !strings.Contains(outN, "FAKE_OK") {
		t.Fatalf("transient notice 401 should recover on 1 short retry, got %d: %s", codeN, outN)
	}

	// 3. Permanent auth failure (invalid_grant: token revoked) -> must NOT retry and returns error.
	t0 := time.Now()
	codeP, outP := post("[FAKE_RPC_401_PERM] hello", "v2321-a2-perm-401")
	if codeP == http.StatusOK {
		t.Fatalf("permanent auth error unexpectedly succeeded: %s", outP)
	}
	if !strings.Contains(strings.ToLower(outP), "invalid_grant") {
		t.Fatalf("permanent auth error lost detail: %d %s", codeP, outP)
	}
	if time.Since(t0) > 2*time.Second {
		t.Fatalf("permanent auth error took unexpectedly long (%v)", time.Since(t0))
	}
}

func TestV2321A2AccountSchedulerTransient401GraceAndEscalation(t *testing.T) {
	am := setupV2318FiveAccountPool(t, false)
	origHook := transientAuthReprobeHook
	origGap := transientAuthReprobeMinGap
	var reprobeMu sync.Mutex
	reprobed := make(chan string, 4)
	reprobeCount := 0
	transientAuthReprobeMinGap = 0
	transientAuthReprobeHook = func(accountID string) {
		reprobeMu.Lock()
		reprobeCount++
		reprobeMu.Unlock()
		select {
		case reprobed <- accountID:
		default:
		}
	}
	t.Cleanup(func() {
		transientAuthReprobeHook = origHook
		transientAuthReprobeMinGap = origGap
	})

	acc, ok := am.GetAccount("u2")
	if !ok {
		t.Fatal("missing u2 account in test pool")
	}

	// 1. First transient 401 on healthy account -> 30s grace cooldown (NOT 30m) + async /usage re-probe.
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "UNAUTHENTICATED (code 401): access token expired")
	hv := am.BuildAccountHealthView(acc, true, 0, time.Now())
	if hv.State != "auth_error" {
		t.Fatalf("expected state=auth_error during grace window, got %+v", hv)
	}
	if hv.CooldownSec <= 0 || hv.CooldownSec > 60 {
		t.Fatalf("first transient 401 expected ~30s grace cooldown, got %ds (%+v)", hv.CooldownSec, hv)
	}
	select {
	case gotID := <-reprobed:
		if gotID != "u2" {
			t.Fatalf("expected async reprobe for u2, got %q", gotID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected async /usage re-probe hook to be triggered on first transient 401")
	}

	// 2. Successful /usage clears grace cooldown back to healthy.
	am.ClearQuotaSyncAuthError("u2")
	if hv2 := am.BuildAccountHealthView(acc, true, 0, time.Now()); hv2.State != "healthy" {
		t.Fatalf("expected ClearQuotaSyncAuthError to clear grace cooldown, got %+v", hv2)
	}

	// Reset consecutiveFails via a 2xx so next test starts clean.
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusOK, "", "", "")

	// 3. First transient 401 followed by a second consecutive transient 401 escalates to 30m lockout.
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "401 Unauthorized")
	hvGrace := am.BuildAccountHealthView(acc, true, 0, time.Now())
	if hvGrace.CooldownSec > 60 {
		t.Fatalf("expected 30s grace on first hit, got %ds", hvGrace.CooldownSec)
	}
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "401 Unauthorized")
	hvEsc := am.BuildAccountHealthView(acc, true, 0, time.Now())
	if hvEsc.CooldownSec < 1500 {
		t.Fatalf("expected consecutive 401 to escalate to 30m (~1800s), got %ds", hvEsc.CooldownSec)
	}

	// 4. Failed /usage re-probe escalates a grace-window account to 30m immediately.
	am.ClearAccountCooldown("u2")
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "UNAUTHENTICATED")
	am.RecordQuotaSyncOutcome("u2", "exit status 1: UNAUTHENTICATED token expired")
	hvProbeFail := am.BuildAccountHealthView(acc, true, 0, time.Now())
	if hvProbeFail.CooldownSec < 1500 {
		t.Fatalf("expected failed /usage re-probe to escalate to 30m, got %ds", hvProbeFail.CooldownSec)
	}

	// 5. Explicit permanent auth errors immediately lock out for 30m on first hit.
	for _, permMsg := range []string{
		"invalid_grant: Token has been expired or revoked",
		"OAuth token revoked",
		"not logged in, login required",
		"You do not have a valid license (#3501)",
	} {
		am.ClearAccountCooldown("u2")
		am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", permMsg)
		hvPerm := am.BuildAccountHealthView(acc, true, 0, time.Now())
		if hvPerm.State != "auth_error" || hvPerm.CooldownSec < 1500 {
			t.Fatalf("permanent auth error %q expected immediate 30m lockout, got state=%q sec=%d", permMsg, hvPerm.State, hvPerm.CooldownSec)
		}
	}
}

// --- A3: VALIDATION_REQUIRED / "Verify your account" first-class account state ---

func TestV2321A3VerificationURLValidationAndExtraction(t *testing.T) {
	validCases := []struct {
		raw  string
		want string
	}{
		{
			raw:  "PERMISSION_DENIED: VALIDATION_REQUIRED. Verify your account at https://accounts.google.com/signin/continue?continue=https://antigravity.google/verify).",
			want: "https://accounts.google.com/signin/continue?continue=https://antigravity.google/verify",
		},
		{
			raw:  "Visit https://google.com/verify/account, then retry!",
			want: "https://google.com/verify/account",
		},
		{
			// Skips support.google.com and extracts the real accounts.google.com verification URL.
			raw:  "See https://support.google.com/accounts/answer/12345 or verify at https://accounts.google.com/AccountChooser?flowName=verify;",
			want: "https://accounts.google.com/AccountChooser?flowName=verify",
		},
	}
	for _, tc := range validCases {
		if got := acp.ExtractVerificationURL(tc.raw); got != tc.want {
			t.Errorf("ExtractVerificationURL(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}

	rejectCases := []string{
		"http://accounts.google.com/verify",                                   // non-https
		"https://support.google.com/accounts/answer/40039",                    // excluded support.google.com
		"https://support.google.com./accounts/answer/40039",                   // trailing dot support.google.com
		"https://evilgoogle.com/verify",                                       // lookalike domain
		"https://google.com.evil.com/verify",                                  // suffix spoof
		"https://user:pass@accounts.google.com/verify",                        // userinfo credentials
		"https://accounts.google.com/verify?access_token=ya29.secretvalue123", // secret query param
		"https://accounts.google.com/verify?api_key=AIzaSecretKey123",         // api_key param
		"https://accounts.google.com/verify?token=secret123",                  // token param
		"https://accounts.google.com/verify?pad=" + strings.Repeat("a", 520),  // > 512 chars
	}
	for _, raw := range rejectCases {
		if got := acp.ExtractVerificationURL(raw); got != "" {
			t.Errorf("ExtractVerificationURL(%q) = %q, want empty", raw, got)
		}
	}
}

func TestV2321A3VerificationRequiredStateLifecycleAndFederation(t *testing.T) {
	verifyURL := "https://accounts.google.com/signin/continue?sarp=1&scc=1&continue=https://antigravity.google/verify"
	rawErr := "PERMISSION_DENIED (code 403): VALIDATION_REQUIRED: Verify your account to continue: " + verifyURL + "."

	// 1. SoftError & classifyUpstreamError & child/stream/healthcheck classifiers.
	se := DetectAntigravitySoftError("⚠ " + rawErr)
	if se == nil || se.ErrorType != "verification_required" {
		t.Fatalf("DetectAntigravitySoftError failed: %+v", se)
	}
	sc, et, retryAfter, msg := classifyUpstreamError(errors.New(rawErr))
	if sc != http.StatusServiceUnavailable || et != "verification_required" || retryAfter || !strings.Contains(msg, verifyURL) {
		t.Fatalf("classifyUpstreamError got (%d, %q, %v, %q)", sc, et, retryAfter, msg)
	}
	if shouldRetryChildPreStreamFailure(http.StatusForbidden, "permission_denied", rawErr) {
		t.Fatal("shouldRetryChildPreStreamFailure must return false for VALIDATION_REQUIRED (never replay across sibling accounts)")
	}
	if ok, st, ot, om := classifyStructuredStreamError("permission_denied", "PERMISSION_DENIED", rawErr, 403); !ok || ot != "verification_required" || st != http.StatusServiceUnavailable || !strings.Contains(om, verifyURL) {
		t.Fatalf("classifyStructuredStreamError failed: (%v, %d, %q, %q)", ok, st, ot, om)
	}
	hcCode, hcType, hcMsg := classifyHealthCheckFailure(rawErr, "exit status 1", "", nil)
	if hcCode != http.StatusServiceUnavailable || hcType != "verification_required" || !strings.Contains(hcMsg, verifyURL) {
		t.Fatalf("classifyHealthCheckFailure failed: (%d, %q, %q)", hcCode, hcType, hcMsg)
	}

	// 2. AccountManager state machine, JSON contract, hard-block & pool failover.
	am := setupV2318FiveAccountPool(t, false)
	accU1, _ := am.GetAccount("u1")
	am.RecordAccountOutcome("u1", "gemini-4-neon", http.StatusForbidden, "permission_denied", "", rawErr)

	hv := am.BuildAccountHealthView(accU1, true, 0, time.Now())
	if hv.State != "verification_required" || !hv.VerificationRequired || hv.VerificationURL != verifyURL || hv.VerificationReason == "" || hv.CooldownReason != hv.VerificationReason {
		t.Fatalf("unexpected AccountHealthView: %+v", hv)
	}
	rawJSON, err := json.Marshal(hv)
	if err != nil {
		t.Fatal(err)
	}
	var jsonMap map[string]any
	if err := json.Unmarshal(rawJSON, &jsonMap); err != nil {
		t.Fatal(err)
	}
	if jsonMap["state"] != "verification_required" || jsonMap["verificationRequired"] != true ||
		jsonMap["verificationUrl"] != verifyURL || jsonMap["verificationReason"] != hv.VerificationReason ||
		jsonMap["cooldownReason"] != hv.VerificationReason {
		t.Fatalf("JSON contract mismatch: %s", string(rawJSON))
	}

	blocked, bState, _, _ := am.isAccountHardBlocked("u1", time.Now())
	if !blocked || bState != "verification_required" {
		t.Fatalf("expected u1 hard-blocked as verification_required, got blocked=%v state=%q", blocked, bState)
	}

	// Pool failover must skip verification_required account and pick a healthy sibling.
	reqFailover := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/messages", nil)
	picked, _, denyErr, _, _ := am.ResolveTargetAccountWithHints(reqFailover, "gemini-4-neon", "", false)
	if denyErr != nil {
		t.Fatalf("ResolveTargetAccountWithHints failed: %v", denyErr)
	}
	if picked.ID == "u1" {
		t.Fatalf("expected pool scheduler to fail over away from verification_required u1, picked %q", picked.ID)
	}

	// 3. Persistence & sticky checks:
	// 3a-3c. 2xx, RecordQuotaSyncOutcome(""), and ClearQuotaSyncAuthError MUST NOT silently auto-clear persistent verification_required;
	// only explicit ClearAccountCooldown or successful manual health_check clears it.
	am.RecordAccountOutcome("u1", "gemini-4-neon", http.StatusOK, "", "", "")
	if hvStill2xx := am.BuildAccountHealthView(accU1, true, 0, time.Now()); hvStill2xx.State != "verification_required" || !hvStill2xx.VerificationRequired {
		t.Fatalf("expected 2xx NOT to auto-clear persistent verification_required, got %+v", hvStill2xx)
	}
	am.RecordQuotaSyncOutcome("u1", "exit status 1: "+rawErr)
	if hvQ := am.BuildAccountHealthView(accU1, true, 0, time.Now()); hvQ.State != "verification_required" || hvQ.VerificationURL != verifyURL {
		t.Fatalf("expected /usage VALIDATION_REQUIRED to set verification_required + URL, got %+v", hvQ)
	}
	am.RecordQuotaSyncOutcome("u1", "")
	am.ClearQuotaSyncAuthError("u1")
	if hvQStill := am.BuildAccountHealthView(accU1, true, 0, time.Now()); hvQStill.State != "verification_required" || !hvQStill.VerificationRequired {
		t.Fatalf("expected automatic /usage sync NOT to auto-clear persistent verification_required, got %+v", hvQStill)
	}

	// 3d. Clear via ClearAccountCooldown
	am.RecordAccountOutcome("u1", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", rawErr)
	am.ClearAccountCooldown("u1")
	if hvCd := am.BuildAccountHealthView(accU1, true, 0, time.Now()); hvCd.State != "healthy" || hvCd.VerificationRequired {
		t.Fatalf("expected ClearAccountCooldown to clear verification_required, got %+v", hvCd)
	}

	// 3e. Manual health_check re-probes /usage: if /usage still reports VALIDATION_REQUIRED, keep verification_required!
	am.RecordAccountOutcome("u1", "gemini-4-neon", http.StatusServiceUnavailable, "verification_required", "", rawErr)
	origProbeHook := healthCheckUsageProbeHook
	t.Cleanup(func() { healthCheckUsageProbeHook = origProbeHook })
	healthCheckUsageProbeHook = func(acc AccountProfile) string {
		return rawErr
	}
	if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: "u1", Action: "health_check"}); err == nil {
		t.Fatal("expected health_check to fail when /usage still reports VALIDATION_REQUIRED")
	}
	if hvStill := am.BuildAccountHealthView(accU1, true, 0, time.Now()); hvStill.State != "verification_required" || !hvStill.VerificationRequired {
		t.Fatalf("expected failed health_check to retain verification_required, got %+v", hvStill)
	}
	// Once /usage succeeds, health_check clears verification_required cleanly.
	healthCheckUsageProbeHook = func(acc AccountProfile) string { return "" }
	if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: "u1", Action: "health_check"}); err != nil {
		t.Fatalf("health_check failed after recovery: %v", err)
	}
	if hvHC := am.BuildAccountHealthView(accU1, true, 0, time.Now()); hvHC.State != "healthy" || hvHC.VerificationRequired {
		t.Fatalf("expected health_check success to clear verification_required, got %+v", hvHC)
	}
	healthCheckUsageProbeHook = origProbeHook

	// 3f. Secret fragment URLs rejected by ExtractVerificationURL, and ClearQuotaSyncAuthError resets consecutiveFails.
	if got := acp.ExtractVerificationURL("https://accounts.google.com/verify#access_token=secret123"); got != "" {
		t.Fatalf("expected fragment secret URL to be rejected, got %q", got)
	}
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "UNAUTHENTICATED (code 401)")
	am.ClearQuotaSyncAuthError("u2")
	am.RecordAccountOutcome("u2", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "UNAUTHENTICATED (code 401)")
	if hvGrace := am.BuildAccountHealthView(AccountProfile{ID: "u2", Enabled: true}, true, 0, time.Now()); hvGrace.CooldownSec > 60 {
		t.Fatalf("expected transient 401 after ClearQuotaSyncAuthError to get 30s grace (not 30m), got cooldownSec=%d", hvGrace.CooldownSec)
	}

	// 4. Dashboard /usage error path preserves full verification URL (>200 chars) and populates primary state.
	longVerifyURL := "https://accounts.google.com/v3/signin/challenge/pwd?TL=" + strings.Repeat("x", 180) + "&continue=https://antigravity.google/verify"
	scriptDir := t.TempDir()
	mockBin := filepath.Join(scriptDir, "mock-agy-verify.sh")
	script := fmt.Sprintf("#!/bin/sh\necho 'PERMISSION_DENIED (code 403): VALIDATION_REQUIRED: Please verify your account to continue at %s' >&2\nexit 1\n", longVerifyURL)
	if err := os.WriteFile(mockBin, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	snap := fetchOfficialQuotaDoWith(mockBin, os.Environ())
	if !strings.Contains(snap.Error, longVerifyURL) {
		t.Fatalf("expected /usage QuotaSnapshot.Error to preserve full >200-char verification URL, got: %q", snap.Error)
	}
	if hvPrim := am.BuildAccountHealthView(accU1, true, 0, time.Now()); hvPrim.State != "verification_required" || hvPrim.VerificationURL != longVerifyURL {
		t.Fatalf("expected primary health view to capture full verification URL from /usage, got %+v", hvPrim)
	}

	// 5. Federated dashboard preserves verificationRequired/verificationUrl/verificationReason for peer instances.
	peerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"now":     time.Now().UTC().Format(time.RFC3339),
			"gateway": map[string]any{"instanceId": "ext-peer", "instanceLabel": "External Peer", "engineAlive": true},
			"health": AccountHealthView{
				State:                "verification_required",
				VerificationRequired: true,
				VerificationURL:      verifyURL,
				VerificationReason:   "VALIDATION_REQUIRED: Verify your account",
				CooldownReason:       "VALIDATION_REQUIRED: Verify your account",
			},
			"quota":   QuotaSnapshot{Status: "error", Error: rawErr, Groups: []QuotaGroup{}},
			"windows": map[string]WindowAggregate{},
		})
	}))
	defer peerSrv.Close()

	t.Setenv("AGY_DASHBOARD_PEERS", fmt.Sprintf("ext-peer|External Peer|%s", peerSrv.URL))
	initConfig()
	resetPeerDashboardCacheForTest()
	gw := NewGatewayServer()
	t.Cleanup(gw.Close)
	fed := BuildFederatedDashboardPayload(gw, false)
	insts, _ := fed["instances"].([]map[string]any)
	foundExt := false
	foundU1 := false
	for _, inst := range insts {
		id, _ := inst["id"].(string)
		hvAny, ok := inst["health"].(AccountHealthView)
		if !ok {
			continue
		}
		if id == "u1" {
			foundU1 = true
			if hvAny.State != "verification_required" || !hvAny.VerificationRequired || hvAny.VerificationURL != longVerifyURL {
				t.Fatalf("federated primary u1 health lost verification fields: %+v", hvAny)
			}
		}
		if id == "ext-peer" {
			foundExt = true
			if hvAny.State != "verification_required" || !hvAny.VerificationRequired || hvAny.VerificationURL != verifyURL {
				t.Fatalf("federated external peer health lost verification fields: %+v", hvAny)
			}
		}
	}
	if !foundU1 || !foundExt {
		t.Fatalf("expected both u1 (found=%v) and ext-peer (found=%v) in federated instances", foundU1, foundExt)
	}

	// 6. Managed child peer returning VALIDATION_REQUIRED via /usage syncs into master AccountHealthView.
	childSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"now":     time.Now().UTC().Format(time.RFC3339),
			"gateway": map[string]any{"instanceId": "u2", "instanceLabel": "Ultra 2", "engineAlive": true},
			"quota":   QuotaSnapshot{Status: "error", Error: rawErr, LastErrorAt: time.Now().UTC().Format(time.RFC3339), Groups: []QuotaGroup{}},
			"windows": map[string]WindowAggregate{},
		})
	}))
	defer childSrv.Close()
	t.Setenv("AGY_DASHBOARD_PEERS", fmt.Sprintf("u2|Ultra 2|%s", childSrv.URL))
	initConfig()
	resetPeerDashboardCacheForTest()
	fedChild := BuildFederatedDashboardPayload(gw, false)
	insts2, _ := fedChild["instances"].([]map[string]any)
	foundU2 := false
	for _, inst := range insts2 {
		if id, _ := inst["id"].(string); id == "u2" {
			foundU2 = true
			hvAny, ok := inst["health"].(AccountHealthView)
			if !ok || hvAny.State != "verification_required" || !hvAny.VerificationRequired || hvAny.VerificationURL != verifyURL {
				t.Fatalf("federated managed child u2 health lost verification fields: ok=%v hv=%+v", ok, hvAny)
			}
		}
	}
	if !foundU2 {
		t.Fatal("expected managed child u2 in federated instances")
	}
}

// --- A4 (#1825): Isolated app-data-dir for ws-imagegen & /usage / /credits / models ---

func TestV2321A4IsolatedAppDataDirAndCLIFlags(t *testing.T) {
	tmpGem := t.TempDir()
	origHome := PureApiHome
	PureApiHome = tmpGem
	t.Cleanup(func() {
		PureApiHome = origHome
		resetCreditsTierCacheForTest()
	})

	mainApp := filepath.Join(tmpGem, DefaultAppDataDirName)
	if err := os.MkdirAll(filepath.Join(mainApp, "conversations"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(mainApp, "plugin_data"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(mainApp, "cache"), 0700); err != nil {
		t.Fatal(err)
	}
	// Create dummy files (fake test placeholders only, never real secrets).
	for _, rel := range []string{
		"antigravity-oauth-token",
		"installation_id",
		"settings.json",
		filepath.Join("cache", "antigravity-keyring-unavailable"),
		filepath.Join("conversations", "huge-001.db"),
		filepath.Join("plugin_data", "state.json"),
	} {
		if err := os.WriteFile(filepath.Join(mainApp, rel), []byte("stub"), 0600); err != nil {
			t.Fatal(err)
		}
	}

	EnsurePureApiHome()

	for _, sub := range []string{ImageGenAppDataDirName, UsageAppDataDirName} {
		isoDir := filepath.Join(tmpGem, sub)
		// Required auth/identity files MUST be symlinks to mainApp.
		for _, rel := range []string{
			"antigravity-oauth-token",
			"installation_id",
			"settings.json",
			filepath.Join("cache", "antigravity-keyring-unavailable"),
		} {
			dst := filepath.Join(isoDir, rel)
			fi, err := os.Lstat(dst)
			if err != nil {
				t.Fatalf("%s missing %s: %v", sub, rel, err)
			}
			if fi.Mode()&os.ModeSymlink == 0 {
				t.Fatalf("%s/%s expected symlink, got mode %v", sub, rel, fi.Mode())
			}
			target, err := os.Readlink(dst)
			if err != nil || target != filepath.Join(mainApp, rel) {
				t.Fatalf("%s/%s symlink target = %q (err=%v), want %q", sub, rel, target, err, filepath.Join(mainApp, rel))
			}
		}
		// Onboarding file MUST be a local regular file (not symlinked to mainApp).
		onbFi, err := os.Lstat(filepath.Join(isoDir, "cache", "onboarding.json"))
		if err != nil || onbFi.Mode()&os.ModeSymlink != 0 {
			t.Fatalf("%s cache/onboarding.json expected local file, got fi=%v err=%v", sub, onbFi, err)
		}
		// conversations/ and plugin_data/ MUST NEVER be symlinked/shared!
		for _, forbidden := range []string{"conversations", "plugin_data"} {
			if _, err := os.Lstat(filepath.Join(isoDir, forbidden)); !os.IsNotExist(err) {
				t.Fatalf("%s must NOT share %s with ws-bridge (err=%v)", sub, forbidden, err)
			}
		}
	}

	// Dangling symlink + materialized regular oauth token file repair + concurrency safety test.
	brokenLink := filepath.Join(tmpGem, UsageAppDataDirName, "antigravity-oauth-token")
	_ = os.Remove(brokenLink)
	if err := os.Symlink(filepath.Join(tmpGem, "does-not-exist"), brokenLink); err != nil {
		t.Fatal(err)
	}
	ensureIsolatedAppDataDir(tmpGem, UsageAppDataDirName)
	repaired, err := os.Readlink(brokenLink)
	if err != nil || repaired != filepath.Join(mainApp, "antigravity-oauth-token") {
		t.Fatalf("expected dangling symlink to be repaired, got %q (err=%v)", repaired, err)
	}
	// If agy materialized a stale regular copy of antigravity-oauth-token, ensureIsolatedAppDataDir must re-link it!
	_ = os.Remove(brokenLink)
	if err := os.WriteFile(brokenLink, []byte("stale-copy"), 0600); err != nil {
		t.Fatal(err)
	}
	var concWg sync.WaitGroup
	for i := 0; i < 8; i++ {
		concWg.Add(1)
		go func() {
			defer concWg.Done()
			ensureIsolatedAppDataDir(tmpGem, UsageAppDataDirName)
		}()
	}
	concWg.Wait()
	if fi, lerr := os.Lstat(brokenLink); lerr != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected materialized regular antigravity-oauth-token to be atomically re-linked, got fi=%v err=%v", fi, lerr)
	}

	// Verify /usage and /credits CLI invocation passes underscored --gemini_dir & --app_data_dir AFTER -p /usage / /credits.
	argsFile := filepath.Join(t.TempDir(), "captured-args.txt")
	mockBin := filepath.Join(t.TempDir(), "mock-agy-usage.sh")
	script := fmt.Sprintf(`#!/bin/sh
echo "$@" >> %q
if [ "$2" = "/credits" ]; then
  echo '{"status":"SUCCESS","command":{"name":"credits","data":{"plan_name":"Google AI Ultra"}}}'
  exit 0
fi
echo '{"command":{"data":{"description":"ok","groups":[{"name":"Gemini Models","buckets":[{"id":"b1","name":"5h","window":"5h","remaining_fraction":0.8,"reset_time":"2099-01-01T00:00:00Z"}]}]}}}'
`, argsFile)
	if err := os.WriteFile(mockBin, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	waitQuotaRefreshIdle(t)
	snap := fetchOfficialQuotaDoWith(mockBin, os.Environ())
	if snap.Status != "ok" {
		t.Fatalf("mock /usage failed: %+v", snap)
	}
	capturedBytes, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	captured := string(capturedBytes)
	wantSuffix := fmt.Sprintf("--gemini_dir %s --app_data_dir %s", tmpGem, UsageAppDataDirName)
	if !strings.Contains(captured, "-p /usage --output-format json "+wantSuffix) {
		t.Fatalf("/usage did not pass isolated app_data_dir flags: %q", captured)
	}
	if !strings.Contains(captured, "-p /credits --output-format json "+wantSuffix) {
		t.Fatalf("/credits did not pass isolated app_data_dir flags: %q", captured)
	}

	// Verify /usage, /credits, and models NEVER pass --disable-telemetry (only `agy acp` supports it).
	if strings.Contains(captured, "--disable-telemetry") {
		t.Fatalf("/usage or /credits must not pass --disable-telemetry to root agy CLI: %q", captured)
	}
	// Verify accountModelsCmdArgs puts --gemini_dir & --app_data_dir BEFORE `models` without --disable-telemetry.
	am := NewAccountManager()
	am.mu.Lock()
	am.accounts = []AccountProfile{{ID: "primary", Primary: true, Enabled: true}}
	am.mu.Unlock()
	modelArgs := am.accountModelsCmdArgs("primary")
	wantModelArgs := []string{"--gemini_dir", tmpGem, "--app_data_dir", UsageAppDataDirName, "models"}
	if strings.Join(modelArgs, "|") != strings.Join(wantModelArgs, "|") {
		t.Fatalf("accountModelsCmdArgs = %v, want %v", modelArgs, wantModelArgs)
	}

	// Verify ws-imagegen uses dedicated ImageGenAppDataDirName on its auxiliary SharedAcpEngine.
	eng := newAuxiliaryAcpEngine(ImageGenAgentName)
	if eng.appDataDir != ImageGenAppDataDirName {
		t.Fatalf("ws-imagegen engine appDataDir = %q, want %q", eng.appDataDir, ImageGenAppDataDirName)
	}
	mainEng := newSharedAcpEngine()
	if mainEng.appDataDir != DefaultAppDataDirName {
		t.Fatalf("ws-bridge engine appDataDir = %q, want %q", mainEng.appDataDir, DefaultAppDataDirName)
	}
	// Ensure gwcfg import is exercised cleanly.
	_ = gwcfg.Current()
}

// --- A5 (#1898): ws-bridge customization isolation ---

func TestV2321A5BridgeCustomizationIsolation(t *testing.T) {
	tmpGem := t.TempDir()
	origHome := PureApiHome
	PureApiHome = tmpGem
	t.Cleanup(func() { PureApiHome = origHome })

	EnsurePureApiHome()

	for _, name := range []string{McpBridgeName, LegacyMcpBridgeName, ImageGenAgentName} {
		mdPath := filepath.Join(tmpGem, "config", "plugins", name, "agents", name+".md")
		raw, err := os.ReadFile(mdPath)
		if err != nil {
			t.Fatalf("failed to read %s: %v", mdPath, err)
		}
		text := string(raw)
		if !strings.Contains(text, "excludeDefaultComponents: true") {
			t.Errorf("%s missing excludeDefaultComponents: true", name)
		}
		if !strings.Contains(text, "inheritCustomizations: false") {
			t.Errorf("%s missing inheritCustomizations: false", name)
		}
	}
}

// --- Carbon v2.4.3 Hardening: IMG-01..IMG-05 Parked Tool-Result Image Handoff & Lifecycle ---

type v243ParkedImageMockEngine struct {
	mu             sync.Mutex
	gen            uint64
	nextSeq        int
	listeners      map[string]acp.SessionListener
	promptsBySid   map[string][]map[string]any
	promptTexts    map[string]string
	failResume     map[string]error
	failSetCfg     map[string]error
	failPromptOnce map[string]error
	onPrompt       func(sid string, blocks []map[string]any) (string, error)
}

func newV243ParkedImageMockEngine() *v243ParkedImageMockEngine {
	return &v243ParkedImageMockEngine{
		gen:            1,
		listeners:      make(map[string]acp.SessionListener),
		promptsBySid:   make(map[string][]map[string]any),
		promptTexts:    make(map[string]string),
		failResume:     make(map[string]error),
		failSetCfg:     make(map[string]error),
		failPromptOnce: make(map[string]error),
	}
}

func (e *v243ParkedImageMockEngine) EnsureStarted() error { return nil }
func (e *v243ParkedImageMockEngine) StopEngine()          {}
func (e *v243ParkedImageMockEngine) IsAlive() bool        { return true }
func (e *v243ParkedImageMockEngine) IsBooting() bool      { return false }
func (e *v243ParkedImageMockEngine) CurrentGen() uint64   { return e.gen }
func (e *v243ParkedImageMockEngine) Capabilities() acp.Capabilities {
	return acp.Capabilities{Resume: true, Load: true, McpHTTP: true}
}
func (e *v243ParkedImageMockEngine) RegisterListener(sid string, l acp.SessionListener) {
	e.mu.Lock()
	e.listeners[sid] = l
	gen := e.gen
	e.mu.Unlock()
	if l != nil {
		l.SetEngineGen(gen)
	}
}
func (e *v243ParkedImageMockEngine) UnregisterSession(sid string) {
	e.mu.Lock()
	delete(e.listeners, sid)
	e.mu.Unlock()
}
func (e *v243ParkedImageMockEngine) CloseSession(sid string) error {
	e.mu.Lock()
	delete(e.listeners, sid)
	e.mu.Unlock()
	return nil
}
func (e *v243ParkedImageMockEngine) CancelSession(string)               {}
func (e *v243ParkedImageMockEngine) EnqueueControlReply(map[string]any) {}
func (e *v243ParkedImageMockEngine) BinaryInfo() map[string]any         { return map[string]any{} }

func extractPromptBlocksForV243Test(raw any) ([]map[string]any, string) {
	var out []map[string]any
	switch v := raw.(type) {
	case []map[string]any:
		out = append(out, v...)
	case []any:
		for _, item := range v {
			if m, ok := item.(map[string]any); ok {
				out = append(out, m)
			}
		}
	}
	var sb strings.Builder
	for _, b := range out {
		if txt, _ := b["text"].(string); txt != "" {
			sb.WriteString(txt)
			sb.WriteByte('\n')
		} else if resMap, ok := b["resource"].(map[string]any); ok {
			if rtxt, _ := resMap["text"].(string); rtxt != "" {
				sb.WriteString(rtxt)
				sb.WriteByte('\n')
			}
		}
	}
	return out, sb.String()
}

func (e *v243ParkedImageMockEngine) RPC(method string, params any, _ time.Duration) (json.RawMessage, error) {
	p, _ := params.(map[string]any)
	sid, _ := p["sessionId"].(string)
	e.mu.Lock()
	switch method {
	case "session/new":
		e.nextSeq++
		newSid := fmt.Sprintf("00000000-0000-4000-8000-%012d", 243000+e.nextSeq)
		e.mu.Unlock()
		return json.Marshal(map[string]any{"sessionId": newSid})
	case "session/resume", "session/load":
		if err := e.failResume[sid]; err != nil {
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
			delete(e.failPromptOnce, sid)
			e.mu.Unlock()
			return nil, err
		}
		blocks, flat := extractPromptBlocksForV243Test(p["prompt"])
		e.promptsBySid[sid] = blocks
		e.promptTexts[sid] = flat
		l := e.listeners[sid]
		cb := e.onPrompt
		e.mu.Unlock()

		replyText := "OK:" + sid
		if cb != nil {
			var err error
			replyText, err = cb(sid, blocks)
			if err != nil {
				return nil, err
			}
		}
		if l != nil && replyText != "" {
			l.HandleSessionUpdate(map[string]any{
				"sessionUpdate": "agent_message_chunk",
				"content":       map[string]any{"type": "text", "text": replyText},
			})
		}
		return json.Marshal(map[string]any{"stopReason": "end_turn"})
	default:
		e.mu.Unlock()
		return json.Marshal(map[string]any{})
	}
}

func (e *v243ParkedImageMockEngine) RPCWithSplitActivity(ctx context.Context, method string, params any, maxDuration time.Duration, _ *atomic.Int64, _ time.Time, _ func() promptIdlePhase) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return e.RPC(method, params, maxDuration)
}

func v243TestToolsCatalog() []ToolDef {
	return []ToolDef{
		{
			Name:        "Bash",
			Description: "Run shell command",
			McpName:     "ws_Bash_111122223333",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{"command": map[string]any{"type": "string"}}},
		},
		{
			Name:        "Read",
			Description: "Read file",
			McpName:     "ws_Read_444455556666",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{"file_path": map[string]any{"type": "string"}}},
		},
	}
}

func seedV243HotParkedSession(s *AcpProjectSession, eng *v243ParkedImageMockEngine, sid, tier string, tools []ToolDef, priorMsgs []map[string]any, calls []ToolCallItem) {
	eng.RegisterListener(sid, s)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.SessionID = sid
	s.ModelID = "gemini-4-carbon"
	s.ThoughtLevel = tier
	s.SessionAgentMode = s.activeEngineAgentMode()
	s.PromptInFlight = true
	s.MessageCount = len(priorMsgs)
	s.lastTurnAssistant = len(priorMsgs) > 0 && priorMsgs[len(priorMsgs)-1]["role"] == "assistant"
	s.HistoryFingerprint = computeFirstUserFingerprint(priorMsgs)
	s.InitialToolsCatalog = append([]ToolDef(nil), tools...)
	s.ToolsCatalog = append([]ToolDef(nil), tools...)
	s.DeclaredMcpTools = make(map[string]bool, len(tools))
	s.McpToHostMap = make(map[string]string, len(tools))
	for _, td := range tools {
		s.DeclaredMcpTools[td.Name] = true
		s.McpToHostMap[td.McpName] = td.Name
	}
	s.ToolFingerprint = toolCatalogFingerprint(tools)
	s.ParkedCalls = make(map[string]*ParkedMcpCall, len(calls))
	s.LastDeliveredCallIDs = make([]string, 0, len(calls))
	for idx, c := range calls {
		s.ParkedCalls[c.ID] = &ParkedMcpCall{
			Call:       c,
			SessionID:  sid,
			ResultChan: make(chan map[string]any, 1),
			Delivered:  true,
			PlannerIdx: idx,
			ParkedAt:   time.Now(),
		}
		s.LastDeliveredCallIDs = append(s.LastDeliveredCallIDs, c.ID)
	}
	s.syncPhaseLocked()
}

// (a) IMG-01: tool_choice (none + restricted) & singleflight fields preserved across parked_image_handoff.
func TestV243IMG01ToolChoiceAndSingleflightPreservedAcrossParkedImageHandoff(t *testing.T) {
	tmp := t.TempDir()
	tools := v243TestToolsCatalog()
	selCarbon := ResolveRequestedModel("gemini-4-carbon", nil)
	validPNG := validTestPNGBase64()

	// 1. tool_choice={"type":"none"} + activeTurnReqFp / activeReqCancel / coalesceHandoff preserved mid-RunTurn.
	eng := newV243ParkedImageMockEngine()
	s := NewAcpProjectSession("conv:v243-img01-none", tmp, "Primary working directory: "+tmp)
	s.Engine = eng
	s.Store = &StateStore{}

	priorMsgs := []map[string]any{
		{"role": "user", "content": "capture screen"},
		{"role": "assistant", "content": []any{map[string]any{"type": "tool_use", "id": "tc_1", "name": "Bash", "input": map[string]any{"command": "grim"}}}},
	}
	seedV243HotParkedSession(s, eng, "sid-img01-none", "high", tools, priorMsgs, []ToolCallItem{
		{ID: "tc_1", Name: "Bash", Input: map[string]any{"command": "grim"}},
	})
	cancelCalled := false
	s.mu.Lock()
	s.activeTurnReqFp = "reqfp-img01-singleflight"
	s.activeReqCancel = func() { cancelCalled = true }
	s.coalesceHandoff = true
	s.mu.Unlock()

	checkedDuringPrompt := false
	eng.onPrompt = func(sid string, blocks []map[string]any) (string, error) {
		checkedDuringPrompt = true
		allow, reason := s.authorizeToolCallPermission(map[string]any{
			"toolCallId": "tc_probe_none",
			"serverName": McpBridgeName,
			"toolName":   "ws_Bash_111122223333",
			"name":       "mcp_ws-bridge_ws_Bash_111122223333",
		})
		if allow || reason != "tool_choice_none" {
			t.Errorf("expected tool_choice=none enforced after parked_image_handoff, got allow=%v reason=%q", allow, reason)
		}
		s.mu.Lock()
		gotMode := s.activeTurnToolChoice.Mode
		gotFp := s.activeTurnReqFp
		hasCancel := s.activeReqCancel != nil
		gotCoalesce := s.coalesceHandoff
		s.mu.Unlock()
		if gotMode != "none" {
			t.Errorf("activeTurnToolChoice.Mode = %q, want \"none\"", gotMode)
		}
		if gotFp != "reqfp-img01-singleflight" || !hasCancel || !gotCoalesce {
			t.Errorf("singleflight state wiped during mid-RunTurn hibernate: fp=%q hasCancel=%v coalesce=%v", gotFp, hasCancel, gotCoalesce)
		}
		return "IMG01_NONE_OK", nil
	}

	turnMsgs := append(append([]map[string]any(nil), priorMsgs...), map[string]any{
		"role": "user",
		"content": []map[string]any{{
			"type":        "tool_result",
			"tool_use_id": "tc_1",
			"content": []map[string]any{
				{"type": "text", "text": "captured"},
				{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": validPNG}},
			},
		}},
	})
	ctxNone := withTurnDirective(context.Background(), TurnPromptDirective{
		ToolChoice: TurnToolChoice{Mode: "none"},
	})
	res, err := s.RunTurn(ctxNone, turnMsgs, tools, "high", nil, &selCarbon)
	if err != nil || !checkedDuringPrompt || !strings.Contains(res.Text, "IMG01_NONE_OK") {
		t.Fatalf("IMG-01 RunTurn failed: checked=%v err=%v res=%+v", checkedDuringPrompt, err, res)
	}
	if cancelCalled {
		t.Fatal("activeReqCancel should not have been invoked")
	}
	// Post-RunTurn (!s.IsBusy): HibernateWorker (as called by finishOneShotCompaction) MUST clear singleflight fields.
	if !s.HibernateWorker("oneshot_compaction_summary", true) {
		t.Fatal("expected post-RunTurn HibernateWorker to succeed")
	}
	s.mu.Lock()
	if s.activeTurnReqFp != "" || s.activeReqCancel != nil || s.coalesceHandoff || s.activeTurnToolChoice.Mode != "" {
		t.Fatalf("post-RunTurn HibernateWorker (!IsBusy) failed to clear fields: fp=%q cancel=%v coalesce=%v tc=%+v",
			s.activeTurnReqFp, s.activeReqCancel != nil, s.coalesceHandoff, s.activeTurnToolChoice)
	}
	s.mu.Unlock()

	// 2. Restricted tool_choice (Read allowed, Bash blocked) + keepResumeState==false fallback for imageHandoffMeta.
	engUtil := newV243ParkedImageMockEngine()
	sUtil := NewAcpProjectSession("util:v243-img01-restricted", tmp, "Primary working directory: "+tmp)
	sUtil.Engine = engUtil
	sUtil.Store = &StateStore{}
	seedV243HotParkedSession(sUtil, engUtil, "sid-img01-util", "high", tools, priorMsgs, []ToolCallItem{
		{ID: "tc_1", Name: "Bash", Input: map[string]any{"command": "xwd-capture-fallback"}},
	})
	engUtil.onPrompt = func(sid string, blocks []map[string]any) (string, error) {
		allowBash, whyBash := sUtil.authorizeToolCallPermission(map[string]any{
			"toolCallId": "tc_probe_bash",
			"serverName": McpBridgeName,
			"toolName":   "ws_Bash_111122223333",
			"name":       "mcp_ws-bridge_ws_Bash_111122223333",
		})
		allowRead, whyRead := sUtil.authorizeToolCallPermission(map[string]any{
			"toolCallId": "tc_probe_read",
			"serverName": McpBridgeName,
			"toolName":   "ws_Read_444455556666",
			"name":       "mcp_ws-bridge_ws_Read_444455556666",
		})
		if allowBash || whyBash != "tool_choice_restricted" {
			t.Errorf("expected Bash blocked by restricted tool_choice, got allow=%v why=%q", allowBash, whyBash)
		}
		if !allowRead || whyRead != "ws_bridge_mcp_tool" {
			t.Errorf("expected Read allowed by restricted tool_choice, got allow=%v why=%q", allowRead, whyRead)
		}
		return "IMG01_RESTRICTED_OK", nil
	}
	ctxRestricted := withTurnDirective(context.Background(), TurnPromptDirective{
		ToolChoice: TurnToolChoice{
			Mode:           "any",
			Allowed:        map[string]bool{"Read": true},
			AllowedOrdered: []string{"Read"},
		},
	})
	resUtil, err := sUtil.RunTurn(ctxRestricted, turnMsgs, tools, "high", nil, &selCarbon)
	if err != nil || !strings.Contains(resUtil.Text, "IMG01_RESTRICTED_OK") {
		t.Fatalf("restricted util RunTurn failed: err=%v res=%+v", err, resUtil)
	}
	gotUtilPrompt := engUtil.promptTexts[resUtil.SessionID]
	if !strings.Contains(gotUtilPrompt, "[Tool Result #1 (Bash (xwd-capture-fallback), id=tc_1)]") {
		t.Fatalf("expected pre-hibernate imageHandoffMeta fallback preserved when keepResumeState==false, got:\n%s", gotUtilPrompt)
	}
}

// (b) IMG-02: Notice-only 429 SoftError / FailedNotice during parked_image_handoff does NOT poison parkedImageLabels,
// zero-digest blocks are no-op, and fresh-session high_capacity_fallback uses buildBlocks + updates promptBlocks.
func TestV243IMG02SoftErrorDoesNotPoisonParkedImageLabels(t *testing.T) {
	tmp := t.TempDir()
	tools := v243TestToolsCatalog()
	selCarbon := ResolveRequestedModel("gemini-4-carbon", nil)
	validPNG := validTestPNGBase64()

	eng := newV243ParkedImageMockEngine()
	s := NewAcpProjectSession("conv:v243-img02-softerr", tmp, "Primary working directory: "+tmp)
	s.Engine = eng
	s.Store = &StateStore{}

	priorMsgs := []map[string]any{
		{"role": "user", "content": "take screenshot"},
		{"role": "assistant", "content": []any{map[string]any{"type": "tool_use", "id": "tc_s1", "name": "Bash", "input": map[string]any{"command": "shot"}}}},
	}
	seedV243HotParkedSession(s, eng, "sid-img02-main", "low", tools, priorMsgs, []ToolCallItem{
		{ID: "tc_s1", Name: "Bash", Input: map[string]any{"command": "shot"}},
	})

	// Attempt 1: notice-only 429 SoftError during parked_image_handoff.
	eng.onPrompt = func(sid string, blocks []map[string]any) (string, error) {
		return "⚠ RESOURCE_EXHAUSTED (code 429): Individual quota reached. Resets in 1h.", nil
	}
	turnMsgs := append(append([]map[string]any(nil), priorMsgs...), map[string]any{
		"role": "user",
		"content": []map[string]any{{
			"type":        "tool_result",
			"tool_use_id": "tc_s1",
			"content": []map[string]any{
				{"type": "text", "text": "screenshot"},
				{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": validPNG}},
			},
		}},
	})
	res429, err := s.RunTurn(context.Background(), turnMsgs, tools, "low", nil, &selCarbon)
	if err != nil || DetectAntigravitySoftError(res429.Text) == nil {
		t.Fatalf("expected notice-only 429 TurnResult, got err=%v text=%q", err, res429.Text)
	}
	s.mu.Lock()
	poisonedCnt := len(s.parkedImageLabels)
	poisonedSid := s.parkedImageSessionID
	s.mu.Unlock()
	if poisonedCnt != 0 || poisonedSid != "" {
		t.Fatalf("notice-only 429 poisoned parkedImageLabels: sid=%q count=%d", poisonedSid, poisonedCnt)
	}

	// Verify repeat/retry on the same session does NOT deduplicate away the uncommitted image.
	probeTr := []ToolResultInput{{
		ToolCallID: "tc_s2",
		Content:    "retry screenshot",
		Images:     []map[string]any{{"type": "image", "mimeType": "image/png", "data": validPNG}},
	}}
	if s.referenceDeliveredToolImages("sid-img02-main", probeTr) {
		t.Fatal("referenceDeliveredToolImages falsely matched after notice-only 429 SoftError")
	}

	// Attempt 2: clean parked_image_handoff succeeds -> records label; zero-digest rememberParkedToolImages is a no-op.
	seedV243HotParkedSession(s, eng, "sid-img02-main", "low", tools, priorMsgs, []ToolCallItem{
		{ID: "tc_s1", Name: "Bash", Input: map[string]any{"command": "shot"}},
	})
	eng.onPrompt = func(sid string, blocks []map[string]any) (string, error) {
		return "CLEAN_HANDOFF_OK", nil
	}
	resOK, err := s.RunTurn(context.Background(), turnMsgs, tools, "low", nil, &selCarbon)
	if err != nil || !strings.Contains(resOK.Text, "CLEAN_HANDOFF_OK") {
		t.Fatalf("clean handoff failed: err=%v res=%+v", err, resOK)
	}
	// Calling rememberParkedToolImages with zero valid image digests must NOT overwrite existing labels.
	s.rememberParkedToolImages("sid-img02-main", []map[string]any{{"type": "text", "text": "text only"}})
	if !s.referenceDeliveredToolImages("sid-img02-main", probeTr) {
		t.Fatal("expected referenceDeliveredToolImages to succeed after clean handoff and survive zero-image no-op")
	}

	// Fresh-session high_capacity_fallback during parked_image_handoff:
	// Use util: convKey so msgCnt==0 enters fresh-session high_capacity_fallback (high -> medium),
	// verifying buildBlocks applies Attachment labels + #Seq metadata + records parkedImageLabels under newSid.
	engCap := newV243ParkedImageMockEngine()
	sCap := NewAcpProjectSession("util:v243-img02-cap", tmp, "Primary working directory: "+tmp)
	sCap.Engine = engCap
	sCap.Store = &StateStore{}
	seedV243HotParkedSession(sCap, engCap, "sid-cap-old", "high", tools, priorMsgs, []ToolCallItem{
		{ID: "tc_s1", Name: "Bash", Input: map[string]any{"command": "cap-fallback-shot"}},
	})
	promptAttempt := 0
	engCap.onPrompt = func(sid string, blocks []map[string]any) (string, error) {
		promptAttempt++
		if promptAttempt == 1 {
			return "⚠ RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota).", nil
		}
		return "CAP_FALLBACK_OK:" + sid, nil
	}
	selHighImplicit := ModelSelection{Model: ModelOrDefault("gemini-4-carbon"), Tier: "high", ExplicitTier: false}
	resCap, err := sCap.RunTurn(context.Background(), turnMsgs, tools, "high", nil, &selHighImplicit)
	if err != nil || resCap.Mode != "high_capacity_fallback" || !strings.Contains(resCap.Text, "CAP_FALLBACK_OK:") {
		t.Fatalf("expected fresh-session high_capacity_fallback success, got err=%v mode=%q text=%q", err, resCap.Mode, resCap.Text)
	}
	capPrompt := engCap.promptTexts[resCap.SessionID]
	if !strings.Contains(capPrompt, "Attachment image-") || !strings.Contains(capPrompt, "[Tool Result #1 (Bash (cap-fallback-shot), id=tc_s1)]") {
		t.Fatalf("fresh-session high_capacity_fallback lost Attachment label or #Seq metadata:\n%s", capPrompt)
	}
	sCap.mu.Lock()
	gotCapImgSid := sCap.parkedImageSessionID
	gotCapImgCnt := len(sCap.parkedImageLabels)
	sCap.mu.Unlock()
	if gotCapImgSid != resCap.SessionID || gotCapImgCnt != 1 {
		t.Fatalf("expected parkedImageLabels recorded on newSid=%q (cnt=1), got sid=%q cnt=%d", resCap.SessionID, gotCapImgSid, gotCapImgCnt)
	}
}

// (c) IMG-02 & IMG-03: -32002 hibFallbackRollover & WARM_SESSION_NOT_FOUND_ROLLOVER preserve
// Attachment image-...: labels, #Seq ToolName metadata, and 512 KiB history cap.
func TestV243IMG02And03Rpc32002HibFallbackRolloverPreservesLabelsMetaAnd512KiBCap(t *testing.T) {
	tmp := t.TempDir()
	tools := v243TestToolsCatalog()
	selCarbon := ResolveRequestedModel("gemini-4-carbon", nil)
	validPNG := validTestPNGBase64()
	rpc32002 := &acpRPCError{Raw: `{"code":-32002,"message":"Invalid session identifier"}`}

	// Construct ~640 KiB of conversation history (> 512 KiB imageHandoff cap, < 900 KiB model TranscriptChars).
	bigChunk := strings.Repeat("H", 160*1024)
	priorMsgs := []map[string]any{
		{"role": "user", "content": "turn1 " + bigChunk},
		{"role": "assistant", "content": "ack1 " + bigChunk},
		{"role": "user", "content": "turn2 " + bigChunk},
		{"role": "assistant", "content": "ack2 " + bigChunk},
		{"role": "user", "content": "turn3 run capture"},
		{"role": "assistant", "content": []any{map[string]any{"type": "tool_use", "id": "tc_32002", "name": "Bash", "input": map[string]any{"command": "capture-32002"}}}},
	}
	turnMsgs := append(append([]map[string]any(nil), priorMsgs...), map[string]any{
		"role": "user",
		"content": []map[string]any{{
			"type":        "tool_result",
			"tool_use_id": "tc_32002",
			"content": []map[string]any{
				{"type": "text", "text": "captured window"},
				{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": validPNG}},
			},
		}},
	})

	// 1. session/resume returns -32002 -> HIBERNATED_RESUME_ROLLOVER + hibFallbackRollover.
	eng := newV243ParkedImageMockEngine()
	eng.failResume["sid-dead-hib"] = rpc32002
	s := NewAcpProjectSession("conv:v243-img03-32002", tmp, "Primary working directory: "+tmp)
	s.Engine = eng
	s.Store = &StateStore{}
	seedV243HotParkedSession(s, eng, "sid-dead-hib", "high", tools, priorMsgs, []ToolCallItem{
		{ID: "tc_32002", Name: "Bash", Input: map[string]any{"command": "capture-32002"}},
	})
	// Seed a stale image digest under sid-dead-hib to verify rollover clears it.
	s.rememberParkedToolImages("sid-dead-hib", []map[string]any{{"type": "image", "mimeType": "image/jpeg", "data": "stale-old-session-image"}})

	res, err := s.RunTurn(context.Background(), turnMsgs, tools, "high", nil, &selCarbon)
	if err != nil {
		t.Fatalf("hibFallbackRollover -32002 RunTurn failed: %v", err)
	}
	if res.SessionID == "sid-dead-hib" || res.Mode != "compaction_rollover" {
		t.Fatalf("expected fresh session and compaction_rollover, got sid=%q mode=%q", res.SessionID, res.Mode)
	}
	replayedText := eng.promptTexts[res.SessionID]
	if !strings.Contains(replayedText, "Attachment image-") {
		t.Fatalf("hibFallbackRollover missing Attachment image-...: label:\n%s", replayedText[:min(len(replayedText), 600)])
	}
	if !strings.Contains(replayedText, "[Tool Result #1 (Bash (capture-32002), id=tc_32002)]") {
		t.Fatalf("hibFallbackRollover missing #1 Bash metadata:\n%s", replayedText[max(0, len(replayedText)-800):])
	}
	if len(replayedText) > 550*1024 {
		t.Fatalf("expected 512 KiB history cap enforced on hibFallbackRollover, got %d bytes", len(replayedText))
	}
	hasNativeImage := false
	for _, blk := range eng.promptsBySid[res.SessionID] {
		if blk["type"] == "image" {
			hasNativeImage = true
			break
		}
	}
	if !hasNativeImage {
		t.Fatal("hibFallbackRollover did not attach native image block")
	}
	s.mu.Lock()
	if s.parkedImageSessionID != res.SessionID || len(s.parkedImageLabels) != 1 {
		t.Fatalf("expected stale labels cleared and 1 new label on %q, got sid=%q len=%d", res.SessionID, s.parkedImageSessionID, len(s.parkedImageLabels))
	}
	s.mu.Unlock()

	// 2. session/resume succeeds, then session/prompt returns -32002 -> WARM_SESSION_NOT_FOUND_ROLLOVER.
	engWarm := newV243ParkedImageMockEngine()
	engWarm.failPromptOnce["sid-dead-warm"] = rpc32002
	sWarm := NewAcpProjectSession("conv:v243-img03-warm32002", tmp, "Primary working directory: "+tmp)
	sWarm.Engine = engWarm
	sWarm.Store = &StateStore{}
	seedV243HotParkedSession(sWarm, engWarm, "sid-dead-warm", "high", tools, priorMsgs, []ToolCallItem{
		{ID: "tc_32002", Name: "Bash", Input: map[string]any{"command": "capture-32002"}},
	})
	sWarm.rememberParkedToolImages("sid-dead-warm", []map[string]any{{"type": "image", "mimeType": "image/jpeg", "data": "stale-warm-image"}})

	resWarm, err := sWarm.RunTurn(context.Background(), turnMsgs, tools, "high", nil, &selCarbon)
	if err != nil || resWarm.SessionID == "sid-dead-warm" {
		t.Fatalf("warm -32002 rollover failed: err=%v sid=%q", err, resWarm.SessionID)
	}
	warmText := engWarm.promptTexts[resWarm.SessionID]
	if !strings.Contains(warmText, "Attachment image-") || !strings.Contains(warmText, "[Tool Result #1 (Bash (capture-32002), id=tc_32002)]") || len(warmText) > 550*1024 {
		t.Fatalf("warm -32002 rollover failed to preserve labels/meta/512KiB cap: len=%d", len(warmText))
	}
	sWarm.mu.Lock()
	if sWarm.parkedImageSessionID != resWarm.SessionID || len(sWarm.parkedImageLabels) != 1 {
		t.Fatalf("warm -32002 rollover did not reset parkedImageLabels cleanly: sid=%q len=%d", sWarm.parkedImageSessionID, len(sWarm.parkedImageLabels))
	}
	sWarm.mu.Unlock()
}

// (d) IMG-03: maxParkedImageLabels = 256 bounding, A -> B -> A retention across keepResumeState==true,
// and lifecycle clearing across openFreshSession, !keepResumeState, supersedeAsCompactionTarget,
// ensureBooted resume-failure, and config-switch WARM_SESSION_NOT_FOUND_ROLLOVER.
func TestV243IMG03BoundedCacheRetentionAndLifecycleClearing(t *testing.T) {
	tmp := t.TempDir()
	eng := newV243ParkedImageMockEngine()
	s := NewAcpProjectSession("conv:v243-img03-cache", tmp, "Primary working directory: "+tmp)
	s.Engine = eng
	s.Store = &StateStore{}

	sid := "sid-cache-1"
	eng.RegisterListener(sid, s)
	s.mu.Lock()
	s.SessionID = sid
	s.ModelID = "gemini-4-carbon"
	s.ThoughtLevel = "medium"
	s.SessionAgentMode = s.activeEngineAgentMode()
	s.MessageCount = 2
	s.mu.Unlock()

	imgBlock := func(tag string) map[string]any {
		return map[string]any{"type": "image", "mimeType": "image/png", "data": tag}
	}

	// 1. A -> B -> A retention across keepResumeState == true hibernation.
	s.rememberParkedToolImages(sid, []map[string]any{imgBlock("img-A")})
	if !s.HibernateWorker("hibernate_lru", false) {
		t.Fatal("expected keepResumeState==true hibernate to succeed")
	}
	s.mu.Lock()
	if s.parkedImageSessionID != sid || len(s.parkedImageLabels) != 1 {
		t.Fatalf("keepResumeState==true hibernate must preserve parkedImageLabels, got sid=%q len=%d", s.parkedImageSessionID, len(s.parkedImageLabels))
	}
	s.mu.Unlock()
	if err := s.ensureBooted(nil, "medium"); err != nil {
		t.Fatalf("ensureBooted wake failed: %v", err)
	}
	s.rememberParkedToolImages(sid, []map[string]any{imgBlock("img-B")})
	trA := []ToolResultInput{{ToolCallID: "tc_a", Content: "again A", Images: []map[string]any{imgBlock("img-A")}}}
	trB := []ToolResultInput{{ToolCallID: "tc_b", Content: "again B", Images: []map[string]any{imgBlock("img-B")}}}
	if !s.referenceDeliveredToolImages(sid, trA) || !s.referenceDeliveredToolImages(sid, trB) {
		t.Fatal("expected A -> B -> A retention to keep both A and B addressable")
	}

	// 2. Bounding at maxParkedImageLabels = 256 while prioritizing all current-turn digests.
	batch256 := make([]map[string]any, 0, maxParkedImageLabels)
	for i := 0; i < maxParkedImageLabels; i++ {
		batch256 = append(batch256, imgBlock(fmt.Sprintf("prior-%03d", i)))
	}
	s.rememberParkedToolImages(sid, batch256)
	curTwo := []map[string]any{imgBlock("cur-new-1"), imgBlock("cur-new-2")}
	s.rememberParkedToolImages(sid, curTwo)
	s.mu.Lock()
	gotBounded := len(s.parkedImageLabels)
	d1, _ := parkedToolImageDigest(curTwo[0])
	d2, _ := parkedToolImageDigest(curTwo[1])
	_, hasCur1 := s.parkedImageLabels[d1]
	_, hasCur2 := s.parkedImageLabels[d2]
	s.mu.Unlock()
	if gotBounded != maxParkedImageLabels || !hasCur1 || !hasCur2 {
		t.Fatalf("expected len=%d with both current-turn digests present, got len=%d cur1=%v cur2=%v",
			maxParkedImageLabels, gotBounded, hasCur1, hasCur2)
	}

	// Current turn with > maxParkedImageLabels distinct images is never truncated, and merges 0 prior digests.
	batch260 := make([]map[string]any, 0, 260)
	for i := 0; i < 260; i++ {
		batch260 = append(batch260, imgBlock(fmt.Sprintf("burst-%03d", i)))
	}
	s.rememberParkedToolImages(sid, batch260)
	s.mu.Lock()
	gotBurst := len(s.parkedImageLabels)
	_, stillHasOldCur1 := s.parkedImageLabels[d1]
	s.mu.Unlock()
	if gotBurst != 260 || stillHasOldCur1 {
		t.Fatalf("expected all 260 current-turn digests kept and 0 prior merged, got len=%d stillHasOld=%v", gotBurst, stillHasOldCur1)
	}

	// 3a. !keepResumeState HibernateWorker clears parkedImageLabels.
	if !s.HibernateWorker("soft_error_reset", true) {
		t.Fatal("expected force soft_error_reset hibernate to succeed")
	}
	s.mu.Lock()
	if s.parkedImageSessionID != "" || s.parkedImageLabels != nil {
		t.Fatalf("expected !keepResumeState hibernate to clear parkedImageLabels, got sid=%q len=%d", s.parkedImageSessionID, len(s.parkedImageLabels))
	}
	s.mu.Unlock()

	// 3b. openFreshSession clears parkedImageLabels.
	if err := s.openFreshSession(nil, "medium"); err != nil {
		t.Fatalf("openFreshSession failed: %v", err)
	}
	fresh1 := s.SessionID
	s.rememberParkedToolImages(fresh1, []map[string]any{imgBlock("fresh1-img")})
	if err := s.openFreshSession(nil, "medium"); err != nil {
		t.Fatalf("second openFreshSession failed: %v", err)
	}
	s.mu.Lock()
	if s.parkedImageSessionID != "" || s.parkedImageLabels != nil {
		t.Fatalf("expected openFreshSession to clear parkedImageLabels, got sid=%q len=%d", s.parkedImageSessionID, len(s.parkedImageLabels))
	}
	fresh2 := s.SessionID
	s.MessageCount = 2
	s.mu.Unlock()

	// 3c. Preempted superseded session cleanup (supersedeAsCompactionTarget) clears parkedImageLabels.
	s.rememberParkedToolImages(fresh2, []map[string]any{imgBlock("preempted-img")})
	if !s.HibernateWorker("compaction_pending_preempt", true) {
		t.Fatal("expected compaction_pending_preempt hibernate to succeed")
	}
	if !s.supersedeAsCompactionTarget(fresh2, false) {
		t.Fatal("expected supersedeAsCompactionTarget to clear preempted hibernated session")
	}
	s.mu.Lock()
	if s.parkedImageSessionID != "" || s.parkedImageLabels != nil {
		t.Fatalf("expected supersedeAsCompactionTarget to clear parkedImageLabels, got sid=%q len=%d", s.parkedImageSessionID, len(s.parkedImageLabels))
	}
	s.mu.Unlock()

	// 3d. ensureBooted resume-failure rollover clears parkedImageLabels.
	if err := s.openFreshSession(nil, "medium"); err != nil {
		t.Fatal(err)
	}
	fresh3 := s.SessionID
	s.mu.Lock()
	s.MessageCount = 2
	s.mu.Unlock()
	s.rememberParkedToolImages(fresh3, []map[string]any{imgBlock("resume-fail-img")})
	if !s.HibernateWorker("hibernate_lru", false) {
		t.Fatal("expected hibernate before resume failure to succeed")
	}
	eng.mu.Lock()
	eng.failResume[fresh3] = &acpRPCError{Raw: `{"code":-32002,"message":"Invalid session identifier"}`}
	eng.mu.Unlock()
	if err := s.ensureBooted(nil, "medium"); err != nil {
		t.Fatalf("ensureBooted rollover failed: %v", err)
	}
	s.mu.Lock()
	if s.parkedImageSessionID != "" || s.parkedImageLabels != nil {
		t.Fatalf("expected ensureBooted resume-failure rollover to clear parkedImageLabels, got sid=%q len=%d", s.parkedImageSessionID, len(s.parkedImageLabels))
	}
	fresh4 := s.SessionID
	s.ModelID = "gemini-3.8-flash"
	s.ThoughtLevel = "low"
	s.MessageCount = 2
	s.HistoryFingerprint = computeFirstUserFingerprint([]map[string]any{{"role": "user", "content": "hi"}})
	s.mu.Unlock()

	// 3e. Config-switch WARM_SESSION_NOT_FOUND_ROLLOVER clears parkedImageLabels.
	s.rememberParkedToolImages(fresh4, []map[string]any{imgBlock("warm-cfg-32002-img")})
	eng.mu.Lock()
	eng.failSetCfg[fresh4] = &acpRPCError{Raw: `{"code":-32002,"message":"Invalid session identifier"}`}
	eng.mu.Unlock()
	selCarbon := ResolveRequestedModel("gemini-4-carbon", nil)
	msgs := []map[string]any{
		{"role": "user", "content": "hi"},
		{"role": "assistant", "content": "hello"},
		{"role": "user", "content": "switch model"},
	}
	if _, err := s.RunTurn(context.Background(), msgs, nil, "high", nil, &selCarbon); err != nil {
		t.Fatalf("config-switch -32002 rollover failed: %v", err)
	}
	s.mu.Lock()
	if s.parkedImageSessionID != "" || s.parkedImageLabels != nil {
		t.Fatalf("expected config-switch WARM_SESSION_NOT_FOUND_ROLLOVER to clear parkedImageLabels, got sid=%q len=%d", s.parkedImageSessionID, len(s.parkedImageLabels))
	}
	s.mu.Unlock()
}

// (e) IMG-04: Empty-content image-only tool_result has no leading "\n\n" and uses cleanroom transport-neutral phrasing.
func TestV243IMG04EmptyContentImageOnlyToolResultAndCleanroomNote(t *testing.T) {
	s := NewAcpProjectSession("conv:v243-img04", t.TempDir(), "")
	sid := "sid-img04"
	img := map[string]any{"type": "image", "mimeType": "image/png", "data": "png-bytes-img04"}
	digest, ok := parkedToolImageDigest(img)
	if !ok {
		t.Fatal("expected valid digest")
	}
	wantLabel := parkedToolImageLabel(digest)

	s.mu.Lock()
	s.SessionID = sid
	s.mu.Unlock()
	s.rememberParkedToolImages(sid, []map[string]any{img})

	results := []ToolResultInput{
		{ToolCallID: "tc_empty", Content: "", Images: []map[string]any{img}},
		{ToolCallID: "tc_spaces", Content: "   \n\t  ", Images: []map[string]any{img}},
		{ToolCallID: "tc_captioned", Content: "captured viewport", Images: []map[string]any{img}},
	}
	if !s.referenceDeliveredToolImages(sid, results) {
		t.Fatal("expected referenceDeliveredToolImages to return true")
	}

	wantNote := "The image bytes are identical to prior attachment(s) in this session: " + wantLabel + ". Use those attachments for this tool result."
	if results[0].Content != wantNote {
		t.Fatalf("empty Content got %q, want exact %q (no leading \\n\\n)", results[0].Content, wantNote)
	}
	if results[1].Content != wantNote {
		t.Fatalf("whitespace Content got %q, want exact %q (no leading \\n\\n)", results[1].Content, wantNote)
	}
	if results[2].Content != "captured viewport\n\n"+wantNote {
		t.Fatalf("captioned Content got %q, want %q", results[2].Content, "captured viewport\n\n"+wantNote)
	}
	for i, r := range results {
		if r.Images != nil {
			t.Fatalf("results[%d].Images not cleared", i)
		}
		for _, forbidden := range []string{"ACP", "Antigravity", "antigravity", "gateway mode"} {
			if strings.Contains(r.Content, forbidden) {
				t.Fatalf("cleanroom violation: %q found in %q", forbidden, r.Content)
			}
		}
	}
}

// (f) IMG-05: Parallel mixed [text + novel image] and [known + novel image] batches.
func TestV243IMG05ParallelMixedToolResultBatches(t *testing.T) {
	tmp := t.TempDir()
	evLog := filepath.Join(tmp, "img05_events.log")
	logMu.Lock()
	origTmpLog := TmpLogFile
	TmpLogFile = evLog
	logMu.Unlock()
	t.Cleanup(func() {
		logMu.Lock()
		TmpLogFile = origTmpLog
		logMu.Unlock()
	})

	tools := v243TestToolsCatalog()
	selCarbon := ResolveRequestedModel("gemini-4-carbon", nil)
	pngA := validTestPNGBase64()
	jpegB := validTestJPEGBase64()

	eng := newV243ParkedImageMockEngine()
	s := NewAcpProjectSession("conv:v243-img05-mixed", tmp, "Primary working directory: "+tmp)
	s.Engine = eng
	s.Store = &StateStore{}
	sid := "sid-img05-mixed"

	// Batch 1: Parallel [text-only Read + novel PNG Bash] -> triggers single native parked_image_handoff.
	prior1 := []map[string]any{
		{"role": "user", "content": "read config and screenshot"},
		{"role": "assistant", "content": []any{
			map[string]any{"type": "tool_use", "id": "tc_m1_txt", "name": "Read", "input": map[string]any{"file_path": "/tmp/a.txt"}},
			map[string]any{"type": "tool_use", "id": "tc_m1_img", "name": "Bash", "input": map[string]any{"command": "shot-a"}},
		}},
	}
	seedV243HotParkedSession(s, eng, sid, "high", tools, prior1, []ToolCallItem{
		{ID: "tc_m1_txt", Name: "Read", Input: map[string]any{"file_path": "/tmp/a.txt"}},
		{ID: "tc_m1_img", Name: "Bash", Input: map[string]any{"command": "shot-a"}},
	})
	msgs1 := append(append([]map[string]any(nil), prior1...), map[string]any{
		"role": "user",
		"content": []map[string]any{
			{"type": "tool_result", "tool_use_id": "tc_m1_txt", "content": "file-contents-alpha"},
			{
				"type":        "tool_result",
				"tool_use_id": "tc_m1_img",
				"content": []map[string]any{
					{"type": "text", "text": "captured A"},
					{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": pngA}},
				},
			},
		},
	})
	res1, err := s.RunTurn(context.Background(), msgs1, tools, "high", nil, &selCarbon)
	if err != nil || res1.SessionID != sid {
		t.Fatalf("Batch 1 [text + novel image] handoff failed: err=%v sid=%q", err, res1.SessionID)
	}
	p1 := eng.promptTexts[sid]
	if !strings.Contains(p1, "file-contents-alpha") || !strings.Contains(p1, "[Tool Result #1 (Read (/tmp/a.txt), id=tc_m1_txt)]") || !strings.Contains(p1, "[Tool Result #2 (Bash (shot-a), id=tc_m1_img)]") || !strings.Contains(p1, "Attachment image-") {
		t.Fatalf("Batch 1 prompt missing sibling text/meta/attachment label:\n%s", p1)
	}

	// Batch 2: Parallel [known PNG A + novel JPEG B].
	// First verify referenceDeliveredToolImages returns false WITHOUT mutating known PNG A in-place.
	mixedCheck := []ToolResultInput{
		{ToolCallID: "tc_m2_known", Content: "known A", Images: []map[string]any{{"type": "image", "mimeType": "image/png", "data": pngA}}},
		{ToolCallID: "tc_m2_novel", Content: "novel B", Images: []map[string]any{{"type": "image", "mimeType": "image/jpeg", "data": jpegB}}},
	}
	if s.referenceDeliveredToolImages(sid, mixedCheck) {
		t.Fatal("expected referenceDeliveredToolImages=false on [known + novel] mixed batch")
	}
	if mixedCheck[0].Content != "known A" || len(mixedCheck[0].Images) != 1 {
		t.Fatalf("failed [known + novel] check mutated known entry early: %+v", mixedCheck[0])
	}

	// Execute Batch 2 via RunTurn -> delivers BOTH A and B natively and merges {A, B} in parkedImageLabels.
	prior2 := append(append([]map[string]any(nil), msgs1...),
		map[string]any{"role": "assistant", "content": res1.Text},
		map[string]any{"role": "user", "content": "compare A and B"},
		map[string]any{"role": "assistant", "content": []any{
			map[string]any{"type": "tool_use", "id": "tc_m2_known", "name": "Bash", "input": map[string]any{"command": "shot-a"}},
			map[string]any{"type": "tool_use", "id": "tc_m2_novel", "name": "Bash", "input": map[string]any{"command": "shot-b"}},
		}},
	)
	seedV243HotParkedSession(s, eng, sid, "high", tools, prior2, []ToolCallItem{
		{ID: "tc_m2_known", Name: "Bash", Input: map[string]any{"command": "shot-a"}},
		{ID: "tc_m2_novel", Name: "Bash", Input: map[string]any{"command": "shot-b"}},
	})
	msgs2 := append(append([]map[string]any(nil), prior2...), map[string]any{
		"role": "user",
		"content": []map[string]any{
			{
				"type":        "tool_result",
				"tool_use_id": "tc_m2_known",
				"content": []map[string]any{
					{"type": "text", "text": "known A"},
					{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/png", "data": pngA}},
				},
			},
			{
				"type":        "tool_result",
				"tool_use_id": "tc_m2_novel",
				"content": []map[string]any{
					{"type": "text", "text": "novel B"},
					{"type": "image", "source": map[string]any{"type": "base64", "media_type": "image/jpeg", "data": jpegB}},
				},
			},
		},
	})
	res2, err := s.RunTurn(context.Background(), msgs2, tools, "high", nil, &selCarbon)
	if err != nil || res2.SessionID != sid {
		t.Fatalf("Batch 2 [known + novel] handoff failed: err=%v sid=%q", err, res2.SessionID)
	}
	imgCountInPrompt2 := 0
	for _, blk := range eng.promptsBySid[sid] {
		if blk["type"] == "image" {
			imgCountInPrompt2++
		}
	}
	if imgCountInPrompt2 != 2 {
		t.Fatalf("expected 2 native image blocks in [known + novel] handoff prompt, got %d", imgCountInPrompt2)
	}

	// Batch 3: Parallel [text + known PNG A (empty content) + known JPEG B (captioned)] deduplicates in-place.
	batch3 := []ToolResultInput{
		{ToolCallID: "tc_m3_txt", Content: "plain text output"},
		{ToolCallID: "tc_m3_a", Content: "", Images: []map[string]any{{"type": "image", "mimeType": "image/png", "data": pngA}}},
		{ToolCallID: "tc_m3_b", Content: "jpeg caption", Images: []map[string]any{{"type": "image", "mimeType": "image/jpeg", "data": jpegB}}},
	}
	if !s.referenceDeliveredToolImages(sid, batch3) {
		t.Fatal("expected [text + known A + known B] batch to deduplicate in-place")
	}
	if batch3[0].Content != "plain text output" {
		t.Fatalf("text-only sibling should remain untouched, got %q", batch3[0].Content)
	}
	if strings.HasPrefix(batch3[1].Content, "\n") || !strings.Contains(batch3[1].Content, "in this session: image-") || batch3[1].Images != nil {
		t.Fatalf("empty-content known A malformed: %+v", batch3[1])
	}
	if !strings.HasPrefix(batch3[2].Content, "jpeg caption\n\nThe image bytes are identical to prior attachment(s) in this session: image-") || batch3[2].Images != nil {
		t.Fatalf("captioned known B malformed: %+v", batch3[2])
	}

	evBytes, err := os.ReadFile(evLog)
	if err != nil {
		t.Fatalf("read event log: %v", err)
	}
	evText := string(evBytes)
	if !strings.Contains(evText, `"toolCallCount":2`) || !strings.Contains(evText, `"imageCount":2`) {
		t.Fatalf("expected PARKED_IMAGE_HANDOFF with toolCallCount=2 and imageCount=2 in log, got:\n%s", evText)
	}
}
