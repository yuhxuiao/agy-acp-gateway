package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

const regionEligibilityErr = "exit status 1: error: Eligibility check failed: Your current account is not eligible for Antigravity, because it is not currently available in your location."

// 额度探测（/usage）返回地区/资格类错误时，只能视为「额度未知」：
// 不得置 tosTripped、不得写 authErrorUntil、不得加 family cooldown、不得把账号剔出路由候选。
// 这类错误只说明探测经当前出口读不到额度，不代表 ToS 违规，也不代表 OAuth 凭据失效。
func TestRegionEligibilityErrorOnQuotaProbeDoesNotBlock(t *testing.T) {
	am, _ := setupRound3AccountTestEnv(t)
	now := time.Now()

	am.RecordQuotaSyncOutcome("acct-b", regionEligibilityErr)

	accB, ok := am.GetAccount("acct-b")
	if !ok {
		t.Fatal("expected acct-b to exist")
	}
	if blocked, state, reason, _ := am.isAccountHardBlocked("acct-b", now); blocked {
		t.Fatalf("quota-probe regional eligibility error must not hard-block acct-b, got state=%q reason=%q", state, reason)
	}
	if hv := am.BuildAccountHealthView(accB, true, 0, now); hv.State != "healthy" {
		t.Fatalf("expected acct-b health state=healthy after quota-probe regional eligibility error, got %+v", hv)
	}

	// 额度保持 unknown（exhausted=false, remFrac 默认 0.5），不加额外惩罚。
	exhausted, remFrac, _ := am.evaluateAccountQuota(accB, 0, "gemini-4-neon", now)
	if exhausted || remFrac != 0.5 {
		t.Fatalf("expected unknown quota semantics (exhausted=false, remFrac=0.5), got exhausted=%v remFrac=%v", exhausted, remFrac)
	}

	// 只剩 acct-b 可用时，路由必须仍然选中它。
	if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: "primary", Action: "disable"}); err != nil {
		t.Fatalf("disable primary: %v", err)
	}
	if _, err := am.PerformAccountActionEx(AccountActionRequest{AccountID: "acct-c", Action: "disable"}); err != nil {
		t.Fatalf("disable acct-c: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	pick := am.ResolveTargetAccountEx(req, "gemini-4-neon", ResolveOptions{})
	if pick.DenyErr != nil {
		t.Fatalf("expected acct-b to remain routable after quota-probe regional eligibility error, got deny=%v", pick.DenyErr)
	}
	if pick.Account.ID != "acct-b" {
		t.Fatalf("expected routing to pick acct-b, got %q", pick.Account.ID)
	}
}

// 真实请求路径（RecordAccountOutcome）必须保持改动前的判定逻辑：
// 地区措辞不改变 503/401 的既有分类，否则等于放宽了真实请求侧的安全边界。
func TestRealRequestPathKeepsOriginalClassificationForRegionText(t *testing.T) {
	now := time.Now()

	// 503 + tos_circuit_breaker：即便错误正文里带地区措辞，仍按原逻辑熔断。
	am, _ := setupRound3AccountTestEnv(t)
	am.RecordAccountOutcome("acct-b", "gemini-4-neon", http.StatusServiceUnavailable, "tos_circuit_breaker", "", regionEligibilityErr)
	if blocked, state, _, _ := am.isAccountHardBlocked("acct-b", now); !blocked || state != "tos_tripped" {
		t.Fatalf("real request path must keep original tos classification, got blocked=%v state=%q", blocked, state)
	}

	// 401 + 地区资格错误：在 RecordAccountOutcome 中必须先排除地区资格错误，不得误判为永久封号 (tos_tripped)，应走正常鉴权冷却 (auth_error)。
	am2, _ := setupRound3AccountTestEnv(t)
	am2.RecordAccountOutcome("acct-c", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", regionEligibilityErr)
	if blocked, state, _, _ := am2.isAccountHardBlocked("acct-c", now); !blocked || state != "auth_error" {
		t.Fatalf("401 with region eligibility text must classify as auth_error (not tos_tripped), got blocked=%v state=%q", blocked, state)
	}
}

// 真实 ToS 熔断与真实鉴权失败的行为不得被本次放宽影响。
func TestRealToSCircuitBreakerAndAuthErrorsUnchanged(t *testing.T) {
	am, _ := setupRound3AccountTestEnv(t)
	now := time.Now()

	// 真实 tos_circuit_breaker 仍要熔断并硬排除。
	am.RecordAccountOutcome("acct-b", "gemini-4-neon", http.StatusServiceUnavailable, "tos_circuit_breaker", "", "Antigravity ToS circuit breaker tripped: This service has been disabled in this account")
	blocked, state, _, _ := am.isAccountHardBlocked("acct-b", now)
	if !blocked || state != "tos_tripped" {
		t.Fatalf("expected real tos_circuit_breaker to hard-block as tos_tripped, got blocked=%v state=%q", blocked, state)
	}

	// /usage 返回的封号类错误仍要熔断。
	am.RecordQuotaSyncOutcome("primary", "exit status 1: Eligibility check failed: Account has been disabled by administrator in this region")
	blockedPrim, statePrim, _, _ := am.isAccountHardBlocked("primary", now)
	if !blockedPrim || statePrim != "tos_tripped" {
		t.Fatalf("expected real /usage ban to hard-block primary as tos_tripped, got blocked=%v state=%q", blockedPrim, statePrim)
	}

	// 真实 401 仍要写 30 分钟 authErrorUntil。
	am.RecordAccountOutcome("acct-c", "gemini-4-neon", http.StatusUnauthorized, "authentication_error", "", "invalid_grant: login required")
	blockedC, stateC, _, _ := am.isAccountHardBlocked("acct-c", now)
	if !blockedC || stateC != "auth_error" {
		t.Fatalf("expected real 401 auth error to hard-block acct-c as auth_error, got blocked=%v state=%q", blockedC, stateC)
	}
}

func TestCombinedValidationRequiredAndRegionEligibility_EntersVerificationRequired(t *testing.T) {
	am, _ := setupRound3AccountTestEnv(t)
	now := time.Now()

	const verifyURL = "https://accounts.google.com/signin/continue?sarp=1&scc=1&plt=AKgnsbv"
	combinedErr := "VALIDATION_REQUIRED: Verify your account to continue: " + verifyURL + " | " + regionEligibilityErr

	am.RecordQuotaSyncOutcome("acct-b", combinedErr)

	accB, ok := am.GetAccount("acct-b")
	if !ok {
		t.Fatal("expected acct-b to exist")
	}
	blocked, state, _, _ := am.isAccountHardBlocked("acct-b", now)
	if !blocked || state != "verification_required" {
		t.Fatalf("combined VALIDATION_REQUIRED + regionEligibilityErr must enter verification_required, got blocked=%v state=%q", blocked, state)
	}
	hv := am.BuildAccountHealthView(accB, true, 0, now)
	if hv.State != "verification_required" || !hv.VerificationRequired || hv.VerificationURL != verifyURL {
		t.Fatalf("expected verification_required health view with URL %q, got %+v", verifyURL, hv)
	}
}

func TestHealthCheckWithRegionEligibilityUsageHook_SucceedsAndClearsCooldown(t *testing.T) {
	am, _ := setupRound3AccountTestEnv(t)

	origHook := healthCheckUsageProbeHook
	t.Cleanup(func() {
		healthCheckUsageProbeHook = origHook
	})

	// Seed a rate-limit cooldown on acct-b first so we can verify health_check clears it.
	am.RecordAccountOutcome("acct-b", "gemini-4-neon", http.StatusTooManyRequests, "rate_limit_error", "120", "429 quota exhausted")
	if cooling, _, _ := am.isAccountFamilyCoolingDown("acct-b", "gemini-4-neon", time.Now()); !cooling {
		t.Fatal("expected acct-b to be in family cooldown before health_check")
	}

	// 1. Regional eligibility error from /usage hook must NOT fail manual health_check and MUST clear cooldown.
	healthCheckUsageProbeHook = func(acc AccountProfile) string {
		return regionEligibilityErr
	}
	res, err := am.PerformAccountActionEx(AccountActionRequest{
		AccountID: "acct-b",
		Action:    "health_check",
	})
	if err != nil || res["ok"] != true {
		t.Fatalf("expected health_check to succeed when /usage returns regionEligibilityErr, got res=%+v err=%v", res, err)
	}
	now := time.Now()
	if cooling, _, _ := am.isAccountFamilyCoolingDown("acct-b", "gemini-4-neon", now); cooling {
		t.Fatal("expected health_check to clear family cooldown on acct-b")
	}
	if blocked, state, reason, _ := am.isAccountHardBlocked("acct-b", now); blocked {
		t.Fatalf("expected acct-b not hard-blocked after health_check, got state=%q reason=%q", state, reason)
	}
	accB, _ := am.GetAccount("acct-b")
	if hv := am.BuildAccountHealthView(accB, true, 0, now); hv.State != "healthy" {
		t.Fatalf("expected acct-b health state=healthy after health_check, got %+v", hv)
	}

	// 2. Actionable VALIDATION_REQUIRED combined with regionEligibilityErr in /usage hook still fails health_check and records verification_required.
	const verifyURL = "https://accounts.google.com/signin/continue?sarp=1&scc=1"
	healthCheckUsageProbeHook = func(acc AccountProfile) string {
		return "VALIDATION_REQUIRED: Verify your account: " + verifyURL + " | " + regionEligibilityErr
	}
	if _, err := am.PerformAccountActionEx(AccountActionRequest{
		AccountID: "acct-b",
		Action:    "health_check",
	}); err == nil {
		t.Fatal("expected health_check to fail when /usage returns VALIDATION_REQUIRED")
	}
	if hv := am.BuildAccountHealthView(accB, true, 0, time.Now()); hv.State != "verification_required" || hv.VerificationURL != verifyURL {
		t.Fatalf("expected acct-b health state=verification_required with URL %q, got %+v", verifyURL, hv)
	}
}
