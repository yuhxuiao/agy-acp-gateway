package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func TestV29_Module1_ZeroLeakClientInfoFileStorageAndSecretStrip(t *testing.T) {
	t.Cleanup(initConfig)
	t.Setenv("AGY_ACP_CLIENT_INFO_MODE", "")
	t.Setenv("AGY_UTILITY_UPSTREAM_API_KEY", "sk-util-secret-9999")
	t.Setenv("AGY_UTILITY_UPSTREAM_URL", "http://127.0.0.1:11434/v1")
	initConfig()

	// 1. Default AGY_ACP_CLIENT_INFO_MODE is "omit" (removes host_path=agy-acp-gateway from upstream User-Agent).
	params := buildAcpInitializeParams("1.6.1")
	if _, hasCI := params["clientInfo"]; hasCI {
		t.Fatalf("expected default initialize params to omit clientInfo, got %+v", params["clientInfo"])
	}

	// 2. All agy subprocess env builders inject AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 and strip utility API keys.
	baseEnv := append(osEnvironCopy(),
		"AGY_UTILITY_UPSTREAM_API_KEY=sk-util-secret-9999",
		"AGY_UTILITY_UPSTREAM_URL=http://127.0.0.1:11434/v1",
		"TZ=Asia/Shanghai",
	)
	checkEnv := func(name string, env []string) {
		t.Helper()
		if got := lookupEnvSliceValue(env, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE"); got != "1" {
			t.Fatalf("%s missing AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 (got %q)", name, got)
		}
		if got := lookupEnvSliceValue(env, "AGY_UTILITY_UPSTREAM_API_KEY"); got != "" {
			t.Fatalf("%s leaked AGY_UTILITY_UPSTREAM_API_KEY=%q", name, got)
		}
	}
	checkEnv("buildAgySubprocessEnv", buildAgySubprocessEnv(baseEnv, t.TempDir(), "", "60", "220MiB", ""))
	checkEnv("quotaCmdEnvWithProxy", quotaCmdEnvWithProxy(baseEnv, ""))
	checkEnv("buildAccountSubprocessEnvForGOOS", buildAccountSubprocessEnvForGOOS(baseEnv, "linux", t.TempDir(), ""))

	accUS := AccountProfile{ID: "acct-us", Label: "US", ProxyPreset: "us-west-1", Enabled: true}
	workerEnv := buildAccountWorkerEnvEx(accUS, t.TempDir(), "http://proxy.local:8080", "144MiB", 19100, 19101, 2, 6, 4, 8, 18891, false)
	checkEnv("buildAccountWorkerEnvEx", workerEnv)
	if gotTZ := lookupEnvSliceValue(workerEnv, "TZ"); gotTZ != "America/Los_Angeles" {
		t.Fatalf("expected US worker TZ=America/Los_Angeles, got %q", gotTZ)
	}
	if gotLang := lookupEnvSliceValue(workerEnv, "LANG"); gotLang != "en_US.UTF-8" {
		t.Fatalf("expected US worker LANG=en_US.UTF-8, got %q", gotLang)
	}
}

func osEnvironCopy() []string {
	return []string{"PATH=/usr/local/bin:/usr/bin:/bin", "USER=tester"}
}

func TestV29_Module1_InAcpUsageMarkdownParserConfigOptionsAndMute(t *testing.T) {
	// Exact wire output observed live on official unpatched agy 1.6.1.
	liveMD := strings.Join([]string{
		"### Session",
		"- Context: 0 / 1048576 tokens (0%)",
		"- Total tokens: 0",
		"",
		"### Quota",
		"- **Gemini Models**",
		"  - Weekly Limit Remaining: 84% (resets 2026-12-27 06:04 CST)",
		"  - Five Hour Limit Remaining: 80% (resets 2026-12-21 12:41 CST)",
		"- **Claude and GPT models**",
		"  - Weekly Limit Remaining: 97% (resets 2026-12-25 16:42 CST)",
		"  - Five Hour Limit Remaining: 100%",
	}, "\n")

	shLoc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		shLoc = time.FixedZone("CST", 8*3600)
	}
	now := time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)
	snap, ok := parseAcpUsageMarkdown(liveMD, now, shLoc)
	if !ok {
		t.Fatal("expected parseAcpUsageMarkdown to parse live agy 1.6.1 output")
	}
	if snap.Status != "ok" || len(snap.Groups) != 2 {
		t.Fatalf("unexpected parsed quota snapshot: %+v", snap)
	}
	gem := snap.Groups[0]
	if gem.Name != "Gemini Models" || len(gem.Buckets) != 2 {
		t.Fatalf("unexpected Gemini group: %+v", gem)
	}
	if gem.Buckets[0].ID != "gemini-weekly" || gem.Buckets[0].Window != "weekly" || gem.Buckets[0].RemainingFraction != 0.84 {
		t.Fatalf("unexpected gemini weekly bucket: %+v", gem.Buckets[0])
	}
	if gem.Buckets[0].ResetTime != "2026-12-26T22:04:00Z" {
		t.Fatalf("expected CST 2026-12-27 06:04 -> 2026-12-26T22:04:00Z, got %q", gem.Buckets[0].ResetTime)
	}
	if gem.Buckets[1].ID != "gemini-5h" || gem.Buckets[1].Window != "5h" || gem.Buckets[1].RemainingFraction != 0.80 {
		t.Fatalf("unexpected gemini 5h bucket: %+v", gem.Buckets[1])
	}
	tp := snap.Groups[1]
	if tp.Name != "Claude and GPT models" || len(tp.Buckets) != 2 {
		t.Fatalf("unexpected 3P group: %+v", tp)
	}
	if tp.Buckets[1].ID != "3p-5h" || tp.Buckets[1].RemainingFraction != 1.0 || tp.Buckets[1].ResetTime != "" {
		t.Fatalf("expected 100%% bucket with empty ResetTime, got %+v", tp.Buckets[1])
	}

	// Non-quota reply (e.g. fakeacp) must return ok=false so CLI fallback triggers cleanly.
	if _, okFake := parseAcpUsageMarkdown("FAKE_OK model=gemini-4-hydrogen", now, time.UTC); okFake {
		t.Fatal("expected non-quota markdown to return ok=false")
	}

	// Verify configOptions model & thought_level discovery and tier inference.
	rawNew := json.RawMessage(`{"sessionId":"s1","configOptions":[
		{"id":"model","currentValue":"gemini-4-neon","options":[{"value":"gemini-4-neon"},{"value":"gemini-4-carbon"},{"value":"claude-opus-5-5"}]},
		{"id":"thought_level","currentValue":"high","options":[{"value":"low"},{"value":"medium"},{"value":"high"},{"value":"xhigh"}]}
	]}`)
	mods, tiers := parseAdvertisedModelsFromConfigOptions(rawNew)
	if len(mods) != 3 || len(tiers) != 4 {
		t.Fatalf("expected 3 models & 4 tiers, got mods=%v tiers=%v", mods, tiers)
	}
	if tier := inferPlanTierFromAdvertisedModels(mods); tier != "ultra" {
		t.Fatalf("expected ultra tier from gemini-4-carbon, got %q", tier)
	}
	if tier := inferPlanTierFromAdvertisedModels([]string{"gemini-pro-orchestrator-g1-pro", "gemini-4-hydrogen"}); tier != "pro" {
		t.Fatalf("expected pro tier from g1-pro, got %q", tier)
	}

	// Default AGY_ALLOW_LEGACY_CREDITS_PROBE must be false.
	t.Setenv("AGY_ALLOW_LEGACY_CREDITS_PROBE", "")
	initConfig()
	if gwcfg.Current().AllowLegacyCreditsProbe {
		t.Fatal("expected AGY_ALLOW_LEGACY_CREDITS_PROBE default false")
	}
}

func TestV29_Module1_NativeAcpTurnUsageAndContextSize(t *testing.T) {
	sess := NewAcpProjectSession("sid:v29-turn-usage", t.TempDir(), "")
	turn := newActiveTurnState(nil, nil)
	sess.mu.Lock()
	sess.activeTurn = turn
	sess.ModelID = "gemini-4-hydrogen"
	sess.PromptStepCount = 1
	sess.mu.Unlock()

	sess.HandleSessionUpdate(map[string]any{
		"sessionUpdate": "usage_update",
		"used":          12481,
		"size":          1048576,
		"_meta": map[string]any{
			"antigravity": map[string]any{
				"turnUsage": map[string]any{
					"inputTokens":      12388,
					"outputTokens":     93,
					"cachedReadTokens": 10164,
					"thoughtTokens":    65,
					"totalTokens":      22645,
				},
			},
		},
	})

	sess.mu.Lock()
	gotUsed, gotSize := sess.LastReportedContextUsed, sess.LastReportedContextSize
	sess.mu.Unlock()
	if gotUsed != 12481 || gotSize != 1048576 {
		t.Fatalf("expected context used=12481 size=1048576, got used=%d size=%d", gotUsed, gotSize)
	}
	tu := turn.snapshotTurnUsage()
	if len(tu) == 0 {
		t.Fatal("expected native _meta.antigravity.turnUsage to be captured on active turn")
	}
	// Tool-use step with no SQLite DB must consume native ACP turnUsage instead of coarse estimate.
	norm := sess.normalizeTurnUsage(tu, true, 0, 50)
	if norm.UsageSource != "acp" || norm.OutputTokens != 93 || norm.ThinkingTokens != 65 || norm.CachedReadTokens != 10164 {
		t.Fatalf("expected native ACP turnUsage on tool_use fallback, got %+v", norm)
	}
}

func TestV29_Module2_FillFirstDefaultsEgressDedupAndLocaleAlignment(t *testing.T) {
	t.Cleanup(initConfig)
	t.Setenv("AGY_PER_ACCOUNT_MAX_INFLIGHT", "")
	t.Setenv("AGY_EGRESS_IP_DEDUP_GUARD", "")
	initConfig()

	// 1. Default routing strategy is fill-first, PreStreamFailover is false, PerAccountMaxInflight is 1.
	cfg := (AccountPoolConfig{}).Normalized()
	if cfg.Strategy != RouteStrategyFillFirst {
		t.Fatalf("expected default strategy %q, got %q", RouteStrategyFillFirst, cfg.Strategy)
	}
	if cfg.PreStreamFailoverEnabled() {
		t.Fatal("expected default PreStreamFailoverEnabled() == false")
	}
	if gwcfg.Current().PerAccountMaxInflight != 1 {
		t.Fatalf("expected default AGY_PER_ACCOUNT_MAX_INFLIGHT=1, got %d", gwcfg.Current().PerAccountMaxInflight)
	}

	// 2. Active ACP egress IP dedup guard blocks lower-priority duplicate sharing verified exit IP.
	am := NewAccountManager()
	am.baseDataDir = t.TempDir()
	am.accounts = []AccountProfile{
		{ID: "acct-a", Label: "A", Primary: true, Enabled: true, Priority: 10, AllowedModels: []string{"gemini-4-neon"}, ProxyPreset: "us-west-1"},
		{ID: "acct-b", Label: "B", Primary: false, Enabled: true, Priority: 20, AllowedModels: []string{"gemini-4-neon"}, ProxyPreset: "us-west-2"},
		{ID: "acct-c", Label: "C", Primary: false, Enabled: true, Priority: 30, AllowedModels: []string{"gemini-4-neon"}, ProxyPreset: "jp-tokyo"},
	}
	am.enabledAccountCount.Store(3)
	for _, id := range []string{"acct-b", "acct-c"} {
		tp := am.AccountTokenPath(id)
		if err := os.MkdirAll(filepath.Dir(tp), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(tp, []byte(`{"access_token":"mock-token-value-1234567890"}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// acct-a and acct-b share identical exit IP 198.51.100.42; acct-c has distinct JP IP.
	obsA := am.RecordAccountEgressObservation("acct-a", "198.51.100.42", "198.51.x.x", "US", "San Jose")
	obsB := am.RecordAccountEgressObservation("acct-b", "198.51.100.42", "198.51.x.x", "US", "San Jose")
	am.RecordAccountEgressObservation("acct-c", "203.0.113.77", "203.0.x.x", "JP", "Tokyo")
	if obsA.IPHash == "" || obsA.IPHash != obsB.IPHash || strings.Contains(obsA.IPHash, "198.51") {
		t.Fatalf("expected salted hashed IP without plaintext leak, got A=%+v B=%+v", obsA, obsB)
	}

	blocked := am.ComputeVerifiedEgressBlockedMap(am.ListAccounts())
	if blocked["acct-b"] != "acct-a" {
		t.Fatalf("expected acct-b blocked by duplicate verified egress IP owner acct-a, got %+v", blocked)
	}
	if blocked["acct-a"] != "" || blocked["acct-c"] != "" {
		t.Fatalf("unexpected block on non-duplicate accounts: %+v", blocked)
	}

	// Pool scheduling with acct-a excluded must pick acct-c and NEVER pick duplicate-IP acct-b.
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	pick := am.ResolveTargetAccountEx(req, "gemini-4-neon", ResolveOptions{
		ExcludeIDs: map[string]bool{"acct-a": true},
	})
	if pick.DenyErr != nil || pick.Account.ID != "acct-c" {
		t.Fatalf("expected egress dedup guard to skip acct-b and select acct-c, got acc=%q err=%v", pick.Account.ID, pick.DenyErr)
	}

	// 3. Per-account TZ/LANG resolution from verified country or proxy preset (including substring collision guard).
	if tz, lang := ResolveAccountLocaleEnv(AccountProfile{ProxyPreset: "jp-tokyo"}, "http://p:8080", "", ""); tz != "Asia/Tokyo" || lang != "en_US.UTF-8" {
		t.Fatalf("expected JP preset -> Asia/Tokyo / en_US.UTF-8, got %q / %q", tz, lang)
	}
	if tz, _ := ResolveAccountLocaleEnv(AccountProfile{ProxyPreset: "us-east-ny"}, "http://p:8080", "US", "New York"); tz != "America/New_York" {
		t.Fatalf("expected US east -> America/New_York, got %q", tz)
	}
	if tz, _ := ResolveAccountLocaleEnv(AccountProfile{ProxyPreset: "us-west-private"}, "http://p:8080", "US", "Sunnyvale"); tz != "America/Los_Angeles" {
		t.Fatalf("expected US west Sunnyvale/private -> America/Los_Angeles (no va/ny/ord substring false hit), got %q", tz)
	}
	if tz, _ := ResolveAccountLocaleEnv(AccountProfile{ProxyPreset: "custom", CustomProxy: "http://10.0.0.2:8080"}, "http://10.0.0.2:8080", "", ""); tz != "UTC" {
		t.Fatalf("expected unknown-region proxy -> UTC (not host Asia/Shanghai), got %q", tz)
	}

	// 4. Higher-priority draining account must NOT block active peer sharing same verified IP.
	amDrain := NewAccountManager()
	amDrain.baseDataDir = t.TempDir()
	amDrain.accounts = []AccountProfile{
		{ID: "acct-drain", Enabled: true, SchedState: SchedStateDraining, Priority: 10, EgressIPHash: "dup-hash-1"},
		{ID: "acct-active", Enabled: true, SchedState: SchedStateActive, Priority: 20, EgressIPHash: "dup-hash-1"},
	}
	if blk := amDrain.ComputeVerifiedEgressBlockedMap(amDrain.ListAccounts()); len(blk) != 0 {
		t.Fatalf("draining account must not block active peer via egress dedup, got %+v", blk)
	}
}

func TestV29_Module3_Tier1LocalFastpathAllProtocolsAndGuards(t *testing.T) {
	setupM2IsolatedEnv(t)
	baseURL, gs := startCarbonTestGateway(t)

	// 1. /v1/chat/completions non-streaming + streaming DSH title -> Tier 1 local-fastpath, 0 ACP sessions.
	for _, stream := range []bool{false, true} {
		payload := map[string]any{
			"model":  "gemini-4-carbon",
			"stream": stream,
			"messages": []map[string]any{
				{"role": "developer", "content": dshSessionTitlePrefix + " in 5 words."},
				{"role": "user", "content": "Human messages:\n1. Fix OAuth refresh retry race in gateway"},
			},
		}
		b, _ := json.Marshal(payload)
		resp, err := http.Post(baseURL+"/v1/chat/completions", "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatalf("chat completions (stream=%v): %v", stream, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("chat completions (stream=%v) status=%d body=%s", stream, resp.StatusCode, string(raw))
		}
		if gotTier := resp.Header.Get(utilityTierHeader); gotTier != utilityTierLocal {
			t.Fatalf("chat completions (stream=%v) expected %s=%q, got %q", stream, utilityTierHeader, utilityTierLocal, gotTier)
		}
		if !strings.Contains(string(raw), "Fix OAuth refresh retry race") {
			t.Fatalf("chat completions (stream=%v) unexpected synthesized title body: %s", stream, string(raw))
		}
		if stream && !strings.Contains(string(raw), "data: [DONE]") {
			t.Fatalf("chat completions stream missing [DONE]: %s", string(raw))
		}
	}

	// 2. /v1/messages Claude Code topic-change JSON classifier -> valid JSON {"isNewTopic":true,"title":...}.
	topicSys := `Analyze if this message indicates a new conversation topic. Return JSON with fields "isNewTopic" (boolean) and "title" (string).`
	st, hdr, raw := postJSONRawWithHeaders(t, baseURL+"/v1/messages", map[string]string{
		"x-claude-code-session-id": "topic-parent-1",
	}, map[string]any{
		"model":      "gemini-4-hydrogen",
		"max_tokens": 128,
		"system":     topicSys,
		"messages":   []map[string]any{{"role": "user", "content": "Refactor SQLite WAL checkpoint locking"}},
	})
	if st != http.StatusOK || hdr.Get(utilityTierHeader) != utilityTierLocal {
		t.Fatalf("topic-change /v1/messages status=%d tier=%q body=%s", st, hdr.Get(utilityTierHeader), string(raw))
	}
	var msgResp struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(raw, &msgResp); err != nil || len(msgResp.Content) == 0 {
		t.Fatalf("invalid /v1/messages JSON: %s", string(raw))
	}
	var topicOut struct {
		IsNewTopic bool   `json:"isNewTopic"`
		Title      string `json:"title"`
	}
	if err := json.Unmarshal([]byte(msgResp.Content[0].Text), &topicOut); err != nil || !topicOut.IsNewTopic || topicOut.Title == "" {
		t.Fatalf("expected valid topic JSON payload, got %q (err=%v)", msgResp.Content[0].Text, err)
	}

	// 3. /v1/responses streaming + non-streaming session naming -> Tier 1 local-fastpath.
	for _, stream := range []bool{false, true} {
		payload := map[string]any{
			"model":        "gemini-4-carbon",
			"stream":       stream,
			"instructions": sessionNamingPrefix,
			"input":        "Migrate worker pool scheduler to fill-first",
		}
		b, _ := json.Marshal(payload)
		resp, err := http.Post(baseURL+"/v1/responses", "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatalf("/v1/responses (stream=%v): %v", stream, err)
		}
		rawResp, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get(utilityTierHeader) != utilityTierLocal {
			t.Fatalf("/v1/responses (stream=%v) status=%d tier=%q body=%s", stream, resp.StatusCode, resp.Header.Get(utilityTierHeader), string(rawResp))
		}
		if stream && !strings.Contains(string(rawResp), "response.completed") {
			t.Fatalf("/v1/responses stream missing response.completed: %s", string(rawResp))
		}
	}

	// Zero ACP sessions may have been spawned for any of the Tier-1 requests above.
	gs.mu.RLock()
	sessCnt := len(gs.sessions)
	gs.mu.RUnlock()
	if sessCnt != 0 {
		t.Fatalf("expected 0 ACP sessions spawned for Tier-1 local utility fastpaths, got %d", sessCnt)
	}

	// 4. Security guard: permissionClassifierPrefix MUST NEVER be locally synthesized at Tier 1.
	if _, _, matched := evaluateLocalUtilityFastpath(nil, "/v1/messages", map[string]any{}, permissionClassifierPrefix+"\nInspect command.", nil, []map[string]any{{"role": "user", "content": "rm -rf /"}}, 128); matched {
		t.Fatal("permissionClassifierPrefix must NEVER match Tier-1 local fastpath")
	}
}

func TestV29_Module3_Tier2ExternalBypassAndTier3PersistentReuse(t *testing.T) {
	// 1. Tier 2 pluggable OpenAI-compatible external utility upstream (e.g. Ollama / cheap API key; zero pi-ultra needed).
	var extCalls atomic.Int32
	var failExt atomic.Bool
	mockExt := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		extCalls.Add(1)
		if failExt.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"down"}`))
			return
		}
		if got := r.Header.Get("Authorization"); got != "Bearer util-test-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{"message": map[string]any{"role": "assistant", "content": "<block>no</block>"}},
			},
		})
	}))
	defer mockExt.Close()

	setupM2IsolatedEnv(t)
	t.Setenv("AGY_UTILITY_UPSTREAM_URL", mockExt.URL+"/v1")
	t.Setenv("AGY_UTILITY_UPSTREAM_API_KEY", "util-test-key")
	t.Setenv("AGY_UTILITY_UPSTREAM_MODEL", "qwen2.5:7b")
	initConfig()

	baseURL, gs := startCarbonTestGateway(t)

	// Send Claude permission classifier -> must hit Tier 2 external bypass with 0 ACP sessions.
	st, hdr, raw := postJSONRawWithHeaders(t, baseURL+"/v1/messages", map[string]string{
		"x-claude-code-session-id": "parent-sess-tier2",
	}, map[string]any{
		"model":      "gemini-4-carbon",
		"max_tokens": 256,
		"system":     permissionClassifierPrefix + "\nReturn <block>yes</block> or <block>no</block>.",
		"messages":   []map[string]any{{"role": "user", "content": "Action: Bash(git status)"}},
	})
	if st != http.StatusOK || hdr.Get(utilityTierHeader) != utilityTierExternal {
		t.Fatalf("expected Tier-2 external-bypass 200 OK, got status=%d tier=%q body=%s", st, hdr.Get(utilityTierHeader), string(raw))
	}
	var extResp struct {
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(raw, &extResp); err != nil || len(extResp.Content) == 0 || extResp.Content[0].Text != "<block>no</block>" || extCalls.Load() != 1 {
		t.Fatalf("expected external bypass reply <block>no</block> with 1 call, got calls=%d body=%s", extCalls.Load(), string(raw))
	}
	gs.mu.RLock()
	if len(gs.sessions) != 0 {
		gs.mu.RUnlock()
		t.Fatalf("expected 0 ACP sessions when Tier-2 bypass succeeds, got %d", len(gs.sessions))
	}
	gs.mu.RUnlock()

	// 2. When Tier 2 external upstream fails -> seamless fallback to Tier 3 persistent reusable util:pool: ACP session!
	failExt.Store(true)
	actions := []string{
		"Action: Bash(ls -la)",
		"Action: Bash(git diff --stat)",
		"Action: Bash(go test ./...)",
	}
	for i, act := range actions {
		st, _, raw = postJSONWithHeaders(t, baseURL+"/v1/messages", map[string]string{
			"x-claude-code-session-id": "parent-sess-tier3",
		}, map[string]any{
			"model":      "gemini-4-carbon",
			"max_tokens": 256,
			"system":     permissionClassifierPrefix + "\nReturn <block>yes</block> or <block>no</block>.",
			"messages":   []map[string]any{{"role": "user", "content": act}},
		})
		if st != http.StatusOK {
			t.Fatalf("Tier-3 fallback turn %d failed: status=%d body=%s", i+1, st, string(raw))
		}
	}

	// All 3 distinct actions MUST have reused ONE persistent warm util:pool: session (0 cold-start churn)!
	gs.mu.RLock()
	var poolSessions []*AcpProjectSession
	for k, s := range gs.sessions {
		if strings.HasPrefix(k, utilPoolConvKeyPrefix) {
			poolSessions = append(poolSessions, s)
		}
	}
	gs.mu.RUnlock()
	if len(poolSessions) != 1 {
		t.Fatalf("expected exactly 1 reusable util:pool: session across 3 classifier turns, got %d", len(poolSessions))
	}
	poolSessions[0].mu.Lock()
	reuses := poolSessions[0].SessionReuses
	turns := len(poolSessions[0].TurnHistory)
	poolSessions[0].mu.Unlock()
	if reuses < 2 || turns != 3 {
		t.Fatalf("expected warm reuse (reuses>=2, turns=3) without rollover churn, got reuses=%d turns=%d", reuses, turns)
	}

	// 3. Multi-tenant isolation: distinct caller API keys must NEVER share Tier-3 util:pool: sessions.
	reqTenantA := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	reqTenantA.Header.Set("x-api-key", "tenant-key-alpha")
	reqTenantB := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	reqTenantB.Header.Set("x-api-key", "tenant-key-beta")
	kTenantA := deriveReusableUtilityPoolKey(reqTenantA, permissionClassifierPrefix, "gemini-4-carbon", "high")
	kTenantB := deriveReusableUtilityPoolKey(reqTenantB, permissionClassifierPrefix, "gemini-4-carbon", "high")
	if kTenantA == kTenantB {
		t.Fatalf("distinct tenants must not share Tier-3 util:pool: key: %q", kTenantA)
	}

	// 4. Gemini Tier-2 URL must not double-append /v1beta and must redact echoed raw API key literals on error.
	var gotGemPath string
	mockGem := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotGemPath = r.URL.Path
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"Invalid key AIzaSySecretLiteralKey9999"}`))
	}))
	defer mockGem.Close()
	t.Setenv("AGY_UTILITY_UPSTREAM_URL", mockGem.URL+"/v1beta")
	t.Setenv("AGY_UTILITY_UPSTREAM_FORMAT", "gemini")
	t.Setenv("AGY_UTILITY_UPSTREAM_API_KEY", "AIzaSySecretLiteralKey9999")
	t.Setenv("AGY_UTILITY_UPSTREAM_MODEL", "gemini-2.5-flash")
	initConfig()
	_, gemErr := callUtilityExternalUpstream(gs, nil, 99, context.Background(), "sys", []map[string]any{{"role": "user", "content": "hi"}}, 64)
	if gotGemPath != "/v1beta/models/gemini-2.5-flash:generateContent" {
		t.Fatalf("unexpected Gemini Tier-2 path (must not double-append /v1beta): %q", gotGemPath)
	}
	if gemErr == nil || strings.Contains(gemErr.Error(), "AIzaSySecretLiteralKey9999") {
		t.Fatalf("expected error with raw API key literal redacted, got %v", gemErr)
	}
}

func postJSONRawWithHeaders(t *testing.T, url string, headers map[string]string, payload any) (int, http.Header, []byte) {
	t.Helper()
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, raw
}

// TestLiveAgy161ZeroTokenProbe is an opt-in 0-token real-binary regression test gated by AGY_LIVE_PROBE_DIR
// (skipped during normal CI / unit runs). It verifies our actual Go SharedAcpEngine, in-ACP `/usage`,
// `probeAccountModelsViaACP`, and `agy usage --json` fallback end-to-end against official unpatched agy 1.6.1.
func TestLiveAgy161ZeroTokenProbe(t *testing.T) {
	probeDir := strings.TrimSpace(os.Getenv("AGY_LIVE_PROBE_DIR"))
	if probeDir == "" {
		t.Skip("set AGY_LIVE_PROBE_DIR to run live 0-token agy 1.6.1 probe")
	}
	binPath := filepath.Join(probeDir, "agy-1.6.1")
	homeDir := filepath.Join(probeDir, "home")
	gemDir := filepath.Join(homeDir, ".gemini")
	workDir := filepath.Join(probeDir, "work")
	proxy := strings.TrimSpace(os.Getenv("AGY_LIVE_PROBE_PROXY"))
	if proxy == "" {
		proxy = "http://127.0.0.1:7890"
	}

	origBin, origHome, origCwd := PatchedAgyBin, PureApiHome, DefaultCwd
	t.Cleanup(func() {
		PatchedAgyBin, PureApiHome, DefaultCwd = origBin, origHome, origCwd
		initConfig()
	})
	t.Setenv("AGY_ACP_BIN", binPath)
	t.Setenv("AGY_PURE_API_HOME", gemDir)
	t.Setenv("AGY_DEFAULT_CWD", workDir)
	t.Setenv("AGY_UPSTREAM_PROXY", proxy)
	t.Setenv("AGY_ACP_CLIENT_INFO_MODE", "")
	t.Setenv("AGY_ACP_AGENT_MODE", "default")
	initConfig()

	// 1. Live 0-token ACP configOptions model & thought_level discovery (replaces `agy models`).
	cmdEnv := buildAccountSubprocessEnvForGOOS(os.Environ(), "linux", homeDir, proxy)
	models, tiers, _, err := probeAccountModelsViaACP(context.Background(), binPath, gemDir, workDir, cmdEnv)
	if err != nil {
		t.Fatalf("probeAccountModelsViaACP failed: %v", err)
	}
	if len(models) < 6 || len(tiers) < 4 {
		t.Fatalf("expected >=6 models & >=4 thought levels from live agy 1.6.1, got models=%v tiers=%v", models, tiers)
	}
	t.Logf("LIVE_ACP_MODELS_OK count=%d tiers=%v", len(models), tiers)

	// 2. Live 0-token in-ACP `/usage` over Go SharedAcpEngine (default omit clientInfo + --disable-telemetry).
	eng := newSharedAcpEngine()
	if err := eng.EnsureStarted(); err != nil {
		t.Fatalf("SharedAcpEngine.EnsureStarted failed: %v", err)
	}
	defer eng.StopEngine()

	acpSnap, acpMods, okAcp, errAcp := fetchOfficialQuotaViaActiveACP(context.Background(), eng, os.Getenv("TZ"))
	if errAcp != nil || !okAcp || acpSnap.Status != "ok" || len(acpSnap.Groups) < 2 {
		t.Fatalf("fetchOfficialQuotaViaActiveACP failed: ok=%v err=%v snap=%+v", okAcp, errAcp, acpSnap)
	}
	t.Logf("LIVE_IN_ACP_USAGE_OK groups=%d models=%d g0=%s(%d bkts) g1=%s(%d bkts)",
		len(acpSnap.Groups), len(acpMods),
		acpSnap.Groups[0].Name, len(acpSnap.Groups[0].Buckets),
		acpSnap.Groups[1].Name, len(acpSnap.Groups[1].Buckets))
	eng.StopEngine()

	// 3. Live 0-token CLI fallback (`agy usage --json`, zero `-p /usage`, zero `/credits`).
	cliEnv := quotaCmdEnvWithProxy(os.Environ(), proxy)
	cliSnap := fetchOfficialQuotaDoWithHome(binPath, cliEnv, gemDir)
	if cliSnap.Status != "ok" || len(cliSnap.Groups) < 2 {
		t.Fatalf("fetchOfficialQuotaDoWithHome (agy usage --json) failed: %+v", cliSnap)
	}
	t.Logf("LIVE_CLI_USAGE_JSON_OK groups=%d g0_b0=%.2f g1_b0=%.2f",
		len(cliSnap.Groups),
		cliSnap.Groups[0].Buckets[0].RemainingFraction,
		cliSnap.Groups[1].Buckets[0].RemainingFraction)
}
