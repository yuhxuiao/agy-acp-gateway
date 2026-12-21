package protocol

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func TestModelRegistryAndPricing(t *testing.T) {
	sel := ResolveRequestedModel("claude-sonnet-4-5-thinking", map[string]any{})
	if sel.Model == nil || sel.Tier != "medium" {
		t.Fatalf("unexpected selection: %+v", sel)
	}
	priced := PriceUsage(GetModel("gemini-4-hydrogen"), 1000, 10000, 500, 100, 0)
	if priced.CostUsd <= 0 || priced.SavedUsd <= 0 {
		t.Fatalf("expected positive pricing and savings: %+v", priced)
	}
	retiredPriced := PriceUsage(GetModelOrRetired("gemini-3.8-flash"), 1000, 10000, 500, 100, 0)
	if retiredPriced.CostUsd <= 0 || retiredPriced.SavedUsd <= 0 {
		t.Fatalf("expected positive historical pricing for retired gemini-3.8-flash: %+v", retiredPriced)
	}
}

func TestClientIdentityAndToolCatalogDelta(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	req.Header.Set("User-Agent", "claude-cli/2.0")
	id := DetectClientIdentity(req, nil, "sid:test:u:1", "", "", nil)
	if id.ID != "claude_code" || id.Protocol != "Messages" || !id.Known {
		t.Fatalf("unexpected client identity: %+v", id)
	}

	oldCat := []ToolDef{{Name: "Read", McpName: McpToolName("Read"), Description: "read file"}}
	newCat := []ToolDef{
		oldCat[0],
		{Name: "mcp__claude_code__Edit", OutboundAlias: "mcp__ws_agent__Edit", McpName: McpToolName("mcp__claude_code__Edit"), Description: "edit file"},
	}
	if ToolCatalogNeedsRollover(true, oldCat, ToolCatalogFingerprint(oldCat), newCat) {
		t.Fatal("mounted ws-bridge session must not roll over on added tool")
	}
	notice, added, removed, changed := BuildToolDeltaNotice(oldCat, newCat, map[string]bool{"Read": true})
	if len(added) != 1 || len(removed) != 0 || len(changed) != 0 || !strings.Contains(notice, "mcp__ws_agent__Edit") {
		t.Fatalf("unexpected delta notice=%q added=%v", notice, added)
	}
}

func TestMcpToolNameFitsAgy64CharLimit(t *testing.T) {
	validRe := regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	cases := []string{
		"",
		"Read",
		strings.Repeat("a", 34), // exact ws-bridge max clean length
		strings.Repeat("b", 35),
		"mcp__ssh-mcp-server__execute-command", // 36 chars (prod failure)
		"mcp__dbx__dbx_execute_redis_command",  // 35 chars
		strings.Repeat("very_long_tool_name_", 5) + "alpha",
		strings.Repeat("very_long_tool_name_", 5) + "beta",
		"中文工具名称_with spaces/and:symbols!@#",
	}
	seenWs := make(map[string]string, len(cases))
	seenDsh := make(map[string]string, len(cases))
	for _, hostName := range cases {
		wsName := McpToolName(hostName)
		fullWs := "mcp_" + gwcfg.McpBridgeName + "_" + wsName
		if len(fullWs) > 64 || !validRe.MatchString(fullWs) {
			t.Fatalf("ws-bridge full tool name invalid for %q: %q (len=%d)", hostName, fullWs, len(fullWs))
		}
		if prev, dup := seenWs[wsName]; dup && prev != hostName {
			t.Fatalf("ws-bridge collision between %q and %q -> %q", prev, hostName, wsName)
		}
		seenWs[wsName] = hostName

		dshName := LegacyDshMcpNameFromWs(wsName)
		fullDsh := "mcp_" + gwcfg.LegacyMcpBridgeName + "_" + dshName
		if len(fullDsh) > 64 || !validRe.MatchString(fullDsh) {
			t.Fatalf("dsh-bridge full tool name invalid for %q: %q (len=%d)", hostName, fullDsh, len(fullDsh))
		}
		if prev, dup := seenDsh[dshName]; dup && prev != hostName {
			t.Fatalf("dsh-bridge collision between %q and %q -> %q", prev, hostName, dshName)
		}
		seenDsh[dshName] = hostName
	}
}

func TestV245_RetiredModelResolutionAndHistoricalLookup(t *testing.T) {
	// 1. Exact retired ID ending with a tier suffix must NOT trigger tierSuffixRe stripping (ExplicitTier=false).
	sel := ResolveRequestedModel("gpt-oss-120b-medium", map[string]any{})
	if sel.ExplicitTier {
		t.Fatalf("ResolveRequestedModel(gpt-oss-120b-medium) must keep ExplicitTier=false, got %+v", sel)
	}
	if sel.Model == nil || sel.Model.ID == "" {
		t.Fatalf("expected non-nil replacement model for gpt-oss-120b-medium, got %+v", sel)
	}

	// 2. ModelOrRetiredOrDefault preserves retired metadata & historical pricing for telemetry.
	for _, retiredID := range []string{"gemini-3.8-flash", "gpt-oss-120b-medium", "gemini-4-argon"} {
		m := ModelOrRetiredOrDefault(retiredID)
		if m == nil || m.ID != retiredID {
			t.Fatalf("ModelOrRetiredOrDefault(%q) = %+v, want exact retired model", retiredID, m)
		}
		if priced := PriceUsage(m, 1000, 10000, 500, 100, 0); priced.CostUsd <= 0 {
			t.Fatalf("ModelOrRetiredOrDefault(%q) missing historical pricing: %+v", retiredID, priced)
		}
	}

	// 3. Unknown IDs still fall back to active default model.
	fallback := ModelOrRetiredOrDefault("totally-unknown-model-xyz")
	if fallback == nil || fallback.ID != ModelOrDefault("").ID {
		t.Fatalf("ModelOrRetiredOrDefault(unknown) = %+v, want default %q", fallback, ModelOrDefault("").ID)
	}
}

func TestHeliumDefaultAndServedModel(t *testing.T) {
	prev := RuntimeSettings{RouteClaudeNames: routeClaudeNames, ExposeTierModels: exposeTierModels, DefaultModelID: DefaultModelID}
	t.Cleanup(func() { Configure(prev) })
	Configure(RuntimeSettings{DefaultModelID: "gemini-helium"})
	sel := ResolveRequestedModel("", nil)
	if sel.Explicit || sel.Model.ID != "gemini-helium" || sel.Model.QuotaGroup != "gemini" {
		t.Fatalf("unexpected default selection: %+v", sel)
	}
	if m, tier := ModelFromEnumOrServed(-1, "models/gemini-helium-xhigh"); m != sel.Model || tier != "xhigh" {
		t.Fatalf("unexpected served model: %+v tier=%q", m, tier)
	}
	if m, tier := ModelFromEnumOrServed(-1, "gemini-4-helium"); m != sel.Model || tier != "" {
		t.Fatalf("unexpected gemini-4-helium served model: %+v tier=%q", m, tier)
	}
	if m, tier := ModelFromEnumOrServed(-1, "models/gemini-4-helium-high"); m != sel.Model || tier != "high" {
		t.Fatalf("unexpected gemini-4-helium-high served model: %+v tier=%q", m, tier)
	}
	if s := ResolveRequestedModel("gemini-4-helium-xhigh", nil); !s.Explicit || s.Model != sel.Model || s.Tier != "xhigh" {
		t.Fatalf("unexpected gemini-4-helium-xhigh resolution: %+v", s)
	}
}
