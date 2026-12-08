package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestPruneClientSystemPromptMaphashCacheAndWafInvalidation(t *testing.T) {
	origRulesFile := WafRewriteRulesFile
	tmpRules := filepath.Join(t.TempDir(), "waf_sys_cache.json")
	WafRewriteRulesFile = tmpRules
	resetWafRuleCacheForTest()
	t.Cleanup(func() {
		WafRewriteRulesFile = origRulesFile
		resetWafRuleCacheForTest()
	})

	sysA := "Workspace guideline alpha.\n- sentinel dynamic rule line one two three\nEnd."
	sysB := "Workspace guideline beta.\n- sentinel dynamic rule line one two three\nEnd."

	outA1 := PruneClientSystemPrompt(sysA)
	outA2 := PruneClientSystemPrompt(sysA)
	if outA1 != outA2 {
		t.Fatalf("warm cache hit mismatch: %q != %q", outA1, outA2)
	}
	if !strings.Contains(outA1, "sentinel dynamic rule line one two three") {
		t.Fatalf("expected sentinel before WAF persist, got %q", outA1)
	}

	outB := PruneClientSystemPrompt(sysB)
	if outB == outA1 || !strings.Contains(outB, "guideline beta") {
		t.Fatalf("distinct system prompt collided or returned wrong output: %q", outB)
	}

	// Persisting a dynamic WAF rule in-process must invalidate both wafStatCache and prunedSysCache immediately.
	if err := persistDynamicWafRule("sentinel dynamic rule line one two three", "system"); err != nil {
		t.Fatalf("persistDynamicWafRule: %v", err)
	}
	outA3 := PruneClientSystemPrompt(sysA)
	if strings.Contains(outA3, "sentinel dynamic rule line one two three") {
		t.Fatalf("expected prunedSysCache invalidated immediately after persistDynamicWafRule, got %q", outA3)
	}
}
