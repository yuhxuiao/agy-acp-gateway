package protocol

import (
	"strings"
	"sync/atomic"
	"testing"
)

func TestPopulateToolDefDigestsAndSystemPromptDeltaPruned(t *testing.T) {
	cat := []ToolDef{
		{
			Name:        "Write",
			McpName:     McpToolName("Write"),
			Description: "Write content to file",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path":    map[string]any{"type": "string"},
					"content": map[string]any{"type": "string"},
				},
				"required": []string{"content", "path"},
			},
		},
		{
			Name:        "Read",
			McpName:     McpToolName("Read"),
			Description: "Read file contents",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path": map[string]any{"type": "string"},
				},
				"required": []string{"path"},
			},
		},
	}

	wantFp, wantDigests := ToolCatalogFingerprintAndDigests(cat)
	gotFp, gotDigests := PopulateToolDefDigests(cat)
	if gotFp != wantFp {
		t.Fatalf("PopulateToolDefDigests fp mismatch: got %q want %q", gotFp, wantFp)
	}
	if len(gotDigests) != len(wantDigests) {
		t.Fatalf("digest count mismatch: got %d want %d", len(gotDigests), len(wantDigests))
	}
	for i := range wantDigests {
		if gotDigests[i] != wantDigests[i] {
			t.Fatalf("digest[%d] mismatch: got %q want %q", i, gotDigests[i], wantDigests[i])
		}
	}

	// Verify cachedDigest is invalidated if Name or Description changes on a copied ToolDef.
	copied := cat[0]
	copied.Name = "WriteRenamed"
	renamedDigest := ToolDefDigest(copied)
	if !strings.HasPrefix(renamedDigest, "WriteRenamed\x00Write content to file\x00") {
		t.Fatalf("expected renamed ToolDef to recompute digest, got %q", renamedDigest)
	}
	copied2 := cat[0]
	copied2.Description = "Updated description"
	descDigest := ToolDefDigest(copied2)
	if !strings.HasPrefix(descDigest, "Write\x00Updated description\x00") {
		t.Fatalf("expected description-updated ToolDef to recompute digest, got %q", descDigest)
	}

	// Verify SystemPromptDelta fast-exits without calling pruneFn when oldSys == newSys.
	var pruneCalls atomic.Int32
	pruneFn := func(s string) string {
		pruneCalls.Add(1)
		return s
	}
	if delta := SystemPromptDelta("same prompt\nline 2", "same prompt\nline 2", pruneFn); delta != "" {
		t.Fatalf("expected empty delta for identical prompts, got %q", delta)
	}
	if pruneCalls.Load() != 0 {
		t.Fatalf("expected 0 pruneFn calls on identical oldSys==newSys fast-exit, got %d", pruneCalls.Load())
	}

	// Verify SystemPromptDeltaPruned matches SystemPromptDelta on already-pruned inputs.
	oldP := "Rule 1\nRule 2\nRule 3"
	newP := "Rule 1\nRule 2 updated\nRule 3\nRule 4"
	gotPruned := SystemPromptDeltaPruned(oldP, newP)
	gotViaDelta := SystemPromptDelta(oldP, newP, func(s string) string { return s })
	if gotPruned != gotViaDelta {
		t.Fatalf("SystemPromptDeltaPruned mismatch:\n got: %q\nwant: %q", gotPruned, gotViaDelta)
	}
	if !strings.Contains(gotPruned, "Rule 2 updated") || !strings.Contains(gotPruned, "Rule 4") || !strings.Contains(gotPruned, "Rule 2") {
		t.Fatalf("expected added and removed lines in delta, got %q", gotPruned)
	}
	if SystemPromptDeltaPruned(oldP, oldP) != "" {
		t.Fatal("expected empty delta for identical already-pruned prompts")
	}
}
