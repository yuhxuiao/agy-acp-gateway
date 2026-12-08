package cleanroom

import (
	"reflect"
	"strings"
	"testing"
	"unsafe"
)

func TestW3_01_CoWZeroAllocOnCleanTrees(t *testing.T) {
	codec := NewReversibleSessionCodec("w3-01-cow-seed")
	// Seed one token so codec.IsEmpty() is false and RestoreMap/RestoreValue actually traverse the tree.
	encodedSeed := codec.EncodeOutboundText("<claude_meta>keep</claude_meta> Roo Code")
	if encodedSeed == "" || codec.IsEmpty() {
		t.Fatalf("expected non-empty codec after seeding")
	}

	cleanSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"path":    map[string]any{"type": "string", "description": "Workspace file path inside /root/app/room"},
			"options": []any{"fast", "strict", 42},
			"tags":    []string{"alpha", "beta"},
		},
		"required": []any{"path"},
	}

	// 1. EncodeMap on clean tree returns the exact same map pointer (CoW, 0 map/slice allocs).
	encOut := codec.EncodeMap(cleanSchema)
	if reflect.ValueOf(encOut).Pointer() != reflect.ValueOf(cleanSchema).Pointer() {
		t.Fatalf("EncodeMap allocated a new map for clean input")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = codec.EncodeMap(cleanSchema)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs on clean EncodeMap, got %.2f", allocs)
	}

	// 2. RestoreMap on clean tree returns the exact same map pointer with 0 allocs.
	restOut := codec.RestoreMap(cleanSchema)
	if reflect.ValueOf(restOut).Pointer() != reflect.ValueOf(cleanSchema).Pointer() {
		t.Fatalf("RestoreMap allocated a new map for clean input")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = codec.RestoreMap(cleanSchema)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs on clean RestoreMap, got %.2f", allocs)
	}

	// 3. SanitizeStructuredValue on clean tree returns the exact same map pointer with 0 allocs.
	sanOut := SanitizeStructuredValue(cleanSchema, nil).(map[string]any)
	if reflect.ValueOf(sanOut).Pointer() != reflect.ValueOf(cleanSchema).Pointer() {
		t.Fatalf("SanitizeStructuredValue allocated a new map for clean input")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = SanitizeStructuredValue(cleanSchema, nil)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs on clean SanitizeStructuredValue, got %.2f", allocs)
	}

	// 4. Mutated nested child allocates ONLY along the mutated path, preserving input immutability
	// and sharing unchanged sibling maps/slices.
	cleanSibling := map[string]any{"untouched": "value", "nums": []any{1, 2, 3}}
	dirtyTree := map[string]any{
		"clean": cleanSibling,
		"dirty": map[string]any{
			"list": []any{"plain", "use Roo Code here"},
		},
	}
	encDirty := codec.EncodeMap(dirtyTree)
	if reflect.ValueOf(encDirty).Pointer() == reflect.ValueOf(dirtyTree).Pointer() {
		t.Fatal("EncodeMap must allocate a new root map when a nested child changes")
	}
	if reflect.ValueOf(encDirty["clean"]).Pointer() != reflect.ValueOf(cleanSibling).Pointer() {
		t.Fatal("EncodeMap should reuse unchanged sibling subtree without cloning")
	}
	// Original input must remain unmutated.
	origList := dirtyTree["dirty"].(map[string]any)["list"].([]any)
	if origList[1] != "use Roo Code here" {
		t.Fatalf("original tree mutated: %v", origList[1])
	}
	restDirty := codec.RestoreMap(encDirty)
	if !reflect.DeepEqual(restDirty, dirtyTree) {
		t.Fatalf("RestoreMap roundtrip mismatch:\ngot:  %#v\nwant: %#v", restDirty, dirtyTree)
	}

	// 5. Map key rename path (EncodeMap + RestoreMap) preserves all keys cleanly.
	keyRenameMap := map[string]any{
		"Roo Code":  "val1",
		"Kilo Code": "val2",
		"normal":    "val3",
	}
	encKeys := codec.EncodeMap(keyRenameMap)
	if len(encKeys) != 3 {
		t.Fatalf("expected 3 encoded keys, got %d: %#v", len(encKeys), encKeys)
	}
	if _, leaked := encKeys["Roo Code"]; leaked {
		t.Fatalf("expected Roo Code key to be encoded: %#v", encKeys)
	}
	restKeys := codec.RestoreMap(encKeys)
	if !reflect.DeepEqual(restKeys, keyRenameMap) {
		t.Fatalf("key rename roundtrip mismatch:\ngot:  %#v\nwant: %#v", restKeys, keyRenameMap)
	}

	// 6. SanitizeStructuredValue on []map[string]any clean vs dirty.
	cleanSlice := []map[string]any{{"a": "clean"}, {"b": "also clean"}}
	sanSlice := SanitizeStructuredValue(cleanSlice, nil).([]map[string]any)
	if unsafe.SliceData(sanSlice) != unsafe.SliceData(cleanSlice) {
		t.Fatal("expected clean []map[string]any to reuse backing array")
	}
}

func TestW3_01_TightenedStemPrefilter(t *testing.T) {
	noMatch := []string{
		"/root/workspace/project/main.go",
		"root directory",
		"conference room 42",
		"broomstick",
		"proof of concept",
		"kilobyte",
		"kilogram",
		"kilometer",
		"128kilobytes",
		"roo",
		"kilo",
		"roo123",
		"kilo2",
	}
	for _, s := range noMatch {
		if hasSensitivePathPhraseStem(s) {
			t.Errorf("expected hasSensitivePathPhraseStem(%q) == false, got true", s)
		}
	}

	mustMatchStem := []string{
		"Roo Code",
		"Roo_Code",
		"Roo-Code",
		"roo/settings",
		"roo.config",
		"Kilo Code",
		"Kilo_Code",
		"Kilo-Code",
		"kilo/settings",
		"kilo.config",
	}
	for _, s := range mustMatchStem {
		if !hasSensitivePathPhraseStem(s) {
			t.Errorf("expected hasSensitivePathPhraseStem(%q) == true, got false", s)
		}
	}

	codec := NewReversibleSessionCodec("w3-01-stem")
	for _, phrase := range []string{"Roo Code", "Roo_Code", "Roo-Code", "Kilo Code", "Kilo_Code", "Kilo-Code"} {
		in := "path/to/" + phrase + "/file.txt"
		enc := codec.EncodeOutboundText(in)
		if enc == in || strings.Contains(enc, phrase) {
			t.Fatalf("expected %q to be encoded, got %q", phrase, enc)
		}
		if got := codec.RestoreText(enc); got != in {
			t.Fatalf("roundtrip failed for %q: got %q want %q", phrase, got, in)
		}
	}
}

func TestW3_01_SIMDRestoreTextAndEdgeCases(t *testing.T) {
	codec := NewReversibleSessionCodec("w3-01-simd-restore")
	tagInput := `<claude_block attr="1">hello</claude_block>`
	segInput := "check Roo Code and Kilo-Code now"
	encTag := codec.EncodeOutboundText(tagInput)
	encSeg := codec.EncodeOutboundText(segInput)

	// Extract a registered token to test tricky boundary combinations.
	segIdx := strings.Index(encSeg, "wsseg_")
	if segIdx < 0 {
		t.Fatalf("expected wsseg_ token in %q", encSeg)
	}
	tok := encSeg[segIdx : segIdx+reversibleTokenLen]

	// 1. Prefilter fast-path: contains "ws" (aws, news, ws_bridge) but no wsseg_/wstag_ -> 0 allocs.
	noTok := "aws news rows windows ws_bridge ws_call_tool " + strings.Repeat("ws ", 50)
	if got := codec.RestoreText(noTok); got != noTok {
		t.Fatalf("unexpected mutation on non-token string: %q", got)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = codec.RestoreText(noTok)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs for prefiltered RestoreText, got %.2f", allocs)
	}

	// 2. Adjacent "ws" prefix, fake/unregistered tokens, truncated prefix before real token.
	tricky := "wsws" + tok + " wsseg_deadbeef wsseg_1234" + tok + " " + encTag + " tail_wsseg_12"
	want := "wswsRoo Code wsseg_deadbeef wsseg_1234Roo Code " + tagInput + " tail_wsseg_12"
	if got := codec.RestoreText(tricky); got != want {
		t.Fatalf("tricky RestoreText mismatch:\ngot:  %q\nwant: %q", got, want)
	}
}

func TestW3_01_ReadOnlyHistorySeeding(t *testing.T) {
	codec := NewReversibleSessionCodec("w3-01-seed-ro")
	msgs := []map[string]any{
		{"role": "user", "content": "Inspect <claude_note>alpha</claude_note> in Roo Code"},
		{
			"role": "assistant",
			"content": []any{
				map[string]any{"type": "text", "text": "Opening Kilo-Code workspace"},
				map[string]any{"type": "tool_use", "id": "c1", "name": "Read", "input": map[string]any{
					"path": "/opt/Augment_Code/cfg.json",
				}},
				// Image block data should be skipped by read-only seeder.
				map[string]any{"type": "image", "data": "<roo_ignored>should_not_seed</roo_ignored>"},
			},
		},
		{
			"role": "user",
			"content": []any{
				map[string]any{
					"type":        "tool_result",
					"tool_use_id": "c1",
					"content": []any{
						map[string]any{"type": "text", "text": "<codex_result>ok</codex_result>"},
					},
				},
			},
		},
	}

	codec.SeedConversationMessages("System with DeepSeek Harness", msgs, true)
	if !codec.IsHistorySeeded() {
		t.Fatal("expected IsHistorySeeded == true")
	}

	// Verify seeded items roundtrip cleanly on a fresh codec vs seeded codec.
	probe := NewReversibleSessionCodec("w3-01-seed-ro")
	for _, sample := range []string{
		"<claude_note>x</claude_note>",
		"Roo Code",
		"Kilo-Code",
		"Augment_Code",
		"<codex_result>y</codex_result>",
		"DeepSeek Harness",
	} {
		enc := probe.EncodeOutboundText(sample)
		if got := codec.RestoreText(enc); got != sample {
			t.Fatalf("seeded codec failed to restore %q (encoded=%q): got %q", sample, enc, got)
		}
	}

	// Verify skipped image block tag was NOT seeded.
	imgEnc := probe.EncodeOutboundText("<roo_ignored>x</roo_ignored>")
	if got := codec.RestoreText(imgEnc); got == "<roo_ignored>x</roo_ignored>" {
		t.Fatalf("image block content should not be seeded into reversible codec")
	}
}

func BenchmarkW3_01_RestoreMapClean(b *testing.B) {
	codec := NewReversibleSessionCodec("bench-seed")
	_ = codec.EncodeOutboundText("Roo Code")
	args := map[string]any{
		"file_path": "/workspace/src/server/handler.go",
		"offset":    1,
		"limit":     200,
		"flags":     []any{"read", "utf8"},
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = codec.RestoreMap(args)
	}
}

func BenchmarkW3_01_RestoreTextCleanWithWS(b *testing.B) {
	codec := NewReversibleSessionCodec("bench-seed")
	_ = codec.EncodeOutboundText("Roo Code")
	text := strings.Repeat("aws news rows windows ws_bridge ws_call_tool ", 40)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = codec.RestoreText(text)
	}
}

func BenchmarkW3_09_SanitizeOutboundText_1_5MB(b *testing.B) {
	var sb strings.Builder
	sb.Grow(1536*1024 + 4096)
	chunk := "func processWorkspaceDelta(ctx context.Context, path string) error { return nil }\n"
	for sb.Len() < 1500*1024 {
		sb.WriteString(chunk)
	}
	sb.WriteString("Use Codex CLI workspace rules in /workspace/.codex/config.toml.\n")
	payload := sb.String()
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = SanitizeOutboundText(payload, nil)
	}
}

func BenchmarkW3_09_Codec_EncodeMap_CoW(b *testing.B) {
	codec := NewReversibleSessionCodec("w3-09-bench")
	cleanMap := map[string]any{
		"file_path": "/workspace/internal/server/handler.go",
		"offset":    1,
		"limit":     200,
		"flags":     []any{"read", "utf8"},
	}
	dirtyMap := map[string]any{
		"file_path": "/workspace/.codex/config.toml",
		"note":      "Check <codex_ctx>context</codex_ctx> in workspace",
		"limit":     200,
	}
	b.Run("Clean", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = codec.EncodeMap(cleanMap)
		}
	})
	b.Run("Dirty", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = codec.EncodeMap(dirtyMap)
		}
	})
}

func BenchmarkW3_09_Codec_RestoreMap_And_RestoreText(b *testing.B) {
	codec := NewReversibleSessionCodec("w3-09-restore")
	encodedTag := codec.EncodeOutboundText("<codex_ctx>val</codex_ctx>")
	cleanArgs := map[string]any{
		"file_path": "/workspace/src/app.go",
		"offset":    10,
		"limit":     150,
		"nested":    map[string]any{"mode": "strict", "retry": false},
	}
	dirtyArgs := map[string]any{
		"file_path": "/workspace/src/app.go",
		"snippet":   "prefix " + encodedTag + " suffix",
	}
	b.Run("RestoreMap_Clean", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = codec.RestoreMap(cleanArgs)
		}
	})
	b.Run("RestoreMap_Dirty", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = codec.RestoreMap(dirtyArgs)
		}
	})
	b.Run("RestoreText_Hit", func(b *testing.B) {
		text := strings.Repeat("normal prose segment ", 20) + encodedTag + " trailing prose"
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = codec.RestoreText(text)
		}
	})
}

func BenchmarkW3_09_Codec_SeedConversationStrings(b *testing.B) {
	sys := strings.Repeat("Follow clean workspace engineering guidelines.\n", 80)
	msgs := make([]string, 64)
	for i := range msgs {
		msgs[i] = strings.Repeat("func handleTurn(ctx context.Context) error { return nil }\n", 20)
	}
	msgs[32] = "Inspect <codex_ctx>block</codex_ctx> in /workspace/.codex/config.toml."
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := NewReversibleSessionCodec("w3-09-seed")
		c.SeedConversationStrings(sys, msgs, false)
	}
}
