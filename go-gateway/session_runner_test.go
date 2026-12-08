package main

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"
)

func TestEphemeralMaphashFingerprintsAndLazyReqFpContext(t *testing.T) {
	tools := []ToolDef{
		{
			Name:        "Read",
			McpName:     mcpToolName("Read"),
			Description: "Read a file",
			Parameters:  map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"type": "string"}}},
		},
	}
	msgsA := []map[string]any{
		{"role": "user", "content": []any{map[string]any{"type": "text", "text": "hello world", "cache_control": map[string]any{"type": "ephemeral"}}}},
		{"role": "assistant", "content": []any{
			map[string]any{"type": "thinking", "thinking": "internal thought 1"},
			map[string]any{"type": "text", "text": "reply"},
		}, "reasoning_content": "rc1"},
	}
	msgsB := []map[string]any{
		{"role": "user", "content": []any{map[string]any{"type": "text", "text": "hello world"}}},
		{"role": "assistant", "content": []any{
			map[string]any{"type": "redacted_thinking", "data": "xyz"},
			map[string]any{"type": "text", "text": "reply"},
		}, "reasoning": "r2"},
	}
	msgsEdited := []map[string]any{
		{"role": "user", "content": []any{map[string]any{"type": "text", "text": "hello edited"}}},
	}

	reqA := computeTurnRequestFingerprint("gemini-4-neon", "xhigh", "Primary working directory: /tmp", tools, msgsA)
	reqB := computeTurnRequestFingerprint("gemini-4-neon", "xhigh", "Primary working directory: /tmp", tools, msgsB)
	reqEdited := computeTurnRequestFingerprint("gemini-4-neon", "xhigh", "Primary working directory: /tmp", tools, msgsEdited)
	if len(reqA) != 32 {
		t.Fatalf("expected 32-char (128-bit) hex ephemeral reqFp, got len=%d (%q)", len(reqA), reqA)
	}
	if reqA != reqB {
		t.Fatalf("ephemeral reqFp must ignore volatile thinking/cache_control/reasoning fields: %q != %q", reqA, reqB)
	}
	if reqA == reqEdited {
		t.Fatal("ephemeral reqFp must change when visible message text changes")
	}

	histA := computeMessagesSliceFingerprint(msgsA)
	histB := computeMessagesSliceFingerprint(msgsB)
	histEdited := computeMessagesSliceFingerprint(msgsEdited)
	if len(histA) != 32 {
		t.Fatalf("expected 32-char (128-bit) hex ephemeral cancelledHistoryFp, got len=%d (%q)", len(histA), histA)
	}
	if histA != histB {
		t.Fatalf("ephemeral cancelledHistoryFp must ignore volatile fields: %q != %q", histA, histB)
	}
	if histA == histEdited {
		t.Fatal("ephemeral cancelledHistoryFp must change when visible message text changes")
	}

	// Verify SQLite-persisted computeFirstUserFingerprint remains deterministic SHA-256 (16 hex chars from shortSha256).
	firstFp := computeFirstUserFingerprint(msgsA)
	wantFirstFp := shortSha256("user:hello world")
	if firstFp != wantFirstFp {
		t.Fatalf("computeFirstUserFingerprint must remain deterministic SHA-256: got %q want %q", firstFp, wantFirstFp)
	}

	// Verify lazy request fingerprint context helpers defer computation until resolved and cache once.
	var calls atomic.Int32
	lazyFn := sync.OnceValue(func() string {
		calls.Add(1)
		return reqA
	})
	ctx := withLazyRequestFingerprint(context.Background(), lazyFn)
	if !hasLazyRequestFingerprint(ctx) {
		t.Fatal("expected hasLazyRequestFingerprint(ctx) == true")
	}
	if calls.Load() != 0 {
		t.Fatalf("lazy reqFp provider must not run eagerly, got %d calls", calls.Load())
	}
	if got := resolveRequestFingerprintFromContext(ctx); got != reqA {
		t.Fatalf("resolveRequestFingerprintFromContext = %q, want %q", got, reqA)
	}
	if got := resolveRequestFingerprintFromContext(ctx); got != reqA {
		t.Fatalf("second resolveRequestFingerprintFromContext = %q, want %q", got, reqA)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected lazy OnceValue provider invoked exactly once, got %d", calls.Load())
	}

	// Explicit withRequestFingerprint takes precedence over lazy provider.
	var neverCalled atomic.Int32
	ctxExplicit := withLazyRequestFingerprint(withRequestFingerprint(context.Background(), "explicit-fp"), func() string {
		neverCalled.Add(1)
		return "lazy-fp"
	})
	if got := resolveRequestFingerprintFromContext(ctxExplicit); got != "explicit-fp" || neverCalled.Load() != 0 {
		t.Fatalf("expected explicit reqFp to win without calling lazy provider: got=%q calls=%d", got, neverCalled.Load())
	}
}

func TestFormatParkedToolResultTextWithBoundPreTruncationAndBase64Strip(t *testing.T) {
	origMax := McpToolResultMaxBytes
	McpToolResultMaxBytes = 4096
	t.Cleanup(func() { McpToolResultMaxBytes = origMax })

	// 1. Inline base64 image (>500 bytes) is stripped before pre-bounding.
	b64Payload := "data:image/png;base64," + strings.Repeat("A", 800)
	trImg := ToolResultInput{
		ToolCallID: "call-b64",
		Content:    "PREFIX " + b64Payload + " SUFFIX",
	}
	gotImg := formatParkedToolResultTextWithBound(trImg, nil, "OK", effectiveMcpToolResultMaxBytes()+parkedMcpPreboundHeadroomBytes)
	if strings.Contains(gotImg, "AAAA") || !strings.Contains(gotImg, "[base64 image omitted]") {
		t.Fatalf("expected inline base64 image stripped, got %q", gotImg)
	}
	if !strings.Contains(gotImg, "PREFIX") || !strings.Contains(gotImg, "SUFFIX") {
		t.Fatalf("expected surrounding text preserved, got %q", gotImg)
	}

	// 2. Oversized UTF-8 multi-byte payload is pre-bounded to maxBytes+2048 before sanitization/encoding,
	//    preserves valid UTF-8 boundaries, preserves SystemTail, and produces a clean final clamp in HandleMcpHTTP.
	hugeUTF8 := "HEAD_BEGIN:" + strings.Repeat("中", 40000) + ":TAIL_CURSOR_END"
	sysTail := "[Turn Constraint: keep answer concise]"
	codec := NewReversibleSessionCodec("parked-bound-tenant")
	preboundLimit := effectiveMcpToolResultMaxBytes() + parkedMcpPreboundHeadroomBytes
	preformatted := formatParkedToolResultTextWithBound(
		ToolResultInput{ToolCallID: "call-huge", Content: hugeUTF8, SystemTail: sysTail},
		codec,
		"OK",
		preboundLimit,
	)
	if !utf8.ValidString(preformatted) {
		t.Fatal("preformatted parked tool text split a UTF-8 rune")
	}
	if len(preformatted) > preboundLimit+len(sysTail)+64 {
		t.Fatalf("expected preformatted text bounded near %d+tail, got %d bytes", preboundLimit, len(preformatted))
	}
	if !strings.HasPrefix(preformatted, "HEAD_BEGIN:") {
		t.Fatalf("expected HEAD_BEGIN preserved, got prefix %q", preformatted[:32])
	}
	if !strings.Contains(preformatted, ":TAIL_CURSOR_END") || !strings.HasSuffix(preformatted, sysTail) {
		t.Fatalf("expected tail cursor and SystemTail preserved, got tail %q", preformatted[len(preformatted)-80:])
	}

	// Final exact clamp in HandleMcpHTTP path keeps valid UTF-8, single truncation marker, <= maxBytes, and preserves head + SystemTail.
	resObj := map[string]any{
		"content": []map[string]any{{"type": "text", "text": preformatted}},
		"isError": false,
	}
	finalObj, _, finalLen := preboundMcpToolResult(resObj, effectiveMcpToolResultMaxBytes())
	finalTxt := finalObj["content"].([]map[string]any)[0]["text"].(string)
	if finalLen > effectiveMcpToolResultMaxBytes() || len(finalTxt) > effectiveMcpToolResultMaxBytes() {
		t.Fatalf("final clamped text len=%d exceeds limit %d", len(finalTxt), effectiveMcpToolResultMaxBytes())
	}
	if !utf8.ValidString(finalTxt) {
		t.Fatal("final clamped text split a UTF-8 rune")
	}
	if !strings.HasPrefix(finalTxt, "HEAD_BEGIN:") || !strings.HasSuffix(finalTxt, sysTail) {
		t.Fatalf("final clamped text lost head or SystemTail")
	}
	if cnt := strings.Count(finalTxt, "bytes to preserve structure] ..."); cnt != 1 {
		t.Fatalf("expected exactly 1 truncation marker after final clamp, got %d", cnt)
	}

	// 3. maxRawBytes=0 disables pre-bounding (preserving fallback ACP prompt path).
	unbounded := formatParkedToolResultText(ToolResultInput{ToolCallID: "call-unb", Content: hugeUTF8}, nil, "OK")
	if len(unbounded) < 100000 {
		t.Fatalf("expected formatParkedToolResultText (maxRawBytes=0) not to pre-truncate, got len=%d", len(unbounded))
	}
}
