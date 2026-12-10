package acp

import (
	"net/http"
	"testing"
)

func TestParseCapabilitiesAndNoticeClassification(t *testing.T) {
	raw := []byte(`{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"resume":{}},"mcpCapabilities":{"http":true}}}`)
	caps, err := ParseCapabilities(raw)
	if err != nil {
		t.Fatalf("ParseCapabilities failed: %v", err)
	}
	if !caps.Load || !caps.Resume || !caps.McpHTTP {
		t.Fatalf("unexpected caps: %+v", caps)
	}
	if caps.SupportsNativeMultimodal() {
		t.Fatalf("expected SupportsNativeMultimodal=false when promptCapabilities omitted: %+v", caps)
	}

	rawBool := []byte(`{"protocolVersion":1,"agentCapabilities":{"promptCapabilities":{"image":true,"audio":true,"embeddedContext":true}}}`)
	capsBool, err := ParseCapabilities(rawBool)
	if err != nil {
		t.Fatalf("ParseCapabilities bool promptCapabilities failed: %v", err)
	}
	if !capsBool.PromptImage || !capsBool.PromptAudio || !capsBool.EmbeddedContext || !capsBool.SupportsNativeMultimodal() {
		t.Fatalf("expected all prompt capabilities true, got %+v", capsBool)
	}

	rawObj := []byte(`{"protocolVersion":1,"agentCapabilities":{"promptCapabilities":{"image": { }, "audio": {"maxBytes": 20971520}, "embeddedContext": true}}}`)
	capsObj, err := ParseCapabilities(rawObj)
	if err != nil {
		t.Fatalf("ParseCapabilities object promptCapabilities failed: %v", err)
	}
	if !capsObj.PromptImage || !capsObj.PromptAudio || !capsObj.EmbeddedContext || !capsObj.SupportsNativeMultimodal() {
		t.Fatalf("expected object prompt capabilities true, got %+v", capsObj)
	}

	rawFalse := []byte(`{"protocolVersion":1,"agentCapabilities":{"promptCapabilities":{"image":true,"audio": false ,"embeddedContext": null }}}`)
	capsFalse, err := ParseCapabilities(rawFalse)
	if err != nil {
		t.Fatalf("ParseCapabilities false/null promptCapabilities failed: %v", err)
	}
	if !capsFalse.PromptImage || capsFalse.PromptAudio || capsFalse.EmbeddedContext || capsFalse.SupportsNativeMultimodal() {
		t.Fatalf("expected false/null prompt capabilities parsed accurately, got %+v", capsFalse)
	}

	v, notice, rest := ClassifyAgyNotice("⚠ "+NoticeNetwork+"\nrecovered ok", false)
	if v != NoticeDrop || notice != NoticeNetwork || rest != "recovered ok" {
		t.Fatalf("unexpected verdict=%v notice=%q rest=%q", v, notice, rest)
	}
}

func TestDetectAntigravitySoftErrorAndRetryAfter(t *testing.T) {
	tosCalled := false
	se := DetectAntigravitySoftError("This service has been disabled in this account", func(string) {
		tosCalled = true
	})
	if !tosCalled || se == nil || se.StatusCode != http.StatusServiceUnavailable || se.ErrorType != "tos_circuit_breaker" {
		t.Fatalf("expected ToS soft error, got %+v tosCalled=%v", se, tosCalled)
	}
	if got := ExtractRetryAfterHeaderValue("retry in 2m 15s"); got != "135" {
		t.Fatalf("expected 135s retry-after, got %q", got)
	}
}

func BenchmarkW3_09_ClassifyAgyNotice_CleanChunk(b *testing.B) {
	chunk := "Here is the updated Go handler implementation with zero-allocation buffer reuse and clean error handling."
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, _, _ := ClassifyAgyNotice(chunk, false)
		if v != NoticeEmit {
			b.Fatalf("unexpected verdict: %v", v)
		}
	}
}
