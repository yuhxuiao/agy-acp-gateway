package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"agy-acp-gateway-go/internal/protocol"
)

type capturedLogEvent struct {
	Category string
	Message  string
	Meta     map[string]any
	RawLine  string
}

type testLogCapture struct {
	mu     sync.Mutex
	events []capturedLogEvent
}

func startTestLogCapture(t *testing.T) *testLogCapture {
	t.Helper()
	cap := &testLogCapture{}
	logMu.Lock()
	prev := logStdoutWriterOverride
	logStdoutWriterOverride = func(line string) {
		ev := parseCapturedLogLine(line)
		cap.mu.Lock()
		cap.events = append(cap.events, ev)
		cap.mu.Unlock()
	}
	logMu.Unlock()
	t.Cleanup(func() {
		logMu.Lock()
		logStdoutWriterOverride = prev
		logMu.Unlock()
	})
	return cap
}

func parseCapturedLogLine(line string) capturedLogEvent {
	trimmed := strings.TrimRight(line, "\r\n")
	ev := capturedLogEvent{RawLine: trimmed}
	// Format: [ts] [CATEGORY] message {json}
	firstClose := strings.IndexByte(trimmed, ']')
	if firstClose < 0 || firstClose+3 >= len(trimmed) {
		return ev
	}
	rest := trimmed[firstClose+1:]
	rest = strings.TrimPrefix(rest, " [")
	catEnd := strings.IndexByte(rest, ']')
	if catEnd < 0 {
		return ev
	}
	ev.Category = rest[:catEnd]
	body := strings.TrimSpace(rest[catEnd+1:])
	// Find trailing JSON object if present.
	if idx := strings.Index(body, " {"); idx >= 0 {
		cand := body[idx+1:]
		var meta map[string]any
		if json.Unmarshal([]byte(cand), &meta) == nil {
			ev.Message = body[:idx]
			ev.Meta = meta
			return ev
		}
	}
	ev.Message = body
	return ev
}

func (c *testLogCapture) Reset() {
	c.mu.Lock()
	c.events = nil
	c.mu.Unlock()
}

func (c *testLogCapture) Snapshot() []capturedLogEvent {
	c.mu.Lock()
	out := append([]capturedLogEvent(nil), c.events...)
	c.mu.Unlock()
	return out
}

func (c *testLogCapture) ByCategory(cat string) []capturedLogEvent {
	snap := c.Snapshot()
	var out []capturedLogEvent
	for _, ev := range snap {
		if ev.Category == cat {
			out = append(out, ev)
		}
	}
	return out
}

func metaInt64(t *testing.T, meta map[string]any, key string) int64 {
	t.Helper()
	v, ok := meta[key]
	if !ok {
		t.Fatalf("missing log meta key %q in %+v", key, meta)
	}
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	default:
		t.Fatalf("log meta key %q has unexpected type %T (%v)", key, v, v)
		return 0
	}
}

func metaString(t *testing.T, meta map[string]any, key string) string {
	t.Helper()
	v, ok := meta[key]
	if !ok {
		t.Fatalf("missing log meta key %q in %+v", key, meta)
	}
	s, ok := v.(string)
	if !ok {
		t.Fatalf("log meta key %q is not string: %T (%v)", key, v, v)
	}
	return s
}

func TestV254_ImageGenTerminalLogsAllProtocolsAndEndpoints(t *testing.T) {
	setLowCgroupMemoryForTest(t)
	StopImageGenEngine()

	origIdleTTL := imageGenIdleTTL
	origMaxRetries := imageGenCapacityMaxRetries
	origBackoffs := imageGenCapacityRetryBackoffs
	origJitter := imageGenCapacityRetryJitterPct
	imageGenIdleTTL = 30 * time.Second
	imageGenCapacityMaxRetries = 2
	imageGenCapacityRetryBackoffs = []time.Duration{5 * time.Millisecond, 10 * time.Millisecond}
	imageGenCapacityRetryJitterPct = 0.20
	t.Cleanup(func() {
		imageGenIdleTTL = origIdleTTL
		imageGenCapacityMaxRetries = origMaxRetries
		imageGenCapacityRetryBackoffs = origBackoffs
		imageGenCapacityRetryJitterPct = origJitter
		StopImageGenEngine()
	})

	gs := NewGatewayServer()
	t.Cleanup(gs.Close)
	h := gs.GatewayOnlyHandler()
	logs := startTestLogCapture(t)

	samplePNG := makeDistinctTestPNG(40, 80, 120)
	sampleB64 := base64.StdEncoding.EncodeToString(samplePNG)
	sampleDataURI := "data:image/png;base64," + sampleB64

	assertNoSensitiveLeak := func(t *testing.T, events []capturedLogEvent, forbidden ...string) {
		t.Helper()
		for _, ev := range events {
			if ev.Category != "HTTP_REQ" && ev.Category != "IMAGEGEN_DONE" &&
				ev.Category != "IMAGEGEN_ERR" && ev.Category != "IMAGEGEN_CAPACITY_RETRY" {
				continue
			}
			for _, bad := range forbidden {
				if bad != "" && strings.Contains(ev.RawLine, bad) {
					t.Fatalf("log event %s leaked forbidden content %q: %s", ev.Category, bad, ev.RawLine)
				}
			}
		}
	}

	t.Run("openai_images_generations_and_edits_done", func(t *testing.T) {
		const secretPrompt = "PRIVATE_PROMPT_GEN_TOKEN_987654"
		logs.Reset()
		body, _ := json.Marshal(map[string]any{
			"model":  "nano-banana-3",
			"prompt": secretPrompt,
		})
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("generations status=%d body=%s", rec.Code, rec.Body.String())
		}

		reqs := logs.ByCategory("HTTP_REQ")
		dones := logs.ByCategory("IMAGEGEN_DONE")
		errs := logs.ByCategory("IMAGEGEN_ERR")
		if len(reqs) != 1 || len(dones) != 1 || len(errs) != 0 {
			t.Fatalf("expected 1 HTTP_REQ + 1 IMAGEGEN_DONE + 0 IMAGEGEN_ERR, got req=%d done=%d err=%d", len(reqs), len(dones), len(errs))
		}
		reqID := metaInt64(t, reqs[0].Meta, "reqId")
		if got := metaInt64(t, dones[0].Meta, "reqId"); got != reqID || reqID <= 0 {
			t.Fatalf("IMAGEGEN_DONE reqId=%d does not pair with HTTP_REQ reqId=%d", got, reqID)
		}
		if got := metaString(t, dones[0].Meta, "protocol"); got != "openai_images" {
			t.Fatalf("protocol=%q want openai_images", got)
		}
		if got := metaString(t, dones[0].Meta, "endpoint"); got != "/v1/images/generations" {
			t.Fatalf("endpoint=%q want /v1/images/generations", got)
		}
		if got := metaString(t, dones[0].Meta, "requestedModel"); got != "nano-banana-3" {
			t.Fatalf("requestedModel=%q want nano-banana-3", got)
		}
		if got := metaString(t, dones[0].Meta, "servedModel"); got != protocol.ImageGenNanoBanana3ModelID {
			t.Fatalf("servedModel=%q want %q", got, protocol.ImageGenNanoBanana3ModelID)
		}
		if got := metaInt64(t, dones[0].Meta, "count"); got != 1 {
			t.Fatalf("count=%d want 1", got)
		}
		if got := metaInt64(t, dones[0].Meta, "totalBytes"); got <= 0 {
			t.Fatalf("totalBytes=%d must be > 0 despite response writer nil-ing Raw", got)
		}
		if got := metaInt64(t, dones[0].Meta, "capacityRetries"); got != 0 {
			t.Fatalf("capacityRetries=%d want 0", got)
		}
		if got := metaInt64(t, dones[0].Meta, "durationMs"); got < 0 {
			t.Fatalf("durationMs=%d must be >= 0", got)
		}
		assertNoSensitiveLeak(t, logs.Snapshot(), secretPrompt, "iVBORw0KGgo", "/tmp/imagegen-")

		// /v1/images/edits
		const secretEditPrompt = "PRIVATE_PROMPT_EDIT_TOKEN_456789"
		logs.Reset()
		editBody, _ := json.Marshal(map[string]any{
			"model":  "gemini-3.1-flash-image",
			"prompt": secretEditPrompt,
			"image":  sampleDataURI,
		})
		reqE := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/edits", bytes.NewReader(editBody))
		reqE.Header.Set("Content-Type", "application/json")
		recE := httptest.NewRecorder()
		h.ServeHTTP(recE, reqE)
		if recE.Code != http.StatusOK {
			t.Fatalf("edits status=%d body=%s", recE.Code, recE.Body.String())
		}
		reqs = logs.ByCategory("HTTP_REQ")
		dones = logs.ByCategory("IMAGEGEN_DONE")
		errs = logs.ByCategory("IMAGEGEN_ERR")
		if len(reqs) != 1 || len(dones) != 1 || len(errs) != 0 {
			t.Fatalf("edits expected 1 HTTP_REQ + 1 IMAGEGEN_DONE + 0 IMAGEGEN_ERR, got req=%d done=%d err=%d", len(reqs), len(dones), len(errs))
		}
		if got := metaInt64(t, dones[0].Meta, "reqId"); got != metaInt64(t, reqs[0].Meta, "reqId") {
			t.Fatalf("edits reqId mismatch")
		}
		if got := metaString(t, dones[0].Meta, "endpoint"); got != "/v1/images/edits" {
			t.Fatalf("edits endpoint=%q want /v1/images/edits", got)
		}
		if got := metaInt64(t, dones[0].Meta, "totalBytes"); got <= 0 {
			t.Fatalf("edits totalBytes=%d must be > 0", got)
		}
		assertNoSensitiveLeak(t, logs.Snapshot(), secretEditPrompt, sampleB64[:16], "input_1.png", "imagegen-")
	})

	t.Run("openai_chat_completions_non_stream_and_stream_done", func(t *testing.T) {
		for _, stream := range []bool{false, true} {
			const secretChatPrompt = "PRIVATE_CHAT_IMAGE_PROMPT_112233"
			logs.Reset()
			payload, _ := json.Marshal(map[string]any{
				"model":  "gemini-nano-banana-3",
				"stream": stream,
				"messages": []any{
					map[string]any{"role": "user", "content": secretChatPrompt},
				},
			})
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions", bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("chat stream=%v status=%d body=%s", stream, rec.Code, rec.Body.String())
			}
			reqs := logs.ByCategory("HTTP_REQ")
			dones := logs.ByCategory("IMAGEGEN_DONE")
			errs := logs.ByCategory("IMAGEGEN_ERR")
			if len(reqs) != 1 || len(dones) != 1 || len(errs) != 0 {
				t.Fatalf("chat stream=%v expected 1 HTTP_REQ + 1 IMAGEGEN_DONE + 0 IMAGEGEN_ERR, got req=%d done=%d err=%d",
					stream, len(reqs), len(dones), len(errs))
			}
			if got := metaInt64(t, dones[0].Meta, "reqId"); got != metaInt64(t, reqs[0].Meta, "reqId") {
				t.Fatalf("chat stream=%v reqId mismatch", stream)
			}
			if got := metaString(t, dones[0].Meta, "protocol"); got != "openai_chat" {
				t.Fatalf("chat stream=%v protocol=%q want openai_chat", stream, got)
			}
			if got := metaString(t, dones[0].Meta, "endpoint"); got != "/v1/chat/completions" {
				t.Fatalf("chat stream=%v endpoint=%q want /v1/chat/completions", stream, got)
			}
			if got := metaInt64(t, dones[0].Meta, "totalBytes"); got <= 0 {
				t.Fatalf("chat stream=%v totalBytes=%d must be > 0 despite writer nil-ing Raw", stream, got)
			}
			if got := metaInt64(t, dones[0].Meta, "count"); got != 1 {
				t.Fatalf("chat stream=%v count=%d want 1", stream, got)
			}
			assertNoSensitiveLeak(t, logs.Snapshot(), secretChatPrompt, "data:image/", "iVBORw0KGgo")
		}
	})

	t.Run("gemini_v1beta_non_stream_and_stream_done", func(t *testing.T) {
		const secretGemPrompt = "PRIVATE_GEMINI_IMAGE_PROMPT_778899"
		gemBody := `{"contents":[{"role":"user","parts":[{"text":"` + secretGemPrompt + `"}]}]}`
		paths := []struct {
			url          string
			wantEndpoint string
		}{
			{"http://127.0.0.1:18890/v1beta/models/gemini-nano-banana-3:generateContent", "/v1beta/models/gemini-nano-banana-3:generateContent"},
			{"http://127.0.0.1:18890/v1beta/models/gemini-nano-banana-3:streamGenerateContent?alt=sse", "/v1beta/models/gemini-nano-banana-3:streamGenerateContent"},
		}
		for _, tc := range paths {
			logs.Reset()
			req := httptest.NewRequest(http.MethodPost, tc.url, strings.NewReader(gemBody))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("gemini %s status=%d body=%s", tc.url, rec.Code, rec.Body.String())
			}
			reqs := logs.ByCategory("HTTP_REQ")
			dones := logs.ByCategory("IMAGEGEN_DONE")
			errs := logs.ByCategory("IMAGEGEN_ERR")
			if len(reqs) != 1 || len(dones) != 1 || len(errs) != 0 {
				t.Fatalf("gemini %s expected 1 HTTP_REQ + 1 IMAGEGEN_DONE + 0 IMAGEGEN_ERR, got req=%d done=%d err=%d",
					tc.url, len(reqs), len(dones), len(errs))
			}
			if got := metaInt64(t, dones[0].Meta, "reqId"); got != metaInt64(t, reqs[0].Meta, "reqId") {
				t.Fatalf("gemini %s reqId mismatch", tc.url)
			}
			if got := metaString(t, dones[0].Meta, "protocol"); got != "gemini_v1beta" {
				t.Fatalf("gemini %s protocol=%q want gemini_v1beta", tc.url, got)
			}
			if got := metaString(t, dones[0].Meta, "endpoint"); got != tc.wantEndpoint {
				t.Fatalf("gemini %s endpoint=%q want %q", tc.url, got, tc.wantEndpoint)
			}
			if got := metaInt64(t, dones[0].Meta, "totalBytes"); got <= 0 {
				t.Fatalf("gemini %s totalBytes=%d must be > 0 despite nil-ing Raw", tc.url, got)
			}
			assertNoSensitiveLeak(t, logs.Snapshot(), secretGemPrompt, "iVBORw0KGgo")
		}
	})

	t.Run("batch_n2_aggregates_capacity_retries_with_reqId", func(t *testing.T) {
		logs.Reset()
		// Without a ":key" suffix, FAKE_IMAGEGEN_503_ONCE keys on imageName so each of the 2 workers fails once and retries once.
		body := `{"model":"gemini-nano-banana-3","prompt":"[FAKE_IMAGEGEN_503_ONCE] batch retry aggregation","n":2}`
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("batch n=2 status=%d body=%s", rec.Code, rec.Body.String())
		}
		reqs := logs.ByCategory("HTTP_REQ")
		retries := logs.ByCategory("IMAGEGEN_CAPACITY_RETRY")
		dones := logs.ByCategory("IMAGEGEN_DONE")
		errs := logs.ByCategory("IMAGEGEN_ERR")
		if len(reqs) != 1 || len(dones) != 1 || len(errs) != 0 {
			t.Fatalf("batch n=2 expected 1 HTTP_REQ + 1 IMAGEGEN_DONE + 0 IMAGEGEN_ERR, got req=%d done=%d err=%d", len(reqs), len(dones), len(errs))
		}
		if len(retries) != 2 {
			t.Fatalf("batch n=2 expected 2 IMAGEGEN_CAPACITY_RETRY events (1 per worker), got %d", len(retries))
		}
		reqID := metaInt64(t, reqs[0].Meta, "reqId")
		for i, rev := range retries {
			if got := metaInt64(t, rev.Meta, "reqId"); got != reqID {
				t.Fatalf("retry[%d] reqId=%d, want %d", i, got, reqID)
			}
		}
		if got := metaInt64(t, dones[0].Meta, "reqId"); got != reqID {
			t.Fatalf("IMAGEGEN_DONE reqId=%d want %d", got, reqID)
		}
		if got := metaInt64(t, dones[0].Meta, "count"); got != 2 {
			t.Fatalf("IMAGEGEN_DONE count=%d want 2", got)
		}
		if got := metaInt64(t, dones[0].Meta, "capacityRetries"); got != 2 {
			t.Fatalf("IMAGEGEN_DONE capacityRetries=%d want 2 (aggregated across n=2 workers)", got)
		}
		if got := metaInt64(t, dones[0].Meta, "totalBytes"); got <= 0 {
			t.Fatalf("IMAGEGEN_DONE totalBytes=%d must be > 0", got)
		}
	})

	t.Run("error_paths_all_protocols_and_redaction_truncation", func(t *testing.T) {
		// 1. /v1/images/generations 503 exhausted
		logs.Reset()
		req1 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
			strings.NewReader(`{"model":"nano-banana-3","prompt":"[FAKE_IMAGEGEN_503_ALWAYS] overload"}`))
		req1.Header.Set("Content-Type", "application/json")
		rec1 := httptest.NewRecorder()
		h.ServeHTTP(rec1, req1)
		if rec1.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d", rec1.Code)
		}
		reqs := logs.ByCategory("HTTP_REQ")
		errs := logs.ByCategory("IMAGEGEN_ERR")
		dones := logs.ByCategory("IMAGEGEN_DONE")
		retries := logs.ByCategory("IMAGEGEN_CAPACITY_RETRY")
		if len(reqs) != 1 || len(errs) != 1 || len(dones) != 0 || len(retries) != 2 {
			t.Fatalf("expected 1 req, 1 err, 0 done, 2 retries; got req=%d err=%d done=%d retry=%d", len(reqs), len(errs), len(dones), len(retries))
		}
		reqID := metaInt64(t, reqs[0].Meta, "reqId")
		if metaInt64(t, errs[0].Meta, "reqId") != reqID ||
			metaInt64(t, errs[0].Meta, "status") != http.StatusServiceUnavailable ||
			metaString(t, errs[0].Meta, "errCode") != "overloaded_error" ||
			metaInt64(t, errs[0].Meta, "capacityRetries") != 2 {
			t.Fatalf("unexpected IMAGEGEN_ERR meta for 503 exhausted: %+v", errs[0].Meta)
		}

		// 2. /v1/chat/completions stream 429 quota
		logs.Reset()
		req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/chat/completions",
			strings.NewReader(`{"model":"gemini-nano-banana-3","stream":true,"messages":[{"role":"user","content":"[FAKE_IMAGEGEN_QUOTA] fail"}]}`))
		req2.Header.Set("Content-Type", "application/json")
		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusTooManyRequests {
			t.Fatalf("expected 429 on chat stream quota, got %d", rec2.Code)
		}
		reqs = logs.ByCategory("HTTP_REQ")
		errs = logs.ByCategory("IMAGEGEN_ERR")
		dones = logs.ByCategory("IMAGEGEN_DONE")
		if len(reqs) != 1 || len(errs) != 1 || len(dones) != 0 {
			t.Fatalf("chat stream err expected 1 req + 1 err + 0 done, got req=%d err=%d done=%d", len(reqs), len(errs), len(dones))
		}
		if metaInt64(t, errs[0].Meta, "status") != http.StatusTooManyRequests ||
			metaString(t, errs[0].Meta, "errCode") != "rate_limit_error" ||
			metaString(t, errs[0].Meta, "protocol") != "openai_chat" {
			t.Fatalf("unexpected chat stream IMAGEGEN_ERR meta: %+v", errs[0].Meta)
		}

		// 3. /v1beta/models/...:generateContent 400 safety
		logs.Reset()
		req3 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/gemini-nano-banana-3:generateContent",
			strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"[FAKE_IMAGEGEN_SAFETY] blocked"}]}]}`))
		req3.Header.Set("Content-Type", "application/json")
		rec3 := httptest.NewRecorder()
		h.ServeHTTP(rec3, req3)
		if rec3.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 on gemini safety, got %d", rec3.Code)
		}
		reqs = logs.ByCategory("HTTP_REQ")
		errs = logs.ByCategory("IMAGEGEN_ERR")
		dones = logs.ByCategory("IMAGEGEN_DONE")
		if len(reqs) != 1 || len(errs) != 1 || len(dones) != 0 {
			t.Fatalf("gemini err expected 1 req + 1 err + 0 done, got req=%d err=%d done=%d", len(reqs), len(errs), len(dones))
		}
		if metaInt64(t, errs[0].Meta, "status") != http.StatusBadRequest ||
			metaString(t, errs[0].Meta, "errCode") != "content_policy_violation" ||
			metaString(t, errs[0].Meta, "protocol") != "gemini_v1beta" {
			t.Fatalf("unexpected gemini IMAGEGEN_ERR meta: %+v", errs[0].Meta)
		}

		// 4. Client disconnect (499) on stream still emits IMAGEGEN_ERR
		logs.Reset()
		cCtx, cancel := context.WithCancel(context.Background())
		cancel()
		req4 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1beta/models/gemini-nano-banana-3:streamGenerateContent?alt=sse",
			strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"draw a cat"}]}]}`)).WithContext(cCtx)
		req4.Header.Set("Content-Type", "application/json")
		rec4 := httptest.NewRecorder()
		h.ServeHTTP(rec4, req4)
		reqs = logs.ByCategory("HTTP_REQ")
		errs = logs.ByCategory("IMAGEGEN_ERR")
		dones = logs.ByCategory("IMAGEGEN_DONE")
		if len(reqs) != 1 || len(errs) != 1 || len(dones) != 0 {
			t.Fatalf("gemini stream cancel expected 1 req + 1 err + 0 done, got req=%d err=%d done=%d", len(reqs), len(errs), len(dones))
		}
		if metaInt64(t, errs[0].Meta, "status") != 499 || metaString(t, errs[0].Meta, "errCode") != "request_cancelled" {
			t.Fatalf("unexpected cancel IMAGEGEN_ERR meta: %+v", errs[0].Meta)
		}

		// 5. Verify redaction BEFORE truncation and strict <=300 rune cap on IMAGEGEN_ERR.
		logs.Reset()
		longMsg := "Authorization: Bearer sk-secret-token-1234567890abcdef " + strings.Repeat("画", 450)
		logImageGenErr(999, "openai_images", "/v1/images/generations", "nano-banana-3", "gemini-nano-banana-3", &imageGenError{
			StatusCode: http.StatusBadGateway,
			ErrType:    "api_error",
			ErrCode:    "image_generation_failed",
			Message:    longMsg,
		}, 1, 42*time.Millisecond)
		errs = logs.ByCategory("IMAGEGEN_ERR")
		if len(errs) != 1 {
			t.Fatalf("expected 1 IMAGEGEN_ERR, got %d", len(errs))
		}
		loggedErr := metaString(t, errs[0].Meta, "error")
		if strings.Contains(loggedErr, "sk-secret-token-1234567890abcdef") {
			t.Fatalf("expected bearer/sk secret to be redacted in IMAGEGEN_ERR: %q", loggedErr)
		}
		if rc := utf8.RuneCountInString(loggedErr); rc > 300 {
			t.Fatalf("expected IMAGEGEN_ERR error <= 300 runes, got %d runes", rc)
		}
	})
}

func TestV254_ImageGenRetryBackoffJitterBounds(t *testing.T) {
	origBackoffs := imageGenCapacityRetryBackoffs
	origJitter := imageGenCapacityRetryJitterPct
	t.Cleanup(func() {
		imageGenCapacityRetryBackoffs = origBackoffs
		imageGenCapacityRetryJitterPct = origJitter
	})

	// 1. Default +/-20% jitter bounds and non-degenerate spread.
	imageGenCapacityRetryBackoffs = []time.Duration{1500 * time.Millisecond, 3 * time.Second}
	imageGenCapacityRetryJitterPct = 0.20

	for attempt, base := range imageGenCapacityRetryBackoffs {
		minAllowed := time.Duration(math.Round(float64(base) * 0.80))
		maxAllowed := time.Duration(math.Round(float64(base) * 1.20))
		seenMin := time.Duration(math.MaxInt64)
		seenMax := time.Duration(-1)
		for i := 0; i < 500; i++ {
			d := imageGenCapacityRetryDelay(attempt)
			if d < 0 || d < minAllowed || d > maxAllowed {
				t.Fatalf("attempt=%d jittered delay %s out of bounds [%s, %s]", attempt, d, minAllowed, maxAllowed)
			}
			if d < seenMin {
				seenMin = d
			}
			if d > seenMax {
				seenMax = d
			}
		}
		if seenMin >= seenMax {
			t.Fatalf("attempt=%d expected jitter variation across 500 samples, got constant %s", attempt, seenMin)
		}
	}

	// 2. Zero or negative base backoff MUST always return 0 (never positive jitter).
	imageGenCapacityRetryBackoffs = []time.Duration{0, -500 * time.Millisecond}
	imageGenCapacityRetryJitterPct = 0.50
	for i := 0; i < 100; i++ {
		if d := imageGenCapacityRetryDelay(0); d != 0 {
			t.Fatalf("zero base backoff must return 0, got %s", d)
		}
		if d := imageGenCapacityRetryDelay(1); d != 0 {
			t.Fatalf("negative base backoff must return 0, got %s", d)
		}
	}

	// 3. Jitter clamping: <=0 / NaN -> exact base; >0.5 -> clamped to 0.5 (never negative).
	imageGenCapacityRetryBackoffs = []time.Duration{1000 * time.Millisecond}
	for _, pct := range []float64{0, -0.3, math.NaN()} {
		imageGenCapacityRetryJitterPct = pct
		for i := 0; i < 50; i++ {
			if d := imageGenCapacityRetryDelay(0); d != 1000*time.Millisecond {
				t.Fatalf("jitterPct=%v expected exact 1s, got %s", pct, d)
			}
		}
	}
	for _, pct := range []float64{0.85, 2.5} {
		imageGenCapacityRetryJitterPct = pct
		for i := 0; i < 200; i++ {
			d := imageGenCapacityRetryDelay(0)
			if d < 500*time.Millisecond || d > 1500*time.Millisecond {
				t.Fatalf("jitterPct=%v must clamp to 0.5 -> [500ms, 1500ms], got %s", pct, d)
			}
		}
	}
}

func TestV254_ImageGenErrorClassificationHygiene(t *testing.T) {
	t.Run("unshadow_outer_model_text_safety_refusal", func(t *testing.T) {
		origPureHome := PureApiHome
		tmpHome := t.TempDir()
		PureApiHome = tmpHome
		t.Cleanup(func() { PureApiHome = origPureHome })

		const safetyText = "I'm sorry, I cannot generate this image because it violates our content policy."

		// Case A: Brain root directory does not exist yet (outer model refused before tool call).
		_, _, errRoot := resolveGeneratedImageInBrainDir("sess-no-root", "", time.Now())
		if errRoot == nil {
			t.Fatal("expected error when brain root does not exist")
		}
		gotRoot := classifyImageGenArtifactResolveError(errRoot, "", nil, safetyText)
		if gotRoot.StatusCode != http.StatusBadRequest || gotRoot.ErrCode != "content_policy_violation" {
			t.Fatalf("missing brain root + safety agentTxt: got %+v, want 400 content_policy_violation", gotRoot)
		}

		// Case B: Brain root exists, session brain directory does not exist.
		brainRoot := filepath.Join(tmpHome, ImageGenAppDataDirName, "brain")
		if err := os.MkdirAll(brainRoot, 0700); err != nil {
			t.Fatal(err)
		}
		_, _, errSess := resolveGeneratedImageInBrainDir("sess-no-dir", "", time.Now())
		if errSess == nil {
			t.Fatal("expected error when session brain dir does not exist")
		}
		gotSess := classifyImageGenArtifactResolveError(errSess, "", nil, safetyText)
		if gotSess.StatusCode != http.StatusBadRequest || gotSess.ErrCode != "content_policy_violation" {
			t.Fatalf("missing session dir + safety agentTxt: got %+v, want 400 content_policy_violation", gotSess)
		}

		// Case C: Session brain directory exists but contains no generated image artifact.
		sid := "sess-empty-dir"
		if err := os.MkdirAll(filepath.Join(brainRoot, sid), 0700); err != nil {
			t.Fatal(err)
		}
		_, _, errEmpty := resolveGeneratedImageInBrainDir(sid, "", time.Now())
		if errEmpty == nil {
			t.Fatal("expected missing artifact error in empty brain dir")
		}
		gotEmpty := classifyImageGenArtifactResolveError(errEmpty, "", nil, safetyText)
		if gotEmpty.StatusCode != http.StatusBadRequest || gotEmpty.ErrCode != "content_policy_violation" {
			t.Fatalf("missing artifact + safety agentTxt: got %+v, want 400 content_policy_violation", gotEmpty)
		}

		// Case D: Non-safety agentTxt with missing artifact stays 502 image_generation_failed.
		gotOther := classifyImageGenArtifactResolveError(errEmpty, "", nil, "Here is a short story instead.")
		if gotOther.StatusCode != http.StatusBadGateway || gotOther.ErrCode != "image_generation_failed" {
			t.Fatalf("non-safety agentTxt: got %+v, want 502 image_generation_failed", gotOther)
		}
	})

	t.Run("never_override_path_security_or_symlink_rejections_or_tool_errors", func(t *testing.T) {
		origPureHome := PureApiHome
		tmpHome := t.TempDir()
		PureApiHome = tmpHome
		t.Cleanup(func() { PureApiHome = origPureHome })

		const safetyText = "Blocked by safety content policy: cannot generate image"
		brainRoot := filepath.Join(tmpHome, ImageGenAppDataDirName, "brain")
		sid := "sess-sec-check"
		sessDir := filepath.Join(brainRoot, sid)
		if err := os.MkdirAll(sessDir, 0700); err != nil {
			t.Fatal(err)
		}

		// 1. Symlink escape reportedPath MUST stay 502 image_artifact_error even if agentTxt looks like safety refusal.
		outsideFile := filepath.Join(tmpHome, "outside.png")
		if err := os.WriteFile(outsideFile, makeDistinctTestPNG(10, 20, 30), 0600); err != nil {
			t.Fatal(err)
		}
		symPath := filepath.Join(sessDir, "escape.png")
		if err := os.Symlink(outsideFile, symPath); err != nil {
			t.Fatal(err)
		}
		_, _, symErr := resolveGeneratedImageInBrainDir(sid, symPath, time.Now())
		if symErr == nil {
			t.Fatal("expected symlink rejection error")
		}
		gotSym := classifyImageGenArtifactResolveError(symErr, symPath, nil, safetyText)
		if gotSym.StatusCode != http.StatusBadGateway || gotSym.ErrCode != "image_artifact_error" {
			t.Fatalf("symlink rejection must NOT be overridden by agentTxt: got %+v, want 502 image_artifact_error", gotSym)
		}
		// 1b. Security/symlink rejection MUST ALSO win even when toolErrs is non-empty (e.g. 503 or whitespace).
		gotSymWith503 := classifyImageGenArtifactResolveError(symErr, symPath, []string{"No capacity available (HTTP 503)"}, safetyText)
		if gotSymWith503.StatusCode != http.StatusBadGateway || gotSymWith503.ErrCode != "image_artifact_error" {
			t.Fatalf("symlink rejection with toolErrs must stay 502 image_artifact_error, got %+v", gotSymWith503)
		}
		gotSymWithBlank := classifyImageGenArtifactResolveError(symErr, symPath, []string{"   "}, safetyText)
		if gotSymWithBlank.StatusCode != http.StatusBadGateway || gotSymWithBlank.ErrCode != "image_artifact_error" {
			t.Fatalf("symlink rejection with blank toolErrs must stay 502 image_artifact_error, got %+v", gotSymWithBlank)
		}

		// 2. Path traversal reportedPath MUST stay 502 image_artifact_error even if agentTxt looks like safety refusal.
		_, _, travErr := resolveGeneratedImageInBrainDir(sid, outsideFile, time.Now())
		if travErr == nil {
			t.Fatal("expected traversal rejection error")
		}
		gotTrav := classifyImageGenArtifactResolveError(travErr, outsideFile, nil, safetyText)
		if gotTrav.StatusCode != http.StatusBadGateway || gotTrav.ErrCode != "image_artifact_error" {
			t.Fatalf("traversal rejection must NOT be overridden by agentTxt: got %+v, want 502 image_artifact_error", gotTrav)
		}

		// 3. Symlinked session brain directory with reportedPath=="" MUST stay 502 image_artifact_error.
		realTargetDir := filepath.Join(tmpHome, "real-outside-dir")
		if err := os.MkdirAll(realTargetDir, 0700); err != nil {
			t.Fatal(err)
		}
		symSid := "sess-sym-dir"
		if err := os.Symlink(realTargetDir, filepath.Join(brainRoot, symSid)); err != nil {
			t.Fatal(err)
		}
		_, _, symDirErr := resolveGeneratedImageInBrainDir(symSid, "", time.Now())
		if symDirErr == nil {
			t.Fatal("expected symlinked brain dir rejection error")
		}
		gotSymDir := classifyImageGenArtifactResolveError(symDirErr, "", nil, safetyText)
		if gotSymDir.StatusCode != http.StatusBadGateway || gotSymDir.ErrCode != "image_artifact_error" {
			t.Fatalf("symlinked brain dir rejection must NOT be overridden by agentTxt: got %+v, want 502 image_artifact_error", gotSymDir)
		}

		// 4. Non-empty toolErrs (503 capacity / 429 quota) MUST NOT be overridden by safety agentTxt
		//    and must not be misclassified even if missing session ID contains "429".
		_, _, errSid429 := resolveGeneratedImageInBrainDir("sess-429-uuid", "", time.Now())
		got503 := classifyImageGenArtifactResolveError(
			errSid429,
			"",
			[]string{"UNAVAILABLE (code 503): No capacity available for model gemini-nano-banana-3 on the server"},
			safetyText,
		)
		if got503.StatusCode != http.StatusServiceUnavailable || got503.ErrCode != "overloaded_error" || !isRetryableImageGenCapacityError(got503) {
			t.Fatalf("503 capacity toolErr must NOT be overridden by agentTxt or sid substring: got %+v", got503)
		}

		got429 := classifyImageGenArtifactResolveError(
			errImageArtifactNotFound,
			"",
			[]string{"image generation quota exceeded: ResourceExhausted"},
			safetyText,
		)
		if got429.StatusCode != http.StatusTooManyRequests || got429.ErrCode != "rate_limit_error" {
			t.Fatalf("429 quota toolErr must NOT be overridden by agentTxt: got %+v", got429)
		}
	})

	t.Run("backoff_deadline_exceeded_returns_504_timeout_error", func(t *testing.T) {
		setLowCgroupMemoryForTest(t)
		StopImageGenEngine()

		origMaxRetries := imageGenCapacityMaxRetries
		origBackoffs := imageGenCapacityRetryBackoffs
		origJitter := imageGenCapacityRetryJitterPct
		origIdleTTL := imageGenIdleTTL
		imageGenCapacityMaxRetries = 2
		imageGenCapacityRetryBackoffs = []time.Duration{5 * time.Second, 5 * time.Second}
		imageGenCapacityRetryJitterPct = 0.20
		imageGenIdleTTL = 30 * time.Second
		t.Cleanup(func() {
			imageGenCapacityMaxRetries = origMaxRetries
			imageGenCapacityRetryBackoffs = origBackoffs
			imageGenCapacityRetryJitterPct = origJitter
			imageGenIdleTTL = origIdleTTL
			StopImageGenEngine()
		})

		gs := NewGatewayServer()
		t.Cleanup(gs.Close)
		h := gs.GatewayOnlyHandler()

		// Warm engine first so attempt 1 fails with 503 rapidly and enters retry backoff sleep well before deadline.
		reqWarm := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
			strings.NewReader(`{"model":"gemini-nano-banana-3","prompt":"warmup for backoff deadline"}`))
		reqWarm.Header.Set("Content-Type", "application/json")
		recWarm := httptest.NewRecorder()
		h.ServeHTTP(recWarm, reqWarm)
		if recWarm.Code != http.StatusOK {
			t.Fatalf("warmup failed: status=%d body=%s", recWarm.Code, recWarm.Body.String())
		}

		// 1. Direct generateOne deadline expiry during 5s backoff -> 504 timeout_error (not 499).
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, imgErr := GlobalImageGen.generateOne(ctx, "[FAKE_IMAGEGEN_503_ALWAYS] timeout during backoff", "img_deadline_backoff", "1:1", nil, "jpeg")
		elapsed := time.Since(start)
		if imgErr == nil || imgErr.StatusCode != http.StatusGatewayTimeout || imgErr.ErrCode != "timeout_error" || imgErr.ErrType != "timeout_error" {
			t.Fatalf("expected 504 timeout_error on deadline exceeded during retry backoff, got %+v", imgErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("expected prompt abort on deadline during 5s backoff, took %s", elapsed)
		}

		// 2. End-to-end HTTP request deadline expiry during backoff -> HTTP 504 + IMAGEGEN_ERR(status=504, errCode=timeout_error).
		logs := startTestLogCapture(t)
		httpCtx, httpCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer httpCancel()
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/v1/images/generations",
			strings.NewReader(`{"model":"gemini-nano-banana-3","prompt":"[FAKE_IMAGEGEN_503_ALWAYS] http backoff deadline"}`)).WithContext(httpCtx)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("expected HTTP 504 on backoff deadline, got %d body=%s", rec.Code, rec.Body.String())
		}
		errs := logs.ByCategory("IMAGEGEN_ERR")
		if len(errs) != 1 {
			t.Fatalf("expected 1 IMAGEGEN_ERR, got %d", len(errs))
		}
		if metaInt64(t, errs[0].Meta, "status") != http.StatusGatewayTimeout ||
			metaString(t, errs[0].Meta, "errCode") != "timeout_error" ||
			metaInt64(t, errs[0].Meta, "capacityRetries") != 1 {
			t.Fatalf("unexpected IMAGEGEN_ERR meta on backoff deadline: %+v", errs[0].Meta)
		}
	})
}
