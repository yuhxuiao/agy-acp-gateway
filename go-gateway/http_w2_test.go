package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
	"agy-acp-gateway-go/internal/protocol"
)

func gzipCompressForTest(t testing.TB, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buf.Bytes()
}

func gunzipForTest(t testing.TB, gz []byte) []byte {
	t.Helper()
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer zr.Close()
	out, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("gunzip read: %v", err)
	}
	return out
}

func makeLargeToolsJSONForTest(n int) []byte {
	tools := make([]map[string]any, 0, n)
	for i := 0; i < n; i++ {
		tools = append(tools, map[string]any{
			"name":        fmt.Sprintf("workspace_tool_%03d", i),
			"description": fmt.Sprintf("Tool %d description line one.\nSecond line ignored.", i),
			"input_schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path":        map[string]any{"type": "string", "description": "Absolute workspace path"},
					"limit":       map[string]any{"type": "integer", "default": 100},
					"toolSummary": map[string]any{"type": "string"},
					"mode": map[string]any{
						"anyOf": []any{
							map[string]any{"type": "string"},
							map[string]any{"type": "null"},
						},
					},
				},
				"required": []any{"path", "toolSummary"},
			},
		})
	}
	b, _ := json.Marshal(tools)
	return b
}

func makeLargeGeminiToolsJSONForTest(n int) []byte {
	decls := make([]map[string]any, 0, n)
	for i := 0; i < n; i++ {
		decls = append(decls, map[string]any{
			"name":        fmt.Sprintf("gem_tool_%03d", i),
			"description": fmt.Sprintf("Gemini tool %d description", i),
			"parameters": map[string]any{
				"type": "OBJECT",
				"properties": map[string]any{
					"query": map[string]any{"type": "STRING", "nullable": true},
					"count": map[string]any{"type": "INTEGER"},
				},
				"required": []any{"query"},
			},
		})
	}
	b, _ := json.Marshal([]map[string]any{{"functionDeclarations": decls}})
	return b
}

func TestW201_InboundGzipPostAndZipBomb413(t *testing.T) {
	gs := NewGatewayServer()
	defer gs.Close()

	// 1. Valid inbound gzip POST to /v1/messages/count_tokens
	countPayload := []byte(`{"model":"gemini-4-hydrogen","system":"You are helpful.","messages":[{"role":"user","content":"hello gzip world"}]}`)
	gzCount := gzipCompressForTest(t, countPayload)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages/count_tokens", bytes.NewReader(gzCount))
	req.Host = "127.0.0.1:18889"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	rec := httptest.NewRecorder()
	gs.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("gzip /v1/messages/count_tokens status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ctResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &ctResp); err != nil {
		t.Fatalf("decode count_tokens resp: %v", err)
	}
	if tok, _ := ctResp["input_tokens"].(float64); tok < 1 {
		t.Fatalf("expected input_tokens >= 1, got %v", ctResp["input_tokens"])
	}

	// 2. Valid inbound gzip POST to /v1/messages (utility probe fastpath exercises full decodeHotAPIRequestBody)
	probePayload := []byte(`{"model":"gemini-4-hydrogen","max_tokens":1,"stream":false,"messages":[{"role":"user","content":"ping"}],"metadata":{"user_id":"user_x_account_y_session_z"}}`)
	gzProbe := gzipCompressForTest(t, probePayload)
	reqMsg := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(gzProbe))
	reqMsg.Host = "127.0.0.1:18889"
	reqMsg.Header.Set("Content-Type", "application/json")
	reqMsg.Header.Set("Content-Encoding", "gzip")
	reqMsg.Header.Set("User-Agent", "claude-cli/2.0.0")
	recMsg := httptest.NewRecorder()
	gs.ServeHTTP(recMsg, reqMsg)
	if recMsg.Code != http.StatusOK {
		t.Fatalf("gzip /v1/messages status=%d body=%s", recMsg.Code, recMsg.Body.String())
	}
	if !strings.Contains(recMsg.Body.String(), `"OK"`) {
		t.Fatalf("unexpected /v1/messages gzip fastpath body: %s", recMsg.Body.String())
	}

	// 3. Valid inbound gzip POST to /v1beta/models/gemini-4-hydrogen:countTokens
	gemPayload := []byte(`{"contents":[{"role":"user","parts":[{"text":"hello gemini gzip"}]}]}`)
	gzGem := gzipCompressForTest(t, gemPayload)
	reqGem := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-hydrogen:countTokens", bytes.NewReader(gzGem))
	reqGem.Host = "127.0.0.1:18889"
	reqGem.Header.Set("Content-Type", "application/json")
	reqGem.Header.Set("Content-Encoding", "gzip")
	recGem := httptest.NewRecorder()
	gs.ServeHTTP(recGem, reqGem)
	if recGem.Code != http.StatusOK {
		t.Fatalf("gzip gemini countTokens status=%d body=%s", recGem.Code, recGem.Body.String())
	}
	var gemResp map[string]any
	if err := json.Unmarshal(recGem.Body.Bytes(), &gemResp); err != nil {
		t.Fatalf("decode gemini countTokens resp: %v", err)
	}
	if tok, _ := gemResp["totalTokens"].(float64); tok < 1 {
		t.Fatalf("expected totalTokens >= 1, got %v", gemResp["totalTokens"])
	}

	// 4. Zip-bomb rejection (small compressed payload expanding > MaxBodyBytes -> 413)
	origMax := MaxBodyBytes
	MaxBodyBytes = 4096
	t.Cleanup(func() { MaxBodyBytes = origMax })

	// 128 KiB of spaces compresses to < 300 bytes (>30x MaxBodyBytes when decompressed).
	bombRaw := append([]byte(`{"model":"gemini-4-hydrogen","messages":[{"role":"user","content":"`), bytes.Repeat([]byte("A"), 128*1024)...)
	bombRaw = append(bombRaw, []byte(`"}]}`)...)
	bombGz := gzipCompressForTest(t, bombRaw)
	if int64(len(bombGz)) >= MaxBodyBytes {
		t.Fatalf("expected compressed zip-bomb (%d B) < MaxBodyBytes (%d B)", len(bombGz), MaxBodyBytes)
	}

	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "messages", path: "/v1/messages"},
		{name: "count_tokens", path: "/v1/messages/count_tokens"},
		{name: "gemini_generate", path: "/v1beta/models/gemini-4-hydrogen:generateContent"},
	} {
		t.Run("zipbomb_"+tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(bombGz))
			r.Host = "127.0.0.1:18889"
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Content-Encoding", "gzip")
			rec := httptest.NewRecorder()
			gs.ServeHTTP(rec, r)
			if rec.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("%s zip-bomb expected 413, got %d body=%s", tc.path, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestW201_DecodeHotAPIRequestBodyParityAndRawToolsCache(t *testing.T) {
	toolsRaw := makeLargeToolsJSONForTest(40)
	reqJSON := fmt.Sprintf(`{
		"model": "gemini-4-carbon",
		"stream": true,
		"max_tokens": 4096,
		"temperature": 0.25,
		"thinking": {"type": "enabled", "budget_tokens": 2048},
		"metadata": {"user_id": "u_123", "session_id": "s_abc"},
		"tool_choice": {"type": "auto"},
		"system": [{"type": "text", "text": "System rule one"}],
		"messages": [{"role": "user", "content": "Inspect workspace"}],
		"response_format": {"type": "json_object"},
		"tools": %s
	}`, string(toolsRaw))

	// Reference legacy full unmarshal
	var refBody map[string]any
	if err := unmarshalJSONPreserveNumbers([]byte(reqJSON), &refBody); err != nil {
		t.Fatalf("ref unmarshal: %v", err)
	}
	refCat, refFp, refDigests := sanitizeAndHashTools(refBody["tools"])

	// First call warms sanitizeAndHashToolsRaw cache
	body1, pre1, err := decodeHotAPIRequestBody([]byte(reqJSON), "/v1/messages")
	if err != nil {
		t.Fatalf("decodeHotAPIRequestBody #1: %v", err)
	}
	if pre1 == nil || pre1.ToolFp != refFp || len(pre1.Catalog) != len(refCat) || !reflect.DeepEqual(pre1.ToolDigests, refDigests) {
		t.Fatalf("precomputed tools mismatch: got fp=%q len=%d, want fp=%q len=%d",
			pre1.ToolFp, len(pre1.Catalog), refFp, len(refCat))
	}

	// Verify downstream sanitizeAndHashTools(body1["tools"]) produces identical fingerprint & digests
	downCat, downFp, downDigests := sanitizeAndHashTools(body1["tools"])
	if downFp != refFp || len(downCat) != len(refCat) || !reflect.DeepEqual(downDigests, refDigests) {
		t.Fatalf("downstream sanitizeAndHashTools(projected) mismatch: got fp=%q len=%d, want fp=%q len=%d",
			downFp, len(downCat), refFp, len(refCat))
	}

	// Verify all non-tools fields match legacy unmarshal identically (including json.Number preservation)
	for k, wantVal := range refBody {
		if k == "tools" {
			continue
		}
		gotVal, exists := body1[k]
		if !exists {
			t.Fatalf("missing key %q in decodeHotAPIRequestBody", k)
		}
		if !reflect.DeepEqual(gotVal, wantVal) {
			t.Fatalf("field %q mismatch:\n got=%#v (%T)\nwant=%#v (%T)", k, gotVal, gotVal, wantVal, wantVal)
		}
	}

	// Second warm call MUST hit raw-byte cache with ZERO json.Unmarshal of tools
	beforeUnmarshal := sanitizeToolsRawUnmarshalCount.Load()
	body2, pre2, err := decodeHotAPIRequestBody([]byte(reqJSON), "/v1/messages")
	if err != nil {
		t.Fatalf("decodeHotAPIRequestBody #2: %v", err)
	}
	afterUnmarshal := sanitizeToolsRawUnmarshalCount.Load()
	if afterUnmarshal != beforeUnmarshal {
		t.Fatalf("expected 0 raw tool unmarshals on warm cache hit, delta=%d", afterUnmarshal-beforeUnmarshal)
	}
	if pre2 == nil || pre2.ToolFp != refFp {
		t.Fatalf("warm hit pre2 fp=%v want %q", pre2, refFp)
	}
	if _, ok := body2["tools"].([]any); !ok {
		t.Fatalf("expected body2[tools] to be []any, got %T", body2["tools"])
	}

	// Responses API with custom tool falls back cleanly so custom tool rewriting stays intact
	respCustomJSON := `{"model":"gpt-5","input":"hi","instructions":"sys","tools":[{"type":"custom","name":"apply_patch","description":"Apply a patch"}]}`
	customBody, customPre, err := decodeHotAPIRequestBody([]byte(respCustomJSON), "/v1/responses")
	if err != nil {
		t.Fatalf("decodeHotAPIRequestBody custom: %v", err)
	}
	if customPre != nil {
		t.Fatalf("expected custom tool Responses request to bypass raw-tools projection")
	}
	rawCustomTools, ok := customBody["tools"].([]any)
	if !ok || len(rawCustomTools) != 1 {
		t.Fatalf("expected raw custom tool slice, got %#v", customBody["tools"])
	}
	if tm, _ := rawCustomTools[0].(map[string]any); tm["type"] != "custom" {
		t.Fatalf("expected custom tool type preserved, got %#v", tm)
	}
}

func TestW201_GeminiRawToolsCacheZeroUnmarshalOnWarmHit(t *testing.T) {
	gemTools := makeLargeGeminiToolsJSONForTest(30)
	gemJSON := fmt.Sprintf(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"tools":%s}`, string(gemTools))

	b1, err := decodeGeminiJSONBodyFast([]byte(gemJSON))
	if err != nil {
		t.Fatalf("decodeGeminiJSONBodyFast #1: %v", err)
	}
	n1, err := normalizeGeminiV1BetaRequest("gemini-4-hydrogen", b1, false)
	if err != nil {
		t.Fatalf("normalizeGeminiV1BetaRequest #1: %v", err)
	}
	if !n1.ToolsCatalogReady || len(n1.ToolsCatalog) == 0 || n1.ToolFp == "" {
		t.Fatalf("expected pre-populated Gemini tool catalog, got ready=%v len=%d fp=%q",
			n1.ToolsCatalogReady, len(n1.ToolsCatalog), n1.ToolFp)
	}

	before := geminiRawToolsUnmarshalCnt.Load()
	b2, err := decodeGeminiJSONBodyFast([]byte(gemJSON))
	if err != nil {
		t.Fatalf("decodeGeminiJSONBodyFast #2: %v", err)
	}
	after := geminiRawToolsUnmarshalCnt.Load()
	if after != before {
		t.Fatalf("expected 0 Gemini raw tools unmarshals on warm hit, delta=%d", after-before)
	}
	n2, err := normalizeGeminiV1BetaRequest("gemini-4-hydrogen", b2, false)
	if err != nil {
		t.Fatalf("normalizeGeminiV1BetaRequest #2: %v", err)
	}
	if n2.ToolFp != n1.ToolFp || len(n2.ToolsCatalog) != len(n1.ToolsCatalog) {
		t.Fatalf("warm Gemini tool catalog mismatch: %q vs %q", n2.ToolFp, n1.ToolFp)
	}
}

func TestW201_WafPrompt429HeaderStamping(t *testing.T) {
	// Verify helper behavior across status codes, context flags, and *WafPrompt429Error
	flag := &atomic.Bool{}
	if isPromptWaf429Response(http.StatusTooManyRequests, flag, fmt.Errorf("429 quota")) {
		t.Fatal("expected false when neither flag nor WafPrompt429Error is set")
	}
	if !isPromptWaf429Response(http.StatusTooManyRequests, flag, &WafPrompt429Error{Detail: "RESOURCE_EXHAUSTED (code 429)"}) {
		t.Fatal("expected true for *WafPrompt429Error on 429")
	}
	if isPromptWaf429Response(http.StatusInternalServerError, flag, &WafPrompt429Error{}) {
		t.Fatal("expected false when status != 429")
	}
	flag.Store(true)
	if !isPromptWaf429Response(http.StatusTooManyRequests, flag, fmt.Errorf("RESOURCE_EXHAUSTED 429")) {
		t.Fatal("expected true when context flag is set on 429")
	}

	// Verify WithWafPrompt429Flag + markWafPrompt429InContext + StampWafPrompt429Header roundtrip
	ctx, ctxFlag := WithWafPrompt429Flag(httptest.NewRequest(http.MethodPost, "/v1/messages", nil).Context())
	if ctxFlag.Load() {
		t.Fatal("expected fresh flag false")
	}
	markWafPrompt429InContext(ctx)
	if !isPromptWaf429Response(http.StatusTooManyRequests, ctxFlag, fmt.Errorf("429")) {
		t.Fatal("expected context flag to trigger prompt WAF 429 stamping")
	}
	h := make(http.Header)
	StampWafPrompt429Header(h)
	if !HasWafPrompt429Header(h) {
		t.Fatalf("expected %s: 1 header stamped, got %+v", InternalWafPrompt429Header, h)
	}
}

func TestW202_DashboardHTMLPreGzipAndETag304(t *testing.T) {
	gs := NewGatewayServer()
	defer gs.Close()
	wantRaw, wantGz, wantETag := DashboardHTMLAssets()
	if len(wantRaw) == 0 || len(wantGz) == 0 || wantETag == "" {
		t.Fatalf("DashboardHTMLAssets empty: raw=%d gz=%d etag=%q", len(wantRaw), len(wantGz), wantETag)
	}

	// 1. Plain GET /dashboard (no Accept-Encoding: gzip)
	reqPlain := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
	reqPlain.Host = "127.0.0.1:18891"
	recPlain := httptest.NewRecorder()
	gs.ServeHTTP(recPlain, reqPlain)
	if recPlain.Code != http.StatusOK {
		t.Fatalf("GET /dashboard plain status=%d", recPlain.Code)
	}
	if recPlain.Header().Get("ETag") != wantETag {
		t.Fatalf("ETag=%q want %q", recPlain.Header().Get("ETag"), wantETag)
	}
	if recPlain.Header().Get("Cache-Control") != "private, no-cache" {
		t.Fatalf("Cache-Control=%q want %q", recPlain.Header().Get("Cache-Control"), "private, no-cache")
	}
	if !strings.Contains(recPlain.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("Vary=%q missing Accept-Encoding", recPlain.Header().Get("Vary"))
	}
	if recPlain.Header().Get("Content-Encoding") != "" {
		t.Fatalf("unexpected Content-Encoding on plain request: %q", recPlain.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(recPlain.Body.Bytes(), wantRaw) {
		t.Fatalf("plain HTML mismatch (got %d B, want %d B)", recPlain.Body.Len(), len(wantRaw))
	}

	// 2. Gzip GET / (Accept-Encoding: gzip)
	reqGz := httptest.NewRequest(http.MethodGet, "/", nil)
	reqGz.Host = "127.0.0.1:18891"
	reqGz.Header.Set("Accept-Encoding", "br, gzip;q=0.9")
	recGz := httptest.NewRecorder()
	gs.ServeHTTP(recGz, reqGz)
	if recGz.Code != http.StatusOK {
		t.Fatalf("GET / gzip status=%d", recGz.Code)
	}
	if recGz.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("Content-Encoding=%q want gzip", recGz.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(recGz.Body.Bytes(), wantGz) {
		t.Fatalf("gzip HTML bytes differ from pre-compressed asset")
	}
	if !bytes.Equal(gunzipForTest(t, recGz.Body.Bytes()), wantRaw) {
		t.Fatalf("decompressed gzip HTML differs from raw HTML")
	}

	// 3. Conditional GET with matching If-None-Match -> 304 Not Modified, 0 body bytes
	req304 := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
	req304.Host = "127.0.0.1:18891"
	req304.Header.Set("Accept-Encoding", "gzip")
	req304.Header.Set("If-None-Match", wantETag)
	rec304 := httptest.NewRecorder()
	gs.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", rec304.Code)
	}
	if rec304.Body.Len() != 0 {
		t.Fatalf("expected 0 body bytes on 304, got %d", rec304.Body.Len())
	}
	if rec304.Header().Get("ETag") != wantETag {
		t.Fatalf("304 ETag=%q want %q", rec304.Header().Get("ETag"), wantETag)
	}

	// Weak ETag form also matches per RFC 9110 weak comparison
	reqWeak := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
	reqWeak.Host = "127.0.0.1:18891"
	reqWeak.Header.Set("If-None-Match", `"other", W/`+wantETag)
	recWeak := httptest.NewRecorder()
	gs.ServeHTTP(recWeak, reqWeak)
	if recWeak.Code != http.StatusNotModified {
		t.Fatalf("expected 304 for weak list If-None-Match, got %d", recWeak.Code)
	}
}

func TestW202_APIDashboardCachePreGzipETag304AndInvalidation(t *testing.T) {
	gs := NewGatewayServer()
	defer gs.Close()
	invalidateAPIDashboardCache()

	// 1. First request populates 2s cache and serves pre-gzipped JSON
	r1 := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
	r1.Host = "127.0.0.1:18891"
	r1.Header.Set("Accept-Encoding", "gzip")
	w1 := httptest.NewRecorder()
	gs.ServeHTTP(w1, r1)
	if w1.Code != http.StatusOK {
		t.Fatalf("GET /api/dashboard #1 status=%d body=%s", w1.Code, w1.Body.String())
	}
	etag1 := w1.Header().Get("ETag")
	if !strings.HasPrefix(etag1, `W/"`) || !strings.HasSuffix(etag1, `"`) {
		t.Fatalf("expected weak ETag W/\"...\", got %q", etag1)
	}
	if w1.Header().Get("Cache-Control") != "private, no-cache" {
		t.Fatalf("Cache-Control=%q want private, no-cache", w1.Header().Get("Cache-Control"))
	}
	if !strings.Contains(w1.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("Vary=%q missing Accept-Encoding", w1.Header().Get("Vary"))
	}
	if w1.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("Content-Encoding=%q want gzip", w1.Header().Get("Content-Encoding"))
	}
	raw1 := gunzipForTest(t, w1.Body.Bytes())
	var parsed1 map[string]any
	if err := json.Unmarshal(raw1, &parsed1); err != nil {
		t.Fatalf("invalid gunzipped JSON from /api/dashboard: %v", err)
	}

	// 2. Second request within 2s without gzip serves exact same cached rawBytes & ETag
	r2 := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
	r2.Host = "127.0.0.1:18891"
	w2 := httptest.NewRecorder()
	gs.ServeHTTP(w2, r2)
	if w2.Code != http.StatusOK {
		t.Fatalf("GET /api/dashboard #2 status=%d", w2.Code)
	}
	if w2.Header().Get("ETag") != etag1 {
		t.Fatalf("expected cache hit ETag %q, got %q", etag1, w2.Header().Get("ETag"))
	}
	if w2.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected uncompressed response when client omits Accept-Encoding, got %q", w2.Header().Get("Content-Encoding"))
	}
	if !bytes.Equal(w2.Body.Bytes(), raw1) {
		t.Fatalf("expected cached raw bytes identical to gunzipped first response")
	}

	// 3. Conditional request with If-None-Match returns 304 with 0 bytes
	r3 := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
	r3.Host = "127.0.0.1:18891"
	r3.Header.Set("If-None-Match", etag1)
	r3.Header.Set("Accept-Encoding", "gzip")
	w3 := httptest.NewRecorder()
	gs.ServeHTTP(w3, r3)
	if w3.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", w3.Code)
	}
	if w3.Body.Len() != 0 {
		t.Fatalf("expected 0 body bytes on 304, got %d", w3.Body.Len())
	}

	// 4. refresh=1 bypasses cache (does not reuse cached entry and invalidates cache gen)
	genBeforeRefresh := apiDashboardCacheGen.Load()
	rRefresh := httptest.NewRequest(http.MethodGet, "/api/dashboard?refresh=1", nil)
	rRefresh.Host = "127.0.0.1:18891"
	wRefresh := httptest.NewRecorder()
	gs.ServeHTTP(wRefresh, rRefresh)
	if wRefresh.Code != http.StatusOK {
		t.Fatalf("GET /api/dashboard?refresh=1 status=%d", wRefresh.Code)
	}
	if apiDashboardCacheGen.Load() == genBeforeRefresh {
		t.Fatalf("expected ?refresh=1 to bump apiDashboardCacheGen so subsequent polls rebuild")
	}

	// 5. local_only=1 bypasses federated cache and supports gzip + ETag
	rLocal := httptest.NewRequest(http.MethodGet, "/api/dashboard?local_only=1", nil)
	rLocal.Host = "127.0.0.1:18891"
	rLocal.Header.Set("Accept-Encoding", "gzip")
	wLocal := httptest.NewRecorder()
	gs.ServeHTTP(wLocal, rLocal)
	if wLocal.Code != http.StatusOK || wLocal.Header().Get("Content-Encoding") != "gzip" || wLocal.Header().Get("ETag") == "" {
		t.Fatalf("local_only=1 unexpected response: code=%d ce=%q etag=%q",
			wLocal.Code, wLocal.Header().Get("Content-Encoding"), wLocal.Header().Get("ETag"))
	}

	// 6. Mutation invalidation immediately busts cached entry (builtAt advances & new session appears)
	rBeforeMut := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
	rBeforeMut.Host = "127.0.0.1:18891"
	wBeforeMut := httptest.NewRecorder()
	gs.ServeHTTP(wBeforeMut, rBeforeMut)
	apiDashboardRespCache.mu.RLock()
	builtBefore := apiDashboardRespCache.entry.builtAt
	apiDashboardRespCache.mu.RUnlock()

	time.Sleep(2 * time.Millisecond)
	// Same state within 2s hits cache (builtAt unchanged)
	rHit := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
	rHit.Host = "127.0.0.1:18891"
	wHit := httptest.NewRecorder()
	gs.ServeHTTP(wHit, rHit)
	apiDashboardRespCache.mu.RLock()
	builtOnHit := apiDashboardRespCache.entry.builtAt
	apiDashboardRespCache.mu.RUnlock()
	if !builtOnHit.Equal(builtBefore) {
		t.Fatalf("expected cache hit to keep builtAt=%v, got %v", builtBefore, builtOnHit)
	}

	// Invalidate via mutation helper -> next request rebuilds immediately (builtAt advances)
	time.Sleep(2 * time.Millisecond)
	invalidateAPIDashboardCache()
	rAfterMut := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
	rAfterMut.Host = "127.0.0.1:18891"
	wAfterMut := httptest.NewRecorder()
	gs.ServeHTTP(wAfterMut, rAfterMut)
	apiDashboardRespCache.mu.RLock()
	builtAfter := apiDashboardRespCache.entry.builtAt
	apiDashboardRespCache.mu.RUnlock()
	if !builtAfter.After(builtBefore) {
		t.Fatalf("expected invalidateAPIDashboardCache() to rebuild cache (before=%v after=%v)", builtBefore, builtAfter)
	}
}

func TestW205_ResolveToolCallArgsJSONReusesParkedRawArgsJSON(t *testing.T) {
	gs := NewGatewayServer()
	defer gs.Close()
	sess := NewAcpProjectSession("conv:rawargs", "/tmp", "sys")
	preMarshaled := json.RawMessage(`{"z_key":1,"a_key":"premarshaled-raw"}`)
	sess.ParkedCalls["call_parked_1"] = &ParkedMcpCall{
		Call:        ToolCallItem{ID: "call_parked_1", Name: "Read", Input: map[string]any{"a_key": "fallback-different", "z_key": 2}},
		RawArgsJSON: preMarshaled,
	}
	gs.mu.Lock()
	gs.sessions["conv:rawargs"] = sess
	gs.mu.Unlock()

	calls := []ToolCallItem{
		{ID: "call_parked_1", Name: "Read", Input: map[string]any{"a_key": "fallback-different", "z_key": 2}},
		{ID: "call_unparked_2", Name: "Bash", Input: map[string]any{"cmd": "echo hi"}},
	}
	got := gs.resolveToolCallArgsJSON("conv:rawargs", calls)
	if len(got) != 2 {
		t.Fatalf("expected 2 results, got %d", len(got))
	}
	// First call MUST reuse the exact pre-marshaled ParkedMcpCall.RawArgsJSON bytes (preserving key order)
	if !bytes.Equal(got[0], preMarshaled) {
		t.Fatalf("expected exact ParkedMcpCall.RawArgsJSON reuse:\n got=%s\nwant=%s", string(got[0]), string(preMarshaled))
	}
	// Second call (not parked) falls back cleanly to json.Marshal(tc.Input)
	wantFallback, _ := json.Marshal(calls[1].Input)
	if !bytes.Equal(got[1], wantFallback) {
		t.Fatalf("expected fallback json.Marshal for unparked call:\n got=%s\nwant=%s", string(got[1]), string(wantFallback))
	}
}

func TestW208_TypedSSEDeltaWireEquivalenceAcrossAll4Protocols(t *testing.T) {
	assertJSONEqual := func(t *testing.T, name string, typedVal any, legacyVal any) {
		t.Helper()
		bTyped, err := json.Marshal(typedVal)
		if err != nil {
			t.Fatalf("%s marshal typed: %v", name, err)
		}
		bLegacy, err := json.Marshal(legacyVal)
		if err != nil {
			t.Fatalf("%s marshal legacy: %v", name, err)
		}
		var mTyped, mLegacy any
		if err := json.Unmarshal(bTyped, &mTyped); err != nil {
			t.Fatalf("%s unmarshal typed %s: %v", name, string(bTyped), err)
		}
		if err := json.Unmarshal(bLegacy, &mLegacy); err != nil {
			t.Fatalf("%s unmarshal legacy %s: %v", name, string(bLegacy), err)
		}
		if !reflect.DeepEqual(mTyped, mLegacy) {
			t.Fatalf("%s JSON mismatch:\n typed=%s\nlegacy=%s", name, string(bTyped), string(bLegacy))
		}
	}

	// 1. Provider /v1/messages SSE events
	assertJSONEqual(t, "messages.thinking_start",
		&sseMsgBlockStartThinking{Type: "content_block_start", Index: 0, ContentBlock: sseMsgThinkingBlock{Type: "thinking"}},
		map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "thinking", "thinking": ""}},
	)
	assertJSONEqual(t, "messages.thinking_delta",
		&sseMsgBlockDeltaThinking{Type: "content_block_delta", Index: 0, Delta: sseMsgThinkingDelta{Type: "thinking_delta", Thinking: "step 1"}},
		map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "thinking_delta", "thinking": "step 1"}},
	)
	assertJSONEqual(t, "messages.signature_delta",
		&sseMsgBlockDeltaSignature{Type: "content_block_delta", Index: 0, Delta: sseMsgSignatureDelta{Type: "signature_delta", Signature: "agy-gemini-4-argon-signature"}},
		map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "signature_delta", "signature": "agy-gemini-4-argon-signature"}},
	)
	assertJSONEqual(t, "messages.text_start",
		&sseMsgBlockStartText{Type: "content_block_start", Index: 1, ContentBlock: sseMsgTextBlock{Type: "text"}},
		map[string]any{"type": "content_block_start", "index": 1, "content_block": map[string]any{"type": "text", "text": ""}},
	)
	assertJSONEqual(t, "messages.text_delta",
		&sseMsgBlockDeltaText{Type: "content_block_delta", Index: 1, Delta: sseMsgTextDelta{Type: "text_delta", Text: "hello"}},
		map[string]any{"type": "content_block_delta", "index": 1, "delta": map[string]any{"type": "text_delta", "text": "hello"}},
	)
	assertJSONEqual(t, "messages.block_stop",
		&sseMsgBlockStop{Type: "content_block_stop", Index: 1},
		map[string]any{"type": "content_block_stop", "index": 1},
	)
	assertJSONEqual(t, "messages.ping",
		&sseMsgPing{Type: "ping"},
		map[string]any{"type": "ping"},
	)

	// 2. OpenAI /v1/chat/completions chunks
	assertJSONEqual(t, "chat.role",
		&sseChatChunkRole{
			ID: "chatcmpl-1", Object: "chat.completion.chunk", Created: 1700000000, Model: "gemini-4-hydrogen",
			Choices: [1]sseChatChoiceRole{{Index: 0, Delta: sseChatDeltaRole{Role: "assistant", Content: ""}}},
		},
		map[string]any{
			"id": "chatcmpl-1", "object": "chat.completion.chunk", "created": 1700000000, "model": "gemini-4-hydrogen",
			"choices": []map[string]any{{"index": 0, "delta": map[string]any{"role": "assistant", "content": ""}, "finish_reason": nil}},
		},
	)
	assertJSONEqual(t, "chat.reasoning",
		&sseChatChunkReasoning{
			ID: "chatcmpl-1", Object: "chat.completion.chunk", Created: 1700000000, Model: "gemini-4-hydrogen",
			Choices: [1]sseChatChoiceReasoning{{Index: 0, Delta: sseChatDeltaReasoning{ReasoningContent: "thinking..."}}},
		},
		map[string]any{
			"id": "chatcmpl-1", "object": "chat.completion.chunk", "created": 1700000000, "model": "gemini-4-hydrogen",
			"choices": []map[string]any{{"index": 0, "delta": map[string]any{"reasoning_content": "thinking..."}, "finish_reason": nil}},
		},
	)
	assertJSONEqual(t, "chat.text",
		&sseChatChunkText{
			ID: "chatcmpl-1", Object: "chat.completion.chunk", Created: 1700000000, Model: "gemini-4-hydrogen",
			Choices: [1]sseChatChoiceText{{Index: 0, Delta: sseChatDeltaText{Content: "world"}}},
		},
		map[string]any{
			"id": "chatcmpl-1", "object": "chat.completion.chunk", "created": 1700000000, "model": "gemini-4-hydrogen",
			"choices": []map[string]any{{"index": 0, "delta": map[string]any{"content": "world"}, "finish_reason": nil}},
		},
	)

	// 3. OpenAI /v1/responses SSE deltas (including non-null empty logprobs [])
	assertJSONEqual(t, "responses.reasoning_delta",
		&sseRespReasoningDelta{
			Type: "response.reasoning_summary_text.delta", SequenceNumber: 4,
			ItemID: "rs_abc", OutputIndex: 0, SummaryIndex: 0, Delta: "plan",
		},
		map[string]any{
			"type": "response.reasoning_summary_text.delta", "sequence_number": 4,
			"item_id": "rs_abc", "output_index": 0, "summary_index": 0, "delta": "plan",
		},
	)
	assertJSONEqual(t, "responses.text_delta",
		&sseRespTextDelta{
			Type: "response.output_text.delta", SequenceNumber: 7,
			ItemID: "msg_abc", OutputIndex: 1, ContentIndex: 0, Delta: "done",
		},
		map[string]any{
			"type": "response.output_text.delta", "sequence_number": 7,
			"item_id": "msg_abc", "output_index": 1, "content_index": 0, "delta": "done", "logprobs": []any{},
		},
	)

	// 4. Gemini v1beta streamGenerateContent chunks
	assertJSONEqual(t, "gemini.thought_chunk",
		&sseGeminiThoughtChunk{
			ResponseID: "gem_1", ModelVersion: "gemini-4-hydrogen",
			Candidates: [1]sseGeminiThoughtCandidate{{
				Index:   0,
				Content: sseGeminiThoughtContent{Role: "model", Parts: [1]sseGeminiThoughtPart{{Thought: true, Text: "ponder"}}},
			}},
		},
		buildGeminiResponseObject("gem_1", "gemini-4-hydrogen", []map[string]any{{"thought": true, "text": "ponder"}}, "", nil),
	)
	assertJSONEqual(t, "gemini.text_chunk",
		&sseGeminiTextChunk{
			ResponseID: "gem_1", ModelVersion: "gemini-4-hydrogen",
			Candidates: [1]sseGeminiTextCandidate{{
				Index:   0,
				Content: sseGeminiTextContent{Role: "model", Parts: [1]sseGeminiTextPart{{Text: "answer"}}},
			}},
		},
		buildGeminiResponseObject("gem_1", "gemini-4-hydrogen", []map[string]any{{"text": "answer"}}, "", nil),
	)
}

func TestW208_TypedSSEDeltaReducesAllocsVsLegacyMap(t *testing.T) {
	rwTyped := &noopFlushResponseWriter{hdr: make(http.Header)}
	stTyped := protocol.NewSSEStreamSession(rwTyped, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
	ev := &sseMsgBlockDeltaText{Type: "content_block_delta", Index: 0, Delta: sseMsgTextDelta{Type: "text_delta"}}

	rwLegacy := &noopFlushResponseWriter{hdr: make(http.Header)}
	stLegacy := protocol.NewSSEStreamSession(rwLegacy, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})

	// Warm both paths
	stTyped.DoLocked(func(sw *protocol.StreamWriter) {
		ev.Delta.Text = "warm"
		_ = sw.WriteJSONEvent("content_block_delta", ev)
	})
	stLegacy.DoLocked(func(sw *protocol.StreamWriter) {
		_ = sw.WriteJSONEvent("content_block_delta", map[string]any{
			"type": "content_block_delta", "index": 0,
			"delta": map[string]any{"type": "text_delta", "text": "warm"},
		})
	})

	typedAllocs := testing.AllocsPerRun(200, func() {
		stTyped.DoLocked(func(sw *protocol.StreamWriter) {
			ev.Delta.Text = "hello"
			_ = sw.WriteJSONEvent("content_block_delta", ev)
		})
	})
	legacyAllocs := testing.AllocsPerRun(200, func() {
		stLegacy.DoLocked(func(sw *protocol.StreamWriter) {
			_ = sw.WriteJSONEvent("content_block_delta", map[string]any{
				"type": "content_block_delta", "index": 0,
				"delta": map[string]any{"type": "text_delta", "text": "hello"},
			})
		})
	})
	if typedAllocs >= legacyAllocs {
		t.Fatalf("expected typed SSE delta allocs (%.1f) < legacy map allocs (%.1f)", typedAllocs, legacyAllocs)
	}
}

type noopFlushResponseWriter struct {
	hdr http.Header
}

func (w *noopFlushResponseWriter) Header() http.Header         { return w.hdr }
func (w *noopFlushResponseWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *noopFlushResponseWriter) WriteHeader(int)             {}
func (w *noopFlushResponseWriter) Flush()                      {}

func BenchmarkW201_DecodeHotAPIRequestBodyWarmToolsCache(b *testing.B) {
	toolsRaw := makeLargeToolsJSONForTest(50)
	payload := []byte(fmt.Sprintf(`{"model":"gemini-4-carbon","stream":true,"max_tokens":4096,"messages":[{"role":"user","content":"hello"}],"tools":%s}`, string(toolsRaw)))
	// Warm cache
	if _, _, err := decodeHotAPIRequestBody(payload, "/v1/messages"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := decodeHotAPIRequestBody(payload, "/v1/messages"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW201_LegacyFullUnmarshalLargeTools(b *testing.B) {
	toolsRaw := makeLargeToolsJSONForTest(50)
	payload := []byte(fmt.Sprintf(`{"model":"gemini-4-carbon","stream":true,"max_tokens":4096,"messages":[{"role":"user","content":"hello"}],"tools":%s}`, string(toolsRaw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var body map[string]any
		if err := unmarshalJSONPreserveNumbers(payload, &body); err != nil {
			b.Fatal(err)
		}
		_, _, _ = sanitizeAndHashTools(body["tools"])
	}
}

func BenchmarkW208_TypedSSEDeltaVsLegacyMap(b *testing.B) {
	b.Run("Messages_Typed", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		ev := &sseMsgBlockDeltaText{Type: "content_block_delta", Index: 0, Delta: sseMsgTextDelta{Type: "text_delta"}}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				ev.Delta.Text = "hello"
				_ = sw.WriteJSONEvent("content_block_delta", ev)
			})
		}
	})
	b.Run("Messages_LegacyMap", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				_ = sw.WriteJSONEvent("content_block_delta", map[string]any{
					"type": "content_block_delta", "index": 0,
					"delta": map[string]any{"type": "text_delta", "text": "hello"},
				})
			})
		}
	})
	b.Run("Chat_Typed", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		chunk := &sseChatChunkText{ID: "chatcmpl-1", Object: "chat.completion.chunk", Created: 1700000000, Model: "gemini-4-hydrogen"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				chunk.Choices[0].Delta.Content = "hello"
				_ = sw.WriteDataJSON(chunk)
			})
		}
	})
	b.Run("Responses_Typed", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		ev := &sseRespTextDelta{Type: "response.output_text.delta", ItemID: "msg_1", OutputIndex: 0, ContentIndex: 0}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				ev.SequenceNumber = i
				ev.Delta = "hello"
				_ = sw.WriteJSONEvent("response.output_text.delta", ev)
			})
		}
	})
	b.Run("Gemini_TypedSSE", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		chunk := &sseGeminiTextChunk{
			ResponseID: "gem_1", ModelVersion: "gemini-4-hydrogen",
			Candidates: [1]sseGeminiTextCandidate{{Index: 0, Content: sseGeminiTextContent{Role: "model"}}},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				chunk.Candidates[0].Content.Parts[0].Text = "hello"
				_ = sw.WriteDataJSON(chunk)
			})
		}
	})
}

func BenchmarkW202_DashboardAndAPIDashboard304(b *testing.B) {
	gs := NewGatewayServer()
	defer gs.Close()
	_, _, htmlETag := DashboardHTMLAssets()
	b.Run("DashboardHTML_304", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
			req.Host = "127.0.0.1:18891"
			req.Header.Set("If-None-Match", htmlETag)
			rec := httptest.NewRecorder()
			gs.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotModified {
				b.Fatalf("code=%d", rec.Code)
			}
		}
	})
	// Warm /api/dashboard cache
	warmReq := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
	warmReq.Host = "127.0.0.1:18891"
	warmRec := httptest.NewRecorder()
	gs.ServeHTTP(warmRec, warmReq)
	apiETag := warmRec.Header().Get("ETag")
	b.Run("APIDashboard_304", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
			req.Host = "127.0.0.1:18891"
			req.Header.Set("If-None-Match", apiETag)
			rec := httptest.NewRecorder()
			gs.ServeHTTP(rec, req)
			if rec.Code != http.StatusNotModified {
				b.Fatalf("code=%d", rec.Code)
			}
		}
	})
}

func TestW201B2_DecodeHotBodyPreservesExplicitAwaitAndCallTools(t *testing.T) {
	t.Run("ExplicitAwaitToolNotDropped", func(t *testing.T) {
		raw := []byte(`{
			"model": "gemini-4-neon",
			"messages": [{"role":"user","content":"hi"}],
			"tools": [
				{"name":"Read","description":"read file","input_schema":{"type":"object"}},
				{"name":"ws_await_result","description":"explicit await tool","input_schema":{"type":"object","properties":{"call_id":{"type":"string"}}}}
			]
		}`)
		body, precomp, err := decodeHotAPIRequestBody(raw, "/v1/messages")
		if err != nil {
			t.Fatalf("decodeHotAPIRequestBody error: %v", err)
		}
		if precomp != nil {
			t.Fatal("expected precomp == nil when tools contains explicit ws_await_result")
		}
		toolsAny, ok := body["tools"].([]any)
		if !ok || len(toolsAny) != 2 {
			t.Fatalf("expected 2 tools preserved in body[\"tools\"], got %T len=%d", body["tools"], len(toolsAny))
		}
		foundAwait := false
		for _, item := range toolsAny {
			if m, ok := item.(map[string]any); ok && m["name"] == AwaitToolName {
				foundAwait = true
				if m["description"] != "explicit await tool" {
					t.Fatalf("unexpected ws_await_result description: %v", m["description"])
				}
			}
		}
		if !foundAwait {
			t.Fatalf("explicit %s declaration was dropped from body[\"tools\"]: %+v", AwaitToolName, toolsAny)
		}
	})

	t.Run("ExplicitCallToolNotDropped", func(t *testing.T) {
		raw := []byte(`{
			"model": "gemini-4-neon",
			"messages": [{"role":"user","content":"hi"}],
			"tools": [
				{"name":"ws_call_tool","description":"explicit call tool","input_schema":{"type":"object"}}
			]
		}`)
		body, precomp, err := decodeHotAPIRequestBody(raw, "/v1/messages")
		if err != nil {
			t.Fatalf("decodeHotAPIRequestBody error: %v", err)
		}
		if precomp != nil {
			t.Fatal("expected precomp == nil when tools contains explicit ws_call_tool")
		}
		toolsAny, ok := body["tools"].([]any)
		if !ok || len(toolsAny) != 1 {
			t.Fatalf("expected 1 tool preserved, got %+v", body["tools"])
		}
		if m, _ := toolsAny[0].(map[string]any); m["name"] != CallToolName {
			t.Fatalf("expected %s preserved, got %+v", CallToolName, m)
		}
	})

	t.Run("NormalToolsStillUsePrecompFastPath", func(t *testing.T) {
		raw := []byte(`{
			"model": "gemini-4-neon",
			"messages": [{"role":"user","content":"hi"}],
			"tools": [
				{"name":"Read","description":"read file","input_schema":{"type":"object"}}
			]
		}`)
		_, precomp, err := decodeHotAPIRequestBody(raw, "/v1/messages")
		if err != nil {
			t.Fatalf("decodeHotAPIRequestBody error: %v", err)
		}
		if precomp == nil || precomp.ToolFp == "" {
			t.Fatalf("expected non-nil precomp on normal tools, got %+v", precomp)
		}
	})
}

type mockWafPrompt429Engine struct {
	*mockAcpEngine
}

func (m *mockWafPrompt429Engine) RPC(method string, params any, timeout time.Duration) (json.RawMessage, error) {
	if method == "session/prompt" {
		return nil, &WafPrompt429Error{Detail: "RESOURCE_EXHAUSTED (code 429): Prompt rejected by upstream filter."}
	}
	return m.mockAcpEngine.RPC(method, params, timeout)
}

func TestW2C04_WafPrompt429HeaderGatedBehindChildWorker(t *testing.T) {
	tmpRoot := t.TempDir()
	origAgyHome := PureApiHome
	PureApiHome = filepath.Join(tmpRoot, "pure-api-home")
	t.Cleanup(func() { PureApiHome = origAgyHome })
	_ = os.MkdirAll(filepath.Join(PureApiHome, "antigravity-cli", "conversations"), 0o755)

	origGAM := GlobalAccountManager
	GlobalAccountManager = NewAccountManager()
	t.Cleanup(func() { GlobalAccountManager = origGAM })

	runCase := func(t *testing.T, childMode bool, path, payload string) *httptest.ResponseRecorder {
		t.Helper()
		if childMode {
			t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "1")
		} else {
			t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
		}
		gwcfg.Reload()
		t.Cleanup(func() { gwcfg.Reload() })

		gs := NewGatewayServerWithDeps(&mockWafPrompt429Engine{mockAcpEngine: newMockAcpEngine()}, &mockSessionStore{})
		defer gs.Close()

		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(payload))
		req.Host = "127.0.0.1:18889"
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		gs.ServeHTTP(rec, req)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("childMode=%v path=%s expected 429, got %d body=%s", childMode, path, rec.Code, rec.Body.String())
		}
		return rec
	}

	endpoints := []struct {
		name    string
		path    string
		payload string
	}{
		{"messages_non_stream", "/v1/messages", `{"model":"gemini-3.8-flash-low","stream":false,"messages":[{"role":"user","content":"waf test"}]}`},
		{"messages_stream", "/v1/messages", `{"model":"gemini-3.8-flash-low","stream":true,"messages":[{"role":"user","content":"waf test"}]}`},
		{"chat_stream", "/v1/chat/completions", `{"model":"gemini-3.8-flash-low","stream":true,"messages":[{"role":"user","content":"waf test"}]}`},
		{"responses_stream", "/v1/responses", `{"model":"gemini-3.8-flash-low","stream":true,"input":"waf test"}`},
		{"gemini_non_stream", "/v1beta/models/gemini-3.8-flash-low:generateContent", `{"contents":[{"role":"user","parts":[{"text":"waf test"}]}]}`},
		{"gemini_stream", "/v1beta/models/gemini-3.8-flash-low:streamGenerateContent?alt=sse", `{"contents":[{"role":"user","parts":[{"text":"waf test"}]}]}`},
	}

	for _, ep := range endpoints {
		t.Run(ep.name+"_ExternalClientNoHeader", func(t *testing.T) {
			rec := runCase(t, false, ep.path, ep.payload)
			if got := rec.Header().Get(internalWafPrompt429Header); got != "" {
				t.Fatalf("external client MUST NOT receive %s on %s, got %q", internalWafPrompt429Header, ep.path, got)
			}
			if got := rec.Header().Get(internalWafPrompt429FinalHeader); got != "" {
				t.Fatalf("external client MUST NOT receive %s on %s, got %q", internalWafPrompt429FinalHeader, ep.path, got)
			}
		})
		t.Run(ep.name+"_ChildWorkerStampsHeader", func(t *testing.T) {
			rec := runCase(t, true, ep.path, ep.payload)
			if got := rec.Header().Get(internalWafPrompt429Header); got != "1" {
				t.Fatalf("child worker MUST stamp %s=1 on %s, got %q", internalWafPrompt429Header, ep.path, got)
			}
		})
	}
}
