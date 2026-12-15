package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
	"agy-acp-gateway-go/internal/protocol"
)

var metricsGzipWriterPool = sync.Pool{
	New: func() any {
		zw, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
		return zw
	},
}

func gzipBytesBestSpeed(raw []byte) []byte {
	var buf bytes.Buffer
	buf.Grow(len(raw)/3 + 64)
	zw := metricsGzipWriterPool.Get().(*gzip.Writer)
	zw.Reset(&buf)
	_, _ = zw.Write(raw)
	_ = zw.Close()
	zw.Reset(io.Discard)
	metricsGzipWriterPool.Put(zw)
	return buf.Bytes()
}

func stripWeakETagPrefix(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && (s[0] == 'W' || s[0] == 'w') && s[1] == '/' {
		return strings.TrimSpace(s[2:])
	}
	return s
}

func etagMatches(ifNoneMatch, target string) bool {
	ifNoneMatch = strings.TrimSpace(ifNoneMatch)
	target = strings.TrimSpace(target)
	if ifNoneMatch == "" || target == "" {
		return false
	}
	if ifNoneMatch == "*" {
		return true
	}
	normTarget := stripWeakETagPrefix(target)
	for _, part := range strings.Split(ifNoneMatch, ",") {
		cand := strings.TrimSpace(part)
		if cand == "" {
			continue
		}
		if cand == "*" || stripWeakETagPrefix(cand) == normTarget {
			return true
		}
	}
	return false
}

// --- W2-02: /api/dashboard 2-second pre-serialized + pre-gzip + weak ETag cache ---

const apiDashboardCacheTTL = 2 * time.Second

type apiDashboardCacheKey struct {
	gs              *GatewayServer
	storeTurnsUsage uint64
	storeConv       uint64
	mutationGen     uint64
	promptsInFlight int
	gauges          PrometheusSessionGauges
}

type apiDashboardCacheEntry struct {
	rawBytes []byte
	gzBytes  []byte
	weakETag string
	builtAt  time.Time
	cacheKey apiDashboardCacheKey
}

var (
	apiDashboardCacheGen  atomic.Uint64
	apiDashboardRespCache struct {
		mu    sync.RWMutex
		entry apiDashboardCacheEntry
	}
)

func invalidateAPIDashboardCache() {
	apiDashboardCacheGen.Add(1)
}

func currentAPIDashboardCacheKey(gs *GatewayServer) apiDashboardCacheKey {
	var turnsUsage, conv uint64
	if GlobalStore != nil {
		turnsUsage = GlobalStore.TurnsAndUsageVersion()
		conv = GlobalStore.ConvVersion()
	}
	return apiDashboardCacheKey{
		gs:              gs,
		storeTurnsUsage: turnsUsage,
		storeConv:       conv,
		mutationGen:     apiDashboardCacheGen.Load(),
		promptsInFlight: promptsInFlightCount(),
		gauges:          gs.AtomicSessionGauges(),
	}
}

// --- W2-01: Typed top-level JSON decode & raw-byte tools cache fastpath ---

// PrecomputedToolsCatalog carries tool catalog metadata computed once from raw JSON bytes
// via sanitizeAndHashToolsRaw so downstream handlers can skip redundant JSON unmarshaling.
type PrecomputedToolsCatalog struct {
	Catalog     []ToolDef
	ToolFp      string
	ToolDigests []string
}

type precomputedToolsCatalogCtxKey struct{}

// withPrecomputedToolsCatalog attaches a pre-sanitized tool catalog to r's context.
func withPrecomputedToolsCatalog(r *http.Request, tc PrecomputedToolsCatalog) *http.Request {
	if r == nil {
		return nil
	}
	return r.WithContext(context.WithValue(r.Context(), precomputedToolsCatalogCtxKey{}, tc))
}

// precomputedToolsCatalogFromContext retrieves a pre-sanitized tool catalog attached by the HTTP layer.
func precomputedToolsCatalogFromContext(ctx context.Context) (PrecomputedToolsCatalog, bool) {
	if ctx == nil {
		return PrecomputedToolsCatalog{}, false
	}
	tc, ok := ctx.Value(precomputedToolsCatalogCtxKey{}).(PrecomputedToolsCatalog)
	return tc, ok
}

type projectedToolsBodyKey struct {
	toolFp   string
	wafStamp wafStateKey
}

var projectedToolsBodyCache = struct {
	mu      sync.RWMutex
	entries map[projectedToolsBodyKey][]any
}{
	entries: make(map[projectedToolsBodyKey][]any, 128),
}

// projectedToolsBodyForCatalog returns an immutable cached []any projection of catalog so
// downstream body["tools"] consumers (sanitizeAndHashTools, DetectClientIdentity) observe
// identical tool metadata without unmarshaling the inbound raw tools JSON on cache hits.
func projectedToolsBodyForCatalog(catalog []ToolDef, toolFp string) []any {
	if len(catalog) == 0 {
		return []any{}
	}
	key := projectedToolsBodyKey{toolFp: toolFp, wafStamp: currentWafStateKey()}
	projectedToolsBodyCache.mu.RLock()
	if cached, ok := projectedToolsBodyCache.entries[key]; ok {
		projectedToolsBodyCache.mu.RUnlock()
		return cached
	}
	projectedToolsBodyCache.mu.RUnlock()

	proj := make([]any, 0, len(catalog))
	for _, td := range catalog {
		if td.Name == AwaitToolName || td.Name == CallToolName {
			continue
		}
		proj = append(proj, map[string]any{
			"name":         td.Name,
			"description":  td.Description,
			"input_schema": td.Parameters,
		})
	}
	proj = proj[:len(proj):len(proj)]

	projectedToolsBodyCache.mu.Lock()
	if len(projectedToolsBodyCache.entries) >= 128 {
		clear(projectedToolsBodyCache.entries)
	}
	projectedToolsBodyCache.entries[key] = proj
	projectedToolsBodyCache.mu.Unlock()
	return proj
}

// decodeHotJSONScalarOrValue decodes one already-validated top-level JSON field value
// preserving numbers as json.Number while avoiding json.Decoder allocations for scalars.
func decodeHotJSONScalarOrValue(raw json.RawMessage) (any, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("empty json value")
	}
	switch trimmed[0] {
	case 'n':
		if bytes.Equal(trimmed, []byte("null")) {
			return nil, nil
		}
	case 't':
		if bytes.Equal(trimmed, []byte("true")) {
			return true, nil
		}
	case 'f':
		if bytes.Equal(trimmed, []byte("false")) {
			return false, nil
		}
	case '"':
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, err
		}
		return s, nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return json.Number(string(trimmed)), nil
	}
	var v any
	if err := unmarshalJSONPreserveNumbers(trimmed, &v); err != nil {
		return nil, err
	}
	return v, nil
}

// decodeHotAPIRequestBody decodes a JSON request object keeping "tools" as raw JSON bytes
// so warm turns resolve sanitizeAndHashToolsRaw(rawTools) in O(1) without unmarshaling
// large tool schemas into nested []any maps, while preserving 100% of top-level fields.
func decodeHotAPIRequestBody(rawBody []byte, path string) (map[string]any, *PrecomputedToolsCatalog, error) {
	trimmedBody := bytes.TrimSpace(rawBody)
	if len(trimmedBody) == 0 {
		return nil, nil, errors.New("unexpected end of JSON input")
	}
	var rawTop map[string]json.RawMessage
	if err := json.Unmarshal(trimmedBody, &rawTop); err != nil {
		return nil, nil, err
	}
	if rawTop == nil {
		return nil, nil, nil
	}
	body := make(map[string]any, len(rawTop))
	var precomp *PrecomputedToolsCatalog
	for k, rawVal := range rawTop {
		if k == "tools" &&
			(path != "/v1/responses" || !bytes.Contains(rawVal, []byte(`"custom"`))) &&
			!bytes.Contains(rawVal, []byte(CallToolName)) &&
			!bytes.Contains(rawVal, []byte(AwaitToolName)) {
			trimmed := bytes.TrimSpace(rawVal)
			if bytes.Equal(trimmed, []byte("null")) {
				body["tools"] = nil
				continue
			}
			if len(trimmed) > 0 && trimmed[0] == '[' {
				cat, fp, digests, tErr := sanitizeAndHashToolsRaw(trimmed)
				if tErr == nil {
					precomp = &PrecomputedToolsCatalog{
						Catalog:     cat,
						ToolFp:      fp,
						ToolDigests: digests,
					}
					body["tools"] = projectedToolsBodyForCatalog(cat, fp)
					continue
				}
			}
		}
		v, err := decodeHotJSONScalarOrValue(rawVal)
		if err != nil {
			return nil, nil, err
		}
		body[k] = v
	}
	return body, precomp, nil
}

// --- W2-05: Reuse pre-marshaled ParkedMcpCall.RawArgsJSON across protocol emitters ---

// resolveToolCallArgsJSON returns pre-marshaled JSON argument bytes for each call in calls,
// reusing ParkedMcpCall.RawArgsJSON from the session when available and falling back to json.Marshal(tc.Input).
func (gs *GatewayServer) resolveToolCallArgsJSON(convKey string, calls []ToolCallItem) []json.RawMessage {
	if len(calls) == 0 {
		return nil
	}
	out := make([]json.RawMessage, len(calls))
	var sess *AcpProjectSession
	if gs != nil && convKey != "" {
		gs.mu.RLock()
		sess = gs.sessions[convKey]
		gs.mu.RUnlock()
	}
	if sess != nil {
		sess.mu.Lock()
		for i, tc := range calls {
			if p, ok := sess.ParkedCalls[tc.ID]; ok && len(p.RawArgsJSON) > 0 {
				out[i] = p.RawArgsJSON
			}
		}
		sess.mu.Unlock()
	}
	for i, tc := range calls {
		if len(out[i]) == 0 {
			out[i], _ = json.Marshal(tc.Input)
		}
	}
	return out
}

func ensureWafPrompt429Flag(ctx context.Context) (context.Context, *atomic.Bool) {
	if ctx != nil {
		if flag, ok := ctx.Value(wafPrompt429SignalKey{}).(*atomic.Bool); ok && flag != nil {
			return ctx, flag
		}
	}
	return WithWafPrompt429Flag(ctx)
}

func isPromptWaf429Response(statusCode int, flag *atomic.Bool, err error) bool {
	if statusCode != http.StatusTooManyRequests {
		return false
	}
	return (flag != nil && flag.Load()) || IsWafPrompt429Error(err)
}

// --- W2-08: Compact typed SSE delta structs (zero map[string]any per token) ---

type sseMsgThinkingBlock struct {
	Type     string `json:"type"`
	Thinking string `json:"thinking"`
}

type sseMsgTextBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type sseMsgBlockStartThinking struct {
	Type         string              `json:"type"`
	Index        int                 `json:"index"`
	ContentBlock sseMsgThinkingBlock `json:"content_block"`
}

type sseMsgBlockStartText struct {
	Type         string          `json:"type"`
	Index        int             `json:"index"`
	ContentBlock sseMsgTextBlock `json:"content_block"`
}

type sseMsgThinkingDelta struct {
	Type     string `json:"type"`
	Thinking string `json:"thinking"`
}

type sseMsgTextDelta struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type sseMsgSignatureDelta struct {
	Type      string `json:"type"`
	Signature string `json:"signature"`
}

type sseMsgBlockDeltaThinking struct {
	Type  string              `json:"type"`
	Index int                 `json:"index"`
	Delta sseMsgThinkingDelta `json:"delta"`
}

type sseMsgBlockDeltaText struct {
	Type  string          `json:"type"`
	Index int             `json:"index"`
	Delta sseMsgTextDelta `json:"delta"`
}

type sseMsgBlockDeltaSignature struct {
	Type  string               `json:"type"`
	Index int                  `json:"index"`
	Delta sseMsgSignatureDelta `json:"delta"`
}

type sseMsgBlockStop struct {
	Type  string `json:"type"`
	Index int    `json:"index"`
}

type sseMsgPing struct {
	Type string `json:"type"`
}

type sseChatDeltaRole struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type sseChatDeltaText struct {
	Content string `json:"content"`
}

type sseChatDeltaReasoning struct {
	ReasoningContent string `json:"reasoning_content"`
}

type sseChatChoiceRole struct {
	Index        int              `json:"index"`
	Delta        sseChatDeltaRole `json:"delta"`
	FinishReason *string          `json:"finish_reason"`
}

type sseChatChoiceText struct {
	Index        int              `json:"index"`
	Delta        sseChatDeltaText `json:"delta"`
	FinishReason *string          `json:"finish_reason"`
}

type sseChatChoiceReasoning struct {
	Index        int                   `json:"index"`
	Delta        sseChatDeltaReasoning `json:"delta"`
	FinishReason *string               `json:"finish_reason"`
}

type sseChatChunkRole struct {
	ID      string               `json:"id"`
	Object  string               `json:"object"`
	Created int64                `json:"created"`
	Model   string               `json:"model"`
	Choices [1]sseChatChoiceRole `json:"choices"`
}

type sseChatChunkText struct {
	ID      string               `json:"id"`
	Object  string               `json:"object"`
	Created int64                `json:"created"`
	Model   string               `json:"model"`
	Choices [1]sseChatChoiceText `json:"choices"`
}

type sseChatChunkReasoning struct {
	ID      string                    `json:"id"`
	Object  string                    `json:"object"`
	Created int64                     `json:"created"`
	Model   string                    `json:"model"`
	Choices [1]sseChatChoiceReasoning `json:"choices"`
}

type sseRespReasoningDelta struct {
	Type           string `json:"type"`
	SequenceNumber int    `json:"sequence_number"`
	ItemID         string `json:"item_id"`
	OutputIndex    int    `json:"output_index"`
	SummaryIndex   int    `json:"summary_index"`
	Delta          string `json:"delta"`
}

type sseRespTextDelta struct {
	Type           string `json:"type"`
	SequenceNumber int    `json:"sequence_number"`
	ItemID         string `json:"item_id"`
	OutputIndex    int    `json:"output_index"`
	ContentIndex   int    `json:"content_index"`
	Delta          string `json:"delta"`
	Logprobs       [0]any `json:"logprobs"`
}

func acceptsGzipEncoding(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, hdr := range r.Header.Values("Accept-Encoding") {
		for _, item := range strings.Split(hdr, ",") {
			part := strings.TrimSpace(item)
			if part == "" {
				continue
			}
			enc := part
			qVal := 1.0
			if semi := strings.IndexByte(part, ';'); semi >= 0 {
				enc = strings.TrimSpace(part[:semi])
				for _, param := range strings.Split(part[semi+1:], ";") {
					param = strings.TrimSpace(param)
					if len(param) >= 2 && (param[0] == 'q' || param[0] == 'Q') && strings.HasPrefix(strings.TrimSpace(param[1:]), "=") {
						rawQ := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(param[1:]), "="))
						if parsed, err := strconv.ParseFloat(rawQ, 64); err == nil {
							qVal = parsed
						}
					}
				}
			}
			if strings.EqualFold(enc, "gzip") && qVal > 0 {
				return true
			}
		}
	}
	return false
}

var (
	sseHeartbeatInterval = 10 * time.Second
	sseWriteTimeout      = 30 * time.Second
)

func setSseWriteDeadline(w io.Writer) {
	if rw, ok := w.(http.ResponseWriter); ok {
		_ = http.NewResponseController(rw).SetWriteDeadline(time.Now().Add(sseWriteTimeout))
	}
}

func clearSseWriteDeadline(w io.Writer) {
	if rw, ok := w.(http.ResponseWriter); ok {
		_ = http.NewResponseController(rw).SetWriteDeadline(time.Time{})
	}
}

func sendSseEvent(w io.Writer, flusher http.Flusher, evName string, data any) {
	setSseWriteDeadline(w)
	b, _ := json.Marshal(data)
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evName, string(b))
	if flusher != nil {
		flusher.Flush()
	}
}

func sendSseComment(w io.Writer, flusher http.Flusher, comment string) {
	setSseWriteDeadline(w)
	_, _ = fmt.Fprintf(w, ": %s\n\n", comment)
	if flusher != nil {
		flusher.Flush()
	}
}

func setAgyTurnHeaders(w http.ResponseWriter, u *TurnUsage) {
	setAgyTurnHeadersOn(w.Header(), u)
}

func setAgyTurnHeadersOn(h http.Header, u *TurnUsage) {
	if h == nil || u == nil {
		return
	}
	if u.ServedModel != "" {
		h.Set("X-Agy-Served-Model", u.ServedModel)
	}
	if u.CacheWarning != "" {
		h.Set("X-Agy-Cache-Warning", u.CacheWarning)
	} else {
		h.Del("X-Agy-Cache-Warning")
	}
}

func effectiveReasoningTokens(res TurnResult, outTok int) int {
	thTok := 0
	if res.Usage != nil && res.Usage.ThinkingTokens > 0 {
		thTok = res.Usage.ThinkingTokens
	} else if len(res.Thinking) > 0 {
		thTok = int(math.Round(float64(len(res.Thinking)) / 3.2))
		if thTok < 1 {
			thTok = 1
		}
	}
	if thTok > outTok {
		thTok = outTok
	}
	if thTok < 0 {
		thTok = 0
	}
	return thTok
}

func isAllowedLoopbackHost(hostHdr string) bool {
	h := strings.ToLower(hostHdr)
	if h == "" || strings.TrimSpace(h) != h {
		return false
	}
	if strings.Contains(h, ":") && h != "::1" && h != "[::1]" {
		host, port, err := net.SplitHostPort(h)
		if err != nil {
			return false
		}
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return false
		}
		h = host
	}
	return h == "127.0.0.1" || h == "localhost" || h == "::1" || h == "[::1]"
}

func isDataPlaneCORSPath(path string) bool {
	return strings.HasPrefix(path, "/v1/") || strings.HasPrefix(path, "/v1beta/")
}

func isDirectLoopbackSameOrigin(r *http.Request) bool {
	if r == nil || len(r.Header.Values("Origin")) > 1 {
		return false
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return false
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return false
	}
	wantScheme := "http"
	if r.TLS != nil {
		wantScheme = "https"
	}
	if !strings.EqualFold(u.Scheme, wantScheme) {
		return false
	}
	reqHost := strings.TrimSpace(r.Host)
	return isAllowedLoopbackHost(reqHost) && strings.EqualFold(reqHost, u.Host)
}

func applyCORSAndSecurityGuards(w http.ResponseWriter, r *http.Request, authActive bool) bool {
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	isDataPlane := isDataPlaneCORSPath(r.URL.Path)
	if isDataPlane && origin != "" && len(r.Header.Values("Origin")) == 1 && AllowedCorsOrigins[origin] {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Expose-Headers", "X-Agy-Served-Model, X-Agy-Cache-Warning, X-Agy-Account, X-Agy-Group, X-Agy-Route-Mode, X-Agy-Failover-Count")
		w.Header().Set("Vary", "Origin")
	}
	isV1Beta := strings.HasPrefix(r.URL.Path, "/v1beta/")
	if !authActive {
		if !isAllowedLoopbackHost(r.Host) {
			if isV1Beta {
				writeGeminiError(w, http.StatusForbidden, "non-loopback Host header rejected on unauthenticated gateway")
				return false
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"permission_error","message":"non-loopback Host header rejected on unauthenticated gateway"}}`))
			return false
		}
		allowedDataPlaneCORS := isDataPlane && len(r.Header.Values("Origin")) == 1 && AllowedCorsOrigins[origin]
		if origin != "" && !allowedDataPlaneCORS && !isDirectLoopbackSameOrigin(r) {
			if isV1Beta {
				writeGeminiError(w, http.StatusForbidden, "cross-origin browser request rejected on unauthenticated loopback gateway")
				return false
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"permission_error","message":"cross-origin browser request rejected on unauthenticated loopback gateway"}}`))
			return false
		}
	}
	if r.Method == http.MethodPost && (strings.HasPrefix(r.URL.Path, "/v1/") || isV1Beta) {
		ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
		allowedCT := strings.HasPrefix(ct, "application/json")
		if r.URL.Path == "/v1/images/edits" && strings.HasPrefix(ct, "multipart/form-data") {
			allowedCT = true
		}
		if (!dataPlaneAuthEnabled() && !allowedCT) || (ct != "" && !allowedCT) {
			if isV1Beta {
				writeGeminiError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
				return false
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnsupportedMediaType)
			if r.URL.Path == "/v1/images/edits" {
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Content-Type must be application/json or multipart/form-data"}}`))
			} else {
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Content-Type must be application/json"}}`))
			}
			return false
		}
	}
	return true
}

func writeMultimodalOrBadRequest(w http.ResponseWriter, err error) {
	status := http.StatusBadRequest
	var mmErr *MultimodalValidationError
	if errors.As(err, &mmErr) && mmErr != nil && mmErr.StatusCode > 0 {
		status = mmErr.StatusCode
	}
	errObj := map[string]any{"type": "invalid_request_error", "message": err.Error()}
	if status == http.StatusRequestEntityTooLarge {
		errObj["code"] = "request_too_large"
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":  "error",
		"error": errObj,
	})
}

func estimateCountTokens(rawBody []byte) (int, error) {
	if len(rawBody) == 0 {
		return 0, errors.New("empty request body")
	}
	var body map[string]any
	if err := unmarshalJSONPreserveNumbers(rawBody, &body); err != nil || body == nil {
		return 0, errors.New("Malformed JSON in count_tokens request")
	}
	return estimateCountTokensFromBody(body)
}

func estimateCountTokensFromBody(body map[string]any) (int, error) {
	if body == nil {
		return 0, errors.New("Malformed JSON in count_tokens request")
	}
	var messages []map[string]any
	if rawMsgs, ok := body["messages"].([]any); ok {
		for _, rm := range rawMsgs {
			if m, okM := rm.(map[string]any); okM {
				messages = append(messages, m)
			}
		}
	}
	mctx := newMediaNormalizeContext(body, messages)
	if isObservedNativeMultimodalUnsupported() {
		mctx.nativeMultimodalEnabled = false
	}
	if err := canonicalizeAndValidateMessagesWithCtx(body, messages, "anthropic", mctx); err != nil {
		return 0, err
	}
	reqModel, _ := body["model"].(string)
	sel := ResolveRequestedModel(reqModel, body)
	_, imgCount, _, err := validateLatestTurnImageBudget(messages, sel.Model)
	if err != nil {
		return 0, err
	}
	if maxImgs := effectiveModelMaxImages(sel.Model); maxImgs > 0 && imgCount > maxImgs {
		imgCount = maxImgs
	}

	charCount := len(normalizeSystemText(body["system"]))
	for _, m := range messages {
		charCount += len(formatSingleMessageText(m))
	}
	if rawTools, ok := body["tools"].([]any); ok {
		if b, err := json.Marshal(rawTools); err == nil {
			charCount += len(b)
		}
	}
	if soInst := extractStructuredOutputInstruction(body); soInst != "" {
		charCount += len(soInst)
	}
	mediaCnt, _ := countMediaRelayBlocks(messages)
	est := int(math.Ceil(float64(charCount)/4.0)) + imgCount*1600 + mediaCnt*1600
	if est < 1 {
		est = 1
	}
	return est, nil
}

// isDashboardAuthPath reports whether path belongs to the admin plane guarded by checkDashboardAuth.
func isDashboardAuthPath(path string) bool {
	switch path {
	case "/", "/dashboard", "/api/dashboard", "/api/quota", "/api/upgrade", "/api/upgrade/approve",
		"/api/accounts", "/api/client-keys", "/api/pi-ultra", "/api/waf/bisect", "/api/pool/resume", "/health", "/v1/health", "/metrics":
		return true
	}
	return strings.HasPrefix(path, "/api/accounts/") ||
		strings.HasPrefix(path, "/api/client-keys/") ||
		strings.HasPrefix(path, "/api/pi-ultra/") ||
		strings.HasPrefix(path, "/api/internal/")
}

// requestAuthActive reports whether the plane serving path enforces credentials; unauthenticated
// planes additionally get loopback Host / same-origin hardening in applyCORSAndSecurityGuards.
func requestAuthActive(path string, dashboardPath, gatewayHealth bool) bool {
	if dashboardPath {
		return dashboardAuthEnabled()
	}
	if gatewayHealth || strings.HasPrefix(path, "/v1/") || strings.HasPrefix(path, "/v1beta/") {
		return dataPlaneAuthEnabled()
	}
	return dashboardAuthEnabled() && dataPlaneAuthEnabled()
}

func (gs *GatewayServer) GatewayOnlyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if p == "/" || p == "/dashboard" || strings.HasPrefix(p, "/dashboard/") ||
			p == "/api" || strings.HasPrefix(p, "/api/") ||
			p == "/api/upgrade" || p == "/api/upgrade/approve" ||
			p == "/metrics" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"Not found on gateway API port"}`))
			return
		}
		gs.serveHTTP(w, r, true)
	})
}

func (gs *GatewayServer) DashboardOnlyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if strings.HasPrefix(p, "/v1/") || strings.HasPrefix(p, "/v1beta/") || strings.HasPrefix(p, "/mcp/") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"Not found on dashboard port"}`))
			return
		}
		gs.ServeHTTP(w, r)
	})
}

const allowedCorsRequestHeaders = "Content-Type, Authorization, x-api-key, x-goog-api-key, x-goog-user-project, x-agy-account, x-agy-group, x-agy-channel, x-agy-pi-account, x-agy-requested-with, anthropic-version, anthropic-beta, anthropic-dangerous-direct-browser-access, OpenAI-Beta, OpenAI-Organization, OpenAI-Project, x-claude-code-session-id, x-pi-session-id, x-session-id, session-id, session_id, thread-id, x-conversation-id, conversation_id, openai-conversation-id, x-client-session-id, x-claude-code-agent-id, x-agent-id, x-subagent-id, x-claude-code-compaction, x-claude-code-context-compacted, x-claude-code-request-class"

func shortItemID(prefix, id string) string {
	clean := strings.TrimSpace(id)
	if clean == "" {
		return prefix + randomHex(6)
	}
	if len(clean) > 12 {
		clean = clean[len(clean)-12:]
	}
	return prefix + clean
}

func respParallelToolCalls(body map[string]any) bool {
	if body != nil {
		if b, ok := body["parallel_tool_calls"].(bool); ok {
			return b
		}
	}
	return true
}

func respToolChoiceEcho(body map[string]any) any {
	if body != nil && body["tool_choice"] != nil {
		return body["tool_choice"]
	}
	return "auto"
}

func hasNonEmptyThreadField(body map[string]any) bool {
	if body == nil {
		return false
	}
	raw, exists := body["thread"]
	if !exists || raw == nil {
		return false
	}
	if s, ok := raw.(string); ok {
		return strings.TrimSpace(s) != ""
	}
	return true
}

func extractNonEmptyPreviousResponseID(body map[string]any) (string, bool) {
	if body == nil {
		return "", false
	}
	raw, exists := body["previous_response_id"]
	if !exists || raw == nil {
		return "", false
	}
	if s, ok := raw.(string); ok {
		trimmed := strings.TrimSpace(s)
		return trimmed, trimmed != ""
	}
	return fmt.Sprint(raw), true
}

func contentValueToBlockSlice(content any) []any {
	switch c := content.(type) {
	case nil:
		return nil
	case string:
		if c == "" {
			return nil
		}
		return []any{map[string]any{"type": "text", "text": c}}
	case []any:
		out := make([]any, len(c))
		copy(out, c)
		return out
	case []map[string]any:
		out := make([]any, len(c))
		for i, item := range c {
			out[i] = item
		}
		return out
	case map[string]any:
		return []any{c}
	default:
		if b, err := json.Marshal(c); err == nil {
			return []any{map[string]any{"type": "text", "text": string(b)}}
		}
		return nil
	}
}

func appendChatAssistantBlocks(convMsgs []any, blocks []any, rawMsg map[string]any) []any {
	if len(convMsgs) > 0 {
		if last, okL := convMsgs[len(convMsgs)-1].(map[string]any); okL && last["role"] == "assistant" {
			prevBlocks := contentValueToBlockSlice(last["content"])
			last["content"] = append(prevBlocks, blocks...)
			if rawMsg != nil && rawMsg["audio"] != nil {
				last["audio"] = rawMsg["audio"]
			}
			return convMsgs
		}
	}
	if rawMsg != nil && len(blocks) == 0 {
		content := ""
		if s, ok := rawMsg["content"].(string); ok && s != "" {
			content = s
		}
		newMsg := map[string]any{"role": "assistant", "content": content}
		if rawMsg["audio"] != nil {
			newMsg["audio"] = rawMsg["audio"]
		}
		return append(convMsgs, newMsg)
	}
	newMsg := map[string]any{"role": "assistant", "content": blocks}
	if rawMsg != nil && rawMsg["audio"] != nil {
		newMsg["audio"] = rawMsg["audio"]
	}
	return append(convMsgs, newMsg)
}

func isRecognizedContentPartMap(ov map[string]any) bool {
	if ov == nil {
		return false
	}
	if mapField(ov, "inlineData", "inline_data") != nil || mapField(ov, "fileData", "file_data") != nil {
		return true
	}
	bType, _ := ov["type"].(string)
	switch bType {
	case "text", "input_text", "output_text":
		_, ok := ov["text"].(string)
		return ok
	case "image_url", "input_image":
		return ov["image_url"] != nil
	case "image":
		return ov["source"] != nil || ov["data"] != nil
	case "image_ref":
		_, ok := ov["url"].(string)
		return ok
	case "input_audio":
		return ov["input_audio"] != nil || ov["data"] != nil
	case "audio":
		return ov["audio"] != nil || ov["source"] != nil || ov["data"] != nil || ov["url"] != nil
	case "video":
		return ov["video"] != nil || ov["source"] != nil || ov["data"] != nil || ov["url"] != nil
	case "audio_url":
		return ov["audio_url"] != nil || ov["url"] != nil
	case "video_url":
		return ov["video_url"] != nil || ov["url"] != nil
	case "document":
		_, ok := ov["source"].(map[string]any)
		return ok
	case "file", "input_file":
		return ov["file"] != nil || ov["file_data"] != nil || ov["file_id"] != nil || ov["file_url"] != nil
	}
	return false
}

func normalizeFunctionOutputContent(outVal any) any {
	if outVal == nil {
		return ""
	}
	switch ov := outVal.(type) {
	case string, []any, []map[string]any:
		return ov
	case map[string]any:
		if isRecognizedContentPartMap(ov) {
			return ov
		}
		if b, err := json.Marshal(ov); err == nil {
			return string(b)
		}
		return fmt.Sprint(ov)
	default:
		if b, err := json.Marshal(ov); err == nil {
			return string(b)
		}
		return fmt.Sprint(ov)
	}
}

const (
	childSlotUsageFinalTrailer    = "X-Agy-Slot-Usage-Final"
	childWafPrompt429FinalTrailer = internalWafPrompt429FinalHeader
)

type childSlotHeaderWriter struct {
	http.ResponseWriter
	gs        *GatewayServer
	reqCtx    context.Context
	committed atomic.Bool
}

func (cw *childSlotHeaderWriter) stamp() {
	if !cw.committed.CompareAndSwap(false, true) {
		return
	}
	if cw.gs != nil {
		cw.Header().Set(internalSlotUsageHeader, fmt.Sprintf("%d/%d", cw.gs.CountOccupiedWorkerSlots(), effectiveMaxLiveWorkers()))
		// Register ONLY the dedicated final trailer so net/http keeps X-Agy-Slot-Usage in the initial headers.
		cw.Header().Add("Trailer", childSlotUsageFinalTrailer)
	}
	if GlobalEngine != nil {
		if startedBin, _, alive := GlobalEngine.StartedBinaryAndHome(); alive && startedBin != "" && startedBin == currentResolvedAgyBin() {
			if caps, ready := GlobalEngine.CapabilitiesReady(); ready {
				if caps.SupportsNativeMultimodal() {
					cw.Header().Set(internalNativeMultimodalHeader, "1")
				} else {
					cw.Header().Set(internalNativeMultimodalHeader, "0")
				}
			}
		}
	}
	// Register ONLY the dedicated final WAF trailer (never internalWafPrompt429Header) so net/http
	// keeps initial X-Agy-Waf-Prompt-429 headers intact for pre-header 429s while allowing post-SSE-heartbeat
	// 429s to propagate X-Agy-Waf-Prompt-429-Final via HTTP chunked trailers.
	cw.Header().Add("Trailer", childWafPrompt429FinalTrailer)
}

func (cw *childSlotHeaderWriter) finish() {
	if !cw.committed.Load() {
		return
	}
	if cw.gs != nil {
		cw.Header().Set(childSlotUsageFinalTrailer, fmt.Sprintf("%d/%d", cw.gs.CountOccupiedWorkerSlots(), effectiveMaxLiveWorkers()))
	}
	if isWafPrompt429InContext(cw.reqCtx) {
		cw.Header().Set(childWafPrompt429FinalTrailer, "1")
	}
}

func (cw *childSlotHeaderWriter) WriteHeader(code int) {
	cw.stamp()
	cw.ResponseWriter.WriteHeader(code)
}

func (cw *childSlotHeaderWriter) Write(b []byte) (int, error) {
	cw.stamp()
	return cw.ResponseWriter.Write(b)
}

func (cw *childSlotHeaderWriter) Flush() {
	cw.stamp()
	if f, ok := cw.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (cw *childSlotHeaderWriter) Unwrap() http.ResponseWriter {
	return cw.ResponseWriter
}

func (gs *GatewayServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	gs.serveHTTP(w, r, false)
}

func (gs *GatewayServer) serveHTTP(w http.ResponseWriter, r *http.Request, gatewayPort bool) {
	reqID := gs.reqCounter.Add(1)
	path := r.URL.Path
	if r.Method == http.MethodPost && (strings.HasPrefix(path, "/v1/") || strings.HasPrefix(path, "/v1beta/")) {
		r = withHttpRequestStart(r, time.Now())
	}

	if r.Method == http.MethodOptions {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if isDataPlaneCORSPath(path) && origin != "" && len(r.Header.Values("Origin")) == 1 && AllowedCorsOrigins[origin] {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", allowedCorsRequestHeaders)
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}

	if gs.IsShuttingDown() && path != "/healthz" && path != "/health" && path != "/v1/health" {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"type":"error","error":{"type":"overloaded_error","message":"Gateway is shutting down"}}`))
		return
	}

	// Single-Port Multi-Tenant MCP Router
	if strings.HasPrefix(path, "/mcp/") {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		tenantKey := strings.TrimPrefix(path, "/mcp/")
		gs.mu.RLock()
		sess := gs.tenants[tenantKey]
		gs.mu.RUnlock()
		if sess == nil {
			if McpTrace {
				LogEvent("MCP_404", "unknown tenant on /mcp/[REDACTED]", map[string]any{"method": r.Method})
			}
			w.WriteHeader(http.StatusNotFound)
			return
		}
		defer gs.syncSessionGauge(sess)
		sess.HandleMcpHTTP(w, r)
		return
	}

	// Unauthenticated liveness probe (docker healthcheck)
	if r.Method == http.MethodGet && path == "/healthz" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
		return
	}

	gatewayHealth := gatewayPort && (path == "/health" || path == "/v1/health")
	dashboardPath := !gatewayHealth && isDashboardAuthPath(path)
	if !applyCORSAndSecurityGuards(w, r, requestAuthActive(path, dashboardPath, gatewayHealth)) {
		return
	}

	if gatewayHealth {
		var ok bool
		r, ok = checkAPIAuthWithRequest(w, r)
		if !ok {
			return
		}
	} else if dashboardPath {
		if !checkDashboardAuth(w, r) {
			return
		}
	} else if strings.HasPrefix(path, "/v1/") || strings.HasPrefix(path, "/v1beta/") {
		var ok bool
		r, ok = checkAPIAuthWithRequest(w, r)
		if !ok {
			return
		}
		r, ok = enforceClientKeyModelAllowlist(w, r)
		if !ok {
			return
		}
		var piHandled bool
		r, piHandled = gs.tryHandlePiUltraAPIRequest(w, r, reqID)
		if piHandled {
			return
		}
		var handled bool
		var finishRoute func()
		r, w, finishRoute, handled = GlobalAccountManager.TryRouteAPIRequestWithFinish(w, r)
		if finishRoute != nil {
			defer finishRoute()
		}
		if handled {
			return
		}
		if isChildAccountWorker() {
			wafCtx, _ := ensureWafPrompt429Flag(r.Context())
			r = r.WithContext(wafCtx)
			cw := &childSlotHeaderWriter{ResponseWriter: w, gs: gs, reqCtx: wafCtx}
			defer cw.finish()
			w = cw
		}
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead && strings.HasPrefix(path, "/api/") {
		defer invalidateAPIDashboardCache()
	}

	if r.Method == http.MethodGet && path == "/api/internal/metrics-lite" {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return
		}
		g := gs.AtomicSessionGauges()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = fmt.Fprintf(w, `{"liveWorkers":%d,"maxLiveWorkers":%d,"hibernatedSessions":%d,"promptsInFlight":%d,"parkedCalls":%d,"capacityFallbackActive":%d}`,
			g.LiveWorkers, effectiveMaxLiveWorkers(), g.HibernatedSessions, promptsInFlightCount(), g.ParkedCalls, g.CapacityFallbackActive)
		return
	}

	if r.Method == http.MethodGet && path == "/api/internal/worker-slots" {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(gs.CollectWorkerSlots(time.Now()))
		return
	}

	if r.Method == http.MethodPost && path == "/api/internal/hibernate-lru" {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return
		}
		var body HibernateLRURequest
		clearReadDeadline := beginPostBodyReadDeadline(w)
		decErr := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&body)
		clearReadDeadline()
		if decErr != nil && !errors.Is(decErr, io.EOF) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		resp := gs.HibernateLRU(body)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(resp)
		return
	}

	if r.Method == http.MethodPost && path == "/api/internal/cancel-parked-session" {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return
		}
		var body struct {
			SessionKey string   `json:"sessionKey"`
			CallIDs    []string `json:"callIds"`
			Reason     string   `json:"reason"`
		}
		clearReadDeadline := beginPostBodyReadDeadline(w)
		decErr := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&body)
		clearReadDeadline()
		if decErr != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		n := gs.CancelParkedConversation(body.SessionKey, body.CallIDs, body.Reason)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "cancelled": n})
		return
	}

	if r.Method == http.MethodPost && path == "/api/internal/monitor-policy" {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return
		}
		var body MonitorPolicy
		clearReadDeadline := beginPostBodyReadDeadline(w)
		decErr := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&body)
		clearReadDeadline()
		if decErr != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		if !isValidMonitorPreset(body.Preset) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid monitorPreset"})
			return
		}
		SetRuntimeMonitorPolicyFromInternal(body)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "policy": currentMonitorPolicySnapshot()})
		return
	}

	if r.Method == http.MethodPost && path == "/api/internal/stop-idle-imagegen" {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return
		}
		stopped := StopImageGenEngineIfIdle()
		warm := GlobalImageGen != nil && GlobalImageGen.IsWarm()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "stopped": stopped, "warm": warm})
		return
	}

	if r.Method == http.MethodPost && path == "/api/internal/stop-idle-mediarelay" {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return
		}
		stopped := StopMediaRelayEngineIfIdle()
		warm := GlobalMediaRelay != nil && GlobalMediaRelay.IsWarm()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "stopped": stopped, "warm": warm})
		return
	}

	if r.Method == http.MethodPost && path == "/api/internal/agent-mode" {
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return
		}
		if !isChildAccountWorker() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"child worker only"}`))
			return
		}
		if !hasNoProxyOrBrowserProbeHeaders(r.Header) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"browser or proxied headers forbidden on internal route"}`))
			return
		}
		ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
		if !strings.HasPrefix(ct, "application/json") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnsupportedMediaType)
			_, _ = w.Write([]byte(`{"ok":false,"error":"Content-Type must be application/json"}`))
			return
		}
		var body struct {
			Mode string `json:"mode"`
		}
		if r.Body == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		clearReadDeadline := beginPostBodyReadDeadline(w)
		rawBody, readErr := io.ReadAll(io.LimitReader(r.Body, 4097))
		clearReadDeadline()
		if readErr != nil || len(rawBody) > 4096 || json.Unmarshal(rawBody, &body) != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		if _, ok := parseAgentModeChoice(body.Mode); !ok {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": fmt.Sprintf("unsupported agent mode %q", body.Mode)})
			return
		}
		eff, stopped, pending := ApplyRuntimeAgentMode(body.Mode)
		if pending && GlobalEngine != nil && GlobalEngine.ModeSwitchPending() {
			gs.prepareAgentModeSwitch()
			if st, _ := GlobalEngine.StopIfAgentModeChanged(); st {
				stopped = true
			}
			pending = (GlobalEngine != nil && GlobalEngine.ModeSwitchPending()) || MediaRelayModeSwitchPending()
		}
		_, cfgMode, src := effectiveAgentModeMeta()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":                     true,
			"agentMode":              eff,
			"agentModeConfig":        cfgMode,
			"agentModeSource":        src,
			"stoppedEngine":          stopped,
			"pendingSwitch":          pending,
			"agentModeSwitchPending": pending,
		})
		return
	}

	if gs.HandleInternalV2326Routes(w, r) {
		return
	}

	if r.Method == http.MethodPost && path == "/api/accounts/agent-mode" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if isChildAccountWorker() {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"primary gateway only"}`))
			return
		}
		if !requireDashboardMutationGuard(w, r) {
			return
		}
		ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
		if !strings.HasPrefix(ct, "application/json") {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			_, _ = w.Write([]byte(`{"ok":false,"error":"Content-Type must be application/json"}`))
			return
		}
		var body struct {
			Mode string `json:"mode"`
		}
		if r.Body == nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		clearReadDeadline := beginPostBodyReadDeadline(w)
		rawBody, readErr := io.ReadAll(io.LimitReader(r.Body, 4097))
		clearReadDeadline()
		if readErr != nil || len(rawBody) > 4096 || json.Unmarshal(rawBody, &body) != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		if _, ok := parseAgentModeChoice(body.Mode); !ok {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": fmt.Sprintf("unsupported agent mode %q (expected auto, custom, or default)", body.Mode)})
			return
		}
		var (
			eff          string
			stopped      bool
			pending      bool
			childPending bool
			err          error
		)
		if GlobalAccountManager != nil {
			var localPending bool
			eff, stopped, localPending, childPending, err = GlobalAccountManager.updateAgentModeDetailed(body.Mode)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
				return
			}
			pending = localPending || childPending
		} else {
			eff, stopped, pending = ApplyRuntimeAgentMode(body.Mode)
		}
		if pending && GlobalEngine != nil && GlobalEngine.ModeSwitchPending() {
			gs.prepareAgentModeSwitch()
			if st, _ := GlobalEngine.StopIfAgentModeChanged(); st {
				stopped = true
			}
			pending = (GlobalEngine != nil && GlobalEngine.ModeSwitchPending()) || MediaRelayModeSwitchPending() || childPending
		}
		_, cfgMode, src := effectiveAgentModeMeta()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":                     true,
			"agentMode":              eff,
			"agentModeConfig":        cfgMode,
			"agentModeSource":        src,
			"stoppedEngine":          stopped,
			"pendingSwitch":          pending,
			"agentModeSwitchPending": pending,
		})
		return
	}

	if path == "/api/accounts" || strings.HasPrefix(path, "/api/accounts/") {
		HandleAccountsAPI(w, r)
		return
	}

	if path == "/api/client-keys" || strings.HasPrefix(path, "/api/client-keys/") {
		HandleClientKeysAPI(w, r)
		return
	}

	if path == "/api/pi-ultra" || strings.HasPrefix(path, "/api/pi-ultra/") {
		gs.handlePiUltraAdminAPI(w, r)
		return
	}

	if r.Method == http.MethodGet && (path == "/" || path == "/dashboard") {
		rawHTML, gzHTML, etag := DashboardHTMLAssets()
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("ETag", etag)
		w.Header().Set("Cache-Control", "private, no-cache")
		w.Header().Set("Vary", "Accept-Encoding")
		if etagMatches(r.Header.Get("If-None-Match"), etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		if acceptsGzipEncoding(r) && len(gzHTML) > 0 {
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(gzHTML)))
			_, _ = w.Write(gzHTML)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(rawHTML)))
		_, _ = w.Write(rawHTML)
		return
	}

	if r.Method == http.MethodGet && path == "/api/dashboard" {
		force := r.URL.Query().Get("refresh") == "1"
		localOnly := r.URL.Query().Get("local_only") == "1" || strings.TrimSpace(r.Header.Get("X-Agy-Federated-Hop")) != ""
		cacheable := !force && !localOnly && r.URL.RawQuery == ""

		var (
			rawBytes []byte
			gzBytes  []byte
			weakETag string
			hit      bool
		)
		var cacheKey apiDashboardCacheKey
		if cacheable {
			cacheKey = currentAPIDashboardCacheKey(gs)
			apiDashboardRespCache.mu.RLock()
			ent := apiDashboardRespCache.entry
			if len(ent.rawBytes) > 0 && ent.cacheKey == cacheKey && time.Since(ent.builtAt) < apiDashboardCacheTTL {
				rawBytes = ent.rawBytes
				gzBytes = ent.gzBytes
				weakETag = ent.weakETag
				hit = true
			}
			apiDashboardRespCache.mu.RUnlock()
		}
		if !hit {
			var payload map[string]any
			if localOnly {
				payload = BuildDashboardPayload(gs, force)
			} else {
				payload = BuildFederatedDashboardPayload(gs, force)
			}
			encoded, _ := json.Marshal(payload)
			rawBytes = append(encoded, '\n')
			sum := sha256.Sum256(rawBytes)
			weakETag = `W/"` + hex.EncodeToString(sum[:8]) + `"`
			if cacheable {
				gzBytes = gzipBytesBestSpeed(rawBytes)
				apiDashboardRespCache.mu.Lock()
				apiDashboardRespCache.entry = apiDashboardCacheEntry{
					rawBytes: rawBytes,
					gzBytes:  gzBytes,
					weakETag: weakETag,
					builtAt:  time.Now(),
					cacheKey: cacheKey,
				}
				apiDashboardRespCache.mu.Unlock()
			} else if force {
				invalidateAPIDashboardCache()
			}
		}

		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("ETag", weakETag)
		w.Header().Set("Cache-Control", "private, no-cache")
		w.Header().Set("Vary", "Accept-Encoding")
		if etagMatches(r.Header.Get("If-None-Match"), weakETag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		if acceptsGzipEncoding(r) {
			if len(gzBytes) == 0 {
				gzBytes = gzipBytesBestSpeed(rawBytes)
			}
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(gzBytes)))
			_, _ = w.Write(gzBytes)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(rawBytes)))
		_, _ = w.Write(rawBytes)
		return
	}

	if r.Method == http.MethodGet && path == "/api/upgrade" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		_ = json.NewEncoder(w).Encode(BuildUpgradePayload())
		return
	}

	if r.Method == http.MethodPost && path == "/api/upgrade/approve" {
		HandleUpgradeApprove(w, r)
		return
	}

	if path == "/api/pool/resume" {
		if r.Method != http.MethodPost {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusMethodNotAllowed)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "method not allowed; use POST /api/pool/resume"})
			return
		}
		if !requireDashboardMutationGuard(w, r) {
			return
		}
		var req struct {
			Note string `json:"note"`
		}
		if r.Body != nil {
			_ = json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req)
		}
		var state PoolHaltState
		if GlobalAccountManager != nil {
			state = GlobalAccountManager.ResumePoolHalt(req.Note)
		}
		InvalidatePeerDashboardCache()
		invalidateAPIDashboardCache()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":       true,
			"poolHalt": state,
		})
		return
	}

	if r.Method == http.MethodPost && path == "/api/waf/bisect" {
		if !requireDashboardMutationGuard(w, r) {
			return
		}
		var req struct {
			ConvKey    string `json:"convKey"`
			SystemText string `json:"systemText"`
			MaxProbes  int    `json:"maxProbes"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 512*1024)).Decode(&req); err != nil {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "error", "error": map[string]any{"type": "invalid_request_error", "message": "invalid JSON body"}})
			return
		}
		convKey := strings.TrimSpace(req.ConvKey)
		sysText := req.SystemText
		if sysText == "" && convKey != "" {
			gs.mu.RLock()
			if sess := gs.sessions[convKey]; sess != nil {
				sess.mu.Lock()
				sysText = sess.SystemText
				sess.mu.Unlock()
			}
			gs.mu.RUnlock()
		}
		if strings.TrimSpace(sysText) == "" {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "error", "error": map[string]any{"type": "invalid_request_error", "message": "missing systemText or active convKey with system prompt"}})
			return
		}
		if convKey == "" {
			convKey = "manual-dashboard-bisect"
		}
		res := RunManualWafBisectForSession(r.Context(), convKey, sysText, nil, req.MaxProbes)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if res.RateLimited {
			w.WriteHeader(http.StatusTooManyRequests)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":                 false,
				"convKey":            convKey,
				"maxProbes":          res.EffectiveMaxProbes,
				"effectiveMaxProbes": res.EffectiveMaxProbes,
				"rateLimited":        true,
				"error": map[string]any{
					"type":    "rate_limit_error",
					"message": res.RateLimitReason,
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":                 true,
			"convKey":            convKey,
			"maxProbes":          res.EffectiveMaxProbes,
			"effectiveMaxProbes": res.EffectiveMaxProbes,
			"healed":             res.Healed,
			"learned":            res.Learned,
			"probesUsed":         res.ProbesUsed,
			"promptWaf429":       res.PromptWaf429,
		})
		return
	}

	if r.Method == http.MethodGet && path == "/api/quota" {
		force := r.URL.Query().Get("refresh") == "1"
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		if primaryAccountDisabled() {
			_ = json.NewEncoder(w).Encode(buildLightweightFederatedQuotaPayload(force))
			return
		}
		payload := BuildDashboardPayload(gs, force)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"now":     payload["now"],
			"gateway": payload["gateway"],
			"quota":   payload["quota"],
			"windows": payload["windows"],
		})
		return
	}

	if r.Method == http.MethodGet && (path == "/health" || path == "/v1/health") {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(gs.GetStats())
		return
	}

	if r.Method == http.MethodGet && path == "/metrics" {
		metricsBody := RenderPrometheusMetrics(gs)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Add("Vary", "Accept-Encoding")
		if acceptsGzipEncoding(r) {
			w.Header().Set("Content-Encoding", "gzip")
			zw := metricsGzipWriterPool.Get().(*gzip.Writer)
			zw.Reset(w)
			_, _ = io.WriteString(zw, metricsBody)
			_ = zw.Close()
			zw.Reset(io.Discard)
			metricsGzipWriterPool.Put(zw)
			return
		}
		_, _ = io.WriteString(w, metricsBody)
		return
	}

	if r.Method == http.MethodGet && path == "/v1/models" {
		modelsList, boundAccID := GlobalAccountManager.FilterModelsForRequest(r, ListModelsForAPI())
		if allowed, _ := callerCanAccessPiUltra(r); allowed {
			if piModels := GlobalPiUltraManager.ListModelsForAPI(); len(piModels) > 0 {
				modelsList = append(modelsList, filterModelsByClientKey(r, piModels, "id")...)
			}
		}
		if boundAccID != "" {
			w.Header().Set("X-Agy-Account", boundAccID)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"object": "list",
			"data":   modelsList,
		})
		return
	}

	if strings.HasPrefix(path, "/v1beta/") {
		gs.handleGeminiV1Beta(w, r, reqID)
		return
	}

	if r.Method == http.MethodPost && path == "/v1/images/generations" {
		gs.handleImagesGenerations(w, r, reqID)
		return
	}

	if r.Method == http.MethodPost && path == "/v1/images/edits" {
		gs.handleImagesEdits(w, r, reqID)
		return
	}

	if r.Method == http.MethodPost && path == "/v1/messages/count_tokens" {
		var raw []byte
		var err error
		if preRead, ok := preReadBodyFromContext(r); ok {
			raw = preRead
		} else {
			raw, err = readBoundedRequestBody(w, r, MaxBodyBytes)
		}
		if err != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Request body exceeds maximum size"}}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Failed to read request body"}}`))
			return
		}
		if len(raw) == 0 {
			writeMultimodalOrBadRequest(w, errors.New("empty request body"))
			return
		}
		var parsedBody map[string]any
		if err := unmarshalJSONPreserveNumbers(raw, &parsedBody); err != nil || parsedBody == nil {
			writeMultimodalOrBadRequest(w, errors.New("Malformed JSON in count_tokens request"))
			return
		}
		raw = nil
		clearPreReadBody(r)
		if hasNonEmptyThreadField(parsedBody) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "error",
				"error": map[string]any{
					"type":    "thread_not_found",
					"message": "Message thread storage is not supported on this gateway; please resend full message history without thread.",
				},
			})
			return
		}
		est, err := estimateCountTokensFromBody(parsedBody)
		if err != nil {
			writeMultimodalOrBadRequest(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"input_tokens": est})
		return
	}

	if r.Method == http.MethodPost && (path == "/v1/messages" || path == "/v1/chat/completions" || path == "/v1/responses") {
		if tripped, reason := IsTosTripped(); tripped {
			recordPrimaryDirectOutcome(r, http.StatusServiceUnavailable, "tos_circuit_breaker", "", reason)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("x-should-retry", "false")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "error",
				"error": map[string]any{
					"type":    "tos_circuit_breaker",
					"message": "Gateway halted by ToS circuit breaker (delete runtime/tos-tripped to reset): " + reason,
				},
			})
			return
		}
		var rawBody []byte
		var err error
		if preRead, ok := preReadBodyFromContext(r); ok {
			rawBody = preRead
		} else {
			rawBody, err = readBoundedRequestBody(w, r, MaxBodyBytes)
		}
		if err != nil {
			var maxBytesErr *http.MaxBytesError
			w.Header().Set("Content-Type", "application/json")
			if errors.As(err, &maxBytesErr) {
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Request body exceeds maximum size"}}`))
			} else {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Failed to read request body"}}`))
			}
			return
		}
		if len(rawBody) == 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"Empty JSON request body"}}`))
			return
		}
		body, precompTools, decErr := decodeHotAPIRequestBody(rawBody, path)
		if decErr != nil || body == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type":  "error",
				"error": map[string]any{"type": "invalid_request_error", "message": "Malformed JSON request body: " + fmt.Sprint(decErr)},
			})
			return
		}
		rawBody = nil
		clearPreReadBody(r)
		if precompTools != nil {
			r = withPrecomputedToolsCatalog(r, *precompTools)
		}
		defer invalidateAPIDashboardCache()

		if reqModel, _ := body["model"].(string); IsPiUltraModelName(reqModel) || hasExplicitPiUltraChannelHeader(r) {
			if allowed, _ := callerCanAccessPiUltra(r); !allowed {
				writeAccountRouteError(w, path, http.StatusForbidden, "permission_error", "pi_ultra_scope_denied",
					"Account/group-scoped API keys or headers cannot access the isolated pi-ultra/* lane")
				return
			}
			writePiUltraError(w, path, http.StatusServiceUnavailable, "service_unavailable",
				"pi-ultra lane requires official pi CLI (@earendil-works/pi-coding-agent >= 1.9.0) installed in PATH", true)
			return
		}

		if path == "/v1/chat/completions" {
			if reqModel, _ := body["model"].(string); isImageGenCanonicalModel(reqModel) {
				gs.handleChatCompletionsImageGen(w, r, reqID, reqModel, body)
				return
			}
		}

		if path == "/v1/messages" && hasNonEmptyThreadField(body) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"type": "error",
				"error": map[string]any{
					"type":    "thread_not_found",
					"message": "Message thread storage is not supported on this gateway; please resend full message history without thread.",
				},
			})
			return
		}
		if path == "/v1/responses" {
			if prevID, hasPrev := extractNonEmptyPreviousResponseID(body); hasPrev {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"type": "error",
					"error": map[string]any{
						"type":    "invalid_request_error",
						"code":    "previous_response_not_found",
						"param":   "previous_response_id",
						"message": fmt.Sprintf("Previous response with id %q not found (gateway responses use store=false; send full conversation input).", prevID),
					},
				})
				return
			}
		}

		customToolNames := make(map[string]bool)
		if path == "/v1/responses" {
			var sysParts []string
			if rawInst, hasInst := body["instructions"]; hasInst && rawInst != nil {
				instTxt, instErr := extractSystemTextStrict(rawInst, "instructions")
				if instErr != nil {
					writeMultimodalOrBadRequest(w, instErr)
					return
				}
				if instTxt != "" {
					sysParts = append(sysParts, instTxt)
				}
			}
			var items []any
			if rawIn, hasIn := body["input"]; hasIn && rawIn != nil {
				if sIn, ok := rawIn.(string); ok {
					items = []any{map[string]any{"type": "message", "role": "user", "content": sIn}}
				} else if arrIn, ok := rawIn.([]any); ok {
					items = arrIn
				} else {
					writeMultimodalOrBadRequest(w, errors.New("input must be a string or an array of input items"))
					return
				}
			}
			seenConvItem := false
			var convMsgs []any
			lastWasToolOutputs := false
			appendRespAssistantBlocks := func(blocks []any) {
				if len(convMsgs) > 0 {
					if last, ok := convMsgs[len(convMsgs)-1].(map[string]any); ok && last["role"] == "assistant" {
						prevBlocks := contentValueToBlockSlice(last["content"])
						last["content"] = append(prevBlocks, blocks...)
						lastWasToolOutputs = false
						return
					}
				}
				convMsgs = append(convMsgs, map[string]any{"role": "assistant", "content": blocks})
				lastWasToolOutputs = false
			}
			appendRespToolOutput := func(trBlock map[string]any) {
				if len(convMsgs) > 0 && lastWasToolOutputs {
					if last, ok := convMsgs[len(convMsgs)-1].(map[string]any); ok && last["role"] == "user" {
						if prevArr, okA := last["content"].([]any); okA {
							last["content"] = append(prevArr, trBlock)
							return
						}
					}
				}
				convMsgs = append(convMsgs, map[string]any{"role": "user", "content": []any{trBlock}})
				lastWasToolOutputs = true
			}
			for i, rawIt := range items {
				if len(convMsgs) > 0 {
					seenConvItem = true
				}
				it, ok := rawIt.(map[string]any)
				if !ok {
					writeMultimodalOrBadRequest(w, fmt.Errorf("input[%d] must be an object", i))
					return
				}
				t, _ := it["type"].(string)
				if t == "" && it["role"] != nil {
					t = "message"
				}
				switch t {
				case "message":
					role, _ := it["role"].(string)
					if !seenConvItem && (role == "system" || role == "developer") {
						sysTxt, sysErr := extractSystemTextStrict(it["content"], fmt.Sprintf("input[%d].content", i))
						if sysErr != nil {
							writeMultimodalOrBadRequest(w, sysErr)
							return
						}
						if sysTxt != "" {
							sysParts = append(sysParts, sysTxt)
						}
					} else if role == "assistant" {
						blocks := contentValueToBlockSlice(it["content"])
						if len(blocks) > 0 {
							appendRespAssistantBlocks(blocks)
						} else {
							appendRespAssistantBlocks([]any{map[string]any{"type": "text", "text": ""}})
						}
						seenConvItem = true
					} else {
						convMsgs = append(convMsgs, map[string]any{"role": "user", "content": it["content"]})
						lastWasToolOutputs = false
						seenConvItem = true
					}
				case "reasoning":
					seenConvItem = true
					continue
				case "function_call", "custom_tool_call":
					seenConvItem = true
					cid, _ := it["call_id"].(string)
					if cid == "" {
						cid, _ = it["id"].(string)
					}
					if cid == "" {
						cid = "call_" + randomHex(4)
					}
					parsedArgs := make(map[string]any)
					if t == "custom_tool_call" {
						inStr, _ := it["input"].(string)
						parsedArgs["input"] = inStr
					} else if argStr, okA := it["arguments"].(string); okA && strings.TrimSpace(argStr) != "" {
						_ = unmarshalJSONPreserveNumbers([]byte(argStr), &parsedArgs)
					} else if argMap, okM := it["arguments"].(map[string]any); okM {
						parsedArgs = argMap
					}
					tName, _ := it["name"].(string)
					appendRespAssistantBlocks([]any{
						map[string]any{"type": "tool_use", "id": cid, "name": tName, "input": parsedArgs},
					})
				case "function_call_output", "custom_tool_call_output":
					seenConvItem = true
					cid, _ := it["call_id"].(string)
					if cid == "" {
						cid, _ = it["id"].(string)
					}
					outVal := normalizeFunctionOutputContent(it["output"])
					appendRespToolOutput(map[string]any{
						"type":        "tool_result",
						"tool_use_id": cid,
						"content":     outVal,
					})
				default:
					writeMultimodalOrBadRequest(w, newMMError(http.StatusBadRequest, fmt.Sprintf("input[%d].type", i), fmt.Sprintf("unsupported input item type %q", t)))
					return
				}
			}
			if len(sysParts) > 0 && body["system"] == nil {
				body["system"] = strings.Join(sysParts, "\n\n")
			}
			body["messages"] = convMsgs
			delete(body, "input")
			if rawTools, okT := body["tools"].([]any); okT {
				var normTools []any
				for _, rt := range rawTools {
					if tm, okM := rt.(map[string]any); okM && tm["type"] == "custom" {
						tName, _ := tm["name"].(string)
						tDesc, _ := tm["description"].(string)
						if tName != "" {
							customToolNames[tName] = true
							firstLine := strings.TrimSpace(tDesc)
							if idx := strings.IndexByte(firstLine, '\n'); idx >= 0 {
								firstLine = strings.TrimSpace(firstLine[:idx])
							}
							const customHint = "Pass free-form text in arguments.input."
							desc := customHint
							if firstLine != "" {
								if len(firstLine)+len(customHint)+3 > 300 {
									firstLine = truncateRunes(firstLine, 300-len(customHint)-4)
								}
								desc = firstLine + " (" + customHint + ")"
							}
							normTools = append(normTools, map[string]any{
								"name":        tName,
								"description": desc,
								"parameters": map[string]any{
									"type": "object",
									"properties": map[string]any{
										"input": map[string]any{
											"type":        "string",
											"description": "Raw free-form text input for this custom tool.",
										},
									},
									"required": []string{"input"},
								},
							})
							continue
						}
					}
					normTools = append(normTools, rt)
				}
				body["tools"] = normTools
			}
		}

		if path == "/v1/chat/completions" {
			if rawMsgs, ok := body["messages"].([]any); ok {
				var sysParts []string
				var convMsgs []any
				lastWasToolOutputs := false
				appendChatAssistant := func(blocks []any, rawMsg map[string]any) {
					convMsgs = appendChatAssistantBlocks(convMsgs, blocks, rawMsg)
					lastWasToolOutputs = false
				}
				for i, rm := range rawMsgs {
					m, okM := rm.(map[string]any)
					if !okM {
						continue
					}
					role, _ := m["role"].(string)
					if role == "system" || role == "developer" {
						if len(convMsgs) == 0 {
							sysTxt, sysErr := extractSystemTextStrict(m["content"], fmt.Sprintf("messages[%d].content", i))
							if sysErr != nil {
								writeMultimodalOrBadRequest(w, sysErr)
								return
							}
							if sysTxt != "" {
								sysParts = append(sysParts, sysTxt)
							}
							continue
						}
						cloned := make(map[string]any, len(m))
						for k, v := range m {
							cloned[k] = v
						}
						cloned["role"] = "user"
						m = cloned
						role = "user"
					}
					if role == "tool" {
						tcID, _ := m["tool_call_id"].(string)
						if tcID == "" {
							tcID, _ = m["id"].(string)
						}
						outVal := normalizeFunctionOutputContent(m["content"])
						trBlock := map[string]any{"type": "tool_result", "tool_use_id": tcID, "content": outVal}
						if len(convMsgs) > 0 && lastWasToolOutputs {
							if last, okL := convMsgs[len(convMsgs)-1].(map[string]any); okL && last["role"] == "user" {
								if prevArr, okA := last["content"].([]any); okA {
									last["content"] = append(prevArr, trBlock)
									continue
								}
							}
						}
						convMsgs = append(convMsgs, map[string]any{
							"role":    "user",
							"content": []any{trBlock},
						})
						lastWasToolOutputs = true
					} else if role == "assistant" {
						var blocks []any
						blocks = append(blocks, contentValueToBlockSlice(m["content"])...)
						if tcs, okTC := m["tool_calls"].([]any); okTC && len(tcs) > 0 {
							for _, rtc := range tcs {
								tc, okT := rtc.(map[string]any)
								if !okT {
									continue
								}
								fn, _ := tc["function"].(map[string]any)
								fName, _ := fn["name"].(string)
								fArgsStr, _ := fn["arguments"].(string)
								parsedArgs := make(map[string]any)
								if strings.TrimSpace(fArgsStr) != "" {
									_ = unmarshalJSONPreserveNumbers([]byte(fArgsStr), &parsedArgs)
								}
								idStr, _ := tc["id"].(string)
								if idStr == "" {
									idStr = "call_" + randomHex(4)
								}
								blocks = append(blocks, map[string]any{
									"type":  "tool_use",
									"id":    idStr,
									"name":  fName,
									"input": parsedArgs,
								})
							}
							appendChatAssistant(blocks, m)
							continue
						}
						appendChatAssistant(blocks, m)
					} else {
						convMsgs = append(convMsgs, m)
						lastWasToolOutputs = false
					}
				}
				if body["system"] == nil && len(sysParts) > 0 {
					body["system"] = strings.Join(sysParts, "\n")
				}
				body["messages"] = convMsgs
			}
		}

		if body["max_tokens"] == nil {
			if mct, ok := toInt(body["max_completion_tokens"]); ok && mct > 0 {
				body["max_tokens"] = mct
			} else if mot, ok := toInt(body["max_output_tokens"]); ok && mot > 0 {
				body["max_tokens"] = mot
			}
		}

		var messages []map[string]any
		if rawMsgs, ok := body["messages"].([]any); ok {
			for _, rm := range rawMsgs {
				if m, okM := rm.(map[string]any); okM {
					messages = append(messages, m)
				}
			}
		}
		delete(body, "messages")
		delete(body, "input")

		if err := CanonicalizeAndValidateMessages(body, messages, path); err != nil {
			writeMultimodalOrBadRequest(w, err)
			return
		}

		reqModel, _ := body["model"].(string)
		selModel := ResolveRequestedModel(reqModel, body)
		if _, _, _, err := validateLatestTurnImageBudget(messages, selModel.Model); err != nil {
			writeMultimodalOrBadRequest(w, err)
			return
		}
		displayModel := normalizeDisplayModel(reqModel, body)
		msgID := "msg_" + randomHex(12)
		isStream, _ := body["stream"].(bool)
		maxTok, _ := toInt(body["max_tokens"])
		var toolsLen int
		if ta, ok := body["tools"].([]any); ok {
			toolsLen = len(ta)
		}

		reqLogMeta := map[string]any{
			"requestedModel":  reqModel,
			"displayModel":    displayModel,
			"stream":          isStream,
			"maxTokens":       maxTok,
			"messagesCount":   len(messages),
			"toolsCount":      toolsLen,
			"sessionIdHeader": r.Header.Get("x-claude-code-session-id"),
		}
		if LogHeaders {
			ccHeaders := make(map[string]string)
			for k, vals := range r.Header {
				lk := strings.ToLower(k)
				if strings.HasPrefix(lk, "x-claude-code-") || lk == "x-session-id" || lk == "session-id" || lk == "thread-id" || lk == "x-conversation-id" {
					ccHeaders[lk] = strings.Join(vals, ",")
				}
			}
			reqLogMeta["hintHeaders"] = ccHeaders
			if meta, ok := body["metadata"].(map[string]any); ok {
				reqLogMeta["metadata"] = meta
			}
		}
		LogEvent("HTTP_REQ", fmt.Sprintf("REQ #%d %s %s", reqID, r.Method, path), reqLogMeta)

		// Local fast replies exist only for Claude Code's own background probes, which only use
		// the Anthropic endpoint; OpenAI-protocol requests always reach the model.
		isSuggestion, isSpinner := false, false
		isQuotaProbe := false
		if path == "/v1/messages" {
			isSuggestion, isSpinner = detectClientUtilityProbe(messages)
			isQuotaProbe = maxTok == 1 && isClaudeCodeClient(r, body)
		}
		if isQuotaProbe || isSuggestion || isSpinner {
			markRoutedSkipHealth(r)
			fastReply := "OK"
			if isSuggestion {
				fastReply = ""
			} else if isSpinner {
				fastReply = "Analyzing project files and changes"
			}
			LogEvent("HTTP_FASTPATH", fmt.Sprintf("REQ #%d Fast-responding to utility probe", reqID), nil)
			if isStream {
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.Header().Set("Cache-Control", "no-cache, no-transform")
				flusher, _ := w.(http.Flusher)
				sendSseEvent(w, flusher, "message_start", map[string]any{
					"type": "message_start",
					"message": map[string]any{
						"id": msgID, "type": "message", "role": "assistant", "model": displayModel,
						"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
						"usage": map[string]any{"input_tokens": 10, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0, "output_tokens": 1},
					},
				})
				sendSseEvent(w, flusher, "content_block_start", map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}})
				sendSseEvent(w, flusher, "content_block_delta", map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": fastReply}})
				sendSseEvent(w, flusher, "content_block_stop", map[string]any{"type": "content_block_stop", "index": 0})
				sendSseEvent(w, flusher, "message_delta", map[string]any{
					"type":  "message_delta",
					"delta": map[string]any{"stop_reason": "end_turn", "stop_sequence": nil},
					"usage": map[string]any{"output_tokens": 1},
				})
				sendSseEvent(w, flusher, "message_stop", map[string]any{"type": "message_stop"})
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": msgID, "type": "message", "role": "assistant", "model": displayModel,
				"content":     []map[string]any{{"type": "text", "text": fastReply}},
				"stop_reason": "end_turn", "stop_sequence": nil,
				"usage": map[string]any{"input_tokens": 10, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0, "output_tokens": 1},
			})
			return
		}

		// 1. Streaming Anthropic /v1/messages
		if isStream && path == "/v1/messages" {
			stream := protocol.NewSSEStreamSession(w, protocol.SSEStreamOptions{
				HeartbeatInterval: sseHeartbeatInterval,
				WriteTimeout:      sseWriteTimeout,
			})
			defer stream.ClearDeadline()

			msgStarted := false
			ensureMsgStartLocked := func(sw *protocol.StreamWriter, inT, crT int, flush bool) {
				if msgStarted {
					return
				}
				msgStarted = true
				ev := map[string]any{
					"type": "message_start",
					"message": map[string]any{
						"id": msgID, "type": "message", "role": "assistant", "model": displayModel,
						"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
						"usage": map[string]any{"input_tokens": inT, "cache_creation_input_tokens": 0, "cache_read_input_tokens": crT, "output_tokens": 0},
					},
				}
				if flush {
					_ = sw.WriteJSONEvent("message_start", ev)
				} else {
					_ = sw.WriteJSONEventNoFlush("message_start", ev)
				}
			}
			emit := func(ev string, data any) {
				_ = stream.WriteJSONEvent(ev, data)
			}

			thinkStartEv := &sseMsgBlockStartThinking{
				Type:         "content_block_start",
				ContentBlock: sseMsgThinkingBlock{Type: "thinking"},
			}
			thinkDeltaEv := &sseMsgBlockDeltaThinking{
				Type:  "content_block_delta",
				Delta: sseMsgThinkingDelta{Type: "thinking_delta"},
			}
			sigDeltaEv := &sseMsgBlockDeltaSignature{
				Type:  "content_block_delta",
				Delta: sseMsgSignatureDelta{Type: "signature_delta", Signature: "agy-gemini-4-argon-signature"},
			}
			textStartEv := &sseMsgBlockStartText{
				Type:         "content_block_start",
				ContentBlock: sseMsgTextBlock{Type: "text"},
			}
			textDeltaEv := &sseMsgBlockDeltaText{
				Type:  "content_block_delta",
				Delta: sseMsgTextDelta{Type: "text_delta"},
			}
			blockStopEv := &sseMsgBlockStop{Type: "content_block_stop"}
			pingEv := &sseMsgPing{Type: "ping"}

			curBlockType := ""
			nextIdx := 0
			closeBlockLocked := func(sw *protocol.StreamWriter, flush bool) {
				if curBlockType == "thinking" {
					ensureMsgStartLocked(sw, 0, 0, false)
					sigDeltaEv.Index = nextIdx - 1
					_ = sw.WriteJSONEventNoFlush("content_block_delta", sigDeltaEv)
					blockStopEv.Index = nextIdx - 1
					if flush {
						_ = sw.WriteJSONEvent("content_block_stop", blockStopEv)
					} else {
						_ = sw.WriteJSONEventNoFlush("content_block_stop", blockStopEv)
					}
				} else if curBlockType == "text" {
					ensureMsgStartLocked(sw, 0, 0, false)
					blockStopEv.Index = nextIdx - 1
					if flush {
						_ = sw.WriteJSONEvent("content_block_stop", blockStopEv)
					} else {
						_ = sw.WriteJSONEventNoFlush("content_block_stop", blockStopEv)
					}
				}
				curBlockType = ""
			}
			closeBlock := func() {
				if curBlockType == "" {
					return
				}
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					closeBlockLocked(sw, true)
				})
			}

			onDelta := func(chunk DeltaChunk) {
				if chunk.Type == "thinking" && chunk.Thinking != "" {
					stream.DoLocked(func(sw *protocol.StreamWriter) {
						ensureMsgStartLocked(sw, 0, 0, false)
						if curBlockType != "thinking" {
							closeBlockLocked(sw, false)
							curBlockType = "thinking"
							idx := nextIdx
							nextIdx++
							thinkStartEv.Index = idx
							_ = sw.WriteJSONEventNoFlush("content_block_start", thinkStartEv)
						}
						thinkDeltaEv.Index = nextIdx - 1
						thinkDeltaEv.Delta.Thinking = chunk.Thinking
						_ = sw.WriteJSONEvent("content_block_delta", thinkDeltaEv)
					})
				} else if chunk.Type == "text" && chunk.Text != "" {
					stream.DoLocked(func(sw *protocol.StreamWriter) {
						ensureMsgStartLocked(sw, 0, 0, false)
						if curBlockType != "text" {
							closeBlockLocked(sw, false)
							curBlockType = "text"
							idx := nextIdx
							nextIdx++
							textStartEv.Index = idx
							_ = sw.WriteJSONEventNoFlush("content_block_start", textStartEv)
						}
						textDeltaEv.Index = nextIdx - 1
						textDeltaEv.Delta.Text = chunk.Text
						_ = sw.WriteJSONEvent("content_block_delta", textDeltaEv)
					})
				}
			}

			// Segmented SSE heartbeats: W3C comment before message_start, event: ping after.
			stream.StartHeartbeat(func(sw *protocol.StreamWriter) {
				if msgStarted {
					_ = sw.WriteJSONEvent("ping", pingEv)
				} else {
					sw.WriteRaw(": ping\n\n")
				}
			})
			defer stream.StopHeartbeat()

			r = withSessionWarnHook(r, func(warn string) {
				stream.SetPreHeader("X-Agy-Cache-Warning", warn)
			})
			wafCtx, wafPrompt429Flag := ensureWafPrompt429Flag(r.Context())
			r = r.WithContext(wafCtx)
			res, err := gs.HandleMessagesRequest(r, body, messages, onDelta)
			stream.StopHeartbeat()
			closeBlock()
			if err == nil {
				if softErr := DetectAntigravitySoftError(res.Text); softErr != nil {
					err = softErr
				}
			}
			if err != nil {
				statusCode, errType, retryAfter, errMsg := classifyUpstreamError(err)
				raHdr := ""
				if retryAfter {
					raHdr = extractRetryAfterHeaderValue(errMsg)
				}
				wafPrompt429 := isPromptWaf429Response(statusCode, wafPrompt429Flag, err)
				if wafPrompt429 && wafPrompt429Flag != nil {
					wafPrompt429Flag.Store(true)
				}
				recordPrimaryDirectOutcome(r, statusCode, errType, raHdr, errMsg)
				LogEvent("HTTP_ERR", fmt.Sprintf("REQ #%d Failed: %v", reqID, err), nil)
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					if !sw.HeadersCommitted() {
						var extra map[string]string
						if retryAfter {
							extra = map[string]string{"Retry-After": raHdr}
						}
						if shouldSetNoRetryHeader(errType, errMsg) {
							if extra == nil {
								extra = map[string]string{}
							}
							extra["x-should-retry"] = "false"
						}
						if isChildAccountWorker() {
							if wafPrompt429 {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalWafPrompt429Header] = "1"
							}
							if isGlobalWorkerSlotError(statusCode, errType, errMsg, nil) {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalGlobalSlotFullHeader] = "1"
							} else if isLocalWorkerSlotError(statusCode, errType, errMsg, nil) {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalLocalSlotFullHeader] = "1"
							}
						}
						sw.CommitErrorStatus(statusCode, extra, "")
					}
					errObj := map[string]any{"type": errType, "message": errMsg}
					if statusCode == http.StatusRequestEntityTooLarge {
						errObj["code"] = "request_too_large"
					}
					sw.WriteSSEEvent("error", map[string]any{
						"type":  "error",
						"error": errObj,
					})
				})
				return
			}

			inTok, crTok, outTok := res.Usage.ClientTokens()
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				if !sw.HeadersCommitted() {
					setAgyTurnHeadersOn(sw.Header(), res.Usage)
				}
				ensureMsgStartLocked(sw, inTok, crTok, true)
			})

			if len(res.ToolCalls) == 0 && nextIdx == 0 {
				idx := nextIdx
				nextIdx++
				textStartEv.Index = idx
				textDeltaEv.Index = idx
				textDeltaEv.Delta.Text = res.Text
				blockStopEv.Index = idx
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					_ = sw.WriteJSONEventNoFlush("content_block_start", textStartEv)
					_ = sw.WriteJSONEventNoFlush("content_block_delta", textDeltaEv)
					_ = sw.WriteJSONEvent("content_block_stop", blockStopEv)
				})
			}

			toolArgsJSON := gs.resolveToolCallArgsJSON(res.ConvKey, res.ToolCalls)
			for i, tc := range res.ToolCalls {
				idx := nextIdx
				nextIdx++
				inJson := toolArgsJSON[i]
				emit("content_block_start", map[string]any{
					"type": "content_block_start", "index": idx,
					"content_block": map[string]any{"type": "tool_use", "id": tc.ID, "name": tc.Name, "input": map[string]any{}},
				})
				emit("content_block_delta", map[string]any{
					"type": "content_block_delta", "index": idx,
					"delta": map[string]any{"type": "input_json_delta", "partial_json": string(inJson)},
				})
				emit("content_block_stop", map[string]any{"type": "content_block_stop", "index": idx})
			}

			stopReason := "end_turn"
			if len(res.ToolCalls) > 0 {
				stopReason = "tool_use"
			} else if res.StopReason == "max_tokens" {
				stopReason = "max_tokens"
			}
			emit("message_delta", map[string]any{
				"type":  "message_delta",
				"delta": map[string]any{"stop_reason": stopReason, "stop_sequence": nil},
				"usage": map[string]any{
					"input_tokens":                inTok,
					"cache_creation_input_tokens": 0,
					"cache_read_input_tokens":     crTok,
					"output_tokens":               outTok,
				},
			})
			emit("message_stop", map[string]any{"type": "message_stop"})
			return
		}

		// 2. Streaming OpenAI /v1/chat/completions
		if isStream && path == "/v1/chat/completions" {
			stream := protocol.NewSSEStreamSession(w, protocol.SSEStreamOptions{
				HeartbeatInterval: sseHeartbeatInterval,
				WriteTimeout:      sseWriteTimeout,
			})
			defer stream.ClearDeadline()

			createdTs := time.Now().Unix()
			cmplID := "chatcmpl-" + msgID
			roleSent := false
			roleChunk := &sseChatChunkRole{
				ID:      cmplID,
				Object:  "chat.completion.chunk",
				Created: createdTs,
				Model:   displayModel,
				Choices: [1]sseChatChoiceRole{{
					Index: 0,
					Delta: sseChatDeltaRole{Role: "assistant", Content: ""},
				}},
			}
			thinkChunk := &sseChatChunkReasoning{
				ID:      cmplID,
				Object:  "chat.completion.chunk",
				Created: createdTs,
				Model:   displayModel,
			}
			textChunk := &sseChatChunkText{
				ID:      cmplID,
				Object:  "chat.completion.chunk",
				Created: createdTs,
				Model:   displayModel,
			}
			writeChunkLocked := func(sw *protocol.StreamWriter, delta map[string]any, finish any, usage map[string]any) {
				payload := map[string]any{
					"id":      cmplID,
					"object":  "chat.completion.chunk",
					"created": createdTs,
					"model":   displayModel,
					"choices": []map[string]any{{"index": 0, "delta": delta, "finish_reason": finish}},
				}
				if usage != nil {
					payload["usage"] = usage
				}
				_ = sw.WriteDataJSON(payload)
			}
			sendChunk := func(delta map[string]any, finish any, usage map[string]any) {
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					if !roleSent {
						roleSent = true
						_ = sw.WriteDataJSONNoFlush(roleChunk)
					}
					writeChunkLocked(sw, delta, finish, usage)
				})
			}

			stream.StartHeartbeat(func(sw *protocol.StreamWriter) {
				sw.WriteRaw(": ping\n\n")
			})
			defer stream.StopHeartbeat()
			streamedChatText := false
			onDelta := func(c DeltaChunk) {
				if c.Type == "thinking" && c.Thinking != "" {
					stream.DoLocked(func(sw *protocol.StreamWriter) {
						if !roleSent {
							roleSent = true
							_ = sw.WriteDataJSONNoFlush(roleChunk)
						}
						thinkChunk.Choices[0].Delta.ReasoningContent = c.Thinking
						_ = sw.WriteDataJSON(thinkChunk)
					})
				} else if c.Type == "text" && c.Text != "" {
					streamedChatText = true
					stream.DoLocked(func(sw *protocol.StreamWriter) {
						if !roleSent {
							roleSent = true
							_ = sw.WriteDataJSONNoFlush(roleChunk)
						}
						textChunk.Choices[0].Delta.Content = c.Text
						_ = sw.WriteDataJSON(textChunk)
					})
				}
			}
			r = withSessionWarnHook(r, func(warn string) {
				stream.SetPreHeader("X-Agy-Cache-Warning", warn)
			})
			wafCtx, wafPrompt429Flag := ensureWafPrompt429Flag(r.Context())
			r = r.WithContext(wafCtx)
			res, err := gs.HandleMessagesRequest(r, body, messages, onDelta)
			stream.StopHeartbeat()
			if err == nil {
				if softErr := DetectAntigravitySoftError(res.Text); softErr != nil {
					err = softErr
				}
			}
			if err != nil {
				statusCode, errType, retryAfter, errMsg := classifyUpstreamError(err)
				raHdr := ""
				if retryAfter {
					raHdr = extractRetryAfterHeaderValue(errMsg)
				}
				wafPrompt429 := isPromptWaf429Response(statusCode, wafPrompt429Flag, err)
				if wafPrompt429 && wafPrompt429Flag != nil {
					wafPrompt429Flag.Store(true)
				}
				recordPrimaryDirectOutcome(r, statusCode, errType, raHdr, errMsg)
				LogEvent("HTTP_ERR", fmt.Sprintf("REQ #%d Failed: %v", reqID, err), nil)
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					if !sw.HeadersCommitted() {
						var extra map[string]string
						if retryAfter {
							extra = map[string]string{"Retry-After": raHdr}
						}
						if shouldSetNoRetryHeader(errType, errMsg) {
							if extra == nil {
								extra = map[string]string{}
							}
							extra["x-should-retry"] = "false"
						}
						if isChildAccountWorker() {
							if wafPrompt429 {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalWafPrompt429Header] = "1"
							}
							if isGlobalWorkerSlotError(statusCode, errType, errMsg, nil) {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalGlobalSlotFullHeader] = "1"
							} else if isLocalWorkerSlotError(statusCode, errType, errMsg, nil) {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalLocalSlotFullHeader] = "1"
							}
						}
						sw.CommitErrorStatus(statusCode, extra, "")
					}
					errObj := map[string]any{"type": errType, "message": errMsg}
					if statusCode == http.StatusRequestEntityTooLarge {
						errObj["code"] = "request_too_large"
					}
					b, _ := json.Marshal(map[string]any{
						"error": errObj,
					})
					sw.WriteRaw(fmt.Sprintf("data: %s\n\ndata: [DONE]\n\n", string(b)))
				})
				return
			}
			stream.ApplyPreHeaders(func(h http.Header) {
				setAgyTurnHeadersOn(h, res.Usage)
			})
			if !streamedChatText && len(res.ToolCalls) == 0 && res.Text != "" {
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					if !roleSent {
						roleSent = true
						_ = sw.WriteDataJSONNoFlush(roleChunk)
					}
					textChunk.Choices[0].Delta.Content = res.Text
					_ = sw.WriteDataJSON(textChunk)
				})
			}
			toolArgsJSON := gs.resolveToolCallArgsJSON(res.ConvKey, res.ToolCalls)
			for i, tc := range res.ToolCalls {
				inJson := toolArgsJSON[i]
				sendChunk(map[string]any{
					"tool_calls": []map[string]any{
						{
							"index": i, "id": tc.ID, "type": "function",
							"function": map[string]any{"name": tc.Name, "arguments": string(inJson)},
						},
					},
				}, nil, nil)
			}
			inTok, crTok, outTok := res.Usage.ClientTokens()
			thTok := effectiveReasoningTokens(res, outTok)
			fin := "stop"
			if len(res.ToolCalls) > 0 {
				fin = "tool_calls"
			} else if res.StopReason == "max_tokens" {
				fin = "length"
			}
			sendChunk(map[string]any{}, fin, map[string]any{
				"prompt_tokens":             inTok + crTok,
				"completion_tokens":         outTok,
				"total_tokens":              inTok + crTok + outTok,
				"prompt_tokens_details":     map[string]any{"cached_tokens": crTok},
				"completion_tokens_details": map[string]any{"reasoning_tokens": thTok},
			})
			stream.WriteRaw("data: [DONE]\n\n")
			return
		}

		// 3. Streaming OpenAI /v1/responses
		if isStream && path == "/v1/responses" {
			stream := protocol.NewSSEStreamSession(w, protocol.SSEStreamOptions{
				DelayHeaders:      true,
				HeartbeatInterval: sseHeartbeatInterval,
				WriteTimeout:      sseWriteTimeout,
			})
			defer stream.ClearDeadline()

			seqNum := 0
			respID := "resp_" + msgID[4:]
			createdTs := time.Now().Unix()
			parallelTC := respParallelToolCalls(body)
			toolChoiceEcho := respToolChoiceEcho(body)
			buildRespObj := func(st string, output []any, usage any) map[string]any {
				return map[string]any{
					"id": respID, "object": "response", "created_at": createdTs,
					"status": st, "model": displayModel, "output": output,
					"error": nil, "incomplete_details": nil, "usage": usage,
					"parallel_tool_calls": parallelTC, "tool_choice": toolChoiceEcho, "store": false,
				}
			}
			respStarted := false
			writeEvLocked := func(sw *protocol.StreamWriter, evName string, fields map[string]any) {
				data := map[string]any{"type": evName, "sequence_number": seqNum}
				seqNum++
				for k, v := range fields {
					data[k] = v
				}
				_ = sw.WriteJSONEvent(evName, data)
			}
			writeEvLockedNoFlush := func(sw *protocol.StreamWriter, evName string, fields map[string]any) {
				data := map[string]any{"type": evName, "sequence_number": seqNum}
				seqNum++
				for k, v := range fields {
					data[k] = v
				}
				_ = sw.WriteJSONEventNoFlush(evName, data)
			}
			ensureRespStartedLocked := func(sw *protocol.StreamWriter) {
				if respStarted {
					return
				}
				respStarted = true
				writeEvLockedNoFlush(sw, "response.created", map[string]any{"response": buildRespObj("in_progress", []any{}, nil)})
				writeEvLockedNoFlush(sw, "response.in_progress", map[string]any{"response": buildRespObj("in_progress", []any{}, nil)})
			}
			sendEv := func(evName string, fields map[string]any) {
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					ensureRespStartedLocked(sw)
					writeEvLocked(sw, evName, fields)
				})
			}

			stream.StartHeartbeat(func(sw *protocol.StreamWriter) {
				sw.WriteRaw(": ping\n\n")
			})
			defer stream.StopHeartbeat()

			nextOutIdx := 0
			rsOpen := false
			rsClosed := false
			rsOutIdx := -1
			outRsID := "rs_" + randomHex(12)
			var thoughtChunks []string

			msgOpen := false
			msgClosed := false
			msgOutIdx := -1
			outMsgID := "msg_" + randomHex(12)
			var textChunks []string
			var outItems []any

			rsDeltaEv := &sseRespReasoningDelta{
				Type:         "response.reasoning_summary_text.delta",
				ItemID:       outRsID,
				SummaryIndex: 0,
			}
			txtDeltaEv := &sseRespTextDelta{
				Type:         "response.output_text.delta",
				ItemID:       outMsgID,
				ContentIndex: 0,
			}

			closeReasoningIfOpenLocked := func(sw *protocol.StreamWriter, flush bool) {
				if !rsOpen || rsClosed {
					return
				}
				rsClosed = true
				fullThk := strings.Join(thoughtChunks, "")
				sumPart := map[string]any{"type": "summary_text", "text": fullThk}
				rsItem := map[string]any{"type": "reasoning", "id": outRsID, "status": "completed", "summary": []any{sumPart}}
				ensureRespStartedLocked(sw)
				writeEvLockedNoFlush(sw, "response.reasoning_summary_text.done", map[string]any{
					"item_id": outRsID, "output_index": rsOutIdx, "summary_index": 0, "text": fullThk,
				})
				writeEvLockedNoFlush(sw, "response.reasoning_summary_part.done", map[string]any{
					"item_id": outRsID, "output_index": rsOutIdx, "summary_index": 0, "part": sumPart,
				})
				if flush {
					writeEvLocked(sw, "response.output_item.done", map[string]any{
						"output_index": rsOutIdx, "item": rsItem,
					})
				} else {
					writeEvLockedNoFlush(sw, "response.output_item.done", map[string]any{
						"output_index": rsOutIdx, "item": rsItem,
					})
				}
				outItems = append(outItems, rsItem)
			}
			closeReasoningIfOpen := func() {
				if !rsOpen || rsClosed {
					return
				}
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					closeReasoningIfOpenLocked(sw, true)
				})
			}

			onDelta := func(c DeltaChunk) {
				if c.Type == "thinking" && c.Thinking != "" {
					if !msgOpen && !rsClosed {
						stream.DoLocked(func(sw *protocol.StreamWriter) {
							ensureRespStartedLocked(sw)
							if !rsOpen {
								rsOpen = true
								rsOutIdx = nextOutIdx
								nextOutIdx++
								writeEvLockedNoFlush(sw, "response.output_item.added", map[string]any{
									"output_index": rsOutIdx,
									"item":         map[string]any{"type": "reasoning", "id": outRsID, "status": "in_progress", "summary": []any{}},
								})
								writeEvLockedNoFlush(sw, "response.reasoning_summary_part.added", map[string]any{
									"item_id": outRsID, "output_index": rsOutIdx, "summary_index": 0,
									"part": map[string]any{"type": "summary_text", "text": ""},
								})
							}
							thoughtChunks = append(thoughtChunks, c.Thinking)
							rsDeltaEv.SequenceNumber = seqNum
							seqNum++
							rsDeltaEv.OutputIndex = rsOutIdx
							rsDeltaEv.Delta = c.Thinking
							_ = sw.WriteJSONEvent("response.reasoning_summary_text.delta", rsDeltaEv)
						})
					}
				} else if c.Type == "text" && c.Text != "" {
					stream.DoLocked(func(sw *protocol.StreamWriter) {
						closeReasoningIfOpenLocked(sw, false)
						ensureRespStartedLocked(sw)
						if !msgOpen {
							msgOpen = true
							msgOutIdx = nextOutIdx
							nextOutIdx++
							writeEvLockedNoFlush(sw, "response.output_item.added", map[string]any{
								"output_index": msgOutIdx,
								"item":         map[string]any{"type": "message", "id": outMsgID, "status": "in_progress", "role": "assistant", "content": []any{}},
							})
							writeEvLockedNoFlush(sw, "response.content_part.added", map[string]any{
								"item_id": outMsgID, "output_index": msgOutIdx, "content_index": 0,
								"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
							})
						}
						textChunks = append(textChunks, c.Text)
						txtDeltaEv.SequenceNumber = seqNum
						seqNum++
						txtDeltaEv.OutputIndex = msgOutIdx
						txtDeltaEv.Delta = c.Text
						_ = sw.WriteJSONEvent("response.output_text.delta", txtDeltaEv)
					})
				}
			}

			r = withSessionWarnHook(r, func(warn string) {
				stream.SetPreHeader("X-Agy-Cache-Warning", warn)
			})
			wafCtx, wafPrompt429Flag := ensureWafPrompt429Flag(r.Context())
			r = r.WithContext(wafCtx)
			res, err := gs.HandleMessagesRequest(r, body, messages, onDelta)
			stream.StopHeartbeat()
			if err == nil {
				if softErr := DetectAntigravitySoftError(res.Text); softErr != nil {
					err = softErr
				}
			}
			if err != nil {
				statusCode, errType, retryAfter, errMsg := classifyUpstreamError(err)
				raHdr := ""
				if retryAfter {
					raHdr = extractRetryAfterHeaderValue(errMsg)
				}
				wafPrompt429 := isPromptWaf429Response(statusCode, wafPrompt429Flag, err)
				if wafPrompt429 && wafPrompt429Flag != nil {
					wafPrompt429Flag.Store(true)
				}
				recordPrimaryDirectOutcome(r, statusCode, errType, raHdr, errMsg)
				LogEvent("HTTP_ERR", fmt.Sprintf("REQ #%d Failed: %v", reqID, err), nil)
				preCommitted := false
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					if !sw.HeadersCommitted() {
						var extra map[string]string
						if retryAfter {
							extra = map[string]string{"Retry-After": extractRetryAfterHeaderValue(errMsg)}
						}
						if shouldSetNoRetryHeader(errType, errMsg) {
							if extra == nil {
								extra = map[string]string{}
							}
							extra["x-should-retry"] = "false"
						}
						if isChildAccountWorker() {
							if wafPrompt429 {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalWafPrompt429Header] = "1"
							}
							if isGlobalWorkerSlotError(statusCode, errType, errMsg, nil) {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalGlobalSlotFullHeader] = "1"
							} else if isLocalWorkerSlotError(statusCode, errType, errMsg, nil) {
								if extra == nil {
									extra = map[string]string{}
								}
								extra[internalLocalSlotFullHeader] = "1"
							}
						}
						sw.CommitErrorStatus(statusCode, extra, "application/json")
						errCode := errType
						if statusCode == http.StatusRequestEntityTooLarge {
							errCode = "request_too_large"
						}
						b, _ := json.Marshal(map[string]any{
							"type":  "error",
							"error": map[string]any{"type": errType, "code": errCode, "message": errMsg},
						})
						sw.WriteRaw(string(b) + "\n")
						preCommitted = true
					}
				})
				if preCommitted {
					return
				}
				errCode := errType
				if statusCode == http.StatusRequestEntityTooLarge {
					errCode = "request_too_large"
				}
				failedObj := buildRespObj("failed", []any{}, nil)
				failedObj["error"] = map[string]any{"code": errCode, "message": errMsg}
				sendEv("response.failed", map[string]any{"response": failedObj})
				return
			}
			stream.ApplyPreHeaders(func(h http.Header) {
				setAgyTurnHeadersOn(h, res.Usage)
			})
			if !rsOpen && res.Thinking != "" && !msgOpen {
				rsOpen = true
				rsOutIdx = nextOutIdx
				nextOutIdx++
				thoughtChunks = append(thoughtChunks, res.Thinking)
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					ensureRespStartedLocked(sw)
					writeEvLockedNoFlush(sw, "response.output_item.added", map[string]any{
						"output_index": rsOutIdx,
						"item":         map[string]any{"type": "reasoning", "id": outRsID, "status": "in_progress", "summary": []any{}},
					})
					writeEvLockedNoFlush(sw, "response.reasoning_summary_part.added", map[string]any{
						"item_id": outRsID, "output_index": rsOutIdx, "summary_index": 0,
						"part": map[string]any{"type": "summary_text", "text": ""},
					})
					rsDeltaEv.SequenceNumber = seqNum
					seqNum++
					rsDeltaEv.OutputIndex = rsOutIdx
					rsDeltaEv.Delta = res.Thinking
					_ = sw.WriteJSONEvent("response.reasoning_summary_text.delta", rsDeltaEv)
				})
			}
			closeReasoningIfOpen()
			isTruncated := len(res.ToolCalls) == 0 && res.StopReason == "max_tokens"
			if !msgOpen && (res.Text != "" || len(res.ToolCalls) == 0) {
				msgOpen = true
				msgOutIdx = nextOutIdx
				nextOutIdx++
				if res.Text != "" {
					textChunks = append(textChunks, res.Text)
				}
				stream.DoLocked(func(sw *protocol.StreamWriter) {
					ensureRespStartedLocked(sw)
					writeEvLockedNoFlush(sw, "response.output_item.added", map[string]any{
						"output_index": msgOutIdx,
						"item":         map[string]any{"type": "message", "id": outMsgID, "status": "in_progress", "role": "assistant", "content": []any{}},
					})
					if res.Text != "" {
						writeEvLockedNoFlush(sw, "response.content_part.added", map[string]any{
							"item_id": outMsgID, "output_index": msgOutIdx, "content_index": 0,
							"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
						})
						txtDeltaEv.SequenceNumber = seqNum
						seqNum++
						txtDeltaEv.OutputIndex = msgOutIdx
						txtDeltaEv.Delta = res.Text
						_ = sw.WriteJSONEvent("response.output_text.delta", txtDeltaEv)
					} else {
						writeEvLocked(sw, "response.content_part.added", map[string]any{
							"item_id": outMsgID, "output_index": msgOutIdx, "content_index": 0,
							"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
						})
					}
				})
			}
			if msgOpen && !msgClosed {
				msgClosed = true
				fullTxt := strings.Join(textChunks, "")
				msgItemStatus := "completed"
				if isTruncated {
					msgItemStatus = "incomplete"
				}
				part := map[string]any{"type": "output_text", "text": fullTxt, "annotations": []any{}}
				item := map[string]any{"type": "message", "id": outMsgID, "status": msgItemStatus, "role": "assistant", "content": []any{part}}
				sendEv("response.output_text.done", map[string]any{"item_id": outMsgID, "output_index": msgOutIdx, "content_index": 0, "text": fullTxt, "logprobs": []any{}})
				sendEv("response.content_part.done", map[string]any{"item_id": outMsgID, "output_index": msgOutIdx, "content_index": 0, "part": part})
				sendEv("response.output_item.done", map[string]any{"output_index": msgOutIdx, "item": item})
				outItems = append(outItems, item)
			}
			toolArgsJSON := gs.resolveToolCallArgsJSON(res.ConvKey, res.ToolCalls)
			for i, tc := range res.ToolCalls {
				idx := nextOutIdx
				nextOutIdx++
				if customToolNames[tc.Name] {
					rawIn, _ := tc.Input["input"].(string)
					item := map[string]any{"type": "custom_tool_call", "id": shortItemID("ctc_", tc.ID), "call_id": tc.ID, "name": tc.Name, "input": rawIn, "status": "completed"}
					sendEv("response.output_item.added", map[string]any{"output_index": idx, "item": map[string]any{"type": "custom_tool_call", "id": item["id"], "call_id": tc.ID, "name": tc.Name, "input": "", "status": "in_progress"}})
					sendEv("response.custom_tool_call_input.delta", map[string]any{"item_id": item["id"], "output_index": idx, "delta": rawIn})
					sendEv("response.custom_tool_call_input.done", map[string]any{"item_id": item["id"], "output_index": idx, "input": rawIn})
					sendEv("response.output_item.done", map[string]any{"output_index": idx, "item": item})
					outItems = append(outItems, item)
				} else {
					argsStr := string(toolArgsJSON[i])
					item := map[string]any{"type": "function_call", "id": shortItemID("fc_", tc.ID), "call_id": tc.ID, "name": tc.Name, "arguments": argsStr, "status": "completed"}
					sendEv("response.output_item.added", map[string]any{"output_index": idx, "item": map[string]any{"type": "function_call", "id": item["id"], "call_id": tc.ID, "name": tc.Name, "arguments": "", "status": "in_progress"}})
					sendEv("response.function_call_arguments.delta", map[string]any{"item_id": item["id"], "output_index": idx, "delta": argsStr})
					sendEv("response.function_call_arguments.done", map[string]any{"item_id": item["id"], "output_index": idx, "arguments": argsStr})
					sendEv("response.output_item.done", map[string]any{"output_index": idx, "item": item})
					outItems = append(outItems, item)
				}
			}
			inTok, crTok, outTok := res.Usage.ClientTokens()
			thTok := effectiveReasoningTokens(res, outTok)
			usageObj := map[string]any{
				"input_tokens":          inTok + crTok,
				"input_tokens_details":  map[string]any{"cached_tokens": crTok},
				"output_tokens":         outTok,
				"output_tokens_details": map[string]any{"reasoning_tokens": thTok},
				"total_tokens":          inTok + crTok + outTok,
			}
			if isTruncated {
				incObj := buildRespObj("incomplete", outItems, usageObj)
				incObj["incomplete_details"] = map[string]any{"reason": "max_output_tokens"}
				sendEv("response.incomplete", map[string]any{"response": incObj})
			} else {
				sendEv("response.completed", map[string]any{"response": buildRespObj("completed", outItems, usageObj)})
			}
			return
		}

		// 4. Non-streaming responses
		wafCtx, wafPrompt429Flag := ensureWafPrompt429Flag(r.Context())
		r = r.WithContext(wafCtx)
		res, err := gs.HandleMessagesRequest(r, body, messages, nil)
		if err == nil {
			if softErr := DetectAntigravitySoftError(res.Text); softErr != nil {
				err = softErr
			}
		}
		if err != nil {
			statusCode, errType, retryAfter, errMsg := classifyUpstreamError(err)
			raHdr := ""
			if retryAfter {
				raHdr = extractRetryAfterHeaderValue(errMsg)
			}
			wafPrompt429 := isPromptWaf429Response(statusCode, wafPrompt429Flag, err)
			if wafPrompt429 && wafPrompt429Flag != nil {
				wafPrompt429Flag.Store(true)
			}
			recordPrimaryDirectOutcome(r, statusCode, errType, raHdr, errMsg)
			LogEvent("HTTP_ERR", fmt.Sprintf("REQ #%d Failed: %v", reqID, err), nil)
			w.Header().Set("Content-Type", "application/json")
			if retryAfter {
				w.Header().Set("Retry-After", extractRetryAfterHeaderValue(errMsg))
			}
			if shouldSetNoRetryHeader(errType, errMsg) {
				w.Header().Set("x-should-retry", "false")
			}
			if isChildAccountWorker() {
				if wafPrompt429 {
					StampWafPrompt429Header(w.Header())
				}
				if isGlobalWorkerSlotError(statusCode, errType, errMsg, nil) {
					w.Header().Set(internalGlobalSlotFullHeader, "1")
				} else if isLocalWorkerSlotError(statusCode, errType, errMsg, nil) {
					w.Header().Set(internalLocalSlotFullHeader, "1")
				}
			}
			w.WriteHeader(statusCode)
			errObj := map[string]any{"type": errType, "message": errMsg}
			if statusCode == http.StatusRequestEntityTooLarge {
				errObj["code"] = "request_too_large"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "error", "error": errObj})
			return
		}

		inTok, crTok, outTok := res.Usage.ClientTokens()
		thTok := effectiveReasoningTokens(res, outTok)
		// body "model" keeps the requested name for client compatibility
		setAgyTurnHeaders(w, res.Usage)
		toolArgsJSON := gs.resolveToolCallArgsJSON(res.ConvKey, res.ToolCalls)

		if path == "/v1/responses" {
			var outItems []any
			isTruncated := len(res.ToolCalls) == 0 && res.StopReason == "max_tokens"
			if res.Thinking != "" {
				outItems = append(outItems, map[string]any{
					"type": "reasoning", "id": "rs_" + randomHex(12), "status": "completed",
					"summary": []map[string]any{{"type": "summary_text", "text": res.Thinking}},
				})
			}
			if res.Text != "" || len(res.ToolCalls) == 0 {
				msgItemStatus := "completed"
				if isTruncated {
					msgItemStatus = "incomplete"
				}
				outItems = append(outItems, map[string]any{
					"type": "message", "id": msgID, "status": msgItemStatus, "role": "assistant",
					"content": []map[string]any{{"type": "output_text", "text": res.Text, "annotations": []any{}}},
				})
			}
			for i, tc := range res.ToolCalls {
				if customToolNames[tc.Name] {
					rawIn, _ := tc.Input["input"].(string)
					outItems = append(outItems, map[string]any{"type": "custom_tool_call", "id": shortItemID("ctc_", tc.ID), "call_id": tc.ID, "name": tc.Name, "input": rawIn, "status": "completed"})
				} else {
					outItems = append(outItems, map[string]any{"type": "function_call", "id": shortItemID("fc_", tc.ID), "call_id": tc.ID, "name": tc.Name, "arguments": string(toolArgsJSON[i]), "status": "completed"})
				}
			}
			respStatus := "completed"
			var incDetails any
			if isTruncated {
				respStatus = "incomplete"
				incDetails = map[string]any{"reason": "max_output_tokens"}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "resp_" + msgID[4:], "object": "response", "created_at": time.Now().Unix(),
				"status": respStatus, "error": nil, "incomplete_details": incDetails,
				"model": displayModel, "output": outItems, "output_text": res.Text,
				"parallel_tool_calls": respParallelToolCalls(body),
				"tool_choice":         respToolChoiceEcho(body),
				"store":               false,
				"usage": map[string]any{
					"input_tokens":          inTok + crTok,
					"input_tokens_details":  map[string]any{"cached_tokens": crTok},
					"output_tokens":         outTok,
					"output_tokens_details": map[string]any{"reasoning_tokens": thTok},
					"total_tokens":          inTok + crTok + outTok,
				},
			})
			return
		}

		if path == "/v1/chat/completions" {
			var msgObj map[string]any
			fin := "stop"
			if len(res.ToolCalls) > 0 {
				fin = "tool_calls"
				var tcs []map[string]any
				for i, tc := range res.ToolCalls {
					tcs = append(tcs, map[string]any{
						"id": tc.ID, "type": "function",
						"function": map[string]any{"name": tc.Name, "arguments": string(toolArgsJSON[i])},
					})
				}
				var contentVal any
				if res.Text != "" {
					contentVal = res.Text
				}
				msgObj = map[string]any{"role": "assistant", "content": contentVal, "tool_calls": tcs}
			} else {
				if res.StopReason == "max_tokens" {
					fin = "length"
				}
				msgObj = map[string]any{"role": "assistant", "content": res.Text}
			}
			if res.Thinking != "" {
				msgObj["reasoning_content"] = res.Thinking
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": "chatcmpl-" + msgID, "object": "chat.completion", "created": time.Now().Unix(),
				"model":   displayModel,
				"choices": []map[string]any{{"index": 0, "message": msgObj, "finish_reason": fin}},
				"usage": map[string]any{
					"prompt_tokens":             inTok + crTok,
					"completion_tokens":         outTok,
					"total_tokens":              inTok + crTok + outTok,
					"prompt_tokens_details":     map[string]any{"cached_tokens": crTok},
					"completion_tokens_details": map[string]any{"reasoning_tokens": thTok},
				},
			})
			return
		}

		var contentBlocks []map[string]any
		if res.Thinking != "" {
			contentBlocks = append(contentBlocks, map[string]any{
				"type": "thinking", "thinking": res.Thinking, "signature": "agy-gemini-4-argon-signature",
			})
		}
		if res.Text != "" {
			contentBlocks = append(contentBlocks, map[string]any{"type": "text", "text": res.Text})
		}
		for i, tc := range res.ToolCalls {
			var inputVal any = tc.Input
			if len(toolArgsJSON[i]) > 0 {
				inputVal = toolArgsJSON[i]
			}
			contentBlocks = append(contentBlocks, map[string]any{
				"type": "tool_use", "id": tc.ID, "name": tc.Name, "input": inputVal,
			})
		}
		if len(contentBlocks) == 0 {
			contentBlocks = append(contentBlocks, map[string]any{"type": "text", "text": ""})
		}
		stopReason := "end_turn"
		if len(res.ToolCalls) > 0 {
			stopReason = "tool_use"
		} else if res.StopReason == "max_tokens" {
			stopReason = "max_tokens"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": msgID, "type": "message", "role": "assistant", "model": displayModel,
			"content": contentBlocks, "stop_reason": stopReason, "stop_sequence": nil,
			"usage": map[string]any{
				"input_tokens":                inTok,
				"cache_creation_input_tokens": 0,
				"cache_read_input_tokens":     crTok,
				"output_tokens":               outTok,
			},
		})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte(`{"error":"Not found"}`))
}

// buildLightweightFederatedQuotaPayload aggregates /api/internal/quota-lite from active managed
// child workers and configured dashboard peers when the primary account is disabled, avoiding
// full local BuildDashboardPayload execution or full peer dashboard scans.
func buildLightweightFederatedQuotaPayload(force bool) map[string]any {
	snap := gwcfg.Current()
	skel := buildDisabledPrimaryDashboardSkeleton()
	nowIso, _ := skel["now"].(string)

	selfID := snap.InstanceID
	selfLabel := snap.InstanceLabel
	if !isChildAccountWorker() && GlobalAccountManager != nil {
		if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok && prim.ID != "" {
			if selfID == "" || selfID == "primary" || selfID == prim.ID {
				selfID = prim.ID
				if strings.TrimSpace(prim.Label) != "" {
					selfLabel = prim.Label
				}
			}
		}
	}

	var managedPeers []gwcfg.DashboardPeerConfig
	var unauthInstances []map[string]any
	activeAccID := ""
	if GlobalAccountManager != nil {
		managedPeers, unauthInstances = GlobalAccountManager.ManagedPeersForDashboard()
		activeAccID = GlobalAccountManager.GetRoutingConfig().ActiveAccountID
	}

	seenPeer := make(map[string]bool)
	var peers []gwcfg.DashboardPeerConfig
	for _, p := range managedPeers {
		if p.ID != "" && !seenPeer[p.ID] {
			seenPeer[p.ID] = true
			peers = append(peers, p)
		}
	}
	for _, p := range snap.DashboardPeers {
		if p.ID != "" && !seenPeer[p.ID] {
			seenPeer[p.ID] = true
			peers = append(peers, p)
		}
	}

	type peerQuotaResult struct {
		cfg       gwcfg.DashboardPeerConfig
		quota     *QuotaSnapshot
		reachable bool
		errMsg    string
	}
	results := make([]peerQuotaResult, len(peers))
	if len(peers) > 0 {
		fallbackKey := defaultPeerAPIKey(snap)
		var wg sync.WaitGroup
		for i, p := range peers {
			wg.Add(1)
			go func(idx int, peer gwcfg.DashboardPeerConfig) {
				defer wg.Done()
				q, reach, em := fetchPeerQuotaLite(peer, force, fallbackKey)
				results[idx] = peerQuotaResult{
					cfg:       peer,
					quota:     q,
					reachable: reach,
					errMsg:    em,
				}
			}(i, p)
		}
		wg.Wait()
	}

	instances := make([]map[string]any, 0, 1+len(results)+len(unauthInstances))
	instances = append(instances, map[string]any{
		"id":        selfID,
		"label":     selfLabel,
		"self":      true,
		"disabled":  true,
		"reachable": true,
		"error":     "账号已停用",
		"fetchedAt": nowIso,
		"quota":     skel["quota"],
	})

	var activeQuota *QuotaSnapshot
	var firstOKQuota *QuotaSnapshot
	var firstAnyQuota *QuotaSnapshot
	for _, r := range results {
		inst := map[string]any{
			"id":        r.cfg.ID,
			"label":     r.cfg.Label,
			"self":      false,
			"reachable": r.reachable,
			"error":     r.errMsg,
			"fetchedAt": nowIso,
		}
		if r.quota != nil {
			qCopy := *r.quota
			inst["quota"] = qCopy
			if activeAccID != "" && strings.EqualFold(r.cfg.ID, activeAccID) && r.reachable {
				activeQuota = &qCopy
			}
			if firstOKQuota == nil && r.reachable && (qCopy.Status == QuotaStateKnown || qCopy.Status == "ok") {
				firstOKQuota = &qCopy
			}
			if firstAnyQuota == nil && r.reachable {
				firstAnyQuota = &qCopy
			}
		} else {
			inst["quota"] = QuotaSnapshot{
				Status:    QuotaStateError,
				UpdatedAt: nowIso,
				Error:     r.errMsg,
			}
		}
		instances = append(instances, inst)
	}
	for _, u := range unauthInstances {
		if u == nil {
			continue
		}
		instances = append(instances, map[string]any{
			"id":        u["id"],
			"label":     u["label"],
			"self":      false,
			"reachable": false,
			"error":     u["error"],
			"fetchedAt": nowIso,
			"quota":     u["quota"],
		})
	}

	topQuota := skel["quota"]
	switch {
	case activeQuota != nil:
		topQuota = *activeQuota
	case firstOKQuota != nil:
		topQuota = *firstOKQuota
	case firstAnyQuota != nil:
		topQuota = *firstAnyQuota
	}

	return map[string]any{
		"now":       skel["now"],
		"gateway":   skel["gateway"],
		"quota":     topQuota,
		"windows":   skel["windows"],
		"federated": true,
		"instances": instances,
	}
}
