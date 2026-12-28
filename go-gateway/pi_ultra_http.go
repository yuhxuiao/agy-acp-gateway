package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type piNormalizedRequest struct {
	Protocol            string // anthropic | openai_chat | openai_responses | gemini
	RequestedModel      string
	Selection           PiUltraModelSelection
	Stream              bool
	SystemPrompt        string
	Tools               []piToolDef
	PiMessages          []map[string]any
	TrailingToolResults []piToolResultInput
	LastUserText        string
	LastUserImages      []piImageInput
	SessionKey          string
	CallerScope         string
	ClientID            string
	ClientLabel         string
	PreferredAccount    string
	ExplicitChannel     bool
	StartedAt           time.Time
	SpawnMs             int64
	FailoverCount       int
	UsedInjectMessages  bool
	UsedResetSession    bool
	ResumedParkedTool   bool
	ConvRootHash        string
	HistoryPrefixHash   string
	MessageCount        int
}

func hasExplicitPiUltraChannelHeader(r *http.Request) bool {
	if r == nil {
		return false
	}
	ch := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Agy-Channel")))
	if ch == "pi-ultra" || ch == "pi_ultra" || ch == "piultra" {
		return true
	}
	return strings.TrimSpace(r.Header.Get("X-Agy-Pi-Account")) != ""
}

// resolvePiUltraCanonicalModelForRequest resolves a raw model identifier to its canonical
// `pi-ultra/*` model ID when either the model name carries the `pi-ultra/` prefix or the request
// carries an explicit `X-Agy-Channel: pi-ultra` / `X-Agy-Pi-Account` header on a POST request.
func resolvePiUltraCanonicalModelForRequest(r *http.Request, rawModel string) (string, bool) {
	trimmed := strings.TrimSpace(rawModel)
	if IsPiUltraModelName(trimmed) {
		if piSel, okPi := ResolvePiUltraModel(trimmed); okPi {
			return piSel.Spec.ID, true
		}
		return strings.ToLower(trimmed), true
	}
	if r != nil && r.Method == http.MethodPost && hasExplicitPiUltraChannelHeader(r) && trimmed != "" {
		if piSel, okPi := ResolvePiUltraModel(PiUltraModelPrefix + trimmed); okPi {
			return piSel.Spec.ID, true
		}
		return PiUltraModelPrefix + strings.ToLower(trimmed), true
	}
	return "", false
}

// callerCanAccessPiUltra enforces that Antigravity account/group-scoped keys and explicit
// Antigravity account/group headers cannot bypass scoping to consume the isolated pi-ultra lane.
// Returns (allowed, callerScopeDigest) for parked-tool isolation.
func callerCanAccessPiUltra(r *http.Request) (bool, string) {
	if r == nil {
		return true, "anon"
	}
	if strings.TrimSpace(r.Header.Get("X-Agy-Account")) != "" || strings.TrimSpace(r.Header.Get("X-Agy-Group")) != "" {
		return false, ""
	}
	resolved := resolvedCallerAuthFromContext(r.Context())
	if resolved == nil {
		return true, "anon"
	}
	if resolved.kind == callerAuthAccountKey || resolved.kind == callerAuthGroupKey || resolved.hasAccount || resolved.hasGroup {
		return false, ""
	}
	if resolved.hasClientKey && resolved.clientKey.Scope != "" && resolved.clientKey.Scope != ClientKeyScopeGlobal {
		return false, ""
	}
	scope := resolved.scopeDigest
	if scope == "" {
		scope = "global"
	}
	return true, scope
}

// tryHandlePiUltraAPIRequest intercepts /v1/messages, /v1/chat/completions, /v1/responses,
// and /v1beta/models/pi-ultra/... ONLY when the requested model explicitly uses the `pi-ultra/` prefix.
// When `pi` CLI is not installed, it returns immediately with 0 body reads; fallback handlers still
// reject explicit `pi-ultra/*` requests with 503 rather than routing them to Antigravity.
func (gs *GatewayServer) tryHandlePiUltraAPIRequest(w http.ResponseWriter, r *http.Request, reqID int64) (*http.Request, bool) {
	if isChildAccountWorker() {
		return r, false
	}
	if r.Method != http.MethodPost {
		return r, false
	}
	path := r.URL.Path
	isGemini := strings.HasPrefix(path, "/v1beta/")
	isAnthropic := path == "/v1/messages"
	isOpenAIChat := path == "/v1/chat/completions"
	isOpenAIResp := path == "/v1/responses"
	if !isGemini && !isAnthropic && !isOpenAIChat && !isOpenAIResp {
		return r, false
	}

	explicitHeader := hasExplicitPiUltraChannelHeader(r)
	if !GlobalPiUltraManager.HasPiBinary() {
		if !explicitHeader {
			return r, false
		}
		if isGemini {
			cleanP := cleanGeminiV1BetaPath(path)
			if !strings.HasPrefix(cleanP, "/v1beta/models/") {
				return r, false
			}
			tail := strings.TrimPrefix(cleanP, "/v1beta/models/")
			colonIdx := strings.LastIndex(tail, ":")
			if colonIdx <= 0 {
				return r, false
			}
			action := tail[colonIdx+1:]
			if action != "generateContent" && action != "streamGenerateContent" {
				return r, false
			}
		}
		clearPreReadBody(r)
		if allowed, _ := callerCanAccessPiUltra(r); !allowed {
			writeAccountRouteError(w, path, http.StatusForbidden, "permission_error", "pi_ultra_scope_denied",
				"Account/group-scoped API keys or headers cannot access the isolated pi-ultra/* lane")
			return r, true
		}
		writePiUltraError(w, path, http.StatusServiceUnavailable, "service_unavailable",
			"pi-ultra lane requires official pi CLI (@earendil-works/pi-coding-agent >= 1.9.0) installed in PATH", true)
		return r, true
	}

	// Fast path for Gemini path-based model check before touching body.
	var geminiModelRaw string
	var geminiStream bool
	if isGemini {
		cleanP := cleanGeminiV1BetaPath(path)
		if !strings.HasPrefix(cleanP, "/v1beta/models/") {
			return r, false
		}
		tail := strings.TrimPrefix(cleanP, "/v1beta/models/")
		colonIdx := strings.LastIndex(tail, ":")
		if colonIdx <= 0 {
			return r, false
		}
		geminiModelRaw = tail[:colonIdx]
		action := tail[colonIdx+1:]
		if !IsPiUltraModelName(geminiModelRaw) && !explicitHeader {
			return r, false
		}
		if action != "generateContent" && action != "streamGenerateContent" {
			return r, false
		}
		geminiStream = action == "streamGenerateContent"
	}

	// Read body (reusing preReadBody if client-key check already read it).
	var rawBody []byte
	var err error
	if preRead, ok := preReadBodyFromContext(r); ok {
		rawBody = preRead
	} else {
		if r.Body == nil {
			return r, false
		}
		if r.ContentLength > MaxBodyBytes {
			_ = r.Body.Close()
			writeAccountRouteError(w, path, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large", "Request body exceeds maximum size")
			return r, true
		}
		origBody := r.Body
		wasGzip := isGzipContentEncoding(r)
		rawBody, err = readBoundedRequestBody(w, r, MaxBodyBytes)
		_ = origBody.Close()
		if err != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				writeAccountRouteError(w, path, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large", "Request body exceeds maximum size")
			} else {
				writeAccountRouteError(w, path, http.StatusBadRequest, "invalid_request_error", "body_read_error", "Failed to read request body")
			}
			return r, true
		}
		if wasGzip {
			r.Header.Del("Content-Encoding")
		}
		r.Body = newReleasableBytesReader(rawBody)
		r.GetBody = nil
		r.ContentLength = int64(len(rawBody))
		r.TransferEncoding = nil
		r = withPreReadBody(r, rawBody)
	}

	if !isGemini {
		trimmed := bytes.TrimSpace(rawBody)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return r, false
		}
		fields, okTop := scanTopLevelRoutingFields(trimmed)
		if !okTop || (!IsPiUltraModelName(rawJSONString(fields.model)) && !explicitHeader) {
			return r, false
		}
	}

	// Enforce account/group scope isolation before processing any pi-ultra/* request.
	allowed, callerScope := callerCanAccessPiUltra(r)
	if !allowed {
		clearPreReadBody(r)
		writeAccountRouteError(w, path, http.StatusForbidden, "permission_error", "pi_ultra_scope_denied",
			"Account/group-scoped API keys or headers cannot access the isolated pi-ultra/* lane")
		return r, true
	}

	// From here on, the request explicitly targets the isolated pi-ultra/* lane.
	clearPreReadBody(r)
	var body map[string]any
	if err := unmarshalJSONPreserveNumbers(rawBody, &body); err != nil || body == nil {
		writePiUltraError(w, path, http.StatusBadRequest, "invalid_request_error", "Malformed JSON request body", false)
		return r, true
	}

	req, normErr := normalizePiUltraRequest(r, path, body, geminiModelRaw, geminiStream)
	if normErr != nil {
		writePiUltraError(w, path, http.StatusBadRequest, "invalid_request_error", normErr.Error(), false)
		return r, true
	}
	// Defense-in-depth client-key model allowlist check against the resolved canonical pi-ultra/* ID.
	if ck, okCK := clientKeyForRequest(r); okCK && len(ck.AllowedModels) > 0 && !ck.AllowsModel(req.Selection.Spec.ID) {
		writeAccountRouteError(w, path, http.StatusForbidden, "permission_error", "model_not_allowed",
			fmt.Sprintf("model %q is not allowed for this API key", req.Selection.Spec.ID))
		return r, true
	}
	req.CallerScope = callerScope

	gs.executePiUltraRequest(w, r, reqID, req)
	return r, true
}

func normalizePiUltraRequest(r *http.Request, path string, body map[string]any, geminiModelRaw string, geminiStream bool) (*piNormalizedRequest, error) {
	req := &piNormalizedRequest{
		PreferredAccount: strings.TrimSpace(r.Header.Get("X-Agy-Pi-Account")),
		ExplicitChannel:  hasExplicitPiUltraChannelHeader(r),
		SessionKey:       extractPiSessionKey(r, body),
		StartedAt:        time.Now(),
	}

	var requestedModel string
	var explicitThinking string
	switch {
	case strings.HasPrefix(path, "/v1beta/"):
		req.Protocol = "gemini"
		requestedModel = geminiModelRaw
		req.Stream = geminiStream
		explicitThinking = extractGeminiThinkingTier(body)
	case path == "/v1/messages":
		req.Protocol = "anthropic"
		requestedModel, _ = body["model"].(string)
		req.Stream, _ = body["stream"].(bool)
		explicitThinking = extractAnthropicThinkingTier(body)
	case path == "/v1/chat/completions":
		req.Protocol = "openai_chat"
		requestedModel, _ = body["model"].(string)
		req.Stream, _ = body["stream"].(bool)
		explicitThinking = extractOpenAIThinkingTier(body)
	case path == "/v1/responses":
		req.Protocol = "openai_responses"
		requestedModel, _ = body["model"].(string)
		req.Stream, _ = body["stream"].(bool)
		explicitThinking = extractOpenAIThinkingTier(body)
	default:
		return nil, fmt.Errorf("unsupported pi-ultra path %s", path)
	}

	sel, ok := ResolvePiUltraModel(requestedModel)
	if !ok && req.ExplicitChannel && strings.TrimSpace(requestedModel) != "" && !IsPiUltraModelName(requestedModel) {
		sel, ok = ResolvePiUltraModel(PiUltraModelPrefix + strings.TrimSpace(requestedModel))
	}
	if !ok {
		return nil, fmt.Errorf("unknown pi-ultra model %q; supported: pi-ultra/gemini-4-neon, pi-ultra/gemini-4-carbon, pi-ultra/gemini-4-hydrogen, pi-ultra/gemini-helium, pi-ultra/gemini-3.5-flash-lite", requestedModel)
	}
	if !sel.ExplicitTier && explicitThinking != "" {
		sel.ThinkingLevel = clampPiThinkingTier(sel.Spec, explicitThinking)
	}
	req.RequestedModel = requestedModel
	req.Selection = sel

	switch req.Protocol {
	case "anthropic":
		parseAnthropicForPi(body, req)
	case "openai_chat":
		parseOpenAIChatForPi(body, req)
	case "openai_responses":
		parseOpenAIResponsesForPi(body, req)
	case "gemini":
		parseGeminiForPi(body, req)
	}

	if len(req.PiMessages) == 0 && len(req.TrailingToolResults) == 0 {
		return nil, errors.New("request contains no messages")
	}
	ensurePiImageMessagesHaveText(req)

	cid := DetectClientIdentity(r, body, req.SessionKey, req.SystemPrompt, req.SystemPrompt, body["tools"])
	if cid.ID == "" {
		cid = fallbackClientForProtocol(req.Protocol)
	}
	req.ClientID = cid.ID
	req.ClientLabel = cid.Label
	if req.ClientLabel == "" {
		req.ClientLabel = req.ClientID
	}

	req.MessageCount = len(req.PiMessages)
	noToolsShort := len(req.Tools) == 0 && len(req.TrailingToolResults) == 0 && len(req.PiMessages) > 0 && len(req.PiMessages) <= 4
	isTinyNaming := noToolsShort && (hasSystemLeadingBlockPrefix(req.SystemPrompt, sessionNamingPrefix) || hasSystemLeadingBlockPrefix(req.SystemPrompt, dshSessionTitlePrefix))
	isEphemeralSidecar := isTinyNaming || (noToolsShort && hasSystemLeadingBlockPrefix(req.SystemPrompt, permissionClassifierPrefix))
	maxOutTok := extractPiMaxOutputTokens(body)
	isShortHelper := len(req.Tools) == 0 && len(req.TrailingToolResults) == 0 && len(req.PiMessages) == 1 && maxOutTok > 0 && maxOutTok <= 512 && len(req.LastUserText) < 4000
	if (isTinyNaming || isShortHelper) && !req.Selection.ExplicitTier {
		switch req.Selection.ThinkingLevel {
		case "xhigh", "high", "medium":
			req.Selection.ThinkingLevel = clampPiThinkingTier(req.Selection.Spec, "low")
		}
	}
	if isEphemeralSidecar {
		if derived := deriveFallbackPiSessionKey(req); derived != "" {
			req.SessionKey = "util:" + derived
		}
	} else if req.SessionKey == "" {
		req.SessionKey = deriveFallbackPiSessionKey(req)
	}
	req.ConvRootHash = derivePiConversationRootHash(req)
	if len(req.PiMessages) > 1 {
		req.HistoryPrefixHash = hashPiMessages(req.PiMessages[:len(req.PiMessages)-1])
	}
	return req, nil
}

// ensurePiImageMessagesHaveText prevents Google Interactions API 400
// ("Missing text in content of type text", earendil-works/pi#12964) when a
// user message contains only image blocks with no non-empty text part.
func ensurePiImageMessagesHaveText(req *piNormalizedRequest) {
	if req == nil {
		return
	}
	for _, msg := range req.PiMessages {
		role, _ := msg["role"].(string)
		if role != "user" {
			continue
		}
		parts, ok := msg["content"].([]map[string]any)
		if !ok || len(parts) == 0 {
			continue
		}
		hasImage := false
		hasNonEmptyText := false
		for _, part := range parts {
			switch t, _ := part["type"].(string); t {
			case "image":
				hasImage = true
			case "text":
				if txt, _ := part["text"].(string); strings.TrimSpace(txt) != "" {
					hasNonEmptyText = true
				}
			}
		}
		if hasImage && !hasNonEmptyText {
			msg["content"] = append(parts, map[string]any{"type": "text", "text": "[image]"})
		}
	}
	if len(req.LastUserImages) > 0 && strings.TrimSpace(req.LastUserText) == "" {
		req.LastUserText = "[image]"
	}
}

func extractPiMaxOutputTokens(body map[string]any) int64 {
	if body == nil {
		return 0
	}
	for _, k := range []string{"max_tokens", "max_output_tokens", "max_completion_tokens"} {
		if v, ok := asInt64(body[k]); ok && v > 0 {
			return v
		}
	}
	if gc, ok := body["generationConfig"].(map[string]any); ok {
		if v, ok := asInt64(gc["maxOutputTokens"]); ok && v > 0 {
			return v
		}
	}
	return 0
}

func extractPiFirstUserRoot(req *piNormalizedRequest) string {
	if req == nil {
		return ""
	}
	for _, msg := range req.PiMessages {
		role, _ := msg["role"].(string)
		if role != "user" {
			continue
		}
		if parts, ok := msg["content"].([]map[string]any); ok {
			var txtSB strings.Builder
			var imgParts []string
			for _, part := range parts {
				switch t, _ := part["type"].(string); t {
				case "text":
					if txt, _ := part["text"].(string); txt != "" {
						if txtSB.Len() > 0 {
							txtSB.WriteByte('\n')
						}
						txtSB.WriteString(txt)
					}
				case "image":
					mime, _ := part["mimeType"].(string)
					data, _ := part["data"].(string)
					if data != "" {
						head, tail := data, ""
						if len(data) > 64 {
							head = data[:32]
							tail = data[len(data)-32:]
						}
						imgParts = append(imgParts, fmt.Sprintf("img:%s:%d:%s:%s", mime, len(data), head, tail))
					}
				}
			}
			rawTxt := strings.TrimSpace(txtSB.String())
			coreTxt := strings.TrimSpace(volatileFirstTurnTagRe.ReplaceAllString(rawTxt, ""))
			effTxt := coreTxt
			if effTxt == "" && len(imgParts) == 0 {
				effTxt = rawTxt
			}
			if effTxt != "" || len(imgParts) > 0 {
				if len(imgParts) > 0 {
					return effTxt + "\x00" + strings.Join(imgParts, "|")
				}
				return effTxt
			}
		}
	}
	if len(req.PiMessages) > 0 {
		if b, err := json.Marshal(req.PiMessages[0]); err == nil {
			return string(b)
		}
	}
	return ""
}

func writeBoundedRootDigest(h io.Writer, rootText string) {
	if len(rootText) <= 4096 {
		_, _ = h.Write([]byte(rootText))
		return
	}
	_, _ = h.Write([]byte(rootText[:2048]))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(rootText[len(rootText)-2048:]))
	_, _ = h.Write([]byte(fmt.Sprintf("\x00len:%d", len(rootText))))
}

// derivePiConversationRootHash hashes the invariant opening user turn (stripped of volatile
// system-reminder / workspace-context tags) so agent-id-less subagents sharing a parent
// session_id + model (e.g. Claude Code Explore) never hijack or reset the parent worker.
func derivePiConversationRootHash(req *piNormalizedRequest) string {
	rootText := extractPiFirstUserRoot(req)
	if rootText == "" {
		return ""
	}
	h := sha256.New()
	writeBoundedRootDigest(h, rootText)
	return hex.EncodeToString(h.Sum(nil))[:12]
}

func deriveFallbackPiSessionKey(req *piNormalizedRequest) string {
	if req == nil {
		return ""
	}
	rootText := extractPiFirstUserRoot(req)
	if rootText == "" && req.SystemPrompt == "" {
		return ""
	}
	h := sha256.New()
	_, _ = h.Write([]byte(req.Protocol))
	_, _ = h.Write([]byte{0})
	if len(req.SystemPrompt) <= 1024 {
		_, _ = h.Write([]byte(req.SystemPrompt))
	} else {
		_, _ = h.Write([]byte(req.SystemPrompt[:512]))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(req.SystemPrompt[len(req.SystemPrompt)-512:]))
	}
	_, _ = h.Write([]byte{0})
	writeBoundedRootDigest(h, rootText)
	return "piu_" + hex.EncodeToString(h.Sum(nil))[:12]
}

func extractPiAgentID(r *http.Request, body map[string]any) string {
	if r != nil {
		for _, hdr := range []string{"x-claude-code-agent-id", "x-agent-id", "x-subagent-id"} {
			if v := strings.TrimSpace(r.Header.Get(hdr)); v != "" {
				return v
			}
		}
	}
	if meta, ok := body["metadata"].(map[string]any); ok {
		if aid, ok := meta["agent_id"].(string); ok && strings.TrimSpace(aid) != "" {
			return strings.TrimSpace(aid)
		}
		if uid, ok := meta["user_id"].(string); ok {
			uid = strings.TrimSpace(uid)
			if strings.HasPrefix(uid, "{") {
				var parsed map[string]any
				if err := json.Unmarshal([]byte(uid), &parsed); err == nil {
					if aid, ok := parsed["agent_id"].(string); ok && strings.TrimSpace(aid) != "" {
						return strings.TrimSpace(aid)
					}
				}
			}
		}
	}
	return ""
}

func extractPiSessionKey(r *http.Request, body map[string]any) string {
	sid := ""
	for _, h := range []string{
		"x-claude-code-session-id",
		"x-claude-session-id",
		"x-pi-session-id",
		"x-session-id",
		"session-id",
		"session_id",
		"x-conversation-id",
		"conversation-id",
		"conversation_id",
		"openai-conversation-id",
		"x-client-session-id",
		"thread-id",
		"x-thread-id",
		"anthropic-session-id",
	} {
		if v := strings.TrimSpace(r.Header.Get(h)); v != "" {
			sid = v
			break
		}
	}
	if sid == "" {
		if pk, ok := body["prompt_cache_key"].(string); ok && strings.TrimSpace(pk) != "" {
			sid = strings.TrimSpace(pk)
		}
	}
	if sid == "" {
		if meta, ok := body["metadata"].(map[string]any); ok {
			if uid, ok := meta["user_id"].(string); ok && strings.TrimSpace(uid) != "" {
				sid = strings.TrimSpace(uid)
			}
		}
	}
	if sid != "" && !strings.Contains(sid, ":ag:") {
		if aid := extractPiAgentID(r, body); aid != "" && !strings.Contains(sid, aid) {
			sid = sid + ":ag:" + aid
		}
	}
	return sid
}

func extractAnthropicThinkingTier(body map[string]any) string {
	if oc, ok := body["output_config"].(map[string]any); ok {
		if eff, ok := oc["effort"].(string); ok && strings.TrimSpace(eff) != "" {
			return strings.TrimSpace(eff)
		}
	}
	if th, ok := body["thinking"].(map[string]any); ok {
		if typ, _ := th["type"].(string); strings.EqualFold(typ, "disabled") {
			return "minimal"
		}
		if budget, ok := asInt64(th["budget_tokens"]); ok && budget > 0 {
			switch {
			case budget <= 2048:
				return "low"
			case budget <= 8192:
				return "medium"
			case budget <= 24576:
				return "high"
			default:
				return "xhigh"
			}
		}
	}
	return ""
}

func extractOpenAIThinkingTier(body map[string]any) string {
	if eff, ok := body["reasoning_effort"].(string); ok && strings.TrimSpace(eff) != "" {
		return strings.TrimSpace(eff)
	}
	if rObj, ok := body["reasoning"].(map[string]any); ok {
		if eff, ok := rObj["effort"].(string); ok && strings.TrimSpace(eff) != "" {
			return strings.TrimSpace(eff)
		}
	}
	return ""
}

func extractGeminiThinkingTier(body map[string]any) string {
	if gc, ok := body["generationConfig"].(map[string]any); ok {
		if tc, ok := gc["thinkingConfig"].(map[string]any); ok {
			if lvl, ok := tc["thinkingLevel"].(string); ok && strings.TrimSpace(lvl) != "" {
				return strings.TrimSpace(lvl)
			}
			if budget, ok := asInt64(tc["thinkingBudget"]); ok && budget > 0 {
				switch {
				case budget <= 2048:
					return "low"
				case budget <= 8192:
					return "medium"
				default:
					return "high"
				}
			}
		}
	}
	return ""
}

func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	case float64:
		return int64(x), true
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	}
	return 0, false
}

func canonicalizePiContentBlocks(raw any) any {
	blocks, ok := raw.([]map[string]any)
	if !ok {
		return raw
	}
	out := make([]map[string]any, 0, len(blocks))
	var textRun strings.Builder
	flushText := func() {
		if textRun.Len() > 0 {
			out = append(out, map[string]any{"type": "text", "text": textRun.String()})
			textRun.Reset()
		}
	}
	for _, blk := range blocks {
		if bt, _ := blk["type"].(string); bt == "text" {
			t, _ := blk["text"].(string)
			t = strings.TrimSpace(strings.ReplaceAll(t, "\r\n", "\n"))
			if t == "" {
				continue
			}
			if textRun.Len() > 0 {
				textRun.WriteByte('\n')
			}
			textRun.WriteString(t)
			continue
		}
		flushText()
		out = append(out, blk)
	}
	flushText()
	return out
}

func hashPiMessages(msgs []map[string]any) string {
	norm := make([]map[string]any, len(msgs))
	for i, m := range msgs {
		cp := make(map[string]any, len(m))
		for k, v := range m {
			switch k {
			case "timestamp", "usage", "api", "provider", "model", "stopReason":
				continue
			case "content":
				cp[k] = canonicalizePiContentBlocks(v)
			default:
				cp[k] = v
			}
		}
		norm[i] = cp
	}
	b, _ := json.Marshal(norm)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:12])
}

func parseDataURIImage(urlStr string) (piImageInput, bool) {
	if !strings.HasPrefix(urlStr, "data:") {
		return piImageInput{}, false
	}
	semi := strings.Index(urlStr, ";base64,")
	if semi <= len("data:") {
		return piImageInput{}, false
	}
	mime := strings.TrimSpace(urlStr[len("data:"):semi])
	data := strings.TrimSpace(urlStr[semi+len(";base64,"):])
	if mime == "" || data == "" {
		return piImageInput{}, false
	}
	if _, err := base64.StdEncoding.DecodeString(data); err != nil {
		return piImageInput{}, false
	}
	return piImageInput{Type: "image", Data: data, MimeType: mime}, true
}

func parseAnthropicForPi(body map[string]any, req *piNormalizedRequest) {
	req.SystemPrompt = strings.TrimSpace(normalizeSystemText(body["system"]))
	if rawTools, ok := body["tools"].([]any); ok {
		for _, item := range rawTools {
			tm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			name, _ := tm["name"].(string)
			name = strings.TrimSpace(name)
			if name == "" {
				continue
			}
			desc, _ := tm["description"].(string)
			schema, _ := tm["input_schema"].(map[string]any)
			if schema == nil {
				schema = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			req.Tools = append(req.Tools, piToolDef{Name: name, Description: desc, Parameters: schema})
		}
	}

	rawMsgs, _ := body["messages"].([]any)
	nowMs := time.Now().UnixMilli()
	toolNameByID := make(map[string]string)

	// Find the last non-system message index so trailing role:"system" entries (e.g. Claude Code
	// 2.1.347 # Environment / hookSpecificOutput.additionalContext) never prevent the preceding
	// user turn or tool_result from being recognized as the active tail turn.
	lastNonSystemIdx := -1
	for idx, item := range rawMsgs {
		mm, ok := item.(map[string]any)
		if !ok {
			continue
		}
		role, _ := mm["role"].(string)
		if role != "system" && role != "developer" {
			lastNonSystemIdx = idx
		}
	}

	var pendingSys []string
	for idx, item := range rawMsgs {
		mm, ok := item.(map[string]any)
		if !ok {
			continue
		}
		role, _ := mm["role"].(string)
		ts := nowMs + int64(idx)
		switch role {
		case "system", "developer":
			sysTxt := strings.TrimSpace(rawSystemText(mm["content"]))
			if sysTxt == "" {
				continue
			}
			if len(req.PiMessages) == 0 {
				if lastNonSystemIdx >= 0 && idx < lastNonSystemIdx {
					if req.SystemPrompt != "" {
						req.SystemPrompt += "\n\n" + sysTxt
					} else {
						req.SystemPrompt = sysTxt
					}
				} else {
					pendingSys = append(pendingSys, sysTxt)
				}
				continue
			}
			lastMsg := req.PiMessages[len(req.PiMessages)-1]
			lastRole, _ := lastMsg["role"].(string)
			switch lastRole {
			case "user":
				if content, ok := lastMsg["content"].([]map[string]any); ok {
					lastMsg["content"] = append(content, map[string]any{"type": "text", "text": sysTxt})
				} else {
					lastMsg["content"] = []map[string]any{{"type": "text", "text": sysTxt}}
				}
				if idx > lastNonSystemIdx {
					if req.LastUserText != "" {
						req.LastUserText += "\n" + sysTxt
					} else {
						req.LastUserText = sysTxt
					}
					if len(req.TrailingToolResults) > 0 {
						lastTR := &req.TrailingToolResults[len(req.TrailingToolResults)-1]
						if lastTR.Text != "" {
							lastTR.Text += "\n" + sysTxt
						} else {
							lastTR.Text = sysTxt
						}
						lastTR.Content = append(append([]map[string]any(nil), lastTR.Content...), map[string]any{"type": "text", "text": sysTxt})
					}
				}
			case "toolResult":
				if content, ok := lastMsg["content"].([]map[string]any); ok {
					lastMsg["content"] = append(content, map[string]any{"type": "text", "text": sysTxt})
				} else {
					lastMsg["content"] = []map[string]any{{"type": "text", "text": sysTxt}}
				}
				if idx > lastNonSystemIdx && len(req.TrailingToolResults) > 0 {
					lastTR := &req.TrailingToolResults[len(req.TrailingToolResults)-1]
					if lastTR.Text != "" {
						lastTR.Text += "\n" + sysTxt
					} else {
						lastTR.Text = sysTxt
					}
					lastTR.Content = append(append([]map[string]any(nil), lastTR.Content...), map[string]any{"type": "text", "text": sysTxt})
				}
			default:
				pendingSys = append(pendingSys, sysTxt)
			}

		case "assistant":
			blocks := make([]map[string]any, 0)
			switch c := mm["content"].(type) {
			case string:
				if c != "" {
					blocks = append(blocks, map[string]any{"type": "text", "text": c})
				}
			case []any:
				for _, bRaw := range c {
					bm, ok := bRaw.(map[string]any)
					if !ok {
						continue
					}
					bt, _ := bm["type"].(string)
					switch bt {
					case "text":
						if txt, _ := bm["text"].(string); txt != "" {
							blocks = append(blocks, map[string]any{"type": "text", "text": txt})
						}
					case "tool_use":
						id, _ := bm["id"].(string)
						name, _ := bm["name"].(string)
						args, _ := bm["input"].(map[string]any)
						if args == nil {
							args = map[string]any{}
						}
						if id != "" && name != "" {
							toolNameByID[id] = name
							blocks = append(blocks, map[string]any{
								"type":      "toolCall",
								"id":        id,
								"name":      name,
								"arguments": args,
							})
						}
					}
				}
			}
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":       "assistant",
				"content":    blocks,
				"api":        "google-interactions",
				"provider":   PiUltraProviderID,
				"model":      req.Selection.Spec.UpstreamModel,
				"stopReason": "stop",
				"usage":      map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0, "cost": map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}},
				"timestamp":  ts,
			})

		case "user":
			isLast := idx == lastNonSystemIdx
			var userContent []map[string]any
			var userTextParts []string
			var userImages []piImageInput
			var toolResults []piToolResultInput

			switch c := mm["content"].(type) {
			case string:
				if c != "" {
					userContent = append(userContent, map[string]any{"type": "text", "text": c})
					userTextParts = append(userTextParts, c)
				}
			case []any:
				for _, bRaw := range c {
					bm, ok := bRaw.(map[string]any)
					if !ok {
						continue
					}
					bt, _ := bm["type"].(string)
					switch bt {
					case "text":
						if txt, _ := bm["text"].(string); txt != "" {
							userContent = append(userContent, map[string]any{"type": "text", "text": txt})
							userTextParts = append(userTextParts, txt)
						}
					case "image":
						if src, ok := bm["source"].(map[string]any); ok {
							mime, _ := src["media_type"].(string)
							data, _ := src["data"].(string)
							if mime != "" && data != "" {
								userContent = append(userContent, map[string]any{"type": "image", "mimeType": mime, "data": data})
								userImages = append(userImages, piImageInput{Type: "image", MimeType: mime, Data: data})
							}
						}
					case "tool_result":
						tcID, _ := bm["tool_use_id"].(string)
						isErr, _ := bm["is_error"].(bool)
						trContent, trText := extractAnthropicToolResultContent(bm["content"])
						toolResults = append(toolResults, piToolResultInput{
							ToolCallID: tcID,
							ToolName:   toolNameByID[tcID],
							Text:       trText,
							Content:    trContent,
							IsError:    isErr,
						})
					}
				}
			}

			if len(pendingSys) > 0 {
				if len(userContent) > 0 || len(toolResults) == 0 {
					prefixBlocks := make([]map[string]any, 0, len(pendingSys)+len(userContent))
					for _, s := range pendingSys {
						prefixBlocks = append(prefixBlocks, map[string]any{"type": "text", "text": s})
					}
					userContent = append(prefixBlocks, userContent...)
					userTextParts = append(append([]string(nil), pendingSys...), userTextParts...)
				} else {
					extra := strings.Join(pendingSys, "\n")
					lastTR := &toolResults[len(toolResults)-1]
					if lastTR.Text != "" {
						lastTR.Text += "\n" + extra
					} else {
						lastTR.Text = extra
					}
					lastTR.Content = append(append([]map[string]any(nil), lastTR.Content...), map[string]any{"type": "text", "text": extra})
				}
				pendingSys = nil
			}

			for _, tr := range toolResults {
				cArr := tr.Content
				if len(cArr) == 0 {
					cArr = []map[string]any{{"type": "text", "text": tr.Text}}
				}
				req.PiMessages = append(req.PiMessages, map[string]any{
					"role":       "toolResult",
					"toolCallId": tr.ToolCallID,
					"toolName":   tr.ToolName,
					"content":    cArr,
					"isError":    tr.IsError,
					"timestamp":  ts,
				})
			}
			if isLast && len(toolResults) > 0 {
				// Clients like Claude Code frequently append a trailing `<system-reminder>` text block
				// alongside `tool_result` in the same user turn. Preserve hot parked tool resume by
				// attaching trailing text context onto the last tool result when no images are attached.
				if len(userContent) == 0 {
					req.TrailingToolResults = toolResults
				} else if len(userImages) == 0 && len(userTextParts) > 0 {
					extra := strings.Join(userTextParts, "\n")
					trCopy := append([]piToolResultInput(nil), toolResults...)
					last := &trCopy[len(trCopy)-1]
					if last.Text != "" {
						last.Text += "\n" + extra
					} else {
						last.Text = extra
					}
					last.Content = append(append([]map[string]any(nil), last.Content...), map[string]any{"type": "text", "text": extra})
					req.TrailingToolResults = trCopy
				}
			}
			if len(userContent) > 0 {
				req.PiMessages = append(req.PiMessages, map[string]any{
					"role":      "user",
					"content":   userContent,
					"timestamp": ts,
				})
				if isLast {
					req.LastUserText = strings.Join(userTextParts, "\n")
					req.LastUserImages = userImages
				}
			}
		}
	}
	if len(pendingSys) > 0 {
		joined := strings.Join(pendingSys, "\n")
		req.PiMessages = append(req.PiMessages, map[string]any{
			"role":      "user",
			"content":   []map[string]any{{"type": "text", "text": joined}},
			"timestamp": nowMs + int64(len(rawMsgs)),
		})
		req.LastUserText = joined
		req.LastUserImages = nil
		req.TrailingToolResults = nil
	}
}

func extractAnthropicToolResultContent(raw any) ([]map[string]any, string) {
	switch c := raw.(type) {
	case string:
		return []map[string]any{{"type": "text", "text": c}}, c
	case []any:
		var out []map[string]any
		var texts []string
		for _, item := range c {
			bm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			bt, _ := bm["type"].(string)
			switch bt {
			case "text":
				if t, _ := bm["text"].(string); t != "" {
					out = append(out, map[string]any{"type": "text", "text": t})
					texts = append(texts, t)
				}
			case "image":
				if src, ok := bm["source"].(map[string]any); ok {
					mime, _ := src["media_type"].(string)
					data, _ := src["data"].(string)
					if mime != "" && data != "" {
						out = append(out, map[string]any{"type": "image", "mimeType": mime, "data": data})
					}
				}
			}
		}
		return out, strings.Join(texts, "\n")
	default:
		if raw == nil {
			return []map[string]any{{"type": "text", "text": ""}}, ""
		}
		b, _ := json.Marshal(raw)
		s := string(b)
		return []map[string]any{{"type": "text", "text": s}}, s
	}
}

func appendPiToolResultText(tr *piToolResultInput, extra string) {
	if tr == nil || extra == "" {
		return
	}
	if tr.Text != "" {
		tr.Text += "\n" + extra
	} else {
		tr.Text = extra
	}
	tr.Content = append(append([]map[string]any(nil), tr.Content...), map[string]any{"type": "text", "text": extra})
}

func appendPiMsgTextBlock(msg map[string]any, txt string) {
	if msg == nil || txt == "" {
		return
	}
	if content, ok := msg["content"].([]map[string]any); ok {
		msg["content"] = append(append([]map[string]any(nil), content...), map[string]any{"type": "text", "text": txt})
	} else {
		msg["content"] = []map[string]any{{"type": "text", "text": txt}}
	}
}

func parseOpenAIChatForPi(body map[string]any, req *piNormalizedRequest) {
	if rawTools, ok := body["tools"].([]any); ok {
		for _, item := range rawTools {
			tm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			fn, _ := tm["function"].(map[string]any)
			if fn == nil {
				fn = tm
			}
			name, _ := fn["name"].(string)
			name = strings.TrimSpace(name)
			if name == "" {
				continue
			}
			desc, _ := fn["description"].(string)
			params, _ := fn["parameters"].(map[string]any)
			if params == nil {
				params = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			req.Tools = append(req.Tools, piToolDef{Name: name, Description: desc, Parameters: params})
		}
	}

	rawMsgs, _ := body["messages"].([]any)
	nowMs := time.Now().UnixMilli()
	var sysParts []string
	var pendingSys []string
	toolNameByID := make(map[string]string)
	var trailingTools []piToolResultInput

	lastNonSystemIdx := -1
	for idx, item := range rawMsgs {
		if mm, ok := item.(map[string]any); ok {
			role, _ := mm["role"].(string)
			if role != "system" && role != "developer" {
				lastNonSystemIdx = idx
			}
		}
	}

	flushPendingSysAsUser := func(ts int64) {
		if len(pendingSys) == 0 {
			return
		}
		joined := strings.Join(pendingSys, "\n")
		blocks := make([]map[string]any, 0, len(pendingSys))
		for _, s := range pendingSys {
			blocks = append(blocks, map[string]any{"type": "text", "text": s})
		}
		req.PiMessages = append(req.PiMessages, map[string]any{
			"role":      "user",
			"content":   blocks,
			"timestamp": ts,
		})
		req.LastUserText = joined
		req.LastUserImages = nil
		pendingSys = nil
	}

	for idx, item := range rawMsgs {
		mm, ok := item.(map[string]any)
		if !ok {
			continue
		}
		role, _ := mm["role"].(string)
		ts := nowMs + int64(idx)
		switch role {
		case "system", "developer":
			sysTxt := strings.TrimSpace(extractOpenAITextContent(mm["content"]))
			if sysTxt == "" {
				continue
			}
			if len(req.PiMessages) == 0 {
				if lastNonSystemIdx >= 0 && idx < lastNonSystemIdx {
					sysParts = append(sysParts, sysTxt)
				} else {
					pendingSys = append(pendingSys, sysTxt)
				}
				continue
			}
			lastMsg := req.PiMessages[len(req.PiMessages)-1]
			lastRole, _ := lastMsg["role"].(string)
			switch lastRole {
			case "user":
				appendPiMsgTextBlock(lastMsg, sysTxt)
				if req.LastUserText != "" {
					req.LastUserText += "\n" + sysTxt
				} else {
					req.LastUserText = sysTxt
				}
				if len(trailingTools) > 0 {
					appendPiToolResultText(&trailingTools[len(trailingTools)-1], sysTxt)
				}
			case "toolResult":
				appendPiMsgTextBlock(lastMsg, sysTxt)
				if len(trailingTools) > 0 {
					appendPiToolResultText(&trailingTools[len(trailingTools)-1], sysTxt)
				}
			default:
				pendingSys = append(pendingSys, sysTxt)
			}
		case "assistant":
			flushPendingSysAsUser(ts)
			trailingTools = nil
			req.LastUserText = ""
			req.LastUserImages = nil
			blocks := make([]map[string]any, 0)
			if s := extractOpenAITextContent(mm["content"]); s != "" {
				blocks = append(blocks, map[string]any{"type": "text", "text": s})
			}
			if tcs, ok := mm["tool_calls"].([]any); ok {
				for _, tcRaw := range tcs {
					tcm, ok := tcRaw.(map[string]any)
					if !ok {
						continue
					}
					id, _ := tcm["id"].(string)
					fn, _ := tcm["function"].(map[string]any)
					name, _ := fn["name"].(string)
					args := map[string]any{}
					if argStr, ok := fn["arguments"].(string); ok && strings.TrimSpace(argStr) != "" {
						_ = json.Unmarshal([]byte(argStr), &args)
					} else if argMap, ok := fn["arguments"].(map[string]any); ok {
						args = argMap
					}
					if id != "" && name != "" {
						toolNameByID[id] = name
						blocks = append(blocks, map[string]any{
							"type":      "toolCall",
							"id":        id,
							"name":      name,
							"arguments": args,
						})
					}
				}
			}
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":       "assistant",
				"content":    blocks,
				"api":        "google-interactions",
				"provider":   PiUltraProviderID,
				"model":      req.Selection.Spec.UpstreamModel,
				"stopReason": "stop",
				"usage":      map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0, "cost": map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}},
				"timestamp":  ts,
			})
		case "tool":
			tcID, _ := mm["tool_call_id"].(string)
			tName, _ := mm["name"].(string)
			if tName == "" {
				tName = toolNameByID[tcID]
			}
			txt := extractOpenAITextContent(mm["content"])
			tr := piToolResultInput{
				ToolCallID: tcID,
				ToolName:   tName,
				Text:       txt,
				Content:    []map[string]any{{"type": "text", "text": txt}},
			}
			if len(pendingSys) > 0 {
				appendPiToolResultText(&tr, strings.Join(pendingSys, "\n"))
				pendingSys = nil
			}
			trailingTools = append(trailingTools, tr)
			req.LastUserText = ""
			req.LastUserImages = nil
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":       "toolResult",
				"toolCallId": tcID,
				"toolName":   tName,
				"content":    append([]map[string]any(nil), tr.Content...),
				"isError":    false,
				"timestamp":  ts,
			})
		case "user":
			content, text, imgs := extractOpenAIUserContent(mm["content"])
			if len(content) == 0 && len(pendingSys) == 0 {
				continue
			}
			if len(pendingSys) > 0 {
				prefixBlocks := make([]map[string]any, 0, len(pendingSys)+len(content))
				for _, s := range pendingSys {
					prefixBlocks = append(prefixBlocks, map[string]any{"type": "text", "text": s})
				}
				content = append(prefixBlocks, content...)
				prefixTxt := strings.Join(pendingSys, "\n")
				if text != "" {
					text = prefixTxt + "\n" + text
				} else {
					text = prefixTxt
				}
				pendingSys = nil
			}
			if len(trailingTools) > 0 {
				if len(imgs) == 0 && text != "" {
					// Preserve hot parked_resume when a client appends a pure-text user note/reminder
					// directly after tool results without an intervening assistant message.
					appendPiToolResultText(&trailingTools[len(trailingTools)-1], text)
				} else {
					trailingTools = nil
				}
			}
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":      "user",
				"content":   content,
				"timestamp": ts,
			})
			req.LastUserText = text
			req.LastUserImages = imgs
		}
	}
	if len(pendingSys) > 0 {
		flushPendingSysAsUser(nowMs + int64(len(rawMsgs)))
		trailingTools = nil
	}
	req.SystemPrompt = strings.Join(sysParts, "\n\n")
	if len(trailingTools) > 0 {
		req.TrailingToolResults = trailingTools
	}
}

func extractOpenAITextContent(raw any) string {
	switch c := raw.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, item := range c {
			if bm, ok := item.(map[string]any); ok {
				if txt, ok := bm["text"].(string); ok && txt != "" {
					parts = append(parts, txt)
				}
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

func extractOpenAIUserContent(raw any) ([]map[string]any, string, []piImageInput) {
	switch c := raw.(type) {
	case string:
		if c == "" {
			return nil, "", nil
		}
		return []map[string]any{{"type": "text", "text": c}}, c, nil
	case []any:
		var content []map[string]any
		var texts []string
		var imgs []piImageInput
		for _, item := range c {
			bm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			bt, _ := bm["type"].(string)
			switch bt {
			case "text", "input_text":
				if txt, _ := bm["text"].(string); txt != "" {
					content = append(content, map[string]any{"type": "text", "text": txt})
					texts = append(texts, txt)
				}
			case "image_url", "input_image":
				var u string
				if iu, ok := bm["image_url"].(map[string]any); ok {
					u, _ = iu["url"].(string)
				} else if s, ok := bm["image_url"].(string); ok {
					u = s
				}
				if img, ok := parseDataURIImage(u); ok {
					content = append(content, map[string]any{"type": "image", "mimeType": img.MimeType, "data": img.Data})
					imgs = append(imgs, img)
				}
			}
		}
		return content, strings.Join(texts, "\n"), imgs
	}
	return nil, "", nil
}

func parseOpenAIResponsesForPi(body map[string]any, req *piNormalizedRequest) {
	if inst, ok := body["instructions"].(string); ok {
		req.SystemPrompt = strings.TrimSpace(inst)
	}
	if rawTools, ok := body["tools"].([]any); ok {
		for _, item := range rawTools {
			tm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if typ, _ := tm["type"].(string); typ != "" && typ != "function" {
				continue
			}
			name, _ := tm["name"].(string)
			name = strings.TrimSpace(name)
			if name == "" {
				continue
			}
			desc, _ := tm["description"].(string)
			params, _ := tm["parameters"].(map[string]any)
			if params == nil {
				params = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			req.Tools = append(req.Tools, piToolDef{Name: name, Description: desc, Parameters: params})
		}
	}

	nowMs := time.Now().UnixMilli()
	switch inp := body["input"].(type) {
	case string:
		if inp != "" {
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":      "user",
				"content":   []map[string]any{{"type": "text", "text": inp}},
				"timestamp": nowMs,
			})
			req.LastUserText = inp
		}
	case []any:
		var trailingTools []piToolResultInput
		var pendingSys []string
		toolNameByID := make(map[string]string)
		lastNonMetaIdx := -1
		for idx, item := range inp {
			if mm, ok := item.(map[string]any); ok {
				itemType, _ := mm["type"].(string)
				role, _ := mm["role"].(string)
				if itemType == "reasoning" || role == "system" || role == "developer" {
					continue
				}
				if itemType == "function_call" || itemType == "function_call_output" || itemType == "custom_tool_call_output" || role == "assistant" {
					lastNonMetaIdx = idx
					continue
				}
				if content, _, _ := extractOpenAIUserContent(mm["content"]); len(content) > 0 {
					lastNonMetaIdx = idx
				}
			}
		}
		flushPendingSysAsUser := func(ts int64) {
			if len(pendingSys) == 0 {
				return
			}
			joined := strings.Join(pendingSys, "\n")
			blocks := make([]map[string]any, 0, len(pendingSys))
			for _, s := range pendingSys {
				blocks = append(blocks, map[string]any{"type": "text", "text": s})
			}
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":      "user",
				"content":   blocks,
				"timestamp": ts,
			})
			req.LastUserText = joined
			req.LastUserImages = nil
			pendingSys = nil
		}
		for idx, item := range inp {
			mm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			ts := nowMs + int64(idx)
			itemType, _ := mm["type"].(string)
			role, _ := mm["role"].(string)
			switch {
			case itemType == "reasoning":
				continue
			case itemType == "function_call":
				flushPendingSysAsUser(ts)
				trailingTools = nil
				req.LastUserText = ""
				req.LastUserImages = nil
				callID, _ := mm["call_id"].(string)
				name, _ := mm["name"].(string)
				args := map[string]any{}
				if argStr, ok := mm["arguments"].(string); ok && strings.TrimSpace(argStr) != "" {
					_ = json.Unmarshal([]byte(argStr), &args)
				}
				if callID != "" && name != "" {
					toolNameByID[callID] = name
					req.PiMessages = append(req.PiMessages, map[string]any{
						"role":       "assistant",
						"content":    []map[string]any{{"type": "toolCall", "id": callID, "name": name, "arguments": args}},
						"api":        "google-interactions",
						"provider":   PiUltraProviderID,
						"model":      req.Selection.Spec.UpstreamModel,
						"stopReason": "toolUse",
						"usage":      map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0, "cost": map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}},
						"timestamp":  ts,
					})
				}
			case itemType == "function_call_output" || itemType == "custom_tool_call_output":
				callID, _ := mm["call_id"].(string)
				if i := strings.IndexByte(callID, '|'); i > 0 {
					callID = callID[:i]
				}
				content, outStr, _ := extractOpenAIUserContent(mm["output"])
				if len(content) == 0 {
					outStr = extractOpenAITextContent(mm["output"])
					if outStr == "" {
						if s, ok := mm["output"].(string); ok {
							outStr = s
						}
					}
					content = []map[string]any{{"type": "text", "text": outStr}}
				}
				tr := piToolResultInput{
					ToolCallID: callID,
					ToolName:   toolNameByID[callID],
					Text:       outStr,
					Content:    content,
				}
				if len(pendingSys) > 0 {
					appendPiToolResultText(&tr, strings.Join(pendingSys, "\n"))
					pendingSys = nil
				}
				trailingTools = append(trailingTools, tr)
				req.LastUserText = ""
				req.LastUserImages = nil
				req.PiMessages = append(req.PiMessages, map[string]any{
					"role":       "toolResult",
					"toolCallId": callID,
					"toolName":   tr.ToolName,
					"content":    append([]map[string]any(nil), tr.Content...),
					"isError":    false,
					"timestamp":  ts,
				})
			case role == "system" || role == "developer":
				sysTxt := strings.TrimSpace(extractOpenAITextContent(mm["content"]))
				if sysTxt == "" {
					continue
				}
				if len(req.PiMessages) == 0 {
					if lastNonMetaIdx >= 0 && idx < lastNonMetaIdx {
						if req.SystemPrompt != "" {
							req.SystemPrompt += "\n\n" + sysTxt
						} else {
							req.SystemPrompt = sysTxt
						}
					} else {
						pendingSys = append(pendingSys, sysTxt)
					}
					continue
				}
				lastMsg := req.PiMessages[len(req.PiMessages)-1]
				lastRole, _ := lastMsg["role"].(string)
				switch lastRole {
				case "user":
					appendPiMsgTextBlock(lastMsg, sysTxt)
					if req.LastUserText != "" {
						req.LastUserText += "\n" + sysTxt
					} else {
						req.LastUserText = sysTxt
					}
					if len(trailingTools) > 0 {
						appendPiToolResultText(&trailingTools[len(trailingTools)-1], sysTxt)
					}
				case "toolResult":
					appendPiMsgTextBlock(lastMsg, sysTxt)
					if len(trailingTools) > 0 {
						appendPiToolResultText(&trailingTools[len(trailingTools)-1], sysTxt)
					}
				default:
					pendingSys = append(pendingSys, sysTxt)
				}
			case role == "assistant":
				flushPendingSysAsUser(ts)
				trailingTools = nil
				req.LastUserText = ""
				req.LastUserImages = nil
				if s := extractOpenAITextContent(mm["content"]); s != "" {
					req.PiMessages = append(req.PiMessages, map[string]any{
						"role":       "assistant",
						"content":    []map[string]any{{"type": "text", "text": s}},
						"api":        "google-interactions",
						"provider":   PiUltraProviderID,
						"model":      req.Selection.Spec.UpstreamModel,
						"stopReason": "stop",
						"usage":      map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0, "cost": map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}},
						"timestamp":  ts,
					})
				}
			default:
				content, text, imgs := extractOpenAIUserContent(mm["content"])
				if len(content) == 0 && len(pendingSys) == 0 {
					continue
				}
				if len(pendingSys) > 0 {
					prefixBlocks := make([]map[string]any, 0, len(pendingSys)+len(content))
					for _, s := range pendingSys {
						prefixBlocks = append(prefixBlocks, map[string]any{"type": "text", "text": s})
					}
					content = append(prefixBlocks, content...)
					prefixTxt := strings.Join(pendingSys, "\n")
					if text != "" {
						text = prefixTxt + "\n" + text
					} else {
						text = prefixTxt
					}
					pendingSys = nil
				}
				if len(trailingTools) > 0 {
					if len(imgs) == 0 && text != "" {
						// Preserve hot parked_resume when a client appends a pure-text user note/reminder
						// directly after function_call_output without an intervening assistant turn.
						appendPiToolResultText(&trailingTools[len(trailingTools)-1], text)
					} else {
						trailingTools = nil
					}
				}
				req.PiMessages = append(req.PiMessages, map[string]any{
					"role":      "user",
					"content":   content,
					"timestamp": ts,
				})
				req.LastUserText = text
				req.LastUserImages = imgs
			}
		}
		if len(pendingSys) > 0 {
			flushPendingSysAsUser(nowMs + int64(len(inp)))
			trailingTools = nil
		}
		if len(trailingTools) > 0 {
			req.TrailingToolResults = trailingTools
		}
	}
}

func parseGeminiForPi(body map[string]any, req *piNormalizedRequest) {
	if si, ok := body["systemInstruction"].(map[string]any); ok {
		if parts, ok := si["parts"].([]any); ok {
			var sp []string
			for _, pr := range parts {
				if pm, ok := pr.(map[string]any); ok {
					if t, _ := pm["text"].(string); t != "" {
						sp = append(sp, t)
					}
				}
			}
			req.SystemPrompt = strings.Join(sp, "\n")
		}
	}
	if rawTools, ok := body["tools"].([]any); ok {
		for _, item := range rawTools {
			tm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			decls, _ := tm["functionDeclarations"].([]any)
			for _, dr := range decls {
				dm, ok := dr.(map[string]any)
				if !ok {
					continue
				}
				name, _ := dm["name"].(string)
				name = strings.TrimSpace(name)
				if name == "" {
					continue
				}
				desc, _ := dm["description"].(string)
				params, _ := dm["parameters"].(map[string]any)
				if params == nil {
					params, _ = dm["parametersJsonSchema"].(map[string]any)
				}
				if params == nil {
					params = map[string]any{"type": "object", "properties": map[string]any{}}
				}
				req.Tools = append(req.Tools, piToolDef{Name: name, Description: desc, Parameters: params})
			}
		}
	}
	contents, _ := body["contents"].([]any)
	nowMs := time.Now().UnixMilli()
	for idx, item := range contents {
		cm, ok := item.(map[string]any)
		if !ok {
			continue
		}
		role, _ := cm["role"].(string)
		parts, _ := cm["parts"].([]any)
		ts := nowMs + int64(idx)
		if role == "model" {
			blocks := make([]map[string]any, 0)
			for pIdx, pr := range parts {
				pm, ok := pr.(map[string]any)
				if !ok {
					continue
				}
				if t, _ := pm["text"].(string); t != "" {
					blocks = append(blocks, map[string]any{"type": "text", "text": t})
				}
				if fc, ok := pm["functionCall"].(map[string]any); ok {
					name, _ := fc["name"].(string)
					id, _ := fc["id"].(string)
					if id == "" {
						id = fmt.Sprintf("call_%d_%d", idx, pIdx)
					}
					args, _ := fc["args"].(map[string]any)
					if args == nil {
						args = map[string]any{}
					}
					if name != "" {
						blocks = append(blocks, map[string]any{"type": "toolCall", "id": id, "name": name, "arguments": args})
					}
				}
			}
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":       "assistant",
				"content":    blocks,
				"api":        "google-interactions",
				"provider":   PiUltraProviderID,
				"model":      req.Selection.Spec.UpstreamModel,
				"stopReason": "stop",
				"usage":      map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0, "cost": map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}},
				"timestamp":  ts,
			})
			continue
		}
		var userContent []map[string]any
		var userTexts []string
		var userImgs []piImageInput
		var toolResults []piToolResultInput
		for _, pr := range parts {
			pm, ok := pr.(map[string]any)
			if !ok {
				continue
			}
			if t, _ := pm["text"].(string); t != "" {
				userContent = append(userContent, map[string]any{"type": "text", "text": t})
				userTexts = append(userTexts, t)
			}
			if idata, ok := pm["inlineData"].(map[string]any); ok {
				mime, _ := idata["mimeType"].(string)
				data, _ := idata["data"].(string)
				if mime != "" && data != "" {
					userContent = append(userContent, map[string]any{"type": "image", "mimeType": mime, "data": data})
					userImgs = append(userImgs, piImageInput{Type: "image", MimeType: mime, Data: data})
				}
			}
			if fr, ok := pm["functionResponse"].(map[string]any); ok {
				name, _ := fr["name"].(string)
				id, _ := fr["id"].(string)
				b, _ := json.Marshal(fr["response"])
				toolResults = append(toolResults, piToolResultInput{
					ToolCallID: id,
					ToolName:   name,
					Text:       string(b),
					Content:    []map[string]any{{"type": "text", "text": string(b)}},
				})
			}
		}
		for _, tr := range toolResults {
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":       "toolResult",
				"toolCallId": tr.ToolCallID,
				"toolName":   tr.ToolName,
				"content":    tr.Content,
				"isError":    false,
				"timestamp":  ts,
			})
		}
		if idx == len(contents)-1 && len(toolResults) > 0 {
			if len(userContent) == 0 {
				req.TrailingToolResults = toolResults
			} else if len(userImgs) == 0 && len(userTexts) > 0 {
				extra := strings.Join(userTexts, "\n")
				trCopy := append([]piToolResultInput(nil), toolResults...)
				last := &trCopy[len(trCopy)-1]
				if last.Text != "" {
					last.Text += "\n" + extra
				} else {
					last.Text = extra
				}
				last.Content = append(append([]map[string]any(nil), last.Content...), map[string]any{"type": "text", "text": extra})
				req.TrailingToolResults = trCopy
			}
		}
		if len(userContent) > 0 {
			req.PiMessages = append(req.PiMessages, map[string]any{
				"role":      "user",
				"content":   userContent,
				"timestamp": ts,
			})
			if idx == len(contents)-1 {
				req.LastUserText = strings.Join(userTexts, "\n")
				req.LastUserImages = userImgs
			}
		}
	}
}

var (
	// Overridable in unit tests.
	piPreStreamPeekMaxWait                  = 18 * time.Second
	piSSEHeartbeatInterval                  = 15 * time.Second
	piOverloadedFastFailoverMaxElapsed      = 25 * time.Second
	piOverloadedNonStreamFailoverMaxElapsed = 45 * time.Second
	piCancelStalledEvictThreshold           = 15 * time.Second
	piLocalRPCHandshakeTimeout              = 15 * time.Second
)

type piPeekOutcome int

const (
	piPeekEvent piPeekOutcome = iota
	piPeekKeepaliveCommit
	piPeekCanceled
)

// evictOrAbortPiWorkerOnCancel immediately unlinks & terminates a worker whenever a client cancel
// occurs mid-stream (ttftMs > 0 / output already emitted, leaving the pi subprocess mid-turn) OR
// after >= piCancelStalledEvictThreshold with firstStepStartMs == 0 / ttftMs == 0 so a wedged
// worker is never returned to the pool with a refreshed idle_ttl. For fast (< 15s) pre-token
// cancels, it delegates to AbortBestEffort + settlement watchdog.
func evictOrAbortPiWorkerOnCancel(pool *PiUltraWorkerPool, req *piNormalizedRequest, worker *PiUltraWorker, turn *piActiveTurn, firstTokAt time.Time) bool {
	if worker == nil {
		return false
	}
	if pool == nil && GlobalPiUltraManager != nil {
		GlobalPiUltraManager.mu.RLock()
		pool = GlobalPiUltraManager.pool
		GlobalPiUltraManager.mu.RUnlock()
	}
	midStream := !firstTokAt.IsZero() || (turn != nil && turn.HasEmittedOutput())
	elapsed := time.Duration(0)
	if req != nil && !req.StartedAt.IsZero() {
		elapsed = time.Since(req.StartedAt)
	}
	firstStepZero := turn == nil || turn.FirstStepStartAt().IsZero()
	ttftZero := firstTokAt.IsZero()
	if midStream {
		if pool != nil {
			pool.EvictWorker(worker, "client_canceled_mid_stream")
		} else {
			go worker.Close()
		}
		return true
	}
	if (firstStepZero || ttftZero) && piCancelStalledEvictThreshold > 0 && elapsed >= piCancelStalledEvictThreshold {
		if pool != nil {
			pool.EvictWorker(worker, "client_canceled_stalled")
		} else {
			go worker.Close()
		}
		return true
	}
	if turn != nil {
		worker.AbortBestEffort(turn)
	}
	return false
}

func evictBrokenStreamWorker(worker *PiUltraWorker, reason string) {
	if worker == nil || GlobalPiUltraManager == nil {
		return
	}
	GlobalPiUltraManager.mu.RLock()
	pool := GlobalPiUltraManager.pool
	GlobalPiUltraManager.mu.RUnlock()
	if pool != nil {
		pool.EvictWorker(worker, reason)
	} else {
		go worker.Close()
	}
}

// peekPiUltraTurnBeforeHeaders inspects a newly started/resumed turn before any HTTP headers or
// bytes are written to w so pre-stream failover errors never leak onto an already-committed HTTP
// 200 SSE stream. For streaming turns, once piPreStreamPeekMaxWait elapses it unconditionally
// returns piPeekKeepaliveCommit so an SSE comment keepalive (`: ping\n\n`) is flushed before
// downstream 60s/90s client/proxy TTFB timers expire, without ever mistaking slow upstream
// prefill/TPU queuing for a dead worker.
func peekPiUltraTurnBeforeHeaders(ctx context.Context, req *piNormalizedRequest, turn *piActiveTurn) (piPeekOutcome, piStreamEvent, bool) {
	var peekTimer *time.Timer
	var peekCh <-chan time.Time
	if req != nil && req.Stream && piPreStreamPeekMaxWait > 0 {
		peekTimer = time.NewTimer(piPreStreamPeekMaxWait)
		defer peekTimer.Stop()
		peekCh = peekTimer.C
	}
	select {
	case <-ctx.Done():
		return piPeekCanceled, piStreamEvent{}, false
	case ev, ok := <-turn.ch:
		if !ok && ctx.Err() != nil {
			return piPeekCanceled, piStreamEvent{}, false
		}
		return piPeekEvent, ev, ok
	case <-peekCh:
		return piPeekKeepaliveCommit, piStreamEvent{}, false
	}
}

type piSSEStreamControl struct {
	markFirstToken       func()
	headersCommitted     func() bool
	sendCommentHeartbeat func()
}

func nextPiStreamEvent(ctx context.Context, pending **piStreamEvent, ch <-chan piStreamEvent) (ev piStreamEvent, ok bool, canceled bool) {
	if pending != nil && *pending != nil {
		ev = **pending
		*pending = nil
		return ev, true, false
	}
	select {
	case <-ctx.Done():
		return piStreamEvent{}, false, true
	case ev, ok = <-ch:
		return ev, ok, false
	}
}

func nextPiStreamEventWithHeartbeat(ctx context.Context, pending **piStreamEvent, ch <-chan piStreamEvent, interval time.Duration, onHeartbeat func()) (ev piStreamEvent, ok bool, canceled bool) {
	if pending != nil && *pending != nil {
		ev = **pending
		*pending = nil
		return ev, true, false
	}
	if interval <= 0 || onHeartbeat == nil {
		select {
		case <-ctx.Done():
			return piStreamEvent{}, false, true
		case ev, ok = <-ch:
			return ev, ok, false
		}
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return piStreamEvent{}, false, true
		case ev, ok = <-ch:
			return ev, ok, false
		case <-timer.C:
			onHeartbeat()
			timer.Reset(interval)
		}
	}
}

func (gs *GatewayServer) executePiUltraRequest(w http.ResponseWriter, r *http.Request, reqID int64, req *piNormalizedRequest) {
	mgr := GlobalPiUltraManager
	mgr.mu.RLock()
	pool := mgr.pool
	mgr.mu.RUnlock()
	if pool == nil {
		writePiUltraError(w, r.URL.Path, http.StatusServiceUnavailable, "service_unavailable", "pi-ultra pool not initialized", true)
		return
	}

	// 1. Check if this request resumes a live parked tool call on an existing worker!
	var worker *PiUltraWorker
	var turn *piActiveTurn
	var firstEv *piStreamEvent
	var accountID string
	var resolvedProxy string
	var releaseAccount func()
	emitInitialKeepalive := false

	canFailover := req.PreferredAccount == "" && mgr.FailoverOn429Enabled()
	const maxFailoverRetries = 3
	overloadedBudget := piOverloadedFastFailoverMaxElapsed
	if !req.Stream {
		overloadedBudget = piOverloadedNonStreamFailoverMaxElapsed
	}
	excludeIDs := make(map[string]bool)
	overloadedFailovers := 0
	hasEstablishedHistory := len(req.PiMessages) > 2 || len(req.TrailingToolResults) > 0
	var lastFOStatus int
	var lastFOErrType, lastFOMsg string
	var lastFONoRetry bool
	var lastFOAccountID string

	shouldRetryPreStream := func(status int, errType string, attempt int) bool {
		if !canFailover || attempt >= maxFailoverRetries {
			return false
		}
		if shouldPiPreStreamFailover(status, errType) {
			return true
		}
		// Transient model-wide 503 high demand: fast-failover fresh/single-turn requests only;
		// never replay established multi-turn transcripts onto a different Google account & IP.
		if errType == "overloaded_error" && hasEstablishedHistory {
			return false
		}
		if (errType == "overloaded_error" || errType == "transient_upstream_error") && overloadedFailovers == 0 && time.Since(req.StartedAt) < overloadedBudget {
			overloadedFailovers++
			return true
		}
		return false
	}

	recordClientCanceled := func(wkr *PiUltraWorker, accID string, active *piActiveTurn, firstTok time.Time) {
		ctxErr := r.Context().Err()
		reason := "context canceled"
		if ctxErr != nil {
			reason = ctxErr.Error()
		}
		stage := "before first token"
		if !firstTok.IsZero() {
			stage = "mid-stream"
		}
		var firstStep time.Time
		if active != nil {
			firstStep = active.FirstStepStartAt()
		}
		recordPiUltraTurn(reqID, req, wkr, accID, firstStep, firstTok, piUsageSummary{}, "client_canceled", 0, 499, true, fmt.Sprintf("client canceled %s (%s)", stage, reason))
		evictOrAbortPiWorkerOnCancel(pool, req, wkr, active, firstTok)
	}

	if len(req.TrailingToolResults) > 0 {
		ids := make([]string, 0, len(req.TrailingToolResults))
		for _, tr := range req.TrailingToolResults {
			if tr.ToolCallID != "" {
				ids = append(ids, tr.ToolCallID)
			}
		}
		if pw := pool.FindParkedWorker(ids, req.CallerScope, req.PreferredAccount); pw != nil {
			resumedTurn, err := pool.ResumeParkedTools(pw, req.TrailingToolResults)
			if err == nil {
				req.ResumedParkedTool = true
				stampPiWorkerClientMeta(pw, req)
				if pw.sessionKey != "" {
					req.SessionKey = pw.sessionKey
				} else if req.SessionKey == "" {
					req.SessionKey = pw.id
				}
				mgr.TouchStickyKey(req.CallerScope, req.SessionKey, pw.accountID, req.Selection.Spec.ID)
				rel := mgr.AcquireInflight(pw.accountID)

				// Peek the first event before committing HTTP headers so pre-stream 401 / 429 /
				// monthly_allowance_reached / proxy / fast-503 errors on a parked worker can
				// fail over seamlessly, while streaming turns unconditionally flush SSE keepalive
				// after piPreStreamPeekMaxWait without mistaking slow upstream prefill for a dead worker.
				outcome, ev, ok := peekPiUltraTurnBeforeHeaders(r.Context(), req, resumedTurn)
				switch outcome {
				case piPeekCanceled:
					resumedTurn.CloseConsumer()
					rel()
					recordClientCanceled(pw, pw.accountID, resumedTurn, time.Time{})
					return
				case piPeekKeepaliveCommit:
					emitInitialKeepalive = true
					worker = pw
					turn = resumedTurn
					accountID = pw.accountID
					resolvedProxy = pw.proxyURL
					releaseAccount = rel
					defer releaseAccount()
				case piPeekEvent:
					if !ok || ev.Kind == "error" {
						errText := ev.ErrorMsg
						if !ok && errText == "" {
							errText = "pi worker stream closed before completion"
							pool.EvictWorker(pw, "stream_closed_incomplete")
						}
						status, errType, safeMsg, noRetry := mgr.RecordFailure(pw.accountID, pw.proxyURL, errText)
						resumedTurn.CloseConsumer()
						rel()
						handlePiUltraTurnError(mgr, pool, req, pw, pw.accountID, status, errType)
						if shouldRetryPreStream(status, errType, 0) {
							excludeIDs[pw.accountID] = true
							req.ResumedParkedTool = false
							req.FailoverCount++
							LogEvent("PIU_FAILOVER", fmt.Sprintf("REQ #%d pre-stream %s failover from parked_resume %s", reqID, errType, pw.accountID), map[string]any{
								"reqId":      reqID,
								"accountId":  pw.accountID,
								"reason":     errType,
								"fromMode":   "parked_resume",
								"model":      req.Selection.Spec.UpstreamModel,
								"sessionKey": req.SessionKey,
								"attempt":    1,
							})
							lastFOStatus, lastFOErrType, lastFOMsg, lastFONoRetry, lastFOAccountID = status, errType, safeMsg, noRetry, pw.accountID
						} else {
							recordPiUltraTurn(reqID, req, pw, pw.accountID, resumedTurn.FirstStepStartAt(), time.Time{}, piUsageSummary{}, "error", 0, status, true, safeMsg)
							w.Header().Set("X-Agy-Channel", "pi-ultra")
							w.Header().Set("X-Agy-Pi-Account", pw.accountID)
							writePiUltraError(w, r.URL.Path, status, errType, safeMsg, noRetry)
							return
						}
					} else {
						evCopy := ev
						firstEv = &evCopy
						worker = pw
						turn = resumedTurn
						accountID = pw.accountID
						resolvedProxy = pw.proxyURL
						releaseAccount = rel
						defer releaseAccount()
					}
				}
			}
		}
	}

	// 2. Otherwise acquire an available account + warm or freshly spawned `pi --mode rpc` worker,
	// with optional pre-stream transparent failover on 429 / geo-block / proxy-transport errors (and bounded fast-503 overload) across healthy candidates (up to 3 retries).
	if turn == nil {
	attemptLoop:
		for attempt := req.FailoverCount; attempt <= maxFailoverRetries; attempt++ {
			acc, proxyURL, release, err := mgr.AcquireAccountForRequest(PiUltraAcquireOptions{
				PreferredID:           req.PreferredAccount,
				ModelID:               req.Selection.Spec.ID,
				CallerScope:           req.CallerScope,
				SessionKey:            req.SessionKey,
				ExcludeIDs:            excludeIDs,
				HasEstablishedHistory: hasEstablishedHistory,
			})
			if err != nil {
				if lastFOStatus != 0 {
					recordPiUltraTurn(reqID, req, nil, lastFOAccountID, time.Time{}, time.Time{}, piUsageSummary{}, "error", 0, lastFOStatus, true, lastFOMsg)
					w.Header().Set("X-Agy-Channel", "pi-ultra")
					if lastFOAccountID != "" {
						w.Header().Set("X-Agy-Pi-Account", lastFOAccountID)
					}
					writePiUltraError(w, r.URL.Path, lastFOStatus, lastFOErrType, lastFOMsg, lastFONoRetry)
					return
				}
				status := http.StatusServiceUnavailable
				errType := "service_unavailable"
				if errors.Is(err, errPiAccountCooldown) || errors.Is(err, errPiMaxConcurrency) {
					status = http.StatusTooManyRequests
					errType = "rate_limit_error"
				}
				safeErr := redactAccountErrorString(err.Error(), "")
				recordPiUltraTurn(reqID, req, nil, req.PreferredAccount, time.Time{}, time.Time{}, piUsageSummary{}, "error", 0, status, true, safeErr)
				writePiUltraError(w, r.URL.Path, status, errType, safeErr, false)
				return
			}

			acquiredWorker, reused, err := pool.AcquireWorkerOpts(r.Context(), acc, proxyURL, req.CallerScope, req.SessionKey, req.ConvRootHash, req.Selection.Spec.UpstreamModel, req.Selection.ThinkingLevel, false)
			if err != nil {
				if r.Context().Err() != nil {
					release()
					recordClientCanceled(nil, acc.ID, nil, time.Time{})
					return
				}
				status, errType, safeMsg, noRetry := mgr.RecordFailure(acc.ID, proxyURL, err.Error())
				release()
				handlePiUltraTurnError(mgr, pool, req, acquiredWorker, acc.ID, status, errType)
				if shouldRetryPreStream(status, errType, attempt) {
					excludeIDs[acc.ID] = true
					req.FailoverCount++
					LogEvent("PIU_FAILOVER", fmt.Sprintf("REQ #%d pre-stream %s failover from %s (attempt %d)", reqID, errType, acc.ID, attempt+1), map[string]any{
						"reqId":      reqID,
						"accountId":  acc.ID,
						"reason":     errType,
						"model":      req.Selection.Spec.UpstreamModel,
						"sessionKey": req.SessionKey,
						"attempt":    attempt + 1,
					})
					lastFOStatus, lastFOErrType, lastFOMsg, lastFONoRetry, lastFOAccountID = status, errType, safeMsg, noRetry, acc.ID
					continue
				}
				recordPiUltraTurn(reqID, req, nil, acc.ID, time.Time{}, time.Time{}, piUsageSummary{}, "error", 0, status, true, safeMsg)
				w.Header().Set("X-Agy-Channel", "pi-ultra")
				w.Header().Set("X-Agy-Pi-Account", acc.ID)
				writePiUltraError(w, r.URL.Path, status, errType, safeMsg, noRetry)
				return
			}

			buildTurnCfg := func(wkr *PiUltraWorker, isReused bool) (bool, *piTurnConfigPayload) {
				if isReused {
					req.SpawnMs = 0
				} else {
					req.SpawnMs = wkr.spawnMs
				}
				resetSession := false
				var injectMessages []map[string]any
				if isReused {
					wkr.mu.Lock()
					samePrefix := req.MessageCount == wkr.lastMsgCount+1 &&
						wkr.matchesHistoryHashLocked(req.HistoryPrefixHash) &&
						len(req.TrailingToolResults) == 0
					wkr.mu.Unlock()
					if !samePrefix {
						resetSession = true
						if len(req.PiMessages) > 1 || len(req.TrailingToolResults) > 0 {
							injectMessages = req.PiMessages
						}
					}
				} else if len(req.PiMessages) > 1 || len(req.TrailingToolResults) > 0 {
					injectMessages = req.PiMessages
				}
				req.UsedInjectMessages = len(injectMessages) > 0
				req.UsedResetSession = resetSession
				stampPiWorkerClientMeta(wkr, req)
				return resetSession, &piTurnConfigPayload{
					SystemPrompt:   req.SystemPrompt,
					Tools:          req.Tools,
					InjectMessages: injectMessages,
					ResetSession:   resetSession,
				}
			}

			runLocalStartTurn := func(wkr *PiUltraWorker, resetSession bool, cfg *piTurnConfigPayload) (*piActiveTurn, error) {
				startCtx := r.Context()
				var cancelStart context.CancelFunc
				if piLocalRPCHandshakeTimeout > 0 {
					startCtx, cancelStart = context.WithTimeout(r.Context(), piLocalRPCHandshakeTimeout)
				}
				st, sErr := wkr.StartTurn(startCtx, req.Selection.Spec.UpstreamModel, req.Selection.ThinkingLevel, cfg, req.LastUserText, req.LastUserImages, resetSession)
				if cancelStart != nil {
					cancelStart()
				}
				return st, sErr
			}

			resetSession, cfg := buildTurnCfg(acquiredWorker, reused)
			startedTurn, err := runLocalStartTurn(acquiredWorker, resetSession, cfg)
			if err != nil && reused && r.Context().Err() == nil {
				// Reused worker's local JSON-RPC handshake failed or timed out (genuine dead/wedged
				// Node subprocess, before any Google request). Evict and respawn in-place on the
				// EXACT SAME account & proxy without releasing the account slot or hopping accounts.
				pool.EvictWorker(acquiredWorker, "reused_start_turn_failed")
				LogEvent("PIU_WORKER_RESPAWN", fmt.Sprintf("REQ #%d reused pi-ultra worker %s failed local StartTurn RPC (%v); respawning fresh worker on same account", reqID, acquiredWorker.id, redactAccountErrorString(err.Error(), proxyURL)), map[string]any{
					"reqId":      reqID,
					"accountId":  acc.ID,
					"workerId":   acquiredWorker.id,
					"model":      req.Selection.Spec.UpstreamModel,
					"sessionKey": req.SessionKey,
				})
				freshWorker, freshReused, spawnErr := pool.AcquireWorkerOpts(r.Context(), acc, proxyURL, req.CallerScope, req.SessionKey, req.ConvRootHash, req.Selection.Spec.UpstreamModel, req.Selection.ThinkingLevel, true)
				if spawnErr != nil {
					acquiredWorker = nil
					err = spawnErr
				} else {
					acquiredWorker = freshWorker
					reused = freshReused
					resetSession, cfg = buildTurnCfg(acquiredWorker, reused)
					startedTurn, err = runLocalStartTurn(acquiredWorker, resetSession, cfg)
				}
			}
			if err != nil {
				if r.Context().Err() != nil {
					if acquiredWorker != nil {
						pool.EvictWorker(acquiredWorker, "client_canceled_start")
					}
					release()
					recordClientCanceled(nil, acc.ID, nil, time.Time{})
					return
				}
				status, errType, safeMsg, noRetry := mgr.RecordFailure(acc.ID, proxyURL, err.Error())
				release()
				handlePiUltraTurnError(mgr, pool, req, acquiredWorker, acc.ID, status, errType)
				if shouldRetryPreStream(status, errType, attempt) {
					excludeIDs[acc.ID] = true
					req.FailoverCount++
					LogEvent("PIU_FAILOVER", fmt.Sprintf("REQ #%d pre-stream %s failover from %s (attempt %d)", reqID, errType, acc.ID, attempt+1), map[string]any{
						"reqId":      reqID,
						"accountId":  acc.ID,
						"reason":     errType,
						"model":      req.Selection.Spec.UpstreamModel,
						"sessionKey": req.SessionKey,
						"attempt":    attempt + 1,
					})
					lastFOStatus, lastFOErrType, lastFOMsg, lastFONoRetry, lastFOAccountID = status, errType, safeMsg, noRetry, acc.ID
					continue
				}
				recordPiUltraTurn(reqID, req, acquiredWorker, acc.ID, time.Time{}, time.Time{}, piUsageSummary{}, "error", 0, status, true, safeMsg)
				w.Header().Set("X-Agy-Channel", "pi-ultra")
				w.Header().Set("X-Agy-Pi-Account", acc.ID)
				writePiUltraError(w, r.URL.Path, status, errType, safeMsg, noRetry)
				return
			}

			// Peek the first turn event before writing HTTP headers so pre-stream 401 / 429 /
			// geo-block / proxy / fast-503 errors can fail over seamlessly. For streaming turns,
			// bound the silent peek wait unconditionally at piPreStreamPeekMaxWait (18s) so
			// long-prefill / deep-thinking turns always send SSE keepalives before proxy timeouts.
			outcome, ev, ok := peekPiUltraTurnBeforeHeaders(r.Context(), req, startedTurn)
			switch outcome {
			case piPeekCanceled:
				startedTurn.CloseConsumer()
				release()
				recordClientCanceled(acquiredWorker, acc.ID, startedTurn, time.Time{})
				return
			case piPeekKeepaliveCommit:
				emitInitialKeepalive = true
				worker = acquiredWorker
				turn = startedTurn
				accountID = acc.ID
				resolvedProxy = proxyURL
				releaseAccount = release
				defer releaseAccount()
				break attemptLoop
			case piPeekEvent:
				if !ok {
					pool.EvictWorker(acquiredWorker, "stream_closed_incomplete")
					status, errType, safeMsg, noRetry := mgr.RecordFailure(acc.ID, proxyURL, "pi worker stream closed before completion")
					startedTurn.CloseConsumer()
					release()
					recordPiUltraTurn(reqID, req, acquiredWorker, acc.ID, startedTurn.FirstStepStartAt(), time.Time{}, piUsageSummary{}, "error", 0, status, true, safeMsg)
					w.Header().Set("X-Agy-Channel", "pi-ultra")
					w.Header().Set("X-Agy-Pi-Account", acc.ID)
					writePiUltraError(w, r.URL.Path, status, errType, safeMsg, noRetry)
					return
				}
				if ev.Kind == "error" {
					status, errType, safeMsg, noRetry := mgr.RecordFailure(acc.ID, proxyURL, ev.ErrorMsg)
					startedTurn.CloseConsumer()
					release()
					handlePiUltraTurnError(mgr, pool, req, acquiredWorker, acc.ID, status, errType)
					if shouldRetryPreStream(status, errType, attempt) {
						excludeIDs[acc.ID] = true
						req.FailoverCount++
						LogEvent("PIU_FAILOVER", fmt.Sprintf("REQ #%d pre-stream %s failover from %s (attempt %d)", reqID, errType, acc.ID, attempt+1), map[string]any{
							"reqId":      reqID,
							"accountId":  acc.ID,
							"reason":     errType,
							"model":      req.Selection.Spec.UpstreamModel,
							"sessionKey": req.SessionKey,
							"attempt":    attempt + 1,
						})
						lastFOStatus, lastFOErrType, lastFOMsg, lastFONoRetry, lastFOAccountID = status, errType, safeMsg, noRetry, acc.ID
						continue
					}
					recordPiUltraTurn(reqID, req, acquiredWorker, acc.ID, startedTurn.FirstStepStartAt(), time.Time{}, piUsageSummary{}, "error", 0, status, true, safeMsg)
					w.Header().Set("X-Agy-Channel", "pi-ultra")
					w.Header().Set("X-Agy-Pi-Account", acc.ID)
					writePiUltraError(w, r.URL.Path, status, errType, safeMsg, noRetry)
					return
				}
				evCopy := ev
				firstEv = &evCopy
				worker = acquiredWorker
				turn = startedTurn
				accountID = acc.ID
				resolvedProxy = proxyURL
				releaseAccount = release
				defer releaseAccount()
				break attemptLoop
			}
		}
	}

	w.Header().Set("X-Agy-Channel", "pi-ultra")
	w.Header().Set("X-Agy-Pi-Account", accountID)

	// Consume turn events and render response in caller's protocol.
	gs.renderPiUltraTurn(w, r, reqID, req, worker, accountID, resolvedProxy, turn, firstEv, emitInitialKeepalive)
}

func shouldPiPreStreamFailover(status int, errType string) bool {
	if status == http.StatusTooManyRequests {
		return true
	}
	// Never cascade tos_or_eligibility_error onto healthy peer accounts (anti-collateral-ban invariant).
	return errType == "location_not_supported" ||
		errType == "proxy_error" ||
		errType == "authentication_error"
}

func shouldClearPiSessionStickyOnErr(status int, errType string, hasEstablishedHistory bool) bool {
	if shouldPiPreStreamFailover(status, errType) {
		return true
	}
	return errType == "overloaded_error" && !hasEstablishedHistory
}

func handlePiUltraTurnError(mgr *PiUltraManager, pool *PiUltraWorkerPool, req *piNormalizedRequest, worker *PiUltraWorker, accountID string, status int, errType string) {
	if mgr == nil || req == nil {
		return
	}
	hasEstablishedHistory := len(req.PiMessages) > 2 || len(req.TrailingToolResults) > 0
	if shouldClearPiSessionStickyOnErr(status, errType, hasEstablishedHistory) {
		mgr.ClearStickyKey(req.CallerScope, req.SessionKey)
	}
	if errType == "transient_upstream_error" {
		if pool == nil {
			mgr.mu.RLock()
			pool = mgr.pool
			mgr.mu.RUnlock()
		}
		if pool != nil && worker != nil {
			pool.EvictWorker(worker, "malformed_response")
		}
		if streak, rotated := mgr.RecordSessionMalformed(req.CallerScope, req.SessionKey, accountID); rotated {
			workerID := ""
			if worker != nil {
				workerID = worker.id
			}
			LogEvent("PIU_MALFORMED_ROTATE", fmt.Sprintf("Rotating pi-ultra session %s off %s after %d consecutive malformed responses", req.SessionKey, accountID, streak), map[string]any{
				"accountId":  accountID,
				"workerId":   workerID,
				"sessionKey": req.SessionKey,
				"model":      req.Selection.Spec.UpstreamModel,
				"streak":     streak,
			})
		}
	}
}

func stampPiWorkerClientMeta(worker *PiUltraWorker, req *piNormalizedRequest) {
	if worker == nil || req == nil {
		return
	}
	worker.mu.Lock()
	if req.ClientID != "" {
		worker.clientID = req.ClientID
	}
	if req.ClientLabel != "" {
		worker.clientLabel = req.ClientLabel
	}
	if req.Protocol != "" {
		worker.protocol = req.Protocol
	}
	worker.mu.Unlock()
}

func recordPiUltraTurn(reqID int64, req *piNormalizedRequest, worker *PiUltraWorker, accountID string, firstStepStartAt, firstTokAt time.Time, usage piUsageSummary, stopReason string, toolCalls int, httpStatus int, isErr bool, errSummary string) {
	now := time.Now()
	startedAt := req.StartedAt
	if startedAt.IsZero() {
		startedAt = now
	}
	durMs := now.Sub(startedAt).Milliseconds()
	if durMs < 0 {
		durMs = 0
	}
	firstStepStartMs := int64(0)
	if !firstStepStartAt.IsZero() {
		firstStepStartMs = firstStepStartAt.Sub(startedAt).Milliseconds()
		if firstStepStartMs < 0 {
			firstStepStartMs = 0
		}
	}
	ttftMs := int64(0)
	if !firstTokAt.IsZero() {
		ttftMs = firstTokAt.Sub(startedAt).Milliseconds()
		if ttftMs < 0 {
			ttftMs = 0
		}
	} else if !isErr {
		ttftMs = durMs
	}
	if errSummary != "" {
		errSummary = truncateRunes(errSummary, 220)
	}
	sessKey := req.SessionKey
	workerID := ""
	turnIdx := 0
	totPrompt := usage.Input + usage.CacheRead
	if worker != nil {
		worker.mu.Lock()
		workerID = worker.id
		if sessKey == "" {
			if worker.sessionKey != "" {
				sessKey = worker.sessionKey
			} else {
				sessKey = worker.id
			}
		}
		if req.ClientID != "" {
			worker.clientID = req.ClientID
		}
		if req.ClientLabel != "" {
			worker.clientLabel = req.ClientLabel
		}
		if req.Protocol != "" {
			worker.protocol = req.Protocol
		}
		if !isErr {
			worker.turnsCount++
			turnIdx = worker.turnsCount
			if totPrompt > 0 {
				worker.lastContextTokens = totPrompt
				worker.lastHitRate = float64(usage.CacheRead) / float64(totPrompt) * 100.0
				worker.hasLastHitRate = true
			}
		} else {
			turnIdx = worker.turnsCount
		}
		worker.mu.Unlock()
	}
	if sessKey != "" {
		sessKey = truncateRunes(sessKey, 256)
	}
	cacheMiss := ""
	if !isErr && totPrompt > 0 && usage.CacheRead == 0 {
		if turnIdx <= 1 && req.MessageCount <= 1 && len(req.TrailingToolResults) == 0 {
			cacheMiss = "cold_start"
		} else if usage.Input >= 1024 {
			cacheMiss = "zero"
		} else {
			cacheMiss = "cold_start"
		}
	}
	mode := "fresh"
	if req.ResumedParkedTool {
		mode = "parked_resume"
	} else if req.UsedInjectMessages {
		mode = "inject_history"
	} else if req.UsedResetSession {
		mode = "reset_new"
	} else if turnIdx > 1 {
		mode = "warm_reuse"
	}
	rec := PiUltraTurnRecord{
		ID:               fmt.Sprintf("piu_%d_%s", reqID, randomHex(3)),
		TsMs:             now.UnixMilli(),
		TsISO:            now.UTC().Format(time.RFC3339),
		AccountID:        accountID,
		Protocol:         req.Protocol,
		ClientID:         req.ClientID,
		ClientLabel:      req.ClientLabel,
		SessionKey:       sessKey,
		WorkerID:         workerID,
		TurnIndex:        turnIdx,
		CacheMiss:        cacheMiss,
		ModelID:          req.Selection.Spec.ID,
		UpstreamModel:    req.Selection.Spec.UpstreamModel,
		ThinkingLevel:    req.Selection.ThinkingLevel,
		InputTokens:      usage.Input,
		CacheReadTokens:  usage.CacheRead,
		OutputTokens:     usage.Output,
		ReasoningTokens:  usage.Reasoning,
		TotalTokens:      usage.TotalTokens,
		SpawnMs:          req.SpawnMs,
		FirstStepStartMs: firstStepStartMs,
		TTFTMs:           ttftMs,
		DurationMs:       durMs,
		StopReason:       stopReason,
		HTTPStatus:       httpStatus,
		IsError:          isErr,
		ErrorSummary:     errSummary,
		Stream:           req.Stream,
		ToolCallCount:    toolCalls,
		FailoverCount:    req.FailoverCount,
	}
	GlobalPiUltraManager.RecordTurn(rec)
	if isErr {
		LogEvent("PIU_TURN_ERR", fmt.Sprintf("REQ #%d pi-ultra failed (%d %s %s)", reqID, httpStatus, stopReason, req.Selection.Spec.UpstreamModel), map[string]any{
			"reqId":            reqID,
			"accountId":        accountID,
			"model":            req.Selection.Spec.UpstreamModel,
			"thinking":         req.Selection.ThinkingLevel,
			"protocol":         req.Protocol,
			"client":           req.ClientLabel,
			"sessionKey":       sessKey,
			"workerId":         workerID,
			"mode":             mode,
			"stopReason":       stopReason,
			"httpStatus":       httpStatus,
			"spawnMs":          req.SpawnMs,
			"firstStepStartMs": firstStepStartMs,
			"ttftMs":           ttftMs,
			"durMs":            durMs,
			"failovers":        req.FailoverCount,
			"err":              errSummary,
		})
	} else {
		hitStr := "N/A"
		if totPrompt > 0 {
			hitStr = fmt.Sprintf("%.1f%%", float64(usage.CacheRead)/float64(totPrompt)*100.0)
		}
		LogEvent("PIU_TURN_DONE", fmt.Sprintf("REQ #%d pi-ultra %s (%s) in %dms", reqID, req.Selection.Spec.UpstreamModel, stopReason, durMs), map[string]any{
			"reqId":            reqID,
			"accountId":        accountID,
			"model":            req.Selection.Spec.UpstreamModel,
			"thinking":         req.Selection.ThinkingLevel,
			"protocol":         req.Protocol,
			"client":           req.ClientLabel,
			"sessionKey":       sessKey,
			"workerId":         workerID,
			"turn":             turnIdx,
			"mode":             mode,
			"inputTokens":      usage.Input,
			"cacheRead":        usage.CacheRead,
			"cacheHit":         hitStr,
			"cacheMiss":        cacheMiss,
			"outTokens":        usage.Output,
			"reasonTok":        usage.Reasoning,
			"spawnMs":          req.SpawnMs,
			"firstStepStartMs": firstStepStartMs,
			"ttftMs":           ttftMs,
			"durMs":            durMs,
			"toolCalls":        toolCalls,
			"failovers":        req.FailoverCount,
		})
	}
}

func (gs *GatewayServer) renderPiUltraTurn(w http.ResponseWriter, r *http.Request, reqID int64, req *piNormalizedRequest, worker *PiUltraWorker, accountID, resolvedProxy string, turn *piActiveTurn, firstEv *piStreamEvent, emitInitialKeepalive bool) {
	defer turn.CloseConsumer()
	ctx := r.Context()
	msgID := fmt.Sprintf("msg_piu_%d_%s", reqID, randomHex(4))
	servedModel := req.Selection.Spec.ID

	if !req.Stream {
		var thinkingBuf, textBuf strings.Builder
		var toolCalls []piEmittedToolCall
		var usage piUsageSummary
		var firstTokAt time.Time
		stopReason := "stop"
		completed := false

		for {
			ev, ok, canceled := nextPiStreamEvent(ctx, &firstEv, turn.ch)
			if canceled {
				stage := "before first token"
				if !firstTokAt.IsZero() {
					stage = "mid-stream"
				}
				reason := "context canceled"
				if ctx.Err() != nil {
					reason = ctx.Err().Error()
				}
				recordPiUltraTurn(reqID, req, worker, accountID, turn.FirstStepStartAt(), firstTokAt, usage, "client_canceled", 0, 499, true, fmt.Sprintf("client canceled %s (%s)", stage, reason))
				evictOrAbortPiWorkerOnCancel(nil, req, worker, turn, firstTokAt)
				return
			}
			if !ok {
				if ctx.Err() != nil {
					stage := "before first token"
					if !firstTokAt.IsZero() {
						stage = "mid-stream"
					}
					recordPiUltraTurn(reqID, req, worker, accountID, turn.FirstStepStartAt(), firstTokAt, usage, "client_canceled", 0, 499, true, fmt.Sprintf("client canceled %s (%s)", stage, ctx.Err().Error()))
					evictOrAbortPiWorkerOnCancel(nil, req, worker, turn, firstTokAt)
					return
				}
				goto doneNonStream
			}
			switch ev.Kind {
			case "thinking_delta":
				if firstTokAt.IsZero() {
					firstTokAt = time.Now()
				}
				thinkingBuf.WriteString(ev.Delta)
			case "text_delta":
				if firstTokAt.IsZero() {
					firstTokAt = time.Now()
				}
				textBuf.WriteString(ev.Delta)
			case "toolcall_start":
				if firstTokAt.IsZero() {
					firstTokAt = time.Now()
				}
			case "turn_done":
				stopReason = ev.StopReason
				toolCalls = ev.ToolCalls
				usage = ev.Usage
				completed = true
				goto doneNonStream
			case "error":
				status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, ev.ErrorMsg)
				handlePiUltraTurnError(GlobalPiUltraManager, nil, req, worker, accountID, status, errType)
				recordPiUltraTurn(reqID, req, worker, accountID, turn.FirstStepStartAt(), firstTokAt, usage, "error", 0, status, true, safeMsg)
				writePiUltraError(w, r.URL.Path, status, errType, safeMsg, noRetry)
				return
			}
		}
	doneNonStream:
		if !completed {
			evictBrokenStreamWorker(worker, "stream_closed_incomplete")
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, "pi worker stream closed before completion")
			recordPiUltraTurn(reqID, req, worker, accountID, turn.FirstStepStartAt(), firstTokAt, usage, "error", 0, status, true, safeMsg)
			writePiUltraError(w, r.URL.Path, status, errType, safeMsg, noRetry)
			return
		}
		GlobalPiUltraManager.ClearSessionMalformed(req.CallerScope, req.SessionKey)
		GlobalPiUltraManager.RecordSuccess(accountID, usage.Input, usage.Output, usage.CacheRead, usage.Reasoning)
		recordPiUltraTurn(reqID, req, worker, accountID, turn.FirstStepStartAt(), firstTokAt, usage, stopReason, len(toolCalls), http.StatusOK, false, "")
		updateWorkerHistoryAnchor(worker, req, thinkingBuf.String(), textBuf.String(), toolCalls)
		writePiUltraNonStreamingResponse(w, req.Protocol, msgID, servedModel, thinkingBuf.String(), textBuf.String(), toolCalls, stopReason, usage)
		return
	}

	// Streaming SSE mode: defer sending 200 headers until first non-error event OR keepalive
	// threshold so fast pre-stream errors return proper HTTP status, while long-thinking turns
	// keep client/proxy connections alive without skewing real firstTokAt TTFT telemetry.
	flusher, _ := w.(http.Flusher)
	headersSent := false
	var firstTokAt time.Time
	ensureHeaders := func() {
		if headersSent {
			return
		}
		headersSent = true
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
	}
	markFirstToken := func() {
		ensureHeaders()
		if firstTokAt.IsZero() {
			firstTokAt = time.Now()
		}
	}
	sendCommentHeartbeat := func() {
		ensureHeaders()
		_, _ = io.WriteString(w, ": ping\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}
	sseCtrl := piSSEStreamControl{
		markFirstToken:       markFirstToken,
		headersCommitted:     func() bool { return headersSent },
		sendCommentHeartbeat: sendCommentHeartbeat,
	}
	if emitInitialKeepalive {
		sendCommentHeartbeat()
	}
	onDone := func(usage piUsageSummary, stopReason string, toolCount int) {
		GlobalPiUltraManager.ClearSessionMalformed(req.CallerScope, req.SessionKey)
		recordPiUltraTurn(reqID, req, worker, accountID, turn.FirstStepStartAt(), firstTokAt, usage, stopReason, toolCount, http.StatusOK, false, "")
	}
	onErr := func(status int, safeMsg string) {
		recordPiUltraTurn(reqID, req, worker, accountID, turn.FirstStepStartAt(), firstTokAt, piUsageSummary{}, "error", 0, status, true, safeMsg)
	}
	onCancel := func() {
		stage := "before first token"
		if !firstTokAt.IsZero() || (turn != nil && turn.HasEmittedOutput()) {
			stage = "mid-stream"
		}
		reason := "context canceled"
		if ctx.Err() != nil {
			reason = ctx.Err().Error()
		}
		recordPiUltraTurn(reqID, req, worker, accountID, turn.FirstStepStartAt(), firstTokAt, piUsageSummary{}, "client_canceled", 0, 499, true, fmt.Sprintf("client canceled %s (%s)", stage, reason))
		evictOrAbortPiWorkerOnCancel(nil, req, worker, turn, firstTokAt)
	}

	switch req.Protocol {
	case "anthropic":
		streamAnthropicPiTurn(w, flusher, ctx, sseCtrl, onDone, onErr, onCancel, msgID, servedModel, req, worker, accountID, resolvedProxy, turn, firstEv)
	case "openai_chat":
		streamOpenAIChatPiTurn(w, flusher, ctx, sseCtrl, onDone, onErr, onCancel, msgID, servedModel, req, worker, accountID, resolvedProxy, turn, firstEv)
	case "openai_responses":
		streamOpenAIResponsesPiTurn(w, flusher, ctx, sseCtrl, onDone, onErr, onCancel, msgID, servedModel, req, worker, accountID, resolvedProxy, turn, firstEv)
	case "gemini":
		streamGeminiPiTurn(w, flusher, ctx, sseCtrl, onDone, onErr, onCancel, servedModel, req, worker, accountID, resolvedProxy, turn, firstEv)
	}
}

func updateWorkerHistoryAnchor(worker *PiUltraWorker, req *piNormalizedRequest, assistantThinking, assistantText string, toolCalls []piEmittedToolCall) {
	if worker == nil || len(toolCalls) > 0 {
		return
	}
	makeAnchorHash := func(blocks []map[string]any) (string, int) {
		all := make([]map[string]any, 0, len(req.PiMessages)+1)
		all = append(all, req.PiMessages...)
		all = append(all, map[string]any{
			"role":       "assistant",
			"content":    blocks,
			"api":        "google-interactions",
			"provider":   PiUltraProviderID,
			"model":      req.Selection.Spec.UpstreamModel,
			"stopReason": "stop",
			"usage":      map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0, "cost": map[string]any{"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0}},
			"timestamp":  int64(0),
		})
		return hashPiMessages(all), len(all)
	}

	blocksTextOnly := make([]map[string]any, 0, 1)
	if strings.TrimSpace(assistantText) != "" {
		blocksTextOnly = append(blocksTextOnly, map[string]any{"type": "text", "text": assistantText})
	}
	h1, msgCount := makeAnchorHash(blocksTextOnly)
	hashes := []string{h1}

	// Clients like @earendil-works/pi-ai (Anthropic adapter) serialize unsigned thinking
	// blocks as a leading `text` block on replay. Recording both `[text]` and `[thinking, text]`
	// anchors preserves warm_reuse without triggering unnecessary new_session + inject_history.
	if strings.TrimSpace(assistantThinking) != "" {
		blocksWithThinking := make([]map[string]any, 0, 2)
		blocksWithThinking = append(blocksWithThinking, map[string]any{"type": "text", "text": assistantThinking})
		if strings.TrimSpace(assistantText) != "" {
			blocksWithThinking = append(blocksWithThinking, map[string]any{"type": "text", "text": assistantText})
		}
		if h2, _ := makeAnchorHash(blocksWithThinking); h2 != "" && h2 != h1 {
			hashes = append(hashes, h2)
		}
	}

	worker.mu.Lock()
	worker.lastHistoryHashes = hashes
	worker.lastMsgCount = msgCount
	worker.mu.Unlock()
}

func mapPiStopToAnthropic(stop string) string {
	switch stop {
	case "toolUse":
		return "tool_use"
	case "length":
		return "max_tokens"
	default:
		return "end_turn"
	}
}

func mapPiStopToOpenAI(stop string) string {
	switch stop {
	case "toolUse":
		return "tool_calls"
	case "length":
		return "length"
	default:
		return "stop"
	}
}

func writeSSEEvent(w http.ResponseWriter, flusher http.Flusher, eventName string, payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	if eventName != "" {
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventName, string(b))
	} else {
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
	}
	if flusher != nil {
		flusher.Flush()
	}
}

func streamAnthropicPiTurn(w http.ResponseWriter, flusher http.Flusher, ctx context.Context, sseCtrl piSSEStreamControl, onDone func(piUsageSummary, string, int), onErr func(int, string), onCancel func(), msgID, servedModel string, req *piNormalizedRequest, worker *PiUltraWorker, accountID, resolvedProxy string, turn *piActiveTurn, firstEv *piStreamEvent) {
	started := false
	openBlockType := "" // "" | "thinking" | "text" | "tool_use"
	nextBlockIdx := 0
	currentBlockIdx := -1
	var thinkAccum strings.Builder
	var textAccum strings.Builder
	emittedToolIDs := make(map[string]bool)
	toolHadDelta := make(map[string]bool)
	currentToolID := ""

	ensureStart := func() {
		if started {
			return
		}
		started = true
		sseCtrl.markFirstToken()
		writeSSEEvent(w, flusher, "message_start", map[string]any{
			"type": "message_start",
			"message": map[string]any{
				"id":            msgID,
				"type":          "message",
				"role":          "assistant",
				"content":       []any{},
				"model":         servedModel,
				"stop_reason":   nil,
				"stop_sequence": nil,
				"usage": map[string]any{
					"input_tokens":  0,
					"output_tokens": 0,
				},
			},
		})
	}
	onHeartbeat := func() {
		if started {
			writeSSEEvent(w, flusher, "ping", map[string]any{"type": "ping"})
		} else {
			sseCtrl.sendCommentHeartbeat()
		}
	}
	closeOpenBlock := func() {
		if openBlockType != "" && currentBlockIdx >= 0 {
			writeSSEEvent(w, flusher, "content_block_stop", map[string]any{
				"type":  "content_block_stop",
				"index": currentBlockIdx,
			})
			openBlockType = ""
			currentBlockIdx = -1
			currentToolID = ""
		}
	}

	for {
		ev, ok, canceled := nextPiStreamEventWithHeartbeat(ctx, &firstEv, turn.ch, piSSEHeartbeatInterval, onHeartbeat)
		if canceled {
			onCancel()
			return
		}
		if !ok {
			if ctx.Err() != nil {
				onCancel()
				return
			}
			evictBrokenStreamWorker(worker, "stream_closed_incomplete")
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, "pi worker stream closed before completion")
			onErr(status, safeMsg)
			if !sseCtrl.headersCommitted() {
				writePiUltraError(w, "/v1/messages", status, errType, safeMsg, noRetry)
				return
			}
			closeOpenBlock()
			writeSSEEvent(w, flusher, "error", map[string]any{
				"type":  "error",
				"error": map[string]any{"type": errType, "message": safeMsg},
			})
			return
		}
		switch ev.Kind {
		case "thinking_delta":
			ensureStart()
			thinkAccum.WriteString(ev.Delta)
			if openBlockType != "thinking" {
				closeOpenBlock()
				currentBlockIdx = nextBlockIdx
				nextBlockIdx++
				openBlockType = "thinking"
				writeSSEEvent(w, flusher, "content_block_start", map[string]any{
					"type":          "content_block_start",
					"index":         currentBlockIdx,
					"content_block": map[string]any{"type": "thinking", "thinking": ""},
				})
			}
			writeSSEEvent(w, flusher, "content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": currentBlockIdx,
				"delta": map[string]any{"type": "thinking_delta", "thinking": ev.Delta},
			})

		case "text_delta":
			ensureStart()
			textAccum.WriteString(ev.Delta)
			if openBlockType != "text" {
				closeOpenBlock()
				currentBlockIdx = nextBlockIdx
				nextBlockIdx++
				openBlockType = "text"
				writeSSEEvent(w, flusher, "content_block_start", map[string]any{
					"type":          "content_block_start",
					"index":         currentBlockIdx,
					"content_block": map[string]any{"type": "text", "text": ""},
				})
			}
			writeSSEEvent(w, flusher, "content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": currentBlockIdx,
				"delta": map[string]any{"type": "text_delta", "text": ev.Delta},
			})

		case "toolcall_start":
			ensureStart()
			closeOpenBlock()
			currentBlockIdx = nextBlockIdx
			nextBlockIdx++
			openBlockType = "tool_use"
			currentToolID = ev.ToolCallID
			emittedToolIDs[ev.ToolCallID] = true
			writeSSEEvent(w, flusher, "content_block_start", map[string]any{
				"type":  "content_block_start",
				"index": currentBlockIdx,
				"content_block": map[string]any{
					"type":  "tool_use",
					"id":    ev.ToolCallID,
					"name":  ev.ToolName,
					"input": map[string]any{},
				},
			})

		case "toolcall_delta":
			if openBlockType == "tool_use" && currentBlockIdx >= 0 && ev.Delta != "" {
				toolHadDelta[currentToolID] = true
				writeSSEEvent(w, flusher, "content_block_delta", map[string]any{
					"type":  "content_block_delta",
					"index": currentBlockIdx,
					"delta": map[string]any{"type": "input_json_delta", "partial_json": ev.Delta},
				})
			}

		case "toolcall_end":
			if openBlockType == "tool_use" && currentBlockIdx >= 0 {
				if !toolHadDelta[currentToolID] && ev.ToolCall != nil {
					argsJSON, _ := json.Marshal(ev.ToolCall.Arguments)
					writeSSEEvent(w, flusher, "content_block_delta", map[string]any{
						"type":  "content_block_delta",
						"index": currentBlockIdx,
						"delta": map[string]any{"type": "input_json_delta", "partial_json": string(argsJSON)},
					})
				}
				closeOpenBlock()
			}

		case "turn_done":
			ensureStart()
			closeOpenBlock()
			for _, tc := range ev.ToolCalls {
				if emittedToolIDs[tc.ID] {
					continue
				}
				idx := nextBlockIdx
				nextBlockIdx++
				writeSSEEvent(w, flusher, "content_block_start", map[string]any{
					"type":  "content_block_start",
					"index": idx,
					"content_block": map[string]any{
						"type":  "tool_use",
						"id":    tc.ID,
						"name":  tc.Name,
						"input": map[string]any{},
					},
				})
				argsJSON, _ := json.Marshal(tc.Arguments)
				writeSSEEvent(w, flusher, "content_block_delta", map[string]any{
					"type":  "content_block_delta",
					"index": idx,
					"delta": map[string]any{"type": "input_json_delta", "partial_json": string(argsJSON)},
				})
				writeSSEEvent(w, flusher, "content_block_stop", map[string]any{
					"type":  "content_block_stop",
					"index": idx,
				})
			}
			GlobalPiUltraManager.RecordSuccess(accountID, ev.Usage.Input, ev.Usage.Output, ev.Usage.CacheRead, ev.Usage.Reasoning)
			onDone(ev.Usage, ev.StopReason, len(ev.ToolCalls))
			updateWorkerHistoryAnchor(worker, req, thinkAccum.String(), textAccum.String(), ev.ToolCalls)
			writeSSEEvent(w, flusher, "message_delta", map[string]any{
				"type": "message_delta",
				"delta": map[string]any{
					"stop_reason":   mapPiStopToAnthropic(ev.StopReason),
					"stop_sequence": nil,
				},
				"usage": map[string]any{
					"input_tokens":            ev.Usage.Input,
					"output_tokens":           ev.Usage.Output,
					"cache_read_input_tokens": ev.Usage.CacheRead,
				},
			})
			writeSSEEvent(w, flusher, "message_stop", map[string]any{"type": "message_stop"})
			return

		case "error":
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, ev.ErrorMsg)
			handlePiUltraTurnError(GlobalPiUltraManager, nil, req, worker, accountID, status, errType)
			onErr(status, safeMsg)
			if !sseCtrl.headersCommitted() {
				writePiUltraError(w, "/v1/messages", status, errType, safeMsg, noRetry)
				return
			}
			closeOpenBlock()
			writeSSEEvent(w, flusher, "error", map[string]any{
				"type":  "error",
				"error": map[string]any{"type": errType, "message": safeMsg},
			})
			return
		}
	}
}

func streamOpenAIChatPiTurn(w http.ResponseWriter, flusher http.Flusher, ctx context.Context, sseCtrl piSSEStreamControl, onDone func(piUsageSummary, string, int), onErr func(int, string), onCancel func(), msgID, servedModel string, req *piNormalizedRequest, worker *PiUltraWorker, accountID, resolvedProxy string, turn *piActiveTurn, firstEv *piStreamEvent) {
	started := false
	created := time.Now().Unix()
	var thinkAccum strings.Builder
	var textAccum strings.Builder
	toolIdx := -1
	toolIdxByID := make(map[string]int)
	toolHadDelta := make(map[string]bool)
	currentToolID := ""

	ensureStart := func() {
		if started {
			return
		}
		started = true
		sseCtrl.markFirstToken()
	}

	for {
		ev, ok, canceled := nextPiStreamEventWithHeartbeat(ctx, &firstEv, turn.ch, piSSEHeartbeatInterval, sseCtrl.sendCommentHeartbeat)
		if canceled {
			onCancel()
			return
		}
		if !ok {
			if ctx.Err() != nil {
				onCancel()
				return
			}
			evictBrokenStreamWorker(worker, "stream_closed_incomplete")
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, "pi worker stream closed before completion")
			onErr(status, safeMsg)
			if !sseCtrl.headersCommitted() {
				writePiUltraError(w, "/v1/chat/completions", status, errType, safeMsg, noRetry)
				return
			}
			writeSSEEvent(w, flusher, "", map[string]any{"error": map[string]any{"type": errType, "message": safeMsg}})
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		switch ev.Kind {
		case "thinking_delta":
			ensureStart()
			thinkAccum.WriteString(ev.Delta)
			writeSSEEvent(w, flusher, "", map[string]any{
				"id": msgID, "object": "chat.completion.chunk", "created": created, "model": servedModel,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{"role": "assistant", "reasoning_content": ev.Delta}, "finish_reason": nil}},
			})
		case "text_delta":
			ensureStart()
			textAccum.WriteString(ev.Delta)
			writeSSEEvent(w, flusher, "", map[string]any{
				"id": msgID, "object": "chat.completion.chunk", "created": created, "model": servedModel,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{"role": "assistant", "content": ev.Delta}, "finish_reason": nil}},
			})
		case "toolcall_start":
			ensureStart()
			toolIdx++
			toolIdxByID[ev.ToolCallID] = toolIdx
			currentToolID = ev.ToolCallID
			writeSSEEvent(w, flusher, "", map[string]any{
				"id": msgID, "object": "chat.completion.chunk", "created": created, "model": servedModel,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{
					"role": "assistant",
					"tool_calls": []map[string]any{{
						"index": toolIdx, "id": ev.ToolCallID, "type": "function",
						"function": map[string]any{"name": ev.ToolName, "arguments": ""},
					}},
				}, "finish_reason": nil}},
			})
		case "toolcall_delta":
			if currentToolID != "" && ev.Delta != "" {
				toolHadDelta[currentToolID] = true
				writeSSEEvent(w, flusher, "", map[string]any{
					"id": msgID, "object": "chat.completion.chunk", "created": created, "model": servedModel,
					"choices": []map[string]any{{"index": 0, "delta": map[string]any{
						"tool_calls": []map[string]any{{
							"index":    toolIdxByID[currentToolID],
							"function": map[string]any{"arguments": ev.Delta},
						}},
					}, "finish_reason": nil}},
				})
			}
		case "toolcall_end":
			if ev.ToolCall != nil && !toolHadDelta[ev.ToolCall.ID] {
				if idx, ok := toolIdxByID[ev.ToolCall.ID]; ok {
					argsJSON, _ := json.Marshal(ev.ToolCall.Arguments)
					writeSSEEvent(w, flusher, "", map[string]any{
						"id": msgID, "object": "chat.completion.chunk", "created": created, "model": servedModel,
						"choices": []map[string]any{{"index": 0, "delta": map[string]any{
							"tool_calls": []map[string]any{{
								"index": idx, "function": map[string]any{"arguments": string(argsJSON)},
							}},
						}, "finish_reason": nil}},
					})
				}
			}
		case "turn_done":
			ensureStart()
			for _, tc := range ev.ToolCalls {
				if _, seen := toolIdxByID[tc.ID]; seen {
					continue
				}
				toolIdx++
				argsJSON, _ := json.Marshal(tc.Arguments)
				writeSSEEvent(w, flusher, "", map[string]any{
					"id": msgID, "object": "chat.completion.chunk", "created": created, "model": servedModel,
					"choices": []map[string]any{{"index": 0, "delta": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{{
							"index": toolIdx, "id": tc.ID, "type": "function",
							"function": map[string]any{"name": tc.Name, "arguments": string(argsJSON)},
						}},
					}, "finish_reason": nil}},
				})
			}
			GlobalPiUltraManager.RecordSuccess(accountID, ev.Usage.Input, ev.Usage.Output, ev.Usage.CacheRead, ev.Usage.Reasoning)
			onDone(ev.Usage, ev.StopReason, len(ev.ToolCalls))
			updateWorkerHistoryAnchor(worker, req, thinkAccum.String(), textAccum.String(), ev.ToolCalls)
			writeSSEEvent(w, flusher, "", map[string]any{
				"id": msgID, "object": "chat.completion.chunk", "created": created, "model": servedModel,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{}, "finish_reason": mapPiStopToOpenAI(ev.StopReason)}},
				"usage": map[string]any{
					"prompt_tokens":     ev.Usage.Input + ev.Usage.CacheRead,
					"completion_tokens": ev.Usage.Output,
					"total_tokens":      ev.Usage.TotalTokens,
					"prompt_tokens_details": map[string]any{
						"cached_tokens": ev.Usage.CacheRead,
					},
				},
			})
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		case "error":
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, ev.ErrorMsg)
			handlePiUltraTurnError(GlobalPiUltraManager, nil, req, worker, accountID, status, errType)
			onErr(status, safeMsg)
			if !sseCtrl.headersCommitted() {
				writePiUltraError(w, "/v1/chat/completions", status, errType, safeMsg, noRetry)
				return
			}
			writeSSEEvent(w, flusher, "", map[string]any{"error": map[string]any{"type": errType, "message": safeMsg}})
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
	}
}

func streamOpenAIResponsesPiTurn(w http.ResponseWriter, flusher http.Flusher, ctx context.Context, sseCtrl piSSEStreamControl, onDone func(piUsageSummary, string, int), onErr func(int, string), onCancel func(), msgID, servedModel string, req *piNormalizedRequest, worker *PiUltraWorker, accountID, resolvedProxy string, turn *piActiveTurn, firstEv *piStreamEvent) {
	started := false
	respID := "resp_" + msgID
	createdAt := time.Now().Unix()
	seqNum := 0
	nextOutIdx := 0
	outItems := make([]any, 0, 4)

	var totalThinkAccum strings.Builder
	var totalTextAccum strings.Builder

	rsOpen := false
	rsClosed := false
	rsOutIdx := -1
	outRsID := "rs_" + randomHex(8)
	var thinkAccum strings.Builder

	msgOpen := false
	msgClosed := false
	msgOutIdx := -1
	outMsgID := "msg_" + randomHex(8)
	var msgTextAccum strings.Builder

	type respToolSlot struct {
		itemID   string
		callID   string
		name     string
		outIdx   int
		argsBuf  strings.Builder
		hadDelta bool
		closed   bool
	}
	toolSlots := make(map[string]*respToolSlot)
	toolSlotOrder := make([]*respToolSlot, 0)
	currentToolID := ""

	sendEv := func(evType string, payload map[string]any) {
		payload["type"] = evType
		payload["sequence_number"] = seqNum
		seqNum++
		writeSSEEvent(w, flusher, evType, payload)
	}
	buildRespObj := func(status string, output []any, usage map[string]any) map[string]any {
		obj := map[string]any{
			"id":         respID,
			"object":     "response",
			"created_at": createdAt,
			"status":     status,
			"model":      servedModel,
			"output":     output,
		}
		if usage != nil {
			obj["usage"] = usage
		}
		return obj
	}
	emitRespLifecycleStart := func() {
		if started {
			return
		}
		started = true
		sendEv("response.created", map[string]any{
			"response": buildRespObj("in_progress", []any{}, nil),
		})
		sendEv("response.in_progress", map[string]any{
			"response": buildRespObj("in_progress", []any{}, nil),
		})
	}
	ensureStart := func() {
		if started {
			return
		}
		sseCtrl.markFirstToken()
		emitRespLifecycleStart()
	}
	closeReasoningIfOpen := func() {
		if !rsOpen || rsClosed {
			return
		}
		rsClosed = true
		fullThk := thinkAccum.String()
		sumPart := map[string]any{"type": "summary_text", "text": fullThk}
		rsItem := map[string]any{
			"type":    "reasoning",
			"id":      outRsID,
			"status":  "completed",
			"summary": []any{sumPart},
		}
		sendEv("response.reasoning_summary_text.done", map[string]any{
			"item_id":       outRsID,
			"output_index":  rsOutIdx,
			"summary_index": 0,
			"text":          fullThk,
		})
		sendEv("response.reasoning_summary_part.done", map[string]any{
			"item_id":       outRsID,
			"output_index":  rsOutIdx,
			"summary_index": 0,
			"part":          sumPart,
		})
		sendEv("response.output_item.done", map[string]any{
			"output_index": rsOutIdx,
			"item":         rsItem,
		})
		outItems = append(outItems, rsItem)
	}
	closeMessageIfOpen := func(isTruncated bool) {
		if !msgOpen || msgClosed {
			return
		}
		msgClosed = true
		fullTxt := msgTextAccum.String()
		itemStatus := "completed"
		if isTruncated {
			itemStatus = "incomplete"
		}
		part := map[string]any{"type": "output_text", "text": fullTxt, "annotations": []any{}}
		msgItem := map[string]any{
			"type":    "message",
			"id":      outMsgID,
			"status":  itemStatus,
			"role":    "assistant",
			"content": []any{part},
		}
		sendEv("response.output_text.done", map[string]any{
			"item_id":       outMsgID,
			"output_index":  msgOutIdx,
			"content_index": 0,
			"text":          fullTxt,
			"logprobs":      []any{},
		})
		sendEv("response.content_part.done", map[string]any{
			"item_id":       outMsgID,
			"output_index":  msgOutIdx,
			"content_index": 0,
			"part":          part,
		})
		sendEv("response.output_item.done", map[string]any{
			"output_index": msgOutIdx,
			"item":         msgItem,
		})
		outItems = append(outItems, msgItem)
	}
	finalizeToolSlot := func(slot *respToolSlot, tc *piEmittedToolCall) {
		if slot == nil || slot.closed {
			return
		}
		slot.closed = true
		var argsStr string
		if tc != nil {
			b, _ := json.Marshal(tc.Arguments)
			argsStr = string(b)
		} else {
			argsStr = slot.argsBuf.String()
		}
		if strings.TrimSpace(argsStr) == "" || argsStr == "null" {
			argsStr = "{}"
		}
		if !slot.hadDelta {
			sendEv("response.function_call_arguments.delta", map[string]any{
				"item_id":      slot.itemID,
				"output_index": slot.outIdx,
				"delta":        argsStr,
			})
		}
		sendEv("response.function_call_arguments.done", map[string]any{
			"item_id":      slot.itemID,
			"output_index": slot.outIdx,
			"arguments":    argsStr,
		})
		fcItem := map[string]any{
			"type":      "function_call",
			"id":        slot.itemID,
			"call_id":   slot.callID,
			"name":      slot.name,
			"arguments": argsStr,
			"status":    "completed",
		}
		sendEv("response.output_item.done", map[string]any{
			"output_index": slot.outIdx,
			"item":         fcItem,
		})
		outItems = append(outItems, fcItem)
	}

	for {
		ev, ok, canceled := nextPiStreamEventWithHeartbeat(ctx, &firstEv, turn.ch, piSSEHeartbeatInterval, sseCtrl.sendCommentHeartbeat)
		if canceled {
			onCancel()
			return
		}
		if !ok {
			if ctx.Err() != nil {
				onCancel()
				return
			}
			evictBrokenStreamWorker(worker, "stream_closed_incomplete")
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, "pi worker stream closed before completion")
			onErr(status, safeMsg)
			if !sseCtrl.headersCommitted() {
				writePiUltraError(w, "/v1/responses", status, errType, safeMsg, noRetry)
				return
			}
			emitRespLifecycleStart()
			failedObj := buildRespObj("failed", outItems, nil)
			failedObj["error"] = map[string]any{"code": errType, "message": safeMsg}
			sendEv("response.failed", map[string]any{"response": failedObj})
			return
		}
		switch ev.Kind {
		case "thinking_delta":
			if ev.Delta == "" {
				continue
			}
			ensureStart()
			if msgOpen && !msgClosed {
				closeMessageIfOpen(false)
			}
			if rsClosed {
				rsOpen = false
				rsClosed = false
				outRsID = "rs_" + randomHex(8)
				thinkAccum.Reset()
			}
			if !rsOpen {
				rsOpen = true
				rsOutIdx = nextOutIdx
				nextOutIdx++
				sendEv("response.output_item.added", map[string]any{
					"output_index": rsOutIdx,
					"item":         map[string]any{"type": "reasoning", "id": outRsID, "status": "in_progress", "summary": []any{}},
				})
				sendEv("response.reasoning_summary_part.added", map[string]any{
					"item_id":       outRsID,
					"output_index":  rsOutIdx,
					"summary_index": 0,
					"part":          map[string]any{"type": "summary_text", "text": ""},
				})
			}
			thinkAccum.WriteString(ev.Delta)
			totalThinkAccum.WriteString(ev.Delta)
			sendEv("response.reasoning_summary_text.delta", map[string]any{
				"item_id":       outRsID,
				"output_index":  rsOutIdx,
				"summary_index": 0,
				"delta":         ev.Delta,
			})

		case "text_delta":
			if ev.Delta == "" {
				continue
			}
			ensureStart()
			closeReasoningIfOpen()
			if msgClosed {
				msgOpen = false
				msgClosed = false
				outMsgID = "msg_" + randomHex(8)
				msgTextAccum.Reset()
			}
			if !msgOpen {
				msgOpen = true
				msgOutIdx = nextOutIdx
				nextOutIdx++
				sendEv("response.output_item.added", map[string]any{
					"output_index": msgOutIdx,
					"item":         map[string]any{"type": "message", "id": outMsgID, "status": "in_progress", "role": "assistant", "content": []any{}},
				})
				sendEv("response.content_part.added", map[string]any{
					"item_id":       outMsgID,
					"output_index":  msgOutIdx,
					"content_index": 0,
					"part":          map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
				})
			}
			msgTextAccum.WriteString(ev.Delta)
			totalTextAccum.WriteString(ev.Delta)
			sendEv("response.output_text.delta", map[string]any{
				"item_id":       outMsgID,
				"output_index":  msgOutIdx,
				"content_index": 0,
				"delta":         ev.Delta,
			})

		case "toolcall_start":
			ensureStart()
			closeReasoningIfOpen()
			closeMessageIfOpen(false)
			idx := nextOutIdx
			nextOutIdx++
			itemID := "fc_" + randomHex(8)
			slot := &respToolSlot{
				itemID: itemID,
				callID: ev.ToolCallID,
				name:   ev.ToolName,
				outIdx: idx,
			}
			toolSlots[ev.ToolCallID] = slot
			toolSlotOrder = append(toolSlotOrder, slot)
			currentToolID = ev.ToolCallID
			sendEv("response.output_item.added", map[string]any{
				"output_index": idx,
				"item": map[string]any{
					"type":      "function_call",
					"id":        itemID,
					"call_id":   ev.ToolCallID,
					"name":      ev.ToolName,
					"arguments": "",
					"status":    "in_progress",
				},
			})

		case "toolcall_delta":
			if slot := toolSlots[currentToolID]; slot != nil && !slot.closed && ev.Delta != "" {
				slot.hadDelta = true
				slot.argsBuf.WriteString(ev.Delta)
				sendEv("response.function_call_arguments.delta", map[string]any{
					"item_id":      slot.itemID,
					"output_index": slot.outIdx,
					"delta":        ev.Delta,
				})
			}

		case "toolcall_end":
			var slot *respToolSlot
			if ev.ToolCall != nil {
				slot = toolSlots[ev.ToolCall.ID]
			}
			if slot == nil && currentToolID != "" {
				slot = toolSlots[currentToolID]
			}
			finalizeToolSlot(slot, ev.ToolCall)
			if slot != nil && currentToolID == slot.callID {
				currentToolID = ""
			}

		case "turn_done":
			ensureStart()
			closeReasoningIfOpen()
			isTruncated := len(ev.ToolCalls) == 0 && (ev.StopReason == "length" || ev.StopReason == "max_tokens")
			if !msgOpen && len(ev.ToolCalls) == 0 && len(toolSlotOrder) == 0 {
				msgOpen = true
				msgOutIdx = nextOutIdx
				nextOutIdx++
				sendEv("response.output_item.added", map[string]any{
					"output_index": msgOutIdx,
					"item":         map[string]any{"type": "message", "id": outMsgID, "status": "in_progress", "role": "assistant", "content": []any{}},
				})
				sendEv("response.content_part.added", map[string]any{
					"item_id":       outMsgID,
					"output_index":  msgOutIdx,
					"content_index": 0,
					"part":          map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
				})
			}
			closeMessageIfOpen(isTruncated)
			for i := range ev.ToolCalls {
				tc := &ev.ToolCalls[i]
				if slot := toolSlots[tc.ID]; slot != nil {
					finalizeToolSlot(slot, tc)
					continue
				}
				idx := nextOutIdx
				nextOutIdx++
				itemID := "fc_" + randomHex(8)
				slot := &respToolSlot{
					itemID: itemID,
					callID: tc.ID,
					name:   tc.Name,
					outIdx: idx,
				}
				toolSlots[tc.ID] = slot
				toolSlotOrder = append(toolSlotOrder, slot)
				sendEv("response.output_item.added", map[string]any{
					"output_index": idx,
					"item": map[string]any{
						"type":      "function_call",
						"id":        itemID,
						"call_id":   tc.ID,
						"name":      tc.Name,
						"arguments": "",
						"status":    "in_progress",
					},
				})
				finalizeToolSlot(slot, tc)
			}
			for _, slot := range toolSlotOrder {
				if !slot.closed {
					finalizeToolSlot(slot, nil)
				}
			}
			GlobalPiUltraManager.RecordSuccess(accountID, ev.Usage.Input, ev.Usage.Output, ev.Usage.CacheRead, ev.Usage.Reasoning)
			onDone(ev.Usage, ev.StopReason, len(ev.ToolCalls))
			updateWorkerHistoryAnchor(worker, req, totalThinkAccum.String(), totalTextAccum.String(), ev.ToolCalls)
			usageObj := map[string]any{
				"input_tokens":          ev.Usage.Input + ev.Usage.CacheRead,
				"input_tokens_details":  map[string]any{"cached_tokens": ev.Usage.CacheRead},
				"output_tokens":         ev.Usage.Output,
				"output_tokens_details": map[string]any{"reasoning_tokens": ev.Usage.Reasoning},
				"total_tokens":          ev.Usage.TotalTokens,
			}
			if isTruncated {
				incObj := buildRespObj("incomplete", outItems, usageObj)
				incObj["incomplete_details"] = map[string]any{"reason": "max_output_tokens"}
				sendEv("response.incomplete", map[string]any{"response": incObj})
			} else {
				sendEv("response.completed", map[string]any{
					"response": buildRespObj("completed", outItems, usageObj),
				})
			}
			return

		case "error":
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, ev.ErrorMsg)
			handlePiUltraTurnError(GlobalPiUltraManager, nil, req, worker, accountID, status, errType)
			onErr(status, safeMsg)
			if !sseCtrl.headersCommitted() {
				writePiUltraError(w, "/v1/responses", status, errType, safeMsg, noRetry)
				return
			}
			emitRespLifecycleStart()
			failedObj := buildRespObj("failed", outItems, nil)
			failedObj["error"] = map[string]any{"code": errType, "message": safeMsg}
			sendEv("response.failed", map[string]any{"response": failedObj})
			return
		}
	}
}

func streamGeminiPiTurn(w http.ResponseWriter, flusher http.Flusher, ctx context.Context, sseCtrl piSSEStreamControl, onDone func(piUsageSummary, string, int), onErr func(int, string), onCancel func(), servedModel string, req *piNormalizedRequest, worker *PiUltraWorker, accountID, resolvedProxy string, turn *piActiveTurn, firstEv *piStreamEvent) {
	started := false
	lastWriteAt := time.Now()
	if !sseCtrl.headersCommitted() && !req.StartedAt.IsZero() {
		lastWriteAt = req.StartedAt
	}
	var thinkAccum strings.Builder
	var textAccum strings.Builder
	ensureStart := func() {
		if !started {
			started = true
			sseCtrl.markFirstToken()
		}
	}
	onHeartbeat := func() {
		sseCtrl.sendCommentHeartbeat()
		lastWriteAt = time.Now()
	}
	for {
		ev, ok, canceled := nextPiStreamEventWithHeartbeat(ctx, &firstEv, turn.ch, piSSEHeartbeatInterval, onHeartbeat)
		if canceled {
			onCancel()
			return
		}
		if !ok {
			if ctx.Err() != nil {
				onCancel()
				return
			}
			evictBrokenStreamWorker(worker, "stream_closed_incomplete")
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, "pi worker stream closed before completion")
			onErr(status, safeMsg)
			if !sseCtrl.headersCommitted() {
				writePiUltraError(w, "/v1beta/", status, errType, safeMsg, noRetry)
				return
			}
			writeSSEEvent(w, flusher, "", map[string]any{"error": map[string]any{"code": status, "status": errType, "message": safeMsg}})
			return
		}
		switch ev.Kind {
		case "thinking_delta":
			thinkAccum.WriteString(ev.Delta)
			if piSSEHeartbeatInterval > 0 && time.Since(lastWriteAt) >= piSSEHeartbeatInterval {
				onHeartbeat()
			}
		case "toolcall_start", "toolcall_delta", "toolcall_end":
			if piSSEHeartbeatInterval > 0 && time.Since(lastWriteAt) >= piSSEHeartbeatInterval {
				onHeartbeat()
			}
		case "text_delta":
			ensureStart()
			textAccum.WriteString(ev.Delta)
			writeSSEEvent(w, flusher, "", map[string]any{
				"candidates":   []map[string]any{{"index": 0, "content": map[string]any{"role": "model", "parts": []map[string]any{{"text": ev.Delta}}}}},
				"modelVersion": servedModel,
			})
			lastWriteAt = time.Now()
		case "turn_done":
			ensureStart()
			parts := make([]map[string]any, 0, len(ev.ToolCalls))
			for _, tc := range ev.ToolCalls {
				parts = append(parts, map[string]any{
					"functionCall": map[string]any{"id": tc.ID, "name": tc.Name, "args": tc.Arguments},
				})
			}
			GlobalPiUltraManager.RecordSuccess(accountID, ev.Usage.Input, ev.Usage.Output, ev.Usage.CacheRead, ev.Usage.Reasoning)
			onDone(ev.Usage, ev.StopReason, len(ev.ToolCalls))
			updateWorkerHistoryAnchor(worker, req, thinkAccum.String(), textAccum.String(), ev.ToolCalls)
			writeSSEEvent(w, flusher, "", map[string]any{
				"candidates": []map[string]any{{"index": 0, "finishReason": "STOP", "content": map[string]any{"role": "model", "parts": parts}}},
				"usageMetadata": map[string]any{
					"promptTokenCount":        ev.Usage.Input + ev.Usage.CacheRead,
					"candidatesTokenCount":    ev.Usage.Output,
					"cachedContentTokenCount": ev.Usage.CacheRead,
					"totalTokenCount":         ev.Usage.TotalTokens,
				},
				"modelVersion": servedModel,
			})
			return
		case "error":
			status, errType, safeMsg, noRetry := GlobalPiUltraManager.RecordFailure(accountID, resolvedProxy, ev.ErrorMsg)
			handlePiUltraTurnError(GlobalPiUltraManager, nil, req, worker, accountID, status, errType)
			onErr(status, safeMsg)
			if !sseCtrl.headersCommitted() {
				writePiUltraError(w, "/v1beta/", status, errType, safeMsg, noRetry)
				return
			}
			writeSSEEvent(w, flusher, "", map[string]any{"error": map[string]any{"code": status, "status": errType, "message": safeMsg}})
			return
		}
	}
}

func buildResponsesOutputItems(text string, toolCalls []piEmittedToolCall) []map[string]any {
	items := make([]map[string]any, 0, 1+len(toolCalls))
	if text != "" {
		items = append(items, map[string]any{
			"type":   "message",
			"id":     "msg_" + randomHex(6),
			"status": "completed",
			"role":   "assistant",
			"content": []map[string]any{{
				"type": "output_text",
				"text": text,
			}},
		})
	}
	for _, tc := range toolCalls {
		argsJSON, _ := json.Marshal(tc.Arguments)
		items = append(items, map[string]any{
			"type":      "function_call",
			"id":        "fc_" + randomHex(6),
			"call_id":   tc.ID,
			"name":      tc.Name,
			"arguments": string(argsJSON),
			"status":    "completed",
		})
	}
	return items
}

func writePiUltraNonStreamingResponse(w http.ResponseWriter, proto, msgID, servedModel, thinking, text string, toolCalls []piEmittedToolCall, stopReason string, usage piUsageSummary) {
	w.Header().Set("Content-Type", "application/json")
	switch proto {
	case "anthropic":
		content := make([]map[string]any, 0, 2+len(toolCalls))
		if thinking != "" {
			content = append(content, map[string]any{"type": "thinking", "thinking": thinking})
		}
		if text != "" || len(toolCalls) == 0 {
			content = append(content, map[string]any{"type": "text", "text": text})
		}
		for _, tc := range toolCalls {
			content = append(content, map[string]any{"type": "tool_use", "id": tc.ID, "name": tc.Name, "input": tc.Arguments})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":            msgID,
			"type":          "message",
			"role":          "assistant",
			"model":         servedModel,
			"content":       content,
			"stop_reason":   mapPiStopToAnthropic(stopReason),
			"stop_sequence": nil,
			"usage": map[string]any{
				"input_tokens":            usage.Input,
				"output_tokens":           usage.Output,
				"cache_read_input_tokens": usage.CacheRead,
			},
		})
	case "openai_chat":
		msg := map[string]any{"role": "assistant", "content": text}
		if thinking != "" {
			msg["reasoning_content"] = thinking
		}
		if len(toolCalls) > 0 {
			tcs := make([]map[string]any, 0, len(toolCalls))
			for _, tc := range toolCalls {
				argsJSON, _ := json.Marshal(tc.Arguments)
				tcs = append(tcs, map[string]any{
					"id":       tc.ID,
					"type":     "function",
					"function": map[string]any{"name": tc.Name, "arguments": string(argsJSON)},
				})
			}
			msg["tool_calls"] = tcs
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":      msgID,
			"object":  "chat.completion",
			"created": time.Now().Unix(),
			"model":   servedModel,
			"choices": []map[string]any{{"index": 0, "message": msg, "finish_reason": mapPiStopToOpenAI(stopReason)}},
			"usage": map[string]any{
				"prompt_tokens":     usage.Input + usage.CacheRead,
				"completion_tokens": usage.Output,
				"total_tokens":      usage.TotalTokens,
			},
		})
	case "openai_responses":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":     "resp_" + msgID,
			"object": "response",
			"status": "completed",
			"model":  servedModel,
			"output": buildResponsesOutputItems(text, toolCalls),
			"usage": map[string]any{
				"input_tokens":          usage.Input + usage.CacheRead,
				"input_tokens_details":  map[string]any{"cached_tokens": usage.CacheRead},
				"output_tokens":         usage.Output,
				"output_tokens_details": map[string]any{"reasoning_tokens": usage.Reasoning},
				"total_tokens":          usage.TotalTokens,
			},
		})
	case "gemini":
		parts := make([]map[string]any, 0, 1+len(toolCalls))
		if text != "" {
			parts = append(parts, map[string]any{"text": text})
		}
		for _, tc := range toolCalls {
			parts = append(parts, map[string]any{"functionCall": map[string]any{"id": tc.ID, "name": tc.Name, "args": tc.Arguments}})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates": []map[string]any{{"index": 0, "finishReason": "STOP", "content": map[string]any{"role": "model", "parts": parts}}},
			"usageMetadata": map[string]any{
				"promptTokenCount":        usage.Input + usage.CacheRead,
				"candidatesTokenCount":    usage.Output,
				"cachedContentTokenCount": usage.CacheRead,
				"totalTokenCount":         usage.TotalTokens,
			},
			"modelVersion": servedModel,
		})
	}
}

func writePiUltraError(w http.ResponseWriter, path string, status int, errType, msg string, noRetry bool) {
	w.Header().Set("Content-Type", "application/json")
	if noRetry {
		w.Header().Set("x-should-retry", "false")
	}
	w.WriteHeader(status)
	if strings.HasPrefix(path, "/v1beta/") {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{"code": status, "status": errType, "message": msg},
		})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":  "error",
		"error": map[string]any{"type": errType, "message": msg},
	})
}

// handlePiUltraAdminAPI serves Dashboard management routes under /api/pi-ultra/*.
// Always invoked behind checkDashboardAuth + applyCORSAndSecurityGuards.
func (gs *GatewayServer) handlePiUltraAdminAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		if !requireDashboardMutationGuard(w, r) {
			return
		}
	}

	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && (path == "/api/pi-ultra" || path == "/api/pi-ultra/accounts"):
		_ = json.NewEncoder(w).Encode(GlobalPiUltraManager.StatusSnapshot())
		return

	case r.Method == http.MethodGet && path == "/api/pi-ultra/dashboard":
		force := r.URL.Query().Get("refresh") == "1"
		_ = json.NewEncoder(w).Encode(GlobalPiUltraManager.BuildDashboardPayload(force))
		return

	case r.Method == http.MethodPost && path == "/api/pi-ultra/accounts":
		var body PiUltraAccountUpsertInput
		if err := json.NewDecoder(io.LimitReader(r.Body, 128*1024)).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		acc, err := GlobalPiUltraManager.UpsertAccountEx(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
			return
		}
		invalidateAPIDashboardCache()
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "accountId": acc.ID, "snapshot": GlobalPiUltraManager.StatusSnapshot()})
		return

	case r.Method == http.MethodPost && path == "/api/pi-ultra/routing":
		var body PiUltraRoutingUpdateInput
		if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		saved, err := GlobalPiUltraManager.UpdateRoutingConfig(body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
			return
		}
		invalidateAPIDashboardCache()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":       true,
			"routing":  saved.ToMap(),
			"snapshot": GlobalPiUltraManager.StatusSnapshot(),
		})
		return

	case r.Method == http.MethodPost && path == "/api/pi-ultra/action":
		var body PiUltraActionRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		res, err := GlobalPiUltraManager.PerformAction(r.Context(), body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
			return
		}
		invalidateAPIDashboardCache()
		_ = json.NewEncoder(w).Encode(res)
		return

	case r.Method == http.MethodPost && path == "/api/pi-ultra/probe-ip":
		var body PiUltraProbeRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		res, accID, status := GlobalPiUltraManager.ProbeExitIP(r.Context(), body)
		if status != http.StatusOK {
			w.WriteHeader(status)
		} else if accID != "" {
			invalidateAPIDashboardCache()
		}
		out := map[string]any{
			"ok":          res.OK,
			"ip":          res.IP,
			"country":     res.Country,
			"region":      res.Region,
			"city":        res.City,
			"org":         res.Org,
			"latencyMs":   res.LatencyMs,
			"proxyMasked": res.ProxyMasked,
			"checkedAt":   res.CheckedAt,
			"error":       res.Error,
		}
		if accID != "" {
			out["accountId"] = accID
		}
		_ = json.NewEncoder(w).Encode(out)
		return

	case r.Method == http.MethodPost && path == "/api/pi-ultra/oauth/start":
		var body struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		authURL, err := GlobalPiUltraManager.StartOAuth(body.ID)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "authUrl": authURL})
		return

	case r.Method == http.MethodPost && path == "/api/pi-ultra/oauth/submit":
		var body struct {
			ID   string `json:"id"`
			Code string `json:"code"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return
		}
		if err := GlobalPiUltraManager.SubmitOAuth(body.ID, body.Code); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
			return
		}
		invalidateAPIDashboardCache()
		email, accName := GlobalPiUltraManager.GetAccountIdentity(body.ID)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":          true,
			"email":       email,
			"accountName": accName,
			"snapshot":    GlobalPiUltraManager.StatusSnapshot(),
		})
		return

	case strings.HasPrefix(path, "/api/pi-ultra/accounts/"):
		rest := strings.TrimPrefix(path, "/api/pi-ultra/accounts/")
		parts := strings.Split(rest, "/")
		id := parts[0]
		if len(parts) == 1 && r.Method == http.MethodDelete {
			if err := GlobalPiUltraManager.DeleteAccount(id); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
				return
			}
			invalidateAPIDashboardCache()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "snapshot": GlobalPiUltraManager.StatusSnapshot()})
			return
		}
		if len(parts) == 2 && r.Method == http.MethodPost {
			switch parts[1] {
			case "check":
				status, err := GlobalPiUltraManager.CheckAccountAuth(id)
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
					return
				}
				invalidateAPIDashboardCache()
				email, accName := GlobalPiUltraManager.GetAccountIdentity(id)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":          true,
					"status":      status,
					"email":       email,
					"accountName": accName,
					"snapshot":    GlobalPiUltraManager.StatusSnapshot(),
				})
				return
			case "clear-cooldown":
				if err := GlobalPiUltraManager.ClearCooldown(id); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": err.Error()})
					return
				}
				invalidateAPIDashboardCache()
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "snapshot": GlobalPiUltraManager.StatusSnapshot()})
				return
			}
		}
	}

	w.WriteHeader(http.StatusNotFound)
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "not found"})
}
