package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode"

	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	utilPoolConvKeyPrefix = "util:pool:"
	maxReusableUtilTurns  = 12

	utilityTierHeader       = "X-Agy-Utility-Tier"
	utilityTierLocal        = "local-fastpath"
	utilityTierExternal     = "external-bypass"
	utilityTierAcpReuse     = "acp-reuse"
	utilityExternalTimeout  = 15 * time.Second
	utilityIndependentIntro = "[New independent utility request. Disregard any earlier requests and answers in this session.]\n\n"
)

// isReusableUtilityConvKey reports whether convKey identifies a Tier 3 persistent reusable
// ACP utility session (keyed by system-prompt prefix + model + tier rather than per-call hash).
func isReusableUtilityConvKey(convKey string) bool {
	return strings.HasPrefix(convKey, utilPoolConvKeyPrefix)
}

// deriveReusableUtilityPoolKey maps stateless background utility calls onto a bounded reusable
// warm ACP session key isolated per tenant (callerKeyScopeDigest) + (systemPrefix, model, tier)
// so bursty classifier/utility calls serialize through acquireTurnQueue and reuse the warm KV prefix
// without leaking context across distinct client API keys.
func deriveReusableUtilityPoolKey(r *http.Request, sysText, modelID, thoughtLevel string) string {
	normSys := strings.TrimSpace(truncateRunes(sysText, 512))
	tenant := callerKeyScopeDigest(r)
	return utilPoolConvKeyPrefix + shortSha256(tenant+"|"+normSys+"|"+strings.ToLower(strings.TrimSpace(modelID))+"|"+strings.ToLower(strings.TrimSpace(thoughtLevel)))
}

// isTopicChangeUtility detects Claude Code's 0-tool short topic-change JSON classifier prompt
// (e.g. "Analyze if this message indicates a new conversation topic... isNewTopic ... title").
func isTopicChangeUtility(sysText string, tools []ToolDef, messages []map[string]any) bool {
	if len(tools) > 0 || len(messages) == 0 || len(messages) > 4 || messagesContainToolBlocks(messages) {
		return false
	}
	if estimateConversationChars(sysText, messages) >= 16000 {
		return false
	}
	if hasSystemLeadingBlockPrefix(sysText, permissionClassifierPrefix) || isStandaloneCompactionSummary(sysText, tools, messages) {
		return false
	}
	lowSys := strings.ToLower(sysText)
	if strings.Contains(lowSys, "analyze if this message indicates a new conversation topic") {
		return true
	}
	return strings.Contains(lowSys, "isnewtopic") && strings.Contains(lowSys, "\"title\"")
}

// isGenericTitleUtility detects short 0-tool session naming / title generation prompts across
// Claude Code, DSH, Pi, Codex, and OpenAI-compatible clients. Never matches security classifiers
// or standalone compaction summaries.
func isGenericTitleUtility(r *http.Request, sysText string, tools []ToolDef, messages []map[string]any) bool {
	if len(tools) > 0 || len(messages) == 0 || len(messages) > 4 || messagesContainToolBlocks(messages) {
		return false
	}
	if estimateConversationChars(sysText, messages) >= 16000 {
		return false
	}
	if hasSystemLeadingBlockPrefix(sysText, permissionClassifierPrefix) || isStandaloneCompactionSummary(sysText, tools, messages) {
		return false
	}
	if isSessionNamingUtility(sysText, tools, messages) {
		return true
	}
	if r != nil && strings.EqualFold(strings.TrimSpace(r.Header.Get("x-claude-code-request-class")), "title") {
		return true
	}
	for _, pfx := range []string{
		"please write a 5-10 word title",
		"summarize this coding conversation in under",
		"generate a concise title",
		"create a concise title",
		"write a concise title",
		"you are a title generator",
	} {
		if hasSystemLeadingBlockPrefixFold(sysText, pfx) && strings.Contains(strings.ToLower(sysText), "title") {
			return true
		}
	}
	return false
}

var (
	utilCodeFenceRe     = regexp.MustCompile("(?s)```.*?```")
	utilXMLTagRe        = regexp.MustCompile(`(?s)<[a-zA-Z0-9_-]+[^>]*>.*?</[a-zA-Z0-9_-]+>`)
	utilLeadingNumRe    = regexp.MustCompile(`^\s*(?:\d+[.)]\s+|[-*•]\s+)`)
	utilWrapperPrefixRe = regexp.MustCompile(`(?i)^(?:human messages?:|user messages?:|conversation:|messages?:|prompt:|transcript:)\s*`)
)

// synthesizeLocalSessionTitle deterministically builds a clean, concise session title from the
// request messages without calling any upstream LLM (Tier 1, 0 external deps).
func synthesizeLocalSessionTitle(sysText string, messages []map[string]any) string {
	var raw string
	for _, m := range messages {
		if role, _ := m["role"].(string); role == "user" {
			t := strings.TrimSpace(allMessageTextBlocks(m))
			if t != "" {
				raw = t
				break
			}
		}
	}
	if raw == "" && len(messages) > 0 {
		raw = strings.TrimSpace(allMessageTextBlocks(messages[len(messages)-1]))
	}
	raw = anySystemReminderRe.ReplaceAllString(raw, " ")
	raw = utilCodeFenceRe.ReplaceAllString(raw, " ")
	raw = utilXMLTagRe.ReplaceAllString(raw, " ")

	var candidate string
	for _, ln := range strings.Split(raw, "\n") {
		s := strings.TrimSpace(ln)
		if s == "" {
			continue
		}
		s = utilWrapperPrefixRe.ReplaceAllString(s, "")
		s = utilLeadingNumRe.ReplaceAllString(s, "")
		s = strings.TrimSpace(strings.Trim(s, "\"'`#>*"))
		if s == "" || strings.EqualFold(s, "human messages:") || strings.EqualFold(s, "user:") {
			continue
		}
		candidate = s
		break
	}
	if candidate == "" {
		candidate = "Coding Session"
	}
	// Collapse whitespace and trim to a clean 6-word / 40-rune title.
	candidate = strings.Join(strings.Fields(candidate), " ")
	// Strip trailing sentence punctuation.
	candidate = strings.TrimRightFunc(candidate, func(r rune) bool {
		return r == '.' || r == '!' || r == '?' || r == ',' || r == ';' || r == ':' || r == '。' || r == '！' || r == '？'
	})
	words := strings.Fields(candidate)
	hasCJK := false
	for _, r := range candidate {
		if unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul) {
			hasCJK = true
			break
		}
	}
	if hasCJK {
		candidate = strings.TrimSpace(truncateRunes(candidate, 24))
	} else {
		if len(words) > 7 {
			candidate = strings.Join(words[:7], " ")
		}
		candidate = strings.TrimSpace(truncateRunes(candidate, 48))
	}
	if candidate == "" {
		candidate = "Coding Session"
	}
	return candidate
}

func titlePromptRequestsJSON(sysText string) (wantTopicJSON bool, wantTitleJSON bool) {
	low := strings.ToLower(sysText)
	if strings.Contains(low, "isnewtopic") {
		return true, true
	}
	if strings.Contains(low, "json") && strings.Contains(low, "\"title\"") {
		return false, true
	}
	return false, false
}

// evaluateLocalUtilityFastpath checks whether a request should be answered locally at Tier 1
// (0 upstream ACP calls, 0 external dependencies).
func evaluateLocalUtilityFastpath(r *http.Request, path string, body map[string]any, sysText string, tools []ToolDef, messages []map[string]any, maxTok int) (kind, reply string, ok bool) {
	if path == "/v1/messages" {
		isSug, isSpin := detectClientUtilityProbe(messages)
		if maxTok == 1 && isClaudeCodeClient(r, body) {
			return "quota_probe", "OK", true
		}
		if isSug {
			return "suggestion_probe", "", true
		}
		if isSpin {
			return "spinner_probe", "Analyzing project files and changes", true
		}
	}
	if !gwcfg.Current().UtilityLocalFastpath {
		return "", "", false
	}
	if isTopicChangeUtility(sysText, tools, messages) {
		title := synthesizeLocalSessionTitle(sysText, messages)
		b, _ := json.Marshal(map[string]any{
			"isNewTopic": true,
			"title":      title,
		})
		return "topic_change", string(b), true
	}
	if isGenericTitleUtility(r, sysText, tools, messages) {
		title := synthesizeLocalSessionTitle(sysText, messages)
		wantTopic, wantTitleJSON := titlePromptRequestsJSON(sysText)
		if wantTopic {
			b, _ := json.Marshal(map[string]any{"isNewTopic": true, "title": title})
			return "session_title_json", string(b), true
		}
		if wantTitleJSON {
			b, _ := json.Marshal(map[string]any{"title": title})
			return "session_title_json", string(b), true
		}
		return "session_title", title, true
	}
	return "", "", false
}

// isExternalUtilityBypassCandidate reports whether a 0-tool short text-only request is eligible
// for Tier 2 pluggable external utility upstream forwarding (AGY_UTILITY_UPSTREAM_*).
func isExternalUtilityBypassCandidate(r *http.Request, body map[string]any, sysText string, tools []ToolDef, messages []map[string]any) bool {
	if len(tools) > 0 || len(messages) == 0 || len(messages) > 4 || messagesContainToolBlocks(messages) {
		return false
	}
	if len(collectCanonicalMediaRelayAttachments(messages)) > 0 {
		return false
	}
	for _, m := range messages {
		if imgs, _ := countMessageImagesAndBytes(m); imgs > 0 {
			return false
		}
	}
	if isStandaloneCompactionSummary(sysText, tools, messages) {
		return false
	}
	if isEphemeralBackgroundClassifier(sysText, tools, messages) || isTopicChangeUtility(sysText, tools, messages) || isGenericTitleUtility(r, sysText, tools, messages) {
		return true
	}
	if r != nil {
		reqClass := strings.ToLower(strings.TrimSpace(r.Header.Get("x-claude-code-request-class")))
		if reqClass == "utility" || reqClass == "background" || reqClass == "title" || reqClass == "suggestion" {
			return true
		}
	}
	return isBackgroundUtilityCallWithContext(r, sysText, tools, messages, body)
}

func utilityExternalBypassConfigured() bool {
	snap := gwcfg.Current()
	if snap == nil {
		return false
	}
	if strings.TrimSpace(snap.UtilityUpstreamURL) != "" {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(snap.UtilityUpstreamFormat), "pi-ultra") && GlobalPiUltraManager.Enabled()
}

func resolveUtilityUpstreamFormat(rawURL, rawFormat string) string {
	fmtLow := strings.ToLower(strings.TrimSpace(rawFormat))
	urlLow := strings.ToLower(strings.TrimSpace(rawURL))
	switch fmtLow {
	case "openai", "anthropic", "gemini", "pi-ultra":
		return fmtLow
	}
	if urlLow == "pi-ultra" {
		return "pi-ultra"
	}
	if strings.HasSuffix(urlLow, "/v1/messages") || strings.Contains(urlLow, "anthropic.com") {
		return "anthropic"
	}
	if strings.Contains(urlLow, "generativelanguage.googleapis.com") || strings.Contains(urlLow, ":generatecontent") {
		return "gemini"
	}
	return "openai"
}

func utilityMessagesToOpenAI(sysText string, messages []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(messages)+1)
	if strings.TrimSpace(sysText) != "" {
		out = append(out, map[string]any{"role": "system", "content": sysText})
	}
	for _, m := range messages {
		role, _ := m["role"].(string)
		if role == "" {
			role = "user"
		}
		out = append(out, map[string]any{
			"role":    role,
			"content": allMessageTextBlocks(m),
		})
	}
	return out
}

func callUtilityExternalUpstream(gs *GatewayServer, r *http.Request, reqID int64, parentCtx context.Context, sysText string, messages []map[string]any, maxTok int) (string, error) {
	snap := gwcfg.Current()
	rawURL := strings.TrimSpace(snap.UtilityUpstreamURL)
	apiKey := strings.TrimSpace(snap.UtilityUpstreamAPIKey)
	model := strings.TrimSpace(snap.UtilityUpstreamModel)
	format := resolveUtilityUpstreamFormat(rawURL, snap.UtilityUpstreamFormat)

	if maxTok <= 0 || maxTok > 1024 {
		maxTok = 512
	}

	if format == "pi-ultra" {
		if gs == nil || !GlobalPiUltraManager.Enabled() {
			return "", errors.New("pi-ultra utility bypass requested but pi-ultra lane is not enabled")
		}
		if model == "" {
			model = PiUltraModelPrefix + "gemini-4-hydrogen-low"
		} else if !strings.HasPrefix(strings.ToLower(model), PiUltraModelPrefix) {
			model = PiUltraModelPrefix + model
		}
		if _, okSpec := ResolvePiUltraModel(model); !okSpec {
			return "", fmt.Errorf("unsupported pi-ultra utility model %q", model)
		}
		if parentCtx == nil {
			parentCtx = context.Background()
		}
		ctx, cancel := context.WithTimeout(parentCtx, utilityExternalTimeout)
		defer cancel()
		piPayload := map[string]any{
			"model":      model,
			"messages":   utilityMessagesToOpenAI(sysText, messages),
			"max_tokens": maxTok,
			"stream":     false,
		}
		rawBytes, _ := json.Marshal(piPayload)
		piReq, err := http.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", bytes.NewReader(rawBytes))
		if err != nil {
			return "", err
		}
		piReq.Header.Set("Content-Type", "application/json")
		if r != nil {
			if ua := r.Header.Get("User-Agent"); ua != "" {
				piReq.Header.Set("User-Agent", ua)
			}
		}
		piReq = withPreReadBody(piReq, rawBytes)
		rec := &utilityCaptureWriter{hdr: make(http.Header)}
		_, handled := gs.tryHandlePiUltraAPIRequest(rec, piReq, reqID)
		if !handled || rec.status >= 400 || rec.buf.Len() == 0 {
			return "", fmt.Errorf("pi-ultra utility bypass status=%d", rec.status)
		}
		var out struct {
			Choices []struct {
				Message struct {
					Content any `json:"content"`
				} `json:"message"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(rec.buf.Bytes(), &out); err != nil || len(out.Choices) == 0 {
			return "", errors.New("unparseable pi-ultra utility response")
		}
		if s, ok := out.Choices[0].Message.Content.(string); ok {
			return s, nil
		}
		return allMessageTextBlocks(map[string]any{"content": out.Choices[0].Message.Content}), nil
	}

	if rawURL == "" {
		return "", errors.New("AGY_UTILITY_UPSTREAM_URL is empty")
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	ctx, cancel := context.WithTimeout(parentCtx, utilityExternalTimeout)
	defer cancel()

	var (
		endpoint string
		payload  map[string]any
		req      *http.Request
		err      error
	)
	switch format {
	case "anthropic":
		endpoint = strings.TrimRight(rawURL, "/")
		if !strings.HasSuffix(endpoint, "/messages") {
			if strings.HasSuffix(endpoint, "/v1") {
				endpoint += "/messages"
			} else {
				endpoint += "/v1/messages"
			}
		}
		if model == "" {
			model = "claude-haiku-4-5"
		}
		anthMsgs := make([]map[string]any, 0, len(messages))
		for _, m := range messages {
			role, _ := m["role"].(string)
			if role == "" {
				role = "user"
			}
			anthMsgs = append(anthMsgs, map[string]any{
				"role":    role,
				"content": allMessageTextBlocks(m),
			})
		}
		payload = map[string]any{
			"model":      model,
			"max_tokens": maxTok,
			"messages":   anthMsgs,
			"stream":     false,
		}
		if strings.TrimSpace(sysText) != "" {
			payload["system"] = sysText
		}
		bodyBytes, _ := json.Marshal(payload)
		req, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			return "", err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("anthropic-version", "2023-06-01")
		if apiKey != "" {
			req.Header.Set("x-api-key", apiKey)
		}

	case "gemini":
		endpoint = strings.TrimRight(rawURL, "/")
		if !strings.Contains(strings.ToLower(endpoint), ":generatecontent") {
			m := model
			if m == "" {
				m = "gemini-2.5-flash"
			}
			if strings.HasSuffix(strings.ToLower(endpoint), "/v1beta") {
				endpoint = fmt.Sprintf("%s/models/%s:generateContent", endpoint, m)
			} else {
				endpoint = fmt.Sprintf("%s/v1beta/models/%s:generateContent", endpoint, m)
			}
		}
		contents := make([]map[string]any, 0, len(messages))
		for _, m := range messages {
			role, _ := m["role"].(string)
			gRole := "user"
			if role == "assistant" {
				gRole = "model"
			}
			contents = append(contents, map[string]any{
				"role":  gRole,
				"parts": []map[string]any{{"text": allMessageTextBlocks(m)}},
			})
		}
		payload = map[string]any{
			"contents":         contents,
			"generationConfig": map[string]any{"maxOutputTokens": maxTok},
		}
		if strings.TrimSpace(sysText) != "" {
			payload["systemInstruction"] = map[string]any{
				"parts": []map[string]any{{"text": sysText}},
			}
		}
		bodyBytes, _ := json.Marshal(payload)
		req, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			return "", err
		}
		req.Header.Set("Content-Type", "application/json")
		if apiKey != "" {
			req.Header.Set("x-goog-api-key", apiKey)
		}

	default: // openai-compatible (OpenAI, Ollama, DeepSeek, OpenRouter, Groq, vLLM, etc.)
		endpoint = strings.TrimRight(rawURL, "/")
		if !strings.HasSuffix(endpoint, "/chat/completions") {
			if strings.HasSuffix(endpoint, "/v1") {
				endpoint += "/chat/completions"
			} else {
				endpoint += "/v1/chat/completions"
			}
		}
		if model == "" {
			model = "gpt-4o-mini"
		}
		payload = map[string]any{
			"model":      model,
			"messages":   utilityMessagesToOpenAI(sysText, messages),
			"max_tokens": maxTok,
			"stream":     false,
		}
		bodyBytes, _ := json.Marshal(payload)
		req, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
		if err != nil {
			return "", err
		}
		req.Header.Set("Content-Type", "application/json")
		if apiKey != "" {
			req.Header.Set("Authorization", "Bearer "+apiKey)
		}
	}

	redactUtilErr := func(s string) string {
		if apiKey != "" {
			s = strings.ReplaceAll(s, apiKey, "[REDACTED]")
		}
		return gwcfg.RedactSecretsInString(gwcfg.RedactURLSecretsForError(s))
	}
	cli := &http.Client{Timeout: utilityExternalTimeout}
	resp, err := cli.Do(req)
	if err != nil {
		return "", errors.New(redactUtilErr(err.Error()))
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return "", errors.New(redactUtilErr(err.Error()))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("utility upstream HTTP %d: %s", resp.StatusCode, redactUtilErr(truncateRunes(strings.TrimSpace(string(respBytes)), 200)))
	}

	switch format {
	case "anthropic":
		var out struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err := json.Unmarshal(respBytes, &out); err != nil {
			return "", err
		}
		var sb strings.Builder
		for _, c := range out.Content {
			if c.Type == "text" {
				sb.WriteString(c.Text)
			}
		}
		return sb.String(), nil

	case "gemini":
		var out struct {
			Candidates []struct {
				Content struct {
					Parts []struct {
						Text string `json:"text"`
					} `json:"parts"`
				} `json:"content"`
			} `json:"candidates"`
		}
		if err := json.Unmarshal(respBytes, &out); err != nil {
			return "", err
		}
		if len(out.Candidates) == 0 {
			return "", errors.New("gemini utility upstream returned 0 candidates")
		}
		var sb strings.Builder
		for _, p := range out.Candidates[0].Content.Parts {
			sb.WriteString(p.Text)
		}
		return sb.String(), nil

	default:
		var out struct {
			Choices []struct {
				Message struct {
					Content any `json:"content"`
				} `json:"message"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(respBytes, &out); err != nil {
			return "", err
		}
		if len(out.Choices) == 0 {
			return "", errors.New("openai utility upstream returned 0 choices")
		}
		if s, ok := out.Choices[0].Message.Content.(string); ok {
			return s, nil
		}
		return allMessageTextBlocks(map[string]any{"content": out.Choices[0].Message.Content}), nil
	}
}

// writeSyntheticUtilityResponse writes a completed text reply in the exact requested protocol
// (/v1/messages, /v1/chat/completions, or /v1/responses), supporting both SSE streaming and JSON.
func writeSyntheticUtilityResponse(w http.ResponseWriter, path string, isStream bool, msgID, displayModel string, body map[string]any, replyText, tierHeader string) {
	if tierHeader != "" {
		w.Header().Set(utilityTierHeader, tierHeader)
	}
	outTok := len(replyText)/4 + 1
	if outTok < 1 {
		outTok = 1
	}

	switch path {
	case "/v1/messages":
		if isStream {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache, no-transform")
			flusher, _ := w.(http.Flusher)
			sendSseEvent(w, flusher, "message_start", map[string]any{
				"type": "message_start",
				"message": map[string]any{
					"id": msgID, "type": "message", "role": "assistant", "model": displayModel,
					"content": []any{}, "stop_reason": nil, "stop_sequence": nil,
					"usage": map[string]any{"input_tokens": 10, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0, "output_tokens": outTok},
				},
			})
			sendSseEvent(w, flusher, "content_block_start", map[string]any{"type": "content_block_start", "index": 0, "content_block": map[string]any{"type": "text", "text": ""}})
			sendSseEvent(w, flusher, "content_block_delta", map[string]any{"type": "content_block_delta", "index": 0, "delta": map[string]any{"type": "text_delta", "text": replyText}})
			sendSseEvent(w, flusher, "content_block_stop", map[string]any{"type": "content_block_stop", "index": 0})
			sendSseEvent(w, flusher, "message_delta", map[string]any{
				"type":  "message_delta",
				"delta": map[string]any{"stop_reason": "end_turn", "stop_sequence": nil},
				"usage": map[string]any{"output_tokens": outTok},
			})
			sendSseEvent(w, flusher, "message_stop", map[string]any{"type": "message_stop"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(map[string]any{
			"id": msgID, "type": "message", "role": "assistant", "model": displayModel,
			"content":     []map[string]any{{"type": "text", "text": replyText}},
			"stop_reason": "end_turn", "stop_sequence": nil,
			"usage": map[string]any{"input_tokens": 10, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0, "output_tokens": outTok},
		})

	case "/v1/chat/completions":
		cmplID := "chatcmpl-" + msgID
		createdTs := time.Now().Unix()
		usageObj := map[string]any{
			"prompt_tokens":     10,
			"completion_tokens": outTok,
			"total_tokens":      10 + outTok,
		}
		if isStream {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache, no-transform")
			flusher, _ := w.(http.Flusher)
			writeData := func(obj any) {
				b, _ := json.Marshal(obj)
				_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
				if flusher != nil {
					flusher.Flush()
				}
			}
			writeData(map[string]any{
				"id": cmplID, "object": "chat.completion.chunk", "created": createdTs, "model": displayModel,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{"role": "assistant", "content": ""}, "finish_reason": nil}},
			})
			if replyText != "" {
				writeData(map[string]any{
					"id": cmplID, "object": "chat.completion.chunk", "created": createdTs, "model": displayModel,
					"choices": []map[string]any{{"index": 0, "delta": map[string]any{"content": replyText}, "finish_reason": nil}},
				})
			}
			writeData(map[string]any{
				"id": cmplID, "object": "chat.completion.chunk", "created": createdTs, "model": displayModel,
				"choices": []map[string]any{{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}},
				"usage":   usageObj,
			})
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(map[string]any{
			"id": cmplID, "object": "chat.completion", "created": createdTs, "model": displayModel,
			"choices": []map[string]any{{
				"index":         0,
				"message":       map[string]any{"role": "assistant", "content": replyText},
				"finish_reason": "stop",
			}},
			"usage": usageObj,
		})

	case "/v1/responses":
		respID := "resp_" + strings.TrimPrefix(msgID, "msg_")
		outMsgID := "msg_" + randomHex(12)
		createdTs := time.Now().Unix()
		parallelTC := respParallelToolCalls(body)
		toolChoiceEcho := respToolChoiceEcho(body)
		part := map[string]any{"type": "output_text", "text": replyText, "annotations": []any{}}
		item := map[string]any{"type": "message", "id": outMsgID, "status": "completed", "role": "assistant", "content": []any{part}}
		usageObj := map[string]any{
			"input_tokens":          10,
			"input_tokens_details":  map[string]any{"cached_tokens": 0},
			"output_tokens":         outTok,
			"output_tokens_details": map[string]any{"reasoning_tokens": 0},
			"total_tokens":          10 + outTok,
		}
		buildResp := func(st string, output []any, u any) map[string]any {
			return map[string]any{
				"id": respID, "object": "response", "created_at": createdTs,
				"status": st, "model": displayModel, "output": output,
				"error": nil, "incomplete_details": nil, "usage": u,
				"parallel_tool_calls": parallelTC, "tool_choice": toolChoiceEcho, "store": false,
			}
		}
		if isStream {
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache, no-transform")
			flusher, _ := w.(http.Flusher)
			seq := 0
			emitEv := func(evName string, fields map[string]any) {
				data := map[string]any{"type": evName, "sequence_number": seq}
				seq++
				for k, v := range fields {
					data[k] = v
				}
				sendSseEvent(w, flusher, evName, data)
			}
			emitEv("response.created", map[string]any{"response": buildResp("in_progress", []any{}, nil)})
			emitEv("response.in_progress", map[string]any{"response": buildResp("in_progress", []any{}, nil)})
			emitEv("response.output_item.added", map[string]any{
				"output_index": 0,
				"item":         map[string]any{"type": "message", "id": outMsgID, "status": "in_progress", "role": "assistant", "content": []any{}},
			})
			emitEv("response.content_part.added", map[string]any{
				"item_id": outMsgID, "output_index": 0, "content_index": 0,
				"part": map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
			})
			if replyText != "" {
				emitEv("response.output_text.delta", map[string]any{
					"item_id": outMsgID, "output_index": 0, "content_index": 0, "delta": replyText,
				})
			}
			emitEv("response.output_text.done", map[string]any{
				"item_id": outMsgID, "output_index": 0, "content_index": 0, "text": replyText, "logprobs": []any{},
			})
			emitEv("response.content_part.done", map[string]any{
				"item_id": outMsgID, "output_index": 0, "content_index": 0, "part": part,
			})
			emitEv("response.output_item.done", map[string]any{"output_index": 0, "item": item})
			emitEv("response.completed", map[string]any{"response": buildResp("completed", []any{item}, usageObj)})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		respObj := buildResp("completed", []any{item}, usageObj)
		respObj["output_text"] = replyText
		enc := json.NewEncoder(w)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(respObj)
	}
}

type utilityCaptureWriter struct {
	hdr    http.Header
	status int
	buf    bytes.Buffer
}

func (u *utilityCaptureWriter) Header() http.Header {
	return u.hdr
}

func (u *utilityCaptureWriter) WriteHeader(code int) {
	if u.status == 0 {
		u.status = code
	}
}

func (u *utilityCaptureWriter) Write(p []byte) (int, error) {
	if u.status == 0 {
		u.status = http.StatusOK
	}
	return u.buf.Write(p)
}

// extractSystemAndMessagesForUtilityProbe parses a raw request payload for Tier 1 / Tier 2
// pre-route utility governance without mutating the request body for normal downstream execution.
func extractSystemAndMessagesForUtilityProbe(raw []byte, path string) (body map[string]any, sysText string, tools []ToolDef, messages []map[string]any, isStream bool, maxTok int, displayModel string, ok bool) {
	if len(raw) == 0 || len(raw) > 256*1024 {
		return nil, "", nil, nil, false, 0, "", false
	}
	decBody, _, decErr := decodeHotAPIRequestBody(raw, path)
	if decErr != nil || decBody == nil {
		return nil, "", nil, nil, false, 0, "", false
	}
	if ta, hasTools := decBody["tools"].([]any); hasTools && len(ta) > 0 {
		return nil, "", nil, nil, false, 0, "", false
	}
	if fa, hasFns := decBody["functions"].([]any); hasFns && len(fa) > 0 {
		return nil, "", nil, nil, false, 0, "", false
	}
	if path == "/v1/responses" {
		if prevID, okP := decBody["previous_response_id"].(string); okP && strings.TrimSpace(prevID) != "" {
			return nil, "", nil, nil, false, 0, "", false
		}
		if rawIn := decBody["input"]; rawIn != nil {
			var sysParts []string
			if instr, okI := decBody["instructions"].(string); okI && strings.TrimSpace(instr) != "" {
				sysParts = append(sysParts, instr)
			}
			switch v := rawIn.(type) {
			case string:
				messages = append(messages, map[string]any{"role": "user", "content": v})
			case []any:
				for _, item := range v {
					m, okM := item.(map[string]any)
					if !okM {
						continue
					}
					itemType, _ := m["type"].(string)
					if itemType == "function_call" || itemType == "function_call_output" || itemType == "custom_tool_call" || itemType == "custom_tool_call_output" {
						return nil, "", nil, nil, false, 0, "", false
					}
					role, _ := m["role"].(string)
					if role == "system" || role == "developer" {
						if t := strings.TrimSpace(allMessageTextBlocks(m)); t != "" {
							sysParts = append(sysParts, t)
						}
						continue
					}
					if role == "" {
						role = "user"
					}
					messages = append(messages, map[string]any{"role": role, "content": m["content"]})
				}
			}
			if len(sysParts) > 0 {
				sysText = strings.Join(sysParts, "\n\n")
			}
		}
	} else {
		sysText = rawSystemText(decBody["system"])
		if rawMsgs, okM := decBody["messages"].([]any); okM {
			var sysParts []string
			if strings.TrimSpace(sysText) != "" {
				sysParts = append(sysParts, sysText)
			}
			for _, rm := range rawMsgs {
				m, okMap := rm.(map[string]any)
				if !okMap {
					continue
				}
				role, _ := m["role"].(string)
				if role == "system" || role == "developer" {
					if t := strings.TrimSpace(allMessageTextBlocks(m)); t != "" {
						sysParts = append(sysParts, t)
					}
					continue
				}
				if role == "tool" {
					return nil, "", nil, nil, false, 0, "", false
				}
				if tcs, okTC := m["tool_calls"].([]any); okTC && len(tcs) > 0 {
					return nil, "", nil, nil, false, 0, "", false
				}
				messages = append(messages, m)
			}
			if len(sysParts) > 0 {
				sysText = strings.Join(sysParts, "\n")
			}
		}
	}
	if len(messages) == 0 || len(messages) > 4 || messagesContainToolBlocks(messages) {
		return nil, "", nil, nil, false, 0, "", false
	}
	if maxTok, _ = toInt(decBody["max_tokens"]); maxTok == 0 {
		if mct, okM := toInt(decBody["max_completion_tokens"]); okM && mct > 0 {
			maxTok = mct
		} else if mot, okO := toInt(decBody["max_output_tokens"]); okO && mot > 0 {
			maxTok = mot
		}
	}
	isStream, _ = decBody["stream"].(bool)
	reqModel, _ := decBody["model"].(string)
	displayModel = normalizeDisplayModel(reqModel, decBody)
	return decBody, sysText, nil, messages, isStream, maxTok, displayModel, true
}

type utilityBypassAttemptedCtxKey struct{}

func withUtilityBypassAttempted(r *http.Request) *http.Request {
	if r == nil {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), utilityBypassAttemptedCtxKey{}, true))
}

func utilityBypassAlreadyAttempted(r *http.Request) bool {
	if r == nil {
		return false
	}
	v, _ := r.Context().Value(utilityBypassAttemptedCtxKey{}).(bool)
	return v
}

// tryPreRouteUtilityGovernance runs Tier 1 (local deterministic synthesis) and Tier 2 (optional
// pluggable AGY_UTILITY_UPSTREAM_*) before multi-account routing & child-worker forwarding so
// mechanical short requests never consume ACP account slots, trigger child-worker proxies, or
// leak external API keys into child worker processes.
func (gs *GatewayServer) tryPreRouteUtilityGovernance(w http.ResponseWriter, r *http.Request, reqID int64) (*http.Request, bool) {
	if isChildAccountWorker() || r == nil || r.Method != http.MethodPost {
		return r, false
	}
	path := r.URL.Path
	if path != "/v1/messages" && path != "/v1/chat/completions" && path != "/v1/responses" {
		return r, false
	}
	if !gwcfg.Current().UtilityLocalFastpath && !utilityExternalBypassConfigured() && path != "/v1/messages" {
		return r, false
	}
	if r.ContentLength > 256*1024 {
		return r, false
	}
	var raw []byte
	if pre, ok := preReadBodyFromContext(r); ok {
		raw = pre
	} else if r.Body != nil {
		origBody := r.Body
		b, err := readBoundedRequestBody(w, r, MaxBodyBytes)
		_ = origBody.Close()
		if err != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				writeAccountRouteError(w, path, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large", "Request body exceeds maximum size")
				return r, true
			}
			writeAccountRouteError(w, path, http.StatusBadRequest, "invalid_request_error", "body_read_error", "Failed to read request body")
			return r, true
		}
		raw = b
		r.Body = newReleasableBytesReader(raw)
		r.GetBody = nil
		r.ContentLength = int64(len(raw))
		r.TransferEncoding = nil
		r = withPreReadBody(r, raw)
	}
	body, sysText, tools, messages, isStream, maxTok, displayModel, ok := extractSystemAndMessagesForUtilityProbe(raw, path)
	if !ok {
		return r, false
	}
	// Honor explicit bound-account & group-scope allowlists before short-circuiting so restricted keys never bypass 403 checks.
	if GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		reqModel, _ := body["model"].(string)
		canon := ResolveRequestedModel(reqModel, body).Model.ID
		if expAcc, _, isExp, invErr := GlobalAccountManager.ResolveExplicitAccount(r); isExp {
			if invErr != nil {
				return r, false
			}
			if canon != "" && !expAcc.AllowsModel(canon) {
				return r, false
			}
		}
		if grpScope, isGrp, grpErr := GlobalAccountManager.ResolveGroupScope(r); isGrp {
			if grpErr != nil {
				return r, false
			}
			if canon != "" && !grpScope.AllowsModel(canon) {
				return r, false
			}
		}
	}

	msgID := "msg_" + randomHex(12)
	if kind, reply, matched := evaluateLocalUtilityFastpath(r, path, body, sysText, tools, messages, maxTok); matched {
		clearPreReadBody(r)
		LogEvent("HTTP_FASTPATH", fmt.Sprintf("REQ #%d Local Tier-1 utility response (%s)", reqID, kind), map[string]any{
			"path": path, "kind": kind, "stream": isStream,
		})
		writeSyntheticUtilityResponse(w, path, isStream, msgID, displayModel, body, reply, utilityTierLocal)
		return r, true
	}
	if utilityExternalBypassConfigured() && isExternalUtilityBypassCandidate(r, body, sysText, tools, messages) {
		r = withUtilityBypassAttempted(r)
		reply, err := callUtilityExternalUpstream(gs, r, reqID, r.Context(), sysText, messages, maxTok)
		if err == nil {
			clearPreReadBody(r)
			LogEvent("UTILITY_EXTERNAL_BYPASS", fmt.Sprintf("REQ #%d Served utility call via Tier-2 external upstream", reqID), map[string]any{
				"path": path, "format": resolveUtilityUpstreamFormat(gwcfg.Current().UtilityUpstreamURL, gwcfg.Current().UtilityUpstreamFormat), "stream": isStream,
			})
			writeSyntheticUtilityResponse(w, path, isStream, msgID, displayModel, body, reply, utilityTierExternal)
			return r, true
		}
		LogEvent("UTILITY_BYPASS_FALLBACK", fmt.Sprintf("REQ #%d Tier-2 external utility upstream failed; falling back to Tier-3 ACP", reqID), map[string]any{
			"error": gwcfg.RedactSecretsInString(err.Error()),
		})
	}
	return r, false
}
