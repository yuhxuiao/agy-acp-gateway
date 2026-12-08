package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode"

	gwcfg "agy-acp-gateway-go/internal/config"
)

// legacyExtractRoutingHintsFromRaw mirrors the pre-W2 json.Unmarshal-based extraction logic
// strictly for parity verification and benchmarking against the zero-copy byte scanner.
func legacyExtractRoutingHintsFromRaw(method, path string, hdr http.Header, raw []byte) requestRoutingHints {
	var h requestRoutingHints
	req := httptest.NewRequest(method, path, nil)
	if hdr != nil {
		req.Header = hdr.Clone()
	}
	h.sessionKey = extractSessionKeyFromHeaders(req)
	p := cleanGeminiV1BetaPath(req.URL.Path)
	isGemini := strings.HasPrefix(p, "/v1beta/models/")
	isImageGen := method == http.MethodPost && (p == "/v1/images/generations" || p == "/v1/images/edits")
	if p == "/v1/messages/count_tokens" {
		h.isNonUpstream = true
	}
	if isImageGen {
		h.canonicalModel = imageGenServedModel
		h.hasTools = false
		h.sessionKey = ""
		return h
	}
	if isGemini {
		rest := strings.TrimPrefix(p, "/v1beta/models/")
		if method == http.MethodGet {
			h.isNonUpstream = true
			rest = strings.TrimSpace(strings.TrimPrefix(rest, "models/"))
			if rest != "" && !strings.ContainsAny(rest, ":/") {
				if isImageGenCanonicalModel(rest) {
					h.canonicalModel = imageGenServedModel
					h.hasTools = false
					h.sessionKey = ""
				} else {
					h.canonicalModel = ResolveRequestedModel(rest, nil).Model.ID
				}
			}
			return h
		}
		colon := strings.LastIndexByte(rest, ':')
		if colon > 0 {
			rawModel := strings.TrimPrefix(strings.TrimSpace(rest[:colon]), "models/")
			action := strings.TrimSpace(rest[colon+1:])
			if rawModel == "" || strings.ContainsAny(rawModel, ":/") {
				h.invalidPathModel = true
				return h
			} else if isImageGenCanonicalModel(rawModel) {
				h.canonicalModel = imageGenServedModel
				h.hasTools = false
				h.sessionKey = ""
				return h
			} else {
				h.canonicalModel = ResolveRequestedModel(rawModel, nil).Model.ID
			}
			if action == "countTokens" {
				h.isNonUpstream = true
			}
		} else {
			h.isNonUpstream = true
		}
	}
	if method != http.MethodPost {
		return h
	}
	trimmedRaw := bytes.TrimSpace(raw)
	if len(trimmedRaw) == 0 || trimmedRaw[0] != '{' {
		h.malformedJSON = true
		return h
	}
	var topRaw map[string]json.RawMessage
	if err := json.Unmarshal(raw, &topRaw); err != nil || topRaw == nil {
		h.malformedJSON = true
		return h
	}
	legacyStr := func(r json.RawMessage) string {
		var s string
		if len(r) > 0 && json.Unmarshal(r, &s) == nil {
			return strings.TrimSpace(s)
		}
		return ""
	}
	legacyNonEmptyComposite := func(r json.RawMessage) bool {
		t := bytes.TrimSpace(r)
		if len(t) == 0 || bytes.Equal(t, []byte("null")) {
			return false
		}
		if t[0] == '[' {
			var arr []json.RawMessage
			return json.Unmarshal(t, &arr) == nil && len(arr) > 0
		}
		if t[0] == '{' {
			var obj map[string]json.RawMessage
			return json.Unmarshal(t, &obj) == nil && len(obj) > 0
		}
		return false
	}
	legacyToolsHasTools := func(r json.RawMessage, gemini bool) bool {
		t := bytes.TrimSpace(r)
		if len(t) < 2 || t[0] != '[' {
			return false
		}
		var items []json.RawMessage
		if json.Unmarshal(t, &items) != nil || len(items) == 0 {
			return false
		}
		if !gemini {
			return true
		}
		for _, item := range items {
			var obj map[string]json.RawMessage
			if json.Unmarshal(item, &obj) != nil || len(obj) == 0 {
				continue
			}
			for k, v := range obj {
				if k == "functionDeclarations" || k == "function_declarations" {
					if legacyNonEmptyComposite(v) {
						return true
					}
					continue
				}
				vt := bytes.TrimSpace(v)
				if len(vt) > 0 && !bytes.Equal(vt, []byte("null")) && (vt[0] != '[' || legacyNonEmptyComposite(vt)) {
					return true
				}
			}
		}
		return false
	}
	if mStr := legacyStr(topRaw["model"]); h.canonicalModel == "" && mStr != "" {
		if p == "/v1/chat/completions" && isImageGenCanonicalModel(mStr) {
			h.canonicalModel = imageGenServedModel
			h.hasTools = false
			h.sessionKey = ""
			return h
		}
		h.canonicalModel = ResolveRequestedModel(mStr, nil).Model.ID
	}
	if legacyStr(topRaw["previous_response_id"]) != "" {
		h.isContinuation = true
	}
	if !h.isNonUpstream {
		if legacyToolsHasTools(topRaw["tools"], isGemini) || legacyToolsHasTools(topRaw["functions"], false) {
			h.hasTools = true
		}
	}

	legacyTurns := func(r json.RawMessage) (sysLead, firstUser json.RawMessage, isCont bool) {
		t := bytes.TrimSpace(r)
		if len(t) < 2 || t[0] != '[' {
			return nil, nil, false
		}
		dec := json.NewDecoder(bytes.NewReader(t))
		if tok, err := dec.Token(); err != nil || tok != json.Delim('[') {
			return nil, nil, false
		}
		var sysBuf []byte
		userCount := 0
		for idx := 0; dec.More() && idx < 64; idx++ {
			var elem json.RawMessage
			if err := dec.Decode(&elem); err != nil {
				break
			}
			eTrim := bytes.TrimSpace(elem)
			if len(eTrim) == 0 {
				continue
			}
			if eTrim[0] != '{' {
				if len(firstUser) == 0 {
					firstUser = elem
				}
				userCount++
				if userCount >= 2 {
					isCont = true
					break
				}
				continue
			}
			var lite struct {
				Role    string          `json:"role"`
				Type    string          `json:"type"`
				Content json.RawMessage `json:"content"`
				Parts   json.RawMessage `json:"parts"`
			}
			if json.Unmarshal(eTrim, &lite) != nil {
				if len(firstUser) == 0 {
					firstUser = elem
				}
				continue
			}
			role := strings.ToLower(strings.TrimSpace(lite.Role))
			typ := strings.ToLower(strings.TrimSpace(lite.Type))
			switch role {
			case "system", "developer":
				if len(firstUser) == 0 && len(sysBuf) < 512 {
					sysBuf = append(sysBuf, clipBytes(eTrim, 512-len(sysBuf))...)
				}
				continue
			case "assistant", "model", "tool", "function":
				isCont = true
			}
			switch typ {
			case "function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output", "computer_call_output", "reasoning", "item_reference":
				isCont = true
			}
			if role == "user" || (role == "" && typ == "message") || (role == "" && len(lite.Parts) > 0) {
				userCount++
				if len(firstUser) == 0 {
					firstUser = elem
				}
				if userCount >= 2 {
					isCont = true
				}
				if bytes.Contains(lite.Content, []byte(`"tool_result"`)) || bytes.Contains(lite.Parts, []byte(`"functionResponse"`)) || bytes.Contains(lite.Parts, []byte(`"functionCall"`)) {
					isCont = true
				}
			}
			if isCont && len(firstUser) > 0 {
				break
			}
		}
		if len(firstUser) == 0 && len(sysBuf) > 0 {
			firstUser = sysBuf
			sysBuf = nil
		}
		return sysBuf, firstUser, isCont
	}

	legacyToolsAndIDs := func(r json.RawMessage) (hasToolCont bool, callIDs []string) {
		t := bytes.TrimSpace(r)
		if len(t) < 2 || t[0] != '[' {
			return false, nil
		}
		var items []json.RawMessage
		if json.Unmarshal(t, &items) != nil || len(items) == 0 {
			return false, nil
		}
		seen := make(map[string]bool)
		addID := func(id string) {
			id = strings.TrimSpace(id)
			if id != "" && !seen[id] && len(callIDs) < 16 {
				seen[id] = true
				callIDs = append(callIDs, id)
			}
		}
		scan := func(item json.RawMessage, collect bool) {
			it := bytes.TrimSpace(item)
			if len(it) < 2 || it[0] != '{' {
				return
			}
			var lite struct {
				Role         string          `json:"role"`
				Type         string          `json:"type"`
				ToolCallID   string          `json:"tool_call_id"`
				CallID       string          `json:"call_id"`
				ToolCalls    json.RawMessage `json:"tool_calls"`
				FunctionCall json.RawMessage `json:"function_call"`
				Content      json.RawMessage `json:"content"`
				Parts        json.RawMessage `json:"parts"`
			}
			if json.Unmarshal(it, &lite) != nil {
				return
			}
			role := strings.ToLower(strings.TrimSpace(lite.Role))
			typ := strings.ToLower(strings.TrimSpace(lite.Type))
			if role == "tool" || role == "function" {
				hasToolCont = true
				if collect {
					addID(lite.ToolCallID)
					addID(lite.CallID)
				}
			}
			switch typ {
			case "function_call", "function_call_output", "custom_tool_call", "custom_tool_call_output", "computer_call", "computer_call_output":
				hasToolCont = true
				if collect && strings.HasSuffix(typ, "_output") {
					addID(lite.CallID)
				}
			}
			if legacyNonEmptyComposite(lite.ToolCalls) || legacyNonEmptyComposite(lite.FunctionCall) {
				hasToolCont = true
			}
			if lite.ToolCallID != "" {
				hasToolCont = true
				if collect {
					addID(lite.ToolCallID)
				}
			}
			if ct := bytes.TrimSpace(lite.Content); len(ct) > 2 && ct[0] == '[' &&
				(bytes.Contains(ct, []byte(`"tool_result"`)) || bytes.Contains(ct, []byte(`"tool_use"`))) {
				var blocks []struct {
					Type      string `json:"type"`
					ToolUseID string `json:"tool_use_id"`
				}
				if json.Unmarshal(ct, &blocks) == nil {
					for _, b := range blocks {
						bt := strings.ToLower(strings.TrimSpace(b.Type))
						if bt == "tool_result" || bt == "tool_use" {
							hasToolCont = true
							if collect && bt == "tool_result" {
								addID(b.ToolUseID)
							}
						}
					}
				}
			}
			if pt := bytes.TrimSpace(lite.Parts); len(pt) > 2 && pt[0] == '[' &&
				(bytes.Contains(pt, []byte(`"functionResponse"`)) || bytes.Contains(pt, []byte(`"function_response"`)) ||
					bytes.Contains(pt, []byte(`"functionCall"`)) || bytes.Contains(pt, []byte(`"function_call"`))) {
				var parts []struct {
					FunctionResponse *struct {
						ID string `json:"id"`
					} `json:"functionResponse"`
					FunctionResponseSnake *struct {
						ID string `json:"id"`
					} `json:"function_response"`
					FunctionCall      json.RawMessage `json:"functionCall"`
					FunctionCallSnake json.RawMessage `json:"function_call"`
				}
				if json.Unmarshal(pt, &parts) == nil {
					for _, p := range parts {
						if p.FunctionResponse != nil {
							hasToolCont = true
							if collect {
								addID(p.FunctionResponse.ID)
							}
						}
						if p.FunctionResponseSnake != nil {
							hasToolCont = true
							if collect {
								addID(p.FunctionResponseSnake.ID)
							}
						}
						if legacyNonEmptyComposite(p.FunctionCall) || legacyNonEmptyComposite(p.FunctionCallSnake) {
							hasToolCont = true
						}
					}
				}
			}
		}
		tailStart := len(items) - 16
		if tailStart < 0 {
			tailStart = 0
		}
		for i := len(items) - 1; i >= tailStart; i-- {
			scan(items[i], true)
		}
		if !hasToolCont && tailStart > 0 {
			scanStart := tailStart - 48
			if scanStart < 0 {
				scanStart = 0
			}
			for i := tailStart - 1; i >= scanStart && !hasToolCont; i-- {
				scan(items[i], false)
			}
		}
		return hasToolCont, callIDs
	}

	var inArrSys, firstElem, convArr json.RawMessage
	var arrCont bool
	if len(bytes.TrimSpace(topRaw["messages"])) > 0 {
		convArr = topRaw["messages"]
		inArrSys, firstElem, arrCont = legacyTurns(convArr)
	} else if len(bytes.TrimSpace(topRaw["contents"])) > 0 {
		convArr = topRaw["contents"]
		inArrSys, firstElem, arrCont = legacyTurns(convArr)
	} else if rawInput := bytes.TrimSpace(topRaw["input"]); len(rawInput) > 0 {
		if rawInput[0] == '[' {
			convArr = rawInput
			inArrSys, firstElem, arrCont = legacyTurns(rawInput)
		} else {
			firstElem = rawInput
		}
	}
	if arrCont {
		h.isContinuation = true
	}
	if !h.isNonUpstream && len(convArr) > 0 {
		hasToolCont, callIDs := legacyToolsAndIDs(convArr)
		if hasToolCont {
			h.hasTools = true
		}
		h.toolResultCallIDs = callIDs
		if !h.hasTools && effectiveMediaRelayEnabled() && rawJSONLikelyContainsMediaRelay(convArr) {
			h.needsMediaRelay = true
		}
	}

	if h.sessionKey == "" {
		if k := legacyStr(topRaw["prompt_cache_key"]); k != "" {
			h.sessionKey = "pck:" + k
		} else {
			var metaObj struct {
				SessionID      string `json:"session_id"`
				ConversationID string `json:"conversation_id"`
				UserID         string `json:"user_id"`
			}
			metaUID := ""
			if rawMeta := topRaw["metadata"]; len(rawMeta) > 0 && json.Unmarshal(rawMeta, &metaObj) == nil {
				if sid := strings.TrimSpace(metaObj.SessionID); sid != "" {
					h.sessionKey = "meta:" + sid
				} else if cid := strings.TrimSpace(metaObj.ConversationID); cid != "" {
					h.sessionKey = "meta:" + cid
				}
				metaUID = strings.TrimSpace(metaObj.UserID)
			}
			if h.sessionKey == "" {
				if rawLabels := topRaw["labels"]; len(rawLabels) > 0 {
					var labelObj struct {
						SessionID string `json:"session_id"`
					}
					if json.Unmarshal(rawLabels, &labelObj) == nil {
						if sid := strings.TrimSpace(labelObj.SessionID); sid != "" {
							h.sessionKey = "meta:" + sid
						}
					}
				}
			}
			if h.sessionKey == "" {
				if metaUID != "" && strings.Contains(strings.ToLower(metaUID), "session") {
					h.sessionKey = "meta:" + metaUID
				} else {
					firstMsg := clipBytes(firstElem, 1024)
					sysPart := clipBytes(topRaw["system"], 512)
					if len(sysPart) == 0 {
						sysPart = clipBytes(topRaw["instructions"], 512)
					}
					if len(sysPart) == 0 {
						sysPart = clipBytes(topRaw["systemInstruction"], 512)
					}
					arrSysClip := clipBytes(inArrSys, 512)
					if len(firstMsg) > 0 || len(sysPart) > 0 || len(arrSysClip) > 0 {
						sum := sha256.New()
						sum.Write(sysPart)
						sum.Write([]byte{'|'})
						sum.Write(arrSysClip)
						sum.Write([]byte{'|'})
						sum.Write(firstMsg)
						h.sessionKey = "fp:" + hex.EncodeToString(sum.Sum(nil))[:16]
					} else if metaUID != "" {
						h.sessionKey = "meta:" + metaUID
					} else if k := legacyStr(topRaw["user"]); k != "" {
						h.sessionKey = "usr:" + k
					}
				}
			}
		}
	}

	if h.sessionKey != "" && !strings.Contains(h.sessionKey, ":ag:") {
		agentID := ""
		for _, hk := range []string{"x-agent-id", "x-subagent-id"} {
			if v := strings.TrimSpace(req.Header.Get(hk)); v != "" {
				agentID = v
				break
			}
		}
		if agentID == "" && len(topRaw["metadata"]) > 0 {
			var metaObj struct {
				AgentID string `json:"agent_id"`
				UserID  string `json:"user_id"`
			}
			if json.Unmarshal(topRaw["metadata"], &metaObj) == nil {
				if v := strings.TrimSpace(metaObj.AgentID); v != "" {
					agentID = v
				} else if uidStr := strings.TrimSpace(metaObj.UserID); strings.HasPrefix(uidStr, "{") {
					var parsedUID struct {
						AgentID string `json:"agent_id"`
					}
					if json.Unmarshal([]byte(uidStr), &parsedUID) == nil {
						agentID = strings.TrimSpace(parsedUID.AgentID)
					}
				}
			}
		}
		if agentID == "" && len(topRaw["labels"]) > 0 {
			var labelObj struct {
				AgentID string `json:"agent_id"`
			}
			if json.Unmarshal(topRaw["labels"], &labelObj) == nil {
				agentID = strings.TrimSpace(labelObj.AgentID)
			}
		}
		if agentID != "" && !strings.Contains(h.sessionKey, agentID) {
			h.sessionKey = h.sessionKey + ":ag:" + agentID
		}
	}
	return h
}

func buildSynthetic10MBPayload(t testing.TB) []byte {
	t.Helper()
	var buf bytes.Buffer
	buf.Grow(10*1024*1024 + 64*1024)
	buf.WriteString(`{"model":"gemini-4-neon","system":"You are a coding assistant with \"escaped\" quotes and \\\\ backslashes.","tools":[{"name":"bash","input_schema":{"type":"object"}}],"messages":[`)
	buf.WriteString(`{"role":"user","content":"First turn prompt with escaped } ] \" braces and \\\"quotes\\\""}`)
	// Fill ~10 MB with ~500 alternating assistant/user turns (~20 KB each).
	chunk := strings.Repeat(`line with escaped \"quote\" and {braces} [brackets] \\ `, 360)
	for i := 0; i < 480; i++ {
		role := "assistant"
		if i%2 == 1 {
			role = "user"
		}
		buf.WriteString(`,{"role":"`)
		buf.WriteString(role)
		buf.WriteString(`","content":"turn `)
		buf.WriteString(strconv.Itoa(i))
		buf.WriteByte(' ')
		buf.WriteString(chunk)
		buf.WriteString(`"}`)
	}
	// Append recent tool_use + tool_result tail items within last <=64 KiB.
	buf.WriteString(`,{"role":"assistant","content":[{"type":"tool_use","id":"call_tail_1","name":"bash","input":{"cmd":"echo \"hi\""}}]}`)
	buf.WriteString(`,{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_tail_1","content":"ok \\\"done\\\""},{"type":"tool_result","tool_use_id":"call_tail_2","content":"ok2"}]}`)
	buf.WriteString(`],"metadata":{"session_id":"sess-10mb-tail","agent_id":"sub-7"}}`)
	return buf.Bytes()
}

func TestW2_ZeroCopyRoutingScannerParity(t *testing.T) {
	big10MB := buildSynthetic10MBPayload(t)
	if len(big10MB) < 9*1024*1024 {
		t.Fatalf("expected >=9MB synthetic payload, got %d bytes", len(big10MB))
	}

	cases := []struct {
		name   string
		method string
		path   string
		hdr    http.Header
		body   []byte
	}{
		{
			name:   "messages_turn1_escaped_quotes_and_braces",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`{"model":"gemini-4-carbon","system":"sys \"quote\" \\\\ {braces}","messages":[{"role":"user","content":"hello } ] \"world\" \\\"!"}]}`),
		},
		{
			name:   "messages_tool_result_escaped_keys_and_nested_agent_uid",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`{"\u006dodel":"gemini-3.8-flash","tools":[{"name":"Read"}],"messages":[{"role":"user","content":"start"},{"role":"assistant","content":[{"type":"tool_use","id":"tu_1"}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":"done \"ok\""},{"type":"tool_result","tool_use_id":"tu_2","content":"ok"}]}],"metadata":{"user_id":"{\"session_id\":\"s-nested\",\"agent_id\":\"ag-9\"}"}}`),
		},
		{
			name:   "openai_chat_system_plus_user_turn1",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   []byte(`{"model":"gemini-4-neon","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"ping"}]}`),
		},
		{
			name:   "openai_chat_tool_continuation_and_call_ids",
			method: http.MethodPost,
			path:   "/v1/chat/completions",
			body:   []byte(`{"model":"gemini-4-neon","prompt_cache_key":"pck-chat-1","messages":[{"role":"user","content":"run"},{"role":"assistant","tool_calls":[{"id":"tc_1","type":"function"}]},{"role":"tool","tool_call_id":"tc_1","content":"out"}]}`),
		},
		{
			name:   "openai_responses_input_array_with_function_call_output",
			method: http.MethodPost,
			path:   "/v1/responses",
			body:   []byte(`{"model":"gemini-4-carbon","instructions":"inst","previous_response_id":"resp_prev_1","input":[{"type":"message","role":"user","content":"hi"},{"type":"function_call_output","call_id":"fc_out_1","output":"42"},{"type":"custom_tool_call_output","call_id":"ct_out_2","output":"ok"}]}`),
		},
		{
			name:   "openai_responses_string_input",
			method: http.MethodPost,
			path:   "/v1/responses",
			body:   []byte(`{"model":"gemini-4-carbon","instructions":"inst","input":"single string prompt"}`),
		},
		{
			name:   "gemini_empty_function_declarations_with_media_relay",
			method: http.MethodPost,
			path:   "/v1beta/models/gemini-4-carbon:streamGenerateContent",
			body:   []byte(`{"systemInstruction":{"parts":[{"text":"sys"}]},"tools":[{"functionDeclarations":[]}],"contents":[{"role":"user","parts":[{"text":"watch"},{"video_url":{"url":"https://example.com/a.mp4"}}]}],"labels":{"session_id":"gem-sess","agent_id":"gem-ag"}}`),
		},
		{
			name:   "gemini_function_response_camel_and_snake",
			method: http.MethodPost,
			path:   "/v1beta/models/gemini-4-carbon:generateContent",
			body:   []byte(`{"tools":[{"function_declarations":[{"name":"f"}]}],"contents":[{"role":"user","parts":[{"text":"q"}]},{"role":"model","parts":[{"functionCall":{"name":"f"}}]},{"role":"user","parts":[{"functionResponse":{"id":"fr_camel_1","name":"f"}},{"function_response":{"id":"fr_snake_2","name":"f"}}]}]}`),
		},
		{
			name:   "synthetic_10mb_payload_metadata_at_end",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   big10MB,
		},
		{
			name:   "malformed_truncated_object",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`{"model":"gemini-4-neon",`),
		},
		{
			name:   "malformed_trailing_comma",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`{"model":"gemini-4-neon",}`),
		},
		{
			name:   "malformed_trailing_garbage",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`{"model":"gemini-4-neon"} trailing`),
		},
		{
			name:   "malformed_mismatched_brackets",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`{"model":"gemini-4-neon","messages":[{]}`),
		},
		{
			name:   "malformed_unclosed_string",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`{"model":"gemini-4-neon`),
		},
		{
			name:   "malformed_non_object_array",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`[1,2,3]`),
		},
		{
			name:   "malformed_bad_literal",
			method: http.MethodPost,
			path:   "/v1/messages",
			body:   []byte(`{"model":"gemini-4-neon","stream":tru}`),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, bytes.NewReader(tc.body))
			if tc.hdr != nil {
				req.Header = tc.hdr.Clone()
			}
			got := extractRequestRoutingHintsV2(req)
			want := legacyExtractRoutingHintsFromRaw(tc.method, tc.path, tc.hdr, tc.body)

			if got.malformedJSON != want.malformedJSON ||
				got.canonicalModel != want.canonicalModel ||
				got.sessionKey != want.sessionKey ||
				got.isContinuation != want.isContinuation ||
				got.isNonUpstream != want.isNonUpstream ||
				got.invalidPathModel != want.invalidPathModel ||
				got.hasTools != want.hasTools ||
				got.needsMediaRelay != want.needsMediaRelay ||
				!reflect.DeepEqual(got.toolResultCallIDs, want.toolResultCallIDs) {
				t.Fatalf("parity mismatch for %s:\n got=%+v\nwant=%+v", tc.name, got, want)
			}
		})
	}
}

type countingReadCloser struct {
	r     io.Reader
	reads atomic.Int32
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	c.reads.Add(1)
	return c.r.Read(p)
}

func (c *countingReadCloser) Close() error { return nil }

func TestW2_RoutingHintsContextCacheAndGzipForwarding(t *testing.T) {
	// 1. Context hint cache: parse ONCE across extractRequestRoutingHintsV2Cached -> extractRequestRoutingHintsV2WithWriter.
	payload := []byte(`{"model":"gemini-4-carbon","prompt_cache_key":"cache-once","messages":[{"role":"user","content":"hi"}]}`)
	rc := &countingReadCloser{r: bytes.NewReader(payload)}
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", rc)
	req.ContentLength = int64(len(payload))

	req, h1 := extractRequestRoutingHintsV2Cached(httptest.NewRecorder(), req)
	readsAfterFirst := rc.reads.Load()
	if readsAfterFirst == 0 || h1.canonicalModel != "gemini-4-carbon" || h1.sessionKey != "pck:cache-once" {
		t.Fatalf("unexpected first cached hints: reads=%d hints=%+v", readsAfterFirst, h1)
	}
	// Replace body with nil/unreadable to prove second call hits context cache without touching body or JSON scanner.
	req.Body = nil
	h2 := extractRequestRoutingHintsV2WithWriter(httptest.NewRecorder(), req)
	if rc.reads.Load() != readsAfterFirst {
		t.Fatalf("expected 0 additional body reads on cached hint hit, got %d -> %d", readsAfterFirst, rc.reads.Load())
	}
	if h2.canonicalModel != h1.canonicalModel || h2.sessionKey != h1.sessionKey || !bytes.Equal(h2.rawBody, payload) {
		t.Fatalf("cached hints mismatch: h1=%+v h2=%+v", h1, h2)
	}

	// 2. Bounded gzip decompression + child proxy request strips Content-Encoding: gzip & matches Content-Length.
	var gzBuf bytes.Buffer
	gzw := gzip.NewWriter(&gzBuf)
	_, _ = gzw.Write(payload)
	_ = gzw.Close()

	gzReq := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(gzBuf.Bytes()))
	gzReq.Header.Set("Content-Encoding", "gzip")
	gzReq.Header.Set("Content-Type", "application/json")
	gzReq.Header.Set("Content-Length", strconv.Itoa(gzBuf.Len()))
	gzReq.Header.Set("Authorization", "Bearer secret-client-key")
	gzReq.Header.Set("X-Forwarded-For", "10.0.0.1")
	gzReq.Header.Set("Connection", "X-Custom-Hop")
	gzReq.Header.Set("X-Custom-Hop", "drop-me")
	gzReq.Header.Set("X-Keep-Me", "preserved")

	gzReq, gzHints := extractRequestRoutingHintsV2Cached(httptest.NewRecorder(), gzReq)
	if gzHints.readErr != nil || gzHints.tooLarge || gzHints.malformedJSON {
		t.Fatalf("gzip routing hints failed: %+v", gzHints)
	}
	if gzHints.canonicalModel != "gemini-4-carbon" || !bytes.Equal(gzHints.rawBody, payload) {
		t.Fatalf("unexpected gzip decoded hints: model=%q body=%q", gzHints.canonicalModel, string(gzHints.rawBody))
	}
	if ce := gzReq.Header.Get("Content-Encoding"); ce != "" {
		t.Fatalf("expected Content-Encoding deleted after gzip decompression, got %q", ce)
	}

	// Even if a caller still has Content-Encoding: gzip on r.Header, buildChildProxyRequest strips it when forwarding rawBody.
	gzReq.Header.Set("Content-Encoding", "gzip")
	outReq, err := buildChildProxyRequest(gzReq, 28902, gzHints.rawBody, "loopback-token")
	if err != nil {
		t.Fatalf("buildChildProxyRequest error: %v", err)
	}
	if outReq.URL.Host != "127.0.0.1:28902" || outReq.ContentLength != int64(len(payload)) {
		t.Fatalf("unexpected outReq target/length: url=%s cl=%d wantCL=%d", outReq.URL.String(), outReq.ContentLength, len(payload))
	}
	if outReq.Header.Get("Content-Encoding") != "" {
		t.Fatalf("expected Content-Encoding stripped on child proxy request, got %q", outReq.Header.Get("Content-Encoding"))
	}
	if outReq.Header.Get("Content-Length") != "" {
		t.Fatalf("expected stale Content-Length header omitted (driven by outReq.ContentLength), got %q", outReq.Header.Get("Content-Length"))
	}
	if outReq.Header.Get("Authorization") != "" || outReq.Header.Get("X-Forwarded-For") != "" || outReq.Header.Get("X-Custom-Hop") != "" {
		t.Fatalf("expected auth/forwarding/hop headers stripped, got %+v", outReq.Header)
	}
	if outReq.Header.Get("x-api-key") != "loopback-token" || outReq.Header.Get("X-Keep-Me") != "preserved" {
		t.Fatalf("expected loopback key and custom header preserved, got %+v", outReq.Header)
	}
	fwdBody, _ := io.ReadAll(outReq.Body)
	if !bytes.Equal(fwdBody, payload) {
		t.Fatalf("expected forwarded decompressed payload, got %q", string(fwdBody))
	}

	// 3. Zip-bomb protection: small compressed payload expanding beyond MaxBodyBytes returns tooLarge=true.
	origMax := MaxBodyBytes
	MaxBodyBytes = 4096
	t.Cleanup(func() { MaxBodyBytes = origMax })

	var bombBuf bytes.Buffer
	gzBomb := gzip.NewWriter(&bombBuf)
	_, _ = gzBomb.Write(bytes.Repeat([]byte("A"), 64*1024))
	_ = gzBomb.Close()

	bombReq := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(bombBuf.Bytes()))
	bombReq.Header.Set("Content-Encoding", "gzip")
	bombHints := extractRequestRoutingHintsV2WithWriter(httptest.NewRecorder(), bombReq)
	if !bombHints.tooLarge {
		t.Fatalf("expected zip-bomb to set tooLarge=true, got %+v", bombHints)
	}
}

func TestW2_DashboardVersionSplitChildTTLPeerTTLCgroupCacheAndUI(t *testing.T) {
	// 1. Constants check.
	if dashCacheChildIdleTTL != 300*time.Second {
		t.Fatalf("expected dashCacheChildIdleTTL=300s, got %v", dashCacheChildIdleTTL)
	}
	if peerFetchFreshTTL != 3500*time.Millisecond {
		t.Fatalf("expected peerFetchFreshTTL=3.5s, got %v", peerFetchFreshTTL)
	}
	if cgroupMemCacheTTL != time.Second {
		t.Fatalf("expected cgroupMemCacheTTL=1s, got %v", cgroupMemCacheTTL)
	}

	// 2. Cgroup 1s atomic cache: seeding cache prevents re-reading within 1s, while readCgroupMemoryStatusFresh updates it.
	cgroupMemReaderMu.RLock()
	hasOverride := cgroupMemReaderOverride != nil
	cgroupMemReaderMu.RUnlock()
	if !hasOverride {
		sentinel := CgroupMemoryStatus{Version: 2, LimitBytes: 123456789, WorkingSetBytes: 12345678, UsagePct: 10.0, HasLiveUsage: true}
		cgroupMemCache.Store(&cachedCgroupMemStatus{status: sentinel, readAt: time.Now()})
		t.Cleanup(func() { cgroupMemCache.Store(nil) })
		got := readCgroupMemoryStatus()
		if got.LimitBytes != sentinel.LimitBytes || got.WorkingSetBytes != sentinel.WorkingSetBytes {
			t.Fatalf("expected readCgroupMemoryStatus to serve 1s atomic cache, got %+v", got)
		}
		// Expired (>1s) cache entry triggers fresh read.
		cgroupMemCache.Store(&cachedCgroupMemStatus{status: sentinel, readAt: time.Now().Add(-1100 * time.Millisecond)})
		gotExpired := readCgroupMemoryStatus()
		if gotExpired.LimitBytes == sentinel.LimitBytes && gotExpired.WorkingSetBytes == sentinel.WorkingSetBytes {
			t.Fatalf("expected >1s expired cache entry to refresh from live cgroup/meminfo")
		}
	}

	// 3. Version-split dashboard cache: convVersion bump MUST NOT bust dashCachedAnnotated, while TurnsAndUsageVersion DOES.
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "dash-w2.db")
	origStore := GlobalStore
	st := &StateStore{}
	st.Init(dbPath)
	if !st.IsReady() {
		t.Fatalf("StateStore Init failed for %s", dbPath)
	}
	GlobalStore = st
	t.Cleanup(func() {
		GlobalStore = origStore
		st.Close()
		dashStepsCacheMu.Lock()
		dashCachedDBPath = ""
		dashCachedAnnotated = nil
		dashStepsCacheMu.Unlock()
	})

	gw := NewGatewayServerWithDeps(nil, st)
	defer gw.Close()
	_ = BuildDashboardPayload(gw, false)
	dashStepsCacheMu.Lock()
	gen1 := dashCachedGen
	ver1 := dashCachedVer
	dashStepsCacheMu.Unlock()
	if gen1 == 0 || ver1 != st.TurnsAndUsageVersion() {
		t.Fatalf("expected dashCachedVer=%d to track TurnsAndUsageVersion=%d (gen=%d)", ver1, st.TurnsAndUsageVersion(), gen1)
	}

	// Bump convVersion via conversation snapshot write (simulating 10ms session snapshot).
	sess := NewAcpProjectSessionWithStore("conv-snap-only", tmp, "sys", "cli", st)
	sess.SessionID = "11111111-1111-4111-8111-111111111111"
	st.UpsertSession(sess)
	st.Flush()
	if st.TurnsAndUsageVersion() != ver1 {
		t.Fatalf("expected TurnsAndUsageVersion unchanged by session snapshot: %d -> %d", ver1, st.TurnsAndUsageVersion())
	}

	_ = BuildDashboardPayload(gw, false)
	dashStepsCacheMu.Lock()
	gen2 := dashCachedGen
	dashStepsCacheMu.Unlock()
	if gen2 != gen1 {
		t.Fatalf("expected 10ms session snapshot NOT to bust dashCachedAnnotated (gen %d -> %d)", gen1, gen2)
	}

	// Now insert a real turn -> bumps TurnsVersion -> MUST rebuild dashCachedAnnotated.
	st.InsertTurn("conv-snap-only", TurnHistoryEntry{
		SessionID:     sess.SessionID,
		CompletedAtMs: time.Now().UnixMilli(),
		Ts:            time.Now().UTC().Format(time.RFC3339),
	})
	st.Flush()
	_ = BuildDashboardPayload(gw, false)
	dashStepsCacheMu.Lock()
	gen3 := dashCachedGen
	dashStepsCacheMu.Unlock()
	if gen3 <= gen2 {
		t.Fatalf("expected real turn insert to invalidate dashCachedAnnotated (gen %d -> %d)", gen2, gen3)
	}

	// 4. Dashboard HTML checks: cache: 'no-cache', adaptive setTimeout, zero em-dash/en-dash/emoji.
	htmlBytes, err := os.ReadFile(filepath.Join("webui", "dashboard.html"))
	if err != nil {
		t.Fatalf("read webui/dashboard.html: %v", err)
	}
	html := string(htmlBytes)
	if !strings.Contains(html, "api/dashboard' + (force ? '?refresh=1' : ''), { credentials: 'same-origin', cache: 'no-cache' }") {
		t.Fatal("dashboard.html must use cache: 'no-cache' on /api/dashboard fetch")
	}
	if strings.Contains(html, "setInterval(() => { if (state.auto && !document.hidden) load(false, true); }, 2500)") {
		t.Fatal("dashboard.html must replace fixed 2500ms setInterval with adaptive setTimeout")
	}
	for _, needle := range []string{"getAdaptivePollIntervalMs", "scheduleNextAutoPoll", "15000", "5000", "2500", "visibilitychange", "refreshFollowupTimer", "function toggleAuto()"} {
		if !strings.Contains(html, needle) {
			t.Fatalf("dashboard.html missing expected adaptive polling symbol %q", needle)
		}
	}
	for idx, r := range html {
		if r == '\u2014' || r == '\u2013' {
			t.Fatalf("dashboard.html contains forbidden dash U+%04X at byte %d", r, idx)
		}
		if (r >= 0x1F300 && r <= 0x1FAFF) || (r >= 0x2600 && r <= 0x26FF) || (r >= 0x2700 && r <= 0x27BF) {
			t.Fatalf("dashboard.html contains forbidden emoji U+%04X at byte %d", r, idx)
		}
		_ = unicode.IsPrint(r)
	}
}

type flushCountingRecorder struct {
	*httptest.ResponseRecorder
	flushes atomic.Int32
}

func (f *flushCountingRecorder) Flush() {
	f.flushes.Add(1)
	f.ResponseRecorder.Flush()
}

func TestW2_ChildTransportOutReqSSEFlushAndTailPrefilter(t *testing.T) {
	// 1. Child http.Transport tuning check.
	tr := newChildWorkerTransport()
	if tr.WriteBufferSize != 64*1024 || tr.ReadBufferSize != 32*1024 || tr.MaxIdleConnsPerHost != 32 || tr.DialContext == nil || tr.Proxy != nil || !tr.DisableCompression {
		t.Fatalf("unexpected child transport config: write=%d read=%d maxIdlePerHost=%d dial=%v proxy=%v noComp=%v",
			tr.WriteBufferSize, tr.ReadBufferSize, tr.MaxIdleConnsPerHost, tr.DialContext != nil, tr.Proxy != nil, tr.DisableCompression)
	}

	// 2. streamProxyBodyAndRecordOutcome flushes ONLY when trackSSE is true.
	recNonSSE := &flushCountingRecorder{ResponseRecorder: httptest.NewRecorder()}
	ok, sc, _, _ := streamProxyBodyAndRecordOutcome(recNonSSE, io.NopCloser(strings.NewReader(`{"id":"msg_1","content":"hello"}`)), false)
	if !ok || sc != http.StatusOK || recNonSSE.flushes.Load() != 0 {
		t.Fatalf("expected 0 Flush calls for non-SSE response, got ok=%v sc=%d flushes=%d", ok, sc, recNonSSE.flushes.Load())
	}

	recSSE := &flushCountingRecorder{ResponseRecorder: httptest.NewRecorder()}
	ok, sc, _, _ = streamProxyBodyAndRecordOutcome(recSSE, io.NopCloser(strings.NewReader("event: message_delta\ndata: {\"delta\":{\"text\":\"ok\"}}\n\n")), true)
	if !ok || sc != http.StatusOK || recSSE.flushes.Load() == 0 {
		t.Fatalf("expected >=1 Flush call for SSE response, got ok=%v sc=%d flushes=%d", ok, sc, recSSE.flushes.Load())
	}

	// 3. inspectStreamTailForUpstreamError prefilter ignores code prose mentioning error/failed.
	proseTail := []byte("event: content_block_delta\ndata: {\"delta\":{\"text\":\"if err != nil { return fmt.Errorf(\\\"failed to handle error\\\") }\"}}\n\n")
	if streamTailMayContainUpstreamError(proseTail) {
		t.Fatalf("expected prefilter to skip code prose containing error/failed")
	}
	if failed, _, _, _ := inspectStreamTailForUpstreamError(proseTail); failed {
		t.Fatalf("expected no upstream error on prose tail")
	}

	// 4. Prefilter & parser still catch all genuine structured error frames.
	errorTails := []struct {
		name   string
		tail   string
		wantSC int
	}{
		{
			name:   "sse_event_error_429",
			tail:   "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"429 quota exhausted\"}}\n\n",
			wantSC: http.StatusTooManyRequests,
		},
		{
			name:   "sse_event_response_failed",
			tail:   "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"upstream overloaded 529\"}}}\n\n",
			wantSC: 529,
		},
		{
			name:   "spaced_json_error_key",
			tail:   "{\"error\" : {\"code\": 429, \"status\": \"RESOURCE_EXHAUSTED\", \"message\": \"rate limit\"}}",
			wantSC: http.StatusTooManyRequests,
		},
		{
			name:   "status_failed_envelope",
			tail:   "{\"status\" : \"failed\", \"response\": {\"error\": {\"type\": \"api_error\", \"message\": \"session_init_failed\"}}}",
			wantSC: http.StatusBadGateway,
		},
	}
	for _, tc := range errorTails {
		t.Run(tc.name, func(t *testing.T) {
			if !streamTailMayContainUpstreamError([]byte(tc.tail)) {
				t.Fatalf("expected prefilter hit for %s", tc.name)
			}
			failed, sc, _, _ := inspectStreamTailForUpstreamError([]byte(tc.tail))
			if !failed || sc != tc.wantSC {
				t.Fatalf("inspectStreamTailForUpstreamError(%s) = (failed=%v, sc=%d), want (true, %d)", tc.name, failed, sc, tc.wantSC)
			}
		})
	}
}

func TestW2_CachedCallerAuthAndEventDrivenWorkerSlots(t *testing.T) {
	// 1. Cached resolvedCallerAuth in r.Context() bypasses GlobalClientKeys lookup in routing/scheduling.
	tmp := t.TempDir()
	am := NewAccountManager()
	am.mu.Lock()
	am.filePath = filepath.Join(tmp, "accounts.json")
	am.baseDataDir = tmp
	am.accounts = []AccountProfile{
		{ID: "primary", Label: "Primary", Primary: true, Enabled: true},
		{ID: "sub-1", Label: "Sub 1", Enabled: true},
	}
	am.groups = []AccountGroup{
		{ID: "grp-a", Label: "Group A"},
	}
	am.accounts[1].Groups = []string{"grp-a"}
	am.mu.Unlock()

	// Attach resolvedCallerAuth for a group-scoped client key WITHOUT storing it in GlobalClientKeys.
	authGrp := &resolvedCallerAuth{
		rawKey:       "agyk_synthetic_cached_key",
		scopeDigest:  "deadbeef",
		kind:         callerAuthClientKey,
		hasClientKey: true,
		clientKey: ClientAPIKey{
			ID:      "ck-1",
			Scope:   ClientKeyScopeGroup,
			ScopeID: "grp-a",
		},
	}
	reqGrp := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	reqGrp = reqGrp.WithContext(withResolvedCallerAuth(reqGrp.Context(), authGrp))

	if d := callerKeyScopeDigest(reqGrp); d != "deadbeef" {
		t.Fatalf("expected cached scopeDigest deadbeef, got %q", d)
	}
	grp, explicit, grpErr := am.ResolveGroupScope(reqGrp)
	if grpErr != nil || !explicit || grp == nil || grp.ID != "grp-a" {
		t.Fatalf("expected ResolveGroupScope from cached auth -> grp-a, got grp=%+v explicit=%v err=%v", grp, explicit, grpErr)
	}
	// Group-bound client key must still reject conflicting X-Agy-Account header via cached auth.
	reqGrp.Header.Set("X-Agy-Account", "sub-1")
	_, _, expFlag, expErr := am.ResolveExplicitAccount(reqGrp)
	if !expFlag || expErr == nil {
		t.Fatalf("expected cached group-bound client key to reject X-Agy-Account override, got explicit=%v err=%v", expFlag, expErr)
	}

	// Global client key must reject X-Agy-Group via cached auth.
	authGlobal := &resolvedCallerAuth{
		rawKey:       "agyk_synthetic_global",
		scopeDigest:  "cafebabe",
		kind:         callerAuthClientKey,
		hasClientKey: true,
		clientKey:    ClientAPIKey{ID: "ck-g", Scope: ClientKeyScopeGlobal},
	}
	reqGlobal := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	reqGlobal.Header.Set("X-Agy-Group", "grp-a")
	reqGlobal = reqGlobal.WithContext(withResolvedCallerAuth(reqGlobal.Context(), authGlobal))
	if _, expG, errG := am.ResolveGroupScope(reqGlobal); !expG || errG == nil {
		t.Fatalf("expected cached global client key to reject X-Agy-Group, got explicit=%v err=%v", expG, errG)
	}

	// 2. Event-driven worker-slot skip under low load (reconciling over HTTP at most once per 60s).
	var slotHTTPCount atomic.Int32
	var childLiveWorkers atomic.Int32
	childLiveWorkers.Store(1)
	childSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/internal/worker-slots" {
			slotHTTPCount.Add(1)
			_ = json.NewEncoder(w).Encode(WorkerSlotsSnapshot{
				LiveWorkers:        int(childLiveWorkers.Load()),
				LogicalSessions:    2,
				HibernatedSessions: 1,
				Candidates:         []WorkerSlotCandidate{},
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer childSrv.Close()
	_, portStr, _ := net.SplitHostPort(childSrv.Listener.Addr().String())
	childPort, _ := strconv.Atoi(portStr)

	t.Setenv("AGY_GLOBAL_IDLE_TARGET", "6")
	t.Setenv("AGY_GLOBAL_BURST_MAX_LIVE_WORKERS", "10")
	gwcfg.Reload()
	t.Cleanup(func() { gwcfg.Reload() })

	var fakeMemPct atomic.Int64
	fakeMemPct.Store(30) // 30% (< 60%)
	restoreMem := setCgroupMemoryReaderForTest(func() CgroupMemoryStatus {
		pct := float64(fakeMemPct.Load())
		return CgroupMemoryStatus{
			Version:         2,
			LimitBytes:      10 * 1024 * 1024 * 1024,
			WorkingSetBytes: int64(pct / 100.0 * float64(10*1024*1024*1024)),
			UsagePct:        pct,
			HasLiveUsage:    true,
		}
	})
	defer restoreMem()

	govAM := NewAccountManager()
	govAM.mu.Lock()
	govAM.filePath = filepath.Join(tmp, "gov-accounts.json")
	govAM.baseDataDir = tmp
	govAM.accounts = []AccountProfile{
		{ID: "primary", Primary: true, Enabled: true},
		{ID: "sub-1", Enabled: true},
	}
	govAM.workers = map[string]*accountWorkerProc{
		"sub-1": {id: "sub-1", dashPort: childPort, gwPort: childPort, done: make(chan struct{}), healthyAt: time.Now()},
	}
	govAM.mu.Unlock()
	govAM.primaryGatewayOverride = NewGatewayServer()
	defer govAM.primaryGatewayOverride.Close()

	t0 := time.Now().Truncate(time.Second)
	// Tick 1: initial reconcile performs 1 HTTP GET /api/internal/worker-slots.
	res1 := govAM.runGlobalMemoryGovernorTick(t0)
	if slotHTTPCount.Load() != 1 || res1.TotalLiveWorkersBefore != 1 {
		t.Fatalf("tick 1 expected 1 HTTP reconcile and live=1, got http=%d live=%d", slotHTTPCount.Load(), res1.TotalLiveWorkersBefore)
	}

	// Ticks at +5s, +15s, +30s under low load (live=1 <= idleTarget=6, mem=30% < 60%): ZERO HTTP calls!
	govAM.RecordLocalSlotHint("sub-1", 2, false, t0.Add(4*time.Second))
	res2 := govAM.runGlobalMemoryGovernorTick(t0.Add(5 * time.Second))
	if slotHTTPCount.Load() != 1 || res2.TotalLiveWorkersBefore != 2 {
		t.Fatalf("tick +5s expected 0 new HTTP calls and live=2 from X-Agy-Slot-Usage, got http=%d live=%d", slotHTTPCount.Load(), res2.TotalLiveWorkersBefore)
	}
	_ = govAM.runGlobalMemoryGovernorTick(t0.Add(25 * time.Second))
	if slotHTTPCount.Load() != 1 {
		t.Fatalf("tick +25s expected 0 new HTTP calls under low load, got http=%d", slotHTTPCount.Load())
	}

	// X-Agy-Slot-Usage reports live=7 > idleTarget=6 -> next tick MUST immediately fan out over HTTP!
	govAM.RecordLocalSlotHint("sub-1", 7, false, t0.Add(28*time.Second))
	_ = govAM.runGlobalMemoryGovernorTick(t0.Add(30 * time.Second))
	if slotHTTPCount.Load() != 2 {
		t.Fatalf("tick +30s with live=7 > idleTarget=6 must trigger HTTP fan-out, got http=%d", slotHTTPCount.Load())
	}

	// Memory rises to 65% (>= 60%) -> next tick MUST immediately fan out over HTTP!
	fakeMemPct.Store(65)
	_ = govAM.runGlobalMemoryGovernorTick(t0.Add(35 * time.Second))
	if slotHTTPCount.Load() != 3 {
		t.Fatalf("tick +35s with mem=65%% >= 60%% must trigger HTTP fan-out, got http=%d", slotHTTPCount.Load())
	}

	// Back to low load (mem=30%, live=1) -> skipped until >= 60s after last reconcile (t0+35s)!
	fakeMemPct.Store(30)
	_ = govAM.runGlobalMemoryGovernorTick(t0.Add(90 * time.Second))
	if slotHTTPCount.Load() != 3 {
		t.Fatalf("tick +90s (55s since reconcile) expected skip, got http=%d", slotHTTPCount.Load())
	}
	_ = govAM.runGlobalMemoryGovernorTick(t0.Add(96 * time.Second))
	if slotHTTPCount.Load() != 4 {
		t.Fatalf("tick +96s (61s since reconcile) must trigger 60s periodic reconcile, got http=%d", slotHTTPCount.Load())
	}
}

func TestW2_SharedWafRulesEnvAndPrompt429Isolation(t *testing.T) {
	// 1. buildAccountWorkerEnvEx explicitly passes AGY_WAF_RULES_FILE=EffectiveWafRulesFile().
	tmp := t.TempDir()
	sharedWafPath := filepath.Join(tmp, "shared_waf_rewrite_rules.json")
	origWafFile := WafRewriteRulesFile
	WafRewriteRulesFile = sharedWafPath
	t.Cleanup(func() { WafRewriteRulesFile = origWafFile })

	env := buildAccountWorkerEnvEx(
		AccountProfile{ID: "sub-1", Label: "Sub 1"},
		filepath.Join(tmp, "accounts", "sub-1"),
		"",
		"512MiB",
		28902, 28903, 4, 6, 8, 12, 18891, false,
	)
	wantKV := "AGY_WAF_RULES_FILE=" + sharedWafPath
	foundWafEnv := false
	for _, kv := range env {
		if kv == wantKV {
			foundWafEnv = true
			break
		}
	}
	if !foundWafEnv {
		t.Fatalf("expected buildAccountWorkerEnvEx to contain %q", wantKV)
	}

	// 2. X-Agy-Waf-Prompt-429 isolation in TryRouteAPIRequestWithFinish.
	var acc1Hits, acc2Hits atomic.Int32
	var acc1SendWafPromptHeader atomic.Bool
	acc1SendWafPromptHeader.Store(true)

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acc1Hits.Add(1)
		if acc1SendWafPromptHeader.Load() {
			StampWafPrompt429Header(w.Header())
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"type":"error","error":{"type":"rate_limit_error","message":"prompt rejected by upstream WAF 429"}}`))
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acc2Hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg_ok","content":[{"type":"text","text":"healthy"}]}`))
	}))
	defer srv2.Close()

	_, p1Str, _ := net.SplitHostPort(srv1.Listener.Addr().String())
	_, p2Str, _ := net.SplitHostPort(srv2.Listener.Addr().String())
	p1, _ := strconv.Atoi(p1Str)
	p2, _ := strconv.Atoi(p2Str)

	failoverOn := true
	am := NewAccountManager()
	am.mu.Lock()
	am.filePath = filepath.Join(tmp, "waf-accounts.json")
	am.baseDataDir = tmp
	am.routing = AccountPoolConfig{
		Strategy:          RouteStrategyFillFirst,
		PreStreamFailover: &failoverOn,
		MaxFailoverHops:   2,
	}
	am.accounts = []AccountProfile{
		{ID: "primary", Label: "Primary", Primary: true, Enabled: false, AllowedModels: []string{"*"}},
		{ID: "sub-1", Label: "Sub 1", Enabled: true, Priority: 1, AllowedModels: []string{"*"}},
		{ID: "sub-2", Label: "Sub 2", Enabled: true, Priority: 2, AllowedModels: []string{"*"}},
	}
	am.workers = map[string]*accountWorkerProc{
		"sub-1": {id: "sub-1", gwPort: p1, dashPort: p1, transport: newChildWorkerTransport(), done: make(chan struct{}), healthyAt: time.Now()},
		"sub-2": {id: "sub-2", gwPort: p2, dashPort: p2, transport: newChildWorkerTransport(), done: make(chan struct{}), healthyAt: time.Now()},
	}
	am.mu.Unlock()

	hasActiveCooldown := func(accID, modelID string) bool {
		_, coolMap := am.snapshotRoutingHealth(am.ListAccounts(), modelID, time.Now())
		st, ok := coolMap[accID]
		return ok && st.cooling
	}

	// Seed dummy OAuth tokens so HasOAuthToken returns true for sub-1 and sub-2.
	for _, id := range []string{"sub-1", "sub-2"} {
		tokPath := am.AccountTokenPath(id)
		if err := os.MkdirAll(filepath.Dir(tokPath), 0o700); err != nil {
			t.Fatalf("mkdir oauth dir: %v", err)
		}
		if err := os.WriteFile(tokPath, []byte(`{"access_token":"dummy-oauth-token-for-w2-test"}`), 0o600); err != nil {
			t.Fatalf("write oauth token: %v", err)
		}
	}

	// Case A: Child sub-1 returns 429 WITH X-Agy-Waf-Prompt-429: 1.
	// Must NOT poison sub-1 cooldown, MUST NOT failover-hop to sub-2, and MUST strip header from client response.
	bodyBytes := []byte(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"bad prompt"}]}`)
	reqA := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(bodyBytes))
	recA := httptest.NewRecorder()
	_, _, finishA, handledA := am.TryRouteAPIRequestWithFinish(recA, reqA)
	finishA()

	if !handledA || recA.Code != http.StatusTooManyRequests {
		t.Fatalf("Case A expected handled=true status=429, got handled=%v status=%d", handledA, recA.Code)
	}
	if recA.Header().Get(internalWafPrompt429Header) != "" {
		t.Fatalf("expected %s stripped from client response, got %q", internalWafPrompt429Header, recA.Header().Get(internalWafPrompt429Header))
	}
	if acc1Hits.Load() != 1 || acc2Hits.Load() != 0 {
		t.Fatalf("expected 1 hit on sub-1 and 0 failover hops to sub-2, got acc1=%d acc2=%d", acc1Hits.Load(), acc2Hits.Load())
	}
	if hasActiveCooldown("sub-1", "gemini-4-neon") {
		t.Fatalf("expected NO account cooldown poisoning on X-Agy-Waf-Prompt-429")
	}

	// Case B (control): Child sub-1 returns normal 429 WITHOUT X-Agy-Waf-Prompt-429.
	// MUST poison sub-1 cooldown AND failover-hop to healthy sub-2!
	acc1SendWafPromptHeader.Store(false)
	reqB := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(bodyBytes))
	recB := httptest.NewRecorder()
	_, _, finishB, handledB := am.TryRouteAPIRequestWithFinish(recB, reqB)
	finishB()

	if !handledB || recB.Code != http.StatusOK {
		t.Fatalf("Case B control expected failover to sub-2 returning 200, got handled=%v status=%d", handledB, recB.Code)
	}
	if acc1Hits.Load() != 2 || acc2Hits.Load() != 1 {
		t.Fatalf("Case B control expected acc1=2 acc2=1, got acc1=%d acc2=%d", acc1Hits.Load(), acc2Hits.Load())
	}
	if !hasActiveCooldown("sub-1", "gemini-4-neon") {
		t.Fatalf("Case B control expected sub-1 cooldown to be set on normal 429")
	}

	// 3. Primary routeOutcomeWriter strips X-Agy-Waf-Prompt-429 and sets wafPrompt429 flag.
	recP := httptest.NewRecorder()
	ow := &routeOutcomeWriter{ResponseWriter: recP}
	StampWafPrompt429Header(ow.Header())
	ow.WriteHeader(http.StatusTooManyRequests)
	if !ow.wafPrompt429.Load() {
		t.Fatal("expected routeOutcomeWriter to record wafPrompt429=true")
	}
	if recP.Header().Get(internalWafPrompt429Header) != "" {
		t.Fatalf("expected routeOutcomeWriter to strip %s from client response", internalWafPrompt429Header)
	}
}

func BenchmarkW2_ZeroCopyRoutingScanner10MB(b *testing.B) {
	payload := buildSynthetic10MBPayload(b)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := withPreReadBody(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), payload)
		h := extractRequestRoutingHintsV2(req)
		if h.malformedJSON || h.canonicalModel != "gemini-4-neon" || len(h.toolResultCallIDs) != 2 {
			b.Fatalf("unexpected hints: %+v", h)
		}
	}
}

func BenchmarkW2_LegacyUnmarshalRouting10MB(b *testing.B) {
	payload := buildSynthetic10MBPayload(b)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h := legacyExtractRoutingHintsFromRaw(http.MethodPost, "/v1/messages", nil, payload)
		if h.malformedJSON || h.canonicalModel != "gemini-4-neon" || len(h.toolResultCallIDs) != 2 {
			b.Fatalf("unexpected legacy hints: %+v", h)
		}
	}
}

func BenchmarkW2_StreamTailPrefilterProse(b *testing.B) {
	prose := []byte("event: content_block_delta\ndata: {\"delta\":{\"text\":\"if err != nil { return fmt.Errorf(\\\"failed to handle error in worker\\\") }\"}}\n\n")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if failed, _, _, _ := inspectStreamTailForUpstreamError(prose); failed {
			b.Fatal("unexpected error on prose")
		}
	}
}

func TestW201B1_OversizedAndParallelTailToolResults(t *testing.T) {
	t.Run("Single400KiBTrailingToolResult", func(t *testing.T) {
		bigContent := strings.Repeat("A", 400*1024)
		var buf bytes.Buffer
		buf.Grow(len(bigContent) + 1024)
		buf.WriteString(`{"model":"gemini-4-neon","messages":[`)
		buf.WriteString(`{"role":"user","content":"read huge file"},`)
		buf.WriteString(`{"role":"assistant","content":[{"type":"tool_use","id":"call_400k","name":"Read","input":{"path":"/tmp/big"}}]},`)
		buf.WriteString(`{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_400k","content":"`)
		buf.WriteString(bigContent)
		buf.WriteString(`"}]}]}`)
		raw := buf.Bytes()

		req := withPreReadBody(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), raw)
		got := extractRequestRoutingHintsV2(req)
		want := legacyExtractRoutingHintsFromRaw(http.MethodPost, "/v1/messages", nil, raw)

		if got.malformedJSON {
			t.Fatal("unexpected malformedJSON on 400 KiB trailing tool_result")
		}
		if !got.hasTools {
			t.Fatal("expected hasTools=true for 400 KiB trailing tool_result")
		}
		wantIDs := []string{"call_400k"}
		if !reflect.DeepEqual(got.toolResultCallIDs, wantIDs) {
			t.Fatalf("toolResultCallIDs = %v, want %v", got.toolResultCallIDs, wantIDs)
		}
		if got.hasTools != want.hasTools || !reflect.DeepEqual(got.toolResultCallIDs, want.toolResultCallIDs) {
			t.Fatalf("scanner diverged from legacy: got (hasTools=%v ids=%v) want (hasTools=%v ids=%v)",
				got.hasTools, got.toolResultCallIDs, want.hasTools, want.toolResultCallIDs)
		}
	})

	t.Run("TwoParallel70KiBToolRoleItems", func(t *testing.T) {
		chunk70K := strings.Repeat("B", 70*1024)
		var buf bytes.Buffer
		buf.Grow(2*len(chunk70K) + 2048)
		buf.WriteString(`{"model":"gemini-4-neon","messages":[`)
		buf.WriteString(`{"role":"user","content":"run two reads"},`)
		buf.WriteString(`{"role":"assistant","tool_calls":[{"id":"call_par_1","type":"function"},{"id":"call_par_2","type":"function"}]},`)
		buf.WriteString(`{"role":"tool","tool_call_id":"call_par_1","content":"`)
		buf.WriteString(chunk70K)
		buf.WriteString(`"},{"role":"tool","tool_call_id":"call_par_2","content":"`)
		buf.WriteString(chunk70K)
		buf.WriteString(`"}]}`)
		raw := buf.Bytes()

		req := withPreReadBody(httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), raw)
		got := extractRequestRoutingHintsV2(req)
		want := legacyExtractRoutingHintsFromRaw(http.MethodPost, "/v1/chat/completions", nil, raw)

		if got.malformedJSON {
			t.Fatal("unexpected malformedJSON on 2 parallel 70 KiB tool items")
		}
		if !got.hasTools {
			t.Fatal("expected hasTools=true for 2 parallel 70 KiB tool items")
		}
		wantIDs := []string{"call_par_2", "call_par_1"}
		if !reflect.DeepEqual(got.toolResultCallIDs, wantIDs) {
			t.Fatalf("toolResultCallIDs = %v, want %v", got.toolResultCallIDs, wantIDs)
		}
		if got.hasTools != want.hasTools || !reflect.DeepEqual(got.toolResultCallIDs, want.toolResultCallIDs) {
			t.Fatalf("scanner diverged from legacy: got (hasTools=%v ids=%v) want (hasTools=%v ids=%v)",
				got.hasTools, got.toolResultCallIDs, want.hasTools, want.toolResultCallIDs)
		}
	})

	t.Run("SixteenParallel10KiBToolItemsAllCaptured", func(t *testing.T) {
		chunk10K := strings.Repeat("C", 10*1024)
		var buf bytes.Buffer
		buf.Grow(16*len(chunk10K) + 4096)
		buf.WriteString(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"parallel batch"}`)
		for i := 1; i <= 16; i++ {
			buf.WriteString(`,{"role":"tool","tool_call_id":"call_batch_`)
			buf.WriteString(strconv.Itoa(i))
			buf.WriteString(`","content":"`)
			buf.WriteString(chunk10K)
			buf.WriteString(`"}`)
		}
		buf.WriteString(`]}`)
		raw := buf.Bytes()

		req := withPreReadBody(httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil), raw)
		got := extractRequestRoutingHintsV2(req)
		if !got.hasTools {
			t.Fatal("expected hasTools=true for 16 parallel 10 KiB tool items")
		}
		if len(got.toolResultCallIDs) != 16 {
			t.Fatalf("expected all 16 call IDs captured, got %d: %v", len(got.toolResultCallIDs), got.toolResultCallIDs)
		}
		if got.toolResultCallIDs[0] != "call_batch_16" || got.toolResultCallIDs[15] != "call_batch_1" {
			t.Fatalf("unexpected call ID order: first=%q last=%q", got.toolResultCallIDs[0], got.toolResultCallIDs[15])
		}
	})
}

func TestW2C03_PrimaryDirectAndChildPostHeartbeatWaf429Isolation(t *testing.T) {
	t.Run("PrimaryDirectWaf429SkipsCooldownAndDoesNotLeakHeader", func(t *testing.T) {
		tmp := t.TempDir()
		am := NewAccountManager()
		am.mu.Lock()
		am.filePath = filepath.Join(tmp, "primary-waf-accounts.json")
		am.baseDataDir = tmp
		am.accounts = []AccountProfile{
			{ID: "primary", Label: "Primary", Primary: true, Enabled: true, Priority: 1, AllowedModels: []string{"*"}},
		}
		am.mu.Unlock()

		origGAM := GlobalAccountManager
		GlobalAccountManager = am
		t.Cleanup(func() { GlobalAccountManager = origGAM })

		hasActiveCooldown := func(accID, modelID string) bool {
			_, coolMap := am.snapshotRoutingHealth(am.ListAccounts(), modelID, time.Now())
			st, ok := coolMap[accID]
			return ok && st.cooling
		}

		// Case 1: Primary direct 429 with wafPrompt429 marked in context -> MUST NOT poison Primary cooldown
		// and MUST NOT stamp internal WAF headers onto external client response.
		body := []byte(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"waf trigger"}]}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		routedReq, routedW, finish, handled := am.TryRouteAPIRequestWithFinish(rec, req)
		if handled {
			t.Fatal("expected primary direct execution (handled=false)")
		}
		wafCtx, wafFlag := ensureWafPrompt429Flag(routedReq.Context())
		routedReq = routedReq.WithContext(wafCtx)
		markWafPrompt429InContext(wafCtx)
		if !wafFlag.Load() {
			t.Fatal("expected wafFlag true after markWafPrompt429InContext")
		}
		recordPrimaryDirectOutcome(routedReq, http.StatusTooManyRequests, "rate_limit_error", "120", "RESOURCE_EXHAUSTED 429")
		meta, okMeta := routedAccountMetaFromRequest(routedReq)
		if !okMeta || !meta.outcomeRecorded.Load() {
			t.Fatal("expected meta.outcomeRecorded CAS-set to true so wrapPrimaryExecution finish() also skips RecordAccountOutcome")
		}
		if isChildAccountWorker() {
			StampWafPrompt429Header(routedW.Header())
		}
		routedW.Header().Set("Content-Type", "application/json")
		routedW.WriteHeader(http.StatusTooManyRequests)
		_, _ = routedW.Write([]byte(`{"type":"error","error":{"type":"rate_limit_error","message":"RESOURCE_EXHAUSTED 429"}}`))
		finish()

		if hasActiveCooldown("primary", "gemini-4-neon") {
			t.Fatal("Primary cooldown MUST NOT be poisoned on prompt-specific WAF 429")
		}
		if got := rec.Header().Get(internalWafPrompt429Header); got != "" {
			t.Fatalf("external client MUST NOT receive %s, got %q", internalWafPrompt429Header, got)
		}
		if got := rec.Header().Get(internalWafPrompt429FinalHeader); got != "" {
			t.Fatalf("external client MUST NOT receive %s, got %q", internalWafPrompt429FinalHeader, got)
		}

		// Case 2 (control): Primary direct normal 429 without wafPrompt429 in context MUST poison cooldown.
		reqCtrl := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(body))
		recCtrl := httptest.NewRecorder()
		routedCtrl, wCtrl, finishCtrl, handledCtrl := am.TryRouteAPIRequestWithFinish(recCtrl, reqCtrl)
		if handledCtrl {
			t.Fatal("expected primary direct execution for control")
		}
		recordPrimaryDirectOutcome(routedCtrl, http.StatusTooManyRequests, "rate_limit_error", "120", "RESOURCE_EXHAUSTED 429")
		wCtrl.WriteHeader(http.StatusTooManyRequests)
		finishCtrl()
		if !hasActiveCooldown("primary", "gemini-4-neon") {
			t.Fatal("control: expected Primary cooldown to be set on normal non-WAF 429")
		}
	})

	t.Run("ChildPostSSEHeartbeatWaf429TrailerAndPreHeaderNoCollision", func(t *testing.T) {
		tmp := t.TempDir()
		gs := NewGatewayServerWithDeps(nil, &StateStore{})
		defer gs.Close()

		var acc1Hits, acc2Hits atomic.Int32
		// mode: 0 = post-SSE-heartbeat WAF 429 (trailer), 1 = pre-header WAF 429 (initial header),
		// 2 = post-SSE-heartbeat normal 429 (control, no WAF signal).
		var mode atomic.Int32

		srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			acc1Hits.Add(1)
			wafCtx, _ := ensureWafPrompt429Flag(r.Context())
			cw := &childSlotHeaderWriter{ResponseWriter: w, gs: gs, reqCtx: wafCtx}
			defer cw.finish()

			switch mode.Load() {
			case 0:
				// Post-SSE-heartbeat WAF 429: headers + heartbeat already flushed before WAF 429 happens!
				cw.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				cw.WriteHeader(http.StatusOK)
				_, _ = cw.Write([]byte(": ping\n\n"))
				cw.Flush()
				markWafPrompt429InContext(wafCtx)
				_, _ = cw.Write([]byte("event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"RESOURCE_EXHAUSTED (code 429): Prompt rejected by upstream filter.\"}}\n\n"))
				cw.Flush()
			case 1:
				// Pre-header WAF 429 through childSlotHeaderWriter: MUST keep initial X-Agy-Waf-Prompt-429 header
				// intact despite Trailer: X-Agy-Waf-Prompt-429-Final being registered (no W1-09 Trailer collision!).
				StampWafPrompt429Header(cw.Header())
				cw.Header().Set("Content-Type", "application/json")
				cw.WriteHeader(http.StatusTooManyRequests)
				_, _ = cw.Write([]byte(`{"type":"error","error":{"type":"rate_limit_error","message":"RESOURCE_EXHAUSTED (code 429): Prompt rejected by upstream filter."}}`))
			default:
				// Control: post-SSE-heartbeat normal 429 (no WAF signal in context).
				cw.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				cw.WriteHeader(http.StatusOK)
				_, _ = cw.Write([]byte(": ping\n\n"))
				cw.Flush()
				_, _ = cw.Write([]byte("event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"rate_limit_error\",\"message\":\"RESOURCE_EXHAUSTED (code 429): quota exhausted\"}}\n\n"))
				cw.Flush()
			}
		}))
		defer srv1.Close()

		srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			acc2Hits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg_ok","content":[{"type":"text","text":"healthy"}]}`))
		}))
		defer srv2.Close()

		// Direct wire check on srv1 for BOTH mode 0 (trailer) and mode 1 (initial header without Trailer collision).
		mode.Store(0)
		respWire0, err := http.Post(srv1.URL+"/v1/messages", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("wire check mode 0: %v", err)
		}
		_, _ = io.ReadAll(respWire0.Body)
		_ = respWire0.Body.Close()
		if got := respWire0.Trailer.Get(internalWafPrompt429FinalHeader); got != "1" {
			t.Fatalf("mode 0 expected trailer %s=1, got %q (all trailers=%+v)", internalWafPrompt429FinalHeader, got, respWire0.Trailer)
		}
		if !hasWafPrompt429ResponseSignal(respWire0) {
			t.Fatal("mode 0 expected hasWafPrompt429ResponseSignal=true")
		}

		mode.Store(1)
		respWire1, err := http.Post(srv1.URL+"/v1/messages", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("wire check mode 1: %v", err)
		}
		_, _ = io.ReadAll(respWire1.Body)
		_ = respWire1.Body.Close()
		if got := respWire1.Header.Get(internalWafPrompt429Header); got != "1" {
			t.Fatalf("mode 1 expected initial header %s=1 preserved (no net/http Trailer collision), got %q", internalWafPrompt429Header, got)
		}

		// Reset hit counters and route through AccountManager.
		acc1Hits.Store(0)
		acc2Hits.Store(0)

		_, p1Str, _ := net.SplitHostPort(srv1.Listener.Addr().String())
		_, p2Str, _ := net.SplitHostPort(srv2.Listener.Addr().String())
		p1, _ := strconv.Atoi(p1Str)
		p2, _ := strconv.Atoi(p2Str)

		failoverOn := true
		am := NewAccountManager()
		am.mu.Lock()
		am.filePath = filepath.Join(tmp, "child-trailer-waf-accounts.json")
		am.baseDataDir = tmp
		am.routing = AccountPoolConfig{
			Strategy:          RouteStrategyFillFirst,
			PreStreamFailover: &failoverOn,
			MaxFailoverHops:   2,
		}
		am.accounts = []AccountProfile{
			{ID: "primary", Label: "Primary", Primary: true, Enabled: false, AllowedModels: []string{"*"}},
			{ID: "sub-1", Label: "Sub 1", Enabled: true, Priority: 1, AllowedModels: []string{"*"}},
			{ID: "sub-2", Label: "Sub 2", Enabled: true, Priority: 2, AllowedModels: []string{"*"}},
		}
		am.workers = map[string]*accountWorkerProc{
			"sub-1": {id: "sub-1", gwPort: p1, dashPort: p1, transport: newChildWorkerTransport(), done: make(chan struct{}), healthyAt: time.Now()},
			"sub-2": {id: "sub-2", gwPort: p2, dashPort: p2, transport: newChildWorkerTransport(), done: make(chan struct{}), healthyAt: time.Now()},
		}
		am.mu.Unlock()

		for _, id := range []string{"sub-1", "sub-2"} {
			tokPath := am.AccountTokenPath(id)
			if err := os.MkdirAll(filepath.Dir(tokPath), 0o700); err != nil {
				t.Fatalf("mkdir oauth dir: %v", err)
			}
			if err := os.WriteFile(tokPath, []byte(`{"access_token":"dummy-oauth-token"}`), 0o600); err != nil {
				t.Fatalf("write oauth token: %v", err)
			}
		}

		hasActiveCooldown := func(accID, modelID string) bool {
			_, coolMap := am.snapshotRoutingHealth(am.ListAccounts(), modelID, time.Now())
			st, ok := coolMap[accID]
			return ok && st.cooling
		}

		bodyBytes := []byte(`{"model":"gemini-4-neon","stream":true,"messages":[{"role":"user","content":"bad prompt"}]}`)

		// 1. Post-SSE-heartbeat WAF 429 via trailer: no cooldown, no failover, both headers stripped from client response.
		mode.Store(0)
		req0 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(bodyBytes))
		rec0 := httptest.NewRecorder()
		_, _, finish0, handled0 := am.TryRouteAPIRequestWithFinish(rec0, req0)
		finish0()
		if !handled0 || rec0.Code != http.StatusOK {
			t.Fatalf("post-heartbeat WAF 429 expected handled=true status=200 (SSE), got handled=%v status=%d", handled0, rec0.Code)
		}
		if acc1Hits.Load() != 1 || acc2Hits.Load() != 0 {
			t.Fatalf("post-heartbeat WAF 429 expected acc1=1 acc2=0, got acc1=%d acc2=%d", acc1Hits.Load(), acc2Hits.Load())
		}
		if hasActiveCooldown("sub-1", "gemini-4-neon") {
			t.Fatal("post-heartbeat WAF 429 trailer MUST NOT poison sub-1 cooldown")
		}
		for _, forbidden := range []string{internalWafPrompt429Header, internalWafPrompt429FinalHeader, "Trailer"} {
			if got := rec0.Header().Get(forbidden); got != "" {
				t.Fatalf("external client response leaked header %s=%q", forbidden, got)
			}
		}

		// 2. Pre-header WAF 429 through childSlotHeaderWriter: no cooldown, no failover to sub-2, both headers stripped.
		mode.Store(1)
		req1 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(bodyBytes))
		rec1 := httptest.NewRecorder()
		_, _, finish1, handled1 := am.TryRouteAPIRequestWithFinish(rec1, req1)
		finish1()
		if !handled1 || rec1.Code != http.StatusTooManyRequests {
			t.Fatalf("pre-header WAF 429 expected handled=true status=429, got handled=%v status=%d", handled1, rec1.Code)
		}
		if acc1Hits.Load() != 2 || acc2Hits.Load() != 0 {
			t.Fatalf("pre-header WAF 429 expected acc1=2 acc2=0 (no failover), got acc1=%d acc2=%d", acc1Hits.Load(), acc2Hits.Load())
		}
		if hasActiveCooldown("sub-1", "gemini-4-neon") {
			t.Fatal("pre-header WAF 429 MUST NOT poison sub-1 cooldown")
		}
		for _, forbidden := range []string{internalWafPrompt429Header, internalWafPrompt429FinalHeader, "Trailer"} {
			if got := rec1.Header().Get(forbidden); got != "" {
				t.Fatalf("external client response leaked header %s=%q", forbidden, got)
			}
		}

		// 3. Control: post-SSE-heartbeat normal 429 (no WAF trailer) MUST poison sub-1 cooldown.
		mode.Store(2)
		req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(bodyBytes))
		rec2 := httptest.NewRecorder()
		_, _, finish2, handled2 := am.TryRouteAPIRequestWithFinish(rec2, req2)
		finish2()
		if !handled2 || rec2.Code != http.StatusOK {
			t.Fatalf("control post-heartbeat normal 429 expected handled=true status=200, got handled=%v status=%d", handled2, rec2.Code)
		}
		if !hasActiveCooldown("sub-1", "gemini-4-neon") {
			t.Fatal("control: post-heartbeat normal 429 without WAF trailer MUST poison sub-1 cooldown")
		}
	})
}
