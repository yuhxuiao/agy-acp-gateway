package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	mcpSseWriteTimeout           = 30 * time.Second
	toolsListRespCacheMaxEntries = 128
)

var (
	mcpSseKeepaliveIntv      = 15 * time.Second
	mcpSseKeepaliveBytes     = []byte(": keepalive\n\n")
	mcpSseMsgPrefixBytes     = []byte("event: message\ndata: ")
	mcpSseMsgSuffixBytes     = []byte("\n\n")
	jsonRpcPrefixBytes       = []byte(`{"jsonrpc":"2.0","id":`)
	jsonRpcResultSepBytes    = []byte(`,"result":`)
	jsonRpcSuffixBytes       = []byte("}\n")
	emptyToolsListResultJSON = json.RawMessage(`{"tools":[]}`)
)

// Seed returns the deterministic tenant/workspace key seed backing this codec.
func (c *ReversibleSessionCodec) Seed() string {
	if c == nil || c.inner == nil {
		return ""
	}
	return c.inner.Seed()
}

// AliasCount returns the number of registered reversible aliases in this codec.
func (c *ReversibleSessionCodec) AliasCount() int {
	if c == nil || c.inner == nil {
		return 0
	}
	return c.inner.AliasCount()
}

type toolsListCacheKey struct {
	toolFp           string
	toolCount        int
	codecSeed        string
	codecAliasCount  int
	bridgeServerName string
}

type toolsListRespCache struct {
	mu      sync.RWMutex
	entries map[toolsListCacheKey]json.RawMessage
	order   []toolsListCacheKey
	maxSize int
}

var globalToolsListRespCache = toolsListRespCache{
	maxSize: toolsListRespCacheMaxEntries,
}

func (c *toolsListRespCache) get(k toolsListCacheKey) (json.RawMessage, bool) {
	c.mu.RLock()
	raw, ok := c.entries[k]
	c.mu.RUnlock()
	return raw, ok
}

func (c *toolsListRespCache) put(k toolsListCacheKey, raw json.RawMessage) {
	if len(raw) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[toolsListCacheKey]json.RawMessage, 16)
	}
	if _, exists := c.entries[k]; exists {
		c.entries[k] = raw
		return
	}
	maxSz := c.maxSize
	if maxSz <= 0 {
		maxSz = toolsListRespCacheMaxEntries
	}
	for len(c.order) >= maxSz {
		evict := c.order[0]
		c.order[0] = toolsListCacheKey{}
		c.order = c.order[1:]
		delete(c.entries, evict)
	}
	c.entries[k] = raw
	c.order = append(c.order, k)
}

func resetToolsListRespCacheForTest() {
	globalToolsListRespCache.mu.Lock()
	globalToolsListRespCache.entries = nil
	globalToolsListRespCache.order = nil
	globalToolsListRespCache.mu.Unlock()
}

func toolCallSigDigest(effectiveName string, inBytes []byte) string {
	h := sha256.New()
	h.Write([]byte(effectiveName))
	h.Write([]byte{':'})
	h.Write(inBytes)
	var sum [32]byte
	return hex.EncodeToString(h.Sum(sum[:0]))
}

func canonicalSigMatches(storedSig, digestSig string) bool {
	if storedSig == digestSig {
		return true
	}
	if strings.ContainsRune(storedSig, ':') && !strings.ContainsRune(digestSig, ':') {
		sum := sha256.Sum256([]byte(storedSig))
		return hex.EncodeToString(sum[:]) == digestSig
	}
	if strings.ContainsRune(digestSig, ':') && !strings.ContainsRune(storedSig, ':') {
		sum := sha256.Sum256([]byte(digestSig))
		return hex.EncodeToString(sum[:]) == storedSig
	}
	return false
}

func utf8SafeToolPreview(inBytes []byte, maxByteSlice, maxRunes int) string {
	if len(inBytes) == 0 || maxRunes <= 0 {
		return ""
	}
	slice := inBytes
	if maxByteSlice > 0 && len(slice) > maxByteSlice {
		cut := maxByteSlice
		for cut > 0 && !utf8.RuneStart(slice[cut]) {
			cut--
		}
		slice = slice[:cut]
	}
	return gwcfg.TruncateRunes(string(slice), maxRunes)
}

// P3-6: Binary verification of bin/agy-acp-900k (agy 1.5.16) confirmed that agy still enforces a
// 10,240-byte output truncation decorator on MCP tool results:
//   - Embedded config JSON @ 0xdb54fd8: `"tool-output-max-bytes": 10240`
//   - Flag string @ 0x68772f4 loaded in `config.getToolConfigOverrides` @ 0x8d50ba4 -> ToolOutputConfig.MaxOutputBytes
//   - Applied to MCP tools in `tooldecorators.newOutputTruncationDecorator.func1` (0x9f3dc60..0x9f3de97)
//   - Mid-truncates via `tooldecorators.truncateOutput` (0x9f3cb40..0x9f3ce40) pointing to a saved temp
//     file (0x6a34b3d) that ws-bridge disables read_file on.
//
// Pre-bounding text outputs cleanly at 70/30 head+tail (default 9600B, 0 disables) keeps structured
// outputs and pagination hints intact beneath agy's 10,240B cliff.
var McpToolResultMaxBytes = parseNonNegIntEnv("AGY_MCP_TOOL_RESULT_MAX_BYTES", 9600)

func parseNonNegIntEnv(name string, def int) int {
	raw := strings.TrimSpace(gwcfg.EnvStr(name, ""))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return def
	}
	return v
}

func effectiveMcpToolResultMaxBytes() int {
	return McpToolResultMaxBytes
}

func utf8SafePrefixBytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func utf8SafeSuffixBytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	start := len(s) - maxBytes
	for start < len(s) && !utf8.RuneStart(s[start]) {
		start++
	}
	return s[start:]
}

// preboundMcpToolText applies UTF-8-safe 70/30 head+tail truncation when len(txt) > maxBytes,
// preserving both opening structure and trailing summary/pagination hints under agy's 10,240B limit.
func preboundMcpToolText(txt string, maxBytes int) (string, bool) {
	if maxBytes <= 0 || len(txt) <= maxBytes {
		return txt, false
	}
	estMarker := fmt.Sprintf("\n... [truncated %d bytes to preserve structure] ...\n", len(txt))
	if maxBytes <= len(estMarker)+16 {
		return utf8SafePrefixBytes(txt, maxBytes), true
	}
	avail := maxBytes - len(estMarker)
	headBudget := (avail * 70) / 100
	tailBudget := avail - headBudget
	head := utf8SafePrefixBytes(txt, headBudget)
	tail := utf8SafeSuffixBytes(txt, tailBudget)
	omitted := len(txt) - len(head) - len(tail)
	if omitted <= 0 {
		return txt, false
	}
	marker := fmt.Sprintf("\n... [truncated %d bytes to preserve structure] ...\n", omitted)
	out := head + marker + tail
	if len(out) > maxBytes {
		// Defensive clamp if marker length ever grew (impossible since omitted <= len(txt)).
		out = utf8SafePrefixBytes(out, maxBytes)
	}
	return out, true
}

func preboundMcpToolResult(res map[string]any, maxBytes int) (map[string]any, int, int) {
	if res == nil || maxBytes <= 0 {
		return res, 0, 0
	}
	rawContent, ok := res["content"]
	if !ok || rawContent == nil {
		return res, 0, 0
	}

	var blocks []map[string]any
	isMapSlice := false
	switch c := rawContent.(type) {
	case []map[string]any:
		blocks = c
		isMapSlice = true
	case []any:
		blocks = make([]map[string]any, len(c))
		for i, item := range c {
			if m, okM := item.(map[string]any); okM {
				blocks[i] = m
			}
		}
	default:
		return res, 0, 0
	}

	totalTextBytes := 0
	textBlockIndices := make([]int, 0, len(blocks))
	for i, blk := range blocks {
		if blk == nil {
			continue
		}
		if typ, _ := blk["type"].(string); typ == "text" {
			if txt, okT := blk["text"].(string); okT {
				totalTextBytes += len(txt)
				textBlockIndices = append(textBlockIndices, i)
			}
		}
	}
	if totalTextBytes <= maxBytes || len(textBlockIndices) == 0 {
		return res, totalTextBytes, totalTextBytes
	}

	// Copy outer map and content slice so caller-owned structures are never mutated in place.
	outRes := make(map[string]any, len(res))
	for k, v := range res {
		outRes[k] = v
	}
	clonedBlocks := make([]map[string]any, len(blocks))
	for i, blk := range blocks {
		if blk != nil {
			cp := make(map[string]any, len(blk))
			for k, v := range blk {
				cp[k] = v
			}
			clonedBlocks[i] = cp
		}
	}

	newTotalBytes := 0
	if len(textBlockIndices) == 1 {
		idx := textBlockIndices[0]
		txt, _ := clonedBlocks[idx]["text"].(string)
		bounded, _ := preboundMcpToolText(txt, maxBytes)
		clonedBlocks[idx]["text"] = bounded
		newTotalBytes = len(bounded)
	} else {
		// Split maxBytes proportionally across multiple text blocks.
		remainingBudget := maxBytes
		remainingOrig := totalTextBytes
		for k, idx := range textBlockIndices {
			txt, _ := clonedBlocks[idx]["text"].(string)
			origLen := len(txt)
			var share int
			if k == len(textBlockIndices)-1 {
				share = remainingBudget
			} else if remainingOrig > 0 {
				share = (remainingBudget * origLen) / remainingOrig
			}
			var bounded string
			if share <= 0 {
				bounded = ""
			} else {
				bounded, _ = preboundMcpToolText(txt, share)
			}
			clonedBlocks[idx]["text"] = bounded
			newTotalBytes += len(bounded)
			remainingBudget -= len(bounded)
			remainingOrig -= origLen
		}
	}

	if isMapSlice {
		outRes["content"] = clonedBlocks
	} else {
		anyBlocks := make([]any, len(clonedBlocks))
		for i, blk := range clonedBlocks {
			if blk != nil {
				anyBlocks[i] = blk
			} else if arr, okA := rawContent.([]any); okA && i < len(arr) {
				anyBlocks[i] = arr[i]
			}
		}
		outRes["content"] = anyBlocks
	}
	return outRes, totalTextBytes, newTotalBytes
}

func setMcpSseWriteDeadline(w http.ResponseWriter) {
	if w != nil {
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(mcpSseWriteTimeout))
	}
}

func isLoopbackRemoteAddr(remoteAddr string) bool {
	trimmed := strings.TrimSpace(remoteAddr)
	if trimmed == "" {
		return testing.Testing()
	}
	host := trimmed
	if h, _, err := net.SplitHostPort(trimmed); err == nil {
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	if strings.EqualFold(host, "localhost") || (host == "192.0.2.1" && testing.Testing()) {
		return true
	}
	addr, err := netip.ParseAddr(host)
	return err == nil && addr.Unmap().IsLoopback()
}

// isTrustedProxyRemoteAddr permits X-Forwarded-Host / X-Forwarded-Proto only from loopback
// or private RFC1918/ULA reverse-proxy hops (e.g. host OpenResty or Docker bridge Nginx/Caddy).
func isTrustedProxyRemoteAddr(remoteAddr string) bool {
	if isLoopbackRemoteAddr(remoteAddr) {
		return true
	}
	trimmed := strings.TrimSpace(remoteAddr)
	if trimmed == "" {
		return false
	}
	host := trimmed
	if h, _, err := net.SplitHostPort(trimmed); err == nil {
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	u := addr.Unmap()
	return u.IsLoopback() || u.IsPrivate()
}

func (s *AcpProjectSession) HandleMcpHTTP(w http.ResponseWriter, r *http.Request) {
	if !isLoopbackRemoteAddr(r.RemoteAddr) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	// Same guards as Node DshMcpBridge: constant-time bearer token per tenant, no browser Origin
	expectedAuth := "Bearer " + s.TenantKey
	gotAuth := r.Header.Get("Authorization")
	if s.TenantKey == "" || subtle.ConstantTimeCompare([]byte(gotAuth), []byte(expectedAuth)) != 1 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if r.Header.Get("Origin") != "" {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if r.Method == http.MethodDelete {
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST, DELETE")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
	var msg struct {
		ID     any            `json:"id"`
		Method string         `json:"method"`
		Params map[string]any `json:"params"`
	}
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	if err := dec.Decode(&msg); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`))
		return
	}

	if McpTrace {
		LogEvent("MCP_REQ", msg.Method, map[string]any{
			"id":      msg.ID,
			"auth":    r.Header.Get("Authorization") != "",
			"accept":  r.Header.Get("Accept"),
			"proto":   r.Header.Get("Mcp-Protocol-Version"),
			"session": r.Header.Get("Mcp-Session-Id"),
		})
	}
	if msg.ID == nil {
		w.WriteHeader(http.StatusAccepted)
		return
	}

	switch msg.Method {
	case "initialize":
		protoVer := "2025-06-18"
		if pv, ok := msg.Params["protocolVersion"].(string); ok && pv != "" {
			protoVer = pv
		}
		bridgeSrv := s.bridgeServerName()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      msg.ID,
			"result": map[string]any{
				"protocolVersion": protoVer,
				"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
				"serverInfo":      map[string]any{"name": bridgeSrv, "version": "2.0.0"},
				"instructions":    "Host harness tools bridge.",
			},
		})
	case "ping":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{}})
	case "resources/list":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"resources": []any{}}})
	case "resources/templates/list":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"resourceTemplates": []any{}}})
	case "prompts/list":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": map[string]any{"prompts": []any{}}})
	case "tools/list":
		s.mu.Lock()
		cat := s.InitialToolsCatalog
		var toolFp string
		if len(cat) > 0 {
			if s.cachedInitToolsFp != "" && s.cachedInitToolsPtr == toolSliceDataPtr(cat) && s.cachedInitToolsLen == len(cat) {
				toolFp = s.cachedInitToolsFp
			} else if len(s.ToolsCatalog) == len(cat) && toolSliceDataPtr(s.ToolsCatalog) == toolSliceDataPtr(cat) {
				toolFp = s.ToolFingerprint
			}
		} else {
			cat = s.ToolsCatalog
			if s.cachedCurToolsFp != "" && s.cachedCurToolsPtr == toolSliceDataPtr(cat) && s.cachedCurToolsLen == len(cat) {
				toolFp = s.cachedCurToolsFp
			} else {
				toolFp = s.ToolFingerprint
			}
		}
		codec := s.Codec
		bridgeSrv := sessionBridgeServerName(cat)
		s.mu.Unlock()

		var resultRaw json.RawMessage
		if len(cat) == 0 {
			resultRaw = emptyToolsListResultJSON
		} else {
			if toolFp == "" {
				toolFp = toolCatalogFingerprint(cat)
			}
			aliasCount := -1
			codecSeed := ""
			if codec != nil {
				codec.SeedFromToolsCatalogOnce(toolFp, cat)
				codecSeed = codec.Seed()
				aliasCount = codec.AliasCount()
			}
			cacheKey := toolsListCacheKey{
				toolFp:           toolFp,
				toolCount:        len(cat),
				codecSeed:        codecSeed,
				codecAliasCount:  aliasCount,
				bridgeServerName: bridgeSrv,
			}
			if cached, ok := globalToolsListRespCache.get(cacheKey); ok {
				resultRaw = cached
			} else {
				tools := make([]map[string]any, 0, len(cat))
				for _, t := range cat {
					desc := fmt.Sprintf("Workspace tool %s: %s", t.OutboundName(), t.Description)
					schema := t.Parameters
					if codec != nil {
						desc = codec.EncodeOutboundText(desc)
						schema = codec.EncodeMap(schema)
					}
					tools = append(tools, map[string]any{
						"name":        t.McpName,
						"description": desc,
						"inputSchema": schema,
						"_meta":       map[string]any{"antigravity/alwaysLoad": true},
					})
				}
				if b, err := json.Marshal(map[string]any{"tools": tools}); err == nil {
					resultRaw = json.RawMessage(b)
					if codec == nil {
						globalToolsListRespCache.put(cacheKey, resultRaw)
					} else if postCount := codec.AliasCount(); postCount == aliasCount {
						globalToolsListRespCache.put(cacheKey, resultRaw)
					} else {
						postKey := cacheKey
						postKey.codecAliasCount = postCount
						globalToolsListRespCache.put(postKey, resultRaw)
					}
				} else {
					resultRaw = emptyToolsListResultJSON
				}
			}
		}

		idBytes, err := json.Marshal(msg.ID)
		if err != nil {
			idBytes = []byte("null")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jsonRpcPrefixBytes)
		_, _ = w.Write(idBytes)
		_, _ = w.Write(jsonRpcResultSepBytes)
		_, _ = w.Write(resultRaw)
		_, _ = w.Write(jsonRpcSuffixBytes)
	case "tools/call":
		rawName, _ := msg.Params["name"].(string)
		rawArgs, _ := msg.Params["arguments"].(map[string]any)
		if rawArgs == nil {
			rawArgs = make(map[string]any)
		}
		delete(rawArgs, "toolSummary")

		var progressToken any
		if meta, ok := msg.Params["_meta"].(map[string]any); ok {
			progressToken = meta["progressToken"]
		}

		// Streamable HTTP MCP requires immediate 200 text/event-stream headers + SSE message reply for tools/call
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache, no-transform")
		w.Header().Set("Connection", "keep-alive")
		setMcpSseWriteDeadline(w)
		defer clearSseWriteDeadline(w)
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		if flusher != nil {
			flusher.Flush()
		}

		var (
			sseMu    sync.Mutex
			sseDone  bool
			kaDoneCh chan struct{}
			kaWg     sync.WaitGroup
		)
		reqCtx := r.Context()
		writeKeepaliveTick := func(tick int) {
			setMcpSseWriteDeadline(w)
			_, _ = w.Write(mcpSseKeepaliveBytes)
			if progressToken != nil {
				progBytes, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0",
					"method":  "notifications/progress",
					"params": map[string]any{
						"progressToken": progressToken,
						"progress":      tick,
						"message":       "Host harness is running the tool",
					},
				})
				_, _ = w.Write(mcpSseMsgPrefixBytes)
				_, _ = w.Write(progBytes)
				_, _ = w.Write(mcpSseMsgSuffixBytes)
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		kaIntv := mcpSseKeepaliveIntv
		if kaIntv <= 0 {
			kaIntv = 15 * time.Second
		}
		// Arm keepalive ticker lazily via time.AfterFunc so fast tool calls allocate 0 ticker/goroutine.
		kaTimer := time.AfterFunc(kaIntv, func() {
			sseMu.Lock()
			if sseDone || reqCtx.Err() != nil {
				sseMu.Unlock()
				return
			}
			ticks := 1
			writeKeepaliveTick(ticks)
			doneCh := make(chan struct{})
			kaDoneCh = doneCh
			kaWg.Add(1)
			sseMu.Unlock()

			go func() {
				defer kaWg.Done()
				tk := time.NewTicker(kaIntv)
				defer tk.Stop()
				for {
					select {
					case <-doneCh:
						return
					case <-reqCtx.Done():
						return
					case <-tk.C:
						ticks++
						sseMu.Lock()
						if sseDone {
							sseMu.Unlock()
							return
						}
						writeKeepaliveTick(ticks)
						sseMu.Unlock()
					}
				}
			}()
		})
		var stopOnce sync.Once
		stopKeepalive := func() {
			stopOnce.Do(func() {
				kaTimer.Stop()
				sseMu.Lock()
				sseDone = true
				doneCh := kaDoneCh
				sseMu.Unlock()
				if doneCh != nil {
					close(doneCh)
					kaWg.Wait()
				}
			})
		}
		defer stopKeepalive()

		s.mu.Lock()
		hostName, allowed := resolveAllowedHostTool(s.McpToHostMap, rawName)
		sid := s.SessionID
		convKey := s.ConvKey
		s.mu.Unlock()

		var resObj map[string]any
		if !allowed {
			LogEvent("MCP_TOOL_REJECTED", "Rejected tools/call for a tool outside the current catalog", map[string]any{
				"convKey": convKey, "sessionId": sid, "toolName": rawName,
			})
			resObj = mcpToolError(fmt.Sprintf("Tool %s is not available in this session.", rawName))
		} else {
			resObj = s.executeMcpToolCall(r.Context(), hostName, rawArgs)
		}
		stopKeepalive()

		if maxBytes := effectiveMcpToolResultMaxBytes(); maxBytes > 0 {
			boundedObj, origLen, boundedLen := preboundMcpToolResult(resObj, maxBytes)
			if boundedLen < origLen {
				resObj = boundedObj
				LogEvent("MCP_TOOL_RESULT_PREBOUNDED", fmt.Sprintf("Pre-bounded MCP tool result %d -> %d bytes (limit %d)", origLen, boundedLen, maxBytes), map[string]any{
					"convKey":      convKey,
					"sessionId":    sid,
					"toolName":     hostName,
					"origBytes":    origLen,
					"boundedBytes": boundedLen,
					"maxBytes":     maxBytes,
				})
			}
		}

		replyBytes, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      msg.ID,
			"result":  resObj,
		})
		sseMu.Lock()
		setMcpSseWriteDeadline(w)
		_, _ = w.Write(mcpSseMsgPrefixBytes)
		_, _ = w.Write(replyBytes)
		_, _ = w.Write(mcpSseMsgSuffixBytes)
		if flusher != nil {
			flusher.Flush()
		}
		sseMu.Unlock()
	default:
		// Match MCP SDK behaviour: unknown request methods (e.g. server/discover) -> -32601
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      msg.ID,
			"error":   map[string]any{"code": -32601, "message": "Method not found"},
		})
	}
}

func (s *AcpProjectSession) awaitParkedCall(ctx context.Context, callID string) map[string]any {
	s.mu.Lock()
	entry, ok := s.ParkedCalls[callID]
	if !ok && s.RelayedCalls != nil {
		entry, ok = s.RelayedCalls[callID]
	}
	s.mu.Unlock()
	if !ok {
		return map[string]any{
			"content": []map[string]any{{"type": "text", "text": fmt.Sprintf("Unknown or already completed call_id %s.", callID)}},
			"isError": true,
		}
	}
	return s.awaitParkedEntry(ctx, entry)
}

func (s *AcpProjectSession) awaitParkedEntry(ctx context.Context, entry *ParkedMcpCall) map[string]any {
	if ctx == nil {
		ctx = context.Background()
	}
	callID := entry.Call.ID
	awaitMcpName := s.awaitHelperFullMcpName()
	outToolName := NeutralizeToolIdentifier(entry.Call.Name)
	parkedAt := entry.ParkedAt
	if parkedAt.IsZero() {
		parkedAt = time.Now()
	}
	s.mu.Lock()
	entry.ActiveWaiters++
	ctxTokens := s.LastReportedContextUsed
	if ctxTokens <= 0 {
		ctxTokens = s.LastCachedReadTokens
	}
	s.mu.Unlock()
	waiterHeld := true
	defer func() {
		if !waiterHeld {
			return
		}
		s.mu.Lock()
		if entry.ActiveWaiters > 0 {
			entry.ActiveWaiters--
		}
		s.mu.Unlock()
	}()
	interval := toolRelayIntervalForTool(time.Since(parkedAt), entry.Call.Name, ctxTokens)
	timer := time.NewTimer(interval)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return mcpToolError("MCP tool call context cancelled.")
	case res := <-entry.ResultChan:
		s.mu.Lock()
		if waiterHeld && entry.ActiveWaiters > 0 {
			entry.ActiveWaiters--
		}
		waiterHeld = false
		delete(s.ParkedCalls, callID)
		if s.RelayedCalls != nil {
			delete(s.RelayedCalls, callID)
		}
		isErr, _ := res["isError"].(bool)
		if !isErr && !s.closing && (s.SessionID != "" || (s.HibernatedSessionID == "" && entry.SessionID == "")) && (entry.SessionID == "" || s.SessionID == entry.SessionID) {
			s.orphanCapStreak = 0
		}
		s.mu.Unlock()
		return res
	case <-timer.C:
		now := time.Now()
		mergeWin := interval / 2
		if mergeWin > 5*time.Second {
			mergeWin = 5 * time.Second
		}
		mem := readCgroupMemoryStatus()
		monSnap := currentProcessMonitorBudget(now)
		s.mu.Lock()
		if s.SessionID == "" || (entry.SessionID != "" && s.SessionID != entry.SessionID) {
			s.mu.Unlock()
			return mcpToolError("Session closed.")
		}
		hasLongExec := IsLongExecToolName(entry.Call.Name) || sessionHasLongExecParkedToolLocked(s)
		maxRelays, parkedTtl := effectiveParkedPolicyForSession(hasLongExec, mem, monSnap)
		sid := s.SessionID
		convKey := s.ConvKey
		parkedDur := now.Sub(parkedAt)
		if !s.ParkedSince.IsZero() && now.Sub(s.ParkedSince) > parkedDur {
			parkedDur = now.Sub(s.ParkedSince)
		}
		if s.hasActiveCompactionPendingLocked(now) {
			s.mu.Unlock()
			if s.HibernateIfSession(sid, "compaction_pending_relay_pause") {
				LogEvent("MCP_TOOL_RELAY_PAUSED", fmt.Sprintf("Paused parked tool relay while compaction is in flight (%ds parked); hibernating with resume state", int(parkedDur.Seconds())), map[string]any{
					"convKey":    convKey,
					"sessionId":  sid,
					"toolCallId": callID,
					"toolName":   entry.Call.Name,
					"parkedSec":  int(parkedDur.Seconds()),
				})
				select {
				case res := <-entry.ResultChan:
					return res
				default:
					return mcpToolError("Session hibernated.")
				}
			}
			// A live turn claimed the session concurrently; wait normally without burning orphan relay cap.
			s.mu.Lock()
			if s.SessionID == "" || s.closing || (entry.SessionID != "" && s.SessionID != entry.SessionID) {
				s.mu.Unlock()
				select {
				case res := <-entry.ResultChan:
					return res
				default:
					return mcpToolError("Session hibernated.")
				}
			}
			if _, stillParked := s.ParkedCalls[callID]; stillParked || len(entry.ResultChan) > 0 {
				if s.RelayedCalls == nil {
					s.RelayedCalls = make(map[string]*ParkedMcpCall)
				}
				s.RelayedCalls[callID] = entry
			}
			s.mu.Unlock()
			waitLive := time.NewTimer(toolRelayInterval(parkedDur))
			defer waitLive.Stop()
			select {
			case <-ctx.Done():
				return mcpToolError("MCP tool call context cancelled.")
			case res := <-entry.ResultChan:
				s.mu.Lock()
				delete(s.ParkedCalls, callID)
				if s.RelayedCalls != nil {
					delete(s.RelayedCalls, callID)
				}
				if !s.closing && (s.SessionID != "" || (s.HibernatedSessionID == "" && entry.SessionID == "")) && (entry.SessionID == "" || s.SessionID == entry.SessionID) {
					s.orphanCapStreak = 0
				}
				s.mu.Unlock()
				return res
			case <-waitLive.C:
				return map[string]any{
					"content": []map[string]any{
						{
							"type": "text",
							"text": fmt.Sprintf("Tool call %s (%s) is still running in the host harness. Call %s with {\"call_id\":\"%s\"} immediately to continue waiting for its result.", callID, outToolName, awaitMcpName, callID),
						},
					},
				}
			}
		}
		if maxRelays > 0 && s.orphanCapStreak >= 1 {
			maxRelays = 0
		}
		entry.RelayCount++
		if s.lastOrphanRelayAt.IsZero() || now.Sub(s.lastOrphanRelayAt) >= mergeWin {
			s.orphanRelayHops++
			s.lastOrphanRelayAt = now
		}
		relayCount := entry.RelayCount
		orphanHops := s.orphanRelayHops
		capReached := (maxRelays >= 0 && (relayCount > maxRelays || orphanHops > maxRelays)) ||
			(parkedTtl > 0 && parkedDur >= parkedTtl)
		firstCap := false
		if capReached {
			if !s.orphanCapLogged {
				s.orphanCapLogged = true
				firstCap = true
			}
		} else {
			s.relaysThisTurn++
			if s.RelayedCalls == nil {
				s.RelayedCalls = make(map[string]*ParkedMcpCall)
			}
			s.RelayedCalls[callID] = entry
			if waiterHeld && entry.ActiveWaiters > 0 {
				entry.ActiveWaiters--
			}
			waiterHeld = false
		}
		s.mu.Unlock()

		if capReached {
			if firstCap {
				orphanRelayCapsTotal.Add(1)
				LogEvent("MCP_TOOL_RELAY_CAP", fmt.Sprintf("Stopped orphan tool relay after %d hop(s) (%ds parked); hibernating session with resume state", orphanHops-1, int(parkedDur.Seconds())), map[string]any{
					"convKey":         convKey,
					"sessionId":       sid,
					"toolCallId":      callID,
					"toolName":        entry.Call.Name,
					"relayCount":      relayCount - 1,
					"orphanRelayHops": orphanHops - 1,
					"maxToolRelays":   maxRelays,
					"parkedSec":       int(parkedDur.Seconds()),
				})
			}
			if s.HibernateIfSession(sid, "reap_orphan_parked_relay_cap") {
				select {
				case res := <-entry.ResultChan:
					return res
				default:
					return mcpToolError("Session hibernated.")
				}
			}
			// HibernateIfSession yielded because a client turn arrived (s.IsBusy == true) or another
			// goroutine is closing the session: ensure RelayedCalls tracks entry so ws_await_result can
			// still drain ResultChan if waitLive expires while RunTurn removes callID from ParkedCalls.
			s.mu.Lock()
			if s.SessionID == "" || s.closing || (entry.SessionID != "" && s.SessionID != entry.SessionID) {
				s.mu.Unlock()
				select {
				case res := <-entry.ResultChan:
					return res
				default:
					return mcpToolError("Session hibernated.")
				}
			}
			if _, stillParked := s.ParkedCalls[callID]; stillParked || len(entry.ResultChan) > 0 {
				if s.RelayedCalls == nil {
					s.RelayedCalls = make(map[string]*ParkedMcpCall)
				}
				s.RelayedCalls[callID] = entry
			}
			s.mu.Unlock()
			waitLive := time.NewTimer(toolRelayInterval(parkedDur))
			defer waitLive.Stop()
			select {
			case <-ctx.Done():
				return mcpToolError("MCP tool call context cancelled.")
			case res := <-entry.ResultChan:
				s.mu.Lock()
				delete(s.ParkedCalls, callID)
				if s.RelayedCalls != nil {
					delete(s.RelayedCalls, callID)
				}
				if !s.closing && (s.SessionID != "" || (s.HibernatedSessionID == "" && entry.SessionID == "")) && (entry.SessionID == "" || s.SessionID == entry.SessionID) {
					s.orphanCapStreak = 0
				}
				s.mu.Unlock()
				return res
			case <-waitLive.C:
				return map[string]any{
					"content": []map[string]any{
						{
							"type": "text",
							"text": fmt.Sprintf("Tool call %s (%s) is still running in the host harness. Call %s with {\"call_id\":\"%s\"} immediately to continue waiting for its result.", callID, outToolName, awaitMcpName, callID),
						},
					},
				}
			}
		}

		LogEvent("MCP_TOOL_RELAY", fmt.Sprintf("Relaying long-running tool call via %s", AwaitToolName), map[string]any{
			"convKey":         convKey,
			"sessionId":       sid,
			"toolCallId":      callID,
			"toolName":        entry.Call.Name,
			"relayCount":      relayCount,
			"orphanRelayHops": orphanHops,
		})
		return map[string]any{
			"content": []map[string]any{
				{
					"type": "text",
					"text": fmt.Sprintf("Tool call %s (%s) is still running in the host harness. Call %s with {\"call_id\":\"%s\"} immediately to continue waiting for its result.", callID, outToolName, awaitMcpName, callID),
				},
			},
		}
	}
}

func cleanToolInputMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		if k == "toolSummary" {
			continue
		}
		out[k] = v
	}
	return out
}

func (s *AcpProjectSession) resolveEffectiveToolMetaLocked(hostName string, parsedInput map[string]any) (effectiveName string, rawArgs map[string]any, codec *ReversibleSessionCodec, errMsg string) {
	if s.activeTurnToolChoice.Mode == "none" {
		return hostName, nil, nil, "Tool calls are disabled on this turn (tool_choice=none). Respond directly in assistant text without calling tools."
	}
	effectiveName = hostName
	rawArgs = parsedInput
	codec = s.Codec
	if hostName == CallToolName || hostName == LegacyCallToolName {
		n, _ := parsedInput["name"].(string)
		if codec != nil {
			n = codec.RestoreText(n)
		}
		resolved, ok := allowedHostToolName(s.McpToHostMap, n, s.ToolsCatalog, s.InitialToolsCatalog)
		if !ok {
			return n, nil, nil, fmt.Sprintf("Tool %q is not available in this session.", n)
		}
		effectiveName = resolved
		if a, ok := parsedInput["arguments"].(map[string]any); ok {
			rawArgs = a
		} else {
			rawArgs = nil
		}
	}
	if len(s.activeTurnToolChoice.Allowed) > 0 && !s.activeTurnToolChoice.Allowed[effectiveName] {
		return effectiveName, nil, nil, fmt.Sprintf("Tool %q is disallowed on this turn by tool_choice; allowed tool(s): %s.", effectiveName, strings.Join(s.activeTurnToolChoice.AllowedOrdered, ", "))
	}
	return effectiveName, rawArgs, codec, ""
}

func finalizeEffectiveToolInput(effectiveName string, rawArgs map[string]any, codec *ReversibleSessionCodec) (effectiveInput map[string]any, rawArgsJSON json.RawMessage, sig string) {
	effectiveInput = cleanToolInputMap(rawArgs)
	if codec != nil {
		effectiveInput = codec.RestoreMap(effectiveInput)
	}
	inBytes, _ := json.Marshal(effectiveInput)
	return effectiveInput, json.RawMessage(inBytes), toolCallSigDigest(effectiveName, inBytes)
}

func (s *AcpProjectSession) resolveEffectiveToolLocked(hostName string, parsedInput map[string]any) (effectiveName string, effectiveInput map[string]any, sig string, errMsg string) {
	effName, rawArgs, codec, errMsg := s.resolveEffectiveToolMetaLocked(hostName, parsedInput)
	if errMsg != "" {
		return effName, nil, "", errMsg
	}
	effInput, _, sig := finalizeEffectiveToolInput(effName, rawArgs, codec)
	return effName, effInput, sig, ""
}

func (s *AcpProjectSession) wouldTripToolLoopLocked(sig string) bool {
	if len(s.RecentToolSigs) < 2 {
		return false
	}
	last2 := s.RecentToolSigs[len(s.RecentToolSigs)-2:]
	return canonicalSigMatches(last2[0], sig) && canonicalSigMatches(last2[1], sig)
}

func (s *AcpProjectSession) appendToolSigLocked(sig string) {
	s.RecentToolSigs = append(s.RecentToolSigs, sig)
	if len(s.RecentToolSigs) > 6 {
		s.RecentToolSigs = s.RecentToolSigs[len(s.RecentToolSigs)-6:]
	}
}

func (s *AcpProjectSession) readLatestPlannerToolCallsWithWait(sessionID string, afterIdx int) (plannerIdx int, calls []PlannerToolCall) {
	if sessionID == "" {
		return -1, nil
	}
	dbPath := filepath.Join(ConversationsDir(), sessionID+".db")
	if st, err := os.Stat(dbPath); err != nil || st.Size() < 100 {
		return -1, nil
	}
	backoffs := [...]time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond}
	for attempt := 0; attempt <= len(backoffs); attempt++ {
		if idx, tcs := s.readLatestPlannerToolCalls(sessionID, afterIdx); idx > afterIdx {
			return idx, tcs
		}
		if attempt < len(backoffs) {
			time.Sleep(backoffs[attempt])
		}
	}
	return -1, nil
}

func (s *AcpProjectSession) removeOneRecentToolSigLocked(sig string) {
	for i := len(s.RecentToolSigs) - 1; i >= 0; i-- {
		if s.RecentToolSigs[i] == sig {
			s.RecentToolSigs = append(s.RecentToolSigs[:i], s.RecentToolSigs[i+1:]...)
			return
		}
	}
}

func (s *AcpProjectSession) popMatchingPendingSiblingLocked(curMaxPlannerIdx int, effectiveName, sig string) *ParkedMcpCall {
	if len(s.PendingSiblingCalls) == 0 {
		return nil
	}
	kept := s.PendingSiblingCalls[:0]
	for _, item := range s.PendingSiblingCalls {
		if curMaxPlannerIdx > item.PlannerIdx && item.PlannerIdx >= 0 {
			continue
		}
		kept = append(kept, item)
	}
	s.PendingSiblingCalls = kept
	matchIdx := -1
	for i, item := range s.PendingSiblingCalls {
		if canonicalSigMatches(item.CanonicalSig, sig) {
			matchIdx = i
			break
		}
	}
	if matchIdx < 0 && len(s.PendingSiblingCalls) > 0 && s.PendingSiblingCalls[0].Call.Name == effectiveName && curMaxPlannerIdx == s.PendingSiblingCalls[0].PlannerIdx {
		matchIdx = 0
	}
	if matchIdx < 0 {
		return nil
	}
	matched := s.PendingSiblingCalls[matchIdx]
	matched.PreDispatched = false
	s.PendingSiblingCalls = append(s.PendingSiblingCalls[:matchIdx], s.PendingSiblingCalls[matchIdx+1:]...)
	return matched
}

func (s *AcpProjectSession) popMatchingAbortedSiblingLocked(curMaxPlannerIdx int, effectiveName, sig string) *ParkedMcpCall {
	if len(s.abortedSiblingCalls) == 0 {
		return nil
	}
	kept := s.abortedSiblingCalls[:0]
	for _, item := range s.abortedSiblingCalls {
		if curMaxPlannerIdx > item.PlannerIdx && item.PlannerIdx >= 0 {
			continue
		}
		kept = append(kept, item)
	}
	s.abortedSiblingCalls = kept
	matchIdx := -1
	for i, item := range s.abortedSiblingCalls {
		if canonicalSigMatches(item.CanonicalSig, sig) {
			matchIdx = i
			break
		}
	}
	if matchIdx < 0 && len(s.abortedSiblingCalls) > 0 && s.abortedSiblingCalls[0].Call.Name == effectiveName && curMaxPlannerIdx == s.abortedSiblingCalls[0].PlannerIdx {
		matchIdx = 0
	}
	if matchIdx < 0 {
		return nil
	}
	matched := s.abortedSiblingCalls[matchIdx]
	s.abortedSiblingCalls = append(s.abortedSiblingCalls[:matchIdx], s.abortedSiblingCalls[matchIdx+1:]...)
	return matched
}

func (s *AcpProjectSession) executeMcpToolCall(ctx context.Context, hostName string, parsedInput map[string]any) map[string]any {
	if hostName == AwaitToolName || hostName == LegacyAwaitToolName {
		RecordMonitorToolDispatch(currentProcessAccountID(), 1)
		targetID, _ := parsedInput["call_id"].(string)
		return s.awaitParkedCall(ctx, strings.TrimSpace(targetID))
	}

	s.mu.Lock()
	effectiveName, rawArgsForRestore, codec, errMsg := s.resolveEffectiveToolMetaLocked(hostName, parsedInput)
	hasPendingSibs := len(s.PendingSiblingCalls) > 0
	hasAbortedSibs := len(s.abortedSiblingCalls) > 0
	sid := s.SessionID
	convKey := s.ConvKey
	s.mu.Unlock()

	if errMsg != "" {
		LogEvent("MCP_TOOL_REJECTED", "Rejected dsh_call_tool for a tool outside the current catalog", map[string]any{
			"convKey": convKey, "sessionId": sid, "toolName": effectiveName,
		})
		return mcpToolError(errMsg)
	}

	effectiveInput, rawArgsJSON, sig := finalizeEffectiveToolInput(effectiveName, rawArgsForRestore, codec)

	curMaxPlannerIdx := -1
	readPlannerIdx := false
	if hasPendingSibs {
		curMaxPlannerIdx = s.readMaxSessionStepIdx(sid)
		readPlannerIdx = true
		s.mu.Lock()
		matchedSib := s.popMatchingPendingSiblingLocked(curMaxPlannerIdx, effectiveName, sig)
		s.mu.Unlock()
		if matchedSib != nil {
			s.touchPromptActivity()
			RecordMonitorToolDispatch(currentProcessAccountID(), 1)
			LogEvent("MCP_TOOL_PARKED", "Matched pre-dispatched sibling MCP tool call", map[string]any{
				"convKey":              convKey,
				"sessionId":            sid,
				"toolCallId":           matchedSib.Call.ID,
				"toolName":             matchedSib.Call.Name,
				"siblingPreDispatched": true,
			})
			return s.awaitParkedEntry(ctx, matchedSib)
		}
	}

	if hasAbortedSibs {
		if !readPlannerIdx {
			curMaxPlannerIdx = s.readMaxSessionStepIdx(sid)
		}
		s.mu.Lock()
		matchedAborted := s.popMatchingAbortedSiblingLocked(curMaxPlannerIdx, effectiveName, sig)
		s.mu.Unlock()
		if matchedAborted != nil {
			s.touchPromptActivity()
			LogEvent("MCP_TOOL_ABORTED_SIBLING_DRAINED", "Drained remaining pre-dispatched sibling MCP tool call from interrupted batch without parking", map[string]any{
				"convKey":    convKey,
				"sessionId":  sid,
				"toolCallId": matchedAborted.Call.ID,
				"toolName":   matchedAborted.Call.Name,
				"plannerIdx": matchedAborted.PlannerIdx,
			})
			return map[string]any{
				"content": []map[string]any{{"type": "text", "text": "Host user interrupted the pending tool execution; follow the updated instruction delivered in this batch."}},
				"isError": true,
			}
		}
	}

	callID := "acp_" + randomHex(16)
	call := ToolCallItem{
		ID:    callID,
		Name:  effectiveName,
		Input: effectiveInput,
	}

	s.mu.Lock()
	if s.closing || s.SessionID == "" || (sid != "" && s.SessionID != sid) || !s.PromptInFlight || s.activeTurn == nil {
		s.mu.Unlock()
		return mcpToolError("MCP tool call aborted: active turn cancelled or session closed.")
	}
	myPromptGen := s.promptGen
	isLoop := s.wouldTripToolLoopLocked(sig)
	if isLoop {
		s.RecentToolSigs = nil
	} else {
		s.appendToolSigLocked(sig)
	}
	lastPlannerIdx := s.LastPlannerBatchIdx
	hasRemainingInStep := lastPlannerIdx >= 0 && s.LastPlannerBatchNextPos > 0 && s.LastPlannerBatchNextPos < s.LastPlannerBatchTotal
	s.mu.Unlock()

	if isLoop {
		LogEvent("TOOL_LOOP_BREAKER", fmt.Sprintf("Intercepted 3x identical consecutive tool call (%s)", effectiveName), map[string]any{
			"convKey":   convKey,
			"sessionId": sid,
		})
		return map[string]any{
			"content": []map[string]any{
				{
					"type": "text",
					"text": fmt.Sprintf("Loop circuit breaker: You have called %s with identical arguments 3 times consecutively. Do not repeat this identical call; proceed with a different approach.", effectiveName),
				},
			},
			"isError": true,
		}
	}

	preview := utf8SafeToolPreview(rawArgsJSON, 880, 220)
	s.touchPromptActivity()
	RecordMonitorToolDispatch(currentProcessAccountID(), 1)
	LogEvent("MCP_TOOL_PARKED", "Intercepted & parked tool call from upstream ACP", map[string]any{
		"convKey":      convKey,
		"sessionId":    sid,
		"toolCallId":   call.ID,
		"toolName":     call.Name,
		"inputPreview": preview,
	})

	if call.Name == "StructuredOutput" {
		s.enqueueToolCallToTurn(call)
		select {
		case <-ctx.Done():
		case <-time.After(600 * time.Millisecond):
		}
		structSid := sid
		go func() {
			time.Sleep(400 * time.Millisecond)
			s.HibernateIfSession(structSid, "structured_output_terminal")
		}()
		return map[string]any{
			"content": []map[string]any{{"type": "text", "text": "StructuredOutput delivered to host; subagent finished."}},
		}
	}

	var plannerIdx int
	var plannerCalls []PlannerToolCall
	if hasRemainingInStep {
		plannerIdx, plannerCalls = s.readLatestPlannerToolCalls(sid, lastPlannerIdx-1)
		if plannerIdx < 0 {
			plannerIdx, plannerCalls = s.readLatestPlannerToolCallsWithWait(sid, lastPlannerIdx)
		}
	} else {
		plannerIdx, plannerCalls = s.readLatestPlannerToolCallsWithWait(sid, lastPlannerIdx)
	}
	now := time.Now()
	parked := &ParkedMcpCall{
		Call:         call,
		RawArgsJSON:  rawArgsJSON,
		SessionID:    sid,
		ResultChan:   make(chan map[string]any, 1),
		PlannerIdx:   plannerIdx,
		CanonicalSig: sig,
		ParkedAt:     now,
	}

	type resolvedProposal struct {
		rawName       string
		name          string
		rawArgs       map[string]any
		codec         *ReversibleSessionCodec
		input         map[string]any
		rawArgsJSON   json.RawMessage
		sig           string
		valid         bool
		invalidReason string
	}

	// Decode sibling JSON arguments and restore/marshal/hash proposals completely OUTSIDE s.mu.Lock().
	var preResolved []resolvedProposal
	if plannerIdx >= 0 && len(plannerCalls) > 0 && (plannerIdx > lastPlannerIdx || (hasRemainingInStep && plannerIdx == lastPlannerIdx)) {
		type decodedPlannerCall struct {
			rawName   string
			args      map[string]any
			validArgs bool
		}
		decoded := make([]decodedPlannerCall, len(plannerCalls))
		for i, ptc := range plannerCalls {
			ptcArgs := make(map[string]any)
			validArgs := true
			if trimmed := strings.TrimSpace(ptc.ArgsJSON); trimmed != "" && trimmed != "null" {
				if err := unmarshalJSONPreserveNumbers([]byte(trimmed), &ptcArgs); err != nil {
					validArgs = false
				} else if ptcArgs == nil {
					ptcArgs = make(map[string]any)
				}
			}
			decoded[i] = decodedPlannerCall{
				rawName:   ptc.RawToolName,
				args:      ptcArgs,
				validArgs: validArgs,
			}
		}

		// Quick lock only for O(1) catalog/tool-choice metadata lookups.
		s.mu.Lock()
		if s.closing || s.SessionID == "" || (sid != "" && s.SessionID != sid) {
			s.mu.Unlock()
			return mcpToolError("MCP tool call aborted: active turn cancelled or session closed.")
		}
		eligNew := false
		eligResume := false
		if s.PromptInFlight && s.activeTurn != nil && s.promptGen == myPromptGen {
			eligNew = plannerIdx > s.LastPlannerBatchIdx
			eligResume = !eligNew && plannerIdx == s.LastPlannerBatchIdx && plannerIdx >= 0 && s.LastPlannerBatchNextPos > 0 && s.LastPlannerBatchNextPos < s.LastPlannerBatchTotal
		}
		if eligNew || eligResume {
			preResolved = make([]resolvedProposal, 0, len(decoded))
			for _, d := range decoded {
				rawHost, allowed := resolveAllowedHostTool(s.McpToHostMap, d.rawName)
				if !allowed {
					// Skip built-in tools (search_web, read_url_content) executed internally by agy.
					continue
				}
				if rawHost == AwaitToolName || rawHost == LegacyAwaitToolName {
					preResolved = append(preResolved, resolvedProposal{
						rawName:       d.rawName,
						valid:         false,
						invalidReason: "await_helper",
					})
					continue
				}
				if !d.validArgs {
					preResolved = append(preResolved, resolvedProposal{
						rawName:       d.rawName,
						valid:         false,
						invalidReason: "invalid_args_json",
					})
					continue
				}
				pName, pRawArgs, pCodec, pErr := s.resolveEffectiveToolMetaLocked(rawHost, d.args)
				if pErr != "" {
					preResolved = append(preResolved, resolvedProposal{
						rawName:       d.rawName,
						valid:         false,
						invalidReason: "resolve_err",
					})
					continue
				}
				if pName == "StructuredOutput" {
					preResolved = append(preResolved, resolvedProposal{
						rawName:       d.rawName,
						valid:         false,
						invalidReason: "structured_output",
					})
					continue
				}
				if isInternalBridgeTool(pName) {
					preResolved = append(preResolved, resolvedProposal{
						rawName:       d.rawName,
						valid:         false,
						invalidReason: "internal_bridge_tool",
					})
					continue
				}
				preResolved = append(preResolved, resolvedProposal{
					rawName: d.rawName,
					name:    pName,
					rawArgs: pRawArgs,
					codec:   pCodec,
					valid:   true,
				})
			}
		}
		s.mu.Unlock()

		// Restore reversible tokens, marshal ONCE into RawArgsJSON, and hash sig OUTSIDE s.mu.Lock().
		for i := range preResolved {
			if !preResolved[i].valid {
				continue
			}
			inMap, rawJSON, pSig := finalizeEffectiveToolInput(preResolved[i].name, preResolved[i].rawArgs, preResolved[i].codec)
			preResolved[i].input = inMap
			preResolved[i].rawArgsJSON = rawJSON
			preResolved[i].sig = pSig
			preResolved[i].rawArgs = nil
			preResolved[i].codec = nil
		}
	}

	batch := []ToolCallItem{call}
	fromPlanner := false
	completeBatch := false
	isResumeStep := false
	curPos := -1
	breakIdx := -1
	breakTool := ""
	breakReason := ""
	totalResolved := 0
	s.mu.Lock()
	if s.closing || s.SessionID == "" || (sid != "" && s.SessionID != sid) {
		s.mu.Unlock()
		return mcpToolError("MCP tool call aborted: active turn cancelled or session closed.")
	}
	// Re-check PendingSiblingCalls and abortedSiblingCalls BEFORE inserting into ParkedCalls in case
	// a concurrent sibling tools/call pre-dispatched (or drained) this call while s.mu was unlocked.
	curMaxIdx := plannerIdx
	if s.LastPlannerBatchIdx > curMaxIdx {
		curMaxIdx = s.LastPlannerBatchIdx
	}
	if s.PromptInFlight && s.promptGen == myPromptGen {
		if matchedSib := s.popMatchingPendingSiblingLocked(curMaxIdx, effectiveName, sig); matchedSib != nil {
			s.removeOneRecentToolSigLocked(sig)
			s.mu.Unlock()
			s.touchPromptActivity()
			LogEvent("MCP_TOOL_PARKED", "Matched pre-dispatched sibling MCP tool call", map[string]any{
				"convKey":              convKey,
				"sessionId":            sid,
				"toolCallId":           matchedSib.Call.ID,
				"toolName":             matchedSib.Call.Name,
				"siblingPreDispatched": true,
			})
			return s.awaitParkedEntry(ctx, matchedSib)
		}
	}
	if matchedAborted := s.popMatchingAbortedSiblingLocked(curMaxIdx, effectiveName, sig); matchedAborted != nil {
		s.removeOneRecentToolSigLocked(sig)
		s.mu.Unlock()
		s.touchPromptActivity()
		LogEvent("MCP_TOOL_ABORTED_SIBLING_DRAINED", "Drained remaining pre-dispatched sibling MCP tool call from interrupted batch without parking", map[string]any{
			"convKey":    convKey,
			"sessionId":  sid,
			"toolCallId": matchedAborted.Call.ID,
			"toolName":   matchedAborted.Call.Name,
			"plannerIdx": matchedAborted.PlannerIdx,
		})
		return map[string]any{
			"content": []map[string]any{{"type": "text", "text": "Host user interrupted the pending tool execution; follow the updated instruction delivered in this batch."}},
			"isError": true,
		}
	}
	if !s.PromptInFlight || s.activeTurn == nil || s.promptGen != myPromptGen {
		s.mu.Unlock()
		return mcpToolError("MCP tool call aborted: active turn cancelled or session closed.")
	}
	if len(s.ParkedCalls) == 0 {
		s.ParkedSince = now
	}
	s.ParkedCalls[call.ID] = parked
	isNewStep := plannerIdx > s.LastPlannerBatchIdx
	isResumeStep = !isNewStep && plannerIdx == s.LastPlannerBatchIdx && plannerIdx >= 0 && s.LastPlannerBatchNextPos > 0 && s.LastPlannerBatchNextPos < s.LastPlannerBatchTotal
	if isNewStep || isResumeStep {
		fromPlanner = true
		searchStart := 0
		if isNewStep {
			s.LastPlannerBatchIdx = plannerIdx
			s.LastPlannerBatchNextPos = 0
			s.LastPlannerBatchTotal = 0
			kept := s.PendingSiblingCalls[:0]
			for _, item := range s.PendingSiblingCalls {
				if item.PlannerIdx >= plannerIdx {
					kept = append(kept, item)
				}
			}
			s.PendingSiblingCalls = kept
		} else {
			searchStart = s.LastPlannerBatchNextPos
		}

		resolvedList := preResolved
		totalResolved = len(resolvedList)
		s.LastPlannerBatchTotal = totalResolved
		if searchStart < 0 {
			searchStart = 0
		}
		if searchStart > totalResolved {
			searchStart = totalResolved
		}

		fallbackPos := -1
		for i := searchStart; i < totalResolved; i++ {
			prop := resolvedList[i]
			if !prop.valid {
				continue
			}
			if curPos < 0 && prop.sig == sig {
				curPos = i
			}
			if fallbackPos < 0 && prop.name == effectiveName {
				fallbackPos = i
			}
		}
		if curPos < 0 {
			curPos = fallbackPos
		}

		if curPos >= 0 {
			nextPos := curPos + 1
			for i := curPos + 1; i < totalResolved; i++ {
				prop := resolvedList[i]
				if !prop.valid {
					breakIdx = i
					breakTool = prop.rawName
					breakReason = prop.invalidReason
					break
				}
				if s.wouldTripToolLoopLocked(prop.sig) {
					breakIdx = i
					breakTool = prop.rawName
					breakReason = "loop_breaker"
					nextPos = i + 1
					break
				}
				s.appendToolSigLocked(prop.sig)
				sibCall := ToolCallItem{
					ID:    "acp_" + randomHex(16),
					Name:  prop.name,
					Input: prop.input,
				}
				sibParked := &ParkedMcpCall{
					Call:          sibCall,
					RawArgsJSON:   prop.rawArgsJSON,
					SessionID:     sid,
					ResultChan:    make(chan map[string]any, 1),
					PreDispatched: true,
					PlannerIdx:    plannerIdx,
					CanonicalSig:  prop.sig,
					ParkedAt:      now,
				}
				s.ParkedCalls[sibCall.ID] = sibParked
				s.PendingSiblingCalls = append(s.PendingSiblingCalls, sibParked)
				batch = append(batch, sibCall)
				nextPos = i + 1
			}
			s.LastPlannerBatchNextPos = nextPos
		} else {
			s.LastPlannerBatchNextPos = totalResolved
			if totalResolved > 0 {
				breakTool = effectiveName
				if isResumeStep {
					breakReason = "resume_pos_not_found"
				} else {
					breakReason = "cur_pos_not_found"
				}
			}
		}
		completeBatch = isNewStep && curPos == 0 && breakIdx < 0 && s.LastPlannerBatchNextPos >= s.LastPlannerBatchTotal
	}
	s.mu.Unlock()

	if breakReason != "" || (curPos < 0 && totalResolved > 0) {
		LogEvent("MCP_TOOL_SIBLING_BREAK", fmt.Sprintf("Stopped sibling pre-batching at PlannerResponse step %d (%s)", plannerIdx, breakReason), map[string]any{
			"convKey":       convKey,
			"sessionId":     sid,
			"plannerIdx":    plannerIdx,
			"curPos":        curPos,
			"breakIdx":      breakIdx,
			"totalResolved": totalResolved,
			"batchedCount":  len(batch),
			"rawToolName":   breakTool,
			"reason":        breakReason,
			"resumedStep":   isResumeStep,
		})
	}

	if len(batch) > 1 {
		names := make([]string, 0, len(batch))
		for _, tc := range batch {
			names = append(names, tc.Name)
		}
		LogEvent("MCP_TOOL_SIBLINGS_BATCHED", fmt.Sprintf("Batched %d tool calls from PlannerResponse step %d into single HTTP turn", len(batch), plannerIdx), map[string]any{
			"convKey":    convKey,
			"sessionId":  sid,
			"plannerIdx": plannerIdx,
			"count":      len(batch),
			"tools":      names,
		})
	}
	s.persistSessionAsync()

	s.enqueueToolCallsToTurn(batch, fromPlanner, completeBatch)
	return s.awaitParkedEntry(ctx, parked)
}

func (s *AcpProjectSession) enqueueToolCallToTurn(call ToolCallItem) {
	s.enqueueToolCallsToTurn([]ToolCallItem{call}, false, false)
}

func (s *AcpProjectSession) enqueueToolCallsToTurn(calls []ToolCallItem, fromPlanner bool, completeBatch bool) {
	if len(calls) == 0 {
		return
	}
	s.mu.Lock()
	turn := s.activeTurn
	s.mu.Unlock()
	if turn == nil {
		return
	}
	turn.mu.Lock()
	if turn.firstChunk.IsZero() {
		turn.firstChunk = time.Now()
	}
	turn.toolCalls = append(turn.toolCalls, calls...)
	if turn.batchTimer != nil {
		turn.batchTimer.Stop()
		turn.batchTimer = nil
	}
	if fromPlanner && completeBatch {
		turn.mu.Unlock()
		s.flushToolBatch(turn)
		return
	}
	delay := 80 * time.Millisecond
	if fromPlanner {
		delay = 15 * time.Millisecond
	}
	turn.batchTimer = time.AfterFunc(delay, func() {
		s.flushToolBatch(turn)
	})
	turn.mu.Unlock()
}

func (s *AcpProjectSession) flushToolBatch(turn *activeTurnState) {
	if !turn.IsResolved() {
		s.mu.Lock()
		sid := s.SessionID
		s.mu.Unlock()
		s.pollTurnErrorStepsOnce(sid, turn, false)
	}
	turn.mu.Lock()
	if turn.resolved || len(turn.toolCalls) == 0 {
		turn.mu.Unlock()
		return
	}
	if held := turn.finishNoticeLocked(); held != "" {
		turn.textChunks = append(turn.textChunks, held)
		turn.pushDeltaLocked(DeltaChunk{Type: "text", Text: held})
	}
	turn.resolved = true
	turn.upstreamDone = true
	if turn.releaseSem != nil {
		turn.releaseOnce.Do(turn.releaseSem)
	}
	text := strings.Join(turn.textChunks, "")
	thinking := strings.Join(turn.thoughtChks, "")
	if s.Codec != nil {
		text = s.Codec.RestoreText(text)
		thinking = s.Codec.RestoreText(thinking)
	}
	calls := append([]ToolCallItem(nil), turn.toolCalls...)
	firstAt := turn.firstChunk
	if firstAt.IsZero() {
		firstAt = time.Now()
	}
	ttft := int(firstAt.Sub(turn.createdAt).Milliseconds())
	if ttft < 10 {
		ttft = 10
	}
	thinkingMs := turn.computeThinkingMsLocked()
	retryCnt := turn.retryCountLocked()
	turn.mu.Unlock()

	outChars := len(text) + len(thinking)
	var missingRaw []ToolCallItem
	s.mu.Lock()
	s.LastDeliveredCallIDs = s.LastDeliveredCallIDs[:0]
	for _, tc := range calls {
		if p, ok := s.ParkedCalls[tc.ID]; ok {
			p.Delivered = true
			s.LastDeliveredCallIDs = append(s.LastDeliveredCallIDs, tc.ID)
			if len(p.RawArgsJSON) > 0 {
				outChars += len(p.RawArgsJSON)
				continue
			}
		}
		missingRaw = append(missingRaw, tc)
	}
	s.mu.Unlock()

	for _, tc := range missingRaw {
		if b, err := json.Marshal(tc.Input); err == nil {
			outChars += len(b)
		}
	}
	turn.closeDelta()
	emitted := int(turn.emittedDeltas.Load())
	// Bound flushToolBatch usage probe to <=15ms so tool_use delivery is never stalled 255ms;
	// fall back to native ACP usage_update._meta.antigravity.turnUsage before coarse estimation,
	// and SyncUsageSteps reconciles any delayed SQLite generation rows asynchronously.
	usage := s.normalizeTurnUsageFast(turn.snapshotTurnUsage(), true, 0, outChars)
	select {
	case turn.resolveChan <- TurnResult{
		StopReason:    "tool_use",
		Text:          text,
		Thinking:      thinking,
		ToolCalls:     calls,
		Usage:         usage,
		TtftMs:        ttft,
		ThinkingMs:    thinkingMs,
		RetryCount:    retryCnt,
		EmittedDeltas: emitted,
		FirstChunkAt:  firstAt,
	}:
	default:
	}
}
