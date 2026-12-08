package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func TestW205_ToolsListPreSerializedSharedCacheAndFastHit(t *testing.T) {
	resetToolsListRespCacheForTest()
	t.Cleanup(resetToolsListRespCacheForTest)

	cat := []ToolDef{
		{
			Name:        "InspectWorkspace",
			McpName:     mcpToolName("InspectWorkspace"),
			Description: "Inspect <claude_code_context> and DeepSeek-Harness configs",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"shard": map[string]any{
						"type":    "integer",
						"default": json.Number("9007199254740993"),
					},
					"note": map[string]any{
						"type":        "string",
						"description": "Path inside Roo-Code workspace",
					},
				},
			},
		},
	}
	fp := toolCatalogFingerprint(cat)
	const sharedSeed = "ws-shared-codec-seed-w205"

	makeSess := func(convKey, tenant string) *AcpProjectSession {
		s := NewAcpProjectSession(convKey, t.TempDir(), "")
		s.TenantKey = tenant
		s.Codec = NewReversibleSessionCodec(sharedSeed)
		s.InitialToolsCatalog = append([]ToolDef(nil), cat...)
		s.ToolsCatalog = s.InitialToolsCatalog
		s.ToolFingerprint = fp
		s.cachedInitToolsPtr = toolSliceDataPtr(s.InitialToolsCatalog)
		s.cachedInitToolsLen = len(s.InitialToolsCatalog)
		s.cachedInitToolsFp = fp
		return s
	}

	s1 := makeSess("sid:w205-s1", "tenant-s1")
	s2 := makeSess("sid:w205-s2", "tenant-s2")

	doToolsList := func(s *AcpProjectSession, idExpr string) (int, string) {
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":"tools/list","params":{}}`, idExpr)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/mcp/"+s.TenantKey, strings.NewReader(body))
		req.RemoteAddr = "127.0.0.1:45678"
		req.Header.Set("Authorization", "Bearer "+s.TenantKey)
		rec := httptest.NewRecorder()
		s.HandleMcpHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}

	code1, out1 := doToolsList(s1, "1")
	if code1 != http.StatusOK {
		t.Fatalf("s1 tools/list failed: %d %s", code1, out1)
	}
	if !strings.Contains(out1, "9007199254740993") || !strings.Contains(out1, "wstag_") || !strings.Contains(out1, "wsseg_") {
		t.Fatalf("expected preserved json.Number and reversible aliases in s1 output: %s", out1)
	}

	// s2 shares the same deterministic codec seed & toolFp -> cache hit with its own JSON-RPC id.
	code2, out2 := doToolsList(s2, `"req-s2"`)
	if code2 != http.StatusOK {
		t.Fatalf("s2 tools/list failed: %d %s", code2, out2)
	}
	var r1, r2 struct {
		ID     any             `json:"id"`
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal([]byte(out1), &r1); err != nil {
		t.Fatalf("unmarshal s1: %v (%s)", err, out1)
	}
	if err := json.Unmarshal([]byte(out2), &r2); err != nil {
		t.Fatalf("unmarshal s2: %v (%s)", err, out2)
	}
	if r2.ID != "req-s2" {
		t.Fatalf("expected s2 id=%q, got %#v", "req-s2", r2.ID)
	}
	if string(r1.Result) != string(r2.Result) {
		t.Fatalf("expected byte-identical cached tools/list result across shared-seed sessions:\ns1: %s\ns2: %s", string(r1.Result), string(r2.Result))
	}
	// s2's codec must be seeded on cache hit so RestoreText works on tokens returned from the cached payload.
	if restored := s2.Codec.RestoreText(string(r2.Result)); !strings.Contains(restored, "claude_code_context") || !strings.Contains(restored, "DeepSeek-Harness") {
		t.Fatalf("s2 codec failed to restore tokens from shared tools/list cache: %s", restored)
	}

	// Verify process-wide cache stays strictly bounded at toolsListRespCacheMaxEntries.
	for i := 0; i < toolsListRespCacheMaxEntries+30; i++ {
		globalToolsListRespCache.put(toolsListCacheKey{
			toolFp:    fmt.Sprintf("fp-%04d", i),
			toolCount: 1,
		}, json.RawMessage(`{"tools":[]}`))
	}
	globalToolsListRespCache.mu.RLock()
	cacheLen := len(globalToolsListRespCache.entries)
	globalToolsListRespCache.mu.RUnlock()
	if cacheLen > toolsListRespCacheMaxEntries {
		t.Fatalf("toolsListRespCache exceeded cap %d: got %d", toolsListRespCacheMaxEntries, cacheLen)
	}
}

type mcpWriteCountingRecorder struct {
	mu      sync.Mutex
	header  http.Header
	code    int
	writes  [][]byte
	flushes int
}

func newMcpWriteCountingRecorder() *mcpWriteCountingRecorder {
	return &mcpWriteCountingRecorder{header: make(http.Header)}
}

func (r *mcpWriteCountingRecorder) Header() http.Header { return r.header }
func (r *mcpWriteCountingRecorder) WriteHeader(code int) {
	r.mu.Lock()
	if r.code == 0 {
		r.code = code
	}
	r.mu.Unlock()
}
func (r *mcpWriteCountingRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	cp := append([]byte(nil), p...)
	r.writes = append(r.writes, cp)
	r.mu.Unlock()
	return len(p), nil
}
func (r *mcpWriteCountingRecorder) Flush() {
	r.mu.Lock()
	r.flushes++
	r.mu.Unlock()
}
func (r *mcpWriteCountingRecorder) body() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var sb strings.Builder
	for _, w := range r.writes {
		sb.Write(w)
	}
	return sb.String()
}

func TestW205_ToolsCallThreeWriteSSEAndLazyKeepalive(t *testing.T) {
	origIntv := mcpSseKeepaliveIntv
	t.Cleanup(func() { mcpSseKeepaliveIntv = origIntv })

	// 1. Fast tools/call (disallowed tool returns immediately): 3 writes, 0 keepalive ticks.
	mcpSseKeepaliveIntv = 200 * time.Millisecond
	s := NewAcpProjectSession("sid:w205-sse-fast", t.TempDir(), "")
	s.TenantKey = "tenant-sse"

	reqBody := `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"unknown_tool","arguments":{}}}`
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/mcp/"+s.TenantKey, strings.NewReader(reqBody))
	req.RemoteAddr = "127.0.0.1:44444"
	req.Header.Set("Authorization", "Bearer "+s.TenantKey)
	rec := newMcpWriteCountingRecorder()
	s.HandleMcpHTTP(rec, req)

	rec.mu.Lock()
	numWrites := len(rec.writes)
	rec.mu.Unlock()
	body := rec.body()
	if numWrites != 3 {
		t.Fatalf("expected exactly 3 w.Write calls for fast tools/call SSE reply, got %d (body=%q)", numWrites, body)
	}
	if strings.Contains(body, ": keepalive") {
		t.Fatalf("fast tools/call must not emit lazy keepalive: %q", body)
	}
	if !strings.HasPrefix(body, "event: message\ndata: ") || !strings.HasSuffix(body, "\n\n") {
		t.Fatalf("unexpected SSE reply framing: %q", body)
	}

	// 2. Slow tools/call exceeding keepalive interval emits lazy keepalive + progress notification and exits race-free.
	mcpSseKeepaliveIntv = 20 * time.Millisecond
	sSlow := NewAcpProjectSession("sid:w205-sse-slow", t.TempDir(), "")
	sSlow.TenantKey = "tenant-sse-slow"
	sSlow.SessionID = "sess-sse-slow"
	awaitMcp := mcpToolName(AwaitToolName)
	sSlow.McpToHostMap = map[string]string{awaitMcp: AwaitToolName}
	resCh := make(chan map[string]any, 1)
	sSlow.ParkedCalls["call-slow-1"] = &ParkedMcpCall{
		Call:       ToolCallItem{ID: "call-slow-1", Name: "Bash"},
		SessionID:  "sess-sse-slow",
		ResultChan: resCh,
		ParkedAt:   time.Now(),
	}
	go func() {
		time.Sleep(65 * time.Millisecond)
		resCh <- map[string]any{"content": []map[string]any{{"type": "text", "text": "done"}}}
	}()

	slowBody := fmt.Sprintf(`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":%q,"arguments":{"call_id":"call-slow-1"},"_meta":{"progressToken":"pt-1"}}}`, awaitMcp)
	req2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/mcp/"+sSlow.TenantKey, strings.NewReader(slowBody))
	req2.RemoteAddr = "127.0.0.1:44445"
	req2.Header.Set("Authorization", "Bearer "+sSlow.TenantKey)
	rec2 := newMcpWriteCountingRecorder()
	sSlow.HandleMcpHTTP(rec2, req2)

	body2 := rec2.body()
	if !strings.Contains(body2, ": keepalive\n\n") || !strings.Contains(body2, `"notifications/progress"`) || !strings.Contains(body2, `"done"`) {
		t.Fatalf("expected lazy keepalive, progress notification, and final result in slow SSE body:\n%s", body2)
	}
}

func TestW205_FixedSizeRecentToolSigsUTF8PreviewAndImmediateCompleteBatchFlush(t *testing.T) {
	// 1. UTF-8 safe preview on multi-byte CJK & 4-byte emoji payloads > 880 bytes.
	cjkPayload := []byte(`{"text":"` + strings.Repeat("中文测试内容", 200) + `"}`)
	preview := utf8SafeToolPreview(cjkPayload, 880, 220)
	if !utf8.ValidString(preview) {
		t.Fatalf("CJK preview produced invalid UTF-8: %q", preview)
	}
	if utf8.RuneCountInString(preview) != 220 {
		t.Fatalf("expected 220 runes for CJK preview, got %d", utf8.RuneCountInString(preview))
	}
	emojiPayload := []byte(`{"e":"` + strings.Repeat("🔥", 300) + `"}`)
	emojiPreview := utf8SafeToolPreview(emojiPayload, 880, 220)
	if !utf8.ValidString(emojiPreview) || utf8.RuneCountInString(emojiPreview) > 220 {
		t.Fatalf("emoji preview invalid or too long: valid=%v runes=%d", utf8.ValidString(emojiPreview), utf8.RuneCountInString(emojiPreview))
	}

	// 2. Fixed 64-byte SHA-256 hex digest in RecentToolSigs + RawArgsJSON + immediate flush on completeBatch.
	convDir := t.TempDir()
	t.Setenv("AGY_CONV_DIR", convDir)
	initConfig()
	t.Cleanup(initConfig)

	sid := "00000000-0000-4000-8000-00000000w205"
	readMcp := mcpToolName("Read")
	grepMcp := mcpToolName("Grep")
	dbPath := filepath.Join(convDir, sid+".db")
	bigArg := strings.Repeat("X", 20000)
	writeTestPlannerStepSQLite(t, dbPath, 1, buildTestPlannerStepPayload([][3]string{
		{"c1", readMcp, fmt.Sprintf(`{"file_path":"/a.go","note":%q}`, bigArg)},
		{"c2", grepMcp, `{"pattern":"func"}`},
	}))

	s := NewAcpProjectSession("sid:w205-batch", t.TempDir(), "")
	s.SessionID = sid
	s.McpToHostMap = map[string]string{
		readMcp: "Read",
		grepMcp: "Grep",
	}
	s.ToolsCatalog = []ToolDef{
		{Name: "Read", McpName: readMcp},
		{Name: "Grep", McpName: grepMcp},
	}
	turn := newActiveTurnState(nil, func() {})
	s.PromptInFlight = true
	s.activeTurn = turn

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	done := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(done)
		_ = s.executeMcpToolCall(ctx, "Read", map[string]any{"file_path": "/a.go", "note": bigArg})
	}()

	var res TurnResult
	select {
	case res = <-turn.resolveChan:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for immediate completeBatch flush")
	}
	elapsed := time.Since(start)
	if len(res.ToolCalls) != 2 || res.ToolCalls[0].Name != "Read" || res.ToolCalls[1].Name != "Grep" {
		t.Fatalf("expected 2 batched tool calls [Read, Grep], got %+v", res.ToolCalls)
	}
	if elapsed > 120*time.Millisecond {
		t.Fatalf("expected immediate completeBatch flush without batch timer delay, took %v", elapsed)
	}

	s.mu.Lock()
	sigs := append([]string(nil), s.RecentToolSigs...)
	p0 := s.ParkedCalls[res.ToolCalls[0].ID]
	p1 := s.ParkedCalls[res.ToolCalls[1].ID]
	s.mu.Unlock()

	if len(sigs) != 2 {
		t.Fatalf("expected 2 fixed-size sigs in RecentToolSigs, got %d", len(sigs))
	}
	for i, sig := range sigs {
		if len(sig) != 64 {
			t.Fatalf("RecentToolSigs[%d] must be 64-byte SHA-256 hex digest, got len=%d (%q)", i, len(sig), sig)
		}
	}
	if p0 == nil || len(p0.RawArgsJSON) < 20000 || p1 == nil || len(p1.RawArgsJSON) == 0 {
		t.Fatalf("expected RawArgsJSON cached on both parked calls, got p0=%v p1=%v", p0, p1)
	}
	cancel()
	<-done
}

func TestW206_OrphanCapStreakResetAndIsLongExecToolName(t *testing.T) {
	for _, name := range []string{"Agent", "Task", "Bash", "agent", "task", "bash"} {
		if !IsLongExecToolName(name) {
			t.Fatalf("expected IsLongExecToolName(%q) == true", name)
		}
	}
	for _, name := range []string{"Read", "Grep", "Glob", ""} {
		if IsLongExecToolName(name) {
			t.Fatalf("expected IsLongExecToolName(%q) == false", name)
		}
	}

	// Error/interrupt return (isError: true) must NOT reset orphanCapStreak.
	sErr := NewAcpProjectSession("sid:w206-streak-err", t.TempDir(), "")
	sErr.SessionID = "sess-w206-err"
	sErr.orphanCapStreak = 2
	errEntry := &ParkedMcpCall{
		Call:       ToolCallItem{ID: "call-w206-err", Name: "Bash"},
		SessionID:  "sess-w206-err",
		ResultChan: make(chan map[string]any, 1),
		ParkedAt:   time.Now(),
	}
	sErr.ParkedCalls[errEntry.Call.ID] = errEntry
	errEntry.ResultChan <- map[string]any{"content": []map[string]any{{"type": "text", "text": "Host user interrupted"}}, "isError": true}
	_ = sErr.awaitParkedEntry(context.Background(), errEntry)
	sErr.mu.Lock()
	errStreak := sErr.orphanCapStreak
	sErr.mu.Unlock()
	if errStreak != 2 {
		t.Fatalf("expected isError parked return to preserve orphanCapStreak=2, got %d", errStreak)
	}

	// Successful parked return (!isError) resets orphanCapStreak to 0.
	s := NewAcpProjectSession("sid:w206-streak", t.TempDir(), "")
	s.SessionID = "sess-w206-live"
	s.orphanCapStreak = 3
	entry := &ParkedMcpCall{
		Call:       ToolCallItem{ID: "call-w206-1", Name: "Bash"},
		SessionID:  "sess-w206-live",
		ResultChan: make(chan map[string]any, 1),
		ParkedAt:   time.Now(),
	}
	s.ParkedCalls[entry.Call.ID] = entry
	entry.ResultChan <- map[string]any{"content": []map[string]any{{"type": "text", "text": "ok"}}}

	res := s.awaitParkedEntry(context.Background(), entry)
	if isErr, _ := res["isError"].(bool); isErr {
		t.Fatalf("expected successful parked return, got %+v", res)
	}
	s.mu.Lock()
	streak := s.orphanCapStreak
	s.mu.Unlock()
	if streak != 0 {
		t.Fatalf("expected orphanCapStreak reset to 0 on successful parked tool return, got %d", streak)
	}
}

func TestW208_DoubleBufferedSubscriberQueueAndDeltaBuf(t *testing.T) {
	// 1. runSubscriber double-buffering + single trailing onBatchFlush per drained batch.
	var mu sync.Mutex
	var got []DeltaChunk
	var flushes atomic.Int32
	gate := make(chan struct{})

	turn := newActiveTurnState(nil, func() {})
	turn.AttachSubscriberWithFlush(func(c DeltaChunk) {
		<-gate
		mu.Lock()
		got = append(got, c)
		mu.Unlock()
	}, func() {
		flushes.Add(1)
	})

	// Enqueue alternating types so appendOrCoalesceDelta creates distinct items in sub.queue.
	for i := 0; i < 6; i++ {
		if i%2 == 0 {
			turn.emitSubscriberDelta(DeltaChunk{Type: "thinking", Thinking: fmt.Sprintf("th-%d", i)})
		} else {
			turn.emitSubscriberDelta(DeltaChunk{Type: "text", Text: fmt.Sprintf("tx-%d", i)})
		}
	}
	close(gate)
	turn.DrainAndDetachSubscriber(context.Background())

	mu.Lock()
	gotCount := len(got)
	mu.Unlock()
	if gotCount != 6 {
		t.Fatalf("expected all 6 chunks delivered in order, got %d", gotCount)
	}
	if flushes.Load() < 1 || flushes.Load() >= 6 {
		t.Fatalf("expected batched trailing flush count in [1..5], got %d", flushes.Load())
	}

	// 2. t.deltaBuf double-buffering with StreamRestorer clears backing slice on closeDelta().
	codec := NewReversibleSessionCodec("w208-delta-seed")
	alias := codec.EncodeOutboundText("DeepSeek-Harness")
	var restoredOut strings.Builder
	var outMu sync.Mutex
	turn2 := newActiveTurnStateWithCodec(func(c DeltaChunk) {
		outMu.Lock()
		restoredOut.WriteString(c.Text)
		outMu.Unlock()
	}, func() {}, codec)

	// Split alias across individual bytes to verify StreamRestorer + double-buffered deltaBuf.
	for i := 0; i < len(alias); i++ {
		turn2.pushDelta(DeltaChunk{Type: "text", Text: alias[i : i+1]})
	}
	turn2.closeDelta()
	turn2.DrainAndDetachSubscriber(context.Background())

	outMu.Lock()
	finalText := restoredOut.String()
	outMu.Unlock()
	if finalText != "DeepSeek-Harness" {
		t.Fatalf("expected restored text %q, got %q", "DeepSeek-Harness", finalText)
	}
	turn2.mu.Lock()
	bufNil := turn2.deltaBuf == nil
	turn2.mu.Unlock()
	if !bufNil {
		t.Fatal("expected t.deltaBuf to be nil after closeDelta so backing array is not retained")
	}
}

func TestW210_WafCleanLRUCooldownMismatchPrompt429SignalAndEffectiveRulesFile(t *testing.T) {
	origEnabled := WafAutoBisectEnabled
	origRulesFile := WafRewriteRulesFile
	origCooldown := WafBisectCooldownDur
	origTTL := WafCleanCacheTTL
	origProbeFn := wafAutoBisectProbeFn
	origMaxProbes := WafBisectMaxProbes
	t.Cleanup(func() {
		WafAutoBisectEnabled = origEnabled
		WafRewriteRulesFile = origRulesFile
		WafBisectCooldownDur = origCooldown
		WafCleanCacheTTL = origTTL
		wafAutoBisectProbeFn = origProbeFn
		WafBisectMaxProbes = origMaxProbes
		resetWafRuleCacheForTest()
	})

	tmpRules := filepath.Join(t.TempDir(), "waf_w210.json")
	WafRewriteRulesFile = tmpRules
	WafAutoBisectEnabled = true
	WafBisectCooldownDur = 15 * time.Millisecond
	WafCleanCacheTTL = 30 * time.Minute
	resetWafRuleCacheForTest()

	if got := EffectiveWafRulesFile(); got != tmpRules {
		t.Fatalf("EffectiveWafRulesFile mismatch: got %q want %q", got, tmpRules)
	}

	// 1. Probe 1 OK + Probe 2 OK (mismatch) -> marks cooldown AND populates verified-clean SHA-256 LRU.
	var probeCalls atomic.Int32
	wafAutoBisectProbeFn = func(ctx context.Context, sysText, userText string) (bool, bool, error) {
		probeCalls.Add(1)
		return true, false, nil
	}

	sysClean := "Prefer idiomatic Go error handling.\nKeep mutex critical sections small."
	res1 := RunWafAutoBisectDetailed(context.Background(), "conv-w210-1", sysClean, nil)
	if res1.Healed || res1.PromptWaf429 || res1.CleanCacheHit || res1.ProbesUsed != 2 {
		t.Fatalf("unexpected mismatch result: %+v", res1)
	}
	if !isWafBisectInCooldown() {
		t.Fatal("expected markWafBisectCooldown() to be invoked on WAF_AUTOBISECT_PROBE_MISMATCH")
	}

	// Wait for cooldown to expire; repeat with identical candidates must hit verified-clean LRU with 0 probes!
	time.Sleep(25 * time.Millisecond)
	if isWafBisectInCooldown() {
		t.Fatal("expected cooldown to have expired")
	}
	callsBeforeHit := probeCalls.Load()
	res2 := RunWafAutoBisectDetailed(context.Background(), "conv-w210-1", sysClean, nil)
	if !res2.CleanCacheHit || res2.ProbesUsed != 0 || probeCalls.Load() != callsBeforeHit {
		t.Fatalf("expected verified-clean LRU hit with 0 probes, got res=%+v deltaProbes=%d", res2, probeCalls.Load()-callsBeforeHit)
	}

	// Bumping wafPersistEpoch invalidates verified-clean LRU immediately.
	wafPersistEpoch.Add(1)
	res3 := RunWafAutoBisectDetailed(context.Background(), "conv-w210-1", sysClean, nil)
	if res3.CleanCacheHit || res3.ProbesUsed != 2 {
		t.Fatalf("expected LRU invalidation after wafPersistEpoch bump, got %+v", res3)
	}
	time.Sleep(25 * time.Millisecond)

	// Verify 256-entry LRU capacity cap and LRU eviction order.
	globalWafCleanCache.reset()
	ep := wafPersistEpoch.Load()
	now := time.Now()
	var key0 [32]byte
	for i := 0; i < wafCleanCacheMaxEntries+20; i++ {
		k := hashBisectCandidates([]bisectCandidate{{Text: fmt.Sprintf("cand-lru-%04d", i)}})
		if i == 0 {
			key0 = k
		}
		globalWafCleanCache.markClean(k, ep, now)
	}
	if gotLen := globalWafCleanCache.len(); gotLen != wafCleanCacheMaxEntries {
		t.Fatalf("expected LRU capped at %d entries, got %d", wafCleanCacheMaxEntries, gotLen)
	}
	if globalWafCleanCache.isClean(key0, ep, now) {
		t.Fatal("expected oldest LRU entry key0 to be evicted")
	}

	// 2. Prompt-specific WAF 429 signal: baseOK && fullHit429 && !healed (e.g. non-isolatable / budget exhausted).
	resetWafRuleCacheForTest()
	WafBisectMaxProbes = 6
	wafAutoBisectProbeFn = func(ctx context.Context, sysText, userText string) (bool, bool, error) {
		if sysText == "" {
			return true, false, nil // Probe 1 baseline succeeds -> account NOT throttled
		}
		// Any non-empty subset with >=2 lines hits 429, single line succeeds (disjunctive/conjunctive pair).
		if strings.Count(sysText, "\n") >= 1 {
			return false, true, nil
		}
		return true, false, nil
	}
	ctxWithFlag, promptWafFlag := WithWafPrompt429Flag(context.Background())
	resPrompt := RunWafAutoBisectDetailed(ctxWithFlag, "conv-w210-prompt", "Rule alpha sentence.\nRule beta sentence.", nil)
	if resPrompt.Healed || !resPrompt.PromptWaf429 {
		t.Fatalf("expected PromptWaf429=true when baseOK && fullHit429 && !healed, got %+v", resPrompt)
	}
	if !promptWafFlag.Load() {
		t.Fatal("expected WithWafPrompt429Flag atomic bool to be set true")
	}

	// Header and sentinel error helpers.
	hdr := make(http.Header)
	if HasWafPrompt429Header(hdr) {
		t.Fatal("expected empty header to not have X-Agy-Waf-Prompt-429")
	}
	StampWafPrompt429Header(hdr)
	if hdr.Get(internalWafPrompt429Header) != "1" || !HasWafPrompt429Header(hdr) {
		t.Fatalf("expected %s=1, got %q", internalWafPrompt429Header, hdr.Get(internalWafPrompt429Header))
	}
	wrappedErr := fmt.Errorf("upstream: %w", &WafPrompt429Error{Detail: "code 429"})
	if !IsWafPrompt429Error(wrappedErr) || IsWafPrompt429Error(errors.New("other")) {
		t.Fatalf("unexpected IsWafPrompt429Error result on %v", wrappedErr)
	}

	// 3. Genuine upstream throttle (Probe 1 fails) must NOT set PromptWaf429.
	resetWafRuleCacheForTest()
	wafAutoBisectProbeFn = func(ctx context.Context, sysText, userText string) (bool, bool, error) {
		return false, true, nil
	}
	ctx2, flag2 := WithWafPrompt429Flag(context.Background())
	resThrottle := RunWafAutoBisectDetailed(ctx2, "conv-w210-throttle", "Rule alpha sentence.", nil)
	if resThrottle.PromptWaf429 || flag2.Load() {
		t.Fatalf("genuine upstream throttle must NOT set PromptWaf429: %+v", resThrottle)
	}
}

func TestW206B1_AwaitParkedEntryLongExecRelayPolicy(t *testing.T) {
	resetMonitorTripsForTest()
	t.Cleanup(resetMonitorTripsForTest)

	t.Setenv("AGY_TOOL_RELAY_MS", "15")
	t.Setenv("AGY_MAX_TOOL_RELAYS", "")
	t.Setenv("AGY_PARKED_TTL_SEC", "")
	origMaxRelays := MaxToolRelays
	origParkedTtl := ParkedTtl
	gwcfg.Reload()
	MaxToolRelays = gwcfg.Current().MaxToolRelays
	ParkedTtl = gwcfg.Current().ParkedTtl
	t.Cleanup(func() {
		MaxToolRelays = origMaxRelays
		ParkedTtl = origParkedTtl
		gwcfg.Reload()
	})

	lowMem := CgroupMemoryStatus{
		Version:         2,
		LimitBytes:      8 << 30,
		WorkingSetBytes: 3 << 30,
		UsagePct:        37.5,
		HasLiveUsage:    true,
	}
	cgroupMemReaderMu.Lock()
	origReader := cgroupMemReaderOverride
	cgroupMemReaderOverride = func() CgroupMemoryStatus { return lowMem }
	cgroupMemReaderMu.Unlock()
	t.Cleanup(func() {
		cgroupMemReaderMu.Lock()
		cgroupMemReaderOverride = origReader
		cgroupMemReaderMu.Unlock()
	})

	now := time.Now()
	accID := currentProcessAccountID()
	SyncMonitorBudgetCalls(accID, 50, now.Add(4*time.Hour).Format(time.RFC3339), now)

	// 1. Long-exec Agent/Bash tools under <60% RAM & Green budget allow relays #3 and #4 even at 360s parked (>240s/300s default, <480s).
	for _, toolName := range []string{"Agent", "Bash"} {
		s := NewAcpProjectSession("sid:w206b1-"+strings.ToLower(toolName), t.TempDir(), "")
		s.SessionID = "sess-w206b1-" + strings.ToLower(toolName)
		s.LastUsedAt = time.Now()
		parkedAt := time.Now().Add(-360 * time.Second)
		entry := &ParkedMcpCall{
			Call:       ToolCallItem{ID: "call-w206b1-" + toolName, Name: toolName},
			SessionID:  s.SessionID,
			ResultChan: make(chan map[string]any, 1),
			ParkedAt:   parkedAt,
			RelayCount: 2, // Next relay is #3 (would be killed under default MaxToolRelays=2 / 240s-300s).
		}
		s.ParkedSince = parkedAt
		s.orphanRelayHops = 2
		s.lastOrphanRelayAt = time.Now().Add(-30 * time.Second)
		s.ParkedCalls[entry.Call.ID] = entry

		res3 := s.awaitParkedEntry(context.Background(), entry)
		if isErr, _ := res3["isError"].(bool); isErr {
			t.Fatalf("%s relay #3 at 360s must be allowed under <60%% RAM & Green budget, got error: %#v", toolName, res3)
		}
		if entry.RelayCount != 3 {
			t.Fatalf("%s expected RelayCount=3 after relay #3, got %d", toolName, entry.RelayCount)
		}

		// Relay #4 at 360s must also succeed (widened cap = 4 relays / 480s).
		s.mu.Lock()
		s.lastOrphanRelayAt = time.Now().Add(-30 * time.Second)
		s.mu.Unlock()
		res4 := s.awaitParkedEntry(context.Background(), entry)
		if isErr, _ := res4["isError"].(bool); isErr {
			t.Fatalf("%s relay #4 at 360s must be allowed under widened 4-relay/480s policy, got error: %#v", toolName, res4)
		}
		if entry.RelayCount != 4 {
			t.Fatalf("%s expected RelayCount=4 after relay #4, got %d", toolName, entry.RelayCount)
		}

		// Relay #5 exceeds widened cap of 4 relays -> must hibernate/cap.
		s.mu.Lock()
		s.lastOrphanRelayAt = time.Now().Add(-30 * time.Second)
		s.mu.Unlock()
		res5 := s.awaitParkedEntry(context.Background(), entry)
		if isErr, _ := res5["isError"].(bool); !isErr {
			t.Fatalf("%s relay #5 must hit 4-relay cap and hibernate, got %#v", toolName, res5)
		}
	}

	// 2. Long-exec Bash parked past widened 480s TTL (490s) hits TTL cap.
	sTtl := NewAcpProjectSession("sid:w206b1-ttl", t.TempDir(), "")
	sTtl.SessionID = "sess-w206b1-ttl"
	sTtl.LastUsedAt = time.Now()
	oldParkedAt := time.Now().Add(-490 * time.Second)
	ttlEntry := &ParkedMcpCall{
		Call:       ToolCallItem{ID: "call-w206b1-ttl", Name: "Bash"},
		SessionID:  sTtl.SessionID,
		ResultChan: make(chan map[string]any, 1),
		ParkedAt:   oldParkedAt,
		RelayCount: 0,
	}
	sTtl.ParkedSince = oldParkedAt
	sTtl.ParkedCalls[ttlEntry.Call.ID] = ttlEntry
	resTtl := sTtl.awaitParkedEntry(context.Background(), ttlEntry)
	if isErr, _ := resTtl["isError"].(bool); !isErr {
		t.Fatalf("Bash parked 490s (>480s widened TTL) must hit cap, got %#v", resTtl)
	}

	// 3. Negative control: non-long-exec Read tool still enforces default 2-relay cap even under <60% RAM & Green.
	sRead := NewAcpProjectSession("sid:w206b1-read", t.TempDir(), "")
	sRead.SessionID = "sess-w206b1-read"
	sRead.LastUsedAt = time.Now()
	readEntry := &ParkedMcpCall{
		Call:       ToolCallItem{ID: "call-w206b1-read", Name: "Read"},
		SessionID:  sRead.SessionID,
		ResultChan: make(chan map[string]any, 1),
		ParkedAt:   time.Now().Add(-20 * time.Second),
		RelayCount: 2,
	}
	sRead.orphanRelayHops = 2
	sRead.lastOrphanRelayAt = time.Now().Add(-30 * time.Second)
	sRead.ParkedCalls[readEntry.Call.ID] = readEntry
	resRead := sRead.awaitParkedEntry(context.Background(), readEntry)
	if isErr, _ := resRead["isError"].(bool); !isErr {
		t.Fatalf("Read tool relay #3 must hit default 2-relay cap, got %#v", resRead)
	}
}

func TestW205B1_OutOfOrderAndConcurrentSiblingToolCalls(t *testing.T) {
	convDir := t.TempDir()
	t.Setenv("AGY_CONV_DIR", convDir)
	initConfig()
	t.Cleanup(initConfig)

	readMcp := mcpToolName("Read")
	grepMcp := mcpToolName("Grep")

	// Subtest 1: Out-of-order arrival (Call 1 arrives before Call 0) must NOT set completeBatch=true;
	// it must retain the 15ms batchTimer instead of flushing immediately while Call 0 is still in flight.
	t.Run("out_of_order_call1_before_call0_retains_batch_timer", func(t *testing.T) {
		sid := "00000000-0000-4000-8000-w205b1ooo001"
		dbPath := filepath.Join(convDir, sid+".db")
		writeTestPlannerStepSQLite(t, dbPath, 1, buildTestPlannerStepPayload([][3]string{
			{"c0", readMcp, `{"file_path":"/a.go"}`},
			{"c1", grepMcp, `{"pattern":"func"}`},
		}))

		s := NewAcpProjectSession("sid:w205b1-ooo", t.TempDir(), "")
		s.SessionID = sid
		s.McpToHostMap = map[string]string{readMcp: "Read", grepMcp: "Grep"}
		s.ToolsCatalog = []ToolDef{
			{Name: "Read", McpName: readMcp},
			{Name: "Grep", McpName: grepMcp},
		}
		turn := newActiveTurnState(nil, func() {})
		s.PromptInFlight = true
		s.activeTurn = turn

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		// Launch Call 1 (proposal index 1) BEFORE Call 0 (proposal index 0).
		done1 := make(chan struct{})
		go func() {
			defer close(done1)
			_ = s.executeMcpToolCall(ctx, "Grep", map[string]any{"pattern": "func"})
		}()

		// Wait until Call 1 has parked and recorded LastPlannerBatchIdx=1.
		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) {
			s.mu.Lock()
			idx := s.LastPlannerBatchIdx
			s.mu.Unlock()
			if idx == 1 {
				break
			}
			time.Sleep(500 * time.Microsecond)
		}
		// Verify turn was NOT immediately flushed (completeBatch must be false when curPos != 0).
		select {
		case early := <-turn.resolveChan:
			t.Fatalf("Call 1 (curPos=1) must NOT set completeBatch=true and flush immediately; got early flush: %+v", early.ToolCalls)
		default:
		}

		// Deliver Call 0 into the armed 15ms batch window and verify BOTH calls flush together in one turn.
		call0 := ToolCallItem{ID: "acp_call0_ooo", Name: "Read", Input: map[string]any{"file_path": "/a.go"}}
		s.mu.Lock()
		s.ParkedCalls[call0.ID] = &ParkedMcpCall{
			Call:       call0,
			SessionID:  sid,
			ResultChan: make(chan map[string]any, 1),
			ParkedAt:   time.Now(),
		}
		s.mu.Unlock()
		s.enqueueToolCallsToTurn([]ToolCallItem{call0}, false, false)

		var res TurnResult
		select {
		case res = <-turn.resolveChan:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for batch flush")
		}
		if len(res.ToolCalls) != 2 {
			t.Fatalf("expected both Call 1 and Call 0 in flushed turn, got %+v", res.ToolCalls)
		}
		cancel()
		<-done1
	})

	// Subtest 2: True concurrent race where Call 1 enters executeMcpToolCall BEFORE Call 0 pre-dispatches it,
	// pauses in the unlocked readLatestPlannerToolCallsWithWait window while Call 0 pre-dispatches Call 1
	// (and RunTurn clears activeTurn=nil), then Call 1 re-acquires s.mu.Lock().
	// Verify Call 1 matches PendingSiblingCalls without double-parking or dropping, and receives its result cleanly.
	t.Run("call0_predispatches_call1_while_call1_unlocked", func(t *testing.T) {
		sid := "00000000-0000-4000-8000-w205b1race02"
		dbPath := filepath.Join(convDir, sid+".db")
		// Seed step 0 initially so Call 1 enters readLatestPlannerToolCallsWithWait(sid, 0) and pauses unlocked.
		writeTestPlannerStepSQLite(t, dbPath, 0, buildTestPlannerStepPayload([][3]string{
			{"prev", readMcp, `{"file_path":"/old.go"}`},
		}))
		// Keep a pre-opened writer handle on the same SQLite inode so inserting step 1 is <0.5ms.
		step1Payload := buildTestPlannerStepPayload([][3]string{
			{"c0", readMcp, `{"file_path":"/a.go"}`},
			{"c1", grepMcp, `{"pattern":"func"}`},
		})
		writerDB, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)", filepath.ToSlash(dbPath)))
		if err != nil {
			t.Fatalf("open writer sqlite: %v", err)
		}
		defer writerDB.Close()

		s := NewAcpProjectSession("sid:w205b1-race", t.TempDir(), "")
		s.SessionID = sid
		s.LastPlannerBatchIdx = 0
		s.McpToHostMap = map[string]string{readMcp: "Read", grepMcp: "Grep"}
		s.ToolsCatalog = []ToolDef{
			{Name: "Read", McpName: readMcp},
			{Name: "Grep", McpName: grepMcp},
		}
		turn := newActiveTurnState(nil, func() {})
		s.PromptInFlight = true
		s.activeTurn = turn

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		res1Ch := make(chan map[string]any, 1)
		go func() {
			res1Ch <- s.executeMcpToolCall(ctx, "Grep", map[string]any{"pattern": "func"})
		}()

		// Wait until Call 1 has passed the initial PendingSiblingCalls check and entered the unlocked window.
		deadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(deadline) {
			s.mu.Lock()
			nSigs := len(s.RecentToolSigs)
			s.mu.Unlock()
			if nSigs >= 1 {
				break
			}
			time.Sleep(500 * time.Microsecond)
		}
		s.mu.Lock()
		if len(s.RecentToolSigs) == 0 {
			s.mu.Unlock()
			t.Fatal("Call 1 did not reach unlocked window in time")
		}
		s.mu.Unlock()

		// Let Call 1 advance into its final 20ms backoff (past attempts 0/1/2 + 5ms + 10ms)
		// then insert step 1 on the same inode and run Call 0 before Call 1 wakes up.
		time.Sleep(24 * time.Millisecond)
		if _, err := writerDB.Exec(`INSERT OR REPLACE INTO steps (idx, step_type, status, metadata, step_payload) VALUES (1, 15, 3, ?, ?)`, []byte{}, step1Payload); err != nil {
			t.Fatalf("insert step 1: %v", err)
		}

		res0Ch := make(chan map[string]any, 1)
		go func() {
			res0Ch <- s.executeMcpToolCall(ctx, "Read", map[string]any{"file_path": "/a.go"})
		}()

		var turnRes TurnResult
		select {
		case turnRes = <-turn.resolveChan:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for Call 0 completeBatch flush")
		}
		if len(turnRes.ToolCalls) != 2 || turnRes.ToolCalls[0].Name != "Read" || turnRes.ToolCalls[1].Name != "Grep" {
			t.Fatalf("expected [Read, Grep] batched by Call 0, got %+v", turnRes.ToolCalls)
		}

		// Simulate RunTurn returning tool_use to host (clearing activeTurn while PromptInFlight remains true).
		s.mu.Lock()
		s.activeTurn = nil
		s.mu.Unlock()

		// Wait until Call 1 finishes its unlocked wait and drains PendingSiblingCalls via post-unlock re-check.
		drainDeadline := time.Now().Add(500 * time.Millisecond)
		for time.Now().Before(drainDeadline) {
			s.mu.Lock()
			pend := len(s.PendingSiblingCalls)
			s.mu.Unlock()
			if pend == 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}

		s.mu.Lock()
		parkedCount := len(s.ParkedCalls)
		pendingCount := len(s.PendingSiblingCalls)
		sigsCount := len(s.RecentToolSigs)
		p0 := s.ParkedCalls[turnRes.ToolCalls[0].ID]
		p1 := s.ParkedCalls[turnRes.ToolCalls[1].ID]
		s.mu.Unlock()

		if parkedCount != 2 {
			t.Fatalf("expected exactly 2 parked calls (no double-parking of Call 1), got %d", parkedCount)
		}
		if pendingCount != 0 {
			t.Fatalf("expected PendingSiblingCalls drained to 0 by Call 1 post-unlock re-check, got %d", pendingCount)
		}
		if sigsCount != 2 {
			t.Fatalf("expected duplicate RecentToolSigs cleaned up to 2, got %d", sigsCount)
		}
		if p0 == nil || p1 == nil {
			t.Fatalf("expected both Call 0 and pre-dispatched Call 1 in ParkedCalls, got p0=%v p1=%v", p0, p1)
		}

		// Deliver tool results for both calls and verify both MCP goroutines return their respective results cleanly.
		p0.ResultChan <- map[string]any{"content": []map[string]any{{"type": "text", "text": "read-ok"}}}
		p1.ResultChan <- map[string]any{"content": []map[string]any{{"type": "text", "text": "grep-ok"}}}

		select {
		case r1 := <-res1Ch:
			if isErr, _ := r1["isError"].(bool); isErr {
				t.Fatalf("Call 1 returned unexpected error: %#v", r1)
			}
			raw1, _ := json.Marshal(r1)
			if !strings.Contains(string(raw1), "grep-ok") {
				t.Fatalf("Call 1 did not receive pre-dispatched sibling result: %s", string(raw1))
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for Call 1 result")
		}
		select {
		case r0 := <-res0Ch:
			raw0, _ := json.Marshal(r0)
			if !strings.Contains(string(raw0), "read-ok") {
				t.Fatalf("Call 0 did not receive its result: %s", string(raw0))
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for Call 0 result")
		}
	})

	// Subtest 3: Concurrent parallel arrival of Call 1 and Call 0 — regardless of lock ordering,
	// both calls are delivered in a single TurnResult with zero drops and zero double-parking.
	t.Run("concurrent_call1_and_call0_zero_drop_zero_double_park", func(t *testing.T) {
		sid := "00000000-0000-4000-8000-w205b1ooo003"
		dbPath := filepath.Join(convDir, sid+".db")
		writeTestPlannerStepSQLite(t, dbPath, 1, buildTestPlannerStepPayload([][3]string{
			{"c0", readMcp, `{"file_path":"/a.go"}`},
			{"c1", grepMcp, `{"pattern":"func"}`},
		}))

		s := NewAcpProjectSession("sid:w205b1-ooo-pair", t.TempDir(), "")
		s.SessionID = sid
		s.McpToHostMap = map[string]string{readMcp: "Read", grepMcp: "Grep"}
		s.ToolsCatalog = []ToolDef{
			{Name: "Read", McpName: readMcp},
			{Name: "Grep", McpName: grepMcp},
		}
		turn := newActiveTurnState(nil, func() {})
		s.PromptInFlight = true
		s.activeTurn = turn

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		done1 := make(chan struct{})
		done0 := make(chan struct{})
		go func() {
			defer close(done1)
			_ = s.executeMcpToolCall(ctx, "Grep", map[string]any{"pattern": "func"})
		}()
		go func() {
			defer close(done0)
			_ = s.executeMcpToolCall(ctx, "Read", map[string]any{"file_path": "/a.go"})
		}()

		var res TurnResult
		select {
		case res = <-turn.resolveChan:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for combined turn flush")
		}
		if len(res.ToolCalls) != 2 {
			t.Fatalf("expected both parallel sibling calls in single turn (neither dropped), got %d: %+v", len(res.ToolCalls), res.ToolCalls)
		}
		seenNames := map[string]bool{}
		for _, tc := range res.ToolCalls {
			seenNames[tc.Name] = true
		}
		if !seenNames["Read"] || !seenNames["Grep"] {
			t.Fatalf("expected both Read and Grep in flushed turn, got %+v", res.ToolCalls)
		}
		s.mu.Lock()
		parkedLen := len(s.ParkedCalls)
		s.mu.Unlock()
		if parkedLen != 2 {
			t.Fatalf("expected exactly 2 parked calls (no double-parking), got %d", parkedLen)
		}
		cancel()
		<-done1
		<-done0
	})
}

func TestW205B2_ToolsListOutboundNameAliasSeedingAndCacheGuard(t *testing.T) {
	resetToolsListRespCacheForTest()
	t.Cleanup(resetToolsListRespCacheForTest)

	const toolName = "roo_helper_coding_agent"
	cat := []ToolDef{
		{
			Name:        toolName,
			McpName:     mcpToolName(toolName),
			Description: "Run helper",
		},
	}
	fp := toolCatalogFingerprint(cat)
	const sharedCodecKey = "ws-shared-codec-key-w205b2"

	makeSess := func(convKey, tenant string) *AcpProjectSession {
		s := NewAcpProjectSession(convKey, t.TempDir(), "")
		s.TenantKey = tenant
		s.Codec = NewReversibleSessionCodec(sharedCodecKey)
		s.InitialToolsCatalog = append([]ToolDef(nil), cat...)
		s.ToolsCatalog = s.InitialToolsCatalog
		s.ToolFingerprint = fp
		s.cachedInitToolsPtr = toolSliceDataPtr(s.InitialToolsCatalog)
		s.cachedInitToolsLen = len(s.InitialToolsCatalog)
		s.cachedInitToolsFp = fp
		return s
	}

	doToolsList := func(s *AcpProjectSession, idExpr string) (int, string) {
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"method":"tools/list","params":{}}`, idExpr)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18890/mcp/"+s.TenantKey, strings.NewReader(body))
		req.RemoteAddr = "127.0.0.1:45679"
		req.Header.Set("Authorization", "Bearer "+s.TenantKey)
		rec := httptest.NewRecorder()
		s.HandleMcpHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}

	s1 := makeSess("sid:w205b2-s1", "tenant-b2-s1")
	s2 := makeSess("sid:w205b2-s2", "tenant-b2-s2")

	// Session 1 seeds OutboundName before AliasCount() is read and populates the shared cache.
	code1, out1 := doToolsList(s1, "1")
	if code1 != http.StatusOK {
		t.Fatalf("s1 tools/list failed: %d %s", code1, out1)
	}
	if s1.Codec.AliasCount() == 0 {
		t.Fatalf("expected s1 codec to register alias for OutboundName(%q), got AliasCount=0 (out1=%s)", toolName, out1)
	}
	if !strings.Contains(out1, "wsseg_") {
		t.Fatalf("expected encoded wsseg_ alias in s1 tools/list output: %s", out1)
	}

	// Verify the pre-encode aliasCount=0 key was NEVER poisoned in globalToolsListRespCache.
	zeroKey := toolsListCacheKey{
		toolFp:           fp,
		toolCount:        len(cat),
		codecSeed:        sharedCodecKey,
		codecAliasCount:  0,
		bridgeServerName: sessionBridgeServerName(cat),
	}
	if _, poisoned := globalToolsListRespCache.get(zeroKey); poisoned {
		t.Fatalf("globalToolsListRespCache must NOT contain an entry under pre-encode aliasCount=0 key")
	}

	// Session 2 shares CodecKey -> SeedFromToolsCatalogOnce registers the alias BEFORE cache lookup,
	// hits the shared cache, and codec2.RestoreText restores the original tool name cleanly.
	code2, out2 := doToolsList(s2, "2")
	if code2 != http.StatusOK {
		t.Fatalf("s2 tools/list failed: %d %s", code2, out2)
	}
	if s2.Codec.AliasCount() != s1.Codec.AliasCount() {
		t.Fatalf("expected s2 codec AliasCount=%d to match s1=%d", s2.Codec.AliasCount(), s1.Codec.AliasCount())
	}

	var r1, r2 struct {
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal([]byte(out1), &r1); err != nil {
		t.Fatalf("unmarshal s1: %v", err)
	}
	if err := json.Unmarshal([]byte(out2), &r2); err != nil {
		t.Fatalf("unmarshal s2: %v", err)
	}
	if string(r1.Result) != string(r2.Result) {
		t.Fatalf("expected byte-identical cached result across sessions:\ns1=%s\ns2=%s", string(r1.Result), string(r2.Result))
	}

	restored := s2.Codec.RestoreText(string(r2.Result))
	expectedOutbound := cat[0].OutboundName()
	if !strings.Contains(restored, expectedOutbound) {
		t.Fatalf("codec2.RestoreText failed to restore %q from cached tools/list result: %s", expectedOutbound, restored)
	}
}

func TestW2C03_IsWafPrompt429InContext(t *testing.T) {
	if isWafPrompt429InContext(nil) {
		t.Fatal("expected isWafPrompt429InContext(nil) == false")
	}
	if isWafPrompt429InContext(context.Background()) {
		t.Fatal("expected isWafPrompt429InContext(Background) == false")
	}
	ctx, flag := WithWafPrompt429Flag(context.Background())
	if isWafPrompt429InContext(ctx) {
		t.Fatal("expected isWafPrompt429InContext(ctx) == false before mark")
	}
	markWafPrompt429InContext(ctx)
	if !flag.Load() || !isWafPrompt429InContext(ctx) {
		t.Fatal("expected isWafPrompt429InContext(ctx) == true after markWafPrompt429InContext")
	}
}
