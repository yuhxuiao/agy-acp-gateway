package main

import (
	"bytes"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	protocol "agy-acp-gateway-go/internal/protocol"
	gwstore "agy-acp-gateway-go/internal/store"
)

func buildRealisticHotPathFixture(tb testing.TB) (rawSys string, rawTools []any, messages []map[string]any, body map[string]any, cwd string) {
	tb.Helper()
	cwd = tb.TempDir()

	// ~25KB Claude Code / Pi style system prompt with Primary working directory
	var sysBuf strings.Builder
	sysBuf.WriteString("You are Claude Code, Anthropic's official CLI for Claude.\n")
	sysBuf.WriteString("Primary working directory: " + cwd + "\n\n")
	for i := 0; i < 120; i++ {
		fmt.Fprintf(&sysBuf, "Rule %03d: Follow clean engineering practices, check tests in `src/module_%02d/handler.go`, avoid touching `.claude/settings.json` or https://docs.example.com/guide/%d unless requested.\n", i, i%20, i)
	}
	rawSys = sysBuf.String()

	// 20 tools with nested JSON schemas
	toolNames := []string{
		"Read", "Write", "Edit", "MultiEdit", "Bash", "Grep", "Glob", "LS",
		"TodoWrite", "TodoRead", "NotebookEdit", "WebFetch", "Task", "Agent",
		"mcp__dbx__execute_query", "mcp__dbx__list_tables", "mcp__git__status",
		"mcp__git__diff", "mcp__browser__open", "mcp__browser__click",
	}
	rawTools = make([]any, 0, len(toolNames))
	for i, name := range toolNames {
		rawTools = append(rawTools, map[string]any{
			"name":        name,
			"description": fmt.Sprintf("Workspace tool %s (#%d) to inspect or modify repository files and run diagnostics without modifying external state.", name, i),
			"input_schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path":    map[string]any{"type": "string", "description": "Relative or absolute path inside the repository"},
					"command": map[string]any{"type": "string", "description": "Shell command or query payload to run"},
					"options": map[string]any{
						"type": "object",
						"properties": map[string]any{
							"limit":   map[string]any{"type": "integer", "description": "Max items to return"},
							"offset":  map[string]any{"type": "integer", "description": "Offset into results"},
							"filters": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
						},
					},
				},
				"required": []any{"path"},
			},
		})
	}

	// 150 alternating messages (~1.2MB total, realistic tool_use + tool_result with code/logs/paths)
	var sampleChunk strings.Builder
	for j := 0; j < 85; j++ {
		fmt.Fprintf(&sampleChunk, "  line %04d: func handleRequest_%d(ctx context.Context, path string) error { /* /Users/dev/project/internal/pkg_%d/service.go */ return nil }\n", j, j, j%10)
	}
	toolOutputStr := sampleChunk.String() // ~13KB per tool_result

	messages = make([]map[string]any, 0, 150)
	messages = append(messages, map[string]any{
		"role": "user",
		"content": []any{
			map[string]any{
				"type":          "text",
				"text":          "Investigate performance and cache drop behavior in go-gateway across the repository.",
				"cache_control": map[string]any{"type": "ephemeral"},
			},
		},
	})
	for i := 1; i < 149; i += 2 {
		callID := fmt.Sprintf("acp_call_%04d", i)
		messages = append(messages, map[string]any{
			"role": "assistant",
			"content": []any{
				map[string]any{"type": "text", "text": fmt.Sprintf("Checking module %d and running diagnostics.", i)},
				map[string]any{"type": "tool_use", "id": callID, "name": "Read", "input": map[string]any{"path": fmt.Sprintf("internal/pkg_%d/service.go", i%10)}},
			},
		})
		trContent := toolOutputStr
		if i%15 == 1 {
			trContent = "<system-reminder>Context note for turn</system-reminder>\n" + trContent
		}
		messages = append(messages, map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "tool_result", "tool_use_id": callID, "content": trContent},
			},
		})
	}
	// Ensure 150th message is a tool_result turn
	messages = append(messages, map[string]any{
		"role": "user",
		"content": []any{
			map[string]any{"type": "tool_result", "tool_use_id": "acp_call_latest", "content": toolOutputStr},
		},
	})

	body = map[string]any{
		"model":      "gemini-4-neon",
		"max_tokens": 32000,
		"system":     rawSys,
		"tools":      rawTools,
		"messages":   messages,
		"stream":     true,
		"metadata":   map[string]any{"user_id": "user_abc_session_8f8b550a-4a29-4c65-94ec-7c5e0ffb8b6b"},
	}
	return rawSys, rawTools, messages, body, cwd
}

func BenchmarkHotPath_Components(b *testing.B) {
	rawSys, rawTools, messages, body, cwd := buildRealisticHotPathFixture(b)
	_ = os.MkdirAll(cwd, 0755)
	sysText := PruneClientSystemPrompt(rawSys)
	toolsCat := sanitizeToolsCatalog(rawTools)
	req := httptest.NewRequest("POST", "/v1/messages", nil)
	req.Header.Set("User-Agent", "claude-cli/2.1.305")
	req.Header.Set("x-claude-code-session-id", "8f8b550a-4a29-4c65-94ec-7c5e0ffb8b6b")

	codec := NewReversibleSessionCodec("bench-tenant-key")
	codec.SeedFromToolsCatalog(toolsCat)
	codec.SeedFromConversationOnce(sysText, messages[:len(messages)-1])

	b.Run("SeedFromConversationOnce_Warm", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			codec.SeedFromConversationOnce(sysText, messages[:len(messages)-1])
		}
	})

	b.Run("PruneClientSystemPrompt_Warm", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = PruneClientSystemPrompt(rawSys)
		}
	})

	b.Run("SanitizeToolsCatalog_Warm", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = sanitizeToolsCatalog(rawTools)
		}
	})

	b.Run("ExtractCwdFromSystem", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = extractCwdFromSystem(sysText, messages)
		}
	})

	b.Run("ComputeTurnReqFp", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = computeTurnRequestFingerprintWithDirective("gemini-4-neon", "xhigh", sysText, toolsCat, messages, "")
		}
	})

	b.Run("SeedFromToolsCatalog_x2_Warm", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			codec.SeedFromToolsCatalog(toolsCat)
			codec.SeedFromToolsCatalog(toolsCat)
		}
	})

	b.Run("FormatParkedToolResult_13KB_Clean", func(b *testing.B) {
		b.ReportAllocs()
		tr := ToolResultInput{
			ToolCallID: "acp_call_latest",
			Content:    messages[len(messages)-1]["content"].([]any)[0].(map[string]any)["content"].(string),
		}
		for i := 0; i < b.N; i++ {
			_ = formatParkedToolResultText(tr, codec, "OK")
		}
	})

	b.Run("SystemPromptDelta_1LineDrift", func(b *testing.B) {
		b.ReportAllocs()
		drifted := sysText + "\nCurrent branch: feature/hotpath-opt"
		for i := 0; i < b.N; i++ {
			_ = systemPromptDelta(sysText, drifted)
		}
	})

	b.Run("ComputeMessagesSliceFp", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_ = computeMessagesSliceFingerprint(messages)
		}
	})

	b.Run("Composite_HTTPReq_To_MCPUnblock", func(b *testing.B) {
		b.ReportAllocs()
		tr := ToolResultInput{
			ToolCallID: "acp_call_latest",
			Content:    messages[len(messages)-1]["content"].([]any)[0].(map[string]any)["content"].(string),
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rSys := rawSystemText(body["system"])
			pSys := PruneClientSystemPrompt(rSys)
			_ = extractCwdFromSystem(pSys, messages)
			tCat := sanitizeToolsCatalog(body["tools"])
			_ = toolCatalogFingerprint(tCat)
			_ = deriveConversationKey(req, body, pSys, tCat, messages)
			_ = computeFirstUserFingerprint(messages)
			_ = computeTurnRequestFingerprintWithDirective("gemini-4-neon", "xhigh", pSys, tCat, messages, "")
			codec.SeedFromToolsCatalog(tCat)
			codec.SeedFromToolsCatalog(tCat)
			codec.SeedFromConversationOnce(pSys, messages[:len(messages)-1])
			_ = extractToolResultsFromMessages(messages)
			_ = computeMessagesSliceFingerprint(messages)
			_ = formatParkedToolResultText(tr, codec, "OK")
		}
	})

	b.Run("Composite_HTTPReq_To_MCPUnblock_Precomputed", func(b *testing.B) {
		b.ReportAllocs()
		tr := ToolResultInput{
			ToolCallID: "acp_call_latest",
			Content:    messages[len(messages)-1]["content"].([]any)[0].(map[string]any)["content"].(string),
		}
		warmFp := toolCatalogFingerprint(toolsCat)
		codec.SeedFromToolsCatalogOnce(warmFp, toolsCat)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rSys := rawSystemText(body["system"])
			pSys := PruneClientSystemPrompt(rSys)
			c := extractCwdFromSystem(pSys, messages)
			tCat := sanitizeToolsCatalog(body["tools"])
			tFp, tDigests := toolCatalogFingerprintAndDigests(tCat)
			firstFp := computeFirstUserFingerprint(messages)
			_ = deriveConversationKeyWithFirstFp(req, body, pSys, tCat, messages, firstFp)
			_ = computeTurnRequestFingerprintPrecomputed("gemini-4-neon", "xhigh", c, tDigests, messages, "")
			codec.SeedFromToolsCatalogOnce(tFp, tCat)
			codec.SeedFromToolsCatalogOnce(tFp, tCat)
			codec.SeedFromConversationOnce(pSys, messages[:len(messages)-1])
			_ = extractToolResultsFromMessages(messages)
			_ = formatParkedToolResultText(tr, codec, "OK")
		}
	})
}

func TestHotPathInvariants(t *testing.T) {
	t.Run("CodecSeeding_SQLiteRestore_InPlaceUpdate_TenantSwitch", func(t *testing.T) {
		initCat := []ToolDef{
			{
				Name:        "Read",
				Description: "Inspect <claude_custom>files</claude_custom> in /Users/dev/DeepSeek Harness/repo",
				Parameters:  map[string]any{"type": "object", "properties": map[string]any{"path": map[string]any{"description": "Path inside /Users/dev/DeepSeek Harness/repo"}}},
			},
		}
		updatedCat := append(append([]ToolDef(nil), initCat...), ToolDef{
			Name:        "Deploy",
			Description: "Trigger <codex_deploy>job</codex_deploy> for workspace",
			Parameters:  map[string]any{"type": "object"},
		})
		fpInit := toolCatalogFingerprint(initCat)
		fpUpd := toolCatalogFingerprint(updatedCat)

		// (a) Post-restart SQLite hydration: fresh Codec with existing session ToolFingerprint MUST seed.
		codec := NewReversibleSessionCodec("tenant-A")
		if codec.IsToolsFPSeeded(fpInit) {
			t.Fatal("fresh codec must not claim init tools fp is seeded")
		}
		codec.SeedFromToolsCatalogOnce(fpInit, initCat)
		if !codec.IsToolsFPSeeded(fpInit) {
			t.Fatal("expected init tools fp to be marked seeded")
		}
		if codec.Count() == 0 {
			t.Fatal("expected sensitive tokens from initCat to be seeded into fresh codec")
		}

		// (b) TOOLS_UPDATED_IN_PLACE: both fpInit and fpUpd stay memoized without thrashing.
		codec.SeedFromToolsCatalogOnce(fpUpd, updatedCat)
		if !codec.IsToolsFPSeeded(fpInit) || !codec.IsToolsFPSeeded(fpUpd) {
			t.Fatal("expected both initial and updated tool catalog fps to remain seeded")
		}
		enc := codec.EncodeOutboundText("<codex_deploy>run</codex_deploy>")
		if strings.Contains(enc, "codex_deploy") {
			t.Fatalf("expected updated tool tag to be encoded, got %q", enc)
		}

		// History seeding once then short-circuiting.
		msgs := []map[string]any{
			{"role": "user", "content": "check <anthropic_note>alpha</anthropic_note>"},
		}
		codec.SeedFromConversationOnce("", msgs)
		if !codec.IsHistorySeeded() {
			t.Fatal("expected history to be marked seeded")
		}
		countAfterFirst := codec.Count()
		// Subsequent call with unseen tag must be skipped when history is already seeded.
		codec.SeedFromConversationOnce("", []map[string]any{
			{"role": "user", "content": "check <claude_unseen_second>beta</claude_unseen_second>"},
		})
		if codec.Count() != countAfterFirst {
			t.Fatalf("expected second SeedFromConversationOnce to short-circuit, count %d -> %d", countAfterFirst, codec.Count())
		}

		// (c) SetTenantKey: same key keeps state; different key resets both historySeeded & seededToolFps.
		codec.SetTenantKey("tenant-A")
		if !codec.IsHistorySeeded() || !codec.IsToolsFPSeeded(fpInit) || !codec.IsToolsFPSeeded(fpUpd) {
			t.Fatal("same-key SetTenantKey must not reset seeded state")
		}
		codec.SetTenantKey("tenant-B")
		if codec.IsHistorySeeded() || codec.IsToolsFPSeeded(fpInit) || codec.IsToolsFPSeeded(fpUpd) {
			t.Fatal("changed SetTenantKey must reset historySeeded and seededToolFps")
		}
	})

	t.Run("WafCacheInvalidation_SystemAndTools", func(t *testing.T) {
		dir := t.TempDir()
		wafPath := filepath.Join(dir, "waf_rewrite_rules.json")
		origPath := WafRewriteRulesFile
		WafRewriteRulesFile = wafPath
		resetWafRuleCacheForTest()
		t.Cleanup(func() {
			WafRewriteRulesFile = origPath
			resetWafRuleCacheForTest()
		})

		rawSys := "Workspace guide.\n- unique waf sentinel line alpha beta gamma\nEnd."
		rawTools := []any{
			map[string]any{
				"name":         "Echo",
				"description":  "<workspace-context>unique waf sentinel line alpha beta gamma</workspace-context>",
				"input_schema": map[string]any{"type": "object"},
			},
		}
		p1 := PruneClientSystemPrompt(rawSys)
		if !strings.Contains(p1, "unique waf sentinel line alpha beta gamma") {
			t.Fatalf("expected sentinel before WAF rule, got %q", p1)
		}
		t1 := sanitizeToolsCatalog(rawTools)
		if len(t1) == 0 || !strings.Contains(t1[0].Description, "unique waf sentinel line alpha beta gamma") {
			t.Fatalf("expected tool sentinel before WAF rule, got %+v", t1)
		}
		// Mutate WAF file directly on disk (bypassing persistDynamicWafRule) and invalidate
		// the 1s W1-10 stat cache to prove live os.Stat invalidation on TTL expiry.
		ruleJSON := `{"version":1,"rules":[{"id":"r1","literal":"unique waf sentinel line alpha beta gamma","replacement":"","source":"test","createdAt":"2026-11-19T00:00:00Z"}]}`
		if err := os.WriteFile(wafPath, []byte(ruleJSON), 0600); err != nil {
			t.Fatalf("write waf rules: %v", err)
		}
		invalidateWafStatCache()
		p2 := PruneClientSystemPrompt(rawSys)
		if strings.Contains(p2, "unique waf sentinel line alpha beta gamma") {
			t.Fatalf("expected PruneClientSystemPrompt cache invalidated after WAF file edit, got %q", p2)
		}
		t2 := sanitizeToolsCatalog(rawTools)
		if len(t2) == 0 || strings.Contains(t2[0].Description, "unique waf sentinel line alpha beta gamma") {
			t.Fatalf("expected sanitizeToolsCatalog cache invalidated after WAF file edit, got %+v", t2)
		}
	})

	t.Run("ExtractCwdPrecedenceAndLiveStat", func(t *testing.T) {
		dir0 := filepath.Join(t.TempDir(), "primary_ws")
		dir1 := filepath.Join(t.TempDir(), "fallback_ws")
		if err := os.MkdirAll(dir0, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(dir1, 0755); err != nil {
			t.Fatal(err)
		}
		sys := fmt.Sprintf("Primary working directory: %s\nWORKSPACE_DIR: %s\n", dir0, dir1)
		if got := extractCwdFromSystem(sys, nil); got != dir0 {
			t.Fatalf("expected primary dir %q, got %q", dir0, got)
		}
		// Remove dir0: live os.Stat must fall through to dir1 without returning stale cached dir0.
		if err := os.Remove(dir0); err != nil {
			t.Fatal(err)
		}
		if got := extractCwdFromSystem(sys, nil); got != dir1 {
			t.Fatalf("after removing primary dir, expected fallback dir %q, got %q", dir1, got)
		}
	})

	t.Run("PrecomputedReqFpAndLazyCancelledHistFp", func(t *testing.T) {
		rawSys, rawTools, messages, _, cwd := buildRealisticHotPathFixture(t)
		sysText := PruneClientSystemPrompt(rawSys)
		toolsCat := sanitizeToolsCatalog(rawTools)
		_, digests := toolCatalogFingerprintAndDigests(toolsCat)

		wantFp := computeTurnRequestFingerprintWithDirective("gemini-4-neon", "xhigh", sysText, toolsCat, messages, "dir-tok")
		gotFp := computeTurnRequestFingerprintPrecomputed("gemini-4-neon", "xhigh", cwd, digests, messages, "dir-tok")
		if gotFp != wantFp {
			t.Fatalf("precomputed reqFp mismatch: got %q want %q", gotFp, wantFp)
		}

		var calls atomic.Int32
		meta := &turnDetachMeta{
			cancelledHistFpFn: func() string {
				calls.Add(1)
				return computeMessagesSliceFingerprint(messages)
			},
		}
		if calls.Load() != 0 {
			t.Fatal("lazy cancelledHistFpFn must not run eagerly")
		}
		resolved := meta.resolveCancelledHistFp()
		wantHist := computeMessagesSliceFingerprint(messages)
		if resolved != wantHist || calls.Load() != 1 {
			t.Fatalf("lazy cancelledHistFp mismatch: got %q want %q (calls=%d)", resolved, wantHist, calls.Load())
		}
	})

	t.Run("PersistUsageBatchVersionGuardAndRODBReuse", func(t *testing.T) {
		dir := t.TempDir()
		st := &StateStore{}
		st.Init(filepath.Join(dir, "gateway.db"))
		defer st.Close()

		v0 := st.Version()
		n, err := st.persistUsageBatchWithForkPurge("sid-empty", cursorMeta{dbSize: 100, dbMtimeNs: 1, lastStepIdx: -1}, nil, "", -1)
		if err != nil || n != 0 {
			t.Fatalf("empty persist failed: n=%d err=%v", n, err)
		}
		if st.Version() != v0 {
			t.Fatalf("empty usage batch without fork purge must not bump store version (%d -> %d)", v0, st.Version())
		}

		step := ParsedModelStep{
			SessionID:      "sid-nonempty",
			StepIdx:        3,
			SourceCategory: "CLAUDE_GW",
			TsSec:          time.Now().Unix(),
			ModelID:        "gemini-4-neon",
			ModelTier:      "xhigh",
			RawIn:          1000,
			RawCr:          9000,
			OutTok:         200,
		}
		n, err = st.persistUsageBatchWithForkPurge("sid-nonempty", cursorMeta{dbSize: 200, dbMtimeNs: 2, lastStepIdx: 3}, []ParsedModelStep{step}, "", -1)
		if err != nil || n != 1 {
			t.Fatalf("non-empty persist failed: n=%d err=%v", n, err)
		}
		if st.Version() != v0+1 {
			t.Fatalf("non-empty usage batch must bump store version (%d -> %d)", v0, st.Version())
		}

		// Verify QueryStepTierAndMaxIdxAfterDB parity and SyncUsageStepsFromDirWithRODB reuse.
		convDir := filepath.Join(dir, "convs")
		if err := os.MkdirAll(convDir, 0755); err != nil {
			t.Fatal(err)
		}
		sid := "11111111-2222-3333-4444-555555555555"
		sessDBPath := filepath.Join(convDir, sid+".db")
		sdb, err := sql.Open("sqlite", sqliteFileURI(sessDBPath, "_pragma=journal_mode(WAL)"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = sdb.Exec(`CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB);
CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB);`)
		if err != nil {
			t.Fatal(err)
		}
		// Build a valid step metadata blob with model enum 1039 (gemini-4-neon xhigh or known enum) & tokens.
		// Field 9 (length-delimited usage): field 1 = modelEnum (1037 = gemini-4-carbon high), field 2 = inTok (500), field 3 = outTok (120), field 5 = crTok (4500).
		encodeVarint := func(v uint64) []byte {
			var out []byte
			for v >= 0x80 {
				out = append(out, byte(v)|0x80)
				v >>= 7
			}
			return append(out, byte(v))
		}
		var usageSub []byte
		usageSub = append(usageSub, 0x08) // field 1 varint
		usageSub = append(usageSub, encodeVarint(1037)...)
		usageSub = append(usageSub, 0x10) // field 2 varint
		usageSub = append(usageSub, encodeVarint(500)...)
		usageSub = append(usageSub, 0x18) // field 3 varint
		usageSub = append(usageSub, encodeVarint(120)...)
		usageSub = append(usageSub, 0x28) // field 5 varint
		usageSub = append(usageSub, encodeVarint(4500)...)
		var metaBlob []byte
		metaBlob = append(metaBlob, (9<<3)|2)
		metaBlob = append(metaBlob, encodeVarint(uint64(len(usageSub)))...)
		metaBlob = append(metaBlob, usageSub...)

		if _, err := sdb.Exec(`INSERT INTO steps (idx, step_type, metadata, step_payload) VALUES (1, 10, ?, ?), (5, 15, ?, ?)`, metaBlob, []byte("non-model"), metaBlob, []byte("payload")); err != nil {
			t.Fatal(err)
		}
		_ = sdb.Close()

		roDB, err := openReadOnlySQLite(sessDBPath)
		if err != nil {
			t.Fatal(err)
		}
		defer roDB.Close()

		fullSteps, fullOK := gwstore.QueryModelStepsFromDB(roDB, sid, "HOST", map[string]bool{sid: true}, -1, time.Now().Unix())
		tierFast, maxFast, fastOK := gwstore.QueryStepTierAndMaxIdxAfterDB(roDB, -1)
		if !fullOK || !fastOK || len(fullSteps) != 1 {
			t.Fatalf("parity check failed: fullOK=%v fastOK=%v len=%d", fullOK, fastOK, len(fullSteps))
		}
		if tierFast != fullSteps[0].ModelTier || maxFast != fullSteps[0].StepIdx {
			t.Fatalf("QueryStepTierAndMaxIdxAfterDB mismatch: got (%q, %d) want (%q, %d)", tierFast, maxFast, fullSteps[0].ModelTier, fullSteps[0].StepIdx)
		}

		var roLookups atomic.Int32
		ingested := st.SyncUsageStepsFromDirWithRODB(convDir, map[string]bool{sid: true}, func(gotSid string) *sql.DB {
			if strings.EqualFold(gotSid, sid) {
				roLookups.Add(1)
				return roDB
			}
			return nil
		})
		if ingested != 1 || roLookups.Load() != 1 {
			t.Fatalf("expected SyncUsageStepsFromDirWithRODB to ingest 1 step using roDB lookup (ingested=%d lookups=%d)", ingested, roLookups.Load())
		}
	})

	t.Run("ConversationHotWALReductionAndFallback", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "gateway.db")
		st := &StateStore{}
		st.Init(dbPath)
		defer st.Close()

		// Build a realistic ~200KB tool catalog + system prompt session.
		bigTools := make([]ToolDef, 25)
		pad := strings.Repeat("schema_doc_token_", 200)
		for i := range bigTools {
			bigTools[i] = ToolDef{
				Name:        fmt.Sprintf("tool_%02d", i),
				McpName:     fmt.Sprintf("ws_tool_%02d_1234567890ab", i),
				Description: fmt.Sprintf("Tool %d %s", i, pad),
				Parameters:  map[string]any{"type": "object", "properties": map[string]any{"arg": map[string]any{"type": "string", "description": pad}}},
			}
		}
		bigSys := strings.Repeat("Workspace rule line for cache testing.\n", 800)

		s := NewAcpProjectSession("conv-hot-test", dir, bigSys)
		s.SessionID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
		s.ModelID = "gemini-4-neon"
		s.ThoughtLevel = "xhigh"
		s.InitialSystemText = bigSys
		s.InitialToolsCatalog = append([]ToolDef(nil), bigTools...)
		s.ToolsCatalog = append([]ToolDef(nil), bigTools...)
		s.ToolFingerprint = toolCatalogFingerprint(bigTools)
		s.HistoryFingerprint = "hist-fp-1"
		s.ClientID = "claude-code"
		s.ClientLabel = "Claude Code"
		s.Protocol = "Anthropic"
		s.MessageCount = 2
		s.SessionReuses = 0
		s.LastCachedReadTokens = 10000
		s.LastSeenDbStepIdx = 1
		s.LastSeenGenMetaIdx = 1

		// Cold turn 1: full upsert into conversations + conversation_hot.
		st.InsertTurnAndUpsertSession(s, TurnHistoryEntry{
			TurnIndex:     1,
			CompletedAtMs: time.Now().UnixMilli(),
			SessionID:     s.SessionID,
			Mode:          "cold_start",
			Model:         s.ModelID,
			ThoughtLevel:  s.ThoughtLevel,
			StopReason:    "tool_use",
		})
		// Checkpoint WAL and disable auto-checkpoint so WAL file size measures exact total bytes written across 20 turns.
		// Note: close readDB temporarily so TRUNCATE checkpoint resets WAL file to 0 bytes before the 20-turn window.
		st.mu.Lock()
		_, _ = st.db.Exec(`PRAGMA wal_autocheckpoint = 0`)
		_, _ = st.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
		st.mu.Unlock()
		var baseWalSize int64
		if wi, errW := os.Stat(dbPath + "-wal"); errW == nil {
			baseWalSize = wi.Size()
		}

		// Run 20 hot turns with unchanged static blobs, varying state/counters like real production turns.
		states := []string{"BusyPrompting", "ParkedWaitingTool", "LiveIdle"}
		for i := 2; i <= 21; i++ {
			s.mu.Lock()
			s.MessageCount = i * 2
			s.SessionReuses = i - 1
			s.LastCachedReadTokens = 10000 + i*1000
			s.LastSeenDbStepIdx = i
			s.LastSeenGenMetaIdx = i
			s.LastUsedAt = time.Now().Add(time.Duration(i) * time.Second)
			s.mu.Unlock()
			snap, ok := captureSessionSnapshot(s)
			if !ok {
				t.Fatal("captureSessionSnapshot failed")
			}
			snap.State = states[i%len(states)]
			st.InsertTurnWithSnapshot(snap, true, s.ConvKey, TurnHistoryEntry{
				TurnIndex:     i,
				CompletedAtMs: time.Now().UnixMilli() + int64(i),
				SessionID:     s.SessionID,
				Mode:          "parked_mcp_resume",
				Model:         s.ModelID,
				ThoughtLevel:  s.ThoughtLevel,
				StopReason:    "tool_use",
			})
		}

		walInfo, err := os.Stat(dbPath + "-wal")
		if err != nil {
			t.Fatalf("stat wal: %v", err)
		}
		hotDelta := walInfo.Size() - baseWalSize
		if baseWalSize == 0 {
			hotDelta = walInfo.Size()
		}
		// Prove conversations table was NOT rewritten on hot turns (msg_count stays at cold turn 1's 2)
		// while conversation_hot has msg_count=42.
		var baseMsgCnt, hotMsgCnt int
		st.mu.Lock()
		_ = st.db.QueryRow(`SELECT msg_count FROM conversations WHERE conv_key = ?`, "conv-hot-test").Scan(&baseMsgCnt)
		_ = st.db.QueryRow(`SELECT msg_count FROM conversation_hot WHERE conv_key = ?`, "conv-hot-test").Scan(&hotMsgCnt)
		st.mu.Unlock()
		if baseMsgCnt != 2 || hotMsgCnt != 42 {
			t.Fatalf("expected conversations.msg_count=2 (untouched) and conversation_hot.msg_count=42, got base=%d hot=%d", baseMsgCnt, hotMsgCnt)
		}
		// Compare against 20 full-blob upserts on a second DB to verify >90% WAL write reduction.
		fullDBPath := filepath.Join(dir, "gateway_full.db")
		stFull := &StateStore{}
		stFull.Init(fullDBPath)
		defer stFull.Close()
		snapFull, _ := captureSessionSnapshot(s)
		snapFull.BlobGen = 0 // Force full upsertConversationSQL every turn
		stFull.InsertTurnWithSnapshot(snapFull, true, s.ConvKey, TurnHistoryEntry{TurnIndex: 1, CompletedAtMs: time.Now().UnixMilli(), SessionID: s.SessionID, Mode: "cold_start", Model: s.ModelID, ThoughtLevel: s.ThoughtLevel, StopReason: "tool_use"})
		stFull.mu.Lock()
		_, _ = stFull.db.Exec(`PRAGMA wal_autocheckpoint = 0`)
		_, _ = stFull.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
		stFull.mu.Unlock()
		for i := 2; i <= 21; i++ {
			snapFull.MsgCount = i * 2
			snapFull.SessionReuses = i - 1
			snapFull.LastCachedTok = 10000 + i*1000
			snapFull.LastDbStepIdx = i
			snapFull.LastGenMetaIdx = i
			snapFull.State = states[i%len(states)]
			snapFull.UpdatedAtMs = time.Now().UnixMilli() + int64(i)*1000
			stFull.InsertTurnWithSnapshot(snapFull, true, s.ConvKey, TurnHistoryEntry{TurnIndex: i, CompletedAtMs: time.Now().UnixMilli() + int64(i), SessionID: s.SessionID, Mode: "parked_mcp_resume", Model: s.ModelID, ThoughtLevel: s.ThoughtLevel, StopReason: "tool_use"})
		}
		fullWalInfo, err := os.Stat(fullDBPath + "-wal")
		if err != nil {
			t.Fatalf("stat full wal: %v", err)
		}
		rawToolsJSON, _ := json.Marshal(bigTools)
		inlineBlobBaseline := int64(20) * int64(2*len(rawToolsJSON)+2*len(bigSys))
		t.Logf("20-turn WAL size: conversation_hot=%d bytes (delta=%d) vs cas_full_upsert=%d bytes (%.1f%% reduction) vs uncas_inline_baseline=%d bytes (%.1f%% reduction)",
			walInfo.Size(), hotDelta, fullWalInfo.Size(), (1.0-float64(walInfo.Size())/float64(fullWalInfo.Size()))*100,
			inlineBlobBaseline, (1.0-float64(walInfo.Size())/float64(inlineBlobBaseline))*100)
		// W2-03 blob_cas offloads large blobs even on full upserts (~5x smaller than un-CAS'd baseline).
		// Verify both >85% reduction vs un-CAS'd inline blob baseline (and <800 KiB absolute 20-turn WAL budget)
		// AND >35% further WAL reduction over CAS-deduplicated full upserts.
		if walInfo.Size() >= 800*1024 || walInfo.Size()*100 >= inlineBlobBaseline*15 {
			t.Fatalf("expected <800 KiB WAL and >85%% reduction vs un-CAS'd inline baseline: hot=%d vs baseline=%d", walInfo.Size(), inlineBlobBaseline)
		}
		if walInfo.Size()*100 >= fullWalInfo.Size()*65 {
			t.Fatalf("expected >35%% WAL write reduction even over CAS full upsert: hot=%d vs full=%d", walInfo.Size(), fullWalInfo.Size())
		}

		// Verify RestoreSingleSession merges hot counters with full blobs.
		restored := st.RestoreSingleSession("conv-hot-test")
		if restored == nil {
			t.Fatal("RestoreSingleSession returned nil")
		}
		if restored.MessageCount != 42 || restored.SessionReuses != 20 || restored.LastCachedReadTokens != 31000 ||
			restored.LastSeenDbStepIdx != 21 || restored.LastSeenGenMetaIdx != 21 {
			t.Fatalf("restored hot counters mismatch: msg=%d reuses=%d cached=%d dbIdx=%d genIdx=%d",
				restored.MessageCount, restored.SessionReuses, restored.LastCachedReadTokens,
				restored.LastSeenDbStepIdx, restored.LastSeenGenMetaIdx)
		}
		if len(restored.InitialToolsCatalog) != len(bigTools) || len(restored.ToolsCatalog) != len(bigTools) || restored.SystemText != bigSys {
			t.Fatalf("restored blobs mismatch: initTools=%d curTools=%d sysLen=%d",
				len(restored.InitialToolsCatalog), len(restored.ToolsCatalog), len(restored.SystemText))
		}

		// Verify Prometheus totals reflect hot session_reuses (20).
		_, _, _, reusesTot, _ := st.queryPrometheusTotals()
		if reusesTot != 20 {
			t.Fatalf("expected queryPrometheusTotals reuses=20, got %d", reusesTot)
		}

		// Verify fallback on RowsAffected==0 (simulate external delete of conversation_hot).
		st.mu.Lock()
		_, _ = st.db.Exec(`DELETE FROM conversation_hot WHERE conv_key = ?`, "conv-hot-test")
		st.mu.Unlock()
		s.mu.Lock()
		s.MessageCount = 44
		s.SessionReuses = 21
		s.mu.Unlock()
		st.UpsertSession(s)
		restored2 := st.RestoreSingleSession("conv-hot-test")
		if restored2 == nil || restored2.MessageCount != 44 || restored2.SessionReuses != 21 {
			t.Fatalf("expected fallback full upsert after missing conversation_hot row, got %+v", restored2)
		}

		// W1-01: volatile ThoughtLevel/SystemText changes persist to conversation_hot without
		// rewriting conversations, and RestoreSingleSession overlays them seamlessly.
		s.mu.Lock()
		s.ThoughtLevel = "high"
		s.SystemText = bigSys + "\nUpdated rule."
		s.mu.Unlock()
		st.UpsertSession(s)
		var hotTier string
		st.mu.Lock()
		err = st.db.QueryRow(`SELECT thought_level FROM conversation_hot WHERE conv_key = ?`, "conv-hot-test").Scan(&hotTier)
		st.mu.Unlock()
		if err != nil || hotTier != "high" {
			t.Fatalf("expected volatile change to persist thought_level='high' in conversation_hot, got %q (err=%v)", hotTier, err)
		}
		restored3 := st.RestoreSingleSession("conv-hot-test")
		if restored3 == nil || restored3.ThoughtLevel != "high" || restored3.SystemText != bigSys+"\nUpdated rule." {
			t.Fatalf("expected RestoreSingleSession to overlay hot ThoughtLevel/SystemText, got %+v", restored3)
		}
		// Structural blob change (ModelID) still bumps BlobGen and persists to conversations.
		s.mu.Lock()
		s.ModelID = "gemini-4-carbon"
		s.mu.Unlock()
		st.UpsertSession(s)
		var dbModel string
		st.mu.Lock()
		err = st.db.QueryRow(`SELECT model_id FROM conversations WHERE conv_key = ?`, "conv-hot-test").Scan(&dbModel)
		st.mu.Unlock()
		if err != nil || dbModel != "gemini-4-carbon" {
			t.Fatalf("expected structural blob change to persist model_id='gemini-4-carbon' in conversations, got %q (err=%v)", dbModel, err)
		}
	})
}

// ---------------------------------------------------------------------------
// W3-09: Permanent Prod-Scale SQLite Query-Plan, Zero-SHM, Write-Byte Guards
//        & End-to-End Root Hotpath Benchmarks
// ---------------------------------------------------------------------------

type procSelfIOStats struct {
	wchar      int64
	writeBytes int64
}

func readProcSelfIO() (procSelfIOStats, bool) {
	if runtime.GOOS != "linux" {
		return procSelfIOStats{}, false
	}
	raw, err := os.ReadFile("/proc/self/io")
	if err != nil {
		return procSelfIOStats{}, false
	}
	var st procSelfIOStats
	var gotWchar, gotWrite bool
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		v, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "wchar:":
			st.wchar = v
			gotWchar = true
		case "write_bytes:":
			st.writeBytes = v
			gotWrite = true
		}
	}
	return st, gotWchar && gotWrite
}

func explainQueryPlanW3(t *testing.T, db *sql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := db.Query("EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN failed for %q: %v", query, err)
	}
	defer rows.Close()
	var details []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatalf("scan EXPLAIN QUERY PLAN: %v", err)
		}
		details = append(details, detail)
	}
	return details
}

func assertNoTempBTreePlan(t *testing.T, label string, details []string) {
	t.Helper()
	if len(details) == 0 {
		t.Fatalf("%s: empty EXPLAIN QUERY PLAN output", label)
	}
	for _, d := range details {
		if strings.Contains(strings.ToUpper(d), "USE TEMP B-TREE") {
			t.Fatalf("%s: regression detected — query plan uses TEMP B-TREE:\n%s", label, strings.Join(details, "\n"))
		}
	}
}

func TestW3_09_SQLiteQueryPlanZeroSHMAndWriteByteRegression(t *testing.T) {
	t.Run("QueryPlans_ZeroTempBTree_ProdScale", func(t *testing.T) {
		tmp := t.TempDir()
		st := &StateStore{}
		st.Init(filepath.Join(tmp, "w3_09_plans.db"))
		defer func() {
			st.Flush()
			st.mu.Lock()
			if st.db != nil {
				_ = st.db.Close()
			}
			st.mu.Unlock()
		}()

		nowSec := time.Now().Unix()
		nowMs := time.Now().UnixMilli()
		targetCwd := filepath.Join(tmp, "workspace-prod")
		targetHistFp := "histfp_w3_09_prod_unique"
		targetSid := "90000000-0000-4000-8000-000000000001"

		// Seed prod-scale rows inside a single transaction so SQLite planner sees realistic cardinality.
		st.mu.Lock()
		tx, err := st.db.Begin()
		if err != nil {
			st.mu.Unlock()
			t.Fatalf("begin tx: %v", err)
		}
		for i := 0; i < 500; i++ {
			sid := fmt.Sprintf("90000000-0000-4000-8000-%012d", (i%20)+1)
			ts := nowSec - int64(500-i)*15
			if _, err := tx.Exec(`
INSERT INTO usage_steps (
  session_id, step_idx, source_cat, ts_sec, ttft_ms, stream_ms, elapsed_ms, tps, decode_tps,
  model_enum, model_id, model_label, model_family, model_tier, quota_group,
  raw_in, raw_cr, aligned_in, aligned_cr, out_tok, vis_out_tok, th_tok,
  has_thinking, cw_tok, tier_mult, in_cost_usd, cr_cost_usd, out_cost_usd,
  th_cost_usd, cost_usd, base1x_cost_usd, nocache_cost_usd, saved_usd, is_dsh_bridge, served_model
) VALUES (?, ?, 'GW_API', ?, 450, 1200, 1650, 42.5, 58.0,
  1427, 'gemini-4-neon', 'Gemini 4 Neon', 'gemini', 'ultra', 'gemini',
  1200, 32000, 1200, 32000, 180, 120, 60,
  1, 0, 1.0, 0.002, 0.004, 0.003,
  0.001, 0.010, 0.010, 0.050, 0.040, 1, 'gemini-4-neon')`,
				sid, i, ts); err != nil {
				_ = tx.Rollback()
				st.mu.Unlock()
				t.Fatalf("insert usage_step %d: %v", i, err)
			}
		}
		for i := 0; i < 200; i++ {
			ck := fmt.Sprintf("fp:session_%03d:ag:scopeA:u:01", i)
			sid := fmt.Sprintf("90000000-0000-4000-8000-%012d", i+1)
			cwd := filepath.Join(tmp, fmt.Sprintf("ws-%03d", i))
			hfp := fmt.Sprintf("histfp_other_%03d", i)
			if i == 0 {
				ck = "fp:target_prod:ag:scopeA:u:01"
				sid = targetSid
				cwd = targetCwd
				hfp = targetHistFp
			}
			if _, err := tx.Exec(`
INSERT INTO conversations (
  conv_key, agy_session_id, tenant_key, cwd, model_id, thought_level, tool_fp,
  system_text, msg_count, history_fp, state,
  created_at_ms, updated_at_ms, compaction_rollovers, session_reuses
) VALUES (?, ?, 'tenant-prod', ?, 'gemini-4-neon', 'high', 'tfp', 'sys', 12, ?, 'ACTIVE', ?, ?, ?, ?)`,
				ck, sid, cwd, hfp, nowMs-60000, nowMs-int64(i)*1000, i%3, i%5+1); err != nil {
				_ = tx.Rollback()
				st.mu.Unlock()
				t.Fatalf("insert conversation %d: %v", i, err)
			}
			if _, err := tx.Exec(`
INSERT INTO conversation_hot (
  conv_key, agy_session_id, msg_count, history_fp, cwd,
  compaction_rollovers, session_reuses, updated_at_ms
) VALUES (?, ?, 12, ?, ?, ?, ?, ?)`,
				ck, sid, hfp, cwd, i%3, i%5+1, nowMs-int64(i)*1000); err != nil {
				_ = tx.Rollback()
				st.mu.Unlock()
				t.Fatalf("insert conversation_hot %d: %v", i, err)
			}
		}
		for i := 0; i < 120; i++ {
			if _, err := tx.Exec(`
INSERT INTO turns (
  conv_key, agy_session_id, turn_idx, mode, model_id, thought_level, stop_reason,
  elapsed_ms, ttft_ms, tps, in_tok, cached_tok, out_tok, thinking_tok,
  steps_in_prompt, usage_source, cache_hit_rate, completed_at_ms
) VALUES (?, ?, ?, 'sticky_delta', 'gemini-4-neon', 'high', 'end_turn',
  1200, 400, 55.0, 1000, 32000, 200, 50,
  1, 'db', '97.0%', ?)`,
				fmt.Sprintf("fp:scopeA:session_%03d", i%20),
				fmt.Sprintf("90000000-0000-4000-8000-%012d", (i%20)+1),
				i+1, nowMs-int64(120-i)*1000); err != nil {
				_ = tx.Rollback()
				st.mu.Unlock()
				t.Fatalf("insert turn %d: %v", i, err)
			}
		}
		if err := tx.Commit(); err != nil {
			st.mu.Unlock()
			t.Fatalf("commit seed tx: %v", err)
		}
		_, _ = st.db.Exec(`ANALYZE`)
		st.mu.Unlock()

		// 1) EXPLAIN QUERY PLAN checks: 0 USE TEMP B-TREE across all prod hot queries.
		rDB, rel := st.acquireReadDB()
		if rDB == nil {
			t.Fatal("acquireReadDB returned nil")
		}
		activeStepsSQL := `
SELECT session_id, step_idx, source_cat, ts_sec, ttft_ms, stream_ms, elapsed_ms, tps, decode_tps,
       model_enum, model_id, model_label, model_family, model_tier, quota_group,
       raw_in, raw_cr, aligned_in, aligned_cr, out_tok, vis_out_tok, th_tok,
       has_thinking, cw_tok, tier_mult, in_cost_usd, cr_cost_usd, out_cost_usd,
       th_cost_usd, cost_usd, base1x_cost_usd, nocache_cost_usd, saved_usd, is_dsh_bridge, served_model
FROM usage_steps
WHERE ts_sec >= ?
ORDER BY ts_sec ASC, step_idx ASC`

		planSteps := explainQueryPlanW3(t, rDB, activeStepsSQL, nowSec-3600)
		assertNoTempBTreePlan(t, "QueryActiveUsageStepsSince", planSteps)

		planRestoreFp := explainQueryPlanW3(t, rDB, restoreFpHotLookupSQL, targetHistFp, targetCwd, nowMs-7*24*3600*1000, 20)
		assertNoTempBTreePlan(t, "RestoreFpSessionByHistoryFingerprint", planRestoreFp)

		planPromTurns := explainQueryPlanW3(t, rDB, promTurnsAggregateSQL)
		assertNoTempBTreePlan(t, "RenderPrometheusMetrics(promTurnsAggregateSQL)", planPromTurns)

		planPromConv := explainQueryPlanW3(t, rDB, promConvCountersSQL)
		assertNoTempBTreePlan(t, "RenderPrometheusMetrics(promConvCountersSQL)", planPromConv)
		rel()

		// 2) Functional verification on prod-scale seeded store.
		gwSids := map[string]bool{targetSid: true}
		steps, okSteps := st.QueryActiveUsageStepsSince(gwSids, nowSec-3600)
		if !okSteps || len(steps) == 0 {
			t.Fatalf("QueryActiveUsageStepsSince failed: ok=%v len=%d", okSteps, len(steps))
		}
		restored := st.RestoreFpSessionByHistoryFingerprint("scopeA", targetCwd, targetHistFp, 20)
		if restored == nil || restored.HibernatedSessionID != targetSid {
			t.Fatalf("RestoreFpSessionByHistoryFingerprint failed: got %+v", restored)
		}

		// 3) RenderPrometheusMetrics steady-state 0-DB-query check.
		st.hydratePrometheusTotalsLocked()
		prevStore := GlobalStore
		GlobalStore = st
		defer func() { GlobalStore = prevStore }()

		gs := NewGatewayServer()
		defer gs.Close()

		qBefore := st.promDBQueries.Load()
		promText := RenderPrometheusMetrics(gs)
		qAfter := st.promDBQueries.Load()
		if qAfter != qBefore {
			t.Fatalf("RenderPrometheusMetrics executed DB queries on steady state: before=%d after=%d", qBefore, qAfter)
		}
		if !strings.Contains(promText, "agy_gateway_turns_total") || !strings.Contains(promText, "agy_gateway_session_reuses_total") {
			t.Fatalf("RenderPrometheusMetrics missing expected series: %s", promText)
		}
	})

	t.Run("ColdSessionSync_ZeroSHM", func(t *testing.T) {
		tmp := t.TempDir()
		convDir := filepath.Join(tmp, "conversations")
		if err := os.MkdirAll(convDir, 0o755); err != nil {
			t.Fatal(err)
		}
		sid := "90000000-0000-4000-8000-00000000c01d"
		dbPath := filepath.Join(convDir, sid+".db")
		nowSec := time.Now().Unix() - 90

		func() {
			dsn := sqliteFileURI(dbPath, "_pragma=journal_mode(WAL)&_pragma=busy_timeout(2000)")
			db, err := sql.Open("sqlite", dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(`
CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, metadata BLOB, step_payload BLOB);
CREATE TABLE gen_metadata (idx INTEGER PRIMARY KEY, data BLOB);
`); err != nil {
				t.Fatal(err)
			}
			payload := protoBytes(20, protoBytes(1, []byte("ok")))
			for i := 0; i < 12; i++ {
				usage := protoUint(1, 1427)
				usage = append(usage, protoUint(2, uint64(1000+i*10))...)
				usage = append(usage, protoUint(3, uint64(120+i))...)
				usage = append(usage, protoUint(5, uint64(8000+i*100))...)
				meta := append(protoBytes(1, protoUint(1, uint64(nowSec+int64(i)))), protoBytes(6, protoUint(1, uint64(nowSec+int64(i)+1)))...)
				meta = append(meta, protoBytes(7, protoUint(1, uint64(nowSec+int64(i)+2)))...)
				meta = append(meta, protoBytes(9, usage)...)
				if _, err := db.Exec(`INSERT INTO steps VALUES (?, 15, ?, ?)`, i, meta, payload); err != nil {
					t.Fatal(err)
				}
				gm := buildTestGenMetadataBlobServed("gemini-4-neon", 1427, 1000+i*10, 120+i, 8000+i*100, 0, 120+i, 9000+i*110, 1048576, 0.5, 0.7)
				gm = append(gm, protoUint(2, uint64(i))...)
				if _, err := db.Exec(`INSERT INTO gen_metadata VALUES (?, ?)`, i, gm); err != nil {
					t.Fatal(err)
				}
			}
		}()

		shmPath := dbPath + "-shm"
		if _, err := os.Stat(shmPath); !os.IsNotExist(err) {
			t.Fatalf("expected no -shm file before cold sync, err=%v", err)
		}

		st := &StateStore{}
		st.Init(filepath.Join(tmp, "state.db"))
		defer func() {
			st.Flush()
			st.mu.Lock()
			if st.db != nil {
				_ = st.db.Close()
			}
			st.mu.Unlock()
		}()

		gwSids := map[string]bool{sid: true}
		coldBorrow := func(string) (*sql.DB, func()) { return nil, nil }
		if n := st.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, coldBorrow); n != 12 {
			t.Fatalf("expected 12 steps synced via cold zero-SHM reader, got %d", n)
		}
		if _, err := os.Stat(shmPath); !os.IsNotExist(err) {
			t.Fatalf("cold session sync MUST NOT create %s (err=%v)", shmPath, err)
		}
		// Second sync tick must be idempotent (0 new steps, still 0 -shm).
		if n2 := st.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, coldBorrow); n2 != 0 {
			t.Fatalf("expected 0 new steps on second cold sync tick, got %d", n2)
		}
		if _, err := os.Stat(shmPath); !os.IsNotExist(err) {
			t.Fatalf("second cold sync MUST NOT create %s (err=%v)", shmPath, err)
		}
	})

	t.Run("HibernateWakeCycle_BoundedWALAndProcIO", func(t *testing.T) {
		tmp := t.TempDir()
		dbPath := filepath.Join(tmp, "w3_09_wal_guard.db")
		st := &StateStore{}
		st.Init(dbPath)
		defer func() {
			st.Flush()
			st.mu.Lock()
			if st.db != nil {
				_ = st.db.Close()
			}
			st.mu.Unlock()
		}()

		// Build a realistic large session (~40 KiB SystemText + 50-tool schema catalog ~35 KiB x2 = ~110 KiB static blobs).
		bigSys := strings.Repeat("Engineering policy directive line for W3-09 write-byte guard.\n", 680)
		bigTools := make([]ToolDef, 50)
		for i := range bigTools {
			bigTools[i] = ToolDef{
				Name:        fmt.Sprintf("tool_w3_09_%02d", i),
				Description: fmt.Sprintf("Detailed schema description for tool #%02d covering file inspection and diagnostics.", i),
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path":   map[string]any{"type": "string", "description": "Workspace relative or absolute path"},
						"offset": map[string]any{"type": "integer", "description": "Start line"},
						"limit":  map[string]any{"type": "integer", "description": "Maximum lines"},
					},
				},
			}
		}

		sid := "90000000-0000-4000-8000-00000000b10b"
		sess := NewAcpProjectSession("sid:w3-09-hibernate-wake", tmp, "")
		sess.mu.Lock()
		sess.SessionID = sid
		sess.ModelID = "gemini-4-neon"
		sess.ThoughtLevel = "high"
		sess.SystemText = bigSys
		sess.InitialToolsCatalog = bigTools
		sess.ToolsCatalog = bigTools
		sess.ToolFingerprint = toolCatalogFingerprint(bigTools)
		sess.MessageCount = 10
		sess.SessionReuses = 1
		sess.HistoryFingerprint = "histfp_w3_09_hib"
		sess.mu.Unlock()

		// Initial structural write + WAL truncate checkpoint to establish clean 0-byte WAL baseline.
		st.UpsertSession(sess)
		st.Flush()
		st.mu.Lock()
		_, _ = st.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
		st.mu.Unlock()
		FlushLogs()

		walPath := dbPath + "-wal"
		walSize := func() int64 {
			if fi, err := os.Stat(walPath); err == nil {
				return fi.Size()
			}
			return 0
		}
		walBefore := walSize()
		ioBefore, hasProcIO := readProcSelfIO()

		// Execute 10 hot turns + hibernate + restore + wake via UpsertSessionSnapshotAsync.
		for turn := 1; turn <= 10; turn++ {
			sess.mu.Lock()
			sess.MessageCount = 10 + turn*2
			sess.SessionReuses = 1 + turn
			sess.LastSeenDbStepIdx = turn * 3
			sess.LastSeenGenMetaIdx = turn * 2
			sess.LastCachedReadTokens = 32000 + turn*1000
			sess.LastUsedAt = time.Now()
			sess.mu.Unlock()
			snap, ok := captureSessionSnapshotForStore(sess, st)
			if !ok {
				t.Fatalf("captureSessionSnapshotForStore failed at turn %d", turn)
			}
			st.UpsertSessionSnapshotAsync(snap)
			st.Flush()
		}

		// Hibernate session
		sess.mu.Lock()
		sess.HibernatedSessionID = sid
		sess.SessionID = ""
		sess.LastUsedAt = time.Now()
		sess.mu.Unlock()
		if snap, ok := captureSessionSnapshotForStore(sess, st); ok {
			st.UpsertSessionSnapshotAsync(snap)
			st.Flush()
		}

		// Restore hibernated session and wake it
		restored := st.RestoreSingleSession("sid:w3-09-hibernate-wake")
		if restored == nil || restored.HibernatedSessionID != sid || len(restored.ToolsCatalog) != len(bigTools) {
			t.Fatalf("failed to restore hibernated session cleanly: %+v", restored)
		}
		sess.mu.Lock()
		sess.SessionID = sid
		sess.HibernatedSessionID = ""
		sess.SessionReuses++
		sess.LastUsedAt = time.Now()
		sess.mu.Unlock()
		if snap, ok := captureSessionSnapshotForStore(sess, st); ok {
			st.UpsertSessionSnapshotAsync(snap)
			st.Flush()
		}

		walAfter := walSize()
		walDelta := walAfter - walBefore
		// Naive full-blob writes across 12 snapshots of ~110 KiB blobs would exceed 1.3 MiB.
		const maxExpectedWALDelta = 256 * 1024
		if walDelta > maxExpectedWALDelta {
			t.Fatalf("WAL write-byte regression: 10 hot turns + hibernate/wake grew WAL by %d bytes (limit %d)", walDelta, maxExpectedWALDelta)
		}

		if hasProcIO {
			ioAfter, okAfter := readProcSelfIO()
			if okAfter {
				wcharDelta := ioAfter.wchar - ioBefore.wchar
				writeBytesDelta := ioAfter.writeBytes - ioBefore.writeBytes
				const maxExpectedProcWrite = 512 * 1024
				if wcharDelta > maxExpectedProcWrite {
					t.Fatalf("/proc/self/io wchar regression: delta=%d bytes (limit %d); walDelta=%d writeBytesDelta=%d",
						wcharDelta, maxExpectedProcWrite, walDelta, writeBytesDelta)
				}
				t.Logf("W3-09 write-byte budget OK: walDelta=%dB procWcharDelta=%dB procWriteBytesDelta=%dB",
					walDelta, wcharDelta, writeBytesDelta)
			}
		} else {
			t.Logf("W3-09 write-byte budget OK: walDelta=%dB (/proc/self/io unavailable on %s, skipped cleanly)",
				walDelta, runtime.GOOS)
		}
	})
}

func buildSyntheticPayloadOfSize(tb testing.TB, targetBytes int) []byte {
	tb.Helper()
	var buf bytes.Buffer
	buf.Grow(targetBytes + 4096)
	buf.WriteString(`{"model":"gemini-4-neon","stream":true,"max_tokens":4096,"metadata":{"user_id":"user_w3_09_session_9f8b550a-4a29-4c65-94ec-7c5e0ffb8b6b"},"messages":[{"role":"user","content":"`)
	chunk := strings.Repeat("function handleWorkspaceDelta(ctx) { return ok; } // normal prose line\n", 128)
	for buf.Len() < targetBytes-512 {
		buf.WriteString(chunk)
	}
	buf.WriteString(`"},{"role":"user","content":[{"type":"tool_result","tool_use_id":"acp_call_w3_09_1","content":"done"},{"type":"tool_result","tool_use_id":"acp_call_w3_09_2","content":"ok"}]}]}`)
	return buf.Bytes()
}

func BenchmarkW3_09_ExtractRequestRoutingHintsV2_1_3MB(b *testing.B) {
	payload := buildSyntheticPayloadOfSize(b, 1300*1024)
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

func BenchmarkW3_09_ExtractRequestRoutingHintsV2_10MB(b *testing.B) {
	payload := buildSyntheticPayloadOfSize(b, 10*1024*1024)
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

func BenchmarkW3_09_DecodeBoundedBase64_5MB(b *testing.B) {
	raw := bytes.Repeat([]byte{0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a}, (5*1024*1024)/8)
	enc := base64.StdEncoding.EncodeToString(raw)
	b.SetBytes(int64(len(enc)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, _, err := decodeBoundedBase64(enc, 8*1024*1024, http.StatusRequestEntityTooLarge, "image", "image")
		if err != nil || len(out) != len(raw) {
			b.Fatalf("decodeBoundedBase64 failed: len=%d err=%v", len(out), err)
		}
	}
}

func BenchmarkW3_09_ExtractPDFText_StreamingLexer(b *testing.B) {
	var stream bytes.Buffer
	vec := "12.5 24.75 m 36.25 48.5 l 60 72 84 96 108 120 c S\n"
	for stream.Len() < 512*1024 {
		stream.WriteString(vec)
	}
	stream.WriteString("BT /F1 12 Tf (W3-09 Streaming Lexer Financial Report 2026) Tj ET\n")
	pdf := []byte(fmt.Sprintf("%%PDF-1.4\n1 0 obj\n<< /Length %d >>\nstream\n%s\nendstream\nendobj\n%%%%EOF\n", stream.Len(), stream.String()))
	b.SetBytes(int64(len(pdf)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		txt, runes, err := ExtractPDFText(pdf)
		if err != nil || runes == 0 || !strings.Contains(txt, "Streaming Lexer") {
			b.Fatalf("ExtractPDFText failed: runes=%d err=%v txt=%q", runes, err, txt)
		}
	}
}

func BenchmarkW3_09_FederatedDashboardPayloadAndGzipETag304(b *testing.B) {
	gs := NewGatewayServer()
	defer gs.Close()

	// Seed a fresh cached quota snapshot so benchmark measures assembly/compression/ETag without shelling out.
	quotaMu.Lock()
	prevQuota := cachedQuota
	prevQuotaAt := cachedQuotaAt
	cachedQuota = &QuotaSnapshot{
		Status:    QuotaStateKnown,
		UpdatedAt: time.Now().UTC().Format(time.RFC3339),
		PlanTier:  "ultra",
		PlanLabel: "Ultra 20x",
	}
	cachedQuotaAt = time.Now()
	quotaMu.Unlock()
	defer func() {
		quotaMu.Lock()
		cachedQuota = prevQuota
		cachedQuotaAt = prevQuotaAt
		quotaMu.Unlock()
	}()

	b.Run("BuildFederatedPayload", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			p := BuildFederatedDashboardPayload(gs, false)
			if p == nil {
				b.Fatal("nil federated payload")
			}
		}
	})

	// Warm /api/dashboard response cache before gzip benchmark.
	warmReq := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
	warmReq.Host = "127.0.0.1:18891"
	warmReq.Header.Set("Accept-Encoding", "gzip")
	warmRec := httptest.NewRecorder()
	gs.ServeHTTP(warmRec, warmReq)

	b.Run("APIDashboard_Gzip200", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
			req.Host = "127.0.0.1:18891"
			req.Header.Set("Accept-Encoding", "gzip")
			rec := httptest.NewRecorder()
			gs.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != "gzip" {
				b.Fatalf("unexpected gzip response: code=%d enc=%q", rec.Code, rec.Header().Get("Content-Encoding"))
			}
		}
	})

	b.Run("APIDashboard_ETag304", func(b *testing.B) {
		warm := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
		warm.Host = "127.0.0.1:18891"
		warm.Header.Set("Accept-Encoding", "gzip")
		warmR := httptest.NewRecorder()
		gs.ServeHTTP(warmR, warm)
		etag := warmR.Header().Get("ETag")
		if etag == "" {
			b.Fatal("expected non-empty ETag from /api/dashboard")
		}
		hits304 := 0
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			req := httptest.NewRequest(http.MethodGet, "/api/dashboard", nil)
			req.Host = "127.0.0.1:18891"
			req.Header.Set("Accept-Encoding", "gzip")
			req.Header.Set("If-None-Match", etag)
			rec := httptest.NewRecorder()
			gs.ServeHTTP(rec, req)
			switch rec.Code {
			case http.StatusNotModified:
				hits304++
			case http.StatusOK:
				// Handle 1s dashboard response cache TTL rollover cleanly during long benchtimes.
				if next := rec.Header().Get("ETag"); next != "" {
					etag = next
				}
			default:
				b.Fatalf("expected 304 or TTL-refresh 200, got %d", rec.Code)
			}
		}
		if b.N > 10 && hits304*100/b.N < 95 {
			b.Fatalf("expected >=95%% 304 cache hits, got %d/%d", hits304, b.N)
		}
	})
}

func BenchmarkW3_09_FourProtocolSSEDeltaFraming(b *testing.B) {
	b.Run("Messages", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		ev := &sseMsgBlockDeltaText{Type: "content_block_delta", Index: 0, Delta: sseMsgTextDelta{Type: "text_delta"}}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				ev.Delta.Text = "delta-token"
				_ = sw.WriteJSONEvent("content_block_delta", ev)
			})
		}
	})
	b.Run("Chat", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		chunk := &sseChatChunkText{ID: "chatcmpl-w3", Object: "chat.completion.chunk", Created: 1700000000, Model: "gemini-4-neon"}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				chunk.Choices[0].Delta.Content = "delta-token"
				_ = sw.WriteDataJSON(chunk)
			})
		}
	})
	b.Run("Responses", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		ev := &sseRespTextDelta{Type: "response.output_text.delta", ItemID: "msg_w3", OutputIndex: 0, ContentIndex: 0}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				ev.SequenceNumber = i
				ev.Delta = "delta-token"
				_ = sw.WriteJSONEvent("response.output_text.delta", ev)
			})
		}
	})
	b.Run("Gemini", func(b *testing.B) {
		rw := &noopFlushResponseWriter{hdr: make(http.Header)}
		stream := protocol.NewSSEStreamSession(rw, protocol.SSEStreamOptions{WriteTimeout: 30 * time.Second})
		chunk := &sseGeminiTextChunk{
			ResponseID:   "gem_w3",
			ModelVersion: "gemini-4-neon",
			Candidates:   [1]sseGeminiTextCandidate{{Index: 0, Content: sseGeminiTextContent{Role: "model"}}},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stream.DoLocked(func(sw *protocol.StreamWriter) {
				chunk.Candidates[0].Content.Parts[0].Text = "delta-token"
				_ = sw.WriteDataJSON(chunk)
			})
		}
	})
}
