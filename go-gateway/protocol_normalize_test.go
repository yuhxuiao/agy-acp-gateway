package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestExtractCwdFromSystemXMLTagAndPrecedence(t *testing.T) {
	base := t.TempDir()
	earendilDir := filepath.Join(base, "earendil-pi-workspace")
	inlineDir := filepath.Join(base, "inline-cwd-workspace")
	msgDir := filepath.Join(base, "msg-cwd-workspace")
	primaryDir := filepath.Join(base, "primary-workspace")
	for _, d := range []string{earendilDir, inlineDir, msgDir, primaryDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("earendil_pi_multiline_xml_cwd_after_prune", func(t *testing.T) {
		rawSys := fmt.Sprintf(`You are an expert coding assistant operating inside pi, a coding agent harness. You help users by reading files, executing commands, editing code, and writing new files.

<tools>
- read: Read file contents
- bash: Execute bash commands
</tools>

<rules>
- Be concise in your responses
</rules>

<docs>
Pi documentation (read only when the user asks about pi itself, its SDK, extensions, themes, skills, or TUI):
- Main documentation: /usr/local/lib/node_modules/@earendil-works/pi-coding-agent/README.md
- Additional docs: /usr/local/lib/node_modules/@earendil-works/pi-coding-agent/docs
</docs>

<cwd>
%s
</cwd>`, earendilDir)
		pruned := PruneClientSystemPrompt(rawSys)
		if got := extractCwdFromSystem(pruned, nil); got != earendilDir {
			t.Fatalf("extractCwdFromSystem(pruned) = %q, want %q (pruned=%q)", got, earendilDir, pruned)
		}
	})

	t.Run("inline_and_uppercase_xml_cwd", func(t *testing.T) {
		sys := fmt.Sprintf("<CWD>  %s  </CWD>", inlineDir)
		if got := extractCwdFromSystem(sys, nil); got != inlineDir {
			t.Fatalf("got %q, want %q", got, inlineDir)
		}
	})

	t.Run("xml_cwd_in_initial_user_message", func(t *testing.T) {
		msgs := []map[string]any{
			{"role": "user", "content": fmt.Sprintf("<cwd>\n%s\n</cwd>\nRun tests.", msgDir)},
		}
		if got := extractCwdFromSystem("Follow repository guidelines.", msgs); got != msgDir {
			t.Fatalf("got %q, want %q", got, msgDir)
		}
	})

	t.Run("nonexistent_xml_cwd_falls_back_to_default", func(t *testing.T) {
		missing := filepath.Join(base, "does-not-exist")
		if got := extractCwdFromSystem("<cwd>"+missing+"</cwd>", nil); got != DefaultCwd {
			t.Fatalf("got %q, want DefaultCwd %q", got, DefaultCwd)
		}
	})

	t.Run("primary_working_directory_precedence_and_fallthrough", func(t *testing.T) {
		sys := fmt.Sprintf("Primary working directory: %s\n<cwd>\n%s\n</cwd>", primaryDir, earendilDir)
		if got := extractCwdFromSystem(sys, nil); got != primaryDir {
			t.Fatalf("expected Primary working directory %q to win, got %q", primaryDir, got)
		}
		if err := os.Remove(primaryDir); err != nil {
			t.Fatal(err)
		}
		if got := extractCwdFromSystem(sys, nil); got != earendilDir {
			t.Fatalf("expected fallthrough to <cwd> %q after primaryDir removal, got %q", earendilDir, got)
		}
	})
}

func TestSanitizeSchemaNodePreservesLiteralPropertyAndDefNamesAndPrunesNestedRequired(t *testing.T) {
	rawSchema := map[string]any{
		"$schema": "http://json-schema.org/draft-07/schema#",
		"type":    "object",
		"title":   "RootSchemaTitleMustStrip",
		"properties": map[string]any{
			"title": map[string]any{
				"type":     "string",
				"title":    "NestedTitleKeywordMustStrip",
				"default":  "Untitled",
				"examples": []any{"Sample"},
			},
			"default": map[string]any{
				"type":    "string",
				"pattern": "^[a-z]+$",
			},
			"pattern": map[string]any{
				"type":  "string",
				"const": "fixed",
			},
			"const": map[string]any{
				"type": "string",
			},
			"examples": map[string]any{
				"type":  "array",
				"items": map[string]any{"type": "string"},
			},
			"nested": map[string]any{
				"type":                 "object",
				"additionalProperties": false,
				"properties": map[string]any{
					"title":    map[string]any{"type": "string", "title": "strip me"},
					"default":  map[string]any{"type": "string", "default": "strip me"},
					"pattern":  map[string]any{"type": "string", "pattern": ".*"},
					"const":    map[string]any{"type": "string", "const": "strip me"},
					"examples": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "examples": []any{"strip"}},
				},
				"required": []any{"title", "default", "pattern", "const", "examples", "orphan_missing", "title"},
			},
			"allOrphanReq": map[string]any{
				"type":       "object",
				"properties": map[string]any{"kept": map[string]any{"type": "string"}},
				"required":   []any{"ghost1", "ghost2"},
			},
			"itemsArray": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"title": map[string]any{"type": "string"},
					},
					"required": []string{"title", "dangling"},
				},
			},
		},
		"$defs": map[string]any{
			"title": map[string]any{
				"type":       "object",
				"properties": map[string]any{"pattern": map[string]any{"type": "string"}},
				"required":   []any{"pattern", "nonexistent"},
			},
			"default": map[string]any{"type": "string", "pattern": "^x$"},
		},
		"definitions": map[string]any{
			"const": map[string]any{"type": "integer", "examples": []any{1}},
		},
		"required": []any{"title", "default", "pattern", "const", "examples", "nested", "root_orphan"},
	}

	// 1. Direct sanitizeSchemaNode check
	clean := sanitizeSchemaNode(rawSchema).(map[string]any)
	if _, hasTitle := clean["title"]; hasTitle {
		t.Fatalf("expected root JSON Schema keyword 'title' stripped, got %+v", clean)
	}
	rootProps := clean["properties"].(map[string]any)
	for _, propName := range []string{"title", "default", "pattern", "const", "examples"} {
		propSchema, ok := rootProps[propName].(map[string]any)
		if !ok {
			t.Fatalf("literal property %q was stripped from root properties: %+v", propName, rootProps)
		}
		for _, kw := range []string{"title", "default", "pattern", "const", "examples"} {
			if _, hasKW := propSchema[kw]; hasKW {
				t.Fatalf("expected JSON Schema keyword %q stripped inside property %q schema, got %+v", kw, propName, propSchema)
			}
		}
	}

	nested := rootProps["nested"].(map[string]any)
	nestedProps := nested["properties"].(map[string]any)
	for _, propName := range []string{"title", "default", "pattern", "const", "examples"} {
		if _, ok := nestedProps[propName]; !ok {
			t.Fatalf("nested literal property %q was stripped: %+v", propName, nestedProps)
		}
	}
	wantNestedReq := []string{"const", "default", "examples", "pattern", "title"}
	if gotReq, _ := nested["required"].([]string); !reflect.DeepEqual(gotReq, wantNestedReq) {
		t.Fatalf("nested required mismatch: got %v want %v", gotReq, wantNestedReq)
	}

	allOrphan := rootProps["allOrphanReq"].(map[string]any)
	if _, hasReq := allOrphan["required"]; hasReq {
		t.Fatalf("expected nested object with only orphan required keys to omit 'required', got %+v", allOrphan["required"])
	}

	arrItem := rootProps["itemsArray"].(map[string]any)["items"].(map[string]any)
	if gotItemReq, _ := arrItem["required"].([]string); !reflect.DeepEqual(gotItemReq, []string{"title"}) {
		t.Fatalf("array item required mismatch: got %v want [title]", gotItemReq)
	}

	defs := clean["$defs"].(map[string]any)
	if _, ok := defs["default"]; !ok {
		t.Fatalf("expected $defs['default'] preserved verbatim, got %+v", defs)
	}
	defTitle := defs["title"].(map[string]any)
	if gotDefReq, _ := defTitle["required"].([]string); !reflect.DeepEqual(gotDefReq, []string{"pattern"}) {
		t.Fatalf("expected $defs['title'].required pruned to [pattern], got %v", gotDefReq)
	}
	definitions := clean["definitions"].(map[string]any)
	if _, ok := definitions["const"]; !ok {
		t.Fatalf("expected definitions['const'] preserved verbatim, got %+v", definitions)
	}

	// 2. End-to-end sanitizeToolsCatalog also prunes root_orphan while keeping all literal keyword-named root properties.
	cat := sanitizeToolsCatalog([]any{
		map[string]any{
			"name":         "CreateDoc",
			"description":  "Create a document",
			"input_schema": rawSchema,
		},
	})
	if len(cat) == 0 || cat[0].Name != "CreateDoc" {
		t.Fatalf("unexpected catalog: %+v", cat)
	}
	wantRootReq := []string{"const", "default", "examples", "nested", "pattern", "title"}
	if gotRootReq, _ := cat[0].Parameters["required"].([]string); !reflect.DeepEqual(gotRootReq, wantRootReq) {
		t.Fatalf("root tool required mismatch: got %v want %v", gotRootReq, wantRootReq)
	}
}

func TestSanitizeAndHashToolsCacheAndDirectiveAndGeminiCatalogReuse(t *testing.T) {
	rawTools := []any{
		map[string]any{
			"name":        "SearchFiles",
			"description": "Search workspace files",
			"input_schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"pattern": map[string]any{"type": "string"},
					"limit":   map[string]any{"type": "integer"},
				},
				"required": []any{"pattern"},
			},
		},
		map[string]any{
			"name":        "ReadFile",
			"description": "Read a file",
			"input_schema": map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path": map[string]any{"type": "string"},
				},
				"required": []any{"path"},
			},
		},
	}

	cat1, fp1, dig1 := sanitizeAndHashTools(rawTools)
	cat2, fp2, dig2 := sanitizeAndHashTools(rawTools)
	if len(cat1) != len(cat2) || len(cat1) == 0 {
		t.Fatalf("sanitizeAndHashTools catalog len mismatch: %d vs %d", len(cat1), len(cat2))
	}
	if fp1 != fp2 || fp1 != toolCatalogFingerprint(cat1) {
		t.Fatalf("sanitizeAndHashTools fp mismatch: fp1=%q fp2=%q want=%q", fp1, fp2, toolCatalogFingerprint(cat1))
	}
	if !reflect.DeepEqual(dig1, dig2) {
		t.Fatalf("sanitizeAndHashTools digests mismatch on warm hit: %v != %v", dig1, dig2)
	}
	_, wantDig := toolCatalogFingerprintAndDigests(cat1)
	if !reflect.DeepEqual(dig1, wantDig) {
		t.Fatalf("sanitizeAndHashTools digests mismatch vs ToolCatalogFingerprintAndDigests: %v != %v", dig1, wantDig)
	}

	// Verify hashRawToolsSlice is deterministic and sensitive to schema changes.
	h1a, h2a, okA := hashRawToolsSlice(rawTools)
	h1b, h2b, okB := hashRawToolsSlice(rawTools)
	if !okA || !okB || h1a != h1b || h2a != h2b {
		t.Fatalf("hashRawToolsSlice not deterministic: (%x,%x,%v) vs (%x,%x,%v)", h1a, h2a, okA, h1b, h2b, okB)
	}
	rawToolsAlt := []any{
		map[string]any{
			"name":         "SearchFiles",
			"description":  "Search workspace files (modified)",
			"input_schema": map[string]any{"type": "object"},
		},
	}
	h1c, h2c, okC := hashRawToolsSlice(rawToolsAlt)
	if !okC || (h1c == h1a && h2c == h2a) {
		t.Fatal("hashRawToolsSlice failed to distinguish modified tools slice")
	}

	// Verify extractTurnPromptDirectiveWithCatalog reuses provided catalog without re-parsing body["tools"].
	bodyWithChoice := map[string]any{
		"tool_choice": map[string]any{"type": "tool", "name": "SearchFiles"},
		"tools":       rawTools,
	}
	wantDir := extractTurnPromptDirective(bodyWithChoice)
	// Remove body["tools"] to prove extractTurnPromptDirectiveWithCatalog relies on passed cat1.
	bodyNoRawTools := map[string]any{
		"tool_choice": map[string]any{"type": "tool", "name": "SearchFiles"},
	}
	gotDir := extractTurnPromptDirectiveWithCatalog(bodyNoRawTools, cat1)
	if gotDir.ToolChoice.Mode != wantDir.ToolChoice.Mode || !reflect.DeepEqual(gotDir.ToolChoice.AllowedOrdered, wantDir.ToolChoice.AllowedOrdered) {
		t.Fatalf("extractTurnPromptDirectiveWithCatalog mismatch: got %+v want %+v", gotDir, wantDir)
	}

	// Verify Gemini rebindUnidentifiedGeminiToolResultsWithCatalog reuses pre-sanitized catalog cleanly.
	gs := NewGatewayServer()
	defer gs.Close()
	req := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-neon:generateContent", nil)
	req.Header.Set("x-session-id", "gem-reuse-cat-1")
	norm := &normalizedGeminiRequest{
		Body: map[string]any{
			"system": "Workspace rules.",
			"tools":  rawTools,
		},
		Messages: []map[string]any{
			{"role": "user", "content": []any{map[string]any{"type": "text", "text": "find files"}}},
			{"role": "assistant", "content": []any{map[string]any{"type": "tool_use", "id": "gemini_fifo_1", "name": "SearchFiles", "input": map[string]any{"pattern": "*.go"}}}},
			{"role": "user", "content": []any{map[string]any{"type": "tool_result", "tool_use_id": "gemini_fifo_1", "content": "main.go"}}},
		},
		SyntheticBindings: []syntheticToolBinding{{SyntheticID: "gemini_fifo_1", Name: "SearchFiles"}},
		ToolsCatalog:      cat1,
		ToolsCatalogReady: true,
	}
	baseKey := deriveConversationKey(req, norm.Body, normalizeSystemText(norm.Body["system"]), cat1, norm.Messages)
	sess := NewAcpProjectSession(baseKey, "/tmp", "Workspace rules.")
	sess.ParkedCalls["real_mcp_call_42"] = &ParkedMcpCall{Call: ToolCallItem{ID: "real_mcp_call_42", Name: "SearchFiles"}}
	sess.LastDeliveredCallIDs = []string{"real_mcp_call_42"}
	gs.sessions[baseKey] = sess

	// Delete norm.Body["tools"] to prove norm.ToolsCatalog is reused without re-parsing raw tools.
	delete(norm.Body, "tools")
	gs.rebindUnidentifiedGeminiToolResults(req, norm)
	reboundID := norm.Messages[2]["content"].([]any)[0].(map[string]any)["tool_use_id"].(string)
	if reboundID != "real_mcp_call_42" {
		t.Fatalf("expected synthetic ID rebound to real_mcp_call_42 using cached ToolsCatalog, got %q", reboundID)
	}
}

func TestSanitizeSchemaNodePrunesNestedRequiredWithoutProperties(t *testing.T) {
	rawSchema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"plainNoProps": map[string]any{
				"type":     "object",
				"required": []any{"missing_a", "missing_b"},
			},
			"plainEmptyProps": map[string]any{
				"type":       "object",
				"properties": map[string]any{},
				"required":   []string{"missing_empty"},
			},
			"strippedAdditionalPropsMap": map[string]any{
				"type": "object",
				"additionalProperties": map[string]any{
					"type": "string",
				},
				"required": []any{"dynamic_key"},
			},
			"flattenedRef": map[string]any{
				"$ref":     "#/$defs/Target",
				"required": []any{"ref_field"},
			},
			"arrayItemNoProps": map[string]any{
				"type": "array",
				"items": map[string]any{
					"type":     "object",
					"required": []any{"orphan_item_field"},
				},
			},
		},
	}

	clean := sanitizeSchemaNode(rawSchema).(map[string]any)
	props := clean["properties"].(map[string]any)

	for _, name := range []string{"plainNoProps", "plainEmptyProps", "strippedAdditionalPropsMap", "flattenedRef"} {
		sub, ok := props[name].(map[string]any)
		if !ok {
			t.Fatalf("missing sanitized property %q: %+v", name, props)
		}
		if req, hasReq := sub["required"]; hasReq {
			t.Fatalf("expected nested schema %q without non-empty properties to drop 'required', got %+v", name, req)
		}
	}
	if refType, _ := props["flattenedRef"].(map[string]any)["type"].(string); refType != "object" {
		t.Fatalf("expected flattenedRef to have type=object, got %+v", props["flattenedRef"])
	}
	if _, hasAP := props["strippedAdditionalPropsMap"].(map[string]any)["additionalProperties"]; hasAP {
		t.Fatalf("expected additionalProperties stripped from strippedAdditionalPropsMap: %+v", props["strippedAdditionalPropsMap"])
	}
	arrItem := props["arrayItemNoProps"].(map[string]any)["items"].(map[string]any)
	if req, hasReq := arrItem["required"]; hasReq {
		t.Fatalf("expected arrayItemNoProps.items without properties to drop 'required', got %+v", req)
	}

	// Verify end-to-end sanitizeToolsCatalog preserves the pruning.
	cat := sanitizeToolsCatalog([]any{
		map[string]any{
			"name":         "SubmitPayload",
			"description":  "Submit nested payload",
			"input_schema": rawSchema,
		},
	})
	if len(cat) == 0 || cat[0].Name != "SubmitPayload" {
		t.Fatalf("unexpected catalog: %+v", cat)
	}
	catProps := cat[0].Parameters["properties"].(map[string]any)
	for _, name := range []string{"plainNoProps", "plainEmptyProps", "strippedAdditionalPropsMap", "flattenedRef"} {
		if req, hasReq := catProps[name].(map[string]any)["required"]; hasReq {
			t.Fatalf("catalog tool property %q retained dangling 'required': %+v", name, req)
		}
	}
}

func TestSanitizeSchemaNodeCombinatorMergeDeterminism200Iterations(t *testing.T) {
	buildRawTools := func() []any {
		return []any{
			map[string]any{
				"name":        "LookupDoc",
				"description": "Look up a document",
				"input_schema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"query": map[string]any{
							"description": "Outer doc",
							"anyOf": []any{
								map[string]any{"type": "string", "description": "Inner doc"},
								map[string]any{"type": "null"},
							},
						},
						"multiComb": map[string]any{
							"description": "Explicit outer",
							"allOf": []any{
								map[string]any{"type": "integer", "description": "From allOf"},
							},
							"oneOf": []any{
								map[string]any{"type": "number", "description": "From oneOf"},
							},
							"anyOf": []any{
								map[string]any{"type": "string", "description": "From anyOf"},
								map[string]any{"type": "null"},
							},
						},
						"refWithExplicitType": map[string]any{
							"$ref": "#/$defs/CustomString",
							"type": "string",
						},
					},
					"required": []any{"query"},
				},
			},
		}
	}

	var baselineParams map[string]any
	var baselineFp string

	for iter := 0; iter < 200; iter++ {
		// Evict sanitizedToolsCache on every iteration to simulate restarts/evictions
		// and ensure sanitizeAndHashTools recomputes from scratch every time.
		sanitizedToolsCache.mu.Lock()
		sanitizedToolsCache.entries = make(map[sanitizedToolsCacheKey]sanitizedToolsCacheEntry, maxSanitizedToolsCacheEntries)
		sanitizedToolsCache.order = nil
		sanitizedToolsCache.mu.Unlock()

		rawTools := buildRawTools()
		cat, fp, _ := sanitizeAndHashTools(rawTools)
		if len(cat) == 0 || cat[0].Name != "LookupDoc" {
			t.Fatalf("iter %d: unexpected catalog: %+v", iter, cat)
		}
		params := cat[0].Parameters
		props := params["properties"].(map[string]any)

		queryProp := props["query"].(map[string]any)
		if gotDesc, _ := queryProp["description"].(string); gotDesc != "Outer doc" {
			t.Fatalf("iter %d: expected outer description 'Outer doc' to take precedence over anyOf inner doc, got %q", iter, gotDesc)
		}
		if gotType, _ := queryProp["type"].(string); gotType != "string" {
			t.Fatalf("iter %d: expected type 'string' flattened from anyOf, got %q", iter, gotType)
		}

		multiProp := props["multiComb"].(map[string]any)
		if gotDesc, _ := multiProp["description"].(string); gotDesc != "Explicit outer" {
			t.Fatalf("iter %d: expected multiComb description 'Explicit outer', got %q", iter, gotDesc)
		}
		if gotType, _ := multiProp["type"].(string); gotType != "string" {
			t.Fatalf("iter %d: expected fixed allOf->oneOf->anyOf order yielding type 'string', got %q", iter, gotType)
		}

		refProp := props["refWithExplicitType"].(map[string]any)
		if gotType, _ := refProp["type"].(string); gotType != "string" {
			t.Fatalf("iter %d: expected explicit type 'string' to beat $ref default object, got %q", iter, gotType)
		}

		if iter == 0 {
			baselineParams = params
			baselineFp = fp
		} else {
			if !reflect.DeepEqual(params, baselineParams) {
				t.Fatalf("iter %d: sanitized Parameters diverged from baseline:\n got:  %#v\n want: %#v", iter, params, baselineParams)
			}
			if fp != baselineFp {
				t.Fatalf("iter %d: toolFp diverged from baseline: got %q want %q", iter, fp, baselineFp)
			}
		}
	}
}
