package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"agy-acp-gateway-go/internal/acp"
	"agy-acp-gateway-go/internal/cleanroom"
	gwcfg "agy-acp-gateway-go/internal/config"
)

func setupNativeMultimodalTestEnv(t *testing.T, nativeMM, mediaRelay, fakeNativeCap bool) (*GatewayServer, string, string) {
	t.Helper()
	tmpDir := t.TempDir()
	pureHome := filepath.Join(tmpDir, "pure-home")
	dbPath := filepath.Join(tmpDir, "gw.db")
	recDir := filepath.Join(tmpDir, "acp-rec")
	gwLog := filepath.Join(tmpDir, "gateway.log")
	tosFile := filepath.Join(tmpDir, "tos-tripped")

	cliDir := filepath.Join(pureHome, DefaultAppDataDirName)
	if err := os.MkdirAll(filepath.Join(cliDir, "cache"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cliDir, "antigravity-oauth-token"), []byte("dummy-test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cliDir, "installation_id"), []byte("inst-v260-01"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cliDir, "cache", "antigravity-keyring-unavailable"), []byte("1"), 0600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("AGY_ACP_BIN", fakeAcpBin)
	t.Setenv("AGY_PURE_API_HOME", pureHome)
	t.Setenv("AGY_STATE_DB", dbPath)
	t.Setenv("AGY_ACP_RECORD", recDir)
	t.Setenv("AGY_GW_LOG", gwLog)
	t.Setenv("AGY_TOS_TRIPPED_FILE", tosFile)
	t.Setenv("AGY_ACCOUNTS_FILE", filepath.Join(tmpDir, "accounts.json"))
	t.Setenv("AGY_API_KEYS", "")
	t.Setenv("AGY_API_KEYS_FILE", "")
	t.Setenv("AGY_DASHBOARD_PASSWORD", "")
	t.Setenv("AGY_PDF_TEXT_FASTPATH", "1")
	t.Setenv("AGY_MEDIA_RELAY_MAX_BYTES", strconv.Itoa(20*1024*1024))
	t.Setenv("AGY_MEDIA_RELAY_MAX_FILES", "3")
	t.Setenv("AGY_MEDIA_RELAY_MAX_CONCURRENCY", "1")
	if nativeMM {
		t.Setenv("AGY_NATIVE_ACP_MULTIMODAL", "1")
	} else {
		t.Setenv("AGY_NATIVE_ACP_MULTIMODAL", "0")
	}
	if mediaRelay {
		t.Setenv("AGY_MEDIA_RELAY", "1")
	} else {
		t.Setenv("AGY_MEDIA_RELAY", "0")
	}
	if fakeNativeCap {
		t.Setenv("FAKE_ACP_NATIVE_MULTIMODAL", "1")
	} else {
		t.Setenv("FAKE_ACP_NATIVE_MULTIMODAL", "0")
	}

	GlobalEngine.StopEngine()
	StopMediaRelayEngine()
	resetObservedNativeMultimodalForTest()
	initConfig()

	gs := NewGatewayServer()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	origPort := GatewayPort
	GatewayPort = ln.Addr().(*net.TCPAddr).Port
	srv := &http.Server{Handler: gs}
	go func() { _ = srv.Serve(ln) }()

	t.Cleanup(func() {
		_ = srv.Close()
		gs.Close()
		StopMediaRelayEngine()
		GlobalEngine.StopEngine()
		GatewayPort = origPort
		mh := filepath.Join(pureHome, MediaRelayHomeSubdir)
		for _, sub := range []string{"w", "empty-home", "empty-cwd", "tmp"} {
			_ = os.Chmod(filepath.Join(mh, sub), 0700)
		}
		resetObservedNativeMultimodalForTest()
		initConfig()
	})
	return gs, recDir, gwLog
}

func isMediaRelayEngineAliveForTest() bool {
	if GlobalMediaRelay == nil {
		return false
	}
	GlobalMediaRelay.mu.Lock()
	eng := GlobalMediaRelay.eng
	GlobalMediaRelay.mu.Unlock()
	return eng != nil && eng.IsAlive()
}

func buildSizedValidPDFBytes(totalBytes int) []byte {
	header := []byte("%PDF-1.4\n% ")
	footer := []byte("\n%%EOF\n")
	if totalBytes < len(header)+len(footer)+16 {
		totalBytes = len(header) + len(footer) + 16
	}
	buf := make([]byte, totalBytes)
	copy(buf, header)
	for i := len(header); i < totalBytes-len(footer); i++ {
		buf[i] = 'X'
	}
	copy(buf[totalBytes-len(footer):], footer)
	return buf
}

// ---------------------------------------------------------------------------
// 1. Forward-compatible acp.ParseCapabilities & StopEngine() reset
// ---------------------------------------------------------------------------

func TestV260_ParseCapabilitiesAndStopEngineReset(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		wantImg  bool
		wantAud  bool
		wantEmb  bool
		wantMM   bool
		wantLoad bool
		wantRes  bool
	}{
		{
			name:     "bool_true",
			raw:      `{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"resume":{}},"mcpCapabilities":{"http":true},"promptCapabilities":{"image":true,"audio":true,"embeddedContext":true}}}`,
			wantImg:  true,
			wantAud:  true,
			wantEmb:  true,
			wantMM:   true,
			wantLoad: true,
			wantRes:  true,
		},
		{
			name:    "empty_objects",
			raw:     `{"protocolVersion":1,"agentCapabilities":{"promptCapabilities":{"image":{},"audio":{},"embeddedContext":{}}}}`,
			wantImg: true,
			wantAud: true,
			wantEmb: true,
			wantMM:  true,
		},
		{
			name:    "populated_objects_and_whitespace",
			raw:     `{"protocolVersion":1,"agentCapabilities":{"promptCapabilities":{"image": { "maxBytes": 10485760 } ,"audio": {"maxBytes":20971520},"embeddedContext": { "uriSchemes": ["file"] } }}}`,
			wantImg: true,
			wantAud: true,
			wantEmb: true,
			wantMM:  true,
		},
		{
			name:    "explicit_false_and_null",
			raw:     `{"protocolVersion":1,"agentCapabilities":{"promptCapabilities":{"image": true ,"audio": false ,"embeddedContext": null }}}`,
			wantImg: true,
			wantAud: false,
			wantEmb: false,
			wantMM:  false,
		},
		{
			name:    "partial_audio_only",
			raw:     `{"protocolVersion":1,"agentCapabilities":{"promptCapabilities":{"image":true,"audio":true,"embeddedContext":false}}}`,
			wantImg: true,
			wantAud: true,
			wantEmb: false,
			wantMM:  false,
		},
		{
			name:    "partial_embedded_only",
			raw:     `{"protocolVersion":1,"agentCapabilities":{"promptCapabilities":{"image":true,"audio":false,"embeddedContext":true}}}`,
			wantImg: true,
			wantAud: false,
			wantEmb: true,
			wantMM:  false,
		},
		{
			name:     "missing_promptCapabilities",
			raw:      `{"protocolVersion":1,"agentCapabilities":{"loadSession":true,"mcpCapabilities":{"http":true}}}`,
			wantImg:  false,
			wantAud:  false,
			wantEmb:  false,
			wantMM:   false,
			wantLoad: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			caps, err := acp.ParseCapabilities([]byte(tc.raw))
			if err != nil {
				t.Fatalf("ParseCapabilities failed: %v", err)
			}
			if caps.PromptImage != tc.wantImg || caps.PromptAudio != tc.wantAud || caps.EmbeddedContext != tc.wantEmb || caps.SupportsNativeMultimodal() != tc.wantMM {
				t.Fatalf("unexpected caps %+v (want img=%v aud=%v emb=%v mm=%v)", caps, tc.wantImg, tc.wantAud, tc.wantEmb, tc.wantMM)
			}
			if caps.Load != tc.wantLoad || caps.Resume != tc.wantRes {
				t.Fatalf("unexpected load/resume %+v", caps)
			}
		})
	}

	// Verify StopEngine clears stale capabilities so a stopped engine never advertises native multimodal.
	_, _, _ = setupNativeMultimodalTestEnv(t, true, false, true)
	if err := GlobalEngine.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted failed: %v", err)
	}
	liveCaps := GlobalEngine.Capabilities()
	if !liveCaps.PromptImage || !liveCaps.PromptAudio || !liveCaps.EmbeddedContext || !liveCaps.SupportsNativeMultimodal() {
		t.Fatalf("expected live engine native multimodal caps, got %+v", liveCaps)
	}
	GlobalEngine.StopEngine()
	deadCaps := GlobalEngine.Capabilities()
	if deadCaps.PromptImage || deadCaps.PromptAudio || deadCaps.EmbeddedContext || deadCaps.SupportsNativeMultimodal() {
		t.Fatalf("expected StopEngine to zero capabilities, got %+v", deadCaps)
	}
}

// ---------------------------------------------------------------------------
// 2. Native ACP Multimodal E2E across all 4 protocols + Tools + Claude/ToolResult Isolation
// ---------------------------------------------------------------------------

func TestV260_NativeMultimodal_All4Protocols_ToolsAndIsolation(t *testing.T) {
	// Enable AGY_MEDIA_RELAY=1 alongside AGY_NATIVE_ACP_MULTIMODAL=1 so we also prove
	// native ACP takes priority on ws-bridge and ws-media is NEVER spawned.
	gs, recDir, _ := setupNativeMultimodalTestEnv(t, true, true, true)
	h := gs.GatewayOnlyHandler()

	wavBytes := validFakeWAVBytes()
	wavB64 := base64.StdEncoding.EncodeToString(wavBytes)
	mp3Bytes := validFakeMP3Bytes()
	mp3B64 := base64.StdEncoding.EncodeToString(mp3Bytes)
	mp4Bytes := validFakeMP4Bytes()
	mp4B64 := base64.StdEncoding.EncodeToString(mp4Bytes)
	scannedPDFBytes := validFakeScannedPDFBytes()
	scannedPDFB64 := base64.StdEncoding.EncodeToString(scannedPDFBytes)
	textPDFBytes := buildPlainTextPDFBytes([]string{
		"Pure Go PDF text extraction verification line one.",
		"Second line ensuring meaningful rune count exceeds twenty.",
	})
	textPDFB64 := base64.StdEncoding.EncodeToString(textPDFBytes)

	// 2a. /v1/messages: scanned PDF + audio + video + MCP client tools on ws-bridge (NOT ws-media).
	t.Run("messages_scanned_pdf_audio_video_and_tools_on_ws_bridge", func(t *testing.T) {
		rec := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model":      "gemini-4-carbon",
			"max_tokens": 256,
			"tools": []any{
				map[string]any{
					"name":         "lookup_record",
					"description":  "Lookup a record",
					"input_schema": map[string]any{"type": "object", "properties": map[string]any{}},
				},
			},
			"messages": []any{
				map[string]any{
					"role": "user",
					"content": []any{
						map[string]any{"type": "text", "text": "Analyze all attachments [ECHO_NATIVE_MEDIA]"},
						map[string]any{
							"type":  "document",
							"title": "../../evil/My Report (Final)!.pdf",
							"source": map[string]any{
								"type":       "base64",
								"media_type": "application/pdf",
								"data":       scannedPDFB64,
							},
						},
						map[string]any{
							"type": "audio",
							"source": map[string]any{
								"type":       "base64",
								"media_type": "audio/wav",
								"data":       wavB64,
							},
						},
						map[string]any{
							"type": "video",
							"source": map[string]any{
								"type":       "base64",
								"media_type": "video/mp4",
								"data":       mp4B64,
							},
						},
					},
				},
			},
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		b := rec.Body.String()
		if strings.Contains(b, "MEDIA_OK") || isMediaRelayEngineAliveForTest() {
			t.Fatalf("expected native ws-bridge dispatch, NOT ws-media relay; body=%s", b)
		}
		if !GlobalEngine.IsAlive() {
			t.Fatalf("expected primary GlobalEngine alive after native multimodal request")
		}
		if !strings.Contains(b, "NATIVE_RESOURCE:file:///attachment-1-My_Report__Final.pdf:application/pdf:") {
			t.Fatalf("expected sanitized native PDF resource marker, got: %s", b)
		}
		if !strings.Contains(b, "NATIVE_AUDIO:audio/wav:") {
			t.Fatalf("expected native audio marker, got: %s", b)
		}
		if !strings.Contains(b, "NATIVE_RESOURCE:file:///attachment-3-") || !strings.Contains(b, ":video/mp4:") {
			t.Fatalf("expected native video resource marker, got: %s", b)
		}
		if !strings.Contains(b, "native_media=3") {
			t.Fatalf("expected native_media=3, got: %s", b)
		}

		// Verify wire-level ACP recording used native resource/audio blocks (NOT resource_link).
		recRaw, err := os.ReadFile(filepath.Join(recDir, "acp-traffic.ndjson"))
		if err != nil {
			t.Fatalf("read acp-traffic.ndjson: %v", err)
		}
		var sawResource, sawURI, sawAudio, sawResourceLink bool
		for _, line := range strings.Split(strings.TrimSpace(string(recRaw)), "\n") {
			var entry struct {
				Dir  string `json:"dir"`
				Line string `json:"line"`
			}
			if json.Unmarshal([]byte(line), &entry) != nil {
				continue
			}
			if entry.Dir == "out" && strings.Contains(entry.Line, `"session/prompt"`) {
				if strings.Contains(entry.Line, `"type":"resource"`) {
					sawResource = true
				}
				if strings.Contains(entry.Line, `"file:///attachment-1-My_Report__Final.pdf"`) {
					sawURI = true
				}
				if strings.Contains(entry.Line, `"type":"audio"`) {
					sawAudio = true
				}
				if strings.Contains(entry.Line, `"type":"resource_link"`) {
					sawResourceLink = true
				}
			}
		}
		if !sawResource || !sawURI || !sawAudio {
			t.Fatalf("expected native resource & audio blocks in ACP traffic recording (resource=%v uri=%v audio=%v)", sawResource, sawURI, sawAudio)
		}
		if sawResourceLink {
			t.Fatalf("native ACP path must NOT emit ws-media resource_link blocks")
		}
	})

	// 2b. /v1/chat/completions: input_audio (both omitted format and audio/mpeg) + video_url + scanned PDF + MCP tools.
	t.Run("chat_completions_audio_video_pdf_with_tools", func(t *testing.T) {
		rec := postGatewayJSON(h, "/v1/chat/completions", map[string]any{
			"model": "gemini-4-carbon",
			"tools": []any{
				map[string]any{
					"type": "function",
					"function": map[string]any{
						"name":        "lookup_info",
						"description": "Look up metadata",
						"parameters":  map[string]any{"type": "object", "properties": map[string]any{}},
					},
				},
			},
			"messages": []any{
				map[string]any{
					"role": "user",
					"content": []any{
						map[string]any{"type": "text", "text": "Inspect clip, audio, and pdf [ECHO_NATIVE_MEDIA]"},
						map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": wavB64}},
						map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": mp3B64, "format": "audio/mpeg"}},
						map[string]any{"type": "video_url", "video_url": map[string]any{"url": "data:video/mp4;base64," + mp4B64}},
						map[string]any{"type": "file", "file": map[string]any{"filename": "scan.pdf", "file_data": "data:application/pdf;base64," + scannedPDFB64}},
					},
				},
			},
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		b := rec.Body.String()
		if !strings.Contains(b, "NATIVE_AUDIO:audio/wav:") || !strings.Contains(b, "NATIVE_AUDIO:audio/mpeg:") || !strings.Contains(b, ":video/mp4:") || !strings.Contains(b, "scan.pdf:application/pdf:") || !strings.Contains(b, "native_media=4") {
			t.Fatalf("expected all 4 native media markers on /v1/chat/completions, got: %s", b)
		}
		if isMediaRelayEngineAliveForTest() {
			t.Fatalf("ws-media must not start on native multimodal chat completions")
		}
	})

	// 2c. /v1/responses: scanned PDF + tools.
	t.Run("responses_input_file_scanned_pdf_with_tools", func(t *testing.T) {
		rec := postGatewayJSON(h, "/v1/responses", map[string]any{
			"model": "gemini-4-carbon",
			"tools": []any{
				map[string]any{
					"type":        "function",
					"name":        "search_docs",
					"description": "Search docs",
					"parameters":  map[string]any{"type": "object", "properties": map[string]any{}},
				},
			},
			"input": []any{
				map[string]any{
					"type": "message",
					"role": "user",
					"content": []any{
						map[string]any{"type": "input_text", "text": "Read scanned PDF [ECHO_NATIVE_MEDIA]"},
						map[string]any{
							"type":      "input_file",
							"filename":  "slides.pdf",
							"file_data": "data:application/pdf;base64," + scannedPDFB64,
						},
					},
				},
			},
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for /v1/responses scanned PDF + tools, got %d: %s", rec.Code, rec.Body.String())
		}
		b := rec.Body.String()
		if !strings.Contains(b, "NATIVE_RESOURCE:file:///attachment-1-slides.pdf:application/pdf:") || !strings.Contains(b, "native_media=1") {
			t.Fatalf("expected native PDF marker on /v1/responses, got: %s", b)
		}
	})

	// 2d. /v1beta/models/gemini-4-carbon:generateContent: inlineData audio + scanned PDF + video + functionDeclarations.
	t.Run("gemini_v1beta_inline_audio_pdf_video_with_tools", func(t *testing.T) {
		rec := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:generateContent", map[string]any{
			"tools": []any{
				map[string]any{
					"functionDeclarations": []any{
						map[string]any{
							"name":        "get_weather",
							"description": "Get weather",
							"parameters":  map[string]any{"type": "OBJECT", "properties": map[string]any{}},
						},
					},
				},
			},
			"contents": []any{
				map[string]any{
					"role": "user",
					"parts": []any{
						map[string]any{"text": "Analyze all three [ECHO_NATIVE_MEDIA]"},
						map[string]any{"inlineData": map[string]any{"mimeType": "audio/wav", "data": wavB64}},
						map[string]any{"inlineData": map[string]any{"mimeType": "application/pdf", "data": scannedPDFB64}},
						map[string]any{"inlineData": map[string]any{"mimeType": "video/mp4", "data": mp4B64}},
					},
				},
			},
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 for Gemini v1beta native multimodal + tools, got %d: %s", rec.Code, rec.Body.String())
		}
		b := rec.Body.String()
		if !strings.Contains(b, "NATIVE_AUDIO:audio/wav:") || !strings.Contains(b, ":application/pdf:") || !strings.Contains(b, ":video/mp4:") || !strings.Contains(b, "native_media=3") {
			t.Fatalf("expected audio+pdf+video markers on Gemini v1beta, got: %s", b)
		}
	})

	// 2e. Non-Gemini (Claude) strict isolation: text PDF -> ExtractPDFText only; scanned PDF / audio / video -> 400 (Decision U8).
	t.Run("non_gemini_strict_pdf_fastpath_and_decision_u8", func(t *testing.T) {
		recTextPDF := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model": "claude-sonnet-5-5",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "text", "text": "Summarize [ECHO_NATIVE_MEDIA]"},
					map[string]any{"type": "document", "title": "doc.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": textPDFB64}},
				},
			}},
		})
		if recTextPDF.Code != http.StatusOK {
			t.Fatalf("expected non-Gemini text PDF 200, got %d: %s", recTextPDF.Code, recTextPDF.Body.String())
		}
		if strings.Contains(recTextPDF.Body.String(), "NATIVE_RESOURCE:") || !strings.Contains(recTextPDF.Body.String(), "native_media=0") {
			t.Fatalf("non-Gemini must NEVER send native resource.blob, got: %s", recTextPDF.Body.String())
		}

		recScannedPDF := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model": "claude-sonnet-5-5",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "document", "title": "scan.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
				},
			}},
		})
		if recScannedPDF.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for non-Gemini scanned PDF, got %d: %s", recScannedPDF.Code, recScannedPDF.Body.String())
		}

		recAud := postGatewayJSON(h, "/v1/chat/completions", map[string]any{
			"model": "claude-opus-5-5",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": wavB64, "format": "wav"}},
				},
			}},
		})
		if recAud.Code != http.StatusBadRequest || !strings.Contains(strings.ToLower(recAud.Body.String()), "only supported by gemini") {
			t.Fatalf("expected Decision U8 400 for non-Gemini audio, got %d: %s", recAud.Code, recAud.Body.String())
		}

		recVid := postGatewayJSON(h, "/v1/chat/completions", map[string]any{
			"model": "claude-opus-5-5",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "video_url", "video_url": map[string]any{"url": "data:video/mp4;base64," + mp4B64}},
				},
			}},
		})
		if recVid.Code != http.StatusBadRequest || !strings.Contains(strings.ToLower(recVid.Body.String()), "only supported by gemini") {
			t.Fatalf("expected Decision U8 400 for non-Gemini video, got %d: %s", recVid.Code, recVid.Body.String())
		}
	})

	// 2f. inToolResult rules: PDF -> ExtractPDFText (200 for text PDF, 400 for scanned PDF); audio/video -> 400.
	t.Run("inToolResult_pdf_extract_and_audio_video_reject", func(t *testing.T) {
		mkTRReq := func(trBlock map[string]any) map[string]any {
			return map[string]any{
				"model": "gemini-4-carbon",
				"tools": []any{
					map[string]any{"name": "fetch_file", "description": "Fetch file", "input_schema": map[string]any{"type": "object", "properties": map[string]any{}}},
				},
				"messages": []any{
					map[string]any{"role": "user", "content": "Fetch attachment"},
					map[string]any{"role": "assistant", "content": []any{
						map[string]any{"type": "tool_use", "id": "toolu_1", "name": "fetch_file", "input": map[string]any{}},
					}},
					map[string]any{"role": "user", "content": []any{
						map[string]any{
							"type":        "tool_result",
							"tool_use_id": "toolu_1",
							"content": []any{
								map[string]any{"type": "text", "text": "Fetched [ECHO_NATIVE_MEDIA]"},
								trBlock,
							},
						},
					}},
				},
			}
		}

		// inToolResult text PDF -> ExtractPDFText (200, native_media=0).
		recText := postGatewayJSON(h, "/v1/messages", mkTRReq(map[string]any{
			"type": "document", "title": "tr.pdf",
			"source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": textPDFB64},
		}))
		if recText.Code != http.StatusOK {
			t.Fatalf("expected 200 for inToolResult text PDF, got %d: %s", recText.Code, recText.Body.String())
		}
		if strings.Contains(recText.Body.String(), "NATIVE_RESOURCE:") || !strings.Contains(recText.Body.String(), "native_media=0") {
			t.Fatalf("inToolResult PDF must use ExtractPDFText, NOT native resource.blob: %s", recText.Body.String())
		}

		// inToolResult scanned PDF -> 400.
		recScan := postGatewayJSON(h, "/v1/messages", mkTRReq(map[string]any{
			"type": "document", "title": "scan.pdf",
			"source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64},
		}))
		if recScan.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for inToolResult scanned PDF, got %d: %s", recScan.Code, recScan.Body.String())
		}

		// inToolResult audio -> 400.
		recAud := postGatewayJSON(h, "/v1/messages", mkTRReq(map[string]any{
			"type": "audio", "source": map[string]any{"type": "base64", "media_type": "audio/wav", "data": wavB64},
		}))
		if recAud.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for inToolResult audio, got %d: %s", recAud.Code, recAud.Body.String())
		}

		// inToolResult video -> 400.
		recVid := postGatewayJSON(h, "/v1/messages", mkTRReq(map[string]any{
			"type": "video", "source": map[string]any{"type": "base64", "media_type": "video/mp4", "data": mp4B64},
		}))
		if recVid.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for inToolResult video, got %d: %s", recVid.Code, recVid.Body.String())
		}

		// Also verify /v1beta functionResponse.parts audio -> 400 and text PDF -> 200 (ExtractPDFText).
		mkV1BetaFR := func(mime, data string) map[string]any {
			return map[string]any{
				"contents": []any{
					map[string]any{"role": "user", "parts": []any{map[string]any{"text": "run tool"}}},
					map[string]any{"role": "model", "parts": []any{map[string]any{"functionCall": map[string]any{"name": "get_file", "args": map[string]any{}}}}},
					map[string]any{"role": "user", "parts": []any{map[string]any{
						"functionResponse": map[string]any{
							"name":     "get_file",
							"response": map[string]any{"ok": true},
							"parts": []any{
								map[string]any{"inlineData": map[string]any{"mimeType": mime, "data": data}},
							},
						},
					}}},
				},
			}
		}
		if rec := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:generateContent", mkV1BetaFR("audio/wav", wavB64)); rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for v1beta functionResponse audio, got %d: %s", rec.Code, rec.Body.String())
		}
		if rec := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:generateContent", mkV1BetaFR("application/pdf", textPDFB64)); rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "NATIVE_RESOURCE:") {
			t.Fatalf("expected 200 without native resource for v1beta functionResponse text PDF, got %d: %s", rec.Code, rec.Body.String())
		}
	})
}

// ---------------------------------------------------------------------------
// 3. Multi-Turn Non-Resend, Stage 1 isHistorical Separation, Budget Clamp & Rollover
// ---------------------------------------------------------------------------

func TestV260_MultiTurn_HistoricalSeparation_BudgetClamp_AndRollover(t *testing.T) {
	// 3a. Turn 1 PDF + Turn 2 text-only hits warm sticky session WITHOUT resending PDF blob.
	t.Run("multiturn_warm_session_no_pdf_resend", func(t *testing.T) {
		gs, _, _ := setupNativeMultimodalTestEnv(t, true, false, true)
		h := gs.GatewayOnlyHandler()
		pdfB64 := base64.StdEncoding.EncodeToString(validFakeScannedPDFBytes())

		msg1 := map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "text", "text": "Inspect this document [ECHO_NATIVE_MEDIA]"},
				map[string]any{
					"type":  "document",
					"title": "turn1.pdf",
					"source": map[string]any{
						"type":       "base64",
						"media_type": "application/pdf",
						"data":       pdfB64,
					},
				},
			},
		}
		rec1 := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model":      "gemini-4-carbon",
			"max_tokens": 256,
			"messages":   []any{msg1},
		})
		if rec1.Code != http.StatusOK || !strings.Contains(rec1.Body.String(), "native_media=1") {
			t.Fatalf("turn 1 expected 200 + native_media=1, got %d: %s", rec1.Code, rec1.Body.String())
		}

		// Confirm historical validated media cache was populated on Turn 1.
		if meta, ok := lookupValidatedHistoricalMedia("application/pdf", pdfB64); !ok || meta.decodedBytes != len(validFakeScannedPDFBytes()) || meta.digest == "" {
			t.Fatalf("expected historical validated media cache hit for Turn 1 PDF, got ok=%v meta=%+v", ok, meta)
		}

		rec2 := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model":      "gemini-4-carbon",
			"max_tokens": 256,
			"messages": []any{
				msg1,
				map[string]any{"role": "assistant", "content": "Analyzed turn1.pdf."},
				map[string]any{"role": "user", "content": "Follow-up question [ECHO_NATIVE_MEDIA]"},
			},
		})
		if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "native_media=0") {
			t.Fatalf("turn 2 expected 200 + native_media=0 (no resend), got %d: %s", rec2.Code, rec2.Body.String())
		}
		if strings.Contains(rec2.Body.String(), "NATIVE_RESOURCE:") {
			t.Fatalf("turn 2 must NOT resend historical PDF blob, got: %s", rec2.Body.String())
		}

		// Verify session reuse occurred (same warm session, not a fresh cold start).
		var totalReuses int
		gs.mu.Lock()
		for _, s := range gs.sessions {
			s.mu.Lock()
			totalReuses += s.SessionReuses
			s.mu.Unlock()
		}
		gs.mu.Unlock()
		if totalReuses < 1 {
			t.Fatalf("expected Turn 2 to reuse warm session (SessionReuses >= 1), got %d", totalReuses)
		}
	})

	// 3b. Stage 1 isHistorical separation: Turn 1 (18 MiB) + Turn 2 (15 MiB) = 33 MiB > 30 MiB
	// succeeds on both /v1/messages AND /v1beta, while putting both in latest turn fails with 413.
	t.Run("stage1_isHistorical_18MiB_plus_15MiB_messages_and_v1beta", func(t *testing.T) {
		t.Setenv("AGY_NATIVE_ACP_MULTIMODAL", "1")
		t.Setenv("AGY_MEDIA_RELAY", "0")
		t.Setenv("AGY_MEDIA_RELAY_MAX_BYTES", strconv.Itoa(20*1024*1024))
		initConfig()

		pdf18B64 := base64.StdEncoding.EncodeToString(buildSizedValidPDFBytes(18 * 1024 * 1024))
		pdf15B64 := base64.StdEncoding.EncodeToString(buildSizedValidPDFBytes(15 * 1024 * 1024))

		// /v1/messages: historical 18 MiB + latest 15 MiB -> PASS.
		bodyOK := map[string]any{"model": "gemini-4-carbon"}
		msgsOK := []map[string]any{
			{"role": "user", "content": []any{
				map[string]any{"type": "document", "title": "t1.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": pdf18B64}},
			}},
			{"role": "assistant", "content": "Read t1."},
			{"role": "user", "content": []any{
				map[string]any{"type": "document", "title": "t2.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": pdf15B64}},
			}},
		}
		if err := CanonicalizeAndValidateMessages(bodyOK, msgsOK, "/v1/messages"); err != nil {
			t.Fatalf("expected historical 18MiB + latest 15MiB to pass Stage 1 on /v1/messages, got: %v", err)
		}

		// /v1/messages: both 18 MiB + 15 MiB in latest turn -> 413.
		msgsSameTurn := []map[string]any{
			{"role": "user", "content": []any{
				map[string]any{"type": "document", "title": "a.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": pdf18B64}},
				map[string]any{"type": "document", "title": "b.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": pdf15B64}},
			}},
		}
		errSame := CanonicalizeAndValidateMessages(map[string]any{"model": "gemini-4-carbon"}, msgsSameTurn, "/v1/messages")
		var mmErr *MultimodalValidationError
		if !errors.As(errSame, &mmErr) || mmErr.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413 when 18MiB+15MiB in same latest turn, got %v", errSame)
		}

		// /v1beta: historical 18 MiB (contents[0]) + model (contents[1]) + latest 15 MiB (contents[2]) -> PASS.
		v1bOK := map[string]any{
			"contents": []any{
				map[string]any{"role": "user", "parts": []any{map[string]any{"inlineData": map[string]any{"mimeType": "application/pdf", "data": pdf18B64}}}},
				map[string]any{"role": "model", "parts": []any{map[string]any{"text": "Reviewed turn 1."}}},
				map[string]any{"role": "user", "parts": []any{map[string]any{"inlineData": map[string]any{"mimeType": "application/pdf", "data": pdf15B64}}}},
			},
		}
		if _, err := normalizeGeminiV1BetaRequest("gemini-4-carbon", v1bOK, false); err != nil {
			t.Fatalf("expected historical 18MiB + latest 15MiB to pass Stage 1 on /v1beta, got: %v", err)
		}

		// /v1beta: both 18 MiB + 15 MiB in latest turn -> 413.
		v1bFail := map[string]any{
			"contents": []any{
				map[string]any{"role": "user", "parts": []any{
					map[string]any{"inlineData": map[string]any{"mimeType": "application/pdf", "data": pdf18B64}},
					map[string]any{"inlineData": map[string]any{"mimeType": "application/pdf", "data": pdf15B64}},
				}},
			},
		}
		_, errV1b := normalizeGeminiV1BetaRequest("gemini-4-carbon", v1bFail, false)
		mmErr = nil
		if !errors.As(errV1b, &mmErr) || mmErr.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413 on /v1beta when 18MiB+15MiB in same latest turn, got %v", errV1b)
		}
	})

	// 3c. Mixed image + media_relay combined 30 MiB cap vs pure-image 32 MiB cap untouched.
	t.Run("mixed_30MiB_clamp_vs_pure_image_32MiB_untouched", func(t *testing.T) {
		origMaxImg := MaxImageBytes
		origMaxPromptImg := MaxPromptImageBytes
		MaxImageBytes = 20 * 1024 * 1024
		MaxPromptImageBytes = 32 * 1024 * 1024
		t.Cleanup(func() {
			MaxImageBytes = origMaxImg
			MaxPromptImageBytes = origMaxPromptImg
		})

		pngB64 := validTestPNGBase64()
		pdfB64 := base64.StdEncoding.EncodeToString(validFakeScannedPDFBytes())

		mkCanonImg := func(sz int, dig string) map[string]any {
			return map[string]any{
				"type":                    "image",
				"mimeType":                "image/png",
				"data":                    pngB64,
				"decodedBytes":            sz,
				"digest":                  dig,
				canonicalImageSentinelKey: canonicalImageStamp{},
			}
		}
		mkCanonPDF := func(sz int, dig, name string) map[string]any {
			return map[string]any{
				"type":                    "media_relay",
				"mimeType":                "application/pdf",
				"filename":                name,
				"data":                    pdfB64,
				"decodedBytes":            sz,
				"digest":                  dig,
				canonicalMediaSentinelKey: canonicalMediaStamp{},
			}
		}

		// Pure images: 15.5 MiB + 15.5 MiB = 31 MiB <= 32 MiB -> PASS.
		pureImgMsgs := []map[string]any{
			{"role": "user", "content": []any{
				map[string]any{"type": "text", "text": "compare"},
				mkCanonImg(15*1024*1024+512*1024, "img1"),
				mkCanonImg(15*1024*1024+512*1024, "img2"),
			}},
		}
		if _, err := resolveAndBuildPromptBlocks(context.Background(), GlobalImageFetcher, pureImgMsgs, false, pureImgMsgs, 100000, ModelOrDefault("gemini-4-carbon")); err != nil {
			t.Fatalf("pure-image 31MiB turn must stay under untouched 32MiB cap, got: %v", err)
		}

		// Mixed image + media_relay: 15.5 MiB + 15.5 MiB = 31 MiB > 30 MiB -> 413.
		mixedOver := []map[string]any{
			{"role": "user", "content": []any{
				map[string]any{"type": "text", "text": "mixed over"},
				mkCanonImg(15*1024*1024+512*1024, "img1"),
				mkCanonPDF(15*1024*1024+512*1024, "pdf1", "big.pdf"),
			}},
		}
		_, errOver := resolveAndBuildPromptBlocks(context.Background(), GlobalImageFetcher, mixedOver, false, mixedOver, 100000, ModelOrDefault("gemini-4-carbon"))
		var mmErr *MultimodalValidationError
		if !errors.As(errOver, &mmErr) || mmErr.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413 when mixed image+media_relay=31MiB > 30MiB clamp, got %v", errOver)
		}

		// Mixed image + media_relay: 15 MiB + 15 MiB = 30 MiB <= 30 MiB -> PASS.
		mixedOK := []map[string]any{
			{"role": "user", "content": []any{
				map[string]any{"type": "text", "text": "mixed exact"},
				mkCanonImg(15*1024*1024, "img1"),
				mkCanonPDF(15*1024*1024, "pdf1", "fit.pdf"),
			}},
		}
		if _, err := resolveAndBuildPromptBlocks(context.Background(), GlobalImageFetcher, mixedOK, false, mixedOK, 100000, ModelOrDefault("gemini-4-carbon")); err != nil {
			t.Fatalf("expected mixed image+media_relay=30MiB to succeed, got: %v", err)
		}
	})

	// 3d. Rollover: newest-first within 30 MiB, exact [Image]/[Audio]/[Media] anchor ordering
	// with zero off-by-one shift, overflow omission note, and rolloverCurrentTurnStart.
	t.Run("rollover_newest_first_anchors_no_shift_overflow_and_turn_start", func(t *testing.T) {
		origMaxPromptImg := MaxPromptImageBytes
		MaxPromptImageBytes = 32 * 1024 * 1024
		t.Cleanup(func() { MaxPromptImageBytes = origMaxPromptImg })

		pngB64 := validTestPNGBase64()
		wavB64 := base64.StdEncoding.EncodeToString(validFakeWAVBytes())
		pdfB64 := base64.StdEncoding.EncodeToString(validFakeScannedPDFBytes())

		mkImg := func(sz int, dig string) map[string]any {
			return map[string]any{
				"type": "image", "mimeType": "image/png", "data": pngB64, "decodedBytes": sz, "digest": dig,
				canonicalImageSentinelKey: canonicalImageStamp{},
			}
		}
		mkAud := func(sz int, dig, name string) map[string]any {
			return map[string]any{
				"type": "media_relay", "mimeType": "audio/wav", "filename": name, "data": wavB64, "decodedBytes": sz, "digest": dig,
				canonicalMediaSentinelKey: canonicalMediaStamp{},
			}
		}
		mkPDF := func(sz int, dig, name string) map[string]any {
			return map[string]any{
				"type": "media_relay", "mimeType": "application/pdf", "filename": name, "data": pdfB64, "decodedBytes": sz, "digest": dig,
				canonicalMediaSentinelKey: canonicalMediaStamp{},
			}
		}

		// Current turn = 10 MiB audio.
		// Newer history (msg 2) = [img(1 MiB), audio(8 MiB), img(1 MiB), pdf(8 MiB)] = 18 MiB -> total 28 MiB <= 30 MiB (ALL 4 KEPT).
		// Older history (msg 0) = [pdf(16 MiB)] -> 28 + 16 = 44 MiB > 30 MiB (OMITTED).
		oldPDF := mkPDF(16*1024*1024, "oldpdf", "old.pdf")
		midImg1 := mkImg(1*1024*1024, "midimg1")
		midAud := mkAud(8*1024*1024, "midaud", "voice.wav")
		midImg2 := mkImg(1*1024*1024, "midimg2")
		midPDF := mkPDF(8*1024*1024, "midpdf", "spec.pdf")
		curAud := mkAud(10*1024*1024, "curaud", "latest.wav")

		msgs := []map[string]any{
			{"role": "user", "content": []any{map[string]any{"type": "text", "text": "Old turn"}, oldPDF}},
			{"role": "assistant", "content": "Ack old."},
			{"role": "user", "content": []any{
				map[string]any{"type": "text", "text": "Mid turn:"},
				midImg1, midAud, midImg2, midPDF,
			}},
			{"role": "assistant", "content": "Ack mid."},
			{"role": "user", "content": []any{map[string]any{"type": "text", "text": "Current turn"}, curAud}},
		}

		blocks, err := resolveAndBuildPromptBlocks(context.Background(), GlobalImageFetcher, msgs[4:], true, msgs, 100000, ModelOrDefault("gemini-4-carbon"))
		if err != nil {
			t.Fatalf("resolveAndBuildPromptBlocks rollover failed: %v", err)
		}

		var transcript string
		var imgCnt, audCnt, resBlobCnt int
		for _, b := range blocks {
			switch b["type"] {
			case "image":
				imgCnt++
			case "audio":
				audCnt++
			case "resource":
				if res, ok := b["resource"].(map[string]any); ok {
					if txt, okT := res["text"].(string); okT {
						transcript = txt
					}
					if blob, okB := res["blob"].(string); okB && blob != "" {
						resBlobCnt++
					}
				}
			}
		}
		// Kept blocks: 2 images (mid) + 2 audio (mid + cur) + 1 pdf resource blob (mid; old omitted).
		if imgCnt != 2 || audCnt != 2 || resBlobCnt != 1 {
			t.Fatalf("unexpected kept block counts img=%d aud=%d resBlob=%d (want 2, 2, 1)", imgCnt, audCnt, resBlobCnt)
		}
		if !strings.Contains(transcript, "[Earlier media omitted due to prompt media budget]") {
			t.Fatalf("expected overflow omission note for oldest 16MiB PDF, got:\n%s", transcript)
		}
		if strings.Contains(transcript, "[Attached media:") {
			t.Fatalf("history notes must replace [Attached media: ...], got:\n%s", transcript)
		}

		// Verify exact chronological anchor order with zero off-by-one shift across mixed image + media_relay!
		idx1 := strings.Index(transcript, "[Image #1 (image/png,")
		idx2 := strings.Index(transcript, "[Audio #2 (audio/wav,")
		idx3 := strings.Index(transcript, "[Image #3 (image/png,")
		idx4 := strings.Index(transcript, "[Media #4 (application/pdf,")
		if idx1 < 0 || idx2 < 0 || idx3 < 0 || idx4 < 0 || !(idx1 < idx2 && idx2 < idx3 && idx3 < idx4) {
			t.Fatalf("expected ordered anchors #1(Image) < #2(Audio) < #3(Image) < #4(Media), got idx=(%d,%d,%d,%d) transcript:\n%s", idx1, idx2, idx3, idx4, transcript)
		}

		// Verify rolloverCurrentTurnStart keeps preceding canonical media_relay user messages in current turn.
		multiUser := []map[string]any{
			{"role": "user", "content": "Earlier turn"},
			{"role": "assistant", "content": "Earlier reply"},
			{"role": "user", "content": []any{curAud}},
			{"role": "user", "content": "Describe that audio"},
		}
		if got := rolloverCurrentTurnStart(multiUser); got != 2 {
			t.Fatalf("expected rolloverCurrentTurnStart=2 for trailing [user(media_relay), user(text)], got %d", got)
		}
		if got := rolloverCurrentTurnStart(multiUser[2:]); got != 0 {
			t.Fatalf("expected rolloverCurrentTurnStart=0 for [user(media_relay), user(text)], got %d", got)
		}
	})
}

// ---------------------------------------------------------------------------
// 4. Parked MCP Tool-Result + Trailing User media_relay (P0-1) & Hot-Parked Interrupt
// ---------------------------------------------------------------------------

func TestV260_ParkedMediaHandoff_And_HotParkedInterruptRollover(t *testing.T) {
	wavB64 := base64.StdEncoding.EncodeToString(validFakeWAVBytes())
	pdfB64 := base64.StdEncoding.EncodeToString(validFakeScannedPDFBytes())

	tools := []any{
		map[string]any{
			"name":         "Bash",
			"description":  "Execute command",
			"input_schema": map[string]any{"type": "object", "properties": map[string]any{"command": map[string]any{"type": "string"}}},
		},
	}

	// 4a. Parked MCP Tool-Result + trailing user PDF/audio -> parked_media_handoff rollover (P0-1).
	t.Run("parked_tool_result_with_trailing_user_media_triggers_parked_media_handoff", func(t *testing.T) {
		gs, _, gwLog := setupNativeMultimodalTestEnv(t, true, false, true)
		h := gs.GatewayOnlyHandler()

		// Turn 1: park MCP tool call.
		u1 := map[string]any{"role": "user", "content": "[FAKE_TOOL_CALL_IMAGE_VERIFY] park bash for media handoff"}
		rec1 := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model":      "gemini-4-carbon",
			"max_tokens": 256,
			"tools":      tools,
			"messages":   []any{u1},
		})
		if rec1.Code != http.StatusOK {
			t.Fatalf("turn 1 expected 200, got %d: %s", rec1.Code, rec1.Body.String())
		}
		var d1 map[string]any
		if err := json.Unmarshal(rec1.Body.Bytes(), &d1); err != nil {
			t.Fatalf("unmarshal turn 1: %v", err)
		}
		if d1["stop_reason"] != "tool_use" {
			t.Fatalf("turn 1 expected stop_reason=tool_use, got %v (%s)", d1["stop_reason"], rec1.Body.String())
		}
		var toolUseID string
		var toolUseBlk map[string]any
		for _, item := range d1["content"].([]any) {
			if bm, ok := item.(map[string]any); ok && bm["type"] == "tool_use" {
				toolUseID, _ = bm["id"].(string)
				toolUseBlk = bm
				break
			}
		}
		if toolUseID == "" {
			t.Fatalf("turn 1 missing tool_use block: %s", rec1.Body.String())
		}

		var oldSid string
		gs.mu.Lock()
		for _, s := range gs.sessions {
			s.mu.Lock()
			if s.SessionID != "" {
				oldSid = s.SessionID
			}
			s.mu.Unlock()
		}
		gs.mu.Unlock()
		if oldSid == "" {
			t.Fatalf("expected live parked session ID after Turn 1")
		}

		// Turn 2: return tool_result alongside trailing user scanned PDF + WAV audio.
		u2 := map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "tool_result", "tool_use_id": toolUseID, "content": "bash command done"},
				map[string]any{"type": "text", "text": "Also inspect these two attachments [ECHO_NATIVE_MEDIA]"},
				map[string]any{"type": "document", "title": "handoff.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": pdfB64}},
				map[string]any{"type": "audio", "source": map[string]any{"type": "base64", "media_type": "audio/wav", "data": wavB64}},
			},
		}
		rec2 := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model":      "gemini-4-carbon",
			"max_tokens": 256,
			"tools":      tools,
			"messages": []any{
				u1,
				map[string]any{"role": "assistant", "content": []any{toolUseBlk}},
				u2,
			},
		})
		if rec2.Code != http.StatusOK {
			t.Fatalf("turn 2 expected 200, got %d: %s", rec2.Code, rec2.Body.String())
		}
		body2 := rec2.Body.String()
		if strings.Contains(body2, "MCP_NO_IMAGE_RETURNED") {
			t.Fatalf("trailing media was routed into parked MCP tool instead of parked_media_handoff rollover: %s", body2)
		}
		if !strings.Contains(body2, "NATIVE_RESOURCE:file:///attachment-1-handoff.pdf:application/pdf:") || !strings.Contains(body2, "NATIVE_AUDIO:audio/wav:") || !strings.Contains(body2, "native_media=2") {
			t.Fatalf("expected native PDF+audio delivered via fresh session/prompt on parked_media_handoff, got: %s", body2)
		}

		FlushLogs()
		logBytes, err := os.ReadFile(gwLog)
		if err != nil {
			t.Fatalf("read gateway log: %v", err)
		}
		logStr := string(logBytes)
		if !strings.Contains(logStr, "[PARKED_MEDIA_HANDOFF]") {
			t.Fatalf("expected [PARKED_MEDIA_HANDOFF] event in gateway log")
		}
		if !strings.Contains(logStr, `"sessionId":"`+oldSid+`"`) {
			t.Fatalf("expected parked_media_handoff to reference parked session %q", oldSid)
		}

		// Also assert extractToolResultsFromMessages never dumps canonical media_relay JSON into tool output.
		trMsgs := []map[string]any{
			{
				"role": "user",
				"content": []any{
					map[string]any{"type": "tool_result", "tool_use_id": toolUseID, "content": "bash command done"},
					map[string]any{
						"type": "media_relay", "mimeType": "audio/wav", "filename": "clip.wav",
						"data": wavB64, "decodedBytes": len(validFakeWAVBytes()), "digest": "d1",
						canonicalMediaSentinelKey: canonicalMediaStamp{},
					},
				},
			},
		}
		trs := extractToolResultsFromMessages(trMsgs)
		if len(trs) != 1 || strings.Contains(trs[0].Content, "media_relay") || strings.Contains(trs[0].Content, wavB64) {
			t.Fatalf("extractToolResultsFromMessages leaked canonical media_relay block: %+v", trs)
		}
	})

	// 4b. Hot-parked interrupt carrying audio/PDF forces rollover instead of dropping media.
	t.Run("hot_parked_interrupt_with_audio_pdf_forces_rollover", func(t *testing.T) {
		gs, _, _ := setupNativeMultimodalTestEnv(t, true, false, true)
		h := gs.GatewayOnlyHandler()

		// Turn 1: park MCP tool call.
		u1 := map[string]any{"role": "user", "content": "[FAKE_TOOL_CALL_IMAGE_VERIFY] park bash for hot interrupt"}
		rec1 := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model":      "gemini-4-carbon",
			"max_tokens": 256,
			"tools":      tools,
			"messages":   []any{u1},
		})
		if rec1.Code != http.StatusOK {
			t.Fatalf("turn 1 expected 200, got %d: %s", rec1.Code, rec1.Body.String())
		}
		var d1 map[string]any
		_ = json.Unmarshal(rec1.Body.Bytes(), &d1)
		if d1["stop_reason"] != "tool_use" {
			t.Fatalf("turn 1 expected tool_use, got %s", rec1.Body.String())
		}
		var oldSid string
		gs.mu.Lock()
		for _, s := range gs.sessions {
			s.mu.Lock()
			if s.SessionID != "" {
				oldSid = s.SessionID
			}
			s.mu.Unlock()
		}
		gs.mu.Unlock()
		if oldSid == "" {
			t.Fatalf("expected live parked session ID after Turn 1")
		}

		// Turn 2: user interrupts WITHOUT tool_result, attaching audio + scanned PDF.
		// Must force rollover (promptBlocksContainImage == true) and deliver native media instead of resuming parked MCP tool.
		u2 := map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "text", "text": "Stop tool and analyze this audio + PDF instead"},
				map[string]any{"type": "audio", "source": map[string]any{"type": "base64", "media_type": "audio/wav", "data": wavB64}},
				map[string]any{"type": "document", "title": "interrupt.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": pdfB64}},
			},
		}
		rec2 := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model":      "gemini-4-carbon",
			"max_tokens": 256,
			"tools":      tools,
			"messages":   []any{u1, u2},
		})
		if rec2.Code != http.StatusOK {
			t.Fatalf("hot-parked interrupt turn 2 expected 200, got %d: %s", rec2.Code, rec2.Body.String())
		}
		body2 := rec2.Body.String()
		if strings.Contains(body2, "MCP_NO_IMAGE_RETURNED") {
			t.Fatalf("hot-parked interrupt with audio/PDF resumed in-place and dropped media: %s", body2)
		}
		if !strings.Contains(body2, "NATIVE_AUDIO:audio/wav:") || !strings.Contains(body2, "NATIVE_RESOURCE:file:///attachment-2-interrupt.pdf:application/pdf:") || !strings.Contains(body2, "native_media=2") {
			t.Fatalf("expected hot-parked interrupt rollover to deliver native audio+PDF, got: %s", body2)
		}
		if strings.Contains(body2, "sid="+oldSid) {
			t.Fatalf("expected hot-parked interrupt rollover to create new session != %q, got: %s", oldSid, body2)
		}
	})
}

// ---------------------------------------------------------------------------
// 5. Cleanroom, Memory Safety, URI Sanitization/Dedup, O(1) FP & Log Truncation
// ---------------------------------------------------------------------------

func TestV260_Cleanroom_MemorySafety_URISanitization_O1FP_And_LogTruncation(t *testing.T) {
	wavB64 := base64.StdEncoding.EncodeToString(validFakeWAVBytes())
	mp3B64 := base64.StdEncoding.EncodeToString(validFakeMP3Bytes())
	pdfB64 := base64.StdEncoding.EncodeToString(validFakeScannedPDFBytes())

	// 5a. Canonical media_relay block memory safety (stores "data", NEVER "rawBytes")
	// and input_audio format handling ("audio/mpeg" -> "audio.mp3", omitted -> "audio.wav").
	t.Run("canonical_block_no_rawBytes_and_input_audio_formats", func(t *testing.T) {
		t.Setenv("AGY_NATIVE_ACP_MULTIMODAL", "1")
		initConfig()

		msgs := []map[string]any{
			{
				"role": "user",
				"content": []any{
					map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": wavB64}},
					map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": mp3B64, "format": "audio/mpeg"}},
				},
			},
		}
		if err := CanonicalizeAndValidateMessages(map[string]any{"model": "gemini-4-carbon"}, msgs, "/v1/chat/completions"); err != nil {
			t.Fatalf("CanonicalizeAndValidateMessages failed: %v", err)
		}
		arr := msgs[0]["content"].([]any)
		if len(arr) != 2 {
			t.Fatalf("expected 2 normalized blocks, got %d", len(arr))
		}
		blkWav := arr[0].(map[string]any)
		blkMp3 := arr[1].(map[string]any)
		for i, blk := range []map[string]any{blkWav, blkMp3} {
			if blk["rawBytes"] != nil {
				t.Fatalf("block %d must NOT retain rawBytes slice", i)
			}
			if d, _ := blk["data"].(string); d == "" {
				t.Fatalf("block %d missing base64 data", i)
			}
			if dig, _ := blk["digest"].(string); dig == "" {
				t.Fatalf("block %d missing digest", i)
			}
		}
		if blkWav["mimeType"] != "audio/wav" || blkWav["filename"] != "audio.wav" {
			t.Fatalf("unexpected wav block metadata: mime=%v fn=%v", blkWav["mimeType"], blkWav["filename"])
		}
		if blkMp3["mimeType"] != "audio/mpeg" || blkMp3["filename"] != "audio.mp3" {
			t.Fatalf("expected input_audio format=audio/mpeg -> mime=audio/mpeg filename=audio.mp3, got mime=%v fn=%v", blkMp3["mimeType"], blkMp3["filename"])
		}
	})

	// 5b. URI sanitization & dedup (spaces, "..", backslashes, duplicate names)
	// and Cleanroom ReversibleSessionCodec.EncodePromptBlocks encoding vendor words inside file:/// URI.
	t.Run("uri_sanitization_dedup_and_cleanroom_uri_encoding", func(t *testing.T) {
		if got := sanitizeNativeMediaFilename("My Final Report.pdf", "application/pdf"); got != "My_Final_Report.pdf" {
			t.Fatalf("spaces sanitization mismatch: got %q", got)
		}
		if got := sanitizeNativeMediaFilename("../../etc/passwd.pdf", "application/pdf"); strings.Contains(got, "..") || strings.Contains(got, "/") || got != "passwd.pdf" {
			t.Fatalf("dotdot traversal sanitization mismatch: got %q", got)
		}
		if got := sanitizeNativeMediaFilename("..", "application/pdf"); got != "attachment.pdf" {
			t.Fatalf("bare .. sanitization mismatch: got %q", got)
		}
		if got := sanitizeNativeMediaFilename(`C:\Users\bob\evil report.pdf`, "application/pdf"); strings.Contains(got, `\`) || strings.Contains(got, "/") || got != "evil_report.pdf" {
			t.Fatalf("backslash sanitization mismatch: got %q", got)
		}

		used := map[string]bool{}
		mkBlk := func(name string) map[string]any {
			return map[string]any{
				"type": "media_relay", "mimeType": "application/pdf", "filename": name,
				"data": pdfB64, "decodedBytes": len(validFakeScannedPDFBytes()), "digest": "d1",
				canonicalMediaSentinelKey: canonicalMediaStamp{},
			}
		}
		b1, _, err1 := resolveCanonicalMediaRelayToNativeACPBlock(mkBlk("dup.pdf"), 1, used)
		b2, _, err2 := resolveCanonicalMediaRelayToNativeACPBlock(mkBlk("dup.pdf"), 1, used)
		b3, _, err3 := resolveCanonicalMediaRelayToNativeACPBlock(mkBlk(`sub\..\dup.pdf`), 2, used)
		if err1 != nil || err2 != nil || err3 != nil {
			t.Fatalf("resolveCanonicalMediaRelayToNativeACPBlock errors: %v %v %v", err1, err2, err3)
		}
		u1 := b1["resource"].(map[string]any)["uri"].(string)
		u2 := b2["resource"].(map[string]any)["uri"].(string)
		u3 := b3["resource"].(map[string]any)["uri"].(string)
		if u1 == u2 || u1 == u3 || u2 == u3 {
			t.Fatalf("expected deduplicated unique URIs, got u1=%q u2=%q u3=%q", u1, u2, u3)
		}
		if !strings.HasPrefix(u1, "file:///") || !strings.HasPrefix(u2, "file:///") || !strings.HasPrefix(u3, "file:///") {
			t.Fatalf("expected file:/// prefix on all URIs: %q %q %q", u1, u2, u3)
		}

		// Cleanroom ReversibleSessionCodec encodes sensitive vendor phrases inside file:/// URI
		// while preserving the file:/// prefix and leaving blob untouched.
		codec := cleanroom.NewReversibleSessionCodec("tenant-v260-uri")
		inBlocks := []map[string]any{
			{
				"type": "resource",
				"resource": map[string]any{
					"uri":      "file:///attachment-1-DeepSeek_Harness_Roo_Code_notes.pdf",
					"mimeType": "application/pdf",
					"blob":     pdfB64,
				},
			},
		}
		enc := codec.EncodePromptBlocks(inBlocks)
		res := enc[0]["resource"].(map[string]any)
		encURI, _ := res["uri"].(string)
		if !strings.HasPrefix(encURI, "file:///") {
			t.Fatalf("expected file:/// prefix preserved, got %q", encURI)
		}
		if strings.Contains(encURI, "DeepSeek_Harness") || strings.Contains(encURI, "Roo_Code") {
			t.Fatalf("expected vendor phrases encoded inside file:/// URI, got %q", encURI)
		}
		if res["blob"] != pdfB64 {
			t.Fatalf("expected resource.blob untouched by cleanroom codec")
		}
	})

	// 5c. O(1) ephemeralFpWriter hashing for BOTH canonical image and canonical media_relay via digest.
	t.Run("ephemeralFpWriter_o1_digest_for_image_and_media_relay", func(t *testing.T) {
		mMediaA := []map[string]any{{"role": "user", "content": []any{map[string]any{
			"type": "media_relay", "mimeType": "audio/wav", "filename": "a.wav", "data": "AAAA", "decodedBytes": 12, "digest": "d1",
			canonicalMediaSentinelKey: canonicalMediaStamp{},
		}}}}
		mMediaB := []map[string]any{{"role": "user", "content": []any{map[string]any{
			"type": "media_relay", "mimeType": "audio/wav", "filename": "a.wav", "data": strings.Repeat("B", 1024), "decodedBytes": 12, "digest": "d1",
			canonicalMediaSentinelKey: canonicalMediaStamp{},
		}}}}
		mMediaC := []map[string]any{{"role": "user", "content": []any{map[string]any{
			"type": "media_relay", "mimeType": "audio/wav", "filename": "a.wav", "data": "AAAA", "decodedBytes": 12, "digest": "d2",
			canonicalMediaSentinelKey: canonicalMediaStamp{},
		}}}}
		fpMA := computeTurnRequestFingerprintPrecomputed("gemini-4-carbon", "medium", "/tmp", nil, mMediaA, "")
		fpMB := computeTurnRequestFingerprintPrecomputed("gemini-4-carbon", "medium", "/tmp", nil, mMediaB, "")
		fpMC := computeTurnRequestFingerprintPrecomputed("gemini-4-carbon", "medium", "/tmp", nil, mMediaC, "")
		if fpMA != fpMB || fpMA == fpMC {
			t.Fatalf("expected O(1) media_relay fingerprint keyed on digest: A=%s B=%s C=%s", fpMA, fpMB, fpMC)
		}

		mImgA := []map[string]any{{"role": "user", "content": []any{map[string]any{
			"type": "image", "mimeType": "image/png", "data": "AAAA", "decodedBytes": 64, "digest": "img-d1",
			canonicalImageSentinelKey: canonicalImageStamp{},
		}}}}
		mImgB := []map[string]any{{"role": "user", "content": []any{map[string]any{
			"type": "image", "mimeType": "image/png", "data": strings.Repeat("Z", 2048), "decodedBytes": 64, "digest": "img-d1",
			canonicalImageSentinelKey: canonicalImageStamp{},
		}}}}
		mImgC := []map[string]any{{"role": "user", "content": []any{map[string]any{
			"type": "image", "mimeType": "image/png", "data": "AAAA", "decodedBytes": 64, "digest": "img-d2",
			canonicalImageSentinelKey: canonicalImageStamp{},
		}}}}
		fpIA := computeTurnRequestFingerprintPrecomputed("gemini-4-carbon", "medium", "/tmp", nil, mImgA, "")
		fpIB := computeTurnRequestFingerprintPrecomputed("gemini-4-carbon", "medium", "/tmp", nil, mImgB, "")
		fpIC := computeTurnRequestFingerprintPrecomputed("gemini-4-carbon", "medium", "/tmp", nil, mImgC, "")
		if fpIA != fpIB || fpIA == fpIC {
			t.Fatalf("expected O(1) canonical image fingerprint keyed on digest: A=%s B=%s C=%s", fpIA, fpIB, fpIC)
		}

		// Also verify promptBlocksContainImage / promptBlocksContainNativeMedia.
		if !promptBlocksContainImage([]map[string]any{{"type": "audio", "mimeType": "audio/wav", "data": wavB64}}) {
			t.Fatalf("expected promptBlocksContainImage=true for audio block")
		}
		if !promptBlocksContainImage([]map[string]any{{"type": "resource", "resource": map[string]any{"uri": "file:///a.pdf", "blob": pdfB64}}}) {
			t.Fatalf("expected promptBlocksContainImage=true for resource block with blob")
		}
		if promptBlocksContainImage([]map[string]any{{"type": "resource", "resource": map[string]any{"uri": "context://host/history.txt", "text": "hello"}}}) {
			t.Fatalf("expected promptBlocksContainImage=false for text-only resource block")
		}
	})

	// 5d. recordAcpLine truncates data & resource.blob >200 bytes;
	// sendRawJSON McpTrace bounds bytes <=2048 valid UTF-8 before redactSecretsInString.
	t.Run("recordAcpLine_and_sendRawJSON_McpTrace_truncation", func(t *testing.T) {
		_, recDir, gwLog := setupNativeMultimodalTestEnv(t, true, false, true)

		bigB64 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("A"), 600))
		recordAcpLine("out", []byte(`{"jsonrpc":"2.0","method":"session/prompt","params":{"prompt":[{"type":"audio","mimeType":"audio/wav","data":"`+bigB64+`"},{"type":"resource","resource":{"uri":"file:///attachment-1-a.pdf","mimeType":"application/pdf","blob":"`+bigB64+`"}}]}}`))
		recRaw, err := os.ReadFile(filepath.Join(recDir, "acp-traffic.ndjson"))
		if err != nil {
			t.Fatalf("read acp-traffic.ndjson: %v", err)
		}
		if strings.Contains(string(recRaw), bigB64) {
			t.Fatalf("expected recordAcpLine to truncate audio.data and resource.blob >200 bytes")
		}
		if strings.Count(string(recRaw), "...[truncated]") < 2 {
			t.Fatalf("expected truncated marker for both data and resource.blob in acp-traffic.ndjson, got: %s", string(recRaw))
		}

		// Test sendRawJSON McpTrace byte bounding before redactSecretsInString, with multi-byte UTF-8 straddling byte 2048.
		origTrace := McpTrace
		McpTrace = true
		t.Cleanup(func() { McpTrace = origTrace })

		var sink bytes.Buffer
		eng := &SharedAcpEngine{stdin: bufio.NewWriter(&sink)}
		earlySecret := "agy-ck-v260earlysecret1234567890"
		tailMarker := "TAIL_AFTER_2048_SHOULD_NOT_APPEAR"
		// Put earlySecret near start, then pad with multi-byte UTF-8 runes crossing byte 2048, then tailMarker.
		payloadText := earlySecret + " " + strings.Repeat("中", 900) + " " + tailMarker
		if err := eng.sendRawJSON(map[string]any{
			"jsonrpc": "2.0",
			"method":  "session/prompt",
			"params":  map[string]any{"prompt": []any{map[string]any{"type": "text", "text": payloadText}}},
		}); err != nil {
			t.Fatalf("sendRawJSON failed: %v", err)
		}
		FlushLogs()
		logData, err := os.ReadFile(gwLog)
		if err != nil {
			t.Fatalf("read gateway log: %v", err)
		}
		var acpOutLine string
		for _, line := range strings.Split(string(logData), "\n") {
			if strings.Contains(line, "[ACP_OUT]") {
				acpOutLine = line
			}
		}
		if acpOutLine == "" {
			t.Fatalf("expected [ACP_OUT] log line when McpTrace=true")
		}
		if !utf8.ValidString(acpOutLine) {
			t.Fatalf("expected valid UTF-8 in [ACP_OUT] trace line")
		}
		if strings.Contains(acpOutLine, earlySecret) {
			t.Fatalf("expected early secret redacted in [ACP_OUT] trace line: %s", acpOutLine)
		}
		if strings.Contains(acpOutLine, tailMarker) {
			t.Fatalf("expected payload beyond 2048 bytes excluded from [ACP_OUT] trace line: %s", acpOutLine)
		}
	})
}

// ---------------------------------------------------------------------------
// 6. Fallback Matrix, Error Classification (-32602 / 413), & PID=1 Limiter Bypass
// ---------------------------------------------------------------------------

func TestV260_FallbackMatrix_ErrorClassification_And_PID1LimiterBypass(t *testing.T) {
	wavB64 := base64.StdEncoding.EncodeToString(validFakeWAVBytes())
	scannedPDFB64 := base64.StdEncoding.EncodeToString(validFakeScannedPDFBytes())

	// 6a. agy < 1.5.27 (FAKE_ACP_NATIVE_MULTIMODAL=0) + AGY_MEDIA_RELAY=1 -> ws-media fallback;
	// >maxMediaFiles -> 400; >maxMediaBytes -> 413 with "code":"request_too_large" (non-streaming + streaming).
	t.Run("older_binary_ws_media_fallback_and_caps_with_413_code", func(t *testing.T) {
		gs, _, _ := setupNativeMultimodalTestEnv(t, true, true, false)
		t.Setenv("AGY_MEDIA_RELAY_MAX_FILES", "2")
		t.Setenv("AGY_MEDIA_RELAY_MAX_BYTES", "2048")
		initConfig()
		h := gs.GatewayOnlyHandler()

		// 1 small scanned PDF -> ws-media fallback 200 (MEDIA_OK).
		recOK := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model": "gemini-4-carbon",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "document", "title": "s1.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
				},
			}},
		})
		if recOK.Code != http.StatusOK || !strings.Contains(recOK.Body.String(), "MEDIA_OK") {
			t.Fatalf("expected ws-media fallback 200 MEDIA_OK, got %d: %s", recOK.Code, recOK.Body.String())
		}

		// 3 PDFs (> maxMediaFiles=2) -> 400.
		recMany := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model": "gemini-4-carbon",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "document", "title": "a.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
					map[string]any{"type": "document", "title": "b.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
					map[string]any{"type": "document", "title": "c.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
				},
			}},
		})
		if recMany.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for >maxMediaFiles on ws-media fallback, got %d: %s", recMany.Code, recMany.Body.String())
		}

		// 4 KiB PDF (> maxMediaBytes=2048) passes Stage 1 native cap (20 MiB), then fails Stage 2 fallback with 413 + code:"request_too_large".
		pdf4KB := base64.StdEncoding.EncodeToString(buildSizedValidPDFBytes(4096))
		for _, stream := range []bool{false, true} {
			rec413 := postGatewayJSON(h, "/v1/messages", map[string]any{
				"model":  "gemini-4-carbon",
				"stream": stream,
				"messages": []any{map[string]any{
					"role": "user",
					"content": []any{
						map[string]any{"type": "document", "title": "big4k.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": pdf4KB}},
					},
				}},
			})
			if rec413.Code != http.StatusRequestEntityTooLarge || !strings.Contains(rec413.Body.String(), `"code":"request_too_large"`) {
				t.Fatalf("messages stream=%v expected 413 with code=request_too_large, got %d: %s", stream, rec413.Code, rec413.Body.String())
			}
		}

		// Streaming /v1/chat/completions and /v1/responses also emit code:"request_too_large" on 413.
		recChat413 := postGatewayJSON(h, "/v1/chat/completions", map[string]any{
			"model":  "gemini-4-carbon",
			"stream": true,
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "file", "file": map[string]any{"filename": "big4k.pdf", "file_data": "data:application/pdf;base64," + pdf4KB}},
				},
			}},
		})
		if recChat413.Code != http.StatusRequestEntityTooLarge || !strings.Contains(recChat413.Body.String(), `"code":"request_too_large"`) {
			t.Fatalf("chat completions stream expected 413 with code=request_too_large, got %d: %s", recChat413.Code, recChat413.Body.String())
		}

		recResp413 := postGatewayJSON(h, "/v1/responses", map[string]any{
			"model":  "gemini-4-carbon",
			"stream": true,
			"input": []any{map[string]any{
				"type": "message", "role": "user",
				"content": []any{
					map[string]any{"type": "input_file", "filename": "big4k.pdf", "file_data": "data:application/pdf;base64," + pdf4KB},
				},
			}},
		})
		if recResp413.Code != http.StatusRequestEntityTooLarge || !strings.Contains(recResp413.Body.String(), `"code":"request_too_large"`) {
			t.Fatalf("responses stream expected 413 with code=request_too_large, got %d: %s", recResp413.Code, recResp413.Body.String())
		}
	})

	// 6b. agy < 1.5.27 + hasTools + text PDF -> ExtractPDFText fallback mutating messages BEFORE firstUserFp/cwd;
	// scanned PDF / audio -> 400.
	t.Run("older_binary_with_tools_pdf_text_fallback_recomputes_cwd_and_fp", func(t *testing.T) {
		gs, _, _ := setupNativeMultimodalTestEnv(t, true, true, false)
		h := gs.GatewayOnlyHandler()
		pdfCwd := t.TempDir()
		textPDFWithCwdB64 := base64.StdEncoding.EncodeToString(buildPlainTextPDFBytes([]string{
			"Working directory: " + pdfCwd,
			"Project specification document with enough readable text for pure-Go extraction.",
		}))
		tools := []any{
			map[string]any{"name": "read_doc", "description": "read", "input_schema": map[string]any{"type": "object", "properties": map[string]any{}}},
		}

		u1 := map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "document", "title": "spec.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": textPDFWithCwdB64}},
			},
		}
		recPDF := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model":    "gemini-4-carbon",
			"tools":    tools,
			"messages": []any{u1},
		})
		if recPDF.Code != http.StatusOK {
			t.Fatalf("expected text PDF fallback 200 on older binary + tools, got %d: %s", recPDF.Code, recPDF.Body.String())
		}
		var foundCwd string
		gs.mu.Lock()
		for _, s := range gs.sessions {
			s.mu.Lock()
			foundCwd = s.Cwd
			s.mu.Unlock()
		}
		gs.mu.Unlock()
		if foundCwd != pdfCwd {
			t.Fatalf("expected session Cwd recomputed from extracted PDF text (%q), got %q", pdfCwd, foundCwd)
		}

		// Scanned PDF with tools on older binary -> 400.
		recScan := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model": "gemini-4-carbon",
			"tools": tools,
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "document", "title": "scan.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
				},
			}},
		})
		if recScan.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for scanned PDF on older binary + tools, got %d: %s", recScan.Code, recScan.Body.String())
		}

		// Audio with tools on older binary -> 400.
		recAud := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model": "gemini-4-carbon",
			"tools": tools,
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "audio", "source": map[string]any{"type": "base64", "media_type": "audio/wav", "data": wavB64}},
				},
			}},
		})
		if recAud.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for audio on older binary + tools, got %d: %s", recAud.Code, recAud.Body.String())
		}
	})

	// 6c. AGY_NATIVE_ACP_MULTIMODAL=0 kill-switch: falls back to ws-media (without booting main engine)
	// or ExtractPDFText when ws-media is disabled.
	t.Run("kill_switch_zero_ws_media_without_booting_main_engine_and_extract_fallback", func(t *testing.T) {
		gs, _, _ := setupNativeMultimodalTestEnv(t, false, true, true)
		h := gs.GatewayOnlyHandler()
		rec := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model": "gemini-4-carbon",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "document", "title": "scan.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
				},
			}},
		})
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "MEDIA_OK") {
			t.Fatalf("expected ws-media fallback 200 MEDIA_OK, got %d: %s", rec.Code, rec.Body.String())
		}
		if GlobalEngine.IsAlive() {
			t.Fatalf("AGY_NATIVE_ACP_MULTIMODAL=0 must NOT boot main GlobalEngine when falling back to ws-media")
		}

		// With AGY_NATIVE_ACP_MULTIMODAL=0 and AGY_MEDIA_RELAY=0, text PDF uses ExtractPDFText (no native resource.blob).
		gs2, _, _ := setupNativeMultimodalTestEnv(t, false, false, true)
		h2 := gs2.GatewayOnlyHandler()
		textPDFB64 := base64.StdEncoding.EncodeToString(buildPlainTextPDFBytes([]string{
			"Kill switch ExtractPDFText fallback verification line.",
		}))
		recExtract := postGatewayJSON(h2, "/v1/messages", map[string]any{
			"model": "gemini-4-carbon",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "text", "text": "Read [ECHO_NATIVE_MEDIA]"},
					map[string]any{"type": "document", "title": "doc.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": textPDFB64}},
				},
			}},
		})
		if recExtract.Code != http.StatusOK || strings.Contains(recExtract.Body.String(), "NATIVE_RESOURCE:") || !strings.Contains(recExtract.Body.String(), "native_media=0") {
			t.Fatalf("expected ExtractPDFText fallback without native blob when kill-switch=0 and relay=0, got %d: %s", recExtract.Code, recExtract.Body.String())
		}
	})

	// 6d. 20-25 MiB edge file with AGY_MEDIA_RELAY_MAX_BYTES=25MiB -> falls back to ws-media even when native MM is active.
	t.Run("edge_21MiB_file_with_25MiB_relay_cap_falls_back_to_ws_media", func(t *testing.T) {
		gs, _, _ := setupNativeMultimodalTestEnv(t, true, true, true)
		t.Setenv("AGY_MEDIA_RELAY_MAX_BYTES", strconv.Itoa(25*1024*1024))
		initConfig()
		h := gs.GatewayOnlyHandler()

		pdf21B64 := base64.StdEncoding.EncodeToString(buildSizedValidPDFBytes(21 * 1024 * 1024))
		rec := postGatewayJSON(h, "/v1/messages", map[string]any{
			"model": "gemini-4-carbon",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "document", "title": "edge21.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": pdf21B64}},
				},
			}},
		})
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "MEDIA_OK") {
			t.Fatalf("expected 21MiB file (>20MiB native single limit, <=25MiB relay limit) to fall back to ws-media 200 MEDIA_OK, got %d: %s", rec.Code, rec.Body.String())
		}
		if GlobalEngine.IsAlive() {
			t.Fatalf("expected 21MiB ws-media fallback not to boot primary GlobalEngine")
		}
	})

	// 6e. Upstream *acpRPCError -32602 -> HTTP 400 (and 413 on size-limit message), NOT 500.
	t.Run("upstream_rpc_32602_error_classification_400_and_413", func(t *testing.T) {
		rpc400 := &acpRPCError{Raw: `{"code":-32602,"message":"Invalid params: unsupported audio codec"}`}
		sc, et, retry, _ := classifyUpstreamError(rpc400)
		if sc != http.StatusBadRequest || et != "invalid_request_error" || retry {
			t.Fatalf("expected -32602 -> 400 invalid_request_error, got %d %s retry=%v", sc, et, retry)
		}
		if !isUpstreamInvalidArgumentErr(rpc400) {
			t.Fatalf("expected isUpstreamInvalidArgumentErr(-32602)=true")
		}
		gsc, gretry, _ := classifyGeminiUpstreamError(rpc400)
		if gsc != http.StatusBadRequest || gretry {
			t.Fatalf("expected Gemini -32602 -> 400, got %d retry=%v", gsc, gretry)
		}

		rpc413 := &acpRPCError{Raw: `{"code":-32602,"message":"Invalid params: media payload too large exceeds size limit"}`}
		sc413, et413, _, _ := classifyUpstreamError(rpc413)
		if sc413 != http.StatusRequestEntityTooLarge || et413 != "invalid_request_error" {
			t.Fatalf("expected large -32602 -> 413 invalid_request_error, got %d %s", sc413, et413)
		}

		gs, _, _ := setupNativeMultimodalTestEnv(t, true, false, true)
		h := gs.GatewayOnlyHandler()

		for _, stream := range []bool{false, true} {
			rec413 := postGatewayJSON(h, "/v1/messages", map[string]any{
				"model":    "gemini-4-carbon",
				"stream":   stream,
				"messages": []any{map[string]any{"role": "user", "content": "[FAKE_RPC_32602_LARGE]"}},
			})
			if rec413.Code != http.StatusRequestEntityTooLarge || !strings.Contains(rec413.Body.String(), `"code":"request_too_large"`) {
				t.Fatalf("stream=%v expected 413 with code=request_too_large, got %d: %s", stream, rec413.Code, rec413.Body.String())
			}

			rec400 := postGatewayJSON(h, "/v1/messages", map[string]any{
				"model":    "gemini-4-carbon",
				"stream":   stream,
				"messages": []any{map[string]any{"role": "user", "content": "[FAKE_RPC_32602]"}},
			})
			if rec400.Code != http.StatusBadRequest {
				t.Fatalf("stream=%v expected 400 for upstream -32602, got %d: %s", stream, rec400.Code, rec400.Body.String())
			}
		}

		recV1b400 := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:generateContent", map[string]any{
			"contents": []any{map[string]any{"role": "user", "parts": []any{map[string]any{"text": "[FAKE_RPC_32602]"}}}},
		})
		if recV1b400.Code != http.StatusBadRequest {
			t.Fatalf("v1beta expected 400 for upstream -32602, got %d: %s", recV1b400.Code, recV1b400.Body.String())
		}
		recV1b413 := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:generateContent", map[string]any{
			"contents": []any{map[string]any{"role": "user", "parts": []any{map[string]any{"text": "[FAKE_RPC_32602_LARGE]"}}}},
		})
		if recV1b413.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("v1beta expected 413 for upstream -32602 large, got %d: %s", recV1b413.Code, recV1b413.Body.String())
		}

		// Verify binaryInfo, QuotaLitePayload, childSlotHeaderWriter, and staticSkipProxyHeaders.
		if info := GlobalEngine.binaryInfo(); info["nativeMultimodal"] != true {
			t.Fatalf("expected binaryInfo nativeMultimodal=true on live native engine, got %#v", info)
		}
		ql := BuildQuotaLitePayload(false)
		if ql.NativeMultimodal == nil || !*ql.NativeMultimodal || ql.RunningBin == "" {
			t.Fatalf("expected QuotaLitePayload nativeMultimodal=true & runningBin set, got %+v", ql)
		}
		rr := httptest.NewRecorder()
		cw := &childSlotHeaderWriter{ResponseWriter: rr, gs: gs, reqCtx: context.Background()}
		cw.WriteHeader(http.StatusOK)
		if got := rr.Header().Get(internalNativeMultimodalHeader); got != "1" {
			t.Fatalf("expected child header %s=1, got %q", internalNativeMultimodalHeader, got)
		}
		if !staticSkipProxyHeaders[http.CanonicalHeaderKey(internalNativeMultimodalHeader)] {
			t.Fatalf("expected %s registered in staticSkipProxyHeaders", internalNativeMultimodalHeader)
		}
	})

	// 6f. PID=1 mediaRelayLimiter bypass when observed native multimodal confirmed
	// + child header observation/stripping + auto-invalidation on binary path change.
	t.Run("pid1_mediaRelayLimiter_bypass_observation_and_binary_change_invalidation", func(t *testing.T) {
		_, _, _ = setupNativeMultimodalTestEnv(t, true, true, true)
		t.Setenv("AGY_MEDIA_RELAY_MAX_CONCURRENCY", "1")
		initConfig()
		resetObservedNativeMultimodalForTest()

		var childHits atomic.Int32
		childSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			childHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(internalNativeMultimodalHeader, "1")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"text","text":"ok"}]}`))
		}))
		defer childSrv.Close()

		u, err := url.Parse(childSrv.URL)
		if err != nil {
			t.Fatal(err)
		}
		childPort, err := strconv.Atoi(u.Port())
		if err != nil {
			t.Fatal(err)
		}

		am := NewAccountManager()
		am.baseDataDir = t.TempDir()
		am.accounts = []AccountProfile{
			{ID: "primary", Label: "Primary", Primary: true, Enabled: false, SchedState: SchedStateDisabled},
			{ID: "child-1", Label: "Child 1", Primary: false, Enabled: true, Priority: 10, AllowedModels: []string{"gemini-4-carbon"}},
		}
		am.enabledAccountCount.Store(1)
		am.routing = AccountPoolConfig{Strategy: RouteStrategyFillFirst}.Normalized()
		if err := writeTestDummyOAuth(am, "child-1"); err != nil {
			t.Fatal(err)
		}
		proc := &accountWorkerProc{
			id:        "child-1",
			gwPort:    childPort,
			dashPort:  childPort,
			transport: &http.Transport{},
			done:      make(chan struct{}),
			readyCh:   make(chan struct{}),
			healthyAt: time.Now(),
		}
		proc.finishReady(nil)
		am.workers["child-1"] = proc

		pdfReqBytes, _ := json.Marshal(map[string]any{
			"model": "gemini-4-carbon",
			"messages": []any{map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "document", "title": "s.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
				},
			}},
		})

		sendPDFViaAM := func(timeout time.Duration) *httptest.ResponseRecorder {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(pdfReqBytes)).WithContext(ctx)
			req.Header.Set("Content-Type", "application/json")
			rr := httptest.NewRecorder()
			_, _, finish, handled := am.TryRouteAPIRequestWithFinish(rr, req)
			finish()
			if !handled {
				t.Fatalf("expected TryRouteAPIRequestWithFinish to handle request")
			}
			return rr
		}

		// Step 1: Hold the single global media relay slot while observedNativeMM is NOT yet confirmed -> 503 media_relay_busy.
		rel, err := acquireGlobalMediaRelaySlot(context.Background())
		if err != nil {
			t.Fatalf("acquireGlobalMediaRelaySlot failed: %v", err)
		}
		rrBusy := sendPDFViaAM(120 * time.Millisecond)
		if rrBusy.Code != http.StatusServiceUnavailable || !strings.Contains(rrBusy.Body.String(), "media_relay_busy") {
			rel()
			t.Fatalf("expected 503 media_relay_busy before native MM is confirmed, got %d: %s", rrBusy.Code, rrBusy.Body.String())
		}
		rel()

		// Step 2: With slot free, send 1 request -> child stamps X-Agy-Internal-Native-MM: 1 -> observed & stripped.
		rrLearn := sendPDFViaAM(2 * time.Second)
		if rrLearn.Code != http.StatusOK {
			t.Fatalf("expected 200 on learning turn, got %d: %s", rrLearn.Code, rrLearn.Body.String())
		}
		if rrLearn.Header().Get(internalNativeMultimodalHeader) != "" {
			t.Fatalf("expected %s stripped from external client response, got %q", internalNativeMultimodalHeader, rrLearn.Header().Get(internalNativeMultimodalHeader))
		}
		if !isObservedNativeMultimodalConfirmed() {
			t.Fatalf("expected PID=1 to confirm observedNativeMM after child returned %s=1", internalNativeMultimodalHeader)
		}

		// Step 3: Hold the single global media relay slot again -> now observedNativeMM is confirmed,
		// so PID=1 BYPASSES mediaRelayLimiter and succeeds immediately with 200!
		rel2, err := acquireGlobalMediaRelaySlot(context.Background())
		if err != nil {
			t.Fatalf("second acquireGlobalMediaRelaySlot failed: %v", err)
		}
		defer rel2()

		rrBypass := sendPDFViaAM(2 * time.Second)
		if rrBypass.Code != http.StatusOK {
			t.Fatalf("expected PID=1 to bypass mediaRelayLimiter once native MM confirmed, got %d: %s", rrBypass.Code, rrBypass.Body.String())
		}

		// Step 4: Change PatchedAgyBin to a new binary path -> observedNativeMM auto-invalidates -> limiter enforced again (503).
		origBin := PatchedAgyBin
		PatchedAgyBin = filepath.Join(t.TempDir(), "upgraded-agy-bin")
		t.Cleanup(func() { PatchedAgyBin = origBin })

		if isObservedNativeMultimodalConfirmed() {
			t.Fatalf("expected observedNativeMM to auto-invalidate when PatchedAgyBin changes")
		}
		rrAfterChange := sendPDFViaAM(120 * time.Millisecond)
		if rrAfterChange.Code != http.StatusServiceUnavailable || !strings.Contains(rrAfterChange.Body.String(), "media_relay_busy") {
			t.Fatalf("expected mediaRelayLimiter re-engaged (503 media_relay_busy) after binary path change, got %d: %s", rrAfterChange.Code, rrAfterChange.Body.String())
		}
		if childHits.Load() != 2 {
			t.Fatalf("expected exactly 2 child backend hits (learn + bypass), got %d", childHits.Load())
		}
	})
}

func TestV260_PostBootGuardRejectsNativeMediaOnLegacyEngine(t *testing.T) {
	stubEng := &stubLegacyCapEngine{}
	s := NewAcpProjectSession("conv-legacy-guard", "/tmp", "sys")
	s.Engine = stubEng
	s.SessionID = "00000000-0000-4000-8000-000000000099"
	s.ModelID = "gemini-4-carbon"
	s.ThoughtLevel = "medium"

	wavB64 := base64.StdEncoding.EncodeToString(validFakeWAVBytes())
	msgs := []map[string]any{
		{
			"role": "user",
			"content": []any{
				map[string]any{"type": "text", "text": "listen"},
				map[string]any{
					"type":                    "media_relay",
					"mimeType":                "audio/wav",
					"filename":                "clip.wav",
					"data":                    wavB64,
					"decodedBytes":            len(validFakeWAVBytes()),
					"digest":                  "sha256:test",
					canonicalMediaSentinelKey: canonicalMediaStamp{},
				},
			},
		},
	}
	sel := ResolveRequestedModel("gemini-4-carbon", nil)
	_, err := s.RunTurn(context.Background(), msgs, nil, "medium", nil, &sel)
	if err == nil {
		t.Fatalf("expected RunTurn post-boot guard error on legacy engine")
	}
	var mmErr *MultimodalValidationError
	if !errors.As(err, &mmErr) || mmErr.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 MultimodalValidationError from post-boot guard, got %T: %v", err, err)
	}
}

type stubLegacyCapEngine struct{}

func (e *stubLegacyCapEngine) EnsureStarted() error { return nil }
func (e *stubLegacyCapEngine) StopEngine()          {}
func (e *stubLegacyCapEngine) IsAlive() bool        { return true }
func (e *stubLegacyCapEngine) IsBooting() bool      { return false }
func (e *stubLegacyCapEngine) CurrentGen() uint64   { return 1 }
func (e *stubLegacyCapEngine) Capabilities() acp.Capabilities {
	return acp.Capabilities{Resume: true, Load: true, McpHTTP: true, PromptImage: true, PromptAudio: false, EmbeddedContext: false}
}
func (e *stubLegacyCapEngine) RPC(method string, _ any, _ time.Duration) (json.RawMessage, error) {
	return json.RawMessage(`{}`), nil
}
func (e *stubLegacyCapEngine) RegisterListener(string, acp.SessionListener) {}
func (e *stubLegacyCapEngine) UnregisterSession(string)                     {}
func (e *stubLegacyCapEngine) CloseSession(string) error                    { return nil }
func (e *stubLegacyCapEngine) CancelSession(string)                         {}
func (e *stubLegacyCapEngine) EnqueueControlReply(map[string]any)           {}
func (e *stubLegacyCapEngine) BinaryInfo() map[string]any                   { return map[string]any{"alive": true} }

func buildSizedValidPNGBytes(totalBytes int) []byte {
	base, err := base64.StdEncoding.DecodeString(validTestPNGBase64())
	if err != nil {
		panic(err)
	}
	if totalBytes <= len(base) {
		return base
	}
	buf := make([]byte, totalBytes)
	copy(buf, base)
	return buf
}

func buildSizedValidWAVBytes(totalBytes int) []byte {
	base := validFakeWAVBytes()
	if totalBytes <= len(base) {
		return base
	}
	buf := make([]byte, totalBytes)
	copy(buf, base)
	return buf
}

func buildSizedValidTextPDFBytes(totalBytes int) []byte {
	base := buildPlainTextPDFBytes([]string{
		"Readable invoice summary document with plenty of extracted text runes for validation.",
	})
	eof := []byte("%%EOF\n")
	if totalBytes <= len(base)+16 || !bytes.HasSuffix(base, eof) {
		return base
	}
	prefix := base[:len(base)-len(eof)]
	padLen := totalBytes - len(prefix) - len(eof) - 3
	if padLen < 1 {
		return base
	}
	buf := make([]byte, 0, totalBytes)
	buf = append(buf, prefix...)
	buf = append(buf, '%', ' ')
	pad := bytes.Repeat([]byte{'P'}, padLen)
	buf = append(buf, pad...)
	buf = append(buf, '\n')
	buf = append(buf, eof...)
	return buf
}

// ---------------------------------------------------------------------------
// 7. Mixed inline-image + media_relay > 30 MiB returns HTTP 413 (never 400 or PDF text downgrade)
// ---------------------------------------------------------------------------

func TestV260_MixedInlineImageAndMediaOver30MiBReturns413(t *testing.T) {
	png8MiB := base64.StdEncoding.EncodeToString(buildSizedValidPNGBytes(8 * 1024 * 1024))
	wav15MiB := base64.StdEncoding.EncodeToString(buildSizedValidWAVBytes(15 * 1024 * 1024))
	pdf15MiB := base64.StdEncoding.EncodeToString(buildSizedValidTextPDFBytes(15 * 1024 * 1024))

	assert413RequestTooLarge := func(t *testing.T, rec *httptest.ResponseRecorder, label string) {
		t.Helper()
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("%s: expected HTTP 413, got %d: %s", label, rec.Code, rec.Body.String())
		}
		var errResp struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("%s: invalid error JSON: %v (%s)", label, err, rec.Body.String())
		}
		if errResp.Error.Code != "request_too_large" {
			t.Fatalf("%s: expected error.code=request_too_large, got %q (body=%s)", label, errResp.Error.Code, rec.Body.String())
		}
	}

	postRawJSON := func(h http.Handler, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/v1/messages", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	wavBody := []byte(`{"model":"gemini-4-carbon","messages":[{"role":"user","content":[` +
		`{"type":"text","text":"analyze images and audio"},` +
		`{"type":"image","source":{"type":"base64","media_type":"image/png","data":"` + png8MiB + `"}},` +
		`{"type":"image","source":{"type":"base64","media_type":"image/png","data":"` + png8MiB + `"}},` +
		`{"type":"input_audio","input_audio":{"format":"wav","data":"` + wav15MiB + `"}}` +
		`]}]}`)
	pdfBody := []byte(`{"model":"gemini-4-carbon","messages":[{"role":"user","content":[` +
		`{"type":"text","text":"analyze images and pdf"},` +
		`{"type":"image","source":{"type":"base64","media_type":"image/png","data":"` + png8MiB + `"}},` +
		`{"type":"image","source":{"type":"base64","media_type":"image/png","data":"` + png8MiB + `"}},` +
		`{"type":"document","title":"invoice.pdf","source":{"type":"base64","media_type":"application/pdf","data":"` + pdf15MiB + `"}}` +
		`]}]}`)

	for _, mediaRelay := range []bool{false, true} {
		name := "media_relay_off"
		if mediaRelay {
			name = "media_relay_on"
		}
		t.Run(name, func(t *testing.T) {
			gs, _, _ := setupNativeMultimodalTestEnv(t, true, mediaRelay, true)
			h := gs.GatewayOnlyHandler()

			// Two 8 MiB PNGs (16 MiB) + one 15 MiB WAV = 31 MiB > 30 MiB -> HTTP 413 request_too_large.
			recWav := postRawJSON(h, wavBody)
			assert413RequestTooLarge(t, recWav, "two_8MiB_png_plus_15MiB_wav")

			// Two 8 MiB PNGs (16 MiB) + one 15 MiB text PDF = 31 MiB > 30 MiB -> HTTP 413 (NEVER silent PDF text downgrade).
			recPDF := postRawJSON(h, pdfBody)
			assert413RequestTooLarge(t, recPDF, "two_8MiB_png_plus_15MiB_text_pdf")
		})
	}

	// Single >20 MiB attachment when ws-media fallback is unavailable (mediaRelay=false or hasTools=true) returns 413 directly.
	t.Run("single_over_20MiB_without_ws_media_returns_413", func(t *testing.T) {
		gs, _, _ := setupNativeMultimodalTestEnv(t, true, false, true)
		pdf21MiB := base64.StdEncoding.EncodeToString(buildSizedValidTextPDFBytes(21 * 1024 * 1024))
		msgs := []map[string]any{
			{
				"role": "user",
				"content": []any{
					map[string]any{"type": "text", "text": "read huge pdf"},
					map[string]any{
						"type":                    "media_relay",
						"mimeType":                "application/pdf",
						"filename":                "huge.pdf",
						"data":                    pdf21MiB,
						"decodedBytes":            21 * 1024 * 1024,
						"digest":                  "sha256:huge21",
						canonicalMediaSentinelKey: canonicalMediaStamp{},
					},
				},
			},
		}
		_, err := gs.HandleMessagesRequest(httptest.NewRequest(http.MethodPost, "/v1/messages", nil), map[string]any{"model": "gemini-4-carbon"}, msgs, nil)
		var mmErr *MultimodalValidationError
		if !errors.As(err, &mmErr) || mmErr.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("expected 413 MultimodalValidationError for >20MiB without ws-media, got %T: %v", err, err)
		}
	})
}

// ---------------------------------------------------------------------------
// 8. Safe synchronized binary-switch drain in HandleMessagesRequest
// ---------------------------------------------------------------------------

func TestV260_SafeSynchronizedBinarySwitchDrain(t *testing.T) {
	gs, _, _ := setupNativeMultimodalTestEnv(t, true, false, true)
	tmpBinDir := t.TempDir()
	binV1 := filepath.Join(tmpBinDir, "agy-v1")
	binV2 := filepath.Join(tmpBinDir, "agy-v2")
	activeLink := filepath.Join(tmpBinDir, "agy-active")

	rawBin, err := os.ReadFile(fakeAcpBin)
	if err != nil {
		t.Fatalf("read fakeAcpBin: %v", err)
	}
	if err := os.WriteFile(binV1, rawBin, 0755); err != nil {
		t.Fatalf("write binV1: %v", err)
	}
	if err := os.WriteFile(binV2, rawBin, 0755); err != nil {
		t.Fatalf("write binV2: %v", err)
	}
	if err := os.Symlink(binV1, activeLink); err != nil {
		t.Fatalf("symlink v1: %v", err)
	}

	t.Setenv("AGY_ACP_BIN", activeLink)
	GlobalEngine.StopEngine()
	resetObservedNativeMultimodalForTest()
	initConfig()

	// Turn 1: establish a live warm idle session on binV1.
	h := gs.GatewayOnlyHandler()
	rec1 := postGatewayJSON(h, "/v1/messages", map[string]any{
		"model": "gemini-4-carbon",
		"messages": []any{
			map[string]any{"role": "user", "content": "hello warm session on v1"},
		},
	})
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1 on v1 failed (%d): %s", rec1.Code, rec1.Body.String())
	}

	gs.mu.RLock()
	var warmSess *AcpProjectSession
	for _, s := range gs.sessions {
		s.mu.Lock()
		sid := s.SessionID
		s.mu.Unlock()
		if sid != "" {
			warmSess = s
			break
		}
	}
	gs.mu.RUnlock()
	if warmSess == nil {
		t.Fatalf("expected live warm session after turn 1")
	}
	warmSess.mu.Lock()
	origSID := warmSess.SessionID
	warmSess.mu.Unlock()
	if origSID == "" {
		t.Fatalf("expected non-empty SessionID on warm session")
	}

	// Atomically switch symlink to binV2.
	tmpLink := activeLink + ".next"
	if err := os.Symlink(binV2, tmpLink); err != nil {
		t.Fatalf("symlink v2: %v", err)
	}
	if err := os.Rename(tmpLink, activeLink); err != nil {
		t.Fatalf("rename symlink to v2: %v", err)
	}
	if !acpBinarySwitchPendingOn(GlobalEngine) {
		t.Fatalf("expected acpBinarySwitchPendingOn to be true after switching symlink to binV2")
	}

	// While a session is busy/prompting, binary-switch drain must NOT stop the engine.
	warmSess.mu.Lock()
	warmSess.IsBusy = true
	warmSess.PromptInFlight = true
	warmSess.mu.Unlock()
	stoppedWhileBusy := gs.tryDrainAndStopEngineForBinarySwitch(GlobalEngine)
	warmSess.mu.Lock()
	warmSess.IsBusy = false
	warmSess.PromptInFlight = false
	stillSID := warmSess.SessionID
	warmSess.mu.Unlock()
	if stoppedWhileBusy {
		t.Fatalf("expected binary-switch drain NOT to stop engine while session is busy/prompting")
	}
	if !GlobalEngine.IsAlive() {
		t.Fatalf("expected GlobalEngine to remain alive while session was busy")
	}
	if stillSID != origSID {
		t.Fatalf("expected busy session to keep SessionID=%q, got %q", origSID, stillSID)
	}

	// Once idle, a native multimodal request safely drains via prepareBinarySwitch (preserving HibernatedSessionID)
	// and boots binV2 cleanly.
	wavB64 := base64.StdEncoding.EncodeToString(validFakeWAVBytes())
	rec2 := postGatewayJSON(h, "/v1/messages", map[string]any{
		"model": "gemini-4-carbon",
		"messages": []any{
			map[string]any{
				"role": "user",
				"content": []any{
					map[string]any{"type": "text", "text": "trigger binary switch with audio"},
					map[string]any{"type": "input_audio", "input_audio": map[string]any{"format": "wav", "data": wavB64}},
				},
			},
		},
	})
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2 after binary switch failed (%d): %s", rec2.Code, rec2.Body.String())
	}

	warmSess.mu.Lock()
	hibSID := warmSess.HibernatedSessionID
	curSID := warmSess.SessionID
	warmSess.mu.Unlock()
	if curSID != "" {
		t.Fatalf("expected warm v1 session to be hibernated (SessionID empty), got %q", curSID)
	}
	if hibSID != origSID {
		t.Fatalf("expected warm v1 session to preserve HibernatedSessionID=%q via graceful hibernate, got %q", origSID, hibSID)
	}

	startedBin, _, alive := GlobalEngine.StartedBinaryAndHome()
	wantV2, _ := filepath.EvalSymlinks(binV2)
	if !alive || startedBin != wantV2 {
		t.Fatalf("expected GlobalEngine running on %q after safe switch, got alive=%v startedBin=%q", wantV2, alive, startedBin)
	}
}

// ---------------------------------------------------------------------------
// 9. Spontaneous child exit clears caps & capsReady gates uninitialized readers
// ---------------------------------------------------------------------------

func TestV260_SpontaneousExitClearsCapsAndTracksCapsReady(t *testing.T) {
	_, _, _ = setupNativeMultimodalTestEnv(t, true, false, true)
	if err := GlobalEngine.EnsureStarted(); err != nil {
		t.Fatalf("EnsureStarted failed: %v", err)
	}
	caps, ready := GlobalEngine.CapabilitiesReady()
	if !ready || !caps.SupportsNativeMultimodal() {
		t.Fatalf("expected ready=true and SupportsNativeMultimodal=true after EnsureStarted, got ready=%v caps=%+v", ready, caps)
	}

	GlobalEngine.mu.Lock()
	pid := 0
	exitDone := GlobalEngine.exitDone
	if GlobalEngine.cmd != nil && GlobalEngine.cmd.Process != nil {
		pid = GlobalEngine.cmd.Process.Pid
	}
	GlobalEngine.mu.Unlock()
	if pid <= 0 || exitDone == nil {
		t.Fatalf("expected live fakeacp PID and exitDone channel, got pid=%d exitDone=%v", pid, exitDone)
	}

	// Simulate spontaneous child crash via SIGKILL and wait for readStdoutLoop to finish completely.
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL fakeacp pid %d: %v", pid, err)
	}
	select {
	case <-exitDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for readStdoutLoop exitDone after SIGKILL")
	}
	if GlobalEngine.IsAlive() {
		t.Fatalf("expected GlobalEngine.IsAlive() == false after SIGKILL")
	}

	afterCaps, afterReady := GlobalEngine.CapabilitiesReady()
	if afterReady {
		t.Fatalf("expected CapabilitiesReady() ready=false after spontaneous exit, got true (caps=%+v)", afterCaps)
	}
	if afterCaps.SupportsNativeMultimodal() || GlobalEngine.Capabilities().SupportsNativeMultimodal() {
		t.Fatalf("expected Capabilities().SupportsNativeMultimodal() == false after spontaneous exit")
	}
	if bi := GlobalEngine.BinaryInfo(); bi["nativeMultimodal"] != false {
		t.Fatalf("expected BinaryInfo().nativeMultimodal == false after spontaneous exit, got %#v", bi["nativeMultimodal"])
	}
	if ql := BuildQuotaLitePayload(false); ql.NativeMultimodal != nil {
		t.Fatalf("expected BuildQuotaLitePayload().NativeMultimodal == nil after spontaneous exit, got %v", *ql.NativeMultimodal)
	}

	// Verify initialize-in-flight state (alive=true, capsReady=false) does NOT stamp false 0 or leak stale caps.
	curBin := currentResolvedAgyBin()
	GlobalEngine.mu.Lock()
	GlobalEngine.cmd = &exec.Cmd{Process: &os.Process{Pid: os.Getpid()}}
	GlobalEngine.startedBin = curBin
	GlobalEngine.capsMu.Lock()
	GlobalEngine.caps = acpCapabilities{}
	GlobalEngine.capsReady = false
	GlobalEngine.capsMu.Unlock()
	GlobalEngine.mu.Unlock()
	t.Cleanup(func() {
		GlobalEngine.mu.Lock()
		GlobalEngine.cmd = nil
		GlobalEngine.startedBin = ""
		GlobalEngine.capsMu.Lock()
		GlobalEngine.caps = acpCapabilities{}
		GlobalEngine.capsReady = false
		GlobalEngine.capsMu.Unlock()
		GlobalEngine.mu.Unlock()
	})

	rr := httptest.NewRecorder()
	cw := &childSlotHeaderWriter{ResponseWriter: rr}
	cw.stamp()
	if got := rr.Header().Get(internalNativeMultimodalHeader); got != "" {
		t.Fatalf("expected no %s header while initialize is in flight (capsReady=false), got %q", internalNativeMultimodalHeader, got)
	}
	if ql := BuildQuotaLitePayload(false); ql.NativeMultimodal != nil || ql.RunningBin != "" {
		t.Fatalf("expected nil NativeMultimodal and empty RunningBin while capsReady=false, got mm=%v bin=%q", ql.NativeMultimodal, ql.RunningBin)
	}
}

// ---------------------------------------------------------------------------
// 10. Prevent PID=1 observedNativeMM cross-binary poisoning during hot symlink switches
// ---------------------------------------------------------------------------

func TestV260_ObservedNativeMMCrossBinaryPoisoningGuards(t *testing.T) {
	_, _, _ = setupNativeMultimodalTestEnv(t, true, false, true)
	tmpDir := t.TempDir()
	oldBin := filepath.Join(tmpDir, "agy-old")
	curBin := filepath.Join(tmpDir, "agy-cur")
	if err := os.WriteFile(oldBin, []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(curBin, []byte("#!/bin/sh\n"), 0755); err != nil {
		t.Fatal(err)
	}
	origBin := PatchedAgyBin
	PatchedAgyBin = curBin
	t.Cleanup(func() {
		PatchedAgyBin = origBin
		resetObservedNativeMultimodalForTest()
	})

	// (b) recordObservedNativeMultimodal("", true) and recordObservedNativeMultimodal(oldBin, true) are both ignored when cur != oldBin.
	resetObservedNativeMultimodalForTest()
	recordObservedNativeMultimodal("", true)
	if observedNativeMM.Load() != nil || isObservedNativeMultimodalConfirmed() {
		t.Fatalf("expected empty resolvedBin to be ignored by recordObservedNativeMultimodal")
	}
	recordObservedNativeMultimodal(oldBin, true)
	if observedNativeMM.Load() != nil || isObservedNativeMultimodalConfirmed() {
		t.Fatalf("expected mismatched oldBin to be ignored by recordObservedNativeMultimodal")
	}
	recordObservedNativeMultimodal(curBin, true)
	if !isObservedNativeMultimodalConfirmed() {
		t.Fatalf("expected matching curBin to be confirmed")
	}

	// (a) A draining child running oldBin != cur must NOT stamp X-Agy-Internal-Native-MM
	// and must NOT overwrite PID=1's confirmed observation for cur.
	GlobalEngine.mu.Lock()
	GlobalEngine.cmd = &exec.Cmd{Process: &os.Process{Pid: os.Getpid()}}
	GlobalEngine.startedBin = oldBin
	GlobalEngine.capsMu.Lock()
	GlobalEngine.caps = acpCapabilities{PromptImage: true, PromptAudio: false, EmbeddedContext: false}
	GlobalEngine.capsReady = true
	GlobalEngine.capsMu.Unlock()
	GlobalEngine.mu.Unlock()
	t.Cleanup(func() {
		GlobalEngine.mu.Lock()
		GlobalEngine.cmd = nil
		GlobalEngine.startedBin = ""
		GlobalEngine.capsMu.Lock()
		GlobalEngine.caps = acpCapabilities{}
		GlobalEngine.capsReady = false
		GlobalEngine.capsMu.Unlock()
		GlobalEngine.mu.Unlock()
	})

	rr := httptest.NewRecorder()
	cw := &childSlotHeaderWriter{ResponseWriter: rr}
	cw.stamp()
	if got := rr.Header().Get(internalNativeMultimodalHeader); got != "" {
		t.Fatalf("expected draining child running oldBin != cur NOT to stamp %s, got %q", internalNativeMultimodalHeader, got)
	}

	// Polling a draining local child via quota-lite returning oldBin + false must NOT overwrite curBin's confirmed true.
	falseVal := false
	drainingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(QuotaLiteResponse{
			Status:           "ok",
			UpdatedAt:        time.Now().UTC().Format(time.RFC3339),
			Groups:           []QuotaGroup{},
			NativeMultimodal: &falseVal,
			RunningBin:       oldBin,
		})
	}))
	defer drainingSrv.Close()

	if _, reach, errMsg := fetchPeerQuotaLite(gwcfg.DashboardPeerConfig{
		ID:         "draining-child",
		BaseURL:    drainingSrv.URL,
		LocalChild: true,
	}, true, ""); !reach {
		t.Fatalf("draining child quota-lite failed: %s", errMsg)
	}
	if !isObservedNativeMultimodalConfirmed() {
		t.Fatalf("expected draining child running oldBin NOT to overwrite PID=1 confirmed observation for curBin")
	}

	// Polling an external remote peer (LocalChild=false) returning curBin + false must ALSO be ignored.
	remoteSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(QuotaLiteResponse{
			Status:           "ok",
			UpdatedAt:        time.Now().UTC().Format(time.RFC3339),
			Groups:           []QuotaGroup{},
			NativeMultimodal: &falseVal,
			RunningBin:       curBin,
		})
	}))
	defer remoteSrv.Close()

	if _, reach, errMsg := fetchPeerQuotaLite(gwcfg.DashboardPeerConfig{
		ID:         "external-remote-peer",
		BaseURL:    remoteSrv.URL,
		LocalChild: false,
	}, true, ""); !reach {
		t.Fatalf("external remote peer quota-lite failed: %s", errMsg)
	}
	if !isObservedNativeMultimodalConfirmed() {
		t.Fatalf("expected external remote peer (LocalChild=false) NOT to overwrite PID=1 observation")
	}
}

// ---------------------------------------------------------------------------
// 11. /v1beta unidentified functionResponse rebinding on Tier-2 PDF text fallback
// ---------------------------------------------------------------------------

func TestV260_V1BetaUnidentifiedFunctionResponseRebindOnPDFTextFallback(t *testing.T) {
	gs, _, _ := setupNativeMultimodalTestEnv(t, true, false, false)
	h := gs.GatewayOnlyHandler()

	pdfBytes := buildPlainTextPDFBytes([]string{
		"Quarterly engineering report for unidentified Gemini tool rebind validation.",
	})
	pdfB64 := base64.StdEncoding.EncodeToString(pdfBytes)
	geminiTools := []any{
		map[string]any{
			"functionDeclarations": []any{
				map[string]any{
					"name":        "Bash",
					"description": "Run a shell command",
					"parameters": map[string]any{
						"type": "OBJECT",
						"properties": map[string]any{
							"command": map[string]any{"type": "STRING"},
						},
						"required": []any{"command"},
					},
				},
			},
		},
	}

	userTurn1Content := map[string]any{
		"role": "user",
		"parts": []any{
			map[string]any{"text": "[FAKE_TOOL_CALL] v1beta-pdf-tier2-rebind"},
			map[string]any{
				"inlineData": map[string]any{
					"mimeType": "application/pdf",
					"data":     pdfB64,
				},
			},
		},
	}

	// Turn 1 (cold start: observedNativeMM is nil, FAKE_ACP_NATIVE_MULTIMODAL=0, AGY_NATIVE_ACP_MULTIMODAL=1):
	// HandleMessagesRequest downgrades the text PDF to [Attached PDF text: ...] and parks the Bash tool call.
	rec1 := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:generateContent", map[string]any{
		"tools":    geminiTools,
		"contents": []any{userTurn1Content},
	})
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1 failed (%d): %s", rec1.Code, rec1.Body.String())
	}
	var d1 map[string]any
	if err := json.Unmarshal(rec1.Body.Bytes(), &d1); err != nil {
		t.Fatalf("decode turn 1: %v", err)
	}
	c1 := d1["candidates"].([]any)[0].(map[string]any)
	p1 := c1["content"].(map[string]any)["parts"].([]any)
	var fcMap map[string]any
	for _, rp := range p1 {
		if pm, ok := rp.(map[string]any); ok {
			if fc, okF := pm["functionCall"].(map[string]any); okF {
				fcMap = fc
			}
		}
	}
	if fcMap == nil || fcMap["name"] != "Bash" || fcMap["id"] == "" {
		t.Fatalf("expected Bash functionCall with id on turn 1, got %+v", d1)
	}
	origParkedID, _ := fcMap["id"].(string)
	fcArgs, _ := fcMap["args"].(map[string]any)

	gs.mu.RLock()
	var parkedSess *AcpProjectSession
	for _, s := range gs.sessions {
		s.mu.Lock()
		_, hasID := s.ParkedCalls[origParkedID]
		s.mu.Unlock()
		if hasID {
			parkedSess = s
			break
		}
	}
	gs.mu.RUnlock()
	if parkedSess == nil {
		t.Fatalf("expected parked session holding call id %q after turn 1", origParkedID)
	}
	parkedSess.mu.Lock()
	origAcpSID := parkedSess.SessionID
	parkedSess.mu.Unlock()

	// Verify the cold-start fallback lookup in rebindUnidentifiedGeminiToolResults directly as well:
	// even when observedNativeMM is reset and engine is not consulted (norm.Messages retains canonical media_relay PDF),
	// rebindUnidentifiedGeminiToolResults must derive the extracted-PDF fallback key and rebind synthetic IDs.
	turn2Payload := map[string]any{
		"tools": geminiTools,
		"contents": []any{
			userTurn1Content,
			map[string]any{
				"role": "model",
				"parts": []any{
					map[string]any{
						"functionCall": map[string]any{
							"name": "Bash",
							"args": fcArgs,
						},
					},
				},
			},
			map[string]any{
				"role": "user",
				"parts": []any{
					map[string]any{
						"functionResponse": map[string]any{
							"name":     "Bash",
							"response": map[string]any{"output": "TIER2_PDF_REBIND_OK"},
						},
					},
				},
			},
		},
	}

	// Sub-check: cold-start fallback key lookup when norm.Messages still contains canonical media_relay PDF.
	{
		resetObservedNativeMultimodalForTest()
		origEng := GlobalEngine
		GlobalEngine = newSharedAcpEngine() // not alive -> normalizeGeminiV1BetaRequest stages canonical media_relay
		normCold, err := normalizeGeminiV1BetaRequest("gemini-4-carbon", turn2Payload, false)
		GlobalEngine = origEng
		if err != nil {
			t.Fatalf("normalizeGeminiV1BetaRequest cold check failed: %v", err)
		}
		if len(collectCanonicalMediaRelayAttachments(normCold.Messages)) == 0 {
			t.Fatalf("expected canonical media_relay PDF block in cold normCold.Messages")
		}
		gs.rebindUnidentifiedGeminiToolResults(httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-carbon:generateContent", nil), normCold)
		lastBlocks := normCold.Messages[len(normCold.Messages)-1]["content"].([]any)
		reboundID := ""
		for _, item := range lastBlocks {
			if bm, ok := item.(map[string]any); ok && bm["type"] == "tool_result" {
				reboundID, _ = bm["tool_use_id"].(string)
			}
		}
		if reboundID != origParkedID {
			t.Fatalf("expected cold-start fallback rebind to map synthetic ID to %q, got %q", origParkedID, reboundID)
		}
	}

	// Turn 2 E2E: send [contents[0], model(functionCall without id), user(functionResponse without id)]
	// and verify the parked MCP session resumes cleanly with no rollover or abort.
	rec2 := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:generateContent", turn2Payload)
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2 failed (%d): %s", rec2.Code, rec2.Body.String())
	}
	if !strings.Contains(rec2.Body.String(), "TIER2_PDF_REBIND_OK") {
		t.Fatalf("expected turn 2 response to contain tool result TIER2_PDF_REBIND_OK, got: %s", rec2.Body.String())
	}
	parkedSess.mu.Lock()
	afterSID := parkedSess.SessionID
	remainingParked := len(parkedSess.ParkedCalls)
	parkedSess.mu.Unlock()
	if afterSID != origAcpSID {
		t.Fatalf("expected parked MCP session %q to resume without rollover, got %q", origAcpSID, afterSID)
	}
	if remainingParked != 0 {
		t.Fatalf("expected 0 remaining parked calls after resume, got %d", remainingParked)
	}
}

// ---------------------------------------------------------------------------
// 12. /v1/messages/count_tokens and /v1beta/...:countTokens honor negative observedNativeMM
// ---------------------------------------------------------------------------

func TestV260_CountTokensHonorsNegativeObservedNativeMM(t *testing.T) {
	gs, _, _ := setupNativeMultimodalTestEnv(t, true, false, false)
	h := gs.GatewayOnlyHandler()

	// Ensure GlobalEngine is stopped (not alive) and record negative observation for current binary.
	GlobalEngine.StopEngine()
	if GlobalEngine.IsAlive() {
		t.Fatalf("expected GlobalEngine stopped")
	}
	curBin := currentResolvedAgyBin()
	if curBin == "" {
		t.Fatalf("expected non-empty currentResolvedAgyBin")
	}
	recordObservedNativeMultimodal(curBin, false)
	if !isObservedNativeMultimodalUnsupported() {
		t.Fatalf("expected isObservedNativeMultimodalUnsupported() == true after recording false for curBin")
	}

	scannedPDFB64 := base64.StdEncoding.EncodeToString(validFakeScannedPDFBytes())
	wavB64 := base64.StdEncoding.EncodeToString(validFakeWAVBytes())

	// /v1/messages/count_tokens rejects Gemini scanned PDF and audio with HTTP 400.
	recAnthroPDF := postGatewayJSON(h, "/v1/messages/count_tokens", map[string]any{
		"model": "gemini-4-carbon",
		"messages": []any{map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "document", "title": "scan.pdf", "source": map[string]any{"type": "base64", "media_type": "application/pdf", "data": scannedPDFB64}},
			},
		}},
	})
	if recAnthroPDF.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on /v1/messages/count_tokens for scanned PDF with negative observedNativeMM, got %d: %s", recAnthroPDF.Code, recAnthroPDF.Body.String())
	}

	recAnthroAudio := postGatewayJSON(h, "/v1/messages/count_tokens", map[string]any{
		"model": "gemini-4-carbon",
		"messages": []any{map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "input_audio", "input_audio": map[string]any{"format": "wav", "data": wavB64}},
			},
		}},
	})
	if recAnthroAudio.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on /v1/messages/count_tokens for audio with negative observedNativeMM, got %d: %s", recAnthroAudio.Code, recAnthroAudio.Body.String())
	}

	// /v1beta/models/gemini-4-carbon:countTokens rejects scanned PDF and audio with HTTP 400.
	recV1bPDF := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:countTokens", map[string]any{
		"contents": []any{map[string]any{
			"role": "user",
			"parts": []any{
				map[string]any{"inlineData": map[string]any{"mimeType": "application/pdf", "data": scannedPDFB64}},
			},
		}},
	})
	if recV1bPDF.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on /v1beta:countTokens for scanned PDF with negative observedNativeMM, got %d: %s", recV1bPDF.Code, recV1bPDF.Body.String())
	}

	recV1bAudio := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:countTokens", map[string]any{
		"contents": []any{map[string]any{
			"role": "user",
			"parts": []any{
				map[string]any{"inlineData": map[string]any{"mimeType": "audio/wav", "data": wavB64}},
			},
		}},
	})
	if recV1bAudio.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on /v1beta:countTokens for audio with negative observedNativeMM, got %d: %s", recV1bAudio.Code, recV1bAudio.Body.String())
	}

	// Contrast: when positive observation is recorded, both endpoints return HTTP 200.
	recordObservedNativeMultimodal(curBin, true)
	if isObservedNativeMultimodalUnsupported() {
		t.Fatalf("expected isObservedNativeMultimodalUnsupported() == false after recording true")
	}
	recOK := postGatewayJSON(h, "/v1beta/models/gemini-4-carbon:countTokens", map[string]any{
		"contents": []any{map[string]any{
			"role": "user",
			"parts": []any{
				map[string]any{"inlineData": map[string]any{"mimeType": "audio/wav", "data": wavB64}},
			},
		}},
	})
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 on /v1beta:countTokens when native MM supported, got %d: %s", recOK.Code, recOK.Body.String())
	}
}

// ---------------------------------------------------------------------------
// 13. ReversibleSessionCodec attachment-N- URI prefix preservation + media_relay history seeding
// ---------------------------------------------------------------------------

func TestV260_ReversibleCodecAttachmentURIPrefixAndHistorySeeding(t *testing.T) {
	const tenantSeed = "tenant-v260-media-uri-seed"
	cases := []struct {
		name      string
		rawFname  string
		mimeType  string
		uriPrefix string
	}{
		{
			name:      "spaces_with_pdf_ext",
			rawFname:  "my coding agent report.pdf",
			mimeType:  "application/pdf",
			uriPrefix: "file:///attachment-1-",
		},
		{
			name:      "collision_suffix_prefix",
			rawFname:  "my coding agent report.pdf",
			mimeType:  "application/pdf",
			uriPrefix: "file:///attachment-1-2-",
		},
		{
			name:      "spaces_without_ext",
			rawFname:  "acme coding agent spec",
			mimeType:  "application/pdf",
			uriPrefix: "file:///attachment-3-",
		},
		{
			name:      "digit_hyphen_prefixed_single",
			rawFname:  "2026-coding-agent-audit.pdf",
			mimeType:  "application/pdf",
			uriPrefix: "file:///attachment-1-",
		},
		{
			name:      "digit_hyphen_prefixed_collision",
			rawFname:  "2026-coding-agent-audit.pdf",
			mimeType:  "application/pdf",
			uriPrefix: "file:///attachment-1-2-",
		},
		{
			name:      "multi_digit_date_prefixed_single",
			rawFname:  "2026-12-coding-agent-spec.pdf",
			mimeType:  "application/pdf",
			uriPrefix: "file:///attachment-1-",
		},
		{
			name:      "multi_digit_date_prefixed_collision",
			rawFname:  "2026-12-coding-agent-spec.pdf",
			mimeType:  "application/pdf",
			uriPrefix: "file:///attachment-1-2-",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			safeName := sanitizeNativeMediaFilename(tc.rawFname, tc.mimeType)
			origURI := tc.uriPrefix + safeName

			codec1 := cleanroom.NewReversibleSessionCodec(tenantSeed)
			encodedBlocks := codec1.EncodePromptBlocks([]map[string]any{
				{
					"type": "resource",
					"resource": map[string]any{
						"uri":      origURI,
						"mimeType": tc.mimeType,
						"blob":     "JVBERi0xLjQ=",
					},
				},
			})
			encodedURI := encodedBlocks[0]["resource"].(map[string]any)["uri"].(string)
			if !strings.HasPrefix(encodedURI, tc.uriPrefix) {
				t.Fatalf("expected encoded URI to preserve %q verbatim, got %q", tc.uriPrefix, encodedURI)
			}
			if !strings.Contains(encodedURI, "wsseg_") {
				t.Fatalf("expected encoded URI stem to contain reversible wsseg_ token, got %q", encodedURI)
			}
			if encodedURI == origURI {
				t.Fatalf("expected sensitive vendor filename stem to be encoded, got unchanged %q", encodedURI)
			}

			// Warm-restored codec seeded only from Turn 1 conversation history (canonical media_relay block).
			codec2 := cleanroom.NewReversibleSessionCodec(tenantSeed)
			turn1Msgs := []map[string]any{
				{
					"role": "user",
					"content": []any{
						map[string]any{"type": "text", "text": "inspect attached report"},
						map[string]any{
							"type":                    "media_relay",
							"mimeType":                tc.mimeType,
							"filename":                tc.rawFname,
							"data":                    "JVBERi0xLjQ=",
							"decodedBytes":            12,
							"digest":                  "sha256:seed",
							canonicalMediaSentinelKey: canonicalMediaStamp{},
						},
					},
				},
			}
			codec2.SeedConversationMessages("", turn1Msgs, false)

			restored := codec2.RestoreText("Referenced file " + encodedURI)
			wantRestored := "Referenced file " + origURI
			if restored != wantRestored {
				t.Fatalf("expected warm-restored codec to restore %q -> %q, got %q", encodedURI, wantRestored, restored)
			}
			if strings.Contains(restored, "wsseg_") {
				t.Fatalf("leaked wsseg_ token after warm-restored RestoreText: %q", restored)
			}
		})
	}
}
