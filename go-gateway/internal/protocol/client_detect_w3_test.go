package protocol

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestW3_02_HeaderFirstAndBoundedSysPromptDetect(t *testing.T) {
	hugeMiddle := strings.Repeat("normal engineering guideline line without markers.\n", 2500) // ~125 KiB

	t.Run("unambiguous headers short-circuit before scanning huge system prompt", func(t *testing.T) {
		cases := []struct {
			name   string
			hdrKey string
			hdrVal string
			wantID string
		}{
			{"pi_header", "x-pi-session-id", "pi-123", "pi"},
			{"cursor_ua", "User-Agent", "Cursor/0.48.0", "cursor"},
			{"aider_ua", "User-Agent", "aider/0.75.0", "aider"},
			{"cherry_ua", "User-Agent", "CherryStudio/1.2.0", "cherry_studio"},
			{"gemini_cli_ua", "User-Agent", "gemini-cli/1.0.0", "gemini_cli"},
			{"t3_code_ua", "User-Agent", "T3Code/0.9.1", "t3_code"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
				req.Header.Set(tc.hdrKey, tc.hdrVal)
				// Conflicting prompt text should not even be scanned for unambiguous headers.
				ci := DetectClientIdentity(req, nil, "fp:hdr-fast", "ga-platform "+hugeMiddle, "", nil)
				if ci.ID != tc.wantID || !ci.Known {
					t.Fatalf("got %+v, want ID=%q Known=true", ci, tc.wantID)
				}
			})
		}
	})

	t.Run("bounded scan inspects leading 8 KiB and trailing 4 KiB without scanning middle", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

		// Marker in leading 8 KiB -> detected.
		headSys := "Intro with ga-platform marker.\n" + hugeMiddle
		if ci := DetectClientIdentity(req, nil, "fp:head", headSys, "", nil); ci.ID != "genericagent" {
			t.Fatalf("expected genericagent from leading 8 KiB, got %+v", ci)
		}

		// Marker in trailing 4 KiB -> detected.
		tailSys := hugeMiddle + "\nFooter with ga-platform marker."
		if ci := DetectClientIdentity(req, nil, "fp:tail", tailSys, "", nil); ci.ID != "genericagent" {
			t.Fatalf("expected genericagent from trailing 4 KiB, got %+v", ci)
		}

		// Marker buried strictly in the middle (>8 KiB from start and >4 KiB from end) -> skipped by bounded window.
		midSys := strings.Repeat("A", 10*1024) + "\nga-platform\n" + strings.Repeat("B", 6*1024)
		if ci := DetectClientIdentity(req, nil, "fp:mid", midSys, "", nil); ci.ID != "openai_chat" || ci.Known {
			t.Fatalf("expected middle marker outside 8KiB+4KiB window to be skipped, got %+v", ci)
		}
	})

	t.Run("boundSysPromptForDetect preserves UTF-8 rune boundaries", func(t *testing.T) {
		// Fill with 3-byte UTF-8 CJK characters so byte 8192 and len-4096 land mid-rune.
		cjk := strings.Repeat("中", 6000) // 18000 bytes
		bounded := boundSysPromptForDetect(cjk)
		if len(bounded) > clientDetectSysHeadBytes+clientDetectSysTailBytes+1 {
			t.Fatalf("bounded length %d exceeded cap", len(bounded))
		}
		if strings.ContainsRune(bounded, '�') {
			t.Fatal("boundSysPromptForDetect split a UTF-8 rune")
		}
		if !strings.HasPrefix(bounded, "中") || !strings.HasSuffix(bounded, "中") {
			t.Fatal("boundSysPromptForDetect corrupted CJK edges")
		}
	})

	t.Run("empty rawSys falls back to cleanSys", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		ci := DetectClientIdentity(req, nil, "fp:fallback-clean", "", "ga-platform", nil)
		if ci.ID != "genericagent" || !ci.Known {
			t.Fatalf("expected fallback to cleanSys when rawSys is empty, got %+v", ci)
		}
	})
}

func BenchmarkW3_02_DetectClientIdentity_HeaderFastPath(b *testing.B) {
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	req.Header.Set("x-pi-session-id", "pi-bench-session")
	hugeSys := strings.Repeat("Rule line for workspace engineering benchmark.\n", 2000)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = DetectClientIdentity(req, nil, "sid:pi-bench-session", hugeSys, hugeSys, nil)
	}
}

func BenchmarkW3_02_DetectClientIdentity_HugePromptBounded(b *testing.B) {
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	hugeSys := strings.Repeat("Rule line for workspace engineering benchmark.\n", 2000)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = DetectClientIdentity(req, nil, "fp:bench", hugeSys, hugeSys, nil)
	}
}

type w3NoopFlushWriter struct {
	hdr http.Header
}

func (w *w3NoopFlushWriter) Header() http.Header              { return w.hdr }
func (w *w3NoopFlushWriter) WriteHeader(int)                  {}
func (w *w3NoopFlushWriter) Write(p []byte) (int, error)      { return len(p), nil }
func (w *w3NoopFlushWriter) Flush()                           {}
func (w *w3NoopFlushWriter) SetWriteDeadline(time.Time) error { return nil }

func BenchmarkW3_09_DetectClientIdentity_HeaderFirst(b *testing.B) {
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	req.Header.Set("User-Agent", "Cursor/0.48.0")
	hugeSys := strings.Repeat("Workspace guideline text without markers.\n", 3000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ci := DetectClientIdentity(req, nil, "fp:w3-09", hugeSys, hugeSys, nil)
		if ci.ID != "cursor" {
			b.Fatalf("unexpected client id: %+v", ci)
		}
	}
}

func BenchmarkW3_09_SSEStreamSession_WriteJSONEvent(b *testing.B) {
	rw := &w3NoopFlushWriter{hdr: make(http.Header)}
	s := NewSSEStreamSession(rw, SSEStreamOptions{WriteTimeout: 30 * time.Second})
	type textDelta struct {
		Type  string `json:"type"`
		Index int    `json:"index"`
		Text  string `json:"text"`
	}
	ev := &textDelta{Type: "content_block_delta", Index: 0, Text: "streaming-token"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.WriteJSONEvent("content_block_delta", ev); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW3_09_PopulateToolDefDigests_50Tools(b *testing.B) {
	base := make([]ToolDef, 50)
	for i := range base {
		base[i] = ToolDef{
			Name:        fmt.Sprintf("workspace_tool_%02d", i),
			Description: fmt.Sprintf("Inspect workspace item #%02d safely without mutating state.", i),
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path":  map[string]any{"type": "string"},
					"limit": map[string]any{"type": "integer"},
				},
			},
		}
	}
	cat := make([]ToolDef, len(base))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		copy(cat, base)
		fp, digests := PopulateToolDefDigests(cat)
		if fp == "" || len(digests) != 50 {
			b.Fatalf("unexpected fp=%q digests=%d", fp, len(digests))
		}
	}
}
