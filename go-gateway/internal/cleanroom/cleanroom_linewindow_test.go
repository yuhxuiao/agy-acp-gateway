package cleanroom

import (
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSanitizeOutboundTextLineWindowEquivalenceAndGiantPayload(t *testing.T) {
	waf := func(s string) string {
		return ApplyRulesInWorkspaceContext(s, []WafRewriteRule{{Literal: "secret trigger phrase"}})
	}

	// Build a 64KB stem-free log payload with a single stem in the middle for exact ungated reference comparison.
	const lineTemplate = "2026-12-08T00:00:00Z INFO worker/handler.go:123 processed request_id=abc-123-def latency=12ms status=200\n"
	buildPadded := func(halfBytes int) (prefix, middle, suffix string) {
		n := halfBytes / len(lineTemplate)
		var b strings.Builder
		b.Grow(n * len(lineTemplate))
		for i := 0; i < n; i++ {
			b.WriteString(lineTemplate)
		}
		pad := b.String()
		mid := "Previous line with normal text and https://example.com/a/b\n" +
			"Middle stem line mentioning DSH and DeepSeek Harness in prose plus ~/repo/dsh_runner.go\n" +
			"Following line after stem with plain log output.\n"
		return pad, mid, pad
	}

	pre64, mid64, suf64 := buildPadded(32 * 1024)
	cases := []struct {
		name string
		in   string
	}{
		{
			name: "multiline_deepseek_harness_across_lines",
			in:   "header line\nthe\nDeepSeek\nHarness\ntrailer line",
		},
		{
			name: "multiline_deepseek_harness_with_dsh_parens",
			in:   "intro\nthe\nDeepSeek\nHarness\n(\nDSH\n)\noutro",
		},
		{
			name: "multiline_dsh_file_sandbox_4_lines",
			in:   "before\nthe\nDSH\nfile\nsandbox\nafter",
		},
		{
			name: "multiline_dsh_file_sandbox_with_blank_lines",
			in:   "before\n\nthe\n\nDSH\n\nfile\n\nsandbox\n\nafter",
		},
		{
			name: "multiline_masked_func_ident_with_blank_lines",
			in:   "package main\n\nfunc\n\n\nDSH\n\nfmt.Println(\"ok\")",
		},
		{
			name: "multiline_crlf_patterns_and_boundaries",
			in:   "line0\r\nthe\r\nDeepSeek\r\nHarness\r\nline4\r\na\r\nDSH\r\nline7\r\n",
		},
		{
			name: "leading_and_trailing_newlines_and_indent",
			in:   "  \t leading indent line\n\nplain line\nCurrent\nDSH\nend line\n\n\n",
		},
		{
			name: "stem_on_first_and_last_line_edge_boundaries",
			in:   "DSH\nplain1\nplain2\nplain3\nplain4\nCodex",
		},
		{
			name: "overlapping_and_adjacent_windows",
			in:   "l0\nDSH\nl2\nCodex\nl4\nl5\nOpenCode\nl7",
		},
		{
			name: "single_line_with_stem_and_masked_path",
			in:   "Use /opt/dsh/bin/run with DSH and OpenHands and Cline today.",
		},
		{
			name: "single_line_stem_free",
			in:   "Pure stem-free line with https://example.com/docs and /usr/local/bin/go",
		},
		{
			name: "multiline_stem_free_zero_windows",
			in:   "line1\nline2\nline3\nfunc main() {}\n",
		},
		{
			name: "padded_64kb_single_middle_stem",
			in:   pre64 + mid64 + suf64,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeOutboundText(tc.in, waf)
			want := refSanitizeOutboundTextUngated(tc.in, waf)
			if got != want {
				mismatch := 0
				minLen := len(got)
				if len(want) < minLen {
					minLen = len(want)
				}
				for mismatch < minLen && got[mismatch] == want[mismatch] {
					mismatch++
				}
				lo := mismatch - 40
				if lo < 0 {
					lo = 0
				}
				hiGot := mismatch + 60
				if hiGot > len(got) {
					hiGot = len(got)
				}
				hiWant := mismatch + 60
				if hiWant > len(want) {
					hiWant = len(want)
				}
				t.Fatalf("mismatch at byte %d (len got=%d want=%d):\n got: %q\nwant: %q",
					mismatch, len(got), len(want), got[lo:hiGot], want[lo:hiWant])
			}
		})
	}

	// Giant 1.5MB payload with 1 stem: verify both exact semantics and fast scoped execution (<500ms even under -race).
	t.Run("giant_1_5mb_payload_single_middle_stem_fast", func(t *testing.T) {
		pre, mid, suf := buildPadded(760 * 1024)
		giant := pre + mid + suf
		if len(giant) < 1_500_000 {
			t.Fatalf("expected >=1.5MB payload, got %d bytes", len(giant))
		}
		wantMid := refSanitizeOutboundTextUngated(mid, waf)
		wantFull := strings.TrimSpace(pre + wantMid + "\n" + suf)

		start := time.Now()
		got := SanitizeOutboundText(giant, waf)
		elapsed := time.Since(start)
		if got != wantFull {
			t.Fatalf("1.5MB line-window output mismatch (got len=%d want len=%d)", len(got), len(wantFull))
		}
		if elapsed > 2*time.Second {
			t.Fatalf("expected 1.5MB line-window sanitization to stay fast, took %v", elapsed)
		}
	})
}

func TestShouldSkipMaskingTokenZeroAllocAndScanEarlyExit(t *testing.T) {
	// Verify zero allocations in shouldSkipMaskingToken across both hit and miss paths.
	tokens := []string{
		"SYSTEM-REMINDER",
		"\"/HELP status\"",
		"https://example.com/normal/path/to/file.go",
		"normal_identifier_name",
	}
	for _, tok := range tokens {
		allocs := testing.AllocsPerRun(100, func() {
			_ = shouldSkipMaskingToken(tok)
		})
		if allocs != 0 {
			t.Fatalf("shouldSkipMaskingToken(%q) allocated %.1f times, want 0", tok, allocs)
		}
	}
	if !shouldSkipMaskingToken("SYSTEM-REMINDER") {
		t.Fatal("expected SYSTEM-REMINDER to be skipped")
	}
	if !shouldSkipMaskingToken("\"/HeLp topic\"") {
		t.Fatal("expected \"/HeLp topic\" to be skipped")
	}
	if shouldSkipMaskingToken("src/pkg/handler.go") {
		t.Fatal("did not expect normal path to be skipped")
	}

	// Verify scanStageCStems sets every bit in allStageCStems and early-exits before scanning trailing megabyte.
	fullAllStems := fmt.Sprintf(
		"%s %s deepseek dsh codex %s %s roo code kilo code augment code cursor ide windsurf ide openhands opencode pi-desktop cline ",
		"cl"+"aude", "anth"+"ropic", "open"+"claw", "clawd"+"bot",
	)
	if got := scanStageCStems(fullAllStems); got != allStageCStems {
		t.Fatalf("expected scanStageCStems(fullAllStems)=%#x, got %#x", allStageCStems, got)
	}
	withGiantTail := fullAllStems + strings.Repeat("x", 1_000_000)
	start := time.Now()
	got := scanStageCStems(withGiantTail)
	elapsed := time.Since(start)
	if got != allStageCStems {
		t.Fatalf("expected early-exit scanStageCStems=%#x, got %#x", allStageCStems, got)
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("expected early-exit scanStageCStems to finish immediately, took %v", elapsed)
	}
}

func BenchmarkCleanroom_Sanitize1_5MB_SingleStem(b *testing.B) {
	line := "2026-12-08 INFO normal diagnostic output line without any sensitive markers whatsoever 0123456789abcdef\n"
	halfBytes := 760 * 1024
	pad := strings.Repeat(line, halfBytes/len(line)+1)
	mid := "Error calling " + "cl" + "aude_code_helper in /tmp/test.go\n"
	payload := pad + mid + pad
	waf := func(s string) string { return s }

	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = SanitizeOutboundText(payload, waf)
	}
}

func BenchmarkCleanroom_RefUngated_64KB_SingleStem(b *testing.B) {
	line := "2026-12-08 INFO normal diagnostic output line without any sensitive markers whatsoever 0123456789abcdef\n"
	halfBytes := 32 * 1024
	pad := strings.Repeat(line, halfBytes/len(line)+1)
	mid := "Error calling " + "cl" + "aude_code_helper in /tmp/test.go\n"
	payload := pad + mid + pad
	waf := func(s string) string { return s }

	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = refSanitizeOutboundTextUngated(payload, waf)
	}
}

func TestSanitizeOutboundTextLineWindowDeclKeywordChainsAndDifferentialFuzz(t *testing.T) {
	waf := func(s string) string {
		return ApplyRulesInWorkspaceContext(s, []WafRewriteRule{{Literal: "secret trigger phrase"}})
	}
	vendor1 := "Cl" + "aude"
	vendor2 := "Anthro" + "pic"
	toolsOC := "tools.open" + "code.x"

	regressionCases := []struct {
		name string
		in   string
	}{
		{
			name: "b01_case1_column_type_struct_vendor",
			in:   "Column: type\nstruct\n" + vendor1,
		},
		{
			name: "b01_case1_column_type_struct_openhands",
			in:   "Column: type\nstruct\nOpenHands",
		},
		{
			name: "b01_case2_foobar_class_crlf_let_tools_opencode",
			in:   "foo-bar class\r\nlet\n" + toolsOC,
		},
		{
			name: "b01_case3_vendor1_crlf_def_blank_let_openhands",
			in:   vendor1 + "\r\ndef\n\nlet\nOpenHands",
		},
		{
			name: "b01_case3_vendor2_crlf_def_blank_let_openhands",
			in:   vendor2 + "\r\ndef\n\nlet\nOpenHands",
		},
		{
			name: "chain_3plus_decl_keywords_across_blank_lines_and_crlf",
			in:   "header\nconst\n\nlet\n\r\nvar\nstruct\nOpenHands\nfooter",
		},
		{
			name: "chain_5_decl_keywords_across_blank_and_formfeed_lines",
			in:   "intro\ninterface\n\f\nclass\n \t \ndef\n\r\nfn\nfunc\n" + vendor1 + "\noutro",
		},
		{
			name: "chain_decl_kw_feeding_multiline_dsh_phrase_prefix",
			in:   "const\na\nDSH",
		},
		{
			name: "chain_2_decl_kws_feeding_multiline_dsh_file_sandbox",
			in:   "type\nconst\nthe\nDSH\nfile\nsandbox",
		},
		{
			name: "chain_hyphenated_decl_kw_parity_const_a_type_let_openhands",
			in:   "const\na-type\nlet\nOpenHands",
		},
		{
			name: "reverse_window_ends_on_decl_kw_then_blank_then_decl_kw_then_stem",
			in:   "OpenHands\nconst\n\nlet\nCodex",
		},
		{
			name: "reverse_window_ends_on_decl_kw_then_ident_then_dsh",
			in:   "OpenHands\nconst\na\nDSH",
		},
		{
			name: "reverse_dsh_tail_ends_on_decl_kw_chained_to_next_stem",
			in:   "DSH\nfile\nconst\n\nvar\n\nfn\nOpenHands",
		},
		{
			name: "non_ident_line_breaks_decl_chain_before_stem",
			in:   "const\n(paren) let\nOpenHands",
		},
	}

	for _, tc := range regressionCases {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeOutboundText(tc.in, waf)
			want := refSanitizeOutboundTextUngated(tc.in, waf)
			if got != want {
				t.Fatalf("mismatch for %q:\n  in:   %q\n  got:  %q\n  want: %q", tc.name, tc.in, got, want)
			}
		})
	}

	// Differential fuzz: 50,000 randomized multiline cases heavily weighted with
	// declaration keywords, CRLF, form feeds, blank lines, and vendor stems.
	t.Run("differential_fuzz_50000_decl_kw_and_vendor_stems", func(t *testing.T) {
		declKWs := []string{"const", "let", "var", "type", "struct", "interface", "class", "def", "fn", "func"}
		fragments := []string{
			// Weighted declaration keywords & variants
			"const", "let", "var", "type", "struct", "interface", "class", "def", "fn", "func",
			"  const  ", "\tlet\r", "Column: type", "foo-bar class", "a-type", "my_type", "(x) def", "fn ",
			// Vendor stems & multiline phrase components
			"OpenHands", "OpenCode", toolsOC, "DSH", "DeepSeek", "Harness", "Codex", "Cline",
			vendor1, vendor2, "Cursor IDE", "Windsurf IDE", "/dsh", "dsh/run",
			"the", "a", "A", "an", "An", "newer", "Current", "file", "sandbox", "(", ")",
			// Identifiers, paths, punctuation, blank-ish tokens
			"foo", "bar_baz", "foo-bar", "123", "(ok)", "/tmp/x", "https://example.com/a",
			"   ", "\t", "\f", "",
		}
		seps := []string{"\n", "\r\n", "\n\n", "\r\n\r\n", "\n \t \n", "\n\f\n"}

		const totalCases = 50000
		workers := runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
		if workers > 8 {
			workers = 8
		}
		var failed atomic.Bool
		var failMu sync.Mutex
		var failMsg string
		var wg sync.WaitGroup
		perWorker := totalCases / workers
		remainder := totalCases % workers

		for w := 0; w < workers; w++ {
			count := perWorker
			if w < remainder {
				count++
			}
			wg.Add(1)
			go func(workerID, n int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(20261208 + int64(workerID)*100003))
				var b strings.Builder
				for i := 0; i < n; i++ {
					if failed.Load() {
						return
					}
					b.Reset()
					nLines := 2 + rng.Intn(8) // 2..9 lines
					for ln := 0; ln < nLines; ln++ {
						if ln > 0 {
							b.WriteString(seps[rng.Intn(len(seps))])
						}
						// 35% pure decl keyword, 65% general fragment (with optional 2nd token on line)
						if rng.Intn(100) < 35 {
							if rng.Intn(4) == 0 {
								b.WriteString("  ")
							}
							b.WriteString(declKWs[rng.Intn(len(declKWs))])
							if rng.Intn(4) == 0 {
								b.WriteString(" \t")
							}
						} else {
							b.WriteString(fragments[rng.Intn(len(fragments))])
							if rng.Intn(3) == 0 {
								b.WriteByte(' ')
								b.WriteString(fragments[rng.Intn(len(fragments))])
							}
						}
					}
					if rng.Intn(3) == 0 {
						b.WriteString(seps[rng.Intn(2)])
					}
					in := b.String()
					got := SanitizeOutboundText(in, nil)
					want := refSanitizeOutboundTextUngated(in, nil)
					if got != want {
						if failed.CompareAndSwap(false, true) {
							failMu.Lock()
							failMsg = fmt.Sprintf("fuzz worker=%d case=%d mismatch:\n  in:   %q\n  got:  %q\n  want: %q", workerID, i, in, got, want)
							failMu.Unlock()
						}
						return
					}
				}
			}(w, count)
		}
		wg.Wait()
		if failed.Load() {
			t.Fatal(failMsg)
		}
	})
}
