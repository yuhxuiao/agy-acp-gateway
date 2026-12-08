package main

import (
	"bufio"
	"bytes"
	"container/list"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func TestW3_02_Base64TailQuantumEquivalence(t *testing.T) {
	// 1. Exhaustive canonical lengths 1..128 bytes (all mod-3 remainders).
	for n := 1; n <= 128; n++ {
		raw := make([]byte, n)
		for i := range raw {
			raw[i] = byte((i*31 + 7) & 0xff)
		}
		enc := base64.StdEncoding.EncodeToString(raw)
		dec, outB64, err := decodeBoundedBase64(enc, 1024, 413, "test", "image")
		if err != nil {
			t.Fatalf("len=%d unexpected error: %v", n, err)
		}
		if !bytes.Equal(dec, raw) || outB64 != enc {
			t.Fatalf("len=%d mismatch: got outB64=%q want %q", n, outB64, enc)
		}
		if !isCanonicalStdBase64Tail(enc, dec) {
			t.Fatalf("len=%d expected isCanonicalStdBase64Tail == true", n)
		}

		// Also verify RawStdEncoding (unpadded) normalizes to standard padded output.
		rawEnc := base64.RawStdEncoding.EncodeToString(raw)
		dec2, outB64_2, err2 := decodeBoundedBase64(rawEnc, 1024, 413, "test", "image")
		if err2 != nil {
			t.Fatalf("len=%d raw unpadded error: %v", n, err2)
		}
		if !bytes.Equal(dec2, raw) || outB64_2 != enc {
			t.Fatalf("len=%d raw unpadded mismatch: got %q want %q", n, outB64_2, enc)
		}
	}

	// 2. Non-canonical trailing unused bits (StdEncoding decodes, but EncodeToString != input).
	nonCanonical := []struct {
		in   string
		want string
	}{
		{"AB==", "AA=="},         // 1 byte 0x00 with non-zero 4 trailing bits
		{"AAB=", "AAA="},         // 2 bytes 0x00,0x00 with non-zero 2 trailing bits
		{"AAAAAB==", "AAAAAA=="}, // wait: 4 bytes -> 0x00,0x00,0x00,0x00 -> AAAAAA==
		{"YWJjZB==", "YWJjZA=="}, // "abcd" with non-zero trailing bit
	}
	for _, tc := range nonCanonical {
		dec, outB64, err := decodeBoundedBase64(tc.in, 1024, 413, "test", "image")
		if err != nil {
			t.Fatalf("non-canonical %q error: %v", tc.in, err)
		}
		ref := base64.StdEncoding.EncodeToString(dec)
		if ref != tc.want || outB64 != ref {
			t.Fatalf("non-canonical %q: got %q ref=%q want %q", tc.in, outB64, ref, tc.want)
		}
		if isCanonicalStdBase64Tail(tc.in, dec) {
			t.Fatalf("expected isCanonicalStdBase64Tail(%q) == false", tc.in)
		}
	}

	// 3. Embedded ASCII whitespace is stripped and canonical tail check succeeds.
	raw := []byte("hello world 1234567")
	canonical := base64.StdEncoding.EncodeToString(raw)
	withWS := " " + canonical[:8] + "\r\n\t" + canonical[8:] + " \n"
	dec, outB64, err := decodeBoundedBase64(withWS, 1024, 413, "test", "image")
	if err != nil || !bytes.Equal(dec, raw) || outB64 != canonical {
		t.Fatalf("whitespace base64 mismatch: err=%v out=%q want=%q", err, outB64, canonical)
	}

	// 4. Invalid inputs still fail cleanly.
	for _, bad := range []string{"", "   ", "!!!!", "AA==AA==", "A="} {
		if _, _, err := decodeBoundedBase64(bad, 1024, 413, "test", "image"); err == nil {
			t.Fatalf("expected error for invalid base64 %q", bad)
		}
	}
}

func resetValidatedInlineCacheForTest() {
	validatedInlineCacheMu.Lock()
	validatedInlineCache = make(map[[32]byte]*validatedInlineCacheEntry)
	validatedInlineCacheOrder = list.New()
	validatedInlineCacheBytes = 0
	validatedInlineCacheMu.Unlock()
}

func TestW3_02_ValidatedInlineCache16MiBCapAnd2MiBEntrySkip(t *testing.T) {
	resetValidatedInlineCacheForTest()
	t.Cleanup(resetValidatedInlineCacheForTest)

	// 1. Entry with >2 MiB normalizedB64 is NOT retained in cache.
	oversizedNorm := strings.Repeat("A", maxValidatedInlineNormalizedEntryBytes+4)
	recordValidatedInlineImage("orig-oversized-key", validatedInlineImageMeta{
		mime:          "image/jpeg",
		decodedBytes:  3 * 1024 * 1024,
		digest:        "dig-over",
		normalizedB64: oversizedNorm,
	})
	validatedInlineCacheMu.RLock()
	if len(validatedInlineCache) != 0 || validatedInlineCacheBytes != 0 {
		validatedInlineCacheMu.RUnlock()
		t.Fatalf("expected >2 MiB normalizedB64 entry skipped, got len=%d bytes=%d", len(validatedInlineCache), validatedInlineCacheBytes)
	}
	validatedInlineCacheMu.RUnlock()

	// 2. Unmodified metadata-only entry (normalizedB64 == "") with >2 MiB decodedBytes IS cached at 0 retained bytes.
	recordValidatedInlineImage("unmodified-big-png-b64", validatedInlineImageMeta{
		mime:         "image/png",
		decodedBytes: 4 * 1024 * 1024,
		digest:       "dig-unmod",
	})

	// 3. Insert twelve 1.6 MiB normalized entries (19.2 MiB total > 16 MiB cap).
	const entrySize = 1600 * 1024
	for i := 0; i < 12; i++ {
		keyStr := fmt.Sprintf("norm-key-%02d", i)
		payload := fmt.Sprintf("%02d", i) + strings.Repeat("B", entrySize-2)
		recordValidatedInlineImage(keyStr, validatedInlineImageMeta{
			mime:          "image/jpeg",
			decodedBytes:  1200 * 1024,
			digest:        fmt.Sprintf("dig-%02d", i),
			normalizedB64: payload,
		})
	}

	validatedInlineCacheMu.RLock()
	gotBytes := validatedInlineCacheBytes
	_, hasUnmod := validatedInlineCache[hashStringSHA256("unmodified-big-png-b64")]
	_, hasOldest := validatedInlineCache[hashStringSHA256("norm-key-00")]
	_, hasNewest := validatedInlineCache[hashStringSHA256("norm-key-11")]
	validatedInlineCacheMu.RUnlock()

	if gotBytes > maxValidatedInlineCacheNormalizedBytes {
		t.Fatalf("validatedInlineCacheBytes=%d exceeded 16 MiB cap (%d)", gotBytes, maxValidatedInlineCacheNormalizedBytes)
	}
	if !hasUnmod {
		t.Fatal("expected 0-byte unmodified metadata entry to survive byte-cap eviction")
	}
	if hasOldest {
		t.Fatal("expected oldest normalized entry (norm-key-00) to be evicted under 16 MiB cap")
	}
	if !hasNewest {
		t.Fatal("expected newest normalized entry (norm-key-11) to remain cached")
	}
}

func TestW3_02_PDFCMapAndStreamingVectorSkipLexer(t *testing.T) {
	// 1. CMap decode with 1-byte and 2-byte codes, 0 allocs per glyph lookup beyond builder output.
	cmapRaw := []byte("beginbfchar\n<01> <0041>\n<02> <0042>\n<0102> <4E2D>\nendbfchar\nbeginbfrange\n<0010> <0012> <0030>\nendbfrange\n")
	cm := parseCMapStream(cmapRaw)
	if cm == nil || cm.entryCount() != 6 {
		t.Fatalf("expected 6 CMap entries, got %+v", cm)
	}
	decoded, ok := cm.decode([]byte{0x01, 0x02, 0x00, 0x10, 0x00, 0x11, 0x00, 0x12, 0x01, 0x02})
	if !ok || decoded != "中012中" {
		t.Fatalf("unexpected CMap decode result: ok=%v decoded=%q", ok, decoded)
	}

	// 2. Streaming pull lexer skips large non-text vector graphics streams, comments with BT,
	// and preserves Tf font state set BEFORE BT as well as nested escaped literal strings.
	var stream bytes.Buffer
	stream.WriteString("% Comment mentioning BT should be ignored\n")
	stream.WriteString("/F1 12 Tf\n")
	// 1 MiB of vector path operators (m, l, c, re, f, S) outside BT..ET.
	vecChunk := "10.5 20.25 m 30.75 40.5 l 50 60 70 80 90 100 c S\n"
	for stream.Len() < 1024*1024 {
		stream.WriteString(vecChunk)
	}
	stream.WriteString("/BT 0 g\n") // PDF name /BT must not trigger BT
	stream.WriteString("BT\n(First \\(escaped\\) block) Tj\nET\n")
	for i := 0; i < 2000; i++ {
		stream.WriteString(vecChunk)
	}
	stream.WriteString("BT[(Second) -200 (Block) -200 (Works)]TJ ET\n")

	pdf := []byte(fmt.Sprintf("%%PDF-1.4\n1 0 obj\n<< /Length %d >>\nstream\n%s\nendstream\nendobj\n%%%%EOF\n", stream.Len(), stream.String()))
	txt, runes, err := ExtractPDFText(pdf)
	if err != nil {
		t.Fatalf("ExtractPDFText failed: %v", err)
	}
	if runes < 20 || !strings.Contains(txt, "First (escaped) block") || !strings.Contains(txt, "Second Block Works") {
		t.Fatalf("unexpected vector-heavy PDF extraction: runes=%d txt=%q", runes, txt)
	}

	// 3. Font CMap selected via `/F1 12 Tf` OUTSIDE BT..ET still applies inside BT..ET.
	var sb strings.Builder
	rc := 0
	contentWithOuterTf := []byte("/F1 12 Tf\n0 0 100 100 re f\nBT <010200100011> Tj ET\n")
	extractTextFromContentStream(contentWithOuterTf, map[string]*pdfCMap{"F1": cm}, nil, &sb, &rc)
	if got := strings.TrimSpace(sb.String()); got != "中01" {
		t.Fatalf("expected outer Tf font CMap to apply inside BT, got %q", got)
	}
}

func TestW3_02_PDFTaggedLiteralStringBTNotMistakenForOperator(t *testing.T) {
	// (a) Tagged PDF /Figure << /Alt (Diagram: BT antenna layout) >> BDC followed by
	// >500,000 vector tokens and a real BT..ET block must extract ONLY "Actual page text"
	// (neither truncated by maxPDFContentTokens nor leaking /Alt text).
	var stream bytes.Buffer
	stream.WriteString("/Figure << /Alt (Diagram: BT antenna layout) >> BDC\n")
	// 15 tokens per line * 35,000 lines = 525,000 vector tokens (> maxPDFContentTokens=500,000).
	vecLine := "10.5 20.25 m 30.75 40.5 l 50 60 70 80 90 100 c S\n"
	for i := 0; i < 35000; i++ {
		stream.WriteString(vecLine)
	}
	stream.WriteString("EMC\n")
	stream.WriteString("BT /F1 12 Tf (Actual page text) Tj ET\n")

	pdf := []byte(fmt.Sprintf("%%PDF-1.4\n1 0 obj\n<< /Length %d >>\nstream\n%s\nendstream\nendobj\n%%%%EOF\n", stream.Len(), stream.String()))
	txt, _, err := ExtractPDFText(pdf)
	if err != nil {
		t.Fatalf("ExtractPDFText failed: %v", err)
	}
	if txt != "Actual page text" {
		t.Fatalf("expected strictly %q, got %q", "Actual page text", txt)
	}

	// (b) /Alt (2025 BT's) and quote-containing literal strings outside BT..ET must not leak "2025".
	var quoteStream bytes.Buffer
	quoteStream.WriteString("/Figure << /Alt (2025 BT's) /ActualText (See BT (2025)'s and BT (2025)\"s) >> BDC\n")
	quoteStream.WriteString("/Span << /Alt (2025 BT) /Note (2025)' >> BDC\n")
	quoteStream.WriteString("% comment with unmatched ( and BT on same line\n")
	quoteStream.WriteString("/Span << /Alt (100% BT inside and escaped \\) BT still inside) >> BDC\n")
	quoteStream.WriteString("/Span << /Alt (path C:\\\\)BT /F1 12 Tf (Clean body text only) Tj ET\n")

	quotePDF := []byte(fmt.Sprintf("%%PDF-1.4\n1 0 obj\n<< /Length %d >>\nstream\n%s\nendstream\nendobj\n%%%%EOF\n", quoteStream.Len(), quoteStream.String()))
	gotQuote, _, err := ExtractPDFText(quotePDF)
	if err != nil {
		t.Fatalf("ExtractPDFText quote case failed: %v", err)
	}
	if strings.Contains(gotQuote, "2025") {
		t.Fatalf("expected /Alt literal string text '2025' not to leak, got %q", gotQuote)
	}
	if gotQuote != "Clean body text only" {
		t.Fatalf("expected strictly %q, got %q", "Clean body text only", gotQuote)
	}
}

type errOnlyLogWriter struct{ err error }

func (w errOnlyLogWriter) Write(p []byte) (int, error) { return 0, w.err }

func TestW3_05_GatewayLogWriteAndFlushErrorRecovery(t *testing.T) {
	origLog, origTmp, origMax := GatewayLogFile, TmpLogFile, LogMaxBytes
	origInterval := logFlushInterval
	t.Cleanup(func() {
		FlushLogs()
		logBufferedInTest.Store(false)
		logMu.Lock()
		closeGatewayLogLocked()
		closeTmpLogLocked()
		logStdoutWriterOverride = nil
		logFlushInterval = origInterval
		logMu.Unlock()
		GatewayLogFile, TmpLogFile, LogMaxBytes = origLog, origTmp, origMax
		gwcfg.Reload()
	})

	dir := t.TempDir()
	GatewayLogFile = filepath.Join(dir, "logs", "gateway.log")
	TmpLogFile = ""
	LogMaxBytes = 20 * 1024 * 1024

	logMu.Lock()
	closeGatewayLogLocked()
	closeTmpLogLocked()
	logStdoutWriterOverride = func(string) {}
	logFlushInterval = 5 * time.Second
	logMu.Unlock()
	logBufferedInTest.Store(false)

	// Establish healthy initial handle and writer.
	LogEvent("INIT_OK", "initial healthy line", nil)
	logMu.Lock()
	if logFileWriter == nil || logFileHandle == nil {
		logMu.Unlock()
		t.Fatal("expected gateway log writer and handle to be open after INIT_OK")
	}
	// (1) Inject a Flush error during writeGatewayLogLocked by closing underlying fd.
	_ = logFileHandle.Close()
	logMu.Unlock()

	LogEvent("FLUSH_ERR_TRIGGER", "triggers flush failure on closed fd", nil)
	logMu.Lock()
	if logFileWriter != nil || logFileHandle != nil {
		logMu.Unlock()
		t.Fatal("expected writeGatewayLogLocked flush error to reset logFileWriter/logFileHandle via closeGatewayLogLocked")
	}
	logMu.Unlock()

	// Subsequent LogEvent must reopen cleanly and write to disk.
	LogEvent("RECOVERED_AFTER_FLUSH_ERR", "back online after flush err", nil)
	data, err := os.ReadFile(GatewayLogFile)
	if err != nil || !strings.Contains(string(data), "RECOVERED_AFTER_FLUSH_ERR") {
		t.Fatalf("expected recovery after flush error, err=%v data=%q", err, string(data))
	}

	// (2) Inject a WriteString error during writeGatewayLogLocked via tiny failing bufio.Writer.
	logMu.Lock()
	logFileWriter = bufio.NewWriterSize(errOnlyLogWriter{err: errors.New("simulated ENOSPC")}, 16)
	logMu.Unlock()

	LogEvent("WRITE_ERR_TRIGGER", "payload longer than 16 bytes triggers immediate WriteString error", nil)
	logMu.Lock()
	if logFileWriter != nil || logFileHandle != nil {
		logMu.Unlock()
		t.Fatal("expected writeGatewayLogLocked WriteString error to reset logFileWriter/logFileHandle via closeGatewayLogLocked")
	}
	logMu.Unlock()

	LogEvent("RECOVERED_AFTER_WRITE_ERR", "back online after write err", nil)
	data, err = os.ReadFile(GatewayLogFile)
	if err != nil || !strings.Contains(string(data), "RECOVERED_AFTER_WRITE_ERR") {
		t.Fatalf("expected recovery after WriteString error, err=%v data=%q", err, string(data))
	}

	// (3) Inject a Flush error during flushWritersOnlyLocked in buffered mode.
	logBufferedInTest.Store(true)
	LogEvent("BUFFERED_PENDING", "stays buffered until FlushLogs", nil)
	logMu.Lock()
	if logFileWriter == nil || logFileWriter.Buffered() == 0 {
		logMu.Unlock()
		t.Fatal("expected BUFFERED_PENDING to remain buffered before FlushLogs")
	}
	_ = logFileHandle.Close()
	logMu.Unlock()

	FlushLogs()
	logMu.Lock()
	if logFileWriter != nil || logFileHandle != nil {
		logMu.Unlock()
		t.Fatal("expected flushWritersOnlyLocked error to reset logFileWriter/logFileHandle via closeGatewayLogLocked")
	}
	logMu.Unlock()

	LogEvent("RECOVERED_AFTER_BUFFERED_FLUSH_ERR", "back online after buffered flush err", nil)
	FlushLogs()
	data, err = os.ReadFile(GatewayLogFile)
	if err != nil || !strings.Contains(string(data), "RECOVERED_AFTER_BUFFERED_FLUSH_ERR") {
		t.Fatalf("expected recovery after buffered flush error, err=%v data=%q", err, string(data))
	}
}

func TestW3_05_BufferedLogEventPersistentTmpAndChildStdout(t *testing.T) {
	origLog, origTmp, origMax := GatewayLogFile, TmpLogFile, LogMaxBytes
	origInterval, origStatInt := logFlushInterval, tmpLogStatInterval
	t.Cleanup(func() {
		FlushLogs()
		logBufferedInTest.Store(false)
		logMu.Lock()
		closeGatewayLogLocked()
		closeTmpLogLocked()
		logStdoutWriterOverride = nil
		logFlushInterval = origInterval
		tmpLogStatInterval = origStatInt
		logMu.Unlock()
		GatewayLogFile, TmpLogFile, LogMaxBytes = origLog, origTmp, origMax
		gwcfg.Reload()
	})

	dir := t.TempDir()
	GatewayLogFile = filepath.Join(dir, "logs", "gateway.log")
	TmpLogFile = filepath.Join(dir, "tmp", "gateway.log")
	LogMaxBytes = 20 * 1024 * 1024

	// Enable buffered mode with short 60ms flush timer for deterministic fast testing.
	logMu.Lock()
	closeGatewayLogLocked()
	closeTmpLogLocked()
	logFlushInterval = 60 * time.Millisecond
	tmpLogStatInterval = 20 * time.Millisecond
	logMu.Unlock()
	logBufferedInTest.Store(true)

	// 1. Info event buffers in memory and flushes via timer.
	LogEvent("INFO_BUF", "Bearer secret-msg-123", map[string]any{"api_key": "meta-secret-456", "seq": 1})
	rawImmediate, _ := os.ReadFile(GatewayLogFile)
	if strings.Contains(string(rawImmediate), "INFO_BUF") {
		t.Fatalf("expected normal INFO_BUF event to remain buffered before timer flush")
	}

	deadline := time.Now().Add(1500 * time.Millisecond)
	var flushed string
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(GatewayLogFile); err == nil && strings.Contains(string(b), "INFO_BUF") {
			flushed = string(b)
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !strings.Contains(flushed, "INFO_BUF") {
		t.Fatalf("expected INFO_BUF to flush via timer, got %q", flushed)
	}
	if strings.Contains(flushed, "secret-msg-123") || strings.Contains(flushed, "meta-secret-456") {
		t.Fatalf("secrets leaked in buffered log: %q", flushed)
	}

	// 2. Urgent ERROR event flushes immediately without waiting for timer.
	LogEvent("HTTP_ERROR", "urgent failure", map[string]any{"code": 500})
	rawUrgent, err := os.ReadFile(GatewayLogFile)
	if err != nil || !strings.Contains(string(rawUrgent), "HTTP_ERROR") {
		t.Fatalf("expected HTTP_ERROR to flush immediately, err=%v content=%q", err, string(rawUrgent))
	}

	// 3. Persistent TmpLogFile handle reuses same *os.File across calls and reopens after unlink.
	logMu.Lock()
	firstHandle := tmpLogFileHandle
	logMu.Unlock()
	if firstHandle == nil {
		t.Fatal("expected persistent tmpLogFileHandle to be open")
	}
	LogEvent("TMP_REUSE", "second line", nil)
	logMu.Lock()
	secondHandle := tmpLogFileHandle
	logMu.Unlock()
	if secondHandle != firstHandle {
		t.Fatal("expected TmpLogFile to reuse persistent *os.File handle")
	}
	FlushLogBuffer()

	// Unlink TmpLogFile and wait past tmpLogStatInterval -> should reopen cleanly.
	if err := os.Remove(TmpLogFile); err != nil {
		t.Fatal(err)
	}
	time.Sleep(35 * time.Millisecond)
	LogEvent("TMP_REOPEN", "after unlink", nil)
	FlushLogs()
	reopenedBytes, err := os.ReadFile(TmpLogFile)
	if err != nil || !strings.Contains(string(reopenedBytes), "TMP_REOPEN") {
		t.Fatalf("expected TmpLogFile to reopen after external unlink, err=%v data=%q", err, string(reopenedBytes))
	}

	// 4. Supervised child account worker suppresses duplicate stdout when file log is active,
	// and falls back to stdout when GatewayLogFile == "".
	var stdoutMu sync.Mutex
	var stdoutBuf strings.Builder
	logMu.Lock()
	logStdoutWriterOverride = func(s string) {
		stdoutMu.Lock()
		stdoutBuf.WriteString(s)
		stdoutMu.Unlock()
	}
	logMu.Unlock()

	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "1")
	gwcfg.Reload()

	LogEvent("CHILD_FILE_ONLY", "should not mirror to stdout", nil)
	FlushLogs()
	stdoutMu.Lock()
	gotChildWithFile := stdoutBuf.String()
	stdoutBuf.Reset()
	stdoutMu.Unlock()
	if strings.Contains(gotChildWithFile, "CHILD_FILE_ONLY") {
		t.Fatalf("expected child worker with active GatewayLogFile to suppress stdout mirroring, got %q", gotChildWithFile)
	}

	GatewayLogFile = ""
	LogEvent("CHILD_STDOUT_ONLY", "must write to stdout when file disabled", nil)
	stdoutMu.Lock()
	gotChildStdoutOnly := stdoutBuf.String()
	stdoutMu.Unlock()
	if !strings.Contains(gotChildStdoutOnly, "CHILD_STDOUT_ONLY") {
		t.Fatalf("expected child worker in stdout-only mode to write to stdout, got %q", gotChildStdoutOnly)
	}
}

func BenchmarkW3_02_DecodeBoundedBase64_Canonical256KB(b *testing.B) {
	raw := bytes.Repeat([]byte{0x89, 0x50, 0x4e, 0x47, 0x11, 0x22, 0x33}, 38000)
	enc := base64.StdEncoding.EncodeToString(raw)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, _, err := decodeBoundedBase64(enc, 1024*1024, 413, "img", "image"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW3_02_PDFVectorHeavyExtract(b *testing.B) {
	var stream bytes.Buffer
	vec := "10.5 20.25 m 30.75 40.5 l 50 60 70 80 90 100 c S\n"
	for stream.Len() < 512*1024 {
		stream.WriteString(vec)
	}
	stream.WriteString("BT /F1 12 Tf (Quarterly Revenue Summary 2026) Tj ET\n")
	pdf := []byte(fmt.Sprintf("%%PDF-1.4\n1 0 obj\n<< /Length %d >>\nstream\n%s\nendstream\nendobj\n%%%%EOF\n", stream.Len(), stream.String()))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, runes, err := ExtractPDFText(pdf); err != nil || runes == 0 {
			b.Fatalf("extract failed: err=%v runes=%d", err, runes)
		}
	}
}
