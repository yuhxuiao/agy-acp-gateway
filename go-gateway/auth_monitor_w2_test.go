package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
	"agy-acp-gateway-go/internal/dashboard"
)

func referenceRawJSONLikelyContainsMediaRelay(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	low := bytes.ToLower(raw)
	markers := [][]byte{
		[]byte(`"application/pdf`),
		[]byte(`data:application/pdf`),
		[]byte(`"audio/`),
		[]byte(`data:audio/`),
		[]byte(`"video/`),
		[]byte(`data:video/`),
		[]byte(`"input_audio"`),
		[]byte(`"input_file"`),
		[]byte(`"audio_url"`),
		[]byte(`"video_url"`),
		[]byte(`"type":"audio"`),
		[]byte(`"type": "audio"`),
		[]byte(`"type":"video"`),
		[]byte(`"type": "video"`),
	}
	for _, m := range markers {
		if bytes.Contains(low, m) {
			return true
		}
	}
	return false
}

func TestW2_RawJSONLikelyContainsMediaRelayParityAndZeroAlloc(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"empty", ""},
		{"short", `"aud"`},
		{"plain_text", `{"model":"gemini-4-neon","messages":[{"role":"user","content":"hello world"}]}`},
		{"image_only", `{"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}]}]}`},
		{"near_miss_two_spaces", `{"type":  "audio"}`},
		{"near_miss_prefix", `{"mime":"application/json","note":"data:text/plain;base64,AA=="}`},
		{"pdf_lower", `{"media_type":"application/pdf","data":"AAAA"}`},
		{"pdf_upper", `{"media_type":"APPLICATION/PDF","data":"AAAA"}`},
		{"data_pdf_mixed", `{"url":"DaTa:ApPlIcAtIoN/PdF;base64,AAAA"}`},
		{"audio_slash", `{"mime":"audio/mpeg"}`},
		{"audio_slash_upper", `{"mime":"AUDIO/WAV"}`},
		{"data_audio", `{"url":"DATA:AUDIO/mp3;base64,AAAA"}`},
		{"video_slash", `{"mime":"video/mp4"}`},
		{"video_slash_mixed", `{"mime":"ViDeO/webm"}`},
		{"data_video", `{"url":"data:ViDeO/mp4;base64,AAAA"}`},
		{"input_audio", `{"type":"INPUT_AUDIO","input_audio":{"data":"AA"}}`},
		{"input_file", `{"type":"input_file","file_data":"AA"}`},
		{"audio_url", `{"type":"AUDIO_URL"}`},
		{"video_url", `{"type":"video_url"}`},
		{"type_audio_compact", `{"TYPE":"AUDIO"}`},
		{"type_audio_spaced", `{"Type": "Audio"}`},
		{"type_video_compact", `{"type":"video"}`},
		{"type_video_spaced", `{"type": "VIDEO"}`},
		{"overlapping_quotes", `""AUDIO/wav`},
		{"overlapping_d", `dDaTa:AuDiO/ogg`},
		{"tail_exact_match", strings.Repeat("x", 1024) + `"video/`},
		{"large_no_media", `{"messages":[{"role":"user","content":"` + strings.Repeat("ABCDEFGHabcdefgh0123456789+/", 32768) + `"}]}`},
		{"large_tail_media", `{"messages":[{"role":"user","content":"` + strings.Repeat("ABCDEFGHabcdefgh0123456789+/", 32768) + `"}],"extra":"DATA:APPLICATION/PDF;base64,AA=="}`},
	}

	for _, tc := range cases {
		raw := []byte(tc.raw)
		want := referenceRawJSONLikelyContainsMediaRelay(raw)
		got := rawJSONLikelyContainsMediaRelay(raw)
		if got != want {
			t.Fatalf("case %q: rawJSONLikelyContainsMediaRelay=%v, want %v", tc.name, got, want)
		}
	}

	largeNoMedia := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("deadbeefDEADBEEF0123456789", 16384) + `"}]}`)
	allocs := testing.AllocsPerRun(50, func() {
		if rawJSONLikelyContainsMediaRelay(largeNoMedia) {
			t.Fatal("unexpected media match")
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/op for rawJSONLikelyContainsMediaRelay, got %.2f", allocs)
	}
}

func BenchmarkW2_RawJSONLikelyContainsMediaRelay(b *testing.B) {
	payload := []byte(`{"messages":[{"role":"user","content":"` + strings.Repeat("ABCDEFGHabcdefgh0123456789+/", 36000) + `"}]}`)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if rawJSONLikelyContainsMediaRelay(payload) {
			b.Fatal("unexpected match")
		}
	}
}

func gzipBytesForTest(t *testing.T, raw []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("gzip write failed: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("gzip close failed: %v", err)
	}
	return buf.Bytes()
}

func TestW2_ReadBoundedRequestBodyGzipZipBombAndPrealloc(t *testing.T) {
	t.Run("PlainBodyWithinAndOverLimit", func(t *testing.T) {
		payload := []byte(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"hello"}]}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(payload))
		req.ContentLength = int64(len(payload))
		got, err := readBoundedRequestBody(httptest.NewRecorder(), req, 1024)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("body mismatch: got %q want %q", got, payload)
		}

		overReq := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(bytes.Repeat([]byte("a"), 2048)))
		_, err = readBoundedRequestBody(httptest.NewRecorder(), overReq, 1024)
		var maxErr *http.MaxBytesError
		if !errors.As(err, &maxErr) {
			t.Fatalf("expected *http.MaxBytesError, got %v", err)
		}
	})

	t.Run("GzipDecompressStripsHeaderAndReusesPool", func(t *testing.T) {
		for _, enc := range []string{"gzip", "GZIP", "x-gzip"} {
			payload := []byte(`{"model":"gemini-4-neon","padding":"` + strings.Repeat("hello-world-", 500) + `"}`)
			gz := gzipBytesForTest(t, payload)
			req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(gz))
			req.ContentLength = int64(len(gz))
			req.Header.Set("Content-Encoding", enc)

			got, err := readBoundedRequestBody(httptest.NewRecorder(), req, 64<<10)
			if err != nil {
				t.Fatalf("enc=%q: unexpected err: %v", enc, err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("enc=%q: decompressed mismatch (got len=%d want len=%d)", enc, len(got), len(payload))
			}
			if gotEnc := req.Header.Get("Content-Encoding"); gotEnc != "" {
				t.Fatalf("enc=%q: expected Content-Encoding stripped after decompression, got %q", enc, gotEnc)
			}
		}
	})

	t.Run("GzipExactLimitSucceedsAndPlusOneRejects", func(t *testing.T) {
		const limit int64 = 4096
		exact := bytes.Repeat([]byte("Z"), int(limit))
		gzExact := gzipBytesForTest(t, exact)
		reqExact := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(gzExact))
		reqExact.Header.Set("Content-Encoding", "gzip")
		got, err := readBoundedRequestBody(httptest.NewRecorder(), reqExact, limit)
		if err != nil || len(got) != int(limit) {
			t.Fatalf("exact-limit gzip failed: len=%d err=%v", len(got), err)
		}

		// Zip-bomb: ~2 KiB compressed expanding to 2 MiB against 4 KiB limit.
		bomb := bytes.Repeat([]byte("A"), 2<<20)
		gzBomb := gzipBytesForTest(t, bomb)
		if int64(len(gzBomb)) >= limit {
			t.Fatalf("expected compressed zip-bomb (%d) < limit (%d)", len(gzBomb), limit)
		}
		reqBomb := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(gzBomb))
		reqBomb.ContentLength = int64(len(gzBomb))
		reqBomb.Header.Set("Content-Encoding", "gzip")
		_, err = readBoundedRequestBody(httptest.NewRecorder(), reqBomb, limit)
		var maxErr *http.MaxBytesError
		if !errors.As(err, &maxErr) {
			t.Fatalf("zip-bomb must fail with *http.MaxBytesError, got %T %v", err, err)
		}
		if maxErr.Limit != limit {
			t.Fatalf("MaxBytesError.Limit = %d, want %d", maxErr.Limit, limit)
		}
	})

	t.Run("MalformedGzipReturnsNonMaxBytesError", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader("not-valid-gzip-stream"))
		req.Header.Set("Content-Encoding", "gzip")
		_, err := readBoundedRequestBody(httptest.NewRecorder(), req, 4096)
		if err == nil {
			t.Fatal("expected error for malformed gzip")
		}
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			t.Fatalf("malformed gzip must not return MaxBytesError, got %v", err)
		}
	})

	t.Run("PreallocCapBounded", func(t *testing.T) {
		if got := computeBodyPreallocCap(16<<20, 32<<20); got != int(maxBodyPreallocBytes)+1 {
			t.Fatalf("prealloc cap for 16MiB body = %d, want %d", got, maxBodyPreallocBytes+1)
		}
		if got := computeBodyPreallocCap(4096, 32<<20); got != 4097 {
			t.Fatalf("prealloc cap for 4KiB body = %d, want 4097", got)
		}
		if got := computeBodyPreallocCap(10<<20, 1024); got != 1025 {
			t.Fatalf("prealloc cap clamped to maxBytes = %d, want 1025", got)
		}
	})
}

func TestW2_SinglePassAuthAndAtomicClientKeyStore(t *testing.T) {
	t.Setenv("AGY_CLIENT_KEYS_FILE", filepath.Join(t.TempDir(), "client_keys.json"))
	t.Setenv("AGY_API_KEYS", "master-w2-secret")
	t.Setenv("AGY_DASHBOARD_PASSWORD", "admin-w2-pass")
	gwcfg.Reload()
	prevKeys := apiKeys
	prevErr := authConfigErr
	prevDash := dashboardCreds
	apiKeys = loadAPIKeys()
	GlobalClientKeys.ResetForTest()
	t.Cleanup(func() {
		apiKeys = prevKeys
		authConfigErr = prevErr
		dashboardCreds = prevDash
		GlobalClientKeys.ResetForTest()
		gwcfg.Reload()
	})

	rec, plain, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:          "w2-client",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"gemini-4-neon"},
	})
	if err != nil {
		t.Fatalf("Create client key failed: %v", err)
	}

	// 1. dashboardPasswordMatches short-circuits client keys with 0 allocs and rejects dashboard password on API.
	if dashboardPasswordMatches(plain) {
		t.Fatal("dashboardPasswordMatches must return false for client key")
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if dashboardPasswordMatches(plain) {
			t.Fatal("unexpected match")
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs for dashboardPasswordMatches short-circuit on client key, got %.2f", allocs)
	}
	if !dashboardPasswordMatches("admin-w2-pass") {
		t.Fatal("expected dashboardPasswordMatches to accept configured dashboard password")
	}
	rrDash := httptest.NewRecorder()
	reqDash := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	reqDash.Header.Set("Authorization", "Bearer admin-w2-pass")
	if checkAPIAuth(rrDash, reqDash) {
		t.Fatal("dashboard password must be rejected on data plane")
	}

	// 2. Single-pass checkAPIAuth attaches *resolvedCallerAuth to r.Context() and records lastUsed.
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"gemini-4-neon","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+plain)
	rr := httptest.NewRecorder()
	if !checkAPIAuth(rr, req) {
		t.Fatalf("expected checkAPIAuth to allow valid client key, status=%d body=%s", rr.Code, rr.Body.String())
	}
	resolved := resolvedCallerAuthFromContext(req.Context())
	if resolved == nil {
		t.Fatal("expected *resolvedCallerAuth attached to r.Context() by checkAPIAuth")
	}
	if !resolved.hasClientKey || resolved.clientKey.ID != rec.ID || resolved.kind != callerAuthClientKey {
		t.Fatalf("unexpected resolvedCallerAuth: %+v", resolved)
	}
	if resolved.scopeDigest != rec.Hash[:8] {
		t.Fatalf("scopeDigest = %q, want %q", resolved.scopeDigest, rec.Hash[:8])
	}
	if GlobalClientKeys.LastUsed(rec.ID).IsZero() {
		t.Fatal("expected LastUsed to be recorded on Match")
	}

	// 3. Downstream clientKeyForRequest & requestKey read from context with 0 allocs.
	if allocs := testing.AllocsPerRun(50, func() {
		ck, ok := clientKeyForRequest(req)
		if !ok || ck.ID != rec.ID {
			t.Fatal("clientKeyForRequest mismatch")
		}
		if requestKey(req) != plain {
			t.Fatal("requestKey mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs for context-backed clientKeyForRequest + requestKey, got %.2f", allocs)
	}

	// 4. enforceClientKeyModelAllowlist caches routing hints without pinning rawBody past clearPreReadBody.
	req2, ok := enforceClientKeyModelAllowlist(httptest.NewRecorder(), req)
	if !ok {
		t.Fatal("expected allowed model to pass enforceClientKeyModelAllowlist")
	}
	hints, hasCached := cachedRoutingHintsFromContext(req2)
	if !hasCached || hints.canonicalModel != "gemini-4-neon" || len(hints.rawBody) == 0 {
		t.Fatalf("expected cached routing hints with re-hydrated rawBody, got hasCached=%v hints=%+v", hasCached, hints)
	}
	clearPreReadBody(req2)
	hintsAfterClear, hasCachedAfter := cachedRoutingHintsFromContext(req2)
	if !hasCachedAfter || hintsAfterClear.rawBody != nil {
		t.Fatalf("expected cached routing hints rawBody to be nil after clearPreReadBody, got len=%d", len(hintsAfterClear.rawBody))
	}

	// 5. checkAPIAuthWithRequest returns derived request without mutating original.
	origReq := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	origReq.Header.Set("x-api-key", "master-w2-secret")
	nextReq, ok := checkAPIAuthWithRequest(httptest.NewRecorder(), origReq)
	if !ok {
		t.Fatal("expected master key to pass checkAPIAuthWithRequest")
	}
	if resolvedCallerAuthFromContext(origReq.Context()) != nil {
		t.Fatal("expected checkAPIAuthWithRequest to leave original request context untouched")
	}
	mAuth := resolvedCallerAuthFromContext(nextReq.Context())
	if mAuth == nil || !mAuth.isMaster || mAuth.kind != callerAuthMaster {
		t.Fatalf("unexpected master resolvedCallerAuth: %+v", mAuth)
	}

	// 6. Atomic Update preserves LastUsed; SetEnabled(false) immediately blocks Match; Delete removes key.
	luBefore := GlobalClientKeys.LastUsed(rec.ID)
	if _, err := GlobalClientKeys.Update(ClientKeyInput{
		ID:            rec.ID,
		Name:          "w2-client-renamed",
		Scope:         ClientKeyScopeGlobal,
		AllowedModels: []string{"gemini-4-neon", "gemini-4-hydrogen"},
	}); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	if !GlobalClientKeys.LastUsed(rec.ID).Equal(luBefore) {
		t.Fatalf("expected Update to preserve LastUsed (%v vs %v)", GlobalClientKeys.LastUsed(rec.ID), luBefore)
	}
	if _, err := GlobalClientKeys.SetEnabled(rec.ID, false); err != nil {
		t.Fatalf("SetEnabled(false) failed: %v", err)
	}
	if _, ok := GlobalClientKeys.Match(plain); ok {
		t.Fatal("disabled key must not match")
	}
	if _, ok := GlobalClientKeys.Lookup(plain); !ok {
		t.Fatal("disabled key must still be visible to Lookup")
	}
	if _, err := GlobalClientKeys.SetEnabled(rec.ID, true); err != nil {
		t.Fatalf("SetEnabled(true) failed: %v", err)
	}
	if _, ok := GlobalClientKeys.Match(plain); !ok {
		t.Fatal("re-enabled key must match")
	}

	// 7. Concurrent lock-free reads + atomic writes race test.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = GlobalClientKeys.Match(plain)
					_, _ = GlobalClientKeys.MatchReadOnly(plain)
					_ = GlobalClientKeys.HasAny()
					_ = GlobalClientKeys.LoadError()
					_ = GlobalClientKeys.LastUsed(rec.ID)
					_ = GlobalClientKeys.List()
				}
			}
		}()
	}
	for i := 0; i < 10; i++ {
		created, _, cErr := GlobalClientKeys.Create(ClientKeyInput{Name: fmt.Sprintf("stress-%d", i), Scope: ClientKeyScopeGlobal})
		if cErr != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("concurrent Create failed: %v", cErr)
		}
		if dErr := GlobalClientKeys.Delete(created.ID); dErr != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("concurrent Delete failed: %v", dErr)
		}
	}
	close(stop)
	wg.Wait()

	if err := GlobalClientKeys.Delete(rec.ID); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, ok := GlobalClientKeys.Lookup(plain); ok {
		t.Fatal("deleted key must not be found")
	}
	if !GlobalClientKeys.LastUsed(rec.ID).IsZero() {
		t.Fatal("deleted key must not report LastUsed")
	}
}

func TestW2_MonitorTripMtimeGateAndColdFileSkip(t *testing.T) {
	resetMonitorTripsForTest()
	t.Cleanup(resetMonitorTripsForTest)

	dir := t.TempDir()
	now := time.Now().Truncate(time.Second)

	// Populate 50 historical cold files (> 24h old) and 1 active file.
	for i := 0; i < 50; i++ {
		oldTs := now.Add(-time.Duration(25+i) * time.Hour)
		name := fmt.Sprintf("acp-worker-%s-%d.log", oldTs.Format("20060102_150405"), 1000+i)
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("old noise\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, oldTs, oldTs)
	}
	activeName := fmt.Sprintf("acp-worker-%s-9999.log", now.Format("20060102_150405"))
	activePath := filepath.Join(dir, activeName)
	if err := os.WriteFile(activePath, []byte("initial line\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Initial startup scan runs ReadDir once and skips de.Info() on all 50 cold files.
	if !scanMonitorTripAccountWithActivity("acc-w2", dir, now, false) {
		t.Fatal("expected initial scan to execute os.ReadDir")
	}
	if got := monitorTripFileStatCalls.Load(); got != 1 {
		t.Fatalf("expected 1 de.Info() stat call (only active file, 50 cold files skipped by filename ts), got %d", got)
	}

	// 2. Subsequent idle scan with unchanged dir mtime skips os.ReadDir completely.
	readDirsBefore := monitorTripReadDirCalls.Load()
	if scanMonitorTripAccountWithActivity("acc-w2", dir, now.Add(3*time.Second), false) {
		t.Fatal("expected idle scan with unchanged dir mtime to skip os.ReadDir")
	}
	if monitorTripReadDirCalls.Load() != readDirsBefore {
		t.Fatal("os.ReadDir counter incremented despite mtime gate skip")
	}
	if monitorTripSkippedReadDirCalls.Load() < 1 {
		t.Fatal("expected monitorTripSkippedReadDirCalls >= 1")
	}

	// 3. In-flight activity bypasses mtime gate (existing file may be appended) while still skipping 50 cold files.
	statsBefore := monitorTripFileStatCalls.Load()
	if !scanMonitorTripAccountWithActivity("acc-w2", dir, now.Add(6*time.Second), true) {
		t.Fatal("expected active inFlight scan to run os.ReadDir")
	}
	if gotDelta := monitorTripFileStatCalls.Load() - statsBefore; gotDelta != 1 {
		t.Fatalf("expected active scan to stat only 1 active file (50 cold cached), got %d", gotDelta)
	}

	// 4. Append a 429 monitor trip to existing active file (dir mtime unchanged) as inFlight drops to 0.
	// The post-activity drain scan MUST run once and catch the trip; the scan after that skips ReadDir.
	tsFail := now.Add(7 * time.Second)
	failLine := fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000    1 runner.go:957] Monitor sir_flash_lite FINISHED: triggered=false, reason=\"Failed: ResourceExhausted HTTP 429 Your quota will reset after 1h20m0s.\", duration=1ms\n",
		int(tsFail.Month()), tsFail.Day(), tsFail.Hour(), tsFail.Minute(), tsFail.Second())
	f, err := os.OpenFile(activePath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(failLine)
	_ = f.Close()

	if !scanMonitorTripAccountWithActivity("acc-w2", dir, now.Add(9*time.Second), false) {
		t.Fatal("expected post-activity drain scan to execute os.ReadDir")
	}
	if until := MonitorTripUntil("acc-w2", now.Add(9*time.Second)); until.IsZero() {
		t.Fatal("expected post-activity drain scan to detect 429 trip")
	}
	if scanMonitorTripAccountWithActivity("acc-w2", dir, now.Add(12*time.Second), false) {
		t.Fatal("expected subsequent idle scan after drain to skip os.ReadDir")
	}

	// 5. Creating a new log file updates dir mtime -> idle scan detects mtime change and runs ReadDir.
	futureMod := now.Add(20 * time.Second)
	newLogPath := filepath.Join(dir, fmt.Sprintf("acp-worker-%s-10000.log", futureMod.Format("20060102_150405")))
	if err := os.WriteFile(newLogPath, []byte("new worker line\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(dir, futureMod, futureMod)
	if !scanMonitorTripAccountWithActivity("acc-w2", dir, futureMod, false) {
		t.Fatal("expected idle scan to run os.ReadDir after dir mtime changed")
	}
}

func TestW2_MonitorBudgetIdleSkipsDiskPersist(t *testing.T) {
	resetMonitorTripsForTest()
	t.Cleanup(resetMonitorTripsForTest)

	stateDir := t.TempDir()
	LoadMonitorStateFromDir(stateDir)
	stateFile := filepath.Join(stateDir, monitorTripsFileName)

	base := time.Now().UTC().Truncate(time.Second)
	// Repeated idle syncs with logCalls == 0, a.logCalls5h == 0, !hadActiveWindow must NOT write disk.
	syncMonitorBudgetIdle("acc-idle", 0, base, base)
	syncMonitorBudgetIdle("acc-idle", 0, base.Add(time.Minute), base.Add(time.Minute))
	syncMonitorBudgetIdle("acc-idle", 0, base.Add(2*time.Minute), base.Add(2*time.Minute))
	if _, err := os.Stat(stateFile); !os.IsNotExist(err) {
		t.Fatalf("expected monitor-trips.json not to be written during idle zero-call sync, stat err=%v", err)
	}

	// Active window transitioning to idle MUST persist state.
	resetTime := base.Add(4 * time.Hour).Format(time.RFC3339)
	SyncMonitorBudgetCalls("acc-idle", 12, resetTime, base.Add(3*time.Minute))
	// Advance past debounce window so idle transition persist writes immediately.
	syncMonitorBudgetIdle("acc-idle", 0, base.Add(4*time.Minute), base.Add(4*time.Minute))
	if _, err := os.Stat(stateFile); err != nil {
		t.Fatalf("expected monitor-trips.json to be persisted when active window transitions to idle, err=%v", err)
	}
}

func TestW2_DashboardHTMLAssetsAndOpenRestyConfig(t *testing.T) {
	raw, gz, etag := DashboardHTMLAssets()
	if len(raw) == 0 || len(gz) == 0 || etag == "" {
		t.Fatalf("expected non-empty DashboardHTMLAssets, got raw=%d gz=%d etag=%q", len(raw), len(gz), etag)
	}
	wantHTML := RenderDashboardHTML()
	if string(raw) != wantHTML {
		t.Fatal("DashboardHTMLAssets raw bytes do not match RenderDashboardHTML()")
	}
	wantETag := `"` + DashboardBuildID() + `"`
	if etag != wantETag {
		t.Fatalf("ETag = %q, want %q", etag, wantETag)
	}
	if len(gz) >= len(raw) {
		t.Fatalf("expected gzipped dashboard (%d) to be smaller than raw (%d)", len(gz), len(raw))
	}

	// Verify gzip round-trip matches raw bytes identically.
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		t.Fatalf("gzip.NewReader failed: %v", err)
	}
	unzipped, err := io.ReadAll(zr)
	_ = zr.Close()
	if err != nil {
		t.Fatalf("gunzip read failed: %v", err)
	}
	if !bytes.Equal(unzipped, raw) {
		t.Fatal("gunzipped dashboard HTML does not match raw bytes")
	}

	// Verify package main and internal/dashboard share identical cached assets with 0 allocs.
	dRaw, dGz, dETag := dashboard.DashboardHTMLAssets()
	if !bytes.Equal(dRaw, raw) || !bytes.Equal(dGz, gz) || dETag != etag {
		t.Fatal("package main DashboardHTMLAssets and internal/dashboard.DashboardHTMLAssets diverged")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		r, g, e := DashboardHTMLAssets()
		if len(r) == 0 || len(g) == 0 || e == "" {
			t.Fatal("empty asset")
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op for DashboardHTMLAssets(), got %.2f", allocs)
	}

	// Verify deploy/openresty-acp.conf directives.
	confPath := filepath.Join("..", "deploy", "openresty-acp.conf")
	confBytes, err := os.ReadFile(confPath)
	if err != nil {
		t.Fatalf("read %s failed: %v", confPath, err)
	}
	conf := string(confBytes)
	for _, want := range []string{
		"upstream agy_dash",
		"server 127.0.0.1:18891;",
		"keepalive 8;",
		"proxy_pass http://agy_dash/;",
		"proxy_set_header Host $http_host;",
		"proxy_http_version 1.1;",
		`proxy_set_header Connection "";`,
		"proxy_buffering on;",
		"gzip on;",
		"gzip_types application/json text/html text/plain text/css application/javascript;",
	} {
		if !strings.Contains(conf, want) {
			t.Fatalf("deploy/openresty-acp.conf missing directive %q", want)
		}
	}
	// Ensure valid JSON check doesn't fail anywhere (sanity).
	var js map[string]any
	if err := json.Unmarshal([]byte(`{"ok":true}`), &js); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkW2_ClientKeySnapshotMatch(b *testing.B) {
	b.Setenv("AGY_CLIENT_KEYS_FILE", filepath.Join(b.TempDir(), "client_keys.json"))
	gwcfg.Reload()
	GlobalClientKeys.ResetForTest()
	b.Cleanup(func() {
		GlobalClientKeys.ResetForTest()
		gwcfg.Reload()
	})
	_, plain, err := GlobalClientKeys.Create(ClientKeyInput{
		Name:  "bench-key",
		Scope: ClientKeyScopeGlobal,
	})
	if err != nil {
		b.Fatalf("Create failed: %v", err)
	}
	snap := GlobalClientKeys.loadSnapshot()
	nowUnix := time.Now().Unix()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entry, ok := snap.lookupEntry(plain)
		if !ok || !entry.key.Enabled {
			b.Fatal("expected Match true")
		}
		entry.touchLastUsed(nowUnix)
	}
}

func BenchmarkW2_DashboardHTMLAssets(b *testing.B) {
	_, _, _ = DashboardHTMLAssets()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, g, e := DashboardHTMLAssets()
		if len(r) == 0 || len(g) == 0 || e == "" {
			b.Fatal("empty")
		}
	}
}

func TestW2C01_TrackedFileTailAndSub3sActivitySeq(t *testing.T) {
	t.Run("AppendToAlreadyTrackedOpenFileDetectedImmediatelyWithoutDirMtimeOrInFlight", func(t *testing.T) {
		resetMonitorTripsForTest()
		t.Cleanup(resetMonitorTripsForTest)

		dir := t.TempDir()
		now := time.Now().Truncate(time.Second)

		activeName := fmt.Sprintf("acp-worker-%s-4242.log", now.Format("20060102_150405"))
		activePath := filepath.Join(dir, activeName)
		if err := os.WriteFile(activePath, []byte("worker booted\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		dirInfoBefore, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}

		// 1. Initial scan discovers and tracks activePath.
		if !scanMonitorTripAccountWithActivity("acc-tail", dir, now, false) {
			t.Fatal("expected initial scan to run os.ReadDir")
		}
		if until := MonitorTripUntil("acc-tail", now); !until.IsZero() {
			t.Fatalf("expected no initial trip, got %v", until)
		}

		// 2. Append a 429 monitor trip to the ALREADY-TRACKED open log file without changing dir mtime
		// and with instantaneous hasInFlight == false.
		tsFail := now.Add(2 * time.Second)
		failLine := fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000    1 runner.go:957] Monitor sir_flash_lite FINISHED: triggered=false, reason=\"Failed: ResourceExhausted HTTP 429 Your quota will reset after 1h15m0s.\", duration=1ms\n",
			int(tsFail.Month()), tsFail.Day(), tsFail.Hour(), tsFail.Minute(), tsFail.Second())
		f, err := os.OpenFile(activePath, os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(failLine); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()
		// Explicitly pin parent dir mtime unchanged to guarantee skipDirScan == true.
		_ = os.Chtimes(dir, dirInfoBefore.ModTime(), dirInfoBefore.ModTime())

		readDirsBefore := monitorTripReadDirCalls.Load()
		didReadDir := scanMonitorTripAccountWithActivity("acc-tail", dir, now.Add(3*time.Second), false)
		if didReadDir || monitorTripReadDirCalls.Load() != readDirsBefore {
			t.Fatalf("expected os.ReadDir to remain skipped when dir mtime unchanged (didReadDir=%v)", didReadDir)
		}
		if until := MonitorTripUntil("acc-tail", now.Add(3*time.Second)); until.IsZero() {
			t.Fatal("expected 429 monitor trip appended to already-tracked open file to be IMMEDIATELY detected on very next tick")
		}

		// 3. Stale tracked file older than monitorTripFileKeepWindow is pruned even while skipDirScan == true.
		later := now.Add(monitorTripFileKeepWindow + 2*time.Minute)
		if scanMonitorTripAccountWithActivity("acc-tail", dir, later, false) {
			t.Fatal("expected idle prune tick to still skip os.ReadDir")
		}
		monitorTrips.scanMu.Lock()
		remainingTracked := len(monitorTrips.scanners["acc-tail"].files)
		monitorTrips.scanMu.Unlock()
		if remainingTracked != 0 {
			t.Fatalf("expected stale tracked file pruned after keep window, got %d remaining", remainingTracked)
		}
	})

	t.Run("Sub3sTurnBetweenTicksTriggersPostActivityScanAndZeroAllocHotPath", func(t *testing.T) {
		resetMonitorTripsForTest()
		t.Cleanup(resetMonitorTripsForTest)

		dir := t.TempDir()
		now := time.Now().Truncate(time.Second)
		origDirInfo, err := os.Stat(dir)
		if err != nil {
			t.Fatal(err)
		}

		// 1. Initial idle scan on empty logDir.
		if !scanMonitorTripAccountWithActivity("acc-sub3s", dir, now, false) {
			t.Fatal("expected initial scan to run os.ReadDir")
		}
		if scanMonitorTripAccountWithActivity("acc-sub3s", dir, now.Add(time.Second), false) {
			t.Fatal("expected second idle scan with unchanged dir mtime to skip os.ReadDir")
		}

		// 2. Simulate a sub-3s turn that starts and completes between watcher ticks (inFlight returns to 0),
		// spawning a new worker log file while parent dir mtime has coarse granularity (restored to origDirInfo).
		am := NewAccountManager()
		rel := am.AcquireAccountInFlight("acc-sub3s")
		rel()
		if am.AccountInFlight("acc-sub3s") != 0 {
			t.Fatal("expected instantaneous inFlight == 0 after sub-3s turn finished")
		}

		tsFail := now.Add(2 * time.Second)
		newLogPath := filepath.Join(dir, fmt.Sprintf("acp-worker-%s-7777.log", tsFail.Format("20060102_150405")))
		failLine := fmt.Sprintf("I%02d%02d %02d:%02d:%02d.000000    1 runner.go:957] Monitor sir_flash_lite FINISHED: triggered=false, reason=\"Failed: ResourceExhausted HTTP 429 Your quota will reset after 2h0m0s.\", duration=1ms\n",
			int(tsFail.Month()), tsFail.Day(), tsFail.Hour(), tsFail.Minute(), tsFail.Second())
		if err := os.WriteFile(newLogPath, []byte(failLine), 0o600); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(dir, origDirInfo.ModTime(), origDirInfo.ModTime())

		// Next tick sees hasInFlight == false AND unchanged dir mtime, yet MUST run os.ReadDir via activity seq!
		if !scanMonitorTripAccountWithActivity("acc-sub3s", dir, now.Add(3*time.Second), false) {
			t.Fatal("expected sub-3s turn activity sequence delta to force post-activity os.ReadDir")
		}
		if until := MonitorTripUntil("acc-sub3s", now.Add(3*time.Second)); until.IsZero() {
			t.Fatal("expected post-activity scan after sub-3s turn to detect 429 monitor trip in newly created log")
		}

		// Subsequent idle tick with no new activity skips os.ReadDir again.
		if scanMonitorTripAccountWithActivity("acc-sub3s", dir, now.Add(6*time.Second), false) {
			t.Fatal("expected subsequent idle tick after post-activity drain to skip os.ReadDir")
		}

		// 3. Global fallback recordMonitorTripActivity("") also forces post-activity scan.
		recordMonitorTripActivity("")
		if !scanMonitorTripAccountWithActivity("acc-sub3s", dir, now.Add(9*time.Second), false) {
			t.Fatal("expected global recordMonitorTripActivity(\"\") to force post-activity os.ReadDir")
		}

		// 4. Verify zero allocations on steady-state hot path for both per-account and global activity recording.
		recordMonitorTripActivity("acc-sub3s")
		allocsAcct := testing.AllocsPerRun(100, func() {
			recordMonitorTripActivity("acc-sub3s")
		})
		if allocsAcct != 0 {
			t.Fatalf("expected 0 allocs/op for recordMonitorTripActivity(accountID), got %.2f", allocsAcct)
		}
		allocsGlobal := testing.AllocsPerRun(100, func() {
			recordMonitorTripActivity("")
		})
		if allocsGlobal != 0 {
			t.Fatalf("expected 0 allocs/op for recordMonitorTripActivity(\"\"), got %.2f", allocsGlobal)
		}
	})
}
