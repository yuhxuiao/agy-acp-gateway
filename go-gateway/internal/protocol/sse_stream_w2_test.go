package protocol

import (
	"bytes"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

type deadlineCountingWriter struct {
	mu            sync.Mutex
	header        http.Header
	statusCode    int
	buf           bytes.Buffer
	flushes       int
	deadlineCalls int
	lastDeadline  time.Time
}

func newDeadlineCountingWriter() *deadlineCountingWriter {
	return &deadlineCountingWriter{
		header: make(http.Header),
	}
}

func (w *deadlineCountingWriter) Header() http.Header { return w.header }
func (w *deadlineCountingWriter) WriteHeader(code int) {
	if w.statusCode == 0 {
		w.statusCode = code
	}
}
func (w *deadlineCountingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}
func (w *deadlineCountingWriter) WriteString(s string) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.WriteString(s)
}
func (w *deadlineCountingWriter) Flush() {
	w.mu.Lock()
	w.flushes++
	w.mu.Unlock()
}
func (w *deadlineCountingWriter) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	w.deadlineCalls++
	w.lastDeadline = t
	w.mu.Unlock()
	return nil
}

func TestSSEStreamDeadlineThrottle(t *testing.T) {
	dw := newDeadlineCountingWriter()
	s := NewSSEStreamSession(dw, SSEStreamOptions{
		WriteTimeout: 30 * time.Second,
	})

	// 200 rapid writes within <1s must trigger SetWriteDeadline AT MOST ONCE.
	for i := 0; i < 200; i++ {
		if err := s.WriteJSONEvent("content_block_delta", map[string]any{"index": i, "text": "tok"}); err != nil {
			t.Fatalf("WriteJSONEvent[%d] failed: %v", i, err)
		}
	}
	dw.mu.Lock()
	callsAfterBurst := dw.deadlineCalls
	dw.mu.Unlock()
	if callsAfterBurst != 1 {
		t.Fatalf("expected 1 SetWriteDeadline call across 200 rapid writes within 1s, got %d", callsAfterBurst)
	}

	// ClearDeadline issues 1 more SetWriteDeadline(zero) and resets throttle timestamp.
	s.ClearDeadline()
	dw.mu.Lock()
	callsAfterClear := dw.deadlineCalls
	lastAfterClear := dw.lastDeadline
	dw.mu.Unlock()
	if callsAfterClear != 2 || !lastAfterClear.IsZero() {
		t.Fatalf("expected ClearDeadline to clear write deadline (calls=%d, last=%v)", callsAfterClear, lastAfterClear)
	}

	// Short WriteTimeout (< 2s) clamps throttle to writeTimeout/2 so deadlines renew before expiry.
	dwShort := newDeadlineCountingWriter()
	sShort := NewSSEStreamSession(dwShort, SSEStreamOptions{
		WriteTimeout: 40 * time.Millisecond,
	})
	defer sShort.ClearDeadline()
	if err := sShort.WriteDataJSON(map[string]any{"n": 1}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(25 * time.Millisecond)
	if err := sShort.WriteDataJSON(map[string]any{"n": 2}); err != nil {
		t.Fatal(err)
	}
	dwShort.mu.Lock()
	shortCalls := dwShort.deadlineCalls
	dwShort.mu.Unlock()
	if shortCalls < 2 {
		t.Fatalf("expected short-timeout stream to renew deadline after writeTimeout/2, got %d calls", shortCalls)
	}
}

func TestSSEStreamPooledBuffersWriteJSONAndOversizedDrop(t *testing.T) {
	dw := newDeadlineCountingWriter()
	s := NewSSEStreamSession(dw, SSEStreamOptions{WriteTimeout: 30 * time.Second})
	defer s.ClearDeadline()

	if err := s.WriteJSONEvent("message_start", map[string]any{"ok": true}); err != nil {
		t.Fatalf("WriteJSONEvent failed: %v", err)
	}
	if err := s.WriteDataJSON(map[string]any{"delta": "hi"}); err != nil {
		t.Fatalf("WriteDataJSON failed: %v", err)
	}

	// Batch write via StreamWriter NoFlush + single trailing Flush
	flushesBefore := dw.flushes
	s.DoLocked(func(sw *StreamWriter) {
		for i := 0; i < 5; i++ {
			if err := sw.WriteJSONEventNoFlush("delta", map[string]any{"i": i}); err != nil {
				t.Fatalf("WriteJSONEventNoFlush: %v", err)
			}
		}
		if err := sw.WriteDataJSONNoFlush(map[string]any{"done": true}); err != nil {
			t.Fatalf("WriteDataJSONNoFlush: %v", err)
		}
		sw.Flush()
	})
	if dw.flushes-flushesBefore != 1 {
		t.Fatalf("expected exactly 1 trailing Flush for 6 NoFlush writes, got %d", dw.flushes-flushesBefore)
	}

	got := dw.buf.String()
	for _, want := range []string{
		"event: message_start\ndata: {\"ok\":true}\n\n",
		"data: {\"delta\":\"hi\"}\n\n",
		"event: delta\ndata: {\"i\":4}\n\n",
		"data: {\"done\":true}\n\n",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing expected SSE frame %q in:\n%s", want, got)
		}
	}

	// Oversized payload (> 64 KiB) must succeed without returning oversized buffer to sseBufPool.
	giant := strings.Repeat("A", maxPooledSSEBufCap+8192)
	if err := s.WriteDataJSON(map[string]any{"blob": giant}); err != nil {
		t.Fatalf("oversized WriteDataJSON failed: %v", err)
	}
	for i := 0; i < 8; i++ {
		b := acquireSSEBuf()
		if b.Cap() > maxPooledSSEBufCap {
			t.Fatalf("oversized buffer (cap=%d > %d) leaked back into sseBufPool", b.Cap(), maxPooledSSEBufCap)
		}
		releaseSSEBuf(b)
	}

	// Unmarshalable value returns error without flipping WriteFailed.
	if err := s.WriteJSONEvent("bad", make(chan int)); err == nil {
		t.Fatal("expected marshal error for chan int")
	}
	if s.WriteFailed() {
		t.Fatal("marshal error must not mark stream WriteFailed")
	}
}
