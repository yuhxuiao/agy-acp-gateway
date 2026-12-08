package protocol

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"
)

// SSEStreamOptions configures a unified streaming response session across SSE and JSON-array transports.
type SSEStreamOptions struct {
	ContentType       string
	HeartbeatInterval time.Duration
	WriteTimeout      time.Duration
	DelayHeaders      bool
}

const (
	sseDeadlineRenewInterval = time.Second
	maxPooledSSEBufCap       = 64 * 1024
)

var sseBufPool = sync.Pool{
	New: func() any {
		return bytes.NewBuffer(make([]byte, 0, 1024))
	},
}

func acquireSSEBuf() *bytes.Buffer {
	buf := sseBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

func releaseSSEBuf(buf *bytes.Buffer) {
	if buf == nil {
		return
	}
	if buf.Cap() > maxPooledSSEBufCap {
		return
	}
	buf.Reset()
	sseBufPool.Put(buf)
}

func encodeSSEEventIntoBuf(buf *bytes.Buffer, evName string, payload any) error {
	buf.WriteString("event: ")
	buf.WriteString(evName)
	buf.WriteString("\ndata: ")
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(true)
	if err := enc.Encode(payload); err != nil {
		return err
	}
	buf.WriteByte('\n')
	return nil
}

func encodeSSEDataIntoBuf(buf *bytes.Buffer, payload any) error {
	buf.WriteString("data: ")
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(true)
	if err := enc.Encode(payload); err != nil {
		return err
	}
	buf.WriteByte('\n')
	return nil
}

// SSEStreamSession coordinates header commitment, response write-deadline renewal,
// heartbeats, flushing, and serialized writes for one HTTP streaming response.
type SSEStreamSession struct {
	mu               sync.Mutex
	w                http.ResponseWriter
	flusher          http.Flusher
	rc               *http.ResponseController
	contentType      string
	heartbeatIntv    time.Duration
	writeTimeout     time.Duration
	delayHeaders     bool
	headersCommitted bool
	writeFailed      bool
	lastDeadlineAt   time.Time

	hbMu   sync.Mutex
	hbDone chan struct{}
	hbWg   sync.WaitGroup
}

// NewSSEStreamSession initializes an SSEStreamSession wrapping w.
// When opts.DelayHeaders is false, standard SSE response headers are populated immediately
// on w.Header() without calling WriteHeader yet so pre-header HTTP errors can still set status codes.
func NewSSEStreamSession(w http.ResponseWriter, opts SSEStreamOptions) *SSEStreamSession {
	ct := opts.ContentType
	if ct == "" {
		ct = "text/event-stream; charset=utf-8"
	}
	hb := opts.HeartbeatInterval
	if hb <= 0 {
		hb = 10 * time.Second
	}
	wt := opts.WriteTimeout
	if wt <= 0 {
		wt = 30 * time.Second
	}
	flusher, _ := w.(http.Flusher)
	s := &SSEStreamSession{
		w:             w,
		flusher:       flusher,
		rc:            http.NewResponseController(w),
		contentType:   ct,
		heartbeatIntv: hb,
		writeTimeout:  wt,
		delayHeaders:  opts.DelayHeaders,
	}
	if !opts.DelayHeaders {
		s.applyStreamHeadersLocked()
	}
	return s
}

func (s *SSEStreamSession) applyStreamHeadersLocked() {
	h := s.w.Header()
	h.Set("Content-Type", s.contentType)
	h.Set("Cache-Control", "no-cache, no-transform")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
}

func (s *SSEStreamSession) renewDeadlineLocked() {
	if s.rc == nil {
		return
	}
	now := time.Now()
	minInterval := sseDeadlineRenewInterval
	if s.writeTimeout > 0 && s.writeTimeout/2 < minInterval {
		minInterval = s.writeTimeout / 2
	}
	if !s.lastDeadlineAt.IsZero() && now.Sub(s.lastDeadlineAt) < minInterval {
		return
	}
	s.lastDeadlineAt = now
	_ = s.rc.SetWriteDeadline(now.Add(s.writeTimeout))
}

// ClearDeadline clears any per-write deadline on exit so the HTTP server can reclaim connections cleanly.
func (s *SSEStreamSession) ClearDeadline() {
	s.mu.Lock()
	s.lastDeadlineAt = time.Time{}
	rc := s.rc
	s.mu.Unlock()
	if rc != nil {
		_ = rc.SetWriteDeadline(time.Time{})
	}
}

// HeadersCommitted reports whether HTTP response status/headers have already been committed to the wire.
func (s *SSEStreamSession) HeadersCommitted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.headersCommitted
}

// WriteFailed reports whether any underlying Write call returned an error.
func (s *SSEStreamSession) WriteFailed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeFailed
}

// SetPreHeader sets header k=v only if response headers have not yet been committed.
func (s *SSEStreamSession) SetPreHeader(k, v string) bool {
	if k == "" || v == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.headersCommitted {
		return false
	}
	s.w.Header().Set(k, v)
	return true
}

// ApplyPreHeaders invokes fn while holding the stream mutex if response headers are not yet committed.
func (s *SSEStreamSession) ApplyPreHeaders(fn func(http.Header)) bool {
	if fn == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.headersCommitted {
		return false
	}
	fn(s.w.Header())
	return true
}

// CommitHeaders ensures streaming response headers are committed (and sets optional extra headers if not yet committed).
func (s *SSEStreamSession) CommitHeaders(extra map[string]string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitHeadersLocked(extra)
}

func (s *SSEStreamSession) commitHeadersLocked(extra map[string]string) bool {
	if s.headersCommitted {
		return false
	}
	s.applyStreamHeadersLocked()
	for k, v := range extra {
		if k != "" && v != "" {
			s.w.Header().Set(k, v)
		}
	}
	s.headersCommitted = true
	return true
}

func (s *SSEStreamSession) writeBytesLockedErr(raw []byte, flush bool) error {
	if s.writeFailed {
		return io.ErrClosedPipe
	}
	if !s.headersCommitted {
		s.applyStreamHeadersLocked()
		s.headersCommitted = true
	}
	s.renewDeadlineLocked()
	if len(raw) > 0 {
		if _, err := s.w.Write(raw); err != nil {
			s.writeFailed = true
			return err
		}
	}
	if flush && s.flusher != nil {
		s.flusher.Flush()
	}
	if s.writeFailed {
		return io.ErrClosedPipe
	}
	return nil
}

func (s *SSEStreamSession) writeBytesLocked(raw []byte) bool {
	return s.writeBytesLockedErr(raw, true) == nil
}

func (s *SSEStreamSession) writeLocked(raw string) bool {
	if s.writeFailed {
		return false
	}
	if raw == "" {
		return s.writeBytesLocked(nil)
	}
	if !s.headersCommitted {
		s.applyStreamHeadersLocked()
		s.headersCommitted = true
	}
	s.renewDeadlineLocked()
	if sw, ok := s.w.(io.StringWriter); ok {
		if _, err := sw.WriteString(raw); err != nil {
			s.writeFailed = true
			return false
		}
	} else {
		if _, err := s.w.Write([]byte(raw)); err != nil {
			s.writeFailed = true
			return false
		}
	}
	if s.flusher != nil {
		s.flusher.Flush()
	}
	return !s.writeFailed
}

// Flush flushes any buffered writes on the underlying http.Flusher.
func (s *SSEStreamSession) Flush() {
	s.mu.Lock()
	if !s.writeFailed && s.flusher != nil {
		s.flusher.Flush()
	}
	s.mu.Unlock()
}

// WriteRaw commits headers if needed, renews the write deadline, writes raw bytes, and flushes.
func (s *SSEStreamSession) WriteRaw(raw string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeLocked(raw)
}

// WriteRawBytes commits headers if needed, renews the write deadline, writes raw bytes without string copy, and flushes.
func (s *SSEStreamSession) WriteRawBytes(raw []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeBytesLocked(raw)
}

// WriteJSONEvent encodes v directly into a pooled buffer as `event: <event>\ndata: <json>\n\n`,
// commits headers if needed, writes without string copies, and flushes.
func (s *SSEStreamSession) WriteJSONEvent(event string, v any) error {
	s.mu.Lock()
	if s.writeFailed {
		s.mu.Unlock()
		return io.ErrClosedPipe
	}
	s.mu.Unlock()

	buf := acquireSSEBuf()
	defer releaseSSEBuf(buf)
	if err := encodeSSEEventIntoBuf(buf, event, v); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeBytesLockedErr(buf.Bytes(), true)
}

// WriteDataJSON encodes v directly into a pooled buffer as `data: <json>\n\n`,
// commits headers if needed, writes without string copies, and flushes.
func (s *SSEStreamSession) WriteDataJSON(v any) error {
	s.mu.Lock()
	if s.writeFailed {
		s.mu.Unlock()
		return io.ErrClosedPipe
	}
	s.mu.Unlock()

	buf := acquireSSEBuf()
	defer releaseSSEBuf(buf)
	if err := encodeSSEDataIntoBuf(buf, v); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeBytesLockedErr(buf.Bytes(), true)
}

// WriteSSEEvent marshals payload as JSON and writes an `event: <ev>\ndata: <json>\n\n` frame.
func (s *SSEStreamSession) WriteSSEEvent(evName string, payload any) bool {
	return s.WriteJSONEvent(evName, payload) == nil
}

// WriteSSEData marshals payload as JSON and writes a `data: <json>\n\n` frame.
func (s *SSEStreamSession) WriteSSEData(payload any) bool {
	return s.WriteDataJSON(payload) == nil
}

// WriteSSEComment writes a W3C SSE comment line `: <comment>\n\n`.
func (s *SSEStreamSession) WriteSSEComment(comment string) bool {
	buf := acquireSSEBuf()
	defer releaseSSEBuf(buf)
	buf.WriteString(": ")
	buf.WriteString(comment)
	buf.WriteString("\n\n")
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.writeFailed {
		return false
	}
	return s.writeBytesLocked(buf.Bytes())
}

// DoLocked executes fn exclusively under the stream mutex.
// Inside fn, the caller receives a `StreamWriter` bound to this lock.
func (s *SSEStreamSession) DoLocked(fn func(w *StreamWriter)) {
	if fn == nil {
		return
	}
	sw := &StreamWriter{s: s}
	s.mu.Lock()
	defer s.mu.Unlock()
	fn(sw)
}

// StreamWriter offers locked primitives inside SSEStreamSession.DoLocked.
type StreamWriter struct {
	s *SSEStreamSession
}

// HeadersCommitted reports whether headers have been committed.
func (sw *StreamWriter) HeadersCommitted() bool {
	return sw.s.headersCommitted
}

// Header returns the HTTP response header map (only safe to mutate before HeadersCommitted).
func (sw *StreamWriter) Header() http.Header {
	return sw.s.w.Header()
}

// CommitErrorStatus writes non-200 error status & headers if not yet committed. Returns true if committed now.
func (sw *StreamWriter) CommitErrorStatus(statusCode int, extraHeaders map[string]string, overwriteContentType string) bool {
	if sw.s.headersCommitted {
		return false
	}
	if overwriteContentType != "" {
		sw.s.w.Header().Set("Content-Type", overwriteContentType)
	}
	for k, v := range extraHeaders {
		if k != "" && v != "" {
			sw.s.w.Header().Set(k, v)
		}
	}
	sw.s.w.WriteHeader(statusCode)
	sw.s.headersCommitted = true
	return true
}

// WriteRaw writes raw bytes with header commitment, write-deadline renewal, and Flush.
func (sw *StreamWriter) WriteRaw(raw string) bool {
	return sw.s.writeLocked(raw)
}

// WriteRawBytes writes raw bytes without string conversion, with header commitment, write-deadline renewal, and Flush.
func (sw *StreamWriter) WriteRawBytes(raw []byte) bool {
	return sw.s.writeBytesLocked(raw)
}

type streamChunkWriter struct {
	s *SSEStreamSession
}

func (cw *streamChunkWriter) Write(p []byte) (int, error) {
	if cw.s.writeFailed {
		return 0, http.ErrAbortHandler
	}
	if !cw.s.headersCommitted {
		cw.s.applyStreamHeadersLocked()
		cw.s.headersCommitted = true
	}
	if len(p) == 0 {
		return 0, nil
	}
	cw.s.renewDeadlineLocked()
	n, err := cw.s.w.Write(p)
	if err != nil {
		cw.s.writeFailed = true
	}
	return n, err
}

// WriteStream commits headers if needed and invokes fn with an io.Writer that renews write
// deadlines per chunk, then flushes once after fn completes.
func (sw *StreamWriter) WriteStream(fn func(w io.Writer) error) bool {
	if sw.s.writeFailed || fn == nil {
		return false
	}
	if !sw.s.headersCommitted {
		sw.s.applyStreamHeadersLocked()
		sw.s.headersCommitted = true
	}
	cw := &streamChunkWriter{s: sw.s}
	if err := fn(cw); err != nil {
		sw.s.writeFailed = true
		return false
	}
	if sw.s.flusher != nil {
		sw.s.flusher.Flush()
	}
	return !sw.s.writeFailed
}

// WriteJSONEvent writes `event: <event>\ndata: <json>\n\n` via a pooled buffer with deadline renewal & Flush.
func (sw *StreamWriter) WriteJSONEvent(event string, v any) error {
	if sw.s.writeFailed {
		return io.ErrClosedPipe
	}
	buf := acquireSSEBuf()
	defer releaseSSEBuf(buf)
	if err := encodeSSEEventIntoBuf(buf, event, v); err != nil {
		return err
	}
	return sw.s.writeBytesLockedErr(buf.Bytes(), true)
}

// WriteDataJSON writes `data: <json>\n\n` via a pooled buffer with deadline renewal & Flush.
func (sw *StreamWriter) WriteDataJSON(v any) error {
	if sw.s.writeFailed {
		return io.ErrClosedPipe
	}
	buf := acquireSSEBuf()
	defer releaseSSEBuf(buf)
	if err := encodeSSEDataIntoBuf(buf, v); err != nil {
		return err
	}
	return sw.s.writeBytesLockedErr(buf.Bytes(), true)
}

// WriteJSONEventNoFlush writes `event: <event>\ndata: <json>\n\n` via a pooled buffer without flushing.
// Call sw.Flush() once after writing a batch of events.
func (sw *StreamWriter) WriteJSONEventNoFlush(event string, v any) error {
	if sw.s.writeFailed {
		return io.ErrClosedPipe
	}
	buf := acquireSSEBuf()
	defer releaseSSEBuf(buf)
	if err := encodeSSEEventIntoBuf(buf, event, v); err != nil {
		return err
	}
	return sw.s.writeBytesLockedErr(buf.Bytes(), false)
}

// WriteDataJSONNoFlush writes `data: <json>\n\n` via a pooled buffer without flushing.
// Call sw.Flush() once after writing a batch of events.
func (sw *StreamWriter) WriteDataJSONNoFlush(v any) error {
	if sw.s.writeFailed {
		return io.ErrClosedPipe
	}
	buf := acquireSSEBuf()
	defer releaseSSEBuf(buf)
	if err := encodeSSEDataIntoBuf(buf, v); err != nil {
		return err
	}
	return sw.s.writeBytesLockedErr(buf.Bytes(), false)
}

// WriteRawBytesNoFlush writes raw bytes with header commitment and throttled deadline renewal without flushing.
func (sw *StreamWriter) WriteRawBytesNoFlush(raw []byte) bool {
	return sw.s.writeBytesLockedErr(raw, false) == nil
}

// Flush flushes any buffered writes on the underlying http.Flusher.
func (sw *StreamWriter) Flush() {
	if !sw.s.writeFailed && sw.s.flusher != nil {
		sw.s.flusher.Flush()
	}
}

// WriteSSEEvent writes `event: <evName>\ndata: <json>\n\n` with deadline renewal & Flush.
func (sw *StreamWriter) WriteSSEEvent(evName string, payload any) bool {
	return sw.WriteJSONEvent(evName, payload) == nil
}

// WriteSSEData writes `data: <json>\n\n` with deadline renewal & Flush.
func (sw *StreamWriter) WriteSSEData(payload any) bool {
	return sw.WriteDataJSON(payload) == nil
}

// StartHeartbeat begins emitting periodic heartbeat frames via frameFn (or custom fn under stream lock).
// Pass nil frameFn to skip starting. Call StopHeartbeat before writing final terminal responses.
func (s *SSEStreamSession) StartHeartbeat(fn func(sw *StreamWriter)) {
	if fn == nil {
		return
	}
	s.hbMu.Lock()
	if s.hbDone != nil {
		s.hbMu.Unlock()
		return
	}
	done := make(chan struct{})
	s.hbDone = done
	s.hbWg.Add(1)
	intv := s.heartbeatIntv
	s.hbMu.Unlock()

	go func() {
		defer s.hbWg.Done()
		tk := time.NewTicker(intv)
		defer tk.Stop()
		sw := &StreamWriter{s: s}
		for {
			select {
			case <-done:
				return
			case <-tk.C:
				s.mu.Lock()
				failed := s.writeFailed
				if !failed {
					fn(sw)
					failed = s.writeFailed
				}
				s.mu.Unlock()
				if failed {
					return
				}
			}
		}
	}()
}

// StopHeartbeat stops any active heartbeat ticker goroutine and waits for it to exit.
func (s *SSEStreamSession) StopHeartbeat() {
	s.hbMu.Lock()
	done := s.hbDone
	s.hbDone = nil
	s.hbMu.Unlock()
	if done == nil {
		return
	}
	close(done)
	s.hbWg.Wait()
}
