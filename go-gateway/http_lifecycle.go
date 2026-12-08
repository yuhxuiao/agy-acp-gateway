package main

import (
	"compress/gzip"
	"context"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"agy-acp-gateway-go/internal/dashboard"
)

const maxBodyPreallocBytes int64 = 8 << 20

var (
	postBodyReadTimeout   = 60 * time.Second
	requestGzipReaderPool sync.Pool
)

func init() {
	dashboard.RegisterDefaultHTMLTemplate(dashboardHTMLTemplate, lucideIconsJSON)
}

// DashboardHTMLAssets returns pre-rendered raw dashboard HTML bytes, pre-compressed
// gzip.BestSpeed bytes, and a deterministic quoted ETag computed once via sync.Once.
// Callers must treat the returned byte slices as read-only.
func DashboardHTMLAssets() (raw []byte, gz []byte, etag string) {
	return dashboard.DashboardHTMLAssets()
}

// beginPostBodyReadDeadline sets a bounded read deadline around POST JSON body reads and returns
// a cleanup callback that clears the deadline with time.Time{} before any SSE streaming begins.
func beginPostBodyReadDeadline(w http.ResponseWriter) func() {
	if w == nil || postBodyReadTimeout <= 0 {
		return func() {}
	}
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(postBodyReadTimeout))
	return func() {
		_ = rc.SetReadDeadline(time.Time{})
	}
}

// isGzipContentEncoding reports whether r declares a single gzip/x-gzip Content-Encoding.
func isGzipContentEncoding(r *http.Request) bool {
	if r == nil || r.Header == nil {
		return false
	}
	vals := r.Header.Values("Content-Encoding")
	if len(vals) == 0 {
		return false
	}
	found := ""
	for _, v := range vals {
		for _, part := range strings.Split(v, ",") {
			tok := strings.TrimSpace(part)
			if tok == "" {
				continue
			}
			if found != "" {
				return false
			}
			found = tok
		}
	}
	return strings.EqualFold(found, "gzip") || strings.EqualFold(found, "x-gzip")
}

func acquireGzipReader(src io.Reader) (*gzip.Reader, error) {
	if v := requestGzipReaderPool.Get(); v != nil {
		gz := v.(*gzip.Reader)
		if err := gz.Reset(src); err != nil {
			return nil, err
		}
		return gz, nil
	}
	return gzip.NewReader(src)
}

func computeBodyPreallocCap(contentLength, maxBytes int64) int {
	if contentLength <= 0 {
		initCap := 512
		if maxBytes >= 0 && int64(initCap) > maxBytes+1 {
			initCap = int(maxBytes) + 1
		}
		return initCap
	}
	n := contentLength
	if n > maxBodyPreallocBytes {
		n = maxBodyPreallocBytes
	}
	if maxBytes >= 0 && n > maxBytes {
		n = maxBytes
	}
	if n >= int64(math.MaxInt-1) {
		return int(maxBodyPreallocBytes)
	}
	return int(n) + 1
}

func readAllPreallocBounded(src io.Reader, initCap int, maxCap int) ([]byte, error) {
	if initCap < 1 {
		initCap = 1
	}
	if maxCap > 0 && initCap > maxCap {
		initCap = maxCap
	}
	buf := make([]byte, 0, initCap)
	for {
		if len(buf) == cap(buf) {
			newCap := cap(buf) * 2
			if newCap < 512 {
				newCap = 512
			}
			if maxCap > 0 && newCap > maxCap {
				newCap = maxCap
			}
			if newCap <= cap(buf) {
				newCap = cap(buf) + 1
			}
			next := make([]byte, len(buf), newCap)
			copy(next, buf)
			buf = next
		}
		n, err := src.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if err == io.EOF {
				return buf, nil
			}
			return buf, err
		}
	}
}

// readBoundedRequestBody reads r.Body up to maxBytes under postBodyReadTimeout and clears
// the underlying connection's read deadline immediately once the body read completes.
//
// Gzip & Proxy Contract (for routing hints / child-worker proxying):
//   - If r carries `Content-Encoding: gzip` (or `x-gzip`), the wire body is bounded via
//     http.MaxBytesReader AND decompressed through a pooled *gzip.Reader wrapped in
//     io.LimitReader(gz, maxBytes+1) so zip-bombs cannot OOM the gateway.
//   - Exceeding maxBytes (compressed OR decompressed) returns *http.MaxBytesError{Limit: maxBytes}.
//   - On successful gzip decompression, `Content-Encoding` is deleted from r.Header so
//     downstream handlers and PID=1 -> child-worker proxies forwarding the uncompressed
//     pre-read body bytes never attempt double-gunzip.
//   - Initial buffer capacity is pre-allocated from min(r.ContentLength, 8 MiB) when
//     r.ContentLength > 0 to avoid geometric io.ReadAll buffer doubling.
func readBoundedRequestBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, error) {
	if r == nil || r.Body == nil {
		return nil, nil
	}
	clearDeadline := beginPostBodyReadDeadline(w)
	defer clearDeadline()

	if maxBytes < 0 {
		maxBytes = 0
	}
	initCap := computeBodyPreallocCap(r.ContentLength, maxBytes)
	maxCap := 0
	if maxBytes < int64(math.MaxInt-1) {
		maxCap = int(maxBytes) + 1
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	if isGzipContentEncoding(r) {
		gz, err := acquireGzipReader(r.Body)
		if err != nil {
			return nil, err
		}
		limit := maxBytes + 1
		if maxBytes == math.MaxInt64 {
			limit = math.MaxInt64
		}
		data, err := readAllPreallocBounded(io.LimitReader(gz, limit), initCap, maxCap)
		if err != nil {
			_ = gz.Close()
			return nil, err
		}
		if int64(len(data)) > maxBytes {
			_ = gz.Close()
			return nil, &http.MaxBytesError{Limit: maxBytes}
		}
		closeErr := gz.Close()
		if closeErr != nil {
			return nil, closeErr
		}
		requestGzipReaderPool.Put(gz)
		if r.Header != nil {
			r.Header.Del("Content-Encoding")
		}
		return data, nil
	}
	return readAllPreallocBounded(r.Body, initCap, maxCap)
}

func gatewayHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 15 * time.Second, MaxHeaderBytes: 1 << 20, IdleTimeout: 120 * time.Second}
}

func drainHTTPServers(ctx context.Context, servers ...*http.Server) error {
	var wg sync.WaitGroup
	errs := make(chan error, len(servers))
	for _, server := range servers {
		wg.Add(1)
		go func(s *http.Server) {
			defer wg.Done()
			if err := s.Shutdown(ctx); err != nil {
				_ = s.Close()
				errs <- err
			}
		}(server)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		return err
	}
	return nil
}
