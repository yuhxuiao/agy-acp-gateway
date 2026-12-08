package dashboard

import (
	"bytes"
	"compress/gzip"
	"io"
	"strings"
	"testing"
)

func TestW2_HTMLAssetCachePrecompressAndETag(t *testing.T) {
	tpl := `<!doctype html><html><script>/*__UI_BUILD__*//*__LUCIDE__*/</script><body>` + strings.Repeat("dashboard-panel ", 128) + `</body></html>`
	icons := `{"check":"<svg/>","zap":"<svg/>"}`
	wantID, wantHTML := RenderHTML(tpl, icons)

	cache := NewHTMLAssetCache(tpl, icons)
	raw, gz, etag := cache.Assets()
	if string(raw) != wantHTML {
		t.Fatal("raw bytes mismatch RenderHTML output")
	}
	if etag != `"`+wantID+`"` {
		t.Fatalf("etag = %q, want %q", etag, `"`+wantID+`"`)
	}
	if len(gz) == 0 || len(gz) >= len(raw) {
		t.Fatalf("expected compressed gzip (%d) smaller than raw (%d)", len(gz), len(raw))
	}
	zr, err := gzip.NewReader(bytes.NewReader(gz))
	if err != nil {
		t.Fatalf("gzip.NewReader failed: %v", err)
	}
	plain, err := io.ReadAll(zr)
	_ = zr.Close()
	if err != nil {
		t.Fatalf("gunzip failed: %v", err)
	}
	if !bytes.Equal(plain, raw) {
		t.Fatal("gunzip round-trip mismatch")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		r, g, e := cache.Assets()
		if len(r) == 0 || len(g) == 0 || e == "" {
			t.Fatal("empty cached asset")
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op from cached HTMLAssetCache.Assets(), got %.2f", allocs)
	}
}
