package dashboard

import (
	"strings"
	"testing"
)

func TestRenderHTMLAndBuildID(t *testing.T) {
	tpl := `<script>/*__UI_BUILD__*//*__LUCIDE__*/</script>`
	icons := `{"check":"<svg/>"}`
	id, html := RenderHTML(tpl, icons)
	if len(id) != 12 {
		t.Fatalf("expected 12-hex build ID, got %q", id)
	}
	if !strings.Contains(html, `const UI_BUILD_ID = "`+id+`";`) {
		t.Fatalf("missing injected build ID in %q", html)
	}
	if !strings.Contains(html, `const ICONS = {"check":"<svg/>"};`) {
		t.Fatalf("missing injected icons in %q", html)
	}
}

func TestNormalizeUpgradeMetricState(t *testing.T) {
	cases := []struct {
		hasFile, readErr, hasCand, approved bool
		raw                                 string
		want                                string
	}{
		{false, false, false, false, "", "none"},
		{true, true, false, false, "", "status_error"},
		{true, false, false, false, "", "idle"},
		{true, false, true, false, "ready", "ready"},
		{true, false, true, true, "ready", "approved"},
		{true, false, true, false, "verify_deferred", "verify_deferred"},
		{true, false, true, false, "unrecognized_xyz", "other"},
	}
	for _, tc := range cases {
		if got := NormalizeUpgradeMetricState(tc.hasFile, tc.readErr, tc.raw, tc.hasCand, tc.approved); got != tc.want {
			t.Fatalf("got %q want %q for %+v", got, tc.want, tc)
		}
	}
}

func BenchmarkW3_09_HTMLAssetCache_WarmLookup(b *testing.B) {
	tpl := "<!doctype html><html><body>" + strings.Repeat("<div>panel</div>", 1024) + "<script>/*__UI_BUILD__*//*__LUCIDE__*/</script></body></html>"
	cache := NewHTMLAssetCache(tpl, `{"check":"<svg/>"}`)
	_, _, _ = cache.Assets()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		raw, gz, etag := cache.Assets()
		if len(raw) == 0 || len(gz) == 0 || etag == "" {
			b.Fatal("empty warm assets")
		}
	}
}
