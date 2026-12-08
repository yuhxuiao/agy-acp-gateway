package dashboard

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync"
	"sync/atomic"
)

// BuildID computes a short deterministic cache-busting content hash for the dashboard bundle.
func BuildID(templateHTML, lucideIconsJSON string) string {
	sum := sha256.Sum256([]byte(templateHTML + "\n" + lucideIconsJSON))
	return hex.EncodeToString(sum[:6])
}

// RenderHTML injects build ID and Lucide icon map constants into templateHTML.
func RenderHTML(templateHTML, lucideIconsJSON string) (buildID, html string) {
	buildID = BuildID(templateHTML, lucideIconsJSON)
	rendered := strings.Replace(templateHTML, "/*__UI_BUILD__*/", `const UI_BUILD_ID = "`+buildID+`";`, 1)
	html = strings.Replace(rendered, "/*__LUCIDE__*/", "const ICONS = "+lucideIconsJSON+";", 1)
	return buildID, html
}

// HTMLAssetCache pre-renders raw dashboard HTML bytes, pre-compresses gzip.BestSpeed
// bytes, and computes a deterministic quoted ETag once via sync.Once.
type HTMLAssetCache struct {
	once         sync.Once
	templateHTML string
	lucideJSON   string
	buildID      string
	raw          []byte
	gz           []byte
	etag         string
}

// NewHTMLAssetCache creates a one-shot asset cache for the given template and Lucide icon map.
func NewHTMLAssetCache(templateHTML, lucideIconsJSON string) *HTMLAssetCache {
	return &HTMLAssetCache{
		templateHTML: templateHTML,
		lucideJSON:   lucideIconsJSON,
	}
}

// Assets returns immutable pre-rendered raw HTML bytes, pre-compressed gzip.BestSpeed bytes,
// and a deterministic quoted ETag (`"<buildID>"`), computed once via sync.Once.
// Callers must treat returned byte slices as read-only.
func (c *HTMLAssetCache) Assets() (raw []byte, gz []byte, etag string) {
	if c == nil {
		return nil, nil, ""
	}
	c.once.Do(func() {
		buildID, html := RenderHTML(c.templateHTML, c.lucideJSON)
		c.buildID = buildID
		c.raw = []byte(html)
		c.etag = `"` + buildID + `"`
		var buf bytes.Buffer
		zw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
		if err == nil {
			if _, werr := zw.Write(c.raw); werr == nil {
				if cerr := zw.Close(); cerr == nil {
					c.gz = buf.Bytes()
				}
			}
		}
	})
	return c.raw, c.gz, c.etag
}

// BuildID returns the deterministic 12-hex build ID associated with this cache.
func (c *HTMLAssetCache) BuildID() string {
	if c == nil {
		return ""
	}
	c.Assets()
	return c.buildID
}

var defaultHTMLAssetCache atomic.Pointer[HTMLAssetCache]

// RegisterDefaultHTMLTemplate binds the embedded dashboard template and Lucide icon map
// served by DashboardHTMLAssets(). Safe to call during package main init().
func RegisterDefaultHTMLTemplate(templateHTML, lucideIconsJSON string) {
	defaultHTMLAssetCache.Store(NewHTMLAssetCache(templateHTML, lucideIconsJSON))
}

// DashboardHTMLAssets returns pre-rendered raw HTML bytes, pre-compressed gzip.BestSpeed bytes,
// and a deterministic quoted ETag computed once via sync.Once (0 allocations after first call).
func DashboardHTMLAssets() (raw []byte, gz []byte, etag string) {
	c := defaultHTMLAssetCache.Load()
	if c == nil {
		return nil, nil, ""
	}
	return c.Assets()
}
