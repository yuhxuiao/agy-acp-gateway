package cleanroom

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	reversibleSegPrefix = "wsseg_"
	reversibleTagPrefix = "wstag_"
	reversibleTokenLen  = 14 // 6-byte prefix + 8 lowercase hex chars
	reversibleMaxHold   = reversibleTokenLen - 1
)

// ToolSeedItem supplies tool schema text to pre-seed a ReversibleSessionCodec.
type ToolSeedItem struct {
	Description string
	Parameters  map[string]any
}

var (
	vendorWrapperTagRe = regexp.MustCompile(
		`<(/?)\s*((?i:` +
			`claude_[a-zA-Z0-9_-]*` +
			`|dsh_[a-zA-Z0-9_-]*` +
			`|deepseek_[a-zA-Z0-9_-]*` +
			`|codex_[a-zA-Z0-9_-]*` +
			`|cursor_[a-zA-Z0-9_-]*` +
			`|windsurf_[a-zA-Z0-9_-]*` +
			`|cline_[a-zA-Z0-9_-]*` +
			`|roo_[a-zA-Z0-9_-]*` +
			`|kilo_[a-zA-Z0-9_-]*` +
			`|opencode_[a-zA-Z0-9_-]*` +
			`|openclaw_[a-zA-Z0-9_-]*` +
			`|clawdbot_[a-zA-Z0-9_-]*` +
			`|augment_[a-zA-Z0-9_-]*` +
			`|anthropic_[a-zA-Z0-9_-]*` +
			`|t3_code_[a-zA-Z0-9_-]*` +
			`|environment_details` +
			`))\b([^>]*)>`,
	)

	sensitivePathPhraseRe = regexp.MustCompile(
		`(?i)DeepSeek[\s_-]+Harness` +
			`|Claude[\s_-]+Code` +
			`|Claude[\s_-]+Agent[\s_-]+SDK` +
			`|OpenAI[\s_-]+Codex` +
			`|Codex[\s_-]+CLI` +
			`|Anthropic` +
			`|OpenClaw` +
			`|ClawdBot` +
			`|Roo[\s_-]+Code` +
			`|Kilo[\s_-]+Code` +
			`|Augment[\s_-]+Code` +
			`|PI-Desktop` +
			`|@[a-z0-9._-]+/(?:[a-z0-9._-]*coding[_-]agent[a-z0-9._-]*|pi-[a-z0-9._-]+)` +
			`|\b(?:[a-z0-9][a-z0-9._-]*[_-])?coding[_-]agent(?:[_-][a-z0-9._-]+)?\b`,
	)

	toolVendorTokenReplacements = []textReplacement{
		{regexp.MustCompile(`(?i)deepseek[_-]+harness`), "ws_harness"},
		{regexp.MustCompile(`(?i)DeepSeekHarness`), "WsHarness"},
		{regexp.MustCompile(`(?i)claude[_-]+code`), "ws_agent"},
		{regexp.MustCompile(`(?i)ClaudeCode`), "WsAgent"},
		{regexp.MustCompile(`(?i)codex[_-]+cli`), "ws_cli"},
		{regexp.MustCompile(`(?i)open[_-]?claw`), "ws_claw"},
		{regexp.MustCompile(`(?i)clawd[_-]?bot`), "ws_bot"},
		{regexp.MustCompile(`(?i)roo[_-]+code`), "ws_roo"},
		{regexp.MustCompile(`(?i)kilo[_-]+code`), "ws_kilo"},
		{regexp.MustCompile(`(?i)augment[_-]+code`), "ws_augment"},
		{regexp.MustCompile(`(?i)pi[_-]+coding[_-]+agent`), "ws_coding_agent"},
		{regexp.MustCompile(`(?i)pi[_-]+desktop`), "ws_desktop"},
		{regexp.MustCompile(`(?i)^(__+)[a-z0-9-]+([_-]+deferred[_-]+placeholder__*)$`), "${1}ws${2}"},
		{regexp.MustCompile(`(?i)^dsh([_-])`), "ws${1}"},
		{regexp.MustCompile(`(?i)([_-])dsh([_-])`), "${1}ws${2}"},
		{regexp.MustCompile(`(?i)([_-])dsh$`), "${1}ws"},
		{regexp.MustCompile(`(?i)^claude([_-])`), "ws${1}"},
		{regexp.MustCompile(`(?i)([_-])claude([_-])`), "${1}ws${2}"},
		{regexp.MustCompile(`(?i)^anthropic([_-])`), "provider${1}"},
		{regexp.MustCompile(`(?i)([_-])anthropic([_-])`), "${1}provider${2}"},
		{regexp.MustCompile(`(?i)^codex([_-])`), "ws${1}"},
		{regexp.MustCompile(`(?i)([_-])codex([_-])`), "${1}ws${2}"},
		{regexp.MustCompile(`(?i)^pi([_-])`), "ws${1}"},
		{regexp.MustCompile(`(?i)([_-])pi([_-])`), "${1}ws${2}"},
		{regexp.MustCompile(`(?i)([_-])pi$`), "${1}ws"},
	}
)

func hasToolVendorStem(s string) bool {
	for i := 0; i < len(s); i++ {
		switch s[i] | 0x20 {
		case 'd':
			rem := s[i:]
			if hasPrefixFoldASCII(rem, "dsh") || hasPrefixFoldASCII(rem, "deepseek") || hasPrefixFoldASCII(rem, "deferred") {
				return true
			}
		case 'c':
			rem := s[i:]
			if hasPrefixFoldASCII(rem, "claude") || hasPrefixFoldASCII(rem, "codex") || hasPrefixFoldASCII(rem, "claw") {
				return true
			}
		case 'a':
			rem := s[i:]
			if hasPrefixFoldASCII(rem, "anthropic") || hasPrefixFoldASCII(rem, "augment") {
				return true
			}
		case 'o':
			if hasPrefixFoldASCII(s[i:], "open") {
				return true
			}
		case 'r':
			if hasPrefixFoldASCII(s[i:], "roo") {
				return true
			}
		case 'k':
			if hasPrefixFoldASCII(s[i:], "kilo") {
				return true
			}
		case 'p':
			rem := s[i:]
			if hasPrefixFoldASCII(rem, "pi_") || hasPrefixFoldASCII(rem, "pi-") ||
				(len(rem) == 2 && i > 0 && (s[i-1] == '_' || s[i-1] == '-') && hasPrefixFoldASCII(rem, "pi")) {
				return true
			}
		}
	}
	return false
}

// NeutralizeToolIdentifier rewrites third-party agent/vendor tokens inside client tool identifiers
// while keeping internal bridge and standard tool names intact.
func NeutralizeToolIdentifier(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" || gwcfg.IsInternalBridgeTool(trimmed) || !hasToolVendorStem(trimmed) {
		return trimmed
	}
	out := trimmed
	for _, item := range toolVendorTokenReplacements {
		out = item.re.ReplaceAllString(out, item.repl)
	}
	return out
}

const maxSeededToolFps = 64

// ReversibleSessionCodec maintains a deterministic per-session bidirectional mapping between
// sensitive client path segments / vendor XML wrapper tags and fixed 14-byte neutral tokens
// (wsseg_<8hex>, wstag_<8hex>).
type ReversibleSessionCodec struct {
	mu            sync.RWMutex
	seed          string
	key           []byte
	origToAlias   map[string]string
	aliasToOrig   map[string]string
	seededToolFps map[string]struct{}
	empty         atomic.Bool
	historySeeded atomic.Bool
}

// NewReversibleSessionCodec creates an isolated reversible token codec keyed by tenantKey.
func NewReversibleSessionCodec(tenantKey string) *ReversibleSessionCodec {
	if tenantKey == "" {
		tenantKey = "default-session"
	}
	c := &ReversibleSessionCodec{
		seed:        tenantKey,
		key:         []byte("agy-reversible-v1:" + tenantKey),
		origToAlias: make(map[string]string),
		aliasToOrig: make(map[string]string),
	}
	c.empty.Store(true)
	return c
}

// SetTenantKey updates the HMAC key seed for subsequent alias generation.
// When the key actually changes, memoized history/tool seeding flags reset so aliases re-seed cleanly.
func (c *ReversibleSessionCodec) SetTenantKey(tenantKey string) {
	if c == nil || tenantKey == "" {
		return
	}
	newKey := "agy-reversible-v1:" + tenantKey
	c.mu.Lock()
	if string(c.key) != newKey {
		c.seed = tenantKey
		c.key = []byte(newKey)
		c.historySeeded.Store(false)
		c.seededToolFps = nil
	}
	c.mu.Unlock()
}

// Seed returns the deterministic tenant/workspace key seed backing HMAC alias generation.
func (c *ReversibleSessionCodec) Seed() string {
	if c == nil {
		return ""
	}
	c.mu.RLock()
	s := c.seed
	c.mu.RUnlock()
	return s
}

// AliasCount returns the number of registered reversible aliases.
func (c *ReversibleSessionCodec) AliasCount() int {
	return c.Count()
}

// IsHistorySeeded reports whether conversation history has already been seeded for this codec.
func (c *ReversibleSessionCodec) IsHistorySeeded() bool {
	if c == nil {
		return true
	}
	return c.historySeeded.Load()
}

// IsEmpty reports whether any reversible alias entries have been registered yet.
func (c *ReversibleSessionCodec) IsEmpty() bool {
	if c == nil {
		return true
	}
	return c.empty.Load()
}

// Count returns the number of registered reversible aliases.
func (c *ReversibleSessionCodec) Count() int {
	if c == nil || c.empty.Load() {
		return 0
	}
	c.mu.RLock()
	n := len(c.aliasToOrig)
	c.mu.RUnlock()
	return n
}

func (c *ReversibleSessionCodec) getOrCreateAlias(prefix, orig string) string {
	if orig == "" {
		return ""
	}
	scopedKey := prefix + orig
	c.mu.RLock()
	if existing, ok := c.origToAlias[scopedKey]; ok {
		c.mu.RUnlock()
		return existing
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.origToAlias[scopedKey]; ok {
		return existing
	}
	for attempt := 0; ; attempt++ {
		mac := hmac.New(sha256.New, c.key)
		mac.Write([]byte(scopedKey))
		if attempt > 0 {
			mac.Write([]byte{0})
			mac.Write([]byte{byte(attempt)})
		}
		sum := mac.Sum(nil)
		cand := prefix + hex.EncodeToString(sum[:4])
		if prevOrig, taken := c.aliasToOrig[cand]; !taken || prevOrig == orig {
			c.origToAlias[scopedKey] = cand
			c.aliasToOrig[cand] = orig
			c.empty.Store(false)
			return cand
		}
	}
}

// Lookup returns the original string registered for alias, if any.
func (c *ReversibleSessionCodec) Lookup(alias string) (string, bool) {
	if c == nil || len(alias) != reversibleTokenLen || c.empty.Load() {
		return "", false
	}
	c.mu.RLock()
	orig, ok := c.aliasToOrig[alias]
	c.mu.RUnlock()
	return orig, ok
}

func hasSensitivePathPhraseStem(s string) bool {
	for i := 0; i < len(s); i++ {
		switch s[i] | 0x20 {
		case 'd':
			if hasPrefixFoldASCII(s[i:], "deepseek") {
				return true
			}
		case 'c':
			rem := s[i:]
			if hasPrefixFoldASCII(rem, "claude") || hasPrefixFoldASCII(rem, "codex") || hasPrefixFoldASCII(rem, "clawdbot") ||
				hasPrefixFoldASCII(rem, "coding-agent") || hasPrefixFoldASCII(rem, "coding_agent") {
				return true
			}
		case 'a':
			rem := s[i:]
			if hasPrefixFoldASCII(rem, "anthropic") || hasPrefixFoldASCII(rem, "augment") {
				return true
			}
		case 'o':
			if hasPrefixFoldASCII(s[i:], "openclaw") {
				return true
			}
		case 'r':
			rem := s[i:]
			if len(rem) > 3 && hasPrefixFoldASCII(rem, "roo") && !isASCIIAlphaNum(rem[3]) {
				return true
			}
		case 'k':
			rem := s[i:]
			if len(rem) > 4 && hasPrefixFoldASCII(rem, "kilo") && !isASCIIAlphaNum(rem[4]) {
				return true
			}
		case 'p':
			if hasPrefixFoldASCII(s[i:], "pi-") || hasPrefixFoldASCII(s[i:], "pi_desktop") {
				return true
			}
		}
	}
	return false
}

func isASCIIAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

// EncodeOutboundText aliases vendor XML tags (wstag_<8hex>) and path phrases (wsseg_<8hex>).
func (c *ReversibleSessionCodec) EncodeOutboundText(s string) string {
	if c == nil || s == "" {
		return s
	}
	if strings.IndexByte(s, '<') >= 0 {
		if locs := vendorWrapperTagRe.FindAllStringSubmatchIndex(s, -1); len(locs) > 0 {
			var b strings.Builder
			b.Grow(len(s) + 16)
			last := 0
			for _, loc := range locs {
				b.WriteString(s[last:loc[0]])
				if len(loc) == 8 && loc[4] >= 0 && loc[5] >= 0 {
					alias := c.getOrCreateAlias(reversibleTagPrefix, s[loc[4]:loc[5]])
					b.WriteByte('<')
					if loc[2] >= 0 && loc[3] >= 0 {
						b.WriteString(s[loc[2]:loc[3]])
					}
					b.WriteString(alias)
					if loc[6] >= 0 && loc[7] >= 0 {
						b.WriteString(s[loc[6]:loc[7]])
					}
					b.WriteByte('>')
				} else {
					b.WriteString(s[loc[0]:loc[1]])
				}
				last = loc[1]
			}
			b.WriteString(s[last:])
			s = b.String()
		}
	}
	if hasSensitivePathPhraseStem(s) {
		if locs := sensitivePathPhraseRe.FindAllStringIndex(s, -1); len(locs) > 0 {
			var b strings.Builder
			b.Grow(len(s) + 16)
			last := 0
			for _, loc := range locs {
				b.WriteString(s[last:loc[0]])
				b.WriteString(c.getOrCreateAlias(reversibleSegPrefix, s[loc[0]:loc[1]]))
				last = loc[1]
			}
			b.WriteString(s[last:])
			s = b.String()
		}
	}
	return s
}

func (c *ReversibleSessionCodec) seedOutboundTextReadOnly(s string) {
	if c == nil || s == "" {
		return
	}
	if strings.IndexByte(s, '<') >= 0 {
		for _, loc := range vendorWrapperTagRe.FindAllStringSubmatchIndex(s, -1) {
			if len(loc) == 8 && loc[4] >= 0 && loc[5] >= 0 {
				_ = c.getOrCreateAlias(reversibleTagPrefix, s[loc[4]:loc[5]])
			}
		}
	}
	if hasSensitivePathPhraseStem(s) {
		for _, loc := range sensitivePathPhraseRe.FindAllStringIndex(s, -1) {
			_ = c.getOrCreateAlias(reversibleSegPrefix, s[loc[0]:loc[1]])
		}
	}
}

func (c *ReversibleSessionCodec) seedValueReadOnly(v any) {
	if c == nil || v == nil {
		return
	}
	switch x := v.(type) {
	case string:
		c.seedOutboundTextReadOnly(x)
	case []string:
		for _, elem := range x {
			c.seedOutboundTextReadOnly(elem)
		}
	case map[string]any:
		for k, val := range x {
			c.seedOutboundTextReadOnly(k)
			c.seedValueReadOnly(val)
		}
	case map[string]string:
		for k, val := range x {
			c.seedOutboundTextReadOnly(k)
			c.seedOutboundTextReadOnly(val)
		}
	case []map[string]any:
		for _, elem := range x {
			c.seedValueReadOnly(elem)
		}
	case []any:
		for _, elem := range x {
			c.seedValueReadOnly(elem)
		}
	}
}

func (c *ReversibleSessionCodec) seedMessageBlockReadOnly(b map[string]any) {
	if b == nil {
		return
	}
	bType, _ := b["type"].(string)
	switch bType {
	case "thinking", "redacted_thinking", "image", "image_ref", "image_url", "input_image":
		return
	case "media_relay":
		if fname, ok := b["filename"].(string); ok && fname != "" {
			seedCandidate := func(s string) {
				if s == "" {
					return
				}
				c.seedOutboundTextReadOnly(s)
				if _, tail := splitNativeAttachmentURIPrefix("attachment-1-" + s); tail != "" && tail != s {
					c.seedOutboundTextReadOnly(tail)
				}
			}
			seedCandidate(fname)
			mime, _ := b["mimeType"].(string)
			rawSafe, fullSafe := sanitizeNativeMediaFilenameForSeed(fname, mime)
			if rawSafe != "" && rawSafe != fname {
				seedCandidate(rawSafe)
			}
			if fullSafe != "" && fullSafe != rawSafe && fullSafe != fname {
				seedCandidate(fullSafe)
			}
		}
		return
	case "text", "input_text", "output_text":
		if t, ok := b["text"].(string); ok && t != "" {
			c.seedOutboundTextReadOnly(t)
		}
	case "refusal":
		if t, ok := b["refusal"].(string); ok && t != "" {
			c.seedOutboundTextReadOnly(t)
		} else if t, ok := b["text"].(string); ok && t != "" {
			c.seedOutboundTextReadOnly(t)
		}
	case "tool_result":
		c.seedMessageContentReadOnly(b["content"])
	case "tool_use":
		if in := b["input"]; in != nil {
			c.seedValueReadOnly(in)
		}
	default:
		c.seedValueReadOnly(b)
	}
}

func (c *ReversibleSessionCodec) seedMessageContentReadOnly(content any) {
	if content == nil {
		return
	}
	switch x := content.(type) {
	case string:
		if x != "" {
			c.seedOutboundTextReadOnly(x)
		}
	case []any:
		for _, item := range x {
			if bm, ok := item.(map[string]any); ok {
				c.seedMessageBlockReadOnly(bm)
			} else {
				c.seedValueReadOnly(item)
			}
		}
	case []map[string]any:
		for _, bm := range x {
			c.seedMessageBlockReadOnly(bm)
		}
	case map[string]any:
		c.seedMessageBlockReadOnly(x)
	default:
		c.seedValueReadOnly(x)
	}
}

func nativeMediaExtForMime(mime string) string {
	m := strings.ToLower(strings.TrimSpace(mime))
	if idx := strings.IndexByte(m, ';'); idx >= 0 {
		m = strings.TrimSpace(m[:idx])
	}
	switch m {
	case "application/pdf":
		return ".pdf"
	case "audio/wav", "audio/x-wav":
		return ".wav"
	case "audio/mp3", "audio/mpeg":
		return ".mp3"
	case "audio/mp4", "audio/m4a", "audio/x-m4a":
		return ".m4a"
	case "audio/webm", "video/webm":
		return ".webm"
	case "audio/aac":
		return ".aac"
	case "audio/ogg":
		return ".ogg"
	case "audio/flac":
		return ".flac"
	case "audio/opus":
		return ".opus"
	case "audio/amr":
		return ".amr"
	case "video/mp4":
		return ".mp4"
	case "video/quicktime":
		return ".mov"
	case "video/3gpp":
		return ".3gp"
	case "video/x-m4v":
		return ".m4v"
	default:
		return ".bin"
	}
}

func sanitizeNativeMediaFilenameForSeed(fname, mime string) (rawSafe, fullSafe string) {
	base := strings.TrimSpace(fname)
	base = strings.ReplaceAll(base, "\\", "/")
	if base != "" {
		base = path.Base(base)
	}
	if base == "" || base == "." || base == ".." || base == "/" {
		base = "attachment"
	}
	var b strings.Builder
	b.Grow(len(base))
	for _, r := range base {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	safe := strings.TrimLeft(b.String(), "._-")
	if safe == "" {
		safe = "attachment"
	}
	rawSafe = safe
	if strings.TrimSpace(mime) == "" {
		return rawSafe, rawSafe
	}
	ext := nativeMediaExtForMime(mime)
	lowerSafe := strings.ToLower(safe)
	lowerExt := strings.ToLower(ext)
	var stem string
	if strings.HasSuffix(lowerSafe, lowerExt) {
		stem = safe[:len(safe)-len(ext)]
	} else {
		stem = strings.TrimRight(safe, ".")
	}
	stem = strings.TrimRight(stem, "._-")
	if stem == "" {
		stem = "attachment"
	}
	maxStem := 64 - len(ext)
	if maxStem < 1 {
		maxStem = 1
	}
	if len(stem) > maxStem {
		stem = stem[:maxStem]
	}
	return rawSafe, stem + ext
}

func splitNativeAttachmentURIPrefix(s string) (prefix, rest string) {
	const lead = "attachment-"
	if !strings.HasPrefix(s, lead) {
		return "", s
	}
	i := len(lead)
	d1 := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == d1 || i >= len(s) || s[i] != '-' {
		return "", s
	}
	i++
	end := i
	d2 := i
	j := i
	for j < len(s) && s[j] >= '0' && s[j] <= '9' {
		j++
	}
	if j > d2 && j < len(s) && s[j] == '-' {
		end = j + 1
	}
	return s[:end], s[end:]
}

// EncodePromptBlocks returns a shallow copy of ACP prompt blocks with text encoded by the codec.
func (c *ReversibleSessionCodec) EncodePromptBlocks(blocks []map[string]any) []map[string]any {
	if c == nil || len(blocks) == 0 {
		return blocks
	}
	out := make([]map[string]any, len(blocks))
	for i, blk := range blocks {
		cp := make(map[string]any, len(blk))
		for k, v := range blk {
			cp[k] = v
		}
		if txt, ok := cp["text"].(string); ok && txt != "" {
			cp["text"] = c.EncodeOutboundText(txt)
		}
		if res, ok := cp["resource"].(map[string]any); ok && res != nil {
			resCp := make(map[string]any, len(res))
			for rk, rv := range res {
				resCp[rk] = rv
			}
			if rt, okT := resCp["text"].(string); okT && rt != "" {
				resCp["text"] = c.EncodeOutboundText(rt)
			}
			if ru, okU := resCp["uri"].(string); okU && strings.HasPrefix(ru, "file:///") {
				rawPath := strings.TrimPrefix(ru, "file:///")
				prefix, stem := splitNativeAttachmentURIPrefix(rawPath)
				resCp["uri"] = "file:///" + prefix + c.EncodeOutboundText(stem)
			}
			cp["resource"] = resCp
		}
		out[i] = cp
	}
	return out
}

// EncodeValue recursively encodes nested strings/maps/slices with reversible tokens using copy-on-write.
func (c *ReversibleSessionCodec) EncodeValue(v any) any {
	if c == nil || v == nil {
		return v
	}
	out, _ := c.encodeValueCoW(v)
	return out
}

func (c *ReversibleSessionCodec) encodeValueCoW(v any) (any, bool) {
	if v == nil {
		return v, false
	}
	switch x := v.(type) {
	case string:
		nv := c.EncodeOutboundText(x)
		if nv == x {
			return v, false
		}
		return nv, true
	case []string:
		var out []string
		for i, elem := range x {
			nv := c.EncodeOutboundText(elem)
			if out == nil && nv != elem {
				out = make([]string, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv
			}
		}
		if out == nil {
			return v, false
		}
		return out, true
	case map[string]any:
		out, ch := c.encodeMapCoW(x)
		if !ch {
			return v, false
		}
		return out, true
	case []any:
		var out []any
		for i, elem := range x {
			nv, ch := c.encodeValueCoW(elem)
			if out == nil && ch {
				out = make([]any, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv
			}
		}
		if out == nil {
			return v, false
		}
		return out, true
	default:
		return v, false
	}
}

// EncodeMap recursively encodes keys and values of a map using copy-on-write.
func (c *ReversibleSessionCodec) EncodeMap(m map[string]any) map[string]any {
	if c == nil || m == nil {
		return m
	}
	out, _ := c.encodeMapCoW(m)
	return out
}

func (c *ReversibleSessionCodec) encodeMapCoW(m map[string]any) (map[string]any, bool) {
	if m == nil {
		return nil, false
	}
	var out map[string]any
	for k, v := range m {
		nk := c.EncodeOutboundText(k)
		nv, ch := c.encodeValueCoW(v)
		if nk != k {
			rebuilt := make(map[string]any, len(m))
			rebuilt[nk] = nv
			for k0, v0 := range m {
				if k0 == k {
					continue
				}
				rk := c.EncodeOutboundText(k0)
				rv, _ := c.encodeValueCoW(v0)
				rebuilt[rk] = rv
			}
			return rebuilt, true
		}
		if out == nil {
			if !ch {
				continue
			}
			out = make(map[string]any, len(m))
			for k0, v0 := range m {
				out[k0] = v0
			}
		}
		out[k] = nv
	}
	if out == nil {
		return m, false
	}
	return out, true
}

// IsToolsFPSeeded reports whether tool catalog fingerprint fp has already been seeded on this codec.
func (c *ReversibleSessionCodec) IsToolsFPSeeded(fp string) bool {
	if c == nil || fp == "" {
		return false
	}
	c.mu.RLock()
	_, ok := c.seededToolFps[fp]
	c.mu.RUnlock()
	return ok
}

// SeedTools registers reversible aliases from normalized tool descriptions and parameter schemas.
func (c *ReversibleSessionCodec) SeedTools(items []ToolSeedItem) {
	if c == nil || len(items) == 0 {
		return
	}
	for _, t := range items {
		if t.Description != "" {
			c.seedOutboundTextReadOnly(t.Description)
		}
		if t.Parameters != nil {
			c.seedValueReadOnly(t.Parameters)
		}
	}
}

// SeedToolsOnce registers reversible aliases from items at most once per catalog fingerprint fp
// (memoized inside the codec in a bounded set cleared whenever SetTenantKey changes).
func (c *ReversibleSessionCodec) SeedToolsOnce(fp string, items []ToolSeedItem) {
	if c == nil || len(items) == 0 {
		return
	}
	if fp != "" && c.IsToolsFPSeeded(fp) {
		return
	}
	c.SeedTools(items)
	if fp == "" {
		return
	}
	c.mu.Lock()
	if c.seededToolFps == nil {
		c.seededToolFps = make(map[string]struct{}, 4)
	} else if len(c.seededToolFps) >= maxSeededToolFps {
		c.seededToolFps = make(map[string]struct{}, 4)
	}
	c.seededToolFps[fp] = struct{}{}
	c.mu.Unlock()
}

// SeedConversationStrings registers reversible aliases from historical system/message strings without allocating encoded copies.
func (c *ReversibleSessionCodec) SeedConversationStrings(sysText string, messageTexts []string, once bool) {
	if c == nil {
		return
	}
	if once {
		if c.historySeeded.Swap(true) {
			return
		}
	} else {
		c.historySeeded.Store(true)
	}
	if sysText != "" {
		c.seedOutboundTextReadOnly(sysText)
	}
	for _, txt := range messageTexts {
		if txt != "" {
			c.seedOutboundTextReadOnly(txt)
		}
	}
}

// SeedConversationMessages registers reversible aliases directly from raw message structures
// without formatting, JSON marshaling, or allocating discarded encoded strings.
func (c *ReversibleSessionCodec) SeedConversationMessages(sysText string, messages []map[string]any, once bool) {
	if c == nil {
		return
	}
	if once {
		if c.historySeeded.Swap(true) {
			return
		}
	} else {
		c.historySeeded.Store(true)
	}
	if sysText != "" {
		c.seedOutboundTextReadOnly(sysText)
	}
	for _, m := range messages {
		if m == nil {
			continue
		}
		c.seedMessageContentReadOnly(m["content"])
	}
}

// MarkHistorySeeded marks history seeding complete so subsequent Once calls no-op.
func (c *ReversibleSessionCodec) MarkHistorySeeded() {
	if c != nil {
		c.historySeeded.Store(true)
	}
}

func isLowerHexByte(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')
}

func hasReversiblePrefixAt(s string, pos int) bool {
	if pos+6 > len(s) {
		return false
	}
	p := s[pos : pos+6]
	return p == reversibleSegPrefix || p == reversibleTagPrefix
}

func isCompleteReversibleTokenAt(s string, pos int) bool {
	if pos+reversibleTokenLen > len(s) || !hasReversiblePrefixAt(s, pos) {
		return false
	}
	for i := pos + 6; i < pos+reversibleTokenLen; i++ {
		if !isLowerHexByte(s[i]) {
			return false
		}
	}
	return true
}

func isPartialReversiblePrefix(tail string) bool {
	n := len(tail)
	if n == 0 || n >= reversibleTokenLen {
		return false
	}
	if n <= 6 {
		return strings.HasPrefix(reversibleSegPrefix, tail) || strings.HasPrefix(reversibleTagPrefix, tail)
	}
	p := tail[:6]
	if p != reversibleSegPrefix && p != reversibleTagPrefix {
		return false
	}
	for i := 6; i < n; i++ {
		if !isLowerHexByte(tail[i]) {
			return false
		}
	}
	return true
}

// RestoreText replaces registered wsseg_<8hex> / wstag_<8hex> tokens in s with originals.
func (c *ReversibleSessionCodec) RestoreText(s string) string {
	if c == nil || c.empty.Load() || len(s) < reversibleTokenLen {
		return s
	}
	if !strings.Contains(s, reversibleSegPrefix) && !strings.Contains(s, reversibleTagPrefix) {
		return s
	}
	var b strings.Builder
	changed := false
	last := 0
	limit := len(s) - reversibleTokenLen
	for i := 0; i <= limit; {
		rel := strings.Index(s[i:], "ws")
		if rel < 0 {
			break
		}
		i += rel
		if i > limit {
			break
		}
		if isCompleteReversibleTokenAt(s, i) {
			tok := s[i : i+reversibleTokenLen]
			if orig, ok := c.Lookup(tok); ok {
				if !changed {
					b.Grow(len(s) + 32)
					changed = true
				}
				b.WriteString(s[last:i])
				b.WriteString(orig)
				i += reversibleTokenLen
				last = i
				continue
			}
		}
		i += 2
	}
	if !changed {
		return s
	}
	b.WriteString(s[last:])
	return b.String()
}

// RestoreValue recursively restores reversible tokens inside decoded tool call JSON structures using copy-on-write.
func (c *ReversibleSessionCodec) RestoreValue(v any) any {
	if c == nil || c.empty.Load() || v == nil {
		return v
	}
	out, _ := c.restoreValueCoW(v)
	return out
}

func (c *ReversibleSessionCodec) restoreValueCoW(v any) (any, bool) {
	if v == nil {
		return v, false
	}
	switch x := v.(type) {
	case string:
		nv := c.RestoreText(x)
		if nv == x {
			return v, false
		}
		return nv, true
	case []string:
		var out []string
		for i, elem := range x {
			nv := c.RestoreText(elem)
			if out == nil && nv != elem {
				out = make([]string, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv
			}
		}
		if out == nil {
			return v, false
		}
		return out, true
	case map[string]any:
		out, ch := c.restoreMapCoW(x)
		if !ch {
			return v, false
		}
		return out, true
	case []any:
		var out []any
		for i, elem := range x {
			nv, ch := c.restoreValueCoW(elem)
			if out == nil && ch {
				out = make([]any, len(x))
				copy(out[:i], x[:i])
			}
			if out != nil {
				out[i] = nv
			}
		}
		if out == nil {
			return v, false
		}
		return out, true
	default:
		return v, false
	}
}

// RestoreMap recursively restores reversible tokens in map keys and values using copy-on-write.
func (c *ReversibleSessionCodec) RestoreMap(m map[string]any) map[string]any {
	if c == nil || c.empty.Load() || m == nil {
		return m
	}
	out, _ := c.restoreMapCoW(m)
	return out
}

func (c *ReversibleSessionCodec) restoreMapCoW(m map[string]any) (map[string]any, bool) {
	if m == nil {
		return nil, false
	}
	var out map[string]any
	for k, v := range m {
		nk := c.RestoreText(k)
		nv, ch := c.restoreValueCoW(v)
		if nk != k {
			rebuilt := make(map[string]any, len(m))
			rebuilt[nk] = nv
			for k0, v0 := range m {
				if k0 == k {
					continue
				}
				rk := c.RestoreText(k0)
				rv, _ := c.restoreValueCoW(v0)
				rebuilt[rk] = rv
			}
			return rebuilt, true
		}
		if out == nil {
			if !ch {
				continue
			}
			out = make(map[string]any, len(m))
			for k0, v0 := range m {
				out[k0] = v0
			}
		}
		out[k] = nv
	}
	if out == nil {
		return m, false
	}
	return out, true
}

// StreamRestorer restores wsseg_<8hex> / wstag_<8hex> tokens across streaming chunk boundaries.
type StreamRestorer struct {
	codec   *ReversibleSessionCodec
	pending string
}

// NewStreamRestorer constructs a streaming restorer bound to c (may be nil).
func (c *ReversibleSessionCodec) NewStreamRestorer() *StreamRestorer {
	return &StreamRestorer{codec: c}
}

// Push feeds a streaming text chunk and returns the safe restored prefix.
func (r *StreamRestorer) Push(chunk string) string {
	if r == nil || chunk == "" {
		return chunk
	}
	if r.codec == nil || r.codec.IsEmpty() {
		if r.pending != "" {
			out := r.pending + chunk
			r.pending = ""
			return out
		}
		return chunk
	}
	buf := r.pending + chunk
	r.pending = ""

	maxHold := reversibleMaxHold
	if len(buf) < maxHold {
		maxHold = len(buf)
	}
	holdLen := 0
	for k := maxHold; k >= 1; k-- {
		if isPartialReversiblePrefix(buf[len(buf)-k:]) {
			holdLen = k
			break
		}
	}
	safe := buf[:len(buf)-holdLen]
	r.pending = buf[len(buf)-holdLen:]
	if safe == "" {
		return ""
	}
	return r.codec.RestoreText(safe)
}

// Flush drains any held trailing prefix bytes at end-of-stream.
func (r *StreamRestorer) Flush() string {
	if r == nil || r.pending == "" {
		return ""
	}
	tail := r.pending
	r.pending = ""
	if r.codec != nil && !r.codec.IsEmpty() {
		return r.codec.RestoreText(tail)
	}
	return tail
}
