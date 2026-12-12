package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	defaultRemoteImageCacheMaxMB = 16
	remoteImageCacheMaxBytes     = defaultRemoteImageCacheMaxMB * 1024 * 1024
	remoteImageCacheTTL          = 15 * time.Minute
	remoteImageFetchTimeout      = 10 * time.Second
	remoteImageMaxRedirects      = 3
)

type cachedRemoteImage struct {
	key       string
	seq       uint64
	mime      string
	b64       string
	rawBytes  int
	digest    string
	expiresAt time.Time
}

type cacheOrderEntry struct {
	key string
	seq uint64
}

type imageInflight struct {
	done chan struct{}
	res  cachedRemoteImage
	err  error
}

// RemoteImageFetcher resolves remote http(s) images lazily with a bounded configurable
// (default 16MB via AGY_IMAGE_CACHE_MAX_MB / 15m TTL) content-addressed cache, singleflight
// deduplication, socket-level SSRF control, and mandatory 16-byte magic sniffing.
type RemoteImageFetcher struct {
	client *http.Client

	maxCacheBytesOverride int // optional per-instance cap in bytes (0 = use AGY_IMAGE_CACHE_MAX_MB)

	cacheMu    sync.Mutex
	cache      map[string]*cachedRemoteImage
	cacheOrder []cacheOrderEntry
	cacheBytes int
	nextSeq    uint64

	sfMu     sync.Mutex
	inflight map[string]*imageInflight
}

func (f *RemoteImageFetcher) maxCacheBytes() int {
	if f != nil && f.maxCacheBytesOverride > 0 {
		return f.maxCacheBytesOverride
	}
	return effectiveImageCacheMaxBytes()
}

func safePublicSocketControl(network, address string, c syscall.RawConn) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return fmt.Errorf("invalid remote image socket address %q", address)
	}
	if port != "80" && port != "443" {
		return fmt.Errorf("remote image port %q blocked by SSRF policy", port)
	}
	addr, err := netip.ParseAddr(host)
	if err != nil || !isPublicNetipAddr(addr) {
		return fmt.Errorf("non-public IP %q blocked by SSRF policy", host)
	}
	return nil
}

func newRemoteImageFetcher(dialControl func(network, address string, c syscall.RawConn) error) *RemoteImageFetcher {
	if dialControl == nil {
		dialControl = safePublicSocketControl
	}
	dialer := &net.Dialer{
		Timeout:   8 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   dialControl,
	}
	tr := &http.Transport{
		Proxy:                 nil, // Never inherit host proxy env vars that might reach internal services.
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   8 * time.Second,
		ResponseHeaderTimeout: 8 * time.Second,
	}
	cli := &http.Client{
		Transport: tr,
		Timeout:   remoteImageFetchTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= remoteImageMaxRedirects {
				return errors.New("exceeded maximum of 3 HTTP redirects")
			}
			if _, err := validateRemoteImageURLSyntax(req.URL.String(), "image_url"); err != nil {
				return err
			}
			return nil
		},
	}
	return &RemoteImageFetcher{
		client:   cli,
		cache:    make(map[string]*cachedRemoteImage),
		inflight: make(map[string]*imageInflight),
	}
}

var GlobalImageFetcher = newRemoteImageFetcher(nil)

func urlCacheKey(rawURL string) string {
	sum := sha256.Sum256([]byte(rawURL))
	return hex.EncodeToString(sum[:])
}

func (f *RemoteImageFetcher) getCached(key string, now time.Time) (cachedRemoteImage, bool) {
	f.cacheMu.Lock()
	defer f.cacheMu.Unlock()
	ent, ok := f.cache[key]
	if !ok {
		return cachedRemoteImage{}, false
	}
	if !ent.expiresAt.After(now) {
		f.deleteLocked(key)
		return cachedRemoteImage{}, false
	}
	return *ent, true
}

func (f *RemoteImageFetcher) deleteLocked(key string) {
	ent, ok := f.cache[key]
	if !ok {
		return
	}
	f.cacheBytes -= len(ent.b64) + ent.rawBytes
	if f.cacheBytes < 0 {
		f.cacheBytes = 0
	}
	delete(f.cache, key)
}

func (f *RemoteImageFetcher) putCached(key string, item cachedRemoteImage, now time.Time) {
	maxBytes := f.maxCacheBytes()
	cost := len(item.b64) + item.rawBytes
	if maxBytes <= 0 || cost <= 0 || cost > maxBytes/2 {
		return
	}
	f.cacheMu.Lock()
	defer f.cacheMu.Unlock()
	// Sweep expired entries lazily
	for k, ent := range f.cache {
		if !ent.expiresAt.After(now) {
			f.deleteLocked(k)
		}
	}
	if _, exists := f.cache[key]; exists {
		f.deleteLocked(key)
	}
	for f.cacheBytes+cost > maxBytes && len(f.cacheOrder) > 0 {
		oldest := f.cacheOrder[0]
		f.cacheOrder = f.cacheOrder[1:]
		if cur, ok := f.cache[oldest.key]; ok && cur.seq == oldest.seq {
			f.deleteLocked(oldest.key)
		}
	}
	if len(f.cacheOrder) > 4096 {
		// Compact dead tombstones whose sequence was superseded or expired.
		compacted := make([]cacheOrderEntry, 0, len(f.cache))
		for _, entry := range f.cacheOrder {
			if cur, ok := f.cache[entry.key]; ok && cur.seq == entry.seq {
				compacted = append(compacted, entry)
			}
		}
		f.cacheOrder = compacted
	}
	f.nextSeq++
	item.key = key
	item.seq = f.nextSeq
	item.expiresAt = now.Add(remoteImageCacheTTL)
	copyItem := item
	f.cache[key] = &copyItem
	f.cacheOrder = append(f.cacheOrder, cacheOrderEntry{key: key, seq: item.seq})
	f.cacheBytes += cost
}

func (f *RemoteImageFetcher) Fetch(ctx context.Context, rawURL, fieldPath string) (cachedRemoteImage, error) {
	cleanURL, err := validateRemoteImageURLSyntax(rawURL, fieldPath)
	if err != nil {
		return cachedRemoteImage{}, err
	}
	key := urlCacheKey(cleanURL)
	now := time.Now()
	if hit, ok := f.getCached(key, now); ok {
		return hit, nil
	}

	f.sfMu.Lock()
	if call, ok := f.inflight[key]; ok {
		f.sfMu.Unlock()
		select {
		case <-call.done:
			return call.res, call.err
		case <-ctx.Done():
			return cachedRemoteImage{}, newMMError(http.StatusBadRequest, fieldPath, "request canceled while fetching remote image")
		}
	}
	call := &imageInflight{done: make(chan struct{})}
	f.inflight[key] = call
	f.sfMu.Unlock()

	go func() {
		fetchCtx, cancel := context.WithTimeout(context.Background(), remoteImageFetchTimeout)
		defer cancel()
		res, fetchErr := f.fetchUncached(fetchCtx, cleanURL, fieldPath)
		if fetchErr == nil {
			f.putCached(key, res, time.Now())
		}
		call.res = res
		call.err = fetchErr
		close(call.done)
		f.sfMu.Lock()
		if f.inflight[key] == call {
			delete(f.inflight, key)
		}
		f.sfMu.Unlock()
	}()

	select {
	case <-call.done:
		return call.res, call.err
	case <-ctx.Done():
		return cachedRemoteImage{}, newMMError(http.StatusBadRequest, fieldPath, "request canceled while fetching remote image")
	}
}

func (f *RemoteImageFetcher) fetchUncached(ctx context.Context, cleanURL, fieldPath string) (cachedRemoteImage, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cleanURL, nil)
	if err != nil {
		return cachedRemoteImage{}, newMMError(http.StatusBadRequest, fieldPath, "failed to construct remote image request")
	}
	req.Header.Set("Accept", "image/png, image/jpeg, image/webp, image/gif, image/heic, image/heif")
	req.Header.Set("User-Agent", "agy-acp-gateway/1.0")

	resp, err := f.client.Do(req)
	if err != nil {
		var mmErr *MultimodalValidationError
		if errors.As(err, &mmErr) {
			return cachedRemoteImage{}, mmErr
		}
		return cachedRemoteImage{}, newMMError(http.StatusBadRequest, fieldPath, "failed to fetch remote image URL: "+redactURLSecretsForError(err.Error()))
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return cachedRemoteImage{}, newMMError(http.StatusBadRequest, fieldPath, fmt.Sprintf("remote image URL returned HTTP %d", resp.StatusCode))
	}
	limit := MaxImageBytes
	if limit <= 0 {
		limit = 10 * 1024 * 1024
	}
	if resp.ContentLength > int64(limit) {
		return cachedRemoteImage{}, newMMError(http.StatusRequestEntityTooLarge, fieldPath, fmt.Sprintf("remote image Content-Length (%d bytes) exceeds %d byte limit", resp.ContentLength, limit))
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, int64(limit)+1))
	if err != nil {
		return cachedRemoteImage{}, newMMError(http.StatusBadRequest, fieldPath, "failed reading remote image body: "+redactURLSecretsForError(err.Error()))
	}
	if len(raw) == 0 {
		return cachedRemoteImage{}, newMMError(http.StatusBadRequest, fieldPath, "remote image body is empty")
	}
	if len(raw) > limit {
		return cachedRemoteImage{}, newMMError(http.StatusRequestEntityTooLarge, fieldPath, fmt.Sprintf("remote image exceeds %d byte limit", limit))
	}
	mime, ok := sniffAllowedImageMime(raw)
	if !ok || !allowedImageMimeMap[mime] {
		return cachedRemoteImage{}, newMMError(http.StatusBadRequest, fieldPath, "remote image payload failed PNG/JPEG/WEBP/GIF/HEIC/HEIF magic header verification")
	}
	normRaw, _, vErr := validateAndNormalizeImageBytes(mime, raw, fieldPath)
	if vErr != nil {
		return cachedRemoteImage{}, vErr
	}
	raw = normRaw
	return cachedRemoteImage{
		mime:     mime,
		b64:      base64.StdEncoding.EncodeToString(raw),
		rawBytes: len(raw),
		digest:   inlineImageDigest(mime, raw),
	}, nil
}

type mediaItemMeta struct {
	msgIdx int
	seq    int
	block  map[string]any
}

type resolvedMediaSlot struct {
	keep       bool
	anchorNum  int
	historyMsg string
	acpBlock   map[string]any
	rawBytes   int
}

func collectMessageMediaMeta(msgIdx int, m map[string]any) []mediaItemMeta {
	var out []mediaItemMeta
	seq := 0
	walkMessageMediaBlocks(m, func(b map[string]any, inTR bool) {
		bType, _ := b["type"].(string)
		switch bType {
		case "image", "image_ref", "image_url", "input_image":
			out = append(out, mediaItemMeta{msgIdx: msgIdx, seq: seq, block: b})
			seq++
		case "media_relay":
			if !inTR && isCanonicalMediaRelayBlock(b) {
				out = append(out, mediaItemMeta{msgIdx: msgIdx, seq: seq, block: b})
				seq++
			}
		}
	})
	return out
}

func sanitizeNativeMediaFilename(fname, mime string) string {
	ext := mediaExtForMime(mime)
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
	return stem + ext
}

func resolveCanonicalMediaRelayToNativeACPBlock(b map[string]any, seq int, usedURIs map[string]bool) (acpBlock map[string]any, rawBytes int, err error) {
	if !isCanonicalMediaRelayBlock(b) {
		return nil, 0, newMMError(http.StatusBadRequest, "messages", "non-canonical media_relay block rejected")
	}
	mime := normalizeMimeBase(stringFromMap(b, "mimeType"))
	dataStr, _ := b["data"].(string)
	if dataStr == "" {
		if raw, ok := b["rawBytes"].([]byte); ok && len(raw) > 0 {
			dataStr = base64.StdEncoding.EncodeToString(raw)
		}
	}
	if mime == "" || dataStr == "" {
		return nil, 0, newMMError(http.StatusBadRequest, "messages", "canonical media_relay block missing mimeType or base64 data")
	}
	decBytes, okN := toInt(b["decodedBytes"])
	if !okN || decBytes <= 0 {
		_, decBytes = estimateBase64DecodedBytes(dataStr)
	}
	if decBytes > nativeAcpMaxSingleMediaBytes {
		return nil, 0, newMMError(http.StatusRequestEntityTooLarge, "messages",
			fmt.Sprintf("media attachment (%d bytes) exceeds %d byte native single-item limit", decBytes, nativeAcpMaxSingleMediaBytes))
	}
	if strings.HasPrefix(mime, "audio/") {
		return map[string]any{
			"type":     "audio",
			"mimeType": mime,
			"data":     dataStr,
		}, decBytes, nil
	}
	if mime == "application/pdf" || strings.HasPrefix(mime, "video/") {
		fname, _ := b["filename"].(string)
		safeName := sanitizeNativeMediaFilename(fname, mime)
		uri := fmt.Sprintf("file:///attachment-%d-%s", seq, safeName)
		if usedURIs != nil {
			if usedURIs[uri] {
				for dup := 2; ; dup++ {
					cand := fmt.Sprintf("file:///attachment-%d-%d-%s", seq, dup, safeName)
					if !usedURIs[cand] {
						uri = cand
						break
					}
				}
			}
			usedURIs[uri] = true
		}
		return map[string]any{
			"type": "resource",
			"resource": map[string]any{
				"uri":      uri,
				"mimeType": mime,
				"blob":     dataStr,
			},
		}, decBytes, nil
	}
	return nil, 0, newMMError(http.StatusBadRequest, "messages", fmt.Sprintf("unsupported native multimodal MIME type %q", mime))
}

func messageHasCanonicalMediaRelay(m map[string]any) bool {
	found := false
	walkMessageMediaBlocks(m, func(b map[string]any, inTR bool) {
		if !inTR && isCanonicalMediaRelayBlock(b) {
			if bt, _ := b["type"].(string); bt == "media_relay" {
				found = true
			}
		}
	})
	return found
}

func resolveInlineOrRemoteBlock(ctx context.Context, fetcher *RemoteImageFetcher, b map[string]any, fieldPath string) (acpBlock map[string]any, rawBytes int, err error) {
	bType, _ := b["type"].(string)
	switch bType {
	case "image":
		if isCanonicalizedImageBlock(b) {
			bytesLen := inlineImageDecodedBytes(b)
			if MaxImageBytes > 0 && bytesLen > MaxImageBytes {
				return nil, 0, newMMError(http.StatusRequestEntityTooLarge, fieldPath, fmt.Sprintf("image (%d bytes) exceeds %d byte limit", bytesLen, MaxImageBytes))
			}
			return sanitizeACPImageBlock(b), bytesLen, nil
		}
		if src, ok := b["source"].(map[string]any); ok && b["data"] == nil {
			sType, _ := src["type"].(string)
			if sType == "base64" {
				if rawMime, _ := src["media_type"].(string); rawMime != "" {
					if strings.EqualFold(normalizeMimeBase(rawMime), "image/svg+xml") {
						return nil, 0, newMMError(http.StatusBadRequest, fieldPath+".source.media_type", "image/svg+xml attachments are not supported")
					}
					if !hasPrefixFold(strings.TrimSpace(rawMime), "image/") {
						return nil, 0, rejectUnsupportedMedia(rawMime, fieldPath+".source.media_type")
					}
				}
				dataStr, _ := src["data"].(string)
				canon, cErr := decodeAndCanonicalizeImageB64(dataStr, fieldPath, false)
				if cErr != nil {
					return nil, 0, cErr
				}
				return sanitizeACPImageBlock(canon), inlineImageDecodedBytes(canon), nil
			}
		}
		if dataStr, okD := b["data"].(string); okD {
			if rawMime, _ := b["mimeType"].(string); rawMime != "" {
				if strings.EqualFold(normalizeMimeBase(rawMime), "image/svg+xml") {
					return nil, 0, newMMError(http.StatusBadRequest, fieldPath+".mimeType", "image/svg+xml attachments are not supported")
				}
				if !hasPrefixFold(strings.TrimSpace(rawMime), "image/") {
					return nil, 0, rejectUnsupportedMedia(rawMime, fieldPath+".mimeType")
				}
			}
			canon, cErr := decodeAndCanonicalizeImageB64(dataStr, fieldPath, false)
			if cErr != nil {
				return nil, 0, cErr
			}
			return sanitizeACPImageBlock(canon), inlineImageDecodedBytes(canon), nil
		}
		return nil, 0, newMMError(http.StatusBadRequest, fieldPath, "image block missing base64 data")
	case "image_ref":
		uStr, _ := b["url"].(string)
		img, fErr := fetcher.Fetch(ctx, uStr, fieldPath)
		if fErr != nil {
			return nil, 0, fErr
		}
		return map[string]any{"type": "image", "mimeType": img.mime, "data": img.b64}, img.rawBytes, nil
	case "image_url", "input_image":
		var uStr string
		switch u := b["image_url"].(type) {
		case string:
			uStr = u
		case map[string]any:
			uStr, _ = u["url"].(string)
		}
		if uStr == "" {
			uStr, _ = b["url"].(string)
		}
		norm, nErr := normalizeURLOrDataImageBlock(uStr, fieldPath, false)
		if nErr != nil {
			return nil, 0, nErr
		}
		if norm["type"] == "image" {
			return sanitizeACPImageBlock(norm), inlineImageDecodedBytes(norm), nil
		}
		uClean, _ := norm["url"].(string)
		img, fErr := fetcher.Fetch(ctx, uClean, fieldPath)
		if fErr != nil {
			return nil, 0, fErr
		}
		return map[string]any{"type": "image", "mimeType": img.mime, "data": img.b64}, img.rawBytes, nil
	default:
		return nil, 0, nil
	}
}

func resolveToolResultImages(ctx context.Context, fetcher *RemoteImageFetcher, matched []ToolResultInput, model *ModelInfo) ([]ToolResultInput, error) {
	if fetcher == nil {
		fetcher = GlobalImageFetcher
	}
	maxImgs := effectiveModelMaxImages(model)
	maxBytes := MaxPromptImageBytes
	if maxBytes <= 0 {
		maxBytes = 32 * 1024 * 1024
	}
	totalImgs := 0
	totalBytes := 0
	out := make([]ToolResultInput, len(matched))
	for i, tr := range matched {
		out[i] = tr
		if len(tr.Images) == 0 {
			continue
		}
		resolvedImgs := make([]map[string]any, 0, len(tr.Images))
		for j, img := range tr.Images {
			totalImgs++
			if maxImgs > 0 && totalImgs > maxImgs {
				return nil, newMMError(http.StatusBadRequest, fmt.Sprintf("tool_result[%d].images[%d]", i, j), fmt.Sprintf("tool result images (%d) exceed model limit of %d", totalImgs, maxImgs))
			}
			acpBlk, bLen, err := resolveInlineOrRemoteBlock(ctx, fetcher, img, fmt.Sprintf("tool_result[%d].images[%d]", i, j))
			if err != nil {
				return nil, err
			}
			totalBytes += bLen
			if totalBytes > maxBytes {
				return nil, newMMError(http.StatusRequestEntityTooLarge, fmt.Sprintf("tool_result[%d].images[%d]", i, j), fmt.Sprintf("tool result total image payload (%d bytes) exceeds %d byte prompt limit", totalBytes, maxBytes))
			}
			if acpBlk != nil {
				resolvedImgs = append(resolvedImgs, acpBlk)
			}
		}
		out[i].Images = resolvedImgs
	}
	return out, nil
}

func resolveAndBuildPromptBlocks(ctx context.Context, fetcher *RemoteImageFetcher, unseenMessages []map[string]any, isRollover bool, allMessages []map[string]any, maxChars int, model *ModelInfo) ([]map[string]any, error) {
	if maxChars <= 0 {
		maxChars = MaxTranscriptChar
	}
	if fetcher == nil {
		fetcher = GlobalImageFetcher
	}
	if ctx == nil {
		ctx = context.Background()
	}
	maxImgs := effectiveModelMaxImages(model)
	maxBytes := MaxPromptImageBytes
	if maxBytes <= 0 {
		maxBytes = 32 * 1024 * 1024
	}

	resolveWindow := func(historyMsgs, currentMsgs []map[string]any) (histImgs, curImgs []map[string]any, notesByMsg map[int][]string, err error) {
		notesByMsg = make(map[int][]string)
		keptCount := 0
		keptBytes := 0
		effMaxBytes := maxBytes
		hasNativeMedia := false
		for _, m := range currentMsgs {
			if messageHasCanonicalMediaRelay(m) {
				hasNativeMedia = true
				break
			}
		}
		if !hasNativeMedia {
			for _, m := range historyMsgs {
				if messageHasCanonicalMediaRelay(m) {
					hasNativeMedia = true
					break
				}
			}
		}
		if hasNativeMedia && effMaxBytes > nativeAcpMaxPromptMediaBytes {
			effMaxBytes = nativeAcpMaxPromptMediaBytes
		}
		mediaSeq := 0
		usedURIs := make(map[string]bool)

		// 1. Current turn is strictly enforced (no silent dropping; 400/413 on failure or overflow).
		for mi, m := range currentMsgs {
			metas := collectMessageMediaMeta(mi, m)
			for _, mm := range metas {
				if maxImgs > 0 && keptCount+1 > maxImgs {
					return nil, nil, nil, newMMError(http.StatusBadRequest, "messages", fmt.Sprintf("current turn exceeds model limit of %d images", maxImgs))
				}
				var acpBlk map[string]any
				var bLen int
				var rErr error
				if isCanonicalMediaRelayBlock(mm.block) {
					mediaSeq++
					acpBlk, bLen, rErr = resolveCanonicalMediaRelayToNativeACPBlock(mm.block, mediaSeq, usedURIs)
				} else {
					acpBlk, bLen, rErr = resolveInlineOrRemoteBlock(ctx, fetcher, mm.block, "messages")
				}
				if rErr != nil {
					return nil, nil, nil, rErr
				}
				if keptBytes+bLen > effMaxBytes {
					return nil, nil, nil, newMMError(http.StatusRequestEntityTooLarge, "messages", fmt.Sprintf("current turn media (%d bytes) exceeds %d byte prompt limit", keptBytes+bLen, effMaxBytes))
				}
				keptCount++
				keptBytes += bLen
				if acpBlk != nil {
					curImgs = append(curImgs, acpBlk)
				}
			}
		}

		if len(historyMsgs) == 0 {
			return nil, curImgs, notesByMsg, nil
		}

		// 2. Walk history newest-to-oldest within remaining count & byte budget.
		msgSlots := make([][]resolvedMediaSlot, len(historyMsgs))
		for i := len(historyMsgs) - 1; i >= 0; i-- {
			metas := collectMessageMediaMeta(i, historyMsgs[i])
			slots := make([]resolvedMediaSlot, len(metas))
			for j := len(metas) - 1; j >= 0; j-- {
				isMediaRelay := isCanonicalMediaRelayBlock(metas[j].block)
				omitMsg := "[Earlier image omitted due to prompt image budget]"
				if isMediaRelay {
					omitMsg = "[Earlier media omitted due to prompt media budget]"
				}
				if (maxImgs > 0 && keptCount >= maxImgs) || keptBytes >= effMaxBytes {
					slots[j] = resolvedMediaSlot{historyMsg: omitMsg}
					continue
				}
				var acpBlk map[string]any
				var bLen int
				var rErr error
				if isMediaRelay {
					mediaSeq++
					acpBlk, bLen, rErr = resolveCanonicalMediaRelayToNativeACPBlock(metas[j].block, mediaSeq, usedURIs)
				} else {
					acpBlk, bLen, rErr = resolveInlineOrRemoteBlock(ctx, fetcher, metas[j].block, fmt.Sprintf("messages[%d]", i))
				}
				if rErr != nil {
					if ctx.Err() != nil {
						return nil, nil, nil, ctx.Err()
					}
					if isMediaRelay {
						slots[j] = resolvedMediaSlot{historyMsg: omitMsg}
						continue
					}
					// If an earlier remote image expired during rollover, keep the rollover alive with a note.
					if metas[j].block["type"] == "image_ref" || metas[j].block["type"] == "image_url" || metas[j].block["type"] == "input_image" {
						slots[j] = resolvedMediaSlot{historyMsg: "[Earlier remote image unavailable during rollover]"}
						continue
					}
					slots[j] = resolvedMediaSlot{historyMsg: omitMsg}
					continue
				}
				if keptBytes+bLen > effMaxBytes {
					slots[j] = resolvedMediaSlot{historyMsg: omitMsg}
					continue
				}
				keptCount++
				keptBytes += bLen
				slots[j] = resolvedMediaSlot{keep: true, acpBlock: acpBlk, rawBytes: bLen}
			}
			msgSlots[i] = slots
		}

		// 3. Assign chronological anchors for kept historical media.
		anchorIdx := 0
		for i := 0; i < len(historyMsgs); i++ {
			for j := range msgSlots[i] {
				sl := &msgSlots[i][j]
				if sl.keep && sl.acpBlock != nil {
					anchorIdx++
					sl.anchorNum = anchorIdx
					kb := sl.rawBytes / 1024
					if kb < 1 {
						kb = 1
					}
					blkType, _ := sl.acpBlock["type"].(string)
					switch blkType {
					case "audio":
						mimeStr, _ := sl.acpBlock["mimeType"].(string)
						if mimeStr == "" {
							mimeStr = "audio"
						}
						sl.historyMsg = fmt.Sprintf("[Audio #%d (%s, ~%dKB)]", anchorIdx, mimeStr, kb)
					case "resource":
						mimeStr := ""
						if res, ok := sl.acpBlock["resource"].(map[string]any); ok {
							mimeStr, _ = res["mimeType"].(string)
						}
						if mimeStr == "" {
							mimeStr = "media"
						}
						sl.historyMsg = fmt.Sprintf("[Media #%d (%s, ~%dKB)]", anchorIdx, mimeStr, kb)
					default:
						mimeStr, _ := sl.acpBlock["mimeType"].(string)
						if mimeStr == "" {
							mimeStr = "image"
						}
						sl.historyMsg = fmt.Sprintf("[Image #%d (%s, ~%dKB)]", anchorIdx, mimeStr, kb)
					}
					histImgs = append(histImgs, sl.acpBlock)
				}
				if sl.historyMsg != "" {
					notesByMsg[i] = append(notesByMsg[i], sl.historyMsg)
				}
			}
		}
		return histImgs, curImgs, notesByMsg, nil
	}

	if isRollover && len(allMessages) > 1 {
		var cleanAll []map[string]any
		for _, msg := range allMessages {
			if isFailedErrorTurnMessage(msg) {
				if len(cleanAll) > 0 && cleanAll[len(cleanAll)-1]["role"] == "user" && !messageHasToolResult(cleanAll[len(cleanAll)-1]) {
					cleanAll = cleanAll[:len(cleanAll)-1]
				}
				continue
			}
			cleanAll = append(cleanAll, msg)
		}
		if len(cleanAll) == 0 {
			cleanAll = allMessages
		}

		curStart := rolloverCurrentTurnStart(cleanAll)
		historyMsgs := cleanAll[:curStart]
		currentMsgs := cleanAll[curStart:]

		histImgs, curImgs, notesByMsg, err := resolveWindow(historyMsgs, currentMsgs)
		if err != nil {
			return nil, err
		}

		var historyItems []formattedRolloverItem
		rawHistoryChars := 0
		for i, m := range historyMsgs {
			txt := trimBlankOuterLines(formatSingleMessageTextWithMediaNotes(m, notesByMsg[i]))
			if txt != "" {
				role, _ := m["role"].(string)
				if role == "" {
					role = "user"
				}
				line := fmt.Sprintf("[%s]\n%s", strings.ToUpper(role), txt)
				rawHistoryChars += len(line) + 2
				historyItems = append(historyItems, formattedRolloverItem{msg: m, line: line})
			}
		}

		var curTexts []string
		hibMeta := hibernatedCallMetaFromContext(ctx)
		for _, m := range currentMsgs {
			role, _ := m["role"].(string)
			t := trimBlankOuterLines(formatSingleMessageTextWithHibernatedMeta(m, nil, hibMeta))
			if t != "" {
				if len(currentMsgs) > 1 && role != "" {
					curTexts = append(curTexts, fmt.Sprintf("[%s]\n%s", strings.ToUpper(role), t))
				} else {
					curTexts = append(curTexts, t)
				}
			}
		}
		// R3a: Joint single-step rollover budget. Cap lastText first leaving room for
		// wrapper framing overhead, then allocate remaining budget to transcriptText so
		// transcriptText + lastText + wrapper framing never exceeds SingleStepMaxChars.
		rawLastText := strings.Join(curTexts, "\n\n")
		if SingleStepMaxChars > 0 && len(rawLastText) > SingleStepMaxChars && gwcfg.Current().CcPromptTooLong400 && isClaudeCodePromptContext(ctx) {
			return nil, &SoftError{
				StatusCode: http.StatusBadRequest,
				ErrorType:  "invalid_request_error",
				Message:    fmt.Sprintf("prompt is too long: single turn (%d chars) exceeds single-step limit (%d chars)", len(rawLastText), SingleStepMaxChars),
			}
		}
		lastCap := SingleStepMaxChars
		if lastCap > rolloverWrapperReserve*2 {
			lastCap -= rolloverWrapperReserve
		}
		lastText := capSingleStepText(rawLastText, lastCap, "rolloverTurn")

		effTranscriptCap := maxChars
		if SingleStepMaxChars > 0 {
			jointRem := SingleStepMaxChars - len(lastText) - rolloverWrapperReserve
			if jointRem < 0 {
				jointRem = 0
			}
			if effTranscriptCap <= 0 || jointRem < effTranscriptCap {
				effTranscriptCap = jointRem
			}
		}

		var transcriptText string
		var histTruncated bool
		var trimmedMsgs int
		if SingleStepMaxChars > 0 && effTranscriptCap == 0 && len(historyItems) > 0 {
			transcriptText = "[... intermediate history omitted because current turn filled the single-step budget ...]"
			histTruncated = true
			trimmedMsgs = len(historyItems)
		} else {
			transcriptText, histTruncated, trimmedMsgs = compactRolloverHistoryWithLedger(historyItems, effTranscriptCap)
		}
		if meta := rolloverBuildMetaFromContext(ctx); meta != nil {
			meta.Truncated = histTruncated
			meta.OrigChars = rawHistoryChars
			meta.TrimmedMessages = trimmedMsgs
		}

		var out []map[string]any
		out = append(out, map[string]any{
			"type": "resource",
			"resource": map[string]any{
				"uri":      "context://host/conversation-history.txt",
				"mimeType": "text/plain",
				"text":     transcriptText,
			},
		})
		out = append(out, histImgs...)
		out = append(out, curImgs...)
		out = append(out, map[string]any{
			"type": "text",
			"text": "[context:history-restored mcp=" + McpBridgeName + "]\n" + lastText,
		})
		return out, nil
	}

	curStart := latestTurnStartIndex(unseenMessages)
	if curStart > len(unseenMessages) {
		curStart = len(unseenMessages)
	}
	unseenHist := unseenMessages[:curStart]
	unseenCur := unseenMessages[curStart:]
	histImgs, curImgs, notesByMsg, err := resolveWindow(unseenHist, unseenCur)
	if err != nil {
		return nil, err
	}

	var nonEmpty []struct {
		Role string
		Text string
	}
	hibMeta := hibernatedCallMetaFromContext(ctx)
	for i, m := range unseenMessages {
		role, _ := m["role"].(string)
		var t string
		if i < curStart {
			t = trimBlankOuterLines(formatSingleMessageTextWithHibernatedMeta(m, notesByMsg[i], hibMeta))
		} else {
			t = trimBlankOuterLines(formatSingleMessageTextWithHibernatedMeta(m, nil, hibMeta))
		}
		if t != "" {
			nonEmpty = append(nonEmpty, struct {
				Role string
				Text string
			}{Role: role, Text: t})
		}
	}
	var texts []string
	for _, item := range nonEmpty {
		if len(nonEmpty) > 1 {
			texts = append(texts, fmt.Sprintf("[%s]\n%s", strings.ToUpper(item.Role), item.Text))
		} else {
			texts = append(texts, item.Text)
		}
	}
	joined := strings.Join(texts, "\n\n")
	if joined == "" {
		joined = "Continue."
	}
	if SingleStepMaxChars > 0 && len(joined) > SingleStepMaxChars && gwcfg.Current().CcPromptTooLong400 && isClaudeCodePromptContext(ctx) {
		return nil, &SoftError{
			StatusCode: http.StatusBadRequest,
			ErrorType:  "invalid_request_error",
			Message:    fmt.Sprintf("prompt is too long: single turn (%d chars) exceeds single-step limit (%d chars)", len(joined), SingleStepMaxChars),
		}
	}
	joined = capSingleStepText(joined, SingleStepMaxChars, "promptTurn")
	var out []map[string]any
	out = append(out, histImgs...)
	out = append(out, curImgs...)
	out = append(out, map[string]any{"type": "text", "text": joined})
	return out, nil
}

func capSingleStepText(text string, maxChars int, label string) string {
	if maxChars <= 0 || len(text) <= maxChars {
		return text
	}
	const bannerFmt = "\n\n[... %d chars trimmed to stay within the single-step limit ...]\n\n"
	out := trimHeadTailUTF8(text, maxChars, bannerFmt)
	trimmed := len(text) - len(out)
	if trimmed < 0 {
		trimmed = 0
	}
	LogEvent("SINGLE_STEP_CHAR_TRUNCATED", "Trimmed oversized single prompt block to stay below upstream 64K-token step cap", map[string]any{
		"label":     label,
		"origChars": len(text),
		"maxChars":  maxChars,
		"trimmed":   trimmed,
	})
	return out
}

func trimBlankOuterLines(s string) string {
	if strings.TrimSpace(s) == "" {
		return ""
	}
	s = strings.TrimLeft(s, "\r\n")
	return strings.TrimRightFunc(s, unicode.IsSpace)
}

func messageHasToolResult(m map[string]any) bool {
	if m == nil {
		return false
	}
	switch arr := m["content"].(type) {
	case []any:
		for _, it := range arr {
			if bm, ok := it.(map[string]any); ok && bm["type"] == "tool_result" {
				return true
			}
		}
	case []map[string]any:
		for _, bm := range arr {
			if bm["type"] == "tool_result" {
				return true
			}
		}
	}
	return false
}

// rolloverCurrentTurnStart keeps parallel tool_result or multi-part media messages in the current
// turn strict (even when followed by a user text message), while treating abandoned text-only
// user prompts before a new prompt as history.
const rolloverWrapperReserve = 8192

type rolloverBuildMeta struct {
	Truncated       bool
	OrigChars       int
	TrimmedMessages int
}

type rolloverBuildMetaCtxKey struct{}
type claudeCodePromptCtxKey struct{}

func withRolloverBuildMeta(ctx context.Context, meta *rolloverBuildMeta) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if meta == nil {
		return ctx
	}
	return context.WithValue(ctx, rolloverBuildMetaCtxKey{}, meta)
}

func rolloverBuildMetaFromContext(ctx context.Context) *rolloverBuildMeta {
	if ctx == nil {
		return nil
	}
	meta, _ := ctx.Value(rolloverBuildMetaCtxKey{}).(*rolloverBuildMeta)
	return meta
}

func withClaudeCodePromptContext(ctx context.Context, isCC bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if !isCC {
		return ctx
	}
	return context.WithValue(ctx, claudeCodePromptCtxKey{}, true)
}

func isClaudeCodePromptContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(claudeCodePromptCtxKey{}).(bool)
	return v
}

type formattedRolloverItem struct {
	msg  map[string]any
	line string
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && end < len(s) && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func trimHeadTailUTF8(text string, maxBytes int, bannerFmt string) string {
	if maxBytes <= 0 || len(text) <= maxBytes {
		return text
	}
	sampleBanner := fmt.Sprintf(bannerFmt, len(text))
	avail := maxBytes - len(sampleBanner)
	if avail < 32 {
		return truncateUTF8Bytes(text, maxBytes)
	}
	headChars := 220000
	if headChars > avail*15/100 {
		headChars = avail * 15 / 100
	}
	tailChars := avail - headChars
	headEnd := headChars
	if headEnd > len(text) {
		headEnd = len(text)
	}
	for headEnd > 0 && headEnd < len(text) && !utf8.RuneStart(text[headEnd]) {
		headEnd--
	}
	tailStart := len(text) - tailChars
	if tailStart < headEnd {
		tailStart = headEnd
	}
	for tailStart < len(text) && !utf8.RuneStart(text[tailStart]) {
		tailStart++
	}
	trimmed := tailStart - headEnd
	return text[:headEnd] + fmt.Sprintf(bannerFmt, trimmed) + text[tailStart:]
}

func collapseSingleLinePreview(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if nl := strings.IndexAny(s, "\r\n"); nl >= 0 {
		s = strings.TrimSpace(s[:nl])
	}
	fields := strings.Fields(s)
	joined := strings.Join(fields, " ")
	if len(joined) > maxBytes {
		joined = truncateUTF8Bytes(joined, maxBytes) + "..."
	}
	return joined
}

func extractDeterministicToolArgHint(input any) string {
	m, ok := input.(map[string]any)
	if !ok || len(m) == 0 {
		return ""
	}
	// Fixed priority key order guarantees byte-stable deterministic ledger output.
	for _, key := range []string{"file_path", "path", "command", "pattern", "query", "url", "notebook_path", "description"} {
		if raw, exists := m[key]; exists {
			if sv, okStr := raw.(string); okStr {
				if preview := collapseSingleLinePreview(sv, 64); preview != "" {
					return preview
				}
			}
		}
	}
	return ""
}

func formatDeterministicRolloverLedgerLine(msgNum int, msg map[string]any, formatted string) string {
	role, _ := msg["role"].(string)
	if role == "" {
		role = "user"
	}
	roleTag := strings.ToUpper(role)
	var toolUses []string
	var trOK, trErr, trBytes int
	var textPreview string

	inspectBlock := func(bm map[string]any) {
		btype, _ := bm["type"].(string)
		switch btype {
		case "tool_use":
			name, _ := bm["name"].(string)
			if name == "" {
				name = "tool"
			}
			hint := extractDeterministicToolArgHint(bm["input"])
			if hint != "" {
				toolUses = append(toolUses, fmt.Sprintf("%s(%s)", name, hint))
			} else {
				toolUses = append(toolUses, name)
			}
		case "tool_result":
			isErr, _ := bm["is_error"].(bool)
			if isErr {
				trErr++
			} else {
				trOK++
			}
			switch c := bm["content"].(type) {
			case string:
				trBytes += len(c)
			default:
				trBytes += len(formatSingleMessageText(map[string]any{"content": bm["content"]}))
			}
		case "text":
			if textPreview == "" {
				if tv, _ := bm["text"].(string); tv != "" {
					textPreview = collapseSingleLinePreview(tv, 80)
				}
			}
		}
	}

	switch c := msg["content"].(type) {
	case string:
		textPreview = collapseSingleLinePreview(c, 80)
	case []any:
		for _, it := range c {
			if bm, ok := it.(map[string]any); ok {
				inspectBlock(bm)
			}
		}
	case []map[string]any:
		for _, bm := range c {
			inspectBlock(bm)
		}
	}

	var parts []string
	if len(toolUses) > 0 {
		if len(toolUses) > 4 {
			parts = append(parts, fmt.Sprintf("tools=%s,+%d", strings.Join(toolUses[:4], ","), len(toolUses)-4))
		} else {
			parts = append(parts, "tools="+strings.Join(toolUses, ","))
		}
	}
	if trOK+trErr > 0 {
		parts = append(parts, fmt.Sprintf("tool_result=ok:%d,err:%d,%dB", trOK, trErr, trBytes))
	}
	if textPreview != "" {
		parts = append(parts, fmt.Sprintf("%q", textPreview))
	}
	if len(parts) == 0 {
		parts = append(parts, collapseSingleLinePreview(formatted, 80))
	}
	line := fmt.Sprintf("- #%d %s (%dB): %s", msgNum, roleTag, len(formatted), strings.Join(parts, " | "))
	if len(line) > 220 {
		line = truncateUTF8Bytes(line, 217) + "..."
	}
	return line
}

func compactRolloverHistoryWithLedger(items []formattedRolloverItem, capBytes int) (text string, truncated bool, trimmedCount int) {
	if len(items) == 0 {
		return "", false, 0
	}
	lines := make([]string, len(items))
	for i, it := range items {
		lines[i] = it.line
	}
	full := strings.Join(lines, "\n\n")
	if capBytes <= 0 || len(full) <= capBytes {
		return full, false, 0
	}
	const fallbackBanner = "\n\n[context:history-trimmed omitted_chars=%d]\n\n"
	if len(items) < 3 || capBytes < 1024 {
		return trimHeadTailUTF8(full, capBytes, fallbackBanner), true, len(items)
	}

	headMax := capBytes * 20 / 100
	if headMax < 256 {
		headMax = 256
	}
	headStr := items[0].line
	if len(headStr) > headMax {
		const headSuffix = "\n[context:head-truncated]"
		if headMax > len(headSuffix)+32 {
			headStr = truncateUTF8Bytes(headStr, headMax-len(headSuffix)) + headSuffix
		} else {
			headStr = truncateUTF8Bytes(headStr, headMax)
		}
	}

	ledgerAll := make([]string, len(items))
	for i := 1; i < len(items); i++ {
		ledgerAll[i] = formatDeterministicRolloverLedgerLine(i+1, items[i].msg, items[i].line)
	}

	const structuralOverhead = 140
	remAfterHead := capBytes - len(headStr) - structuralOverhead
	if remAfterHead < 256 {
		return trimHeadTailUTF8(full, capBytes, fallbackBanner), true, len(items)
	}
	ledgerMax := remAfterHead * 35 / 100
	if ledgerMax < 256 {
		ledgerMax = 256
	}
	if ledgerMax > 24*1024 {
		ledgerMax = 24 * 1024
	}

	ledgerPrefix := make([]int, len(items)+1)
	for i := 1; i < len(items); i++ {
		ledgerPrefix[i+1] = ledgerPrefix[i] + len(ledgerAll[i]) + 1
	}

	// Pack as many full trailing messages as fit while keeping room for the middle ledger.
	tailStart := len(items)
	tailUsed := 0
	for idx := len(items) - 1; idx >= 1; idx-- {
		addLen := len(items[idx].line)
		if tailStart < len(items) {
			addLen += 2
		}
		// Compute middle ledger bytes if middle is [1 .. idx-1] in O(1) via prefix sums.
		midLedgerNeed := ledgerPrefix[idx] - ledgerPrefix[1]
		if midLedgerNeed > ledgerMax {
			midLedgerNeed = ledgerMax
		}
		availTail := remAfterHead - midLedgerNeed
		if tailUsed+addLen <= availTail {
			tailStart = idx
			tailUsed += addLen
			continue
		}
		break
	}

	var tailStr string
	if tailStart < len(items) {
		tailParts := make([]string, 0, len(items)-tailStart)
		for idx := tailStart; idx < len(items); idx++ {
			tailParts = append(tailParts, items[idx].line)
		}
		tailStr = strings.Join(tailParts, "\n\n")
	} else {
		// Even the single most recent history message exceeded availTail; keep a trimmed tail of it.
		tailStart = len(items) - 1
		availSingle := remAfterHead - ledgerMax
		if availSingle < 256 {
			availSingle = remAfterHead / 2
		}
		tailStr = trimHeadTailUTF8(items[tailStart].line, availSingle, fallbackBanner)
	}

	middleCount := tailStart - 1
	if middleCount <= 0 {
		out := headStr + "\n\n" + tailStr
		if len(out) > capBytes {
			out = trimHeadTailUTF8(out, capBytes, fallbackBanner)
		}
		return out, true, 0
	}

	header := fmt.Sprintf("[context:history-ledger count=%d]", middleCount)
	availLedger := capBytes - len(headStr) - len(tailStr) - len(header) - 8
	if availLedger < 64 {
		out := headStr + "\n\n" + tailStr
		if len(out) > capBytes {
			out = trimHeadTailUTF8(out, capBytes, fallbackBanner)
		}
		return out, true, middleCount
	}

	midLines := ledgerAll[1:tailStart]
	ledgerBody := strings.Join(midLines, "\n")
	if len(ledgerBody) > availLedger {
		// Keep leading and trailing ledger lines deterministically within availLedger.
		const omitMarkerFmt = "[context:ledger-omitted count=%d]"
		omitReserve := len(fmt.Sprintf(omitMarkerFmt, len(midLines))) + 2
		budget := availLedger - omitReserve
		if budget < 64 {
			ledgerBody = truncateUTF8Bytes(ledgerBody, availLedger)
		} else {
			headLim := budget / 2
			tailLim := budget - headLim
			var keptHead, keptTail []string
			usedH := 0
			hIdx := 0
			for hIdx < len(midLines) && usedH+len(midLines[hIdx])+1 <= headLim {
				keptHead = append(keptHead, midLines[hIdx])
				usedH += len(midLines[hIdx]) + 1
				hIdx++
			}
			usedT := 0
			tIdx := len(midLines) - 1
			for tIdx >= hIdx && usedT+len(midLines[tIdx])+1 <= tailLim {
				keptTail = append(keptTail, midLines[tIdx])
				usedT += len(midLines[tIdx]) + 1
				tIdx--
			}
			for l, r := 0, len(keptTail)-1; l < r; l, r = l+1, r-1 {
				keptTail[l], keptTail[r] = keptTail[r], keptTail[l]
			}
			omitted := tIdx - hIdx + 1
			var assembled []string
			assembled = append(assembled, keptHead...)
			if omitted > 0 {
				assembled = append(assembled, fmt.Sprintf(omitMarkerFmt, omitted))
			}
			assembled = append(assembled, keptTail...)
			ledgerBody = strings.Join(assembled, "\n")
		}
	}

	out := headStr + "\n\n" + header + "\n" + ledgerBody + "\n\n" + tailStr
	if len(out) > capBytes {
		out = trimHeadTailUTF8(out, capBytes, fallbackBanner)
	}
	return out, true, middleCount
}

func rolloverCurrentTurnStart(cleanAll []map[string]any) int {
	if len(cleanAll) == 0 {
		return 0
	}
	curStart := len(cleanAll) - 1
	for curStart > 0 {
		prev := cleanAll[curStart-1]
		if role, _ := prev["role"].(string); role == "assistant" {
			break
		}
		prevIsTR := messageHasToolResult(prev)
		prevImgs, _ := countMessageImagesAndBytes(prev)
		if prevIsTR || prevImgs > 0 || messageHasCanonicalMediaRelay(prev) {
			curStart--
			continue
		}
		break
	}
	return curStart
}
