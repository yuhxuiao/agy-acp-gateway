package main

import (
	"container/list"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"agy-acp-gateway-go/internal/cleanroom"
)

const (
	// internalWafPrompt429Header is stamped ("1") on internal gateway HTTP responses when
	// WAF auto-bisect proved a prompt-specific 429 (baseOK && fullHit429 && !healed) so
	// multi-account routers skip account family cooldown and cross-account failover.
	internalWafPrompt429Header = "X-Agy-Waf-Prompt-429"
	// InternalWafPrompt429Header is the exported alias of internalWafPrompt429Header.
	InternalWafPrompt429Header = internalWafPrompt429Header

	wafCleanCacheMaxEntries = 256
	wafCleanCacheDefaultTTL = 30 * time.Minute
)

type wafRewriteRule = cleanroom.WafRewriteRule

type wafRuleCache struct {
	mu      sync.RWMutex
	path    string
	mtimeNs int64
	size    int64
	rules   []wafRewriteRule
}

type wafStatSnapshot struct {
	path      string
	exists    bool
	notExist  bool
	mtimeNs   int64
	size      int64
	expiresNs int64
}

var (
	globalWafRules       wafRuleCache
	wafStatCache         atomic.Pointer[wafStatSnapshot]
	wafStatCacheTTL      = time.Second
	wafBisectMu          sync.Mutex
	wafCooldownMu        sync.Mutex
	wafCooldownUntil     time.Time
	WafBisectCooldownDur = 30 * time.Second
	WafBisectMaxProbes   = 28
	WafBisectHealedTotal atomic.Int64
	WafCleanCacheTTL     = wafCleanCacheDefaultTTL
	globalWafCleanCache  = wafCleanCandCache{maxSize: wafCleanCacheMaxEntries}
	wafAutoBisectProbeFn = runWafAutoBisectProbe
)

type wafCleanCacheEntry struct {
	key       [32]byte
	expiresAt time.Time
}

type wafCleanCandCache struct {
	mu      sync.Mutex
	epoch   uint64
	ll      *list.List
	byKey   map[[32]byte]*list.Element
	maxSize int
}

func (c *wafCleanCandCache) resetLocked(epoch uint64) {
	c.epoch = epoch
	c.ll = nil
	c.byKey = nil
}

func (c *wafCleanCandCache) reset() {
	c.mu.Lock()
	c.resetLocked(wafPersistEpoch.Load())
	c.mu.Unlock()
}

func (c *wafCleanCandCache) isClean(key [32]byte, curEpoch uint64, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.epoch != curEpoch {
		c.resetLocked(curEpoch)
		return false
	}
	if c.byKey == nil {
		return false
	}
	elem, ok := c.byKey[key]
	if !ok {
		return false
	}
	ent := elem.Value.(*wafCleanCacheEntry)
	if !now.Before(ent.expiresAt) {
		c.ll.Remove(elem)
		delete(c.byKey, key)
		return false
	}
	c.ll.MoveToFront(elem)
	return true
}

func (c *wafCleanCandCache) markClean(key [32]byte, curEpoch uint64, now time.Time) {
	ttl := WafCleanCacheTTL
	if ttl <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.epoch != curEpoch {
		c.resetLocked(curEpoch)
	}
	if c.ll == nil {
		c.ll = list.New()
		c.byKey = make(map[[32]byte]*list.Element, 16)
	}
	if elem, ok := c.byKey[key]; ok {
		ent := elem.Value.(*wafCleanCacheEntry)
		ent.expiresAt = now.Add(ttl)
		c.ll.MoveToFront(elem)
		return
	}
	maxSz := c.maxSize
	if maxSz <= 0 {
		maxSz = wafCleanCacheMaxEntries
	}
	elem := c.ll.PushFront(&wafCleanCacheEntry{
		key:       key,
		expiresAt: now.Add(ttl),
	})
	c.byKey[key] = elem
	for c.ll.Len() > maxSz {
		tail := c.ll.Back()
		if tail == nil {
			break
		}
		ent := tail.Value.(*wafCleanCacheEntry)
		delete(c.byKey, ent.key)
		c.ll.Remove(tail)
	}
}

func (c *wafCleanCandCache) len() int {
	c.mu.Lock()
	n := len(c.byKey)
	c.mu.Unlock()
	return n
}

func hashBisectCandidates(cands []bisectCandidate) [32]byte {
	h := sha256.New()
	var prefix [2]byte
	for _, cand := range cands {
		if cand.InPrompt {
			prefix[0] = 'P'
		} else {
			prefix[0] = 'S'
		}
		prefix[1] = 0
		h.Write(prefix[:])
		h.Write([]byte(cand.Text))
		h.Write([]byte{0})
	}
	var sum [32]byte
	h.Sum(sum[:0])
	return sum
}

// WafBisectResult captures the structured outcome of a WAF auto-bisect run.
type WafBisectResult struct {
	Healed             bool
	Learned            string
	PromptWaf429       bool
	CleanCacheHit      bool
	ProbesUsed         int
	EffectiveMaxProbes int
	RateLimited        bool
	RateLimitReason    string
}

// WafPrompt429Error indicates that Probe 1 succeeded (baseOK) and Probe 2 reproduced 429
// (fullHit429) without healing: the 429 is prompt-specific rather than account quota/capacity.
type WafPrompt429Error struct {
	Detail  string
	Learned string
}

func (e *WafPrompt429Error) Error() string {
	det := strings.TrimSpace(e.Detail)
	if det == "" {
		det = "RESOURCE_EXHAUSTED (code 429): Prompt rejected by upstream filter."
	}
	return det
}

// IsWafPrompt429Error reports whether err wraps a *WafPrompt429Error.
func IsWafPrompt429Error(err error) bool {
	var wpe *WafPrompt429Error
	return errors.As(err, &wpe)
}

// StampWafPrompt429Header stamps X-Agy-Waf-Prompt-429: 1 on h when non-nil.
func StampWafPrompt429Header(h http.Header) {
	if h != nil {
		h.Set(internalWafPrompt429Header, "1")
	}
}

// HasWafPrompt429Header reports whether h carries X-Agy-Waf-Prompt-429: 1.
func HasWafPrompt429Header(h http.Header) bool {
	return h != nil && strings.TrimSpace(h.Get(internalWafPrompt429Header)) == "1"
}

type wafPrompt429SignalKey struct{}

// WithWafPrompt429Flag attaches a mutable signal flag to ctx so HTTP handlers and
// upstream callers can detect prompt-specific WAF 429s across RunTurn boundaries.
func WithWafPrompt429Flag(ctx context.Context) (context.Context, *atomic.Bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	flag := &atomic.Bool{}
	return context.WithValue(ctx, wafPrompt429SignalKey{}, flag), flag
}

func markWafPrompt429InContext(ctx context.Context) {
	if ctx == nil {
		return
	}
	if flag, ok := ctx.Value(wafPrompt429SignalKey{}).(*atomic.Bool); ok && flag != nil {
		flag.Store(true)
	}
}

func isWafPrompt429InContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	if flag, ok := ctx.Value(wafPrompt429SignalKey{}).(*atomic.Bool); ok && flag != nil {
		return flag.Load()
	}
	return false
}

func invalidateWafStatCache() {
	wafStatCache.Store(nil)
}

func statWafRulesFileCached(target string) (exists, notExist bool, mtimeNs, size int64) {
	ttl := wafStatCacheTTL
	nowNs := time.Now().UnixNano()
	if ttl > 0 {
		if snap := wafStatCache.Load(); snap != nil && snap.path == target && nowNs < snap.expiresNs {
			return snap.exists, snap.notExist, snap.mtimeNs, snap.size
		}
	}
	st, err := os.Stat(target)
	snap := &wafStatSnapshot{
		path:      target,
		expiresNs: nowNs + int64(ttl),
	}
	if err != nil {
		snap.exists = false
		snap.notExist = errors.Is(err, os.ErrNotExist)
	} else {
		snap.exists = true
		snap.mtimeNs = st.ModTime().UnixNano()
		snap.size = st.Size()
	}
	if ttl > 0 {
		wafStatCache.Store(snap)
	}
	return snap.exists, snap.notExist, snap.mtimeNs, snap.size
}

type wafFastCancelledError struct {
	Detail string
}

func (e *wafFastCancelledError) Error() string {
	det := strings.TrimSpace(e.Detail)
	if det == "" {
		det = "RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota)."
	}
	return "Antigravity upstream rate limit or transient failure: ⚠ Agent execution terminated due to error: " + det
}

func (e *wafFastCancelledError) toSoftError() *SoftError {
	return &SoftError{
		StatusCode: 429,
		ErrorType:  "rate_limit_error",
		Message:    e.Error(),
	}
}

func resetWafRuleCacheForTest() {
	invalidateWafStatCache()
	globalWafCleanCache.reset()
	globalWafRules.mu.Lock()
	globalWafRules.path = ""
	globalWafRules.mtimeNs = 0
	globalWafRules.size = 0
	globalWafRules.rules = nil
	globalWafRules.mu.Unlock()

	wafCooldownMu.Lock()
	wafCooldownUntil = time.Time{}
	wafCooldownMu.Unlock()
}

func loadDynamicWafRules() []wafRewriteRule {
	target := effectiveWafRulesFile()
	if target == "" {
		return nil
	}
	exists, notExist, mtimeNs, sz := statWafRulesFileCached(target)
	if !exists {
		if notExist {
			globalWafRules.mu.RLock()
			needClear := globalWafRules.path == target && len(globalWafRules.rules) > 0
			globalWafRules.mu.RUnlock()
			if needClear {
				globalWafRules.mu.Lock()
				if globalWafRules.path == target && len(globalWafRules.rules) > 0 {
					globalWafRules.rules = nil
					globalWafRules.mtimeNs = 0
					globalWafRules.size = 0
				}
				globalWafRules.mu.Unlock()
			}
		}
		return nil
	}

	globalWafRules.mu.RLock()
	if globalWafRules.path == target && globalWafRules.mtimeNs == mtimeNs && globalWafRules.size == sz {
		cp := append([]wafRewriteRule(nil), globalWafRules.rules...)
		globalWafRules.mu.RUnlock()
		return cp
	}
	globalWafRules.mu.RUnlock()

	raw, err := os.ReadFile(target)
	if err != nil {
		return nil
	}
	valid, err := cleanroom.ParseRuleFile(raw)
	if err != nil {
		return nil
	}
	globalWafRules.mu.Lock()
	globalWafRules.path = target
	globalWafRules.mtimeNs = mtimeNs
	globalWafRules.size = sz
	globalWafRules.rules = valid
	cp := append([]wafRewriteRule(nil), valid...)
	globalWafRules.mu.Unlock()
	return cp
}

func ApplyDynamicWafRules(s string) string {
	if s == "" {
		return ""
	}
	return cleanroom.ApplyRules(s, loadDynamicWafRules())
}

func ApplyDynamicWafRulesInWorkspaceContext(s string) string {
	if s == "" || !strings.Contains(s, "<workspace-context>") {
		return s
	}
	return cleanroom.ApplyRulesInWorkspaceContext(s, loadDynamicWafRules())
}

var wafPersistEpoch atomic.Uint64

type wafStateKey struct {
	path         string
	exists       bool
	mtimeNs      int64
	size         int64
	persistEpoch uint64
}

func currentWafStateKey() wafStateKey {
	target := effectiveWafRulesFile()
	epoch := wafPersistEpoch.Load()
	if target == "" {
		return wafStateKey{persistEpoch: epoch}
	}
	exists, _, mtimeNs, sz := statWafRulesFileCached(target)
	if !exists {
		return wafStateKey{path: target, exists: false, persistEpoch: epoch}
	}
	return wafStateKey{
		path:         target,
		exists:       true,
		mtimeNs:      mtimeNs,
		size:         sz,
		persistEpoch: epoch,
	}
}

func persistDynamicWafRule(literal, source string) error {
	target := effectiveWafRulesFile()
	invalidateWafStatCache()
	existing := loadDynamicWafRules()
	if err := cleanroom.PersistRuleFile(target, literal, source, existing); err != nil {
		return err
	}
	wafPersistEpoch.Add(1)
	globalWafCleanCache.reset()
	invalidateWafStatCache()
	_ = loadDynamicWafRules()
	return nil
}

func isBisectableInstant429Detail(detail string) bool {
	low := strings.ToLower(strings.TrimSpace(detail))
	if low == "" {
		return false
	}
	if isAccountQuotaOrBillingExhausted(low) {
		return false
	}
	return strings.Contains(low, "429") || strings.Contains(low, "resource_exhausted")
}

func isBisectableSoftError(se *SoftError) bool {
	if se == nil || se.StatusCode != 429 {
		return false
	}
	return isBisectableInstant429Detail(se.Message)
}

func isWafBisectInCooldown() bool {
	wafCooldownMu.Lock()
	until := wafCooldownUntil
	wafCooldownMu.Unlock()
	return !until.IsZero() && time.Now().Before(until)
}

func markWafBisectCooldown() {
	wafCooldownMu.Lock()
	wafCooldownUntil = time.Now().Add(WafBisectCooldownDur)
	wafCooldownMu.Unlock()
}

type bisectCandidate struct {
	Text     string
	InPrompt bool
}

func splitCandidateSentences(text string) []string {
	return cleanroom.SplitCandidateSentences(text)
}

// extractBisectCandidates extracts candidate sentences ONLY from client harness system instructions
// and <workspace-context> blocks (converted from <system-reminder>). Ordinary user message prose
// is NEVER inspected, bisected, or persisted.
func extractBisectCandidates(prunedSys string, promptBlocks []map[string]any) []bisectCandidate {
	const maxBisectCandidates = 1024
	var sysCands, ctxCands []bisectCandidate
	seen := make(map[string]bool)
	for _, s := range splitCandidateSentences(prunedSys) {
		key := "sys:" + s
		if !seen[key] {
			seen[key] = true
			sysCands = append(sysCands, bisectCandidate{Text: s, InPrompt: false})
		}
	}
	for _, blk := range promptBlocks {
		txt, _ := blk["text"].(string)
		for _, inner := range cleanroom.ExtractWorkspaceContextContents(txt) {
			for _, s := range splitCandidateSentences(inner) {
				key := "ctx:" + s
				if !seen[key] {
					seen[key] = true
					ctxCands = append(ctxCands, bisectCandidate{Text: s, InPrompt: true})
				}
			}
		}
	}
	if len(sysCands)+len(ctxCands) > maxBisectCandidates {
		// Reserve up to 256 slots for <workspace-context> sentences so large CLAUDE.md / AGENTS.md
		// system prompts never starve injected <system-reminder> boilerplate triggers.
		ctxCap := len(ctxCands)
		if ctxCap > 256 {
			ctxCap = 256
		}
		sysCap := maxBisectCandidates - ctxCap
		if sysCap < len(sysCands) {
			sysCands = sysCands[:sysCap]
		}
		if len(sysCands)+len(ctxCands) > maxBisectCandidates {
			ctxCands = ctxCands[:maxBisectCandidates-len(sysCands)]
		}
	}
	cands := make([]bisectCandidate, 0, len(sysCands)+len(ctxCands))
	cands = append(cands, sysCands...)
	cands = append(cands, ctxCands...)
	return cands
}

func buildBisectProbeInputs(sub []bisectCandidate) (sysText, userText string) {
	var sysParts, ctxParts []string
	for _, c := range sub {
		if c.InPrompt {
			ctxParts = append(ctxParts, c.Text)
		} else {
			sysParts = append(sysParts, c.Text)
		}
	}
	sysText = strings.Join(sysParts, "\n")
	if len(ctxParts) > 0 {
		userText = "<workspace-context>\n" + strings.Join(ctxParts, "\n") + "\n</workspace-context>\nReply with OK."
	} else {
		userText = "Reply with OK."
	}
	return sysText, userText
}

func runWafAutoBisectProbe(parentCtx context.Context, sysText, userText string) (ok200 bool, hit429 bool, err error) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if parentCtx.Err() != nil {
		return false, false, parentCtx.Err()
	}
	probeCtx, cancel := context.WithTimeout(parentCtx, 15*time.Second)
	defer cancel()

	probeSess := NewAcpProjectSession("util:waf-bisect-"+randomHex(6), DefaultCwd, sysText)
	probeSess.isWafBisectProbe = true
	probeSess.skipSystemReprune = true
	probeSess.setDesiredSelection(ModelSelection{
		Model:        ModelOrDefault("gemini-4-hydrogen"),
		Tier:         "low",
		ExplicitTier: true,
	})
	var releaseProbeSlot func()
	probeSess.onBeforeSpawn = func(ps *AcpProjectSession) error {
		rel, rErr := reserveGlobalProbeWorkerSlot(ps)
		if rErr != nil {
			return rErr
		}
		releaseProbeSlot = rel
		return nil
	}
	defer func() {
		probeSess.HibernateWorker("waf_bisect_probe_done", true)
		if releaseProbeSlot != nil {
			releaseProbeSlot()
		}
	}()

	if err := probeSess.openFreshSession(nil, "low"); err != nil {
		if isBisectableInstant429Detail(err.Error()) {
			return false, true, nil
		}
		return false, false, err
	}
	probeBlocks := []map[string]any{
		{"type": "text", "text": userText},
	}
	if probeSess.Codec != nil {
		probeBlocks = probeSess.Codec.EncodePromptBlocks(probeBlocks)
	}
	res, pErr := probeSess.executePromptOrPark(probeCtx, probeBlocks, nil, 0)
	if pErr != nil {
		var fc *wafFastCancelledError
		if errors.As(pErr, &fc) || isBisectableInstant429Detail(pErr.Error()) {
			return false, true, nil
		}
		return false, false, pErr
	}
	if se := DetectAntigravitySoftError(res.Text); se != nil {
		if isBisectableSoftError(se) {
			return false, true, nil
		}
		return false, false, se
	}
	if res.FailedNotice != "" {
		if isBisectableInstant429Detail(res.FailedNotice) {
			return false, true, nil
		}
		return false, false, errors.New(res.FailedNotice)
	}
	return true, false, nil
}

// runWafAutoBisectAndPersist runs a bounded flash-low binary search over client harness system /
// <workspace-context> sentences when a cold-start request hits instant abuse.pi 429.
// Proven independent offending boilerplate sentences are persisted atomically to
// waf_rewrite_rules.json (peeling multiple independent triggers iteratively within budget)
// so the immediate replay and all future sessions succeed cleanly.
func runWafAutoBisectAndPersist(ctx context.Context, convKey, prunedSys string, rawPromptBlocks []map[string]any) (healed bool, learned string) {
	res := RunWafAutoBisectDetailed(ctx, convKey, prunedSys, rawPromptBlocks)
	return res.Healed, res.Learned
}

// ManualWafBisectMaxProbes bounds operator-triggered single-session WAF bisect probes.
const (
	ManualWafBisectMaxProbes = 6
	manualWafSessionCooldown = 10 * time.Minute
	manualWafHourlyMax       = 3
	manualWafDailyMax        = 10
)

var (
	manualWafRateMu      sync.Mutex
	manualWafSessionLast = make(map[string]time.Time)
	manualWafGlobalHits  []time.Time
)

func resetManualWafRateLimitForTest() {
	manualWafRateMu.Lock()
	manualWafSessionLast = make(map[string]time.Time)
	manualWafGlobalHits = nil
	manualWafRateMu.Unlock()
}

func checkAndConsumeManualWafQuota(convKey string, now time.Time) (bool, string) {
	key := strings.TrimSpace(convKey)
	if key == "" {
		key = "manual-dashboard-bisect"
	}
	manualWafRateMu.Lock()
	defer manualWafRateMu.Unlock()

	if last, ok := manualWafSessionLast[key]; ok && now.Sub(last) < manualWafSessionCooldown {
		rem := (manualWafSessionCooldown - now.Sub(last)).Round(time.Second)
		return false, fmt.Sprintf("manual WAF bisect cooldown active for session %s (retry in %s)", key, rem)
	}
	for k, ts := range manualWafSessionLast {
		if now.Sub(ts) >= manualWafSessionCooldown {
			delete(manualWafSessionLast, k)
		}
	}

	dayCutoff := now.Add(-24 * time.Hour)
	hourCutoff := now.Add(-1 * time.Hour)
	kept := manualWafGlobalHits[:0]
	hourHits := 0
	for _, ts := range manualWafGlobalHits {
		if ts.After(dayCutoff) {
			kept = append(kept, ts)
			if ts.After(hourCutoff) {
				hourHits++
			}
		}
	}
	manualWafGlobalHits = kept
	if hourHits >= manualWafHourlyMax {
		return false, fmt.Sprintf("manual WAF bisect global hourly limit reached (%d/hour)", manualWafHourlyMax)
	}
	if len(manualWafGlobalHits) >= manualWafDailyMax {
		return false, fmt.Sprintf("manual WAF bisect global daily limit reached (%d/day)", manualWafDailyMax)
	}
	manualWafSessionLast[key] = now
	manualWafGlobalHits = append(manualWafGlobalHits, now)
	return true, ""
}

// RunWafAutoBisectDetailed executes WAF auto-bisect and returns a structured WafBisectResult.
// When Probe 1 succeeds (baseOK) and Probe 2 reproduces 429 (fullHit429) without healing,
// PromptWaf429 is set to true and any context flag from WithWafPrompt429Flag is marked so
// HTTP handlers can stamp X-Agy-Waf-Prompt-429: 1 and skip account family cooldown/failover.
func RunWafAutoBisectDetailed(ctx context.Context, convKey, prunedSys string, rawPromptBlocks []map[string]any) WafBisectResult {
	return runWafBisectInternal(ctx, convKey, prunedSys, rawPromptBlocks, 0, false)
}

// RunManualWafBisectForSession runs a bounded (<=6 probes) operator-triggered WAF bisect on a
// single session even when automatic background bisect (AGY_WAF_AUTOBISECT) is disabled.
// Enforces per-session 10m cooldown and global 3/hour, 10/day caps.
func RunManualWafBisectForSession(ctx context.Context, convKey, prunedSys string, rawPromptBlocks []map[string]any, maxProbes int) WafBisectResult {
	if maxProbes <= 0 || maxProbes > ManualWafBisectMaxProbes {
		maxProbes = ManualWafBisectMaxProbes
	}
	if allowed, reason := checkAndConsumeManualWafQuota(convKey, time.Now()); !allowed {
		LogEvent("WAF_MANUAL_RATE_LIMITED", reason, map[string]any{"convKey": convKey})
		return WafBisectResult{
			EffectiveMaxProbes: maxProbes,
			RateLimited:        true,
			RateLimitReason:    reason,
		}
	}
	res := runWafBisectInternal(ctx, convKey, prunedSys, rawPromptBlocks, maxProbes, true)
	res.EffectiveMaxProbes = maxProbes
	return res
}

func runWafBisectInternal(ctx context.Context, convKey, prunedSys string, rawPromptBlocks []map[string]any, maxProbesOverride int, manual bool) WafBisectResult {
	if !manual && (!WafAutoBisectEnabled || isWafBisectInCooldown()) {
		return WafBisectResult{}
	}
	cands := extractBisectCandidates(prunedSys, rawPromptBlocks)
	if len(cands) == 0 {
		return WafBisectResult{}
	}
	candHash := hashBisectCandidates(cands)
	if !manual && globalWafCleanCache.isClean(candHash, wafPersistEpoch.Load(), time.Now()) {
		return WafBisectResult{CleanCacheHit: true}
	}
	if !wafBisectMu.TryLock() {
		return WafBisectResult{}
	}
	defer wafBisectMu.Unlock()

	if !manual && isWafBisectInCooldown() {
		return WafBisectResult{}
	}
	if !manual && globalWafCleanCache.isClean(candHash, wafPersistEpoch.Load(), time.Now()) {
		return WafBisectResult{CleanCacheHit: true}
	}

	probesUsed := 0
	maxProbes := WafBisectMaxProbes
	if maxProbesOverride > 0 {
		maxProbes = maxProbesOverride
	} else if maxProbes < 6 {
		maxProbes = 6
	}
	probeFn := wafAutoBisectProbeFn
	if probeFn == nil {
		probeFn = runWafAutoBisectProbe
	}
	probe := func(sub []bisectCandidate) (ok200, hit429, hardErr bool) {
		if probesUsed >= maxProbes || (ctx != nil && ctx.Err() != nil) {
			return false, false, true
		}
		probesUsed++
		sTxt, uTxt := buildBisectProbeInputs(sub)
		ok, h429, pErr := probeFn(ctx, sTxt, uTxt)
		return ok, h429, (!ok && !h429 && pErr != nil)
	}

	// Probe 1: Cleanroom baseline ("" system, "Reply with OK.").
	// If baseline also fails or 429s, upstream is genuinely throttled -> record cooldown and exit immediately.
	baseOK, _, _ := probe(nil)
	if !baseOK {
		markWafBisectCooldown()
		LogEvent("WAF_AUTOBISECT_SKIP", "Cleanroom baseline probe did not succeed; treating 429 as genuine upstream throttle", map[string]any{
			"convKey":    convKey,
			"probesUsed": probesUsed,
		})
		return WafBisectResult{ProbesUsed: probesUsed}
	}

	// Probe 2: Full candidate set. Must reproduce 429 to confirm trigger is in harness boilerplate.
	fullOK, fullHit429, fullErr := probe(cands)
	if fullErr || !fullHit429 {
		if !fullHit429 {
			if fullOK && !fullErr {
				globalWafCleanCache.markClean(candHash, wafPersistEpoch.Load(), time.Now())
			}
			markWafBisectCooldown()
			LogEvent("WAF_AUTOBISECT_PROBE_MISMATCH", "Full candidate set probe on flash-low/nil-tools did not reproduce 429; trigger may reside in tool schemas, user prose, or model-tier-specific gate", map[string]any{
				"convKey":    convKey,
				"candidates": len(cands),
				"probeOK":    fullOK,
				"probeErr":   fullErr,
				"probesUsed": probesUsed,
			})
		}
		return WafBisectResult{ProbesUsed: probesUsed}
	}

	// Iterative binary search + immediate persistence to peel 1 or more independent offending sentences.
	remaining := cands
	var learnedRules []string
	for len(remaining) > 0 && probesUsed < maxProbes {
		cur := remaining
		aborted := false
		for len(cur) > 1 && probesUsed < maxProbes {
			mid := len(cur) / 2
			left := cur[:mid]
			right := cur[mid:]
			leftOK, leftHit, leftErr := probe(left)
			if leftErr || (!leftOK && !leftHit) {
				// Transport/engine/slot failure: abort immediately rather than misattributing to right half.
				aborted = true
				break
			}
			if leftHit {
				cur = left
				continue
			}
			cur = right
		}
		if aborted || len(cur) != 1 {
			break
		}
		offender := cur[0]

		// Confirm offender alone triggers 429 (when len(remaining)==1, the prior probe on `remaining` already proved it).
		if len(remaining) > 1 {
			_, aloneHit, aloneErr := probe([]bisectCandidate{offender})
			if aloneErr || !aloneHit {
				break
			}
		}

		// Proven independent offender (baseOK && aloneHit): persist IMMEDIATELY even if another offender
		// remains in `without`, breaking the multi-trigger disjunctive deadlock.
		src := "system"
		if offender.InPrompt {
			src = "workspace-context"
		}
		if err := persistDynamicWafRule(offender.Text, src); err != nil {
			LogEvent("WAF_AUTOBISECT_ERR", "Failed to persist learned WAF rule", map[string]any{
				"convKey": convKey,
				"error":   err.Error(),
			})
			break
		}
		WafBisectHealedTotal.Add(1)
		learnedRules = append(learnedRules, offender.Text)
		LogEvent("WAF_AUTOBISECT_HEALED", "Isolated & persisted unknown client harness WAF trigger sentence via flash-low auto-bisect", map[string]any{
			"convKey":    convKey,
			"source":     src,
			"probesUsed": probesUsed,
			"step":       len(learnedRules),
			"ruleId":     "waf_" + shortSha256(strings.TrimSpace(redactSecretsInString(offender.Text)))[:12],
			"preview":    truncateRunes(redactSecretsInString(offender.Text), 120),
		})

		without := make([]bisectCandidate, 0, len(remaining)-1)
		for _, c := range remaining {
			if c.Text != offender.Text {
				without = append(without, c)
			}
		}
		if len(without) == 0 {
			return WafBisectResult{
				Healed:     true,
				Learned:    strings.Join(learnedRules, "\n"),
				ProbesUsed: probesUsed,
			}
		}
		cleanOK, cleanHit429, cleanErr := probe(without)
		if cleanErr {
			break
		}
		if cleanOK {
			return WafBisectResult{
				Healed:     true,
				Learned:    strings.Join(learnedRules, "\n"),
				ProbesUsed: probesUsed,
			}
		}
		if !cleanHit429 {
			break
		}
		remaining = without
	}

	// Probe 1 succeeded (baseOK) and Probe 2 reproduced 429 (fullHit429), yet bisect exited
	// without healing all offending triggers: signal prompt-specific WAF 429 so routers skip
	// account family cooldown and cross-account failover.
	markWafPrompt429InContext(ctx)
	return WafBisectResult{
		Healed:       false,
		Learned:      strings.Join(learnedRules, "\n"),
		PromptWaf429: true,
		ProbesUsed:   probesUsed,
	}
}
