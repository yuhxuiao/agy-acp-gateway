package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
)

const (
	PiQuotaStateKnown    = "known"
	PiQuotaStateStale    = "stale"
	PiQuotaStateError    = "error"
	PiQuotaStateNotReady = "not_ready"
	PiQuotaStateLoading  = "loading"

	piUltraQuotaMaxBodyBytes    = 256 * 1024
	piUltraUserInfoMaxBodyBytes = 32 * 1024
)

var (
	// Overridable in unit tests.
	piUltraQuotaURL           = "https://generativelanguage.googleapis.com/v1alpha:getUsagePerUserQuota"
	piUltraUserInfoURL        = "https://openidconnect.googleapis.com/v1/userinfo"
	piUltraUserInfoURLMu      sync.RWMutex
	piUltraQuotaCacheTTL      = 10 * time.Minute
	piUltraQuotaForceDebounce = 30 * time.Second
	piBearerTokenCmdTimeout   = 20 * time.Second
	piBearerTokenRetryBase    = 900 * time.Millisecond
	piQuotaModelIDPattern     = regexp.MustCompile(`^[A-Za-z0-9._/-]{1,160}$`)
	piGenericAccountLabelRe   = regexp.MustCompile(`^(?:google\s+ai\s+)?ultra(?:\s*#|\s+|[-_])?\d+$|^pi(?:\s*#|\s+|[-_])?\d+$`)
)

func getPiUltraUserInfoURL() string {
	piUltraUserInfoURLMu.RLock()
	defer piUltraUserInfoURLMu.RUnlock()
	return strings.TrimSpace(piUltraUserInfoURL)
}

func setPiUltraUserInfoURL(raw string) string {
	piUltraUserInfoURLMu.Lock()
	defer piUltraUserInfoURLMu.Unlock()
	prev := piUltraUserInfoURL
	piUltraUserInfoURL = raw
	return prev
}

// PiUltraModelUsageShare records one model's share (%) of the account's consumed monthly pilot allowance.
type PiUltraModelUsageShare struct {
	ModelID        string  `json:"modelId"`
	UsedPercentage float64 `json:"usedPercentage"`
}

// PiUltraQuotaSnapshot persists the latest secret-free Google AI Ultra monthly allowance readout.
type PiUltraQuotaSnapshot struct {
	Status              string                   `json:"status"` // known | stale | error | not_ready | loading
	RemainingPercentage *float64                 `json:"remainingPercentage,omitempty"`
	UsedPercentage      *float64                 `json:"usedPercentage,omitempty"`
	ResetTime           string                   `json:"resetTime,omitempty"` // RFC3339 UTC
	ModelUsages         []PiUltraModelUsageShare `json:"modelUsages,omitempty"`
	FetchedAt           int64                    `json:"fetchedAt,omitempty"` // unix sec of last good reading
	CheckedAt           int64                    `json:"checkedAt,omitempty"` // unix sec of last attempt
	Error               string                   `json:"error,omitempty"`
}

type piQuotaFlight struct {
	done chan struct{}
	snap *PiUltraQuotaSnapshot
	err  error
}

func clonePiQuota(q *PiUltraQuotaSnapshot) *PiUltraQuotaSnapshot {
	if q == nil {
		return nil
	}
	cp := *q
	if q.RemainingPercentage != nil {
		v := *q.RemainingPercentage
		cp.RemainingPercentage = &v
	}
	if q.UsedPercentage != nil {
		v := *q.UsedPercentage
		cp.UsedPercentage = &v
	}
	if len(q.ModelUsages) > 0 {
		cp.ModelUsages = append([]PiUltraModelUsageShare(nil), q.ModelUsages...)
	}
	return &cp
}

func clampPiQuotaPct(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	if v < 0 {
		v = 0
	}
	if v > 100 {
		v = 100
	}
	return math.Round(v*10) / 10
}

func piQuotaIsExhausted(q *PiUltraQuotaSnapshot, now time.Time) bool {
	if q == nil || q.RemainingPercentage == nil {
		return false
	}
	if q.Status != PiQuotaStateKnown && q.Status != PiQuotaStateStale {
		return false
	}
	if *q.RemainingPercentage > 0.05 {
		return false
	}
	if q.ResetTime != "" {
		if rt, err := time.Parse(time.RFC3339, q.ResetTime); err == nil && !now.Before(rt) {
			return false
		}
	}
	return true
}

func piQuotaNeedsRefresh(q *PiUltraQuotaSnapshot, now time.Time) bool {
	if q == nil {
		return true
	}
	if q.Status == "" || q.Status == PiQuotaStateLoading {
		return true
	}
	if q.ResetTime != "" {
		if rt, err := time.Parse(time.RFC3339, q.ResetTime); err == nil && now.After(rt) && (q.FetchedAt == 0 || rt.Unix() > q.FetchedAt) && q.CheckedAt < rt.Unix() {
			return true
		}
	}
	lastTs := q.CheckedAt
	if q.FetchedAt > lastTs {
		lastTs = q.FetchedAt
	}
	if lastTs <= 0 {
		return true
	}
	return now.Sub(time.Unix(lastTs, 0)) >= piUltraQuotaCacheTTL
}

// parsePiUltraQuotaPayload validates and normalizes Google's GET /v1alpha:getUsagePerUserQuota JSON body.
func parsePiUltraQuotaPayload(body []byte, nowUnix int64) (*PiUltraQuotaSnapshot, error) {
	var raw struct {
		RemainingPercentage *float64 `json:"remainingPercentage"`
		ResetTime           string   `json:"resetTime"`
		ModelUsages         []struct {
			ModelID        string   `json:"modelId"`
			UsedPercentage *float64 `json:"usedPercentage"`
		} `json:"modelUsages"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, errors.New("invalid quota JSON response")
	}
	if raw.RemainingPercentage == nil && strings.TrimSpace(raw.ResetTime) == "" && len(raw.ModelUsages) == 0 {
		return nil, errors.New("empty quota response payload")
	}
	remVal := 0.0
	if raw.RemainingPercentage != nil {
		if math.IsNaN(*raw.RemainingPercentage) || math.IsInf(*raw.RemainingPercentage, 0) {
			return nil, errors.New("non-finite remainingPercentage")
		}
		remVal = clampPiQuotaPct(*raw.RemainingPercentage)
	}
	usedVal := clampPiQuotaPct(100.0 - remVal)

	resetNorm := ""
	if rs := strings.TrimSpace(raw.ResetTime); rs != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, rs); err == nil {
			resetNorm = parsed.UTC().Format(time.RFC3339)
		} else if parsed, err := time.Parse(time.RFC3339, rs); err == nil {
			resetNorm = parsed.UTC().Format(time.RFC3339)
		}
	}

	shares := make([]PiUltraModelUsageShare, 0, len(raw.ModelUsages))
	for _, item := range raw.ModelUsages {
		mid := strings.TrimSpace(item.ModelID)
		if mid == "" || !piQuotaModelIDPattern.MatchString(mid) || item.UsedPercentage == nil {
			continue
		}
		if math.IsNaN(*item.UsedPercentage) || math.IsInf(*item.UsedPercentage, 0) {
			continue
		}
		pct := clampPiQuotaPct(*item.UsedPercentage)
		if pct <= 0 {
			continue
		}
		shares = append(shares, PiUltraModelUsageShare{
			ModelID:        mid,
			UsedPercentage: pct,
		})
	}
	sort.Slice(shares, func(i, j int) bool {
		if shares[i].UsedPercentage != shares[j].UsedPercentage {
			return shares[i].UsedPercentage > shares[j].UsedPercentage
		}
		return shares[i].ModelID < shares[j].ModelID
	})

	return &PiUltraQuotaSnapshot{
		Status:              PiQuotaStateKnown,
		RemainingPercentage: &remVal,
		UsedPercentage:      &usedVal,
		ResetTime:           resetNorm,
		ModelUsages:         shares,
		FetchedAt:           nowUnix,
		CheckedAt:           nowUnix,
	}, nil
}

// IsAnyQuotaRefreshing reports whether any Pi Ultra account quota fetch is currently in flight.
func (m *PiUltraManager) IsAnyQuotaRefreshing() bool {
	m.quotaMu.Lock()
	defer m.quotaMu.Unlock()
	return len(m.quotaFlight) > 0
}

// IsAccountQuotaRefreshing reports whether a specific account's quota fetch is currently in flight.
func (m *PiUltraManager) IsAccountQuotaRefreshing(accountID string) bool {
	cleanID := sanitizePiAccountID(accountID)
	m.quotaMu.Lock()
	defer m.quotaMu.Unlock()
	_, ok := m.quotaFlight[cleanID]
	return ok
}

// RefreshAccountQuotaCtx fetches the official monthly allowance for one Pi Ultra account via
// official `pi auth print-bearer-token` + `GET /v1alpha:getUsagePerUserQuota` over the account's
// isolated fail-closed proxy. Uses per-account singleflight, 10m TTL cache, and 30s force debounce.
func (m *PiUltraManager) RefreshAccountQuotaCtx(parentCtx context.Context, id string, force bool) (*PiUltraQuotaSnapshot, error) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	cleanID := sanitizePiAccountID(id)
	if cleanID == "" {
		return nil, errors.New("accountId is required")
	}

	m.mu.RLock()
	if !m.initialized || m.piBinPath == "" {
		m.mu.RUnlock()
		return nil, errors.New("pi binary not initialized")
	}
	acc, ok := m.accounts[cleanID]
	if !ok || acc == nil {
		m.mu.RUnlock()
		return nil, fmt.Errorf("account %q not found", cleanID)
	}
	accCopy := clonePiAccount(acc)
	piBin := m.piBinPath
	piVer := m.piVersion
	agentDir := m.effectiveAgentDirLocked(acc)
	m.mu.RUnlock()

	now := time.Now()
	nowUnix := now.Unix()

	if accCopy.AuthStatus == "not_ready" || accCopy.AuthStatus == "invalid" {
		snap := clonePiQuota(accCopy.LastQuota)
		if snap == nil {
			snap = &PiUltraQuotaSnapshot{}
		}
		snap.Status = PiQuotaStateNotReady
		snap.CheckedAt = nowUnix
		if accCopy.AuthStatus == "invalid" {
			snap.Error = "授权已失效，请重新登录"
		} else {
			snap.Error = ""
		}
		return snap, nil
	}

	// Singleflight + cache/debounce check.
	m.quotaMu.Lock()
	if m.quotaFlight == nil {
		m.quotaFlight = make(map[string]*piQuotaFlight)
	}
	if m.quotaLastAttempt == nil {
		m.quotaLastAttempt = make(map[string]time.Time)
	}
	if fl, inFlight := m.quotaFlight[cleanID]; inFlight {
		m.quotaMu.Unlock()
		select {
		case <-fl.done:
			return clonePiQuota(fl.snap), fl.err
		case <-parentCtx.Done():
			return clonePiQuota(accCopy.LastQuota), parentCtx.Err()
		}
	}
	lastAtt := m.quotaLastAttempt[cleanID]
	if !force && accCopy.LastQuota != nil && !piQuotaNeedsRefresh(accCopy.LastQuota, now) {
		m.quotaMu.Unlock()
		return clonePiQuota(accCopy.LastQuota), nil
	}
	if force && !lastAtt.IsZero() && now.Sub(lastAtt) < piUltraQuotaForceDebounce && accCopy.LastQuota != nil && accCopy.LastQuota.Status == PiQuotaStateKnown {
		m.quotaMu.Unlock()
		return clonePiQuota(accCopy.LastQuota), nil
	}
	fl := &piQuotaFlight{done: make(chan struct{})}
	m.quotaFlight[cleanID] = fl
	m.quotaLastAttempt[cleanID] = now
	m.quotaMu.Unlock()

	var resultSnap *PiUltraQuotaSnapshot
	var resultErr error
	defer func() {
		fl.snap = clonePiQuota(resultSnap)
		fl.err = resultErr
		close(fl.done)
		m.quotaMu.Lock()
		if m.quotaFlight[cleanID] == fl {
			delete(m.quotaFlight, cleanID)
		}
		m.quotaMu.Unlock()
	}()

	proxyURL, proxyErr := m.resolveAccountProxyChecked(&accCopy)
	if proxyErr != nil {
		safeErr := fmt.Sprintf("代理配置解析失败: %s", redactProbeError(proxyErr.Error(), accCopy.Proxy, proxyURL))
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}

	// Obtain short-lived bearer token strictly via official `pi auth print-bearer-token`
	// through the account's isolated proxy; never read auth.json directly and never log token.
	token, tokErr := m.obtainPiBearerToken(parentCtx, piBin, agentDir, &accCopy, proxyURL)
	if tokErr != nil {
		safeErr := redactProbeError(tokErr.Error(), token, proxyURL, accCopy.Proxy)
		lowerErr := strings.ToLower(safeErr)
		if strings.Contains(lowerErr, "not configured") || strings.Contains(lowerErr, "no credentials") || strings.Contains(lowerErr, "not logged in") {
			resultSnap = m.storeQuotaNotReady(cleanID, nowUnix)
			return resultSnap, nil
		}
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}

	tr := &http.Transport{Proxy: nil}
	defer tr.CloseIdleConnections()
	if proxyURL != "" {
		u, err := url.Parse(proxyURL)
		if err != nil {
			safeErr := redactProbeError(err.Error(), token, proxyURL, accCopy.Proxy)
			resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
			resultErr = errors.New(safeErr)
			return resultSnap, resultErr
		}
		tr.Proxy = http.ProxyURL(u)
	}
	cli := &http.Client{
		Transport: tr,
		Timeout:   10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	reqCtx, cancel := context.WithTimeout(parentCtx, 10*time.Second)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodGet, piUltraQuotaURL, nil)
	if err != nil {
		safeErr := redactProbeError(err.Error(), token, proxyURL, accCopy.Proxy)
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	ua := "pi"
	if piVer != "" {
		ua = "pi/" + piVer
	}
	httpReq.Header.Set("User-Agent", ua)
	httpReq.Header.Set("Accept", "application/json")

	resp, doErr := cli.Do(httpReq)
	if doErr != nil {
		safeErr := redactProbeError(doErr.Error(), token, proxyURL, accCopy.Proxy)
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, piUltraQuotaMaxBodyBytes))
	_ = resp.Body.Close()
	if readErr != nil {
		safeErr := redactProbeError(readErr.Error(), token, proxyURL, accCopy.Proxy)
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}

	if resp.StatusCode == http.StatusUnauthorized {
		safeErr := "HTTP 401: Google 授权已失效或过期，请重新登录"
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}
	if resp.StatusCode == http.StatusForbidden {
		safeErr := "HTTP 403: 账号无 Google AI Ultra 试点资格或被拒"
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}
	if resp.StatusCode != http.StatusOK {
		safeErr := fmt.Sprintf("HTTP %d: 月度额度查询暂时不可用", resp.StatusCode)
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}

	parsed, parseErr := parsePiUltraQuotaPayload(body, nowUnix)
	if parseErr != nil {
		safeErr := redactProbeError(parseErr.Error(), token, proxyURL, accCopy.Proxy)
		resultSnap = m.storeQuotaFailure(cleanID, safeErr, nowUnix)
		resultErr = errors.New(safeErr)
		return resultSnap, resultErr
	}

	// Opportunistically backfill the signed-in Google account email reusing the already-fetched
	// bearer token and fail-closed proxy client (zero extra `pi` subprocess; strictly non-fatal).
	var detectedEmail, detectedName string
	if accCopy.Email == "" && getPiUltraUserInfoURL() != "" {
		if em, nm, uerr := fetchPiAccountIdentityWithToken(parentCtx, cli, token, piVer, proxyURL, accCopy.Proxy); uerr == nil && em != "" {
			detectedEmail = em
			detectedName = nm
		}
	}

	m.mu.Lock()
	if cur, ok := m.accounts[cleanID]; ok && cur != nil {
		cur.LastQuota = clonePiQuota(parsed)
		if detectedEmail != "" && cur.Email == "" && cur.LastLoginAt == accCopy.LastLoginAt {
			applyPiAccountIdentityLocked(cur, detectedEmail, detectedName, "")
		}
		if cur.ImplicitDefault && cur.AuthStatus == "ready" {
			m.promoteImplicitDefaultLocked()
		}
		_ = m.saveAccountsLocked()
	}
	m.mu.Unlock()
	invalidateAPIDashboardCache()
	resultSnap = parsed
	return clonePiQuota(resultSnap), nil
}

func sanitizePiAccountEmail(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 254 {
		return ""
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || unicode.IsSpace(r) {
			return ""
		}
	}
	local, domain, ok := strings.Cut(s, "@")
	if !ok || local == "" || domain == "" || strings.Contains(domain, "@") {
		return ""
	}
	if !strings.Contains(domain, ".") || strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") {
		return ""
	}
	return s
}

func sanitizePiAccountName(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			continue
		}
		if unicode.IsSpace(r) {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = false
	}
	return truncateRunes(strings.TrimSpace(b.String()), 80)
}

func piEmailLocalPart(email string) string {
	local, _, ok := strings.Cut(strings.TrimSpace(email), "@")
	if !ok {
		return ""
	}
	return local
}

func shouldAutoFillPiAccountLabel(label, accountID, prevEmail string) bool {
	lbl := strings.TrimSpace(label)
	if lbl == "" {
		return true
	}
	if strings.EqualFold(lbl, strings.TrimSpace(accountID)) {
		return true
	}
	if lbl == "本机默认 Pi (~/.pi/agent)" {
		return true
	}
	if piGenericAccountLabelRe.MatchString(strings.ToLower(lbl)) {
		return true
	}
	if sanitizePiAccountEmail(lbl) != "" {
		return true
	}
	if prev := strings.TrimSpace(prevEmail); prev != "" {
		if strings.EqualFold(lbl, prev) || strings.EqualFold(lbl, piEmailLocalPart(prev)) {
			return true
		}
	}
	return false
}

func applyPiAccountIdentityLocked(acc *PiUltraAccount, email, accountName, prevEmail string) bool {
	if acc == nil {
		return false
	}
	cleanEmail := sanitizePiAccountEmail(email)
	if cleanEmail == "" {
		return false
	}
	cleanName := sanitizePiAccountName(accountName)
	changed := false
	prevTrim := strings.TrimSpace(prevEmail)
	if prevTrim != "" && !strings.EqualFold(prevTrim, cleanEmail) {
		// Account slot was swapped to a different Google identity: reset rolling cache
		// efficiency window so the new account gets an unbiased probe period.
		acc.CacheStatsResetAt = time.Now().Unix()
		changed = true
	}
	if acc.Email != cleanEmail {
		acc.Email = cleanEmail
		changed = true
	}
	if acc.AccountName != cleanName {
		acc.AccountName = cleanName
		changed = true
	}
	if shouldAutoFillPiAccountLabel(acc.Label, acc.ID, prevEmail) && acc.Label != cleanEmail {
		acc.Label = cleanEmail
		changed = true
	}
	return changed
}

func fetchPiAccountIdentityWithToken(parentCtx context.Context, cli *http.Client, token, piVer, proxyURL, rawProxy string) (string, string, error) {
	endpoint := getPiUltraUserInfoURL()
	if endpoint == "" {
		return "", "", nil
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(parentCtx, 6*time.Second)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", "", errors.New(redactProbeError(err.Error(), token, proxyURL, rawProxy))
	}
	httpReq.Header.Set("Authorization", "Bearer "+token)
	ua := "pi"
	if piVer != "" {
		ua = "pi/" + piVer
	}
	httpReq.Header.Set("User-Agent", ua)
	httpReq.Header.Set("Accept", "application/json")

	resp, doErr := cli.Do(httpReq)
	if doErr != nil {
		return "", "", errors.New(redactProbeError(doErr.Error(), token, proxyURL, rawProxy))
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, piUltraUserInfoMaxBodyBytes))
	_ = resp.Body.Close()
	if readErr != nil {
		return "", "", errors.New(redactProbeError(readErr.Error(), token, proxyURL, rawProxy))
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("userinfo HTTP %d", resp.StatusCode)
	}
	var payload struct {
		Email string `json:"email"`
		Name  string `json:"name"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", "", errors.New("invalid userinfo JSON response")
	}
	email := sanitizePiAccountEmail(payload.Email)
	if email == "" {
		return "", "", errors.New("userinfo response missing valid email")
	}
	return email, sanitizePiAccountName(payload.Name), nil
}

// GetAccountIdentity returns the cached Google email and profile name for a managed Pi Ultra account.
func (m *PiUltraManager) GetAccountIdentity(id string) (email, accountName string) {
	cleanID := sanitizePiAccountID(id)
	if cleanID == "" {
		return "", ""
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if acc, ok := m.accounts[cleanID]; ok && acc != nil {
		return acc.Email, acc.AccountName
	}
	return "", ""
}

// RefreshAccountIdentityCtx queries Google's OIDC UserInfo endpoint using the short-lived bearer token
// from official `pi auth print-bearer-token` over the account's fail-closed proxy and persists the
// detected email/name (plus auto-filling generic/default/swapped labels). Strictly secret-free.
func (m *PiUltraManager) RefreshAccountIdentityCtx(parentCtx context.Context, id string, force bool, prevEmail string) (string, string, error) {
	if getPiUltraUserInfoURL() == "" {
		return "", "", nil
	}
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	cleanID := sanitizePiAccountID(id)
	if cleanID == "" {
		return "", "", errors.New("accountId is required")
	}

	m.mu.RLock()
	if !m.initialized || m.piBinPath == "" {
		m.mu.RUnlock()
		return "", "", errors.New("pi binary not initialized")
	}
	acc, ok := m.accounts[cleanID]
	if !ok || acc == nil {
		m.mu.RUnlock()
		return "", "", fmt.Errorf("account %q not found", cleanID)
	}
	accCopy := clonePiAccount(acc)
	piBin := m.piBinPath
	piVer := m.piVersion
	agentDir := m.effectiveAgentDirLocked(acc)
	m.mu.RUnlock()

	if !force && accCopy.Email != "" {
		if shouldAutoFillPiAccountLabel(accCopy.Label, accCopy.ID, "") && accCopy.Label != accCopy.Email {
			m.mu.Lock()
			if cur, ok := m.accounts[cleanID]; ok && cur != nil && cur.Email == accCopy.Email {
				if applyPiAccountIdentityLocked(cur, cur.Email, cur.AccountName, "") {
					_ = m.saveAccountsLocked()
				}
			}
			m.mu.Unlock()
		}
		return accCopy.Email, accCopy.AccountName, nil
	}
	if accCopy.AuthStatus == "not_ready" || accCopy.AuthStatus == "invalid" {
		return "", "", nil
	}

	proxyURL, proxyErr := m.resolveAccountProxyChecked(&accCopy)
	if proxyErr != nil {
		return "", "", errors.New(redactProbeError(proxyErr.Error(), accCopy.Proxy, proxyURL))
	}
	token, tokErr := m.obtainPiBearerToken(parentCtx, piBin, agentDir, &accCopy, proxyURL)
	if tokErr != nil {
		return "", "", errors.New(redactProbeError(tokErr.Error(), token, proxyURL, accCopy.Proxy))
	}

	tr := &http.Transport{Proxy: nil}
	defer tr.CloseIdleConnections()
	if proxyURL != "" {
		u, err := url.Parse(proxyURL)
		if err != nil {
			return "", "", errors.New(redactProbeError(err.Error(), token, proxyURL, accCopy.Proxy))
		}
		tr.Proxy = http.ProxyURL(u)
	}
	cli := &http.Client{
		Transport: tr,
		Timeout:   8 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	email, name, err := fetchPiAccountIdentityWithToken(parentCtx, cli, token, piVer, proxyURL, accCopy.Proxy)
	if err != nil || email == "" {
		return "", "", err
	}

	changed := false
	m.mu.Lock()
	if cur, ok := m.accounts[cleanID]; ok && cur != nil {
		if cur.LastLoginAt == accCopy.LastLoginAt && (force || cur.Email == "") {
			changed = applyPiAccountIdentityLocked(cur, email, name, prevEmail)
			if cur.ImplicitDefault && cur.AuthStatus == "ready" {
				m.promoteImplicitDefaultLocked()
			}
			if changed {
				_ = m.saveAccountsLocked()
			}
		}
	}
	m.mu.Unlock()
	if changed {
		invalidateAPIDashboardCache()
	}
	return email, name, nil
}

func stripNodeProxyWarningLines(raw string) string {
	if raw == "" {
		return ""
	}
	lines := strings.Split(raw, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if strings.Contains(trimmed, "[UNDICI-EHPA]") || strings.Contains(trimmed, "node --trace-warnings") {
			continue
		}
		kept = append(kept, trimmed)
	}
	return strings.Join(kept, " | ")
}

func isTransientPiBearerTokenErr(msg string) bool {
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "not configured") ||
		strings.Contains(lower, "no credentials") ||
		strings.Contains(lower, "not logged in") ||
		strings.Contains(lower, "unknown provider") ||
		strings.Contains(lower, "unknown option") {
		return false
	}
	return strings.Contains(lower, "failed to resolve credential") ||
		strings.Contains(lower, "elocked") ||
		strings.Contains(lower, "lock") ||
		strings.Contains(lower, "timeout") ||
		strings.Contains(lower, "deadline exceeded") ||
		strings.Contains(lower, "fetch failed") ||
		strings.Contains(lower, "econnreset") ||
		strings.Contains(lower, "socket hang up") ||
		strings.Contains(lower, "tls")
}

func (m *PiUltraManager) obtainPiBearerToken(parentCtx context.Context, piBin, agentDir string, acc *PiUltraAccount, proxyURL string) (string, error) {
	runOnce := func(withMinExpiry bool) (string, string, error) {
		args := make([]string, 0, 10)
		if agentDir != "" {
			args = append(args, "--agent-dir", agentDir)
		}
		args = append(args, "auth", "print-bearer-token", "--provider", PiUltraProviderID)
		if withMinExpiry {
			// pi CLI defaults --min-expiry to 30m, which rejects accounts whose Google OAuth
			// access token TTL is shorter than 30m ("OAuth refresh returned a token that expires
			// too soon" -> "Failed to resolve credential"). Quota + UserInfo probes only need <15s.
			args = append(args, "--min-expiry", "1m")
		}

		ctx, cancel := context.WithTimeout(parentCtx, piBearerTokenCmdTimeout)
		defer cancel()
		var stdoutBuf, stderrBuf bytes.Buffer
		cmd := exec.CommandContext(ctx, piBin, args...)
		cmd.Stdin = nil
		cmd.Stdout = &stdoutBuf
		cmd.Stderr = &stderrBuf
		cmd.Env = m.buildPiSubprocessEnv(acc, proxyURL, nil)
		err := cmd.Run()
		if err != nil && ctx.Err() == context.DeadlineExceeded && parentCtx.Err() == nil {
			err = fmt.Errorf("%w: %v", context.DeadlineExceeded, err)
		}
		return stdoutBuf.String(), stderrBuf.String(), err
	}

	var stdoutStr, stderrStr string
	var err error
	const maxAttempts = 3
	for attempt := 0; attempt < maxAttempts; attempt++ {
		stdoutStr, stderrStr, err = runOnce(true)
		if err != nil && strings.Contains(strings.ToLower(stderrStr), "unknown option") && strings.Contains(strings.ToLower(stderrStr), "min-expiry") {
			stdoutStr, stderrStr, err = runOnce(false)
		}
		if err == nil {
			break
		}
		cleanErr := stripNodeProxyWarningLines(stderrStr)
		if cleanErr == "" {
			cleanErr = err.Error()
		}
		if attempt < maxAttempts-1 && isTransientPiBearerTokenErr(cleanErr) && parentCtx.Err() == nil {
			backoff := piBearerTokenRetryBase * time.Duration(attempt+1)
			timer := time.NewTimer(backoff)
			select {
			case <-parentCtx.Done():
				timer.Stop()
			case <-timer.C:
				continue
			}
		}
		break
	}
	if err != nil {
		msg := stripNodeProxyWarningLines(stderrStr)
		if msg == "" {
			msg = err.Error()
		}
		rawProxy := ""
		if acc != nil {
			rawProxy = acc.Proxy
		}
		msg = truncateRunes(redactProbeError(msg, proxyURL, rawProxy), 220)
		if strings.Contains(strings.ToLower(msg), "failed to resolve credential") {
			return "", fmt.Errorf("pi print-bearer-token failed: %s (OAuth 令牌刷新失败，可能是代理节点瞬时波动或 7 天授权已过期，请稍后重试或重新登录)", msg)
		}
		return "", fmt.Errorf("pi print-bearer-token failed: %s", msg)
	}
	// Official CLI prints the bare token on stdout; parse stdout only so stderr warnings never corrupt it.
	lines := strings.Split(strings.TrimSpace(stdoutStr), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		tok := strings.TrimSpace(lines[i])
		if tok != "" {
			if strings.HasPrefix(strings.ToLower(tok), "bearer ") {
				tok = strings.TrimSpace(tok[len("bearer "):])
			}
			return tok, nil
		}
	}
	return "", errors.New("pi print-bearer-token returned empty token")
}

func (m *PiUltraManager) storeQuotaFailure(accountID, safeErr string, nowUnix int64) *PiUltraQuotaSnapshot {
	LogEvent("PIU_QUOTA_ERR", fmt.Sprintf("pi-ultra %s quota refresh failed: %s", accountID, safeErr), map[string]any{
		"accountId": accountID,
		"err":       safeErr,
	})
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.accounts[accountID]
	if !ok || cur == nil {
		return &PiUltraQuotaSnapshot{
			Status:    PiQuotaStateError,
			CheckedAt: nowUnix,
			Error:     safeErr,
		}
	}
	prev := clonePiQuota(cur.LastQuota)
	if prev != nil && prev.RemainingPercentage != nil && prev.FetchedAt > 0 {
		// Preserve last good reading as stale rather than wiping valid quota numbers on transient outage.
		prev.Status = PiQuotaStateStale
		prev.CheckedAt = nowUnix
		prev.Error = safeErr
		cur.LastQuota = prev
	} else {
		cur.LastQuota = &PiUltraQuotaSnapshot{
			Status:    PiQuotaStateError,
			CheckedAt: nowUnix,
			Error:     safeErr,
		}
	}
	_ = m.saveAccountsLocked()
	invalidateAPIDashboardCache()
	return clonePiQuota(cur.LastQuota)
}

func (m *PiUltraManager) storeQuotaNotReady(accountID string, nowUnix int64) *PiUltraQuotaSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.accounts[accountID]
	snap := &PiUltraQuotaSnapshot{
		Status:    PiQuotaStateNotReady,
		CheckedAt: nowUnix,
	}
	if ok && cur != nil {
		cur.LastQuota = clonePiQuota(snap)
		_ = m.saveAccountsLocked()
	}
	invalidateAPIDashboardCache()
	return snap
}

// RefreshAllQuotasCtx refreshes monthly quota snapshots for all eligible ready Pi Ultra accounts
// using bounded concurrency (max 3 in parallel).
func (m *PiUltraManager) RefreshAllQuotasCtx(ctx context.Context, force bool) map[string]*PiUltraQuotaSnapshot {
	if ctx == nil {
		ctx = context.Background()
	}
	now := time.Now()
	m.mu.RLock()
	if !m.initialized || m.piBinPath == "" {
		m.mu.RUnlock()
		return map[string]*PiUltraQuotaSnapshot{}
	}
	ids := make([]string, 0, len(m.order))
	for _, id := range m.order {
		acc := m.accounts[id]
		if acc == nil || !acc.Enabled || acc.EffectiveSchedState() == SchedStateDisabled || acc.Tripped {
			continue
		}
		if acc.AuthStatus != "ready" {
			continue
		}
		if !force && !piQuotaNeedsRefresh(acc.LastQuota, now) {
			continue
		}
		ids = append(ids, id)
	}
	m.mu.RUnlock()

	results := make(map[string]*PiUltraQuotaSnapshot, len(ids))
	if len(ids) == 0 {
		return results
	}
	var resMu sync.Mutex
	sem := make(chan struct{}, 3)
	var wg sync.WaitGroup
	for _, id := range ids {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(accID string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-sem }()
			snap, _ := m.RefreshAccountQuotaCtx(ctx, accID, force)
			if snap != nil {
				resMu.Lock()
				results[accID] = snap
				resMu.Unlock()
			}
		}(id)
	}
	wg.Wait()
	invalidateAPIDashboardCache()
	return results
}

// TriggerAsyncQuotaRefresh schedules a non-blocking quota refresh tracked under m.bgWg
// so HTTP dashboard endpoints never stall waiting on upstream network calls.
// Returns true if any eligible account needed a refresh and was kicked off (or already in flight).
func (m *PiUltraManager) TriggerAsyncQuotaRefresh(force bool) bool {
	now := time.Now()
	m.mu.RLock()
	if !m.initialized || m.piBinPath == "" || m.bgCtx == nil {
		m.mu.RUnlock()
		return false
	}
	bgCtx := m.bgCtx
	needAny := false
	for _, id := range m.order {
		acc := m.accounts[id]
		if acc == nil || !acc.Enabled || acc.EffectiveSchedState() == SchedStateDisabled || acc.Tripped || acc.AuthStatus != "ready" {
			continue
		}
		if force || piQuotaNeedsRefresh(acc.LastQuota, now) {
			needAny = true
			break
		}
	}
	if !needAny {
		m.mu.RUnlock()
		return m.IsAnyQuotaRefreshing()
	}
	m.bgWg.Add(1)
	m.mu.RUnlock()

	go func() {
		defer m.bgWg.Done()
		m.RefreshAllQuotasCtx(bgCtx, force)
	}()
	return true
}
