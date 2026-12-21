package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"agy-acp-gateway-go/internal/acp"
	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	peerFetchFreshTTL           = 3500 * time.Millisecond
	peerFetchStaleTTL           = 5 * time.Minute
	peerFetchTimeout            = 5 * time.Second
	peerFetchRefreshTimeout     = 3 * time.Second
	peerQuotaLiteRefreshTimeout = 30 * time.Second
	maxMergedGatewayTurns       = 80
	maxMergedRecentDbSteps      = 120
)

type peerDashboardDecoded struct {
	Now                string                     `json:"now"`
	Gateway            map[string]any             `json:"gateway"`
	Health             *AccountHealthView         `json:"health,omitempty"`
	Quota              QuotaSnapshot              `json:"quota"`
	Windows            map[string]WindowAggregate `json:"windows"`
	CanaryRoutes       []map[string]any           `json:"canaryRoutes"`
	CacheWarnings      []map[string]any           `json:"cacheWarnings"`
	QuotaBurnAnomalies []map[string]any           `json:"quotaBurnAnomalies"`
	LiveSessions       []map[string]any           `json:"liveSessions"`
	GatewayTurns       []map[string]any           `json:"gatewayTurns"`
	RecentDbSteps      []map[string]any           `json:"recentDbSteps"`
}

type cachedPeerDashboard struct {
	fetchedAt time.Time
	decoded   *peerDashboardDecoded
}

type peerFetchFlight struct {
	done      chan struct{}
	decoded   *peerDashboardDecoded
	reachable bool
	stale     bool
	fetchedAt string
	errMsg    string
}

type cachedPeerQuotaLite struct {
	fetchedAt time.Time
	quota     QuotaSnapshot
}

type peerQuotaLiteFlight struct {
	done      chan struct{}
	quota     *QuotaSnapshot
	reachable bool
	errMsg    string
}

var (
	peerDashCacheMu          sync.Mutex
	peerDashCacheGen         uint64
	peerDashCache            = make(map[string]cachedPeerDashboard)
	peerDashLastAttempt      = make(map[string]time.Time)
	peerDashInflight         = make(map[string]*peerFetchFlight)
	peerQuotaLiteCache       = make(map[string]cachedPeerQuotaLite)
	peerQuotaLiteLastAttempt = make(map[string]time.Time)
	peerQuotaLiteInflight    = make(map[string]*peerQuotaLiteFlight)
	peerQuotaErrLastSeen     = make(map[string]string)
	peerHTTPClient           = &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: &http.Transport{
			Proxy:               nil, // Internal peer calls must never inherit external HTTP_PROXY.
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     30 * time.Second,
			DisableCompression:  true,
		},
	}
)

func InvalidatePeerDashboardCache() {
	peerDashCacheMu.Lock()
	peerDashCacheGen++
	peerDashCache = make(map[string]cachedPeerDashboard)
	peerDashLastAttempt = make(map[string]time.Time)
	peerDashInflight = make(map[string]*peerFetchFlight)
	peerQuotaLiteCache = make(map[string]cachedPeerQuotaLite)
	peerQuotaLiteLastAttempt = make(map[string]time.Time)
	peerQuotaLiteInflight = make(map[string]*peerQuotaLiteFlight)
	peerDashCacheMu.Unlock()
}

func anyFederatedAgentModeSwitchPending() bool {
	peerDashCacheMu.Lock()
	defer peerDashCacheMu.Unlock()
	now := time.Now()
	for _, entry := range peerDashCache {
		if entry.decoded == nil || entry.decoded.Gateway == nil {
			continue
		}
		if entry.fetchedAt.IsZero() || now.Sub(entry.fetchedAt) > peerFetchStaleTTL {
			continue
		}
		if mp, _ := entry.decoded.Gateway["agentModeSwitchPending"].(bool); mp {
			return true
		}
	}
	return false
}

func resetPeerDashboardCacheForTest() {
	peerDashCacheMu.Lock()
	peerDashCacheGen++
	peerDashCache = make(map[string]cachedPeerDashboard)
	peerDashLastAttempt = make(map[string]time.Time)
	peerDashInflight = make(map[string]*peerFetchFlight)
	peerQuotaLiteCache = make(map[string]cachedPeerQuotaLite)
	peerQuotaLiteLastAttempt = make(map[string]time.Time)
	peerQuotaLiteInflight = make(map[string]*peerQuotaLiteFlight)
	peerQuotaErrLastSeen = make(map[string]string)
	peerDashCacheMu.Unlock()
}

// shouldRecordPeerQuotaError deduplicates stale peer Quota.Error values by LastErrorAt (falling back to UpdatedAt)
// so a manual clear_cooldown is not immediately undone 5s later by the same cached child /usage error.
func shouldRecordPeerQuotaError(peerID string, q QuotaSnapshot) bool {
	errStr := strings.TrimSpace(q.Error)
	if peerID == "" || errStr == "" {
		return false
	}
	stamp := strings.TrimSpace(q.LastErrorAt)
	if stamp == "" {
		stamp = strings.TrimSpace(q.UpdatedAt)
	}
	sig := stamp + "|" + errStr
	peerDashCacheMu.Lock()
	defer peerDashCacheMu.Unlock()
	if peerQuotaErrLastSeen[peerID] == sig {
		return false
	}
	peerQuotaErrLastSeen[peerID] = sig
	return true
}

func parseQuotaUpdatedAt(raw string) time.Time {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t
	}
	return time.Time{}
}

func clearPeerQuotaErrorSeen(peerID string) {
	if peerID == "" {
		return
	}
	peerDashCacheMu.Lock()
	delete(peerQuotaErrLastSeen, peerID)
	peerDashCacheMu.Unlock()
}
func defaultPeerAPIKey(snap *gwcfg.Snapshot) string {
	// Peers guard /api/dashboard with their admin credential; prefer the dedicated dashboard
	// password when one is configured in plaintext, else fall back to the legacy master key.
	if pw := dashboardPeerCredential(); pw != "" {
		return pw
	}
	if len(apiKeys) > 0 && len(apiKeys[0]) > 0 {
		return string(apiKeys[0])
	}
	if snap != nil && snap.APIKeysRaw != "" {
		for _, k := range strings.Split(snap.APIKeysRaw, ",") {
			if k = strings.TrimSpace(k); k != "" {
				return k
			}
		}
	}
	return ""
}

func cloneMapListWithInstance(items []map[string]any, instID, instLabel string) []map[string]any {
	if len(items) == 0 {
		return []map[string]any{}
	}
	out := make([]map[string]any, 0, len(items))
	for _, m := range items {
		if m == nil {
			continue
		}
		cp := make(map[string]any, len(m)+2)
		for k, v := range m {
			cp[k] = v
		}
		cp["instanceId"] = instID
		cp["instanceLabel"] = instLabel
		out = append(out, cp)
	}
	return out
}

func cloneBurnAnomaliesWithAccount(items []map[string]any, accID, accLabel string) []map[string]any {
	if len(items) == 0 {
		return []map[string]any{}
	}
	out := make([]map[string]any, 0, len(items))
	for _, m := range items {
		if m == nil {
			continue
		}
		cp := make(map[string]any, len(m)+2)
		for k, v := range m {
			cp[k] = v
		}
		cp["accountId"] = accID
		cp["accountLabel"] = accLabel
		out = append(out, cp)
	}
	return out
}

func sortBurnAnomalies(items []map[string]any) {
	sevRank := func(m map[string]any) int {
		if s, _ := m["severity"].(string); s == "critical" {
			return 0
		}
		return 1
	}
	sort.SliceStable(items, func(i, j int) bool {
		ri, rj := sevRank(items[i]), sevRank(items[j])
		if ri != rj {
			return ri < rj
		}
		ai, _ := items[i]["accountId"].(string)
		aj, _ := items[j]["accountId"].(string)
		if ai != aj {
			return ai < aj
		}
		wi, _ := items[i]["window"].(string)
		wj, _ := items[j]["window"].(string)
		return wi < wj
	})
}

func cloneGatewayMapWithInstance(gw map[string]any, instID, instLabel string) map[string]any {
	cp := make(map[string]any, len(gw)+2)
	for k, v := range gw {
		cp[k] = v
	}
	cp["instanceId"] = instID
	cp["instanceLabel"] = instLabel
	return cp
}

func fetchPeerDashboard(peer gwcfg.DashboardPeerConfig, forceQuota bool, fallbackKey string) (decoded *peerDashboardDecoded, reachable bool, stale bool, fetchedAt string, errMsg string) {
	cacheKey := peer.ID + "|" + peer.BaseURL
	flightKey := cacheKey
	if forceQuota {
		flightKey += "|refresh"
	}
	now := time.Now()

	peerDashCacheMu.Lock()
	if !forceQuota {
		if cached, ok := peerDashCache[cacheKey]; ok && cached.decoded != nil && now.Sub(cached.fetchedAt) < peerFetchFreshTTL {
			peerDashCacheMu.Unlock()
			return cached.decoded, true, false, cached.fetchedAt.UTC().Format(time.RFC3339), ""
		}
	}
	if inflight, exists := peerDashInflight[flightKey]; exists {
		peerDashCacheMu.Unlock()
		<-inflight.done
		return inflight.decoded, inflight.reachable, inflight.stale, inflight.fetchedAt, inflight.errMsg
	}
	startGen := peerDashCacheGen
	flight := &peerFetchFlight{done: make(chan struct{})}
	peerDashInflight[flightKey] = flight
	peerDashCacheMu.Unlock()

	defer func() {
		flight.decoded = decoded
		flight.reachable = reachable
		flight.stale = stale
		flight.fetchedAt = fetchedAt
		flight.errMsg = errMsg
		peerDashCacheMu.Lock()
		if peerDashInflight[flightKey] == flight {
			delete(peerDashInflight, flightKey)
		}
		peerDashCacheMu.Unlock()
		close(flight.done)
	}()
	timeout := peerFetchTimeout
	if forceQuota {
		timeout = peerFetchRefreshTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	url := strings.TrimRight(peer.BaseURL, "/") + "/api/dashboard?local_only=1"
	if forceQuota {
		url += "&refresh=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err == nil {
		req.Header.Set("X-Agy-Federated-Hop", "1")
		key := peer.APIKey
		if key == "" {
			key = fallbackKey
		}
		if key != "" {
			req.Header.Set("x-api-key", key)
		}
		resp, doErr := peerHTTPClient.Do(req)
		if doErr != nil {
			err = doErr
		} else {
			defer resp.Body.Close()
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
			if readErr != nil {
				err = readErr
			} else if resp.StatusCode != http.StatusOK {
				err = fmt.Errorf("HTTP %d", resp.StatusCode)
			} else {
				var d peerDashboardDecoded
				if uErr := json.Unmarshal(body, &d); uErr != nil {
					err = uErr
				} else {
					stamp := time.Now()
					peerDashCacheMu.Lock()
					if peerDashCacheGen == startGen {
						peerDashCache[cacheKey] = cachedPeerDashboard{fetchedAt: stamp, decoded: &d}
						peerQuotaLiteCache[cacheKey] = cachedPeerQuotaLite{fetchedAt: stamp, quota: d.Quota}
					}
					peerDashCacheMu.Unlock()
					return &d, true, false, stamp.UTC().Format(time.RFC3339), ""
				}
			}
		}
	}

	errStr := "peer unreachable"
	if err != nil {
		errStr = err.Error()
	}

	peerDashCacheMu.Lock()
	cached, ok := peerDashCache[cacheKey]
	peerDashCacheMu.Unlock()
	if ok && cached.decoded != nil && now.Sub(cached.fetchedAt) < peerFetchStaleTTL {
		return cached.decoded, false, true, cached.fetchedAt.UTC().Format(time.RFC3339), errStr
	}
	return nil, false, false, "", errStr
}

// lookupCachedPeerQuota returns the freshest cached QuotaSnapshot for cacheKey across
// peerQuotaLiteCache and peerDashCache without holding peerDashCacheMu on return.
func lookupCachedPeerQuota(cacheKey string) (QuotaSnapshot, time.Time, bool) {
	peerDashCacheMu.Lock()
	defer peerDashCacheMu.Unlock()
	qLite, okLite := peerQuotaLiteCache[cacheKey]
	dDash, okDash := peerDashCache[cacheKey]
	if okLite && (!okDash || dDash.decoded == nil || !dDash.fetchedAt.After(qLite.fetchedAt)) {
		return qLite.quota, qLite.fetchedAt, true
	}
	if okDash && dDash.decoded != nil {
		return dDash.decoded.Quota, dDash.fetchedAt, true
	}
	return QuotaSnapshot{}, time.Time{}, false
}

// getPeerQuotaForScheduler returns the latest cached QuotaSnapshot for accountID, whether it is
// fresh (<20m), and whether any cached snapshot exists (so callers can still retain active resetAt
// exhaustion locally after 20m). Triggers a throttled non-blocking refresh when QuotaAutoPoll is enabled.
func getPeerQuotaForScheduler(accountID string, dashPort int, now time.Time) (snap QuotaSnapshot, fresh bool, hasSnap bool) {
	if dashPort <= 0 {
		return QuotaSnapshot{}, false, false
	}
	baseURL := fmt.Sprintf("http://127.0.0.1:%d", dashPort)
	cacheKey := accountID + "|" + baseURL
	cachedQuota, fetchedAt, ok := lookupCachedPeerQuota(cacheKey)
	peerDashCacheMu.Lock()
	lastAttempt := peerQuotaLiteLastAttempt[cacheKey]
	shouldTrigger := QuotaAutoPoll && !testing.Testing() &&
		(!ok || now.Sub(fetchedAt) > 60*time.Second) &&
		now.Sub(lastAttempt) > 10*time.Second
	if shouldTrigger {
		peerQuotaLiteLastAttempt[cacheKey] = now
	}
	peerDashCacheMu.Unlock()
	if shouldTrigger {
		peer := gwcfg.DashboardPeerConfig{
			ID:         accountID,
			Label:      accountID,
			BaseURL:    baseURL,
			LocalChild: true,
		}
		fallbackKey := GlobalAccountManager.childLoopbackCredential()
		go func(p gwcfg.DashboardPeerConfig, k string) {
			_, _, _ = fetchPeerQuotaLite(p, false, k)
		}(peer, fallbackKey)
	}
	if !ok {
		return QuotaSnapshot{}, false, false
	}
	return cachedQuota, now.Sub(fetchedAt) <= 20*time.Minute, true
}

// getPeerQuotaFreshOrTrigger returns a cached QuotaSnapshot for accountID if fresh (<20m)
// and triggers a throttled non-blocking /api/internal/quota-lite refresh when missing or >60s old.
func getPeerQuotaFreshOrTrigger(accountID string, dashPort int, now time.Time) (QuotaSnapshot, bool) {
	snap, fresh, hasSnap := getPeerQuotaForScheduler(accountID, dashPort, now)
	if !hasSnap || !fresh {
		return QuotaSnapshot{}, false
	}
	return snap, true
}

// fetchPeerQuotaLite fetches lightweight quota state from a child worker's GET /api/internal/quota-lite
// without triggering BuildDashboardPayload or extending the child's dashCacheLastAccess TTL.
// Falls back cleanly to /api/dashboard?local_only=1 if the peer returns 404/405.
func fetchPeerQuotaLite(peer gwcfg.DashboardPeerConfig, forceQuota bool, fallbackKey string) (quota *QuotaSnapshot, reachable bool, errMsg string) {
	cacheKey := peer.ID + "|" + peer.BaseURL
	flightKey := cacheKey
	if forceQuota {
		flightKey += "|refresh"
	}
	now := time.Now()

	peerDashCacheMu.Lock()
	if !forceQuota {
		if cached, ok := peerQuotaLiteCache[cacheKey]; ok && now.Sub(cached.fetchedAt) < peerFetchFreshTTL {
			qCopy := cached.quota
			peerDashCacheMu.Unlock()
			return &qCopy, true, ""
		}
	}
	if inflight, exists := peerQuotaLiteInflight[flightKey]; exists {
		peerDashCacheMu.Unlock()
		<-inflight.done
		return inflight.quota, inflight.reachable, inflight.errMsg
	}
	startGen := peerDashCacheGen
	flight := &peerQuotaLiteFlight{done: make(chan struct{})}
	peerQuotaLiteInflight[flightKey] = flight
	peerDashCacheMu.Unlock()

	defer func() {
		flight.quota = quota
		flight.reachable = reachable
		flight.errMsg = errMsg
		peerDashCacheMu.Lock()
		if peerQuotaLiteInflight[flightKey] == flight {
			delete(peerQuotaLiteInflight, flightKey)
		}
		peerDashCacheMu.Unlock()
		close(flight.done)
	}()

	timeout := peerFetchTimeout
	if forceQuota {
		timeout = peerQuotaLiteRefreshTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	urlStr := strings.TrimRight(peer.BaseURL, "/") + "/api/internal/quota-lite"
	if forceQuota {
		urlStr += "?refresh=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, urlStr, nil)
	needFallback := false
	if err == nil {
		key := peer.APIKey
		if key == "" {
			key = fallbackKey
		}
		if key != "" {
			req.Header.Set("x-api-key", key)
		}
		resp, doErr := peerHTTPClient.Do(req)
		if doErr != nil {
			err = doErr
		} else {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				needFallback = true
			} else if resp.StatusCode != http.StatusOK {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				err = fmt.Errorf("HTTP %d", resp.StatusCode)
			} else {
				var lite QuotaLiteResponse
				if decErr := json.NewDecoder(io.LimitReader(resp.Body, 256*1024)).Decode(&lite); decErr != nil {
					err = decErr
				} else {
					q := QuotaSnapshot{
						Status:      lite.Status,
						UpdatedAt:   lite.UpdatedAt,
						Refreshing:  lite.Refreshing,
						PlanTier:    lite.PlanTier,
						Error:       lite.Error,
						LastErrorAt: lite.LastErrorAt,
						ArgonPool:   lite.ArgonPool,
						Groups:      lite.Groups,
					}
					stamp := time.Now()
					peerDashCacheMu.Lock()
					if peerDashCacheGen == startGen {
						peerQuotaLiteCache[cacheKey] = cachedPeerQuotaLite{fetchedAt: stamp, quota: q}
					}
					peerDashCacheMu.Unlock()
					if !isChildAccountWorker() && peer.LocalChild && lite.RunningBin != "" && lite.NativeMultimodal != nil {
						recordObservedNativeMultimodal(lite.RunningBin, *lite.NativeMultimodal)
					}
					if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() &&
						strings.EqualFold(strings.TrimSpace(q.Status), "ok") && strings.TrimSpace(q.Error) == "" {
						if updatedAt := parseQuotaUpdatedAt(q.UpdatedAt); !updatedAt.IsZero() {
							clearPeerQuotaErrorSeen(peer.ID)
							GlobalAccountManager.ClearQuotaSyncAuthErrorIfFresh(peer.ID, updatedAt)
						}
					}
					return &q, true, ""
				}
			}
		}
	}
	if needFallback {
		dec, reach, stale, _, em := fetchPeerDashboard(peer, forceQuota, fallbackKey)
		if dec != nil {
			qCopy := dec.Quota
			if reach && !stale && !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() &&
				strings.EqualFold(strings.TrimSpace(qCopy.Status), "ok") && strings.TrimSpace(qCopy.Error) == "" {
				if updatedAt := parseQuotaUpdatedAt(qCopy.UpdatedAt); !updatedAt.IsZero() {
					clearPeerQuotaErrorSeen(peer.ID)
					GlobalAccountManager.ClearQuotaSyncAuthErrorIfFresh(peer.ID, updatedAt)
				}
			}
			return &qCopy, reach, em
		}
		return nil, reach, em
	}
	errStr := "peer unreachable"
	if err != nil {
		errStr = err.Error()
	}
	return nil, false, errStr
}

func mergeWindowAggregates(wins []WindowAggregate) WindowAggregate {
	if len(wins) == 0 {
		return WindowAggregate{Models: []ModelAggregate{}}
	}
	if len(wins) == 1 {
		return wins[0]
	}

	var out WindowAggregate
	var ttftWeightedSum int64
	var ttftSteps int64
	var tpsWeightedSum float64
	var decTpsWeightedSum float64
	var tpsOutTok int64
	var decTpsOutTok int64

	byModel := make(map[string]*ModelAggregate)
	var modelOrder []string
	modelTtftSum := make(map[string]int64)
	modelTtftSteps := make(map[string]int64)
	modelTpsSum := make(map[string]float64)
	modelTpsOut := make(map[string]int64)
	modelDecSum := make(map[string]float64)
	modelDecOut := make(map[string]int64)

	out.Idle = true
	for _, w := range wins {
		if out.Start == "" || (w.Start != "" && w.Start < out.Start) {
			out.Start = w.Start
		}
		if out.Reset == "" || (w.Reset != "" && w.Reset < out.Reset) {
			out.Reset = w.Reset
		}
		if !w.Idle {
			out.Idle = false
		}
		out.StepsCount += w.StepsCount
		out.WslSteps += w.WslSteps
		out.WinSteps += w.WinSteps
		out.ClaudeGwSteps += w.ClaudeGwSteps
		out.WslHostSteps += w.WslHostSteps
		out.HitSteps += w.HitSteps
		out.Hits99 += w.Hits99
		out.ThinkingStepsCount += w.ThinkingStepsCount
		out.RawIn += w.RawIn
		out.RawCr += w.RawCr
		out.AlignedIn += w.AlignedIn
		out.AlignedCr += w.AlignedCr
		out.TotalPromptTokens += w.TotalPromptTokens
		out.OutTok += w.OutTok
		out.ThTok += w.ThTok
		out.InputCostUsd += w.InputCostUsd
		out.CacheCostUsd += w.CacheCostUsd
		out.OutputCostUsd += w.OutputCostUsd
		out.ThinkCostUsd += w.ThinkCostUsd
		out.CostUsd += w.CostUsd
		out.WslCostUsd += w.WslCostUsd
		out.WinCostUsd += w.WinCostUsd
		out.ClaudeGwCostUsd += w.ClaudeGwCostUsd
		out.WslHostCostUsd += w.WslHostCostUsd
		out.Base1xCostUsd += w.Base1xCostUsd
		out.NoCacheCostUsd += w.NoCacheCostUsd
		out.SavedUsd += w.SavedUsd
		out.GeminiPoolCostUsd += w.GeminiPoolCostUsd
		out.ThirdPoolCostUsd += w.ThirdPoolCostUsd

		if w.AvgTtftMs > 0 && w.StepsCount > 0 {
			ttftWeightedSum += int64(w.AvgTtftMs) * int64(w.StepsCount)
			ttftSteps += int64(w.StepsCount)
		}
		weightTok := w.OutTok
		if weightTok <= 0 {
			weightTok = int64(w.StepsCount)
		}
		if w.AvgTps > 0 && weightTok > 0 {
			tpsWeightedSum += w.AvgTps * float64(weightTok)
			tpsOutTok += weightTok
		}
		if w.AvgDecodeTps > 0 && weightTok > 0 {
			decTpsWeightedSum += w.AvgDecodeTps * float64(weightTok)
			decTpsOutTok += weightTok
		}

		for _, m := range w.Models {
			if m.ModelID == "" {
				continue
			}
			aggM := byModel[m.ModelID]
			if aggM == nil {
				cp := m
				cp.Tiers = make(map[string]int)
				cp.ServedVariantCounts = make(map[string]int)
				cp.ServedVariants = nil
				cp.Steps = 0
				cp.ClaudeGwSteps = 0
				cp.RawIn = 0
				cp.RawCr = 0
				cp.OutTok = 0
				cp.ThTok = 0
				cp.CostUsd = 0
				cp.SavedUsd = 0
				cp.SteadySteps = 0
				cp.SteadyHits = 0
				cp.MissResendUsd = 0
				cp.ServedMismatch = 0
				byModel[m.ModelID] = &cp
				modelOrder = append(modelOrder, m.ModelID)
				aggM = &cp
			}
			aggM.Steps += m.Steps
			aggM.ClaudeGwSteps += m.ClaudeGwSteps
			aggM.RawIn += m.RawIn
			aggM.RawCr += m.RawCr
			aggM.OutTok += m.OutTok
			aggM.ThTok += m.ThTok
			aggM.CostUsd += m.CostUsd
			aggM.SavedUsd += m.SavedUsd
			aggM.SteadySteps += m.SteadySteps
			aggM.SteadyHits += m.SteadyHits
			aggM.MissResendUsd += m.MissResendUsd
			aggM.ServedMismatch += m.ServedMismatch
			for tk, tv := range m.Tiers {
				aggM.Tiers[tk] += tv
			}
			if len(m.ServedVariantCounts) > 0 {
				for vk, vv := range m.ServedVariantCounts {
					aggM.ServedVariantCounts[vk] += vv
				}
			} else if len(m.ServedVariants) == 1 {
				aggM.ServedVariantCounts[m.ServedVariants[0]] += max(1, m.ServedMismatch)
			} else {
				for _, vk := range m.ServedVariants {
					aggM.ServedVariantCounts[vk] += 1
				}
			}
			if m.AvgTtftMs > 0 && m.Steps > 0 {
				modelTtftSum[m.ModelID] += int64(m.AvgTtftMs) * int64(m.Steps)
				modelTtftSteps[m.ModelID] += int64(m.Steps)
			}
			mWeight := m.OutTok
			if mWeight <= 0 {
				mWeight = int64(m.Steps)
			}
			if m.AvgTps > 0 && mWeight > 0 {
				modelTpsSum[m.ModelID] += m.AvgTps * float64(mWeight)
				modelTpsOut[m.ModelID] += mWeight
			}
			if m.AvgDecodeTps > 0 && mWeight > 0 {
				modelDecSum[m.ModelID] += m.AvgDecodeTps * float64(mWeight)
				modelDecOut[m.ModelID] += mWeight
			}
		}
	}

	if out.RawIn+out.RawCr > 0 {
		out.RawHitRate = roundTo(float64(out.RawCr)/float64(out.RawIn+out.RawCr)*100, 2)
	}
	if out.AlignedIn+out.AlignedCr > 0 {
		out.AlignedHitRate = roundTo(float64(out.AlignedCr)/float64(out.AlignedIn+out.AlignedCr)*100, 2)
	}
	if ttftSteps > 0 {
		out.AvgTtftMs = int(ttftWeightedSum / ttftSteps)
	}
	if tpsOutTok > 0 {
		out.AvgTps = roundTo(tpsWeightedSum/float64(tpsOutTok), 1)
	}
	if decTpsOutTok > 0 {
		out.AvgDecodeTps = roundTo(decTpsWeightedSum/float64(decTpsOutTok), 1)
	}

	out.InputCostUsd = roundTo(out.InputCostUsd, 4)
	out.CacheCostUsd = roundTo(out.CacheCostUsd, 4)
	out.OutputCostUsd = roundTo(out.OutputCostUsd, 4)
	out.ThinkCostUsd = roundTo(out.ThinkCostUsd, 4)
	out.CostUsd = roundTo(out.CostUsd, 4)
	out.WslCostUsd = roundTo(out.WslCostUsd, 4)
	out.WinCostUsd = roundTo(out.WinCostUsd, 4)
	out.ClaudeGwCostUsd = roundTo(out.ClaudeGwCostUsd, 4)
	out.WslHostCostUsd = roundTo(out.WslHostCostUsd, 4)
	out.Base1xCostUsd = roundTo(out.Base1xCostUsd, 4)
	out.NoCacheCostUsd = roundTo(out.NoCacheCostUsd, 4)
	out.SavedUsd = roundTo(out.SavedUsd, 4)
	out.GeminiPoolCostUsd = roundTo(out.GeminiPoolCostUsd, 4)
	out.ThirdPoolCostUsd = roundTo(out.ThirdPoolCostUsd, 4)

	out.Models = make([]ModelAggregate, 0, len(modelOrder))
	for _, mid := range modelOrder {
		m := byModel[mid]
		if m.RawIn+m.RawCr > 0 {
			m.HitRate = roundTo(float64(m.RawCr)/float64(m.RawIn+m.RawCr)*100, 2)
		}
		if m.SteadySteps > 0 {
			m.SteadyHitRate = roundTo(float64(m.SteadyHits)/float64(m.SteadySteps)*100, 1)
		}
		if modelTtftSteps[mid] > 0 {
			m.AvgTtftMs = int(modelTtftSum[mid] / modelTtftSteps[mid])
		}
		if modelTpsOut[mid] > 0 {
			m.AvgTps = roundTo(modelTpsSum[mid]/float64(modelTpsOut[mid]), 1)
		}
		if modelDecOut[mid] > 0 {
			m.AvgDecodeTps = roundTo(modelDecSum[mid]/float64(modelDecOut[mid]), 1)
		}
		m.CostUsd = roundTo(m.CostUsd, 4)
		m.SavedUsd = roundTo(m.SavedUsd, 4)
		m.MissResendUsd = roundTo(m.MissResendUsd, 4)
		if len(m.ServedVariantCounts) > 0 {
			vars := make([]string, 0, len(m.ServedVariantCounts))
			for v := range m.ServedVariantCounts {
				vars = append(vars, v)
			}
			sort.Strings(vars)
			m.ServedVariants = vars
		}
		out.Models = append(out.Models, *m)
	}
	sort.SliceStable(out.Models, func(i, j int) bool {
		if out.Models[i].CostUsd != out.Models[j].CostUsd {
			return out.Models[i].CostUsd > out.Models[j].CostUsd
		}
		return out.Models[i].Steps > out.Models[j].Steps
	})
	return out
}

func mapInt64(m map[string]any, key string) int64 {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	case json.Number:
		n, _ := v.Int64()
		return n
	}
	return 0
}

// BuildFederatedDashboardPayload returns the primary dashboard payload enriched with all configured
// AGY_DASHBOARD_PEERS instances. Each peer retains its own quota snapshot in instances[*], while
// windows, liveSessions, gatewayTurns, recentDbSteps, cacheWarnings, and canaryRoutes are merged
// across all reachable instances with instanceId / instanceLabel attribution.
func BuildFederatedDashboardPayload(gw *GatewayServer, forceQuota bool) map[string]any {
	snap := gwcfg.Current()
	primDisabled := primaryAccountDisabled()

	// Short-circuit primary dashboard assembly in O(1) when primary is disabled; otherwise
	// run self BuildDashboardPayload concurrently with peer fetches so a slow Primary never
	// blocks child workers from refreshing.
	var self map[string]any
	var selfWg sync.WaitGroup
	if primDisabled {
		self = buildDisabledPrimaryDashboardSkeleton()
	} else {
		selfWg.Add(1)
		go func() {
			defer selfWg.Done()
			self = BuildDashboardPayload(gw, forceQuota)
		}()
	}

	// On manual refresh (forceQuota), trigger cold enabled authenticated non-primary worker warmup
	// asynchronously so HTTP /api/dashboard?refresh=1 returns immediately without blocking.
	// Hard-mute warmup when pool is halted or an account is tos_tripped / verification_required.
	poolHalted := GlobalAccountManager != nil && GlobalAccountManager.GetPoolHaltState().Halted
	if forceQuota && !poolHalted && !isChildAccountWorker() && !testing.Testing() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		nowWarm := time.Now()
		accs := GlobalAccountManager.ListAccounts()
		var coldIDs []string
		for _, acc := range accs {
			if acc.Primary || !acc.Enabled || !GlobalAccountManager.HasOAuthToken(acc.ID) {
				continue
			}
			if blocked, bState, _, _ := GlobalAccountManager.isAccountHardBlocked(acc.ID, nowWarm); blocked &&
				(bState == "tos_tripped" || bState == "verification_required") {
				continue
			}
			if running, _, dashPort := GlobalAccountManager.IsWorkerRunning(acc.ID); !running || dashPort <= 0 {
				if GlobalAccountManager.shouldTriggerWorkerWarmup(acc.ID, manualQuotaRefreshDebounce) {
					coldIDs = append(coldIDs, acc.ID)
				}
			}
		}
		if len(coldIDs) > 0 {
			go func(ids []string) {
				warmCtx, warmCancel := context.WithTimeout(context.Background(), 12*time.Second)
				defer warmCancel()
				var warmWg sync.WaitGroup
				for _, id := range ids {
					warmWg.Add(1)
					go func(accID string) {
						defer warmWg.Done()
						_ = GlobalAccountManager.EnsureAccountWorkerRunningWithContext(warmCtx, accID)
					}(id)
				}
				warmWg.Wait()
			}(coldIDs)
		}
	}

	managedPeers, unauthInstances := GlobalAccountManager.ManagedPeersForDashboard()
	seenPeer := make(map[string]bool)
	var peers []gwcfg.DashboardPeerConfig
	for _, p := range managedPeers {
		if p.ID != "" && !seenPeer[p.ID] {
			seenPeer[p.ID] = true
			peers = append(peers, p)
		}
	}
	for _, p := range snap.DashboardPeers {
		if p.ID != "" && !seenPeer[p.ID] {
			seenPeer[p.ID] = true
			peers = append(peers, p)
		}
	}

	type peerResult struct {
		cfg       gwcfg.DashboardPeerConfig
		decoded   *peerDashboardDecoded
		reachable bool
		stale     bool
		fetchedAt string
		errMsg    string
	}
	results := make([]peerResult, len(peers))
	if len(peers) > 0 {
		fallbackKey := defaultPeerAPIKey(snap)
		nowPeer := time.Now()
		var peerWg sync.WaitGroup
		for i, p := range peers {
			peerForce := forceQuota && !poolHalted
			if peerForce && GlobalAccountManager != nil {
				if blocked, bState, _, _ := GlobalAccountManager.isAccountHardBlocked(p.ID, nowPeer); blocked &&
					(bState == "tos_tripped" || bState == "verification_required") {
					peerForce = false
				}
			}
			peerWg.Add(1)
			go func(idx int, peer gwcfg.DashboardPeerConfig, doForce bool) {
				defer peerWg.Done()
				dec, reach, st, fat, em := fetchPeerDashboard(peer, doForce, fallbackKey)
				results[idx] = peerResult{
					cfg:       peer,
					decoded:   dec,
					reachable: reach,
					stale:     st,
					fetchedAt: fat,
					errMsg:    em,
				}
			}(i, p, peerForce)
		}
		peerWg.Wait()
	}

	selfWg.Wait()

	selfID := snap.InstanceID
	selfLabel := snap.InstanceLabel
	if !isChildAccountWorker() {
		if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok && prim.ID != "" {
			if selfID == "" || selfID == "primary" || selfID == prim.ID {
				selfID = prim.ID
				if strings.TrimSpace(prim.Label) != "" {
					selfLabel = prim.Label
				}
			}
		}
	}

	selfGw, _ := self["gateway"].(map[string]any)
	selfGw = cloneGatewayMapWithInstance(selfGw, selfID, selfLabel)
	self["gateway"] = selfGw

	selfLive, _ := self["liveSessions"].([]map[string]any)
	selfLive = cloneMapListWithInstance(selfLive, selfID, selfLabel)
	self["liveSessions"] = selfLive

	selfTurns, _ := self["gatewayTurns"].([]map[string]any)
	selfTurns = cloneMapListWithInstance(selfTurns, selfID, selfLabel)
	self["gatewayTurns"] = selfTurns

	selfSteps, _ := self["recentDbSteps"].([]map[string]any)
	selfSteps = cloneMapListWithInstance(selfSteps, selfID, selfLabel)
	self["recentDbSteps"] = selfSteps

	selfCanary, _ := self["canaryRoutes"].([]map[string]any)
	selfCanary = cloneMapListWithInstance(selfCanary, selfID, selfLabel)
	self["canaryRoutes"] = selfCanary

	selfWarn, _ := self["cacheWarnings"].([]map[string]any)
	selfWarn = cloneMapListWithInstance(selfWarn, selfID, selfLabel)
	self["cacheWarnings"] = selfWarn

	selfBurnAnomalies, _ := self["quotaBurnAnomalies"].([]map[string]any)
	if isAccountBurnAnomalyIgnored(selfID) {
		selfBurnAnomalies = []map[string]any{}
		if sq, okQ := self["quota"].(QuotaSnapshot); okQ && sq.Deduction != nil {
			dCopy := *sq.Deduction
			dCopy.BurnAnomaly5h = nil
			dCopy.BurnAnomalyWeekly = nil
			sq.Deduction = &dCopy
			self["quota"] = sq
		}
	} else if len(selfBurnAnomalies) == 0 {
		if sq, okQ := self["quota"].(QuotaSnapshot); okQ {
			selfBurnAnomalies = collectQuotaBurnAnomalies(selfID, selfLabel, sq)
		}
	} else {
		selfBurnAnomalies = cloneBurnAnomaliesWithAccount(selfBurnAnomalies, selfID, selfLabel)
	}
	self["quotaBurnAnomalies"] = selfBurnAnomalies

	selfWins, _ := self["windows"].(map[string]WindowAggregate)
	nowIso, _ := self["now"].(string)

	selfInst := map[string]any{
		"id":            selfID,
		"label":         selfLabel,
		"self":          true,
		"reachable":     true,
		"stale":         false,
		"error":         "",
		"fetchedAt":     nowIso,
		"gateway":       selfGw,
		"quota":         self["quota"],
		"windows":       selfWins,
		"canaryRoutes":  selfCanary,
		"cacheWarnings": selfWarn,
	}
	if primDisabled {
		selfInst["disabled"] = true
		selfInst["error"] = "账号已停用"
	}

	enrichInstancesWithScheduling := func(instList []map[string]any, globalLive, globalLogical, globalHibernated int) map[string]any {
		if isChildAccountWorker() || !GlobalAccountManager.HasConfiguredAccounts() {
			return nil
		}
		now := time.Now()
		accs := GlobalAccountManager.ListAccounts()
		accByID := make(map[string]AccountProfile, len(accs))
		for _, a := range accs {
			accByID[a.ID] = a
		}
		rCfg := GlobalAccountManager.GetRoutingConfig()
		ttl := GlobalAccountManager.stickyTTL()
		GlobalAccountManager.stickyMu.Lock()
		totalSticky, stickyByAcc := GlobalAccountManager.stickyLRU.snapshotCounts(now, ttl)
		GlobalAccountManager.stickyMu.Unlock()
		healthByID := GlobalAccountManager.SnapshotHealthViews(accs, stickyByAcc, now)
		var totalInFlight int64
		healthyCnt := 0
		enabledCnt := 0
		for _, a := range accs {
			hv := healthByID[a.ID]
			totalInFlight += hv.InFlight
			if a.Enabled {
				enabledCnt++
				if hv.State == "healthy" {
					healthyCnt++
				}
			}
		}
		for _, inst := range instList {
			idStr, _ := inst["id"].(string)
			if a, ok := accByID[idStr]; ok {
				hv := healthByID[a.ID]
				inst["schedState"] = a.EffectiveSchedState()
				inst["role"] = a.EffectiveRole()
				inst["isActiveTarget"] = rCfg.ActiveAccountID != "" && rCfg.ActiveAccountID == a.ID
				inst["priority"] = a.EffectivePriority()
				inst["weight"] = a.EffectiveWeight()
				inst["groups"] = a.Groups
				inst["notes"] = a.Notes
				inst["ignoreBurnAnomaly"] = a.IgnoreBurnAnomaly
				inst["allowedModels"] = a.AllowedModels
				inst["allowedModelsCount"] = len(a.AllowedModels)
				inst["boundKeyCount"] = len(a.BoundKeys)
				inst["boundKeys"] = maskBoundKeysForDashboard(a.BoundKeys)
				inst["health"] = hv
			}
		}
		gCap := GlobalAccountManager.EffectiveGlobalIdleTarget()
		gBurst := GlobalAccountManager.EffectiveGlobalBurstMaxLiveWorkers()
		totalMaxLiveWorkers, effectiveMaxLiveWorkers, estPeakRssMB, hostMemLimitMB := computeEffectivePoolMemoryBudget(accs, gCap)
		memStat := readCgroupMemoryStatus()
		govSnap := GlobalAccountManager.SnapshotGlobalMemory()
		gMax := gCap
		if gMax <= 0 {
			gMax = totalMaxLiveWorkers
		}
		if globalLive == 0 && globalLogical == 0 && globalHibernated == 0 &&
			govSnap.UpdatedAt.After(time.Time{}) && time.Since(govSnap.UpdatedAt) < 15*time.Second {
			globalLive = govSnap.GlobalLiveWorkers
			globalLogical = govSnap.GlobalLogicalSessions
			globalHibernated = govSnap.GlobalHibernatedSessions
		}
		poolHalt := GlobalAccountManager.GetPoolHaltState()
		return map[string]any{
			"routing":  rCfg.ForAPI(),
			"groups":   sanitizeGroupsForDashboard(GlobalAccountManager.ListGroups()),
			"poolHalt": poolHalt,
			"poolStats": map[string]any{
				"poolHalted":                poolHalt.Halted,
				"poolHaltReason":            poolHalt.Reason,
				"totalAccounts":             len(accs),
				"enabledAccounts":           enabledCnt,
				"healthyAccounts":           healthyCnt,
				"totalInFlight":             totalInFlight,
				"stickySessions":            totalSticky,
				"stickyMaxEntries":          rCfg.StickyMaxEntries,
				"totalMaxLiveWorkers":       totalMaxLiveWorkers,
				"effectiveMaxLiveWorkers":   effectiveMaxLiveWorkers,
				"estPeakRssMB":              estPeakRssMB,
				"hostMemLimitMB":            hostMemLimitMB,
				"globalLiveWorkers":         globalLive,
				"globalMaxLiveWorkers":      gMax,
				"globalIdleTarget":          gCap,
				"globalBurstMaxLiveWorkers": gBurst,
				"globalLogicalSessions":     globalLogical,
				"globalHibernatedSessions":  globalHibernated,
				"cgroupWorkingSetBytes":     memStat.WorkingSetBytes,
				"cgroupAnonBytes":           memStat.AnonBytes,
				"cgroupFileBytes":           memStat.FileBytes,
				"cgroupLimitBytes":          memStat.LimitBytes,
				"cgroupUsagePct":            roundTo(memStat.UsagePct, 2),
				"monitorTrips":              MonitorTripSnapshot(now),
				"monitorBudgets":            SnapshotMonitorBudgetsForAccounts(accs, now),
			},
		}
	}

	if len(peers) == 0 && len(unauthInstances) == 0 {
		if primDisabled {
			selfGw["maxLiveWorkers"] = 0
			selfGw["maxConcurrentPrompts"] = 0
			selfGw["engineAlive"] = false
			selfGw["binarySwitchPending"] = false
			selfGw["agentModeSwitchPending"] = false
		}
		instList := []map[string]any{selfInst}
		selfLiveW := int(mapInt64(selfGw, "globalLiveWorkers"))
		selfLogical := int(mapInt64(selfGw, "globalLogicalSessions"))
		selfHib := int(mapInt64(selfGw, "globalHibernatedSessions"))
		if pr := enrichInstancesWithScheduling(instList, selfLiveW, selfLogical, selfHib); pr != nil {
			self["poolRouting"] = pr
		}
		if !isChildAccountWorker() {
			self["piUltra"] = GlobalPiUltraManager.StatusSnapshot()
		}
		self["instances"] = instList
		return self
	}

	instances := make([]map[string]any, 0, 1+len(peers))
	instances = append(instances, selfInst)

	winKeys := []string{"window5h", "windowWeekly", "rolling5h", "rolling7d", "last24h", "allTime"}
	winsByKey := make(map[string][]WindowAggregate, len(winKeys))
	mergedLive := []map[string]any{}
	mergedTurns := []map[string]any{}
	mergedSteps := []map[string]any{}
	mergedCanary := []map[string]any{}
	mergedWarn := []map[string]any{}
	mergedBurnAnomalies := []map[string]any{}

	totalActive := 0
	totalMaxWorkers := 0
	totalMaxPrompts := 0
	totalGlobalLiveWorkers := 0
	totalGlobalLogical := 0
	totalGlobalHibernated := 0
	anyTosTripped := false
	tosReason := ""
	selfEngineAlive := false
	anyEngineAlive := false
	anySwitchPending := false
	anyModeSwitchPending := false
	peerActiveAgentMode := ""
	peerAgentModePriority := 0
	var promotedPeerQuota *QuotaSnapshot
	if !primDisabled {
		for _, k := range winKeys {
			if w, ok := selfWins[k]; ok {
				winsByKey[k] = append(winsByKey[k], w)
			}
		}
		mergedLive = append(mergedLive, selfLive...)
		mergedTurns = append(mergedTurns, selfTurns...)
		mergedSteps = append(mergedSteps, selfSteps...)
		mergedCanary = append(mergedCanary, selfCanary...)
		mergedWarn = append(mergedWarn, selfWarn...)
		mergedBurnAnomalies = append(mergedBurnAnomalies, selfBurnAnomalies...)
		totalActive = len(selfLive)
		totalMaxWorkers = int(mapInt64(selfGw, "maxLiveWorkers"))
		totalMaxPrompts = int(mapInt64(selfGw, "maxConcurrentPrompts"))
		totalGlobalLiveWorkers = int(mapInt64(selfGw, "globalLiveWorkers"))
		totalGlobalLogical = int(mapInt64(selfGw, "globalLogicalSessions"))
		totalGlobalHibernated = int(mapInt64(selfGw, "globalHibernatedSessions"))
		anyTosTripped, _ = selfGw["tosTripped"].(bool)
		tosReason, _ = selfGw["tosTrippedReason"].(string)
		selfEngineAlive, _ = selfGw["engineAlive"].(bool)
		anyEngineAlive = selfEngineAlive
		anySwitchPending, _ = selfGw["binarySwitchPending"].(bool)
		anyModeSwitchPending, _ = selfGw["agentModeSwitchPending"].(bool)
	}

	for _, res := range results {
		pID := res.cfg.ID
		pLabel := res.cfg.Label
		if res.decoded == nil {
			instances = append(instances, map[string]any{
				"id":        pID,
				"label":     pLabel,
				"self":      false,
				"reachable": false,
				"stale":     false,
				"error":     res.errMsg,
				"fetchedAt": "",
				"gateway": map[string]any{
					"instanceId":          pID,
					"instanceLabel":       pLabel,
					"activeSessionsCount": 0,
					"maxLiveWorkers":      0,
				},
				"quota": QuotaSnapshot{
					Status: "error",
					Error:  res.errMsg,
				},
				"windows":       map[string]WindowAggregate{},
				"canaryRoutes":  []map[string]any{},
				"cacheWarnings": []map[string]any{},
			})
			continue
		}

		pGw := cloneGatewayMapWithInstance(res.decoded.Gateway, pID, pLabel)
		pLive := cloneMapListWithInstance(res.decoded.LiveSessions, pID, pLabel)
		pTurns := cloneMapListWithInstance(res.decoded.GatewayTurns, pID, pLabel)
		pSteps := cloneMapListWithInstance(res.decoded.RecentDbSteps, pID, pLabel)
		pCanary := cloneMapListWithInstance(res.decoded.CanaryRoutes, pID, pLabel)
		pWarn := cloneMapListWithInstance(res.decoded.CacheWarnings, pID, pLabel)

		peerQuota := cloneQuotaSnapshot(res.decoded.Quota)
		if !res.reachable || res.stale {
			peerQuota.Refreshing = false
		}

		if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
			if res.reachable && !res.stale && strings.EqualFold(strings.TrimSpace(peerQuota.Status), "ok") && strings.TrimSpace(peerQuota.Error) == "" {
				clearPeerQuotaErrorSeen(pID)
				if updatedAt := parseQuotaUpdatedAt(peerQuota.UpdatedAt); !updatedAt.IsZero() {
					GlobalAccountManager.ClearQuotaSyncAuthErrorIfFresh(pID, updatedAt)
				}
			} else if peerQuota.Error != "" && shouldRecordPeerQuotaError(pID, peerQuota) {
				GlobalAccountManager.RecordQuotaSyncOutcome(pID, peerQuota.Error)
			}
			if res.decoded.Health != nil && (res.decoded.Health.VerificationRequired || res.decoded.Health.State == "verification_required") {
				vMsg := strings.TrimSpace(res.decoded.Health.VerificationReason)
				if vMsg == "" {
					vMsg = strings.TrimSpace(res.decoded.Health.CooldownReason)
				}
				if vMsg == "" {
					vMsg = "VALIDATION_REQUIRED"
				} else if !isVerificationRequiredMessage(vMsg) {
					vMsg = "VALIDATION_REQUIRED: " + vMsg
				}
				safeVURL := acp.ExtractVerificationURL(res.decoded.Health.VerificationURL)
				if safeVURL != "" && !strings.Contains(vMsg, safeVURL) {
					vMsg += " " + safeVURL
				}
				GlobalAccountManager.RecordQuotaSyncOutcome(pID, vMsg)
			}
			if tripped, _ := pGw["tosTripped"].(bool); tripped {
				r, _ := pGw["tosTrippedReason"].(string)
				GlobalAccountManager.RecordQuotaSyncOutcome(pID, "tos_circuit_breaker: "+r)
			}
			if accCfg, ok := GlobalAccountManager.GetAccount(pID); ok {
				if ov := normalizePlanTierHint(accCfg.PlanTierOverride); ov != "" {
					peerQuota.PlanTier = ov
					peerQuota.PlanLabel = planLabelForTier(ov)
					if ov == "ultra_5x" {
						if d := peerQuota.Deduction; d != nil && (d.Cap5hUsd > 0 || d.CapWeeklyUsd > 0) {
							d.Cap5hUsd, d.CapWeeklyUsd = 0, 0
							d.PoolUsed5hUsd, d.PoolRem5hUsd = nil, nil
							d.PoolUsedWeeklyUsd, d.PoolRemWeeklyUsd = nil, nil
							d.EffectiveRemUsd = nil
							d.Rem5hTokensAt99PctCache, d.Rem5hTokensAt0PctCache = nil, nil
							d.RemWeeklyTokensAt99PctCache, d.RemWeeklyTokensAt0PctCache = nil, nil
							d.RemEffectiveTokensAt99PctCache, d.RemEffectiveTokensAt0PctCache = nil, nil
							d.BurnAnomaly5h, d.BurnAnomalyWeekly = nil, nil
						}
						if tp := peerQuota.ThirdPartyPool; tp != nil && (tp.Cap5hUsd > 0 || tp.CapWeeklyUsd > 0) {
							tp.Cap5hUsd, tp.CapWeeklyUsd = 0, 0
							tp.PoolUsed5hUsd, tp.PoolRem5hUsd = nil, nil
							tp.PoolUsedWeeklyUsd, tp.PoolRemWeeklyUsd = nil, nil
							tp.EffectiveRemUsd = nil
							tp.RemEffectiveTokensAt99PctCache, tp.RemEffectiveTokensAt0PctCache = nil, nil
						}
					}
				}
			}
			if len(peerQuota.Groups) > 0 {
				if tier := normalizePlanTierHint(peerQuota.PlanTier); tier != "" {
					GlobalAccountManager.SetAccountPlanTierHint(pID, tier)
				}
			}
			SyncMonitorBudgetFromQuota(pID, &peerQuota, time.Now())
		}

		peerIgnoredBurn := isAccountBurnAnomalyIgnored(pID)
		if peerIgnoredBurn && peerQuota.Deduction != nil {
			peerQuota.Deduction.BurnAnomaly5h = nil
			peerQuota.Deduction.BurnAnomalyWeekly = nil
		}
		if primDisabled && promotedPeerQuota == nil && res.reachable {
			qCopy := cloneQuotaSnapshot(peerQuota)
			promotedPeerQuota = &qCopy
		}

		peerInst := map[string]any{
			"id":            pID,
			"label":         pLabel,
			"self":          false,
			"reachable":     res.reachable,
			"stale":         res.stale,
			"error":         res.errMsg,
			"fetchedAt":     res.fetchedAt,
			"gateway":       pGw,
			"quota":         peerQuota,
			"windows":       cloneWindowMap(res.decoded.Windows),
			"canaryRoutes":  pCanary,
			"cacheWarnings": pWarn,
		}
		if res.decoded.Health != nil {
			sanitizedHealth := *res.decoded.Health
			sanitizedHealth.VerificationURL = acp.ExtractVerificationURL(sanitizedHealth.VerificationURL)
			peerInst["health"] = sanitizedHealth
		}
		instances = append(instances, peerInst)

		for _, k := range winKeys {
			if w, ok := res.decoded.Windows[k]; ok {
				winsByKey[k] = append(winsByKey[k], w)
			}
		}
		mergedLive = append(mergedLive, pLive...)
		mergedTurns = append(mergedTurns, pTurns...)
		mergedSteps = append(mergedSteps, pSteps...)
		mergedCanary = append(mergedCanary, pCanary...)
		mergedWarn = append(mergedWarn, pWarn...)
		if !peerIgnoredBurn {
			pAnomalies := cloneBurnAnomaliesWithAccount(res.decoded.QuotaBurnAnomalies, pID, pLabel)
			if len(pAnomalies) == 0 {
				pAnomalies = collectQuotaBurnAnomalies(pID, pLabel, peerQuota)
			}
			mergedBurnAnomalies = append(mergedBurnAnomalies, pAnomalies...)
		}

		totalActive += len(pLive)
		totalMaxWorkers += int(mapInt64(pGw, "maxLiveWorkers"))
		totalMaxPrompts += int(mapInt64(pGw, "maxConcurrentPrompts"))
		pLiveW := int(mapInt64(pGw, "globalLiveWorkers"))
		if pLiveW == 0 && len(pLive) > 0 {
			pLiveW = len(pLive)
		}
		totalGlobalLiveWorkers += pLiveW
		totalGlobalLogical += int(mapInt64(pGw, "globalLogicalSessions"))
		totalGlobalHibernated += int(mapInt64(pGw, "globalHibernatedSessions"))
		pAlive, _ := pGw["engineAlive"].(bool)
		if pAlive {
			anyEngineAlive = true
		}
		if sp, _ := pGw["binarySwitchPending"].(bool); sp {
			anySwitchPending = true
		}
		pModePending, _ := pGw["agentModeSwitchPending"].(bool)
		if pModePending {
			anyModeSwitchPending = true
		}
		if pm, _ := pGw["agentMode"].(string); pm != "" {
			prio := 0
			switch {
			case pModePending && pAlive:
				prio = 3
			case pAlive:
				prio = 2
			case res.reachable:
				prio = 1
			}
			if prio > peerAgentModePriority {
				peerAgentModePriority = prio
				peerActiveAgentMode = pm
			}
		}
		if tripped, _ := pGw["tosTripped"].(bool); tripped && !anyTosTripped {
			anyTosTripped = true
			if r, _ := pGw["tosTrippedReason"].(string); r != "" {
				tosReason = pLabel + ": " + r
			}
		}
	}
	for _, unauth := range unauthInstances {
		if uid, _ := unauth["id"].(string); uid != "" && !seenPeer[uid] {
			instances = append(instances, unauth)
		}
	}

	mergedWins := make(map[string]WindowAggregate, len(winKeys))
	for _, k := range winKeys {
		mergedWins[k] = mergeWindowAggregates(winsByKey[k])
	}

	sort.SliceStable(mergedTurns, func(i, j int) bool {
		ti := mapInt64(mergedTurns[i], "completedAtMs")
		tj := mapInt64(mergedTurns[j], "completedAtMs")
		if ti != tj {
			return ti > tj
		}
		si, _ := mergedTurns[i]["ts"].(string)
		sj, _ := mergedTurns[j]["ts"].(string)
		return si > sj
	})
	if len(mergedTurns) > maxMergedGatewayTurns {
		mergedTurns = mergedTurns[:maxMergedGatewayTurns]
	}

	sort.SliceStable(mergedSteps, func(i, j int) bool {
		si, _ := mergedSteps[i]["ts"].(string)
		sj, _ := mergedSteps[j]["ts"].(string)
		if si != sj {
			return si > sj
		}
		return mapInt64(mergedSteps[i], "stepIdx") > mapInt64(mergedSteps[j], "stepIdx")
	})
	if len(mergedSteps) > maxMergedRecentDbSteps {
		mergedSteps = mergedSteps[:maxMergedRecentDbSteps]
	}

	sortBurnAnomalies(mergedBurnAnomalies)
	aggGw := cloneGatewayMapWithInstance(selfGw, selfID, selfLabel)
	aggGw["activeSessionsCount"] = totalActive
	aggGw["maxLiveWorkers"] = totalMaxWorkers
	aggGw["maxConcurrentPrompts"] = totalMaxPrompts
	aggGw["tosTripped"] = anyTosTripped
	aggGw["tosTrippedReason"] = tosReason
	poolHalt := CurrentPoolHaltState()
	aggGw["poolHalted"] = poolHalt.Halted
	aggGw["poolHaltReason"] = poolHalt.Reason
	aggGw["poolHalt"] = poolHalt
	aggGw["engineAlive"] = anyEngineAlive
	aggGw["binarySwitchPending"] = anySwitchPending
	aggGw["agentModeSwitchPending"] = anyModeSwitchPending
	if peerActiveAgentMode != "" && (primDisabled || (!selfEngineAlive && (anyModeSwitchPending || peerActiveAgentMode != ""))) {
		aggGw["agentMode"] = peerActiveAgentMode
	}

	memStat := readCgroupMemoryStatus()
	gIdle := effectiveGlobalIdleTarget()
	gBurst := effectiveGlobalBurstMaxLiveWorkers()
	if !isChildAccountWorker() && GlobalAccountManager != nil {
		gIdle = GlobalAccountManager.EffectiveGlobalIdleTarget()
		gBurst = GlobalAccountManager.EffectiveGlobalBurstMaxLiveWorkers()
	}
	gMax := gIdle
	if gMax <= 0 {
		gMax = totalMaxWorkers
	}
	aggGw["globalLiveWorkers"] = totalGlobalLiveWorkers
	aggGw["globalMaxLiveWorkers"] = gMax
	aggGw["globalIdleTarget"] = gIdle
	aggGw["globalBurstMaxLiveWorkers"] = gBurst
	aggGw["globalLogicalSessions"] = totalGlobalLogical
	aggGw["globalHibernatedSessions"] = totalGlobalHibernated
	aggGw["cgroupWorkingSetBytes"] = memStat.WorkingSetBytes
	aggGw["cgroupAnonBytes"] = memStat.AnonBytes
	aggGw["cgroupFileBytes"] = memStat.FileBytes
	aggGw["cgroupLimitBytes"] = memStat.LimitBytes
	aggGw["cgroupUsagePct"] = roundTo(memStat.UsagePct, 2)

	out := make(map[string]any, len(self)+1)
	for k, v := range self {
		out[k] = v
	}
	if primDisabled && promotedPeerQuota != nil {
		out["quota"] = *promotedPeerQuota
	}
	out["gateway"] = aggGw
	out["windows"] = mergedWins
	out["liveSessions"] = mergedLive
	out["gatewayTurns"] = mergedTurns
	out["recentDbSteps"] = mergedSteps
	out["canaryRoutes"] = mergedCanary
	out["cacheWarnings"] = mergedWarn
	out["quotaBurnAnomalies"] = mergedBurnAnomalies
	if pr := enrichInstancesWithScheduling(instances, totalGlobalLiveWorkers, totalGlobalLogical, totalGlobalHibernated); pr != nil {
		out["poolRouting"] = pr
	}
	out["piUltra"] = GlobalPiUltraManager.StatusSnapshot()
	out["instances"] = instances
	return out
}
