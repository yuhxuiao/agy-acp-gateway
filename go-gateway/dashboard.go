package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"agy-acp-gateway-go/internal/acp"
	gwcfg "agy-acp-gateway-go/internal/config"
)

var (
	quotaRefreshing atomic.Bool
	lastGatewayTurn atomic.Int64
)

func NotifyGatewayTurnCompleted() {
	lastGatewayTurn.Store(time.Now().Unix())
}

// Quota is read via `<agy> -p /usage`; prefer the official CLI when present, else the patched binary
func quotaAgyBin() string {
	if v := gwcfg.Current().QuotaBin; v != "" {
		return v
	}
	if home, err := os.UserHomeDir(); err == nil {
		if p := filepath.Join(home, ".local", "bin", "agy"); fileExists(p) {
			return p
		}
	}
	return PatchedAgyBin
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

type QuotaBucket struct {
	ID                string  `json:"id"`
	Name              string  `json:"name"`
	Description       string  `json:"description,omitempty"`
	Window            string  `json:"window"`
	RemainingFraction float64 `json:"remainingFraction"`
	UsedFraction      float64 `json:"usedFraction"`
	ResetTime         string  `json:"resetTime"`
}

type QuotaGroup struct {
	Name        string        `json:"name"`
	Description string        `json:"description"`
	Buckets     []QuotaBucket `json:"buckets"`
}

// QuotaBurnAnomaly reports an unexplained divergence between official pool USD burn and local+monitor
// expected spend (e.g., upstream billing multiplier regression, weekly cap shrinkage, price shift, or
// unattributed external usage).
type QuotaBurnAnomaly struct {
	Kind             string  `json:"kind"`     // "multiplier_anomaly" | "weekly_cap_shrink" | "cap_or_price_shift" | "unattributed_burn"
	Severity         string  `json:"severity"` // "warn" | "critical"
	PoolUsedUsd      float64 `json:"poolUsedUsd"`
	ExpectedUsd      float64 `json:"expectedUsd"`
	Ratio            float64 `json:"ratio"`
	ImpliedCapUsd    float64 `json:"impliedCapUsd,omitempty"`
	NominalCapUsd    float64 `json:"nominalCapUsd,omitempty"`
	WindowRatio      float64 `json:"windowRatio,omitempty"`
	DeltaWindowRatio float64 `json:"deltaWindowRatio,omitempty"`
	ExpectedRatio    float64 `json:"expectedRatio,omitempty"`
	AgyVersion       string  `json:"agyVersion,omitempty"`
	Detail           string  `json:"detail,omitempty"`
}

// QuotaDeduction converts the official pool fractions into dollars and runnable tokens. The pool
// fields are nil whenever the matching official bucket is unknown (read failure, group not enabled
// or window missing), so the dashboard never presents an unknown quota as a full pool.
type QuotaDeduction struct {
	Cap5hUsd                       float64           `json:"cap5hUsd"`
	CapWeeklyUsd                   float64           `json:"capWeeklyUsd"`
	PoolUsed5hUsd                  *float64          `json:"poolUsed5hUsd"`
	PoolRem5hUsd                   *float64          `json:"poolRem5hUsd"`
	LocalWsl5hUsd                  float64           `json:"localWsl5hUsd"`
	LocalWin5hUsd                  float64           `json:"localWin5hUsd"`
	LocalClaudeGw5hUsd             float64           `json:"localClaudeGw5hUsd"`
	LocalWslHost5hUsd              float64           `json:"localWslHost5hUsd"`
	LocalTotal5hUsd                float64           `json:"localTotal5hUsd"`
	LocalSteps5h                   int               `json:"localSteps5h"`
	MonitorCalls5h                 int               `json:"monitorCalls5h,omitempty"`
	MonitorEscalated5h             int               `json:"monitorEscalated5h,omitempty"`
	MonitorEst5hUsd                float64           `json:"monitorEst5hUsd,omitempty"`
	BurnAnomaly5h                  *QuotaBurnAnomaly `json:"burnAnomaly5h,omitempty"`
	PoolUsedWeeklyUsd              *float64          `json:"poolUsedWeeklyUsd"`
	PoolRemWeeklyUsd               *float64          `json:"poolRemWeeklyUsd"`
	LocalWslWeeklyUsd              float64           `json:"localWslWeeklyUsd"`
	LocalWinWeeklyUsd              float64           `json:"localWinWeeklyUsd"`
	LocalClaudeGwWeeklyUsd         float64           `json:"localClaudeGwWeeklyUsd"`
	LocalWslHostWeeklyUsd          float64           `json:"localWslHostWeeklyUsd"`
	LocalTotalWeeklyUsd            float64           `json:"localTotalWeeklyUsd"`
	LocalStepsWeekly               int               `json:"localStepsWeekly"`
	MonitorCallsWeekly             int               `json:"monitorCallsWeekly,omitempty"`
	MonitorEscalatedWeekly         int               `json:"monitorEscalatedWeekly,omitempty"`
	MonitorEstWeeklyUsd            float64           `json:"monitorEstWeeklyUsd,omitempty"`
	BurnAnomalyWeekly              *QuotaBurnAnomaly `json:"burnAnomalyWeekly,omitempty"`
	ImpliedCap5hUsd                *float64          `json:"impliedCap5hUsd,omitempty"`
	ImpliedCapWeeklyUsd            *float64          `json:"impliedCapWeeklyUsd,omitempty"`
	WindowRatio5hToWeekly          *float64          `json:"windowRatio5hToWeekly,omitempty"`
	DeltaRatio5hToWeekly           *float64          `json:"deltaRatio5hToWeekly,omitempty"`
	DeltaImpliedCap5hUsd           *float64          `json:"deltaImpliedCap5hUsd,omitempty"`
	DeltaImpliedCapWeeklyUsd       *float64          `json:"deltaImpliedCapWeeklyUsd,omitempty"`
	ExpectedWindowRatio            float64           `json:"expectedWindowRatio,omitempty"`
	Rem5hTokensAt99PctCache        *int64            `json:"rem5hTokensAt99PctCache"`
	Rem5hTokensAt0PctCache         *int64            `json:"rem5hTokensAt0PctCache"`
	RemWeeklyTokensAt99PctCache    *int64            `json:"remWeeklyTokensAt99PctCache"`
	RemWeeklyTokensAt0PctCache     *int64            `json:"remWeeklyTokensAt0PctCache"`
	EffectiveRemUsd                *float64          `json:"effectiveRemUsd"`
	Bottleneck                     string            `json:"bottleneck,omitempty"`
	RemEffectiveTokensAt99PctCache *int64            `json:"remEffectiveTokensAt99PctCache"`
	RemEffectiveTokensAt0PctCache  *int64            `json:"remEffectiveTokensAt0PctCache"`

	// Quota-aligned spend cut off at quota.UpdatedAt (+small completion skew) so ImpliedCap*Usd,
	// evaluateQuotaDelta, and burn anomaly ratios compare numerator & denominator at the same
	// snapshot timestamp while LocalTotal*Usd / MonitorEst*Usd remain live up to now for UI display.
	localTotal5hAtQuotaUsd     float64 `json:"-"`
	localTotalWeeklyAtQuotaUsd float64 `json:"-"`
	hasLocalAtQuota            bool    `json:"-"`
	monitorEst5hAtQuotaUsd     float64 `json:"-"`
	monitorEstWeeklyAtQuotaUsd float64 `json:"-"`
	hasMonitorAtQuota          bool    `json:"-"`
}

// Pool quota states shown by the dashboard.
const (
	QuotaStateKnown      = "known"       // fresh official reading
	QuotaStateStale      = "stale"       // last good reading, older than quotaStaleAfter or followed by a failed refresh
	QuotaStateError      = "error"       // no reading at all (first /usage call failed)
	QuotaStateLoading    = "loading"     // initial background /usage refresh in flight
	QuotaStateNotEnabled = "not_enabled" // /usage answered but this model group (or every window) is absent
)

const quotaStaleAfter = 30 * time.Minute

// PoolQuotaState tells the dashboard how far the pool numbers can be trusted.
type PoolQuotaState struct {
	State     string `json:"state"`
	UpdatedAt string `json:"updatedAt,omitempty"`
	Error     string `json:"error,omitempty"`
}

type ExtraPoolQuota struct {
	GroupName         string   `json:"groupName"`
	State             string   `json:"state"`
	UpdatedAt         string   `json:"updatedAt,omitempty"`
	Window            string   `json:"window"`
	RemainingFraction *float64 `json:"remainingFraction,omitempty"`
	UsedFraction      *float64 `json:"usedFraction,omitempty"`
	ResetTime         string   `json:"resetTime,omitempty"`
}

type QuotaSnapshot struct {
	Status             string          `json:"status"` // ok | stale (cached reading after a failed refresh) | error
	UpdatedAt          string          `json:"updatedAt"`
	Refreshing         bool            `json:"refreshing,omitempty"`
	PlanTier           string          `json:"planTier,omitempty"`           // "pro" | "ultra"
	PlanLabel          string          `json:"planLabel,omitempty"`          // "AI Pro" | "Ultra 20x"
	SummaryDescription string          `json:"summaryDescription,omitempty"` // command.data.description from /usage
	Error              string          `json:"error,omitempty"`
	LastErrorAt        string          `json:"lastErrorAt,omitempty"`
	GeminiPool         *PoolQuotaState `json:"geminiPool,omitempty"`
	ArgonPool          *ExtraPoolQuota `json:"argonPool,omitempty"`
	Groups             []QuotaGroup    `json:"groups"`
	Deduction          *QuotaDeduction `json:"deduction,omitempty"`
	ThirdPartyPool     *ThirdPartyPool `json:"thirdPartyPool,omitempty"`
}

type WindowAggregate struct {
	Start string `json:"start,omitempty"`
	Reset string `json:"reset,omitempty"`
	// Idle marks an official window that has not started yet: the previous one ended, /usage reports
	// 0% used and its reset time is one full window after the read. It starts on the next request.
	Idle               bool             `json:"idle,omitempty"`
	StepsCount         int              `json:"stepsCount"`
	WslSteps           int              `json:"wslSteps"`
	WinSteps           int              `json:"winSteps"`
	ClaudeGwSteps      int              `json:"claudeGwSteps"`
	WslHostSteps       int              `json:"wslHostSteps"`
	HitSteps           int              `json:"hitSteps"`
	Hits99             int              `json:"hits99"`
	ThinkingStepsCount int              `json:"thinkingStepsCount"`
	AvgTtftMs          int              `json:"avgTtftMs"`
	AvgTps             float64          `json:"avgTps"`
	AvgDecodeTps       float64          `json:"avgDecodeTps,omitempty"`
	RawIn              int64            `json:"rawIn"`
	RawCr              int64            `json:"rawCr"`
	AlignedIn          int64            `json:"alignedIn"`
	AlignedCr          int64            `json:"alignedCr"`
	TotalPromptTokens  int64            `json:"totalPromptTokens"`
	OutTok             int64            `json:"outTok"`
	ThTok              int64            `json:"thTok"`
	RawHitRate         float64          `json:"rawHitRate"`
	AlignedHitRate     float64          `json:"alignedHitRate"`
	InputCostUsd       float64          `json:"inputCostUsd"`
	CacheCostUsd       float64          `json:"cacheCostUsd"`
	OutputCostUsd      float64          `json:"outputCostUsd"`
	ThinkCostUsd       float64          `json:"thinkCostUsd"`
	CostUsd            float64          `json:"costUsd"`
	WslCostUsd         float64          `json:"wslCostUsd"`
	WinCostUsd         float64          `json:"winCostUsd"`
	ClaudeGwCostUsd    float64          `json:"claudeGwCostUsd"`
	WslHostCostUsd     float64          `json:"wslHostCostUsd"`
	Base1xCostUsd      float64          `json:"base1xCostUsd"`
	NoCacheCostUsd     float64          `json:"noCacheCostUsd"`
	SavedUsd           float64          `json:"savedUsd"`
	GeminiPoolCostUsd  float64          `json:"geminiPoolCostUsd"`
	ThirdPoolCostUsd   float64          `json:"thirdPartyPoolCostUsd"`
	Models             []ModelAggregate `json:"models"`
}

type ModelAggregate struct {
	ModelID       string         `json:"modelId"`
	ModelLabel    string         `json:"modelLabel"`
	Family        string         `json:"family"`
	QuotaGroup    string         `json:"quotaGroup"`
	Steps         int            `json:"steps"`
	ClaudeGwSteps int            `json:"claudeGwSteps"`
	RawIn         int64          `json:"rawIn"`
	RawCr         int64          `json:"rawCr"`
	OutTok        int64          `json:"outTok"`
	ThTok         int64          `json:"thTok"`
	HitRate       float64        `json:"hitRate"`
	CostUsd       float64        `json:"costUsd"`
	SavedUsd      float64        `json:"savedUsd"`
	AvgTtftMs     int            `json:"avgTtftMs"`
	AvgTps        float64        `json:"avgTps"`
	AvgDecodeTps  float64        `json:"avgDecodeTps,omitempty"`
	Tiers         map[string]int `json:"tiers"`
	// SteadyHitRate: share of non-first steps per session whose uncached input stayed within
	// max(8K, 10%); MissResendUsd: extra cost of re-sending the uncached part on the misses.
	SteadySteps         int            `json:"steadySteps"`
	SteadyHits          int            `json:"steadyHits"`
	SteadyHitRate       float64        `json:"steadyHitRate"`
	MissResendUsd       float64        `json:"missResendUsd"`
	ServedMismatch      int            `json:"servedMismatch"`
	ServedVariants      []string       `json:"servedVariants,omitempty"`
	ServedVariantCounts map[string]int `json:"servedVariantCounts,omitempty"`
	ttftSum             int64
	ttftCnt             int
	e2eOutSum           int64
	e2eMsSum            int64
	decOutSum           int64
	decMsSum            int64
}

type PoolWindow struct {
	Reset             string           `json:"reset"`
	UsedFraction      *float64         `json:"usedFraction"`
	RemainingFraction *float64         `json:"remainingFraction"`
	Idle              bool             `json:"idle,omitempty"`
	LocalCostUsd      float64          `json:"localCostUsd"`
	Steps             int              `json:"steps"`
	ImpliedCapUsd     *float64         `json:"impliedCapUsd"`
	Models            []ModelAggregate `json:"models"`
}

type ThirdPartyPool struct {
	GroupName                      string     `json:"groupName"`
	Description                    string     `json:"description"`
	Available                      bool       `json:"available"`
	State                          string     `json:"state"`
	UpdatedAt                      string     `json:"updatedAt,omitempty"`
	Error                          string     `json:"error,omitempty"`
	Cap5hUsd                       float64    `json:"cap5hUsd"`
	CapWeeklyUsd                   float64    `json:"capWeeklyUsd"`
	PoolUsed5hUsd                  *float64   `json:"poolUsed5hUsd"`
	PoolRem5hUsd                   *float64   `json:"poolRem5hUsd"`
	PoolUsedWeeklyUsd              *float64   `json:"poolUsedWeeklyUsd"`
	PoolRemWeeklyUsd               *float64   `json:"poolRemWeeklyUsd"`
	EffectiveRemUsd                *float64   `json:"effectiveRemUsd"`
	Bottleneck                     string     `json:"bottleneck,omitempty"`
	RemEffectiveTokensAt99PctCache *int64     `json:"remEffectiveTokensAt99PctCache"`
	RemEffectiveTokensAt0PctCache  *int64     `json:"remEffectiveTokensAt0PctCache"`
	Window5h                       PoolWindow `json:"window5h"`
	WindowWeekly                   PoolWindow `json:"windowWeekly"`
}

var (
	quotaMu            sync.Mutex
	quotaHomeMu        sync.Mutex
	cachedQuota        *QuotaSnapshot
	cachedQuotaAt      time.Time
	lastQuotaErr       *QuotaSnapshot
	lastQuotaAttemptAt time.Time
	quotaBackoffSteps  int
	quotaFlightMu      sync.Mutex
	quotaFlightWait    chan struct{}
	quotaFlightRes     QuotaSnapshot
	gwSidMu            sync.RWMutex
	gwSidRegSeq        atomic.Uint64
	registeredGwSids   = make(map[string]bool)
	logGwSids          = make(map[string]bool)
	storeGwSids        = make(map[string]bool)
	knownGwSidsLogPath string
	knownGwSidsDBPath  string
	knownGwSidsVer     uint64
)

func RegisterGatewaySessionID(sid string) {
	if sid == "" {
		return
	}
	low := strings.ToLower(sid)
	storeReady := GlobalStore.IsReady()
	curDBPath := ""
	if storeReady {
		curDBPath = GlobalStore.DBPath()
	}
	gwSidMu.Lock()
	if !registeredGwSids[low] {
		registeredGwSids[low] = true
		gwSidRegSeq.Add(1)
	}
	needEnqueue := storeReady && (curDBPath != knownGwSidsDBPath || !storeGwSids[low])
	gwSidMu.Unlock()
	if needEnqueue {
		GlobalStore.EnqueueKnownGatewaySid(low)
	}
}

func snapshotKnownGwSidsLocked(includeStore bool) map[string]bool {
	n := len(registeredGwSids) + len(logGwSids)
	if includeStore {
		n += len(storeGwSids)
	}
	out := make(map[string]bool, n)
	for k, v := range registeredGwSids {
		out[k] = v
	}
	for k, v := range logGwSids {
		out[k] = v
	}
	if includeStore {
		for k, v := range storeGwSids {
			out[k] = v
		}
	}
	return out
}

func getKnownGatewaySids() map[string]bool {
	storeReady := GlobalStore.IsReady()
	if storeReady {
		dbPath := GlobalStore.DBPath()
		curVer := GlobalStore.SidSetVersion()

		gwSidMu.RLock()
		if dbPath == knownGwSidsDBPath && curVer == knownGwSidsVer {
			out := make(map[string]bool, len(registeredGwSids)+len(storeGwSids))
			for k, v := range registeredGwSids {
				out[k] = v
			}
			for k, v := range storeGwSids {
				out[k] = v
			}
			gwSidMu.RUnlock()
			return out
		}
		gwSidMu.RUnlock()

		gwSidMu.Lock()
		defer gwSidMu.Unlock()
		if dbPath != knownGwSidsDBPath || curVer != knownGwSidsVer {
			if dbPath != knownGwSidsDBPath {
				storeGwSids = make(map[string]bool)
			}
			GlobalStore.LoadKnownGatewaySids(storeGwSids)
			knownGwSidsDBPath = dbPath
			knownGwSidsVer = curVer
		}
		out := make(map[string]bool, len(registeredGwSids)+len(storeGwSids))
		for k, v := range registeredGwSids {
			out[k] = v
		}
		for k, v := range storeGwSids {
			out[k] = v
		}
		return out
	}

	logPath := GatewayLogFile
	gwSidMu.RLock()
	if logPath == knownGwSidsLogPath {
		out := snapshotKnownGwSidsLocked(false)
		gwSidMu.RUnlock()
		return out
	}
	gwSidMu.RUnlock()

	gwSidMu.Lock()
	defer gwSidMu.Unlock()
	if logPath != knownGwSidsLogPath {
		knownGwSidsLogPath = logPath
		logGwSids = make(map[string]bool)
		if logPath != "" {
			if raw, err := os.ReadFile(logPath); err == nil {
				re := regexp.MustCompile(`"sessionId"\s*:\s*"([0-9a-fA-F-]{36})"`)
				matches := re.FindAllSubmatch(raw, -1)
				for _, m := range matches {
					logGwSids[strings.ToLower(string(m[1]))] = true
				}
			}
		}
	}
	return snapshotKnownGwSidsLocked(false)
}

func quotaHasExpiredReset(snap QuotaSnapshot, now time.Time) bool {
	for _, g := range snap.Groups {
		for _, b := range g.Buckets {
			if b.ResetTime == "" {
				continue
			}
			if rt, err := time.Parse(time.RFC3339, b.ResetTime); err == nil && !now.Before(rt) {
				return true
			}
		}
	}
	return false
}
func quotaAttemptCooldown(steps int) time.Duration {
	switch {
	case steps <= 0:
		return 30 * time.Second
	case steps == 1:
		return 2 * time.Minute
	case steps == 2:
		return 5 * time.Minute
	default:
		return 15 * time.Minute
	}
}

func ResetOfficialQuotaBackoff() {
	quotaMu.Lock()
	quotaBackoffSteps = 0
	lastQuotaErr = nil
	lastQuotaAttemptAt = time.Time{}
	quotaMu.Unlock()
}

const manualQuotaRefreshDebounce = 15 * time.Second

func disabledPrimaryQuotaSnapshot() QuotaSnapshot {
	nowStr := time.Now().UTC().Format(time.RFC3339)
	return QuotaSnapshot{
		Status:    QuotaStateNotEnabled,
		UpdatedAt: nowStr,
		Error:     "账号已停用",
		GeminiPool: &PoolQuotaState{
			State:     QuotaStateNotEnabled,
			UpdatedAt: nowStr,
			Error:     "账号已停用",
		},
		Groups: []QuotaGroup{},
		ThirdPartyPool: &ThirdPartyPool{
			Available:    false,
			State:        QuotaStateNotEnabled,
			UpdatedAt:    nowStr,
			Error:        "账号已停用",
			Window5h:     PoolWindow{Models: []ModelAggregate{}},
			WindowWeekly: PoolWindow{Models: []ModelAggregate{}},
		},
	}
}

func primaryQuotaProbeMuted() (bool, string) {
	if primaryAccountDisabled() {
		return true, "账号已停用"
	}
	if tripped, reason := IsTosTripped(); tripped {
		msg := "网关已触发 ToS 熔断，已静默暂停额度探测"
		if strings.TrimSpace(reason) != "" {
			msg += ": " + gwcfg.RedactSecretsInString(truncateRunes(reason, 200))
		}
		return true, msg
	}
	if GlobalAccountManager != nil {
		if halt := GlobalAccountManager.GetPoolHaltState(); halt.Halted {
			return true, "账号池安全熔断中，已静默暂停额度探测: " + gwcfg.RedactSecretsInString(truncateRunes(halt.Reason, 200))
		}
		if !isChildAccountWorker() && GlobalAccountManager.HasConfiguredAccounts() {
			if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
				if blocked, bState, bReason, _ := GlobalAccountManager.isAccountHardBlocked(prim.ID, time.Now()); blocked &&
					(bState == "tos_tripped" || bState == "verification_required") {
					return true, fmt.Sprintf("账号处于 %s 状态，已静默暂停额度探测: %s", bState, gwcfg.RedactSecretsInString(truncateRunes(bReason, 200)))
				}
			}
		}
	}
	return false, ""
}

func FetchOfficialQuota(force bool) QuotaSnapshot {
	if primaryAccountDisabled() {
		return disabledPrimaryQuotaSnapshot()
	}
	if muted, muteReason := primaryQuotaProbeMuted(); muted {
		quotaMu.Lock()
		defer quotaMu.Unlock()
		if cachedQuota != nil {
			cp := cloneQuotaSnapshot(*cachedQuota)
			cp.Refreshing = false
			if cp.Error == "" {
				cp.Error = muteReason
			}
			return cp
		}
		nowStr := time.Now().UTC().Format(time.RFC3339)
		return QuotaSnapshot{
			Status:    "error",
			UpdatedAt: nowStr,
			Error:     muteReason,
			Groups:    []QuotaGroup{},
		}
	}
	quotaMu.Lock()
	hasCache := cachedQuota != nil
	var snap QuotaSnapshot
	if hasCache {
		snap = *cachedQuota
	}
	hasErr := lastQuotaErr != nil
	var errSnap QuotaSnapshot
	if hasErr {
		errSnap = *lastQuotaErr
	}
	now := time.Now()
	age := now.Sub(cachedQuotaAt)
	attemptAge := age
	hasFailedSinceCache := !lastQuotaAttemptAt.IsZero() && (cachedQuotaAt.IsZero() || lastQuotaAttemptAt.After(cachedQuotaAt))
	if hasFailedSinceCache {
		attemptAge = now.Sub(lastQuotaAttemptAt)
	}
	backoffSteps := quotaBackoffSteps
	if hasCache && !hasFailedSinceCache && snap.Status == "ok" && !quotaHasExpiredReset(snap, cachedQuotaAt) {
		backoffSteps = 0
		quotaBackoffSteps = 0
	}
	quotaMu.Unlock()

	// Manual refresh (?refresh=1): decouple HTTP response from synchronous CLI execution.
	// Apply a 15s freshness debounce for already-fresh "ok" readings; otherwise reset backoff,
	// trigger non-blocking background refresh, and return immediately with refreshing=true.
	if force {
		if hasCache && snap.Status == "ok" && age < manualQuotaRefreshDebounce && !hasFailedSinceCache && !quotaHasExpiredReset(snap, now) {
			snap.Refreshing = quotaRefreshing.Load()
			return snap
		}
		ResetOfficialQuotaBackoff()
		startBackgroundQuotaRefresh()
		if hasCache {
			snap.Refreshing = true
			return snap
		}
		if hasErr {
			errSnap.Refreshing = true
			return errSnap
		}
		return QuotaSnapshot{
			Status:     QuotaStateLoading,
			UpdatedAt:  now.UTC().Format(time.RFC3339),
			Refreshing: true,
			Groups:     []QuotaGroup{},
		}
	}

	// Non-blocking stale-while-revalidate for dashboard polling:
	// Never block GET /api/dashboard on the 5-22s /usage subprocess when force=false.
	cooldown := quotaAttemptCooldown(backoffSteps)
	if hasCache {
		lastTurn := lastGatewayTurn.Load()
		resetPassed := age >= 30*time.Second && quotaHasExpiredReset(snap, now)
		needBg := QuotaAutoPoll && attemptAge >= cooldown && (age >= 15*time.Minute || (age >= 10*time.Minute && lastTurn > cachedQuotaAt.Unix()) || resetPassed)
		if needBg {
			startBackgroundQuotaRefresh()
		}
		snap.Refreshing = quotaRefreshing.Load()
		return snap
	}
	// Cold start or previous error without cached reading: trigger background refresh (with backoff cooldown) and return immediately.
	needBg := !hasErr || attemptAge >= cooldown
	if needBg {
		startBackgroundQuotaRefresh()
	}
	if hasErr {
		errSnap.Refreshing = quotaRefreshing.Load()
		return errSnap
	}
	return QuotaSnapshot{
		Status:     QuotaStateLoading,
		UpdatedAt:  now.UTC().Format(time.RFC3339),
		Refreshing: quotaRefreshing.Load(),
		Groups:     []QuotaGroup{},
	}
}

// resolveIsolatedAgyHome returns a per-profile HOME directory whose .gemini resolves to pureDir
// so leaf agy subprocesses never fall back to the host user's ~/.gemini even before OAuth login.
//   - If pureDir is already named ".gemini" (e.g. child account workers), its parent directory is returned directly.
//   - Otherwise, a sibling quota-home-<base> directory is created with an atomic .gemini -> absPure symlink so
//     sibling profiles never collide and relative AGY_PURE_API_HOME paths never produce broken relative symlinks.
func resolveIsolatedAgyHome(pureDir string) string {
	if strings.TrimSpace(pureDir) == "" || isWindowsCDrivePath(pureDir) {
		return ""
	}
	absPure, err := filepath.Abs(pureDir)
	if err != nil || isWindowsCDrivePath(absPure) {
		return ""
	}
	if filepath.Base(absPure) == ".gemini" {
		return filepath.Dir(absPure)
	}
	qh := filepath.Join(filepath.Dir(absPure), "quota-home-"+filepath.Base(absPure))
	if isWindowsCDrivePath(qh) {
		return ""
	}
	linkPath := filepath.Join(qh, ".gemini")
	quotaHomeMu.Lock()
	defer quotaHomeMu.Unlock()
	if err := os.MkdirAll(qh, 0o700); err != nil {
		return ""
	}
	if cur, err := os.Readlink(linkPath); err == nil && cur == absPure {
		return qh
	}
	tmpLink := fmt.Sprintf("%s.tmp.%d", linkPath, os.Getpid())
	_ = os.Remove(tmpLink)
	if err := os.Symlink(absPure, tmpLink); err == nil {
		if err := os.Rename(tmpLink, linkPath); err == nil {
			return qh
		}
		_ = os.Remove(tmpLink)
	}
	_ = os.Remove(linkPath)
	if err := os.Symlink(absPure, linkPath); err != nil {
		return ""
	}
	return qh
}

func resolvePrimaryUpstreamProxyChecked() (string, error) {
	proxy := gwcfg.Current().UpstreamProxy
	if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		if acc, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
			return GlobalAccountManager.ResolveAccountProxyChecked(acc)
		}
	}
	return proxy, nil
}

func resolvePrimaryUpstreamProxy() string {
	resolved, err := resolvePrimaryUpstreamProxyChecked()
	if err != nil {
		return ""
	}
	return resolved
}

// quotaCmdEnv builds the sanitized subprocess environment for `<agy> -p /usage --output-format json`.
func quotaCmdEnv(baseEnv []string) []string {
	return quotaCmdEnvWithProxy(baseEnv, resolvePrimaryUpstreamProxy())
}

// quotaCmdEnvChecked fails closed if the primary account has an invalid or unresolvable explicit proxy.
func quotaCmdEnvChecked(baseEnv []string) ([]string, error) {
	proxy, err := resolvePrimaryUpstreamProxyChecked()
	if err != nil {
		return nil, err
	}
	return quotaCmdEnvWithProxy(baseEnv, proxy), nil
}

func quotaCmdEnvWithProxy(baseEnv []string, proxy string) []string {
	quotaHome := resolveIsolatedAgyHome(PureApiHome)
	env := make([]string, 0, len(baseEnv)+14)
	hasSSH := false
	for _, kv := range baseEnv {
		if isStrippedLeafAgySubprocessEnv(kv) || strings.HasPrefix(kv, "AGY_AUX_CLI_LOCK_FILE=") {
			continue
		}
		if quotaHome != "" && strings.HasPrefix(kv, "HOME=") {
			continue
		}
		if strings.HasPrefix(kv, "SSH_CONNECTION=") {
			hasSSH = true
		}
		env = append(env, kv)
	}
	if quotaHome != "" {
		env = append(env, "HOME="+quotaHome)
		// On macOS, agy uses file-based token storage when an SSH session is detected;
		// otherwise it attempts macOS Keychain lookup which can hang in headless daemons.
		if runtime.GOOS == "darwin" && !hasSSH {
			env = append(env, "SSH_CONNECTION=1 1 1 1")
		}
	}
	env = append(env,
		"GOGC=100",
		"GOMEMLIMIT=192MiB",
		"DBUS_SESSION_BUS_ADDRESS=unix:path=/dev/null",
		"AGY_CLI_DISABLE_AUTO_UPDATE=true",
		"AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1",
		"HTTP_PROXY="+proxy,
		"HTTPS_PROXY="+proxy,
		"http_proxy="+proxy,
		"https_proxy="+proxy,
		"ALL_PROXY=",
		"all_proxy=",
		"NO_PROXY=127.0.0.1,localhost,::1",
		"no_proxy=127.0.0.1,localhost,::1",
	)
	if tz, lang := resolvePrimaryAccountLocaleEnv(proxy); tz != "" || lang != "" {
		env = applyAccountLocaleEnv(env, tz, lang)
	}
	env = appendIsolatedXDGAndTmpEnv(env, quotaHome, "")
	return env
}

var (
	auxCLINumCPUFn                = runtime.NumCPU
	auxCLILocalSem                = make(chan struct{}, 1)
	auxCLIQueueTimeoutBackground  = 60 * time.Second
	auxCLIQueueTimeoutInteractive = 35 * time.Second
)

const auxCLILockEnvKey = "AGY_AUX_CLI_LOCK_FILE"

func auxCLILockFilePath() string {
	if p := strings.TrimSpace(gwcfg.Current().AuxCLILockFile); p != "" {
		return p
	}
	if isChildAccountWorker() {
		if db := strings.TrimSpace(GatewayStateDB); db != "" {
			accDir := filepath.Dir(db)
			accountsParent := filepath.Dir(accDir)
			if filepath.Base(accountsParent) == "accounts" {
				return filepath.Join(filepath.Dir(accountsParent), ".agy-aux-cli.lock")
			}
		}
	}
	if GlobalAccountManager != nil {
		GlobalAccountManager.mu.RLock()
		baseDir := strings.TrimSpace(GlobalAccountManager.baseDataDir)
		GlobalAccountManager.mu.RUnlock()
		if baseDir != "" {
			return filepath.Join(baseDir, ".agy-aux-cli.lock")
		}
	}
	if db := strings.TrimSpace(GatewayStateDB); db != "" {
		return filepath.Join(filepath.Dir(db), ".agy-aux-cli.lock")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("agy-aux-cli-%d.lock", os.Getuid()))
}

// sleepAuxCLIJitter staggers background/batch auxiliary CLI refreshes OUTSIDE the global lock
// so multiple pooled accounts never stampede upstream in lockstep AND never hold .agy-aux-cli.lock
// while sleeping (keeping interactive single-account refreshes and 5-account batch refreshes fast).
func sleepAuxCLIJitter(ctx context.Context) error {
	if testing.Testing() || AuxCLIJitterMs <= 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	maxMs := AuxCLIJitterMs
	minMs := maxMs * 3 / 8
	if minMs < 0 {
		minMs = 0
	}
	waitMs := minMs
	if maxMs > minMs {
		waitMs += rand.Intn(maxMs - minMs + 1)
	}
	if waitMs <= 0 {
		return nil
	}
	jTimer := time.NewTimer(time.Duration(waitMs) * time.Millisecond)
	defer jTimer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-jTimer.C:
		return nil
	}
}

// acquireAuxCLISlot serializes auxiliary `agy` CLI subprocesses (`/usage`, `/credits`, `models`)
// to 1 host-wide concurrent execution across ALL CPU counts via an in-process semaphore plus a
// cross-process flock in the shared state directory. It never sleeps while holding the lock.
func acquireAuxCLISlot(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case auxCLILocalSem <- struct{}{}:
	case <-ctx.Done():
		return func() {}, ctx.Err()
	}

	var lockFile *os.File
	lockPath := auxCLILockFilePath()
	if lockPath != "" {
		_ = os.MkdirAll(filepath.Dir(lockPath), 0o700)
		if f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600); err == nil {
			locked := false
			for {
				if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
					locked = true
					break
				}
				if ctx.Err() != nil {
					_ = f.Close()
					<-auxCLILocalSem
					return func() {}, ctx.Err()
				}
				timer := time.NewTimer(25 * time.Millisecond)
				select {
				case <-ctx.Done():
					timer.Stop()
					_ = f.Close()
					<-auxCLILocalSem
					return func() {}, ctx.Err()
				case <-timer.C:
				}
			}
			if locked {
				lockFile = f
			}
		}
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			if lockFile != nil {
				_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
				_ = lockFile.Close()
			}
			<-auxCLILocalSem
		})
	}, nil
}

// acquireAuxCLISlotBounded waits for the host-wide aux CLI semaphore under a dedicated
// queue-wait budget derived from parent (respecting any tighter caller deadline/cancellation)
// so queue wait never consumes the subsequent single-subprocess exec timeout.
func acquireAuxCLISlotBounded(parent context.Context, queueTimeout time.Duration) (func(), error) {
	if parent == nil {
		parent = context.Background()
	}
	if queueTimeout <= 0 {
		queueTimeout = 60 * time.Second
	}
	qCtx, qCancel := context.WithTimeout(parent, queueTimeout)
	defer qCancel()
	return acquireAuxCLISlot(qCtx)
}

func recordQuotaProxyError(proxyErr error) QuotaSnapshot {
	errMsg := "primary proxy misconfigured: " + gwcfg.RedactSecretsInString(proxyErr.Error())
	quotaMu.Lock()
	defer quotaMu.Unlock()
	nowErr := time.Now()
	lastQuotaAttemptAt = nowErr
	quotaBackoffSteps++
	if cachedQuota != nil {
		return markQuotaStaleLocked(errMsg)
	}
	nowErrISO := nowErr.UTC().Format(time.RFC3339)
	errSnap := QuotaSnapshot{
		Status:      "error",
		UpdatedAt:   nowErrISO,
		LastErrorAt: nowErrISO,
		Error:       errMsg,
		Groups:      []QuotaGroup{},
	}
	lastQuotaErr = &errSnap
	return errSnap
}

func startBackgroundQuotaRefresh() {
	if muted, _ := primaryQuotaProbeMuted(); muted {
		return
	}
	if !quotaRefreshing.CompareAndSwap(false, true) {
		return
	}
	// Snapshot binary path, subprocess env, and PureApiHome synchronously on the request goroutine
	// so background /usage execution never races with subsequent test t.Setenv or config reloads.
	binPath := quotaAgyBin()
	cmdEnv, proxyErr := quotaCmdEnvChecked(os.Environ())
	if proxyErr != nil {
		snap := recordQuotaProxyError(proxyErr)
		LogEvent("QUOTA_PROXY_ERR", snap.Error, nil)
		quotaRefreshing.Store(false)
		return
	}
	pureHome := PureApiHome
	go func(bin string, env []string, home string) {
		defer quotaRefreshing.Store(false)
		// Stagger background refresh OUTSIDE the global aux CLI lock so pooled workers desynchronize in parallel.
		if sleepAuxCLIJitter(context.Background()) != nil {
			return
		}
		_ = fetchOfficialQuotaSyncWithHome(bin, env, home)
	}(binPath, cmdEnv, pureHome)
}

func fetchOfficialQuotaSync() QuotaSnapshot {
	cmdEnv, proxyErr := quotaCmdEnvChecked(os.Environ())
	if proxyErr != nil {
		return recordQuotaProxyError(proxyErr)
	}
	return fetchOfficialQuotaSyncWithHome(quotaAgyBin(), cmdEnv, PureApiHome)
}

func fetchOfficialQuotaSyncWith(binPath string, cmdEnv []string) QuotaSnapshot {
	return fetchOfficialQuotaSyncWithHome(binPath, cmdEnv, PureApiHome)
}

func fetchOfficialQuotaSyncWithHome(binPath string, cmdEnv []string, pureHome string) QuotaSnapshot {
	quotaFlightMu.Lock()
	if quotaFlightWait != nil {
		waitCh := quotaFlightWait
		quotaFlightMu.Unlock()
		<-waitCh
		quotaFlightMu.Lock()
		res := quotaFlightRes
		quotaFlightMu.Unlock()
		return res
	}
	waitCh := make(chan struct{})
	quotaFlightWait = waitCh
	quotaFlightMu.Unlock()

	res := fetchOfficialQuotaDoWithHome(binPath, cmdEnv, pureHome)

	quotaFlightMu.Lock()
	quotaFlightRes = res
	quotaFlightWait = nil
	close(waitCh)
	quotaFlightMu.Unlock()
	return res
}

var (
	officialQuotaTimeout = 15 * time.Second
	creditsProbeTimeout  = 8 * time.Second

	creditsTierMu    sync.Mutex
	creditsTierCache = make(map[string]creditsTierCacheEntry)
)

type creditsTierCacheEntry struct {
	tier      string
	checkedAt time.Time
}

func normalizePlanTierHint(raw string) string {
	low := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case (strings.Contains(low, "ultra") && (strings.Contains(low, "5x") || strings.Contains(low, "5×"))) || low == "ultra_5x" || low == "ultra-5x" || low == "5x" || strings.Contains(low, "g1-ultra-5x"):
		return "ultra_5x"
	case low == "pro" || strings.Contains(low, "google ai pro") || strings.Contains(low, "ai pro") || strings.Contains(low, "pro plan") || strings.Contains(low, "g1-pro"):
		return "pro"
	case low == "ultra" || strings.Contains(low, "ultra") || strings.Contains(low, "20x"):
		return "ultra"
	default:
		return ""
	}
}

func planLabelForTier(tier string) string {
	switch normalizePlanTierHint(tier) {
	case "pro":
		return "AI Pro"
	case "ultra_5x":
		return "Ultra 5x"
	case "ultra":
		return "Ultra 20x"
	default:
		return ""
	}
}

func primaryAccountDisabled() bool {
	if isChildAccountWorker() || GlobalAccountManager == nil || !GlobalAccountManager.HasConfiguredAccounts() {
		return false
	}
	prim, ok := GlobalAccountManager.GetPrimaryAccount()
	return ok && !prim.Enabled
}

func creditsTierCacheKey(pureHome, binPath string) string {
	h := strings.TrimSpace(pureHome)
	if h != "" {
		h = filepath.Clean(h)
	}
	return h + "|" + strings.TrimSpace(binPath)
}

func InvalidateCreditsTierCache(pureHome string) {
	prefix := strings.TrimSpace(pureHome)
	if prefix != "" {
		prefix = filepath.Clean(prefix) + "|"
	}
	creditsTierMu.Lock()
	if prefix == "" {
		creditsTierCache = make(map[string]creditsTierCacheEntry)
	} else {
		for k := range creditsTierCache {
			if strings.HasPrefix(k, prefix) {
				delete(creditsTierCache, k)
			}
		}
	}
	creditsTierMu.Unlock()
}

func resetCreditsTierCacheForTest() {
	creditsTierMu.Lock()
	creditsTierCache = make(map[string]creditsTierCacheEntry)
	creditsTierMu.Unlock()
}

func cachedCreditsPlanTier(pureHome, binPath string) (tier string, fresh bool) {
	key := creditsTierCacheKey(pureHome, binPath)
	now := time.Now()
	creditsTierMu.Lock()
	entry, ok := creditsTierCache[key]
	creditsTierMu.Unlock()
	if !ok {
		return "", false
	}
	ttl := 5 * time.Minute
	if entry.tier != "" {
		ttl = 6 * time.Hour
	}
	if now.Sub(entry.checkedAt) > ttl {
		return "", false
	}
	return entry.tier, true
}

type authPromptAbortWriter struct {
	mu          sync.Mutex
	buf         bytes.Buffer
	cancel      context.CancelFunc
	authTripped bool
}

func (w *authPromptAbortWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.buf.Write(p)
	shouldCancel := false
	if !w.authTripped && hasInteractiveAuthPrompt(w.buf.String()) {
		w.authTripped = true
		shouldCancel = true
	}
	w.mu.Unlock()
	if shouldCancel && w.cancel != nil {
		w.cancel()
	}
	return n, err
}

func (w *authPromptAbortWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func (w *authPromptAbortWriter) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	b := w.buf.Bytes()
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func (w *authPromptAbortWriter) AuthTripped() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.authTripped
}

func hasInteractiveAuthPrompt(text string) bool {
	low := strings.ToLower(text)
	return strings.Contains(low, "authentication required") ||
		strings.Contains(low, "please visit the url to log in") ||
		strings.Contains(low, "waiting for authentication") ||
		strings.Contains(low, "paste the authorization code")
}

// quotaAppDataArgs returns root-CLI flags pointing `/usage` and `/credits` at an isolated
// `<pureHome>/antigravity-cli-usage` app-data-dir so agy 1.5.x does not scan thousands of
// ws-bridge `conversations/*.db` files on startup (#1825). Note: agy's root CLI accepts
// underscored `--gemini_dir` / `--app_data_dir` (and rejects hyphenated variants).
func quotaAppDataArgs(pureHome string) []string {
	cleanHome := strings.TrimSpace(pureHome)
	if cleanHome == "" || isWindowsCDrivePath(cleanHome) {
		return nil
	}
	absHome, err := filepath.Abs(cleanHome)
	if err != nil || absHome == "" || isWindowsCDrivePath(absHome) {
		return nil
	}
	if ensureIsolatedAppDataDir(absHome, UsageAppDataDirName) == "" {
		return nil
	}
	return []string{"--gemini_dir", absHome, "--app_data_dir", UsageAppDataDirName}
}

var creditsRefreshing atomic.Bool

func startBackgroundCreditsTierRefresh(binPath string, cmdEnv []string, pureHome string) {
	if !creditsRefreshing.CompareAndSwap(false, true) {
		return
	}
	envCopy := append([]string(nil), cmdEnv...)
	go func(bin string, env []string, home string) {
		defer creditsRefreshing.Store(false)
		detected := resolveAuthoritativePlanTierFromCredits(bin, env, home)
		if detected == "" || authoritativeAccountPlanTierOverride() != "" {
			return
		}
		quotaMu.Lock()
		changed := false
		if cachedQuota != nil && cachedQuota.PlanTier != detected {
			cachedQuota.PlanTier = detected
			cachedQuota.PlanLabel = planLabelForTier(detected)
			changed = true
		}
		quotaMu.Unlock()
		if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
			if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
				GlobalAccountManager.SetAccountPlanTierHint(prim.ID, detected)
			}
		}
		if changed {
			dashStepsCacheMu.Lock()
			dashViewGen = 0
			dashViewQuotaKey = ""
			dashStepsCacheMu.Unlock()
		}
	}(binPath, envCopy, pureHome)
}

func resolveAuthoritativePlanTierFromCredits(binPath string, cmdEnv []string, pureHome string) string {
	if tier, fresh := cachedCreditsPlanTier(pureHome, binPath); fresh {
		return tier
	}
	queueTimeout := auxCLIQueueTimeoutBackground
	if queueTimeout <= 0 {
		queueTimeout = 60 * time.Second
	}
	release, semErr := acquireAuxCLISlotBounded(context.Background(), queueTimeout)
	if semErr != nil {
		return ""
	}
	defer release()

	timeout := creditsProbeTimeout
	if timeout <= 0 {
		timeout = 8 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	args := append([]string{"-p", "/credits", "--output-format", "json"}, quotaAppDataArgs(pureHome)...)
	cmd := exec.CommandContext(ctx, binPath, args...)
	cmd.Dir = ensureDefaultAgentEmptyCwd()
	cmd.Env = wrapLeafAgyEnvWithTelemetryProxy(
		currentProcessAccountID(),
		lookupEnvSliceValue(cmdEnv, "HTTPS_PROXY"),
		[]string{pureHome, resolveIsolatedAgyHome(pureHome)},
		cmdEnv,
	)
	configureQuotaSubprocess(cmd)
	stdoutW := &authPromptAbortWriter{cancel: cancel}
	stderrW := &authPromptAbortWriter{cancel: cancel}
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	err := cmd.Run()
	release()

	detected := ""
	outBytes := stdoutW.Bytes()
	if err == nil && len(outBytes) > 0 {
		var raw struct {
			Status  string `json:"status"`
			Command struct {
				Name string `json:"name"`
				Data struct {
					PlanName   string `json:"plan_name"`
					PlanTier   string `json:"plan_tier"`
					Tier       string `json:"tier"`
					UpgradeURI string `json:"upgrade_uri"`
				} `json:"data"`
			} `json:"command"`
		}
		if json.Unmarshal(outBytes, &raw) == nil {
			for _, cand := range []string{raw.Command.Data.PlanName, raw.Command.Data.PlanTier, raw.Command.Data.Tier} {
				if norm := normalizePlanTierHint(cand); norm != "" {
					detected = norm
					break
				}
			}
			if detected == "" {
				if strings.TrimSpace(raw.Command.Data.UpgradeURI) != "" {
					detected = "pro"
				} else if strings.EqualFold(strings.TrimSpace(raw.Status), "SUCCESS") &&
					strings.EqualFold(strings.TrimSpace(raw.Command.Name), "credits") {
					detected = "ultra"
				}
			}
		}
	}

	key := creditsTierCacheKey(pureHome, binPath)
	creditsTierMu.Lock()
	creditsTierCache[key] = creditsTierCacheEntry{tier: detected, checkedAt: time.Now()}
	creditsTierMu.Unlock()
	return detected
}

func authoritativeAccountPlanTierOverride() string {
	if envOv := normalizePlanTierHint(gwcfg.Current().AccountPlanTierOverride); envOv != "" {
		return envOv
	}
	if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
			if ov := normalizePlanTierHint(prim.PlanTierOverride); ov != "" {
				return ov
			}
		}
	}
	return ""
}

func authoritativeAccountPlanTierHint() string {
	return authoritativeAccountPlanTierHintFor(PureApiHome, quotaAgyBin())
}

func authoritativeAccountPlanTierHintFor(pureHome, binPath string) string {
	if ov := authoritativeAccountPlanTierOverride(); ov != "" {
		return ov
	}
	if tier, fresh := cachedCreditsPlanTier(pureHome, binPath); fresh && tier != "" {
		return tier
	}
	if envTier := normalizePlanTierHint(gwcfg.Current().AccountPlanTierHint); envTier != "" {
		return envTier
	}
	if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
			if hint := prim.EffectivePlanTier(); hint != "" {
				return hint
			}
		}
	}
	return ""
}

// InvalidatePrimaryQuotaTierCache resets cached tier/view state when the primary
// account's manual planTierOverride changes so dashboard views update immediately.
func InvalidatePrimaryQuotaTierCache(overrideTier string) {
	InvalidateCreditsTierCache(PureApiHome)
	normOv := normalizePlanTierHint(overrideTier)
	quotaMu.Lock()
	if cachedQuota != nil {
		if normOv != "" {
			cachedQuota.PlanTier = normOv
			cachedQuota.PlanLabel = planLabelForTier(normOv)
		} else {
			cachedQuota.PlanTier = ""
			cachedQuota.PlanLabel = ""
		}
	}
	quotaMu.Unlock()
	dashStepsCacheMu.Lock()
	dashViewGen = 0
	dashViewQuotaKey = ""
	dashStepsCacheMu.Unlock()
}

const (
	maxOfficialUsageJSONBytes       = 1 * 1024 * 1024
	maxOfficialUsageGroups          = 16
	maxOfficialUsageBucketsPerGroup = 32
)

func sanitizeOfficialUsageText(raw string, maxRunes int) string {
	if raw == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r == '\t' || r == '\n' || r == '\r' {
			b.WriteByte(' ')
			continue
		}
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
	}
	return truncateRunes(strings.TrimSpace(b.String()), maxRunes)
}

func parseAndValidateOfficialUsageJSON(out []byte) (QuotaSnapshot, error) {
	if len(out) == 0 {
		return QuotaSnapshot{}, errors.New("empty /usage output")
	}
	if len(out) > maxOfficialUsageJSONBytes {
		return QuotaSnapshot{}, fmt.Errorf("/usage output exceeds %d byte limit", maxOfficialUsageJSONBytes)
	}
	var raw struct {
		Status  string `json:"status"`
		Command struct {
			Name string `json:"name"`
			Data struct {
				Description string `json:"description"`
				Groups      []struct {
					Name        string `json:"name"`
					Description string `json:"description"`
					Buckets     []struct {
						ID                string   `json:"id"`
						Name              string   `json:"name"`
						Description       string   `json:"description"`
						Window            string   `json:"window"`
						Disabled          bool     `json:"disabled"`
						RemainingFraction *float64 `json:"remaining_fraction"`
						ResetTime         string   `json:"reset_time"`
					} `json:"buckets"`
				} `json:"groups"`
			} `json:"data"`
		} `json:"command"`
	}
	if err := json.Unmarshal(out, &raw); err != nil {
		return QuotaSnapshot{}, err
	}
	if st := strings.TrimSpace(raw.Status); st != "" && !strings.EqualFold(st, "SUCCESS") && !strings.EqualFold(st, "ok") {
		return QuotaSnapshot{}, fmt.Errorf("unexpected /usage status %q", sanitizeOfficialUsageText(st, 64))
	}
	if cn := strings.TrimSpace(raw.Command.Name); cn != "" && !strings.EqualFold(cn, "usage") {
		return QuotaSnapshot{}, fmt.Errorf("unexpected /usage command name %q", sanitizeOfficialUsageText(cn, 64))
	}
	if len(raw.Command.Data.Groups) > maxOfficialUsageGroups {
		return QuotaSnapshot{}, fmt.Errorf("/usage groups count %d exceeds limit %d", len(raw.Command.Data.Groups), maxOfficialUsageGroups)
	}

	groups := make([]QuotaGroup, 0, len(raw.Command.Data.Groups))
	for _, g := range raw.Command.Data.Groups {
		if len(g.Buckets) > maxOfficialUsageBucketsPerGroup {
			return QuotaSnapshot{}, fmt.Errorf("/usage buckets count %d exceeds limit %d", len(g.Buckets), maxOfficialUsageBucketsPerGroup)
		}
		gName := sanitizeOfficialUsageText(g.Name, 128)
		gDesc := sanitizeOfficialUsageText(g.Description, 512)
		var bkts []QuotaBucket
		for _, b := range g.Buckets {
			// Skip disabled, count-only, and agy >= 1.5.28 unavailable buckets whose
			// remaining_fraction is omitted (nil); truly exhausted buckets emit 0.
			if b.Disabled || b.RemainingFraction == nil {
				continue
			}
			rem := *b.RemainingFraction
			if math.IsNaN(rem) || math.IsInf(rem, 0) || rem < -1e-6 || rem > 1.0+1e-6 {
				return QuotaSnapshot{}, fmt.Errorf("invalid remaining_fraction %v", rem)
			}
			if rem < 0 {
				rem = 0
			} else if rem > 1 {
				rem = 1
			}
			used := math.Max(0, 1.0-rem)
			resetTime := sanitizeOfficialUsageText(b.ResetTime, 64)
			if resetTime != "" {
				if parsed, err := time.Parse(time.RFC3339Nano, resetTime); err == nil {
					resetTime = parsed.UTC().Format(time.RFC3339)
				} else {
					resetTime = ""
				}
			}
			bkts = append(bkts, QuotaBucket{
				ID:                sanitizeOfficialUsageText(b.ID, 128),
				Name:              sanitizeOfficialUsageText(b.Name, 128),
				Description:       sanitizeOfficialUsageText(b.Description, 512),
				Window:            sanitizeOfficialUsageText(b.Window, 64),
				RemainingFraction: rem,
				UsedFraction:      used,
				ResetTime:         resetTime,
			})
		}
		if gName == "" {
			continue
		}
		groups = append(groups, QuotaGroup{
			Name:        gName,
			Description: gDesc,
			Buckets:     bkts,
		})
	}
	return QuotaSnapshot{
		Status:             "ok",
		UpdatedAt:          time.Now().UTC().Format(time.RFC3339),
		SummaryDescription: sanitizeOfficialUsageText(raw.Command.Data.Description, 512),
		Groups:             groups,
	}, nil
}

func fetchOfficialQuotaDo() QuotaSnapshot {
	cmdEnv, proxyErr := quotaCmdEnvChecked(os.Environ())
	if proxyErr != nil {
		return recordQuotaProxyError(proxyErr)
	}
	return fetchOfficialQuotaDoWithHome(quotaAgyBin(), cmdEnv, PureApiHome)
}

func fetchOfficialQuotaDoWith(binPath string, cmdEnv []string) QuotaSnapshot {
	return fetchOfficialQuotaDoWithHome(binPath, cmdEnv, PureApiHome)
}

func fetchOfficialQuotaDoWithHome(binPath string, cmdEnv []string, pureHome string) QuotaSnapshot {
	if muted, muteReason := primaryQuotaProbeMuted(); muted {
		quotaMu.Lock()
		defer quotaMu.Unlock()
		if cachedQuota != nil {
			cp := cloneQuotaSnapshot(*cachedQuota)
			cp.Refreshing = false
			if cp.Error == "" {
				cp.Error = muteReason
			}
			return cp
		}
		nowStr := time.Now().UTC().Format(time.RFC3339)
		return QuotaSnapshot{
			Status:    "error",
			UpdatedAt: nowStr,
			Error:     muteReason,
			Groups:    []QuotaGroup{},
		}
	}

	// Zero-leak fastpath: when the shared ACP engine is already running for this profile and no
	// custom AGY_QUOTA_BIN override is configured, query `/usage` directly inside ACP (0 new
	// connections, 0 play.googleapis.com, 0 github.com, 0 tokens).
	if strings.TrimSpace(gwcfg.Current().QuotaBin) == "" && GlobalEngine != nil && GlobalEngine.IsAlive() {
		engBin, engHome, alive := GlobalEngine.StartedBinaryAndHome()
		sameHome := strings.TrimSpace(engHome) == "" || strings.TrimSpace(pureHome) == "" ||
			filepath.Clean(engHome) == filepath.Clean(pureHome)
		sameBin := true
		if strings.TrimSpace(engBin) != "" && strings.TrimSpace(binPath) != "" {
			resolvedReqBin := binPath
			if rBin, rErr := filepath.EvalSymlinks(binPath); rErr == nil && rBin != "" {
				resolvedReqBin = rBin
			}
			sameBin = filepath.Clean(engBin) == filepath.Clean(resolvedReqBin)
		}
		if alive && sameHome && sameBin {
			acpTZ := GlobalEngine.StartedTZ()
			if acpTZ == "" {
				acpTZ = lookupEnvSliceValue(cmdEnv, "TZ")
			}
			acpCtx, acpCancel := context.WithTimeout(context.Background(), 15*time.Second)
			acpSnap, acpModels, acpOK, acpErr := fetchOfficialQuotaViaActiveACP(acpCtx, GlobalEngine, acpTZ)
			acpCancel()
			if acpOK && acpErr == nil && len(acpSnap.Groups) > 0 {
				if ov := authoritativeAccountPlanTierOverride(); ov != "" {
					acpSnap.PlanTier = ov
					acpSnap.PlanLabel = planLabelForTier(ov)
				} else if hint := authoritativeAccountPlanTierHintFor(pureHome, binPath); hint != "" {
					acpSnap.PlanTier = hint
					acpSnap.PlanLabel = planLabelForTier(hint)
				} else if inferred := inferPlanTierFromAdvertisedModels(acpModels); inferred != "" {
					acpSnap.PlanTier = inferred
					acpSnap.PlanLabel = planLabelForTier(inferred)
					if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
						if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
							GlobalAccountManager.SetAccountPlanTierHint(prim.ID, inferred)
						}
					}
				}
				now := time.Now()
				stillExpired := quotaHasExpiredReset(acpSnap, now)
				if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
					if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok && prim.Enabled {
						GlobalAccountManager.ClearQuotaSyncAuthError(prim.ID)
					}
				}
				quotaMu.Lock()
				snapCopy := cloneQuotaSnapshot(acpSnap)
				cachedQuota = &snapCopy
				cachedQuotaAt = now
				lastQuotaErr = nil
				lastQuotaAttemptAt = now
				if stillExpired {
					quotaBackoffSteps++
				} else {
					quotaBackoffSteps = 0
				}
				quotaMu.Unlock()
				return acpSnap
			}
			if acpErr != nil && (IsTosViolationError(acpErr.Error()) || isVerificationRequiredMessage(acpErr.Error())) {
				errMsg := gwcfg.RedactSecretsInString(truncateRunes(acpErr.Error(), 700))
				if IsTosViolationError(errMsg) {
					TripTosCircuitBreaker(errMsg)
				}
				if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
					if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok && prim.Enabled {
						GlobalAccountManager.RecordQuotaSyncOutcome(prim.ID, errMsg)
					}
				}
				quotaMu.Lock()
				defer quotaMu.Unlock()
				nowErr := time.Now()
				lastQuotaAttemptAt = nowErr
				quotaBackoffSteps++
				if cachedQuota != nil {
					return markQuotaStaleLocked(errMsg)
				}
				nowErrISO := nowErr.UTC().Format(time.RFC3339)
				errSnap := QuotaSnapshot{
					Status:      "error",
					UpdatedAt:   nowErrISO,
					LastErrorAt: nowErrISO,
					Error:       errMsg,
					Groups:      []QuotaGroup{},
				}
				lastQuotaErr = &errSnap
				return errSnap
			}
		}
	}

	queueTimeout := auxCLIQueueTimeoutBackground
	if queueTimeout <= 0 {
		queueTimeout = 60 * time.Second
	}
	release, semErr := acquireAuxCLISlotBounded(context.Background(), queueTimeout)
	if semErr != nil {
		// Local aux CLI lock contention: do NOT misclassify as upstream /usage timeout
		// (check auth/proxy), do NOT trigger RecordQuotaSyncOutcome auth failover, and
		// do NOT increment quotaBackoffSteps aggressively.
		errMsg := fmt.Sprintf("local aux CLI queue busy (%s): %v", queueTimeout.Round(time.Second), semErr)
		quotaMu.Lock()
		defer quotaMu.Unlock()
		nowErr := time.Now()
		lastQuotaAttemptAt = nowErr
		if cachedQuota != nil {
			return cloneQuotaSnapshot(*cachedQuota)
		}
		nowErrISO := nowErr.UTC().Format(time.RFC3339)
		errSnap := QuotaSnapshot{
			Status:      "error",
			UpdatedAt:   nowErrISO,
			LastErrorAt: nowErrISO,
			Error:       errMsg,
			Groups:      []QuotaGroup{},
		}
		lastQuotaErr = &errSnap
		return errSnap
	}
	defer release()

	startQuota := time.Now()
	timeout := officialQuotaTimeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	probeBudget := func() time.Duration {
		// Fit comfortably inside peerQuotaLiteRefreshTimeout even after a slow /usage invocation.
		rem := 17*time.Second - time.Since(startQuota)
		if rem < 2*time.Second {
			rem = 2 * time.Second
		}
		if rem > quotaNetProbeTimeout {
			rem = quotaNetProbeTimeout
		}
		return rem
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	stdoutW := &authPromptAbortWriter{cancel: cancel}
	stderrW := &authPromptAbortWriter{cancel: cancel}
	args := buildQuotaUsageCLIArgs(pureHome)
	cmd := exec.CommandContext(ctx, binPath, args...)
	cmd.Dir = ensureDefaultAgentEmptyCwd()
	cmd.Env = wrapLeafAgyEnvWithTelemetryProxy(
		currentProcessAccountID(),
		lookupEnvSliceValue(cmdEnv, "HTTPS_PROXY"),
		[]string{pureHome, resolveIsolatedAgyHome(pureHome)},
		cmdEnv,
	)
	configureQuotaSubprocess(cmd)
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	err := cmd.Run()
	release()
	out := stdoutW.Bytes()
	if err != nil || len(out) == 0 {
		errMsg := "Empty /usage output"
		rawDiag := strings.TrimSpace(stderrW.String())
		if rawDiag == "" {
			rawDiag = strings.TrimSpace(string(out))
		}
		if isVerificationRequiredMessage(rawDiag) {
			// Keep up to 700 runes (redacted) so any Google verification HTTPS URL survives intact
			// into QuotaSnapshot.Error, RecordQuotaSyncOutcome, and federated dashboard views.
			diag := gwcfg.RedactSecretsInString(truncateRunes(rawDiag, 700))
			if err != nil {
				errMsg = gwcfg.RedactSecretsInString(err.Error()) + ": " + diag
			} else {
				errMsg = diag
			}
		} else if stdoutW.AuthTripped() || stderrW.AuthTripped() || hasInteractiveAuthPrompt(rawDiag) {
			errMsg = classifyQuotaAuthPromptWithTimeout(cmdEnv, probeBudget())
		} else if ctx.Err() == context.DeadlineExceeded {
			errMsg = fmt.Sprintf("timeout (%s) running /usage (check auth/proxy)", timeout.Round(time.Second))
		} else {
			diag := rawDiag
			if diag != "" {
				diag = gwcfg.RedactSecretsInString(truncateRunes(diag, 200))
			}
			if err != nil {
				base := gwcfg.RedactSecretsInString(err.Error())
				if diag != "" {
					errMsg = base + ": " + diag
				} else {
					errMsg = base
				}
			} else if diag != "" {
				errMsg = diag
			}
		}
		if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
			if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok && prim.Enabled {
				GlobalAccountManager.RecordQuotaSyncOutcome(prim.ID, errMsg)
			}
		}
		quotaMu.Lock()
		defer quotaMu.Unlock()
		nowErr := time.Now()
		lastQuotaAttemptAt = nowErr
		quotaBackoffSteps++
		if cachedQuota != nil {
			return markQuotaStaleLocked(errMsg)
		}
		nowErrISO := nowErr.UTC().Format(time.RFC3339)
		errSnap := QuotaSnapshot{
			Status:      "error",
			UpdatedAt:   nowErrISO,
			LastErrorAt: nowErrISO,
			Error:       errMsg,
			Groups:      []QuotaGroup{},
		}
		lastQuotaErr = &errSnap
		return errSnap
	}

	snap, parseErr := parseAndValidateOfficialUsageJSON(out)
	if parseErr != nil {
		errMsg := "Unparseable /usage output: " + gwcfg.RedactSecretsInString(parseErr.Error())
		if snippet := strings.TrimSpace(string(out)); snippet != "" {
			maxSnip := 160
			if isVerificationRequiredMessage(snippet) {
				maxSnip = 700
			}
			cleanSnip := gwcfg.RedactSecretsInString(truncateRunes(snippet, maxSnip))
			if isVerificationRequiredMessage(snippet) {
				errMsg = cleanSnip
			} else if hasInteractiveAuthPrompt(snippet) {
				classified := classifyQuotaAuthPromptWithTimeout(cmdEnv, probeBudget())
				errMsg = classified
				cleanSnip = classified
			}
			if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
				if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok && prim.Enabled {
					GlobalAccountManager.RecordQuotaSyncOutcome(prim.ID, cleanSnip)
				}
			}
		}
		quotaMu.Lock()
		defer quotaMu.Unlock()
		nowErr := time.Now()
		lastQuotaAttemptAt = nowErr
		quotaBackoffSteps++
		if cachedQuota != nil {
			return markQuotaStaleLocked(errMsg)
		}
		nowErrISO := nowErr.UTC().Format(time.RFC3339)
		errSnap := QuotaSnapshot{
			Status:      "error",
			UpdatedAt:   nowErrISO,
			LastErrorAt: nowErrISO,
			Error:       errMsg,
			Groups:      []QuotaGroup{},
		}
		lastQuotaErr = &errSnap
		return errSnap
	}
	groups := snap.Groups
	needBgCredits := false
	if len(groups) > 0 {
		if ov := authoritativeAccountPlanTierOverride(); ov != "" {
			snap.PlanTier = ov
			snap.PlanLabel = planLabelForTier(ov)
		} else {
			tier, label, definitive := detectQuotaPlanTierDetailed(snap)
			if definitive {
				snap.PlanTier = tier
				snap.PlanLabel = label
			} else {
				// Fast-path: check authoritativeAccountPlanTierHint() BEFORE spawning /credits.
				// When an authoritative hint exists, apply it immediately and refresh /credits
				// asynchronously in the background if the /credits cache is missing or stale.
				if hint := authoritativeAccountPlanTierHintFor(pureHome, binPath); hint != "" {
					snap.PlanTier = hint
					snap.PlanLabel = planLabelForTier(hint)
					if gwcfg.Current().AllowLegacyCreditsProbe {
						if _, fresh := cachedCreditsPlanTier(pureHome, binPath); !fresh {
							needBgCredits = true
						}
					}
				} else if gwcfg.Current().AllowLegacyCreditsProbe {
					if hint := resolveAuthoritativePlanTierFromCredits(binPath, cmdEnv, pureHome); hint != "" {
						snap.PlanTier = hint
						snap.PlanLabel = planLabelForTier(hint)
					}
				}
			}
			if snap.PlanTier != "" && !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
				if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
					GlobalAccountManager.SetAccountPlanTierHint(prim.ID, snap.PlanTier)
				}
			}
		}
	}
	now := time.Now()
	stillExpired := quotaHasExpiredReset(snap, now)
	if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		if prim, ok := GlobalAccountManager.GetPrimaryAccount(); ok && prim.Enabled {
			GlobalAccountManager.ClearQuotaSyncAuthError(prim.ID)
		}
	}
	quotaMu.Lock()
	snapCopy := cloneQuotaSnapshot(snap)
	cachedQuota = &snapCopy
	cachedQuotaAt = now
	lastQuotaErr = nil
	lastQuotaAttemptAt = now
	if stillExpired {
		quotaBackoffSteps++
	} else {
		quotaBackoffSteps = 0
	}
	quotaMu.Unlock()
	if needBgCredits {
		startBackgroundCreditsTierRefresh(binPath, cmdEnv, pureHome)
	}
	return snap
}

// markQuotaStaleLocked keeps the last good reading after a failed refresh but labels it, so the
// dashboard shows its age instead of presenting it as current. Caller holds quotaMu.
func markQuotaStaleLocked(errMsg string) QuotaSnapshot {
	cachedQuota.Status = "stale"
	cachedQuota.Error = errMsg
	cachedQuota.LastErrorAt = time.Now().UTC().Format(time.RFC3339)
	return *cachedQuota
}

func roundTo(v float64, decimals int) float64 {
	p := math.Pow(10, float64(decimals))
	return math.Round(v*p) / p
}

type annotatedStep struct {
	step   ParsedModelStep
	steady bool
	inTok  int64
	crTok  int64
	slack  int64
	miss   string
}

func stepTokenSplit(s ParsedModelStep) (in64, cr64, total, slack int64) {
	in64, cr64 = int64(s.RawIn), int64(s.RawCr)
	if in64 == 0 && cr64 == 0 {
		in64, cr64 = int64(s.AlignedIn), int64(s.AlignedCr)
	}
	if in64 < 0 {
		in64 = 0
	}
	if cr64 < 0 {
		cr64 = 0
	}
	total = clampedSumInt64(in64, cr64)
	slack = total / 10
	if slack < cacheHitSlackTokens {
		slack = cacheHitSlackTokens
	}
	return in64, cr64, total, slack
}

func stepGapMs(prev, cur ParsedModelStep) int64 {
	if prev.TsSec <= 0 {
		return 0
	}
	prevEndSec := prev.TsSec
	if prev.ElapsedMs > 0 {
		prevEndSec += int64(prev.ElapsedMs+500) / 1000
	}
	if prevEndSec > 0 && cur.TsSec > prevEndSec {
		return (cur.TsSec - prevEndSec) * 1000
	}
	return 0
}

func annotateSingleStep(s ParsedModelStep, lastModelBySid map[string]string, prevBySid map[string]ParsedModelStep) annotatedStep {
	in64, cr64, total, slack := stepTokenSplit(s)
	if total <= 0 {
		return annotatedStep{step: s, steady: false}
	}
	mk := s.ModelID
	if mk == "" {
		mk = UnknownModel.ID
	}
	lsid := strings.ToLower(strings.TrimSpace(s.SessionID))
	isSteady := false
	miss := ""
	if lsid != "" {
		prevModel, seenModel := lastModelBySid[lsid]
		prev, hasPrev := prevBySid[lsid]
		if seenModel {
			isSteady = prevModel == mk
		}
		if isSteady && hasPrev {
			prevIn, prevCr, _, _ := stepTokenSplit(prev)
			modelSwitched := prev.ModelID != "" && s.ModelID != "" && prev.ModelID != s.ModelID
			miss = classifyCacheMissSpec(prevIn, prevCr, in64, cr64, stepGapMs(prev, s), modelSwitched)
		}
		lastModelBySid[lsid] = mk
		prevBySid[lsid] = s
	}
	return annotatedStep{
		step:   s,
		steady: isSteady,
		inTok:  in64,
		crTok:  cr64,
		slack:  slack,
		miss:   miss,
	}
}

// annotateSteadySteps marks continuation steps across chronological steps before window slicing so
// rolling windows retain warm continuation steps and in-session model_switch cold prefixes are excluded.
func annotateSteadySteps(steps []ParsedModelStep) []annotatedStep {
	return annotateSteadyStepsWithSeed(steps, nil)
}

func annotateSteadyStepsWithSeed(steps []ParsedModelStep, seedPrevBySid map[string]ParsedModelStep) []annotatedStep {
	out := make([]annotatedStep, len(steps))
	lastModelBySid := make(map[string]string, 64+len(seedPrevBySid))
	prevBySid := make(map[string]ParsedModelStep, 64+len(seedPrevBySid))
	for lsid, prev := range seedPrevBySid {
		mk := prev.ModelID
		if mk == "" {
			mk = UnknownModel.ID
		}
		lastModelBySid[lsid] = mk
		prevBySid[lsid] = prev
	}
	for i, s := range steps {
		out[i] = annotateSingleStep(s, lastModelBySid, prevBySid)
	}
	return out
}

type windowStepAccumulator struct {
	agg       WindowAggregate
	ttftSum   int64
	ttftCnt   int
	e2eOutSum int64
	e2eMsSum  int64
	decOutSum int64
	decMsSum  int64
	byModel   map[string]*ModelAggregate
	order     []string
}

func newWindowStepAccumulator() *windowStepAccumulator {
	return &windowStepAccumulator{
		byModel: map[string]*ModelAggregate{},
	}
}

func (a *windowStepAccumulator) add(item annotatedStep) {
	s := item.step
	a.agg.StepsCount++
	if s.QuotaGroup == "3p" {
		a.agg.ThirdPoolCostUsd += s.CostUsd
	} else {
		a.agg.GeminiPoolCostUsd += s.CostUsd
	}
	mk := s.ModelID
	if mk == "" {
		mk = UnknownModel.ID
	}
	mm := a.byModel[mk]
	if mm == nil {
		lbl, fam, qg := s.ModelLabel, s.ModelFamily, s.QuotaGroup
		if lbl == "" {
			lbl, fam, qg = UnknownModel.Label, "other", "gemini"
		}
		mm = &ModelAggregate{ModelID: mk, ModelLabel: lbl, Family: fam, QuotaGroup: qg, Tiers: map[string]int{}}
		a.byModel[mk] = mm
		a.order = append(a.order, mk)
	}
	mm.Steps++
	if s.SourceCategory == "CLAUDE_GW" {
		mm.ClaudeGwSteps++
	}
	mm.RawIn += int64(s.RawIn)
	mm.RawCr += int64(s.RawCr)
	mm.OutTok += int64(s.OutTok)
	mm.ThTok += int64(s.ThTok)
	mm.CostUsd += s.CostUsd
	mm.SavedUsd += s.SavedUsd
	if s.ModelTier != "" {
		mm.Tiers[s.ModelTier]++
	}
	if tot := clampedSumInt64(item.inTok, item.crTok); tot > 0 && item.steady {
		mm.SteadySteps++
		if item.miss == "" {
			mm.SteadyHits++
		} else if m := GetModelOrRetired(s.ModelID); m != nil && item.inTok > item.slack {
			p := m.PricingAt(s.TsSec)
			mm.MissResendUsd += float64(item.inTok-item.slack) * (p.InPerM - p.CachedPerM) / 1e6
		}
	}
	if isServedModelMismatch(s.ModelID, s.ModelTier, s.ServedModel) {
		mm.ServedMismatch++
		if mm.ServedVariantCounts == nil {
			mm.ServedVariantCounts = map[string]int{}
		}
		mm.ServedVariantCounts[s.ServedModel]++
	}
	if s.TtftMs > 0 && s.TtftMs < 300000 {
		mm.ttftSum += int64(s.TtftMs)
		mm.ttftCnt++
	}
	if s.OutTok > 0 && s.ElapsedMs > 0 && s.ElapsedMs < 600000 {
		mm.e2eOutSum += int64(s.OutTok)
		mm.e2eMsSum += int64(s.ElapsedMs)
	}
	if s.DecodeTps > 0 && s.StreamMs > 0 && s.StreamMs < 600000 && (s.ElapsedMs == 0 || s.ElapsedMs < 600000) && s.OutTok > 0 {
		mm.decOutSum += int64(s.OutTok)
		mm.decMsSum += int64(s.StreamMs)
	}
	if s.SourceSide == "WIN" {
		a.agg.WinSteps++
		a.agg.WinCostUsd += s.CostUsd
	} else {
		a.agg.WslSteps++
		a.agg.WslCostUsd += s.CostUsd
		if s.SourceCategory == "CLAUDE_GW" {
			a.agg.ClaudeGwSteps++
			a.agg.ClaudeGwCostUsd += s.CostUsd
		} else {
			a.agg.WslHostSteps++
			a.agg.WslHostCostUsd += s.CostUsd
		}
	}
	a.agg.RawIn += int64(s.RawIn)
	a.agg.RawCr += int64(s.RawCr)
	a.agg.AlignedIn += int64(s.AlignedIn)
	a.agg.AlignedCr += int64(s.AlignedCr)
	a.agg.OutTok += int64(s.OutTok)
	a.agg.ThTok += int64(s.ThTok)
	if s.HasThinking {
		a.agg.ThinkingStepsCount++
	}
	a.agg.InputCostUsd += s.InputCostUsd
	a.agg.CacheCostUsd += s.CacheCostUsd
	a.agg.OutputCostUsd += s.OutputCostUsd
	a.agg.ThinkCostUsd += s.ThinkCostUsd
	a.agg.CostUsd += s.CostUsd
	a.agg.Base1xCostUsd += s.Base1xCostUsd
	a.agg.NoCacheCostUsd += s.NoCacheCostUsd
	a.agg.SavedUsd += s.SavedUsd
	if s.RawCr > 0 {
		a.agg.HitSteps++
	}
	tot := s.AlignedIn + s.AlignedCr
	if tot > 0 && float64(s.AlignedCr)/float64(tot) >= 0.99 {
		a.agg.Hits99++
	}
	if s.TtftMs > 0 && s.TtftMs < 300000 {
		a.ttftSum += int64(s.TtftMs)
		a.ttftCnt++
	}
	if s.OutTok > 0 && s.ElapsedMs > 0 && s.ElapsedMs < 600000 {
		a.e2eOutSum += int64(s.OutTok)
		a.e2eMsSum += int64(s.ElapsedMs)
	}
	if s.DecodeTps > 0 && s.StreamMs > 0 && s.StreamMs < 600000 && (s.ElapsedMs == 0 || s.ElapsedMs < 600000) && s.OutTok > 0 {
		a.decOutSum += int64(s.OutTok)
		a.decMsSum += int64(s.StreamMs)
	}
}

func (a *windowStepAccumulator) finalize() WindowAggregate {
	agg := a.agg
	agg.TotalPromptTokens = agg.RawIn + agg.RawCr
	if agg.RawIn+agg.RawCr > 0 {
		agg.RawHitRate = roundTo(float64(agg.RawCr)/float64(agg.RawIn+agg.RawCr)*100, 2)
	}
	if agg.AlignedIn+agg.AlignedCr > 0 {
		agg.AlignedHitRate = roundTo(float64(agg.AlignedCr)/float64(agg.AlignedIn+agg.AlignedCr)*100, 2)
	}
	if a.ttftCnt > 0 {
		agg.AvgTtftMs = int(a.ttftSum / int64(a.ttftCnt))
	}
	if a.e2eMsSum > 0 && a.e2eOutSum > 0 {
		agg.AvgTps = roundTo(float64(a.e2eOutSum)/(float64(a.e2eMsSum)/1000.0), 1)
	}
	if a.decMsSum > 0 && a.decOutSum > 0 {
		agg.AvgDecodeTps = roundTo(float64(a.decOutSum)/(float64(a.decMsSum)/1000.0), 1)
	}
	agg.InputCostUsd = roundTo(agg.InputCostUsd, 4)
	agg.CacheCostUsd = roundTo(agg.CacheCostUsd, 4)
	agg.OutputCostUsd = roundTo(agg.OutputCostUsd, 4)
	agg.ThinkCostUsd = roundTo(agg.ThinkCostUsd, 4)
	agg.CostUsd = roundTo(agg.CostUsd, 4)
	agg.WslCostUsd = roundTo(agg.WslCostUsd, 4)
	agg.WinCostUsd = roundTo(agg.WinCostUsd, 4)
	agg.ClaudeGwCostUsd = roundTo(agg.ClaudeGwCostUsd, 4)
	agg.WslHostCostUsd = roundTo(agg.WslHostCostUsd, 4)
	agg.Base1xCostUsd = roundTo(agg.Base1xCostUsd, 4)
	agg.NoCacheCostUsd = roundTo(agg.NoCacheCostUsd, 4)
	agg.SavedUsd = roundTo(agg.SavedUsd, 4)
	agg.GeminiPoolCostUsd = roundTo(agg.GeminiPoolCostUsd, 4)
	agg.ThirdPoolCostUsd = roundTo(agg.ThirdPoolCostUsd, 4)
	agg.Models = make([]ModelAggregate, 0, len(a.order))
	for _, k := range a.order {
		m := a.byModel[k]
		if m.RawIn+m.RawCr > 0 {
			m.HitRate = roundTo(float64(m.RawCr)/float64(m.RawIn+m.RawCr)*100, 2)
		}
		if m.ttftCnt > 0 {
			m.AvgTtftMs = int(m.ttftSum / int64(m.ttftCnt))
		}
		if m.e2eMsSum > 0 && m.e2eOutSum > 0 {
			m.AvgTps = roundTo(float64(m.e2eOutSum)/(float64(m.e2eMsSum)/1000.0), 1)
		}
		if m.decMsSum > 0 && m.decOutSum > 0 {
			m.AvgDecodeTps = roundTo(float64(m.decOutSum)/(float64(m.decMsSum)/1000.0), 1)
		}
		m.CostUsd = roundTo(m.CostUsd, 4)
		m.SavedUsd = roundTo(m.SavedUsd, 4)
		if m.SteadySteps > 0 {
			m.SteadyHitRate = roundTo(float64(m.SteadyHits)/float64(m.SteadySteps)*100, 1)
		}
		m.MissResendUsd = roundTo(m.MissResendUsd, 4)
		if len(m.ServedVariantCounts) > 0 {
			vars := make([]string, 0, len(m.ServedVariantCounts))
			for v := range m.ServedVariantCounts {
				vars = append(vars, v)
			}
			sort.Strings(vars)
			m.ServedVariants = vars
		}
		agg.Models = append(agg.Models, *m)
	}
	sort.SliceStable(agg.Models, func(i, j int) bool {
		if agg.Models[i].CostUsd != agg.Models[j].CostUsd {
			return agg.Models[i].CostUsd > agg.Models[j].CostUsd
		}
		return agg.Models[i].Steps > agg.Models[j].Steps
	})
	return agg
}

func AggregateSteps(steps []ParsedModelStep) WindowAggregate {
	return aggregateAnnotatedSteps(annotateSteadySteps(steps))
}

func aggregateAnnotatedSteps(items []annotatedStep) WindowAggregate {
	acc := newWindowStepAccumulator()
	for _, item := range items {
		acc.add(item)
	}
	return acc.finalize()
}

func filterSteps(steps []ParsedModelStep, keep func(*ParsedModelStep) bool) []ParsedModelStep {
	out := make([]ParsedModelStep, 0, len(steps))
	for i := range steps {
		if keep(&steps[i]) {
			out = append(out, steps[i])
		}
	}
	return out
}

func findGroup(groups []QuotaGroup, re *regexp.Regexp) *QuotaGroup {
	for i := range groups {
		if re.MatchString(strings.ToLower(groups[i].Name)) {
			return &groups[i]
		}
	}
	return nil
}

func findBucket(g *QuotaGroup, window string) *QuotaBucket {
	if g == nil {
		return nil
	}
	for i := range g.Buckets {
		if g.Buckets[i].Window == window {
			return &g.Buckets[i]
		}
	}
	return nil
}

const (
	quotaWindowStartSkewSec       = 15
	quotaStepUpperSkewSec         = 5
	maxStepDurationSkewSec        = 300
	windowStartRoundingSec        = 300
	quotaWindowBoundaryMaxEntries = 256
)

type quotaWindowBoundaryState struct {
	activeResetUnix  int64
	clampedStartUnix int64
	hardFloorUnix    int64
	prevResetUnix    int64
	lastIdleReadUnix int64
	updatedAt        time.Time
}

var (
	quotaWindowBoundaryMu sync.Mutex
	quotaWindowBoundaries = map[string]quotaWindowBoundaryState{}
)

func resetQuotaWindowBoundaryTrackerForTest() {
	quotaWindowBoundaryMu.Lock()
	quotaWindowBoundaries = map[string]quotaWindowBoundaryState{}
	quotaWindowBoundaryMu.Unlock()
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func clampWindowStartForRounding(startSec, readUnix int64, idle bool) int64 {
	if !idle && readUnix > 0 && startSec > readUnix && startSec-readUnix <= windowStartRoundingSec {
		return startSec - windowStartRoundingSec
	}
	return startSec
}

// resolveEffectiveWindowStart computes the effective window start and hard lower boundary for a
// quota bucket, persisting any upward-rounding clamp across subsequent /usage polls (where
// readUnix advances past rawStartSec while ResetTime stays fixed) and bounding below at the
// ended window's resetTime / last idle read so back-to-back rollovers never leak prior steps.
func resolveEffectiveWindowStart(accountID, group, window string, b *QuotaBucket, nowSec, lengthSec, readUnix int64, idle bool) (effectiveStart int64, hardFloor int64) {
	rawStartSec := windowStartUnix(b, nowSec, lengthSec)
	if b == nil || b.ResetTime == "" {
		return rawStartSec, 0
	}
	rt, err := time.Parse(time.RFC3339, b.ResetTime)
	if err != nil {
		return rawStartSec, 0
	}
	resetUnix := rt.Unix()
	key := normalizeQuotaDeltaKey(accountID) + "|" + group + "|" + window

	quotaWindowBoundaryMu.Lock()
	defer quotaWindowBoundaryMu.Unlock()

	st, hasSt := quotaWindowBoundaries[key]
	if !hasSt && len(quotaWindowBoundaries) >= quotaWindowBoundaryMaxEntries {
		oldestKey := ""
		var oldestAt time.Time
		for k, v := range quotaWindowBoundaries {
			if oldestKey == "" || v.updatedAt.Before(oldestAt) {
				oldestKey = k
				oldestAt = v.updatedAt
			}
		}
		if oldestKey != "" {
			delete(quotaWindowBoundaries, oldestKey)
		}
	}

	if idle {
		if hasSt && st.activeResetUnix > 0 {
			if readUnix > 0 && st.activeResetUnix <= readUnix {
				st.prevResetUnix = st.activeResetUnix
				st.activeResetUnix = 0
				st.clampedStartUnix = 0
				st.hardFloorUnix = 0
			} else if readUnix > 0 && st.activeResetUnix-readUnix > lengthSec+windowStartRoundingSec {
				st = quotaWindowBoundaryState{}
			}
		}
		if readUnix > 0 && (st.lastIdleReadUnix == 0 || readUnix >= st.lastIdleReadUnix || st.lastIdleReadUnix-readUnix > lengthSec) {
			st.lastIdleReadUnix = readUnix
		}
		st.updatedAt = time.Now()
		quotaWindowBoundaries[key] = st
		return rawStartSec, 0
	}

	if hasSt && st.activeResetUnix > 0 && absInt64(st.activeResetUnix-resetUnix) <= 120 {
		if st.clampedStartUnix > 0 {
			return st.clampedStartUnix, st.hardFloorUnix
		}
	}

	if hasSt && st.activeResetUnix > 0 {
		if resetUnix > st.activeResetUnix+120 {
			st.prevResetUnix = st.activeResetUnix
		} else if resetUnix < st.activeResetUnix-120 {
			st = quotaWindowBoundaryState{}
		}
	}

	var priorFloor int64
	if st.prevResetUnix > 0 && st.prevResetUnix <= rawStartSec && rawStartSec-st.prevResetUnix <= windowStartRoundingSec {
		priorFloor = st.prevResetUnix
	}
	if st.lastIdleReadUnix > 0 && st.lastIdleReadUnix <= rawStartSec && rawStartSec-st.lastIdleReadUnix <= windowStartRoundingSec {
		if st.lastIdleReadUnix > priorFloor {
			priorFloor = st.lastIdleReadUnix
		}
	}

	effectiveStart = rawStartSec
	hardFloor = priorFloor
	if readUnix > 0 && rawStartSec > readUnix && rawStartSec-readUnix <= windowStartRoundingSec {
		candidate := rawStartSec - windowStartRoundingSec
		if priorFloor > candidate {
			candidate = priorFloor
		}
		effectiveStart = candidate
	} else if priorFloor > 0 && priorFloor < rawStartSec {
		// Even when the first /usage refresh after window opening happens after rawStartSec
		// (e.g. 3m cache TTL), no step completing after priorFloor can belong to the ended window.
		effectiveStart = priorFloor
	}

	st.activeResetUnix = resetUnix
	st.clampedStartUnix = effectiveStart
	st.hardFloorUnix = hardFloor
	st.updatedAt = time.Now()
	quotaWindowBoundaries[key] = st
	return effectiveStart, hardFloor
}

func stepEndSec(s ParsedModelStep) int64 {
	endSec := s.TsSec
	if s.ElapsedMs > 0 {
		durMs := int64(s.ElapsedMs)
		if durMs > maxStepDurationSkewSec*1000 {
			durMs = maxStepDurationSkewSec * 1000
		}
		endSec += (durMs + 999) / 1000
	}
	return endSec
}

func quotaBucketExpired(b *QuotaBucket, now time.Time) bool {
	if b == nil || b.ResetTime == "" || now.IsZero() {
		return false
	}
	rt, err := time.Parse(time.RFC3339, b.ResetTime)
	if err != nil {
		return false
	}
	return now.Unix() >= rt.Unix()
}

func windowStartUnix(b *QuotaBucket, nowSec, lengthSec int64) int64 {
	if b != nil && b.ResetTime != "" {
		if t, err := time.Parse(time.RFC3339, b.ResetTime); err == nil {
			return t.Unix() - lengthSec
		}
	}
	// When an official bucket reports non-zero usage while omitting resetTime (e.g., 3p-5h while
	// 3p-weekly is at 0% remaining), fall back to the rolling window [now - length, now] rather
	// than filtering out all historical steps with start = now.
	if b != nil && b.UsedFraction > 0.0005 {
		return nowSec - lengthSec
	}
	return nowSec
}

// inOfficialWindow matches local usage_steps against an official quota bucket [reset - length, reset).
// agy records step start time in ts_sec, whereas cloudcode-pa anchors resetTime when the opening
// generation finishes billing, so the opening step can have ts_sec < reset - length by its elapsed
// duration plus sub-second/clock skew. When /usage reported an idle window at readUnix, historical
// steps from the ended window are excluded while brand-new steps strictly after readUnix (occurring
// within the 3m /usage cache TTL) are retained.
func hasValidBucketResetTime(b *QuotaBucket) bool {
	if b == nil || b.ResetTime == "" {
		return false
	}
	_, err := time.Parse(time.RFC3339, b.ResetTime)
	return err == nil
}

func inOfficialWindow(s ParsedModelStep, b *QuotaBucket, startSec int64, idle bool, readUnix int64) bool {
	validReset := hasValidBucketResetTime(b)
	effectiveStart := startSec
	if validReset {
		effectiveStart = clampWindowStartForRounding(startSec, readUnix, idle)
	}
	return inOfficialWindowFast(s, validReset, effectiveStart, 0, idle, readUnix)
}

func inOfficialWindowFast(s ParsedModelStep, hasValidReset bool, effectiveStart, hardFloor int64, idle bool, readUnix int64) bool {
	if idle {
		return readUnix > 0 && s.TsSec > readUnix
	}
	if hasValidReset {
		minEndSec := effectiveStart - quotaWindowStartSkewSec
		if hardFloor > minEndSec {
			minEndSec = hardFloor
		}
		return stepEndSec(s) >= minEndSec
	}
	return s.TsSec >= effectiveStart
}

func effectivePoolRem(rem5h, remWeekly *float64) (*float64, string) {
	switch {
	case rem5h != nil && remWeekly != nil:
		if *remWeekly+0.005 < *rem5h {
			v := *remWeekly
			return &v, "weekly"
		}
		v := *rem5h
		return &v, "5h"
	case rem5h != nil:
		v := *rem5h
		return &v, "5h"
	case remWeekly != nil:
		v := *remWeekly
		return &v, "weekly"
	default:
		return nil, ""
	}
}

func buildPoolWindow(b *QuotaBucket, steps []ParsedModelStep) PoolWindow {
	return buildPoolWindowAnnotated(b, annotateSteadySteps(steps))
}

func buildPoolWindowAnnotated(b *QuotaBucket, steps []annotatedStep) PoolWindow {
	agg := aggregateAnnotatedSteps(steps)
	pw := PoolWindow{LocalCostUsd: roundTo(agg.CostUsd, 2), Steps: agg.StepsCount, Models: agg.Models}
	if b != nil {
		used, rem := b.UsedFraction, b.RemainingFraction
		pw.Reset = b.ResetTime
		pw.UsedFraction = &used
		pw.RemainingFraction = &rem
		if used > 0.005 && agg.CostUsd > 0 {
			v := roundTo(agg.CostUsd/used, 2)
			pw.ImpliedCapUsd = &v
		}
	}
	return pw
}

// classifyPoolQuota decides how trustworthy a pool reading is. g is the pool's official group.
func classifyPoolQuota(snap QuotaSnapshot, g *QuotaGroup, now time.Time) PoolQuotaState {
	st := PoolQuotaState{UpdatedAt: snap.UpdatedAt, Error: snap.Error}
	switch {
	case snap.Status == QuotaStateLoading:
		st.State = QuotaStateLoading
		st.UpdatedAt = ""
	case snap.Status == "error":
		st.State = QuotaStateError
		st.UpdatedAt = ""
	case g == nil || (findBucket(g, "5h") == nil && findBucket(g, "weekly") == nil):
		st.State = QuotaStateNotEnabled
	case snap.Status == "stale":
		st.State = QuotaStateStale
	default:
		st.State = QuotaStateKnown
		if t, err := time.Parse(time.RFC3339, snap.UpdatedAt); err == nil && now.Sub(t) > quotaStaleAfter {
			st.State = QuotaStateStale
		}
	}
	return st
}

// quotaWindowIdle reports an official window that has not started: the previous one ended, /usage
// says 0% used and the reset is one full window length after the read (2026-11-11 F1: the pool shows
// "resets in 5h" from the moment it is read until the next request opens a new window).
func quotaWindowIdle(b *QuotaBucket, readAt string, length time.Duration) bool {
	if b == nil || b.UsedFraction > 1e-6 {
		return false
	}
	reset, err1 := time.Parse(time.RFC3339, b.ResetTime)
	read, err2 := time.Parse(time.RFC3339, readAt)
	if err1 != nil || err2 != nil {
		return false
	}
	d := reset.Sub(read) - length
	return d >= -10*time.Minute && d <= 10*time.Minute
}

func pctUsdPtr(capUsd float64, frac *float64) *float64 {
	if frac == nil || capUsd <= 0 {
		return nil
	}
	v := roundTo(capUsd**frac, 2)
	return &v
}

func tokensPtr(usd *float64, perM float64) *int64 {
	if usd == nil || perM <= 0 {
		return nil
	}
	v := int64(math.Round((*usd / perM) * 1e6))
	return &v
}

func bucketFracs(b *QuotaBucket) (used, rem *float64) {
	if b == nil {
		return nil, nil
	}
	u, r := b.UsedFraction, b.RemainingFraction
	return &u, &r
}

func descriptionHasProPlanCue(desc string) bool {
	low := strings.ToLower(desc)
	return strings.Contains(low, "pro plan") ||
		strings.Contains(low, "google ai pro") ||
		strings.Contains(low, "g1-pro") ||
		strings.Contains(low, "ai pro")
}

func descriptionHasUltra5xPlanCue(desc string) bool {
	low := strings.ToLower(desc)
	return strings.Contains(low, "ultra") && (strings.Contains(low, "5x") || strings.Contains(low, "5×"))
}

func descriptionHasUltraPlanCue(desc string) bool {
	if descriptionHasUltra5xPlanCue(desc) {
		return false
	}
	low := strings.ToLower(desc)
	return strings.Contains(low, "google ai ultra") ||
		strings.Contains(low, "ai ultra") ||
		strings.Contains(low, "ultra plan") ||
		strings.Contains(low, "20x")
}

// detectQuotaPlanTierDetailed identifies whether the official /usage snapshot belongs to Google AI Pro,
// Google AI Ultra 5x, or Google AI Ultra (20x) and reports whether the heuristic signal was definitive.
func detectQuotaPlanTierDetailed(snap QuotaSnapshot) (tier, label string, definitive bool) {
	if descriptionHasUltra5xPlanCue(snap.SummaryDescription) {
		return "ultra_5x", "Ultra 5x", true
	}
	if descriptionHasProPlanCue(snap.SummaryDescription) {
		return "pro", "AI Pro", true
	}
	hasGemini := false
	geminiHasCarbon := false
	geminiHasDesc := false
	sawArgon := false
	sawUltraCue := descriptionHasUltraPlanCue(snap.SummaryDescription)
	for _, g := range snap.Groups {
		lowName := strings.ToLower(strings.TrimSpace(g.Name))
		lowDesc := strings.ToLower(g.Description)
		if strings.Contains(lowName, "argon") && lowName != "gemini models" {
			sawArgon = true
		}
		if descriptionHasUltra5xPlanCue(lowDesc) {
			return "ultra_5x", "Ultra 5x", true
		}
		if descriptionHasProPlanCue(lowDesc) {
			return "pro", "AI Pro", true
		}
		if descriptionHasUltraPlanCue(lowDesc) {
			sawUltraCue = true
		}
		for _, b := range g.Buckets {
			if strings.Contains(strings.ToLower(b.ID), "argon") {
				sawArgon = true
			}
			if descriptionHasUltra5xPlanCue(b.Description) {
				return "ultra_5x", "Ultra 5x", true
			}
			if descriptionHasProPlanCue(b.Description) {
				return "pro", "AI Pro", true
			}
			if descriptionHasUltraPlanCue(b.Description) {
				sawUltraCue = true
			}
		}
		if lowName == "gemini models" || strings.Contains(lowName, "gemini") {
			hasGemini = true
			if strings.TrimSpace(lowDesc) != "" {
				geminiHasDesc = true
				if strings.Contains(lowDesc, "carbon") {
					geminiHasCarbon = true
				}
			}
		}
	}
	if sawUltraCue {
		return "ultra", "Ultra 20x", true
	}
	if sawArgon || (hasGemini && geminiHasDesc && !geminiHasCarbon) {
		return "pro", "AI Pro", false
	}
	return "ultra", "Ultra 20x", false
}

// detectQuotaPlanTier identifies whether the official /usage snapshot belongs to a Google AI Pro
// plan or a Google AI Ultra (20x) plan so pool dollar caps ($10/$35 & $2.50/$5 vs $200/$800 & $25/$50)
// match the account's actual subscription limits.
func detectQuotaPlanTier(groups []QuotaGroup) (tier, label string) {
	t, l, _ := detectQuotaPlanTierDetailed(QuotaSnapshot{Groups: groups})
	return t, l
}

var (
	reGeminiModelsGroup   = regexp.MustCompile(`^gemini\s+models$`)
	reGeminiFallbackGroup = regexp.MustCompile(`gemini`)
	reArgonGroup          = regexp.MustCompile(`argon`)
	reThirdPartyGroup     = regexp.MustCompile(`claude|gpt`)
)

// buildQuotaView joins the official /usage snapshot with local usage steps: per-pool trust state,
// official-window aggregates (start = reset - window length), rolling aggregates and the dollar /
// token deduction. Unknown pools yield nil numbers instead of a full pool.
func buildQuotaView(quota QuotaSnapshot, allSteps []ParsedModelStep, now time.Time) (QuotaSnapshot, map[string]WindowAggregate) {
	annotatedAll := annotateSteadySteps(allSteps)
	allTimeAgg := aggregateAnnotatedSteps(annotatedAll)
	return buildQuotaViewAnnotated(quota, annotatedAll, &allTimeAgg, now)
}

func buildQuotaViewAnnotated(quota QuotaSnapshot, annotatedAll []annotatedStep, precomputedAllTime *WindowAggregate, now time.Time) (QuotaSnapshot, map[string]WindowAggregate) {
	ovTier := authoritativeAccountPlanTierOverride()
	hintTier := normalizePlanTierHint(quota.PlanTier)
	if hintTier == "" {
		hintTier = authoritativeAccountPlanTierHint()
	}
	if ovTier != "" {
		quota.PlanTier = ovTier
		quota.PlanLabel = planLabelForTier(ovTier)
	} else if len(quota.Groups) == 0 {
		if hintTier != "" {
			quota.PlanTier = hintTier
			quota.PlanLabel = planLabelForTier(hintTier)
		} else {
			quota.PlanTier = ""
			quota.PlanLabel = ""
		}
	} else {
		planTier, planLabel, definitive := detectQuotaPlanTierDetailed(quota)
		if !definitive && hintTier != "" {
			planTier = hintTier
			planLabel = planLabelForTier(hintTier)
		}
		quota.PlanTier = planTier
		quota.PlanLabel = planLabel
	}
	gemPricing := DefaultGeminiPricing
	claudePricing := DefaultClaudePoolPricing
	if quota.PlanTier == "pro" {
		gemPricing = ProGeminiPricing
		claudePricing = ProClaudePoolPricing
	} else if quota.PlanTier == "ultra_5x" {
		// 5x dollar caps are not published by /usage; preserve real fractions without inventing 20x caps.
		gemPricing.Cap5hUsd, gemPricing.CapWeeklyUsd = 0, 0
		claudePricing.Cap5hUsd, claudePricing.CapWeeklyUsd = 0, 0
	}

	geminiGroup := findGroup(quota.Groups, reGeminiModelsGroup)
	if geminiGroup == nil {
		geminiGroup = findGroup(quota.Groups, reGeminiFallbackGroup)
	}
	gemState := classifyPoolQuota(quota, geminiGroup, now)
	quota.GeminiPool = &gemState
	gemKnown := gemState.State == QuotaStateKnown || gemState.State == QuotaStateStale

	if argonGroup := findGroup(quota.Groups, reArgonGroup); argonGroup != nil && argonGroup != geminiGroup {
		arState := classifyPoolQuota(quota, argonGroup, now)
		arBucket := findBucket(argonGroup, "weekly")
		winName := "weekly"
		if arBucket == nil {
			arBucket = findBucket(argonGroup, "5h")
			winName = "5h"
		}
		used, rem := bucketFracs(arBucket)
		resetTime := ""
		if arBucket != nil {
			resetTime = arBucket.ResetTime
		}
		quota.ArgonPool = &ExtraPoolQuota{
			GroupName:         argonGroup.Name,
			State:             arState.State,
			UpdatedAt:         arState.UpdatedAt,
			Window:            winName,
			RemainingFraction: rem,
			UsedFraction:      used,
			ResetTime:         resetTime,
		}
	}

	var b5h, bWeekly *QuotaBucket
	if gemKnown {
		b5h, bWeekly = findBucket(geminiGroup, "5h"), findBucket(geminiGroup, "weekly")
	}

	nowSec := now.Unix()
	var readUnix int64
	if rt, err := time.Parse(time.RFC3339, quota.UpdatedAt); err == nil {
		readUnix = rt.Unix()
	}
	acctScope := currentProcessAccountID()
	idle5h := quotaWindowIdle(b5h, quota.UpdatedAt, 5*time.Hour)
	idleWeekly := quotaWindowIdle(bWeekly, quota.UpdatedAt, 7*24*time.Hour)
	start5hSec, hardFloor5h := resolveEffectiveWindowStart(acctScope, "gemini", "5h", b5h, nowSec, 5*3600, readUnix, idle5h)
	startWeeklySec, hardFloorWeekly := resolveEffectiveWindowStart(acctScope, "gemini", "weekly", bWeekly, nowSec, 7*86400, readUnix, idleWeekly)

	thirdGroup := findGroup(quota.Groups, reThirdPartyGroup)
	tpState := classifyPoolQuota(quota, thirdGroup, now)
	tpKnown := tpState.State == QuotaStateKnown || tpState.State == QuotaStateStale
	var tp5h, tpWk *QuotaBucket
	if tpKnown {
		tp5h, tpWk = findBucket(thirdGroup, "5h"), findBucket(thirdGroup, "weekly")
	}
	tpIdle5h := quotaWindowIdle(tp5h, quota.UpdatedAt, 5*time.Hour)
	tpIdleWk := quotaWindowIdle(tpWk, quota.UpdatedAt, 7*24*time.Hour)
	tpStart5h, tpHardFloor5h := resolveEffectiveWindowStart(acctScope, "3p", "5h", tp5h, nowSec, 5*3600, readUnix, tpIdle5h)
	tpStartWk, tpHardFloorWk := resolveEffectiveWindowStart(acctScope, "3p", "weekly", tpWk, nowSec, 7*86400, readUnix, tpIdleWk)

	validGem5h := hasValidBucketResetTime(b5h)
	validGemWk := hasValidBucketResetTime(bWeekly)
	validTp5h := hasValidBucketResetTime(tp5h)
	validTpWk := hasValidBucketResetTime(tpWk)

	var steps5h, stepsWeekly, gemSteps5h, gemStepsWeekly, tpSteps5h, tpStepsWk []annotatedStep
	var stepsRolling5h, stepsRolling7d, steps24h []annotatedStep
	var gem5hAtQuotaCost, gemWeeklyAtQuotaCost float64
	for _, item := range annotatedAll {
		s := item.step
		if s.QuotaGroup == "3p" {
			if tpKnown && inOfficialWindowFast(s, validTp5h, tpStart5h, tpHardFloor5h, tpIdle5h, readUnix) {
				tpSteps5h = append(tpSteps5h, item)
				steps5h = append(steps5h, item)
			}
			if tpKnown && inOfficialWindowFast(s, validTpWk, tpStartWk, tpHardFloorWk, tpIdleWk, readUnix) {
				tpStepsWk = append(tpStepsWk, item)
				stepsWeekly = append(stepsWeekly, item)
			}
		} else {
			if gemKnown && inOfficialWindowFast(s, validGem5h, start5hSec, hardFloor5h, idle5h, readUnix) {
				gemSteps5h = append(gemSteps5h, item)
				steps5h = append(steps5h, item)
				if readUnix <= 0 || stepEndSec(s) <= readUnix+quotaStepUpperSkewSec {
					gem5hAtQuotaCost += s.CostUsd
				}
			}
			if gemKnown && inOfficialWindowFast(s, validGemWk, startWeeklySec, hardFloorWeekly, idleWeekly, readUnix) {
				gemStepsWeekly = append(gemStepsWeekly, item)
				stepsWeekly = append(stepsWeekly, item)
				if readUnix <= 0 || stepEndSec(s) <= readUnix+quotaStepUpperSkewSec {
					gemWeeklyAtQuotaCost += s.CostUsd
				}
			}
		}
		if s.TsSec >= nowSec-5*3600 {
			stepsRolling5h = append(stepsRolling5h, item)
		}
		if s.TsSec >= nowSec-7*86400 {
			stepsRolling7d = append(stepsRolling7d, item)
		}
		if s.TsSec >= nowSec-86400 {
			steps24h = append(steps24h, item)
		}
	}
	if len(gemSteps5h) > 0 {
		idle5h = false
	}
	if len(gemStepsWeekly) > 0 {
		idleWeekly = false
	}
	if len(tpSteps5h) > 0 {
		tpIdle5h = false
	}
	if len(tpStepsWk) > 0 {
		tpIdleWk = false
	}

	agg5h := aggregateAnnotatedSteps(steps5h)
	aggWeekly := aggregateAnnotatedSteps(stepsWeekly)
	gem5h := aggregateAnnotatedSteps(gemSteps5h)
	gemWeekly := aggregateAnnotatedSteps(gemStepsWeekly)
	tpCap5h := claudePricing.Cap5hUsd
	tpCapWk := claudePricing.CapWeeklyUsd
	tpUsed5h, tpRem5h := bucketFracs(tp5h)
	tpUsedWk, tpRemWk := bucketFracs(tpWk)
	tpPoolRem5h := pctUsdPtr(tpCap5h, tpRem5h)
	tpPoolRemWk := pctUsdPtr(tpCapWk, tpRemWk)
	tpEffRem, tpBottle := effectivePoolRem(tpPoolRem5h, tpPoolRemWk)
	tpBlended99 := 0.993*claudePricing.BaseCachedReadPerM + 0.007*claudePricing.InputPerM + 0.003*claudePricing.BaseOutputPerM
	tpBlended0 := 1.0*claudePricing.BaseInputPerM + 0.003*claudePricing.BaseOutputPerM
	tpp := &ThirdPartyPool{
		GroupName:                      "Claude models",
		Available:                      tpKnown,
		State:                          tpState.State,
		UpdatedAt:                      tpState.UpdatedAt,
		Error:                          tpState.Error,
		Cap5hUsd:                       tpCap5h,
		CapWeeklyUsd:                   tpCapWk,
		PoolUsed5hUsd:                  pctUsdPtr(tpCap5h, tpUsed5h),
		PoolRem5hUsd:                   tpPoolRem5h,
		PoolUsedWeeklyUsd:              pctUsdPtr(tpCapWk, tpUsedWk),
		PoolRemWeeklyUsd:               tpPoolRemWk,
		EffectiveRemUsd:                tpEffRem,
		Bottleneck:                     tpBottle,
		RemEffectiveTokensAt99PctCache: tokensPtr(tpEffRem, tpBlended99),
		RemEffectiveTokensAt0PctCache:  tokensPtr(tpEffRem, tpBlended0),
	}
	if thirdGroup != nil {
		tpp.GroupName = thirdGroup.Name
		tpp.Description = thirdGroup.Description
	}
	tpp.Window5h = buildPoolWindowAnnotated(tp5h, tpSteps5h)
	tpp.WindowWeekly = buildPoolWindowAnnotated(tpWk, tpStepsWk)
	tpp.Window5h.Idle = tpIdle5h
	tpp.WindowWeekly.Idle = tpIdleWk
	quota.ThirdPartyPool = tpp

	agg5h.Start = time.Unix(start5hSec, 0).UTC().Format(time.RFC3339)
	aggWeekly.Start = time.Unix(startWeeklySec, 0).UTC().Format(time.RFC3339)
	if b5h != nil {
		agg5h.Reset = b5h.ResetTime
		agg5h.Idle = idle5h && (!tpKnown || tpIdle5h)
	}
	if bWeekly != nil {
		aggWeekly.Reset = bWeekly.ResetTime
		aggWeekly.Idle = idleWeekly && (!tpKnown || tpIdleWk)
	}
	rolling5h := aggregateAnnotatedSteps(stepsRolling5h)
	rolling5h.Start = time.Unix(nowSec-5*3600, 0).UTC().Format(time.RFC3339)
	rolling7d := aggregateAnnotatedSteps(stepsRolling7d)
	rolling7d.Start = time.Unix(nowSec-7*86400, 0).UTC().Format(time.RFC3339)

	cap5h := gemPricing.Cap5hUsd
	capWeekly := gemPricing.CapWeeklyUsd
	used5h, rem5h := bucketFracs(b5h)
	usedWk, remWk := bucketFracs(bWeekly)
	poolRem5h := pctUsdPtr(cap5h, rem5h)
	poolRemWeekly := pctUsdPtr(capWeekly, remWk)
	gemEffRem, gemBottle := effectivePoolRem(poolRem5h, poolRemWeekly)

	blended99 := 0.993*gemPricing.BaseCachedReadPerM + 0.007*gemPricing.BaseInputPerM + 0.003*gemPricing.BaseOutputPerM
	blended0 := 1.0*gemPricing.BaseInputPerM + 0.003*gemPricing.BaseOutputPerM

	quota.Deduction = &QuotaDeduction{
		Cap5hUsd:                       cap5h,
		CapWeeklyUsd:                   capWeekly,
		PoolUsed5hUsd:                  pctUsdPtr(cap5h, used5h),
		PoolRem5hUsd:                   poolRem5h,
		LocalWsl5hUsd:                  roundTo(gem5h.WslCostUsd, 2),
		LocalWin5hUsd:                  roundTo(gem5h.WinCostUsd, 2),
		LocalClaudeGw5hUsd:             roundTo(gem5h.ClaudeGwCostUsd, 2),
		LocalWslHost5hUsd:              roundTo(gem5h.WslHostCostUsd, 2),
		LocalTotal5hUsd:                roundTo(gem5h.CostUsd, 2),
		LocalSteps5h:                   gem5h.StepsCount,
		PoolUsedWeeklyUsd:              pctUsdPtr(capWeekly, usedWk),
		PoolRemWeeklyUsd:               poolRemWeekly,
		LocalWslWeeklyUsd:              roundTo(gemWeekly.WslCostUsd, 2),
		LocalWinWeeklyUsd:              roundTo(gemWeekly.WinCostUsd, 2),
		LocalClaudeGwWeeklyUsd:         roundTo(gemWeekly.ClaudeGwCostUsd, 2),
		LocalWslHostWeeklyUsd:          roundTo(gemWeekly.WslHostCostUsd, 2),
		LocalTotalWeeklyUsd:            roundTo(gemWeekly.CostUsd, 2),
		LocalStepsWeekly:               gemWeekly.StepsCount,
		Rem5hTokensAt99PctCache:        tokensPtr(poolRem5h, blended99),
		Rem5hTokensAt0PctCache:         tokensPtr(poolRem5h, blended0),
		RemWeeklyTokensAt99PctCache:    tokensPtr(poolRemWeekly, blended99),
		RemWeeklyTokensAt0PctCache:     tokensPtr(poolRemWeekly, blended0),
		EffectiveRemUsd:                gemEffRem,
		Bottleneck:                     gemBottle,
		RemEffectiveTokensAt99PctCache: tokensPtr(gemEffRem, blended99),
		RemEffectiveTokensAt0PctCache:  tokensPtr(gemEffRem, blended0),
		localTotal5hAtQuotaUsd:         roundTo(gem5hAtQuotaCost, 2),
		localTotalWeeklyAtQuotaUsd:     roundTo(gemWeeklyAtQuotaCost, 2),
		hasLocalAtQuota:                readUnix > 0,
	}

	allTimeAgg := WindowAggregate{}
	if precomputedAllTime != nil {
		allTimeAgg = *precomputedAllTime
	} else {
		allTimeAgg = aggregateAnnotatedSteps(annotatedAll)
	}
	return quota, map[string]WindowAggregate{
		"window5h":     agg5h,
		"windowWeekly": aggWeekly,
		"rolling5h":    rolling5h,
		"rolling7d":    rolling7d,
		"last24h":      aggregateAnnotatedSteps(steps24h),
		"allTime":      allTimeAgg,
	}
}

// isServedModelMismatch reports whether upstream servedModel differs from the requested model.
// On cloudcode-pa, Claude models return "<modelId>-<tier>" (e.g. claude-opus-5-5-high) as their
// canonical modelVersion, whereas shadow/canary routing returns suffixed variants such as
// gemini-4-argon-b or gemini-3.8-flash-n.
func isServedModelMismatch(modelID, tier, served string) bool {
	if served == "" || modelID == "" {
		return false
	}
	if strings.EqualFold(served, modelID) {
		return false
	}
	if tier != "" && strings.EqualFold(served, modelID+"-"+tier) {
		return false
	}
	return true
}

func computeDbStepCacheMisses(allSteps []ParsedModelStep, gatewayTurns []map[string]any) []string {
	if len(allSteps) == 0 {
		return nil
	}
	sids := make([]string, 0, len(allSteps))
	seen := make(map[string]bool, 32)
	for _, s := range allSteps {
		if lsid := strings.ToLower(strings.TrimSpace(s.SessionID)); lsid != "" && !seen[lsid] {
			seen[lsid] = true
			sids = append(sids, lsid)
		}
	}
	byStep, byFirstSession := GlobalStore.QueryTurnCacheMissIndexForSessions(sids)
	return computeDbStepCacheMissesWithIndex(allSteps, gatewayTurns, byStep, byFirstSession)
}

func computeDbStepCacheMissesWithIndex(allSteps []ParsedModelStep, gatewayTurns []map[string]any, byStep map[TurnMissKey]string, byFirstSession map[string]string) []string {
	out := make([]string, len(allSteps))
	if len(allSteps) == 0 {
		return out
	}
	if byStep == nil {
		byStep = map[TurnMissKey]string{}
	}
	if byFirstSession == nil {
		byFirstSession = map[string]string{}
	}
	for _, t := range gatewayTurns {
		sid, _ := t["sessionId"].(string)
		miss, _ := t["cacheMiss"].(string)
		mode, _ := t["mode"].(string)
		if sid == "" || miss == "" {
			continue
		}
		lsid := strings.ToLower(sid)
		inT, _ := toInt(t["inputTokens"])
		crT, _ := toInt(t["cachedReadTokens"])
		outT, _ := toInt(t["outputTokens"])
		if inT > 0 || crT > 0 {
			byStep[TurnMissKey{SessionID: lsid, InTok: inT, CrTok: crT, OutTok: outT}] = miss
		}
		if mode == "compaction_rollover" || mode == "argon_degraded_recovery" || mode == "high_capacity_fallback" || mode == "waf_autobisect_recovery" || mode == "cold_start" {
			byFirstSession[lsid] = miss
		}
	}

	prevBySid := make(map[string]ParsedModelStep)
	for i, s := range allSteps {
		lsid := strings.ToLower(s.SessionID)

		in64, cr64, total, slack := stepTokenSplit(s)
		if total <= 0 {
			continue
		}
		prev, hasPrev := prevBySid[lsid]
		prevBySid[lsid] = s
		if !hasPrev && cr64 == 0 {
			if m, ok := byStep[TurnMissKey{SessionID: lsid, InTok: s.RawIn, CrTok: s.RawCr, OutTok: s.OutTok}]; ok && m != "" {
				out[i] = m
			} else if m, ok := byFirstSession[lsid]; ok && m != "" {
				out[i] = m
			} else {
				out[i] = "cold_start"
			}
			continue
		}
		if in64 <= slack {
			continue
		}
		if m, ok := byStep[TurnMissKey{SessionID: lsid, InTok: s.RawIn, CrTok: s.RawCr, OutTok: s.OutTok}]; ok && m != "" {
			out[i] = m
			continue
		}
		if m, ok := byStep[TurnMissKey{SessionID: lsid, InTok: s.AlignedIn, CrTok: s.AlignedCr, OutTok: s.OutTok}]; ok && m != "" {
			out[i] = m
			continue
		}
		if !hasPrev {
			if m, ok := byFirstSession[lsid]; ok && m != "" {
				out[i] = m
			} else {
				out[i] = "cold_start"
			}
			continue
		}
		prevIn, prevCr, _, _ := stepTokenSplit(prev)
		modelSwitched := prev.ModelID != "" && s.ModelID != "" && prev.ModelID != s.ModelID
		out[i] = classifyCacheMissSpec(prevIn, prevCr, in64, cr64, stepGapMs(prev, s), modelSwitched)
	}
	return out
}

var (
	dashStepsCacheMu        sync.Mutex
	dashCachedDBPath        string
	dashCachedConvDir       string
	dashCachedVer           uint64
	dashCachedGwCnt         int
	dashCachedRegSeq        uint64
	dashCachedTurnStamp     int64
	dashLastDirSync         time.Time
	dashCacheLastAccess     time.Time
	dashCacheIdleTTL        = 5 * time.Minute
	dashCacheIdleTTLDefault = 5 * time.Minute
	dashCacheChildIdleTTL   = 300 * time.Second
	dashCachedAnnotated     []annotatedStep
	dashCachedAllTime       WindowAggregate
	dashCachedRecent        []map[string]any
	dashCachedGen           uint64
	dashDirSyncRunning      atomic.Bool
	dashViewGen             uint64
	dashViewQuotaKey        string
	dashViewBuiltAt         time.Time
	dashViewQuota           QuotaSnapshot
	dashViewWindows         map[string]WindowAggregate
)

func effectiveDashCacheIdleTTLLocked() time.Duration {
	if dashCacheIdleTTL != dashCacheIdleTTLDefault {
		return dashCacheIdleTTL
	}
	if isChildAccountWorker() {
		return dashCacheChildIdleTTL
	}
	return dashCacheIdleTTL
}

// EvictStaleDashboardCache drops cached dashboard step slices, view snapshots, and raw 8-day
// agy monitor events when no dashboard request has arrived for dashCacheIdleTTL (5m on primary,
// 300s on child account workers), returning idle heap to ~0 and rebuilding transparently on demand.
func EvictStaleDashboardCache(now time.Time) bool {
	if now.IsZero() {
		now = time.Now()
	}
	dashStepsCacheMu.Lock()
	ttl := effectiveDashCacheIdleTTLLocked()
	if ttl <= 0 || dashCacheLastAccess.IsZero() || now.Sub(dashCacheLastAccess) < ttl {
		dashStepsCacheMu.Unlock()
		return false
	}
	evictedDash := dashCachedAnnotated != nil || dashCachedRecent != nil || dashViewWindows != nil
	if evictedDash {
		dashCachedAnnotated = nil
		dashCachedRecent = nil
		dashCachedAllTime = WindowAggregate{}
		dashViewGen = 0
		dashViewQuotaKey = ""
		dashViewBuiltAt = time.Time{}
		dashViewQuota = QuotaSnapshot{}
		dashViewWindows = nil
	}
	dashStepsCacheMu.Unlock()
	evictedMon := EvictAgyMonitorRawEventsCache()
	return evictedDash || evictedMon
}

// QuotaLiteResponse is the thin JSON payload returned by GET /api/internal/quota-lite.
// It strictly queries FetchOfficialQuota without triggering BuildDashboardPayload or refreshing dashCacheLastAccess.
type QuotaLiteResponse struct {
	Status           string          `json:"status"`
	UpdatedAt        string          `json:"updatedAt"`
	Refreshing       bool            `json:"refreshing,omitempty"`
	PlanTier         string          `json:"planTier,omitempty"`
	Error            string          `json:"error,omitempty"`
	LastErrorAt      string          `json:"lastErrorAt,omitempty"`
	ArgonPool        *ExtraPoolQuota `json:"argonPool,omitempty"`
	Groups           []QuotaGroup    `json:"groups"`
	NativeMultimodal *bool           `json:"nativeMultimodal,omitempty"`
	RunningBin       string          `json:"runningBin,omitempty"`
}

func BuildQuotaLitePayload(force bool) QuotaLiteResponse {
	if primaryAccountDisabled() {
		return QuotaLiteResponse{
			Status:    QuotaStateNotEnabled,
			UpdatedAt: time.Now().UTC().Format(time.RFC3339),
			Error:     "账号已停用",
			Groups:    []QuotaGroup{},
		}
	}
	var q QuotaSnapshot
	if force {
		ResetOfficialQuotaBackoff()
		q = fetchOfficialQuotaSync()
	} else {
		q = FetchOfficialQuota(false)
	}
	groups := q.Groups
	if groups == nil {
		groups = []QuotaGroup{}
	}
	resp := QuotaLiteResponse{
		Status:      q.Status,
		UpdatedAt:   q.UpdatedAt,
		Refreshing:  q.Refreshing,
		PlanTier:    q.PlanTier,
		Error:       q.Error,
		LastErrorAt: q.LastErrorAt,
		ArgonPool:   q.ArgonPool,
		Groups:      groups,
	}
	if GlobalEngine != nil {
		if startedBin, _, alive := GlobalEngine.StartedBinaryAndHome(); alive && startedBin != "" {
			if caps, ready := GlobalEngine.CapabilitiesReady(); ready {
				sup := caps.SupportsNativeMultimodal()
				resp.NativeMultimodal = &sup
				resp.RunningBin = startedBin
			}
		}
	}
	return resp
}

// HandleInternalV2326Routes serves v2.3.26 loopback-only internal control routes:
//   - GET  /api/internal/quota-lite
//   - POST /api/internal/global-admit
//   - POST /api/internal/global-release
//
// Returns true when the request matched and was handled.
func (gs *GatewayServer) HandleInternalV2326Routes(w http.ResponseWriter, r *http.Request) bool {
	if r == nil {
		return false
	}
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && path == "/api/internal/quota-lite":
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return true
		}
		force := r.URL.Query().Get("refresh") == "1"
		resp := BuildQuotaLitePayload(force)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(resp)
		return true

	case r.Method == http.MethodPost && path == "/api/internal/global-admit":
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return true
		}
		var body GlobalAdmitRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 32*1024)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return true
		}
		var leaseID string
		var admitErr error
		if GlobalAccountManager != nil {
			leaseID, admitErr = GlobalAccountManager.AcquireGlobalWorkerSlotExcluding(r.Context(), body.AccountID, body.ConvKey, body.PriorityHint)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if admitErr != nil {
			statusCode := 529
			var se *SoftError
			if errors.Is(admitErr, context.Canceled) {
				statusCode = 499
			} else if errors.As(admitErr, &se) && se.StatusCode > 0 {
				statusCode = se.StatusCode
			}
			w.WriteHeader(statusCode)
			_ = json.NewEncoder(w).Encode(GlobalAdmitResponse{
				OK:         false,
				StatusCode: statusCode,
				Error:      admitErr.Error(),
			})
			return true
		}
		_ = json.NewEncoder(w).Encode(GlobalAdmitResponse{
			OK:      true,
			LeaseID: leaseID,
		})
		return true

	case r.Method == http.MethodPost && path == "/api/internal/global-release":
		if !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"ok":false,"error":"loopback only"}`))
			return true
		}
		var body GlobalReleaseRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error": "invalid json"})
			return true
		}
		if GlobalAccountManager != nil && body.LeaseID != "" {
			GlobalAccountManager.ReleaseGlobalWorkerSlot(body.LeaseID)
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		return true
	}
	return false
}

func cloneFloat64Ptr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneQuotaSnapshot(q QuotaSnapshot) QuotaSnapshot {
	out := q
	if q.GeminiPool != nil {
		cp := *q.GeminiPool
		out.GeminiPool = &cp
	}
	if q.ArgonPool != nil {
		cp := *q.ArgonPool
		cp.RemainingFraction = cloneFloat64Ptr(q.ArgonPool.RemainingFraction)
		cp.UsedFraction = cloneFloat64Ptr(q.ArgonPool.UsedFraction)
		out.ArgonPool = &cp
	}
	if q.Groups != nil {
		groupsCopy := make([]QuotaGroup, len(q.Groups))
		for i, g := range q.Groups {
			gc := g
			if g.Buckets != nil {
				gc.Buckets = make([]QuotaBucket, len(g.Buckets))
				copy(gc.Buckets, g.Buckets)
			}
			groupsCopy[i] = gc
		}
		out.Groups = groupsCopy
	}
	if q.Deduction != nil {
		cp := *q.Deduction
		cp.PoolUsed5hUsd = cloneFloat64Ptr(q.Deduction.PoolUsed5hUsd)
		cp.PoolRem5hUsd = cloneFloat64Ptr(q.Deduction.PoolRem5hUsd)
		cp.PoolUsedWeeklyUsd = cloneFloat64Ptr(q.Deduction.PoolUsedWeeklyUsd)
		cp.PoolRemWeeklyUsd = cloneFloat64Ptr(q.Deduction.PoolRemWeeklyUsd)
		cp.EffectiveRemUsd = cloneFloat64Ptr(q.Deduction.EffectiveRemUsd)
		cp.ImpliedCap5hUsd = cloneFloat64Ptr(q.Deduction.ImpliedCap5hUsd)
		cp.ImpliedCapWeeklyUsd = cloneFloat64Ptr(q.Deduction.ImpliedCapWeeklyUsd)
		cp.WindowRatio5hToWeekly = cloneFloat64Ptr(q.Deduction.WindowRatio5hToWeekly)
		cp.DeltaRatio5hToWeekly = cloneFloat64Ptr(q.Deduction.DeltaRatio5hToWeekly)
		cp.DeltaImpliedCap5hUsd = cloneFloat64Ptr(q.Deduction.DeltaImpliedCap5hUsd)
		cp.DeltaImpliedCapWeeklyUsd = cloneFloat64Ptr(q.Deduction.DeltaImpliedCapWeeklyUsd)
		if q.Deduction.BurnAnomaly5h != nil {
			ba := *q.Deduction.BurnAnomaly5h
			cp.BurnAnomaly5h = &ba
		}
		if q.Deduction.BurnAnomalyWeekly != nil {
			ba := *q.Deduction.BurnAnomalyWeekly
			cp.BurnAnomalyWeekly = &ba
		}
		out.Deduction = &cp
	}
	if q.ThirdPartyPool != nil {
		cp := *q.ThirdPartyPool
		cp.PoolUsed5hUsd = cloneFloat64Ptr(q.ThirdPartyPool.PoolUsed5hUsd)
		cp.PoolRem5hUsd = cloneFloat64Ptr(q.ThirdPartyPool.PoolRem5hUsd)
		cp.PoolUsedWeeklyUsd = cloneFloat64Ptr(q.ThirdPartyPool.PoolUsedWeeklyUsd)
		cp.PoolRemWeeklyUsd = cloneFloat64Ptr(q.ThirdPartyPool.PoolRemWeeklyUsd)
		cp.EffectiveRemUsd = cloneFloat64Ptr(q.ThirdPartyPool.EffectiveRemUsd)
		out.ThirdPartyPool = &cp
	}
	return out
}

func cloneWindowMap(src map[string]WindowAggregate) map[string]WindowAggregate {
	if src == nil {
		return nil
	}
	out := make(map[string]WindowAggregate, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func quotaViewCacheKey(q QuotaSnapshot, tierHint string) string {
	var b strings.Builder
	b.Grow(160)
	b.WriteString(q.Status)
	b.WriteByte('|')
	b.WriteString(q.UpdatedAt)
	b.WriteByte('|')
	b.WriteString(q.PlanTier)
	b.WriteByte('|')
	b.WriteString(tierHint)
	b.WriteByte('|')
	b.WriteString(q.Error)
	b.WriteByte('|')
	b.WriteString(q.SummaryDescription)
	for _, g := range q.Groups {
		b.WriteByte(';')
		b.WriteString(g.Name)
		for _, bk := range g.Buckets {
			b.WriteByte(',')
			b.WriteString(bk.Window)
			b.WriteByte('=')
			b.WriteString(bk.ResetTime)
			b.WriteByte(':')
			fmt.Fprintf(&b, "%.6f", bk.RemainingFraction)
		}
	}
	return b.String()
}

const recentDbStepsTailWindow = 240

func buildRecentDbSteps(allSteps []ParsedModelStep, gatewayTurns []map[string]any) []map[string]any {
	if len(allSteps) == 0 {
		return nil
	}
	tailStart := len(allSteps) - recentDbStepsTailWindow
	if tailStart < 0 {
		tailStart = 0
	}
	tailSteps := allSteps[tailStart:]

	tailSids := make([]string, 0, 32)
	seenSid := make(map[string]bool, 32)
	for _, s := range tailSteps {
		if lsid := strings.ToLower(strings.TrimSpace(s.SessionID)); lsid != "" && !seenSid[lsid] {
			seenSid[lsid] = true
			tailSids = append(tailSids, lsid)
		}
	}
	byStep, byFirstSession := GlobalStore.QueryTurnCacheMissIndexForSessions(tailSids)
	stepMisses := computeDbStepCacheMissesWithIndex(tailSteps, gatewayTurns, byStep, byFirstSession)
	clientBySid := GlobalStore.LookupSessionClientMapForSessions(tailSids)
	for _, gt := range gatewayTurns {
		sid := strings.ToLower(strings.TrimSpace(fmt.Sprintf("%v", gt["sessionId"])))
		if sid == "" || sid == "<nil>" || !seenSid[sid] {
			continue
		}
		if existing, ok := clientBySid[sid]; ok && existing.ClientLabel != "" {
			continue
		}
		cID, _ := gt["clientId"].(string)
		cLbl, _ := gt["clientLabel"].(string)
		cProto, _ := gt["protocol"].(string)
		convKey, _ := gt["convKey"].(string)
		if cID != "" || cLbl != "" {
			clientBySid[sid] = SessionClientMeta{
				ConvKey:     convKey,
				ClientID:    cID,
				ClientLabel: cLbl,
				Protocol:    cProto,
			}
		}
	}
	var recentDbSteps []map[string]any
	startIdx := len(tailSteps) - 120
	if startIdx < 0 {
		startIdx = 0
	}
	for i := len(tailSteps) - 1; i >= startIdx; i-- {
		s := tailSteps[i]
		alignedTot := s.AlignedIn + s.AlignedCr
		hitRateStr := "0.00%"
		if alignedTot > 0 {
			hitRateStr = formatPercent(float64(s.AlignedCr) / float64(alignedTot) * 100)
		}
		cm := clientBySid[strings.ToLower(s.SessionID)]
		if cm.ClientLabel == "" {
			switch s.SourceCategory {
			case "AGY_APP":
				cm.ClientID = "agy_app"
				cm.ClientLabel = "AGY App"
				cm.Protocol = "App"
			case "CLAUDE_GW":
				cm.ClientID = "gateway_api"
				cm.ClientLabel = "网关调用"
			default:
				cm.ClientID = "agy_host"
				cm.ClientLabel = "AGY CLI"
				cm.Protocol = "ACP"
			}
		}
		thinkingMs := 0
		if s.HasThinking && s.ThTok > 0 && s.OutTok >= s.ThTok && s.StreamMs > 0 {
			thinkingMs = int(math.Round(float64(s.StreamMs) * float64(s.ThTok) / float64(s.OutTok)))
		}
		visStreamMs := s.StreamMs - thinkingMs
		if visStreamMs < 0 {
			visStreamMs = 0
		}
		recentDbSteps = append(recentDbSteps, map[string]any{
			"ts":              time.Unix(s.TsSec, 0).UTC().Format(time.RFC3339),
			"sourceSide":      s.SourceSide,
			"sourceCategory":  s.SourceCategory,
			"sourceLabel":     s.SourceLabel,
			"sessionId":       s.SessionID,
			"convKey":         cm.ConvKey,
			"clientId":        cm.ClientID,
			"clientLabel":     cm.ClientLabel,
			"protocol":        cm.Protocol,
			"stepIdx":         s.StepIdx,
			"modelId":         s.ModelID,
			"servedModel":     s.ServedModel,
			"servedMismatch":  isServedModelMismatch(s.ModelID, s.ModelTier, s.ServedModel),
			"cacheMiss":       stepMisses[i],
			"modelLabel":      s.ModelLabel,
			"modelTier":       s.ModelTier,
			"quotaGroup":      s.QuotaGroup,
			"ttftMs":          s.TtftMs,
			"streamMs":        s.StreamMs,
			"thinkingMs":      thinkingMs,
			"visibleStreamMs": visStreamMs,
			"elapsedMs":       s.ElapsedMs,
			"tps":             s.Tps,
			"decodeTps":       s.DecodeTps,
			"alignedIn":       s.AlignedIn,
			"alignedCr":       s.AlignedCr,
			"outTok":          s.OutTok,
			"visOutTok":       s.VisOutTok,
			"thTok":           s.ThTok,
			"hasThinking":     s.HasThinking,
			"totalCtx":        alignedTot,
			"tierMultiplier":  s.TierMultiplier,
			"alignedHitRate":  hitRateStr,
			"inputCostUsd":    roundTo(s.InputCostUsd, 4),
			"cacheCostUsd":    roundTo(s.CacheCostUsd, 4),
			"outputCostUsd":   roundTo(s.OutputCostUsd, 4),
			"thinkCostUsd":    roundTo(s.ThinkCostUsd, 4),
			"costUsd":         roundTo(s.CostUsd, 4),
			"savedUsd":        roundTo(s.SavedUsd, 4),
		})
	}
	return recentDbSteps
}

func summarizeCanaryRoutes(liveSessions []map[string]any, rolling5h WindowAggregate) []map[string]any {
	type routeRec struct {
		modelID     string
		modelLabel  string
		servedModel string
		steps       int
		live        bool
	}
	byKey := map[string]*routeRec{}
	var order []string
	for _, s := range liveSessions {
		mm, _ := s["servedMismatch"].(bool)
		served, _ := s["servedModel"].(string)
		if !mm || served == "" {
			continue
		}
		mid, _ := s["model"].(string)
		mlbl, _ := s["modelLabel"].(string)
		k := mid + "->" + served
		rec := byKey[k]
		if rec == nil {
			rec = &routeRec{modelID: mid, modelLabel: mlbl, servedModel: served}
			byKey[k] = rec
			order = append(order, k)
		}
		rec.live = true
	}
	for _, m := range rolling5h.Models {
		if m.ServedMismatch <= 0 {
			continue
		}
		for _, sv := range m.ServedVariants {
			k := m.ModelID + "->" + sv
			rec := byKey[k]
			if rec == nil {
				rec = &routeRec{modelID: m.ModelID, modelLabel: m.ModelLabel, servedModel: sv}
				byKey[k] = rec
				order = append(order, k)
			}
			cnt := m.ServedMismatch
			if len(m.ServedVariantCounts) > 0 {
				cnt = m.ServedVariantCounts[sv]
			}
			if cnt > rec.steps {
				rec.steps = cnt
			}
		}
	}
	out := make([]map[string]any, 0, len(order))
	for _, k := range order {
		r := byKey[k]
		out = append(out, map[string]any{
			"modelId":     r.modelID,
			"modelLabel":  r.modelLabel,
			"servedModel": r.servedModel,
			"steps":       r.steps,
			"live":        r.live,
		})
	}
	return out
}

func summarizeCacheWarnings(liveSessions []map[string]any) []map[string]any {
	out := make([]map[string]any, 0)
	for _, s := range liveSessions {
		active, _ := s["cacheWarning"].(bool)
		if !active {
			continue
		}
		out = append(out, map[string]any{
			"convKey":        s["convKey"],
			"sessionId":      s["sessionId"],
			"modelId":        s["model"],
			"modelLabel":     s["modelLabel"],
			"servedModel":    s["servedModel"],
			"streak":         s["zeroCacheStreak"],
			"uncachedTokens": s["zeroCacheTokens"],
			"contextTokens":  s["contextTokens"],
		})
	}
	return out
}

func mergeKnownAndLiveGwSids(liveGwSids map[string]bool) map[string]bool {
	out := getKnownGatewaySids()
	for k, v := range liveGwSids {
		out[k] = v
	}
	return out
}

func readFallbackStepsFromDir(convDir, sourceSide, defaultCat, defaultLabel string, gwSids map[string]bool) []ParsedModelStep {
	if strings.TrimSpace(convDir) == "" {
		return nil
	}
	entries, err := os.ReadDir(convDir)
	if err != nil {
		return nil
	}
	dbStems := make(map[string]bool)
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".db") {
			if info, errI := e.Info(); errI == nil && info.Size() >= 100 {
				dbStems[strings.ToLower(strings.TrimSuffix(e.Name(), ".db"))] = true
			}
		}
	}
	var out []ParsedModelStep
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasSuffix(name, ".db") {
			dbPath := filepath.Join(convDir, name)
			out = append(out, GlobalDBCache.GetSteps(dbPath, sourceSide, gwSids)...)
		} else if strings.HasSuffix(name, ".pb") {
			sid := strings.ToLower(strings.TrimSuffix(name, ".pb"))
			if dbStems[sid] {
				continue
			}
			pbPath := filepath.Join(convDir, name)
			var fallbackTs int64
			if info, errI := e.Info(); errI == nil {
				fallbackTs = info.ModTime().Unix()
			}
			steps, _ := ReadModelStepsFromProtobuf(pbPath, sourceSide, defaultCat, defaultLabel, gwSids, -1, fallbackTs)
			out = append(out, steps...)
		}
	}
	return out
}

func sortModelStepsChronological(steps []ParsedModelStep) {
	sort.Slice(steps, func(i, j int) bool {
		if steps[i].TsSec != steps[j].TsSec {
			return steps[i].TsSec < steps[j].TsSec
		}
		if steps[i].StepIdx != steps[j].StepIdx {
			return steps[i].StepIdx < steps[j].StepIdx
		}
		return steps[i].SessionID < steps[j].SessionID
	})
}

const quotaBurnAnomalyLogDebounce = 10 * time.Minute

var (
	burnAnomalyLogMu   sync.Mutex
	burnAnomalyLogLast = map[string]time.Time{}
)

// detectQuotaBurnAnomaly evaluates a single Gemini quota window (5h or weekly) against expected
// local+monitor spend to catch billing multiplier regressions (e.g. agy#1890) or large unattributed burn.
func detectQuotaBurnAnomaly(poolUsed *float64, localTotal, monitorEst, capUsd float64, idle bool, agyVersion string) *QuotaBurnAnomaly {
	if idle || poolUsed == nil || *poolUsed <= 0 || capUsd <= 0 {
		return nil
	}
	used := roundTo(*poolUsed, 2)
	expected := roundTo(localTotal+monitorEst, 2)
	minExp := math.Max(2.00, capUsd*0.02)
	minExcess := math.Max(2.00, capUsd*0.015)

	verSuffix := ""
	if agyVersion != "" {
		verSuffix = " · agy " + agyVersion
	}

	if expected >= minExp {
		excess := used - expected
		if excess >= minExcess {
			ratio := used / expected
			if ratio >= 2.2 {
				sev := "warn"
				if ratio >= 3.0 {
					sev = "critical"
				}
				ratioR := roundTo(ratio, 2)
				return &QuotaBurnAnomaly{
					Kind:        "multiplier_anomaly",
					Severity:    sev,
					PoolUsedUsd: used,
					ExpectedUsd: expected,
					Ratio:       ratioR,
					AgyVersion:  agyVersion,
					Detail:      fmt.Sprintf("实扣 $%.2f vs 预期 $%.2f (%.2fx)%s", used, expected, ratioR, verSuffix),
				}
			}
		}
		return nil
	}

	minUnattributed := math.Max(6.00, capUsd*0.04)
	if used >= minUnattributed {
		ratioR := 0.0
		if expected > 0.01 {
			ratioR = roundTo(used/expected, 2)
		}
		return &QuotaBurnAnomaly{
			Kind:        "unattributed_burn",
			Severity:    "warn",
			PoolUsedUsd: used,
			ExpectedUsd: expected,
			Ratio:       ratioR,
			AgyVersion:  agyVersion,
			Detail:      fmt.Sprintf("实扣 $%.2f vs 预期 $%.2f (未归因/他端消耗)%s", used, expected, verSuffix),
		}
	}
	return nil
}

type quotaDeltaSample struct {
	reset5h        string
	resetWeekly    string
	used5h         float64
	usedWeekly     float64
	expected5h     float64
	expectedWeekly float64
	updatedAt      time.Time
	quotaUpdatedAt time.Time
	hasDelta       bool
	lastRatio      float64
	lastCap5h      float64
	lastCapWeekly  float64
	lastDu5h       float64
	lastDuWk       float64
	lastDe5h       float64
	lastDeWk       float64
}

type quotaDeltaEval struct {
	ratio        *float64
	cap5h        *float64
	capWeekly    *float64
	du5h         float64
	duWk         float64
	de5h         float64
	deWk         float64
	hasRawDeltas bool
}

const (
	quotaDeltaMaxAccounts    = 64
	quotaDeltaMaxBaselineAge = 6 * time.Hour
)

var (
	quotaDeltaMu        sync.Mutex
	quotaDeltaBaselines = map[string]quotaDeltaSample{}
)

func resetQuotaDeltaTrackerForTest() {
	quotaDeltaMu.Lock()
	quotaDeltaBaselines = map[string]quotaDeltaSample{}
	quotaDeltaMu.Unlock()
	resetQuotaWindowBoundaryTrackerForTest()
}

func normalizeQuotaDeltaKey(accountID string) string {
	key := strings.ToLower(strings.TrimSpace(accountID))
	if key == "" {
		return "primary"
	}
	return key
}

func sameQuotaResetWindow(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == b {
		return true
	}
	ta, errA := time.Parse(time.RFC3339, a)
	tb, errB := time.Parse(time.RFC3339, b)
	if errA != nil || errB != nil {
		return false
	}
	diff := ta.Sub(tb)
	if diff < 0 {
		diff = -diff
	}
	return diff <= 2*time.Minute
}

func isSameQuotaWindowStart(reset5h, resetWeekly string) bool {
	if reset5h == "" || resetWeekly == "" {
		return false
	}
	t5, err5 := time.Parse(time.RFC3339, reset5h)
	tw, errW := time.Parse(time.RFC3339, resetWeekly)
	if err5 != nil || errW != nil {
		return false
	}
	start5 := t5.Add(-5 * time.Hour)
	startW := tw.Add(-7 * 24 * time.Hour)
	diff := startW.Sub(start5)
	if diff < 0 {
		diff = -diff
	}
	return diff <= 20*time.Minute
}

func clearQuotaDeltaBaseline(accountID string) {
	key := normalizeQuotaDeltaKey(accountID)
	quotaDeltaMu.Lock()
	delete(quotaDeltaBaselines, key)
	quotaDeltaMu.Unlock()
}

func cachedQuotaDeltaResult(s quotaDeltaSample) quotaDeltaEval {
	if !s.hasDelta {
		return quotaDeltaEval{}
	}
	dr := s.lastRatio
	ev := quotaDeltaEval{
		ratio:        &dr,
		du5h:         s.lastDu5h,
		duWk:         s.lastDuWk,
		de5h:         s.lastDe5h,
		deWk:         s.lastDeWk,
		hasRawDeltas: s.lastDu5h > 0 && s.lastDuWk > 0,
	}
	if s.lastCap5h > 0 {
		dc5 := s.lastCap5h
		ev.cap5h = &dc5
	}
	if s.lastCapWeekly > 0 {
		dcW := s.lastCapWeekly
		ev.capWeekly = &dcW
	}
	return ev
}

func evaluateQuotaDelta(accountID, reset5h, resetWeekly string, used5h, usedWeekly, expected5h, expectedWeekly float64, quotaUpdatedAt, now time.Time) quotaDeltaEval {
	if reset5h == "" || resetWeekly == "" {
		return quotaDeltaEval{}
	}
	if now.IsZero() {
		now = time.Now()
	}
	if quotaUpdatedAt.IsZero() {
		quotaUpdatedAt = now
	}
	key := normalizeQuotaDeltaKey(accountID)

	quotaDeltaMu.Lock()
	defer quotaDeltaMu.Unlock()

	base, ok := quotaDeltaBaselines[key]
	needReset := !ok ||
		!sameQuotaResetWindow(base.reset5h, reset5h) ||
		!sameQuotaResetWindow(base.resetWeekly, resetWeekly) ||
		used5h+0.0005 < base.used5h ||
		usedWeekly+0.0005 < base.usedWeekly ||
		expected5h+0.50 < base.expected5h ||
		expectedWeekly+0.50 < base.expectedWeekly ||
		now.Before(base.updatedAt) ||
		now.Sub(base.updatedAt) > quotaDeltaMaxBaselineAge

	if needReset {
		if !ok && len(quotaDeltaBaselines) >= quotaDeltaMaxAccounts {
			oldestKey := ""
			var oldestTime time.Time
			for k, v := range quotaDeltaBaselines {
				if oldestKey == "" || v.updatedAt.Before(oldestTime) {
					oldestKey = k
					oldestTime = v.updatedAt
				}
			}
			if oldestKey != "" {
				delete(quotaDeltaBaselines, oldestKey)
			}
		}
		quotaDeltaBaselines[key] = quotaDeltaSample{
			reset5h:        reset5h,
			resetWeekly:    resetWeekly,
			used5h:         used5h,
			usedWeekly:     usedWeekly,
			expected5h:     expected5h,
			expectedWeekly: expectedWeekly,
			updatedAt:      now,
			quotaUpdatedAt: quotaUpdatedAt,
		}
		return quotaDeltaEval{}
	}

	// Stale-quota guard: never recompute deltaCap5h/deltaCapWeekly from advancing local/monitor spend
	// against an unrefreshed /usage snapshot; return cached last valid delta instead.
	if !quotaUpdatedAt.After(base.quotaUpdatedAt) {
		return cachedQuotaDeltaResult(base)
	}

	du5h := used5h - base.used5h
	duWk := usedWeekly - base.usedWeekly
	de5h := expected5h - base.expected5h
	deWk := expectedWeekly - base.expectedWeekly

	var ev quotaDeltaEval
	base.quotaUpdatedAt = quotaUpdatedAt
	if du5h >= 0.04-1e-9 && duWk >= 0.015-1e-9 {
		dr := roundTo(du5h/duWk, 2)
		ev.ratio = &dr
		ev.du5h = du5h
		ev.duWk = duWk
		ev.de5h = de5h
		ev.deWk = deWk
		ev.hasRawDeltas = true
		base.hasDelta = true
		base.lastRatio = dr
		base.lastCap5h = 0
		base.lastCapWeekly = 0
		base.lastDu5h = du5h
		base.lastDuWk = duWk
		base.lastDe5h = de5h
		base.lastDeWk = deWk
		if de5h >= 2.0 {
			dc5 := roundTo(de5h/du5h, 1)
			ev.cap5h = &dc5
			base.lastCap5h = dc5
		}
		if deWk >= 2.0 && (de5h < 2.0 || deWk <= math.Max(de5h*1.6, de5h+6.0)) {
			dcW := roundTo(deWk/duWk, 1)
			ev.capWeekly = &dcW
			base.lastCapWeekly = dcW
		}
	} else {
		base.hasDelta = false
		base.lastRatio = 0
		base.lastCap5h = 0
		base.lastCapWeekly = 0
		base.lastDu5h = 0
		base.lastDuWk = 0
		base.lastDe5h = 0
		base.lastDeWk = 0
	}
	quotaDeltaBaselines[key] = base
	return ev
}

func logQuotaBurnAnomalyDebounced(accountID, window string, a *QuotaBurnAnomaly, now time.Time) {
	if a == nil {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	key := accountID + "|" + window + "|" + a.Kind + "|" + a.Severity
	burnAnomalyLogMu.Lock()
	last, seen := burnAnomalyLogLast[key]
	if seen && now.Sub(last) < quotaBurnAnomalyLogDebounce {
		burnAnomalyLogMu.Unlock()
		return
	}
	burnAnomalyLogLast[key] = now
	burnAnomalyLogMu.Unlock()

	fields := map[string]any{
		"accountId":   accountID,
		"window":      window,
		"kind":        a.Kind,
		"severity":    a.Severity,
		"poolUsedUsd": a.PoolUsedUsd,
		"expectedUsd": a.ExpectedUsd,
		"ratio":       a.Ratio,
		"agyVersion":  a.AgyVersion,
	}
	if a.ImpliedCapUsd > 0 {
		fields["impliedCapUsd"] = a.ImpliedCapUsd
	}
	if a.NominalCapUsd > 0 {
		fields["nominalCapUsd"] = a.NominalCapUsd
	}
	if a.WindowRatio > 0 {
		fields["windowRatio"] = a.WindowRatio
	}
	if a.DeltaWindowRatio > 0 {
		fields["deltaWindowRatio"] = a.DeltaWindowRatio
	}
	if a.ExpectedRatio > 0 {
		fields["expectedRatio"] = a.ExpectedRatio
	}
	LogEvent("QUOTA_BURN_ANOMALY", fmt.Sprintf("[%s] %s %s %s: %s", strings.ToUpper(a.Severity), accountID, window, a.Kind, a.Detail), fields)
}

func isAccountBurnAnomalyIgnored(accountID string) bool {
	id := strings.ToLower(strings.TrimSpace(accountID))
	if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() && id != "" {
		if acc, ok := GlobalAccountManager.GetAccount(id); ok {
			return acc.IgnoreBurnAnomaly
		}
	}
	if v, ok := runtimeIgnoreBurnAnomalyOverride(); ok {
		return v
	}
	return gwcfg.Current().IgnoreBurnAnomaly
}

func attachQuotaBurnAnomalies(quota *QuotaSnapshot, accountID, agyVersion string, now time.Time) {
	if quota == nil || quota.Deduction == nil {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	d := quota.Deduction
	d.BurnAnomaly5h = nil
	d.BurnAnomalyWeekly = nil
	d.ImpliedCap5hUsd = nil
	d.ImpliedCapWeeklyUsd = nil
	d.WindowRatio5hToWeekly = nil
	d.DeltaRatio5hToWeekly = nil
	d.DeltaImpliedCap5hUsd = nil
	d.DeltaImpliedCapWeeklyUsd = nil
	d.ExpectedWindowRatio = 0

	cap5h := d.Cap5hUsd
	capWeekly := d.CapWeeklyUsd
	if cap5h > 0 && capWeekly > 0 {
		d.ExpectedWindowRatio = roundTo(capWeekly/cap5h, 2)
	}

	if quota.GeminiPool == nil || quota.GeminiPool.State != QuotaStateKnown {
		return
	}
	geminiGroup := findGroup(quota.Groups, reGeminiModelsGroup)
	if geminiGroup == nil {
		geminiGroup = findGroup(quota.Groups, reGeminiFallbackGroup)
	}
	b5h := findBucket(geminiGroup, "5h")
	bWeekly := findBucket(geminiGroup, "weekly")
	rawIdle5h := quotaWindowIdle(b5h, quota.UpdatedAt, 5*time.Hour)
	rawIdleWeekly := quotaWindowIdle(bWeekly, quota.UpdatedAt, 7*24*time.Hour)
	expired5h := quotaBucketExpired(b5h, now)
	expiredWeekly := quotaBucketExpired(bWeekly, now)

	quotaUpdatedAt := now
	if quota.UpdatedAt != "" {
		if parsed, err := time.Parse(time.RFC3339, quota.UpdatedAt); err == nil {
			quotaUpdatedAt = parsed
		}
	}

	var usedFrac5h, usedFracWeekly float64
	var reset5h, resetWeekly string
	if b5h != nil {
		usedFrac5h = b5h.UsedFraction
		reset5h = b5h.ResetTime
	}
	if bWeekly != nil {
		usedFracWeekly = bWeekly.UsedFraction
		resetWeekly = bWeekly.ResetTime
	}

	local5hForDiag := d.LocalTotal5hUsd
	localWeeklyForDiag := d.LocalTotalWeeklyUsd
	if d.hasLocalAtQuota {
		local5hForDiag = d.localTotal5hAtQuotaUsd
		localWeeklyForDiag = d.localTotalWeeklyAtQuotaUsd
	}
	mon5hForDiag := d.MonitorEst5hUsd
	monWeeklyForDiag := d.MonitorEstWeeklyUsd
	if d.hasMonitorAtQuota {
		mon5hForDiag = d.monitorEst5hAtQuotaUsd
		monWeeklyForDiag = d.monitorEstWeeklyAtQuotaUsd
	}
	expected5h := local5hForDiag + mon5hForDiag
	expectedWeekly := localWeeklyForDiag + monWeeklyForDiag

	if b5h != nil && !rawIdle5h && !expired5h && usedFrac5h >= 0.01 && expected5h >= 2.0 {
		v := roundTo(expected5h/usedFrac5h, 1)
		d.ImpliedCap5hUsd = &v
	}
	if bWeekly != nil && !rawIdleWeekly && !expiredWeekly && usedFracWeekly >= 0.01 && expectedWeekly >= 2.0 {
		v := roundTo(expectedWeekly/usedFracWeekly, 1)
		d.ImpliedCapWeeklyUsd = &v
	}
	if b5h != nil && bWeekly != nil && !rawIdle5h && !rawIdleWeekly && !expired5h && !expiredWeekly && usedFrac5h >= 0.005 && usedFracWeekly >= 0.005 {
		v := roundTo(usedFrac5h/usedFracWeekly, 2)
		d.WindowRatio5hToWeekly = &v
	}
	var deltaEval quotaDeltaEval
	if b5h != nil && bWeekly != nil && !rawIdle5h && !rawIdleWeekly && !expired5h && !expiredWeekly {
		deltaEval = evaluateQuotaDelta(
			accountID, reset5h, resetWeekly, usedFrac5h, usedFracWeekly, expected5h, expectedWeekly, quotaUpdatedAt, now,
		)
		d.DeltaRatio5hToWeekly = deltaEval.ratio
		d.DeltaImpliedCap5hUsd = deltaEval.cap5h
		d.DeltaImpliedCapWeeklyUsd = deltaEval.capWeekly
	} else if rawIdle5h || rawIdleWeekly || expired5h || expiredWeekly {
		clearQuotaDeltaBaseline(accountID)
	}

	if isAccountBurnAnomalyIgnored(accountID) {
		return
	}

	a5 := detectQuotaBurnAnomaly(
		d.PoolUsed5hUsd,
		local5hForDiag,
		mon5hForDiag,
		cap5h,
		rawIdle5h || expired5h,
		agyVersion,
	)
	aw := detectQuotaBurnAnomaly(
		d.PoolUsedWeeklyUsd,
		localWeeklyForDiag,
		monWeeklyForDiag,
		capWeekly,
		rawIdleWeekly || expiredWeekly,
		agyVersion,
	)

	winRatio := 0.0
	if d.WindowRatio5hToWeekly != nil {
		winRatio = *d.WindowRatio5hToWeekly
	}
	deltaRatio := 0.0
	if d.DeltaRatio5hToWeekly != nil {
		deltaRatio = *d.DeltaRatio5hToWeekly
	}
	expectedRatio := d.ExpectedWindowRatio

	if a5 != nil {
		if d.ImpliedCap5hUsd != nil {
			a5.ImpliedCapUsd = *d.ImpliedCap5hUsd
		}
		if cap5h > 0 {
			a5.NominalCapUsd = cap5h
		}
		a5.WindowRatio = winRatio
		a5.DeltaWindowRatio = deltaRatio
		a5.ExpectedRatio = expectedRatio
	}
	if aw != nil {
		if d.ImpliedCapWeeklyUsd != nil {
			aw.ImpliedCapUsd = *d.ImpliedCapWeeklyUsd
		}
		if capWeekly > 0 {
			aw.NominalCapUsd = capWeekly
		}
		aw.WindowRatio = winRatio
		aw.DeltaWindowRatio = deltaRatio
		aw.ExpectedRatio = expectedRatio
	}

	if a5 == nil && aw == nil && cap5h > 0 && capWeekly > 0 && !rawIdle5h && !rawIdleWeekly && !expired5h && !expiredWeekly && b5h != nil && bWeekly != nil {
		used5hUsd := 0.0
		if d.PoolUsed5hUsd != nil {
			used5hUsd = roundTo(*d.PoolUsed5hUsd, 2)
		} else {
			used5hUsd = roundTo(cap5h*usedFrac5h, 2)
		}
		usedWeeklyUsd := 0.0
		if d.PoolUsedWeeklyUsd != nil {
			usedWeeklyUsd = roundTo(*d.PoolUsedWeeklyUsd, 2)
		} else {
			usedWeeklyUsd = roundTo(capWeekly*usedFracWeekly, 2)
		}

		minExp5h := math.Max(2.00, cap5h*0.02)
		minExpWeekly := math.Max(4.00, capWeekly*0.01)
		minExcess5h := roundTo(math.Max(2.00, cap5h*0.015), 2)
		minExcessWeekly := roundTo(math.Max(2.00, capWeekly*0.015), 2)

		ratio5h := 0.0
		if expected5h > 0.01 {
			ratio5h = used5hUsd / expected5h
		}
		ratioWeekly := 0.0
		if expectedWeekly > 0.01 {
			ratioWeekly = usedWeeklyUsd / expectedWeekly
		}

		sameWindowStart := isSameQuotaWindowStart(reset5h, resetWeekly)
		verSuffix := ""
		if agyVersion != "" {
			verSuffix = " · agy " + agyVersion
		}

		// (a) weekly_cap_shrink: 5h looks normal, while weekly pool is burning disproportionately fast.
		fiveHourNormal := expected5h < minExp5h || ratio5h < 1.50
		if fiveHourNormal {
			cumImpliedWeekly := 0.0
			if d.ImpliedCapWeeklyUsd != nil {
				cumImpliedWeekly = *d.ImpliedCapWeeklyUsd
			}
			triggerSameStart := sameWindowStart &&
				usedFrac5h >= 0.02 &&
				usedFracWeekly >= 0.01 &&
				winRatio > 0 &&
				winRatio < expectedRatio*0.75
			if triggerSameStart && expectedWeekly >= minExpWeekly {
				if ratioWeekly < 1.20 && !(cumImpliedWeekly > 0 && cumImpliedWeekly < capWeekly*0.85) {
					triggerSameStart = false
				}
			}
			deltaShrinkEvidence := (d.DeltaImpliedCapWeeklyUsd != nil && *d.DeltaImpliedCapWeeklyUsd < capWeekly*0.82) ||
				(cumImpliedWeekly > 0 && cumImpliedWeekly < capWeekly*0.82) ||
				(expectedWeekly >= minExpWeekly && ratioWeekly >= 1.25)
			triggerDelta := d.DeltaRatio5hToWeekly != nil &&
				*d.DeltaRatio5hToWeekly < expectedRatio*0.75 &&
				deltaShrinkEvidence
			triggerCumImplied := expectedWeekly >= minExpWeekly &&
				usedFracWeekly >= 0.015 &&
				cumImpliedWeekly > 0 &&
				cumImpliedWeekly < capWeekly*0.72 &&
				(ratioWeekly/math.Max(ratio5h, 1.0)) >= 1.35

			// Discount upstream's fraction-symmetric active-session hold (up to +1.2% simultaneously
			// applied to both 5h and weekly buckets) across the low-utilization band where a +1% hold
			// compresses 5h/weekly ratios on healthy 4:1 / 3.5:1 accounts.
			const maxSymmetricHoldFrac = 0.012
			const holdVulnerableWeeklyMax = 0.037
			if triggerDelta && deltaEval.hasRawDeltas && deltaEval.duWk < holdVulnerableWeeklyMax {
				holdDelta := 0.0
				if deltaEval.de5h >= 0 {
					excess5h := deltaEval.du5h - deltaEval.de5h/cap5h
					if excess5h > 0 {
						holdDelta = math.Min(maxSymmetricHoldFrac, excess5h)
					}
				}
				if holdDelta > 0 {
					adjDu5h := deltaEval.du5h - holdDelta
					adjDuWk := deltaEval.duWk - holdDelta
					if adjDuWk < 0.012 || adjDu5h <= 0 {
						triggerDelta = false
					} else if adjDu5h/adjDuWk >= expectedRatio*0.75 {
						triggerDelta = false
					} else if deltaEval.deWk >= 2.0 && deltaEval.deWk/adjDuWk >= capWeekly*0.85 {
						triggerDelta = false
					}
				}
			}
			if (triggerSameStart || triggerCumImplied) && usedFracWeekly < holdVulnerableWeeklyMax {
				holdCum := 0.0
				if expected5h >= 0 {
					excess5h := usedFrac5h - expected5h/cap5h
					if excess5h > 0 {
						holdCum = math.Min(maxSymmetricHoldFrac, excess5h)
					}
				}
				if holdCum > 0 {
					adjU5h := usedFrac5h - holdCum
					adjUWk := usedFracWeekly - holdCum
					if triggerSameStart {
						if adjUWk < 0.012 || adjU5h <= 0 ||
							adjU5h/adjUWk >= expectedRatio*0.75 ||
							(expectedWeekly >= minExpWeekly && expectedWeekly/adjUWk >= capWeekly*0.85) {
							triggerSameStart = false
						}
					}
					if triggerCumImplied {
						if adjUWk < 0.012 || expectedWeekly/adjUWk >= capWeekly*0.72 {
							triggerCumImplied = false
						}
					}
				}
			}

			if triggerSameStart || triggerDelta || triggerCumImplied {
				activeRatio := 0.0
				if triggerDelta {
					activeRatio = deltaRatio
				} else if triggerSameStart {
					activeRatio = winRatio
				} else if sameWindowStart && winRatio > 0 {
					activeRatio = winRatio
				}

				bestImpliedWeekly := 0.0
				if sameWindowStart {
					if d.ImpliedCapWeeklyUsd != nil {
						bestImpliedWeekly = *d.ImpliedCapWeeklyUsd
					} else if d.DeltaImpliedCapWeeklyUsd != nil {
						bestImpliedWeekly = *d.DeltaImpliedCapWeeklyUsd
					}
				} else {
					substantialCumWeekly := usedFracWeekly >= 0.05 && expectedWeekly >= 15.0 && d.ImpliedCapWeeklyUsd != nil
					if substantialCumWeekly {
						if triggerDelta && d.DeltaImpliedCapWeeklyUsd != nil && *d.DeltaImpliedCapWeeklyUsd < capWeekly*0.82 {
							bestImpliedWeekly = *d.DeltaImpliedCapWeeklyUsd
						} else {
							bestImpliedWeekly = *d.ImpliedCapWeeklyUsd
						}
					} else if triggerDelta && d.DeltaImpliedCapWeeklyUsd != nil && *d.DeltaImpliedCapWeeklyUsd < capWeekly*0.82 {
						bestImpliedWeekly = *d.DeltaImpliedCapWeeklyUsd
					} else if d.ImpliedCapWeeklyUsd != nil {
						bestImpliedWeekly = *d.ImpliedCapWeeklyUsd
					} else if d.DeltaImpliedCapWeeklyUsd != nil {
						bestImpliedWeekly = *d.DeltaImpliedCapWeeklyUsd
					}
				}
				if bestImpliedWeekly <= 0 && activeRatio > 0 {
					base5h := cap5h
					if d.ImpliedCap5hUsd != nil && *d.ImpliedCap5hUsd > 0 {
						base5h = *d.ImpliedCap5hUsd
					}
					bestImpliedWeekly = roundTo(base5h*activeRatio, 1)
				}

				// Hard direction gate: never fire weekly_cap_shrink unless implied weekly cap is
				// genuinely below 85% of nominal capWeekly (prevents contradictory Detail/ImpliedCapUsd).
				if !(bestImpliedWeekly > 0 && bestImpliedWeekly >= capWeekly*0.85) {
					sev := "warn"
					if (bestImpliedWeekly > 0 && bestImpliedWeekly < capWeekly*0.55) ||
						(activeRatio > 0 && activeRatio < expectedRatio*0.55) {
						sev = "critical"
					}

					awRatio := 0.0
					if ratioWeekly > 0 {
						awRatio = roundTo(ratioWeekly, 2)
					}
					if bestImpliedWeekly > 0 && capWeekly > 0 {
						impliedRatio := roundTo(capWeekly/bestImpliedWeekly, 2)
						if awRatio < 1.2 || (!sameWindowStart && triggerDelta && impliedRatio > awRatio) {
							awRatio = impliedRatio
						}
					} else if activeRatio > 0 && awRatio < 1.2 {
						awRatio = roundTo(expectedRatio/activeRatio, 2)
					}

					var parts []string
					if d.ImpliedCap5hUsd != nil {
						parts = append(parts, fmt.Sprintf("5h 正常(推算 ~$%.0f)", *d.ImpliedCap5hUsd))
					} else {
						parts = append(parts, "5h 正常")
					}
					if bestImpliedWeekly > 0 {
						parts = append(parts, fmt.Sprintf("7d 推算 ~$%.0f / 名义 $%.0f", bestImpliedWeekly, capWeekly))
					} else {
						parts = append(parts, fmt.Sprintf("7d 扣额偏快(名义 $%.0f)", capWeekly))
					}
					switch {
					case winRatio > 0 && deltaRatio > 0:
						parts = append(parts, fmt.Sprintf("5h/7d=%.2fx / 增量 %.2fx vs 预期 %.1fx", winRatio, deltaRatio, expectedRatio))
					case deltaRatio > 0:
						parts = append(parts, fmt.Sprintf("增量 5h/7d=%.2fx vs 预期 %.1fx", deltaRatio, expectedRatio))
					case winRatio > 0:
						parts = append(parts, fmt.Sprintf("5h/7d=%.2fx vs 预期 %.1fx", winRatio, expectedRatio))
					}
					parts = append(parts, "疑似上游缩减周限")
					detail := strings.Join(parts, "，") + verSuffix

					aw = &QuotaBurnAnomaly{
						Kind:             "weekly_cap_shrink",
						Severity:         sev,
						PoolUsedUsd:      usedWeeklyUsd,
						ExpectedUsd:      roundTo(expectedWeekly, 2),
						Ratio:            awRatio,
						ImpliedCapUsd:    bestImpliedWeekly,
						NominalCapUsd:    capWeekly,
						WindowRatio:      winRatio,
						DeltaWindowRatio: deltaRatio,
						ExpectedRatio:    expectedRatio,
						AgyVersion:       agyVersion,
						Detail:           detail,
					}
				}
			}
		}

		// (b) cap_or_price_shift: both 5h and 7d elevated in lockstep (1.4x..2.2x).
		if aw == nil {
			excess5h := roundTo(used5hUsd-roundTo(expected5h, 2), 2)
			excessWeekly := roundTo(usedWeeklyUsd-roundTo(expectedWeekly, 2), 2)
			ratioLockstepOK := true
			if deltaRatio > 0 {
				ratioLockstepOK = deltaRatio >= expectedRatio*0.75
			} else if sameWindowStart && winRatio > 0 {
				ratioLockstepOK = winRatio >= expectedRatio*0.75
			} else if ratio5h > 0 && ratioWeekly/ratio5h >= 1.35 {
				ratioLockstepOK = false
			}

			if ratio5h >= 1.40 && ratio5h < 2.2 && excess5h >= minExcess5h &&
				ratioWeekly >= 1.40 && ratioWeekly < 2.2 && excessWeekly >= minExcessWeekly &&
				ratioLockstepOK {
				implied5hVal := 0.0
				if d.ImpliedCap5hUsd != nil {
					implied5hVal = *d.ImpliedCap5hUsd
				}
				impliedWkVal := 0.0
				if d.ImpliedCapWeeklyUsd != nil {
					impliedWkVal = *d.ImpliedCapWeeklyUsd
				}
				detail := fmt.Sprintf("5h 实扣 $%.2f vs 预期 $%.2f (%.2fx)", used5hUsd, roundTo(expected5h, 2), roundTo(ratio5h, 2))
				if implied5hVal > 0 {
					detail += fmt.Sprintf("，推算 ~$%.0f", implied5hVal)
				}
				detail += fmt.Sprintf("；7d 实扣 $%.2f vs 预期 $%.2f (%.2fx)", usedWeeklyUsd, roundTo(expectedWeekly, 2), roundTo(ratioWeekly, 2))
				if impliedWkVal > 0 {
					detail += fmt.Sprintf("，推算 ~$%.0f", impliedWkVal)
				}
				detail += "；5h 与 7d 扣额同步偏高，疑似上游调价或双池收紧" + verSuffix

				a5 = &QuotaBurnAnomaly{
					Kind:             "cap_or_price_shift",
					Severity:         "warn",
					PoolUsedUsd:      used5hUsd,
					ExpectedUsd:      roundTo(expected5h, 2),
					Ratio:            roundTo(ratio5h, 2),
					ImpliedCapUsd:    implied5hVal,
					NominalCapUsd:    cap5h,
					WindowRatio:      winRatio,
					DeltaWindowRatio: deltaRatio,
					ExpectedRatio:    expectedRatio,
					AgyVersion:       agyVersion,
					Detail:           detail,
				}
			}
		}
	}

	d.BurnAnomaly5h = a5
	if a5 != nil {
		logQuotaBurnAnomalyDebounced(accountID, "5h", a5, now)
	}

	d.BurnAnomalyWeekly = aw
	if aw != nil {
		logQuotaBurnAnomalyDebounced(accountID, "weekly", aw, now)
	}
}

func collectQuotaBurnAnomalies(accountID, accountLabel string, q QuotaSnapshot) []map[string]any {
	out := make([]map[string]any, 0)
	if q.Deduction == nil {
		return out
	}
	appendOne := func(win string, a *QuotaBurnAnomaly) {
		if a == nil {
			return
		}
		item := map[string]any{
			"accountId":    accountID,
			"accountLabel": accountLabel,
			"window":       win,
			"kind":         a.Kind,
			"severity":     a.Severity,
			"poolUsedUsd":  a.PoolUsedUsd,
			"expectedUsd":  a.ExpectedUsd,
			"ratio":        a.Ratio,
			"agyVersion":   a.AgyVersion,
			"detail":       a.Detail,
		}
		if a.ImpliedCapUsd > 0 {
			item["impliedCapUsd"] = a.ImpliedCapUsd
		}
		if a.NominalCapUsd > 0 {
			item["nominalCapUsd"] = a.NominalCapUsd
		}
		if a.WindowRatio > 0 {
			item["windowRatio"] = a.WindowRatio
		}
		if a.DeltaWindowRatio > 0 {
			item["deltaWindowRatio"] = a.DeltaWindowRatio
		}
		if a.ExpectedRatio > 0 {
			item["expectedRatio"] = a.ExpectedRatio
		}
		out = append(out, item)
	}
	appendOne("5h", q.Deduction.BurnAnomaly5h)
	appendOne("weekly", q.Deduction.BurnAnomalyWeekly)
	return out
}

func resolveGatewayBinaryStatus(eng acp.Engine) (agyVersion string, engineAlive bool, switchPending bool) {
	if eng == nil {
		eng = GlobalEngine
	}
	engInfo := eng.BinaryInfo()
	engineAlive, _ = engInfo["alive"].(bool)
	switchPending = acpBinarySwitchPendingOn(eng)
	binPath := ""
	if engineAlive {
		if r, _ := engInfo["running"].(string); r != "" {
			binPath = r
		}
	}
	if binPath == "" {
		if c, _ := engInfo["current"].(string); c != "" {
			binPath = c
		}
	}
	if binPath == "" {
		binPath = PatchedAgyBin
	}
	if binPath != "" {
		if _, err := os.Stat(binPath); err == nil {
			agyVersion = detectAgySemver(binPath)
		}
	}
	return agyVersion, engineAlive, switchPending
}

// buildDisabledPrimaryDashboardSkeleton returns an O(1) dashboard skeleton when the primary
// account is disabled, avoiding SQLite reads, directory scans, and CLI subprocess spawns.
func buildDisabledPrimaryDashboardSkeleton() map[string]any {
	nowISO := time.Now().UTC().Format(time.RFC3339)
	snap := gwcfg.Current()
	tosTripped, tosReason := IsTosTripped()
	poolHalt := CurrentPoolHaltState()
	memStat := readCgroupMemoryStatus()
	globalIdleRaw := effectiveGlobalIdleTarget()
	globalMaxW := globalIdleRaw
	if globalMaxW <= 0 {
		globalMaxW = effectiveMaxLiveWorkers()
	}
	globalBurstW := effectiveGlobalBurstMaxLiveWorkers()
	effAgentMode, agentModeCfg, agentModeSrc := effectiveAgentModeMeta()
	emptyWin := func() WindowAggregate { return WindowAggregate{Models: []ModelAggregate{}} }
	return map[string]any{
		"now": nowISO,
		"gateway": map[string]any{
			"instanceId":                snap.InstanceID,
			"instanceLabel":             snap.InstanceLabel,
			"port":                      GatewayPort,
			"binary":                    PatchedAgyBin,
			"agyVersion":                "",
			"agentMode":                 effAgentMode,
			"agentModeConfig":           agentModeCfg,
			"agentModeSource":           agentModeSrc,
			"agentModeSwitchPending":    false,
			"shadowBuiltinSkills":       snap.AgyAcpShadowBuiltinSkills,
			"engineAlive":               false,
			"binarySwitchPending":       false,
			"engine":                    "Go Native",
			"uiBuildId":                 DashboardBuildID(),
			"defaultModel":              DefaultModelID,
			"models":                    AgyModels,
			"contextWindowMax":          ModelOrDefault(DefaultModelID).ContextWindow,
			"activeSessionsCount":       0,
			"maxLiveWorkers":            0,
			"maxConcurrentPrompts":      0,
			"globalLiveWorkers":         0,
			"globalMaxLiveWorkers":      globalMaxW,
			"globalIdleTarget":          globalIdleRaw,
			"globalBurstMaxLiveWorkers": globalBurstW,
			"globalLogicalSessions":     0,
			"globalHibernatedSessions":  0,
			"cgroupWorkingSetBytes":     memStat.WorkingSetBytes,
			"cgroupAnonBytes":           memStat.AnonBytes,
			"cgroupFileBytes":           memStat.FileBytes,
			"cgroupLimitBytes":          memStat.LimitBytes,
			"cgroupUsagePct":            roundTo(memStat.UsagePct, 2),
			"tosTripped":                tosTripped,
			"tosTrippedReason":          tosReason,
			"poolHalted":                poolHalt.Halted,
			"poolHaltReason":            poolHalt.Reason,
			"poolHalt":                  poolHalt,
			"argonDegradationDetected":  argonDegradationDetectedTotal.Load(),
			"argonDegradationRecovered": argonDegradationRecoveredTotal.Load(),
			"cacheBurnWarnings":         cacheBurnWarningsTotal.Load(),
			"wafAutoBisectHealed":       WafBisectHealedTotal.Load(),
		},
		"quota": disabledPrimaryQuotaSnapshot(),
		"windows": map[string]WindowAggregate{
			"window5h":     emptyWin(),
			"windowWeekly": emptyWin(),
			"rolling5h":    emptyWin(),
			"rolling7d":    emptyWin(),
			"last24h":      emptyWin(),
			"allTime":      emptyWin(),
		},
		"canaryRoutes":       []map[string]any{},
		"cacheWarnings":      []map[string]any{},
		"quotaBurnAnomalies": []map[string]any{},
		"liveSessions":       []map[string]any{},
		"gatewayTurns":       []map[string]any{},
		"recentDbSteps":      []map[string]any{},
		"piUltra":            GlobalPiUltraManager.StatusSnapshot(),
	}
}

func BuildDashboardPayload(gw *GatewayServer, forceQuota bool) map[string]any {
	if primaryAccountDisabled() {
		return buildDisabledPrimaryDashboardSkeleton()
	}
	quota := FetchOfficialQuota(forceQuota)
	quotaWasRefreshing := quota.Refreshing
	liveGwSids := make(map[string]bool)

	liveSessions, gatewayTurns := gw.CollectDashboardTelemetry(liveGwSids)

	var latestTurnStamp int64
	if len(gatewayTurns) > 0 {
		latestTurnStamp, _ = gatewayTurns[0]["completedAtMs"].(int64)
	}

	var allSteps []ParsedModelStep
	var annotatedAll []annotatedStep
	var allTimeAgg WindowAggregate
	hasPrecomputedAllTime := false
	var stepsGen uint64
	var recentDbSteps []map[string]any
	convDir := ConversationsDir()
	appConvDir := AppConversationsDir()
	combinedConvDir := convDir + "\x00" + appConvDir + "\x00" + gwcfg.Current().AppConvDirRaw
	if GlobalStore.IsReady() {
		dbPath := GlobalStore.DBPath()
		now := time.Now()
		dashStepsCacheMu.Lock()
		dirSyncInterval := 2 * time.Second
		if !testing.Testing() {
			dirSyncInterval = 15 * time.Second
		}
		needDirSync := dbPath != dashCachedDBPath || combinedConvDir != dashCachedConvDir || now.Sub(dashLastDirSync) >= dirSyncInterval
		if needDirSync {
			dashLastDirSync = now
		}
		dashStepsCacheMu.Unlock()

		var gwSids map[string]bool
		if needDirSync {
			gwSids = mergeKnownAndLiveGwSids(liveGwSids)
			if testing.Testing() {
				if convDir != "" {
					GlobalStore.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, gw.BorrowReadOnlySessionDB)
				}
				if appConvDir != "" {
					GlobalStore.SyncUsageStepsFromSourceDir(appConvDir, "APP", "AGY_APP", "Antigravity App", gwSids)
				}
			} else if dashDirSyncRunning.CompareAndSwap(false, true) {
				// Non-blocking catch-up directory scan on production dashboard polls:
				// gateway turns already write steps directly to SQLite, so scanning thousands
				// of conversation .db/.db-wal files must never stall /api/dashboard.
				sidsCopy := make(map[string]bool, len(gwSids))
				for k, v := range gwSids {
					sidsCopy[k] = v
				}
				storeRef := GlobalStore
				go func(st *StateStore, cDir, aDir string, sids map[string]bool, g *GatewayServer) {
					defer dashDirSyncRunning.Store(false)
					if st == nil || !st.IsReady() {
						return
					}
					if cDir != "" {
						st.SyncUsageStepsFromDirWithRODBBorrow(cDir, sids, g.BorrowReadOnlySessionDB)
					}
					if aDir != "" {
						st.SyncUsageStepsFromSourceDir(aDir, "APP", "AGY_APP", "Antigravity App", sids)
					}
				}(storeRef, convDir, appConvDir, sidsCopy, gw)
			}
		}
		curVer := GlobalStore.TurnsAndUsageVersion()
		curRegSeq := gwSidRegSeq.Load()

		dashStepsCacheMu.Lock()
		dashCacheLastAccess = now
		needReload := dbPath != dashCachedDBPath ||
			combinedConvDir != dashCachedConvDir ||
			curVer != dashCachedVer ||
			len(liveGwSids) != dashCachedGwCnt ||
			curRegSeq != dashCachedRegSeq ||
			latestTurnStamp != dashCachedTurnStamp ||
			dashCachedAnnotated == nil
		if !needReload {
			annotatedAll = dashCachedAnnotated
			allTimeAgg = dashCachedAllTime
			hasPrecomputedAllTime = true
			stepsGen = dashCachedGen
			recentDbSteps = dashCachedRecent
			dashStepsCacheMu.Unlock()
		} else {
			dashStepsCacheMu.Unlock()
			if gwSids == nil {
				gwSids = mergeKnownAndLiveGwSids(liveGwSids)
			}
			requestedCutoff := time.Now().Unix() - activeUsageStepsWindowSec
			coldAgg, coldTail, cutoffUsed, okCold := GlobalStore.QueryColdWindowRollup(gwSids, requestedCutoff)
			if !okCold {
				cutoffUsed = requestedCutoff
			}
			if indexed, ok := GlobalStore.QueryActiveUsageStepsSince(gwSids, cutoffUsed); ok {
				allSteps = indexed
			}
			sortModelStepsChronological(allSteps)
			if okCold && coldAgg.StepsCount > 0 {
				annotatedAll = annotateSteadyStepsWithSeed(allSteps, coldTail)
				activeAgg := aggregateAnnotatedSteps(annotatedAll)
				allTimeAgg = mergeWindowAggregates([]WindowAggregate{coldAgg, activeAgg})
			} else {
				annotatedAll = annotateSteadySteps(allSteps)
				allTimeAgg = aggregateAnnotatedSteps(annotatedAll)
			}
			hasPrecomputedAllTime = true
			recentDbSteps = buildRecentDbSteps(allSteps, gatewayTurns)
			allSteps = nil
			dashStepsCacheMu.Lock()
			dashCachedDBPath = dbPath
			dashCachedConvDir = combinedConvDir
			dashCachedVer = curVer
			dashCachedGwCnt = len(liveGwSids)
			dashCachedRegSeq = curRegSeq
			dashCachedTurnStamp = latestTurnStamp
			dashCachedAnnotated = annotatedAll
			dashCachedAllTime = allTimeAgg
			dashCachedRecent = recentDbSteps
			dashCacheLastAccess = time.Now()
			dashCachedGen++
			stepsGen = dashCachedGen
			dashStepsCacheMu.Unlock()
		}
	} else {
		gwSids := mergeKnownAndLiveGwSids(liveGwSids)
		allSteps = append(allSteps, readFallbackStepsFromDir(convDir, "HOST", "AGY_CLI", "AGY CLI", gwSids)...)
		if appConvDir != "" {
			allSteps = append(allSteps, readFallbackStepsFromDir(appConvDir, "APP", "AGY_APP", "Antigravity App", gwSids)...)
		}
		sortModelStepsChronological(allSteps)
		annotatedAll = annotateSteadySteps(allSteps)
		allTimeAgg = aggregateAnnotatedSteps(annotatedAll)
		hasPrecomputedAllTime = true
		recentDbSteps = buildRecentDbSteps(allSteps, gatewayTurns)
	}

	now := time.Now()
	var windows map[string]WindowAggregate
	hitViewCache := false
	var viewKey string
	if stepsGen > 0 {
		viewKey = quotaViewCacheKey(quota, authoritativeAccountPlanTierOverride()+"|"+authoritativeAccountPlanTierHint())
	}
	if !forceQuota && stepsGen > 0 {
		dashStepsCacheMu.Lock()
		if dashViewGen == stepsGen && dashViewQuotaKey == viewKey && !dashViewBuiltAt.IsZero() && now.Sub(dashViewBuiltAt) >= 0 && now.Sub(dashViewBuiltAt) < 2*time.Second {
			quota = cloneQuotaSnapshot(dashViewQuota)
			windows = cloneWindowMap(dashViewWindows)
			hitViewCache = true
		}
		dashStepsCacheMu.Unlock()
	}
	if !hitViewCache {
		var allTimePtr *WindowAggregate
		if hasPrecomputedAllTime {
			allTimePtr = &allTimeAgg
		}
		quota, windows = buildQuotaViewAnnotated(quota, annotatedAll, allTimePtr, now)
		if stepsGen > 0 {
			dashStepsCacheMu.Lock()
			dashViewGen = stepsGen
			dashViewQuotaKey = viewKey
			dashViewBuiltAt = now
			dashViewQuota = cloneQuotaSnapshot(quota)
			dashViewQuota.Refreshing = false
			dashViewWindows = cloneWindowMap(windows)
			dashStepsCacheMu.Unlock()
		}
	}
	quota.Refreshing = quotaWasRefreshing || quotaRefreshing.Load()
	if !testing.Testing() {
		// Pre-warm monitor log cache asynchronously even while /usage is still loading.
		_ = collectAgyMonitorEventsNonBlocking(agyMonitorLogDir(), now, time.Local, false)
	}
	attachAgyMonitorQuotaDeduction(&quota, agyMonitorLogDir(), now, time.Local, forceQuota)
	snap := gwcfg.Current()
	agyVersion, engineAlive, binarySwitchPending := resolveGatewayBinaryStatus(gw.engine())
	selfAccID := currentProcessAccountID()
	attachQuotaBurnAnomalies(&quota, selfAccID, agyVersion, now)
	burnAnomalies := collectQuotaBurnAnomalies(snap.InstanceID, snap.InstanceLabel, quota)
	canaryRoutes := summarizeCanaryRoutes(liveSessions, windows["rolling5h"])
	cacheWarnings := summarizeCacheWarnings(liveSessions)
	tosTripped, tosReason := IsTosTripped()
	poolHalt := CurrentPoolHaltState()
	slotSnap := gw.CollectWorkerSlots(now)
	memStat := readCgroupMemoryStatus()
	globalIdleRaw := effectiveGlobalIdleTarget()
	globalMaxW := globalIdleRaw
	if globalMaxW <= 0 {
		globalMaxW = effectiveMaxLiveWorkers()
	}
	globalBurstW := effectiveGlobalBurstMaxLiveWorkers()

	effAgentMode, agentModeCfg, agentModeSrc := effectiveAgentModeMeta()
	activeAgentMode := effAgentMode
	agentModeSwitchPending := false
	if se, ok := gw.engine().(*SharedAcpEngine); ok && se != nil {
		activeAgentMode = se.ActiveAgentMode()
		agentModeSwitchPending = se.ModeSwitchPending()
	}

	return map[string]any{
		"now": time.Now().UTC().Format(time.RFC3339),
		"gateway": map[string]any{
			"instanceId":                snap.InstanceID,
			"instanceLabel":             snap.InstanceLabel,
			"port":                      GatewayPort,
			"binary":                    PatchedAgyBin,
			"agyVersion":                agyVersion,
			"agentMode":                 activeAgentMode,
			"agentModeConfig":           agentModeCfg,
			"agentModeSource":           agentModeSrc,
			"agentModeSwitchPending":    agentModeSwitchPending,
			"shadowBuiltinSkills":       snap.AgyAcpShadowBuiltinSkills,
			"engineAlive":               engineAlive,
			"binarySwitchPending":       binarySwitchPending,
			"engine":                    "Go Native",
			"uiBuildId":                 DashboardBuildID(),
			"defaultModel":              DefaultModelID,
			"models":                    AgyModels,
			"contextWindowMax":          ModelOrDefault(DefaultModelID).ContextWindow,
			"activeSessionsCount":       len(liveSessions),
			"maxLiveWorkers":            effectiveMaxLiveWorkers(),
			"maxConcurrentPrompts":      effectiveMaxConcurrentPrompts(),
			"globalLiveWorkers":         slotSnap.LiveWorkers,
			"globalMaxLiveWorkers":      globalMaxW,
			"globalIdleTarget":          globalIdleRaw,
			"globalBurstMaxLiveWorkers": globalBurstW,
			"globalLogicalSessions":     slotSnap.LogicalSessions,
			"globalHibernatedSessions":  slotSnap.HibernatedSessions,
			"cgroupWorkingSetBytes":     memStat.WorkingSetBytes,
			"cgroupAnonBytes":           memStat.AnonBytes,
			"cgroupFileBytes":           memStat.FileBytes,
			"cgroupLimitBytes":          memStat.LimitBytes,
			"cgroupUsagePct":            roundTo(memStat.UsagePct, 2),
			"tosTripped":                tosTripped,
			"tosTrippedReason":          tosReason,
			"poolHalted":                poolHalt.Halted,
			"poolHaltReason":            poolHalt.Reason,
			"poolHalt":                  poolHalt,
			"argonDegradationDetected":  argonDegradationDetectedTotal.Load(),
			"argonDegradationRecovered": argonDegradationRecoveredTotal.Load(),
			"cacheBurnWarnings":         cacheBurnWarningsTotal.Load(),
			"wafAutoBisectHealed":       WafBisectHealedTotal.Load(),
		},
		"quota":              quota,
		"windows":            windows,
		"canaryRoutes":       canaryRoutes,
		"cacheWarnings":      cacheWarnings,
		"quotaBurnAnomalies": burnAnomalies,
		"liveSessions":       liveSessions,
		"gatewayTurns":       gatewayTurns,
		"recentDbSteps":      recentDbSteps,
		"piUltra":            GlobalPiUltraManager.StatusSnapshot(),
	}
}
