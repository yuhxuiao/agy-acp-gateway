package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

const (
	PiUltraModelPrefix = "pi-ultra/"
	PiUltraProviderID  = "google-ai-ultra"
	piUltraLoginTTL    = 7 * 24 * time.Hour

	PiRouteStrategyRoundRobin       = "round-robin"
	PiRouteStrategyQuotaBalanced    = "quota-balanced"
	PiRouteStrategyLeastLoaded      = "least-loaded"
	PiRouteStrategyPriorityWeighted = "priority-weighted"
	PiRouteStrategyManualActive     = "manual-active"

	piUltraStickyTTL             = 6 * time.Hour
	piUltraStickyMaxEntries      = 4096
	piMalformedRotateThreshold   = 2
	piMalformedStreakWindow      = 15 * time.Minute
	piMalformedAvoidTTL          = 10 * time.Minute
	piMalformedMaxTrackedEntries = 1024
)

var (
	// Overridable in unit tests to probe local httptest origin via local httptest proxy.
	piUltraProbeIPURL     = "https://ipinfo.io/json"
	piUltraProbeGoogleURL = "https://www.google.com/generate_204"

	errPiAccountCooldown = errors.New("pi-ultra account in cooldown")
	errPiMaxConcurrency  = errors.New("pi-ultra max concurrency reached")
)

// PiUltraModelSpec describes one model served by official `pi` on the google-ai-ultra plan.
type PiUltraModelSpec struct {
	ID            string   `json:"id"`
	UpstreamModel string   `json:"upstreamModel"`
	DisplayName   string   `json:"displayName"`
	ContextWindow int      `json:"contextWindow"`
	MaxOutput     int      `json:"maxOutput"`
	ThinkingTiers []string `json:"thinkingTiers"`
	DefaultTier   string   `json:"defaultTier"`
}

var PiUltraModels = []PiUltraModelSpec{
	{
		ID:            "pi-ultra/gemini-4-neon",
		UpstreamModel: "gemini-4-neon",
		DisplayName:   "Pi Ultra / Gemini 4 Neon (1M)",
		ContextWindow: 1048576,
		MaxOutput:     65536,
		ThinkingTiers: []string{"low", "medium", "high", "xhigh"},
		DefaultTier:   "medium",
	},
	{
		ID:            "pi-ultra/gemini-4-carbon",
		UpstreamModel: "gemini-4-carbon",
		DisplayName:   "Pi Ultra / Gemini 4 Carbon (1M)",
		ContextWindow: 1048576,
		MaxOutput:     65536,
		ThinkingTiers: []string{"low", "medium", "high"},
		DefaultTier:   "high",
	},
	{
		ID:            "pi-ultra/gemini-4-hydrogen",
		UpstreamModel: "gemini-4-hydrogen",
		DisplayName:   "Pi Ultra / Gemini 4 Hydrogen (1M)",
		ContextWindow: 1048576,
		MaxOutput:     65536,
		ThinkingTiers: []string{"low", "medium", "high", "xhigh"},
		DefaultTier:   "medium",
	},
	{
		ID:            "pi-ultra/gemini-helium",
		UpstreamModel: "gemini-helium",
		DisplayName:   "Pi Ultra / Gemini Helium (1M)",
		ContextWindow: 1048576,
		MaxOutput:     65536,
		ThinkingTiers: []string{"minimal", "low", "medium", "high", "xhigh"},
		DefaultTier:   "medium",
	},
	{
		ID:            "pi-ultra/gemini-3.5-flash-lite",
		UpstreamModel: "gemini-3.5-flash-lite",
		DisplayName:   "Pi Ultra / Gemini 3.5 Flash-Lite (1M)",
		ContextWindow: 1048576,
		MaxOutput:     65536,
		ThinkingTiers: []string{"minimal", "low", "medium", "high"},
		DefaultTier:   "low",
	},
}

// PiUltraModelSelection is the resolved model + clamped thinking tier for a pi-ultra request.
type PiUltraModelSelection struct {
	Spec          PiUltraModelSpec
	ThinkingLevel string
	ExplicitTier  bool
}

// IsPiUltraModelName reports whether requested explicitly targets the isolated pi-ultra/* lane.
func IsPiUltraModelName(requested string) bool {
	s := strings.ToLower(strings.TrimSpace(requested))
	s = strings.TrimPrefix(s, "models/")
	return strings.HasPrefix(s, PiUltraModelPrefix)
}

// ResolvePiUltraModel resolves an explicit `pi-ultra/<model>[-<tier>]` model string.
// Returns (sel, true) only for explicit pi-ultra/* names; never silently hijacks Antigravity models.
func ResolvePiUltraModel(requested string) (PiUltraModelSelection, bool) {
	s := strings.TrimSpace(requested)
	if strings.HasPrefix(strings.ToLower(s), "models/") {
		s = s[len("models/"):]
	}
	lower := strings.ToLower(s)
	if !strings.HasPrefix(lower, PiUltraModelPrefix) {
		return PiUltraModelSelection{}, false
	}
	rest := strings.TrimPrefix(lower, PiUltraModelPrefix)
	if rest == "" {
		return PiUltraModelSelection{}, false
	}

	// Short convenient aliases inside pi-ultra/ namespace (also accepted with tier suffixes).
	aliasMap := map[string]string{
		"neon":            "gemini-4-neon",
		"carbon":          "gemini-4-carbon",
		"hydrogen":        "gemini-4-hydrogen",
		"helium":          "gemini-helium",
		"gemini-4-helium": "gemini-helium",
		"flash-lite":      "gemini-3.5-flash-lite",
		"flash":           "gemini-3.5-flash-lite",
	}

	// Exact match first.
	for _, m := range PiUltraModels {
		if rest == m.UpstreamModel {
			return PiUltraModelSelection{Spec: m, ThinkingLevel: m.DefaultTier}, true
		}
	}

	// Optional thinking suffix (`-minimal`, `-low`, `-medium`, `-high`, `-xhigh`, `:low`, etc.).
	for _, suffix := range []string{"-minimal", "-low", "-medium", "-high", "-xhigh", ":minimal", ":low", ":medium", ":high", ":xhigh"} {
		if strings.HasSuffix(rest, suffix) {
			base := strings.TrimSuffix(rest, suffix)
			if mapped, ok := aliasMap[base]; ok {
				base = mapped
			}
			tier := suffix[1:]
			for _, m := range PiUltraModels {
				if base == m.UpstreamModel {
					return PiUltraModelSelection{
						Spec:          m,
						ThinkingLevel: clampPiThinkingTier(m, tier),
						ExplicitTier:  true,
					}, true
				}
			}
		}
	}

	if mapped, ok := aliasMap[rest]; ok {
		for _, m := range PiUltraModels {
			if m.UpstreamModel == mapped {
				return PiUltraModelSelection{Spec: m, ThinkingLevel: m.DefaultTier}, true
			}
		}
	}
	return PiUltraModelSelection{}, false
}

func clampPiThinkingTier(spec PiUltraModelSpec, tier string) string {
	t := strings.ToLower(strings.TrimSpace(tier))
	if t == "" {
		return spec.DefaultTier
	}
	if t == "max" || t == "extra_high" || t == "extra-high" {
		t = "xhigh"
	}
	if t == "none" || t == "off" {
		// All google-ai-ultra models have reasoning:true; map off to lowest supported tier.
		return spec.ThinkingTiers[0]
	}
	for _, allowed := range spec.ThinkingTiers {
		if allowed == t {
			return allowed
		}
	}
	// Clamp xhigh -> high (e.g., gemini-4-carbon / flash-lite) or minimal -> low.
	if t == "xhigh" {
		return spec.ThinkingTiers[len(spec.ThinkingTiers)-1]
	}
	if t == "minimal" {
		return spec.ThinkingTiers[0]
	}
	return spec.DefaultTier
}

// PiUltraProbeResult stores the last secret-free egress IP probe outcome for an account.
type PiUltraProbeResult struct {
	OK          bool   `json:"ok"`
	IP          string `json:"ip,omitempty"`
	Country     string `json:"country,omitempty"`
	Region      string `json:"region,omitempty"`
	City        string `json:"city,omitempty"`
	Org         string `json:"org,omitempty"`
	LatencyMs   int    `json:"latencyMs,omitempty"`
	ProxyMasked string `json:"proxyMasked,omitempty"`
	CheckedAt   int64  `json:"checkedAt,omitempty"`
	Error       string `json:"error,omitempty"`
}

// PiUltraRoutingConfig persists pool-level scheduling and failover policies for pi-ultra/*.
type PiUltraRoutingConfig struct {
	Strategy        string `json:"strategy"`
	ActiveAccountID string `json:"activeAccountId,omitempty"`
	StickySession   *bool  `json:"stickySession,omitempty"`
	PriorityTiering *bool  `json:"priorityTiering,omitempty"`
	FailoverOn429   *bool  `json:"failoverOn429,omitempty"`
}

func normalizePiRouteStrategy(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", PiRouteStrategyRoundRobin, "rr":
		return PiRouteStrategyRoundRobin, true
	case PiRouteStrategyQuotaBalanced, "quota_balanced", "quota-first", "quota", "balance-quota":
		return PiRouteStrategyQuotaBalanced, true
	case PiRouteStrategyLeastLoaded, "least-load", "least_loaded", "smart":
		return PiRouteStrategyLeastLoaded, true
	case PiRouteStrategyPriorityWeighted, "priority_weighted", "weighted", "weighted-rr", "wrr", "priority", "fill-first":
		return PiRouteStrategyPriorityWeighted, true
	case PiRouteStrategyManualActive, "manual_active", "manual", "active":
		return PiRouteStrategyManualActive, true
	default:
		return PiRouteStrategyRoundRobin, false
	}
}

func (c PiUltraRoutingConfig) Normalized() PiUltraRoutingConfig {
	out := c
	out.Strategy, _ = normalizePiRouteStrategy(out.Strategy)
	out.ActiveAccountID = sanitizePiAccountID(out.ActiveAccountID)
	if out.StickySession == nil {
		t := true
		out.StickySession = &t
	}
	if out.PriorityTiering == nil {
		t := true
		out.PriorityTiering = &t
	}
	if out.FailoverOn429 == nil {
		t := true
		out.FailoverOn429 = &t
	}
	return out
}

func (c PiUltraRoutingConfig) StickySessionEnabled() bool {
	if c.StickySession == nil {
		return true
	}
	return *c.StickySession
}

func (c PiUltraRoutingConfig) PriorityTieringEnabled() bool {
	if c.PriorityTiering == nil {
		return true
	}
	return *c.PriorityTiering
}

func (c PiUltraRoutingConfig) FailoverOn429Enabled() bool {
	if c.FailoverOn429 == nil {
		return true
	}
	return *c.FailoverOn429
}

func (c PiUltraRoutingConfig) ToMap() map[string]any {
	norm := c.Normalized()
	return map[string]any{
		"strategy":        norm.Strategy,
		"activeAccountId": norm.ActiveAccountID,
		"stickySession":   norm.StickySessionEnabled(),
		"priorityTiering": norm.PriorityTieringEnabled(),
		"failoverOn429":   norm.FailoverOn429Enabled(),
	}
}

// PiUltraAccount is one isolated Google AI Ultra account managed via official `pi --agent-dir`.
type PiUltraAccount struct {
	ID                string                `json:"id"`
	Label             string                `json:"label"`
	Email             string                `json:"email,omitempty"`
	AccountName       string                `json:"accountName,omitempty"`
	AgentDir          string                `json:"agentDir"` // empty or "default" uses pi's default ~/.pi/agent
	Enabled           bool                  `json:"enabled"`
	Role              string                `json:"role,omitempty"`           // primary | standby
	SchedState        string                `json:"schedState,omitempty"`     // active | draining | disabled
	Priority          int                   `json:"priority,omitempty"`       // 1..1000, default 100 (lower = higher priority)
	Weight            int                   `json:"weight,omitempty"`         // 1..100, default 1
	MaxConcurrency    int                   `json:"maxConcurrency,omitempty"` // 0 = unlimited, 1..64
	AllowedModels     []string              `json:"allowedModels,omitempty"`  // empty = all 4 pi-ultra/* models
	Notes             string                `json:"notes,omitempty"`
	Proxy             string                `json:"proxy,omitempty"`
	ProxyPreset       string                `json:"proxyPreset,omitempty"`
	LastProbe         *PiUltraProbeResult   `json:"lastProbe,omitempty"`
	LastQuota         *PiUltraQuotaSnapshot `json:"lastQuota,omitempty"`
	AuthStatus        string                `json:"authStatus"` // ready | not_ready | invalid | unknown
	LastAuthCheckAt   int64                 `json:"lastAuthCheckAt,omitempty"`
	LastLoginAt       int64                 `json:"lastLoginAt,omitempty"`
	CacheStatsResetAt int64                 `json:"cacheStatsResetAt,omitempty"`
	CooldownUntil     int64                 `json:"cooldownUntil,omitempty"`
	CooldownReason    string                `json:"cooldownReason,omitempty"`
	Tripped           bool                  `json:"tripped,omitempty"`
	TrippedReason     string                `json:"trippedReason,omitempty"`
	LastError         string                `json:"lastError,omitempty"`
	RequestCount      int64                 `json:"requestCount,omitempty"`
	InputTokens       int64                 `json:"inputTokens,omitempty"`
	OutputTokens      int64                 `json:"outputTokens,omitempty"`
	CacheReadTokens   int64                 `json:"cacheReadTokens,omitempty"`
	ReasoningTokens   int64                 `json:"reasoningTokens,omitempty"`
	ImplicitDefault   bool                  `json:"implicitDefault,omitempty"`
}

func (a *PiUltraAccount) EffectiveRole() string {
	if a == nil {
		return AccountRolePrimary
	}
	return normalizeAccountRole(a.Role)
}

func (a *PiUltraAccount) IsStandby() bool {
	return a.EffectiveRole() == AccountRoleStandby
}

func (a *PiUltraAccount) EffectiveSchedState() string {
	if a == nil {
		return SchedStateDisabled
	}
	st, _ := normalizeSchedState(a.SchedState, a.Enabled)
	return st
}

func (a *PiUltraAccount) EffectivePriority() int {
	if a == nil {
		return defaultAccountPriority
	}
	return clampAccountPriority(a.Priority)
}

func (a *PiUltraAccount) EffectiveWeight() int {
	if a == nil {
		return defaultAccountWeight
	}
	return clampAccountWeight(a.Weight)
}

func (a *PiUltraAccount) EffectiveMaxConcurrency() int {
	if a == nil || a.MaxConcurrency <= 0 {
		return 0
	}
	if a.MaxConcurrency > 64 {
		return 64
	}
	return a.MaxConcurrency
}

func clampPiMaxConcurrency(c int) int {
	if c <= 0 {
		return 0
	}
	if c > 64 {
		return 64
	}
	return c
}

func normalizePiAllowedModels(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		s := strings.ToLower(strings.TrimSpace(raw))
		if s == "" {
			continue
		}
		if s == "*" || s == "pi-ultra/*" {
			return nil
		}
		sel, ok := ResolvePiUltraModel(s)
		if !ok {
			sel, ok = ResolvePiUltraModel(PiUltraModelPrefix + s)
		}
		if !ok {
			continue
		}
		if !seen[sel.Spec.ID] {
			seen[sel.Spec.ID] = true
			out = append(out, sel.Spec.ID)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (a *PiUltraAccount) AllowsModel(canonicalModelID string) bool {
	if a == nil {
		return false
	}
	if canonicalModelID == "" || len(a.AllowedModels) == 0 {
		return true
	}
	want := strings.ToLower(strings.TrimSpace(canonicalModelID))
	if sel, ok := ResolvePiUltraModel(want); ok {
		want = sel.Spec.ID
	} else if sel, ok := ResolvePiUltraModel(PiUltraModelPrefix + want); ok {
		want = sel.Spec.ID
	}
	for _, m := range a.AllowedModels {
		ml := strings.ToLower(strings.TrimSpace(m))
		if ml == "*" || ml == "pi-ultra/*" || ml == want {
			return true
		}
	}
	return false
}

func clonePiAccount(a *PiUltraAccount) PiUltraAccount {
	if a == nil {
		return PiUltraAccount{}
	}
	cp := *a
	if len(a.AllowedModels) > 0 {
		cp.AllowedModels = append([]string(nil), a.AllowedModels...)
	}
	if a.LastProbe != nil {
		pr := *a.LastProbe
		cp.LastProbe = &pr
	}
	if a.LastQuota != nil {
		cp.LastQuota = clonePiQuota(a.LastQuota)
	}
	return cp
}

type piUltraAccountsDisk struct {
	Version  int                   `json:"version"`
	Routing  *PiUltraRoutingConfig `json:"routing,omitempty"`
	Accounts []PiUltraAccount      `json:"accounts"`
}

type piUltraOAuthSession struct {
	accountID string
	cmd       *exec.Cmd
	ptyMaster *os.File
	stdinPipe io.WriteCloser
	authURL   string
	outBuf    bytes.Buffer
	outMu     sync.Mutex
	doneCh    chan struct{}
	exitErr   error
	startedAt time.Time
	cancel    context.CancelFunc
	proxyRaw  string
}

type piSessionMalformedState struct {
	accountID      string
	streak         int
	lastAt         time.Time
	avoidAccountID string
	avoidUntil     time.Time
}

// PiUltraManager coordinates isolated official `pi` accounts, OAuth login, auth checks,
// scheduling, cooldowns, sticky affinity, and the warm `pi --mode rpc` worker pool.
type PiUltraManager struct {
	mu               sync.RWMutex
	initialized      bool
	piBinPath        string
	piVersion        string
	accountsDir      string
	accountsFile     string
	routing          PiUltraRoutingConfig
	accounts         map[string]*PiUltraAccount
	order            []string
	rrCursor         int
	swrrState        map[string]*swrrEntry
	inflight         map[string]int
	stickyMu         sync.Mutex
	stickyLRU        *stickySessionLRU
	malformedStreaks map[string]*piSessionMalformedState
	oauthMu          sync.Mutex
	oauthSess        map[string]*piUltraOAuthSession
	quotaMu          sync.Mutex
	quotaFlight      map[string]*piQuotaFlight
	quotaLastAttempt map[string]time.Time
	telemetry        *piUltraTelemetryStore
	pool             *PiUltraWorkerPool
	bgCtx            context.Context
	bgCancel         context.CancelFunc
	bgWg             sync.WaitGroup
}

var GlobalPiUltraManager = NewPiUltraManager()

func NewPiUltraManager() *PiUltraManager {
	return &PiUltraManager{
		routing:          (PiUltraRoutingConfig{}).Normalized(),
		accounts:         make(map[string]*PiUltraAccount),
		swrrState:        make(map[string]*swrrEntry),
		inflight:         make(map[string]int),
		stickyLRU:        newStickySessionLRU(),
		malformedStreaks: make(map[string]*piSessionMalformedState),
		oauthSess:        make(map[string]*piUltraOAuthSession),
		quotaFlight:      make(map[string]*piQuotaFlight),
		quotaLastAttempt: make(map[string]time.Time),
	}
}

func (m *PiUltraManager) Init() {
	if isChildAccountWorker() {
		return
	}
	snap := gwcfg.Current()
	mode := strings.ToLower(strings.TrimSpace(snap.PiUltraEnabled))
	if mode == "false" || mode == "0" || mode == "off" || mode == "no" {
		return
	}

	piBin := strings.TrimSpace(snap.PiBin)
	if piBin == "" {
		piBin = "pi"
	}
	resolvedBin, err := exec.LookPath(piBin)
	if err != nil {
		if mode == "true" || mode == "1" || mode == "on" || mode == "yes" {
			LogEvent("PI_ULTRA_BIN_MISSING", "AGY_PI_ULTRA_ENABLED=true but pi binary not found in PATH", map[string]any{"piBin": piBin, "err": err.Error()})
		}
		return
	}

	ver := detectPiVersion(resolvedBin)
	accountsDir := strings.TrimSpace(snap.PiAccountsDir)
	if accountsDir == "" {
		accountsDir = filepath.Join(ProjectHome, "runtime", "pi-accounts")
	}
	_ = os.MkdirAll(accountsDir, 0700)

	m.quotaMu.Lock()
	m.quotaLastAttempt = make(map[string]time.Time)
	m.quotaMu.Unlock()

	m.mu.Lock()
	m.piBinPath = resolvedBin
	m.piVersion = ver
	m.accountsDir = accountsDir
	m.accountsFile = filepath.Join(accountsDir, "accounts.json")
	m.telemetry = newPiUltraTelemetryStore(filepath.Join(accountsDir, "telemetry.jsonl"))
	m.initialized = true
	if m.bgCancel != nil {
		m.bgCancel()
	}
	m.bgCtx, m.bgCancel = context.WithCancel(context.Background())
	bgCtx := m.bgCtx
	if m.pool == nil {
		m.pool = NewPiUltraWorkerPool(m, resolvedBin, accountsDir, snap.PiMaxWorkers, time.Duration(maxInt(snap.PiIdleTtlSec, 30))*time.Second)
	}
	m.loadAccountsLocked()
	if len(m.accounts) == 0 && snap.PiUseDefaultAgentDir {
		m.accounts["default"] = &PiUltraAccount{
			ID:              "default",
			Label:           "本机默认 Pi (~/.pi/agent)",
			AgentDir:        "",
			Enabled:         true,
			Role:            AccountRolePrimary,
			SchedState:      SchedStateActive,
			Priority:        defaultAccountPriority,
			Weight:          defaultAccountWeight,
			AuthStatus:      "unknown",
			ImplicitDefault: true,
		}
		m.order = []string{"default"}
	}
	m.mu.Unlock()

	// Non-blocking background auth check for known accounts so startup stays instant.
	m.bgWg.Add(1)
	go func() {
		defer m.bgWg.Done()
		m.checkAllAccountsAuthCtx(bgCtx, false)
	}()
	LogEvent("PI_ULTRA_READY", "Isolated pi-ultra lane initialized", map[string]any{
		"piBin":        resolvedBin,
		"piVersion":    ver,
		"accountsDir":  accountsDir,
		"accountCount": m.AccountCount(),
	})
}

func (m *PiUltraManager) Close() {
	m.mu.Lock()
	bgCancel := m.bgCancel
	m.bgCancel = nil
	m.bgCtx = nil
	m.initialized = false
	pool := m.pool
	m.mu.Unlock()
	if bgCancel != nil {
		bgCancel()
	}

	m.oauthMu.Lock()
	for id, sess := range m.oauthSess {
		if sess.cancel != nil {
			sess.cancel()
		}
		if sess.ptyMaster != nil {
			_ = sess.ptyMaster.Close()
		}
		delete(m.oauthSess, id)
	}
	m.oauthMu.Unlock()

	if pool != nil {
		pool.StopAll()
	}
	m.bgWg.Wait()
}

func detectPiVersion(piBin string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, piBin, "--version")
	cmd.Stdin = nil
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func (m *PiUltraManager) Enabled() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if !m.initialized || m.piBinPath == "" {
		return false
	}
	mode := strings.ToLower(strings.TrimSpace(gwcfg.Current().PiUltraEnabled))
	if mode == "true" || mode == "1" || mode == "on" || mode == "yes" {
		return true
	}
	for _, acc := range m.accounts {
		if acc.Enabled && (!acc.ImplicitDefault || acc.AuthStatus == "ready") {
			return true
		}
	}
	return false
}

func (m *PiUltraManager) HasPiBinary() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.initialized && m.piBinPath != ""
}

func (m *PiUltraManager) AccountCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.accounts)
}

func (m *PiUltraManager) ListModelsForAPI() []map[string]any {
	if !m.Enabled() {
		return nil
	}
	out := make([]map[string]any, 0, len(PiUltraModels))
	for _, spec := range PiUltraModels {
		out = append(out, map[string]any{
			"id":            spec.ID,
			"object":        "model",
			"created":       1796774400,
			"owned_by":      "google-ai-ultra-pi",
			"display_name":  spec.DisplayName,
			"context_limit": spec.ContextWindow,
			"max_output":    spec.MaxOutput,
		})
	}
	return out
}

func (m *PiUltraManager) ListGeminiModelsForAPI() []map[string]any {
	if !m.Enabled() {
		return nil
	}
	out := make([]map[string]any, 0, len(PiUltraModels))
	for _, spec := range PiUltraModels {
		out = append(out, map[string]any{
			"name":                       "models/" + spec.ID,
			"displayName":                spec.DisplayName,
			"inputTokenLimit":            spec.ContextWindow,
			"outputTokenLimit":           spec.MaxOutput,
			"supportedGenerationMethods": []string{"generateContent", "streamGenerateContent"},
		})
	}
	return out
}

func (m *PiUltraManager) loadAccountsLocked() {
	if m.accountsFile == "" {
		return
	}
	raw, err := os.ReadFile(m.accountsFile)
	if err != nil {
		return
	}
	var disk piUltraAccountsDisk
	if err := json.Unmarshal(raw, &disk); err != nil {
		LogEvent("PI_ULTRA_STORE_ERR", "Failed to parse pi-accounts/accounts.json", map[string]any{"err": err.Error()})
		return
	}
	if disk.Routing != nil {
		m.routing = disk.Routing.Normalized()
	} else {
		m.routing = (PiUltraRoutingConfig{}).Normalized()
	}
	m.accounts = make(map[string]*PiUltraAccount, len(disk.Accounts))
	m.order = make([]string, 0, len(disk.Accounts))
	now := time.Now().Unix()
	repairedStaleLabel := false
	for i := range disk.Accounts {
		a := disk.Accounts[i]
		id := sanitizePiAccountID(a.ID)
		if id == "" {
			continue
		}
		a.ID = id
		a.Email = sanitizePiAccountEmail(a.Email)
		a.AccountName = sanitizePiAccountName(a.AccountName)
		if a.Email != "" && sanitizePiAccountEmail(a.Label) != "" && !strings.EqualFold(a.Label, a.Email) {
			a.Label = a.Email
			repairedStaleLabel = true
		}
		if a.AuthStatus == "" {
			a.AuthStatus = "unknown"
		}
		a.Role = normalizeAccountRole(a.Role)
		a.SchedState, a.Enabled = normalizeSchedState(a.SchedState, a.Enabled)
		a.Priority = clampAccountPriority(a.Priority)
		a.Weight = clampAccountWeight(a.Weight)
		a.MaxConcurrency = clampPiMaxConcurrency(a.MaxConcurrency)
		a.AllowedModels = normalizePiAllowedModels(a.AllowedModels)
		a.ProxyPreset = strings.ToLower(strings.TrimSpace(a.ProxyPreset))
		if a.CooldownUntil <= now && (a.CooldownUntil != 0 || a.CooldownReason != "") {
			a.CooldownUntil = 0
			a.CooldownReason = ""
		}
		if a.LastProbe != nil {
			a.LastProbe.ProxyMasked = maskProxyURL(a.LastProbe.ProxyMasked)
		}
		cp := clonePiAccount(&a)
		m.accounts[id] = &cp
		m.order = append(m.order, id)
	}
	if m.routing.ActiveAccountID != "" {
		if _, ok := m.accounts[m.routing.ActiveAccountID]; !ok {
			m.routing.ActiveAccountID = ""
		}
	}
	if repairedStaleLabel {
		_ = m.saveAccountsLocked()
	}
}

func (m *PiUltraManager) saveAccountsLocked() error {
	if m.accountsFile == "" {
		return nil
	}
	normRouting := m.routing.Normalized()
	disk := piUltraAccountsDisk{
		Version:  2,
		Routing:  &normRouting,
		Accounts: make([]PiUltraAccount, 0, len(m.order)),
	}
	for _, id := range m.order {
		acc := m.accounts[id]
		if acc == nil || acc.ImplicitDefault {
			continue
		}
		disk.Accounts = append(disk.Accounts, clonePiAccount(acc))
	}
	data, err := json.MarshalIndent(disk, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(m.accountsFile), 0700); err != nil {
		return err
	}
	tmp := m.accountsFile + ".tmp-" + randomHex(4)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, m.accountsFile)
}

func (m *PiUltraManager) promoteImplicitDefaultLocked() {
	if def, ok := m.accounts["default"]; ok && def != nil && def.ImplicitDefault {
		def.ImplicitDefault = false
		def.AgentDir = ""
		if def.Role == "" {
			def.Role = AccountRolePrimary
		}
		def.SchedState, def.Enabled = normalizeSchedState(def.SchedState, def.Enabled)
		def.Priority = clampAccountPriority(def.Priority)
		def.Weight = clampAccountWeight(def.Weight)
	}
}

func (m *PiUltraManager) clearStickyForAccountLocked(accountID string) {
	m.stickyMu.Lock()
	if m.stickyLRU != nil {
		m.stickyLRU.clearForAccount(accountID)
	}
	m.stickyMu.Unlock()
}

// ClearStickyKey removes a single session's sticky account binding (e.g. on pre-stream 429 failover).
func (m *PiUltraManager) ClearStickyKey(callerScope, sessionKey string) {
	if sessionKey == "" {
		return
	}
	key := callerScope + "\x00" + sessionKey
	m.stickyMu.Lock()
	if m.stickyLRU != nil {
		m.stickyLRU.deleteKey(key)
	}
	m.stickyMu.Unlock()
}

// TouchStickyKey refreshes (or establishes) a session's sticky account binding, e.g. on
// parked_resume turns that bypass AcquireAccountForRequest so long tool loops stay pinned
// to their original account & exit IP.
func (m *PiUltraManager) TouchStickyKey(callerScope, sessionKey, accountID, modelID string) {
	if sessionKey == "" || accountID == "" {
		return
	}
	m.mu.RLock()
	enabled := m.routing.Normalized().StickySessionEnabled()
	m.mu.RUnlock()
	if !enabled {
		return
	}
	if sel, ok := ResolvePiUltraModel(modelID); ok {
		modelID = sel.Spec.ID
	}
	key := callerScope + "\x00" + sessionKey
	m.stickyMu.Lock()
	if m.stickyLRU == nil {
		m.stickyLRU = newStickySessionLRU()
	}
	m.stickyLRU.put(key, accountID, modelID, time.Now(), piUltraStickyTTL, piUltraStickyMaxEntries)
	m.stickyMu.Unlock()
}

// RecordSessionMalformed tracks consecutive Google Interactions malformed-response failures
// per session+account. Once a session hits piMalformedRotateThreshold consecutive failures on
// the same account, sticky affinity is cleared and that account is temporarily deprioritized
// for this session's next retry so client retries break out of poisoned worker/shard loops.
func (m *PiUltraManager) RecordSessionMalformed(callerScope, sessionKey, accountID string) (streak int, rotated bool) {
	if sessionKey == "" || accountID == "" {
		return 0, false
	}
	key := callerScope + "\x00" + sessionKey
	now := time.Now()
	m.stickyMu.Lock()
	defer m.stickyMu.Unlock()
	if m.malformedStreaks == nil {
		m.malformedStreaks = make(map[string]*piSessionMalformedState)
	}
	if len(m.malformedStreaks) >= piMalformedMaxTrackedEntries {
		for k, st := range m.malformedStreaks {
			if st == nil || (now.Sub(st.lastAt) > piMalformedStreakWindow && now.After(st.avoidUntil)) {
				delete(m.malformedStreaks, k)
			}
		}
		if len(m.malformedStreaks) >= piMalformedMaxTrackedEntries {
			var oldestKey string
			var oldestAt time.Time
			for k, st := range m.malformedStreaks {
				if oldestKey == "" || (st != nil && st.lastAt.Before(oldestAt)) {
					oldestKey = k
					if st != nil {
						oldestAt = st.lastAt
					}
				}
			}
			if oldestKey != "" {
				delete(m.malformedStreaks, oldestKey)
			}
		}
	}
	st := m.malformedStreaks[key]
	if st == nil || st.accountID != accountID || now.Sub(st.lastAt) > piMalformedStreakWindow {
		st = &piSessionMalformedState{
			accountID: accountID,
			streak:    1,
			lastAt:    now,
		}
		m.malformedStreaks[key] = st
	} else {
		st.streak++
		st.lastAt = now
	}
	streak = st.streak
	if st.streak >= piMalformedRotateThreshold {
		if m.stickyLRU != nil {
			m.stickyLRU.deleteKey(key)
		}
		st.avoidAccountID = accountID
		st.avoidUntil = now.Add(piMalformedAvoidTTL)
		st.streak = 0
		rotated = true
	}
	return streak, rotated
}

// ClearSessionMalformed resets any tracked malformed-response streak or avoidance once a session succeeds.
func (m *PiUltraManager) ClearSessionMalformed(callerScope, sessionKey string) {
	if sessionKey == "" {
		return
	}
	key := callerScope + "\x00" + sessionKey
	m.stickyMu.Lock()
	if m.malformedStreaks != nil {
		delete(m.malformedStreaks, key)
	}
	m.stickyMu.Unlock()
}

func (m *PiUltraManager) sessionMalformedAvoidAccountLocked(stickyKey string, now time.Time) string {
	if stickyKey == "" || m.malformedStreaks == nil {
		return ""
	}
	st := m.malformedStreaks[stickyKey]
	if st == nil {
		return ""
	}
	if st.avoidAccountID != "" && now.Before(st.avoidUntil) {
		return st.avoidAccountID
	}
	if now.Sub(st.lastAt) > piMalformedStreakWindow {
		delete(m.malformedStreaks, stickyKey)
	}
	return ""
}

func (m *PiUltraManager) FailoverOn429Enabled() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.routing.FailoverOn429Enabled()
}

func (m *PiUltraManager) GetRoutingConfig() PiUltraRoutingConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.routing.Normalized()
}

var piAccountIDRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}$`)

func sanitizePiAccountID(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if !piAccountIDRe.MatchString(s) {
		return ""
	}
	return s
}

func (m *PiUltraManager) effectiveAgentDirLocked(acc *PiUltraAccount) string {
	if acc == nil || acc.ImplicitDefault || strings.TrimSpace(acc.AgentDir) == "" || strings.EqualFold(strings.TrimSpace(acc.AgentDir), "default") {
		return ""
	}
	return acc.AgentDir
}

func resolvePiProxyChecked(accountID, proxy, preset string) (string, error) {
	cleanProxy := strings.TrimSpace(proxy)
	cleanPreset := strings.ToLower(strings.TrimSpace(preset))
	if cleanPreset == "direct" {
		return "", nil
	}
	if cleanPreset != "" {
		if err := validateProxyPreset(cleanPreset); err != nil {
			return "", err
		}
		customArg := ""
		if cleanPreset == "custom" {
			customArg = cleanProxy
		}
		idToken := sanitizePiAccountID(accountID)
		if idToken == "" {
			idToken = "probe"
		}
		// Use "piu-<id>" (no colon!) so HTTP Basic Auth username stays RFC 7617 compliant with Resin.
		return GlobalAccountManager.ResolveAccountProxyChecked(AccountProfile{
			ID:          "piu-" + idToken,
			CustomProxy: customArg,
			ProxyPreset: cleanPreset,
		})
	}
	if cleanProxy != "" {
		idToken := sanitizePiAccountID(accountID)
		if idToken == "" {
			idToken = "probe"
		}
		return GlobalAccountManager.ResolveAccountProxyChecked(AccountProfile{
			ID:          "piu-" + idToken,
			CustomProxy: cleanProxy,
			ProxyPreset: "custom",
		})
	}
	return resolvePrimaryUpstreamProxyChecked()
}

func resolvePiInheritedProxyInfo() (preset string, proxyMasked string) {
	if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		if acc, ok := GlobalAccountManager.GetPrimaryAccount(); ok {
			p := strings.ToLower(strings.TrimSpace(acc.ProxyPreset))
			resolved, err := GlobalAccountManager.ResolveAccountProxyChecked(acc)
			if err == nil && resolved != "" {
				if p != "" && p != "direct" {
					return p, maskProxyURL(resolved)
				}
				return "custom", maskProxyURL(resolved)
			}
			if p != "" {
				return p, ""
			}
			return "direct", ""
		}
	}
	if raw := strings.TrimSpace(gwcfg.Current().UpstreamProxy); raw != "" {
		return "custom", maskProxyURL(raw)
	}
	return "direct", ""
}

func (m *PiUltraManager) resolveAccountProxyChecked(acc *PiUltraAccount) (string, error) {
	if acc == nil {
		return resolvePrimaryUpstreamProxyChecked()
	}
	return resolvePiProxyChecked(acc.ID, acc.Proxy, acc.ProxyPreset)
}

const piNodeAutoSelectFamilyFlag = "--network-family-autoselection-attempt-timeout=2000"

func (m *PiUltraManager) buildPiSubprocessEnv(acc *PiUltraAccount, proxyURL string, extra map[string]string) []string {
	stripProxyEnv := proxyURL != "" || (acc != nil && strings.EqualFold(strings.TrimSpace(acc.ProxyPreset), "direct"))
	env := make([]string, 0, len(os.Environ())+len(extra)+12)
	existingNodeOpts := ""
	for _, kv := range os.Environ() {
		if isStrippedLeafAgySubprocessEnv(kv) {
			continue
		}
		if stripProxyEnv {
			upper := strings.ToUpper(kv)
			if strings.HasPrefix(upper, "HTTP_PROXY=") ||
				strings.HasPrefix(upper, "HTTPS_PROXY=") ||
				strings.HasPrefix(upper, "ALL_PROXY=") ||
				strings.HasPrefix(upper, "NODE_USE_ENV_PROXY=") {
				continue
			}
		}
		if proxyURL != "" && strings.HasPrefix(kv, "NODE_OPTIONS=") {
			existingNodeOpts = strings.TrimSpace(strings.TrimPrefix(kv, "NODE_OPTIONS="))
			continue
		}
		env = append(env, kv)
	}
	if proxyURL != "" {
		// NODE_USE_ENV_PROXY=1 forces Node 22+'s built-in undici fetch() to honor HTTP_PROXY/HTTPS_PROXY
		// even in `pi auth print-bearer-token` / `pi auth check`, where pi's runAuthCommand returns
		// before configureHttpDispatcher(). Match pi's 2000ms autoSelectFamilyAttemptTimeout via
		// NODE_OPTIONS so high-latency proxy hops do not abort at Node's 250ms default.
		// NO_PROXY keeps loopback bridge calls direct, and NODE_NO_WARNINGS=1 prevents Node's
		// experimental [UNDICI-EHPA] banner from polluting stderr.
		nodeOpts := existingNodeOpts
		if !strings.Contains(nodeOpts, "--network-family-autoselection-attempt-timeout") {
			if nodeOpts != "" {
				nodeOpts += " " + piNodeAutoSelectFamilyFlag
			} else {
				nodeOpts = piNodeAutoSelectFamilyFlag
			}
		}
		env = append(env,
			"HTTP_PROXY="+proxyURL,
			"HTTPS_PROXY="+proxyURL,
			"ALL_PROXY="+proxyURL,
			"http_proxy="+proxyURL,
			"https_proxy="+proxyURL,
			"all_proxy="+proxyURL,
			"NO_PROXY=127.0.0.1,localhost,::1",
			"no_proxy=127.0.0.1,localhost,::1",
			"NODE_USE_ENV_PROXY=1",
			"NODE_NO_WARNINGS=1",
			"NODE_OPTIONS="+nodeOpts,
		)
	} else if stripProxyEnv {
		env = append(env, "NODE_USE_ENV_PROXY=0")
	}
	for k, v := range extra {
		env = append(env, k+"="+v)
	}
	return env
}

// PiUltraAccountUpsertInput carries full or partial account upsert fields for POST /api/pi-ultra/accounts.
type PiUltraAccountUpsertInput struct {
	ID             string    `json:"id"`
	Label          string    `json:"label"`
	ClearLabel     bool      `json:"clearLabel,omitempty"`
	Proxy          string    `json:"proxy"`
	CustomProxy    string    `json:"customProxy"`
	ProxyPreset    *string   `json:"proxyPreset"`
	Enabled        *bool     `json:"enabled"`
	UseDefaultDir  *bool     `json:"useDefaultDir"`
	Role           *string   `json:"role"`
	SchedState     *string   `json:"schedState"`
	Priority       *int      `json:"priority"`
	Weight         *int      `json:"weight"`
	MaxConcurrency *int      `json:"maxConcurrency"`
	AllowedModels  *[]string `json:"allowedModels"`
	Notes          *string   `json:"notes"`
}

// UnmarshalJSON distinguishes an explicitly cleared `"label": ""` from an omitted `"label"`
// in partial JSON updates so callers can reset a custom nickname back to auto-detected email
// without breaking partial edits such as `{"id":"x","role":"standby"}`.
func (in *PiUltraAccountUpsertInput) UnmarshalJSON(data []byte) error {
	type alias PiUltraAccountUpsertInput
	var tmp alias
	if err := json.Unmarshal(data, &tmp); err != nil {
		return err
	}
	*in = PiUltraAccountUpsertInput(tmp)
	if strings.TrimSpace(in.Label) == "" && !in.ClearLabel {
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(data, &raw); err == nil {
			if _, hasLabel := raw["label"]; hasLabel {
				in.ClearLabel = true
			}
		}
	}
	return nil
}

// UpsertAccount creates or updates a managed isolated pi-ultra account (legacy signature wrapper).
func (m *PiUltraManager) UpsertAccount(id, label, proxy string, proxyPresetPtr *string, enabled bool, useDefaultDir bool) (*PiUltraAccount, error) {
	return m.UpsertAccountEx(PiUltraAccountUpsertInput{
		ID:            id,
		Label:         label,
		Proxy:         proxy,
		ProxyPreset:   proxyPresetPtr,
		Enabled:       &enabled,
		UseDefaultDir: &useDefaultDir,
	})
}

// UpsertAccountEx creates or updates a managed pi-ultra account with full AGY-parity pool attributes.
// Omitted pointer fields preserve existing values on partial edits.
// CRITICAL: Never deletes an existing `default` (`implicitDefault`) slot when adding account #2..#10 —
// promotes `default` into a persisted managed slot with AgentDir="" so already-logged-in creds stay intact.
func (m *PiUltraManager) UpsertAccountEx(in PiUltraAccountUpsertInput) (*PiUltraAccount, error) {
	cleanID := sanitizePiAccountID(in.ID)
	if cleanID == "" {
		return nil, errors.New("invalid account id: use lowercase a-z, 0-9, '-' or '_' (max 32 chars)")
	}
	cleanProxy := strings.TrimSpace(in.Proxy)
	if cleanProxy == "" && strings.TrimSpace(in.CustomProxy) != "" {
		cleanProxy = strings.TrimSpace(in.CustomProxy)
	}
	hasPresetUpdate := in.ProxyPreset != nil
	cleanPreset := ""
	if hasPresetUpdate {
		cleanPreset = strings.ToLower(strings.TrimSpace(*in.ProxyPreset))
		if err := validateProxyPreset(cleanPreset); err != nil {
			return nil, fmt.Errorf("invalid proxy preset: %w", err)
		}
	}
	if in.Role != nil {
		r := strings.ToLower(strings.TrimSpace(*in.Role))
		if r != "" && r != AccountRolePrimary && r != AccountRoleStandby {
			return nil, fmt.Errorf("invalid role %q: must be primary or standby", *in.Role)
		}
	}
	if in.SchedState != nil {
		st := strings.ToLower(strings.TrimSpace(*in.SchedState))
		if st != "" && st != SchedStateActive && st != SchedStateDraining && st != SchedStateDisabled {
			return nil, fmt.Errorf("invalid schedState %q: must be active, draining, or disabled", *in.SchedState)
		}
	}

	m.mu.RLock()
	var existingProxy, existingPreset string
	if prev, ok := m.accounts[cleanID]; ok {
		existingProxy = prev.Proxy
		existingPreset = prev.ProxyPreset
	}
	m.mu.RUnlock()

	effectivePreset := existingPreset
	if hasPresetUpdate {
		effectivePreset = cleanPreset
	}
	effectiveProxy := existingProxy
	if cleanProxy == "-" {
		effectiveProxy = ""
	} else if cleanProxy != "" {
		effectiveProxy = cleanProxy
	} else if hasPresetUpdate && cleanPreset != "custom" {
		// Switching away from custom proxy (to inherit "", direct, or a Resin preset) clears stale custom URL.
		effectiveProxy = ""
	}

	if effectivePreset == "direct" {
		// Explicit host direct egress — always valid.
	} else if effectiveProxy != "" || effectivePreset != "" {
		if _, err := resolvePiProxyChecked(cleanID, effectiveProxy, effectivePreset); err != nil {
			return nil, fmt.Errorf("invalid proxy config: %s", redactProbeError(err.Error(), effectiveProxy, cleanProxy))
		}
	}

	m.mu.Lock()
	if !m.initialized {
		m.mu.Unlock()
		return nil, errors.New("pi binary not available; install @earendil-works/pi-coding-agent >= 1.9.0")
	}
	// Promote implicit default slot into a persisted managed slot (AgentDir: "") rather than deleting it!
	m.promoteImplicitDefaultLocked()

	acc, exists := m.accounts[cleanID]
	needRecycleWorkers := false
	needClearSticky := false
	if !exists {
		agentDir := filepath.Join(m.accountsDir, cleanID)
		if in.UseDefaultDir != nil && *in.UseDefaultDir {
			agentDir = ""
		} else {
			_ = os.MkdirAll(agentDir, 0700)
		}
		enabled := true
		if in.Enabled != nil {
			enabled = *in.Enabled
		}
		schedState := SchedStateActive
		if in.SchedState != nil && strings.TrimSpace(*in.SchedState) != "" {
			schedState = strings.ToLower(strings.TrimSpace(*in.SchedState))
		}
		schedState, enabled = normalizeSchedState(schedState, enabled)
		role := AccountRolePrimary
		if in.Role != nil {
			role = normalizeAccountRole(*in.Role)
		}
		priority := defaultAccountPriority
		if in.Priority != nil {
			priority = clampAccountPriority(*in.Priority)
		}
		weight := defaultAccountWeight
		if in.Weight != nil {
			weight = clampAccountWeight(*in.Weight)
		}
		maxConc := 0
		if in.MaxConcurrency != nil {
			maxConc = clampPiMaxConcurrency(*in.MaxConcurrency)
		}
		var allowed []string
		if in.AllowedModels != nil {
			allowed = normalizePiAllowedModels(*in.AllowedModels)
		}
		notes := ""
		if in.Notes != nil {
			notes = truncateRunes(strings.TrimSpace(*in.Notes), 500)
		}
		acc = &PiUltraAccount{
			ID:             cleanID,
			Label:          strings.TrimSpace(in.Label),
			AgentDir:       agentDir,
			Enabled:        enabled,
			Role:           role,
			SchedState:     schedState,
			Priority:       priority,
			Weight:         weight,
			MaxConcurrency: maxConc,
			AllowedModels:  allowed,
			Notes:          notes,
			AuthStatus:     "unknown",
		}
		if acc.Label == "" {
			acc.Label = cleanID
		}
		m.accounts[cleanID] = acc
		m.order = append(m.order, cleanID)
	} else {
		oldProxy, oldPreset, oldDir, oldEnabled, oldWeight := acc.Proxy, acc.ProxyPreset, acc.AgentDir, acc.Enabled, acc.Weight
		acc.ImplicitDefault = false
		if cleanLabel := strings.TrimSpace(in.Label); cleanLabel != "" {
			acc.Label = cleanLabel
		} else if in.ClearLabel {
			if acc.Email != "" {
				acc.Label = acc.Email
			} else {
				acc.Label = cleanID
			}
		}
		enabled := acc.Enabled
		if in.Enabled != nil {
			enabled = *in.Enabled
		}
		schedState := acc.EffectiveSchedState()
		if in.SchedState != nil && strings.TrimSpace(*in.SchedState) != "" {
			schedState = strings.ToLower(strings.TrimSpace(*in.SchedState))
			if in.Enabled == nil && (schedState == SchedStateActive || schedState == SchedStateDraining) {
				enabled = true
			}
		} else if in.Enabled != nil && *in.Enabled && schedState == SchedStateDisabled {
			schedState = SchedStateActive
		}
		acc.SchedState, acc.Enabled = normalizeSchedState(schedState, enabled)
		if in.UseDefaultDir != nil {
			if *in.UseDefaultDir {
				acc.AgentDir = ""
			} else if acc.AgentDir == "" {
				acc.AgentDir = filepath.Join(m.accountsDir, cleanID)
				_ = os.MkdirAll(acc.AgentDir, 0700)
			}
		}
		if in.Role != nil {
			acc.Role = normalizeAccountRole(*in.Role)
		}
		if in.Priority != nil {
			acc.Priority = clampAccountPriority(*in.Priority)
		}
		if in.Weight != nil {
			acc.Weight = clampAccountWeight(*in.Weight)
		}
		if in.MaxConcurrency != nil {
			acc.MaxConcurrency = clampPiMaxConcurrency(*in.MaxConcurrency)
		}
		if in.AllowedModels != nil {
			acc.AllowedModels = normalizePiAllowedModels(*in.AllowedModels)
		}
		if in.Notes != nil {
			acc.Notes = truncateRunes(strings.TrimSpace(*in.Notes), 500)
		}
		if oldProxy != effectiveProxy || oldPreset != effectivePreset {
			acc.LastProbe = nil
			needRecycleWorkers = true
			if acc.CooldownReason == "location_not_supported" || acc.CooldownReason == "proxy_transport_error" || acc.CooldownReason == "upstream_overloaded_503" {
				acc.CooldownUntil = 0
				acc.CooldownReason = ""
			}
			lowerErr := strings.ToLower(acc.LastError)
			if strings.Contains(lowerErr, "location") || strings.Contains(lowerErr, "available-regions") || strings.Contains(lowerErr, "proxy") || strings.Contains(lowerErr, "connect tunnel") || strings.Contains(lowerErr, "high demand") {
				acc.LastError = ""
			}
		}
		if oldDir != acc.AgentDir || oldEnabled != acc.Enabled {
			needRecycleWorkers = true
		}
		if !acc.Enabled {
			needClearSticky = true
			m.advanceActiveOnDisableLocked(cleanID)
		}
		if oldWeight != acc.Weight {
			m.swrrState = make(map[string]*swrrEntry)
		}
	}
	acc.Proxy = effectiveProxy
	acc.ProxyPreset = effectivePreset
	if needClearSticky {
		m.clearStickyForAccountLocked(cleanID)
	}
	pool := m.pool
	err := m.saveAccountsLocked()
	cp := clonePiAccount(acc)
	m.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if needRecycleWorkers && pool != nil {
		pool.StopAccountWorkers(cleanID)
	}
	return &cp, nil
}

func (m *PiUltraManager) removeFromOrderLocked(id string) {
	out := m.order[:0]
	for _, x := range m.order {
		if x != id {
			out = append(out, x)
		}
	}
	m.order = out
	if m.rrCursor >= len(m.order) {
		m.rrCursor = 0
	}
}

func (m *PiUltraManager) advanceActiveOnDisableLocked(disabledID string) {
	if m.routing.ActiveAccountID != disabledID {
		return
	}
	nowTime := time.Now()
	now := nowTime.Unix()
	pickNext := func(allowStandby, allowCooling bool) string {
		for _, oid := range m.order {
			if oid == disabledID {
				continue
			}
			a := m.accounts[oid]
			if a == nil || !a.Enabled || a.EffectiveSchedState() != SchedStateActive || a.Tripped {
				continue
			}
			if a.AuthStatus == "not_ready" || a.AuthStatus == "invalid" {
				continue
			}
			if !allowStandby && a.IsStandby() {
				continue
			}
			if !allowCooling && (a.CooldownUntil > now || piQuotaIsExhausted(a.LastQuota, nowTime)) {
				continue
			}
			return oid
		}
		return ""
	}
	next := pickNext(false, false)
	if next == "" {
		next = pickNext(true, false)
	}
	if next == "" {
		next = pickNext(true, true)
	}
	m.routing.ActiveAccountID = next
}

// DeleteAccount removes an account from accounts.json and stops any live workers for it.
func (m *PiUltraManager) DeleteAccount(id string) error {
	cleanID := sanitizePiAccountID(id)
	if cleanID == "" {
		return errors.New("invalid account id")
	}
	m.mu.Lock()
	if _, ok := m.accounts[cleanID]; !ok {
		m.mu.Unlock()
		return errors.New("account not found")
	}
	m.advanceActiveOnDisableLocked(cleanID)
	delete(m.accounts, cleanID)
	m.removeFromOrderLocked(cleanID)
	m.clearStickyForAccountLocked(cleanID)
	m.swrrState = make(map[string]*swrrEntry)
	pool := m.pool
	err := m.saveAccountsLocked()
	m.mu.Unlock()
	if pool != nil {
		pool.StopAccountWorkers(cleanID)
	}
	return err
}

// PiUltraRoutingUpdateInput supports partial updates to pool routing settings.
type PiUltraRoutingUpdateInput struct {
	Strategy        *string `json:"strategy"`
	ActiveAccountID *string `json:"activeAccountId"`
	StickySession   *bool   `json:"stickySession"`
	PriorityTiering *bool   `json:"priorityTiering"`
	FailoverOn429   *bool   `json:"failoverOn429"`
}

// UpdateRoutingConfig validates, applies, and persists pool routing configuration.
func (m *PiUltraManager) UpdateRoutingConfig(in PiUltraRoutingUpdateInput) (PiUltraRoutingConfig, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.initialized {
		return PiUltraRoutingConfig{}, errors.New("pi binary not available")
	}
	next := m.routing.Normalized()
	if in.Strategy != nil {
		norm, ok := normalizePiRouteStrategy(*in.Strategy)
		if !ok {
			return PiUltraRoutingConfig{}, fmt.Errorf("invalid routing strategy %q: must be round-robin, quota-balanced, least-loaded, priority-weighted, or manual-active", *in.Strategy)
		}
		next.Strategy = norm
	}
	if in.ActiveAccountID != nil {
		raw := strings.TrimSpace(*in.ActiveAccountID)
		if raw == "" {
			next.ActiveAccountID = ""
		} else {
			cid := sanitizePiAccountID(raw)
			if cid == "" {
				return PiUltraRoutingConfig{}, fmt.Errorf("invalid activeAccountId %q", raw)
			}
			if _, ok := m.accounts[cid]; !ok {
				return PiUltraRoutingConfig{}, fmt.Errorf("activeAccountId %q not found", cid)
			}
			next.ActiveAccountID = cid
		}
	}
	if in.StickySession != nil {
		v := *in.StickySession
		next.StickySession = &v
	}
	if in.PriorityTiering != nil {
		v := *in.PriorityTiering
		next.PriorityTiering = &v
	}
	if in.FailoverOn429 != nil {
		v := *in.FailoverOn429
		next.FailoverOn429 = &v
	}
	if def, ok := m.accounts["default"]; ok && def.ImplicitDefault && (def.AuthStatus == "ready" || next.ActiveAccountID == "default") {
		m.promoteImplicitDefaultLocked()
	}
	m.routing = next.Normalized()
	m.swrrState = make(map[string]*swrrEntry)
	if err := m.saveAccountsLocked(); err != nil {
		return PiUltraRoutingConfig{}, err
	}
	return m.routing, nil
}

// PiUltraActionRequest describes one pool/account control action for POST /api/pi-ultra/action.
type PiUltraActionRequest struct {
	AccountID      string `json:"accountId"`
	Action         string `json:"action"`
	SwitchStrategy bool   `json:"switchStrategy,omitempty"`
}

// PerformAction executes AGY-parity pool and per-account actions.
func (m *PiUltraManager) PerformAction(ctx context.Context, req PiUltraActionRequest) (map[string]any, error) {
	act := strings.ToLower(strings.TrimSpace(req.Action))
	cleanID := sanitizePiAccountID(req.AccountID)

	switch act {
	case "check_all":
		if ctx == nil {
			ctx = context.Background()
		}
		results := m.checkAllAccountsAuthResultsCtx(ctx, true)
		return map[string]any{
			"ok":       true,
			"action":   act,
			"results":  results,
			"snapshot": m.StatusSnapshot(),
		}, nil

	case "clear_all_cooldown":
		m.mu.Lock()
		cleared := 0
		for _, acc := range m.accounts {
			if acc == nil {
				continue
			}
			if acc.CooldownUntil > 0 || acc.CooldownReason != "" || acc.Tripped || acc.TrippedReason != "" || acc.LastError != "" {
				acc.CooldownUntil = 0
				acc.CooldownReason = ""
				acc.Tripped = false
				acc.TrippedReason = ""
				acc.LastError = ""
				cleared++
			}
		}
		err := m.saveAccountsLocked()
		m.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":           true,
			"action":       act,
			"clearedCount": cleared,
			"snapshot":     m.StatusSnapshot(),
		}, nil

	case "clear_cooldown":
		if cleanID == "" {
			return nil, errors.New("accountId is required for clear_cooldown")
		}
		if err := m.ClearCooldown(cleanID); err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":        true,
			"action":    act,
			"accountId": cleanID,
			"snapshot":  m.StatusSnapshot(),
		}, nil

	case "set_active":
		if cleanID == "" {
			return nil, errors.New("accountId is required for set_active")
		}
		m.mu.Lock()
		acc, ok := m.accounts[cleanID]
		if !ok {
			m.mu.Unlock()
			return nil, fmt.Errorf("account %q not found", cleanID)
		}
		if acc.ImplicitDefault {
			m.promoteImplicitDefaultLocked()
		}
		acc.Enabled = true
		acc.SchedState = SchedStateActive
		acc.CooldownUntil = 0
		acc.CooldownReason = ""
		norm := m.routing.Normalized()
		prevActive := norm.ActiveAccountID
		norm.ActiveAccountID = cleanID
		if req.SwitchStrategy {
			norm.Strategy = PiRouteStrategyManualActive
		}
		m.routing = norm
		err := m.saveAccountsLocked()
		m.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":                true,
			"action":            act,
			"accountId":         cleanID,
			"previousAccountId": prevActive,
			"activeAccountId":   cleanID,
			"strategy":          norm.Strategy,
			"snapshot":          m.StatusSnapshot(),
		}, nil

	case "rotate_next", "drain_and_rotate":
		now := time.Now().Unix()
		m.mu.Lock()
		if len(m.order) == 0 {
			m.mu.Unlock()
			return nil, errors.New("no pi-ultra accounts configured")
		}
		norm := m.routing.Normalized()
		prevActive := norm.ActiveAccountID
		if cleanID != "" {
			prevActive = cleanID
		}
		if prevActive == "" {
			prevActive = m.order[0]
		}
		startIdx := -1
		for i, oid := range m.order {
			if oid == prevActive {
				startIdx = i
				break
			}
		}
		n := len(m.order)
		pickCandidate := func(allowCooling, allowStandby bool) *PiUltraAccount {
			for step := 1; step <= n; step++ {
				candIdx := (startIdx + step + n) % n
				a := m.accounts[m.order[candIdx]]
				if a == nil {
					continue
				}
				if a.ID == prevActive && n > 1 {
					continue
				}
				if !a.Enabled || a.EffectiveSchedState() != SchedStateActive {
					continue
				}
				if a.Tripped || a.AuthStatus == "not_ready" || a.AuthStatus == "invalid" {
					continue
				}
				if !allowStandby && a.IsStandby() {
					continue
				}
				if !allowCooling && a.CooldownUntil > now {
					continue
				}
				return a
			}
			return nil
		}
		nextAcc := pickCandidate(false, false)
		if nextAcc == nil {
			nextAcc = pickCandidate(false, true)
		}
		if nextAcc == nil {
			nextAcc = pickCandidate(true, false)
		}
		if nextAcc == nil {
			nextAcc = pickCandidate(true, true)
		}
		if nextAcc == nil {
			m.mu.Unlock()
			return nil, errors.New("no healthy ready pi-ultra account available to rotate to")
		}
		m.promoteImplicitDefaultLocked()
		drainedPrev := ""
		if act == "drain_and_rotate" && prevActive != "" && prevActive != nextAcc.ID {
			if prevAcc := m.accounts[prevActive]; prevAcc != nil && prevAcc.Enabled {
				prevAcc.SchedState = SchedStateDraining
				drainedPrev = prevActive
			}
		}
		nextAcc.CooldownUntil = 0
		nextAcc.CooldownReason = ""
		norm.ActiveAccountID = nextAcc.ID
		if req.SwitchStrategy || act == "drain_and_rotate" {
			norm.Strategy = PiRouteStrategyManualActive
		}
		m.routing = norm
		nextID := nextAcc.ID
		activeStrategy := norm.Strategy
		err := m.saveAccountsLocked()
		m.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":                true,
			"action":            act,
			"previousAccountId": prevActive,
			"drainedAccountId":  drainedPrev,
			"activeAccountId":   nextID,
			"strategy":          activeStrategy,
			"snapshot":          m.StatusSnapshot(),
		}, nil

	case "drain":
		if cleanID == "" {
			return nil, errors.New("accountId is required for drain")
		}
		m.mu.Lock()
		acc, ok := m.accounts[cleanID]
		if !ok {
			m.mu.Unlock()
			return nil, fmt.Errorf("account %q not found", cleanID)
		}
		if acc.ImplicitDefault {
			m.promoteImplicitDefaultLocked()
		}
		acc.Enabled = true
		acc.SchedState = SchedStateDraining
		err := m.saveAccountsLocked()
		m.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":         true,
			"action":     act,
			"accountId":  cleanID,
			"schedState": SchedStateDraining,
			"snapshot":   m.StatusSnapshot(),
		}, nil

	case "enable":
		if cleanID == "" {
			return nil, errors.New("accountId is required for enable")
		}
		m.mu.Lock()
		acc, ok := m.accounts[cleanID]
		if !ok {
			m.mu.Unlock()
			return nil, fmt.Errorf("account %q not found", cleanID)
		}
		if acc.ImplicitDefault {
			m.promoteImplicitDefaultLocked()
		}
		acc.Enabled = true
		acc.SchedState = SchedStateActive
		acc.CooldownUntil = 0
		acc.CooldownReason = ""
		err := m.saveAccountsLocked()
		m.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"ok":         true,
			"action":     act,
			"accountId":  cleanID,
			"schedState": SchedStateActive,
			"snapshot":   m.StatusSnapshot(),
		}, nil

	case "disable":
		if cleanID == "" {
			return nil, errors.New("accountId is required for disable")
		}
		m.mu.Lock()
		acc, ok := m.accounts[cleanID]
		if !ok {
			m.mu.Unlock()
			return nil, fmt.Errorf("account %q not found", cleanID)
		}
		if acc.ImplicitDefault {
			m.promoteImplicitDefaultLocked()
		}
		acc.Enabled = false
		acc.SchedState = SchedStateDisabled
		m.advanceActiveOnDisableLocked(cleanID)
		m.clearStickyForAccountLocked(cleanID)
		m.swrrState = make(map[string]*swrrEntry)
		nextActive := m.routing.ActiveAccountID
		pool := m.pool
		err := m.saveAccountsLocked()
		m.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if pool != nil {
			pool.StopAccountWorkers(cleanID)
		}
		return map[string]any{
			"ok":              true,
			"action":          act,
			"accountId":       cleanID,
			"schedState":      SchedStateDisabled,
			"activeAccountId": nextActive,
			"snapshot":        m.StatusSnapshot(),
		}, nil

	case "sync_quota":
		if cleanID != "" && cleanID != "*" {
			snap, err := m.RefreshAccountQuotaCtx(ctx, cleanID, true)
			out := map[string]any{
				"ok":        err == nil,
				"action":    act,
				"accountId": cleanID,
				"quota":     snap,
				"snapshot":  m.StatusSnapshot(),
			}
			if err != nil {
				out["error"] = err.Error()
			}
			return out, nil
		}
		results := m.RefreshAllQuotasCtx(ctx, true)
		return map[string]any{
			"ok":       true,
			"action":   act,
			"results":  results,
			"snapshot": m.StatusSnapshot(),
		}, nil

	default:
		return nil, fmt.Errorf("unknown action %q", req.Action)
	}
}

// PiUltraProbeRequest selects either a stored account or ad-hoc proxy config to probe exit IP.
type PiUltraProbeRequest struct {
	AccountID   string `json:"accountId"`
	ProxyPreset string `json:"proxyPreset"`
	Proxy       string `json:"proxy"`
	CustomProxy string `json:"customProxy"`
}

func maskExitIP(rawIP string) string {
	s := strings.TrimSpace(rawIP)
	if s == "" {
		return ""
	}
	parts := strings.Split(s, ".")
	if len(parts) == 4 {
		return parts[0] + "." + parts[1] + ".x.x"
	}
	if strings.Contains(s, ":") {
		return "IPv6"
	}
	return s
}

func redactProbeError(errMsg string, secrets ...string) string {
	out := errMsg
	for _, sec := range secrets {
		if sec == "" {
			continue
		}
		if strings.Contains(sec, "://") {
			out = redactAccountErrorString(out, sec)
		} else {
			out = strings.ReplaceAll(out, sec, "[REDACTED]")
		}
	}
	return redactAccountErrorString(out, "")
}

// ProbeExitIP tests exit IP + Google reachability through the resolved fail-closed proxy.
// Never exposes raw proxy credentials or secrets in either success or error responses.
func (m *PiUltraManager) ProbeExitIP(parentCtx context.Context, req PiUltraProbeRequest) (*PiUltraProbeResult, string, int) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	cleanID := sanitizePiAccountID(req.AccountID)
	rawProxy := strings.TrimSpace(req.Proxy)
	if rawProxy == "" {
		rawProxy = strings.TrimSpace(req.CustomProxy)
	}
	rawPreset := strings.ToLower(strings.TrimSpace(req.ProxyPreset))
	isAdHoc := rawProxy != "" || rawPreset != ""
	now := time.Now().Unix()

	var effProxy, effPreset, probeID string
	var accExists bool
	var storedProxy string
	if cleanID != "" {
		m.mu.RLock()
		acc, ok := m.accounts[cleanID]
		if ok && acc != nil {
			accExists = true
			storedProxy = acc.Proxy
			if !isAdHoc {
				effProxy = acc.Proxy
				effPreset = acc.ProxyPreset
			}
		}
		m.mu.RUnlock()
		if !accExists && !isAdHoc {
			return &PiUltraProbeResult{
				OK:        false,
				CheckedAt: now,
				Error:     fmt.Sprintf("account %q not found", cleanID),
			}, cleanID, http.StatusBadRequest
		}
		probeID = cleanID
	} else {
		probeID = "probe"
	}
	if isAdHoc {
		effPreset = rawPreset
		effProxy = rawProxy
		if effProxy == "-" {
			effProxy = ""
		} else if effPreset == "custom" && effProxy == "" && storedProxy != "" {
			effProxy = storedProxy
		}
	}

	if err := validateProxyPreset(effPreset); err != nil {
		return &PiUltraProbeResult{
			OK:          false,
			ProxyMasked: maskProxyURL(effProxy),
			CheckedAt:   now,
			Error:       redactProbeError(err.Error(), effProxy, rawProxy),
		}, cleanID, http.StatusBadRequest
	}

	resolvedProxy, proxyErr := resolvePiProxyChecked(probeID, effProxy, effPreset)
	if proxyErr != nil {
		return &PiUltraProbeResult{
			OK:          false,
			ProxyMasked: maskProxyURL(effProxy),
			CheckedAt:   now,
			Error:       redactProbeError(proxyErr.Error(), effProxy, rawProxy, storedProxy),
		}, cleanID, http.StatusBadRequest
	}

	proxyMasked := maskProxyURL(resolvedProxy)
	tr := &http.Transport{
		Proxy: nil,
	}
	defer tr.CloseIdleConnections()
	if resolvedProxy != "" {
		u, err := url.Parse(resolvedProxy)
		if err != nil {
			return &PiUltraProbeResult{
				OK:          false,
				ProxyMasked: proxyMasked,
				CheckedAt:   now,
				Error:       redactProbeError(err.Error(), resolvedProxy, effProxy, rawProxy),
			}, cleanID, http.StatusBadRequest
		}
		tr.Proxy = http.ProxyURL(u)
	}
	cli := &http.Client{Transport: tr, Timeout: 12 * time.Second}

	res := PiUltraProbeResult{
		ProxyMasked: proxyMasked,
		CheckedAt:   now,
	}

	t0 := time.Now()
	var ipErr error
	ipGot := false
	reqIP, err := http.NewRequestWithContext(parentCtx, http.MethodGet, piUltraProbeIPURL, nil)
	if err == nil {
		resp, doErr := cli.Do(reqIP)
		if doErr != nil {
			ipErr = doErr
		} else {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				var d map[string]any
				if json.Unmarshal(body, &d) == nil {
					rawIP, _ := d["ip"].(string)
					res.IP = maskExitIP(rawIP)
					res.Country, _ = d["country"].(string)
					res.Region, _ = d["region"].(string)
					res.City, _ = d["city"].(string)
					res.Org, _ = d["org"].(string)
					ipGot = res.IP != "" || res.Country != "" || res.City != ""
				} else {
					ipErr = errors.New("invalid JSON response from exit IP probe endpoint")
				}
			} else {
				ipErr = fmt.Errorf("exit IP probe returned HTTP %d", resp.StatusCode)
			}
		}
	} else {
		ipErr = err
	}

	var googleErr error
	googleOK := true
	if piUltraProbeGoogleURL != "" {
		googleOK = false
		reqG, gErr := http.NewRequestWithContext(parentCtx, http.MethodHead, piUltraProbeGoogleURL, nil)
		if gErr == nil {
			respG, doGErr := cli.Do(reqG)
			if doGErr != nil {
				googleErr = doGErr
			} else {
				_, _ = io.Copy(io.Discard, io.LimitReader(respG.Body, 4096))
				_ = respG.Body.Close()
				if respG.StatusCode >= 200 && respG.StatusCode < 400 {
					googleOK = true
				} else {
					googleErr = fmt.Errorf("Google reachability probe returned HTTP %d", respG.StatusCode)
				}
			}
		} else {
			googleErr = gErr
		}
	}

	res.LatencyMs = int(time.Since(t0).Milliseconds())
	if googleOK && (ipGot || ipErr != nil) {
		// If ipinfo was rate-limited (e.g. HTTP 429) while Google 204 succeeded via proxy, mark probe ok.
		if ipGot {
			if isPiBlockedGoogleRegion(res.Country) {
				res.OK = false
				res.Error = fmt.Sprintf("出口地区 %s 不在 Google Gemini API 支持范围内, 请更换非香港/受限地区代理", strings.ToUpper(strings.TrimSpace(res.Country)))
			} else {
				res.OK = true
			}
		} else if ipErr != nil && strings.Contains(ipErr.Error(), "HTTP 429") {
			res.OK = true
			res.IP = "未知"
		} else {
			res.OK = false
			res.Error = redactProbeError(ipErr.Error(), resolvedProxy, effProxy, rawProxy, storedProxy)
		}
	} else {
		res.OK = false
		if googleErr != nil {
			res.Error = redactProbeError(googleErr.Error(), resolvedProxy, effProxy, rawProxy, storedProxy)
		} else if ipErr != nil {
			res.Error = redactProbeError(ipErr.Error(), resolvedProxy, effProxy, rawProxy, storedProxy)
		} else {
			res.Error = "exit IP probe failed"
		}
	}

	if cleanID != "" && accExists && !isAdHoc {
		cp := res
		m.mu.Lock()
		if cur, ok := m.accounts[cleanID]; ok && cur != nil {
			cur.LastProbe = &cp
			if cur.ImplicitDefault && cur.AuthStatus == "ready" {
				m.promoteImplicitDefaultLocked()
			}
			_ = m.saveAccountsLocked()
		}
		m.mu.Unlock()
	}

	return &res, cleanID, http.StatusOK
}

// ClearCooldown clears cooldown & tripped state for a pi-ultra account.
func (m *PiUltraManager) ClearCooldown(id string) error {
	cleanID := sanitizePiAccountID(id)
	m.mu.Lock()
	defer m.mu.Unlock()
	acc, ok := m.accounts[cleanID]
	if !ok {
		return errors.New("account not found")
	}
	acc.CooldownUntil = 0
	acc.CooldownReason = ""
	acc.Tripped = false
	acc.TrippedReason = ""
	acc.LastError = ""
	return m.saveAccountsLocked()
}

// CheckAllAccountsAuth checks auth status for all configured pi-ultra accounts.
func (m *PiUltraManager) CheckAllAccountsAuth() {
	m.checkAllAccountsAuthCtx(context.Background(), false)
}

func (m *PiUltraManager) checkAllAccountsAuthCtx(ctx context.Context, forceIdentity bool) {
	_ = m.checkAllAccountsAuthResultsCtx(ctx, forceIdentity)
}

func (m *PiUltraManager) checkAllAccountsAuthResultsCtx(ctx context.Context, forceIdentity bool) map[string]string {
	m.mu.RLock()
	ids := append([]string(nil), m.order...)
	m.mu.RUnlock()
	results := make(map[string]string, len(ids))
	if len(ids) == 0 {
		return results
	}
	var resMu sync.Mutex
	sem := make(chan struct{}, 4)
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
			st, _ := m.checkAccountAuthWithOptsCtx(ctx, accID, true, forceIdentity)
			resMu.Lock()
			results[accID] = st
			resMu.Unlock()
		}(id)
	}
	wg.Wait()
	invalidateAPIDashboardCache()
	return results
}

type piAuthCheckOutput struct {
	Status   string `json:"status"`
	Provider string `json:"provider"`
	AuthType string `json:"authType"`
	Reason   string `json:"reason"`
}

// CheckAccountAuth runs official `pi [--agent-dir <dir>] auth check --provider google-ai-ultra --json`.
// Never reads auth.json directly.
func (m *PiUltraManager) CheckAccountAuth(id string) (string, error) {
	return m.checkAccountAuthWithOptsCtx(context.Background(), id, true, true)
}

func (m *PiUltraManager) checkAccountAuthCtx(parentCtx context.Context, id string) (string, error) {
	return m.checkAccountAuthWithOptsCtx(parentCtx, id, true, false)
}

func (m *PiUltraManager) checkAccountAuthWithOptsCtx(parentCtx context.Context, id string, backfillIdentity, forceIdentity bool) (string, error) {
	m.mu.RLock()
	if !m.initialized || m.piBinPath == "" {
		m.mu.RUnlock()
		return "unknown", errors.New("pi binary not initialized")
	}
	acc, ok := m.accounts[id]
	if !ok {
		m.mu.RUnlock()
		return "unknown", errors.New("account not found")
	}
	piBin := m.piBinPath
	agentDir := m.effectiveAgentDirLocked(acc)
	accCopy := *acc
	m.mu.RUnlock()

	proxyURL, proxyErr := m.resolveAccountProxyChecked(&accCopy)
	if proxyErr != nil {
		return "invalid", fmt.Errorf("proxy resolution failed (fail-closed): %s", redactProbeError(proxyErr.Error(), accCopy.Proxy, proxyURL))
	}

	args := make([]string, 0, 8)
	if agentDir != "" {
		args = append(args, "--agent-dir", agentDir)
	}
	args = append(args, "auth", "check", "--provider", PiUltraProviderID, "--json", "--no-refresh")

	ctx, cancel := context.WithTimeout(parentCtx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, piBin, args...)
	cmd.Stdin = nil
	cmd.Env = m.buildPiSubprocessEnv(&accCopy, proxyURL, nil)
	out, runErr := cmd.CombinedOutput()

	status := "not_ready"
	lastErr := ""
	var parsed piAuthCheckOutput
	trimmed := strings.TrimSpace(string(out))
	// Find JSON line in output.
	for _, line := range strings.Split(trimmed, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "{") && json.Unmarshal([]byte(line), &parsed) == nil && parsed.Status != "" {
			status = parsed.Status
			if parsed.Reason != "" && status != "ready" {
				if !(status == "not_ready" && strings.EqualFold(strings.TrimSpace(parsed.Reason), "credentials_not_configured")) {
					lastErr = parsed.Reason
				}
			}
			break
		}
	}
	if parsed.Status == "" && runErr != nil {
		status = "invalid"
		lastErr = redactAccountErrorString(trimmed, proxyURL)
	}

	now := time.Now().Unix()
	needIdentityFetch := false
	prevEmail := ""
	m.mu.Lock()
	if cur, ok := m.accounts[id]; ok {
		cur.AuthStatus = status
		cur.LastAuthCheckAt = now
		if status == "ready" {
			cur.LastError = ""
			if cur.LastLoginAt == 0 {
				cur.LastLoginAt = now
			}
			if backfillIdentity && (forceIdentity || cur.Email == "") {
				needIdentityFetch = true
				prevEmail = cur.Email
			}
			// Promote ready implicitDefault so already-logged-in `default` persists across restarts!
			if cur.ImplicitDefault {
				m.promoteImplicitDefaultLocked()
			}
		} else if status == "not_ready" {
			cur.Email = ""
			cur.AccountName = ""
			if lastErr == "" {
				cur.LastError = ""
			} else {
				cur.LastError = lastErr
			}
		} else if lastErr != "" {
			cur.LastError = lastErr
		}
		_ = m.saveAccountsLocked()
	}
	m.mu.Unlock()
	if needIdentityFetch && getPiUltraUserInfoURL() != "" {
		_, _, _ = m.RefreshAccountIdentityCtx(parentCtx, id, forceIdentity, prevEmail)
	}
	return status, nil
}

var piGoogleOAuthURLRe = regexp.MustCompile(`https://accounts\.google\.com/o/oauth2/v2/auth\S+`)

// StartOAuth launches official `pi [--agent-dir <dir>] auth login google-ai-ultra --no-browser`
// and captures the Google OAuth consent URL for browser sign-in from the Dashboard.
func (m *PiUltraManager) StartOAuth(id string) (string, error) {
	cleanID := sanitizePiAccountID(id)
	m.mu.RLock()
	if !m.initialized || m.piBinPath == "" {
		m.mu.RUnlock()
		return "", errors.New("pi binary not available")
	}
	acc, ok := m.accounts[cleanID]
	if !ok {
		m.mu.RUnlock()
		return "", errors.New("account not found")
	}
	piBin := m.piBinPath
	agentDir := m.effectiveAgentDirLocked(acc)
	accCopy := *acc
	m.mu.RUnlock()

	proxyURL, proxyErr := m.resolveAccountProxyChecked(&accCopy)
	if proxyErr != nil {
		return "", fmt.Errorf("proxy resolution failed (fail-closed): %s", redactProbeError(proxyErr.Error(), accCopy.Proxy, proxyURL))
	}
	if agentDir != "" {
		_ = os.MkdirAll(agentDir, 0700)
	}

	// Abort any stale pending OAuth login for the same account.
	m.oauthMu.Lock()
	if prev, ok := m.oauthSess[cleanID]; ok {
		if prev.cancel != nil {
			prev.cancel()
		}
		if prev.ptyMaster != nil {
			_ = prev.ptyMaster.Close()
		}
		delete(m.oauthSess, cleanID)
	}
	m.oauthMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	args := make([]string, 0, 8)
	if agentDir != "" {
		args = append(args, "--agent-dir", agentDir)
	}
	args = append(args, "auth", "login", PiUltraProviderID, "--no-browser")
	cmd := exec.CommandContext(ctx, piBin, args...)
	cmd.Env = m.buildPiSubprocessEnv(&accCopy, proxyURL, map[string]string{
		"BROWSER":  "false",
		"NO_COLOR": "1",
	})

	sess := &piUltraOAuthSession{
		accountID: cleanID,
		cmd:       cmd,
		doneCh:    make(chan struct{}),
		startedAt: time.Now(),
		cancel:    cancel,
		proxyRaw:  proxyURL,
	}

	var reader io.Reader
	if master, slave, ptyErr := openLinuxPTY(); ptyErr == nil {
		sess.ptyMaster = master
		cmd.Stdin = slave
		cmd.Stdout = slave
		cmd.Stderr = slave
		if err := cmd.Start(); err != nil {
			_ = slave.Close()
			_ = master.Close()
			cancel()
			return "", fmt.Errorf("start pi auth login: %w", err)
		}
		_ = slave.Close()
		reader = master
	} else {
		stdinPipe, err := cmd.StdinPipe()
		if err != nil {
			cancel()
			return "", err
		}
		stdoutPipe, err := cmd.StdoutPipe()
		if err != nil {
			cancel()
			return "", err
		}
		cmd.Stderr = cmd.Stdout
		sess.stdinPipe = stdinPipe
		if err := cmd.Start(); err != nil {
			cancel()
			return "", fmt.Errorf("start pi auth login: %w", err)
		}
		reader = stdoutPipe
	}

	urlCh := make(chan string, 1)
	go func() {
		defer close(sess.doneCh)
		br := bufio.NewReader(reader)
		buf := make([]byte, 4096)
		for {
			n, rerr := br.Read(buf)
			if n > 0 {
				chunk := string(buf[:n])
				sess.outMu.Lock()
				sess.outBuf.WriteString(chunk)
				all := sess.outBuf.String()
				sess.outMu.Unlock()
				if u := piGoogleOAuthURLRe.FindString(all); u != "" {
					u = strings.TrimRight(u, ".,;)\r\n\x1b")
					select {
					case urlCh <- u:
					default:
					}
				}
			}
			if rerr != nil {
				break
			}
		}
		sess.exitErr = cmd.Wait()
	}()

	select {
	case authURL := <-urlCh:
		sess.authURL = authURL
		m.oauthMu.Lock()
		m.oauthSess[cleanID] = sess
		m.oauthMu.Unlock()
		return authURL, nil
	case <-sess.doneCh:
		cancel()
		sess.outMu.Lock()
		rawOut := sess.outBuf.String()
		sess.outMu.Unlock()
		return "", fmt.Errorf("pi auth login exited before emitting URL: %s", redactAccountErrorString(strings.TrimSpace(rawOut), proxyURL))
	case <-time.After(25 * time.Second):
		cancel()
		if sess.ptyMaster != nil {
			_ = sess.ptyMaster.Close()
		}
		return "", errors.New("timed out waiting for pi auth login URL")
	}
}

// SubmitOAuth sends the pasted callback URL/code to the running `pi auth login` process and verifies auth.
func (m *PiUltraManager) SubmitOAuth(id, callbackInput string) error {
	cleanID := sanitizePiAccountID(id)
	code := strings.TrimSpace(callbackInput)
	if code == "" {
		return errors.New("empty callback URL or authorization code")
	}
	if strings.ContainsAny(code, "\r\n") {
		return errors.New("callback input must be a single line")
	}

	m.oauthMu.Lock()
	sess, ok := m.oauthSess[cleanID]
	if ok && sess != nil {
		// Atomically claim this session so concurrent submits or new starts cannot race.
		delete(m.oauthSess, cleanID)
	}
	m.oauthMu.Unlock()
	if !ok || sess == nil {
		return errors.New("no active OAuth login session for this account; start step 1 first")
	}

	line := code + "\n"
	var werr error
	if sess.ptyMaster != nil {
		_, werr = io.WriteString(sess.ptyMaster, line)
	} else if sess.stdinPipe != nil {
		_, werr = io.WriteString(sess.stdinPipe, line)
	} else {
		werr = errors.New("oauth input stream unavailable")
	}
	if werr != nil {
		sess.cancel()
		if sess.ptyMaster != nil {
			_ = sess.ptyMaster.Close()
		}
		return fmt.Errorf("write callback to pi: %w", werr)
	}

	select {
	case <-sess.doneCh:
	case <-time.After(30 * time.Second):
		sess.cancel()
		if sess.ptyMaster != nil {
			_ = sess.ptyMaster.Close()
		}
		return errors.New("timed out waiting for pi to finish sign-in")
	}

	if sess.ptyMaster != nil {
		_ = sess.ptyMaster.Close()
	}
	sess.cancel()

	if sess.exitErr != nil {
		sess.outMu.Lock()
		rawOut := sess.outBuf.String()
		sess.outMu.Unlock()
		// Strip any echoed authorization input before summarizing/redacting errors.
		sanitized := strings.ReplaceAll(rawOut, code, "[REDACTED_CODE]")
		return fmt.Errorf("pi auth login failed: %s", redactAccountErrorString(summarizeOAuthFailureOutput(sanitized), sess.proxyRaw))
	}

	status, err := m.checkAccountAuthWithOptsCtx(context.Background(), cleanID, false, false)
	if err != nil {
		return err
	}
	if status != "ready" {
		return fmt.Errorf("sign-in completed but pi auth check reported status=%s", status)
	}
	now := time.Now().Unix()
	prevEmail := ""
	m.mu.Lock()
	if acc, ok := m.accounts[cleanID]; ok {
		if acc.ImplicitDefault {
			m.promoteImplicitDefaultLocked()
		}
		prevEmail = acc.Email
		if prevEmail == "" && sanitizePiAccountEmail(acc.Label) != "" {
			prevEmail = acc.Label
		}
		if sanitizePiAccountEmail(acc.Label) != "" {
			acc.Label = cleanID
		}
		// Clear stale identity immediately before querying UserInfo so an in-place account swap
		// never displays the previous Google account if UserInfo transiently fails.
		acc.Email = ""
		acc.AccountName = ""
		acc.LastLoginAt = now
		acc.CooldownUntil = 0
		acc.CooldownReason = ""
		acc.Tripped = false
		acc.TrippedReason = ""
		acc.LastError = ""
		acc.LastQuota = nil
		acc.RequestCount = 0
		acc.InputTokens = 0
		acc.OutputTokens = 0
		acc.CacheReadTokens = 0
		acc.ReasoningTokens = 0
		_ = m.saveAccountsLocked()
	}
	pool := m.pool
	m.mu.Unlock()
	if pool != nil {
		// Recycle workers so newly refreshed credentials take effect immediately.
		pool.StopAccountWorkers(cleanID)
	}
	// Best-effort Google OIDC UserInfo lookup to auto-populate email/accountName (and generic/swapped label).
	if getPiUltraUserInfoURL() != "" {
		_, _, _ = m.RefreshAccountIdentityCtx(context.Background(), cleanID, true, prevEmail)
	}
	return nil
}

// IsAccountResumable reports whether accountID is still enabled (active or draining), un-tripped,
// authenticated, not cooling down, and not known to have exhausted its monthly allowance.
func (m *PiUltraManager) IsAccountResumable(accountID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	acc, ok := m.accounts[accountID]
	if !ok || acc == nil {
		return false
	}
	nowTime := time.Now()
	if !acc.Enabled || acc.EffectiveSchedState() == SchedStateDisabled || acc.Tripped || acc.AuthStatus == "invalid" {
		return false
	}
	if acc.CooldownUntil > nowTime.Unix() {
		return false
	}
	if piQuotaIsExhausted(acc.LastQuota, nowTime) {
		return false
	}
	return true
}

// AcquireInflight tracks an in-flight turn on an already-bound account (e.g., resumed parked tool call).
func (m *PiUltraManager) AcquireInflight(accountID string) func() {
	m.mu.Lock()
	m.inflight[accountID]++
	m.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			m.mu.Lock()
			m.inflight[accountID] = maxInt(m.inflight[accountID]-1, 0)
			m.mu.Unlock()
		})
	}
}

// PiUltraAcquireOptions controls multi-account scheduling for one pi-ultra/* request.
type PiUltraAcquireOptions struct {
	PreferredID           string
	ModelID               string
	CallerScope           string
	SessionKey            string
	ExcludeIDs            map[string]bool
	HasEstablishedHistory bool
}

func pickPiSmoothWeighted(state map[string]*swrrEntry, candidates []*PiUltraAccount) *PiUltraAccount {
	if len(candidates) == 1 {
		if st := state[candidates[0].ID]; st != nil {
			st.currentWeight = 0
		}
		return candidates[0]
	}
	totalWeight := 0
	for _, acc := range candidates {
		totalWeight += acc.EffectiveWeight()
	}
	if totalWeight <= 0 {
		totalWeight = len(candidates)
	}
	bestIdx := 0
	var bestEntry *swrrEntry
	bestVal := math.MinInt
	for i, acc := range candidates {
		w := acc.EffectiveWeight()
		st := state[acc.ID]
		if st == nil {
			st = &swrrEntry{}
			state[acc.ID] = st
		} else {
			if st.currentWeight > totalWeight {
				st.currentWeight = totalWeight
			} else if st.currentWeight < -totalWeight {
				st.currentWeight = -totalWeight
			}
		}
		st.currentWeight += w
		if i == 0 || st.currentWeight > bestVal {
			bestVal = st.currentWeight
			bestIdx = i
			bestEntry = st
		}
	}
	if bestEntry != nil {
		bestEntry.currentWeight -= totalWeight
	}
	return candidates[bestIdx]
}

// AcquireAccount selects an available ready pi-ultra account (convenience wrapper).
func (m *PiUltraManager) AcquireAccount(preferredID string) (*PiUltraAccount, string, func(), error) {
	return m.AcquireAccountForRequest(PiUltraAcquireOptions{PreferredID: preferredID})
}

// AcquireAccountForRequest selects a pi-ultra account honoring sticky session affinity,
// schedState (active/draining/disabled), role tiering (primary before standby), maxConcurrency,
// allowedModels, and pool routing strategy (round-robin, least-loaded, priority-weighted, manual-active).
func (m *PiUltraManager) AcquireAccountForRequest(opts PiUltraAcquireOptions) (*PiUltraAccount, string, func(), error) {
	m.mu.Lock()
	if !m.initialized || m.piBinPath == "" {
		m.mu.Unlock()
		return nil, "", nil, errors.New("pi-ultra lane is unavailable: official pi CLI is not installed")
	}
	nowTime := time.Now()
	now := nowTime.Unix()
	normRouting := m.routing.Normalized()
	pref := sanitizePiAccountID(opts.PreferredID)
	modelID := strings.TrimSpace(opts.ModelID)
	if sel, ok := ResolvePiUltraModel(modelID); ok {
		modelID = sel.Spec.ID
	}

	isEligible := func(acc *PiUltraAccount, allowDraining bool) bool {
		if acc == nil || opts.ExcludeIDs[acc.ID] {
			return false
		}
		if !acc.Enabled {
			return false
		}
		st := acc.EffectiveSchedState()
		if st == SchedStateDisabled {
			return false
		}
		if st == SchedStateDraining && !allowDraining {
			return false
		}
		if acc.Tripped || acc.CooldownUntil > now {
			return false
		}
		if piQuotaIsExhausted(acc.LastQuota, nowTime) {
			return false
		}
		if acc.AuthStatus == "not_ready" || acc.AuthStatus == "invalid" {
			return false
		}
		if !acc.AllowsModel(modelID) {
			return false
		}
		if maxC := acc.EffectiveMaxConcurrency(); maxC > 0 && m.inflight[acc.ID] >= maxC {
			return false
		}
		return true
	}

	var chosen *PiUltraAccount
	wroteStickyKey := ""

	if pref != "" {
		acc, ok := m.accounts[pref]
		if !ok {
			m.mu.Unlock()
			return nil, "", nil, fmt.Errorf("pi-ultra account %q not found", pref)
		}
		st := acc.EffectiveSchedState()
		if !acc.Enabled || st == SchedStateDisabled {
			m.mu.Unlock()
			return nil, "", nil, fmt.Errorf("pi-ultra account %q is disabled", pref)
		}
		if st == SchedStateDraining {
			m.mu.Unlock()
			return nil, "", nil, fmt.Errorf("pi-ultra account %q is draining", pref)
		}
		if acc.Tripped {
			m.mu.Unlock()
			return nil, "", nil, fmt.Errorf("pi-ultra account %q is halted: %s", pref, acc.TrippedReason)
		}
		if acc.CooldownUntil > now {
			m.mu.Unlock()
			return nil, "", nil, fmt.Errorf("%w: pi-ultra account %q (%ds remaining): %s", errPiAccountCooldown, pref, acc.CooldownUntil-now, acc.CooldownReason)
		}
		if acc.AuthStatus == "not_ready" || acc.AuthStatus == "invalid" {
			m.mu.Unlock()
			return nil, "", nil, fmt.Errorf("pi-ultra account %q is not authenticated (status=%s)", pref, acc.AuthStatus)
		}
		if !acc.AllowsModel(modelID) {
			m.mu.Unlock()
			return nil, "", nil, fmt.Errorf("pi-ultra account %q does not allow model %q", pref, modelID)
		}
		if maxC := acc.EffectiveMaxConcurrency(); maxC > 0 && m.inflight[acc.ID] >= maxC {
			m.mu.Unlock()
			return nil, "", nil, fmt.Errorf("%w: pi-ultra account %q (%d/%d)", errPiMaxConcurrency, pref, m.inflight[acc.ID], maxC)
		}
		chosen = acc
	} else {
		// 1. Check sticky session affinity (allows draining accounts to finish ongoing sessions & keep KV cache!).
		stickyKey := ""
		if normRouting.StickySessionEnabled() && opts.SessionKey != "" {
			stickyKey = opts.CallerScope + "\x00" + opts.SessionKey
		}
		sessionAvoidKey := ""
		if opts.SessionKey != "" {
			sessionAvoidKey = opts.CallerScope + "\x00" + opts.SessionKey
		}
		malformedAvoidID := ""
		if sessionAvoidKey != "" {
			m.stickyMu.Lock()
			malformedAvoidID = m.sessionMalformedAvoidAccountLocked(sessionAvoidKey, nowTime)
			if stickyKey != "" && len(opts.ExcludeIDs) == 0 {
				if m.stickyLRU == nil {
					m.stickyLRU = newStickySessionLRU()
				}
				node, hit := m.stickyLRU.getFresh(stickyKey, nowTime, piUltraStickyTTL)
				if hit {
					stickyAcc := m.accounts[node.accountID]
					if malformedAvoidID != "" && node.accountID == malformedAvoidID {
						m.stickyLRU.deleteKey(stickyKey)
					} else if isEligible(stickyAcc, true) {
						m.stickyLRU.touch(stickyKey, nowTime)
						chosen = stickyAcc
					} else if opts.HasEstablishedHistory && stickyAcc != nil &&
						stickyAcc.Enabled && stickyAcc.EffectiveSchedState() != SchedStateDisabled &&
						!stickyAcc.Tripped && stickyAcc.AuthStatus != "not_ready" && stickyAcc.AuthStatus != "invalid" &&
						!piQuotaIsExhausted(stickyAcc.LastQuota, nowTime) && stickyAcc.AllowsModel(modelID) &&
						(stickyAcc.EffectiveMaxConcurrency() <= 0 || m.inflight[stickyAcc.ID] < stickyAcc.EffectiveMaxConcurrency()) &&
						stickyAcc.CooldownUntil > now && stickyAcc.CooldownReason == "upstream_overloaded_503" {
						// Keep established multi-turn sessions pinned to their original account across
						// transient global 503 high-demand spikes instead of replaying full history onto
						// a different Google account & exit IP.
						m.stickyLRU.touch(stickyKey, nowTime)
						chosen = stickyAcc
					} else {
						// Only remove sticky binding on hard account unavailability; preserve sticky
						// across transient maxConcurrency or 30s upstream_overloaded_503 spikes.
						hardUnavailable := stickyAcc == nil || !stickyAcc.Enabled ||
							stickyAcc.EffectiveSchedState() == SchedStateDisabled ||
							stickyAcc.Tripped || stickyAcc.AuthStatus == "not_ready" || stickyAcc.AuthStatus == "invalid" ||
							piQuotaIsExhausted(stickyAcc.LastQuota, nowTime) || !stickyAcc.AllowsModel(modelID) ||
							(stickyAcc.CooldownUntil > now && stickyAcc.CooldownReason != "upstream_overloaded_503")
						if hardUnavailable {
							m.stickyLRU.deleteKey(stickyKey)
						}
					}
				}
			}
			m.stickyMu.Unlock()
		}

		// 2. General pool selection across m.order.
		if chosen == nil {
			// Enforce strict no-failover in manual-active mode when activeAccountId is cooling & failoverOn429=false.
			if normRouting.Strategy == PiRouteStrategyManualActive && normRouting.ActiveAccountID != "" && !normRouting.FailoverOn429Enabled() {
				if actAcc := m.accounts[normRouting.ActiveAccountID]; actAcc != nil && actAcc.CooldownUntil > now && !opts.ExcludeIDs[actAcc.ID] {
					rem := actAcc.CooldownUntil - now
					reason := actAcc.CooldownReason
					m.mu.Unlock()
					return nil, "", nil, fmt.Errorf("%w: active account %q in cooldown (%ds remaining): %s", errPiAccountCooldown, actAcc.ID, rem, reason)
				}
			}

			candidates := make([]*PiUltraAccount, 0, len(m.order))
			candOrderIdx := make(map[string]int, len(m.order))
			coolingSeen := 0
			atCapSeen := 0
			modelDeniedSeen := 0
			for idx, id := range m.order {
				acc := m.accounts[id]
				if acc == nil || opts.ExcludeIDs[id] {
					continue
				}
				if !acc.Enabled || acc.EffectiveSchedState() != SchedStateActive || acc.Tripped {
					continue
				}
				if acc.AuthStatus == "not_ready" || acc.AuthStatus == "invalid" {
					continue
				}
				if acc.CooldownUntil > now {
					coolingSeen++
					continue
				}
				if !acc.AllowsModel(modelID) {
					modelDeniedSeen++
					continue
				}
				if maxC := acc.EffectiveMaxConcurrency(); maxC > 0 && m.inflight[id] >= maxC {
					atCapSeen++
					continue
				}
				candidates = append(candidates, acc)
				candOrderIdx[id] = idx
			}

			if len(candidates) == 0 {
				m.mu.Unlock()
				switch {
				case atCapSeen > 0:
					return nil, "", nil, fmt.Errorf("%w: all %d eligible pi-ultra accounts at maxConcurrency", errPiMaxConcurrency, atCapSeen)
				case coolingSeen > 0:
					return nil, "", nil, fmt.Errorf("%w: all %d eligible pi-ultra accounts are in cooldown", errPiAccountCooldown, coolingSeen)
				case modelDeniedSeen > 0 && modelID != "":
					return nil, "", nil, fmt.Errorf("no active ready pi-ultra account allows model %q", modelID)
				default:
					return nil, "", nil, errors.New("no available ready pi-ultra accounts (sign in via Dashboard or `pi auth login google-ai-ultra`)")
				}
			}

			// Manual-active prefers explicit ActiveAccountID directly when eligible (even if role=standby),
			// unless it is known 0%-exhausted and another non-exhausted candidate is available.
			if normRouting.Strategy == PiRouteStrategyManualActive && normRouting.ActiveAccountID != "" {
				hasOtherNonExhausted := false
				for _, c := range candidates {
					if c.ID != normRouting.ActiveAccountID && !piQuotaIsExhausted(c.LastQuota, nowTime) {
						hasOtherNonExhausted = true
						break
					}
				}
				for _, c := range candidates {
					if c.ID == normRouting.ActiveAccountID {
						if !piQuotaIsExhausted(c.LastQuota, nowTime) || !hasOtherNonExhausted {
							chosen = c
						}
						break
					}
				}
			}

			if chosen == nil {
				// Avoid accounts with known 0% remaining monthly allowance when other healthy candidates exist.
				if len(candidates) > 1 {
					var nonExhausted []*PiUltraAccount
					for _, c := range candidates {
						if !piQuotaIsExhausted(c.LastQuota, nowTime) {
							nonExhausted = append(nonExhausted, c)
						}
					}
					if len(nonExhausted) > 0 {
						candidates = nonExhausted
					}
				}
				// Session-scoped malformed-response avoidance: steer the retry away from an account
				// that just hit consecutive malformed failures on this session when a healthy peer exists.
				if malformedAvoidID != "" && len(candidates) > 1 {
					var nonAvoided []*PiUltraAccount
					for _, c := range candidates {
						if c.ID != malformedAvoidID {
							nonAvoided = append(nonAvoided, c)
						}
					}
					if len(nonAvoided) > 0 {
						candidates = nonAvoided
					}
				}
				// Priority tiering: prefer primary role accounts before standby accounts.
				if normRouting.PriorityTieringEnabled() && len(candidates) > 1 {
					var primaryCands []*PiUltraAccount
					for _, c := range candidates {
						if !c.IsStandby() {
							primaryCands = append(primaryCands, c)
						}
					}
					if len(primaryCands) > 0 {
						candidates = primaryCands
					}
				}

				candSet := make(map[string]*PiUltraAccount, len(candidates))
				for _, c := range candidates {
					candSet[c.ID] = c
				}
				n := len(m.order)
				switch normRouting.Strategy {
				case PiRouteStrategyManualActive:
					// Fallback when ActiveAccountID is unset or unavailable: lowest priority, then config order.
					best := candidates[0]
					bestPrio := best.EffectivePriority()
					for _, c := range candidates[1:] {
						if p := c.EffectivePriority(); p < bestPrio {
							best = c
							bestPrio = p
						}
					}
					chosen = best

				case PiRouteStrategyQuotaBalanced:
					// Pick the account with the highest cache-adjusted effective remaining quota,
					// applying a 5% per-inflight spread penalty so concurrent bursts distribute
					// across healthy high-efficiency accounts without pinning all traffic onto
					// low-cache accounts that burn 3-5x more quota per turn.
					var knownSum float64
					knownCnt := 0
					candIDs := make([]string, 0, len(candidates))
					sinceByAcc := make(map[string]int64, len(candidates))
					for _, c := range candidates {
						candIDs = append(candIDs, c.ID)
						if c.CacheStatsResetAt > 0 {
							sinceByAcc[c.ID] = c.CacheStatsResetAt
						}
						if c.LastQuota != nil && c.LastQuota.RemainingPercentage != nil {
							knownSum += *c.LastQuota.RemainingPercentage
							knownCnt++
						}
					}
					var cacheEffByAcc map[string]piAccountCacheEfficiency
					if m.telemetry != nil && len(candidates) > 1 {
						cacheEffByAcc = m.telemetry.AccountWarmCacheEfficiency(candIDs, sinceByAcc, nowTime)
					}
					fallbackRem := 50.0
					if knownCnt > 0 {
						fallbackRem = knownSum / float64(knownCnt)
					}
					var best *PiUltraAccount
					bestScore := -math.MaxFloat64
					bestOrd := 0
					for step := 0; step < n; step++ {
						ordIdx := (m.rrCursor + step) % n
						c := candSet[m.order[ordIdx]]
						if c == nil {
							continue
						}
						rem := fallbackRem
						if c.LastQuota != nil && c.LastQuota.RemainingPercentage != nil {
							rem = *c.LastQuota.RemainingPercentage
						}
						effMult := 1.0
						if eff, ok := cacheEffByAcc[c.ID]; ok && eff.Measured {
							effMult = eff.Multiplier
						}
						score := rem*effMult - float64(m.inflight[c.ID])*5.0
						if best == nil || score > bestScore+1e-6 {
							best = c
							bestScore = score
							bestOrd = ordIdx
						}
					}
					chosen = best
					if n > 0 {
						m.rrCursor = (bestOrd + 1) % n
					}

				case PiRouteStrategyLeastLoaded:
					// Pick lowest inflight, tie-breaking by RR cursor order so ties spread evenly.
					var best *PiUltraAccount
					bestLoad := math.MaxInt
					bestOrd := 0
					for step := 0; step < n; step++ {
						ordIdx := (m.rrCursor + step) % n
						c := candSet[m.order[ordIdx]]
						if c == nil {
							continue
						}
						load := m.inflight[c.ID]
						if best == nil || load < bestLoad {
							best = c
							bestLoad = load
							bestOrd = ordIdx
						}
					}
					chosen = best
					if n > 0 {
						m.rrCursor = (bestOrd + 1) % n
					}

				case PiRouteStrategyPriorityWeighted:
					// Filter to lowest numeric priority tier, then run Nginx Smooth Weighted Round-Robin.
					minPrio := candidates[0].EffectivePriority()
					for _, c := range candidates[1:] {
						if p := c.EffectivePriority(); p < minPrio {
							minPrio = p
						}
					}
					tierCands := make([]*PiUltraAccount, 0, len(candidates))
					for _, c := range candidates {
						if c.EffectivePriority() == minPrio {
							tierCands = append(tierCands, c)
						}
					}
					if m.swrrState == nil {
						m.swrrState = make(map[string]*swrrEntry)
					}
					chosen = pickPiSmoothWeighted(m.swrrState, tierCands)

				default: // PiRouteStrategyRoundRobin
					// Pure round-robin across eligible candidates starting at rrCursor.
					for step := 0; step < n; step++ {
						ordIdx := (m.rrCursor + step) % n
						if c := candSet[m.order[ordIdx]]; c != nil {
							chosen = c
							m.rrCursor = (ordIdx + 1) % n
							break
						}
					}
					if chosen == nil {
						chosen = candidates[0]
						if ordIdx, ok := candOrderIdx[chosen.ID]; ok && n > 0 {
							m.rrCursor = (ordIdx + 1) % n
						}
					}
				}
			}

			if stickyKey != "" && chosen != nil {
				m.stickyMu.Lock()
				if m.stickyLRU == nil {
					m.stickyLRU = newStickySessionLRU()
				}
				m.stickyLRU.put(stickyKey, chosen.ID, modelID, nowTime, piUltraStickyTTL, piUltraStickyMaxEntries)
				m.stickyMu.Unlock()
				wroteStickyKey = stickyKey
			}
		}
	}

	m.inflight[chosen.ID]++
	accCopy := clonePiAccount(chosen)
	m.mu.Unlock()

	proxyURL, proxyErr := m.resolveAccountProxyChecked(&accCopy)
	if proxyErr != nil {
		m.mu.Lock()
		m.inflight[accCopy.ID] = maxInt(m.inflight[accCopy.ID]-1, 0)
		if wroteStickyKey != "" {
			m.stickyMu.Lock()
			if m.stickyLRU != nil {
				m.stickyLRU.deleteKey(wroteStickyKey)
			}
			m.stickyMu.Unlock()
		}
		m.mu.Unlock()
		return nil, "", nil, fmt.Errorf("pi-ultra proxy fail-closed for %s: %s", accCopy.ID, redactProbeError(proxyErr.Error(), accCopy.Proxy, proxyURL))
	}

	var once sync.Once
	release := func() {
		once.Do(func() {
			m.mu.Lock()
			m.inflight[accCopy.ID] = maxInt(m.inflight[accCopy.ID]-1, 0)
			m.mu.Unlock()
		})
	}
	return &accCopy, proxyURL, release, nil
}

var (
	piResetDaysHoursRe = regexp.MustCompile(`(?i)(\d+)\s*d(?:ays?)?\s*(\d+)?\s*h?`)
	piResetHoursMinRe  = regexp.MustCompile(`(?i)(\d+)\s*h(?:ours?)?\s*(\d+)?\s*m?`)
	piResetMinRe       = regexp.MustCompile(`(?i)(\d+)\s*m(?:in(?:utes?)?)?`)
)

func parsePiAllowanceResetDuration(errMsg string) time.Duration {
	idx := strings.Index(strings.ToLower(errMsg), "resets in")
	if idx < 0 {
		return 0
	}
	tail := errMsg[idx+len("resets in"):]
	if len(tail) > 48 {
		tail = tail[:48]
	}
	if m := piResetDaysHoursRe.FindStringSubmatch(tail); len(m) >= 2 {
		d, _ := strconv.Atoi(m[1])
		h := 0
		if len(m) >= 3 && m[2] != "" {
			h, _ = strconv.Atoi(m[2])
		}
		if d > 0 || h > 0 {
			return time.Duration(d)*24*time.Hour + time.Duration(h)*time.Hour
		}
	}
	if m := piResetHoursMinRe.FindStringSubmatch(tail); len(m) >= 2 {
		h, _ := strconv.Atoi(m[1])
		mins := 0
		if len(m) >= 3 && m[2] != "" {
			mins, _ = strconv.Atoi(m[2])
		}
		if h > 0 || mins > 0 {
			return time.Duration(h)*time.Hour + time.Duration(mins)*time.Minute
		}
	}
	if m := piResetMinRe.FindStringSubmatch(tail); len(m) >= 2 {
		mins, _ := strconv.Atoi(m[1])
		if mins > 0 {
			return time.Duration(mins) * time.Minute
		}
	}
	return 0
}

// RecordSuccess updates per-account usage counters after a completed pi-ultra turn.
func (m *PiUltraManager) RecordSuccess(accountID string, inputTok, outputTok, cacheReadTok, reasoningTok int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	acc, ok := m.accounts[accountID]
	if !ok {
		return
	}
	acc.AuthStatus = "ready"
	acc.LastError = ""
	now := time.Now().Unix()
	if acc.CooldownUntil <= now && (acc.CooldownUntil != 0 || acc.CooldownReason != "") {
		acc.CooldownUntil = 0
		acc.CooldownReason = ""
	}
	acc.RequestCount++
	acc.InputTokens += inputTok
	acc.OutputTokens += outputTok
	acc.CacheReadTokens += cacheReadTok
	acc.ReasoningTokens += reasoningTok
	_ = m.saveAccountsLocked()
}

func isPiBlockedGoogleRegion(country string) bool {
	switch strings.ToUpper(strings.TrimSpace(country)) {
	case "HK", "CN", "MO", "RU", "BY", "KP", "IR", "SY", "CU":
		return true
	default:
		return false
	}
}

// RecordFailure classifies a pi-ultra upstream error into cooldown, re-auth, geo-block, proxy error, or ToS/Verify trip.
// Returns (httpStatus, errType, redactedSafeMsg, shouldRetryFalse).
func (m *PiUltraManager) RecordFailure(accountID, resolvedProxy, errMsg string) (int, string, string, bool) {
	lower := strings.ToLower(errMsg)
	now := time.Now().Unix()

	isTosOrVerify := strings.Contains(lower, "violation of terms") ||
		strings.Contains(lower, "terms of service") ||
		strings.Contains(lower, "verify your account") ||
		strings.Contains(lower, "validation_required") ||
		strings.Contains(lower, "service_disabled") ||
		strings.Contains(lower, "does not have an eligible google ai ultra plan")
	isAuthExpired := strings.Contains(lower, "run /login") ||
		strings.Contains(lower, "please sign in again") ||
		strings.Contains(lower, "use /login") ||
		strings.Contains(lower, "no credentials for provider") ||
		strings.Contains(lower, "no api key found for") ||
		strings.Contains(lower, "unauthorized_client") ||
		strings.Contains(lower, "401") ||
		strings.Contains(lower, "invalid_grant") ||
		strings.Contains(lower, "sign-in is no longer valid") ||
		strings.Contains(lower, "insufficient authentication scopes")
	isLocationBlocked := strings.Contains(lower, "not available in your current location") ||
		strings.Contains(lower, "user location is not supported") ||
		strings.Contains(lower, "available-regions") ||
		strings.Contains(lower, "unsupported_country_region_territory")
	isAllowanceExhausted := strings.Contains(lower, "monthly google ai ultra allowance reached") ||
		strings.Contains(lower, "reached your monthly") ||
		strings.Contains(lower, "reached today's")
	isRateLimit := strings.Contains(lower, "429") ||
		strings.Contains(lower, "rate limit") ||
		strings.Contains(lower, "quota") ||
		strings.Contains(lower, "resource_exhausted") ||
		strings.Contains(lower, "too many requests")
	isProxyTransportErr := strings.Contains(lower, "proxyconnect") ||
		strings.Contains(lower, "connect tunnel failed") ||
		strings.Contains(lower, "econnrefused") ||
		strings.Contains(lower, "ehostunreach") ||
		strings.Contains(lower, "enetunreach") ||
		strings.Contains(lower, "fetch failed") ||
		strings.Contains(lower, "socket hang up")
	isUpstreamOverloaded := strings.Contains(lower, "high demand") ||
		strings.Contains(lower, "overloaded") ||
		strings.Contains(lower, "service unavailable") ||
		strings.Contains(lower, "temporarily unavailable") ||
		strings.Contains(lower, "503 ") ||
		strings.Contains(lower, "http 503") ||
		strings.Contains(lower, "status 503") ||
		strings.HasPrefix(lower, "503")
	isMalformedResp := strings.Contains(lower, "malformed response") ||
		strings.Contains(lower, "could not be parsed")

	safeMsg := redactAccountErrorString(errMsg, resolvedProxy)
	m.mu.Lock()
	acc := m.accounts[accountID]
	pool := m.pool
	if acc != nil {
		if acc.Proxy != "" {
			safeMsg = redactAccountErrorString(safeMsg, acc.Proxy)
		}
		acc.LastError = safeMsg
		switch {
		case isTosOrVerify:
			acc.Tripped = true
			acc.TrippedReason = safeMsg
			m.clearStickyForAccountLocked(accountID)
			m.advanceActiveOnDisableLocked(accountID)
			_ = m.saveAccountsLocked()
		case isAuthExpired:
			acc.AuthStatus = "invalid"
			m.clearStickyForAccountLocked(accountID)
			m.advanceActiveOnDisableLocked(accountID)
			_ = m.saveAccountsLocked()
		case isLocationBlocked:
			acc.CooldownUntil = now + 600
			acc.CooldownReason = "location_not_supported"
			m.clearStickyForAccountLocked(accountID)
			m.advanceActiveOnDisableLocked(accountID)
			_ = m.saveAccountsLocked()
		case isAllowanceExhausted:
			parsedDur := parsePiAllowanceResetDuration(errMsg)
			cooldownUntil := int64(0)
			resetISO := ""
			if parsedDur > 0 {
				sec := int64(parsedDur.Seconds())
				if sec < 60 {
					sec = 60
				}
				cooldownUntil = now + sec
				resetISO = time.Unix(now, 0).Add(parsedDur).UTC().Format(time.RFC3339)
			} else if acc.LastQuota != nil && acc.LastQuota.ResetTime != "" {
				rt, parseErr := time.Parse(time.RFC3339Nano, acc.LastQuota.ResetTime)
				if parseErr != nil {
					rt, parseErr = time.Parse(time.RFC3339, acc.LastQuota.ResetTime)
				}
				if parseErr == nil && rt.Unix() > now {
					resetISO = rt.UTC().Format(time.RFC3339)
					cooldownUntil = rt.Unix()
					if cooldownUntil < now+60 {
						cooldownUntil = now + 60
					}
				}
			}
			if cooldownUntil <= now {
				cooldownUntil = now + int64((6 * time.Hour).Seconds())
			}
			acc.CooldownUntil = cooldownUntil
			acc.CooldownReason = "monthly_allowance_reached"
			zeroRem := 0.0
			fullUsed := 100.0
			prevModels := []PiUltraModelUsageShare(nil)
			if acc.LastQuota != nil && len(acc.LastQuota.ModelUsages) > 0 {
				prevModels = append([]PiUltraModelUsageShare(nil), acc.LastQuota.ModelUsages...)
			}
			acc.LastQuota = &PiUltraQuotaSnapshot{
				Status:              PiQuotaStateKnown,
				RemainingPercentage: &zeroRem,
				UsedPercentage:      &fullUsed,
				ResetTime:           resetISO,
				ModelUsages:         prevModels,
				FetchedAt:           now,
				CheckedAt:           now,
			}
			m.clearStickyForAccountLocked(accountID)
			m.advanceActiveOnDisableLocked(accountID)
			_ = m.saveAccountsLocked()
		case isRateLimit:
			acc.CooldownUntil = now + 60
			acc.CooldownReason = "rate_limit_429"
			_ = m.saveAccountsLocked()
		case isProxyTransportErr:
			acc.CooldownUntil = now + 60
			acc.CooldownReason = "proxy_transport_error"
			m.clearStickyForAccountLocked(accountID)
			_ = m.saveAccountsLocked()
		case isUpstreamOverloaded:
			acc.CooldownUntil = now + 30
			acc.CooldownReason = "upstream_overloaded_503"
			_ = m.saveAccountsLocked()
		}
	}
	m.mu.Unlock()

	if (isTosOrVerify || isAuthExpired || isLocationBlocked || isAllowanceExhausted || isProxyTransportErr) && pool != nil {
		pool.StopAccountWorkers(accountID)
	}

	switch {
	case isTosOrVerify:
		sendSecurityAlertWebhook("pi_ultra_tripped", "pi-ultra:"+accountID, safeMsg, "")
		return 503, "tos_or_eligibility_error", safeMsg, true
	case isAuthExpired:
		sendSecurityAlertWebhook("pi_ultra_auth_expired", "pi-ultra:"+accountID, safeMsg, "")
		return 401, "authentication_error", safeMsg, true
	case isLocationBlocked:
		return 503, "location_not_supported", safeMsg, false
	case isAllowanceExhausted || isRateLimit:
		return 429, "rate_limit_error", safeMsg, false
	case isProxyTransportErr:
		return 502, "proxy_error", safeMsg, false
	case isUpstreamOverloaded:
		return http.StatusServiceUnavailable, "overloaded_error", safeMsg, false
	case isMalformedResp:
		return http.StatusServiceUnavailable, "transient_upstream_error", safeMsg, false
	default:
		return 502, "api_error", safeMsg, false
	}
}

// StatusSnapshot returns a safe, secret-free summary for Dashboard and /health.
func (m *PiUltraManager) StatusSnapshot() map[string]any {
	// Resolve presets, inherited primary proxy, and quota refresh flags outside m.mu to keep lock order clean.
	presets := LoadProxyPresets()
	inheritedPreset, inheritedProxyMasked := resolvePiInheritedProxyInfo()
	m.quotaMu.Lock()
	quotaRefreshingByAcc := make(map[string]bool, len(m.quotaFlight))
	for id := range m.quotaFlight {
		quotaRefreshingByAcc[id] = true
	}
	anyQuotaRefreshing := len(m.quotaFlight) > 0
	m.quotaMu.Unlock()

	m.mu.RLock()
	defer m.mu.RUnlock()
	nowTime := time.Now()
	now := nowTime.Unix()
	routingNorm := m.routing.Normalized()

	m.stickyMu.Lock()
	var totalSticky int
	var stickyByAcc map[string]int
	if m.stickyLRU != nil {
		totalSticky, stickyByAcc = m.stickyLRU.snapshotCounts(nowTime, piUltraStickyTTL)
	}
	m.stickyMu.Unlock()

	var cacheEffByAcc map[string]piAccountCacheEfficiency
	if m.telemetry != nil && len(m.order) > 0 {
		sinceByAcc := make(map[string]int64, len(m.order))
		for _, id := range m.order {
			if acc := m.accounts[id]; acc != nil && acc.CacheStatsResetAt > 0 {
				sinceByAcc[id] = acc.CacheStatsResetAt
			}
		}
		cacheEffByAcc = m.telemetry.AccountWarmCacheEfficiency(m.order, sinceByAcc, nowTime)
	}

	list := make([]map[string]any, 0, len(m.order))
	readyCount := 0
	notReadyCount := 0
	coolingCount := 0
	trippedCount := 0
	drainingCount := 0
	disabledCount := 0
	primaryCount := 0
	standbyCount := 0
	totalInflight := 0
	quotaEligibleCount := 0
	quotaKnownCount := 0
	quotaExhaustedCount := 0
	quotaRemSum := 0.0
	var quotaMinRem *float64

	for _, id := range m.order {
		acc := m.accounts[id]
		if acc == nil {
			continue
		}
		schedState := acc.EffectiveSchedState()
		role := acc.EffectiveRole()
		if role == AccountRoleStandby {
			standbyCount++
		} else {
			primaryCount++
		}
		if schedState == SchedStateDisabled {
			disabledCount++
		} else if schedState == SchedStateDraining {
			drainingCount++
		}
		if acc.Tripped {
			trippedCount++
		} else if acc.CooldownUntil > now {
			coolingCount++
		}
		if acc.AuthStatus != "ready" {
			notReadyCount++
		}
		if acc.Enabled && schedState == SchedStateActive && acc.AuthStatus == "ready" && !acc.Tripped && acc.CooldownUntil <= now {
			readyCount++
		}
		inf := m.inflight[acc.ID]
		totalInflight += inf

		var expiresInSec int64
		if acc.LastLoginAt > 0 {
			rem := (acc.LastLoginAt + int64(piUltraLoginTTL.Seconds())) - now
			if rem > 0 {
				expiresInSec = rem
			}
		}
		var cooldownLeftSec int64
		var cooldownReason string
		if acc.CooldownUntil > now {
			cooldownLeftSec = acc.CooldownUntil - now
			cooldownReason = acc.CooldownReason
		}

		effPreset := strings.ToLower(strings.TrimSpace(acc.ProxyPreset))
		hasCustomProxy := strings.TrimSpace(acc.Proxy) != ""
		inheritedProxy := effPreset == "" && !hasCustomProxy && inheritedProxyMasked != ""
		pMasked := maskProxyURL(acc.Proxy)
		hasProxy := false
		if effPreset == "direct" {
			pMasked = ""
			hasProxy = false
		} else if effPreset != "" {
			hasProxy = true
		} else if hasCustomProxy {
			effPreset = "custom"
			hasProxy = true
		} else {
			effPreset = inheritedPreset
			if inheritedProxyMasked != "" {
				pMasked = inheritedProxyMasked
				hasProxy = true
			}
		}

		allowedOut := make([]string, len(acc.AllowedModels))
		copy(allowedOut, acc.AllowedModels)

		var lastProbeOut *PiUltraProbeResult
		if acc.LastProbe != nil {
			pr := *acc.LastProbe
			lastProbeOut = &pr
		}
		lastQuotaOut := clonePiQuota(acc.LastQuota)
		quotaEligible := acc.Enabled && schedState != SchedStateDisabled && !acc.Tripped && acc.AuthStatus == "ready"
		if quotaEligible {
			quotaEligibleCount++
		}
		if lastQuotaOut != nil && lastQuotaOut.RemainingPercentage != nil && (lastQuotaOut.Status == PiQuotaStateKnown || lastQuotaOut.Status == PiQuotaStateStale) {
			if lastQuotaOut.Status == PiQuotaStateKnown && lastQuotaOut.FetchedAt > 0 && nowTime.Sub(time.Unix(lastQuotaOut.FetchedAt, 0)) > 30*time.Minute {
				lastQuotaOut.Status = PiQuotaStateStale
			}
			if quotaEligible {
				quotaKnownCount++
				rv := *lastQuotaOut.RemainingPercentage
				quotaRemSum += rv
				if quotaMinRem == nil || rv < *quotaMinRem {
					v := rv
					quotaMinRem = &v
				}
				if piQuotaIsExhausted(lastQuotaOut, nowTime) {
					quotaExhaustedCount++
				}
			}
		}

		var warmCacheRate *float64
		warmCacheSamples := 0
		cacheEfficiency := 1.0
		if eff, ok := cacheEffByAcc[acc.ID]; ok {
			warmCacheSamples = eff.Samples
			cacheEfficiency = eff.Multiplier
			if eff.Measured {
				pct := math.Round(eff.HitRatio*1000) / 10
				warmCacheRate = &pct
			}
		}

		list = append(list, map[string]any{
			"id":                   acc.ID,
			"label":                acc.Label,
			"email":                acc.Email,
			"accountName":          acc.AccountName,
			"enabled":              acc.Enabled,
			"useDefaultDir":        strings.TrimSpace(acc.AgentDir) == "" || strings.EqualFold(strings.TrimSpace(acc.AgentDir), "default"),
			"implicitDefault":      acc.ImplicitDefault,
			"role":                 role,
			"schedState":           schedState,
			"isActiveTarget":       routingNorm.ActiveAccountID != "" && routingNorm.ActiveAccountID == acc.ID,
			"priority":             acc.EffectivePriority(),
			"weight":               acc.EffectiveWeight(),
			"maxConcurrency":       acc.EffectiveMaxConcurrency(),
			"allowedModels":        allowedOut,
			"notes":                acc.Notes,
			"hasProxy":             hasProxy,
			"hasCustomProxy":       hasCustomProxy,
			"inheritedProxy":       inheritedProxy,
			"proxyMasked":          pMasked,
			"proxyPreset":          acc.ProxyPreset,
			"effectiveProxyPreset": effPreset,
			"lastProbe":            lastProbeOut,
			"lastQuota":            lastQuotaOut,
			"quotaRefreshing":      quotaRefreshingByAcc[acc.ID],
			"warmCacheHitRate":     warmCacheRate,
			"warmCacheSamples":     warmCacheSamples,
			"cacheEfficiency":      cacheEfficiency,
			"authStatus":           acc.AuthStatus,
			"lastAuthCheckAt":      acc.LastAuthCheckAt,
			"lastLoginAt":          acc.LastLoginAt,
			"expiresInSec":         expiresInSec,
			"cooldownLeftSec":      cooldownLeftSec,
			"cooldownReason":       cooldownReason,
			"tripped":              acc.Tripped,
			"trippedReason":        acc.TrippedReason,
			"lastError":            acc.LastError,
			"inflight":             inf,
			"stickySessions":       stickyByAcc[acc.ID],
			"requestCount":         acc.RequestCount,
			"inputTokens":          acc.InputTokens,
			"outputTokens":         acc.OutputTokens,
			"cacheReadTokens":      acc.CacheReadTokens,
			"reasoningTokens":      acc.ReasoningTokens,
		})
	}
	liveWorkers := 0
	if m.pool != nil {
		liveWorkers = m.pool.LiveWorkerCount()
	}
	modelIDs := make([]string, 0, len(PiUltraModels))
	availModels := make([]map[string]any, 0, len(PiUltraModels))
	for _, spec := range PiUltraModels {
		modelIDs = append(modelIDs, spec.ID)
		availModels = append(availModels, map[string]any{
			"id":            spec.ID,
			"upstreamModel": spec.UpstreamModel,
			"label":         spec.DisplayName,
			"displayName":   spec.DisplayName,
			"contextWindow": spec.ContextWindow,
			"maxOutput":     spec.MaxOutput,
			"thinkingTiers": spec.ThinkingTiers,
			"defaultTier":   spec.DefaultTier,
		})
	}
	quotaSummary := map[string]any{
		"eligibleCount":  quotaEligibleCount,
		"knownCount":     quotaKnownCount,
		"exhaustedCount": quotaExhaustedCount,
		"refreshing":     anyQuotaRefreshing,
	}
	if quotaKnownCount > 0 {
		quotaSummary["avgRemainingPct"] = math.Round((quotaRemSum/float64(quotaKnownCount))*10) / 10
		if quotaMinRem != nil {
			quotaSummary["minRemainingPct"] = *quotaMinRem
		}
	}
	return map[string]any{
		"ok":              true,
		"available":       m.initialized && m.piBinPath != "",
		"enabled":         m.EnabledLocked(),
		"piVersion":       m.piVersion,
		"readyCount":      readyCount,
		"totalCount":      len(list),
		"liveWorkers":     liveWorkers,
		"quotaRefreshing": anyQuotaRefreshing,
		"quotaSummary":    quotaSummary,
		"models":          modelIDs,
		"availableModels": availModels,
		"proxyPresets":    presets,
		"routing":         routingNorm.ToMap(),
		"poolStats": map[string]any{
			"totalAccounts":    len(list),
			"readyAccounts":    readyCount,
			"notReadyAccounts": notReadyCount,
			"coolingAccounts":  coolingCount,
			"trippedAccounts":  trippedCount,
			"drainingAccounts": drainingCount,
			"disabledAccounts": disabledCount,
			"primaryAccounts":  primaryCount,
			"standbyAccounts":  standbyCount,
			"totalInflight":    totalInflight,
			"stickySessions":   totalSticky,
			"liveWorkers":      liveWorkers,
		},
		"accounts":     list,
		"termsWarning": "Google AI Ultra 第三方试点通道遵守 Unpaid Services 条款 (提示词与代码可能用于模型训练), 请通过 pi-ultra/* 显式前缀仅用于非涉密任务; 授权每 7 天需重登。",
	}
}

func (m *PiUltraManager) EnabledLocked() bool {
	if !m.initialized || m.piBinPath == "" {
		return false
	}
	mode := strings.ToLower(strings.TrimSpace(gwcfg.Current().PiUltraEnabled))
	if mode == "true" || mode == "1" || mode == "on" || mode == "yes" {
		return true
	}
	for _, acc := range m.accounts {
		if acc.Enabled && (!acc.ImplicitDefault || acc.AuthStatus == "ready") {
			return true
		}
	}
	return false
}
