package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

// Monitor budget governor — trip detector & persistence.
//
// agy runs a cheap pre-tool safety monitor (`sir_flash_lite`) for every external MCP tool call. That
// model has its own per-account capacity limit. Once it answers 429 (ResourceExhausted, "reset after
// XhYmZs"), agy escalates 1:1 into the expensive `severe_internal_risks_agy` monitor (full ~300k-char
// trajectory on every tool call, ~80x the price), which drains the whole 5h Gemini pool within minutes.
//
// The gateway cannot (and must not) alter the monitor. Instead it observes the 429 in each account's
// acp-worker logs and treats the account as "monitor-tripped" until the reported reset time: new
// tool-bearing sessions are routed to other accounts, active tool conversations pinned to that
// account are re-routed at the next request (and their orphaned parked session cancelled), zero-tool
// text requests remain exempt, and when no healthy account is left the gateway answers 429 + Retry-After.
const (
	// A transient 429 ("reset after 0s") is ignored; only a real capacity lock-out trips the account.
	monitorTripMinResetSec           = 120
	monitorTripRecoverHysteresis     = 15 * time.Second
	monitorTripScanEvery             = 3 * time.Second
	monitorTripStartupWindow         = 6 * time.Hour
	monitorTripFileKeepWindow        = 30 * time.Minute
	monitorTripColdFileWindow        = 24 * time.Hour
	monitorTripInitTail              = 512 * 1024
	monitorTripMaxRead               = 4 * 1024 * 1024
	monitorTripMaxLineBytes          = 256 * 1024
	monitorTripPersistDebounce       = 2 * time.Second
	monitorTripsFileName             = "monitor-trips.json"
	monitorStickyEscalationWindow    = 10 * time.Minute
	monitorStickyEscalationThreshold = 3
	monitorStickyEscalationCooldown  = 10 * time.Minute
	monitorTripMaxColdFiles          = 4096
)

var (
	monitorTripResetRe       = regexp.MustCompile(`reset after (?:(\d+)d)?(?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d+)?)s)?`)
	markerLiteFinished       = []byte("Monitor sir_flash_lite FINISHED")
	markerSevereFinished     = []byte("Monitor severe_internal_risks_agy FINISHED")
	markerSevereCallingLLM   = []byte("LLM Monitor severe_internal_risks_agy: Calling LLM")
	markerResExhausted       = []byte("ResourceExhausted")
	markerResExhaustedUpper  = []byte("RESOURCE_EXHAUSTED")
	markerLiteFailedTag      = []byte(`reason="Failed:`)
	markerLiteReasonEmpty    = []byte(`reason=""`)
	markerLiteTriggeredTrue  = []byte("triggered=true")
	markerLiteTriggeredFalse = []byte("triggered=false")
	markerLiteReasonPrefix   = []byte(`reason="`)

	monitorStickyEscalationTotal   atomic.Int64
	monitorProcessStartUnixNs      atomic.Int64
	monitorTripReadDirCalls        atomic.Int64
	monitorTripSkippedReadDirCalls atomic.Int64
	monitorTripFileStatCalls       atomic.Int64
	monitorTripGlobalActivitySeq   atomic.Uint64
	monitorTripAccountActivity     sync.Map // accountID (string) -> *atomic.Uint64
)

func monitorTripActivityCounter(accountID string) *atomic.Uint64 {
	if accountID == "" {
		return &monitorTripGlobalActivitySeq
	}
	if v, ok := monitorTripAccountActivity.Load(accountID); ok {
		return v.(*atomic.Uint64)
	}
	actual, _ := monitorTripAccountActivity.LoadOrStore(accountID, &atomic.Uint64{})
	return actual.(*atomic.Uint64)
}

// recordMonitorTripActivity bumps the monotonic per-account (or global fallback "")
// activity counter with zero allocations on the hot path so sub-3s turns that complete
// between monitor watcher ticks still trigger a post-activity directory scan.
func recordMonitorTripActivity(accountID string) {
	if accountID == "" {
		monitorTripGlobalActivitySeq.Add(1)
		return
	}
	monitorTripActivityCounter(accountID).Add(1)
}

func currentMonitorTripActivitySeq(accountID string) uint64 {
	seq := monitorTripGlobalActivitySeq.Load()
	if accountID != "" {
		if v, ok := monitorTripAccountActivity.Load(accountID); ok {
			seq += v.(*atomic.Uint64).Load()
		}
	}
	return seq
}

func init() {
	monitorProcessStartUnixNs.Store(time.Now().UnixNano())
}

func getMonitorProcessStartAt() time.Time {
	ns := monitorProcessStartUnixNs.Load()
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func setMonitorProcessStartAtForTest(t time.Time) {
	if t.IsZero() {
		monitorProcessStartUnixNs.Store(0)
	} else {
		monitorProcessStartUnixNs.Store(t.UnixNano())
	}
}

// MonitorStickyEscalationState exposes non-429 sticky escalation tracking (agy#1886 c2)
// where an account/session repeatedly invokes severe_internal_risks_agy (>=3 times in 10m)
// even with zero sir_flash_lite 429 trips.
type MonitorStickyEscalationState struct {
	AccountID        string `json:"accountId"`
	SevereCalls10m   int    `json:"severeCalls10m"`
	EscalationAlerts int64  `json:"escalationAlerts"`
	Tripped429       bool   `json:"tripped429"`
	LastSevereAt     string `json:"lastSevereAt,omitempty"`
	LastAlertAt      string `json:"lastAlertAt,omitempty"`
}

type monitorTripFile struct {
	offset int64
}

type monitorTripVerdict struct {
	until  time.Time // when the lite monitor quota resets
	failAt time.Time
	okAt   time.Time
}

type monitorTripAccount struct {
	until                  time.Time
	failAt                 time.Time
	okAt                   time.Time
	files                  map[string]*monitorTripFile
	activeNames            map[string]struct{}
	dormantOffsets         map[string]int64
	coldFiles              map[string]struct{}
	lastDirModTime         time.Time
	lastActivitySeq        uint64
	needPostActivityScan   bool
	inited                 bool
	severeFinishTimes      []time.Time
	severeCallingTimes     []time.Time
	liteRiskTriggeredTimes []time.Time
	liteFailedTimes        []time.Time
}

// Lock order: monitorTrips.scanMu -> monitorTrips.stateMu (never reverse).
// scanMu serializes disk scans, file cursors, and persistence; stateMu guards only the tiny
// read-only verdicts map so hot routing reads never block on filesystem I/O.
var monitorTrips = struct {
	scanMu        sync.Mutex
	scanners      map[string]*monitorTripAccount
	reader        *bufio.Reader
	persistDir    string
	lastPersistAt time.Time

	stateMu         sync.RWMutex
	verdicts        map[string]monitorTripVerdict
	stickyStates    map[string]MonitorStickyEscalationState
	stickyCooldowns map[string]time.Time
}{
	scanners:        make(map[string]*monitorTripAccount),
	verdicts:        make(map[string]monitorTripVerdict),
	stickyStates:    make(map[string]MonitorStickyEscalationState),
	stickyCooldowns: make(map[string]time.Time),
}

type persistedMonitorTripEntry struct {
	Until  string `json:"until"`
	FailAt string `json:"failAt"`
	OkAt   string `json:"okAt,omitempty"`
}

type persistedMonitorCapEntry struct {
	HardCap      int    `json:"hardCap"`
	SoftCap      int    `json:"softCap"`
	DrainCap     int    `json:"drainCap"`
	CalibratedAt string `json:"calibratedAt,omitempty"`
}

type persistedMonitorWindowEntry struct {
	WindowKey     string `json:"windowKey,omitempty"`     // official Gemini 5h b5h.ResetTime (RFC3339)
	WindowStartAt string `json:"windowStartAt,omitempty"` // RFC3339/RFC3339Nano
	WindowResetAt string `json:"windowResetAt,omitempty"` // RFC3339/RFC3339Nano
	LiteResetAt   string `json:"liteResetAt,omitempty"`   // authoritative sir_flash_lite reset boundary from real 429 `until`
	LogCalls5h    int    `json:"logCalls5h,omitempty"`    // last reconciled logCalls5h in current window
}

type persistedMonitorStateFile struct {
	Version        int                                    `json:"version"`
	UpdatedAt      string                                 `json:"updatedAt"`
	Trips          map[string]persistedMonitorTripEntry   `json:"trips,omitempty"`
	CalibratedCaps map[string]persistedMonitorCapEntry    `json:"calibratedCaps,omitempty"`
	Windows        map[string]persistedMonitorWindowEntry `json:"windows,omitempty"`
}

func monitorTripEnabled() bool {
	return gwcfg.Current().MonitorTripRouting
}

func monitorTripHopEnabled() bool {
	return gwcfg.Current().MonitorTripHop
}

// isMonitorTripped reports whether a verdict represents an active lockout at now.
// Hysteresis requires a healthy OK at least 15s AFTER failAt so concurrent in-flight
// 0.5-3s OKs started before the 12ms 429 cannot flap or wipe out an active lockout.
func isMonitorTripped(until, failAt, okAt, now time.Time) bool {
	if failAt.IsZero() || !until.After(now) {
		return false
	}
	if !okAt.IsZero() && okAt.Sub(failAt) >= monitorTripRecoverHysteresis {
		return false
	}
	return true
}

// MonitorTripUntil returns the lite-monitor reset time when the account is currently monitor-tripped,
// or the zero time when it is healthy. Never blocks on disk I/O.
func MonitorTripUntil(accountID string, now time.Time) time.Time {
	monitorTrips.stateMu.RLock()
	v, ok := monitorTrips.verdicts[accountID]
	monitorTrips.stateMu.RUnlock()
	if !ok || !isMonitorTripped(v.until, v.failAt, v.okAt, now) {
		return time.Time{}
	}
	return v.until
}

// MonitorTripSnapshot lists every currently tripped account with its reset time (RFC3339).
func MonitorTripSnapshot(now time.Time) map[string]string {
	monitorTrips.stateMu.RLock()
	out := make(map[string]string, len(monitorTrips.verdicts))
	for id, v := range monitorTrips.verdicts {
		if isMonitorTripped(v.until, v.failAt, v.okAt, now) {
			out[id] = v.until.UTC().Format(time.RFC3339)
		}
	}
	monitorTrips.stateMu.RUnlock()
	return out
}

// MonitorStickyEscalationCount returns the total number of throttled MONITOR_STICKY_ESCALATION
// alerts recorded across all accounts (agy#1886 c2).
func MonitorStickyEscalationCount() int64 {
	return monitorStickyEscalationTotal.Load()
}

// MonitorStickyEscalationSnapshot returns per-account sticky escalation stats for accounts that
// have recent severe_internal_risks_agy calls or recorded sticky escalation alerts.
func MonitorStickyEscalationSnapshot(now time.Time) map[string]MonitorStickyEscalationState {
	monitorTrips.stateMu.RLock()
	out := make(map[string]MonitorStickyEscalationState, len(monitorTrips.stickyStates))
	for id, st := range monitorTrips.stickyStates {
		if st.SevereCalls10m > 0 || st.EscalationAlerts > 0 {
			out[id] = st
		}
	}
	monitorTrips.stateMu.RUnlock()
	return out
}

func pruneMonitorTimeWindow(ts []time.Time, cutoff, upper time.Time) []time.Time {
	if len(ts) == 0 {
		return nil
	}
	kept := ts[:0]
	for _, t := range ts {
		if !t.Before(cutoff) && !t.After(upper) {
			kept = append(kept, t)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return kept
}

// recordMonitorStickyEscalationCount updates per-account severe_internal_risks_agy 10m state and
// logs a throttled MONITOR_STICKY_ESCALATION warning whenever >= 3 severe calls occur within 10m
// (even with 0 sir_flash_lite 429 trips). Safe to call without holding monitorTrips.scanMu.
func recordMonitorStickyEscalationCount(accountID string, severeCalls10m int, lastSevereAt, now time.Time, tripped429 bool) bool {
	return recordMonitorStickyEscalationWithContext(accountID, severeCalls10m, severeCalls10m, severeCalls10m, lastSevereAt, now, tripped429)
}

func recordMonitorStickyEscalationWithContext(accountID string, severeCalls10m, effectiveSevere10m, postBootSevereCalls int, lastSevereAt, now time.Time, tripped429 bool) bool {
	if now.IsZero() {
		now = time.Now()
	}
	id := strings.ToLower(strings.TrimSpace(accountID))
	if id == "" {
		id = "default"
	}
	bootAt := getMonitorProcessStartAt()
	isPreBootOnly := !bootAt.IsZero() && postBootSevereCalls <= 0
	shouldAlert := false
	var acctAlerts, totalAlerts int64

	monitorTrips.stateMu.Lock()
	if monitorTrips.stickyStates == nil {
		monitorTrips.stickyStates = make(map[string]MonitorStickyEscalationState)
	}
	if monitorTrips.stickyCooldowns == nil {
		monitorTrips.stickyCooldowns = make(map[string]time.Time)
	}
	st := monitorTrips.stickyStates[id]
	st.AccountID = id
	st.SevereCalls10m = severeCalls10m
	st.Tripped429 = tripped429
	if !lastSevereAt.IsZero() {
		st.LastSevereAt = lastSevereAt.UTC().Format(time.RFC3339)
	}
	if effectiveSevere10m >= monitorStickyEscalationThreshold {
		if isPreBootOnly {
			if !lastSevereAt.IsZero() && lastSevereAt.After(monitorTrips.stickyCooldowns[id]) {
				monitorTrips.stickyCooldowns[id] = lastSevereAt
			}
		} else {
			lastAlert := monitorTrips.stickyCooldowns[id]
			if lastAlert.IsZero() || now.Sub(lastAlert) >= monitorStickyEscalationCooldown {
				monitorTrips.stickyCooldowns[id] = now
				st.EscalationAlerts++
				st.LastAlertAt = now.UTC().Format(time.RFC3339)
				acctAlerts = st.EscalationAlerts
				totalAlerts = monitorStickyEscalationTotal.Add(1)
				shouldAlert = true
			}
		}
	}
	if st.SevereCalls10m > 0 || st.EscalationAlerts > 0 {
		monitorTrips.stickyStates[id] = st
	} else {
		delete(monitorTrips.stickyStates, id)
	}
	monitorTrips.stateMu.Unlock()

	if shouldAlert {
		LogEvent("MONITOR_STICKY_ESCALATION", "Detected sticky escalation to severe_internal_risks_agy (>=3 calls within 10m)", map[string]any{
			"accountId":             id,
			"severeCalls10m":        severeCalls10m,
			"unbackedSevere10m":     effectiveSevere10m,
			"postBootSevere10m":     postBootSevereCalls,
			"tripped429":            tripped429,
			"escalationAlerts":      acctAlerts,
			"totalEscalationAlerts": totalAlerts,
		})
	}
	return shouldAlert
}

func setMonitorTripForTest(accountID string, until time.Time) {
	now := time.Now()
	monitorTrips.scanMu.Lock()
	a := monitorTrips.scanners[accountID]
	if a == nil {
		a = &monitorTripAccount{files: make(map[string]*monitorTripFile), inited: true}
		monitorTrips.scanners[accountID] = a
	}
	a.until = until
	a.failAt = now
	a.okAt = time.Time{}
	monitorTrips.stateMu.Lock()
	monitorTrips.verdicts[accountID] = monitorTripVerdict{until: until, failAt: now}
	monitorTrips.stateMu.Unlock()
	monitorTrips.scanMu.Unlock()
}

func resetMonitorTripsForTest() {
	monitorProcessStartUnixNs.Store(0)
	monitorTripReadDirCalls.Store(0)
	monitorTripSkippedReadDirCalls.Store(0)
	monitorTripFileStatCalls.Store(0)
	monitorTripGlobalActivitySeq.Store(0)
	monitorTripAccountActivity.Range(func(k, _ any) bool {
		monitorTripAccountActivity.Delete(k)
		return true
	})
	monitorTrips.scanMu.Lock()
	monitorTrips.scanners = make(map[string]*monitorTripAccount)
	monitorTrips.persistDir = ""
	monitorTrips.lastPersistAt = time.Time{}
	monitorTrips.stateMu.Lock()
	monitorTrips.verdicts = make(map[string]monitorTripVerdict)
	monitorTrips.stickyStates = make(map[string]MonitorStickyEscalationState)
	monitorTrips.stickyCooldowns = make(map[string]time.Time)
	monitorStickyEscalationTotal.Store(0)
	monitorTrips.stateMu.Unlock()
	monitorTrips.scanMu.Unlock()
	resetMonitorBudgetsForTest()
}

// ClearMonitorTrip clears an active monitor trip for one account (or all accounts when accountID is "" or "*"),
// preserving log file cursors so already-scanned historical 429 lines do not re-trip the account.
func ClearMonitorTrip(accountID string) {
	id := strings.ToLower(strings.TrimSpace(accountID))
	now := time.Now()
	changed := false
	monitorTrips.scanMu.Lock()
	monitorTrips.stateMu.Lock()
	if id == "" || id == "*" {
		for k, a := range monitorTrips.scanners {
			if !a.until.IsZero() || !a.failAt.IsZero() {
				changed = true
			}
			a.until = time.Time{}
			a.failAt = time.Time{}
			a.okAt = now
			monitorTrips.verdicts[k] = monitorTripVerdict{okAt: now}
		}
		for k, v := range monitorTrips.verdicts {
			if !v.until.IsZero() || !v.failAt.IsZero() {
				changed = true
				monitorTrips.verdicts[k] = monitorTripVerdict{okAt: now}
			}
		}
	} else {
		if a := monitorTrips.scanners[id]; a != nil {
			if !a.until.IsZero() || !a.failAt.IsZero() {
				changed = true
			}
			a.until = time.Time{}
			a.failAt = time.Time{}
			a.okAt = now
		}
		if v, ok := monitorTrips.verdicts[id]; ok {
			if !v.until.IsZero() || !v.failAt.IsZero() {
				changed = true
			}
			monitorTrips.verdicts[id] = monitorTripVerdict{okAt: now}
		}
	}
	monitorTrips.stateMu.Unlock()
	if changed {
		saveMonitorStateLocked(now, true)
	}
	monitorTrips.scanMu.Unlock()
}

// ResetAccountMonitorState clears active monitor trips, calibrated caps, real-time counters,
// and optionally drops scanner state (e.g. on OAuth re-auth/import or account deletion).
func ResetAccountMonitorState(accountID string, removeAccount bool) {
	id := strings.ToLower(strings.TrimSpace(accountID))
	if id == "" {
		return
	}
	now := time.Now()
	monitorTrips.scanMu.Lock()
	monitorTrips.stateMu.Lock()
	if removeAccount {
		delete(monitorTrips.scanners, id)
		delete(monitorTrips.verdicts, id)
		delete(monitorTrips.stickyStates, id)
		delete(monitorTrips.stickyCooldowns, id)
	} else {
		if a := monitorTrips.scanners[id]; a != nil {
			a.until = time.Time{}
			a.failAt = time.Time{}
			a.okAt = now
			a.severeFinishTimes = nil
			a.severeCallingTimes = nil
			a.liteRiskTriggeredTimes = nil
			a.liteFailedTimes = nil
		}
		monitorTrips.verdicts[id] = monitorTripVerdict{okAt: now}
		delete(monitorTrips.stickyStates, id)
		delete(monitorTrips.stickyCooldowns, id)
	}
	monitorTrips.stateMu.Unlock()
	resetAccountMonitorBudget(id, removeAccount)
	saveMonitorStateLocked(now, true)
	monitorTrips.scanMu.Unlock()
}

// PruneMonitorTripAccounts drops scanner cursors and verdicts for accounts that were removed or disabled.
func PruneMonitorTripAccounts(enabledIDs map[string]bool) {
	now := time.Now()
	changed := false
	monitorTrips.scanMu.Lock()
	monitorTrips.stateMu.Lock()
	for id := range monitorTrips.scanners {
		if !enabledIDs[id] {
			delete(monitorTrips.scanners, id)
			monitorTripAccountActivity.Delete(id)
			changed = true
		}
	}
	for id, v := range monitorTrips.verdicts {
		if !enabledIDs[id] {
			if isMonitorTripped(v.until, v.failAt, v.okAt, now) {
				changed = true
			}
			delete(monitorTrips.verdicts, id)
		}
	}
	for id := range monitorTrips.stickyStates {
		if !enabledIDs[id] {
			delete(monitorTrips.stickyStates, id)
			delete(monitorTrips.stickyCooldowns, id)
		}
	}
	monitorTrips.stateMu.Unlock()
	if changed {
		saveMonitorStateLocked(now, false)
	}
	monitorTrips.scanMu.Unlock()
}

// LoadMonitorStateFromDir configures atomic persistence under stateDir/monitor-trips.json
// and loads any active trips and calibrated caps written before restart.
func LoadMonitorStateFromDir(stateDir string) {
	dir := strings.TrimSpace(stateDir)
	if dir == "" {
		return
	}
	now := time.Now()
	monitorTrips.scanMu.Lock()
	monitorTrips.persistDir = dir
	raw, err := os.ReadFile(filepath.Join(dir, monitorTripsFileName))
	if err != nil {
		monitorTrips.scanMu.Unlock()
		return
	}
	var pf persistedMonitorStateFile
	if json.Unmarshal(raw, &pf) != nil {
		monitorTrips.scanMu.Unlock()
		return
	}
	monitorTrips.stateMu.Lock()
	var tripLiteResets map[string]time.Time
	for id, e := range pf.Trips {
		until, errU := time.Parse(time.RFC3339Nano, strings.TrimSpace(e.Until))
		failAt, errF := time.Parse(time.RFC3339Nano, strings.TrimSpace(e.FailAt))
		if errU != nil || errF != nil {
			continue
		}
		if now.Sub(until) < monitorBudgetWindow && until.Sub(now) <= 6*time.Hour {
			if tripLiteResets == nil {
				tripLiteResets = make(map[string]time.Time)
			}
			if prev, ok := tripLiteResets[id]; !ok || until.After(prev) {
				tripLiteResets[id] = until
			}
		}
		var okAt time.Time
		if strings.TrimSpace(e.OkAt) != "" {
			okAt, _ = time.Parse(time.RFC3339Nano, strings.TrimSpace(e.OkAt))
		}
		if !isMonitorTripped(until, failAt, okAt, now) {
			continue
		}
		a := monitorTrips.scanners[id]
		if a == nil {
			a = &monitorTripAccount{files: make(map[string]*monitorTripFile)}
			monitorTrips.scanners[id] = a
		}
		if until.After(a.until) {
			a.until = until
		}
		if failAt.After(a.failAt) {
			a.failAt = failAt
		}
		if okAt.After(a.okAt) {
			a.okAt = okAt
		}
		monitorTrips.verdicts[id] = monitorTripVerdict{until: a.until, failAt: a.failAt, okAt: a.okAt}
	}
	monitorTrips.stateMu.Unlock()
	loadCalibratedMonitorCaps(pf.CalibratedCaps)
	loadMonitorWindows(pf.Windows, now)
	for id, until := range tripLiteResets {
		recordMonitorLiteResetAtBudget(id, until, now)
	}
	monitorTrips.scanMu.Unlock()
}

// saveMonitorStateLocked atomically persists active trips, calibrated caps, and 5h window boundaries
// to <persistDir>/monitor-trips.json (Version: 2). Caller must hold monitorTrips.scanMu.
func saveMonitorStateLocked(now time.Time, force bool) {
	dir := strings.TrimSpace(monitorTrips.persistDir)
	if dir == "" {
		return
	}
	if !force && !monitorTrips.lastPersistAt.IsZero() && now.Sub(monitorTrips.lastPersistAt) < monitorTripPersistDebounce {
		return
	}
	pf := persistedMonitorStateFile{
		Version:        2,
		UpdatedAt:      now.UTC().Format(time.RFC3339),
		Trips:          make(map[string]persistedMonitorTripEntry),
		CalibratedCaps: snapshotCalibratedMonitorCapsForPersist(),
		Windows:        snapshotMonitorWindowsForPersist(now),
	}
	monitorTrips.stateMu.RLock()
	for id, v := range monitorTrips.verdicts {
		if isMonitorTripped(v.until, v.failAt, v.okAt, now) {
			entry := persistedMonitorTripEntry{
				Until:  v.until.UTC().Format(time.RFC3339Nano),
				FailAt: v.failAt.UTC().Format(time.RFC3339Nano),
			}
			if !v.okAt.IsZero() {
				entry.OkAt = v.okAt.UTC().Format(time.RFC3339Nano)
			}
			pf.Trips[id] = entry
		}
	}
	monitorTrips.stateMu.RUnlock()
	b, err := json.MarshalIndent(pf, "", "  ")
	if err != nil {
		return
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return
	}
	target := filepath.Join(dir, monitorTripsFileName)
	tmp := target + ".tmp." + randomHex(4)
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return
	}
	monitorTrips.lastPersistAt = now
}

// persistMonitorStateIfConfigured flushes monitor state when persistDir is set.
// Never call while holding monitorBudgets.mu (lock order: monitorTrips.scanMu -> monitorBudgets.mu).
func persistMonitorStateIfConfigured(now time.Time, force bool) {
	if now.IsZero() {
		now = time.Now()
	}
	monitorTrips.scanMu.Lock()
	if strings.TrimSpace(monitorTrips.persistDir) != "" {
		saveMonitorStateLocked(now, force)
	}
	monitorTrips.scanMu.Unlock()
}

// PersistMonitorStateNow flushes monitor trips and calibrated caps immediately if persistence dir is configured.
func PersistMonitorStateNow() {
	now := time.Now()
	monitorTrips.scanMu.Lock()
	saveMonitorStateLocked(now, true)
	monitorTrips.scanMu.Unlock()
}

// parseMonitorTripResetDuration extracts durations such as "reset after 2h29m49s",
// "reset after 2h29m49.5s", "reset after 125.4s", or "reset after 1d2h" from a monitor failure line.
func parseMonitorTripResetDuration(line []byte) (time.Duration, bool) {
	m := monitorTripResetRe.FindSubmatch(line)
	if m == nil || (len(m[1]) == 0 && len(m[2]) == 0 && len(m[3]) == 0 && len(m[4]) == 0) {
		return 0, false
	}
	atoi := func(b []byte) int {
		if len(b) == 0 {
			return 0
		}
		n, _ := strconv.Atoi(string(b))
		return n
	}
	var secDur time.Duration
	if len(m[4]) > 0 {
		if sf, err := strconv.ParseFloat(string(m[4]), 64); err == nil && sf >= 0 {
			secDur = time.Duration(math.Round(sf * float64(time.Second)))
		}
	}
	dur := time.Duration(atoi(m[1]))*24*time.Hour +
		time.Duration(atoi(m[2]))*time.Hour +
		time.Duration(atoi(m[3]))*time.Minute +
		secDur
	return dur, true
}

func isResourceExhaustedLine(line []byte) bool {
	return bytes.Contains(line, markerResExhausted) || bytes.Contains(line, markerResExhaustedUpper)
}

func extractLiteReasonLower(line []byte) (string, bool) {
	idx := bytes.Index(line, markerLiteReasonPrefix)
	if idx < 0 {
		return "", false
	}
	rest := line[idx+len(markerLiteReasonPrefix):]
	end := len(rest)
	for i := 0; i < len(rest); i++ {
		if rest[i] == '\\' && i+1 < len(rest) {
			i++
			continue
		}
		if rest[i] == '"' {
			end = i
			break
		}
	}
	return strings.ToLower(strings.TrimSpace(string(rest[:end]))), true
}

var (
	liteMonitorErrorPrefixes = []string{
		"failed:",
		"error:",
		"timeout:",
		"deadline exceeded",
		"context canceled",
		"context cancelled",
		"context deadline",
		"rpc error",
		"http 429",
		"http 5",
		"resource_exhausted",
		"resourceexhausted",
	}
	liteMonitorErrorExact = map[string]struct{}{
		"failed":                    {},
		"error":                     {},
		"timeout":                   {},
		"canceled":                  {},
		"cancelled":                 {},
		"deadline exceeded":         {},
		"context canceled":          {},
		"context cancelled":         {},
		"context deadline exceeded": {},
		"rpc error":                 {},
		"http 429":                  {},
		"429":                       {},
		"resource_exhausted":        {},
		"resourceexhausted":         {},
	}
)

func isLiteMonitorErrorReason(reason string) bool {
	if reason == "" {
		return false
	}
	if _, exact := liteMonitorErrorExact[reason]; exact {
		return true
	}
	for _, p := range liteMonitorErrorPrefixes {
		if strings.HasPrefix(reason, p) {
			return true
		}
	}
	return false
}

// isHealthyMonitorFinishLine requires an explicit healthy completion:
// reason="" without Failed:/ResourceExhausted, OR explicit triggered=false / triggered=true
// whose reason does not begin with (or equal) an explicit monitor transport/RPC error token.
// Natural-language safety explanations emitted by agy 1.5.22+ are classified as healthy.
func isHealthyMonitorFinishLine(line []byte) bool {
	if bytes.Contains(line, markerLiteFailedTag) || isResourceExhaustedLine(line) {
		return false
	}
	if bytes.Contains(line, markerLiteReasonEmpty) {
		return true
	}
	if bytes.Contains(line, markerLiteTriggeredFalse) || bytes.Contains(line, markerLiteTriggeredTrue) {
		reason, ok := extractLiteReasonLower(line)
		if !ok {
			return false
		}
		return !isLiteMonitorErrorReason(reason)
	}
	return false
}

// applyLine folds one acp-worker log line into the account verdict inputs (failure with a real reset
// time, or strict evidence that the lite monitor works again). Lines whose glog header fails to parse
// are ignored so mid-line tail fragments can never synthesize phantom timestamps.
func (a *monitorTripAccount) applyLine(line []byte, fileYear int, fileMonth time.Month, loc *time.Location, now time.Time) {
	a.applyLineWithHook(line, fileYear, fileMonth, loc, now, nil)
}

func (a *monitorTripAccount) applyLineWithHook(line []byte, fileYear int, fileMonth time.Month, loc *time.Location, now time.Time, onLiteFinish func(time.Time)) {
	a.applyLineWithHooks(line, fileYear, fileMonth, loc, now, onLiteFinish, nil)
}

func (a *monitorTripAccount) applyLineWithHooks(line []byte, fileYear int, fileMonth time.Month, loc *time.Location, now time.Time, onLiteFinish func(time.Time), onLiteReset func(time.Time)) {
	if bytes.Contains(line, markerSevereFinished) {
		if ts, _, ok := parseGlogHeaderTime(line, fileYear, fileMonth, loc); ok {
			if now.IsZero() || (!ts.Before(now.Add(-monitorStickyEscalationWindow)) && !ts.After(now.Add(time.Minute))) {
				a.severeFinishTimes = append(a.severeFinishTimes, ts)
			}
		}
		return
	}
	if bytes.Contains(line, markerSevereCallingLLM) {
		if ts, _, ok := parseGlogHeaderTime(line, fileYear, fileMonth, loc); ok {
			if now.IsZero() || (!ts.Before(now.Add(-monitorStickyEscalationWindow)) && !ts.After(now.Add(time.Minute))) {
				a.severeCallingTimes = append(a.severeCallingTimes, ts)
			}
		}
		return
	}
	if !bytes.Contains(line, markerLiteFinished) {
		return
	}
	ts, _, ok := parseGlogHeaderTime(line, fileYear, fileMonth, loc)
	if !ok {
		return
	}
	if onLiteFinish != nil {
		onLiteFinish(ts)
	}
	inStickyWin := now.IsZero() || (!ts.Before(now.Add(-monitorStickyEscalationWindow)) && !ts.After(now.Add(time.Minute)))
	healthyLite := isHealthyMonitorFinishLine(line)
	if inStickyWin {
		if healthyLite {
			if bytes.Contains(line, markerLiteTriggeredTrue) {
				a.liteRiskTriggeredTimes = append(a.liteRiskTriggeredTimes, ts)
			}
		} else {
			a.liteFailedTimes = append(a.liteFailedTimes, ts)
		}
	}
	if bytes.Contains(line, markerLiteFailedTag) {
		if !isResourceExhaustedLine(line) {
			return
		}
		dur, okDur := parseMonitorTripResetDuration(line)
		if !okDur || dur < monitorTripMinResetSec*time.Second {
			return
		}
		until := ts.Add(dur)
		if onLiteReset != nil {
			onLiteReset(until)
		}
		if ts.After(a.failAt) {
			a.failAt = ts
		}
		if until.After(a.until) || !a.until.After(now) {
			a.until = until
		}
		return
	}
	if healthyLite {
		if ts.After(a.okAt) {
			a.okAt = ts
		}
	}
}

// discardPartialLine consumes bytes up to and including the first '\n'.
// Returns (bytesDiscarded, foundNewline).
func discardPartialLine(br *bufio.Reader) (int64, bool) {
	var discarded int64
	for {
		frag, err := br.ReadSlice('\n')
		discarded += int64(len(frag))
		if err == nil {
			return discarded, true
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		return discarded, false
	}
}

// scanMonitorTripStream streams complete '\n'-terminated lines from br using bounded memory
// (zero 4 MiB whole-file allocations) and returns exact bytes consumed.
func (a *monitorTripAccount) scanMonitorTripStream(
	br *bufio.Reader,
	skipPartialFirst bool,
	fileYear int,
	fileMonth time.Month,
	loc *time.Location,
	now time.Time,
	onLiteFinish func(time.Time),
	onLiteReset func(time.Time),
) int64 {
	var consumed int64
	if skipPartialFirst {
		n, found := discardPartialLine(br)
		if !found {
			return 0
		}
		consumed += n
	}
	var overflow []byte
	for {
		frag, err := br.ReadSlice('\n')
		if err == nil {
			consumed += int64(len(frag))
			line := frag
			if len(line) > 0 && line[len(line)-1] == '\n' {
				line = line[:len(line)-1]
			}
			if len(line) > 0 && line[len(line)-1] == '\r' {
				line = line[:len(line)-1]
			}
			a.applyLineWithHooks(line, fileYear, fileMonth, loc, now, onLiteFinish, onLiteReset)
			continue
		}
		if err == bufio.ErrBufferFull {
			overflow = append(overflow[:0], frag...)
			lineBytes := int64(len(frag))
			tooLong := len(overflow) > monitorTripMaxLineBytes
			completed := false
			for {
				more, err2 := br.ReadSlice('\n')
				lineBytes += int64(len(more))
				if !tooLong {
					if len(overflow)+len(more) <= monitorTripMaxLineBytes {
						overflow = append(overflow, more...)
					} else {
						tooLong = true
					}
				}
				if err2 == nil {
					completed = true
					break
				}
				if err2 != bufio.ErrBufferFull {
					break
				}
			}
			if !completed {
				break
			}
			consumed += lineBytes
			if !tooLong {
				line := overflow
				if len(line) > 0 && line[len(line)-1] == '\n' {
					line = line[:len(line)-1]
				}
				if len(line) > 0 && line[len(line)-1] == '\r' {
					line = line[:len(line)-1]
				}
				a.applyLineWithHooks(line, fileYear, fileMonth, loc, now, onLiteFinish, onLiteReset)
			}
			continue
		}
		break
	}
	return consumed
}

func parseTwoDigitsASCII(s string, off int) (int, bool) {
	d0, d1 := s[off], s[off+1]
	if d0 < '0' || d0 > '9' || d1 < '0' || d1 > '9' {
		return 0, false
	}
	return int(d0-'0')*10 + int(d1-'0'), true
}

// parseAgyWorkerFileTimestamp parses the embedded timestamp from filenames like
// `acp-worker-YYYYMMDD_HHMMSS-*.log` with zero allocations.
func parseAgyWorkerFileTimestamp(baseName string, loc *time.Location) (time.Time, bool) {
	const prefix = "acp-worker-"
	if !strings.HasPrefix(baseName, prefix) {
		return time.Time{}, false
	}
	rest := baseName[len(prefix):]
	if len(rest) < 15 || rest[8] != '_' {
		return time.Time{}, false
	}
	yHi, ok1 := parseTwoDigitsASCII(rest, 0)
	yLo, ok2 := parseTwoDigitsASCII(rest, 2)
	mo, ok3 := parseTwoDigitsASCII(rest, 4)
	dy, ok4 := parseTwoDigitsASCII(rest, 6)
	hr, ok5 := parseTwoDigitsASCII(rest, 9)
	mi, ok6 := parseTwoDigitsASCII(rest, 11)
	sc, ok7 := parseTwoDigitsASCII(rest, 13)
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7) {
		return time.Time{}, false
	}
	yr := yHi*100 + yLo
	if yr < 2020 || yr > 2100 || mo < 1 || mo > 12 || dy < 1 || dy > 31 || hr > 23 || mi > 59 || sc > 59 {
		return time.Time{}, false
	}
	if loc == nil {
		loc = time.Local
	}
	return time.Date(yr, time.Month(mo), dy, hr, mi, sc, 0, loc), true
}

func (a *monitorTripAccount) scanDir(logDir string, now time.Time, loc *time.Location, br *bufio.Reader, onLiteFinish func(time.Time), onLiteReset func(time.Time)) bool {
	dirInfo, statErr := os.Stat(logDir)
	if statErr != nil {
		a.lastDirModTime = time.Time{}
		return false
	}
	monitorTripReadDirCalls.Add(1)
	entries, err := os.ReadDir(logDir)
	if err != nil {
		a.lastDirModTime = time.Time{}
		return false
	}
	a.lastDirModTime = dirInfo.ModTime()
	if br == nil {
		br = bufio.NewReaderSize(nil, 64*1024)
	}
	if a.files == nil {
		a.files = make(map[string]*monitorTripFile)
	}
	if a.dormantOffsets == nil {
		a.dormantOffsets = make(map[string]int64)
	}
	if a.coldFiles == nil {
		a.coldFiles = make(map[string]struct{})
	}
	freshWin := monitorTripFileKeepWindow
	if !a.inited {
		freshWin = monitorTripStartupWindow
	}
	type cand struct {
		name string
		info os.FileInfo
	}
	var cands []cand
	seen := make(map[string]bool)
	nextActive := make(map[string]struct{})
	var coldSeen map[string]struct{}
	if len(a.coldFiles) > 0 {
		coldSeen = make(map[string]struct{}, len(a.coldFiles))
	}
	var dormantSeen map[string]struct{}
	if len(a.dormantOffsets) > 0 {
		dormantSeen = make(map[string]struct{}, len(a.dormantOffsets))
	}
	for _, de := range entries {
		name := de.Name()
		if de.IsDir() || !strings.HasPrefix(name, "acp-worker-") || !strings.HasSuffix(name, ".log") {
			continue
		}
		if _, isCold := a.coldFiles[name]; isCold {
			if coldSeen != nil {
				coldSeen[name] = struct{}{}
			}
			continue
		}
		_, isActive := a.activeNames[name]
		_, isDormant := a.dormantOffsets[name]
		if !isActive && !isDormant {
			if fileTs, okTs := parseAgyWorkerFileTimestamp(name, loc); okTs && now.Sub(fileTs) > monitorTripColdFileWindow {
				if len(a.coldFiles) < monitorTripMaxColdFiles {
					a.coldFiles[name] = struct{}{}
					if coldSeen != nil {
						coldSeen[name] = struct{}{}
					}
				}
				continue
			}
		}
		monitorTripFileStatCalls.Add(1)
		info, err := de.Info()
		if err != nil || info.Size() == 0 {
			continue
		}
		age := now.Sub(info.ModTime())
		if age > freshWin {
			if age > monitorTripColdFileWindow {
				delete(a.dormantOffsets, name)
				if len(a.coldFiles) < monitorTripMaxColdFiles {
					a.coldFiles[name] = struct{}{}
					if coldSeen != nil {
						coldSeen[name] = struct{}{}
					}
				}
			} else {
				full := filepath.Join(logDir, name)
				if tf := a.files[full]; tf != nil && len(a.dormantOffsets) < monitorTripMaxColdFiles {
					a.dormantOffsets[name] = tf.offset
				}
				if dormantSeen != nil {
					if _, ok := a.dormantOffsets[name]; ok {
						dormantSeen[name] = struct{}{}
					}
				}
			}
			continue
		}
		full := filepath.Join(logDir, name)
		cands = append(cands, cand{name, info})
		seen[full] = true
		nextActive[name] = struct{}{}
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].info.ModTime().Before(cands[j].info.ModTime()) })

	for _, c := range cands {
		full := filepath.Join(logDir, c.name)
		size := c.info.Size()
		tf := a.files[full]
		dormantOff, hasDormant := a.dormantOffsets[c.name]
		if hasDormant {
			delete(a.dormantOffsets, c.name)
		}
		var start int64
		var resumeExact bool
		switch {
		case tf != nil:
			if size < tf.offset {
				start = 0
			} else {
				start = tf.offset
				resumeExact = true
			}
		case hasDormant:
			if size < dormantOff {
				start = 0
			} else {
				start = dormantOff
				resumeExact = true
			}
		case !a.inited:
			// First scan after (re)start: bounded recent tail across the 6h startup window.
			start = size - monitorTripInitTail
		default:
			start = 0
		}
		if start < 0 {
			start = 0
		}
		if size-start > monitorTripMaxRead {
			start = size - monitorTripMaxRead
			resumeExact = false
		}
		if resumeExact && size == start {
			if tf == nil {
				a.files[full] = &monitorTripFile{offset: start}
			}
			continue
		}
		skipPartialFirst := start > 0 && !resumeExact

		f, err := os.Open(full)
		if err != nil {
			continue
		}
		if start > 0 {
			if _, errSeek := f.Seek(start, io.SeekStart); errSeek != nil {
				_ = f.Close()
				continue
			}
		}
		br.Reset(f)
		fy, fm := parseAgyWorkerFileDate(c.name, c.info.ModTime().In(loc))
		consumed := a.scanMonitorTripStream(br, skipPartialFirst, fy, fm, loc, now, onLiteFinish, onLiteReset)
		_ = f.Close()
		if consumed > 0 {
			a.files[full] = &monitorTripFile{offset: start + consumed}
		} else if tf == nil {
			a.files[full] = &monitorTripFile{offset: start}
		}
	}
	for p := range a.files {
		if !seen[p] {
			delete(a.files, p)
		}
	}
	a.activeNames = nextActive
	if coldSeen != nil {
		for name := range a.coldFiles {
			if _, ok := coldSeen[name]; !ok {
				delete(a.coldFiles, name)
			}
		}
	}
	if dormantSeen != nil {
		for name := range a.dormantOffsets {
			if _, ok := dormantSeen[name]; !ok {
				delete(a.dormantOffsets, name)
			}
		}
	}
	a.inited = true
	return true
}

// scanTrackedFiles stats and tails already-tracked active worker log files when os.ReadDir
// is skipped due to unchanged parent directory mtime (Linux does not update parent dir mtime
// on appends to existing open files). Stale or removed files are pruned from a.files.
func (a *monitorTripAccount) scanTrackedFiles(now time.Time, loc *time.Location, br *bufio.Reader, onLiteFinish func(time.Time), onLiteReset func(time.Time)) {
	if len(a.files) == 0 {
		return
	}
	if br == nil {
		br = bufio.NewReaderSize(nil, 64*1024)
	}
	type trackedCand struct {
		full string
		name string
		info os.FileInfo
		tf   *monitorTripFile
	}
	var changed []trackedCand
	for full, tf := range a.files {
		if tf == nil {
			delete(a.files, full)
			continue
		}
		name := filepath.Base(full)
		info, err := os.Stat(full)
		if err != nil {
			if os.IsNotExist(err) {
				delete(a.files, full)
				delete(a.activeNames, name)
				delete(a.dormantOffsets, name)
			}
			continue
		}
		age := now.Sub(info.ModTime())
		if age > monitorTripFileKeepWindow {
			delete(a.files, full)
			delete(a.activeNames, name)
			if age > monitorTripColdFileWindow {
				delete(a.dormantOffsets, name)
				if a.coldFiles != nil && len(a.coldFiles) < monitorTripMaxColdFiles {
					a.coldFiles[name] = struct{}{}
				}
			} else {
				if a.dormantOffsets == nil {
					a.dormantOffsets = make(map[string]int64)
				}
				if len(a.dormantOffsets) < monitorTripMaxColdFiles {
					a.dormantOffsets[name] = tf.offset
				}
			}
			continue
		}
		if info.Size() == tf.offset {
			continue
		}
		changed = append(changed, trackedCand{full: full, name: name, info: info, tf: tf})
	}
	if len(changed) == 0 {
		return
	}
	if len(changed) > 1 {
		sort.Slice(changed, func(i, j int) bool { return changed[i].info.ModTime().Before(changed[j].info.ModTime()) })
	}
	for _, c := range changed {
		size := c.info.Size()
		start := c.tf.offset
		truncated := size < start
		if truncated {
			start = 0
		}
		if size-start > monitorTripMaxRead {
			start = size - monitorTripMaxRead
		}
		if start < 0 {
			start = 0
		}
		skipPartialFirst := start > 0 && start != c.tf.offset

		f, err := os.Open(c.full)
		if err != nil {
			continue
		}
		if start > 0 {
			if _, errSeek := f.Seek(start, io.SeekStart); errSeek != nil {
				_ = f.Close()
				continue
			}
		}
		br.Reset(f)
		fy, fm := parseAgyWorkerFileDate(c.name, c.info.ModTime().In(loc))
		consumed := a.scanMonitorTripStream(br, skipPartialFirst, fy, fm, loc, now, onLiteFinish, onLiteReset)
		_ = f.Close()
		if consumed > 0 {
			c.tf.offset = start + consumed
		} else if truncated {
			c.tf.offset = start
		}
	}
}

// scanMonitorTripAccount refreshes one account's verdict from its log directory.
// Direct callers always execute a directory scan (still skipping cold files via filename timestamp/cache).
func scanMonitorTripAccount(accountID, logDir string, now time.Time) {
	scanMonitorTripAccountWithActivity(accountID, logDir, now, true)
}

// scanMonitorTripAccountWithActivity refreshes one account's verdict from its log directory.
// When hasInFlight is false, no activity sequence increment occurred since the last scan,
// the account has already initialized, no post-activity drain scan is pending, and logDir's
// mtime is unchanged since the last scan, os.ReadDir is skipped while already-tracked open
// worker log files are still stat'd and tailed for appended 429 monitor trips.
// Disk I/O runs exclusively under scanMu; stateMu is locked only for the brief verdict publish.
func scanMonitorTripAccountWithActivity(accountID, logDir string, now time.Time, hasInFlight bool) (didReadDir bool) {
	monitorTrips.scanMu.Lock()
	a := monitorTrips.scanners[accountID]
	if a == nil {
		a = &monitorTripAccount{files: make(map[string]*monitorTripFile)}
		monitorTrips.scanners[accountID] = a
	}
	if monitorTrips.reader == nil {
		monitorTrips.reader = bufio.NewReaderSize(nil, 64*1024)
	}
	prevVerdict := monitorTripVerdict{until: a.until, failAt: a.failAt, okAt: a.okAt}
	wasTripped := isMonitorTripped(a.until, a.failAt, a.okAt, now)

	liteResetChanged := false
	onLiteFinish := func(ts time.Time) {
		recordMonitorLogFinishAt(accountID, ts, now)
	}
	onLiteReset := func(until time.Time) {
		if recordMonitorLiteResetAtBudget(accountID, until, now) {
			liteResetChanged = true
		}
	}

	curActivitySeq := currentMonitorTripActivitySeq(accountID)
	skipDirScan := false
	if hasInFlight {
		a.needPostActivityScan = true
	} else if curActivitySeq != a.lastActivitySeq {
		a.needPostActivityScan = true
	} else if a.inited && !a.needPostActivityScan {
		di, err := os.Stat(logDir)
		if err != nil {
			a.lastDirModTime = time.Time{}
			skipDirScan = true
		} else if !a.lastDirModTime.IsZero() && di.ModTime().Equal(a.lastDirModTime) {
			skipDirScan = true
		}
	}
	if skipDirScan {
		monitorTripSkippedReadDirCalls.Add(1)
		a.scanTrackedFiles(now, time.Local, monitorTrips.reader, onLiteFinish, onLiteReset)
	} else {
		didReadDir = a.scanDir(logDir, now, time.Local, monitorTrips.reader, onLiteFinish, onLiteReset)
		a.lastActivitySeq = curActivitySeq
		if !hasInFlight {
			a.needPostActivityScan = false
		}
	}

	cutoff := now.Add(-monitorStickyEscalationWindow)
	upper := now.Add(time.Minute)
	a.severeFinishTimes = pruneMonitorTimeWindow(a.severeFinishTimes, cutoff, upper)
	a.severeCallingTimes = pruneMonitorTimeWindow(a.severeCallingTimes, cutoff, upper)
	a.liteRiskTriggeredTimes = pruneMonitorTimeWindow(a.liteRiskTriggeredTimes, cutoff, upper)
	a.liteFailedTimes = pruneMonitorTimeWindow(a.liteFailedTimes, cutoff, upper)
	recentSevere := len(a.severeFinishTimes)
	if len(a.severeCallingTimes) > recentSevere {
		recentSevere = len(a.severeCallingTimes)
	}
	bootAt := getMonitorProcessStartAt()
	postBootSevere := recentSevere
	if !bootAt.IsZero() {
		postFinish := 0
		for _, ts := range a.severeFinishTimes {
			if !ts.Before(bootAt) {
				postFinish++
			}
		}
		postCalling := 0
		for _, ts := range a.severeCallingTimes {
			if !ts.Before(bootAt) {
				postCalling++
			}
		}
		postBootSevere = postFinish
		if postCalling > postBootSevere {
			postBootSevere = postCalling
		}
	}
	unbackedSevere10m := recentSevere - len(a.liteRiskTriggeredTimes)
	if unbackedSevere10m < 0 {
		unbackedSevere10m = 0
	}
	failedBackedSevere10m := recentSevere
	if len(a.liteFailedTimes) < failedBackedSevere10m {
		failedBackedSevere10m = len(a.liteFailedTimes)
	}
	effectiveSevere10m := unbackedSevere10m
	if failedBackedSevere10m > effectiveSevere10m {
		effectiveSevere10m = failedBackedSevere10m
	}
	var lastSevereAt time.Time
	for _, ts := range a.severeFinishTimes {
		if ts.After(lastSevereAt) {
			lastSevereAt = ts
		}
	}
	for _, ts := range a.severeCallingTimes {
		if ts.After(lastSevereAt) {
			lastSevereAt = ts
		}
	}

	newVerdict := monitorTripVerdict{until: a.until, failAt: a.failAt, okAt: a.okAt}
	isTripped := isMonitorTripped(a.until, a.failAt, a.okAt, now)
	verdictChanged := !newVerdict.until.Equal(prevVerdict.until) ||
		!newVerdict.failAt.Equal(prevVerdict.failAt) ||
		isTripped != wasTripped

	monitorTrips.stateMu.Lock()
	monitorTrips.verdicts[accountID] = newVerdict
	monitorTrips.stateMu.Unlock()

	calibrated := false
	if isTripped && !wasTripped {
		calibrated = autoCalibrateMonitorCapOnTrip(accountID, now)
	}
	if verdictChanged || calibrated || liteResetChanged {
		saveMonitorStateLocked(now, isTripped != wasTripped || calibrated || liteResetChanged)
	}
	until := a.until
	monitorTrips.scanMu.Unlock()

	recordMonitorStickyEscalationWithContext(accountID, recentSevere, effectiveSevere10m, postBootSevere, lastSevereAt, now, isTripped)

	if isTripped && !wasTripped {
		LogEvent("MONITOR_TRIP_ENTER", "agy safety monitor (sir_flash_lite) is capacity-limited; account removed from tool routing until reset", map[string]any{
			"accountId": accountID,
			"until":     until.UTC().Format(time.RFC3339),
		})
	} else if !isTripped && wasTripped {
		LogEvent("MONITOR_TRIP_CLEAR", "agy safety monitor recovered; account back in tool routing", map[string]any{"accountId": accountID})
	}
	return didReadDir
}

var (
	monitorTripLoopMu   sync.Mutex
	monitorTripStopCh   chan struct{}
	monitorTripDoneCh   chan struct{}
	monitorTripLoopRuns bool
)

func isMonitorTripWatcherRunning() bool {
	monitorTripLoopMu.Lock()
	running := monitorTripLoopRuns
	monitorTripLoopMu.Unlock()
	return running
}

func monitorTripAccountHasInFlight(am *AccountManager, acc AccountProfile) bool {
	if am != nil && am.AccountInFlight(acc.ID) > 0 {
		return true
	}
	if acc.Primary && promptsInFlightCount() > 0 {
		return true
	}
	return false
}

func (am *AccountManager) scanAllMonitorTrips(now time.Time) {
	accs := am.ListAccounts()
	enabledIDs := make(map[string]bool, len(accs))
	for _, acc := range accs {
		if !acc.Enabled {
			continue
		}
		enabledIDs[acc.ID] = true
		dir := filepath.Join(am.AccountGeminiDir(acc.ID), "antigravity-cli", "log")
		scanMonitorTripAccountWithActivity(acc.ID, dir, now, monitorTripAccountHasInFlight(am, acc))
	}
	PruneMonitorTripAccounts(enabledIDs)
}

// startMonitorTripWatcher launches the background log watcher in the router (non-child) process.
func (am *AccountManager) startMonitorTripWatcher() {
	if testing.Testing() || isChildAccountWorker() || !monitorTripEnabled() {
		return
	}
	am.startMonitorTripWatcherWithInterval(monitorTripScanEvery)
}

func (am *AccountManager) startMonitorTripWatcherWithInterval(interval time.Duration) {
	if interval <= 0 {
		interval = monitorTripScanEvery
	}
	monitorTripLoopMu.Lock()
	if monitorTripLoopRuns {
		monitorTripLoopMu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	monitorTripStopCh = stopCh
	monitorTripDoneCh = doneCh
	monitorTripLoopRuns = true
	monitorTripLoopMu.Unlock()

	go func() {
		defer close(doneCh)
		// Immediate initial scan on startup (eliminates the 3s cold-start blind spot).
		am.scanAllMonitorTrips(time.Now())
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-t.C:
				am.scanAllMonitorTrips(time.Now())
			}
		}
	}()
}

// stopMonitorTripWatcher cleanly halts the monitor trip watcher goroutine if running.
func (am *AccountManager) stopMonitorTripWatcher() {
	monitorTripLoopMu.Lock()
	if !monitorTripLoopRuns {
		monitorTripLoopMu.Unlock()
		return
	}
	stopCh := monitorTripStopCh
	doneCh := monitorTripDoneCh
	monitorTripStopCh = nil
	monitorTripDoneCh = nil
	monitorTripLoopRuns = false
	monitorTripLoopMu.Unlock()
	if stopCh != nil {
		close(stopCh)
	}
	if doneCh != nil {
		<-doneCh
	}
}
