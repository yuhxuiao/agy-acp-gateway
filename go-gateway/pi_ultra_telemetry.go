package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	piUltraTelemetryMaxRows     = 10000
	piUltraTelemetryTrimToRows  = 8000
	piUltraTelemetryRetention   = 30 * 24 * time.Hour
	piUltraTelemetryRecentLimit = 250
)

// PiUltraTurnRecord persists one completed (or failed) pi-ultra/* request for main-dashboard
// telemetry, per-account window aggregation, and call-log inspection.
type PiUltraTurnRecord struct {
	ID               string  `json:"id"`
	TsMs             int64   `json:"tsMs"`
	TsISO            string  `json:"ts"`
	AccountID        string  `json:"accountId"`
	AccountLabel     string  `json:"accountLabel,omitempty"`
	Protocol         string  `json:"protocol"`
	ClientID         string  `json:"clientId"`
	ClientLabel      string  `json:"clientLabel"`
	SessionKey       string  `json:"sessionKey,omitempty"`
	WorkerID         string  `json:"workerId,omitempty"`
	TurnIndex        int     `json:"turnIndex,omitempty"`
	CacheMiss        string  `json:"cacheMiss,omitempty"`
	ModelID          string  `json:"modelId"`
	UpstreamModel    string  `json:"upstreamModel"`
	ModelLabel       string  `json:"modelLabel,omitempty"`
	ThinkingLevel    string  `json:"thinkingLevel,omitempty"`
	InputTokens      int64   `json:"inputTokens"`
	CacheReadTokens  int64   `json:"cacheReadTokens"`
	OutputTokens     int64   `json:"outputTokens"`
	ReasoningTokens  int64   `json:"reasoningTokens"`
	TotalTokens      int64   `json:"totalTokens"`
	EstCostUsd       float64 `json:"estCostUsd"`
	EstSavedUsd      float64 `json:"estSavedUsd"`
	SpawnMs          int64   `json:"spawnMs,omitempty"`
	FirstStepStartMs int64   `json:"firstStepStartMs,omitempty"`
	TTFTMs           int64   `json:"ttftMs"`
	DurationMs       int64   `json:"durationMs"`
	DecodeTps        float64 `json:"decodeTps"`
	StopReason       string  `json:"stopReason"`
	HTTPStatus       int     `json:"httpStatus"`
	IsError          bool    `json:"isError,omitempty"`
	ErrorSummary     string  `json:"errorSummary,omitempty"`
	Stream           bool    `json:"stream"`
	ToolCallCount    int     `json:"toolCallCount,omitempty"`
	FailoverCount    int     `json:"failoverCount,omitempty"`
}

// piUltraTelemetryStore persists Pi Ultra turns in <accountsDir>/telemetry.jsonl completely
// isolated from Antigravity's SQLite store and 5h/weekly burn-anomaly math.
// Lock order: ioMu -> mu (readers only take mu.RLock and never block on disk I/O).
type piUltraTelemetryStore struct {
	ioMu    sync.Mutex
	mu      sync.RWMutex
	path    string
	records []PiUltraTurnRecord
}

func newPiUltraTelemetryStore(path string) *piUltraTelemetryStore {
	st := &piUltraTelemetryStore{
		path:    path,
		records: make([]PiUltraTurnRecord, 0, 256),
	}
	st.load()
	return st
}

func (s *piUltraTelemetryStore) load() {
	if s == nil || s.path == "" {
		return
	}
	f, err := os.Open(s.path)
	if err != nil {
		return
	}
	defer f.Close()

	cutoffMs := time.Now().Add(-piUltraTelemetryRetention).UnixMilli()
	loaded := make([]PiUltraTurnRecord, 0, 256)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rec PiUltraTurnRecord
		if json.Unmarshal([]byte(line), &rec) != nil || rec.TsMs <= 0 {
			continue
		}
		if rec.TsMs < cutoffMs {
			continue
		}
		if rec.TsISO == "" {
			rec.TsISO = time.UnixMilli(rec.TsMs).UTC().Format(time.RFC3339)
		}
		if rec.TotalTokens <= 0 {
			rec.TotalTokens = rec.InputTokens + rec.CacheReadTokens + rec.OutputTokens
		}
		// Always re-evaluate historical non-error records against the current official
		// Pi Ultra pricing table so older telemetry.jsonl entries reflect accurate USD figures.
		if !rec.IsError && (rec.InputTokens > 0 || rec.CacheReadTokens > 0 || rec.OutputTokens > 0) {
			rec.EstCostUsd, rec.EstSavedUsd = estimatePiUltraRefCost(rec.UpstreamModel, rec.InputTokens, rec.CacheReadTokens, rec.OutputTokens, rec.TsMs/1000)
		}
		if !rec.IsError && rec.OutputTokens > 0 {
			rec.DecodeTps = computePiDecodeTps(rec.OutputTokens, rec.ReasoningTokens, rec.DurationMs, rec.TTFTMs, rec.FirstStepStartMs)
		}
		loaded = append(loaded, rec)
	}
	if len(loaded) > piUltraTelemetryMaxRows {
		loaded = loaded[len(loaded)-piUltraTelemetryMaxRows:]
	}
	s.mu.Lock()
	s.records = loaded
	s.mu.Unlock()
}

func (s *piUltraTelemetryStore) Append(rec PiUltraTurnRecord) {
	if s == nil {
		return
	}
	if rec.TsMs <= 0 {
		rec.TsMs = time.Now().UnixMilli()
	}
	if rec.TsISO == "" {
		rec.TsISO = time.UnixMilli(rec.TsMs).UTC().Format(time.RFC3339)
	}
	if rec.TotalTokens <= 0 {
		rec.TotalTokens = rec.InputTokens + rec.CacheReadTokens + rec.OutputTokens
	}
	if !rec.IsError && (rec.EstCostUsd == 0 && rec.EstSavedUsd == 0) && (rec.InputTokens > 0 || rec.CacheReadTokens > 0 || rec.OutputTokens > 0) {
		rec.EstCostUsd, rec.EstSavedUsd = estimatePiUltraRefCost(rec.UpstreamModel, rec.InputTokens, rec.CacheReadTokens, rec.OutputTokens, rec.TsMs/1000)
	}
	if !rec.IsError && rec.DecodeTps <= 0 && rec.OutputTokens > 0 {
		rec.DecodeTps = computePiDecodeTps(rec.OutputTokens, rec.ReasoningTokens, rec.DurationMs, rec.TTFTMs, rec.FirstStepStartMs)
	}
	if rec.ModelLabel == "" {
		rec.ModelLabel = piUltraShortModelLabel(rec.UpstreamModel, rec.ModelID)
	}
	if rec.SessionKey != "" {
		rec.SessionKey = truncateRunes(rec.SessionKey, 256)
	}

	line, err := json.Marshal(rec)
	if err != nil {
		return
	}
	line = append(line, '\n')

	s.ioMu.Lock()
	defer s.ioMu.Unlock()

	s.mu.Lock()
	s.records = append(s.records, rec)
	needCompact := len(s.records) > piUltraTelemetryMaxRows
	if needCompact {
		cutoffMs := time.Now().Add(-piUltraTelemetryRetention).UnixMilli()
		kept := make([]PiUltraTurnRecord, 0, piUltraTelemetryTrimToRows)
		for _, r := range s.records {
			if r.TsMs >= cutoffMs {
				kept = append(kept, r)
			}
		}
		if len(kept) > piUltraTelemetryTrimToRows {
			kept = kept[len(kept)-piUltraTelemetryTrimToRows:]
		}
		s.records = kept
		snapshot := append([]PiUltraTurnRecord(nil), s.records...)
		path := s.path
		s.mu.Unlock()
		writePiTelemetryCompacted(path, snapshot)
		return
	}
	path := s.path
	s.mu.Unlock()

	if path != "" {
		_ = os.MkdirAll(filepath.Dir(path), 0700)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err == nil {
			_, _ = f.Write(line)
			_ = f.Close()
		}
	}
}

func writePiTelemetryCompacted(path string, rows []PiUltraTurnRecord) {
	if path == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return
	}
	tmp := path + ".tmp-" + randomHex(4)
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmp)
	}
	bw := bufio.NewWriterSize(f, 64*1024)
	for _, rec := range rows {
		b, mErr := json.Marshal(rec)
		if mErr != nil {
			continue
		}
		if _, wErr := bw.Write(b); wErr != nil {
			cleanup()
			return
		}
		if wErr := bw.WriteByte('\n'); wErr != nil {
			cleanup()
			return
		}
	}
	if err := bw.Flush(); err != nil {
		cleanup()
		return
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
	}
}

func piMapInt64(m map[string]any, key string) int64 {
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
	default:
		return 0
	}
}

// piDecodeWindowAndTokens selects the physically consistent (tokens, windowMs) pair for
// post-prefill generation rate:
//   - When firstStepStartMs is recorded (thinking_start/text_start/toolcall_start), ALL output
//     tokens (including reasoningTokens) were generated in [firstStepStartMs, durMs].
//   - For legacy records without firstStepStartMs, reasoningTokens generated before TTFTMs must
//     not inflate post-TTFT decode TPS, so visible output (outTok - reasonTok) is divided by
//     (durMs - ttftMs), falling back to end-to-end outTok / durMs when no visible tail exists.
func piDecodeWindowAndTokens(outTok, reasonTok, durMs, ttftMs, firstStepStartMs int64) (tok int64, winMs int64, postPrefill bool) {
	if outTok <= 0 || durMs <= 0 {
		return 0, 0, false
	}
	if firstStepStartMs > 0 && durMs > firstStepStartMs {
		if genWin := durMs - firstStepStartMs; genWin >= 350 {
			return outTok, genWin, true
		}
	}
	if ttftMs > 0 && durMs > ttftMs {
		if tailWin := durMs - ttftMs; tailWin >= 350 {
			if reasonTok <= 0 {
				return outTok, tailWin, true
			}
			if vis := outTok - reasonTok; vis > 0 {
				return vis, tailWin, true
			}
		}
	}
	return outTok, durMs, false
}

func computePiDecodeTps(outTok, reasonTok, durMs, ttftMs, firstStepStartMs int64) float64 {
	tok, winMs, _ := piDecodeWindowAndTokens(outTok, reasonTok, durMs, ttftMs, firstStepStartMs)
	if tok <= 0 || winMs <= 0 {
		return 0
	}
	v := math.Round((float64(tok)/(float64(winMs)/1000.0))*10) / 10
	if v > 1500 {
		return 0
	}
	return v
}

// estimatePiUltraRefCost computes equivalent Google Gemini API standard USD cost and
// implicit-cache savings for a completed pi-ultra/* turn. Uses official flat 1M-context
// Gemini API rates (verified against @earendil-works/pi-ai google.json/google-vertex.json
// and Google AI Ultra monthly quota metering) rather than Antigravity ACP internal weights.
func estimatePiUltraRefCost(upstreamModel string, uncachedIn, cacheRead, outTok, _ int64) (costUsd, savedUsd float64) {
	if uncachedIn < 0 {
		uncachedIn = 0
	}
	if cacheRead < 0 {
		cacheRead = 0
	}
	if outTok < 0 {
		outTok = 0
	}
	key := strings.ToLower(strings.TrimSpace(upstreamModel))
	key = strings.TrimPrefix(key, "models/")
	key = strings.TrimPrefix(key, PiUltraModelPrefix)

	var inPerM, crPerM, outPerM float64
	switch key {
	case "gemini-4-carbon":
		inPerM, crPerM, outPerM = 4.0, 0.20, 20.0
	case "gemini-4-neon":
		inPerM, crPerM, outPerM = 3.0, 0.15, 15.0
	case "gemini-4-hydrogen":
		inPerM, crPerM, outPerM = 1.50, 0.075, 7.50
	case "gemini-helium", "gemini-4-helium":
		inPerM, crPerM, outPerM = 1.50, 0.075, 7.50
	case "gemini-3.5-flash-lite":
		inPerM, crPerM, outPerM = 0.30, 0.03, 2.50
	default:
		inPerM, crPerM, outPerM = 1.50, 0.075, 7.50
	}
	const perM = 1_000_000.0
	costUsd = (float64(uncachedIn)*inPerM + float64(cacheRead)*crPerM + float64(outTok)*outPerM) / perM
	if cacheRead > 0 && inPerM > crPerM {
		savedUsd = float64(cacheRead) * (inPerM - crPerM) / perM
	}
	return math.Round(costUsd*10000) / 10000, math.Round(savedUsd*10000) / 10000
}

func piUltraShortModelLabel(upstreamModel, modelID string) string {
	key := strings.ToLower(strings.TrimSpace(upstreamModel))
	if key == "" {
		key = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(modelID)), PiUltraModelPrefix)
	}
	switch key {
	case "gemini-4-neon":
		return "Gemini 4 Neon"
	case "gemini-4-carbon":
		return "Gemini 4 Carbon"
	case "gemini-4-hydrogen":
		return "Gemini 4 Hydrogen"
	case "gemini-helium", "gemini-4-helium":
		return "Gemini Helium"
	case "gemini-3.5-flash-lite":
		return "Gemini 3.5 Flash-Lite"
	default:
		if modelID != "" {
			return modelID
		}
		return upstreamModel
	}
}

type piModelAgg struct {
	modelID       string
	upstreamModel string
	modelLabel    string
	steps         int64
	errorSteps    int64
	rawIn         int64
	rawCr         int64
	outTok        int64
	thTok         int64
	costUsd       float64
	savedUsd      float64
	ttftSum       int64
	ttftCnt       int64
	durSum        int64
	decodeOutSum  int64
	decodeMsSum   int64
	steadySteps   int64
	steadyHitSum  float64
	tiers         map[string]int64
}

func aggregatePiWindow(rows []PiUltraTurnRecord, accountFilter string, cutoffMs, sinceMs int64) map[string]any {
	var (
		stepsCount   int64
		errorCount   int64
		alignedIn    int64
		alignedCr    int64
		outTok       int64
		thTok        int64
		costUsd      float64
		savedUsd     float64
		hits99       int64
		steadySteps  int64
		steadyHitSum float64
		ttftSum      int64
		ttftCnt      int64
		durSum       int64
		decodeOutSum int64
		decodeMsSum  int64
	)
	byModel := make(map[string]*piModelAgg, len(PiUltraModels))

	effCutoff := cutoffMs
	if sinceMs > effCutoff {
		effCutoff = sinceMs
	}

	for i := range rows {
		r := &rows[i]
		if effCutoff > 0 && r.TsMs < effCutoff {
			continue
		}
		if accountFilter != "" && r.AccountID != accountFilter {
			continue
		}
		if r.IsError {
			errorCount++
			continue
		}
		stepsCount++
		alignedIn += r.InputTokens
		alignedCr += r.CacheReadTokens
		outTok += r.OutputTokens
		thTok += r.ReasoningTokens
		costUsd += r.EstCostUsd
		savedUsd += r.EstSavedUsd

		totPrompt := r.InputTokens + r.CacheReadTokens
		if totPrompt > 0 {
			hitRate := float64(r.CacheReadTokens) / float64(totPrompt) * 100.0
			if hitRate >= 99.0 {
				hits99++
			}
			if r.CacheReadTokens > 0 {
				steadySteps++
				steadyHitSum += hitRate
			}
		}
		if r.TTFTMs > 0 {
			ttftSum += r.TTFTMs
			ttftCnt++
		}
		if r.DurationMs > 0 {
			durSum += r.DurationMs
			if decTok, decWin, postPrefill := piDecodeWindowAndTokens(r.OutputTokens, r.ReasoningTokens, r.DurationMs, r.TTFTMs, r.FirstStepStartMs); postPrefill && decTok > 0 && decWin >= 350 {
				if float64(decTok)/(float64(decWin)/1000.0) <= 1500 {
					decodeOutSum += decTok
					decodeMsSum += decWin
				}
			}
		}

		mid := r.ModelID
		if mid == "" {
			mid = PiUltraModelPrefix + r.UpstreamModel
		}
		ma := byModel[mid]
		if ma == nil {
			ma = &piModelAgg{
				modelID:       mid,
				upstreamModel: r.UpstreamModel,
				modelLabel:    piUltraShortModelLabel(r.UpstreamModel, mid),
				tiers:         make(map[string]int64),
			}
			byModel[mid] = ma
		}
		ma.steps++
		ma.rawIn += r.InputTokens
		ma.rawCr += r.CacheReadTokens
		ma.outTok += r.OutputTokens
		ma.thTok += r.ReasoningTokens
		ma.costUsd += r.EstCostUsd
		ma.savedUsd += r.EstSavedUsd
		if r.TTFTMs > 0 {
			ma.ttftSum += r.TTFTMs
			ma.ttftCnt++
		}
		if r.DurationMs > 0 {
			ma.durSum += r.DurationMs
			if decTok, decWin, postPrefill := piDecodeWindowAndTokens(r.OutputTokens, r.ReasoningTokens, r.DurationMs, r.TTFTMs, r.FirstStepStartMs); postPrefill && decTok > 0 && decWin >= 350 {
				if float64(decTok)/(float64(decWin)/1000.0) <= 1500 {
					ma.decodeOutSum += decTok
					ma.decodeMsSum += decWin
				}
			}
		}
		if r.CacheReadTokens > 0 && totPrompt > 0 {
			ma.steadySteps++
			ma.steadyHitSum += float64(r.CacheReadTokens) / float64(totPrompt) * 100.0
		}
		if r.ThinkingLevel != "" {
			ma.tiers[r.ThinkingLevel]++
		}
	}

	alignedHitRate := 0.0
	if alignedIn+alignedCr > 0 {
		alignedHitRate = math.Round((float64(alignedCr)/float64(alignedIn+alignedCr))*1000) / 10
	}
	steadyHitRate := 0.0
	if steadySteps > 0 {
		steadyHitRate = math.Round((steadyHitSum/float64(steadySteps))*10) / 10
	}
	avgTtftMs := int64(0)
	if ttftCnt > 0 {
		avgTtftMs = ttftSum / ttftCnt
	}
	avgTps := 0.0
	if durSum > 0 && outTok > 0 {
		avgTps = math.Round((float64(outTok)/(float64(durSum)/1000.0))*10) / 10
	}
	avgDecodeTps := 0.0
	if decodeMsSum > 0 && decodeOutSum > 0 {
		avgDecodeTps = math.Round((float64(decodeOutSum)/(float64(decodeMsSum)/1000.0))*10) / 10
	}

	modelsOut := make([]map[string]any, 0, len(PiUltraModels))
	seen := make(map[string]bool, len(PiUltraModels))
	appendModel := func(spec PiUltraModelSpec, ma *piModelAgg) {
		seen[spec.ID] = true
		if ma == nil {
			modelsOut = append(modelsOut, map[string]any{
				"modelId":       spec.ID,
				"upstreamModel": spec.UpstreamModel,
				"modelLabel":    piUltraShortModelLabel(spec.UpstreamModel, spec.ID),
				"family":        "gemini",
				"steps":         int64(0),
				"rawIn":         int64(0),
				"rawCr":         int64(0),
				"outTok":        int64(0),
				"thTok":         int64(0),
				"costUsd":       0.0,
				"savedUsd":      0.0,
				"steadySteps":   int64(0),
				"steadyHitRate": 0.0,
				"avgTtftMs":     int64(0),
				"avgTps":        0.0,
				"avgDecodeTps":  0.0,
				"tiers":         map[string]int64{},
			})
			return
		}
		mHit := 0.0
		if ma.steadySteps > 0 {
			mHit = math.Round((ma.steadyHitSum/float64(ma.steadySteps))*10) / 10
		}
		mTtft := int64(0)
		if ma.ttftCnt > 0 {
			mTtft = ma.ttftSum / ma.ttftCnt
		}
		mTps := 0.0
		if ma.durSum > 0 && ma.outTok > 0 {
			mTps = math.Round((float64(ma.outTok)/(float64(ma.durSum)/1000.0))*10) / 10
		}
		mDecode := 0.0
		if ma.decodeMsSum > 0 && ma.decodeOutSum > 0 {
			mDecode = math.Round((float64(ma.decodeOutSum)/(float64(ma.decodeMsSum)/1000.0))*10) / 10
		}
		modelsOut = append(modelsOut, map[string]any{
			"modelId":       ma.modelID,
			"upstreamModel": ma.upstreamModel,
			"modelLabel":    ma.modelLabel,
			"family":        "gemini",
			"steps":         ma.steps,
			"rawIn":         ma.rawIn,
			"rawCr":         ma.rawCr,
			"outTok":        ma.outTok,
			"thTok":         ma.thTok,
			"costUsd":       math.Round(ma.costUsd*10000) / 10000,
			"savedUsd":      math.Round(ma.savedUsd*10000) / 10000,
			"steadySteps":   ma.steadySteps,
			"steadyHitRate": mHit,
			"avgTtftMs":     mTtft,
			"avgTps":        mTps,
			"avgDecodeTps":  mDecode,
			"tiers":         ma.tiers,
		})
	}
	for _, spec := range PiUltraModels {
		appendModel(spec, byModel[spec.ID])
	}
	for id, ma := range byModel {
		if !seen[id] {
			appendModel(PiUltraModelSpec{ID: id, UpstreamModel: ma.upstreamModel}, ma)
		}
	}
	sort.SliceStable(modelsOut, func(i, j int) bool {
		ti := piMapInt64(modelsOut[i], "rawIn") + piMapInt64(modelsOut[i], "rawCr") + piMapInt64(modelsOut[i], "outTok")
		tj := piMapInt64(modelsOut[j], "rawIn") + piMapInt64(modelsOut[j], "rawCr") + piMapInt64(modelsOut[j], "outTok")
		if ti != tj {
			return ti > tj
		}
		return piMapInt64(modelsOut[i], "steps") > piMapInt64(modelsOut[j], "steps")
	})

	return map[string]any{
		"stepsCount":     stepsCount,
		"errorCount":     errorCount,
		"alignedIn":      alignedIn,
		"alignedCr":      alignedCr,
		"outTok":         outTok,
		"thTok":          thTok,
		"costUsd":        math.Round(costUsd*10000) / 10000,
		"savedUsd":       math.Round(savedUsd*10000) / 10000,
		"alignedHitRate": alignedHitRate,
		"steadySteps":    steadySteps,
		"steadyHitRate":  steadyHitRate,
		"hits99":         hits99,
		"avgTtftMs":      avgTtftMs,
		"avgTps":         avgTps,
		"avgDecodeTps":   avgDecodeTps,
		"models":         modelsOut,
	}
}

func (s *piUltraTelemetryStore) SnapshotWindowsAndRecent(accountIDs []string, now time.Time) (poolWindows map[string]any, byAccount map[string]map[string]any, recent []PiUltraTurnRecord) {
	poolWindows, byAccount, recent, _ = s.SnapshotWindowsAndRecentSince(accountIDs, nil, now)
	return poolWindows, byAccount, recent
}

// SnapshotWindowsAndRecentSince aggregates pool-wide windows across all historical turns
// while optionally scoping each per-account window to turns at or after sinceByAccountMs[id]
// (e.g., an account's LastLoginAt when an account slot was swapped in-place to a new Google login).
func (s *piUltraTelemetryStore) SnapshotWindowsAndRecentSince(accountIDs []string, sinceByAccountMs map[string]int64, now time.Time) (poolWindows map[string]any, byAccount map[string]map[string]any, recent []PiUltraTurnRecord, hasPreLoginHistory map[string]bool) {
	var rows []PiUltraTurnRecord
	if s != nil {
		s.mu.RLock()
		rows = append(rows, s.records...)
		s.mu.RUnlock()
	}

	c5h := now.Add(-5 * time.Hour).UnixMilli()
	c24h := now.Add(-24 * time.Hour).UnixMilli()
	c7d := now.Add(-7 * 24 * time.Hour).UnixMilli()

	buildAll4 := func(accFilter string, sinceMs int64) map[string]any {
		return map[string]any{
			"rolling5h": aggregatePiWindow(rows, accFilter, c5h, sinceMs),
			"last24h":   aggregatePiWindow(rows, accFilter, c24h, sinceMs),
			"rolling7d": aggregatePiWindow(rows, accFilter, c7d, sinceMs),
			"allTime":   aggregatePiWindow(rows, accFilter, 0, sinceMs),
		}
	}

	poolWindows = buildAll4("", 0)
	byAccount = make(map[string]map[string]any, len(accountIDs))
	hasPreLoginHistory = make(map[string]bool, len(accountIDs))
	if len(sinceByAccountMs) > 0 {
		for i := range rows {
			r := &rows[i]
			if sinceMs := sinceByAccountMs[r.AccountID]; sinceMs > 0 && r.TsMs < sinceMs {
				hasPreLoginHistory[r.AccountID] = true
			}
		}
	}
	for _, id := range accountIDs {
		byAccount[id] = buildAll4(id, sinceByAccountMs[id])
	}

	lim := piUltraTelemetryRecentLimit
	if len(rows) < lim {
		lim = len(rows)
	}
	recent = make([]PiUltraTurnRecord, 0, lim)
	for i := len(rows) - 1; i >= len(rows)-lim; i-- {
		recent = append(recent, rows[i])
	}
	return poolWindows, byAccount, recent, hasPreLoginHistory
}

// ListLiveWorkers snapshots resident `pi --mode rpc` subprocesses for the main dashboard.
// Lock order strictly follows p.mu -> w.mu (matching AcquireWorker/StopAll).
func (p *PiUltraWorkerPool) ListLiveWorkers(accountLabels map[string]string) ([]map[string]any, int) {
	if p == nil {
		return []map[string]any{}, 0
	}
	p.mu.Lock()
	maxW := p.maxWorkers
	workers := make([]*PiUltraWorker, 0, len(p.workers))
	for _, w := range p.workers {
		if w != nil {
			workers = append(workers, w)
		}
	}
	p.mu.Unlock()

	out := make([]map[string]any, 0, len(workers))
	for _, w := range workers {
		w.mu.Lock()
		if w.dead {
			w.mu.Unlock()
			continue
		}
		status := "IDLE"
		parkedTools := make([]string, 0, len(w.parked))
		for _, slot := range w.parked {
			if slot != nil && slot.toolName != "" {
				parkedTools = append(parkedTools, slot.toolName)
			}
		}
		sort.Strings(parkedTools)
		if len(w.parked) > 0 {
			status = "PARKED"
		} else if w.busy {
			status = "BUSY"
		}
		accID := w.accountID
		sessKey := w.sessionKey
		modelID := w.modelID
		thinking := w.thinking
		lastUsed := w.lastUsed
		workerID := w.id
		msgCount := w.lastMsgCount
		clientID := w.clientID
		clientLabel := w.clientLabel
		proto := w.protocol
		turnsCount := w.turnsCount
		sessionReuses := w.sessionReuses
		ctxTok := w.lastContextTokens
		lastHit := w.lastHitRate
		hasHit := w.hasLastHitRate
		w.mu.Unlock()

		canonModel := modelID
		if canonModel != "" && !strings.HasPrefix(canonModel, PiUltraModelPrefix) {
			canonModel = PiUltraModelPrefix + canonModel
		}
		lbl := accountLabels[accID]
		if lbl == "" {
			lbl = accID
		}
		effSessID := sessKey
		if effSessID == "" {
			effSessID = workerID
		}
		const ctxWin int64 = 1048576
		ctxPct := 0.0
		if ctxTok > 0 {
			ctxPct = math.Round((float64(ctxTok)/float64(ctxWin))*1000) / 10
		}
		lastHitStr := "N/A"
		if hasHit {
			lastHitStr = fmt.Sprintf("%.1f%%", lastHit)
		}
		out = append(out, map[string]any{
			"workerId":      workerID,
			"sessionId":     effSessID,
			"convKey":       sessKey,
			"accountId":     accID,
			"instanceId":    accID,
			"instanceLabel": lbl,
			"clientId":      clientID,
			"clientLabel":   clientLabel,
			"protocol":      proto,
			"status":        status,
			"model":         canonModel,
			"modelLabel":    piUltraShortModelLabel(modelID, canonModel),
			"family":        "gemini",
			"thoughtLevel":  thinking,
			"parkedTools":   parkedTools,
			"messageCount":  msgCount,
			"turnsCount":    turnsCount,
			"sessionReuses": sessionReuses,
			"contextTokens": ctxTok,
			"contextPct":    ctxPct,
			"lastHitRate":   lastHitStr,
			"lastUsedAt":    lastUsed.UTC().Format(time.RFC3339),
			"lastUsedMs":    lastUsed.UnixMilli(),
			"contextWindow": ctxWin,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return piMapInt64(out[i], "lastUsedMs") > piMapInt64(out[j], "lastUsedMs")
	})
	return out, maxW
}

// RecordTurn persists a completed or failed pi-ultra/* turn to telemetry.jsonl.
func (m *PiUltraManager) RecordTurn(rec PiUltraTurnRecord) {
	m.mu.RLock()
	store := m.telemetry
	if rec.AccountLabel == "" {
		if acc := m.accounts[rec.AccountID]; acc != nil {
			rec.AccountLabel = acc.Label
		}
	}
	m.mu.RUnlock()
	if store != nil {
		store.Append(rec)
	}
}

// BuildDashboardPayload returns the full main-dashboard payload for the Pi Ultra channel view
// (`GET /api/pi-ultra/dashboard`). Never blocks on upstream quota HTTP requests.
func (m *PiUltraManager) BuildDashboardPayload(forceQuota bool) map[string]any {
	if forceQuota {
		m.TriggerAsyncQuotaRefresh(true)
	} else {
		m.TriggerAsyncQuotaRefresh(false)
	}

	snap := m.StatusSnapshot()
	now := time.Now()

	m.mu.RLock()
	ids := append([]string(nil), m.order...)
	labels := make(map[string]string, len(ids))
	sinceByAccMs := make(map[string]int64, len(ids))
	for _, id := range ids {
		if acc := m.accounts[id]; acc != nil {
			labels[id] = acc.Label
			if acc.LastLoginAt > 0 {
				sinceByAccMs[id] = acc.LastLoginAt * 1000
			}
		}
	}
	store := m.telemetry
	pool := m.pool
	m.mu.RUnlock()

	poolWindows, byAccount, recent, hasPreLoginHistory := store.SnapshotWindowsAndRecentSince(ids, sinceByAccMs, now)
	liveWorkers, maxLiveWorkers := pool.ListLiveWorkers(labels)
	if maxLiveWorkers <= 0 {
		maxLiveWorkers = 8
	}

	if accs, ok := snap["accounts"].([]map[string]any); ok {
		for _, item := range accs {
			id, _ := item["id"].(string)
			if w, exists := byAccount[id]; exists {
				item["windows"] = w
				if all, ok := w["allTime"].(map[string]any); ok {
					allSteps := piMapInt64(all, "stepsCount")
					if hasPreLoginHistory[id] {
						// Slot was re-logged-in/swapped after earlier turns: scope card counters
						// to the current login epoch instead of bleeding old account totals.
						item["requestCount"] = allSteps
						item["inputTokens"] = piMapInt64(all, "alignedIn")
						item["cacheReadTokens"] = piMapInt64(all, "alignedCr")
						item["outputTokens"] = piMapInt64(all, "outTok")
						item["reasoningTokens"] = piMapInt64(all, "thTok")
						item["statsScopedSinceLogin"] = true
					} else {
						if allSteps > piMapInt64(item, "requestCount") {
							item["requestCount"] = allSteps
						}
						if v := piMapInt64(all, "alignedIn"); v > piMapInt64(item, "inputTokens") {
							item["inputTokens"] = v
						}
						if v := piMapInt64(all, "alignedCr"); v > piMapInt64(item, "cacheReadTokens") {
							item["cacheReadTokens"] = v
						}
						if v := piMapInt64(all, "outTok"); v > piMapInt64(item, "outputTokens") {
							item["outputTokens"] = v
						}
						if v := piMapInt64(all, "thTok"); v > piMapInt64(item, "reasoningTokens") {
							item["reasoningTokens"] = v
						}
					}
				}
			}
		}
	}

	snap["now"] = now.UTC().Format(time.RFC3339)
	snap["quotaRefreshing"] = m.IsAnyQuotaRefreshing()
	snap["windows"] = poolWindows
	snap["liveWorkersList"] = liveWorkers
	snap["maxLiveWorkers"] = maxLiveWorkers
	snap["recentTurns"] = recent
	return snap
}

const (
	piCacheEffWindow          = 7 * 24 * time.Hour
	piCacheEffMaxSamples      = 120
	piCacheEffMinSamples      = 8
	piCacheEffMinPromptTokens = 4000
	piCacheEffMinMultiplier   = 0.30
	piCacheEffRefHitRatio     = 0.85
)

type piAccountCacheEfficiency struct {
	Samples    int
	HitRatio   float64 // 0..1 token-weighted warm cache hit ratio
	Multiplier float64 // 0.30..1.00 quota-balanced effectiveness multiplier
	Measured   bool
}

// AccountWarmCacheEfficiency computes token-weighted warm cache efficiency per requested account
// over up to the latest piCacheEffMaxSamples eligible turns within the last 7 days.
// Cold starts (turn 1 / cacheMiss=="cold_start") and tiny prompts (<4k tokens) are excluded so
// fresh sessions do not penalize high-cache accounts. Accounts with fewer than piCacheEffMinSamples
// eligible turns return Multiplier=1.0 (Measured=false), preserving neutral probe/default behavior.
func (s *piUltraTelemetryStore) AccountWarmCacheEfficiency(accountIDs []string, sinceByAccSec map[string]int64, now time.Time) map[string]piAccountCacheEfficiency {
	out := make(map[string]piAccountCacheEfficiency, len(accountIDs))
	if len(accountIDs) == 0 {
		return out
	}
	type accAgg struct {
		samples int
		inTok   int64
		crTok   int64
		minTsMs int64
	}
	if now.IsZero() {
		now = time.Now()
	}
	cutoffMs := now.Add(-piCacheEffWindow).UnixMilli()
	aggs := make(map[string]*accAgg, len(accountIDs))
	pending := 0
	for _, id := range accountIDs {
		if id == "" {
			continue
		}
		if _, dup := aggs[id]; dup {
			continue
		}
		minTs := cutoffMs
		if sec := sinceByAccSec[id]; sec > 0 && sec*1000 > minTs {
			minTs = sec * 1000
		}
		aggs[id] = &accAgg{minTsMs: minTs}
		pending++
	}
	if s != nil && pending > 0 {
		s.mu.RLock()
		rows := s.records
		for i := len(rows) - 1; i >= 0 && pending > 0; i-- {
			r := &rows[i]
			if r.TsMs < cutoffMs {
				break
			}
			a := aggs[r.AccountID]
			if a == nil || a.samples >= piCacheEffMaxSamples {
				continue
			}
			if r.TsMs < a.minTsMs {
				continue
			}
			if r.IsError || r.CacheMiss == "cold_start" || r.TurnIndex == 1 {
				continue
			}
			totPrompt := r.InputTokens + r.CacheReadTokens
			if totPrompt < piCacheEffMinPromptTokens {
				continue
			}
			a.samples++
			a.inTok += r.InputTokens
			a.crTok += r.CacheReadTokens
			if a.samples >= piCacheEffMaxSamples {
				pending--
			}
		}
		s.mu.RUnlock()
	}

	for id, a := range aggs {
		eff := piAccountCacheEfficiency{
			Samples:    a.samples,
			Multiplier: 1.0,
		}
		tot := a.inTok + a.crTok
		if a.samples >= piCacheEffMinSamples && tot > 0 {
			ratio := float64(a.crTok) / float64(tot)
			if ratio < 0 {
				ratio = 0
			} else if ratio > 1 {
				ratio = 1
			}
			mult := piCacheEffMinMultiplier + (1.0-piCacheEffMinMultiplier)*(ratio/piCacheEffRefHitRatio)
			if mult < piCacheEffMinMultiplier {
				mult = piCacheEffMinMultiplier
			} else if mult > 1.0 {
				mult = 1.0
			}
			eff.HitRatio = ratio
			eff.Multiplier = math.Round(mult*1000) / 1000
			eff.Measured = true
		}
		out[id] = eff
	}
	return out
}
