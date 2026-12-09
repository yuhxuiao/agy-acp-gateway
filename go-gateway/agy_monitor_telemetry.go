package main

import (
	"bufio"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// agyMonitorEvent captures one upstream LLM call executed internally by agy's
// built-in pre-tool safety monitors (e.g. sir_flash_lite, severe_internal_risks_agy).
// These calls deduct directly from the account's Gemini quota pool but are not
// written into conversation SQLite `steps` / `gen_metadata`.
type agyMonitorEvent struct {
	TsSec         int64
	Monitor       string
	Model         string
	Escalated     bool
	LiteTriggered bool
	LiteFailed    bool
	TrajChars     int64
	RespChars     int64
	CostUsd       float64
}

type agyMonitorWindowSummary struct {
	Calls     int
	Escalated int
	EstUsd    float64
}

type agyMonitorFileCache struct {
	offset    int64
	size      int64
	modTimeNs int64
	events    []agyMonitorEvent
	// FIFO carry-over queue keyed by "<pid>|<monitor>" across incremental tail reads
	// so concurrent monitor calls in the same acp-worker process stay paired.
	pending map[string][]*agyMonitorEvent
}

const (
	agyMonitorScanMinInterval = 5 * time.Second
	agyMonitorBgScanInterval  = 30 * time.Second
	agyMonitorRetentionWindow = 8 * 24 * time.Hour
	agyMonitorCharsPerToken   = 3.2
	sirFlashLiteRubricChars   = 8331
	severeInternalRubricChars = 16425
	defaultMonitorRubricChars = 8000
	sirFlashLiteInPerM        = 0.10
	sirFlashLiteOutPerM       = 0.40
	severeInternalInPerM      = 0.50 // gemini-4-hydrogen-sonar
	severeInternalOutPerM     = 2.50
	maxAgyMonitorLogLineBytes = 256 * 1024
)

type agyMonitorRetainedSummary struct {
	logDir       string
	updatedAt    time.Time
	has5h        bool
	sum5h        agyMonitorWindowSummary
	sum5hAtQuota agyMonitorWindowSummary
	hasWeekly    bool
	sumWeekly    agyMonitorWindowSummary
	sumWkAtQuota agyMonitorWindowSummary
	hasAtQuota   bool
}

var (
	// Lock order: agyMonitorScanMu -> agyMonitorCacheMu.
	// agyMonitorScanMu serializes disk scans; agyMonitorCacheMu only protects fast in-memory snapshot reads/writes
	// so HTTP dashboard handlers never block on multi-hundred-MB log scans.
	agyMonitorScanMu       sync.Mutex
	agyMonitorCacheMu      sync.Mutex
	agyMonitorCacheDir     string
	agyMonitorLastScanAt   time.Time
	agyMonitorScanRunning  bool
	agyMonitorFilesByPath  = make(map[string]*agyMonitorFileCache)
	agyMonitorCachedEvents []agyMonitorEvent
	agyMonitorSummaryCache agyMonitorRetainedSummary
)

func resetAgyMonitorCacheForTest() {
	agyMonitorScanMu.Lock()
	defer agyMonitorScanMu.Unlock()
	agyMonitorCacheMu.Lock()
	agyMonitorCacheDir = ""
	agyMonitorLastScanAt = time.Time{}
	agyMonitorScanRunning = false
	agyMonitorFilesByPath = make(map[string]*agyMonitorFileCache)
	agyMonitorCachedEvents = nil
	agyMonitorSummaryCache = agyMonitorRetainedSummary{}
	agyMonitorCacheMu.Unlock()
}

// EvictAgyMonitorRawEventsCache releases 8-day raw monitor event slices and per-file event buffers
// while preserving the lightweight window aggregate summary (~64B) for instant rebuild/fallback.
func EvictAgyMonitorRawEventsCache() bool {
	if !agyMonitorScanMu.TryLock() {
		return false
	}
	defer agyMonitorScanMu.Unlock()
	agyMonitorCacheMu.Lock()
	defer agyMonitorCacheMu.Unlock()
	if len(agyMonitorCachedEvents) == 0 && len(agyMonitorFilesByPath) == 0 {
		return false
	}
	agyMonitorCachedEvents = nil
	agyMonitorFilesByPath = make(map[string]*agyMonitorFileCache)
	agyMonitorLastScanAt = time.Time{}
	return true
}

func agyMonitorLogDir() string {
	if strings.TrimSpace(PureApiHome) == "" {
		return ""
	}
	return filepath.Join(PureApiHome, "antigravity-cli", "log")
}

func isEscalatedMonitor(monitorName, modelName string) bool {
	lm := strings.ToLower(strings.TrimSpace(monitorName))
	lmod := strings.ToLower(strings.TrimSpace(modelName))
	if strings.Contains(lm, "severe_internal_risks") {
		return true
	}
	if lmod != "" && !strings.Contains(lmod, "flash_lite") && !strings.Contains(lmod, "flash-lite") {
		return true
	}
	return false
}

func estimateAgyMonitorCallUsd(monitorName, modelName string, trajChars, respChars int64) float64 {
	if trajChars < 0 {
		trajChars = 0
	}
	if respChars < 0 {
		respChars = 0
	}
	lm := strings.ToLower(strings.TrimSpace(monitorName))
	lmod := strings.ToLower(strings.TrimSpace(modelName))

	rubric := int64(defaultMonitorRubricChars)
	inPerM := sirFlashLiteInPerM
	outPerM := sirFlashLiteOutPerM

	switch {
	case strings.Contains(lmod, "carbon"):
		rubric = severeInternalRubricChars
		inPerM, outPerM = 4.0, 20.0
	case strings.Contains(lmod, "argon"):
		rubric = severeInternalRubricChars
		inPerM, outPerM = 2.0, 10.0
	case strings.Contains(lmod, "neon"):
		rubric = severeInternalRubricChars
		inPerM, outPerM = 1.0, 5.0
	case strings.Contains(lmod, "hydrogen") || strings.Contains(lm, "severe_internal_risks"):
		rubric = severeInternalRubricChars
		inPerM, outPerM = severeInternalInPerM, severeInternalOutPerM
	case strings.Contains(lmod, "flash_lite") || strings.Contains(lmod, "flash-lite") || strings.Contains(lm, "flash_lite"):
		rubric = sirFlashLiteRubricChars
		inPerM, outPerM = sirFlashLiteInPerM, sirFlashLiteOutPerM
	case strings.Contains(lmod, "flash"):
		rubric = sirFlashLiteRubricChars
		inPerM, outPerM = 0.25, 1.25
	}

	inTok := float64(trajChars+rubric) / agyMonitorCharsPerToken
	outTok := float64(respChars) / agyMonitorCharsPerToken
	return (inTok*inPerM + outTok*outPerM) / 1e6
}

// parseAgyWorkerFileDate extracts (year, month) from filenames like
// `acp-worker-20261124_160808-21974.log`, falling back to fallbackTime.
func parseAgyWorkerFileDate(baseName string, fallbackTime time.Time) (int, time.Month) {
	if idx := strings.Index(baseName, "acp-worker-"); idx >= 0 {
		rest := baseName[idx+len("acp-worker-"):]
		if len(rest) >= 8 {
			y, errY := strconv.Atoi(rest[0:4])
			m, errM := strconv.Atoi(rest[4:6])
			if errY == nil && errM == nil && y >= 2020 && y <= 2100 && m >= 1 && m <= 12 {
				return y, time.Month(m)
			}
		}
	}
	return fallbackTime.Year(), fallbackTime.Month()
}

// parseGlogHeaderTime parses a glog prefix `I1124 16:08:30.193634   814 file.go:630] ...`
// returning sub-second time.Time (microsecond/nanosecond precision using fileYear/fileMonth + loc)
// and thread/goroutine ID.
func parseGlogHeaderTime(line []byte, fileYear int, fileMonth time.Month, loc *time.Location) (time.Time, string, bool) {
	// Minimum: "I1124 16:08:30.193634 1 " -> len >= 22
	if len(line) < 22 {
		return time.Time{}, "", false
	}
	switch line[0] {
	case 'I', 'W', 'E', 'F':
	default:
		return time.Time{}, "", false
	}
	if line[5] != ' ' || line[8] != ':' || line[11] != ':' {
		return time.Time{}, "", false
	}
	mo, err1 := strconv.Atoi(string(line[1:3]))
	dy, err2 := strconv.Atoi(string(line[3:5]))
	hr, err3 := strconv.Atoi(string(line[6:8]))
	mn, err4 := strconv.Atoi(string(line[9:11]))
	sc, err5 := strconv.Atoi(string(line[12:14]))
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil {
		return time.Time{}, "", false
	}
	if mo < 1 || mo > 12 || dy < 1 || dy > 31 || hr > 23 || mn > 59 || sc > 59 {
		return time.Time{}, "", false
	}
	yr := fileYear
	if fileMonth == time.December && time.Month(mo) == time.January {
		yr++
	} else if fileMonth == time.January && time.Month(mo) == time.December {
		yr--
	}
	if loc == nil {
		loc = time.Local
	}

	// Parse fractional seconds (e.g. .193634 -> 193634000 ns) and advance to whitespace.
	i := 14
	nsec := 0
	if i < len(line) && line[i] == '.' {
		i++
		scale := 100000000
		digits := 0
		for i < len(line) && line[i] >= '0' && line[i] <= '9' {
			if scale > 0 {
				nsec += int(line[i]-'0') * scale
				scale /= 10
			}
			digits++
			i++
		}
		if digits == 0 {
			return time.Time{}, "", false
		}
	}
	if i >= len(line) || line[i] != ' ' {
		return time.Time{}, "", false
	}
	for i < len(line) && line[i] == ' ' {
		i++
	}
	tidStart := i
	for i < len(line) && line[i] != ' ' {
		i++
	}
	tid := ""
	if i > tidStart {
		tid = string(line[tidStart:i])
	}
	return time.Date(yr, time.Month(mo), dy, hr, mn, sc, nsec, loc), tid, true
}

// parseGlogHeader parses a glog prefix `I1124 16:08:30.193634   814 file.go:630] ...`
// returning unix timestamp (using fileYear/fileMonth + loc) and thread/goroutine ID.
func parseGlogHeader(line []byte, fileYear int, fileMonth time.Month, loc *time.Location) (int64, string, bool) {
	t, tid, ok := parseGlogHeaderTime(line, fileYear, fileMonth, loc)
	if !ok {
		return 0, "", false
	}
	return t.Unix(), tid, true
}

var (
	markerLLMMonitor    = []byte("LLM Monitor ")
	markerTrajFormatted = ": Trajectory formatted, length: "
	markerCallingLLM    = ": Calling LLM (model: "
	markerRespReceived  = ": LLM response received, length: "
)

func parseAgyMonitorLogLine(raw []byte, fileYear int, fileMonth time.Month, loc *time.Location, entry *agyMonitorFileCache) {
	if bytes.Contains(raw, markerLiteFinished) {
		ts, tid, ok := parseGlogHeader(raw, fileYear, fileMonth, loc)
		if !ok {
			return
		}
		healthy := isHealthyMonitorFinishLine(raw)
		isTriggered := healthy && bytes.Contains(raw, markerLiteTriggeredTrue)
		isFailed := !healthy
		if !isTriggered && !isFailed {
			return
		}
		key := tid + "|sir_flash_lite"
		if isFailed {
			if q := entry.pending[key]; len(q) > 0 {
				for j, cur := range q {
					if cur != nil && !cur.LiteTriggered && !cur.LiteFailed {
						cur.LiteFailed = true
						cur.Escalated = isEscalatedMonitor(cur.Monitor, cur.Model)
						cur.CostUsd = estimateAgyMonitorCallUsd(cur.Monitor, cur.Model, cur.TrajChars, cur.RespChars)
						entry.events = append(entry.events, *cur)
						if len(q) == 1 {
							delete(entry.pending, key)
						} else {
							entry.pending[key] = append(q[:j], q[j+1:]...)
						}
						return
					}
				}
			}
			for i := len(entry.events) - 1; i >= 0; i-- {
				ev := &entry.events[i]
				if strings.EqualFold(ev.Monitor, "sir_flash_lite") && !ev.LiteTriggered && !ev.LiteFailed {
					diff := ts - ev.TsSec
					if diff < -5 || diff > 120 {
						break
					}
					ev.LiteFailed = true
					return
				}
			}
			return
		}
		for i := len(entry.events) - 1; i >= 0; i-- {
			ev := &entry.events[i]
			if strings.EqualFold(ev.Monitor, "sir_flash_lite") && !ev.LiteTriggered && !ev.LiteFailed {
				diff := ts - ev.TsSec
				if diff < -5 || diff > 120 {
					break
				}
				ev.LiteTriggered = true
				return
			}
		}
		if q := entry.pending[key]; len(q) > 0 {
			for _, cur := range q {
				if cur != nil && !cur.LiteTriggered && !cur.LiteFailed {
					cur.LiteTriggered = true
					return
				}
			}
		}
		return
	}
	pos := bytes.Index(raw, markerLLMMonitor)
	if pos < 0 {
		return
	}
	ts, tid, ok := parseGlogHeader(raw, fileYear, fileMonth, loc)
	if !ok {
		return
	}
	rest := string(raw[pos+len(markerLLMMonitor):])
	colon := strings.IndexByte(rest, ':')
	if colon <= 0 {
		return
	}
	monName := strings.TrimSpace(rest[:colon])
	if monName == "" {
		return
	}
	key := tid + "|" + monName

	if idx := strings.Index(rest, markerTrajFormatted); idx >= 0 {
		numStr := strings.TrimSpace(rest[idx+len(markerTrajFormatted):])
		if sp := strings.IndexAny(numStr, " \t\r\n,;)"); sp >= 0 {
			numStr = numStr[:sp]
		}
		trajChars, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil || trajChars < 0 {
			return
		}
		// Flush stale head items (>120s old, e.g. failed/aborted calls without a response line)
		// while keeping active concurrent calls in FIFO order.
		q := entry.pending[key]
		keep := 0
		for keep < len(q) && q[keep] != nil && ts-q[keep].TsSec > 120 {
			prev := q[keep]
			prev.Escalated = isEscalatedMonitor(prev.Monitor, prev.Model)
			prev.CostUsd = estimateAgyMonitorCallUsd(prev.Monitor, prev.Model, prev.TrajChars, prev.RespChars)
			entry.events = append(entry.events, *prev)
			keep++
		}
		q = append(q[keep:], &agyMonitorEvent{
			TsSec:     ts,
			Monitor:   monName,
			TrajChars: trajChars,
		})
		entry.pending[key] = q
		return
	}

	if idx := strings.Index(rest, markerCallingLLM); idx >= 0 {
		modStr := rest[idx+len(markerCallingLLM):]
		if end := strings.IndexByte(modStr, ')'); end >= 0 {
			modStr = strings.TrimSpace(modStr[:end])
		} else {
			modStr = strings.TrimSpace(modStr)
		}
		q := entry.pending[key]
		matched := false
		for _, cur := range q {
			if cur != nil && cur.Model == "" {
				cur.Model = modStr
				matched = true
				break
			}
		}
		if !matched {
			entry.pending[key] = append(q, &agyMonitorEvent{
				TsSec:   ts,
				Monitor: monName,
				Model:   modStr,
			})
		}
		return
	}

	if idx := strings.Index(rest, markerRespReceived); idx >= 0 {
		numStr := strings.TrimSpace(rest[idx+len(markerRespReceived):])
		if sp := strings.IndexAny(numStr, " \t\r\n,;)"); sp >= 0 {
			numStr = numStr[:sp]
		}
		respChars, err := strconv.ParseInt(numStr, 10, 64)
		if err != nil || respChars < 0 {
			respChars = 0
		}
		q := entry.pending[key]
		if len(q) > 0 && q[0] != nil {
			cur := q[0]
			cur.RespChars = respChars
			cur.Escalated = isEscalatedMonitor(cur.Monitor, cur.Model)
			cur.CostUsd = estimateAgyMonitorCallUsd(cur.Monitor, cur.Model, cur.TrajChars, cur.RespChars)
			entry.events = append(entry.events, *cur)
			if len(q) == 1 {
				delete(entry.pending, key)
			} else {
				entry.pending[key] = q[1:]
			}
		}
	}
}

func parseAgyMonitorLogChunk(r io.Reader, fileYear int, fileMonth time.Month, loc *time.Location, entry *agyMonitorFileCache) {
	if entry.pending == nil {
		entry.pending = make(map[string][]*agyMonitorEvent)
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 32*1024), maxAgyMonitorLogLineBytes)
	for sc.Scan() {
		parseAgyMonitorLogLine(sc.Bytes(), fileYear, fileMonth, loc, entry)
	}
}

// parseAgyMonitorLogFileStream streams complete '\n'-terminated lines from r using a single reusable
// bufio.Reader (zero whole-file io.ReadAll heap spikes under GOMEMLIMIT) and returns the exact byte count
// consumed so concurrent writers never split a partial trailing line.
func parseAgyMonitorLogFileStream(br *bufio.Reader, fileYear int, fileMonth time.Month, loc *time.Location, entry *agyMonitorFileCache) int64 {
	if entry.pending == nil {
		entry.pending = make(map[string][]*agyMonitorEvent)
	}
	var consumed int64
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
			parseAgyMonitorLogLine(line, fileYear, fileMonth, loc, entry)
			continue
		}
		if err == bufio.ErrBufferFull {
			// Assemble a long line across buffer fills up to maxAgyMonitorLogLineBytes.
			overflow = append(overflow[:0], frag...)
			lineBytes := int64(len(frag))
			tooLong := len(overflow) > maxAgyMonitorLogLineBytes
			completed := false
			for {
				more, err2 := br.ReadSlice('\n')
				lineBytes += int64(len(more))
				if !tooLong {
					if len(overflow)+len(more) <= maxAgyMonitorLogLineBytes {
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
				// Partial trailing line without newline; leave offset before this line for next scan.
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
				parseAgyMonitorLogLine(line, fileYear, fileMonth, loc, entry)
			}
			continue
		}
		// io.EOF (with or without partial bytes) or read error: do not advance past an incomplete trailing line.
		break
	}
	return consumed
}

// collectAgyMonitorEventsFromDir incrementally reads recent `acp-worker-*.log` files
// from logDir (within agyMonitorRetentionWindow of now) and returns all parsed monitor calls.
func collectAgyMonitorEventsFromDir(logDir string, now time.Time, loc *time.Location, force bool) []agyMonitorEvent {
	if strings.TrimSpace(logDir) == "" {
		return nil
	}
	if loc == nil {
		loc = time.Local
	}

	agyMonitorScanMu.Lock()
	defer agyMonitorScanMu.Unlock()

	agyMonitorCacheMu.Lock()
	if agyMonitorCacheDir != logDir {
		agyMonitorCacheDir = logDir
		agyMonitorLastScanAt = time.Time{}
		agyMonitorFilesByPath = make(map[string]*agyMonitorFileCache)
		agyMonitorCachedEvents = nil
	}
	if !force && !agyMonitorLastScanAt.IsZero() && now.Sub(agyMonitorLastScanAt) < agyMonitorScanMinInterval {
		cached := agyMonitorCachedEvents
		agyMonitorCacheMu.Unlock()
		return cached
	}
	agyMonitorLastScanAt = now
	agyMonitorCacheMu.Unlock()

	entries, err := os.ReadDir(logDir)
	if err != nil {
		agyMonitorFilesByPath = make(map[string]*agyMonitorFileCache)
		agyMonitorCacheMu.Lock()
		agyMonitorCachedEvents = nil
		agyMonitorCacheMu.Unlock()
		return nil
	}

	cutoff := now.Add(-agyMonitorRetentionWindow)
	seen := make(map[string]bool, len(entries))
	anyChanged := false
	br := bufio.NewReaderSize(nil, 64*1024)

	for _, de := range entries {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasPrefix(name, "acp-worker-") || !strings.HasSuffix(name, ".log") {
			continue
		}
		info, errInfo := de.Info()
		if errInfo != nil || info.Size() == 0 {
			continue
		}
		if info.ModTime().Before(cutoff) {
			continue
		}
		fullPath := filepath.Join(logDir, name)
		seen[fullPath] = true

		curSize := info.Size()
		curMtime := info.ModTime().UnixNano()
		cached := agyMonitorFilesByPath[fullPath]
		if cached != nil && cached.size == curSize && cached.modTimeNs == curMtime {
			continue
		}

		anyChanged = true
		f, errOpen := os.Open(fullPath)
		if errOpen != nil {
			continue
		}
		fileYear, fileMonth := parseAgyWorkerFileDate(name, info.ModTime().In(loc))
		var target *agyMonitorFileCache
		var startOff int64
		if cached != nil && curSize >= cached.offset && curSize >= cached.size {
			target = cached
			startOff = cached.offset
		} else {
			target = &agyMonitorFileCache{
				pending: make(map[string][]*agyMonitorEvent),
			}
			agyMonitorFilesByPath[fullPath] = target
		}
		if startOff > 0 {
			if _, errSeek := f.Seek(startOff, io.SeekStart); errSeek != nil {
				_ = f.Close()
				continue
			}
		}
		br.Reset(f)
		consumed := parseAgyMonitorLogFileStream(br, fileYear, fileMonth, loc, target)
		_ = f.Close()
		if consumed > 0 {
			target.offset = startOff + consumed
		}
		target.size = max(curSize, target.offset)
		target.modTimeNs = curMtime
	}

	for p := range agyMonitorFilesByPath {
		if !seen[p] {
			delete(agyMonitorFilesByPath, p)
			anyChanged = true
		}
	}

	agyMonitorCacheMu.Lock()
	if !anyChanged && agyMonitorCachedEvents != nil {
		cached := agyMonitorCachedEvents
		agyMonitorCacheMu.Unlock()
		return cached
	}
	agyMonitorCacheMu.Unlock()

	minTs := cutoff.Unix()
	total := 0
	for _, fc := range agyMonitorFilesByPath {
		total += len(fc.events)
		for _, q := range fc.pending {
			total += len(q)
		}
	}
	out := make([]agyMonitorEvent, 0, total)
	for _, fc := range agyMonitorFilesByPath {
		for _, ev := range fc.events {
			if ev.TsSec >= minTs {
				out = append(out, ev)
			}
		}
		// Include in-flight or errored calls that emitted Trajectory formatted / Calling LLM
		// without a subsequent "LLM response received" line.
		for _, q := range fc.pending {
			for _, pend := range q {
				if pend != nil && pend.TsSec >= minTs {
					cp := *pend
					cp.Escalated = isEscalatedMonitor(cp.Monitor, cp.Model)
					cp.CostUsd = estimateAgyMonitorCallUsd(cp.Monitor, cp.Model, cp.TrajChars, cp.RespChars)
					out = append(out, cp)
				}
			}
		}
	}
	agyMonitorCacheMu.Lock()
	agyMonitorCachedEvents = out
	agyMonitorCacheMu.Unlock()
	return out
}

// collectAgyMonitorEventsNonBlocking returns the cached monitor events immediately without blocking
// HTTP /api/dashboard handlers on multi-hundred-file disk scans, refreshing asynchronously in a
// singleflight background goroutine when cold, stale, or forced. Unit tests run synchronously.
func collectAgyMonitorEventsNonBlocking(logDir string, now time.Time, loc *time.Location, force bool) []agyMonitorEvent {
	if strings.TrimSpace(logDir) == "" {
		return nil
	}
	if testing.Testing() {
		return collectAgyMonitorEventsFromDir(logDir, now, loc, force)
	}
	if loc == nil {
		loc = time.Local
	}
	agyMonitorCacheMu.Lock()
	dirChanged := agyMonitorCacheDir != logDir
	cached := agyMonitorCachedEvents
	if dirChanged {
		cached = nil
	}
	needRefresh := dirChanged || force || agyMonitorLastScanAt.IsZero() || now.Sub(agyMonitorLastScanAt) >= agyMonitorBgScanInterval
	if needRefresh && !agyMonitorScanRunning {
		agyMonitorScanRunning = true
		go func(dir string, scanTime time.Time, scanLoc *time.Location, forceScan bool) {
			defer func() {
				agyMonitorCacheMu.Lock()
				agyMonitorScanRunning = false
				agyMonitorCacheMu.Unlock()
			}()
			_ = collectAgyMonitorEventsFromDir(dir, scanTime, scanLoc, forceScan)
		}(logDir, now, loc, true)
	}
	agyMonitorCacheMu.Unlock()
	return cached
}

func summarizeAgyMonitorEvents(events []agyMonitorEvent, hasValidReset bool, effectiveStart, hardFloor int64, idle bool, readUnix int64) (live agyMonitorWindowSummary, atQuota agyMonitorWindowSummary) {
	minTs := effectiveStart - quotaWindowStartSkewSec
	if hardFloor > minTs {
		minTs = hardFloor
	}
	for _, ev := range events {
		inWin := false
		if idle {
			inWin = readUnix > 0 && ev.TsSec > readUnix
		} else if hasValidReset {
			inWin = ev.TsSec >= minTs
		} else {
			inWin = ev.TsSec >= effectiveStart
		}
		if !inWin {
			continue
		}
		live.Calls++
		if ev.Escalated {
			live.Escalated++
		}
		live.EstUsd += ev.CostUsd
		if readUnix <= 0 || ev.TsSec <= readUnix+quotaStepUpperSkewSec {
			atQuota.Calls++
			if ev.Escalated {
				atQuota.Escalated++
			}
			atQuota.EstUsd += ev.CostUsd
		}
	}
	live.EstUsd = roundTo(live.EstUsd, 2)
	atQuota.EstUsd = roundTo(atQuota.EstUsd, 2)
	return live, atQuota
}

// evaluateStickyEscalationFromEvents checks parsed monitor telemetry events for >=3
// severe_internal_risks_agy calls within 10 minutes (agy#1886 c2) even when 0 429 trips
// occurred, updating monitor sticky escalation state and emitting a throttled warning.
func evaluateStickyEscalationFromEvents(accountID string, events []agyMonitorEvent, now time.Time) int {
	if len(events) == 0 {
		return 0
	}
	if now.IsZero() {
		now = time.Now()
	}
	bootAt := getMonitorProcessStartAt()
	bootSec := int64(0)
	if !bootAt.IsZero() {
		bootSec = bootAt.Unix()
	}
	minSec := now.Add(-monitorStickyEscalationWindow).Unix()
	maxSec := now.Add(time.Minute).Unix()
	count := 0
	postBootCount := 0
	liteRiskTriggered := 0
	liteFailed := 0
	var lastSec int64
	for _, ev := range events {
		if ev.TsSec < minSec || ev.TsSec > maxSec {
			continue
		}
		monLower := strings.ToLower(strings.TrimSpace(ev.Monitor))
		if strings.Contains(monLower, "severe_internal_risks") {
			count++
			if bootAt.IsZero() || ev.TsSec >= bootSec {
				postBootCount++
			}
			if ev.TsSec > lastSec {
				lastSec = ev.TsSec
			}
		} else if strings.Contains(monLower, "sir_flash_lite") {
			if ev.LiteTriggered {
				liteRiskTriggered++
			} else if ev.LiteFailed {
				liteFailed++
			}
		}
	}
	if count > 0 {
		unbackedSevere := count - liteRiskTriggered
		if unbackedSevere < 0 {
			unbackedSevere = 0
		}
		failedBacked := count
		if liteFailed < failedBacked {
			failedBacked = liteFailed
		}
		effectiveSevere := unbackedSevere
		if failedBacked > effectiveSevere {
			effectiveSevere = failedBacked
		}
		tripped := !MonitorTripUntil(accountID, now).IsZero()
		recordMonitorStickyEscalationWithContext(accountID, count, effectiveSevere, postBootCount, time.Unix(lastSec, 0), now, tripped)
	}
	return count
}

// attachAgyMonitorQuotaDeduction enriches quota.Deduction with estimated hidden LLM
// safety-monitor spend (sir_flash_lite / severe_internal_risks_agy) sliced to the
// exact official Gemini 5h and weekly windows.
func attachAgyMonitorQuotaDeduction(quota *QuotaSnapshot, logDir string, now time.Time, loc *time.Location, force bool) {
	if quota == nil || quota.Deduction == nil || quota.GeminiPool == nil || strings.TrimSpace(logDir) == "" {
		return
	}
	if quota.GeminiPool.State != QuotaStateKnown && quota.GeminiPool.State != QuotaStateStale {
		return
	}
	geminiGroup := findGroup(quota.Groups, reGeminiModelsGroup)
	if geminiGroup == nil {
		geminiGroup = findGroup(quota.Groups, reGeminiFallbackGroup)
	}
	if geminiGroup == nil {
		return
	}
	b5h := findBucket(geminiGroup, "5h")
	bWeekly := findBucket(geminiGroup, "weekly")
	if b5h == nil && bWeekly == nil {
		return
	}

	events := collectAgyMonitorEventsNonBlocking(logDir, now, loc, force)
	if len(events) == 0 {
		if !testing.Testing() {
			agyMonitorCacheMu.Lock()
			ret := agyMonitorSummaryCache
			agyMonitorCacheMu.Unlock()
			if ret.logDir == logDir && !ret.updatedAt.IsZero() && now.Sub(ret.updatedAt) < 15*time.Minute {
				if b5h != nil && ret.has5h {
					quota.Deduction.MonitorCalls5h = ret.sum5h.Calls
					quota.Deduction.MonitorEscalated5h = ret.sum5h.Escalated
					quota.Deduction.MonitorEst5hUsd = ret.sum5h.EstUsd
					if ret.hasAtQuota {
						quota.Deduction.monitorEst5hAtQuotaUsd = ret.sum5hAtQuota.EstUsd
						quota.Deduction.hasMonitorAtQuota = true
					}
				}
				if bWeekly != nil && ret.hasWeekly {
					quota.Deduction.MonitorCallsWeekly = ret.sumWeekly.Calls
					quota.Deduction.MonitorEscalatedWeekly = ret.sumWeekly.Escalated
					quota.Deduction.MonitorEstWeeklyUsd = ret.sumWeekly.EstUsd
					if ret.hasAtQuota {
						quota.Deduction.monitorEstWeeklyAtQuotaUsd = ret.sumWkAtQuota.EstUsd
						quota.Deduction.hasMonitorAtQuota = true
					}
				}
			}
		}
		return
	}
	acctScope := currentProcessAccountID()
	if isChildAccountWorker() || !isMonitorTripWatcherRunning() {
		evaluateStickyEscalationFromEvents(acctScope, events, now)
	}

	nowSec := now.Unix()
	var readUnix int64
	if rt, err := time.Parse(time.RFC3339, quota.UpdatedAt); err == nil {
		readUnix = rt.Unix()
	}
	ret := agyMonitorRetainedSummary{
		logDir:     logDir,
		updatedAt:  now,
		hasAtQuota: readUnix > 0,
	}
	if b5h != nil {
		idle5h := quotaWindowIdle(b5h, quota.UpdatedAt, 5*time.Hour)
		start5hSec, hardFloor5h := resolveEffectiveWindowStart(acctScope, "gemini", "5h", b5h, nowSec, 5*3600, readUnix, idle5h)
		s5, s5AtQuota := summarizeAgyMonitorEvents(events, hasValidBucketResetTime(b5h), start5hSec, hardFloor5h, idle5h, readUnix)
		quota.Deduction.MonitorCalls5h = s5.Calls
		quota.Deduction.MonitorEscalated5h = s5.Escalated
		quota.Deduction.MonitorEst5hUsd = s5.EstUsd
		if readUnix > 0 {
			quota.Deduction.monitorEst5hAtQuotaUsd = s5AtQuota.EstUsd
			quota.Deduction.hasMonitorAtQuota = true
		}
		ret.has5h = true
		ret.sum5h = s5
		ret.sum5hAtQuota = s5AtQuota
		SyncMonitorBudgetFromQuota(acctScope, quota, now)
	}
	if bWeekly != nil {
		idleWeekly := quotaWindowIdle(bWeekly, quota.UpdatedAt, 7*24*time.Hour)
		startWeeklySec, hardFloorWeekly := resolveEffectiveWindowStart(acctScope, "gemini", "weekly", bWeekly, nowSec, 7*86400, readUnix, idleWeekly)
		sw, swAtQuota := summarizeAgyMonitorEvents(events, hasValidBucketResetTime(bWeekly), startWeeklySec, hardFloorWeekly, idleWeekly, readUnix)
		quota.Deduction.MonitorCallsWeekly = sw.Calls
		quota.Deduction.MonitorEscalatedWeekly = sw.Escalated
		quota.Deduction.MonitorEstWeeklyUsd = sw.EstUsd
		if readUnix > 0 {
			quota.Deduction.monitorEstWeeklyAtQuotaUsd = swAtQuota.EstUsd
			quota.Deduction.hasMonitorAtQuota = true
		}
		ret.hasWeekly = true
		ret.sumWeekly = sw
		ret.sumWkAtQuota = swAtQuota
	}
	agyMonitorCacheMu.Lock()
	agyMonitorSummaryCache = ret
	agyMonitorCacheMu.Unlock()
}
