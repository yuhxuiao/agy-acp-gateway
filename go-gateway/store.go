package main

import (
	"bytes"
	"compress/gzip"
	"container/list"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"hash/maphash"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
	gwstore "agy-acp-gateway-go/internal/store"
)

var _ gwstore.SessionStore = (*StateStore)(nil)

const (
	currentAppForkDedupVer      = 1
	maxPendingSessionSnapshots  = 256
	asyncSnapshotCoalesceDelay  = 10 * time.Millisecond
	casBlobThresholdBytes       = 512
	maxBlobCASDecompressedBytes = 16 << 20 // 16 MiB bounded gunzip guard
	maxPooledCASBufferCap       = 1 << 20  // 1 MiB cap for pooled compress buffers
	blobCASReadCacheMaxEntries  = 64
	blobCASReadCacheMaxBytes    = 8 << 20 // 8 MiB decompressed LRU budget
	blobCASRefTouchIntervalMs   = 60_000
	blobCASGCSafetyMargin       = 5 * time.Minute
	compactMinRetentionDays     = 7
	incrementalVacuumPages      = 2000
)

// autoVacuumMigrateMinBytes gates the one-time boot VACUUM migration on existing legacy DBs.
// Default is 24 MiB; tests may adjust this threshold to exercise the migration path cheaply.
var autoVacuumMigrateMinBytes int64 = 24 * 1024 * 1024

var (
	casSHA256Pool = sync.Pool{
		New: func() any { return sha256.New() },
	}
	casGzipBufPool = sync.Pool{
		New: func() any { return bytes.NewBuffer(make([]byte, 0, 4096)) },
	}
	casGzipWriterPool = sync.Pool{
		New: func() any {
			w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
			return w
		},
	}
	casGzipReaderPool sync.Pool
)

func sha256HexString(s string) string {
	h := casSHA256Pool.Get().(hash.Hash)
	h.Reset()
	_, _ = io.WriteString(h, s)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	casSHA256Pool.Put(h)
	return hex.EncodeToString(sum[:])
}

func compressBlobCAS(raw string) ([]byte, error) {
	buf := casGzipBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	gz := casGzipWriterPool.Get().(*gzip.Writer)
	gz.Reset(buf)
	_, wErr := io.WriteString(gz, raw)
	cErr := gz.Close()
	casGzipWriterPool.Put(gz)
	var out []byte
	if wErr == nil && cErr == nil {
		out = make([]byte, buf.Len())
		copy(out, buf.Bytes())
	}
	if buf.Cap() <= maxPooledCASBufferCap {
		buf.Reset()
		casGzipBufPool.Put(buf)
	}
	if wErr != nil {
		return nil, wErr
	}
	if cErr != nil {
		return nil, cErr
	}
	return out, nil
}

func decompressBlobCAS(zblob []byte) (string, error) {
	if len(zblob) == 0 {
		return "", nil
	}
	br := bytes.NewReader(zblob)
	var gz *gzip.Reader
	var err error
	if pooled := casGzipReaderPool.Get(); pooled != nil {
		gz = pooled.(*gzip.Reader)
		err = gz.Reset(br)
	} else {
		gz, err = gzip.NewReader(br)
	}
	if err != nil {
		return "", err
	}
	defer func() {
		_ = gz.Close()
		casGzipReaderPool.Put(gz)
	}()
	limited := io.LimitReader(gz, maxBlobCASDecompressedBytes+1)
	raw, err := io.ReadAll(limited)
	if err != nil {
		return "", err
	}
	if len(raw) > maxBlobCASDecompressedBytes {
		return "", fmt.Errorf("blob_cas entry exceeds max decompressed size (%d bytes)", maxBlobCASDecompressedBytes)
	}
	return string(raw), nil
}

type blobCASCacheEntry struct {
	sha256 string
	val    string
}

type blobCASCache struct {
	mu       sync.Mutex
	maxItems int
	maxBytes int
	curBytes int
	ll       *list.List
	items    map[string]*list.Element
}

func newBlobCASCache(maxItems, maxBytes int) *blobCASCache {
	return &blobCASCache{
		maxItems: maxItems,
		maxBytes: maxBytes,
		ll:       list.New(),
		items:    make(map[string]*list.Element, maxItems),
	}
}

func (c *blobCASCache) Get(key string) (string, bool) {
	if c == nil || key == "" {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		c.ll.MoveToFront(el)
		return el.Value.(*blobCASCacheEntry).val, true
	}
	return "", false
}

func (c *blobCASCache) Put(key, val string) {
	if c == nil || key == "" || len(val) > c.maxBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.items[key]; ok {
		ent := el.Value.(*blobCASCacheEntry)
		c.curBytes += len(val) - len(ent.val)
		ent.val = val
		c.ll.MoveToFront(el)
	} else {
		ent := &blobCASCacheEntry{sha256: key, val: val}
		el := c.ll.PushFront(ent)
		c.items[key] = el
		c.curBytes += len(val)
	}
	for (c.ll.Len() > c.maxItems || c.curBytes > c.maxBytes) && c.ll.Len() > 0 {
		back := c.ll.Back()
		if back == nil {
			break
		}
		c.ll.Remove(back)
		ent := back.Value.(*blobCASCacheEntry)
		delete(c.items, ent.sha256)
		c.curBytes -= len(ent.val)
	}
}

func (c *blobCASCache) Clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.ll.Init()
	clear(c.items)
	c.curBytes = 0
	c.mu.Unlock()
}

var (
	sessionCodecKeyFieldOnce sync.Once
	sessionCodecKeyFieldIdx  = -1
)

func resolveSessionCodecKeyFieldIdx() int {
	sessionCodecKeyFieldOnce.Do(func() {
		t := reflect.TypeOf(AcpProjectSession{})
		if f, ok := t.FieldByName("CodecKey"); ok && f.Type.Kind() == reflect.String && len(f.Index) == 1 {
			sessionCodecKeyFieldIdx = f.Index[0]
		}
	})
	return sessionCodecKeyFieldIdx
}

func getSessionCodecKeyLocked(s *AcpProjectSession) string {
	if s == nil {
		return ""
	}
	if idx := resolveSessionCodecKeyFieldIdx(); idx >= 0 {
		return reflect.ValueOf(s).Elem().Field(idx).String()
	}
	return ""
}

func setSessionCodecKeyLocked(s *AcpProjectSession, key string) {
	if s == nil {
		return
	}
	if idx := resolveSessionCodecKeyFieldIdx(); idx >= 0 {
		f := reflect.ValueOf(s).Elem().Field(idx)
		if f.CanSet() {
			f.SetString(key)
		}
	}
}

type cursorMeta struct {
	dbSize         int64
	dbMtimeNs      int64
	walSize        int64
	walMtimeNs     int64
	lastStepIdx    int
	forkDedupVer   int
	lastGenMetaIdx int
}

type backfillCheckState struct {
	dbSize          int64
	dbMtimeNs       int64
	walSize         int64
	walMtimeNs      int64
	maxEmptyStepIdx int
	lastGenMetaIdx  int
}

type SessionSnapshot = gwstore.SessionSnapshot
type TurnMissKey = gwstore.TurnMissKey
type UsageAllTimeRollup = gwstore.UsageAllTimeRollup
type SessionClientMeta = gwstore.SessionClientMeta

// sysTextDigest is a strictly ephemeral in-memory per-process digest used only to skip
// duplicating unchanged SystemText into conversation_hot.latest_system_text. Never persisted.
type sysTextDigest struct {
	n int
	h uint64
}

var ephemeralSysHashSeed = maphash.MakeSeed()

func computeSysTextDigest(s string) sysTextDigest {
	return sysTextDigest{
		n: len(s),
		h: maphash.String(ephemeralSysHashSeed, s),
	}
}

type promConvHighWater struct {
	compactions int
	reuses      int
}

// PrometheusSessionGauges holds live session gauge snapshots for /metrics without SQLite I/O.
type PrometheusSessionGauges struct {
	LiveWorkers            int
	HibernatedSessions     int
	ParkedCalls            int
	CapacityFallbackActive int
}

// prometheusSessionGaugeProvider can be implemented by *GatewayServer (Stage 2 gateway_pool.go)
// to supply O(1) lock-free atomic gauges without acquiring gs.mu or per-session s.mu.
type prometheusSessionGaugeProvider interface {
	AtomicSessionGauges() PrometheusSessionGauges
}

// prometheusSessionGaugesHook allows Stage 2 (gateway_pool.go) to override live session gauge
// collection with O(1) atomic counters; alternatively *GatewayServer may implement
// AtomicSessionGauges() PrometheusSessionGauges.
var prometheusSessionGaugesHook func(gs *GatewayServer) PrometheusSessionGauges

type syncFlushingEntry struct {
	snap SessionSnapshot
	done chan struct{}
}

type StateStore struct {
	initMu               sync.Mutex
	mu                   sync.Mutex
	readMu               sync.RWMutex
	cursorMu             sync.RWMutex
	coldMu               sync.Mutex
	promMu               sync.Mutex
	snapMu               sync.Mutex
	tailCacheMu          sync.Mutex
	committedMu          sync.RWMutex
	dbPath               string
	db                   *sql.DB
	readDB               *sql.DB
	ready                atomic.Bool
	cursors              map[string]cursorMeta
	backfillChecked      map[string]backfillCheckState
	backfillDBScans      atomic.Int64
	convVersion          atomic.Uint64
	turnsVersion         atomic.Uint64
	usageVersion         atomic.Uint64
	sidSetVersion        atomic.Uint64
	walWriteSeq          atomic.Int64
	lastCheckpointSeq    atomic.Int64
	coldEpoch            atomic.Uint64
	coldRollupEpoch      uint64
	coldRollupCutoff     int64
	coldRollupGwCnt      int
	coldRollupExApp      bool
	coldRollupValid      bool
	coldRollupAgg        WindowAggregate
	coldRollupTail       map[string]ParsedModelStep // Immutable once published (CoW on prune); readers iterate lock-free.
	promHydrated         bool
	promDBQueries        atomic.Int64
	promTurns            map[string]int
	promTokens           map[string]int64
	promConvCounters     map[string]promConvHighWater
	promCompactions      int
	promReuses           int
	promHasRows          bool
	tailClientVer        uint64
	tailClientKey        string
	tailClientMap        map[string]SessionClientMeta
	tailMissVer          uint64
	tailMissKey          string
	tailMissByStep       map[TurnMissKey]string
	tailMissByFirst      map[string]string
	pendingSnaps         map[string]SessionSnapshot
	flushingSnaps        map[string]SessionSnapshot
	syncFlushingSnaps    map[string]syncFlushingEntry
	pendingKnownSids     map[string]struct{}
	flushingKnownSids    map[string]struct{}
	snapFlushing         bool
	snapFlushDone        chan struct{}
	snapStarted          bool
	snapWakeCh           chan struct{}
	snapStopCh           chan struct{}
	snapDoneCh           chan struct{}
	committedBlobGen     map[string]uint64
	committedSnapSeq     map[string]uint64
	committedBaseSysHash map[string]sysTextDigest
	sessionCodecKeys     map[string]string
	casKnown             map[string]int64
	casReadCache         *blobCASCache
	accountCodecSecret   string
}

var (
	globalSnapBlobGen atomic.Uint64
	globalSnapSeq     atomic.Uint64
)

type restoredConvRow struct {
	convKey, sid, tenantKey, cwd, modelID, tier                                      string
	toolFp, initToolsJSON, curToolsJSON, sysText, histFp                             string
	initToolsCAS, curToolsCAS, sysTextCAS                                            string
	initSysText, initSysTextCAS, initAppendPrompt, initAppendCAS                     string
	sessionAgentMode, hibParkedJSON, codecKey                                        string
	clientID, clientLabel, protocol                                                  string
	msgCnt, lastCached, lastDbIdx, lastCpIdx, nativeCpCnt, lastGenIdx, reuses, rolls int
	createdMs, updatedMs                                                             int64
}

var GlobalStore = &StateStore{}

func InitGlobalStore(dbPath string) {
	GlobalStore.Init(dbPath)
}

func (st *StateStore) Init(dbPath string) {
	st.initMu.Lock()
	defer st.initMu.Unlock()
	st.ready.Store(false)
	st.stopSnapshotFlusher()
	st.readMu.Lock()
	if st.readDB != nil {
		_ = st.readDB.Close()
		st.readDB = nil
	}
	st.readMu.Unlock()

	st.mu.Lock()
	if st.db != nil {
		_ = st.db.Close()
		st.db = nil
	}
	st.dbPath = strings.TrimSpace(dbPath)
	st.committedMu.Lock()
	st.committedBlobGen = nil
	st.committedSnapSeq = nil
	st.committedBaseSysHash = nil
	st.sessionCodecKeys = nil
	st.committedMu.Unlock()
	st.casKnown = nil
	st.accountCodecSecret = ""
	if st.casReadCache != nil {
		st.casReadCache.Clear()
	}
	st.cursorMu.Lock()
	st.cursors = nil
	st.backfillChecked = nil
	st.cursorMu.Unlock()
	if st.dbPath == "" {
		st.mu.Unlock()
		st.snapMu.Lock()
		st.pendingSnaps = nil
		st.flushingSnaps = nil
		st.syncFlushingSnaps = nil
		st.pendingKnownSids = nil
		st.flushingKnownSids = nil
		st.snapMu.Unlock()
		st.resetCachesOnInit()
		return
	}
	_ = os.MkdirAll(filepath.Dir(st.dbPath), 0755)
	writeCacheKB := -8000
	journalSizeLimit := 67108864 // 64 MiB
	if isChildAccountWorker() {
		writeCacheKB = -4000
		journalSizeLimit = 8388608 // 8 MiB
	}
	isNewDB := false
	if fi, statErr := os.Stat(st.dbPath); statErr != nil || fi.Size() == 0 {
		isNewDB = true
	}
	autoVacPragma := ""
	if isNewDB {
		autoVacPragma = "_pragma=auto_vacuum(INCREMENTAL)&"
	}
	dsn := sqliteFileURI(st.dbPath, fmt.Sprintf("%s_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=temp_store(MEMORY)&_pragma=journal_size_limit(%d)&_pragma=cache_size(%d)", autoVacPragma, journalSizeLimit, writeCacheKB))
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		st.mu.Unlock()
		st.resetCachesOnInit()
		LogEvent("STORE_INIT_ERR", "failed to open gateway state store", map[string]any{"path": st.dbPath, "error": err.Error()})
		return
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	// On brand-new empty DBs, ensure INCREMENTAL auto_vacuum is persisted in the DB header
	// before creating tables so PRAGMA incremental_vacuum works from day 1.
	var initTableCount int
	var initAutoVacuum int
	_ = db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table'`).Scan(&initTableCount)
	_ = db.QueryRow(`PRAGMA auto_vacuum`).Scan(&initAutoVacuum)
	if initTableCount == 0 && initAutoVacuum != 2 {
		_, _ = db.Exec(`PRAGMA auto_vacuum = INCREMENTAL; VACUUM;`)
	}

	schema := `
CREATE TABLE IF NOT EXISTS conversations (
	conv_key               TEXT PRIMARY KEY,
	agy_session_id         TEXT NOT NULL,
	tenant_key             TEXT NOT NULL,
	cwd                    TEXT NOT NULL,
	model_id               TEXT NOT NULL,
	thought_level          TEXT NOT NULL,
	tool_fp                TEXT NOT NULL,
	system_text            TEXT NOT NULL DEFAULT '',
	msg_count              INTEGER NOT NULL,
	history_fp             TEXT NOT NULL,
	last_cached_tok        INTEGER NOT NULL DEFAULT 0,
	last_db_step_idx       INTEGER NOT NULL DEFAULT -1,
	last_checkpoint_step_idx INTEGER NOT NULL DEFAULT -1,
	native_checkpoint_count INTEGER NOT NULL DEFAULT 0,
	session_reuses         INTEGER NOT NULL DEFAULT 0,
	compaction_rollovers   INTEGER NOT NULL DEFAULT 0,
	state                  TEXT NOT NULL,
	created_at_ms          INTEGER NOT NULL,
	updated_at_ms          INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_conv_sid ON conversations(agy_session_id);
CREATE INDEX IF NOT EXISTS idx_conv_hist_fp ON conversations(history_fp);
CREATE INDEX IF NOT EXISTS idx_conv_updated ON conversations(updated_at_ms);
CREATE INDEX IF NOT EXISTS idx_conv_prom_cover ON conversations(conv_key, agy_session_id, compaction_rollovers, session_reuses);

CREATE TABLE IF NOT EXISTS conversation_hot (
	conv_key               TEXT PRIMARY KEY,
	agy_session_id         TEXT NOT NULL DEFAULT '',
	msg_count              INTEGER NOT NULL DEFAULT 0,
	history_fp             TEXT NOT NULL DEFAULT '',
	last_cached_tok        INTEGER NOT NULL DEFAULT 0,
	last_db_step_idx       INTEGER NOT NULL DEFAULT -1,
	last_checkpoint_step_idx INTEGER NOT NULL DEFAULT -1,
	native_checkpoint_count INTEGER NOT NULL DEFAULT 0,
	last_gen_meta_idx      INTEGER NOT NULL DEFAULT -1,
	client_id              TEXT NOT NULL DEFAULT '',
	client_label           TEXT NOT NULL DEFAULT '',
	protocol               TEXT NOT NULL DEFAULT '',
	session_reuses         INTEGER NOT NULL DEFAULT 0,
	compaction_rollovers   INTEGER NOT NULL DEFAULT 0,
	state                  TEXT NOT NULL DEFAULT 'LiveIdle',
	updated_at_ms          INTEGER NOT NULL DEFAULT 0,
	hibernated_parked_json TEXT NOT NULL DEFAULT '',
	thought_level          TEXT NOT NULL DEFAULT '',
	cwd                    TEXT NOT NULL DEFAULT '',
	latest_system_text     TEXT NOT NULL DEFAULT '',
	latest_system_text_cas TEXT NOT NULL DEFAULT '',
	codec_key              TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_hot_sid ON conversation_hot(agy_session_id);
CREATE INDEX IF NOT EXISTS idx_hot_prom_cover ON conversation_hot(conv_key, agy_session_id, compaction_rollovers, session_reuses);

CREATE TABLE IF NOT EXISTS blob_cas (
	sha256      TEXT PRIMARY KEY,
	zblob       BLOB NOT NULL,
	last_ref_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_blob_cas_ref ON blob_cas(last_ref_ms);

CREATE TABLE IF NOT EXISTS gateway_meta (
	key        TEXT PRIMARY KEY,
	value      TEXT NOT NULL,
	updated_ms INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS turns (
	id               INTEGER PRIMARY KEY,
	conv_key         TEXT NOT NULL,
	agy_session_id   TEXT NOT NULL,
	turn_idx         INTEGER NOT NULL,
	mode             TEXT NOT NULL,
	model_id         TEXT NOT NULL,
	thought_level    TEXT NOT NULL,
	stop_reason      TEXT NOT NULL,
	elapsed_ms       INTEGER NOT NULL,
	ttft_ms          INTEGER NOT NULL,
	stream_ms        INTEGER NOT NULL DEFAULT 0,
	tps              REAL NOT NULL,
	decode_tps       REAL NOT NULL DEFAULT 0,
	in_tok           INTEGER NOT NULL,
	cached_tok       INTEGER NOT NULL,
	out_tok          INTEGER NOT NULL,
	raw_in_tok       INTEGER NOT NULL DEFAULT 0,
	raw_cr_tok       INTEGER NOT NULL DEFAULT 0,
	thinking_tok     INTEGER NOT NULL,
	thinking_ms      INTEGER NOT NULL DEFAULT 0,
	retry_count      INTEGER NOT NULL DEFAULT 0,
	steps_in_prompt  INTEGER NOT NULL,
	usage_source     TEXT NOT NULL,
	cache_hit_rate   TEXT NOT NULL DEFAULT '0.00%',
	completed_at_ms  INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_turns_conv_id ON turns(conv_key, id DESC);
CREATE INDEX IF NOT EXISTS idx_turns_sid ON turns(agy_session_id);
CREATE INDEX IF NOT EXISTS idx_turns_prom_cover ON turns(model_id, mode, stop_reason, usage_source, in_tok, cached_tok, out_tok, thinking_tok);

CREATE TABLE IF NOT EXISTS usage_steps (
	session_id       TEXT NOT NULL,
	step_idx         INTEGER NOT NULL,
	source_cat       TEXT NOT NULL,
	ts_sec           INTEGER NOT NULL,
	ttft_ms          INTEGER NOT NULL,
	stream_ms        INTEGER NOT NULL DEFAULT 0,
	elapsed_ms       INTEGER NOT NULL,
	tps              REAL NOT NULL,
	decode_tps       REAL NOT NULL DEFAULT 0,
	model_enum       INTEGER NOT NULL,
	model_id         TEXT NOT NULL,
	model_label      TEXT NOT NULL DEFAULT '',
	model_family     TEXT NOT NULL DEFAULT '',
	model_tier       TEXT NOT NULL,
	quota_group      TEXT NOT NULL,
	raw_in           INTEGER NOT NULL,
	raw_cr           INTEGER NOT NULL,
	aligned_in       INTEGER NOT NULL,
	aligned_cr       INTEGER NOT NULL,
	out_tok          INTEGER NOT NULL,
	vis_out_tok      INTEGER NOT NULL,
	th_tok           INTEGER NOT NULL,
	has_thinking     INTEGER NOT NULL DEFAULT 0,
	cw_tok           INTEGER NOT NULL,
	tier_mult        REAL NOT NULL,
	in_cost_usd      REAL NOT NULL,
	cr_cost_usd      REAL NOT NULL,
	out_cost_usd     REAL NOT NULL,
	th_cost_usd      REAL NOT NULL,
	cost_usd         REAL NOT NULL,
	base1x_cost_usd  REAL NOT NULL DEFAULT 0,
	nocache_cost_usd REAL NOT NULL DEFAULT 0,
	saved_usd        REAL NOT NULL,
	is_dsh_bridge    INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (session_id, step_idx)
);
CREATE INDEX IF NOT EXISTS idx_steps_ts ON usage_steps(ts_sec);
CREATE INDEX IF NOT EXISTS idx_steps_ts_step ON usage_steps(ts_sec, step_idx);

CREATE TABLE IF NOT EXISTS usage_hourly_rollup (
	hour_ts          INTEGER NOT NULL,
	source_cat       TEXT NOT NULL,
	model_id         TEXT NOT NULL,
	steps_count      INTEGER NOT NULL DEFAULT 0,
	raw_in           INTEGER NOT NULL DEFAULT 0,
	raw_cr           INTEGER NOT NULL DEFAULT 0,
	out_tok          INTEGER NOT NULL DEFAULT 0,
	th_tok           INTEGER NOT NULL DEFAULT 0,
	cw_tok           INTEGER NOT NULL DEFAULT 0,
	cost_usd         REAL NOT NULL DEFAULT 0,
	saved_usd        REAL NOT NULL DEFAULT 0,
	PRIMARY KEY (hour_ts, source_cat, model_id)
);

CREATE TABLE IF NOT EXISTS ingest_cursor (
	session_id    TEXT PRIMARY KEY,
	db_size       INTEGER NOT NULL,
	db_mtime_ns   INTEGER NOT NULL,
	wal_size      INTEGER NOT NULL,
	wal_mtime_ns  INTEGER NOT NULL,
	last_step_idx INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS known_gateway_sids (
	session_id TEXT PRIMARY KEY
);
`
	if _, err := db.Exec(schema); err != nil {
		LogEvent("STORE_INIT_ERR", "failed to initialize gateway state schema", map[string]any{"path": st.dbPath, "error": err.Error()})
		_ = db.Close()
		st.mu.Unlock()
		st.resetCachesOnInit()
		return
	}
	// W2-03: drop dead idx_turns_completed and redundant idx_turns_conv (covered by idx_turns_conv_id).
	_, _ = db.Exec(`DROP INDEX IF EXISTS idx_turns_completed; DROP INDEX IF EXISTS idx_turns_conv;`)

	for _, tbl := range []struct {
		table string
		cols  []tableColumnMigration
	}{
		{
			table: "conversations",
			cols: []tableColumnMigration{
				{"init_tools_json", "TEXT NOT NULL DEFAULT ''"},
				{"cur_tools_json", "TEXT NOT NULL DEFAULT ''"},
				{"init_system_text", "TEXT NOT NULL DEFAULT ''"},
				{"init_append_prompt", "TEXT NOT NULL DEFAULT ''"},
				{"session_agent_mode", "TEXT NOT NULL DEFAULT ''"},
				{"hibernated_parked_json", "TEXT NOT NULL DEFAULT ''"},
				{"last_checkpoint_step_idx", "INTEGER NOT NULL DEFAULT -1"},
				{"native_checkpoint_count", "INTEGER NOT NULL DEFAULT 0"},
				{"last_gen_meta_idx", "INTEGER NOT NULL DEFAULT -1"},
				{"client_id", "TEXT NOT NULL DEFAULT ''"},
				{"client_label", "TEXT NOT NULL DEFAULT ''"},
				{"protocol", "TEXT NOT NULL DEFAULT ''"},
				{"init_tools_cas", "TEXT NOT NULL DEFAULT ''"},
				{"cur_tools_cas", "TEXT NOT NULL DEFAULT ''"},
				{"system_text_cas", "TEXT NOT NULL DEFAULT ''"},
				{"init_system_text_cas", "TEXT NOT NULL DEFAULT ''"},
				{"init_append_prompt_cas", "TEXT NOT NULL DEFAULT ''"},
			},
		},
		{
			table: "turns",
			cols: []tableColumnMigration{
				{"served_model", "TEXT NOT NULL DEFAULT ''"},
				{"cache_miss", "TEXT NOT NULL DEFAULT ''"},
				{"stream_ms", "INTEGER NOT NULL DEFAULT 0"},
				{"decode_tps", "REAL NOT NULL DEFAULT 0"},
				{"upstream_ttft_ms", "INTEGER NOT NULL DEFAULT 0"},
				{"thinking_ms", "INTEGER NOT NULL DEFAULT 0"},
				{"retry_count", "INTEGER NOT NULL DEFAULT 0"},
				{"client_id", "TEXT NOT NULL DEFAULT ''"},
				{"client_label", "TEXT NOT NULL DEFAULT ''"},
				{"protocol", "TEXT NOT NULL DEFAULT ''"},
			},
		},
		{
			table: "usage_steps",
			cols: []tableColumnMigration{
				{"served_model", "TEXT NOT NULL DEFAULT ''"},
				{"stream_ms", "INTEGER NOT NULL DEFAULT 0"},
				{"decode_tps", "REAL NOT NULL DEFAULT 0"},
			},
		},
		{
			table: "conversation_hot",
			cols: []tableColumnMigration{
				{"history_fp", "TEXT NOT NULL DEFAULT ''"},
				{"last_checkpoint_step_idx", "INTEGER NOT NULL DEFAULT -1"},
				{"native_checkpoint_count", "INTEGER NOT NULL DEFAULT 0"},
				{"hibernated_parked_json", "TEXT NOT NULL DEFAULT ''"},
				{"thought_level", "TEXT NOT NULL DEFAULT ''"},
				{"cwd", "TEXT NOT NULL DEFAULT ''"},
				{"latest_system_text", "TEXT NOT NULL DEFAULT ''"},
				{"latest_system_text_cas", "TEXT NOT NULL DEFAULT ''"},
				{"codec_key", "TEXT NOT NULL DEFAULT ''"},
			},
		},
		{
			table: "ingest_cursor",
			cols: []tableColumnMigration{
				{"fork_dedup_ver", "INTEGER NOT NULL DEFAULT 0"},
				{"last_gen_meta_idx", "INTEGER NOT NULL DEFAULT -1"},
			},
		},
	} {
		if err := ensureTableColumns(db, tbl.table, tbl.cols); err != nil {
			LogEvent("STORE_INIT_ERR", "failed to migrate gateway state table", map[string]any{"path": st.dbPath, "table": tbl.table, "error": err.Error()})
			_ = db.Close()
			st.mu.Unlock()
			st.resetCachesOnInit()
			return
		}
	}
	// W2-04: covering lookup index on conversation_hot for 2-phase continuity restore (created
	// after ensureTableColumns so legacy pre-W1 DBs already have cwd/history_fp).
	if _, err := db.Exec(`CREATE INDEX IF NOT EXISTS idx_conv_hot_lookup ON conversation_hot(history_fp, cwd, updated_at_ms DESC, conv_key, agy_session_id, msg_count)`); err != nil {
		LogEvent("STORE_INIT_ERR", "failed to create idx_conv_hot_lookup", map[string]any{"path": st.dbPath, "error": err.Error()})
		_ = db.Close()
		st.mu.Unlock()
		st.resetCachesOnInit()
		return
	}
	// Normalize any legacy mixed-case agy_session_id rows once so idx_conv_sid / idx_hot_sid
	// exact equality lookups (WHERE agy_session_id = ?) never miss legacy records.
	var hasUpper int
	if db.QueryRow(`SELECT 1 FROM conversations WHERE agy_session_id GLOB '*[A-Z]*' LIMIT 1`).Scan(&hasUpper) == nil && hasUpper == 1 {
		_, _ = db.Exec(`UPDATE conversations SET agy_session_id = lower(agy_session_id) WHERE agy_session_id GLOB '*[A-Z]*'`)
	}
	hasUpper = 0
	if db.QueryRow(`SELECT 1 FROM conversation_hot WHERE agy_session_id GLOB '*[A-Z]*' LIMIT 1`).Scan(&hasUpper) == nil && hasUpper == 1 {
		_, _ = db.Exec(`UPDATE conversation_hot SET agy_session_id = lower(agy_session_id) WHERE agy_session_id GLOB '*[A-Z]*'`)
	}
	hasUpper = 0
	if db.QueryRow(`SELECT 1 FROM known_gateway_sids WHERE session_id GLOB '*[A-Z]*' LIMIT 1`).Scan(&hasUpper) == nil && hasUpper == 1 {
		_, _ = db.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) SELECT lower(session_id) FROM known_gateway_sids WHERE session_id GLOB '*[A-Z]*'`)
		_, _ = db.Exec(`DELETE FROM known_gateway_sids WHERE session_id GLOB '*[A-Z]*'`)
	}
	// W2-02: ensure known_gateway_sids is 100% authoritative at boot so LoadKnownGatewaySids
	// can query it directly without a 3-table UNION or blocking Flush.
	_, _ = db.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) SELECT DISTINCT lower(agy_session_id) FROM conversations WHERE agy_session_id != ''`)
	_, _ = db.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) SELECT DISTINCT lower(agy_session_id) FROM conversation_hot WHERE agy_session_id != ''`)
	_, _ = db.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) SELECT DISTINCT lower(agy_session_id) FROM turns WHERE agy_session_id != ''`)

	// W2-04: backfill conversation_hot for recent <=7d restorable rows so Phase 1 lookup on
	// conversation_hot always finds recent conversations on migrated legacy databases.
	hotBackfillCutoffMs := time.Now().Add(-7 * 24 * time.Hour).UnixMilli()
	_, _ = db.Exec(`
INSERT OR IGNORE INTO conversation_hot (
	conv_key, agy_session_id, msg_count, history_fp, last_cached_tok, last_db_step_idx, last_checkpoint_step_idx, native_checkpoint_count, last_gen_meta_idx,
	client_id, client_label, protocol, session_reuses, compaction_rollovers, state, updated_at_ms,
	hibernated_parked_json, thought_level, cwd, latest_system_text, latest_system_text_cas, codec_key
)
SELECT
	c.conv_key, c.agy_session_id, c.msg_count, c.history_fp, c.last_cached_tok, c.last_db_step_idx, c.last_checkpoint_step_idx, c.native_checkpoint_count, c.last_gen_meta_idx,
	c.client_id, c.client_label, c.protocol, c.session_reuses, c.compaction_rollovers, c.state, c.updated_at_ms,
	'', c.thought_level, c.cwd, '', '', ''
FROM conversations c
WHERE c.agy_session_id != '' AND c.msg_count > 0 AND c.updated_at_ms >= ?
  AND NOT EXISTS (SELECT 1 FROM conversation_hot h WHERE h.conv_key = c.conv_key)
`, hotBackfillCutoffMs)
	_, _ = db.Exec(`
UPDATE conversation_hot
SET cwd = COALESCE(NULLIF(cwd, ''), (SELECT c.cwd FROM conversations c WHERE c.conv_key = conversation_hot.conv_key), ''),
    history_fp = COALESCE(NULLIF(history_fp, ''), (SELECT c.history_fp FROM conversations c WHERE c.conv_key = conversation_hot.conv_key), '')
WHERE (cwd = '' OR history_fp = '')
  AND EXISTS (SELECT 1 FROM conversations c WHERE c.conv_key = conversation_hot.conv_key AND (c.cwd != '' OR c.history_fp != ''))
`)

	st.db = db
	if st.casReadCache == nil {
		st.casReadCache = newBlobCASCache(blobCASReadCacheMaxEntries, blobCASReadCacheMaxBytes)
	}
	st.backfillClientAndTimingLocked()

	// W2-03: one-time boot migration to auto_vacuum=INCREMENTAL for fragmented legacy DBs
	// (>24 MiB and >25% freelist pages).
	var avMode int
	var pageCnt, pageSz, freeCnt int64
	_ = db.QueryRow(`PRAGMA auto_vacuum`).Scan(&avMode)
	_ = db.QueryRow(`PRAGMA page_count`).Scan(&pageCnt)
	_ = db.QueryRow(`PRAGMA page_size`).Scan(&pageSz)
	_ = db.QueryRow(`PRAGMA freelist_count`).Scan(&freeCnt)
	if avMode != 2 && pageCnt > 0 && pageCnt*pageSz > autoVacuumMigrateMinBytes && freeCnt*4 > pageCnt {
		if _, errAV := db.Exec(`PRAGMA auto_vacuum = INCREMENTAL; VACUUM;`); errAV == nil {
			LogEvent("STORE_MIGRATE", "Migrated legacy gateway.db to auto_vacuum=INCREMENTAL via one-time VACUUM", map[string]any{
				"dbBytes":       pageCnt * pageSz,
				"freelistPages": freeCnt,
				"totalPages":    pageCnt,
			})
		}
	}

	cursors := make(map[string]cursorMeta)
	if rows, err := db.Query(`SELECT session_id, db_size, db_mtime_ns, wal_size, wal_mtime_ns, last_step_idx, fork_dedup_ver, last_gen_meta_idx FROM ingest_cursor`); err == nil {
		for rows.Next() {
			var sid string
			var c cursorMeta
			if rows.Scan(&sid, &c.dbSize, &c.dbMtimeNs, &c.walSize, &c.walMtimeNs, &c.lastStepIdx, &c.forkDedupVer, &c.lastGenMetaIdx) == nil {
				cursors[sid] = c
			}
		}
		_ = rows.Close()
	}
	st.cursorMu.Lock()
	st.cursors = cursors
	st.backfillChecked = make(map[string]backfillCheckState)
	st.cursorMu.Unlock()
	st.resetCachesOnInit()
	st.walWriteSeq.Store(0)
	st.lastCheckpointSeq.Store(0)
	if !primaryAccountDisabled() {
		_ = st.hydratePrometheusTotalsFromDB(st.db)
	}
	dbPathCopy := st.dbPath
	st.mu.Unlock()

	readCacheKB := -8000
	readMaxConns := 4
	if isChildAccountWorker() {
		readCacheKB = -4000
		readMaxConns = 2
	}
	readDSN := sqliteFileURI(dbPathCopy, fmt.Sprintf("mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)", readCacheKB))
	if rDB, errR := sql.Open("sqlite", readDSN); errR == nil {
		rDB.SetMaxOpenConns(readMaxConns)
		rDB.SetMaxIdleConns(readMaxConns)
		if pErr := rDB.Ping(); pErr == nil {
			st.readMu.Lock()
			st.readDB = rDB
			st.readMu.Unlock()
		} else {
			_ = rDB.Close()
		}
	}

	st.convVersion.Add(1)
	st.turnsVersion.Add(1)
	st.usageVersion.Add(1)
	st.sidSetVersion.Add(1)
	st.ready.Store(true)
}

func (st *StateStore) resetCachesOnInit() {
	st.coldMu.Lock()
	st.coldRollupCutoff = 0
	st.coldRollupGwCnt = 0
	st.coldRollupExApp = false
	st.coldRollupValid = false
	st.coldRollupAgg = WindowAggregate{}
	st.coldRollupTail = nil
	st.coldRollupEpoch = st.coldEpoch.Add(1)
	st.coldMu.Unlock()

	st.tailCacheMu.Lock()
	st.tailClientVer = 0
	st.tailClientKey = ""
	st.tailClientMap = nil
	st.tailMissVer = 0
	st.tailMissKey = ""
	st.tailMissByStep = nil
	st.tailMissByFirst = nil
	st.tailCacheMu.Unlock()

	st.promMu.Lock()
	st.promHydrated = false
	st.promTurns = nil
	st.promTokens = nil
	st.promConvCounters = nil
	st.promCompactions = 0
	st.promReuses = 0
	st.promHasRows = false
	st.promMu.Unlock()
	st.promDBQueries.Store(0)
}

func (st *StateStore) Close() {
	st.initMu.Lock()
	defer st.initMu.Unlock()
	st.ready.Store(false)
	st.stopSnapshotFlusher()
	st.readMu.Lock()
	if st.readDB != nil {
		_ = st.readDB.Close()
		st.readDB = nil
	}
	st.readMu.Unlock()

	st.mu.Lock()
	if st.db != nil {
		_ = st.db.Close()
		st.db = nil
	}
	st.committedMu.Lock()
	st.committedBlobGen = nil
	st.committedSnapSeq = nil
	st.committedBaseSysHash = nil
	st.sessionCodecKeys = nil
	st.committedMu.Unlock()
	st.casKnown = nil
	st.accountCodecSecret = ""
	if st.casReadCache != nil {
		st.casReadCache.Clear()
	}
	st.mu.Unlock()
	st.snapMu.Lock()
	st.pendingSnaps = nil
	st.flushingSnaps = nil
	st.pendingKnownSids = nil
	st.flushingKnownSids = nil
	st.snapMu.Unlock()

	st.walWriteSeq.Store(0)
	st.lastCheckpointSeq.Store(0)
	st.resetCachesOnInit()
}

// ShouldCheckpointWAL reports whether at least one SQLite write has occurred since the last WAL checkpoint.
func (st *StateStore) ShouldCheckpointWAL() bool {
	if st == nil || !st.ready.Load() {
		return false
	}
	return st.walWriteSeq.Load() > st.lastCheckpointSeq.Load()
}

// MarkWALCheckpointed records that WAL writes up to the current sequence have been checkpointed.
func (st *StateStore) MarkWALCheckpointed() {
	if st == nil {
		return
	}
	st.lastCheckpointSeq.Store(st.walWriteSeq.Load())
}

// CheckpointWALPassive runs PRAGMA wal_checkpoint(PASSIVE) only when dirty writes occurred
// since the last checkpoint, advancing lastCheckpointSeq atomically under st.mu.
func (st *StateStore) CheckpointWALPassive() bool {
	if !st.ShouldCheckpointWAL() {
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return false
	}
	seq := st.walWriteSeq.Load()
	if seq <= st.lastCheckpointSeq.Load() {
		return false
	}
	if _, err := st.db.Exec(`PRAGMA wal_checkpoint(PASSIVE);`); err != nil {
		return false
	}
	st.lastCheckpointSeq.Store(seq)
	return true
}

func (st *StateStore) acquireReadDB() (*sql.DB, func()) {
	st.readMu.RLock()
	if st.readDB != nil {
		return st.readDB, st.readMu.RUnlock
	}
	st.readMu.RUnlock()
	st.mu.Lock()
	if st.db != nil {
		return st.db, st.mu.Unlock
	}
	st.mu.Unlock()
	return nil, func() {}
}

type tableColumnMigration struct {
	name string
	decl string
}

// ensureTableColumns checks all migrated columns for a table with a single PRAGMA table_info query.
func ensureTableColumns(db *sql.DB, table string, cols []tableColumnMigration) error {
	rows, err := db.Query("PRAGMA table_info(" + table + ")")
	if err != nil {
		return err
	}
	existing := make(map[string]bool)
	for rows.Next() {
		var cid, notNull, pk int
		var name, typ string
		var dflt sql.NullString
		if rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk) == nil {
			existing[name] = true
		}
	}
	_ = rows.Close()
	for _, col := range cols {
		if existing[col.name] {
			continue
		}
		if _, err := db.Exec("ALTER TABLE " + table + " ADD COLUMN " + col.name + " " + col.decl); err != nil {
			return fmt.Errorf("column %s: %w", col.name, err)
		}
	}
	return nil
}

func (st *StateStore) IsReady() bool {
	return st.ready.Load()
}

// Version returns the combined monotonic version across all StateStore partitions.
func (st *StateStore) Version() uint64 {
	return st.convVersion.Load() + st.turnsVersion.Load() + st.usageVersion.Load() + st.sidSetVersion.Load()
}

// ConvVersion increments on conversations / conversation_hot writes (e.g. 10ms session snapshots).
func (st *StateStore) ConvVersion() uint64 {
	return st.convVersion.Load()
}

// TurnsVersion increments only when rows are inserted into the turns table (or on Init).
func (st *StateStore) TurnsVersion() uint64 {
	return st.turnsVersion.Load()
}

// UsageVersion increments only when usage_steps rows are ingested/purged/patched (or on Init).
func (st *StateStore) UsageVersion() uint64 {
	return st.usageVersion.Load()
}

// SidSetVersion increments only when a new session_id is added to known_gateway_sids (or on Init).
func (st *StateStore) SidSetVersion() uint64 {
	return st.sidSetVersion.Load()
}

// TurnsAndUsageVersion returns the combined version of turns + usage_steps so dashboard usage
// caches are never busted by frequent 10ms session snapshot writes.
func (st *StateStore) TurnsAndUsageVersion() uint64 {
	return st.turnsVersion.Load() + st.usageVersion.Load()
}

// GetOrCreateAccountCodecSecret returns the stable 32-byte lowercase hex secret persisted in
// gateway_meta for this account's gateway.db, creating it atomically on first call.
func (st *StateStore) GetOrCreateAccountCodecSecret() string {
	if st == nil {
		return ""
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.accountCodecSecret != "" {
		return st.accountCodecSecret
	}
	if st.db == nil {
		return ""
	}
	var existing string
	if err := st.db.QueryRow(`SELECT value FROM gateway_meta WHERE key = 'account_codec_secret'`).Scan(&existing); err == nil && existing != "" {
		st.accountCodecSecret = existing
		return existing
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return ""
	}
	candidate := hex.EncodeToString(raw[:])
	nowMs := time.Now().UnixMilli()
	res, err := st.db.Exec(
		`INSERT OR IGNORE INTO gateway_meta (key, value, updated_ms) VALUES ('account_codec_secret', ?, ?)`,
		candidate, nowMs,
	)
	if err != nil {
		return ""
	}
	if n, _ := res.RowsAffected(); n > 0 {
		st.walWriteSeq.Add(1)
	}
	var finalVal string
	if err := st.db.QueryRow(`SELECT value FROM gateway_meta WHERE key = 'account_codec_secret'`).Scan(&finalVal); err == nil && finalVal != "" {
		st.accountCodecSecret = finalVal
		return finalVal
	}
	st.accountCodecSecret = candidate
	return candidate
}

// SetSessionCodecKey associates a persisted codec_key with convKey for upcoming snapshot writes.
func (st *StateStore) SetSessionCodecKey(convKey, codecKey string) {
	if st == nil || convKey == "" {
		return
	}
	st.committedMu.Lock()
	if codecKey == "" {
		delete(st.sessionCodecKeys, convKey)
	} else {
		if st.sessionCodecKeys == nil {
			st.sessionCodecKeys = make(map[string]string)
		}
		st.sessionCodecKeys[convKey] = codecKey
	}
	st.committedMu.Unlock()
}

// LookupSessionCodecKey returns the persisted codec_key for convKey (checking memory first, then conversation_hot).
func (st *StateStore) LookupSessionCodecKey(convKey string) string {
	if st == nil || convKey == "" {
		return ""
	}
	st.committedMu.RLock()
	cached := st.sessionCodecKeys[convKey]
	st.committedMu.RUnlock()
	if cached != "" {
		return cached
	}
	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return ""
	}
	defer relRead()
	var val string
	_ = rDB.QueryRow(`SELECT codec_key FROM conversation_hot WHERE conv_key = ?`, convKey).Scan(&val)
	return val
}

// IsBlobGenCommitted reports whether convKey's given blobGen has already been durably written to SQLite.
func (st *StateStore) IsBlobGenCommitted(convKey string, blobGen uint64) bool {
	if st == nil || convKey == "" || blobGen == 0 {
		return false
	}
	st.committedMu.RLock()
	committed := st.committedBlobGen != nil && st.committedBlobGen[convKey] == blobGen
	st.committedMu.RUnlock()
	return committed
}

// ReleaseCommittedJSONCaches clears retained serialized tool catalog JSON strings on s once its
// current snapBlobGen has been committed to SQLite.
func (st *StateStore) ReleaseCommittedJSONCaches(s *AcpProjectSession) {
	if st == nil || s == nil {
		return
	}
	s.mu.Lock()
	if s.snapBlobGen > 0 && st.IsBlobGenCommitted(s.ConvKey, s.snapBlobGen) {
		s.cachedInitToolsJSON = ""
		s.cachedCurToolsJSON = ""
	}
	s.mu.Unlock()
}

// PruneCommittedSessionKey evicts per-conversation commit tracking entries when a session is reaped
// from memory, bounding committedBlobGen / committedSnapSeq / committedBaseSysHash maps.
func (st *StateStore) PruneCommittedSessionKey(convKey string) {
	if st == nil || convKey == "" {
		return
	}
	st.committedMu.Lock()
	delete(st.committedBlobGen, convKey)
	delete(st.committedSnapSeq, convKey)
	delete(st.committedBaseSysHash, convKey)
	delete(st.sessionCodecKeys, convKey)
	st.committedMu.Unlock()
}

func (st *StateStore) resolveSnapshotCodecKey(snap SessionSnapshot) string {
	if ck := strings.TrimSpace(snap.CodecKey); ck != "" {
		return ck
	}
	if snap.ConvKey == "" || st == nil {
		return ""
	}
	st.committedMu.RLock()
	ck := st.sessionCodecKeys[snap.ConvKey]
	st.committedMu.RUnlock()
	return strings.TrimSpace(ck)
}

func (st *StateStore) DBPath() string {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.dbPath
}

func (s *AcpProjectSession) SessionStateLabel() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessionStateLabelLocked()
}

func (s *AcpProjectSession) sessionStateLabelLocked() string {
	if s.SessionID == "" {
		return "Detached"
	}
	switch s.syncPhaseLocked() {
	case PhaseHotParked:
		return "ParkedWaitingTool"
	case PhaseStreaming, PhaseDetached, PhaseSpawning:
		return "BusyPrompting"
	default:
		return "LiveIdle"
	}
}

func toolCatalogsIdentical(a, b []ToolDef) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	if toolSliceDataPtr(a) == toolSliceDataPtr(b) {
		return true
	}
	for i := range a {
		if a[i].Name != b[i].Name ||
			a[i].OutboundAlias != b[i].OutboundAlias ||
			a[i].McpName != b[i].McpName ||
			a[i].Description != b[i].Description {
			return false
		}
		ap, bp := a[i].Parameters, b[i].Parameters
		if len(ap) != len(bp) {
			return false
		}
		if len(ap) == 0 && (ap == nil) == (bp == nil) {
			continue
		}
		if ap != nil && bp != nil && reflect.ValueOf(ap).Pointer() == reflect.ValueOf(bp).Pointer() {
			continue
		}
		if !reflect.DeepEqual(ap, bp) {
			return false
		}
	}
	return true
}

func captureSessionSnapshot(s *AcpProjectSession) (SessionSnapshot, bool) {
	if s == nil {
		return SessionSnapshot{}, false
	}
	var st *StateStore
	if ss, ok := s.Store.(*StateStore); ok {
		st = ss
	}
	return captureSessionSnapshotForStore(s, st)
}

func captureSessionSnapshotForStore(s *AcpProjectSession, st *StateStore) (SessionSnapshot, bool) {
	if s == nil || strings.HasPrefix(s.ConvKey, "util:") {
		return SessionSnapshot{}, false
	}
	s.mu.Lock()
	convKey := s.ConvKey
	sid := s.SessionID
	if sid == "" {
		sid = s.HibernatedSessionID
	}
	sid = strings.ToLower(strings.TrimSpace(sid))
	tenantKey := s.TenantKey
	codecKey := getSessionCodecKeyLocked(s)
	cwd := s.Cwd
	modelID := s.ModelID
	tier := s.ThoughtLevel
	toolFp := s.ToolFingerprint
	initPtr := toolSliceDataPtr(s.InitialToolsCatalog)
	initLen := len(s.InitialToolsCatalog)
	var initToolsFp string
	if initLen == 0 {
		s.cachedInitToolsPtr = nil
		s.cachedInitToolsLen = 0
		s.cachedInitToolsFp = ""
		s.cachedInitToolsJSON = ""
	} else {
		if s.cachedInitToolsPtr == initPtr && s.cachedInitToolsLen == initLen && s.cachedInitToolsFp != "" {
			initToolsFp = s.cachedInitToolsFp
		} else {
			initToolsFp = toolCatalogFingerprint(s.InitialToolsCatalog)
			s.cachedInitToolsJSON = ""
		}
		s.cachedInitToolsPtr = initPtr
		s.cachedInitToolsLen = initLen
		s.cachedInitToolsFp = initToolsFp
	}

	curPtr := toolSliceDataPtr(s.ToolsCatalog)
	curLen := len(s.ToolsCatalog)
	var curToolsFp string
	curSameAsInit := false
	if curLen == 0 {
		s.cachedCurToolsPtr = nil
		s.cachedCurToolsLen = 0
		s.cachedCurToolsFp = ""
		s.cachedCurToolsJSON = ""
	} else {
		if s.cachedCurToolsPtr == curPtr && s.cachedCurToolsLen == curLen && s.cachedCurToolsFp != "" {
			curToolsFp = s.cachedCurToolsFp
		} else {
			curToolsFp = toolCatalogFingerprint(s.ToolsCatalog)
			s.cachedCurToolsJSON = ""
		}
		if initLen > 0 && ((initToolsFp != "" && curToolsFp == initToolsFp) || toolCatalogsIdentical(s.InitialToolsCatalog, s.ToolsCatalog)) {
			// Identical to InitialToolsCatalog: store once in init_tools_json/cas and leave cur_tools empty.
			curSameAsInit = true
			s.cachedCurToolsJSON = ""
		}
		s.cachedCurToolsPtr = curPtr
		s.cachedCurToolsLen = curLen
		s.cachedCurToolsFp = curToolsFp
	}

	sysText := s.SystemText
	initSysText := s.InitialSystemText
	initAppendPrompt := s.InitialAppendPrompt
	sessionAgentMode := s.SessionAgentMode
	hibParkedJSON := ""
	if len(s.HibernatedParkedCalls) > 0 {
		if b, err := json.Marshal(s.HibernatedParkedCalls); err == nil {
			hibParkedJSON = string(b)
		}
	} else if len(s.HibernatedParkedCallIDs) > 0 {
		fallbackMeta := make(map[string]HibernatedCallMeta, len(s.HibernatedParkedCallIDs))
		for cid, ok := range s.HibernatedParkedCallIDs {
			if ok && cid != "" {
				fallbackMeta[cid] = HibernatedCallMeta{}
			}
		}
		if len(fallbackMeta) > 0 {
			if b, err := json.Marshal(fallbackMeta); err == nil {
				hibParkedJSON = string(b)
			}
		}
	}
	// Key sessionBlobSig strictly on deterministic content fingerprints and stable cold-start metadata.
	// Raw slice pointers (initToolsPtr/curToolsPtr) and volatile per-turn fields (hibParkedJSON, tier,
	// sysText, cwd) are intentionally excluded so normal turns and hibernates write ONLY conversation_hot.
	sig := sessionBlobSig{
		sid:              sid,
		tenantKey:        tenantKey,
		modelID:          modelID,
		toolFp:           curToolsFp + "\x00" + initToolsFp,
		initSysText:      initSysText,
		initAppendPrompt: initAppendPrompt,
		sessionAgentMode: sessionAgentMode,
		initToolsLen:     initLen,
		curToolsLen:      curLen,
	}
	msgCnt := s.MessageCount
	hadPersisted := s.persistedInDB || s.snapBlobGen > 0 || s.TotalTurns > 0
	if sid == "" && msgCnt == 0 && !hadPersisted {
		s.mu.Unlock()
		return SessionSnapshot{}, false
	}
	if s.snapBlobGen == 0 || sig != s.snapBlobSig {
		s.snapBlobGen = globalSnapBlobGen.Add(1)
		s.snapBlobSig = sig
	}
	s.persistedInDB = true
	blobGen := s.snapBlobGen

	// W2-07: Once snapBlobGen is committed in SQLite, skip marshaling tool catalogs on hot turns and
	// never retain heavy serialized JSON strings on AcpProjectSession (Ptr/Len/Fp stay cached).
	var initToolsJSON, curToolsJSON string
	alreadyCommitted := st != nil && st.IsBlobGenCommitted(convKey, blobGen)
	if !alreadyCommitted {
		if initLen > 0 {
			if s.cachedInitToolsJSON != "" {
				initToolsJSON = s.cachedInitToolsJSON
			} else if b, err := json.Marshal(s.InitialToolsCatalog); err == nil {
				initToolsJSON = string(b)
			}
		}
		if curLen > 0 && !curSameAsInit {
			if s.cachedCurToolsJSON != "" {
				curToolsJSON = s.cachedCurToolsJSON
			} else if b, err := json.Marshal(s.ToolsCatalog); err == nil {
				curToolsJSON = string(b)
			}
			if initToolsJSON != "" && curToolsJSON == initToolsJSON {
				curToolsJSON = ""
			}
		}
	}
	s.cachedInitToolsJSON = ""
	s.cachedCurToolsJSON = ""

	snapSeq := globalSnapSeq.Add(1)
	histFp := s.HistoryFingerprint
	lastCached := s.LastCachedReadTokens
	lastDbIdx := s.LastSeenDbStepIdx
	lastCpIdx := s.LastSeenCheckpointStepIdx
	nativeCpCnt := s.NativeCheckpointCount
	lastGenIdx := s.LastSeenGenMetaIdx
	clientID := s.ClientID
	clientLabel := s.ClientLabel
	protocol := s.Protocol
	reuses := s.SessionReuses
	rollovers := s.CompactionRollovers
	state := s.sessionStateLabelLocked()
	s.notifyGaugeChangeLocked()
	createdMs := s.CreatedAt.UnixMilli()
	updatedMs := s.LastUsedAt.UnixMilli()
	s.mu.Unlock()
	return SessionSnapshot{
		ConvKey:               convKey,
		SessionID:             sid,
		TenantKey:             tenantKey,
		CodecKey:              codecKey,
		Cwd:                   cwd,
		ModelID:               modelID,
		ThoughtLevel:          tier,
		ToolFingerprint:       toolFp,
		InitToolsJSON:         initToolsJSON,
		CurToolsJSON:          curToolsJSON,
		SystemText:            sysText,
		InitSystemText:        initSysText,
		InitAppendPrompt:      initAppendPrompt,
		SessionAgentMode:      sessionAgentMode,
		HibernatedParkedJSON:  hibParkedJSON,
		MsgCount:              msgCnt,
		HistoryFp:             histFp,
		LastCachedTok:         lastCached,
		LastDbStepIdx:         lastDbIdx,
		LastCheckpointStepIdx: lastCpIdx,
		NativeCheckpointCount: nativeCpCnt,
		LastGenMetaIdx:        lastGenIdx,
		ClientID:              clientID,
		ClientLabel:           clientLabel,
		Protocol:              protocol,
		SessionReuses:         reuses,
		Rollovers:             rollovers,
		State:                 state,
		CreatedAtMs:           createdMs,
		UpdatedAtMs:           updatedMs,
		BlobGen:               blobGen,
		SnapSeq:               snapSeq,
	}, true
}

const upsertConversationSQL = `
INSERT INTO conversations (
	conv_key, agy_session_id, tenant_key, cwd, model_id, thought_level,
	tool_fp, init_tools_json, cur_tools_json, system_text, init_system_text, init_append_prompt,
	init_tools_cas, cur_tools_cas, system_text_cas, init_system_text_cas, init_append_prompt_cas,
	session_agent_mode, msg_count, history_fp, last_cached_tok, last_db_step_idx, last_checkpoint_step_idx, native_checkpoint_count, last_gen_meta_idx,
	client_id, client_label, protocol,
	session_reuses, compaction_rollovers, state, created_at_ms, updated_at_ms, hibernated_parked_json
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(conv_key) DO UPDATE SET
	agy_session_id = excluded.agy_session_id,
	tenant_key = excluded.tenant_key,
	cwd = excluded.cwd,
	model_id = excluded.model_id,
	thought_level = excluded.thought_level,
	tool_fp = excluded.tool_fp,
	init_tools_json = CASE WHEN excluded.init_tools_json != '' OR excluded.init_tools_cas != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.init_tools_json ELSE conversations.init_tools_json END,
	init_tools_cas = CASE WHEN excluded.init_tools_json != '' OR excluded.init_tools_cas != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.init_tools_cas ELSE conversations.init_tools_cas END,
	cur_tools_json = CASE WHEN excluded.cur_tools_json != '' OR excluded.cur_tools_cas != '' OR excluded.init_tools_json != '' OR excluded.init_tools_cas != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.cur_tools_json ELSE conversations.cur_tools_json END,
	cur_tools_cas = CASE WHEN excluded.cur_tools_json != '' OR excluded.cur_tools_cas != '' OR excluded.init_tools_json != '' OR excluded.init_tools_cas != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.cur_tools_cas ELSE conversations.cur_tools_cas END,
	system_text = excluded.system_text,
	system_text_cas = excluded.system_text_cas,
	init_system_text = CASE WHEN excluded.init_system_text != '' OR excluded.init_system_text_cas != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.init_system_text ELSE conversations.init_system_text END,
	init_system_text_cas = CASE WHEN excluded.init_system_text != '' OR excluded.init_system_text_cas != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.init_system_text_cas ELSE conversations.init_system_text_cas END,
	init_append_prompt = CASE WHEN excluded.init_append_prompt != '' OR excluded.init_append_prompt_cas != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.init_append_prompt ELSE conversations.init_append_prompt END,
	init_append_prompt_cas = CASE WHEN excluded.init_append_prompt != '' OR excluded.init_append_prompt_cas != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.init_append_prompt_cas ELSE conversations.init_append_prompt_cas END,
	session_agent_mode = CASE WHEN excluded.session_agent_mode != '' OR excluded.agy_session_id != conversations.agy_session_id THEN excluded.session_agent_mode ELSE conversations.session_agent_mode END,
	msg_count = excluded.msg_count,
	history_fp = excluded.history_fp,
	last_cached_tok = excluded.last_cached_tok,
	last_db_step_idx = excluded.last_db_step_idx,
	last_checkpoint_step_idx = excluded.last_checkpoint_step_idx,
	native_checkpoint_count = excluded.native_checkpoint_count,
	last_gen_meta_idx = excluded.last_gen_meta_idx,
	client_id = CASE WHEN excluded.client_id != '' THEN excluded.client_id ELSE conversations.client_id END,
	client_label = CASE WHEN excluded.client_label != '' THEN excluded.client_label ELSE conversations.client_label END,
	protocol = CASE WHEN excluded.protocol != '' THEN excluded.protocol ELSE conversations.protocol END,
	session_reuses = MAX(conversations.session_reuses, excluded.session_reuses),
	compaction_rollovers = MAX(conversations.compaction_rollovers, excluded.compaction_rollovers),
	state = excluded.state,
	updated_at_ms = excluded.updated_at_ms,
	hibernated_parked_json = excluded.hibernated_parked_json
`

const (
	hotHibernatedParkedEmptySentinel = "{}"
	hotSystemTextEmptySentinel       = "\x00"
)

func encodeHotHibernatedParkedJSON(raw string) string {
	if raw == "" {
		return hotHibernatedParkedEmptySentinel
	}
	return raw
}

func normalizeSnapshotSessionID(snap SessionSnapshot) SessionSnapshot {
	if snap.SessionID != "" {
		snap.SessionID = strings.ToLower(strings.TrimSpace(snap.SessionID))
	}
	return snap
}

const updateConversationHotSQL = `
UPDATE conversation_hot SET
	msg_count = ?,
	history_fp = ?,
	last_cached_tok = ?,
	last_db_step_idx = ?,
	last_checkpoint_step_idx = ?,
	native_checkpoint_count = ?,
	last_gen_meta_idx = ?,
	client_id = CASE WHEN ? != '' THEN ? ELSE client_id END,
	client_label = CASE WHEN ? != '' THEN ? ELSE client_label END,
	protocol = CASE WHEN ? != '' THEN ? ELSE protocol END,
	session_reuses = MAX(session_reuses, ?),
	compaction_rollovers = MAX(compaction_rollovers, ?),
	state = ?,
	updated_at_ms = ?,
	hibernated_parked_json = ?,
	thought_level = CASE WHEN ? != '' THEN ? ELSE thought_level END,
	cwd = CASE WHEN ? != '' THEN ? ELSE cwd END,
	latest_system_text = ?,
	latest_system_text_cas = ?,
	codec_key = CASE WHEN ? != '' THEN ? ELSE codec_key END
WHERE conv_key = ? AND agy_session_id = ?
`

const upsertConversationHotSQL = `
INSERT INTO conversation_hot (
	conv_key, agy_session_id, msg_count, history_fp, last_cached_tok, last_db_step_idx, last_checkpoint_step_idx, native_checkpoint_count, last_gen_meta_idx,
	client_id, client_label, protocol, session_reuses, compaction_rollovers, state, updated_at_ms,
	hibernated_parked_json, thought_level, cwd, latest_system_text, latest_system_text_cas, codec_key
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(conv_key) DO UPDATE SET
	agy_session_id = excluded.agy_session_id,
	msg_count = excluded.msg_count,
	history_fp = excluded.history_fp,
	last_cached_tok = excluded.last_cached_tok,
	last_db_step_idx = excluded.last_db_step_idx,
	last_checkpoint_step_idx = excluded.last_checkpoint_step_idx,
	native_checkpoint_count = excluded.native_checkpoint_count,
	last_gen_meta_idx = excluded.last_gen_meta_idx,
	client_id = CASE WHEN excluded.client_id != '' THEN excluded.client_id ELSE conversation_hot.client_id END,
	client_label = CASE WHEN excluded.client_label != '' THEN excluded.client_label ELSE conversation_hot.client_label END,
	protocol = CASE WHEN excluded.protocol != '' THEN excluded.protocol ELSE conversation_hot.protocol END,
	session_reuses = MAX(conversation_hot.session_reuses, excluded.session_reuses),
	compaction_rollovers = MAX(conversation_hot.compaction_rollovers, excluded.compaction_rollovers),
	state = excluded.state,
	updated_at_ms = excluded.updated_at_ms,
	hibernated_parked_json = excluded.hibernated_parked_json,
	thought_level = CASE WHEN excluded.thought_level != '' THEN excluded.thought_level ELSE conversation_hot.thought_level END,
	cwd = CASE WHEN excluded.cwd != '' THEN excluded.cwd ELSE conversation_hot.cwd END,
	latest_system_text = excluded.latest_system_text,
	latest_system_text_cas = excluded.latest_system_text_cas,
	codec_key = CASE WHEN excluded.codec_key != '' OR excluded.agy_session_id != conversation_hot.agy_session_id THEN excluded.codec_key ELSE conversation_hot.codec_key END
`

type sqlExecer interface {
	Exec(query string, args ...any) (sql.Result, error)
}

type encodedCASField struct {
	inline string
	cas    string
	raw    string
}

func encodeCASField(raw string) encodedCASField {
	if len(raw) < casBlobThresholdBytes {
		return encodedCASField{inline: raw}
	}
	return encodedCASField{
		cas: sha256HexString(raw),
		raw: raw,
	}
}

func (st *StateStore) putBlobCASLocked(execer sqlExecer, casHash, raw string, nowMs int64, pendingKnown map[string]int64) error {
	if casHash == "" || raw == "" {
		return nil
	}
	if pendingKnown != nil {
		if lastTouch, ok := pendingKnown[casHash]; ok && nowMs-lastTouch < blobCASRefTouchIntervalMs {
			return nil
		}
	}
	if st.casKnown != nil {
		if lastTouch, ok := st.casKnown[casHash]; ok {
			if nowMs-lastTouch < blobCASRefTouchIntervalMs {
				return nil
			}
			if res, err := execer.Exec(`UPDATE blob_cas SET last_ref_ms = ? WHERE sha256 = ?`, nowMs, casHash); err == nil && res != nil {
				if n, _ := res.RowsAffected(); n > 0 {
					if pendingKnown != nil {
						pendingKnown[casHash] = nowMs
					}
					return nil
				}
			}
		}
	}
	zblob, err := compressBlobCAS(raw)
	if err != nil {
		return err
	}
	if _, err := execer.Exec(
		`INSERT INTO blob_cas (sha256, zblob, last_ref_ms) VALUES (?, ?, ?) ON CONFLICT(sha256) DO UPDATE SET last_ref_ms = excluded.last_ref_ms`,
		casHash, zblob, nowMs,
	); err != nil {
		return err
	}
	if pendingKnown != nil {
		pendingKnown[casHash] = nowMs
	}
	return nil
}

func (st *StateStore) commitPendingCASKnownLocked(pendingKnown map[string]int64) {
	if len(pendingKnown) == 0 {
		return
	}
	if st.casKnown == nil {
		st.casKnown = make(map[string]int64, len(pendingKnown))
	}
	if len(st.casKnown)+len(pendingKnown) >= 4096 {
		clear(st.casKnown)
	}
	for k, v := range pendingKnown {
		st.casKnown[k] = v
	}
}

func (st *StateStore) hotLatestSystemTextLocked(snap SessionSnapshot) (inline string, casHash string, raw string) {
	st.committedMu.RLock()
	baseDigest, ok := st.committedBaseSysHash[snap.ConvKey]
	st.committedMu.RUnlock()
	if ok && baseDigest == computeSysTextDigest(snap.SystemText) {
		return "", "", ""
	}
	if snap.SystemText == "" {
		return hotSystemTextEmptySentinel, "", ""
	}
	if len(snap.SystemText) >= casBlobThresholdBytes {
		return "", sha256HexString(snap.SystemText), snap.SystemText
	}
	return snap.SystemText, "", ""
}

func (st *StateStore) snapshotHotUpdateArgsLocked(snap SessionSnapshot, hotSysInline, hotSysCAS, codecKey string) []any {
	return []any{
		snap.MsgCount, snap.HistoryFp, snap.LastCachedTok, snap.LastDbStepIdx, snap.LastCheckpointStepIdx, snap.NativeCheckpointCount, snap.LastGenMetaIdx,
		snap.ClientID, snap.ClientID, snap.ClientLabel, snap.ClientLabel, snap.Protocol, snap.Protocol,
		snap.SessionReuses, snap.Rollovers, snap.State, snap.UpdatedAtMs,
		encodeHotHibernatedParkedJSON(snap.HibernatedParkedJSON),
		snap.ThoughtLevel, snap.ThoughtLevel,
		snap.Cwd, snap.Cwd,
		hotSysInline, hotSysCAS,
		codecKey, codecKey,
		snap.ConvKey, snap.SessionID,
	}
}

func snapshotHotUpsertArgs(snap SessionSnapshot, codecKey string) []any {
	return []any{
		snap.ConvKey, snap.SessionID, snap.MsgCount, snap.HistoryFp, snap.LastCachedTok, snap.LastDbStepIdx, snap.LastCheckpointStepIdx, snap.NativeCheckpointCount, snap.LastGenMetaIdx,
		snap.ClientID, snap.ClientLabel, snap.Protocol, snap.SessionReuses, snap.Rollovers, snap.State, snap.UpdatedAtMs,
		encodeHotHibernatedParkedJSON(snap.HibernatedParkedJSON),
		snap.ThoughtLevel, snap.Cwd, "", "", codecKey,
	}
}

func (st *StateStore) execSnapshotUpsertOrHotLocked(execer sqlExecer, snap SessionSnapshot, nowMs int64, pendingCAS map[string]int64) (usedHot bool, err error) {
	codecKey := st.resolveSnapshotCodecKey(snap)
	if snap.BlobGen > 0 && st.IsBlobGenCommitted(snap.ConvKey, snap.BlobGen) {
		hotSysInline, hotSysCAS, hotSysRaw := st.hotLatestSystemTextLocked(snap)
		if hotSysCAS != "" {
			if cErr := st.putBlobCASLocked(execer, hotSysCAS, hotSysRaw, nowMs, pendingCAS); cErr != nil {
				return false, cErr
			}
		}
		res, uErr := execer.Exec(updateConversationHotSQL, st.snapshotHotUpdateArgsLocked(snap, hotSysInline, hotSysCAS, codecKey)...)
		if uErr != nil {
			return false, uErr
		}
		if n, _ := res.RowsAffected(); n > 0 {
			return true, nil
		}
	}
	initTools := encodeCASField(snap.InitToolsJSON)
	curTools := encodeCASField(snap.CurToolsJSON)
	sysText := encodeCASField(snap.SystemText)
	initSys := encodeCASField(snap.InitSystemText)
	initAppend := encodeCASField(snap.InitAppendPrompt)
	for _, f := range []encodedCASField{initTools, curTools, sysText, initSys, initAppend} {
		if f.cas != "" {
			if cErr := st.putBlobCASLocked(execer, f.cas, f.raw, nowMs, pendingCAS); cErr != nil {
				return false, cErr
			}
		}
	}
	args := []any{
		snap.ConvKey, snap.SessionID, snap.TenantKey, snap.Cwd, snap.ModelID, snap.ThoughtLevel,
		snap.ToolFingerprint, initTools.inline, curTools.inline, sysText.inline, initSys.inline, initAppend.inline,
		initTools.cas, curTools.cas, sysText.cas, initSys.cas, initAppend.cas,
		snap.SessionAgentMode, snap.MsgCount, snap.HistoryFp, snap.LastCachedTok, snap.LastDbStepIdx, snap.LastCheckpointStepIdx, snap.NativeCheckpointCount, snap.LastGenMetaIdx,
		snap.ClientID, snap.ClientLabel, snap.Protocol,
		snap.SessionReuses, snap.Rollovers, snap.State, snap.CreatedAtMs, snap.UpdatedAtMs, snap.HibernatedParkedJSON,
	}
	if _, err := execer.Exec(upsertConversationSQL, args...); err != nil {
		return false, err
	}
	if _, err := execer.Exec(upsertConversationHotSQL, snapshotHotUpsertArgs(snap, codecKey)...); err != nil {
		return false, err
	}
	return false, nil
}

func (st *StateStore) recordCommittedBaseSysHashLocked(snap SessionSnapshot) {
	if snap.ConvKey == "" {
		return
	}
	st.committedMu.Lock()
	if st.committedBaseSysHash == nil {
		st.committedBaseSysHash = make(map[string]sysTextDigest)
	}
	st.committedBaseSysHash[snap.ConvKey] = computeSysTextDigest(snap.SystemText)
	st.committedMu.Unlock()
}

func (st *StateStore) recordCommittedBlobGenLocked(snap SessionSnapshot) {
	st.committedMu.Lock()
	if snap.BlobGen == 0 {
		delete(st.committedBlobGen, snap.ConvKey)
	} else {
		if st.committedBlobGen == nil {
			st.committedBlobGen = make(map[string]uint64)
		}
		st.committedBlobGen[snap.ConvKey] = snap.BlobGen
	}
	st.committedMu.Unlock()
}

func (st *StateStore) isStaleSnapshotLocked(snap SessionSnapshot) bool {
	if snap.SnapSeq == 0 {
		return false
	}
	st.committedMu.RLock()
	stale := st.committedSnapSeq != nil && snap.SnapSeq < st.committedSnapSeq[snap.ConvKey]
	st.committedMu.RUnlock()
	return stale
}

func (st *StateStore) recordCommittedSnapSeqLocked(snap SessionSnapshot) {
	if snap.ConvKey == "" || snap.SnapSeq == 0 {
		return
	}
	st.committedMu.Lock()
	if st.committedSnapSeq == nil {
		st.committedSnapSeq = make(map[string]uint64)
	}
	if snap.SnapSeq > st.committedSnapSeq[snap.ConvKey] {
		st.committedSnapSeq[snap.ConvKey] = snap.SnapSeq
	}
	st.committedMu.Unlock()
}

func (st *StateStore) writeSnapshotBatch(batch []SessionSnapshot) {
	st.writeSnapshotAndKnownSidsBatch(batch, nil)
}

func (st *StateStore) writeSnapshotAndKnownSidsBatch(batch []SessionSnapshot, knownSids []string) {
	if len(batch) == 0 && len(knownSids) == 0 {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return
	}
	if len(batch) > 0 {
		filtered := batch[:0]
		for _, snap := range batch {
			snap = normalizeSnapshotSessionID(snap)
			if !st.isStaleSnapshotLocked(snap) {
				filtered = append(filtered, snap)
			}
		}
		batch = filtered
	}
	if len(batch) == 0 && len(knownSids) == 0 {
		return
	}
	if len(batch) == 0 {
		if len(knownSids) == 1 {
			if res, err := st.db.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) VALUES (?)`, knownSids[0]); err == nil {
				if n, _ := res.RowsAffected(); n > 0 {
					st.walWriteSeq.Add(1)
					st.sidSetVersion.Add(1)
				}
			} else {
				LogEvent("STORE_WRITE_ERR", "insert known gateway sid failed", map[string]any{"error": err.Error()})
			}
			return
		}
		tx, err := st.db.Begin()
		if err != nil {
			LogEvent("STORE_WRITE_ERR", "insert known gateway sids begin failed", map[string]any{"error": err.Error()})
			return
		}
		defer tx.Rollback()
		inserted := false
		for _, sid := range knownSids {
			if sid == "" {
				continue
			}
			if res, errE := tx.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) VALUES (?)`, sid); errE == nil {
				if n, _ := res.RowsAffected(); n > 0 {
					inserted = true
				}
			}
		}
		if err := tx.Commit(); err != nil {
			LogEvent("STORE_WRITE_ERR", "insert known gateway sids commit failed", map[string]any{"error": err.Error()})
			return
		}
		if inserted {
			st.walWriteSeq.Add(1)
			st.sidSetVersion.Add(1)
		}
		return
	}
	nowMs := time.Now().UnixMilli()
	if len(batch) == 1 && len(knownSids) == 0 {
		snap := batch[0]
		if snap.BlobGen > 0 && st.IsBlobGenCommitted(snap.ConvKey, snap.BlobGen) {
			hotSysInline, hotSysCAS, _ := st.hotLatestSystemTextLocked(snap)
			if hotSysCAS == "" {
				codecKey := st.resolveSnapshotCodecKey(snap)
				if res, err := st.db.Exec(updateConversationHotSQL, st.snapshotHotUpdateArgsLocked(snap, hotSysInline, "", codecKey)...); err == nil {
					if n, _ := res.RowsAffected(); n > 0 {
						st.recordCommittedSnapSeqLocked(snap)
						st.recordPromConvCounters(snap.ConvKey, snap.Rollovers, snap.SessionReuses)
						st.walWriteSeq.Add(1)
						st.convVersion.Add(1)
						return
					}
				}
			}
		}
	}
	tx, err := st.db.Begin()
	if err != nil {
		LogEvent("STORE_WRITE_ERR", "upsert session batch begin failed", map[string]any{"error": err.Error()})
		return
	}
	defer tx.Rollback()
	sidSet := make(map[string]struct{}, len(batch)+len(knownSids))
	for _, sid := range knownSids {
		if sid != "" {
			sidSet[strings.ToLower(sid)] = struct{}{}
		}
	}
	pendingCAS := make(map[string]int64)
	batchUsedHot := make([]bool, len(batch))
	for i, snap := range batch {
		usedHot, err := st.execSnapshotUpsertOrHotLocked(tx, snap, nowMs, pendingCAS)
		if err != nil {
			LogEvent("STORE_WRITE_ERR", "upsert session batch exec failed", map[string]any{"error": err.Error()})
			return
		}
		batchUsedHot[i] = usedHot
		if !usedHot && snap.SessionID != "" {
			sidSet[strings.ToLower(snap.SessionID)] = struct{}{}
		}
	}
	insertedNewSid := false
	for sid := range sidSet {
		if res, errS := tx.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) VALUES (?)`, sid); errS == nil && res != nil {
			if n, _ := res.RowsAffected(); n > 0 {
				insertedNewSid = true
			}
		}
	}
	if err := tx.Commit(); err != nil {
		LogEvent("STORE_WRITE_ERR", "upsert session batch commit failed", map[string]any{"error": err.Error()})
		return
	}
	st.commitPendingCASKnownLocked(pendingCAS)
	for i, snap := range batch {
		st.recordCommittedBlobGenLocked(snap)
		if !batchUsedHot[i] {
			st.recordCommittedBaseSysHashLocked(snap)
		}
		st.recordCommittedSnapSeqLocked(snap)
		st.recordPromConvCounters(snap.ConvKey, snap.Rollovers, snap.SessionReuses)
	}
	st.walWriteSeq.Add(1)
	st.convVersion.Add(1)
	if insertedNewSid {
		st.sidSetVersion.Add(1)
	}
}

func (st *StateStore) startSnapshotFlusherLocked() {
	if st.snapStarted {
		return
	}
	st.snapStarted = true
	st.snapWakeCh = make(chan struct{}, 1)
	st.snapStopCh = make(chan struct{})
	st.snapDoneCh = make(chan struct{})
	go st.snapshotFlusherLoop(st.snapWakeCh, st.snapStopCh, st.snapDoneCh)
}

func (st *StateStore) stopSnapshotFlusher() {
	st.snapMu.Lock()
	// Fence any UpsertSessionSnapshotAsync caller that entered snapMu before ready=false.
	st.snapMu.Unlock()
	st.Flush()
	st.snapMu.Lock()
	if !st.snapStarted {
		st.snapMu.Unlock()
		return
	}
	stopCh := st.snapStopCh
	doneCh := st.snapDoneCh
	st.snapStarted = false
	st.snapWakeCh = nil
	st.snapStopCh = nil
	st.snapDoneCh = nil
	st.snapMu.Unlock()
	close(stopCh)
	<-doneCh
}

func (st *StateStore) snapshotFlusherLoop(wakeCh, stopCh, doneCh chan struct{}) {
	defer close(doneCh)
	for {
		select {
		case <-stopCh:
			st.drainPendingSnapshots()
			return
		case <-wakeCh:
		}
		t := time.NewTimer(asyncSnapshotCoalesceDelay)
		select {
		case <-t.C:
		case <-stopCh:
			t.Stop()
			st.drainPendingSnapshots()
			return
		}
		st.drainPendingSnapshots()
	}
}

func (st *StateStore) drainPendingSnapshots() {
	for {
		st.snapMu.Lock()
		if len(st.pendingSnaps) == 0 && len(st.pendingKnownSids) == 0 {
			st.snapMu.Unlock()
			return
		}
		if st.snapFlushing {
			doneCh := st.snapFlushDone
			st.snapMu.Unlock()
			if doneCh != nil {
				<-doneCh
			}
			continue
		}
		var batch []SessionSnapshot
		var flushingSnaps map[string]SessionSnapshot
		if len(st.pendingSnaps) > 0 {
			batch = make([]SessionSnapshot, 0, len(st.pendingSnaps))
			flushingSnaps = make(map[string]SessionSnapshot, len(st.pendingSnaps))
			for k, snap := range st.pendingSnaps {
				batch = append(batch, snap)
				flushingSnaps[k] = snap
				delete(st.pendingSnaps, k)
			}
		}
		var knownSids []string
		var flushingKnown map[string]struct{}
		if len(st.pendingKnownSids) > 0 {
			knownSids = make([]string, 0, len(st.pendingKnownSids))
			flushingKnown = make(map[string]struct{}, len(st.pendingKnownSids))
			for k := range st.pendingKnownSids {
				knownSids = append(knownSids, k)
				flushingKnown[k] = struct{}{}
				delete(st.pendingKnownSids, k)
			}
		}
		st.flushingSnaps = flushingSnaps
		st.flushingKnownSids = flushingKnown
		st.snapFlushing = true
		flushDone := make(chan struct{})
		st.snapFlushDone = flushDone
		st.snapMu.Unlock()

		st.writeSnapshotAndKnownSidsBatch(batch, knownSids)

		st.snapMu.Lock()
		st.flushingSnaps = nil
		st.flushingKnownSids = nil
		st.snapFlushing = false
		st.snapFlushDone = nil
		close(flushDone)
		more := len(st.pendingSnaps) > 0 || len(st.pendingKnownSids) > 0
		st.snapMu.Unlock()
		if !more {
			return
		}
	}
}

// EnqueueKnownGatewaySid durably queues sid into known_gateway_sids via the coalesced
// snapshot flusher without spawning detached goroutines. Safe across Flush and Close.
func (st *StateStore) EnqueueKnownGatewaySid(sid string) {
	if st == nil || !st.ready.Load() {
		return
	}
	low := strings.ToLower(strings.TrimSpace(sid))
	if low == "" {
		return
	}
	st.snapMu.Lock()
	if !st.ready.Load() {
		st.snapMu.Unlock()
		return
	}
	if st.pendingKnownSids == nil {
		st.pendingKnownSids = make(map[string]struct{})
	}
	if _, exists := st.pendingKnownSids[low]; exists {
		st.snapMu.Unlock()
		return
	}
	st.pendingKnownSids[low] = struct{}{}
	st.startSnapshotFlusherLocked()
	wakeCh := st.snapWakeCh
	st.snapMu.Unlock()
	if wakeCh != nil {
		select {
		case wakeCh <- struct{}{}:
		default:
		}
	}
}

func (st *StateStore) Flush() {
	for {
		st.drainPendingSnapshots()
		st.snapMu.Lock()
		flushing := st.snapFlushing
		doneCh := st.snapFlushDone
		hasMore := len(st.pendingSnaps) > 0 || len(st.pendingKnownSids) > 0
		var syncDone chan struct{}
		for _, e := range st.syncFlushingSnaps {
			if e.done != nil {
				syncDone = e.done
				break
			}
		}
		st.snapMu.Unlock()
		if !flushing && !hasMore && syncDone == nil {
			return
		}
		if flushing && doneCh != nil {
			<-doneCh
		}
		if syncDone != nil {
			<-syncDone
		}
	}
}

// beginSyncSnapshotFlush atomically transitions a synchronous snapshot write into
// syncFlushingSnaps inside the same snapMu critical section that removes any superseded
// pendingSnaps entry, eliminating the visibility gap between snapMu.Unlock() and tx.Commit().
func (st *StateStore) beginSyncSnapshotFlush(snap SessionSnapshot) func() {
	norm := normalizeSnapshotSessionID(snap)
	var done chan struct{}
	for {
		st.snapMu.Lock()
		if st.snapFlushing {
			doneCh := st.snapFlushDone
			st.snapMu.Unlock()
			if doneCh != nil {
				<-doneCh
			}
			continue
		}
		if prev, exists := st.syncFlushingSnaps[norm.ConvKey]; exists && prev.done != nil {
			prevDone := prev.done
			st.snapMu.Unlock()
			<-prevDone
			continue
		}
		if st.pendingSnaps != nil {
			if prev, exists := st.pendingSnaps[norm.ConvKey]; exists {
				if norm.SnapSeq == 0 || prev.SnapSeq == 0 || norm.SnapSeq >= prev.SnapSeq {
					delete(st.pendingSnaps, norm.ConvKey)
				}
			}
		}
		if st.syncFlushingSnaps == nil {
			st.syncFlushingSnaps = make(map[string]syncFlushingEntry)
		}
		done = make(chan struct{})
		st.syncFlushingSnaps[norm.ConvKey] = syncFlushingEntry{snap: norm, done: done}
		st.snapMu.Unlock()
		break
	}
	return func() {
		st.snapMu.Lock()
		if cur, ok := st.syncFlushingSnaps[norm.ConvKey]; ok && cur.done == done {
			delete(st.syncFlushingSnaps, norm.ConvKey)
		}
		close(done)
		st.snapMu.Unlock()
	}
}

func (st *StateStore) UpsertSession(s *AcpProjectSession) {
	snap, ok := captureSessionSnapshotForStore(s, st)
	if !ok {
		return
	}
	st.UpsertSessionSnapshot(snap)
}

func (st *StateStore) UpsertSessionSnapshot(snap SessionSnapshot) {
	if snap.ConvKey == "" || strings.HasPrefix(snap.ConvKey, "util:") {
		return
	}
	snap = normalizeSnapshotSessionID(snap)
	if st.isStaleSnapshotLocked(snap) {
		return
	}
	finishSync := st.beginSyncSnapshotFlush(snap)
	defer finishSync()
	st.writeSnapshotBatch([]SessionSnapshot{snap})
}

func (st *StateStore) UpsertSessionAsync(s *AcpProjectSession) {
	if !st.ready.Load() {
		return
	}
	snap, ok := captureSessionSnapshotForStore(s, st)
	if !ok {
		return
	}
	st.UpsertSessionSnapshotAsync(snap)
}

func (st *StateStore) UpsertSessionSnapshotAsync(snap SessionSnapshot) {
	if !st.ready.Load() || snap.ConvKey == "" || strings.HasPrefix(snap.ConvKey, "util:") {
		return
	}
	if st.isStaleSnapshotLocked(snap) {
		return
	}
	for {
		st.snapMu.Lock()
		if !st.ready.Load() {
			st.snapMu.Unlock()
			return
		}
		if st.pendingSnaps == nil {
			st.pendingSnaps = make(map[string]SessionSnapshot)
		}
		if prev, exists := st.pendingSnaps[snap.ConvKey]; exists {
			if snap.SnapSeq == 0 || snap.SnapSeq >= prev.SnapSeq {
				st.pendingSnaps[snap.ConvKey] = snap
			}
			st.startSnapshotFlusherLocked()
			wakeCh := st.snapWakeCh
			st.snapMu.Unlock()
			if wakeCh != nil {
				select {
				case wakeCh <- struct{}{}:
				default:
				}
			}
			return
		}
		if len(st.pendingSnaps) >= maxPendingSessionSnapshots {
			if st.snapFlushing && st.snapFlushDone != nil {
				doneCh := st.snapFlushDone
				st.snapMu.Unlock()
				<-doneCh
				continue
			}
			if prev, exists := st.syncFlushingSnaps[snap.ConvKey]; exists && prev.done != nil {
				prevDone := prev.done
				st.snapMu.Unlock()
				<-prevDone
				continue
			}
			norm := normalizeSnapshotSessionID(snap)
			if st.syncFlushingSnaps == nil {
				st.syncFlushingSnaps = make(map[string]syncFlushingEntry)
			}
			done := make(chan struct{})
			st.syncFlushingSnaps[norm.ConvKey] = syncFlushingEntry{snap: norm, done: done}
			st.snapMu.Unlock()
			func() {
				defer func() {
					st.snapMu.Lock()
					if cur, ok := st.syncFlushingSnaps[norm.ConvKey]; ok && cur.done == done {
						delete(st.syncFlushingSnaps, norm.ConvKey)
					}
					close(done)
					st.snapMu.Unlock()
				}()
				st.writeSnapshotBatch([]SessionSnapshot{norm})
			}()
			return
		}
		st.pendingSnaps[snap.ConvKey] = snap
		st.startSnapshotFlusherLocked()
		wakeCh := st.snapWakeCh
		st.snapMu.Unlock()
		if wakeCh != nil {
			select {
			case wakeCh <- struct{}{}:
			default:
			}
		}
		return
	}
}

func (st *StateStore) InsertTurnAndUpsertSession(s *AcpProjectSession, entry TurnHistoryEntry) {
	if s == nil || strings.HasPrefix(s.ConvKey, "util:") {
		return
	}
	snap, hasSnap := captureSessionSnapshotForStore(s, st)
	st.InsertTurnWithSnapshot(snap, hasSnap, s.ConvKey, entry)
}

func (st *StateStore) InsertTurnWithSnapshot(snap SessionSnapshot, hasSnap bool, convKey string, entry TurnHistoryEntry) {
	if convKey == "" || strings.HasPrefix(convKey, "util:") {
		return
	}
	if !hasSnap {
		st.InsertTurn(convKey, entry)
		return
	}
	snap = normalizeSnapshotSessionID(snap)
	finishSync := st.beginSyncSnapshotFlush(snap)
	defer finishSync()
	entry.SessionID = strings.ToLower(strings.TrimSpace(entry.SessionID))
	inTok, crTok, outTok, rawIn, rawCr, steps := extractTurnInsertTokens(entry)
	src := extractTurnInsertSource(entry)

	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return
	}
	tx, err := st.db.Begin()
	if err != nil {
		LogEvent("STORE_WRITE_ERR", "insert turn+session begin failed", map[string]any{"error": err.Error()})
		return
	}
	defer tx.Rollback()
	if _, err := tx.Exec(insertTurnSQL,
		convKey, entry.SessionID, entry.TurnIndex, entry.Mode, entry.Model, entry.ThoughtLevel,
		entry.StopReason, entry.ElapsedMs, entry.TtftMs, entry.UpstreamTtftMs, entry.StreamMs, entry.Tps, entry.DecodeTps, inTok, crTok, outTok,
		rawIn, rawCr, entry.ThinkingTokens, entry.ThinkingMs, entry.RetryCount, steps, src, entry.CacheHitRate, entry.CompletedAtMs,
		entry.ServedModel, entry.CacheMiss, entry.ClientID, entry.ClientLabel, entry.Protocol,
	); err != nil {
		LogEvent("STORE_WRITE_ERR", "insert turn failed", map[string]any{"error": err.Error()})
		return
	}
	nowMs := time.Now().UnixMilli()
	pendingCAS := make(map[string]int64)
	usedHot := false
	staleSnap := st.isStaleSnapshotLocked(snap)
	if !staleSnap {
		var upErr error
		usedHot, upErr = st.execSnapshotUpsertOrHotLocked(tx, snap, nowMs, pendingCAS)
		if upErr != nil {
			LogEvent("STORE_WRITE_ERR", "upsert session failed", map[string]any{"error": upErr.Error()})
			return
		}
	}
	insertedNewSid := false
	if !usedHot || entry.SessionID != snap.SessionID {
		if entry.SessionID != "" {
			if res, errS := tx.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) VALUES (?)`, strings.ToLower(entry.SessionID)); errS == nil && res != nil {
				if n, _ := res.RowsAffected(); n > 0 {
					insertedNewSid = true
				}
			}
		}
		if snap.SessionID != "" && snap.SessionID != entry.SessionID {
			if res, errS := tx.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) VALUES (?)`, strings.ToLower(snap.SessionID)); errS == nil && res != nil {
				if n, _ := res.RowsAffected(); n > 0 {
					insertedNewSid = true
				}
			}
		}
	}
	if err := tx.Commit(); err != nil {
		LogEvent("STORE_WRITE_ERR", "insert turn+session commit failed", map[string]any{"error": err.Error()})
		return
	}
	st.commitPendingCASKnownLocked(pendingCAS)
	st.recordPromTurn(entry, inTok, crTok, outTok, src)
	if !staleSnap {
		st.recordCommittedBlobGenLocked(snap)
		if !usedHot {
			st.recordCommittedBaseSysHashLocked(snap)
		}
		st.recordCommittedSnapSeqLocked(snap)
		st.recordPromConvCounters(snap.ConvKey, snap.Rollovers, snap.SessionReuses)
	}
	st.walWriteSeq.Add(1)
	st.turnsVersion.Add(1)
	if !staleSnap {
		st.convVersion.Add(1)
	}
	if insertedNewSid {
		st.sidSetVersion.Add(1)
	}
}

const insertTurnSQL = `
INSERT INTO turns (
	conv_key, agy_session_id, turn_idx, mode, model_id, thought_level,
	stop_reason, elapsed_ms, ttft_ms, upstream_ttft_ms, stream_ms, tps, decode_tps, in_tok, cached_tok, out_tok,
	raw_in_tok, raw_cr_tok, thinking_tok, thinking_ms, retry_count, steps_in_prompt, usage_source,
	cache_hit_rate, completed_at_ms, served_model, cache_miss, client_id, client_label, protocol
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`

func extractTurnInsertTokens(entry TurnHistoryEntry) (inTok, crTok, outTok, rawIn, rawCr, steps int) {
	steps = 1
	if entry.Usage != nil {
		inTok = entry.Usage.InputTokens
		crTok = entry.Usage.CachedReadTokens
		outTok = entry.Usage.OutputTokens
		rawIn = entry.Usage.RawUncachedInputTokens
		rawCr = entry.Usage.RawTpuCachedTokens
		if entry.Usage.StepsInPrompt > 0 || entry.Usage.UsageSource == "none" {
			steps = entry.Usage.StepsInPrompt
		}
	}
	return inTok, crTok, outTok, rawIn, rawCr, steps
}

func extractTurnInsertSource(entry TurnHistoryEntry) string {
	if entry.Usage != nil && entry.Usage.UsageSource != "" {
		return entry.Usage.UsageSource
	}
	return "estimate"
}

func (st *StateStore) InsertTurn(convKey string, entry TurnHistoryEntry) {
	if strings.HasPrefix(convKey, "util:") {
		return
	}
	entry.SessionID = strings.ToLower(strings.TrimSpace(entry.SessionID))
	inTok, crTok, outTok, rawIn, rawCr, steps := extractTurnInsertTokens(entry)
	src := extractTurnInsertSource(entry)
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return
	}
	_, err := st.db.Exec(insertTurnSQL,
		convKey, entry.SessionID, entry.TurnIndex, entry.Mode, entry.Model, entry.ThoughtLevel,
		entry.StopReason, entry.ElapsedMs, entry.TtftMs, entry.UpstreamTtftMs, entry.StreamMs, entry.Tps, entry.DecodeTps, inTok, crTok, outTok,
		rawIn, rawCr, entry.ThinkingTokens, entry.ThinkingMs, entry.RetryCount, steps, src, entry.CacheHitRate, entry.CompletedAtMs,
		entry.ServedModel, entry.CacheMiss, entry.ClientID, entry.ClientLabel, entry.Protocol,
	)
	if err != nil {
		LogEvent("STORE_WRITE_ERR", "insert turn failed", map[string]any{"error": err.Error()})
		return
	}
	insertedNewSid := false
	if entry.SessionID != "" {
		if res, errS := st.db.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) VALUES (?)`, strings.ToLower(entry.SessionID)); errS == nil && res != nil {
			if n, _ := res.RowsAffected(); n > 0 {
				insertedNewSid = true
			}
		}
	}
	st.recordPromTurn(entry, inTok, crTok, outTok, src)
	st.walWriteSeq.Add(1)
	st.turnsVersion.Add(1)
	if insertedNewSid {
		st.sidSetVersion.Add(1)
	}
}

func scanRestoredConvRow(scan func(dest ...any) error) (restoredConvRow, error) {
	var r restoredConvRow
	err := scan(
		&r.convKey, &r.sid, &r.tenantKey, &r.cwd, &r.modelID, &r.tier,
		&r.toolFp,
		&r.initToolsJSON, &r.initToolsCAS,
		&r.curToolsJSON, &r.curToolsCAS,
		&r.sysText, &r.sysTextCAS,
		&r.initSysText, &r.initSysTextCAS,
		&r.initAppendPrompt, &r.initAppendCAS,
		&r.sessionAgentMode,
		&r.msgCnt, &r.histFp, &r.lastCached, &r.lastDbIdx, &r.lastCpIdx, &r.nativeCpCnt, &r.lastGenIdx,
		&r.clientID, &r.clientLabel, &r.protocol,
		&r.reuses, &r.rolls, &r.createdMs, &r.updatedMs, &r.hibParkedJSON,
		&r.codecKey,
	)
	return r, err
}

func (st *StateStore) fetchBlobCASBatch(rDB *sql.DB, hashes []string) map[string]string {
	out := make(map[string]string, len(hashes))
	if len(hashes) == 0 {
		return out
	}
	var missing []string
	seen := make(map[string]struct{}, len(hashes))
	for _, h := range hashes {
		if h == "" {
			continue
		}
		if _, dup := seen[h]; dup {
			continue
		}
		seen[h] = struct{}{}
		if st != nil && st.casReadCache != nil {
			if val, ok := st.casReadCache.Get(h); ok {
				out[h] = val
				continue
			}
		}
		missing = append(missing, h)
	}
	if len(missing) == 0 || rDB == nil {
		return out
	}
	const chunkSize = 200
	for start := 0; start < len(missing); start += chunkSize {
		end := start + chunkSize
		if end > len(missing) {
			end = len(missing)
		}
		chunk := missing[start:end]
		args := make([]any, len(chunk))
		for i, h := range chunk {
			args[i] = h
		}
		rows, err := rDB.Query(`SELECT sha256, zblob FROM blob_cas WHERE sha256 IN (`+sqlInPlaceholders(len(chunk))+`)`, args...)
		if err != nil {
			continue
		}
		for rows.Next() {
			var h string
			var zblob []byte
			if rows.Scan(&h, &zblob) != nil {
				continue
			}
			val, dErr := decompressBlobCAS(zblob)
			if dErr != nil {
				LogEvent("STORE_CAS_ERR", "failed to decompress blob_cas entry", map[string]any{"sha256": h, "error": dErr.Error()})
				continue
			}
			out[h] = val
			if st != nil && st.casReadCache != nil {
				st.casReadCache.Put(h, val)
			}
		}
		_ = rows.Close()
	}
	return out
}

func (st *StateStore) resolveRestoredConvRows(rDB *sql.DB, rows []restoredConvRow) {
	if len(rows) == 0 {
		return
	}
	var hashes []string
	for i := range rows {
		r := &rows[i]
		if r.initToolsCAS != "" {
			hashes = append(hashes, r.initToolsCAS)
		}
		if r.curToolsCAS != "" {
			hashes = append(hashes, r.curToolsCAS)
		}
		if r.sysTextCAS != "" {
			hashes = append(hashes, r.sysTextCAS)
		}
		if r.initSysTextCAS != "" {
			hashes = append(hashes, r.initSysTextCAS)
		}
		if r.initAppendCAS != "" {
			hashes = append(hashes, r.initAppendCAS)
		}
	}
	if len(hashes) == 0 {
		return
	}
	resolved := st.fetchBlobCASBatch(rDB, hashes)
	for i := range rows {
		r := &rows[i]
		if r.initToolsCAS != "" {
			if val, ok := resolved[r.initToolsCAS]; ok {
				r.initToolsJSON = val
			}
		}
		if r.curToolsCAS != "" {
			if val, ok := resolved[r.curToolsCAS]; ok {
				r.curToolsJSON = val
			}
		}
		if r.sysTextCAS != "" {
			if val, ok := resolved[r.sysTextCAS]; ok {
				r.sysText = val
			}
		}
		if r.initSysTextCAS != "" {
			if val, ok := resolved[r.initSysTextCAS]; ok {
				r.initSysText = val
			}
		}
		if r.initAppendCAS != "" {
			if val, ok := resolved[r.initAppendCAS]; ok {
				r.initAppendPrompt = val
			}
		}
	}
}

func (st *StateStore) resolveRestoredConvRow(rDB *sql.DB, r *restoredConvRow) {
	if r == nil {
		return
	}
	if r.initToolsCAS == "" && r.curToolsCAS == "" && r.sysTextCAS == "" && r.initSysTextCAS == "" && r.initAppendCAS == "" {
		return
	}
	slice := []restoredConvRow{*r}
	st.resolveRestoredConvRows(rDB, slice)
	*r = slice[0]
}

type genMetaBackfill struct {
	convKey string
	maxGen  int
}

func buildSessionFromRow(rDB *sql.DB, r restoredConvRow, backfills *[]genMetaBackfill) *AcpProjectSession {
	sess := NewAcpProjectSession(r.convKey, r.cwd, r.sysText)
	sess.persistedInDB = true
	if r.initSysText != "" {
		sess.InitialSystemText = r.initSysText
	} else {
		sess.InitialSystemText = r.sysText
	}
	sess.InitialAppendPrompt = r.initAppendPrompt
	sess.SessionAgentMode = r.sessionAgentMode
	if r.tenantKey != "" {
		sess.TenantKey = r.tenantKey
	}
	effectiveCodecKey := strings.TrimSpace(r.codecKey)
	if effectiveCodecKey == "" {
		effectiveCodecKey = sess.TenantKey
	}
	if effectiveCodecKey != "" {
		setSessionCodecKeyLocked(sess, effectiveCodecKey)
		sess.Codec.SetTenantKey(effectiveCodecKey)
	}
	sess.HibernatedSessionID = r.sid
	if r.hibParkedJSON != "" {
		var hibMeta map[string]HibernatedCallMeta
		if json.Unmarshal([]byte(r.hibParkedJSON), &hibMeta) == nil && len(hibMeta) > 0 {
			sess.HibernatedParkedCalls = hibMeta
			sess.HibernatedParkedCallIDs = make(map[string]bool, len(hibMeta))
			for cid := range hibMeta {
				if cid != "" {
					sess.HibernatedParkedCallIDs[cid] = true
				}
			}
		}
	}
	sess.ModelID = r.modelID
	sess.ThoughtLevel = r.tier
	sess.ToolFingerprint = r.toolFp
	if r.initToolsJSON != "" {
		var initCat []ToolDef
		if unmarshalJSONPreserveNumbers([]byte(r.initToolsJSON), &initCat) == nil && len(initCat) > 0 {
			sess.DeclaredMcpTools = make(map[string]bool, len(initCat))
			for i := range initCat {
				if initCat[i].McpName == "" {
					initCat[i].McpName = mcpToolName(initCat[i].Name)
				}
				sess.DeclaredMcpTools[initCat[i].Name] = true
				sess.McpToHostMap[initCat[i].McpName] = initCat[i].Name
			}
			sess.InitialToolsCatalog = initCat
		}
	}
	if r.curToolsJSON != "" && r.curToolsJSON != r.initToolsJSON {
		var curCat []ToolDef
		if unmarshalJSONPreserveNumbers([]byte(r.curToolsJSON), &curCat) == nil && len(curCat) > 0 {
			for i := range curCat {
				if curCat[i].McpName == "" {
					curCat[i].McpName = mcpToolName(curCat[i].Name)
				}
				sess.McpToHostMap[curCat[i].McpName] = curCat[i].Name
			}
			sess.ToolsCatalog = curCat
		}
	} else if len(sess.InitialToolsCatalog) > 0 {
		sess.ToolsCatalog = sess.InitialToolsCatalog
	}
	sess.MessageCount = r.msgCnt
	sess.lastTurnAssistant = r.msgCnt > 0
	sess.HistoryFingerprint = r.histFp
	sess.LastCachedReadTokens = r.lastCached
	sess.LastSeenDbStepIdx = r.lastDbIdx
	sess.LastSeenCheckpointStepIdx = r.lastCpIdx
	sess.NativeCheckpointCount = r.nativeCpCnt
	sess.LastSeenGenMetaIdx = r.lastGenIdx
	if sess.LastSeenGenMetaIdx < 0 && r.sid != "" && r.msgCnt > 0 {
		if maxGen := ReadMaxSessionGenMetadataIdx(r.sid); maxGen >= 0 {
			sess.LastSeenGenMetaIdx = maxGen
			if backfills != nil {
				*backfills = append(*backfills, genMetaBackfill{convKey: r.convKey, maxGen: maxGen})
			}
		}
	}
	if r.clientID != "" {
		sess.ClientID = r.clientID
		sess.ClientLabel = r.clientLabel
		sess.Protocol = r.protocol
	} else {
		ci := InferHistoricalClientIdentity(r.convKey, r.sysText, r.initToolsJSON, r.curToolsJSON)
		sess.ClientID = ci.ID
		sess.ClientLabel = ci.Label
		sess.Protocol = ci.Protocol
	}
	sess.SessionReuses = r.reuses
	sess.CompactionRollovers = r.rolls
	sess.CreatedAt = time.UnixMilli(r.createdMs)
	sess.LastUsedAt = time.UnixMilli(r.updatedMs)

	var totalCnt, maxTurnIdx int
	if rDB != nil {
		_ = rDB.QueryRow(`SELECT COUNT(*), COALESCE(MAX(turn_idx), 0) FROM turns WHERE conv_key = ?`, r.convKey).Scan(&totalCnt, &maxTurnIdx)
	}
	if maxTurnIdx > totalCnt {
		totalCnt = maxTurnIdx
	}
	sess.TotalTurns = totalCnt

	// Load up to 16 most recent turns for this conversation in chronological order
	// (matching hibernated retention to keep restored session RAM bounded).
	if rDB != nil {
		tRows, err := rDB.Query(`
SELECT turn_idx, completed_at_ms, agy_session_id, mode, elapsed_ms, ttft_ms, upstream_ttft_ms, stream_ms, tps, decode_tps,
       thinking_tok, thinking_ms, retry_count, in_tok, cached_tok, out_tok, raw_in_tok, raw_cr_tok,
       steps_in_prompt, usage_source, cache_hit_rate, stop_reason, model_id, thought_level,
       served_model, cache_miss, client_id, client_label, protocol
FROM (
	SELECT id, turn_idx, completed_at_ms, agy_session_id, mode, elapsed_ms, ttft_ms, upstream_ttft_ms, stream_ms, tps, decode_tps,
	       thinking_tok, thinking_ms, retry_count, in_tok, cached_tok, out_tok, raw_in_tok, raw_cr_tok,
	       steps_in_prompt, usage_source, cache_hit_rate, stop_reason, model_id, thought_level,
	       served_model, cache_miss, client_id, client_label, protocol
	FROM turns
	WHERE conv_key = ?
	ORDER BY id DESC
	LIMIT 16
)
ORDER BY id ASC
`, r.convKey)
		if err == nil {
			for tRows.Next() {
				var te TurnHistoryEntry
				var u TurnUsage
				if err := tRows.Scan(
					&te.TurnIndex, &te.CompletedAtMs, &te.SessionID, &te.Mode, &te.ElapsedMs, &te.TtftMs, &te.UpstreamTtftMs, &te.StreamMs, &te.Tps, &te.DecodeTps,
					&te.ThinkingTokens, &te.ThinkingMs, &te.RetryCount, &u.InputTokens, &u.CachedReadTokens, &u.OutputTokens, &u.RawUncachedInputTokens, &u.RawTpuCachedTokens,
					&u.StepsInPrompt, &u.UsageSource, &te.CacheHitRate, &te.StopReason, &te.Model, &te.ThoughtLevel,
					&te.ServedModel, &te.CacheMiss, &te.ClientID, &te.ClientLabel, &te.Protocol,
				); err == nil {
					te.Ts = time.UnixMilli(te.CompletedAtMs).UTC().Format(time.RFC3339)
					te.HasThinking = te.ThinkingTokens > 0
					if te.ClientID == "" {
						te.ClientID = sess.ClientID
						te.ClientLabel = sess.ClientLabel
					}
					if te.Protocol == "" {
						te.Protocol = sess.Protocol
					}
					if te.StreamMs > te.ElapsedMs && te.ElapsedMs > 0 {
						if te.ElapsedMs > te.TtftMs && te.TtftMs > 0 {
							te.StreamMs = te.ElapsedMs - te.TtftMs
						} else {
							te.StreamMs = te.ElapsedMs
						}
					}
					if u.OutputTokens > 0 && (te.StreamMs > 0 || (te.TtftMs > 0 && te.ElapsedMs > te.TtftMs)) {
						_, te.StreamMs, _, _, te.DecodeTps = computeStepTiming(te.TtftMs, te.StreamMs, te.ElapsedMs, u.OutputTokens)
					}
					if te.StreamMs > 0 && te.ThinkingMs > te.StreamMs {
						te.ThinkingMs = te.StreamMs
					}
					if te.ThinkingMs == 0 && te.ThinkingTokens > 0 && te.StreamMs > 0 && u.OutputTokens >= te.ThinkingTokens {
						te.ThinkingMs = int(math.Round(float64(te.StreamMs) * float64(te.ThinkingTokens) / float64(u.OutputTokens)))
					}
					u.GenTtftMs = te.UpstreamTtftMs
					u.StreamMs = te.StreamMs
					u.DecodeTps = te.DecodeTps
					if (u.UsageSource == "db" || u.UsageSource == "acp") && u.StepsInPrompt > 0 {
						u.Generations = u.StepsInPrompt
					}
					uCopy := u
					te.Usage = &uCopy
					sess.TurnHistory = append(sess.TurnHistory, te)
				}
			}
			_ = tRows.Close()
		}
	}
	// Repair legacy #151 ring-cap collisions in restored history so dashboard turn numbers are monotonic.
	if n := len(sess.TurnHistory); n > 1 && sess.TotalTurns >= n {
		hasCollision := false
		for i := 1; i < n; i++ {
			if sess.TurnHistory[i].TurnIndex <= sess.TurnHistory[i-1].TurnIndex {
				hasCollision = true
				break
			}
		}
		if hasCollision {
			startIdx := sess.TotalTurns - n + 1
			for i := 0; i < n; i++ {
				sess.TurnHistory[i].TurnIndex = startIdx + i
			}
		}
	}
	return sess
}

func (st *StateStore) applyGenMetaBackfills(backfills []genMetaBackfill) {
	if len(backfills) == 0 {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return
	}
	tx, err := st.db.Begin()
	if err != nil {
		return
	}
	stmtConv, err1 := tx.Prepare(`UPDATE conversations SET last_gen_meta_idx = ? WHERE conv_key = ?`)
	stmtHot, err2 := tx.Prepare(`UPDATE conversation_hot SET last_gen_meta_idx = ? WHERE conv_key = ?`)
	if err1 != nil || err2 != nil {
		if stmtConv != nil {
			_ = stmtConv.Close()
		}
		if stmtHot != nil {
			_ = stmtHot.Close()
		}
		_ = tx.Rollback()
		return
	}
	for _, b := range backfills {
		_, _ = stmtConv.Exec(b.maxGen, b.convKey)
		_, _ = stmtHot.Exec(b.maxGen, b.convKey)
	}
	_ = stmtConv.Close()
	_ = stmtHot.Close()
	if err := tx.Commit(); err != nil {
		_ = tx.Rollback()
		return
	}
	st.walWriteSeq.Add(1)
}

func isUniqueSessionIDWithDB(rDB *sql.DB, sid string) bool {
	if rDB == nil || sid == "" {
		return false
	}
	var cnt int
	if err := rDB.QueryRow(`SELECT COUNT(*) FROM conversations WHERE agy_session_id = ?`, sid).Scan(&cnt); err != nil {
		return false
	}
	return cnt == 1
}

const selectRestoredConvPrefix = `
SELECT c.conv_key, c.agy_session_id, c.tenant_key,
       COALESCE(NULLIF(h.cwd, ''), c.cwd),
       c.model_id,
       COALESCE(NULLIF(h.thought_level, ''), c.thought_level),
       c.tool_fp,
       c.init_tools_json, c.init_tools_cas,
       c.cur_tools_json, c.cur_tools_cas,
       CASE
           WHEN h.latest_system_text = char(0) THEN ''
           WHEN COALESCE(h.latest_system_text_cas, '') != '' THEN ''
           WHEN COALESCE(h.latest_system_text, '') != '' THEN h.latest_system_text
           WHEN COALESCE(c.system_text_cas, '') != '' THEN ''
           ELSE c.system_text
       END,
       CASE
           WHEN h.latest_system_text = char(0) THEN ''
           WHEN COALESCE(h.latest_system_text_cas, '') != '' THEN h.latest_system_text_cas
           WHEN COALESCE(h.latest_system_text, '') != '' THEN ''
           ELSE c.system_text_cas
       END,
       c.init_system_text, c.init_system_text_cas,
       c.init_append_prompt, c.init_append_prompt_cas,
       c.session_agent_mode,
       COALESCE(h.msg_count, c.msg_count),
       COALESCE(h.history_fp, c.history_fp),
       COALESCE(h.last_cached_tok, c.last_cached_tok),
       COALESCE(h.last_db_step_idx, c.last_db_step_idx),
       COALESCE(h.last_checkpoint_step_idx, c.last_checkpoint_step_idx),
       COALESCE(h.native_checkpoint_count, c.native_checkpoint_count),
       COALESCE(h.last_gen_meta_idx, c.last_gen_meta_idx),
       COALESCE(NULLIF(h.client_id, ''), c.client_id),
       COALESCE(NULLIF(h.client_label, ''), c.client_label),
       COALESCE(NULLIF(h.protocol, ''), c.protocol),
       MAX(c.session_reuses, COALESCE(h.session_reuses, 0)),
       MAX(c.compaction_rollovers, COALESCE(h.compaction_rollovers, 0)),
       c.created_at_ms,
       MAX(c.updated_at_ms, COALESCE(h.updated_at_ms, 0)),
       CASE
           WHEN h.hibernated_parked_json = '{}' THEN ''
           WHEN COALESCE(h.hibernated_parked_json, '') != '' THEN h.hibernated_parked_json
           ELSE c.hibernated_parked_json
       END,
       COALESCE(h.codec_key, '')
FROM conversations c
LEFT JOIN conversation_hot h ON h.conv_key = c.conv_key AND h.agy_session_id = c.agy_session_id
`

const restoreIdentityHotLookupSQL = `
SELECT conv_key
FROM conversation_hot
WHERE history_fp = ? AND cwd = ? AND updated_at_ms >= ?
  AND agy_session_id != '' AND msg_count > 0
ORDER BY updated_at_ms DESC
LIMIT 8
`

const restoreFpHotLookupSQL = `
SELECT conv_key
FROM conversation_hot
WHERE history_fp = ? AND cwd = ? AND updated_at_ms >= ?
  AND conv_key GLOB 'fp:*' AND agy_session_id != '' AND msg_count > 0 AND msg_count <= ?
ORDER BY updated_at_ms DESC
LIMIT 8
`

func (st *StateStore) flushIfPending(convKey string) {
	for {
		st.snapMu.Lock()
		_, hasPending := st.pendingSnaps[convKey]
		flushing := st.snapFlushing
		var syncDone chan struct{}
		if entry, ok := st.syncFlushingSnaps[convKey]; ok {
			syncDone = entry.done
		}
		st.snapMu.Unlock()
		if syncDone != nil {
			<-syncDone
			continue
		}
		if hasPending || flushing {
			st.Flush()
			continue
		}
		return
	}
}

func mergeInMemorySnap(dst map[string]SessionSnapshot, k string, raw SessionSnapshot) {
	norm := normalizeSnapshotSessionID(raw)
	if cur, exists := dst[k]; exists {
		if cur.SnapSeq > 0 && norm.SnapSeq > 0 && cur.SnapSeq > norm.SnapSeq {
			return
		}
	}
	dst[k] = norm
}

func (st *StateStore) snapshotInMemoryPendingSnaps() map[string]SessionSnapshot {
	st.snapMu.Lock()
	n := len(st.pendingSnaps) + len(st.flushingSnaps) + len(st.syncFlushingSnaps)
	if n == 0 {
		st.snapMu.Unlock()
		return nil
	}
	out := make(map[string]SessionSnapshot, n)
	for k, v := range st.flushingSnaps {
		mergeInMemorySnap(out, k, v)
	}
	for k, e := range st.syncFlushingSnaps {
		mergeInMemorySnap(out, k, e.snap)
	}
	for k, v := range st.pendingSnaps {
		mergeInMemorySnap(out, k, v)
	}
	st.snapMu.Unlock()
	for k, v := range out {
		if st.isStaleSnapshotLocked(v) {
			delete(out, k)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func isUniqueSessionIDExcludingConvKey(rDB *sql.DB, inMem map[string]SessionSnapshot, convKey, sid string) bool {
	if sid == "" {
		return false
	}
	for ck, snap := range inMem {
		if ck != convKey && snap.SessionID == sid {
			return false
		}
	}
	if rDB == nil {
		return true
	}
	rows, err := rDB.Query(`SELECT conv_key FROM conversations WHERE agy_session_id = ? AND conv_key != ? LIMIT 4`, sid, convKey)
	if err != nil {
		return false
	}
	defer rows.Close()
	for rows.Next() {
		var otherCK string
		if rows.Scan(&otherCK) != nil {
			continue
		}
		if override, ok := inMem[otherCK]; ok && override.SessionID != sid {
			continue
		}
		return false
	}
	return true
}

func (st *StateStore) restoreRowFromPendingSnap(rDB *sql.DB, snap SessionSnapshot) restoredConvRow {
	r := restoredConvRow{
		convKey:          snap.ConvKey,
		sid:              snap.SessionID,
		tenantKey:        snap.TenantKey,
		cwd:              snap.Cwd,
		modelID:          snap.ModelID,
		tier:             snap.ThoughtLevel,
		toolFp:           snap.ToolFingerprint,
		initToolsJSON:    snap.InitToolsJSON,
		curToolsJSON:     snap.CurToolsJSON,
		sysText:          snap.SystemText,
		initSysText:      snap.InitSystemText,
		initAppendPrompt: snap.InitAppendPrompt,
		sessionAgentMode: snap.SessionAgentMode,
		hibParkedJSON:    snap.HibernatedParkedJSON,
		codecKey:         st.resolveSnapshotCodecKey(snap),
		clientID:         snap.ClientID,
		clientLabel:      snap.ClientLabel,
		protocol:         snap.Protocol,
		msgCnt:           snap.MsgCount,
		histFp:           snap.HistoryFp,
		lastCached:       snap.LastCachedTok,
		lastDbIdx:        snap.LastDbStepIdx,
		lastCpIdx:        snap.LastCheckpointStepIdx,
		nativeCpCnt:      snap.NativeCheckpointCount,
		lastGenIdx:       snap.LastGenMetaIdx,
		reuses:           snap.SessionReuses,
		rolls:            snap.Rollovers,
		createdMs:        snap.CreatedAtMs,
		updatedMs:        snap.UpdatedAtMs,
	}
	// If this pending snapshot omitted tool catalogs (W2-07 hot-only snapshot) or codec_key,
	// backfill immutable base fields from the primary key row without calling Flush().
	if rDB != nil && (r.initToolsJSON == "" || r.codecKey == "" || r.clientID == "") {
		var base restoredConvRow
		row := rDB.QueryRow(selectRestoredConvPrefix+`WHERE c.conv_key = ?`, snap.ConvKey)
		if scanned, err := scanRestoredConvRow(row.Scan); err == nil && scanned.sid == r.sid {
			base = scanned
			st.resolveRestoredConvRow(rDB, &base)
			if r.initToolsJSON == "" {
				r.initToolsJSON = base.initToolsJSON
			}
			if r.curToolsJSON == "" {
				r.curToolsJSON = base.curToolsJSON
			}
			if r.initSysText == "" {
				r.initSysText = base.initSysText
			}
			if r.initAppendPrompt == "" {
				r.initAppendPrompt = base.initAppendPrompt
			}
			if r.sessionAgentMode == "" {
				r.sessionAgentMode = base.sessionAgentMode
			}
			if r.codecKey == "" {
				r.codecKey = base.codecKey
			}
			if r.clientID == "" {
				r.clientID = base.clientID
				r.clientLabel = base.clientLabel
				r.protocol = base.protocol
			}
			if base.reuses > r.reuses {
				r.reuses = base.reuses
			}
			if base.rolls > r.rolls {
				r.rolls = base.rolls
			}
		}
	}
	return r
}

func (st *StateStore) restoreByConvKeyWithReadDB(rDB *sql.DB, convKey string, cutoffMs int64, conflictLogMsg string) (*AcpProjectSession, []genMetaBackfill) {
	row := rDB.QueryRow(selectRestoredConvPrefix+`
WHERE c.conv_key = ? AND c.agy_session_id != '' AND COALESCE(h.msg_count, c.msg_count) > 0 AND MAX(c.updated_at_ms, COALESCE(h.updated_at_ms, 0)) >= ?
`, convKey, cutoffMs)
	r, err := scanRestoredConvRow(row.Scan)
	if err != nil || r.sid == "" {
		return nil, nil
	}
	if !isUniqueSessionIDWithDB(rDB, r.sid) {
		LogEvent("STATE_RESTORE_CONFLICT", conflictLogMsg, nil)
		return nil, nil
	}
	st.resolveRestoredConvRow(rDB, &r)
	var backfills []genMetaBackfill
	sess := buildSessionFromRow(rDB, r, &backfills)
	return sess, backfills
}

// RestoreSingleSession lazily reloads an evicted hibernated session from gateway.db within the 7-day
// upstream recovery window, preserving TenantKey/Codec, HibernatedSessionID, and monotonic counters.
func (st *StateStore) RestoreSingleSession(convKey string) *AcpProjectSession {
	if convKey == "" {
		return nil
	}
	st.flushIfPending(convKey)
	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return nil
	}
	cutoffMs := time.Now().Add(-7 * 24 * time.Hour).UnixMilli()
	sess, backfills := st.restoreByConvKeyWithReadDB(rDB, convKey, cutoffMs, "Skipped ambiguous duplicate ACP session on lazy restore; next request will cold start")
	relRead()
	st.applyGenMetaBackfills(backfills)
	return sess
}

// RestoreSessionByIdentityFingerprint performs a 2-phase continuity restore without blocking Flush():
// Phase 0 checks unflushed pending/flushing snapshots in memory; Phase 1 queries conversation_hot
// via covering index idx_conv_hot_lookup; Phase 2 fetches the single matched conv_key by PRIMARY KEY.
func (st *StateStore) RestoreSessionByIdentityFingerprint(idPrefix, cwd, _ string, historyFp string) *AcpProjectSession {
	if idPrefix == "" || historyFp == "" {
		return nil
	}
	cutoffMs := time.Now().Add(-7 * 24 * time.Hour).UnixMilli()
	inMem := st.snapshotInMemoryPendingSnaps()

	matchedKeys := make(map[string]struct{}, 2)
	var pendingMatch SessionSnapshot
	hasPendingMatch := false
	for ck, snap := range inMem {
		if snap.SessionID != "" && snap.MsgCount > 0 && snap.UpdatedAtMs >= cutoffMs &&
			snap.Cwd == cwd && snap.HistoryFp == historyFp &&
			stripSlotSuffix(ck) != "" && explicitConversationIdentity(stripSlotSuffix(ck)) == idPrefix {
			matchedKeys[ck] = struct{}{}
			pendingMatch = snap
			hasPendingMatch = true
		}
	}

	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		if len(matchedKeys) == 1 && hasPendingMatch && isUniqueSessionIDExcludingConvKey(nil, inMem, pendingMatch.ConvKey, pendingMatch.SessionID) {
			r := st.restoreRowFromPendingSnap(nil, pendingMatch)
			var backfills []genMetaBackfill
			return buildSessionFromRow(nil, r, &backfills)
		}
		return nil
	}

	if len(matchedKeys) <= 1 {
		rows, err := rDB.Query(restoreIdentityHotLookupSQL, historyFp, cwd, cutoffMs)
		if err != nil {
			relRead()
			return nil
		}
		for rows.Next() {
			var ck string
			if rows.Scan(&ck) != nil || ck == "" {
				continue
			}
			if _, overridden := inMem[ck]; overridden {
				continue
			}
			if stripSlotSuffix(ck) == "" || explicitConversationIdentity(stripSlotSuffix(ck)) != idPrefix {
				continue
			}
			matchedKeys[ck] = struct{}{}
			if len(matchedKeys) > 1 {
				break
			}
		}
		_ = rows.Close()
	}

	if len(matchedKeys) != 1 {
		relRead()
		return nil
	}
	var matchedKey string
	for ck := range matchedKeys {
		matchedKey = ck
	}
	if hasPendingMatch && matchedKey == pendingMatch.ConvKey {
		if !isUniqueSessionIDExcludingConvKey(rDB, inMem, pendingMatch.ConvKey, pendingMatch.SessionID) {
			relRead()
			LogEvent("STATE_RESTORE_CONFLICT", "Skipped ambiguous duplicate ACP session on continuity restore", nil)
			return nil
		}
		r := st.restoreRowFromPendingSnap(rDB, pendingMatch)
		var backfills []genMetaBackfill
		sess := buildSessionFromRow(rDB, r, &backfills)
		relRead()
		st.applyGenMetaBackfills(backfills)
		return sess
	}

	sess, backfills := st.restoreByConvKeyWithReadDB(rDB, matchedKey, cutoffMs, "Skipped ambiguous duplicate ACP session on continuity restore")
	relRead()
	st.applyGenMetaBackfills(backfills)
	return sess
}

// RestoreFpSessionByHistoryFingerprint performs a 2-phase headerless continuity restore without
// blocking Flush(): Phase 0 checks pending/flushing snapshots in memory; Phase 1 queries
// conversation_hot via covering index idx_conv_hot_lookup; Phase 2 fetches the single matched row by PK.
func (st *StateStore) RestoreFpSessionByHistoryFingerprint(agentScope, cwd, historyFp string, maxMsgCount int) *AcpProjectSession {
	if historyFp == "" || maxMsgCount <= 0 {
		return nil
	}
	cutoffMs := time.Now().Add(-7 * 24 * time.Hour).UnixMilli()
	inMem := st.snapshotInMemoryPendingSnaps()

	matchedKeys := make(map[string]struct{}, 2)
	var pendingMatch SessionSnapshot
	hasPendingMatch := false
	for ck, snap := range inMem {
		if strings.HasPrefix(ck, "fp:") && extractFpAgentScope(ck) == agentScope &&
			snap.SessionID != "" && snap.MsgCount > 0 && snap.MsgCount <= maxMsgCount &&
			snap.UpdatedAtMs >= cutoffMs && snap.Cwd == cwd && snap.HistoryFp == historyFp {
			matchedKeys[ck] = struct{}{}
			pendingMatch = snap
			hasPendingMatch = true
		}
	}

	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		if len(matchedKeys) == 1 && hasPendingMatch && isUniqueSessionIDExcludingConvKey(nil, inMem, pendingMatch.ConvKey, pendingMatch.SessionID) {
			r := st.restoreRowFromPendingSnap(nil, pendingMatch)
			var backfills []genMetaBackfill
			return buildSessionFromRow(nil, r, &backfills)
		}
		return nil
	}

	if len(matchedKeys) <= 1 {
		rows, err := rDB.Query(restoreFpHotLookupSQL, historyFp, cwd, cutoffMs, maxMsgCount)
		if err != nil {
			relRead()
			return nil
		}
		for rows.Next() {
			var ck string
			if rows.Scan(&ck) != nil || ck == "" {
				continue
			}
			if _, overridden := inMem[ck]; overridden {
				continue
			}
			if extractFpAgentScope(ck) != agentScope {
				continue
			}
			matchedKeys[ck] = struct{}{}
			if len(matchedKeys) > 1 {
				break
			}
		}
		_ = rows.Close()
	}

	if len(matchedKeys) != 1 {
		relRead()
		return nil
	}
	var matchedKey string
	for ck := range matchedKeys {
		matchedKey = ck
	}
	if hasPendingMatch && matchedKey == pendingMatch.ConvKey {
		if !isUniqueSessionIDExcludingConvKey(rDB, inMem, pendingMatch.ConvKey, pendingMatch.SessionID) {
			relRead()
			LogEvent("STATE_RESTORE_CONFLICT", "Skipped ambiguous duplicate ACP session on headerless continuity restore", nil)
			return nil
		}
		r := st.restoreRowFromPendingSnap(rDB, pendingMatch)
		var backfills []genMetaBackfill
		sess := buildSessionFromRow(rDB, r, &backfills)
		relRead()
		st.applyGenMetaBackfills(backfills)
		return sess
	}

	sess, backfills := st.restoreByConvKeyWithReadDB(rDB, matchedKey, cutoffMs, "Skipped ambiguous duplicate ACP session on headerless continuity restore")
	relRead()
	st.applyGenMetaBackfills(backfills)
	return sess
}

func (st *StateStore) RestoreDetachedSessions(gs *GatewayServer) int {
	if gs == nil {
		return 0
	}
	st.Flush()
	st.mu.Lock()
	if st.db == nil {
		st.mu.Unlock()
		return 0
	}
	res1, _ := st.db.Exec(`UPDATE conversations SET state = 'Detached' WHERE state != 'Detached'`)
	res2, _ := st.db.Exec(`UPDATE conversation_hot SET state = 'Detached' WHERE state != 'Detached'`)
	var n1, n2 int64
	if res1 != nil {
		n1, _ = res1.RowsAffected()
	}
	if res2 != nil {
		n2, _ = res2.RowsAffected()
	}
	if n1 > 0 || n2 > 0 {
		st.walWriteSeq.Add(1)
	}
	st.mu.Unlock()

	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return 0
	}
	// Boot restore loads only the recent 2h active window into memory; older sessions within 7d
	// are restored lazily on demand via RestoreSingleSession.
	cutoffMs := time.Now().Add(-2 * time.Hour).UnixMilli()
	rows, err := rDB.Query(selectRestoredConvPrefix+`
WHERE c.agy_session_id != '' AND COALESCE(h.msg_count, c.msg_count) > 0 AND MAX(c.updated_at_ms, COALESCE(h.updated_at_ms, 0)) >= ?
ORDER BY c.created_at_ms ASC
`, cutoffMs)
	if err != nil {
		relRead()
		return 0
	}

	var list []restoredConvRow
	for rows.Next() {
		if r, sErr := scanRestoredConvRow(rows.Scan); sErr == nil {
			list = append(list, r)
		}
	}
	_ = rows.Close()

	// Ambiguous legacy rows are kept on disk but never resumed under either identity.
	sidCounts := make(map[string]int)
	for _, r := range list {
		sidCounts[r.sid]++
	}
	st.resolveRestoredConvRows(rDB, list)
	var built []*AcpProjectSession
	var backfills []genMetaBackfill
	for _, r := range list {
		if sidCounts[r.sid] > 1 {
			LogEvent("STATE_RESTORE_CONFLICT", "Skipped ambiguous duplicate ACP session; next request will cold start", nil)
			continue
		}
		built = append(built, buildSessionFromRow(rDB, r, &backfills))
	}
	relRead()
	st.applyGenMetaBackfills(backfills)

	restored := 0
	gs.mu.Lock()
	defer gs.mu.Unlock()
	for _, sess := range built {
		if _, exists := gs.sessions[sess.ConvKey]; exists {
			continue
		}
		gs.bindSessionDeps(sess)
		gs.sessions[sess.ConvKey] = sess
		gs.tenants[sess.TenantKey] = sess
		sess.mu.Lock()
		sess.notifyGaugeChangeLocked()
		sess.mu.Unlock()
		RegisterGatewaySessionID(sess.HibernatedSessionID)
		restored++
	}
	return restored
}

// LoadKnownGatewaySids reads authoritative gateway session IDs directly from known_gateway_sids
// plus unflushed in-memory snapshots/queues without blocking Flush() or 3-table UNION scans.
func (st *StateStore) LoadKnownGatewaySids(dest map[string]bool) {
	if st == nil || dest == nil {
		return
	}
	st.snapMu.Lock()
	for sid := range st.pendingKnownSids {
		if sid != "" {
			dest[strings.ToLower(sid)] = true
		}
	}
	for sid := range st.flushingKnownSids {
		if sid != "" {
			dest[strings.ToLower(sid)] = true
		}
	}
	for _, snap := range st.pendingSnaps {
		if snap.SessionID != "" {
			dest[strings.ToLower(strings.TrimSpace(snap.SessionID))] = true
		}
	}
	for _, snap := range st.flushingSnaps {
		if snap.SessionID != "" {
			dest[strings.ToLower(strings.TrimSpace(snap.SessionID))] = true
		}
	}
	for _, entry := range st.syncFlushingSnaps {
		if entry.snap.SessionID != "" {
			dest[strings.ToLower(strings.TrimSpace(entry.snap.SessionID))] = true
		}
	}
	st.snapMu.Unlock()

	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return
	}
	defer relRead()
	rows, err := rDB.Query(`SELECT session_id FROM known_gateway_sids WHERE session_id != ''`)
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var sid string
		if rows.Scan(&sid) == nil && sid != "" {
			dest[strings.ToLower(sid)] = true
		}
	}
}

func (st *StateStore) IsCursorUpToDate(sid string, dbSize, dbMtimeNs, walSize, walMtimeNs int64) bool {
	if sid == "" || !st.IsReady() {
		return false
	}
	st.cursorMu.RLock()
	defer st.cursorMu.RUnlock()
	c, ok := st.cursors[sid]
	if !ok {
		c, ok = st.cursors[strings.ToLower(sid)]
	}
	if !ok {
		return false
	}
	return c.dbSize == dbSize && c.dbMtimeNs == dbMtimeNs && c.walSize == walSize && c.walMtimeNs == walMtimeNs
}

func (st *StateStore) ClearCleanedConversationSid(sid string) {
	if strings.TrimSpace(sid) == "" {
		return
	}
	_ = st.ClearCleanedConversationSids([]string{sid})
}

// ClearCleanedConversationSids removes cleaned-up ACP session IDs from ingest_cursor,
// conversations, and conversation_hot in a single indexed transaction, preserving
// known_gateway_sids ownership, monotonic counters, and committedBlobGen for unaffected rows.
func (st *StateStore) ClearCleanedConversationSids(sids []string) error {
	if st == nil || len(sids) == 0 {
		return nil
	}
	type sidPair struct {
		raw string
		low string
	}
	seen := make(map[string]struct{}, len(sids))
	cleaned := make([]sidPair, 0, len(sids))
	for _, raw := range sids {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		low := strings.ToLower(trimmed)
		if _, dup := seen[low]; dup {
			continue
		}
		seen[low] = struct{}{}
		cleaned = append(cleaned, sidPair{raw: trimmed, low: low})
	}
	if len(cleaned) == 0 {
		return nil
	}

	st.Flush()
	st.mu.Lock()
	defer st.mu.Unlock()
	st.cursorMu.Lock()
	if st.cursors != nil {
		for _, p := range cleaned {
			delete(st.cursors, p.raw)
			delete(st.cursors, p.low)
		}
	}
	if st.backfillChecked != nil {
		for _, p := range cleaned {
			delete(st.backfillChecked, p.raw)
			delete(st.backfillChecked, p.low)
			delete(st.backfillChecked, "app:"+p.raw)
			delete(st.backfillChecked, "app:"+p.low)
		}
	}
	st.cursorMu.Unlock()
	if st.db == nil {
		return nil
	}

	tx, err := st.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmtKnown, err := tx.Prepare(`INSERT OR IGNORE INTO known_gateway_sids (session_id) VALUES (?)`)
	if err != nil {
		return err
	}
	defer stmtKnown.Close()
	stmtCursor, err := tx.Prepare(`DELETE FROM ingest_cursor WHERE session_id = ?`)
	if err != nil {
		return err
	}
	defer stmtCursor.Close()
	stmtFindConv, err := tx.Prepare(`SELECT conv_key FROM conversations WHERE agy_session_id = ?`)
	if err != nil {
		return err
	}
	defer stmtFindConv.Close()
	stmtFindHot, err := tx.Prepare(`SELECT conv_key FROM conversation_hot WHERE agy_session_id = ?`)
	if err != nil {
		return err
	}
	defer stmtFindHot.Close()
	stmtUpdateConv, err := tx.Prepare(`
UPDATE conversations
SET agy_session_id = '',
    hibernated_parked_json = '',
    init_tools_json = '',
    cur_tools_json = '',
    system_text = '',
    init_system_text = '',
    init_append_prompt = '',
    init_tools_cas = '',
    cur_tools_cas = '',
    system_text_cas = '',
    init_system_text_cas = '',
    init_append_prompt_cas = '',
    session_reuses = MAX(session_reuses, COALESCE((SELECT h.session_reuses FROM conversation_hot h WHERE h.conv_key = conversations.conv_key AND h.agy_session_id = conversations.agy_session_id), 0)),
    compaction_rollovers = MAX(compaction_rollovers, COALESCE((SELECT h.compaction_rollovers FROM conversation_hot h WHERE h.conv_key = conversations.conv_key AND h.agy_session_id = conversations.agy_session_id), 0))
WHERE agy_session_id = ?
`)
	if err != nil {
		return err
	}
	defer stmtUpdateConv.Close()
	stmtDeleteHot, err := tx.Prepare(`DELETE FROM conversation_hot WHERE agy_session_id = ?`)
	if err != nil {
		return err
	}
	defer stmtDeleteHot.Close()

	affectedConvKeys := make(map[string]struct{})
	collectKeys := func(stmt *sql.Stmt, sidVal string) {
		rows, qErr := stmt.Query(sidVal)
		if qErr != nil {
			return
		}
		for rows.Next() {
			var ck string
			if rows.Scan(&ck) == nil && ck != "" {
				affectedConvKeys[ck] = struct{}{}
			}
		}
		_ = rows.Close()
	}

	insertedNewSid := false
	for _, p := range cleaned {
		if resK, err := stmtKnown.Exec(p.low); err != nil {
			return err
		} else if resK != nil {
			if n, _ := resK.RowsAffected(); n > 0 {
				insertedNewSid = true
			}
		}
		if _, err := stmtCursor.Exec(p.low); err != nil {
			return err
		}
		collectKeys(stmtFindConv, p.low)
		collectKeys(stmtFindHot, p.low)
		if _, err := stmtUpdateConv.Exec(p.low); err != nil {
			return err
		}
		if _, err := stmtDeleteHot.Exec(p.low); err != nil {
			return err
		}
		if p.raw != p.low {
			if _, err := stmtCursor.Exec(p.raw); err != nil {
				return err
			}
			collectKeys(stmtFindConv, p.raw)
			collectKeys(stmtFindHot, p.raw)
			if _, err := stmtUpdateConv.Exec(p.raw); err != nil {
				return err
			}
			if _, err := stmtDeleteHot.Exec(p.raw); err != nil {
				return err
			}
		}
	}

	if err := tx.Commit(); err != nil {
		return err
	}
	tombstoneSeq := globalSnapSeq.Add(1)
	st.committedMu.Lock()
	if len(affectedConvKeys) > 0 && st.committedSnapSeq == nil {
		st.committedSnapSeq = make(map[string]uint64, len(affectedConvKeys))
	}
	for ck := range affectedConvKeys {
		delete(st.committedBlobGen, ck)
		if tombstoneSeq > st.committedSnapSeq[ck] {
			st.committedSnapSeq[ck] = tombstoneSeq
		} else {
			st.committedSnapSeq[ck]++
		}
		delete(st.committedBaseSysHash, ck)
		delete(st.sessionCodecKeys, ck)
	}
	st.committedMu.Unlock()
	st.walWriteSeq.Add(1)
	st.convVersion.Add(1)
	if insertedNewSid {
		st.sidSetVersion.Add(1)
	}
	return nil
}

func (st *StateStore) clearIngestCursorOnly(sid string) {
	trimmed := strings.TrimSpace(sid)
	if trimmed == "" {
		return
	}
	low := strings.ToLower(trimmed)
	st.mu.Lock()
	defer st.mu.Unlock()
	st.cursorMu.Lock()
	if st.cursors != nil {
		delete(st.cursors, trimmed)
		delete(st.cursors, low)
	}
	if st.backfillChecked != nil {
		delete(st.backfillChecked, trimmed)
		delete(st.backfillChecked, low)
		delete(st.backfillChecked, "app:"+trimmed)
		delete(st.backfillChecked, "app:"+low)
	}
	st.cursorMu.Unlock()
	if st.db == nil {
		return
	}
	var affected int64
	if res, err := st.db.Exec(`DELETE FROM ingest_cursor WHERE session_id = ?`, low); err == nil && res != nil {
		if n, _ := res.RowsAffected(); n > 0 {
			affected += n
		}
	}
	if trimmed != low {
		if res, err := st.db.Exec(`DELETE FROM ingest_cursor WHERE session_id = ?`, trimmed); err == nil && res != nil {
			if n, _ := res.RowsAffected(); n > 0 {
				affected += n
			}
		}
	}
	if affected > 0 {
		st.walWriteSeq.Add(1)
	}
}

func (st *StateStore) SyncUsageStepsFromDir(convDir string, gwSids map[string]bool) int {
	return st.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, nil)
}

func (st *StateStore) SyncUsageStepsFromDirWithRODB(convDir string, gwSids map[string]bool, roDBLookup func(sid string) *sql.DB) int {
	var borrow func(sid string) (*sql.DB, func())
	if roDBLookup != nil {
		cached := make(map[string]*sql.DB)
		borrow = func(sid string) (*sql.DB, func()) {
			if db, seen := cached[sid]; seen {
				return db, func() {}
			}
			db := roDBLookup(sid)
			cached[sid] = db
			return db, func() {}
		}
	}
	return st.SyncUsageStepsFromDirWithRODBBorrow(convDir, gwSids, borrow)
}

func (st *StateStore) SyncUsageStepsFromDirWithRODBBorrow(convDir string, gwSids map[string]bool, roDBBorrow func(sid string) (*sql.DB, func())) int {
	return st.syncUsageStepsFromSourceDirInternal(convDir, "HOST", "AGY_CLI", "AGY CLI", gwSids, roDBBorrow)
}

func (st *StateStore) SyncUsageStepsFromSourceDir(convDir, defaultSourceSide, defaultSourceCat, defaultSourceLabel string, gwSids map[string]bool) int {
	return st.syncUsageStepsFromSourceDirInternal(convDir, defaultSourceSide, defaultSourceCat, defaultSourceLabel, gwSids, nil)
}

func (st *StateStore) syncUsageStepsFromSourceDirInternal(convDir, defaultSourceSide, defaultSourceCat, defaultSourceLabel string, gwSids map[string]bool, roDBBorrow func(sid string) (*sql.DB, func())) int {
	if strings.TrimSpace(convDir) == "" {
		return 0
	}
	entries, err := os.ReadDir(convDir)
	if err != nil {
		return 0
	}
	scanStartNs := time.Now().UnixNano()
	const coarseMtimeGuardNs = int64(20 * time.Millisecond)

	type pendingSource struct {
		sid       string
		cursorKey string
		filePath  string
		isPB      bool
		meta      cursorMeta
	}
	var toScan []pendingSource
	isAppSource := defaultSourceCat == "AGY_APP" || defaultSourceSide == "APP"
	cursorPrefix := ""
	if isAppSource {
		cursorPrefix = "app:"
	}

	if !st.IsReady() {
		return 0
	}

	// Single-pass index of WAL DirEntries and lazy .pb detection avoids redundant stat() syscalls
	// across thousands of conversation files (most accounts have zero .pb files and many .db files without WAL).
	walEntries := make(map[string]os.DirEntry, len(entries)/2)
	hasPB := false
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasSuffix(name, ".db-wal") {
			walEntries[name] = e
		} else if !hasPB && strings.HasSuffix(name, ".pb") {
			hasPB = true
		}
	}
	var dbStems map[string]bool
	if hasPB {
		dbStems = make(map[string]bool)
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".db") {
				if info, errI := e.Info(); errI == nil && info.Size() >= 100 {
					dbStems[strings.ToLower(strings.TrimSuffix(e.Name(), ".db"))] = true
				}
			}
		}
	}

	st.cursorMu.RLock()
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		isDB := strings.HasSuffix(name, ".db")
		isPB := !isDB && hasPB && strings.HasSuffix(name, ".pb")
		if !isDB && !isPB {
			continue
		}
		var sid, cursorKey string
		if isDB {
			sid = strings.TrimSuffix(name, ".db")
			cursorKey = cursorPrefix + sid
		} else {
			sid = strings.TrimSuffix(name, ".pb")
			if dbStems[strings.ToLower(sid)] {
				continue
			}
			cursorKey = cursorPrefix + sid + ".pb"
		}
		filePath := filepath.Join(convDir, name)
		fInfo, err := e.Info()
		if err != nil || (isDB && fInfo.Size() < 100) || (isPB && fInfo.Size() == 0) {
			continue
		}
		var walSize, walMtime int64
		if isDB {
			if wEntry, okW := walEntries[name+"-wal"]; okW {
				if wInfo, errW := wEntry.Info(); errW == nil {
					walSize = wInfo.Size()
					walMtime = wInfo.ModTime().UnixNano()
				}
			}
		}
		prev, hasPrev := st.cursors[cursorKey]
		needForkDedupPass := isAppSource && isDB && prev.forkDedupVer < currentAppForkDedupVer
		if hasPrev && !needForkDedupPass &&
			prev.dbSize == fInfo.Size() &&
			prev.dbMtimeNs == fInfo.ModTime().UnixNano() &&
			prev.walSize == walSize &&
			prev.walMtimeNs == walMtime {
			continue
		}
		afterIdx := -1
		lastGenMetaIdx := -1
		if hasPrev {
			afterIdx = prev.lastStepIdx
			lastGenMetaIdx = prev.lastGenMetaIdx
		}
		dedupVer := prev.forkDedupVer
		if isAppSource {
			dedupVer = currentAppForkDedupVer
		}
		toScan = append(toScan, pendingSource{
			sid:       sid,
			cursorKey: cursorKey,
			filePath:  filePath,
			isPB:      isPB,
			meta: cursorMeta{
				dbSize:         fInfo.Size(),
				dbMtimeNs:      fInfo.ModTime().UnixNano(),
				walSize:        walSize,
				walMtimeNs:     walMtime,
				lastStepIdx:    afterIdx,
				forkDedupVer:   dedupVer,
				lastGenMetaIdx: lastGenMetaIdx,
			},
		})
	}
	st.cursorMu.RUnlock()

	if len(toScan) == 0 {
		return 0
	}

	ingested := 0
	for _, item := range toScan {
		var steps []ParsedModelStep
		maxForkIdx := -1
		var ok bool
		var preGenStep map[int]genStepMeta
		var preGenTok map[[3]int]genStepMeta
		preMaxGenIdx := -1
		preGenLoaded := false
		if item.isPB {
			steps, ok = ReadModelStepsFromProtobuf(item.filePath, defaultSourceSide, defaultSourceCat, defaultSourceLabel, gwSids, item.meta.lastStepIdx, item.meta.dbMtimeNs/1e9)
		} else if isAppSource {
			steps, maxForkIdx, preGenStep, preGenTok, preMaxGenIdx, preGenLoaded, ok = gwstore.ReadModelStepsAndGenMetaWithMaxIdxFromSQLiteAfter(item.filePath, defaultSourceSide, gwSids, item.meta.lastStepIdx)
		} else {
			if roDBBorrow != nil {
				liveRO, releaseRO := roDBBorrow(item.sid)
				if liveRO != nil {
					steps, ok = queryModelStepsFromDB(liveRO, strings.ToLower(item.sid), defaultSourceSide, gwSids, item.meta.lastStepIdx, item.meta.dbMtimeNs/1e9)
				}
				if releaseRO != nil {
					releaseRO()
				}
			}
			// W3-04: for cold/hibernated sessions (no open live roDB), read via pure-Go
			// OpenSQLiteImage instead of OpenReadOnlySQLite, eliminating 100% of temporary
			// <sid>.db-shm create/write/unlink IOPS and cleanup TOCTOU races.
			if !ok {
				steps, _, preGenStep, preGenTok, preMaxGenIdx, preGenLoaded, ok = gwstore.ReadModelStepsAndGenMetaWithMaxIdxFromSQLiteAfter(item.filePath, defaultSourceSide, gwSids, item.meta.lastStepIdx)
			}
		}
		if !ok {
			LogEvent("STORE_SYNC_ERR", "Cannot read usage source; retaining cursor for retry", nil)
			continue
		}
		for i := range steps {
			isGw := steps[i].SourceCategory == "CLAUDE_GW" || steps[i].IsDshBridge || (gwSids != nil && gwSids[strings.ToLower(steps[i].SessionID)])
			steps[i].SourceSide, steps[i].SourceCategory, steps[i].SourceLabel = classifyStepSource(defaultSourceSide, defaultSourceCat, defaultSourceLabel, isGw)
		}
		maxIdx := item.meta.lastStepIdx
		if isAppSource && maxForkIdx > maxIdx {
			maxIdx = maxForkIdx
		}
		for _, s := range steps {
			if s.StepIdx > maxIdx {
				maxIdx = s.StepIdx
			}
		}
		persistMeta := item.meta
		persistMeta.lastStepIdx = maxIdx
		if preGenLoaded && preMaxGenIdx > persistMeta.lastGenMetaIdx {
			persistMeta.lastGenMetaIdx = preMaxGenIdx
		}
		// Linux coarse-mtime guard: when db/wal mtime is within 20ms of scanStartNs, ingest steps
		// immediately so telemetry is live, but leave mtime unstamped (0) so the next pass >= 20ms
		// later verifies no same-jiffy WAL write landed after our read.
		if scanStartNs-persistMeta.dbMtimeNs < coarseMtimeGuardNs {
			persistMeta.dbMtimeNs = 0
		}
		if persistMeta.walMtimeNs > 0 && scanStartNs-persistMeta.walMtimeNs < coarseMtimeGuardNs {
			persistMeta.walMtimeNs = 0
		}

		purgeAppSid := ""
		if isAppSource && maxForkIdx >= 0 {
			purgeAppSid = strings.ToLower(item.sid)
		}
		n, err := st.persistUsageBatchWithForkPurge(item.cursorKey, persistMeta, steps, purgeAppSid, maxForkIdx)
		if err != nil {
			LogEvent("STORE_SYNC_ERR", "Usage batch rolled back; cursor retained", map[string]any{"error": err.Error()})
			continue
		}
		if !item.isPB {
			st.backfillEmptyServedModels(item.sid, item.cursorKey, item.filePath, persistMeta, isAppSource, roDBBorrow, preGenStep, preGenTok, preMaxGenIdx, preGenLoaded)
		}
		ingested += n
	}
	return ingested
}

// backfillEmptyServedModels fills served_model on rows ingested before gen_metadata landed in WAL.
// For cold/hibernated sessions (when roDBBorrow returns nil or pureImageOnly is true), it strictly
// uses pure-Go OpenSQLiteImage so modernc.org/sqlite VFS never creates/unlinks -shm/-wal files.
// A checked watermark (last_gen_meta_idx in ingest_cursor + per-SID in-memory file signature) ensures
// steps whose gen_metadata was already inspected and absent are never rescanned every 15s forever.
func (st *StateStore) backfillEmptyServedModels(sid, cursorKey, dbPath string, fileMeta cursorMeta, pureImageOnly bool, roDBBorrow func(sid string) (*sql.DB, func()), preStep map[int]genStepMeta, preTok map[[3]int]genStepMeta, preMaxGenIdx int, preLoaded bool) {
	if cursorKey == "" {
		cursorKey = sid
	}
	st.cursorMu.RLock()
	wm, hasWM := st.backfillChecked[cursorKey]
	curCursor, hasCur := st.cursors[cursorKey]
	st.cursorMu.RUnlock()

	prevGenMetaIdx := fileMeta.lastGenMetaIdx
	if hasCur && curCursor.lastGenMetaIdx > prevGenMetaIdx {
		prevGenMetaIdx = curCursor.lastGenMetaIdx
	}
	if hasWM && wm.lastGenMetaIdx > prevGenMetaIdx {
		prevGenMetaIdx = wm.lastGenMetaIdx
	}

	// Only trust a file signature when both .db mtime and (if present) -wal mtime are stamped
	// outside the coarse-mtime guard window; an unstamped (0) mtime must never fast-skip or
	// poison st.backfillChecked[cursorKey].
	fileSigStamped := fileMeta.dbSize > 0 && fileMeta.dbMtimeNs > 0 && (fileMeta.walSize == 0 || fileMeta.walMtimeNs > 0)

	// Fast skip when this exact file state (db/wal size+mtime) was already checked and no new
	// gen_metadata was preloaded.
	if hasWM && !preLoaded && fileSigStamped &&
		wm.dbSize == fileMeta.dbSize &&
		wm.dbMtimeNs == fileMeta.dbMtimeNs &&
		wm.walSize == fileMeta.walSize &&
		wm.walMtimeNs == fileMeta.walMtimeNs {
		return
	}

	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return
	}
	var missingCnt, maxEmptyIdx int
	_ = rDB.QueryRow(`SELECT COUNT(*), COALESCE(MAX(step_idx), -1) FROM usage_steps WHERE session_id = ? AND served_model = ''`, strings.ToLower(sid)).Scan(&missingCnt, &maxEmptyIdx)
	relRead()

	recordWatermark := func(genMetaIdx int) {
		st.cursorMu.Lock()
		if fileSigStamped {
			if st.backfillChecked == nil {
				st.backfillChecked = make(map[string]backfillCheckState)
			}
			st.backfillChecked[cursorKey] = backfillCheckState{
				dbSize:          fileMeta.dbSize,
				dbMtimeNs:       fileMeta.dbMtimeNs,
				walSize:         fileMeta.walSize,
				walMtimeNs:      fileMeta.walMtimeNs,
				maxEmptyStepIdx: maxEmptyIdx,
				lastGenMetaIdx:  genMetaIdx,
			}
		} else if st.backfillChecked != nil {
			delete(st.backfillChecked, cursorKey)
		}
		advanceCursor := false
		if cur, ok := st.cursors[cursorKey]; ok && genMetaIdx > cur.lastGenMetaIdx {
			cur.lastGenMetaIdx = genMetaIdx
			st.cursors[cursorKey] = cur
			advanceCursor = true
		}
		st.cursorMu.Unlock()
		if advanceCursor {
			st.mu.Lock()
			if st.db != nil {
				if res, err := st.db.Exec(`UPDATE ingest_cursor SET last_gen_meta_idx = ? WHERE session_id = ? AND last_gen_meta_idx < ?`, genMetaIdx, cursorKey, genMetaIdx); err == nil && res != nil {
					if n, _ := res.RowsAffected(); n > 0 {
						st.walWriteSeq.Add(1)
					}
				}
			}
			st.mu.Unlock()
		}
	}

	if missingCnt == 0 {
		if preLoaded && preMaxGenIdx > prevGenMetaIdx {
			recordWatermark(preMaxGenIdx)
		} else {
			recordWatermark(prevGenMetaIdx)
		}
		return
	}

	var byStep map[int]string
	var byTok map[[3]int]string
	newMaxGenIdx := prevGenMetaIdx
	extractServed := func(mStep map[int]genStepMeta, mTok map[[3]int]genStepMeta) {
		if len(mStep) == 0 && len(mTok) == 0 {
			return
		}
		byStep = make(map[int]string, len(mStep))
		byTok = make(map[[3]int]string, len(mTok))
		for k, v := range mStep {
			if v.ServedModel != "" {
				byStep[k] = v.ServedModel
			}
		}
		for k, v := range mTok {
			if v.ServedModel != "" {
				byTok[k] = v.ServedModel
			}
		}
	}

	if preLoaded {
		if preMaxGenIdx > newMaxGenIdx {
			newMaxGenIdx = preMaxGenIdx
		}
		extractServed(preStep, preTok)
	} else {
		usedLiveRO := false
		if !pureImageOnly && roDBBorrow != nil {
			liveRO, releaseRO := roDBBorrow(sid)
			if liveRO != nil {
				usedLiveRO = true
				st.backfillDBScans.Add(1)
				mStep, mTok, maxIdx := gwstore.ReadSessionGenMetaIndexAfter(liveRO, prevGenMetaIdx)
				if maxIdx > newMaxGenIdx {
					newMaxGenIdx = maxIdx
				}
				extractServed(mStep, mTok)
			}
			if releaseRO != nil {
				releaseRO()
			}
		}
		// W3-04: when no live roDB is open (cold/hibernated session), strictly read via pure-Go
		// OpenSQLiteImage with minRowID > prevGenMetaIdx pruning (ZERO -shm creation!).
		if !usedLiveRO {
			if img, errI := openSQLiteImage(dbPath); errI == nil {
				st.backfillDBScans.Add(1)
				mStep, mTok, maxIdx := gwstore.ReadGenMetaIndexFromImageAfter(img, prevGenMetaIdx)
				_ = img.Close()
				if maxIdx > newMaxGenIdx {
					newMaxGenIdx = maxIdx
				}
				extractServed(mStep, mTok)
			}
		}
	}

	recordWatermark(newMaxGenIdx)

	if len(byStep) == 0 && len(byTok) == 0 {
		return
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return
	}
	sidLower := strings.ToLower(sid)
	rows, err := st.db.Query(`SELECT step_idx, raw_in, raw_cr, out_tok FROM usage_steps WHERE session_id = ? AND served_model = ''`, sidLower)
	if err != nil {
		return
	}
	type patch struct {
		idx   int
		model string
	}
	var patches []patch
	for rows.Next() {
		var idx, rIn, rCr, outT int
		if rows.Scan(&idx, &rIn, &rCr, &outT) == nil {
			if m, ok := byStep[idx]; ok && m != "" {
				patches = append(patches, patch{idx: idx, model: m})
			} else if m, ok := byTok[[3]int{rIn, rCr, outT}]; ok && m != "" {
				patches = append(patches, patch{idx: idx, model: m})
			}
		}
	}
	_ = rows.Close()
	if len(patches) > 0 {
		if tx, errTx := st.db.Begin(); errTx == nil {
			if stmt, errP := tx.Prepare(`UPDATE usage_steps SET served_model = ? WHERE session_id = ? AND step_idx = ? AND served_model = ''`); errP == nil {
				for _, p := range patches {
					_, _ = stmt.Exec(p.model, sidLower, p.idx)
				}
				_ = stmt.Close()
				if errC := tx.Commit(); errC != nil {
					_ = tx.Rollback()
				} else {
					st.walWriteSeq.Add(1)
				}
			} else {
				_ = tx.Rollback()
			}
		}
		st.coldEpoch.Add(1)
		st.usageVersion.Add(1)
	}
}

// TurnMissKey is an alias for gwstore.TurnMissKey.

func (st *StateStore) QueryTurnCacheMissIndex() (byStep map[TurnMissKey]string, byFirstSession map[string]string) {
	byStep = map[TurnMissKey]string{}
	byFirstSession = map[string]string{}
	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return byStep, byFirstSession
	}
	defer relRead()
	rows, err := rDB.Query(`
SELECT agy_session_id, mode, in_tok, cached_tok, out_tok, raw_in_tok, raw_cr_tok, cache_miss
FROM turns
WHERE agy_session_id != '' AND cache_miss != ''
ORDER BY id DESC
LIMIT 500
`)
	if err != nil {
		return byStep, byFirstSession
	}
	defer rows.Close()
	for rows.Next() {
		var sid, mode, miss string
		var inT, crT, outT, rawIn, rawCr int
		if rows.Scan(&sid, &mode, &inT, &crT, &outT, &rawIn, &rawCr, &miss) != nil {
			continue
		}
		lsid := strings.ToLower(sid)
		if rawIn > 0 || rawCr > 0 {
			k := TurnMissKey{SessionID: lsid, InTok: rawIn, CrTok: rawCr, OutTok: outT}
			if _, exists := byStep[k]; !exists {
				byStep[k] = miss
			}
		}
		if inT > 0 || crT > 0 {
			k := TurnMissKey{SessionID: lsid, InTok: inT, CrTok: crT, OutTok: outT}
			if _, exists := byStep[k]; !exists {
				byStep[k] = miss
			}
		}
		if mode == "compaction_rollover" || mode == "argon_degraded_recovery" || mode == "high_capacity_fallback" || mode == "waf_autobisect_recovery" || mode == "cold_start" {
			if _, exists := byFirstSession[lsid]; !exists {
				byFirstSession[lsid] = miss
			}
		}
	}
	return byStep, byFirstSession
}

// A cursor is committed in the same transaction as its steps; memory follows commit.
func (st *StateStore) persistUsageBatch(sid string, meta cursorMeta, steps []ParsedModelStep) (int, error) {
	return st.persistUsageBatchWithForkPurge(sid, meta, steps, "", -1)
}

func (st *StateStore) persistUsageBatchWithForkPurge(sid string, meta cursorMeta, steps []ParsedModelStep, purgeAppSid string, maxForkIdx int) (int, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return 0, fmt.Errorf("state store unavailable")
	}
	st.cursorMu.RLock()
	previous, hasPrev := st.cursors[sid]
	st.cursorMu.RUnlock()
	if hasPrev && previous.lastStepIdx > meta.lastStepIdx && previous.forkDedupVer >= meta.forkDedupVer {
		return 0, nil
	}
	tx, err := st.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var purgedForkRows int64
	if purgeAppSid != "" && maxForkIdx >= 0 {
		resDel, delErr := tx.Exec(`DELETE FROM usage_steps WHERE lower(session_id) = ? AND source_cat = 'AGY_APP' AND step_idx <= ?`, purgeAppSid, maxForkIdx)
		if delErr != nil {
			return 0, delErr
		}
		purgedForkRows, _ = resDel.RowsAffected()
	}
	if len(steps) > 0 {
		stmt, err := tx.Prepare(`
INSERT OR REPLACE INTO usage_steps (
	session_id, step_idx, source_cat, ts_sec, ttft_ms, stream_ms, elapsed_ms, tps, decode_tps,
	model_enum, model_id, model_label, model_family, model_tier, quota_group,
	raw_in, raw_cr, aligned_in, aligned_cr, out_tok, vis_out_tok, th_tok,
	has_thinking, cw_tok, tier_mult, in_cost_usd, cr_cost_usd, out_cost_usd,
	th_cost_usd, cost_usd, base1x_cost_usd, nocache_cost_usd, saved_usd, is_dsh_bridge, served_model
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`)
		if err != nil {
			return 0, err
		}
		defer stmt.Close()
		for _, s := range steps {
			hasTh, isDsh := 0, 0
			if s.HasThinking {
				hasTh = 1
			}
			if s.IsDshBridge {
				isDsh = 1
			}
			if _, err = stmt.Exec(s.SessionID, s.StepIdx, s.SourceCategory, s.TsSec, s.TtftMs, s.StreamMs, s.ElapsedMs, s.Tps, s.DecodeTps,
				s.ModelEnum, s.ModelID, s.ModelLabel, s.ModelFamily, s.ModelTier, s.QuotaGroup,
				s.RawIn, s.RawCr, s.AlignedIn, s.AlignedCr, s.OutTok, s.VisOutTok, s.ThTok,
				hasTh, s.CwTok, s.TierMultiplier, s.InputCostUsd, s.CacheCostUsd, s.OutputCostUsd,
				s.ThinkCostUsd, s.CostUsd, s.Base1xCostUsd, s.NoCacheCostUsd, s.SavedUsd, isDsh, s.ServedModel); err != nil {
				return 0, err
			}
		}
	}
	if _, err = tx.Exec(`INSERT OR REPLACE INTO ingest_cursor (session_id,db_size,db_mtime_ns,wal_size,wal_mtime_ns,last_step_idx,fork_dedup_ver,last_gen_meta_idx) VALUES (?,?,?,?,?,?,?,?)`, sid, meta.dbSize, meta.dbMtimeNs, meta.walSize, meta.walMtimeNs, meta.lastStepIdx, meta.forkDedupVer, meta.lastGenMetaIdx); err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	st.walWriteSeq.Add(1)
	oldestActiveCutoff := time.Now().Unix() - activeUsageStepsWindowSec + 3600
	invalidateCold := purgedForkRows > 0
	if !invalidateCold {
		for _, s := range steps {
			if s.TsSec < oldestActiveCutoff {
				invalidateCold = true
				break
			}
		}
	}
	if invalidateCold {
		st.coldEpoch.Add(1)
	}
	st.cursorMu.Lock()
	if st.cursors == nil {
		st.cursors = make(map[string]cursorMeta)
	}
	st.cursors[sid] = meta
	st.cursorMu.Unlock()
	if len(steps) > 0 || purgedForkRows > 0 {
		st.usageVersion.Add(1)
	}
	return len(steps), nil
}

const activeUsageStepsWindowSec = 8 * 86400

func normalizeScannedUsageStep(s *ParsedModelStep) {
	if s.OutTok > 0 && (s.ElapsedMs > 0 || s.StreamMs > 0) {
		s.TtftMs, s.StreamMs, s.ElapsedMs, s.Tps, s.DecodeTps = computeStepTiming(s.TtftMs, s.StreamMs, s.ElapsedMs, s.OutTok)
	}
	if s.RawIn > 0 || s.RawCr > 0 || s.OutTok > 0 {
		model, tier := ModelFromEnumOrServed(s.ModelEnum, s.ServedModel)
		if model == UnknownModel && s.ModelID != "" && s.ModelID != "unknown" {
			if byID := GetModelOrRetired(s.ModelID); byID != nil {
				model = byID
			}
		}
		if model != UnknownModel {
			s.ModelID = model.ID
			s.ModelLabel = model.Label
			s.ModelFamily = model.Family
			s.QuotaGroup = model.QuotaGroup
			if tier != "" {
				s.ModelTier = tier
			}
		}
		s.AlignedIn = s.RawIn
		s.AlignedCr = s.RawCr
		pr := PriceUsageAt(model, s.TsSec, s.RawIn, s.RawCr, s.OutTok, s.ThTok, s.CwTok)
		s.TierMultiplier = pr.TierMultiplier
		s.InputCostUsd = pr.InputCostUsd
		s.CacheCostUsd = pr.CacheCostUsd
		s.OutputCostUsd = pr.OutputCostUsd
		s.ThinkCostUsd = pr.ThinkCostUsd
		s.CostUsd = pr.CostUsd
		s.Base1xCostUsd = pr.Base1xCostUsd
		s.NoCacheCostUsd = pr.NoCacheCostUsd
		s.SavedUsd = pr.SavedUsd
	}
	switch s.SourceCategory {
	case "AGY_APP":
		s.SourceSide = "APP"
		s.SourceLabel = "Antigravity App"
	case "WIN_HOST":
		s.SourceSide = "WIN"
		s.SourceLabel = "Win 宿主机"
	case "CLAUDE_GW":
		s.SourceSide = "HOST"
		s.SourceLabel = "ACP Gateway"
	default:
		s.SourceSide = "HOST"
		s.SourceLabel = "AGY CLI"
	}
}

func applyGatewaySidSourceLabel(s *ParsedModelStep, gwSids map[string]bool) {
	if s.IsDshBridge || s.SourceCategory == "CLAUDE_GW" || (gwSids != nil && gwSids[strings.ToLower(s.SessionID)]) {
		s.SourceSide = "HOST"
		s.SourceCategory = "CLAUDE_GW"
		s.SourceLabel = "ACP Gateway"
		return
	}
	switch s.SourceCategory {
	case "AGY_APP":
		s.SourceSide = "APP"
		s.SourceCategory = "AGY_APP"
		s.SourceLabel = "Antigravity App"
	case "WIN_HOST":
		s.SourceSide = "WIN"
		s.SourceLabel = "Win 宿主机"
	case "", "WSL_AGY", "WSL_HOST", "AGY_CLI":
		s.SourceSide = "HOST"
		s.SourceCategory = "AGY_CLI"
		s.SourceLabel = "AGY CLI"
	default:
		if s.SourceSide == "" {
			s.SourceSide = "HOST"
		}
		if s.SourceLabel == "" {
			s.SourceLabel = s.SourceCategory
		}
	}
}

func scanUsageStepRows(rows *sql.Rows) []ParsedModelStep {
	var out []ParsedModelStep
	for rows.Next() {
		var s ParsedModelStep
		var hasTh, isDsh int
		if err := rows.Scan(
			&s.SessionID, &s.StepIdx, &s.SourceCategory, &s.TsSec, &s.TtftMs, &s.StreamMs, &s.ElapsedMs, &s.Tps, &s.DecodeTps,
			&s.ModelEnum, &s.ModelID, &s.ModelLabel, &s.ModelFamily, &s.ModelTier, &s.QuotaGroup,
			&s.RawIn, &s.RawCr, &s.AlignedIn, &s.AlignedCr, &s.OutTok, &s.VisOutTok, &s.ThTok,
			&hasTh, &s.CwTok, &s.TierMultiplier, &s.InputCostUsd, &s.CacheCostUsd, &s.OutputCostUsd,
			&s.ThinkCostUsd, &s.CostUsd, &s.Base1xCostUsd, &s.NoCacheCostUsd, &s.SavedUsd, &isDsh, &s.ServedModel,
		); err == nil {
			s.HasThinking = hasTh != 0
			s.IsDshBridge = isDsh != 0
			normalizeScannedUsageStep(&s)
			out = append(out, s)
		}
	}
	return out
}

// QueryActiveUsageSteps materializes strictly the active window (default 8*86400s) using idx_steps_ts.
func (st *StateStore) QueryActiveUsageSteps(gwSids map[string]bool, windowSec int64) ([]ParsedModelStep, bool) {
	if windowSec <= 0 {
		windowSec = activeUsageStepsWindowSec
	}
	return st.QueryActiveUsageStepsSince(gwSids, time.Now().Unix()-windowSec)
}

// QueryActiveUsageStepsSince materializes usage_steps with ts_sec >= cutoffSec using idx_steps_ts.
func (st *StateStore) QueryActiveUsageStepsSince(gwSids map[string]bool, cutoffSec int64) ([]ParsedModelStep, bool) {
	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return nil, false
	}
	defer relRead()
	rows, err := rDB.Query(`
SELECT session_id, step_idx, source_cat, ts_sec, ttft_ms, stream_ms, elapsed_ms, tps, decode_tps,
       model_enum, model_id, model_label, model_family, model_tier, quota_group,
       raw_in, raw_cr, aligned_in, aligned_cr, out_tok, vis_out_tok, th_tok,
       has_thinking, cw_tok, tier_mult, in_cost_usd, cr_cost_usd, out_cost_usd,
       th_cost_usd, cost_usd, base1x_cost_usd, nocache_cost_usd, saved_usd, is_dsh_bridge, served_model
FROM usage_steps
WHERE ts_sec >= ?
ORDER BY ts_sec ASC, step_idx ASC
`, cutoffSec)
	if err != nil {
		return nil, false
	}
	defer rows.Close()
	out := scanUsageStepRows(rows)
	excludeApp := isAppConvExplicitlyDisabled()
	filtered := out[:0]
	for i := range out {
		applyGatewaySidSourceLabel(&out[i], gwSids)
		if excludeApp && out[i].SourceCategory == "AGY_APP" {
			continue
		}
		filtered = append(filtered, out[i])
	}
	return filtered, true
}

// UsageAllTimeRollup is an alias for gwstore.UsageAllTimeRollup.

func priceUsageLinearBucket(p ModelPricing, rIn, rCr, outT int64, hasCr bool) (costUsd, savedUsd float64) {
	effIn := p.InPerM
	if p.UncachedWritePerM > 0 && hasCr {
		effIn = p.UncachedWritePerM
	}
	costUsd = (float64(rIn)*effIn + float64(rCr)*p.CachedPerM + float64(outT)*p.OutPerM) / 1e6
	noCache := (float64(rIn+rCr)*p.InPerM + float64(outT)*p.OutPerM) / 1e6
	savedUsd = noCache - costUsd
	if savedUsd < 0 {
		savedUsd = 0
	}
	return costUsd, savedUsd
}

func queryExactModelPricingWithDB(rDB *sql.DB, modelEnum int, modelID, servedModel string, p ModelPricing, excludeApp bool) (costUsd, savedUsd float64) {
	return queryExactModelPricingEraWithDB(rDB, modelEnum, modelID, servedModel, p, excludeApp, 0, 0)
}

// queryExactModelPricingEraWithDB aggregates exact per-row cost/savings for (modelEnum, modelID, servedModel).
// eraMode: 0 = all rows; -1 = historical rows (ts_sec > 0 AND ts_sec < effUnix); +1 = current rows (ts_sec <= 0 OR ts_sec >= effUnix).
func queryExactModelPricingEraWithDB(rDB *sql.DB, modelEnum int, modelID, servedModel string, p ModelPricing, excludeApp bool, eraMode int, effUnix int64) (costUsd, savedUsd float64) {
	if rDB == nil {
		return 0, 0
	}
	longInMult, longCrMult, longOutMult := p.LongCtxMult, p.LongCtxMult, p.LongCtxMult
	if p.LongCtxInMult > 0 {
		longInMult, longCrMult, longOutMult = p.LongCtxInMult, p.LongCtxCrMult, p.LongCtxOutMult
	}
	exclFlag := 0
	if excludeApp {
		exclFlag = 1
	}
	_ = rDB.QueryRow(`
SELECT COALESCE(SUM(row_cost), 0),
       COALESCE(SUM(CASE WHEN row_nocache > row_cost THEN row_nocache - row_cost ELSE 0.0 END), 0)
FROM (
	SELECT
		(
			(raw_in * 1.0) * (CASE WHEN ? > 0 AND raw_cr > 0 THEN ? ELSE ? END) *
				(CASE WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? ELSE 1.0 END)
			+ (raw_cr * 1.0) * ? *
				(CASE WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? ELSE 1.0 END)
			+ (out_tok * 1.0) * ? *
				(CASE WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? ELSE 1.0 END)
		) / 1000000.0 AS row_cost,
		(
			((raw_in + raw_cr) * 1.0) * ? *
				(CASE WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? ELSE 1.0 END)
			+ (out_tok * 1.0) * ? *
				(CASE WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? WHEN ? > 0 AND (raw_in + raw_cr) > ? THEN ? ELSE 1.0 END)
		) / 1000000.0 AS row_nocache
	FROM usage_steps
	WHERE model_enum = ? AND model_id = ? AND served_model = ? AND (? = 0 OR source_cat != 'AGY_APP') AND (raw_in > 0 OR raw_cr > 0 OR out_tok > 0)
	  AND (? = 0 OR (? < 0 AND ts_sec > 0 AND ts_sec < ?) OR (? > 0 AND (ts_sec <= 0 OR ts_sec >= ?)))
)`,
		p.UncachedWritePerM, p.UncachedWritePerM, p.InPerM,
		p.LongCtxThreshold, p.LongCtxThreshold, longInMult, p.MidCtxThreshold, p.MidCtxThreshold, p.MidCtxMult,
		p.CachedPerM,
		p.LongCtxThreshold, p.LongCtxThreshold, longCrMult, p.MidCtxThreshold, p.MidCtxThreshold, p.MidCtxMult,
		p.OutPerM,
		p.LongCtxThreshold, p.LongCtxThreshold, longOutMult, p.MidCtxThreshold, p.MidCtxThreshold, p.MidCtxMult,
		p.InPerM,
		p.LongCtxThreshold, p.LongCtxThreshold, longInMult, p.MidCtxThreshold, p.MidCtxThreshold, p.MidCtxMult,
		p.OutPerM,
		p.LongCtxThreshold, p.LongCtxThreshold, longOutMult, p.MidCtxThreshold, p.MidCtxThreshold, p.MidCtxMult,
		modelEnum, modelID, servedModel, exclFlag,
		eraMode, eraMode, effUnix, eraMode, effUnix,
	).Scan(&costUsd, &savedUsd)
	return costUsd, savedUsd
}

// QueryUsageAllTimeRollup computes exact allTime usage totals in SQLite without materializing historical rows.
func (st *StateStore) QueryUsageAllTimeRollup(gwSids map[string]bool) (UsageAllTimeRollup, bool) {
	excludeApp := isAppConvExplicitlyDisabled()
	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return UsageAllTimeRollup{}, false
	}
	defer relRead()
	rows, err := rDB.Query(`
SELECT lower(session_id), model_enum, model_id, served_model, is_dsh_bridge, source_cat,
       CASE WHEN raw_cr > 0 THEN 1 ELSE 0 END AS has_cr,
       COUNT(*), COALESCE(SUM(raw_in), 0), COALESCE(SUM(raw_cr), 0),
       COALESCE(SUM(out_tok), 0), COALESCE(SUM(th_tok), 0), COALESCE(SUM(cw_tok), 0)
FROM usage_steps
GROUP BY lower(session_id), model_enum, model_id, served_model, is_dsh_bridge, source_cat, has_cr
`)
	if err != nil {
		return UsageAllTimeRollup{}, false
	}

	type modelPricingKey struct {
		enum   int
		id     string
		served string
	}
	nonLinearModels := make(map[modelPricingKey]*ModelInfo)

	var roll UsageAllTimeRollup
	for rows.Next() {
		var sid, modelID, servedModel, srcCat string
		var modelEnum, isDsh, hasCrInt, cnt int
		var rIn, rCr, outT, thT, cwT int64
		if rows.Scan(&sid, &modelEnum, &modelID, &servedModel, &isDsh, &srcCat, &hasCrInt, &cnt, &rIn, &rCr, &outT, &thT, &cwT) != nil {
			continue
		}
		isGw := isDsh != 0 || srcCat == "CLAUDE_GW" || (gwSids != nil && gwSids[sid])
		if excludeApp && !isGw && srcCat == "AGY_APP" {
			continue
		}
		roll.StepsCount += cnt
		if isGw {
			roll.ClaudeGwStep += cnt
		} else {
			roll.WslHostSteps += cnt
		}
		roll.RawIn += rIn
		roll.RawCr += rCr
		roll.OutTok += outT
		roll.ThTok += thT
		roll.CwTok += cwT
		if rIn > 0 || rCr > 0 || outT > 0 {
			model, _ := ModelFromEnumOrServed(modelEnum, servedModel)
			if model == UnknownModel && modelID != "" && modelID != "unknown" {
				if byID := GetModelOrRetired(modelID); byID != nil {
					model = byID
				}
			}
			p := model.Pricing
			hasCr := hasCrInt != 0
			hasPriorEra := model.PriorPricing != nil && model.PricingEffectiveUnix > 0
			if hasPriorEra || p.LongCtxThreshold > 0 || p.MidCtxThreshold > 0 || p.UncachedWritePerM > p.InPerM || p.CachedPerM > p.InPerM {
				nonLinearModels[modelPricingKey{enum: modelEnum, id: modelID, served: servedModel}] = model
			} else {
				c, s := priceUsageLinearBucket(p, rIn, rCr, outT, hasCr)
				roll.CostUsd += c
				roll.SavedUsd += s
			}
		}
	}
	_ = rows.Close()

	for mk, model := range nonLinearModels {
		if model.PriorPricing != nil && model.PricingEffectiveUnix > 0 {
			cPrev, sPrev := queryExactModelPricingEraWithDB(rDB, mk.enum, mk.id, mk.served, *model.PriorPricing, excludeApp, -1, model.PricingEffectiveUnix)
			cCur, sCur := queryExactModelPricingEraWithDB(rDB, mk.enum, mk.id, mk.served, model.Pricing, excludeApp, 1, model.PricingEffectiveUnix)
			roll.CostUsd += cPrev + cCur
			roll.SavedUsd += sPrev + sCur
		} else {
			c, s := queryExactModelPricingWithDB(rDB, mk.enum, mk.id, mk.served, model.Pricing, excludeApp)
			roll.CostUsd += c
			roll.SavedUsd += s
		}
	}
	roll.CostUsd = roundTo(roll.CostUsd, 4)
	roll.SavedUsd = roundTo(roll.SavedUsd, 4)
	return roll, true
}

// RefreshUsageHourlyRollup idempotently recomputes hourly usage_hourly_rollup buckets for all
// hours at or after sinceTsSec (0 recomputes all hours). Safe to run repeatedly.
func (st *StateStore) RefreshUsageHourlyRollup(sinceTsSec int64) (int, error) {
	if st == nil {
		return 0, nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return 0, nil
	}
	startHour := int64(0)
	if sinceTsSec > 0 {
		startHour = (sinceTsSec / 3600) * 3600
	}
	tx, err := st.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if startHour > 0 {
		if _, err := tx.Exec(`DELETE FROM usage_hourly_rollup WHERE hour_ts >= ?`, startHour); err != nil {
			return 0, err
		}
	} else {
		if _, err := tx.Exec(`DELETE FROM usage_hourly_rollup`); err != nil {
			return 0, err
		}
	}
	res, err := tx.Exec(`
INSERT INTO usage_hourly_rollup (
	hour_ts, source_cat, model_id, steps_count,
	raw_in, raw_cr, out_tok, th_tok, cw_tok, cost_usd, saved_usd
)
SELECT
	(ts_sec / 3600) * 3600 AS hour_ts,
	source_cat,
	model_id,
	COUNT(*),
	COALESCE(SUM(raw_in), 0),
	COALESCE(SUM(raw_cr), 0),
	COALESCE(SUM(out_tok), 0),
	COALESCE(SUM(th_tok), 0),
	COALESCE(SUM(cw_tok), 0),
	COALESCE(SUM(cost_usd), 0),
	COALESCE(SUM(saved_usd), 0)
FROM usage_steps
WHERE ts_sec >= ?
GROUP BY hour_ts, source_cat, model_id
`, startHour)
	if err != nil {
		return 0, err
	}
	rowsWritten, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	if rowsWritten > 0 {
		st.walWriteSeq.Add(1)
	}
	return int(rowsWritten), nil
}

// CompactExpiredData clears heavy JSON/prompt blobs and CAS references from expired conversations
// older than max(keepDays, 7) days while keeping session IDs and client attribution intact,
// GCs unreferenced blob_cas entries past the safety margin, prunes stale coldRollupTail entries,
// and runs PRAGMA incremental_vacuum(2000), PRAGMA wal_checkpoint(TRUNCATE), and PRAGMA optimize.
func (st *StateStore) CompactExpiredData(now time.Time, keepDays int) (int, error) {
	if now.IsZero() {
		now = time.Now()
	}
	if keepDays < compactMinRetentionDays {
		keepDays = compactMinRetentionDays
	}
	cutoffMs := now.Add(-time.Duration(keepDays) * 24 * time.Hour).UnixMilli()
	gcRefCutoffMs := now.Add(-blobCASGCSafetyMargin).UnixMilli()
	st.Flush()
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db == nil {
		return 0, nil
	}
	res, err := st.db.Exec(`
UPDATE conversations
SET init_tools_json = '',
    cur_tools_json = '',
    system_text = '',
    init_system_text = '',
    init_append_prompt = '',
    init_tools_cas = '',
    cur_tools_cas = '',
    system_text_cas = '',
    init_system_text_cas = '',
    init_append_prompt_cas = ''
WHERE updated_at_ms < ?
  AND COALESCE((SELECT h.updated_at_ms FROM conversation_hot h WHERE h.conv_key = conversations.conv_key), 0) < ?
  AND (
      init_tools_json != '' OR cur_tools_json != '' OR system_text != '' OR init_system_text != '' OR init_append_prompt != ''
      OR init_tools_cas != '' OR cur_tools_cas != '' OR system_text_cas != '' OR init_system_text_cas != '' OR init_append_prompt_cas != ''
  )
`, cutoffMs, cutoffMs)
	if err != nil {
		return 0, err
	}
	_, _ = st.db.Exec(`
UPDATE conversation_hot
SET latest_system_text = '',
    latest_system_text_cas = ''
WHERE updated_at_ms < ?
  AND COALESCE((SELECT c.updated_at_ms FROM conversations c WHERE c.conv_key = conversation_hot.conv_key), 0) < ?
  AND (latest_system_text != '' OR latest_system_text_cas != '')
`, cutoffMs, cutoffMs)

	// W2-03: GC unreferenced blob_cas rows older than safety margin so concurrent writers aren't raced.
	var gcDeleted int64
	if gcRes, gcErr := st.db.Exec(`
DELETE FROM blob_cas
WHERE last_ref_ms < ?
  AND sha256 NOT IN (
      SELECT init_tools_cas FROM conversations WHERE init_tools_cas != ''
      UNION SELECT cur_tools_cas FROM conversations WHERE cur_tools_cas != ''
      UNION SELECT system_text_cas FROM conversations WHERE system_text_cas != ''
      UNION SELECT init_system_text_cas FROM conversations WHERE init_system_text_cas != ''
      UNION SELECT init_append_prompt_cas FROM conversations WHERE init_append_prompt_cas != ''
      UNION SELECT latest_system_text_cas FROM conversation_hot WHERE latest_system_text_cas != ''
  )
`, gcRefCutoffMs); gcErr == nil && gcRes != nil {
		gcDeleted, _ = gcRes.RowsAffected()
	}
	if gcDeleted > 0 && st.casKnown != nil {
		clear(st.casKnown)
	}

	// W2-07: Prune stale entries from coldRollupTail outside the 8-day rolling window.
	rollingFloorSec := now.Unix() - activeUsageStepsWindowSec
	st.pruneColdRollupTailLocked(st.db, rollingFloorSec)

	// P1-10 hardening: bound historical ClearCleanedConversationSids tombstones in committedSnapSeq.
	const maxCommittedSnapSeqEntries = 16384
	const committedSnapSeqKeepRecent uint64 = 4096
	curSeq := globalSnapSeq.Load()
	st.committedMu.Lock()
	if len(st.committedSnapSeq) > maxCommittedSnapSeqEntries && curSeq > committedSnapSeqKeepRecent {
		cutoffSeq := curSeq - committedSnapSeqKeepRecent
		for ck, seq := range st.committedSnapSeq {
			if _, hasActiveGen := st.committedBlobGen[ck]; !hasActiveGen && seq < cutoffSeq {
				delete(st.committedSnapSeq, ck)
			}
		}
	}
	st.committedMu.Unlock()

	affected, _ := res.RowsAffected()
	_, _ = st.db.Exec(fmt.Sprintf(`PRAGMA incremental_vacuum(%d);`, incrementalVacuumPages))
	_, _ = st.db.Exec(`PRAGMA wal_checkpoint(TRUNCATE);`)
	_, _ = st.db.Exec(`PRAGMA optimize;`)
	st.MarkWALCheckpointed()
	if affected > 0 || gcDeleted > 0 {
		st.convVersion.Add(1)
		LogEvent("STORE_COMPACT", fmt.Sprintf("Compacted heavy prompt/tool blobs on %d expired conversations (> %dd, gc_cas=%d)", affected, keepDays, gcDeleted), map[string]any{
			"compactedRows": affected,
			"gcCasRows":     gcDeleted,
			"keepDays":      keepDays,
		})
	}
	return int(affected), nil
}

func (st *StateStore) pruneColdRollupTailLocked(qDB *sql.DB, rollingFloorSec int64) {
	st.coldMu.Lock()
	if len(st.coldRollupTail) == 0 {
		st.coldMu.Unlock()
		return
	}
	cutoffSec := st.coldRollupCutoff
	st.coldMu.Unlock()

	activeCutoff := rollingFloorSec
	if cutoffSec > 0 && cutoffSec < activeCutoff {
		activeCutoff = cutoffSec
	}
	activeSids := make(map[string]bool)
	if qDB != nil {
		if rows, err := qDB.Query(`SELECT DISTINCT lower(session_id) FROM usage_steps WHERE ts_sec >= ?`, activeCutoff); err == nil {
			for rows.Next() {
				var sid string
				if rows.Scan(&sid) == nil && sid != "" {
					activeSids[sid] = true
				}
			}
			_ = rows.Close()
		}
	}
	st.coldMu.Lock()
	cur := st.coldRollupTail
	if len(cur) > 0 {
		retainCount := 0
		for sid, step := range cur {
			if !activeSids[sid] && step.TsSec < rollingFloorSec {
				continue
			}
			retainCount++
		}
		if retainCount < len(cur) {
			// Copy-on-Write: never mutate a published coldRollupTail map in-place because
			// QueryColdWindowRollup callers iterate the returned snapshot without holding coldMu.
			if retainCount == 0 {
				st.coldRollupTail = nil
			} else {
				next := make(map[string]ParsedModelStep, retainCount)
				for sid, step := range cur {
					if !activeSids[sid] && step.TsSec < rollingFloorSec {
						continue
					}
					next[sid] = step
				}
				st.coldRollupTail = next
			}
		}
	}
	st.coldMu.Unlock()
}

// QueryColdWindowRollup streams usage_steps strictly older than cutoffUsed directly into a compact
// WindowAggregate (O(1) RAM — never retaining historical []ParsedModelStep slices in memory) and
// returns the last cold step per session plus the exact cutoffUsed boundary so callers can query
// active steps with ts_sec >= cutoffUsed with zero gap and zero overlap.
func (st *StateStore) QueryColdWindowRollup(gwSids map[string]bool, cutoffSec int64) (WindowAggregate, map[string]ParsedModelStep, int64, bool) {
	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return WindowAggregate{}, nil, cutoffSec, false
	}
	defer relRead()

	excludeApp := isAppConvExplicitlyDisabled()
	gwCnt := len(gwSids)

	st.coldMu.Lock()
	epoch0 := st.coldEpoch.Load()
	if st.coldRollupValid && st.coldRollupEpoch == epoch0 &&
		st.coldRollupGwCnt == gwCnt && st.coldRollupExApp == excludeApp &&
		cutoffSec >= st.coldRollupCutoff && cutoffSec-st.coldRollupCutoff <= 3600 {
		agg := st.coldRollupAgg
		tail := st.coldRollupTail
		cutoffUsed := st.coldRollupCutoff
		st.coldMu.Unlock()
		return agg, tail, cutoffUsed, true
	}
	st.coldMu.Unlock()

	var hasCold int
	_ = rDB.QueryRow(`SELECT 1 FROM usage_steps WHERE ts_sec < ? LIMIT 1`, cutoffSec).Scan(&hasCold)
	if hasCold == 0 {
		st.coldMu.Lock()
		if st.coldEpoch.Load() == epoch0 {
			st.coldRollupEpoch = epoch0
			st.coldRollupCutoff = cutoffSec
			st.coldRollupGwCnt = gwCnt
			st.coldRollupExApp = excludeApp
			st.coldRollupAgg = WindowAggregate{}
			st.coldRollupTail = nil
			st.coldRollupValid = true
		}
		st.coldMu.Unlock()
		return WindowAggregate{}, nil, cutoffSec, true
	}

	rows, err := rDB.Query(`
SELECT session_id, step_idx, source_cat, ts_sec, ttft_ms, stream_ms, elapsed_ms, tps, decode_tps,
       model_enum, model_id, model_label, model_family, model_tier, quota_group,
       raw_in, raw_cr, aligned_in, aligned_cr, out_tok, vis_out_tok, th_tok,
       has_thinking, cw_tok, tier_mult, in_cost_usd, cr_cost_usd, out_cost_usd,
       th_cost_usd, cost_usd, base1x_cost_usd, nocache_cost_usd, saved_usd, is_dsh_bridge, served_model
FROM usage_steps
WHERE ts_sec < ?
ORDER BY ts_sec ASC, step_idx ASC
`, cutoffSec)
	if err != nil {
		return WindowAggregate{}, nil, cutoffSec, false
	}
	defer rows.Close()

	acc := newWindowStepAccumulator()
	lastModelBySid := make(map[string]string, 64)
	prevBySid := make(map[string]ParsedModelStep, 64)
	for rows.Next() {
		var s ParsedModelStep
		var hasTh, isDsh int
		if err := rows.Scan(
			&s.SessionID, &s.StepIdx, &s.SourceCategory, &s.TsSec, &s.TtftMs, &s.StreamMs, &s.ElapsedMs, &s.Tps, &s.DecodeTps,
			&s.ModelEnum, &s.ModelID, &s.ModelLabel, &s.ModelFamily, &s.ModelTier, &s.QuotaGroup,
			&s.RawIn, &s.RawCr, &s.AlignedIn, &s.AlignedCr, &s.OutTok, &s.VisOutTok, &s.ThTok,
			&hasTh, &s.CwTok, &s.TierMultiplier, &s.InputCostUsd, &s.CacheCostUsd, &s.OutputCostUsd,
			&s.ThinkCostUsd, &s.CostUsd, &s.Base1xCostUsd, &s.NoCacheCostUsd, &s.SavedUsd, &isDsh, &s.ServedModel,
		); err != nil {
			continue
		}
		s.HasThinking = hasTh != 0
		s.IsDshBridge = isDsh != 0
		normalizeScannedUsageStep(&s)
		applyGatewaySidSourceLabel(&s, gwSids)
		if excludeApp && s.SourceCategory == "AGY_APP" {
			continue
		}
		item := annotateSingleStep(s, lastModelBySid, prevBySid)
		acc.add(item)
	}
	coldAgg := acc.finalize()

	// W2-07: Bound coldRollupTail to sessions active within the 8-day rolling window so historical
	// sessions from months ago are never retained indefinitely in RAM.
	activeSids := make(map[string]bool, 64)
	if aRows, aErr := rDB.Query(`SELECT DISTINCT lower(session_id) FROM usage_steps WHERE ts_sec >= ?`, cutoffSec); aErr == nil {
		for aRows.Next() {
			var sid string
			if aRows.Scan(&sid) == nil && sid != "" {
				activeSids[sid] = true
			}
		}
		_ = aRows.Close()
	}
	rollingFloorSec := time.Now().Unix() - activeUsageStepsWindowSec
	for sid, step := range prevBySid {
		if !activeSids[sid] && step.TsSec < rollingFloorSec {
			delete(prevBySid, sid)
		}
	}

	st.coldMu.Lock()
	if st.coldEpoch.Load() == epoch0 {
		st.coldRollupEpoch = epoch0
		st.coldRollupCutoff = cutoffSec
		st.coldRollupGwCnt = gwCnt
		st.coldRollupExApp = excludeApp
		st.coldRollupAgg = coldAgg
		st.coldRollupTail = prevBySid
		st.coldRollupValid = true
	}
	st.coldMu.Unlock()
	return coldAgg, prevBySid, cutoffSec, true
}

func (st *StateStore) QueryAllUsageSteps(gwSids map[string]bool) ([]ParsedModelStep, bool) {
	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return nil, false
	}
	defer relRead()

	rows, err := rDB.Query(`
SELECT session_id, step_idx, source_cat, ts_sec, ttft_ms, stream_ms, elapsed_ms, tps, decode_tps,
       model_enum, model_id, model_label, model_family, model_tier, quota_group,
       raw_in, raw_cr, aligned_in, aligned_cr, out_tok, vis_out_tok, th_tok,
       has_thinking, cw_tok, tier_mult, in_cost_usd, cr_cost_usd, out_cost_usd,
       th_cost_usd, cost_usd, base1x_cost_usd, nocache_cost_usd, saved_usd, is_dsh_bridge, served_model
FROM usage_steps
ORDER BY ts_sec ASC, step_idx ASC
`)
	if err != nil {
		return nil, false
	}
	allSteps := scanUsageStepRows(rows)
	_ = rows.Close()

	excludeApp := isAppConvExplicitlyDisabled()
	out := allSteps[:0]
	for i := range allSteps {
		applyGatewaySidSourceLabel(&allSteps[i], gwSids)
		if excludeApp && allSteps[i].SourceCategory == "AGY_APP" {
			continue
		}
		out = append(out, allSteps[i])
	}
	return out, true
}

func clonePromIntMap(src map[string]int) map[string]int {
	out := make(map[string]int, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func clonePromInt64Map(src map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

const promTurnsAggregateSQL = `
SELECT model_id, mode, stop_reason, usage_source, COUNT(*),
       COALESCE(SUM(in_tok), 0), COALESCE(SUM(cached_tok), 0),
       COALESCE(SUM(out_tok), 0), COALESCE(SUM(thinking_tok), 0)
FROM turns
GROUP BY model_id, mode, stop_reason, usage_source
`

const promConvCountersSQL = `
SELECT c.conv_key,
       MAX(c.compaction_rollovers, COALESCE(h.compaction_rollovers, 0)),
       MAX(c.session_reuses, COALESCE(h.session_reuses, 0))
FROM conversations c
LEFT JOIN conversation_hot h ON h.conv_key = c.conv_key AND h.agy_session_id = c.agy_session_id
`

func addPromTurnMetrics(turnsMap map[string]int, tokensMap map[string]int64, modelID, mode, stopReason, src string, count int, inTok, crTok, outTok, thinkTok int64) {
	if modelID == "" {
		modelID = DefaultModelID
	}
	if src == "" {
		src = "estimate"
	}
	em := promQuote(modelID)
	tk := fmt.Sprintf(`model=%s,mode=%s,stop_reason=%s,usage_source=%s`, em, promQuote(mode), promQuote(stopReason), promQuote(src))
	turnsMap[tk] += count
	tokensMap[fmt.Sprintf(`model=%s,kind="input"`, em)] += inTok
	tokensMap[fmt.Sprintf(`model=%s,kind="cached"`, em)] += crTok
	tokensMap[fmt.Sprintf(`model=%s,kind="output"`, em)] += outTok
	tokensMap[fmt.Sprintf(`model=%s,kind="thinking"`, em)] += thinkTok
}

func (st *StateStore) hydratePrometheusTotalsLocked() {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.db != nil {
		_ = st.hydratePrometheusTotalsFromDB(st.db)
	}
}

func (st *StateStore) hydratePrometheusTotalsFromDB(qDB *sql.DB) bool {
	if qDB == nil {
		return false
	}
	turnsMap := make(map[string]int)
	tokensMap := make(map[string]int64)
	convCounters := make(map[string]promConvHighWater)
	hasRows := false
	rows, err := qDB.Query(promTurnsAggregateSQL)
	if err != nil {
		return false
	}
	for rows.Next() {
		var m, mode, stop, src string
		var cnt int
		var sumIn, sumCr, sumOut, sumTh int64
		if rows.Scan(&m, &mode, &stop, &src, &cnt, &sumIn, &sumCr, &sumOut, &sumTh) == nil {
			hasRows = true
			addPromTurnMetrics(turnsMap, tokensMap, m, mode, stop, src, cnt, sumIn, sumCr, sumOut, sumTh)
		}
	}
	_ = rows.Close()

	var compTot, reuseTot int
	if cRows, cErr := qDB.Query(promConvCountersSQL); cErr == nil {
		for cRows.Next() {
			var ck string
			var rolls, reuses int
			if cRows.Scan(&ck, &rolls, &reuses) == nil {
				if rolls > 0 || reuses > 0 {
					compTot += rolls
					reuseTot += reuses
					convCounters[ck] = promConvHighWater{compactions: rolls, reuses: reuses}
				}
			}
		}
		_ = cRows.Close()
	}
	if compTot > 0 || reuseTot > 0 {
		hasRows = true
	}

	st.promDBQueries.Add(1)
	st.promMu.Lock()
	st.promTurns = turnsMap
	st.promTokens = tokensMap
	st.promConvCounters = convCounters
	st.promCompactions = compTot
	st.promReuses = reuseTot
	st.promHasRows = hasRows
	st.promHydrated = true
	st.promMu.Unlock()
	return true
}

func (st *StateStore) recordPromTurn(entry TurnHistoryEntry, inTok, crTok, outTok int, src string) {
	st.promMu.Lock()
	defer st.promMu.Unlock()
	if !st.promHydrated {
		return
	}
	if st.promTurns == nil {
		st.promTurns = make(map[string]int)
	}
	if st.promTokens == nil {
		st.promTokens = make(map[string]int64)
	}
	addPromTurnMetrics(
		st.promTurns, st.promTokens,
		entry.Model, entry.Mode, entry.StopReason, src,
		1, int64(inTok), int64(crTok), int64(outTok), int64(entry.ThinkingTokens),
	)
	st.promHasRows = true
}

func (st *StateStore) recordPromConvCounters(convKey string, rollovers, reuses int) {
	if convKey == "" || (rollovers <= 0 && reuses <= 0) {
		return
	}
	st.promMu.Lock()
	defer st.promMu.Unlock()
	if !st.promHydrated {
		return
	}
	hw := st.promConvCounters[convKey]
	changed := false
	if rollovers > hw.compactions {
		st.promCompactions += rollovers - hw.compactions
		hw.compactions = rollovers
		changed = true
	}
	if reuses > hw.reuses {
		st.promReuses += reuses - hw.reuses
		hw.reuses = reuses
		changed = true
	}
	if changed {
		if st.promConvCounters == nil {
			st.promConvCounters = make(map[string]promConvHighWater)
		}
		st.promConvCounters[convKey] = hw
		st.promHasRows = true
	}
}

func (st *StateStore) queryPrometheusTotals() (turnsByKey map[string]int, tokensByModelKind map[string]int64, compactions int, reuses int, ok bool) {
	if st == nil || !st.ready.Load() || primaryAccountDisabled() {
		return nil, nil, 0, 0, false
	}
	st.promMu.Lock()
	if st.promHydrated {
		turns := clonePromIntMap(st.promTurns)
		tokens := clonePromInt64Map(st.promTokens)
		comp := st.promCompactions
		reuse := st.promReuses
		st.promMu.Unlock()
		return turns, tokens, comp, reuse, true
	}
	st.promMu.Unlock()

	// Lazy one-time hydration when primary was disabled at boot and later enabled.
	// Lock order strictly follows st.mu -> st.promMu to serialize against concurrent writers.
	st.mu.Lock()
	if st.db == nil {
		st.mu.Unlock()
		return nil, nil, 0, 0, false
	}
	st.promMu.Lock()
	if st.promHydrated {
		turns := clonePromIntMap(st.promTurns)
		tokens := clonePromInt64Map(st.promTokens)
		comp := st.promCompactions
		reuse := st.promReuses
		st.promMu.Unlock()
		st.mu.Unlock()
		return turns, tokens, comp, reuse, true
	}
	st.promMu.Unlock()
	okHydrate := st.hydratePrometheusTotalsFromDB(st.db)
	st.mu.Unlock()
	if !okHydrate {
		return nil, nil, 0, 0, false
	}
	st.promMu.Lock()
	turns := clonePromIntMap(st.promTurns)
	tokens := clonePromInt64Map(st.promTokens)
	comp := st.promCompactions
	reuse := st.promReuses
	hydrated := st.promHydrated
	st.promMu.Unlock()
	return turns, tokens, comp, reuse, hydrated
}

func collectPrometheusSessionGauges(gs *GatewayServer) PrometheusSessionGauges {
	if gs == nil {
		return PrometheusSessionGauges{}
	}
	if prometheusSessionGaugesHook != nil {
		return prometheusSessionGaugesHook(gs)
	}
	if p, ok := any(gs).(prometheusSessionGaugeProvider); ok {
		return p.AtomicSessionGauges()
	}
	gs.mu.RLock()
	snap := make([]*AcpProjectSession, 0, len(gs.sessions))
	for _, s := range gs.sessions {
		if s != nil {
			snap = append(snap, s)
		}
	}
	gs.mu.RUnlock()
	var g PrometheusSessionGauges
	for _, s := range snap {
		s.mu.Lock()
		if s.SessionID != "" {
			g.LiveWorkers++
		} else if s.HibernatedSessionID != "" {
			g.HibernatedSessions++
		}
		g.ParkedCalls += len(s.ParkedCalls)
		if s.capacityFallbackSid != "" && s.capacityFallbackSid == s.SessionID && s.capacityFallbackTier != "" {
			g.CapacityFallbackActive++
		}
		s.mu.Unlock()
	}
	return g
}

func RenderPrometheusMetrics(gs *GatewayServer) string {
	var b strings.Builder
	promptsInFlight := promptsInFlightCount()
	var compactionsTotal int
	var reusesTotal int
	turnsByKey := make(map[string]int)
	tokensByModelKind := make(map[string]int64)

	skipLocalPromDB := primaryAccountDisabled()
	hasPersisted := skipLocalPromDB
	if !skipLocalPromDB {
		persistedTurns, persistedTokens, persistedComp, persistedReuses, okPersisted := GlobalStore.queryPrometheusTotals()
		if okPersisted {
			hasPersisted = true
			turnsByKey = persistedTurns
			tokensByModelKind = persistedTokens
			compactionsTotal = persistedComp
			reusesTotal = persistedReuses
		}
	}

	gauges := collectPrometheusSessionGauges(gs)
	if !hasPersisted && gs != nil {
		gs.mu.RLock()
		snap := make([]*AcpProjectSession, 0, len(gs.sessions))
		for _, s := range gs.sessions {
			if s != nil {
				snap = append(snap, s)
			}
		}
		gs.mu.RUnlock()
		for _, s := range snap {
			s.mu.Lock()
			compactionsTotal += s.CompactionRollovers
			reusesTotal += s.SessionReuses
			for _, t := range s.TurnHistory {
				src := "estimate"
				inT, crT, outT := 0, 0, 0
				if t.Usage != nil {
					inT = t.Usage.InputTokens
					crT = t.Usage.CachedReadTokens
					outT = t.Usage.OutputTokens
					if t.Usage.UsageSource != "" {
						src = t.Usage.UsageSource
					}
				}
				addPromTurnMetrics(turnsByKey, tokensByModelKind, t.Model, t.Mode, t.StopReason, src, 1, int64(inT), int64(crT), int64(outT), int64(t.ThinkingTokens))
			}
			s.mu.Unlock()
		}
	}
	liveWorkers := gauges.LiveWorkers
	hibernatedSessions := gauges.HibernatedSessions
	parkedCalls := gauges.ParkedCalls
	capacityFallbackActive := gauges.CapacityFallbackActive

	var reqTotal int64
	if gs != nil {
		reqTotal = gs.reqCounter.Load()
	}
	storeReadyVal := 0
	if GlobalStore.IsReady() {
		storeReadyVal = 1
	}

	b.WriteString("# HELP agy_gateway_store_ready Whether the persistent SQLite state store is initialized and healthy (1=ready, 0=degraded).\n")
	b.WriteString("# TYPE agy_gateway_store_ready gauge\n")
	fmt.Fprintf(&b, "agy_gateway_store_ready %d\n", storeReadyVal)

	b.WriteString("# HELP agy_gateway_live_workers Number of live ACP sessions in shared engine.\n")
	b.WriteString("# TYPE agy_gateway_live_workers gauge\n")
	fmt.Fprintf(&b, "agy_gateway_live_workers %d\n", liveWorkers)

	b.WriteString("# HELP agy_gateway_hibernated_sessions Number of hibernated sessions eligible for warm resume.\n")
	b.WriteString("# TYPE agy_gateway_hibernated_sessions gauge\n")
	fmt.Fprintf(&b, "agy_gateway_hibernated_sessions %d\n", hibernatedSessions)

	b.WriteString("# HELP agy_gateway_max_live_workers Configured maximum live ACP sessions.\n")
	b.WriteString("# TYPE agy_gateway_max_live_workers gauge\n")
	fmt.Fprintf(&b, "agy_gateway_max_live_workers %d\n", effectiveMaxLiveWorkers())

	b.WriteString("# HELP agy_gateway_prompts_inflight Number of concurrent prompts currently holding semaphore slots.\n")
	b.WriteString("# TYPE agy_gateway_prompts_inflight gauge\n")
	fmt.Fprintf(&b, "agy_gateway_prompts_inflight %d\n", promptsInFlight)

	b.WriteString("# HELP agy_gateway_max_concurrent_prompts Configured maximum concurrent prompts.\n")
	b.WriteString("# TYPE agy_gateway_max_concurrent_prompts gauge\n")
	fmt.Fprintf(&b, "agy_gateway_max_concurrent_prompts %d\n", effectiveMaxConcurrentPrompts())

	b.WriteString("# HELP agy_gateway_parked_calls Number of MCP tool calls currently parked waiting for host client.\n")
	b.WriteString("# TYPE agy_gateway_parked_calls gauge\n")
	fmt.Fprintf(&b, "agy_gateway_parked_calls %d\n", parkedCalls)

	b.WriteString("# HELP agy_gateway_requests_total Total HTTP requests handled by gateway.\n")
	b.WriteString("# TYPE agy_gateway_requests_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_requests_total %d\n", reqTotal)

	b.WriteString("# HELP agy_gateway_engine_exits_total Total shared ACP engine process exits.\n")
	b.WriteString("# TYPE agy_gateway_engine_exits_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_engine_exits_total %d\n", engineExitsTotal.Load())

	b.WriteString("# HELP agy_gateway_worker_cap_rejections_total Total HTTP 529 rejections caused by MaxLiveWorkers saturation.\n")
	b.WriteString("# TYPE agy_gateway_worker_cap_rejections_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_worker_cap_rejections_total %d\n", workerCapRejectionsTotal.Load())

	b.WriteString("# HELP agy_gateway_probe_slot_rejections_total Total background probe or non-preemptive utility slot rejections.\n")
	b.WriteString("# TYPE agy_gateway_probe_slot_rejections_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_probe_slot_rejections_total %d\n", probeSlotRejectionsTotal.Load())

	b.WriteString("# HELP agy_gateway_soft_detach_total Total prefill soft-detach outcomes by outcome (joined, expired, superseded).\n")
	b.WriteString("# TYPE agy_gateway_soft_detach_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_soft_detach_total{outcome=\"joined\"} %d\n", softDetachJoinedTotal.Load())
	fmt.Fprintf(&b, "agy_gateway_soft_detach_total{outcome=\"expired\"} %d\n", softDetachExpiredTotal.Load())
	fmt.Fprintf(&b, "agy_gateway_soft_detach_total{outcome=\"superseded\"} %d\n", softDetachSupersededTotal.Load())

	b.WriteString("# HELP agy_gateway_compaction_rollovers_total Total session rollovers caused by compaction.\n")
	b.WriteString("# TYPE agy_gateway_compaction_rollovers_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_compaction_rollovers_total %d\n", compactionsTotal)

	b.WriteString("# HELP agy_gateway_session_reuses_total Total sticky session reuses.\n")
	b.WriteString("# TYPE agy_gateway_session_reuses_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_session_reuses_total %d\n", reusesTotal)

	b.WriteString("# HELP agy_gateway_argon_degradation_detected_total Total Gemini 4 Argon shadow-degradation events detected.\n")
	b.WriteString("# TYPE agy_gateway_argon_degradation_detected_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_argon_degradation_detected_total %d\n", argonDegradationDetectedTotal.Load())

	b.WriteString("# HELP agy_gateway_argon_degradation_recovered_total Total Gemini 4 Argon shadow-degradation events transparently recovered in-turn.\n")
	b.WriteString("# TYPE agy_gateway_argon_degradation_recovered_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_argon_degradation_recovered_total %d\n", argonDegradationRecoveredTotal.Load())

	b.WriteString("# HELP agy_gateway_cache_burn_warnings_total Total long-context consecutive zero-cache burn warnings emitted.\n")
	b.WriteString("# TYPE agy_gateway_cache_burn_warnings_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_cache_burn_warnings_total %d\n", cacheBurnWarningsTotal.Load())

	b.WriteString("# HELP agy_gateway_orphan_relay_caps_total Total orphan parked tool relay loops stopped by MaxToolRelays/ParkedTtl.\n")
	b.WriteString("# TYPE agy_gateway_orphan_relay_caps_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_orphan_relay_caps_total %d\n", orphanRelayCapsTotal.Load())

	b.WriteString("# HELP agy_gateway_waf_autobisect_healed_total Total instant-429 WAF false-positive turns healed via auto-bisect.\n")
	b.WriteString("# TYPE agy_gateway_waf_autobisect_healed_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_waf_autobisect_healed_total %d\n", WafBisectHealedTotal.Load())

	b.WriteString("# HELP agy_gateway_capacity_fallback_active_sessions Number of live sessions currently clamped to a lower capacity fallback tier.\n")
	b.WriteString("# TYPE agy_gateway_capacity_fallback_active_sessions gauge\n")
	fmt.Fprintf(&b, "agy_gateway_capacity_fallback_active_sessions %d\n", capacityFallbackActive)

	b.WriteString("# HELP agy_gateway_capacity_fallback_events_total Total capacity fallback arm events (429/529 or chronic zero-cache degrade).\n")
	b.WriteString("# TYPE agy_gateway_capacity_fallback_events_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_capacity_fallback_events_total %d\n", capacityFallbackEventsTotal.Load())

	b.WriteString("# HELP agy_gateway_capacity_fallback_probes_total Total higher-tier recovery probes initiated after capacity fallback cooldown expiry.\n")
	b.WriteString("# TYPE agy_gateway_capacity_fallback_probes_total counter\n")
	fmt.Fprintf(&b, "agy_gateway_capacity_fallback_probes_total %d\n", capacityFallbackProbesTotal.Load())

	upState := CurrentUpgradeMetricState()
	b.WriteString("# HELP agy_gateway_upgrade_state Current upgrade candidate state (1 for the active state, 0 otherwise).\n")
	b.WriteString("# TYPE agy_gateway_upgrade_state gauge\n")
	for _, stLabel := range knownUpgradeMetricStates {
		v := 0
		if stLabel == upState {
			v = 1
		}
		fmt.Fprintf(&b, "agy_gateway_upgrade_state{state=%q} %d\n", stLabel, v)
	}
	if upState == "other" {
		fmt.Fprintf(&b, "agy_gateway_upgrade_state{state=\"other\"} 1\n")
	}

	b.WriteString("# HELP agy_gateway_turns_total Completed gateway turns by model, mode, stop_reason, and usage_source.\n")
	b.WriteString("# TYPE agy_gateway_turns_total counter\n")
	var tKeys []string
	for k := range turnsByKey {
		tKeys = append(tKeys, k)
	}
	sort.Strings(tKeys)
	for _, k := range tKeys {
		fmt.Fprintf(&b, "agy_gateway_turns_total{%s} %d\n", k, turnsByKey[k])
	}

	b.WriteString("# HELP agy_gateway_tokens_total Total tokens processed by gateway turns.\n")
	b.WriteString("# TYPE agy_gateway_tokens_total counter\n")
	var tokKeys []string
	for k := range tokensByModelKind {
		tokKeys = append(tokKeys, k)
	}
	sort.Strings(tokKeys)
	for _, k := range tokKeys {
		fmt.Fprintf(&b, "agy_gateway_tokens_total{%s} %d\n", k, tokensByModelKind[k])
	}
	if !isChildAccountWorker() && GlobalAccountManager != nil && GlobalAccountManager.HasConfiguredAccounts() {
		now := time.Now()
		accs := GlobalAccountManager.ListAccounts()
		ttl := GlobalAccountManager.stickyTTL()
		GlobalAccountManager.stickyMu.Lock()
		_, stickyByAcc := GlobalAccountManager.stickyLRU.snapshotCounts(now, ttl)
		GlobalAccountManager.stickyMu.Unlock()
		hvs := GlobalAccountManager.SnapshotHealthViews(accs, stickyByAcc, now)
		b.WriteString("# HELP agy_account_inflight Current in-flight requests per account.\n# TYPE agy_account_inflight gauge\n")
		for _, a := range accs {
			hv := hvs[a.ID]
			b.WriteString(fmt.Sprintf("agy_account_inflight{account=%s,state=%s} %d\n", promQuote(a.ID), promQuote(hv.State), hv.InFlight))
		}
		b.WriteString("# HELP agy_account_sticky_sessions Active sticky sessions pinned to each account.\n# TYPE agy_account_sticky_sessions gauge\n")
		for _, a := range accs {
			b.WriteString(fmt.Sprintf("agy_account_sticky_sessions{account=%q} %d\n", a.ID, hvs[a.ID].StickySessions))
		}
		b.WriteString("# HELP agy_account_cooldown_seconds Remaining cooldown seconds per account.\n# TYPE agy_account_cooldown_seconds gauge\n")
		for _, a := range accs {
			b.WriteString(fmt.Sprintf("agy_account_cooldown_seconds{account=%q} %d\n", a.ID, hvs[a.ID].CooldownSec))
		}
		b.WriteString("# HELP agy_account_requests_total Total upstream requests observed per account.\n# TYPE agy_account_requests_total counter\n")
		for _, a := range accs {
			b.WriteString(fmt.Sprintf("agy_account_requests_total{account=%q} %d\n", a.ID, hvs[a.ID].TotalRequests))
		}
		b.WriteString("# HELP agy_account_failures_total Total upstream failures observed per account.\n# TYPE agy_account_failures_total counter\n")
		for _, a := range accs {
			b.WriteString(fmt.Sprintf("agy_account_failures_total{account=%q} %d\n", a.ID, hvs[a.ID].TotalFailures))
		}
		b.WriteString("# HELP agy_account_rate_limits_total Total HTTP 429 rate limits per account.\n# TYPE agy_account_rate_limits_total counter\n")
		for _, a := range accs {
			b.WriteString(fmt.Sprintf("agy_account_rate_limits_total{account=%q} %d\n", a.ID, hvs[a.ID].Error429Count))
		}
		b.WriteString("# HELP agy_account_failovers_total Total pre-stream 1st-turn failovers departing from each account.\n# TYPE agy_account_failovers_total counter\n")
		for _, a := range accs {
			b.WriteString(fmt.Sprintf("agy_account_failovers_total{account=%q} %d\n", a.ID, hvs[a.ID].FailoverOutCount))
		}
		renderFederatedChildMetrics(&b, accs, gauges)
	}
	return b.String()
}

type federatedChildMetricSnap struct {
	up            int
	liveWorkers   int
	maxWorkers    int
	hibernated    int
	promptsFlight int
	parkedCalls   int
}

var (
	fedMetricsMu       sync.Mutex
	fedMetricsAt       time.Time
	fedMetricsCache    map[string]federatedChildMetricSnap
	fedMetricsInflight chan struct{}
	fedMetricsTTL      = 5 * time.Second
)

func fetchChildMetricEndpoint(ctx context.Context, url, key string) (snap federatedChildMetricSnap, statusCode int, ok bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return federatedChildMetricSnap{}, 0, false
	}
	if key != "" {
		req.Header.Set("x-api-key", key)
	}
	resp, err := peerHTTPClient.Do(req)
	if err != nil {
		return federatedChildMetricSnap{}, 0, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return federatedChildMetricSnap{}, resp.StatusCode, false
	}
	var raw struct {
		LiveWorkers             int `json:"liveWorkers"`
		MaxLiveWorkers          int `json:"maxLiveWorkers"`
		HibernatedSessions      int `json:"hibernatedSessions"`
		HibernatedSessionsCount int `json:"hibernatedSessionsCount"`
		PromptsInFlight         int `json:"promptsInFlight"`
		ParkedCalls             int `json:"parkedCalls"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 256*1024)).Decode(&raw); err != nil {
		return federatedChildMetricSnap{}, resp.StatusCode, false
	}
	hib := raw.HibernatedSessions
	if hib == 0 && raw.HibernatedSessionsCount > 0 {
		hib = raw.HibernatedSessionsCount
	}
	return federatedChildMetricSnap{
		up:            1,
		liveWorkers:   raw.LiveWorkers,
		maxWorkers:    raw.MaxLiveWorkers,
		hibernated:    hib,
		promptsFlight: raw.PromptsInFlight,
		parkedCalls:   raw.ParkedCalls,
	}, resp.StatusCode, true
}

func scrapeChildWorkerHealthSnap(peer gwcfg.DashboardPeerConfig, fallbackKey string) federatedChildMetricSnap {
	base := strings.TrimRight(strings.TrimSpace(peer.BaseURL), "/")
	if base == "" {
		return federatedChildMetricSnap{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	key := strings.TrimSpace(peer.APIKey)
	if key == "" {
		key = fallbackKey
	}
	// Prefer lightweight /api/internal/metrics-lite; fall back to /health if the peer does not expose it yet.
	snap, status, ok := fetchChildMetricEndpoint(ctx, base+"/api/internal/metrics-lite", key)
	if ok {
		return snap
	}
	if status == http.StatusNotFound || status == http.StatusMethodNotAllowed {
		if fallbackSnap, _, okFallback := fetchChildMetricEndpoint(ctx, base+"/health", key); okFallback {
			return fallbackSnap
		}
	}
	return federatedChildMetricSnap{}
}

func refreshFederatedChildMetricsSnapshot(accs []AccountProfile) map[string]federatedChildMetricSnap {
	peers, _ := GlobalAccountManager.ManagedPeersForDashboard()
	peerByID := make(map[string]gwcfg.DashboardPeerConfig, len(peers))
	for _, p := range peers {
		peerByID[p.ID] = p
	}
	fallbackKey := defaultPeerAPIKey(gwcfg.Current())
	next := make(map[string]federatedChildMetricSnap, len(accs))
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, a := range accs {
		if a.Primary {
			continue
		}
		p, ok := peerByID[a.ID]
		if !ok {
			mu.Lock()
			next[a.ID] = federatedChildMetricSnap{up: 0, maxWorkers: a.MaxLiveWorkers}
			mu.Unlock()
			continue
		}
		wg.Add(1)
		go func(id string, peer gwcfg.DashboardPeerConfig, maxW int) {
			defer wg.Done()
			s := scrapeChildWorkerHealthSnap(peer, fallbackKey)
			if s.maxWorkers <= 0 {
				s.maxWorkers = maxW
			}
			mu.Lock()
			next[id] = s
			mu.Unlock()
		}(a.ID, p, a.MaxLiveWorkers)
	}
	wg.Wait()
	return next
}

func renderFederatedChildMetrics(b *strings.Builder, accs []AccountProfile, primaryGauges PrometheusSessionGauges) {
	if b == nil || len(accs) == 0 || GlobalAccountManager == nil {
		return
	}
	hasChildren := false
	for _, a := range accs {
		if !a.Primary {
			hasChildren = true
			break
		}
	}

	var cached map[string]federatedChildMetricSnap
	if hasChildren {
		now := time.Now()
		fedMetricsMu.Lock()
		cached = fedMetricsCache
		fresh := cached != nil && now.Sub(fedMetricsAt) < fedMetricsTTL
		var waitCh chan struct{}
		doSyncRefresh := false
		doAsyncRefresh := false
		if !fresh {
			if cached != nil {
				// Stale-while-revalidate: serve cached child gauges immediately and refresh asynchronously.
				if fedMetricsInflight == nil {
					fedMetricsInflight = make(chan struct{})
					doAsyncRefresh = true
				}
			} else if fedMetricsInflight != nil {
				waitCh = fedMetricsInflight
			} else {
				fedMetricsInflight = make(chan struct{})
				doSyncRefresh = true
			}
		}
		fedMetricsMu.Unlock()

		if doAsyncRefresh {
			accsCopy := append([]AccountProfile(nil), accs...)
			go func() {
				defer func() {
					fedMetricsMu.Lock()
					ch := fedMetricsInflight
					fedMetricsInflight = nil
					fedMetricsMu.Unlock()
					if ch != nil {
						close(ch)
					}
				}()
				next := refreshFederatedChildMetricsSnapshot(accsCopy)
				fedMetricsMu.Lock()
				fedMetricsCache = next
				fedMetricsAt = time.Now()
				fedMetricsMu.Unlock()
			}()
		} else if waitCh != nil {
			<-waitCh
			fedMetricsMu.Lock()
			cached = fedMetricsCache
			fedMetricsMu.Unlock()
		} else if doSyncRefresh {
			defer func() {
				fedMetricsMu.Lock()
				ch := fedMetricsInflight
				fedMetricsInflight = nil
				fedMetricsMu.Unlock()
				if ch != nil {
					close(ch)
				}
			}()
			next := refreshFederatedChildMetricsSnapshot(accs)
			fedMetricsMu.Lock()
			fedMetricsCache = next
			fedMetricsAt = time.Now()
			cached = next
			fedMetricsMu.Unlock()
		}
	}

	snapFor := func(a AccountProfile) federatedChildMetricSnap {
		if a.Primary {
			return federatedChildMetricSnap{
				up:            1,
				liveWorkers:   primaryGauges.LiveWorkers,
				maxWorkers:    effectiveMaxLiveWorkers(),
				hibernated:    primaryGauges.HibernatedSessions,
				promptsFlight: promptsInFlightCount(),
				parkedCalls:   primaryGauges.ParkedCalls,
			}
		}
		if cached != nil {
			if s, ok := cached[a.ID]; ok {
				return s
			}
		}
		return federatedChildMetricSnap{up: 0, maxWorkers: a.MaxLiveWorkers}
	}

	b.WriteString("# HELP agy_account_worker_up Whether the account worker is reachable (1=up, 0=down).\n# TYPE agy_account_worker_up gauge\n")
	for _, a := range accs {
		fmt.Fprintf(b, "agy_account_worker_up{account=%q} %d\n", a.ID, snapFor(a).up)
	}
	b.WriteString("# HELP agy_account_live_workers Current live ACP workers per account.\n# TYPE agy_account_live_workers gauge\n")
	for _, a := range accs {
		fmt.Fprintf(b, "agy_account_live_workers{account=%q} %d\n", a.ID, snapFor(a).liveWorkers)
	}
	b.WriteString("# HELP agy_account_max_live_workers Configured max live ACP workers per account.\n# TYPE agy_account_max_live_workers gauge\n")
	for _, a := range accs {
		fmt.Fprintf(b, "agy_account_max_live_workers{account=%q} %d\n", a.ID, snapFor(a).maxWorkers)
	}
	b.WriteString("# HELP agy_account_hibernated_sessions Hibernated sessions per account.\n# TYPE agy_account_hibernated_sessions gauge\n")
	for _, a := range accs {
		fmt.Fprintf(b, "agy_account_hibernated_sessions{account=%q} %d\n", a.ID, snapFor(a).hibernated)
	}
	b.WriteString("# HELP agy_account_prompts_inflight Prompts holding promptSem per account.\n# TYPE agy_account_prompts_inflight gauge\n")
	for _, a := range accs {
		fmt.Fprintf(b, "agy_account_prompts_inflight{account=%q} %d\n", a.ID, snapFor(a).promptsFlight)
	}
	b.WriteString("# HELP agy_account_parked_calls Parked MCP tool calls per account.\n# TYPE agy_account_parked_calls gauge\n")
	for _, a := range accs {
		fmt.Fprintf(b, "agy_account_parked_calls{account=%q} %d\n", a.ID, snapFor(a).parkedCalls)
	}
}

// SessionClientMeta is an alias for gwstore.SessionClientMeta.

func (st *StateStore) backfillClientAndTimingLocked() {
	if st.db == nil {
		return
	}
	type convSeed struct {
		convKey, sysText, sysCAS, initTools, initCAS, curTools, curCAS, proto string
	}
	var pending []convSeed
	if rows, err := st.db.Query(`
SELECT conv_key, system_text, system_text_cas, init_tools_json, init_tools_cas, cur_tools_json, cur_tools_cas, protocol
FROM conversations
WHERE client_id = '' OR client_label = '' OR (client_id = 'dsh' AND init_tools_json LIKE '%exec_command%' AND init_tools_json LIKE '%write_stdin%')
`); err == nil {
		for rows.Next() {
			var c convSeed
			if rows.Scan(&c.convKey, &c.sysText, &c.sysCAS, &c.initTools, &c.initCAS, &c.curTools, &c.curCAS, &c.proto) == nil {
				pending = append(pending, c)
			}
		}
		_ = rows.Close()
	}
	if len(pending) > 0 {
		var casHashes []string
		for _, c := range pending {
			if c.sysCAS != "" {
				casHashes = append(casHashes, c.sysCAS)
			}
			if c.initCAS != "" {
				casHashes = append(casHashes, c.initCAS)
			}
			if c.curCAS != "" {
				casHashes = append(casHashes, c.curCAS)
			}
		}
		if len(casHashes) > 0 {
			resolved := st.fetchBlobCASBatch(st.db, casHashes)
			for i := range pending {
				if pending[i].sysCAS != "" {
					if v, ok := resolved[pending[i].sysCAS]; ok {
						pending[i].sysText = v
					}
				}
				if pending[i].initCAS != "" {
					if v, ok := resolved[pending[i].initCAS]; ok {
						pending[i].initTools = v
					}
				}
				if pending[i].curCAS != "" {
					if v, ok := resolved[pending[i].curCAS]; ok {
						pending[i].curTools = v
					}
				}
			}
		}
	}
	for _, c := range pending {
		ci := InferHistoricalClientIdentity(c.convKey, c.sysText, c.initTools, c.curTools)
		proto := c.proto
		if proto == "" || (ci.ID == "codex" && proto == "Chat") {
			proto = ci.Protocol
		}
		_, _ = st.db.Exec(
			`UPDATE conversations SET client_id = ?, client_label = ?, protocol = ? WHERE conv_key = ?`,
			ci.ID, ci.Label, proto, c.convKey,
		)
	}
	_, _ = st.db.Exec(`
UPDATE turns
SET client_id = COALESCE((SELECT c.client_id FROM conversations c WHERE c.conv_key = turns.conv_key), turns.client_id),
    client_label = COALESCE((SELECT c.client_label FROM conversations c WHERE c.conv_key = turns.conv_key), turns.client_label),
    protocol = CASE
        WHEN turns.protocol = '' OR (turns.client_id = 'dsh' AND COALESCE((SELECT c.client_id FROM conversations c WHERE c.conv_key = turns.conv_key), '') = 'codex')
        THEN COALESCE((SELECT c.protocol FROM conversations c WHERE c.conv_key = turns.conv_key), turns.protocol)
        ELSE turns.protocol
    END
WHERE client_id = '' OR client_label = '' OR (turns.client_id = 'dsh' AND COALESCE((SELECT c.client_id FROM conversations c WHERE c.conv_key = turns.conv_key), '') = 'codex')
`)
	type orphanTurnSeed struct {
		id            int
		convKey, prot string
	}
	var orphanTurns []orphanTurnSeed
	if rows, err := st.db.Query(`SELECT id, conv_key, protocol FROM turns WHERE client_id = '' OR client_label = ''`); err == nil {
		for rows.Next() {
			var t orphanTurnSeed
			if rows.Scan(&t.id, &t.convKey, &t.prot) == nil {
				orphanTurns = append(orphanTurns, t)
			}
		}
		_ = rows.Close()
	}
	for _, t := range orphanTurns {
		ci := InferHistoricalClientIdentity(t.convKey, "", "", "")
		proto := t.prot
		if proto == "" {
			proto = ci.Protocol
		}
		_, _ = st.db.Exec(`UPDATE turns SET client_id = ?, client_label = ?, protocol = ? WHERE id = ?`, ci.ID, ci.Label, proto, t.id)
	}
	type badTimingRow struct {
		id, ttftMs, elapsedMs, outTok int
	}
	var badRows []badTimingRow
	if rows, err := st.db.Query(`
SELECT id, ttft_ms, elapsed_ms, out_tok
FROM turns
WHERE stream_ms > elapsed_ms AND elapsed_ms > 0
`); err == nil {
		for rows.Next() {
			var r badTimingRow
			if rows.Scan(&r.id, &r.ttftMs, &r.elapsedMs, &r.outTok) == nil {
				badRows = append(badRows, r)
			}
		}
		_ = rows.Close()
	}
	for _, r := range badRows {
		rawStream := 0
		if r.elapsedMs > r.ttftMs && r.ttftMs > 0 {
			rawStream = r.elapsedMs - r.ttftMs
		} else {
			rawStream = r.elapsedMs
		}
		_, normStream, _, _, decTps := computeStepTiming(r.ttftMs, rawStream, r.elapsedMs, r.outTok)
		_, _ = st.db.Exec(`UPDATE turns SET stream_ms = ?, decode_tps = ? WHERE id = ?`, normStream, decTps, r.id)
	}
}

func normalizeSessionIDFilter(sids []string) (unique []string, cacheKey string) {
	if len(sids) == 0 {
		return nil, ""
	}
	seen := make(map[string]bool, len(sids))
	for _, raw := range sids {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		low := strings.ToLower(s)
		if !seen[low] {
			seen[low] = true
			unique = append(unique, low)
		}
		if s != low && !seen[s] {
			seen[s] = true
			unique = append(unique, s)
		}
	}
	if len(unique) == 0 {
		return nil, ""
	}
	sort.Strings(unique)
	return unique, strings.Join(unique, ",")
}

func sqlInPlaceholders(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}

// QueryTurnCacheMissIndexForSessions scopes cache-miss lookup to the given session IDs via
// idx_turns_sid and caches the result keyed by Store.TurnsVersion().
func (st *StateStore) QueryTurnCacheMissIndexForSessions(sids []string) (byStep map[TurnMissKey]string, byFirstSession map[string]string) {
	byStep = map[TurnMissKey]string{}
	byFirstSession = map[string]string{}
	unique, cacheKey := normalizeSessionIDFilter(sids)
	if len(unique) == 0 {
		return byStep, byFirstSession
	}
	curVer := st.TurnsVersion()
	st.tailCacheMu.Lock()
	if st.tailMissVer == curVer && st.tailMissKey == cacheKey && st.tailMissByStep != nil {
		for k, v := range st.tailMissByStep {
			byStep[k] = v
		}
		for k, v := range st.tailMissByFirst {
			byFirstSession[k] = v
		}
		st.tailCacheMu.Unlock()
		return byStep, byFirstSession
	}
	st.tailCacheMu.Unlock()

	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return byStep, byFirstSession
	}
	defer relRead()
	args := make([]any, len(unique))
	for i, u := range unique {
		args[i] = u
	}
	q := `
SELECT agy_session_id, mode, in_tok, cached_tok, out_tok, raw_in_tok, raw_cr_tok, cache_miss
FROM turns
WHERE agy_session_id IN (` + sqlInPlaceholders(len(unique)) + `) AND cache_miss != ''
ORDER BY id DESC
LIMIT 500
`
	rows, err := rDB.Query(q, args...)
	if err != nil {
		return byStep, byFirstSession
	}
	defer rows.Close()
	for rows.Next() {
		var sid, mode, miss string
		var inT, crT, outT, rawIn, rawCr int
		if rows.Scan(&sid, &mode, &inT, &crT, &outT, &rawIn, &rawCr, &miss) != nil {
			continue
		}
		lsid := strings.ToLower(sid)
		if rawIn > 0 || rawCr > 0 {
			k := TurnMissKey{SessionID: lsid, InTok: rawIn, CrTok: rawCr, OutTok: outT}
			if _, exists := byStep[k]; !exists {
				byStep[k] = miss
			}
		}
		if inT > 0 || crT > 0 {
			k := TurnMissKey{SessionID: lsid, InTok: inT, CrTok: crT, OutTok: outT}
			if _, exists := byStep[k]; !exists {
				byStep[k] = miss
			}
		}
		if mode == "compaction_rollover" || mode == "argon_degraded_recovery" || mode == "high_capacity_fallback" || mode == "waf_autobisect_recovery" || mode == "cold_start" {
			if _, exists := byFirstSession[lsid]; !exists {
				byFirstSession[lsid] = miss
			}
		}
	}

	cpStep := make(map[TurnMissKey]string, len(byStep))
	for k, v := range byStep {
		cpStep[k] = v
	}
	cpFirst := make(map[string]string, len(byFirstSession))
	for k, v := range byFirstSession {
		cpFirst[k] = v
	}
	st.tailCacheMu.Lock()
	if st.TurnsVersion() == curVer {
		st.tailMissVer = curVer
		st.tailMissKey = cacheKey
		st.tailMissByStep = cpStep
		st.tailMissByFirst = cpFirst
	}
	st.tailCacheMu.Unlock()
	return byStep, byFirstSession
}

// LookupSessionClientMapForSessions resolves client attribution strictly for the supplied session IDs
// using idx_turns_sid / idx_conv_sid with a (ConvVersion + TurnsVersion)-keyed cache.
func (st *StateStore) LookupSessionClientMapForSessions(sids []string) map[string]SessionClientMeta {
	out := make(map[string]SessionClientMeta)
	unique, cacheKey := normalizeSessionIDFilter(sids)
	if len(unique) == 0 {
		return out
	}
	st.Flush()
	curVer := st.ConvVersion() + st.TurnsVersion()
	st.tailCacheMu.Lock()
	if st.tailClientVer == curVer && st.tailClientKey == cacheKey && st.tailClientMap != nil {
		for k, v := range st.tailClientMap {
			out[k] = v
		}
		st.tailCacheMu.Unlock()
		return out
	}
	st.tailCacheMu.Unlock()

	rDB, relRead := st.acquireReadDB()
	if rDB == nil {
		return out
	}
	defer relRead()
	mergeMeta := func(sid string, m SessionClientMeta) {
		prev, exists := out[sid]
		if !exists || isKnownSpecificClientID(m.ClientID) || !isKnownSpecificClientID(prev.ClientID) {
			out[sid] = m
		}
	}
	args := make([]any, len(unique))
	for i, u := range unique {
		args[i] = u
	}
	ph := sqlInPlaceholders(len(unique))
	if rows, err := rDB.Query(`
SELECT lower(agy_session_id), conv_key, client_id, client_label, protocol
FROM turns
WHERE agy_session_id IN (`+ph+`) AND (client_id != '' OR client_label != '')
ORDER BY id ASC
`, args...); err == nil {
		for rows.Next() {
			var sid string
			var m SessionClientMeta
			if rows.Scan(&sid, &m.ConvKey, &m.ClientID, &m.ClientLabel, &m.Protocol) == nil && sid != "" {
				mergeMeta(sid, m)
			}
		}
		_ = rows.Close()
	}
	if rows, err := rDB.Query(`
SELECT lower(c.agy_session_id), c.conv_key,
       COALESCE(NULLIF(h.client_id, ''), c.client_id),
       COALESCE(NULLIF(h.client_label, ''), c.client_label),
       COALESCE(NULLIF(h.protocol, ''), c.protocol)
FROM conversations c
LEFT JOIN conversation_hot h ON h.conv_key = c.conv_key AND h.agy_session_id = c.agy_session_id
WHERE c.agy_session_id IN (`+ph+`) AND (c.client_id != '' OR c.client_label != '' OR COALESCE(h.client_id, '') != '' OR COALESCE(h.client_label, '') != '')
`, args...); err == nil {
		for rows.Next() {
			var sid string
			var m SessionClientMeta
			if rows.Scan(&sid, &m.ConvKey, &m.ClientID, &m.ClientLabel, &m.Protocol) == nil && sid != "" {
				mergeMeta(sid, m)
			}
		}
		_ = rows.Close()
	}

	cp := make(map[string]SessionClientMeta, len(out))
	for k, v := range out {
		cp[k] = v
	}
	st.tailCacheMu.Lock()
	if st.ConvVersion()+st.TurnsVersion() == curVer {
		st.tailClientVer = curVer
		st.tailClientKey = cacheKey
		st.tailClientMap = cp
	}
	st.tailCacheMu.Unlock()
	return out
}

func (st *StateStore) LookupSessionClientMap() map[string]SessionClientMeta {
	st.Flush()
	rDB, relRead := st.acquireReadDB()
	out := make(map[string]SessionClientMeta)
	if rDB == nil {
		return out
	}
	defer relRead()
	mergeMeta := func(sid string, m SessionClientMeta) {
		prev, exists := out[sid]
		if !exists || isKnownSpecificClientID(m.ClientID) || !isKnownSpecificClientID(prev.ClientID) {
			out[sid] = m
		}
	}
	if rows, err := rDB.Query(`
SELECT lower(agy_session_id), conv_key, client_id, client_label, protocol
FROM turns
WHERE agy_session_id != '' AND (client_id != '' OR client_label != '')
ORDER BY id ASC
`); err == nil {
		for rows.Next() {
			var sid string
			var m SessionClientMeta
			if rows.Scan(&sid, &m.ConvKey, &m.ClientID, &m.ClientLabel, &m.Protocol) == nil && sid != "" {
				mergeMeta(sid, m)
			}
		}
		_ = rows.Close()
	}
	if rows, err := rDB.Query(`
SELECT lower(c.agy_session_id), c.conv_key,
       COALESCE(NULLIF(h.client_id, ''), c.client_id),
       COALESCE(NULLIF(h.client_label, ''), c.client_label),
       COALESCE(NULLIF(h.protocol, ''), c.protocol)
FROM conversations c
LEFT JOIN conversation_hot h ON h.conv_key = c.conv_key AND h.agy_session_id = c.agy_session_id
WHERE c.agy_session_id != '' AND (c.client_id != '' OR c.client_label != '' OR COALESCE(h.client_id, '') != '' OR COALESCE(h.client_label, '') != '')
`); err == nil {
		for rows.Next() {
			var sid string
			var m SessionClientMeta
			if rows.Scan(&sid, &m.ConvKey, &m.ClientID, &m.ClientLabel, &m.Protocol) == nil && sid != "" {
				mergeMeta(sid, m)
			}
		}
		_ = rows.Close()
	}
	return out
}

var promLabelReplacer = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`, "\r", "")

func promQuote(s string) string {
	return `"` + promLabelReplacer.Replace(s) + `"`
}
