package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode"
)

func TestKnownGatewaySidsVersionCacheAndDBIsolation(t *testing.T) {
	prevDB := GatewayStateDB
	t.Cleanup(func() {
		initConfig()
		InitGlobalStore(prevDB)
	})
	tmp1 := t.TempDir()
	tmp2 := t.TempDir()
	db1 := filepath.Join(tmp1, "gw1.db")
	db2 := filepath.Join(tmp2, "gw2.db")
	logFile := filepath.Join(tmp1, "gateway.log")

	t.Setenv("AGY_STATE_DB", db1)
	t.Setenv("AGY_PURE_API_HOME", filepath.Join(tmp1, "pure"))
	t.Setenv("AGY_GW_LOG", logFile)
	initConfig()
	InitGlobalStore(db1)

	sid1 := "11111111-1111-4000-8000-000000000001"
	sid2 := "22222222-2222-4000-8000-000000000002"
	sid3 := "33333333-3333-4000-8000-000000000003"

	s1 := NewAcpProjectSession("sid:k1", tmp1, "")
	s1.SessionID = sid1
	s1.MessageCount = 2
	GlobalStore.UpsertSession(s1)

	got1 := getKnownGatewaySids()
	if !got1[sid1] {
		t.Fatalf("expected sid1 in knownGwSids, got %v", got1)
	}
	gwSidMu.RLock()
	cachedVer1 := knownGwSidsVer
	cachedDB1 := knownGwSidsDBPath
	gwSidMu.RUnlock()
	if cachedDB1 != db1 || cachedVer1 != GlobalStore.SidSetVersion() {
		t.Fatalf("expected version cache synced to (%s, %d), got (%s, %d)", db1, GlobalStore.SidSetVersion(), cachedDB1, cachedVer1)
	}

	// Insert a raw row WITHOUT bumping GlobalStore.SidSetVersion() to prove the fast path skips SQLite scans on idle polls.
	GlobalStore.mu.Lock()
	_, err := GlobalStore.db.Exec(`INSERT OR IGNORE INTO known_gateway_sids (session_id) VALUES (?)`, sid2)
	GlobalStore.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	gotIdle := getKnownGatewaySids()
	if gotIdle[sid2] {
		t.Fatalf("expected idle poll with unchanged SidSetVersion() to hit fast memory cache without scanning SQLite")
	}

	// W2-02: inserting a turn for an ALREADY-known session_id does NOT bust SidSetVersion() or force a SQLite reload.
	GlobalStore.InsertTurn("sid:k1", TurnHistoryEntry{
		TurnIndex:     1,
		CompletedAtMs: time.Now().UnixMilli(),
		SessionID:     sid1,
		Mode:          "cold_start",
		Model:         "gemini-4-carbon",
		StopReason:    "end_turn",
	})
	gotSameSid := getKnownGatewaySids()
	if gotSameSid[sid2] {
		t.Fatalf("expected turn on already-known sid1 NOT to bust SidSetVersion() cache")
	}

	// Once a real store write introduces a NEW session_id, SidSetVersion() bumps and getKnownGatewaySids() refreshes (picking up sid2 too).
	sidNew := "44444444-4444-4000-8000-000000000004"
	sNew := NewAcpProjectSession("sid:k1-new", tmp1, "")
	sNew.SessionID = sidNew
	sNew.MessageCount = 1
	GlobalStore.UpsertSession(sNew)
	gotAfterBump := getKnownGatewaySids()
	if !gotAfterBump[sid1] || !gotAfterBump[sid2] || !gotAfterBump[sidNew] {
		t.Fatalf("expected sid1, sid2 & sidNew after SidSetVersion() bump, got %v", gotAfterBump)
	}

	// Switching GlobalStore to a fresh DB resets storeGwSids (preventing unbounded cross-DB growth).
	InitGlobalStore(db2)
	s3 := NewAcpProjectSession("sid:k3", tmp2, "")
	s3.SessionID = sid3
	s3.MessageCount = 2
	GlobalStore.UpsertSession(s3)

	gotDB2 := getKnownGatewaySids()
	if !gotDB2[sid3] || gotDB2[sid2] {
		t.Fatalf("expected DB2 storeGwSids to contain sid3 and drop DB1-only sid2, got %v", gotDB2)
	}
}

func TestPrometheusWafAutobisectAndUpgradeStateSet(t *testing.T) {
	prevDB := GatewayStateDB
	t.Cleanup(func() {
		initConfig()
		InitGlobalStore(prevDB)
	})
	tmp := t.TempDir()
	upDir := filepath.Join(tmp, "upgrade")
	t.Setenv("AGY_UPGRADE_DIR", upDir)
	t.Setenv("AGY_STATE_DB", filepath.Join(tmp, "state.db"))
	t.Setenv("AGY_PURE_API_HOME", filepath.Join(tmp, "pure"))
	t.Setenv("AGY_GW_LOG", filepath.Join(tmp, "gateway.log"))
	initConfig()
	InitGlobalStore(filepath.Join(tmp, "state.db"))

	beforeWaf := WafBisectHealedTotal.Load()
	WafBisectHealedTotal.Add(2)
	defer WafBisectHealedTotal.Add(-2)

	gs := NewGatewayServer()
	defer gs.Close()

	prom := RenderPrometheusMetrics(gs)
	wantWaf := fmt.Sprintf("agy_gateway_waf_autobisect_healed_total %d", beforeWaf+2)
	if !strings.Contains(prom, wantWaf) {
		t.Fatalf("expected %q in Prometheus metrics, got:\n%s", wantWaf, prom)
	}

	// Verify state-set invariant: sum(agy_gateway_upgrade_state) == 1
	re := regexp.MustCompile(`(?m)^agy_gateway_upgrade_state\{state="([^"]+)"\} (\d+)$`)
	matches := re.FindAllStringSubmatch(prom, -1)
	if len(matches) != len(knownUpgradeMetricStates) {
		t.Fatalf("expected %d upgrade state gauge lines, got %d", len(knownUpgradeMetricStates), len(matches))
	}
	sum := 0
	activeState := ""
	for _, m := range matches {
		if m[2] == "1" {
			sum++
			activeState = m[1]
		}
	}
	if sum != 1 || activeState != "none" {
		t.Fatalf("expected exactly 1 active state='none', got sum=%d active=%q", sum, activeState)
	}
}

func isEmojiRune(r rune) bool {
	return (r >= 0x1F300 && r <= 0x1FAFF) ||
		(r >= 0x2600 && r <= 0x27BF) ||
		(r >= 0xFE00 && r <= 0xFE0F) ||
		r == 0x200D
}

func TestDashboardHTMLRound4RolloverCompletenessStyleAndVMBehavior(t *testing.T) {
	html := RenderDashboardHTML()

	// 1. Strict style rules: zero em-dash, zero en-dash, zero Emoji, Decision U8 respected
	for i, r := range html {
		if r == '\u2014' || r == '\u2013' {
			t.Fatalf("dashboard.html contains forbidden dash U+%04X at byte %d", r, i)
		}
		if isEmojiRune(r) && !unicode.IsSpace(r) {
			t.Fatalf("dashboard.html contains forbidden emoji rune U+%04X (%q) at byte %d", r, string(r), i)
		}
	}
	if strings.Contains(html, "建议切换 Hydrogen") {
		t.Fatal("dashboard.html violates Decision U8 strict model pinning")
	}
	if strings.Contains(html, "等待 1.5.19+") {
		t.Fatal("dashboard.html still contains stale '等待 1.5.19+' fallback copy")
	}

	// 2. Every "rollover_..." code across non-test go-gateway/*.go must appear in MISS and MISS_SHORT
	goFiles, err := filepath.Glob("*.go")
	if err != nil || len(goFiles) == 0 {
		t.Fatalf("glob *.go failed: %v", err)
	}
	rollRe := regexp.MustCompile(`"(rollover_[a-z0-9_]+)"`)
	rollCodes := map[string]bool{}
	for _, f := range goFiles {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range rollRe.FindAllStringSubmatch(string(b), -1) {
			rollCodes[m[1]] = true
		}
	}
	if len(rollCodes) < 8 {
		t.Fatalf("expected >=8 rollover_* codes discovered in go-gateway/*.go, got %v", rollCodes)
	}
	missBlockRe := regexp.MustCompile(`(?s)const MISS = \{(.*?)\};\s*const MISS_SHORT = \{(.*?)\};`)
	mb := missBlockRe.FindStringSubmatch(html)
	if len(mb) != 3 {
		t.Fatal("could not locate MISS and MISS_SHORT blocks in RenderDashboardHTML")
	}
	for code := range rollCodes {
		if !strings.Contains(mb[1], code+":") {
			t.Fatalf("MISS dictionary in dashboard.html is missing %q", code)
		}
		if !strings.Contains(mb[2], code+":") {
			t.Fatalf("MISS_SHORT dictionary in dashboard.html is missing %q", code)
		}
	}

	// 3. Extract <script> and run syntax + behavioral assertions in Node VM when node is available
	startTag := "<script>"
	endTag := "</script>"
	si := strings.Index(html, startTag)
	ei := strings.LastIndex(html, endTag)
	if si < 0 || ei <= si {
		t.Fatal("missing <script>...</script> in RenderDashboardHTML")
	}
	scriptSrc := html[si+len(startTag) : ei]

	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed; skipping JS VM behavioral verification")
	}
	tmp := t.TempDir()
	jsFile := filepath.Join(tmp, "dashboard_script.js")
	if err := os.WriteFile(jsFile, []byte(scriptSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(nodeBin, "--check", jsFile).CombinedOutput(); err != nil {
		t.Fatalf("dashboard.html <script> failed node --check: %v\n%s", err, string(out))
	}

	harness := `
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');

const code = fs.readFileSync(process.argv[2], 'utf8');

class Elem {
  constructor(id = '', tag = 'DIV') {
    this.id = id;
    this.tagName = tag;
    this.textContent = '';
    this._innerHTML = '';
    this.hidden = false;
    this.value = 'ALL';
    this.dataset = {};
    this.style = {};
    this.attrs = {};
    this.listeners = {};
    this.children = [];
    this.focused = false;
    this.className = '';
    const classes = new Set();
    this.classList = {
      add: (...cs) => cs.forEach(c => classes.add(c)),
      remove: (...cs) => cs.forEach(c => classes.delete(c)),
      toggle: (c, on) => {
        const next = on === undefined ? !classes.has(c) : !!on;
        next ? classes.add(c) : classes.delete(c);
        return next;
      },
      contains: (c) => classes.has(c),
    };
  }
  set innerHTML(v) {
    this._innerHTML = String(v);
    if (this.id === 'river-bar') {
      const cnt = (this._innerHTML.match(/<i /g) || []).length;
      this.children = Array.from({ length: cnt }, () => new Elem('', 'I'));
    }
  }
  get innerHTML() { return this._innerHTML; }
  getAttribute(k) { return this.attrs[k] || ''; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  insertAdjacentHTML() {}
  addEventListener(ev, fn) { (this.listeners[ev] = this.listeners[ev] || []).push(fn); }
  dispatch(ev, obj) { for (const fn of (this.listeners[ev] || [])) fn(obj); }
  querySelectorAll() { return []; }
  querySelector() { return null; }
  contains() { return false; }
  closest() { return null; }
  scrollIntoView() { this.scrolled = true; }
  focus() { this.focused = true; }
}

const els = new Map();
function getEl(id) {
  if (!els.has(id)) els.set(id, new Elem(id));
  return els.get(id);
}

let fetchReply = async () => ({ ok: true, status: 200, json: async () => ({}) });
let rafId = 1;
const rafMap = new Map();
const stTtftHistory = [];

const ttftEl = getEl('st-ttft');
Object.defineProperty(ttftEl, 'textContent', {
  get() { return this._txt || ''; },
  set(v) { this._txt = String(v); stTtftHistory.push(this._txt); },
});

const famBtns = ['ALL', 'gemini', 'claude', 'gpt'].map(f => {
  const b = new Elem('', 'BUTTON');
  b.dataset.f = f;
  return b;
});
const fltBtns = ['all', 'canary', 'issue'].map(k => {
  const b = new Elem('', 'BUTTON');
  b.dataset.k = k;
  return b;
});
const winBtns = ['rolling5h', 'last24h', 'rolling7d', 'allTime'].map(w => {
  const b = new Elem('', 'BUTTON');
  b.dataset.w = w;
  return b;
});

const ctx = {
  console,
  Math, Date, Number, String, Boolean, Array, Object, Set, Map, RegExp, JSON, Promise, Error,
  parseFloat, isNaN,
  location: { protocol: 'http:', href: 'http://127.0.0.1:18891/', search: '', reload() {}, replace() {} },
  history: { replaceState() {} },
  localStorage: { getItem: () => 'rolling5h', setItem() {} },
  sessionStorage: { getItem: () => null, setItem() {} },
  navigator: { clipboard: { writeText: async () => {} } },
  window: { getSelection: () => null },
  performance: { now: () => 100 },
  matchMedia: () => ({ matches: false }),
  requestAnimationFrame: (fn) => { const id = ++rafId; rafMap.set(id, fn); return id; },
  cancelAnimationFrame: (id) => { rafMap.delete(id); },
  setInterval: () => 0,
  setTimeout: () => 0,
  fetch: (...args) => fetchReply(...args),
  document: {
    hidden: false,
    activeElement: null,
    getElementById: (id) => getEl(id),
    addEventListener: () => {},
    querySelectorAll: (sel) => {
      if (sel === '#fam-seg button') return famBtns;
      if (sel === '#flt-seg button') return fltBtns;
      if (sel === '#win-seg button') return winBtns;
      if (sel === '#log-body tr.row') return ctx.__logRows || [];
      return [];
    },
  },
};

vm.runInNewContext(code + '\n;this.__up = up;', ctx);

(async () => {
  // Seed valid dashboard state
  const samplePayload = {
    now: '2026-11-18T12:00:00Z',
    gateway: { uiBuildId: ctx.UI_BUILD_ID, defaultModel: 'gemini-4-carbon', models: [{ id: 'gemini-4-carbon', label: 'Gemini 4 Carbon', family: 'gemini' }], activeSessionsCount: 1, maxLiveWorkers: 8 },
    quota: {
      status: 'ok', updatedAt: '2026-11-18T11:59:00Z',
      geminiPool: { state: 'known', updatedAt: '2026-11-18T11:59:00Z' },
      groups: [{ name: 'Gemini models', buckets: [{ window: '5h', remainingFraction: 0.8, resetTime: '2026-11-18T15:00:00Z' }, { window: 'weekly', remainingFraction: 0.9, resetTime: '2026-11-22T15:00:00Z' }] }],
      deduction: { cap5hUsd: 200, capWeeklyUsd: 800, poolUsed5hUsd: 40, poolUsedWeeklyUsd: 80, localTotal5hUsd: 12.5, localSteps5h: 7, localTotalWeeklyUsd: 35.0, localStepsWeekly: 19, remEffectiveTokensAt99PctCache: 1000000, effectiveRemUsd: 160, bottleneck: '5h' },
      thirdPartyPool: { state: 'not_enabled', available: false, window5h: {}, windowWeekly: {} },
    },
    windows: {
      rolling5h: { stepsCount: 2, alignedCr: 50000, alignedIn: 2000, outTok: 400, thTok: 0, alignedHitRate: 96.2, hits99: 1, avgTtftMs: 850, avgDecodeTps: 120, costUsd: 0.12, savedUsd: 0.09, models: [{ modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon', family: 'gemini', steps: 2, rawIn: 2000, rawCr: 50000, outTok: 400, hitRate: 96.2, steadySteps: 1, steadyHitRate: 100, tiers: { '<img src=x onerror=1>': 1 } }] },
      last24h: { stepsCount: 2, avgTtftMs: 1500, models: [] },
      rolling7d: { stepsCount: 2, avgTtftMs: 1800, models: [] },
      allTime: { stepsCount: 2, avgTtftMs: 1800, models: [] },
    },
    canaryRoutes: [{ modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon', servedModel: 'gemini-4-carbon-exp', steps: 1, live: true }],
    cacheWarnings: [],
    liveSessions: [{ sessionId: 'sid-1', convKey: 'sid:1', model: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon', thoughtLevel: '<svg onload=1>', status: 'IDLE', lastHitRate: '96.2%' }],
    gatewayTurns: [],
    recentDbSteps: [
      { ts: '2026-11-18T11:58:00Z', sessionId: 'sid-1', stepIdx: 1, modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon', modelTier: '<b>bad</b>', servedModel: 'gemini-4-carbon-exp', servedMismatch: true, cacheMiss: 'rollover_cancelled_edit', alignedHitRate: '0.0%', totalCtx: 40000, alignedCr: 0, alignedIn: 40000, outTok: 100, ttftMs: 850, streamMs: 250, elapsedMs: 1100, costUsd: 0.08, savedUsd: 0 },
    ],
  };

  fetchReply = async () => ({ ok: true, status: 200, json: async () => samplePayload });
  await ctx.load(false, false);

  // Verify BUG-TEL-05 Gemini pool step counts rendered
  assert(getEl('f-gem').innerHTML.includes('7 步'), 'Gemini 5h step count missing: ' + getEl('f-gem').innerHTML);
  assert(getEl('f-gem').innerHTML.includes('19 步'), 'Gemini weekly step count missing: ' + getEl('f-gem').innerHTML);

  // Verify BUG-UI-04 new rollover_cancelled_edit translated
  assert(getEl('log-body').innerHTML.includes('改词重建'), 'rollover_cancelled_edit short label missing');

  // Verify BUG-UI-08 XSS escaping on tier across lanes, sessions, and log rows
  for (const id of ['lanes', 'sessions', 'log-body']) {
    const h = getEl(id).innerHTML;
    assert(!h.includes('<img src=x') && !h.includes('<svg onload=1>') && !h.includes('<b>bad</b>'), 'Unescaped tier HTML in ' + id + ': ' + h);
  }

  // Verify BUG-UI-05 cross-unit tween (850 ms -> 1.5 s must NOT flash 850.0) & RAF cancellation
  ctx.render(samplePayload, false);
  stTtftHistory.length = 0;
  winBtns[1].closest = () => winBtns[1]; // 850ms ('毫秒') -> 1.5 ('秒')
  getEl('win-seg').dispatch('click', { target: winBtns[1] });
  for (const frameFn of [...rafMap.values()]) frameFn(250);
  assert.deepStrictEqual(stTtftHistory, ['1.5'], 'Cross-unit switch must jump directly to 1.5 without tweening ms->s: ' + JSON.stringify(stTtftHistory));

  // Same-unit switch (1.5 '秒' -> 1.8 '秒') tweens smoothly & rapid re-switch cancels prior RAFs
  rafMap.clear();
  winBtns[2].closest = () => winBtns[2];
  getEl('win-seg').dispatch('click', { target: winBtns[2] });
  assert(rafMap.size >= 1 && rafMap.size <= 2, 'Expected 1-2 active RAFs (st-hit & st-ttft), got ' + rafMap.size);
  const priorRafIds = [...rafMap.keys()];
  winBtns[1].closest = () => winBtns[1];
  getEl('win-seg').dispatch('click', { target: winBtns[1] });
  assert(priorRafIds.every(id => !rafMap.has(id)) && rafMap.size <= 2, 'Expected all prior RAFs canceled on rapid re-switch');

  // Verify BUG-UI-03 HTTP 500 error JSON does not poison state.data
  fetchReply = async () => ({ ok: false, status: 500, json: async () => ({ error: 'boom' }) });
  await ctx.load(false, true);
  assert.strictEqual(getEl('live-txt').textContent, '连接断开');
  assert(getEl('sys-banners').innerHTML.includes('灰度路由观察'), 'Banners wiped by 500 response');

  // Verify BUG-UI-07 focusCanaryLogs clears conflicting filters & updates canaryCnt
  famBtns[2].closest = () => famBtns[2]; // select claude
  getEl('fam-seg').dispatch('click', { target: famBtns[2] });
  assert.strictEqual(getEl('flt-canary-btn').textContent, '仅灰度'); // 0 claude canary rows
  ctx.focusCanaryLogs();
  assert.strictEqual(getEl('flt-canary-btn').textContent, '仅灰度 (1)');
  assert(getEl('log-body').innerHTML.includes('gemini-4-carbon-exp'), 'focusCanaryLogs failed to clear family filter');

  // Verify BUG-UI-06 #log-body Enter/Space keydown expands & collapses row
  const rowEl = new Elem('', 'TR');
  rowEl.dataset.k = 'db:sid-1:1';
  rowEl.closest = (sel) => sel === 'tr.row' ? rowEl : null;
  ctx.__logRows = [rowEl];
  let prevented = false;
  getEl('log-body').dispatch('keydown', { key: 'Enter', target: rowEl, preventDefault() { prevented = true; } });
  assert(prevented && getEl('log-body').innerHTML.includes('换会话 (中断后修改重发)'), 'Enter keydown did not expand detail row');
  assert(rowEl.focused, 'Row focus not restored after expand');

  // Verify BUG-UI-02 renderUpgrade with approvalPending disables #up-ok and shows 已确认，等待执行
  fetchReply = async () => ({
    ok: true, status: 200,
    json: async () => ({
      enabled: true,
      approvalPending: true,
      pendingSwitch: false,
      engine: { alive: true, running: '/data/agy/1.5.9-aaaa/agy-acp-900k' },
      status: { updatedAt: '2026-11-18T11:55:00Z', current: { agy: '1.5.9', gateway: 'abcdef1234567890' }, candidate: { id: 'agy-1.5.10', kind: 'agy', version: '1.5.10', sha256: 'a'.repeat(64), state: 'ready' }, gates: [] },
    }),
  });
  await ctx.loadUpgrade();
  const upHTML = getEl('up-body').innerHTML;
  assert(upHTML.includes('已确认，等待执行'), 'approvalPending missing 已确认，等待执行: ' + upHTML);
  assert(/id="up-ok"[^>]*disabled/.test(upHTML), '#up-ok must be disabled when approvalPending=true: ' + upHTML);

  // Verify OPT-OBS-01 & BUG-UI-08: lastCheckError surfaced when !st, when c.state=failed without c.message, and when !c;
  // plus Object.hasOwn guards on MISS / MISS_SHORT / UP_KIND / UP_STATE against Object.prototype keys.
  fetchReply = async () => ({
    ok: true, status: 200,
    json: async () => ({ enabled: true, approvalPending: false, lastCheckError: 'status.json unreadable', status: null }),
  });
  await ctx.loadUpgrade();
  assert.strictEqual(getEl('up').hidden, false, '#up must unhide when !status && lastCheckError');
  assert(getEl('up-body').innerHTML.includes('status.json unreadable'), 'Missing status.json unreadable in #up-body: ' + getEl('up-body').innerHTML);

  fetchReply = async () => ({
    ok: true, status: 200,
    json: async () => ({
      enabled: true,
      approvalPending: false,
      lastCheckError: 'G3 ACP 契约: failed',
      status: { current: { agy: '1.5.9', gateway: 'abcdef123456' }, candidate: { id: 'agy-1.5.11', kind: 'constructor', version: '1.5.11', state: 'failed' } },
    }),
  });
  await ctx.loadUpgrade();
  const upFailHTML = getEl('up-body').innerHTML;
  assert(upFailHTML.includes('G3 ACP 契约: failed'), 'Missing fallback lastCheckError on failed candidate: ' + upFailHTML);
  assert(!upFailHTML.includes('function '), 'Prototype key in UP_KIND leaked function source: ' + upFailHTML);

  fetchReply = async () => ({
    ok: true, status: 200,
    json: async () => ({
      enabled: true,
      approvalPending: false,
      lastCheckError: '',
      status: { current: { agy: '1.5.9', gateway: 'abcdef123456' }, candidate: { id: 'agy-1.5.12', kind: 'agy', version: '1.5.12', state: 'toString' } },
    }),
  });
  await ctx.loadUpgrade();
  assert(!getEl('up-body').innerHTML.includes('function '), 'Prototype key in UP_STATE leaked function source: ' + getEl('up-body').innerHTML);

  fetchReply = async () => ({
    ok: true, status: 200,
    json: async () => ({
      enabled: true,
      approvalPending: false,
      lastCheckError: 'manifest fetch timeout',
      status: { current: { agy: '1.5.9', gateway: 'abcdef123456' }, candidate: null },
    }),
  });
  await ctx.loadUpgrade();
  assert(getEl('up-body').innerHTML.includes('manifest fetch timeout'), 'Missing lastCheckError when !candidate: ' + getEl('up-body').innerHTML);

  const protoPayload = JSON.parse(JSON.stringify(samplePayload));
  protoPayload.recentDbSteps[0].cacheMiss = 'toString';
  ctx.render(protoPayload, false);
  const protoLogHTML = getEl('log-body').innerHTML;
  assert(!protoLogHTML.includes('function '), 'Prototype key in MISS / MISS_SHORT leaked function source: ' + protoLogHTML);

  // Verify v2.4 Default Agent 1x mode-aware UX & secondary-worker 1.5.18 badge preservation:
  assert.strictEqual(ctx.parseAgySemverAtLeast('1.5.16', 1, 5, 17), false);
  assert.strictEqual(ctx.parseAgySemverAtLeast('1.5.17', 1, 5, 17), true);
  assert.strictEqual(ctx.parseAgySemverAtLeast('1.5.19', 1, 5, 17), true);
  assert.strictEqual(ctx.parseAgySemverAtLeast('1.5.20', 1, 5, 17), true);

  // 1) Before loadUpgrade() resolves (up.data = null): 1.5.19 + default has zero blocked banner & renders neutral Default 1x pill
  ctx.__up.data = null;
  const def19Payload = JSON.parse(JSON.stringify(samplePayload));
  def19Payload.gateway.agyVersion = '1.5.19';
  def19Payload.gateway.agentMode = 'default';
  def19Payload.gateway.agentModeConfig = 'auto';
  getEl('pool-ctrl-bar').hidden = true;
  ctx.render(def19Payload, false);
  assert(!getEl('sys-banners').innerHTML.includes('data-blocked-agy="1"'), '1.5.19 + default must NOT show blocked banner before loadUpgrade: ' + getEl('sys-banners').innerHTML);
  const pillsBeforeUp = getEl('quota-mon-pills').innerHTML;
  assert(pillsBeforeUp.includes('class="pool-badge ver-pill"') && pillsBeforeUp.includes('data-agent-mode="default"') && pillsBeforeUp.includes('agy 1.5.19 · Default 1x'),
    'Expected neutral agy 1.5.19 · Default 1x pill, got: ' + pillsBeforeUp);
  assert(!pillsBeforeUp.includes('ver-pill warn'), 'Default 1x pill must not have warn class: ' + pillsBeforeUp);

  // 2) After loadUpgrade() resolves on 1.5.19 + default: still zero banner & #up-dot stays hidden
  fetchReply = async () => ({
    ok: true, status: 200,
    json: async () => ({
      enabled: true,
      approvalPending: false,
      pendingSwitch: false,
      currentAgyVersion: '1.5.19',
      agentMode: 'default',
      agentModeConfig: 'auto',
      defaultAgent1xSupported: true,
      blockedVersionsDisabled: false,
      alwaysBlockedVersions: ['1.5.17', '1.5.18'],
      currentVersionBlocked: false,
      blockedVersionWarning: '',
      lastCheckError: '',
      status: { updatedAt: '2026-11-29T10:00:00Z', current: { agy: '1.5.19', gateway: 'abcdef123456' }, candidate: null },
    }),
  });
  await ctx.loadUpgrade();
  assert(!getEl('sys-banners').innerHTML.includes('data-blocked-agy="1"'), '1.5.19 + default must NOT show blocked banner after loadUpgrade: ' + getEl('sys-banners').innerHTML);
  assert.strictEqual(getEl('up-dot').hidden, true, '#up-dot must remain hidden on 1.5.19 + default without candidate');

  // 3) Secondary worker on 1.5.18 MUST still show blocked badge even when primary is 1.5.19 unblocked!
  //    In v2.4.4, agy >= 1.5.19 is unblocked in both custom and default modes; only 1.5.17/1.5.18 remain blocked.
  assert.strictEqual(ctx.isBlockedAgyVersion('1.5.18', 'default'), true, 'Secondary worker 1.5.18 must remain blocked when primary 1.5.19 is unblocked');
  assert.strictEqual(ctx.isBlockedAgyVersion('1.5.17', 'custom'), true, '1.5.17 in custom mode must remain blocked');
  assert.strictEqual(ctx.isBlockedAgyVersion('1.5.18', 'custom'), true, '1.5.18 in custom mode must remain blocked');
  assert.strictEqual(ctx.isBlockedAgyVersion('1.5.19', 'custom'), false, '1.5.19 in custom mode must be allowed in v2.4.4');
  assert.strictEqual(ctx.isBlockedAgyVersion('1.5.20', 'custom'), false, '1.5.20 in custom mode must be allowed in v2.4.4');
  assert.strictEqual(ctx.isBlockedAgyVersion('1.5.20', 'default'), false, '1.5.20 in default mode must not be blocked');
  const sec18Badge = ctx.buildAgyVersionBadgeHTML({ agyVersion: '1.5.18', agentMode: 'default', agentModeConfig: 'auto', engineAlive: true }, true, { allVersions: ['1.5.19', '1.5.18'] });
  assert(sec18Badge.includes('ver-pill warn') && sec18Badge.includes('受限版本'), 'Secondary 1.5.18 badge missing warn/受限版本: ' + sec18Badge);

  // 4) Custom mode on 1.5.19 does NOT render blocked banner, while 1.5.18 renders blocked banner; blockedVersionsDisabled=true suppresses all
  const custom19Payload = JSON.parse(JSON.stringify(samplePayload));
  custom19Payload.gateway.agyVersion = '1.5.19';
  custom19Payload.gateway.agentMode = 'custom';
  custom19Payload.gateway.agentModeConfig = 'custom';
  ctx.__up.data = null;
  ctx.render(custom19Payload, false);
  assert(!getEl('sys-banners').innerHTML.includes('data-blocked-agy="1"'), '1.5.19 + custom must NOT render data-blocked-agy="1" banner in v2.4.4');

  const custom18Payload = JSON.parse(JSON.stringify(samplePayload));
  custom18Payload.gateway.agyVersion = '1.5.18';
  custom18Payload.gateway.agentMode = 'custom';
  custom18Payload.gateway.agentModeConfig = 'custom';
  ctx.__up.data = null;
  ctx.render(custom18Payload, false);
  assert(getEl('sys-banners').innerHTML.includes('data-blocked-agy="1"'), '1.5.18 + custom must render data-blocked-agy="1" banner');

  ctx.__up.data = { blockedVersionsDisabled: true, currentVersionBlocked: false, currentAgyVersion: '1.5.18', agentMode: 'default' };
  assert.strictEqual(ctx.isBlockedAgyVersion('1.5.18', 'default'), false, 'blockedVersionsDisabled=true must unblock 1.5.18');
  assert.strictEqual(ctx.isBlockedAgyVersion('1.5.18', 'custom'), false, 'blockedVersionsDisabled=true must unblock 1.5.18 custom');

  // 5) Disabled primary account is hidden from main dashboard (tabs, quota cards, mini strip, count)
  //    whenever at least one active child account exists, and stale state.inst='primary' resets to 'ALL'.
  const mkInst = (id, label, selfFlag, disabledFlag, rem5h) => ({
    id, label, self: selfFlag, reachable: true, disabled: disabledFlag,
    schedState: disabledFlag ? 'disabled' : 'active',
    gateway: { agyVersion: '1.5.20', agentMode: 'custom', agentModeConfig: 'auto', engineAlive: !disabledFlag, activeSessionsCount: 0, maxLiveWorkers: disabledFlag ? 0 : 4 },
    quota: disabledFlag
      ? { status: 'not_enabled', error: '账号已停用', updatedAt: '2026-12-01T08:00:00Z', groups: [] }
      : { status: 'ok', updatedAt: '2026-12-01T09:05:00Z', planTier: 'ultra', planLabel: 'Ultra 20x',
          groups: [{ name: 'Gemini Models', buckets: [{ window: '5h', remainingFraction: rem5h, resetTime: '2026-12-01T11:00:00Z' }] }],
          deduction: { cap5hUsd: 200, capWeeklyUsd: 800, poolUsed5hUsd: 20, poolRem5hUsd: 180 } },
    health: { state: disabledFlag ? 'disabled' : 'healthy' },
    windows: samplePayload.windows,
  });

  // Case A: disabled primary + 2 active children -> hide primary, show 2 tabs & 2 cards, reset stale state.inst
  const disPrimMulti = JSON.parse(JSON.stringify(samplePayload));
  disPrimMulti.instances = [
    mkInst('tr20x', 'PrimaryDisabled', true, true, null),
    mkInst('acc4', 'ChildA', false, false, 0.90),
    mkInst('acc5', 'ChildB', false, false, 0.85),
  ];
  disPrimMulti.poolRouting = { routing: { strategy: 'sticky' }, groups: [], poolStats: { totalAccounts: 3, enabledAccounts: 2, healthyAccounts: 2 } };
  const vmState = vm.runInContext('state', ctx);
  vmState.inst = 'tr20x';
  vmState.quotaCollapsed = true;
  ctx.render(disPrimMulti, false);
  assert.strictEqual(vmState.inst, 'ALL', 'selecting hidden disabled primary must auto-reset state.inst to ALL');
  assert(getEl('inst-seg').innerHTML.includes('全部 (2)'), 'inst-seg count must exclude disabled primary: ' + getEl('inst-seg').innerHTML);
  assert(!getEl('inst-seg').innerHTML.includes('PrimaryDisabled'), 'inst-seg must hide disabled primary: ' + getEl('inst-seg').innerHTML);
  assert(getEl('inst-seg').innerHTML.includes('ChildA') && getEl('inst-seg').innerHTML.includes('ChildB'), 'inst-seg must keep active children');
  assert(!getEl('quota-mini-bar').innerHTML.includes('PrimaryDisabled'), 'quota-mini-bar must hide disabled primary');
  assert(getEl('quota-note').textContent.startsWith('2 账号'), 'quota-note must count 2 active accounts, got: ' + getEl('quota-note').textContent);
  // W3-06: expanding collapsed quota pool lazily renders #quota-multi cards
  ctx.toggleQuotaCollapse(false);
  assert(!getEl('quota-multi').innerHTML.includes('PrimaryDisabled'), 'quota-multi cards must hide disabled primary');
  assert(getEl('quota-multi').innerHTML.includes('ChildA') && getEl('quota-multi').innerHTML.includes('ChildB'), 'quota-multi cards must keep active children');

  // Case B: disabled primary + 1 active child -> hide primary, hide redundant 1-item tab bar, project child quota
  const disPrimOneChild = JSON.parse(JSON.stringify(samplePayload));
  disPrimOneChild.quota = { status: 'not_enabled', error: '账号已停用', updatedAt: '2026-12-01T08:00:00Z', groups: [] };
  disPrimOneChild.instances = [
    mkInst('tr20x', 'PrimaryDisabled', true, true, null),
    mkInst('acc4', 'ChildOnly', false, false, 0.88),
  ];
  disPrimOneChild.poolRouting = { routing: { strategy: 'sticky' }, groups: [], poolStats: { totalAccounts: 2, enabledAccounts: 1, healthyAccounts: 1 } };
  vmState.inst = 'tr20x';
  vmState.quotaCollapsed = true;
  ctx.render(disPrimOneChild, false);
  assert.strictEqual(vmState.inst, 'ALL', 'single active child case must reset state.inst to ALL');
  assert.strictEqual(getEl('inst-seg').hidden, true, 'single active child must hide redundant 1-item inst-seg');
  assert(getEl('quota-mini-bar').innerHTML.includes('88%'), 'collapsed mini-bar must project ChildOnly 88% quota instead of disabled primary: ' + getEl('quota-mini-bar').innerHTML);
  ctx.toggleQuotaCollapse(false);
  assert(!getEl('quota-multi').innerHTML.includes('PrimaryDisabled'), 'single active child quota-multi must hide disabled primary');
  assert(getEl('quota-multi').innerHTML.includes('ChildOnly'), 'single active child quota-multi must show ChildOnly');

  // Case C: all accounts disabled (only disabled primary) -> keep visible so dashboard is never blank
  const allDisabled = JSON.parse(JSON.stringify(samplePayload));
  allDisabled.instances = [mkInst('tr20x', 'PrimaryOnlyDisabled', true, true, null)];
  allDisabled.poolRouting = { routing: { strategy: 'sticky' }, groups: [], poolStats: { totalAccounts: 1, enabledAccounts: 0, healthyAccounts: 0 } };
  vmState.quotaCollapsed = false;
  ctx.render(allDisabled, false);
  assert.strictEqual(ctx.getVisibleInstances(allDisabled).length, 1, 'when all accounts are disabled, fallback must keep primary visible');

  // 6) Carbon Audit UI fixes (P1 #1, P1 #2, P2 #3, P2 #4):
  // (a) Carbon P1 #1: full single-child projection without disabled primary agyVersion/windows/turns/anomalies leakage
  const projOneChild = JSON.parse(JSON.stringify(samplePayload));
  projOneChild.gateway.agyVersion = '1.5.18'; // disabled primary blocked version must NOT leak
  projOneChild.gateway.tosTripped = true;
  projOneChild.gateway.tosTrippedReason = 'disabled primary tos';
  projOneChild.quota = { status: 'not_enabled', error: '账号已停用', updatedAt: '2026-12-01T08:00:00Z', groups: [] };
  const childWin = JSON.parse(JSON.stringify(samplePayload.windows));
  childWin.rolling5h.stepsCount = 99;
  const childOnlyInst = mkInst('acc4', 'ChildOnly', false, false, 0.88);
  childOnlyInst.gateway.agyVersion = '1.5.20';
  childOnlyInst.windows = childWin;
  childOnlyInst.canaryRoutes = [{ instanceId: 'acc4', modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon', servedModel: 'child-canary-v1', steps: 3, live: true }];
  childOnlyInst.cacheWarnings = [{ instanceId: 'acc4', modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon', streak: 4, uncachedTokens: 32000, contextTokens: 120000 }];
  projOneChild.instances = [
    mkInst('tr20x', 'PrimaryDisabled', true, true, null),
    childOnlyInst,
  ];
  projOneChild.liveSessions = [
    { instanceId: 'tr20x', sessionId: 'sid-prim-leak', convKey: 'sid:prim', model: 'gemini-4-carbon', status: 'IDLE' },
    { instanceId: 'acc4', sessionId: 'sid-child-ok', convKey: 'sid:child', model: 'gemini-4-carbon', status: 'IDLE' },
  ];
  projOneChild.gatewayTurns = [
    { instanceId: 'tr20x', convKey: 'sid:prim', turnIndex: 1, sessionId: 'sid-prim-leak', model: 'gemini-4-carbon', mode: 'cold_start', stopReason: 'end_turn', costUsd: 1.0 },
    { instanceId: 'acc4', convKey: 'sid:child', turnIndex: 2, sessionId: 'sid-child-ok', model: 'gemini-4-carbon', mode: 'sticky_delta', stopReason: 'end_turn', costUsd: 0.2 },
  ];
  projOneChild.recentDbSteps = [
    { instanceId: 'tr20x', ts: '2026-12-01T09:00:00Z', sessionId: 'sid-prim-leak', stepIdx: 1, modelId: 'gemini-4-carbon', alignedHitRate: '0%', costUsd: 1.0 },
    { instanceId: 'acc4', ts: '2026-12-01T09:01:00Z', sessionId: 'sid-child-ok', stepIdx: 2, modelId: 'gemini-4-carbon', alignedHitRate: '99%', costUsd: 0.05 },
  ];
  projOneChild.canaryRoutes = [
    { instanceId: 'tr20x', modelId: 'gemini-4-carbon', servedModel: 'prim-canary-leak', steps: 1, live: true },
    { instanceId: 'acc4', modelId: 'gemini-4-carbon', servedModel: 'child-canary-v1', steps: 3, live: true },
  ];
  projOneChild.cacheWarnings = [
    { instanceId: 'tr20x', modelId: 'gemini-4-carbon', streak: 9, uncachedTokens: 99999 },
    { instanceId: 'acc4', modelId: 'gemini-4-carbon', streak: 4, uncachedTokens: 32000 },
  ];
  projOneChild.quotaBurnAnomalies = [
    { accountId: 'tr20x', accountLabel: 'PrimaryDisabled', window: '5h', kind: 'multiplier_anomaly', severity: 'critical', poolUsedUsd: 80, expectedUsd: 20, ratio: 4.0 },
    { accountId: 'acc4', accountLabel: 'ChildOnly', window: 'weekly', kind: 'weekly_cap_shrink', severity: 'warn', poolUsedUsd: 120, expectedUsd: 75, ratio: 1.6, impliedCapUsd: 511, windowRatio: 2.8 },
  ];
  projOneChild.poolRouting = {
    routing: { strategy: 'round-robin' },
    groups: [],
    poolStats: {
      totalAccounts: 2, enabledAccounts: 1, healthyAccounts: 1,
      monitorTrips: { tr20x: { trippedUntil: '2099-01-01T00:00:00Z' } },
      monitorBudgets: { tr20x: { calls5h: 99, hardCap: 60, zone: 'red' } },
    },
  };
  ctx.__up.data = null;
  vmState.inst = 'ALL';
  const viewOne = ctx.projectInstanceView(projOneChild);
  assert.strictEqual(viewOne.gateway.agyVersion, '1.5.20', 'single-child projection must use child agyVersion, not disabled primary 1.5.18');
  assert.strictEqual(viewOne.gateway.tosTripped, false, 'single-child projection must not inherit disabled primary tosTripped');
  assert.strictEqual(viewOne.windows.rolling5h.stepsCount, 99, 'single-child projection must project child windows');
  assert.strictEqual(viewOne.liveSessions.length, 1);
  assert.strictEqual(viewOne.liveSessions[0].sessionId, 'sid-child-ok', 'single-child projection must filter liveSessions to child');
  assert.strictEqual(viewOne.gatewayTurns.length, 1);
  assert.strictEqual(viewOne.gatewayTurns[0].sessionId, 'sid-child-ok', 'single-child projection must filter gatewayTurns to child');
  assert.strictEqual(viewOne.recentDbSteps.length, 1);
  assert.strictEqual(viewOne.recentDbSteps[0].sessionId, 'sid-child-ok', 'single-child projection must filter recentDbSteps to child');
  assert.strictEqual(viewOne.canaryRoutes.length, 1);
  assert.strictEqual(viewOne.canaryRoutes[0].servedModel, 'child-canary-v1', 'single-child projection must project child canaryRoutes');
  assert.strictEqual(viewOne.cacheWarnings.length, 1);
  assert.strictEqual(viewOne.quotaBurnAnomalies.length, 1);
  assert.strictEqual(viewOne.quotaBurnAnomalies[0].accountId, 'acc4', 'single-child projection must filter quotaBurnAnomalies to child');

  // Carbon P1 #1 (multi-child ALL view filtering): disabled primary items never leak into visible ALL view
  const projMultiChild = JSON.parse(JSON.stringify(projOneChild));
  projMultiChild.instances = [
    mkInst('tr20x', 'PrimaryDisabled', true, true, null),
    childOnlyInst,
    mkInst('acc5', 'ChildB', false, false, 0.77),
  ];
  projMultiChild.poolRouting.poolStats.totalAccounts = 3;
  projMultiChild.poolRouting.poolStats.enabledAccounts = 2;
  projMultiChild.poolRouting.poolStats.healthyAccounts = 2;
  vmState.inst = 'ALL';
  const viewMulti = ctx.projectInstanceView(projMultiChild);
  assert(viewMulti.liveSessions.every(s => s.instanceId !== 'tr20x'), 'ALL view must exclude disabled primary liveSessions');
  assert(viewMulti.gatewayTurns.every(t => t.instanceId !== 'tr20x'), 'ALL view must exclude disabled primary gatewayTurns');
  assert(viewMulti.recentDbSteps.every(r => r.instanceId !== 'tr20x'), 'ALL view must exclude disabled primary recentDbSteps');
  assert(viewMulti.canaryRoutes.every(r => r.instanceId !== 'tr20x'), 'ALL view must exclude disabled primary canaryRoutes');
  assert(viewMulti.cacheWarnings.every(w => w.instanceId !== 'tr20x'), 'ALL view must exclude disabled primary cacheWarnings');
  assert(viewMulti.quotaBurnAnomalies.every(a => a.accountId !== 'tr20x'), 'ALL view must exclude disabled primary quotaBurnAnomalies');

  // (b) Carbon P2 #3: buildPoolCtrlBarHTML via render() must skip disabled primary monitorTrips/monitorBudgets
  vmState.inst = 'ALL';
  ctx.render(projOneChild, false);
  const ctrlHTML = getEl('pool-ctrl-bar').innerHTML;
  assert(!ctrlHTML.includes('检查 429') && !ctrlHTML.includes('检查已满'), 'pool-ctrl-bar must skip disabled primary historical monitorTrips/monitorBudgets: ' + ctrlHTML);

  // (c) Carbon P1 #2: clicking [data-jump-inst] on single active child enters #quota-single and reveals return tab bar
  assert.strictEqual(getEl('quota-single').hidden, true, 'before jump, multi-account pool with 1 active child stays in quota-multi');
  assert.strictEqual(getEl('inst-seg').hidden, true, 'before jump, inst-seg stays hidden when state.inst === ALL and vis.length === 1');
  const jumpBtn = new Elem('', 'BUTTON');
  jumpBtn.dataset.jumpInst = 'acc4';
  jumpBtn.closest = (sel) => sel === '[data-jump-inst]' ? jumpBtn : null;
  getEl('quota-multi').dispatch('click', { target: jumpBtn });
  assert.strictEqual(vmState.inst, 'acc4', 'clicking [data-jump-inst] must keep state.inst === acc4');
  assert.strictEqual(getEl('quota-single').hidden, false, 'clicking [data-jump-inst] must enter #quota-single detail view');
  assert.strictEqual(getEl('quota-multi').hidden, true, 'entering #quota-single must hide #quota-multi');
  assert.strictEqual(getEl('inst-bar').hidden, false, 'drilled single active child must show #inst-bar for return navigation');
  assert.strictEqual(getEl('inst-seg').hidden, false, 'drilled single active child must show #inst-seg for return navigation');
  assert(getEl('inst-seg').innerHTML.includes('全部 (1)'), 'return tab bar must show 全部 (1): ' + getEl('inst-seg').innerHTML);
  ctx.setInstanceView('ALL');
  assert.strictEqual(vmState.inst, 'ALL', 'returning to ALL restores state.inst');
  assert.strictEqual(getEl('inst-seg').hidden, true, 'returning to ALL hides redundant 1-item inst-seg again');
  assert.strictEqual(getEl('quota-multi').hidden, false, 'returning to ALL restores #quota-multi');

  // (d) Carbon P2 #4: #quota-note status text for loading / not_enabled (disabled vs unauth) / error
  const noteCase = JSON.parse(JSON.stringify(samplePayload));
  delete noteCase.instances;
  delete noteCase.poolRouting;
  noteCase.quota = { status: 'loading', groups: [] };
  ctx.render(noteCase, false);
  assert.strictEqual(getEl('quota-note').textContent, '同步中', 'loading status must render 同步中');

  noteCase.quota = { status: 'not_enabled', error: '', groups: [] };
  ctx.render(noteCase, false);
  assert.strictEqual(getEl('quota-note').textContent, '待授权', 'not_enabled without disabled error must render 待授权');

  noteCase.quota = { status: 'not_enabled', error: '账号已停用', groups: [] };
  ctx.render(noteCase, false);
  assert.strictEqual(getEl('quota-note').textContent, '已停用', 'not_enabled with 账号已停用 must render 已停用');

  noteCase.quota = { status: 'error', error: 'timeout', groups: [] };
  ctx.render(noteCase, false);
  assert.strictEqual(getEl('quota-note').textContent, '读取异常', 'error status must render 读取异常');

  // 7) Quota Implied-Cap & Weekly-Cap Shrinkage Diagnostic UI:
  // (a) weekly_cap_shrink pill + banner + implied-cap tooltip in multi-account card & single-account footer
  const shrinkPayload = JSON.parse(JSON.stringify(samplePayload));
  shrinkPayload.gateway.agentMode = 'custom';
  shrinkPayload.quota.deduction = {
    cap5hUsd: 200, capWeeklyUsd: 800,
    poolUsed5hUsd: 40, poolUsedWeeklyUsd: 160,
    localTotal5hUsd: 36.4, localSteps5h: 10,
    localTotalWeeklyUsd: 102.2, localStepsWeekly: 28,
    impliedCap5hUsd: 182, impliedCapWeeklyUsd: 511,
    ratio5hToWeekly: 2.8, deltaRatio5hToWeekly: 2.6,
    burnAnomalyWeekly: {
      kind: 'weekly_cap_shrink', severity: 'warn',
      poolUsedUsd: 160, expectedUsd: 102.2, ratio: 1.57,
      impliedCapUsd: 511, nominalCapUsd: 800, windowRatio: 2.8, deltaWindowRatio: 2.6,
      detail: '5h 池正常，按本机实耗反推 7d 周限约 $511',
    },
  };
  shrinkPayload.quotaBurnAnomalies = [{
    accountId: 'acc4', accountLabel: 'UltraChild', window: 'weekly',
    kind: 'weekly_cap_shrink', severity: 'warn',
    poolUsedUsd: 160, expectedUsd: 102.2, ratio: 1.57,
    impliedCapUsd: 511, windowRatio: 2.8, deltaWindowRatio: 2.6,
    detail: '5h 池正常，按本机实耗反推 7d 周限约 $511',
  }];
  vmState.inst = 'ALL';
  ctx.render(shrinkPayload, false);
  const gemBadgeShrink = getEl('b-gem').innerHTML;
  assert(gemBadgeShrink.includes('周限 ~$511 (2.6x)'), 'single-account b-gem must render weekly_cap_shrink badge: ' + gemBadgeShrink);
  assert(gemBadgeShrink.includes('标称周限 $800 vs 反推 ~$511'), 'weekly_cap_shrink tooltip must include nominal vs implied cap: ' + gemBadgeShrink);
  const fGemHTML = getEl('f-gem').innerHTML;
  assert(fGemHTML.includes('反推池容 ~$182') && fGemHTML.includes('反推池容 ~$511') && fGemHTML.includes('5h/7d 2.8x') && fGemHTML.includes('实时 2.6x'),
    'single-account #f-gem must display implied cap & ratio: ' + fGemHTML);
  const shrinkBanner = getEl('sys-banners').innerHTML;
  assert(shrinkBanner.includes('周限池疑似缩水'), 'all weekly_cap_shrink must render 周限池疑似缩水 banner heading: ' + shrinkBanner);
  assert(shrinkBanner.includes('属上游配额变化而非网关倍率故障'), 'weekly_cap_shrink banner must include root-cause hint: ' + shrinkBanner);
  assert(shrinkBanner.includes('反推周限 ~$511') && shrinkBanner.includes('5h/7d 2.6x'), 'weekly_cap_shrink banner chip must display impliedCapUsd & ratio: ' + shrinkBanner);

  // Multi-instance card footTitle implied-cap tooltip + cap_or_price_shift badge & banner
  const shiftPayload = JSON.parse(JSON.stringify(samplePayload));
  const instA = mkInst('acc4', 'AccShiftA', false, false, 0.72);
  instA.quota.deduction = {
    cap5hUsd: 200, capWeeklyUsd: 800,
    poolUsed5hUsd: 56, poolUsedWeeklyUsd: 160,
    localTotal5hUsd: 28, localTotalWeeklyUsd: 80,
    impliedCap5hUsd: 182, impliedCapWeeklyUsd: 511,
    deltaRatio5hToWeekly: 2.6,
    burnAnomaly5h: {
      kind: 'cap_or_price_shift', severity: 'warn',
      poolUsedUsd: 56, expectedUsd: 28, ratio: 2.0,
      impliedCapUsd: 100, detail: '5h 与 7d 同步偏高 2.0x',
    },
  };
  const instB = mkInst('acc5', 'AccMultB', false, false, 0.65);
  instB.gateway.agentMode = 'custom';
  instB.quota.deduction = {
    cap5hUsd: 200, capWeeklyUsd: 800,
    poolUsed5hUsd: 70, poolUsedWeeklyUsd: 140,
    localTotal5hUsd: 17.5, localTotalWeeklyUsd: 35,
    burnAnomaly5h: {
      kind: 'multiplier_anomaly', severity: 'critical',
      poolUsedUsd: 70, expectedUsd: 17.5, ratio: 4.0, agyVersion: '1.5.18',
    },
  };
  shiftPayload.instances = [instA, instB];
  shiftPayload.poolRouting = { routing: { strategy: 'round-robin' }, groups: [], poolStats: { totalAccounts: 2, enabledAccounts: 2, healthyAccounts: 2 } };
  shiftPayload.quotaBurnAnomalies = [{
    accountId: 'acc4', accountLabel: 'AccShiftA', window: '5h',
    kind: 'cap_or_price_shift', severity: 'warn',
    poolUsedUsd: 56, expectedUsd: 28, ratio: 2.0, impliedCapUsd: 100,
    detail: '5h 与 7d 同步偏高 2.0x',
  }];
  vmState.inst = 'ALL';
  ctx.render(shiftPayload, false);
  const multiHTML = getEl('quota-multi').innerHTML;
  assert(multiHTML.includes('扣额偏移 2.0x'), 'multi-instance card must render cap_or_price_shift pill: ' + multiHTML);
  assert(multiHTML.includes('反推池容: 5h ~$182 · 7d ~$511 · 5h/7d 2.8x (实时 2.6x)'),
    'multi-instance card footTitle must render implied-cap summary tooltip: ' + multiHTML);
  assert(multiHTML.includes('切换为官方默认模式'), 'multiplier_anomaly in custom mode must mention switching to 官方默认 mode in tooltip: ' + multiHTML);
  const shiftBanner = getEl('sys-banners').innerHTML;
  assert(shiftBanner.includes('5h 与 7d 扣额同步偏高') && shiftBanner.includes('quota_calibrate.py'),
    'all cap_or_price_shift must render 5h 与 7d 扣额同步偏高 banner: ' + shiftBanner);

  // Mixed anomaly kinds -> fallback heading 扣费倍率或额度异常
  shiftPayload.quotaBurnAnomalies.push({
    accountId: 'acc5', accountLabel: 'AccMultB', window: '5h',
    kind: 'multiplier_anomaly', severity: 'critical',
    poolUsedUsd: 70, expectedUsd: 17.5, ratio: 4.0, agyVersion: '1.5.18',
  });
  ctx.render(shiftPayload, false);
  assert(getEl('sys-banners').innerHTML.includes('扣费倍率或额度异常'),
    'mixed/multiplier burn anomalies must render 扣费倍率或额度异常 heading: ' + getEl('sys-banners').innerHTML);
})().catch(err => {
  console.error(err);
  process.exit(1);
});
`
	harnessFile := filepath.Join(tmp, "run_vm.js")
	if err := os.WriteFile(harnessFile, []byte(harness), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(nodeBin, harnessFile, jsFile).CombinedOutput(); err != nil {
		t.Fatalf("dashboard.html VM behavioral harness failed: %v\n%s", err, string(out))
	}
}

func TestDashboardHTMLW306LogMemoAndUpgradeCountdownVM(t *testing.T) {
	html := RenderDashboardHTML()

	// Verify strict hygiene: 0 em-dash, 0 en-dash, 0 emoji in dashboard.html
	for i, r := range html {
		if r == '—' || r == '–' {
			t.Fatalf("dashboard.html contains forbidden dash U+%04X at byte %d", r, i)
		}
		if isEmojiRune(r) && !unicode.IsSpace(r) {
			t.Fatalf("dashboard.html contains forbidden emoji rune U+%04X (%q) at byte %d", r, string(r), i)
		}
	}

	startTag := "<script>"
	endTag := "</script>"
	si := strings.Index(html, startTag)
	ei := strings.LastIndex(html, endTag)
	if si < 0 || ei <= si {
		t.Fatal("missing <script>...</script> in RenderDashboardHTML")
	}
	scriptSrc := html[si+len(startTag) : ei]

	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed; skipping JS VM behavioral verification")
	}
	tmp := t.TempDir()
	jsFile := filepath.Join(tmp, "dashboard_script.js")
	if err := os.WriteFile(jsFile, []byte(scriptSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(nodeBin, "--check", jsFile).CombinedOutput(); err != nil {
		t.Fatalf("dashboard.html <script> failed node --check: %v\n%s", err, string(out))
	}

	harness := `
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');

const code = fs.readFileSync(process.argv[2], 'utf8');

const RealDate = Date;
let mockNowMs = new RealDate(2026, 10, 18, 23, 59, 50).getTime(); // local 2026-11-18 23:59:50
function FakeDate(...args) {
  if (!(this instanceof FakeDate)) return new RealDate(mockNowMs).toString();
  return args.length === 0 ? new RealDate(mockNowMs) : new RealDate(...args);
}
FakeDate.prototype = RealDate.prototype;
FakeDate.now = () => mockNowMs;
FakeDate.parse = RealDate.parse;
FakeDate.UTC = RealDate.UTC;

function parseCountdownSpans(html) {
  const spans = [];
  const re = /<span\b([^>]*)>([\s\S]*?)<\/span>/g;
  let m;
  while ((m = re.exec(html)) !== null) {
    const attrStr = m[1];
    const untilM = attrStr.match(/data-countdown-until="([^"]*)"/);
    if (!untilM) continue;
    const expM = attrStr.match(/data-countdown-expired="([^"]*)"/);
    const el = new Elem('', 'SPAN');
    el.dataset.countdownUntil = untilM[1];
    if (expM) el.dataset.countdownExpired = expM[1];
    el.textContent = m[2];
    spans.push(el);
  }
  return spans;
}

class Elem {
  constructor(id = '', tag = 'DIV') {
    this.id = id;
    this.tagName = tag;
    this.textContent = '';
    this._innerHTML = '';
    this.innerHTMLWrites = 0;
    this._countdownSpans = [];
    this.hidden = false;
    this.value = 'ALL';
    this.dataset = {};
    this.style = {};
    this.attrs = {};
    this.listeners = {};
    this.children = [];
    this.className = '';
    const classes = new Set();
    this.classList = {
      add: (...cs) => cs.forEach(c => classes.add(c)),
      remove: (...cs) => cs.forEach(c => classes.delete(c)),
      toggle: (c, on) => {
        const next = on === undefined ? !classes.has(c) : !!on;
        next ? classes.add(c) : classes.delete(c);
        return next;
      },
      contains: (c) => classes.has(c),
    };
  }
  set innerHTML(v) {
    this._innerHTML = String(v);
    this.innerHTMLWrites++;
    this._countdownSpans = parseCountdownSpans(this._innerHTML);
  }
  get innerHTML() { return this._innerHTML; }
  getAttribute(k) { return this.attrs[k] || ''; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  insertAdjacentHTML() {}
  addEventListener(ev, fn) { (this.listeners[ev] = this.listeners[ev] || []).push(fn); }
  querySelectorAll(sel) {
    if (sel === '[data-countdown-until]') return this._countdownSpans;
    return [];
  }
  querySelector(sel) {
    if (sel === '[data-countdown-until]') return this._countdownSpans[0] || null;
    return null;
  }
  contains() { return false; }
  closest() { return null; }
}

const els = new Map();
function getEl(id) {
  if (!els.has(id)) els.set(id, new Elem(id));
  return els.get(id);
}

const ctx = {
  console,
  Math, Date: FakeDate, Number, String, Boolean, Array, Object, Set, Map, RegExp, JSON, Promise, Error,
  parseFloat, isNaN,
  location: { protocol: 'http:', href: 'http://127.0.0.1:18891/', search: '', reload() {}, replace() {} },
  history: { replaceState() {} },
  localStorage: { getItem: () => 'rolling5h', setItem() {} },
  sessionStorage: { getItem: () => null, setItem() {} },
  navigator: { clipboard: { writeText: async () => {} } },
  window: { getSelection: () => null },
  performance: { now: () => 100 },
  matchMedia: () => ({ matches: false }),
  requestAnimationFrame: () => 0,
  cancelAnimationFrame: () => {},
  setInterval: () => 0,
  setTimeout: () => 0,
  fetch: async () => ({ ok: true, status: 200, json: async () => ({}) }),
  document: {
    hidden: false,
    activeElement: null,
    getElementById: (id) => getEl(id),
    addEventListener: () => {},
    querySelectorAll: () => [],
  },
};

vm.runInNewContext(code + '\n;this.__up = up; this.__state = state;', ctx);

let scanCalls = 0;
const origScan = ctx.scanLogRowsSinglePass;
ctx.scanLogRowsSinglePass = function(...args) {
  scanCalls++;
  return origScan.apply(this, args);
};

const localStepIso = new RealDate(2026, 10, 18, 10, 15, 30).toISOString();
const localStepIso2 = new RealDate(2026, 10, 18, 10, 14, 0).toISOString();
const localStepIso3 = new RealDate(2026, 10, 18, 10, 12, 0).toISOString();

function makeLogPayload() {
  return {
    now: new RealDate(mockNowMs).toISOString(),
    instances: [
      { id: 'acc1', label: 'AccOld', disabled: false, reachable: true },
      { id: 'acc2', label: 'AccBeta', disabled: false, reachable: true },
    ],
    liveSessions: [
      { sessionId: 'sid-live-gem', family: 'gemini', model: 'gemini-4-carbon', clientLabel: 'CLI' },
    ],
    gatewayTurns: [
      {
        convKey: 'sid:gw-1', turnIndex: 2, completedAtMs: 1700000002000, ts: localStepIso,
        sessionId: 'sid-gw-1', instanceId: 'acc1', instanceLabel: 'AccOld',
        clientId: 'cli', clientLabel: 'CLI', model: 'gemini-4-carbon', family: 'gemini',
        mode: 'sticky_delta', stopReason: 'end_turn', status: 'ok', cacheMiss: '', costUsd: 0.02,
      },
      {
        convKey: 'sid:gw-0', turnIndex: 1, completedAtMs: 1700000001000, ts: localStepIso3,
        sessionId: 'sid-gw-0', instanceId: 'acc2', instanceLabel: 'AccBeta',
        clientId: 'cli', clientLabel: 'CLI', model: 'gemini-4-carbon', family: 'gemini',
        mode: 'cold_start', stopReason: 'end_turn', status: 'ok', cacheMiss: '', costUsd: 0.05,
      },
    ],
    recentDbSteps: [
      {
        ts: localStepIso, sessionId: 'sid-top', stepIdx: 3, instanceId: 'acc1', instanceLabel: 'AccOld',
        clientId: 'cli', clientLabel: 'CLI', modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon',
        family: 'gemini', servedModel: 'gemini-4-carbon', cacheMiss: '', alignedHitRate: '99.0%',
        totalCtx: 50000, alignedCr: 49500, alignedIn: 500, outTok: 200, ttftMs: 500, streamMs: 200,
        elapsedMs: 700, costUsd: 0.01, savedUsd: 0.04,
      },
      {
        ts: localStepIso2, sessionId: 'sid-mid', stepIdx: 2, instanceId: 'acc1', instanceLabel: 'AccOld',
        clientId: 'cli', clientLabel: 'CLI', modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon',
        family: 'gemini', servedModel: 'gemini-4-carbon', cacheMiss: '', alignedHitRate: '98.0%',
        totalCtx: 40000, alignedCr: 39200, alignedIn: 800, outTok: 150, ttftMs: 500, streamMs: 200,
        elapsedMs: 700, costUsd: 0.02, savedUsd: 0.03,
      },
      {
        ts: localStepIso3, sessionId: 'sid-bot', stepIdx: 1, instanceId: 'acc2', instanceLabel: 'AccBeta',
        clientId: 'cli', clientLabel: 'CLI', modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon',
        family: 'gemini', servedModel: 'gemini-4-carbon', cacheMiss: '', alignedHitRate: '97.0%',
        totalCtx: 30000, alignedCr: 29100, alignedIn: 900, outTok: 120, ttftMs: 500, streamMs: 200,
        elapsedMs: 700, costUsd: 0.03, savedUsd: 0.02,
      },
    ],
  };
}

// --- 1. W3-06-LOG-MEMO-STALE regression tests ---
const basePayload = makeLogPayload();
ctx.__state.data = basePayload;
ctx.__state.inst = 'ALL';
ctx.__state.tab = 'db';
ctx.__state.userPickedTab = true;
const logBody = getEl('log-body');

// Initial render
ctx.renderLog(basePayload, false);
assert.strictEqual(scanCalls, 1, 'initial renderLog must scan once');
assert.strictEqual(logBody.innerHTMLWrites, 1, 'initial renderLog must write log-body once');
assert(logBody.innerHTML.includes('AccOld'), 'initial renderLog must show AccOld');
assert(logBody.innerHTML.includes('10:15:30') && !logBody.innerHTML.includes('11-18 10:15:30'),
  'same-day row must omit MM-DD prefix before midnight: ' + logBody.innerHTML);
assert.strictEqual(getEl('fam-gpt-btn').hidden, true, 'GPT filter button must start hidden');

// Identical poll -> 100% memoized skip (0 scans, 0 DOM rebuilds)
const identicalPoll = JSON.parse(JSON.stringify(basePayload));
ctx.renderLog(identicalPoll, true);
assert.strictEqual(scanCalls, 1, 'identical poll must skip scanLogRowsSinglePass');
assert.strictEqual(logBody.innerHTMLWrites, 1, 'identical poll must skip log-body DOM rebuild');

// Middle-of-window row insertion (boundaries [0] and [last] unchanged) -> must invalidate
const midInsert = JSON.parse(JSON.stringify(basePayload));
midInsert.recentDbSteps.splice(1, 0, {
  ts: localStepIso2, sessionId: 'sid-mid-inserted', stepIdx: 9, instanceId: 'acc1', instanceLabel: 'AccOld',
  clientId: 'cli', clientLabel: 'CLI', modelId: 'gemini-4-carbon', modelLabel: 'Gemini 4 Carbon',
  family: 'gemini', servedModel: 'gemini-4-carbon', cacheMiss: 'rollover_cancelled_edit', alignedHitRate: '0.0%',
  totalCtx: 42000, alignedCr: 0, alignedIn: 42000, outTok: 180, ttftMs: 600, streamMs: 200,
  elapsedMs: 800, costUsd: 0.09, savedUsd: 0,
});
ctx.renderLog(midInsert, true);
assert.strictEqual(scanCalls, 2, 'middle-of-window insertion must invalidate memoization');
assert.strictEqual(logBody.innerHTMLWrites, 2, 'middle-of-window insertion must rebuild log-body');
assert(logBody.innerHTML.includes('sid-mid-inserted'), 'inserted middle row must render in log-body');

// Same-length middle row mutation (same length, same first & last boundaries) -> must invalidate
const midSameLen = JSON.parse(JSON.stringify(midInsert));
midSameLen.recentDbSteps[1].sessionId = 'sid-mid-replaced';
midSameLen.recentDbSteps[1].costUsd = 0.1234;
ctx.renderLog(midSameLen, true);
assert.strictEqual(scanCalls, 3, 'same-length middle row mutation must invalidate memoization');
assert.strictEqual(logBody.innerHTMLWrites, 3, 'same-length middle row mutation must rebuild log-body');
assert(logBody.innerHTML.includes('sid-mid-replaced') && logBody.innerHTML.includes('$0.1234'),
  'replaced middle row must render updated sessionId and costUsd');

// Account instanceLabel rename (same length, same boundaries, same timestamps) -> must invalidate
const renamedPayload = JSON.parse(JSON.stringify(midSameLen));
renamedPayload.recentDbSteps[1].instanceLabel = 'AccRenamed';
ctx.renderLog(renamedPayload, true);
assert.strictEqual(scanCalls, 4, 'instanceLabel rename must invalidate memoization');
assert.strictEqual(logBody.innerHTMLWrites, 4, 'instanceLabel rename must rebuild log-body');
assert(logBody.innerHTML.includes('AccRenamed'), 'renamed instanceLabel must render in log-body');

// Identical poll after rename -> skips DOM rebuild
ctx.renderLog(JSON.parse(JSON.stringify(renamedPayload)), true);
assert.strictEqual(scanCalls, 4, 'identical poll after rename must skip scan');
assert.strictEqual(logBody.innerHTMLWrites, 4, 'identical poll after rename must skip DOM rebuild');

// Live GPT session arrival (dbRows and gwRows unchanged) -> must invalidate & reveal GPT button
const gptArrival = JSON.parse(JSON.stringify(renamedPayload));
gptArrival.liveSessions.push({
  sessionId: 'sid-live-gpt', family: 'gpt', model: 'gpt-5', clientLabel: 'Codex',
});
ctx.renderLog(gptArrival, true);
assert.strictEqual(scanCalls, 5, 'live GPT session arrival must invalidate memoization');
assert.strictEqual(getEl('fam-gpt-btn').hidden, false, 'live GPT session arrival must reveal #fam-gpt-btn');

// gwRows status/costUsd change -> must invalidate even when dbRows/boundaries unchanged
const gwMutated = JSON.parse(JSON.stringify(gptArrival));
gwMutated.gatewayTurns[0].status = 'error';
gwMutated.gatewayTurns[0].costUsd = 0.77;
ctx.renderLog(gwMutated, true);
assert.strictEqual(scanCalls, 6, 'gwRows status/costUsd change must invalidate memoization');

// Local midnight rollover (identical payload, clock advances to next local day 2026-11-19 00:00:10) -> must invalidate & refresh date prefixes
mockNowMs = new RealDate(2026, 10, 19, 0, 0, 10).getTime();
const writesBeforeMidnight = logBody.innerHTMLWrites;
ctx.renderLog(JSON.parse(JSON.stringify(gwMutated)), true);
assert.strictEqual(scanCalls, 7, 'local midnight rollover must invalidate memoization');
assert.strictEqual(logBody.innerHTMLWrites, writesBeforeMidnight + 1, 'local midnight rollover must rebuild log-body');
assert(logBody.innerHTML.includes('11-18 10:15:30'),
  'after local midnight, yesterday row must refresh with MM-DD prefix: ' + logBody.innerHTML);

// Identical poll on new day -> skips DOM rebuild again
ctx.renderLog(JSON.parse(JSON.stringify(gwMutated)), true);
assert.strictEqual(scanCalls, 7, 'identical poll after midnight must skip scan');
assert.strictEqual(logBody.innerHTMLWrites, writesBeforeMidnight + 1, 'identical poll after midnight must skip DOM rebuild');

// --- 2. W3-06-UPGRADE-COUNTDOWN-FLASH regression tests ---
const upBody = getEl('up-body');
ctx.document.hidden = true; // even while tab is hidden, scoped tickCountdowns(upBody) must hydrate immediately
ctx.__up.data = {
  enabled: true,
  currentAgyVersion: '1.5.24',
  status: {
    updatedAt: new RealDate(mockNowMs).toISOString(),
    current: { agy: '1.5.24', gateway: 'abcdef123456' },
    candidate: {
      id: 'cand-1',
      version: '1.5.25',
      kind: 'agy',
      state: 'verify_deferred',
      verifyDeferrals: 1,
      verifyNotBefore: new RealDate(mockNowMs + 305000).toISOString(), // 5m05s ahead
    },
  },
};
ctx.renderUpgrade();
let cdSpans = upBody.querySelectorAll('[data-countdown-until]');
assert.strictEqual(cdSpans.length, 1, 'verify_deferred with verifyNotBefore must render 1 countdown span');
assert.notStrictEqual(cdSpans[0].textContent, '--', 'renderUpgrade must immediately hydrate countdown without -- flash');
assert.strictEqual(cdSpans[0].textContent, '5m05s', 'expected hydrated countdown 5m05s, got: ' + cdSpans[0].textContent);

// Also verify expired verifyNotBefore immediately hydrates to 可立即验收 without -- flash
ctx.__up.data.status.candidate.verifyNotBefore = new RealDate(mockNowMs - 5000).toISOString();
ctx.renderUpgrade();
cdSpans = upBody.querySelectorAll('[data-countdown-until]');
assert.strictEqual(cdSpans.length, 1, 'expired verify_deferred must render 1 countdown span');
assert.strictEqual(cdSpans[0].textContent, '可立即验收', 'expired countdown must immediately hydrate to 可立即验收, got: ' + cdSpans[0].textContent);
`
	harnessFile := filepath.Join(tmp, "run_w3_06_vm.js")
	if err := os.WriteFile(harnessFile, []byte(harness), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(nodeBin, harnessFile, jsFile).CombinedOutput(); err != nil {
		t.Fatalf("W3-06 dashboard.html VM regression harness failed: %v\n%s", err, string(out))
	}
}
