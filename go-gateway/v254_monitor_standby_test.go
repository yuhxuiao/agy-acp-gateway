package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode"
)

func TestV254ChildWorkerRtRingPhantomThrottlingGuard(t *testing.T) {
	resetMonitorTripsForTest()
	t.Cleanup(func() {
		resetMonitorTripsForTest()
		initConfig()
	})
	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "1")
	t.Setenv("AGY_INSTANCE_ID", "child-acc4")
	t.Setenv("AGY_TOOL_RELAY_SEC", "")
	t.Setenv("AGY_TOOL_RELAY_MS", "")
	t.Setenv("AGY_MONITOR_RT_ASSUME_ACTIVE", "")
	initConfig()

	now := time.Now().UTC().Truncate(time.Second)
	acc := AccountProfile{ID: currentProcessAccountID(), PlanTierHint: "ultra"}

	// Simulate busy post-Dec-4 child worker: >4000 MCP tool dispatches in 5h and active Gemini
	// window with 0 upstream sir_flash_lite calls.
	SyncMonitorBudgetCalls(acc.ID, 0, now.Add(3*time.Hour).Format(time.RFC3339), now)
	RecordMonitorToolDispatchAt(acc.ID, 4500, now.Add(-2*time.Minute))

	snap := EvaluateMonitorBudget(acc, now)
	if snap.Calls5h != 0 || snap.Zone != monitorZoneGreen || snap.Tripped || snap.BurnRatePerHr != 0 {
		t.Fatalf("busy child worker without upstream monitor evidence must stay 0/green/standby, got %+v", snap)
	}

	// Verify toolRelayIntervalForTool keeps Green defaults (55s Read / 80s Bash >=32K / 120s 30m cap) without phantom yellow/red 135s/150s escalation.
	if got := toolRelayInterval(0); got != 55*time.Second {
		t.Fatalf("expected default 55s relay interval under standby guard, got %v", got)
	}
	if got := toolRelayIntervalForTool(0, "Read", 64000); got != 55*time.Second {
		t.Fatalf("expected 55s Read relay interval under standby guard, got %v", got)
	}
	if got := toolRelayIntervalForTool(31*time.Minute, "Bash", 64000); got != 120*time.Second {
		t.Fatalf("expected standby guard to cap 31m parked at 120s (not 150s yellow pressure hold), got %v", got)
	}
}

func TestV254ChildWorkerRtRingActivatesOnUpstreamEvidence(t *testing.T) {
	cases := []struct {
		name           string
		dispatches     int
		wantZone       string
		wantTripped    bool
		trigger        func(t *testing.T, accID string, now time.Time)
		wantMinCalls5h int
	}{
		{
			name:           "logCalls5h_red",
			dispatches:     4500,
			wantZone:       monitorZoneRed,
			wantMinCalls5h: 4500,
			trigger: func(t *testing.T, accID string, now time.Time) {
				SyncMonitorBudgetCalls(accID, 1, now.Add(3*time.Hour).Format(time.RFC3339), now)
			},
		},
		{
			name:           "logCalls5h_yellow",
			dispatches:     3400,
			wantZone:       monitorZoneYellow,
			wantMinCalls5h: 3400,
			trigger: func(t *testing.T, accID string, now time.Time) {
				SyncMonitorBudgetCalls(accID, 1, now.Add(3*time.Hour).Format(time.RFC3339), now)
			},
		},
		{
			name:           "scanRing",
			dispatches:     4500,
			wantZone:       monitorZoneRed,
			wantMinCalls5h: 4500,
			trigger: func(t *testing.T, accID string, now time.Time) {
				recordMonitorLogFinishAt(accID, now.Add(-10*time.Second), now)
			},
		},
		{
			name:           "tripped",
			dispatches:     4500,
			wantZone:       monitorZoneRed,
			wantTripped:    true,
			wantMinCalls5h: 4500,
			trigger: func(t *testing.T, accID string, now time.Time) {
				setMonitorTripForTest(accID, now.Add(2*time.Hour))
			},
		},
		{
			name:           "liteResetAt",
			dispatches:     4500,
			wantZone:       monitorZoneRed,
			wantMinCalls5h: 4500,
			trigger: func(t *testing.T, accID string, now time.Time) {
				RecordMonitorLiteResetAt(accID, now.Add(2*time.Hour), now)
			},
		},
		{
			name:           "env_assume_active",
			dispatches:     4500,
			wantZone:       monitorZoneRed,
			wantMinCalls5h: 4500,
			trigger: func(t *testing.T, accID string, now time.Time) {
				t.Setenv("AGY_MONITOR_RT_ASSUME_ACTIVE", "1")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resetMonitorTripsForTest()
			t.Cleanup(func() {
				resetMonitorTripsForTest()
				initConfig()
			})
			t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "1")
			t.Setenv("AGY_INSTANCE_ID", "child-ev-"+tc.name)
			t.Setenv("AGY_TOOL_RELAY_SEC", "")
			t.Setenv("AGY_TOOL_RELAY_MS", "")
			t.Setenv("AGY_MONITOR_RT_ASSUME_ACTIVE", "")
			initConfig()

			now := time.Now().UTC().Truncate(time.Second)
			acc := AccountProfile{ID: currentProcessAccountID(), PlanTierHint: "ultra"}

			// Pre-evidence: high rtRing dispatches remain gated in green standby.
			RecordMonitorToolDispatchAt(acc.ID, tc.dispatches, now.Add(-2*time.Minute))
			before := EvaluateMonitorBudget(acc, now)
			if before.Calls5h != 0 || before.Zone != monitorZoneGreen || before.BurnRatePerHr != 0 {
				t.Fatalf("expected standby before evidence, got %+v", before)
			}

			// Upstream monitor evidence arrives -> rtRing activates immediately.
			tc.trigger(t, acc.ID, now)
			after := EvaluateMonitorBudget(acc, now)
			if after.Calls5h < tc.wantMinCalls5h || after.Zone != tc.wantZone || after.Tripped != tc.wantTripped {
				t.Fatalf("expected activated rtRing calls>=%d zone=%s tripped=%v, got %+v",
					tc.wantMinCalls5h, tc.wantZone, tc.wantTripped, after)
			}
			if after.BurnRatePerHr <= 0 {
				t.Fatalf("expected BurnRatePerHr > 0 once rtRing activated, got %+v", after)
			}
			if got := toolRelayInterval(0); got != 135*time.Second {
				t.Fatalf("expected adaptive 135s relay interval after activation in %s zone, got %v", tc.wantZone, got)
			}
		})
	}
}

func TestV254ExplicitZeroAssumeActiveGatesPrimary(t *testing.T) {
	resetMonitorTripsForTest()
	t.Cleanup(func() {
		resetMonitorTripsForTest()
		initConfig()
	})
	t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
	t.Setenv("AGY_INSTANCE_ID", "primary-guard")
	t.Setenv("AGY_MONITOR_RT_ASSUME_ACTIVE", "0")
	initConfig()

	now := time.Now().UTC().Truncate(time.Second)
	acc := AccountProfile{ID: currentProcessAccountID(), PlanTierHint: "ultra"}
	RecordMonitorToolDispatchAt(acc.ID, 4200, now.Add(-1*time.Minute))

	snap := EvaluateMonitorBudget(acc, now)
	if snap.Calls5h != 0 || snap.Zone != monitorZoneGreen || snap.BurnRatePerHr != 0 {
		t.Fatalf("expected AGY_MONITOR_RT_ASSUME_ACTIVE=0 to gate rtRing without evidence, got %+v", snap)
	}

	recordMonitorLogFinishAt(acc.ID, now.Add(-5*time.Second), now)
	active := EvaluateMonitorBudget(acc, now)
	if active.Calls5h != 4200 || active.Zone != monitorZoneYellow {
		t.Fatalf("expected scanRing evidence to immediately activate rtRing=4200/yellow, got %+v", active)
	}
}

func isDashboardForbiddenEmoji(r rune) bool {
	if (r >= 0x1F300 && r <= 0x1FAFF) || (r >= 0x2600 && r <= 0x26FF) || (r >= 0x2700 && r <= 0x27BF) || r == 0xFE0F {
		return true
	}
	return false
}

func TestV254DashboardStandbyUXAndStyleGate(t *testing.T) {
	dashPath := filepath.Join("webui", "dashboard.html")
	rawBytes, err := os.ReadFile(dashPath)
	if err != nil {
		t.Fatalf("read %s: %v", dashPath, err)
	}
	html := string(rawBytes)

	// 1. Strict Dashboard UI Gate: ZERO em-dash (U+2014), ZERO en-dash (U+2013), ZERO emoji.
	for lineNo, line := range strings.Split(html, "\n") {
		for _, r := range line {
			if r == '—' {
				t.Fatalf("forbidden em-dash (U+2014) in %s line %d", dashPath, lineNo+1)
			}
			if r == '–' {
				t.Fatalf("forbidden en-dash (U+2013) in %s line %d", dashPath, lineNo+1)
			}
			if isDashboardForbiddenEmoji(r) {
				t.Fatalf("forbidden emoji %U (%q) in %s line %d", r, string(r), dashPath, lineNo+1)
			}
			if unicode.IsControl(r) && r != '\t' && r != '\r' && r != '\n' {
				t.Fatalf("unexpected control char %U in %s line %d", r, dashPath, lineNo+1)
			}
		}
	}

	// 2. Standby helpers and copy present in dashboard HTML.
	for _, needle := range []string{
		"function isMonitorBudgetStandby(",
		"function monitorStandbyTooltip(",
		"外审 待机",
		"sir_flash_lite",
		"429 熔断保护与额度异常归因守卫持续生效",
	} {
		if !strings.Contains(html, needle) {
			t.Fatalf("expected %q in %s", needle, dashPath)
		}
	}

	// 3. Execute JS rendering checks via node when available.
	nodeBin, err := exec.LookPath("node")
	if err != nil {
		t.Logf("node not found in PATH, skipping JS render assertion")
		return
	}
	jsProbe := `
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');
const html = fs.readFileSync(process.argv[1], 'utf8');
const m = html.match(/<script>([\s\S]*?)<\/script>/);
assert(m && m[1], 'script tag missing');
// Extract only helper functions up to fmtBurnRatio to run purely without DOM boot.
const src = m[1];
const startIdx = src.indexOf('const MONITOR_PRESET_META');
const endIdx = src.indexOf('function fmtBurnRatio(');
assert(startIdx > 0 && endIdx > startIdx, 'monitor helper slice not found');
const slice = src.slice(startIdx, endIdx);
const ctx = {
  fmt: (n) => String(n),
  esc: (s) => String(s ?? '').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'),
  svg: (name) => '<svg data-ic="' + name + '"></svg>',
  fmtLogTime: (s) => String(s || ''),
  state: { data: null },
  accState: { poolStats: {} },
};
vm.createContext(ctx);
vm.runInContext(slice, ctx);

// Case A: Standby (calls5h=0, !tripped, burnRatePerHr=0, hardCap=4800)
const standbyMon = { calls5h: 0, softCap: 3300, drainCap: 4250, hardCap: 4800, zone: 'green', tripped: false, burnRatePerHr: 0, preset: 'balanced' };
assert.strictEqual(ctx.isMonitorBudgetStandby(standbyMon), true);
const rowStandby = ctx.buildMonitorBudgetRowHTML(standbyMon);
assert(rowStandby.includes('外审 待机'), 'row must render standby label: ' + rowStandby);
assert(!rowStandby.includes('inst-qbar'), 'standby row must not render progress bar: ' + rowStandby);
assert(rowStandby.includes('sir_flash_lite') && rowStandby.includes('429'), 'standby row tooltip missing explanation: ' + rowStandby);

const inlineStandby = ctx.buildMonitorBudgetInlineHTML(standbyMon);
assert(inlineStandby.includes('外审 待机'), 'inline row must render standby label: ' + inlineStandby);
assert(!inlineStandby.includes('acc-mon-bar'), 'standby inline must not render progress bar: ' + inlineStandby);

// Case B: Active calls5h > 0 -> full live progress bar auto-resumes
const liveMon = { calls5h: 120, softCap: 3300, drainCap: 4250, hardCap: 4800, zone: 'green', tripped: false, burnRatePerHr: 0, preset: 'balanced' };
assert.strictEqual(ctx.isMonitorBudgetStandby(liveMon), false);
const rowLive = ctx.buildMonitorBudgetRowHTML(liveMon);
assert(rowLive.includes('inst-qbar inst-mon-bar') && rowLive.includes('120') && !rowLive.includes('外审 待机'), 'live row must render progress bar: ' + rowLive);
const inlineLive = ctx.buildMonitorBudgetInlineHTML(liveMon);
assert(inlineLive.includes('acc-mon-bar') && inlineLive.includes('120 / 4800') && !inlineLive.includes('外审 待机'), 'live inline must render progress bar: ' + inlineLive);

// Case C: Tripped with calls5h=0 -> NOT standby, renders live bar
const tripMon = { calls5h: 0, softCap: 3300, drainCap: 4250, hardCap: 4800, zone: 'red', tripped: true, burnRatePerHr: 0 };
assert.strictEqual(ctx.isMonitorBudgetStandby(tripMon), false);
assert(ctx.buildMonitorBudgetRowHTML(tripMon).includes('inst-qbar inst-mon-bar'), 'tripped row must render full bar');

// Case D: burnRatePerHr > 0 with calls5h=0 -> NOT standby, renders live bar
const burnMon = { calls5h: 0, softCap: 3300, drainCap: 4250, hardCap: 4800, zone: 'green', tripped: false, burnRatePerHr: 25 };
assert.strictEqual(ctx.isMonitorBudgetStandby(burnMon), false);
assert(ctx.buildMonitorBudgetRowHTML(burnMon).includes('inst-qbar inst-mon-bar'), 'burnRate row must render full bar');
`
	cmd := exec.Command(nodeBin, "-e", jsProbe, dashPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("node standby UX probe failed: %v\n%s", err, string(out))
	}
}
