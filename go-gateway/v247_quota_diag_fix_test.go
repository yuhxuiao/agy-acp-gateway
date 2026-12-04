package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestV247_QuotaDiag_Ultra20xNoFalseWeeklyCapShrink(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	t0 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	// Day 4 of 7d window (!sameWindowStart), fresh 5h window.
	reset5h := t0.Add(4*time.Hour + 45*time.Minute)
	resetWeekly := t0.Add(3 * 24 * time.Hour)

	// Subcase 1: Representative ultra20x-acc scenario with +1.0% active-session hold noise
	// on a fresh 5h window while cumulative weekly is completely normal ($267.84 vs $259.35 -> ~$774.6).
	q1 := makeDiagQuotaSnapshot(t0, 200, 800, 0.030, 0.3248, reset5h, resetWeekly, 5.20, 0.0, 249.35, 0.0)
	attachQuotaBurnAnomalies(&q1, "ultra20x-acc", "1.5.21", t0)
	if q1.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("baseline reading must not fire weekly_cap_shrink, got %+v", q1.Deduction.BurnAnomalyWeekly)
	}

	// Reading 2 (+5m): small delta polluted by +1.0% hold on both 5h and 7d (du5h=2.12%, duWk=1.00% -> 2.12x).
	t1 := t0.Add(5 * time.Minute)
	q2 := makeDiagQuotaSnapshot(t1, 200, 800, 0.0512, 0.3348, reset5h, resetWeekly, 9.00, 0.0, 259.35, 0.0)
	attachQuotaBurnAnomalies(&q2, "ultra20x-acc", "1.5.21", t1)
	if q2.Deduction.DeltaRatio5hToWeekly != nil {
		t.Fatalf("delta below active-session hold noise floor (du5h=2.12%%, duWk=1.00%%) must stay nil, got %.2f", *q2.Deduction.DeltaRatio5hToWeekly)
	}
	if q2.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("ultra20x-acc normal weekly ($267.84 vs $259.35, implied ~$775) must NOT fire weekly_cap_shrink, got %+v", q2.Deduction.BurnAnomalyWeekly)
	}
	if q2.Deduction.ImpliedCapWeeklyUsd == nil {
		t.Fatal("expected cumulative ImpliedCapWeeklyUsd to be populated")
	}
	assertNear(t, "ImpliedCapWeeklyUsd", *q2.Deduction.ImpliedCapWeeklyUsd, 774.6, 0.5)

	// Subcase 2: Even if a large delta crosses du5h>=4% and duWk>=1.5% with deltaRatio=2.12x,
	// if deltaImpliedCapWeekly is inflated (~$1410, NOT < $656) and cumulative weekly is normal (~$775),
	// both triggerDelta shrinkage evidence and the hard direction gate MUST suppress weekly_cap_shrink.
	resetQuotaDeltaTrackerForTest()
	qBase := makeDiagQuotaSnapshot(t0, 200, 800, 0.020, 0.3148, reset5h, resetWeekly, 3.50, 0.0, 231.15, 0.0)
	attachQuotaBurnAnomalies(&qBase, "ultra20x-large-delta", "1.5.21", t0)

	qNext := makeDiagQuotaSnapshot(t1, 200, 800, 0.0624, 0.3348, reset5h, resetWeekly, 11.00, 17.20, 241.15, 18.20)
	attachQuotaBurnAnomalies(&qNext, "ultra20x-large-delta", "1.5.21", t1)
	if qNext.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("inflated deltaImpliedCapWeekly (~$1410) with normal cumulative weekly (~$775) must NOT fire weekly_cap_shrink, got %+v", qNext.Deduction.BurnAnomalyWeekly)
	}

	// Subcase 3: Same-start fresh window where weekly spend is normal (ratioWeekly < 1.20, impliedCapWeekly ~$800)
	// even if winRatio dips below 3.0x due to 5h under-reporting -> must NOT fire weekly_cap_shrink.
	resetQuotaDeltaTrackerForTest()
	reset5hSame := t0.Add(3 * time.Hour)
	resetWeeklySame := t0.Add(7*24*time.Hour - 2*time.Hour)
	qSameNormal := makeDiagQuotaSnapshot(t0, 200, 800, 0.06, 0.025, reset5hSame, resetWeeklySame, 20.0, 0.0, 20.0, 0.0)
	attachQuotaBurnAnomalies(&qSameNormal, "same_start_normal_wk", "1.5.21", t0)
	if qSameNormal.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("same-start window with normal weekly implied cap ($800) must NOT fire weekly_cap_shrink, got %+v", qSameNormal.Deduction.BurnAnomalyWeekly)
	}
}

func TestV247_QuotaDiag_StaleQuotaAndMonitorBackfillNoDeltaInflation(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	t0 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(4 * 24 * time.Hour)

	// Reading 1: baseline at quotaUpdatedAt = t0.
	q1 := makeDiagQuotaSnapshot(t0, 200, 800, 0.10, 0.20, reset5h, resetWeekly, 20.0, 0.0, 160.0, 0.0)
	attachQuotaBurnAnomalies(&q1, "acc4", "1.5.21", t0)
	if q1.Deduction.DeltaRatio5hToWeekly != nil {
		t.Fatalf("expected nil delta on baseline, got %v", *q1.Deduction.DeltaRatio5hToWeekly)
	}

	// Reading 2: stale quota (same UpdatedAt = t0) while monitorEstWeeklyUsd grows by +$40 -> must stay nil.
	tStale0 := t0.Add(30 * time.Second)
	qStale0 := makeDiagQuotaSnapshot(t0, 200, 800, 0.10, 0.20, reset5h, resetWeekly, 20.0, 0.0, 160.0, 40.0)
	attachQuotaBurnAnomalies(&qStale0, "acc4", "1.5.21", tStale0)
	if qStale0.Deduction.DeltaRatio5hToWeekly != nil || qStale0.Deduction.DeltaImpliedCapWeeklyUsd != nil {
		t.Fatalf("stale quota before any valid delta must stay nil, got ratio=%v capWk=%v", qStale0.Deduction.DeltaRatio5hToWeekly, qStale0.Deduction.DeltaImpliedCapWeeklyUsd)
	}

	// Reading 3: genuinely newer /usage snapshot at t1 (+6m) with normal 4:1 spend:
	// du5h=0.06, duWk=0.015, de5h=$12, deWk=$12 -> deltaRatio=4.0, deltaCap5h=$200, deltaCapWeekly=$800.
	t1 := t0.Add(6 * time.Minute)
	q2 := makeDiagQuotaSnapshot(t1, 200, 800, 0.16, 0.215, reset5h, resetWeekly, 32.0, 0.0, 172.0, 0.0)
	attachQuotaBurnAnomalies(&q2, "acc4", "1.5.21", t1)
	if q2.Deduction.DeltaRatio5hToWeekly == nil || q2.Deduction.DeltaImpliedCap5hUsd == nil || q2.Deduction.DeltaImpliedCapWeeklyUsd == nil {
		t.Fatalf("expected valid delta on newer /usage poll, got %+v", q2.Deduction)
	}
	assertNear(t, "DeltaRatio5hToWeekly", *q2.Deduction.DeltaRatio5hToWeekly, 4.0, 0.02)
	assertNear(t, "DeltaImpliedCap5hUsd", *q2.Deduction.DeltaImpliedCap5hUsd, 200.0, 0.5)
	assertNear(t, "DeltaImpliedCapWeeklyUsd", *q2.Deduction.DeltaImpliedCapWeeklyUsd, 800.0, 0.5)

	// Reading 4: SAME cached /usage snapshot (UpdatedAt stays t1!) 45s later while monitorEstWeeklyUsd
	// grows by +$20 (would otherwise inflate deltaCapWeekly from $800 to $2133!).
	t2 := t1.Add(45 * time.Second)
	q3 := makeDiagQuotaSnapshot(t1, 200, 800, 0.16, 0.215, reset5h, resetWeekly, 32.0, 0.0, 172.0, 20.0)
	attachQuotaBurnAnomalies(&q3, "acc4", "1.5.21", t2)
	if q3.Deduction.DeltaImpliedCapWeeklyUsd == nil {
		t.Fatal("expected cached DeltaImpliedCapWeeklyUsd to be preserved while quota is unrefreshed")
	}
	assertNear(t, "cached DeltaImpliedCapWeeklyUsd", *q3.Deduction.DeltaImpliedCapWeeklyUsd, 800.0, 0.5)
	if q3.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("healthy 4:1 account with stale /usage must not trigger anomaly, got %+v", q3.Deduction.BurnAnomalyWeekly)
	}

	// Reading 5: genuinely newer /usage snapshot at t3 (+10m) where async weekly monitor backfill
	// caused deWk ($35) to desync sharply from de5h ($12; max(12*1.6, 12+6) = 19.2) ->
	// deltaImpliedCapWeeklyUsd MUST be suppressed (nil) instead of inflating to $1400+!
	t3 := t0.Add(10 * time.Minute)
	q4 := makeDiagQuotaSnapshot(t3, 200, 800, 0.16, 0.215, reset5h, resetWeekly, 32.0, 0.0, 172.0, 23.0)
	attachQuotaBurnAnomalies(&q4, "acc4", "1.5.21", t3)
	if q4.Deduction.DeltaImpliedCapWeeklyUsd != nil {
		t.Fatalf("deWk vs de5h desync must suppress DeltaImpliedCapWeeklyUsd, got %.1f", *q4.Deduction.DeltaImpliedCapWeeklyUsd)
	}
	if q4.Deduction.DeltaImpliedCap5hUsd == nil {
		t.Fatal("expected DeltaImpliedCap5hUsd to remain populated when de5h is clean")
	}
	assertNear(t, "DeltaImpliedCap5hUsd", *q4.Deduction.DeltaImpliedCap5hUsd, 200.0, 0.5)
}

func TestV247_QuotaDiag_RealMidWeekCapShrinkStillDetectedCleanly(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	t0 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	// Day 4 of 7d window with substantial prior normal weekly usage ($240 at 30% -> $800 cap).
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(3 * 24 * time.Hour)

	q1 := makeDiagQuotaSnapshot(t0, 200, 800, 0.10, 0.30, reset5h, resetWeekly, 20.0, 0.0, 240.0, 0.0)
	attachQuotaBurnAnomalies(&q1, "real_shrink_acc", "1.5.21", t0)
	if q1.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("expected nil anomaly on normal baseline, got %+v", q1.Deduction.BurnAnomalyWeekly)
	}

	// Upstream shrinks weekly cap mid-week from $800 -> ~$440 while 5h remains $200:
	// Spend $11.00 -> du5h=0.055 (5.5% >= 4%), duWk=0.025 (2.5% >= 1.5%), deltaRatio=2.20x,
	// deltaImpliedCap5h=$200, deltaImpliedCapWeekly=$440 (< 800*0.82 = $656).
	t1 := t0.Add(15 * time.Minute)
	q2 := makeDiagQuotaSnapshot(t1, 200, 800, 0.155, 0.325, reset5h, resetWeekly, 31.0, 0.0, 251.0, 0.0)
	attachQuotaBurnAnomalies(&q2, "real_shrink_acc", "1.5.21", t1)

	d := q2.Deduction
	if d.DeltaRatio5hToWeekly == nil || d.DeltaImpliedCap5hUsd == nil || d.DeltaImpliedCapWeeklyUsd == nil {
		t.Fatalf("expected all delta metrics populated on true shrink, got %+v", d)
	}
	assertNear(t, "DeltaRatio5hToWeekly", *d.DeltaRatio5hToWeekly, 2.20, 0.02)
	assertNear(t, "DeltaImpliedCap5hUsd", *d.DeltaImpliedCap5hUsd, 200.0, 0.5)
	assertNear(t, "DeltaImpliedCapWeeklyUsd", *d.DeltaImpliedCapWeeklyUsd, 440.0, 1.0)

	aw := d.BurnAnomalyWeekly
	if aw == nil {
		t.Fatal("expected weekly_cap_shrink to fire on real $800 -> $440 shrink")
	}
	if aw.Kind != "weekly_cap_shrink" {
		t.Fatalf("expected Kind=weekly_cap_shrink, got %q", aw.Kind)
	}
	// bestImpliedWeekly = $440 (< $800*0.55 = $440 boundary; check <= $440 or warn/critical).
	if aw.ImpliedCapUsd >= 800*0.85 {
		t.Fatalf("ImpliedCapUsd must reflect actual shrink (< $680), got %.1f", aw.ImpliedCapUsd)
	}
	assertNear(t, "aw.ImpliedCapUsd", aw.ImpliedCapUsd, 440.0, 1.0)
	if !strings.Contains(aw.Detail, "$440") || !strings.Contains(aw.Detail, "疑似上游缩减周限") {
		t.Fatalf("unexpected Detail: %q", aw.Detail)
	}
}

func TestV247_QuotaDiag_Expired5hBucketSuppressesUnattributedBurn(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	now := time.Date(2026, 12, 3, 10, 0, 30, 0, time.UTC)
	// Cached /usage snapshot taken 2 minutes ago (still QuotaStateKnown), whose 5h ResetTime
	// already passed 30 seconds ago (10:00:00Z): old-window poolUsed5h=$38.34 vs new-window local=$0.00.
	readAt := now.Add(-2 * time.Minute)
	expiredReset5h := now.Add(-30 * time.Second)
	activeResetWeekly := now.Add(3 * 24 * time.Hour)

	q := makeDiagQuotaSnapshot(readAt, 200, 800, 0.1917, 0.30, expiredReset5h, activeResetWeekly, 0.0, 0.0, 240.0, 0.0)
	q.Deduction.LocalSteps5h = 0
	attachQuotaBurnAnomalies(&q, "ultra20x-acc", "1.5.21", now)

	if q.Deduction.BurnAnomaly5h != nil {
		t.Fatalf("expired 5h bucket (now >= resetTime) must NOT fire unattributed_burn, got %+v", q.Deduction.BurnAnomaly5h)
	}
	if q.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("healthy active weekly bucket must not fire anomaly when 5h expired, got %+v", q.Deduction.BurnAnomalyWeekly)
	}
	if q.Deduction.ImpliedCap5hUsd != nil {
		t.Fatalf("expired 5h bucket must not emit ImpliedCap5hUsd, got %v", *q.Deduction.ImpliedCap5hUsd)
	}
	if q.Deduction.ImpliedCapWeeklyUsd == nil {
		t.Fatal("active weekly bucket should still populate ImpliedCapWeeklyUsd even when 5h expired")
	}

	// Verify active weekly anomaly still fires independently when only 5h is expired.
	qWkBurn := makeDiagQuotaSnapshot(readAt, 200, 800, 0.1917, 0.10, expiredReset5h, activeResetWeekly, 0.0, 0.0, 20.0, 0.0)
	qWkBurn.Deduction.LocalSteps5h = 0
	attachQuotaBurnAnomalies(&qWkBurn, "ultra20x-acc", "1.5.21", now)
	if qWkBurn.Deduction.BurnAnomaly5h != nil {
		t.Fatalf("expired 5h bucket must stay suppressed, got %+v", qWkBurn.Deduction.BurnAnomaly5h)
	}
	if qWkBurn.Deduction.BurnAnomalyWeekly == nil || qWkBurn.Deduction.BurnAnomalyWeekly.Kind != "multiplier_anomaly" {
		t.Fatalf("active weekly multiplier_anomaly must still fire when only 5h expired, got %+v", qWkBurn.Deduction.BurnAnomalyWeekly)
	}
}

func TestV247_QuotaDiag_RoundingJitterStartAfterReadUnixRetainsOpeningSteps(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	readAt := time.Date(2026, 12, 3, 10, 2, 0, 0, time.UTC)
	now := readAt.Add(20 * time.Second)
	// Upstream rounded reset5h up by +90s past readAt + 5h -> windowStartUnix = readAt + 90s > readUnix!
	reset5h := readAt.Add(5*time.Hour + 90*time.Second)
	resetWeekly := readAt.Add(4 * 24 * time.Hour)

	// Opening steps ran 60s and 30s BEFORE readAt ($11.71 total) and caused UsedFraction=0.05855 ($11.71).
	steps := []ParsedModelStep{
		{
			SessionID:  "sess-open",
			StepIdx:    1,
			TsSec:      readAt.Add(-60 * time.Second).Unix(),
			ElapsedMs:  15000,
			CostUsd:    6.00,
			QuotaGroup: "gemini",
			ModelID:    "gemini-4-carbon",
		},
		{
			SessionID:  "sess-open",
			StepIdx:    2,
			TsSec:      readAt.Add(-30 * time.Second).Unix(),
			ElapsedMs:  12000,
			CostUsd:    5.71,
			QuotaGroup: "gemini",
			ModelID:    "gemini-4-carbon",
		},
	}

	snap := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: readAt.Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini models",
			Buckets: []QuotaBucket{
				{
					Window:            "5h",
					UsedFraction:      0.05855,
					RemainingFraction: 1.0 - 0.05855,
					ResetTime:         reset5h.Format(time.RFC3339),
				},
				{
					Window:            "weekly",
					UsedFraction:      0.01464,
					RemainingFraction: 1.0 - 0.01464,
					ResetTime:         resetWeekly.Format(time.RFC3339),
				},
			},
		}},
	}

	view, _ := buildQuotaView(snap, steps, now)
	if view.Deduction.LocalSteps5h != 2 {
		t.Fatalf("opening steps before readAt must be retained despite +90s reset rounding jitter, got LocalSteps5h=%d", view.Deduction.LocalSteps5h)
	}
	assertNear(t, "LocalTotal5hUsd", view.Deduction.LocalTotal5hUsd, 11.71, 0.02)

	attachQuotaBurnAnomalies(&view, "ultra20x-acc", "1.5.21", now)
	if view.Deduction.BurnAnomaly5h != nil {
		t.Fatalf("properly attributed opening steps ($11.71 vs $11.71) must NOT trigger unattributed_burn, got %+v", view.Deduction.BurnAnomaly5h)
	}

	// Verify idle window (UsedFraction=0) with +90s rounding jitter still excludes prior steps!
	idleSnap := snap
	idleSnap.Groups = []QuotaGroup{{
		Name: "Gemini models",
		Buckets: []QuotaBucket{
			{
				Window:            "5h",
				UsedFraction:      0.0,
				RemainingFraction: 1.0,
				ResetTime:         reset5h.Format(time.RFC3339),
			},
			{
				Window:            "weekly",
				UsedFraction:      0.0,
				RemainingFraction: 1.0,
				ResetTime:         readAt.Add(7*24*time.Hour + 90*time.Second).Format(time.RFC3339),
			},
		},
	}}
	idleView, idleWins := buildQuotaView(idleSnap, steps, now)
	if !idleWins["window5h"].Idle || idleView.Deduction.LocalSteps5h != 0 {
		t.Fatalf("idle window with +90s reset rounding must remain idle with 0 steps, got idle=%v steps=%d", idleWins["window5h"].Idle, idleView.Deduction.LocalSteps5h)
	}
}

func TestV247_QuotaDiag_RoundingJitterPersistsAcrossRefreshesAndBlocksBackToBackLeak(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	resetAgyMonitorCacheForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	// Part 1: Opening steps ($11.71 at 10:01:15 & 10:01:42) + monitor event (10:01:20) when upstream
	// rounds reset5h up to 15:03:30 (start5hSec = 10:03:30 > readAt1 = 10:02:00).
	// On Poll 2 at readAt2 = 10:05:00 (readUnix >= start5hSec), clamp MUST persist for the whole window!
	readAt1 := time.Date(2026, 12, 3, 10, 2, 0, 0, time.UTC)
	readAt2 := time.Date(2026, 12, 3, 10, 5, 0, 0, time.UTC)
	reset5h := time.Date(2026, 12, 3, 15, 3, 30, 0, time.UTC)
	resetWeekly := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	steps := []ParsedModelStep{
		{
			SessionID:  "sess-open-persist",
			StepIdx:    1,
			TsSec:      time.Date(2026, 12, 3, 10, 1, 0, 0, time.UTC).Unix(),
			ElapsedMs:  15000, // ends 10:01:15
			CostUsd:    6.00,
			QuotaGroup: "gemini",
			ModelID:    "gemini-4-carbon",
		},
		{
			SessionID:  "sess-open-persist",
			StepIdx:    2,
			TsSec:      time.Date(2026, 12, 3, 10, 1, 30, 0, time.UTC).Unix(),
			ElapsedMs:  12000, // ends 10:01:42
			CostUsd:    5.71,
			QuotaGroup: "gemini",
			ModelID:    "gemini-4-carbon",
		},
	}

	logDir := t.TempDir()
	logPath := filepath.Join(logDir, "acp-worker-20261203_100000-4242.log")
	logLine := strings.Join([]string{
		"I1203 10:01:20.000000 4242 llm_monitor.go:630] LLM Monitor severe_internal_risks_agy: Trajectory formatted, length: 320000",
		"I1203 10:01:20.100000 4242 llm_monitor.go:706] LLM Monitor severe_internal_risks_agy: Calling LLM (model: gemini-4-hydrogen-sonar)",
		"I1203 10:01:20.500000 4242 llm_monitor.go:725] LLM Monitor severe_internal_risks_agy: LLM response received, length: 640",
	}, "\n") + "\n"
	if err := os.WriteFile(logPath, []byte(logLine), 0644); err != nil {
		t.Fatalf("write monitor log: %v", err)
	}

	makeSnap := func(readAt time.Time) QuotaSnapshot {
		return QuotaSnapshot{
			Status:    "ok",
			UpdatedAt: readAt.Format(time.RFC3339),
			Groups: []QuotaGroup{{
				Name: "Gemini models",
				Buckets: []QuotaBucket{
					{Window: "5h", UsedFraction: 0.05855, RemainingFraction: 1 - 0.05855, ResetTime: reset5h.Format(time.RFC3339)},
					{Window: "weekly", UsedFraction: 0.01464, RemainingFraction: 1 - 0.01464, ResetTime: resetWeekly.Format(time.RFC3339)},
				},
			}},
		}
	}

	// Poll 1: readAt1 = 10:02:00 (< start5hSec = 10:03:30)
	v1, _ := buildQuotaView(makeSnap(readAt1), steps, readAt1.Add(10*time.Second))
	attachAgyMonitorQuotaDeduction(&v1, logDir, readAt1.Add(10*time.Second), time.UTC, true)
	attachQuotaBurnAnomalies(&v1, "ultra20x-acc", "1.5.21", readAt1.Add(10*time.Second))
	if v1.Deduction.LocalSteps5h != 2 || v1.Deduction.MonitorCalls5h != 1 {
		t.Fatalf("poll 1: expected 2 local steps and 1 monitor call, got local=%d monitor=%d", v1.Deduction.LocalSteps5h, v1.Deduction.MonitorCalls5h)
	}
	if v1.Deduction.BurnAnomaly5h != nil {
		t.Fatalf("poll 1: unexpected 5h anomaly: %+v", v1.Deduction.BurnAnomaly5h)
	}

	// Poll 2: readAt2 = 10:05:00 (>= start5hSec = 10:03:30) — opening steps & monitor call MUST NOT drop out!
	v2, _ := buildQuotaView(makeSnap(readAt2), steps, readAt2.Add(5*time.Second))
	attachAgyMonitorQuotaDeduction(&v2, logDir, readAt2.Add(5*time.Second), time.UTC, true)
	attachQuotaBurnAnomalies(&v2, "ultra20x-acc", "1.5.21", readAt2.Add(5*time.Second))
	if v2.Deduction.LocalSteps5h != 2 || v2.Deduction.MonitorCalls5h != 1 {
		t.Fatalf("poll 2 (readUnix >= startSec): opening steps/monitor call dropped! got local=%d monitor=%d", v2.Deduction.LocalSteps5h, v2.Deduction.MonitorCalls5h)
	}
	assertNear(t, "poll 2 LocalTotal5hUsd", v2.Deduction.LocalTotal5hUsd, 11.71, 0.02)
	if v2.Deduction.BurnAnomaly5h != nil {
		t.Fatalf("poll 2: must NOT fire false unattributed_burn once readUnix >= startSec, got %+v", v2.Deduction.BurnAnomaly5h)
	}

	// Part 2: First /usage refresh after window opening happens AFTER startSec (e.g., 3m cache TTL at 10:05:10)
	// following an idle read at 10:00:00 -> opening steps at 10:01:15 & 10:01:42 retained, old step at 09:59:50 excluded!
	resetQuotaDeltaTrackerForTest()
	idleAt := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	idleSnap := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: idleAt.Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini models",
			Buckets: []QuotaBucket{
				{Window: "5h", UsedFraction: 0.0, RemainingFraction: 1.0, ResetTime: idleAt.Add(5 * time.Hour).Format(time.RFC3339)},
				{Window: "weekly", UsedFraction: 0.25, RemainingFraction: 0.75, ResetTime: resetWeekly.Format(time.RFC3339)},
			},
		}},
	}
	oldStep := ParsedModelStep{
		SessionID:  "sess-prev",
		StepIdx:    1,
		TsSec:      time.Date(2026, 12, 3, 9, 59, 40, 0, time.UTC).Unix(),
		ElapsedMs:  10000, // ends 09:59:50 (< 10:00:00)
		CostUsd:    15.00,
		QuotaGroup: "gemini",
		ModelID:    "gemini-4-carbon",
	}
	allWithOld := append([]ParsedModelStep{oldStep}, steps...)
	_, _ = buildQuotaView(idleSnap, allWithOld, idleAt.Add(5*time.Second))

	lateRefresh := time.Date(2026, 12, 3, 10, 5, 10, 0, time.UTC)
	vLate, _ := buildQuotaView(makeSnap(lateRefresh), allWithOld, lateRefresh.Add(5*time.Second))
	if vLate.Deduction.LocalSteps5h != 2 {
		t.Fatalf("late first refresh after idle: expected 2 opening steps (excluding 09:59:50 old step), got %d (total=$%.2f)", vLate.Deduction.LocalSteps5h, vLate.Deduction.LocalTotal5hUsd)
	}
	assertNear(t, "late refresh LocalTotal5hUsd", vLate.Deduction.LocalTotal5hUsd, 11.71, 0.02)

	// Part 3: Back-to-back 5h rollover without an idle poll in between:
	// Busy Window 1 spent $25.00 between 09:55:30 and 09:59:50 and reset at 10:00:00.
	// Window 2 opens with $2.00 at 10:00:15, read at 10:00:30 with reset5h rounded up to 15:01:00 (startSec=10:01:00 > readUnix).
	// None of the $25.00 ended-window steps may leak into Window 2!
	resetQuotaDeltaTrackerForTest()
	prevReset := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	prevRead := time.Date(2026, 12, 3, 9, 59, 55, 0, time.UTC)
	win1Snap := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: prevRead.Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini models",
			Buckets: []QuotaBucket{
				{Window: "5h", UsedFraction: 0.125, RemainingFraction: 0.875, ResetTime: prevReset.Format(time.RFC3339)},
				{Window: "weekly", UsedFraction: 0.25, RemainingFraction: 0.75, ResetTime: resetWeekly.Format(time.RFC3339)},
			},
		}},
	}
	rolloverSteps := []ParsedModelStep{
		{SessionID: "w1", StepIdx: 1, TsSec: time.Date(2026, 12, 3, 9, 55, 30, 0, time.UTC).Unix(), ElapsedMs: 5000, CostUsd: 12.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},
		{SessionID: "w1", StepIdx: 2, TsSec: time.Date(2026, 12, 3, 9, 59, 45, 0, time.UTC).Unix(), ElapsedMs: 5000, CostUsd: 13.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"}, // ends 09:59:50
		{SessionID: "w2", StepIdx: 1, TsSec: time.Date(2026, 12, 3, 10, 0, 10, 0, time.UTC).Unix(), ElapsedMs: 5000, CostUsd: 2.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},  // ends 10:00:15
	}
	vWin1, _ := buildQuotaView(win1Snap, rolloverSteps[:2], prevRead)
	assertNear(t, "Window 1 LocalTotal5hUsd", vWin1.Deduction.LocalTotal5hUsd, 25.00, 0.02)

	win2Read := time.Date(2026, 12, 3, 10, 0, 30, 0, time.UTC)
	win2Reset := time.Date(2026, 12, 3, 15, 1, 0, 0, time.UTC) // start5hSec = 10:01:00 > readUnix = 10:00:30
	win2Snap := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: win2Read.Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini models",
			Buckets: []QuotaBucket{
				{Window: "5h", UsedFraction: 0.01, RemainingFraction: 0.99, ResetTime: win2Reset.Format(time.RFC3339)},
				{Window: "weekly", UsedFraction: 0.2525, RemainingFraction: 0.7475, ResetTime: resetWeekly.Format(time.RFC3339)},
			},
		}},
	}
	vWin2, _ := buildQuotaView(win2Snap, rolloverSteps, win2Read.Add(5*time.Second))
	if vWin2.Deduction.LocalSteps5h != 1 {
		t.Fatalf("back-to-back rollover leaked ended-window steps! expected 1 step ($2.00), got %d ($%.2f)", vWin2.Deduction.LocalSteps5h, vWin2.Deduction.LocalTotal5hUsd)
	}
	assertNear(t, "Window 2 LocalTotal5hUsd", vWin2.Deduction.LocalTotal5hUsd, 2.00, 0.02)
}

func TestV247_QuotaDiag_IdleToActiveAndBackgroundRefreshTimestampAlignment(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	// Part 1: Idle->active baseline poisoning guard.
	// At 10:00:00 b5h is idle (UsedFraction=0, ResetTime=15:00:00), weekly=0.25 ($200 prior spend).
	// User spends $12.00 at 10:00:30..10:01:30; dashboard polls cached 10:00:00 quota at 10:01:35.
	// Then user spends $2.50 at 10:01:50; /usage refreshes at 10:03:10 with ResetTime=15:00:30
	// on a healthy $200/$800 account with +1% active-session hold (used5h=0.0825, usedWeekly=0.278125).
	tIdle := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	resetWeekly := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	priorWkStep := ParsedModelStep{
		SessionID:  "prior-wk",
		StepIdx:    1,
		TsSec:      tIdle.Add(-24 * time.Hour).Unix(),
		ElapsedMs:  5000,
		CostUsd:    200.00,
		QuotaGroup: "gemini",
		ModelID:    "gemini-4-carbon",
	}
	stepsAt100135 := []ParsedModelStep{
		priorWkStep,
		{SessionID: "s1", StepIdx: 1, TsSec: tIdle.Add(30 * time.Second).Unix(), ElapsedMs: 10000, CostUsd: 4.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},
		{SessionID: "s1", StepIdx: 2, TsSec: tIdle.Add(55 * time.Second).Unix(), ElapsedMs: 10000, CostUsd: 4.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},
		{SessionID: "s1", StepIdx: 3, TsSec: tIdle.Add(80 * time.Second).Unix(), ElapsedMs: 10000, CostUsd: 4.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},
	}
	cachedIdleSnap := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: tIdle.Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini models",
			Buckets: []QuotaBucket{
				{Window: "5h", UsedFraction: 0.0, RemainingFraction: 1.0, ResetTime: tIdle.Add(5 * time.Hour).Format(time.RFC3339)},
				{Window: "weekly", UsedFraction: 0.25, RemainingFraction: 0.75, ResetTime: resetWeekly.Format(time.RFC3339)},
			},
		}},
	}
	vIdleCached, _ := buildQuotaView(cachedIdleSnap, stepsAt100135, tIdle.Add(95*time.Second))
	if vIdleCached.Deduction.LocalSteps5h != 3 {
		t.Fatalf("expected 3 live post-idle steps for UI display, got %d", vIdleCached.Deduction.LocalSteps5h)
	}
	attachQuotaBurnAnomalies(&vIdleCached, "idle-active-acc", "1.5.21", tIdle.Add(95*time.Second))
	if vIdleCached.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("cached idle 5h snapshot must not fire weekly anomaly, got %+v", vIdleCached.Deduction.BurnAnomalyWeekly)
	}

	// Next /usage refresh at 10:03:10 after +$2.50 more spend (total $14.50) + 1% hold on healthy $200/$800 account.
	stepsAt100310 := append(stepsAt100135, ParsedModelStep{
		SessionID:  "s1",
		StepIdx:    4,
		TsSec:      tIdle.Add(110 * time.Second).Unix(),
		ElapsedMs:  5000,
		CostUsd:    2.50,
		QuotaGroup: "gemini",
		ModelID:    "gemini-4-carbon",
	})
	tRefreshed := tIdle.Add(3*time.Minute + 10*time.Second)
	refreshedSnap := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: tRefreshed.Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini models",
			Buckets: []QuotaBucket{
				{Window: "5h", UsedFraction: 0.0825, RemainingFraction: 1 - 0.0825, ResetTime: tIdle.Add(5*time.Hour + 30*time.Second).Format(time.RFC3339)},
				{Window: "weekly", UsedFraction: 0.278125, RemainingFraction: 1 - 0.278125, ResetTime: resetWeekly.Format(time.RFC3339)},
			},
		}},
	}
	vRefreshed, _ := buildQuotaView(refreshedSnap, stepsAt100310, tRefreshed.Add(5*time.Second))
	attachQuotaBurnAnomalies(&vRefreshed, "idle-active-acc", "1.5.21", tRefreshed.Add(5*time.Second))
	if vRefreshed.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("healthy idle->active transition MUST NOT poison baseline and fire false weekly_cap_shrink, got %+v", vRefreshed.Deduction.BurnAnomalyWeekly)
	}

	// Part 2: Background /api/internal/quota-lite refresh at t1=10:03:00 followed by $12 more spend before
	// dashboard opens at t2=10:05:50 must NOT mask a real $800 -> $400 weekly cap shrink!
	resetQuotaDeltaTrackerForTest()
	t0 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	r5h := t0.Add(4 * time.Hour)
	rWk := t0.Add(4 * 24 * time.Hour)
	baseSteps := []ParsedModelStep{
		{SessionID: "wk-hist", StepIdx: 1, TsSec: t0.Add(-24 * time.Hour).Unix(), ElapsedMs: 1000, CostUsd: 140.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},
		{SessionID: "5h-base", StepIdx: 1, TsSec: t0.Add(-20 * time.Minute).Unix(), ElapsedMs: 1000, CostUsd: 20.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},
	}
	snapBase := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: t0.Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini models",
			Buckets: []QuotaBucket{
				{Window: "5h", UsedFraction: 0.10, RemainingFraction: 0.90, ResetTime: r5h.Format(time.RFC3339)},
				{Window: "weekly", UsedFraction: 0.20, RemainingFraction: 0.80, ResetTime: rWk.Format(time.RFC3339)},
			},
		}},
	}
	vBase, _ := buildQuotaView(snapBase, baseSteps, t0)
	attachQuotaBurnAnomalies(&vBase, "bg-refresh-acc", "1.5.21", t0)

	// $10 spent BEFORE background refresh t1=10:03:00 under shrunk $400 weekly cap (du5h=0.05, duWk=0.025),
	// followed by $12 spent AFTER t1=10:03:00 before dashboard opens at t2=10:05:50.
	t1 := t0.Add(3 * time.Minute)
	t2 := t0.Add(5*time.Minute + 50*time.Second)
	stepsAtT2 := append(append([]ParsedModelStep(nil), baseSteps...),
		ParsedModelStep{SessionID: "pre-bg", StepIdx: 1, TsSec: t0.Add(1 * time.Minute).Unix(), ElapsedMs: 5000, CostUsd: 10.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},
		ParsedModelStep{SessionID: "post-bg", StepIdx: 1, TsSec: t1.Add(40 * time.Second).Unix(), ElapsedMs: 5000, CostUsd: 12.00, QuotaGroup: "gemini", ModelID: "gemini-4-carbon"},
	)
	snapBg := QuotaSnapshot{
		Status:    "ok",
		UpdatedAt: t1.Format(time.RFC3339),
		Groups: []QuotaGroup{{
			Name: "Gemini models",
			Buckets: []QuotaBucket{
				{Window: "5h", UsedFraction: 0.15, RemainingFraction: 0.85, ResetTime: r5h.Format(time.RFC3339)},
				{Window: "weekly", UsedFraction: 0.225, RemainingFraction: 0.775, ResetTime: rWk.Format(time.RFC3339)},
			},
		}},
	}
	vBg, _ := buildQuotaView(snapBg, stepsAtT2, t2)
	// Live UI total must still reflect all $42.00 spent up to now!
	assertNear(t, "live LocalTotal5hUsd", vBg.Deduction.LocalTotal5hUsd, 42.00, 0.02)
	attachQuotaBurnAnomalies(&vBg, "bg-refresh-acc", "1.5.21", t2)
	if vBg.Deduction.DeltaImpliedCapWeeklyUsd == nil {
		t.Fatal("expected DeltaImpliedCapWeeklyUsd populated on real shrink after background refresh")
	}
	assertNear(t, "quota-aligned DeltaImpliedCapWeeklyUsd", *vBg.Deduction.DeltaImpliedCapWeeklyUsd, 400.0, 1.0)
	if vBg.Deduction.BurnAnomalyWeekly == nil || vBg.Deduction.BurnAnomalyWeekly.Kind != "weekly_cap_shrink" {
		t.Fatalf("post-UpdatedAt spend MUST NOT mask real $800->$400 weekly_cap_shrink, got %+v", vBg.Deduction.BurnAnomalyWeekly)
	}
}

func TestV247_QuotaDiag_SymmetricHoldDiscountMidWeekAndFreshWeek(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	reset5h := t0.Add(4 * time.Hour)
	resetWeeklyMid := t0.Add(3 * 24 * time.Hour)

	// Part 1: Mid-week healthy $200/$800 account with +1.0% symmetric hold across the entire $6-$16 delta band.
	for _, spend := range []float64{6.48, 8.00, 10.00, 12.00, 15.50} {
		resetQuotaDeltaTrackerForTest()
		accID := fmt.Sprintf("hold-mid-%.2f", spend)
		qBase := makeDiagQuotaSnapshot(t0, 200, 800, 0.0200, 0.3100, reset5h, resetWeeklyMid, 4.00, 0.0, 248.00, 0.0)
		attachQuotaBurnAnomalies(&qBase, accID, "1.5.21", t0)

		t1 := t0.Add(6 * time.Minute)
		du5h := spend/200.0 + 0.01
		duWk := spend/800.0 + 0.01
		qHold := makeDiagQuotaSnapshot(t1, 200, 800, 0.0200+du5h, 0.3100+duWk, reset5h, resetWeeklyMid, 4.00+spend, 0.0, 248.00+spend, 0.0)
		attachQuotaBurnAnomalies(&qHold, accID, "1.5.21", t1)
		if qHold.Deduction.BurnAnomalyWeekly != nil {
			t.Fatalf("mid-week normal $%.2f spend + 1%% symmetric hold must NOT fire weekly_cap_shrink, got %+v", spend, qHold.Deduction.BurnAnomalyWeekly)
		}
	}

	// Part 2: Fresh-week (sameWindowStart) healthy $200/$800 account with +1.0% symmetric hold across $4-$15.50.
	reset5hFresh := t0.Add(4*time.Hour + 30*time.Minute)
	resetWeeklyFresh := t0.Add(7*24*time.Hour - 30*time.Minute)
	for _, spend := range []float64{4.00, 8.00, 12.00, 15.50} {
		resetQuotaDeltaTrackerForTest()
		u5h := spend/200.0 + 0.01
		uWk := spend/800.0 + 0.01
		qFresh := makeDiagQuotaSnapshot(t0, 200, 800, u5h, uWk, reset5hFresh, resetWeeklyFresh, spend, 0.0, spend, 0.0)
		attachQuotaBurnAnomalies(&qFresh, fmt.Sprintf("hold-fresh-%.2f", spend), "1.5.21", t0)
		if qFresh.Deduction.BurnAnomalyWeekly != nil {
			t.Fatalf("fresh-week normal $%.2f spend + 1%% symmetric hold must NOT fire weekly_cap_shrink, got %+v", spend, qFresh.Deduction.BurnAnomalyWeekly)
		}
	}

	// Part 3: Real $800 -> $400 mid-week shrink WITH +1.0% symmetric hold simultaneously MUST still fire!
	resetQuotaDeltaTrackerForTest()
	qBaseReal := makeDiagQuotaSnapshot(t0, 200, 800, 0.0200, 0.3100, reset5h, resetWeeklyMid, 4.00, 0.0, 248.00, 0.0)
	attachQuotaBurnAnomalies(&qBaseReal, "real-shrink-with-hold", "1.5.21", t0)
	t1 := t0.Add(6 * time.Minute)
	// $10 spend at $200 5h / $400 weekly + 1% hold -> du5h=0.06, duWk=0.035 -> discounted adjDu5h=0.05, adjDuWk=0.025 (2.0x, $400).
	qShrinkHold := makeDiagQuotaSnapshot(t1, 200, 800, 0.0200+0.06, 0.3100+0.035, reset5h, resetWeeklyMid, 14.00, 0.0, 258.00, 0.0)
	attachQuotaBurnAnomalies(&qShrinkHold, "real-shrink-with-hold", "1.5.21", t1)
	if qShrinkHold.Deduction.BurnAnomalyWeekly == nil || qShrinkHold.Deduction.BurnAnomalyWeekly.Kind != "weekly_cap_shrink" {
		t.Fatalf("real $800->$400 shrink with +1%% hold must still fire weekly_cap_shrink, got %+v", qShrinkHold.Deduction.BurnAnomalyWeekly)
	}
}
