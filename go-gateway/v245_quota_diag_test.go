package main

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

func makeDiagQuotaSnapshot(
	now time.Time,
	cap5h, capWeekly float64,
	usedFrac5h, usedFracWeekly float64,
	reset5h, resetWeekly time.Time,
	local5h, monitor5h, localWeekly, monitorWeekly float64,
) QuotaSnapshot {
	fPtr := func(v float64) *float64 { return &v }
	used5hUsd := roundTo(cap5h*usedFrac5h, 2)
	usedWkUsd := roundTo(capWeekly*usedFracWeekly, 2)
	return QuotaSnapshot{
		Status:     "ok",
		UpdatedAt:  now.UTC().Format(time.RFC3339),
		GeminiPool: &PoolQuotaState{State: QuotaStateKnown, UpdatedAt: now.UTC().Format(time.RFC3339)},
		Groups: []QuotaGroup{{
			Name: "Gemini Models",
			Buckets: []QuotaBucket{
				{
					Window:            "5h",
					UsedFraction:      usedFrac5h,
					RemainingFraction: 1.0 - usedFrac5h,
					ResetTime:         reset5h.UTC().Format(time.RFC3339),
				},
				{
					Window:            "weekly",
					UsedFraction:      usedFracWeekly,
					RemainingFraction: 1.0 - usedFracWeekly,
					ResetTime:         resetWeekly.UTC().Format(time.RFC3339),
				},
			},
		}},
		Deduction: &QuotaDeduction{
			Cap5hUsd:            cap5h,
			CapWeeklyUsd:        capWeekly,
			PoolUsed5hUsd:       fPtr(used5hUsd),
			PoolRem5hUsd:        fPtr(roundTo(cap5h-used5hUsd, 2)),
			LocalTotal5hUsd:     local5h,
			MonitorEst5hUsd:     monitor5h,
			LocalSteps5h:        12,
			PoolUsedWeeklyUsd:   fPtr(usedWkUsd),
			PoolRemWeeklyUsd:    fPtr(roundTo(capWeekly-usedWkUsd, 2)),
			LocalTotalWeeklyUsd: localWeekly,
			MonitorEstWeeklyUsd: monitorWeekly,
			LocalStepsWeekly:    12,
		},
	}
}

func assertNear(t *testing.T, label string, got, want, tol float64) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Fatalf("%s: got %.4f, want %.4f (±%.4f)", label, got, want, tol)
	}
}

func TestV245_QuotaDiag_ProdAcc4WeeklyCapShrinkSameStart(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	// Same window start (started 2h ago): reset5h = t0+3h, resetWeekly = t0+7d-2h.
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(7*24*time.Hour - 2*time.Hour)

	// Representative Ultra 20x acc4: 11.49% 5h / 4.10% weekly, $20.95 expected ($20.45 local + $0.50 monitor).
	q := makeDiagQuotaSnapshot(t0, 200, 800, 0.1149, 0.0410, reset5h, resetWeekly, 20.45, 0.50, 20.45, 0.50)
	attachQuotaBurnAnomalies(&q, "acc4", "1.5.20", t0)

	d := q.Deduction
	if d.ExpectedWindowRatio != 4.0 {
		t.Fatalf("expected ExpectedWindowRatio=4.0, got %.2f", d.ExpectedWindowRatio)
	}
	if d.ImpliedCap5hUsd == nil {
		t.Fatal("expected ImpliedCap5hUsd to be populated")
	}
	assertNear(t, "ImpliedCap5hUsd", *d.ImpliedCap5hUsd, 182.3, 0.5)
	if d.ImpliedCapWeeklyUsd == nil {
		t.Fatal("expected ImpliedCapWeeklyUsd to be populated")
	}
	assertNear(t, "ImpliedCapWeeklyUsd", *d.ImpliedCapWeeklyUsd, 511.0, 1.0)
	if d.WindowRatio5hToWeekly == nil {
		t.Fatal("expected WindowRatio5hToWeekly to be populated")
	}
	assertNear(t, "WindowRatio5hToWeekly", *d.WindowRatio5hToWeekly, 2.80, 0.02)

	if d.BurnAnomaly5h != nil {
		t.Fatalf("expected BurnAnomaly5h=nil when 5h is normal, got %+v", d.BurnAnomaly5h)
	}
	aw := d.BurnAnomalyWeekly
	if aw == nil {
		t.Fatal("expected BurnAnomalyWeekly to detect weekly_cap_shrink")
	}
	if aw.Kind != "weekly_cap_shrink" {
		t.Fatalf("expected Kind=weekly_cap_shrink, got %q", aw.Kind)
	}
	if aw.Severity != "warn" {
		t.Fatalf("expected Severity=warn for ~$511 implied weekly cap & 2.80x ratio, got %q", aw.Severity)
	}
	assertNear(t, "aw.ImpliedCapUsd", aw.ImpliedCapUsd, 511.0, 1.0)
	if aw.NominalCapUsd != 800 {
		t.Fatalf("expected NominalCapUsd=800, got %.1f", aw.NominalCapUsd)
	}
	assertNear(t, "aw.WindowRatio", aw.WindowRatio, 2.80, 0.02)
	if aw.ExpectedRatio != 4.0 {
		t.Fatalf("expected ExpectedRatio=4.0, got %.2f", aw.ExpectedRatio)
	}
	if !strings.Contains(aw.Detail, "疑似上游缩减周限") || !strings.Contains(aw.Detail, "$511") {
		t.Fatalf("unexpected Detail: %q", aw.Detail)
	}

	collected := collectQuotaBurnAnomalies("acc4", "Acc 4", q)
	if len(collected) != 1 {
		t.Fatalf("expected 1 collected anomaly, got %d", len(collected))
	}
	if collected[0]["kind"] != "weekly_cap_shrink" || collected[0]["nominalCapUsd"] != 800.0 || collected[0]["expectedRatio"] != 4.0 {
		t.Fatalf("unexpected collected anomaly payload: %+v", collected[0])
	}
	if _, ok := collected[0]["impliedCapUsd"]; !ok {
		t.Fatalf("expected impliedCapUsd in collected payload: %+v", collected[0])
	}
	if _, ok := collected[0]["windowRatio"]; !ok {
		t.Fatalf("expected windowRatio in collected payload: %+v", collected[0])
	}
}

func TestV245_QuotaDiag_Ultra20xDeltaWeeklyShrinkMidWeek(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	// Weekly window started 3 days earlier (Day 4 of 7d window, NOT sameWindowStart).
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(4 * 24 * time.Hour)

	// Reading 1 (baseline): 9.29% 5h / 3.62% weekly; prior days had normal ~$800 cap so cumulative weekly spend looks normal (~$28.00).
	q1 := makeDiagQuotaSnapshot(t0, 200, 800, 0.0929, 0.0362, reset5h, resetWeekly, 18.58, 0.0, 28.00, 0.0)
	attachQuotaBurnAnomalies(&q1, "ultra20x-acc", "1.5.20", t0)
	if q1.Deduction.DeltaRatio5hToWeekly != nil {
		t.Fatalf("expected nil delta on initial baseline reading, got %v", *q1.Deduction.DeltaRatio5hToWeekly)
	}
	if q1.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("expected no anomaly yet on baseline reading before delta arrives, got %+v", q1.Deduction.BurnAnomalyWeekly)
	}

	// Reading 2 (+11 min): mid-week shrink delta above the v2.4.7 active-session hold noise floor
	// (Δ5h=4.50%, Δ7d=2.24%, Δexpected=$9.95 -> deltaRatio=2.01x, deltaCap5h~$221, deltaCapWeekly~$444).
	t1 := t0.Add(11 * time.Minute)
	q2 := makeDiagQuotaSnapshot(
		t1, 200, 800,
		0.0929+0.0450, 0.0362+0.0224,
		reset5h, resetWeekly,
		18.58+9.95, 0.0,
		28.00+9.95, 0.0,
	)
	attachQuotaBurnAnomalies(&q2, "ultra20x-acc", "1.5.20", t1)

	d := q2.Deduction
	if d.DeltaRatio5hToWeekly == nil {
		t.Fatal("expected DeltaRatio5hToWeekly to be populated")
	}
	assertNear(t, "DeltaRatio5hToWeekly", *d.DeltaRatio5hToWeekly, 2.01, 0.02)
	if d.DeltaImpliedCap5hUsd == nil {
		t.Fatal("expected DeltaImpliedCap5hUsd to be populated")
	}
	assertNear(t, "DeltaImpliedCap5hUsd", *d.DeltaImpliedCap5hUsd, 221.1, 1.5)
	if d.DeltaImpliedCapWeeklyUsd == nil {
		t.Fatal("expected DeltaImpliedCapWeeklyUsd to be populated")
	}
	assertNear(t, "DeltaImpliedCapWeeklyUsd", *d.DeltaImpliedCapWeeklyUsd, 444.2, 1.5)

	aw := d.BurnAnomalyWeekly
	if aw == nil {
		t.Fatal("expected BurnAnomalyWeekly to detect weekly_cap_shrink via delta ratio on Day 4")
	}
	if aw.Kind != "weekly_cap_shrink" {
		t.Fatalf("expected Kind=weekly_cap_shrink, got %q", aw.Kind)
	}
	// DeltaRatio 2.01 < 4.0*0.55 (2.20) -> critical!
	if aw.Severity != "critical" {
		t.Fatalf("expected Severity=critical for deltaRatio=2.01 (<2.20), got %q", aw.Severity)
	}
	assertNear(t, "aw.ImpliedCapUsd", aw.ImpliedCapUsd, 444.2, 1.5)
	assertNear(t, "aw.DeltaWindowRatio", aw.DeltaWindowRatio, 2.01, 0.02)
	if !strings.Contains(aw.Detail, "疑似上游缩减周限") || !strings.Contains(aw.Detail, "2.01x") {
		t.Fatalf("unexpected Detail: %q", aw.Detail)
	}

	collected := collectQuotaBurnAnomalies("ultra20x-acc", "Ultra 20x", q2)
	if len(collected) != 1 || collected[0]["deltaWindowRatio"] == nil {
		t.Fatalf("expected deltaWindowRatio in collected payload, got %+v", collected)
	}

	// Reading 3 (+12 min, unchanged quota poll): delta alert must stay stable without flickering to nil.
	t2 := t0.Add(12 * time.Minute)
	q3 := makeDiagQuotaSnapshot(
		t2, 200, 800,
		0.0929+0.0450, 0.0362+0.0224,
		reset5h, resetWeekly,
		18.58+9.95, 0.0,
		28.00+9.95, 0.0,
	)
	attachQuotaBurnAnomalies(&q3, "ultra20x-acc", "1.5.20", t2)
	if q3.Deduction.DeltaRatio5hToWeekly == nil || q3.Deduction.BurnAnomalyWeekly == nil || q3.Deduction.BurnAnomalyWeekly.Kind != "weekly_cap_shrink" {
		t.Fatalf("expected stable delta detection on repeated poll, got delta=%v aw=%+v", q3.Deduction.DeltaRatio5hToWeekly, q3.Deduction.BurnAnomalyWeekly)
	}

	// Reading 4 (5h window rolled over -> new reset5h): baseline must reset cleanly.
	t3 := t0.Add(4 * time.Hour)
	q4 := makeDiagQuotaSnapshot(
		t3, 200, 800,
		0.02, 0.04,
		reset5h.Add(5*time.Hour), resetWeekly,
		4.0, 0.0,
		32.0, 0.0,
	)
	attachQuotaBurnAnomalies(&q4, "ultra20x-acc", "1.5.20", t3)
	if q4.Deduction.DeltaRatio5hToWeekly != nil {
		t.Fatalf("expected delta reset after 5h window rollover, got %v", *q4.Deduction.DeltaRatio5hToWeekly)
	}
}

func TestV245_QuotaDiag_HealthyUltraAndProAccounts(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(7*24*time.Hour - 2*time.Hour)

	// Normal healthy 4:1 Ultra account: 10% 5h / 2.5% weekly, $20 expected.
	qUltra := makeDiagQuotaSnapshot(t0, 200, 800, 0.10, 0.025, reset5h, resetWeekly, 19.2, 0.8, 19.2, 0.8)
	attachQuotaBurnAnomalies(&qUltra, "ultra_ok", "1.5.20", t0)

	d := qUltra.Deduction
	if d.BurnAnomaly5h != nil || d.BurnAnomalyWeekly != nil {
		t.Fatalf("expected 0 anomalies for healthy Ultra account, got 5h=%+v wk=%+v", d.BurnAnomaly5h, d.BurnAnomalyWeekly)
	}
	if d.ExpectedWindowRatio != 4.0 {
		t.Fatalf("expected ExpectedWindowRatio=4.0, got %.2f", d.ExpectedWindowRatio)
	}
	if d.ImpliedCap5hUsd == nil || d.ImpliedCapWeeklyUsd == nil || d.WindowRatio5hToWeekly == nil {
		t.Fatalf("expected implied caps and window ratio populated, got %+v", d)
	}
	assertNear(t, "ImpliedCap5hUsd", *d.ImpliedCap5hUsd, 200.0, 0.5)
	assertNear(t, "ImpliedCapWeeklyUsd", *d.ImpliedCapWeeklyUsd, 800.0, 0.5)
	assertNear(t, "WindowRatio5hToWeekly", *d.WindowRatio5hToWeekly, 4.0, 0.01)

	// Normal healthy 3.5:1 Pro account: 21% 5h / 6% weekly, $2.10 expected ($10/$35 caps).
	qPro := makeDiagQuotaSnapshot(t0, 10, 35, 0.21, 0.06, reset5h, resetWeekly, 2.10, 0.0, 2.10, 0.0)
	attachQuotaBurnAnomalies(&qPro, "pro_ok", "1.5.20", t0)
	if qPro.Deduction.ExpectedWindowRatio != 3.5 {
		t.Fatalf("expected Pro ExpectedWindowRatio=3.5, got %.2f", qPro.Deduction.ExpectedWindowRatio)
	}
	if qPro.Deduction.BurnAnomaly5h != nil || qPro.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("expected 0 anomalies for healthy Pro account, got 5h=%+v wk=%+v", qPro.Deduction.BurnAnomaly5h, qPro.Deduction.BurnAnomalyWeekly)
	}
}

func TestV245_QuotaDiag_Issue1890MultiplierAnomalyNotMisclassified(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(7*24*time.Hour - 2*time.Hour)

	// #1890 4x burn: 40% 5h ($80) / 10% weekly ($80), $20 expected -> critical multiplier_anomaly.
	q := makeDiagQuotaSnapshot(t0, 200, 800, 0.40, 0.10, reset5h, resetWeekly, 19.5, 0.5, 19.5, 0.5)
	attachQuotaBurnAnomalies(&q, "burn_4x", "1.5.20", t0)

	d := q.Deduction
	if d.BurnAnomaly5h == nil || d.BurnAnomaly5h.Kind != "multiplier_anomaly" || d.BurnAnomaly5h.Severity != "critical" {
		t.Fatalf("expected critical multiplier_anomaly on 5h, got %+v", d.BurnAnomaly5h)
	}
	if d.BurnAnomalyWeekly == nil || d.BurnAnomalyWeekly.Kind != "multiplier_anomaly" || d.BurnAnomalyWeekly.Severity != "critical" {
		t.Fatalf("expected critical multiplier_anomaly on weekly, got %+v", d.BurnAnomalyWeekly)
	}
	assertNear(t, "5h implied cap", d.BurnAnomaly5h.ImpliedCapUsd, 50.0, 0.5)
	assertNear(t, "weekly implied cap", d.BurnAnomalyWeekly.ImpliedCapUsd, 200.0, 0.5)
	assertNear(t, "window ratio", d.BurnAnomaly5h.WindowRatio, 4.0, 0.01)
}

func TestV245_QuotaDiag_UniformPriceShift16x(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(7*24*time.Hour - 2*time.Hour)

	// Uniform 1.6x price shift: 16% 5h ($32) / 4% weekly ($32), $20 expected.
	q := makeDiagQuotaSnapshot(t0, 200, 800, 0.16, 0.04, reset5h, resetWeekly, 20.0, 0.0, 20.0, 0.0)
	attachQuotaBurnAnomalies(&q, "price_shift", "1.5.20", t0)

	d := q.Deduction
	if d.BurnAnomalyWeekly != nil {
		t.Fatalf("expected BurnAnomalyWeekly=nil (not weekly_cap_shrink), got %+v", d.BurnAnomalyWeekly)
	}
	a5 := d.BurnAnomaly5h
	if a5 == nil {
		t.Fatal("expected cap_or_price_shift anomaly on 5h")
	}
	if a5.Kind != "cap_or_price_shift" || a5.Severity != "warn" {
		t.Fatalf("expected cap_or_price_shift (warn), got %+v", a5)
	}
	assertNear(t, "a5.Ratio", a5.Ratio, 1.60, 0.02)
	assertNear(t, "a5.ImpliedCapUsd", a5.ImpliedCapUsd, 125.0, 0.5)
	assertNear(t, "a5.WindowRatio", a5.WindowRatio, 4.0, 0.01)
	if !strings.Contains(a5.Detail, "5h 与 7d 扣额同步偏高") {
		t.Fatalf("unexpected cap_or_price_shift detail: %q", a5.Detail)
	}
}

func TestV245_QuotaDiag_SharedAccountIgnoreBurnAnomalySuppressesAll(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	burnAnomalyLogMu.Lock()
	burnAnomalyLogLast = map[string]time.Time{}
	burnAnomalyLogMu.Unlock()

	prev := runtimeIgnoreBurnAnomaly.Load()
	defer runtimeIgnoreBurnAnomaly.Store(prev)
	setRuntimeIgnoreBurnAnomaly(true)

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(7*24*time.Hour - 2*time.Hour)

	// Case 1: weekly_cap_shrink suppressed, implied caps still computed for display.
	qShrink := makeDiagQuotaSnapshot(t0, 200, 800, 0.1149, 0.0410, reset5h, resetWeekly, 20.95, 0.0, 20.95, 0.0)
	attachQuotaBurnAnomalies(&qShrink, "shared_acc", "1.5.20", t0)
	if qShrink.Deduction.BurnAnomaly5h != nil || qShrink.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("shared account must suppress weekly_cap_shrink, got 5h=%+v wk=%+v", qShrink.Deduction.BurnAnomaly5h, qShrink.Deduction.BurnAnomalyWeekly)
	}
	if qShrink.Deduction.ImpliedCapWeeklyUsd == nil {
		t.Fatal("expected non-alarming ImpliedCapWeeklyUsd display value even when ignoreBurnAnomaly=true")
	}

	// Case 2: cap_or_price_shift suppressed.
	qShift := makeDiagQuotaSnapshot(t0, 200, 800, 0.16, 0.04, reset5h, resetWeekly, 20.0, 0.0, 20.0, 0.0)
	attachQuotaBurnAnomalies(&qShift, "shared_acc", "1.5.20", t0)
	if qShift.Deduction.BurnAnomaly5h != nil || qShift.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("shared account must suppress cap_or_price_shift, got 5h=%+v wk=%+v", qShift.Deduction.BurnAnomaly5h, qShift.Deduction.BurnAnomalyWeekly)
	}

	// Case 3: multiplier_anomaly suppressed.
	qMult := makeDiagQuotaSnapshot(t0, 200, 800, 0.40, 0.10, reset5h, resetWeekly, 20.0, 0.0, 20.0, 0.0)
	attachQuotaBurnAnomalies(&qMult, "shared_acc", "1.5.20", t0)
	if qMult.Deduction.BurnAnomaly5h != nil || qMult.Deduction.BurnAnomalyWeekly != nil {
		t.Fatalf("shared account must suppress multiplier_anomaly, got 5h=%+v wk=%+v", qMult.Deduction.BurnAnomaly5h, qMult.Deduction.BurnAnomalyWeekly)
	}

	burnAnomalyLogMu.Lock()
	logCnt := len(burnAnomalyLogLast)
	burnAnomalyLogMu.Unlock()
	if logCnt != 0 {
		t.Fatalf("shared account must not emit QUOTA_BURN_ANOMALY logs, got %d entries", logCnt)
	}
}

func TestV245_QuotaDiag_CloneSnapshotAndBoundedDeltaMap(t *testing.T) {
	resetQuotaDeltaTrackerForTest()
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	reset5h := t0.Add(3 * time.Hour)
	resetWeekly := t0.Add(4 * 24 * time.Hour)

	// Populate 80 distinct accounts -> delta tracker map must remain bounded at <= 64.
	for i := 0; i < 80; i++ {
		q := makeDiagQuotaSnapshot(t0, 200, 800, 0.05, 0.02, reset5h, resetWeekly, 10.0, 0.0, 10.0, 0.0)
		attachQuotaBurnAnomalies(&q, fmt.Sprintf("acc_%03d", i), "1.5.20", t0.Add(time.Duration(i)*time.Second))
	}
	quotaDeltaMu.Lock()
	mapSize := len(quotaDeltaBaselines)
	quotaDeltaMu.Unlock()
	if mapSize > quotaDeltaMaxAccounts {
		t.Fatalf("expected delta baseline map bounded at <= %d, got %d", quotaDeltaMaxAccounts, mapSize)
	}

	// Verify cloneQuotaSnapshot deep-copies all new pointer fields.
	q1 := makeDiagQuotaSnapshot(t0, 200, 800, 0.0929, 0.0362, reset5h, resetWeekly, 18.58, 0.0, 28.00, 0.0)
	attachQuotaBurnAnomalies(&q1, "clone_acc", "1.5.20", t0)
	q2 := makeDiagQuotaSnapshot(t0.Add(11*time.Minute), 200, 800, 0.0929+0.0450, 0.0362+0.0224, reset5h, resetWeekly, 18.58+9.95, 0.0, 28.00+9.95, 0.0)
	attachQuotaBurnAnomalies(&q2, "clone_acc", "1.5.20", t0.Add(11*time.Minute))

	cloned := cloneQuotaSnapshot(q2)
	*cloned.Deduction.ImpliedCap5hUsd = 9999
	*cloned.Deduction.ImpliedCapWeeklyUsd = 9999
	*cloned.Deduction.WindowRatio5hToWeekly = 99
	*cloned.Deduction.DeltaRatio5hToWeekly = 99
	*cloned.Deduction.DeltaImpliedCap5hUsd = 9999
	*cloned.Deduction.DeltaImpliedCapWeeklyUsd = 9999

	if *q2.Deduction.ImpliedCap5hUsd == 9999 ||
		*q2.Deduction.ImpliedCapWeeklyUsd == 9999 ||
		*q2.Deduction.WindowRatio5hToWeekly == 99 ||
		*q2.Deduction.DeltaRatio5hToWeekly == 99 ||
		*q2.Deduction.DeltaImpliedCap5hUsd == 9999 ||
		*q2.Deduction.DeltaImpliedCapWeeklyUsd == 9999 {
		t.Fatal("cloneQuotaSnapshot did not deep-copy new QuotaDeduction pointer fields")
	}
}
