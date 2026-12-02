package main

import (
	"math"
	"path/filepath"
	"testing"
)

func TestV246CarbonDec1EraAwarePricing(t *testing.T) {
	cutover := CarbonStandardPricingEffectiveUnix
	if cutover != 1796140800 {
		t.Fatalf("CarbonStandardPricingEffectiveUnix = %d, want 1796140800 (2026-12-01T16:00:00Z)", cutover)
	}

	carbon := GetModel("gemini-4-carbon")
	orch := GetModel("gemini-pro-orchestrator")
	neon := GetModel("gemini-4-neon")
	hydro := GetModel("gemini-4-hydrogen")
	argon := GetModelOrRetired("gemini-4-argon")
	orchArgon := GetModel("gemini-pro-orchestrator-argon")

	// 1. Carbon & Pro Orchestrator double at exact cutover; pre-cutover stays $2/$0.10/$10.
	for _, m := range []*ModelInfo{carbon, orch} {
		pre := PriceUsageAt(m, cutover-1, 500000, 1000000, 100000, 0, 0)
		wantPre := (500000*2.0 + 1000000*0.10 + 100000*10.0) / 1e6 // $2.10
		if math.Abs(pre.CostUsd-wantPre) > 1e-6 {
			t.Fatalf("%s pre-cutover cost = %.6f, want %.6f", m.ID, pre.CostUsd, wantPre)
		}
		at := PriceUsageAt(m, cutover, 500000, 1000000, 100000, 0, 0)
		wantPost := (500000*4.0 + 1000000*0.20 + 100000*20.0) / 1e6 // $4.20
		if math.Abs(at.CostUsd-wantPost) > 1e-6 {
			t.Fatalf("%s at-cutover cost = %.6f, want %.6f", m.ID, at.CostUsd, wantPost)
		}
		cur := PriceUsage(m, 500000, 1000000, 100000, 0, 0)
		if math.Abs(cur.CostUsd-wantPost) > 1e-6 {
			t.Fatalf("%s current PriceUsage cost = %.6f, want %.6f", m.ID, cur.CostUsd, wantPost)
		}
		// Flat pricing across 1M context window (no >200k surcharge).
		longCtx := PriceUsageAt(m, cutover+100, 250000, 350000, 50000, 0, 0)
		wantLong := (250000*4.0 + 350000*0.20 + 50000*20.0) / 1e6
		if longCtx.TierMultiplier != 1.0 || math.Abs(longCtx.CostUsd-wantLong) > 1e-6 {
			t.Fatalf("%s long-ctx: mult=%v cost=%.6f, want 1.0 %.6f", m.ID, longCtx.TierMultiplier, longCtx.CostUsd, wantLong)
		}
	}

	// 2. Neon, Hydrogen, Argon, and Orchestrator-Argon stay unchanged across cutover.
	for _, tc := range []struct {
		m    *ModelInfo
		inM  float64
		crM  float64
		outM float64
	}{
		{neon, 1.0, 0.05, 5.0},
		{hydro, 0.50, 0.025, 2.50},
		{argon, 2.0, 0.10, 10.0},
		{orchArgon, 2.0, 0.10, 10.0},
	} {
		want := (100000*tc.inM + 200000*tc.crM + 50000*tc.outM) / 1e6
		for _, ts := range []int64{cutover - 1, cutover, cutover + 86400} {
			got := PriceUsageAt(tc.m, ts, 100000, 200000, 50000, 0, 0).CostUsd
			if math.Abs(got-want) > 1e-6 {
				t.Fatalf("%s ts=%d cost=%.6f, want %.6f", tc.m.ID, ts, got, want)
			}
		}
	}

	// 3. DefaultGeminiPricing reflects Carbon standard rate ($4/$0.20/$20) with unchanged $200/$800 pool caps.
	if DefaultGeminiPricing.BaseInputPerM != 4.0 || DefaultGeminiPricing.BaseCachedReadPerM != 0.20 || DefaultGeminiPricing.BaseOutputPerM != 20.0 ||
		DefaultGeminiPricing.Cap5hUsd != 200.0 || DefaultGeminiPricing.CapWeeklyUsd != 800.0 {
		t.Fatalf("unexpected DefaultGeminiPricing: %+v", DefaultGeminiPricing)
	}
	if ProGeminiPricing.BaseInputPerM != 1.0 || ProGeminiPricing.BaseCachedReadPerM != 0.05 || ProGeminiPricing.BaseOutputPerM != 5.0 {
		t.Fatalf("unexpected ProGeminiPricing: %+v", ProGeminiPricing)
	}

	// 4. Safety monitor cost estimation prices Carbon at $4/$20 and Argon at $2/$10.
	cMon := estimateAgyMonitorCallUsd("severe_internal_risks", "gemini-4-carbon", 40000, 400)
	aMon := estimateAgyMonitorCallUsd("severe_internal_risks", "gemini-4-argon", 40000, 400)
	if math.Abs(cMon-2.0*aMon) > 1e-9 || cMon <= 0 {
		t.Fatalf("expected Carbon monitor est (%.8f) == 2x Argon monitor est (%.8f)", cMon, aMon)
	}
}

func TestV246MixedEraSQLiteAllTimeRollupParity(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "v246_mixed_era.db")
	st := &StateStore{}
	st.Init(dbPath)
	t.Cleanup(st.Close)

	cutover := CarbonStandardPricingEffectiveUnix
	steps := []ParsedModelStep{
		{
			// Pre-cutover Carbon: $2/$0.10/$10 -> 1M*2 + 2M*0.10 + 0.1M*10 = $3.20; saved = 2M*(2-0.10) = $3.80
			SessionID: "sess-v246", StepIdx: 1, SourceCategory: "CLAUDE_GW", TsSec: cutover - 60,
			ModelEnum: 1427, ModelID: "gemini-4-carbon", ServedModel: "gemini-4-carbon",
			RawIn: 1000000, RawCr: 2000000, OutTok: 100000, IsDshBridge: true,
		},
		{
			// Post-cutover Carbon: $4/$0.20/$20 -> 1M*4 + 2M*0.20 + 0.1M*20 = $6.40; saved = 2M*(4-0.20) = $7.60
			SessionID: "sess-v246", StepIdx: 2, SourceCategory: "CLAUDE_GW", TsSec: cutover,
			ModelEnum: 1427, ModelID: "gemini-4-carbon", ServedModel: "gemini-4-carbon",
			RawIn: 1000000, RawCr: 2000000, OutTok: 100000, IsDshBridge: true,
		},
		{
			// Zero-timestamp Carbon (unknown era defaults to current $4/$0.20/$20): $1.00; saved = $0
			SessionID: "sess-v246", StepIdx: 3, SourceCategory: "CLAUDE_GW", TsSec: 0,
			ModelEnum: 1427, ModelID: "gemini-4-carbon", ServedModel: "gemini-4-carbon",
			RawIn: 250000, RawCr: 0, OutTok: 0, IsDshBridge: true,
		},
		{
			// Post-cutover Neon ($1/$0.05/$5): 1M*1 + 1M*0.05 + 0.1M*5 = $1.55; saved = $0.95
			SessionID: "sess-v246", StepIdx: 4, SourceCategory: "CLAUDE_GW", TsSec: cutover + 120,
			ModelEnum: 1532, ModelID: "gemini-4-neon", ServedModel: "gemini-4-neon",
			RawIn: 1000000, RawCr: 1000000, OutTok: 100000, IsDshBridge: true,
		},
		{
			// Dynamic-enum fallback sharing model_enum=0, model_id="unknown" with served_model="gemini-4-carbon" pre-cutover
			SessionID: "sess-v246", StepIdx: 5, SourceCategory: "CLAUDE_GW", TsSec: cutover - 120,
			ModelEnum: 0, ModelID: "unknown", ServedModel: "gemini-4-carbon",
			RawIn: 500000, RawCr: 0, OutTok: 0, IsDshBridge: true,
		},
		{
			// Dynamic-enum fallback sharing model_enum=0, model_id="unknown" with served_model="gemini-4-hydrogen" post-cutover
			SessionID: "sess-v246", StepIdx: 6, SourceCategory: "CLAUDE_GW", TsSec: cutover + 300,
			ModelEnum: 0, ModelID: "unknown", ServedModel: "gemini-4-hydrogen",
			RawIn: 1000000, RawCr: 0, OutTok: 0, IsDshBridge: true,
		},
	}
	if _, err := st.persistUsageBatch("sess-v246", cursorMeta{dbMtimeNs: 1, dbSize: 1, lastStepIdx: 6}, steps); err != nil {
		t.Fatalf("persistUsageBatch failed: %v", err)
	}

	allSteps, ok := st.QueryAllUsageSteps(nil)
	if !ok || len(allSteps) != len(steps) {
		t.Fatalf("QueryAllUsageSteps: ok=%v len=%d, want %d", ok, len(allSteps), len(steps))
	}
	var sumCost, sumSaved float64
	for _, s := range allSteps {
		sumCost += s.CostUsd
		sumSaved += s.SavedUsd
	}
	sumCost = roundTo(sumCost, 4)
	sumSaved = roundTo(sumSaved, 4)

	wantCost := roundTo(3.20+6.40+1.00+1.55+1.00+0.50, 4) // 13.65
	wantSaved := roundTo(3.80+7.60+0.0+0.95+0.0+0.0, 4)   // 12.35
	if math.Abs(sumCost-wantCost) > 1e-4 || math.Abs(sumSaved-wantSaved) > 1e-4 {
		t.Fatalf("QueryAllUsageSteps sums: cost=%.4f saved=%.4f, want cost=%.4f saved=%.4f", sumCost, sumSaved, wantCost, wantSaved)
	}

	roll, ok := st.QueryUsageAllTimeRollup(nil)
	if !ok {
		t.Fatal("QueryUsageAllTimeRollup failed")
	}
	if roll.StepsCount != len(steps) || math.Abs(roll.CostUsd-sumCost) > 1e-4 || math.Abs(roll.SavedUsd-sumSaved) > 1e-4 {
		t.Fatalf("QueryUsageAllTimeRollup mismatch: got steps=%d cost=%.4f saved=%.4f, want steps=%d cost=%.4f saved=%.4f",
			roll.StepsCount, roll.CostUsd, roll.SavedUsd, len(steps), sumCost, sumSaved)
	}
}
