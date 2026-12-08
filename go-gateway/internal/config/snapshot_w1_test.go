package config

import (
	"testing"
)

func TestW1_02_06_SnapshotDefaultsAndAutoTiering(t *testing.T) {
	t.Run("PrimaryDefaultsOn6GiBHost", func(t *testing.T) {
		restoreMem := SetHostMemLimitMBOverrideForTest(func() int { return 6144 })
		defer restoreMem()

		t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "")
		t.Setenv("GOGC", "")
		t.Setenv("GOMEMLIMIT", "")
		t.Setenv("AGY_CHILD_GOGC", "")
		t.Setenv("AGY_CHILD_GOMEMLIMIT", "")
		t.Setenv("AGY_CHILD_GATEWAY_GOMEMLIMIT", "")
		t.Setenv("AGY_ENGINE_IDLE_GRACE_SEC", "")
		t.Setenv("AGY_IDLE_WORKER_TTL_SEC", "")

		snap := LoadFromEnv()
		if snap.EngineIdleGraceSec != 1800 {
			t.Fatalf("EngineIdleGraceSec = %d, want 1800", snap.EngineIdleGraceSec)
		}
		if snap.GoGC != "100" {
			t.Fatalf("primary GoGC = %q, want 100", snap.GoGC)
		}
		if snap.ChildGatewayGoMemLimit != "144MiB" {
			t.Fatalf("ChildGatewayGoMemLimit on 6144MiB = %q, want 144MiB", snap.ChildGatewayGoMemLimit)
		}
		if snap.ChildGatewayGoMemLimitEnvSet {
			t.Fatal("ChildGatewayGoMemLimitEnvSet = true, want false")
		}
		if snap.ChildGoGC != "60" {
			t.Fatalf("ChildGoGC = %q, want 60", snap.ChildGoGC)
		}
		if snap.ChildGoMemLimit != "220MiB" {
			t.Fatalf("ChildGoMemLimit = %q, want 220MiB", snap.ChildGoMemLimit)
		}
		if snap.IdleWorkerTtlEnvSet {
			t.Fatal("IdleWorkerTtlEnvSet = true, want false")
		}
	})

	t.Run("ChildWorkerGoGCAndLowRAMHostAutoTier", func(t *testing.T) {
		restoreMem := SetHostMemLimitMBOverrideForTest(func() int { return 2048 })
		defer restoreMem()

		t.Setenv("AGY_CHILD_ACCOUNT_WORKER", "1")
		t.Setenv("GOGC", "")
		t.Setenv("AGY_CHILD_GATEWAY_GOMEMLIMIT", "")
		t.Setenv("AGY_IDLE_WORKER_TTL_SEC", "120")

		snap := LoadFromEnv()
		if snap.GoGC != "75" {
			t.Fatalf("child worker GoGC = %q, want 75", snap.GoGC)
		}
		if snap.ChildGatewayGoMemLimit != "80MiB" {
			t.Fatalf("ChildGatewayGoMemLimit on 2048MiB = %q, want 80MiB", snap.ChildGatewayGoMemLimit)
		}
		if !snap.IdleWorkerTtlEnvSet {
			t.Fatal("IdleWorkerTtlEnvSet = false, want true when AGY_IDLE_WORKER_TTL_SEC is set")
		}
	})

	t.Run("ExplicitEnvOverridesRespected", func(t *testing.T) {
		restoreMem := SetHostMemLimitMBOverrideForTest(func() int { return 8192 })
		defer restoreMem()

		t.Setenv("GOGC", "50")
		t.Setenv("AGY_CHILD_GATEWAY_GOMEMLIMIT", "96MiB")
		t.Setenv("AGY_CHILD_GOGC", "40")
		t.Setenv("AGY_CHILD_GOMEMLIMIT", "180MiB")
		t.Setenv("AGY_ENGINE_IDLE_GRACE_SEC", "300")

		snap := LoadFromEnv()
		if snap.GoGC != "50" {
			t.Fatalf("GoGC override = %q, want 50", snap.GoGC)
		}
		if snap.ChildGatewayGoMemLimit != "96MiB" || !snap.ChildGatewayGoMemLimitEnvSet {
			t.Fatalf("ChildGatewayGoMemLimit override = (%q, %v), want (96MiB, true)", snap.ChildGatewayGoMemLimit, snap.ChildGatewayGoMemLimitEnvSet)
		}
		if snap.ChildGoGC != "40" || snap.ChildGoMemLimit != "180MiB" {
			t.Fatalf("child leaf overrides = (%q, %q), want (40, 180MiB)", snap.ChildGoGC, snap.ChildGoMemLimit)
		}
		if snap.EngineIdleGraceSec != 300 {
			t.Fatalf("EngineIdleGraceSec override = %d, want 300", snap.EngineIdleGraceSec)
		}
	})

	t.Run("Boundary4096MiB", func(t *testing.T) {
		if got := DefaultChildGatewayGoMemLimitForMB(4095); got != "80MiB" {
			t.Fatalf("DefaultChildGatewayGoMemLimitForMB(4095) = %q, want 80MiB", got)
		}
		if got := DefaultChildGatewayGoMemLimitForMB(4096); got != "144MiB" {
			t.Fatalf("DefaultChildGatewayGoMemLimitForMB(4096) = %q, want 144MiB", got)
		}
		if got := DefaultChildGatewayGoMemLimitForMB(0); got != "80MiB" {
			t.Fatalf("DefaultChildGatewayGoMemLimitForMB(0) = %q, want 80MiB", got)
		}
	})
}
