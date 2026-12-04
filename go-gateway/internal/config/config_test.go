package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSnapshotReloadAndImmutability(t *testing.T) {
	t.Cleanup(func() { Reload() })
	t.Setenv("AGY_GW_HOME", t.TempDir())
	t.Setenv("AGY_MAX_LIVE_WORKERS", "12")
	t.Setenv("AGY_MAX_PROBE_WORKERS", "2")
	t.Setenv("AGY_CORS_ORIGINS", "http://localhost:3000, https://app.example.com")

	snap1 := Reload()
	if snap1.MaxLiveWorkers != 12 || snap1.MaxProbeWorkers != 2 {
		t.Fatalf("unexpected workers in snap1: live=%d probe=%d", snap1.MaxLiveWorkers, snap1.MaxProbeWorkers)
	}
	if !snap1.AllowedCorsOrigin("http://localhost:3000") || !snap1.AllowedCorsOrigin("https://app.example.com") {
		t.Fatalf("expected CORS origins populated cleanly")
	}

	// Mutating a cloned map must not affect snap1.
	cloned := snap1.CloneCorsOrigins()
	cloned["http://evil.example"] = true
	if snap1.AllowedCorsOrigin("http://evil.example") {
		t.Fatal("mutating cloned map affected Snapshot")
	}

	// Loaded() stays pinned to snap1 until Reload() even when env changes.
	t.Setenv("AGY_MAX_LIVE_WORKERS", "4")
	if Loaded().MaxLiveWorkers != 12 {
		t.Fatalf("Loaded() mutated before Reload(): got %d want 12", Loaded().MaxLiveWorkers)
	}
	snap2 := Reload()
	if snap2.MaxLiveWorkers != 4 {
		t.Fatalf("Reload() did not pick up updated env: got %d want 4", snap2.MaxLiveWorkers)
	}
	if snap1.MaxLiveWorkers != 12 {
		t.Fatalf("previously returned snap1 changed after Reload(): got %d want 12", snap1.MaxLiveWorkers)
	}
}

func TestSecretRedactionAndOpenPrivateLog(t *testing.T) {
	in := "Authorization: Bearer sk-secret-123 /mcp/secret-token /v1beta/models/key=gem-secret:generateContent?key=qsecret"
	out := RedactSecretsInString(in)
	for _, secret := range []string{"sk-secret-123", "secret-token", "gem-secret", "qsecret"} {
		if strings.Contains(out, secret) {
			t.Fatalf("secret %q leaked in redacted output: %q", secret, out)
		}
	}

	rawJSON, err := RedactLogJSON(map[string]any{
		"headers": []any{map[string]any{"name": "x-api-key", "value": "top-secret-key"}},
		"count":   1234567890123,
	})
	if err != nil {
		t.Fatalf("RedactLogJSON error: %v", err)
	}
	if strings.Contains(string(rawJSON), "top-secret-key") || !strings.Contains(string(rawJSON), "1234567890123") {
		t.Fatalf("unexpected RedactLogJSON output: %s", string(rawJSON))
	}

	dir := t.TempDir()
	logPath := filepath.Join(dir, "sub", "gateway.log")
	f, err := OpenPrivateLog(logPath, dir)
	if err != nil {
		t.Fatalf("OpenPrivateLog error: %v", err)
	}
	_ = f.Close()
	info, err := os.Stat(logPath)
	if err != nil {
		t.Fatalf("Stat error: %v", err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("expected 0600 permissions, got %#o", info.Mode().Perm())
	}
}

func TestPromptSplitAndThoughtIdleTimeoutDefaultsAndOverrides(t *testing.T) {
	t.Cleanup(func() { Reload() })
	t.Setenv("AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC", "")
	t.Setenv("AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC", "")
	t.Setenv("AGY_PROMPT_STREAM_IDLE_TIMEOUT_SEC", "")

	defSnap := Reload()
	if defSnap.PromptFirstChunkTimeout != 360*time.Second ||
		defSnap.PromptThoughtIdleTimeout != 480*time.Second ||
		defSnap.PromptStreamIdleTimeout != 180*time.Second {
		t.Fatalf("unexpected default split timeouts: first=%v thought=%v stream=%v",
			defSnap.PromptFirstChunkTimeout, defSnap.PromptThoughtIdleTimeout, defSnap.PromptStreamIdleTimeout)
	}

	// Raising AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC above 480 lifts default PromptThoughtIdleTimeout to match.
	t.Setenv("AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC", "600")
	liftedSnap := Reload()
	if liftedSnap.PromptFirstChunkTimeout != 600*time.Second ||
		liftedSnap.PromptThoughtIdleTimeout != 600*time.Second ||
		liftedSnap.PromptStreamIdleTimeout != 180*time.Second {
		t.Fatalf("expected firstChunk=600s to lift default thoughtIdle to 600s, got first=%v thought=%v stream=%v",
			liftedSnap.PromptFirstChunkTimeout, liftedSnap.PromptThoughtIdleTimeout, liftedSnap.PromptStreamIdleTimeout)
	}

	// Explicit AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC overrides the derived default in both directions.
	t.Setenv("AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC", "240")
	t.Setenv("AGY_PROMPT_STREAM_IDLE_TIMEOUT_SEC", "95")
	explicitSnap := Reload()
	if explicitSnap.PromptFirstChunkTimeout != 600*time.Second ||
		explicitSnap.PromptThoughtIdleTimeout != 240*time.Second ||
		explicitSnap.PromptStreamIdleTimeout != 95*time.Second {
		t.Fatalf("unexpected explicit split timeouts: first=%v thought=%v stream=%v",
			explicitSnap.PromptFirstChunkTimeout, explicitSnap.PromptThoughtIdleTimeout, explicitSnap.PromptStreamIdleTimeout)
	}
}

func TestPromptToolStreamIdleTimeoutSentinelAndParsing(t *testing.T) {
	t.Cleanup(func() { Reload() })

	// Default unset: 0 sentinel so runtime dynamically inherits effective thoughtIdleTO.
	t.Setenv("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", "")
	defSnap := Reload()
	if defSnap.PromptToolStreamIdleTimeout != 0 || defSnap.PromptToolStreamIdleEnvSet {
		t.Fatalf("expected unset sentinel (0, false), got dur=%v envSet=%v",
			defSnap.PromptToolStreamIdleTimeout, defSnap.PromptToolStreamIdleEnvSet)
	}

	// Explicit positive override.
	t.Setenv("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", "420")
	posSnap := Reload()
	if posSnap.PromptToolStreamIdleTimeout != 420*time.Second || !posSnap.PromptToolStreamIdleEnvSet {
		t.Fatalf("expected (420s, true), got dur=%v envSet=%v",
			posSnap.PromptToolStreamIdleTimeout, posSnap.PromptToolStreamIdleEnvSet)
	}

	// Explicit 0 stays unset sentinel.
	t.Setenv("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", "0")
	zeroSnap := Reload()
	if zeroSnap.PromptToolStreamIdleTimeout != 0 || zeroSnap.PromptToolStreamIdleEnvSet {
		t.Fatalf("expected 0 sentinel (0, false), got dur=%v envSet=%v",
			zeroSnap.PromptToolStreamIdleTimeout, zeroSnap.PromptToolStreamIdleEnvSet)
	}

	// Negative value clamps to 0 sentinel.
	t.Setenv("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", "-60")
	negSnap := Reload()
	if negSnap.PromptToolStreamIdleTimeout != 0 || negSnap.PromptToolStreamIdleEnvSet {
		t.Fatalf("expected negative clamped to (0, false), got dur=%v envSet=%v",
			negSnap.PromptToolStreamIdleTimeout, negSnap.PromptToolStreamIdleEnvSet)
	}

	// Non-numeric falls back to 0 sentinel.
	t.Setenv("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", "invalid")
	badSnap := Reload()
	if badSnap.PromptToolStreamIdleTimeout != 0 || badSnap.PromptToolStreamIdleEnvSet {
		t.Fatalf("expected invalid parsed as (0, false), got dur=%v envSet=%v",
			badSnap.PromptToolStreamIdleTimeout, badSnap.PromptToolStreamIdleEnvSet)
	}
}
