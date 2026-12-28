package config

import (
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Snapshot holds all process configuration parsed from environment variables at startup or Reload.
// Callers must treat the returned *Snapshot and any collections accessed via it as immutable.
type Snapshot struct {
	ProjectHome                     string
	PatchedAgyBin                   string
	PureApiHome                     string
	DefaultCwd                      string
	MaxLiveWorkers                  int
	GlobalMaxLiveWorkers            int
	GlobalIdleTarget                int
	GlobalIdleTargetEnvSet          bool
	GlobalBurstMaxLiveWorkers       int
	GlobalBurstMaxEnvSet            bool
	ParentDashPort                  int
	MemPressureWarnPct              int
	MemPressureHighPct              int
	ImageCacheMaxMB                 int
	MaxProbeWorkers                 int
	MaxConcurrentPrompts            int
	MaxConcurrentPromptsEnvSet      bool
	PromptIdleTimeout               time.Duration
	PromptMaxDuration               time.Duration
	PromptFirstChunkTimeout         time.Duration
	PromptThoughtIdleTimeout        time.Duration
	PromptStreamIdleTimeout         time.Duration
	PromptToolStreamIdleTimeout     time.Duration
	PromptToolStreamIdleEnvSet      bool
	IdleWorkerTtl                   time.Duration
	IdleWorkerTtlEnvSet             bool
	ParkedTtl                       time.Duration
	ParkedTtlEnvSet                 bool
	MaxToolRelays                   int
	MaxToolRelaysEnvSet             bool
	ToolRelayMs                     int
	ToolRelaySec                    int
	ToolRelaySecEnvSet              bool
	MaxBodyBytes                    int64
	allowedCorsOrigins              map[string]bool
	ListenHost                      string
	GatewayPort                     int
	DashboardPort                   int
	GatewayLogFile                  string
	GatewayStateDB                  string
	WafRewriteRulesFile             string
	WafAutoBisectEnabled            bool
	CleanroomExemptPi               bool
	UnpatchedOfficial               bool
	SingleStepMaxChars              int
	CalibrateClientUsage            bool
	CheckpointLosslessRollover      bool
	CcPromptTooLong400              bool
	AcpClientInfoMode               string
	TelemetryProxyMode              string
	SystemCABundle                  string
	AllowLegacyCreditsProbe         bool
	EgressIPDedupGuard              bool
	UtilityLocalFastpath            bool
	UtilityReuseSession             bool
	UtilityUpstreamURL              string
	UtilityUpstreamAPIKey           string
	UtilityUpstreamModel            string
	UtilityUpstreamFormat           string
	PoolHaltOnTos                   bool
	PoolHaltVerifyThreshold         int
	UpstreamMaxRetries              string
	UpstreamAutoCompactOverride     string
	PerAccountMaxInflight           int
	AlertWebhookURL                 string
	ForbiddenDisableSafetyFilterSet bool
	ForbiddenVersionOverrideSet     bool
	TosTrippedFile                  string
	TmpLogFile                      string
	McpTrace                        bool
	LogHeaders                      bool
	UseG1Credits                    bool
	QuotaAutoPoll                   bool
	AuxCLIJitterMs                  int
	CacheWarnMinTokens              int
	CacheWarnStreak                 int
	PrefillCancelMinElap            time.Duration
	PrefillCancelGrace              time.Duration
	PrefillMinElapEnvSet            bool
	PrefillGraceEnvSet              bool
	CapacityFallbackTTL             time.Duration
	CapacityFallbackMaxTTL          time.Duration
	MaxImagesGemini                 int
	MaxImagesClaude                 int
	MaxImageBytes                   int
	MaxPromptImageBytes             int
	MaxTextFileBytes                int
	FetchRemoteImages               bool
	NativeAcpMultimodalEnabled      bool
	MediaRelayEnabled               bool
	MediaRelayMaxBytes              int
	MediaRelayMaxFiles              int
	MediaRelayMaxConcurrency        int
	PdfTextFastpathEnabled          bool
	ConvKeepDays                    int
	ConvMaxMB                       int
	AcpLogKeepDays                  int
	AcpLogMaxMB                     int
	EngineIdleGraceSec              int
	EngineIdleGraceEnvSet           bool
	AcpRecordDir                    string
	AppDataLink                     string
	ConvDirEnv                      string
	AppConvDirRaw                   string
	UpgradeDirEnv                   string
	BlockedAgyVersionsRaw           string
	BlockedAgyVersionsEnvSet        bool
	AgyAcpAgentMode                 string
	AgyAcpShadowBuiltinSkills       bool
	FakeAcpVersion                  string
	UpstreamProxy                   string
	ChildGoMemLimit                 string
	ChildGatewayGoMemLimit          string
	ChildGatewayGoMemLimitEnvSet    bool
	ChildGoGC                       string
	QuotaBin                        string
	AuxCLILockFile                  string
	APIKeysRaw                      string
	APIKeysFile                     string
	DashboardPassword               string
	DashboardPasswordFile           string
	ClientKeysFile                  string
	GoGC                            string
	GoMemLimit                      string
	RouteClaudeNames                bool
	ExposeTierModels                bool
	DefaultModel                    string
	ContextGemini                   int
	TranscriptCharsGemini           int
	ContextClaude                   int
	TranscriptCharsClaude           int
	InstanceID                      string
	InstanceLabel                   string
	DashboardPeers                  []DashboardPeerConfig
	ChildAccountWorker              bool
	AccountsFile                    string
	// MonitorTripRouting / MonitorTripHop / MonitorBudget*: monitor budget governor v3 (see monitor_trip.go, monitor_budget.go).
	MonitorTripRouting              bool
	MonitorTripHop                  bool
	MonitorBudgetSpread             bool
	MonitorRtRingAssumeActive       bool
	MonitorRtRingAssumeActiveEnvSet bool
	MonitorSoftCapUltra             int
	MonitorSoftCapUltraEnvSet       bool
	MonitorDrainCapUltra            int
	MonitorDrainCapUltraEnvSet      bool
	MonitorHardCapUltra             int
	MonitorHardCapUltraEnvSet       bool
	MonitorSoftCapPro               int
	MonitorSoftCapProEnvSet         bool
	MonitorDrainCapPro              int
	MonitorDrainCapProEnvSet        bool
	MonitorHardCapPro               int
	MonitorHardCapProEnvSet         bool
	IgnoreBurnAnomaly               bool
	ProxyPresetsFile                string
	ResinProxyToken                 string
	ResinHost                       string
	AccountPlanTierHint             string
	AccountPlanTierOverride         string
	PiUltraEnabled                  string
	PiBin                           string
	PiAccountsDir                   string
	PiUseDefaultAgentDir            bool
	PiMaxWorkers                    int
	PiIdleTtlSec                    int
	PiInteractionContinuation       bool
}

// DashboardPeerConfig describes a peer gateway instance aggregated into the primary dashboard.
type DashboardPeerConfig struct {
	ID         string
	Label      string
	BaseURL    string
	APIKey     string
	LocalChild bool
}

// ParseDashboardPeers parses AGY_DASHBOARD_PEERS entries formatted as
// "<id>|<label>|<base_url>[|<api_key>]" (or "<id>=<base_url>"), separated by ";" or "," or newlines.
func ParseDashboardPeers(raw string) []DashboardPeerConfig {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	normalized := strings.ReplaceAll(raw, "\r\n", ";")
	normalized = strings.ReplaceAll(normalized, "\n", ";")
	normalized = strings.ReplaceAll(normalized, ",", ";")
	var out []DashboardPeerConfig
	seen := make(map[string]bool)
	for _, entry := range strings.Split(normalized, ";") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		var peer DashboardPeerConfig
		if strings.Contains(entry, "|") {
			parts := strings.Split(entry, "|")
			if len(parts) < 3 {
				continue
			}
			peer.ID = strings.TrimSpace(parts[0])
			peer.Label = strings.TrimSpace(parts[1])
			peer.BaseURL = strings.TrimRight(strings.TrimSpace(parts[2]), "/")
			if len(parts) >= 4 {
				peer.APIKey = strings.TrimSpace(parts[3])
			}
		} else if idx := strings.Index(entry, "="); idx > 0 {
			peer.ID = strings.TrimSpace(entry[:idx])
			peer.Label = peer.ID
			peer.BaseURL = strings.TrimRight(strings.TrimSpace(entry[idx+1:]), "/")
		}
		if peer.ID == "" || peer.BaseURL == "" || seen[peer.ID] {
			continue
		}
		if peer.Label == "" {
			peer.Label = peer.ID
		}
		seen[peer.ID] = true
		out = append(out, peer)
	}
	return out
}

var currentSnap atomic.Pointer[Snapshot]

func init() {
	Reload()
}

// Current returns the immutable active configuration snapshot.
// In production (!testing.Testing()) it reads the atomic pointer loaded at startup/Reload with zero os.Getenv calls.
// Under `go test` (`testing.Testing()`), it refreshes from the current test environment so tests using
// t.Setenv without calling initConfig observe updated values immediately.
func Current() *Snapshot {
	if testing.Testing() {
		return LoadFromEnv()
	}
	if s := currentSnap.Load(); s != nil {
		return s
	}
	return Reload()
}

// Loaded returns the most recently stored startup/Reload snapshot without re-reading environment variables.
func Loaded() *Snapshot {
	if s := currentSnap.Load(); s != nil {
		return s
	}
	return Reload()
}

// Reload parses the current process environment into a fresh immutable Snapshot and publishes it atomically.
func Reload() *Snapshot {
	s := LoadFromEnv()
	currentSnap.Store(s)
	return s
}

// AllowedCorsOrigin reports whether origin is present in the configured CORS allow-list.
func (s *Snapshot) AllowedCorsOrigin(origin string) bool {
	if s == nil {
		return false
	}
	return s.allowedCorsOrigins[origin]
}

// CloneCorsOrigins returns a fresh defensive copy of the configured CORS allow-list.
func (s *Snapshot) CloneCorsOrigins() map[string]bool {
	out := make(map[string]bool)
	if s == nil {
		return out
	}
	for k, v := range s.allowedCorsOrigins {
		out[k] = v
	}
	return out
}

// ParseCorsOrigins parses a comma-separated CORS origins list into a set.
func ParseCorsOrigins(raw string) map[string]bool {
	out := make(map[string]bool)
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			out[item] = true
		}
	}
	return out
}

// EnvStr returns trimmed os.Getenv(k) when non-empty, otherwise def.
func EnvStr(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

// EnvInt returns positive integer env value for k, otherwise def.
func EnvInt(k string, def int) int {
	n, _ := envIntWithSet(k, def)
	return n
}

func envIntWithSet(k string, def int) (int, bool) {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n, true
		}
	}
	return def, false
}

// EnvIntAllowSigned returns signed integer env value for k, otherwise def.
func EnvIntAllowSigned(k string, def int) int {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

// EnvBool parses boolean env value for k, otherwise def.
func EnvBool(k string, def bool) bool {
	if v := strings.ToLower(strings.TrimSpace(os.Getenv(k))); v != "" {
		switch v {
		case "1", "true", "yes", "on":
			return true
		case "0", "false", "no", "off":
			return false
		}
	}
	return def
}

// ResolveProjectHome resolves the installation root directory (<root>/bin/agy-acp-gateway -> <root>).
func ResolveProjectHome() string {
	if v := strings.TrimSpace(os.Getenv("AGY_GW_HOME")); v != "" {
		return v
	}
	if exe, err := os.Executable(); err == nil {
		if real, err2 := filepath.EvalSymlinks(exe); err2 == nil {
			exe = real
		}
		dir := filepath.Dir(exe)
		if filepath.Base(dir) == "bin" {
			return filepath.Dir(dir)
		}
		return dir
	}
	if wd, err := os.Getwd(); err == nil {
		return wd
	}
	return "."
}

// LoadFromEnv reads all environment variables once into a standalone immutable Snapshot.
func LoadFromEnv() *Snapshot {
	home := ResolveProjectHome()
	parkedSec := EnvInt("AGY_PARKED_TTL_SEC", 0)
	parkedDur := 300 * time.Second
	if parkedSec > 0 {
		parkedDur = time.Duration(parkedSec) * time.Second
	}
	maxRelaysRaw := strings.TrimSpace(os.Getenv("AGY_MAX_TOOL_RELAYS"))
	maxRelaysEnvSet := false
	maxRelays := 2
	if maxRelaysRaw != "" {
		if n, err := strconv.Atoi(maxRelaysRaw); err == nil {
			maxRelays = n
			maxRelaysEnvSet = true
		}
	}
	toolRelayMs := EnvInt("AGY_TOOL_RELAY_MS", 0)
	toolRelaySecEnvSet := strings.TrimSpace(os.Getenv("AGY_TOOL_RELAY_SEC")) != ""
	toolRelaySec := EnvInt("AGY_TOOL_RELAY_SEC", 55)
	isChildWorker := os.Getenv("AGY_CHILD_ACCOUNT_WORKER") == "1"
	gogc := strings.TrimSpace(os.Getenv("GOGC"))
	if gogc == "" {
		gogc = strconv.Itoa(DefaultGatewayGoGC(isChildWorker))
	}
	gomem := strings.TrimSpace(os.Getenv("GOMEMLIMIT"))
	if gomem == "" {
		gomem = "256MiB"
	}
	capFallbackSec := EnvIntAllowSigned("AGY_CAPACITY_FALLBACK_TTL_SEC", 300)
	if capFallbackSec < 0 {
		capFallbackSec = 300
	}
	capFallbackTTL := time.Duration(capFallbackSec) * time.Second
	capFallbackMaxSec := EnvInt("AGY_CAPACITY_FALLBACK_MAX_TTL_SEC", 1800)
	capFallbackMaxTTL := time.Duration(capFallbackMaxSec) * time.Second
	if capFallbackMaxTTL < capFallbackTTL {
		capFallbackMaxTTL = capFallbackTTL
	}
	maxLiveWorkers := EnvInt("AGY_MAX_LIVE_WORKERS", 8)
	globalMaxLiveWorkers := EnvInt("AGY_GLOBAL_MAX_LIVE_WORKERS", 0)
	globalIdleTarget, globalIdleTargetSet := envIntWithSet("AGY_GLOBAL_IDLE_TARGET", 0)
	if !globalIdleTargetSet && globalMaxLiveWorkers > 0 {
		globalIdleTarget = globalMaxLiveWorkers
		globalIdleTargetSet = true
	}
	globalBurstMax, globalBurstMaxSet := envIntWithSet("AGY_GLOBAL_BURST_MAX_LIVE_WORKERS", 0)
	if globalBurstMax > 0 && globalIdleTarget > 0 && globalBurstMax < globalIdleTarget {
		globalBurstMax = globalIdleTarget
	}
	parentDashPort := EnvInt("AGY_PARENT_DASH_PORT", 0)
	memWarnPct := EnvInt("AGY_MEM_PRESSURE_WARN_PCT", 70)
	if memWarnPct < 1 {
		memWarnPct = 1
	} else if memWarnPct > 98 {
		memWarnPct = 98
	}
	memHighPct := EnvInt("AGY_MEM_PRESSURE_HIGH_PCT", 80)
	if memHighPct <= memWarnPct {
		memHighPct = memWarnPct + 5
	}
	if memHighPct > 99 {
		memHighPct = 99
	}
	imageCacheMaxMB := 16
	if rawImgCache := strings.TrimSpace(os.Getenv("AGY_IMAGE_CACHE_MAX_MB")); rawImgCache != "" {
		if n, err := strconv.Atoi(rawImgCache); err == nil && n >= 0 {
			imageCacheMaxMB = n
		}
	}
	maxPromptsEnvSet := strings.TrimSpace(os.Getenv("AGY_MAX_CONCURRENT_PROMPTS")) != ""
	defaultMaxPrompts := maxLiveWorkers
	if defaultMaxPrompts < 6 {
		defaultMaxPrompts = 6
	}
	if defaultMaxPrompts > 16 {
		defaultMaxPrompts = 16
	}
	maxConcurrentPrompts := EnvInt("AGY_MAX_CONCURRENT_PROMPTS", defaultMaxPrompts)
	promptIdleTimeout := time.Duration(EnvInt("AGY_PROMPT_IDLE_TIMEOUT_SEC", 1800)) * time.Second
	promptMaxDuration := time.Duration(EnvInt("AGY_PROMPT_MAX_DURATION_SEC", 43200)) * time.Second
	if promptMaxDuration < promptIdleTimeout {
		promptMaxDuration = promptIdleTimeout
	}
	firstChunkSec := EnvInt("AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC", 360)
	defaultThoughtSec := 480
	if firstChunkSec > defaultThoughtSec {
		defaultThoughtSec = firstChunkSec
	}
	thoughtIdleSec := EnvInt("AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC", defaultThoughtSec)
	streamIdleSec := EnvInt("AGY_PROMPT_STREAM_IDLE_TIMEOUT_SEC", 180)
	toolStreamIdleSec, toolStreamIdleSet := envIntWithSet("AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC", 0)
	if toolStreamIdleSec < 0 {
		toolStreamIdleSec = 0
	}
	childGwMemEnvSet := strings.TrimSpace(os.Getenv("AGY_CHILD_GATEWAY_GOMEMLIMIT")) != ""
	const (
		defaultMediaRelayMaxBytes = 20 * 1024 * 1024
		ceilingMediaRelayMaxBytes = 25 * 1024 * 1024
	)
	mediaRelayMaxBytes := EnvInt("AGY_MEDIA_RELAY_MAX_BYTES", defaultMediaRelayMaxBytes)
	if mediaRelayMaxBytes > ceilingMediaRelayMaxBytes {
		mediaRelayMaxBytes = ceilingMediaRelayMaxBytes
	}
	mediaRelayMaxFiles := EnvInt("AGY_MEDIA_RELAY_MAX_FILES", 3)
	if mediaRelayMaxFiles > 5 {
		mediaRelayMaxFiles = 5
	}
	mediaRelayMaxConcurrency := EnvInt("AGY_MEDIA_RELAY_MAX_CONCURRENCY", 1)
	if mediaRelayMaxConcurrency < 1 {
		mediaRelayMaxConcurrency = 1
	}
	monSoftUltra, monSoftUltraSet := envIntWithSet("AGY_MONITOR_SOFT_CAP_ULTRA", 3300)
	monDrainUltra, monDrainUltraSet := envIntWithSet("AGY_MONITOR_DRAIN_CAP_ULTRA", 4250)
	monHardUltra, monHardUltraSet := envIntWithSet("AGY_MONITOR_HARD_CAP_ULTRA", 4800)
	monSoftPro, monSoftProSet := envIntWithSet("AGY_MONITOR_SOFT_CAP_PRO", 2100)
	monDrainPro, monDrainProSet := envIntWithSet("AGY_MONITOR_DRAIN_CAP_PRO", 2900)
	monHardPro, monHardProSet := envIntWithSet("AGY_MONITOR_HARD_CAP_PRO", 3400)
	monRtAssume, monRtAssumeSet := false, false
	switch strings.ToLower(strings.TrimSpace(os.Getenv("AGY_MONITOR_RT_ASSUME_ACTIVE"))) {
	case "1", "true", "yes", "on":
		monRtAssume, monRtAssumeSet = true, true
	case "0", "false", "no", "off":
		monRtAssume, monRtAssumeSet = false, true
	}
	blockedAgyVersionsRaw, blockedAgyVersionsEnvSet := os.LookupEnv("AGY_BLOCKED_VERSIONS")
	return &Snapshot{
		ProjectHome:                     home,
		PatchedAgyBin:                   EnvStr("AGY_ACP_BIN", filepath.Join(home, "bin", "agy-acp-900k")),
		PureApiHome:                     EnvStr("AGY_PURE_API_HOME", filepath.Join(home, "runtime", "pure-api-home")),
		DefaultCwd:                      EnvStr("AGY_DEFAULT_CWD", os.TempDir()),
		MaxLiveWorkers:                  maxLiveWorkers,
		GlobalMaxLiveWorkers:            globalMaxLiveWorkers,
		GlobalIdleTarget:                globalIdleTarget,
		GlobalIdleTargetEnvSet:          globalIdleTargetSet,
		GlobalBurstMaxLiveWorkers:       globalBurstMax,
		GlobalBurstMaxEnvSet:            globalBurstMaxSet,
		ParentDashPort:                  parentDashPort,
		MemPressureWarnPct:              memWarnPct,
		MemPressureHighPct:              memHighPct,
		ImageCacheMaxMB:                 imageCacheMaxMB,
		MaxProbeWorkers:                 EnvInt("AGY_MAX_PROBE_WORKERS", 1),
		MaxConcurrentPrompts:            maxConcurrentPrompts,
		MaxConcurrentPromptsEnvSet:      maxPromptsEnvSet,
		PromptIdleTimeout:               promptIdleTimeout,
		PromptMaxDuration:               promptMaxDuration,
		PromptFirstChunkTimeout:         time.Duration(firstChunkSec) * time.Second,
		PromptThoughtIdleTimeout:        time.Duration(thoughtIdleSec) * time.Second,
		PromptStreamIdleTimeout:         time.Duration(streamIdleSec) * time.Second,
		PromptToolStreamIdleTimeout:     time.Duration(toolStreamIdleSec) * time.Second,
		PromptToolStreamIdleEnvSet:      toolStreamIdleSet && toolStreamIdleSec > 0,
		IdleWorkerTtl:                   time.Duration(EnvInt("AGY_IDLE_WORKER_TTL_SEC", 180)) * time.Second,
		IdleWorkerTtlEnvSet:             strings.TrimSpace(os.Getenv("AGY_IDLE_WORKER_TTL_SEC")) != "",
		ParkedTtl:                       parkedDur,
		ParkedTtlEnvSet:                 parkedSec > 0,
		MaxToolRelays:                   maxRelays,
		MaxToolRelaysEnvSet:             maxRelaysEnvSet,
		ToolRelayMs:                     toolRelayMs,
		ToolRelaySec:                    toolRelaySec,
		ToolRelaySecEnvSet:              toolRelaySecEnvSet,
		MaxBodyBytes:                    int64(EnvInt("AGY_MAX_BODY_MB", 64)) * 1024 * 1024,
		allowedCorsOrigins:              ParseCorsOrigins(os.Getenv("AGY_CORS_ORIGINS")),
		ListenHost:                      EnvStr("AGY_LISTEN_HOST", "127.0.0.1"),
		GatewayPort:                     EnvInt("AGY_GW_PORT", 18890),
		DashboardPort:                   EnvInt("AGY_DASH_PORT", 18891),
		GatewayLogFile:                  EnvStr("AGY_GW_LOG", filepath.Join(home, "logs", "gateway.log")),
		GatewayStateDB:                  EnvStr("AGY_STATE_DB", filepath.Join(home, "runtime", "gateway.db")),
		WafRewriteRulesFile:             strings.TrimSpace(os.Getenv("AGY_WAF_RULES_FILE")),
		WafAutoBisectEnabled:            EnvBool("AGY_WAF_AUTOBISECT", false),
		CleanroomExemptPi:               EnvBool("AGY_CLEANROOM_EXEMPT_PI", false),
		UnpatchedOfficial:               EnvBool("AGY_UNPATCHED_OFFICIAL", true),
		SingleStepMaxChars:              EnvInt("AGY_SINGLE_STEP_MAX_CHARS", 155000),
		CalibrateClientUsage:            EnvBool("AGY_CALIBRATE_CLIENT_USAGE", true),
		CheckpointLosslessRollover:      EnvBool("AGY_CHECKPOINT_LOSSLESS_ROLLOVER", false),
		CcPromptTooLong400:              EnvBool("AGY_CC_PROMPT_TOO_LONG_400", false),
		AcpClientInfoMode:               EnvStr("AGY_ACP_CLIENT_INFO_MODE", "omit"),
		TelemetryProxyMode:              EnvStr("AGY_TELEMETRY_PROXY_MODE", "selective"),
		SystemCABundle:                  strings.TrimSpace(os.Getenv("AGY_SYSTEM_CA_BUNDLE")),
		AllowLegacyCreditsProbe:         EnvBool("AGY_ALLOW_LEGACY_CREDITS_PROBE", false),
		EgressIPDedupGuard:              EnvBool("AGY_EGRESS_IP_DEDUP_GUARD", true),
		UtilityLocalFastpath:            EnvBool("AGY_UTILITY_LOCAL_FASTPATH", true),
		UtilityReuseSession:             EnvBool("AGY_UTILITY_REUSE_SESSION", true),
		UtilityUpstreamURL:              strings.TrimSpace(os.Getenv("AGY_UTILITY_UPSTREAM_URL")),
		UtilityUpstreamAPIKey:           strings.TrimSpace(os.Getenv("AGY_UTILITY_UPSTREAM_API_KEY")),
		UtilityUpstreamModel:            strings.TrimSpace(os.Getenv("AGY_UTILITY_UPSTREAM_MODEL")),
		UtilityUpstreamFormat:           EnvStr("AGY_UTILITY_UPSTREAM_FORMAT", "auto"),
		PoolHaltOnTos:                   EnvBool("AGY_POOL_HALT_ON_TOS", true),
		PoolHaltVerifyThreshold:         EnvIntAllowSigned("AGY_POOL_HALT_VERIFY_THRESHOLD", 2),
		UpstreamMaxRetries:              EnvStr("AGY_UPSTREAM_MAX_RETRIES", "1"),
		UpstreamAutoCompactOverride:     strings.TrimSpace(os.Getenv("AGY_UPSTREAM_AUTO_COMPACT_OVERRIDE")),
		PerAccountMaxInflight:           EnvIntAllowSigned("AGY_PER_ACCOUNT_MAX_INFLIGHT", 1),
		AlertWebhookURL:                 strings.TrimSpace(os.Getenv("AGY_ALERT_WEBHOOK_URL")),
		ForbiddenDisableSafetyFilterSet: strings.TrimSpace(os.Getenv("AGY_CLI_DISABLE_SAFETY_FILTERING")) != "",
		ForbiddenVersionOverrideSet:     strings.TrimSpace(os.Getenv("AGY_CLI_VERSION_OVERRIDE")) != "",
		TosTrippedFile:                  EnvStr("AGY_TOS_TRIPPED_FILE", filepath.Join(home, "runtime", "tos-tripped")),
		TmpLogFile:                      strings.TrimSpace(os.Getenv("AGY_GW_TMPLOG")),
		McpTrace:                        os.Getenv("AGY_MCP_TRACE") == "1",
		LogHeaders:                      os.Getenv("AGY_LOG_HEADERS") == "1",
		UseG1Credits:                    os.Getenv("AGY_USE_G1_CREDITS") == "1",
		QuotaAutoPoll:                   EnvBool("AGY_QUOTA_AUTO_POLL", false),
		AuxCLIJitterMs:                  EnvInt("AGY_AUX_CLI_JITTER_MS", 8000),
		CacheWarnMinTokens:              EnvInt("AGY_CACHE_WARN_MIN_TOKENS", 80000),
		CacheWarnStreak:                 EnvInt("AGY_CACHE_WARN_STREAK", 3),
		PrefillCancelMinElap:            time.Duration(EnvInt("AGY_PREFILL_CANCEL_MIN_ELAPSED_SEC", 30)) * time.Second,
		PrefillCancelGrace:              time.Duration(EnvInt("AGY_PREFILL_CANCEL_GRACE_SEC", 45)) * time.Second,
		PrefillMinElapEnvSet:            strings.TrimSpace(os.Getenv("AGY_PREFILL_CANCEL_MIN_ELAPSED_SEC")) != "",
		PrefillGraceEnvSet:              strings.TrimSpace(os.Getenv("AGY_PREFILL_CANCEL_GRACE_SEC")) != "",
		CapacityFallbackTTL:             capFallbackTTL,
		CapacityFallbackMaxTTL:          capFallbackMaxTTL,
		MaxImagesGemini:                 EnvInt("AGY_MAX_IMAGES_GEMINI", 200),
		MaxImagesClaude:                 EnvInt("AGY_MAX_IMAGES_CLAUDE", 100),
		MaxImageBytes:                   EnvInt("AGY_MAX_IMAGE_BYTES", 10*1024*1024),
		MaxPromptImageBytes:             EnvInt("AGY_MAX_PROMPT_IMAGE_BYTES", 32*1024*1024),
		MaxTextFileBytes:                EnvInt("AGY_MAX_TEXT_FILE_BYTES", 2*1024*1024),
		FetchRemoteImages:               EnvBool("AGY_FETCH_IMAGES", true),
		NativeAcpMultimodalEnabled:      EnvBool("AGY_NATIVE_ACP_MULTIMODAL", true),
		MediaRelayEnabled:               EnvBool("AGY_MEDIA_RELAY", false),
		MediaRelayMaxBytes:              mediaRelayMaxBytes,
		MediaRelayMaxFiles:              mediaRelayMaxFiles,
		MediaRelayMaxConcurrency:        mediaRelayMaxConcurrency,
		PdfTextFastpathEnabled:          EnvBool("AGY_PDF_TEXT_FASTPATH", true),
		ConvKeepDays:                    EnvIntAllowSigned("AGY_CONV_KEEP_DAYS", 0),
		ConvMaxMB:                       EnvIntAllowSigned("AGY_CONV_MAX_MB", 0),
		AcpLogKeepDays:                  EnvIntAllowSigned("AGY_ACP_LOG_KEEP_DAYS", 0),
		AcpLogMaxMB:                     EnvIntAllowSigned("AGY_ACP_LOG_MAX_MB", 64),
		EngineIdleGraceSec:              EnvIntAllowSigned("AGY_ENGINE_IDLE_GRACE_SEC", 1800),
		EngineIdleGraceEnvSet:           strings.TrimSpace(os.Getenv("AGY_ENGINE_IDLE_GRACE_SEC")) != "",
		AcpRecordDir:                    strings.TrimSpace(os.Getenv("AGY_ACP_RECORD")),
		AppDataLink:                     strings.TrimSpace(os.Getenv("AGY_APPDATA_LINK")),
		ConvDirEnv:                      strings.TrimSpace(os.Getenv("AGY_CONV_DIR")),
		AppConvDirRaw:                   strings.TrimSpace(os.Getenv("AGY_APP_CONV_DIR")),
		UpgradeDirEnv:                   strings.TrimSpace(os.Getenv("AGY_UPGRADE_DIR")),
		BlockedAgyVersionsRaw:           blockedAgyVersionsRaw,
		BlockedAgyVersionsEnvSet:        blockedAgyVersionsEnvSet,
		AgyAcpAgentMode:                 EnvStr("AGY_ACP_AGENT_MODE", "auto"),
		AgyAcpShadowBuiltinSkills:       EnvBool("AGY_ACP_SHADOW_BUILTIN_SKILLS", false),
		FakeAcpVersion:                  strings.TrimSpace(os.Getenv("FAKE_ACP_VERSION")),
		UpstreamProxy:                   strings.TrimSpace(os.Getenv("AGY_UPSTREAM_PROXY")),
		ChildGoMemLimit:                 EnvStr("AGY_CHILD_GOMEMLIMIT", "220MiB"),
		ChildGatewayGoMemLimit:          EnvStr("AGY_CHILD_GATEWAY_GOMEMLIMIT", DefaultChildGatewayGoMemLimitForMB(DetectHostMemLimitMB())),
		ChildGatewayGoMemLimitEnvSet:    childGwMemEnvSet,
		ChildGoGC:                       EnvStr("AGY_CHILD_GOGC", "60"),
		QuotaBin:                        strings.TrimSpace(os.Getenv("AGY_QUOTA_BIN")),
		AuxCLILockFile:                  strings.TrimSpace(os.Getenv("AGY_AUX_CLI_LOCK_FILE")),
		APIKeysRaw:                      os.Getenv("AGY_API_KEYS"),
		APIKeysFile:                     os.Getenv("AGY_API_KEYS_FILE"),
		DashboardPassword:               os.Getenv("AGY_DASHBOARD_PASSWORD"),
		DashboardPasswordFile:           strings.TrimSpace(os.Getenv("AGY_DASHBOARD_PASSWORD_FILE")),
		ClientKeysFile:                  strings.TrimSpace(os.Getenv("AGY_CLIENT_KEYS_FILE")),
		GoGC:                            gogc,
		GoMemLimit:                      gomem,
		RouteClaudeNames:                os.Getenv("AGY_ROUTE_CLAUDE_NAMES") == "1",
		ExposeTierModels:                os.Getenv("AGY_EXPOSE_TIER_MODELS") == "1",
		DefaultModel:                    strings.TrimSpace(os.Getenv("AGY_DEFAULT_MODEL")),
		ContextGemini:                   EnvInt("AGY_CONTEXT_GEMINI", 512000),
		TranscriptCharsGemini:           EnvInt("AGY_TRANSCRIPT_CHARS_GEMINI", 150000),
		ContextClaude:                   EnvInt("AGY_CONTEXT_CLAUDE", 256000),
		TranscriptCharsClaude:           EnvInt("AGY_TRANSCRIPT_CHARS_CLAUDE", 150000),
		InstanceID:                      EnvStr("AGY_INSTANCE_ID", "primary"),
		InstanceLabel:                   EnvStr("AGY_INSTANCE_LABEL", "主实例"),
		DashboardPeers:                  ParseDashboardPeers(os.Getenv("AGY_DASHBOARD_PEERS")),
		ChildAccountWorker:              os.Getenv("AGY_CHILD_ACCOUNT_WORKER") == "1",
		AccountsFile:                    strings.TrimSpace(os.Getenv("AGY_ACCOUNTS_FILE")),
		MonitorTripRouting:              EnvBool("AGY_MONITOR_TRIP_ROUTING", true),
		MonitorTripHop:                  EnvBool("AGY_MONITOR_TRIP_HOP", true),
		MonitorBudgetSpread:             EnvBool("AGY_MONITOR_BUDGET_SPREAD", true),
		MonitorRtRingAssumeActive:       monRtAssume,
		MonitorRtRingAssumeActiveEnvSet: monRtAssumeSet,
		MonitorSoftCapUltra:             monSoftUltra,
		MonitorSoftCapUltraEnvSet:       monSoftUltraSet,
		MonitorDrainCapUltra:            monDrainUltra,
		MonitorDrainCapUltraEnvSet:      monDrainUltraSet,
		MonitorHardCapUltra:             monHardUltra,
		MonitorHardCapUltraEnvSet:       monHardUltraSet,
		MonitorSoftCapPro:               monSoftPro,
		MonitorSoftCapProEnvSet:         monSoftProSet,
		MonitorDrainCapPro:              monDrainPro,
		MonitorDrainCapProEnvSet:        monDrainProSet,
		MonitorHardCapPro:               monHardPro,
		MonitorHardCapProEnvSet:         monHardProSet,
		IgnoreBurnAnomaly:               EnvBool("AGY_IGNORE_BURN_ANOMALY", false),
		ProxyPresetsFile:                strings.TrimSpace(os.Getenv("AGY_PROXY_PRESETS_FILE")),
		ResinProxyToken:                 strings.TrimSpace(os.Getenv("AGY_RESIN_PROXY_TOKEN")),
		ResinHost:                       EnvStr("AGY_RESIN_HOST", "resin:2260"),
		AccountPlanTierHint:             strings.TrimSpace(os.Getenv("AGY_ACCOUNT_PLAN_TIER_HINT")),
		AccountPlanTierOverride:         strings.TrimSpace(os.Getenv("AGY_ACCOUNT_PLAN_TIER_OVERRIDE")),
		PiUltraEnabled:                  EnvStr("AGY_PI_ULTRA_ENABLED", "auto"),
		PiBin:                           EnvStr("AGY_PI_BIN", "pi"),
		PiAccountsDir:                   EnvStr("AGY_PI_ACCOUNTS_DIR", filepath.Join(home, "runtime", "pi-accounts")),
		PiUseDefaultAgentDir:            EnvBool("AGY_PI_USE_DEFAULT_AGENT_DIR", true),
		PiMaxWorkers:                    EnvInt("AGY_PI_MAX_WORKERS", 24),
		PiIdleTtlSec:                    EnvInt("AGY_PI_IDLE_TTL_SEC", 600),
		PiInteractionContinuation:       EnvBool("AGY_PI_INTERACTION_CONTINUATION", false),
	}
}

// DefaultGatewayGoGC returns the default GOGC target when GOGC env is unset:
// 100 on primary gateways and 75 on child account worker gateways.
func DefaultGatewayGoGC(isChildWorker bool) int {
	if isChildWorker {
		return 75
	}
	return 100
}

// DefaultChildGatewayGoMemLimitForMB returns the default AGY_CHILD_GATEWAY_GOMEMLIMIT
// auto-tiered by host/container memory: 144MiB on >=4096 MiB hosts and 80MiB on smaller/unknown hosts.
func DefaultChildGatewayGoMemLimitForMB(memLimitMB int) string {
	if memLimitMB >= 4096 {
		return "144MiB"
	}
	return "80MiB"
}

var (
	hostMemLimitOverrideMu sync.RWMutex
	hostMemLimitOverrideFn func() int
	hostMemLimitOnce       sync.Once
	hostMemLimitCachedMB   int
)

// SetHostMemLimitMBOverrideForTest installs a test hook overriding DetectHostMemLimitMB.
func SetHostMemLimitMBOverrideForTest(fn func() int) func() {
	hostMemLimitOverrideMu.Lock()
	prev := hostMemLimitOverrideFn
	hostMemLimitOverrideFn = fn
	hostMemLimitOverrideMu.Unlock()
	return func() {
		hostMemLimitOverrideMu.Lock()
		hostMemLimitOverrideFn = prev
		hostMemLimitOverrideMu.Unlock()
	}
}

func parseHostMemLimitMB(cgroupV2, cgroupV1, procMeminfo string) int {
	const (
		maxPlausibleMemGiB = 1 << 20
		v1UnlimitedBytes   = int64(1) << 50
	)
	if s := strings.TrimSpace(cgroupV2); s != "" && !strings.EqualFold(s, "max") {
		if b, err := strconv.ParseInt(s, 10, 64); err == nil && b > 0 {
			if mb := int(b / (1024 * 1024)); mb > 0 && int64(mb) < maxPlausibleMemGiB*1024 {
				return mb
			}
		}
	}
	if s := strings.TrimSpace(cgroupV1); s != "" {
		if b, err := strconv.ParseInt(s, 10, 64); err == nil && b > 0 && b < v1UnlimitedBytes {
			if mb := int(b / (1024 * 1024)); mb > 0 && int64(mb) < maxPlausibleMemGiB*1024 {
				return mb
			}
		}
	}
	for _, line := range strings.Split(procMeminfo, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 {
			if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil && kb > 0 {
				return int(kb / 1024)
			}
		}
	}
	return 0
}

func detectHostMemLimitMBUncached() int {
	readStr := func(p string) string {
		b, err := os.ReadFile(p)
		if err != nil {
			return ""
		}
		return string(b)
	}
	v2 := readStr("/sys/fs/cgroup/memory.max")
	if mb := parseHostMemLimitMB(v2, "", ""); mb > 0 {
		return mb
	}
	v1 := readStr("/sys/fs/cgroup/memory/memory.limit_in_bytes")
	if mb := parseHostMemLimitMB("", v1, ""); mb > 0 {
		return mb
	}
	return parseHostMemLimitMB("", "", readStr("/proc/meminfo"))
}

// DetectHostMemLimitMB returns the detected cgroup/host memory limit in MiB (cached once per process).
func DetectHostMemLimitMB() int {
	hostMemLimitOverrideMu.RLock()
	fn := hostMemLimitOverrideFn
	hostMemLimitOverrideMu.RUnlock()
	if fn != nil {
		return fn()
	}
	hostMemLimitOnce.Do(func() {
		hostMemLimitCachedMB = detectHostMemLimitMBUncached()
	})
	return hostMemLimitCachedMB
}

// InitProcessGCDefaults configures default Go GC and soft memory limit when GOGC / GOMEMLIMIT are unset.
func InitProcessGCDefaults() {
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(DefaultGatewayGoGC(os.Getenv("AGY_CHILD_ACCOUNT_WORKER") == "1"))
	}
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(256 * 1024 * 1024)
	}
	Reload()
}
