package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	gwcfg "agy-acp-gateway-go/internal/config"
)

func shouldRunStartupUsageSync() bool {
	return !isChildAccountWorker() && !primaryAccountDisabled()
}

func main() {
	if len(os.Args) == 2 {
		switch os.Args[1] {
		case "--hook-deny-native":
			_, _ = os.Stdout.WriteString(defaultAgentMainHookDenyJSON + "\n")
			os.Exit(0)
		case "--hook-deny-media-nonread":
			_, _ = os.Stdout.WriteString(defaultAgentMediaHookDenyJSON + "\n")
			os.Exit(0)
		}
	}
	defer FlushLogs()
	gwcfg.InitProcessGCDefaults()
	// container first-run: make sure the default workspace and log dir exist
	_ = os.MkdirAll(DefaultCwd, 0755)
	_ = os.MkdirAll(filepath.Dir(GatewayLogFile), 0700)
	if swept := SweepStaleMediaRelayWorkDirs(); swept > 0 {
		LogEvent("MEDIA_RELAY_SWEEP", "Removed stale media-relay staging directories at startup", map[string]any{"removed": swept})
	}
	if authConfigErr != nil {
		LogEvent("AUTH_CONFIG_ERR", authConfigErr.Error(), nil)
	}
	if dashboardCreds.err != nil {
		LogEvent("DASHBOARD_AUTH_CONFIG_ERR", dashboardCreds.err.Error(), nil)
	}
	if cfgWarnings := CheckBinaryConfigAlignment(gwcfg.Current()); len(cfgWarnings) > 0 {
		LogEvent("BINARY_CONFIG_MISMATCH", "Detected potential mismatch between AGY_UNPATCHED_OFFICIAL and context/transcript limits", map[string]any{
			"binary":            PatchedAgyBin,
			"unpatchedOfficial": UnpatchedOfficial,
			"warnings":          cfgWarnings,
		})
	}
	GlobalAccountManager.Init()
	GlobalPiUltraManager.Init()
	syncPrimaryPromptSemBeforeServe()
	publishLoopbackProbeToken()
	gw := NewGatewayServer()
	if !isChildAccountWorker() {
		GlobalAccountManager.SetPrimaryOccupiedSlotsFn(gw.CountOccupiedWorkerSlots)
		GlobalAccountManager.SetPrimaryCancelParkedFn(gw.CancelParkedConversation)
	}

	// Pre-warm SQLite index asynchronously so the first dashboard poll is instant, then release temp buffers to OS.
	// Child account workers and disabled-primary routers skip full startup usage directory scans.
	if shouldRunStartupUsageSync() {
		go func() {
			gwSids := getKnownGatewaySids()
			convDir := ConversationsDir()
			appConvDir := AppConversationsDir()
			if GlobalStore.IsReady() {
				if convDir != "" {
					GlobalStore.SyncUsageStepsFromDir(convDir, gwSids)
				}
				if appConvDir != "" {
					GlobalStore.SyncUsageStepsFromSourceDir(appConvDir, "APP", "AGY_APP", "Antigravity App", gwSids)
				}
			} else {
				_ = readFallbackStepsFromDir(convDir, "HOST", "AGY_CLI", "AGY CLI", gwSids)
				if appConvDir != "" {
					_ = readFallbackStepsFromDir(appConvDir, "APP", "AGY_APP", "Antigravity App", gwSids)
				}
			}
			runtime.GC()
			debug.FreeOSMemory()
		}()
	}

	srv18890 := gatewayHTTPServer(fmt.Sprintf("%s:%d", ListenHost, GatewayPort), gw.GatewayOnlyHandler())
	srv18891 := gatewayHTTPServer(fmt.Sprintf("%s:%d", ListenHost, DashboardPort), gw.DashboardOnlyHandler())

	go func() {
		var modelIDs []string
		for _, m := range AgyModels {
			modelIDs = append(modelIDs, m.ID)
		}
		LogEvent("GATEWAY_READY", fmt.Sprintf("Go gateway listening on http://%s:%d & :%d", ListenHost, GatewayPort, DashboardPort), map[string]any{
			"engine":               "Go native",
			"defaultModel":         DefaultModelID,
			"models":               modelIDs,
			"authEnabled":          authEnabled(),
			"dashboardAuth":        dashboardAuthMode(),
			"maxLiveWorkers":       effectiveMaxLiveWorkers(),
			"maxConcurrentPrompts": effectiveMaxConcurrentPrompts(),
			"pureApiHome":          PureApiHome,
			"logFile":              GatewayLogFile,
		})
		if err := srv18890.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintf(os.Stderr, "18890 listen error: %v\n", err)
			FlushLogs()
			os.Exit(1)
		}
	}()

	go func() {
		if err := srv18891.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Fprintf(os.Stderr, "18891 listen error: %v\n", err)
			FlushLogs()
			os.Exit(1)
		}
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	// Immediately reject new non-health traffic and release idle HotParked MCP long-polls
	// without disturbing active streaming SSE turns, while propagating shutdown to child workers in parallel.
	gw.BeginShutdown()
	var childStopWg sync.WaitGroup
	if !isChildAccountWorker() {
		childStopWg.Add(1)
		go func() {
			defer childStopWg.Done()
			GlobalAccountManager.StopAll()
		}()
	}
	drainTimeout := 6 * time.Second
	if isChildAccountWorker() {
		drainTimeout = 4 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()
	if err := drainHTTPServers(ctx, srv18890, srv18891); err != nil {
		LogEvent("HTTP_DRAIN_TIMEOUT", "Grace period expired; remaining connections closed", nil)
	}
	gw.Close()
	var stopWg sync.WaitGroup
	stopWg.Add(1)
	go func() {
		defer stopWg.Done()
		GlobalEngine.StopEngine()
	}()
	stopWg.Add(1)
	go func() {
		defer stopWg.Done()
		StopImageGenEngine()
	}()
	stopWg.Add(1)
	go func() {
		defer stopWg.Done()
		StopMediaRelayEngine()
	}()
	stopWg.Add(1)
	go func() {
		defer stopWg.Done()
		GlobalPiUltraManager.Close()
	}()
	if isChildAccountWorker() {
		stopWg.Add(1)
		go func() {
			defer stopWg.Done()
			GlobalAccountManager.StopAll()
		}()
	} else {
		stopWg.Add(1)
		go func() {
			defer stopWg.Done()
			childStopWg.Wait()
		}()
	}
	stopWg.Wait()
	GlobalTelemetryProxy.Close()
	GlobalStore.Close()
	FlushLogs()
}
