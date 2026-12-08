package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestW107_MediaRelayEmptyOptionsWithCurrentValueAndPartialCatalogRecycles503(t *testing.T) {
	origHome := PureApiHome
	origBin := PatchedAgyBin
	origMedia := GlobalMediaRelay
	origOverride := GetRuntimeAgentModeOverride()
	origDelay := modelPinColdStartRetryDelay
	modelPinColdStartRetryDelay = time.Millisecond
	t.Cleanup(func() {
		modelPinColdStartRetryDelay = origDelay
		if GlobalMediaRelay != nil && GlobalMediaRelay != origMedia {
			GlobalMediaRelay.Stop()
		}
		GlobalMediaRelay = origMedia
		PatchedAgyBin = origBin
		PureApiHome = origHome
		SetRuntimeAgentModeOverride(origOverride)
	})

	cases := []struct {
		name      string
		newResult string
	}{
		{
			name:      "dec7_empty_options_with_currentValue",
			newResult: `{"sessionId":"00000000-0000-4000-8000-000000010721","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[]}]}`,
		},
		{
			name:      "partial_catalog_missing_carbon",
			newResult: `{"sessionId":"00000000-0000-4000-8000-000000010722","configOptions":[{"id":"model","currentValue":"gemini-4-hydrogen","options":[{"value":"gemini-4-hydrogen"}]}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("AGY_MEDIA_RELAY", "1")
			initConfig()
			t.Cleanup(initConfig)
			tmp := t.TempDir()
			PureApiHome = filepath.Join(tmp, "pure-home")
			SetRuntimeAgentModeOverride(AgentModeCustom)

			stubBin := filepath.Join(tmp, "media_stub.sh")
			script := `#!/bin/sh
if [ "$1" = "--version" ]; then
  echo "1.5.24"
  exit 0
fi
while IFS= read -r line; do
  id=$(printf '%s\n' "$line" | sed -n 's/.*"id":\([0-9][0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":` + tc.newResult + `}\n' "$id"
      ;;
    *'"method":"session/set_config_option"'*)
      printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32602,"message":"Unknown model ID: gemini-4-carbon"}}\n' "$id"
      ;;
    *'"method":"session/close"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
      ;;
  esac
done
`
			if err := os.WriteFile(stubBin, []byte(script), 0755); err != nil {
				t.Fatalf("write stub: %v", err)
			}
			PatchedAgyBin = stubBin
			GlobalMediaRelay = newMediaRelayManager()
			gs := NewGatewayServer()
			defer gs.Close()

			sel := ModelSelection{Model: ModelOrDefault("gemini-4-carbon"), Tier: "medium"}
			msgs := []map[string]any{{"role": "user", "content": "describe this image"}}
			att := stagedMediaAttachment{
				mimeType: "image/png",
				filename: "sample.png",
				rawBytes: []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'},
			}
			_, err := gs.RunMediaRelayTurn(context.Background(), nil, nil, msgs, "sys", sel, []stagedMediaAttachment{att}, nil)
			if err == nil {
				t.Fatal("expected retryable 503 emptyModelCacheBootError")
			}
			var emptyErr *emptyModelCacheBootError
			if !errors.As(err, &emptyErr) {
				t.Fatalf("expected *emptyModelCacheBootError, got %T: %v", err, err)
			}
			var softErr *SoftError
			if !errors.As(err, &softErr) || softErr.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("expected HTTP 503 *SoftError, got %+v", softErr)
			}
			if GlobalMediaRelay.eng != nil && GlobalMediaRelay.eng.IsAlive() {
				t.Fatal("expected poisoned ws-media engine recycled immediately")
			}
		})
	}
}
