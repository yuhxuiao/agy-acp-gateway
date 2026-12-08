package main

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestW107_ImageGenEmptyOptionsWithCurrentValueAndPartialCatalogRecycles503(t *testing.T) {
	origHome := PureApiHome
	origBin := PatchedAgyBin
	origImg := GlobalImageGen
	origOverride := GetRuntimeAgentModeOverride()
	origDelay := modelPinColdStartRetryDelay
	modelPinColdStartRetryDelay = time.Millisecond
	t.Cleanup(func() {
		modelPinColdStartRetryDelay = origDelay
		if GlobalImageGen != nil && GlobalImageGen != origImg {
			GlobalImageGen.Stop()
		}
		GlobalImageGen = origImg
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
			newResult: `{"sessionId":"00000000-0000-4000-8000-000000010731","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[]}]}`,
		},
		{
			name:      "partial_catalog_missing_hydrogen",
			newResult: `{"sessionId":"00000000-0000-4000-8000-000000010732","configOptions":[{"id":"model","currentValue":"gemini-4-carbon","options":[{"value":"gemini-4-carbon"}]}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			PureApiHome = filepath.Join(tmp, "pure-home")
			SetRuntimeAgentModeOverride(AgentModeCustom)

			stubBin := filepath.Join(tmp, "imagegen_stub.sh")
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
      printf '{"jsonrpc":"2.0","id":%s,"error":{"code":-32602,"message":"Unknown model ID: gemini-4-hydrogen"}}\n' "$id"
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
			GlobalImageGen = newImageGenManager()

			_, imgErr := GlobalImageGen.generateOne(context.Background(), "a blue teapot", "teapot", "1:1", nil, "jpeg")
			if imgErr == nil {
				t.Fatal("expected retryable 503 imageGenError")
			}
			if imgErr.StatusCode != http.StatusServiceUnavailable || imgErr.ErrCode != "engine_empty_model_cache_recycle" {
				t.Fatalf("expected HTTP 503 engine_empty_model_cache_recycle, got %+v", imgErr)
			}
			if GlobalImageGen.IsWarm() {
				t.Fatal("expected poisoned ws-imagegen engine recycled immediately")
			}
		})
	}
}
