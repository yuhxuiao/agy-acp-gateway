#!/usr/bin/env bash
set -euo pipefail

# Single source of truth for offline, race, Python, shell, and UI style release gates.
# Invoked identically by .github/workflows/release.yml and local pre-release / git hooks.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# Ensure local Go toolchain is discoverable in non-interactive shells without hardcoding user paths.
if ! command -v go >/dev/null 2>&1 && [[ -x "${HOME:-}/.local/go/bin/go" ]]; then
  export PATH="${HOME}/.local/go/bin:${PATH}"
fi

MODE="full"
FIX_FMT=0
CROSS_COMPILE=0

for arg in "$@"; do
  case "$arg" in
    --fast)
      MODE="fast"
      ;;
    --fix-fmt)
      FIX_FMT=1
      ;;
    --cross-compile)
      CROSS_COMPILE=1
      ;;
    -h|--help)
      cat <<'USAGE'
Usage: scripts/verify_release_gates.sh [--fast] [--fix-fmt] [--cross-compile]
  --fast           Run quick pre-push checks (gofmt, go vet, shell syntax, UI style, hygiene test)
  --fix-fmt        Run gofmt -w before checking formatting (local convenience only; never use in CI)
  --cross-compile  Also verify 4-target static CGO_ENABLED=0 release cross-compilation
USAGE
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 2
      ;;
  esac
done

echo "==> [1/5] Go formatting check (gofmt)"
if [[ "$FIX_FMT" -eq 1 ]]; then
  (cd go-gateway && gofmt -w .)
fi
unformatted="$(cd go-gateway && gofmt -l .)"
if [[ -n "$unformatted" ]]; then
  echo "Unformatted Go files:" >&2
  printf '%s\n' "$unformatted" >&2
  echo "--- gofmt diff ---" >&2
  (cd go-gateway && gofmt -d .) >&2
  echo "Run: (cd go-gateway && gofmt -w .)" >&2
  exit 1
fi

echo "==> [2/5] Go vet (CGO_ENABLED=0)"
(
  cd go-gateway
  CGO_ENABLED=0 go vet ./... ./testdata/fakeacp/...
)

echo "==> [3/5] Shell syntax checks (bash -n / sh -n)"
bash -n \
  scripts/gw.sh \
  scripts/agy-upgrade.sh \
  scripts/verify_release_gates.sh \
  deploy/prod-upgrader/gateway_release.sh \
  deploy/prod-upgrader/hot_deploy.sh \
  deploy/prod-upgrader/bundle.sh \
  deploy/prod-upgrader/install.sh
sh -n \
  deploy/prod-upgrader/gateway_release.sh \
  deploy/prod-upgrader/hot_deploy.sh \
  deploy/prod-upgrader/bundle.sh \
  deploy/prod-upgrader/install.sh

echo "==> [4/5] Dashboard UI style gate (zero em/en-dash, zero emoji)"
python3 - <<'PY'
import pathlib
import re
import sys

dash = pathlib.Path("go-gateway/webui/dashboard.html")
text = dash.read_text(encoding="utf-8")
emoji_re = re.compile("[\U0001F300-\U0001FAFF☀-⛿✀-➿]")
errors = []
for idx, line in enumerate(text.splitlines(), 1):
    if "—" in line or "–" in line:
        errors.append(f"line {idx}: forbidden em/en-dash")
    found = emoji_re.findall(line)
    if found:
        errors.append(f"line {idx}: forbidden emoji {found}")
if errors:
    print("Dashboard UI style gate failed:", file=sys.stderr)
    for err in errors[:20]:
        print("  " + err, file=sys.stderr)
    sys.exit(1)
PY

echo "==> [4b/5] AGY CLI flag contract gate (--disable-telemetry only on agy acp)"
python3 - <<'PY'
import pathlib
import re
import shutil
import subprocess
import sys

root = pathlib.Path("go-gateway")
bad = []
for path in sorted(root.rglob("*.go")):
    if path.name.endswith("_test.go") or "testdata" in path.parts:
        continue
    text = path.read_text(encoding="utf-8")
    for idx, line in enumerate(text.splitlines(), 1):
        if "--disable-telemetry" in line and path.name != "acp_engine.go":
            bad.append(f"{path}:{idx}: {line.strip()}")
if bad:
    print("CLI flag contract gate failed: --disable-telemetry is only supported on `agy acp`, not root `agy` commands:", file=sys.stderr)
    for item in bad:
        print("  " + item, file=sys.stderr)
    sys.exit(1)

agy_bin = shutil.which("agy")
if agy_bin:
    root_help = subprocess.run([agy_bin, "--help"], capture_output=True, text=True, timeout=10)
    acp_help = subprocess.run([agy_bin, "acp", "--help"], capture_output=True, text=True, timeout=10)
    root_out = (root_help.stdout or "") + "\n" + (root_help.stderr or "")
    acp_out = (acp_help.stdout or "") + "\n" + (acp_help.stderr or "")
    if "--disable-telemetry" in root_out:
        print("Note: local agy root --help unexpectedly lists --disable-telemetry")
    if acp_help.returncode == 0 and "--disable-telemetry" not in acp_out:
        print(f"CLI flag contract gate failed: `{agy_bin} acp --help` missing --disable-telemetry", file=sys.stderr)
        sys.exit(1)
PY

if [[ "$MODE" == "fast" ]]; then
  echo "==> [5/5] Public hygiene & config parity fast check"
  python3 -W error -m unittest scripts.test_e2e_protocol_and_security -v
  echo "PASS: fast release gates succeeded."
  exit 0
fi

echo "==> [5/5] Full Go race tests & Python unit suites"
(
  cd go-gateway
  go test -race -count=1 -timeout 20m ./... ./testdata/fakeacp/...
)
python3 -W error -m unittest discover -s scripts -p "test_*.py" -v
python3 -W error -m unittest discover -s deploy/prod-upgrader -p "test_*.py" -v

if [[ "$CROSS_COMPILE" -eq 1 ]]; then
  echo "==> [extra] 4-target static cross-compile verification"
  tmp_dist="$(mktemp -d)"
  trap 'rm -rf "$tmp_dist"' EXIT
  for entry in "linux amd64" "linux arm64" "darwin amd64" "darwin arm64"; do
    read -r goos goarch <<< "$entry"
    echo "    building ${goos}/${goarch}..."
    (
      cd go-gateway
      CGO_ENABLED=0 GOOS="$goos" GOARCH="$goarch" \
        go build -trimpath -ldflags="-s -w" -o "${tmp_dist}/agy-acp-gateway-${goos}-${goarch}" .
    )
  done
fi

echo "PASS: all release gates succeeded."
