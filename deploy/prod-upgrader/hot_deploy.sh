#!/bin/sh
# Stage a verified gateway binary and execute release.sh under the host upgrade lock.
# By default, launches release.sh in an isolated transient systemd-run service unit
# (with FD 9 upgrade.lock handoff) when running as root on a systemd host, or falls
# back to setsid/nohup detached execution so an active session routed through the
# gateway itself never disconnects mid-cutover when the container restarts.
#
# Usage: hot_deploy.sh [--foreground] <release-name> <candidate-gateway-bin>
set -eu

foreground=0
if [ "${1:-}" = "--foreground" ]; then
  foreground=1
  shift
fi

if [ "$#" -ne 2 ]; then
  echo "usage: $0 [--foreground] <release-name> <candidate-gateway-bin>" >&2
  exit 2
fi

name=$1
cand_bin=$2

case "$name" in
  ""|.|..|-*|*/*|*[!A-Za-z0-9._-]*)
    echo "invalid release name: $name" >&2
    exit 2
    ;;
esac

if [ ! -f "$cand_bin" ] || [ ! -s "$cand_bin" ]; then
  echo "candidate gateway binary not found or empty: $cand_bin" >&2
  exit 2
fi

here=$(cd "$(dirname "$0")" && pwd -P)
if [ -n "${AGY_PROD_ROOT:-}" ]; then
  ROOT=$(cd "$AGY_PROD_ROOT" && pwd -P)
else
  ROOT=$(cd "$here/.." && pwd -P)
fi

if [ -f "$here/gateway_release.sh" ]; then
  src_release_sh="$here/gateway_release.sh"
elif [ -f "$ROOT/upgrader/gateway_release.sh" ]; then
  src_release_sh="$ROOT/upgrader/gateway_release.sh"
else
  echo "missing gateway_release.sh under $here or $ROOT/upgrader" >&2
  exit 1
fi

cand_abs=$(cd "$(dirname "$cand_bin")" && pwd -P)/$(basename "$cand_bin")

lock_dir="$ROOT/upgrader/state"
mkdir -p "$lock_dir"
chmod 700 "$lock_dir"
lock_file="$lock_dir/upgrade.lock"

exec 9>>"$lock_file"
if ! flock -n 9; then
  echo "another upgrade operation holds $lock_file" >&2
  exit 1
fi

release_dir="$ROOT/releases/$name"
if [ -e "$release_dir" ]; then
  echo "refusing to overwrite existing release directory: $release_dir" >&2
  exit 1
fi

use_systemd=0
if [ "$foreground" -eq 0 ]; then
  if [ "${AGY_HOT_DEPLOY_NO_SYSTEMD:-0}" = "1" ]; then
    use_systemd=0
  elif [ "${AGY_HOT_DEPLOY_FORCE_SYSTEMD:-0}" = "1" ]; then
    if ! command -v systemd-run >/dev/null 2>&1; then
      echo "AGY_HOT_DEPLOY_FORCE_SYSTEMD=1 requires systemd-run in PATH" >&2
      exit 1
    fi
    use_systemd=1
  elif [ "$(id -u)" -eq 0 ] \
    && [ -d "${AGY_SYSTEMD_RUN_DIR:-/run/systemd/system}" ] \
    && command -v systemd-run >/dev/null 2>&1 \
    && systemd-run --version >/dev/null 2>&1; then
    use_systemd=1
  else
    use_systemd=0
  fi
fi

mkdir -p "$release_dir/bin"
cp -p "$cand_abs" "$release_dir/bin/agy-acp-gateway"
chmod 0755 "$release_dir/bin/agy-acp-gateway"

gw_sha=$(sha256sum "$release_dir/bin/agy-acp-gateway" | cut -d ' ' -f1)
cand_manifest="$(dirname "$cand_abs")/manifest.json"

python3 -I - "$release_dir/manifest.json" "$cand_manifest" "$name" "$gw_sha" <<'PY'
import datetime as dt, json, os, pathlib, sys

dst = pathlib.Path(sys.argv[1])
src = pathlib.Path(sys.argv[2])
rel_name = sys.argv[3]
gw_sha = sys.argv[4]

doc = None
if src.is_file() and not src.is_symlink():
    try:
        loaded = json.loads(src.read_text(encoding="utf-8"))
        if isinstance(loaded, dict) and isinstance(loaded.get("artifacts"), dict) and loaded["artifacts"].get("gateway") == gw_sha:
            doc = loaded
    except Exception:
        doc = None

if doc is None:
    doc = {
        "schema": 2,
        "release": rel_name,
        "created_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "artifacts": {"gateway": gw_sha},
    }

tmp = dst.with_name(dst.name + f".tmp.{os.getpid()}")
fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
os.fchmod(fd, 0o600)
with os.fdopen(fd, "w", encoding="utf-8") as f:
    json.dump(doc, f, indent=2)
    f.write("\n")
os.replace(tmp, dst)
PY

cp -p "$src_release_sh" "$release_dir/release.sh"
chmod 0755 "$release_dir/release.sh"

log_file="$lock_dir/release-$name.log"
(umask 077 && : > "$log_file")
chmod 0600 "$log_file"

run_prio=""
if command -v nice >/dev/null 2>&1; then
  run_prio="nice -n 10"
fi
if command -v ionice >/dev/null 2>&1 && ionice -c2 -n4 true 2>/dev/null; then
  run_prio="${run_prio:+$run_prio }ionice -c2 -n4"
fi

if [ "$foreground" -eq 1 ]; then
  printf 'staged_dir=%s\nlog_file=%s\nmode=foreground\n' "$release_dir" "$log_file"
  rc=0
  # shellcheck disable=SC2086
  $run_prio /bin/sh "$release_dir/release.sh" >>"$log_file" 2>&1 || rc=$?
  if [ "$rc" -eq 0 ]; then
    exit 0
  fi
  cat "$log_file" >&2 || true
  exit "$rc"
fi

if [ "$use_systemd" -eq 1 ]; then
  unit_slug=$(printf '%.160s' "$name")
  unit_name="agy-hotdeploy-${unit_slug}-$$"
  exec 9>&-
  set -- \
    --quiet \
    --no-ask-password \
    --collect \
    --unit="$unit_name" \
    --working-directory="$ROOT" \
    -p "Nice=10" \
    -p "CPUQuota=85%" \
    -p "IOSchedulingClass=best-effort" \
    -p "StandardOutput=append:$log_file" \
    -p "StandardError=append:$log_file" \
    --setenv="AGY_PROD_ROOT=$ROOT"
  if [ -n "${AGY_GW_PORT:-}" ]; then
    set -- "$@" --setenv="AGY_GW_PORT=$AGY_GW_PORT"
  fi
  if [ -n "${AGY_DASH_PORT:-}" ]; then
    set -- "$@" --setenv="AGY_DASH_PORT=$AGY_DASH_PORT"
  fi
  if [ -n "${AGY_PROD_CONTAINER:-}" ]; then
    set -- "$@" --setenv="AGY_PROD_CONTAINER=$AGY_PROD_CONTAINER"
  fi
  if [ -n "${PATH:-}" ]; then
    set -- "$@" --setenv="PATH=$PATH"
  fi
  set -- "$@" \
    /bin/sh -c 'exec 9>>"$1"; if ! flock -n 9; then printf "%s\n" NOT_STARTED >"$3"; echo "another upgrade operation holds $1" >&2; exit 1; fi; exec /bin/sh "$2"' \
    sh "$lock_file" "$release_dir/release.sh" "$release_dir/result"
  systemd-run "$@" >/dev/null
  printf 'staged_dir=%s\nlog_file=%s\nunit=%s\nmode=systemd-run\n' "$release_dir" "$log_file" "$unit_name"
  exit 0
fi

if command -v setsid >/dev/null 2>&1; then
  # shellcheck disable=SC2086
  setsid nohup $run_prio /bin/sh "$release_dir/release.sh" >>"$log_file" 2>&1 </dev/null &
else
  # shellcheck disable=SC2086
  nohup $run_prio /bin/sh "$release_dir/release.sh" >>"$log_file" 2>&1 </dev/null &
fi
bg_pid=$!
exec 9>&-
printf 'staged_dir=%s\nlog_file=%s\npid=%s\nmode=detached\n' "$release_dir" "$log_file" "$bg_pid"
