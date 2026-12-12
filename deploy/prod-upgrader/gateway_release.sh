#!/bin/sh
# Gateway update release (U3), run by the host agent after a dashboard approval.
#
# Staging (operator, after the local candidate passed its gates):
#   mkdir -p releases/<name>/bin
#   upload bin/agy-acp-gateway and the candidate manifest.json into releases/<name>/
#   cp upgrader/gateway_release.sh releases/<name>/release.sh && touch releases/<name>/READY
# The next check run offers it on the dashboard; nothing changes until it is approved.
#
# Keeps agy as is (data/agy/current). Stops the container for ~20 s, swaps the image and the
# gateway binary, verifies, and restores the previous image and binary on any failure.
set -eu
orig_release_dir=$(dirname "$0")
release_dir=$(cd "$orig_release_dir" && pwd -P)
name=$(basename "$release_dir")
if [ -n "${AGY_PROD_ROOT:-}" ]; then
  ROOT=$(cd "$AGY_PROD_ROOT" && pwd -P)
else
  ROOT=$(cd "$release_dir/../.." && pwd -P)
fi
cd "$ROOT"
case "$release_dir" in
  "$ROOT"/releases/*) ;;
  *) echo "unexpected release dir" >&2; exit 2 ;;
esac
GW_PORT=${AGY_GW_PORT:-${GW_PORT:-18890}}
DASH_PORT=${AGY_DASH_PORT:-${DASH_PORT:-18891}}
CONTAINER=${AGY_PROD_CONTAINER:-agy-acp-gateway}
GW_SHA=$(python3 -I -c 'import json,sys; print(json.load(open(sys.argv[1]))["artifacts"]["gateway"])' "$release_dir/manifest.json")
gw_sha12=$(printf '%.12s' "$GW_SHA")
built_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
image="agy-acp-gateway:gw-$name"
sha_image="agy-acp-gateway:gw-$gw_sha12"
rollback_image="agy-acp-gateway:rollback-$name"
prev_image_id=""
changed=0
rollback() {
  result=$?
  set +e
  if [ "$result" -ne 0 ] && [ "$changed" -eq 1 ]; then
    echo "Release check failed; restoring previous image and gateway binary" >&2
    docker compose stop -t 20 "$CONTAINER" || true
    rb_ok=1
    case "${prev_image_id:-}" in
      ""|"agy-acp-gateway:local") restore_ref=${rollback_image:-} ;;
      *) restore_ref=$prev_image_id ;;
    esac
    tag_ok=0
    if [ -n "$restore_ref" ] && docker image inspect "$restore_ref" >/dev/null 2>&1; then
      if docker image tag "$restore_ref" agy-acp-gateway:local; then
        tag_ok=1
      fi
    fi
    if [ "$tag_ok" -eq 0 ] && [ -n "${rollback_image:-}" ] && [ "$rollback_image" != "$restore_ref" ] && docker image inspect "$rollback_image" >/dev/null 2>&1; then
      if docker image tag "$rollback_image" agy-acp-gateway:local; then
        tag_ok=1
      fi
    fi
    if [ "$tag_ok" -eq 0 ]; then
      echo "Rollback warning: previous image tag unavailable ($restore_ref / ${rollback_image:-})" >&2
      rb_ok=0
    fi
    if [ -f "$release_dir/previous-gateway" ]; then
      if mkdir -p bin && cp -p "$release_dir/previous-gateway" bin/agy-acp-gateway.rollback && mv bin/agy-acp-gateway.rollback bin/agy-acp-gateway; then
        :
      else
        echo "Rollback warning: failed to restore host bin/agy-acp-gateway" >&2
        rm -f bin/agy-acp-gateway.rollback
        rb_ok=0
      fi
    else
      echo "Rollback notice: $release_dir/previous-gateway absent; removing candidate host binary" >&2
      rm -f bin/agy-acp-gateway bin/agy-acp-gateway.install bin/agy-acp-gateway.rollback
    fi
    up_ok=0
    if docker compose up -d --no-build --force-recreate "$CONTAINER"; then
      up_ok=1
    else
      echo "Rollback error: docker compose up failed for $CONTAINER" >&2
      rb_ok=0
    fi
    rb_ready=0
    if [ "$up_ok" -eq 1 ]; then
      rb_wait=${AGY_ROLLBACK_HEALTH_WAIT:-20}
      case "$rb_wait" in
        ''|*[!0-9]*) rb_wait=20 ;;
      esac
      [ "$rb_wait" -ge 1 ] || rb_wait=1
      n=1
      while [ "$n" -le "$rb_wait" ]; do
        if curl -fsS --max-time 2 "http://127.0.0.1:${GW_PORT}/healthz" >/dev/null 2>&1; then
          rb_ready=1
          break
        fi
        if [ "$n" -lt "$rb_wait" ]; then
          sleep 1
        fi
        n=$((n + 1))
      done
      if [ "$rb_ready" -ne 1 ]; then
        echo "Rollback error: $CONTAINER healthz failed on :${GW_PORT} after ${rb_wait}s" >&2
        rb_ok=0
      fi
    fi
    if [ "$rb_ok" -eq 1 ] && [ "$up_ok" -eq 1 ] && [ "$rb_ready" -eq 1 ]; then
      printf '%s\n' ROLLED_BACK > "$release_dir/result"
    else
      printf '%s\n' ROLLBACK_FAILED > "$release_dir/result"
    fi
  elif [ "$result" -ne 0 ]; then
    printf '%s\n' NOT_STARTED > "$release_dir/result"
  fi
  rm -f "$release_dir/bin/agy-acp-900k"
  exit "$result"
}
trap rollback EXIT

# Offline pre-release account health gate: inspect persistent tos-tripped & verify-required markers
# across primary (data/*) and child accounts (data/accounts/<id>/*).
python3 -I - data <<'PY'
import json, pathlib, re, sys

data_dir = pathlib.Path(sys.argv[1])
p = data_dir / "accounts.json"
prim_tos = (data_dir / "tos-tripped").exists()
prim_verify = (data_dir / "verify-required").exists() or (data_dir / "runtime" / "verify-required").exists()

if not p.is_file() or p.is_symlink():
    if prim_tos:
        sys.stderr.write("data/tos-tripped exists in single-primary mode; refusing release\n")
        raise SystemExit(1)
    if prim_verify:
        sys.stderr.write("ALERT: data/verify-required exists in single-primary mode; refusing release until verified\n")
        raise SystemExit(1)
    raise SystemExit(0)

try:
    raw = json.loads(p.read_text(encoding="utf-8"))
    accs = raw.get("accounts") if isinstance(raw, dict) else None
except Exception:
    accs = None

if not isinstance(accs, list) or not accs:
    if prim_tos:
        sys.stderr.write("data/tos-tripped exists and accounts.json has no accounts; refusing release\n")
        raise SystemExit(1)
    if prim_verify:
        sys.stderr.write("ALERT: data/verify-required exists and accounts.json has no accounts; refusing release\n")
        raise SystemExit(1)
    raise SystemExit(0)

valid_id_re = re.compile(r"^[a-z0-9][a-z0-9_-]{0,47}$")
primary_enabled = False
healthy_enabled_children = 0
healthy_enabled_total = 0
enabled_tos_children = []
verify_flagged = []

for a in accs:
    if not isinstance(a, dict):
        continue
    aid = str(a.get("id") or "").strip().lower()
    en = bool(a.get("enabled", True)) and str(a.get("schedState") or "active").strip().lower() != "disabled"
    if a.get("primary"):
        primary_enabled = en
        if prim_verify:
            verify_flagged.append((aid or "primary", en))
        if en and not prim_tos and not prim_verify:
            healthy_enabled_total += 1
    else:
        if not valid_id_re.fullmatch(aid):
            continue
        adir = data_dir / "accounts" / aid
        c_tos = (adir / "tos-tripped").exists() or (adir / "runtime" / "tos-tripped").exists()
        c_ver = (adir / "verify-required").exists() or (adir / "runtime" / "verify-required").exists()
        if c_ver:
            verify_flagged.append((aid, en))
        if en:
            if c_tos:
                enabled_tos_children.append(aid)
            elif not c_ver:
                healthy_enabled_children += 1
                healthy_enabled_total += 1

for vid, ven in verify_flagged:
    state_note = "enabled, will boot hard-blocked" if ven else "disabled"
    sys.stderr.write(f"warning: account {vid!r} carries persistent verify-required marker ({state_note})\n")

if prim_tos:
    if primary_enabled or healthy_enabled_children == 0:
        sys.stderr.write("data/tos-tripped exists with enabled primary or no healthy enabled child accounts; refusing release\n")
        raise SystemExit(1)
    sys.stderr.write(f"notice: ignoring primary data/tos-tripped (primary disabled, {healthy_enabled_children} healthy child account(s) enabled)\n")

if enabled_tos_children:
    sys.stderr.write(f"ALERT: enabled child account(s) carry persistent tos-tripped marker ({', '.join(enabled_tos_children)}); refusing release\n")
    raise SystemExit(1)

enabled_verify_ids = [vid for vid, ven in verify_flagged if ven]
if len(enabled_verify_ids) >= 2:
    sys.stderr.write(f"ALERT: {len(enabled_verify_ids)} enabled accounts carry persistent verify-required markers ({', '.join(enabled_verify_ids)}); refusing release (pool halt threshold)\n")
    raise SystemExit(1)

if enabled_verify_ids and healthy_enabled_total == 0:
    sys.stderr.write(f"ALERT: all enabled account(s) carry persistent verify-required markers ({', '.join(enabled_verify_ids)}); refusing release\n")
    raise SystemExit(1)
PY

test -L data/agy/current
test "$(sha256sum "$release_dir/bin/agy-acp-gateway" | cut -d ' ' -f1)" = "$GW_SHA"

# Capture and pre-tag the live container's image BEFORE building so rollback never depends on a mutable :local tag.
raw_prev_img=$(docker inspect -f '{{.Image}}' "$CONTAINER" 2>/dev/null || true)
raw_prev_img=$(printf '%s' "$raw_prev_img" | tr -d '\r\n')
case "$raw_prev_img" in
  ""|*" "*|*"="*) prev_image_id="agy-acp-gateway:local" ;;
  *) prev_image_id=$raw_prev_img ;;
esac
prev_gw_sha=""
if [ -f bin/agy-acp-gateway ]; then
  prev_gw_sha=$(sha256sum bin/agy-acp-gateway | cut -d ' ' -f1)
else
  prev_gw_sha=$(docker exec "$CONTAINER" sha256sum /app/bin/agy-acp-gateway 2>/dev/null | cut -d ' ' -f1 || true)
fi
if [ -n "$prev_gw_sha" ]; then
  prev_sha12=$(printf '%.12s' "$prev_gw_sha")
else
  prev_gw_sha="unknown"
  prev_sha12="unknown"
fi
prev_sha_image="agy-acp-gateway:prev-gw-${prev_sha12}"
docker image tag "$prev_image_id" "$rollback_image"
docker image tag "$prev_image_id" "$prev_sha_image"
if [ -f "$release_dir/previous-gateway" ]; then
  existing_prev_sha12=$(sha256sum "$release_dir/previous-gateway" | cut -d ' ' -f1 | cut -c1-12)
  if [ -n "$existing_prev_sha12" ] && [ ! -f "$release_dir/previous-gateway.${existing_prev_sha12}" ]; then
    cp -p "$release_dir/previous-gateway" "$release_dir/previous-gateway.${existing_prev_sha12}"
  fi
  if [ -f bin/agy-acp-gateway ] && [ ! -f "$release_dir/previous-gateway.${prev_sha12}" ]; then
    cp -p bin/agy-acp-gateway "$release_dir/previous-gateway.${prev_sha12}"
  fi
fi
if [ -f bin/agy-acp-gateway ]; then
  cp -p bin/agy-acp-gateway "$release_dir/previous-gateway"
fi
python3 -I - "$release_dir/previous-image.json" "$CONTAINER" "$prev_image_id" "$prev_gw_sha" "$prev_sha12" "$rollback_image" "$prev_sha_image" "$built_at" <<'PY'
import json, os, pathlib, sys
p = pathlib.Path(sys.argv[1])
doc = {
    "container": sys.argv[2],
    "image_id": sys.argv[3],
    "gateway_sha256": sys.argv[4],
    "gateway_sha12": sys.argv[5],
    "rollback_tag": sys.argv[6],
    "prev_gw_tag": sys.argv[7],
    "recorded_at": sys.argv[8],
}
tmp = p.with_name(p.name + f".tmp.{os.getpid()}")
fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
os.fchmod(fd, 0o600)
with os.fdopen(fd, "w", encoding="utf-8") as f:
    json.dump(doc, f, indent=2)
    f.write("\n")
os.replace(tmp, p)
PY

# Build the image next to the release (agy in the image is only the fallback; the container
# runs data/agy/current).
cp -p Dockerfile "$release_dir/Dockerfile"
if [ -f data/agy/current/agy-acp-900k ]; then
  cp -p data/agy/current/agy-acp-900k "$release_dir/bin/agy-acp-900k"
elif [ -f bin/agy-acp-900k ]; then
  cp -p bin/agy-acp-900k "$release_dir/bin/agy-acp-900k"
else
  echo "missing agy-acp-900k in data/agy/current and bin/" >&2
  exit 1
fi
docker build -q \
  --build-arg "AGY_GW_SHA256=$GW_SHA" \
  --build-arg "AGY_RELEASE_NAME=$name" \
  --build-arg "AGY_BUILT_AT=$built_at" \
  -t "$image" \
  "$release_dir" >/dev/null
rm -f "$release_dir/bin/agy-acp-900k"
docker image tag "$image" "$sha_image"
test "$(docker run --rm --network none --entrypoint sha256sum "$image" /app/bin/agy-acp-gateway | cut -d ' ' -f1)" = "$GW_SHA"

changed=1
docker compose stop -t 20 "$CONTAINER"
mkdir -p bin
cp -p "$release_dir/bin/agy-acp-gateway" bin/agy-acp-gateway.install
mv bin/agy-acp-gateway.install bin/agy-acp-gateway
docker image tag "$image" agy-acp-gateway:local
docker compose up -d --no-build --force-recreate "$CONTAINER"
ready=0
for n in $(seq 1 40); do
  if curl -fsS --max-time 2 "http://127.0.0.1:${GW_PORT}/healthz" >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
test "$ready" -eq 1

auth_enabled=$(docker exec "$CONTAINER" sh -c '
  k=""
  if [ -n "${AGY_API_KEYS:-}" ]; then
    k=$(printf "%s\n" "$AGY_API_KEYS" | tr "," "\n" | sed "s/^[[:space:]]*//;s/[[:space:]]*$//" | grep -v "^$" | grep -v "^#" | head -n 1 || true)
  fi
  if [ -z "$k" ] && [ -n "${AGY_API_KEYS_FILE:-}" ] && [ -r "$AGY_API_KEYS_FILE" ]; then
    k=$(sed "s/^[[:space:]]*//;s/[[:space:]]*$//" "$AGY_API_KEYS_FILE" | grep -v "^$" | grep -v "^#" | head -n 1 || true)
  fi
  if [ -n "$k" ]; then printf "1"; else printf "0"; fi
')
if [ "$auth_enabled" = "1" ]; then
  test "$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 "http://127.0.0.1:${GW_PORT}/v1/models")" = 401
  test "$(curl -sS -o /dev/null -w '%{http_code}' --max-time 5 "http://127.0.0.1:${GW_PORT}/v1beta/models")" = 401
fi
test "$(docker exec "$CONTAINER" sha256sum /app/bin/agy-acp-gateway | cut -d ' ' -f1)" = "$GW_SHA"

docker exec -e HOST_GW_PORT="$GW_PORT" -e HOST_DASH_PORT="$DASH_PORT" "$CONTAINER" sh -ec '
  trim_one() {
    printf "%s\n" "$1" | tr -d "\r" | sed "s/^[[:space:]]*//;s/[[:space:]]*$//" | head -n 1
  }
  key=""
  if [ -n "${AGY_API_KEYS:-}" ]; then
    key=$(printf "%s\n" "$AGY_API_KEYS" | tr "," "\n" | tr -d "\r" | sed "s/^[[:space:]]*//;s/[[:space:]]*$//" | grep -v "^$" | grep -v "^#" | head -n 1 || true)
  fi
  keys_file=$(trim_one "${AGY_API_KEYS_FILE:-}")
  if [ -z "$key" ] && [ -n "$keys_file" ] && [ -r "$keys_file" ]; then
    key=$(tr -d "\r" < "$keys_file" | sed "s/^[[:space:]]*//;s/[[:space:]]*$//" | grep -v "^$" | grep -v "^#" | head -n 1 || true)
  fi
  pw_env=$(trim_one "${AGY_DASHBOARD_PASSWORD:-}")
  pw_file=$(trim_one "${AGY_DASHBOARD_PASSWORD_FILE:-}")
  dash_pw_configured=0
  if [ -n "$pw_env" ] || [ -n "$pw_file" ]; then
    dash_pw_configured=1
  fi
  dash_auth_configured=0
  if [ "$dash_pw_configured" -eq 1 ] || [ -n "$key" ] || [ -n "$keys_file" ]; then
    dash_auth_configured=1
  fi
  dash_key=""
  if [ -n "$pw_env" ]; then
    case "$pw_env" in
      [Ss][Hh][Aa]256:*) ;;
      *) dash_key="$pw_env" ;;
    esac
  fi
  if [ -z "$dash_key" ] && [ -n "$pw_file" ] && [ -r "$pw_file" ] && [ ! -d "$pw_file" ]; then
    while IFS= read -r raw_line || [ -n "$raw_line" ]; do
      line=$(trim_one "$raw_line")
      case "$line" in
        ""|\#*|[Ss][Hh][Aa]256:*) continue ;;
        *) dash_key="$line"; break ;;
      esac
    done < "$pw_file"
  fi
  if [ -z "$dash_key" ]; then
    pf="${AGY_UPGRADE_DIR:-$(dirname "${AGY_STATE_DB:-/data/gateway.db}")/upgrade}/probe.token"
    if [ -f "$pf" ] && [ ! -L "$pf" ] && [ -r "$pf" ]; then
      ptok=$(tr -d "\r" < "$pf" | sed "s/^[[:space:]]*//;s/[[:space:]]*$//" | grep -v "^$" || true)
      case "$ptok" in
        *[[:space:]]*) ;;
        agy-probe-*) dash_key="$ptok" ;;
      esac
    fi
  fi
  if [ -z "$dash_key" ] && [ "$dash_pw_configured" -eq 0 ]; then
    dash_key="$key"
  fi
  gw_port=${AGY_GW_PORT:-${GW_PORT:-$HOST_GW_PORT}}
  dash_port=${AGY_DASH_PORT:-${DASH_PORT:-$HOST_DASH_PORT}}
  api_get() {
    hdr=$1; url=$2; tmo=$3; cred=$4
    if [ -n "$cred" ]; then
      curl -fsS --max-time "$tmo" "$url" -H "$hdr: $cred"
    else
      curl -fsS --max-time "$tmo" "$url"
    fi
  }
  if [ "$dash_auth_configured" -eq 1 ]; then
    test "$(curl -sS -o /dev/null -w "%{http_code}" --max-time 5 "http://127.0.0.1:${dash_port}/api/upgrade")" = 401
  fi
  api_get "x-api-key" "http://127.0.0.1:${gw_port}/v1/models" 10 "$key" | grep -q "\"gemini-"
  api_get "x-goog-api-key" "http://127.0.0.1:${gw_port}/v1beta/models" 10 "$key" | grep -q "\"models/gemini-"
  api_get "x-api-key" "http://127.0.0.1:${dash_port}/api/dashboard" 30 "$dash_key" | grep -q "\"geminiPool\""
  if [ "$dash_auth_configured" -eq 1 ]; then
    api_get "x-api-key" "http://127.0.0.1:${dash_port}/api/upgrade" 10 "$dash_key" | grep -q "\"enabled\":true"
  else
    api_get "x-api-key" "http://127.0.0.1:${dash_port}/api/upgrade" 10 "$dash_key" | grep -q "\"enabled\":"
  fi
'

smoke_rc=0
python3 -I - "$release_dir" "$GW_PORT" "$CONTAINER" <<'PY' || smoke_rc=$?
import contextlib, json, pathlib, re, subprocess, sys, time, urllib.error, urllib.request

QUOTA_CODES = {
    "rate_limit_error",
    "pool_cooldown",
    "pool-cooldown",
    "pool-monitor-tripped",
    "pool_monitor_tripped",
    "resource_exhausted",
}

def resolve_gateway_key(container):
    cmd = (
        'if [ -n "${AGY_API_KEYS:-}" ]; then printf "%s\\n" "$AGY_API_KEYS" | tr "," "\\n"; fi; '
        'if [ -n "${AGY_API_KEYS_FILE:-}" ] && [ -r "$AGY_API_KEYS_FILE" ]; then cat "$AGY_API_KEYS_FILE"; fi'
    )
    raw = subprocess.check_output(["docker", "exec", container, "sh", "-c", cmd], text=True)
    for line in raw.splitlines():
        s = line.strip()
        if s and not s.startswith("#"):
            return s
    return ""

def parse_err_code(body_text):
    try:
        obj = json.loads(body_text)
    except Exception:
        obj = None
    if isinstance(obj, dict):
        err = obj.get("error")
        if isinstance(err, dict):
            for k in ("code", "type", "status"):
                v = err.get(k)
                if isinstance(v, str) and v.strip():
                    return v.strip().lower()
        elif isinstance(err, str) and err.strip():
            return err.strip().lower()
        for k in ("code", "type", "status"):
            v = obj.get(k)
            if isinstance(v, str) and v.strip() and v.strip().lower() != "error":
                return v.strip().lower()
    return ""

key = resolve_gateway_key(sys.argv[3])
gw_port = int(sys.argv[2])
body = {
    "model": "gemini-4-hydrogen-low",
    "max_tokens": 12,
    "system": "Reply briefly. Do not use any tools.",
    "messages": [{"role": "user", "content": "Reply with exactly: OK"}],
}
headers = {"Content-Type": "application/json", "x-session-id": f"prod-probe-release-smoke-{time.time_ns()}"}
if key:
    headers["x-api-key"] = key
req = urllib.request.Request(f"http://127.0.0.1:{gw_port}/v1/messages", data=json.dumps(body).encode(), headers=headers)
t0 = time.monotonic()
p = pathlib.Path(sys.argv[1]) / "production-smoke.json"
try:
    with urllib.request.urlopen(req, timeout=120) as r:
        data = json.load(r)
        status = r.status
except urllib.error.HTTPError as exc:
    err_body = ""
    with contextlib.closing(exc), contextlib.suppress(Exception):
        err_body = exc.read(512).decode("utf-8", "replace")
    err_code = parse_err_code(err_body)
    is_quota = exc.code == 429 or err_code in QUOTA_CODES
    out = {
        "ok": is_quota,
        "quota_deferred": is_quota,
        "model": "gemini-4-hydrogen-low",
        "generation_requests": 1,
        "http_status": exc.code,
        "error_code": err_code,
        "detail": err_body[:200],
        "elapsed_seconds": round(time.monotonic() - t0, 2),
    }
    p.write_text(json.dumps(out, indent=2) + "\n")
    p.chmod(0o600)
    print(json.dumps(out))
    raise SystemExit(42 if is_quota else 1)

text = "".join(x.get("text", "") for x in data.get("content", []) if isinstance(x, dict) and x.get("type") == "text")
ok = status == 200 and data.get("stop_reason") == "end_turn" and bool(re.fullmatch(r"\s*OK[.!]?\s*", text, re.I))
out = {
    "ok": ok,
    "quota_deferred": False,
    "model": "gemini-4-hydrogen-low",
    "generation_requests": 1,
    "http_status": status,
    "stop_reason": data.get("stop_reason"),
    "elapsed_seconds": round(time.monotonic() - t0, 2),
}
p.write_text(json.dumps(out, indent=2) + "\n")
p.chmod(0o600)
print(json.dumps(out))
if not ok:
    raise SystemExit(1)
PY

if [ "$smoke_rc" -eq 0 ]; then
  printf '%s\n' DEPLOYED_AND_VERIFIED > "$release_dir/result"
elif [ "$smoke_rc" -eq 42 ]; then
  printf '%s\n' DEPLOYED_QUOTA_DEFERRED > "$release_dir/result"
else
  exit "$smoke_rc"
fi
changed=0
# Best-effort post-cutover GC: prune old releases/* and old agy-acp-gateway:* rollback tags keeping newest 3 anchors.
python3 -I - "$ROOT/releases" "$release_dir" "$CONTAINER" "$image" "$sha_image" "$rollback_image" "$prev_sha_image" <<'PY' || true
import os, pathlib, shutil, subprocess, sys

releases_dir = pathlib.Path(sys.argv[1])
current_rel = pathlib.Path(sys.argv[2]).resolve()
container = sys.argv[3]
live_tags = {
    "agy-acp-gateway:local",
    sys.argv[4],
    sys.argv[5],
}
rollback_protected_tags = {
    sys.argv[6],
    sys.argv[7],
}
protected_tags = live_tags | rollback_protected_tags
keep = max(1, int(os.environ.get("AGY_RELEASE_KEEP", "3") or "3"))

# 1. Prune old releases/* directories (keep newest `keep`, always protecting current_rel and staged READY dirs).
if not releases_dir.is_symlink() and releases_dir.is_dir():
    rel_root = releases_dir.resolve()
    entries = []
    for d in releases_dir.iterdir():
        if d.is_symlink() or not d.is_dir():
            continue
        try:
            resolved = d.resolve()
            if resolved.parent != rel_root:
                continue
            mtime = d.lstat().st_mtime
        except OSError:
            continue
        entries.append((mtime, d.name, d, resolved))
    entries.sort(reverse=True)
    for idx, (_mtime, _name, d, resolved) in enumerate(entries):
        if idx < keep or resolved == current_rel:
            continue
        if (d / "READY").exists():
            continue
        shutil.rmtree(d, ignore_errors=True)

# 2. Prune old agy-acp-gateway:* rollback/release image tags keeping newest `keep` rollback anchor image IDs.
# NEVER delete the currently running image or agy-acp-gateway:local!
insp = subprocess.run(
    ["docker", "inspect", "-f", "{{.Image}}", container],
    capture_output=True, text=True, timeout=15,
)
running_img = insp.stdout.strip() if insp.returncode == 0 else ""
if not running_img or any(ch in running_img for ch in (" ", "\t", "\n", "\r", "=")):
    raise SystemExit(0)

ls_res = subprocess.run(
    ["docker", "image", "ls", "--no-trunc", "agy-acp-gateway", "--format", "{{.Repository}}:{{.Tag}}\t{{.ID}}"],
    capture_output=True, text=True, timeout=30,
)
if ls_res.returncode != 0 or not ls_res.stdout.strip():
    raise SystemExit(0)

managed_prefixes = (
    "agy-acp-gateway:rollback-",
    "agy-acp-gateway:prev-gw-",
    "agy-acp-gateway:gw-",
)
live_ids = {running_img}
rollback_protected_ids = []
managed_rows = []
for raw_line in ls_res.stdout.splitlines():
    parts = raw_line.split("\t")
    if len(parts) < 2:
        continue
    ref, img_id = parts[0].strip(), parts[1].strip()
    if not ref or not img_id or ref.endswith(":<none>"):
        continue
    if ref in live_tags:
        live_ids.add(img_id)
        continue
    if ref in rollback_protected_tags:
        if img_id not in rollback_protected_ids:
            rollback_protected_ids.append(img_id)
        continue
    if any(ref.startswith(pfx) for pfx in managed_prefixes):
        managed_rows.append((ref, img_id))

kept_anchor_ids = [img_id for img_id in rollback_protected_ids if img_id not in live_ids]
for _ref, img_id in managed_rows:
    if img_id in live_ids or img_id in kept_anchor_ids:
        continue
    if len(kept_anchor_ids) < keep:
        kept_anchor_ids.append(img_id)
keep_ids = live_ids | set(kept_anchor_ids)

for ref, img_id in managed_rows:
    if img_id in keep_ids or ref in protected_tags or ref == "agy-acp-gateway:local":
        continue
    subprocess.run(["docker", "image", "rm", ref], capture_output=True, text=True, timeout=30)
PY
docker inspect -f 'startedAt={{.State.StartedAt}} image={{.Image}} health={{.State.Health.Status}} restarts={{.RestartCount}}' "$CONTAINER"
