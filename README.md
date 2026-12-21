<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg" />
    <img src="assets/banner-light.svg" alt="agy-acp-gateway" width="760" />
  </picture>
</p>

<p align="center">
  Turn the official Google Antigravity CLI (<code>agy</code>) and <strong>Google AI Ultra third-party OAuth</strong> (<code>pi-ultra/*</code> via official Pi CLI) into standard Anthropic, OpenAI, and Gemini APIs, with a web console for multi-account management.
</p>

<p align="center">
  <a href="./README.md"><strong>English</strong></a> &nbsp;·&nbsp;
  <a href="./README_ZH.md"><strong>简体中文</strong></a> &nbsp;·&nbsp;
  <a href="#quick-start"><strong>Quick Start</strong></a> &nbsp;·&nbsp;
  <a href="#client-setup"><strong>Client Setup</strong></a> &nbsp;·&nbsp;
  <a href="#models"><strong>Models &amp; Files</strong></a> &nbsp;·&nbsp;
  <a href="#pi-ultra-oauth"><strong>Pi Ultra OAuth</strong></a> &nbsp;·&nbsp;
  <a href="#image-generation"><strong>Image Gen</strong></a> &nbsp;·&nbsp;
  <a href="#multi-account"><strong>Multi-Account</strong></a> &nbsp;·&nbsp;
  <a href="#configuration-reference"><strong>Config &amp; API</strong></a> &nbsp;·&nbsp;
  <a href="#troubleshooting"><strong>FAQ</strong></a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.26%2B-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.26+" />
  <img src="https://img.shields.io/badge/API-Anthropic_%7C_OpenAI_%7C_Gemini-0856F5?style=flat-square&logoColor=white" alt="APIs" />
  <img src="https://img.shields.io/badge/Lanes-agy_ACP_%2B_Pi_Ultra_OAuth-0F766E?style=flat-square" alt="Dual Official Lanes" />
  <img src="https://img.shields.io/badge/Models-9_Chat_%2B_Image_%2B_5_Pi_Ultra-7C3AED?style=flat-square" alt="Models" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-22c55e?style=flat-square" alt="MIT License" /></a>
</p>

---

The gateway serves AI APIs on `:18890` and a web admin console on `:18891`, supporting **two isolated official upstream lanes** out of the box:

- **Multi-Protocol APIs (`:18890`)**: Anthropic `/v1/messages`, OpenAI `/v1/chat/completions` and `/v1/responses`, OpenAI `/v1/images/*`, and Google Gemini `/v1beta`.
- **Official `agy` ACP Lane**: 9 active chat models (Gemini 4 Carbon / Neon / Hydrogen, Gemini Helium, Claude Opus/Sonnet 5.5, `gemini-pro-orchestrator` series) plus `gemini-3.1-flash-image` for image generation and editing (retired `gemini-3.8-flash`, `gemini-4-argon`, and `gpt-oss-120b-medium` are aliased cleanly).
- **Official Third-Party OAuth Lane (`pi-ultra/*`)**: Integrates Google's official third-party agent OAuth program via `@earendil-works/pi-coding-agent` (`google-ai-ultra` monthly allowance, zero API keys, zero binary patching). Preserves native tool-calling loops for `Claude Code`, `Codex`, `Pi`, and `OpenCode` with independent multi-account OAuth login, per-account proxy & exit-region verification, monthly quota monitoring, **Quota-Balanced** scheduling, and automatic failover.
- **Multi-Account Pool (`:18891`)**: Manage multiple Google accounts across both lanes in one console, with per-account HTTP/SOCKS5 proxies, model allowlists, restricted API keys, and standby failover.
- **Single Binary, Low RAM**: One static binary with the web UI built in and zero runtime dependencies for the core gateway. Idle workers hibernate automatically so a 6 GB server can run ~20 concurrent `Claude Code` or `Codex` sessions.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/arch-overview-dark.png" />
    <img src="assets/arch-overview-light.png" alt="agy-acp-gateway architecture diagram" width="920" />
  </picture>
</p>

---

<a id="quick-start"></a>

## Quick Start

### Requirements

- OS: Linux (`linux_amd64` / `linux_arm64`), macOS (`darwin_amd64` / `darwin_arm64`), or Windows with WSL2.
- Official `agy` CLI installed at `~/.local/bin/agy`. Both **`1.5.16`** and **`>=1.5.19`** run at **1.0x** quota; `AGY_ACP_AGENT_MODE=auto` defaults to custom pure context (`--agent ws-bridge`) now that upstream reverted 4x billing, with a 1-click live toggle on the `:18891` Dashboard to official default mode (`PreToolUse` safety hooks). `1.5.17` and `1.5.18` remain blocked by default.
- Python `3.10+` to apply the `900K` context patch; download `agy-acp-gateway` from [Releases](https://github.com/yuhxuiao/agy-acp-gateway/releases) or build from source with Go `1.26+`.

### 1. Prepare Binaries

```bash
git clone https://github.com/yuhxuiao/agy-acp-gateway.git
cd agy-acp-gateway
mkdir -p bin

# Build the gateway (or download a prebuilt archive from GitHub Releases into bin/agy-acp-gateway)
cd go-gateway && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ../bin/agy-acp-gateway . && cd ..

# Create a 900K-context copy of agy (leaves ~/.local/bin/agy untouched)
cp ~/.local/bin/agy bin/agy-acp-900k
python3 third_party/agy-context-unlock/agy-patch.py --binary bin/agy-acp-900k --acp-only --in-place --no-backup
python3 tools/agy_extra_patch.py --binary bin/agy-acp-900k --in-place
```

### 2. Start the Gateway

**Option A: Docker Compose (recommended for servers)**

```bash
cp .env.example deploy/.env
# Edit deploy/.env and set AGY_API_KEYS (plus AGY_DASHBOARD_PASSWORD and AGY_UPSTREAM_PROXY if needed)
docker compose -f deploy/docker-compose.yml up -d --build
```

> **Safe container upgrade**: Tag the running container's `.Image` before rebuilding, then restart in a single atomic command (or via detached `deploy/prod-upgrader/hot_deploy.sh`) — never split `stop` and `up` across two separate commands:
> ```bash
> cd deploy
> IMG="$(docker inspect -f '{{.Image}}' agy-acp-gateway)" && docker image tag "$IMG" "agy-acp-gateway:prev-gw-$(printf '%.12s' "${IMG#sha256:}")"
> docker compose build agy-acp-gateway
> docker compose stop -t 20 agy-acp-gateway && docker compose up -d --no-build agy-acp-gateway
> ```

**Option B: Run directly on host**

```bash
cp .env.example .env
# Edit .env and set AGY_API_KEYS (plus AGY_DASHBOARD_PASSWORD and AGY_UPSTREAM_PROXY if needed)
./scripts/gw.sh start
```

Check health:

```bash
curl -fsS http://127.0.0.1:18890/healthz
# Expected: {"ok":true}
```

### 3. Sign In with Google

Open `http://127.0.0.1:18891/` in your browser (enter any username and your `AGY_DASHBOARD_PASSWORD` as the password, falling back to `AGY_API_KEYS` when unset; note that console labels are currently in Chinese), then click **账号** (Accounts) in the top bar:

- **Browser OAuth link** (supported natively across Linux, macOS `darwin_arm64` / `darwin_amd64`, WSL2, and Docker): Click **新增账号槽位** (Add Account), pick a proxy, and save. Click **生成 Google 授权链接** (Generate OAuth URL) and sign in locally. When redirected to `http://localhost:.../?code=...` (a connection error page is expected), paste that full localhost URL back into the dialog and submit.
- **Import Token JSON**: Paste an existing `antigravity-oauth-token` JSON object directly into the OAuth dialog.
- **CLI Login** (primary account only): Run `./bin/agy-acp-900k login` (or `docker exec -it agy-acp-gateway /app/bin/agy-acp-900k login`).

### 4. Test Request

```bash
curl -sS http://127.0.0.1:18890/v1/chat/completions \
  -H "Authorization: Bearer sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-4-hydrogen",
    "reasoning_effort": "low",
    "messages": [{"role": "user", "content": "Reply with READY"}]
  }'
```

---

<a id="client-setup"></a>

## Client Setup

| Client / SDK | Endpoint | Base URL | Auth |
| :--- | :--- | :--- | :--- |
| **`Claude Code`** | `/v1/messages` | `http://127.0.0.1:18890` | `x-api-key` / `ANTHROPIC_API_KEY` |
| **`Codex` CLI** | `/v1/responses` | `http://127.0.0.1:18890/v1` | `Authorization: Bearer` |
| **Cursor / `Cline` / `Roo Code` / `OpenCode`** | `/v1/chat/completions` | `http://127.0.0.1:18890/v1` | `Authorization: Bearer` |
| **Gemini CLI / `google-genai` SDK** | `/v1beta` | `http://127.0.0.1:18890` | `x-goog-api-key` or `?key=` |
| **Pi Coding Agent** | `/v1/messages` or `/v1/responses` | `http://127.0.0.1:18890` | `x-api-key` / `Bearer` |

### `Claude Code`

```bash
export ANTHROPIC_BASE_URL="http://127.0.0.1:18890"
export ANTHROPIC_API_KEY="sk-your-master-key"
export ANTHROPIC_MODEL="gemini-4-carbon-medium"
export ANTHROPIC_SMALL_FAST_MODEL="gemini-4-hydrogen-low"
claude
```

### `Codex` CLI (`~/.codex/config.toml`)

```toml
model = "gemini-4-carbon"
model_reasoning_effort = "medium"
model_provider = "agy"

[model_providers.agy]
name = "Antigravity ACP Gateway"
base_url = "http://127.0.0.1:18890/v1"
env_key = "AGY_API_KEY"
wire_api = "responses"
```

### OpenAI SDK / Chat Clients

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:18890/v1",
    api_key="sk-your-master-key",  # append @acct:<id> or @group:<id> to target an account or group
)

resp = client.chat.completions.create(
    model="gemini-4-neon",
    reasoning_effort="high",
    messages=[{"role": "user", "content": "Explain Go context cancellation in three sentences."}],
)
print(resp.choices[0].message.content)
```

### Google Gemini `/v1beta`

```bash
curl -sS "http://127.0.0.1:18890/v1beta/models/gemini-4-hydrogen:generateContent" \
  -H "x-goog-api-key: sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "contents": [{"role": "user", "parts": [{"text": "Summarize Raft leader election in three bullets."}]}],
    "generationConfig": {"thinkingConfig": {"thinkingLevel": "HIGH"}}
  }'
```

---

<a id="models"></a>

## Models & File Inputs

### Supported Models

| Model ID | Quota Pool | Context Window | Thinking Levels | Common Aliases |
| :--- | :--- | :--- | :--- | :--- |
| **`gemini-4-carbon`** *(default)* | Gemini | `1M` (`<=900K` recommended) | `low`, `medium`, `high` | `carbon` |
| **`gemini-4-neon`** | Gemini | `1M` (`<=900K` recommended) | `low`, `medium`, `high`, `xhigh` | `neon` |
| **`gemini-4-hydrogen`** | Gemini | `1M` (`<=900K` recommended) | `low`, `medium`, `high`, `xhigh` | `hydrogen`, `gemini-flash`, `gemini-2.5-flash*` |
| **`gemini-helium`** | Gemini | [512K](https://antigravity.google/docs/models/) | `low`, `medium`, `high`, `xhigh` | `helium`, `gemini-4-helium` |
| **`claude-opus-5-5`** | Claude / GPT | `1M` (`<=900K` recommended) | `low`, `medium`, `high` | `agy-opus` |
| **`claude-sonnet-5-5`** | Claude / GPT | `1M` (`<=900K` recommended) | `low`, `medium`, `high` | `agy-sonnet` |
| **`gemini-pro-orchestrator`** | Gemini | `1M` (`<=900K` recommended) | Fixed `high` | `gemini-pro-orchestrator*` |
| **`gemini-pro-orchestrator-neon`** | Gemini | `1M` (`<=900K` recommended) | Fixed `high` | `gemini-pro-orchestrator-neon*` |
| **`gemini-pro-orchestrator-argon`** | Gemini | `1M` (`<=900K` recommended) | Fixed `high` | `gemini-pro-orchestrator-g1-pro` |
| **`gemini-3.1-flash-image`** | Gemini | Image gen / edit | None | `gemini-3.1-flash-image-preview`, `gemini-nano-banana-3` |

- **Retired model aliases**: Upstream-retired `gemini-3.8-flash`, `gemini-4-argon`, and `gpt-oss-120b-medium` are hidden from `/v1/models` and `/v1beta/models` but remain cleanly aliased to active models so existing client configs keep working.
- **Thinking levels**: Defaults to `medium`. Set via request fields (`reasoning_effort`, `thinking.budget_tokens`, `output_config.effort`, `thinkingLevel`) or append `-low`, `-medium`, `-high`, `-xhigh` to the model name.
- **Model catalog & structured JSON**: `GET /v1/models` and `GET /v1beta/models` return allowed models for the caller's key along with `max_input_tokens`. JSON Schema output works across all chat endpoints (`response_format`, `output_config.format`, `responseJsonSchema`).
- **Standard Claude model names**: Set `AGY_ROUTE_CLAUDE_NAMES=1` in `.env` if your client hardcodes `claude-sonnet-*` or `claude-opus-*`.

### Images, PDFs, Audio & Video

- **Images & text files**: Accepts `PNG`, `JPEG`, `WEBP`, `GIF`, `HEIC`, `HEIF` (`<=10 MiB` per image, `<=32 MiB` per request) and UTF-8 code/text files (`<=2 MiB`).
- **Text PDFs**: Supported out of the box on all models and tool-calling sessions (`AGY_PDF_TEXT_FASTPATH=1`).
- **Scanned PDFs, audio & video**: Off by default. Set `AGY_MEDIA_RELAY=1` in `.env` to let Gemini chat requests (without `tools`) read scanned PDFs, audio (`mp3`, `wav`, `m4a`, `ogg`, `flac`, `opus`, `aac`), and video (`mp4`, `webm`, `mov`), up to `20 MiB` per file by default.

---

<a id="pi-ultra-oauth"></a>

## Third-Party Official OAuth Lane (`pi-ultra/*` via Google AI Ultra)

Alongside `agy` ACP, the gateway supports an **isolated third-party OAuth lane** powered by the official `@earendil-works/pi-coding-agent` (`>= 1.9.0`, `pi --mode rpc`) to consume personal **Google AI Ultra** monthly allowances directly across all four API protocols.

### Why Use the `pi-ultra/*` Lane

- **Official Third-Party OAuth, Zero Binary Patching**: Authenticates with Google's approved desktop OAuth flow (`google-ai-ultra`) directly inside the `:18891` web console.
- **Client-Native Tool Loops Preserved**: `Claude Code`, `Codex`, `Pi`, and `OpenCode` keep their own tools, system prompts, and agent loops via the embedded `pi_ultra_bridge.js` parked tool-call relay.
- **Multi-Account Pool & Quota Balancing**: Add multiple Google AI Ultra accounts in `:18891` -> **Pi Ultra**, assign independent proxies with 1-click exit-IP & Google region verification (automatically flags restricted regions such as `HK`), track monthly remaining quota, and switch live between `quota-balanced` (auto-levels usage across accounts by remaining quota), `round-robin`, `least-loaded`, `priority-weighted`, and `manual-active`.
- **Resilient Pre-Stream Recovery**: Sticky sessions keep prompt KV caches warm across multi-turn tool calls, while `429`, geo-block, proxy errors, fast `503` high-demand spikes, and transient malformed responses automatically recover or rotate sessions to healthy regions.

### Setup & Supported `pi-ultra/*` Models

1. Install official Pi CLI (`npm i -g @earendil-works/pi-coding-agent`) on host, or build Docker with `--build-arg INSTALL_PI_CLI=1`.
2. Open `:18891` -> **Pi Ultra** tab -> add account slots, pick a non-restricted proxy, click **Authorize** to complete Google OAuth in your browser, and paste the `http://127.0.0.1:...` callback URL.
3. Call any endpoint on `:18890` with the `pi-ultra/` model prefix:

| Model ID | Context Window | Thinking Suffixes | Notes |
| :--- | :--- | :--- | :--- |
| **`pi-ultra/gemini-4-carbon`** | `1M` | `-low`, `-medium`, `-high` | Strongest coding quality & ~90% implicit cache stability |
| **`pi-ultra/gemini-4-neon`** | `1M` | `-low`, `-medium`, `-high`, `-xhigh` | Fast reasoning workhorse |
| **`pi-ultra/gemini-4-hydrogen`** | `1M` | `-low`, `-medium`, `-high`, `-xhigh` | High-throughput lightweight tier |
| **`pi-ultra/gemini-helium`** | `1M` | `-minimal`, `-low`, `-medium`, `-high`, `-xhigh` | New Gemini Helium tier (`pi-ultra/helium` alias) |
| **`pi-ultra/gemini-3.5-flash-lite`** | `1M` | `-minimal`, `-low`, `-medium`, `-high` | Lowest-latency utility model |

```bash
# Example: use Google AI Ultra monthly allowance in Claude Code
export ANTHROPIC_BASE_URL="http://127.0.0.1:18890"
export ANTHROPIC_API_KEY="sk-your-master-key"
export ANTHROPIC_MODEL="pi-ultra/gemini-4-carbon-high"
claude
```

> **Isolation & Terms**: Only requests explicitly targeting `pi-ultra/*` (or header `X-Agy-Channel: pi-ultra`) enter this lane; regular `agy` ACP accounts, credentials, and workers stay strictly separated. Usage under the Google AI Ultra third-party allowance follows Google's [Unpaid Services terms](https://ai.google.dev/gemini-api/terms#unpaid-services).

---

<a id="image-generation"></a>

## Image Generation & Editing (`gemini-3.1-flash-image`)

Check `gemini-3.1-flash-image` in the account allowlist in `:18891` first. Supported options:

- **Aspect ratios**: `1:1`, `2:3`, `3:2`, `3:4`, `4:3`, `9:16`, `16:9` (or OpenAI `size` values).
- **Batch & reference images**: `n=1..4` images per call, and `1..3` reference images for editing.
- **Output format**: `output_format` accepts `"jpeg"` (default) or `"png"`.

### 1. OpenAI `/v1/images/generations` & `/v1/images/edits`

```bash
# Text-to-image
curl -sS http://127.0.0.1:18890/v1/images/generations \
  -H "Authorization: Bearer sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-3.1-flash-image",
    "prompt": "Silver mechanical keyboard and coffee mug on light wood, natural light",
    "aspect_ratio": "16:9",
    "n": 1,
    "output_format": "jpeg",
    "response_format": "b64_json"
  }'

# Image editing with 1..3 reference images
curl -sS http://127.0.0.1:18890/v1/images/edits \
  -H "Authorization: Bearer sk-your-master-key" \
  -F "model=gemini-3.1-flash-image" \
  -F "prompt=Convert this sketch into a clean black-and-white line drawing" \
  -F "aspect_ratio=3:2" \
  -F "output_format=png" \
  -F "image[]=@./sketch.png"
```

### 2. OpenAI `/v1/chat/completions`

Useful for chat-only relays (`gpt-load`, `new-api`) and chat UIs; returns Markdown `![image](data:image/jpeg;base64,...)`:

```bash
curl -sS http://127.0.0.1:18890/v1/chat/completions \
  -H "Authorization: Bearer sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-3.1-flash-image",
    "aspect_ratio": "4:3",
    "messages": [{"role": "user", "content": "Draw an orange cat wearing pilot goggles"}]
  }'
```

### 3. Google Gemini `/v1beta`

```bash
curl -sS "http://127.0.0.1:18890/v1beta/models/gemini-3.1-flash-image:generateContent" \
  -H "x-goog-api-key: sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "contents": [{"role": "user", "parts": [{"text": "Minimalist sunrise mountain poster"}]}],
    "generationConfig": {
      "candidateCount": 1,
      "imageConfig": {"aspectRatio": "16:9"}
    }
  }'
```

---

<a id="multi-account"></a>

## Multi-Account Management & Routing

Add multiple Google accounts in `:18891` -> **账号** (Accounts). Pro, Ultra 5x, and Ultra 20x plans are detected automatically. Each account keeps an isolated directory, can use `direct` or its own HTTP/HTTPS/SOCKS5 proxy, and can be organized into account groups.

### Routing Modes & Targeting

Switch routing modes from the top bar: `fill-first` (default, keeps one account warm before spilling), `round-robin`, `weighted-rr`, `least-load`, or `manual-active`, and live-toggle **Agent Mode** in 1 click between custom pure context (`--agent ws-bridge`, default) and official default mode (`PreToolUse` hooks). Set backup accounts to `Standby` so they stay idle until primary accounts are full or rate-limited.

| Use Case | Credential / Header | Notes |
| :--- | :--- | :--- |
| **Use global pool** | `Bearer <master_key>` | Picks a healthy account using the active routing mode |
| **Target one account** | `Bearer <master_key>@acct:<id>` | Or send header `X-Agy-Account: <id>` |
| **Target an account group** | `Bearer <master_key>@group:<id>` | Or send header `X-Agy-Group: <id>` |
| **Dashboard-issued client key** | `Bearer agy-ck-...` | Issued in `:18891` (SHA-256 hashed in `client_keys.json`), scoped to global pool, group, or account with optional model allowlist; strictly `401` on `:18891` |
| **Downstream restricted key** | `Bearer <bound_key>` | Per-account or per-group bound key in `:18891`; cannot open the `:18891` admin UI |

### Routing Behavior

- **Multi-turn stays on one account**: Multi-account ACP pools default to `fill-first` with `PreStreamFailover=false` and `AGY_PER_ACCOUNT_MAX_INFLIGHT=1` so errors are not silently replayed across sibling accounts (Turn-1 failover remains configurable in `:18891`). From Turn 2 onward, conversations stay pinned to their original account to keep prompt caches warm.
- **Egress IP dedup & region alignment**: With `AGY_EGRESS_IP_DEDUP_GUARD=true` (default), active ACP accounts sharing the same verified exit IP (stored only as a salted SHA-256 hash) are automatically guarded against concurrent scheduling, and worker `TZ`/`LANG` align to each account's proxy region.
- **Universal 3-tier mechanical short-request governance**: Mechanical housekeeping calls (session title naming, `isNewTopic` JSON probes) are handled locally with zero upstream traffic (`AGY_UTILITY_LOCAL_FASTPATH=true`), can optionally offload to any external OpenAI/Anthropic/Gemini/Ollama endpoint (`AGY_UTILITY_UPSTREAM_*`), or serialize onto a warm single-slot `util:pool:` session up to 12 turns (`AGY_UTILITY_REUSE_SESSION=true`); works across Pro, Ultra, and open-source setups without requiring `pi-ultra`.
- **5-hour tool check cap**: `Claude Code` and `Codex` consume an upstream 5-hour free safety-check allowance on each local tool call; exceeding it burns extra quota. The gateway shifts new tool sessions to fresher accounts before hitting the cap (`80%` / `88%` / `93%` presets in the top bar).

---

<a id="configuration-reference"></a>

## Endpoints & Common Settings

### Ports & Endpoints

`:18890` serves AI APIs; `:18891` serves the admin console (expose only `:18890` on a public reverse proxy):

| Port | Path | Purpose |
| :--- | :--- | :--- |
| `:18890` | `GET /healthz` | Health check (no auth) |
| `:18890` | `GET /v1/models`, `GET /v1beta/models` | Allowed models and context limits |
| `:18890` | `POST /v1/messages`, `/v1/messages/count_tokens` | Anthropic Messages API |
| `:18890` | `POST /v1/chat/completions`, `/v1/responses` | OpenAI Chat & Responses APIs |
| `:18890` | `POST /v1/images/generations`, `/v1/images/edits` | OpenAI Image Generation & Edit APIs |
| `:18890` | `POST /v1beta/models/{model}:generateContent` / `:streamGenerateContent` | Google Gemini REST API |
| `:18891` | `GET /`, `/api/dashboard`, `/api/accounts*`, `/api/pi-ultra*`, `/api/client-keys*`, `/api/upgrade*` | Web console, ACP & Pi Ultra account pools, and client-key APIs (`AGY_DASHBOARD_PASSWORD`, or master key when unset) |
| `:18891` | `GET /metrics` | Prometheus metrics (`AGY_DASHBOARD_PASSWORD`, or master key when unset) |

### Common `.env` Settings

Most setups only edit the first five variables. Full list is in [`.env.example`](.env.example):

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `AGY_DASHBOARD_PASSWORD` | *(empty -> `AGY_API_KEYS` fallback)* | Dedicated admin password (plaintext or `sha256:<64-hex>`) for `:18891` only; rejects master and client keys on `:18891` when set |
| `AGY_API_KEYS` | *(optional on `127.0.0.1`)* | Comma-separated master keys for `:18890` APIs (and `:18891` login fallback when `AGY_DASHBOARD_PASSWORD` is unset) |
| `AGY_LISTEN_HOST` | `127.0.0.1` | Bind address (`0.0.0.0` in Docker Compose) |
| `AGY_GW_PORT` / `AGY_DASH_PORT` | `18890` / `18891` | AI API port / Web console port |
| `AGY_UPSTREAM_PROXY` | *(empty)* | Default proxy for primary account (secondary accounts are set in `:18891`) |
| `AGY_MAX_LIVE_WORKERS` | `8` | Max concurrent workers for the primary account |
| `AGY_GLOBAL_IDLE_TARGET` | `8` | Hot workers kept across all accounts when idle |
| `AGY_GLOBAL_BURST_MAX_LIVE_WORKERS` | `0` *(auto from RAM)* | Max concurrent workers across all accounts during bursts (`18` on 6 GB) |
| `AGY_IDLE_WORKER_TTL_SEC` | `180` | Seconds before an idle worker hibernates |
| `AGY_ROUTE_CLAUDE_NAMES` | `0` | Set `1` to map `claude-sonnet-*` / `claude-opus-*` to gateway models |
| `AGY_MEDIA_RELAY` | `0` | Set `1` to enable Gemini scanned PDF, audio, and video inputs |

<details>
<summary><strong>Advanced Settings & Maintenance Commands</strong></summary>

#### Advanced Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `AGY_DASHBOARD_PASSWORD_FILE` / `AGY_CLIENT_KEYS_FILE` | *(optional)* | File path for `:18891` admin password(s)/`sha256:` digests and SHA-256 client key store (defaults to `client_keys.json` next to `accounts.json`) |
| `AGY_DASHBOARD_PEERS` | *(empty)* | View remote gateway nodes in one `:18891` panel (`id\|label\|url\|key;...`) |
| `AGY_PROXY_PRESETS_FILE` / `AGY_RESIN_HOST` / `AGY_RESIN_PROXY_TOKEN` | *(optional)* | Named static proxy presets for `:18891` |
| `AGY_MEM_PRESSURE_WARN_PCT` / `HIGH_PCT` | `70` / `80` | Container RAM warning and high-pressure eviction thresholds (%) |
| `AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC` / `AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC` / `STREAM_IDLE_TIMEOUT_SEC` | `360` / `480` / `180` | Timeout waiting for first token, thought-only silence, and max gap between stream chunks (s) |
| `AGY_PREFILL_CANCEL_MIN_ELAPSED_SEC` / `GRACE_SEC` | `30` / `45` | Keep slow requests (`>=30s`) running for `45s` if the client disconnects so a retry can reuse the result |
| `AGY_MEDIA_RELAY_MAX_BYTES` / `MAX_FILES` | `20971520` / `3` | Per-file byte limit (`20 MiB` default) and max files per request for Media Relay |
| `AGY_CONV_KEEP_DAYS` / `AGY_ACP_LOG_MAX_MB` | `4` *(Compose)* / `64` | Conversation retention days and per-account worker log size cap (MiB) |
| `AGY_CONV_MAX_MB` | `1536` | Per-account conversation disk budget (MiB); prunes oldest inactive conversation data and orphan artifacts when exceeded |
| `AGY_ACP_AGENT_MODE` | `auto` | ACP agent mode: `auto` (defaults to `custom` pure context `--agent ws-bridge` now that upstream reverted 4x), `custom`, or `default` (official default Agent + `PreToolUse` hook); toggleable live with 1 click on the `:18891` Dashboard |
| `AGY_ACP_SHADOW_BUILTIN_SKILLS` | `0` | Set `1` in official `default` Agent mode to shadow built-in `<skills>` stubs (`-4.1 KB` system prompt) |
| `AGY_BLOCKED_VERSIONS` | `1.5.17,1.5.18` | Blocked `agy` versions (`1.5.17` & `1.5.18` blocked by default across all modes; `1.5.16` and `>=1.5.19` run at 1.0x with `1.5.16` kept as rollback anchor) |
| `AGY_UNPATCHED_OFFICIAL` | `true` (`1`) | Retain unpatched official `agy` binary in upgrader G2 and clamp gateway limits to official `512K`/`256K` (`SingleStepMaxChars=155000`) |
| `AGY_POOL_HALT_ON_TOS` / `VERIFY_THRESHOLD` | `true` / `2` | Trip pool-wide routing halt (`503` + `x-should-retry: false`) on first ToS `403` or `>=2` distinct account `verification_required` hits within 24h; resume via `POST /api/pool/resume` |
| `AGY_PER_ACCOUNT_MAX_INFLIGHT` | `1` | Per-account concurrent request cap in multi-account ACP pools (`1` default serializes per-account traffic; `0` disables) |
| `AGY_ACP_CLIENT_INFO_MODE` | `omit` | Controls ACP `initialize` `clientInfo`: `omit` (default, hides custom gateway fingerprint) or `legacy` |
| `AGY_ALLOW_LEGACY_CREDITS_PROBE` | `false` | Keeps deprecated `/credits` & `play.googleapis.com` probes disabled; quota defaults to zero-token in-ACP `/usage` and `agy usage --json` |
| `AGY_EGRESS_IP_DEDUP_GUARD` | `true` | Blocks multiple active ACP accounts sharing a verified exit IP (salted SHA-256 hash only) and aligns per-account worker `TZ`/`LANG` to proxy region |
| `AGY_UTILITY_LOCAL_FASTPATH` / `REUSE_SESSION` / `UPSTREAM_*` | `true` / `true` / *(empty)* | Universal 3-tier mechanical short-request governance: local title/`isNewTopic` synthesis (Tier 1), optional OpenAI/Anthropic/Gemini/Ollama or `pi-ultra` offload (Tier 2), and tenant-isolated single-slot warm `util:pool:` reuse up to 12 turns (Tier 3) |
| `AGY_ALERT_WEBHOOK_URL` | *(empty)* | Optional webhook URL for async redacted `tos_tripped`, `verification_required`, and `pool_halted` alerts (auto-formats Feishu/Lark bot text payloads or generic JSON) |
| `AGY_UPSTREAM_MAX_RETRIES` | `1` | Bounds upstream `AGY_CLI_MODEL_API_MAX_RETRIES` injected into `agy` subprocesses (`0`/`-1` disables injection) |
| `AGY_PI_ULTRA_ENABLED` / `AGY_PI_BIN` / `AGY_PI_MAX_WORKERS` / `AGY_PI_IDLE_TTL_SEC` | `auto` / `pi` / `12` / `600` | Optional isolated `pi-ultra/*` lane powered by official `@earendil-works/pi-coding-agent` (`>=1.9.0`), with per-account OAuth sandboxes (`AGY_PI_ACCOUNTS_DIR`), `AGY_PI_USE_DEFAULT_AGENT_DIR=true`, warm RPC worker pool, and `:18891` Dashboard management |

#### Upgrading `agy` & Running Tests

After updating `~/.local/bin/agy`, verify and replace `./bin/agy-acp-900k` with:

```bash
# Check latest official agy version and current patch status
python3 scripts/upstream_watch.py --official-only
./scripts/agy-upgrade.sh --status

# Run local unit tests (uses zero model quota)
cd go-gateway && go test -race -count=1 ./... && cd ..
python3 -m unittest discover -s scripts -p "test_*.py"
```

UI styling rules for `:18891` are in [`DESIGN.md`](DESIGN.md).
</details>

---

<a id="troubleshooting"></a>

## Troubleshooting

<details>
<summary><strong>1. <code>403 permission_error</code> when calling a model or generating images</strong></summary>

That model is unchecked in the account or group allowlist. Open `:18891` -> **账号** (Accounts) -> **编辑** (Edit), check the model (`gemini-3.1-flash-image` for images), and save.
</details>

<details>
<summary><strong>2. <code>403 Forbidden</code> when accessing from LAN IP or reverse proxy</strong></summary>

When `AGY_API_KEYS` is empty, only `127.0.0.1` is allowed. Set `AGY_API_KEYS=sk-...` in `.env` and restart.
</details>

<details>
<summary><strong>3. Account shows <code>VALIDATION_REQUIRED</code> or returns <code>403 #3501</code></strong></summary>

- **`VALIDATION_REQUIRED` (`需要验证`)**: Google asked for a quick browser verification on that account. Click **前往验证** (Verify), finish the check in your browser, then click **已验证, 重检** (Recheck).
- **`403 #3501` or `GEMINI_ENTERPRISE_LICENSE_NOT_VALID`**: That account's token expired or lacks entitlement. The gateway pauses only that account for 30 minutes while other accounts keep serving; re-authorize it in `:18891`.
</details>

<details>
<summary><strong>4. Mid-conversation <code>503 Service Unavailable</code> ("bound account unavailable")</strong></summary>

The account pinned to your current conversation went offline or hit a limit, and the gateway will not move mid-conversation history onto another account. Start a **new conversation** so Turn 1 picks a healthy account.
</details>

<details>
<summary><strong>5. <code>/v1/responses</code> returns <code>previous_response_not_found</code> or <code>thread_not_found</code></strong></summary>

The `previous_response_id` or session ID sent by the client expired or does not exist. Start a new session in your client.
</details>

<details>
<summary><strong>6. Scanned PDF, audio, or video returns <code>400</code> or <code>413</code></strong></summary>

Text PDFs work out of the box on all models. Scanned PDFs, audio, and video require `AGY_MEDIA_RELAY=1` in `.env` and a Gemini chat request without `tools`. Files over `AGY_MEDIA_RELAY_MAX_BYTES` (`20 MiB` default) return `413`.
</details>

---

<a id="changelog"></a>

## Recent Releases

- **`v2.9.0` (2026-12-21)**: Zero-leak ACP hardening, `agy 1.6.1` native alignment, and universal 3-tier mechanical short-request governance (works for Pro, Ultra, and open-source setups without requiring `pi-ultra`):
  - **Zero-Token In-ACP Quota & Wire Hygiene**: Switched primary quota polling to in-ACP `/usage` (zero `play.googleapis.com`, zero `github.com`, zero tokens) with `agy usage --json` CLI fallback, gated deprecated `/credits` behind `AGY_ALLOW_LEGACY_CREDITS_PROBE=false`, replaced `agy models` spawning with zero-token ACP `session/new` `configOptions` model probing, defaulted `AGY_ACP_CLIENT_INFO_MODE=omit` to hide custom gateway fingerprints in ACP `initialize`, injected `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1`, muted quota polling on halted/ToS/verify accounts, and consumed native ACP `usage_update._meta.antigravity.turnUsage` telemetry.
  - **Multi-Account Egress Isolation & Safer Defaults**: Defaulted ACP scheduling to `fill-first`, `PreStreamFailover=false`, and `AGY_PER_ACCOUNT_MAX_INFLIGHT=1`; added `AGY_EGRESS_IP_DEDUP_GUARD=true` using salted SHA-256 hashes (zero plaintext IP stored) across all active accounts in the pool; and aligned per-account worker `TZ`/`LANG` with proxy exit region.
  - **Universal 3-Tier Utility Request Governance**: Intercepted mechanical title-naming and `isNewTopic` short requests locally (`AGY_UTILITY_LOCAL_FASTPATH=true`, `X-Agy-Utility-Tier: local-fastpath`, strictly excluding tool/multimodal/permission-classifier/compaction calls while honoring account & group allowlists), added optional pluggable external offload (`AGY_UTILITY_UPSTREAM_{URL,API_KEY,MODEL,FORMAT}` supporting OpenAI/Ollama, Anthropic, Gemini, or opt-in `pi-ultra`), and serialized remaining utility calls onto tenant-isolated single-slot warm `util:pool:` sessions (rotating cleanly at 12 turns via `rollover_util_pool_cap`).
  - **`agy 1.6.1` Verification Parity**: Updated `tools/agy_extra_patch.py` and `tools/agy_media_strict_check.py` (fail-closed) for `agy 1.6.1`'s `GenerateStream.func1` closure bridge and cached alias permission wrappers (`lookupEffectiveGrantForAliasesWithCache` / `lookupDefaultGrantForAliasesWithCache`).
- **`v2.8.2` (2026-12-21)**: Added **Gemini Helium** (`gemini-helium` / `helium` / `gemini-4-helium`) to both the official `agy` ACP catalog (PR #14, plus `gemini-4-helium` request/served-model normalization) and the isolated **Pi Ultra (`pi-ultra/gemini-helium`)** lane with all five effort levels (`minimal` through `xhigh`); added server-side Google Interactions continuation (`store: true` + `previous_interaction_id` + incremental `input` delta with `400/404/410` fail-open retry and forward-compatible native pass-through, `AGY_PI_INTERACTION_CONTINUATION=true`) inside `pi_ultra_bridge.js` to keep multi-turn prefix KV caches pinned across turns; calibrated Pi Ultra USD telemetry to official flat Gemini API pricing (`Carbon $4/$0.20/$20`, `Neon $3/$0.15/$15`, `Hydrogen/Helium $1.50/$0.075/$7.50`, `3.5 Flash-Lite $0.30/$0.03/$2.50`) with automatic historical repricing on load, isolated per-account metrics across in-place OAuth account swaps via `lastLoginAt`, and cleared expired `cooldownReason` entries on load and status snapshots.
- **`v2.8.1` (2026-12-16)**: Added **Quota-Balanced (`quota-balanced`)** remaining-allowance scheduling for the Pi Ultra multi-account pool (`go-gateway/pi_ultra_accounts.go` + `:18891` selector, preferring highest remaining quota with inflight burst spread), classified Google's transient `malformed response` errors as retryable `503 transient_upstream_error` with bounded fast pre-stream recovery (without cooling healthy accounts), cleared expired `CooldownReason` fields on `RecordSuccess`, added an image-only user message placeholder guard (`[image]`) to prevent Google Interactions `400 Missing text` rejections, and documented the third-party official OAuth lane prominently in both READMEs.
- **`v2.8.0` (2026-12-15)**: Added the isolated **Pi Ultra (`pi-ultra/*`)** multi-account lane backed by the official `@earendil-works/pi-coding-agent` (`pi --mode rpc`) alongside full multi-account pooling, KV-cache preservation, and error-recovery hardening:
  - **Multi-Protocol `pi-ultra/*` API & Isolated Worker Pool**: Exposed `pi-ultra/gemini-4-neon`, `pi-ultra/gemini-4-carbon`, `pi-ultra/gemini-4-hydrogen`, and `pi-ultra/gemini-3.5-flash-lite` (with thinking-tier suffixes) across Anthropic `/v1/messages`, OpenAI `/v1/chat/completions` & `/v1/responses`, and Gemini `/v1beta`, keeping client tool loops intact via `pi_ultra_bridge.js` parked tool-call relay (`AGY_PI_MAX_WORKERS=12`, `AGY_PI_IDLE_TTL_SEC=600`).
  - **Multi-Account Pool, Quota & `:18891` Dashboard Parity**: Added isolated per-account OAuth sign-in, proxy presets with live exit-IP & Google-region probing (flagging blocked regions such as `HK`), quota tracking, sticky sessions, Round-Robin / Least-Loaded / Priority-Weighted / Manual-Active scheduling, and unified main-view telemetry filters (account / client / model / session).
  - **Context Continuity, Subagent Isolation & Resilience**: Preserved `injectedPrefix` across warm turns after history injection, isolated concurrent subagents sharing a `session_id` via 5-tuple conversation-root slots, added pre-stream failover for `429` / geo-block / proxy-transport errors and bounded fast-`503` overload (`overloaded_error` + 30s short cooldown + session sticky reset), prevented client disconnects during worker startup from polluting account error state, and turned abrupt pre-stream worker exits into explicit HTTP `502` JSON errors.
- **`v2.7.0` (2026-12-12)**: Hardened account safety, unpatched-official compatibility, and anti-cascade isolation:
  - **Fail-Closed Verification & Pool-Wide Circuit Breaker**: Disabled cross-account pre-stream replay on `verification_required` and `ToS 403` (returning `503` + `x-should-retry: false`), persisted per-account `verify-required` markers across restarts (`ClearAccountCooldown` / manual `health_check` to clear), added 24h sliding-window `PoolHaltState` (`AGY_POOL_HALT_ON_TOS=true`, `AGY_POOL_HALT_VERIFY_THRESHOLD=2`) with a `:18891` Dashboard recovery banner + `POST /api/pool/resume`, and added optional redacted `AGY_ALERT_WEBHOOK_URL` notifications (generic JSON & Feishu/Lark).
  - **Unpatched Official `agy` & Upstream `1.5.26–1.5.30` Alignment**: Defaulted `AGY_UNPATCHED_OFFICIAL=true` (`512K`/`256K` official context limits, joint single-step budget `<=155K`, `O(n)` deterministic history ledger with neutral structured markers, `step_type=23` checkpoint-aware `AGY_CALIBRATE_CLIENT_USAGE=true`), aligned CLI contract & `patch-state.json` drift checks in upgraders and `CheckBinaryConfigAlignment`, injected `AGY_CLI_MODEL_API_MAX_RETRIES`, stripped forbidden override env vars, and eliminated silent direct-egress proxy fallbacks across routing and `/usage`/`/credits` probes.
  - **Anti-Amplification & Control-Plane Hardening**: Disabled automatic 28-probe WAF bisect (`AGY_WAF_AUTOBISECT=false`), added rate-limited (`10m` per-session, `3/hr`, `10/day`) CSRF-guarded `POST /api/waf/bisect`, removed in-session 429/529 RPC retry multiplication while preserving warm sessions, added `AGY_PER_ACCOUNT_MAX_INFLIGHT` concurrency shaping, staggered aux CLI probes without lock-held jitter, and separated multi-account telemetry watermarks.
- **`v2.5.3` (2026-12-09)**: Added Nano Banana 3 (`gemini-nano-banana-3`) image-generation alias support alongside `gemini-3.1-flash-image`, transient HTTP `503` capacity retry for image generation, x86-64 alignment NOP support in Gate 4B for `agy 1.5.27+`, and `_meta.antigravity.eagerMcpServers` opt-in on `session/new` and `session/resume` for `agy 1.5.26+` eager MCP tool loading.
- **`v2.5.0` (2026-12-08)**: Comprehensive 3-wave performance, storage, memory-density, and stability release across the entire gateway stack (zero new external dependencies):
  - **Storage & Disk Write Amplification**: Added `_pragma=temp_store(MEMORY)`, tuned SQLite page caches (`8 MiB` primary / `4 MiB` child), covering indexes (`0 USE TEMP B-TREE`), `conversation_hot` volatile-field separation + content-keyed `sessionBlobSig` (eliminating per-turn overflow rewrites), content-addressed gzip-compressed `blob_cas` deduplication with 7-day retention + `incremental_vacuum`, 2-phase covering-index session restore (`idx_conv_hot_lookup`) without blocking `Flush()`, pure-Go zero-`.db-shm` `OpenSQLiteImage` cold session sync with `backfillEmptyServedModels` watermarks, and suspended idle cleanup/dashboard scans on disabled primaries.
  - **Control-Plane Latency & Bandwidth**: O(1) lock-free in-memory `/metrics` with pooled Gzip and `/api/internal/metrics-lite`; non-blocking `/api/dashboard?refresh=1` with 15s debounce, plan-tier hint fast-path, and host-wide `<=2` vCPU auxiliary CLI semaphore; partitioned `StateStore` version counters, pre-compressed `/dashboard` & `/api/dashboard` ETag/`304 Not Modified` + Gzip caching, `3.5s` `peerFetchFreshTTL`, OpenResty `keepalive`/Gzip tuning, and SPA `domCache` stabilization with O(N) memoized `renderLog()` and deferred modal fetches.
  - **Data-Plane Hotpath, Cleanroom & Multimodal**: Zero-copy structural JSON byte scanner for routing hints + context caching + bounded inbound `Content-Encoding: gzip` decompression + typed child request decode with raw-byte tools cache; Cleanroom line-window stem scoping and pre-truncation parked MCP tool bounding; dual-seed `maphash` ephemeral request fingerprinting; `ReversibleSessionCodec` copy-on-write trees, SIMD `RestoreText`, and workspace-deterministic `CodecKey` for Turn-1 prefix KV cache affinity; pre-serialized lock-free MCP `tools/list`, single-pass `RawArgsJSON`, and immediate complete-batch flush; double-buffered SSE queues, 1s netpoll deadline throttling, pooled typed 4-protocol delta structs, and 64 KiB loopback transport buffers; O(1) tail-quantum Base64 checks, 16 MiB inline image cache cap, header-first `DetectClientIdentity`, streaming pull PDF lexer, and single-pass buffered `LogEvent`.
  - **Memory Density, Concurrency & P0 Reliability Hardening**: Adaptive warm worker scaling (`14` steady / `20` burst on `6144m`), `30s` eviction grace, right-sized `GOGC`/`GOMEMLIMIT`, `memswap_limit` + `mem_swappiness: 0`, `init: true`, `/tmp` `tmpfs`, `65536` `nofile`, exec-form 60s `HEALTHCHECK`, split-layer `Dockerfile`, and release/upgrader artifact GC; fixed `parseAdvertisedModelCount` empty-options cold-start `MODEL_PIN_FAILED`, nested `sanitizeSchemaNode` property preservation (`title`/`pattern`/`default`/`const`/`examples`), `X-Agy-Slot-Usage` HTTP Trailer collision + POST read / SSE write deadlines + `peerDashCache` data race + child boot readiness, cross-process `flock` shared `waf_rewrite_rules.json` + prompt-WAF 429 failover isolation, bounded async victim `CloseSession` eviction, two-phase `RLock` reaper, cancellable `ws-media` acquire, and permanent benchmark + SQLite query-plan / write-byte regression guards across all `internal/*` packages.
- **`v2.4.8` (2026-12-04)**: Added a dedicated `tool_stream_idle` phase (dynamically inheriting `AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC` by default, with optional `AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC` override) to prevent false 180s `stream_idle` aborts while pre-dispatch tool-capable turns buffer large parallel `Write`/`Edit` tool calls after a visible preamble, while keeping pure-text, compaction, `tool_choice="none"`, `AUTO_CONTINUE`, hook-denial, and post-tool turns strictly at 180s; also fixed in-place `tools=[]` catalog updates so subsequent turns re-sending `InitialToolsCatalog` accurately restore `ToolsCatalog`.
- **`v2.4.7` (2026-12-04)**: Hardened quota diagnostics and `weekly_cap_shrink` alerting with an anti-false-alarm direction gate, a `+1%` active-session hold delta floor, a `quota.UpdatedAt` stale-snapshot guard, and a 5h reset-boundary `unattributed_burn` fix; preserved the 480s `thought_idle` budget across mid-turn post-text thinking via `lastTextAt` tracking and added transient empty-model-cache engine recovery on upstream `loadCodeAssist` 503; verified upstream `agy 1.5.22` / `1.5.23` notice compatibility and aligned G3 ACP smoke probes to active models (`gemini-4-hydrogen`).
- **`v2.4.6` (2026-12-02)**: Updated Gemini 4 Carbon (`gemini-4-carbon` / `gemini-pro-orchestrator`) pricing to the official December 1, 2026 standard rate (`$4.00` input / `$0.20` implicit cached read / `$20.00` output per 1M tokens, flat across the 1M context window) with era-aware `PricingAt` / `PriceUsageAt` cutover at `2026-12-01T16:00:00Z` so historical pre-cutover steps preserve the `$2.00 / $0.10 / $10.00` launch introductory rate across per-step queries, SQLite `allTime` rollups, cache-miss resend cost, and gateway turn logs; updated `DefaultGeminiPricing`, safety-monitor Carbon estimation, and Carbon `LruProtectionWeight` (`8.0`, matching Opus 5.5) while keeping Neon (`$1/$0.05/$5`), Hydrogen (`$0.50/$0.025/$2.50`), and retired Argon (`$2/$0.10/$10`) unchanged.
- **`v2.4.5` (2026-12-01)**: Added dual-window quota capacity inference (`impliedCap5hUsd` / `impliedCapWeeklyUsd`, real-time sliding `Δ5h/Δ7d` ratio) and root-cause diagnostic alerts (`weekly_cap_shrink` & `cap_or_price_shift`) on the `:18891` Dashboard; hid disabled primary accounts from the main dashboard and federated metrics whenever active accounts exist; hardened `PreToolUse` `hooks.json` lifecycle across `GlobalEngine` and `ws-media` boot/stop transitions (`RequiresDefaultAgentHooks()` + fail-closed `ws-media` Default sandbox check), tightened `POST /api/accounts/agent-mode` CSRF/JSON/child guards, accelerated post-turn mode-switch drain, eliminated child-worker `auto` mode split-brain & boot sync races, prevented retired 3p/Argon IDs from widening `allowedModels` ACLs, and preserved retired-model historical pricing in dashboard telemetry.
- **`v2.4.4` (2026-12-01)**: Switched `AGY_ACP_AGENT_MODE=auto` default back to custom pure context (`--agent ws-bridge`) now that upstream reverted 4x billing, added a 1-click live Agent Mode toggle (`custom` pure context vs. official `default` mode with `PreToolUse` hooks) on the `:18891` Dashboard, unblocked `agy >=1.5.19` in `custom` mode while keeping `1.5.17` & `1.5.18` blocked, and retired `gemini-3.8-flash`, `gemini-4-argon`, and `gpt-oss-120b-medium` from the active catalog (8 active chat models + `gemini-3.1-flash-image`) with clean aliasing and `gemini-4-hydrogen` probes.
- **`v2.4.3` (2026-11-30)**: Separated `:18891` admin auth (`AGY_DASHBOARD_PASSWORD` / `sha256:<64-hex>`) from `:18890` data-plane auth with dashboard-issued SHA-256 client API keys (`agy-ck-...` on `/api/client-keys*`) and a loopback `probe.token` for zero-exec upgrader verification; added native macOS (`darwin_arm64` / `darwin_amd64`) PTY OAuth login and Keychain isolation, regional `/usage` eligibility classification, same-session parked tool-result image handoff, and anchored `verification_required` soft-error detection (PR #12).
- **`v2.4.2` (2026-11-29)**: Added `AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC=480` for extended thinking phases, Default Agent 1x prompt coherence refinements, fast account rollover on `agy 1.5.20` `-32002` errors, and `systemd-run` cgroup-isolated `hot_deploy.sh` cutovers.
- **`v2.4.1` (2026-11-29)**: Mode-aware `>=1.5.19` Default Agent 1x version policy (`1.5.17` & `1.5.18` blocked by default, `1.5.16` rollback anchor preserved), per-account `AGY_CONV_MAX_MB=1536` disk budget and orphan cleanup, Gemini schema enum sanitization, durable `fsync` atomic file writes, and detached `hot_deploy.sh` with `prev-gw-<sha12>` rollback tagging.
- **`v2.4.0` (2026-11-29)**: Added Default Agent 1x mode (`AGY_ACP_AGENT_MODE=auto`) with `PreToolUse` safety hooks for `agy >=1.5.19` at 1.0x quota, reversible `1.5.16` / latest switching in the upgrader, and single-process `ws-media` (`-121 MiB` RAM).
- **`v2.3.27` (2026-11-28)**: Zero-copy streaming for `/v1/images/*` and `ReadAt` SQLite image extraction, isolated image-gen cooldowns from chat pools, and stream-idle / worker admission fixes.
- **`v2.3.26` (2026-11-27)**: Unified `gemini-3.1-flash-image` across `/v1/images/*`, `/v1/chat/completions`, and `/v1beta` (JPEG/PNG output, 50% lower RAM); added separate idle and burst worker limits plus automatic hibernation during tool waits; simplified console labels and docs.
- **`v2.3.24` (2026-11-27)**: Added live 5-hour tool check presets (`80%` / `88%` / `93%`), automatic relaxation near reset, per-account `Shared Account` toggle, and Google AI Ultra `5x` detection (PR #10).

---

## License

Released under the [MIT License](LICENSE).
