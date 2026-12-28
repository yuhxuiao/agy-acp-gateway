<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-dark.svg" />
    <img src="assets/banner-light.svg" alt="agy-acp-gateway: Single-binary Go gateway for Google Antigravity CLI (agy) ACP and Google AI Ultra third-party OAuth (pi-ultra)" width="780" />
  </picture>
</p>

<p align="center">
  <strong>Use Claude Code, Codex CLI, Cursor, Cline, Pi, and OpenCode on your Google AI Pro or Ultra subscription.</strong><br />
  One single-binary Go gateway exposing standard <strong>Anthropic</strong>, <strong>OpenAI</strong>, and <strong>Google Gemini</strong> APIs backed by two isolated official upstreams: <strong>unpatched <code>agy</code> ACP</strong> and <strong>Google AI Ultra third-party OAuth (<code>pi-ultra/*</code>)</strong>.
</p>

<p align="center">
  <a href="./README.md"><strong>English</strong></a> &nbsp;·&nbsp;
  <a href="./README_ZH.md"><strong>简体中文</strong></a> &nbsp;·&nbsp;
  <a href="#choose-your-lane"><strong>Choose a Lane</strong></a> &nbsp;·&nbsp;
  <a href="#quick-start"><strong>Quick Start</strong></a> &nbsp;·&nbsp;
  <a href="#client-setup"><strong>Client Setup</strong></a> &nbsp;·&nbsp;
  <a href="#pi-ultra-oauth"><strong>Pi Ultra OAuth</strong></a> &nbsp;·&nbsp;
  <a href="#models"><strong>Models &amp; Multimodal</strong></a> &nbsp;·&nbsp;
  <a href="#image-generation"><strong>Image Gen</strong></a> &nbsp;·&nbsp;
  <a href="#multi-account"><strong>Multi-Account</strong></a> &nbsp;·&nbsp;
  <a href="#configuration-reference"><strong>Config &amp; API</strong></a> &nbsp;·&nbsp;
  <a href="#troubleshooting"><strong>FAQ</strong></a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.26%2B_Zero_CGO-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.26+ Zero CGO" />
  <img src="https://img.shields.io/badge/APIs-Anthropic_%7C_OpenAI_%7C_Gemini-0856F5?style=flat-square&logoColor=white" alt="Anthropic, OpenAI, and Gemini APIs" />
  <img src="https://img.shields.io/badge/Upstreams-agy_ACP_%2B_Pi_Ultra_OAuth-0F766E?style=flat-square" alt="Official agy ACP and Pi Ultra OAuth" />
  <img src="https://img.shields.io/badge/Binary-Unpatched_Official_Default-B45309?style=flat-square" alt="Unpatched Official Default" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-22c55e?style=flat-square" alt="MIT License" /></a>
</p>

---

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/arch-overview-dark.png" />
    <img src="assets/arch-overview-light.png" alt="agy-acp-gateway architecture diagram showing Anthropic, OpenAI, and Gemini clients routed through universal 3-tier utility governance into isolated official agy ACP and Pi Ultra OAuth lanes" width="960" />
  </picture>
</p>

## Why Self-Host `agy-acp-gateway`

Most coding agents lock you into either a single IDE or raw API billing. `agy-acp-gateway` runs on your laptop or Linux server (`:18890` for AI APIs, `:18891` for the web console) so every coding client keeps its own workflow while using your existing Google AI Pro or Ultra allowance:

- **Client-native tool loops stay intact**: `Claude Code`, `Codex CLI`, `Cursor`, `Cline`, `Pi`, and `OpenCode` keep their own tools, system prompts, and agent loops. The gateway parks tool calls over an ephemeral MCP bridge (`agy` ACP) or `pi_ultra_bridge.js` (`pi-ultra/*`) and resumes the same turn once your client sends tool outputs back.
- **Unpatched official binaries and wire hygiene (`v2.9.0`)**: Runs unmodified official `agy` by default (`AGY_UNPATCHED_OFFICIAL=true`), omits gateway `clientInfo` (`AGY_ACP_CLIENT_INFO_MODE=omit`), polls quota inside ACP via `/usage` (zero `play.googleapis.com`, zero `github.com`, zero LLM tokens), blocks duplicate active accounts sharing an exit IP using salted SHA-256 hashes (`AGY_EGRESS_IP_DEDUP_GUARD=true`), aligns worker `TZ`/`LANG` to proxy region, and trips a pool-wide halt on ToS `403` or repeated `verification_required` hits.
- **Universal 3-tier mechanical short-request governance**: Title-naming and `isNewTopic` housekeeping calls are answered locally with zero upstream traffic (`AGY_UTILITY_LOCAL_FASTPATH=true`), can optionally offload to any external OpenAI/Anthropic/Gemini/Ollama endpoint (`AGY_UTILITY_UPSTREAM_*`), or serialize onto a warm single-slot `util:pool:` session up to 12 turns (`AGY_UTILITY_REUSE_SESSION=true`). Works for Pro, Ultra, and open-source setups without requiring `pi-ultra`.
- **Single binary, ~20 concurrent sessions on 6 GB RAM**: Static Go binary (`linux_amd64`, `linux_arm64`, `darwin_amd64`, `darwin_arm64`) with the `:18891` admin UI embedded, dedicated admin auth (`AGY_DASHBOARD_PASSWORD`), SHA-256 scoped client keys (`agy-ck-*`), and automatic idle worker hibernation.

---

<a id="choose-your-lane"></a>

## Choose Your Upstream Lane

Both lanes share `:18890` and the `:18891` console, while keeping credentials, proxies, worker pools, and telemetry strictly separated.

| Dimension | Lane A: Official `agy` ACP | Lane B: Official `pi-ultra/*` OAuth |
| :--- | :--- | :--- |
| **Best for** | Google AI Pro / Ultra accounts, Claude Opus & Sonnet 5.5, Gemini 4 & Helium, Nano Banana 3 image gen | Personal **Google AI Ultra** third-party monthly allowance with lowest setup friction |
| **Upstream CLI** | Official unmodified `agy` (`1.6.1+` recommended; `1.5.17`/`1.5.18` blocked) | Official `@earendil-works/pi-coding-agent` (`>= 1.9.0`, `pi --mode rpc`) |
| **Binary modification** | None (`AGY_UNPATCHED_OFFICIAL=true` default) | None |
| **Model routing** | Standard model IDs (`gemini-4-carbon`, `claude-opus-5-5`, etc.) | Explicit `pi-ultra/` prefix (`pi-ultra/gemini-4-carbon`, etc.) |
| **Context & KV cache** | Native `1M` window on `agy 1.6.1+`, sticky warm sessions, native ACP multimodal | `1M` window, server-side Google Interactions continuation (`store: true`) |
| **Default pool policy** | `fill-first`, `PreStreamFailover=false`, `MaxInflight=1`, salted SHA-256 egress IP dedup | `quota-balanced`, proxy region probe (flags `HK`), auto `429`/`503` pre-stream recovery |
| **Terms note** | Uses official Google Antigravity CLI login (`agy acp`) | Follows Google's [Unpaid Services terms](https://ai.google.dev/gemini-api/terms#unpaid-services) |

---

<a id="quick-start"></a>

## Quick Start (Zero Binary Patching)

### Requirements

- OS: Linux (`linux_amd64`, `linux_arm64`), macOS (`darwin_amd64`, `darwin_arm64`), or Windows with WSL2.
- Prebuilt `agy-acp-gateway` binary from [GitHub Releases](https://github.com/yuhxuiao/agy-acp-gateway/releases), or Go `1.26+` to build from source.
- For Lane A (`agy` ACP): official `agy` CLI installed at `~/.local/bin/agy` (`1.6.1+` recommended; `1.5.16` and `>=1.5.19` run at `1.0x`, while `1.5.17` and `1.5.18` are blocked by default).
- For Lane B (`pi-ultra/*`): official Pi CLI (`npm i -g @earendil-works/pi-coding-agent`), or build Docker with `INSTALL_PI_CLI=1`.

### 1. Prepare Binaries

```bash
git clone https://github.com/yuhxuiao/agy-acp-gateway.git
cd agy-acp-gateway
mkdir -p bin

# Build the gateway (or extract the prebuilt archive from GitHub Releases into bin/agy-acp-gateway)
cd go-gateway && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ../bin/agy-acp-gateway . && cd ..

# Copy official agy unmodified (leaves ~/.local/bin/agy untouched; no patching needed for agy 1.6.1+)
cp ~/.local/bin/agy bin/agy-acp-900k
chmod 555 bin/agy-acp-900k
```

<details>
<summary><strong>Optional: Legacy <code>agy &lt;= 1.5.x</code> 900K Context Patch</strong></summary>

Modern official `agy 1.6.1+` ships with a native `1M` window and per-conversation `SessionID`, so patching is disabled by default (`AGY_UNPATCHED_OFFICIAL=true`). Only if you intentionally pin legacy `agy <= 1.5.x` with `AGY_UNPATCHED_OFFICIAL=false` (requires Python `3.10+`):

```bash
python3 third_party/agy-context-unlock/agy-patch.py --binary bin/agy-acp-900k --acp-only --in-place --no-backup
python3 tools/agy_extra_patch.py --binary bin/agy-acp-900k --in-place
```
</details>

### 2. Start the Gateway

**Option A: Docker Compose (recommended for servers)**

```bash
cp .env.example deploy/.env
# Edit deploy/.env and set AGY_API_KEYS (plus AGY_DASHBOARD_PASSWORD and AGY_UPSTREAM_PROXY if needed)
docker compose -f deploy/docker-compose.yml up -d --build
```

> **Safe container upgrade**: Tag the live container's `.Image` before building, then restart in a single atomic command (or via detached `deploy/prod-upgrader/hot_deploy.sh`). Never split `stop` and `up` across two separate commands:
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

Verify health:

```bash
curl -fsS http://127.0.0.1:18890/healthz
# Expected: {"ok":true}
```

### 3. Sign In with Google

Open `http://127.0.0.1:18891/` in your browser (enter any username and your `AGY_DASHBOARD_PASSWORD`, falling back to `AGY_API_KEYS` when unset; console UI labels are currently in Chinese):

- **Lane A (`agy` ACP)**: Click **账号** (Accounts) -> **新增账号槽位** (Add Account), pick a proxy, and save. Click **生成 Google 授权链接** (Generate OAuth URL) and complete sign-in locally across Linux, macOS (`darwin_arm64` / `darwin_amd64`), WSL2, or Docker. When redirected to `http://localhost:.../?code=...` (a connection error page is expected), paste the full localhost URL back into the dialog and submit. You can also paste an `antigravity-oauth-token` JSON object directly, or run `./bin/agy-acp-900k login` for the primary account.
- **Lane B (`pi-ultra/*`)**: Click **Pi Ultra** -> add account slots, select a non-restricted proxy, click **授权登录** (Authorize), and paste the `http://127.0.0.1:...` callback URL.

### 4. Send a Test Request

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

| Client / SDK | Endpoint | Base URL | Auth Header |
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
export ANTHROPIC_MODEL="gemini-4-carbon-medium"          # or pi-ultra/gemini-4-carbon-high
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

<a id="pi-ultra-oauth"></a>

## Third-Party Official OAuth Lane (`pi-ultra/*` via Google AI Ultra)

Powered by the official `@earendil-works/pi-coding-agent` (`>= 1.9.0`, `pi --mode rpc`), this isolated lane routes your personal **Google AI Ultra** monthly third-party allowance across Anthropic, OpenAI, and Gemini endpoints.

### What It Adds Over Running Pi Alone

- **One gateway for every coding client**: `Claude Code`, `Codex`, `Cursor`, `Pi`, and `OpenCode` keep their own tools and prompts via the embedded `pi_ultra_bridge.js` parked tool-call relay.
- **Multi-account pool with `quota-balanced` scheduling**: Add multiple Google AI Ultra accounts in `:18891` -> **Pi Ultra**, assign per-account proxies with live exit-IP and Google region verification (automatically flags restricted regions such as `HK`), track remaining monthly quota and official-pricing telemetry, and switch live between `quota-balanced`, `round-robin`, `least-loaded`, `priority-weighted`, and `manual-active`.
- **Multi-turn warm reuse and fast error recovery**: Preserves warm `pi --mode rpc` sessions across multi-turn chats and parked tool loops (defaulting `AGY_PI_INTERACTION_CONTINUATION=false` to avoid Google Interactions `store=true` persistence latency, while keeping optional continuation opt-in), disables internal `pi` auto-retry unconditionally to prevent mid-stream SSE splice corruption, and fails over cleanly before the stream opens on `429` (including `parked_resume`), geo-block, proxy transport errors, fast `503` high-demand spikes, and transient malformed responses.

### Supported `pi-ultra/*` Models

| Model ID | Context Window | Thinking Suffixes | Notes |
| :--- | :--- | :--- | :--- |
| **`pi-ultra/gemini-4-carbon`** | `1M` | `-low`, `-medium`, `-high` | Primary coding and long-context model with high implicit cache stability |
| **`pi-ultra/gemini-4-neon`** | `1M` | `-low`, `-medium`, `-high`, `-xhigh` | Fast reasoning workhorse |
| **`pi-ultra/gemini-4-hydrogen`** | `1M` | `-low`, `-medium`, `-high`, `-xhigh` | High-throughput lightweight tier |
| **`pi-ultra/gemini-helium`** | `1M` | `-minimal`, `-low`, `-medium`, `-high`, `-xhigh` | Gemini Helium (`pi-ultra/helium` alias) |
| **`pi-ultra/gemini-3.5-flash-lite`** | `1M` | `-minimal`, `-low`, `-medium`, `-high` | Low-latency utility and classification tier |

```bash
# Example: run Claude Code on your Google AI Ultra third-party allowance
export ANTHROPIC_BASE_URL="http://127.0.0.1:18890"
export ANTHROPIC_API_KEY="sk-your-master-key"
export ANTHROPIC_MODEL="pi-ultra/gemini-4-carbon-high"
claude
```

> **Strict isolation**: Only requests targeting `pi-ultra/*` (or sending header `X-Agy-Channel: pi-ultra`) enter this lane. `agy` ACP accounts, credentials, and worker pools stay completely separated. Usage under the Google AI Ultra third-party allowance follows Google's [Unpaid Services terms](https://ai.google.dev/gemini-api/terms#unpaid-services).

---

<a id="models"></a>

## Models & Multimodal Inputs

### Official `agy` ACP Models

| Model ID | Quota Pool | Native Window (`agy 1.6.1+`) | Thinking Levels | Common Aliases |
| :--- | :--- | :--- | :--- | :--- |
| **`gemini-4-carbon`** *(default)* | Gemini | `1M` | `low`, `medium`, `high` | `carbon` |
| **`gemini-4-neon`** | Gemini | `1M` | `low`, `medium`, `high`, `xhigh` | `neon` |
| **`gemini-4-hydrogen`** | Gemini | `1M` | `low`, `medium`, `high`, `xhigh` | `hydrogen`, `gemini-flash`, `gemini-2.5-flash*` |
| **`gemini-helium`** | Gemini | `1M` | `low`, `medium`, `high`, `xhigh` | `helium`, `gemini-4-helium` |
| **`claude-opus-5-5`** | Claude / GPT | `1M` | `low`, `medium`, `high` | `agy-opus` |
| **`claude-sonnet-5-5`** | Claude / GPT | `1M` | `low`, `medium`, `high` | `agy-sonnet` |
| **`gemini-pro-orchestrator`** | Gemini | `1M` | Fixed `high` | `gemini-pro-orchestrator*` |
| **`gemini-pro-orchestrator-neon`** | Gemini | `1M` | Fixed `high` | `gemini-pro-orchestrator-neon*` |
| **`gemini-pro-orchestrator-argon`** | Gemini | `1M` | Fixed `high` | `gemini-pro-orchestrator-g1-pro` |
| **`gemini-3.1-flash-image`** | Gemini | Image gen / edit | None | `gemini-nano-banana-3`, `gemini-3.1-flash-image-preview` |

- **Thinking levels**: Defaults to `medium`. Pass `reasoning_effort`, `thinking.budget_tokens`, `output_config.effort`, or `thinkingLevel`, or append `-low`, `-medium`, `-high`, or `-xhigh` to the model name.
- **Model discovery & JSON Schema**: `GET /v1/models` and `GET /v1beta/models` return caller-allowed models with `max_input_tokens`. Structured JSON output works across all chat protocols (`response_format`, `output_config.format`, `responseJsonSchema`).
- **Legacy compatibility**: Retired `gemini-3.8-flash`, `gemini-4-argon`, and `gpt-oss-120b-medium` stay hidden from model lists but remain aliased cleanly to active models. Set `AGY_ROUTE_CLAUDE_NAMES=1` if a client hardcodes `claude-sonnet-*` or `claude-opus-*`.

### Images, PDFs, Audio & Video

- **Images & text files**: Accepts `PNG`, `JPEG`, `WEBP`, `GIF`, `HEIC`, and `HEIF` (`<=10 MiB` per image, `<=32 MiB` pure-image request) plus UTF-8 code/text attachments (`<=2 MiB`).
- **Native ACP Multimodal on Gemini (`AGY_NATIVE_ACP_MULTIMODAL=1`, default ON for `agy >= 1.5.27`)**: Sends scanned or text PDFs, audio (`mp3`, `wav`, `m4a`, `ogg`, `flac`, `opus`, `aac`), and video (`mp4`, `webm`, `mov`) directly inside regular `ws-bridge` ACP sessions alongside MCP tool calls while keeping multi-turn KV caches warm (`<=20 MiB` per file, `<=30 MiB` combined images + media per turn).
- **Text PDF fastpath & legacy fallback**: Non-Gemini models automatically extract text PDFs via pure-Go `AGY_PDF_TEXT_FASTPATH=1`. On older `agy < 1.5.27`, set `AGY_MEDIA_RELAY=1` to handle tool-free Gemini scanned PDFs, audio, and video via `ws-media`.

---

<a id="image-generation"></a>

## Image Generation & Editing (`gemini-3.1-flash-image` / `gemini-nano-banana-3`)

Enable `gemini-3.1-flash-image` in the account allowlist in `:18891` first. Supports aspect ratios `1:1`, `2:3`, `3:2`, `3:4`, `4:3`, `9:16`, `16:9` (or OpenAI `size`), batch `n=1..4`, `1..3` reference images for editing, and `output_format` `"jpeg"` (default) or `"png"`.

### 1. OpenAI `/v1/images/generations` & `/v1/images/edits`

```bash
# Text-to-image
curl -sS http://127.0.0.1:18890/v1/images/generations \
  -H "Authorization: Bearer sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-nano-banana-3",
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

### 2. OpenAI `/v1/chat/completions` & Google Gemini `/v1beta`

Chat relays (`gpt-load`, `new-api`) and chat UIs can call `/v1/chat/completions` with `"model": "gemini-3.1-flash-image"` (returns Markdown `![image](data:image/jpeg;base64,...)`), or call `/v1beta/models/gemini-3.1-flash-image:generateContent` with `generationConfig.imageConfig.aspectRatio`.

---

<a id="multi-account"></a>

## Multi-Account Pool, Isolation & Hardening

Manage multiple Google accounts in `:18891` -> **账号** (Accounts) or **Pi Ultra**. Pro, Ultra 5x, and Ultra 20x plans are detected automatically. Each account keeps an isolated directory and can use `direct` or its own HTTP/HTTPS/SOCKS5 proxy.

### Routing Modes & Credential Scopes

Switch ACP routing modes live from the `:18891` top bar: `fill-first` (default, drains one warm account before spilling to reduce cross-account correlation), `round-robin`, `weighted-rr`, `least-load`, or `manual-active`. Live-toggle **Agent Mode** in 1 click between custom pure context (`--agent ws-bridge`, default) and official default mode (`PreToolUse` hooks). Mark reserve accounts as `Standby` so they stay idle until primaries fill or rate-limit.

| Use Case | Credential / Header | Notes |
| :--- | :--- | :--- |
| **Use global pool** | `Bearer <master_key>` | Picks a healthy account using the active routing mode |
| **Target one account** | `Bearer <master_key>@acct:<id>` | Or send header `X-Agy-Account: <id>` |
| **Target an account group** | `Bearer <master_key>@group:<id>` | Or send header `X-Agy-Group: <id>` |
| **Dashboard-issued client key** | `Bearer agy-ck-...` | Issued in `:18891` (SHA-256 hashed in `client_keys.json`), scoped to pool, group, or account with optional model allowlist; returns `401` on `:18891` |
| **Downstream restricted key** | `Bearer <bound_key>` | Per-account or per-group bound key in `:18891`; cannot open `:18891` |

### Default Safety & Anti-Correlation Controls (`v2.9.0`)

- **No silent cross-account payload replay**: ACP pools default to `fill-first`, `PreStreamFailover=false`, and `AGY_PER_ACCOUNT_MAX_INFLIGHT=1` so errors on one account do not replay the identical prompt onto sibling accounts (Turn-1 failover remains configurable in `:18891`). From Turn 2 onward, conversations stay pinned to their original account to keep KV caches warm.
- **Egress IP dedup & locale alignment**: With `AGY_EGRESS_IP_DEDUP_GUARD=true` (default), active ACP accounts sharing the same verified exit IP (stored only as a salted SHA-256 digest) are blocked from concurrent scheduling, and worker `TZ`/`LANG` align automatically to each account's proxy region.
- **Fail-closed ToS & verification circuit breaker**: Any ToS `403` or `>=2` distinct accounts hitting `verification_required` within 24 hours halts the ACP pool (`503` + `x-should-retry: false`) and mutes background quota polling until explicitly resumed via `POST /api/pool/resume` or the `:18891` banner.
- **5-hour tool check cap**: `Claude Code` and `Codex` consume an upstream 5-hour free safety-check allowance on each local tool call. The gateway shifts new tool sessions to fresher accounts before hitting the cap (`80%` / `88%` / `93%` presets in the top bar).

---

<a id="configuration-reference"></a>

## Endpoints & Configuration Reference

### Ports & Endpoints

`:18890` serves AI APIs; `:18891` serves the web console (expose only `:18890` on a public reverse proxy):

| Port | Path | Purpose |
| :--- | :--- | :--- |
| `:18890` | `GET /healthz` | Health check (no auth) |
| `:18890` | `GET /v1/models`, `GET /v1beta/models` | Allowed models and `max_input_tokens` |
| `:18890` | `POST /v1/messages`, `/v1/messages/count_tokens` | Anthropic Messages API |
| `:18890` | `POST /v1/chat/completions`, `/v1/responses` | OpenAI Chat & Responses APIs |
| `:18890` | `POST /v1/images/generations`, `/v1/images/edits` | OpenAI Image Generation & Edit APIs |
| `:18890` | `POST /v1beta/models/{model}:generateContent` / `:streamGenerateContent` | Google Gemini REST API |
| `:18891` | `GET /`, `/api/dashboard`, `/api/accounts*`, `/api/pi-ultra*`, `/api/client-keys*`, `/api/upgrade*` | Web console, ACP & Pi Ultra pools, and client-key APIs (`AGY_DASHBOARD_PASSWORD`, or master key when unset) |
| `:18891` | `GET /metrics` | Prometheus metrics (`AGY_DASHBOARD_PASSWORD`, or master key when unset) |

### Common `.env` Settings

Most setups only edit the first five variables. Full reference is in [`.env.example`](.env.example):

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `AGY_DASHBOARD_PASSWORD` | *(empty -> `AGY_API_KEYS` fallback)* | Dedicated admin password (plaintext or `sha256:<64-hex>`) for `:18891`; rejects master and client keys on `:18891` when set |
| `AGY_API_KEYS` | *(optional on `127.0.0.1`)* | Comma-separated master keys for `:18890` APIs |
| `AGY_LISTEN_HOST` | `127.0.0.1` | Bind address (`0.0.0.0` in Docker Compose) |
| `AGY_GW_PORT` / `AGY_DASH_PORT` | `18890` / `18891` | AI API port / Web console port |
| `AGY_UPSTREAM_PROXY` | *(empty)* | Default proxy for primary account (secondary accounts are set in `:18891`) |
| `AGY_MAX_LIVE_WORKERS` | `8` | Max concurrent workers for the primary account |
| `AGY_GLOBAL_IDLE_TARGET` | `8` | Hot workers kept across all accounts when idle |
| `AGY_GLOBAL_BURST_MAX_LIVE_WORKERS` | `0` *(auto from RAM)* | Max concurrent workers across all accounts during bursts (`18` on 6 GB) |
| `AGY_IDLE_WORKER_TTL_SEC` | `180` | Seconds before an idle worker hibernates |
| `AGY_ROUTE_CLAUDE_NAMES` | `0` | Set `1` to map `claude-sonnet-*` / `claude-opus-*` to gateway models |
| `AGY_NATIVE_ACP_MULTIMODAL` | `1` | Native Gemini ACP PDF, audio, and video support on `agy >= 1.5.27` alongside MCP tools |

<details>
<summary><strong>Advanced Settings, Utility Governance &amp; Maintenance Commands</strong></summary>

#### Advanced Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `AGY_UNPATCHED_OFFICIAL` | `true` (`1`) | Keep official unmodified `agy` binary in upgrader and clamp limits cleanly |
| `AGY_ACP_CLIENT_INFO_MODE` | `omit` | Controls ACP `initialize` `clientInfo`: `omit` (default, hides gateway fingerprint) or `legacy` |
| `AGY_TELEMETRY_PROXY_MODE` | `selective` | Selective loopback telemetry normalization proxy for leaf `agy` subprocesses: `selective` (default: normalizes `play.googleapis.com` Clearcut per account, blind-tunnels inference/auth hosts, blocks crash/Sentry hosts) or `off` |
| `AGY_ALLOW_LEGACY_CREDITS_PROBE` | `false` | Keeps deprecated `/credits` & `play.googleapis.com` probes off; defaults to zero-token in-ACP `/usage` and `agy usage --json` |
| `AGY_EGRESS_IP_DEDUP_GUARD` | `true` | Blocks multiple active ACP accounts sharing a verified exit IP (salted SHA-256 hash only) and aligns per-account `TZ`/`LANG` to proxy region |
| `AGY_PER_ACCOUNT_MAX_INFLIGHT` | `1` | Per-account concurrent request cap in multi-account ACP pools (`1` default serializes per-account traffic; `0` disables) |
| `AGY_POOL_HALT_ON_TOS` / `VERIFY_THRESHOLD` | `true` / `2` | Trip pool-wide routing halt (`503` + `x-should-retry: false`) on first ToS `403` or `>=2` distinct account `verification_required` hits within 24h; resume via `POST /api/pool/resume` |
| `AGY_UTILITY_LOCAL_FASTPATH` / `REUSE_SESSION` / `UPSTREAM_*` | `true` / `true` / *(empty)* | Universal 3-tier mechanical short-request governance: local title/`isNewTopic` synthesis (Tier 1), optional OpenAI/Anthropic/Gemini/Ollama or `pi-ultra` bypass (Tier 2), and tenant-isolated single-slot warm `util:pool:` reuse up to 12 turns (Tier 3) |
| `AGY_PI_ULTRA_ENABLED` / `AGY_PI_BIN` / `AGY_PI_MAX_WORKERS` / `AGY_PI_IDLE_TTL_SEC` / `AGY_PI_INTERACTION_CONTINUATION` | `auto` / `pi` / `24` / `600` / `false` | Isolated `pi-ultra/*` lane powered by `@earendil-works/pi-coding-agent` (`>=1.9.0`), with per-account OAuth sandboxes (`AGY_PI_ACCOUNTS_DIR`) and optional server-side Google Interactions continuation (`false` default to avoid `store=true` latency) |
| `AGY_DASHBOARD_PASSWORD_FILE` / `AGY_CLIENT_KEYS_FILE` | *(optional)* | File paths for `:18891` admin password(s)/`sha256:` digests and SHA-256 client key store |
| `AGY_DASHBOARD_PEERS` / `AGY_PROXY_PRESETS_FILE` | *(optional)* | Remote gateway federation (`id\|label\|url\|key;...`) and named proxy presets for `:18891` |
| `AGY_ALERT_WEBHOOK_URL` | *(empty)* | Optional async redacted webhook for `tos_tripped`, `verification_required`, and `pool_halted` (Feishu/Lark or generic JSON) |
| `AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC` / `THOUGHT_IDLE_TIMEOUT_SEC` / `STREAM_IDLE_TIMEOUT_SEC` | `360` / `480` / `180` | Timeouts waiting for first token, thought/tool-stream silence, and stream gaps (s) |
| `AGY_PREFILL_CANCEL_MIN_ELAPSED_SEC` / `GRACE_SEC` | `30` / `45` | Keep slow requests (`>=30s`) running for `45s` after client disconnect so retries reuse the result |
| `AGY_MEDIA_RELAY` / `MAX_BYTES` / `MAX_FILES` | `0` / `20971520` / `3` | Legacy `ws-media` fallback for `agy < 1.5.27` and per-file byte/count limits (`20 MiB` default) |
| `AGY_CONV_KEEP_DAYS` / `AGY_CONV_MAX_MB` / `AGY_ACP_LOG_MAX_MB` | `4` *(Compose)* / `1536` / `64` | Conversation retention days, per-account disk budget (MiB), and worker log cap (MiB) |
| `AGY_ACP_AGENT_MODE` / `AGY_BLOCKED_VERSIONS` / `AGY_UPSTREAM_MAX_RETRIES` | `auto` / `1.5.17,1.5.18` / `1` | ACP mode (`auto`/`custom`/`default`), blocked `agy` versions, and upstream retry cap |

#### Upgrading `agy` & Running Tests

```bash
# Check latest official agy version and current verification status
python3 scripts/upstream_watch.py --official-only
./scripts/agy-upgrade.sh --status

# Run full offline & race release gate (uses zero model quota)
bash scripts/verify_release_gates.sh --cross-compile
```

UI styling rules for `:18891` are in [`DESIGN.md`](DESIGN.md).
</details>

---

<a id="troubleshooting"></a>

## Troubleshooting & FAQ

<details>
<summary><strong>1. Should I use <code>pi-ultra/*</code> or the <code>agy</code> ACP lane?</strong></summary>

If you have a **Google AI Ultra** subscription and want Gemini 4 Carbon / Neon / Hydrogen / Helium with official third-party OAuth and zero ACP risk tuning, start with `pi-ultra/*`. If you have a **Google AI Pro** plan, need **Claude Opus/Sonnet 5.5**, or need **Nano Banana 3** image generation, use the unpatched `agy` ACP lane. Both run side-by-side on `:18890`.
</details>

<details>
<summary><strong>2. <code>403 permission_error</code> when calling a model or generating images</strong></summary>

That model is unchecked in the account or group allowlist. Open `:18891` -> **账号** (Accounts) -> **编辑** (Edit), enable the model (`gemini-3.1-flash-image` for images), and save.
</details>

<details>
<summary><strong>3. <code>403 Forbidden</code> when accessing from a LAN IP or reverse proxy</strong></summary>

When `AGY_API_KEYS` is empty, only `127.0.0.1` is accepted. Set `AGY_API_KEYS=sk-...` in `.env` and restart.
</details>

<details>
<summary><strong>4. Account shows <code>VALIDATION_REQUIRED</code> or returns <code>403 #3501</code></strong></summary>

- **`VALIDATION_REQUIRED` (`需要验证`)**: Google requested a browser verification on that account. Click **前往验证** (Verify), finish the check in your browser, then click **已验证, 重检** (Recheck).
- **`403 #3501` or `GEMINI_ENTERPRISE_LICENSE_NOT_VALID`**: That account's token expired or lacks entitlement. The gateway pauses only that account for 30 minutes while other accounts keep serving; re-authorize it in `:18891`.
</details>

<details>
<summary><strong>5. Mid-conversation <code>503 Service Unavailable</code> ("bound account unavailable")</strong></summary>

The account pinned to your current conversation went offline or hit a limit, and the gateway will not move mid-conversation history onto another account. Start a **new conversation** so Turn 1 picks a healthy account.
</details>

<details>
<summary><strong>6. <code>/v1/responses</code> returns <code>previous_response_not_found</code> or <code>thread_not_found</code></strong></summary>

The `previous_response_id` or session ID sent by the client expired or does not exist. Start a new session in your client.
</details>

<details>
<summary><strong>7. PDF, audio, or video returns <code>400</code> or <code>413</code></strong></summary>

On `agy >= 1.5.27`, Gemini models accept PDFs, audio, and video natively (`AGY_NATIVE_ACP_MULTIMODAL=1`, `<=20 MiB` per file and `<=30 MiB` combined per turn; exceeding limits returns `413`). Non-Gemini models accept text PDFs (`AGY_PDF_TEXT_FASTPATH=1`) and reject audio/video with `400`.
</details>

---

<a id="changelog"></a>

## Recent Releases

- **`v2.9.6` (2026-12-28)**: Selective telemetry normalization proxy (`AGY_TELEMETRY_PROXY_MODE=selective`), `agy 1.6.4` unified OAuth compatibility, subprocess isolation, and Pi Ultra `pi 1.12.0` stability hardening (cumulative `v2.9.5` - `v2.9.6`):
  - **Selective Local Telemetry Normalization Proxy (`A + B1a`, Zero New Dependencies)**: Lazy loopback proxy (`AGY_TELEMETRY_PROXY_MODE=selective` default, `off` to disable) with one pre-signed `play.googleapis.com` ECDSA cert (`<32 KiB`, zero overhead when ACP is idle) and merged system+local `SSL_CERT_FILE` bundle (fail-safe auto-degradation if no host CA bundle exists). Silently blocks crash/Sentry/Firebase logging domains with `502`, selectively normalizes `play.googleapis.com/log` Clearcut protobufs (honest host OS/arch, deterministic 32-hex per-account `host_identifier`, container metadata & account path scrubbing, lossless unknown fields, fail-closed on corrupt/oversized gzip), and blind-tunnels all inference/auth hosts (`cloudcode-pa`, `aicode`, `oauth2`, `accounts.google.com`) over raw TCP `CONNECT` (`direct`/`http`/`https`/`socks5`/`socks5h`, strict fail-closed + SSRF guard) while hiding upstream proxy passwords from leaf `/proc/<pid>/environ`.
  - **Subprocess Isolation, Strict `/usage` Validation & `agy 1.6.4` Unified OAuth Compatibility**: Isolated leaf `XDG_*` and account-ID-free hashed `TMPDIR`, switched child gateway `AGY_DEFAULT_CWD` and OAuth/quota/model probe `cmd.Dir` to a neutral read-only empty directory, added strict `parseAndValidateOfficialUsageJSON` bounds (`<=1 MiB`, `[0,1]` fraction checks, RFC3339 normalization, control-char stripping), and added full support for `agy 1.6.4+` `antigravity-oauth-token-unified` (+ `-session`) across isolated app-data symlinks, `HasOAuthToken`, OAuth login/import, and local/prod upgraders.
  - **Pi Ultra Streaming Keepalive, OpenAI Folding, Anti-Correlation & `pi 1.12.0` (`v2.9.5`)**: Removed the false-positive `45s` upstream prefill watchdog, restored unconditional `18s` SSE keepalives with `15s` same-account in-place local RPC respawn, fixed OpenAI `Chat`/`Responses` mid-conversation `system`/`developer` & trailing `user` folding to preserve `parked_resume`, extended sticky TTL to `6h` with `TouchStickyKey` and same-account pinning for established sessions on `503 high demand`, upgraded `deploy/Dockerfile` `PI_AGENT_VERSION=1.12.0`, and aligned auth-expiry classification with `pi 1.12.0` error copy.
- **`v2.9.4` (2026-12-26)**: Pi Ultra streaming resilience, cache-aware scheduling, Claude Code hook compatibility, and `pi 1.11.0` hardening (cumulative `v2.9.2` - `v2.9.4`):
  - **4-Protocol SSE Keepalive Heartbeats & Pre-Stream `401` Failover**: Bounded pre-stream peek (`18s`) and periodic `15s` SSE keepalives (`: ping`, Anthropic `event: ping`, and Gemini mid-thinking / mid-toolcall heartbeats) prevent 60s/90s/180s client/proxy `499` timeouts on deep reasoning turns without skewing TTFT telemetry; post-ping errors emit spec-compliant SSE error frames (including Responses `response.created` -> `response.in_progress` -> `response.failed`). Added pre-stream `401 authentication_error` failover across healthy peers while strictly blocking `403` ToS cascade, plus a `4s` turn-owned `AbortBestEffort` settlement watchdog.
  - **Cache-Aware `quota-balanced` & Malformed Recovery**: Weighted `quota-balanced` routing by each account's recent 7-day non-cold-start warm cache efficiency (`[0.30, 1.00]`, automatically resetting `CacheStatsResetAt` when swapping to a different Google account); evicted workers on `malformed response` and automatically rotated a session off an account after 2 consecutive malformed errors.
  - **Claude Code Hook Compatibility, TTFT & Proxy Token Probe Hardening**: Folded Anthropic `messages[]` `role: "system"` entries (such as Claude Code `hookSpecificOutput.additionalContext`) into adjacent turns to preserve `LastUserText`, `warm_reuse`, and `parked_resume`; defaulted `AGY_PI_INTERACTION_CONTINUATION=false`, `AGY_PI_MAX_WORKERS=24`, and unconditional `set_auto_retry: false` (eliminating mid-stream splice and lowering TTFT); enforced `NODE_USE_ENV_PROXY=1` + `NODE_OPTIONS=--network-family-autoselection-attempt-timeout=2000` + `--min-expiry 1m` + 3-attempt retry on `pi auth print-bearer-token`, upgraded `deploy/Dockerfile` `PI_AGENT_VERSION=1.11.0`, and refined the `:18891` Pi Ultra account matrix & label reset UX.
- **`v2.9.1` (2026-12-21)**: Added automatic Google account email/name detection for Pi Ultra OAuth accounts via official OIDC UserInfo over each account's fail-closed proxy (zero `auth.json` reads), with automatic label fill and full `:18891` dashboard display.
- **`v2.9.0` (2026-12-21)**: Zero-leak ACP hardening, `agy 1.6.1` alignment, and universal 3-tier mechanical short-request governance:
  - **Zero-Token In-ACP Quota & Wire Hygiene**: Switched primary quota polling to in-ACP `/usage` (zero `play.googleapis.com`, zero `github.com`, zero tokens) with `agy usage --json` fallback, gated legacy `/credits` behind `AGY_ALLOW_LEGACY_CREDITS_PROBE=false`, replaced `agy models` spawning with zero-token ACP `session/new` `configOptions` discovery, defaulted `AGY_ACP_CLIENT_INFO_MODE=omit`, injected `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1`, muted quota polling on halted/ToS/verify accounts, and consumed native ACP `usage_update._meta.antigravity.turnUsage`.
  - **Multi-Account Egress Isolation & Safer Defaults**: Defaulted ACP routing to `fill-first`, `PreStreamFailover=false`, and `AGY_PER_ACCOUNT_MAX_INFLIGHT=1`; added pool-wide active-account `AGY_EGRESS_IP_DEDUP_GUARD=true` using salted SHA-256 digests and proxy-region `TZ`/`LANG` alignment.
  - **Universal 3-Tier Utility Governance & `agy 1.6.1` Parity**: Added local Tier-1 title/`isNewTopic` fastpath (`AGY_UTILITY_LOCAL_FASTPATH=true`), optional pluggable Tier-2 external bypass (`AGY_UTILITY_UPSTREAM_*`), and Tier-3 tenant-isolated single-slot warm `util:pool:` reuse up to 12 turns (`rollover_util_pool_cap`); updated `tools/agy_extra_patch.py` and `tools/agy_media_strict_check.py` fail-closed for `agy 1.6.1`.
- **`v2.8.2` (2026-12-21)**: Added **Gemini Helium** (`gemini-helium` / `helium` / `gemini-4-helium`) across both `agy` ACP (PR #14 + served-model normalization) and `pi-ultra/gemini-helium` (`minimal` through `xhigh`); added server-side Google Interactions continuation (`store: true` + `previous_interaction_id` + incremental `input`, `AGY_PI_INTERACTION_CONTINUATION=true`) in `pi_ultra_bridge.js`; calibrated Pi Ultra USD telemetry to official flat Gemini API pricing with automatic historical repricing, isolated per-account metrics across in-place OAuth swaps via `lastLoginAt`, and cleared expired `cooldownReason` entries.
- **`v2.8.1` (2026-12-16)**: Added **Quota-Balanced (`quota-balanced`)** remaining-allowance scheduling for the Pi Ultra multi-account pool, classified transient `malformed response` errors as retryable `503 transient_upstream_error`, cleared expired `CooldownReason` on `RecordSuccess`, and added an image-only user message `[image]` placeholder guard.
- **`v2.8.0` (2026-12-15)**: Added the isolated **Pi Ultra (`pi-ultra/*`)** multi-account OAuth lane powered by `@earendil-works/pi-coding-agent` (`pi --mode rpc`) across all four API protocols, with `pi_ultra_bridge.js` parked tool-call relay, proxy region probing, `:18891` dashboard parity, 5-tuple subagent slot isolation, and `429`/`503` pre-stream recovery.

<details>
<summary><strong>Earlier Releases (v2.3.24 - v2.7.0)</strong></summary>

- **`v2.7.0` (2026-12-12)**: Defaulted `AGY_UNPATCHED_OFFICIAL=true` (`512K`/`256K` official caps, `step_type=23` checkpoint-aware calibration), disabled cross-account replay on `verification_required` and ToS `403`, added persistent `verify-required` markers and 24h `PoolHaltState` (`AGY_POOL_HALT_ON_TOS=true`), disabled automatic WAF bisect (`AGY_WAF_AUTOBISECT=false`), added rate-limited CSRF-guarded `POST /api/waf/bisect`, and added redacted `AGY_ALERT_WEBHOOK_URL` alerts.
- **`v2.6.0` (2026-12-10)**: Added native Gemini ACP multimodal (`AGY_NATIVE_ACP_MULTIMODAL=1`) for PDFs, audio, and video alongside MCP tools with KV cache preservation (`<=20 MiB` per file, `<=30 MiB` combined per turn) and automatic fallback.
- **`v2.5.0` - `v2.5.4` (2026-12-08 - 2026-12-10)**: 3-wave SQLite/CAS storage, O(1) `/metrics`, zero-copy routing scanner, `blob_cas` deduplication, adaptive memory governor, MCP Schema Draft 2020-12 sanitization, Nano Banana 3 image alias & capacity retry, and `agy 1.5.26+` `eagerMcpServers`.
- **`v2.4.0` - `v2.4.8` (2026-11-29 - 2026-12-04)**: Default Agent 1x mode + live `:18891` Agent Mode toggle, separate `:18891` admin auth & SHA-256 `agy-ck-*` client keys, native macOS PTY OAuth, `tool_stream_idle` & `thought_idle` 480s phases, dual-window quota capacity inference, and December 1 Carbon `$4/$0.20/$20` era-aware pricing.
- **`v2.3.24` - `v2.3.27` (2026-11-27 - 2026-11-28)**: Unified 3-protocol `gemini-3.1-flash-image`, zero-copy image streaming, idle/burst worker hibernation, 5-hour tool check presets, and Ultra 5x detection (PR #10).
</details>

---

## License

Released under the [MIT License](LICENSE).
