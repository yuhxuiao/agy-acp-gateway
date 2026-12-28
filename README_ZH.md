<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-zh-dark.svg" />
    <img src="assets/banner-zh-light.svg" alt="agy-acp-gateway：单文件 Go 四协议网关，支持官方原版 agy ACP 与 Google AI Ultra 第三方 OAuth 双通道" width="780" />
  </picture>
</p>

<p align="center">
  <strong>用自己的 Google AI Pro / Ultra 订阅，直接驱动 Claude Code、Codex CLI、Cursor、Cline、Pi 与 OpenCode。</strong><br />
  单个纯 Go 程序在 <code>:18890</code> 提供标准 <strong>Anthropic</strong>、<strong>OpenAI</strong>、<strong>Google Gemini</strong> 接口，底层同时托管两条隔离的官方通道：<strong>零补丁原版 <code>agy</code> ACP</strong> 与 <strong>Google AI Ultra 第三方官方 OAuth (<code>pi-ultra/*</code>)</strong>。
</p>

<p align="center">
  <a href="./README.md"><strong>English</strong></a> &nbsp;·&nbsp;
  <a href="./README_ZH.md"><strong>简体中文</strong></a> &nbsp;·&nbsp;
  <a href="#choose-your-lane"><strong>通道选型</strong></a> &nbsp;·&nbsp;
  <a href="#quick-start"><strong>快速开始</strong></a> &nbsp;·&nbsp;
  <a href="#client-setup"><strong>客户端配置</strong></a> &nbsp;·&nbsp;
  <a href="#pi-ultra-oauth"><strong>Pi Ultra OAuth</strong></a> &nbsp;·&nbsp;
  <a href="#models"><strong>模型与多模态</strong></a> &nbsp;·&nbsp;
  <a href="#image-generation"><strong>生图与改图</strong></a> &nbsp;·&nbsp;
  <a href="#multi-account"><strong>多账号与防风控</strong></a> &nbsp;·&nbsp;
  <a href="#configuration-reference"><strong>接口与配置</strong></a> &nbsp;·&nbsp;
  <a href="#troubleshooting"><strong>常见问题</strong></a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.26%2B_%E9%9B%B6CGO-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.26+ 零 CGO" />
  <img src="https://img.shields.io/badge/%E5%8D%8F%E8%AE%AE-Anthropic_%7C_OpenAI_%7C_Gemini-0856F5?style=flat-square&logoColor=white" alt="Anthropic、OpenAI 与 Gemini 接口" />
  <img src="https://img.shields.io/badge/%E5%8F%8C%E5%AE%98%E6%96%B9%E9%80%9A%E9%81%93-agy_ACP_%2B_Pi_Ultra_OAuth-0F766E?style=flat-square" alt="官方 agy ACP 与 Pi Ultra OAuth 双通道" />
  <img src="https://img.shields.io/badge/%E4%BA%8C%E8%BF%9B%E5%88%B6-%E9%BB%98%E8%AE%A4%E9%9B%B6%E8%A1%A5%E4%B8%81%E5%8E%9F%E7%89%88-B45309?style=flat-square" alt="默认零补丁官方原版" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-22c55e?style=flat-square" alt="MIT License" /></a>
</p>

---

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/arch-overview-zh-dark.png" />
    <img src="assets/arch-overview-zh-light.png" alt="agy-acp-gateway 架构图：四协议客户端经通用三层短请求治理进入隔离的官方原版 agy ACP 与 Pi Ultra OAuth 双通道" width="960" />
  </picture>
</p>

## 为什么自建 `agy-acp-gateway`

大多数编码工具要么绑定单一 IDE，要么按量烧 API 账单。`agy-acp-gateway` 部署在本地或 Linux 服务器上（`:18890` 对外提供 API，`:18891` 提供网页管理后台），让你在熟悉的客户端里直接调用个人 Google AI Pro / Ultra 额度：

- **完整保留客户端原生工具循环**：`Claude Code`、`Codex CLI`、`Cursor`、`Cline`、`Pi` 与 `OpenCode` 继续运行各自的工具集、系统提示词和 Agent 循环。网关通过临时 MCP 桥（`agy` ACP）或 `pi_ultra_bridge.js`（`pi-ultra/*`）挂起工具调用，等客户端回传工具结果后再续跑同一轮。
- **零补丁原版与 `v2.9.0` 协议级风控基线**：默认直接运行官方原版 `agy`（`AGY_UNPATCHED_OFFICIAL=true`），在 ACP `initialize` 中省略自定义 `clientInfo`（`AGY_ACP_CLIENT_INFO_MODE=omit`），改走 ACP 内置 `/usage` 零 Token 查额度（不碰 `play.googleapis.com` 与 `github.com`）；多号池默认开启加盐 SHA-256 出口 IP 去重（`AGY_EGRESS_IP_DEDUP_GUARD=true`）、代理地区 `TZ`/`LANG` 对齐，并在命中 ToS `403` 或重复 `verification_required` 时自动全池停流。
- **通用三层机械短请求治理**：会话自动命名、`isNewTopic` 话题判定这类高频机械短请求，默认本地直接合成，零上游请求（`AGY_UTILITY_LOCAL_FASTPATH=true`）；也支持按需外接任意 OpenAI / Anthropic / Gemini / Ollama 端点分流（`AGY_UTILITY_UPSTREAM_*`）；未命中本地快路径时，串行复用单槽暖会话 `util:pool:`（满 12 轮自动轮换，`AGY_UTILITY_REUSE_SESSION=true`）。Pro、Ultra 与开源部署均可直接启用，不绑定 `pi-ultra`。
- **单文件低内存，适合多号服务器常驻**：零 CGO 静态二进制（`linux_amd64`、`linux_arm64`、`darwin_amd64`、`darwin_arm64`），内置 `:18891` 网页后台、独立后台密码（`AGY_DASHBOARD_PASSWORD`）与 SHA-256 受限客户端 Key（`agy-ck-*`），空闲进程自动休眠，6 GB 内存可并跑约 20 个并发会话。

---

<a id="choose-your-lane"></a>

## 双官方通道选型对比

两条通道共用 `:18890` 接口和 `:18891` 控制台，但账号目录、OAuth 凭据、代理配置、进程池和账单统计完全隔离。

| 对比维度 | 通道 A：官方原版 `agy` ACP | 通道 B：第三方官方 OAuth (`pi-ultra/*`) |
| :--- | :--- | :--- |
| **适用人群** | Google AI Pro / Ultra 账号、需要 Claude Opus/Sonnet 5.5 或 Nano Banana 3 生图 | 拥有 **Google AI Ultra** 订阅、想低门槛直连官方第三方月度额度 |
| **底层官方 CLI** | 官方零补丁 `agy`（推荐 `1.6.1+`；默认拦截 `1.5.17`/`1.5.18`） | 官方 `@earendil-works/pi-coding-agent`（`>= 1.9.0`，`pi --mode rpc`） |
| **是否修改二进制** | 否（默认 `AGY_UNPATCHED_OFFICIAL=true`） | 否 |
| **模型调用写法** | 标准模型名（`gemini-4-carbon`、`claude-opus-5-5` 等） | 显式加 `pi-ultra/` 前缀（`pi-ultra/gemini-4-carbon` 等） |
| **上下文与缓存** | `agy 1.6.1+` 原生 `1M` 窗口、粘性暖会话、原生 ACP 多模态 | `1M` 窗口、Google Interactions 服务端延续（`store: true`）保前缀缓存 |
| **默认调度与容错** | `fill-first`、关流前跨号重放、单号单并发、加盐 SHA-256 出口 IP 去重 | `quota-balanced` 余量优先、代理地区探活（自动标红 `HK`）、`429`/`503` 流前自愈 |
| **条款边界** | 使用官方 Google Antigravity CLI 登录态（`agy acp`） | 遵循 Google [Unpaid Services 条款](https://ai.google.dev/gemini-api/terms#unpaid-services) |

---

<a id="quick-start"></a>

## 快速开始（默认零补丁）

### 环境要求

- 系统：Linux（`linux_amd64`、`linux_arm64`）、macOS（`darwin_amd64`、`darwin_arm64`）或 Windows WSL2。
- 网关程序：直接从 [GitHub Releases](https://github.com/yuhxuiao/agy-acp-gateway/releases) 下载预编译包，或安装 Go `1.26+` 从源码编译。
- 启用通道 A（`agy` ACP）：安装官方 `agy` 至 `~/.local/bin/agy`（推荐 `1.6.1+`；`1.5.16` 与 `>=1.5.19` 均为 `1.0x` 计费，`1.5.17` 与 `1.5.18` 默认拦截）。
- 启用通道 B（`pi-ultra/*`）：安装官方 Pi CLI（`npm i -g @earendil-works/pi-coding-agent`），或在 Docker 构建时传入 `INSTALL_PI_CLI=1`。

### 1. 准备二进制文件

```bash
git clone https://github.com/yuhxuiao/agy-acp-gateway.git
cd agy-acp-gateway
mkdir -p bin

# 编译网关（或直接从 GitHub Releases 下载对应架构压缩包解压到 bin/agy-acp-gateway）
cd go-gateway && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ../bin/agy-acp-gateway . && cd ..

# 直接复制官方原版 agy（不改动 ~/.local/bin/agy，agy 1.6.1+ 无需打任何补丁）
cp ~/.local/bin/agy bin/agy-acp-900k
chmod 555 bin/agy-acp-900k
```

<details>
<summary><strong>可选：仅旧版 <code>agy &lt;= 1.5.x</code> 才需要的 900K 上下文补丁</strong></summary>

官方 `agy 1.6.1+` 已原生提供 `1M` 窗口与会话级 `SessionID`，网关默认 `AGY_UNPATCHED_OFFICIAL=true` 零补丁运行。仅当你刻意固定旧版 `agy <= 1.5.x` 并设 `AGY_UNPATCHED_OFFICIAL=false` 时才需运行（需 Python `3.10+`）：

```bash
python3 third_party/agy-context-unlock/agy-patch.py --binary bin/agy-acp-900k --acp-only --in-place --no-backup
python3 tools/agy_extra_patch.py --binary bin/agy-acp-900k --in-place
```
</details>

### 2. 启动服务

**方式一：Docker Compose（推荐服务器部署）**

```bash
cp .env.example deploy/.env
# 编辑 deploy/.env，设置 AGY_API_KEYS（建议同时设 AGY_DASHBOARD_PASSWORD；如需代理再填 AGY_UPSTREAM_PROXY）
docker compose -f deploy/docker-compose.yml up -d --build
```

> **安全升级容器**：重新构建前先给线上运行容器的 `.Image` 打回滚标签，再用单条原子命令完成重启（或使用脱离运行的 `deploy/prod-upgrader/hot_deploy.sh`），切勿把 `stop` 与 `up` 拆成两次独立操作：
> ```bash
> cd deploy
> IMG="$(docker inspect -f '{{.Image}}' agy-acp-gateway)" && docker image tag "$IMG" "agy-acp-gateway:prev-gw-$(printf '%.12s' "${IMG#sha256:}")"
> docker compose build agy-acp-gateway
> docker compose stop -t 20 agy-acp-gateway && docker compose up -d --no-build agy-acp-gateway
> ```

**方式二：本机直接运行**

```bash
cp .env.example .env
# 编辑 .env，设置 AGY_API_KEYS（建议同时设 AGY_DASHBOARD_PASSWORD；如需代理再填 AGY_UPSTREAM_PROXY）
./scripts/gw.sh start
```

验证存活：

```bash
curl -fsS http://127.0.0.1:18890/healthz
# 预期返回: {"ok":true}
```

### 3. 登录 Google 账号

浏览器打开 `http://127.0.0.1:18891/`（用户名任意填写，密码填 `.env` 里的 `AGY_DASHBOARD_PASSWORD`，未设置时回退用 `AGY_API_KEYS`）：

- **通道 A（`agy` ACP）**：点击右上角 **账号** -> **新增账号槽位**，选好代理并保存；再点 **生成 Google 授权链接** 在本地浏览器登录（原生支持 Linux、macOS `darwin_arm64`/`darwin_amd64`、WSL2 与 Docker）。跳转至 `http://localhost:.../?code=...` 显示无法访问属于正常现象，将地址栏完整链接粘贴回弹窗提交即可。也可直接粘贴 `antigravity-oauth-token` JSON，或对主账号执行 `./bin/agy-acp-900k login`。
- **通道 B（`pi-ultra/*`）**：切到 **Pi Ultra** 标签 -> 添加账号槽位并选择非受限地区代理 -> 点击 **授权登录** 完成 Google 授权，粘贴 `http://127.0.0.1:...` 完整回调链接提交。

### 4. 发送首条测试请求

```bash
curl -sS http://127.0.0.1:18890/v1/chat/completions \
  -H "Authorization: Bearer sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-4-hydrogen",
    "reasoning_effort": "low",
    "messages": [{"role": "user", "content": "回复 READY"}]
  }'
```

---

<a id="client-setup"></a>

## 客户端配置

| 客户端 / SDK | 接口路径 | Base URL | 鉴权方式 |
| :--- | :--- | :--- | :--- |
| **`Claude Code`** | `/v1/messages` | `http://127.0.0.1:18890` | `x-api-key` / `ANTHROPIC_API_KEY` |
| **`Codex` CLI** | `/v1/responses` | `http://127.0.0.1:18890/v1` | `Authorization: Bearer` |
| **Cursor / `Cline` / `Roo Code` / `OpenCode`** | `/v1/chat/completions` | `http://127.0.0.1:18890/v1` | `Authorization: Bearer` |
| **Gemini CLI / `google-genai` SDK** | `/v1beta` | `http://127.0.0.1:18890` | `x-goog-api-key` 或 `?key=` |
| **Pi Coding Agent** | `/v1/messages` 或 `/v1/responses` | `http://127.0.0.1:18890` | `x-api-key` / `Bearer` |

### `Claude Code`

```bash
export ANTHROPIC_BASE_URL="http://127.0.0.1:18890"
export ANTHROPIC_API_KEY="sk-your-master-key"
export ANTHROPIC_MODEL="gemini-4-carbon-medium"          # 或 pi-ultra/gemini-4-carbon-high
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

### OpenAI SDK / 通用客户端

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:18890/v1",
    api_key="sk-your-master-key",  # 可加 @acct:账号ID 或 @group:分组ID 指定账号或分组
)

resp = client.chat.completions.create(
    model="gemini-4-neon",
    reasoning_effort="high",
    messages=[{"role": "user", "content": "用三句话讲清楚 Go context 的取消传递。"}],
)
print(resp.choices[0].message.content)
```

### Google Gemini `/v1beta`

```bash
curl -sS "http://127.0.0.1:18890/v1beta/models/gemini-4-hydrogen:generateContent" \
  -H "x-goog-api-key: sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "contents": [{"role": "user", "parts": [{"text": "列出 Raft 选主的三个关键条件。"}]}],
    "generationConfig": {"thinkingConfig": {"thinkingLevel": "HIGH"}}
  }'
```

---

<a id="pi-ultra-oauth"></a>

## 第三方官方 OAuth 通道 (`pi-ultra/*` · Google AI Ultra)

底层封装官方 `@earendil-works/pi-coding-agent`（`>= 1.9.0`，`pi --mode rpc`），把个人 **Google AI Ultra** 第三方月度额度直接转成标准 Anthropic、OpenAI 与 Gemini API。

### 相比直接裸跑 Pi CLI 多了什么

- **跨工具复用同一份额度**：`Claude Code`、`Codex`、`Cursor`、`Pi`、`OpenCode` 通过内置 `pi_ultra_bridge.js` 工具挂起中继，继续使用各自原生工具链与多轮上下文。
- **多账号余量均衡与地区探活**：在 `:18891` -> **Pi Ultra** 管理多个 Ultra 账号，分号绑定代理并探测真实出口 IP 与 Google 地区可用性（自动拦阻 `HK` 等受限出口），按官方 Gemini API 单价追踪消耗，支持 `quota-balanced`（余量优先）、`round-robin`、`least-loaded`、`priority-weighted` 与 `manual-active` 五种策略。
- **多轮暖复用与流前自愈**：在多轮对话与工具挂起恢复间复用常驻 `pi --mode rpc` 会话（默认 `AGY_PI_INTERACTION_CONTINUATION=false` 以规避 Google Interactions `store=true` 持久化额外延迟，保留按需开启开关），无条件禁用 `pi` 内部自动重试以杜绝流式响应拼接损坏；遇到 `429`（含 `parked_resume`）、地区受限、代理抖动、快速 `503` 高负载或偶发 `malformed response` 时在首包前自动换号重试。

### 支持的 `pi-ultra/*` 模型

| 模型 ID | 上下文窗口 | 支持思考档位后缀 | 说明 |
| :--- | :--- | :--- | :--- |
| **`pi-ultra/gemini-4-carbon`** | `1M` | `-low`, `-medium`, `-high` | 主力编码与长上下文模型，隐式缓存稳定 |
| **`pi-ultra/gemini-4-neon`** | `1M` | `-low`, `-medium`, `-high`, `-xhigh` | 高速主力推理模型 |
| **`pi-ultra/gemini-4-hydrogen`** | `1M` | `-low`, `-medium`, `-high`, `-xhigh` | 高吞吐轻量模型 |
| **`pi-ultra/gemini-helium`** | `1M` | `-minimal`, `-low`, `-medium`, `-high`, `-xhigh` | Gemini Helium（支持 `pi-ultra/helium` 别名） |
| **`pi-ultra/gemini-3.5-flash-lite`** | `1M` | `-minimal`, `-low`, `-medium`, `-high` | 低延迟辅助与分类模型 |

```bash
# 示例：在 Claude Code 中调用 Google AI Ultra 第三方官方 OAuth 月度额度
export ANTHROPIC_BASE_URL="http://127.0.0.1:18890"
export ANTHROPIC_API_KEY="sk-your-master-key"
export ANTHROPIC_MODEL="pi-ultra/gemini-4-carbon-high"
claude
```

> **通道隔离与条款**：仅显式传入 `pi-ultra/*` 模型名（或请求头 `X-Agy-Channel: pi-ultra`）才会进入该通道，与 `agy` ACP 账号、凭据和进程池严格分离。Google AI Ultra 第三方月度额度遵循 Google [Unpaid Services 条款](https://ai.google.dev/gemini-api/terms#unpaid-services)。

---

<a id="models"></a>

## 模型与多模态输入

### 官方 `agy` ACP 支持的模型

| 模型 ID | 所属额度池 | 原生窗口 (`agy 1.6.1+`) | 思考档位 | 常用别名 |
| :--- | :--- | :--- | :--- | :--- |
| **`gemini-4-carbon`** *(默认)* | Gemini 池 | `1M` | `low`, `medium`, `high` | `carbon` |
| **`gemini-4-neon`** | Gemini 池 | `1M` | `low`, `medium`, `high`, `xhigh` | `neon` |
| **`gemini-4-hydrogen`** | Gemini 池 | `1M` | `low`, `medium`, `high`, `xhigh` | `hydrogen`, `gemini-flash`, `gemini-2.5-flash*` |
| **`gemini-helium`** | Gemini 池 | `1M` | `low`, `medium`, `high`, `xhigh` | `helium`, `gemini-4-helium` |
| **`claude-opus-5-5`** | Claude / GPT 池 | `1M` | `low`, `medium`, `high` | `agy-opus` |
| **`claude-sonnet-5-5`** | Claude / GPT 池 | `1M` | `low`, `medium`, `high` | `agy-sonnet` |
| **`gemini-pro-orchestrator`** | Gemini 池 | `1M` | 固定 `high` | `gemini-pro-orchestrator*` |
| **`gemini-pro-orchestrator-neon`** | Gemini 池 | `1M` | 固定 `high` | `gemini-pro-orchestrator-neon*` |
| **`gemini-pro-orchestrator-argon`** | Gemini 池 | `1M` | 固定 `high` | `gemini-pro-orchestrator-g1-pro` |
| **`gemini-3.1-flash-image`** | Gemini 池 | 生图 / 参考图编辑 | 无 | `gemini-nano-banana-3`, `gemini-3.1-flash-image-preview` |

- **思考档位**：默认 `medium`。支持请求体传 `reasoning_effort`、`thinking.budget_tokens`、`output_config.effort`、`thinkingLevel`，也可在模型名后直接拼 `-low`、`-medium`、`-high`、`-xhigh`。
- **模型目录与结构化输出**：`GET /v1/models` 与 `GET /v1beta/models` 按当前 Key 白名单返回可用模型与 `max_input_tokens`；四协议均支持 JSON Schema 输出（`response_format`、`output_config.format`、`responseJsonSchema`）。
- **旧模型平滑兼容**：上游下线的 `gemini-3.8-flash`、`gemini-4-argon` 与 `gpt-oss-120b-medium` 已从列表隐藏，但仍保留别名映射；若客户端写死了 `claude-sonnet-*` 或 `claude-opus-*`，设 `AGY_ROUTE_CLAUDE_NAMES=1` 即可自动路由。

### 图片、PDF 与音视频输入

- **图片与文本附件**：支持 `PNG`、`JPEG`、`WEBP`、`GIF`、`HEIC`、`HEIF`（单张 `<=10 MiB`，纯图单次 `<=32 MiB`）以及 UTF-8 代码/纯文本（`<=2 MiB`）。
- **Gemini 原生 ACP 多模态（`AGY_NATIVE_ACP_MULTIMODAL=1`，`agy >= 1.5.27` 默认开启）**：扫描版或文字版 PDF、音频（`mp3`、`wav`、`m4a`、`ogg`、`flac`、`opus`、`aac`）与视频（`mp4`、`webm`、`mov`）直接走常规 `ws-bridge` 会话，**可与 MCP 工具调用共存并保留多轮 KV 缓存**（单文件 `<=20 MiB`，单轮图文与媒体合计 `<=30 MiB`）。
- **文字版 PDF 快路径与旧版回退**：非 Gemini 模型默认走纯 Go 文字提取（`AGY_PDF_TEXT_FASTPATH=1`）。若使用旧版 `agy < 1.5.27`，可设 `AGY_MEDIA_RELAY=1` 通过 `ws-media` 处理不带 `tools` 的 Gemini 扫描 PDF 与音视频。

---

<a id="image-generation"></a>

## 生图与改图 (`gemini-3.1-flash-image` / `gemini-nano-banana-3`)

先在 `:18891` 账号白名单勾选 `gemini-3.1-flash-image`。支持画幅 `1:1`、`2:3`、`3:2`、`3:4`、`4:3`、`9:16`、`16:9`（或 OpenAI `size`）、单次 `n=1..4` 张、`1..3` 张参考图改图，以及 `output_format` `"jpeg"`（默认）或 `"png"`。

### 1. OpenAI `/v1/images/generations` 与 `/v1/images/edits`

```bash
# 文生图
curl -sS http://127.0.0.1:18890/v1/images/generations \
  -H "Authorization: Bearer sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-nano-banana-3",
    "prompt": "浅木桌面上的银色机械键盘与咖啡杯，自然光摄影",
    "aspect_ratio": "16:9",
    "n": 1,
    "output_format": "jpeg",
    "response_format": "b64_json"
  }'

# 带参考图改图（支持 1..3 张 image[]）
curl -sS http://127.0.0.1:18890/v1/images/edits \
  -H "Authorization: Bearer sk-your-master-key" \
  -F "model=gemini-3.1-flash-image" \
  -F "prompt=把这张草图改成干净的黑白工程线稿" \
  -F "aspect_ratio=3:2" \
  -F "output_format=png" \
  -F "image[]=@./sketch.png"
```

### 2. OpenAI `/v1/chat/completions` 与 Google Gemini `/v1beta`

只支持聊天接口的中转（如 `gpt-load`、`new-api`）可直接传 `"model": "gemini-3.1-flash-image"` 走 `/v1/chat/completions`（返回 Markdown `![image](data:image/jpeg;base64,...)`），或直接调 `/v1beta/models/gemini-3.1-flash-image:generateContent` 并传 `generationConfig.imageConfig.aspectRatio`。

---

<a id="multi-account"></a>

## 多账号管理与防风控基线

在 `:18891` -> **账号** 或 **Pi Ultra** 添加多个 Google 账号（自动识别 Pro、Ultra 5x、Ultra 20x）。每个账号目录相互隔离，可独立配置直连或 HTTP/HTTPS/SOCKS5 代理并编组。

### 路由策略与密钥作用域

面板顶栏可实时切换 ACP 分配策略：`优先填满 (fill-first)`（默认，优先把单号用暖减少多号关联）、`轮询调度`、`平滑加权`、`最轻负载`、`手动指定`；并支持一键热切 **运行模式**（`自定义纯净 --agent ws-bridge` 与 `官方默认 + PreToolUse 安全钩子`）。备用账号可设为 `备用溢出 (Standby)`，仅在主力满载或限流时接管。

| 调用需求 | 客户端写法 | 说明 |
| :--- | :--- | :--- |
| **走全局号池** | `Bearer <主Key>` | 按面板当前策略自动选健康账号 |
| **指定某个账号** | `Bearer <主Key>@acct:<账号ID>` | 也可传请求头 `X-Agy-Account: <账号ID>` |
| **指定某个账号分组** | `Bearer <主Key>@group:<分组ID>` | 也可传请求头 `X-Agy-Group: <分组ID>` |
| **面板签发的客户端 Key** | `Bearer agy-ck-...` | 在 `:18891` 签发（仅存 SHA-256 摘要于 `client_keys.json`），支持绑定全局/分组/单号与模型白名单；访问 `:18891` 严格返回 `401` |
| **发给下游的受限 Key** | `Bearer <专属Key>` | 在账号或分组里配置的专属 Key，无法登录 `:18891` 后台 |

### 默认防关联与熔断机制 (`v2.9.0`)

- **不静默跨号重放同一载荷**：ACP 多号池默认 `fill-first`、`PreStreamFailover=false` 与 `AGY_PER_ACCOUNT_MAX_INFLIGHT=1`，避免单号出错时立刻把相同提示词重放到兄弟账号（可在 `:18891` 按需开启首轮容错）。第 2 轮起严格固定原账号，保住前缀缓存。
- **出口 IP 去重与地区时区对齐**：默认启用 `AGY_EGRESS_IP_DEDUP_GUARD=true`（仅保存加盐 SHA-256 摘要，不落盘明文 IP），阻止共享同一已验证出口 IP 的多个活跃 ACP 账号同时参与调度，并按代理出口地区自动对齐子进程 `TZ` 与 `LANG`。
- **ToS / 验证全池硬熔断**：任一账号命中 ToS `403` 或 24 小时内有 `>=2` 个不同账号触发 `verification_required` 时，网关立刻全池停流（返回 `503` + `x-should-retry: false`）并静默后台额度探测，直至人工通过 `POST /api/pool/resume` 或面板顶栏确认恢复。
- **5 小时工具安全检查防超限**：`Claude Code`、`Codex` 每次调本地工具会消耗官方 `agy` 的 5 小时免费检查配额。网关会在逼近上限前把新工具会话切给更充裕的账号（面板支持 `80%` / `88%` / `93%` 档位）。

---

<a id="configuration-reference"></a>

## 接口与配置参考

### 端口与接口

`:18890` 提供 AI 接口，`:18891` 提供管理后台（公网反代时只暴露 `:18890`）：

| 端口 | 路径 | 说明 |
| :--- | :--- | :--- |
| `:18890` | `GET /healthz` | 存活检查（免鉴权） |
| `:18890` | `GET /v1/models`, `GET /v1beta/models` | 当前 Key 可用模型列表与 `max_input_tokens` |
| `:18890` | `POST /v1/messages`, `/v1/messages/count_tokens` | Anthropic Messages 接口 |
| `:18890` | `POST /v1/chat/completions`, `/v1/responses` | OpenAI Chat 与 Responses 接口 |
| `:18890` | `POST /v1/images/generations`, `/v1/images/edits` | OpenAI 文生图与参考图改图接口 |
| `:18890` | `POST /v1beta/models/{model}:generateContent` / `:streamGenerateContent` | Google Gemini REST 接口 |
| `:18891` | `GET /`, `/api/dashboard`, `/api/accounts*`, `/api/pi-ultra*`, `/api/client-keys*`, `/api/upgrade*` | 网页后台、ACP 与 Pi Ultra 账号管理、客户端 Key 接口（需 `AGY_DASHBOARD_PASSWORD`，未设置时回退主 Key） |
| `:18891` | `GET /metrics` | Prometheus 监控指标（需 `AGY_DASHBOARD_PASSWORD`，未设置时回退主 Key） |

### 常用环境变量 (`.env`)

常规部署通常只需改前 5 项，全量变量见 [`.env.example`](.env.example)：

| 变量名 | 默认值 | 用途 |
| :--- | :--- | :--- |
| `AGY_DASHBOARD_PASSWORD` | *(空，回退用 `AGY_API_KEYS`)* | `:18891` 独立管理密码（支持明文或 `sha256:<64位十六进制>` 摘要）；设置后 `:18891` 拒绝主 Key 与客户端 Key |
| `AGY_API_KEYS` | *(仅本机访问可留空)* | `:18890` 主访问密钥（多个用逗号分隔） |
| `AGY_LISTEN_HOST` | `127.0.0.1` | 监听地址（Docker Compose 默认 `0.0.0.0`） |
| `AGY_GW_PORT` / `AGY_DASH_PORT` | `18890` / `18891` | AI 接口端口 / Web 管理后台端口 |
| `AGY_UPSTREAM_PROXY` | *(空)* | 主账号默认代理（子账号在 `:18891` 单独配置） |
| `AGY_MAX_LIVE_WORKERS` | `8` | 主账号最大并发进程数 |
| `AGY_GLOBAL_IDLE_TARGET` | `8` | 全池空闲时保留的热进程数 |
| `AGY_GLOBAL_BURST_MAX_LIVE_WORKERS` | `0` *(按内存自动计算)* | 突发并发全池上限（6 GB 容器自动设为 `18`） |
| `AGY_IDLE_WORKER_TTL_SEC` | `180` | 进程空闲多少秒后自动休眠 |
| `AGY_ROUTE_CLAUDE_NAMES` | `0` | 设为 `1` 时自动将 `claude-sonnet-*` / `claude-opus-*` 映射至网关模型 |
| `AGY_NATIVE_ACP_MULTIMODAL` | `1` | `agy >= 1.5.27` 下开启 Gemini 原生 ACP 多模态（PDF、音视频与 MCP 工具共存） |

<details>
<summary><strong>进阶环境变量、短请求治理与维护命令</strong></summary>

#### 进阶环境变量

| 变量名 | 默认值 | 用途 |
| :--- | :--- | :--- |
| `AGY_UNPATCHED_OFFICIAL` | `true` (`1`) | 保留零补丁官方 `agy` 原版并按官方窗口约束会话预算 |
| `AGY_ACP_CLIENT_INFO_MODE` | `omit` | 控制 ACP `initialize` `clientInfo`：`omit`（默认隐藏网关指纹）或 `legacy` |
| `AGY_TELEMETRY_PROXY_MODE` | `selective` | 叶子 `agy` 子进程选择性本地遥测规范化代理：`selective`（默认：仅重写 `play.googleapis.com` Clearcut 指纹，推理/鉴权域名 100% 盲隧道直穿，静默阻断崩溃/Sentry 域名）或 `off` |
| `AGY_ALLOW_LEGACY_CREDITS_PROBE` | `false` | 默认关闭旧 `/credits` 与 `play.googleapis.com` 探测；统一走零 Token ACP `/usage` 与 `agy usage --json` |
| `AGY_EGRESS_IP_DEDUP_GUARD` | `true` | 禁止共享同一已验证出口 IP 的多个活跃 ACP 账号并发调度（仅存加盐 SHA-256 摘要），并按代理地区对齐 `TZ`/`LANG` |
| `AGY_PER_ACCOUNT_MAX_INFLIGHT` | `1` | 多号池单账号并发请求上限（默认 `1` 串行化单号流量；`0` 关闭） |
| `AGY_POOL_HALT_ON_TOS` / `VERIFY_THRESHOLD` | `true` / `2` | 任一号命中 ToS `403` 或 24h 内 `>=2` 个不同账号命中 `verification_required` 时全池停流，面板支持 `POST /api/pool/resume` 恢复 |
| `AGY_UTILITY_LOCAL_FASTPATH` / `REUSE_SESSION` / `UPSTREAM_*` | `true` / `true` / *(空)* | 通用三层机械短请求治理：Tier 1 本地标题/`isNewTopic` 合成、Tier 2 可选外接 OpenAI/Anthropic/Gemini/Ollama 或 `pi-ultra` 分流、Tier 3 租户隔离单槽 `util:pool:` 暖会话复用（12 轮轮换） |
| `AGY_PI_ULTRA_ENABLED` / `AGY_PI_BIN` / `AGY_PI_MAX_WORKERS` / `AGY_PI_IDLE_TTL_SEC` / `AGY_PI_INTERACTION_CONTINUATION` | `auto` / `pi` / `24` / `600` / `false` | 隔离 `pi-ultra/*` 通道参数，含独立账号目录（`AGY_PI_ACCOUNTS_DIR`）与可选 Google Interactions 服务端会话延续开关（默认关闭以规避 `store=true` 延迟） |
| `AGY_DASHBOARD_PASSWORD_FILE` / `AGY_CLIENT_KEYS_FILE` | *(可选)* | `:18891` 管理密码（支持 `sha256:` 摘要）与客户端 Key 存储路径 |
| `AGY_DASHBOARD_PEERS` / `AGY_PROXY_PRESETS_FILE` | *(可选)* | 多节点联邦查看（`id\|名称\|url\|key;...`）与命名代理池预设文件路径 |
| `AGY_ALERT_WEBHOOK_URL` | *(空)* | 异步脱敏安全告警 Webhook（覆盖 `tos_tripped`/`verification_required`/`pool_halted`，自动适配飞书与通用 JSON） |
| `AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC` / `THOUGHT_IDLE_TIMEOUT_SEC` / `STREAM_IDLE_TIMEOUT_SEC` | `360` / `480` / `180` | 首字返回、长思考/工具构造静默与流式间隔超时（秒） |
| `AGY_PREFILL_CANCEL_MIN_ELAPSED_SEC` / `GRACE_SEC` | `30` / `45` | 慢请求跑满 30 秒后若客户端断开，后台继续保留 45 秒供重试复用 |
| `AGY_MEDIA_RELAY` / `MAX_BYTES` / `MAX_FILES` | `0` / `20971520` / `3` | 旧版 `agy < 1.5.27` 的 `ws-media` 回退与单文件字节/数量上限（默认 `20 MiB`） |
| `AGY_CONV_KEEP_DAYS` / `AGY_CONV_MAX_MB` / `AGY_ACP_LOG_MAX_MB` | `4` *(Compose)* / `1536` / `64` | 会话保留天数、单账号磁盘预算（MiB）与日志体积上限（MiB） |
| `AGY_ACP_AGENT_MODE` / `AGY_BLOCKED_VERSIONS` / `AGY_UPSTREAM_MAX_RETRIES` | `auto` / `1.5.17,1.5.18` / `1` | ACP 运行模式（`auto`/`custom`/`default`）、受阻版本清单与上游重试上限 |

#### 升级官方 `agy` 与运行测试

```bash
# 查看官方最新版本与当前校验状态
python3 scripts/upstream_watch.py --official-only
./scripts/agy-upgrade.sh --status

# 运行完整离线与竞态测试门禁（不消耗模型额度）
bash scripts/verify_release_gates.sh --cross-compile
```

Web 后台样式规范见 [`DESIGN.md`](DESIGN.md)。
</details>

---

<a id="troubleshooting"></a>

## 常见问题

<details>
<summary><strong>1. 我应该选 <code>pi-ultra/*</code> 还是 <code>agy</code> ACP 通道？</strong></summary>

如果你有 **Google AI Ultra** 订阅且主力用 Gemini 4 Carbon / Neon / Hydrogen / Helium，直接走 `pi-ultra/*` 通道最省心（官方第三方 OAuth，免配复杂风控参数）。如果你是 **Google AI Pro** 订阅、要用 **Claude Opus/Sonnet 5.5**，或要调用 **Nano Banana 3** 生图，就用零补丁 `agy` ACP 通道。两条通道可在同一个 `:18890` 实例上并行使用。
</details>

<details>
<summary><strong>2. 调用模型或生图报错 <code>403 permission_error</code></strong></summary>

当前账号或分组白名单未勾选该模型。打开 `:18891` -> **账号** -> **编辑**，勾选对应模型（生图需勾选 `gemini-3.1-flash-image`）后保存。
</details>

<details>
<summary><strong>3. 局域网 IP 或反代访问返回 <code>403 Forbidden</code></strong></summary>

`.env` 中 `AGY_API_KEYS` 留空时仅允许 `127.0.0.1` 访问。配置 `AGY_API_KEYS=sk-...` 后重启即可。
</details>

<details>
<summary><strong>4. 账号显示 <code>需要验证</code>（<code>VALIDATION_REQUIRED</code>）或报错 <code>403 #3501</code></strong></summary>

- **`需要验证`**：Google 要求该账号在浏览器做一次核验。点面板上的 **前往验证** 完成后，点 **已验证, 重检** 恢复。
- **`403 #3501` 或 `GEMINI_ENTERPRISE_LICENSE_NOT_VALID`**：该账号登录失效或缺少资格。网关会单独暂停该账号 30 分钟，不影响其他账号；在 `:18891` 重新做一次网页授权即可。
</details>

<details>
<summary><strong>5. 对话中途报错 <code>503 Service Unavailable</code>（绑定的账号不可用）</strong></summary>

当前多轮对话绑定的账号刚刚下线或限流，网关不会把半截对话搬去别的账号。在客户端**新建一个对话**，会自动分配其他健康账号。
</details>

<details>
<summary><strong>6. <code>/v1/responses</code> 报错 <code>previous_response_not_found</code> 或 <code>thread_not_found</code></strong></summary>

客户端传入的上一轮会话 ID（如 `previous_response_id`）已过期或不存在。在客户端新开会话即可。
</details>

<details>
<summary><strong>7. 传入 PDF、音频或视频报错 <code>400</code> 或 <code>413</code></strong></summary>

`agy >= 1.5.27` 下 Gemini 原生支持 PDF 与音视频（`AGY_NATIVE_ACP_MULTIMODAL=1`，单文件 `<=20 MiB`、单轮图文与媒体合计 `<=30 MiB`，超限返回 `413`）。非 Gemini 模型支持文字版 PDF（`AGY_PDF_TEXT_FASTPATH=1`），传音视频会返回 `400`。
</details>

---

<a id="changelog"></a>

## 近期更新

- **`v2.9.6` (2026-12-28)**：选择性本地遥测规范化代理 (`AGY_TELEMETRY_PROXY_MODE=selective`)、`agy 1.6.4` 统一 OAuth 凭据兼容、子进程路径隔离与 Pi Ultra `pi 1.12.0` 稳态加固（含 `v2.9.5` - `v2.9.6` 累计演进）：
  - **选择性本地遥测规范化代理 (`A + B1a`, 零新第三方依赖)**：默认开启 `AGY_TELEMETRY_PROXY_MODE=selective`（支持 `off` 一键关闭），单进程懒启动回环代理与 1 张预签发 `play.googleapis.com` ECDSA 证书（`<32 KiB`，ACP 停用时零开销）及合并系统根证书的 `SSL_CERT_FILE`（缺系统 CA 时 fail-safe 自动降级）。崩溃/Sentry/Firebase 域名静默 `502` 阻断；仅对 `play.googleapis.com/log` 做有界无损 Protobuf 洗白（诚实 OS/Arch、每号确定性 32-hex `host_identifier`、清理容器元数据与账号路径、未知字段字节级保留、损坏/超限 gzip 失败闭环 `502`）后经账号真实代理透传；全部推理与鉴权域名（`cloudcode-pa`、`aicode`、`oauth2`、`accounts.google.com`）100% 盲 TCP `CONNECT` 直穿（支持 `direct`/`http`/`https`/`socks5`/`socks5h`，严格 fail-closed 与 SSRF 防护），同时隐藏上游代理密码不落叶子进程 `/proc/<pid>/environ`。
  - **子进程隔离、`/usage` 严格白名单与 `agy 1.6.4` 统一凭据全栈兼容**：叶子 `agy` 注入隔离 `XDG_*` 与不含账号 ID 的哈希 `TMPDIR`，子网关 `AGY_DEFAULT_CWD` 及 OAuth/额度/模型探针 `cmd.Dir` 统一切至共享中性只读空目录；新增 `parseAndValidateOfficialUsageJSON` 严格校验（`<=1 MiB`、数值 `[0,1]` 范围、RFC3339 归一化与控制字符清理）；全面兼容 `agy 1.6.4+` 新落盘的 `antigravity-oauth-token-unified`（及 `-session`）软链、`HasOAuthToken`、OAuth 备份/导入与本地/生产升级器。
  - **Pi Ultra 保活纠偏、OpenAI 解析补齐、防跨号重放与 `pi 1.12.0` (`v2.9.5`)**：移除 `45s` 上游 prefill 误杀看门狗，恢复无条件 `18s` SSE 保活心跳与 `15s` 同号原地本地 RPC 重生；补齐 OpenAI `Chat`/`Responses` 中途 `system`/`developer` 与尾部 `user` 折叠状态机以保全 `parked_resume`；会话粘性扩至 `6h` 并在 `parked_resume` 自动续期、长会话遇 `503 high demand` 保持原号不跨号重放；升级 `deploy/Dockerfile` `PI_AGENT_VERSION=1.12.0` 并对齐新版鉴权失效提示识别。
- **`v2.9.4` (2026-12-26)**：Pi Ultra 流式保活心跳、缓存感知调度、Claude Code Hook 兼容与 `pi 1.11.0` 加固（含 `v2.9.2` - `v2.9.4` 累计演进）：
  - **四协议 SSE 分段保活心跳与流前 `401` 跨号自愈**：首包探测设 `18s` 上限并每 `15s` 发送 SSE 保活心跳（`: ping`、Anthropic `event: ping` 及 Gemini 长思考/工具流静默心跳），避免深度思考触发下游 60s/90s/180s `499` 断连且不干扰真实 TTFT 统计；心跳提交后遇错自动输出规范协议错误帧（含 Responses `response.created` -> `response.in_progress` -> `response.failed`）。新增首包前 `401 authentication_error` 跨号透明切换（严守 `403` ToS 不跨号防连坐），并为 `AbortBestEffort` 补齐轮次归属守卫与 `4s` 落定回收看门狗。
  - **缓存感知 `quota-balanced` 与 Malformed 连续换号**：`quota-balanced` 按账号近 7 天非冷启加权缓存命中效率 (`[0.30, 1.00]`) 综合选号，换绑不同 Google 账号时自动重置统计窗口；遇 `malformed response` 立即淘汰当前 worker，同会话连续 2 次触发自动换号避让。
  - **Claude Code Hook 兼容、TTFT 降延迟与取令牌代理加固**：折叠 Anthropic `messages[]` 中 `role: "system"` 消息（兼容 Claude Code `hookSpecificOutput.additionalContext`）以保全 `LastUserText`、`warm_reuse` 与 `parked_resume`；默认 `AGY_PI_INTERACTION_CONTINUATION=false`、`AGY_PI_MAX_WORKERS=24` 并无条件关闭 `pi` 内部 `auto_retry`（降低首字延迟并杜绝流式拼接损坏）；为 `pi auth print-bearer-token` 注入 `NODE_USE_ENV_PROXY=1`、`NODE_OPTIONS=--network-family-autoselection-attempt-timeout=2000`、`--min-expiry 1m` 与 3 次暂态重试，升级 `deploy/Dockerfile` `PI_AGENT_VERSION=1.11.0`，并优化 `:18891` Pi Ultra 矩阵排版与别名清空重置体验。
- **`v2.9.1` (2026-12-21)**：Pi Ultra OAuth 账号新增通过官方 OIDC UserInfo（经账号独立 fail-closed 代理、永不直读 `auth.json`）自动识别 Google 邮箱与名称，并在 `:18891` 全视图自动展示。
- **`v2.9.0` (2026-12-21)**：零泄露 ACP 风控加固、`agy 1.6.1` 对齐与通用三层机械短请求治理：
  - **零 Token ACP 额度探测与协议去指纹**：主力额度查询切换为 ACP 内置 `/usage`（0 `play.googleapis.com`、0 `github.com`、0 Token），回退走 `agy usage --json`；旧 `/credits` 默认门控关闭（`AGY_ALLOW_LEGACY_CREDITS_PROBE=false`）；退役 `agy models` 改由 0-token ACP `session/new` `configOptions` 发现模型；默认 `AGY_ACP_CLIENT_INFO_MODE=omit` 与 `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1`；停流/ToS/验证状态硬静默探测；直接消费 ACP 原生 `usage_update._meta.antigravity.turnUsage`。
  - **多号出口 IP 去重与安全默认基线**：默认策略切换为 `fill-first`、`PreStreamFailover=false` 与 `AGY_PER_ACCOUNT_MAX_INFLIGHT=1`；新增跨全池活跃账号的 `AGY_EGRESS_IP_DEDUP_GUARD=true`（加盐 SHA-256 摘要，零明文 IP 落盘）以及按代理地区对齐子进程 `TZ`/`LANG`。
  - **通用三层短请求治理与 `agy 1.6.1` 校验适配**：落地 Tier 1 本地标题/`isNewTopic` 合成（`AGY_UTILITY_LOCAL_FASTPATH=true`）、Tier 2 可选外接端点分流（`AGY_UTILITY_UPSTREAM_*`）、Tier 3 租户隔离单槽暖会话复用（`util:pool:`，12 轮经 `rollover_util_pool_cap` 轮换）；fail-closed 适配 `tools/agy_extra_patch.py` 与 `tools/agy_media_strict_check.py` 对 `agy 1.6.1` 的符号检验。
- **`v2.8.2` (2026-12-21)**：双通道接入 **Gemini Helium**（`agy` ACP 合入 PR #14 + `gemini-4-helium` 归一化，及 `pi-ultra/gemini-helium` 全 5 档）；在 `pi_ultra_bridge.js` 内置 Google Interactions 服务端会话延续（`store: true` + `previous_interaction_id` + 增量 `input`，`AGY_PI_INTERACTION_CONTINUATION=true`）；校准 Pi Ultra 官方 Gemini API 单价并支持历史重算、原地换号按 `lastLoginAt` 隔离统计及清理过期 `cooldownReason`。
- **`v2.8.1` (2026-12-16)**：Pi Ultra 多账号池新增 `quota-balanced` 余量优先调度；将上游偶发 `malformed response` 归类为可重试 `503 transient_upstream_error`；`RecordSuccess` 自动清理过期 `CooldownReason`；为纯图无文本消息补齐 `[image]` 占位文本防 400。
- **`v2.8.0` (2026-12-15)**：新增隔离 **Pi Ultra (`pi-ultra/*`)** 多账号 OAuth 通道（基于 `@earendil-works/pi-coding-agent` `pi --mode rpc`），覆盖四协议接口、`pi_ultra_bridge.js` 挂起工具中继、代理地区探活、`:18891` 面板对齐、5 元组子代理隔离与 `429`/`503` 流前恢复。

<details>
<summary><strong>更早版本 (v2.3.24 - v2.7.0)</strong></summary>

- **`v2.7.0` (2026-12-12)**：默认 `AGY_UNPATCHED_OFFICIAL=true`（官方上下文与 `step_type=23` 自压缩感知校准），禁止 `verification_required` 与 ToS `403` 跨号重放，新增持久化 `verify-required` 标记与 24h `PoolHaltState` 全池熔断，默认关闭自动 WAF 二分并增加限流 CSRF 守卫，支持 `AGY_ALERT_WEBHOOK_URL` 脱敏告警。
- **`v2.6.0` (2026-12-10)**：新增 Gemini 原生 ACP 多模态（`AGY_NATIVE_ACP_MULTIMODAL=1`），PDF 与音视频支持与 MCP 工具共存并保留多轮 KV 缓存（单文件 `<=20 MiB`、单轮合并 `<=30 MiB`）。
- **`v2.5.0` - `v2.5.4` (2026-12-08 - 2026-12-10)**：三波次 SQLite/CAS 存储优化、O(1) `/metrics`、零拷贝路由扫描器、`blob_cas` 去重、自适应内存治理、MCP Schema Draft 2020-12 清洗、Nano Banana 3 生图别名与容量重试，以及 `agy 1.5.26+` `eagerMcpServers`。
- **`v2.4.0` - `v2.4.8` (2026-11-29 - 2026-12-04)**：Default Agent 1x 模式与 `:18891` 运行模式一键热切、管理/数据面鉴权分离与 SHA-256 `agy-ck-*` 客户端 Key、原生 macOS PTY OAuth、`tool_stream_idle` 与 `thought_idle` 480s 阶段、双窗口额度反推以及 12 月 1 日 Carbon `$4/$0.20/$20` 分时段计价。
- **`v2.3.24` - `v2.3.27` (2026-11-27 - 2026-11-28)**：打通三协议 `gemini-3.1-flash-image` 生图、零拷贝流式生图、空闲/突发双层休眠、5 小时工具检查档位与 Ultra 5x 识别（PR #10）。
</details>

---

## 开源协议

基于 [MIT License](LICENSE) 开源。
