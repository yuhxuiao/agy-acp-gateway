<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/banner-zh-dark.svg" />
    <img src="assets/banner-zh-light.svg" alt="agy-acp-gateway" width="760" />
  </picture>
</p>

<p align="center">
  将官方 Google Antigravity CLI (<code>agy</code>) 与 <strong>Google AI Ultra 第三方官方 OAuth 通道</strong> (<code>pi-ultra/*</code>，基于官方 Pi CLI) 转为标准 Anthropic、OpenAI、Gemini API，自带多账号池与监控后台。
</p>

<p align="center">
  <a href="./README.md"><strong>English</strong></a> &nbsp;·&nbsp;
  <a href="./README_ZH.md"><strong>简体中文</strong></a> &nbsp;·&nbsp;
  <a href="#quick-start"><strong>快速开始</strong></a> &nbsp;·&nbsp;
  <a href="#client-setup"><strong>客户端配置</strong></a> &nbsp;·&nbsp;
  <a href="#models"><strong>模型与附件</strong></a> &nbsp;·&nbsp;
  <a href="#pi-ultra-oauth"><strong>第三方 OAuth 通道</strong></a> &nbsp;·&nbsp;
  <a href="#image-generation"><strong>生图与改图</strong></a> &nbsp;·&nbsp;
  <a href="#multi-account"><strong>多账号管理</strong></a> &nbsp;·&nbsp;
  <a href="#configuration-reference"><strong>接口与配置</strong></a> &nbsp;·&nbsp;
  <a href="#troubleshooting"><strong>常见问题</strong></a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Go-1.26%2B-00ADD8?style=flat-square&logo=go&logoColor=white" alt="Go 1.26+" />
  <img src="https://img.shields.io/badge/API-Anthropic_%7C_OpenAI_%7C_Gemini-0856F5?style=flat-square&logoColor=white" alt="APIs" />
  <img src="https://img.shields.io/badge/Lanes-agy_ACP_%2B_Pi_Ultra_OAuth-0F766E?style=flat-square" alt="双官方通道" />
  <img src="https://img.shields.io/badge/Models-9_Chat_%2B_Image_%2B_5_Pi_Ultra-7C3AED?style=flat-square" alt="模型数量" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-22c55e?style=flat-square" alt="MIT License" /></a>
</p>

---

网关在 `:18890` 提供 AI 接口，在 `:18891` 提供网页后台，原生支持**两条完全隔离的官方上游通道**：

- **多协议接口 (`:18890`)**：兼容 Anthropic `/v1/messages`、OpenAI `/v1/chat/completions` 与 `/v1/responses`、OpenAI `/v1/images/*`、Google Gemini `/v1beta`。
- **官方 `agy` ACP 通道**：支持 9 个对话模型（Gemini 4 Carbon / Neon / Hydrogen、Gemini Helium、Claude Opus/Sonnet 5.5、`gemini-pro-orchestrator` 系列）与 `gemini-3.1-flash-image` 生图模型（已退役的 `gemini-3.8-flash`、`gemini-4-argon`、`gpt-oss-120b-medium` 已平滑别名兼容）。
- **第三方官方 OAuth 通道 (`pi-ultra/*`)**：基于官方 `@earendil-works/pi-coding-agent` 接入 Google AI Ultra 第三方代理月度额度（官方浏览器 OAuth 登录、免 API Key、零二进制补丁），完整保留 `Claude Code`、`Codex`、`Pi`、`OpenCode` 等客户端原生工具循环；内置独立多账号池、分号代理与出口地区探活、月度余量监控、**余量优先 (`quota-balanced`)** 调度与 `429`/`503`/地区异常自动恢复。
- **多账号池 (`:18891`)**：在一个后台统一管理双通道下的多个 Google 账号，支持分账号 HTTP/SOCKS5 代理、模型白名单、客户端专属 Key 与备用号顶替。
- **单文件低内存**：核心网关单个可执行文件内置网页后台，无外部依赖；空闲进程自动休眠，6 GB 内存可同时跑约 20 个 `Claude Code` / `Codex` 会话。

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/arch-overview-zh-dark.png" />
    <img src="assets/arch-overview-zh-light.png" alt="agy-acp-gateway 架构图" width="920" />
  </picture>
</p>

---

<a id="quick-start"></a>

## 快速开始

### 环境要求

- 系统：Linux（`linux_amd64` / `linux_arm64`）、macOS（`darwin_amd64` / `darwin_arm64`）或 Windows WSL2。
- 已安装官方 `agy`（默认路径 `~/.local/bin/agy`），**`1.5.16`** 与 **`>=1.5.19`** 均按 **1.0x** 额度计费；鉴于官方已回退自定义 Agent 4x 计费，`AGY_ACP_AGENT_MODE=auto` 默认启用自定义纯净上下文模式（`--agent ws-bridge`），并可在 `:18891` 面板一键热切至官方默认模式（`PreToolUse` 安全钩子）；`1.5.17` 与 `1.5.18` 仍默认自动拦截。
- 打 `900K` 上下文补丁需 Python `3.10+`；网关程序可直接从 [Releases](https://github.com/yuhxuiao/agy-acp-gateway/releases) 下载预编译包，或安装 Go `1.26+` 从源码编译。

### 1. 准备二进制文件

```bash
git clone https://github.com/yuhxuiao/agy-acp-gateway.git
cd agy-acp-gateway
mkdir -p bin

# 获取网关程序（也可直接从 GitHub Releases 下载对应架构压缩包解压到 bin/agy-acp-gateway）
cd go-gateway && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o ../bin/agy-acp-gateway . && cd ..

# 基于本机官方 agy 生成 900K 上下文副本（不会修改 ~/.local/bin/agy 原文件）
cp ~/.local/bin/agy bin/agy-acp-900k
python3 third_party/agy-context-unlock/agy-patch.py --binary bin/agy-acp-900k --acp-only --in-place --no-backup
python3 tools/agy_extra_patch.py --binary bin/agy-acp-900k --in-place
```

### 2. 启动服务

**方式一：Docker Compose（推荐服务器部署）**

```bash
cp .env.example deploy/.env
# 编辑 deploy/.env，修改 AGY_API_KEYS（建议同时设 AGY_DASHBOARD_PASSWORD；如需代理再填 AGY_UPSTREAM_PROXY）
docker compose -f deploy/docker-compose.yml up -d --build
```

> **安全升级容器**：重新构建前先给线上运行容器的 `.Image` 打回滚标签，再用单条原子命令重启（或后台脱离运行 `deploy/prod-upgrader/hot_deploy.sh`），切勿把 `stop` 与 `up` 拆成两条独立命令执行：
> ```bash
> cd deploy
> IMG="$(docker inspect -f '{{.Image}}' agy-acp-gateway)" && docker image tag "$IMG" "agy-acp-gateway:prev-gw-$(printf '%.12s' "${IMG#sha256:}")"
> docker compose build agy-acp-gateway
> docker compose stop -t 20 agy-acp-gateway && docker compose up -d --no-build agy-acp-gateway
> ```

**方式二：本机直接运行**

```bash
cp .env.example .env
# 编辑 .env，修改 AGY_API_KEYS（建议同时设 AGY_DASHBOARD_PASSWORD；如需代理再填 AGY_UPSTREAM_PROXY）
./scripts/gw.sh start
```

检查是否启动成功：

```bash
curl -fsS http://127.0.0.1:18890/healthz
# 返回 {"ok":true}
```

### 3. 登录 Google 账号

浏览器打开 `http://127.0.0.1:18891/`（登录框用户名随便填，密码填 `.env` 里的 `AGY_DASHBOARD_PASSWORD`，未设置时回退用 `AGY_API_KEYS`），点击右上角 **账号**：

- **网页链接授权**（原生支持 Linux、macOS `darwin_arm64` / `darwin_amd64`、WSL2 与 Docker）：点击 **新增账号槽位** 选好代理并保存，再点 **生成 Google 授权链接** 在浏览器登录。登录完成后跳转到 `http://localhost:.../?code=...` 显示无法访问是正常的，把地址栏里的完整链接复制回弹窗输入框提交即可。
- **导入 Token JSON**：在授权弹窗里直接粘贴已有的 `antigravity-oauth-token` JSON 内容。
- **命令行登录**（仅主账号）：运行 `./bin/agy-acp-900k login`（Docker 容器内执行 `docker exec -it agy-acp-gateway /app/bin/agy-acp-900k login`）。

### 4. 测试调用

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

<a id="models"></a>

## 模型与附件输入

### 支持的模型列表

| 模型 ID | 所属额度池 | 上下文窗口 | 思考档位 | 常用别名 |
| :--- | :--- | :--- | :--- | :--- |
| **`gemini-4-carbon`** *(默认)* | Gemini 池 | `1M`（建议 `<=900K`） | `low`, `medium`, `high` | `carbon` |
| **`gemini-4-neon`** | Gemini 池 | `1M`（建议 `<=900K`） | `low`, `medium`, `high`, `xhigh` | `neon` |
| **`gemini-4-hydrogen`** | Gemini 池 | `1M`（建议 `<=900K`） | `low`, `medium`, `high`, `xhigh` | `hydrogen`, `gemini-flash`, `gemini-2.5-flash*` |
| **`gemini-helium`** | Gemini 池 | [512K](https://antigravity.google/docs/models/) | `low`, `medium`, `high`, `xhigh` | `helium`, `gemini-4-helium` |
| **`claude-opus-5-5`** | Claude / GPT 池 | `1M`（建议 `<=900K`） | `low`, `medium`, `high` | `agy-opus` |
| **`claude-sonnet-5-5`** | Claude / GPT 池 | `1M`（建议 `<=900K`） | `low`, `medium`, `high` | `agy-sonnet` |
| **`gemini-pro-orchestrator`** | Gemini 池 | `1M`（建议 `<=900K`） | 固定 `high` | `gemini-pro-orchestrator*` |
| **`gemini-pro-orchestrator-neon`** | Gemini 池 | `1M`（建议 `<=900K`） | 固定 `high` | `gemini-pro-orchestrator-neon*` |
| **`gemini-pro-orchestrator-argon`** | Gemini 池 | `1M`（建议 `<=900K`） | 固定 `high` | `gemini-pro-orchestrator-g1-pro` |
| **`gemini-3.1-flash-image`** | Gemini 池 | 生图 / 参考图编辑 | 无 | `gemini-3.1-flash-image-preview`, `gemini-nano-banana-3` |

- **已退役模型平滑兼容**：官方下线的 `gemini-3.8-flash`、`gemini-4-argon` 与 `gpt-oss-120b-medium` 已从 `/v1/models` 和 `/v1beta/models` 列表中隐藏，但网关仍平滑别名映射到活跃模型，旧客户端配置可无缝继续使用。
- **思考档位**：默认 `medium`。可在请求体传 `reasoning_effort`（OpenAI）、`thinking.budget_tokens` / `output_config.effort`（Anthropic）、`thinkingLevel`（Gemini），也可直接在模型名后加 `-low`、`-medium`、`-high`、`-xhigh`。
- **模型查询与结构化输出**：`GET /v1/models` 和 `GET /v1beta/models` 按当前 Key 的白名单返回模型及 `max_input_tokens`。各对话接口均支持 JSON Schema 结构化输出（`response_format`、`output_config.format`、`responseJsonSchema`）。
- **兼容官方 Claude 模型名**：若客户端写死了 `claude-sonnet-*` 或 `claude-opus-*`，在 `.env` 设 `AGY_ROUTE_CLAUDE_NAMES=1` 即可自动映射。

### 图片、PDF 与音视频输入

- **图片与文本附件**：支持 `PNG`、`JPEG`、`WEBP`、`GIF`、`HEIC`、`HEIF`（单张 `<=10 MiB`，单次总计 `<=32 MiB`）及常见代码/纯文本文件（`<=2 MiB`）。
- **文字版 PDF**：默认支持，所有模型和带工具调用的对话都可直接读取（`AGY_PDF_TEXT_FASTPATH=1`）。
- **扫描版 PDF、音频与视频**：默认关闭。在 `.env` 设 `AGY_MEDIA_RELAY=1` 后，不传工具（`tools`）的普通聊天请求可向 Gemini 传入扫描 PDF、常见音频（`mp3`、`wav`、`m4a`、`ogg`、`flac`、`opus`、`aac`）和视频（`mp4`、`webm`、`mov`），单文件默认上限 `20 MiB`。

---

<a id="pi-ultra-oauth"></a>

## 第三方官方 OAuth 通道 (`pi-ultra/*` · Google AI Ultra)

除官方 `agy` ACP 外，网关现已内置一条**完全隔离的第三方官方 OAuth 通道**，底层调用官方 `@earendil-works/pi-coding-agent`（`>= 1.9.0`，`pi --mode rpc`），直接复用个人 **Google AI Ultra** 订阅自带的第三方 Agent 月度额度，并向所有四协议客户端统一开放。

### 核心特点

- **官方浏览器 OAuth、零补丁免 Key**：在 `:18891` 网页后台直接触发 Google 官方桌面端 OAuth 授权（`google-ai-ultra`），无需手动配置 API Key，也无需修改任何上游二进制。
- **完整保留第三方客户端原生工具循环**：通过内置 `pi_ultra_bridge.js` 工具挂起中继，`Claude Code`、`Codex`、`Pi`、`OpenCode` 继续运行各自完整的本地工具、系统提示词与多轮上下文。
- **多账号池与余量优先调度**：在 `:18891` -> **Pi Ultra** 即可添加多个 Ultra 账号，分账号绑定独立代理并一键探测出口 IP 与 Google 地区可用性（自动拦截 `HK` 等受限出口），实时监控各号月度剩余比例，支持 `余量优先 (quota-balanced)`、`轮询`、`最少并发`、`优先级加权`、`手动指定` 五种策略。
- **高可用与缓存保护**：同一多轮会话自动粘性复用热进程保留 KV 缓存；遇到 `429`、地区受限、代理错误、快速 `503` 高负载与上游偶发解析异常时自动流前恢复或换区重试。

### 启用步骤与支持模型

1. 宿主机安装官方 Pi CLI（`npm i -g @earendil-works/pi-coding-agent`），或在构建 Docker 镜像时传入 `--build-arg INSTALL_PI_CLI=1`。
2. 打开 `:18891` -> **Pi Ultra**，添加账号槽位并选择非受限地区代理，点 **授权登录** 在浏览器完成 Google 登录，将跳转后的 `http://127.0.0.1:...` 完整回调链接粘贴提交。
3. 客户端向 `:18890` 任意协议接口传 `pi-ultra/` 前缀模型即可调用：

| 模型 ID | 上下文窗口 | 支持思考档位后缀 | 说明 |
| :--- | :--- | :--- | :--- |
| **`pi-ultra/gemini-4-carbon`** | `1M` | `-low`, `-medium`, `-high` | 旗舰编码与长上下文首选，隐式缓存命中稳居 ~90% |
| **`pi-ultra/gemini-4-neon`** | `1M` | `-low`, `-medium`, `-high`, `-xhigh` | 高速主力推理模型 |
| **`pi-ultra/gemini-4-hydrogen`** | `1M` | `-low`, `-medium`, `-high`, `-xhigh` | 轻量高吞吐模型 |
| **`pi-ultra/gemini-helium`** | `1M` | `-minimal`, `-low`, `-medium`, `-high`, `-xhigh` | 新增 Gemini Helium 模型（支持 `pi-ultra/helium` 别名） |
| **`pi-ultra/gemini-3.5-flash-lite`** | `1M` | `-minimal`, `-low`, `-medium`, `-high` | 极速辅助与分类模型 |

```bash
# 示例：在 Claude Code 中直接调用 Google AI Ultra 第三方官方 OAuth 额度
export ANTHROPIC_BASE_URL="http://127.0.0.1:18890"
export ANTHROPIC_API_KEY="sk-your-master-key"
export ANTHROPIC_MODEL="pi-ultra/gemini-4-carbon-high"
claude
```

> **通道隔离与条款说明**：仅显式传入 `pi-ultra/*` 模型名（或请求头 `X-Agy-Channel: pi-ultra`）的请求才会进入本通道，与 `agy` ACP 账号、凭据和进程池严格隔离。Google AI Ultra 第三方月度额度遵循 Google [Unpaid Services 条款](https://ai.google.dev/gemini-api/terms#unpaid-services)。

---

<a id="image-generation"></a>

## 生图与改图 (`gemini-3.1-flash-image`)

先在 `:18891` 的账号编辑里勾选 `gemini-3.1-flash-image`。支持参数：

- **画幅比例**：`1:1`、`2:3`、`3:2`、`3:4`、`4:3`、`9:16`、`16:9`（或 OpenAI `size` 参数）。
- **张数与参考图**：单次生成 `n=1..4` 张，支持传入 `1..3` 张参考图做局部修改或风格参考。
- **输出格式**：`output_format` 支持 `"jpeg"`（默认）和 `"png"`。

### 1. OpenAI `/v1/images/generations` 与 `/v1/images/edits`

```bash
# 文生图
curl -sS http://127.0.0.1:18890/v1/images/generations \
  -H "Authorization: Bearer sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-3.1-flash-image",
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

### 2. OpenAI `/v1/chat/completions`

方便接入只支持聊天接口的聚合中转（如 `gpt-load`、`new-api`）和对话客户端，图片以 Markdown `![image](data:image/jpeg;base64,...)` 返回：

```bash
curl -sS http://127.0.0.1:18890/v1/chat/completions \
  -H "Authorization: Bearer sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "model": "gemini-3.1-flash-image",
    "aspect_ratio": "4:3",
    "messages": [{"role": "user", "content": "画一只戴着护目镜的橘猫插画"}]
  }'
```

### 3. Google Gemini `/v1beta`

```bash
curl -sS "http://127.0.0.1:18890/v1beta/models/gemini-3.1-flash-image:generateContent" \
  -H "x-goog-api-key: sk-your-master-key" \
  -H "Content-Type: application/json" \
  -d '{
    "contents": [{"role": "user", "parts": [{"text": "极简风格的山脉日出海报"}]}],
    "generationConfig": {
      "candidateCount": 1,
      "imageConfig": {"aspectRatio": "16:9"}
    }
  }'
```

---

<a id="multi-account"></a>

## 多账号管理与路由

在 `:18891` 面板点 **账号** 可添加多个 Google 账号（自动识别 Pro、Ultra 5x、Ultra 20x 额度），每个账号独立保存登录态，可单独选直连或 HTTP/HTTPS/SOCKS5 代理，也可将多个账号编成账号分组。

### 账号分配与指定方式

面板顶栏可实时切换分配策略：`优先填满`（默认，优先把单号用暖减少多号关联）、`轮询调度`、`平滑加权`、`最轻负载`、`手动指定`，并支持一键热切换**运行模式**：`自定义纯净`（`--agent ws-bridge`，默认）或 `官方默认`（`PreToolUse` 安全钩子）。备用账号可将角色设为 `备用溢出 (Standby)`，平时待命，主力号满载或限流时自动顶上。

| 调用需求 | 客户端写法 | 说明 |
| :--- | :--- | :--- |
| **走全局号池** | `Bearer <主Key>` | 按面板当前策略自动选健康账号 |
| **指定某个账号** | `Bearer <主Key>@acct:<账号ID>` | 也可传请求头 `X-Agy-Account: <账号ID>` |
| **指定某个账号分组** | `Bearer <主Key>@group:<分组ID>` | 也可传请求头 `X-Agy-Group: <分组ID>` |
| **面板签发的客户端 Key** | `Bearer agy-ck-...` | 在 `:18891` 签发（仅存 SHA-256 摘要于 `client_keys.json`），支持绑定全局号池、分组或单账号及可选模型白名单；访问 `:18891` 严格返回 `401` |
| **发给下游的受限 Key** | `Bearer <专属Key>` | 在面板的账号或分组里配置，无法登录 `:18891` 后台 |

### 调度说明

- **多轮对话不中途换号**：ACP 多号池默认采用 `优先填满 (fill-first)`、关闭流前自动跨号重放（`PreStreamFailover=false`，可在 `:18891` 按需开启）并默认 `AGY_PER_ACCOUNT_MAX_INFLIGHT=1` 串行化单号请求；从第 2 轮起固定使用原账号，保留上下文缓存并避免账号风控。
- **出口 IP 去重与地区时区对齐**：默认启用 `AGY_EGRESS_IP_DEDUP_GUARD=true`（仅保存加盐 SHA-256 哈希，不落盘明文 IP），自动拦截共享同一已验证出口 IP 的活跃 ACP 账号并发调度，并按账号代理地区自动对齐子进程 `TZ`/`LANG`。
- **通用三层机械短请求治理**：对会话命名、`isNewTopic` 等机械短请求，默认本地零上游流量即时合成（`AGY_UTILITY_LOCAL_FASTPATH=true`），支持按需配置任意外部 OpenAI/Anthropic/Gemini/Ollama 廉价端点分流（`AGY_UTILITY_UPSTREAM_*`），未命中本地快路径时串行复用单槽暖会话 `util:pool:`（最多 12 轮自动轮换，`AGY_UTILITY_REUSE_SESSION=true`），Pro/Ultra/开源用户均零外部依赖开箱即用。
- **防工具调用超限扣费**：`Claude Code`、`Codex` 每次调本地工具都会消耗官方 `agy` 的 5 小时免费安全检查次数，超限会额外扣额度。网关会在接近上限前自动把新对话切给其他账号（面板顶栏可调 `80%` / `88%` / `93%`）。

---

<a id="configuration-reference"></a>

## 接口与常用配置

### 端口与接口

`:18890` 提供 AI 接口，`:18891` 提供管理后台（公网反代时只暴露 `:18890`）：

| 端口 | 路径 | 说明 |
| :--- | :--- | :--- |
| `:18890` | `GET /healthz` | 存活检查（免鉴权） |
| `:18890` | `GET /v1/models`, `GET /v1beta/models` | 当前 Key 可用的模型列表与窗口大小 |
| `:18890` | `POST /v1/messages`, `/v1/messages/count_tokens` | Anthropic Messages 接口 |
| `:18890` | `POST /v1/chat/completions`, `/v1/responses` | OpenAI 对话与 Responses 接口 |
| `:18890` | `POST /v1/images/generations`, `/v1/images/edits` | OpenAI 文生图与参考图改图接口 |
| `:18890` | `POST /v1beta/models/{model}:generateContent` / `:streamGenerateContent` | Google Gemini 原生接口 |
| `:18891` | `GET /`, `/api/dashboard`, `/api/accounts*`, `/api/pi-ultra*`, `/api/client-keys*`, `/api/upgrade*` | Web 管理面板、ACP 与 Pi Ultra 双通道账号及客户端 Key 接口（需 `AGY_DASHBOARD_PASSWORD`，未设置时回退用主 Key） |
| `:18891` | `GET /metrics` | Prometheus 监控指标（需 `AGY_DASHBOARD_PASSWORD`，未设置时回退用主 Key） |

### 常用环境变量 (`.env`)

日常部署通常只需关注前 5 项，完整配置见 [`.env.example`](.env.example)：

| 变量名 | 默认值 | 用途 |
| :--- | :--- | :--- |
| `AGY_DASHBOARD_PASSWORD` | *(空，回退用 `AGY_API_KEYS`)* | `:18891` 独立管理密码（支持明文或 `sha256:<64位十六进制>` 摘要）；设置后 `:18891` 严格拒绝主 Key 与客户端 Key |
| `AGY_API_KEYS` | *(仅本机访问可留空)* | 主访问密钥（多个用逗号分隔），用于 `:18890` 调用（未设 `AGY_DASHBOARD_PASSWORD` 时兼作 `:18891` 登录密码） |
| `AGY_LISTEN_HOST` | `127.0.0.1` | 监听地址（Docker 容器内默认设为 `0.0.0.0`） |
| `AGY_GW_PORT` / `AGY_DASH_PORT` | `18890` / `18891` | AI 接口端口 / Web 管理面板端口 |
| `AGY_UPSTREAM_PROXY` | *(空)* | 主账号默认代理（如 `http://127.0.0.1:7890`；子账号在网页里单独配） |
| `AGY_MAX_LIVE_WORKERS` | `8` | 主账号最大并发进程数（子账号在网页里单独配） |
| `AGY_GLOBAL_IDLE_TARGET` | `8` | 全池平时保留的热进程数 |
| `AGY_GLOBAL_BURST_MAX_LIVE_WORKERS` | `0` *(按内存自动计算)* | 突发高并发时的全池进程上限（6 GB 容器自动设为 `18`） |
| `AGY_IDLE_WORKER_TTL_SEC` | `180` | 进程空闲多少秒后自动休眠释放内存 |
| `AGY_ROUTE_CLAUDE_NAMES` | `0` | 设为 `1` 时将 `claude-sonnet-*` / `claude-opus-*` 自动映射到网关模型 |
| `AGY_MEDIA_RELAY` | `0` | 设为 `1` 时开启 Gemini 扫描版 PDF、音频与视频输入 |

<details>
<summary><strong>更多进阶配置与升级维护命令</strong></summary>

#### 进阶环境变量

| 变量名 | 默认值 | 用途 |
| :--- | :--- | :--- |
| `AGY_DASHBOARD_PASSWORD_FILE` / `AGY_CLIENT_KEYS_FILE` | *(可选)* | `:18891` 管理密码（支持明文或 `sha256:` 摘要）文件路径与客户端 Key SHA-256 存储文件路径（默认与 `accounts.json` 同目录的 `client_keys.json`） |
| `AGY_DASHBOARD_PEERS` | *(空)* | 在同一个 `:18891` 面板汇总查看多台机器的网关（`id\|名称\|url\|key;...`） |
| `AGY_PROXY_PRESETS_FILE` / `AGY_RESIN_HOST` / `AGY_RESIN_PROXY_TOKEN` | *(可选)* | 为面板配置命名的静态代理池预设 |
| `AGY_MEM_PRESSURE_WARN_PCT` / `HIGH_PCT` | `70` / `80` | 容器内存告警与高压回收百分比阈值 |
| `AGY_PROMPT_FIRST_CHUNK_TIMEOUT_SEC` / `AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC` / `STREAM_IDLE_TIMEOUT_SEC` | `360` / `480` / `180` | 首字返回超时、纯思考静默超时与流式输出间隔超时（秒） |
| `AGY_PREFILL_CANCEL_MIN_ELAPSED_SEC` / `GRACE_SEC` | `30` / `45` | 慢请求运行满 30 秒后若客户端断开，后台继续保留 45 秒供重试复用 |
| `AGY_MEDIA_RELAY_MAX_BYTES` / `MAX_FILES` | `20971520` / `3` | 音视频/扫描 PDF 单文件字节上限（默认 20 MiB）与单次文件数上限 |
| `AGY_CONV_KEEP_DAYS` / `AGY_ACP_LOG_MAX_MB` | `4` *(Compose)* / `64` | 会话文件保留天数与单账号日志体积上限（MiB） |
| `AGY_CONV_MAX_MB` | `1536` | 单账号会话磁盘容量上限（MiB），超限自动清理最旧的非活跃会话与孤儿残留文件 |
| `AGY_ACP_AGENT_MODE` | `auto` | ACP Agent 模式：`auto`（鉴于官方已回退 4x 计费，默认走 `custom` 自定义纯净上下文 `--agent ws-bridge`）、`custom` 或 `default`（官方默认 Agent + `PreToolUse` 安全钩子）；支持在 `:18891` 面板一键热切换 |
| `AGY_ACP_SHADOW_BUILTIN_SKILLS` | `0` | 设为 `1` 时在官方 `default` Agent 模式下遮蔽内置 `<skills>` 段落（缩减约 `4.1 KB` 系统提示词） |
| `AGY_BLOCKED_VERSIONS` | `1.5.17,1.5.18` | 受限 `agy` 版本（默认全模式拦截 `1.5.17` 与 `1.5.18`；`1.5.16` 与 `>=1.5.19` 均按 1.0x 运行，并保留 `1.5.16` 回滚锚点） |
| `AGY_UNPATCHED_OFFICIAL` | `true` (`1`) | 升级器 G2 默认保留零补丁官方 `agy` 原版并将网关上限对齐官方 `512K`/`256K`（`SingleStepMaxChars=155000`） |
| `AGY_POOL_HALT_ON_TOS` / `VERIFY_THRESHOLD` | `true` / `2` | 任一号命中 ToS `403` 或 24h 内 `>=2` 个不同账号命中 `verification_required` 时全池停流（`503` + `x-should-retry: false`），面板支持 `POST /api/pool/resume` 确认恢复 |
| `AGY_PER_ACCOUNT_MAX_INFLIGHT` | `1` | 多号池单账号并发请求上限（默认 `1` 串行化单号流量；`0` 表示关闭） |
| `AGY_ACP_CLIENT_INFO_MODE` | `omit` | 控制 ACP `initialize` `clientInfo` 字段：`omit`（默认，隐藏自定义网关指纹）或 `legacy` |
| `AGY_ALLOW_LEGACY_CREDITS_PROBE` | `false` | 默认关闭旧 `/credits` 与 `play.googleapis.com` 探测；额度统一走零 Token ACP 内置 `/usage` 与 `agy usage --json` |
| `AGY_EGRESS_IP_DEDUP_GUARD` | `true` | 禁止共享同一已验证出口 IP 的多个活跃 ACP 账号并发调度（仅存加盐 SHA-256 哈希），并按代理地区对齐子进程 `TZ`/`LANG` |
| `AGY_UTILITY_LOCAL_FASTPATH` / `REUSE_SESSION` / `UPSTREAM_*` | `true` / `true` / *(空)* | 通用三层机械短请求治理：Tier 1 本地标题/`isNewTopic` 合成、Tier 2 可选外接 OpenAI/Anthropic/Gemini/Ollama 或 `pi-ultra` 分流、Tier 3 租户隔离单槽 `util:pool:` 暖会话串行复用（12 轮轮换） |
| `AGY_ALERT_WEBHOOK_URL` | *(空)* | 异步脱敏安全告警 Webhook 地址（覆盖 `tos_tripped`/`verification_required`/`pool_halted`，自动适配飞书/Lark 文本格式与通用 JSON） |
| `AGY_UPSTREAM_MAX_RETRIES` | `1` | 向 `agy` 子进程注入的 `AGY_CLI_MODEL_API_MAX_RETRIES` 上限（`0`/`-1` 可关闭） |
| `AGY_PI_ULTRA_ENABLED` / `AGY_PI_BIN` / `AGY_PI_MAX_WORKERS` / `AGY_PI_IDLE_TTL_SEC` | `auto` / `pi` / `12` / `600` | 可选隔离 `pi-ultra/*` 通道，基于官方 `@earendil-works/pi-coding-agent`（`>=1.9.0`），支持独立多账号目录（`AGY_PI_ACCOUNTS_DIR`）、`AGY_PI_USE_DEFAULT_AGENT_DIR=true`、热进程池与 `:18891` 面板管理 |

#### 升级官方 `agy` 与运行测试

更新本机 `~/.local/bin/agy` 后，可用脚本校验并替换 `./bin/agy-acp-900k`：

```bash
# 查看官方最新版本与当前补丁状态
python3 scripts/upstream_watch.py --official-only
./scripts/agy-upgrade.sh --status

# 运行本地单元测试（不消耗模型额度）
cd go-gateway && go test -race -count=1 ./... && cd ..
python3 -m unittest discover -s scripts -p "test_*.py"
```

Web 后台样式规范见 [`DESIGN.md`](DESIGN.md)。
</details>

---

<a id="troubleshooting"></a>

## 常见问题

<details>
<summary><strong>1. 调用模型或生图报错 <code>403 permission_error</code></strong></summary>

当前账号或账号分组没勾选该模型。打开 `:18891` -> **账号** -> **编辑**，勾选对应模型（生图需勾选 `gemini-3.1-flash-image`）后保存。
</details>

<details>
<summary><strong>2. 用局域网 IP 或域名访问返回 <code>403 Forbidden</code></strong></summary>

`.env` 里的 `AGY_API_KEYS` 留空时只允许本机 `127.0.0.1` 访问。填上 `AGY_API_KEYS=sk-...` 重启即可。
</details>

<details>
<summary><strong>3. 账号显示 <code>需要验证</code>（<code>VALIDATION_REQUIRED</code>）或报错 <code>403 #3501</code></strong></summary>

- **显示 `需要验证`**：Google 要求该账号做一次网页验证。点面板上的 **前往验证** 在浏览器完成后，回来点 **已验证, 重检** 即可恢复。
- **报错 `403 #3501` 或 `GEMINI_ENTERPRISE_LICENSE_NOT_VALID`**：该账号登录失效或无可用资格，网关会单独暂停该账号 30 分钟，不影响其他账号。在 `:18891` 重新做一次网页授权即可。
</details>

<details>
<summary><strong>4. 对话中途报错 <code>503 Service Unavailable</code>（绑定的账号不可用）</strong></summary>

当前多轮对话绑定的那个账号刚刚下线或受限，网关不会把半截对话搬到别的账号。在客户端**新开一个对话**，会自动分配到其他正常账号。
</details>

<details>
<summary><strong>5. <code>/v1/responses</code> 报错 <code>previous_response_not_found</code> 或 <code>thread_not_found</code></strong></summary>

客户端传入的上一轮会话 ID（如 `previous_response_id`）已过期或不存在。在客户端开启新会话即可。
</details>

<details>
<summary><strong>6. 上传扫描版 PDF、音频或视频报错 <code>400</code> 或 <code>413</code></strong></summary>

文字版 PDF 默认全模型直接可用；扫描版 PDF 和音视频需在 `.env` 开启 `AGY_MEDIA_RELAY=1`，且仅支持不传 `tools` 的 Gemini 聊天请求。单文件超过 `AGY_MEDIA_RELAY_MAX_BYTES`（默认 20 MiB）会返回 `413`。
</details>

---

<a id="changelog"></a>

## 近期更新

- **`v2.9.0` (2026-12-21)**：零泄露 ACP 风控加固、`agy 1.6.1` 原生协议对齐与通用三层机械短请求治理（Pro / Ultra / 开源部署均可零外部依赖开箱即用）：
  - **零 Token ACP 内置额度探测与协议去指纹**：主力额度查询切换为 ACP 内置 `/usage`（0 `play.googleapis.com`、0 `github.com`、0 Token），回退走 `agy usage --json`，旧 `/credits` 默认关闭（`AGY_ALLOW_LEGACY_CREDITS_PROBE=false`）；退役独立 `agy models` 子进程探测，改由零 Token ACP `session/new` `configOptions` 获取模型列表；`AGY_ACP_CLIENT_INFO_MODE` 默认设为 `omit` 隐藏自定义网关指纹；子进程统一注入 `AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1`；停流/ToS/验证状态硬静默额度探测；并直接消费 ACP 原生 `usage_update._meta.antigravity.turnUsage` 遥测。
  - **多账号出口 IP 隔离与默认安全基线**：默认策略切换为 `fill-first`、`PreStreamFailover=false` 与 `AGY_PER_ACCOUNT_MAX_INFLIGHT=1`；新增跨全池活跃账号的 `AGY_EGRESS_IP_DEDUP_GUARD=true`（仅存加盐 SHA-256 哈希，零明文 IP 落盘）以及按代理出口地区自动对齐子进程 `TZ`/`LANG`。
  - **通用三层机械短请求治理**：Tier 1 本地确定性合成会话标题与 `isNewTopic` JSON（`AGY_UTILITY_LOCAL_FASTPATH=true`，带 `X-Agy-Utility-Tier: local-fastpath`，严格排除带工具/多模态/权限分类/压缩请求并校验账号与分组模型白名单）；Tier 2 支持可选插拔外部端点分流（`AGY_UTILITY_UPSTREAM_{URL,API_KEY,MODEL,FORMAT}`，兼容 OpenAI/Ollama、Anthropic、Gemini 或显式启用 `pi-ultra`）；Tier 3 将剩余辅助短请求按调用方隔离并串行复用到单槽暖会话 `util:pool:`（满 12 轮通过 `rollover_util_pool_cap` 干净轮换）。
  - **`agy 1.6.1` 二进制校验对齐**：按 fail-closed 原则更新 `tools/agy_extra_patch.py` 与 `tools/agy_media_strict_check.py`，兼容 `agy 1.6.1` 的 `GenerateStream.func1` 闭包调用链与带缓存别名权限包装函数（`lookupEffectiveGrantForAliasesWithCache` / `lookupDefaultGrantForAliasesWithCache`）。
- **`v2.8.2` (2026-12-21)**：在官方 `agy` ACP 通道（合入 PR #14 并补齐上游 `gemini-4-helium` 路由与回传元数据归一化）与隔离 **Pi Ultra (`pi-ultra/gemini-helium`)** 通道同步接入 **Gemini Helium**（支持 `minimal`/`low`/`medium`/`high`/`xhigh` 思考档位与 `helium` 别名）；在 `pi_ultra_bridge.js` 内置 Google Interactions 服务端会话延续（`store: true` + `previous_interaction_id` + 增量 `input`，遇到 `400/404/410` 自动回退全量重试，上游 `pi` 原生启用后自动无感直通，开关 `AGY_PI_INTERACTION_CONTINUATION=true`）稳定多轮前缀 KV 缓存命中；校准 Pi Ultra 官方 Gemini API 计费单价（`Carbon $4/$0.20/$20`、`Neon $3/$0.15/$15`、`Hydrogen/Helium $1.50/$0.075/$7.50`、`3.5 Flash-Lite $0.30/$0.03/$2.50`）并在加载时自动重算历史账单，按 `lastLoginAt` 隔离槽位原地换号前后的单号统计，同时在加载与状态快照中清理已过期的 `cooldownReason`。
- **`v2.8.1` (2026-12-16)**：Pi Ultra 多账号池新增**余量优先 (`quota-balanced`)** 调度策略（按月度剩余额度自动拉平各号消耗并结合在途并发分散突发流量，面板支持一键切换）；将上游偶发 `malformed response` 识别为可重试 `503 transient_upstream_error` 并支持快速流前自愈（不误冷却健康账号）；`RecordSuccess` 自动清理已过期的残留 `CooldownReason`；为纯图片无文本用户消息补齐 `[image]` 占位文本防范 Google Interactions `400 Missing text`；并在中英文 README 补齐第三方官方 OAuth 通道完整介绍。
- **`v2.8.0` (2026-12-15)**：新增基于官方 `@earendil-works/pi-coding-agent`（`pi --mode rpc`）的隔离 **Pi Ultra (`pi-ultra/*`)** 多账号通道，补齐多号调度、KV 缓存连续性与异常自愈加固：
  - **四协议 `pi-ultra/*` 接口与热进程池**：在 Anthropic `/v1/messages`、OpenAI `/v1/chat/completions` 与 `/v1/responses`、Gemini `/v1beta` 统一接入 `pi-ultra/gemini-4-neon`、`pi-ultra/gemini-4-carbon`、`pi-ultra/gemini-4-hydrogen` 与 `pi-ultra/gemini-3.5-flash-lite`（支持思考档位后缀），通过 `pi_ultra_bridge.js` 挂起恢复完整保留第三方客户端原生工具循环（默认 `AGY_PI_MAX_WORKERS=12`、`AGY_PI_IDLE_TTL_SEC=600`）。
  - **多账号池、额度监控与 `:18891` 面板对齐**：支持独立多账号浏览器 OAuth 授权、分账号代理预设与出口 IP/地区可用性实时探测（自动拦截 `HK` 等受限出口地区）、月度额度拉取、粘性会话、轮询/最小负载/权重分层/手动主号策略，以及主视图按账号/客户端/模型/会话统一筛选。
  - **上下文防丢失、子代理隔离与高可用加固**：修复历史注入后多轮热复用丢失 `injectedPrefix` 上下文的问题；为共享 `session_id` 的并发子代理补齐 5 元组会话根槽位隔离；新增 `429` / 地区受限 / 代理传输错误的流前透明换号与 `503` 高负载识别（返回标准 `503 overloaded_error`、30s 短冷却、清除当前会话粘性并支持快速 503 单次跨区切号）；防止客户端启动期主动断开污染账号 `LastError`，并修复流式模式下 worker 首包前异常退出静默返回空 200 的问题。
- **`v2.7.0` (2026-12-12)**：账户安全隔离、零补丁官方原版适配与防级联停流加固：
  - **Verify / ToS 禁跨号重放与全池硬熔断**：禁止 `verification_required` 与 `ToS 403` 在兄弟账号重放（直接返回 `503` + `x-should-retry: false`），持久化每号 `verify-required` 硬阻断标记（重启保留，仅 `ClearAccountCooldown` / 人工 `health_check` 可清），新增 24h 滑窗 `PoolHaltState`（`AGY_POOL_HALT_ON_TOS=true`、`AGY_POOL_HALT_VERIFY_THRESHOLD=2`）及 `:18891` 面板顶栏停流横幅与 `POST /api/pool/resume` 确认恢复，并支持 `AGY_ALERT_WEBHOOK_URL` 异步脱敏告警（通用 JSON 与飞书/Lark）。
  - **零补丁原版与 `agy 1.5.26–1.5.30` 对齐**：默认 `AGY_UNPATCHED_OFFICIAL=true`（官方 `512K`/`256K` 上下文、`<=155K` 联合单步预算、`O(n)` 确定性中段台账与中性结构化标记、`step_type=23` 自压缩感知校准 `AGY_CALIBRATE_CLIENT_USAGE=true`），升级器与 `CheckBinaryConfigAlignment` 接入 CLI 参数契约与 `patch-state.json` 校验，注入 `AGY_CLI_MODEL_API_MAX_RETRIES` 并剔除危险覆盖环境变量，同时消除路由与 `/usage`/`/credits` 代理配置的静默直连回退。
  - **防放大与控制面加固**：默认关闭自动 28 探针 WAF 二分（`AGY_WAF_AUTOBISECT=false`），`POST /api/waf/bisect` 接入 CSRF 守卫与限流（单会话 `10m`、全局 `3/hr` 与 `10/day`），取消会话内 429/529 RPC 重试放大同时保留暖会话，新增 `AGY_PER_ACCOUNT_MAX_INFLIGHT` 单号并发整形与辅助 CLI 错峰去锁内抖动。
- **`v2.5.3` (2026-12-09)**：新增 Nano Banana 3（`gemini-nano-banana-3`）生图别名支持（与 `gemini-3.1-flash-image` 协同工作）及生图瞬时 `503` 容量重试；扩展 Gate 4B 补丁以支持 `agy 1.5.27+` 的 x86-64 对齐 NOP 指令，并在 `session/new` 与 `session/resume` 的 `_meta.antigravity` 中注入 `eagerMcpServers`，保障 `agy 1.5.26+` 下 MCP 工具保持即刻加载。
- **`v2.5.0` (2026-12-08)**：全栈三波次性能、存储密度与稳定性系统升级（零新增外部依赖）：
  - **存储与磁盘写放大治理**：读写 DSN 增加 `_pragma=temp_store(MEMORY)`、主/子进程页缓存与 4 个覆盖索引（核心查询 0 `USE TEMP B-TREE`）；将易变字段迁入 `conversation_hot` 并以内容指纹替代切片指针；新增 `blob_cas` 内容寻址 Gzip 去重压缩表、7 天保留对齐与 `incremental_vacuum`；实现免阻塞 `Flush()` 的 2 阶段覆盖索引会话恢复、零 `.db-shm` 纯 Go `OpenSQLiteImage` 冷会话同步与 `backfillEmptyServedModels` 水位线，并彻底停用禁用主节点的空转读写。
  - **控制面与控制台延迟/带宽优化**：O(1) 无锁内存 `/metrics`（支持 Gzip 与 `/api/internal/metrics-lite`）；`/api/dashboard?refresh=1` 非阻塞异步刷新 + 套餐提示快路径 + `<=2` vCPU 全局辅助 CLI 信号量；拆分 `StateStore` 细粒度版本号、预压缩 `/dashboard` 与 `/api/dashboard` ETag/`304` + Gzip 缓存、`3.5s` 节点缓存 TTL、OpenResty `keepalive`/Gzip，以及前端 `domCache` 倒计时稳定化、O(N) 滚动指纹记忆化 `renderLog()` 与弹窗懒加载。
  - **数据面热路径、净室与多模态加速**：PID=1 零拷贝结构化 JSON 路由字节扫描器 + 上下文缓存 + 有界入站 `gzip` 解压 + 强类型子节点解码；Cleanroom 行窗口词干限定与挂起 MCP 工具输出前置截断；双种子 `maphash` 瞬时指纹惰性计算；`ReversibleSessionCodec` 写时复制树、SIMD `RestoreText` 与工作区确定性 `CodecKey`（解锁跨会话/子代理 Turn-1 前缀 KV 缓存复用）；无锁预序列化 MCP `tools/list`、单遍 `RawArgsJSON`、SSE 双缓冲与 4 协议强类型增量帧；O(1) 尾部 Base64 校验、16 MiB 内联图缓存上限、Header 优先客户端识别、流式 PDF 词法器与单遍缓冲日志。
  - **内存密度、并发与 P0 稳定性加固**：按内存上限自适应扩容常驻热槽（`6144m` 下 14 常驻 / 20 突发）、30s 驱逐宽限与合理 `GOGC`/`GOMEMLIMIT`；容器锁定 `memswap_limit` + `mem_swappiness: 0` + `init: true` + `/tmp` tmpfs + `65536` nofile、exec 形态 60s 健康检查、分层 `Dockerfile` 与发布/升级器自动 GC；根治冷启空目录 `MODEL_PIN_FAILED` 误报 400、`sanitizeSchemaNode` 误删 `title`/`pattern`/`default`/`const`/`examples` 用户字段、`X-Agy-Slot-Usage` Trailer 冲突、SSE/POST 超时边界、`peerDashCache` 竞态、跨进程 `flock` 共享 WAF 规则与单账号 Prompt-WAF 429 隔离，并补齐覆盖全部 `internal/*` 包的永久基准与 SQLite 查询计划/写字节回归守卫。
- **`v2.4.8` (2026-12-04)**：新增独立 `tool_stream_idle` 阶段（默认继承 `480s` `thought_idle`，支持 `AGY_PROMPT_TOOL_STREAM_IDLE_TIMEOUT_SEC` 覆写），防止可见开场白后流式构造大体积并行 `Write`/`Edit` 工具参数被 `180s` `stream_idle` 误杀，并修复原地 `tools=[]` 后恢复 `InitialToolsCatalog` 的边界。
- **`v2.4.7` (2026-12-04)**：加固额度诊断防误报与 `weekly_cap_shrink` 方向门禁、中途思考 `480s thought_idle` 保持，以及 `loadCodeAssist 503` 空模型缓存主/辅引擎回收。
- **`v2.4.6` (2026-12-02)**：适配 12 月 1 日 Gemini 4 Carbon 标准定价（`$4/$0.20/$20`）分时段精确计价切换。
- **`v2.4.5` (2026-12-01)**：新增双窗口实际额度池反推（`impliedCap5hUsd` / `impliedCapWeeklyUsd` 与实时滑动增量 `Δ5h/Δ7d` 比值）及 `:18891` 面板根因诊断告警（区分 `weekly_cap_shrink` 上游周限缩水、`cap_or_price_shift` 同步偏移与倍率异常）；存在其他启用账号时在主面板与联邦统计中隐藏并隔离已停用的主账号；加固 `GlobalEngine` 与 `ws-media` 启停过渡期的 `PreToolUse` `hooks.json` 并发防删（`RequiresDefaultAgentHooks()` + `ws-media` 默认模式 fail-closed 沙箱校验），收紧 `POST /api/accounts/agent-mode` 的 CSRF/JSON/子进程门禁、加速轮末模式切换排空、根治子进程 `auto` 模式分裂与启动同步竞态、防止退役 3p/Argon 模型放宽 `allowedModels` 白名单，并保留退役模型历史遥测计价。
- **`v2.4.4` (2026-12-01)**：鉴于官方已回退自定义 Agent 4x 计费，将 `AGY_ACP_AGENT_MODE=auto` 默认切回自定义纯净上下文模式（`--agent ws-bridge`），并在 `:18891` 面板新增运行模式一键热切换（`自定义纯净` vs `官方默认` + `PreToolUse` 安全钩子）；放行 `custom` 模式下的 `agy >=1.5.19`（继续拦截 `1.5.17` 与 `1.5.18`）；同步精简活跃模型目录为 8 个对话模型 + `gemini-3.1-flash-image`，平滑别名兼容已退役的 `gemini-3.8-flash`、`gemini-4-argon` 与 `gpt-oss-120b-medium`，并将健康探针与升级器校验统一迁移至 `gemini-4-hydrogen`。
- **`v2.4.3` (2026-11-30)**：解耦 `:18891` 管理面密码（`AGY_DASHBOARD_PASSWORD` / `sha256:<64位十六进制>`）与 `:18890` 数据面鉴权，新增面板签发 SHA-256 客户端 API Key（`/api/client-keys*`、`agy-ck-...`）与本机升级器免 `docker exec` 校验凭据 `probe.token`；补齐原生 macOS（`darwin_arm64` / `darwin_amd64`）PTY 网页授权与独立钥匙串隔离、`/usage` 地区资格判定、同会话挂起工具结果图片续传，以及行首锚定的 `verification_required` 软错误识别（PR #12）。
- **`v2.4.2` (2026-11-29)**：新增 `AGY_PROMPT_THOUGHT_IDLE_TIMEOUT_SEC=480` 长思考静默阶段，优化 Default Agent 1x 系统提示词一致性，支持 `agy 1.5.20` `-32002` 快速换号重试，并接入 `systemd-run` 独立 cgroup 的 `hot_deploy.sh` 热更新切换。
- **`v2.4.1` (2026-11-29)**：按运行模式放行 `>=1.5.19` Default Agent 1x（默认仅拦截 `1.5.17` 与 `1.5.18` 并保留 `1.5.16` 回滚锚点），新增单账号 `AGY_CONV_MAX_MB=1536` 磁盘容量治理与孤儿产物清理、Gemini Schema `enum` 清洗、耐用 `fsync` 原子落盘，以及 `prev-gw-<sha12>` 回滚镜像锁定与 `hot_deploy.sh` 脱离式热更新脚本。
- **`v2.4.0` (2026-11-29)**：新增 Default Agent 1x 模式（`AGY_ACP_AGENT_MODE=auto`）与 `PreToolUse` 安全钩子，使 `agy >=1.5.19` 恢复 `1.0x` 正常额度消耗；支持升级器 `1.5.16` / 最新版可逆热切换，并将 `ws-media` 改为单进程模式（省约 `121 MiB` 内存）。
- **`v2.3.27` (2026-11-28)**：`/v1/images/*` 零拷贝流式传输与 `ReadAt` SQLite 按页提取图片，生图限流冷却与对话池隔离，修复流式空闲超时与全局并发准入边界。
- **`v2.3.26` (2026-11-27)**：打通 `/v1/images/*`、`/v1/chat/completions` 与 `/v1beta` 三种 `gemini-3.1-flash-image` 生图/改图入口（支持 JPEG/PNG，生图内存减半）；新增空闲与突发双层进程上限，等待工具返回时自动休眠省内存；精简后台文案与说明文档。
- **`v2.3.24` (2026-11-27)**：面板新增 5 小时工具检查档位切换（`80%` / `88%` / `93%`）、临近重置自动放宽、多设备「共享账号」开关，并支持识别 Google AI Ultra `5x` 套餐（PR #10）。

---

## 开源协议

基于 [MIT License](LICENSE) 开源。
