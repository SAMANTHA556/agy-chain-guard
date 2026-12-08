# AgyChainGuard (`v1.4.0`)

**面向 `VCPChat`、`VCPToolBox`、`DSH` 等动态富上下文 Agent 客户端与 `StraviaPlatform` (`v0.7.10` ~ `v0.7.13+`) 的零依赖标准 OpenAI `/v1/chat/completions` 只追加历史一致性与软血缘续链边车（Append-Only Shadow Tape & SoftLineage Sidecar）。**

---

## 1. 为什么需要它？

`StraviaPlatform` 核心网关（`generation_chain` + `turn_nodes` + `SoftLineageIndex`）与 `antigravity` 等有状态供应商插件依赖严格的历史前缀连续性与签名证明：
1. **父节点签名继承（`turn_nodes`）**：要求历史 `assistant` 消息完整保留上一轮流式输出的 `reasoning_content`（思考文本）、`tool_calls`（含 `extra_content.google.thought_signature`）及 `<!--sh:...-->` / `<!--sp:...-->` 尾注签名锚点；若客户端在下一轮剥离、改写或跨模型混传，会导致父边断裂、KV 缓存失效或触发上游 `400/503`。
2. **严格前缀与控制哈希守恒（`prompt_admissions`）**：要求第 $N+1$ 轮 `messages` 必须存在精确等于第 $N$ 轮完整消息序列的前缀，且 `system` 指令与采样/工具控制指纹保持一致。

而现代富交互 Agent 客户端在每一轮请求中都包含大量合理的动态变换：
- **滑动记忆托盘（`MemoryThinkingTray`）**：每轮在末尾动态注入秒级时钟、RAG 日记检索块、桌面/窗口简报，下一轮向后滑移而不落盘；
- **客户端临时注入与自动截图**：如 `[本信息由VCPChat客户端注入]...[临时注入结束]`、`OneRing` 跨话题前置滑窗块、以及自动屏幕采样帧；
- **双轨工具循环与历史折叠**：支持原生 Function Calling（`role: "tool"` 跨轮折叠为摘要）与纯文本工具协议（`VCP_FC_DEBUG=false`），且前端持久化的 `assistant` 默认剥离历史 `reasoning_content`；
- **上下文智能压缩（`<context_checkpoint>`）与同话题跨模型切换（`A -> B -> A`）**。

`AgyChainGuard` 作为**纯标准 OpenAI `/v1/chat/completions` 协议层边车**部署于前置分发网关（如 `New-API` / 客户端）与 `StraviaPlatform` 之间：**零第三方 npm 依赖、绝不修改或伪造任何上游私有请求头或会话 ID**，将动态请求无损规整为严格只追加（Append-Only）的多轨影子磁带。

---

## 2. `v1.4.0` 核心架构能力

### 2.1 Stravia `SoftLineageIndex` 压缩热尾无缝续链与五重物理护栏 (`v1.3.10` – `v1.4.0`)
- **Stravia SQLite 金库原生锚点识别与冷降级静态前缀保真 (1.4.0)**：自动识别 Stravia history_markers 金库在 easoning_content / content 注入的 <!--sp:...--> 与 <!--sh:...--> 签名锚点（	rustStraviaVaultedToolMarkers: true），在 SSE 未显式下发 xtra_content.google.thought_signature 时依然精准放行已入带工具轮进入原子子步热尾嫁接，严格区分带锚思考块（100% 保真防 wire.rs 篡改拒单）与纯裸思考块（精准剥离防 decoder.rs 随机诊断边界断匹配），同时继续 100% 拦截无签名且无锚点的野生工具历史；当触发 >12h 或重启冷降级且同模型同工具 schema 时自动锁死首轮冻结的 ~25KB rozenSystemMessages 与 rozenControls 并重算动态 <system_Prompt_incremental_update>（preserveFrozenSystemOnFallback: true），支持 --config <json> 独立配置文件与双网关目录物理分治。
- **15k–30k Tokens 验签热尾嫁接**：当客户端触发 `<context_checkpoint>` 上下文压缩时，自动从已提交影子磁带尾部提取 `15k ~ 30k tokens`（默认目标 `20k`）带完整 `thought_signature` 与 `<!--sh:...-->` 的真实近期对话轮次嫁接于压缩快照之后，命中 Stravia `v0.7.10+` / `v0.7.11+` 的 `SoftLineageIndex` 软血缘续链，压缩后依旧保持同一 `generation_root_id` 不断链。
- **重度多步工具轮原子子步切尾续链 (`v1.4.0`)**：当压缩前最后一轮包含 10~30+ 步重度原生 Function Calling（整轮达 350 KB ~ 680 KB+）时，自动将巨型工具轮解构为 `[assistant(tool_calls) + tool...]` 闭合原子子步并从尾部逆向截取适配 380 KB 配额的热尾后缀，同时命中 Stravia `SoftLineageIndex` 的 `retained_tail_strong`（32 KB 强尾窗）与 `history_marker_sh` 双通道，彻底根除重度工具轮压缩后的 `hot_tail_exceeds_380kb_ceiling` 断链冷启。
- **双轨边车物理隔离与无签名工具历史透传 (`--allow-unsigned-tool-history`, `v1.4.0`)**：Stravia 主边车默认严格锁定 `false`（严防无 `thought_signature` 的历史 Gemini 工具调用触发上游 400）；面向 `gemini-web2api` 等服务端会话前缀匹配后端的独立边车可显式开启 `--allow-unsigned-tool-history --mid-topic-policy passthrough_warn --no-soft-lineage-compaction`，在享受 `system/RAG` 托盘冻结去重的同时 100% 字节级保留历史未签名 `tool_calls` 与多模态图片结构。
- **多模态内联媒体投影字节豁免 (`v1.3.11`)**：精准对齐 Stravia `TailWindow` 纯文本投影算法，采用 **380 KB 投影文本上限** + **48 MB 原始 HTTP 线字节上限**双轨核算——即使压缩后当轮附带数 MB 的音频（MP3/WAV）或高清图片 Base64，也绝不误挤占热尾文本配额。
- **五重 Fail-Closed 防封护栏**：① Stravia 进程重启纪元探针（感知上游容器/进程新纪元自动安全退回单条 User 冷启动，杜绝撞上 `COLD_START_WITH_PRIOR_ASSISTANT_TURNS`）；② `12h` 热尾最大保鲜期；③ `380 KB` 投影文本硬顶；④ 无密文裸思考块自动剥离；⑤ 原生工具轮 `thought_signature` 与 `<!--sh:...-->` 强锚完整性校验。

### 2.2 `OneRing` 跨压缩滑窗隔离与防假回滚 (`v1.2.6` / `v1.3.11`)
- 自动折叠新话题首轮 `；这是一个新对话的起点` 之前的跨话题上下文块为 `<onering_prior_context>`，确保首轮以纯净 `fresh = true` 起跑；
- 精准隔离夹在 `<context_checkpoint>` 与新对话起点之间的 `OneRing` 滑窗历史块（`maxContextBlocks`），彻底消除随轮次推进旧块滑出窗口导致的虚假回滚（False Rewind）。

### 2.3 双阶段反节拍器橙云保活 + 15 分钟上游超时解封 + `[DONE]` 幂等落带 (`v1.2.7` / `v1.3.8` / `v1.3.9`)
- **突破 Node.js `undici` 300s 断流悬崖**：内置纯 Node 标准库（`node:http` / `node:https` / `node:zlib`）流式客户端，默认将上游响应头与流间空闲超时放宽至 **15 分钟（`900,000 ms`）**，长思考与慢速切号绝不误拉闸。
- **双阶段变长 SSE 保活**：
  - **首包前阶段（Pre-Header，默认 `70s ~ 82s`）**：前 70 秒保持静默，确保上游 `429/502/503` 能以原生非 200 状态码透传给 `New-API` 触发自动切号重试；若超 70 秒仍未出头，则在 Cloudflare 橙云 **100 秒 `524` 超时线**前提前刷出保活脉冲续命；
  - **流内阶段（In-Stream，默认 `38s ~ 52s`）**：采用密码学随机抖动间隔与 `97` 种随机长度（`~148B..244B`）标准 OpenAI 空 `delta: {}` 帧，穿透 NAT 与边缘代理空闲回收。
- **`[DONE]` 前置同步幂等落带**：在向客户端转发 `data: [DONE]` 之前即同步落盘本轮磁带，彻底根除极速本地工具赶在跨洋 TCP `EOF` 前打回下一轮续写引发的 `unknown call_id` 竞态。

### 2.4 状态快照热持久化 + 反 Few-Shot 模仿中毒归档 (`v1.3.7`)
- **原子快照热恢复（`--state-file`）**：每轮提交后 `150ms` 防抖写盘（`.tmp` + `rename`），`SIGINT/SIGTERM` 关机瞬间同步落盘活跃磁带与全局 `4,096` 枚签名工具保险箱；服务热重启后原生 30+ 轮工具链 **0 降级、0 断链**。
- **反模仿归档格式（`<archived_tool_execution_log>`）**：跨模型交接或冷启动降级时，绝不向 `assistant.content` 注入伪造工具调用文本，统一归入 `role: "user"` 的 `<archived_tool_execution_log>` 背景块，根治模型上下文模仿手写假工具空转。

### 2.5 RiverMemo V5 / TDB 托盘单篇粒度去重 + 纯后端压缩旁路 (`v1.3.3` – `v1.3.9`)
- 自动归一化 Windows `CRLF` 换行并保护代码块围栏，对 `VCP_RAG_BLOCK` 与 `TDB` 检索块按**单篇日记粒度**精准去重（同磁带 12 轮内重复召回 0 字免抄，满 12 轮附 ~40 字轻量 Tag 指针唤醒缓存），自动拦截冷库未命中回显废话块；
- 自动识别携带 `[[VCPToolUse=Forbidden]]` 的独立后端压缩总结请求，以 `doNotCommit: true` 无痕透传，绝不污染主会话磁带。

### 2.6 双视图 `「始ESCAPE」` 流式自愈 + Flowlock 尾注防撞 + `Stravia v0.7.11-beta.6` 兼容
- **双视图文本工具自愈**：当纯文本工具模式下模型漏写闭合 `「末ESCAPE」` 时，向下游流式补齐以确保解析器 100% 识别，同时在内部上游磁带 100% 保留未修改原文供签名校验；
- **Flowlock 接缝护盾**：自动在 `[[Flowlock::...]]` 控制行与紧贴的 `<!--sh:/sp:...-->` 尾注间插入换行，保护客户端正则停机；
- **全面兼容 `StraviaPlatform v0.7.11-beta.6`**：与上游最新 `compaction_source_after_begin`、Antigravity ACP `mcp_client_*` 工具名透明编解码、`StraviaFeedback_*` 内置工具静默重试及出站图片压缩 100% 正交互补。

---

## 3. 快速开始（零第三方依赖，仅需 `Node.js >= 18`）

### 3.1 克隆并运行离线全量自检
```bash
git clone https://github.com/SAMANTHA556/agy-chain-guard.git
cd agy-chain-guard
npm run test:all
```

### 3.2 推荐串联拓扑（支持「同一份 `.mjs` 源码 + 双实例物理隔离」）

如果同时接入 **StraviaPlatform**（强验签有状态网关）与 **Gemini-Web2API**（无 `thought_signature` 的服务端会话前缀匹配网关），**严禁将两者混用同一个边车运行实例**，推荐采用**「共用同一份 `/opt/agy-chain-guard/agy-chain-guard.mjs` 脚本 + 拆分为两个独立端口/独立快照的进程或容器」**并联运行：

```text
                                  ┌─► 127.0.0.1:23472 (实例 A: Stravia 防封主边车)
                                  │     • allowUnsignedToolHistory = false [死锁防封]
                                  │     • softLineageCompaction    = true  [子步切尾续链]
                                  │     • midTopicPolicy           = bootstrap_fresh_context
                                  │     • state-file               = data/agy-chain-guard-state.json
                                  │     └─► http://127.0.0.1:23471 (StraviaPlatform v0.7.10~v0.7.13+)
VCPChat / DSH / New-API (按渠道分流) ┤
                                  └─► 127.0.0.1:15919 (实例 B: Web2API 前缀保真边车，可选)
                                        • --allow-unsigned-tool-history    [保留无签名 tool_calls]
                                        • --no-soft-lineage-compaction     [关闭 Stravia 专用热尾]
                                        • --mid-topic-policy passthrough_warn
                                        • state-file               = data/web2api-chain-guard-state.json
                                        └─► http://127.0.0.1:15918 (Gemini-Web2API / 其它前缀缓存后端)
```

> **为什么必须拆成两个独立运行实例？（三条硬约束）**
> 1. **单实例单上游绑定**：每个边车进程是极简透明反代，只绑定唯一 `--upstream`（除 `/v1/chat/completions` 与 `/__guard/*` 外的 `/v1/models` 等路由均直通该上游），两个不同后端合不到同一个端口。
> 2. **防封安全参数完全互斥**：Stravia 边车**必须死锁** `allowUnsignedToolHistory=false` 并开启 `SoftLineage` 软血缘（放行无签名 Gemini `tool_calls` 会直接撞上游 `400` 或触发风控）；而 Web2API 本身不产出 `thought_signature`，**必须开启** `--allow-unsigned-tool-history` + `--no-soft-lineage-compaction` 才能避免历史工具调用被降级成纯文本归档导致服务端 `conv_hit` 前缀断链。
> 3. **状态快照（`--state-file`）必须物理隔离**：两个实例必须各自指定独立的 JSON 状态文件，严防无签名磁带与有签名防封磁带交叉污染。日常升级维护时**只需替换同一份 `agy-chain-guard.mjs` 文件**并重启两个轻量边车即可，上游网关全程零重启。

### 3.3 Linux 一键部署（`systemd` 常驻守护）

仅部署 Stravia 主边车（默认）：
```bash
chmod +x deploy/install-linux.sh
sudo ./deploy/install-linux.sh
```
同时安装/升级 Stravia 主边车 + Web2API 独立边车（按需修改 `deploy/web2api-chain-guard.service` 中的端口后执行）：
```bash
chmod +x deploy/install-linux.sh
sudo ./deploy/install-linux.sh --with-web2api
```
或手动部署双实例（共用 `/opt/agy-chain-guard/agy-chain-guard.mjs`）：
```bash
sudo mkdir -p /opt/agy-chain-guard/data
sudo cp agy-chain-guard.mjs package.json README.md /opt/agy-chain-guard/

# 实例 A：Stravia 防封主边车 (:23472 -> :23471)
sudo cp deploy/agy-chain-guard.service /etc/systemd/system/
# 实例 B（可选）：Web2API 前缀保真边车 (:15919 -> :15918，可自行调整端口如 :23473 -> :8083)
sudo cp deploy/web2api-chain-guard.service /etc/systemd/system/

sudo systemctl daemon-reload
sudo systemctl enable --now agy-chain-guard.service
# 如启用实例 B：
sudo systemctl enable --now web2api-chain-guard.service

curl -s http://127.0.0.1:23472/__guard/health
curl -s http://127.0.0.1:15919/__guard/health
```

### 3.4 Docker Compose 双实例只读复用同一份 `.mjs` 示例
若使用容器化部署，可让两个边车容器只读挂载宿主机同一份 `/opt/agy-chain-guard/agy-chain-guard.mjs`，仅区分端口、启动参数与 `data` 快照路径：
```yaml
services:
  agy-chain-guard:
    image: node:22-alpine
    restart: unless-stopped
    network_mode: host
    volumes:
      - /opt/agy-chain-guard/agy-chain-guard.mjs:/app/agy-chain-guard.mjs:ro
      - /opt/agy-chain-guard/data:/app/data
    command:
      - node
      - /app/agy-chain-guard.mjs
      - --listen
      - 127.0.0.1:23472
      - --upstream
      - http://127.0.0.1:23471
      - --mid-topic-policy
      - bootstrap_fresh_context
      - --state-file
      - /app/data/agy-chain-guard-state.json

  web2api-chain-guard:
    image: node:22-alpine
    restart: unless-stopped
    network_mode: host
    volumes:
      - /opt/agy-chain-guard/agy-chain-guard.mjs:/app/agy-chain-guard.mjs:ro
      - /opt/agy-chain-guard/data:/app/data
    command:
      - node
      - /app/agy-chain-guard.mjs
      - --listen
      - 127.0.0.1:15919
      - --upstream
      - http://127.0.0.1:15918
      - --mid-topic-policy
      - passthrough_warn
      - --allow-unsigned-tool-history
      - --no-soft-lineage-compaction
      - --state-file
      - /app/data/web2api-chain-guard-state.json
```

### 3.5 直接命令行启动（Windows / macOS / Linux）
```bash
# 实例 A：面向 StraviaPlatform
node agy-chain-guard.mjs \
  --listen 127.0.0.1:23472 \
  --upstream http://127.0.0.1:23471 \
  --mid-topic-policy bootstrap_fresh_context \
  --state-file ./data/agy-chain-guard-state.json

# 实例 B（可选）：面向 Gemini-Web2API
node agy-chain-guard.mjs \
  --listen 127.0.0.1:15919 \
  --upstream http://127.0.0.1:15918 \
  --mid-topic-policy passthrough_warn \
  --allow-unsigned-tool-history \
  --no-soft-lineage-compaction \
  --state-file ./data/web2api-chain-guard-state.json
```

---

## 4. CLI 参数与环境变量完整对照表

| CLI 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `--listen <host:port>` | `AGY_GUARD_HOST` / `AGY_GUARD_PORT` | `127.0.0.1:23472` | 本地监听地址与端口 |
| `--upstream <url>` | `AGY_GUARD_UPSTREAM` | `http://127.0.0.1:23471` | 下游 `StraviaPlatform`（或前置反代）HTTP 地址 |
| `--config <path>` | `AGY_GUARD_CONFIG` | — | 加载独立 JSON 配置文件（如 `configs/stravia-guard.json`，支持网关独立目录分治） |
| `--mid-topic-policy <mode>` | `AGY_GUARD_MID_TOPIC_POLICY` | `passthrough_warn`（生产推荐 `bootstrap_fresh_context`） | 半路切入无磁带老话题/跨模型交接策略：`bootstrap_fresh_context`（自动打包 `<prior_context_handoff>` 干净冷启）或 `passthrough_warn` |
| `--state-file <path>` | `AGY_GUARD_STATE_FILE` | 系统临时目录自动路径 | 活跃磁带与工具签名快照持久化文件路径 |
| `--no-state-file` | — | `false` | 禁用磁盘状态快照（纯内存模式） |
| `--allow-unsigned-tool-history` | `AGY_GUARD_ALLOW_UNSIGNED_TOOL_HISTORY=true` | 默认关闭 (`false`) | **仅限非 Stravia 前缀网关边车开启**：保留无 `thought_signature` 的历史 `tool_calls` 与压缩原样结构（Stravia 防封边车严禁开启） |
| `--no-soft-lineage-compaction` | `AGY_GUARD_SOFT_LINEAGE_COMPACTION=false` | 默认开启 (`true`) | 关闭压缩后 `SoftLineage` 热尾嫁接，退回压缩即新建干净根节点 |
| — | `AGY_GUARD_HOT_TAIL_MIN_TOKENS` | `15000` | 压缩保留热尾最小目标 Token 数 |
| — | `AGY_GUARD_HOT_TAIL_TARGET_TOKENS` | `20000` | 压缩保留热尾标准目标 Token 数 |
| — | `AGY_GUARD_HOT_TAIL_MAX_TOKENS` | `30000` | 压缩保留热尾最大上限 Token 数 |
| — | `AGY_GUARD_SOFT_LINEAGE_MAX_PAYLOAD_BYTES` | `389120` (380 KB) | `SoftLineage` 投影纯文本字节安全上限（内联媒体 Base64 自动豁免） |
| — | `AGY_GUARD_SOFT_LINEAGE_MAX_AGE_MS` | `43200000` (12h) | 软血缘热尾最大有效时长（毫秒） |
| `--stravia-epoch-file <path>` | `AGY_GUARD_STRAVIA_EPOCH_FILE` | Linux 自动探测进程纪元 | 可选自定义 Stravia 进程重启纪元文件路径 |
| `--max-tapes <n>` | `AGY_GUARD_MAX_TAPES` | `128` | 内存中最大活跃会话磁带数（超限 LRU 淘汰，空闲 24h 自动回收） |
| `--max-body-mb <mb>` | `AGY_GUARD_MAX_BODY_MB` | `64` | 单次请求体最大允许体积（MB） |
| `--pre-header-keepalive-min-ms` / `--pre-header-keepalive-max-ms` | `AGY_GUARD_PRE_HEADER_KEEPALIVE_MIN_MS` / `MAX_MS` | `70000` / `82000` | 首包响应头到达前的延迟保活窗口（兼顾 5xx 重试与 Cloudflare 100s 防 `524`） |
| `--keepalive-min-ms` / `--keepalive-max-ms` | `AGY_GUARD_KEEPALIVE_MIN_MS` / `MAX_MS` | `38000` / `52000` | 流式响应头到达后的随机变长 SSE 保活间隔窗口 |
| `--upstream-headers-timeout-ms` / `--upstream-body-timeout-ms` | `AGY_GUARD_UPSTREAM_HEADERS_TIMEOUT_MS` / `BODY_TIMEOUT_MS` | `900000` (15m) | 上游首包头超时与流分片间隔超时（毫秒） |
| `--pre-done-drain-ms <ms>` | `AGY_GUARD_PRE_DONE_DRAIN_MS` | `60` | 发送 `data: [DONE]` 前的缓冲排空等待毫秒数 |

### 健康检查与可观测统计探针
```bash
curl -s http://127.0.0.1:23472/__guard/health | jq .
```
返回当前版本号（`1.4.0`）、活跃磁带数、已缓存工具签名数、软血缘续链命中次数（`softLineageCompactionsGrafted`）、跨模型同步次数、托盘去重节省字符数（`trayCharsSaved`）等实时指标。

---

## 5. 生产部署最佳实践

1. **按上游网关类型严格分流策略（切勿混用单实例）**：
   - **StraviaPlatform 主边车**：始终保持 `--mid-topic-policy bootstrap_fresh_context`（`deploy/agy-chain-guard.service` 默认配置）且**绝不开启** `--allow-unsigned-tool-history`，确保老话题半路切入或跨模型切换时自动清洗异构签名并以合法新根接入，杜绝 `400` 报错；
   - **Gemini-Web2API 独立边车**：使用独立端口与独立 `--state-file`，搭配 `--mid-topic-policy passthrough_warn --allow-unsigned-tool-history --no-soft-lineage-compaction`（`deploy/web2api-chain-guard.service` 默认配置），并通过 `/__guard/health` 核对两个端口的 `allowUnsignedToolHistory` 分别为 `false` 与 `true`。
2. **前置网关重试建议**：建议将 `New-API` 等分发层对应有状态渠道的自动重试次数设为 `0`（或仅在首包前非 200 错误切渠道），避免流中途异常时盲目重放破坏会话状态。
3. **长工具链轮数配置**：若在 `VCPToolBox` 中频繁执行超过 5 步的连续工具调用，建议将 `MaxVCPLoopStream` 调大至 `10~15`，使单轮工具闭环更充裕。

---

## 6. 仓库目录结构与验证矩阵

```text
agy-chain-guard/
├── agy-chain-guard.mjs                         # 零依赖核心边车网关 (v1.4.0)
├── package.json                                # Node >= 18 ESM 脚本与测试入口
├── deploy/
│   ├── agy-chain-guard.service                 # Stravia 防封主边车 systemd 守护模板 (:23472)
│   ├── web2api-chain-guard.service             # Web2API 前缀保真边车 systemd 守护模板 (:15919)
│   └── install-linux.sh                        # Linux 一键安装与健康校验脚本
├── sim/
│   ├── stravia-canonical-core.mjs              # Stravia Canonical IR 与 SHA-256 哈希内核
│   ├── stravia-v078-sim.mjs                    # GenerationChain / PromptAdmission 状态机仿真器
│   └── stravia-v0710-sim.mjs                   # Stravia v0.7.10+ SoftLineage / HistoryTail / SignedTurnDigest 1:1 仿真器
└── test/
    ├── test-guard-hardening.mjs                # v1.2.0 ~ v1.4.0 核心单元与边界加固回归套件
    ├── test-ab-vcpchat-matrix.mjs              # 裸连 vs 边车多步工作负载与回滚 DAG A/B 对比矩阵
    ├── test-cross-model-sim.mjs                # A <-> B 跨模型双 DAG 交接与增量同步仿真测试
    ├── test-v1310-soft-lineage-security.mjs    # SoftLineage 五大红队防封安全压测 (RT1 ~ RT5)
    ├── test-v1311-multimedia-and-onering.mjs   # 多模态大体积 Base64 压缩续链与 OneRing 滑窗隔离回归单测
    ├── test-v1312-heavy-tool-tail-and-unsigned.mjs # 532KB/375KB 重度工具子步切尾双通道与双端口严格防封隔离单测
    └── test-v140-stravia-dedicated.mjs         # v1.4.0 Stravia 金库 sp/sh 热尾、冷降级静态前缀保真与 --config 分治单测
```

---

## License

MIT
