# AgyChainGuard (`v1.3.12`)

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

## 2. `v1.3.12` 核心架构能力

### 2.1 Stravia `SoftLineageIndex` 压缩热尾无缝续链与五重物理护栏 (`v1.3.10` – `v1.3.12`)
- **15k–30k Tokens 验签热尾嫁接**：当客户端触发 `<context_checkpoint>` 上下文压缩时，自动从已提交影子磁带尾部提取 `15k ~ 30k tokens`（默认目标 `20k`）带完整 `thought_signature` 与 `<!--sh:...-->` 的真实近期对话轮次嫁接于压缩快照之后，命中 Stravia `v0.7.10+` / `v0.7.11+` 的 `SoftLineageIndex` 软血缘续链，压缩后依旧保持同一 `generation_root_id` 不断链。
- **重度多步工具轮原子子步切尾续链 (`v1.3.12`)**：当压缩前最后一轮包含 10~30+ 步重度原生 Function Calling（整轮达 350 KB ~ 680 KB+）时，自动将巨型工具轮解构为 `[assistant(tool_calls) + tool...]` 闭合原子子步并从尾部逆向截取适配 380 KB 配额的热尾后缀，同时命中 Stravia `SoftLineageIndex` 的 `retained_tail_strong`（32 KB 强尾窗）与 `history_marker_sh` 双通道，彻底根除重度工具轮压缩后的 `hot_tail_exceeds_380kb_ceiling` 断链冷启。
- **双轨边车物理隔离与无签名工具历史透传 (`--allow-unsigned-tool-history`, `v1.3.12`)**：Stravia 主边车默认严格锁定 `false`（严防无 `thought_signature` 的历史 Gemini 工具调用触发上游 400）；面向 `gemini-web2api` 等服务端会话前缀匹配后端的独立边车可显式开启 `--allow-unsigned-tool-history --mid-topic-policy passthrough_warn --no-soft-lineage-compaction`，在享受 `system/RAG` 托盘冻结去重的同时 100% 字节级保留历史未签名 `tool_calls` 与多模态图片结构。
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

### 3.2 推荐串联拓扑
```text
VCPChat / DSH / New-API  --->  http://127.0.0.1:23472  (AgyChainGuard v1.3.12)
                                      │
                                      ▼
                               http://127.0.0.1:23471  (StraviaPlatform / 本地反代)
```
只需将上游分发网关（如 `New-API` 对应渠道）或客户端的 OpenAI `Base URL` 指向 `http://127.0.0.1:23472`（或 `http://127.0.0.1:23472/v1`）即可。除 `/v1/chat/completions` 与 `/__guard/*` 外的所有路径（如 `/v1/models`、`/api/v1/startup`）均原样透明代理。

### 3.3 Linux 一键部署（`systemd` 常驻守护）
```bash
chmod +x deploy/install-linux.sh
sudo ./deploy/install-linux.sh
```
或手动安装：
```bash
sudo mkdir -p /opt/agy-chain-guard/data
sudo cp agy-chain-guard.mjs package.json README.md /opt/agy-chain-guard/
sudo cp deploy/agy-chain-guard.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now agy-chain-guard.service
curl -s http://127.0.0.1:23472/__guard/health
```

### 3.4 直接命令行启动（Windows / macOS / Linux）
```bash
node agy-chain-guard.mjs \
  --listen 127.0.0.1:23472 \
  --upstream http://127.0.0.1:23471 \
  --mid-topic-policy bootstrap_fresh_context \
  --state-file ./data/agy-chain-guard-state.json
```

---

## 4. CLI 参数与环境变量完整对照表

| CLI 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `--listen <host:port>` | `AGY_GUARD_HOST` / `AGY_GUARD_PORT` | `127.0.0.1:23472` | 本地监听地址与端口 |
| `--upstream <url>` | `AGY_GUARD_UPSTREAM` | `http://127.0.0.1:23471` | 下游 `StraviaPlatform`（或前置反代）HTTP 地址 |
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
返回当前版本号（`1.3.12`）、活跃磁带数、已缓存工具签名数、软血缘续链命中次数（`softLineageCompactionsContinued`）、跨模型同步次数、托盘去重节省字符数（`trayCharsSaved`）等实时指标。

---

## 5. 生产部署最佳实践

1. **开启 `--mid-topic-policy bootstrap_fresh_context`**：推荐生产环境始终启用（`deploy/agy-chain-guard.service` 已默认配置），这样无论是从未经过边车的历史老话题半路切入，还是中途切换不同模型，都会自动清洗异构签名并以合法的 `[system, user]` 新根顺滑接入，杜绝 `400` 报错。
2. **前置网关重试建议**：建议将 `New-API` 等分发层对应有状态渠道的自动重试次数设为 `0`（或仅在首包前非 200 错误切渠道），避免流中途异常时盲目重放破坏会话状态。
3. **长工具链轮数配置**：若在 `VCPToolBox` 中频繁执行超过 5 步的连续工具调用，建议将 `MaxVCPLoopStream` 调大至 `10~15`，使单轮工具闭环更充裕。

---

## 6. 仓库目录结构与验证矩阵

```text
agy-chain-guard/
├── agy-chain-guard.mjs                         # 零依赖核心边车网关 (v1.3.12)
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
    ├── test-guard-hardening.mjs                # v1.2.0 ~ v1.3.12 核心单元与边界加固回归套件
    ├── test-ab-vcpchat-matrix.mjs              # 裸连 vs 边车多步工作负载与回滚 DAG A/B 对比矩阵
    ├── test-cross-model-sim.mjs                # A <-> B 跨模型双 DAG 交接与增量同步仿真测试
    ├── test-v1310-soft-lineage-security.mjs    # SoftLineage 五大红队防封安全压测 (RT1 ~ RT5)
    ├── test-v1311-multimedia-and-onering.mjs   # 多模态大体积 Base64 压缩续链与 OneRing 滑窗隔离回归单测
    └── test-v1312-heavy-tool-tail-and-unsigned.mjs # 532KB/375KB 重度工具子步切尾双通道与双端口严格防封隔离单测
```

---

## License

MIT
