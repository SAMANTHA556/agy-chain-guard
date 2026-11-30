# AgyChainGuard (`v1.2.7`)

**面向 VCPChat / 动态提示词客户端与 StraviaPlatform (`v0.7.8` / `v0.7.9+`) 的零依赖标准 OpenAI 只追加历史一致性边车垫片（Append-Only Shadow Tape Sidecar）。**

---

## 1. 为什么需要它？

`StraviaPlatform` 核心网关（`generation_chain` + `turn_nodes`）与 `antigravity` 等有状态供应商插件依赖严格的历史前缀连续性证明：
1. **父节点签名继承（`turn_nodes`）**：要求历史 `assistant` 消息完整保留上一轮流式输出的 `reasoning_content`（思考文本）、`tool_calls`（含 `extra_content.google.thought_signature`）及 `v0.7.9` 尾注签名锚点；若客户端在下一轮剥离或改写，会导致父边断裂并丢失缓存的 `thoughtSignature`。
2. **严格前缀与控制哈希守恒（`prompt_admissions`）**：要求第 $N+1$ 轮 `messages` 必须存在精确等于第 $N$ 轮完整消息序列的前缀，且 `system` 指令与采样/工具控制参数不变。

而 `VCPChat` 等富上下文 Agent 客户端具有以下原生动态特性：
- **记忆思考托盘滑窗（`MemoryThinkingTray`）**：每轮在末尾动态注入 `[系统提示:]`（含秒级时钟、RAG 检索块、窗口简报），下一轮不落盘并向后滑移；
- **客户端规则与窗口深度感知内嵌注入**：`tavernRulesEngine`（`user_suffix` / `context_inject`）的 `[本信息由VCPChat客户端注入]...[临时注入结束]`，以及 `CapturePreprocessor` 拼入最新 `user` 消息的 `【节点 ... 窗口深度感知数据】`（并将字符串转为 `content[]` 数组）；
- **双轨工具循环与跨轮折叠**：既支持原生 Function Calling（`role: "tool"` 跨轮折叠为 `"原始结果保留上下文摘要"`），也支持默认文本工具循环（`VCP_FC_DEBUG=false` 时注入 `<!-- VCP_TOOL_PAYLOAD -->` 或 `【工具执行返回结果】`）；
- **动态工具箱展开与历史思考剥离**：中途展开 `system` 模块，且持久化的 `assistant` 默认不回传上一轮 `reasoning_content`。

`AgyChainGuard` 作为**纯标准 OpenAI `/v1/chat/completions` 协议层边车**挂载于 `New-API / VCP` 与 `Stravia` 之间，在不修改双端任何一行源码、**绝不伪造任何上游私有请求头或会话 ID** 的前提下，将动态滑窗请求无损转换为严格只追加（Append-Only）的标准对话磁带。

---

## 2. v1.2.5 核心特性与安全不变量

- **100% 纯标准 OpenAI JSON/SSE 协议**：仅规范化 `/v1/chat/completions` 的 `messages` 与采样控制，其余路径透明转发；内置上游 `content-type` 大小写去重（杜绝 Rust/Axum `HTTP 415`）；零触碰上游 `request_id`、`cascade_id`、`trajectory_id`、`sessionId` 或 `User-Agent`。
- **双轨工具循环全兼容（原生 FC + 默认文本协议）**：
  - 自动识别 `role: "tool"` 以及 `VCP_FC_DEBUG=false` 时的 `<!-- VCP_TOOL_PAYLOAD -->` / `【工具执行返回结果】` 为同轮工具续写；跨轮自动吸收前端 `【工具返回批次开始｜...】` 与 `functionResponse` 摘要块，零误回滚。
- **内嵌临时规则与窗口感知无损锚定**：
  - 计算 `user` 锚点指纹时自动剥除 `[本信息由VCPChat客户端注入]...[临时注入结束]`、`【节点 ... 窗口深度感知数据/窗口简报】` 与 `OneRing` 时间戳抖动，并统一纯文本 `string` 与 `content[]` 数组哈希，当轮感知不丢、跨轮指纹不断。
- **同话题模型切换即刻生效**：
  - 磁带路由键按 `(Auth, Model, Topic)` 隔离分桶；同一话题中途从 `neon` 切到 `hydrogen`、`carbon` 或 `claude` 时自动切换对应模型磁带，绝不静默锁死首轮模型。
- **Stravia `v0.7.9` 心流锁尾注防撞护盾**：
  - `Stravia v0.7.9` 会在流式响应最末尾紧贴输出 `<!--sh:...-->` 签名注释，直接拼在 `[[Flowlock::Stop]]` / `[[Flowlock::Complete]]` 同行末尾会导致 `VChat` 的 `CONTROL_LINE_REGEX` 行尾 `$` 失配而无法停机；
  - `v1.2.5` 在转发给客户端时自动在独立心流控制行与紧随其后的 `<!--sh:/sp:...-->` 之间补入 `\n`（兼容单包与跨包拆分），同时在内部磁带中 100% 原样保留未加换行的原始文本供 `Stravia v0.7.9` 验签。
- **纯事务性磁带提交 + 有界内存守护**：`4xx/5xx`、SSE `[UPSTREAM_ERROR]`、断流或未完成响应绝不脏写磁带；内置 LRU 淘汰（默认 `128` 条）、24h TTL 与 `64 MB` 请求体保护。

---

## 3. 快速开始（零第三方依赖，仅需 Node.js >= 18）

### 3.1 运行内置加固自检测试
```bash
node test/test-guard-hardening.mjs
# 预期输出：HARDENING_V120_SUITE_ALL_PASSED
```

### 3.2 推荐拓扑串联方式
```text
VCPChat / New-API  --->  http://127.0.0.1:23472 (AgyChainGuard v1.2.7)
                              │
                              ▼
                         http://127.0.0.1:23471 (StraviaPlatform / 前置反代)
```
将分发网关（如 New-API 对应渠道）的 `Base URL` 指向 `http://127.0.0.1:23472` 即可。

### 3.3 Linux 一键部署（systemd 守护）
```bash
chmod +x deploy/install-linux.sh
sudo ./deploy/install-linux.sh
```

### 3.4 Windows 本地运行
双击 `deploy\start-windows.bat`，或在 PowerShell 中运行：
```powershell
.\deploy\start-windows.ps1 -Listen "127.0.0.1:23472" -Upstream "http://127.0.0.1:23471"
```

---

## 4. 参数与运行状态探针

| CLI 参数 | 环境变量 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `--listen` | `AGY_GUARD_HOST` / `AGY_GUARD_PORT` | `127.0.0.1:23472` | 本地监听地址与端口 |
| `--upstream` | `AGY_GUARD_UPSTREAM` | `http://127.0.0.1:23471` | 下游 Stravia（或前置反代）HTTP 地址 |
| `--mid-topic-policy` | `AGY_GUARD_MID_TOPIC_POLICY` | `bootstrap_fresh_context` | 老话题半路切入与跨模型交接策略：`passthrough_warn` 或 `bootstrap_fresh_context` |
| `--max-tapes` | `AGY_GUARD_MAX_TAPES` | `128` | 内存中最大活跃话题磁带数（LRU 淘汰） |
| `--max-body-mb` | `AGY_GUARD_MAX_BODY_MB` | `64` | 单次请求 JSON 最大体积（MB） |

**健康与统计探针**：`curl -s http://127.0.0.1:23472/__guard/health`（或 `/__guard/stats`）。

---

## 5. 线上实测经验与使用注意事项

1. **新建空白话题起跑（`fresh = true`）**：使用有状态渠道时请从新话题第 1 轮起跑，确保首轮不含历史 `assistant/tool` 消息，使 `turn_nodes` 父链与 `antigravity-lifecycle-v1` 步进连续闭合。
2. **原生 FC 配套提醒**：若开启 `VCPToolBox` 的 `VCP_FC_DEBUG=true`，请确认 `modules/nativeToolLoop.js` 的 `collectStreamToolCalls` 合并保留流式分片上的 `part.extra_content`（透传 Gemini `thought_signature`）。
3. **长工具链轮数上限**：若单次生图+多模态审图+精修超过 5 步，建议将 `VCPToolBox/config.env` 的 `MaxVCPLoopStream` 从默认 `5` 调大至 `10`，避免第 6 步未执行而使上游停留在 `waiting_client`。
4. **网关重试建议**：建议将前置网关（如 New-API）对应渠道的自动重试设为 `0`，避免上游返回 `403/429` 时盲目连撞。

## What's New in v1.2.5 (Deep Audit Fixes)
1. **Flowlock Ephemeral Heartbeat Continuation Support (isEphemeralContinuationPrompt)**: VChat Flowlock heartbeats ([系统提示:] 请继续 / [[Flowlock::NextPrompt]]) are ephemeral wire prompts never persisted to history.json. 1.2.3 preserves them on the upstream tape for turn alternation & 	houghtSignature continuity while excluding them from nchorCheckpoints, eliminating false user-rewind truncation across multi-step Flowlock runs and subsequent user turns.
2. **All 6 WindowSensor Fold States & {{VCPScreenShot}} Auto-Capture Fingerprinting**: Covers [节点 ... 窗口感知雷达已就绪，当前语境无需展开], [WindowSensor ...], [窗口简报暂不可用], and CapturePreprocessor (screen_pilot.py) ephemeral 截图成功: ... + image_url payloads while preserving genuine user-uploaded images in computeAnchorFingerprint.
3. **Seam-Safe Cross-Chunk Flowlock Shield (shieldFlowlockStreamDelta)**: Protects [[Flowlock::...]] from Stravia v0.7.9 trailing <!--sh:...--> / <!--sp:...--> even when an intermediate proxy splits chunks mid-tag (e.g. "[[Flowlock::Complete" + "]]<!--sh:...").
## What's New in v1.2.5 (Live-Traffic Verification Fixes)
1. **Go New-API Immediate `[DONE]` Socket-Close Race Fix (`downstreamCompleted`)**: Go SSE relays (`New-API` `bufio.Scanner`) break out of their read loop and `Close()` the HTTP socket the instant `data: [DONE]` arrives, before upstream HTTP chunked `0\r\n\r\n` EOF wakes up Node's `reader.read()`. `v1.2.5` marks `downstreamCompleted = true` synchronously upon `data: [DONE]` so post-`[DONE]` socket close is never misclassified as `clientClosedEarly`, while preserving instant rollback when a user genuinely aborts mid-stream.
2. **Silent Native FC (`archery: "no_reply"`, e.g. `DailyNote` / `AgentMessage`) Auto-Closure**: When VCPToolBox executes a silent `archery: "no_reply"` tool call at the end of a turn without making another LLM round, Stravia saves the turn in `waiting_client` (`pending_tools` non-empty) while VChat drops the unsealed call on the next turn. `v1.2.5` updates checkpoints normally for `no_reply`-only turns and automatically inserts a synthetic closing `role: "tool"` receipt right before the next human `user` message so `discover_parent`, `pending_tools`, and Gemini `functionCall -> functionResponse -> user` alternation stay 100% unbroken.
## v1.2.5 Live-Production Hardening Changelog
- **Multimodal Tool Continuation Preservation (`nativeToolResultMedia.js`)**: Recognizes trailing `role:"user"` media frames (`Tool result "call_..." — image attachment(s):`) emitted after `role:"tool"` batches as part of the active tool loop continuation rather than a new durable user turn, preserving real tool text receipts and eliminating false rewinds (`new_root`) on the subsequent human turn.
- **OneRing Cross-Topic Prepend Boundary (`；这是一个新对话的起点`)**: Folds cross-topic history blocks prepended before the current topic's conversation-start marker into `<onering_prior_context>` on Turn 1 (achieving pure `fresh=true` upstream initialization with zero `assistant` history noise) and scopes `anchorCheckpoints` to the current topic so crossing `maxContextBlocks=10` never triggers false tape resets.
- **Flowlock Closing Tag Seam Shield**: Extends SSE/non-stream `<!--sh:...-->` / `<!--sp:...-->` newline shielding to closing tags (`[[/Flowlock::NextPrompt]]`, `[[/Flowlock::Fail]]`) with strict partial comment prefix matching.

## v1.2.5 Cross-Model Handoff & Turn-Sync Changelog
- **A -> B Fresh Context Handoff (`bootstrap_fresh_context` default + sibling-tape guard)**: Switching models mid-topic (whether from another Antigravity model tape or an external non-Antigravity channel such as Claude/DeepSeek) automatically strips foreign `<!--sh:...-->` / `<!--sp:...-->` stream signature comments, Flowlock control tags, and foreign `thought_signature` metadata, serializing prior turns (including tool calls and batch summaries) into `<prior_context_handoff>` on a clean `[system, user]` request so Stravia initializes the new model with `fresh = true` and `used_non_gemini_model = false`.
- **A -> B -> A Bidirectional `<cross_model_turn_sync>` Incremental Sync**: Returning to an earlier model tape in the same topic preserves 100% of that model's KV prefix cache, `cascade_id`, `turn_nodes` parent chain, and `thoughtSignature` lineage while injecting all intervening user/assistant/tool turns produced on other models as a sanitized `<cross_model_turn_sync>` block on the active user turn (supports arbitrary `A <-> B <-> C` ping-pong switches, mid-Flowlock switches, and post-sync user rewinds).
- **Pending-Tool (`waiting_client`) Checkpoint Continuity**: Advances `anchorCheckpoints` cleanly across interrupted tool loops so human follow-up turns or rewinds after `MaxVCPLoopStream` never duplicate the prior user anchor.

## v1.2.5 Error-Bubble & Safety-Filter Recovery Changelog
- **Upstream Filter & Rejected `finish_reason` Gate (`isRejectedFinishReason` + `isErrorLikeText`)**: Blocks dirty tape commits when upstream returns HTTP 200 SSE with `finish_reason` in `content_filter / safety / prohibited_content / blocklist / recitation / error / malformed_function_call`, Gemini safety filter notices (`This request was blocked by Gemini's filters.`), or client stream-interruption banners (`**流式响应中断**:`).
- **Aborted/Error Bubble Shield Across Same-Model & Cross-Model Continuation (`errorBubblesFiltered`)**: Prevents uncommitted client partial/error bubbles saved in `history.json` after an interrupted tool loop or filtered response from being misclassified as extra cross-model turns in `extraMsgsAfterLastAnchor`, `<cross_model_turn_sync>`, or `<prior_context_handoff>`.


## v1.2.6 Context-Compaction Boundary & Epoch Hardening Changelog
- **Dedicated `compactionResets` Rollover Accounting (`extractCompactionEpochFp`)**: Distinguishes normal VChat `<context_checkpoint>` context compaction rollovers (clean `new_root` fresh starts) from genuine user message edits/deletions (`rewindsDetected`).
- **Post-Compaction OneRing Conversation-Start Guard (`findOneRingPrependBoundary`)**: Prevents post-compaction messages tagged with `[OneRing通知:...；这是一个新对话的起点]` from filtering out earlier post-compaction anchors or triggering false tape rewind truncations, while still folding any genuine cross-topic prepends strictly preceding `<context_checkpoint>`.
- **Cross-Model Compaction Epoch Synchronization (`evictStaleCompactionEpochTapes`)**: Scopes sibling-tape detection to the active `compactionEpochFp` and automatically evicts stale pre-compaction sibling model tapes upon committing a post-compaction turn, eliminating false rewinds when switching back to a previously used model after compaction.
- **Verbatim `<context_checkpoint>` Preservation**: Exempts `isContextCheckpointMessage` from `stripEphemeralUserDecorations` in `computeAnchorFingerprint` and `formatMessageForTranscript` so literal audit tokens (e.g. `[本信息由VCPChat客户端注入]...[临时注入结束]`) recorded inside checkpoints are never stripped during cross-model handoffs.

## v1.2.7 Jittered Variable-Length SSE Keepalive & Pre-`[DONE]` Drain Changelog
- **Anti-Metronome Jittered SSE Keepalive (`38s ~ 52s` uniform crypto-random interval)**: Protects long thinking & giant atomic `functionCall` JSON generation windows across Cloudflare Tunnel (`100s` edge idle ceiling) and local transparent NAT/proxies (`60s` idle window) with two full safety margins inside `100s`, while triggering **0** keepalive frames on normal `<38s` turns.
- **Anti-DPI Variable-Length Payload (`buildVariableKeepAliveSseFrame`)**: Randomizes the alphanumeric `chatcmpl-*` chunk ID length across `97` distinct sizes (`~148B..244B`) inside a strict standard OpenAI `delta: {}` SSE frame, defeating constant-length side-channel fingerprinting while passing downstream `data:` scanners (including Go `New-API`'s `OaiStreamHandler` 1-chunk `lastStreamData` lookbehind buffer via dual-frame initial priming) and leaving shadow tapes & signatures 100% untouched.
- **Pre-`[DONE]` Drain Window (`60ms` default)**: Waits `60ms` before emitting `data: [DONE]` so downstream async relay handlers finish marshalling & flushing multi-tens-of-kilobyte `tool_calls` payloads before closing `stopChan`.

---

## 6. 仓库目录结构与完整验证矩阵

```text
agy-chain-guard/
├── agy-chain-guard.mjs            # 零依赖核心边车网关 (v1.2.7)
├── package.json                   # Node >= 18 ESM 脚本入口
├── deploy/
│   └── agy-chain-guard.service    # Linux systemd 守护单元模板
├── sim/
│   ├── stravia-canonical-core.mjs # Stravia Canonical IR / SHA-256 前缀哈希自校准内核
│   └── stravia-v078-sim.mjs       # GenerationChain / PromptAdmission / Antigravity 状态机模拟器
└── test/
    ├── test-guard-hardening.mjs   # v1.2.0 ~ v1.2.7 全量单元与边界加固套件
    ├── test-ab-vcpchat-matrix.mjs # 裸连 vs 边车 6 步工作负载与回滚 DAG A/B 对比矩阵
    └── test-cross-model-sim.mjs   # A -> B -> A -> B 跨模型双 DAG 交接与增量同步模拟验证
```

运行全部离线验证与模拟器矩阵：
```bash
npm run test:all
```
