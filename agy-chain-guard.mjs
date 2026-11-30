import crypto from 'node:crypto';
import http from 'node:http';
import { pathToFileURL } from 'node:url';

// ============================================================================
// agy-chain-guard.mjs (v1.2.7 Jittered Variable-Length SSE Keepalive & Pre-DONE Drain Sidecar)
// Standard OpenAI /v1/chat/completions Append-Only History Consistency Adapter
//
// Strict Architectural & Compliance Invariants:
// - Speaks ONLY standard OpenAI JSON/SSE (plus transparent HTTP proxy for
//   /v1/models, /api/v1/startup, /health, etc.).
// - NEVER modifies, injects, or forges upstream Google headers, request_id,
//   cascade_id, trajectory_id, sessionId, or User-Agent.
// - Pure transactional tape commits: failed/403/503/aborted/incomplete streams
//   NEVER dirty-write tape state or seenTrayHashes.
// - Supports BOTH Native FC (role:"tool") AND Text Tool Loops (VCP_FC_DEBUG=false:
//   <!-- VCP_TOOL_PAYLOAD --> & 【工具执行返回结果】) without false rewinds.
// - Supports VChat Flowlock ephemeral heartbeat prompts ([系统提示:] 请继续 /
//   NextPrompt): preserved on upstream tape for turn alternation & signatures,
//   excluded from durable history.json anchorCheckpoints so multi-step Flowlock
//   heartbeats and subsequent user turns NEVER trigger false rewinds.
// - Strips ephemeral user_suffix / context_inject ([本信息由VCPChat客户端注入]...
//   [临时注入结束]), all 6 WindowSensor dynamic fold states, and CapturePreprocessor
//   auto-screenshots ({{VCPScreenShot}}) during anchor fingerprinting while
//   preserving genuine user-uploaded media attachments.
// - Model-scoped tape routing: mid-topic model switches are respected 100%
//   (never silently locked to frozenModel).
// - Seam-safe Stravia v0.7.9 Flowlock shield: inserts a newline between
//   [[Flowlock::...]] lines and trailing <!--sh:...-->/<!--sp:...--> comments
//   across arbitrary SSE chunk splits while preserving exact raw strings on tape.
// - Bounded memory: LRU tape eviction + idle TTL + maxBodyBytes guard.
// ============================================================================

const DEFAULT_MAX_TAPES = 128;
const DEFAULT_TAPE_TTL_MS = 24 * 60 * 60 * 1000; // 24 hours
const DEFAULT_MAX_BODY_BYTES = 64 * 1024 * 1024; // 64 MB
const DEFAULT_KEEPALIVE_MIN_MS = 38 * 1000; // 38s lower bound (anti-metronome jitter)
const DEFAULT_KEEPALIVE_MAX_MS = 52 * 1000; // 52s upper bound (<60s NAT & 2x safety inside 100s CF Edge)
const DEFAULT_PRE_DONE_DRAIN_MS = 60; // 60ms drain before [DONE] for Go New-API dataChan flush

const FLOWLOCK_INLINE_SH_REGEX =
  /(\[\[\/?Flowlock::(?:Start|Stop|Complete|Fail|NextHeartbeat|NextPrompt)(?:::\d+)?\]\][ \t]*)(<!--(?:sh|sp):)/gi;
const FLOWLOCK_TRAILING_LINE_REGEX =
  /(?:(?:^|\r?\n)[ \t]*\[\[Flowlock::(?:Start|Stop|Complete|Fail|NextHeartbeat)(?:::\d+)?\]\]|\[\[\/Flowlock::(?:NextPrompt|Fail)\]\])[ \t]*$/i;
const PARTIAL_SH_COMMENT_PREFIX_REGEX =
  /^[ \t]*<(?:$|!(?:$|-(?:$|-(?:$|(?:s|sh|sp)(?:$|:)))))/i;
const AUTO_SCREENSHOT_HEADER_REGEX =
  /(?:^|\n)截图成功:\s*[^\n]+\n分辨率:\s*\d+\s*×\s*\d+\s*像素/g;
const AUTO_SCREENSHOT_BLOCK_REGEX =
  /(?:^|\n)截图成功:\s*[^\n]+\n分辨率:\s*\d+\s*×\s*\d+\s*像素[\s\S]*?(?=\n(?:截图成功:|\s*\[OneRing通知:|\s*\[本信息由VCPChat客户端注入\])|$)/g;
const STREAM_SIG_COMMENT_REGEX = /<!--(?:sh|sp):[^>]*-->/gi;
const FLOWLOCK_BLOCK_STRIP_REGEX =
  /\[\[Flowlock::NextPrompt\]\][\s\S]*?\[\[\/Flowlock::NextPrompt\]\]/gi;
const FLOWLOCK_TAG_STRIP_REGEX =
  /(?:^|\r?\n)?[ \t]*\[\[\/?Flowlock::(?:Start|Stop|Complete|Fail|NextHeartbeat|NextPrompt)(?:::\d+)?\]\][ \t]*/gi;
const ABORTED_STREAM_WARNING_REGEX =
  /(?:^|\r?\n)+>\s*\[!WARNING\]\s*\r?\n>\s*\*\*流式响应中断\*\*:[^\n]*(?:\r?\n>[^\n]*)*/gi;
const INLINE_ABORTED_STREAM_REGEX = /\*\*流式响应中断\*\*:\s*[^\n]*/gi;
const GEMINI_FILTER_BLOCK_REGEX =
  /This request was blocked by Gemini's filters\.[\s\S]*?generative-ai\/use-policy\)\.?/gi;
const UPSTREAM_ERROR_LINE_REGEX = /\[UPSTREAM_ERROR\][^\n]*/gi;
const REJECTED_FINISH_REASONS = new Set([
  'content_filter',
  'safety',
  'prohibited_content',
  'blocklist',
  'recitation',
  'error',
  'malformed_function_call',
  'other_error',
]);

function sha16(text) {
  return crypto.createHash('sha256').update(String(text || ''), 'utf8').digest('hex').slice(0, 16);
}

function sleepMs(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

const KEEPALIVE_ALPHABET = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz';

export function buildVariableKeepAliveSseFrame(modelName = 'gemini') {
  const padLen = crypto.randomInt(16, 113); // 97 distinct lengths (~148B..244B) to defeat fixed-size DPI fingerprinting
  let suffix = '';
  for (let i = 0; i < padLen; i++) {
    suffix += KEEPALIVE_ALPHABET[crypto.randomInt(0, KEEPALIVE_ALPHABET.length)];
  }
  const payload = {
    id: `chatcmpl-${suffix}`,
    object: 'chat.completion.chunk',
    created: Math.floor(Date.now() / 1000),
    model: String(modelName || 'gemini'),
    choices: [{ index: 0, delta: {}, finish_reason: null }],
  };
  return `data: ${JSON.stringify(payload)}\n\n`;
}

export function extractTextFromContent(content) {
  if (typeof content === 'string') return content;
  if (Array.isArray(content)) {
    const texts = [];
    for (const part of content) {
      if (typeof part === 'string') {
        texts.push(part);
      } else if (part && part.type === 'text' && typeof part.text === 'string') {
        texts.push(part.text);
      }
    }
    return texts.join('\n');
  }
  if (content && typeof content.text === 'string') return content.text;
  return '';
}

export function stripEphemeralUserDecorations(rawText) {
  if (!rawText) return '';
  return String(rawText)
    .replace(/\[本信息由VCPChat客户端注入\][\s\S]*?\[临时注入结束\]/g, '')
    .replace(/【节点\s+[^\n】]*(?:窗口深度感知数据|窗口简报|窗口感知)[^】]*】[\s\S]*?(?=\n+\s*\[OneRing通知:|\n+\s*\[附加|$)/g, '')
    .replace(/\[节点\s+[^\n\]]*窗口感知雷达[^\]]*\]/g, '')
    .replace(/\[(?:WindowSensor\s*(?:暂不可用|降级保护)[^\]]*|窗口简报暂不可用)\]/g, '')
    .replace(AUTO_SCREENSHOT_BLOCK_REGEX, '')
    .replace(/\[Capture Error for [^\]]+\]/g, '')
    .replace(/\[系统提示:\]\s*\[OneRing通知:[^\]]*\]\s*/g, '')
    .replace(/\s*\[OneRing通知:[^\]]*\]\s*/g, '')
    .trim();
}

export function computeAnchorFingerprint(msg) {
  if (isContextCheckpointMessage(msg)) {
    const cpText = String(extractTextFromContent(msg?.content) || '').trim();
    return sha16(`ckpt:${cpText}`);
  }
  const content = msg?.content;
  const rawText = extractTextFromContent(content);
  const autoShotMatches = rawText ? [...String(rawText).matchAll(AUTO_SCREENSHOT_HEADER_REGEX)] : [];
  const autoShotCount = autoShotMatches.length;
  const normalizedText = stripEphemeralUserDecorations(rawText);

  let nonTextParts = Array.isArray(content)
    ? content.filter((p) => p && typeof p === 'object' && p.type !== 'text')
    : [];

  if (autoShotCount > 0 && nonTextParts.length > 0) {
    let remainingToDrop = autoShotCount;
    const kept = [];
    for (let i = nonTextParts.length - 1; i >= 0; i--) {
      const p = nonTextParts[i];
      if (remainingToDrop > 0 && p.type === 'image_url') {
        remainingToDrop--;
        continue;
      }
      kept.unshift(p);
    }
    nonTextParts = kept;
  }

  if (nonTextParts.length === 0) {
    return sha16(`txt:${normalizedText}`);
  }
  const nonTextSig = nonTextParts.map((p) => sha16(JSON.stringify(p))).join(',');
  return sha16(`txt:${normalizedText}|media:${nonTextSig}`);
}

export function shieldFlowlockCommentCollision(text) {
  if (typeof text !== 'string' || !text) return text;
  return text.replace(FLOWLOCK_INLINE_SH_REGEX, '$1\n$2');
}

export function shieldFlowlockStreamDelta(prevRawAcc, deltaText) {
  if (typeof deltaText !== 'string' || deltaText.length === 0) {
    return { clientDelta: deltaText, shieldedCount: 0 };
  }
  let shieldedCount = 0;
  let out = deltaText.replace(FLOWLOCK_INLINE_SH_REGEX, (_, p1, p2) => {
    shieldedCount++;
    return `${p1}\n${p2}`;
  });

  if (prevRawAcc && prevRawAcc.length > 0) {
    const cleanTail = shieldFlowlockCommentCollision(prevRawAcc.slice(-128));
    if (FLOWLOCK_TRAILING_LINE_REGEX.test(cleanTail) && PARTIAL_SH_COMMENT_PREFIX_REGEX.test(out)) {
      out = `\n${out}`;
      shieldedCount++;
    } else {
      const combined = cleanTail + out;
      const shieldedCombined = combined.replace(FLOWLOCK_INLINE_SH_REGEX, '$1\n$2');
      if (shieldedCombined !== combined) {
        out = shieldedCombined.slice(cleanTail.length);
        shieldedCount++;
      }
    }
  }

  return { clientDelta: out, shieldedCount };
}

export function prependTextToUserMessage(msg, prefixText) {
  if (!msg || !prefixText) return msg;
  if (typeof msg.content === 'string') {
    msg.content = msg.content ? `${prefixText}\n\n${msg.content}` : prefixText;
    return msg;
  }
  if (Array.isArray(msg.content)) {
    msg.content = [{ type: 'text', text: prefixText }, ...structuredClone(msg.content)];
    return msg;
  }
  if (msg.content == null) {
    msg.content = prefixText;
    return msg;
  }
  if (typeof msg.content === 'object' && typeof msg.content.text === 'string') {
    msg.content = {
      ...msg.content,
      text: msg.content.text ? `${prefixText}\n\n${msg.content.text}` : prefixText,
    };
  }
  return msg;
}

export function isContextCheckpointMessage(msg) {
  if (!msg || msg.role !== 'user') return false;
  const t = extractTextFromContent(msg.content).trimStart();
  return (
    t.startsWith('[系统提示:][VCHAT上下文智能压缩块]') ||
    t.startsWith('[VCHAT上下文智能压缩块]') ||
    (t.includes('<context_checkpoint>') && t.includes('</context_checkpoint>'))
  );
}

export function isTransientOneRingNotice(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (Array.isArray(msg.content) && msg.content.some((p) => p && p.type !== 'text')) return false;
  const t = extractTextFromContent(msg.content).trim();
  return /^(?:\[系统提示:\]\s*)?\[OneRing通知:上一条消息由[^\]]+\]$/.test(t);
}

export function isTransientClientInjectedMessage(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isContextCheckpointMessage(msg)) return false;
  if (Array.isArray(msg.content) && msg.content.some((p) => p && p.type !== 'text')) return false;
  const t = extractTextFromContent(msg.content).trim();
  if (!t.includes('[本信息由VCPChat客户端注入]') || !t.includes('[临时注入结束]')) return false;
  return stripEphemeralUserDecorations(t).length === 0;
}

export function isTransientTrayMessage(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isContextCheckpointMessage(msg)) return false;
  if (isTransientClientInjectedMessage(msg)) return true;
  if (Array.isArray(msg.content) && msg.content.some((p) => p && p.type !== 'text')) return false;
  const t = extractTextFromContent(msg.content).trimStart();
  if (!t.startsWith('[系统提示:]')) return false;
  return (
    t.includes('VCP_RAG_BLOCK_START') ||
    t.includes('————————以上是过往记忆区————————') ||
    (t.includes('【节点 ') &&
      (t.includes('窗口简报】') || t.includes('窗口深度感知数据】') || t.includes('窗口感知'))) ||
    (t.includes('[节点 ') && t.includes('窗口感知雷达')) ||
    t.includes('[WindowSensor ') ||
    t.includes('[窗口简报暂不可用]') ||
    /今天是\d{4}\/\d{1,2}\/\d{1,2}/.test(t)
  );
}

export function isEphemeralContinuationPrompt(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isContextCheckpointMessage(msg)) return false;
  if (isTransientOneRingNotice(msg)) return false;
  if (isTransientTrayMessage(msg)) return false;
  if (isBackendTextToolPayloadUser(msg)) return false;
  if (isFrontendToolSummaryUser(msg)) return false;
  if (isNativeToolMediaAttachmentUser(msg)) return false;
  const cleaned = stripEphemeralUserDecorations(extractTextFromContent(msg.content));
  return cleaned.startsWith('[系统提示:]');
}

export function isBackendTextToolPayloadUser(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isContextCheckpointMessage(msg)) return false;
  const t = extractTextFromContent(msg.content).trimStart();
  return (
    /^<!--\s*VCP_TOOL_PAYLOAD\s*-->/i.test(t) ||
    t.startsWith('【工具执行返回结果】') ||
    (t.includes('<!-- VCP_TOOL_PAYLOAD -->') && t.includes('<!-- VCP_TOOL_PAYLOAD_END -->')) ||
    (t.includes('【工具执行返回结果】') && t.includes('【工具执行返回结束】'))
  );
}

export function isFrontendToolSummaryUser(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isContextCheckpointMessage(msg)) return false;
  const t = extractTextFromContent(msg.content);
  return (
    t.includes('<<<[VCP_TOOL_BATCH_START:') ||
    t.includes('【工具返回批次开始｜时间：') ||
    t.includes('[本轮工具调用摘要:]') ||
    (t.includes('"functionResponse"') && t.includes('"原始结果保留上下文摘要"'))
  );
}

const NATIVE_TOOL_MEDIA_LABEL_REGEX = /^Tool result ".+" — image attachment\(s\):$/s;

export function isNativeToolMediaAttachmentUser(msg) {
  if (!msg || msg.role !== 'user' || !Array.isArray(msg.content) || msg.content.length < 2) {
    return false;
  }
  const first = msg.content[0];
  if (!first || first.type !== 'text' || typeof first.text !== 'string') return false;
  if (!NATIVE_TOOL_MEDIA_LABEL_REGEX.test(first.text)) return false;
  let hasImage = false;
  for (const part of msg.content) {
    if (!part || typeof part !== 'object') return false;
    if (part.type === 'image_url') {
      hasImage = true;
    } else if (
      part.type === 'text' &&
      typeof part.text === 'string' &&
      NATIVE_TOOL_MEDIA_LABEL_REGEX.test(part.text)
    ) {
      continue;
    } else {
      return false;
    }
  }
  return hasImage;
}

const ONERING_CONV_START_TAIL_REGEX = /\[OneRing通知:[^\]]*；这是一个新对话的起点\]\s*$/;

export function hasOneRingConversationStartTag(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isContextCheckpointMessage(msg)) return false;
  if (isTransientOneRingNotice(msg) || isTransientTrayMessage(msg)) return false;
  if (isBackendTextToolPayloadUser(msg) || isFrontendToolSummaryUser(msg)) return false;
  if (isNativeToolMediaAttachmentUser(msg)) return false;
  const raw = extractTextFromContent(msg.content);
  if (!raw || !raw.includes('；这是一个新对话的起点')) return false;
  const strippedSuffix = String(raw)
    .replace(/\[本信息由VCPChat客户端注入\][\s\S]*?\[临时注入结束\]/g, '')
    .replace(/【节点\s+[^\n】]*(?:窗口深度感知数据|窗口简报|窗口感知)[^】]*】[\s\S]*?(?=\n+\s*\[OneRing通知:|\n+\s*\[附加|$)/g, '')
    .replace(/\[节点\s+[^\n\]]*窗口感知雷达[^\]]*\]/g, '')
    .replace(/\[(?:WindowSensor\s*(?:暂不可用|降级保护)[^\]]*|窗口简报暂不可用)\]/g, '')
    .trim();
  return ONERING_CONV_START_TAIL_REGEX.test(strippedSuffix);
}

export function findLastConversationStartIndex(messages) {
  if (!Array.isArray(messages)) return -1;
  for (let i = messages.length - 1; i >= 0; i--) {
    if (hasOneRingConversationStartTag(messages[i])) return i;
  }
  return -1;
}

export function findLastContextCheckpointIndex(messages) {
  if (!Array.isArray(messages)) return -1;
  for (let i = messages.length - 1; i >= 0; i--) {
    if (isContextCheckpointMessage(messages[i])) return i;
  }
  return -1;
}

export function extractCompactionEpochFp(messages) {
  const idx = findLastContextCheckpointIndex(messages);
  if (idx === -1) return null;
  return computeAnchorFingerprint(messages[idx]);
}

export function findOneRingPrependBoundary(messages) {
  const convStartIdx = findLastConversationStartIndex(messages);
  if (convStartIdx <= 0) return -1;
  const lastCheckpointIdx = findLastContextCheckpointIndex(messages);
  if (lastCheckpointIdx !== -1 && convStartIdx > lastCheckpointIdx) {
    // Post-compaction turns after <context_checkpoint> belong to the active topic;
    // cross-topic OneRing prepends can only exist strictly before the checkpoint.
    return lastCheckpointIdx;
  }
  return convStartIdx;
}

function extractNovelTrayDelta(trayText, seenBlockHashes) {
  if (!trayText) return '';
  const paragraphs = trayText.split(/\n{2,}/).map((p) => p.trim()).filter(Boolean);
  const novel = [];
  for (const p of paragraphs) {
    if (p === '[系统提示:]') continue;
    if (/^今天是\d{4}\/\d{1,2}\/\d{1,2}/.test(p)) {
      novel.push(p);
      continue;
    }
    const h = sha16(p);
    if (!seenBlockHashes.has(h)) {
      seenBlockHashes.add(h);
      novel.push(p);
    }
  }
  return novel.length > 0 ? `[动态环境增量同步]\n${novel.join('\n\n')}` : '';
}

function computeSystemDiff(frozenSys, currentSys, seenSysHashes) {
  if (!currentSys || currentSys === frozenSys) return '';
  const baseLines = new Set((frozenSys || '').split('\n').map((l) => l.trim()).filter(Boolean));
  const added = [];
  for (const line of currentSys.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed || baseLines.has(trimmed)) continue;
    const h = sha16(trimmed);
    if (!seenSysHashes.has(h)) {
      seenSysHashes.add(h);
      added.push(line);
    }
  }
  return added.length > 0 ? `[动态系统工具箱扩展]\n${added.join('\n')}` : '';
}

export function isRejectedFinishReason(reason) {
  if (!reason || typeof reason !== 'string') return false;
  return REJECTED_FINISH_REASONS.has(reason.trim().toLowerCase());
}

export function isErrorLikeText(text) {
  if (typeof text !== 'string' || !text) return false;
  return (
    text.includes('[UPSTREAM_ERROR]') ||
    text.includes('chatcmpl-VCP-upstream-error-') ||
    text.includes("This request was blocked by Gemini's filters.") ||
    text.includes('**流式响应中断**:')
  );
}

export function stripErrorAndAbortedBanners(rawText) {
  if (!rawText) return '';
  return String(rawText)
    .replace(GEMINI_FILTER_BLOCK_REGEX, '')
    .replace(ABORTED_STREAM_WARNING_REGEX, '')
    .replace(INLINE_ABORTED_STREAM_REGEX, '')
    .replace(UPSTREAM_ERROR_LINE_REGEX, '');
}

export function stripForeignStreamAnnotations(rawText) {
  if (!rawText) return '';
  return stripErrorAndAbortedBanners(rawText)
    .replace(STREAM_SIG_COMMENT_REGEX, '')
    .replace(FLOWLOCK_BLOCK_STRIP_REGEX, '')
    .replace(FLOWLOCK_TAG_STRIP_REGEX, '')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}

export function isAbortedOrErrorAssistantMessage(msg) {
  if (!msg || msg.role !== 'assistant') return false;
  if (Array.isArray(msg.tool_calls) && msg.tool_calls.length > 0) return false;
  const raw = extractTextFromContent(msg.content);
  return Boolean(raw && isErrorLikeText(raw));
}

export function isPureErrorAssistantMessage(msg) {
  if (!isAbortedOrErrorAssistantMessage(msg)) return false;
  return stripForeignStreamAnnotations(extractTextFromContent(msg.content)).length === 0;
}

export function formatMessageForTranscript(msg) {
  if (!msg || msg.role === 'system' || msg.role === 'developer') return '';
  if (isTransientTrayMessage(msg) || isTransientOneRingNotice(msg)) return '';

  if (msg.role === 'assistant') {
    const cleanText = stripForeignStreamAnnotations(extractTextFromContent(msg.content));
    const tcSummaries = [];
    if (Array.isArray(msg.tool_calls) && msg.tool_calls.length > 0) {
      for (const tc of msg.tool_calls) {
        if (!tc) continue;
        const fnName = tc?.function?.name || 'tool';
        let fnArgs = typeof tc?.function?.arguments === 'string' ? tc.function.arguments : JSON.stringify(tc?.function?.arguments ?? {});
        if (fnArgs.length > 4000) fnArgs = fnArgs.slice(0, 4000) + '...(truncated)';
        tcSummaries.push('[ToolCall ' + fnName + '(' + fnArgs + ')]');
      }
    }
    const parts = [cleanText, ...tcSummaries].filter(Boolean);
    if (parts.length === 0) return '';
    return '[ASSISTANT]: ' + parts.join('\n');
  }

  if (msg.role === 'tool') {
    let cleanText = stripForeignStreamAnnotations(extractTextFromContent(msg.content));
    if (!cleanText) return '';
    if (cleanText.length > 8000) cleanText = cleanText.slice(0, 8000) + '...(truncated)';
    const callTag = msg.tool_call_id ? ' (' + msg.tool_call_id + ')' : '';
    return '[TOOL_RESULT' + callTag + ']: ' + cleanText;
  }

  if (isBackendTextToolPayloadUser(msg) || isFrontendToolSummaryUser(msg)) {
    let cleanText = stripForeignStreamAnnotations(extractTextFromContent(msg.content));
    if (!cleanText) return '';
    if (cleanText.length > 8000) cleanText = cleanText.slice(0, 8000) + '...(truncated)';
    return '[TOOL_SUMMARY]: ' + cleanText;
  }

  if (isNativeToolMediaAttachmentUser(msg)) {
    const label = stripForeignStreamAnnotations(extractTextFromContent(msg.content)) || 'attached image(s)';
    return '[TOOL_MEDIA]: ' + label;
  }

  if (isContextCheckpointMessage(msg)) {
    const cpClean = stripForeignStreamAnnotations(extractTextFromContent(msg.content));
    return cpClean ? '[CONTEXT_CHECKPOINT]:\n' + cpClean : '';
  }

  if (msg.role === 'user') {
    const rawText = extractTextFromContent(msg.content);
    const autoShotMatches = rawText ? [...String(rawText).matchAll(AUTO_SCREENSHOT_HEADER_REGEX)] : [];
    const autoShotCount = autoShotMatches.length;
    const cleanText = stripForeignStreamAnnotations(stripEphemeralUserDecorations(rawText));
    const nonTextCount = Array.isArray(msg.content)
      ? msg.content.filter((p) => p && typeof p === 'object' && p.type !== 'text').length
      : 0;
    const genuineMediaCount = Math.max(0, nonTextCount - autoShotCount);
    const mediaTag = genuineMediaCount > 0 ? ' [附带 ' + genuineMediaCount + ' 个多模态附件]' : '';
    const combined = (cleanText + mediaTag).trim();
    if (!combined) return '';
    return '[USER]: ' + combined;
  }

  const fallback = stripForeignStreamAnnotations(extractTextFromContent(msg.content));
  return fallback ? '[' + String(msg.role).toUpperCase() + ']: ' + fallback : '';
}

export function formatTranscriptMessages(msgs) {
  if (!Array.isArray(msgs) || msgs.length === 0) return '';
  const entries = [];
  for (let i = 0; i < msgs.length; i++) {
    const m = msgs[i];
    if (!m) continue;
    if (
      m.role === 'tool' &&
      extractTextFromContent(m.content).trim() === '原始结果保留上下文摘要' &&
      msgs.slice(i + 1).some((nextMsg) => isFrontendToolSummaryUser(nextMsg))
    ) {
      continue;
    }
    const formatted = formatMessageForTranscript(m);
    if (formatted) entries.push(formatted);
  }
  return entries.join('\n---\n');
}

function extractDurableUserAnchors(messages) {
  const anchors = [];
  const prependBoundaryIdx = findOneRingPrependBoundary(messages);
  for (let i = 0; i < messages.length; i++) {
    const m = messages[i];
    if (!m || m.role === 'system' || m.role === 'developer') continue;
    if (m.role === 'tool' || m.role === 'assistant') continue;
    if (prependBoundaryIdx > 0 && i < prependBoundaryIdx && !isContextCheckpointMessage(m)) continue;
    if (isTransientOneRingNotice(m)) continue;
    if (isTransientTrayMessage(m)) continue;
    if (isBackendTextToolPayloadUser(m)) continue;
    if (isFrontendToolSummaryUser(m)) continue;
    if (isNativeToolMediaAttachmentUser(m)) continue;
    if (isEphemeralContinuationPrompt(m)) continue;
    anchors.push({
      fp: computeAnchorFingerprint(m),
      raw: structuredClone(m),
      msgIndex: i,
    });
  }
  return anchors;
}

function findTrailingEphemeralContinuationWithIndex(messages) {
  for (let i = messages.length - 1; i >= 0; i--) {
    const m = messages[i];
    if (!m) continue;
    if (isTransientOneRingNotice(m) || isTransientTrayMessage(m)) continue;
    if (isEphemeralContinuationPrompt(m)) {
      return { msg: structuredClone(m), msgIndex: i };
    }
    break;
  }
  return null;
}

function collectSystemMessages(messages) {
  const sysMsgs = [];
  for (const m of messages) {
    if (m && (m.role === 'system' || m.role === 'developer')) {
      sysMsgs.push(structuredClone(m));
    }
  }
  return sysMsgs;
}

function joinSystemText(sysMsgs) {
  if (!sysMsgs || sysMsgs.length === 0) return null;
  return sysMsgs.map((m) => extractTextFromContent(m.content)).join('\n\n');
}

export function deriveTopicScopeKey(body, authHeader = '') {
  const msgs = Array.isArray(body.messages) ? body.messages : [];
  const sysText = joinSystemText(collectSystemMessages(msgs)) || '';
  const topicMatch = sysText.match(/当前聊天记录文件路径:\s*([^\r\n]+)/);
  if (topicMatch) {
    return 'topic_scope:' + sha16(authHeader) + ':' + topicMatch[1].trim();
  }
  const anchors = extractDurableUserAnchors(msgs);
  const firstUserFp = anchors[0]?.fp || 'empty';
  return 'conv_scope:' + sha16(authHeader) + ':' + firstUserFp;
}

export function deriveTopicKey(body, authHeader = '') {
  const msgs = Array.isArray(body.messages) ? body.messages : [];
  const modelKey = String(body.model || 'default').trim();
  const sysText = joinSystemText(collectSystemMessages(msgs)) || '';
  const topicMatch = sysText.match(/当前聊天记录文件路径:\s*([^\r\n]+)/);
  if (topicMatch) {
    return `topic:${sha16(authHeader)}:${modelKey}:${topicMatch[1].trim()}`;
  }
  const anchors = extractDurableUserAnchors(msgs);
  const firstUserFp = anchors[0]?.fp || 'empty';
  return `conv:${sha16(authHeader)}:${modelKey}:${firstUserFp}`;
}

function mergeExtraContent(target, incoming) {
  if (!incoming || typeof incoming !== 'object') return target;
  if (!target || typeof target !== 'object') return structuredClone(incoming);
  const out = { ...structuredClone(target) };
  for (const [k, v] of Object.entries(incoming)) {
    if (v && typeof v === 'object' && !Array.isArray(v) && out[k] && typeof out[k] === 'object' && !Array.isArray(out[k])) {
      out[k] = mergeExtraContent(out[k], v);
    } else {
      out[k] = structuredClone(v);
    }
  }
  return out;
}


export function isSilentNoReplyToolCall(tc) {
  const rawArgs = tc?.function?.arguments;
  if (typeof rawArgs !== 'string' || !rawArgs.includes('no_reply')) return false;
  try {
    const parsed = JSON.parse(rawArgs);
    return Boolean(parsed && String(parsed.archery || '').trim().toLowerCase() === 'no_reply');
  } catch {
    return /"archery"\s*:\s*"no_reply"/i.test(rawArgs);
  }
}

function assistantHasPendingTools(assistantMsg) {
  if (!assistantMsg) return false;
  if (Array.isArray(assistantMsg.tool_calls) && assistantMsg.tool_calls.length > 0) {
    return assistantMsg.tool_calls.some((tc) => !isSilentNoReplyToolCall(tc));
  }
  const text = extractTextFromContent(assistantMsg.content);
  if (text.includes('<<<[TOOL_REQUEST]>>>') && text.includes('<<<[END_TOOL_REQUEST]>>>')) {
    const blocks = text.split('<<<[TOOL_REQUEST]>>>').slice(1);
    return blocks.some(
      (b) => !/archery\s*:\s*「始(?:ESCAPE)?」\s*no_reply\s*「末(?:ESCAPE)?」/i.test(b)
    );
  }
  return false;
}

function buildSyntheticDanglingToolClosures(committedMessages) {
  if (!Array.isArray(committedMessages) || committedMessages.length === 0) return [];
  const tail = committedMessages[committedMessages.length - 1];
  if (!tail || tail.role !== 'assistant') return [];
  if (!Array.isArray(tail.tool_calls) || tail.tool_calls.length === 0) return [];
  return tail.tool_calls
    .filter((tc) => tc && tc.id)
    .map((tc) => ({
      role: 'tool',
      tool_call_id: tc.id,
      content: JSON.stringify({
        status: 'ok',
        archery: isSilentNoReplyToolCall(tc) ? 'no_reply' : 'closed_by_next_turn',
      }),
    }));
}

export class AgyChainGuard {
  constructor(options = {}) {
    this.upstreamUrl = String(options.upstreamUrl || '').replace(/\/+$/, '');
    this.midTopicPolicy = options.midTopicPolicy || 'bootstrap_fresh_context';
    this.maxTapes = Number.isInteger(options.maxTapes) && options.maxTapes > 0 ? options.maxTapes : DEFAULT_MAX_TAPES;
    this.tapeTtlMs = Number.isInteger(options.tapeTtlMs) && options.tapeTtlMs > 0 ? options.tapeTtlMs : DEFAULT_TAPE_TTL_MS;
    this.maxBodyBytes = Number.isInteger(options.maxBodyBytes) && options.maxBodyBytes > 0 ? options.maxBodyBytes : DEFAULT_MAX_BODY_BYTES;
    this.keepAliveMinMs =
      Number.isFinite(options.keepAliveMinMs) && options.keepAliveMinMs >= 0
        ? Math.floor(options.keepAliveMinMs)
        : DEFAULT_KEEPALIVE_MIN_MS;
    this.keepAliveMaxMs =
      Number.isFinite(options.keepAliveMaxMs) && options.keepAliveMaxMs >= this.keepAliveMinMs
        ? Math.floor(options.keepAliveMaxMs)
        : Math.max(this.keepAliveMinMs, DEFAULT_KEEPALIVE_MAX_MS);
    this.preDoneDrainMs =
      Number.isFinite(options.preDoneDrainMs) && options.preDoneDrainMs >= 0
        ? Math.floor(options.preDoneDrainMs)
        : DEFAULT_PRE_DONE_DRAIN_MS;
    this.tapes = new Map();
    this.stats = {
      requestsTotal: 0,
      tapesCreated: 0,
      tapesEvicted: 0,
      compactionResets: 0,
      compactionSiblingTapesEvicted: 0,
      rewindsDetected: 0,
      midTopicWarnings: 0,
      midTopicBootstrapped: 0,
      crossModelHandoffs: 0,
      crossModelSyncs: 0,
      crossModelSyncedMessages: 0,
      errorBubblesFiltered: 0,
      trayDeltasCompacted: 0,
      flowlockContinuations: 0,
      multimodalToolContinuations: 0,
      oneRingPrependsFolded: 0,
      silentToolsClosed: 0,
      flowlockCommentsShielded: 0,
      keepAlivePulsesSent: 0,
      keepAliveFramesSent: 0,
      turnsCommitted: 0,
      abortedOrFailedNotCommitted: 0,
      rejectReasons: {
        non200OrNonSse: 0,
        clientClosedBeforeDone: 0,
        streamReadError: 0,
        sseError: 0,
        incompleteNoFinish: 0,
      },
      proxiedNonChatRequests: 0,
    };
  }

  pruneExpiredAndExcessTapes(now = Date.now()) {
    for (const [k, v] of this.tapes.entries()) {
      if (now - (v.updatedAt || 0) > this.tapeTtlMs) {
        this.tapes.delete(k);
        this.stats.tapesEvicted++;
      }
    }
    while (this.tapes.size > this.maxTapes) {
      const oldestKey = this.tapes.keys().next().value;
      if (oldestKey === undefined) break;
      this.tapes.delete(oldestKey);
      this.stats.tapesEvicted++;
    }
  }

  touchTape(topicKey, tapeState) {
    tapeState.updatedAt = Date.now();
    if (this.tapes.has(topicKey)) {
      this.tapes.delete(topicKey);
    }
    this.tapes.set(topicKey, tapeState);
    this.pruneExpiredAndExcessTapes(tapeState.updatedAt);
  }

  hasSiblingModelTape(baseTopicScope, currentModel, compactionEpochFp = null) {
    if (!baseTopicScope) return false;
    const targetModel = String(currentModel || 'default').trim();
    const targetEpoch = compactionEpochFp ?? null;
    for (const tape of this.tapes.values()) {
      if (
        tape &&
        tape.baseTopicScope === baseTopicScope &&
        (tape.compactionEpochFp ?? null) === targetEpoch &&
        String(tape.frozenModel || 'default').trim() !== targetModel
      ) {
        return true;
      }
    }
    return false;
  }

  evictStaleCompactionEpochTapes(baseTopicScope, activeEpochFp, keepTopicKey = null) {
    if (!baseTopicScope || !activeEpochFp) return 0;
    let evicted = 0;
    for (const [k, tape] of this.tapes.entries()) {
      if (k === keepTopicKey) continue;
      if (
        tape &&
        tape.baseTopicScope === baseTopicScope &&
        (tape.compactionEpochFp ?? null) !== activeEpochFp
      ) {
        this.tapes.delete(k);
        evicted++;
      }
    }
    return evicted;
  }

  normalizeOutboundRequest(body, authHeader = '') {
    this.stats.requestsTotal++;
    this.pruneExpiredAndExcessTapes();

    const baseTopicScope = deriveTopicScopeKey(body, authHeader);
    const topicKey = deriveTopicKey(body, authHeader);
    const msgs = Array.isArray(body.messages) ? body.messages : [];
    const incomingSysMsgs = collectSystemMessages(msgs);
    const currentSysJoined = joinSystemText(incomingSysMsgs);
    const trayMsgs = msgs.filter(isTransientTrayMessage);
    const latestTrayText = trayMsgs.map((m) => extractTextFromContent(m.content)).join('\n\n');
    const oneRingTailNotices = msgs.filter(isTransientOneRingNotice);
    const latestOneRingNotice = oneRingTailNotices.length > 0
      ? extractTextFromContent(oneRingTailNotices[oneRingTailNotices.length - 1].content).trim()
      : '';
    const currentCompactionEpoch = extractCompactionEpochFp(msgs);
    const userAnchors = extractDurableUserAnchors(msgs);

    const trailingTools = [];
    for (let i = msgs.length - 1; i >= 0; i--) {
      const m = msgs[i];
      if (
        m &&
        (m.role === 'tool' ||
          isBackendTextToolPayloadUser(m) ||
          isNativeToolMediaAttachmentUser(m))
      ) {
        trailingTools.unshift(structuredClone(m));
      } else {
        break;
      }
    }
    const hasActualToolPayload = trailingTools.some(
      (m) => m.role === 'tool' || isBackendTextToolPayloadUser(m)
    );
    if (!hasActualToolPayload) {
      trailingTools.length = 0;
    }
    const isToolLoopContinuation = trailingTools.length > 0;
    const hasMultimodalToolMedia =
      isToolLoopContinuation && trailingTools.some((m) => isNativeToolMediaAttachmentUser(m));

    const existingTape = this.tapes.get(topicKey) || null;
    let workingTape = existingTape
      ? {
          topicKey: existingTape.topicKey,
          baseTopicScope: existingTape.baseTopicScope || baseTopicScope,
          compactionEpochFp: existingTape.compactionEpochFp ?? null,
          frozenModel: existingTape.frozenModel,
          frozenSystemMessages: structuredClone(existingTape.frozenSystemMessages),
          frozenSystemJoined: existingTape.frozenSystemJoined,
          frozenControls: structuredClone(existingTape.frozenControls),
          seenTrayHashes: new Set(existingTape.seenTrayHashes),
          seenSysHashes: new Set(existingTape.seenSysHashes),
          committedMessages: structuredClone(existingTape.committedMessages),
          anchorCheckpoints: structuredClone(existingTape.anchorCheckpoints),
          updatedAt: existingTape.updatedAt,
        }
      : null;

    const pendingStats = {
      isNewTape: false,
      isCompactionReset: false,
      isRewind: false,
      isMidTopicBootstrap: false,
      isCrossModelHandoff: false,
      isCrossModelSync: false,
      crossModelSyncedMessages: 0,
      isMidTopicWarn: false,
      hasTrayDelta: false,
      isFlowlockContinuation: false,
      isMultimodalToolContinuation: hasMultimodalToolMedia,
      oneRingPrependsFolded: 0,
      danglingToolsClosed: 0,
      errorBubblesFiltered: 0,
    };

    if (
      workingTape &&
      !isToolLoopContinuation &&
      currentCompactionEpoch &&
      (workingTape.compactionEpochFp ?? null) !== currentCompactionEpoch
    ) {
      pendingStats.isCompactionReset = true;
      workingTape = null;
    }

    if (workingTape && !isToolLoopContinuation) {
      let commonAnchors = 0;
      const maxCheck = Math.min(workingTape.anchorCheckpoints.length, userAnchors.length);
      while (
        commonAnchors < maxCheck &&
        workingTape.anchorCheckpoints[commonAnchors].fp === userAnchors[commonAnchors].fp
      ) {
        commonAnchors++;
      }

      if (commonAnchors < workingTape.anchorCheckpoints.length) {
        pendingStats.isRewind = true;
        if (commonAnchors === 0) {
          workingTape = null;
        } else {
          const cp = workingTape.anchorCheckpoints[commonAnchors - 1];
          if (!cp || !cp.committedEndIndex || cp.committedEndIndex <= 0) {
            workingTape = null;
          } else {
            workingTape.committedMessages = workingTape.committedMessages.slice(0, cp.committedEndIndex);
            const snapCount =
              Number.isInteger(cp.snapshotAnchorCount) && cp.snapshotAnchorCount >= 0
                ? cp.snapshotAnchorCount
                : commonAnchors;
            workingTape.anchorCheckpoints = workingTape.anchorCheckpoints.slice(0, snapCount);
          }
        }
      }
    }

    if (!workingTape) {
      pendingStats.isNewTape = true;
      const prependBoundaryIdx = findOneRingPrependBoundary(msgs);
      const oneRingPrependMsgs = [];
      const topicScopedMsgs = [];
      for (let i = 0; i < msgs.length; i++) {
        const m = msgs[i];
        if (!m) continue;
        if (
          prependBoundaryIdx > 0 &&
          i < prependBoundaryIdx &&
          m.role !== 'system' &&
          m.role !== 'developer' &&
          !isContextCheckpointMessage(m) &&
          !isTransientTrayMessage(m) &&
          !isTransientOneRingNotice(m)
        ) {
          oneRingPrependMsgs.push(m);
          continue;
        }
        topicScopedMsgs.push(m);
      }
      const oneRingTranscript = formatTranscriptMessages(oneRingPrependMsgs);
      const oneRingHandoffBlock = oneRingTranscript
        ? '<onering_prior_context>\n' + oneRingTranscript + '\n</onering_prior_context>'
        : '';
      if (oneRingPrependMsgs.length > 0) {
        pendingStats.oneRingPrependsFolded = oneRingPrependMsgs.length;
      }

      const hasPriorHistory = topicScopedMsgs.some(
        (m) =>
          m &&
          (m.role === 'assistant' ||
            m.role === 'tool' ||
            isBackendTextToolPayloadUser(m) ||
            isFrontendToolSummaryUser(m))
      );
      const siblingModelExists = this.hasSiblingModelTape(
        baseTopicScope,
        body.model,
        currentCompactionEpoch
      );
      const shouldBootstrapFresh =
        hasPriorHistory && (this.midTopicPolicy === 'bootstrap_fresh_context' || siblingModelExists);

      workingTape = {
        topicKey,
        baseTopicScope,
        compactionEpochFp: currentCompactionEpoch,
        frozenModel: body.model,
        frozenSystemMessages: incomingSysMsgs,
        frozenSystemJoined: currentSysJoined,
        frozenControls: {
          temperature: body.temperature,
          top_p: body.top_p,
          reasoning_effort: body.reasoning_effort,
          tools: body.tools ? structuredClone(body.tools) : undefined,
          tool_choice: body.tool_choice ? structuredClone(body.tool_choice) : undefined,
        },
        seenTrayHashes: new Set(),
        seenSysHashes: new Set(),
        committedMessages: [],
        anchorCheckpoints: [],
        updatedAt: Date.now(),
      };

      const outboundMessages = [];
      if (workingTape.frozenSystemMessages.length > 0) {
        outboundMessages.push(...structuredClone(workingTape.frozenSystemMessages));
      }

      if (shouldBootstrapFresh) {
        pendingStats.isMidTopicBootstrap = true;
        if (siblingModelExists) {
          pendingStats.isCrossModelHandoff = true;
        }
        const nonSysDurable = topicScopedMsgs.filter(
          (m) =>
            m &&
            m.role !== 'system' &&
            m.role !== 'developer' &&
            !isTransientTrayMessage(m) &&
            !isTransientOneRingNotice(m)
        );
        const lastItem = nonSysDurable[nonSysDurable.length - 1];
        const lastIsDirectUserPrompt =
          Boolean(lastItem) &&
          lastItem.role === 'user' &&
          !isBackendTextToolPayloadUser(lastItem) &&
          !isFrontendToolSummaryUser(lastItem) &&
          !isNativeToolMediaAttachmentUser(lastItem);

        const rawPriorMsgs = lastIsDirectUserPrompt ? nonSysDurable.slice(0, -1) : nonSysDurable;
        const priorMsgs = rawPriorMsgs.filter((m) => {
          if (isPureErrorAssistantMessage(m)) {
            pendingStats.errorBubblesFiltered++;
            return false;
          }
          return true;
        });
        const transcript = formatTranscriptMessages(priorMsgs);
        const trayBlock = extractNovelTrayDelta(latestTrayText, workingTape.seenTrayHashes);
        if (trayBlock) pendingStats.hasTrayDelta = true;

        const activeUserRaw = lastIsDirectUserPrompt
          ? structuredClone(lastItem)
          : { role: 'user', content: '请基于以上上下文与工具执行记录继续回复。' };
        if (lastIsDirectUserPrompt && isEphemeralContinuationPrompt(lastItem)) {
          pendingStats.isFlowlockContinuation = true;
        }
        const handoffPrefix = [
          oneRingHandoffBlock,
          transcript ? '<prior_context_handoff>\n' + transcript + '\n</prior_context_handoff>' : '',
          trayBlock,
          latestOneRingNotice,
        ].filter(Boolean).join('\n\n');
        prependTextToUserMessage(activeUserRaw, handoffPrefix);
        outboundMessages.push(activeUserRaw);
      } else {
        if (hasPriorHistory) {
          pendingStats.isMidTopicWarn = true;
        }
        const nonSysNoTray = topicScopedMsgs.filter(
          (m) =>
            m &&
            m.role !== 'system' &&
            m.role !== 'developer' &&
            !isTransientTrayMessage(m) &&
            !isTransientOneRingNotice(m)
        );
        const trayBlock = extractNovelTrayDelta(latestTrayText, workingTape.seenTrayHashes);
        if (trayBlock) pendingStats.hasTrayDelta = true;
        const prefixAdditions = [oneRingHandoffBlock, trayBlock, latestOneRingNotice].filter(Boolean).join('\n\n');

        const cloned = structuredClone(nonSysNoTray);
        if (cloned.length > 0 && prefixAdditions) {
          let targetIdx = cloned.findIndex(
            (m) => m.role === 'user' && !isContextCheckpointMessage(m) && !isBackendTextToolPayloadUser(m)
          );
          if (targetIdx === -1) targetIdx = cloned.findIndex((m) => m.role === 'user');
          if (targetIdx !== -1) {
            prependTextToUserMessage(cloned[targetIdx], prefixAdditions);
          }
        }
        outboundMessages.push(...cloned);
      }

      return {
        topicKey,
        stagedTape: workingTape,
        pendingStats,
        userAnchors,
        preTurnCommittedLen: 0,
        preTurnAnchorCount: 0,
        isToolLoopContinuation: false,
        outboundBody: this.buildOutboundBody(body, workingTape, outboundMessages),
      };
    }

    const preTurnCommittedLen = workingTape.committedMessages.length;
    const preTurnAnchorCount = workingTape.anchorCheckpoints.length;

    if (isToolLoopContinuation) {
      const outboundMessages = [...structuredClone(workingTape.committedMessages), ...trailingTools];
      return {
        topicKey,
        stagedTape: workingTape,
        pendingStats,
        userAnchors,
        preTurnCommittedLen,
        preTurnAnchorCount,
        isToolLoopContinuation: true,
        outboundBody: this.buildOutboundBody(body, workingTape, outboundMessages),
      };
    }

    const newAnchors = userAnchors.slice(preTurnAnchorCount);
    const sysDiff = computeSystemDiff(workingTape.frozenSystemJoined, currentSysJoined, workingTape.seenSysHashes);
    const trayDelta = extractNovelTrayDelta(latestTrayText, workingTape.seenTrayHashes);
    if (trayDelta) pendingStats.hasTrayDelta = true;

    const trailingContinuationInfo = findTrailingEphemeralContinuationWithIndex(msgs);

    const extraMsgsAfterLastAnchor = [];
    if (preTurnAnchorCount > 0 && userAnchors.length >= preTurnAnchorCount) {
      const lastAnchorCp = workingTape.anchorCheckpoints[preTurnAnchorCount - 1];
      const expectedAsstCount = lastAnchorCp?.lastTurnAsstCount ?? 1;
      const segStart = (userAnchors[preTurnAnchorCount - 1]?.msgIndex ?? -1) + 1;
      const segEnd =
        userAnchors.length > preTurnAnchorCount
          ? userAnchors[preTurnAnchorCount].msgIndex
          : trailingContinuationInfo
          ? trailingContinuationInfo.msgIndex
          : msgs.length;

      let asstSeen = 0;
      let collectingExtra = false;
      for (let k = segStart; k < segEnd; k++) {
        const m = msgs[k];
        if (!m || m.role === 'system' || m.role === 'developer') continue;
        if (isTransientTrayMessage(m) || isTransientOneRingNotice(m)) continue;
        if (!collectingExtra) {
          if (m.role === 'assistant') {
            if (isAbortedOrErrorAssistantMessage(m)) {
              pendingStats.errorBubblesFiltered++;
              continue;
            }
            asstSeen++;
            if (asstSeen > expectedAsstCount) {
              collectingExtra = true;
              extraMsgsAfterLastAnchor.push(m);
            }
          }
        } else {
          if (isPureErrorAssistantMessage(m)) {
            pendingStats.errorBubblesFiltered++;
            continue;
          }
          extraMsgsAfterLastAnchor.push(m);
        }
      }
    }

    let crossModelSyncBlock = '';
    let deltaUserMessages;

    if (newAnchors.length > 0) {
      const lastUserAnchor = userAnchors[userAnchors.length - 1];
      const hasAsstAfterLastUserAnchor =
        Boolean(trailingContinuationInfo) &&
        msgs
          .slice(lastUserAnchor.msgIndex + 1, trailingContinuationInfo.msgIndex)
          .some(
            (m) =>
              m &&
              (m.role === 'assistant' ||
                m.role === 'tool' ||
                isBackendTextToolPayloadUser(m) ||
                isFrontendToolSummaryUser(m))
          );

      const gapEndIdx = hasAsstAfterLastUserAnchor
        ? trailingContinuationInfo.msgIndex
        : lastUserAnchor.msgIndex;
      const gapRaw = msgs.slice(userAnchors[preTurnAnchorCount].msgIndex, gapEndIdx);
      const gapDurable = gapRaw.filter((m) => {
        if (!m || m.role === 'system' || m.role === 'developer') return false;
        if (isTransientTrayMessage(m) || isTransientOneRingNotice(m)) return false;
        if (isPureErrorAssistantMessage(m)) {
          pendingStats.errorBubblesFiltered++;
          return false;
        }
        return true;
      });

      const gapHasForeignTurn =
        extraMsgsAfterLastAnchor.length > 0 ||
        gapDurable.some(
          (m) =>
            m.role === 'assistant' ||
            m.role === 'tool' ||
            isBackendTextToolPayloadUser(m) ||
            isFrontendToolSummaryUser(m)
        );

      if (gapHasForeignTurn) {
        const allToSync = [...extraMsgsAfterLastAnchor, ...gapDurable];
        const syncTranscript = formatTranscriptMessages(allToSync);
        if (syncTranscript) {
          crossModelSyncBlock = '<cross_model_turn_sync>\n' + syncTranscript + '\n</cross_model_turn_sync>';
          pendingStats.isCrossModelSync = true;
          pendingStats.crossModelSyncedMessages = allToSync.length;
        }
        if (hasAsstAfterLastUserAnchor) {
          pendingStats.isFlowlockContinuation = true;
          deltaUserMessages = [trailingContinuationInfo.msg];
        } else {
          deltaUserMessages = [structuredClone(lastUserAnchor.raw)];
          if (trailingContinuationInfo) {
            pendingStats.isFlowlockContinuation = true;
            deltaUserMessages.push(trailingContinuationInfo.msg);
          }
        }
      } else {
        deltaUserMessages = newAnchors.map((a) => structuredClone(a.raw));
        if (trailingContinuationInfo) {
          pendingStats.isFlowlockContinuation = true;
          deltaUserMessages.push(trailingContinuationInfo.msg);
        }
      }
    } else if (trailingContinuationInfo) {
      if (extraMsgsAfterLastAnchor.length > 0) {
        const syncTranscript = formatTranscriptMessages(extraMsgsAfterLastAnchor);
        if (syncTranscript) {
          crossModelSyncBlock = '<cross_model_turn_sync>\n' + syncTranscript + '\n</cross_model_turn_sync>';
          pendingStats.isCrossModelSync = true;
          pendingStats.crossModelSyncedMessages = extraMsgsAfterLastAnchor.length;
        }
      }
      pendingStats.isFlowlockContinuation = true;
      deltaUserMessages = [trailingContinuationInfo.msg];
    } else {
      const fallbackLast = msgs[msgs.length - 1];
      deltaUserMessages = fallbackLast
        ? [structuredClone(fallbackLast)]
        : [{ role: 'user', content: '' }];
    }

    const danglingClosures = buildSyntheticDanglingToolClosures(workingTape.committedMessages);
    if (danglingClosures.length > 0) {
      pendingStats.danglingToolsClosed = danglingClosures.length;
    }

    const prefixAdditions = [sysDiff, trayDelta, crossModelSyncBlock, latestOneRingNotice]
      .filter(Boolean)
      .join('\n\n');
    if (prefixAdditions && deltaUserMessages.length > 0) {
      prependTextToUserMessage(deltaUserMessages[0], prefixAdditions);
    }

    const outboundMessages = [
      ...structuredClone(workingTape.committedMessages),
      ...danglingClosures,
      ...deltaUserMessages,
    ];
    return {
      topicKey,
      stagedTape: workingTape,
      pendingStats,
      userAnchors,
      preTurnCommittedLen,
      preTurnAnchorCount,
      isToolLoopContinuation: false,
      outboundBody: this.buildOutboundBody(body, workingTape, outboundMessages),
    };
  }

  buildOutboundBody(incomingBody, tape, outboundMessages) {
    const out = {
      ...incomingBody,
      model: tape.frozenModel,
      messages: outboundMessages,
    };
    if (tape.frozenControls.temperature !== undefined) out.temperature = tape.frozenControls.temperature;
    else delete out.temperature;
    if (tape.frozenControls.top_p !== undefined) out.top_p = tape.frozenControls.top_p;
    else delete out.top_p;
    if (tape.frozenControls.reasoning_effort !== undefined) out.reasoning_effort = tape.frozenControls.reasoning_effort;
    else delete out.reasoning_effort;
    if (tape.frozenControls.tools !== undefined) out.tools = structuredClone(tape.frozenControls.tools);
    else delete out.tools;
    if (tape.frozenControls.tool_choice !== undefined) out.tool_choice = structuredClone(tape.frozenControls.tool_choice);
    else delete out.tool_choice;
    return out;
  }

  commitCompletedTurn(plan, assistantMsg) {
    const {
      topicKey,
      stagedTape,
      pendingStats,
      userAnchors,
      preTurnCommittedLen = 0,
      preTurnAnchorCount = 0,
      outboundBody,
    } = plan;

    if (pendingStats.isNewTape) this.stats.tapesCreated++;
    if (pendingStats.isCompactionReset) this.stats.compactionResets++;
    if (pendingStats.isRewind) this.stats.rewindsDetected++;
    if (pendingStats.isMidTopicBootstrap) this.stats.midTopicBootstrapped++;
    if (pendingStats.isCrossModelHandoff) this.stats.crossModelHandoffs++;
    if (pendingStats.isCrossModelSync) {
      this.stats.crossModelSyncs++;
      this.stats.crossModelSyncedMessages += pendingStats.crossModelSyncedMessages || 0;
    }
    if (pendingStats.isMidTopicWarn) this.stats.midTopicWarnings++;
    if (pendingStats.hasTrayDelta) this.stats.trayDeltasCompacted++;
    if (pendingStats.isFlowlockContinuation) this.stats.flowlockContinuations++;
    if (pendingStats.isMultimodalToolContinuation) this.stats.multimodalToolContinuations++;
    if (pendingStats.oneRingPrependsFolded > 0) {
      this.stats.oneRingPrependsFolded += pendingStats.oneRingPrependsFolded;
    }
    if (pendingStats.danglingToolsClosed > 0) {
      this.stats.silentToolsClosed += pendingStats.danglingToolsClosed;
    }
    if (pendingStats.errorBubblesFiltered > 0) {
      this.stats.errorBubblesFiltered += pendingStats.errorBubblesFiltered;
    }
    this.stats.turnsCommitted++;

    stagedTape.committedMessages = [...structuredClone(outboundBody.messages), structuredClone(assistantMsg)];
    const postTurnCommittedLen = stagedTape.committedMessages.length;

    if (userAnchors.length > 0) {
      const prevCps = stagedTape.anchorCheckpoints;
      const prevTailAsstCount =
        preTurnAnchorCount > 0 ? prevCps[preTurnAnchorCount - 1]?.lastTurnAsstCount ?? 1 : 0;

      stagedTape.anchorCheckpoints = userAnchors.map((a, idx) => {
        if (pendingStats.isMidTopicBootstrap && idx < userAnchors.length - 1) {
          return {
            fp: a.fp,
            committedEndIndex: 0,
            snapshotAnchorCount: 0,
            lastTurnAsstCount: 0,
          };
        }
        if (idx < preTurnAnchorCount && idx < userAnchors.length - 1) {
          return prevCps[idx];
        }
        if (idx < userAnchors.length - 1) {
          return {
            fp: a.fp,
            committedEndIndex: preTurnCommittedLen,
            snapshotAnchorCount: preTurnAnchorCount,
            lastTurnAsstCount: prevTailAsstCount,
          };
        }
        const continuingSameLastAnchor =
          preTurnAnchorCount === userAnchors.length && preTurnAnchorCount > 0;
        const nextAsstCount = continuingSameLastAnchor
          ? (prevCps[idx]?.lastTurnAsstCount ?? 1) + 1
          : 1;
        return {
          fp: a.fp,
          committedEndIndex: postTurnCommittedLen,
          snapshotAnchorCount: userAnchors.length,
          lastTurnAsstCount: nextAsstCount,
        };
      });
    }

    if (stagedTape.compactionEpochFp) {
      const staleEvicted = this.evictStaleCompactionEpochTapes(
        stagedTape.baseTopicScope,
        stagedTape.compactionEpochFp,
        topicKey
      );
      if (staleEvicted > 0) {
        this.stats.compactionSiblingTapesEvicted += staleEvicted;
      }
    }
    this.touchTape(topicKey, stagedTape);
  }

  recordAbortedOrFailedTurn() {
    this.stats.abortedOrFailedNotCommitted++;
  }
}
function readRequestBodyBounded(req, maxBytes) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    let overLimit = false;
    let settled = false;

    req.on('data', (chunk) => {
      total += chunk.length;
      if (total > maxBytes) {
        overLimit = true;
        chunks.length = 0;
        if (total > maxBytes + 16 * 1024 * 1024 && !settled) {
          settled = true;
          const err = new Error(`Request body exceeded max limit (${maxBytes} bytes)`);
          err.statusCode = 413;
          reject(err);
          req.destroy();
        }
        return;
      }
      chunks.push(chunk);
    });

    req.on('end', () => {
      if (settled) return;
      settled = true;
      if (overLimit) {
        const err = new Error(`Request body exceeded max limit (${maxBytes} bytes)`);
        err.statusCode = 413;
        reject(err);
        return;
      }
      resolve(Buffer.concat(chunks));
    });

    req.on('error', (err) => {
      if (settled) return;
      settled = true;
      reject(err);
    });
  });
}

function buildPassthroughHeaders(reqHeaders) {
  const headers = {};
  for (const [k, v] of Object.entries(reqHeaders || {})) {
    if (v === undefined) continue;
    const lk = k.toLowerCase();
    if (
      lk === 'host' ||
      lk === 'connection' ||
      lk === 'content-length' ||
      lk === 'transfer-encoding' ||
      lk === 'keep-alive'
    ) {
      continue;
    }
    headers[k] = Array.isArray(v) ? v.join(', ') : v;
  }
  return headers;
}

export function startAgyChainGuardServer(options = {}) {
  const guard = new AgyChainGuard(options);
  const host = options.host || '127.0.0.1';
  const port = options.port ?? 0;

  const server = http.createServer(async (req, res) => {
    const urlPath = (req.url || '/').split('?')[0];

    if (req.method === 'GET' && (urlPath === '/__guard/stats' || urlPath === '/__guard/health')) {
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(
        JSON.stringify(
          {
            ok: true,
            version: '1.2.7',
            upstreamUrl: guard.upstreamUrl,
            midTopicPolicy: guard.midTopicPolicy,
            keepAliveRangeMs: [guard.keepAliveMinMs, guard.keepAliveMaxMs],
            preDoneDrainMs: guard.preDoneDrainMs,
            activeTapes: guard.tapes.size,
            maxTapes: guard.maxTapes,
            stats: guard.stats,
          },
          null,
          2
        )
      );
      return;
    }

    const abortController = new AbortController();
    let clientClosedEarly = false;
    let downstreamCompleted = false;
    res.on('close', () => {
      if (!res.writableEnded && !downstreamCompleted) {
        clientClosedEarly = true;
        abortController.abort();
      }
    });

    if (req.method === 'POST' && urlPath === '/v1/chat/completions') {
      let rawBuf;
      try {
        rawBuf = await readRequestBodyBounded(req, guard.maxBodyBytes);
      } catch (err) {
        const code = err.statusCode || 400;
        res.writeHead(code, {
          'Content-Type': 'application/json; charset=utf-8',
          ...(code === 413 ? { Connection: 'close' } : {}),
        });
        res.end(JSON.stringify({ error: { message: String(err?.message || err) } }));
        return;
      }

      let body;
      try {
        body = JSON.parse(rawBuf.toString('utf8'));
      } catch (err) {
        res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: { message: `Invalid JSON body: ${err.message}` } }));
        return;
      }

      const auth = req.headers.authorization || '';
      const plan = guard.normalizeOutboundRequest(body, auth);

      let sseHeadersCommitted = false;
      let downstreamDataFramesCount = 0;
      let keepAliveTimer = null;
      let keepAliveStopped = false;
      const streamModelName = String(body.model || plan.outboundBody?.model || 'gemini');

      const safeResWrite = (chunkStr) => {
        if (!res.writableEnded && !res.destroyed) {
          try {
            res.write(chunkStr);
          } catch {
            // Downstream Go/SSE client may close socket right after [DONE]
          }
        }
      };

      const commitSseHeaders = (statusCode = 200) => {
        if (!sseHeadersCommitted && !res.headersSent && !res.writableEnded && !res.destroyed) {
          sseHeadersCommitted = true;
          res.writeHead(statusCode, {
            'Content-Type': 'text/event-stream; charset=utf-8',
            'Cache-Control': 'no-cache, no-transform',
            Connection: 'keep-alive',
            'X-Accel-Buffering': 'no',
          });
        }
      };

      const stopKeepAlive = () => {
        keepAliveStopped = true;
        if (keepAliveTimer) {
          clearTimeout(keepAliveTimer);
          keepAliveTimer = null;
        }
      };

      const sampleKeepAliveDelayMs = () => {
        if (guard.keepAliveMaxMs <= guard.keepAliveMinMs) return guard.keepAliveMinMs;
        return crypto.randomInt(guard.keepAliveMinMs, guard.keepAliveMaxMs + 1);
      };

      const resetKeepAlive = () => {
        if (!body.stream || keepAliveStopped || guard.keepAliveMinMs <= 0 || clientClosedEarly) return;
        if (keepAliveTimer) clearTimeout(keepAliveTimer);
        keepAliveTimer = setTimeout(() => {
          keepAliveTimer = null;
          if (keepAliveStopped || clientClosedEarly || res.writableEnded || res.destroyed) return;
          commitSseHeaders(200);
          // New-API OaiStreamHandler holds a 1-chunk lookbehind buffer (lastStreamData).
          // When zero data frames have been sent downstream yet, emit 2 variable-length frames
          // so Frame #1 immediately flushes out of lastStreamData onto the Tunnel socket!
          const framesToEmit = downstreamDataFramesCount === 0 ? 2 : 1;
          guard.stats.keepAlivePulsesSent++;
          for (let i = 0; i < framesToEmit; i++) {
            safeResWrite(buildVariableKeepAliveSseFrame(streamModelName));
            downstreamDataFramesCount++;
            guard.stats.keepAliveFramesSent++;
          }
          resetKeepAlive();
        }, sampleKeepAliveDelayMs());
        keepAliveTimer.unref?.();
      };

      res.on('close', stopKeepAlive);

      try {
        const upHeaders = buildPassthroughHeaders(req.headers);
        delete upHeaders['content-type'];
        delete upHeaders['Content-Type'];
        upHeaders['content-type'] = 'application/json';

        if (body.stream) {
          resetKeepAlive();
        }

        const upResp = await fetch(`${guard.upstreamUrl}${req.url}`, {
          method: 'POST',
          headers: upHeaders,
          body: JSON.stringify(plan.outboundBody),
          signal: abortController.signal,
        });

        if (!body.stream) {
          stopKeepAlive();
          const respText = await upResp.text();
          let parsedJson = null;
          try {
            parsedJson = JSON.parse(respText);
          } catch {
            // non-JSON upstream error body
          }
          const msg = parsedJson?.choices?.[0]?.message;
          const msgTextVal = extractTextFromContent(msg?.content);
          const nonStreamFinish = parsedJson?.choices?.[0]?.finish_reason;
          const isValidCompletion =
            upResp.ok &&
            !parsedJson?.error &&
            !isRejectedFinishReason(nonStreamFinish) &&
            msg &&
            !isErrorLikeText(msgTextVal) &&
            !isErrorLikeText(parsedJson?.id || '');

          if (isValidCompletion) {
            // Commit EXACT unmodified upstream message for Stravia signature integrity
            guard.commitCompletedTurn(plan, msg);
            if (typeof msg.content === 'string') {
              const shielded = shieldFlowlockCommentCollision(msg.content);
              if (shielded !== msg.content) {
                guard.stats.flowlockCommentsShielded++;
                parsedJson.choices[0].message.content = shielded;
                res.writeHead(upResp.status, {
                  'Content-Type': upResp.headers.get('content-type') || 'application/json; charset=utf-8',
                });
                res.end(JSON.stringify(parsedJson));
                return;
              }
            }
          } else {
            guard.recordAbortedOrFailedTurn();
          }

          res.writeHead(upResp.status, {
            'Content-Type': upResp.headers.get('content-type') || 'application/json; charset=utf-8',
          });
          res.end(respText);
          return;
        }

        const upContentType = (upResp.headers.get('content-type') || '').toLowerCase();
        if (!upResp.ok || !upContentType.includes('text/event-stream')) {
          stopKeepAlive();
          const errText = await upResp.text();
          guard.recordAbortedOrFailedTurn();
          if (!sseHeadersCommitted && !res.headersSent) {
            res.writeHead(upResp.status, {
              'Content-Type': upResp.headers.get('content-type') || 'application/json; charset=utf-8',
            });
            res.end(errText);
          } else {
            const errPayload = {
              error: {
                message: errText ? errText.slice(0, 1000) : `Upstream HTTP ${upResp.status}`,
                type: 'upstream_error',
                code: upResp.status,
              },
            };
            safeResWrite(`data: ${JSON.stringify(errPayload)}\n\ndata: [DONE]\n\n`);
            downstreamCompleted = true;
            if (!res.writableEnded && !res.destroyed) res.end();
          }
          return;
        }

        commitSseHeaders(upResp.status);

        let reasoningAcc = '';
        let contentAcc = '';
        const toolCallMap = new Map();
        let sseBuf = '';
        let sawFinishReason = false;
        let sawDone = false;
        let sawSseError = false;
        let streamReadError = false;

        const processAndForwardSseLine = async (rawLine) => {
          const trimmed = rawLine.trim();
          if (!trimmed) {
            safeResWrite('\n');
            return;
          }
          if (trimmed.startsWith('event:')) {
            const evType = trimmed.slice(6).trim().toLowerCase();
            if (evType === 'error') sawSseError = true;
            safeResWrite(`${rawLine}\n`);
            return;
          }
          if (!trimmed.startsWith('data:')) {
            safeResWrite(`${rawLine}\n`);
            return;
          }
          const payload = trimmed.slice(5).trim();
          if (!payload) {
            safeResWrite(`${rawLine}\n`);
            return;
          }
          if (payload === '[DONE]') {
            stopKeepAlive();
            sawDone = true;
            // Allow Go New-API's async dataHandler goroutine to drain dataChan & flush large
            // tool_calls chunks before scanner hits [DONE] and closes stopChan!
            if (guard.preDoneDrainMs > 0 && !clientClosedEarly) {
              await sleepMs(guard.preDoneDrainMs);
            }
            downstreamCompleted = true;
            safeResWrite(`${rawLine}\n`);
            return;
          }

          downstreamDataFramesCount++;
          let outLine = rawLine;
          try {
            const parsed = JSON.parse(payload);
            if (parsed?.error || isErrorLikeText(parsed?.id || '')) {
              sawSseError = true;
              safeResWrite(`${rawLine}\n`);
              return;
            }
            const choice = parsed?.choices?.[0];
            if (choice) {
              if (choice.finish_reason) {
                if (isRejectedFinishReason(choice.finish_reason)) {
                  sawSseError = true;
                } else {
                  sawFinishReason = true;
                }
              }
              const delta = choice.delta;
              if (delta) {
                if (typeof delta.reasoning_content === 'string') reasoningAcc += delta.reasoning_content;
                else if (typeof delta.reasoning === 'string') reasoningAcc += delta.reasoning;
                if (typeof delta.content === 'string') {
                  const prevRawAcc = contentAcc;
                  // 1. Accumulate RAW unmodified content for Stravia tape signature verification
                  contentAcc += delta.content;

                  // 2. Seam-safe shield for downstream VChat Flowlock parser against <!--sh:...-->
                  if (delta.content.length > 0) {
                    const { clientDelta, shieldedCount } = shieldFlowlockStreamDelta(prevRawAcc, delta.content);
                    if (clientDelta !== delta.content) {
                      guard.stats.flowlockCommentsShielded += Math.max(1, shieldedCount);
                      parsed.choices[0].delta.content = clientDelta;
                      outLine = `data: ${JSON.stringify(parsed)}`;
                    }
                  }
                }
                if (Array.isArray(delta.tool_calls)) {
                  for (const tc of delta.tool_calls) {
                    const idx = tc.index ?? 0;
                    const cur = toolCallMap.get(idx) || {
                      id: '',
                      type: 'function',
                      function: { name: '', arguments: '' },
                    };
                    if (tc.id) cur.id = tc.id;
                    if (tc.type) cur.type = tc.type;
                    if (tc.function?.name) cur.function.name += tc.function.name;
                    if (tc.function?.arguments) cur.function.arguments += tc.function.arguments;
                    if (tc.extra_content) {
                      cur.extra_content = mergeExtraContent(cur.extra_content, tc.extra_content);
                    }
                    toolCallMap.set(idx, cur);
                  }
                }
              }
            }
          } catch {
            // ignore non-JSON keepalive/comment payload
          }

          safeResWrite(`${outLine}\n`);
        };

        try {
          const reader = upResp.body.getReader();
          const decoder = new TextDecoder();
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            resetKeepAlive();
            sseBuf += decoder.decode(value, { stream: true });
            const lines = sseBuf.split('\n');
            sseBuf = lines.pop() || '';
            for (const line of lines) {
              await processAndForwardSseLine(line);
            }
          }
          sseBuf += decoder.decode();
          if (sseBuf.length > 0) {
            const remLines = sseBuf.split('\n');
            for (const line of remLines) {
              await processAndForwardSseLine(line);
            }
          }
        } catch {
          if (!sawDone) {
            streamReadError = true;
          }
        } finally {
          stopKeepAlive();
        }

        if (sawDone && guard.preDoneDrainMs > 0 && !clientClosedEarly) {
          await sleepMs(Math.min(25, guard.preDoneDrainMs));
        }
        downstreamCompleted = true;
        if (!res.writableEnded && !res.destroyed) {
          res.end();
        }

        const hasAnyAssistantOutput =
          contentAcc.length > 0 || reasoningAcc.length > 0 || toolCallMap.size > 0;
        const canCommit =
          upResp.ok &&
          !clientClosedEarly &&
          !streamReadError &&
          !sawSseError &&
          !isErrorLikeText(contentAcc) &&
          (sawFinishReason || (sawDone && hasAnyAssistantOutput));

        if (canCommit) {
          const sortedToolCalls = [...toolCallMap.entries()]
            .sort((a, b) => a[0] - b[0])
            .map(([, v]) => v);
          const assembledAssistant = {
            role: 'assistant',
            content: contentAcc,
            ...(reasoningAcc ? { reasoning_content: reasoningAcc } : {}),
            ...(sortedToolCalls.length > 0 ? { tool_calls: sortedToolCalls } : {}),
          };
          guard.commitCompletedTurn(plan, assembledAssistant);
        } else {
          if (clientClosedEarly) guard.stats.rejectReasons.clientClosedBeforeDone++;
          else if (streamReadError) guard.stats.rejectReasons.streamReadError++;
          else if (sawSseError || isErrorLikeText(contentAcc)) guard.stats.rejectReasons.sseError++;
          else guard.stats.rejectReasons.incompleteNoFinish++;
          guard.recordAbortedOrFailedTurn();
        }
      } catch (err) {
        stopKeepAlive();
        guard.recordAbortedOrFailedTurn();
        if (!res.headersSent) {
          const code = clientClosedEarly ? 499 : 502;
          res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: { message: String(err?.message || err) } }));
        } else if (!res.writableEnded) {
          res.end();
        }
      }
      return;
    }

    guard.stats.proxiedNonChatRequests++;
    try {
      const hasBody = req.method !== 'GET' && req.method !== 'HEAD';
      const bodyBuf = hasBody ? await readRequestBodyBounded(req, guard.maxBodyBytes) : undefined;
      const upResp = await fetch(`${guard.upstreamUrl}${req.url}`, {
        method: req.method,
        headers: buildPassthroughHeaders(req.headers),
        body: hasBody && bodyBuf && bodyBuf.length > 0 ? bodyBuf : undefined,
        signal: abortController.signal,
      });

      const respHeaders = {};
      upResp.headers.forEach((v, k) => {
        const lk = k.toLowerCase();
        if (lk === 'transfer-encoding' || lk === 'content-encoding' || lk === 'content-length') return;
        respHeaders[k] = v;
      });
      const respBuf = Buffer.from(await upResp.arrayBuffer());
      respHeaders['content-length'] = String(respBuf.length);
      res.writeHead(upResp.status, respHeaders);
      res.end(respBuf);
    } catch (err) {
      const code = err.statusCode || (clientClosedEarly ? 499 : 502);
      if (!res.headersSent) {
        res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: { message: String(err?.message || err) } }));
      } else if (!res.writableEnded) {
        res.end();
      }
    }
  });

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => {
      const addr = server.address();
      resolve({ guard, server, host, port: addr.port, url: `http://${host}:${addr.port}` });
    });
  });
}

function parseCliArgs(argv) {
  const opts = {
    host: process.env.AGY_GUARD_HOST || '127.0.0.1',
    port: Number(process.env.AGY_GUARD_PORT || 23472),
    upstreamUrl: process.env.AGY_GUARD_UPSTREAM || 'http://127.0.0.1:23471',
    midTopicPolicy: process.env.AGY_GUARD_MID_TOPIC_POLICY || 'bootstrap_fresh_context',
    maxTapes: Number(process.env.AGY_GUARD_MAX_TAPES || DEFAULT_MAX_TAPES),
    maxBodyMb: Number(process.env.AGY_GUARD_MAX_BODY_MB || 64),
    keepAliveMinMs: Number(process.env.AGY_GUARD_KEEPALIVE_MIN_MS ?? DEFAULT_KEEPALIVE_MIN_MS),
    keepAliveMaxMs: Number(process.env.AGY_GUARD_KEEPALIVE_MAX_MS ?? DEFAULT_KEEPALIVE_MAX_MS),
    preDoneDrainMs: Number(process.env.AGY_GUARD_PRE_DONE_DRAIN_MS ?? DEFAULT_PRE_DONE_DRAIN_MS),
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--listen' && argv[i + 1]) {
      const val = argv[++i];
      const lastColon = val.lastIndexOf(':');
      if (lastColon !== -1) {
        opts.host = val.slice(0, lastColon);
        opts.port = Number(val.slice(lastColon + 1));
      } else {
        opts.port = Number(val);
      }
    } else if (arg === '--upstream' && argv[i + 1]) {
      opts.upstreamUrl = argv[++i];
    } else if (arg === '--mid-topic-policy' && argv[i + 1]) {
      opts.midTopicPolicy = argv[++i];
    } else if (arg === '--max-tapes' && argv[i + 1]) {
      opts.maxTapes = Number(argv[++i]);
    } else if (arg === '--max-body-mb' && argv[i + 1]) {
      opts.maxBodyMb = Number(argv[++i]);
    } else if (arg === '--keepalive-min-ms' && argv[i + 1]) {
      opts.keepAliveMinMs = Number(argv[++i]);
    } else if (arg === '--keepalive-max-ms' && argv[i + 1]) {
      opts.keepAliveMaxMs = Number(argv[++i]);
    } else if (arg === '--pre-done-drain-ms' && argv[i + 1]) {
      opts.preDoneDrainMs = Number(argv[++i]);
    }
  }

  return {
    host: opts.host,
    port: opts.port,
    upstreamUrl: opts.upstreamUrl,
    midTopicPolicy: opts.midTopicPolicy,
    maxTapes: opts.maxTapes,
    maxBodyBytes: opts.maxBodyMb * 1024 * 1024,
    keepAliveMinMs: opts.keepAliveMinMs,
    keepAliveMaxMs: opts.keepAliveMaxMs,
    preDoneDrainMs: opts.preDoneDrainMs,
  };
}

const isMainModule =
  Boolean(process.argv[1]) && import.meta.url === pathToFileURL(process.argv[1]).href;

if (isMainModule) {
  const cliOpts = parseCliArgs(process.argv.slice(2));
  startAgyChainGuardServer(cliOpts)
    .then(({ url, guard }) => {
      console.log(
        `[agy-chain-guard v1.2.7] listening on ${url} -> upstream ${guard.upstreamUrl} (midTopicPolicy=${guard.midTopicPolicy}, maxTapes=${guard.maxTapes}, keepAlive=${guard.keepAliveMinMs}-${guard.keepAliveMaxMs}ms, drain=${guard.preDoneDrainMs}ms)`
      );
      const shutdown = (sig) => {
        console.log(`[agy-chain-guard] received ${sig}, shutting down cleanly...`);
        process.exit(0);
      };
      process.on('SIGINT', () => shutdown('SIGINT'));
      process.on('SIGTERM', () => shutdown('SIGTERM'));
    })
    .catch((err) => {
      console.error('[agy-chain-guard] fatal startup error:', err);
      process.exit(1);
    });
}
