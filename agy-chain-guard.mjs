import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import https from 'node:https';
import os from 'node:os';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import zlib from 'node:zlib';

// ============================================================================
// agy-chain-guard.mjs (v1.3.10 Unified Production Hardened Sidecar)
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
// - Dual-view VCP text-tool ESCAPE healer (v1.3.2): heals unclosed 「始ESCAPE」
//   before <<<[END_TOOL_REQUEST]>>> on downstream client/VCP streams while
//   preserving 100% unmodified raw strings on upstream tape for Stravia signatures;
//   strictly idempotent on valid outputs, fenced code blocks, and <think> regions.
// - Supports mid-topic FC toggle (tools / tool_choice schema changes) via clean
//   <prior_context_handoff> re-rooting so Stravia controls_digest never 400/503s.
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
// - Stravia v0.7.10 SoftLineageIndex hot-tail compaction continuity (v1.3.10):
//   grafts 15k-30k tokens of verified recent tape turns behind <context_checkpoint>
//   with 5 fail-closed physical anti-ban guards (Stravia process epoch probe,
//   12h TTL cap, 380KB window cap, bare reasoning_content stripping, and
//   thought_signature + <!--sh:...--> / strong-tail validation).
// - Bounded memory: LRU tape eviction + idle TTL + maxBodyBytes guard.
// ============================================================================

const GUARD_VERSION = '1.4.0';
const DEFAULT_MAX_TAPES = 128;
const DEFAULT_TAPE_TTL_MS = 24 * 60 * 60 * 1000; // 24 hours
const DEFAULT_MAX_BODY_BYTES = 64 * 1024 * 1024; // 64 MB
const DEFAULT_HOT_TAIL_MIN_TOKENS = 15 * 1000; // 15k tokens lower target for retained hot tail
const DEFAULT_HOT_TAIL_TARGET_TOKENS = 20 * 1000; // 20k tokens nominal target (inside 10k-40k band)
const DEFAULT_HOT_TAIL_MAX_TOKENS = 30 * 1000; // 30k tokens upper target for retained hot tail
const DEFAULT_SOFT_LINEAGE_MAX_PAYLOAD_BYTES = 380 * 1024; // 380 KB projected text ceiling (< 512 KB Stravia TailWindow)
const DEFAULT_SOFT_LINEAGE_MAX_WIRE_BYTES = 48 * 1024 * 1024; // 48 MB raw HTTP wire ceiling (< 64 MB Stravia body limit)
const DEFAULT_SOFT_LINEAGE_MAX_AGE_MS = 12 * 60 * 60 * 1000; // 12h ceiling (< 24h Stravia SoftLineage TTL)
const STRAVIA_MIN_MATCH_BYTES = 256;
const STRAVIA_MIN_ANSWER_BYTES = 64;
const STRAVIA_SH_MARKER_REGEX = /<!--sh:([a-z0-9_-]{16,128})-->/gi;
const STRAVIA_SP_MARKER_REGEX = /<!--sp:([a-z0-9_-]{8,128})-->/gi;
const STRAVIA_ANY_VAULT_MARKER_REGEX = /<!--(?:sh|sp):([a-z0-9_-]{8,128})-->/gi;
const DEFAULT_KEEPALIVE_MIN_MS = 38 * 1000; // 38s post-header lower bound (anti-metronome jitter)
const DEFAULT_KEEPALIVE_MAX_MS = 52 * 1000; // 52s post-header upper bound (<60s NAT & inside 100s CF Edge)
const DEFAULT_PRE_HEADER_KEEPALIVE_MIN_MS = 70 * 1000; // 70s pre-header delay (preserves <70s HTTP 5xx retry window while beating 100s CF 524)
const DEFAULT_PRE_HEADER_KEEPALIVE_MAX_MS = 82 * 1000; // 82s pre-header upper bound (18s safety margin before 100s CF Orange Cloud cutoff)
const DEFAULT_UPSTREAM_HEADERS_TIMEOUT_MS = 15 * 60 * 1000; // 15m (900s) upstream response headers timeout (defeats Node 22 undici 300s cliff)
const DEFAULT_UPSTREAM_BODY_TIMEOUT_MS = 15 * 60 * 1000; // 15m (900s) upstream inter-chunk idle timeout
const DEFAULT_PRE_DONE_DRAIN_MS = 60; // 60ms drain before [DONE] for Go New-API dataChan flush
const DISTANT_WAKEUP_TURN_GAP = 12; // Emit ultra-light Tag recall pointer only after >=12 turns gap
const DEFAULT_GLOBAL_SIG_CACHE_MAX = 4096; // Cross-tape fallback signature vault cap
const DEFAULT_SNAPSHOT_DEBOUNCE_MS = 150; // Debounced atomic state snapshot flush

const LEGACY_HISTORICAL_TOOL_CALL_LINE_REGEX =
  /(?:^|\r?\n)[ \t]*\[Historical Tool Call\b[^\r\n]*\][ \t]*/gi;
const ARCHIVED_TOOL_LOG_OPEN_TAG = '<archived_tool_execution_log>';
const ARCHIVED_TOOL_LOG_CLOSE_TAG = '</archived_tool_execution_log>';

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
  /This request was blocked by Gemini's filters\.[\s\S]*?generative-ai\/use-policy\)?\.?/gi;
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
    .replace(/<system-reminder>[\s\S]*?<\/system-reminder>/gi, '')
    .replace(/\[系统通知[:：]?\][\s\S]*?\[系统通知结束\]/g, '')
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
  const normalizedText = stripEphemeralUserDecorations(rawText).replace(/\[附加文件:\s*([^\]]+\.(?:png|jpe?g|gif|webp|bmp|svg|avif|ico|heic))\]/gi, "[附加图片: $1]");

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

const VCP_TOOL_OPEN_RE = /<{2,4}\[TOOL_REQUEST\]>{2,4}/i;
const VCP_TOOL_CLOSE_RE = /<{2,4}\[END_TOOL_REQUEST\]>{2,4}/i;
const VCP_ESC_OPEN_RE = /[「{]始ESCAPE[」}]/i;
const VCP_ESC_CLOSE_RE = /[「{]末ESCAPE[」}]/i;
const VCP_THINK_TAG_RE = /<(\/?)(?:think|thought)>/i;

const VCP_PARTIAL_OUTSIDE_TAIL_RE =
  /(?:<{1,4}|<{2,4}\[(?:T(?:O(?:O(?:L(?:_(?:R(?:E(?:Q(?:U(?:E(?:S(?:T(?:\]>{0,4})?)?)?)?)?)?)?)?)?)?)?)?)?|<(?:\/?(?:t(?:h(?:i(?:n(?:k)?)?|o(?:u(?:g(?:h(?:t)?)?)?)?)?)?)?)?)$/i;
const VCP_PARTIAL_INBLOCK_TAIL_RE =
  /(?:<{1,4}|<{2,4}\[(?:E(?:N(?:D(?:_(?:T(?:O(?:O(?:L(?:_(?:R(?:E(?:Q(?:U(?:E(?:S(?:T(?:\]>{0,4})?)?)?)?)?)?)?)?)?)?)?)?)?)?)?)?)?|[「{](?:始(?:E(?:S(?:C(?:A(?:P(?:E)?)?)?)?)?)?)?)$/i;
const VCP_PARTIAL_INESCAPE_TAIL_RE =
  /(?:<{1,4}|<{2,4}\[(?:E(?:N(?:D(?:_(?:T(?:O(?:O(?:L(?:_(?:R(?:E(?:Q(?:U(?:E(?:S(?:T(?:\]>{0,4})?)?)?)?)?)?)?)?)?)?)?)?)?)?)?)?)?|[「{](?:末(?:E(?:S(?:C(?:A(?:P(?:E)?)?)?)?)?)?)?)$/i;

const VCP_TRAILING_PLAIN_FIELDS_AFTER_BARE_END_RE =
  /([「{])末([」}])((?:[ \t\r\n]*[,，]?[ \t\r\n]+[a-zA-Z_]\w*[ \t]*:[ \t]*[「{]始[」}][^「」{}]{0,240}[「{]末[」}])+[ \t\r\n,，]*)$/;
const VCP_TRAILING_BARE_END_RE = /([「{])末([」}])([ \t\r\n,，]*)$/;

function parseMarkdownFenceOpenLine(line) {
  const m = /^[ \t]{0,3}(`{3,}|~{3,})([^\r\n]*)\r?(?:\n|$)/.exec(line);
  if (!m) return null;
  const fenceRun = m[1];
  const info = m[2] || '';
  if (fenceRun[0] === '`' && info.includes('`')) return null;
  return { char: fenceRun[0], len: fenceRun.length };
}

function isMarkdownFenceCloseLine(line, fence) {
  if (!fence) return false;
  const m = /^[ \t]{0,3}(`{3,}|~{3,})[ \t]*\r?(?:\n|$)/.exec(line);
  if (!m) return false;
  return m[1][0] === fence.char && m[1].length >= fence.len;
}

function computePartialSuffixHoldback(str, partialTailRegex, maxLookback = 32) {
  if (!str) return 0;
  const start = Math.max(0, str.length - maxLookback);
  for (let i = start; i < str.length; i++) {
    if (partialTailRegex.test(str.slice(i))) {
      return str.length - i;
    }
  }
  return 0;
}

function isGreedyAngleBoundaryAtEnd(buf, match, isFinal) {
  if (isFinal || !match) return false;
  if (match.index + match[0].length !== buf.length) return false;
  const trailingGt = />+$/.exec(match[0]);
  return Boolean(trailingGt && trailingGt[0].length < 4);
}

function healUnclosedEscapeSegment(beforeEnd) {
  const withPlainTail = VCP_TRAILING_PLAIN_FIELDS_AFTER_BARE_END_RE.exec(beforeEnd);
  if (withPlainTail) {
    return beforeEnd.slice(0, withPlainTail.index) + '「末ESCAPE」' + withPlainTail[3];
  }
  const withBareEnd = VCP_TRAILING_BARE_END_RE.exec(beforeEnd);
  if (withBareEnd) {
    return beforeEnd.slice(0, withBareEnd.index) + '「末ESCAPE」' + withBareEnd[3];
  }
  return `${beforeEnd}「末ESCAPE」\n`;
}

function analyzeInlineBackticksInLine(line) {
  const ranges = [];
  let unclosedStart = -1;
  let i = 0;
  while (i < line.length) {
    if (line[i] !== '`') {
      i++;
      continue;
    }
    let run = 1;
    while (i + run < line.length && line[i + run] === '`') run++;
    let search = i + run;
    let foundClose = -1;
    while (search < line.length) {
      const nextIdx = line.indexOf('`', search);
      if (nextIdx === -1) break;
      let cRun = 1;
      while (nextIdx + cRun < line.length && line[nextIdx + cRun] === '`') cRun++;
      if (cRun === run) {
        foundClose = nextIdx + cRun;
        break;
      }
      search = nextIdx + cRun;
    }
    if (foundClose !== -1) {
      ranges.push({ start: i, end: foundClose });
      i = foundClose;
    } else {
      if (unclosedStart === -1) unclosedStart = i;
      i += run;
    }
  }
  return { ranges, unclosedStart };
}

function findInlineBacktickRangesInLine(line) {
  return analyzeInlineBackticksInLine(line).ranges;
}

export class VcpTextToolStreamHealer {
  constructor() {
    this.mode = 'OUTSIDE'; // 'OUTSIDE' | 'IN_BLOCK' | 'IN_ESCAPE'
    this.inFence = null;
    this.thinkDepth = 0;
    this.atLineStart = true;
    this.buf = '';
  }

  hasPending() {
    return this.buf.length > 0;
  }

  feed(deltaText) {
    if (typeof deltaText !== 'string' || deltaText.length === 0) {
      return { text: deltaText || '', healedCount: 0 };
    }
    this.buf += deltaText;
    return this._drain(false);
  }

  flush() {
    if (this.buf.length === 0) {
      return { text: '', healedCount: 0 };
    }
    return this._drain(true);
  }

  _emitChunk(outArr, str) {
    if (!str) return;
    outArr.push(str);
    this.atLineStart = str.endsWith('\n');
  }

  _scanPlainOutsideSegment(seg, isCompleteLine, isFinal, outArr) {
    const { ranges: inlineRanges, unclosedStart } = analyzeInlineBackticksInLine(seg);
    const hasPendingBacktick =
      !isCompleteLine && !isFinal && unclosedStart !== -1 && seg.length - unclosedStart <= 256;
    const effectiveLimit = hasPendingBacktick ? unclosedStart : seg.length;
    const activeSeg = seg.slice(0, effectiveLimit);
    const heldBacktickSuffix = seg.slice(effectiveLimit);
    const inInline = (idx) => inlineRanges.some((r) => idx >= r.start && idx < r.end);

    let cursor = 0;
    while (cursor < activeSeg.length) {
      const slice = activeSeg.slice(cursor);
      const thinkMatch = VCP_THINK_TAG_RE.exec(slice);
      const toolMatch = this.thinkDepth === 0 ? VCP_TOOL_OPEN_RE.exec(slice) : null;

      let chosen = null;
      let chosenKind = '';
      if (thinkMatch && !inInline(cursor + thinkMatch.index)) {
        chosen = thinkMatch;
        chosenKind = 'think';
      }
      if (
        toolMatch &&
        !inInline(cursor + toolMatch.index) &&
        (!chosen || toolMatch.index < chosen.index)
      ) {
        chosen = toolMatch;
        chosenKind = 'tool';
      }

      if (!chosen) {
        if (isCompleteLine || isFinal || hasPendingBacktick) {
          this._emitChunk(outArr, slice);
          return heldBacktickSuffix;
        }
        const hold = computePartialSuffixHoldback(slice, VCP_PARTIAL_OUTSIDE_TAIL_RE, 32);
        const safeLen = slice.length - hold;
        if (safeLen > 0) {
          this._emitChunk(outArr, slice.slice(0, safeLen));
        }
        return slice.slice(safeLen);
      }

      if (chosenKind === 'tool') {
        const absEnd = cursor + chosen.index + chosen[0].length;
        if (!isCompleteLine && !isFinal && !hasPendingBacktick && absEnd === activeSeg.length) {
          const trailingGt = />+$/.exec(chosen[0]);
          if (trailingGt && trailingGt[0].length < 4) {
            const prefixLen = cursor + chosen.index;
            if (prefixLen > 0) this._emitChunk(outArr, activeSeg.slice(0, prefixLen));
            return activeSeg.slice(prefixLen) + heldBacktickSuffix;
          }
        }
        this._emitChunk(outArr, slice.slice(0, chosen.index + chosen[0].length));
        this.mode = 'IN_BLOCK';
        return activeSeg.slice(absEnd) + heldBacktickSuffix;
      }

      const isClose = chosen[1] === '/';
      this.thinkDepth = isClose ? Math.max(0, this.thinkDepth - 1) : this.thinkDepth + 1;
      const stepEnd = chosen.index + chosen[0].length;
      this._emitChunk(outArr, slice.slice(0, stepEnd));
      cursor += stepEnd;
    }
    return heldBacktickSuffix;
  }

  _drain(isFinal) {
    const outArr = [];
    let healedCount = 0;

    while (this.buf.length > 0) {
      if (this.mode === 'OUTSIDE') {
        const nlIdx = this.buf.indexOf('\n');

        if (this.inFence) {
          if (nlIdx !== -1) {
            const line = this.buf.slice(0, nlIdx + 1);
            this.buf = this.buf.slice(nlIdx + 1);
            if (this.atLineStart && isMarkdownFenceCloseLine(line, this.inFence)) {
              this.inFence = null;
            }
            this._emitChunk(outArr, line);
            continue;
          }
          if (isFinal) {
            if (this.atLineStart && isMarkdownFenceCloseLine(this.buf, this.inFence)) {
              this.inFence = null;
            }
            this._emitChunk(outArr, this.buf);
            this.buf = '';
            break;
          }
          if (this.atLineStart) {
            const fc = this.inFence.char === '`' ? '`' : '~';
            const maybeCloseRe = new RegExp(`^[ \\t]{0,3}(?:${fc}*|${fc}+[ \\t]*\\r?)$`);
            if (maybeCloseRe.test(this.buf) && this.buf.length <= 64) {
              break;
            }
          }
          this._emitChunk(outArr, this.buf);
          this.buf = '';
          break;
        }

        if (nlIdx !== -1) {
          const line = this.buf.slice(0, nlIdx + 1);
          const restAfterLine = this.buf.slice(nlIdx + 1);
          if (this.atLineStart && this.thinkDepth === 0) {
            const openedFence = parseMarkdownFenceOpenLine(line);
            if (openedFence) {
              this.inFence = openedFence;
              this._emitChunk(outArr, line);
              this.buf = restAfterLine;
              continue;
            }
          }
          const leftoverInLine = this._scanPlainOutsideSegment(line, true, isFinal, outArr);
          this.buf = leftoverInLine + restAfterLine;
          continue;
        }

        if (!isFinal && this.atLineStart && this.thinkDepth === 0) {
          if (
            /^[ \t]{0,3}(?:`{1,2}|~{1,2}|`{3,}[^`\r\n]*|~{3,}[^\r\n]*)$/.test(this.buf) &&
            this.buf.length <= 80
          ) {
            break;
          }
        }
        const prevLen = this.buf.length;
        const rem = this._scanPlainOutsideSegment(this.buf, false, isFinal, outArr);
        this.buf = rem;
        if (this.mode === 'OUTSIDE' && (this.buf.length === prevLen || !isFinal)) {
          break;
        }
        continue;
      }

      if (this.mode === 'IN_BLOCK') {
        const escOpenMatch = VCP_ESC_OPEN_RE.exec(this.buf);
        const blockCloseMatch = VCP_TOOL_CLOSE_RE.exec(this.buf);

        if (escOpenMatch && (!blockCloseMatch || escOpenMatch.index < blockCloseMatch.index)) {
          const cut = escOpenMatch.index + escOpenMatch[0].length;
          this._emitChunk(outArr, this.buf.slice(0, cut));
          this.buf = this.buf.slice(cut);
          this.mode = 'IN_ESCAPE';
          continue;
        }

        if (blockCloseMatch) {
          if (isGreedyAngleBoundaryAtEnd(this.buf, blockCloseMatch, isFinal)) {
            const prefixLen = blockCloseMatch.index;
            if (prefixLen > 0) {
              this._emitChunk(outArr, this.buf.slice(0, prefixLen));
              this.buf = this.buf.slice(prefixLen);
            }
            break;
          }
          const cut = blockCloseMatch.index + blockCloseMatch[0].length;
          this._emitChunk(outArr, this.buf.slice(0, cut));
          this.buf = this.buf.slice(cut);
          this.mode = 'OUTSIDE';
          continue;
        }

        if (isFinal) {
          this._emitChunk(outArr, this.buf);
          this.buf = '';
          break;
        }

        const hold = computePartialSuffixHoldback(this.buf, VCP_PARTIAL_INBLOCK_TAIL_RE, 32);
        const safeLen = this.buf.length - hold;
        if (safeLen > 0) {
          this._emitChunk(outArr, this.buf.slice(0, safeLen));
          this.buf = this.buf.slice(safeLen);
        }
        break;
      }

      if (this.mode === 'IN_ESCAPE') {
        const escCloseMatch = VCP_ESC_CLOSE_RE.exec(this.buf);
        const blockCloseMatch = VCP_TOOL_CLOSE_RE.exec(this.buf);

        if (escCloseMatch && (!blockCloseMatch || escCloseMatch.index < blockCloseMatch.index)) {
          const cut = escCloseMatch.index + escCloseMatch[0].length;
          this._emitChunk(outArr, this.buf.slice(0, cut));
          this.buf = this.buf.slice(cut);
          this.mode = 'IN_BLOCK';
          continue;
        }

        if (blockCloseMatch) {
          if (isGreedyAngleBoundaryAtEnd(this.buf, blockCloseMatch, isFinal)) {
            break;
          }
          const beforeEnd = this.buf.slice(0, blockCloseMatch.index);
          const endToken = blockCloseMatch[0];
          const healedBefore = healUnclosedEscapeSegment(beforeEnd);
          healedCount++;
          this._emitChunk(outArr, healedBefore + endToken);
          this.buf = this.buf.slice(blockCloseMatch.index + endToken.length);
          this.mode = 'OUTSIDE';
          continue;
        }

        if (isFinal) {
          this._emitChunk(outArr, this.buf);
          this.buf = '';
          break;
        }

        const SLIDING_TAIL_WINDOW = 512;
        if (this.buf.length > SLIDING_TAIL_WINDOW) {
          const hold = Math.max(
            SLIDING_TAIL_WINDOW,
            computePartialSuffixHoldback(this.buf, VCP_PARTIAL_INESCAPE_TAIL_RE, 32)
          );
          const safeLen = this.buf.length - hold;
          if (safeLen > 0) {
            this._emitChunk(outArr, this.buf.slice(0, safeLen));
            this.buf = this.buf.slice(safeLen);
          }
        }
        break;
      }
    }

    return { text: outArr.join(''), healedCount };
  }
}

export function healVcpTextToolEscapes(text) {
  if (typeof text !== 'string' || !text) {
    return { healedText: text, healedCount: 0 };
  }
  if (!/[「{]始ESCAPE[」}]/i.test(text)) {
    return { healedText: text, healedCount: 0 };
  }
  const healer = new VcpTextToolStreamHealer();
  const s1 = healer.feed(text);
  const s2 = healer.flush();
  return {
    healedText: s1.text + s2.text,
    healedCount: s1.healedCount + s2.healedCount,
  };
}

export function stripProtectedRegionsForToolScan(rawText) {
  if (typeof rawText !== 'string' || !rawText) return '';
  let cleaned = rawText
    .replace(/<think>[\s\S]*?(?:<\/think>|$)/gi, '')
    .replace(/<thought>[\s\S]*?(?:<\/thought>|$)/gi, '')
    .replace(/<pre\b[^>]*>[\s\S]*?<\/pre>/gi, '')
    .replace(/<code\b[^>]*>[\s\S]*?<\/code>/gi, '');
  const lines = cleaned.split('\n');
  const keptLines = [];
  let activeFence = null;
  for (const rawLine of lines) {
    const lineWithNl = `${rawLine}\n`;
    if (activeFence) {
      if (isMarkdownFenceCloseLine(lineWithNl, activeFence)) {
        activeFence = null;
      }
      continue;
    }
    const opened = parseMarkdownFenceOpenLine(lineWithNl);
    if (opened) {
      activeFence = opened;
      continue;
    }
    const inlineRanges = findInlineBacktickRangesInLine(rawLine);
    if (inlineRanges.length === 0) {
      keptLines.push(rawLine);
    } else {
      let pos = 0;
      let rebuilt = '';
      for (const r of inlineRanges) {
        rebuilt += rawLine.slice(pos, r.start);
        pos = r.end;
      }
      rebuilt += rawLine.slice(pos);
      keptLines.push(rebuilt);
    }
  }
  return keptLines.join('\n');
}

export function prependTextToUserMessage(msg, prefixText) {
  if (!msg || !prefixText) return msg;
  if (typeof msg.content === 'string') {
    msg.content = msg.content ? `${prefixText}\n\n${msg.content}` : prefixText;
    return msg;
  }
  if (Array.isArray(msg.content)) {
    const cloned = structuredClone(msg.content);
    if (cloned.length > 0 && cloned[0] && cloned[0].type === 'text' && typeof cloned[0].text === 'string') {
      cloned[0].text = cloned[0].text ? `${prefixText}\n\n${cloned[0].text}` : prefixText;
      msg.content = cloned;
    } else {
      msg.content = [{ type: 'text', text: `${prefixText}\n\n` }, ...cloned];
    }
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

export function isDshCompactionEnginePrompt(msg) {
  if (!msg || msg.role !== 'user') return false;
  const t = extractTextFromContent(msg.content).trimStart();
  return t.startsWith('You are now acting as a compaction engine for this AI coding assistant.');
}

export function isVcpBackendCompactionPrompt(sysText) {
  if (typeof sysText !== 'string' || !sysText) return false;
  return (
    sysText.includes('[[VCPToolUse=Forbidden]]') &&
    sysText.includes('【不可覆盖的宿主安全铁律】')
  );
}

export function isDshRetiredPlaceholder(msg) {
  if (!msg || msg.role !== 'user') return false;
  const srcKind = msg?.source?.kind;
  if (
    srcKind === 'forge-context-retired' ||
    srcKind === 'forge-task-context-retired' ||
    srcKind === 'memo-recall-retired' ||
    srcKind === 'dsh-rewind'
  ) {
    return true;
  }
  const t = extractTextFromContent(msg.content).trim();
  return (
    t === '此处的旧工程接力状态已失效。' ||
    t === '上下文计量提示已更新。' ||
    t.startsWith('上下文整理已确认；operationId：')
  );
}

export function isDshDerivedStateMessage(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isDshRetiredPlaceholder(msg)) return true;
  const srcKind = msg?.source?.kind;
  if (typeof srcKind === 'string' && srcKind !== 'user' && srcKind !== 'compact-checkpoint') {
    return true;
  }
  const t = extractTextFromContent(msg.content).trim();
  if (!t) return false;
  return (
    /^Time sampled while preparing turn \d+, step \d+:/m.test(t) ||
    t.startsWith('先处理本次用户要求；以下状态不自动恢复施工或授予续跑权限。') ||
    t === '当前没有绑定的工程；此前工程接力状态不再适用。'
  );
}

export function stripUpstreamSignatureComments(text) {
  if (typeof text !== 'string' || !text) return text;
  return text.replace(STREAM_SIG_COMMENT_REGEX, '');
}

export function isRejectedFinishReason(reason) {
  if (!reason || typeof reason !== 'string') return false;
  return REJECTED_FINISH_REASONS.has(reason.trim().toLowerCase());
}

export function stripLegacyFakeToolLines(rawText) {
  if (!rawText) return '';
  return String(rawText).replace(LEGACY_HISTORICAL_TOOL_CALL_LINE_REGEX, '').trim();
}

export function stripErrorAndAbortedBanners(rawText) {
  if (!rawText) return '';
  return String(rawText)
    .replace(GEMINI_FILTER_BLOCK_REGEX, '')
    .replace(ABORTED_STREAM_WARNING_REGEX, '')
    .replace(INLINE_ABORTED_STREAM_REGEX, '')
    .replace(UPSTREAM_ERROR_LINE_REGEX, '')
    .replace(LEGACY_HISTORICAL_TOOL_CALL_LINE_REGEX, '');
}

export function isArchivedToolExecutionUser(msg) {
  if (!msg || msg.role !== 'user') return false;
  const t = extractTextFromContent(msg.content).trim();
  return t.startsWith(ARCHIVED_TOOL_LOG_OPEN_TAG) && t.endsWith(ARCHIVED_TOOL_LOG_CLOSE_TAG);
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

export function isContextCheckpointMessage(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (msg?.source?.kind === 'compact-checkpoint') return true;
  const t = extractTextFromContent(msg.content).trimStart();
  return (
    t.startsWith('[系统提示:][VCHAT上下文智能压缩块]') ||
    t.startsWith('[VCHAT上下文智能压缩块]') ||
    (t.includes('<context_checkpoint>') && t.includes('</context_checkpoint>')) ||
    (t.includes('<compacted-summary>') && t.includes('</compacted-summary>')) ||
    t.startsWith('【DSH forge-context 结构化摘要')
  );
}

export function isTransientOneRingNotice(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (Array.isArray(msg.content) && msg.content.some((p) => p && p.type !== 'text')) return false;
  const t = extractTextFromContent(msg.content).trim();
  return /^(?:\[系统提示:\]\s*)?\[OneRing通知:上一条消息由[^\]]+\]$/.test(t);
}

export function isEphemeralReminderMessage(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isContextCheckpointMessage(msg)) return false;
  if (Array.isArray(msg.content) && msg.content.some((p) => p && p.type !== 'text')) return false;
  const t = extractTextFromContent(msg.content).trim();
  if (!t) return false;
  if (t.includes('[本信息由VCPChat客户端注入]') && t.includes('[临时注入结束]')) {
    return false;
  }
  const hasReminderWrapper =
    /<system-reminder>[\s\S]*?<\/system-reminder>/i.test(t) ||
    (/\[系统通知[:：]?\]/.test(t) && t.includes('[系统通知结束]'));
  if (!hasReminderWrapper) return false;
  return stripEphemeralUserDecorations(t).length === 0;
}

export function isTransientClientInjectedMessage(msg) {
  if (!msg || msg.role !== 'user') return false;
  if (isContextCheckpointMessage(msg)) return false;
  if (Array.isArray(msg.content) && msg.content.some((p) => p && p.type !== 'text')) return false;
  const t = extractTextFromContent(msg.content).trim();
  const hasClientInjectBlock =
    t.includes('[本信息由VCPChat客户端注入]') && t.includes('[临时注入结束]');
  if (!hasClientInjectBlock) return false;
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
  if (isEphemeralReminderMessage(msg)) return false;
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
  if (isTransientOneRingNotice(msg) || isTransientTrayMessage(msg) || isEphemeralReminderMessage(msg)) return false;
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

export function findOneRingPrependBoundary(messages, committedPostCheckpointAnchorFps = null) {
  const convStartIdx = findLastConversationStartIndex(messages);
  const lastCheckpointIdx = findLastContextCheckpointIndex(messages);
  if (lastCheckpointIdx !== -1) {
    if (convStartIdx <= lastCheckpointIdx) {
      return lastCheckpointIdx > 0 ? lastCheckpointIdx : -1;
    }
    // Note: OneRing.js inserts DB-prepended messages BEFORE firstAnchoredPost (U_first_after_checkpoint),
    // which places DB prepends BETWEEN <context_checkpoint> and convStartIdx!
    // However, if a post-checkpoint turn was ALREADY committed on this topic's tape and a later turn
    // after a long idle gap received a new conversation-start tag, protect committed post-checkpoint turns.
    if (committedPostCheckpointAnchorFps && committedPostCheckpointAnchorFps.size > 0) {
      for (let i = lastCheckpointIdx + 1; i < convStartIdx; i++) {
        const m = messages[i];
        if (m && m.role === 'user' && !isContextCheckpointMessage(m)) {
          if (committedPostCheckpointAnchorFps.has(computeAnchorFingerprint(m))) {
            return i;
          }
        }
      }
    }
    return convStartIdx;
  }
  return convStartIdx > 0 ? convStartIdx : -1;
}

const VCP_RAG_BLOCK_RE =
  /(?:^|\n)([^\n]*?)<!--\s*VCP_RAG_BLOCK_START(?:\s+([\s\S]*?))?\s*-->([\s\S]*?)<!--\s*VCP_RAG_BLOCK_END\s*-->[。.	 ]*/g;
const VCP_TDB_BLOCK_RE =
  /(?:^|\n)([^\n]*?)\[---\s*TDB\s*冷知识库检索(?:\s*\(([^)]+)\))?\s*---\]([\s\S]*?)\[---\s*知识库检索结束\s*---\]/g;
const TRAY_NOT_FOUND_ECHO_RE =
  /(?:^|\n)[^\n]*?关于\s*["“][\s\S]*?["”]\s*[，,]\s*未找到相关(?:知识片段|记忆|记录)[。.]?[ \t]*(?=\n|$)/g;
const TRAY_GREEDY_WHOLE_NOT_FOUND_RE =
  /^\s*(?:[^\n]*?关于\s*["“][\s\S]*["”]\s*[，,]\s*)?未找到相关(?:知识片段|记忆|记录)[。.]?\s*$/;
const TRAY_PURE_NOT_FOUND_RE =
  /^(?:关于[\s\S]*?)?未找到相关(?:知识片段|记忆|记录)[。.]?$/;
const TRAY_BOILERPLATE_LINE_RE =
  /^(?:\[检索引擎:[^\]]*\](?:\\n)?|\[---\s*[\s\S]*?(?:检索结果|相关记忆片段)\s*---\]|\[---\s*(?:检索结束|知识库检索结束|记忆片段结束)\s*---\]|\[(?:未激活特定语义组|已激活语义组[^\]]*)\]|\[合并查询的时间范围:[^\]]*\]|\[统计:\s*共找到[^\]]*\]|\[(?:检索到|找到)\s*\d+\s*条相关(?:记忆|知识片段)[^\]]*\]|\[知识库范围:[^\]]*\]|【(?:语义相关记忆|时间范围记忆|核心记忆|时间范围)】)\s*$/;
const TRAY_ORPHAN_HEADER_RE =
  /^(?:这是VCP开发说明书|可选音乐列表|动态文件与系统工具箱|这里是\[[^\]]+\]日记本|——————[^\n]*——————)\s*[:：]?\s*$/;
const TRAY_SECTION_BOUNDARY_RE =
  /^(?:——————|当前天气[:：]|近期日程[:：]|论坛帖子列表|动态文件与系统工具箱[:：]|可选音乐列表[:：]|这是VCP开发说明书[:：]|\*\(提示：当前上下文中还隐藏收纳了另外|\$\$势陷\[|#{1,3}\s+\S)/;

function splitTrayIntoAtomicUnits(text) {
  const units = [];
  const lines = text.split('\n');
  let buf = [];
  let inFence = null;
  let inReminderEnvelope = false;
  const flush = () => {
    if (buf.length > 0) {
      const joined = buf.join('\n').trim();
      if (joined) units.push(joined);
      buf = [];
    }
  };
  for (const line of lines) {
    if (inFence) {
      buf.push(line);
      if (isMarkdownFenceCloseLine(line, inFence)) {
        inFence = null;
      }
      continue;
    }
    if (inReminderEnvelope) {
      buf.push(line);
      if (/<\/system-reminder>/i.test(line)) {
        inReminderEnvelope = false;
      }
      continue;
    }
    const fence = parseMarkdownFenceOpenLine(line);
    if (fence) {
      buf.push(line);
      inFence = fence;
      continue;
    }
    const trimmed = line.trim();
    if (/^<system-reminder>\s*$/i.test(trimmed) || (/^<system-reminder>/i.test(trimmed) && !/<\/system-reminder>/i.test(trimmed))) {
      if (buf.length > 0) flush();
      buf.push(line);
      inReminderEnvelope = true;
      continue;
    }
    if (!trimmed) {
      flush();
      continue;
    }
    if (TRAY_SECTION_BOUNDARY_RE.test(trimmed) && buf.length > 0) {
      flush();
    }
    buf.push(line);
  }
  flush();
  return units;
}

function splitEntriesByTrailingFilePath(cleaned) {
  const entries = [];
  const lines = cleaned.split('\n');
  let buf = [];
  let inFence = null;
  for (const line of lines) {
    if (inFence) {
      buf.push(line);
      if (isMarkdownFenceCloseLine(line, inFence)) {
        inFence = null;
      }
      continue;
    }
    const fence = parseMarkdownFenceOpenLine(line);
    if (fence) {
      buf.push(line);
      inFence = fence;
      continue;
    }
    buf.push(line);
    if (/^\s*\[路径[:：]\s*file:\/\/\/[^\]]+\][ \t]*$/.test(line)) {
      const joined = buf.join('\n').trim();
      if (joined) entries.push(joined);
      buf = [];
    }
  }
  const tail = buf.join('\n').trim();
  if (tail) entries.push(tail);
  return entries;
}

function extractDiaryWakeupHint(entry) {
  const tagMatch = entry.match(/(?:^|\n)[ \t]*Tag[:：][ \t]*([^\n]+)/i);
  if (!tagMatch) return '';
  const tags = tagMatch[1]
    .split(/[,，]/)
    .map((s) => s.trim())
    .filter(Boolean)
    .slice(0, 3)
    .join(', ');
  if (!tags) return '';
  const dateMatch = entry.match(/^\*\s*(\[\d{4}-\d{2}-\d{2}\])/);
  const dateStr = dateMatch ? `${dateMatch[1]} ` : '';
  let title = '';
  const pathMatch = entry.match(/\[路径[:：]\s*file:\/\/\/([^\]\n]+)\]/);
  if (pathMatch) {
    const base = pathMatch[1].split('/').pop().replace(/\.[^.]+$/, '');
    const descPart = base.replace(/^\d{4}-\d{2}-\d{2}(?:-\d{2}_\d{2}_\d{2})?[-_]?/, '').trim();
    if (descPart && !/^diary-\d+$/i.test(descPart)) {
      title = descPart.slice(0, 24);
    }
  }
  if (!title) {
    const bodyLine = entry
      .replace(/^\*\s*\[\d{4}-\d{2}-\d{2}\][^\n]*\n?/, '')
      .split('\n')
      .map((l) => l.replace(/^\[?\d{2}:\d{2}(?::\d{2})?\]?\s*/, '').trim())
      .find((l) => l && !/^Tag[:：]/i.test(l) && !/^\[路径[:：]/.test(l));
    if (bodyLine) title = bodyLine.slice(0, 22);
  }
  return `${dateStr}${title ? `${title} ` : ''}(Tag: ${tags})`.trim();
}

function dedupStructuredMemoryBlock(label, rawBody, seenBlockHashes, metrics, recallState = null) {
  const body = String(rawBody || '').trim();
  if (!body) return '';

  const nonBoilerplateRaw = body
    .split('\n')
    .filter((line) => !TRAY_BOILERPLATE_LINE_RE.test(line.trim()))
    .join('\n')
    .trim();
  if (!nonBoilerplateRaw) return '';

  // Greedy whole-block check first: even if an echoed 3000-word AI reply inside MusicDiary
  // contains inner quotes or mentions "未找到相关知识片段", drop the entire empty cold-KB echo!
  const hasRealHitMarker =
    /(?:^|\n)(?:\*\s*\[\d{4}-\d{2}-\d{2}\]|---\s*\(来源[:：]|\s*\[路径[:：]\s*file:\/\/\/)/.test(
      nonBoilerplateRaw
    );
  if (!hasRealHitMarker && TRAY_GREEDY_WHOLE_NOT_FOUND_RE.test(nonBoilerplateRaw)) {
    if (metrics) metrics.notFoundEchoesFiltered++;
    return '';
  }

  const strippedNotFound = nonBoilerplateRaw.replace(TRAY_NOT_FOUND_ECHO_RE, '').trim();
  const meaningfulLines = strippedNotFound
    .split('\n')
    .filter((line) => {
      const t = line.trim();
      if (!t) return false;
      if (TRAY_BOILERPLATE_LINE_RE.test(t)) return false;
      if (TRAY_PURE_NOT_FOUND_RE.test(t)) return false;
      return true;
    });
  if (meaningfulLines.length === 0) {
    if (body.includes('未找到相关')) {
      if (metrics) metrics.notFoundEchoesFiltered++;
    }
    return '';
  }

  const cleanedLines = strippedNotFound.split('\n').filter((line) => {
    const t = line.trim();
    return !TRAY_BOILERPLATE_LINE_RE.test(t) && !TRAY_PURE_NOT_FOUND_RE.test(t);
  });
  const cleaned = cleanedLines.join('\n').trim();
  if (!cleaned) return '';

  const novelEntries = [];
  const wakeupLines = [];

  const handleCandidateEntry = (rawEntry, kind) => {
    const entry = rawEntry.trim();
    if (!entry || TRAY_BOILERPLATE_LINE_RE.test(entry) || TRAY_PURE_NOT_FOUND_RE.test(entry)) {
      return;
    }
    let key;
    if (kind === 'kb') {
      const canonical = entry
        .replace(/相关性[:：]\s*[^)\n]+/g, '')
        .replace(/^\s*\[RiverMemo[^\]]*\]\s*$/gm, '')
        .replace(/[ \t]+/g, ' ')
        .trim();
      key = `kb-entry:${sha16(canonical || entry)}`;
    } else if (kind === 'rag-entry') {
      const canonical = entry
        .replace(/^\*\s*\[\d{4}-\d{2}-\d{2}\](?:[ \t]*-[ \t]*[^\n]+|[ \t]+[^\n[]{1,24}(?=\n))?\s*/, '')
        .replace(/[ \t]+/g, ' ')
        .trim();
      key = `rag-entry:${sha16(canonical || entry)}`;
    } else {
      key = `rag-p:${sha16(entry)}`;
    }

    if (seenBlockHashes.has(key)) {
      if (metrics) metrics.diaryEntriesDeduped++;
      if (recallState && recallState.seenRagMeta instanceof Map) {
        const rec = recallState.seenRagMeta.get(key);
        if (rec && rec.hint && recallState.turnSeq - rec.lastTurn >= DISTANT_WAKEUP_TURN_GAP) {
          rec.lastTurn = recallState.turnSeq;
          wakeupLines.push(`- ${rec.hint}`);
          if (metrics) metrics.distantRecallsWoken = (metrics.distantRecallsWoken || 0) + 1;
        }
      }
      return;
    }

    seenBlockHashes.add(key);
    if (recallState && recallState.seenRagMeta instanceof Map) {
      recallState.seenRagMeta.set(key, {
        lastTurn: recallState.turnSeq,
        hint: extractDiaryWakeupHint(entry),
      });
    }
    novelEntries.push(entry);
  };

  if (/^\s*\[路径[:：]\s*file:\/\/\/[^\]]+\][ \t]*$/m.test(cleaned)) {
    const entries = splitEntriesByTrailingFilePath(cleaned);
    for (const e of entries) handleCandidateEntry(e, 'rag-entry');
  } else if (/(?:^|\n)\*\s*\[\d{4}-\d{2}-\d{2}\]/.test(cleaned)) {
    const entries = cleaned.split(/(?:^|\n)(?=\*\s*\[\d{4}-\d{2}-\d{2}\])/);
    for (const e of entries) handleCandidateEntry(e, 'rag-entry');
  } else if (/(?:^|\n)---\s*\(来源[:：]/.test(cleaned)) {
    const entries = cleaned.split(/(?:^|\n)(?=---\s*\(来源[:：])/);
    for (const e of entries) handleCandidateEntry(e, 'kb');
  } else {
    const paras = splitTrayIntoAtomicUnits(cleaned);
    for (const p of paras) handleCandidateEntry(p, 'para');
  }

  const outSections = [];
  if (novelEntries.length > 0) {
    outSections.push(
      label ? `[新增记忆召回 · ${label}]\n${novelEntries.join('\n')}` : novelEntries.join('\n')
    );
  }
  if (wakeupLines.length > 0) {
    outSections.push(
      label
        ? `[前文已载入记忆唤醒 · ${label}]\n${wakeupLines.join('\n')}`
        : `[前文已载入记忆唤醒]\n${wakeupLines.join('\n')}`
    );
  }
  return outSections.join('\n\n');
}

function appendNovelPlainTraySlice(sliceText, seenBlockHashes, novelOut, metrics) {
  if (!sliceText || !sliceText.trim()) return;
  let cleaned = sliceText;
  if (cleaned.includes('未找到相关')) {
    cleaned = cleaned.replace(TRAY_NOT_FOUND_ECHO_RE, () => {
      if (metrics) metrics.notFoundEchoesFiltered++;
      return '\n\n';
    });
  }
  const units = splitTrayIntoAtomicUnits(cleaned);
  for (const unit of units) {
    const p = unit.trim();
    if (!p || p === '[系统提示:]') continue;
    if (TRAY_ORPHAN_HEADER_RE.test(p)) continue;
    if (TRAY_PURE_NOT_FOUND_RE.test(p)) {
      if (metrics) metrics.notFoundEchoesFiltered++;
      continue;
    }
    if (
      /^今天是\d{4}\/\d{1,2}\/\d{1,2}/.test(p) ||
      /^<system-reminder>[\s\S]*<\/system-reminder>$/i.test(p) ||
      (/^\[系统通知[:：]?\]/.test(p) && p.endsWith('[系统通知结束]'))
    ) {
      novelOut.push(p);
      continue;
    }
    let hashKey;
    if (/^当前天气[:：]/.test(p)) {
      const stableWeather = p
        .replace(/^(?:获取时间|观测时间)[:：].*$/gm, '')
        .replace(/\n{2,}/g, '\n')
        .trim();
      hashKey = `weather:${sha16(stableWeather)}`;
    } else if (/^\*\(提示：当前上下文中还隐藏收纳了另外\s*\d+\s*个工具模块分组/.test(p)) {
      hashKey = 'tray-hidden-tools-hint';
    } else {
      hashKey = sha16(p);
    }
    if (!seenBlockHashes.has(hashKey)) {
      seenBlockHashes.add(hashKey);
      novelOut.push(p);
    } else if (metrics) {
      metrics.plainBlocksDeduped++;
    }
  }
}

export function extractNovelTrayDelta(trayText, seenBlockHashes, metrics = null, recallState = null) {
  if (!trayText) return '';
  const rawNormalized = String(trayText).replace(/\r\n?/g, '\n');
  const novel = [];

  const blocks = [];
  VCP_RAG_BLOCK_RE.lastIndex = 0;
  for (const m of rawNormalized.matchAll(VCP_RAG_BLOCK_RE)) {
    const rawPrefix = m[1] || '';
    const leadingNewlineLen = m[0].startsWith('\n') ? 1 : 0;
    const prefixTrimmed = rawPrefix.replace(/^\[系统提示:\]\s*/, '').replace(/[:：]\s*$/, '').trim();
    let label = '';
    const metaRaw = (m[2] || '').trim();
    if (metaRaw) {
      try {
        const meta = JSON.parse(metaRaw);
        if (typeof meta?.dbName === 'string' && meta.dbName.trim()) {
          label = meta.dbName.trim();
        }
      } catch {
        // fallback to prefix label
      }
    }
    if (!label && prefixTrimmed) {
      label = prefixTrimmed;
    }
    blocks.push({
      start: m.index + leadingNewlineLen,
      end: m.index + m[0].length,
      label,
      body: m[3] || '',
    });
  }

  VCP_TDB_BLOCK_RE.lastIndex = 0;
  for (const m of rawNormalized.matchAll(VCP_TDB_BLOCK_RE)) {
    const leadingNewlineLen = m[0].startsWith('\n') ? 1 : 0;
    const start = m.index + leadingNewlineLen;
    const end = m.index + m[0].length;
    if (blocks.some((b) => start >= b.start && end <= b.end)) continue;
    const prefixTrimmed = (m[1] || '').replace(/^\[系统提示:\]\s*/, '').replace(/[:：]\s*$/, '').trim();
    const label = (m[2] || prefixTrimmed || 'TDB冷知识库').trim();
    blocks.push({
      start,
      end,
      label,
      body: m[3] || '',
    });
  }

  blocks.sort((a, b) => a.start - b.start);

  let cursor = 0;
  for (const blk of blocks) {
    if (blk.start < cursor) continue;
    if (blk.start > cursor) {
      appendNovelPlainTraySlice(rawNormalized.slice(cursor, blk.start), seenBlockHashes, novel, metrics);
    }
    const deduped = dedupStructuredMemoryBlock(
      blk.label,
      blk.body,
      seenBlockHashes,
      metrics,
      recallState
    );
    if (deduped) novel.push(deduped);
    cursor = blk.end;
  }
  if (cursor < rawNormalized.length) {
    appendNovelPlainTraySlice(rawNormalized.slice(cursor), seenBlockHashes, novel, metrics);
  }

  const out = novel.length > 0 ? `[动态环境增量同步]\n${novel.join('\n\n')}` : '';
  if (metrics) {
    metrics.charsSaved += Math.max(0, rawNormalized.length - out.length);
  }
  return out;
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

function extractDurableUserAnchors(messages, committedPostCheckpointAnchorFps = null) {
  const anchors = [];
  const lastCheckpointIdx = findLastContextCheckpointIndex(messages);
  const convStartIdx = findOneRingPrependBoundary(messages, committedPostCheckpointAnchorFps);
  for (let i = 0; i < messages.length; i++) {
    const m = messages[i];
    if (!m || m.role === 'system' || m.role === 'developer') continue;
    if (m.role === 'tool' || m.role === 'assistant') continue;
    if (lastCheckpointIdx > 0 && i < lastCheckpointIdx) continue;
    if (convStartIdx > 0 && i < convStartIdx && i !== lastCheckpointIdx) continue;
    if (isTransientOneRingNotice(m)) continue;
    if (isTransientTrayMessage(m)) continue;
    if (isEphemeralReminderMessage(m)) continue;
    if (isBackendTextToolPayloadUser(m)) continue;
    if (isFrontendToolSummaryUser(m)) continue;
    if (isNativeToolMediaAttachmentUser(m)) continue;
    if (isEphemeralContinuationPrompt(m)) continue;
    if (isDshCompactionEnginePrompt(m)) continue;
    if (isDshDerivedStateMessage(m)) continue;
    if (
      !Array.isArray(m.content) &&
      extractTextFromContent(m.content).trim() === '' &&
      m?.source?.kind === 'dsh-rewind'
    ) {
      continue;
    }
    anchors.push({
      fp: computeAnchorFingerprint(m),
      raw: structuredClone(m),
      msgIndex: i,
    });
  }
  return anchors;
}

function findTrailingEphemeralContinuation(messages) {
  for (let i = messages.length - 1; i >= 0; i--) {
    const m = messages[i];
    if (!m) continue;
    if (isTransientOneRingNotice(m) || isTransientTrayMessage(m) || isEphemeralReminderMessage(m) || isDshDerivedStateMessage(m)) continue;
    if (isEphemeralContinuationPrompt(m)) {
      return structuredClone(m);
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

export function deriveTopicKey(body, authHeader = '', reqHeaders = {}) {
  const msgs = Array.isArray(body?.messages) ? body.messages : [];
  const authFp = sha16(authHeader);
  const sysText = joinSystemText(collectSystemMessages(msgs)) || '';
  const topicMatch = sysText.match(/当前聊天记录文件路径:\s*([^\r\n]+)/);
  if (topicMatch) {
    return `topic:${authFp}:${topicMatch[1].trim()}`;
  }
  const affinityHeader =
    reqHeaders?.['x-session-affinity'] ||
    reqHeaders?.['x-session-id'] ||
    reqHeaders?.['x-opencode-session'] ||
    body?.prompt_cache_key ||
    body?.session_id ||
    '';
  if (typeof affinityHeader === 'string' && affinityHeader.trim()) {
    return `sess:${authFp}:${affinityHeader.trim()}`;
  }
  for (const m of msgs) {
    if (m?.role !== 'user') continue;
    const t = extractTextFromContent(m.content);
    const tsMatch = t.match(/^Time sampled while preparing turn 1, step 1:\s*([^\r\n]+)/m);
    if (tsMatch) {
      return `dsh:${authFp}:${sha16(`${sysText.slice(0, 256)}|${tsMatch[1].trim()}`)}`;
    }
  }
  const anchors = extractDurableUserAnchors(msgs);
  const firstUserFp = anchors[0]?.fp || 'empty';
  return `conv:${authFp}:${firstUserFp}`;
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

export function isErrorLikeText(text) {
  if (typeof text !== 'string' || !text) return false;
  return (
    text.includes('[UPSTREAM_ERROR]') ||
    text.includes('chatcmpl-VCP-upstream-error-') ||
    text.includes("This request was blocked by Gemini's filters.") ||
    text.includes('**流式响应中断**:') ||
    /\[Historical Tool Call\b/i.test(text)
  );
}

export function stripThinkBlocksAndComments(rawText) {
  if (!rawText) return '';
  return stripForeignStreamAnnotations(rawText)
    .replace(/<think>[\s\S]*?(?:<\/think>|$)/gi, '')
    .replace(/<thought>[\s\S]*?(?:<\/thought>|$)/gi, '')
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
  const raw = extractTextFromContent(msg.content);
  if (/\[Historical Tool Call\b/i.test(raw)) {
    return stripThinkBlocksAndComments(raw).length === 0;
  }
  return stripForeignStreamAnnotations(raw).length === 0;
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

export function assistantHasPendingTools(assistantMsg) {
  if (!assistantMsg) return false;
  if (Array.isArray(assistantMsg.tool_calls) && assistantMsg.tool_calls.length > 0) {
    return assistantMsg.tool_calls.some((tc) => !isSilentNoReplyToolCall(tc));
  }
  const rawText = extractTextFromContent(assistantMsg.content);
  if (!rawText || !/TOOL_REQUEST/i.test(rawText)) return false;
  const scannable = stripProtectedRegionsForToolScan(rawText);
  if (!scannable) return false;
  const blockRegex = /<{2,4}\[TOOL_REQUEST\]>{2,4}([\s\S]*?)<{2,4}\[END_TOOL_REQUEST\]>{2,4}/gi;
  let match;
  while ((match = blockRegex.exec(scannable)) !== null) {
    const body = match[1] || '';
    const isArcherySilent =
      /archery\s*:\s*[「{]始(?:ESCAPE)?[」}]\s*(?:no_reply|true)\s*[「{]末(?:ESCAPE)?[」}]/i.test(
        body
      );
    if (!isArcherySilent) {
      return true;
    }
  }
  return false;
}

export function computeToolsControlFingerprint(body) {
  const toolsNorm = body?.tools !== undefined ? body.tools : null;
  const choiceNorm = body?.tool_choice !== undefined ? body.tool_choice : null;
  return sha16(JSON.stringify({ tools: toolsNorm, tool_choice: choiceNorm }));
}

function computeToolCallSigKey(tc) {
  const fnName = String(tc?.function?.name || '');
  const fnArgs = String(tc?.function?.arguments || '');
  return `${fnName}:${sha16(fnArgs)}`;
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

function isGeminiFamilyModel(modelName) {
  return /gemini/i.test(String(modelName || ''));
}

function stripCrossModelFieldsFromAssistant(msg, { stripSignatures = false, stripReasoning = false } = {}) {
  const clone = structuredClone(msg);
  if (stripSignatures && typeof clone.content === 'string') {
    clone.content = stripUpstreamSignatureComments(clone.content);
  }
  if (stripReasoning) {
    delete clone.reasoning_content;
    delete clone.reasoning;
    delete clone.reasoning_details;
  }
  return clone;
}

export function formatHandoffTranscript(messages, pendingStats = null) {
  if (!Array.isArray(messages) || messages.length === 0) return '';
  const entries = [];
  for (let i = 0; i < messages.length; i++) {
    const m = messages[i];
    if (!m || m.role === 'system' || m.role === 'developer') continue;
    if (isTransientTrayMessage(m) || isTransientOneRingNotice(m) || isDshRetiredPlaceholder(m)) {
      continue;
    }
    if (m.role === 'assistant') {
      if (isPureErrorAssistantMessage(m)) {
        if (pendingStats) pendingStats.errorBubblesFiltered = (pendingStats.errorBubblesFiltered || 0) + 1;
        continue;
      }
      const cleanedText = stripForeignStreamAnnotations(extractTextFromContent(m.content));
      if (cleanedText && stripThinkBlocksAndComments(cleanedText).length > 0) {
        entries.push(`[ASSISTANT]: ${cleanedText}`);
      }
      if (Array.isArray(m.tool_calls) && m.tool_calls.length > 0) {
        for (const tc of m.tool_calls) {
          const fnName = tc?.function?.name || 'tool';
          const fnArgs = tc?.function?.arguments || '{}';
          entries.push(`[ARCHIVED TOOL DISPATCH (${tc?.id || 'call'})]: tool=${fnName} args=${fnArgs}`);
        }
      }
      continue;
    }
    if (m.role === 'tool') {
      if (
        extractTextFromContent(m.content).trim() === '原始结果保留上下文摘要' &&
        messages.slice(i + 1).some((nextMsg) => isFrontendToolSummaryUser(nextMsg))
      ) {
        continue;
      }
      const toolText = stripForeignStreamAnnotations(extractTextFromContent(m.content));
      if (toolText) {
        entries.push(`[TOOL RESULT (${m.tool_call_id || 'tool'})]: ${toolText}`);
      }
      continue;
    }
    if (isContextCheckpointMessage(m)) {
      const cpClean = stripUpstreamSignatureComments(extractTextFromContent(m.content)).trim();
      if (cpClean) entries.push(`[CONTEXT_CHECKPOINT]:\n${cpClean}`);
      continue;
    }
    const userCleaned = stripForeignStreamAnnotations(
      stripEphemeralUserDecorations(extractTextFromContent(m.content))
    );
    if (userCleaned) {
      entries.push(`[USER]: ${userCleaned}`);
    }
  }
  return entries.join('\n---\n');
}

export function sanitizeMessagesForTargetModel(
  messages,
  targetModel,
  {
    stripSignatures = false,
    stripCrossModelReasoning = false,
    signedToolCallsById = null,
    signedToolCallsByCallSig = null,
    allowTrailingPendingToolCall = false,
    allowUnsignedToolHistory = false,
  } = {}
) {
  if (!Array.isArray(messages) || messages.length === 0) return [];
  const geminiTarget = isGeminiFamilyModel(targetModel);
  const presentToolResultIds = new Set();
  for (const m of messages) {
    if (m && m.role === 'tool' && typeof m.tool_call_id === 'string' && m.tool_call_id) {
      presentToolResultIds.add(m.tool_call_id);
    }
  }

  const keptNativeCallIds = new Set();
  const degradedCallMetaById = new Map();
  const prepared = [];

  const formatArchiveBlock = (entries) => [
    ARCHIVED_TOOL_LOG_OPEN_TAG,
    '(系统归档说明：以下为前序轮次已完成的历史工具执行记录摘要，仅供上下文参考；当前若需调用工具，请直接使用原生 function calling 工具接口，切勿在回复正文中输出或模仿此归档块。)',
    ...entries,
    ARCHIVED_TOOL_LOG_CLOSE_TAG,
  ].join('\n');

  const pushArchivedToolEntry = (entryText) => {
    const prev = prepared[prepared.length - 1];
    if (prev && prev.role === 'user' && Array.isArray(prev.__archiveEntries)) {
      prev.__archiveEntries.push(entryText);
      prev.content = formatArchiveBlock(prev.__archiveEntries);
    } else {
      const entries = [entryText];
      prepared.push({
        role: 'user',
        content: formatArchiveBlock(entries),
        __convertedToolResult: true,
        __archiveEntries: entries,
      });
    }
  };

  for (let i = 0; i < messages.length; i++) {
    const rawMsg = messages[i];
    if (!rawMsg) continue;

    if (rawMsg.role === 'assistant') {
      if (isPureErrorAssistantMessage(rawMsg)) {
        continue;
      }
      const m = stripCrossModelFieldsFromAssistant(rawMsg, {
        stripSignatures,
        stripReasoning: stripCrossModelReasoning,
      });
      if (typeof m.content === 'string' && /\[Historical Tool Call\b/i.test(m.content)) {
        m.content = stripLegacyFakeToolLines(m.content);
      }

      if (Array.isArray(m.tool_calls) && m.tool_calls.length > 0) {
        const isLastMsg = i === messages.length - 1;
        let canKeepNative = true;
        const normalizedCalls = [];

        for (const tc of m.tool_calls) {
          if (!tc || typeof tc.id !== 'string' || !tc.id) {
            canKeepNative = false;
            break;
          }
          const hasResult = presentToolResultIds.has(tc.id) || (allowTrailingPendingToolCall && isLastMsg);
          if (!hasResult) {
            canKeepNative = false;
            break;
          }
          const clonedTc = structuredClone(tc);
          if (geminiTarget) {
            let sig = clonedTc?.extra_content?.google?.thought_signature;
            if (!sig && signedToolCallsById && signedToolCallsById.has(clonedTc.id)) {
              const saved = signedToolCallsById.get(clonedTc.id);
              if (saved?.extra_content) {
                clonedTc.extra_content = structuredClone(saved.extra_content);
                sig = clonedTc?.extra_content?.google?.thought_signature;
              }
            }
            if (!sig && signedToolCallsByCallSig) {
              const sigKey = computeToolCallSigKey(clonedTc);
              const savedBySig = signedToolCallsByCallSig.get(sigKey);
              if (savedBySig?.extra_content) {
                clonedTc.extra_content = structuredClone(savedBySig.extra_content);
                sig = clonedTc?.extra_content?.google?.thought_signature;
              }
            }
            if (!sig && !allowUnsignedToolHistory) {
              canKeepNative = false;
              break;
            }
          } else {
            delete clonedTc.extra_content;
          }
          normalizedCalls.push(clonedTc);
        }

        if (canKeepNative) {
          m.tool_calls = normalizedCalls;
          for (const tc of normalizedCalls) keptNativeCallIds.add(tc.id);
          prepared.push(m);
        } else {
          // v1.3.7 Anti-Mimicry: NEVER write [Historical Tool Call ...] into assistant.content!
          const orphanEntries = [];
          for (const tc of m.tool_calls) {
            const fnName = tc?.function?.name || 'tool';
            const fnArgs = tc?.function?.arguments || '{}';
            const callId = tc?.id || '';
            if (callId && presentToolResultIds.has(callId)) {
              degradedCallMetaById.set(callId, { fnName, fnArgs });
            } else {
              orphanEntries.push(`- 已归档未闭合工具请求: tool=${fnName} id=${callId || 'n/a'} args=${fnArgs}`);
            }
          }
          delete m.tool_calls;
          const visibleNatural = stripThinkBlocksAndComments(extractTextFromContent(m.content));
          if (visibleNatural.length > 0) {
            m.content = extractTextFromContent(m.content).trim();
            prepared.push(m);
          }
          for (const oe of orphanEntries) {
            pushArchivedToolEntry(oe);
          }
        }
      } else {
        const visibleCheck = stripThinkBlocksAndComments(extractTextFromContent(m.content));
        if (visibleCheck.length > 0 || extractTextFromContent(m.content).trim().length > 0) {
          prepared.push(m);
        }
      }
      continue;
    }

    if (rawMsg.role === 'tool') {
      if (keptNativeCallIds.has(rawMsg.tool_call_id)) {
        prepared.push(structuredClone(rawMsg));
      } else {
        const toolText = extractTextFromContent(rawMsg.content);
        const callMeta = degradedCallMetaById.get(rawMsg.tool_call_id);
        const header = callMeta
          ? `- 已完成工具调用: tool=${callMeta.fnName} id=${rawMsg.tool_call_id || 'tool'} args=${callMeta.fnArgs}`
          : `- 已完成工具返回: id=${rawMsg.tool_call_id || 'tool'}`;
        pushArchivedToolEntry(`${header}\n  返回结果:\n${toolText}`);
      }
      continue;
    }

    if (isDshRetiredPlaceholder(rawMsg)) {
      continue;
    }

    prepared.push(structuredClone(rawMsg));
  }

  for (const m of prepared) {
    if (m) {
      delete m.__convertedToolResult;
      delete m.__archiveEntries;
    }
  }
  return prepared;
}

function collectNovelDshDerivedMessages(messages, startIdx, endIdx, seenHashes) {
  const out = [];
  const from = Math.max(0, startIdx);
  const to = Math.min(messages.length, endIdx);
  for (let i = from; i < to; i++) {
    const m = messages[i];
    if (!m || !isDshDerivedStateMessage(m) || isDshRetiredPlaceholder(m)) continue;
    const text = extractTextFromContent(m.content).trim();
    if (!text) continue;
    const h = sha16(text);
    if (!seenHashes.has(h)) {
      seenHashes.add(h);
      out.push(structuredClone(m));
    }
  }
  return out;
}

function recordDshDerivedHashes(messages, seenHashes) {
  for (const m of messages) {
    if (!m || !isDshDerivedStateMessage(m) || isDshRetiredPlaceholder(m)) continue;
    const text = extractTextFromContent(m.content).trim();
    if (text) seenHashes.add(sha16(text));
  }
}

export function hasStraviaShMarker(rawText) {
  if (typeof rawText !== 'string' || !rawText.includes('<!--sh:')) return false;
  STRAVIA_SH_MARKER_REGEX.lastIndex = 0;
  return STRAVIA_SH_MARKER_REGEX.test(rawText);
}

export function hasStraviaSpMarker(rawText) {
  if (typeof rawText !== 'string' || !rawText.includes('<!--sp:')) return false;
  STRAVIA_SP_MARKER_REGEX.lastIndex = 0;
  return STRAVIA_SP_MARKER_REGEX.test(rawText);
}

export function hasAnyStraviaVaultMarker(rawText) {
  if (typeof rawText !== 'string' || (!rawText.includes('<!--sh:') && !rawText.includes('<!--sp:'))) {
    return false;
  }
  STRAVIA_ANY_VAULT_MARKER_REGEX.lastIndex = 0;
  return STRAVIA_ANY_VAULT_MARKER_REGEX.test(rawText);
}

export function messageHasStraviaVaultMarker(msg) {
  if (!msg || typeof msg !== 'object') return false;
  const rc =
    typeof msg.reasoning_content === 'string'
      ? msg.reasoning_content
      : typeof msg.reasoning === 'string'
        ? msg.reasoning
        : '';
  if (hasAnyStraviaVaultMarker(rc)) return true;
  return hasAnyStraviaVaultMarker(extractTextFromContent(msg.content));
}

export function measureMessageUtf8Bytes(msg) {
  if (!msg || typeof msg !== 'object') return 0;
  return Buffer.byteLength(JSON.stringify(msg), 'utf8');
}

export function measureMessagesUtf8Bytes(messages) {
  if (!Array.isArray(messages) || messages.length === 0) return 0;
  let total = 0;
  for (const m of messages) {
    total += measureMessageUtf8Bytes(m);
  }
  return total;
}

export function countMessageInlineMediaParts(msg) {
  if (!msg || !Array.isArray(msg.content)) return 0;
  let count = 0;
  for (const part of msg.content) {
    if (part && typeof part === 'object' && part.type !== 'text') {
      count++;
    }
  }
  return count;
}

export function measureMessageProjectedTextBytes(msg) {
  if (!msg || typeof msg !== 'object') return 0;
  const txt = extractTextFromContent(msg.content);
  let bytes = Buffer.byteLength(txt, 'utf8') + 32;
  const rc =
    typeof msg.reasoning_content === 'string'
      ? msg.reasoning_content
      : typeof msg.reasoning === 'string'
        ? msg.reasoning
        : '';
  if (rc) bytes += Buffer.byteLength(rc, 'utf8') + 32;
  if (typeof msg.tool_call_id === 'string' && msg.tool_call_id) {
    bytes += Buffer.byteLength(msg.tool_call_id, 'utf8') + 16;
  }
  if (Array.isArray(msg.tool_calls)) {
    for (const tc of msg.tool_calls) {
      bytes +=
        Buffer.byteLength(String(tc?.id || ''), 'utf8') +
        Buffer.byteLength(String(tc?.function?.name || ''), 'utf8') +
        Buffer.byteLength(String(tc?.function?.arguments || ''), 'utf8') +
        48;
    }
  }
  return bytes;
}

export function measureMessagesProjectedTextBytes(messages) {
  if (!Array.isArray(messages) || messages.length === 0) return 0;
  let total = 0;
  for (const m of messages) {
    total += measureMessageProjectedTextBytes(m);
  }
  return total;
}

export function estimateMessagesHotTailTokens(messages) {
  if (!Array.isArray(messages) || messages.length === 0) return 0;
  let textBytes = 0;
  let mediaCount = 0;
  for (const m of messages) {
    textBytes += measureMessageProjectedTextBytes(m);
    mediaCount += countMessageInlineMediaParts(m);
  }
  return Math.ceil(textBytes / 3.5) + mediaCount * 320;
}

export function estimateMessagesTokens(messages) {
  return estimateMessagesHotTailTokens(messages);
}

export function sanitizeHotTailAssistantForSoftLineage(
  msg,
  {
    requireGeminiToolSignatures = false,
    trustStraviaVaultedToolMarkers = true,
    signedToolCallsById = null,
    signedToolCallsByCallSig = null,
  } = {}
) {
  const cloned = structuredClone(msg);
  let bareReasoningStripped = false;
  let missingToolSignature = false;
  let vaultedByStraviaMarker = false;

  const rc =
    typeof cloned.reasoning_content === 'string'
      ? cloned.reasoning_content
      : typeof cloned.reasoning === 'string'
        ? cloned.reasoning
        : '';
  const hasVaultMarkerInRc = hasAnyStraviaVaultMarker(rc);
  const hasVaultMarkerInMsg =
    hasVaultMarkerInRc || hasAnyStraviaVaultMarker(extractTextFromContent(cloned.content));

  if (rc.length > 0 && !hasVaultMarkerInRc) {
    delete cloned.reasoning_content;
    delete cloned.reasoning;
    delete cloned.reasoning_details;
    bareReasoningStripped = true;
  }

  if (Array.isArray(cloned.tool_calls) && cloned.tool_calls.length > 0) {
    cloned.tool_calls = cloned.tool_calls.map((tc) => {
      if (tc?.extra_content?.google?.thought_signature) {
        return tc;
      }
      const cachedById =
        tc?.id && signedToolCallsById instanceof Map ? signedToolCallsById.get(tc.id) : null;
      const sigKey = computeToolCallSigKey(tc);
      const cachedBySig =
        !cachedById && sigKey && signedToolCallsByCallSig instanceof Map
          ? signedToolCallsByCallSig.get(sigKey)
          : null;
      const cached = cachedById || cachedBySig;
      if (cached?.extra_content?.google?.thought_signature) {
        const merged = structuredClone(tc);
        merged.extra_content = mergeExtraContent(merged.extra_content, cached.extra_content);
        return merged;
      }
      if (trustStraviaVaultedToolMarkers && hasVaultMarkerInMsg) {
        vaultedByStraviaMarker = true;
        return tc;
      }
      if (requireGeminiToolSignatures) {
        missingToolSignature = true;
      }
      return tc;
    });
  }

  return {
    message: cloned,
    bareReasoningStripped,
    missingToolSignature,
    vaultedByStraviaMarker,
  };
}

export function canStraviaSoftLineageMatch(messagesSlice) {
  if (!Array.isArray(messagesSlice) || messagesSlice.length === 0) return false;
  const first = messagesSlice[0];
  const last = messagesSlice[messagesSlice.length - 1];
  if (!first || !last || last.role !== 'assistant') return false;
  if (assistantHasPendingTools(last)) return false;
  if (messagesSlice.length === 1) {
    return hasStraviaShMarker(extractTextFromContent(last.content));
  }
  const validFirst =
    first.role === 'user' ||
    (first.role === 'assistant' && Array.isArray(first.tool_calls) && first.tool_calls.length > 0);
  if (!validFirst) return false;

  const calls = new Set();
  const resolved = new Set();
  let publicUnitCount = 0;
  let evidenceBytes = 0;
  let seenUser = false;
  let seenStrongAnswer = false;

  for (const m of messagesSlice) {
    if (!m || m.role === 'system' || m.role === 'developer') return false;
    if (m.role === 'user') {
      const txt = extractTextFromContent(m.content);
      seenUser = true;
      publicUnitCount++;
      evidenceBytes += Buffer.byteLength(JSON.stringify({ role: 'user', content: txt }), 'utf8');
    } else if (m.role === 'assistant') {
      const txt = extractTextFromContent(m.content);
      const hasCalls = Array.isArray(m.tool_calls) && m.tool_calls.length > 0;
      if (txt.length > 0 || !hasCalls) {
        publicUnitCount++;
        evidenceBytes += Buffer.byteLength(
          JSON.stringify({ role: 'assistant', content: { type: 'text', text: txt } }),
          'utf8'
        );
        if (
          (seenUser || resolved.size > 0) &&
          Buffer.byteLength(txt, 'utf8') >= STRAVIA_MIN_ANSWER_BYTES
        ) {
          seenStrongAnswer = true;
        }
      }
      if (hasCalls) {
        for (const tc of m.tool_calls) {
          const id = tc?.id;
          if (!id || calls.has(id)) return false;
          calls.add(id);
          publicUnitCount++;
          evidenceBytes += Buffer.byteLength(
            JSON.stringify({
              role: 'assistant',
              tool_call: {
                id,
                name: tc?.function?.name || '',
                arguments: tc?.function?.arguments || '',
              },
            }),
            'utf8'
          );
        }
      }
    } else if (m.role === 'tool') {
      const id = m.tool_call_id;
      if (!id || !calls.has(id) || resolved.has(id)) return false;
      resolved.add(id);
      const txt = extractTextFromContent(m.content);
      publicUnitCount++;
      evidenceBytes += Buffer.byteLength(
        JSON.stringify({ role: 'tool', tool_call_id: id, content: txt }),
        'utf8'
      );
    } else {
      return false;
    }
  }

  if (calls.size !== resolved.size) return false;
  for (const id of calls) {
    if (!resolved.has(id)) return false;
  }

  const lastVisText = extractTextFromContent(last.content);
  if (hasStraviaShMarker(lastVisText)) {
    return true;
  }

  if (
    publicUnitCount >= 2 &&
    evidenceBytes >= STRAVIA_MIN_MATCH_BYTES &&
    ((seenUser && seenStrongAnswer) || (calls.size > 0 && seenStrongAnswer))
  ) {
    return true;
  }

  return false;
}

export function splitSanitizedGroupIntoAtomicSubsteps(group) {
  if (!group || !Array.isArray(group.messages) || group.messages.length < 2) return null;
  const msgs = group.messages;
  const steps = [];
  let idx = 0;
  while (idx < msgs.length) {
    const m = msgs[idx];
    if (!m || typeof m !== 'object') return null;
    if (m.role === 'user') {
      const slice = [m];
      steps.push({
        kind: 'user',
        anchorFp: idx === 0 ? group.anchorFp : null,
        messages: slice,
        bytes: measureMessagesProjectedTextBytes(slice),
        wireBytes: measureMessagesUtf8Bytes(slice),
        tokens: estimateMessagesHotTailTokens(slice),
      });
      idx++;
      continue;
    }
    if (m.role === 'assistant') {
      const hasCalls = Array.isArray(m.tool_calls) && m.tool_calls.length > 0;
      if (!hasCalls) {
        const slice = [m];
        steps.push({
          kind: 'assistant_answer',
          anchorFp: null,
          messages: slice,
          bytes: measureMessagesProjectedTextBytes(slice),
          wireBytes: measureMessagesUtf8Bytes(slice),
          tokens: estimateMessagesHotTailTokens(slice),
        });
        idx++;
        continue;
      }
      const expectedIds = new Set();
      for (const tc of m.tool_calls) {
        if (!tc?.id || expectedIds.has(tc.id)) return null;
        expectedIds.add(tc.id);
      }
      const slice = [m];
      const resolvedIds = new Set();
      idx++;
      while (idx < msgs.length && msgs[idx]?.role === 'tool') {
        const tm = msgs[idx];
        if (!tm.tool_call_id || !expectedIds.has(tm.tool_call_id) || resolvedIds.has(tm.tool_call_id)) {
          return null;
        }
        resolvedIds.add(tm.tool_call_id);
        slice.push(tm);
        idx++;
        if (resolvedIds.size === expectedIds.size) break;
      }
      if (resolvedIds.size !== expectedIds.size) return null;
      steps.push({
        kind: 'tool_step',
        anchorFp: null,
        messages: slice,
        bytes: measureMessagesProjectedTextBytes(slice),
        wireBytes: measureMessagesUtf8Bytes(slice),
        tokens: estimateMessagesHotTailTokens(slice),
      });
      continue;
    }
    return null;
  }
  const lastStep = steps[steps.length - 1];
  if (!lastStep || lastStep.kind !== 'assistant_answer') return null;
  return steps;
}

export function extractRetainedHotTailFromCommitted(
  committedMessages,
  {
    targetModel = 'gemini',
    minTokens = DEFAULT_HOT_TAIL_MIN_TOKENS,
    targetTokens = DEFAULT_HOT_TAIL_TARGET_TOKENS,
    maxTokens = DEFAULT_HOT_TAIL_MAX_TOKENS,
    maxBytes = DEFAULT_SOFT_LINEAGE_MAX_PAYLOAD_BYTES,
    trustStraviaVaultedToolMarkers = true,
    signedToolCallsById = null,
    signedToolCallsByCallSig = null,
  } = {}
) {
  if (!Array.isArray(committedMessages) || committedMessages.length === 0) {
    return { ok: false, reason: 'empty_committed_tape' };
  }
  const nonSys = committedMessages.filter(
    (m) => m && m.role !== 'system' && m.role !== 'developer'
  );
  if (nonSys.length < 2) {
    return { ok: false, reason: 'insufficient_non_system_turns' };
  }

  const isTurnStartUser = (m) =>
    m.role === 'user' &&
    !isBackendTextToolPayloadUser(m) &&
    !isNativeToolMediaAttachmentUser(m) &&
    !isArchivedToolExecutionUser(m);

  const groups = [];
  let curGroup = null;
  for (const m of nonSys) {
    if (isTurnStartUser(m)) {
      if (curGroup && curGroup.messages.length > 0) {
        groups.push(curGroup);
      }
      curGroup = {
        isCheckpointGroup: isContextCheckpointMessage(m),
        anchorFp: isContextCheckpointMessage(m) ? null : computeAnchorFingerprint(m),
        messages: [m],
      };
    } else if (curGroup) {
      curGroup.messages.push(m);
    }
  }
  if (curGroup && curGroup.messages.length > 0) {
    groups.push(curGroup);
  }

  const realGroups = groups.filter((g) => !g.isCheckpointGroup);
  if (realGroups.length === 0) {
    return { ok: false, reason: 'no_real_turns_available' };
  }
  const newestGroup = realGroups[realGroups.length - 1];
  const newestLastMsg = newestGroup.messages[newestGroup.messages.length - 1];
  if (!newestLastMsg || newestLastMsg.role !== 'assistant' || assistantHasPendingTools(newestLastMsg)) {
    return { ok: false, reason: 'latest_turn_incomplete' };
  }

  const requireGeminiSigs = isGeminiFamilyModel(targetModel);
  const sanitizedGroups = [];
  for (const g of realGroups) {
    const cleanedMsgs = [];
    let strippedInGroup = 0;
    let vaultedInGroup = 0;
    let groupInvalid = false;
    for (const m of g.messages) {
      if (m.role === 'assistant') {
        const res = sanitizeHotTailAssistantForSoftLineage(m, {
          requireGeminiToolSignatures: requireGeminiSigs,
          trustStraviaVaultedToolMarkers,
          signedToolCallsById,
          signedToolCallsByCallSig,
        });
        if (res.missingToolSignature) {
          groupInvalid = true;
          break;
        }
        if (res.bareReasoningStripped) strippedInGroup++;
        if (res.vaultedByStraviaMarker) vaultedInGroup++;
        cleanedMsgs.push(res.message);
      } else {
        cleanedMsgs.push(structuredClone(m));
      }
    }
    if (groupInvalid) {
      if (g === newestGroup) {
        return { ok: false, reason: 'missing_gemini_tool_signature_in_tail' };
      }
      sanitizedGroups.length = 0;
      continue;
    }
    const gBytes = measureMessagesProjectedTextBytes(cleanedMsgs);
    const gWireBytes = measureMessagesUtf8Bytes(cleanedMsgs);
    const gTokens = estimateMessagesHotTailTokens(cleanedMsgs);
    sanitizedGroups.push({
      anchorFp: g.anchorFp,
      messages: cleanedMsgs,
      bytes: gBytes,
      wireBytes: gWireBytes,
      tokens: gTokens,
      bareReasoningStripped: strippedInGroup,
      vaultedToolTurns: vaultedInGroup,
    });
  }

  if (sanitizedGroups.length === 0) {
    return { ok: false, reason: 'no_valid_sanitized_groups' };
  }

  const maxWireBytes = DEFAULT_SOFT_LINEAGE_MAX_WIRE_BYTES;
  const selected = [];
  let accBytes = 0;
  let accWireBytes = 0;
  let accTokens = 0;
  let strippedCount = 0;

  for (let i = sanitizedGroups.length - 1; i >= 0; i--) {
    const g = sanitizedGroups[i];
    if (accBytes + g.bytes > maxBytes || accWireBytes + g.wireBytes > maxWireBytes) {
      const alreadyMatchable =
        selected.length > 0 &&
        accTokens >= minTokens &&
        canStraviaSoftLineageMatch(selected.flatMap((x) => x.messages));
      if (!alreadyMatchable) {
        const substeps = splitSanitizedGroupIntoAtomicSubsteps(g);
        if (substeps && substeps.length > 1) {
          const partialSteps = [];
          let pBytes = 0;
          let pWireBytes = 0;
          let pTokens = 0;
          for (let s = substeps.length - 1; s >= 0; s--) {
            const st = substeps[s];
            if (accBytes + pBytes + st.bytes > maxBytes) break;
            if (accWireBytes + pWireBytes + st.wireBytes > maxWireBytes) break;
            if ((selected.length > 0 || partialSteps.length > 0) && accTokens + pTokens + st.tokens > maxTokens) {
              const cand = [
                ...partialSteps.flatMap((x) => x.messages),
                ...selected.flatMap((x) => x.messages),
              ];
              if (accTokens + pTokens >= minTokens && canStraviaSoftLineageMatch(cand)) {
                break;
              }
            }
            partialSteps.unshift(st);
            pBytes += st.bytes;
            pWireBytes += st.wireBytes;
            pTokens += st.tokens;
            if (accTokens + pTokens >= targetTokens) {
              const cand = [
                ...partialSteps.flatMap((x) => x.messages),
                ...selected.flatMap((x) => x.messages),
              ];
              if (canStraviaSoftLineageMatch(cand)) {
                break;
              }
            }
          }
          if (partialSteps.length > 0) {
            const pAnchorFp = partialSteps.find((x) => x.anchorFp)?.anchorFp || null;
            selected.unshift({
              anchorFp: pAnchorFp,
              messages: partialSteps.flatMap((x) => x.messages),
              bytes: pBytes,
              wireBytes: pWireBytes,
              tokens: pTokens,
              bareReasoningStripped: 0,
            });
            accBytes += pBytes;
            accWireBytes += pWireBytes;
            accTokens += pTokens;
          }
        }
      }
      break;
    }
    if (selected.length > 0 && accTokens + g.tokens > maxTokens) {
      const candidateSoFar = selected.flatMap((x) => x.messages);
      if (accTokens >= minTokens && canStraviaSoftLineageMatch(candidateSoFar)) {
        break;
      }
    }
    selected.unshift(g);
    accBytes += g.bytes;
    accWireBytes += g.wireBytes;
    accTokens += g.tokens;
    strippedCount += g.bareReasoningStripped;

    if (accTokens >= targetTokens) {
      const candidateSoFar = selected.flatMap((x) => x.messages);
      if (canStraviaSoftLineageMatch(candidateSoFar)) {
        break;
      }
    }
  }

  if (selected.length === 0) {
    return { ok: false, reason: 'hot_tail_exceeds_380kb_ceiling' };
  }

  const finalMessages = selected.flatMap((x) => x.messages);
  if (!canStraviaSoftLineageMatch(finalMessages)) {
    return { ok: false, reason: 'tail_not_soft_lineage_matchable' };
  }

  const anchorFps = new Set(selected.map((x) => x.anchorFp).filter(Boolean));
  let straviaVaultedToolTurnsCount = 0;
  if (trustStraviaVaultedToolMarkers) {
    for (const m of finalMessages) {
      if (
        m &&
        m.role === 'assistant' &&
        Array.isArray(m.tool_calls) &&
        m.tool_calls.length > 0 &&
        m.tool_calls.some((tc) => !tc?.extra_content?.google?.thought_signature) &&
        messageHasStraviaVaultMarker(m)
      ) {
        straviaVaultedToolTurnsCount++;
      }
    }
  }
  return {
    ok: true,
    messages: finalMessages,
    bytes: accBytes,
    tokens: accTokens,
    groupCount: selected.length,
    bareReasoningStrippedCount: strippedCount,
    straviaVaultedToolTurnsCount,
    anchorFps,
  };
}

let cachedLinuxBootId = null;

function readLinuxBootIdSync() {
  if (cachedLinuxBootId) return cachedLinuxBootId;
  try {
    cachedLinuxBootId = fs.readFileSync('/proc/sys/kernel/random/boot_id', 'utf8').trim();
    return cachedLinuxBootId || 'linux';
  } catch {
    return 'linux';
  }
}

function readProcPidEpochSync(pidStr, bootId) {
  try {
    const statRaw = fs.readFileSync(`/proc/${pidStr}/stat`, 'utf8');
    const closeParen = statRaw.lastIndexOf(')');
    if (closeParen === -1) return null;
    const fieldsAfterComm = statRaw
      .slice(closeParen + 1)
      .trim()
      .split(/\s+/);
    const startTicks = fieldsAfterComm[19];
    if (!startTicks) return null;
    return `proc:${bootId}:${pidStr}:${startTicks}`;
  } catch {
    return null;
  }
}

export function probeLocalLinuxStraviaEpoch(upstreamUrl) {
  if (process.platform !== 'linux') return null;
  let parsedUrl;
  try {
    parsedUrl = new URL(upstreamUrl);
  } catch {
    return null;
  }
  const host = (parsedUrl.hostname || '').toLowerCase();
  const isLocalHost =
    host === '127.0.0.1' || host === 'localhost' || host === '::1' || host === '[::1]' || host === '0.0.0.0';
  if (!isLocalHost) return null;

  const bootId = readLinuxBootIdSync();
  try {
    const entries = fs.readdirSync('/proc');
    const pids = entries.filter((name) => /^\d+$/.test(name)).sort((a, b) => Number(a) - Number(b));

    for (const pid of pids) {
      try {
        const comm = fs.readFileSync(`/proc/${pid}/comm`, 'utf8').trim().toLowerCase();
        if (comm.startsWith('stravia')) {
          const ep = readProcPidEpochSync(pid, bootId);
          if (ep) return ep;
        }
      } catch {
        // Ignore transient process exit
      }
    }

    const portNum = Number(parsedUrl.port || (parsedUrl.protocol === 'https:' ? 443 : 80));
    if (Number.isInteger(portNum) && portNum > 0) {
      const hexPort = portNum.toString(16).toUpperCase().padStart(4, '0');
      const listenInodes = new Set();
      for (const tcpFile of ['/proc/net/tcp', '/proc/net/tcp6']) {
        try {
          const lines = fs.readFileSync(tcpFile, 'utf8').split('\n');
          for (let i = 1; i < lines.length; i++) {
            const cols = lines[i].trim().split(/\s+/);
            if (cols.length < 10) continue;
            const localAddr = cols[1] || '';
            const state = cols[3] || '';
            const inode = cols[9] || '';
            if (state === '0A' && localAddr.toUpperCase().endsWith(`:${hexPort}`) && inode !== '0') {
              listenInodes.add(`socket:[${inode}]`);
            }
          }
        } catch {
          // Ignore unavailable proc net table
        }
      }
      if (listenInodes.size > 0) {
        for (const pid of pids) {
          try {
            const fds = fs.readdirSync(`/proc/${pid}/fd`);
            for (const fd of fds) {
              try {
                const target = fs.readlinkSync(`/proc/${pid}/fd/${fd}`);
                if (listenInodes.has(target)) {
                  const ep = readProcPidEpochSync(pid, bootId);
                  if (ep) return ep;
                }
              } catch {
                // Ignore closed fd or permission boundary
              }
            }
          } catch {
            // Ignore unreadable /proc/<pid>/fd
          }
        }
      }
    }
  } catch {
    return null;
  }
  return null;
}

export class AgyChainGuard {
  constructor(options = {}) {
    this.gatewayProfile =
      typeof options.gatewayProfile === 'string' && options.gatewayProfile.trim()
        ? options.gatewayProfile.trim()
        : 'default';
    this.configPath =
      typeof options.configPath === 'string' && options.configPath.trim()
        ? path.resolve(options.configPath.trim())
        : null;
    this.upstreamUrl = String(options.upstreamUrl || '').replace(/\/+$/, '');
    this.midTopicPolicy = options.midTopicPolicy || 'passthrough_warn';
    this.allowUnsignedToolHistory = Boolean(options.allowUnsignedToolHistory);
    this.trustStraviaVaultedToolMarkers = options.trustStraviaVaultedToolMarkers !== false;
    this.preserveFrozenSystemOnFallback = options.preserveFrozenSystemOnFallback !== false;
    this.maxTapes = Number.isInteger(options.maxTapes) && options.maxTapes > 0 ? options.maxTapes : DEFAULT_MAX_TAPES;
    this.tapeTtlMs = Number.isInteger(options.tapeTtlMs) && options.tapeTtlMs > 0 ? options.tapeTtlMs : DEFAULT_TAPE_TTL_MS;
    this.maxBodyBytes = Number.isInteger(options.maxBodyBytes) && options.maxBodyBytes > 0 ? options.maxBodyBytes : DEFAULT_MAX_BODY_BYTES;
    this.softLineageCompaction = options.softLineageCompaction !== false;
    this.hotTailMinTokens =
      Number.isFinite(options.hotTailMinTokens) && options.hotTailMinTokens > 0
        ? Math.floor(options.hotTailMinTokens)
        : DEFAULT_HOT_TAIL_MIN_TOKENS;
    this.hotTailTargetTokens =
      Number.isFinite(options.hotTailTargetTokens) && options.hotTailTargetTokens >= this.hotTailMinTokens
        ? Math.floor(options.hotTailTargetTokens)
        : Math.max(this.hotTailMinTokens, DEFAULT_HOT_TAIL_TARGET_TOKENS);
    this.hotTailMaxTokens =
      Number.isFinite(options.hotTailMaxTokens) && options.hotTailMaxTokens >= this.hotTailTargetTokens
        ? Math.floor(options.hotTailMaxTokens)
        : Math.max(this.hotTailTargetTokens, DEFAULT_HOT_TAIL_MAX_TOKENS);
    this.softLineageMaxPayloadBytes =
      Number.isFinite(options.softLineageMaxPayloadBytes) && options.softLineageMaxPayloadBytes > 0
        ? Math.floor(options.softLineageMaxPayloadBytes)
        : DEFAULT_SOFT_LINEAGE_MAX_PAYLOAD_BYTES;
    this.softLineageMaxAgeMs =
      Number.isFinite(options.softLineageMaxAgeMs) && options.softLineageMaxAgeMs > 0
        ? Math.floor(options.softLineageMaxAgeMs)
        : DEFAULT_SOFT_LINEAGE_MAX_AGE_MS;
    this._now = typeof options.nowFn === 'function' ? options.nowFn : () => Date.now();
    this._instanceEpochId = crypto.randomUUID();
    this.straviaEpochProvider =
      typeof options.straviaEpochProvider === 'function' ? options.straviaEpochProvider : null;
    this.straviaEpochFile =
      typeof options.straviaEpochFile === 'string' && options.straviaEpochFile.trim()
        ? path.resolve(options.straviaEpochFile.trim())
        : null;
    this.keepAliveMinMs =
      Number.isFinite(options.keepAliveMinMs) && options.keepAliveMinMs >= 0
        ? Math.floor(options.keepAliveMinMs)
        : DEFAULT_KEEPALIVE_MIN_MS;
    this.keepAliveMaxMs =
      Number.isFinite(options.keepAliveMaxMs) && options.keepAliveMaxMs >= this.keepAliveMinMs
        ? Math.floor(options.keepAliveMaxMs)
        : Math.max(this.keepAliveMinMs, DEFAULT_KEEPALIVE_MAX_MS);
    const isDefaultKeepAliveBand =
      this.keepAliveMinMs === DEFAULT_KEEPALIVE_MIN_MS &&
      this.keepAliveMaxMs === DEFAULT_KEEPALIVE_MAX_MS;
    const fallbackPreMin = isDefaultKeepAliveBand
      ? DEFAULT_PRE_HEADER_KEEPALIVE_MIN_MS
      : this.keepAliveMinMs;
    const fallbackPreMax = isDefaultKeepAliveBand
      ? DEFAULT_PRE_HEADER_KEEPALIVE_MAX_MS
      : this.keepAliveMaxMs;
    this.preHeaderKeepAliveMinMs =
      Number.isFinite(options.preHeaderKeepAliveMinMs) && options.preHeaderKeepAliveMinMs >= 0
        ? Math.floor(options.preHeaderKeepAliveMinMs)
        : fallbackPreMin;
    this.preHeaderKeepAliveMaxMs =
      Number.isFinite(options.preHeaderKeepAliveMaxMs) &&
      options.preHeaderKeepAliveMaxMs >= this.preHeaderKeepAliveMinMs
        ? Math.floor(options.preHeaderKeepAliveMaxMs)
        : Math.max(this.preHeaderKeepAliveMinMs, fallbackPreMax);
    this.upstreamHeadersTimeoutMs =
      Number.isFinite(options.upstreamHeadersTimeoutMs) && options.upstreamHeadersTimeoutMs >= 0
        ? Math.floor(options.upstreamHeadersTimeoutMs)
        : DEFAULT_UPSTREAM_HEADERS_TIMEOUT_MS;
    this.upstreamBodyTimeoutMs =
      Number.isFinite(options.upstreamBodyTimeoutMs) && options.upstreamBodyTimeoutMs >= 0
        ? Math.floor(options.upstreamBodyTimeoutMs)
        : DEFAULT_UPSTREAM_BODY_TIMEOUT_MS;
    this.preDoneDrainMs =
      Number.isFinite(options.preDoneDrainMs) && options.preDoneDrainMs >= 0
        ? Math.floor(options.preDoneDrainMs)
        : DEFAULT_PRE_DONE_DRAIN_MS;
    this.stateSnapshotPath =
      typeof options.stateSnapshotPath === 'string' && options.stateSnapshotPath.trim()
        ? path.resolve(options.stateSnapshotPath.trim())
        : null;
    this.snapshotDebounceMs =
      Number.isFinite(options.snapshotDebounceMs) && options.snapshotDebounceMs >= 0
        ? Math.floor(options.snapshotDebounceMs)
        : DEFAULT_SNAPSHOT_DEBOUNCE_MS;
    this._snapshotTimer = null;
    this._snapshotWriteInFlight = false;
    this._snapshotDirtyWhileWriting = false;
    this.tapes = new Map();
    this.globalSignedToolCallsById = new Map();
    this.globalSignedToolCallsByCallSig = new Map();
    this.stats = {
      requestsTotal: 0,
      tapesCreated: 0,
      tapesRestored: 0,
      signaturesRestored: 0,
      stateSnapshotsSaved: 0,
      degradedToolArchivesEmitted: 0,
      tapesEvicted: 0,
      rewindsDetected: 0,
      compactionsHandled: 0,
      softLineageCompactionsGrafted: 0,
      softLineageColdFallbacks: 0,
      softLineageFallbackFrozenSystemPreserved: 0,
      softLineageFallbackReasons: {},
      softLineageBareReasoningStripped: 0,
      straviaVaultedToolTurnsGrafted: 0,
      auxiliaryCompactionsBypassed: 0,
      modelSwitchesHandled: 0,
      toolModeSwitchesHandled: 0,
      midTopicWarnings: 0,
      midTopicBootstrapped: 0,
      errorBubblesFiltered: 0,
      trayDeltasCompacted: 0,
      trayDiaryEntriesDeduped: 0,
      trayDistantRecallsWoken: 0,
      trayNotFoundEchoesFiltered: 0,
      trayCharsSaved: 0,
      flowlockContinuations: 0,
      multimodalToolContinuations: 0,
      oneRingPrependsFolded: 0,
      silentToolsClosed: 0,
      flowlockCommentsShielded: 0,
      vcpTextToolEscapesHealed: 0,
      keepAlivePulsesSent: 0,
      preHeaderKeepAlivePulsesSent: 0,
      keepAliveFramesSent: 0,
      upstreamHeadersTimeouts: 0,
      upstreamBodyTimeouts: 0,
      turnsCommitted: 0,
      abortedOrFailedNotCommitted: 0,
      rejectReasons: {
        non200OrNonSse: 0,
        clientClosedBeforeDone: 0,
        upstreamHeadersTimeout: 0,
        upstreamBodyTimeout: 0,
        streamReadError: 0,
        sseError: 0,
        incompleteNoFinish: 0,
      },
      proxiedNonChatRequests: 0,
    };

    if (this.stateSnapshotPath) {
      this.loadStateSnapshotSync();
    }
  }

  probeStraviaEpoch() {
    if (this.straviaEpochProvider) {
      try {
        const val = this.straviaEpochProvider();
        return typeof val === 'string' && val.trim() ? val.trim() : null;
      } catch {
        return null;
      }
    }
    if (this.straviaEpochFile) {
      try {
        const st = fs.statSync(this.straviaEpochFile);
        const content = fs.readFileSync(this.straviaEpochFile, 'utf8').trim();
        return `file:${content || Math.floor(st.mtimeMs)}`;
      } catch {
        return null;
      }
    }
    if (process.platform === 'linux') {
      let isLocal = false;
      try {
        const u = new URL(this.upstreamUrl);
        const h = (u.hostname || '').toLowerCase();
        isLocal = h === '127.0.0.1' || h === 'localhost' || h === '::1' || h === '[::1]' || h === '0.0.0.0';
      } catch {
        isLocal = false;
      }
      if (isLocal) {
        return probeLocalLinuxStraviaEpoch(this.upstreamUrl);
      }
    }
    return `inproc:${this._instanceEpochId}`;
  }

  tryBuildSoftLineageCompactionPlan({
    requestedModel,
    prevTrack,
    topicScopedMsgs,
    userAnchors,
    oneRingHandoffBlock,
    currentSysJoined,
    latestTrayText,
    latestReminderBlock,
    latestOneRingNotice,
    pendingStats,
  }) {
    const currentEpoch = this.probeStraviaEpoch();
    if (!currentEpoch || !prevTrack.lastStraviaEpoch || currentEpoch !== prevTrack.lastStraviaEpoch) {
      return { ok: false, reason: 'stravia_epoch_mismatch' };
    }

    const now = this._now();
    if (
      !prevTrack.lastCommittedAt ||
      now - prevTrack.lastCommittedAt < 0 ||
      now - prevTrack.lastCommittedAt > this.softLineageMaxAgeMs
    ) {
      return { ok: false, reason: 'ttl_expired_12h' };
    }

    const lastCheckpointIdx = findLastContextCheckpointIndex(topicScopedMsgs);
    if (lastCheckpointIdx === -1) {
      return { ok: false, reason: 'missing_checkpoint_message' };
    }
    const prevAnchorFpSet = new Set(
      (prevTrack.anchorCheckpoints || []).map((cp) => cp?.fp).filter(Boolean)
    );
    let lastSeenAnchorFpAfterCheckpoint = null;
    for (let i = lastCheckpointIdx + 1; i < topicScopedMsgs.length; i++) {
      const m = topicScopedMsgs[i];
      if (!m || m.role === 'system' || m.role === 'developer') continue;
      if (
        m.role === 'user' &&
        !isTransientOneRingNotice(m) &&
        !isTransientTrayMessage(m) &&
        !isEphemeralReminderMessage(m) &&
        !isBackendTextToolPayloadUser(m) &&
        !isFrontendToolSummaryUser(m) &&
        !isNativeToolMediaAttachmentUser(m) &&
        !isEphemeralContinuationPrompt(m) &&
        !isDshCompactionEnginePrompt(m) &&
        !isDshDerivedStateMessage(m)
      ) {
        lastSeenAnchorFpAfterCheckpoint = computeAnchorFingerprint(m);
      } else if (m.role === 'assistant') {
        if (!lastSeenAnchorFpAfterCheckpoint || !prevAnchorFpSet.has(lastSeenAnchorFpAfterCheckpoint)) {
          return { ok: false, reason: 'unverified_foreign_assistant_tail' };
        }
      }
    }

    const graftedTrack = this.cloneTrack(prevTrack);
    graftedTrack.turnSeq = (prevTrack.turnSeq || 1) + 1;
    graftedTrack.committedMessages = [];
    graftedTrack.anchorCheckpoints = [];
    recordDshDerivedHashes(topicScopedMsgs, graftedTrack.seenDshDerivedHashes);

    const sysDiff = computeSystemDiff(
      graftedTrack.frozenSystemJoined,
      currentSysJoined,
      graftedTrack.seenSysHashes
    );
    const trayMetrics = {
      diaryEntriesDeduped: 0,
      distantRecallsWoken: 0,
      notFoundEchoesFiltered: 0,
      plainBlocksDeduped: 0,
      charsSaved: 0,
    };
    const trayBlock = extractNovelTrayDelta(
      latestTrayText,
      graftedTrack.seenTrayHashes,
      trayMetrics,
      { turnSeq: graftedTrack.turnSeq, seenRagMeta: graftedTrack.seenRagMeta }
    );

    const checkpointOutMsg = structuredClone(topicScopedMsgs[lastCheckpointIdx]);

    const trailingCont = findTrailingEphemeralContinuation(topicScopedMsgs);
    const prefixAdditions = [sysDiff, trayBlock, latestReminderBlock, latestOneRingNotice]
      .filter(Boolean)
      .join('\n\n');

    let tailUserOutMsgs;
    if (userAnchors.length >= 2) {
      const lastUser = structuredClone(userAnchors[userAnchors.length - 1].raw);
      if (prefixAdditions) {
        prependTextToUserMessage(lastUser, prefixAdditions);
      }
      tailUserOutMsgs = [lastUser];
      if (trailingCont) {
        tailUserOutMsgs.push(trailingCont);
      }
    } else if (trailingCont) {
      const contClone = structuredClone(trailingCont);
      if (prefixAdditions) {
        prependTextToUserMessage(contClone, prefixAdditions);
      }
      tailUserOutMsgs = [contClone];
    } else {
      const synthCont = {
        role: 'user',
        content: '[系统提示:] 请继承上方上下文压缩快照与近期对话脉络继续当前工作。',
      };
      if (prefixAdditions) {
        prependTextToUserMessage(synthCont, prefixAdditions);
      }
      tailUserOutMsgs = [synthCont];
    }

    // v1.3.11 Fix: Stravia SoftLineageIndex TailWindow (512KB) projects ONLY text/tool units,
    // NEVER inline Base64 audio/image blobs! Exempt current user turn's multimodal attachments
    // from the 380KB projected-text budget while still enforcing the 48MB raw HTTP wire ceiling.
    const fixedWireBytes = measureMessagesUtf8Bytes([checkpointOutMsg, ...tailUserOutMsgs]);
    if (fixedWireBytes > DEFAULT_SOFT_LINEAGE_MAX_WIRE_BYTES) {
      return { ok: false, reason: 'wire_payload_exceeds_48mb_ceiling' };
    }
    const fixedProjectedBytes = measureMessagesProjectedTextBytes([
      checkpointOutMsg,
      ...tailUserOutMsgs,
    ]);
    const remainingHotTailBytes = this.softLineageMaxPayloadBytes - fixedProjectedBytes;
    if (remainingHotTailBytes < STRAVIA_MIN_MATCH_BYTES) {
      return { ok: false, reason: 'payload_exceeds_380kb_ceiling' };
    }

    const hotTail = extractRetainedHotTailFromCommitted(prevTrack.committedMessages, {
      targetModel: requestedModel,
      minTokens: this.hotTailMinTokens,
      targetTokens: this.hotTailTargetTokens,
      maxTokens: this.hotTailMaxTokens,
      maxBytes: remainingHotTailBytes,
      trustStraviaVaultedToolMarkers: this.trustStraviaVaultedToolMarkers,
      signedToolCallsById: graftedTrack.signedToolCallsById,
      signedToolCallsByCallSig: graftedTrack.signedToolCallsByCallSig,
    });
    if (!hotTail.ok) {
      return { ok: false, reason: hotTail.reason };
    }

    // Deduplicate OneRing DB-prepended messages that are already verbatim in hotTail.messages
    if (oneRingHandoffBlock) {
      prependTextToUserMessage(checkpointOutMsg, oneRingHandoffBlock);
    }

    if (userAnchors.length > 2) {
      for (let k = 1; k < userAnchors.length - 1; k++) {
        if (!hotTail.anchorFps.has(userAnchors[k].fp) && !prevAnchorFpSet.has(userAnchors[k].fp)) {
          return { ok: false, reason: 'intermediate_anchor_not_in_retained_tail' };
        }
      }
    }

    const nonSysOutbound = [checkpointOutMsg, ...hotTail.messages, ...tailUserOutMsgs];
    const totalProjectedBytes = measureMessagesProjectedTextBytes(nonSysOutbound);
    if (totalProjectedBytes > this.softLineageMaxPayloadBytes) {
      return { ok: false, reason: 'payload_exceeds_380kb_ceiling' };
    }
    if (measureMessagesUtf8Bytes(nonSysOutbound) > DEFAULT_SOFT_LINEAGE_MAX_WIRE_BYTES) {
      return { ok: false, reason: 'wire_payload_exceeds_48mb_ceiling' };
    }

    if (trayBlock) pendingStats.hasTrayDelta = true;
    pendingStats.trayDiaryEntriesDeduped += trayMetrics.diaryEntriesDeduped;
    pendingStats.trayDistantRecallsWoken += trayMetrics.distantRecallsWoken;
    pendingStats.trayNotFoundEchoesFiltered += trayMetrics.notFoundEchoesFiltered;
    pendingStats.trayCharsSaved += trayMetrics.charsSaved;
    if (trailingCont) {
      pendingStats.isFlowlockContinuation = true;
    }

    const outboundMessages = [
      ...structuredClone(graftedTrack.frozenSystemMessages),
      ...nonSysOutbound,
    ];
    return {
      ok: true,
      graftedTrack,
      outboundMessages,
      bareReasoningStrippedCount: hotTail.bareReasoningStrippedCount,
      straviaVaultedToolTurnsCount: hotTail.straviaVaultedToolTurnsCount || 0,
      hotTailBytes: hotTail.bytes,
      hotTailTokens: hotTail.tokens,
    };
  }

  rememberGlobalSignedToolCall(tc) {
    if (!tc?.extra_content?.google?.thought_signature) return;
    const cloned = structuredClone(tc);
    if (tc.id) {
      if (this.globalSignedToolCallsById.has(tc.id)) {
        this.globalSignedToolCallsById.delete(tc.id);
      }
      this.globalSignedToolCallsById.set(tc.id, cloned);
      while (this.globalSignedToolCallsById.size > DEFAULT_GLOBAL_SIG_CACHE_MAX) {
        const oldest = this.globalSignedToolCallsById.keys().next().value;
        if (oldest === undefined) break;
        this.globalSignedToolCallsById.delete(oldest);
      }
    }
    const sigKey = computeToolCallSigKey(tc);
    if (sigKey) {
      if (this.globalSignedToolCallsByCallSig.has(sigKey)) {
        this.globalSignedToolCallsByCallSig.delete(sigKey);
      }
      this.globalSignedToolCallsByCallSig.set(sigKey, cloned);
      while (this.globalSignedToolCallsByCallSig.size > DEFAULT_GLOBAL_SIG_CACHE_MAX) {
        const oldest = this.globalSignedToolCallsByCallSig.keys().next().value;
        if (oldest === undefined) break;
        this.globalSignedToolCallsByCallSig.delete(oldest);
      }
    }
  }

  harvestSignedToolCallsFromMessages(messages) {
    if (!Array.isArray(messages)) return;
    for (const m of messages) {
      if (!m || m.role !== 'assistant' || !Array.isArray(m.tool_calls)) continue;
      for (const tc of m.tool_calls) {
        if (tc?.extra_content?.google?.thought_signature) {
          this.rememberGlobalSignedToolCall(tc);
        }
      }
    }
  }

  serializeStateSnapshot() {
    const serializedTapes = [];
    for (const [topicKey, sess] of this.tapes.entries()) {
      const tracksArr = [];
      if (sess.modelTracks instanceof Map) {
        for (const [mKey, tVal] of sess.modelTracks.entries()) {
          tracksArr.push([
            mKey,
            {
              model: tVal.model,
              frozenSystemMessages: tVal.frozenSystemMessages || [],
              frozenSystemJoined: tVal.frozenSystemJoined || '',
              frozenControls: tVal.frozenControls || {},
              turnSeq: tVal.turnSeq || 0,
              seenTrayHashes: [...(tVal.seenTrayHashes || [])],
              seenRagMeta: tVal.seenRagMeta instanceof Map ? [...tVal.seenRagMeta.entries()] : [],
              seenSysHashes: [...(tVal.seenSysHashes || [])],
              seenDshDerivedHashes: [...(tVal.seenDshDerivedHashes || [])],
              signedToolCallsById:
                tVal.signedToolCallsById instanceof Map ? [...tVal.signedToolCallsById.entries()] : [],
              signedToolCallsByCallSig:
                tVal.signedToolCallsByCallSig instanceof Map
                  ? [...tVal.signedToolCallsByCallSig.entries()]
                  : [],
              committedMessages: tVal.committedMessages || [],
              anchorCheckpoints: tVal.anchorCheckpoints || [],
              lastCommittedAt: tVal.lastCommittedAt || 0,
              lastStraviaEpoch: tVal.lastStraviaEpoch || null,
            },
          ]);
        }
      }
      serializedTapes.push([
        topicKey,
        {
          topicKey: sess.topicKey,
          activeModel: sess.activeModel,
          modelTracks: tracksArr,
          canonicalCompletedByAnchor:
            sess.canonicalCompletedByAnchor instanceof Map
              ? [...sess.canonicalCompletedByAnchor.entries()]
              : [],
          committedMessages: sess.committedMessages || [],
          anchorCheckpoints: sess.anchorCheckpoints || [],
          updatedAt: sess.updatedAt || this._now(),
        },
      ]);
    }
    return {
      schemaVersion: 1,
      guardVersion: GUARD_VERSION,
      savedAt: this._now(),
      globalSignedById: [...this.globalSignedToolCallsById.entries()],
      globalSignedByCallSig: [...this.globalSignedToolCallsByCallSig.entries()],
      tapes: serializedTapes,
    };
  }

  loadStateSnapshotSync() {
    if (!this.stateSnapshotPath) return false;
    try {
      if (!fs.existsSync(this.stateSnapshotPath)) return false;
      const raw = fs.readFileSync(this.stateSnapshotPath, 'utf8');
      if (!raw || !raw.trim()) return false;
      const parsed = JSON.parse(raw);
      if (!parsed || parsed.schemaVersion !== 1) return false;

      let restoredSigs = 0;
      if (Array.isArray(parsed.globalSignedById)) {
        for (const [k, v] of parsed.globalSignedById) {
          if (k && v?.extra_content?.google?.thought_signature) {
            this.globalSignedToolCallsById.set(k, v);
            restoredSigs++;
          }
        }
      }
      if (Array.isArray(parsed.globalSignedByCallSig)) {
        for (const [k, v] of parsed.globalSignedByCallSig) {
          if (k && v?.extra_content?.google?.thought_signature) {
            this.globalSignedToolCallsByCallSig.set(k, v);
          }
        }
      }

      const now = this._now();
      let restoredTapes = 0;
      if (Array.isArray(parsed.tapes)) {
        for (const entry of parsed.tapes) {
          if (!Array.isArray(entry) || entry.length < 2) continue;
          const [topicKey, s] = entry;
          if (!topicKey || !s || now - (s.updatedAt || 0) > this.tapeTtlMs) continue;
          const modelTracks = new Map();
          if (Array.isArray(s.modelTracks)) {
            for (const [mKey, rt] of s.modelTracks) {
              if (!mKey || !rt) continue;
              const byId = new Map(Array.isArray(rt.signedToolCallsById) ? rt.signedToolCallsById : []);
              const bySig = new Map(
                Array.isArray(rt.signedToolCallsByCallSig) ? rt.signedToolCallsByCallSig : []
              );
              for (const tc of byId.values()) {
                if (tc?.extra_content?.google?.thought_signature && !this.globalSignedToolCallsById.has(tc.id)) {
                  this.rememberGlobalSignedToolCall(tc);
                  restoredSigs++;
                }
              }
              modelTracks.set(mKey, {
                model: rt.model || mKey,
                frozenSystemMessages: Array.isArray(rt.frozenSystemMessages) ? rt.frozenSystemMessages : [],
                frozenSystemJoined: String(rt.frozenSystemJoined || ''),
                frozenControls: rt.frozenControls || {},
                turnSeq: Number(rt.turnSeq || 0),
                seenTrayHashes: new Set(Array.isArray(rt.seenTrayHashes) ? rt.seenTrayHashes : []),
                seenRagMeta: new Map(Array.isArray(rt.seenRagMeta) ? rt.seenRagMeta : []),
                seenSysHashes: new Set(Array.isArray(rt.seenSysHashes) ? rt.seenSysHashes : []),
                seenDshDerivedHashes: new Set(
                  Array.isArray(rt.seenDshDerivedHashes) ? rt.seenDshDerivedHashes : []
                ),
                signedToolCallsById: byId,
                signedToolCallsByCallSig: bySig,
                committedMessages: Array.isArray(rt.committedMessages) ? rt.committedMessages : [],
                anchorCheckpoints: Array.isArray(rt.anchorCheckpoints) ? rt.anchorCheckpoints : [],
                lastCommittedAt: Number(rt.lastCommittedAt || 0),
                lastStraviaEpoch: typeof rt.lastStraviaEpoch === 'string' ? rt.lastStraviaEpoch : null,
              });
            }
          }
          this.tapes.set(topicKey, {
            topicKey: s.topicKey || topicKey,
            activeModel: s.activeModel || 'default',
            modelTracks,
            canonicalCompletedByAnchor: new Map(
              Array.isArray(s.canonicalCompletedByAnchor) ? s.canonicalCompletedByAnchor : []
            ),
            committedMessages: Array.isArray(s.committedMessages) ? s.committedMessages : [],
            anchorCheckpoints: Array.isArray(s.anchorCheckpoints) ? s.anchorCheckpoints : [],
            updatedAt: s.updatedAt || now,
          });
          restoredTapes++;
        }
      }
      this.pruneExpiredAndExcessTapes(now);
      this.stats.tapesRestored += restoredTapes;
      this.stats.signaturesRestored += restoredSigs;
      return true;
    } catch {
      return false;
    }
  }

  flushStateSnapshotSync() {
    if (this._snapshotTimer) {
      clearTimeout(this._snapshotTimer);
      this._snapshotTimer = null;
    }
    if (!this.stateSnapshotPath) return false;
    try {
      const dir = path.dirname(this.stateSnapshotPath);
      fs.mkdirSync(dir, { recursive: true });
      const payload = JSON.stringify(this.serializeStateSnapshot());
      const tmpPath = `${this.stateSnapshotPath}.tmp.${process.pid}.${Date.now()}`;
      fs.writeFileSync(tmpPath, payload, 'utf8');
      try {
        fs.renameSync(tmpPath, this.stateSnapshotPath);
      } catch {
        fs.writeFileSync(this.stateSnapshotPath, payload, 'utf8');
        try {
          fs.unlinkSync(tmpPath);
        } catch {}
      }
      this.stats.stateSnapshotsSaved++;
      return true;
    } catch {
      return false;
    }
  }

  scheduleStateSnapshotSave() {
    if (!this.stateSnapshotPath) return;
    if (this._snapshotTimer) return;
    if (this.snapshotDebounceMs === 0) {
      this.flushStateSnapshotSync();
      return;
    }
    this._snapshotTimer = setTimeout(async () => {
      this._snapshotTimer = null;
      if (this._snapshotWriteInFlight) {
        this._snapshotDirtyWhileWriting = true;
        return;
      }
      this._snapshotWriteInFlight = true;
      try {
        const dir = path.dirname(this.stateSnapshotPath);
        await fs.promises.mkdir(dir, { recursive: true });
        const payload = JSON.stringify(this.serializeStateSnapshot());
        const tmpPath = `${this.stateSnapshotPath}.tmp.${process.pid}.${Date.now()}`;
        await fs.promises.writeFile(tmpPath, payload, 'utf8');
        try {
          await fs.promises.rename(tmpPath, this.stateSnapshotPath);
        } catch {
          await fs.promises.writeFile(this.stateSnapshotPath, payload, 'utf8');
          await fs.promises.unlink(tmpPath).catch(() => {});
        }
        this.stats.stateSnapshotsSaved++;
      } catch {
        // Non-fatal background snapshot failure
      } finally {
        this._snapshotWriteInFlight = false;
        if (this._snapshotDirtyWhileWriting) {
          this._snapshotDirtyWhileWriting = false;
          this.scheduleStateSnapshotSave();
        }
      }
    }, this.snapshotDebounceMs);
    if (typeof this._snapshotTimer.unref === 'function') {
      this._snapshotTimer.unref();
    }
  }

  pruneExpiredAndExcessTapes(now = this._now()) {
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

  touchTape(topicKey, sessionState) {
    sessionState.updatedAt = this._now();
    if (this.tapes.has(topicKey)) {
      this.tapes.delete(topicKey);
    }
    this.tapes.set(topicKey, sessionState);
    this.pruneExpiredAndExcessTapes(sessionState.updatedAt);
  }

  cloneTrack(track) {
    if (!track) return null;
    return {
      model: track.model,
      frozenSystemMessages: structuredClone(track.frozenSystemMessages),
      frozenSystemJoined: track.frozenSystemJoined,
      frozenControls: structuredClone(track.frozenControls),
      turnSeq: track.turnSeq || 0,
      seenTrayHashes: new Set(track.seenTrayHashes),
      seenRagMeta: new Map(
        track.seenRagMeta
          ? [...track.seenRagMeta.entries()].map(([k, v]) => [k, structuredClone(v)])
          : []
      ),
      seenSysHashes: new Set(track.seenSysHashes),
      seenDshDerivedHashes: new Set(track.seenDshDerivedHashes || []),
      signedToolCallsById: new Map(
        track.signedToolCallsById
          ? [...track.signedToolCallsById.entries()].map(([k, v]) => [k, structuredClone(v)])
          : []
      ),
      signedToolCallsByCallSig: new Map(
        track.signedToolCallsByCallSig
          ? [...track.signedToolCallsByCallSig.entries()].map(([k, v]) => [k, structuredClone(v)])
          : []
      ),
      committedMessages: structuredClone(track.committedMessages),
      anchorCheckpoints: structuredClone(track.anchorCheckpoints),
      lastCommittedAt: track.lastCommittedAt || 0,
      lastStraviaEpoch: track.lastStraviaEpoch || null,
    };
  }

  cloneSession(existing) {
    if (!existing) return null;
    const modelTracks = new Map();
    if (existing.modelTracks instanceof Map) {
      for (const [mKey, tVal] of existing.modelTracks.entries()) {
        modelTracks.set(mKey, this.cloneTrack(tVal));
      }
    }
    return {
      topicKey: existing.topicKey,
      activeModel: existing.activeModel,
      modelTracks,
      canonicalCompletedByAnchor: new Map(
        existing.canonicalCompletedByAnchor
          ? [...existing.canonicalCompletedByAnchor.entries()].map(([k, v]) => [k, structuredClone(v)])
          : []
      ),
      committedMessages: structuredClone(existing.committedMessages || []),
      anchorCheckpoints: structuredClone(existing.anchorCheckpoints || []),
      updatedAt: existing.updatedAt,
    };
  }

  normalizeOutboundRequest(body, authHeader = '', reqHeaders = {}) {
    this.stats.requestsTotal++;
    this.pruneExpiredAndExcessTapes();

    const requestedModel = String(body?.model || 'default').trim();
    const topicKey = deriveTopicKey(body, authHeader, reqHeaders);
    const msgs = Array.isArray(body?.messages) ? body.messages : [];
    this.harvestSignedToolCallsFromMessages(msgs);
    const incomingSysMsgs = collectSystemMessages(msgs);
    const currentSysJoined = joinSystemText(incomingSysMsgs);
    const trayMsgs = msgs.filter(isTransientTrayMessage);
    const latestTrayText = trayMsgs.map((m) => extractTextFromContent(m.content)).join('\n\n');
    const ephemeralReminderMsgs = msgs.filter(isEphemeralReminderMessage);
    const latestReminderBlock = ephemeralReminderMsgs
      .map((m) => extractTextFromContent(m.content).trim())
      .filter(Boolean)
      .join('\n\n');
    const oneRingTailNotices = msgs.filter(isTransientOneRingNotice);
    const latestOneRingNotice =
      oneRingTailNotices.length > 0
        ? extractTextFromContent(oneRingTailNotices[oneRingTailNotices.length - 1].content).trim()
        : '';

    const lastNonTransientMsg = [...msgs]
      .reverse()
      .find(
        (m) =>
          m &&
          !isTransientOneRingNotice(m) &&
          !isTransientTrayMessage(m) &&
          !isEphemeralReminderMessage(m)
      );
    const isDshAuxCompaction = Boolean(
      lastNonTransientMsg && isDshCompactionEnginePrompt(lastNonTransientMsg)
    );
    const isVcpBackendAuxCompaction = isVcpBackendCompactionPrompt(currentSysJoined);
    const isAuxiliaryCompaction = isDshAuxCompaction || isVcpBackendAuxCompaction;

    const existingSessionForAnchors = this.tapes.get(topicKey) || null;
    const existingTrackForAnchors = existingSessionForAnchors?.modelTracks?.get?.(requestedModel) || null;
    let committedPostCheckpointAnchorFps = null;
    if (existingTrackForAnchors && Array.isArray(existingTrackForAnchors.anchorCheckpoints)) {
      const hasCommittedCheckpoint =
        existingTrackForAnchors.committedMessages?.some?.((m) => isContextCheckpointMessage(m)) || false;
      if (hasCommittedCheckpoint && existingTrackForAnchors.anchorCheckpoints.length > 1) {
        committedPostCheckpointAnchorFps = new Set(
          existingTrackForAnchors.anchorCheckpoints
            .slice(1)
            .map((cp) => cp?.fp)
            .filter(Boolean)
        );
      }
    }
    const userAnchors = extractDurableUserAnchors(msgs, committedPostCheckpointAnchorFps);

    const trailingTools = [];
    for (let i = msgs.length - 1; i >= 0; i--) {
      const m = msgs[i];
      if (
        m &&
        (m.role === 'tool' ||
          isBackendTextToolPayloadUser(m) ||
          isNativeToolMediaAttachmentUser(m) ||
          isEphemeralReminderMessage(m) ||
          (isDshDerivedStateMessage(m) && !isDshRetiredPlaceholder(m)))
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
    const isToolLoopContinuation = !isAuxiliaryCompaction && trailingTools.length > 0;
    const hasMultimodalToolMedia =
      isToolLoopContinuation && trailingTools.some((m) => isNativeToolMediaAttachmentUser(m));

    const existingSession = this.tapes.get(topicKey) || null;
    let stagedSession = this.cloneSession(existingSession);
    const isNewSession = !stagedSession;
    const isModelSwitch = Boolean(
      stagedSession && stagedSession.activeModel && stagedSession.activeModel !== requestedModel
    );

    if (!stagedSession) {
      stagedSession = {
        topicKey,
        activeModel: requestedModel,
        modelTracks: new Map(),
        canonicalCompletedByAnchor: new Map(),
        committedMessages: [],
        anchorCheckpoints: [],
        updatedAt: Date.now(),
      };
    }

    let workingTrack = stagedSession.modelTracks.get(requestedModel) || null;
    const incomingToolsFp = computeToolsControlFingerprint(body);

    const pendingStats = {
      isNewTape: isNewSession,
      isRewind: false,
      isCompactionReanchor: false,
      isSoftLineageCompactionGrafted: false,
      isSoftLineageColdFallback: false,
      isFallbackFrozenSystemPreserved: false,
      bareReasoningStripped: 0,
      straviaVaultedToolTurnsGrafted: 0,
      softLineageFallbackReason: null,
      isModelSwitch,
      isToolModeSwitch: false,
      isMidTopicBootstrap: false,
      isMidTopicWarn: false,
      hasTrayDelta: false,
      trayDiaryEntriesDeduped: 0,
      trayDistantRecallsWoken: 0,
      trayNotFoundEchoesFiltered: 0,
      trayCharsSaved: 0,
      errorBubblesFiltered: 0,
      isFlowlockContinuation: false,
      isMultimodalToolContinuation: hasMultimodalToolMedia,
      oneRingPrependsFolded: 0,
      danglingToolsClosed: 0,
    };

    if (isAuxiliaryCompaction) {
      let auxMessages;
      const borrowExistingTrack = Boolean(
        isDshAuxCompaction &&
          !isVcpBackendAuxCompaction &&
          workingTrack &&
          workingTrack.committedMessages.length > 0
      );
      if (borrowExistingTrack) {
        auxMessages = [
          ...structuredClone(workingTrack.committedMessages),
          structuredClone(lastNonTransientMsg),
        ];
      } else {
        const nonSys = msgs.filter(
          (m) =>
            m &&
            m.role !== 'system' &&
            m.role !== 'developer' &&
            !isTransientTrayMessage(m) &&
            !isEphemeralReminderMessage(m) &&
            !isTransientOneRingNotice(m)
        );
        auxMessages = [
          ...structuredClone(incomingSysMsgs),
          ...sanitizeMessagesForTargetModel(nonSys, requestedModel, {
            stripSignatures: true,
            stripCrossModelReasoning: true,
            allowUnsignedToolHistory: this.allowUnsignedToolHistory,
          }),
        ];
      }
      const tempTrack = borrowExistingTrack
        ? workingTrack
        : {
            model: requestedModel,
            frozenControls: {
              temperature: body.temperature,
              top_p: body.top_p,
              reasoning_effort: body.reasoning_effort,
              tools: body.tools ? structuredClone(body.tools) : undefined,
              tool_choice: body.tool_choice ? structuredClone(body.tool_choice) : undefined,
              toolsFp: incomingToolsFp,
            },
          };
      return {
        topicKey,
        requestedModel,
        stagedSession,
        stagedTrack: borrowExistingTrack ? workingTrack : null,
        pendingStats,
        userAnchors,
        isToolLoopContinuation: false,
        doNotCommit: true,
        outboundBody: this.buildOutboundBody(body, tempTrack, auxMessages),
      };
    }

    let prevTrackBeforeCompaction = null;

    if (workingTrack && !isToolLoopContinuation) {
      let commonAnchors = 0;
      const maxCheck = Math.min(workingTrack.anchorCheckpoints.length, userAnchors.length);
      while (
        commonAnchors < maxCheck &&
        workingTrack.anchorCheckpoints[commonAnchors].fp === userAnchors[commonAnchors].fp
      ) {
        commonAnchors++;
      }

      if (commonAnchors < workingTrack.anchorCheckpoints.length) {
        const divergedIncoming = userAnchors[commonAnchors]?.raw;
        const isCompaction = Boolean(divergedIncoming && isContextCheckpointMessage(divergedIncoming));
        if (isCompaction) {
          pendingStats.isCompactionReanchor = true;
          prevTrackBeforeCompaction = workingTrack;
          if (
            prevTrackBeforeCompaction?.frozenControls?.toolsFp &&
            prevTrackBeforeCompaction.frozenControls.toolsFp !== incomingToolsFp
          ) {
            pendingStats.isToolModeSwitch = true;
          }
          workingTrack = null;
          stagedSession.modelTracks.clear();
          stagedSession.canonicalCompletedByAnchor.clear();
        } else {
          pendingStats.isRewind = true;
          const targetCp = commonAnchors > 0 ? workingTrack.anchorCheckpoints[commonAnchors - 1] : null;
          if (!targetCp || targetCp.committedEndIndex === 0) {
            workingTrack = null;
            stagedSession.modelTracks.delete(requestedModel);
          } else {
            workingTrack.committedMessages = workingTrack.committedMessages.slice(0, targetCp.committedEndIndex);
            const keptCheckpoints = workingTrack.anchorCheckpoints.slice(0, commonAnchors);
            while (
              keptCheckpoints.length > 0 &&
              keptCheckpoints[keptCheckpoints.length - 1].foldedIntoNext
            ) {
              keptCheckpoints.pop();
            }
            workingTrack.anchorCheckpoints = keptCheckpoints;
          }
        }
      }

      if (
        workingTrack &&
        workingTrack.committedMessages.length > 0 &&
        workingTrack.frozenControls?.toolsFp &&
        workingTrack.frozenControls.toolsFp !== incomingToolsFp
      ) {
        pendingStats.isToolModeSwitch = true;
        stagedSession.modelTracks.delete(requestedModel);
        workingTrack = null;
      }
    }

    if (!workingTrack) {
      const lastCheckpointIdxForScope = findLastContextCheckpointIndex(msgs);
      const convStartIdx = findOneRingPrependBoundary(msgs, committedPostCheckpointAnchorFps);
      const oneRingPrependMsgs = [];
      const topicScopedMsgs = [];
      for (let i = 0; i < msgs.length; i++) {
        const m = msgs[i];
        if (!m) continue;
        const isBeforePrependBoundary =
          (lastCheckpointIdxForScope > 0 && i < lastCheckpointIdxForScope) ||
          (convStartIdx > 0 && i < convStartIdx && i !== lastCheckpointIdxForScope);
        if (
          isBeforePrependBoundary &&
          m.role !== 'system' &&
          m.role !== 'developer' &&
          !isTransientTrayMessage(m) &&
          !isEphemeralReminderMessage(m) &&
          !isTransientOneRingNotice(m)
        ) {
          oneRingPrependMsgs.push(m);
          continue;
        }
        topicScopedMsgs.push(m);
      }
      const oneRingHandoffBlock =
        oneRingPrependMsgs.length > 0
          ? `<onering_prior_context>\n${oneRingPrependMsgs
              .map((m) => `[${String(m.role).toUpperCase()}]: ${extractTextFromContent(m.content)}`)
              .join('\n---\n')}\n</onering_prior_context>`
          : '';
      if (oneRingPrependMsgs.length > 0) {
        pendingStats.oneRingPrependsFolded = oneRingPrependMsgs.length;
      }

      if (pendingStats.isCompactionReanchor) {
        if (
          this.softLineageCompaction &&
          prevTrackBeforeCompaction &&
          !isModelSwitch &&
          !pendingStats.isToolModeSwitch &&
          !isToolLoopContinuation
        ) {
          const softPlan = this.tryBuildSoftLineageCompactionPlan({
            requestedModel,
            prevTrack: prevTrackBeforeCompaction,
            topicScopedMsgs,
            userAnchors,
            oneRingHandoffBlock,
            currentSysJoined,
            latestTrayText,
            latestReminderBlock,
            latestOneRingNotice,
            pendingStats,
          });
          if (softPlan.ok) {
            pendingStats.isSoftLineageCompactionGrafted = true;
            pendingStats.bareReasoningStripped = softPlan.bareReasoningStrippedCount;
            pendingStats.straviaVaultedToolTurnsGrafted = softPlan.straviaVaultedToolTurnsCount || 0;
            return {
              topicKey,
              requestedModel,
              stagedSession,
              stagedTrack: softPlan.graftedTrack,
              pendingStats,
              userAnchors,
              foldedAllPriorAnchors: userAnchors.length > 1,
              foldedBridgeAnchorCount: 0,
              preTurnCommittedLen: 0,
              isToolLoopContinuation: false,
              doNotCommit: false,
              outboundBody: this.buildOutboundBody(body, softPlan.graftedTrack, softPlan.outboundMessages),
            };
          }
          pendingStats.isSoftLineageColdFallback = true;
          pendingStats.softLineageFallbackReason = softPlan.reason;
        } else {
          pendingStats.isSoftLineageColdFallback = true;
          pendingStats.softLineageFallbackReason = 'compaction_cold_policy';
        }
      }

      const hasPriorHistory = topicScopedMsgs.some(
        (m) => m && (m.role === 'assistant' || m.role === 'tool')
      );
      const canInheritFrozenFromCompaction = Boolean(
        this.preserveFrozenSystemOnFallback &&
          pendingStats.isCompactionReanchor &&
          prevTrackBeforeCompaction &&
          !isModelSwitch &&
          !pendingStats.isToolModeSwitch &&
          Array.isArray(prevTrackBeforeCompaction.frozenSystemMessages) &&
          prevTrackBeforeCompaction.frozenSystemMessages.length > 0
      );
      if (canInheritFrozenFromCompaction) {
        pendingStats.isFallbackFrozenSystemPreserved = true;
      }

      workingTrack = {
        model: requestedModel,
        frozenSystemMessages: canInheritFrozenFromCompaction
          ? structuredClone(prevTrackBeforeCompaction.frozenSystemMessages)
          : incomingSysMsgs,
        frozenSystemJoined: canInheritFrozenFromCompaction
          ? prevTrackBeforeCompaction.frozenSystemJoined
          : currentSysJoined,
        frozenControls: canInheritFrozenFromCompaction
          ? structuredClone(prevTrackBeforeCompaction.frozenControls)
          : {
              temperature: body.temperature,
              top_p: body.top_p,
              reasoning_effort: body.reasoning_effort,
              tools: body.tools ? structuredClone(body.tools) : undefined,
              tool_choice: body.tool_choice ? structuredClone(body.tool_choice) : undefined,
              toolsFp: incomingToolsFp,
            },
        turnSeq: canInheritFrozenFromCompaction ? (prevTrackBeforeCompaction.turnSeq || 1) + 1 : 1,
        seenTrayHashes: new Set(),
        seenRagMeta: new Map(),
        seenSysHashes: new Set(),
        seenDshDerivedHashes: new Set(),
        signedToolCallsById: new Map(this.globalSignedToolCallsById),
        signedToolCallsByCallSig: new Map(this.globalSignedToolCallsByCallSig),
        committedMessages: [],
        anchorCheckpoints: [],
        lastCommittedAt: 0,
        lastStraviaEpoch: canInheritFrozenFromCompaction
          ? prevTrackBeforeCompaction.lastStraviaEpoch || null
          : null,
      };
      recordDshDerivedHashes(topicScopedMsgs, workingTrack.seenDshDerivedHashes);
      const fallbackSysDiff = canInheritFrozenFromCompaction
        ? computeSystemDiff(
            workingTrack.frozenSystemJoined,
            currentSysJoined,
            workingTrack.seenSysHashes
          )
        : '';

      const outboundMessages = [];
      if (workingTrack.frozenSystemMessages.length > 0) {
        outboundMessages.push(...structuredClone(workingTrack.frozenSystemMessages));
      }

      const shouldBootstrapFresh =
        (hasPriorHistory || pendingStats.isSoftLineageColdFallback) &&
        !isToolLoopContinuation &&
        (isModelSwitch ||
          pendingStats.isToolModeSwitch ||
          (pendingStats.isCompactionReanchor && !this.allowUnsignedToolHistory) ||
          this.midTopicPolicy === 'bootstrap_fresh_context');
      if (shouldBootstrapFresh) {
        if (!isModelSwitch && !pendingStats.isToolModeSwitch && !pendingStats.isCompactionReanchor) {
          pendingStats.isMidTopicBootstrap = true;
        }
        const nonSysDurable = topicScopedMsgs.filter(
          (m) =>
            m &&
            m.role !== 'system' &&
            m.role !== 'developer' &&
            !isTransientTrayMessage(m) &&
            !isEphemeralReminderMessage(m) &&
            !isTransientOneRingNotice(m) &&
            !isDshRetiredPlaceholder(m)
        );
        const trailingCont = findTrailingEphemeralContinuation(topicScopedMsgs);
        const transcript = formatHandoffTranscript(nonSysDurable.slice(0, -1), pendingStats);
        const trayMetrics = { diaryEntriesDeduped: 0, distantRecallsWoken: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const trayBlock = extractNovelTrayDelta(
          latestTrayText,
          workingTrack.seenTrayHashes,
          trayMetrics,
          { turnSeq: workingTrack.turnSeq, seenRagMeta: workingTrack.seenRagMeta }
        );
        if (trayBlock) pendingStats.hasTrayDelta = true;
        pendingStats.trayDiaryEntriesDeduped += trayMetrics.diaryEntriesDeduped;
        pendingStats.trayDistantRecallsWoken += trayMetrics.distantRecallsWoken;
        pendingStats.trayNotFoundEchoesFiltered += trayMetrics.notFoundEchoesFiltered;
        pendingStats.trayCharsSaved += trayMetrics.charsSaved;

        let lastUserRaw;
        if (trailingCont) {
          pendingStats.isFlowlockContinuation = true;
          lastUserRaw = trailingCont;
        } else if (userAnchors[userAnchors.length - 1]?.raw) {
          lastUserRaw = structuredClone(userAnchors[userAnchors.length - 1].raw);
        } else {
          lastUserRaw = { role: 'user', content: '' };
        }
        const handoffPrefix = [
          oneRingHandoffBlock,
          fallbackSysDiff,
          transcript ? `<prior_context_handoff>\n${transcript}\n</prior_context_handoff>` : '',
          trayBlock,
          latestReminderBlock,
          latestOneRingNotice,
        ]
          .filter(Boolean)
          .join('\n\n');
        prependTextToUserMessage(lastUserRaw, handoffPrefix);
        outboundMessages.push(lastUserRaw);
      } else {
        if (hasPriorHistory && !isModelSwitch && !pendingStats.isCompactionReanchor) {
          pendingStats.isMidTopicWarn = true;
        }
        const nonSysNoTray = topicScopedMsgs.filter(
          (m) =>
            m &&
            m.role !== 'system' &&
            m.role !== 'developer' &&
            !isTransientTrayMessage(m) &&
            !isEphemeralReminderMessage(m) &&
            !isTransientOneRingNotice(m) &&
            !isDshRetiredPlaceholder(m)
        );
        const sanitizedHistory = sanitizeMessagesForTargetModel(nonSysNoTray, requestedModel, {
          stripSignatures: isModelSwitch || hasPriorHistory,
          stripCrossModelReasoning: isModelSwitch,
          signedToolCallsById: workingTrack.signedToolCallsById,
          signedToolCallsByCallSig: workingTrack.signedToolCallsByCallSig,
          allowUnsignedToolHistory: this.allowUnsignedToolHistory,
        });
        const trayMetrics = { diaryEntriesDeduped: 0, distantRecallsWoken: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const trayBlock = extractNovelTrayDelta(
          latestTrayText,
          workingTrack.seenTrayHashes,
          trayMetrics,
          { turnSeq: workingTrack.turnSeq, seenRagMeta: workingTrack.seenRagMeta }
        );
        if (trayBlock) pendingStats.hasTrayDelta = true;
        pendingStats.trayDiaryEntriesDeduped += trayMetrics.diaryEntriesDeduped;
        pendingStats.trayDistantRecallsWoken += trayMetrics.distantRecallsWoken;
        pendingStats.trayNotFoundEchoesFiltered += trayMetrics.notFoundEchoesFiltered;
        pendingStats.trayCharsSaved += trayMetrics.charsSaved;
        const latestTurnAdditions = [fallbackSysDiff, trayBlock, latestReminderBlock, latestOneRingNotice]
          .filter(Boolean)
          .join('\n\n');

        const archiveBlocksCount = sanitizedHistory.filter(isArchivedToolExecutionUser).length;
        if (archiveBlocksCount > 0) {
          pendingStats.degradedToolArchives = archiveBlocksCount;
        }
        if (sanitizedHistory.length > 0 && (oneRingHandoffBlock || latestTurnAdditions)) {
          const isPrimaryUserMsg = (m) =>
            m.role === 'user' &&
            !isContextCheckpointMessage(m) &&
            !isBackendTextToolPayloadUser(m) &&
            !isNativeToolMediaAttachmentUser(m) &&
            !isArchivedToolExecutionUser(m);

          let firstUserIdx = sanitizedHistory.findIndex(isPrimaryUserMsg);
          if (firstUserIdx === -1) firstUserIdx = sanitizedHistory.findIndex((m) => m.role === 'user');

          let lastUserIdx = -1;
          for (let i = sanitizedHistory.length - 1; i >= 0; i--) {
            if (isPrimaryUserMsg(sanitizedHistory[i])) {
              lastUserIdx = i;
              break;
            }
          }
          if (lastUserIdx === -1) {
            for (let i = sanitizedHistory.length - 1; i >= 0; i--) {
              if (sanitizedHistory[i].role === 'user') {
                lastUserIdx = i;
                break;
              }
            }
          }

          if (oneRingHandoffBlock && latestTurnAdditions && firstUserIdx !== -1 && firstUserIdx === lastUserIdx) {
            prependTextToUserMessage(
              sanitizedHistory[firstUserIdx],
              `${oneRingHandoffBlock}\n\n${latestTurnAdditions}`
            );
          } else {
            if (oneRingHandoffBlock && firstUserIdx !== -1) {
              prependTextToUserMessage(sanitizedHistory[firstUserIdx], oneRingHandoffBlock);
            }
            if (latestTurnAdditions && lastUserIdx !== -1) {
              prependTextToUserMessage(sanitizedHistory[lastUserIdx], latestTurnAdditions);
            }
          }
        }
        outboundMessages.push(...sanitizedHistory);
      }

      return {
        topicKey,
        requestedModel,
        stagedSession,
        stagedTrack: workingTrack,
        pendingStats,
        userAnchors,
        foldedAllPriorAnchors: shouldBootstrapFresh,
        foldedBridgeAnchorCount: 0,
        preTurnCommittedLen: 0,
        isToolLoopContinuation,
        doNotCommit: false,
        outboundBody: this.buildOutboundBody(body, workingTrack, outboundMessages),
      };
    }

    if (isToolLoopContinuation) {
      for (const m of trailingTools) {
        if (isDshDerivedStateMessage(m)) {
          const txt = extractTextFromContent(m.content).trim();
          if (txt) workingTrack.seenDshDerivedHashes.add(sha16(txt));
        }
      }
      const tailAssistant = workingTrack.committedMessages[workingTrack.committedMessages.length - 1];
      const expectedNativeIds = new Set(
        Array.isArray(tailAssistant?.tool_calls)
          ? tailAssistant.tool_calls.map((tc) => tc?.id).filter(Boolean)
          : []
      );
      const adaptedTrailing = [];
      for (const tm of trailingTools) {
        if (tm.role === 'tool' && !expectedNativeIds.has(tm.tool_call_id)) {
          adaptedTrailing.push({
            role: 'user',
            content: [
              ARCHIVED_TOOL_LOG_OPEN_TAG,
              '(系统归档说明：以下为已完成工具返回记录，后续若需调用工具请直接使用原生 function calling 接口。)',
              `- 已完成工具返回: id=${tm.tool_call_id || 'tool'}\n  返回结果:\n${extractTextFromContent(tm.content)}`,
              ARCHIVED_TOOL_LOG_CLOSE_TAG,
            ].join('\n'),
          });
        } else {
          adaptedTrailing.push(tm);
        }
      }
      const outboundMessages = [...structuredClone(workingTrack.committedMessages), ...adaptedTrailing];
      return {
        topicKey,
        requestedModel,
        stagedSession,
        stagedTrack: workingTrack,
        pendingStats,
        userAnchors,
        isToolLoopContinuation: true,
        doNotCommit: false,
        outboundBody: this.buildOutboundBody(body, workingTrack, outboundMessages),
      };
    }

    workingTrack.turnSeq = (workingTrack.turnSeq || 0) + 1;
    const preTurnCommittedLen = workingTrack.committedMessages.length;
    const prevAnchorCount = workingTrack.anchorCheckpoints.length;
    const newAnchors = userAnchors.slice(prevAnchorCount);
    if (prevAnchorCount > 0 && newAnchors.length > 0) {
      const prevAnchorIdx = userAnchors[prevAnchorCount - 1]?.msgIndex ?? -1;
      const nextAnchorIdx = newAnchors[0].msgIndex;
      for (let k = prevAnchorIdx + 1; k < nextAnchorIdx; k++) {
        if (isPureErrorAssistantMessage(msgs[k])) {
          pendingStats.errorBubblesFiltered++;
        }
      }
    }
    const sysDiff = computeSystemDiff(
      workingTrack.frozenSystemJoined,
      currentSysJoined,
      workingTrack.seenSysHashes
    );
    const trayMetrics = { diaryEntriesDeduped: 0, distantRecallsWoken: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
    const trayDelta = extractNovelTrayDelta(
      latestTrayText,
      workingTrack.seenTrayHashes,
      trayMetrics,
      { turnSeq: workingTrack.turnSeq, seenRagMeta: workingTrack.seenRagMeta }
    );
    if (trayDelta) pendingStats.hasTrayDelta = true;
    pendingStats.trayDiaryEntriesDeduped += trayMetrics.diaryEntriesDeduped;
    pendingStats.trayDistantRecallsWoken += trayMetrics.distantRecallsWoken;
    pendingStats.trayNotFoundEchoesFiltered += trayMetrics.notFoundEchoesFiltered;
    pendingStats.trayCharsSaved += trayMetrics.charsSaved;

    const trailingContinuation = findTrailingEphemeralContinuation(msgs);
    let crossModelHandoffBlock = '';
    let foldedBridgeAnchorCount = 0;

    if (newAnchors.length > 1) {
      const bridgeStartMsgIdx = newAnchors[0].msgIndex;
      const bridgeEndMsgIdx = newAnchors[newAnchors.length - 1].msgIndex;
      const rawBridgeSlice = msgs
        .slice(bridgeStartMsgIdx, bridgeEndMsgIdx)
        .filter(
          (m) =>
            m &&
            m.role !== 'system' &&
            m.role !== 'developer' &&
            !isTransientTrayMessage(m) &&
            !isEphemeralReminderMessage(m) &&
            !isTransientOneRingNotice(m) &&
            !isDshRetiredPlaceholder(m)
        );
      const hasAssistantInSlice = rawBridgeSlice.some((m) => m.role === 'assistant');
      let bridgeTranscript = '';
      if (hasAssistantInSlice) {
        recordDshDerivedHashes(rawBridgeSlice, workingTrack.seenDshDerivedHashes);
        bridgeTranscript = formatHandoffTranscript(rawBridgeSlice, pendingStats);
      } else {
        const syntheticSlice = [];
        for (let idx = 0; idx < newAnchors.length - 1; idx++) {
          const a = newAnchors[idx];
          syntheticSlice.push(structuredClone(a.raw));
          const savedCanonical = stagedSession.canonicalCompletedByAnchor.get(a.fp);
          if (savedCanonical?.assistantMsg) {
            syntheticSlice.push(structuredClone(savedCanonical.assistantMsg));
          }
        }
        bridgeTranscript = formatHandoffTranscript(syntheticSlice, pendingStats);
      }
      if (bridgeTranscript) {
        crossModelHandoffBlock = `<prior_context_handoff>\n${bridgeTranscript}\n</prior_context_handoff>`;
        foldedBridgeAnchorCount = newAnchors.length - 1;
      }
    }

    const novelDshDerived = collectNovelDshDerivedMessages(
      msgs,
      0,
      msgs.length,
      workingTrack.seenDshDerivedHashes
    );

    let deltaUserMessages;
    if (newAnchors.length > 0) {
      const tailUserRaw =
        foldedBridgeAnchorCount > 0
          ? [structuredClone(newAnchors[newAnchors.length - 1].raw)]
          : newAnchors.map((a) => structuredClone(a.raw));
      deltaUserMessages = [...novelDshDerived, ...tailUserRaw];
      if (trailingContinuation) {
        pendingStats.isFlowlockContinuation = true;
        deltaUserMessages.push(trailingContinuation);
      }
    } else if (trailingContinuation) {
      pendingStats.isFlowlockContinuation = true;
      deltaUserMessages = [...novelDshDerived, trailingContinuation];
    } else {
      const fallbackLast = [...msgs]
        .reverse()
        .find(
          (m) =>
            m &&
            !isEphemeralReminderMessage(m) &&
            !isTransientTrayMessage(m) &&
            !isTransientOneRingNotice(m)
        );
      deltaUserMessages = fallbackLast
        ? [...novelDshDerived, structuredClone(fallbackLast)]
        : [{ role: 'user', content: '' }];
    }

    const danglingClosures = buildSyntheticDanglingToolClosures(workingTrack.committedMessages);
    if (danglingClosures.length > 0) {
      pendingStats.danglingToolsClosed = danglingClosures.length;
    }

    const prefixAdditions = [
      crossModelHandoffBlock,
      sysDiff,
      trayDelta,
      latestReminderBlock,
      latestOneRingNotice,
    ]
      .filter(Boolean)
      .join('\n\n');
    if (prefixAdditions && deltaUserMessages.length > 0) {
      prependTextToUserMessage(deltaUserMessages[0], prefixAdditions);
    }

    const outboundMessages = [
      ...structuredClone(workingTrack.committedMessages),
      ...danglingClosures,
      ...deltaUserMessages,
    ];
    return {
      topicKey,
      requestedModel,
      stagedSession,
      stagedTrack: workingTrack,
      pendingStats,
      userAnchors,
      foldedAllPriorAnchors: false,
      foldedBridgeAnchorCount,
      preTurnCommittedLen,
      isToolLoopContinuation: false,
      doNotCommit: false,
      outboundBody: this.buildOutboundBody(body, workingTrack, outboundMessages),
    };
  }

  buildOutboundBody(incomingBody, track, outboundMessages) {
    const out = {
      ...incomingBody,
      model: track.model,
      messages: outboundMessages,
    };
    const hasFrozen = Boolean(track && track.frozenControls);
    const effectiveTools = hasFrozen
      ? track.frozenControls.tools
      : incomingBody.tools;
    const effectiveToolChoice = hasFrozen
      ? track.frozenControls.tool_choice
      : incomingBody.tool_choice;

    if (hasFrozen) {
      if (track.frozenControls.temperature !== undefined) {
        out.temperature = track.frozenControls.temperature;
      } else {
        delete out.temperature;
      }
      if (track.frozenControls.top_p !== undefined) {
        out.top_p = track.frozenControls.top_p;
      } else {
        delete out.top_p;
      }
      if (track.frozenControls.reasoning_effort !== undefined) {
        out.reasoning_effort = track.frozenControls.reasoning_effort;
      } else {
        delete out.reasoning_effort;
      }
    } else {
      if (incomingBody.temperature !== undefined) out.temperature = incomingBody.temperature;
      else delete out.temperature;

      if (incomingBody.top_p !== undefined) out.top_p = incomingBody.top_p;
      else delete out.top_p;

      if (incomingBody.reasoning_effort !== undefined) {
        out.reasoning_effort = incomingBody.reasoning_effort;
      } else {
        delete out.reasoning_effort;
      }
    }

    if (effectiveTools !== undefined) {
      out.tools = structuredClone(effectiveTools);
    } else {
      delete out.tools;
    }

    if (effectiveToolChoice !== undefined) {
      out.tool_choice = structuredClone(effectiveToolChoice);
    } else {
      delete out.tool_choice;
    }

    return out;
  }

  commitCompletedTurn(plan, assistantMsg) {
    if (!plan || plan.doNotCommit) {
      this.stats.auxiliaryCompactionsBypassed++;
      return;
    }
    const { topicKey, requestedModel, stagedSession, stagedTrack, pendingStats, userAnchors, outboundBody } = plan;

    if (pendingStats.isNewTape) this.stats.tapesCreated++;
    if (pendingStats.isRewind) this.stats.rewindsDetected++;
    if (pendingStats.isCompactionReanchor) this.stats.compactionsHandled++;
    if (pendingStats.isSoftLineageCompactionGrafted) this.stats.softLineageCompactionsGrafted++;
    if (pendingStats.isSoftLineageColdFallback) {
      this.stats.softLineageColdFallbacks++;
      const rKey = pendingStats.softLineageFallbackReason || 'unknown';
      this.stats.softLineageFallbackReasons[rKey] =
        (this.stats.softLineageFallbackReasons[rKey] || 0) + 1;
    }
    if (pendingStats.isFallbackFrozenSystemPreserved) {
      this.stats.softLineageFallbackFrozenSystemPreserved++;
    }
    if (pendingStats.bareReasoningStripped > 0) {
      this.stats.softLineageBareReasoningStripped += pendingStats.bareReasoningStripped;
    }
    if (pendingStats.straviaVaultedToolTurnsGrafted > 0) {
      this.stats.straviaVaultedToolTurnsGrafted += pendingStats.straviaVaultedToolTurnsGrafted;
    }
    if (pendingStats.isModelSwitch) this.stats.modelSwitchesHandled++;
    if (pendingStats.isToolModeSwitch) this.stats.toolModeSwitchesHandled++;
    if (pendingStats.isMidTopicBootstrap) this.stats.midTopicBootstrapped++;
    if (pendingStats.isMidTopicWarn) this.stats.midTopicWarnings++;
    if (pendingStats.hasTrayDelta) this.stats.trayDeltasCompacted++;
    if (pendingStats.errorBubblesFiltered > 0) {
      this.stats.errorBubblesFiltered += pendingStats.errorBubblesFiltered;
    }
    if (pendingStats.trayDiaryEntriesDeduped > 0) {
      this.stats.trayDiaryEntriesDeduped += pendingStats.trayDiaryEntriesDeduped;
    }
    if (pendingStats.trayDistantRecallsWoken > 0) {
      this.stats.trayDistantRecallsWoken += pendingStats.trayDistantRecallsWoken;
    }
    if (pendingStats.trayNotFoundEchoesFiltered > 0) {
      this.stats.trayNotFoundEchoesFiltered += pendingStats.trayNotFoundEchoesFiltered;
    }
    if (pendingStats.trayCharsSaved > 0) {
      this.stats.trayCharsSaved += pendingStats.trayCharsSaved;
    }
    if (pendingStats.isFlowlockContinuation) this.stats.flowlockContinuations++;
    if (pendingStats.isMultimodalToolContinuation) this.stats.multimodalToolContinuations++;
    if (pendingStats.oneRingPrependsFolded > 0) {
      this.stats.oneRingPrependsFolded += pendingStats.oneRingPrependsFolded;
    }
    if (pendingStats.danglingToolsClosed > 0) {
      this.stats.silentToolsClosed += pendingStats.danglingToolsClosed;
    }
    if (pendingStats.degradedToolArchives > 0) {
      this.stats.degradedToolArchivesEmitted += pendingStats.degradedToolArchives;
    }
    this.stats.turnsCommitted++;

    if (Array.isArray(assistantMsg?.tool_calls)) {
      for (const tc of assistantMsg.tool_calls) {
        if (tc?.extra_content?.google?.thought_signature) {
          const clonedSigned = structuredClone(tc);
          if (tc.id) {
            stagedTrack.signedToolCallsById.set(tc.id, clonedSigned);
          }
          if (stagedTrack.signedToolCallsByCallSig) {
            stagedTrack.signedToolCallsByCallSig.set(computeToolCallSigKey(tc), clonedSigned);
          }
          this.rememberGlobalSignedToolCall(clonedSigned);
        }
      }
    }

    stagedTrack.committedMessages = [
      ...structuredClone(outboundBody.messages),
      structuredClone(assistantMsg),
    ];
    stagedTrack.lastCommittedAt = this._now();
    stagedTrack.lastStraviaEpoch = this.probeStraviaEpoch();

    const hasPendingTools = assistantHasPendingTools(assistantMsg);
    if (userAnchors.length > 0) {
      const prevCpLen = stagedTrack.anchorCheckpoints.length;
      stagedTrack.anchorCheckpoints = userAnchors.map((a, idx) => {
        if (plan.foldedAllPriorAnchors && idx < userAnchors.length - 1) {
          return { fp: a.fp, committedEndIndex: 0, foldedIntoNext: true };
        }
        if (idx < prevCpLen && idx < userAnchors.length - 1) {
          return stagedTrack.anchorCheckpoints[idx];
        }
        if (
          plan.foldedBridgeAnchorCount > 0 &&
          idx >= prevCpLen &&
          idx < userAnchors.length - 1
        ) {
          return {
            fp: a.fp,
            committedEndIndex: plan.preTurnCommittedLen ?? 0,
            foldedIntoNext: true,
          };
        }
        return { fp: a.fp, committedEndIndex: stagedTrack.committedMessages.length };
      });
      const lastAnchor = userAnchors[userAnchors.length - 1];
      if (!hasPendingTools && lastAnchor?.fp) {
        stagedSession.canonicalCompletedByAnchor.set(lastAnchor.fp, {
          model: requestedModel,
          assistantMsg: stripCrossModelFieldsFromAssistant(assistantMsg, {
            stripSignatures: true,
            stripReasoning: true,
          }),
        });
      }
    }

    stagedSession.activeModel = requestedModel;
    stagedSession.modelTracks.set(requestedModel, stagedTrack);
    stagedSession.committedMessages = structuredClone(stagedTrack.committedMessages);
    stagedSession.anchorCheckpoints = structuredClone(stagedTrack.anchorCheckpoints);

    this.touchTape(topicKey, stagedSession);
    this.scheduleStateSnapshotSave();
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

const UPSTREAM_HTTP_AGENT = new http.Agent({
  keepAlive: true,
  keepAliveMsecs: 30_000,
  maxSockets: 256,
});
const UPSTREAM_HTTPS_AGENT = new https.Agent({
  keepAlive: true,
  keepAliveMsecs: 30_000,
  maxSockets: 256,
});

function createCaseInsensitiveHeaders(rawHeadersObj) {
  const map = new Map();
  for (const [k, v] of Object.entries(rawHeadersObj || {})) {
    if (v === undefined) continue;
    const lk = k.toLowerCase();
    const valStr = Array.isArray(v) ? v.join(lk === 'set-cookie' ? '\n' : ', ') : String(v);
    map.set(lk, valStr);
  }
  return {
    get(name) {
      return map.get(String(name || '').toLowerCase()) ?? null;
    },
    has(name) {
      return map.has(String(name || '').toLowerCase());
    },
    forEach(cb) {
      for (const [k, v] of map.entries()) {
        cb(v, k);
      }
    },
  };
}

function createDecompressedStream(rawRes) {
  const enc = String(rawRes.headers?.['content-encoding'] || '')
    .trim()
    .toLowerCase();
  if (!enc || enc === 'identity') return rawRes;
  let decoder = null;
  if (enc === 'gzip' || enc === 'x-gzip') decoder = zlib.createGunzip();
  else if (enc === 'deflate') decoder = zlib.createInflate();
  else if (enc === 'br') decoder = zlib.createBrotliDecompress();
  if (!decoder) return rawRes;
  rawRes.on('error', (err) => decoder.destroy(err));
  rawRes.pipe(decoder);
  return decoder;
}

export function upstreamFetch(urlStr, options = {}) {
  const {
    method = 'GET',
    headers = {},
    body,
    signal,
    headersTimeoutMs = DEFAULT_UPSTREAM_HEADERS_TIMEOUT_MS,
    bodyTimeoutMs = DEFAULT_UPSTREAM_BODY_TIMEOUT_MS,
  } = options;

  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      const abortErr = new Error('The operation was aborted');
      abortErr.name = 'AbortError';
      abortErr.code = 'ABORT_ERR';
      reject(abortErr);
      return;
    }

    let parsedUrl;
    try {
      parsedUrl = new URL(urlStr);
    } catch (err) {
      reject(err);
      return;
    }

    const isHttps = parsedUrl.protocol === 'https:';
    const transport = isHttps ? https : http;
    const agent = isHttps ? UPSTREAM_HTTPS_AGENT : UPSTREAM_HTTP_AGENT;

    const outHeaders = {};
    for (const [k, v] of Object.entries(headers || {})) {
      if (v === undefined || v === null) continue;
      if (k.toLowerCase() === 'accept-encoding') continue;
      outHeaders[k] = v;
    }
    outHeaders['accept-encoding'] = 'identity';

    let bodyBuf = null;
    if (body !== undefined && body !== null) {
      bodyBuf = Buffer.isBuffer(body)
        ? body
        : body instanceof Uint8Array
          ? Buffer.from(body.buffer, body.byteOffset, body.byteLength)
          : Buffer.from(String(body), 'utf8');
      outHeaders['content-length'] = String(bodyBuf.length);
    }

    let settledHeaders = false;
    let rawResRef = null;
    let decodedRef = null;
    let headersTimer = null;
    let bodyTimer = null;

    const clearHeadersTimer = () => {
      if (headersTimer) {
        clearTimeout(headersTimer);
        headersTimer = null;
      }
    };
    const clearBodyTimer = () => {
      if (bodyTimer) {
        clearTimeout(bodyTimer);
        bodyTimer = null;
      }
    };

    const armBodyTimer = (onTimeout) => {
      clearBodyTimer();
      if (bodyTimeoutMs > 0) {
        bodyTimer = setTimeout(() => {
          bodyTimer = null;
          const bErr = new Error(`Upstream body idle timeout after ${bodyTimeoutMs}ms`);
          bErr.code = 'AGY_UPSTREAM_BODY_TIMEOUT';
          onTimeout(bErr);
        }, bodyTimeoutMs);
        bodyTimer.unref?.();
      }
    };

    const cleanupSignal = () => {
      if (signal) {
        signal.removeEventListener('abort', onAbort);
      }
    };

    const req = transport.request(
      parsedUrl,
      {
        method,
        headers: outHeaders,
        agent,
      },
      (rawRes) => {
        settledHeaders = true;
        clearHeadersTimer();
        rawResRef = rawRes;
        const decoded = createDecompressedStream(rawRes);
        decodedRef = decoded;

        const chunkQueue = [];
        const waiterQueue = [];
        let streamEnded = false;
        let streamErr = null;

        const failStream = (err) => {
          if (streamEnded || streamErr) return;
          streamErr = err;
          clearBodyTimer();
          cleanupSignal();
          try {
            rawRes.destroy();
          } catch {}
          if (decoded !== rawRes) {
            try {
              decoded.destroy();
            } catch {}
          }
          while (waiterQueue.length > 0) {
            waiterQueue.shift().reject(err);
          }
        };

        armBodyTimer(failStream);

        rawRes.on('data', () => {
          if (!streamEnded && !streamErr) {
            armBodyTimer(failStream);
          }
        });

        decoded.on('data', (chunk) => {
          const u8 = chunk instanceof Uint8Array ? chunk : Buffer.from(chunk);
          if (waiterQueue.length > 0) {
            waiterQueue.shift().resolve({ done: false, value: u8 });
          } else {
            chunkQueue.push(u8);
          }
        });

        decoded.on('end', () => {
          if (streamErr) return;
          streamEnded = true;
          clearBodyTimer();
          cleanupSignal();
          while (waiterQueue.length > 0) {
            waiterQueue.shift().resolve({ done: true, value: undefined });
          }
        });

        decoded.on('error', (err) => {
          failStream(err);
        });

        rawRes.on('aborted', () => {
          if (!streamEnded) {
            const abErr = new Error('Upstream response stream aborted prematurely');
            abErr.code = 'ECONNRESET';
            failStream(abErr);
          }
        });

        const readAllBuffer = async () => {
          const parts = [];
          const reader = respObj.body.getReader();
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;
            parts.push(Buffer.isBuffer(value) ? value : Buffer.from(value));
          }
          return Buffer.concat(parts);
        };

        const status = rawRes.statusCode || 502;
        const respObj = {
          status,
          ok: status >= 200 && status < 300,
          headers: createCaseInsensitiveHeaders(rawRes.headers),
          body: {
            getReader() {
              return {
                read() {
                  if (chunkQueue.length > 0) {
                    return Promise.resolve({ done: false, value: chunkQueue.shift() });
                  }
                  if (streamErr) {
                    return Promise.reject(streamErr);
                  }
                  if (streamEnded) {
                    return Promise.resolve({ done: true, value: undefined });
                  }
                  return new Promise((resRead, rejRead) => {
                    waiterQueue.push({ resolve: resRead, reject: rejRead });
                  });
                },
                cancel() {
                  clearBodyTimer();
                  cleanupSignal();
                  try {
                    rawRes.destroy();
                  } catch {}
                  return Promise.resolve();
                },
              };
            },
          },
          async arrayBuffer() {
            const buf = await readAllBuffer();
            return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.byteLength);
          },
          async text() {
            const buf = await readAllBuffer();
            return buf.toString('utf8');
          },
        };

        resolve(respObj);
      }
    );

    const onAbort = () => {
      clearHeadersTimer();
      clearBodyTimer();
      cleanupSignal();
      const abortErr = new Error('The operation was aborted');
      abortErr.name = 'AbortError';
      abortErr.code = 'ABORT_ERR';
      try {
        req.destroy(abortErr);
      } catch {}
      if (rawResRef) {
        try {
          rawResRef.destroy(abortErr);
        } catch {}
      }
      if (decodedRef && decodedRef !== rawResRef) {
        try {
          decodedRef.destroy(abortErr);
        } catch {}
      }
      if (!settledHeaders) {
        settledHeaders = true;
        reject(abortErr);
      }
    };

    if (signal) {
      signal.addEventListener('abort', onAbort, { once: true });
    }

    if (headersTimeoutMs > 0) {
      headersTimer = setTimeout(() => {
        headersTimer = null;
        if (settledHeaders) return;
        settledHeaders = true;
        cleanupSignal();
        const hErr = new Error(`Upstream headers timeout after ${headersTimeoutMs}ms`);
        hErr.code = 'AGY_UPSTREAM_HEADERS_TIMEOUT';
        try {
          req.destroy(hErr);
        } catch {}
        reject(hErr);
      }, headersTimeoutMs);
      headersTimer.unref?.();
    }

    req.on('error', (err) => {
      clearHeadersTimer();
      if (!settledHeaders) {
        settledHeaders = true;
        cleanupSignal();
        reject(err);
      }
    });

    if (bodyBuf && bodyBuf.length > 0) {
      req.end(bodyBuf);
    } else {
      req.end();
    }
  });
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
            version: GUARD_VERSION,
            gatewayProfile: guard.gatewayProfile,
            configPath: guard.configPath,
            upstreamUrl: guard.upstreamUrl,
            midTopicPolicy: guard.midTopicPolicy,
            allowUnsignedToolHistory: guard.allowUnsignedToolHistory,
            trustStraviaVaultedToolMarkers: guard.trustStraviaVaultedToolMarkers,
            preserveFrozenSystemOnFallback: guard.preserveFrozenSystemOnFallback,
            softLineageCompaction: guard.softLineageCompaction,
            hotTailTokenRange: [guard.hotTailMinTokens, guard.hotTailTargetTokens, guard.hotTailMaxTokens],
            softLineageMaxPayloadBytes: guard.softLineageMaxPayloadBytes,
            softLineageMaxAgeMs: guard.softLineageMaxAgeMs,
            stateSnapshotEnabled: Boolean(guard.stateSnapshotPath),
            preHeaderKeepAliveRangeMs: [guard.preHeaderKeepAliveMinMs, guard.preHeaderKeepAliveMaxMs],
            keepAliveRangeMs: [guard.keepAliveMinMs, guard.keepAliveMaxMs],
            upstreamHeadersTimeoutMs: guard.upstreamHeadersTimeoutMs,
            upstreamBodyTimeoutMs: guard.upstreamBodyTimeoutMs,
            preDoneDrainMs: guard.preDoneDrainMs,
            activeTapes: guard.tapes.size,
            globalCachedSignatures: guard.globalSignedToolCallsById.size,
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
      const plan = guard.normalizeOutboundRequest(body, auth, req.headers);

      let sseHeadersCommitted = false;
      let turnSettled = false;
      let upstreamHeadersReceived = false;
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

      const sampleKeepAliveDelayMs = (isPreHeaderPhase = false) => {
        const minMs = isPreHeaderPhase ? guard.preHeaderKeepAliveMinMs : guard.keepAliveMinMs;
        const maxMs = isPreHeaderPhase ? guard.preHeaderKeepAliveMaxMs : guard.keepAliveMaxMs;
        if (maxMs <= minMs) return minMs;
        return crypto.randomInt(minMs, maxMs + 1);
      };

      const resetKeepAlive = () => {
        if (!body.stream || keepAliveStopped || clientClosedEarly) return;
        const isPreHeaderPhase = !upstreamHeadersReceived && !sseHeadersCommitted;
        const activeMinMs = isPreHeaderPhase ? guard.preHeaderKeepAliveMinMs : guard.keepAliveMinMs;
        if (activeMinMs <= 0) return;
        if (keepAliveTimer) clearTimeout(keepAliveTimer);
        keepAliveTimer = setTimeout(() => {
          keepAliveTimer = null;
          if (keepAliveStopped || clientClosedEarly || res.writableEnded || res.destroyed) return;
          const wasPreHeader = !upstreamHeadersReceived && !sseHeadersCommitted;
          commitSseHeaders(200);
          // New-API OaiStreamHandler holds a 1-chunk lookbehind buffer (lastStreamData).
          // When zero data frames have been sent downstream yet, emit 2 variable-length frames
          // so Frame #1 immediately flushes out of lastStreamData onto the Tunnel socket!
          const framesToEmit = downstreamDataFramesCount === 0 ? 2 : 1;
          guard.stats.keepAlivePulsesSent++;
          if (wasPreHeader) {
            guard.stats.preHeaderKeepAlivePulsesSent++;
          }
          for (let i = 0; i < framesToEmit; i++) {
            safeResWrite(buildVariableKeepAliveSseFrame(streamModelName));
            downstreamDataFramesCount++;
            guard.stats.keepAliveFramesSent++;
          }
          resetKeepAlive();
        }, sampleKeepAliveDelayMs(isPreHeaderPhase));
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

        const upResp = await upstreamFetch(`${guard.upstreamUrl}${req.url}`, {
          method: 'POST',
          headers: upHeaders,
          body: JSON.stringify(plan.outboundBody),
          signal: abortController.signal,
          headersTimeoutMs: guard.upstreamHeadersTimeoutMs,
          bodyTimeoutMs: guard.upstreamBodyTimeoutMs,
        });
        upstreamHeadersReceived = true;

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
            turnSettled = true;
            guard.commitCompletedTurn(plan, msg);
            if (typeof msg.content === 'string') {
              const { healedText, healedCount } = healVcpTextToolEscapes(msg.content);
              if (healedCount > 0) {
                guard.stats.vcpTextToolEscapesHealed += healedCount;
              }
              const shielded = shieldFlowlockCommentCollision(healedText);
              if (shielded !== healedText) {
                guard.stats.flowlockCommentsShielded++;
              }
              if (shielded !== msg.content) {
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
          guard.stats.rejectReasons.non200OrNonSse++;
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
        resetKeepAlive();

        let reasoningAcc = '';
        let contentAcc = '';
        let clientShieldAcc = '';
        const vcpEscapeHealer = new VcpTextToolStreamHealer();
        let lastChunkMeta = null;
        const toolCallMap = new Map();
        let sseBuf = '';
        let sawFinishReason = false;
        let sawDone = false;
        let sawSseError = false;
        let streamReadError = false;

        const settleStreamTurnOnce = () => {
          if (turnSettled) return;
          turnSettled = true;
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
        };

        const emitPendingHealerFlushChunk = () => {
          if (!vcpEscapeHealer.hasPending()) return;
          const flushed = vcpEscapeHealer.flush();
          if (flushed.healedCount > 0) {
            guard.stats.vcpTextToolEscapesHealed += flushed.healedCount;
          }
          if (flushed.text.length > 0) {
            const { clientDelta, shieldedCount } = shieldFlowlockStreamDelta(
              clientShieldAcc,
              flushed.text
            );
            clientShieldAcc += flushed.text;
            if (shieldedCount > 0) {
              guard.stats.flowlockCommentsShielded += Math.max(1, shieldedCount);
            }
            const syntheticChunk = {
              id: lastChunkMeta?.id || `chatcmpl-guard-flush-${Date.now()}`,
              object: 'chat.completion.chunk',
              ...(lastChunkMeta?.created ? { created: lastChunkMeta.created } : {}),
              ...(lastChunkMeta?.model ? { model: lastChunkMeta.model } : {}),
              choices: [{ index: 0, delta: { content: clientDelta }, finish_reason: null }],
            };
            downstreamDataFramesCount++;
            safeResWrite(`data: ${JSON.stringify(syntheticChunk)}\n\n`);
          }
        };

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
            emitPendingHealerFlushChunk();
            sawDone = true;
            if (guard.preDoneDrainMs > 0 && !clientClosedEarly) {
              await sleepMs(guard.preDoneDrainMs);
            }
            // Commit tape synchronously BEFORE forwarding [DONE] downstream so fast local tools
            // never race ahead of delayed trans-oceanic upstream TCP/chunked EOF.
            settleStreamTurnOnce();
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
            if (parsed?.id || parsed?.model) {
              lastChunkMeta = {
                id: parsed.id,
                created: parsed.created,
                model: parsed.model,
              };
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
              const hasStringContent = Boolean(delta && typeof delta.content === 'string');

              if (!hasStringContent && choice.finish_reason && vcpEscapeHealer.hasPending()) {
                emitPendingHealerFlushChunk();
              }

              if (delta) {
                if (typeof delta.reasoning_content === 'string') reasoningAcc += delta.reasoning_content;
                else if (typeof delta.reasoning === 'string') reasoningAcc += delta.reasoning;
                if (hasStringContent) {
                  // 1. Accumulate RAW unmodified content for Stravia tape signature verification
                  contentAcc += delta.content;

                  // 2. Dual-view downstream healing: VCP unclosed ESCAPE healer -> Flowlock <!--sh:...--> shield
                  const fed = vcpEscapeHealer.feed(delta.content);
                  let healedDelta = fed.text;
                  let healedCnt = fed.healedCount;
                  if (choice.finish_reason && vcpEscapeHealer.hasPending()) {
                    const fl = vcpEscapeHealer.flush();
                    healedDelta += fl.text;
                    healedCnt += fl.healedCount;
                  }
                  if (healedCnt > 0) {
                    guard.stats.vcpTextToolEscapesHealed += healedCnt;
                  }

                  const { clientDelta, shieldedCount } = shieldFlowlockStreamDelta(
                    clientShieldAcc,
                    healedDelta
                  );
                  clientShieldAcc += healedDelta;
                  if (shieldedCount > 0) {
                    guard.stats.flowlockCommentsShielded += Math.max(1, shieldedCount);
                  }
                  if (clientDelta !== delta.content) {
                    parsed.choices[0].delta.content = clientDelta;
                    outLine = `data: ${JSON.stringify(parsed)}`;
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
        } catch (readErr) {
          if (readErr?.code === 'AGY_UPSTREAM_BODY_TIMEOUT') {
            guard.stats.upstreamBodyTimeouts++;
            guard.stats.rejectReasons.upstreamBodyTimeout++;
          }
          if (!sawDone) {
            streamReadError = true;
          }
        } finally {
          stopKeepAlive();
        }

        if (sawDone && guard.preDoneDrainMs > 0 && !clientClosedEarly) {
          await sleepMs(Math.min(25, guard.preDoneDrainMs));
        }
        // Fallback settlement for streams that reached EOF without emitting data: [DONE]
        settleStreamTurnOnce();
        downstreamCompleted = true;
        if (!res.writableEnded && !res.destroyed) {
          res.end();
        }
      } catch (err) {
        stopKeepAlive();
        const isHeadersTimeout = err?.code === 'AGY_UPSTREAM_HEADERS_TIMEOUT';
        if (!turnSettled) {
          if (isHeadersTimeout) {
            guard.stats.upstreamHeadersTimeouts++;
            guard.stats.rejectReasons.upstreamHeadersTimeout++;
          } else if (clientClosedEarly) {
            guard.stats.rejectReasons.clientClosedBeforeDone++;
          }
          guard.recordAbortedOrFailedTurn();
        }
        if (!res.headersSent) {
          const code = clientClosedEarly ? 499 : isHeadersTimeout ? 504 : 502;
          res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: { message: String(err?.message || err) } }));
        } else if (!res.writableEnded) {
          if (!clientClosedEarly) {
            const errPayload = {
              error: {
                message: String(err?.message || err),
                type: isHeadersTimeout ? 'upstream_headers_timeout' : 'upstream_connection_error',
                code: isHeadersTimeout ? 504 : 502,
              },
            };
            safeResWrite(`data: ${JSON.stringify(errPayload)}\n\n`);
          }
          res.end();
        }
      }
      return;
    }

    guard.stats.proxiedNonChatRequests++;
    try {
      const hasBody = req.method !== 'GET' && req.method !== 'HEAD';
      const bodyBuf = hasBody ? await readRequestBodyBounded(req, guard.maxBodyBytes) : undefined;
      const upResp = await upstreamFetch(`${guard.upstreamUrl}${req.url}`, {
        method: req.method,
        headers: buildPassthroughHeaders(req.headers),
        body: hasBody && bodyBuf && bodyBuf.length > 0 ? bodyBuf : undefined,
        signal: abortController.signal,
        headersTimeoutMs: guard.upstreamHeadersTimeoutMs,
        bodyTimeoutMs: guard.upstreamBodyTimeoutMs,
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

  server.on('close', () => {
    guard.flushStateSnapshotSync();
  });

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, () => {
      const addr = server.address();
      resolve({ guard, server, host, port: addr.port, url: `http://${host}:${addr.port}` });
    });
  });
}

function applyListenSpec(targetOpts, listenVal) {
  if (typeof listenVal !== 'string' || !listenVal.trim()) return;
  const val = listenVal.trim();
  const lastColon = val.lastIndexOf(':');
  if (lastColon !== -1) {
    targetOpts.host = val.slice(0, lastColon);
    targetOpts.port = Number(val.slice(lastColon + 1));
  } else {
    targetOpts.port = Number(val);
  }
}

export function loadGuardConfigFile(configFilePath) {
  const resolved = path.resolve(configFilePath);
  const raw = fs.readFileSync(resolved, 'utf8');
  const parsed = JSON.parse(raw);
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`Invalid guard config JSON object at ${resolved}`);
  }
  return { resolvedPath: resolved, config: parsed };
}

export function parseCliArgs(argv, env = process.env) {
  let explicitConfigArg = env.AGY_GUARD_CONFIG || null;
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--config' && argv[i + 1]) {
      explicitConfigArg = argv[++i];
    }
  }

  let fileCfg = {};
  let resolvedConfigPath = null;
  if (explicitConfigArg) {
    const loaded = loadGuardConfigFile(explicitConfigArg);
    resolvedConfigPath = loaded.resolvedPath;
    fileCfg = loaded.config;
  }

  const pickBool = (cfgVal, envVal, defaultBool) => {
    if (typeof cfgVal === 'boolean') return cfgVal;
    if (envVal !== undefined) return String(envVal).toLowerCase() === 'true';
    return defaultBool;
  };
  const pickNum = (cfgVal, envVal, defaultNum) => {
    if (Number.isFinite(cfgVal)) return Number(cfgVal);
    if (envVal !== undefined && envVal !== '') return Number(envVal);
    return defaultNum;
  };

  const opts = {
    gatewayProfile: fileCfg.gatewayProfile || env.AGY_GUARD_PROFILE || 'default',
    configPath: resolvedConfigPath,
    host: fileCfg.host || env.AGY_GUARD_HOST || '127.0.0.1',
    port: pickNum(fileCfg.port, env.AGY_GUARD_PORT, 23472),
    upstreamUrl: fileCfg.upstreamUrl || env.AGY_GUARD_UPSTREAM || 'http://127.0.0.1:23471',
    midTopicPolicy: fileCfg.midTopicPolicy || env.AGY_GUARD_MID_TOPIC_POLICY || 'passthrough_warn',
    allowUnsignedToolHistory: pickBool(
      fileCfg.allowUnsignedToolHistory,
      env.AGY_GUARD_ALLOW_UNSIGNED_TOOL_HISTORY,
      false
    ),
    trustStraviaVaultedToolMarkers: pickBool(
      fileCfg.trustStraviaVaultedToolMarkers,
      env.AGY_GUARD_TRUST_STRAVIA_VAULTED_TOOL_MARKERS,
      true
    ),
    preserveFrozenSystemOnFallback: pickBool(
      fileCfg.preserveFrozenSystemOnFallback,
      env.AGY_GUARD_PRESERVE_FROZEN_SYSTEM_ON_FALLBACK,
      true
    ),
    maxTapes: pickNum(fileCfg.maxTapes, env.AGY_GUARD_MAX_TAPES, DEFAULT_MAX_TAPES),
    maxBodyMb: pickNum(fileCfg.maxBodyMb, env.AGY_GUARD_MAX_BODY_MB, 64),
    keepAliveMinMs: pickNum(fileCfg.keepAliveMinMs, env.AGY_GUARD_KEEPALIVE_MIN_MS, DEFAULT_KEEPALIVE_MIN_MS),
    keepAliveMaxMs: pickNum(fileCfg.keepAliveMaxMs, env.AGY_GUARD_KEEPALIVE_MAX_MS, DEFAULT_KEEPALIVE_MAX_MS),
    preHeaderKeepAliveMinMs: pickNum(
      fileCfg.preHeaderKeepAliveMinMs,
      env.AGY_GUARD_PRE_HEADER_KEEPALIVE_MIN_MS,
      undefined
    ),
    preHeaderKeepAliveMaxMs: pickNum(
      fileCfg.preHeaderKeepAliveMaxMs,
      env.AGY_GUARD_PRE_HEADER_KEEPALIVE_MAX_MS,
      undefined
    ),
    upstreamHeadersTimeoutMs: pickNum(
      fileCfg.upstreamHeadersTimeoutMs,
      env.AGY_GUARD_UPSTREAM_HEADERS_TIMEOUT_MS,
      DEFAULT_UPSTREAM_HEADERS_TIMEOUT_MS
    ),
    upstreamBodyTimeoutMs: pickNum(
      fileCfg.upstreamBodyTimeoutMs,
      env.AGY_GUARD_UPSTREAM_BODY_TIMEOUT_MS,
      DEFAULT_UPSTREAM_BODY_TIMEOUT_MS
    ),
    preDoneDrainMs: pickNum(fileCfg.preDoneDrainMs, env.AGY_GUARD_PRE_DONE_DRAIN_MS, DEFAULT_PRE_DONE_DRAIN_MS),
    softLineageCompaction:
      typeof fileCfg.softLineageCompaction === 'boolean'
        ? fileCfg.softLineageCompaction
        : String(env.AGY_GUARD_SOFT_LINEAGE_COMPACTION ?? 'true').toLowerCase() !== 'false',
    hotTailMinTokens: pickNum(fileCfg.hotTailMinTokens, env.AGY_GUARD_HOT_TAIL_MIN_TOKENS, DEFAULT_HOT_TAIL_MIN_TOKENS),
    hotTailTargetTokens: pickNum(
      fileCfg.hotTailTargetTokens,
      env.AGY_GUARD_HOT_TAIL_TARGET_TOKENS,
      DEFAULT_HOT_TAIL_TARGET_TOKENS
    ),
    hotTailMaxTokens: pickNum(fileCfg.hotTailMaxTokens, env.AGY_GUARD_HOT_TAIL_MAX_TOKENS, DEFAULT_HOT_TAIL_MAX_TOKENS),
    softLineageMaxPayloadBytes: pickNum(
      fileCfg.softLineageMaxPayloadBytes,
      env.AGY_GUARD_SOFT_LINEAGE_MAX_PAYLOAD_BYTES,
      DEFAULT_SOFT_LINEAGE_MAX_PAYLOAD_BYTES
    ),
    softLineageMaxAgeMs: pickNum(
      fileCfg.softLineageMaxAgeMs,
      env.AGY_GUARD_SOFT_LINEAGE_MAX_AGE_MS,
      DEFAULT_SOFT_LINEAGE_MAX_AGE_MS
    ),
    straviaEpochFile: fileCfg.straviaEpochFile ?? env.AGY_GUARD_STRAVIA_EPOCH_FILE ?? null,
    stateSnapshotPath: fileCfg.stateSnapshotPath ?? env.AGY_GUARD_STATE_FILE,
    noStateFile: Boolean(fileCfg.noStateFile),
  };

  if (fileCfg.listen) {
    applyListenSpec(opts, fileCfg.listen);
  }

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === '--config' && argv[i + 1]) {
      i++;
    } else if (arg === '--profile' && argv[i + 1]) {
      opts.gatewayProfile = argv[++i];
    } else if (arg === '--listen' && argv[i + 1]) {
      applyListenSpec(opts, argv[++i]);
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
    } else if (arg === '--pre-header-keepalive-min-ms' && argv[i + 1]) {
      opts.preHeaderKeepAliveMinMs = Number(argv[++i]);
    } else if (arg === '--pre-header-keepalive-max-ms' && argv[i + 1]) {
      opts.preHeaderKeepAliveMaxMs = Number(argv[++i]);
    } else if (arg === '--upstream-headers-timeout-ms' && argv[i + 1]) {
      opts.upstreamHeadersTimeoutMs = Number(argv[++i]);
    } else if (arg === '--upstream-body-timeout-ms' && argv[i + 1]) {
      opts.upstreamBodyTimeoutMs = Number(argv[++i]);
    } else if (arg === '--pre-done-drain-ms' && argv[i + 1]) {
      opts.preDoneDrainMs = Number(argv[++i]);
    } else if (arg === '--no-soft-lineage-compaction') {
      opts.softLineageCompaction = false;
    } else if (arg === '--soft-lineage-compaction') {
      opts.softLineageCompaction = true;
    } else if (arg === '--allow-unsigned-tool-history') {
      opts.allowUnsignedToolHistory = true;
    } else if (arg === '--no-allow-unsigned-tool-history') {
      opts.allowUnsignedToolHistory = false;
    } else if (arg === '--no-trust-stravia-vaulted-tool-markers') {
      opts.trustStraviaVaultedToolMarkers = false;
    } else if (arg === '--no-preserve-frozen-system-on-fallback') {
      opts.preserveFrozenSystemOnFallback = false;
    } else if (arg === '--stravia-epoch-file' && argv[i + 1]) {
      opts.straviaEpochFile = argv[++i];
    } else if (arg === '--state-file' && argv[i + 1]) {
      opts.stateSnapshotPath = argv[++i];
    } else if (arg === '--no-state-file') {
      opts.noStateFile = true;
    }
  }

  const safeHost = String(opts.host || '127.0.0.1').replace(/[^a-zA-Z0-9._-]/g, '_');
  const resolvedStatePath = opts.noStateFile
    ? null
    : opts.stateSnapshotPath !== undefined
      ? opts.stateSnapshotPath || null
      : path.join(os.tmpdir(), `agy-chain-guard-state-${safeHost}-${opts.port}.json`);

  return {
    gatewayProfile: opts.gatewayProfile,
    configPath: opts.configPath,
    host: opts.host,
    port: opts.port,
    upstreamUrl: opts.upstreamUrl,
    midTopicPolicy: opts.midTopicPolicy,
    allowUnsignedToolHistory: opts.allowUnsignedToolHistory,
    trustStraviaVaultedToolMarkers: opts.trustStraviaVaultedToolMarkers,
    preserveFrozenSystemOnFallback: opts.preserveFrozenSystemOnFallback,
    maxTapes: opts.maxTapes,
    maxBodyBytes: opts.maxBodyMb * 1024 * 1024,
    keepAliveMinMs: opts.keepAliveMinMs,
    keepAliveMaxMs: opts.keepAliveMaxMs,
    preHeaderKeepAliveMinMs: opts.preHeaderKeepAliveMinMs,
    preHeaderKeepAliveMaxMs: opts.preHeaderKeepAliveMaxMs,
    upstreamHeadersTimeoutMs: opts.upstreamHeadersTimeoutMs,
    upstreamBodyTimeoutMs: opts.upstreamBodyTimeoutMs,
    preDoneDrainMs: opts.preDoneDrainMs,
    softLineageCompaction: opts.softLineageCompaction,
    hotTailMinTokens: opts.hotTailMinTokens,
    hotTailTargetTokens: opts.hotTailTargetTokens,
    hotTailMaxTokens: opts.hotTailMaxTokens,
    softLineageMaxPayloadBytes: opts.softLineageMaxPayloadBytes,
    softLineageMaxAgeMs: opts.softLineageMaxAgeMs,
    straviaEpochFile: opts.straviaEpochFile,
    stateSnapshotPath: resolvedStatePath,
  };
}

const isMainModule =
  Boolean(process.argv[1]) && import.meta.url === pathToFileURL(process.argv[1]).href;

if (isMainModule) {
  const cliOpts = parseCliArgs(process.argv.slice(2));
  startAgyChainGuardServer(cliOpts)
    .then(({ url, guard }) => {
      console.log(
        `[agy-chain-guard v${GUARD_VERSION}] profile=${guard.gatewayProfile} config=${guard.configPath || 'cli/env'} listening on ${url} -> upstream ${guard.upstreamUrl} (midTopicPolicy=${guard.midTopicPolicy}, allowUnsignedToolHistory=${guard.allowUnsignedToolHistory}, trustStraviaVault=${guard.trustStraviaVaultedToolMarkers}, preserveFrozenOnFallback=${guard.preserveFrozenSystemOnFallback}, softLineage=${guard.softLineageCompaction}, maxTapes=${guard.maxTapes}, preHeaderKeepAlive=${guard.preHeaderKeepAliveMinMs}-${guard.preHeaderKeepAliveMaxMs}ms, keepAlive=${guard.keepAliveMinMs}-${guard.keepAliveMaxMs}ms, upstreamTimeout=${guard.upstreamHeadersTimeoutMs}/${guard.upstreamBodyTimeoutMs}ms, drain=${guard.preDoneDrainMs}ms, stateSnapshot=${guard.stateSnapshotPath || 'off'}, restoredTapes=${guard.stats.tapesRestored}, restoredSigs=${guard.stats.signaturesRestored})`
      );
      const shutdown = (sig) => {
        const saved = guard.flushStateSnapshotSync();
        console.log(`[agy-chain-guard] received ${sig}, stateFlushed=${saved}, shutting down cleanly...`);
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
