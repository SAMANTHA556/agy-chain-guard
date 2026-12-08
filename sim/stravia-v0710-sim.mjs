import crypto from 'node:crypto';

// ============================================================================
// stravia-v0710-sim.mjs
// 1:1 Behavioral & Security Audit Simulator of StraviaPlatform v0.7.10:
// - Strict prefix DAG discovery (turn_nodes + controls_digest)
// - SoftLineageIndex 3-channel matching (0710b1_soft_lineage.rs + history_tail.rs)
// - OpenAIDecoder bare reasoning_content -> diagnostic_boundary block (decoder.rs:326)
// - Antigravity lifecycle.rs State::new fresh gate & cold-start prior-turns detector
// - Antigravity wire.rs:840 strip_tampered_thought_signatures validator
// ============================================================================

const SOFT_LINEAGE_TTL_MS = 24 * 60 * 60 * 1000;
const MAX_WINDOW_BYTES = 512 * 1024;
const MIN_MATCH_BYTES = 256;
const MIN_ANSWER_BYTES = 64;
const SH_MARKER_RE = /<!--sh:([a-z0-9_-]{16,128})-->/gi;
const ANY_VAULT_MARKER_RE = /<!--(?:sh|sp):([a-z0-9_-]{8,128})-->/gi;

function sha256Hex(str) {
  return crypto.createHash('sha256').update(String(str ?? ''), 'utf8').digest('hex');
}

function sortJsonKeysDeep(val) {
  if (Array.isArray(val)) return val.map(sortJsonKeysDeep);
  if (val && typeof val === 'object') {
    const out = {};
    for (const k of Object.keys(val).sort()) {
      if (val[k] !== undefined) out[k] = sortJsonKeysDeep(val[k]);
    }
    return out;
  }
  return val;
}

function extractText(content) {
  if (typeof content === 'string') return content;
  if (Array.isArray(content)) {
    return content
      .map((p) => (typeof p === 'string' ? p : p?.type === 'text' ? String(p.text ?? '') : ''))
      .join('');
  }
  return '';
}

function extractShMarkers(text) {
  const refs = [];
  if (!text) return refs;
  SH_MARKER_RE.lastIndex = 0;
  let m;
  while ((m = SH_MARKER_RE.exec(text)) !== null) {
    refs.push(m[1]);
  }
  return refs;
}

function extractVaultMarkers(text) {
  const refs = [];
  if (!text) return refs;
  ANY_VAULT_MARKER_RE.lastIndex = 0;
  let m;
  while ((m = ANY_VAULT_MARKER_RE.exec(text)) !== null) {
    refs.push(m[0]);
  }
  return refs;
}

function computeControlsAndEpochDigest(body) {
  const sys = (body.messages || [])
    .filter((m) => m && (m.role === 'system' || m.role === 'developer'))
    .map((m) => ({ role: m.role, text: extractText(m.content) }));
  const controls = sortJsonKeysDeep({
    model: body.model || 'default',
    temperature: body.temperature ?? null,
    top_p: body.top_p ?? null,
    reasoning_effort: body.reasoning_effort ?? null,
    tools: body.tools ?? null,
    tool_choice: body.tool_choice ?? null,
  });
  return {
    controlsDigest: sha256Hex(JSON.stringify(controls)),
    historyEpoch: sha256Hex(JSON.stringify({ sys, controls })),
  };
}

function canonicalStrictItemDigest(msg) {
  const norm = {
    role: msg.role,
    content: extractText(msg.content),
    reasoning_content: msg.reasoning_content || msg.reasoning || null,
    tool_call_id: msg.tool_call_id || null,
    tool_calls: Array.isArray(msg.tool_calls)
      ? msg.tool_calls.map((tc) => ({
          id: tc.id,
          name: tc.function?.name || '',
          arguments: tc.function?.arguments || '',
        }))
      : null,
  };
  return sha256Hex(JSON.stringify(sortJsonKeysDeep(norm)));
}

function projectUnitsForTailWindow(messages, { isServerDelivered = false, serverOpaqueMap = null } = {}) {
  const nonSys = messages.filter((m) => m && m.role !== 'system' && m.role !== 'developer');
  const units = [];
  let totalBytes = 0;

  for (let idx = nonSys.length - 1; idx >= 0; idx--) {
    const m = nonSys[idx];
    const msgUnits = [];
    const rc = typeof m.reasoning_content === 'string' ? m.reasoning_content : '';

    if (m.role === 'assistant' && rc.length > 0) {
      const hasProjectedSh = extractVaultMarkers(rc).length > 0;
      if (hasProjectedSh) {
        msgUnits.push({
          role: 'assistant',
          kind: 'public_thinking_projection',
          value: { role: 'assistant', content: { type: 'reasoning', content: [rc], encrypted_content: null } },
          isPrivate: false,
        });
      } else if (isServerDelivered && serverOpaqueMap?.has(idx)) {
        const opaque = serverOpaqueMap.get(idx);
        msgUnits.push({
          role: 'assistant',
          kind: 'private_digest',
          value: { private_digest: sha256Hex(`stravia.retained-tail.private.v1:${opaque}`) },
          isPrivate: true,
        });
      } else {
        // decoder.rs:326 + history_tail.rs:885: bare client reasoning_content has signature=None
        // -> random diagnostic_boundary that blocks tail suffix matching!
        msgUnits.push({
          role: 'assistant',
          kind: 'diagnostic_boundary',
          value: { diagnostic_boundary: crypto.randomUUID() },
          isPrivate: true,
        });
      }
    }

    const txt = extractText(m.content);
    if (m.role === 'assistant') {
      if (txt.length > 0 || (!m.tool_calls?.length && rc.length === 0)) {
        msgUnits.push({
          role: 'assistant',
          kind: 'text',
          value: { role: 'assistant', content: { type: 'text', text: txt } },
          isPrivate: false,
        });
      }
      if (Array.isArray(m.tool_calls)) {
        for (const tc of m.tool_calls) {
          msgUnits.push({
            role: 'assistant',
            kind: 'tool_call',
            value: {
              role: 'assistant',
              tool_call: {
                id: tc.id || '',
                name: tc.function?.name || '',
                arguments: tc.function?.arguments || '',
              },
            },
            isPrivate: false,
          });
        }
      }
    } else if (m.role === 'tool') {
      msgUnits.push({
        role: 'tool',
        kind: 'tool_result',
        value: { role: 'tool', tool_call_id: m.tool_call_id || '', content: txt },
        isPrivate: false,
      });
    } else if (m.role === 'user') {
      msgUnits.push({
        role: 'user',
        kind: 'user_text',
        value: { role: 'user', content: txt },
        isPrivate: false,
      });
    }

    let overflowed = false;
    for (let u = msgUnits.length - 1; u >= 0; u--) {
      const encoded = JSON.stringify(sortJsonKeysDeep(msgUnits[u].value));
      const bLen = Buffer.byteLength(encoded, 'utf8');
      if (totalBytes + bLen > MAX_WINDOW_BYTES) {
        overflowed = true;
        break;
      }
      totalBytes += bLen;
      units.push({
        ...msgUnits[u],
        bytes: bLen,
        hash: sha256Hex(encoded),
      });
    }
    if (overflowed) break;
  }

  units.reverse();
  return { units, bytes: totalBytes };
}

function isStrongMatch(slice, evidenceBytes) {
  const pub = slice.filter((u) => !u.isPrivate);
  if (pub.length < 2 || evidenceBytes < MIN_MATCH_BYTES) return false;
  let hasUser = false;
  let hasAnswer = false;
  const calls = new Set();
  const resolved = new Set();
  for (const u of pub) {
    if (u.role === 'user') {
      hasUser = true;
    } else if (u.role === 'assistant') {
      if (u.kind === 'tool_call') {
        const id = u.value.tool_call?.id;
        if (!id || calls.has(id)) return false;
        calls.add(id);
      } else if (u.kind === 'text') {
        const t = u.value.content?.text || '';
        if ((hasUser || resolved.size > 0) && Buffer.byteLength(t, 'utf8') >= MIN_ANSWER_BYTES) {
          hasAnswer = true;
        }
      }
    } else if (u.role === 'tool') {
      const id = u.value.tool_call_id;
      if (!id || !calls.has(id) || resolved.has(id)) return false;
      resolved.add(id);
    }
  }
  if (calls.size !== resolved.size) return false;
  for (const id of calls) {
    if (!resolved.has(id)) return false;
  }
  return (hasUser && hasAnswer) || (calls.size > 0 && hasAnswer);
}

function hashCanonicalCalls(toolCalls) {
  if (!Array.isArray(toolCalls) || toolCalls.length === 0) return null;
  const norm = toolCalls.map((tc) => {
    let args = {};
    try {
      args = JSON.parse(tc.function?.arguments || '{}');
    } catch {
      args = {};
    }
    return [tc.function?.name || '', sortJsonKeysDeep(args)];
  });
  return sha256Hex(JSON.stringify(norm));
}

export class StraviaV0710Simulator {
  constructor(options = {}) {
    this.realStraviaVaultMode = Boolean(options.realStraviaVaultMode);
    this.nowMs = 1_796_400_000_000;
    this.nextNodePk = 1;
    // Durable SQLite state (survives process restart)
    this.turnNodes = [];
    this.atomicStates = new Map(); // checkpointId -> lifecycle State
    this.markerVault = new Map(); // fullMarkerComment -> { signatureHash, thinkingHash, visibleHash, callsHash, requiresThinkingMatch }
    // In-memory volatile SoftLineageIndex (cleared on process restart!)
    this.softLineageEntries = new Map(); // runId -> entry
    this.auditLog = [];
    this.antiBanViolations = [];
  }

  advanceTimeMs(deltaMs) {
    this.nowMs += deltaMs;
  }

  restartProcessClearMemory() {
    // Simulates `systemctl restart stravia`: SQLite turnNodes & atomicStates survive,
    // but in-memory SoftLineageIndex is wiped!
    this.softLineageEntries.clear();
  }

  sweepSoftLineage() {
    for (const [runId, entry] of this.softLineageEntries.entries()) {
      if (entry.expiresAtMs <= this.nowMs) {
        this.softLineageEntries.delete(runId);
      }
    }
  }

  matchSoftLineage(principal, nonSysMsgs, historyEpoch) {
    this.sweepSoftLineage();
    const inputWin = projectUnitsForTailWindow(nonSysMsgs, { isServerDelivered: false });
    if (inputWin.units.length === 0) return null;

    // Channel 1: Pending tool call continuation at tail
    const trailingToolIds = [];
    for (let i = nonSysMsgs.length - 1; i >= 0; i--) {
      if (nonSysMsgs[i].role === 'tool' && nonSysMsgs[i].tool_call_id) {
        trailingToolIds.unshift(nonSysMsgs[i].tool_call_id);
      } else {
        break;
      }
    }
    if (trailingToolIds.length > 0) {
      let resolved = null;
      let ok = true;
      for (const tid of trailingToolIds) {
        const hits = [...this.softLineageEntries.values()].filter(
          (e) => e.principal === principal && e.historyEpoch === historyEpoch && e.pendingToolIds.has(tid)
        );
        if (hits.length !== 1) {
          ok = false;
          break;
        }
        if (resolved && resolved.runId !== hits[0].runId) {
          ok = false;
          break;
        }
        resolved = hits[0];
      }
      if (ok && resolved) {
        return { entry: resolved, channel: 'pending_tool', userAfterMatch: false };
      }
    }

    // Channel 2: TailIndex::associate_tail suffix strong match
    const positions = new Map();
    inputWin.units.forEach((u, idx) => {
      if (!positions.has(u.hash)) positions.set(u.hash, []);
      positions.get(u.hash).push(idx);
    });

    const accepted = [];
    for (const entry of this.softLineageEntries.values()) {
      if (entry.principal !== principal || entry.historyEpoch !== historyEpoch) continue;
      const oldUnits = entry.window.units;
      if (oldUnits.length === 0) continue;
      const lastHash = oldUnits[oldUnits.length - 1].hash;
      const ends = positions.get(lastHash) || [];
      let best = null;
      for (let eIdx = ends.length - 1; eIdx >= 0; eIdx--) {
        const end = ends[eIdx];
        let length = 0;
        while (length < oldUnits.length && length <= end) {
          const left = oldUnits[oldUnits.length - 1 - length];
          const right = inputWin.units[end - length];
          if (left.hash !== right.hash) break;
          length++;
        }
        if (length === 0) continue;
        const start = end + 1 - length;
        let bytes = inputWin.units
          .slice(start, end + 1)
          .filter((u) => !u.isPrivate)
          .reduce((s, u) => s + u.bytes, 0);
        for (let begin = start; begin <= end; begin++) {
          if (bytes < MIN_MATCH_BYTES) break;
          const slice = inputWin.units.slice(begin, end + 1);
          if (isStrongMatch(slice, bytes)) {
            best = { end, units: end + 1 - begin, bytes, start: begin };
            break;
          }
          if (!inputWin.units[begin].isPrivate) {
            bytes -= inputWin.units[begin].bytes;
          }
        }
        if (best) break;
      }
      if (best && best.start + best.units < inputWin.units.length) {
        accepted.push({ entry, best });
      }
    }

    if (accepted.length > 0) {
      accepted.sort(
        (a, b) =>
          b.best.end - a.best.end || b.best.units - a.best.units || b.best.bytes - a.best.bytes
      );
      const top = accepted[0];
      const hasUserAfter = inputWin.units
        .slice(top.best.start + top.best.units)
        .some((u) => u.role === 'user');
      return { entry: top.entry, channel: 'retained_tail_strong', userAfterMatch: hasUserAfter };
    }

    // Channel 3 (v0.7.10): last_assistant_markers (<!--sh:...--> + exact visible text hash)
    let lastAsstIdx = -1;
    for (let i = nonSysMsgs.length - 1; i >= 0; i--) {
      if (nonSysMsgs[i].role === 'assistant') {
        lastAsstIdx = i;
        break;
      }
    }
    if (lastAsstIdx !== -1 && lastAsstIdx < nonSysMsgs.length - 1) {
      const lastAsst = nonSysMsgs[lastAsstIdx];
      const visText = extractText(lastAsst.content);
      const refs = extractShMarkers(visText);
      const hasUserAfter = nonSysMsgs.slice(lastAsstIdx + 1).some((m) => m.role === 'user');
      if (refs.length > 0 && hasUserAfter) {
        let resolved = null;
        let unique = true;
        for (const ref of refs) {
          const hits = [...this.softLineageEntries.values()].filter(
            (e) => e.principal === principal && e.historyEpoch === historyEpoch && e.markers.has(ref)
          );
          if (hits.length !== 1) {
            unique = false;
            break;
          }
          if (resolved && resolved.runId !== hits[0].runId) {
            unique = false;
            break;
          }
          resolved = hits[0];
        }
        if (unique && resolved && resolved.deliveredVisibleTextHash === sha256Hex(visText)) {
          return { entry: resolved, channel: 'history_marker_sh', userAfterMatch: true };
        }
      }
    }

    return null;
  }

  handleChatCompletion(body, principal = 'bearer-default', responseSpec = {}) {
    const msgs = Array.isArray(body.messages) ? body.messages : [];
    const nonSys = msgs.filter((m) => m && m.role !== 'system' && m.role !== 'developer');
    const { controlsDigest, historyEpoch } = computeControlsAndEpochDigest(body);
    const itemDigests = nonSys.map(canonicalStrictItemDigest);

    // 1. Try Strict Prefix Match in SQLite turn_nodes
    let strictParent = null;
    for (let i = this.turnNodes.length - 1; i >= 0; i--) {
      const node = this.turnNodes[i];
      if (node.principal !== principal || node.controlsDigest !== controlsDigest) continue;
      if (node.deliveredDigests.length >= itemDigests.length) continue;
      let match = true;
      for (let k = 0; k < node.deliveredDigests.length; k++) {
        if (node.deliveredDigests[k] !== itemDigests[k]) {
          match = false;
          break;
        }
      }
      if (match) {
        strictParent = node;
        break;
      }
    }

    let softMatch = null;
    if (!strictParent) {
      softMatch = this.matchSoftLineage(principal, nonSys, historyEpoch);
    }

    const historyHasPriorTurns = nonSys.some((m) => m.role === 'assistant');
    let state;
    let groupingReason;
    let branched = false;

    if (strictParent) {
      branched = strictParent.forkCount > 0;
      strictParent.forkCount++;
      const prevState = structuredClone(this.atomicStates.get(strictParent.checkpointId));
      state = prevState;
      if (branched) {
        state.trajectoryId = crypto.randomUUID();
      }
      state.step += 1;
      groupingReason = nonSys[nonSys.length - 1]?.role === 'tool' ? 'tool_continuation' : 'strict_prefix';
    } else if (softMatch) {
      const prevState = structuredClone(this.atomicStates.get(softMatch.entry.checkpointId));
      state = prevState;
      state.windowIndex += 1;
      state.step += 1;
      groupingReason = `soft_lineage:${softMatch.channel}`;
    } else {
      // New root conversation!
      if (historyHasPriorTurns) {
        const violation = {
          turn: this.nextNodePk,
          reason: 'COLD_START_WITH_PRIOR_ASSISTANT_TURNS',
          assistantCount: nonSys.filter((m) => m.role === 'assistant').length,
        };
        this.antiBanViolations.push(violation);
      }
      state = {
        cascadeId: `cascade-${crypto.randomUUID().slice(0, 8)}`,
        trajectoryId: crypto.randomUUID(),
        windowIndex: 0,
        step: historyHasPriorTurns ? nonSys.length - 1 : 0,
        fresh: !historyHasPriorTurns,
        usedNonGeminiModel: historyHasPriorTurns,
        signedTurns: [],
      };
      groupingReason = 'new_root';
    }

    // 2. wire.rs:840 strip_tampered_thought_signatures + Gemini tool_calls signature check
    for (const m of nonSys) {
      if (m.role !== 'assistant') continue;
      const rc = typeof m.reasoning_content === 'string' ? m.reasoning_content : '';
      const vis = extractText(m.content);
      const thinkingHash = rc.length > 0 ? sha256Hex(rc) : null;
      const visibleHash = vis.length > 0 ? sha256Hex(vis) : null;
      const callsHash = hashCanonicalCalls(m.tool_calls);

      if (Array.isArray(m.tool_calls) && m.tool_calls.length > 0) {
        const msgMarkers = [...extractVaultMarkers(rc), ...extractVaultMarkers(vis)];
        const matchedVaultRec = msgMarkers
          .map((mk) => this.markerVault.get(mk))
          .find(Boolean);

        for (const tc of m.tool_calls) {
          const sig = tc?.extra_content?.google?.thought_signature;
          if (!sig && !matchedVaultRec) {
            const err = new Error('400 Bad Request: Gemini tool_call missing thought_signature');
            err.statusCode = 400;
            throw err;
          }
          if (sig) {
            const sigHash = sha256Hex(sig);
            const tampered = state.signedTurns.some(
              (rec) =>
                rec.signatureHash === sigHash &&
                (rec.visibleHash !== visibleHash ||
                  rec.callsHash !== callsHash ||
                  (rec.thinkingHash !== null && thinkingHash !== null && rec.thinkingHash !== thinkingHash))
            );
            if (tampered) {
              const err = new Error('400 Bad Request: thought_signature stripped due to tampered assistant turn');
              err.statusCode = 400;
              throw err;
            }
          } else if (matchedVaultRec) {
            const thinkingTampered = matchedVaultRec.requiresThinkingMatch
              ? matchedVaultRec.thinkingHash !== thinkingHash
              : matchedVaultRec.thinkingHash !== null &&
                thinkingHash !== null &&
                matchedVaultRec.thinkingHash !== thinkingHash;
            const tampered =
              matchedVaultRec.visibleHash !== visibleHash ||
              matchedVaultRec.callsHash !== callsHash ||
              thinkingTampered;
            if (tampered) {
              const err = new Error('400 Bad Request: thought_signature stripped due to tampered assistant turn');
              err.statusCode = 400;
              throw err;
            }
          }
        }
      }
    }

    // 3. Synthesize upstream response (with <!--sh:...--> / <!--sp:...--> marker & optional tool_calls / reasoning)
    const useVaultWire = Boolean(responseSpec.realStraviaVaultWire ?? this.realStraviaVaultMode);
    const markerPlacement = responseSpec.markerPlacement || 'both'; // 'both' | 'rc_sp_only' | 'content_sh_only'
    const shRef = crypto.randomBytes(14).toString('hex').slice(0, 28);
    const spRef = crypto.randomBytes(12).toString('hex').slice(0, 24);
    const baseReasoning =
      responseSpec.reasoning !== undefined
        ? responseSpec.reasoning
        : `内部推理链 step=${state.step}`;
    const baseVisible =
      responseSpec.content !== undefined
        ? responseSpec.content
        : `这是第 ${this.nextNodePk} 轮正常回复正文，长度超过六十四字节以满足历史尾段强匹配最小答案长度门槛。`;

    let replyReasoning = baseReasoning;
    let replyVisible = baseVisible;
    if (useVaultWire) {
      if (markerPlacement === 'rc_sp_only') {
        replyReasoning = `${baseReasoning || 'thinking'}<!--sp:${spRef}-->`;
        replyVisible = baseVisible;
      } else if (markerPlacement === 'content_sh_only') {
        replyReasoning = baseReasoning;
        replyVisible = `${baseVisible}<!--sh:${shRef}-->`;
      } else {
        if (baseReasoning) {
          replyReasoning = `${baseReasoning}<!--sp:${spRef}--><!--sh:${shRef}-->`;
        }
        replyVisible = responseSpec.omitShMarker ? baseVisible : `${baseVisible}<!--sh:${shRef}-->`;
      }
    } else {
      replyVisible = responseSpec.omitShMarker ? baseVisible : `${baseVisible}<!--sh:${shRef}-->`;
    }
    const replySig = `sig_${crypto.randomBytes(10).toString('hex')}`;

    const assistantOut = {
      role: 'assistant',
      content: replyVisible,
      ...(replyReasoning ? { reasoning_content: replyReasoning } : {}),
    };
    if (Array.isArray(responseSpec.toolCalls) && responseSpec.toolCalls.length > 0) {
      assistantOut.tool_calls = responseSpec.toolCalls.map((tc, idx) => {
        const callObj = {
          id: tc.id || `call_${this.nextNodePk}_${idx}`,
          type: 'function',
          function: {
            name: tc.name || 'vcptools',
            arguments: typeof tc.arguments === 'string' ? tc.arguments : JSON.stringify(tc.arguments || {}),
          },
        };
        if (!useVaultWire) {
          callObj.extra_content = {
            google: { thought_signature: idx === 0 ? replySig : `sig_${crypto.randomBytes(8).toString('hex')}` },
          };
        }
        return callObj;
      });
    }

    const recordedTurnDigest = {
      signatureHash: sha256Hex(replySig),
      thinkingHash: replyReasoning ? sha256Hex(replyReasoning) : null,
      visibleHash: replyVisible ? sha256Hex(replyVisible) : null,
      callsHash: hashCanonicalCalls(assistantOut.tool_calls),
      requiresThinkingMatch: extractVaultMarkers(replyReasoning).length > 0,
    };
    for (const mk of [...extractVaultMarkers(replyReasoning), ...extractVaultMarkers(replyVisible)]) {
      this.markerVault.set(mk, recordedTurnDigest);
    }

    // Record signed turn digest in lifecycle state
    const sigsToRecord =
      assistantOut.tool_calls && !useVaultWire
        ? assistantOut.tool_calls.map((t) => t.extra_content.google.thought_signature)
        : [replySig];
    for (const sigToRecord of sigsToRecord) {
      state.signedTurns.push({
        signatureHash: sha256Hex(sigToRecord),
        thinkingHash: replyReasoning ? sha256Hex(replyReasoning) : null,
        visibleHash: replyVisible ? sha256Hex(replyVisible) : null,
        callsHash: hashCanonicalCalls(assistantOut.tool_calls),
      });
    }
    state.step += 1;

    const checkpointId = crypto.randomUUID();
    this.atomicStates.set(checkpointId, structuredClone(state));

    const deliveredMsgs = [...nonSys, assistantOut];
    const nodePk = this.nextNodePk++;
    this.turnNodes.push({
      nodePk,
      parentPk: strictParent ? strictParent.nodePk : null,
      principal,
      controlsDigest,
      historyEpoch,
      checkpointId,
      forkCount: 0,
      deliveredDigests: deliveredMsgs.map(canonicalStrictItemDigest),
    });

    // Insert into volatile SoftLineageIndex
    const serverOpaqueMap = new Map();
    if (replyReasoning) {
      serverOpaqueMap.set(deliveredMsgs.length - 1, replySig);
    }
    const deliveredWindow = projectUnitsForTailWindow(deliveredMsgs, {
      isServerDelivered: true,
      serverOpaqueMap,
    });
    const runId = `gen-${nodePk}`;
    this.softLineageEntries.set(runId, {
      runId,
      principal,
      historyEpoch,
      checkpointId,
      window: deliveredWindow,
      expiresAtMs: this.nowMs + SOFT_LINEAGE_TTL_MS,
      markers: new Set(extractShMarkers(replyVisible)),
      deliveredVisibleTextHash: sha256Hex(replyVisible),
      pendingToolIds: new Set((assistantOut.tool_calls || []).map((t) => t.id)),
    });

    const record = {
      nodePk,
      parentPk: strictParent ? strictParent.nodePk : null,
      groupingReason,
      cascadeId: state.cascadeId,
      trajectoryId: state.trajectoryId,
      windowIndex: state.windowIndex,
      stepAfter: state.step,
      branched,
      fresh: state.fresh,
    };
    this.auditLog.push(record);

    return {
      record,
      assistantMessage: assistantOut,
    };
  }
}
