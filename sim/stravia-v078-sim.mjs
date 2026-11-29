import crypto from 'node:crypto';
import http from 'node:http';
import {
  decodeOpenAIRequest,
  appendHistoryContextHash,
  computeControlsHashes,
  serializeHistoryUnits,
  sha256Buffers,
  hashHex,
} from './stravia-canonical-core.mjs';

const HISTORY_SEED = sha256Buffers([Buffer.from('stravia-generation-chain-history-v1', 'utf8')]);

function itemsEqual(leftItems, rightItems) {
  const leftUnits = leftItems.flatMap(serializeHistoryUnits);
  const rightUnits = rightItems.flatMap(serializeHistoryUnits);
  if (leftUnits.length !== rightUnits.length) return false;
  for (let i = 0; i < leftUnits.length; i++) {
    if (leftUnits[i] !== rightUnits[i]) return false;
  }
  return true;
}

function isUserPrompt(item) {
  return item.role === 'user';
}

export class StraviaV078Simulator {
  constructor() {
    this.turnNodes = []; // persisted GenerationChain response nodes
    this.promptAdmissions = []; // persisted prompt_admissions rows
    this.lifecycleCells = new Map(); // cascade_id -> Antigravity State
    this.upstreamWireAudit = []; // records every simulated upstream CloudCode dispatch
    this.nextNodePk = 1;
    this.nextRevision = 1;
  }

  // 1. GenerationChain::discover_parent (store.rs:677-895)
  discoverGenerationParent(aiReq) {
    const limit = Math.max(0, aiReq.items.length - 1);
    if (limit === 0) return null;

    const { controlsFingerprint } = computeControlsHashes(aiReq);
    const prefixUnits = [];
    const contextFingerprints = [];
    let ctx = HISTORY_SEED;
    let units = 0;
    for (let i = 0; i < limit; i++) {
      const r = appendHistoryContextHash(ctx, aiReq.items[i]);
      ctx = r.hash;
      units += r.units;
      prefixUnits.push(units);
      contextFingerprints.push({ hex: hashHex(ctx), units });
    }

    // Search newest-first longest prefix candidate matching controls + units + canonical items
    let best = null;
    for (let idx = this.turnNodes.length - 1; idx >= 0; idx--) {
      const cand = this.turnNodes[idx];
      if (cand.controlsFingerprint !== controlsFingerprint) continue;
      const pos = prefixUnits.findIndex((u, i) => u === cand.clientItemUnits && contextFingerprints[i].hex === cand.contextFingerprint);
      if (pos === -1) continue;
      const matchedItems = pos + 1;
      if (!itemsEqual(cand.clientItems, aiReq.items.slice(0, matchedItems))) continue;
      if (!best || matchedItems > best.matchedItems) {
        best = { node: cand, matchedItems };
      }
    }
    return best;
  }

  // 2. GenerationChainWrite::admit_user_prompt (admission.rs:202-360)
  admitUserPrompt(aiReq, discoveredGenParent) {
    const { admissionControlsDigest } = computeControlsHashes(aiReq);
    let ctx = HISTORY_SEED;
    let units = 0;
    const prefixes = [];
    for (let i = 0; i < aiReq.items.length; i++) {
      const r = appendHistoryContextHash(ctx, aiReq.items[i]);
      ctx = r.hash;
      units += r.units;
      prefixes.push({ count: units, digest: hashHex(ctx), itemEnd: i + 1 });
    }
    const fullDigest = hashHex(ctx);
    const nowMs = Date.now();

    let parentAdmission = null;
    let deltaStart = 0;

    if (discoveredGenParent && discoveredGenParent.node.admissionId) {
      parentAdmission = this.promptAdmissions.find((a) => a.id === discoveredGenParent.node.admissionId) || null;
      deltaStart = discoveredGenParent.matchedItems;
    } else {
      // Prefix scan fallback in prompt_admissions (when turn_nodes missed, e.g. stripped reasoning_content)
      for (let pIdx = prefixes.length - 2; pIdx >= 0; pIdx--) {
        const pref = prefixes[pIdx];
        const hit = [...this.promptAdmissions].reverse().find(
          (a) => a.controls_digest === admissionControlsDigest && a.history_count === pref.count && a.prefix_digest === pref.digest
        );
        if (hit) {
          parentAdmission = hit;
          deltaStart = pref.itemEnd;
          break;
        }
      }
    }

    const id = crypto.randomUUID();
    const deltaItems = aiReq.items.slice(deltaStart);
    const promptInc = deltaItems.filter(isUserPrompt).length;

    let entry;
    if (parentAdmission) {
      const isNewLogicalTurn = promptInc > 0;
      entry = {
        id,
        parent_id: parentAdmission.id,
        ordinal: parentAdmission.ordinal + promptInc,
        user_turn_index: parentAdmission.user_turn_index + promptInc,
        history_count: units,
        prefix_digest: fullDigest,
        controls_digest: admissionControlsDigest,
        conversation_id: parentAdmission.conversation_id,
        context_window_id: parentAdmission.context_window_id,
        context_window_index: parentAdmission.context_window_index,
        logical_turn_id: isNewLogicalTurn ? id : parentAdmission.logical_turn_id,
        host_index: parentAdmission.host_index + 1,
        created_at_ms: nowMs,
      };
    } else {
      const totalPrompts = aiReq.items.filter(isUserPrompt).length;
      const windowId = crypto.randomUUID();
      entry = {
        id,
        parent_id: null,
        ordinal: totalPrompts,
        user_turn_index: totalPrompts,
        history_count: units,
        prefix_digest: fullDigest,
        controls_digest: admissionControlsDigest,
        conversation_id: id,
        context_window_id: windowId,
        context_window_index: 0,
        logical_turn_id: id,
        host_index: 0,
        created_at_ms: nowMs,
      };
    }
    this.promptAdmissions.push(entry);
    return entry;
  }

  // 3. Antigravity lifecycle.rs State::new + State::begin + State::finish
  runAntigravityLifecycleBegin(aiReq, admission, parentAtomicCheckpoint = null) {
    const turnId = crypto.randomUUID().replace(/-/g, '').slice(0, 28);
    const userCount = aiReq.items.filter(isUserPrompt).length;
    const hasAssistantOrTool = aiReq.items.some(
      (it) => it.role === 'assistant' || it.role === 'tool' || it.tool_call_id != null || (it.tool_calls && it.tool_calls.length > 0)
    );
    const fresh =
      admission.host_index === 0 &&
      admission.context_window_index === 0 &&
      admission.ordinal > 0 &&
      admission.ordinal === userCount &&
      !hasAssistantOrTool;

    const resultCounts = new Map();
    for (const it of aiReq.items) {
      if (it.tool_call_id) {
        resultCounts.set(it.tool_call_id, (resultCounts.get(it.tool_call_id) || 0) + 1);
      }
    }

    let state = parentAtomicCheckpoint ? structuredClone(parentAtomicCheckpoint) : (admission.parent_id ? this.lifecycleCells.get(admission.conversation_id) : null);
    if (!state) {
      state = {
        version: 1,
        trajectory_id: crypto.randomUUID(),
        cascade_id: admission.conversation_id,
        window_id: admission.context_window_id,
        logical_turn_id: admission.logical_turn_id,
        last_execution_id: null,
        generations: fresh ? 0 : null,
        step: fresh ? 0 : null,
        used_claude: false,
        used_claude_conservative: !fresh,
        used_non_gemini_model: !fresh,
        current: null,
        pending_tools: [],
      };
    }

    const gap = state.current != null && state.current.host_index + 1 !== admission.host_index;
    if (gap) {
      state.generations = null;
      state.step = null;
      state.used_claude_conservative = true;
      state.used_non_gemini_model = true;
    }
    if (state.current != null && !state.current.finished) {
      state.step = null;
    }
    if (state.window_id !== admission.context_window_id) {
      state.window_id = admission.context_window_id;
      state.step = null;
    }
    if (state.logical_turn_id !== admission.logical_turn_id) {
      const prev = state.logical_turn_id;
      state.logical_turn_id = admission.logical_turn_id;
      state.last_execution_id = gap ? null : prev;
      state.step = state.step != null ? state.step + 1 : null;
    }

    for (const pending of state.pending_tools) {
      if (state.step == null) break;
      const count = resultCounts.get(pending.id) || 0;
      if (count < pending.history_results) {
        state.step = null;
      } else if (count > pending.prior_results) {
        state.step = state.step != null ? state.step + 1 : null;
        pending.consumed = true;
      }
    }
    if (state.step == null) {
      state.pending_tools = [];
    } else {
      state.pending_tools = state.pending_tools.filter((p) => !p.consumed);
    }

    const ordinal = state.generations;
    state.generations = state.generations != null ? state.generations + 1 : null;
    state.current = {
      id: turnId,
      host_index: admission.host_index,
      ordinal,
      input_step: state.step,
      finished: false,
    };

    const labels = {
      request_id: ordinal != null ? `${state.trajectory_id}-${ordinal}` : null,
      cascade_id: state.cascade_id,
      trajectory_id: state.trajectory_id,
      last_step_index: state.current.input_step != null ? String(state.current.input_step) : null,
      last_execution_id: state.last_execution_id,
      used_claude: state.used_claude,
      used_claude_conservative: state.used_claude_conservative,
      used_non_gemini_model: state.used_non_gemini_model,
    };

    // wire.rs AgentRequestId::Dispatch vs Fallback
    const wireRequestId =
      state.current.input_step != null
        ? `agent/${state.cascade_id}/${Date.now()}/${state.trajectory_id}/${state.current.input_step + 1}`
        : `agent/${crypto.randomUUID()}`;

    this.lifecycleCells.set(admission.conversation_id, state);
    return { state, turnId, resultCounts, labels, wireRequestId, fresh };
  }

  runAntigravityLifecycleFinish(cascadeId, turnId, resultCounts, emittedToolCalls) {
    const state = this.lifecycleCells.get(cascadeId);
    if (!state || !state.current || state.current.id !== turnId) return;
    state.step = state.current.input_step != null ? state.current.input_step + 1 : null;
    state.current.finished = true;
    state.pending_tools = state.pending_tools.filter((p) => p.generation !== turnId);

    if (state.step != null && Array.isArray(emittedToolCalls) && emittedToolCalls.length > 0) {
      const baselines = new Map();
      for (const tc of emittedToolCalls) {
        const histCount = resultCounts.get(tc.id) || 0;
        const base = baselines.has(tc.id) ? baselines.get(tc.id) : histCount;
        state.pending_tools.push({
          id: tc.id,
          prior_results: base,
          history_results: histCount,
          generation: turnId,
          consumed: false,
        });
        baselines.set(tc.id, base + 1);
      }
    }
    state.revision = this.nextRevision++;
  }

  // Full request execution (returns OpenAI response object + records audit)
  handleChatCompletion(body) {
    const aiReq = decodeOpenAIRequest(body);
    const genParent = this.discoverGenerationParent(aiReq);
    const admission = this.admitUserPrompt(aiReq, genParent);
    const lc = this.runAntigravityLifecycleBegin(aiReq, admission, genParent?.node?.atomicCheckpoint || null);

    // Check how many historical assistant turns exist and whether their Gemini thoughtSignatures survived!
    const histAssistantCount = aiReq.items.filter((it) => it.role === 'assistant').length;
    let preservedThoughtSignatures = 0;
    if (genParent) {
      preservedThoughtSignatures = genParent.node.effectiveThoughtSignatures;
    } else {
      // Without turn_node parent, only inline extra_content.google.thought_signature on tool_calls survives
      for (const it of aiReq.items) {
        if (it.role === 'assistant' && Array.isArray(it.tool_calls)) {
          for (const tc of it.tool_calls) {
            if (tc.extra_content?.google?.thought_signature) preservedThoughtSignatures++;
          }
        }
      }
    }

    // Decide Mock Gemini output based on last message directive (e.g. "[CALL_TOOL:calc]" vs normal text)
    const lastItem = aiReq.items[aiReq.items.length - 1];
    const lastText = lastItem?.content?.kind === 'text' ? lastItem.content.text : JSON.stringify(lastItem?.content);
    const shouldCallTool =
      lastItem?.role === 'user' &&
      lastText.includes('[TRIGGER_VCPTOOL]') &&
      Array.isArray(aiReq.tools) &&
      aiReq.tools.length > 0;

    const nodePk = this.nextNodePk++;
    const nodeId = `node_${nodePk}_${crypto.randomUUID().slice(0, 8)}`;
    const newSig = `sig_gemini_pk${nodePk}_${crypto.randomBytes(6).toString('hex')}`;
    const reasoningText = `Thinking for node ${nodePk} (step=${lc.labels.last_step_index ?? 'NULL'}).`;

    let outputText = '';
    let emittedToolCalls = [];
    if (shouldCallTool) {
      emittedToolCalls = [
        {
          id: `call_sim_${nodePk}`,
          name: aiReq.tools[0].name,
          arguments: JSON.stringify({ maid: 'Nova', tool_name: 'ToolCallRecordQuery', limit: 1 }),
          extra_content: { google: { thought_signature: newSig } },
        },
      ];
    } else {
      outputText = `Mock Gemini response #${nodePk} (dispatch=${!lc.wireRequestId.startsWith('agent/') || lc.wireRequestId.split('/').length === 5}).`;
    }

    // Commit turn_node (stream.rs:309 client_history_output_item includes Thinking + Text + tool_calls!)
    const clientOutputBlocks = [{ type: 'thinking', thinking: reasoningText, signature: null }];
    if (outputText) clientOutputBlocks.push({ type: 'text', text: outputText });
    const clientOutputItem = {
      role: 'assistant',
      content: { kind: 'blocks', blocks: clientOutputBlocks },
      tool_calls: emittedToolCalls.length > 0 ? emittedToolCalls : null,
      tool_call_id: null,
    };

    const fullClientItems = [...aiReq.items, clientOutputItem];
    const { controlsFingerprint } = computeControlsHashes(aiReq);
    let ctx = HISTORY_SEED;
    let totalUnits = 0;
    for (const it of fullClientItems) {
      const r = appendHistoryContextHash(ctx, it);
      ctx = r.hash;
      totalUnits += r.units;
    }

    const newNode = {
      nodePk,
      nodeId,
      parentPk: genParent ? genParent.node.nodePk : null,
      admissionId: admission.id,
      controlsFingerprint,
      contextFingerprint: hashHex(ctx),
      clientItemUnits: totalUnits,
      clientItems: fullClientItems,
      effectiveThoughtSignatures: preservedThoughtSignatures + 1,
    };
    this.runAntigravityLifecycleFinish(admission.conversation_id, lc.turnId, lc.resultCounts, emittedToolCalls);
    const finalState = this.lifecycleCells.get(admission.conversation_id);
    newNode.atomicCheckpoint = structuredClone(finalState);
    this.turnNodes.push(newNode);

    const auditRecord = {
      nodePk,
      parentPk: newNode.parentPk,
      groupingReason: genParent ? (lastItem?.role === 'tool' ? 'tool_continuation' : 'new_user') : 'new_root',
      admissionId: admission.id,
      admissionParentId: admission.parent_id,
      admissionOrdinal: admission.ordinal,
      cascadeId: admission.conversation_id,
      hostIndex: admission.host_index,
      freshAtRoot: lc.fresh,
      wireRequestId: lc.wireRequestId,
      isDispatchId: lc.wireRequestId.split('/').length === 5,
      inputStepIndex: lc.labels.last_step_index,
      postFinishStep: finalState.step,
      generations: finalState.generations,
      usedNonGeminiModel: finalState.used_non_gemini_model,
      histAssistantCount,
      preservedThoughtSignatures,
      allThoughtSignaturesIntact: preservedThoughtSignatures === histAssistantCount,
      inputMsgCount: body.messages?.length || 0,
    };
    this.upstreamWireAudit.push(auditRecord);

    return {
      nodeId,
      reasoningText,
      outputText,
      emittedToolCalls,
      auditRecord,
      stream: aiReq.stream.enabled,
      model: body.model,
    };
  }
}

export function startStraviaSimServer(port = 0) {
  const sim = new StraviaV078Simulator();
  const server = http.createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/__debug/ledger') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({
        audit: sim.upstreamWireAudit,
        turnNodesCount: sim.turnNodes.length,
        admissionsCount: sim.promptAdmissions.length,
      }, null, 2));
      return;
    }

    if (req.method === 'POST' && req.url === '/v1/chat/completions') {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        try {
          const body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
          const result = sim.handleChatCompletion(body);

          if (result.stream) {
            res.writeHead(200, {
              'Content-Type': 'text/event-stream; charset=utf-8',
              'Cache-Control': 'no-cache',
              Connection: 'keep-alive',
            });
            const id = `chatcmpl-${result.nodeId}`;
            const created = Math.floor(Date.now() / 1000);

            // Chunk 1: reasoning_content
            res.write(`data: ${JSON.stringify({
              id,
              object: 'chat.completion.chunk',
              created,
              model: result.model,
              choices: [{ index: 0, delta: { role: 'assistant', reasoning_content: result.reasoningText }, finish_reason: null }],
            })}\n\n`);

            // Chunk 2: tool_calls or content
            if (result.emittedToolCalls.length > 0) {
              const tc = result.emittedToolCalls[0];
              res.write(`data: ${JSON.stringify({
                id,
                object: 'chat.completion.chunk',
                created,
                model: result.model,
                choices: [{
                  index: 0,
                  delta: {
                    tool_calls: [{
                      index: 0,
                      id: tc.id,
                      type: 'function',
                      function: { name: tc.name, arguments: tc.arguments },
                      extra_content: tc.extra_content,
                    }],
                  },
                  finish_reason: 'tool_calls',
                }],
              })}\n\n`);
            } else {
              res.write(`data: ${JSON.stringify({
                id,
                object: 'chat.completion.chunk',
                created,
                model: result.model,
                choices: [{ index: 0, delta: { content: result.outputText }, finish_reason: 'stop' }],
              })}\n\n`);
            }
            res.write('data: [DONE]\n\n');
            res.end();
          } else {
            res.writeHead(200, { 'Content-Type': 'application/json' });
            res.end(JSON.stringify({
              id: `chatcmpl-${result.nodeId}`,
              object: 'chat.completion',
              created: Math.floor(Date.now() / 1000),
              model: result.model,
              choices: [{
                index: 0,
                message: {
                  role: 'assistant',
                  reasoning_content: result.reasoningText,
                  content: result.outputText || null,
                  ...(result.emittedToolCalls.length > 0
                    ? {
                        tool_calls: result.emittedToolCalls.map((tc) => ({
                          id: tc.id,
                          type: 'function',
                          function: { name: tc.name, arguments: tc.arguments },
                          extra_content: tc.extra_content,
                        })),
                      }
                    : {}),
                },
                finish_reason: result.emittedToolCalls.length > 0 ? 'tool_calls' : 'stop',
              }],
            }));
          }
        } catch (err) {
          res.writeHead(400, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: { message: String(err?.message || err) } }));
        }
      });
      return;
    }

    res.writeHead(404);
    res.end('Not Found');
  });

  return new Promise((resolve) => {
    server.listen(port, '127.0.0.1', () => {
      const addr = server.address();
      resolve({ sim, server, port: addr.port, url: `http://127.0.0.1:${addr.port}` });
    });
  });
}

