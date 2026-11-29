import assert from 'node:assert/strict';
import { startStraviaSimServer } from '../sim/stravia-v078-sim.mjs';
import { startAgyChainGuardServer } from '../agy-chain-guard.mjs';

const VCPTOOLS_SCHEMA = [
  {
    type: 'function',
    function: {
      name: 'vcptools',
      description: 'VCP managed native function calling entry',
      parameters: { type: 'object', additionalProperties: true },
    },
  },
];

async function sendStreamChat(baseUrl, body) {
  const resp = await fetch(baseUrl + '/v1/chat/completions', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Authorization: 'Bearer sk-lab-test-key' },
    body: JSON.stringify({ ...body, stream: true }),
  });
  assert.equal(resp.status, 200);
  const rawSse = await resp.text();
  let content = '';
  const toolCalls = [];
  for (const line of rawSse.split('\n')) {
    const t = line.trim();
    if (!t.startsWith('data:')) continue;
    const p = t.slice(5).trim();
    if (!p || p === '[DONE]') continue;
    const j = JSON.parse(p);
    const d = j.choices?.[0]?.delta;
    if (!d) continue;
    if (d.content) content += d.content;
    if (Array.isArray(d.tool_calls)) toolCalls.push(...d.tool_calls);
  }
  return { content, toolCalls };
}

async function main() {
  const sim = await startStraviaSimServer(0);
  const guard = await startAgyChainGuardServer({ upstreamUrl: sim.url });
  try {
    const sys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_xm_sim_v124\\history.json\n你是Nova。' };
    const u1 = { role: 'user', content: '第1轮 Model A (carbon): 初始化会话' };
    const rA1 = await sendStreamChat(guard.url, {
      model: 'gemini-4-carbon',
      temperature: 0.7,
      tools: VCPTOOLS_SCHEMA,
      messages: [sys, u1],
    });
    const a1Persisted = { role: 'assistant', content: rA1.content + '<!--sh:carbon_sig_1-->' };

    // Switch A -> B (hydrogen) with tool trigger!
    const u2 = { role: 'user', content: '第2轮 Model B (hydrogen): 调个工具查记录 [TRIGGER_VCPTOOL]' };
    const rB2a = await sendStreamChat(guard.url, {
      model: 'gemini-4-hydrogen',
      temperature: 0.7,
      tools: VCPTOOLS_SCHEMA,
      messages: [sys, u1, a1Persisted, u2],
    });
    assert.equal(rB2a.toolCalls.length, 1, 'Model B must emit tool call');

    const b2Tc = { role: 'assistant', content: null, tool_calls: rB2a.toolCalls };
    const b2ToolRaw = { role: 'tool', tool_call_id: rB2a.toolCalls[0].id, content: '{"found":42}' };
    const rB2b = await sendStreamChat(guard.url, {
      model: 'gemini-4-hydrogen',
      temperature: 0.7,
      tools: VCPTOOLS_SCHEMA,
      messages: [sys, u1, a1Persisted, u2, b2Tc, b2ToolRaw],
    });
    const b2ToolSummary = { role: 'tool', tool_call_id: rB2a.toolCalls[0].id, content: '原始结果保留上下文摘要' };
    const b2BatchUser = { role: 'user', content: '<<<[VCP_TOOL_BATCH_START:2026-11-30]>>>\nfound=42\n<<<[VCP_TOOL_BATCH_END:2026-11-30]>>>' };
    const b2FinalPersisted = { role: 'assistant', content: rB2b.content + '<!--sh:hydrogen_sig_2-->' };

    // Switch BACK B -> A (carbon)!
    const u3 = { role: 'user', content: '第3轮切回 Model A (carbon): 汇总刚才 found=42 的结果' };
    const rA3 = await sendStreamChat(guard.url, {
      model: 'gemini-4-carbon',
      temperature: 0.7,
      tools: VCPTOOLS_SCHEMA,
      messages: [sys, u1, a1Persisted, u2, b2Tc, b2ToolSummary, b2BatchUser, b2FinalPersisted, u3],
    });
    const a3Persisted = { role: 'assistant', content: rA3.content + '<!--sh:carbon_sig_3-->' };

    // Switch AGAIN A -> B (hydrogen)!
    const u4 = { role: 'user', content: '第4轮再切回 Model B (hydrogen): 确认最终收尾' };
    await sendStreamChat(guard.url, {
      model: 'gemini-4-hydrogen',
      temperature: 0.7,
      tools: VCPTOOLS_SCHEMA,
      messages: [sys, u1, a1Persisted, u2, b2Tc, b2ToolSummary, b2BatchUser, b2FinalPersisted, u3, a3Persisted, u4],
    });

    const audit = sim.sim.upstreamWireAudit;
    // Calls:
    // #1 (pk=1): carbon Turn 1 -> parentPk: null, freshAtRoot: true, stepAfter: 1
    // #2 (pk=2): hydrogen Turn 2a (handoff!) -> parentPk: null, freshAtRoot: true, stepAfter: 1
    // #3 (pk=3): hydrogen Turn 2b (tool cont) -> parentPk: 2, stepAfter: 3
    // #4 (pk=4): carbon Turn 3 (sync B->A!) -> parentPk: 1 (HITS CARBON TURN 1 NODE!), stepAfter: 3
    // #5 (pk=5): hydrogen Turn 4 (sync A->B!) -> parentPk: 3 (HITS HYDROGEN TURN 2b NODE!), stepAfter: 5
    assert.deepEqual(audit.map((x) => x.parentPk), [null, null, 2, 1, 3], 'Exact dual-DAG parentPk chain across A -> B(tool) -> A -> B!');
    assert.equal(audit[0].freshAtRoot, true, 'Model A root must be fresh=true');
    assert.equal(audit[1].freshAtRoot, true, 'Model B mid-topic switch root MUST ALSO be fresh=true!');
    assert.equal(audit.every((x) => x.isDispatchId === true), true, 'ALL 5 cross-model calls must use 5-part Dispatch ID (zero Fallback)!');
    assert.equal(audit.every((x) => x.usedNonGeminiModel === false), true, 'ZERO used_non_gemini_model poisoning across switches!');
    assert.equal(audit.every((x) => x.allThoughtSignaturesIntact === true), true, '100% thoughtSignatures preserved on both DAGs!');
    assert.equal(audit[3].cascadeId, audit[0].cascadeId, 'Model A retains identical cascadeId after returning from Model B!');
    assert.equal(audit[4].cascadeId, audit[1].cascadeId, 'Model B retains identical cascadeId after returning from Model A!');
    assert.deepEqual(audit.map((x) => x.postFinishStep), [1, 1, 3, 3, 5], 'Exact Antigravity lifecycle step progression [1, 1, 3, 3, 5]!');

    console.log('CROSS_MODEL_STRAVIA_SIM_ALL_PASSED');
    console.log(JSON.stringify({
      parentPks: audit.map((x) => x.parentPk),
      steps: audit.map((x) => x.postFinishStep),
      freshRoots: [audit[0].freshAtRoot, audit[1].freshAtRoot],
      guardStats: guard.guard.stats,
    }));
  } finally {
    guard.server.close();
    sim.server.close();
  }
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
