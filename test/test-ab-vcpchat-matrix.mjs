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
  const resp = await fetch(`${baseUrl}/v1/chat/completions`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: 'Bearer sk-lab-test-key',
    },
    body: JSON.stringify({ ...body, stream: true }),
  });
  assert.equal(resp.status, 200, `Expected HTTP 200 from ${baseUrl}`);
  const rawSse = await resp.text();
  let reasoning = '';
  let content = '';
  const toolCalls = [];

  for (const line of rawSse.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed.startsWith('data:')) continue;
    const p = trimmed.slice(5).trim();
    if (!p || p === '[DONE]') continue;
    const j = JSON.parse(p);
    const d = j.choices?.[0]?.delta;
    if (!d) continue;
    if (d.reasoning_content) reasoning += d.reasoning_content;
    if (d.content) content += d.content;
    if (Array.isArray(d.tool_calls)) {
      for (const tc of d.tool_calls) {
        toolCalls.push(tc);
      }
    }
  }
  return { reasoning, content, toolCalls };
}

function makeTray(clockStr, ragChunkId, extraNote = '') {
  return {
    role: 'user',
    content: [
      `[系统提示:]`,
      `<!-- VCP_RAG_BLOCK_START {"dbName":"Nova的知识"} -->\n[检索到记忆片段 #${ragChunkId}]: 历史长期记忆固定段落内容_${ragChunkId}。\n<!-- VCP_RAG_BLOCK_END -->\n————————以上是过往记忆区————————`,
      `今天是2026/11/29,星期日。现在是${clockStr}。`,
      `【节点 Master 窗口简报】\n活跃应用: electron, chrome ${extraNote}`.trim(),
    ].join('\n\n'),
  };
}

// Run identical 5-step VCPChat workload against an endpoint (either raw Stravia Sim or AgyChainGuard -> Stravia Sim)
async function runVcpChatWorkload(endpointUrl, topicSuffix) {
  const baseSys = `当前聊天记录文件路径: C:\\app\\vcp\\topics\\topic_${topicSuffix}\\history.json\n你是VCP的AI女仆Nova。`;
  const expandedSys = `${baseSys}\n\n# VCP 额外展开工具箱组\n- ScreenPilot: 桌面视觉点击工具说明...`;

  const u1 = { role: 'user', content: '早安 Nova！帮我看看今天链路状态怎么样？[OneRing通知:Sam于07:00:01发送]' };
  const u2 = { role: 'user', content: '太棒了，那如果进入第二轮对话，前缀还能对齐吗？[OneRing通知:Sam于07:00:15发送]' };
  const u3 = { role: 'user', content: '现在试一下调用原生工具查一条记录吧！[TRIGGER_VCPTOOL] [OneRing通知:Sam于07:00:30发送]' };
  const u4 = { role: 'user', content: '收到工具结果啦！我们继续第四轮总结吧！[OneRing通知:Sam于07:00:45发送]' };
  const u3Rewind = { role: 'user', content: '（撤回重发第3轮）这次不调工具，直接给我一句简短结论就好！[OneRing通知:Sam于07:01:00发送]' };

  // --- Turn 1: Fresh start with Tray #1 at index 1 ---
  const r1 = await sendStreamChat(endpointUrl, {
    model: 'gemini-4-hydrogen',
    temperature: 0.7,
    reasoning_effort: 'high',
    tools: VCPTOOLS_SCHEMA,
    tool_choice: 'auto',
    messages: [
      { role: 'system', content: baseSys },
      makeTray('07:00:01', 'RAG_A'),
      u1,
    ],
  });

  // --- Turn 2: Tray moves to DEPTH=1 with new clock + shared RAG_A + new RAG_B; VChat strips reasoning_content! ---
  const a1Vchat = { role: 'assistant', content: r1.content }; // VChat history omits reasoning_content
  const r2 = await sendStreamChat(endpointUrl, {
    model: 'gemini-4-hydrogen',
    temperature: 0.7,
    reasoning_effort: 'high',
    tools: VCPTOOLS_SCHEMA,
    tool_choice: 'auto',
    messages: [
      { role: 'system', content: baseSys },
      u1,
      a1Vchat,
      makeTray('07:00:15', 'RAG_A'), // same RAG_A + new clock!
      u2,
    ],
  });

  // --- Turn 3a: Dynamic system toolbox unfolds! + Native FC vcptools emitted! ---
  const a2Vchat = { role: 'assistant', content: r2.content };
  const turn3aMessages = [
    { role: 'system', content: expandedSys }, // System mutated!
    u1,
    a1Vchat,
    u2,
    a2Vchat,
    makeTray('07:00:30', 'RAG_B', '(新窗口)'),
    u3,
  ];
  const r3a = await sendStreamChat(endpointUrl, {
    model: 'gemini-4-hydrogen',
    temperature: 0.7,
    reasoning_effort: 'high',
    tools: VCPTOOLS_SCHEMA,
    tool_choice: 'auto',
    messages: turn3aMessages,
  });
  assert.equal(r3a.toolCalls.length, 1, 'Expected 1 native tool_call in Turn 3a');

  // --- Turn 3b: VCPToolBox nativeToolLoop sends assistant(tool_calls, NO reasoning_content) + role:"tool"(raw JSON) ---
  const a3aToolLoop = {
    role: 'assistant',
    content: null,
    tool_calls: r3a.toolCalls, // carries extra_content.google.thought_signature, but NO reasoning_content
  };
  const rawToolReceipt = {
    role: 'tool',
    tool_call_id: r3a.toolCalls[0].id,
    content: JSON.stringify({ status: 'ok', records: [{ id: 'rec_01', tool: 'ToolCallRecordQuery' }] }),
  };
  const r3b = await sendStreamChat(endpointUrl, {
    model: 'gemini-4-hydrogen',
    temperature: 0.7,
    reasoning_effort: 'high',
    tools: VCPTOOLS_SCHEMA,
    tool_choice: 'auto',
    messages: [...turn3aMessages, a3aToolLoop, rawToolReceipt],
  });

  // --- Turn 4: VChat frontend projects Turn 3 as assistant(tool_calls) -> tool("原始结果保留上下文摘要") -> user(可见回执) -> assistant_3b ---
  const compactedTool = {
    role: 'tool',
    tool_call_id: r3a.toolCalls[0].id,
    content: '原始结果保留上下文摘要',
  };
  const visibleToolBatchUser = {
    role: 'user',
    content: '<<<[VCP_TOOL_BATCH_START:2026-11-29T07:00:32+08:00]>>>\n[本轮工具调用摘要:] ToolCallRecordQuery 调用成功。\n<<<[VCP_TOOL_BATCH_END:2026-11-29T07:00:32+08:00]>>>',
  };
  const a3bVchat = { role: 'assistant', content: r3b.content };
  await sendStreamChat(endpointUrl, {
    model: 'gemini-4-hydrogen',
    temperature: 0.7,
    reasoning_effort: 'high',
    tools: VCPTOOLS_SCHEMA,
    tool_choice: 'auto',
    messages: [
      { role: 'system', content: expandedSys },
      u1,
      a1Vchat,
      u2,
      a2Vchat,
      u3,
      a3aToolLoop,
      compactedTool,
      visibleToolBatchUser,
      a3bVchat,
      makeTray('07:00:45', 'RAG_B'),
      u4,
    ],
  });

  // --- Turn 5 (Branch/Rewind): User rewinds back to after Turn 2 and sends u3Rewind! ---
  await sendStreamChat(endpointUrl, {
    model: 'gemini-4-hydrogen',
    temperature: 0.7,
    reasoning_effort: 'high',
    tools: VCPTOOLS_SCHEMA,
    tool_choice: 'auto',
    messages: [
      { role: 'system', content: expandedSys },
      u1,
      a1Vchat,
      u2,
      a2Vchat,
      makeTray('07:01:00', 'RAG_C'),
      u3Rewind,
    ],
  });
}

async function main() {
  // 1. Group A: Raw VCPChat -> Stravia v0.7.8 Sim
  const simA = await startStraviaSimServer(0);
  // 2. Group B: Raw VCPChat -> AgyChainGuard -> Stravia v0.7.8 Sim
  const simB = await startStraviaSimServer(0);
  const guardB = await startAgyChainGuardServer({ upstreamUrl: simB.url, midTopicPolicy: 'passthrough_warn' });
  // 3. Group C (Mid-Topic Entry Test): Old 40-turn topic switched onto Antigravity: Raw vs Bootstrap
  const simC_raw = await startStraviaSimServer(0);
  const simC_boot = await startStraviaSimServer(0);
  const guardC_boot = await startAgyChainGuardServer({ upstreamUrl: simC_boot.url, midTopicPolicy: 'bootstrap_fresh_context' });

  try {
    await runVcpChatWorkload(simA.url, 'groupA_raw');
    await runVcpChatWorkload(guardB.url, 'groupB_guarded');

    // Mid-topic entry test (2 turns starting from existing history)
    const legacyMsgsTurn1 = [
      { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\old_topic\\history.json\n你是Nova。' },
      { role: 'user', content: '旧话题第1句' },
      { role: 'assistant', content: '旧话题第1句回复（由其他模型生成）' },
      makeTray('07:05:00', 'RAG_OLD'),
      { role: 'user', content: '中途切到反重力模型的第1句提问' },
    ];
    const rOldA = await sendStreamChat(simC_raw.url, { model: 'gemini-4-hydrogen', messages: legacyMsgsTurn1 });
    await sendStreamChat(simC_raw.url, {
      model: 'gemini-4-hydrogen',
      messages: [
        legacyMsgsTurn1[0],
        legacyMsgsTurn1[1],
        legacyMsgsTurn1[2],
        legacyMsgsTurn1[4],
        { role: 'assistant', content: rOldA.content },
        makeTray('07:05:10', 'RAG_OLD'),
        { role: 'user', content: '中途切到反重力模型的第2句追问' },
      ],
    });

    const rOldB = await sendStreamChat(guardC_boot.url, { model: 'gemini-4-hydrogen', messages: legacyMsgsTurn1 });
    await sendStreamChat(guardC_boot.url, {
      model: 'gemini-4-hydrogen',
      messages: [
        legacyMsgsTurn1[0],
        legacyMsgsTurn1[1],
        legacyMsgsTurn1[2],
        legacyMsgsTurn1[4],
        { role: 'assistant', content: rOldB.content },
        makeTray('07:05:10', 'RAG_OLD'),
        { role: 'user', content: '中途切到反重力模型的第2句追问' },
      ],
    });

    const auditA = simA.sim.upstreamWireAudit;
    const auditB = simB.sim.upstreamWireAudit;
    const auditCRaw = simC_raw.sim.upstreamWireAudit;
    const auditCBoot = simC_boot.sim.upstreamWireAudit;

    // Assertions for Group B (Guarded)!
    // Nodes: 1 (Turn1), 2 (Turn2->parent 1), 3 (Turn3a->parent 2), 4 (Turn3b tool->parent 3), 5 (Turn4->parent 4), 6 (Turn5 rewind->parent 2!)
    assert.deepEqual(
      auditB.map((x) => x.parentPk),
      [null, 1, 2, 3, 4, 2],
      `Expected exact turn_nodes DAG [null, 1, 2, 3, 4, 2], got ${JSON.stringify(auditB.map((x) => x.parentPk))}`
    );
    assert.equal(auditB.every((x) => x.isDispatchId === true), true, 'Every guarded call must emit Dispatch requestId');
    assert.equal(auditB.every((x) => x.allThoughtSignaturesIntact === true), true, 'Every guarded call must keep 100% thoughtSignatures');
    assert.equal(auditB.every((x) => x.usedNonGeminiModel === false), true, 'Guarded fresh chain must keep used_non_gemini_model=false');
    // Unique cascadeId across all 6 calls in Group B!
    assert.equal(new Set(auditB.map((x) => x.cascadeId)).size, 1, 'All 6 guarded calls (incl. tool loop & rewind) share 1 cascadeId');

    // Assertions for Mid-Topic Entry:
    assert.equal(auditCRaw.every((x) => x.postFinishStep === null && !x.isDispatchId), true, 'Raw mid-topic entry poisons step=null');
    assert.deepEqual(auditCBoot.map((x) => x.postFinishStep), [1, 3], 'Bootstrap handoff achieves step 1 -> 3 (user+assistant trajectory steps)');

    const summary = {
      groupA_rawVcpChat: auditA.map((r) => ({
        req: r.nodePk,
        parentPk: r.parentPk,
        grouping: r.groupingReason,
        hostIdx: r.hostIndex,
        stepAfter: r.postFinishStep,
        dispatchId: r.isDispatchId,
        sigsKept: `${r.preservedThoughtSignatures}/${r.histAssistantCount}`,
      })),
      groupB_withAgyChainGuard: auditB.map((r) => ({
        req: r.nodePk,
        parentPk: r.parentPk,
        grouping: r.groupingReason,
        hostIdx: r.hostIndex,
        stepAfter: r.postFinishStep,
        dispatchId: r.isDispatchId,
        sigsKept: `${r.preservedThoughtSignatures}/${r.histAssistantCount}`,
      })),
      guardBStats: guardB.guard.stats,
      midTopicRawSteps: auditCRaw.map((r) => ({ req: r.nodePk, parentPk: r.parentPk, stepAfter: r.postFinishStep, dispatchId: r.isDispatchId })),
      midTopicBootstrapSteps: auditCBoot.map((r) => ({ req: r.nodePk, parentPk: r.parentPk, stepAfter: r.postFinishStep, dispatchId: r.isDispatchId })),
    };

    console.log('AB_MATRIX_ALL_ASSERTIONS_PASSED');
    console.log(JSON.stringify(summary, null, 2));
  } finally {
    simA.server.close();
    guardB.server.close();
    simB.server.close();
    simC_raw.server.close();
    guardC_boot.server.close();
    simC_boot.server.close();
  }
}

main().catch((err) => {
  console.error('TEST_FAILED:', err);
  process.exit(1);
});

