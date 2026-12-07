import assert from 'node:assert/strict';
import { AgyChainGuard } from '../agy-chain-guard.mjs';
import { StraviaV0710Simulator } from '../sim/stravia-v0710-sim.mjs';

const TOPIC_HEADER = '当前聊天记录文件路径: D:\\vcp\\topics\\topic_1796654532947\\history.json';
const SYS_MSG = { role: 'system', content: 'You are Nova.\n' + TOPIC_HEADER };
const TOOLS_DEF = [
  {
    type: 'function',
    function: {
      name: 'vcptools',
      parameters: { type: 'object', additionalProperties: true },
    },
  },
];

function makeCheckpointMsg(summaryText = 'Checkpoint summary of prior 20 turns.') {
  return {
    role: 'user',
    content:
      '[系统提示:][VCHAT上下文智能压缩块]\n以下是之前对话的状态快照，用于接续工作。\n<context_checkpoint>\n' +
      summaryText +
      '\n</context_checkpoint>',
  };
}

// ============================================================================
// Scenario 1: 532KB heavy 14-step native FC turn before compaction
// -> v1.3.11 failed with hot_tail_exceeds_380kb_ceiling (history_count=2 new_root)
// -> v1.3.12 slices closed atomic tool substeps from tail -> 100% SoftLineage hit!
// ============================================================================
{
  const sim = new StraviaV0710Simulator();
  const guard = new AgyChainGuard({
    upstreamUrl: 'http://127.0.0.1:23471',
    midTopicPolicy: 'bootstrap_fresh_context',
    softLineageCompaction: true,
    straviaEpochProvider: () => 'proc:boot1:920953:178188269',
    noStateFile: true,
  });

  const clientHistory = [SYS_MSG, { role: 'user', content: 'nova帮我全链路检查并升级前后端代码' }];

  let rootCascadeId = null;
  let rootTrajectoryId = null;

  for (let step = 1; step <= 14; step++) {
    const plan = guard.normalizeOutboundRequest({
      model: 'gemini-4-carbon',
      temperature: 0.7,
      tools: TOOLS_DEF,
      messages: structuredClone(clientHistory),
    });
    const callId = 'call_heavy_' + step;
    const { record, assistantMessage } = sim.handleChatCompletion(plan.outboundBody, 'api-key:vcp', {
      reasoning: 'Thinking step ' + step + ' about full stack upgrade verification.',
      content: '正在执行第 ' + step + ' 步全链路模块与依赖完整性检查，请稍候...',
      toolCalls: [
        {
          id: callId,
          name: 'vcptools',
          arguments: JSON.stringify({ step, cmd: 'ReadCode' }),
        },
      ],
    });
    if (step === 1) {
      rootCascadeId = record.cascadeId;
      rootTrajectoryId = record.trajectoryId;
    } else {
      assert.equal(record.cascadeId, rootCascadeId);
    }
    guard.commitCompletedTurn(plan, assistantMessage);

    clientHistory.push(structuredClone(assistantMessage));
    clientHistory.push({
      role: 'tool',
      tool_call_id: callId,
      content: 'FILE_CONTENT_STEP_' + step + ':' + 'X'.repeat(36 * 1024),
    });
  }

  // Final answer closing the 14-step heavy tool turn (~532KB total in this single turn!)
  {
    const planFinal = guard.normalizeOutboundRequest({
      model: 'gemini-4-carbon',
      temperature: 0.7,
      tools: TOOLS_DEF,
      messages: structuredClone(clientHistory),
    });
    const { record, assistantMessage } = sim.handleChatCompletion(planFinal.outboundBody, 'api-key:vcp', {
      reasoning: 'All 14 steps verified cleanly.',
      content: '哥哥，14步代码检查全部完成，所有模块健康度100%，随时可以开始无损热切升级啦！',
    });
    assert.equal(record.cascadeId, rootCascadeId);
    guard.commitCompletedTurn(planFinal, assistantMessage);
    clientHistory.push(structuredClone(assistantMessage));
  }

  // Now VChat triggers context compaction right after the 532KB heavy tool turn!
  const postCompactionHistory = [
    SYS_MSG,
    makeCheckpointMsg('已完成14步前后端代码审查，准备执行热切脚本。'),
    { role: 'user', content: '好耶，那继续下一步热切吧nova！' },
  ];

  const compactPlan = guard.normalizeOutboundRequest({
    model: 'gemini-4-carbon',
    temperature: 0.7,
    tools: TOOLS_DEF,
    messages: structuredClone(postCompactionHistory),
  });

  assert.equal(compactPlan.pendingStats.isSoftLineageCompactionGrafted, true, 'must graft substep hot tail instead of cold fallback');
  assert.equal(compactPlan.pendingStats.isSoftLineageColdFallback, false);
  assert.ok(compactPlan.outboundBody.messages.length > 4, 'outbound must include sliced tool substeps');

  const { record: recAfterCompact, assistantMessage: postCompactAsst } = sim.handleChatCompletion(
    compactPlan.outboundBody,
    'api-key:vcp',
    {
      content: '热切脚本已顺利执行完毕，双端健康探针均返回200绿灯！',
    }
  );
  assert.ok(
    recAfterCompact.groupingReason.startsWith('soft_lineage:'),
    'Stravia must match SoftLineageIndex, got ' + recAfterCompact.groupingReason
  );
  assert.equal(recAfterCompact.cascadeId, rootCascadeId, 'cascadeId must stay continuous across heavy-tool compaction!');
  assert.equal(recAfterCompact.trajectoryId, rootTrajectoryId, 'trajectoryId must stay continuous!');
  assert.equal(recAfterCompact.windowIndex, 1, 'context_window_index must increment to 1');
  assert.equal(sim.antiBanViolations.length, 0, 'zero anti-ban violations');

  guard.commitCompletedTurn(compactPlan, postCompactAsst);

  // Next normal turn after compaction must hit strict_prefix without false rewind!
  const turnAfter = [
    ...postCompactionHistory,
    structuredClone(postCompactAsst),
    { role: 'user', content: '太稳啦，再帮我看一眼健康探针' },
  ];
  const nextPlan = guard.normalizeOutboundRequest({
    model: 'gemini-4-carbon',
    temperature: 0.7,
    tools: TOOLS_DEF,
    messages: turnAfter,
  });
  assert.equal(nextPlan.pendingStats.isRewind, false, 'must NOT trigger false rewind on subsequent turn');
  const { record: recNext } = sim.handleChatCompletion(nextPlan.outboundBody, 'api-key:vcp');
  assert.equal(recNext.groupingReason, 'strict_prefix');
  assert.equal(recNext.cascadeId, rootCascadeId);
  assert.equal(sim.antiBanViolations.length, 0);
  console.log('[PASS] Scenario 1: 532KB 14-step heavy tool turn substep hot-tail compaction + strict follow-up (' + recAfterCompact.groupingReason + ')');
}


// Scenario 1B: 30-step x 12KB (~375KB) heavy tool turn WITHOUT <!--sh:...--> markers
// -> proves sliced atomic tool substeps hit Channel 2 (soft_lineage:retained_tail_strong)!
{
  const sim = new StraviaV0710Simulator();
  const guard = new AgyChainGuard({
    upstreamUrl: 'http://127.0.0.1:23471',
    midTopicPolicy: 'bootstrap_fresh_context',
    softLineageCompaction: true,
    straviaEpochProvider: () => 'proc:boot1:920953:178188269',
    noStateFile: true,
  });
  const hist = [SYS_MSG, { role: 'user', content: '执行30步中型工具链排查' }];
  let rootCid = null;
  for (let s = 1; s <= 30; s++) {
    const plan = guard.normalizeOutboundRequest({ model: 'gemini-4-carbon', tools: TOOLS_DEF, messages: structuredClone(hist) });
    const cid = 'call_med_' + s;
    const { record, assistantMessage } = sim.handleChatCompletion(plan.outboundBody, 'api-key:vcp', {
      omitShMarker: true,
      reasoning: '',
      content: '第 ' + s + ' 步中型工具排查进行中，检查子模块状态与接口契约...',
      toolCalls: [{ id: cid, name: 'vcptools', arguments: JSON.stringify({ s }) }],
    });
    if (s === 1) rootCid = record.cascadeId;
    else assert.equal(record.cascadeId, rootCid);
    guard.commitCompletedTurn(plan, assistantMessage);
    hist.push(structuredClone(assistantMessage), { role: 'tool', tool_call_id: cid, content: 'MED_OUT_' + s + ':' + 'M'.repeat(12 * 1024) });
  }
  {
    const pf = guard.normalizeOutboundRequest({ model: 'gemini-4-carbon', tools: TOOLS_DEF, messages: structuredClone(hist) });
    const { record, assistantMessage } = sim.handleChatCompletion(pf.outboundBody, 'api-key:vcp', {
      omitShMarker: true,
      reasoning: '',
      content: '30步中型工具链排查全部收官，所有接口契约均符合预期规范！',
    });
    assert.equal(record.cascadeId, rootCid);
    guard.commitCompletedTurn(pf, assistantMessage);
  }
  const cpPlan = guard.normalizeOutboundRequest({
    model: 'gemini-4-carbon',
    tools: TOOLS_DEF,
    messages: [SYS_MSG, makeCheckpointMsg('已完成30步排查。'), { role: 'user', content: '继续部署！' }],
  });
  assert.equal(cpPlan.pendingStats.isSoftLineageCompactionGrafted, true);
  const { record: cpRec } = sim.handleChatCompletion(cpPlan.outboundBody, 'api-key:vcp', { omitShMarker: true });
  assert.equal(cpRec.groupingReason, 'soft_lineage:retained_tail_strong');
  assert.equal(cpRec.cascadeId, rootCid);
  assert.equal(sim.antiBanViolations.length, 0);
  console.log('[PASS] Scenario 1B: 375KB 30-step heavy tool turn without sh-marker hits soft_lineage:retained_tail_strong');
}

// ============================================================================
// Scenario 2: Single giant 420KB tool output (>380KB ceiling) falls back to
// [final_assistant] with <!--sh:...--> and hits SoftLineage Channel 3!
// ============================================================================
{
  const sim = new StraviaV0710Simulator();
  const guard = new AgyChainGuard({
    upstreamUrl: 'http://127.0.0.1:23471',
    midTopicPolicy: 'bootstrap_fresh_context',
    softLineageCompaction: true,
    straviaEpochProvider: () => 'proc:boot1:920953:178188269',
    noStateFile: true,
  });

  const hist = [SYS_MSG, { role: 'user', content: '读取巨型日志文件' }];
  const p1 = guard.normalizeOutboundRequest({ model: 'gemini-4-carbon', tools: TOOLS_DEF, messages: structuredClone(hist) });
  const { record: r1, assistantMessage: a1 } = sim.handleChatCompletion(p1.outboundBody, 'api-key:vcp', {
    content: '马上读取巨型日志文件进行逐行诊断...',
    toolCalls: [{ id: 'call_giant_1', name: 'vcptools', arguments: '{}' }],
  });
  guard.commitCompletedTurn(p1, a1);
  hist.push(structuredClone(a1), { role: 'tool', tool_call_id: 'call_giant_1', content: 'G'.repeat(420 * 1024) });

  const p2 = guard.normalizeOutboundRequest({ model: 'gemini-4-carbon', tools: TOOLS_DEF, messages: structuredClone(hist) });
  const { assistantMessage: a2 } = sim.handleChatCompletion(p2.outboundBody, 'api-key:vcp', {
    content: '巨型日志分析完毕，共发现3处关键指标全部处于安全阈值范围内，无任何异常告警。',
  });
  guard.commitCompletedTurn(p2, a2);

  const compactHist = [SYS_MSG, makeCheckpointMsg('已分析420KB巨型日志。'), { role: 'user', content: '接下来做什么？' }];
  const p3 = guard.normalizeOutboundRequest({ model: 'gemini-4-carbon', tools: TOOLS_DEF, messages: compactHist });
  assert.equal(p3.pendingStats.isSoftLineageCompactionGrafted, true);
  const { record: r3 } = sim.handleChatCompletion(p3.outboundBody, 'api-key:vcp');
  assert.equal(r3.groupingReason, 'soft_lineage:history_marker_sh');
  assert.equal(r3.cascadeId, r1.cascadeId);
  assert.equal(sim.antiBanViolations.length, 0);
  console.log('[PASS] Scenario 2: 420KB giant single tool output graceful [final_assistant] <!--sh:...--> lineage');
}

// ============================================================================
// Scenario 3 & 4: Strict isolation between :23472 (default) and :15919 (--allow-unsigned-tool-history)
// ============================================================================
{
  const unsignedHistory = [
    SYS_MSG,
    {
      role: 'user',
      content: [
        { type: 'text', text: '帮我看看这张架构图并查一下配置' },
        { type: 'image_url', image_url: { url: 'data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=' } },
      ],
    },
    {
      role: 'assistant',
      content: '我来查一下配置。',
      tool_calls: [
        {
          id: 'call_web2_unsigned_1',
          type: 'function',
          function: { name: 'vcptools', arguments: '{"tool_name":"FileOperator"}' },
        },
      ],
    },
    {
      role: 'tool',
      tool_call_id: 'call_web2_unsigned_1',
      content: '{"ok":true,"port":15918}',
    },
    {
      role: 'assistant',
      content: '架构图和配置都核对好啦，端口是 15918。',
    },
    {
      role: 'user',
      content: '太好了，那第二轮测试看看能不能命中前缀缓存！',
    },
  ];

  // 3A: Stravia :23472 default guard MUST NOT leak unsigned tool_calls to upstream!
  const straviaGuard = new AgyChainGuard({
    upstreamUrl: 'http://127.0.0.1:23471',
    midTopicPolicy: 'passthrough_warn',
    noStateFile: true,
  });
  const straviaPlan = straviaGuard.normalizeOutboundRequest({
    model: 'gemini-4-carbon',
    tools: TOOLS_DEF,
    messages: structuredClone(unsignedHistory),
  });
  const leakedUnsignedOnStravia = straviaPlan.outboundBody.messages.some(
    (m) => m.role === 'assistant' && Array.isArray(m.tool_calls) && m.tool_calls.length > 0
  );
  assert.equal(leakedUnsignedOnStravia, false, ':23472 MUST NEVER pass unsigned Gemini tool_calls!');

  // 4A: Web2API :15919 guard with allowUnsignedToolHistory: true + passthrough_warn + softLineage: false
  const web2Guard = new AgyChainGuard({
    upstreamUrl: 'http://127.0.0.1:15918',
    midTopicPolicy: 'passthrough_warn',
    allowUnsignedToolHistory: true,
    softLineageCompaction: false,
    noStateFile: true,
  });
  const wPlan1 = web2Guard.normalizeOutboundRequest({
    model: 'gemini-4-carbon',
    tools: TOOLS_DEF,
    messages: structuredClone(unsignedHistory),
  });
  assert.equal(wPlan1.outboundBody.messages.length, 6, ':15919 must preserve all 6 messages without flattening!');
  assert.equal(wPlan1.outboundBody.messages[2].tool_calls?.[0]?.id, 'call_web2_unsigned_1');
  assert.equal(wPlan1.outboundBody.messages[3].role, 'tool');
  assert.equal(wPlan1.pendingStats.degradedToolArchivesEmitted || 0, 0);
  web2Guard.commitCompletedTurn(wPlan1, { role: 'assistant', content: '第二轮回复完成！' });

  // Turn 2 on :15919: verify prefix [0..5] + assistant[6] is 100% preserved for gemini-web2api convPrefixKeys HIT!
  const turn2Msgs = [
    ...unsignedHistory,
    { role: 'assistant', content: '第二轮回复完成！' },
    { role: 'user', content: '第三轮再追问一句！' },
  ];
  const wPlan2 = web2Guard.normalizeOutboundRequest({
    model: 'gemini-4-carbon',
    tools: TOOLS_DEF,
    messages: structuredClone(turn2Msgs),
  });
  assert.equal(wPlan2.outboundBody.messages.length, 8);
  for (let i = 0; i < 6; i++) {
    assert.deepEqual(wPlan2.outboundBody.messages[i], wPlan1.outboundBody.messages[i], 'prefix message ' + i + ' must be byte-identical');
  }
  web2Guard.commitCompletedTurn(wPlan2, { role: 'assistant', content: '第三轮回复完成！' });

  // Compaction on :15919: must NOT wrap <context_checkpoint> into <prior_context_handoff> when allowUnsignedToolHistory=true
  const web2CompactMsgs = [
    SYS_MSG,
    makeCheckpointMsg('Web2API 压缩快照'),
    { role: 'user', content: '压缩后第一句' },
  ];
  const wPlan3 = web2Guard.normalizeOutboundRequest({
    model: 'gemini-4-carbon',
    tools: TOOLS_DEF,
    messages: structuredClone(web2CompactMsgs),
  });
  assert.equal(wPlan3.outboundBody.messages.length, 3, 'compaction on :15919 must keep [sys, checkpoint, user] unflattened');
  assert.ok(!String(wPlan3.outboundBody.messages[2].content).includes('<prior_context_handoff>'));
  console.log('[PASS] Scenario 3 & 4: :23472 strict anti-ban isolation + :15919 unsigned tool & image prefix preservation');
}

console.log('=== ALL V1.3.12 TESTS PASSED ===');
