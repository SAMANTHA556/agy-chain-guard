import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  AgyChainGuard,
  extractRetainedHotTailFromCommitted,
  parseCliArgs,
  startAgyChainGuardServer,
} from '../agy-chain-guard.mjs';
import { StraviaV0710Simulator } from '../sim/stravia-v0710-sim.mjs';

const TOOLS_DEF = [
  {
    type: 'function',
    function: {
      name: 'vcptools',
      parameters: { type: 'object', additionalProperties: true },
    },
  },
];

function makeCheckpointMsg(summaryText) {
  return {
    role: 'user',
    content:
      '[系统提示:][VCHAT上下文智能压缩块]\n以下是之前对话的状态快照，用于接续工作。\n<context_checkpoint>\n' +
      summaryText +
      '\n</context_checkpoint>',
  };
}

// ============================================================================
// Scenario A: Real Stravia Wire Mode (ZERO extra_content.google.thought_signature,
// SQLite vault <!--sp:...--> / <!--sh:...--> markers across all 3 real production
// placements: 'both', 'rc_sp_only', and 'content_sh_only') + >380KB 12-step heavy
// tool turn substep slicing -> 100% SoftLineage hit & 0 wire.rs 400 errors!
// ============================================================================
{
  const sim = new StraviaV0710Simulator({ realStraviaVaultMode: true });
  const guard = new AgyChainGuard({
    gatewayProfile: 'stravia-dedicated',
    upstreamUrl: 'http://127.0.0.1:23471',
    midTopicPolicy: 'bootstrap_fresh_context',
    allowUnsignedToolHistory: false,
    trustStraviaVaultedToolMarkers: true,
    preserveFrozenSystemOnFallback: true,
    softLineageCompaction: true,
    straviaEpochProvider: () => 'proc:stravia:920953:178188269',
  });

  const topicSys = {
    role: 'system',
    content:
      '当前聊天记录文件路径: D:\\vcp\\topics\\topic_v140_real_vault\\history.json\n' +
      'You are Nova.\n' +
      'STATIC_CORE_PROMPT_'.repeat(400),
  };
  const clientHistory = [topicSys, { role: 'user', content: '帮我深度排查网关缓存断链并连跑12步工具取证' }];

  let rootCascadeId = null;
  let rootTrajectoryId = null;
  const placements = ['both', 'rc_sp_only', 'content_sh_only'];

  for (let step = 1; step <= 12; step++) {
    const plan = guard.normalizeOutboundRequest({
      model: 'stravia-gemini-4-carbon',
      temperature: 0.7,
      tools: TOOLS_DEF,
      messages: structuredClone(clientHistory),
    });
    const callId = `call_vault_${step}`;
    const placement = placements[(step - 1) % placements.length];
    const { record, assistantMessage } = sim.handleChatCompletion(plan.outboundBody, 'api-key:vcp', {
      markerPlacement: placement,
      reasoning: `Step ${step} internal reasoning (${placement}) verifying Stravia vault markers.`,
      content: `正在执行第 ${step} 步取证操作（锚点形态=${placement}），读取数据库与日志摘要...`,
      toolCalls: [
        {
          id: callId,
          name: 'vcptools',
          arguments: JSON.stringify({ step, tool_name: 'PowerShellExecutor', placement }),
        },
      ],
    });

    // Verify simulator genuinely omitted extra_content.google.thought_signature!
    assert.equal(
      assistantMessage.tool_calls[0]?.extra_content?.google?.thought_signature,
      undefined,
      'Real Stravia wire mode must NOT emit extra_content.google.thought_signature on SSE'
    );

    if (step === 1) {
      rootCascadeId = record.cascadeId;
      rootTrajectoryId = record.trajectoryId;
    } else {
      assert.equal(record.cascadeId, rootCascadeId);
    }
    guard.commitCompletedTurn(plan, assistantMessage);

    // Client VChat strips reasoning_content in its own history.json before resending next turn,
    // while Guard's shadow tape preserves the raw upstream assistantMessage!
    const vchatSavedAsst = structuredClone(assistantMessage);
    delete vchatSavedAsst.reasoning_content;
    clientHistory.push(vchatSavedAsst);
    clientHistory.push({
      role: 'tool',
      tool_call_id: callId,
      content: `VAULT_TOOL_RESULT_${step}:` + 'R'.repeat(38 * 1024),
    });
  }

  // Close the 12-step heavy tool turn (~460KB > 380KB ceiling)
  {
    const planClose = guard.normalizeOutboundRequest({
      model: 'stravia-gemini-4-carbon',
      temperature: 0.7,
      tools: TOOLS_DEF,
      messages: structuredClone(clientHistory),
    });
    const { record, assistantMessage } = sim.handleChatCompletion(planClose.outboundBody, 'api-key:vcp', {
      markerPlacement: 'both',
      reasoning: '12 steps done, all root causes locked.',
      content: '哥哥，12步全链路取证已经全部完成，两大缓存断链真凶均已锁定完毕！',
    });
    assert.equal(record.cascadeId, rootCascadeId);
    guard.commitCompletedTurn(planClose, assistantMessage);
  }

  // Trigger VChat context compaction!
  const postCompactClientMsgs = [
    topicSys,
    makeCheckpointMsg('已完成12步 Stravia 金库锚点与网关取证，准备执行拆分优化。'),
    { role: 'user', content: '行，那先帮我彻底优化下 stravia 这边的吧！' },
  ];

  const compactPlan = guard.normalizeOutboundRequest({
    model: 'stravia-gemini-4-carbon',
    temperature: 0.7,
    tools: TOOLS_DEF,
    messages: structuredClone(postCompactClientMsgs),
  });

  assert.equal(
    compactPlan.pendingStats.isSoftLineageCompactionGrafted,
    true,
    `Expected soft-lineage graft to succeed for Stravia vaulted tool calls, got fallback reason: ${compactPlan.pendingStats.softLineageFallbackReason}`
  );
  assert.equal(compactPlan.pendingStats.isSoftLineageColdFallback, false);
  assert.ok(
    compactPlan.pendingStats.straviaVaultedToolTurnsGrafted > 0,
    'Must count grafted Stravia vaulted tool turns'
  );

  // Verify rc_sp_only kept its <!--sp:...--> reasoning_content intact while content_sh_only stripped bare rc!
  const graftedToolAssts = compactPlan.outboundBody.messages.filter(
    (m) => m.role === 'assistant' && Array.isArray(m.tool_calls) && m.tool_calls.length > 0
  );
  assert.ok(graftedToolAssts.length >= 2, 'Sliced hot tail must retain multiple vaulted tool substeps');
  for (const ga of graftedToolAssts) {
    if (String(ga.content || '').includes('锚点形态=rc_sp_only')) {
      assert.ok(
        typeof ga.reasoning_content === 'string' && ga.reasoning_content.includes('<!--sp:'),
        'rc_sp_only assistant MUST preserve reasoning_content with <!--sp:...--> so wire.rs thinking_hash passes!'
      );
    }
    if (String(ga.content || '').includes('锚点形态=content_sh_only')) {
      assert.equal(
        ga.reasoning_content,
        undefined,
        'content_sh_only assistant with bare reasoning_content MUST strip bare rc to avoid diagnostic_boundary!'
      );
    }
  }

  // Send grafted post-compaction request through Stravia simulator (validates wire.rs anti-tamper & SoftLineage!)
  const { record: recCompact, assistantMessage: asstAfterCompact } = sim.handleChatCompletion(
    compactPlan.outboundBody,
    'api-key:vcp',
    {
      content: 'Stravia 专职链守卫 v1.4.0 核心改造完成，热尾缓存与会话亲和力 100% 续接！',
    }
  );
  assert.ok(
    recCompact.groupingReason.startsWith('soft_lineage:'),
    `Expected soft_lineage match, got ${recCompact.groupingReason}`
  );
  assert.equal(recCompact.cascadeId, rootCascadeId, 'cascadeId MUST stay identical across compaction!');
  assert.equal(recCompact.trajectoryId, rootTrajectoryId, 'trajectoryId MUST stay identical!');
  assert.equal(recCompact.windowIndex, 1);
  assert.equal(sim.antiBanViolations.length, 0);

  guard.commitCompletedTurn(compactPlan, asstAfterCompact);
  assert.equal(guard.stats.softLineageCompactionsGrafted, 1);
  assert.equal(guard.stats.softLineageColdFallbacks, 0);
  assert.ok(guard.stats.straviaVaultedToolTurnsGrafted >= 2);

  // Follow-up turn must hit strict_prefix
  const nextClientMsgs = [
    ...postCompactClientMsgs,
    { role: 'assistant', content: asstAfterCompact.content },
    { role: 'user', content: '太棒了，继续跑全量测试套件！' },
  ];
  const nextPlan = guard.normalizeOutboundRequest({
    model: 'stravia-gemini-4-carbon',
    temperature: 0.7,
    tools: TOOLS_DEF,
    messages: nextClientMsgs,
  });
  const { record: recNext } = sim.handleChatCompletion(nextPlan.outboundBody, 'api-key:vcp');
  assert.equal(recNext.groupingReason, 'strict_prefix');
  assert.equal(recNext.cascadeId, rootCascadeId);
  console.log('[PASS] Scenario A: Real Stravia vault-only sp/sh heavy tool tail compaction + wire.rs anti-tamper');
}

// ============================================================================
// Scenario B: Cold-Fallback Static System Prefix Preservation + Dynamic sysDiff
// (>12h idle fallback preserves ~25KB frozenSystem & controlsDigest while still
// delivering newly expanded dynamic toolbox sections via <system_Prompt_incremental_update>!)
// ============================================================================
{
  const sim = new StraviaV0710Simulator({ realStraviaVaultMode: true });
  let clockMs = sim.nowMs;
  const guard = new AgyChainGuard({
    gatewayProfile: 'stravia-dedicated',
    upstreamUrl: 'http://127.0.0.1:23471',
    midTopicPolicy: 'bootstrap_fresh_context',
    preserveFrozenSystemOnFallback: true,
    nowFn: () => clockMs,
    straviaEpochProvider: () => 'proc:stravia:920953:178188269',
  });

  const baseStaticSysText =
    '当前聊天记录文件路径: D:\\vcp\\topics\\topic_v140_fallback_sys\\history.json\n' +
    'You are Nova.\n' +
    'STATIC_25KB_SYSTEM_PREFIX_BLOCK_'.repeat(800);
  const sysTurn1 = { role: 'system', content: baseStaticSysText };

  // Turn 1: Freezes static system prompt & controls
  const p1 = guard.normalizeOutboundRequest({
    model: 'stravia-gemini-4-carbon',
    temperature: 0.65,
    tools: TOOLS_DEF,
    messages: [sysTurn1, { role: 'user', content: '第一轮建立静态系统前缀基准' }],
  });
  const r1 = sim.handleChatCompletion(p1.outboundBody, 'api-key:vcp');
  guard.commitCompletedTurn(p1, r1.assistantMessage);
  const initialHistoryEpoch = sim.turnNodes[0].historyEpoch;
  const initialControlsDigest = sim.turnNodes[0].controlsDigest;

  // Turn 2: Dynamic toolbox expands in system prompt
  const expandedSysText =
    baseStaticSysText + '\n\n# VCP 动态展开工具箱：ScreenPilot 屏幕视觉操控指南\n支持 ScreenCapture 与 Interact。';
  const sysTurn2 = { role: 'system', content: expandedSysText };
  const p2 = guard.normalizeOutboundRequest({
    model: 'stravia-gemini-4-carbon',
    temperature: 0.65,
    tools: TOOLS_DEF,
    messages: [
      sysTurn2,
      { role: 'user', content: '第一轮建立静态系统前缀基准' },
      { role: 'assistant', content: r1.assistantMessage.content },
      { role: 'user', content: '打开屏幕操控工具箱看看' },
    ],
  });
  const r2 = sim.handleChatCompletion(p2.outboundBody, 'api-key:vcp');
  assert.equal(r2.record.groupingReason, 'strict_prefix');
  guard.commitCompletedTurn(p2, r2.assistantMessage);

  // Advance >12 hours so compaction hits fail-closed cold fallback (ttl_expired_12h)
  const idleDelta = 13 * 60 * 60 * 1000;
  clockMs += idleDelta;
  sim.advanceTimeMs(idleDelta);

  const pCompactFallback = guard.normalizeOutboundRequest({
    model: 'stravia-gemini-4-carbon',
    temperature: 0.65,
    tools: TOOLS_DEF,
    messages: [
      sysTurn2,
      makeCheckpointMsg('隔夜13小时后的压缩摘要。'),
      { role: 'user', content: '早上好，继续用 ScreenPilot 帮我截图看看！' },
    ],
  });

  assert.equal(pCompactFallback.pendingStats.isSoftLineageColdFallback, true);
  assert.equal(pCompactFallback.pendingStats.softLineageFallbackReason, 'ttl_expired_12h');
  assert.equal(pCompactFallback.pendingStats.isFallbackFrozenSystemPreserved, true);
  assert.equal(pCompactFallback.outboundBody.messages.length, 2, 'Cold fallback must remain [system, single_user]');
  assert.equal(
    pCompactFallback.outboundBody.messages[0].content,
    baseStaticSysText,
    'Frozen 25KB static system prompt MUST remain byte-for-byte identical across cold fallback!'
  );
  assert.ok(
    pCompactFallback.outboundBody.messages[1].content.includes('ScreenPilot 屏幕视觉操控指南'),
    'Newly expanded dynamic system prompt section MUST be re-emitted in user diff after cold fallback!'
  );

  const rFallback = sim.handleChatCompletion(pCompactFallback.outboundBody, 'api-key:vcp');
  const fallbackNode = sim.turnNodes[sim.turnNodes.length - 1];
  assert.equal(
    fallbackNode.historyEpoch,
    initialHistoryEpoch,
    'Stravia historyEpoch (system + controls digest) MUST stay 100% identical on cold fallback!'
  );
  assert.equal(fallbackNode.controlsDigest, initialControlsDigest);
  assert.equal(rFallback.record.fresh, true);
  assert.equal(sim.antiBanViolations.length, 0);

  guard.commitCompletedTurn(pCompactFallback, rFallback.assistantMessage);
  assert.equal(guard.stats.softLineageColdFallbacks, 1);
  assert.equal(guard.stats.softLineageFallbackFrozenSystemPreserved, 1);
  assert.equal(guard.stats.softLineageFallbackReasons.ttl_expired_12h, 1);
  console.log('[PASS] Scenario B: Cold-fallback preserves 25KB static frozenSystem + re-injects dynamic sysDiff');
}

// ============================================================================
// Scenario C: Anti-Ban Redline — Wild unsigned & unvaulted tool_calls (neither
// extra_content.google.thought_signature nor <!--sp/sh-->) MUST still be rejected!
// ============================================================================
{
  const wildCommitted = [
    { role: 'user', content: '测试野生无锚点工具拦截' },
    {
      role: 'assistant',
      reasoning_content: '这段思考没有任何 Stravia sp/sh 金库标记',
      content: '准备调用工具（无任何标记）',
      tool_calls: [
        {
          id: 'call_wild_unsigned_1',
          type: 'function',
          function: { name: 'vcptools', arguments: '{"tool_name":"DailyNote"}' },
        },
      ],
    },
    { role: 'tool', tool_call_id: 'call_wild_unsigned_1', content: 'ok' },
    {
      role: 'assistant',
      content: '野生工具轮次结束回复，即便超过六十四字节也绝不允许把前面无签名的野生工具调用嫁接上链。',
    },
  ];

  const extracted = extractRetainedHotTailFromCommitted(wildCommitted, {
    targetModel: 'stravia-gemini-4-carbon',
    trustStraviaVaultedToolMarkers: true,
  });
  assert.equal(extracted.ok, false, 'Wild unsigned tool calls without Stravia markers MUST be rejected!');
  assert.equal(extracted.reason, 'missing_gemini_tool_signature_in_tail');

  // Also verify mid-topic cold arrival with allowUnsignedToolHistory=false never leaks raw unsigned tool_calls
  const guardStrict = new AgyChainGuard({
    gatewayProfile: 'stravia-dedicated',
    upstreamUrl: 'http://127.0.0.1:23471',
    midTopicPolicy: 'passthrough_warn',
    allowUnsignedToolHistory: false,
  });
  const coldWildPlan = guardStrict.normalizeOutboundRequest({
    model: 'stravia-gemini-4-carbon',
    tools: TOOLS_DEF,
    messages: [
      { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\wild_mid\\history.json' },
      ...wildCommitted,
      { role: 'user', content: '继续' },
    ],
  });
  assert.equal(
    coldWildPlan.outboundBody.messages.some((m) => Array.isArray(m.tool_calls) && m.tool_calls.length > 0),
    false,
    'allowUnsignedToolHistory=false must NEVER emit unsigned native tool_calls to Stravia!'
  );
  console.log('[PASS] Scenario C: Wild unsigned & unvaulted tool calls strictly blocked');
}

// ============================================================================
// Scenario D: --config JSON file isolation for Dual-Gateway Separation
// (Stravia :23472 vs Web2API :15919 independent profiles & CLI overrides)
// ============================================================================
{
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'guard-v140-cfg-'));
  try {
    const straviaCfgPath = path.join(tmpDir, 'stravia-guard.json');
    const web2apiCfgPath = path.join(tmpDir, 'web2api-guard.json');
    const straviaStatePath = path.join(tmpDir, 'stravia-state.json');
    const web2apiStatePath = path.join(tmpDir, 'web2api-state.json');

    fs.writeFileSync(
      straviaCfgPath,
      JSON.stringify(
        {
          gatewayProfile: 'stravia',
          listen: '127.0.0.1:23472',
          upstreamUrl: 'http://127.0.0.1:23471',
          midTopicPolicy: 'bootstrap_fresh_context',
          allowUnsignedToolHistory: false,
          trustStraviaVaultedToolMarkers: true,
          preserveFrozenSystemOnFallback: true,
          softLineageCompaction: true,
          stateSnapshotPath: straviaStatePath,
        },
        null,
        2
      )
    );

    fs.writeFileSync(
      web2apiCfgPath,
      JSON.stringify(
        {
          gatewayProfile: 'web2api',
          listen: '127.0.0.1:15919',
          upstreamUrl: 'http://127.0.0.1:15918',
          midTopicPolicy: 'passthrough_warn',
          allowUnsignedToolHistory: true,
          trustStraviaVaultedToolMarkers: false,
          preserveFrozenSystemOnFallback: true,
          softLineageCompaction: false,
          stateSnapshotPath: web2apiStatePath,
        },
        null,
        2
      )
    );

    const parsedStravia = parseCliArgs(['--config', straviaCfgPath], {});
    assert.equal(parsedStravia.gatewayProfile, 'stravia');
    assert.equal(parsedStravia.port, 23472);
    assert.equal(parsedStravia.upstreamUrl, 'http://127.0.0.1:23471');
    assert.equal(parsedStravia.midTopicPolicy, 'bootstrap_fresh_context');
    assert.equal(parsedStravia.allowUnsignedToolHistory, false);
    assert.equal(parsedStravia.trustStraviaVaultedToolMarkers, true);
    assert.equal(parsedStravia.softLineageCompaction, true);
    assert.equal(parsedStravia.stateSnapshotPath, straviaStatePath);

    const parsedWeb2Api = parseCliArgs(['--config', web2apiCfgPath], {});
    assert.equal(parsedWeb2Api.gatewayProfile, 'web2api');
    assert.equal(parsedWeb2Api.port, 15919);
    assert.equal(parsedWeb2Api.upstreamUrl, 'http://127.0.0.1:15918');
    assert.equal(parsedWeb2Api.midTopicPolicy, 'passthrough_warn');
    assert.equal(parsedWeb2Api.allowUnsignedToolHistory, true);
    assert.equal(parsedWeb2Api.trustStraviaVaultedToolMarkers, false);
    assert.equal(parsedWeb2Api.softLineageCompaction, false);
    assert.equal(parsedWeb2Api.stateSnapshotPath, web2apiStatePath);

    // Verify /__guard/health endpoint exposes profile & new v1.4.0 flags
    const srv = await startAgyChainGuardServer({ ...parsedStravia, port: 0, noStateFile: true, stateSnapshotPath: null });
    try {
      const healthResp = await fetch(`${srv.url}/__guard/health`);
      const healthJson = await healthResp.json();
      assert.equal(healthJson.ok, true);
      assert.equal(healthJson.version, '1.4.0');
      assert.equal(healthJson.gatewayProfile, 'stravia');
      assert.equal(healthJson.trustStraviaVaultedToolMarkers, true);
      assert.equal(healthJson.preserveFrozenSystemOnFallback, true);
      assert.deepEqual(healthJson.stats.softLineageFallbackReasons, {});
    } finally {
      srv.server.close();
    }
    console.log('[PASS] Scenario D: --config JSON dual-gateway profile isolation & /__guard/health telemetry');
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

console.log('ALL_V140_STRAVIA_DEDICATED_TESTS_PASSED');
