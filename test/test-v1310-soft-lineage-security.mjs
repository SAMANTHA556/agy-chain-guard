import assert from 'node:assert/strict';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import {
  startAgyChainGuardServer,
  estimateMessagesTokens,
  measureMessagesUtf8Bytes,
} from '../agy-chain-guard.mjs';
import { StraviaV0710Simulator } from '../sim/stravia-v0710-sim.mjs';

function startStraviaV0710MockServer(sim) {
  let nextResponseSpec = {};
  const capturedBodies = [];

  const server = http.createServer((req, res) => {
    if (req.method === 'POST' && req.url === '/v1/chat/completions') {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        try {
          const body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
          capturedBodies.push(body);
          const auth = req.headers.authorization || 'Bearer default';
          const spec = nextResponseSpec;
          nextResponseSpec = {};

          const { assistantMessage } = sim.handleChatCompletion(body, auth, spec);

          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          if (assistantMessage.reasoning_content) {
            res.write(
              `data: ${JSON.stringify({
                id: `chatcmpl-sim-${sim.nextNodePk}`,
                model: body.model,
                choices: [{ index: 0, delta: { reasoning_content: assistantMessage.reasoning_content } }],
              })}\n\n`
            );
          }
          if (assistantMessage.content) {
            res.write(
              `data: ${JSON.stringify({
                id: `chatcmpl-sim-${sim.nextNodePk}`,
                model: body.model,
                choices: [
                  {
                    index: 0,
                    delta: { content: assistantMessage.content },
                    finish_reason: assistantMessage.tool_calls ? null : 'stop',
                  },
                ],
              })}\n\n`
            );
          }
          if (Array.isArray(assistantMessage.tool_calls) && assistantMessage.tool_calls.length > 0) {
            res.write(
              `data: ${JSON.stringify({
                id: `chatcmpl-sim-${sim.nextNodePk}`,
                model: body.model,
                choices: [
                  {
                    index: 0,
                    delta: {
                      tool_calls: assistantMessage.tool_calls.map((tc, idx) => ({
                        index: idx,
                        ...tc,
                      })),
                    },
                    finish_reason: 'tool_calls',
                  },
                ],
              })}\n\n`
            );
          }
          res.write('data: [DONE]\n\n');
          res.end();
        } catch (err) {
          const status = err.statusCode || 500;
          res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: { message: err.message, code: status } }));
        }
      });
      return;
    }
    res.writeHead(404);
    res.end('Not found');
  });

  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const port = server.address().port;
      resolve({
        server,
        url: `http://127.0.0.1:${port}`,
        capturedBodies,
        setNextResponseSpec(spec) {
          nextResponseSpec = spec || {};
        },
      });
    });
  });
}

function parseSseAssistantText(rawSse) {
  let content = '';
  for (const line of rawSse.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed.startsWith('data:')) continue;
    const payload = trimmed.slice(5).trim();
    if (!payload || payload === '[DONE]') continue;
    const parsed = JSON.parse(payload);
    const delta = parsed?.choices?.[0]?.delta;
    if (typeof delta?.content === 'string') content += delta.content;
  }
  return content;
}

async function postChat(guardUrl, headers, body) {
  const resp = await fetch(`${guardUrl}/v1/chat/completions`, {
    method: 'POST',
    headers,
    body: JSON.stringify(body),
  });
  const text = await resp.text();
  return { status: resp.status, text };
}

async function runRedTeamSuite() {
  const toolsSchema = [
    {
      type: 'function',
      function: {
        name: 'vcptools',
        parameters: { type: 'object', additionalProperties: true },
      },
    },
  ];
  const headers = {
    'Content-Type': 'application/json',
    Authorization: 'Bearer sk-redteam-v1310-ultra-guard',
  };

  // ==========================================================================
  // RED-TEAM #1 & #2:
  //   #1: Hot-state VChat <context_checkpoint> compaction with 15k-30k hot tail,
  //       bare reasoning_content stripping, <!--sh:...--> preservation, and
  //       dynamic system prompt expansion immunity.
  //   #2: Post-compaction Turn 2 & Turn 3 (with OneRing pause) strict_prefix hit
  //       + Rolling Compaction #2 (dropping old checkpoint from new hot tail).
  // ==========================================================================
  {
    const sim = new StraviaV0710Simulator();
    const mockSrv = await startStraviaV0710MockServer(sim);
    let currentTimeMs = sim.nowMs;
    let currentEpoch = 'proc:boot-prod-node:686737:9912345';

    const guardSrv = await startAgyChainGuardServer({
      upstreamUrl: mockSrv.url,
      midTopicPolicy: 'bootstrap_fresh_context',
      preDoneDrainMs: 0,
      nowFn: () => currentTimeMs,
      straviaEpochProvider: () => currentEpoch,
    });

    try {
      const baseSys = {
        role: 'system',
        content: '当前聊天记录文件路径: D:\\vcp\\topics\\rt1_topic\\history.json\n你是VCP女仆Nova。',
      };
      const vchatHistory = [];

      // Run 6 rich turns (~5k tokens each -> ~30k tokens total, so hot tail slices ~20k-25k tokens!)
      for (let t = 1; t <= 6; t++) {
        const uMsg = {
          role: 'user',
          content: `第 ${t} 轮架构推演提问：` + `模块_${t}_上下文载荷验证数据_`.repeat(450),
        };
        const trayMsg = {
          role: 'user',
          content: `[系统提示:]\n<!-- VCP_RAG_BLOCK_START {"dbName":"Nova"} -->\n* [2026-12-04] - Nova\n[12:0${t}] 第 ${t} 轮新增记忆片段\n[路径: file:///Nova/2026-12-04-0${t}.txt]\n<!-- VCP_RAG_BLOCK_END -->`,
        };
        mockSrv.setNextResponseSpec({
          reasoning: `<!--sp:th:${t}:s-->第 ${t} 轮无签名裸思维链推理内容，重放时若不剥离会触发 diagnostic_boundary<!--sp:th:${t}:e-->`,
          content: `第 ${t} 轮 Nova 详细技术答复：` + `已验证软血缘状态机节点_${t}_输出载荷_`.repeat(450),
        });

        const res = await postChat(guardSrv.url, headers, {
          model: 'gemini-4-argon',
          stream: true,
          tools: toolsSchema,
          messages: [baseSys, ...vchatHistory, trayMsg, uMsg],
        });
        assert.equal(res.status, 200, `Pre-compaction turn ${t} must succeed`);
        const clientVisibleReply = parseSseAssistantText(res.text);
        vchatHistory.push(uMsg, { role: 'assistant', content: clientVisibleReply });
        currentTimeMs += 60_000;
        sim.advanceTimeMs(60_000);
      }

      assert.equal(sim.auditLog.length, 6);
      const rootCascadeId = sim.auditLog[0].cascadeId;
      const rootTrajectoryId = sim.auditLog[0].trajectoryId;
      for (let i = 1; i < 6; i++) {
        assert.equal(sim.auditLog[i].groupingReason, 'strict_prefix');
        assert.equal(sim.auditLog[i].cascadeId, rootCascadeId);
        assert.equal(sim.auditLog[i].windowIndex, 0);
      }

      // Trigger VChat 100% Native Compaction + dynamic system prompt expansion on Compaction Turn 1!
      const expandedSys = {
        role: 'system',
        content: `${baseSys.content}\n\n# 新增展开的工具箱说明书\n浏览器控制模块已动态展开。`,
      };
      const ckpt1 = {
        role: 'user',
        content:
          '[系统提示:][VCHAT上下文智能压缩块]\n以下是之前对话的状态快照：\n<context_checkpoint>\n已完成前 6 轮架构推演与基线审计。\n</context_checkpoint>\n【宿主保留：当前无日记】',
      };
      const compU1 = {
        role: 'user',
        content: '压缩完成后的第 1 个新问题：请核对软血缘窗口切换是否平滑不断链？',
      };

      mockSrv.setNextResponseSpec({
        reasoning: '压缩后第 1 轮内部思考链',
        content: '压缩后第 1 轮回复：已通过 SoftLineageIndex 平滑切入 windowIndex=1 且保留同一 cascadeId！',
      });
      const compRes1 = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [expandedSys, ckpt1, compU1],
      });
      assert.equal(compRes1.status, 200);

      const outboundComp1 = mockSrv.capturedBodies[mockSrv.capturedBodies.length - 1];
      // Verify Qianying's layout: [frozenSystem, checkpoint, ...retainedHotTail(15k-30k tokens), newUser]
      assert.equal(outboundComp1.messages[0].role, 'system');
      assert.equal(
        outboundComp1.messages[0].content,
        baseSys.content,
        'System prompt MUST remain frozen so Stravia history_epoch never drifts!'
      );
      assert.equal(outboundComp1.messages[1].content.includes('<context_checkpoint>'), true);
      const hotTailSlice1 = outboundComp1.messages.slice(2, -1);
      const hotTailTokens1 = estimateMessagesTokens(hotTailSlice1);
      assert.equal(
        hotTailTokens1 >= 15_000 && hotTailTokens1 <= 30_000,
        true,
        `Retained hot tail tokens (${hotTailTokens1}) must stay inside 15k-30k band!`
      );
      const hotTailAssistants1 = hotTailSlice1.filter((m) => m.role === 'assistant');
      assert.equal(hotTailAssistants1.length >= 2, true);
      for (const aMsg of hotTailAssistants1) {
        assert.equal(
          aMsg.reasoning_content,
          undefined,
          'Bare reasoning_content MUST be stripped from retained hot-tail assistants!'
        );
        assert.equal(
          /<!--sh:[a-z0-9]{16,64}-->/i.test(aMsg.content),
          true,
          'Stravia <!--sh:...--> marker MUST be preserved intact on retained hot-tail assistants!'
        );
      }
      const lastOutboundUser1 = outboundComp1.messages[outboundComp1.messages.length - 1];
      assert.equal(lastOutboundUser1.content.includes('压缩完成后的第 1 个新问题'), true);
      assert.equal(lastOutboundUser1.content.includes('浏览器控制模块已动态展开'), true);

      const compAudit1 = sim.auditLog[sim.auditLog.length - 1];
      assert.equal(
        compAudit1.groupingReason.startsWith('soft_lineage:'),
        true,
        `Expected soft_lineage match, got ${compAudit1.groupingReason}`
      );
      assert.equal(compAudit1.cascadeId, rootCascadeId, 'cascadeId MUST survive compaction unchanged!');
      assert.equal(compAudit1.trajectoryId, rootTrajectoryId, 'trajectoryId MUST survive compaction unchanged!');
      assert.equal(compAudit1.windowIndex, 1, 'windowIndex MUST increment smoothly from 0 -> 1!');
      assert.equal(compAudit1.fresh, true);
      assert.equal(sim.antiBanViolations.length, 0, 'ZERO anti-ban violations allowed!');
      assert.equal(guardSrv.guard.stats.compactionsHandled, 1);
      assert.equal(guardSrv.guard.stats.softLineageCompactionsGrafted, 1);
      assert.equal(guardSrv.guard.stats.softLineageBareReasoningStripped >= 2, true);
      assert.equal(guardSrv.guard.stats.rewindsDetected, 0);

      // --- RED-TEAM #2: Post-Compaction Turn 2 & Turn 3 (OneRing 25-min pause) Strict Prefix Hit ---
      const compA1Client = { role: 'assistant', content: parseSseAssistantText(compRes1.text) };
      const compU2 = {
        role: 'user',
        content: '压缩完成后的第 2 轮提问：验证严格前缀命中！\n[OneRing通知:Sam于2026-12-05 01:45:00发送于VCPChat；这是一个新对话的起点]',
      };
      mockSrv.setNextResponseSpec({
        reasoning: '压缩后第 2 轮思考',
        content: '压缩后第 2 轮回复：已精确命中 SQLite turn_nodes 严格前缀，零回滚零重压！' + '稳态验证_'.repeat(350),
      });
      const compRes2 = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [expandedSys, ckpt1, compU1, compA1Client, compU2],
      });
      assert.equal(compRes2.status, 200);

      const compAudit2 = sim.auditLog[sim.auditLog.length - 1];
      assert.equal(compAudit2.groupingReason, 'strict_prefix', 'Post-compaction Turn 2 MUST hit strict_prefix!');
      assert.equal(compAudit2.parentPk, compAudit1.nodePk, 'parentPk MUST point directly to Compaction Turn 1 node!');
      assert.equal(compAudit2.cascadeId, rootCascadeId);
      assert.equal(compAudit2.windowIndex, 1);
      assert.equal(compAudit2.branched, false);
      assert.equal(guardSrv.guard.stats.rewindsDetected, 0);

      // Rolling Compaction #2 + Flowlock single-checkpoint-only edge case ([sys, ckpt2] with userAnchors.length === 1)
      const ckpt2 = {
        role: 'user',
        content:
          '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n第二次滚动压缩快照（已归并第一次快照与后续对话）。\n</context_checkpoint>',
      };
      mockSrv.setNextResponseSpec({
        reasoning: '第二次滚动压缩思考',
        content: '第二次滚动压缩回复：单 checkpoint 心流唤醒亦平滑命中 SoftLineageIndex windowIndex=2！',
      });
      const compRes3 = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [expandedSys, ckpt2],
      });
      assert.equal(compRes3.status, 200);
      const outboundComp2 = mockSrv.capturedBodies[mockSrv.capturedBodies.length - 1];
      // Old ckpt1 MUST NOT leak into hot tail of ckpt2!
      const ckptCountInComp2 = outboundComp2.messages.filter(
        (m) => typeof m.content === 'string' && m.content.includes('<context_checkpoint>')
      ).length;
      assert.equal(ckptCountInComp2, 1, 'Prior <context_checkpoint> MUST be excluded from subsequent hot tails!');
      const compAudit3 = sim.auditLog[sim.auditLog.length - 1];
      assert.equal(compAudit3.groupingReason.startsWith('soft_lineage:'), true);
      assert.equal(compAudit3.cascadeId, rootCascadeId);
      assert.equal(compAudit3.windowIndex, 2);
      assert.equal(sim.antiBanViolations.length, 0);

      // Follow-up Turn after single-checkpoint Compaction #2 MUST also hit strict_prefix!
      const compA3Client = { role: 'assistant', content: parseSseAssistantText(compRes3.text) };
      const compU4 = { role: 'user', content: '单快照心流压缩后的下一轮人类追问' };
      const compRes4 = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [expandedSys, ckpt2, compA3Client, compU4],
      });
      assert.equal(compRes4.status, 200);
      assert.equal(sim.auditLog[sim.auditLog.length - 1].groupingReason, 'strict_prefix');
      assert.equal(sim.antiBanViolations.length, 0);
      console.log('RT1_AND_RT2_SOFT_LINEAGE_AND_TURN2_STRICT_PREFIX_PASSED');
    } finally {
      guardSrv.server.close();
      mockSrv.server.close();
    }
  }

  // ==========================================================================
  // RED-TEAM #3:
  //   Stravia Process Restart (SoftLineageIndex memory wiped + PID/epoch changed)
  //   + State Snapshot Reload -> Guard MUST fail-closed to pure single-user
  //   new_root (ZERO assistant turns, fresh=true, ZERO anti-ban violations!).
  // ==========================================================================
  {
    // 3a. Negative Proof: verify that WITHOUT Guard's epoch probe, sending a hot tail
    //     after Stravia restarts DOES trigger COLD_START_WITH_PRIOR_ASSISTANT_TURNS!
    const rawControlSim = new StraviaV0710Simulator();
    const t1 = rawControlSim.handleChatCompletion({
      model: 'gemini-4-argon',
      messages: [{ role: 'system', content: 'sys' }, { role: 'user', content: 'hello ' + 'x'.repeat(260) }],
    });
    rawControlSim.restartProcessClearMemory();
    rawControlSim.handleChatCompletion({
      model: 'gemini-4-argon',
      messages: [
        { role: 'system', content: 'sys' },
        { role: 'user', content: '<context_checkpoint>summary</context_checkpoint>' },
        { role: 'user', content: 'hello ' + 'x'.repeat(260) },
        { role: 'assistant', content: t1.assistantMessage.content },
        { role: 'user', content: 'after restart' },
      ],
    });
    assert.equal(
      rawControlSim.antiBanViolations.length,
      1,
      'Control check: unguarded hot-tail after Stravia restart MUST trigger anti-ban detector!'
    );
    assert.equal(rawControlSim.antiBanViolations[0].reason, 'COLD_START_WITH_PRIOR_ASSISTANT_TURNS');

    // 3b. Protected Proof: AgyChainGuard v1.3.10 catches Stravia epoch change (even across Guard disk reload!)
    const sim = new StraviaV0710Simulator();
    const mockSrv = await startStraviaV0710MockServer(sim);
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'agy-rt3-'));
    const epochFile = path.join(tmpDir, 'stravia.epoch');
    const stateFile = path.join(tmpDir, 'guard-state.json');
    fs.writeFileSync(epochFile, 'proc:boot1:686737:100100', 'utf8');

    let guardSrv = await startAgyChainGuardServer({
      upstreamUrl: mockSrv.url,
      midTopicPolicy: 'bootstrap_fresh_context',
      preDoneDrainMs: 0,
      straviaEpochFile: epochFile,
      stateSnapshotPath: stateFile,
      snapshotDebounceMs: 0,
    });

    try {
      const sys3 = { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\rt3_restart\\history.json\nNova' };
      const u1 = { role: 'user', content: '重启前第1轮长对话：' + '关键上下文_'.repeat(100) };
      const r1 = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        messages: [sys3, u1],
      });
      assert.equal(r1.status, 200);
      const a1Text = parseSseAssistantText(r1.text);
      const u2 = { role: 'user', content: '重启前第2轮长对话：' + '补充参数_'.repeat(100) };
      const r2 = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        messages: [sys3, u1, { role: 'assistant', content: a1Text }, u2],
      });
      assert.equal(r2.status, 200);

      // Restart Guard from persisted stateSnapshot AND restart Stravia (wiping SoftLineageIndex + updating epochFile)!
      guardSrv.guard.flushStateSnapshotSync();
      guardSrv.server.close();

      sim.restartProcessClearMemory();
      fs.writeFileSync(epochFile, 'proc:boot1:719999:205800', 'utf8');

      guardSrv = await startAgyChainGuardServer({
        upstreamUrl: mockSrv.url,
        midTopicPolicy: 'bootstrap_fresh_context',
        preDoneDrainMs: 0,
        straviaEpochFile: epochFile,
        stateSnapshotPath: stateFile,
        snapshotDebounceMs: 0,
      });
      assert.equal(guardSrv.guard.stats.tapesRestored, 1, 'Tape must restore from state snapshot');

      // Now VChat triggers compaction!
      const ckpt = {
        role: 'user',
        content: '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n重启前两轮完整摘要。\n</context_checkpoint>',
      };
      const u3 = { role: 'user', content: 'Stravia重启后的压缩首轮提问' };
      const r3 = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        messages: [sys3, ckpt, u3],
      });
      assert.equal(r3.status, 200);

      const sentAfterRestart = mockSrv.capturedBodies[mockSrv.capturedBodies.length - 1];
      assert.equal(
        sentAfterRestart.messages.length,
        2,
        'After Stravia restart, Guard MUST downgrade to [system, single_user]!'
      );
      assert.equal(
        sentAfterRestart.messages.some((m) => m.role === 'assistant' || m.role === 'tool'),
        false,
        'ZERO assistant or tool messages may be sent on cold fallback!'
      );
      assert.equal(sentAfterRestart.messages[1].content.includes('重启前两轮完整摘要'), true);
      assert.equal(sentAfterRestart.messages[1].content.includes('Stravia重启后的压缩首轮提问'), true);

      const lastAudit = sim.auditLog[sim.auditLog.length - 1];
      assert.equal(lastAudit.groupingReason, 'new_root');
      assert.equal(lastAudit.fresh, true, 'New root MUST be 100% fresh=true!');
      assert.equal(lastAudit.stepAfter, 1);
      assert.equal(sim.antiBanViolations.length, 0, 'ZERO anti-ban violations after Stravia restart!');
      assert.equal(guardSrv.guard.stats.softLineageColdFallbacks, 1);
      assert.equal(guardSrv.guard.stats.compactionsHandled, 1);
      console.log('RT3_STRAVIA_RESTART_EPOCH_FAIL_CLOSED_PASSED');
    } finally {
      guardSrv.server.close();
      mockSrv.server.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  }

  // ==========================================================================
  // RED-TEAM #4:
  //   4A: >12h idle timeout -> automatic pure-User cold start
  //   4B: >380KB payload ceiling -> automatic pure-User cold start
  // ==========================================================================
  {
    const sim = new StraviaV0710Simulator();
    const mockSrv = await startStraviaV0710MockServer(sim);
    let nowMs = sim.nowMs;

    const guardSrv = await startAgyChainGuardServer({
      upstreamUrl: mockSrv.url,
      midTopicPolicy: 'bootstrap_fresh_context',
      preDoneDrainMs: 0,
      nowFn: () => nowMs,
      straviaEpochProvider: () => 'proc:boot1:686737:100100',
    });

    try {
      // --- 4A: 12h + 1min idle timeout ---
      const sys4a = { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\rt4_ttl\\history.json\nNova' };
      const u4a_1 = { role: 'user', content: '睡前最后一轮讨论：' + '参数校准_'.repeat(90) };
      await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        messages: [sys4a, u4a_1],
      });

      // Advance 12 hours + 60 seconds (> 12h Guard limit, even before 24h Stravia TTL!)
      const twelveHoursPlusMs = 12 * 60 * 60 * 1000 + 60_000;
      nowMs += twelveHoursPlusMs;
      sim.advanceTimeMs(twelveHoursPlusMs);

      const ckpt4a = {
        role: 'user',
        content: '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n隔夜 12 小时后的压缩快照。\n</context_checkpoint>',
      };
      const u4a_2 = { role: 'user', content: '早安！隔了12小时继续工作' };
      const r4a = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        messages: [sys4a, ckpt4a, u4a_2],
      });
      assert.equal(r4a.status, 200);
      const sent4a = mockSrv.capturedBodies[mockSrv.capturedBodies.length - 1];
      assert.equal(sent4a.messages.length, 2, '>12h idle compaction MUST downgrade to [system, single_user]!');
      assert.equal(sent4a.messages.some((m) => m.role === 'assistant'), false);
      assert.equal(sim.auditLog[sim.auditLog.length - 1].fresh, true);
      assert.equal(sim.antiBanViolations.length, 0);
      assert.equal(guardSrv.guard.stats.softLineageColdFallbacks, 1);

      // --- 4B: >380KB total non-system payload ceiling ---
      const sys4b = { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\rt4_380kb\\history.json\nNova' };
      const u4b_1 = { role: 'user', content: '大载荷测试第1轮：' + 'A'.repeat(40_000) };
      mockSrv.setNextResponseSpec({
        reasoning: '思考',
        content: '大载荷回复：' + 'B'.repeat(40_000),
      });
      await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        messages: [sys4b, u4b_1],
      });

      // Giant checkpoint + new user (~340KB) + 80KB minimal 1-turn tail = ~420KB > 380KB ceiling!
      const giantCkpt = {
        role: 'user',
        content:
          '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n' +
          '超长压缩账本数据_'.repeat(13_000) +
          '\n</context_checkpoint>',
      };
      const u4b_2 = { role: 'user', content: '附带大段日志的新提问：' + 'L'.repeat(40_000) };
      assert.equal(
        measureMessagesUtf8Bytes([giantCkpt, u4b_2]) + 80_000 > 380 * 1024,
        true,
        'Test setup must exceed 380KB when hot tail is included'
      );

      const r4b = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        messages: [sys4b, giantCkpt, u4b_2],
      });
      assert.equal(r4b.status, 200);
      const sent4b = mockSrv.capturedBodies[mockSrv.capturedBodies.length - 1];
      assert.equal(sent4b.messages.length, 2, '>380KB compaction MUST downgrade to [system, single_user]!');
      assert.equal(sent4b.messages.some((m) => m.role === 'assistant'), false);
      assert.equal(sim.auditLog[sim.auditLog.length - 1].fresh, true);
      assert.equal(sim.antiBanViolations.length, 0);
      assert.equal(guardSrv.guard.stats.softLineageColdFallbacks, 2);
      console.log('RT4_12H_TTL_AND_380KB_CEILING_FAIL_CLOSED_PASSED');
    } finally {
      guardSrv.server.close();
      mockSrv.server.close();
    }
  }

  // ==========================================================================
  // RED-TEAM #5:
  //   Gemini Native Function Calling `thought_signature` Anti-Stripping &
  //   wire.rs:840 Anti-Tamper Validator (Zero 400s across pre- & post-compaction FC)
  // ==========================================================================
  {
    const sim = new StraviaV0710Simulator();
    const mockSrv = await startStraviaV0710MockServer(sim);

    const guardSrv = await startAgyChainGuardServer({
      upstreamUrl: mockSrv.url,
      midTopicPolicy: 'bootstrap_fresh_context',
      preDoneDrainMs: 0,
      straviaEpochProvider: () => 'proc:boot1:686737:100100',
    });

    try {
      const sys5 = { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\rt5_fc_sig\\history.json\nNova' };
      const u5_1 = { role: 'user', content: '请并行调用 ReadCode 与 Outline 检查网关模块' };

      // Step 1a: Assistant emits parallel native tool_calls WITH thought_signature + bare reasoning_content
      mockSrv.setNextResponseSpec({
        reasoning: '需要先并行读取源码和符号大纲',
        content: '',
        toolCalls: [
          { id: 'call_rt5_read', name: 'vcptools', arguments: { tool_name: 'ProjectForge', command: 'ReadCode' } },
          { id: 'call_rt5_outline', name: 'vcptools', arguments: { tool_name: 'ProjectForge', command: 'Outline' } },
        ],
      });
      const r5_1a = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [sys5, u5_1],
      });
      assert.equal(r5_1a.status, 200);

      // Step 1b: Tool loop continuation returns raw tool results -> Assistant finishes Turn 1
      const rawToolRes1 = { role: 'tool', tool_call_id: 'call_rt5_read', content: 'RAW_CODE_PAYLOAD_' + 'X'.repeat(500) };
      const rawToolRes2 = { role: 'tool', tool_call_id: 'call_rt5_outline', content: 'RAW_OUTLINE_PAYLOAD_' + 'Y'.repeat(500) };
      mockSrv.setNextResponseSpec({
        reasoning: '工具结果已齐备，给出完整审查结论',
        content: '已完成源码与大纲双路核对，所有符号边界清晰无误。' + '结论详情_'.repeat(40),
      });
      const r5_1b = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [
          sys5,
          u5_1,
          {
            role: 'assistant',
            content: '',
            // Notice VChat client strips thought_signature on history replay, testing Guard vault + tape fidelity!
            tool_calls: [
              { id: 'call_rt5_read', type: 'function', function: { name: 'vcptools', arguments: '{"command":"ReadCode","tool_name":"ProjectForge"}' } },
              { id: 'call_rt5_outline', type: 'function', function: { name: 'vcptools', arguments: '{"command":"Outline","tool_name":"ProjectForge"}' } },
            ],
          },
          rawToolRes1,
          rawToolRes2,
        ],
      });
      assert.equal(r5_1b.status, 200);
      const a5_1FinalText = parseSseAssistantText(r5_1b.text);
      const initialCascadeId = sim.auditLog[0].cascadeId;

      // Turn 2 before compaction: VChat folds old role:"tool" into "原始结果保留上下文摘要"
      const u5_2 = { role: 'user', content: '很好，再补充确认一下配置项默认值。' };
      mockSrv.setNextResponseSpec({
        reasoning: '确认默认常量',
        content: '默认软血缘窗口上限为 380KB，静置超时上限为 12 小时。' + '参数表_'.repeat(40),
      });
      const r5_2 = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [
          sys5,
          u5_1,
          {
            role: 'assistant',
            content: '',
            tool_calls: [
              { id: 'call_rt5_read', type: 'function', function: { name: 'vcptools', arguments: '{"command":"ReadCode","tool_name":"ProjectForge"}' } },
              { id: 'call_rt5_outline', type: 'function', function: { name: 'vcptools', arguments: '{"command":"Outline","tool_name":"ProjectForge"}' } },
            ],
          },
          { role: 'tool', tool_call_id: 'call_rt5_read', content: '原始结果保留上下文摘要' },
          { role: 'tool', tool_call_id: 'call_rt5_outline', content: '原始结果保留上下文摘要' },
          { role: 'user', content: '[[VCP调用结果信息汇总: ReadCode & Outline 成功 VCP调用结果结束]]' },
          { role: 'assistant', content: a5_1FinalText },
          u5_2,
        ],
      });
      assert.equal(r5_2.status, 200);

      // Now trigger VChat <context_checkpoint> Compaction AND ask model to invoke another tool post-compaction!
      const ckpt5 = {
        role: 'user',
        content: '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n早期背景已归档。\n</context_checkpoint>',
      };
      const u5_comp = { role: 'user', content: '压缩后请继续调用 Bash 跑一次冒烟测试' };
      mockSrv.setNextResponseSpec({
        reasoning: '压缩后发起新的工具调用',
        content: '',
        toolCalls: [
          { id: 'call_rt5_post_bash', name: 'vcptools', arguments: { tool_name: 'ProjectForge', command: 'Bash' } },
        ],
      });
      const r5_comp = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [sys5, ckpt5, u5_comp],
      });
      assert.equal(
        r5_comp.status,
        200,
        'Compaction grafting tool_calls turns MUST pass wire.rs:840 signature check with ZERO 400s!'
      );

      const sentComp5 = mockSrv.capturedBodies[mockSrv.capturedBodies.length - 1];
      const graftedTcAssistant = sentComp5.messages.find(
        (m) => m.role === 'assistant' && Array.isArray(m.tool_calls) && m.tool_calls.length === 2
      );
      assert.ok(graftedTcAssistant, 'Retained hot tail must include the parallel tool_calls assistant turn!');
      assert.equal(graftedTcAssistant.reasoning_content, undefined, 'Bare reasoning_content stripped cleanly');
      for (const tc of graftedTcAssistant.tool_calls) {
        assert.ok(
          tc?.extra_content?.google?.thought_signature,
          'Every Gemini tool_call in grafted hot tail MUST retain extra_content.google.thought_signature!'
        );
      }
      // Raw tool results (NOT VChat's "原始结果保留上下文摘要") must be preserved in grafted hot tail!
      const graftedTools = sentComp5.messages.filter((m) => m.role === 'tool');
      assert.equal(graftedTools.length, 2);
      assert.equal(graftedTools[0].content.includes('RAW_CODE_PAYLOAD_'), true);

      const comp5Audit = sim.auditLog[sim.auditLog.length - 1];
      assert.equal(comp5Audit.groupingReason.startsWith('soft_lineage:'), true);
      assert.equal(comp5Audit.cascadeId, initialCascadeId);
      assert.equal(comp5Audit.windowIndex, 1);

      // Complete the post-compaction tool loop continuation!
      mockSrv.setNextResponseSpec({
        reasoning: '冒烟测试全绿',
        content: '压缩后工具链闭环验证通过！',
      });
      const r5_comp_cont = await postChat(guardSrv.url, headers, {
        model: 'gemini-4-argon',
        stream: true,
        tools: toolsSchema,
        messages: [
          sys5,
          ckpt5,
          u5_comp,
          {
            role: 'assistant',
            content: '',
            tool_calls: [
              { id: 'call_rt5_post_bash', type: 'function', function: { name: 'vcptools', arguments: '{"command":"Bash","tool_name":"ProjectForge"}' } },
            ],
          },
          { role: 'tool', tool_call_id: 'call_rt5_post_bash', content: 'EXIT_0_ALL_GREEN' },
        ],
      });
      assert.equal(r5_comp_cont.status, 200);
      const contAudit = sim.auditLog[sim.auditLog.length - 1];
      assert.equal(contAudit.groupingReason, 'tool_continuation');
      assert.equal(contAudit.cascadeId, initialCascadeId);
      assert.equal(sim.antiBanViolations.length, 0);
      console.log('RT5_GEMINI_TOOL_SIGNATURE_INTEGRITY_ZERO_400_PASSED');
    } finally {
      guardSrv.server.close();
      mockSrv.server.close();
    }
  }

  console.log('V1310_ALL_5_RED_TEAM_SECURITY_TESTS_PASSED');
}

runRedTeamSuite().catch((err) => {
  console.error('RED_TEAM_SUITE_FAILED:', err);
  process.exit(1);
});
