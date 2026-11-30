import assert from 'node:assert/strict';
import http from 'node:http';
import {
  startAgyChainGuardServer,
  isTransientTrayMessage,
  isContextCheckpointMessage,
  isTransientOneRingNotice,
  isFrontendToolSummaryUser,
  isBackendTextToolPayloadUser,
  computeAnchorFingerprint,
} from '../agy-chain-guard.mjs';

function startControllableMockUpstream() {
  let nextMode = 'ok';
  const capturedBodies = [];

  const server = http.createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/v1/models') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ object: 'list', data: [{ id: 'gemini-4-hydrogen' }] }));
      return;
    }

    if (req.method === 'POST' && req.url === '/v1/chat/completions') {
      const ct = req.headers['content-type'] || '';
      if (ct.includes(',') || ct.toLowerCase() !== 'application/json') {
        res.writeHead(415, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end(`Unsupported Media Type: ${ct}`);
        return;
      }

      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
        capturedBodies.push(body);
        const mode = nextMode;

        if (mode === '503_json') {
          res.writeHead(503, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: { message: 'Vendor execution could not be prepared', code: 'provider_unavailable' } }));
          return;
        }
        if (mode === '403_tos_json') {
          res.writeHead(403, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: { code: 'upstream_error', message: 'Vendor upstream request failed' } }));
          return;
        }
        if (mode === '200_sse_gemini_filter_block') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-gem-filter', choices: [{ index: 0, delta: { content: "This request was blocked by Gemini's filters. They can occasionally trigger by mistake on safe coding, security, or biology-related queries. Please try rephrasing your prompt. You can [send feedback](https://aistudio.google.com/docs/troubleshooting#file-bug) or read more about [our policies here](https://policies.google.com/terms/generative-ai/use-policy)." }, finish_reason: 'content_filter' }] })}\n\n`);
          res.write('data: [DONE]\n\n');
          res.end();
          return;
        }
        if (mode === '200_sse_upstream_error') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-VCP-upstream-error-123', choices: [{ index: 0, delta: { content: '[UPSTREAM_ERROR] 403 Forbidden' }, finish_reason: 'stop' }] })}\n\n`);
          res.write('data: [DONE]\n\n');
          res.end();
          return;
        }
        if (mode === '200_sse_truncated_no_finish') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-trunc', choices: [{ index: 0, delta: { reasoning_content: 'half thought...', content: 'partial ' } }] })}\n\n`);
          res.end();
          return;
        }
        if (mode === '200_sse_tool_call') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-tc', choices: [{ index: 0, delta: { reasoning_content: 'need_tool_thought' } }] })}\n\n`);
          res.write(
            `data: ${JSON.stringify({
              id: 'chatcmpl-tc',
              choices: [{
                index: 0,
                delta: {
                  tool_calls: [{
                    index: 0,
                    id: 'call_live_001',
                    type: 'function',
                    function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' },
                    extra_content: { google: { thought_signature: 'sig_5x_verified' } },
                  }],
                },
                finish_reason: 'tool_calls',
              }],
            })}\n\n`
          );
          res.write('data: [DONE]\n\n');
          res.end();
          return;
        }
        if (mode === '200_sse_text_tool_req') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-txt-tc', choices: [{ index: 0, delta: { reasoning_content: 'text_tool_thought' } }] })}\n\n`);
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-txt-tc', choices: [{ index: 0, delta: { content: '<<<[TOOL_REQUEST]>>>\ntool_name:「始」Demo「末」\n<<<[END_TOOL_REQUEST]>>>' }, finish_reason: 'stop' }] })}\n\n`);
          res.write('data: [DONE]\n\n');
          res.end();
          return;
        }
        if (mode === '200_sse_delayed_eof_after_done') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-go-race', choices: [{ index: 0, delta: { reasoning_content: 'go_thought' } }] })}\n\n`);
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-go-race', choices: [{ index: 0, delta: { content: 'go_reply' }, finish_reason: 'stop' }] })}\n\n`);
          res.write('data: [DONE]\n\n');
          // Keep upstream HTTP chunked stream open for 80ms after [DONE] (simulates Caddy/Stravia trailer lag)
          setTimeout(() => {
            if (!res.writableEnded && !res.destroyed) res.end();
          }, 80);
          return;
        }
        if (mode === '200_sse_silent_dailynote_fc') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-dn', choices: [{ index: 0, delta: { reasoning_content: 'diary_thought', content: '归档好啦！' } }] })}\n\n`);
          res.write(`data: ${JSON.stringify({
            id: 'chatcmpl-dn',
            choices: [{
              index: 0,
              delta: {
                tool_calls: [{
                  index: 0,
                  id: 'call_dailynote_live_999',
                  type: 'function',
                  function: { name: 'vcptools', arguments: '{"tool_name":"DailyNote","command":"create","archery":"no_reply"}' },
                  extra_content: { google: { thought_signature: 'sig_dailynote_999' } },
                }],
              },
              finish_reason: 'tool_calls',
            }],
          })}\n\n`);
          res.write('data: [DONE]\n\n');
          res.end();
          return;
        }
        if (mode === '200_sse_flowlock_split_sh') {
          // Simulate Stravia v0.7.9 appending <!--sh:...--> in a separate SSE chunk right after [[Flowlock::Stop]]
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-fl', choices: [{ index: 0, delta: { reasoning_content: '<!--sp:abc:p:0:s-->done<!--sp:abc:p:0:e-->' } }] })}\n\n`);
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-fl', choices: [{ index: 0, delta: { content: '汇报完毕！\n\n[[Flowlock::Stop]]' } }] })}\n\n`);
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-fl', choices: [{ index: 0, delta: { content: '<!--sh:wahmfyugxlvylexivveuxiuqahvz-->\n' }, finish_reason: 'stop' }] })}\n\n`);
          res.write('data: [DONE]\n\n');
          res.end();
          return;
        }

        res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
        res.write(`data: ${JSON.stringify({ id: 'chatcmpl-ok', choices: [{ index: 0, delta: { reasoning_content: `thought_${capturedBodies.length}` } }] })}\n\n`);
        res.write(`data: ${JSON.stringify({ id: 'chatcmpl-ok', choices: [{ index: 0, delta: { content: `reply_${capturedBodies.length}` }, finish_reason: 'stop' }] })}\n\n`);
        res.write('data: [DONE]\n\n');
        res.end();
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
        setMode(m) {
          nextMode = m;
        },
      });
    });
  });
}

function extractClientContentFromSse(sseText) {
  let out = '';
  for (const line of sseText.split('\n')) {
    const t = line.trim();
    if (!t.startsWith('data:')) continue;
    const p = t.slice(5).trim();
    if (!p || p === '[DONE]') continue;
    const j = JSON.parse(p);
    const c = j?.choices?.[0]?.delta?.content;
    if (typeof c === 'string') out += c;
  }
  return out;
}

async function main() {
  const mockUp = await startControllableMockUpstream();
  const guardSrv = await startAgyChainGuardServer({
    upstreamUrl: mockUp.url,
    maxTapes: 4,
    maxBodyBytes: 64 * 1024,
  });

  try {
    // Unit assertions for v1.2.0 classifiers & anchor fingerprint unification
    const decoratedUserTurn1 = {
      role: 'user',
      content: [
        {
          type: 'text',
          text:
            '你好小克！\n\n[本信息由VCPChat客户端注入]\n视觉通感规则...\n[临时注入结束]\n【节点 Master 窗口深度感知数据】\n活跃窗口: VSCode, Chrome\n[OneRing通知:UserA于2026-11-29 20:23:47.657发送于VCPChat]',
        },
      ],
    };
    const cleanPersistedUserTurn1 = {
      role: 'user',
      content: '你好小克！\n[OneRing通知:UserA于2026-11-29 20:23:47发送于VCPChat]',
    };
    assert.equal(
      computeAnchorFingerprint(decoratedUserTurn1),
      computeAnchorFingerprint(cleanPersistedUserTurn1),
      'String vs CapturePreprocessor text[] + user_suffix + 窗口深度感知数据 must produce identical anchor fingerprint!'
    );

    assert.equal(
      isBackendTextToolPayloadUser({ role: 'user', content: '<!-- VCP_TOOL_PAYLOAD -->\nResults: ok\n<!-- VCP_TOOL_PAYLOAD_END -->' }),
      true
    );
    assert.equal(
      isBackendTextToolPayloadUser({ role: 'user', content: '【工具执行返回结果】\nok\n【工具执行返回结束】' }),
      true
    );

    const checkpointMsg = {
      role: 'user',
      content: '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n含 VCP_RAG_BLOCK_START、今天是2026/11/29、【节点 Master 窗口简报】\n</context_checkpoint>',
    };
    assert.equal(isContextCheckpointMessage(checkpointMsg), true);
    assert.equal(isTransientTrayMessage(checkpointMsg), false);

    // 1. Test 403 / 503 / SSE error / truncated rollback
    const sysMsg = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_v120_fc\\history.json\n你是AI助手。' };
    mockUp.setMode('403_tos_json');
    const r403 = await fetch(`${guardSrv.url}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json; charset=utf-8' },
      body: JSON.stringify({ model: 'gemini-4-hydrogen', stream: true, messages: [sysMsg, decoratedUserTurn1] }),
    });
    assert.equal(r403.status, 403);
    assert.equal(guardSrv.guard.tapes.size, 0);

    // 2. Test v1.2.0 Text-Mode Tool Loop (VCP_FC_DEBUG=false) + Ephemeral User Suffix/Capture + Flowlock <!--sh:--> Shield!
    const sysTextLoop = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_v120_textloop\\history.json\n你是Anvil。' };
    mockUp.setMode('200_sse_text_tool_req');
    const rTxt1 = await fetch(`${guardSrv.url}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ model: 'gemini-4-neon', stream: true, messages: [sysTextLoop, decoratedUserTurn1] }),
    });
    await rTxt1.text();

    // Text-mode tool loop continuation (GeminiStreamPatch unwrapped 【工具执行返回结果】) -> finishes with [[Flowlock::Stop]]<!--sh:...-->!
    mockUp.setMode('200_sse_flowlock_split_sh');
    const rTxt1b = await fetch(`${guardSrv.url}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: 'gemini-4-neon',
        stream: true,
        messages: [
          sysTextLoop,
          decoratedUserTurn1,
          { role: 'assistant', content: '<<<[TOOL_REQUEST]>>>\ntool_name:「始」Demo「末」\n<<<[END_TOOL_REQUEST]>>>' },
          { role: 'user', content: '【工具执行返回结果】\nDemo output 123\n【工具执行返回结束】' },
        ],
      }),
    });
    const clientSseTxt1b = await rTxt1b.text();
    const clientVisible1b = extractClientContentFromSse(clientSseTxt1b);
    const vchatFlowlockRegex = /^[ \t]*\[\[Flowlock::(Start|Stop|Complete|Fail|NextHeartbeat)(?:::(\d+))?\]\][ \t]*$/gim;
    assert.equal(vchatFlowlockRegex.test(clientVisible1b), true, 'VChat CONTROL_LINE_REGEX must match [[Flowlock::Stop]] despite Stravia v0.7.9 <!--sh:-->!');

    // Next user turn in text-mode topic: decoratedUserTurn1 is now cleanPersistedUserTurn1, tool batch projected to 【工具返回批次开始｜...】
    mockUp.setMode('ok');
    const rTxt2 = await fetch(`${guardSrv.url}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: 'gemini-4-neon',
        stream: true,
        messages: [
          sysTextLoop,
          cleanPersistedUserTurn1,
          { role: 'assistant', content: '<<<[TOOL_REQUEST]>>>\ntool_name:「始」Demo「末」\n<<<[END_TOOL_REQUEST]>>>' },
          { role: 'user', content: '【工具返回批次开始｜时间：2026-11-29T20:30:00.000+08:00】\nDemo summary\n【工具返回批次结束｜时间：2026-11-29T20:30:00.000+08:00】' },
          { role: 'assistant', content: '汇报完毕！\n\n[[Flowlock::Stop]]\n<!--sh:wahmfyugxlvylexivveuxiuqahvz-->\n' },
          {
            role: 'user',
            content: '继续第二句话！\n\n[本信息由VCPChat客户端注入]\n临时规则...\n[临时注入结束]',
          },
        ],
      }),
    });
    await rTxt2.text();
    assert.equal(guardSrv.guard.stats.rewindsDetected, 0, 'ZERO false rewinds on text-mode tool loop + ephemeral user suffix/capture!');
    const sentTxt2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
    // Verify tape kept RAW unmodified <!--sh:...--> without extra \n for Stravia SignedTurnDigest!
    assert.equal(
      sentTxt2.messages[4].content,
      '汇报完毕！\n\n[[Flowlock::Stop]]<!--sh:wahmfyugxlvylexivveuxiuqahvz-->\n',
      'Tape preserves exact unmodified <!--sh:--> string for upstream signature verification!'
    );

    // 3. Test Mid-Topic Model Switching (gemini-4-neon -> gemini-4-hydrogen in same topic!)
    const rSwitchModel = await fetch(`${guardSrv.url}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: 'gemini-4-hydrogen',
        stream: true,
        messages: [
          sysTextLoop,
          cleanPersistedUserTurn1,
          { role: 'assistant', content: '汇报完毕！' },
          { role: 'user', content: '我现在切到 hydrogen 模型啦！' },
        ],
      }),
    });
    await rSwitchModel.text();
    const sentSwitched = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
    assert.equal(sentSwitched.model, 'gemini-4-hydrogen', 'Mid-topic model switch MUST NOT be locked to old frozenModel!');

    // 4. Test Native FC 3-step loop + 413 oversized payload + LRU eviction
    const toolsDef = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];
    mockUp.setMode('200_sse_tool_call');
    await (await fetch(`${guardSrv.url}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ model: 'gemini-4-hydrogen', stream: true, tools: toolsDef, messages: [sysMsg, checkpointMsg, cleanPersistedUserTurn1] }),
    })).text();

    mockUp.setMode('ok');
    await (await fetch(`${guardSrv.url}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: 'gemini-4-hydrogen',
        stream: true,
        tools: toolsDef,
        messages: [
          sysMsg,
          checkpointMsg,
          cleanPersistedUserTurn1,
          { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' } }] },
          { role: 'tool', tool_call_id: 'call_live_001', content: '{"ok":true}' },
        ],
      }),
    })).text();
    const sentNative2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
    assert.equal(sentNative2.messages[3].tool_calls[0].extra_content?.google?.thought_signature, 'sig_5x_verified');

    const hugeResp = await fetch(`${guardSrv.url}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ model: 'gemini-4-hydrogen', messages: [{ role: 'user', content: 'x'.repeat(80 * 1024) }] }),
    });
    assert.equal(hugeResp.status, 413);

    for (const tid of ['t_lru_1', 't_lru_2', 't_lru_3']) {
      await (await fetch(`${guardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'gemini-4-hydrogen',
          stream: true,
          messages: [
            { role: 'system', content: `当前聊天记录文件路径: C:\\app\\vcp\\topics\\${tid}\\history.json` },
            { role: 'user', content: `hi ${tid}` },
          ],
        }),
      })).text();
    }
    assert.equal(guardSrv.guard.tapes.size, 4);
    assert.equal(guardSrv.guard.stats.tapesEvicted >= 1, true);
    assert.equal(guardSrv.guard.stats.flowlockCommentsShielded >= 1, true);

    // 5. v1.2.1 Deep Audit Assertions:
    // 5a. WindowSensor 6 fold states + {{VCPScreenShot}} ephemeral image_url vs genuine user image
    const userImgPart = { type: 'image_url', image_url: { url: 'data:image/png;base64,USER_UPLOAD_AAA' } };
    const autoShotImgPart = { type: 'image_url', image_url: { url: 'data:image/jpeg;base64,EPHEMERAL_SCREENSHOT_BBB' } };
    const turn1WithAutoShotAndRadar = {
      role: 'user',
      content: [
        {
          type: 'text',
          text:
            '帮我看下这张参考图和当前桌面报错\n\n[附加图片: file:///C:/ref.png]\n[节点 Master 窗口感知雷达已就绪，当前语境无需展开]\n截图成功: FullScreen\n分辨率: 1920 × 1080 像素\n传输格式: JPEG（质量 85）\n截图方式: DXGI（已记忆进程 game.exe 需要此方式）\n[OneRing通知:UserA于2026-11-29 21:20:00.123发送于VCPChat]',
        },
        userImgPart,
        autoShotImgPart,
      ],
    };
    const turn2PersistedUserWithRefOnly = {
      role: 'user',
      content: [
        { type: 'text', text: '帮我看下这张参考图和当前桌面报错\n\n[附加图片: file:///C:/ref.png]' },
        userImgPart,
      ],
    };
    assert.equal(
      computeAnchorFingerprint(turn1WithAutoShotAndRadar),
      computeAnchorFingerprint(turn2PersistedUserWithRefOnly),
      'Auto-injected {{VCPScreenShot}} image_url + radar fold must not alter durable anchor fingerprint, while user attachment remains fingerprinted!'
    );
    assert.equal(
      isTransientTrayMessage({ role: 'user', content: '[系统提示:]\n[节点 Master 窗口感知雷达已就绪，当前语境无需展开]' }),
      true
    );

    // 5b. Seam-split SSE Flowlock shield ("[[Flowlock::Complete" + "]]<!--sh:xyz-->")
    const { shieldFlowlockStreamDelta, isEphemeralContinuationPrompt } = await import('../agy-chain-guard.mjs');
    const seamRes = shieldFlowlockStreamDelta('阶段完成\n[[Flowlock::Complete', ']]<!--sh:seamtest123-->\n');
    assert.equal(seamRes.clientDelta, ']]\n<!--sh:seamtest123-->\n', 'Cross-chunk seam split must still insert newline before <!--sh:!');
    assert.equal(isEphemeralContinuationPrompt({ role: 'user', content: '[系统提示:] 请继续' }), true);
    assert.equal(
      isEphemeralContinuationPrompt({
        role: 'user',
        content: '[系统提示:] [Flowlock Step 2/2]\n[本信息由VCPChat客户端注入]\n规则\n[临时注入结束]',
      }),
      true
    );

    // 5c. Multi-step Flowlock Heartbeats + Subsequent Real User Turn (ZERO false rewinds, full tape retention!)
    const flGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, maxTapes: 8 });
    try {
      const flSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_flowlock_v121\\history.json\n你是Nova。' };
      const u1 = { role: 'user', content: '记得开心流啊nova hh' };
      mockUp.setMode('ok');
      // Turn 1: User starts Flowlock
      await (await fetch(`${flGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [flSys, u1] }),
      })).text();
      // Heartbeat 1: Ephemeral Step 2 prompt (NOT saved to history.json)
      await (await fetch(`${flGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'gemini-4-carbon',
          stream: true,
          messages: [
            flSys,
            u1,
            { role: 'assistant', content: 'Step 1 done\n[[Flowlock::Start]]' },
            { role: 'user', content: '[系统提示:] [Flowlock Step 2/3]' },
          ],
        }),
      })).text();
      // Heartbeat 2: Ephemeral Step 3 prompt (history.json has consecutive assistant messages, NO Step 2 user prompt!)
      await (await fetch(`${flGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'gemini-4-carbon',
          stream: true,
          messages: [
            flSys,
            u1,
            { role: 'assistant', content: 'Step 1 done\n[[Flowlock::Start]]' },
            { role: 'assistant', content: 'Step 2 done' },
            { role: 'user', content: '[系统提示:] 请继续' },
          ],
        }),
      })).text();
      // Turn 2: Real human follow-up message after Flowlock completed!
      await (await fetch(`${flGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'gemini-4-carbon',
          stream: true,
          messages: [
            flSys,
            u1,
            { role: 'assistant', content: 'Step 1 done\n[[Flowlock::Start]]' },
            { role: 'assistant', content: 'Step 2 done' },
            { role: 'assistant', content: 'Step 3 done\n[[Flowlock::Complete]]' },
            { role: 'user', content: '太棒了nova，辛苦啦！' },
          ],
        }),
      })).text();

      assert.equal(flGuardSrv.guard.stats.rewindsDetected, 0, 'Flowlock heartbeats + follow-up user turn MUST have 0 false rewinds!');
      assert.equal(flGuardSrv.guard.stats.flowlockContinuations, 2, 'Must count 2 Flowlock continuations!');
      const finalOutbound = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
      // Expected tape: [flSys, u1, asst1, step2_prompt, asst2, step3_prompt, asst3, u2] = 8 messages!
      assert.equal(finalOutbound.messages.length, 8, 'All Flowlock assistant replies and prompts must remain intact on upstream tape!');
    } finally {
      flGuardSrv.server.close();
    }

    // 6. v1.2.2 Live-Production Regression Assertions:
    // 6a. Go New-API immediate socket destroy upon seeing "data: [DONE]" (before upstream EOF!)
    const raceGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, maxTapes: 8 });
    try {
      const raceSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_go_newapi_race\\history.json' };
      mockUp.setMode('200_sse_delayed_eof_after_done');
      await new Promise((resolve, reject) => {
        const payloadBuf = Buffer.from(JSON.stringify({
          model: 'gemini-4-carbon',
          stream: true,
          messages: [raceSys, { role: 'user', content: '测试New-API读到DONE立即关连接' }],
        }), 'utf8');
        const goClientReq = http.request(`${raceGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'Content-Length': payloadBuf.length },
        }, (goRes) => {
          let buf = '';
          goRes.on('data', (chunk) => {
            buf += chunk.toString('utf8');
            if (buf.includes('data: [DONE]')) {
              // Exact Go New-API bufio.Scanner behavior: destroy socket immediately upon [DONE]!
              goRes.destroy();
              goClientReq.destroy();
              setTimeout(resolve, 120);
            }
          });
          goRes.on('error', () => {});
        });
        goClientReq.on('error', (err) => {
          if (err.code !== 'ECONNRESET') reject(err);
        });
        goClientReq.write(payloadBuf);
        goClientReq.end();
      });

      assert.equal(raceGuardSrv.guard.stats.turnsCommitted, 1, 'Go New-API closing socket right after [DONE] MUST commit turn!');
      assert.equal(raceGuardSrv.guard.stats.abortedOrFailedNotCommitted, 0, 'Post-[DONE] socket close MUST NOT count as aborted!');

      // 6b. Silent Native FC (DailyNote with archery:"no_reply") followed by next human user turn!
      const dnSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_silent_dailynote\\history.json' };
      const dnTools = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];
      mockUp.setMode('200_sse_silent_dailynote_fc');
      await (await fetch(`${raceGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, tools: dnTools, messages: [dnSys, { role: 'user', content: '记得image下面放一个啊hhh' }] }),
      })).text();

      // Next turn: VChat hostedToolHistory drops unsealed no_reply tool_call and sends next human user message
      mockUp.setMode('ok');
      await (await fetch(`${raceGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'gemini-4-carbon',
          stream: true,
          tools: dnTools,
          messages: [
            dnSys,
            { role: 'user', content: '记得image下面放一个啊hhh' },
            { role: 'assistant', content: '归档好啦！' },
            { role: 'user', content: '现在再聊两句日常看看有没有问题' },
          ],
        }),
      })).text();

      assert.equal(raceGuardSrv.guard.stats.rewindsDetected, 0, 'Silent archery:no_reply turn MUST NOT cause false rewind on next turn!');
      assert.equal(raceGuardSrv.guard.stats.silentToolsClosed, 1, 'Must synthesize 1 closing tool receipt for silent DailyNote!');
      const dnOutbound2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
      // Expected: [dnSys, user1, assistant1_with_tool_call, synthetic_tool_response, user2]
      assert.equal(dnOutbound2.messages.length, 5);
      assert.equal(dnOutbound2.messages[2].tool_calls[0].extra_content?.google?.thought_signature, 'sig_dailynote_999');
      assert.equal(dnOutbound2.messages[3].role, 'tool');
      assert.equal(dnOutbound2.messages[3].tool_call_id, 'call_dailynote_live_999');
      assert.equal(dnOutbound2.messages[4].role, 'user');

      // 7. v1.2.3 Live-Production Regression Assertions (topic_1795963588392 exact repro):
      // 7a. Multimodal ReadFile tool loop (nativeToolResultMedia.js trailing role:"user" image frame) + follow-up human turn
      const mmSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_multimodal_tool\\history.json' };
      const mmTools = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];
      const mmU0 = { role: 'user', content: '帮我参考这张图画我和Nova比心\n[OneRing通知:UserA于2026-11-29 22:47:13发送于VCPChat；这是一个新对话的起点]' };
      mockUp.setMode('200_sse_tool_call');
      await (await fetch(`${raceGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, tools: mmTools, messages: [mmSys, mmU0] }),
      })).text();

      // Identify the tool_call_id emitted by mockUp ('200_sse_tool')
      const tapeAfterToolReq = [...raceGuardSrv.guard.tapes.values()].find((t) => t.topicKey.includes('t_multimodal_tool'));
      assert.ok(tapeAfterToolReq, 'Tape for t_multimodal_tool must exist');
      const emittedCallId = tapeAfterToolReq.committedMessages[tapeAfterToolReq.committedMessages.length - 1].tool_calls[0].id;

      // Backend nativeToolResultMedia.js projects image out of role:"tool" into a trailing role:"user" media message!
      mockUp.setMode('ok');
      const silentClosedBeforeMm = raceGuardSrv.guard.stats.silentToolsClosed;
      await (await fetch(`${raceGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'gemini-4-carbon',
          stream: true,
          tools: mmTools,
          messages: [
            mmSys,
            mmU0,
            { role: 'assistant', content: '', tool_calls: [{ id: emittedCallId, type: 'function', function: { name: 'vcptools', arguments: '{}' } }] },
            { role: 'tool', tool_call_id: emittedCallId, content: `REAL_POWERSHELL_AND_FILE_METADATA\n[Tool result "${emittedCallId}": 2 image(s) attached after the tool batch.]` },
            {
              role: 'user',
              content: [
                { type: 'text', text: `Tool result "${emittedCallId}" — image attachment(s):` },
                { type: 'image_url', image_url: { url: 'data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=' } },
              ],
            },
          ],
        }),
      })).text();

      assert.equal(raceGuardSrv.guard.stats.multimodalToolContinuations, 1, 'Must classify trailing image-attachment user frame as multimodal tool continuation!');
      assert.equal(raceGuardSrv.guard.stats.silentToolsClosed, silentClosedBeforeMm, 'Real tool continuation MUST NOT trigger synthetic silent closure!');
      const mmContOutbound = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
      assert.ok(
        JSON.stringify(mmContOutbound.messages).includes('REAL_POWERSHELL_AND_FILE_METADATA'),
        'Real role:tool text output MUST be preserved on upstream tape!'
      );

      // Next human turn ("太好看了!!!可爱捏nova"): frontend expands hosted history without backend temporary media user frame
      const rewindsBeforeMmFollowup = raceGuardSrv.guard.stats.rewindsDetected;
      await (await fetch(`${raceGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'gemini-4-carbon',
          stream: true,
          tools: mmTools,
          messages: [
            mmSys,
            mmU0,
            { role: 'assistant', content: '', tool_calls: [{ id: emittedCallId, type: 'function', function: { name: 'vcptools', arguments: '{}' } }] },
            { role: 'tool', tool_call_id: emittedCallId, content: '原始结果保留上下文摘要' },
            { role: 'user', content: '<<<[VCP_TOOL_BATCH_START:2026-11-29T22:51:47+08:00]>>>\n摘要\n<<<[VCP_TOOL_BATCH_END:2026-11-29T22:51:47+08:00]>>>' },
            { role: 'assistant', content: '画好啦哥哥！' },
            { role: 'user', content: '太好看了!!!可爱捏nova\n[OneRing通知:UserA于2026-11-29 22:59:33发送于VCPChat]' },
          ],
        }),
      })).text();
      assert.equal(raceGuardSrv.guard.stats.rewindsDetected, rewindsBeforeMmFollowup, 'Follow-up human turn after multimodal ReadFile MUST have 0 false rewinds!');

      // 7b. OneRing cross-topic prepend (9 blocks on Turn 1 -> 5 blocks on Turn 2 -> 0 blocks on Turn 3 after maxContextBlocks=10)
      const orSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_onering_sliding\\history.json' };
      const oldCrossTopic = [
        { role: 'user', content: '跨话题旧消息1\n[OneRing通知:UserA于2026-11-29 21:00:00发送于VCPChat；这是一个新对话的起点]' },
        { role: 'assistant', content: '跨话题旧回复1' },
        { role: 'user', content: '跨话题旧消息2\n[OneRing通知:UserA于2026-11-29 21:05:00发送于VCPChat]' },
        { role: 'assistant', content: '跨话题旧回复2' },
      ];
      const realTopicU0 = { role: 'user', content: '新空白话题第一句话\n[OneRing通知:UserA于2026-11-29 22:47:13发送于VCPChat；这是一个新对话的起点]' };
      const midWarnBeforeOr = raceGuardSrv.guard.stats.midTopicWarnings;
      const tapesBeforeOr = raceGuardSrv.guard.stats.tapesCreated;

      // Turn 1: OneRing prepends 4 cross-topic blocks before realTopicU0
      await (await fetch(`${raceGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [orSys, ...oldCrossTopic, realTopicU0] }),
      })).text();
      const orOut1 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
      assert.equal(orOut1.messages.length, 2, 'Brand-new topic Turn 1 MUST send only [system, user] so Stravia sees fresh=true!');
      assert.ok(orOut1.messages[1].content.includes('<onering_prior_context>'), 'Cross-topic OneRing history must be preserved inside <onering_prior_context>!');
      assert.equal(raceGuardSrv.guard.stats.midTopicWarnings, midWarnBeforeOr, 'Brand-new topic with OneRing prepend MUST NOT trigger midTopicWarnings!');
      assert.equal(raceGuardSrv.guard.stats.oneRingPrependsFolded, 4, 'Must record 4 folded OneRing prepend messages!');

      // Turn 2: Topic grew, OneRing drops all cross-topic prepends (0 blocks prepended!)
      await (await fetch(`${raceGuardSrv.url}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'gemini-4-carbon',
          stream: true,
          messages: [
            orSys,
            realTopicU0,
            { role: 'assistant', content: '第一句回复' },
            { role: 'user', content: '跨过10块阈值后的第二句话\n[OneRing通知:UserA于2026-11-29 23:00:00发送于VCPChat]' },
          ],
        }),
      })).text();
      assert.equal(raceGuardSrv.guard.stats.rewindsDetected, rewindsBeforeMmFollowup, 'Dropping OneRing cross-topic prepends MUST NOT trigger false rewind!');
      assert.equal(raceGuardSrv.guard.stats.tapesCreated, tapesBeforeOr + 1, 'Must stay on the exact same tape (1 tape created, not 2)!');

      // 7c. Closing tag [[/Flowlock::NextPrompt]]<!--sh:...--> seam-safe shield
      const { shieldFlowlockStreamDelta } = await import('../agy-chain-guard.mjs');
      const s1 = shieldFlowlockStreamDelta('[[Flowlock::NextPrompt]]继续干活[[/Flowlock::NextPrompt]]', '<!--sh:ovzfbxhktzve-->');
      assert.equal(s1.clientDelta, '\n<!--sh:ovzfbxhktzve-->', 'Must insert newline before <!--sh:...--> after [[/Flowlock::NextPrompt]]!');
      const s2 = shieldFlowlockStreamDelta('普通段落 [[Flowlock::Start]]', '<div>不会误插换行</div>');
      assert.equal(s2.clientDelta, '<div>不会误插换行</div>', 'Must NOT insert spurious newline before normal HTML tags!');
    } finally {
      raceGuardSrv.server.close();
    }

      // 8. v1.2.4 Cross-Model Switch (A -> B Fresh Handoff, A -> B -> A <cross_model_turn_sync>, A -> B -> A -> B Ping-Pong, Rewind & waiting_client):
      const xmGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, maxTapes: 16 });
      try {
        const xmSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_cross_model_v124\\history.json\n你是Nova。' };
        const xmTools = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];
        const xmU1 = { role: 'user', content: '第1轮：在 carbon 上建立架构基线' };

        // Step 8.1: Turn 1 on Model A (gemini-4-carbon)
        mockUp.setMode('200_sse_flowlock_split_sh');
        await (await fetch(`${xmGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, tools: xmTools, messages: [xmSys, xmU1] }),
        })).text();
        const xmSentA1 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(xmSentA1.messages.length, 2, 'Model A Turn 1 must start fresh [sys, u1]');

        const persistedA1 = {
          role: 'assistant',
          content: '汇报完毕！\n\n[[Flowlock::Stop]]\n<!--sh:wahmfyugxlvylexivveuxiuqahvz-->\n',
        };

        // Step 8.2: Turn 2 switches A -> B (gemini-4-hydrogen) with tool call on B!
        const xmU2 = { role: 'user', content: '第2轮：切到 hydrogen 帮我调工具查一下配置' };
        mockUp.setMode('200_sse_tool_call');
        await (await fetch(`${xmGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-hydrogen',
            stream: true,
            tools: xmTools,
            messages: [xmSys, xmU1, persistedA1, xmU2],
          }),
        })).text();

        const xmSentB2a = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(xmSentB2a.model, 'gemini-4-hydrogen');
        assert.equal(xmSentB2a.messages.length, 2, 'A -> B switch MUST send only [sys, handoff_user] so Model B gets fresh=true!');
        assert.equal(xmSentB2a.messages[1].role, 'user');
        assert.ok(xmSentB2a.messages[1].content.includes('<prior_context_handoff>'), 'Model B must receive <prior_context_handoff>');
        assert.ok(xmSentB2a.messages[1].content.includes('汇报完毕！'), 'Model B handoff must preserve Model A reply content');
        assert.equal(xmSentB2a.messages[1].content.includes('<!--sh:'), false, 'Foreign <!--sh:...--> comment MUST be stripped from <prior_context_handoff>!');
        assert.equal(xmSentB2a.messages[1].content.includes('[[Flowlock::'), false, 'Flowlock control tag MUST be stripped from <prior_context_handoff>!');
        assert.equal(xmGuardSrv.guard.stats.crossModelHandoffs, 1, 'Must record 1 crossModelHandoff on A -> B!');

        // Tool loop continuation on Model B
        mockUp.setMode('ok');
        await (await fetch(`${xmGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-hydrogen',
            stream: true,
            tools: xmTools,
            messages: [
              xmSys,
              xmU1,
              persistedA1,
              xmU2,
              {
                role: 'assistant',
                content: '',
                tool_calls: [{
                  id: 'call_live_001',
                  type: 'function',
                  function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' },
                  extra_content: { google: { thought_signature: 'sig_5x_verified' } },
                }],
              },
              { role: 'tool', tool_call_id: 'call_live_001', content: '{"config":"MAX_LOOP=10"}' },
            ],
          }),
        })).text();

        // Step 8.3: Turn 3 switches BACK A -> B -> A (gemini-4-carbon)!
        const xmU3 = { role: 'user', content: '第3轮：切回 carbon，请结合刚才 hydrogen 查到的 MAX_LOOP=10 给出结论' };
        const persistedB2Tc = {
          role: 'assistant',
          content: '',
          tool_calls: [{
            id: 'call_live_001',
            type: 'function',
            function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' },
            extra_content: { google: { thought_signature: 'sig_foreign_hydrogen_must_not_leak' } },
          }],
        };
        const persistedB2ToolPlaceholder = { role: 'tool', tool_call_id: 'call_live_001', content: '原始结果保留上下文摘要' };
        const persistedB2BatchSummary = {
          role: 'user',
          content: '<<<[VCP_TOOL_BATCH_START:2026-11-30T02:30:00+08:00]>>>\nTestPlugin 返回 MAX_LOOP=10\n<<<[VCP_TOOL_BATCH_END:2026-11-30T02:30:00+08:00]>>>',
        };
        const persistedB2Final = {
          role: 'assistant',
          content: 'Hydrogen 已确认 MAX_LOOP=10！<!--sh:foreign_hydrogen_sh_tag-->',
        };

        mockUp.setMode('ok');
        await (await fetch(`${xmGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            tools: xmTools,
            messages: [
              xmSys,
              xmU1,
              persistedA1,
              xmU2,
              persistedB2Tc,
              persistedB2ToolPlaceholder,
              persistedB2BatchSummary,
              persistedB2Final,
              xmU3,
            ],
          }),
        })).text();

        const xmSentA3 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(xmSentA3.model, 'gemini-4-carbon');
        // Prefix of tape_A MUST remain untouched: [xmSys, xmU1, raw_A1_with_reasoning_and_sh, synced_xmU3] = 4 messages!
        assert.equal(xmSentA3.messages.length, 4, 'A -> B -> A MUST preserve exact 3-message Model A prefix + 1 synced user turn!');
        assert.equal(
          xmSentA3.messages[2].content,
          '汇报完毕！\n\n[[Flowlock::Stop]]<!--sh:wahmfyugxlvylexivveuxiuqahvz-->\n',
          'Model A prefix assistant message MUST remain byte-for-byte intact for Stravia parentPk & KV cache!'
        );
        const syncedU3Text = xmSentA3.messages[3].content;
        assert.ok(syncedU3Text.includes('<cross_model_turn_sync>'), 'A -> B -> A must inject <cross_model_turn_sync>!');
        assert.ok(syncedU3Text.includes('切到 hydrogen 帮我调工具查一下配置'), 'Must sync U2 user prompt');
        assert.ok(syncedU3Text.includes('[ToolCall vcptools({"tool_name":"TestPlugin"})]'), 'Must sync B2 tool call arguments');
        assert.ok(syncedU3Text.includes('TestPlugin 返回 MAX_LOOP=10'), 'Must sync B2 tool batch summary');
        assert.ok(syncedU3Text.includes('Hydrogen 已确认 MAX_LOOP=10！'), 'Must sync B2 final assistant reply');
        assert.equal(syncedU3Text.includes('sig_foreign_hydrogen_must_not_leak'), false, 'Foreign thought_signature MUST NEVER leak into Model A!');
        assert.equal(syncedU3Text.includes('foreign_hydrogen_sh_tag'), false, 'Foreign <!--sh:...--> tag MUST NEVER leak into Model A!');
        assert.equal(syncedU3Text.includes('原始结果保留上下文摘要'), false, 'Redundant placeholder must be deduplicated when batch summary exists!');
        assert.equal(xmGuardSrv.guard.stats.crossModelSyncs, 1, 'Must record 1 crossModelSync!');
        assert.equal(xmGuardSrv.guard.stats.rewindsDetected, 0, 'A -> B -> A must trigger 0 false rewinds!');

        // Step 8.4: Ping-Pong A -> B -> A -> B (switch back to hydrogen on Turn 4)!
        const persistedA3 = { role: 'assistant', content: 'Carbon 已收到 MAX_LOOP=10 并完成架构合入！<!--sh:carbon_a3_sh-->' };
        const xmU4 = { role: 'user', content: '第4轮：再切回 hydrogen 做最终复核' };
        await (await fetch(`${xmGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-hydrogen',
            stream: true,
            tools: xmTools,
            messages: [
              xmSys,
              xmU1,
              persistedA1,
              xmU2,
              persistedB2Tc,
              persistedB2ToolPlaceholder,
              persistedB2BatchSummary,
              persistedB2Final,
              xmU3,
              persistedA3,
              xmU4,
            ],
          }),
        })).text();
        const xmSentB4 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        // Model B tape had [xmSys, handoff_U2, B2_tc, B2_tool, B2_final] (5 msgs) + synced_U4 = 6 msgs!
        assert.equal(xmSentB4.messages.length, 6, 'A -> B -> A -> B must preserve Model B 5-msg prefix + 1 synced U4!');
        assert.ok(xmSentB4.messages[5].content.includes('<cross_model_turn_sync>'), 'Model B must receive <cross_model_turn_sync> for Turn 3!');
        assert.ok(xmSentB4.messages[5].content.includes('Carbon 已收到 MAX_LOOP=10 并完成架构合入！'), 'Model B must see Model A Turn 3 reply!');
        assert.equal(xmSentB4.messages[5].content.includes('carbon_a3_sh'), false, 'Carbon <!--sh:...--> must be stripped when syncing to Hydrogen!');
        assert.equal(xmGuardSrv.guard.stats.crossModelSyncs, 2, 'Must record 2 crossModelSyncs across ping-pong!');

        // Step 8.5: User edits/rewinds U3 -> U3_edited on Model A after A -> B -> A!
        const xmU3Edited = { role: 'user', content: '第3轮（重发编辑）：切回 carbon，换个角度总结 MAX_LOOP=10' };
        await (await fetch(`${xmGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            tools: xmTools,
            messages: [
              xmSys,
              xmU1,
              persistedA1,
              xmU2,
              persistedB2Tc,
              persistedB2ToolPlaceholder,
              persistedB2BatchSummary,
              persistedB2Final,
              xmU3Edited,
            ],
          }),
        })).text();
        const xmSentA3Rewind = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(xmGuardSrv.guard.stats.rewindsDetected, 1, 'Editing U3 after A -> B -> A must cleanly detect 1 rewind!');
        assert.equal(xmSentA3Rewind.messages.length, 4, 'Rewound U3 must roll back to exact [xmSys, xmU1, raw_A1] prefix and re-sync B2!');
        assert.ok(xmSentA3Rewind.messages[3].content.includes('Hydrogen 已确认 MAX_LOOP=10！'), 'Rewound U3 must still retain synced Model B turn!');
        assert.ok(xmSentA3Rewind.messages[3].content.includes('换个角度总结 MAX_LOOP=10'), 'Rewound U3 must contain edited prompt!');

        // Step 8.6: Interrupted tool loop (waiting_client at MaxVCPLoopStream) followed by human U_next must NOT duplicate U_prev!
        const wcSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_waiting_client_v124\\history.json' };
        const wcU1 = { role: 'user', content: '触发工具但模拟达到上限停在waiting_client' };
        mockUp.setMode('200_sse_tool_call');
        await (await fetch(`${xmGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, tools: xmTools, messages: [wcSys, wcU1] }),
        })).text();

        mockUp.setMode('ok');
        const wcU2 = { role: 'user', content: '下一轮人类直接发话继续' };
        await (await fetch(`${xmGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            tools: xmTools,
            messages: [
              wcSys,
              wcU1,
              { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{}' } }] },
              wcU2,
            ],
          }),
        })).text();
        const wcSent2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        // Expected: [wcSys, wcU1, asst_tc, synthetic_tool_closure, wcU2] = 5 messages (NO duplicate wcU1!)
        assert.equal(wcSent2.messages.length, 5, 'Human follow-up after waiting_client MUST NOT duplicate wcU1!');
        assert.equal(wcSent2.messages[3].role, 'tool', 'Dangling pending tool_call must be closed with synthetic tool receipt!');
        assert.equal(wcSent2.messages[4].content, '下一轮人类直接发话继续');
      } finally {
        xmGuardSrv.server.close();
      }

    console.log('HARDENING_V123_SUITE_ALL_PASSED');

      // 9. v1.2.5 Gemini Safety Filter & VChat Aborted Bubble Recovery (topic_1795978352574 exact repro):
      const errGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, maxTapes: 16 });
      try {
        const errSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_gemini_filter_v125\\history.json\n你是Nova。' };
        const errTools = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];
        const errU1 = { role: 'user', content: '第1轮正常对话建立磁带' };
        mockUp.setMode('ok');
        await (await fetch(`${errGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, tools: errTools, messages: [errSys, errU1] }),
        })).text();
        const persistedErrA1 = { role: 'assistant', content: '第1轮正常回复' };

        // Turn 2a: User sends U2 -> Model A emits tool_call (committed!)
        const errU2 = { role: 'user', content: '第2轮查配置并开启心流' };
        mockUp.setMode('200_sse_tool_call');
        await (await fetch(`${errGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            tools: errTools,
            messages: [errSys, errU1, persistedErrA1, errU2],
          }),
        })).text();
        assert.equal(errGuardSrv.guard.stats.turnsCommitted, 2);

        // Turn 2b: Tool result hits Gemini safety filter (even if HTTP 200 SSE + [DONE] with content_filter)!
        mockUp.setMode('200_sse_gemini_filter_block');
        await (await fetch(`${errGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            tools: errTools,
            messages: [
              errSys,
              errU1,
              persistedErrA1,
              errU2,
              { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{}' } }] },
              { role: 'tool', tool_call_id: 'call_live_001', content: 'SENSITIVE_LOOKING_OUTPUT' },
            ],
          }),
        })).text();
        assert.equal(errGuardSrv.guard.stats.turnsCommitted, 2, 'Gemini filter block MUST NOT commit to tape!');
        assert.equal(errGuardSrv.guard.stats.abortedOrFailedNotCommitted, 1, 'Must count Gemini filter block as aborted/not committed!');

        // Turn 3 (Same Model A!): VChat saved [A2_tc, tool_placeholder, batch_summary, aborted_filter_warning_bubble] in history.json!
        const vchatAbortedBubble = {
          role: 'assistant',
          content: "This request was blocked by Gemini's filters. They can occasionally trigger by mistake on safe coding, security, or biology-related queries. Please try rephrasing your prompt. You can [send feedback](https://aistudio.google.com/docs/troubleshooting#file-bug) or read more about [our policies here](https://policies.google.com/terms/generative-ai/use-policy).\n\n> [!WARNING]\n> **流式响应中断**: Vendor upstream stream error。已保存已接收的部分内容。",
        };
        const errU3 = { role: 'user', content: '第3轮换个安全方式继续执行吧' };
        mockUp.setMode('ok');
        await (await fetch(`${errGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            tools: errTools,
            messages: [
              errSys,
              errU1,
              persistedErrA1,
              errU2,
              { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{}' } }] },
              { role: 'tool', tool_call_id: 'call_live_001', content: '原始结果保留上下文摘要' },
              { role: 'user', content: '<<<[VCP_TOOL_BATCH_START:2026-11-30]>>>\nSENSITIVE_LOOKING_OUTPUT\n<<<[VCP_TOOL_BATCH_END:2026-11-30]>>>' },
              vchatAbortedBubble,
              errU3,
            ],
          }),
        })).text();

        const errSentA3 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(errGuardSrv.guard.stats.crossModelSyncs, 0, 'Aborted error bubble on same model MUST NOT trigger bogus crossModelSync!');
        assert.equal(errGuardSrv.guard.stats.errorBubblesFiltered >= 1, true, 'Must increment errorBubblesFiltered!');
        const serializedA3 = JSON.stringify(errSentA3.messages);
        assert.equal(serializedA3.includes("blocked by Gemini's filters"), false, 'Gemini filter text MUST NOT leak into Turn 3!');
        assert.equal(serializedA3.includes('流式响应中断'), false, 'Aborted stream warning MUST NOT leak into Turn 3!');
        assert.equal(serializedA3.includes('SENSITIVE_LOOKING_OUTPUT'), false, 'Uncommitted blocked tool output MUST NOT be re-sent on Turn 3!');

        // Turn 4 (Cross-Model Switch to hydrogen): <prior_context_handoff> MUST ALSO strip vchatAbortedBubble!
        const errU4 = { role: 'user', content: '第4轮切到 hydrogen 看看上下文干不干净' };
        await (await fetch(`${errGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-hydrogen',
            stream: true,
            tools: errTools,
            messages: [
              errSys,
              errU1,
              persistedErrA1,
              errU2,
              vchatAbortedBubble,
              errU3,
              { role: 'assistant', content: '第3轮安全完成！' },
              errU4,
            ],
          }),
        })).text();
        const errSentB4 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(errSentB4.messages[1].content.includes("blocked by Gemini's filters"), false, 'Handoff to Model B must strip Gemini filter block!');
        assert.equal(errSentB4.messages[1].content.includes('流式响应中断'), false, 'Handoff to Model B must strip aborted stream banner!');
      } finally {
        errGuardSrv.server.close();
      }

    console.log('HARDENING_V124_SUITE_ALL_PASSED');
    console.log('HARDENING_V125_SUITE_ALL_PASSED');

      // 10. v1.2.6 Context-Compaction Epoch, Post-Compaction OneRing Start, Sibling Eviction & Checkpoint Verbatim Guard:
      const cmpGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, maxTapes: 16 });
      try {
        const cmpSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_compaction_v126\\history.json\n你是Nova。' };
        const cmpU1 = { role: 'user', content: '压缩前第1轮：在 carbon 上讨论架构' };
        mockUp.setMode('ok');
        await (await fetch(`${cmpGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [cmpSys, cmpU1] }),
        })).text();
        const cmpA1 = { role: 'assistant', content: '压缩前第1轮 carbon 回复' };

        // Model B (hydrogen) also participates BEFORE compaction -> creates sibling tape in epoch=null
        const cmpU2 = { role: 'user', content: '压缩前第2轮：切到 hydrogen 补充审查' };
        await (await fetch(`${cmpGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-hydrogen', stream: true, messages: [cmpSys, cmpU1, cmpA1, cmpU2] }),
        })).text();
        assert.equal(cmpGuardSrv.guard.tapes.size, 2, 'Both carbon and hydrogen tapes should exist pre-compaction');

        // 10a & 10c: VChat triggers Context Compaction #1 (containing literal client-inject audit strings!)
        const ckpt1 = {
          role: 'user',
          content: '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n### 审计快照 1\n保留字面量：[本信息由VCPChat客户端注入]MUST_SURVIVE_VERBATIM_126[临时注入结束]\n【节点 Master 窗口深度感知数据】\nMUST_SURVIVE_WINDOW_126\n</context_checkpoint>',
        };
        const postU1 = { role: 'user', content: '压缩后第1轮：回到 carbon 继续推进' };
        await (await fetch(`${cmpGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [cmpSys, ckpt1, postU1] }),
        })).text();
        const postA1 = { role: 'assistant', content: '压缩后第1轮 carbon 回复' };

        assert.equal(cmpGuardSrv.guard.stats.compactionResets, 1, 'Compaction rollover MUST increment compactionResets!');
        assert.equal(cmpGuardSrv.guard.stats.rewindsDetected, 0, 'Compaction rollover MUST NOT increment rewindsDetected!');
        assert.equal(
          cmpGuardSrv.guard.stats.compactionSiblingTapesEvicted,
          1,
          'Committing post-compaction turn on carbon MUST evict stale pre-compaction hydrogen sibling tape!'
        );
        assert.equal(cmpGuardSrv.guard.tapes.size, 1, 'Only active epoch carbon tape should remain');

        // 10b: Post-compaction Turn 2 receives OneRing ";这是一个新对话的起点" tag (exact 23:29 live scenario!)
        const postU2WithOneRingStart = {
          role: 'user',
          content: '压缩后第2轮：带 OneRing 起点尾注的新问题\n[OneRing通知:Sam于2026-12-01 00:01:00发送于VCPChat；这是一个新对话的起点]',
        };
        await (await fetch(`${cmpGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            messages: [cmpSys, ckpt1, postU1, postA1, postU2WithOneRingStart],
          }),
        })).text();
        const postA2 = { role: 'assistant', content: '压缩后第2轮 carbon 回复' };

        const sentPost2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(cmpGuardSrv.guard.stats.rewindsDetected, 0, 'OneRing start tag after checkpoint MUST NOT trigger false rewind!');
        assert.equal(sentPost2.messages.length, 5, 'Must preserve [sys, ckpt1, postU1, postA1, postU2] intact on tape!');
        assert.equal(JSON.stringify(sentPost2.messages).includes('压缩后第1轮：回到 carbon 继续推进'), true);

        // 10c & 10d: Switch back to Model B (hydrogen) after compaction -> clean fresh handoff, zero false rewind, verbatim checkpoint!
        const postU3OnHydrogen = { role: 'user', content: '压缩后第3轮：切回 hydrogen 检查上下文' };
        await (await fetch(`${cmpGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-hydrogen',
            stream: true,
            messages: [cmpSys, ckpt1, postU1, postA1, postU2WithOneRingStart, postA2, postU3OnHydrogen],
          }),
        })).text();
        const sentHyd3 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(cmpGuardSrv.guard.stats.rewindsDetected, 0, 'Switching back to hydrogen after compaction MUST NOT trigger false rewind!');
        assert.equal(cmpGuardSrv.guard.stats.crossModelHandoffs >= 1, true, 'Must execute clean cross-model fresh handoff in new epoch!');
        assert.equal(sentHyd3.messages.length, 2, 'Bootstrap fresh handoff must send pure [sys, user]');
        assert.equal(
          sentHyd3.messages[1].content.includes('MUST_SURVIVE_VERBATIM_126'),
          true,
          'Verbatim client-inject audit strings inside <context_checkpoint> MUST NOT be stripped!'
        );
        assert.equal(
          sentHyd3.messages[1].content.includes('MUST_SURVIVE_WINDOW_126'),
          true,
          'Verbatim WindowSensor audit strings inside <context_checkpoint> MUST NOT be stripped!'
        );

        // Genuine user rewind AFTER compaction (user edits postU2) MUST still increment rewindsDetected!
        const postU2Edited = { role: 'user', content: '压缩后第2轮（用户真实撤回重发版）' };
        await (await fetch(`${cmpGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            messages: [cmpSys, ckpt1, postU1, postA1, postU2Edited],
          }),
        })).text();
        assert.equal(cmpGuardSrv.guard.stats.rewindsDetected, 1, 'Genuine user edit after compaction MUST still increment rewindsDetected!');

        // Second consecutive compaction (ckpt1 -> ckpt2) MUST increment compactionResets to 2 and evict hydrogen ckpt1 tape!
        const ckpt2 = {
          role: 'user',
          content: '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n### 审计快照 2\n二次压缩新纪元\n</context_checkpoint>',
        };
        await (await fetch(`${cmpGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            messages: [cmpSys, ckpt2, { role: 'user', content: '二次压缩后第1轮' }],
          }),
        })).text();
        assert.equal(cmpGuardSrv.guard.stats.compactionResets, 2, 'Second compaction epoch MUST increment compactionResets to 2!');
        assert.equal(cmpGuardSrv.guard.stats.rewindsDetected, 1, 'Second compaction epoch MUST NOT increment rewindsDetected!');
        assert.equal(cmpGuardSrv.guard.stats.compactionSiblingTapesEvicted, 2, 'Must evict hydrogen ckpt1 sibling tape too!');
      } finally {
        cmpGuardSrv.server.close();
      }

    console.log('HARDENING_V126_SUITE_ALL_PASSED');

      // 11. v1.2.7 Jittered Variable-Length SSE Keepalive, OaiStreamHandler Lookbehind Priming & Pre-[DONE] Giant Burst Drain:
      let kaMode = 'fast';
      const kaMockSrv = http.createServer(async (req, res) => {
        // Drain incoming request body
        for await (const _ of req) { /* consume */ }
        if (kaMode === 'fast') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'fast-1', object: 'chat.completion.chunk', choices: [{ index: 0, delta: { content: '秒回无心跳' }, finish_reason: null }] })}\n\n`);
          res.write(`data: ${JSON.stringify({ id: 'fast-1', object: 'chat.completion.chunk', choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] })}\n\n`);
          res.end('data: [DONE]\n\n');
          return;
        }
        if (kaMode === 'slow_giant_tool_call') {
          // Phase A: Pre-header silence (115ms > 52ms max jitter) -> triggers early 200 SSE + 2 priming frames!
          await new Promise((r) => setTimeout(r, 115));
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'slow-tc-1', object: 'chat.completion.chunk', choices: [{ index: 0, delta: { reasoning_content: '<!--sp:test_sig:p:0:s-->\n深度思考架构...' }, finish_reason: null }] })}\n\n`);
          // Phase B: Mid-stream silence while Gemini builds a 30KB atomic functionCall JSON (115ms > 52ms)!
          await new Promise((r) => setTimeout(r, 115));
          const bigScript = 'X'.repeat(30000);
          const tcChunk = {
            id: 'slow-tc-1',
            object: 'chat.completion.chunk',
            choices: [{
              index: 0,
              delta: {
                tool_calls: [{
                  index: 0,
                  id: 'call_giant_30kb',
                  type: 'function',
                  function: { name: 'vcptools', arguments: JSON.stringify({ tool_name: 'FileOperator', command: 'WriteFile', content: bigScript }) },
                  extra_content: { google: { thought_signature: 'sig_giant_30kb' } },
                }],
              },
              finish_reason: 'tool_calls',
            }],
          };
          // Burst giant chunk + [DONE] in the exact same write/end turn!
          res.end(`data: ${JSON.stringify(tcChunk)}\n\ndata: [DONE]\n\n`);
          return;
        }
        if (kaMode === 'slow_preheader_503') {
          await new Promise((r) => setTimeout(r, 85));
          res.writeHead(503, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ error: { message: 'Upstream overloaded after slow connect' } }));
          return;
        }
      });
      await new Promise((resolve) => kaMockSrv.listen(0, '127.0.0.1', resolve));
      const kaMockUrl = `http://127.0.0.1:${kaMockSrv.address().port}`;
      const kaGuardSrv = await startAgyChainGuardServer({
        upstreamUrl: kaMockUrl,
        keepAliveMinMs: 38,
        keepAliveMaxMs: 52,
        preDoneDrainMs: 25,
      });

      try {
        const kaSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_keepalive_v127\\history.json\n你是Nova。' };
        // 11a: Fast turn (<38ms) -> 0 keepalive pulses!
        kaMode = 'fast';
        const fastSse = await (await fetch(`${kaGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [kaSys, { role: 'user', content: '快速轮次' }] }),
        })).text();
        assert.equal(kaGuardSrv.guard.stats.keepAlivePulsesSent, 0, 'Fast turn MUST emit 0 keepalive pulses!');
        assert.equal(kaGuardSrv.guard.stats.keepAliveFramesSent, 0, 'Fast turn MUST emit 0 keepalive frames!');
        assert.equal(fastSse.includes('秒回无心跳'), true);

        // 11b: Slow pre-header + slow mid-stream 30KB functionCall burst + [DONE] drain
        kaMode = 'slow_giant_tool_call';
        const slowSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_keepalive_slow_v127\\history.json\n你是Nova。' };
        const slowSse = await (await fetch(`${kaGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [slowSys, { role: 'user', content: '生成30KB工具调用' }] }),
        })).text();

        assert.equal(kaGuardSrv.guard.stats.keepAlivePulsesSent >= 2, true, 'Slow pre-header + mid-stream turn MUST emit >=2 keepalive pulses!');
        assert.equal(kaGuardSrv.guard.stats.keepAliveFramesSent >= 3, true, 'Initial dual priming + mid-stream pulse MUST emit >=3 keepalive frames!');
        const dataLines = slowSse.split('\n').filter((l) => l.startsWith('data: ') && l.trim() !== 'data: [DONE]');
        const kaLines = dataLines.filter((l) => {
          const j = JSON.parse(l.slice(6));
          const d = j.choices?.[0]?.delta || {};
          return Object.keys(d).length === 0 && j.choices?.[0]?.finish_reason === null;
        });
        assert.equal(kaLines.length, kaGuardSrv.guard.stats.keepAliveFramesSent, 'All keepalive frames must arrive intact as valid empty-delta OpenAI chunks!');
        const distinctLengths = new Set(kaLines.map((l) => Buffer.byteLength(l, 'utf8')));
        assert.equal(distinctLengths.size >= 2, true, 'Keepalive frames MUST have variable byte lengths (anti-DPI padding)!');
        assert.equal(slowSse.includes('call_giant_30kb'), true, 'Giant 30KB tool_calls chunk MUST arrive intact before [DONE]!');
        assert.equal(slowSse.trim().endsWith('data: [DONE]'), true, 'Stream MUST terminate cleanly with data: [DONE]!');

        // Verify shadow tape was NOT polluted by keepalive chunks
        assert.equal(kaGuardSrv.guard.stats.turnsCommitted, 2, 'Both 11a and 11b turns must commit cleanly!');
        const slowTape = [...kaGuardSrv.guard.tapes.values()].find((t) => JSON.stringify(t.committedMessages).includes('call_giant_30kb'));
        assert.ok(slowTape, 'Slow giant tool_calls tape must exist');
        const committedAsst = slowTape.committedMessages[slowTape.committedMessages.length - 1];
        assert.equal(committedAsst.content, '', 'Keepalive frames MUST NOT pollute assistant content on shadow tape!');
        assert.equal(committedAsst.tool_calls[0].function.arguments.length > 30000, true, 'Full 30KB tool arguments must be preserved on shadow tape!');

        // 11c: Pre-header wait > keepalive followed by upstream HTTP 503 -> clean SSE error, zero ERR_HTTP_HEADERS_SENT crash, no dirty commit!
        kaMode = 'slow_preheader_503';
        const errSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_keepalive_503_v127\\history.json\n你是Nova。' };
        const errResp = await fetch(`${kaGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [errSys, { role: 'user', content: '慢连接后503' }] }),
        });
        assert.equal(errResp.status, 200, 'Early-committed SSE headers return 200 stream carrying error event');
        const errSse = await errResp.text();
        assert.equal(errSse.includes('"code":503'), true, 'Must forward 503 upstream error inside SSE payload cleanly!');
        assert.equal(kaGuardSrv.guard.stats.turnsCommitted, 2, 'Failed 503 after early headers MUST NOT commit to shadow tape!');
        assert.equal(kaGuardSrv.guard.stats.abortedOrFailedNotCommitted, 1, 'Must increment abortedOrFailedNotCommitted!');
      } finally {
        kaGuardSrv.server.close();
        kaMockSrv.close();
      }

    console.log('HARDENING_V127_SUITE_ALL_PASSED');
    console.log(JSON.stringify(guardSrv.guard.stats, null, 2));
  } finally {
    guardSrv.server.close();
    mockUp.server.close();
  }
}

main().catch((err) => {
  console.error('HARDENING_SUITE_FAILED:', err);
  process.exit(1);
});
