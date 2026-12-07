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
  prependTextToUserMessage,
  VcpTextToolStreamHealer,
  healVcpTextToolEscapes,
  assistantHasPendingTools,
  sanitizeMessagesForTargetModel,
  extractNovelTrayDelta,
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
        if (mode === '200_sse_gemini_filter_block') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-filt', choices: [{ index: 0, delta: { content: "This request was blocked by Gemini's filters. Please try rephrasing. https://policies.google.com/terms/generative-ai/use-policy." }, finish_reason: 'content_filter' }] })}\n\n`);
          res.write('data: [DONE]\n\n');
          res.end();
          return;
        }
        if (mode === '200_sse_slow_90ms_with_unclosed_escape') {
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          setTimeout(() => {
            res.write(`data: ${JSON.stringify({ id: 'chatcmpl-ka', model: 'gemini-4-carbon', choices: [{ index: 0, delta: { content: '<<<[TOOL_REQUEST]>>>\ntool_name:「始」PS「末」,\npowershell:「始ESCAPE」echo 1「末」\n<<<[END_TOOL_REQUEST]>>>[[Flowlock::Stop]]<!--sh:ka_sig-->' }, finish_reason: 'stop' }] })}\n\n`);
            res.write('data: [DONE]\n\n');
            res.end();
          }, 90);
          return;
        }
        if (mode === '200_sse_unclosed_escape_split') {
          // Simulate model in pure-text VCP mode opening 「始ESCAPE」 and forgetting 「末ESCAPE」
          // split across awkward SSE boundaries + separate empty finish_reason chunk + Stravia <!--sh:...-->!
          res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
          const rawPieces = [
            '先执行脚本并搜索：\n<<<[TOOL_RE',
            'QUEST]>>>\nmaid:「始」Nova「末」,\ntool_name:「始」PowerShellExecutor「末」,\ncommand:「始」ExecutePowerShell「末」,\npowershell:「始ESC',
            'APE」$a = 1\nWrite-Host "ok"「末',
            '」\n<<<[END_TOOL_REQ',
            'UEST]>>>\n<<<[TOOL_REQUEST]>>>\nmaid:「始」Nova「末」,\ntool_name:「始」LocalSearchController「末」,\ncommand:「始」search「末」,\nquery:「始」test「末」\n<<<[END_TOOL_REQUEST]>>>[[Flowlock::Stop]]',
            '<!--sh:raw_unclosed_sig_v132-->',
          ];
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-esc132', model: 'gemini-4-carbon', choices: [{ index: 0, delta: { reasoning_content: '<!--sp:esc:0-->plan<!--sp:esc:e-->' } }] })}\n\n`);
          for (const piece of rawPieces) {
            res.write(`data: ${JSON.stringify({ id: 'chatcmpl-esc132', model: 'gemini-4-carbon', choices: [{ index: 0, delta: { content: piece }, finish_reason: null }] })}\n\n`);
          }
          // Separate terminal chunk with empty delta (tests emitPendingHealerFlushChunk!)
          res.write(`data: ${JSON.stringify({ id: 'chatcmpl-esc132', model: 'gemini-4-carbon', choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] })}\n\n`);
          res.write('data: [DONE]\n\n');
          res.end();
          return;
        }
        if (mode === '200_json_unclosed_escape') {
          res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(
            JSON.stringify({
              id: 'chatcmpl-json-esc132',
              object: 'chat.completion',
              model: 'gemini-4-carbon',
              choices: [
                {
                  index: 0,
                  message: {
                    role: 'assistant',
                    reasoning_content: 'json_thought',
                    content:
                      '<<<[TOOL_REQUEST]>>>\ntool_name:「始」FileOperator「末」,\ncontent:「始ESCAPE」line1\nline2「末」,\narchery:「始」no_reply「末」\n<<<[END_TOOL_REQUEST]>>>[[Flowlock::Stop]]<!--sh:json_sig_v132-->',
                  },
                  finish_reason: 'stop',
                },
              ],
            })
          );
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
  const guardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, preDoneDrainMs: 0,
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
    const flGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, preDoneDrainMs: 0, maxTapes: 8 });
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
    const raceGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, preDoneDrainMs: 0, maxTapes: 8 });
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

      // 8. v1.3.0 Triple-Client (VCP + Official DSH + MingYue DSH) & A->B->A Model Switch Hardening:
      // 8a. A -> B -> A Model Switch with Native FC tool_calls + <!--sh:--> signatures:
      //     - Model A (gemini-4-argon) executes tool loop with sig_live_001 & <!--sh:argon_sig-->
      //     - Switch to Model B (gemini-4-hydrogen): unsigned/foreign tool_calls & <!--sh:--> safely textified/stripped (NO 400!)
      //     - Switch back to Model A (gemini-4-argon): Model A's original signed prefix stays 100% intact AND Model B's intermediate turn is bridged!
      const swGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, preDoneDrainMs: 0, maxTapes: 16 });
      try {
        const swSys = { role: 'system', content: '当前聊天记录文件路径: C:\\app\\vcp\\topics\\t_v130_aba_switch\\history.json\n你是Nova。' };
        const swTools = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];
        const swU1 = { role: 'user', content: '先用 argon 查一下状态' };

        mockUp.setMode('200_sse_tool_call');
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ model: 'gemini-4-argon', temperature: 0.9, stream: true, tools: swTools, messages: [swSys, swU1] }),
        })).text();

        mockUp.setMode('200_sse_flowlock_split_sh');
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-argon',
            stream: true,
            tools: swTools,
            messages: [
              swSys,
              swU1,
              { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' } }] },
              { role: 'tool', tool_call_id: 'call_live_001', content: '{"status":"argon_ok"}' },
            ],
          }),
        })).text();

        // Turn 2: Switch to Model B (gemini-4-hydrogen) with client-persisted unsigned tool history + <!--sh:...-->
        mockUp.setMode('200_sse_flowlock_split_sh');
        const swU2 = { role: 'user', content: '现在切换到 hydrogen 分析刚才的结果' };
        const rB = await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-hydrogen',
            stream: true,
            tools: swTools,
            messages: [
              swSys,
              swU1,
              { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' } }] },
              { role: 'tool', tool_call_id: 'call_live_001', content: '{"status":"argon_ok"}' },
              { role: 'assistant', content: '汇报完毕！\n\n[[Flowlock::Stop]]\n<!--sh:wahmfyugxlvylexivveuxiuqahvz-->\n', reasoning_content: 'argon_private_thought' },
              swU2,
            ],
          }),
        });
        assert.equal(rB.status, 200);
        await rB.text();
        const sentToB = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(sentToB.model, 'gemini-4-hydrogen');
        // v1.3.1: Model B starts as pure [system, single_user] (fresh=true), ZERO unsigned assistant turns!
        assert.equal(sentToB.messages.length, 2, 'Model switch A->B must bootstrap fresh [system, single_user]!');
        assert.equal(sentToB.messages.some((m) => m.role === 'assistant'), false, 'Model B must receive ZERO unsigned foreign assistant turns!');
        assert.equal(sentToB.messages.some((m) => Array.isArray(m.tool_calls) && m.tool_calls.length > 0), false, 'Foreign unsigned tool_calls must never be sent to Model B!');
        assert.equal(JSON.stringify(sentToB.messages).includes('<!--sh:'), false, 'Foreign <!--sh:--> signature comments must be stripped on model switch!');
        assert.equal(JSON.stringify(sentToB.messages).includes('argon_private_thought'), false, 'Foreign reasoning_content must be stripped on model switch!');
        assert.equal(sentToB.messages[1].content.includes('<prior_context_handoff>'), true, 'Model A context must be folded into <prior_context_handoff>!');
        assert.equal(sentToB.messages[1].content.includes('TestPlugin'), true, 'Tool call semantics must remain preserved inside handoff!');
        assert.equal(sentToB.messages[1].content.endsWith('现在切换到 hydrogen 分析刚才的结果'), true);

        // Turn 3: Switch BACK to Model A (gemini-4-argon) -> A -> B -> A!
        mockUp.setMode('ok');
        const swU3 = { role: 'user', content: '再切回 argon 做最终汇总' };
        const rBackToA = await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-argon',
            temperature: 0.2,
            stream: true,
            tools: swTools,
            messages: [
              swSys,
              swU1,
              { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' } }] },
              { role: 'tool', tool_call_id: 'call_live_001', content: '{"status":"argon_ok"}' },
              { role: 'assistant', content: '汇报完毕！\n\n[[Flowlock::Stop]]' },
              swU2,
              { role: 'assistant', content: 'Hydrogen 分析结论完毕！\n\n[[Flowlock::Stop]]\n<!--sh:wahmfyugxlvylexivveuxiuqahvz-->\n', reasoning_content: 'hydrogen_private_thought' },
              swU3,
            ],
          }),
        });
        assert.equal(rBackToA.status, 200);
        await rBackToA.text();
        const sentBackToA = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(sentBackToA.model, 'gemini-4-argon');
        assert.equal(sentBackToA.temperature, 0.9, 'Per-track frozenControls must lock temperature to Turn 1 (0.9) so Stravia controls_fingerprint never drifts!');
        // Exact length 6: [swSys, swU1, argon_fc, tool_res, argon_ans, swU3_with_handoff] -> ZERO unsigned assistant turns!
        assert.equal(sentBackToA.messages.length, 6, 'A->B->A must append ONLY a single folded user turn onto Model A exact committed prefix!');
        assert.equal(sentBackToA.messages[2].tool_calls?.[0]?.extra_content?.google?.thought_signature, 'sig_5x_verified', 'Returning to Model A must preserve Model A original signed tool_call prefix!');
        assert.equal(sentBackToA.messages[4].content.includes('<!--sh:wahmfyugxlvylexivveuxiuqahvz-->'), true, 'Model A own committed <!--sh:--> must stay intact!');
        assert.equal(sentBackToA.messages[5].role, 'user');
        assert.equal(sentBackToA.messages[5].content.includes('<prior_context_handoff>'), true, 'Intermediate Model B turns must be folded into user <prior_context_handoff>!');
        assert.equal(sentBackToA.messages[5].content.includes('现在切换到 hydrogen 分析刚才的结果'), true);
        assert.equal(sentBackToA.messages[5].content.includes('Hydrogen 分析结论完毕！'), true);
        assert.equal(sentBackToA.messages[5].content.includes('<!--sh:'), false, 'Folded Model B reply must have foreign <!--sh:--> stripped!');
        assert.equal(sentBackToA.messages[5].content.includes('hydrogen_private_thought'), false);
        assert.equal(sentBackToA.messages[5].content.endsWith('再切回 argon 做最终汇总'), true);
        assert.equal(swGuardSrv.guard.stats.modelSwitchesHandled, 2, 'Must count 2 model switches (A->B and B->A)!');

        // Turn 4 (A -> B -> A -> A): Follow-up on Model A must have 0 false rewinds and not duplicate handoff!
        const rewindsBeforeSwA4 = swGuardSrv.guard.stats.rewindsDetected;
        const swU4 = { role: 'user', content: '继续在 argon 上追问第四轮' };
        const rSwA4 = await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-argon',
            stream: true,
            tools: swTools,
            messages: [
              swSys,
              swU1,
              { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' } }] },
              { role: 'tool', tool_call_id: 'call_live_001', content: '{"status":"argon_ok"}' },
              { role: 'assistant', content: '汇报完毕！\n\n[[Flowlock::Stop]]' },
              swU2,
              { role: 'assistant', content: 'Hydrogen 分析结论完毕！' },
              swU3,
              { role: 'assistant', content: 'argon 第三轮汇总完成' },
              swU4,
            ],
          }),
        });
        assert.equal(rSwA4.status, 200);
        await rSwA4.text();
        assert.equal(swGuardSrv.guard.stats.rewindsDetected, rewindsBeforeSwA4, 'Follow-up Turn A4 after A->B->A must have 0 false rewinds!');
        const sentSwA4 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(sentSwA4.messages.length, 8, 'Turn A4 must cleanly append [A3_reply, swU4] onto A3 tape!');
        assert.equal(sentSwA4.messages[7].content, '继续在 argon 上追问第四轮');

        // Rewind swU3 -> swU3_edited after A->B->A: must preserve Turn 1 signed prefix AND re-fold swU2 + Hydrogen reply!
        const swU3Edited = { role: 'user', content: '修改第三轮：请换个角度汇总' };
        const rSwA3Edit = await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            model: 'gemini-4-argon',
            stream: true,
            tools: swTools,
            messages: [
              swSys,
              swU1,
              { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' } }] },
              { role: 'tool', tool_call_id: 'call_live_001', content: '{"status":"argon_ok"}' },
              { role: 'assistant', content: '汇报完毕！\n\n[[Flowlock::Stop]]' },
              swU2,
              { role: 'assistant', content: 'Hydrogen 分析结论完毕！' },
              swU3Edited,
            ],
          }),
        });
        assert.equal(rSwA3Edit.status, 200);
        await rSwA3Edit.text();
        assert.equal(swGuardSrv.guard.stats.rewindsDetected, rewindsBeforeSwA4 + 1, 'Editing swU3 must trigger clean rewind!');
        const sentSwA3Edit = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(sentSwA3Edit.messages.length, 6, 'Rewound swU3 must slice back to Turn 1 end and re-append single folded user message!');
        assert.equal(sentSwA3Edit.messages[4].content.includes('<!--sh:wahmfyugxlvylexivveuxiuqahvz-->'), true);
        assert.equal(sentSwA3Edit.messages[5].content.includes('Hydrogen 分析结论完毕！'), true, 'Editing swU3 must still re-fold intermediate Model B context!');
        assert.equal(sentSwA3Edit.messages[5].content.endsWith('修改第三轮：请换个角度汇总'), true);

        // 8b. Official DSH: Time-context derived messages + Auxiliary compaction engine bypass + <compacted-summary> re-anchor!
        const dshSys = { role: 'system', content: 'You are DeepSeek Harness coding agent.' };
        const dshHdr = { 'Content-Type': 'application/json', 'x-session-affinity': 'dsh_sess_official_001' };
        const dshTime1 = { role: 'user', content: 'Time sampled while preparing turn 1, step 1: 2026-11-30T03:00:00+08:00[Asia/Shanghai]\nBrowser time zone for this request: Asia/Shanghai.\nElapsed since the preceding model-visible message: unavailable.' };
        const dshU1 = { role: 'user', content: '帮我检查项目入口文件' };

        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: dshHdr,
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [dshSys, dshTime1, dshU1] }),
        })).text();
        const tapeCountAfterDshT1 = swGuardSrv.guard.stats.turnsCommitted;

        // Auxiliary compaction call ("You are now acting as a compaction engine...") -> borrows prefix, NEVER pollutes main tape!
        const dshCompDirective = {
          role: 'user',
          content: 'You are now acting as a compaction engine for this AI coding assistant. Condense the conversation ABOVE into a structured checkpoint that lets another model resume the work with no loss of essential context.',
        };
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: dshHdr,
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            messages: [dshSys, dshTime1, dshU1, { role: 'assistant', content: 'reply_1' }, dshCompDirective],
          }),
        })).text();
        assert.equal(swGuardSrv.guard.stats.auxiliaryCompactionsBypassed, 1, 'DSH auxiliary compaction call must bypass main tape commit!');
        assert.equal(swGuardSrv.guard.stats.turnsCommitted, tapeCountAfterDshT1, 'Auxiliary compaction must NOT increment turnsCommitted on main tape!');

        // Next turn after official DSH replaces history with <compacted-summary>
        const dshSummaryMsg = { role: 'user', content: '<compacted-summary>\n## Primary Request and Intent\n- 检查项目入口文件\n</compacted-summary>' };
        const dshTime2 = { role: 'user', content: 'Time sampled while preparing turn 2, step 1: 2026-11-30T03:05:00+08:00[Asia/Shanghai]\nElapsed: 300s.' };
        const dshU2 = { role: 'user', content: '压缩完成后继续下一步' };
        const rewindsBeforeDshComp = swGuardSrv.guard.stats.rewindsDetected;
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: dshHdr,
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [dshSys, dshSummaryMsg, dshTime2, dshU2] }),
        })).text();
        assert.equal(swGuardSrv.guard.stats.compactionsHandled, 1, 'Official DSH <compacted-summary> must be handled as clean compaction re-anchor!');
        assert.equal(swGuardSrv.guard.stats.rewindsDetected, rewindsBeforeDshComp, 'Compaction re-anchor must NOT count as false rewind!');

        // 8c. MingYue DSH: surfaceOp replace retired nodes (此处的旧工程接力状态已失效 / 上下文计量提示已更新) + forge-context 结构化摘要 + dsh-rewind!
        const mySys = { role: 'system', content: 'You are MingYue DSH agent.' };
        const myHdr = { 'Content-Type': 'application/json', 'x-session-affinity': 'dsh_sess_mingyue_002' };
        const myTaskCtx1 = { role: 'user', content: '先处理本次用户要求；以下状态不自动恢复施工或授予续跑权限。\n工程 pl1vj 进行中' };
        const myNotice1 = { role: 'user', content: '当前上下文占用 72%，请注意整理。 不得将整理记为工程进展；保护内容保持原样。', source: { kind: 'forge-context-notice' } };
        const myU1 = { role: 'user', content: '开始重构模块 A', source: { kind: 'user' } };
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: myHdr,
          body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [mySys, myTaskCtx1, myNotice1, myU1] }),
        })).text();

        // Turn 2: MingYue mutates earlier surface nodes in-place into retired placeholders and appends updated task context!
        const myTaskRetired = { role: 'user', content: '此处的旧工程接力状态已失效。', source: { kind: 'forge-task-context-retired' } };
        const myNoticeRetired = { role: 'user', content: '上下文计量提示已更新。', source: { kind: 'forge-context-retired' } };
        const myTaskCtx2 = { role: 'user', content: '先处理本次用户要求；以下状态不自动恢复施工或授予续跑权限。\n工程 pl1vj Todo #2 完成' };
        const myU2 = { role: 'user', content: '继续重构模块 B', source: { kind: 'user' } };
        const rewindsBeforeMyT2 = swGuardSrv.guard.stats.rewindsDetected;
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: myHdr,
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            messages: [mySys, myTaskRetired, myNoticeRetired, myU1, { role: 'assistant', content: '模块 A 已重构' }, myTaskCtx2, myU2],
          }),
        })).text();
        assert.equal(swGuardSrv.guard.stats.rewindsDetected, rewindsBeforeMyT2, 'MingYue in-place retired node replacements MUST NOT trigger false rewind!');
        const sentMyT2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        // Prefix on tape keeps original myTaskCtx1 intact (prefix cache preserved!) and appends novel myTaskCtx2 + myU2 at tail!
        assert.equal(sentMyT2.messages[1].content.includes('工程 pl1vj 进行中'), true, 'Tape prefix must stay byte-identical despite MingYue surfaceOp:replace!');
        assert.equal(JSON.stringify(sentMyT2.messages).includes('工程 pl1vj Todo #2 完成'), true, 'Updated MingYue task context must be appended cleanly at tail!');

        // Turn 3: MingYue dsh-rewind cuts Turn 2 -> real rewind detected accurately!
        const myRewindPlaceholder = { role: 'user', content: [], source: { kind: 'dsh-rewind' } };
        const myU2Retry = { role: 'user', content: '换一种方案重写模块 B', source: { kind: 'user' } };
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: myHdr,
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            messages: [mySys, myTaskRetired, myNoticeRetired, myU1, { role: 'assistant', content: '模块 A 已重构' }, myRewindPlaceholder, myU2Retry],
          }),
        })).text();
        assert.equal(swGuardSrv.guard.stats.rewindsDetected, rewindsBeforeMyT2 + 1, 'Genuine MingYue dsh-rewind must cleanly rewind tape to Turn 1 checkpoint!');
        const sentMyRewind = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(JSON.stringify(sentMyRewind.messages).includes('继续重构模块 B'), false, 'Rewound Turn 2 user prompt must be sliced off tape!');
        assert.equal(sentMyRewind.messages[sentMyRewind.messages.length - 1].content, '换一种方案重写模块 B');

        // 17. Mid-topic passthrough_warn initial tape build must attach trayBlock to the LATEST user turn (not Turn 1!)
        const midTrayGuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, preDoneDrainMs: 0,
          midTopicPolicy: 'passthrough_warn',
          maxTapes: 16,
        });
        try {
          const midHdr = { 'Content-Type': 'application/json', Authorization: 'Bearer sk-mid-tray-test' };
          const midSys = { role: 'system', content: '当前聊天记录文件路径: G:\\VCP-2\\topics\\mid_tray_anchor\\history.json\n你是测试助手 Nova' };
          const midTrayTurn2 = {
            role: 'user',
            content: '[系统提示:]\n<!-- VCP_RAG_BLOCK_START -->\n[检索到 2 条相关记忆]\nDevin 429 排查记录\n<!-- VCP_RAG_BLOCK_END -->',
          };
          mockUp.setMode('ok');
          const rMidT2 = await fetch(`${midTrayGuardSrv.url}/v1/chat/completions`, {
            method: 'POST',
            headers: midHdr,
            body: JSON.stringify({
              model: 'gemini-4-neon-high',
              stream: true,
              messages: [
                midSys,
                { role: 'user', content: 'nova在嘛' },
                { role: 'assistant', content: '在呢主人！' },
                midTrayTurn2,
                { role: 'user', content: '帮我查 Devin 429 报错原因' },
              ],
            }),
          });
          assert.equal(rMidT2.status, 200);
          await rMidT2.text();
          const sentMidT2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentMidT2.messages[1].content, 'nova在嘛', 'Turn 1 must stay clean and NOT receive Turn 2 trayBlock!');
          assert.equal(sentMidT2.messages[1].content.includes('[动态环境增量同步]'), false);
          assert.equal(sentMidT2.messages[3].content.includes('[动态环境增量同步]'), true, 'Turn 2 (latest user) must receive Turn 2 trayBlock!');
          assert.equal(sentMidT2.messages[3].content.includes('Devin 429 排查记录'), true);
          assert.equal(sentMidT2.messages[3].content.endsWith('帮我查 Devin 429 报错原因'), true);

          // Follow-up Turn 3 on same tape must NOT trigger false rewind and must attach Turn 3 delta to Turn 3!
          const rewindsBeforeMidT3 = midTrayGuardSrv.guard.stats.rewindsDetected;
          const midTrayTurn3 = {
            role: 'user',
            content: '[系统提示:]\n<!-- VCP_RAG_BLOCK_START -->\n[检索到 1 条相关记忆]\nTurn 3 新记忆\n<!-- VCP_RAG_BLOCK_END -->',
          };
          const rMidT3 = await fetch(`${midTrayGuardSrv.url}/v1/chat/completions`, {
            method: 'POST',
            headers: midHdr,
            body: JSON.stringify({
              model: 'gemini-4-neon-high',
              stream: true,
              messages: [
                midSys,
                { role: 'user', content: 'nova在嘛' },
                { role: 'assistant', content: '在呢主人！' },
                { role: 'user', content: '帮我查 Devin 429 报错原因' },
                { role: 'assistant', content: '查到了，是单模型限流' },
                midTrayTurn3,
                { role: 'user', content: '那记忆召回正常吗？' },
              ],
            }),
          });
          assert.equal(rMidT3.status, 200);
          await rMidT3.text();
          assert.equal(midTrayGuardSrv.guard.stats.rewindsDetected, rewindsBeforeMidT3, 'Follow-up after mid-topic tray anchoring MUST NOT trigger false rewind!');
          const sentMidT3 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentMidT3.messages[1].content, 'nova在嘛');
          assert.equal(sentMidT3.messages[sentMidT3.messages.length - 1].content.includes('Turn 3 新记忆'), true);
          assert.equal(sentMidT3.messages[sentMidT3.messages.length - 1].content.endsWith('那记忆召回正常吗？'), true);

          // 18. Mid-topic passthrough_warn with BOTH OneRing prior handoff AND latest trayBlock must split them cleanly
          const splitSys = { role: 'system', content: '当前聊天记录文件路径: G:\\VCP-2\\topics\\mid_onering_split\\history.json\n你是测试助手 Nova' };
          const rSplit = await fetch(`${midTrayGuardSrv.url}/v1/chat/completions`, {
            method: 'POST',
            headers: midHdr,
            body: JSON.stringify({
              model: 'gemini-4-neon-high',
              stream: true,
              messages: [
                splitSys,
                { role: 'user', content: '跨话题旧问题' },
                { role: 'assistant', content: '跨话题旧回答' },
                { role: 'user', content: '本话题首句\n[OneRing通知:上一条消息由其他话题注入；这是一个新对话的起点]' },
                { role: 'assistant', content: '本话题首答' },
                { role: 'user', content: '[系统提示:]\n<!-- VCP_RAG_BLOCK_START -->\n本轮最新记忆\n<!-- VCP_RAG_BLOCK_END -->' },
                { role: 'user', content: '本话题第二句' },
              ],
            }),
          });
          assert.equal(rSplit.status, 200);
          await rSplit.text();
          const sentSplit = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentSplit.messages[1].content.includes('<onering_prior_context>'), true, 'OneRing handoff must attach to first user turn in topic!');
          assert.equal(sentSplit.messages[1].content.includes('本轮最新记忆'), false, 'First user turn must NOT get latest trayBlock when multi-turn!');
          assert.equal(sentSplit.messages[3].content.includes('本轮最新记忆'), true, 'Latest user turn must get latest trayBlock!');
          assert.equal(sentSplit.messages[3].content.includes('<onering_prior_context>'), false);
        } finally {
          midTrayGuardSrv.server.close();
        }

        // 19. prependTextToUserMessage multimodal array newline separation
        const mmMsgTextFirst = {
          role: 'user',
          content: [
            { type: 'text', text: '主人正文内容' },
            { type: 'image_url', image_url: { url: 'data:image/png;base64,AAA' } },
          ],
        };
        prependTextToUserMessage(mmMsgTextFirst, '[动态环境增量同步]\n可选音乐列表：');
        assert.equal(mmMsgTextFirst.content.length, 2, 'Should merge prefix into leading text part cleanly');
        assert.equal(mmMsgTextFirst.content[0].text, '[动态环境增量同步]\n可选音乐列表：\n\n主人正文内容');
        assert.equal(mmMsgTextFirst.content[1].type, 'image_url');

        const mmMsgImgFirst = {
          role: 'user',
          content: [{ type: 'image_url', image_url: { url: 'data:image/png;base64,BBB' } }],
        };
        prependTextToUserMessage(mmMsgImgFirst, '[动态环境增量同步]\n可选音乐列表：');
        assert.equal(mmMsgImgFirst.content.length, 2);
        assert.equal(mmMsgImgFirst.content[0].text, '[动态环境增量同步]\n可选音乐列表：\n\n');
        assert.equal(mmMsgImgFirst.content[1].type, 'image_url');

        // ====================================================================
        // v1.3.2 Hardening Suite (Tests 20 ~ 24): Zero-VCP-Invasion Gateway Self-Healing
        // ====================================================================
        const feedSingleCharStream = (input) => {
          const h = new VcpTextToolStreamHealer();
          let out = '';
          let count = 0;
          for (const ch of input) {
            const r = h.feed(ch);
            out += r.text;
            count += r.healedCount;
          }
          const fl = h.flush();
          out += fl.text;
          count += fl.healedCount;
          return { out, count };
        };

        // 20. Strict Idempotency on ALL valid VCP outputs, fenced code blocks, inline backticks & <think>
        const validCases = [
          '普通聊天回复，包含 <div id="vcp-root">HTML</div> 与 a < b < c 比较符。',
          '<<<[TOOL_REQUEST]>>>\nmaid:「始」Nova「末」,\ntool_name:「始」Demo「末」\n<<<[END_TOOL_REQUEST]>>>',
          '<<<[TOOL_REQUEST]>>>\ntool_name:「始」PowerShellExecutor「末」,\npowershell:「始ESCAPE」Write-Host "「始」ok「末」"\n<<<[END_TOOL_REQUEST_ESCAPE]>>>「末ESCAPE」\n<<<[END_TOOL_REQUEST]>>>',
          '示例代码块（故意漏写末ESCAPE但绝不能改写展示代码）：\n```text\n<<<[TOOL_REQUEST]>>>\ncontent:「始ESCAPE」demo「末」\n<<<[END_TOOL_REQUEST]>>>\n```\n完毕！',
          '~~~markdown\n<<<[TOOL_REQUEST]>>>\ncontent:「始ESCAPE」tilde fence「末」\n<<<[END_TOOL_REQUEST]>>>\n~~~',
          '<think>\n<<<[TOOL_REQUEST]>>>\ncontent:「始ESCAPE」inside think「末」\n<<<[END_TOOL_REQUEST]>>>\n</think>\n正式回复正文。',
          '行内反引号讨论 `<<<[TOOL_REQUEST]>>> content:「始ESCAPE」x「末」 <<<[END_TOOL_REQUEST]>>>` 不触发修改。',
          // Truncated stream without END_TOOL_REQUEST MUST NOT forge block closure!
          '<<<[TOOL_REQUEST]>>>\ntool_name:「始」PowerShellExecutor「末」,\npowershell:「始ESCAPE」Remove-Item -Path half_written',
        ];
        for (const validSample of validCases) {
          const syncRes = healVcpTextToolEscapes(validSample);
          assert.equal(syncRes.healedCount, 0, 'Valid / protected sample must have healedCount === 0');
          assert.equal(syncRes.healedText, validSample, 'Valid / protected sample must stay 100% byte-identical!');
          const charStreamRes = feedSingleCharStream(validSample);
          assert.equal(charStreamRes.count, 0, '1-char stream on valid sample must have count === 0');
          assert.equal(charStreamRes.out, validSample, '1-char stream on valid sample must stay 100% byte-identical!');
        }

        // 21a. Unit healing of all 3 unclosed ESCAPE patterns (1-char split torture test!)
        // Pattern A: bare 「末」 right before <<<[END_TOOL_REQUEST]>>>
        const brokenA =
          '<<<[TOOL_REQUEST]>>>\ntool_name:「始」PS「末」,\npowershell:「始ESCAPE」echo "hi"「末」\n<<<[END_TOOL_REQUEST]>>>';
        const expectedA =
          '<<<[TOOL_REQUEST]>>>\ntool_name:「始」PS「末」,\npowershell:「始ESCAPE」echo "hi"「末ESCAPE」\n<<<[END_TOOL_REQUEST]>>>';
        assert.equal(feedSingleCharStream(brokenA).out, expectedA);
        assert.equal(feedSingleCharStream(brokenA).count, 1);

        // Pattern B: bare 「末」 followed by trailing plain modifier fields (archery / ink)
        const brokenB =
          '<<<[TOOL_REQUEST]>>>\ntool_name:「始」DailyNote「末」,\nContent:「始ESCAPE」long diary\nTag: A, B「末」,\narchery:「始」no_reply「末」\n<<<[END_TOOL_REQUEST]>>>';
        const expectedB =
          '<<<[TOOL_REQUEST]>>>\ntool_name:「始」DailyNote「末」,\nContent:「始ESCAPE」long diary\nTag: A, B「末ESCAPE」,\narchery:「始」no_reply「末」\n<<<[END_TOOL_REQUEST]>>>';
        assert.equal(feedSingleCharStream(brokenB).out, expectedB);

        // Pattern C: completely omitted closing marker before <<<[END_TOOL_REQUEST]>>> + long body > 512 chars
        const longScript = 'Write-Output "line"\n'.repeat(40);
        const brokenC = `<<<[TOOL_REQUEST]>>>\ntool_name:「始」PS「末」,\npowershell:「始ESCAPE」${longScript}<<<[END_TOOL_REQUEST]>>>`;
        const expectedC = `<<<[TOOL_REQUEST]>>>\ntool_name:「始」PS「末」,\npowershell:「始ESCAPE」${longScript}「末ESCAPE」\n<<<[END_TOOL_REQUEST]>>>`;
        assert.equal(feedSingleCharStream(brokenC).out, expectedC);

        // 21b. End-to-End Dual-View SSE & JSON Healing: VCP receives healed ESCAPE, Stravia tape preserves RAW signature!
        const escHdr = { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v132-esc' };
        const escSys = { role: 'system', content: '当前聊天记录文件路径: G:\\VCP-2\\topics\\v132_esc_heal\\history.json\n你是Nova' };
        mockUp.setMode('200_sse_unclosed_escape_split');
        const rEscSse = await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: escHdr,
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            messages: [escSys, { role: 'user', content: '执行脚本并搜索' }],
          }),
        });
        assert.equal(rEscSse.status, 200);
        const clientEscSseRaw = await rEscSse.text();
        const clientEscContent = extractClientContentFromSse(clientEscSseRaw);
        assert.equal(
          clientEscContent.includes('Write-Host "ok"「末ESCAPE」\n<<<[END_TOOL_REQUEST]>>>'),
          true,
          'Downstream VCP SSE stream must receive healed 「末ESCAPE」 before END_TOOL_REQUEST!'
        );
        assert.equal(
          clientEscContent.includes('tool_name:「始」LocalSearchController「末」'),
          true,
          'Subsequent concurrent tool block must survive intact!'
        );
        assert.equal(
          clientEscContent.includes('[[Flowlock::Stop]]\n<!--sh:raw_unclosed_sig_v132-->'),
          true,
          'Flowlock newline shield must compose cleanly after ESCAPE healer!'
        );
        assert.equal(swGuardSrv.guard.stats.vcpTextToolEscapesHealed >= 1, true);

        // Next step in tool loop: verify upstream tape kept RAW unmodified string (with bare 「末」 and tight <!--sh:...-->)!
        mockUp.setMode('ok');
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: escHdr,
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: true,
            messages: [
              escSys,
              { role: 'user', content: '执行脚本并搜索' },
              { role: 'assistant', content: clientEscContent },
              { role: 'user', content: '<!-- VCP_TOOL_PAYLOAD -->\nResults:\n[1] PowerShellExecutor\nok\n<!-- VCP_TOOL_PAYLOAD_END -->' },
            ],
          }),
        })).text();
        const sentAfterEscLoop = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        const committedAssistantOnTape = sentAfterEscLoop.messages[2].content;
        assert.equal(
          committedAssistantOnTape.includes('Write-Host "ok"「末」\n<<<[END_TOOL_REQUEST]>>>'),
          true,
          'Upstream shadow tape MUST preserve exact unmodified raw bare 「末」 for Stravia history_proof!'
        );
        assert.equal(
          committedAssistantOnTape.endsWith('[[Flowlock::Stop]]<!--sh:raw_unclosed_sig_v132-->'),
          true,
          'Upstream shadow tape MUST preserve exact unmodified <!--sh:...--> tail!'
        );

        // Non-streaming JSON dual-view healing check
        const escJsonSys = { role: 'system', content: '当前聊天记录文件路径: G:\\VCP-2\\topics\\v132_json_heal\\history.json\n你是Nova' };
        mockUp.setMode('200_json_unclosed_escape');
        const rEscJson = await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: escHdr,
          body: JSON.stringify({
            model: 'gemini-4-carbon',
            stream: false,
            messages: [escJsonSys, { role: 'user', content: '非流式测试' }],
          }),
        });
        const escJsonBody = await rEscJson.json();
        assert.equal(
          escJsonBody.choices[0].message.content.includes('line2「末ESCAPE」,\narchery:「始」no_reply「末」'),
          true,
          'Non-stream JSON response must also heal bare 「末」 before trailing archery field!'
        );

        // 22. assistantHasPendingTools immunity to code-block / <pre><code> examples (no duplicate user anchor replay!)
        assert.equal(
          assistantHasPendingTools({
            role: 'assistant',
            content:
              '你可以这样写：\n```text\n<<<[TOOL_REQUEST]>>>\ntool_name:「始」Demo「末」\n<<<[END_TOOL_REQUEST]>>>\n```\n或者 `<pre><code><<<[TOOL_REQUEST]>>>tool_name:「始」X「末」<<<[END_TOOL_REQUEST]>>></code></pre>`',
          }),
          false,
          'Code-fenced or <pre>/<code> example TOOL_REQUEST blocks MUST NOT be treated as pending tool executions!'
        );
        assert.equal(
          assistantHasPendingTools({
            role: 'assistant',
            content: '<<[TOOL_REQUEST]>>\ntool_name:「始」RealFuzzyTool「末」\n<<[END_TOOL_REQUEST]>>',
          }),
          true,
          'Genuine un-fenced fuzzy <<[TOOL_REQUEST]>> block must be recognized as pending!'
        );

        // 23. Mid-topic FC Toggle (Text Mode no tools -> Native FC tools -> Text Mode no tools) without Stravia 400/503!
        const fcToggleSys = { role: 'system', content: '当前聊天记录文件路径: G:\\VCP-2\\topics\\v132_fc_toggle\\history.json\n你是Nova' };
        const fcToggleTools = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];
        mockUp.setMode('ok');
        // Turn 1: Old pure-text mode (tools undefined)
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: escHdr,
          body: JSON.stringify({
            model: 'gemini-4-argon',
            stream: true,
            messages: [fcToggleSys, { role: 'user', content: '第一轮纯文本模式发言' }],
          }),
        })).text();
        const sentFcT1 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(sentFcT1.tools, undefined);

        // Turn 2: User enables Hosted Native FC mid-topic (tools: fcToggleTools on SAME model!)
        const switchesBeforeToggleOn = swGuardSrv.guard.stats.toolModeSwitchesHandled;
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: escHdr,
          body: JSON.stringify({
            model: 'gemini-4-argon',
            stream: true,
            tools: fcToggleTools,
            messages: [
              fcToggleSys,
              { role: 'user', content: '第一轮纯文本模式发言' },
              { role: 'assistant', content: 'reply_1' },
              { role: 'user', content: '第二轮我打开了原生FC开关！' },
            ],
          }),
        })).text();
        assert.equal(
          swGuardSrv.guard.stats.toolModeSwitchesHandled,
          switchesBeforeToggleOn + 1,
          'Enabling Native FC mid-topic must trigger clean toolModeSwitchesHandled re-root!'
        );
        const sentFcT2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(Array.isArray(sentFcT2.tools) && sentFcT2.tools.length === 1, true);
        assert.equal(sentFcT2.messages.length, 2, 'Re-rooted FC track must send fresh [system, single_user] to Stravia!');
        assert.equal(sentFcT2.messages[1].content.includes('<prior_context_handoff>'), true);
        assert.equal(sentFcT2.messages[1].content.includes('第一轮纯文本模式发言'), true);
        assert.equal(sentFcT2.messages[1].content.endsWith('第二轮我打开了原生FC开关！'), true);

        // Turn 3: Stay in Native FC mode -> must hit Prefix Cache append-only without re-rooting!
        await (await fetch(`${swGuardSrv.url}/v1/chat/completions`, {
          method: 'POST',
          headers: escHdr,
          body: JSON.stringify({
            model: 'gemini-4-argon',
            stream: true,
            tools: fcToggleTools,
            messages: [
              fcToggleSys,
              { role: 'user', content: '第一轮纯文本模式发言' },
              { role: 'assistant', content: 'reply_1' },
              { role: 'user', content: '第二轮我打开了原生FC开关！' },
              { role: 'assistant', content: 'reply_2' },
              { role: 'user', content: '第三轮继续保持FC模式' },
            ],
          }),
        })).text();
        assert.equal(swGuardSrv.guard.stats.toolModeSwitchesHandled, switchesBeforeToggleOn + 1);
        const sentFcT3 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
        assert.equal(sentFcT3.messages.length, 4, 'Subsequent turn with unchanged FC tools must append cleanly on same track!');

        // 24. signedToolCallsByCallSig fallback when client regenerates tool_call_id for identical call
        const sigMapByCall = new Map([
          [
            `vcptools:${computeAnchorFingerprint({ role: 'user', content: '' }).slice(0, 0)}`,
            null,
          ],
        ]);
        sigMapByCall.clear();
        const sampleArgs = '{"command":"ReadFile","tool_name":"FileOperator"}';
        // Verify sanitizeMessagesForTargetModel keeps native call when matched via signedToolCallsByCallSig
        const tempGuard = swGuardSrv.guard;
        const fakePlan = tempGuard.normalizeOutboundRequest(
          {
            model: 'gemini-4-carbon',
            messages: [{ role: 'system', content: 'sys_sig_fb' }, { role: 'user', content: 'u_sig_fb' }],
          },
          'Bearer sig-fb'
        );
        tempGuard.commitCompletedTurn(fakePlan, {
          role: 'assistant',
          content: '',
          tool_calls: [
            {
              id: 'orig_call_id_1',
              type: 'function',
              function: { name: 'vcptools', arguments: sampleArgs },
              extra_content: { google: { thought_signature: 'sig_recovered_by_callsig' } },
            },
          ],
        });
        const savedTrack = tempGuard.tapes.get(fakePlan.topicKey).modelTracks.get('gemini-4-carbon');
        const recoveredMsgs = sanitizeMessagesForTargetModel(
          [
            {
              role: 'assistant',
              content: '',
              tool_calls: [
                {
                  id: 'regenerated_call_id_999',
                  type: 'function',
                  function: { name: 'vcptools', arguments: sampleArgs },
                },
              ],
            },
            { role: 'tool', tool_call_id: 'regenerated_call_id_999', content: '{"ok":1}' },
          ],
          'gemini-4-carbon',
          {
            signedToolCallsById: savedTrack.signedToolCallsById,
            signedToolCallsByCallSig: savedTrack.signedToolCallsByCallSig,
          }
        );
        assert.equal(
          recoveredMsgs[0].tool_calls?.[0]?.extra_content?.google?.thought_signature,
          'sig_recovered_by_callsig',
          'signedToolCallsByCallSig must recover thought_signature even if tool_call.id changed!'
        );
      } finally {
        swGuardSrv.server.close();
      }

      // ========================================================================
      // v1.3.3 Hardening Suite (Tests 25 ~ 29):
      //   - CRLF-safe tray splitting + fenced code block integrity
      //   - Single-entry RiverMemo V5 diary dedup (including semantic vs time-range format)
      //   - TDB cold KB "未找到相关知识片段" echo blocking & score-jitter dedup
      //   - Weather timestamp & hidden-tools-count dedup
      //   - End-to-end HTTP multi-turn savings + stats counters
      //   - L1580 isCompactionReanchor hot-tail fresh-bootstrap guard (prevent unsigned 400)
      // ========================================================================
      {
        // 25. RiverMemo V5 8-diary single-newline (\n* [date]) single-entry dedup + semantic/time-range format unification
        const seen = new Set();
        const makeDiary = (n, fmt = 'semantic') => {
          const head =
            fmt === 'time'
              ? `* [2026-12-01] [1${n}:00] 这是第 ${n} 篇重要技术日记正文，包含详细排查结论。`
              : `* [2026-12-01] - Nova\n[1${n}:00] 这是第 ${n} 篇重要技术日记正文，包含详细排查结论。`;
          return `${head}\nTag: 标签${n}, VCPToolBox\n    [路径: file:///Nova的知识/2026-12-01-diary-${n}.txt]`;
        };
        const buildRagBlock = (diaries, multiTime = false) =>
          `Nova的日记本:<!-- VCP_RAG_BLOCK_START {"dbName":"Nova|Nova的知识","k":${diaries.length}} -->[检索引擎: RiverMemo V5；双曲原生]\\n\n` +
          (multiTime
            ? `[--- "Nova|Nova的知识" 多时间感知检索结果 ---]\n[统计: 共找到 ${diaries.length} 条不重复记忆]\n\n【语义相关记忆】\n${diaries.slice(0, -1).join('\n')}\n\n【时间范围记忆】\n${diaries[diaries.length - 1]}\n`
            : `[--- "Nova|Nova的知识" 语义组增强检索结果 ---]\n[未激活特定语义组]\n\n[检索到 ${diaries.length} 条相关记忆]\n${diaries.join('\n')}\n`) +
          `[--- 检索结束 ---]\n<!-- VCP_RAG_BLOCK_END -->。`;

        const t1Diaries = [1, 2, 3, 4, 5, 6, 7, 8].map((n) => makeDiary(n));
        const m1 = { diaryEntriesDeduped: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const d1 = extractNovelTrayDelta(buildRagBlock(t1Diaries), seen, m1);
        assert.equal(d1.includes('这是第 1 篇'), true);
        assert.equal(d1.includes('这是第 8 篇'), true);
        assert.equal(m1.diaryEntriesDeduped, 0);

        // Turn 2: 7 old diaries (reordered + #8 switched to multi-time format without "- Nova") + 1 brand-new diary #9!
        const t2Diaries = [
          makeDiary(9),
          makeDiary(7),
          makeDiary(6),
          makeDiary(5),
          makeDiary(4),
          makeDiary(3),
          makeDiary(2),
          makeDiary(8, 'time'),
        ];
        const m2 = { diaryEntriesDeduped: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const d2 = extractNovelTrayDelta(buildRagBlock(t2Diaries, true), seen, m2);
        assert.equal(d2.includes('这是第 9 篇'), true, 'Brand-new diary #9 must pass through!');
        for (const oldN of [2, 3, 4, 5, 6, 7, 8]) {
          assert.equal(d2.includes(`这是第 ${oldN} 篇`), false, `Old diary #${oldN} must NOT be recopied!`);
        }
        assert.equal(m2.diaryEntriesDeduped, 7, 'All 7 old diaries (including multi-time variant #8) must be deduped!');

        // Turn 3: All 8 diaries already seen -> 0 bytes returned!
        const m3 = { diaryEntriesDeduped: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const d3 = extractNovelTrayDelta(buildRagBlock(t2Diaries, true), seen, m3);
        assert.equal(d3, '', 'Fully seen RAG block must yield empty string (0 bytes)!');
        assert.equal(m3.diaryEntriesDeduped, 8);

        // 26. Windows CRLF (\r\n\r\n) FileToolBox + fenced code block preservation + weather timestamp & hidden-tools-count dedup
        const seenWin = new Set();
        const crlfToolbox = [
          '# VCP 文件管理与系统控制',
          '',
          '## 日常常驻',
          '',
          '```text',
          'LocalSearchController',
          '  search(query)',
          '',
          'FileOperator',
          '  ReadFile(filePath)',
          '```',
          '',
          '*(提示：当前上下文中还隐藏收纳了另外 4 个工具模块分组，您可以通过明确提问展开。)*',
        ].join('\r\n');
        const buildWinTray = (obsTime, temp, hiddenN, extraModule = '') =>
          `$$势陷[turn_${obsTime}]$$\n` +
          `——————实时环境、日程、论坛与动态工具箱——————\n` +
          `当前天气：【天气信息】宁波\n来源: 和风天气\n获取时间: 2026/12/1 ${obsTime}:00\n观测时间: 2026/12/1 ${obsTime}:00\n【当前天气】晴，温度 ${temp}℃\n` +
          `近期日程：无\n` +
          `动态文件与系统工具箱：\n` +
          crlfToolbox.replace('另外 4 个', `另外 ${hiddenN} 个`) +
          (extraModule ? `\r\n\r\n${extraModule}` : '') +
          `\n可选音乐列表：\n`;

        const w1 = extractNovelTrayDelta(buildWinTray('18:00', 20, 4), seenWin);
        assert.equal(w1.includes('# VCP 文件管理与系统控制'), true);
        assert.equal(w1.includes('LocalSearchController'), true);
        assert.equal((w1.match(/```/g) || []).length % 2, 0, 'Fenced code block with internal blank line must stay balanced!');
        assert.equal(w1.includes('可选音乐列表：'), false, 'Empty orphan label must be stripped!');

        // Turn 2: Weather clock ticked (same 20℃), hidden count changed 4->7, DeepWiki unfolded -> ONLY meta + DeepWiki pass!
        const w2 = extractNovelTrayDelta(
          buildWinTray('19:00', 20, 7, '## DeepWiki 仓库调查\r\n\r\n工具：`DeepWikiVCP`。'),
          seenWin
        );
        assert.equal(w2.includes('$$势陷[turn_19:00]$$'), true);
        assert.equal(w2.includes('## DeepWiki 仓库调查'), true, 'Newly unfolded toolbox module must pass through!');
        assert.equal(w2.includes('# VCP 文件管理与系统控制'), false, 'CRLF toolbox must NOT be recopied!');
        assert.equal(w2.includes('LocalSearchController'), false, 'CRLF fenced code block must NOT be recopied!');
        assert.equal(w2.includes('当前天气'), false, 'Unchanged weather with only timestamp tick must NOT be recopied!');
        assert.equal(w2.includes('隐藏收纳了另外 7 个'), false, 'Hidden tools count bounce must NOT spam!');

        // Turn 3: Actual temperature drops 20℃ -> 17℃ -> updated weather MUST pass through!
        const w3 = extractNovelTrayDelta(buildWinTray('21:00', 17, 6), seenWin);
        assert.equal(w3.includes('温度 17℃'), true, 'Real weather temperature change must pass through!');
        assert.equal(w3.includes('LocalSearchController'), false);

        // 27. TDB cold KB empty "未找到相关知识片段" (MusicDiary echo) + TDB hit score-fluctuation dedup
        const seenTdb = new Set();
        const tdbEmptyEcho =
          `可选音乐列表：\n[--- TDB 冷知识库检索 (MusicDiary) ---]\n` +
          `关于"[AI]: 这是上一轮长达三千字的回复内容\n甚至还带"引号"和换行..."，未找到相关知识片段。\n` +
          `[--- 知识库检索结束 ---]\n`;
        const mTdb1 = { diaryEntriesDeduped: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const tdbOut1 = extractNovelTrayDelta(tdbEmptyEcho, seenTdb, mTdb1);
        assert.equal(tdbOut1, '', 'TDB empty not-found echo must be completely dropped (0 bytes)!');
        assert.equal(mTdb1.notFoundEchoesFiltered, 1);

        const buildTdbHit = (score) =>
          `[--- TDB 冷知识库检索 ---]\n[知识库范围: VCP开发]\n[找到 1 条相关知识片段:]\n` +
          `--- (来源: VCP开发, 相关性: ${score}%)\n    [路径: docs/arch.md]\n这是核心架构文档片段。\n` +
          `[--- 知识库检索结束 ---]`;
        const tdbHit1 = extractNovelTrayDelta(buildTdbHit('78.2'), seenTdb);
        assert.equal(tdbHit1.includes('这是核心架构文档片段。'), true);
        const mTdb2 = { diaryEntriesDeduped: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const tdbHit2 = extractNovelTrayDelta(buildTdbHit('84.9'), seenTdb, mTdb2);
        assert.equal(tdbHit2, '', 'Identical TDB hit with fluctuating relevance score must NOT repeat!');
        assert.equal(mTdb2.diaryEntriesDeduped, 1);

        // 28. End-to-end HTTP proxy multi-turn tray dedup + stats verification + 29. L1580 compaction reanchor fresh-bootstrap guard
        const v133GuardSrv = await startAgyChainGuardServer({ upstreamUrl: mockUp.url, preDoneDrainMs: 0,
          midTopicPolicy: 'passthrough_warn',
        });
        try {
          const hdr133 = { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v133-tray-test' };
          const sys133 = { role: 'system', content: '当前聊天记录文件路径: G:\\VCP-2\\topics\\v133_tray\\history.json\n你是Nova' };
          const bigToolbox = crlfToolbox + '\r\n\r\n' + '## 补充说明\r\n\r\n' + '说明条目。'.repeat(120);
          const trayT1 = {
            role: 'user',
            content: `[系统提示:]\n${buildRagBlock(t1Diaries)}\n${tdbEmptyEcho}\n动态文件与系统工具箱：\n${bigToolbox}`,
          };
          const trayT2 = {
            role: 'user',
            content: `[系统提示:]\n${buildRagBlock(t2Diaries, true)}\n${tdbEmptyEcho}\n动态文件与系统工具箱：\n${bigToolbox}`,
          };

          mockUp.setMode('ok');
          const r133_1 = await fetch(`${v133GuardSrv.url}/v1/chat/completions`, {
            method: 'POST',
            headers: hdr133,
            body: JSON.stringify({
              model: 'devin-gemini-4-carbon',
              stream: true,
              messages: [sys133, trayT1, { role: 'user', content: '第一轮问题' }],
            }),
          });
          assert.equal(r133_1.status, 200);
          await r133_1.text();

          const r133_2 = await fetch(`${v133GuardSrv.url}/v1/chat/completions`, {
            method: 'POST',
            headers: hdr133,
            body: JSON.stringify({
              model: 'devin-gemini-4-carbon',
              stream: true,
              messages: [
                sys133,
                { role: 'user', content: '第一轮问题' },
                { role: 'assistant', content: '第一轮回答' },
                trayT2,
                { role: 'user', content: '第二轮问题' },
              ],
            }),
          });
          assert.equal(r133_2.status, 200);
          await r133_2.text();

          const sentT2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          const t2UserText = sentT2.messages[sentT2.messages.length - 1].content;
          assert.equal(t2UserText.includes('这是第 9 篇'), true);
          assert.equal(t2UserText.includes('这是第 2 篇'), false);
          assert.equal(t2UserText.includes('LocalSearchController'), false);
          assert.equal(t2UserText.includes('未找到相关知识片段'), false);
          assert.equal(v133GuardSrv.guard.stats.trayDiaryEntriesDeduped >= 7, true);
          assert.equal(v133GuardSrv.guard.stats.trayNotFoundEchoesFiltered >= 2, true);
          assert.equal(v133GuardSrv.guard.stats.trayCharsSaved > 1000, true);
          assert.equal(v133GuardSrv.guard.stats.rewindsDetected, 0);

          // 29. L1580 guard: compaction reanchor carrying unsigned trailing assistant/tool turns under passthrough_warn
          // MUST bootstrap fresh (<prior_context_handoff>, 2 messages [system, single_user]) so Stravia never 400s!
          const r133_comp = await fetch(`${v133GuardSrv.url}/v1/chat/completions`, {
            method: 'POST',
            headers: hdr133,
            body: JSON.stringify({
              model: 'devin-gemini-4-carbon',
              stream: true,
              messages: [
                sys133,
                {
                  role: 'user',
                  content: '[系统提示:] <context_checkpoint>\n[VCP-BCMP:bcmp-0123456789abcdef|L1|mode=general-llm|units=4|children=]\n压缩摘要内容\n</context_checkpoint>',
                },
                { role: 'user', content: '热尾段旧提问' },
                { role: 'assistant', content: '热尾段无签名旧回复' },
                { role: 'user', content: '压缩后的最新提问' },
              ],
            }),
          });
          assert.equal(r133_comp.status, 200);
          await r133_comp.text();
          const sentComp = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentComp.messages.length, 2, 'Compaction reanchor with trailing unsigned assistant history must fold to [system, single_user]!');
          assert.equal(sentComp.messages[1].content.includes('<prior_context_handoff>'), true);
          assert.equal(sentComp.messages[1].content.includes('压缩摘要内容'), true);
          assert.equal(sentComp.messages[1].content.includes('压缩后的最新提问'), true);
          assert.equal(v133GuardSrv.guard.stats.compactionsHandled >= 1, true);
          assert.equal(v133GuardSrv.guard.stats.midTopicBootstrapped, 0, 'Compaction reanchor must not be miscounted as midTopicBootstrapped!');

          // Verify /__guard/health reports version 1.3.3
          const healthRes = await fetch(`${v133GuardSrv.url}/__guard/health`).then((r) => r.json());
          assert.equal(healthRes.version, '1.3.12');
          assert.equal(healthRes.stats.trayDiaryEntriesDeduped >= 7, true);
        } finally {
          v133GuardSrv.server.close();
        }
      }

      
      // ========================================================================
      // v1.3.4 Unified Production Suite (Tests 30 ~ 35):
      //   - 30: No-colon RAG books (Nova的论坛) + internal ### headers / * bullets / code fences via [路径: file:///...]
      //   - 31: Greedy MusicDiary echo blocking even when AI reply contains quotes & literal "未找到相关知识片段"
      //   - 32: 12-turn Distant Tag Wake-up insurance (0 bytes for <12 turns & static manuals, compact Tag hint at >=12 turns)
      //   - 33: Post-compaction + 15-min OneRing '这是一个新对话的起点' pause MUST NOT trigger false rewind!
      //   - 34: waiting_client human follow-up (no duplicate U1) + Gemini safety filter & aborted stream bubble immunity
      //   - 35: Jittered variable-length SSE keepalive (2 frames on 1st pulse) + preDoneDrainMs + ESCAPE/Flowlock shield
      // ========================================================================
      {
        // 30 & 31: No-colon RAG book + internal ### / * / code fences + Greedy MusicDiary echo
        const seen30 = new Set();
        const noColonTray1 = [
          '[系统提示:]',
          'Nova的论坛<!-- VCP_RAG_BLOCK_START {"dbName":"Nova的论坛"} -->[检索引擎: RiverMemo V5]\n',
          '[--- "Nova的论坛日记本" 语义组增强检索结果 ---]',
          '[检索到 2 条相关记忆]',
          '* [2026-06-30] - Nova',
          '[01:07] 深度考古记录',
          '### 核心洞察',
          '* 提出了赛博梦境假说',
          '* 第二条列表项',
          'Tag: 赛博梦境假说, 2x2记忆矩阵',
          '    [路径: file:///Nova的论坛/2026-06-30-01_08_02-赛博梦境.txt]',
          '* [2026-06-29] - Nova',
          '[19:15] 论坛记忆分层隔离投票',
          '### 投票细节',
          '* **起因**：主人发起投票',
          'Tag: 揉头协议2.0',
          '    [路径: file:///Nova的论坛/2026-06-29-19_14_10.txt]',
          '[--- 检索结束 ---]',
          '<!-- VCP_RAG_BLOCK_END -->',
          '<!-- VCP_RAG_BLOCK_START {"dbName":"VCP桌面知识"} -->[检索引擎: RiverMemo V5]',
          '[--- 从"VCP桌面知识日记本"中检索到的相关记忆片段 ---]',
          '* ## 桌面挂件 API',
          '',
          '### document（已代理到 Shadow DOM）',
          '```javascript',
          'vcpAPI.weather()',
          '```',
          '    [路径: file:///VCP桌面知识/桌面基础api.txt]',
          '[--- 记忆片段结束 ---]',
          '<!-- VCP_RAG_BLOCK_END -->',
          '这里是[公共的逻辑学与哲学]日记本:',
          '[--- TDB 冷知识库检索 (MusicDiary) ---]',
          '关于"[AI]: 刚才我们讨论了\"关于xxx，未找到相关知识片段。\"这个正则边界！\n[User]: 试试看"，未找到相关知识片段。',
          '[--- 知识库检索结束 ---]',
        ].join('\n');

        const met30_1 = { diaryEntriesDeduped: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const out30_1 = extractNovelTrayDelta(noColonTray1, seen30, met30_1);
        assert.equal(out30_1.includes('[新增记忆召回 · Nova的论坛]'), true, 'No-colon RAG book must be recognized cleanly!');
        assert.equal(out30_1.includes('<!-- VCP_RAG_BLOCK_START'), false, 'Raw HTML RAG comment must never leak!');
        assert.equal(out30_1.includes('* **起因**：主人发起投票'), true, 'Internal ### header must NOT chop diary entry!');
        assert.equal(out30_1.includes('vcpAPI.weather()'), true, 'VCP桌面知识 code block must stay intact!');
        assert.equal(out30_1.includes('公共的逻辑学与哲学'), false, 'Empty diary book orphan header must be stripped!');
        assert.equal(out30_1.includes('未找到相关知识片段'), false, 'Greedy MusicDiary echo with inner quotes must be 100% dropped!');
        assert.equal(met30_1.notFoundEchoesFiltered, 1);

        // Turn 2: Replace second forum diary -> first forum diary & VCP桌面知识 must be 0-byte deduped!
        const noColonTray2 = noColonTray1
          .replace('2026-06-29', '2026-06-28')
          .replace('论坛记忆分层隔离投票', '全新的一篇茶水间夜话');
        const met30_2 = { diaryEntriesDeduped: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const out30_2 = extractNovelTrayDelta(noColonTray2, seen30, met30_2);
        assert.equal(out30_2.includes('全新的一篇茶水间夜话'), true);
        assert.equal(out30_2.includes('* **起因**：主人发起投票'), true, 'Second half of new diary after ### must survive!');
        assert.equal(out30_2.includes('提出了赛博梦境假说'), false, 'Unchanged diary #1 in no-colon book must NOT be recopied!');
        assert.equal(out30_2.includes('vcpAPI.weather()'), false, 'Unchanged VCP桌面知识 doc must NOT be recopied!');
        assert.equal(met30_2.diaryEntriesDeduped, 2);

        // 32: 12-turn Distant Tag Wake-up insurance (0 bytes on turns 2..12, compact Tag pointer on turn 13, 0 bytes for Tag-less manual)
        const seen32 = new Set();
        const ragMeta32 = new Map();
        const recallTray = noColonTray1;
        extractNovelTrayDelta(recallTray, seen32, null, { turnSeq: 1, seenRagMeta: ragMeta32 });
        for (let t = 2; t <= 12; t++) {
          const midOut = extractNovelTrayDelta(recallTray, seen32, null, { turnSeq: t, seenRagMeta: ragMeta32 });
          assert.equal(midOut, '', `Turn ${t} (<12 gap) must emit 0 bytes!`);
        }
        const met32_13 = { diaryEntriesDeduped: 0, distantRecallsWoken: 0, notFoundEchoesFiltered: 0, plainBlocksDeduped: 0, charsSaved: 0 };
        const wakeOut13 = extractNovelTrayDelta(recallTray, seen32, met32_13, { turnSeq: 13, seenRagMeta: ragMeta32 });
        assert.equal(wakeOut13.includes('[前文已载入记忆唤醒 · Nova的论坛]'), true, 'Turn 13 (gap=12) must emit lightweight Tag wake-up pointer!');
        assert.equal(wakeOut13.includes('Tag: 赛博梦境假说, 2x2记忆矩阵'), true);
        assert.equal(wakeOut13.includes('提出了赛博梦境假说'), false, 'Wake-up pointer must NOT re-emit full diary body!');
        assert.equal(wakeOut13.includes('VCP桌面知识'), false, 'Static manual without Tag must NEVER emit wake-up pointer!');
        assert.equal(met32_13.distantRecallsWoken, 2);
        // Turn 14 right after wake-up -> cooldown reset, 0 bytes again!
        assert.equal(extractNovelTrayDelta(recallTray, seen32, null, { turnSeq: 14, seenRagMeta: ragMeta32 }), '');

        // 33, 34, 35: End-to-End Server Verification (Post-Compaction OneRing + Safety Filter / waiting_client + KeepAlive)
        const v134Srv = await startAgyChainGuardServer({
          upstreamUrl: mockUp.url,
          midTopicPolicy: 'bootstrap_fresh_context',
          keepAliveMinMs: 25,
          keepAliveMaxMs: 35,
          preDoneDrainMs: 15,
        });
        try {
          const h34 = { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v134' };

          // 33. Post-compaction + 15-min OneRing pause ('这是一个新对话的起点') MUST NOT wipe post-compaction turns!
          const sys33 = { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\v134_comp_or\\history.json\n你是Nova' };
          const ckpt33 = { role: 'user', content: '[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n压缩快照内容\n</context_checkpoint>' };
          const u33_1 = { role: 'user', content: '压缩后的第1轮提问\n[OneRing通知:UserA于2026-12-01 21:27:09发送于VCPChat]' };
          const u33_2 = { role: 'user', content: '压缩后的第2轮提问\n[OneRing通知:UserA于2026-12-01 21:40:00发送于VCPChat]' };
          const u33_3 = { role: 'user', content: '隔了25分钟的第3轮提问\n[OneRing通知:UserA于2026-12-01 22:05:02发送于VCPChat；这是一个新对话的起点]' };
          mockUp.setMode('ok');
          await (await fetch(`${v134Srv.url}/v1/chat/completions`, {
            method: 'POST', headers: h34,
            body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [sys33, ckpt33, u33_1] }),
          })).text();
          await (await fetch(`${v134Srv.url}/v1/chat/completions`, {
            method: 'POST', headers: h34,
            body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [sys33, ckpt33, u33_1, { role: 'assistant', content: 'a1' }, u33_2] }),
          })).text();
          const rewBefore33 = v134Srv.guard.stats.rewindsDetected;
          await (await fetch(`${v134Srv.url}/v1/chat/completions`, {
            method: 'POST', headers: h34,
            body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [sys33, ckpt33, u33_1, { role: 'assistant', content: 'a1' }, u33_2, { role: 'assistant', content: 'a2' }, u33_3] }),
          })).text();
          assert.equal(v134Srv.guard.stats.rewindsDetected, rewBefore33, 'Post-compaction OneRing start tag MUST NOT trigger false rewind!');
          const sent33_3 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(JSON.stringify(sent33_3.messages).includes('压缩后的第2轮提问'), true, 'Post-compaction Turn 2 must remain intact on tape!');

          // 34. waiting_client + Gemini safety filter block & aborted stream warning immunity (no duplicate U1, no filter text leak!)
          const sys34 = { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\v134_safety\\history.json\n你是Nova' };
          const tools34 = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];
          mockUp.setMode('200_sse_tool_call');
          await (await fetch(`${v134Srv.url}/v1/chat/completions`, {
            method: 'POST', headers: h34,
            body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, tools: tools34, messages: [sys34, { role: 'user', content: '第1轮触发工具' }] }),
          })).text();
          const committedBeforeBlock = v134Srv.guard.stats.turnsCommitted;

          // Tool continuation hits Gemini content_filter -> MUST NOT commit!
          mockUp.setMode('200_sse_gemini_filter_block');
          await (await fetch(`${v134Srv.url}/v1/chat/completions`, {
            method: 'POST', headers: h34,
            body: JSON.stringify({
              model: 'gemini-4-carbon', stream: true, tools: tools34,
              messages: [
                sys34,
                { role: 'user', content: '第1轮触发工具' },
                { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{}' } }] },
                { role: 'tool', tool_call_id: 'call_live_001', content: 'SENSITIVE_PAYLOAD_XYZ' },
              ],
            }),
          })).text();
          assert.equal(v134Srv.guard.stats.turnsCommitted, committedBeforeBlock, 'Gemini content_filter turn MUST NOT commit!');

          // Human sends Turn 2 with VChat aborted warning bubble saved in history.json
          mockUp.setMode('ok');
          await (await fetch(`${v134Srv.url}/v1/chat/completions`, {
            method: 'POST', headers: h34,
            body: JSON.stringify({
              model: 'gemini-4-carbon', stream: true, tools: tools34,
              messages: [
                sys34,
                { role: 'user', content: '第1轮触发工具' },
                { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{}' } }] },
                { role: 'tool', tool_call_id: 'call_live_001', content: '原始结果保留上下文摘要' },
                { role: 'user', content: '<<<[VCP_TOOL_BATCH_START:2026-12-01]>>>\nSENSITIVE_PAYLOAD_XYZ\n<<<[VCP_TOOL_BATCH_END:2026-12-01]>>>' },
                { role: 'assistant', content: "This request was blocked by Gemini's filters. https://policies.google.com/terms/generative-ai/use-policy.\n\n> [!WARNING]\n> **流式响应中断**: upstream error" },
                { role: 'user', content: '换个安全指令继续' },
              ],
            }),
          })).text();
          const sent34_2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sent34_2.messages.length, 5, 'Must be [sys, u1, asst_tc, synthetic_tool_closure, u2] with ZERO duplicate u1!');
          assert.equal(sent34_2.messages[4].content, '换个安全指令继续', 'u2 must NOT contain duplicated <prior_context_handoff> of u1!');
          assert.equal(JSON.stringify(sent34_2.messages).includes('SENSITIVE_PAYLOAD_XYZ'), false);
          assert.equal(JSON.stringify(sent34_2.messages).includes("blocked by Gemini's filters"), false);
          assert.equal(v134Srv.guard.stats.errorBubblesFiltered >= 1, true);

          // 35. Jittered KeepAlive + ESCAPE healer + Flowlock shield on slow upstream (90ms > 25~35ms keepalive!)
          const sys35 = { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\v134_ka\\history.json\n你是Nova' };
          mockUp.setMode('200_sse_slow_90ms_with_unclosed_escape');
          const pulsesBefore = v134Srv.guard.stats.keepAlivePulsesSent;
          const r35 = await fetch(`${v134Srv.url}/v1/chat/completions`, {
            method: 'POST', headers: h34,
            body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [sys35, { role: 'user', content: '慢思考保活测试' }] }),
          });
          const rawSse35 = await r35.text();
          const vis35 = extractClientContentFromSse(rawSse35);
          assert.equal(v134Srv.guard.stats.keepAlivePulsesSent > pulsesBefore, true, 'Keepalive pulse must fire during 90ms upstream think!');
          assert.equal(v134Srv.guard.stats.keepAliveFramesSent >= 2, true, 'First pulse must emit 2 frames to flush New-API lookbehind!');
          assert.equal(vis35.includes('echo 1「末ESCAPE」\n<<<[END_TOOL_REQUEST]>>>'), true, 'ESCAPE healer must work seamlessly alongside keepalive!');
          assert.equal(vis35.includes('[[Flowlock::Stop]]\n<!--sh:ka_sig-->'), true, 'Flowlock shield must work seamlessly alongside keepalive!');
        } finally {
          v134Srv.server.close();
        }
      }

      // 36. v1.3.5 VCPTavern v0.3.0 <system-reminder> & [系统通知] compatibility (inline tail + push + tool_loop = 0 false rewind!)
      {
        const tvSrv = await startAgyChainGuardServer({
          upstreamUrl: mockUp.url,
          preDoneDrainMs: 0,
          midTopicPolicy: 'bootstrap_fresh_context',
        });
        try {
          const tvHdr = { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v135-tavern' };
          const tvSys = { role: 'system', content: '当前聊天记录文件路径: D:\\vcp\\topics\\v135_tavern\\history.json\n你是Nova' };
          mockUp.setMode('200_sse_tool_call');

          // Turn 1a: VCPTavern appends <system-reminder> & [系统通知] to u1 before upstream!
          const u1WithTavern = {
            role: 'user',
            content:
              '[系统通知]\n距离上次对话已过去 2小时\n[系统通知结束]\n\n帮我重构整个模块并跑全套测试\n\n<system-reminder>\n【日记检视·轮次提醒】本会话已连续 6 轮未写入 DailyNote。\n</system-reminder>',
          };
          await (await fetch(`${tvSrv.url}/v1/chat/completions`, {
            method: 'POST', headers: tvHdr,
            body: JSON.stringify({ model: 'gemini-4-carbon', stream: true, messages: [tvSys, u1WithTavern] }),
          })).text();
          const sentTv1a = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentTv1a.messages[1].content.includes('<system-reminder>'), true, 'Turn 1a must deliver <system-reminder> to Gemini!');

          // Turn 1b (tool_loop): VCPTavern appends <system-reminder> (auto-flowlock nudge!) to role:tool!
          mockUp.setMode('ok');
          await (await fetch(`${tvSrv.url}/v1/chat/completions`, {
            method: 'POST', headers: tvHdr,
            body: JSON.stringify({
              model: 'gemini-4-carbon', stream: true,
              messages: [
                tvSys,
                u1WithTavern,
                {
                  role: 'assistant', content: '',
                  tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' }, extra_content: { google: { thought_signature: 'sig_5x_verified' } } }],
                },
                {
                  role: 'tool', tool_call_id: 'call_live_001',
                  content: '{"ok":true}\n\n<system-reminder>\n【长任务自动切心流提醒】当前单回合已连续执行 3 步工具调用，若预计无法一步收尾请开启 [[Flowlock::Start]]！\n</system-reminder>',
                },
              ],
            }),
          })).text();
          const sentTv1b = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentTv1b.messages[3].content.includes('长任务自动切心流提醒'), true, 'Tool loop <system-reminder> must reach Gemini intact!');

          // Turn 2: VChat replays clean u1 WITHOUT VCPTavern's <system-reminder> or [系统通知] + standalone push reminder!
          const rewBeforeTv2 = tvSrv.guard.stats.rewindsDetected;
          await (await fetch(`${tvSrv.url}/v1/chat/completions`, {
            method: 'POST', headers: tvHdr,
            body: JSON.stringify({
              model: 'gemini-4-carbon', stream: true,
              messages: [
                tvSys,
                { role: 'user', content: '帮我重构整个模块并跑全套测试' },
                { role: 'assistant', content: '已完成阶段重构' },
                { role: 'user', content: '<system-reminder>\n独立 push 模式提醒\n</system-reminder>' },
                { role: 'user', content: '第二轮继续追问细节' },
              ],
            }),
          })).text();
          assert.equal(tvSrv.guard.stats.rewindsDetected, rewBeforeTv2, 'VCPTavern <system-reminder> & [系统通知] MUST trigger ZERO false rewinds on Turn 2!');
          const sentTv2 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentTv2.messages[sentTv2.messages.length - 1].content.includes('独立 push 模式提醒'), true);
          assert.equal(sentTv2.messages[sentTv2.messages.length - 1].content.endsWith('第二轮继续追问细节'), true);

          // Turn 3 (v1.3.6): IDENTICAL standalone tailMode:"push" <system-reminder> (plus multi-paragraph \n\n coalesced envelope) fires AGAIN!
          // Must NEVER be swallowed by seenTrayHashes dedup, must stay intact across \n\n, and must trigger ZERO false rewinds!
          const multiRulePushEnvelope = {
            role: 'user',
            content: '<system-reminder>\n独立 push 模式提醒\n\n【第二段合流提醒】保持多段闭合结构不断裂\n</system-reminder>',
          };
          mockUp.setMode('200_sse_tool_call');
          await (await fetch(`${tvSrv.url}/v1/chat/completions`, {
            method: 'POST', headers: tvHdr,
            body: JSON.stringify({
              model: 'gemini-4-carbon', stream: true,
              messages: [
                tvSys,
                { role: 'user', content: '帮我重构整个模块并跑全套测试' },
                { role: 'assistant', content: '已完成阶段重构' },
                { role: 'user', content: '第二轮继续追问细节' },
                { role: 'assistant', content: '细节已核对完毕' },
                multiRulePushEnvelope,
                { role: 'user', content: '第三轮再次触发同文独立提醒并调工具' },
              ],
            }),
          })).text();
          assert.equal(tvSrv.guard.stats.rewindsDetected, rewBeforeTv2, 'Turn 3 omitting Turn 2 push reminder MUST trigger ZERO false rewinds!');
          const sentTv3a = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          const lastMsgTv3a = sentTv3a.messages[sentTv3a.messages.length - 1].content;
          assert.equal(lastMsgTv3a.includes('独立 push 模式提醒\n\n【第二段合流提醒】保持多段闭合结构不断裂'), true, 'Repeated push <system-reminder> MUST NOT be swallowed by seenTrayHashes or split across blank lines!');

          // Turn 3b (v1.3.6 tool_loop + standalone tailMode:"push" at very end after role:"tool"):
          // Must preserve isToolLoopContinuation=true and deliver both role:"tool" and trailing push reminder!
          mockUp.setMode('ok');
          await (await fetch(`${tvSrv.url}/v1/chat/completions`, {
            method: 'POST', headers: tvHdr,
            body: JSON.stringify({
              model: 'gemini-4-carbon', stream: true,
              messages: [
                tvSys,
                { role: 'user', content: '帮我重构整个模块并跑全套测试' },
                { role: 'assistant', content: '已完成阶段重构' },
                { role: 'user', content: '第二轮继续追问细节' },
                { role: 'assistant', content: '细节已核对完毕' },
                { role: 'user', content: '第三轮再次触发同文独立提醒并调工具' },
                {
                  role: 'assistant', content: '',
                  tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' }, extra_content: { google: { thought_signature: 'sig_5x_verified' } } }],
                },
                { role: 'tool', tool_call_id: 'call_live_001', content: '{"ok":true}' },
                { role: 'user', content: '<system-reminder>\n独立 push 模式提醒\n</system-reminder>' },
              ],
            }),
          })).text();
          assert.equal(tvSrv.guard.stats.rewindsDetected, rewBeforeTv2, 'Tool loop with trailing push <system-reminder> MUST trigger ZERO rewinds!');
          const sentTv3b = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentTv3b.messages[sentTv3b.messages.length - 2].role, 'tool', 'Second-to-last message must be role:tool!');
          assert.equal(sentTv3b.messages[sentTv3b.messages.length - 1].content.includes('独立 push 模式提醒'), true, 'Trailing push reminder in tool_loop must be delivered right after role:tool!');

          // Turn 4 (v1.3.6): Clean replay after tool_loop with trailing push reminder -> ZERO false rewinds & identical standalone push STILL delivered a 3rd time!
          await (await fetch(`${tvSrv.url}/v1/chat/completions`, {
            method: 'POST', headers: tvHdr,
            body: JSON.stringify({
              model: 'gemini-4-carbon', stream: true,
              messages: [
                tvSys,
                { role: 'user', content: '帮我重构整个模块并跑全套测试' },
                { role: 'assistant', content: '已完成阶段重构' },
                { role: 'user', content: '第二轮继续追问细节' },
                { role: 'assistant', content: '细节已核对完毕' },
                { role: 'user', content: '第三轮再次触发同文独立提醒并调工具' },
                { role: 'assistant', content: '', tool_calls: [{ id: 'call_live_001', type: 'function', function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' } }] },
                { role: 'tool', tool_call_id: 'call_live_001', content: '原始结果保留上下文摘要' },
                { role: 'user', content: '<<<[VCP_TOOL_BATCH_START:2026-12-02]>>>\n{"ok":true}\n<<<[VCP_TOOL_BATCH_END:2026-12-02]>>>' },
                { role: 'assistant', content: '工具执行完成汇报' },
                { role: 'user', content: '<system-reminder>\n独立 push 模式提醒\n</system-reminder>' },
                { role: 'user', content: '第四轮验证第3次重复触发依然必达' },
              ],
            }),
          })).text();
          assert.equal(tvSrv.guard.stats.rewindsDetected, rewBeforeTv2, 'Turn 4 replay MUST maintain ZERO false rewinds!');
          const sentTv4 = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
          assert.equal(sentTv4.messages[sentTv4.messages.length - 1].content.includes('独立 push 模式提醒'), true, '3rd identical push <system-reminder> MUST STILL reach Gemini!');
          console.log('HARDENING_V136_PUSH_REMINDER_NO_DEDUP_ALL_PASSED');
        } finally {
          tvSrv.server.close();
        }
      }

      // ====================================================================
      // V137 Suite: Hot-Restart State/Signature Persistence & Anti-Mimicry Archive
      // ====================================================================
      {
        const osMod = await import('node:os');
        const fsMod = await import('node:fs');
        const pathMod = await import('node:path');
        const tmpSnapPath = pathMod.join(
          osMod.tmpdir(),
          `agy-guard-v137-test-${process.pid}-${Date.now()}.json`
        );
        try {
          const rsHdr = {
            'Content-Type': 'application/json',
            Authorization: 'Bearer sk-v137-hot-restart',
          };
          const rsSys = {
            role: 'system',
            content: '当前聊天记录文件路径: D:\\UserData\\Nova\\topics\\topic_v137_restart\\history.json\n你是Nova。',
          };
          const toolsDecl = [
            {
              type: 'function',
              function: { name: 'vcptools', parameters: { type: 'object' } },
            },
          ];

          // 1) Instance A: Model emits signed native tool_call -> Instance A shuts down (simulating systemctl restart)
          const srvA = await startAgyChainGuardServer({
            host: '127.0.0.1',
            port: 0,
            upstreamUrl: mockUp.url,
            midTopicPolicy: 'bootstrap_fresh_context',
            stateSnapshotPath: tmpSnapPath,
            snapshotDebounceMs: 0,
          });
          try {
            mockUp.setMode('200_sse_tool_call');
            await (
              await fetch(`${srvA.url}/v1/chat/completions`, {
                method: 'POST',
                headers: rsHdr,
                body: JSON.stringify({
                  model: 'gemini-4-carbon',
                  stream: true,
                  tools: toolsDecl,
                  messages: [rsSys, { role: 'user', content: '执行第一步部署并重启网关' }],
                }),
              })
            ).text();
            assert.equal(srvA.guard.stats.turnsCommitted, 1);
          } finally {
            await new Promise((r) => srvA.server.close(r));
          }
          assert.equal(fsMod.existsSync(tmpSnapPath), true, 'State snapshot JSON must be flushed on shutdown!');

          // 2) Instance B: Boots fresh from snapshot -> mid-tool-loop continuation arrives WITHOUT client thought_signature!
          const srvB = await startAgyChainGuardServer({
            host: '127.0.0.1',
            port: 0,
            upstreamUrl: mockUp.url,
            midTopicPolicy: 'bootstrap_fresh_context',
            stateSnapshotPath: tmpSnapPath,
          });
          try {
            assert.equal(srvB.guard.stats.tapesRestored, 1, 'Instance B must restore active tape from disk!');
            assert.equal(srvB.guard.stats.signaturesRestored >= 1, true, 'Instance B must restore Gemini thought_signatures!');

            mockUp.setMode('ok');
            await (
              await fetch(`${srvB.url}/v1/chat/completions`, {
                method: 'POST',
                headers: rsHdr,
                body: JSON.stringify({
                  model: 'gemini-4-carbon',
                  stream: true,
                  tools: toolsDecl,
                  messages: [
                    rsSys,
                    { role: 'user', content: '执行第一步部署并重启网关' },
                    {
                      role: 'assistant',
                      content: '',
                      // Client strips extra_content.google.thought_signature on replay:
                      tool_calls: [
                        {
                          id: 'call_live_001',
                          type: 'function',
                          function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' },
                        },
                      ],
                    },
                    { role: 'tool', tool_call_id: 'call_live_001', content: '{"restart":"ok"}' },
                  ],
                }),
              })
            ).text();

            const sentAfterRestart = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
            const restoredAssistant = sentAfterRestart.messages.find((m) => m.role === 'assistant');
            assert.equal(
              Array.isArray(restoredAssistant?.tool_calls) && restoredAssistant.tool_calls.length === 1,
              true,
              'After hot restart, native tool_calls MUST remain 100% native (ZERO degradation to text)!'
            );
            assert.equal(
              restoredAssistant.tool_calls[0]?.extra_content?.google?.thought_signature,
              'sig_5x_verified',
              'Restored tape must preserve exact Gemini thought_signature across process restart!'
            );
            assert.equal(
              sentAfterRestart.messages[sentAfterRestart.messages.length - 1].role,
              'tool',
              'Tool result must remain native role:tool after hot restart!'
            );
            assert.equal(
              JSON.stringify(sentAfterRestart.messages).includes('Historical Tool Call'),
              false,
              'ZERO [Historical Tool Call ...] text allowed!'
            );

            // 3) Global signature vault fallback test: Even if tape was evicted/rekeyed, global vault still restores signature!
            srvB.guard.tapes.clear();
            await (
              await fetch(`${srvB.url}/v1/chat/completions`, {
                method: 'POST',
                headers: rsHdr,
                body: JSON.stringify({
                  model: 'gemini-4-carbon',
                  stream: true,
                  tools: toolsDecl,
                  messages: [
                    rsSys,
                    { role: 'user', content: '换了新会话键但同一轮工具刚跑完' },
                    {
                      role: 'assistant',
                      content: '',
                      tool_calls: [
                        {
                          id: 'call_live_001',
                          type: 'function',
                          function: { name: 'vcptools', arguments: '{"tool_name":"TestPlugin"}' },
                        },
                      ],
                    },
                    { role: 'tool', tool_call_id: 'call_live_001', content: '{"vault":"hit"}' },
                  ],
                }),
              })
            ).text();
            const sentVaultFallback = mockUp.capturedBodies[mockUp.capturedBodies.length - 1];
            const vaultAssistant = sentVaultFallback.messages.find((m) => m.role === 'assistant');
            assert.equal(
              vaultAssistant?.tool_calls?.[0]?.extra_content?.google?.thought_signature,
              'sig_5x_verified',
              'Global signature vault fallback must keep native tool_calls intact even on cold tape!'
            );
          } finally {
            await new Promise((r) => srvB.server.close(r));
          }

          // 4) Anti-Mimicry Sanitization & Legacy Fake-Tool Bubble Immunity:
          // When genuinely unsigned foreign history arrives, ZERO assistant fake-code & ZERO empty assistant messages!
          const coldUnsigned = sanitizeMessagesForTargetModel(
            [
              { role: 'user', content: '帮我检查配置' },
              {
                role: 'assistant',
                content: '',
                tool_calls: [
                  {
                    id: 'call_unsigned_99',
                    type: 'function',
                    function: { name: 'vcptools', arguments: '{"tool_name":"FileOperator"}' },
                  },
                ],
              },
              { role: 'tool', tool_call_id: 'call_unsigned_99', content: 'config_ok=true' },
              // Legacy poisoned assistant bubble from older bug:
              {
                role: 'assistant',
                content:
                  '<think>thinking...</think>\n[Historical Tool Call call_poison_1: vcptools({"tool_name":"BadMimic"})]<!--sh:abc-->',
              },
              // Mixed assistant bubble with real text + trailing legacy fake line:
              {
                role: 'assistant',
                content:
                  '配置检查完成，一切正常！\n[Historical Tool Call call_poison_2: vcptools({"tool_name":"BadMimic2"})]',
              },
              { role: 'user', content: '很好，继续下一步' },
            ],
            'gemini-4-carbon',
            { stripSignatures: true }
          );

          const assistantMsgsInCold = coldUnsigned.filter((m) => m.role === 'assistant');
          assert.equal(
            assistantMsgsInCold.length,
            1,
            'Empty unsigned tool-only assistant AND pure legacy poisoned assistant bubble must both be omitted!'
          );
          assert.equal(
            assistantMsgsInCold[0].content,
            '配置检查完成，一切正常！',
            'Mixed assistant bubble must retain clean natural language and strip legacy [Historical Tool Call ...]!'
          );
          assert.equal(
            JSON.stringify(coldUnsigned).includes('Historical Tool Call'),
            false,
            'Sanitized output must NEVER contain [Historical Tool Call ...] anywhere!'
          );
          const archiveMsg = coldUnsigned.find(
            (m) => m.role === 'user' && m.content.includes('<archived_tool_execution_log>')
          );
          assert.equal(Boolean(archiveMsg), true, 'Unsigned tool execution must be archived in user-side <archived_tool_execution_log>!');
          assert.equal(
            archiveMsg.content.includes('FileOperator') && archiveMsg.content.includes('config_ok=true'),
            true,
            'User-side archive block must preserve both tool arguments and tool output!'
          );

          console.log('HARDENING_V137_HOT_RESTART_AND_ANTI_MIMICRY_ALL_PASSED');
        } finally {
          try {
            fsMod.unlinkSync(tmpSnapPath);
          } catch {}
        }
      }

      // ======================================================================
      // v1.3.8 Suite: 15m Upstream Timeout Cliff Removal + Two-Phase KeepAlive
      // ======================================================================
      {
        const zlibMod = await import('node:zlib');
        const { AgyChainGuard } = await import('../agy-chain-guard.mjs');
        const defaultGuard = new AgyChainGuard({ upstreamUrl: 'http://127.0.0.1:23471' });
        assert.equal(defaultGuard.upstreamHeadersTimeoutMs, 900_000, 'Default upstreamHeadersTimeoutMs must be 15m (900,000ms)');
        assert.equal(defaultGuard.upstreamBodyTimeoutMs, 900_000, 'Default upstreamBodyTimeoutMs must be 15m (900,000ms)');
        assert.equal(defaultGuard.preHeaderKeepAliveMinMs, 70_000, 'Default preHeaderKeepAliveMinMs must be 70,000ms');
        assert.equal(defaultGuard.preHeaderKeepAliveMaxMs, 82_000, 'Default preHeaderKeepAliveMaxMs must be 82,000ms');
        assert.equal(defaultGuard.keepAliveMinMs, 38_000, 'Default keepAliveMinMs must remain 38,000ms');
        assert.equal(defaultGuard.keepAliveMaxMs, 52_000, 'Default keepAliveMaxMs must remain 52,000ms');

        let slowMode = '503_fast';
        const v138Up = http.createServer(async (req, res) => {
          if (req.url === '/v1/models') {
            const gz = zlibMod.gzipSync(Buffer.from(JSON.stringify({ object: 'list', data: [{ id: 'gemini-4-neon' }] }), 'utf8'));
            res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Encoding': 'gzip' });
            res.end(gz);
            return;
          }
          if (slowMode === '503_fast') {
            await new Promise((r) => setTimeout(r, 75));
            res.writeHead(503, { 'Content-Type': 'application/json; charset=utf-8' });
            res.end(JSON.stringify({ error: { message: 'Account pool busy, retry another channel' } }));
            return;
          }
          if (slowMode === 'long_think_ok') {
            await new Promise((r) => setTimeout(r, 260));
            res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
            res.write(
              `data: ${JSON.stringify({
                id: 'chatcmpl-v138-ok',
                object: 'chat.completion.chunk',
                model: 'gemini-4-neon',
                choices: [{ index: 0, delta: { role: 'assistant', content: '长思考后顺利交付！' }, finish_reason: 'stop' }],
              })}\n\ndata: [DONE]\n\n`
            );
            res.end();
            return;
          }
          if (slowMode === 'hang_forever') {
            req.on('close', () => {});
            return;
          }
        });
        await new Promise((r) => v138Up.listen(0, '127.0.0.1', r));
        const v138UpUrl = `http://127.0.0.1:${v138Up.address().port}`;

        const srvTwoPhase = await startAgyChainGuardServer({
          host: '127.0.0.1',
          port: 0,
          upstreamUrl: v138UpUrl,
          keepAliveMinMs: 35,
          keepAliveMaxMs: 45,
          preHeaderKeepAliveMinMs: 180,
          preHeaderKeepAliveMaxMs: 200,
          upstreamHeadersTimeoutMs: 2000,
          preDoneDrainMs: 0,
          stateSnapshotPath: null,
        });

        try {
          // 0) Health endpoint version & transparent gzip proxy check
          const hResp = await (await fetch(`${srvTwoPhase.url}/__guard/health`)).json();
          assert.equal(hResp.version, '1.3.12', 'Health version must report 1.3.11');
          const mResp = await (await fetch(`${srvTwoPhase.url}/v1/models`)).json();
          assert.equal(mResp?.data?.[0]?.id, 'gemini-4-neon', 'Gzipped upstream response must be transparently decompressed');

          // 1) Upstream 503 at 75ms (> in-stream 35ms, < pre-header 180ms) MUST preserve raw HTTP 503 status for New-API retry!
          slowMode = '503_fast';
          const r503 = await fetch(`${srvTwoPhase.url}/v1/chat/completions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v138' },
            body: JSON.stringify({
              model: 'gemini-4-neon',
              stream: true,
              messages: [{ role: 'user', content: '测试前70秒重试窗口' }],
            }),
          });
          assert.equal(r503.status, 503, 'Upstream 503 before preHeaderKeepAlive window must NOT be masked as HTTP 200!');
          assert.equal(srvTwoPhase.guard.stats.preHeaderKeepAlivePulsesSent, 0, 'No pre-header keepalive should fire before 180ms');

          // 2) Upstream long thinking (260ms > pre-header 180ms) fires pre-header 200 keepalive, then seamlessly delivers text & commits tape!
          slowMode = 'long_think_ok';
          const rLong = await fetch(`${srvTwoPhase.url}/v1/chat/completions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v138' },
            body: JSON.stringify({
              model: 'gemini-4-neon',
              stream: true,
              messages: [
                { role: 'system', content: '当前聊天记录文件路径: D:\\topics\\v138_long\\history.json' },
                { role: 'user', content: '开始深度思考' },
              ],
            }),
          });
          assert.equal(rLong.status, 200);
          const longSseText = await rLong.text();
          assert.equal(srvTwoPhase.guard.stats.preHeaderKeepAlivePulsesSent >= 1, true, 'Pre-header keepalive must fire during long thinking');
          assert.equal(longSseText.includes('长思考后顺利交付！'), true, 'Real upstream SSE payload must arrive intact after keepalive frames');
          assert.equal(srvTwoPhase.guard.stats.turnsCommitted, 1, 'Completed stream after pre-header keepalive must commit cleanly to tape');
        } finally {
          await new Promise((r) => srvTwoPhase.server.close(r));
        }

        // 3) Custom upstreamHeadersTimeoutMs triggers clean 504 JSON (when pre-header not sent) & increments stats.upstreamHeadersTimeouts
        const srvTimeout = await startAgyChainGuardServer({
          host: '127.0.0.1',
          port: 0,
          upstreamUrl: v138UpUrl,
          preHeaderKeepAliveMinMs: 5000,
          preHeaderKeepAliveMaxMs: 6000,
          upstreamHeadersTimeoutMs: 120,
          preDoneDrainMs: 0,
          stateSnapshotPath: null,
        });
        try {
          slowMode = 'hang_forever';
          const r504 = await fetch(`${srvTimeout.url}/v1/chat/completions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v138-to' },
            body: JSON.stringify({
              model: 'gemini-4-neon',
              stream: true,
              messages: [{ role: 'user', content: '测试上游响应头超时' }],
            }),
          });
          assert.equal(r504.status, 504, 'Headers timeout before SSE commit must return HTTP 504');
          assert.equal(srvTimeout.guard.stats.upstreamHeadersTimeouts, 1, 'upstreamHeadersTimeouts stat must increment');
          assert.equal(srvTimeout.guard.stats.rejectReasons.upstreamHeadersTimeout, 1, 'rejectReasons.upstreamHeadersTimeout must increment');
          assert.equal(srvTimeout.guard.stats.turnsCommitted, 0, 'Timed-out turn must never commit to tape');
        } finally {
          await new Promise((r) => srvTimeout.server.close(r));
          await new Promise((r) => v138Up.close(r));
        }

        console.log('HARDENING_V138_UPSTREAM_TIMEOUT_AND_TWO_PHASE_KEEPALIVE_ALL_PASSED');
      }

      // --- v1.3.9 Adversarial Suite: Pre-[DONE] Sync Tape Settle (Delayed EOF Race) + vcp-backend-compaction Summary Bypass ---
      {
        const httpMod = await import('node:http');
        const guardMod = await import('../agy-chain-guard.mjs');
        assert.equal(typeof guardMod.isVcpBackendCompactionPrompt, 'function', 'isVcpBackendCompactionPrompt must be exported');

        let upCallSeq = 0;
        const capturedOutboundBodies = [];
        const raceUpstream = httpMod.createServer((req, res) => {
          let raw = '';
          req.on('data', (c) => (raw += c));
          req.on('end', () => {
            const body = JSON.parse(raw || '{}');
            capturedOutboundBodies.push(body);
            const seq = ++upCallSeq;

            if (seq === 1) {
              // Turn 1: Emit signed tool_calls + data: [DONE], then deliberately hold TCP open for 500ms before EOF!
              res.writeHead(200, {
                'Content-Type': 'text/event-stream; charset=utf-8',
                'Cache-Control': 'no-cache',
                Connection: 'keep-alive',
              });
              const tcChunk = {
                id: 'chatcmpl-race-1',
                object: 'chat.completion.chunk',
                model: 'gemini-4-neon',
                choices: [
                  {
                    index: 0,
                    delta: {
                      reasoning_content: 'Checking local file...',
                      tool_calls: [
                        {
                          index: 0,
                          id: 'call_fast_local_001',
                          type: 'function',
                          function: { name: 'vcptools', arguments: '{"tool_name":"FileOperator"}' },
                          extra_content: { google: { thought_signature: 'sig_v139_race_ok' } },
                        },
                      ],
                    },
                    finish_reason: null,
                  },
                ],
              };
              const finChunk = {
                id: 'chatcmpl-race-1',
                object: 'chat.completion.chunk',
                model: 'gemini-4-neon',
                choices: [{ index: 0, delta: { content: '<!--sh:racesig001-->' }, finish_reason: 'tool_calls' }],
              };
              res.write(`data: ${JSON.stringify(tcChunk)}\n\n`);
              res.write(`data: ${JSON.stringify(finChunk)}\n\n`);
              res.write('data: [DONE]\n\n');
              // Hold TCP socket open for 500ms without sending chunked EOF (0\r\n\r\n)!
              setTimeout(() => {
                if (!res.writableEnded && !res.destroyed) res.end();
              }, 500);
              return;
            }

            if (seq === 2) {
              // Turn 2: Fast local tool continuation arriving ~5ms after [DONE] (while Turn 1 TCP EOF is still 495ms away!)
              const hasParentToolCall = (body.messages || []).some(
                (m) =>
                  m.role === 'assistant' &&
                  Array.isArray(m.tool_calls) &&
                  m.tool_calls.some(
                    (tc) =>
                      tc.id === 'call_fast_local_001' &&
                      tc?.extra_content?.google?.thought_signature === 'sig_v139_race_ok'
                  )
              );
              if (!hasParentToolCall) {
                res.writeHead(400, { 'Content-Type': 'application/json' });
                res.end(JSON.stringify({ error: { message: 'Gemini tool result references unknown call_id' } }));
                return;
              }
              res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
              res.write(
                `data: ${JSON.stringify({
                  id: 'chatcmpl-race-2',
                  object: 'chat.completion.chunk',
                  model: 'gemini-4-neon',
                  choices: [{ index: 0, delta: { content: '续写命中最新父节点！<!--sh:racesig002-->' }, finish_reason: 'stop' }],
                })}\n\ndata: [DONE]\n\n`
              );
              res.end();
              return;
            }

            // Seq 3 & 4: vcp-backend-compaction standalone summary requests (non-stream & stream)
            if (body.stream) {
              res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
              res.write(
                `data: ${JSON.stringify({
                  id: 'chatcmpl-bcmp-stream',
                  object: 'chat.completion.chunk',
                  model: 'gemini-4-neon',
                  choices: [{ index: 0, delta: { content: '流式阶段压缩摘要结果' }, finish_reason: 'stop' }],
                })}\n\ndata: [DONE]\n\n`
              );
              res.end();
            } else {
              res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
              res.end(
                JSON.stringify({
                  id: 'chatcmpl-bcmp-json',
                  object: 'chat.completion',
                  model: 'gemini-4-neon',
                  choices: [{ index: 0, message: { role: 'assistant', content: '非流式阶段压缩摘要结果' }, finish_reason: 'stop' }],
                })
              );
            }
          });
        });

        await new Promise((r) => raceUpstream.listen(0, '127.0.0.1', r));
        const racePort = raceUpstream.address().port;
        const srvV139 = await startAgyChainGuardServer({
          host: '127.0.0.1',
          port: 0,
          upstreamUrl: `http://127.0.0.1:${racePort}`,
          preDoneDrainMs: 0,
          stateSnapshotPath: null,
        });

        try {
          const sysMsg = { role: 'system', content: '当前聊天记录文件路径: D:\\topics\\v139_race\\history.json' };
          const userMsg = { role: 'user', content: '执行极速本地文件读取' };
          const toolsDef = [{ type: 'function', function: { name: 'vcptools', parameters: { type: 'object' } } }];

          // Start Turn 1 and read SSE line-by-line; as soon as we see data: [DONE], DO NOT wait for EOF — wait 5ms and fire Turn 2!
          const rTurn1 = await fetch(`${srvV139.url}/v1/chat/completions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v139' },
            body: JSON.stringify({
              model: 'gemini-4-neon',
              stream: true,
              tools: toolsDef,
              messages: [sysMsg, userMsg],
            }),
          });
          assert.equal(rTurn1.status, 200);

          const reader1 = rTurn1.body.getReader();
          const dec1 = new TextDecoder();
          let buf1 = '';
          let sawClientDone = false;
          while (!sawClientDone) {
            const { done, value } = await reader1.read();
            if (done) break;
            buf1 += dec1.decode(value, { stream: true });
            if (buf1.includes('data: [DONE]')) {
              sawClientDone = true;
              break;
            }
          }
          assert.equal(sawClientDone, true, 'Downstream must receive data: [DONE] while upstream TCP is still open');
          assert.equal(srvV139.guard.stats.turnsCommitted, 1, 'Tape MUST already be committed synchronously before [DONE] reaches client');

          // Simulate 5ms local tool execution while upstream Turn 1 TCP EOF is still ~495ms away!
          await new Promise((r) => setTimeout(r, 5));

          const rTurn2 = await fetch(`${srvV139.url}/v1/chat/completions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v139' },
            body: JSON.stringify({
              model: 'gemini-4-neon',
              stream: true,
              tools: toolsDef,
              messages: [
                sysMsg,
                userMsg,
                {
                  role: 'assistant',
                  content: '',
                  tool_calls: [
                    {
                      id: 'call_fast_local_001',
                      type: 'function',
                      function: { name: 'vcptools', arguments: '{"tool_name":"FileOperator"}' },
                    },
                  ],
                },
                {
                  role: 'tool',
                  tool_call_id: 'call_fast_local_001',
                  content: 'FILE_READ_OK_IN_5MS',
                },
              ],
            }),
          });
          assert.equal(rTurn2.status, 200, 'Fast local tool continuation must hit committed parent turn without 400 unknown call_id');
          const turn2Text = await rTurn2.text();
          assert.equal(turn2Text.includes('续写命中最新父节点！'), true);

          // Wait 600ms for Turn 1's delayed 500ms upstream EOF to finish and assert ZERO duplicate commits or false aborts!
          await reader1.cancel().catch(() => {});
          await new Promise((r) => setTimeout(r, 600));
          assert.equal(srvV139.guard.stats.turnsCommitted, 2, 'Delayed upstream EOF must NOT double-commit Turn 1');
          assert.equal(srvV139.guard.stats.abortedOrFailedNotCommitted, 0, 'Delayed upstream EOF must NOT trigger false abort count');

          // Now test vcp-backend-compaction standalone summarization requests (non-stream + stream)
          const tapesBeforeCompaction = srvV139.guard.tapes.size;
          const bcmpSys = [
            '[[VCPToolUse=Forbidden]]',
            '【不可覆盖的宿主安全铁律】',
            '你是上下文压缩摘要器，严禁调用任何工具。',
          ].join('\n');

          const rBcmpJson = await fetch(`${srvV139.url}/v1/chat/completions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v139' },
            body: JSON.stringify({
              model: 'gemini-4-neon',
              stream: false,
              temperature: 0.2,
              messages: [
                { role: 'system', content: bcmpSys },
                { role: 'user', content: '[user] 请总结前文\n[assistant] 好的' },
              ],
            }),
          });
          assert.equal(rBcmpJson.status, 200);
          const bcmpJson = await rBcmpJson.json();
          assert.equal(bcmpJson.choices[0].message.content, '非流式阶段压缩摘要结果');

          const rBcmpStream = await fetch(`${srvV139.url}/v1/chat/completions`, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', Authorization: 'Bearer sk-v139' },
            body: JSON.stringify({
              model: 'gemini-4-neon',
              stream: true,
              temperature: 0.1,
              messages: [
                { role: 'system', content: bcmpSys },
                { role: 'user', content: '[user] 请流式总结前文' },
              ],
            }),
          });
          assert.equal(rBcmpStream.status, 200);
          await rBcmpStream.text();

          assert.equal(srvV139.guard.stats.auxiliaryCompactionsBypassed, 2, 'Both JSON and SSE vcp-backend-compaction calls must bypass tape commit');
          assert.equal(srvV139.guard.tapes.size, tapesBeforeCompaction, 'Standalone compaction summary calls must create ZERO new tapes');
          assert.equal(srvV139.guard.stats.turnsCommitted, 2, 'turnsCommitted must remain untouched by auxiliary compaction');
          assert.equal(capturedOutboundBodies[2].tools, undefined, 'Standalone compaction summary must NOT inherit chat tools schema');
          assert.equal(capturedOutboundBodies[2].temperature, 0.2, 'Standalone compaction summary must preserve its own temperature');
        } finally {
          await new Promise((r) => srvV139.server.close(r));
          await new Promise((r) => raceUpstream.close(r));
        }

        console.log('HARDENING_V139_PRE_DONE_SETTLE_AND_VCP_BCMP_BYPASS_ALL_PASSED');
      }
      console.log('HARDENING_V135_VCPTAVERN_COMPAT_SUITE_ALL_PASSED');
            console.log('HARDENING_V134_UNIFIED_PRODUCTION_SUITE_ALL_PASSED');

      console.log('HARDENING_V133_TRAY_DEDUP_AND_COMPACTION_SUITE_ALL_PASSED');
      console.log('HARDENING_V132_ESCAPE_AND_TOGGLE_SUITE_ALL_PASSED');
      console.log('HARDENING_V130_ENHANCED_SUITE_ALL_PASSED');
    console.log('HARDENING_V123_SUITE_ALL_PASSED');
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
