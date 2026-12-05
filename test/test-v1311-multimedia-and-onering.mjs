import assert from 'node:assert/strict';
import { AgyChainGuard } from '../agy-chain-guard.mjs';
import { StraviaV0710Simulator } from '../sim/stravia-v0710-sim.mjs';

const MODEL = 'gemini-4-neon';
const TOPIC_HEADER =
  '当前聊天记录文件路径: D:\\vcp\\VCPChat\\OneDrive\\vchat\\vchat\\AppData\\UserData\\Nova_1775669078688\\topics\\topic_1796413109188\\history.json\n当前话题创建于: 2026-12-05 03:38';

const TOOLS = [
  {
    type: 'function',
    function: {
      name: 'vcptools',
      description: 'VCP unified tool router',
      parameters: { type: 'object', additionalProperties: true },
    },
  },
];

function makeBigText(label, targetTokens) {
  const unit = `[${label}] Cold post-punk bassline, dry 80s drum machine, glistening synth arpeggio. `;
  const targetBytes = Math.ceil(targetTokens * 3.5);
  return unit.repeat(Math.ceil(targetBytes / Buffer.byteLength(unit, 'utf8')));
}

console.log('=== TEST v1.3.11: 8.83MB MP3 Compaction + OneRing DB Prepend Sliding Window ===');

const sim = new StraviaV0710Simulator();
const fakeEpoch = 'proc:boot-prod-node:686737:135028310';
const guard = new AgyChainGuard({
  upstreamUrl: 'http://127.0.0.1:23471',
  epochProbeFn: () => fakeEpoch,
  nowFn: () => sim.nowMs,
});

function runTurn(clientMessages, responseSpec) {
  const incomingBody = {
    model: MODEL,
    stream: true,
    tools: TOOLS,
    messages: clientMessages,
  };
  const plan = guard.normalizeOutboundRequest(incomingBody, 'Bearer sk-test-vcp');
  const simOut = sim.handleChatCompletion(plan.outboundBody, 'vcp', responseSpec);
  guard.commitCompletedTurn(plan, simOut.assistantMessage);
  sim.advanceTimeMs(15_000);
  return { plan, record: simOut.record, assistantMessage: simOut.assistantMessage };
}

// 1. Simulate 4 pre-compaction turns (~5.5k tokens each -> >20k hot tail)
const history = [{ role: 'system', content: TOPIC_HEADER }];
let rootCascadeId = null;

for (let t = 1; t <= 4; t++) {
  const uMsg = {
    role: 'user',
    content:
      t === 1
        ? `请帮我编曲 Track 0${t}\n[OneRing通知:Sam于2026-12-05 03:40:00.000发送于VCPChat；这是一个新对话的起点]`
        : `继续优化 Track 0${t} 的贝斯和冷峻氛围`,
  };
  history.push(uMsg);
  const aBase = makeBigText(`Track0${t}`, 5500);
  const { record, assistantMessage } = runTurn(structuredClone(history), {
    content: aBase,
    reasoning: `Analyzing Track ${t}`,
  });
  if (t === 1) rootCascadeId = record.cascadeId;
  assert.equal(record.cascadeId, rootCascadeId, `Pre-compaction turn ${t} must stay on same root`);
  history.push({ role: 'assistant', content: assistantMessage.content });
}

// 2. VChat triggers full context compaction (#22), OneRing injects 2 pre-compaction DB blocks
//    BETWEEN <context_checkpoint> and #23 (because maxContextBlocks=5 and post has only 2 blocks!),
//    AND user attaches an 8.83 MB Base64 MP3 file in #23!
const checkpointMsg = {
  role: 'user',
  content: `[系统提示:][VCHAT上下文智能压缩块]\n<context_checkpoint>\n${makeBigText('Summary', 3500)}\n</context_checkpoint>`,
};
const oneRingDbPrependUser = {
  role: 'user',
  content: '继续优化 Track 04 的贝斯和冷峻氛围', // DB-reinjected pre-compaction turn!
};
const oneRingDbPrependAsst = {
  role: 'assistant',
  content: '快戴上耳机听听这首 Track 04！',
};
const fakeMp3Base64 = 'data:audio/mpeg;base64,' + 'A'.repeat(8_800_000); // 8.80 MB inline audio!
const userTurn23 = {
  role: 'user',
  content: [
    {
      type: 'text',
      text: '好听!不过这个风格有点难描述hhh不如再试试模仿一下秋月佬这首?\n\n[附加文件: file://D:\\test\\track.mp3]\n[OneRing通知:Sam于2026-12-05 05:13:14.970发送于VCPChat；这是一个新对话的起点]',
    },
    {
      type: 'image_url',
      image_url: { url: fakeMp3Base64 },
    },
  ],
};

const turn23Res = runTurn(
  [
    { role: 'system', content: TOPIC_HEADER },
    checkpointMsg,
    oneRingDbPrependUser,
    oneRingDbPrependAsst,
    userTurn23,
  ],
  {
    content: '已解析秋月佬参考曲 BPM=175 J-Core 结构，准备叠加明亮合成器主音与高频切分律动，满足六十四字节最小答案校验！',
    reasoning: 'Analyzing 175 BPM J-Core',
  }
);

assert.equal(
  turn23Res.plan.pendingStats.isSoftLineageCompactionGrafted,
  true,
  `Expected SoftLineage hot-tail graft with 8.8MB MP3, got fallback: ${turn23Res.plan.pendingStats.softLineageFallbackReason}`
);
assert.equal(turn23Res.plan.pendingStats.isSoftLineageColdFallback, false);
assert.equal(
  turn23Res.record.cascadeId,
  rootCascadeId,
  'Post-compaction turn #23 with 8.8MB MP3 must seamlessly inherit root cascadeId without new_root!'
);
assert.equal(turn23Res.record.branched, false, 'Must not branch');

// 3. Turn #25: Conversation grows to 4 blocks, so OneRing evicts oneRingDbPrependUser (leaving only 1 DB block),
//    then Turn #27: Conversation reaches 6 blocks (>= maxContextBlocks 5), so OneRing injects 0 DB blocks!
//    Verify ZERO false rewinds and 100% continuous cascadeId!
const asstTurn24Client = {
  role: 'assistant',
  content: turn23Res.assistantMessage.content,
};
const userTurn25 = {
  role: 'user',
  content: '怎么说nova? 副歌再加一点钢琴琶音好不好',
};

const turn25Res = runTurn(
  [
    { role: 'system', content: TOPIC_HEADER },
    checkpointMsg,
    oneRingDbPrependAsst, // OneRing evicted oneRingDbPrependUser!
    userTurn23,
    asstTurn24Client,
    userTurn25,
  ],
  {
    content: '好呀！副歌叠加上高八度清脆钢琴琶音啦，整体声场立刻通透闪烁起来了，完全符合秋月佬的疾走感！',
    reasoning: 'Adding piano arpeggio',
  }
);

assert.equal(turn25Res.plan.pendingStats.isRewind, false, 'Turn #25 must NOT trigger false rewind when OneRing evicts DB block!');
assert.equal(turn25Res.record.cascadeId, rootCascadeId, 'Turn #25 must stay on same cascadeId!');

const asstTurn26Client = {
  role: 'assistant',
  content: turn25Res.assistantMessage.content,
};
const userTurn27 = {
  role: 'user',
  content: '太棒了，导出成 mp3 吧！',
};

const turn27Res = runTurn(
  [
    { role: 'system', content: TOPIC_HEADER },
    checkpointMsg,
    // OneRing now injects 0 DB blocks because post >= 5!
    userTurn23,
    asstTurn24Client,
    userTurn25,
    asstTurn26Client,
    userTurn27,
  ],
  {
    content: '已导出高品质 320kbps MP3 完成，快戴上耳机验收这首 175 BPM J-Core 吧！',
    reasoning: 'Exporting MP3',
  }
);

assert.equal(turn27Res.plan.pendingStats.isRewind, false, 'Turn #27 must NOT trigger false rewind when all OneRing DB blocks slide out!');
assert.equal(turn27Res.record.cascadeId, rootCascadeId, 'Turn #27 must stay on same cascadeId!');
assert.equal(guard.stats.rewindsDetected, 0, 'Total rewindsDetected must be 0');
assert.equal(guard.stats.softLineageCompactionsGrafted, 1, 'softLineageCompactionsGrafted must be 1');
assert.equal(guard.stats.softLineageColdFallbacks, 0, 'softLineageColdFallbacks must be 0');
assert.equal(sim.antiBanViolations.length, 0, 'Zero anti-ban violations');

console.log('V1311_MULTIMEDIA_AND_ONERING_SLIDING_WINDOW_ALL_PASSED ✅');
