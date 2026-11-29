import crypto from 'node:crypto';
import http from 'node:http';

// ============================================================================
// Exact Port of Stravia v0.7.8 OpenAI Ingress + Canonical IR + GenerationChain
// + PromptAdmission + Antigravity Lifecycle State Machine (Zero Prod Touch)
// ============================================================================

export function sha256Buffers(buffers) {
  const h = crypto.createHash('sha256');
  for (const b of buffers) h.update(b);
  return h.digest();
}

export function hashHex(buf) {
  return buf.toString('hex');
}

const HISTORY_SEED = sha256Buffers([Buffer.from('stravia-generation-chain-history-v1', 'utf8')]);
const HISTORY_DOMAIN_PREFIX = Buffer.from('stravia-generation-chain-history-v1\0', 'utf8');
const CONTROLS_DOMAIN_PREFIX = Buffer.from('stravia-prompt-admission-controls-v1\0', 'utf8');

// Exact OpenAIDecoder::decode_request (decoder.rs)
export function decodeOpenAIRequest(body) {
  const rawMessages = Array.isArray(body.messages) ? body.messages : [];
  const items = rawMessages.map(decodeOpenAIMessage);

  let tools = null;
  if (Array.isArray(body.tools)) {
    tools = body.tools
      .filter((t) => t && t.type === 'function' && t.function && typeof t.function.name === 'string')
      .map((t) => {
        const fn = t.function;
        return {
          name: fn.name,
          description: typeof fn.description === 'string' ? fn.description : null,
          parameters: fn.parameters !== undefined ? fn.parameters : {},
          strict: typeof fn.strict === 'boolean' ? fn.strict : null,
          defer_loading: undefined,
        };
      });
  }

  let toolChoice = null;
  if (typeof body.tool_choice === 'string') {
    if (['none', 'auto', 'required'].includes(body.tool_choice)) {
      toolChoice = body.tool_choice;
    }
  } else if (body.tool_choice && typeof body.tool_choice === 'object' && body.tool_choice.type === 'function') {
    const fnName = body.tool_choice?.function?.name;
    if (typeof fnName === 'string') {
      toolChoice = { type: 'tool', name: fnName };
    }
  }

  let reasoningLevel = null;
  if (typeof body.reasoning_effort === 'string') {
    const eff = body.reasoning_effort.toLowerCase();
    if (['minimal', 'low', 'medium', 'high', 'xhigh', 'off', 'none'].includes(eff)) {
      reasoningLevel = eff === 'none' ? 'off' : eff;
    }
  }

  return {
    model: String(body.model || ''),
    instructions: null,
    items,
    tools,
    tool_choice: toolChoice,
    parallel_tool_calls: typeof body.parallel_tool_calls === 'boolean' ? body.parallel_tool_calls : null,
    reasoning: {
      level: reasoningLevel,
      budget_tokens: null,
      include_thoughts: null,
    },
    response_format: body.response_format ?? null,
    generation: {
      temperature: typeof body.temperature === 'number' ? body.temperature : undefined,
      max_tokens: body.max_completion_tokens ?? body.max_tokens ?? undefined,
      top_p: typeof body.top_p === 'number' ? body.top_p : undefined,
      seed: typeof body.seed === 'number' ? body.seed : undefined,
      stop: body.stop !== undefined ? (Array.isArray(body.stop) ? body.stop : [body.stop]) : undefined,
      presence_penalty: typeof body.presence_penalty === 'number' ? body.presence_penalty : undefined,
      frequency_penalty: typeof body.frequency_penalty === 'number' ? body.frequency_penalty : undefined,
    },
    stream: {
      enabled: Boolean(body.stream),
      include_usage: Boolean(body.stream_options?.include_usage),
    },
  };
}

function decodeOpenAIMessage(msg) {
  const role = msg.role;
  let content;
  if (typeof msg.content === 'string') {
    content = { kind: 'text', text: msg.content };
  } else if (Array.isArray(msg.content)) {
    const blocks = msg.content.map((p) => {
      if (p.type === 'text') return { type: 'text', text: String(p.text ?? '') };
      if (p.type === 'image_url') return { type: 'image', url: p.image_url?.url ?? '', detail: p.image_url?.detail ?? null };
      return { type: 'unknown', raw: p };
    });
    content = { kind: 'blocks', blocks };
  } else {
    content = { kind: 'text', text: '' };
  }

  let toolCalls = null;
  if (Array.isArray(msg.tool_calls) && msg.tool_calls.length > 0) {
    toolCalls = msg.tool_calls.map((tc) => ({
      id: String(tc.id || ''),
      name: String(tc.function?.name || ''),
      arguments: String(tc.function?.arguments ?? ''),
      extra_content: tc.extra_content ?? undefined,
    }));
  }

  const reasoning = typeof msg.reasoning_content === 'string' && msg.reasoning_content.length > 0
    ? msg.reasoning_content
    : (typeof msg.reasoning === 'string' && msg.reasoning.length > 0 ? msg.reasoning : null);

  if (role === 'assistant' && reasoning) {
    const blocks = [{ type: 'thinking', thinking: reasoning, signature: null }];
    if (content.kind === 'text' && content.text.length > 0) {
      blocks.push({ type: 'text', text: content.text });
    } else if (content.kind === 'blocks') {
      blocks.push(...content.blocks);
    }
    content = { kind: 'blocks', blocks };
  }

  return {
    role,
    content,
    tool_calls: toolCalls,
    tool_call_id: msg.tool_call_id != null ? String(msg.tool_call_id) : null,
  };
}

// serde_json::Map uses BTreeMap (alphabetical key order!) unless preserve_order is enabled.
// Notice canonical.rs lines 155-183: HistoryObject::keys() builds a serde_json::Map from keys
// and collects keys in serde_json::Map's iteration order! Let's sort keys alphabetically for Map!
function canonicalMapJson(entries) {
  const sorted = [...entries].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
  const parts = sorted.map(([k, v]) => `${JSON.stringify(k)}:${ v }`);
  return `{${parts.join(',')}}`;
}

function serializeValueSorted(val) {
  if (val === null || val === undefined) return 'null';
  if (typeof val === 'boolean' || typeof val === 'number' || typeof val === 'string') {
    return JSON.stringify(val);
  }
  if (Array.isArray(val)) {
    return `[${val.map(serializeValueSorted).join(',')}]`;
  }
  if (typeof val === 'object') {
    const keys = Object.keys(val).filter((k) => val[k] !== undefined).sort();
    return `{${keys.map((k) => `${JSON.stringify(k)}:${serializeValueSorted(val[k])}`).join(',')}}`;
  }
  return 'null';
}

// Exact HistoryUnit serialization (canonical.rs)
export function serializeHistoryUnits(item) {
  if (item.role === 'assistant') {
    const units = [];
    let textAcc = '';
    const flushText = () => {
      if (textAcc.length > 0) {
        const contentObj = canonicalMapJson([
          ['type', JSON.stringify('text')],
          ['text', JSON.stringify(textAcc)],
        ]);
        units.push(canonicalMapJson([
          ['role', JSON.stringify('assistant')],
          ['content', contentObj],
        ]));
        textAcc = '';
      }
    };

    if (item.content.kind === 'text') {
      textAcc += item.content.text;
    } else {
      for (const b of item.content.blocks) {
        if (b.type === 'text') {
          textAcc += b.text;
        } else if (b.type === 'thinking') {
          flushText();
          const rObj = canonicalMapJson([
            ['type', JSON.stringify('reasoning')],
            ['summary', `[${JSON.stringify(b.thinking)}]`],
            ['content', '[]'],
            ['encrypted_content', b.signature ? JSON.stringify(b.signature) : 'null'],
          ]);
          units.push(canonicalMapJson([
            ['role', JSON.stringify('assistant')],
            ['content', rObj],
          ]));
        }
      }
    }
    flushText();

    if (Array.isArray(item.tool_calls)) {
      for (const tc of item.tool_calls) {
        let parsedArgs;
        try {
          parsedArgs = serializeValueSorted(JSON.parse(tc.arguments));
        } catch {
          parsedArgs = JSON.stringify(tc.arguments);
        }
        const tcObj = canonicalMapJson([
          ['id', JSON.stringify(tc.id)],
          ['name', JSON.stringify(tc.name)],
          ['arguments', parsedArgs],
        ]);
        units.push(canonicalMapJson([
          ['role', JSON.stringify('assistant')],
          ['tool_call', tcObj],
        ]));
      }
    }

    if (units.length === 0) {
      const emptyText = canonicalMapJson([
        ['type', JSON.stringify('text')],
        ['text', JSON.stringify('')],
      ]);
      units.push(canonicalMapJson([
        ['role', JSON.stringify('assistant')],
        ['content', emptyText],
      ]));
    }
    return units;
  }

  if (item.role === 'tool' && item.tool_call_id != null) {
    const outText = item.content.kind === 'text' ? item.content.text : JSON.stringify(item.content.blocks);
    return [
      canonicalMapJson([
        ['role', JSON.stringify('tool')],
        ['tool_call_id', JSON.stringify(item.tool_call_id)],
        ['output', JSON.stringify(outText)],
        ['is_error', 'null'],
      ]),
    ];
  }

  // System / User / Developer message
  let contentJson;
  if (item.content.kind === 'text') {
    contentJson = `[${canonicalMapJson([
      ['type', JSON.stringify('text')],
      ['text', JSON.stringify(item.content.text)],
    ])}]`;
  } else if (item.content.blocks.every((b) => b.type === 'text')) {
    const joined = item.content.blocks.map((b) => b.text).join('');
    contentJson = `[${canonicalMapJson([
      ['type', JSON.stringify('text')],
      ['text', JSON.stringify(joined)],
    ])}]`;
  } else {
    contentJson = `[${item.content.blocks.map((b) => serializeValueSorted(b)).join(',')}]`;
  }

  const toolCallsJson = item.tool_calls
    ? `[${item.tool_calls.map((tc) => canonicalMapJson([
        ['id', JSON.stringify(tc.id)],
        ['name', JSON.stringify(tc.name)],
        ['arguments', JSON.stringify(tc.arguments)],
      ])).join(',')}]`
    : 'null';

  return [
    canonicalMapJson([
      ['role', JSON.stringify(item.role)],
      ['content', contentJson],
      ['tool_calls', toolCallsJson],
      ['tool_call_id', item.tool_call_id != null ? JSON.stringify(item.tool_call_id) : 'null'],
      ['artifact_references', 'null'],
    ]),
  ];
}

export function appendHistoryContextHash(prevBuf, item) {
  const unitStrs = serializeHistoryUnits(item);
  let cur = prevBuf;
  for (const s of unitStrs) {
    const bytes = Buffer.from(s, 'utf8');
    const lenBuf = Buffer.alloc(8);
    lenBuf.writeBigUInt64BE(BigInt(bytes.length), 0);
    cur = sha256Buffers([HISTORY_DOMAIN_PREFIX, cur, lenBuf, bytes]);
  }
  return { hash: cur, units: unitStrs.length, unitStrs };
}

// RequestControls::serialize preserves exact insertion order! (canonical.rs lines 714-797)
export function computeControlsHashes(aiReq) {
  const entries = [];
  entries.push(`"model":${JSON.stringify(aiReq.model)}`);
  entries.push(`"instructions":${aiReq.instructions != null ? JSON.stringify(aiReq.instructions) : 'null'}`);
  if (aiReq.tools && aiReq.tools.length > 0) {
    // Struct Tool { name, description, parameters, strict, defer_loading? } preserves field declaration order!
    const toolsStr = aiReq.tools.map((t) => {
      const fields = [
        `"name":${JSON.stringify(t.name)}`,
        `"description":${t.description != null ? JSON.stringify(t.description) : 'null'}`,
        `"parameters":${serializeValueSorted(t.parameters)}`,
        `"strict":${t.strict != null ? JSON.stringify(t.strict) : 'null'}`,
      ];
      if (t.defer_loading != null) fields.push(`"defer_loading":${JSON.stringify(t.defer_loading)}`);
      return `{${fields.join(',')}}`;
    });
    entries.push(`"tools":[${toolsStr.join(',')}]`);
  } else {
    entries.push(`"tools":null`);
  }
  entries.push(`"tool_choice":${aiReq.tool_choice != null ? serializeValueSorted(aiReq.tool_choice) : 'null'}`);
  entries.push(`"parallel_tool_calls":${aiReq.parallel_tool_calls != null ? JSON.stringify(aiReq.parallel_tool_calls) : 'null'}`);

  // ReasoningConfig struct serialization
  const rFields = [];
  if (aiReq.reasoning?.level != null) {
    rFields.push(`"level":${JSON.stringify(aiReq.reasoning.level)}`);
  } else {
    rFields.push(`"level":null`);
  }
  rFields.push(`"budget_tokens":null`);
  rFields.push(`"include_thoughts":null`);
  entries.push(`"reasoning":{${rFields.join(',')}}`);
  entries.push(`"response_format":${aiReq.response_format != null ? serializeValueSorted(aiReq.response_format) : 'null'}`);

  const g = aiReq.generation || {};
  if (g.temperature !== undefined) entries.push(`"temperature":${JSON.stringify(g.temperature)}`);
  if (g.top_p !== undefined) entries.push(`"top_p":${JSON.stringify(g.top_p)}`);
  if (g.seed !== undefined) entries.push(`"seed":${JSON.stringify(g.seed)}`);
  if (g.stop !== undefined) entries.push(`"stop":${JSON.stringify(g.stop)}`);
  if (g.presence_penalty !== undefined) entries.push(`"presence_penalty":${JSON.stringify(g.presence_penalty)}`);
  if (g.frequency_penalty !== undefined) entries.push(`"frequency_penalty":${JSON.stringify(g.frequency_penalty)}`);

  const jsonStr = `{${entries.join(',')}}`;
  const controlsHash = sha256Buffers([Buffer.from(jsonStr, 'utf8')]);
  const admissionControlsDigest = hashHex(sha256Buffers([CONTROLS_DOMAIN_PREFIX, controlsHash]));
  return {
    controlsJson: jsonStr,
    controlsFingerprint: hashHex(controlsHash),
    admissionControlsDigest,
  };
}
