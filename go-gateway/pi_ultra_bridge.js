// Embedded Pi extension bridging official `pi --mode rpc` to agy-acp-gateway.
// Never reads or touches auth.json; communicates only with the loopback gateway
// control endpoint authenticated by a per-worker ephemeral random token.

const INTERACTIONS_URL_RE = /\/interactions:createPerUserQuota(?:\?|$)/;
const SKIP_THOUGHT_SIGNATURE = "skip_thought_signature_validator";

function sanitizeSurrogates(text) {
  if (typeof text !== "string" || text.length === 0) return "";
  let out = "";
  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      if (i + 1 < text.length) {
        const next = text.charCodeAt(i + 1);
        if (next >= 0xdc00 && next <= 0xdfff) {
          out += text[i] + text[i + 1];
          i++;
          continue;
        }
      }
      continue;
    }
    if (code >= 0xdc00 && code <= 0xdfff) {
      continue;
    }
    out += text[i];
  }
  return out;
}

function valuesEqual(left, right) {
  if (Object.is(left, right)) return true;
  if (typeof left !== "object" || left === null || typeof right !== "object" || right === null) {
    return false;
  }
  if (Array.isArray(left) || Array.isArray(right)) {
    if (!Array.isArray(left) || !Array.isArray(right) || left.length !== right.length) return false;
    for (let i = 0; i < left.length; i++) {
      if (!valuesEqual(left[i], right[i])) return false;
    }
    return true;
  }
  const leftKeys = Object.keys(left).filter((k) => left[k] !== undefined);
  const rightKeys = Object.keys(right).filter((k) => right[k] !== undefined);
  if (leftKeys.length !== rightKeys.length) return false;
  for (const key of leftKeys) {
    if (!Object.hasOwn(right, key) || !valuesEqual(left[key], right[key])) return false;
  }
  return true;
}

function prefixStepsMatch(prefix, candidate) {
  if (!Array.isArray(prefix) || !Array.isArray(candidate) || candidate.length <= prefix.length) {
    return false;
  }
  for (let i = 0; i < prefix.length; i++) {
    if (!valuesEqual(prefix[i], candidate[i])) return false;
  }
  return true;
}

function parseToolArgsJson(raw) {
  if (typeof raw !== "string" || !raw.trim()) return {};
  try {
    const parsed = JSON.parse(raw);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) return parsed;
  } catch {
    // Fall back to empty object on partial/invalid JSON, matching pi's parseToolCallArguments.
  }
  return {};
}

function blocksToReplySteps(blocks) {
  const steps = [];
  let signed = false;
  for (const block of blocks) {
    if (block.type === "thinking") {
      signed ||= Boolean(block.thinkingSignature);
      const step = { type: "thought" };
      if (block.thinkingSignature) step.signature = block.thinkingSignature;
      if (block.thinking && block.thinking.trim()) {
        step.summary = [{ type: "text", text: sanitizeSurrogates(block.thinking) }];
      }
      steps.push(step);
    } else if (block.type === "text") {
      if (!block.text) continue;
      const textPart = { type: "text", text: sanitizeSurrogates(block.text) };
      const prev = steps.length > 0 ? steps[steps.length - 1] : null;
      if (prev && prev.type === "model_output") {
        prev.content = [...(prev.content ?? []), textPart];
      } else {
        steps.push({ type: "model_output", content: [textPart] });
      }
    } else if (block.type === "toolCall") {
      if (!signed) {
        steps.push({ type: "thought", signature: SKIP_THOUGHT_SIGNATURE });
        signed = true;
      }
      steps.push({
        type: "function_call",
        id: block.id,
        name: block.name,
        arguments: block.arguments ?? {},
      });
    }
  }
  return steps;
}

function createSseInteractionTracker(onCompleted, onError) {
  const decoder = new TextDecoder("utf-8");
  let lineBuf = "";
  let dataLines = [];
  const blocks = [];
  const openByIndex = new Map();
  const toolArgRaw = new Map();

  function handleEvent(ev) {
    if (!ev || typeof ev !== "object") return;
    switch (ev.event_type) {
      case "step.start": {
        const step = ev.step;
        if (!step || typeof step !== "object") return;
        if (step.type === "thought") {
          const blk = { type: "thinking", thinking: "" };
          if (step.signature) blk.thinkingSignature = step.signature;
          blocks.push(blk);
          openByIndex.set(ev.index, blocks.length - 1);
        } else if (step.type === "model_output") {
          blocks.push({ type: "text", text: "" });
          openByIndex.set(ev.index, blocks.length - 1);
        } else if (step.type === "function_call") {
          const initArgs =
            step.arguments && typeof step.arguments === "object" && !Array.isArray(step.arguments)
              ? step.arguments
              : {};
          blocks.push({ type: "toolCall", id: step.id, name: step.name, arguments: initArgs });
          openByIndex.set(ev.index, blocks.length - 1);
          toolArgRaw.set(ev.index, "");
        }
        break;
      }
      case "step.delta": {
        const idx = openByIndex.get(ev.index);
        if (idx === undefined) return;
        const blk = blocks[idx];
        const delta = ev.delta;
        if (!blk || !delta || typeof delta !== "object") return;
        if (delta.type === "text" && blk.type === "text" && typeof delta.text === "string") {
          blk.text += delta.text;
        } else if (delta.type === "thought_summary" && blk.type === "thinking") {
          const t = delta.content?.type === "text" ? delta.content.text : "";
          if (t) blk.thinking += t;
        } else if (delta.type === "thought_signature" && blk.type === "thinking") {
          blk.thinkingSignature = (blk.thinkingSignature ?? "") + (delta.signature ?? "");
        } else if (delta.type === "arguments_delta" && blk.type === "toolCall") {
          if (typeof delta.arguments === "string") {
            toolArgRaw.set(ev.index, (toolArgRaw.get(ev.index) ?? "") + delta.arguments);
          }
        }
        break;
      }
      case "step.stop": {
        const idx = openByIndex.get(ev.index);
        if (idx === undefined) return;
        openByIndex.delete(ev.index);
        const blk = blocks[idx];
        if (blk && blk.type === "toolCall") {
          const raw = toolArgRaw.get(ev.index) ?? "";
          toolArgRaw.delete(ev.index);
          if (raw.length > 0) {
            blk.arguments = parseToolArgsJson(raw);
          }
        }
        break;
      }
      case "interaction.completed": {
        const interaction = ev.interaction;
        if (!interaction || typeof interaction !== "object") return;
        const status = interaction.status;
        const id = typeof interaction.id === "string" ? interaction.id : "";
        if (id && (status === "completed" || status === "requires_action")) {
          onCompleted(id, blocksToReplySteps(blocks));
        }
        break;
      }
      case "error": {
        if (onError) onError();
        break;
      }
    }
  }

  function dispatchEvent() {
    if (dataLines.length === 0) return;
    const raw = dataLines.join("\n").trim();
    dataLines = [];
    if (!raw || raw === "[DONE]") return;
    try {
      handleEvent(JSON.parse(raw));
    } catch {
      // Ignore malformed JSON frames; upstream parser handles errors.
    }
  }

  function processLine(line) {
    if (line === "") {
      dispatchEvent();
      return;
    }
    if (line.startsWith("data:")) {
      dataLines.push(line[5] === " " ? line.slice(6) : line.slice(5));
    }
  }

  return {
    push(chunk) {
      try {
        const text = decoder.decode(chunk, { stream: true });
        if (!text) return;
        lineBuf += text;
        let nl;
        while ((nl = lineBuf.indexOf("\n")) !== -1) {
          let line = lineBuf.slice(0, nl);
          lineBuf = lineBuf.slice(nl + 1);
          if (line.endsWith("\r")) line = line.slice(0, -1);
          processLine(line);
        }
      } catch {
        // Never disrupt downstream SSE consumption.
      }
    },
    flush() {
      try {
        const tail = decoder.decode();
        if (tail) lineBuf += tail;
        if (lineBuf.length > 0) {
          let line = lineBuf;
          lineBuf = "";
          if (line.endsWith("\r")) line = line.slice(0, -1);
          processLine(line);
        }
        dispatchEvent();
      } catch {
        // Ignore flush parse errors.
      }
    },
  };
}

function extractRequestUrl(input) {
  if (typeof input === "string") return input;
  if (input instanceof URL) return input.toString();
  if (input && typeof input.url === "string") return input.url;
  return "";
}

/**
 * Wraps `fetch` to add Google Interactions server-side continuation (`store: true` +
 * `previous_interaction_id` + incremental `input` delta) for stateless pi 1.10.x requests.
 * Automatically no-ops when disabled or when upstream pi already sends `store: true` /
 * `previous_interaction_id` natively.
 */
export function createInteractionsContinuationFetch(origFetch, options = {}) {
  const isEnabled =
    typeof options.isEnabled === "function"
      ? options.isEnabled
      : () => {
          const v = String(process.env.AGY_PI_INTERACTION_CONTINUATION ?? "1").trim().toLowerCase();
          return v !== "0" && v !== "false" && v !== "off" && v !== "no";
        };

  let contState = null;

  function reset() {
    contState = null;
  }

  function getState() {
    return contState;
  }

  function wrapSseResponse(res, urlKey, model, fullInput) {
    if (!res.ok || !res.body) return res;
    const tracker = createSseInteractionTracker(
      (interactionId, replySteps) => {
        contState = {
          urlKey,
          model,
          interactionId,
          fullSteps: fullInput.concat(replySteps),
        };
      },
      () => {
        contState = null;
      },
    );
    const tapped = res.body.pipeThrough(
      new TransformStream({
        transform(chunk, controller) {
          controller.enqueue(chunk);
          tracker.push(chunk);
        },
        flush() {
          tracker.flush();
        },
      }),
    );
    return new Response(tapped, {
      status: res.status,
      statusText: res.statusText,
      headers: res.headers,
    });
  }

  async function wrappedFetch(input, init) {
    if (!isEnabled()) {
      return origFetch(input, init);
    }
    const urlStr = extractRequestUrl(input);
    const method = String((init && init.method) || (input && input.method) || "GET").toUpperCase();
    if (method !== "POST" || !INTERACTIONS_URL_RE.test(urlStr) || !init || typeof init.body !== "string") {
      return origFetch(input, init);
    }

    let reqBody;
    try {
      reqBody = JSON.parse(init.body);
    } catch {
      return origFetch(input, init);
    }
    if (
      !reqBody ||
      typeof reqBody !== "object" ||
      Array.isArray(reqBody) ||
      reqBody.store !== false ||
      reqBody.previous_interaction_id !== undefined ||
      typeof reqBody.model !== "string" ||
      !Array.isArray(reqBody.input) ||
      reqBody.input.length === 0
    ) {
      // Forward-compatible auto-noop: if upstream pi sends store=true or previous_interaction_id natively, pass through.
      return origFetch(input, init);
    }

    const urlKey = urlStr.split("?")[0];
    const fullInput = reqBody.input;
    let continued = false;
    let wireBody;

    if (
      contState &&
      contState.urlKey === urlKey &&
      contState.model === reqBody.model &&
      contState.interactionId &&
      prefixStepsMatch(contState.fullSteps, fullInput)
    ) {
      const delta = fullInput.slice(contState.fullSteps.length);
      const firstDelta = delta[0];
      if (firstDelta && (firstDelta.type === "user_input" || firstDelta.type === "function_result")) {
        continued = true;
        wireBody = {
          ...reqBody,
          store: true,
          input: delta,
          previous_interaction_id: contState.interactionId,
        };
      }
    }

    if (!wireBody) {
      wireBody = {
        ...reqBody,
        store: true,
      };
    }

    let res = await origFetch(input, { ...init, body: JSON.stringify(wireBody) });

    if (continued && (res.status === 400 || res.status === 404 || res.status === 410)) {
      contState = null;
      if (res.body) {
        await res.body.cancel().catch(() => {});
      }
      if (!init.signal?.aborted) {
        const fallbackBody = { ...reqBody, store: true };
        res = await origFetch(input, { ...init, body: JSON.stringify(fallbackBody) });
      }
    }

    return wrapSseResponse(res, urlKey, reqBody.model, fullInput);
  }

  return { fetch: wrappedFetch, reset, getState };
}

export default async function (pi) {
  const controlUrl = process.env.PI_BRIDGE_CONTROL_URL || "";
  const token = process.env.PI_BRIDGE_TOKEN || "";
  if (!controlUrl || !token) {
    throw new Error("PI_BRIDGE_CONTROL_URL and PI_BRIDGE_TOKEN are required");
  }

  const origFetch = globalThis.fetch.bind(globalThis);
  const continuation = createInteractionsContinuationFetch(origFetch);
  globalThis.fetch = continuation.fetch;

  let injectedPrefix = null;

  async function callControl(path, payload, signal) {
    const res = await origFetch(`${controlUrl}${path}`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "X-Bridge-Token": token,
      },
      body: JSON.stringify(payload),
      signal,
    });
    if (!res.ok) {
      const txt = await res.text().catch(() => "");
      throw new Error(`pi-bridge ${path} HTTP ${res.status}: ${txt.slice(0, 300)}`);
    }
    return res.json();
  }

  function syncDynamicTools(tools) {
    const names = [];
    if (Array.isArray(tools)) {
      for (const t of tools) {
        if (!t || typeof t.name !== "string" || !t.name.trim()) continue;
        const toolName = t.name.trim();
        const paramsSchema =
          t.parameters && typeof t.parameters === "object" && !Array.isArray(t.parameters)
            ? t.parameters
            : { type: "object", properties: {} };
        names.push(toolName);
        pi.registerTool({
          name: toolName,
          label: toolName,
          description: typeof t.description === "string" ? t.description : "",
          parameters: paramsSchema,
          async execute(toolCallId, params, signal) {
            const out = await callControl(
              "/tool-park",
              {
                toolCallId,
                toolName,
                args: params ?? {},
              },
              signal,
            );
            if (out && out.isError) {
              const errMsg =
                typeof out.text === "string" && out.text.trim() !== ""
                  ? out.text
                  : "Tool execution returned an error";
              throw new Error(errMsg);
            }
            const content =
              out && Array.isArray(out.content) && out.content.length > 0
                ? out.content
                : [{ type: "text", text: String(out?.text ?? "") }];
            return { content, details: {} };
          },
        });
      }
    }
    pi.setActiveTools(names);
  }

  pi.on("before_agent_start", async (event, ctx) => {
    const cfg = await callControl("/turn-config", { phase: "turn" }, ctx?.signal);
    syncDynamicTools(cfg?.tools);
    if (Array.isArray(cfg?.injectMessages) && cfg.injectMessages.length > 0) {
      injectedPrefix = cfg.injectMessages;
      continuation.reset();
    } else if (cfg?.resetSession) {
      injectedPrefix = null;
      continuation.reset();
    }
    if (typeof cfg?.systemPrompt === "string") {
      return { systemPrompt: cfg.systemPrompt };
    }
  });

  pi.on("context", async (event) => {
    if (injectedPrefix !== null) {
      // Preserve injected history across BOTH multi-step tool loops AND subsequent
      // warm_reuse turns in the same pi session until resetSession/new_session clears it:
      // replace only the synthetic initial prompt (index 0) and keep all appended
      // assistant/toolResult/user messages generated during this session.
      const tail = Array.isArray(event?.messages) && event.messages.length > 1
        ? event.messages.slice(1)
        : [];
      return { messages: injectedPrefix.concat(tail) };
    }
  });

  pi.on("session_switch", () => {
    injectedPrefix = null;
    continuation.reset();
  });
}
