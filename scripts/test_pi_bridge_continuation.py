import pathlib
import shutil
import subprocess
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BRIDGE_JS = REPO_ROOT / "go-gateway" / "pi_ultra_bridge.js"

NODE_TEST_SCRIPT = r"""
import assert from "node:assert/strict";
import { pathToFileURL } from "node:url";

const bridgePath = process.argv[1];
const mod = await import(pathToFileURL(bridgePath).href);
assert.equal(typeof mod.createInteractionsContinuationFetch, "function");
assert.equal(typeof mod.default, "function");

const URL_CREATE = "https://generativelanguage.googleapis.com/v1beta/interactions:createPerUserQuota?alt=sse";
const SKIP_SIG = "skip_thought_signature_validator";

function sseResponse(events, { status = 200, splitBytes = 0 } = {}) {
  const raw = events.map((ev) => `data: ${JSON.stringify(ev)}\n\n`).join("");
  const bytes = new TextEncoder().encode(raw);
  const stream = new ReadableStream({
    start(controller) {
      if (splitBytes > 0) {
        for (let i = 0; i < bytes.length; i += splitBytes) {
          controller.enqueue(bytes.subarray(i, i + splitBytes));
        }
      } else {
        controller.enqueue(bytes);
      }
      controller.close();
    },
  });
  return new Response(stream, {
    status,
    headers: { "content-type": "text/event-stream" },
  });
}

async function drainText(res) {
  return res.text();
}

// 1-3: Turn 1 (tool call) -> Turn 2 (tool result continuation, key-order-independent) -> Turn 3 (user continuation)
{
  const seen = [];
  let seq = 0;
  const mockFetch = async (url, init) => {
    seen.push({ url, body: JSON.parse(init.body) });
    seq += 1;
    if (seq === 1) {
      return sseResponse([
        { event_type: "step.start", index: 0, step: { type: "thought", signature: "sig_a" } },
        { event_type: "step.delta", index: 0, delta: { type: "thought_signature", signature: "_b" } },
        { event_type: "step.delta", index: 0, delta: { type: "thought_summary", content: { type: "text", text: "检查文件" } } },
        { event_type: "step.stop", index: 0 },
        { event_type: "step.start", index: 1, step: { type: "function_call", id: "call_1", name: "Read" } },
        { event_type: "step.delta", index: 1, delta: { type: "arguments_delta", arguments: '{"path":"a.go",' } },
        { event_type: "step.delta", index: 1, delta: { type: "arguments_delta", arguments: '"limit":10}' } },
        { event_type: "step.stop", index: 1 },
        { event_type: "interaction.completed", interaction: { id: "int_1", status: "requires_action" } },
      ], { splitBytes: 7 }); // Split mid-UTF-8 multibyte Chinese characters & SSE boundaries!
    }
    if (seq === 2) {
      return sseResponse([
        { event_type: "step.start", index: 0, step: { type: "model_output" } },
        { event_type: "step.delta", index: 0, delta: { type: "text", text: "你好" } },
        { event_type: "step.stop", index: 0 },
        { event_type: "step.start", index: 1, step: { type: "model_output" } },
        { event_type: "step.delta", index: 1, delta: { type: "text", text: "世界" } },
        { event_type: "step.stop", index: 1 },
        { event_type: "interaction.completed", interaction: { id: "int_2", status: "completed" } },
      ], { splitBytes: 5 });
    }
    return sseResponse([
      { event_type: "step.start", index: 0, step: { type: "model_output" } },
      { event_type: "step.delta", index: 0, delta: { type: "text", text: "done" } },
      { event_type: "step.stop", index: 0 },
      { event_type: "interaction.completed", interaction: { id: "int_3", status: "completed" } },
    ]);
  };

  const c = mod.createInteractionsContinuationFetch(mockFetch, { isEnabled: () => true });
  const baseMeta = {
    model: "gemini-helium",
    store: false,
    stream: true,
    system_instruction: "be concise",
    tools: [{ type: "function", name: "Read", description: "read", parameters: { type: "object" } }],
    generation_config: { thinking_level: "medium", thinking_summaries: "auto" },
  };

  const user1 = { type: "user_input", content: [{ type: "text", text: "read a.go" }] };
  const r1 = await c.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ ...baseMeta, input: [user1] }) });
  const txt1 = await drainText(r1);
  assert.ok(txt1.includes("检查文件"), "downstream SSE must preserve split UTF-8 bytes intact");
  assert.equal(seen[0].body.store, true);
  assert.equal(seen[0].body.previous_interaction_id, undefined);
  assert.deepEqual(seen[0].body.input, [user1]);

  // Turn 2: replayed prefix uses reversed key order in arguments ({ limit: 10, path: "a.go" }).
  const thought1 = { type: "thought", signature: "sig_a_b", summary: [{ type: "text", text: "检查文件" }] };
  const call1 = { type: "function_call", id: "call_1", name: "Read", arguments: { limit: 10, path: "a.go" } };
  const res1 = { type: "function_result", call_id: "call_1", name: "Read", result: "package main" };
  const r2 = await c.fetch(URL_CREATE, {
    method: "POST",
    body: JSON.stringify({ ...baseMeta, input: [user1, thought1, call1, res1] }),
  });
  await drainText(r2);
  assert.equal(seen[1].body.store, true);
  assert.equal(seen[1].body.previous_interaction_id, "int_1");
  assert.deepEqual(seen[1].body.input, [res1]);
  assert.equal(seen[1].body.system_instruction, "be concise");
  assert.equal(seen[1].body.tools.length, 1);

  // Turn 3: consecutive model_output blocks merged identically to pi's convertMessages.
  const mergedReply = { type: "model_output", content: [{ type: "text", text: "你好" }, { type: "text", text: "世界" }] };
  const user2 = { type: "user_input", content: [{ type: "text", text: "next question" }] };
  const r3 = await c.fetch(URL_CREATE, {
    method: "POST",
    body: JSON.stringify({ ...baseMeta, input: [user1, thought1, call1, res1, mergedReply, user2] }),
  });
  await drainText(r3);
  assert.equal(seen[2].body.store, true);
  assert.equal(seen[2].body.previous_interaction_id, "int_2");
  assert.deepEqual(seen[2].body.input, [user2]);
}

// 4: Unsigned function_call inserts SKIP_THOUGHT_SIGNATURE sentinel matching convertMessages.
{
  const seen = [];
  let seq = 0;
  const mockFetch = async (_url, init) => {
    seen.push(JSON.parse(init.body));
    seq += 1;
    if (seq === 1) {
      return sseResponse([
        { event_type: "step.start", index: 0, step: { type: "function_call", id: "call_u", name: "Bash" } },
        { event_type: "step.delta", index: 0, delta: { type: "arguments_delta", arguments: '{"cmd":"ls"}' } },
        { event_type: "step.stop", index: 0 },
        { event_type: "interaction.completed", interaction: { id: "int_u1", status: "requires_action" } },
      ]);
    }
    return sseResponse([
      { event_type: "interaction.completed", interaction: { id: "int_u2", status: "completed" } },
    ]);
  };
  const c = mod.createInteractionsContinuationFetch(mockFetch, { isEnabled: () => true });
  const u = { type: "user_input", content: [{ type: "text", text: "run ls" }] };
  await drainText(await c.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-4-neon", store: false, stream: true, input: [u] }) }));
  const sentinel = { type: "thought", signature: SKIP_SIG };
  const fc = { type: "function_call", id: "call_u", name: "Bash", arguments: { cmd: "ls" } };
  const fr = { type: "function_result", call_id: "call_u", name: "Bash", result: "ok" };
  await drainText(await c.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-4-neon", store: false, stream: true, input: [u, sentinel, fc, fr] }) }));
  assert.equal(seen[1].previous_interaction_id, "int_u1");
  assert.deepEqual(seen[1].input, [fr]);
}

// 5: 404 / 410 / 400 on continued turn triggers single full-input fallback retry and re-seeds state.
for (const failStatus of [400, 404, 410]) {
  const seen = [];
  let seq = 0;
  const mockFetch = async (_url, init) => {
    seen.push(JSON.parse(init.body));
    seq += 1;
    if (seq === 1) {
      return sseResponse([
        { event_type: "step.start", index: 0, step: { type: "model_output" } },
        { event_type: "step.delta", index: 0, delta: { type: "text", text: "a1" } },
        { event_type: "step.stop", index: 0 },
        { event_type: "interaction.completed", interaction: { id: "int_old", status: "completed" } },
      ]);
    }
    if (seq === 2) {
      return new Response(JSON.stringify({ error: { message: "interaction expired" } }), { status: failStatus });
    }
    return sseResponse([
      { event_type: "step.start", index: 0, step: { type: "model_output" } },
      { event_type: "step.delta", index: 0, delta: { type: "text", text: "a2" } },
      { event_type: "step.stop", index: 0 },
      { event_type: "interaction.completed", interaction: { id: "int_fresh", status: "completed" } },
    ]);
  };
  const c = mod.createInteractionsContinuationFetch(mockFetch, { isEnabled: () => true });
  const u1 = { type: "user_input", content: [{ type: "text", text: "hi" }] };
  const a1 = { type: "model_output", content: [{ type: "text", text: "a1" }] };
  const u2 = { type: "user_input", content: [{ type: "text", text: "again" }] };
  await drainText(await c.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-4-carbon", store: false, stream: true, input: [u1] }) }));
  const r2 = await c.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-4-carbon", store: false, stream: true, input: [u1, a1, u2] }) });
  assert.equal(r2.status, 200);
  await drainText(r2);
  assert.equal(seen.length, 3);
  assert.equal(seen[1].previous_interaction_id, "int_old");
  assert.deepEqual(seen[1].input, [u2]);
  assert.equal(seen[2].previous_interaction_id, undefined);
  assert.equal(seen[2].store, true);
  assert.deepEqual(seen[2].input, [u1, a1, u2]);
  assert.equal(c.getState().interactionId, "int_fresh");
}

// 6: Prefix mutation, model change, reset(), native store=true passthrough, disabled toggle, and non-matching URLs.
{
  const seen = [];
  const mockFetch = async (url, init) => {
    seen.push({ url, body: init?.body ? JSON.parse(init.body) : null });
    return sseResponse([
      { event_type: "step.start", index: 0, step: { type: "model_output" } },
      { event_type: "step.delta", index: 0, delta: { type: "text", text: "ok" } },
      { event_type: "step.stop", index: 0 },
      { event_type: "interaction.completed", interaction: { id: "int_x", status: "completed" } },
    ]);
  };
  const c = mod.createInteractionsContinuationFetch(mockFetch, { isEnabled: () => true });
  const u1 = { type: "user_input", content: [{ type: "text", text: "first" }] };
  const a1 = { type: "model_output", content: [{ type: "text", text: "ok" }] };
  const u2 = { type: "user_input", content: [{ type: "text", text: "second" }] };

  await drainText(await c.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-helium", store: false, stream: true, input: [u1] }) }));
  // Mutated prefix -> falls back to full input, no previous_interaction_id.
  const mutatedU1 = { type: "user_input", content: [{ type: "text", text: "edited" }] };
  await drainText(await c.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-helium", store: false, stream: true, input: [mutatedU1, a1, u2] }) }));
  assert.equal(seen[1].body.previous_interaction_id, undefined);
  assert.equal(seen[1].body.input.length, 3);

  // reset() clears state.
  c.reset();
  assert.equal(c.getState(), null);

  // Native store:true passes through untouched (auto-noop forward compat).
  const nativeBody = { model: "gemini-helium", store: true, stream: true, input: [u1], previous_interaction_id: "upstream_native" };
  await drainText(await c.fetch(URL_CREATE, { method: "POST", body: JSON.stringify(nativeBody) }));
  assert.deepEqual(seen[2].body, nativeBody);
  assert.equal(c.getState(), null);

  // Non-interactions URL passes through untouched.
  await c.fetch("http://127.0.0.1:9999/internal/pi-bridge/w1/turn-config", { method: "POST", body: JSON.stringify({ phase: "turn" }) });
  assert.deepEqual(seen[3].body, { phase: "turn" });

  // Disabled via toggle passes store:false untouched.
  const off = mod.createInteractionsContinuationFetch(mockFetch, { isEnabled: () => false });
  await drainText(await off.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-helium", store: false, stream: true, input: [u1] }) }));
  assert.equal(seen[4].body.store, false);

  // Default env (AGY_PI_INTERACTION_CONTINUATION unset) MUST default to disabled (store:false).
  const prevEnv = process.env.AGY_PI_INTERACTION_CONTINUATION;
  delete process.env.AGY_PI_INTERACTION_CONTINUATION;
  try {
    const defOff = mod.createInteractionsContinuationFetch(mockFetch);
    await drainText(await defOff.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-helium", store: false, stream: true, input: [u1] }) }));
    assert.equal(seen[5].body.store, false);
    assert.equal(seen[5].body.previous_interaction_id, undefined);
  } finally {
    if (prevEnv === undefined) delete process.env.AGY_PI_INTERACTION_CONTINUATION;
    else process.env.AGY_PI_INTERACTION_CONTINUATION = prevEnv;
  }
}

// 7: Default extension lifecycle hooks reset continuation on session_switch and resetSession/injectMessages.
{
  const prevUrl = process.env.PI_BRIDGE_CONTROL_URL;
  const prevTok = process.env.PI_BRIDGE_TOKEN;
  const prevCont = process.env.AGY_PI_INTERACTION_CONTINUATION;
  const prevFetch = globalThis.fetch;
  try {
    process.env.PI_BRIDGE_CONTROL_URL = "http://127.0.0.1:1/internal/pi-bridge/test";
    process.env.PI_BRIDGE_TOKEN = "tok_test";
    process.env.AGY_PI_INTERACTION_CONTINUATION = "1";

    const upstreamCalls = [];
    let turnCfg = { tools: [], systemPrompt: "sys" };
    globalThis.fetch = async (url, init) => {
      const u = String(url);
      if (u.includes("/turn-config")) {
        return new Response(JSON.stringify(turnCfg), { status: 200, headers: { "content-type": "application/json" } });
      }
      upstreamCalls.push(JSON.parse(init.body));
      return sseResponse([
        { event_type: "step.start", index: 0, step: { type: "model_output" } },
        { event_type: "step.delta", index: 0, delta: { type: "text", text: "r1" } },
        { event_type: "step.stop", index: 0 },
        { event_type: "interaction.completed", interaction: { id: "int_ext_1", status: "completed" } },
      ]);
    };

    const handlers = new Map();
    const fakePi = {
      registerTool() {},
      setActiveTools() {},
      on(name, fn) { handlers.set(name, fn); },
    };
    await mod.default(fakePi);

    const u1 = { type: "user_input", content: [{ type: "text", text: "hi" }] };
    const a1 = { type: "model_output", content: [{ type: "text", text: "r1" }] };
    const u2 = { type: "user_input", content: [{ type: "text", text: "next" }] };

    await drainText(await globalThis.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-helium", store: false, stream: true, input: [u1] }) }));
    // Trigger resetSession via before_agent_start -> next call must NOT carry previous_interaction_id.
    turnCfg = { tools: [], resetSession: true };
    await handlers.get("before_agent_start")({}, {});
    await drainText(await globalThis.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-helium", store: false, stream: true, input: [u1, a1, u2] }) }));
    assert.equal(upstreamCalls[1].previous_interaction_id, undefined);

    // Seed again, then trigger session_switch -> next call must NOT carry previous_interaction_id.
    handlers.get("session_switch")();
    await drainText(await globalThis.fetch(URL_CREATE, { method: "POST", body: JSON.stringify({ model: "gemini-helium", store: false, stream: true, input: [u1, a1, u2] }) }));
    assert.equal(upstreamCalls[2].previous_interaction_id, undefined);
  } finally {
    globalThis.fetch = prevFetch;
    if (prevUrl === undefined) delete process.env.PI_BRIDGE_CONTROL_URL;
    else process.env.PI_BRIDGE_CONTROL_URL = prevUrl;
    if (prevTok === undefined) delete process.env.PI_BRIDGE_TOKEN;
    else process.env.PI_BRIDGE_TOKEN = prevTok;
    if (prevCont === undefined) delete process.env.AGY_PI_INTERACTION_CONTINUATION;
    else process.env.AGY_PI_INTERACTION_CONTINUATION = prevCont;
  }
}

console.log("PASS: pi_ultra_bridge.js interactions continuation tests");
"""


class PiBridgeContinuationTests(unittest.TestCase):
    def test_google_interactions_continuation_shim(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("node binary not available on PATH")
        proc = subprocess.run(
            [node, "--input-type=module", "-e", NODE_TEST_SCRIPT, str(BRIDGE_JS)],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"node test failed (rc={proc.returncode})\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
        )
        self.assertIn("PASS: pi_ultra_bridge.js interactions continuation tests", proc.stdout)


if __name__ == "__main__":
    unittest.main()
