// Embedded Pi extension bridging official `pi --mode rpc` to agy-acp-gateway.
// Never reads or touches auth.json; communicates only with the loopback gateway
// control endpoint authenticated by a per-worker ephemeral random token.
export default async function (pi) {
  const controlUrl = process.env.PI_BRIDGE_CONTROL_URL || "";
  const token = process.env.PI_BRIDGE_TOKEN || "";
  if (!controlUrl || !token) {
    throw new Error("PI_BRIDGE_CONTROL_URL and PI_BRIDGE_TOKEN are required");
  }

  let injectedPrefix = null;

  async function callControl(path, payload, signal) {
    const res = await fetch(`${controlUrl}${path}`, {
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
    } else if (cfg?.resetSession) {
      injectedPrefix = null;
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
  });
}
