const PORT = parseInt(Deno.env.get("PORT") || "3000");
const TARGET_API = "https://xiamenlabs.com/api/chat/";

// Process SSE stream and extract content with reasoning tags
async function processStream(response: Response, model: string): Promise<{ content: string; id: string; created: number }> {
  const reader = response.body!.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  let isInReasoning = false;
  let hasSeenReasoning = false;
  let fullContent = "";
  let responseId = "";
  let created = Math.floor(Date.now() / 1000);

  while (true) {
    const { done, value } = await reader.read();
    if (done) break;

    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split("\n");
    buffer = lines.pop() || "";

    for (const line of lines) {
      if (!line.trim() || line === ": connected") continue;

      if (line.startsWith("data: ")) {
        const data = line.slice(6);
        if (data === "[DONE]") continue;

        try {
          const parsed = JSON.parse(data);
          if (!responseId) responseId = parsed.id;
          if (parsed.created) created = parsed.created;

          const choice = parsed.choices?.[0];
          if (!choice) continue;

          const delta = choice.delta || {};

          if (delta.reasoning !== undefined) {
            if (!hasSeenReasoning) {
              fullContent += "<think>";
              hasSeenReasoning = true;
              isInReasoning = true;
            }
            fullContent += delta.reasoning;
          } else if (delta.content !== undefined) {
            if (isInReasoning) {
              fullContent += "</think>";
              isInReasoning = false;
            }
            fullContent += delta.content;
          }
        } catch (_e) {
          // ignore parse errors
        }
      }
    }
  }

  return { content: fullContent, id: responseId, created };
}

async function handleChatCompletions(req: Request): Promise<Response> {
  try {
    const body = await req.json();
    const { model, messages, stream = true, ...otherParams } = body;

    // Transform request to target API format (always stream from target)
    const targetRequest = {
      model: "x",
      messages,
      stream: true,
      ...otherParams,
    };

    const response = await fetch(TARGET_API, {
      method: "POST",
      headers: {
        "accept": "*/*",
        "accept-language": "zh-CN,zh;q=0.9,en;q=0.8,zh-TW;q=0.7",
        "content-type": "application/json",
        "priority": "u=1, i",
        "sec-ch-ua": '"Microsoft Edge";v="143", "Chromium";v="143", "Not A(Brand";v="24"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "Referer": "https://xiamenlabs.com/",
      },
      body: JSON.stringify(targetRequest),
    });

    if (!response.ok) {
      return new Response(
        JSON.stringify({ error: "Target API request failed" }),
        { status: response.status, headers: { "Content-Type": "application/json" } }
      );
    }

    // Non-streaming: collect all content and return as single response
    if (!stream) {
      const { content, id, created } = await processStream(response, model);
      const result = {
        id: id || `chatcmpl-${Date.now()}`,
        object: "chat.completion",
        created,
        model: model || "gemini-3-pro",
        choices: [{
          index: 0,
          message: { role: "assistant", content },
          finish_reason: "stop",
        }],
        usage: { prompt_tokens: 0, completion_tokens: 0, total_tokens: 0 },
      };
      return new Response(JSON.stringify(result), {
        headers: { "Content-Type": "application/json" },
      });
    }

    // Streaming: forward as SSE
    const { readable, writable } = new TransformStream();
    const writer = writable.getWriter();
    const encoder = new TextEncoder();

    (async () => {
      try {
        const reader = response.body!.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let isInReasoning = false;
        let hasSeenReasoning = false;

        while (true) {
          const { done, value } = await reader.read();
          if (done) break;

          buffer += decoder.decode(value, { stream: true });
          const lines = buffer.split("\n");
          buffer = lines.pop() || "";

          for (const line of lines) {
            if (!line.trim() || line === ": connected") continue;

            if (line.startsWith("data: ")) {
              const data = line.slice(6);

              if (data === "[DONE]") {
                await writer.write(encoder.encode("data: [DONE]\n\n"));
                continue;
              }

              try {
                const parsed = JSON.parse(data);
                const choice = parsed.choices?.[0];
                if (!choice) continue;

                const delta = choice.delta || {};
                let content = "";

                if (delta.reasoning !== undefined) {
                  if (!hasSeenReasoning) {
                    content = "<think>";
                    hasSeenReasoning = true;
                    isInReasoning = true;
                  }
                  content += delta.reasoning;
                } else if (delta.content !== undefined) {
                  if (isInReasoning) {
                    content = "</think>";
                    isInReasoning = false;
                  }
                  content += delta.content;
                } else if (isInReasoning && Object.keys(delta).length === 0) {
                  continue;
                }

                if (content) {
                  const openaiChunk = {
                    id: parsed.id,
                    object: "chat.completion.chunk",
                    created: parsed.created,
                    model: model || "gemini-3-pro",
                    choices: [{
                      index: 0,
                      delta: { content },
                      finish_reason: choice.finish_reason,
                    }],
                  };
                  await writer.write(encoder.encode(`data: ${JSON.stringify(openaiChunk)}\n\n`));
                }
              } catch (_e) {
                // ignore parse errors
              }
            }
          }
        }
      } catch (error) {
        console.error("Stream processing error:", error);
      } finally {
        await writer.close();
      }
    })();

    return new Response(readable, {
      headers: {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
      },
    });
  } catch (error) {
    console.error("Proxy error:", error);
    return new Response(
      JSON.stringify({ error: "Proxy error", message: (error as Error).message }),
      { status: 500, headers: { "Content-Type": "application/json" } }
    );
  }
}

async function handler(req: Request): Promise<Response> {
  const url = new URL(req.url);

  // Root endpoint - return JSON info
  if (url.pathname === "/" && req.method === "GET") {
    return new Response(
      JSON.stringify({
        name: "UNITY Proxy for Xiamen Labs",
        version: "1.0.0",
        endpoints: {
          chat: "/v1/chat/completions"
        }
      }),
      { headers: { "Content-Type": "application/json" } }
    );
  }

  // Chat completions endpoint
  if (url.pathname === "/v1/chat/completions" && req.method === "POST") {
    return await handleChatCompletions(req);
  }

  // 404 for other routes
  return new Response(
    JSON.stringify({ error: "Not Found" }),
    { status: 404, headers: { "Content-Type": "application/json" } }
  );
}

console.log(`UNITY Proxy running on http://localhost:${PORT}`);
console.log(`   Info: http://localhost:${PORT}/`);
console.log(`   Endpoint: http://localhost:${PORT}/v1/chat/completions`);

Deno.serve({ port: PORT }, handler);
