import { describe, expect, it, vi } from "vitest";
import { chatCompletion, type ChatMessage } from "../src/tokenhub.js";
import type { AppConfig } from "../src/config.js";

const cfg: AppConfig = {
  port: 3000,
  keycloakBaseUrl: "http://localhost:8082",
  keycloakRealm: "mart-poc",
  webChatClientId: "web-chat",
  redirectUri: "http://localhost:3000/callback",
  mcpServerUrl: "http://127.0.0.1:8090/mcp",
  tokenhubBaseUrl: "https://tokenhub.example.internal",
  tokenhubClientId: "test-client-id",
  tokenhubModel: "claude-sonnet-5",
  sessionCookieName: "session_id",
};

describe("chatCompletion", () => {
  it("posts messages+tools to TokenHub with x-client-id auth and returns the message", async () => {
    let capturedUrl = "";
    let capturedInit: RequestInit | undefined;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        capturedUrl = url;
        capturedInit = init;
        return new Response(
          JSON.stringify({
            choices: [{ message: { role: "assistant", content: "hello" } }],
          }),
          { status: 200 }
        );
      })
    );

    const messages: ChatMessage[] = [{ role: "user", content: "hi" }];
    const result = await chatCompletion(cfg, messages, []);

    expect(capturedUrl).toBe("https://tokenhub.example.internal/v1/common/chat/completions");
    expect(capturedInit?.headers).toMatchObject({ "x-client-id": "test-client-id" });
    const body = JSON.parse(capturedInit!.body as string);
    expect(body.model).toBe("claude-sonnet-5");
    expect(body.messages).toEqual(messages);
    expect(body.tools).toBeUndefined();
    expect(body.tool_choice).toBeUndefined();
    expect(result).toEqual({ role: "assistant", content: "hello" });
  });

  it("sends tools and tool_choice when tools array is non-empty", async () => {
    let capturedInit: RequestInit | undefined;
    vi.stubGlobal(
      "fetch",
      vi.fn(async (_url: string, init?: RequestInit) => {
        capturedInit = init;
        return new Response(
          JSON.stringify({
            choices: [{ message: { role: "assistant", content: "processed" } }],
          }),
          { status: 200 }
        );
      })
    );

    const messages: ChatMessage[] = [{ role: "user", content: "call a function" }];
    const tools = [
      {
        type: "function" as const,
        function: {
          name: "test_function",
          description: "A test function",
          parameters: { type: "object", properties: {} },
        },
      },
    ];
    const result = await chatCompletion(cfg, messages, tools);

    const body = JSON.parse(capturedInit!.body as string);
    expect(body.tools).toEqual(tools);
    expect(body.tool_choice).toBe("auto");
    expect(result).toEqual({ role: "assistant", content: "processed" });
  });

  it("throws when TokenHub responds with empty choices array", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () =>
        new Response(JSON.stringify({ choices: [] }), { status: 200 })
      )
    );
    await expect(chatCompletion(cfg, [{ role: "user", content: "hi" }], [])).rejects.toThrow(
      /Invalid TokenHub response: missing choices\[0\]\.message/
    );
  });

  it("throws with status text when TokenHub responds with an error", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response("bad gateway", { status: 502 }))
    );
    await expect(chatCompletion(cfg, [{ role: "user", content: "hi" }], [])).rejects.toThrow(
      /502/
    );
  });
});
