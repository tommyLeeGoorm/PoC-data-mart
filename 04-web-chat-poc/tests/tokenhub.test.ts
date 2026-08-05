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
    expect(result).toEqual({ role: "assistant", content: "hello" });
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
