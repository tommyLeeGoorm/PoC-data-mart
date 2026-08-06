import { describe, expect, it, vi, beforeEach } from "vitest";
import { handleChat } from "../src/chatHandler.js";
import type { AppConfig } from "../src/config.js";
import type { StoredSession } from "../src/session.js";

vi.mock("../src/tokenhub.js", () => ({
  chatCompletion: vi.fn(),
}));
vi.mock("../src/mcpBridge.js", () => ({
  getToolsSchema: vi.fn(async () => [
    {
      type: "function",
      function: { name: "query_mart", description: "", parameters: {} },
    },
  ]),
  callMcpTool: vi.fn(),
}));

const { chatCompletion } = await import("../src/tokenhub.js");
const { callMcpTool } = await import("../src/mcpBridge.js");

const cfg = {} as AppConfig;
const session: StoredSession = {
  email: "engineer1@example.com",
  realmRole: "mart-engineer",
  accessToken: "token-abc",
  refreshToken: "refresh-abc",
  accessTokenExpiresAt: Date.now() + 60_000,
};

describe("handleChat", () => {
  beforeEach(() => {
    vi.mocked(chatCompletion).mockReset();
    vi.mocked(callMcpTool).mockReset();
  });

  it("returns the assistant's direct answer when no tool call is needed", async () => {
    vi.mocked(chatCompletion).mockResolvedValueOnce({
      role: "assistant",
      content: "이번 달 매출은 5건입니다.",
    });

    const answer = await handleChat(cfg, session, "session-1", "이번 달 매출 몇 건이야?");

    expect(answer).toBe("이번 달 매출은 5건입니다.");
    expect(callMcpTool).not.toHaveBeenCalled();
  });

  it("calls the MCP tool with the user's access token when TokenHub requests it, then re-asks TokenHub", async () => {
    vi.mocked(chatCompletion)
      .mockResolvedValueOnce({
        role: "assistant",
        content: "",
        tool_calls: [
          {
            id: "call_1",
            type: "function",
            function: { name: "query_mart", arguments: '{"sql":"SELECT count(*) FROM marts_core.fact_purchase"}' },
          },
        ],
      })
      .mockResolvedValueOnce({ role: "assistant", content: "총 5건입니다." });
    vi.mocked(callMcpTool).mockResolvedValueOnce({ isError: false, text: '[{"count":5}]' });

    const answer = await handleChat(cfg, session, "session-1", "이번 달 매출 몇 건이야?");

    expect(callMcpTool).toHaveBeenCalledWith(
      cfg,
      "query_mart",
      { sql: "SELECT count(*) FROM marts_core.fact_purchase" },
      "token-abc"
    );
    expect(answer).toBe("총 5건입니다.");
  });

  it("forwards an MCP tool error to TokenHub as a normal tool result instead of throwing", async () => {
    vi.mocked(chatCompletion)
      .mockResolvedValueOnce({
        role: "assistant",
        content: "",
        tool_calls: [
          {
            id: "call_1",
            type: "function",
            function: { name: "query_mart", arguments: '{"sql":"SELECT * FROM marts_core.fact_purchase"}' },
          },
        ],
      })
      .mockResolvedValueOnce({ role: "assistant", content: "권한이 없어서 조회할 수 없어요." });
    vi.mocked(callMcpTool).mockResolvedValueOnce({
      isError: true,
      text: "permission denied for table fact_purchase",
    });

    const answer = await handleChat(cfg, session, "session-1", "매출 다 보여줘");

    expect(answer).toBe("권한이 없어서 조회할 수 없어요.");
    const secondCallMessages = vi.mocked(chatCompletion).mock.calls[1][1];
    const toolMessage = secondCallMessages.find((m) => m.role === "tool");
    expect(toolMessage?.content).toContain("permission denied");
  });

  it("handles malformed tool-call arguments from TokenHub without throwing a raw SyntaxError", async () => {
    vi.mocked(chatCompletion)
      .mockResolvedValueOnce({
        role: "assistant",
        content: "",
        tool_calls: [
          {
            id: "call_1",
            type: "function",
            function: { name: "query_mart", arguments: "{not valid json" },
          },
        ],
      })
      .mockResolvedValueOnce({ role: "assistant", content: "요청을 이해하지 못했어요." });

    const answer = await handleChat(cfg, session, "session-1", "이상한 요청");

    expect(answer).toBe("요청을 이해하지 못했어요.");
    expect(callMcpTool).not.toHaveBeenCalled();
    const secondCallMessages = vi.mocked(chatCompletion).mock.calls[1][1];
    const toolMessage = secondCallMessages.find((m) => m.role === "tool");
    expect(toolMessage?.content).toContain("malformed tool call arguments");
  });
});
