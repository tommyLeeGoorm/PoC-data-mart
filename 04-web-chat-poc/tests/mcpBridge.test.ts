import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { toolsToOpenAiSchema } from "../src/mcpBridge.js";

describe("toolsToOpenAiSchema", () => {
  it("converts an MCP tool list into OpenAI function-calling schema", () => {
    const mcpTools = [
      {
        name: "query_mart",
        description: "run a read-only SELECT against mart",
        inputSchema: {
          type: "object",
          properties: { sql: { type: "string" } },
          required: ["sql"],
        },
      },
      {
        name: "list_mart_tables",
        description: "list accessible tables",
        inputSchema: { type: "object", properties: {} },
      },
    ];

    const result = toolsToOpenAiSchema(mcpTools);

    expect(result).toEqual([
      {
        type: "function",
        function: {
          name: "query_mart",
          description: "run a read-only SELECT against mart",
          parameters: {
            type: "object",
            properties: { sql: { type: "string" } },
            required: ["sql"],
          },
        },
      },
      {
        type: "function",
        function: {
          name: "list_mart_tables",
          description: "list accessible tables",
          parameters: { type: "object", properties: {} },
        },
      },
    ]);
  });

  it("defaults description to an empty string when missing", () => {
    const result = toolsToOpenAiSchema([
      { name: "no_desc", inputSchema: { type: "object", properties: {} } },
    ]);
    expect(result[0].function.description).toBe("");
  });
});

describe("MCP client cleanup on connect failure", () => {
  const closeMock = vi.fn(async () => {});
  const connectMock = vi.fn(async () => {
    throw new Error("connect failed: 401 Unauthorized");
  });

  beforeEach(() => {
    closeMock.mockClear();
    connectMock.mockClear();
    vi.doMock("@modelcontextprotocol/client", () => ({
      Client: class {
        connect = connectMock;
        close = closeMock;
        listTools = vi.fn();
        callTool = vi.fn();
      },
      StreamableHTTPClientTransport: class {},
    }));
    vi.resetModules();
  });

  afterEach(() => {
    vi.doUnmock("@modelcontextprotocol/client");
    vi.resetModules();
  });

  it("still closes the client/transport when connect() throws", async () => {
    const { getToolsSchema } = await import("../src/mcpBridge.js");
    const cfg = {
      port: 3000,
      keycloakBaseUrl: "http://localhost:8082",
      keycloakRealm: "mart-poc",
      webChatClientId: "web-chat",
      redirectUri: "http://localhost:3000/callback",
      mcpServerUrl: "http://127.0.0.1:8090/mcp",
      tokenhubBaseUrl: "",
      tokenhubClientId: "",
      tokenhubModel: "claude-sonnet-5",
      sessionCookieName: "session_id",
    };

    await expect(getToolsSchema(cfg, "expired-token")).rejects.toThrow(
      "connect failed: 401 Unauthorized"
    );

    expect(connectMock).toHaveBeenCalledTimes(1);
    expect(closeMock).toHaveBeenCalledTimes(1);
  });
});
