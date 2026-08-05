import { describe, expect, it } from "vitest";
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
