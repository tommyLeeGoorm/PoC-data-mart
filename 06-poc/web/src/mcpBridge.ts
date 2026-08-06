import { Client } from "@modelcontextprotocol/client";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/client";
import type { AppConfig } from "./config.js";

export interface OpenAiToolSchema {
  type: "function";
  function: { name: string; description: string; parameters: Record<string, unknown> };
}

interface McpToolDefinition {
  name: string;
  description?: string;
  inputSchema: Record<string, unknown>;
}

export function toolsToOpenAiSchema(tools: McpToolDefinition[]): OpenAiToolSchema[] {
  return tools.map((tool) => ({
    type: "function" as const,
    function: {
      name: tool.name,
      description: tool.description ?? "",
      parameters: tool.inputSchema,
    },
  }));
}

async function withMcpClient<T>(
  cfg: AppConfig,
  accessToken: string,
  fn: (client: Client) => Promise<T>
): Promise<T> {
  const transport = new StreamableHTTPClientTransport(new URL(cfg.mcpServerUrl), {
    requestInit: { headers: { Authorization: `Bearer ${accessToken}` } },
  });
  const client = new Client({ name: "web-chat-poc", version: "0.1.0" });
  try {
    await client.connect(transport);
    return await fn(client);
  } finally {
    await client.close();
  }
}

let cachedSchema: OpenAiToolSchema[] | undefined;

export async function getToolsSchema(
  cfg: AppConfig,
  accessToken: string
): Promise<OpenAiToolSchema[]> {
  if (cachedSchema) return cachedSchema;
  const schema = await withMcpClient(cfg, accessToken, async (client) => {
    const { tools } = await client.listTools();
    return toolsToOpenAiSchema(tools as McpToolDefinition[]);
  });
  cachedSchema = schema;
  return schema;
}

export async function callMcpTool(
  cfg: AppConfig,
  name: string,
  args: Record<string, unknown>,
  accessToken: string
): Promise<{ isError: boolean; text: string }> {
  return withMcpClient(cfg, accessToken, async (client) => {
    const result = await client.callTool({ name, arguments: args });
    const textContent = result.content
      .filter((block): block is { type: "text"; text: string } => block.type === "text")
      .map((block) => block.text)
      .join("\n");
    return { isError: Boolean(result.isError), text: textContent };
  });
}
