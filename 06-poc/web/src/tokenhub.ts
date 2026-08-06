import type { AppConfig } from "./config.js";
import type { OpenAiToolSchema } from "./mcpBridge.js";

export interface ChatMessage {
  role: "system" | "user" | "assistant" | "tool";
  content: string;
  tool_call_id?: string;
  tool_calls?: Array<{
    id: string;
    type: "function";
    function: { name: string; arguments: string };
  }>;
}

export async function chatCompletion(
  cfg: AppConfig,
  messages: ChatMessage[],
  tools: OpenAiToolSchema[]
): Promise<ChatMessage> {
  const response = await fetch(`${cfg.tokenhubBaseUrl}/v1/common/chat/completions`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "x-client-id": cfg.tokenhubClientId,
    },
    body: JSON.stringify({
      model: cfg.tokenhubModel,
      messages,
      tools: tools.length > 0 ? tools : undefined,
      tool_choice: tools.length > 0 ? "auto" : undefined,
    }),
  });

  if (!response.ok) {
    throw new Error(`TokenHub request failed: ${response.status} ${await response.text()}`);
  }

  const data = (await response.json()) as {
    choices: Array<{ message: ChatMessage }>;
  };

  if (!data.choices?.[0]?.message) {
    throw new Error("Invalid TokenHub response: missing choices[0].message");
  }

  return data.choices[0].message;
}
