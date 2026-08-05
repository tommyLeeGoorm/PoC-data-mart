import type { AppConfig } from "./config.js";
import type { StoredSession } from "./session.js";
import { chatCompletion, type ChatMessage } from "./tokenhub.js";
import { getToolsSchema, callMcpTool } from "./mcpBridge.js";

const SYSTEM_PROMPT =
  "당신은 mart 데이터 조회를 돕는 어시스턴트입니다. 필요하면 query_mart/list_mart_tables 도구를 " +
  "사용해 사용자의 질문에 답하세요. 모든 테이블은 mart 스키마에 있으므로 SQL을 작성할 때 반드시 " +
  "mart.fact_purchase, mart.dim_product 처럼 'mart.' 접두사를 붙여서 스키마를 명시하세요 " +
  "(접두사 없이 테이블명만 쓰면 relation does not exist 오류가 납니다). " +
  "도구 호출 결과에 권한 오류가 있으면 그 사실을 사용자에게 있는 그대로 설명하세요.";

const MAX_TOOL_ROUNDS = 3;

export async function handleChat(
  cfg: AppConfig,
  session: StoredSession,
  _sessionId: string,
  userMessage: string
): Promise<string> {
  const tools = await getToolsSchema(cfg, session.accessToken);
  const messages: ChatMessage[] = [
    { role: "system", content: SYSTEM_PROMPT },
    { role: "user", content: userMessage },
  ];

  for (let round = 0; round < MAX_TOOL_ROUNDS; round++) {
    const assistantMessage = await chatCompletion(cfg, messages, tools);
    messages.push(assistantMessage);

    if (!assistantMessage.tool_calls || assistantMessage.tool_calls.length === 0) {
      return assistantMessage.content;
    }

    for (const toolCall of assistantMessage.tool_calls) {
      let args: Record<string, unknown>;
      try {
        args = JSON.parse(toolCall.function.arguments) as Record<string, unknown>;
      } catch {
        messages.push({
          role: "tool",
          tool_call_id: toolCall.id,
          content: "error: received malformed tool call arguments (invalid JSON)",
        });
        continue;
      }

      const result = await callMcpTool(
        cfg,
        toolCall.function.name,
        args,
        session.accessToken
      );
      messages.push({
        role: "tool",
        tool_call_id: toolCall.id,
        content: result.text,
      });
    }
  }

  throw new Error("exceeded max tool-call rounds without a final answer");
}
