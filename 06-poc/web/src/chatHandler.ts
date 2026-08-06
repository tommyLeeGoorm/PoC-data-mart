import type { AppConfig } from "./config.js";
import type { StoredSession } from "./session.js";
import { chatCompletion, type ChatMessage } from "./tokenhub.js";
import { getToolsSchema, callMcpTool } from "./mcpBridge.js";

const SYSTEM_PROMPT =
  "당신은 데이터 마트 조회를 돕는 어시스턴트입니다. 필요하면 get_schema_guide로 먼저 어떤 " +
  "테이블을 써야 할지 확인하고, query_mart/list_mart_tables 도구로 사용자의 질문에 답하세요. " +
  "테이블은 marts_core/marts_finance/marts_education 스키마에 있으므로 SQL을 작성할 때 반드시 " +
  "marts_finance.daily_revenue, marts_core.fact_purchase 처럼 스키마 접두사를 붙이세요 " +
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
