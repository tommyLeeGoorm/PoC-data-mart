import { AsyncLocalStorage } from "node:async_hooks";
import { McpServer } from "@modelcontextprotocol/server";
import * as z from "zod";
import { listMartTables, queryMart } from "./tools.js";
import { getSchemaGuide } from "./schemaGuide.js";

export interface AuthedUser {
  email: string;
  realmRole: string;
  dbRole: "mart_reader_engineer" | "mart_reader_viewer";
}

// Task 9의 인증 미들웨어가 요청마다 이 컨텍스트를 채운다 (Python판의 contextvars.ContextVar와 동일한 역할).
export const userContext = new AsyncLocalStorage<AuthedUser>();

function requireUser(): AuthedUser {
  const user = userContext.getStore();
  if (!user) {
    throw new Error("no authenticated user in context — auth middleware did not run");
  }
  return user;
}

export function buildServer(): McpServer {
  const server = new McpServer(
    { name: "mart-query-server", version: "0.1.0" },
    { capabilities: {} }
  );

  server.registerTool(
    "query_mart",
    {
      description:
        "marts_core/marts_finance/marts_education 스키마에 대해 읽기 전용 SQL SELECT 쿼리를 " +
        "실행한다. role에 따라 접근 가능한 스키마가 제한된다(engineer는 3개 전체, viewer는 " +
        "marts_finance만). 어떤 테이블을 써야 할지 모르면 먼저 get_schema_guide를 호출하라.",
      inputSchema: z.object({ sql: z.string().describe("실행할 SELECT SQL") }),
    },
    async ({ sql }) => {
      const user = requireUser();
      const rows = await queryMart(sql, user.email, user.dbRole);
      return { content: [{ type: "text", text: JSON.stringify(rows) }] };
    }
  );

  server.registerTool(
    "list_mart_tables",
    {
      description: "마트 스키마들에서 현재 role로 접근 가능한 테이블/컬럼 목록을 조회한다.",
      inputSchema: z.object({}),
    },
    async () => {
      const user = requireUser();
      const tables = await listMartTables(user.dbRole);
      return { content: [{ type: "text", text: JSON.stringify(tables) }] };
    }
  );

  server.registerTool(
    "get_schema_guide",
    {
      description:
        "구조(스키마/개명/도메인 mart)만으로는 전달 안 되는 업무 맥락 — 어떤 질문에 어떤 " +
        "테이블을 써야 하는지, 조인 키, status='COMPLETE' 필터 같은 규칙을 담은 가이드 문서를 " +
        "반환한다. query_mart로 쿼리를 만들기 전에 먼저 호출하는 것을 권장한다.",
      inputSchema: z.object({}),
    },
    async () => {
      // 인증만 되어 있으면 role 무관하게 열람 가능 — 가이드 자체는 민감정보가 아니고,
      // 오히려 role 때문에 못 보면 그 role의 사용자가 테이블을 잘못 고를 위험만 커진다.
      requireUser();
      return { content: [{ type: "text", text: getSchemaGuide() }] };
    }
  );

  return server;
}
