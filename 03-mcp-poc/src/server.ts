import { AsyncLocalStorage } from "node:async_hooks";
import { McpServer } from "@modelcontextprotocol/server";
import * as z from "zod";
import { listMartTables, queryMart } from "./tools.js";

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
        "mart 스키마(fact_purchase, dim_product)에 대해 읽기 전용 SQL SELECT 쿼리를 실행한다. " +
        "role에 따라 접근 가능한 테이블이 제한된다.",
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
      description: "mart 스키마에서 현재 role로 접근 가능한 테이블/컬럼 목록을 조회한다.",
      inputSchema: z.object({}),
    },
    async () => {
      const user = requireUser();
      const tables = await listMartTables(user.dbRole);
      return { content: [{ type: "text", text: JSON.stringify(tables) }] };
    }
  );

  return server;
}
