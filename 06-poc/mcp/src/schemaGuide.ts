import { readFileSync } from "node:fs";
import path from "node:path";
import { getPgPool } from "./db.js";

const GUIDE_PATH = path.resolve(process.cwd(), "schema-guide.md");

export function getSchemaGuide(): string {
  return readFileSync(GUIDE_PATH, "utf-8");
}

export interface SchemaTableColumnRef {
  schema: string;
  table: string;
  column: string;
}

// 백틱(코드 스팬) 안의 `schema.table.column` 3단 표기만 추출한다(스펙 4-3/8: 최신성 테스트용).
// 코드 스팬으로 한정하는 이유는 산문 속 우연한 마침표 나열을 오탐하지 않기 위해서다.
const REF_PATTERN = /`([a-z_]+)\.([a-z_]+)\.([a-z_]+)`/g;

export function extractSchemaTableColumnRefs(markdown: string): SchemaTableColumnRef[] {
  const refs: SchemaTableColumnRef[] = [];
  const seen = new Set<string>();
  for (const match of markdown.matchAll(REF_PATTERN)) {
    const [, schema, table, column] = match;
    const key = `${schema}.${table}.${column}`;
    if (seen.has(key)) continue;
    seen.add(key);
    refs.push({ schema, table, column });
  }
  return refs;
}

// role 권한이 아니라 "컬럼이 실재하는가"만 검증하면 되므로 슈퍼유저('poc') 풀을 쓴다.
export async function findMissingRefs(
  refs: SchemaTableColumnRef[]
): Promise<SchemaTableColumnRef[]> {
  const pool = getPgPool("poc");
  const missing: SchemaTableColumnRef[] = [];
  for (const ref of refs) {
    const result = await pool.query(
      "SELECT 1 FROM information_schema.columns " +
        "WHERE table_schema = $1 AND table_name = $2 AND column_name = $3",
      [ref.schema, ref.table, ref.column]
    );
    if (result.rowCount === 0) missing.push(ref);
  }
  return missing;
}
