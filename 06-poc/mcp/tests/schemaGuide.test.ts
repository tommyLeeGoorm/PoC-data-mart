import { describe, expect, it } from "vitest";
import { extractSchemaTableColumnRefs, findMissingRefs, getSchemaGuide } from "../src/schemaGuide.js";

describe("schemaGuide", () => {
  it("returns non-empty markdown content", () => {
    const guide = getSchemaGuide();
    expect(guide.length).toBeGreaterThan(0);
    expect(guide).toContain("marts_finance.daily_revenue");
  });

  it("extracts schema.table.column triples from code spans", () => {
    const refs = extractSchemaTableColumnRefs(
      "See `marts_core.fact_purchase.status` and prose with a.b.c that is not a real ref."
    );

    expect(refs).toEqual([
      { schema: "marts_core", table: "fact_purchase", column: "status" },
    ]);
  });

  // 스펙 4-3/8 최신성 테스트: 가이드에 언급된 모든 스키마.테이블.컬럼이 실제 존재해야 한다.
  // 하나라도 리네이밍/삭제되면 이 테스트가 red가 되어 가이드가 낡는 것을 막는다.
  it("every schema.table.column reference in schema-guide.md exists in the database", async () => {
    const refs = extractSchemaTableColumnRefs(getSchemaGuide());
    expect(refs.length).toBeGreaterThan(0);

    const missing = await findMissingRefs(refs);

    expect(missing).toEqual([]);
  });
});
