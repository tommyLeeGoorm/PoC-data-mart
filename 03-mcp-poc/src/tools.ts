import { getPgPool } from "./db.js";
import { logQuery } from "./audit.js";
import { ensureSelectOnly, SqlGuardError } from "./sqlGuard.js";

const STATEMENT_TIMEOUT_MS = 10_000;
const ROW_LIMIT = 1000;

type DbRole = "mart_reader_engineer" | "mart_reader_viewer";

export async function queryMart(
  sql: string,
  userEmail: string,
  dbRole: DbRole
): Promise<Record<string, unknown>[]> {
  try {
    ensureSelectOnly(sql);
  } catch (err) {
    await logQuery(userEmail, dbRole, sql, null, "denied");
    throw err;
  }

  const pool = getPgPool(dbRole);
  const client = await pool.connect();
  try {
    await client.query(`SET statement_timeout = ${STATEMENT_TIMEOUT_MS}`);
    const result = await client.query(sql);
    const rows = result.rows.slice(0, ROW_LIMIT);
    await logQuery(userEmail, dbRole, sql, rows.length, "success");
    return rows;
  } catch (err) {
    await logQuery(userEmail, dbRole, sql, null, "error");
    throw err;
  } finally {
    client.release();
  }
}

export async function listMartTables(dbRole: DbRole): Promise<Record<string, unknown>[]> {
  const pool = getPgPool(dbRole);
  const result = await pool.query(
    "SELECT table_name, column_name, data_type FROM information_schema.columns " +
      "WHERE table_schema = 'mart' ORDER BY table_name, ordinal_position"
  );
  return result.rows;
}
