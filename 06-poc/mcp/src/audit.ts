import { getPgPool } from "./db.js";

export type QueryStatus = "success" | "denied" | "error";

export async function logQuery(
  userEmail: string,
  roleUsed: string,
  sqlText: string,
  rowCount: number | null,
  status: QueryStatus
): Promise<void> {
  const pool = getPgPool("poc");
  await pool.query(
    "INSERT INTO mart.query_audit_log (user_email, role_used, sql_text, row_count, status) VALUES ($1, $2, $3, $4, $5)",
    [userEmail, roleUsed, sqlText, rowCount, status]
  );
}
