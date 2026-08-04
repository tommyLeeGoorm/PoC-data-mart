export class SqlGuardError extends Error {}

export function ensureSelectOnly(sql: string): void {
  const stripped = sql.trim();
  if (!stripped.toLowerCase().startsWith("select")) {
    throw new SqlGuardError("only SELECT statements are allowed");
  }

  const body = stripped.endsWith(";") ? stripped.slice(0, -1) : stripped;
  if (body.includes(";")) {
    throw new SqlGuardError("multiple statements are not allowed");
  }
}
