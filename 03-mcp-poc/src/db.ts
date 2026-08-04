import { Pool } from "pg";

type Role = "poc" | "mart_reader_engineer" | "mart_reader_viewer";

const ROLE_CREDENTIALS: Record<Role, { user: string; password: string }> = {
  poc: { user: "poc", password: "poc" },
  mart_reader_engineer: {
    user: "mart_reader_engineer",
    password:
      process.env.MART_READER_ENGINEER_PASSWORD || "mart_reader_engineer_pw",
  },
  mart_reader_viewer: {
    user: "mart_reader_viewer",
    password:
      process.env.MART_READER_VIEWER_PASSWORD || "mart_reader_viewer_pw",
  },
};

const pools = new Map<Role, Pool>();

export function getPgPool(role: Role = "poc"): Pool {
  const existing = pools.get(role);
  if (existing) return existing;

  const baseDsn = process.env.POSTGRES_DSN!;
  const { user, password } = ROLE_CREDENTIALS[role];
  // baseDsn 형식: postgresql://poc:poc@localhost:55434/mart_poc
  // user:password 부분만 role에 맞게 교체하고 host/port/db는 그대로 유지한다.
  const afterAt = baseDsn.split("@", 2)[1];
  const dsn = `postgresql://${user}:${password}@${afterAt}`;

  const pool = new Pool({ connectionString: dsn });
  pools.set(role, pool);
  return pool;
}

export async function closeAllPools(): Promise<void> {
  await Promise.all([...pools.values()].map((pool) => pool.end()));
  pools.clear();
}
