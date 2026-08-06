import { Pool } from "pg";

type Role = "poc" | "mart_reader_engineer" | "mart_reader_viewer";

interface RoleCredentials {
  user: string;
  password: string;
}

// 반드시 호출 시점(lazy)에 process.env를 읽어야 한다 — 모듈 top-level 상수로 굳히면 안 된다.
// ESM에서는 import가 호이스팅되어 importing 모듈(app.ts/seedMartData.ts)의 자체 top-level
// 코드(dotenv의 config() 호출)보다 먼저 평가된다. 즉 이 모듈이 top-level에서 process.env를
// 읽으면 dotenv가 .env를 채우기 전의 값(대부분 undefined)을 영구히 캡처해버려서, .env의
// 비밀번호를 바꿔도 계속 하드코딩된 fallback을 쓰는 조용한 버그가 생긴다.
function resolveRoleCredentials(role: Role): RoleCredentials {
  switch (role) {
    case "poc":
      return { user: "poc", password: "poc" };
    case "mart_reader_engineer":
      return {
        user: "mart_reader_engineer",
        // fallback은 06-poc alembic 마이그레이션(0001_initial_schema.py) 기본값과 일치시킨다
        // — k8s에서는 항상 Secret으로 override되므로 실제로는 로컬 무-Secret 실행 시에만 쓰인다.
        password: process.env.MART_READER_ENGINEER_PASSWORD || "engineer_pw",
      };
    case "mart_reader_viewer":
      return {
        user: "mart_reader_viewer",
        password: process.env.MART_READER_VIEWER_PASSWORD || "viewer_pw",
      };
  }
}

// 테스트에서 dotenv 로드 타이밍/자격증명 조회를 실제 DB 연결 없이 검증할 수 있도록 export.
export function buildRoleDsn(role: Role): string {
  const baseDsn = process.env.POSTGRES_DSN!;
  const { user, password } = resolveRoleCredentials(role);
  // baseDsn 형식: postgresql://poc:poc@localhost:55434/mart_poc
  // user:password 부분만 role에 맞게 교체하고 host/port/db는 그대로 유지한다.
  const afterAt = baseDsn.split("@", 2)[1];
  return `postgresql://${user}:${password}@${afterAt}`;
}

const pools = new Map<Role, Pool>();

export function getPgPool(role: Role = "poc"): Pool {
  const existing = pools.get(role);
  if (existing) return existing;

  const dsn = buildRoleDsn(role);
  const pool = new Pool({ connectionString: dsn });
  pools.set(role, pool);
  return pool;
}

export async function closeAllPools(): Promise<void> {
  await Promise.all([...pools.values()].map((pool) => pool.end()));
  pools.clear();
}
