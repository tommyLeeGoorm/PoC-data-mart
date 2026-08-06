import { config } from "dotenv";
import path from "node:path";

config({ path: path.resolve(process.cwd(), ".env") });

// port-forward 기준 기본값(스펙 2 포트 표) — 실제 클러스터에 떠 있는 Keycloak/Postgres를
// 대상으로 통합 테스트를 돈다. `kubectl port-forward`가 열려 있어야 통과한다.
process.env.POSTGRES_DSN ??= "postgresql://poc:poc@localhost:55436/poc_mart";
process.env.KEYCLOAK_ISSUER ??= "http://localhost:8085/realms/mart-poc";
process.env.KEYCLOAK_JWKS_URL ??=
  "http://localhost:8085/realms/mart-poc/protocol/openid-connect/certs";
process.env.KEYCLOAK_TOKEN_URL ??=
  "http://localhost:8085/realms/mart-poc/protocol/openid-connect/token";
process.env.KEYCLOAK_CLIENT_ID ??= "mcp-server";
