import { config } from "dotenv";
import path from "node:path";

config({ path: path.resolve(process.cwd(), ".env") });

process.env.POSTGRES_DSN ??= "postgresql://poc:poc@localhost:55434/mart_poc";
process.env.KEYCLOAK_ISSUER ??= "http://localhost:8082/realms/mart-poc";
process.env.KEYCLOAK_JWKS_URL ??=
  "http://localhost:8082/realms/mart-poc/protocol/openid-connect/certs";
process.env.KEYCLOAK_TOKEN_URL ??=
  "http://localhost:8082/realms/mart-poc/protocol/openid-connect/token";
process.env.KEYCLOAK_CLIENT_ID ??= "mcp-server";
