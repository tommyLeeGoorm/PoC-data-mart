export interface AppConfig {
  port: number;
  keycloakBaseUrl: string;
  keycloakRealm: string;
  webChatClientId: string;
  redirectUri: string;
  mcpServerUrl: string;
  tokenhubBaseUrl: string;
  tokenhubClientId: string;
  tokenhubModel: string;
  sessionCookieName: string;
}

export function loadConfig(): AppConfig {
  const tokenhubBaseUrl = process.env.TOKENHUB_BASE_URL ?? "";
  const tokenhubClientId = process.env.TOKENHUB_CLIENT_ID ?? "";

  // Validate required env vars
  if (!tokenhubBaseUrl) {
    throw new Error("TOKENHUB_BASE_URL environment variable is required");
  }
  if (!tokenhubClientId) {
    throw new Error("TOKENHUB_CLIENT_ID environment variable is required");
  }

  const sessionCookieName = process.env.SESSION_COOKIE_NAME?.trim() ?? "session_id";
  if (!sessionCookieName) {
    throw new Error("SESSION_COOKIE_NAME must not be empty");
  }

  return {
    port: Number(process.env.PORT ?? 3001),
    // 브라우저와 서버(web-chat Pod)가 같은 주소로 issuer를 해석해야 한다(스펙 2) —
    // Pod 안에서는 hostAliases(41-web-chat.yaml)가 "localhost"를 Keycloak Service의
    // 고정 ClusterIP로 매핑해준다.
    keycloakBaseUrl: process.env.KEYCLOAK_BASE_URL ?? "http://localhost:8085",
    keycloakRealm: process.env.KEYCLOAK_REALM ?? "mart-poc",
    webChatClientId: process.env.WEB_CHAT_CLIENT_ID ?? "web-chat",
    redirectUri: process.env.REDIRECT_URI ?? "http://localhost:3001/callback",
    // MCP는 TLS 없이 클러스터 서비스 DNS로 먼저 붙인다 — TLS(https://mcp...)는
    // Task 20에서 인증서가 생기면 이 기본값과 41-web-chat.yaml을 함께 바꾼다.
    mcpServerUrl: process.env.MCP_SERVER_URL ?? "http://mcp:8091/mcp",
    tokenhubBaseUrl,
    tokenhubClientId,
    tokenhubModel: process.env.TOKENHUB_MODEL ?? "claude-sonnet-5",
    sessionCookieName,
  };
}
