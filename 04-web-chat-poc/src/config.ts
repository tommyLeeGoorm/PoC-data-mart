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
    port: Number(process.env.PORT ?? 3000),
    keycloakBaseUrl: process.env.KEYCLOAK_BASE_URL ?? "http://localhost:8082",
    keycloakRealm: process.env.KEYCLOAK_REALM ?? "mart-poc",
    webChatClientId: process.env.WEB_CHAT_CLIENT_ID ?? "web-chat",
    redirectUri: process.env.REDIRECT_URI ?? "http://localhost:3000/callback",
    mcpServerUrl: process.env.MCP_SERVER_URL ?? "http://127.0.0.1:8090/mcp",
    tokenhubBaseUrl,
    tokenhubClientId,
    tokenhubModel: process.env.TOKENHUB_MODEL ?? "claude-sonnet-5",
    sessionCookieName,
  };
}
