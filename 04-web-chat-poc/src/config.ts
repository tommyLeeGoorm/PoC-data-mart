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
}

export function loadConfig(): AppConfig {
  return {
    port: Number(process.env.PORT ?? 3000),
    keycloakBaseUrl: process.env.KEYCLOAK_BASE_URL ?? "http://localhost:8082",
    keycloakRealm: process.env.KEYCLOAK_REALM ?? "mart-poc",
    webChatClientId: process.env.WEB_CHAT_CLIENT_ID ?? "web-chat",
    redirectUri: process.env.REDIRECT_URI ?? "http://localhost:3000/callback",
    mcpServerUrl: process.env.MCP_SERVER_URL ?? "http://127.0.0.1:8090/mcp",
    tokenhubBaseUrl: process.env.TOKENHUB_BASE_URL ?? "",
    tokenhubClientId: process.env.TOKENHUB_CLIENT_ID ?? "",
    tokenhubModel: process.env.TOKENHUB_MODEL ?? "claude-sonnet-5",
  };
}
