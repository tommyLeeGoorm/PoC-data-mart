import * as client from "openid-client";
import type { AppConfig } from "./config.js";

const ROLE_VALUES = ["mart-engineer", "mart-viewer"] as const;
type Role = (typeof ROLE_VALUES)[number];

let cachedConfig: client.Configuration | undefined;

export async function getOidcConfig(cfg: AppConfig): Promise<client.Configuration> {
  if (cachedConfig) return cachedConfig;
  const issuerUrl = new URL(`/realms/${cfg.keycloakRealm}`, cfg.keycloakBaseUrl);
  // Local/dev Keycloak (03-mcp-poc's docker-compose stack) is served over plain
  // HTTP. openid-client v6 defaults to rejecting non-HTTPS discovery/requests,
  // so this POC explicitly opts into insecure requests. This must never be used
  // against a production issuer.
  const discoveryOptions =
    issuerUrl.protocol === "http:"
      ? { execute: [client.allowInsecureRequests] }
      : undefined;
  cachedConfig = await client.discovery(
    issuerUrl,
    cfg.webChatClientId,
    undefined,
    undefined,
    discoveryOptions
  );
  return cachedConfig;
}

export async function buildLoginRedirect(
  cfg: AppConfig
): Promise<{ url: string; codeVerifier: string; state: string }> {
  const oidcConfig = await getOidcConfig(cfg);
  const codeVerifier = client.randomPKCECodeVerifier();
  const codeChallenge = await client.calculatePKCECodeChallenge(codeVerifier);
  const state = client.randomState();

  const authUrl = client.buildAuthorizationUrl(oidcConfig, {
    redirect_uri: cfg.redirectUri,
    scope: "openid email profile",
    code_challenge: codeChallenge,
    code_challenge_method: "S256",
    state,
  });

  return { url: authUrl.href, codeVerifier, state };
}

function extractRealmRole(claims: Record<string, unknown>): Role {
  const roles =
    ((claims.realm_access as { roles?: string[] } | undefined)?.roles) ?? [];
  const match = roles.find((r): r is Role => (ROLE_VALUES as readonly string[]).includes(r));
  if (!match) {
    throw new Error("token has no known mart-poc realm role");
  }
  return match;
}

/**
 * Decodes (without verifying signature) the payload of a JWT access token.
 *
 * Keycloak's default "realm roles" protocol mapper adds `realm_access` to the
 * access token but NOT to the ID token (its "Add to ID token" setting is off
 * by default; the `web-chat` client registered in Task 1 uses the stock
 * mapper config). `tokens.claims()` from openid-client only exposes ID token
 * claims, so the realm role must be read from the access token instead. This
 * access token was just obtained directly from Keycloak's token endpoint over
 * this same exchange (not supplied by an untrusted caller), so decoding
 * without re-verifying the signature is acceptable for this POC.
 */
function decodeJwtPayload(jwt: string): Record<string, unknown> {
  const parts = jwt.split(".");
  if (parts.length < 2) {
    throw new Error("access token is not a JWT; cannot extract realm role");
  }
  const json = Buffer.from(parts[1], "base64url").toString("utf-8");
  return JSON.parse(json) as Record<string, unknown>;
}

export async function exchangeCode(
  cfg: AppConfig,
  callbackUrl: URL,
  codeVerifier: string,
  state: string
): Promise<{
  accessToken: string;
  refreshToken: string;
  expiresAt: number;
  email: string;
  realmRole: Role;
}> {
  const oidcConfig = await getOidcConfig(cfg);
  const tokens = await client.authorizationCodeGrant(oidcConfig, callbackUrl, {
    pkceCodeVerifier: codeVerifier,
    expectedState: state,
  });

  const claims = tokens.claims();
  if (!claims || typeof claims.email !== "string") {
    throw new Error("id token missing required email claim");
  }
  if (!tokens.refresh_token) {
    throw new Error("token response missing refresh_token");
  }

  // NOTE: the "safe to decode without verifying" reasoning above applies only
  // to this extraction step, where we're the party that just received the
  // token straight from Keycloak's token endpoint. It does NOT extend to
  // accessToken once it leaves this function — any later consumer (e.g. the
  // MCP server bridge in Task 5/6) that receives this raw accessToken from us
  // is a separate resource server and must verify its signature/claims
  // independently rather than trusting our decode.
  // NOTE: email and realmRole are read from different tokens (email from the
  // ID token via tokens.claims(), realmRole from the access token payload
  // above) because Keycloak's current default mapper config only puts
  // realm_access on the access token. If a future realm/mapper change ever
  // drops `email` from the ID token, apply the same access-token-decode
  // fallback used for realmRole to email too.
  return {
    accessToken: tokens.access_token,
    refreshToken: tokens.refresh_token,
    expiresAt: Date.now() + (tokens.expires_in ?? 300) * 1000,
    email: claims.email,
    realmRole: extractRealmRole(decodeJwtPayload(tokens.access_token)),
  };
}

export async function refreshTokens(
  cfg: AppConfig,
  refreshToken: string
): Promise<{ accessToken: string; refreshToken: string; expiresAt: number }> {
  const oidcConfig = await getOidcConfig(cfg);
  const tokens = await client.refreshTokenGrant(oidcConfig, refreshToken);
  if (!tokens.refresh_token) {
    throw new Error("refresh response missing refresh_token");
  }
  return {
    accessToken: tokens.access_token,
    refreshToken: tokens.refresh_token,
    expiresAt: Date.now() + (tokens.expires_in ?? 300) * 1000,
  };
}
