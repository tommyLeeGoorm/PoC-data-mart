import jwt, { type JwtPayload } from "jsonwebtoken";
import jwksClient from "jwks-rsa";

export class AuthError extends Error {
  statusCode: number;
  constructor(message: string, statusCode: number) {
    super(message);
    this.name = "AuthError";
    this.statusCode = statusCode;
  }
}

const ROLE_TO_DB_ROLE: Record<
  string,
  "mart_reader_engineer" | "mart_reader_viewer"
> = {
  "mart-engineer": "mart_reader_engineer",
  "mart-viewer": "mart_reader_viewer",
};

function getJwksClient() {
  return jwksClient({ jwksUri: process.env.KEYCLOAK_JWKS_URL! });
}

export function verifyToken(token: string): Promise<JwtPayload> {
  const client = getJwksClient();

  const getKey: jwt.GetPublicKeyOrSecret = (header, callback) => {
    if (!header.kid) {
      callback(new Error("token header missing kid"));
      return;
    }
    client.getSigningKey(header.kid, (err, key) => {
      if (err || !key) {
        callback(err ?? new Error("no signing key"));
        return;
      }
      callback(null, key.getPublicKey());
    });
  };

  return new Promise((resolve, reject) => {
    jwt.verify(
      token,
      getKey,
      {
        issuer: process.env.KEYCLOAK_ISSUER,
        algorithms: ["RS256"],
        // web-chat 클라이언트가 발급받은 토큰(aud에 mcp-server 없음)이 MCP를 직접
        // 호출하는 구멍을 막는다(스펙 5-1). 불일치 시 jwt.verify 자체가 에러를 던진다.
        audience: "mcp-server",
      },
      (err, decoded) => {
        if (err || !decoded || typeof decoded === "string") {
          // aud 불일치는 "이 토큰은 애초에 이 서버용이 아니다" — 인증 자체는 유효하므로
          // 401(미인증)이 아니라 403(권한 없음)이 맞다(스펙 5-1/7). 그 외(서명/만료 등)는 401.
          const statusCode = err?.message.includes("audience") ? 403 : 401;
          reject(
            new AuthError(
              `invalid token: ${err?.message ?? "malformed payload"}`,
              statusCode
            )
          );
          return;
        }
        resolve(decoded);
      }
    );
  });
}

export function extractRole(claims: JwtPayload): string {
  const roles: string[] = (claims as any).realm_access?.roles ?? [];
  for (const role of roles) {
    if (role in ROLE_TO_DB_ROLE) return role;
  }
  throw new AuthError("no known mart role in token", 403);
}

export function roleToDbRole(
  realmRole: string
): "mart_reader_engineer" | "mart_reader_viewer" {
  const dbRole = ROLE_TO_DB_ROLE[realmRole];
  if (!dbRole) throw new AuthError(`unknown realm role: ${realmRole}`, 403);
  return dbRole;
}

// Keycloak은 사용자에게 email이 설정되지 않았거나 "email" OIDC scope가 부여되지 않으면
// claims에서 email을 통째로 생략할 수 있다. 검증 없이 통과시키면 undefined가 감사 로그의
// user_email(NOT NULL) 컬럼까지 흘러가서, 원래 발생한 에러 대신 감사 로깅 INSERT 실패라는
// 훨씬 헷갈리는 에러로 가려지게 된다. 여기서 일찍, 명확한 401로 막는다.
export function requireEmail(claims: JwtPayload): string {
  const email = (claims as { email?: unknown }).email;
  if (typeof email !== "string" || email.length === 0) {
    throw new AuthError("token missing required email claim", 401);
  }
  return email;
}

export async function fetchToken(
  username: string,
  password: string,
  clientId: string = process.env.KEYCLOAK_CLIENT_ID!
): Promise<string> {
  const response = await fetch(process.env.KEYCLOAK_TOKEN_URL!, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      client_id: clientId,
      grant_type: "password",
      username,
      password,
    }),
  });
  if (!response.ok) {
    throw new Error(
      `token fetch failed: ${response.status} ${await response.text()}`
    );
  }
  const data = (await response.json()) as { access_token: string };
  return data.access_token;
}
