import { config } from "dotenv";
import path from "node:path";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

async function getAdminToken(
  baseUrl: string,
  adminUser: string,
  adminPassword: string
): Promise<string> {
  const response = await fetch(
    `${baseUrl}/realms/master/protocol/openid-connect/token`,
    {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: new URLSearchParams({
        client_id: "admin-cli",
        grant_type: "password",
        username: adminUser,
        password: adminPassword,
      }),
    }
  );
  if (!response.ok) {
    throw new Error(`admin token fetch failed: ${response.status}`);
  }
  const data = (await response.json()) as { access_token: string };
  return data.access_token;
}

export async function registerWebChatClient(
  baseUrl: string,
  realm: string,
  adminUser: string,
  adminPassword: string
): Promise<void> {
  const adminToken = await getAdminToken(baseUrl, adminUser, adminPassword);
  const clientRepresentation = JSON.parse(
    readFileSync(path.join(__dirname, "..", "keycloak", "web-chat-client.json"), "utf-8")
  );

  const lookupResponse = await fetch(
    `${baseUrl}/admin/realms/${realm}/clients?clientId=${encodeURIComponent(
      clientRepresentation.clientId
    )}`,
    { headers: { Authorization: `Bearer ${adminToken}` } }
  );
  if (!lookupResponse.ok) {
    throw new Error(`client lookup failed: ${lookupResponse.status}`);
  }
  const existing = (await lookupResponse.json()) as Array<{ id: string }>;

  if (existing.length === 0) {
    const createResponse = await fetch(`${baseUrl}/admin/realms/${realm}/clients`, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${adminToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(clientRepresentation),
    });
    if (!createResponse.ok) {
      throw new Error(`client create failed: ${createResponse.status}`);
    }
    return;
  }

  const updateResponse = await fetch(
    `${baseUrl}/admin/realms/${realm}/clients/${existing[0].id}`,
    {
      method: "PUT",
      headers: {
        Authorization: `Bearer ${adminToken}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(clientRepresentation),
    }
  );
  if (!updateResponse.ok) {
    throw new Error(`client update failed: ${updateResponse.status}`);
  }
}

function requireEnv(names: string[]): Record<string, string> {
  const missing = names.filter((name) => !process.env[name]);
  if (missing.length > 0) {
    throw new Error(
      `missing required environment variable(s): ${missing.join(", ")}`
    );
  }
  return Object.fromEntries(
    names.map((name) => [name, process.env[name] as string])
  );
}

if (import.meta.url === `file://${process.argv[1]}`) {
  config({ path: path.resolve(process.cwd(), ".env") });
  const env = requireEnv([
    "KEYCLOAK_BASE_URL",
    "KEYCLOAK_REALM",
    "KEYCLOAK_ADMIN_USER",
    "KEYCLOAK_ADMIN_PASSWORD",
  ]);
  registerWebChatClient(
    env.KEYCLOAK_BASE_URL,
    env.KEYCLOAK_REALM,
    env.KEYCLOAK_ADMIN_USER,
    env.KEYCLOAK_ADMIN_PASSWORD
  )
    .then(() => console.error("[setup] web-chat client registered"))
    .catch((err) => {
      console.error("[setup] failed:", err);
      process.exit(1);
    });
}
