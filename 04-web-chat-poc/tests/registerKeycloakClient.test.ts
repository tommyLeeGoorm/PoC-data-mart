import { describe, expect, it, vi, beforeEach } from "vitest";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { registerWebChatClient } from "../scripts/registerKeycloakClient.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const expectedClientRepresentation = JSON.parse(
  readFileSync(
    path.join(__dirname, "..", "keycloak", "web-chat-client.json"),
    "utf-8"
  )
);

describe("registerWebChatClient", () => {
  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it("creates the client when it does not exist yet", async () => {
    const calls: Array<{ url: string; method: string; body?: string }> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        calls.push({
          url,
          method: init?.method ?? "GET",
          body: typeof init?.body === "string" ? init.body : undefined,
        });
        if (url.endsWith("/protocol/openid-connect/token")) {
          return new Response(JSON.stringify({ access_token: "admin-token" }), {
            status: 200,
          });
        }
        if (url.includes("/clients?clientId=web-chat")) {
          return new Response(JSON.stringify([]), { status: 200 });
        }
        if (url.endsWith("/clients")) {
          return new Response(null, { status: 201 });
        }
        throw new Error(`unexpected fetch: ${url}`);
      })
    );

    await registerWebChatClient(
      "http://localhost:8082",
      "mart-poc",
      "admin",
      "admin"
    );

    const createCall = calls.find((c) => c.url.endsWith("/clients") && c.method === "POST");
    expect(createCall).toBeDefined();

    const createdBody = JSON.parse(createCall!.body!);
    expect(createdBody).toMatchObject({
      clientId: expectedClientRepresentation.clientId,
      publicClient: expectedClientRepresentation.publicClient,
      standardFlowEnabled: expectedClientRepresentation.standardFlowEnabled,
      directAccessGrantsEnabled: expectedClientRepresentation.directAccessGrantsEnabled,
      implicitFlowEnabled: expectedClientRepresentation.implicitFlowEnabled,
      serviceAccountsEnabled: expectedClientRepresentation.serviceAccountsEnabled,
      redirectUris: expectedClientRepresentation.redirectUris,
      webOrigins: expectedClientRepresentation.webOrigins,
      attributes: expect.objectContaining({
        "pkce.code.challenge.method":
          expectedClientRepresentation.attributes["pkce.code.challenge.method"],
      }),
    });
  });

  it("updates the client when it already exists (idempotent)", async () => {
    const calls: Array<{ url: string; method: string; body?: string }> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn(async (url: string, init?: RequestInit) => {
        calls.push({
          url,
          method: init?.method ?? "GET",
          body: typeof init?.body === "string" ? init.body : undefined,
        });
        if (url.endsWith("/protocol/openid-connect/token")) {
          return new Response(JSON.stringify({ access_token: "admin-token" }), {
            status: 200,
          });
        }
        if (url.includes("/clients?clientId=web-chat")) {
          return new Response(JSON.stringify([{ id: "existing-uuid", clientId: "web-chat" }]), {
            status: 200,
          });
        }
        if (url.endsWith("/clients/existing-uuid") && init?.method === "PUT") {
          return new Response(null, { status: 204 });
        }
        throw new Error(`unexpected fetch: ${url}`);
      })
    );

    await expect(
      registerWebChatClient("http://localhost:8082", "mart-poc", "admin", "admin")
    ).resolves.not.toThrow();

    const updateCall = calls.find(
      (c) => c.url.endsWith("/clients/existing-uuid") && c.method === "PUT"
    );
    expect(updateCall).toBeDefined();

    const updatedBody = JSON.parse(updateCall!.body!);
    expect(updatedBody).toMatchObject({
      clientId: expectedClientRepresentation.clientId,
      publicClient: expectedClientRepresentation.publicClient,
      standardFlowEnabled: expectedClientRepresentation.standardFlowEnabled,
      directAccessGrantsEnabled: expectedClientRepresentation.directAccessGrantsEnabled,
      implicitFlowEnabled: expectedClientRepresentation.implicitFlowEnabled,
      serviceAccountsEnabled: expectedClientRepresentation.serviceAccountsEnabled,
      redirectUris: expectedClientRepresentation.redirectUris,
      webOrigins: expectedClientRepresentation.webOrigins,
      attributes: expect.objectContaining({
        "pkce.code.challenge.method":
          expectedClientRepresentation.attributes["pkce.code.challenge.method"],
      }),
    });
  });
});
