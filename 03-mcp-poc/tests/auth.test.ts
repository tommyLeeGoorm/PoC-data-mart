import { describe, expect, it } from "vitest";
import {
  AuthError,
  extractRole,
  fetchToken,
  requireEmail,
  roleToDbRole,
  verifyToken,
} from "../src/auth.js";

describe("auth", () => {
  it("fetches and verifies an engineer token", async () => {
    const token = await fetchToken("engineer1", "engineer1pw");

    const claims = await verifyToken(token);

    expect(claims.email).toBe("engineer1@example.com");
  });

  it("rejects a garbage token with 401", async () => {
    await expect(verifyToken("not-a-real-jwt")).rejects.toMatchObject({
      statusCode: 401,
    });
  });

  it("extracts mart-engineer role", async () => {
    const token = await fetchToken("engineer1", "engineer1pw");
    const claims = await verifyToken(token);

    expect(extractRole(claims)).toBe("mart-engineer");
  });

  it("extracts mart-viewer role", async () => {
    const token = await fetchToken("viewer1", "viewer1pw");
    const claims = await verifyToken(token);

    expect(extractRole(claims)).toBe("mart-viewer");
  });

  it("rejects claims without a known role with 403", () => {
    expect(() =>
      extractRole({
        realm_access: { roles: ["offline_access", "default-roles-mart-poc"] },
      } as any)
    ).toThrowError(
      expect.objectContaining({ statusCode: 403 } satisfies Partial<AuthError>)
    );
  });

  it("maps realm roles to db roles", () => {
    expect(roleToDbRole("mart-engineer")).toBe("mart_reader_engineer");
    expect(roleToDbRole("mart-viewer")).toBe("mart_reader_viewer");
  });

  it("accepts claims with a valid email", () => {
    expect(requireEmail({ email: "engineer1@example.com" } as any)).toBe(
      "engineer1@example.com"
    );
  });

  it("rejects claims missing the email claim with 401", () => {
    expect(() => requireEmail({} as any)).toThrowError(
      expect.objectContaining({ statusCode: 401 } satisfies Partial<AuthError>)
    );
  });

  it("rejects claims with a non-string email with 401", () => {
    expect(() => requireEmail({ email: 42 } as any)).toThrowError(
      expect.objectContaining({ statusCode: 401 } satisfies Partial<AuthError>)
    );
  });
});
