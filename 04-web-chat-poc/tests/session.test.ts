import { describe, expect, it, beforeEach } from "vitest";
import { createSession, getSession, updateSession, deleteSession, _clearSessions } from "../src/session.js";

const sampleSession = {
  email: "engineer1@example.com",
  realmRole: "mart-engineer" as const,
  accessToken: "access-abc",
  refreshToken: "refresh-abc",
  accessTokenExpiresAt: Date.now() + 60_000,
};

describe("session store", () => {
  beforeEach(() => {
    _clearSessions();
  });

  it("stores and retrieves a session by id", () => {
    const id = createSession(sampleSession);
    expect(getSession(id)).toEqual(sampleSession);
  });

  it("returns undefined for an unknown id", () => {
    expect(getSession("does-not-exist")).toBeUndefined();
  });

  it("updates fields in place", () => {
    const id = createSession(sampleSession);
    updateSession(id, { accessToken: "new-token" });
    expect(getSession(id)?.accessToken).toBe("new-token");
    expect(getSession(id)?.refreshToken).toBe("refresh-abc");
  });

  it("removes a session on delete", () => {
    const id = createSession(sampleSession);
    deleteSession(id);
    expect(getSession(id)).toBeUndefined();
  });

  it("generates a distinct id for each session", () => {
    const id1 = createSession(sampleSession);
    const id2 = createSession(sampleSession);
    expect(id1).not.toBe(id2);
  });
});
