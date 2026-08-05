import { describe, expect, it, vi, beforeEach } from "vitest";

vi.mock("../src/session.js", () => ({
  createSession: vi.fn(),
  getSession: vi.fn(),
  updateSession: vi.fn(),
  SESSION_COOKIE_NAME: "session_id",
}));
vi.mock("../src/chatHandler.js", () => ({
  handleChat: vi.fn(),
}));

const { getSession } = await import("../src/session.js");
const { handleChat } = await import("../src/chatHandler.js");
const { app } = await import("../src/app.js");

const validSession = {
  email: "engineer1@example.com",
  realmRole: "mart-engineer" as const,
  accessToken: "token-abc",
  refreshToken: "refresh-abc",
  accessTokenExpiresAt: Date.now() + 60_000,
};

describe("POST /api/chat", () => {
  beforeEach(() => {
    vi.mocked(getSession).mockReset();
    vi.mocked(handleChat).mockReset();
  });

  it("returns 400 when message is missing", async () => {
    vi.mocked(getSession).mockReturnValue(validSession);

    const res = await app.request("/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json", cookie: "session_id=abc" },
      body: JSON.stringify({}),
    });

    expect(res.status).toBe(400);
    expect(handleChat).not.toHaveBeenCalled();
  });

  it("returns 400 when message is empty/whitespace-only", async () => {
    vi.mocked(getSession).mockReturnValue(validSession);

    const res = await app.request("/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json", cookie: "session_id=abc" },
      body: JSON.stringify({ message: "   " }),
    });

    expect(res.status).toBe(400);
    expect(handleChat).not.toHaveBeenCalled();
  });

  it("returns 400 when message is not a string", async () => {
    vi.mocked(getSession).mockReturnValue(validSession);

    const res = await app.request("/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json", cookie: "session_id=abc" },
      body: JSON.stringify({ message: 123 }),
    });

    expect(res.status).toBe(400);
    expect(handleChat).not.toHaveBeenCalled();
  });

  it("calls handleChat and returns the answer for a valid message", async () => {
    vi.mocked(getSession).mockReturnValue(validSession);
    vi.mocked(handleChat).mockResolvedValueOnce("답변입니다.");

    const res = await app.request("/api/chat", {
      method: "POST",
      headers: { "Content-Type": "application/json", cookie: "session_id=abc" },
      body: JSON.stringify({ message: "안녕" }),
    });

    expect(res.status).toBe(200);
    const json = (await res.json()) as { answer: string };
    expect(json.answer).toBe("답변입니다.");
  });
});
