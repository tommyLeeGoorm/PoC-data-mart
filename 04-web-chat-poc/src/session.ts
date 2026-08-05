import { randomUUID } from "node:crypto";

export interface StoredSession {
  email: string;
  realmRole: "mart-engineer" | "mart-viewer";
  accessToken: string;
  refreshToken: string;
  accessTokenExpiresAt: number;
}

export const SESSION_COOKIE_NAME = process.env.SESSION_COOKIE_NAME ?? "session_id";

const sessions = new Map<string, StoredSession>();

export function createSession(data: StoredSession): string {
  const id = randomUUID();
  sessions.set(id, data);
  return id;
}

export function getSession(sessionId: string): StoredSession | undefined {
  return sessions.get(sessionId);
}

export function updateSession(sessionId: string, patch: Partial<StoredSession>): void {
  const existing = sessions.get(sessionId);
  if (!existing) return;
  sessions.set(sessionId, { ...existing, ...patch });
}

export function deleteSession(sessionId: string): void {
  sessions.delete(sessionId);
}

// Test-only export for clearing session store between tests
export function _clearSessions(): void {
  sessions.clear();
}
