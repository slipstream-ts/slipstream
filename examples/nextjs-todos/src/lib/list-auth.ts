import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";

export const LIST_COOKIE_NAME = "slipstream_todos_list";

const LIST_ID_RE = /^[a-f0-9]{16}$/;
const SIGNATURE_RE = /^[a-f0-9]{32}$/;

function getSigningSecret(): Buffer {
  const explicit = process.env.DEMO_LIST_SECRET?.trim();
  if (explicit) {
    return createHmac("sha256", "slipstream-todos-explicit-v1")
      .update(explicit)
      .digest();
  }
  return createHmac("sha256", "slipstream-todos-list-token-v1")
    .update(process.env.DATABASE_URL ?? "slipstream-todos-local-dev")
    .digest();
}

export function isValidListId(value: string): boolean {
  return LIST_ID_RE.test(value);
}

export function signListId(listId: string): string {
  if (!isValidListId(listId)) {
    throw new Error("Invalid list id format");
  }
  const sigHex = createHmac("sha256", getSigningSecret())
    .update(listId)
    .digest("hex")
    .slice(0, 32);
  return `${listId}.${sigHex}`;
}

export function createListToken(): { listId: string; token: string } {
  const listId = randomBytes(8).toString("hex");
  return { listId, token: signListId(listId) };
}

export function verifyListToken(
  token: string | null | undefined
): { listId: string; token: string } | null {
  if (!token || typeof token !== "string") return null;
  const trimmed = token.trim();
  const dotIdx = trimmed.indexOf(".");
  if (dotIdx === -1 || trimmed.indexOf(".", dotIdx + 1) !== -1) {
    return null;
  }
  const listId = trimmed.slice(0, dotIdx);
  const sigHex = trimmed.slice(dotIdx + 1);
  if (!LIST_ID_RE.test(listId) || !SIGNATURE_RE.test(sigHex)) {
    return null;
  }
  const expectedSigHex = createHmac("sha256", getSigningSecret())
    .update(listId)
    .digest("hex")
    .slice(0, 32);
  const actualBuf = Buffer.from(sigHex, "hex");
  const expectedBuf = Buffer.from(expectedSigHex, "hex");
  if (
    actualBuf.byteLength !== expectedBuf.byteLength ||
    !timingSafeEqual(actualBuf, expectedBuf)
  ) {
    return null;
  }
  return { listId, token: trimmed };
}

export function getListCookieOptions() {
  return {
    httpOnly: true,
    sameSite: "lax" as const,
    path: "/",
    secure: process.env.NODE_ENV === "production",
    maxAge: 60 * 60 * 24 * 30,
  };
}
