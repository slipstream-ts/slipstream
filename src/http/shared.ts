/**
 * Shared HTTP protocol primitives used across `/v1/shape` (`src/http/handler.ts`),
 * `/v1/query` (`src/live/http-handler.ts`), `src/http/server.ts`, and `src/http/auth.ts`.
 */

import { createHash, timingSafeEqual } from "node:crypto";

/** Maximum accepted HTTP request body size (1 MiB) for POST `/v1/shape` and `/v1/query`. */
export const MAX_REQUEST_BODY_BYTES = 1024 * 1024;

/**
 * Constant-time secret comparison using fixed-size SHA-256 digests so
 * length differences do not leak timing information.
 */
export function constantTimeSecretEqual(a: string | null, b: string): boolean {
  if (a === null) return false;
  const da = createHash("sha256").update(a, "utf8").digest();
  const db = createHash("sha256").update(b, "utf8").digest();
  return timingSafeEqual(da, db);
}

/**
 * RFC 9110 weak ETag comparison against an `If-None-Match` header value.
 */
export function matchIfNoneMatch(headerVal: string | null, etag: string): boolean {
  if (!headerVal) return false;
  const cleanTarget = etag.replace(/^W\//, "").replace(/^"|"$/g, "");
  return headerVal.split(",").some((part) => {
    const trimmed = part.trim();
    if (trimmed === "*") return true;
    const cleanPart = trimmed.replace(/^W\//, "").replace(/^"|"$/g, "");
    return cleanPart === cleanTarget;
  });
}

/**
 * Appends `token` to a comma-separated header value (such as `Vary` or
 * `Access-Control-Expose-Headers`) if not already present (case-insensitive).
 */
export function mergeHeaderToken(
  existing: string | number | string[] | undefined | null,
  token: string
): string {
  if (existing === undefined || existing === null || existing === "") return token;
  const prevStr = Array.isArray(existing) ? existing.join(", ") : String(existing);
  const lowerToken = token.toLowerCase();
  const hasToken = prevStr
    .split(",")
    .some((p) => p.trim().toLowerCase() === lowerToken);
  return hasToken ? prevStr : `${prevStr}, ${token}`;
}

/**
 * Appends `token` to a Web `Headers` instance's comma-separated header value if absent.
 */
export function appendHeaderToken(
  headers: Headers,
  headerName: string,
  token: string
): void {
  headers.set(headerName, mergeHeaderToken(headers.get(headerName), token));
}

/**
 * Validates that an auth hook return value is a plain object containing only
 * keys in `allowedKeys`. Returns a human-readable error reason or `null` if valid.
 */
export function invalidPlainObjectReason(
  value: unknown,
  allowedKeys: ReadonlySet<string>
): string | null {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return `a ${value === null ? "null" : Array.isArray(value) ? "Array" : typeof value}`;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) {
    const ctorName =
      (proto as { constructor?: { name?: string } }).constructor?.name ||
      "unknown class";
    return `a ${ctorName} instance instead of a plain object (to send a response, return the global Response)`;
  }
  for (const key of Object.keys(value)) {
    if (!allowedKeys.has(key)) {
      return `an object with the unknown key "${key}"`;
    }
  }
  return null;
}
