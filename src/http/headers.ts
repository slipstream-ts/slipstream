/**
 * ElectricSQL v1 HTTP Protocol header names, CORS rules, cursor rotation, and Cache-Control helpers.
 * Aligned with `packages/sync-service/lib/electric/shapes/api/response.ex` and `@electric-sql/client`.
 */

import type { ShapeSchema } from "../types.ts";

export const SHAPE_HANDLE_HEADER = "electric-handle";
export const CHUNK_LAST_OFFSET_HEADER = "electric-offset";
export const SHAPE_SCHEMA_HEADER = "electric-schema";
export const CHUNK_UP_TO_DATE_HEADER = "electric-up-to-date";
export const LIVE_CACHE_BUSTER_HEADER = "electric-cursor";
export const SNAPSHOT_HEADER = "electric-snapshot";
export const ELECTRIC_HAS_DATA_HEADER = "electric-has-data";

export const EXPOSED_ELECTRIC_HEADERS = [
  SHAPE_HANDLE_HEADER,
  CHUNK_LAST_OFFSET_HEADER,
  SHAPE_SCHEMA_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  LIVE_CACHE_BUSTER_HEADER,
  SNAPSHOT_HEADER,
  ELECTRIC_HAS_DATA_HEADER,
].join(", ");

export function parseCorsOrigins(
  input?: string | readonly string[]
): string[] | undefined {
  if (!input) return undefined;
  const list = (typeof input === "string" ? input.split(",") : input)
    .map((s) => s.trim())
    .filter(Boolean);
  if (list.length === 0 || list.includes("*")) return undefined;
  return list;
}

export function baseCorsHeaders(
  requestOrigin?: string | null,
  allowedOrigins?: readonly string[]
): Record<string, string> {
  const base: Record<string, string> = {
    "access-control-allow-methods": "GET, POST, DELETE, OPTIONS",
    "access-control-allow-headers":
      "Content-Type, Authorization, If-None-Match",
    "access-control-expose-headers": EXPOSED_ELECTRIC_HEADERS,
  };

  if (!allowedOrigins || allowedOrigins.length === 0) {
    base["access-control-allow-origin"] = "*";
    return base;
  }

  base["vary"] = "Origin";
  if (requestOrigin && allowedOrigins.includes(requestOrigin)) {
    base["access-control-allow-origin"] = requestOrigin;
    base["access-control-allow-credentials"] = "true";
  }
  return base;
}

/**
 * Generates a rotating integer cursor (bucketed by `intervalMs`, ensuring it differs
 * from the client's incoming `prevCursor`) so CDNs coalesce concurrent live long-polls
 * within the same bucket without ever serving a stale cached timeout response.
 */
export function computeNextLiveCursor(
  prevCursor?: string | null,
  intervalMs = 10_000,
  nowMs = Date.now()
): string {
  let cursor = Math.floor(nowMs / Math.max(100, intervalMs)) % 10_000_000;
  if (prevCursor && String(cursor) === prevCursor) {
    cursor = (cursor + 1) % 10_000_000;
  }
  return String(cursor);
}

export function buildShapeResponseHeaders(options: {
  handle: string;
  offset: string;
  schema?: ShapeSchema;
  schemaJson?: string;
  isLive: boolean;
  isSse?: boolean;
  isUpToDate: boolean;
  isInitialOffset: boolean;
  isSubset?: boolean;
  hasData?: boolean;
  method?: string;
  sendCacheHeaders?: boolean;
  cacheMaxAge?: number;
  cacheStaleAge?: number;
  sseTimeoutMs?: number;
  cursor?: string;
  contentType?: string;
}): Headers {
  const headers = new Headers(baseCorsHeaders());
  headers.set(
    "content-type",
    options.contentType ?? "application/json; charset=utf-8"
  );
  headers.set(SHAPE_HANDLE_HEADER, options.handle);
  headers.set(CHUNK_LAST_OFFSET_HEADER, options.offset);

  if (!options.isLive && (options.schemaJson || options.schema)) {
    headers.set(
      SHAPE_SCHEMA_HEADER,
      options.schemaJson ?? JSON.stringify(options.schema)
    );
  }

  if (options.isSubset) {
    headers.set(SNAPSHOT_HEADER, "true");
    if (options.sendCacheHeaders === false) {
      headers.set("cache-control", "max-age=0, private, must-revalidate");
    } else {
      headers.set("cache-control", "no-cache");
    }
    return headers;
  }

  headers.set(
    ELECTRIC_HAS_DATA_HEADER,
    options.hasData === false ? "false" : "true"
  );

  if (options.isUpToDate) {
    headers.set(CHUNK_UP_TO_DATE_HEADER, "");
  }

  if (options.isLive && options.cursor) {
    headers.set(LIVE_CACHE_BUSTER_HEADER, options.cursor);
  }

  const method = (options.method ?? "GET").toUpperCase();
  if (options.sendCacheHeaders === false) {
    headers.set("cache-control", "max-age=0, private, must-revalidate");
  } else if (method !== "GET" && method !== "OPTIONS") {
    headers.set("cache-control", "no-cache");
  } else if (options.isInitialOffset) {
    headers.set(
      "cache-control",
      "public, max-age=604800, s-maxage=3600, stale-while-revalidate=2629746"
    );
  } else if (options.isLive && options.isSse) {
    const sseMaxAge = Math.max(
      1,
      Math.floor((options.sseTimeoutMs ?? 60_000) / 1000) - 1
    );
    headers.set("cache-control", `public, max-age=${sseMaxAge}`);
  } else if (options.isLive) {
    headers.set(
      "cache-control",
      "public, max-age=5, stale-while-revalidate=5"
    );
  } else {
    const maxAge = options.cacheMaxAge ?? 60;
    const staleAge = options.cacheStaleAge ?? 300;
    headers.set(
      "cache-control",
      `public, max-age=${maxAge}, stale-while-revalidate=${staleAge}`
    );
  }

  return headers;
}
