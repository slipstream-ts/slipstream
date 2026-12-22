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
export const JSON_BATCH_HEADER = "slipstream-json-batches";
export const SNAPSHOT_HEADER = "electric-snapshot";
export const ELECTRIC_HAS_DATA_HEADER = "electric-has-data";

export const EXPOSED_ELECTRIC_HEADERS = [
  SHAPE_HANDLE_HEADER,
  CHUNK_LAST_OFFSET_HEADER,
  SHAPE_SCHEMA_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  LIVE_CACHE_BUSTER_HEADER,
  SNAPSHOT_HEADER,
  JSON_BATCH_HEADER,
  ELECTRIC_HAS_DATA_HEADER,
  "retry-after",
].join(", ");

/**
 * Sent on every response. Bodies are JSON and some repeat caller input (table and column
 * names in errors, live-query values); `nosniff` tells browsers never to reinterpret such
 * a body as HTML or script, as a second layer behind the JSON content type.
 */
export const CONTENT_TYPE_OPTIONS_HEADER = "x-content-type-options";
export const CONTENT_TYPE_OPTIONS_VALUE = "nosniff";

/**
 * Adds `X-Content-Type-Options: nosniff` to a web `Response` that lacks it. Responses
 * with immutable headers (one returned by `fetch()` from a hook) are passed through
 * unchanged; the Node server sets the header on its own side for those.
 */
export function withContentTypeOptions(response: Response): Response {
  try {
    if (!response.headers.has(CONTENT_TYPE_OPTIONS_HEADER)) {
      response.headers.set(CONTENT_TYPE_OPTIONS_HEADER, CONTENT_TYPE_OPTIONS_VALUE);
    }
  } catch {
    // Immutable headers.
  }
  return response;
}

export const BASE_CORS_HEADERS: Readonly<Record<string, string>> = Object.freeze(
  {
    "access-control-allow-methods": "GET, POST, DELETE, OPTIONS",
    "access-control-allow-headers":
      "Content-Type, Authorization, If-None-Match",
    "access-control-expose-headers": EXPOSED_ELECTRIC_HEADERS,
  }
);

export interface CorsConfig {
  /** Exact browser origins. Only an explicit ["*"] permits all origins. */
  origins?: readonly string[];
  credentials?: boolean;
}

export function normalizeCors(cors?: CorsConfig): CorsConfig | undefined {
  if (cors === undefined) return undefined;
  if (!cors || typeof cors !== "object" || Array.isArray(cors) ||
      Object.keys(cors).some(k => k !== "origins" && k !== "credentials")) {
    throw new Error("Expected cors: { origins, credentials }");
  }
  const { origins = [], credentials = false } = cors;
  if (!Array.isArray(origins) || typeof credentials !== "boolean") {
    throw new Error("cors.origins must be an array and cors.credentials must be a boolean");
  }
  for (const origin of origins) {
    if (origin === "*") {
      if (credentials || origins.length !== 1) {
        throw new Error("cors.origins wildcard requires one entry and no credentials");
      }
    } else if (typeof origin !== "string" || !/^https?:\/\//.test(origin) || URL.parse(origin)?.origin !== origin) {
      throw new Error("cors.origins entries must be exact HTTP(S) origins without a path or trailing slash");
    }
  }
  return { origins: [...origins], credentials };
}

export function baseCorsHeaders(
  requestOrigin?: string | null,
  cors?: CorsConfig
): Record<string, string> {
  const headers = { ...BASE_CORS_HEADERS };
  if (cors?.origins?.[0] === "*") {
    headers["access-control-allow-origin"] = "*";
  } else if (cors?.origins?.length) {
    headers.vary = "Origin";
    if (requestOrigin && cors.origins.includes(requestOrigin)) {
      headers["access-control-allow-origin"] = requestOrigin;
      if (cors.credentials) headers["access-control-allow-credentials"] = "true";
    }
  }
  return headers;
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

const NON_PRINTABLE_ASCII = /[^\x20-\x7e]/;
const NON_PRINTABLE_ASCII_GLOBAL = /[^\x20-\x7e]/g;
const MAX_ASCII_SAFE_JSON_CACHE = 512;
const asciiSafeJsonCache = new Map<string, string>();

/**
 * Escapes every character outside printable ASCII in a JSON text as `\uXXXX`
 * so that it can be sent as a header value (`node:http` and Web `Headers` throw
 * on code points above U+00FF, and proxies/CDNs/HTTP/2 disagree on raw >0x7f bytes).
 * `JSON.parse` on the client restores the original names.
 *
 * Results for normal-sized schema strings (`<= 16 KiB`) are memoized in a bounded
 * FIFO map so repeated chunk responses for the same `ShapeInstance` pay `O(1)` lookup.
 */
export function asciiSafeJson(json: string): string {
  if (json.length <= 16_384) {
    const cached = asciiSafeJsonCache.get(json);
    if (cached !== undefined) return cached;
    const safe = NON_PRINTABLE_ASCII.test(json)
      ? json.replace(
          NON_PRINTABLE_ASCII_GLOBAL,
          (ch) => "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0")
        )
      : json;
    if (asciiSafeJsonCache.size >= MAX_ASCII_SAFE_JSON_CACHE) {
      const oldest = asciiSafeJsonCache.keys().next().value;
      if (oldest !== undefined) asciiSafeJsonCache.delete(oldest);
    }
    asciiSafeJsonCache.set(json, safe);
    return safe;
  }
  if (!NON_PRINTABLE_ASCII.test(json)) return json;
  return json.replace(
    NON_PRINTABLE_ASCII_GLOBAL,
    (ch) => "\\u" + ch.charCodeAt(0).toString(16).padStart(4, "0")
  );
}

export interface ShapeResponseHeaderOptions {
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
}

/**
 * Builds ElectricSQL v1 response headers as a plain lowercase key-value record
 * without allocating a Web `Headers` instance on the `node:http` hot path.
 */
export function buildShapeResponseHeadersRecord(
  options: ShapeResponseHeaderOptions
): Record<string, string> {
  const headers: Record<string, string> = {
    ...BASE_CORS_HEADERS,
    "content-type": options.contentType ?? "application/json; charset=utf-8",
    [SHAPE_HANDLE_HEADER]: options.handle,
    [CHUNK_LAST_OFFSET_HEADER]: options.offset,
  };

  if (!options.isLive && (options.schemaJson || options.schema)) {
    headers[SHAPE_SCHEMA_HEADER] = asciiSafeJson(
      options.schemaJson ?? JSON.stringify(options.schema)
    );
  }

  if (options.isSubset) {
    headers[SNAPSHOT_HEADER] = "true";
    headers["cache-control"] =
      options.sendCacheHeaders === false
        ? "max-age=0, private, must-revalidate"
        : "no-cache";
    return headers;
  }

  headers[ELECTRIC_HAS_DATA_HEADER] =
    options.hasData === false ? "false" : "true";

  if (options.isUpToDate) {
    headers[CHUNK_UP_TO_DATE_HEADER] = "";
  }

  if (options.isLive && options.cursor) {
    headers[LIVE_CACHE_BUSTER_HEADER] = options.cursor;
  }

  const method = (options.method ?? "GET").toUpperCase();
  if (options.sendCacheHeaders === false) {
    headers["cache-control"] = "max-age=0, private, must-revalidate";
  } else if (method !== "GET" && method !== "OPTIONS") {
    headers["cache-control"] = "no-cache";
  } else if (options.isInitialOffset) {
    headers["cache-control"] =
      "public, max-age=604800, s-maxage=3600, stale-while-revalidate=2629746";
  } else if (options.isLive && options.isSse) {
    const sseMaxAge = Math.max(
      1,
      Math.floor((options.sseTimeoutMs ?? 60_000) / 1000) - 1
    );
    headers["cache-control"] = `public, max-age=${sseMaxAge}`;
  } else if (options.isLive) {
    headers["cache-control"] =
      "public, max-age=5, stale-while-revalidate=5";
  } else {
    const maxAge = options.cacheMaxAge ?? 60;
    const staleAge = options.cacheStaleAge ?? 300;
    headers["cache-control"] =
      `public, max-age=${maxAge}, stale-while-revalidate=${staleAge}`;
  }

  return headers;
}

export function buildShapeResponseHeaders(
  options: ShapeResponseHeaderOptions
): Headers {
  return new Headers(buildShapeResponseHeadersRecord(options));
}
