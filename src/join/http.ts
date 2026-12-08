/**
 * `GET /v1/join`: live join shapes over the Electric shape protocol.
 *
 * The endpoint resolves the query to a join shape and then hands the request to the stock shape
 * handler, pointed at the join shape's virtual relation. Everything a client sees after that
 * (offsets, handles, long-poll, SSE, 409 must-refetch, headers) is the ordinary shape protocol.
 *
 * It is a separate path on purpose. A proxy that forwards `/v1/shape` with a fixed table cannot be
 * talked into serving a join by adding parameters.
 */

import { createHash, timingSafeEqual } from "node:crypto";
import { ShapeValidationError } from "../engine/key.ts";
import {
  createElectricHttpHandler,
  type ElectricHttpHandlerOptions,
} from "../http/handler.ts";
import { baseCorsHeaders } from "../http/headers.ts";
import { DbConfigurationError } from "../pg/publication-manager.ts";
import type { ReplicaMode } from "../types.ts";
import type { JoinShapeManager } from "./join-manager.ts";
import { JoinQueryError } from "./sql.ts";

export const JOIN_PATH = "/v1/join";

export interface JoinRequestInfo {
  sql: string;
  params: Record<string, unknown> | undefined;
}

export type JoinAuthorizer = (
  request: Request,
  query: JoinRequestInfo
) => Response | null | Promise<Response | null>;

export interface JoinHttpHandlerOptions
  extends Omit<ElectricHttpHandlerOptions, "shapeManager" | "authorizeRequest" | "isHealthy"> {
  joinManager: JoinShapeManager;
  /** Handles every request that is not for `/v1/join`. */
  fallback: (request: Request) => Promise<Response>;
  /** Decides per request whether a join query may be served. */
  authorize?: JoinAuthorizer;
  /**
   * Set when the server authorizes shape requests but has no join authorizer. Join requests are
   * then refused, because the shape authorizer cannot judge a query over several tables.
   */
  refuseWithoutAuthorizer?: boolean;
}

/** Parameters passed through to the shape handler unchanged. */
const FORWARDED_PARAMS = [
  "offset",
  "handle",
  "live",
  "live_sse",
  "experimental_live_sse",
  "cursor",
  "replica",
  "max_shape_page_size",
];

/** Shape parameters that have no meaning for a join shape. */
const REJECTED_PARAMS: Record<string, string> = {
  table: "is not used with join shapes. Name the tables in the query",
  schema: "is not used with join shapes. Qualify the tables in the query",
  where: "is not used with join shapes. Put the condition in the query",
  columns: "is not used with join shapes. List the columns in the query",
};

function secretMatches(candidate: string | null, secret: string): boolean {
  if (candidate === null) return false;
  const a = createHash("sha256").update(candidate).digest();
  const b = createHash("sha256").update(secret).digest();
  return timingSafeEqual(a, b);
}

function errorHeaders(sendCacheHeaders: boolean): Headers {
  const headers = new Headers(baseCorsHeaders());
  headers.set("content-type", "application/json; charset=utf-8");
  if (sendCacheHeaders) {
    headers.set("cache-control", "no-store");
    headers.set("surrogate-control", "no-store");
  }
  return headers;
}

function jsonError(message: string, status: number, sendCacheHeaders: boolean): Response {
  return new Response(JSON.stringify({ message }), {
    status,
    headers: errorHeaders(sendCacheHeaders),
  });
}

/** Same body as the shape endpoint's validation errors, so clients report it the same way. */
function validationError(
  field: string,
  reasons: string[],
  sendCacheHeaders: boolean
): Response {
  return new Response(
    JSON.stringify({ message: "Invalid request", errors: { [field]: reasons } }),
    { status: 400, headers: errorHeaders(sendCacheHeaders) }
  );
}

/**
 * Collects the values for `$1`, `$2`, ... Only parameter numbers are accepted as names. That
 * keeps a name like `__proto__` from ever being assigned to the record: it would change what
 * the record inherits instead of adding an entry, and then the planner, the authorizer and the
 * request cache could each see different parameters for the same request.
 */
function extractParams(sp: URLSearchParams): Record<string, unknown> | undefined {
  const out: Record<string, unknown> = {};
  let count = 0;
  const set = (name: string, value: unknown): void => {
    if (!/^[1-9][0-9]{0,4}$/.test(name)) {
      throw new ShapeValidationError(
        "params",
        `parameter names must be numbers, as in params[1] for $1 (got ${JSON.stringify(name.slice(0, 40))})`
      );
    }
    if (!Object.hasOwn(out, name)) count++;
    out[name] = value;
  };
  const rawJson = sp.get("params");
  if (rawJson) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(rawJson);
    } catch {
      throw new ShapeValidationError("params", "must be valid JSON object");
    }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      throw new ShapeValidationError("params", "must be valid JSON object");
    }
    // `JSON.parse` makes every name an own entry, `__proto__` included.
    for (const [name, value] of Object.entries(parsed)) set(name, value);
  }
  for (const [key, value] of sp.entries()) {
    const bracket = /^params\[([^\]]+)\]$/.exec(key);
    if (bracket) {
      set(bracket[1]!, value);
      continue;
    }
    const dot = /^params\.(.+)$/.exec(key);
    if (dot) set(dot[1]!, value);
  }
  return count > 0 ? out : undefined;
}

export function createJoinHttpHandler(
  options: JoinHttpHandlerOptions
): (request: Request) => Promise<Response> {
  const { joinManager, fallback } = options;
  const sendCacheHeaders = options.sendCacheHeaders ?? true;

  // The stock shape handler, serving join shapes through the manager's facade. The secret and
  // authorization are checked here before it runs, so it gets neither.
  const shapeHandler = createElectricHttpHandler({
    shapeManager: joinManager.asShapeManager(),
    defaultPageSize: options.defaultPageSize,
    livePollTimeoutMs: options.livePollTimeoutMs,
    sseHeartbeatIntervalMs: options.sseHeartbeatIntervalMs,
    sseTimeoutMs: options.sseTimeoutMs,
    cacheMaxAge: options.cacheMaxAge,
    cacheStaleAge: options.cacheStaleAge,
    allowShapeDeletion: options.allowShapeDeletion,
    sendCacheHeaders: options.sendCacheHeaders,
  });

  return async function handleJoinRequest(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname !== JOIN_PATH || request.method === "OPTIONS") {
      return fallback(request);
    }
    const sp = url.searchParams;

    if (options.secret) {
      const auth = request.headers.get("authorization");
      const bearer = auth?.startsWith("Bearer ") ? auth.slice(7).trim() : null;
      if (
        !secretMatches(sp.get("secret"), options.secret) &&
        !secretMatches(bearer, options.secret)
      ) {
        return jsonError("Unauthorized: invalid or missing secret", 401, sendCacheHeaders);
      }
    }

    if (request.method !== "GET" && request.method !== "DELETE") {
      return jsonError(
        `Method ${request.method} not allowed. Join shapes support GET and DELETE`,
        405,
        sendCacheHeaders
      );
    }

    if (options.refuseWithoutAuthorizer && !options.authorize) {
      return jsonError(
        "Join shapes are disabled because this server authorizes shape requests and no join authorizer is configured",
        403,
        sendCacheHeaders
      );
    }

    for (const [name, reason] of Object.entries(REJECTED_PARAMS)) {
      if (sp.has(name)) return validationError(name, [reason], sendCacheHeaders);
    }
    for (const key of sp.keys()) {
      if (key.startsWith("subset__")) {
        return validationError(
          "subset",
          ["Subset snapshots are not supported for join shapes"],
          sendCacheHeaders
        );
      }
    }
    if (sp.has("log") && sp.get("log") !== "full") {
      return validationError("log", ["must be 'full' for join shapes"], sendCacheHeaders);
    }

    const rawReplica = sp.get("replica") ?? "default";
    if (rawReplica !== "default" && rawReplica !== "full") {
      return validationError(
        "replica",
        ["must be one of 'default' or 'full'"],
        sendCacheHeaders
      );
    }
    const replica: ReplicaMode = rawReplica;

    const sql = sp.get("query") ?? "";
    let params: Record<string, unknown> | undefined;
    try {
      params = extractParams(sp);
    } catch (err) {
      if (err instanceof ShapeValidationError) {
        return validationError(err.field, err.reasons, sendCacheHeaders);
      }
      throw err;
    }

    const rewritten = new URL(url);
    rewritten.pathname = "/v1/shape";
    rewritten.search = "";
    for (const name of FORWARDED_PARAMS) {
      for (const value of sp.getAll(name)) rewritten.searchParams.append(name, value);
    }
    const delegate = async (method: string): Promise<Response> => {
      try {
        return await shapeHandler(
          new Request(rewritten, {
            method,
            headers: request.headers,
            signal: request.signal,
          })
        );
      } catch (err) {
        if (method !== "GET") throw err;
        // The shape went away mid-request and could not be rebuilt (a table was dropped, say).
        // Send the client back to the start. Its next request reports the actual problem.
        const headers = errorHeaders(sendCacheHeaders);
        return new Response(JSON.stringify([{ headers: { control: "must-refetch" } }]), {
          status: 409,
          headers,
        });
      }
    };

    if (request.method === "DELETE") {
      if (!sql.trim()) {
        const handle = sp.get("handle");
        if (!handle) {
          return validationError("query", ["can't be blank"], sendCacheHeaders);
        }
        // After a restart the shape may still be catching up under this handle.
        await joinManager.whenHandleReady(handle);
        if (options.authorize) {
          // A handle alone says nothing about what is being deleted, so the authorizer is asked
          // about the query that created the shape.
          const target = joinManager.getByHandle(handle);
          if (!target) return jsonError("Shape not found", 404, sendCacheHeaders);
          const denied = await options.authorize(request, {
            sql: target.source.sql,
            params: target.source.params,
          });
          if (denied) return denied;
        }
        return delegate("DELETE");
      }
      if (options.authorize) {
        const denied = await options.authorize(request, { sql, params });
        if (denied) return denied;
      }
      try {
        const shape = await joinManager.find(sql, params, replica);
        if (!shape) return jsonError("Shape not found", 404, sendCacheHeaders);
        // The authorizer was asked about this query, so this query's shape is the only one the
        // request may delete. A handle sent along has to be that shape's. Left to the shared
        // handler, a handle for another shape is only refused while this one still exists, and
        // a concurrent delete of this one would let it through.
        const handle = sp.get("handle");
        if (handle !== null && handle !== shape.handle) {
          return jsonError(
            "The specified shape definition and handle do not match.",
            400,
            sendCacheHeaders
          );
        }
        rewritten.searchParams.set("table", shape.definition.table);
        rewritten.searchParams.set("handle", shape.handle);
      } catch (err) {
        if (err instanceof JoinQueryError) {
          return validationError("query", [err.message], sendCacheHeaders);
        }
        return jsonError(
          err instanceof Error ? err.message : "Failed to look up the join shape",
          503,
          sendCacheHeaders
        );
      }
      return delegate("DELETE");
    }

    if (!sql.trim()) {
      return validationError("query", ["can't be blank"], sendCacheHeaders);
    }
    if (!sp.get("offset")) {
      return validationError("offset", ["can't be blank"], sendCacheHeaders);
    }

    if (options.authorize) {
      const denied = await options.authorize(request, { sql, params });
      if (denied) return denied;
    }

    try {
      const shape = await joinManager.prepare(sql, params, replica);
      rewritten.searchParams.set("table", shape.definition.table);
    } catch (err) {
      if (err instanceof JoinQueryError) {
        return validationError("query", [err.message], sendCacheHeaders);
      }
      if (err instanceof DbConfigurationError) {
        return jsonError(err.message, 400, sendCacheHeaders);
      }
      return jsonError(
        err instanceof Error ? err.message : "Failed to initialize the join shape",
        503,
        sendCacheHeaders
      );
    }
    return delegate("GET");
  };
}
