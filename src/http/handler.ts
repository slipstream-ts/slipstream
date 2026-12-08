/**
 * Web-standard HTTP handler implementing ElectricSQL's `/v1/shape` API,
 * including structured subset snapshots (`GET` `subset__*` & `POST /v1/shape`),
 * `snapshot-end` metadata, byte-size chunking, `changes_only` mode, ETag revalidation,
 * long-polling, and Server-Sent Events (`live_sse`).
 */

import { createHash, randomInt, timingSafeEqual } from "node:crypto";

function constantTimeSecretEqual(a: string | null, b: string): boolean {
  if (a === null) return false;
  const da = createHash("sha256").update(a, "utf8").digest();
  const db = createHash("sha256").update(b, "utf8").digest();
  return timingSafeEqual(da, db);
}
import {
  buildRowKey,
  computeShapeKey,
  parseColumnsParameter,
  parseTableIdentifier,
  ShapeValidationError,
} from "../engine/key.ts";
import type { ShapeInstance } from "../engine/shape-instance.ts";
import type { ShapeManager } from "../engine/shape-manager.ts";
import {
  isValidShapeOffset,
  parseConcreteOffset,
  type ShapeLogOffset,
} from "../offset.ts";
import { DbConfigurationError } from "../pg/publication-manager.ts";
import { formatPgSnapshotWire } from "../pg/xid.ts";
import type {
  ControlMessage,
  LogMode,
  RelationInfo,
  ReplicaMode,
  SerializedExpression,
  SerializedOrderByClause,
  ShapeDefinition,
  ShapeLogMessage,
  SnapshotMetadata,
  SubsetParams,
} from "../types.ts";
import { compileWhereClause } from "../where/evaluator.ts";
import { SqlSyntaxError } from "../where/lexer.ts";
import { parseWhereClauseWithSubqueries } from "../where/parser.ts";
import {
  normalizeAndValidateSubset,
  parseOrderBySql,
  validateSequentialParams,
} from "../where/subset.ts";
import {
  BASE_CORS_HEADERS,
  baseCorsHeaders,
  buildShapeResponseHeadersRecord,
  computeNextLiveCursor,
  parseCorsOrigins,
  SHAPE_HANDLE_HEADER,
} from "./headers.ts";
import {
  applyAuthTransformToDefinition,
  ensureAuthResponseCors,
  invalidAuthTransformReason,
  normalizeElectricAuth,
  type ElectricAuthConfig,
  type ElectricAuthResult,
  type NormalizedElectricAuth,
} from "./auth.ts";

export interface ElectricHttpHandlerOptions {
  shapeManager: ShapeManager;
  defaultPageSize?: number;
  livePollTimeoutMs?: number;
  sseHeartbeatIntervalMs?: number;
  sseTimeoutMs?: number;
  cacheMaxAge?: number;
  cacheStaleAge?: number;
  allowShapeDeletion?: boolean;
  sendCacheHeaders?: boolean;
  secret?: string;
  isHealthy?: () => boolean;
  auth?: ElectricAuthConfig | NormalizedElectricAuth;
  corsOrigin?: string | readonly string[];
  authorizeRequest?: (
    req: Request,
    def: ShapeDefinition
  ) => Response | null | Promise<Response | null>;
}

export interface ElectricRequestView {
  readonly method: string;
  readonly url: URL;
  getHeader(lowerName: string): string | null;
  readBodyText(): Promise<string>;
  getSignal(): AbortSignal;
  toWebRequest(): Request;
}

export type ElectricResponseBodyPlan =
  | { kind: "empty" }
  | { kind: "text"; text: string }
  | {
      kind: "raw-json-array";
      rawItems: string[];
      trailingJson: string | null;
    }
  | { kind: "sse"; stream: ReadableStream<Uint8Array> }
  | { kind: "web-response"; response: Response };

export interface ElectricResponsePlan {
  status: number;
  headers: Record<string, string>;
  body: ElectricResponseBodyPlan;
}

const textEncoder = new TextEncoder();
let monotonicEtagNonce = 1;

export function createElectricCoreHandler(
  options: ElectricHttpHandlerOptions
): (req: ElectricRequestView) => Promise<ElectricResponsePlan> {
  const defaultPageSize = options.defaultPageSize ?? 100_000;
  const livePollTimeoutMs = options.livePollTimeoutMs ?? 20_000;
  const sseHeartbeatIntervalMs = options.sseHeartbeatIntervalMs ?? 15_000;
  const sseTimeoutMs = options.sseTimeoutMs ?? 60_000;
  const cacheMaxAge = options.cacheMaxAge ?? 60;
  const cacheStaleAge = options.cacheStaleAge ?? 300;
  const normalizedAuth: NormalizedElectricAuth | undefined = options.auth
    ? normalizeElectricAuth(options.auth as ElectricAuthConfig)
    : undefined;
  const allowShapeDeletion = options.allowShapeDeletion ?? true;
  const defaultSendCacheHeaders = options.sendCacheHeaders ?? !normalizedAuth;
  const allowedCorsOrigins = parseCorsOrigins(options.corsOrigin);
  const { shapeManager } = options;

  function applyCors(response: Response, requestOrigin: string | null): Response {
    if (!allowedCorsOrigins) return response;
    const cors = baseCorsHeaders(requestOrigin, allowedCorsOrigins);
    const headers = new Headers(response.headers);
    headers.delete("access-control-allow-origin");
    headers.delete("access-control-allow-credentials");
    for (const [k, v] of Object.entries(cors)) {
      if (k === "vary") {
        const existing = headers.get("vary");
        if (!existing) {
          headers.set("vary", v);
        } else if (!existing.toLowerCase().includes("origin")) {
          headers.set("vary", `${existing}, ${v}`);
        }
      } else {
        headers.set(k, v);
      }
    }
    return new Response(response.body, {
      status: response.status,
      statusText: response.statusText,
      headers,
    });
  }

  /** Replaces the wildcard CORS headers on a plan when an origin allowlist is set. */
  function applyCorsToPlan(
    plan: ElectricResponsePlan,
    requestOrigin: string | null
  ): ElectricResponsePlan {
    if (!allowedCorsOrigins) return plan;
    if (plan.body.kind === "web-response") {
      return {
        ...plan,
        body: {
          kind: "web-response",
          response: applyCors(plan.body.response, requestOrigin),
        },
      };
    }
    const headers: Record<string, string> = { ...plan.headers };
    delete headers["access-control-allow-origin"];
    delete headers["access-control-allow-credentials"];
    const cors = baseCorsHeaders(requestOrigin, allowedCorsOrigins);
    for (const [k, v] of Object.entries(cors)) {
      if (k === "vary") {
        const existing = headers["vary"];
        if (!existing) {
          headers["vary"] = v;
        } else if (!existing.toLowerCase().includes("origin")) {
          headers["vary"] = `${existing}, ${v}`;
        }
      } else {
        headers[k] = v;
      }
    }
    return { ...plan, headers };
  }

  function authResponsePlan(response: Response): ElectricResponsePlan {
    return {
      status: response.status,
      headers: {},
      body: { kind: "web-response", response: ensureAuthResponseCors(response) },
    };
  }

  return async function handleCoreRequest(
    req: ElectricRequestView
  ): Promise<ElectricResponsePlan> {
    if (!allowedCorsOrigins) return handleCoreRequestInner(req, null);
    const requestOrigin = req.getHeader("origin");
    return applyCorsToPlan(
      await handleCoreRequestInner(req, requestOrigin),
      requestOrigin
    );
  };

  async function handleCoreRequestInner(
    req: ElectricRequestView,
    requestOrigin: string | null
  ): Promise<ElectricResponsePlan> {
    let sendCacheHeaders = defaultSendCacheHeaders;
    const { url, method } = req;

    if (method === "OPTIONS") {
      return {
        status: 204,
        headers: baseCorsHeaders(requestOrigin, allowedCorsOrigins),
        body: { kind: "empty" },
      };
    }

    if (normalizedAuth?.onRequest) {
      let intercepted: unknown;
      try {
        intercepted = await normalizedAuth.onRequest(req.toWebRequest());
      } catch (err) {
        return authHookFailure("onRequest", err, sendCacheHeaders);
      }
      if (intercepted instanceof Response) {
        return authResponsePlan(intercepted);
      }
      if (intercepted !== undefined && intercepted !== null) {
        // e.g. a 401 `Response` built by another fetch implementation. Carrying on
        // as if the hook had returned nothing would let the request through.
        return authHookFailure(
          "onRequest",
          new Error(
            "returned a value that is neither undefined, null nor a global Response"
          ),
          sendCacheHeaders
        );
      }
    }

    if (url.pathname === "/v1/health" && method === "GET") {
      const healthy = options.isHealthy ? options.isHealthy() : true;
      return jsonPlan(
        { status: healthy ? "active" : "starting" },
        healthy ? 200 : 503
      );
    }

    if (url.pathname !== "/v1/shape") {
      return jsonPlan({ error: "Not found" }, 404);
    }

    let hasValidSecret = false;
    if (options.secret) {
      const querySecret = url.searchParams.get("secret");
      const authHeader = req.getHeader("authorization");
      const bearer = authHeader?.startsWith("Bearer ")
        ? authHeader.slice(7).trim()
        : null;
      hasValidSecret =
        constantTimeSecretEqual(querySecret, options.secret) ||
        constantTimeSecretEqual(bearer, options.secret);
      if (!hasValidSecret && !normalizedAuth?.shape) {
        return jsonErrorPlan(
          "Unauthorized: invalid or missing secret",
          401,
          sendCacheHeaders
        );
      }
    }

    if (method === "DELETE") {
      if (normalizedAuth) {
        if (!hasValidSecret) {
          if (!normalizedAuth.onDelete) {
            return jsonErrorPlan(
              "Forbidden: shape deletion requires ELECTRIC_SECRET or an onDelete auth hook",
              403,
              sendCacheHeaders
            );
          }
          const sp = url.searchParams;
          const delHandle = sp.get("handle") ?? undefined;
          let delShape: ShapeDefinition | undefined;
          const rawDelTable = sp.get("table") ?? undefined;
          if (rawDelTable) {
            try {
              const { schema, table } = parseTableIdentifier(
                rawDelTable,
                sp.get("schema") ?? undefined
              );
              const params = extractBaseShapeParams(sp);
              const columns = sp.has("columns")
                ? parseColumnsParameter(sp.get("columns")!)
                : undefined;
              delShape = {
                schema,
                table,
                where: sp.get("where") ?? undefined,
                params: Object.keys(params).length > 0 ? params : undefined,
                columns,
                replica: sp.get("replica") === "full" ? "full" : "default",
              };
            } catch (err) {
              if (err instanceof ShapeValidationError) {
                return validationErrorPlan(
                  err.field,
                  err.reasons,
                  sendCacheHeaders
                );
              }
              return jsonErrorPlan("Invalid request", 400, sendCacheHeaders);
            }
          }
          let delDecision: Awaited<
            ReturnType<NonNullable<NormalizedElectricAuth["onDelete"]>>
          >;
          try {
            delDecision = await normalizedAuth.onDelete({
              request: req.toWebRequest(),
              url,
              handle: delHandle,
              shape: delShape,
              hasValidSecret,
            });
          } catch (err) {
            return authHookFailure("onDelete", err, sendCacheHeaders);
          }
          if (delDecision instanceof Response) {
            return authResponsePlan(delDecision);
          }
          if (delDecision !== true) {
            return jsonErrorPlan("Forbidden", 403, sendCacheHeaders);
          }
        }
      }
      return handleDeleteShapePlan(
        url,
        shapeManager,
        allowShapeDeletion,
        sendCacheHeaders
      );
    }

    if (method !== "GET" && method !== "POST") {
      return jsonPlan({ error: `Method ${method} not allowed` }, 405);
    }

    let postBody: Record<string, unknown> | null = null;
    if (method === "POST") {
      try {
        const text = await req.readBodyText();
        if (text.trim()) {
          const parsed = JSON.parse(text);
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            return jsonErrorPlan(
              "Request body must be a JSON object",
              400,
              sendCacheHeaders
            );
          }
          postBody = parsed as Record<string, unknown>;
        } else {
          postBody = {};
        }
      } catch {
        return jsonErrorPlan(
          "Invalid JSON body in POST /v1/shape",
          400,
          sendCacheHeaders
        );
      }
    }

    let parsedReq: ParsedShapeRequest;
    try {
      parsedReq = parseShapeRequest(method, url, postBody, defaultPageSize);
    } catch (err) {
      if (err instanceof ShapeValidationError) {
        return validationErrorPlan(err.field, err.reasons, sendCacheHeaders);
      }
      return jsonErrorPlan(
        err instanceof Error ? err.message : "Invalid request",
        400,
        sendCacheHeaders
      );
    }

    let extraAuthHeaders: Record<string, string> | undefined;
    // Set when the hook restricted `columns` for a caller without the secret: the
    // client-written filters that must then stay within those columns.
    let hookColumnScope:
      | {
          columns: readonly string[];
          clientWhere?: string;
          clientParams?: Record<string, unknown>;
        }
      | undefined;
    if (normalizedAuth?.shape) {
      const clientWhere = parsedReq.definition.where;
      const clientParams = parsedReq.definition.params;
      let authResult: ElectricAuthResult;
      try {
        authResult = await normalizedAuth.shape({
          request: req.toWebRequest(),
          url,
          method,
          shape: parsedReq.definition,
          subset: parsedReq.subset,
          hasValidSecret,
        });
      } catch (err) {
        if (err instanceof ShapeValidationError) {
          return validationErrorPlan(err.field, err.reasons, sendCacheHeaders);
        }
        return authHookFailure("shape", err, sendCacheHeaders);
      }

      if (authResult instanceof Response) {
        return authResponsePlan(authResult);
      }
      if (authResult === false) {
        return jsonErrorPlan("Forbidden", 403, sendCacheHeaders);
      }
      if (
        authResult !== true &&
        authResult !== null &&
        authResult !== undefined
      ) {
        // Only `true` / `undefined` / `null` allow the shape unchanged. Any other
        // value that is not a valid transform denies the request (see
        // `invalidAuthTransformReason`): the alternative is serving it unscoped.
        const invalidReason = invalidAuthTransformReason(authResult);
        if (invalidReason) {
          console.error(
            JSON.stringify({
              level: "error",
              msg: "auth shape hook returned an unsupported value, request denied",
              returned: invalidReason,
            })
          );
          return jsonErrorPlan(
            "Auth hook returned an unsupported value",
            500,
            sendCacheHeaders
          );
        }
      }
      if (authResult && typeof authResult === "object") {
        try {
          parsedReq.definition = applyAuthTransformToDefinition(
            parsedReq.definition,
            authResult
          );
        } catch (err) {
          if (err instanceof ShapeValidationError) {
            return validationErrorPlan(
              err.field,
              err.reasons,
              sendCacheHeaders
            );
          }
          if (err instanceof SqlSyntaxError) {
            return validationErrorPlan(
              "where",
              [err.message],
              sendCacheHeaders
            );
          }
          throw err;
        }
        if (authResult.cache !== undefined) {
          sendCacheHeaders = authResult.cache === "public";
        }
        extraAuthHeaders = authResult.headers;
      }

      // The hook authorizes the one table in `shape.table`. A subquery in a `where`
      // the client wrote reads a second table the hook never saw, and the rows that
      // come back say what that table holds. Subqueries the hook writes itself
      // (`where` / `andWhere`) are fine; a hook that wants to pass a client's
      // subquery through can return `{ where: shape.where, params: shape.params }`.
      const hookReplacedWhere =
        authResult !== null &&
        typeof authResult === "object" &&
        "where" in authResult;
      if (
        !hasValidSecret &&
        authResult !== null &&
        typeof authResult === "object" &&
        Array.isArray(authResult.columns)
      ) {
        hookColumnScope = {
          columns: authResult.columns,
          clientWhere: hookReplacedWhere ? undefined : clientWhere,
          clientParams,
        };
      }
      if (clientWhere && !hookReplacedWhere && !hasValidSecret) {
        let clientSubqueries: number;
        try {
          clientSubqueries =
            parseWhereClauseWithSubqueries(clientWhere).subqueries.length;
        } catch (err) {
          return validationErrorPlan(
            "where",
            [err instanceof Error ? err.message : "Invalid WHERE clause"],
            sendCacheHeaders
          );
        }
        if (clientSubqueries > 0) {
          return validationErrorPlan(
            "where",
            [
              "Subqueries are not allowed in a client-supplied where clause when an auth hook is active",
            ],
            sendCacheHeaders
          );
        }
      }
    }

    if (options.authorizeRequest) {
      const denied = await options.authorizeRequest(
        req.toWebRequest(),
        parsedReq.definition
      );
      if (denied) {
        return {
          status: denied.status,
          headers: {},
          body: { kind: "web-response", response: denied },
        };
      }
    }

    const withExtraHeaders = (
      plan: ElectricResponsePlan
    ): ElectricResponsePlan => {
      if (!extraAuthHeaders) return plan;
      if (plan.body.kind === "web-response") {
        for (const [k, v] of Object.entries(extraAuthHeaders)) {
          plan.body.response.headers.set(k, v);
        }
        return plan;
      }
      for (const [k, v] of Object.entries(extraAuthHeaders)) {
        plan.headers[k.toLowerCase()] = v;
      }
      return plan;
    };

    let shape: ShapeInstance;

    if (parsedReq.handle) {
      const byHandle = shapeManager.getShapeByHandle(parsedReq.handle);
      if (
        byHandle &&
        !byHandle.isInvalidated &&
        matchesShapeDefinition(byHandle.definition, parsedReq.definition)
      ) {
        shape = byHandle;
      } else {
        if (parsedReq.definition.where) {
          try {
            compileWhereClause(
              parsedReq.definition.where,
              parsedReq.definition.params
            );
          } catch (err) {
            const msg =
              err instanceof SqlSyntaxError || err instanceof Error
                ? err.message
                : "Invalid WHERE clause";
            return validationErrorPlan("where", [msg], sendCacheHeaders);
          }
        }

        const requestedShapeKey = computeShapeKey(parsedReq.definition);
        if (
          byHandle &&
          !byHandle.isInvalidated &&
          byHandle.shapeKey === requestedShapeKey
        ) {
          shape = byHandle;
        } else {
          let replacementHandle = byHandle?.nextHandleAfterInvalidation ?? null;
          try {
            const fresh = await shapeManager.getOrCreateShape(
              parsedReq.definition
            );
            replacementHandle = fresh.handle;
          } catch (err) {
            if (err instanceof ShapeValidationError) {
              return validationErrorPlan(
                err.field,
                err.reasons,
                sendCacheHeaders
              );
            }
          }
          return mustRefetchPlan(replacementHandle, sendCacheHeaders);
        }
      }
    } else {
      if (parsedReq.definition.where) {
        try {
          compileWhereClause(
            parsedReq.definition.where,
            parsedReq.definition.params
          );
        } catch (err) {
          const msg =
            err instanceof SqlSyntaxError || err instanceof Error
              ? err.message
              : "Invalid WHERE clause";
          return validationErrorPlan("where", [msg], sendCacheHeaders);
        }
      }

      try {
        shape = await shapeManager.getOrCreateShape(parsedReq.definition);
      } catch (err) {
        if (err instanceof ShapeValidationError) {
          return validationErrorPlan(err.field, err.reasons, sendCacheHeaders);
        }
        if (err instanceof DbConfigurationError) {
          return jsonErrorPlan(err.message, 400, sendCacheHeaders);
        }
        const message =
          err instanceof Error ? err.message : "Failed to initialize shape";
        if (message.toLowerCase().includes("does not exist")) {
          return validationErrorPlan(
            "table",
            [
              `Table "${parsedReq.definition.schema}"."${parsedReq.definition.table}" does not exist. If the table name contains capitals or special characters you must quote it.`,
            ],
            sendCacheHeaders
          );
        }
        return jsonErrorPlan(message, 400, sendCacheHeaders);
      }
    }

    if (hookColumnScope) {
      try {
        const hidden = findHiddenColumnReference(
          hookColumnScope.columns,
          shape.currentRelation,
          hookColumnScope.clientWhere,
          hookColumnScope.clientParams,
          parsedReq.subset
        );
        if (hidden) {
          return validationErrorPlan(
            hidden.field,
            [`Column "${hidden.column}" is not available in this shape`],
            sendCacheHeaders
          );
        }
      } catch (err) {
        if (err instanceof ShapeValidationError) {
          return validationErrorPlan(err.field, err.reasons, sendCacheHeaders);
        }
        return validationErrorPlan(
          "where",
          [err instanceof Error ? err.message : "Invalid WHERE clause"],
          sendCacheHeaders
        );
      }
    }

    // Structured subset snapshot (`subset__*` or `POST /v1/shape`)
    if (parsedReq.subset) {
      if (parsedReq.liveSse) {
        return jsonErrorPlan(
          "Subset snapshots are a stable view of data, so SSE is not applicable",
          400,
          sendCacheHeaders
        );
      }
      return withExtraHeaders(
        await serveSubsetSnapshotPlan(
          method,
          shape,
          shapeManager,
          parsedReq.subset,
          sendCacheHeaders
        )
      );
    }

    // `offset=now`: skip history, return immediate `up-to-date` at tip
    if (parsedReq.offset === "now") {
      const globalLsn = shapeManager.getGlobalLastSeenLsnString(
        shape.lastSeenLsn
      );
      const upToDateMsg: ControlMessage = {
        headers: {
          control: "up-to-date",
          global_last_seen_lsn: globalLsn,
        },
      };
      const headers = buildShapeResponseHeadersRecord({
        handle: shape.handle,
        offset: shape.currentOffset,
        schemaJson: shape.currentSchemaJson,
        isLive: false,
        isUpToDate: true,
        isInitialOffset: false,
        hasData: false,
        method,
        sendCacheHeaders,
        cacheMaxAge,
        cacheStaleAge,
      });
      headers["etag"] =
        `"${shape.handle}:now:${shape.currentOffset}:${monotonicEtagNonce++}"`;
      return withExtraHeaders({
        status: 200,
        headers,
        body: { kind: "text", text: JSON.stringify([upToDateMsg]) },
      });
    }

    // `offset=-1` with `log=changes_only`: emit initial `snapshot-end` at `initialSnapshotEndOffset`
    if (parsedReq.offset === "-1" && parsedReq.logMode === "changes_only") {
      const pgSnap = shape.currentPgSnapshot ?? {
        xmin: 0n,
        xmax: 0n,
        xipList: [],
      };
      const snapEndMsg: ControlMessage = {
        headers: {
          control: "snapshot-end",
          ...formatPgSnapshotWire(pgSnap),
        },
      };
      const endOffset = shape.initialSnapshotEndOffset;
      const etag = `"${shape.handle}:-1:${endOffset}:changes_only"`;
      const headers = buildShapeResponseHeadersRecord({
        handle: shape.handle,
        offset: endOffset,
        schemaJson: shape.currentSchemaJson,
        isLive: false,
        isUpToDate: false,
        isInitialOffset: true,
        hasData: true,
        method,
        sendCacheHeaders,
        cacheMaxAge,
        cacheStaleAge,
      });
      headers["etag"] = etag;
      if (matchIfNoneMatch(req.getHeader("if-none-match"), etag)) {
        return withExtraHeaders({ status: 304, headers, body: { kind: "empty" } });
      }
      return withExtraHeaders({
        status: 200,
        headers,
        body: { kind: "text", text: JSON.stringify([snapEndMsg]) },
      });
    }

    if (parsedReq.live && parsedReq.liveSse) {
      return withExtraHeaders(
        serveLiveSsePlan(
          req.getSignal(),
          shape,
          shapeManager,
          parsedReq,
          sseHeartbeatIntervalMs,
          sseTimeoutMs,
          sendCacheHeaders
        )
      );
    }

    if (parsedReq.live) {
      return withExtraHeaders(
        await serveLiveLongPollPlan(
          method,
          req.getSignal(),
          shape,
          shapeManager,
          parsedReq,
          livePollTimeoutMs,
          sendCacheHeaders
        )
      );
    }

    const readRes = shape.readChunkRaw(parsedReq.offset, parsedReq.limit);
    if (!readRes) {
      const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
      return mustRefetchPlan(fresh.handle, sendCacheHeaders);
    }

    // Upstream Electric (`api.ex` line 532): `offset=-1` NEVER sets `up-to-date`!
    const isUpToDate = !readRes.hasMore && parsedReq.offset !== "-1";
    let trailingJson: string | null = null;
    if (isUpToDate) {
      const globalLsn = shapeManager.getGlobalLastSeenLsnString(
        shape.lastSeenLsn
      );
      trailingJson = `{"headers":{"control":"up-to-date","global_last_seen_lsn":${JSON.stringify(globalLsn)}}}`;
    }

    const etag = `"${shape.handle}:${parsedReq.offset}:${readRes.nextOffset}"`;

    const headers = buildShapeResponseHeadersRecord({
      handle: shape.handle,
      offset: readRes.nextOffset,
      schemaJson: shape.currentSchemaJson,
      isLive: false,
      isUpToDate,
      isInitialOffset: parsedReq.offset === "-1",
      hasData: readRes.rawJsonItems.length > 0 || isUpToDate,
      method,
      sendCacheHeaders,
      cacheMaxAge,
      cacheStaleAge,
    });
    headers["etag"] = etag;

    if (matchIfNoneMatch(req.getHeader("if-none-match"), etag)) {
      return withExtraHeaders({ status: 304, headers, body: { kind: "empty" } });
    }

    return withExtraHeaders({
      status: 200,
      headers,
      body: {
        kind: "raw-json-array",
        rawItems: readRes.rawJsonItems,
        trailingJson,
      },
    });
  }
}

export function createElectricHttpHandler(
  options: ElectricHttpHandlerOptions
): (request: Request) => Promise<Response> {
  const coreHandler = createElectricCoreHandler(options);

  return async function handleRequest(request: Request): Promise<Response> {
    const url = new URL(request.url);
    // The handler reads a POST body itself, and a body can be read only once. Hooks
    // get their own copy, so `await request.json()` works in a hook the same way
    // here as it does behind the node:http server (which buffers the body).
    const hasBody = request.body !== null;
    let bodyText: string | undefined;
    let hookRequest: Request | undefined;
    const plan = await coreHandler({
      method: request.method,
      url,
      getHeader(lowerName) {
        return request.headers.get(lowerName);
      },
      async readBodyText() {
        if (bodyText === undefined) bodyText = await request.text();
        return bodyText;
      },
      getSignal() {
        return request.signal;
      },
      toWebRequest() {
        if (!hasBody) return request;
        if (!hookRequest) {
          hookRequest =
            bodyText === undefined
              ? request.clone()
              : new Request(request.url, {
                  method: request.method,
                  headers: request.headers,
                  body: bodyText,
                  signal: request.signal,
                });
        }
        return hookRequest;
      },
    });
    return planToWebResponse(plan);
  };
}

/**
 * When the hook restricts `columns`, a filter or sort the client wrote on any
 * other column still reveals that column: `where=salary > 100000` answers with
 * exactly the rows it is true for. Returns the first such reference, or `null`.
 * Primary key columns are always part of the shape, so they are always allowed.
 */
function findHiddenColumnReference(
  hookColumns: readonly string[],
  relation: RelationInfo,
  clientWhere: string | undefined,
  clientParams: Record<string, unknown> | undefined,
  rawSubset: SubsetParams | undefined
): { field: string; column: string } | null {
  const visible = new Set<string>(hookColumns);
  for (const col of relation.columns) {
    if (col.isKey) visible.add(col.name);
  }

  if (clientWhere) {
    const refs = compileWhereClause(clientWhere, clientParams).referencedColumns;
    for (const col of refs) {
      if (!visible.has(col)) return { field: "where", column: col };
    }
  }

  if (rawSubset) {
    const subset = normalizeAndValidateSubset(rawSubset);
    if (subset.where) {
      const refs = compileWhereClause(subset.where, subset.params).referencedColumns;
      for (const col of refs) {
        if (!visible.has(col)) return { field: "subset.where", column: col };
      }
    }
    if (subset.orderBy) {
      for (const item of parseOrderBySql(subset.orderBy)) {
        if (!visible.has(item.column)) {
          return { field: "subset.order_by", column: item.column };
        }
      }
    }
  }
  return null;
}

/**
 * A hook threw (or misbehaved). The request is denied and the detail goes to the
 * server log only: hook errors routinely carry internal hostnames, SQL, or token
 * library messages that the caller has no business reading.
 */
function authHookFailure(
  hook: "onRequest" | "shape" | "onDelete",
  err: unknown,
  sendCacheHeaders: boolean
): ElectricResponsePlan {
  console.error(
    JSON.stringify({
      level: "error",
      msg: `auth ${hook} hook failed, request denied`,
      error: err instanceof Error ? (err.stack ?? err.message) : String(err),
    })
  );
  return jsonErrorPlan("Internal auth error", 500, sendCacheHeaders);
}

function matchesShapeDefinition(a: ShapeDefinition, b: ShapeDefinition): boolean {
  if (
    a.schema !== b.schema ||
    a.table !== b.table ||
    a.replica !== b.replica ||
    (a.where?.trim() || undefined) !== (b.where?.trim() || undefined)
  ) {
    return false;
  }
  const aCols = a.columns;
  const bCols = b.columns;
  if ((aCols?.length ?? 0) !== (bCols?.length ?? 0)) return false;
  if (aCols && bCols) {
    for (let i = 0; i < aCols.length; i++) {
      if (aCols[i] !== bCols[i]) return false;
    }
  }
  const aParams = a.params;
  const bParams = b.params;
  if (!aParams && !bParams) return true;
  if (!aParams || !bParams) return false;
  const aKeys = Object.keys(aParams);
  const bKeys = Object.keys(bParams);
  if (aKeys.length !== bKeys.length) return false;
  for (const k of aKeys) {
    if (aParams[k] !== bParams[k]) return false;
  }
  return true;
}

function matchIfNoneMatch(headerVal: string | null, etag: string): boolean {
  if (!headerVal) return false;
  const cleanTarget = etag.replace(/^W\//, "").replace(/^"|"$/g, "");
  return headerVal.split(",").some((part) => {
    const trimmed = part.trim();
    if (trimmed === "*") return true;
    const cleanPart = trimmed.replace(/^W\//, "").replace(/^"|"$/g, "");
    return cleanPart === cleanTarget;
  });
}

async function serveSubsetSnapshotPlan(
  method: string,
  shape: ShapeInstance,
  shapeManager: ShapeManager,
  rawSubset: SubsetParams,
  sendCacheHeaders: boolean
): Promise<ElectricResponsePlan> {
  try {
    const { result } = await shapeManager.querySubsetSnapshot(shape, rawSubset);
    const snapshotMark = randomInt(1, 0x7fffffff);
    const snapWire = formatPgSnapshotWire(result.pgSnapshot);
    const metadata: SnapshotMetadata = {
      snapshot_mark: snapshotMark,
      xmin: snapWire.xmin,
      xmax: snapWire.xmax,
      xip_list: snapWire.xip_list,
      database_lsn: result.lsn.toString(10),
    };

    const relPair: [string, string] = [
      shape.currentRelation.schema,
      shape.currentRelation.table,
    ];
    const data = result.rows.map((fullRow) => ({
      key: buildRowKey(shape.currentRelation, fullRow),
      value: shape.projectExternalRow(fullRow),
      headers: {
        operation: "insert" as const,
        relation: relPair,
        snapshot_mark: snapshotMark,
      },
    }));

    const headers = buildShapeResponseHeadersRecord({
      handle: shape.handle,
      offset: shape.currentOffset,
      schemaJson: shape.currentSchemaJson,
      isLive: false,
      isUpToDate: false,
      isInitialOffset: false,
      isSubset: true,
      method,
      sendCacheHeaders,
    });

    return {
      status: 200,
      headers,
      body: { kind: "text", text: JSON.stringify({ metadata, data }) },
    };
  } catch (err) {
    if (err instanceof ShapeValidationError) {
      return validationErrorPlan(err.field, err.reasons, sendCacheHeaders);
    }
    return jsonErrorPlan(
      err instanceof Error ? err.message : "Invalid subset query",
      400,
      sendCacheHeaders
    );
  }
}

interface ParsedShapeRequest {
  definition: ShapeDefinition;
  offset: string;
  handle?: string;
  live: boolean;
  liveSse: boolean;
  cursor?: string;
  logMode: LogMode;
  limit: number;
  subset?: SubsetParams;
}

function parseShapeRequest(
  method: string,
  url: URL,
  postBody: Record<string, unknown> | null,
  defaultLimit: number
): ParsedShapeRequest {
  const sp = url.searchParams;
  const rawTable =
    sp.get("table") ??
    (typeof postBody?.table === "string" ? postBody.table : "");
  const explicitSchema =
    sp.get("schema") ??
    (typeof postBody?.schema === "string" ? postBody.schema : undefined);

  const { schema, table } = parseTableIdentifier(rawTable, explicitSchema);

  const rawOffset = sp.get("offset");
  const offset = rawOffset ?? (method === "POST" ? "-1" : null);
  if (!offset) {
    throw new ShapeValidationError("offset", "can't be blank");
  }
  if (!isValidShapeOffset(offset)) {
    throw new ShapeValidationError("offset", "has invalid format");
  }

  const handle = sp.get("handle") ?? undefined;
  if (offset !== "-1" && offset !== "now" && !handle) {
    throw new ShapeValidationError("handle", "can't be blank when offset != -1");
  }

  const liveParam = sp.get("live");
  const live =
    liveParam !== null && liveParam !== "false" && liveParam !== "0";
  if (live && offset === "-1") {
    throw new ShapeValidationError("live", "can't be true when offset == -1");
  }
  if (live && offset === "now") {
    throw new ShapeValidationError("live", "can't be true when offset is 'now'");
  }

  const liveSseParam =
    sp.get("live_sse") ?? sp.get("experimental_live_sse");
  const liveSse =
    liveSseParam !== null &&
    liveSseParam !== "false" &&
    liveSseParam !== "0";

  const subset = extractSubsetParams(method, sp, postBody);

  if (liveSse && !live && !subset) {
    throw new ShapeValidationError(
      "live_sse",
      "can't be true unless live is also true"
    );
  }

  const where = sp.get("where") ?? undefined;
  const baseParams = extractBaseShapeParams(sp);
  if (Object.keys(baseParams).length > 0) {
    validateSequentialParams(baseParams, "params");
  }

  let columns: string[] | undefined;
  if (sp.has("columns")) {
    columns = parseColumnsParameter(sp.get("columns")!);
  } else if (postBody && "columns" in postBody && postBody.columns !== undefined) {
    if (Array.isArray(postBody.columns)) {
      columns = parseColumnsParameter(postBody.columns);
    } else if (typeof postBody.columns === "string") {
      columns = parseColumnsParameter(postBody.columns);
    } else {
      throw new ShapeValidationError("columns", "has invalid format");
    }
  }

  const rawReplica =
    sp.get("replica") ??
    (typeof postBody?.replica === "string" ? postBody.replica : undefined) ??
    "default";
  if (rawReplica !== "default" && rawReplica !== "full") {
    throw new ShapeValidationError(
      "replica",
      `must be one of 'default' or 'full'`
    );
  }
  const replica: ReplicaMode = rawReplica;

  const rawLog = sp.get("log") ?? "full";
  if (rawLog !== "full" && rawLog !== "changes_only") {
    throw new ShapeValidationError(
      "log",
      `must be one of 'full' or 'changes_only'`
    );
  }

  const rawLimit = sp.get("max_shape_page_size");
  const limit = rawLimit
    ? Math.max(1, Math.min(100_000, Number(rawLimit) || defaultLimit))
    : defaultLimit;

  return {
    definition: {
      schema,
      table,
      where,
      params: Object.keys(baseParams).length > 0 ? baseParams : undefined,
      columns,
      replica,
    },
    offset,
    handle,
    live,
    liveSse,
    cursor: sp.get("cursor") ?? undefined,
    logMode: rawLog,
    limit,
    subset,
  };
}

function extractBaseShapeParams(sp: URLSearchParams): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  const rawJsonParams = sp.get("params");
  if (rawJsonParams) {
    try {
      const parsed = JSON.parse(rawJsonParams) as Record<string, unknown>;
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        Object.assign(out, parsed);
      }
    } catch {
      throw new ShapeValidationError("params", "must be valid JSON object");
    }
  }

  for (const [key, value] of sp.entries()) {
    const bracketMatch = /^params\[([^\]]+)\]$/.exec(key);
    if (bracketMatch) {
      out[bracketMatch[1]!] = value;
      continue;
    }
    const dotMatch = /^params\.(.+)$/.exec(key);
    if (dotMatch) {
      out[dotMatch[1]!] = value;
    }
  }
  return out;
}

const SUBSET_BODY_KEYS = new Set([
  "where",
  "order_by",
  "orderBy",
  "limit",
  "offset",
  "params",
  "where_expr",
  "whereExpr",
  "order_by_expr",
  "orderByExpr",
]);

function extractSubsetParams(
  method: string,
  sp: URLSearchParams,
  postBody: Record<string, unknown> | null
): SubsetParams | undefined {
  let hasAnySubsetParam = method === "POST";
  const subset: SubsetParams = {};

  // 1. Check `subset__*` query parameters
  for (const key of sp.keys()) {
    if (key.startsWith("subset__")) {
      hasAnySubsetParam = true;
      break;
    }
  }

  if (sp.has("subset__where")) {
    subset.where = sp.get("subset__where")!;
  }
  if (sp.has("subset__order_by")) {
    subset.orderBy = sp.get("subset__order_by")!;
  }
  if (sp.has("subset__limit")) {
    const raw = sp.get("subset__limit")!;
    const n = Number(raw);
    if (!Number.isFinite(n) || raw.trim() === "") {
      throw new ShapeValidationError("subset.limit", "must be an integer");
    }
    subset.limit = n;
  }
  if (sp.has("subset__offset")) {
    const raw = sp.get("subset__offset")!;
    const n = Number(raw);
    if (!Number.isFinite(n) || raw.trim() === "") {
      throw new ShapeValidationError("subset.offset", "must be an integer");
    }
    subset.offset = n;
  }
  if (sp.has("subset__where_expr")) {
    try {
      subset.whereExpr = JSON.parse(
        sp.get("subset__where_expr")!
      ) as SerializedExpression;
    } catch {
      throw new ShapeValidationError(
        "subset.where_expr",
        "must be valid JSON"
      );
    }
  }
  if (sp.has("subset__order_by_expr")) {
    try {
      subset.orderByExpr = JSON.parse(
        sp.get("subset__order_by_expr")!
      ) as SerializedOrderByClause[];
    } catch {
      throw new ShapeValidationError(
        "subset.order_by_expr",
        "must be valid JSON"
      );
    }
  }

  const subsetParamsObj: Record<string, unknown> = {};
  if (sp.has("subset__params")) {
    try {
      const parsed = JSON.parse(sp.get("subset__params")!);
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new ShapeValidationError(
          "subset.params",
          "must be a JSON map of parameter indices"
        );
      }
      Object.assign(subsetParamsObj, parsed);
    } catch (err) {
      if (err instanceof ShapeValidationError) throw err;
      throw new ShapeValidationError("subset.params", "must be valid JSON");
    }
  }
  for (const [key, value] of sp.entries()) {
    const m = /^subset__params(?:\[([^\]]+)\]|\.(.+))$/.exec(key);
    if (m) {
      const paramKey = (m[1] ?? m[2])!;
      subsetParamsObj[paramKey] = value;
    }
  }

  // 2. Merge POST body subset fields (`postBody.subset` or top-level `@subset_keys`)
  if (postBody) {
    const bodySource =
      postBody.subset &&
      typeof postBody.subset === "object" &&
      !Array.isArray(postBody.subset)
        ? (postBody.subset as Record<string, unknown>)
        : postBody;

    for (const k of Object.keys(bodySource)) {
      if (SUBSET_BODY_KEYS.has(k)) {
        hasAnySubsetParam = true;
      }
    }

    if (typeof bodySource.where === "string") {
      subset.where = bodySource.where;
    }
    if (typeof bodySource.order_by === "string") {
      subset.orderBy = bodySource.order_by;
    } else if (typeof bodySource.orderBy === "string") {
      subset.orderBy = bodySource.orderBy;
    }

    if (bodySource.limit !== undefined) {
      if (typeof bodySource.limit !== "number") {
        throw new ShapeValidationError("subset.limit", "must be an integer");
      }
      subset.limit = bodySource.limit;
    }
    if (bodySource.offset !== undefined) {
      if (typeof bodySource.offset !== "number") {
        throw new ShapeValidationError("subset.offset", "must be an integer");
      }
      subset.offset = bodySource.offset;
    }

    const rawWhereExpr = bodySource.where_expr ?? bodySource.whereExpr;
    if (rawWhereExpr !== undefined) {
      subset.whereExpr = rawWhereExpr as SerializedExpression;
    }

    const rawOrderByExpr = bodySource.order_by_expr ?? bodySource.orderByExpr;
    if (rawOrderByExpr !== undefined) {
      subset.orderByExpr = rawOrderByExpr as SerializedOrderByClause[];
    }

    if (bodySource.params !== undefined) {
      if (
        !bodySource.params ||
        typeof bodySource.params !== "object" ||
        Array.isArray(bodySource.params)
      ) {
        throw new ShapeValidationError(
          "subset.params",
          "must be an object mapping parameter numbers to values"
        );
      }
      Object.assign(
        subsetParamsObj,
        bodySource.params as Record<string, unknown>
      );
    }
  }

  if (!hasAnySubsetParam) {
    return undefined;
  }

  if (Object.keys(subsetParamsObj).length > 0) {
    subset.params = subsetParamsObj;
  }

  return subset;
}

async function serveLiveLongPollPlan(
  method: string,
  signal: AbortSignal,
  shape: ShapeInstance,
  shapeManager: ShapeManager,
  parsedReq: ParsedShapeRequest,
  timeoutMs: number,
  sendCacheHeaders: boolean
): Promise<ElectricResponsePlan> {
  let immediate = shape.readChunkRaw(parsedReq.offset, parsedReq.limit);
  if (!immediate) {
    const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
    return mustRefetchPlan(fresh.handle, sendCacheHeaders);
  }

  if (immediate.rawJsonItems.length === 0) {
    const waitResult = await shape.waitForChanges(
      parsedReq.offset,
      shapeManager.isDraining ? 0 : timeoutMs,
      signal
    );

    if (waitResult === "invalidated" || shape.isInvalidated) {
      let replacement = shape.nextHandleAfterInvalidation;
      try {
        const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
        replacement = fresh.handle;
      } catch {
        // Ignore
      }
      return mustRefetchPlan(replacement, sendCacheHeaders);
    }

    if (waitResult === "aborted") {
      return {
        status: 204,
        headers: baseCorsHeaders(),
        body: { kind: "empty" },
      };
    }

    immediate = shape.readChunkRaw(parsedReq.offset, parsedReq.limit);
    if (!immediate) {
      const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
      return mustRefetchPlan(fresh.handle, sendCacheHeaders);
    }
  }

  const noChanges = immediate.rawJsonItems.length === 0;
  const isUpToDate = !immediate.hasMore;
  let trailingJson: string | null = null;
  if (isUpToDate) {
    const globalLsn = shapeManager.getGlobalLastSeenLsnString(shape.lastSeenLsn);
    trailingJson = `{"headers":{"control":"up-to-date","global_last_seen_lsn":${JSON.stringify(globalLsn)}}}`;
  }

  const nextCursor = computeNextLiveCursor(parsedReq.cursor, timeoutMs);
  const etag = noChanges
    ? `"${shape.handle}:${parsedReq.offset}:${immediate.nextOffset}:${monotonicEtagNonce++}"`
    : `"${shape.handle}:${parsedReq.offset}:${immediate.nextOffset}"`;

  const headers = buildShapeResponseHeadersRecord({
    handle: shape.handle,
    offset: immediate.nextOffset,
    isLive: true,
    isUpToDate,
    isInitialOffset: false,
    hasData: !noChanges,
    method,
    sendCacheHeaders,
    cursor: nextCursor,
  });
  headers["etag"] = etag;

  return {
    status: 200,
    headers,
    body: {
      kind: "raw-json-array",
      rawItems: immediate.rawJsonItems,
      trailingJson,
    },
  };
}

function serveLiveSsePlan(
  signal: AbortSignal,
  shape: ShapeInstance,
  shapeManager: ShapeManager,
  parsedReq: ParsedShapeRequest,
  heartbeatIntervalMs: number,
  sseTimeoutMs: number,
  sendCacheHeaders: boolean
): ElectricResponsePlan {
  let cursorOffset = parsedReq.offset;
  let closed = false;
  const abortController = new AbortController();

  const onReqAbort = () => {
    closed = true;
    abortController.abort();
  };
  if (signal.aborted) {
    onReqAbort();
  } else {
    signal.addEventListener("abort", onReqAbort, { once: true });
  }

  const computeSseUpToDateLsn = (offsetStr: string): string => {
    const parsed = parseConcreteOffset(offsetStr);
    const rawGlobal = BigInt(
      shapeManager.getGlobalLastSeenLsnString(shape.lastSeenLsn)
    );
    if (!parsed) return rawGlobal.toString(10);
    const minNeeded =
      parsed.opOffset > 0 ? parsed.txOffset + 1n : parsed.txOffset;
    const effective = rawGlobal > minNeeded ? rawGlobal : minNeeded;
    return effective.toString(10);
  };

  const stream = new ReadableStream<Uint8Array>({
    async start(controller) {
      const enqueueSseMessages = (msgs: ShapeLogMessage[]) => {
        for (const msg of msgs) {
          controller.enqueue(
            textEncoder.encode(`data: ${JSON.stringify(msg)}\n\n`)
          );
        }
      };

      const enqueueSseRawItems = (rawItems: string[]) => {
        if (rawItems.length === 0) return;
        const BATCH = 256;
        for (let i = 0; i < rawItems.length; i += BATCH) {
          const slice = rawItems.slice(i, i + BATCH);
          controller.enqueue(
            textEncoder.encode(`data: ${slice.join("\n\ndata: ")}\n\n`)
          );
        }
      };

      const flushPending = (): boolean => {
        while (true) {
          const batch = shape.readChunkRaw(cursorOffset, parsedReq.limit);
          if (!batch) {
            enqueueSseMessages([{ headers: { control: "must-refetch" } }]);
            return false;
          }
          if (batch.rawJsonItems.length === 0) {
            return true;
          }
          cursorOffset = batch.nextOffset;
          enqueueSseRawItems(batch.rawJsonItems);
          if (!batch.hasMore) {
            enqueueSseMessages([
              {
                headers: {
                  control: "up-to-date",
                  global_last_seen_lsn: computeSseUpToDateLsn(cursorOffset),
                },
                offset: cursorOffset as ShapeLogOffset,
              },
            ]);
            return true;
          }
        }
      };

      try {
        if (!flushPending()) {
          controller.close();
          return;
        }

        const startedAt = Date.now();
        while (!closed && !abortController.signal.aborted) {
          const remainingSseLifetime = sseTimeoutMs - (Date.now() - startedAt);
          if (remainingSseLifetime <= 0 || shapeManager.isDraining) {
            // Close idle SSE connection cleanly after `sseTimeoutMs` matching upstream `sse_timeout`,
            // or right away while the server drains for shutdown.
            enqueueSseMessages([
              {
                headers: {
                  control: "up-to-date",
                  global_last_seen_lsn: computeSseUpToDateLsn(cursorOffset),
                },
                offset: cursorOffset as `${string}_${number}`,
              },
            ]);
            break;
          }

          const waitMs = Math.min(heartbeatIntervalMs, remainingSseLifetime);
          const waitRes = await shape.waitForChanges(
            cursorOffset,
            waitMs,
            abortController.signal
          );

          if (closed || abortController.signal.aborted) break;

          if (waitRes === "invalidated" || shape.isInvalidated) {
            void shapeManager
              .getOrCreateShape(parsedReq.definition)
              .catch(() => {});
            enqueueSseMessages([{ headers: { control: "must-refetch" } }]);
            break;
          }

          if (waitRes === "timeout") {
            // A drain wake-up also resolves as "timeout": end the stream with
            // `up-to-date` (top of the loop) instead of sending an eager keep-alive.
            if (shapeManager.isDraining || Date.now() - startedAt >= sseTimeoutMs) {
              continue;
            }
            controller.enqueue(textEncoder.encode(`: keep-alive\n\n`));
            continue;
          }

          if (!flushPending()) {
            break;
          }
        }
      } catch {
        // Client disconnected
      } finally {
        closed = true;
        signal.removeEventListener("abort", onReqAbort);
        try {
          controller.close();
        } catch {
          // Already closed
        }
      }
    },
    cancel() {
      closed = true;
      abortController.abort();
      signal.removeEventListener("abort", onReqAbort);
    },
  });

  const headers = buildShapeResponseHeadersRecord({
    handle: shape.handle,
    offset: shape.currentOffset,
    isLive: true,
    isSse: true,
    isUpToDate: true,
    isInitialOffset: false,
    sendCacheHeaders,
    sseTimeoutMs,
    cursor: computeNextLiveCursor(parsedReq.cursor),
    contentType: "text/event-stream",
  });

  return { status: 200, headers, body: { kind: "sse", stream } };
}

function handleDeleteShapePlan(
  url: URL,
  shapeManager: ShapeManager,
  allowShapeDeletion: boolean,
  sendCacheHeaders: boolean
): ElectricResponsePlan {
  if (!allowShapeDeletion) {
    return jsonErrorPlan("Shape deletion is disabled", 405, sendCacheHeaders);
  }

  const sp = url.searchParams;
  const handle = sp.get("handle") ?? undefined;
  const rawTable = sp.get("table") ?? undefined;

  if (!handle && !rawTable) {
    return validationErrorPlan(
      "handle",
      ["DELETE /v1/shape requires either 'handle' or 'table'"],
      sendCacheHeaders
    );
  }

  let definition: ShapeDefinition | undefined;
  if (rawTable) {
    try {
      const { schema, table } = parseTableIdentifier(
        rawTable,
        sp.get("schema") ?? undefined
      );
      const params = extractBaseShapeParams(sp);
      const columns = sp.has("columns")
        ? parseColumnsParameter(sp.get("columns")!)
        : undefined;
      definition = {
        schema,
        table,
        where: sp.get("where") ?? undefined,
        params: Object.keys(params).length > 0 ? params : undefined,
        columns,
        replica: sp.get("replica") === "full" ? "full" : "default",
      };
    } catch (err) {
      if (err instanceof ShapeValidationError) {
        return validationErrorPlan(err.field, err.reasons, sendCacheHeaders);
      }
      return jsonErrorPlan("Invalid request", 400, sendCacheHeaders);
    }
  }

  if (definition && handle) {
    const active = shapeManager.getActiveShapeByDefinition(definition);
    if (active && active.handle !== handle) {
      return jsonErrorPlan(
        "The specified shape definition and handle do not match.",
        400,
        sendCacheHeaders
      );
    }
    if (!active && !shapeManager.getShapeByHandle(handle)) {
      return jsonErrorPlan("Shape not found", 404, sendCacheHeaders);
    }
  } else if (definition && !handle) {
    const active = shapeManager.getActiveShapeByDefinition(definition);
    if (!active) {
      return jsonErrorPlan("Shape not found", 404, sendCacheHeaders);
    }
  } else if (handle && !shapeManager.getShapeByHandle(handle)) {
    return jsonErrorPlan("Shape not found", 404, sendCacheHeaders);
  }

  shapeManager.deleteShape({ handle, definition });
  return {
    status: 202,
    headers: baseCorsHeaders(),
    body: { kind: "empty" },
  };
}

const MUST_REFETCH_BODY_JSON = JSON.stringify([
  { headers: { control: "must-refetch" } },
]);

function mustRefetchPlan(
  replacementHandle: string | null,
  sendCacheHeaders = true
): ElectricResponsePlan {
  const headers: Record<string, string> = {
    ...BASE_CORS_HEADERS,
    "content-type": "application/json; charset=utf-8",
    "cache-control": sendCacheHeaders
      ? `public, max-age=${replacementHandle ? 60 : 1}, must-revalidate`
      : "max-age=0, private, must-revalidate",
  };
  if (replacementHandle) {
    headers[SHAPE_HANDLE_HEADER] = replacementHandle;
  }
  return {
    status: 409,
    headers,
    body: { kind: "text", text: MUST_REFETCH_BODY_JSON },
  };
}

function validationErrorPlan(
  field: string,
  reasons: string[],
  sendCacheHeaders = true
): ElectricResponsePlan {
  const headers: Record<string, string> = {
    ...BASE_CORS_HEADERS,
    "content-type": "application/json; charset=utf-8",
  };
  if (sendCacheHeaders) {
    headers["cache-control"] = "no-store";
    headers["surrogate-control"] = "no-store";
  }
  return {
    status: 400,
    headers,
    body: {
      kind: "text",
      text: JSON.stringify({
        message: "Invalid request",
        errors: { [field]: reasons },
      }),
    },
  };
}

function jsonPlan(data: unknown, status: number): ElectricResponsePlan {
  return {
    status,
    headers: {
      ...BASE_CORS_HEADERS,
      "content-type": "application/json; charset=utf-8",
    },
    body: { kind: "text", text: JSON.stringify(data) },
  };
}

function jsonErrorPlan(
  message: string,
  status: number,
  sendCacheHeaders = true
): ElectricResponsePlan {
  const headers: Record<string, string> = {
    ...BASE_CORS_HEADERS,
    "content-type": "application/json; charset=utf-8",
  };
  if (sendCacheHeaders) {
    headers["cache-control"] = "no-store";
    headers["surrogate-control"] = "no-store";
  }
  return {
    status,
    headers,
    body: { kind: "text", text: JSON.stringify({ message }) },
  };
}

function planToWebResponse(plan: ElectricResponsePlan): Response {
  switch (plan.body.kind) {
    case "web-response":
      return plan.body.response;
    case "empty":
      return new Response(null, { status: plan.status, headers: plan.headers });
    case "text":
      return new Response(plan.body.text, {
        status: plan.status,
        headers: plan.headers,
      });
    case "sse":
      return new Response(plan.body.stream, {
        status: plan.status,
        headers: plan.headers,
      });
    case "raw-json-array": {
      const { rawItems, trailingJson } = plan.body;
      if (rawItems.length === 0) {
        const body = trailingJson ? `[${trailingJson}]` : "[]";
        return new Response(body, {
          status: plan.status,
          headers: plan.headers,
        });
      }
      if (rawItems.length <= 512) {
        const joined = rawItems.join(",");
        const body = trailingJson
          ? `[${joined},${trailingJson}]`
          : `[${joined}]`;
        return new Response(body, {
          status: plan.status,
          headers: plan.headers,
        });
      }
      const SLICE_BATCH = 256;
      let offset = 0;
      const stream = new ReadableStream<Uint8Array>({
        pull(controller) {
          if (offset === 0) {
            const end = Math.min(SLICE_BATCH, rawItems.length);
            const firstSlice = "[" + rawItems.slice(0, end).join(",");
            offset = end;
            if (offset >= rawItems.length) {
              const suffix = trailingJson ? `,${trailingJson}]` : "]";
              controller.enqueue(textEncoder.encode(firstSlice + suffix));
              controller.close();
            } else {
              controller.enqueue(textEncoder.encode(firstSlice));
            }
            return;
          }

          if (offset < rawItems.length) {
            const end = Math.min(offset + SLICE_BATCH, rawItems.length);
            const sliceStr = "," + rawItems.slice(offset, end).join(",");
            offset = end;
            if (offset >= rawItems.length) {
              const suffix = trailingJson ? `,${trailingJson}]` : "]";
              controller.enqueue(textEncoder.encode(sliceStr + suffix));
              controller.close();
            } else {
              controller.enqueue(textEncoder.encode(sliceStr));
            }
          }
        },
      });
      return new Response(stream, {
        status: plan.status,
        headers: plan.headers,
      });
    }
  }
}
