/**
 * Web-standard HTTP handler implementing ElectricSQL's `/v1/shape` API,
 * including structured subset snapshots (`GET` `subset__*` & `POST /v1/shape`),
 * `snapshot-end` metadata, byte-size chunking, `changes_only` mode, ETag revalidation,
 * long-polling, and Server-Sent Events (`live_sse`).
 */

import { randomInt } from "node:crypto";
import {
  applyCorsToPlan,
  checkSecretAuth,
  DEFAULT_STREAMING_JSON_CHAR_THRESHOLD,
  isTransientDatabaseError,
  jsonErrorPlan,
  jsonPlan,
  initialChangesOnlyPlan,
  MAX_REQUEST_BODY_BYTES,
  mustRefetchPlan,
  PayloadTooLargeError,
  rawJsonArrayExceedsChars,
  retryableUnavailablePlan,
  runOnRequestHook,
  serveSyncStreamPlan,
  STREAMING_JSON_SLICE_TARGET_CHARS,
  syncPlanToWebResponse,
  transientDatabaseErrorPlan,
  yieldRawJsonArraySlices,
  type SyncResponseBody,
  type SyncResponsePlan,
  type SyncStreamSource,
} from "./sync-protocol.ts";
export {
  DEFAULT_STREAMING_JSON_CHAR_THRESHOLD,
  isTransientDatabaseError,
  PayloadTooLargeError,
  rawJsonArrayExceedsChars,
  STREAMING_JSON_SLICE_TARGET_CHARS,
  yieldRawJsonArraySlices,
};
import {
  buildRowKey,
  computeShapeKey,
  getEffectiveKeyColumns,
  parseColumnsParameter,
  parseTableIdentifier,
  ShapeValidationError,
} from "../engine/key.ts";
import type { LiveQueryManager } from "../live/live-query-manager.ts";
import {
  createLiveQueryShapeBackend,
  type ShapeBackend,
  type ShapeHandleView,
} from "../live/shape-adapter.ts";
import {
  isValidShapeOffset,
  parseConcreteOffset,
  type ShapeLogOffset,
} from "../offset.ts";
import { DbConfigurationError } from "../pg/publication-manager.ts";
import { PostgresQueryError } from "../pg/wire.ts";
import { rowSecurityRefusalMessage } from "../pg/row-security.ts";
import { formatPgSnapshotWire } from "../pg/xid.ts";
import { isStorageWriteError } from "../storage/errors.ts";
import { hasOwn } from "../own-keys.ts";
import { SubsetAnswerOffsets } from "./subset-answer-offsets.ts";
import type {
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
import { parseWhereClause } from "../where/parser.ts";
import { validateParamsUsed, validateSequentialParams } from "../where/subset.ts";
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
  isPrevalidatedAuthTransform,
  normalizeElectricAuth,
  validateClientFilterScope,
  type ElectricAuthConfig,
  type ElectricAuthResult,
  type NormalizedElectricAuth,
} from "./auth.ts";

export interface ElectricHttpHandlerOptions {
  /** Shape backend (optional when `liveQueryManager` is provided). */
  shapeManager?: ShapeBackend;
  /** Unified single-engine backend: runs `/v1/shape` directly on `LiveQueryManager`. */
  liveQueryManager?: LiveQueryManager;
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
  /** True while the store cannot write: `/v1/health` answers 503. */
  isStorageFailing?: () => boolean;
  /** Called when a request failed because the store could not write. */
  onStorageWriteError?: () => void;
  /** True once `/v1/health` should report `{"status":"draining"}` (e.g. during pre-drain LB cutover). */
  isDraining?: () => boolean;
  /** False before the initial replication slot check completes on boot, answering `/v1/shape` with 503 Retry-After: 1. */
  isReady?: () => boolean;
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

export type ElectricResponseBodyPlan = SyncResponseBody;
export type ElectricResponsePlan = SyncResponsePlan;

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
  const subsetAnswerOffsets = new SubsetAnswerOffsets();
  const shapeManager: ShapeBackend = options.liveQueryManager
    ? createLiveQueryShapeBackend(options.liveQueryManager)
    : options.shapeManager!;
  if (!shapeManager) {
    throw new Error(
      "createElectricCoreHandler requires either `liveQueryManager` or `shapeManager`"
    );
  }

  const isDraining = () => shapeManager.isDraining;

  // Share the methods across subscribers without retaining a request closure
  // or caching extra state for idle shapes.
  class ShapeSource implements SyncStreamSource {
    readonly shape: ShapeHandleView;
    readonly definition: ShapeDefinition;

    constructor(shape: ShapeHandleView, definition: ShapeDefinition) {
      this.shape = shape;
      this.definition = definition;
    }

    get handle() { return this.shape.handle; }
    get isInvalidated() { return this.shape.isInvalidated; }
    get nextHandleAfterInvalidation() { return this.shape.nextHandleAfterInvalidation; }
    getLatestOffset() { return this.shape.currentOffset; }
    getSchemaJson() { return this.shape.currentSchemaJson; }
    getGlobalLastSeenLsnString() {
      return shapeManager.getGlobalLastSeenLsnString(this.shape.lastSeenLsn);
    }
    readChunkRaw(afterOffset: string, limit: number) {
      return this.shape.readChunkRaw(afterOffset, limit);
    }
    waitForChanges(afterOffset: string, timeoutMs: number, signal?: AbortSignal) {
      return this.shape.waitForChanges(afterOffset, timeoutMs, signal);
    }
    async recreateOnInvalidation() {
      return (await shapeManager.getOrCreateShape(this.definition)).handle;
    }
    holdForBacklog() { return shapeManager.holdForBacklog?.() ?? null; }
  }

  return async function handleCoreRequest(
    req: ElectricRequestView
  ): Promise<ElectricResponsePlan> {
    const requestOrigin = req.getHeader("origin");
    const plan = await handleCoreRequestInner(req, requestOrigin);
    return applyCorsToPlan(plan, requestOrigin, allowedCorsOrigins);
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
      const intercepted = await runOnRequestHook(
        normalizedAuth.onRequest,
        () => req.toWebRequest(),
        sendCacheHeaders
      );
      if (intercepted) return intercepted;
    }

    if (url.pathname === "/v1/health" && method === "GET") {
      if (shapeManager.isDraining || options.isDraining?.()) {
        return jsonPlan({ status: "draining" }, 503);
      }
      if (options.isStorageFailing?.()) {
        return jsonPlan({ status: "storage_unavailable" }, 503);
      }
      const healthy = options.isHealthy ? options.isHealthy() : true;
      return jsonPlan(
        { status: healthy ? "active" : "starting" },
        healthy ? 200 : 503
      );
    }

    if (url.pathname !== "/v1/shape") {
      return jsonPlan({ error: "Not found" }, 404);
    }

    if (shapeManager.isDraining) {
      return retryableUnavailablePlan(
        "Server is shutting down, retry shortly",
        sendCacheHeaders
      );
    }

    if (options.isReady && !options.isReady()) {
      return retryableUnavailablePlan(
        "Sync service is starting replication, retry shortly",
        sendCacheHeaders
      );
    }

    const hasValidSecret = checkSecretAuth(
      url,
      req.getHeader("authorization"),
      options.secret
    );
    // True when only the `Authorization` header proved the secret. The URL then
    // carries no credential, so a shared cache keyed on the URL would replay the
    // response to callers without the secret (#73): such responses stay `private`.
    const secretOnlyInHeader = Boolean(
      options.secret &&
        hasValidSecret &&
        !checkSecretAuth(url, null, options.secret)
    );
    if (secretOnlyInHeader) sendCacheHeaders = false;
    if (options.secret) {
      const canDelegateToAuth =
        Boolean(normalizedAuth?.shape) ||
        (method === "DELETE" && Boolean(normalizedAuth?.onDelete));
      if (!hasValidSecret && !canDelegateToAuth) {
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
              const params = extractBaseShapeParams(sp, url.search);
              const columns = sp.has("columns")
                ? parseColumnsParameter(sp.get("columns")!)
                : undefined;
              delShape = {
                schema,
                table,
                where: sp.get("where") ?? undefined,
                params,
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
          let delDecision: unknown;
          try {
            delDecision = await normalizedAuth.onDelete({
              request: req.toWebRequest(),
              url,
              handle: delHandle,
              shape: delShape,
              hasValidSecret,
            });
          } catch (err) {
            console.error(
              JSON.stringify({
                level: "error",
                msg: "auth onDelete hook threw an exception",
                error: err instanceof Error ? err.message : String(err),
              })
            );
            return jsonErrorPlan(
              "Internal authentication error",
              500,
              sendCacheHeaders
            );
          }
          if (delDecision instanceof Response) {
            return {
              status: delDecision.status,
              headers: {},
              body: { kind: "web-response", response: delDecision },
            };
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
      const text = await req.readBodyText();
      if (Buffer.byteLength(text, "utf8") > MAX_REQUEST_BODY_BYTES) {
        return jsonPlan({ error: "Payload too large" }, 413);
      }
      try {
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
    let authAllowedColumnsSet: ReadonlySet<string> | undefined;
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
        if (err instanceof SqlSyntaxError) {
          return validationErrorPlan("where", [err.message], sendCacheHeaders);
        }
        console.error(
          JSON.stringify({
            level: "error",
            msg: "auth shape hook threw an exception",
            error: err instanceof Error ? err.message : String(err),
          })
        );
        return jsonErrorPlan(
          "Internal authentication error",
          500,
          sendCacheHeaders
        );
      }

      if (authResult instanceof Response) {
        return {
          status: authResult.status,
          headers: {},
          body: { kind: "web-response", response: authResult },
        };
      }
      if (authResult === false) {
        return jsonErrorPlan("Forbidden", 403, sendCacheHeaders);
      }
      if (isPrevalidatedAuthTransform(authResult)) {
        authAllowedColumnsSet = authResult.policyAllowedColumnsSet;
        parsedReq.definition = applyAuthTransformToDefinition(
          parsedReq.definition,
          authResult
        );
        if (authResult.cache !== undefined && !secretOnlyInHeader) {
          sendCacheHeaders = authResult.cache === "public";
        }
        extraAuthHeaders = authResult.headers;
      } else {
        if (
          authResult !== true &&
          authResult !== null &&
          authResult !== undefined
        ) {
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

        const hookReplacedWhere =
          authResult !== null &&
          typeof authResult === "object" &&
          "where" in authResult;
        const hookAllowedColumnsSet =
          authResult !== null &&
          typeof authResult === "object" &&
          Array.isArray(authResult.columns)
            ? new Set(authResult.columns)
            : undefined;

        if (!hasValidSecret) {
          authAllowedColumnsSet = hookAllowedColumnsSet;
          try {
            validateClientFilterScope({
              table: parsedReq.definition.table,
              clientWhere: hookReplacedWhere ? undefined : clientWhere,
              clientParams,
              subset: parsedReq.subset,
              allowedColumnsSet: hookAllowedColumnsSet,
            });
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
          if (authResult.cache !== undefined && !secretOnlyInHeader) {
            sendCacheHeaders = authResult.cache === "public";
          }
          extraAuthHeaders = authResult.headers;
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
      for (const [k, v] of Object.entries(extraAuthHeaders)) {
        plan.headers[k.toLowerCase()] = v;
      }
      return plan;
    };

    let shape: ShapeHandleView;

    if (parsedReq.handle) {
      const byHandle = shapeManager.getShapeByHandle(parsedReq.handle);
      if (
        byHandle &&
        !byHandle.isInvalidated &&
        matchesShapeDefinition(byHandle.definition, parsedReq.definition)
      ) {
        shape = byHandle;
      } else {
        const requestedShapeKey = computeShapeKey(parsedReq.definition);
        if (
          byHandle &&
          !byHandle.isInvalidated &&
          byHandle.shapeKey === requestedShapeKey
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

          // Only carry over `nextHandleAfterInvalidation` if the supplied handle actually
          // belonged to this same shape definition (never leak another tenant's handle).
          let replacementHandle =
            byHandle && byHandle.shapeKey === requestedShapeKey
              ? byHandle.nextHandleAfterInvalidation ?? null
              : null;
          try {
            const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
            if (
              hasExcludedEffectiveKeyColumn(
                fresh.currentRelation,
                authAllowedColumnsSet
              )
            ) {
              return jsonErrorPlan("Forbidden", 403, sendCacheHeaders);
            }
            replacementHandle = fresh.handle;
          } catch (err) {
            if (err instanceof ShapeValidationError) {
              return validationErrorPlan(err.field, err.reasons, sendCacheHeaders);
            }
            if (isComeBackLaterError(err)) {
              return retryableUnavailablePlan(err.message, sendCacheHeaders);
            }
            const unavailable = serviceUnavailablePlanFor(
              err,
              sendCacheHeaders,
              options.onStorageWriteError
            );
            if (unavailable) return unavailable;
          }
          return mustRefetchPlan(replacementHandle, sendCacheHeaders);
        }
      }
    } else {
      const existingActive = shapeManager.getActiveShapeByDefinition(
        parsedReq.definition
      );
      if (existingActive) {
        shape = existingActive;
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
          if (isStorageWriteError(err)) {
            return storageUnavailablePlan(err, sendCacheHeaders, options.onStorageWriteError);
          }
          if (err instanceof DbConfigurationError) {
            if (err.type === "table_lock_timeout") {
              // Another session holds the table; nothing is wrong with the request.
              const plan = retryableUnavailablePlan(err.message, sendCacheHeaders);
              plan.headers["retry-after"] = String(
                Math.max(1, Math.ceil((err.retryAfterMs ?? 1000) / 1000))
              );
              return plan;
            }
            return jsonErrorPlan(err.message, 400, sendCacheHeaders);
          }
          // Too many new shapes at once (#163), or another "come back later": 503 with
          // Retry-After, which clients retry, never a 400, which they give up on.
          if (isComeBackLaterError(err)) {
            return retryableUnavailablePlan(err.message, sendCacheHeaders);
          }
          const message =
            err instanceof Error ? err.message : "Failed to initialize shape";
          // Only a missing table: Postgres words a missing column, type or function the same
          // way, and those are problems with the where clause.
          if (/\brelation\b.*\bdoes not exist/i.test(message)) {
            const missing = missingRelation(message);
            const { schema, table } = parsedReq.definition;
            if (missing && !sameRelation(missing, schema, table)) {
              // A table named inside the where clause (a subquery), not the shape's own.
              return validationErrorPlan(
                "where",
                [
                  `Table ${formatMissingRelation(missing)} in the where clause does not exist. A table name without a schema means the one in "public"; write the schema to use another. If the table name contains capitals or special characters you must quote it.`,
                ],
                sendCacheHeaders
              );
            }
            return validationErrorPlan(
              "table",
              [
                `Table "${schema}"."${table}" does not exist. If the table name contains capitals or special characters you must quote it.`,
              ],
              sendCacheHeaders
            );
          }
          if (isTransientDatabaseError(err)) {
            logCancelledRead(err, parsedReq.definition);
            return transientDatabaseErrorPlan(sendCacheHeaders);
          }
          return jsonErrorPlan(rowSecurityRefusalMessage(err) ?? message, 400, sendCacheHeaders);
        }
      }
    }

    if (shape.isHibernated && shapeManager.ensureShapeAwake) {
      try {
        await shapeManager.ensureShapeAwake(shape);
      } catch (err) {
        if (isTransientDatabaseError(err)) {
          return transientDatabaseErrorPlan(sendCacheHeaders);
        }
        if (isComeBackLaterError(err)) {
          return retryableUnavailablePlan(err.message, sendCacheHeaders);
        }
        return jsonErrorPlan(
          err instanceof Error ? err.message : "Failed to wake shape",
          500,
          sendCacheHeaders
        );
      }
      if (shape.isInvalidated) {
        let replacementHandle = shape.nextHandleAfterInvalidation ?? null;
        try {
          const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
          replacementHandle = fresh.handle;
        } catch {
          // Best-effort replacement handle
        }
        return mustRefetchPlan(replacementHandle, sendCacheHeaders);
      }
    }

    if (
      hasExcludedEffectiveKeyColumn(
        shape.currentRelation,
        authAllowedColumnsSet
      )
    ) {
      console.error(
        JSON.stringify({
          level: "error",
          msg: "auth columns ceiling excludes effective row-key column on PK-less table, request denied",
          table: `${shape.currentRelation.schema}.${shape.currentRelation.table}`,
        })
      );
      return jsonErrorPlan("Forbidden", 403, sendCacheHeaders);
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
          parsedReq.offset,
          subsetAnswerOffsets,
          sendCacheHeaders
        )
      );
    }

    // `offset=-1` with `log=changes_only`: emit initial `snapshot-end` at `initialSnapshotEndOffset`
    if (parsedReq.offset === "-1" && parsedReq.logMode === "changes_only") {
      const pgSnap = shape.currentPgSnapshot ?? {
        xmin: 0n,
        xmax: 0n,
        xipList: [],
      };
      return withExtraHeaders(initialChangesOnlyPlan({
        handle: shape.handle,
        offset: shape.initialSnapshotEndOffset,
        schemaJson: shape.currentSchemaJson,
        snapshot: formatPgSnapshotWire(pgSnap),
        method, sendCacheHeaders,
        ifNoneMatch: req.getHeader("if-none-match"),
      }));
    }

    const streamPlan = await serveSyncStreamPlan({
      source: new ShapeSource(shape, parsedReq.definition),
      method,
      signal: req.getSignal(),
      offset: parsedReq.offset,
      live: parsedReq.live,
      liveSse: parsedReq.liveSse,
      limit: parsedReq.limit,
      cursor: parsedReq.cursor ?? null,
      ifNoneMatch: req.getHeader("if-none-match"),
      livePollTimeoutMs,
      sseHeartbeatIntervalMs,
      sseTimeoutMs,
      isDraining,
      sendCacheHeaders,
      cacheMaxAge,
      cacheStaleAge,
    });
    if (!streamPlan) {
      let replacementHandle: string | null = null;
      try {
        const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
        replacementHandle = fresh.handle;
      } catch (err) {
        if (err instanceof ShapeValidationError) {
          return validationErrorPlan(err.field, err.reasons, sendCacheHeaders);
        }
        if (isComeBackLaterError(err)) {
          return retryableUnavailablePlan(err.message, sendCacheHeaders);
        }
        const unavailable = serviceUnavailablePlanFor(
          err,
          sendCacheHeaders,
          options.onStorageWriteError
        );
        if (unavailable) return unavailable;
      }
      return mustRefetchPlan(replacementHandle, sendCacheHeaders);
    }

    return withExtraHeaders(streamPlan);
  };
}

export function createElectricHttpHandler(
  options: ElectricHttpHandlerOptions
): (request: Request) => Promise<Response> {
  return webHandlerFromCore(createElectricCoreHandler(options));
}

export function webHandlerFromCore(
  coreHandler: ReturnType<typeof createElectricCoreHandler>
): (request: Request) => Promise<Response> {
  return async function handleRequest(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const hasBody = request.body !== null;
    let bodyText: string | undefined;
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
        return bodyText === undefined
          ? request.clone()
          : new Request(request.url, {
              method: request.method,
              headers: request.headers,
              body: bodyText,
              signal: request.signal,
            });
      },
    });
    return syncPlanToWebResponse(plan);
  };
}

/**
 * An error that means "come back later" (`statusCode` 503), such as too many new shapes being
 * built at once (#163). Answered with 503 and Retry-After, which clients retry.
 */
function isComeBackLaterError(err: unknown): err is Error {
  return (
    err instanceof Error && (err as { statusCode?: number }).statusCode === 503
  );
}

function hasExcludedEffectiveKeyColumn(
  relation: RelationInfo,
  allowedColumnsSet: ReadonlySet<string> | undefined
): boolean {
  if (!allowedColumnsSet) return false;
  for (const keyCol of getEffectiveKeyColumns(relation)) {
    if (!allowedColumnsSet.has(keyCol.name)) {
      return true;
    }
  }
  return false;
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
    if (!hasOwn(bParams, k) || aParams[k] !== bParams[k]) return false;
  }
  return true;
}

async function serveSubsetSnapshotPlan(
  method: string,
  shape: ShapeHandleView,
  shapeManager: ShapeBackend,
  rawSubset: SubsetParams,
  requestOffset: string,
  answerOffsets: SubsetAnswerOffsets,
  sendCacheHeaders: boolean
): Promise<ElectricResponsePlan> {
  // The answer's handle and offset are fixed before the query takes its snapshot (#159);
  // the rules are in subset-answer-offsets.ts.
  const handle = shape.handle;
  const answer = answerOffsets.begin(handle, requestOffset, shape.currentOffset);
  try {
    const offset = answer.offset;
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
      handle,
      offset,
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
    const unavailable = serviceUnavailablePlanFor(err, sendCacheHeaders);
    if (unavailable) return unavailable;
    return jsonErrorPlan(
      rowSecurityRefusalMessage(err) ?? (err instanceof Error ? err.message : "Invalid subset query"),
      400,
      sendCacheHeaders
    );
  } finally {
    answer.end();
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

  const rawSearch = url.search;
  const subset = extractSubsetParams(method, sp, rawSearch, postBody);

  if (liveSse && !live && !subset) {
    throw new ShapeValidationError(
      "live_sse",
      "can't be true unless live is also true"
    );
  }

  const where = sp.get("where") ?? undefined;
  const baseParams = extractBaseShapeParams(sp, rawSearch);
  if (baseParams) {
    validateSequentialParams(baseParams, "params");
    if (where !== undefined) {
      let whereAst;
      try {
        whereAst = parseWhereClause(where);
      } catch {
        // A where clause that does not parse is reported as such when the shape is resolved.
      }
      if (whereAst) validateParamsUsed(whereAst, baseParams, "params");
    }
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
      params: baseParams,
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

function extractBaseShapeParams(
  sp: URLSearchParams,
  rawSearch: string
): Record<string, unknown> | undefined {
  if (!rawSearch.includes("params") && !rawSearch.includes("%")) {
    return undefined;
  }
  let out: Record<string, unknown> | undefined;
  const ensureOut = (): Record<string, unknown> => {
    if (!out) out = Object.create(null) as Record<string, unknown>;
    return out;
  };
  const forbiddenKeys = new Set(["__proto__", "constructor", "prototype"]);
  const rawJsonParams = sp.get("params");
  if (rawJsonParams) {
    try {
      const parsed = JSON.parse(rawJsonParams) as Record<string, unknown>;
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        const target = ensureOut();
        for (const [k, v] of Object.entries(parsed)) {
          if (forbiddenKeys.has(k)) {
            throw new ShapeValidationError("params", `invalid parameter key "${k}"`);
          }
          target[k] = v;
        }
      }
    } catch (err) {
      if (err instanceof ShapeValidationError) throw err;
      throw new ShapeValidationError("params", "must be valid JSON object");
    }
  }

  for (const [key, value] of sp.entries()) {
    if (!key.startsWith("params")) continue;
    const bracketMatch = /^params\[([^\]]+)\]$/.exec(key);
    if (bracketMatch) {
      const paramKey = bracketMatch[1]!;
      if (forbiddenKeys.has(paramKey)) {
        throw new ShapeValidationError("params", `invalid parameter key "${paramKey}"`);
      }
      ensureOut()[paramKey] = value;
      continue;
    }
    const dotMatch = /^params\.(.+)$/.exec(key);
    if (dotMatch) {
      (out ??= {})[dotMatch[1]!] = value;
    }
  }
  return out && Object.keys(out).length > 0 ? out : undefined;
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
  rawSearch: string,
  postBody: Record<string, unknown> | null
): SubsetParams | undefined {
  const mayHaveQuerySubset =
    rawSearch.includes("subset__") || rawSearch.includes("%");
  if (method !== "POST" && !postBody && !mayHaveQuerySubset) {
    return undefined;
  }

  let hasQuerySubsetParam = false;
  if (mayHaveQuerySubset) {
    for (const key of sp.keys()) {
      if (key.startsWith("subset__")) {
        hasQuerySubsetParam = true;
        break;
      }
    }
  }
  if (method !== "POST" && !postBody && !hasQuerySubsetParam) {
    return undefined;
  }

  let hasAnySubsetParam = method === "POST" || hasQuerySubsetParam;
  const subset: SubsetParams = {};
  // No prototype: keys come from the request, and `Object.assign` with a `__proto__`
  // member would otherwise replace the prototype instead of adding a member (issue 306).
  const subsetParamsObj = Object.create(null) as Record<string, unknown>;

  if (hasQuerySubsetParam) {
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
      if (!key.startsWith("subset__params")) continue;
      const m = /^subset__params(?:\[([^\]]+)\]|\.(.+))$/.exec(key);
      if (m) {
        const paramKey = (m[1] ?? m[2])!;
        subsetParamsObj[paramKey] = value;
      }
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

function handleDeleteShapePlan(
  url: URL,
  shapeManager: ShapeBackend,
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
      const params = extractBaseShapeParams(sp, url.search);
      const columns = sp.has("columns")
        ? parseColumnsParameter(sp.get("columns")!)
        : undefined;
      definition = {
        schema,
        table,
        where: sp.get("where") ?? undefined,
        params,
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
/**
 * The relation a "does not exist" message names: our own `Relation "s"."t" does not exist`,
 * or Postgres's `relation "t" does not exist` / `relation "s.t" does not exist` (42P01).
 */
function missingRelation(message: string): { schema?: string; table: string } | undefined {
  const ours = /\brelation "((?:[^"]|"")*)"\."((?:[^"]|"")*)" does not exist/i.exec(message);
  if (ours) return { schema: ours[1]!.replace(/""/g, '"'), table: ours[2]!.replace(/""/g, '"') };
  const pg = /\brelation "([^"]*)" does not exist/i.exec(message);
  if (!pg) return undefined;
  const name = pg[1]!;
  const dot = name.lastIndexOf(".");
  // Postgres prints a qualified name as schema.table without quoting either part.
  return dot > 0 ? { schema: name.slice(0, dot), table: name.slice(dot + 1) } : { table: name };
}

function sameRelation(
  missing: { schema?: string; table: string },
  schema: string,
  table: string
): boolean {
  return missing.table === table && (missing.schema === undefined || missing.schema === schema);
}

function formatMissingRelation(missing: { schema?: string; table: string }): string {
  return missing.schema === undefined
    ? `"${missing.table}"`
    : `"${missing.schema}"."${missing.table}"`;
}

/**
 * Postgres cancelled one of our reads (57014: a statement timeout, a cancel by an operator or
 * `pg_cancel_backend`). The server's connections lift the role's statement timeout, so this
 * should be rare; when it repeats the client only ever sees 503, so the log has to say why.
 */
function logCancelledRead(err: unknown, def: { schema: string; table: string }): void {
  if (!(err instanceof Error)) return;
  const sqlState =
    err instanceof PostgresQueryError
      ? err.code
      : /^Postgres query error \(([0-9A-Z]{5})\)/.exec(err.message)?.[1];
  if (sqlState !== "57014") return;
  console.warn(
    JSON.stringify({
      level: "warn",
      msg: "Postgres cancelled the first read of a shape; the client is told to retry",
      table: `${def.schema}.${def.table}`,
      sqlstate: sqlState,
      error: err.message,
    })
  );
}

/**
 * The server cannot store what it needs to answer (volume full, I/O error). That is the
 * server's condition: 503 so clients keep retrying and resume once there is room. The
 * SQLite text goes to the log, not to the client.
 */
function storageUnavailablePlan(
  err: unknown,
  sendCacheHeaders: boolean,
  onStorageWriteError?: () => void
): ElectricResponsePlan {
  onStorageWriteError?.();
  console.error(
    JSON.stringify({
      level: "warn",
      msg: "shape request could not be stored",
      error: err instanceof Error ? err.message : String(err),
    })
  );
  return retryableUnavailablePlan(
    "Storage is temporarily unavailable, retry shortly",
    sendCacheHeaders
  );
}

/** 503 for a failure that is the server's condition (storage or database), else null. */
function serviceUnavailablePlanFor(
  err: unknown,
  sendCacheHeaders: boolean,
  onStorageWriteError?: () => void
): ElectricResponsePlan | null {
  if (isStorageWriteError(err)) {
    return storageUnavailablePlan(err, sendCacheHeaders, onStorageWriteError);
  }
  if (isTransientDatabaseError(err)) return transientDatabaseErrorPlan(sendCacheHeaders);
  return null;
}
