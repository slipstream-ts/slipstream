/**
 * Web-standard HTTP handler implementing ElectricSQL's `/v1/shape` API,
 * including structured subset snapshots (`GET` `subset__*` & `POST /v1/shape`),
 * `snapshot-end` metadata, byte-size chunking, `changes_only` mode, ETag revalidation,
 * long-polling, and Server-Sent Events (`live_sse`).
 */

import { randomInt } from "node:crypto";
import {
  buildRowKey,
  computeShapeKey,
  getEffectiveKeyColumns,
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
import { validateSequentialParams } from "../where/subset.ts";
import {
  baseCorsHeaders,
  buildShapeResponseHeaders,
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

const textEncoder = new TextEncoder();
let monotonicEtagNonce = 1;

export function createElectricHttpHandler(
  options: ElectricHttpHandlerOptions
): (request: Request) => Promise<Response> {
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

  return async function handleRequest(request: Request): Promise<Response> {
    const requestOrigin = request.headers.get("origin");
    const response = await handleRequestInner(request, requestOrigin);
    return applyCors(response, requestOrigin);
  };

  async function handleRequestInner(
    request: Request,
    requestOrigin: string | null
  ): Promise<Response> {
    let sendCacheHeaders = defaultSendCacheHeaders;
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, {
        status: 204,
        headers: baseCorsHeaders(requestOrigin, allowedCorsOrigins),
      });
    }

    if (normalizedAuth?.onRequest) {
      let intercepted: unknown;
      try {
        const reqForHook = request.body !== null ? request.clone() : request;
        intercepted = await normalizedAuth.onRequest(reqForHook);
      } catch (err) {
        console.error(
          JSON.stringify({
            level: "error",
            msg: "auth onRequest hook threw an exception",
            error: err instanceof Error ? err.message : String(err),
          })
        );
        return jsonError("Internal authentication error", 500, sendCacheHeaders);
      }
      if (intercepted instanceof Response) {
        return ensureAuthResponseCors(intercepted);
      }
      if (intercepted !== undefined && intercepted !== null) {
        console.error(
          JSON.stringify({
            level: "error",
            msg: "auth onRequest hook returned a non-Response value, request denied",
          })
        );
        return jsonError(
          "Auth hook returned an unsupported value",
          500,
          sendCacheHeaders
        );
      }
    }

    if (url.pathname === "/v1/health" && request.method === "GET") {
      const healthy = options.isHealthy ? options.isHealthy() : true;
      return jsonResponse(
        { status: healthy ? "active" : "starting" },
        healthy ? 200 : 503
      );
    }

    if (url.pathname !== "/v1/shape") {
      return jsonResponse({ error: "Not found" }, 404);
    }

    let hasValidSecret = false;
    if (options.secret) {
      const querySecret = url.searchParams.get("secret");
      const authHeader = request.headers.get("authorization");
      const bearer = authHeader?.startsWith("Bearer ")
        ? authHeader.slice(7).trim()
        : null;
      hasValidSecret =
        querySecret === options.secret || bearer === options.secret;
      if (!hasValidSecret && !normalizedAuth?.shape) {
        return jsonError(
          "Unauthorized: invalid or missing secret",
          401,
          sendCacheHeaders
        );
      }
    }

    if (request.method === "DELETE") {
      if (normalizedAuth) {
        if (!hasValidSecret) {
          if (!normalizedAuth.onDelete) {
            return jsonError(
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
                return validationErrorResponse(
                  err.field,
                  err.reasons,
                  sendCacheHeaders
                );
              }
              return jsonError("Invalid request", 400, sendCacheHeaders);
            }
          }
          const delDecision = await normalizedAuth.onDelete({
            request,
            url,
            handle: delHandle,
            shape: delShape,
            hasValidSecret,
          });
          if (delDecision instanceof Response) {
            return ensureAuthResponseCors(delDecision);
          }
          if (delDecision !== true) {
            return jsonError("Forbidden", 403, sendCacheHeaders);
          }
        }
      }
      return handleDeleteShape(
        url,
        shapeManager,
        allowShapeDeletion,
        sendCacheHeaders
      );
    }

    if (request.method !== "GET" && request.method !== "POST") {
      return jsonResponse({ error: `Method ${request.method} not allowed` }, 405);
    }

    let postBody: Record<string, unknown> | null = null;
    let postBodyText: string | null = null;
    if (request.method === "POST") {
      try {
        postBodyText = await request.text();
        if (postBodyText.trim()) {
          const parsed = JSON.parse(postBodyText);
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            return jsonError("Request body must be a JSON object", 400, sendCacheHeaders);
          }
          postBody = parsed as Record<string, unknown>;
        } else {
          postBody = {};
        }
      } catch {
        return jsonError("Invalid JSON body in POST /v1/shape", 400, sendCacheHeaders);
      }
    }

    let parsedReq: ParsedShapeRequest;
    try {
      parsedReq = parseShapeRequest(request.method, url, postBody, defaultPageSize);
    } catch (err) {
      if (err instanceof ShapeValidationError) {
        return validationErrorResponse(err.field, err.reasons, sendCacheHeaders);
      }
      return jsonError(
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
      const hookRequest =
        postBodyText !== null
          ? new Request(request.url, {
              method: request.method,
              headers: request.headers,
              body: postBodyText,
            })
          : request;

      let authResult: ElectricAuthResult;
      try {
        authResult = await normalizedAuth.shape({
          request: hookRequest,
          url,
          method: request.method,
          shape: parsedReq.definition,
          subset: parsedReq.subset,
          hasValidSecret,
        });
      } catch (err) {
        if (err instanceof ShapeValidationError) {
          return validationErrorResponse(err.field, err.reasons, sendCacheHeaders);
        }
        if (err instanceof SqlSyntaxError) {
          return validationErrorResponse("where", [err.message], sendCacheHeaders);
        }
        console.error(
          JSON.stringify({
            level: "error",
            msg: "auth shape hook threw an exception",
            error: err instanceof Error ? err.message : String(err),
          })
        );
        return jsonError(
          "Internal authentication error",
          500,
          sendCacheHeaders
        );
      }

      if (authResult instanceof Response) {
        return ensureAuthResponseCors(authResult);
      }
      if (authResult === false) {
        return jsonError("Forbidden", 403, sendCacheHeaders);
      }
      if (isPrevalidatedAuthTransform(authResult)) {
        authAllowedColumnsSet = authResult.policyAllowedColumnsSet;
        parsedReq.definition = applyAuthTransformToDefinition(
          parsedReq.definition,
          authResult
        );
        if (authResult.cache !== undefined) {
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
            return jsonError(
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
              return validationErrorResponse(
                err.field,
                err.reasons,
                sendCacheHeaders
              );
            }
            if (err instanceof SqlSyntaxError) {
              return validationErrorResponse(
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
              return validationErrorResponse(
                err.field,
                err.reasons,
                sendCacheHeaders
              );
            }
            if (err instanceof SqlSyntaxError) {
              return validationErrorResponse(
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
      }
    }

    if (options.authorizeRequest) {
      const denied = await options.authorizeRequest(request, parsedReq.definition);
      if (denied) return denied;
    }

    const withExtraHeaders = (response: Response): Response => {
      if (!extraAuthHeaders) return response;
      for (const [k, v] of Object.entries(extraAuthHeaders)) {
        response.headers.set(k, v);
      }
      return response;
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
            return validationErrorResponse("where", [msg], sendCacheHeaders);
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
            const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
            if (
              hasExcludedEffectiveKeyColumn(
                fresh.currentRelation,
                authAllowedColumnsSet
              )
            ) {
              return jsonError("Forbidden", 403, sendCacheHeaders);
            }
            replacementHandle = fresh.handle;
          } catch (err) {
            if (err instanceof ShapeValidationError) {
              return validationErrorResponse(err.field, err.reasons, sendCacheHeaders);
            }
          }
          return mustRefetchResponse(replacementHandle, sendCacheHeaders);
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
          return validationErrorResponse("where", [msg], sendCacheHeaders);
        }
      }

      try {
        shape = await shapeManager.getOrCreateShape(parsedReq.definition);
      } catch (err) {
        if (err instanceof ShapeValidationError) {
          return validationErrorResponse(err.field, err.reasons, sendCacheHeaders);
        }
        if (err instanceof DbConfigurationError) {
          return jsonError(err.message, 400, sendCacheHeaders);
        }
        const message =
          err instanceof Error ? err.message : "Failed to initialize shape";
        if (message.toLowerCase().includes("does not exist")) {
          return validationErrorResponse(
            "table",
            [
              `Table "${parsedReq.definition.schema}"."${parsedReq.definition.table}" does not exist. If the table name contains capitals or special characters you must quote it.`,
            ],
            sendCacheHeaders
          );
        }
        return jsonError(message, 400, sendCacheHeaders);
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
      return jsonError("Forbidden", 403, sendCacheHeaders);
    }

    // Structured subset snapshot (`subset__*` or `POST /v1/shape`)
    if (parsedReq.subset) {
      if (parsedReq.liveSse) {
        return jsonError(
          "Subset snapshots are a stable view of data, so SSE is not applicable",
          400,
          sendCacheHeaders
        );
      }
      return withExtraHeaders(
        await serveSubsetSnapshot(
          request,
          shape,
          shapeManager,
          parsedReq.subset,
          sendCacheHeaders
        )
      );
    }

    // `offset=now`: skip history, return immediate `up-to-date` at tip
    if (parsedReq.offset === "now") {
      const globalLsn = shapeManager.getGlobalLastSeenLsnString(shape.lastSeenLsn);
      const upToDateMsg: ControlMessage = {
        headers: {
          control: "up-to-date",
          global_last_seen_lsn: globalLsn,
        },
      };
      const headers = buildShapeResponseHeaders({
        handle: shape.handle,
        offset: shape.currentOffset,
        schemaJson: shape.currentSchemaJson,
        isLive: false,
        isUpToDate: true,
        isInitialOffset: false,
        hasData: false,
        method: request.method,
        sendCacheHeaders,
        cacheMaxAge,
        cacheStaleAge,
      });
      headers.set(
        "etag",
        `"${shape.handle}:now:${shape.currentOffset}:${monotonicEtagNonce++}"`
      );
      return withExtraHeaders(
        new Response(JSON.stringify([upToDateMsg]), {
          status: 200,
          headers,
        })
      );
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
      const etag = `"${shape.handle}:-1:${endOffset}"`;
      const headers = buildShapeResponseHeaders({
        handle: shape.handle,
        offset: endOffset,
        schemaJson: shape.currentSchemaJson,
        isLive: false,
        isUpToDate: false,
        isInitialOffset: true,
        hasData: true,
        method: request.method,
        sendCacheHeaders,
        cacheMaxAge,
        cacheStaleAge,
      });
      headers.set("etag", etag);
      if (matchIfNoneMatch(request.headers.get("if-none-match"), etag)) {
        return withExtraHeaders(new Response(null, { status: 304, headers }));
      }
      return withExtraHeaders(
        new Response(JSON.stringify([snapEndMsg]), {
          status: 200,
          headers,
        })
      );
    }

    if (parsedReq.live && parsedReq.liveSse) {
      return withExtraHeaders(
        serveLiveSse(
          request,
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
        await serveLiveLongPoll(
          request,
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
      return mustRefetchResponse(fresh.handle, sendCacheHeaders);
    }

    // Upstream Electric (`api.ex` line 532): `offset=-1` NEVER sets `up-to-date`!
    const isUpToDate = !readRes.hasMore && parsedReq.offset !== "-1";
    let trailingMessage: ShapeLogMessage | null = null;
    if (isUpToDate) {
      const globalLsn = shapeManager.getGlobalLastSeenLsnString(shape.lastSeenLsn);
      trailingMessage = {
        headers: {
          control: "up-to-date",
          global_last_seen_lsn: globalLsn,
        },
      };
    }

    const etag = `"${shape.handle}:${parsedReq.offset}:${readRes.nextOffset}"`;

    const headers = buildShapeResponseHeaders({
      handle: shape.handle,
      offset: readRes.nextOffset,
      schemaJson: shape.currentSchemaJson,
      isLive: false,
      isUpToDate,
      isInitialOffset: parsedReq.offset === "-1",
      hasData: readRes.rawJsonItems.length > 0 || isUpToDate,
      method: request.method,
      sendCacheHeaders,
      cacheMaxAge,
      cacheStaleAge,
    });
    headers.set("etag", etag);

    if (matchIfNoneMatch(request.headers.get("if-none-match"), etag)) {
      return withExtraHeaders(new Response(null, { status: 304, headers }));
    }

    return withExtraHeaders(
      buildRawJsonArrayResponse(
        readRes.rawJsonItems,
        trailingMessage,
        200,
        headers
      )
    );
  };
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

async function serveSubsetSnapshot(
  request: Request,
  shape: ShapeInstance,
  shapeManager: ShapeManager,
  rawSubset: SubsetParams,
  sendCacheHeaders: boolean
): Promise<Response> {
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

    const headers = buildShapeResponseHeaders({
      handle: shape.handle,
      offset: shape.currentOffset,
      schemaJson: shape.currentSchemaJson,
      isLive: false,
      isUpToDate: false,
      isInitialOffset: false,
      isSubset: true,
      method: request.method,
      sendCacheHeaders,
    });

    return new Response(JSON.stringify({ metadata, data }), {
      status: 200,
      headers,
    });
  } catch (err) {
    if (err instanceof ShapeValidationError) {
      return validationErrorResponse(err.field, err.reasons, sendCacheHeaders);
    }
    return jsonError(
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

async function serveLiveLongPoll(
  request: Request,
  shape: ShapeInstance,
  shapeManager: ShapeManager,
  parsedReq: ParsedShapeRequest,
  timeoutMs: number,
  sendCacheHeaders: boolean
): Promise<Response> {
  let immediate = shape.readChunkRaw(parsedReq.offset, parsedReq.limit);
  if (!immediate) {
    const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
    return mustRefetchResponse(fresh.handle, sendCacheHeaders);
  }

  if (immediate.rawJsonItems.length === 0) {
    const waitResult = await shape.waitForChanges(
      parsedReq.offset,
      timeoutMs,
      request.signal
    );

    if (waitResult === "invalidated" || shape.isInvalidated) {
      let replacement = shape.nextHandleAfterInvalidation;
      try {
        const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
        replacement = fresh.handle;
      } catch {
        // Ignore
      }
      return mustRefetchResponse(replacement, sendCacheHeaders);
    }

    if (waitResult === "aborted") {
      return new Response(null, { status: 204, headers: baseCorsHeaders() });
    }

    immediate = shape.readChunkRaw(parsedReq.offset, parsedReq.limit);
    if (!immediate) {
      const fresh = await shapeManager.getOrCreateShape(parsedReq.definition);
      return mustRefetchResponse(fresh.handle, sendCacheHeaders);
    }
  }

  const noChanges = immediate.rawJsonItems.length === 0;
  const isUpToDate = !immediate.hasMore;
  let trailingMessage: ShapeLogMessage | null = null;
  if (isUpToDate) {
    const globalLsn = shapeManager.getGlobalLastSeenLsnString(shape.lastSeenLsn);
    trailingMessage = {
      headers: {
        control: "up-to-date",
        global_last_seen_lsn: globalLsn,
      },
    };
  }

  const nextCursor = computeNextLiveCursor(parsedReq.cursor, timeoutMs);
  const etag = noChanges
    ? `"${shape.handle}:${parsedReq.offset}:${immediate.nextOffset}:${monotonicEtagNonce++}"`
    : `"${shape.handle}:${parsedReq.offset}:${immediate.nextOffset}"`;

  const headers = buildShapeResponseHeaders({
    handle: shape.handle,
    offset: immediate.nextOffset,
    isLive: true,
    isUpToDate,
    isInitialOffset: false,
    hasData: !noChanges,
    method: request.method,
    sendCacheHeaders,
    cursor: nextCursor,
  });
  headers.set("etag", etag);

  return buildRawJsonArrayResponse(
    immediate.rawJsonItems,
    trailingMessage,
    200,
    headers
  );
}

function serveLiveSse(
  request: Request,
  shape: ShapeInstance,
  shapeManager: ShapeManager,
  parsedReq: ParsedShapeRequest,
  heartbeatIntervalMs: number,
  sseTimeoutMs: number,
  sendCacheHeaders: boolean
): Response {
  let cursorOffset = parsedReq.offset;
  let closed = false;
  const abortController = new AbortController();

  const onReqAbort = () => {
    closed = true;
    abortController.abort();
  };
  request.signal.addEventListener("abort", onReqAbort, { once: true });

  const computeSseUpToDateLsn = (offsetStr: string): string => {
    const parsed = parseConcreteOffset(offsetStr);
    const rawGlobal = BigInt(
      shapeManager.getGlobalLastSeenLsnString(shape.lastSeenLsn)
    );
    if (!parsed) return rawGlobal.toString(10);
    // `@electric-sql/client` derives SSE offset from `${global_last_seen_lsn}_0`.
    // When `opOffset > 0`, bump by 1 byte in LSN space so reconnects at `${lsn}_0`
    // are strictly past all operations of `parsed.txOffset`.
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

        // Send initial up-to-date if no pending entries so fresh SSE streams establish LSN state
        const startedAt = Date.now();
        while (!closed && !abortController.signal.aborted) {
          const remainingSseLifetime = sseTimeoutMs - (Date.now() - startedAt);
          if (remainingSseLifetime <= 0) {
            // Close idle SSE connection cleanly after `sseTimeoutMs` matching upstream `sse_timeout`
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
            if (Date.now() - startedAt >= sseTimeoutMs) {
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
        request.signal.removeEventListener("abort", onReqAbort);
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
      request.signal.removeEventListener("abort", onReqAbort);
    },
  });

  const headers = buildShapeResponseHeaders({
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
  headers.set("connection", "keep-alive");

  return new Response(stream, { status: 200, headers });
}

function handleDeleteShape(
  url: URL,
  shapeManager: ShapeManager,
  allowShapeDeletion: boolean,
  sendCacheHeaders: boolean
): Response {
  if (!allowShapeDeletion) {
    return jsonError("Shape deletion is disabled", 405, sendCacheHeaders);
  }

  const sp = url.searchParams;
  const handle = sp.get("handle") ?? undefined;
  const rawTable = sp.get("table") ?? undefined;

  if (!handle && !rawTable) {
    return validationErrorResponse(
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
        return validationErrorResponse(err.field, err.reasons, sendCacheHeaders);
      }
      return jsonError("Invalid request", 400, sendCacheHeaders);
    }
  }

  if (definition && handle) {
    const active = shapeManager.getActiveShapeByDefinition(definition);
    if (active && active.handle !== handle) {
      return jsonError(
        "The specified shape definition and handle do not match.",
        400,
        sendCacheHeaders
      );
    }
    if (!active && !shapeManager.getShapeByHandle(handle)) {
      return jsonError("Shape not found", 404, sendCacheHeaders);
    }
  } else if (definition && !handle) {
    const active = shapeManager.getActiveShapeByDefinition(definition);
    if (!active) {
      return jsonError("Shape not found", 404, sendCacheHeaders);
    }
  } else if (handle && !shapeManager.getShapeByHandle(handle)) {
    return jsonError("Shape not found", 404, sendCacheHeaders);
  }

  shapeManager.deleteShape({ handle, definition });
  return new Response(null, { status: 202, headers: baseCorsHeaders() });
}

function mustRefetchResponse(
  replacementHandle: string | null,
  sendCacheHeaders = true
): Response {
  const headers = new Headers(baseCorsHeaders());
  headers.set("content-type", "application/json; charset=utf-8");
  if (sendCacheHeaders) {
    const age = replacementHandle ? 60 : 1;
    headers.set("cache-control", `public, max-age=${age}, must-revalidate`);
  } else {
    headers.set("cache-control", "max-age=0, private, must-revalidate");
  }
  if (replacementHandle) {
    headers.set(SHAPE_HANDLE_HEADER, replacementHandle);
  }
  const body: ShapeLogMessage[] = [{ headers: { control: "must-refetch" } }];
  return new Response(JSON.stringify(body), { status: 409, headers });
}

function validationErrorResponse(
  field: string,
  reasons: string[],
  sendCacheHeaders = true
): Response {
  const headers = new Headers(baseCorsHeaders());
  headers.set("content-type", "application/json; charset=utf-8");
  if (sendCacheHeaders) {
    headers.set("cache-control", "no-store");
    headers.set("surrogate-control", "no-store");
  }
  return new Response(
    JSON.stringify({
      message: "Invalid request",
      errors: { [field]: reasons },
    }),
    { status: 400, headers }
  );
}

function buildRawJsonArrayResponse(
  rawItems: string[],
  trailingMessage: ShapeLogMessage | null,
  status: number,
  headers: Headers
): Response {
  const trailingJson = trailingMessage ? JSON.stringify(trailingMessage) : null;
  if (rawItems.length === 0) {
    const body = trailingJson ? `[${trailingJson}]` : "[]";
    return new Response(body, { status, headers });
  }

  // Fast synchronous assembly for modest chunks
  if (rawItems.length <= 512) {
    const joined = rawItems.join(",");
    const body = trailingJson ? `[${joined},${trailingJson}]` : `[${joined}]`;
    return new Response(body, { status, headers });
  }

  // Chunked UTF-8 streaming for large log slices so V8 never allocates one giant string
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

  return new Response(stream, { status, headers });
}

function jsonResponse(data: unknown, status: number): Response {
  const headers = new Headers(baseCorsHeaders());
  headers.set("content-type", "application/json; charset=utf-8");
  return new Response(JSON.stringify(data), { status, headers });
}

function jsonError(
  message: string,
  status: number,
  sendCacheHeaders = true
): Response {
  const headers = new Headers(baseCorsHeaders());
  headers.set("content-type", "application/json; charset=utf-8");
  if (sendCacheHeaders) {
    headers.set("cache-control", "no-store");
    headers.set("surrogate-control", "no-store");
  }
  return new Response(JSON.stringify({ message }), { status, headers });
}
