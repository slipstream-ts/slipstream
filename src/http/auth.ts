/**
 * Optional in-process Auth & Declarative Row-Level Table Policies (`slipstream.config.ts`).
 *
 * Eliminates the need to deploy a separate backend proxy in front of `Slipstream`:
 * users verify Clerk / JWT / session tokens directly in-process and declare
 * fail-closed per-table row policies (`where`) and column ceilings (`columns`)
 * with Postgres RLS-style automatic policy enforcement across nested `IN (SELECT ...)` subqueries.
 */

import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { scanSync } from "libpg-query";
import {
  parseTableIdentifier,
  ShapeValidationError,
} from "../engine/key.ts";
import type { ReplicaMode, ShapeDefinition, SubsetParams } from "../types.ts";
import { compileWhereClause } from "../where/evaluator.ts";
import { setOwn } from "../own-keys.ts";
import {
  SqlSyntaxError,
  tokenizeWhereClause,
  type Token,
} from "../where/lexer.ts";
import {
  parseWhereClause,
  type WhereAst,
} from "../where/parser.ts";
import {
  normalizeAndValidateSubset,
  parseOrderBySql,
  validateSequentialParams,
} from "../where/subset.ts";
import { normalizeCors, type CorsConfig } from "./headers.ts";
import { checkNumber } from "../settings.ts";
import {
  invalidLiveQueryAuthTransformReason,
  normalizeLiveAuthParams,
  type SlipstreamLiveQueryAuthFn,
  type SlipstreamLiveQueryAuthTransform,
  type LiveQueryHttpHandlerOptions,
  type LiveQueryTableSecurityPolicy,
} from "../live/http-handler.ts";
import {
  ensurePgParserLoaded,
  LiveSqlSyntaxError,
  LiveSqlValidationError,
  parseLiveSelectSync,
} from "../live/pg-ast.ts";

export const PREVALIDATED_AUTH_TRANSFORM = Symbol.for(
  "slipstream-ts.prevalidatedAuthTransform"
);

export type AuthParamsInput = Record<string, unknown> | readonly unknown[];

export interface SlipstreamAuthContext {
  /** Incoming Web-standard Request (compatible with `@clerk/backend` `authenticateRequest(request)`) */
  readonly request: Request;
  /** Parsed request URL */
  readonly url: URL;
  /** HTTP method (`"GET"` | `"POST"`) */
  readonly method: string;
  /** Client-requested shape definition */
  readonly shape: Readonly<ShapeDefinition>;
  /** Optional structured subset query parameters */
  readonly subset?: Readonly<SubsetParams>;
  /** `true` when `SLIPSTREAM_SECRET` is configured and matched `?secret=` or `Bearer` */
  readonly hasValidSecret: boolean;
}

export interface SlipstreamDeleteAuthContext {
  readonly request: Request;
  readonly url: URL;
  readonly handle?: string;
  /**
   * The shape that would be deleted. With a known `handle` this is the definition stored
   * for it, including any `where` the `shape` hook added, whatever else the request says.
   * Otherwise it is the definition in the request.
   */
  readonly shape?: Readonly<ShapeDefinition>;
  readonly hasValidSecret: boolean;
}

export interface SlipstreamShapeAuthTransform {
  /** Override target PostgreSQL schema */
  schema?: string;
  /** Override target PostgreSQL table */
  table?: string;
  /** Replace the client's `where` clause completely */
  where?: string;
  /** Positional parameters (`[val1, val2]` or `{ "1": val1, "2": val2 }`) for `where` */
  params?: AuthParamsInput;
  /**
   * Safely `AND` a server-enforced SQL predicate onto any client `where` clause,
   * parenthesizing both sides and automatically shifting `$1..$n` parameter indices.
   */
  andWhere?:
    | string
    | {
        sql: string;
        params?: AuthParamsInput;
      };
  /** Override or restrict projected columns */
  columns?: string[];
  /** Override replica mode (`"default"` | `"full"`) */
  replica?: ReplicaMode;
  /**
   * Override `Cache-Control` visibility for this shape response:
   * - `"private"` (default when `slipstream.config.ts` is active): prevents cross-user CDN caching
   * - `"public"`: emits upstream Electric's CDN-friendly `public, max-age=..., stale-while-revalidate=...` headers
   */
  cache?: "private" | "public";
  /** Extra HTTP headers to attach to the `/v1/shape` response */
  headers?: Record<string, string>;
}

export interface PrevalidatedSlipstreamAuthTransform
  extends SlipstreamShapeAuthTransform {
  readonly [PREVALIDATED_AUTH_TRANSFORM]: true;
  readonly normalizedParams?: Record<string, unknown>;
  readonly policyAllowedColumnsSet?: ReadonlySet<string>;
}

export type SlipstreamAuthResult =
  | Response
  | SlipstreamShapeAuthTransform
  | boolean
  | void
  | null
  | undefined;

export type SlipstreamAuthFn = (
  ctx: SlipstreamAuthContext
) => SlipstreamAuthResult | Promise<SlipstreamAuthResult>;

export type { SlipstreamEvent } from "../server-events.ts";

export interface ServerSettings {
  cors?: CorsConfig;
  /** Off unless enabled explicitly. Requires a dashboard-only password when enabled. */
  dashboard?: { enabled?: boolean; password?: string; path?: string };
  limits?: {
    maxQueries?: number;
    /** Applies to identities supplied by an auth hook. Shared secrets use only maxQueries. */
    queriesPerIdentity?: number;
    queryGraceMs?: number;
    idleMs?: number;
    expireMs?: number;
    maxEvaluationMs?: number;
    maxValueBytes?: number;
    maxBuiltBytes?: number;
  };
}

interface ServerHooks extends ServerSettings {
  /** Best-effort server notifications, independent of request authorization. */
  onEvent?: import("../server-events.ts").EventHook;
}

export interface SlipstreamAuthConfigObject extends ServerHooks {
  /** Optional raw HTTP middleware invoked before `/v1/health` or `/v1/shape` routing */
  onRequest?: (
    request: Request
  ) =>
    | Response
    | void
    | null
    | undefined
    | Promise<Response | void | null | undefined>;
  /** Authorize and/or transform `GET` and `POST /v1/shape` requests */
  shape?: SlipstreamAuthFn;
  /**
   * Authorize `DELETE /v1/shape` requests when `SLIPSTREAM_SECRET` was not supplied.
   * When omitted, client `DELETE /v1/shape` calls without `SLIPSTREAM_SECRET` are rejected (`403`).
   */
  onDelete?: (
    ctx: SlipstreamDeleteAuthContext
  ) =>
    | Response
    | boolean
    | void
    | null
    | undefined
    | Promise<Response | boolean | void | null | undefined>;
  /** Authorize, resolve named queries, or tenant-scope `GET` and `POST /v1/query` requests */
  query?: SlipstreamLiveQueryAuthFn;
  /**
   * Authorize `DELETE /v1/query` requests when `SLIPSTREAM_SECRET` was not supplied.
   * When omitted, client `DELETE /v1/query` calls without `SLIPSTREAM_SECRET` are rejected (`403`).
   */
  onDeleteQuery?: LiveQueryHttpHandlerOptions["authorizeDeleteQuery"];
}

// ============================================================================
// Declarative RLS-Style Table Policies (`defineConfig({ authenticate, tables })`)
// ============================================================================

export type SlipstreamWhereScalar = string | number | boolean | bigint;

export type SlipstreamWhereValue =
  | SlipstreamWhereScalar
  | null
  | readonly SlipstreamWhereScalar[];

export type SlipstreamWhereRecord = Readonly<Record<string, SlipstreamWhereValue>>;

export interface SlipstreamWhereSql {
  readonly sql: string;
  readonly params?: AuthParamsInput;
}

/**
 * Row-level policy predicate for a table:
 * - Object shorthand: `{ user_id: user.id, org_id: user.orgIds, deleted_at: null }`
 * - SQL + params: `{ sql: "owner_id = $1 OR is_public = true", params: [user.id] }`
 * - Static SQL string: `"is_public = true"`
 */
export type SlipstreamTableWhere =
  | string
  | SlipstreamWhereSql
  | SlipstreamWhereRecord;

export interface SlipstreamBaseTablePolicy {
  /**
   * Ceiling of columns clients may project or reference in `where`, subqueries, or `subset__*`.
   * Include primary key column(s) so clients can filter or order by them.
   * If a client requests a narrower `columns` subset, it is intersected against this list.
   */
  columns?: readonly string[];
  /** Override replica mode (`"default"` | `"full"`) */
  replica?: ReplicaMode;
  /**
   * Override `Cache-Control` visibility for this table:
   * - `"private"` (default for authenticated or personalized tables)
   * - `"public"` (default for static `public: true` tables)
   */
  cache?: "private" | "public";
}

export interface SlipstreamAuthenticatedTablePolicy<TUser = unknown>
  extends SlipstreamBaseTablePolicy {
  public?: false;
  /** Optional gate check after `authenticate` succeeds (`false` -> `403`, or custom `Response`) */
  allow?:
    | boolean
    | ((
        user: TUser,
        ctx: SlipstreamAuthContext
      ) => boolean | Response | Promise<boolean | Response>);
  /**
   * Row-level restriction `AND`ed onto every direct request or `IN (SELECT ...)` subquery touching this table:
   * - Object shorthand: `(user) => ({ user_id: user.id, org_id: user.orgIds })`
   * - Parameterized SQL: `(user) => ({ sql: "org_id = $1 OR is_public = true", params: [user.orgId] })`
   * - Static SQL: `"published = true"`
   */
  where?:
    | SlipstreamTableWhere
    | ((
        user: TUser,
        ctx: SlipstreamAuthContext
      ) => SlipstreamTableWhere | Promise<SlipstreamTableWhere>);
  /** Extra HTTP headers to attach to `/v1/shape` responses when this is the top-level table */
  headers?:
    | Record<string, string>
    | ((
        user: TUser,
        ctx: SlipstreamAuthContext
      ) =>
        | Record<string, string>
        | undefined
        | Promise<Record<string, string> | undefined>);
}

export interface SlipstreamPublicTablePolicy<TUser = unknown>
  extends SlipstreamBaseTablePolicy {
  /** Allow unauthenticated access; static public tables default to `Cache-Control: public` */
  public: true;
  allow?:
    | boolean
    | ((
        user: TUser | null,
        ctx: SlipstreamAuthContext
      ) => boolean | Response | Promise<boolean | Response>);
  where?:
    | SlipstreamTableWhere
    | ((
        user: TUser | null,
        ctx: SlipstreamAuthContext
      ) => SlipstreamTableWhere | Promise<SlipstreamTableWhere>);
  headers?:
    | Record<string, string>
    | ((
        user: TUser | null,
        ctx: SlipstreamAuthContext
      ) =>
        | Record<string, string>
        | undefined
        | Promise<Record<string, string> | undefined>);
}

export type SlipstreamTablePolicy<TUser = unknown> =
  | SlipstreamAuthenticatedTablePolicy<TUser>
  | SlipstreamPublicTablePolicy<TUser>;

export type InferAuthUser<TAuthReturn> = Exclude<
  Awaited<TAuthReturn>,
  Response | false | null | undefined | void
>;

export interface SlipstreamPolicyAuthConfigWithAuth<TAuthReturn> extends ServerHooks {
  /**
   * Verify the incoming request once and return a user/session context.
   * Returning `null`, `undefined`, or `false` rejects non-public tables with `401 Unauthorized`.
   * Returning a `Response` applies the configured CORS policy to that response.
   */
  authenticate: (request: Request, ctx: SlipstreamAuthContext) => TAuthReturn;
  /**
   * Fail-closed allowlist of accessible tables (`"todos"` -> `"public"."todos"`, or `"schema.table"`).
   * Any table not listed in `tables` is automatically rejected with `403 Forbidden` (both directly and in subqueries).
   */
  tables: Record<
    string,
    SlipstreamTablePolicy<NoInfer<InferAuthUser<TAuthReturn>>>
  >;
  onRequest?: SlipstreamAuthConfigObject["onRequest"];
  onDelete?: SlipstreamAuthConfigObject["onDelete"];
  query?: SlipstreamAuthConfigObject["query"];
  onDeleteQuery?: SlipstreamAuthConfigObject["onDeleteQuery"];
}

export interface SlipstreamPolicyAuthConfigWithoutAuth extends ServerHooks {
  authenticate?: undefined;
  /**
   * Fail-closed allowlist of accessible tables (`"todos"` -> `"public"."todos"`, or `"schema.table"`).
   * Non-public tables without an `authenticate` hook are rejected with `401 Unauthorized`.
   */
  tables: Record<
    string,
    SlipstreamPublicTablePolicy<null> | SlipstreamAuthenticatedTablePolicy<undefined>
  >;
  onRequest?: SlipstreamAuthConfigObject["onRequest"];
  onDelete?: SlipstreamAuthConfigObject["onDelete"];
  query?: SlipstreamAuthConfigObject["query"];
  onDeleteQuery?: SlipstreamAuthConfigObject["onDeleteQuery"];
}

export interface SlipstreamPolicyAuthConfig<TUser = unknown> extends ServerHooks {
  authenticate?: (
    request: Request,
    ctx: SlipstreamAuthContext
  ) =>
    | TUser
    | Response
    | false
    | null
    | undefined
    | Promise<TUser | Response | false | null | undefined>;
  tables: Record<string, SlipstreamTablePolicy<TUser>>;
  onRequest?: SlipstreamAuthConfigObject["onRequest"];
  onDelete?: SlipstreamAuthConfigObject["onDelete"];
  query?: SlipstreamAuthConfigObject["query"];
  onDeleteQuery?: SlipstreamAuthConfigObject["onDeleteQuery"];
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type SlipstreamAuthConfig =
  | SlipstreamAuthFn
  | SlipstreamAuthConfigObject
  | SlipstreamPolicyAuthConfig<any>;

export interface NormalizedSlipstreamAuth extends ServerHooks {
  onRequest?: SlipstreamAuthConfigObject["onRequest"];
  shape?: SlipstreamAuthFn;
  onDelete?: SlipstreamAuthConfigObject["onDelete"];
  query?: SlipstreamAuthConfigObject["query"];
  onDeleteQuery?: SlipstreamAuthConfigObject["onDeleteQuery"];
}

export const DEFAULT_CONFIG_FILENAMES = [
  "slipstream.config.ts",
  "slipstream.config.mts",
  "slipstream.config.js",
  "slipstream.config.mjs",
] as const;

/**
 * Type-safe helper for authoring a `slipstream.config.ts` module.
 */
export function defineConfig(config: SlipstreamAuthFn): SlipstreamAuthFn;
export function defineConfig<TAuthReturn>(
  config: SlipstreamPolicyAuthConfigWithAuth<TAuthReturn>
): SlipstreamPolicyAuthConfigWithAuth<TAuthReturn>;
export function defineConfig(
  config: SlipstreamPolicyAuthConfigWithoutAuth
): SlipstreamPolicyAuthConfigWithoutAuth;
export function defineConfig(
  config: SlipstreamAuthConfigObject
): SlipstreamAuthConfigObject;
export function defineConfig(config: SlipstreamAuthConfig): SlipstreamAuthConfig {
  return config;
}

const ALLOWED_POLICY_TOP_KEYS: ReadonlySet<string> = new Set([
  "authenticate",
  "tables",
  "onRequest",
  "onDelete",
  "query",
  "onDeleteQuery",
  "dashboard",
  "cors",
  "limits",
  "onEvent",
]);

const ALLOWED_HOOK_TOP_KEYS: ReadonlySet<string> = new Set([
  "shape",
  "onRequest",
  "onDelete",
  "query",
  "onDeleteQuery",
  "dashboard",
  "cors",
  "limits",
  "onEvent",
]);

const ALLOWED_TABLE_POLICY_KEYS: ReadonlySet<string> = new Set([
  "public",
  "allow",
  "where",
  "columns",
  "replica",
  "cache",
  "headers",
]);

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return false;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

const SUPPORTED_CLIENT_WHERE_FUNCTIONS: ReadonlySet<string> = new Set([
  "COALESCE",
  "NULLIF",
  "GREATEST",
  "LEAST",
  "LIKE",
  "ILIKE",
  "LOWER",
  "UPPER",
  "LENGTH",
  "CHAR_LENGTH",
  "CHARACTER_LENGTH",
  "TRIM",
  "BTRIM",
  "ABS",
  "CONCAT",
]);

function normalizeJsonSafeParamValue(val: unknown): unknown {
  if (typeof val === "bigint") {
    return val.toString();
  }
  if (Array.isArray(val)) {
    return val.map(normalizeJsonSafeParamValue);
  }
  return val;
}

function assertSupportedFunctionsInAst(ast: WhereAst, field: string): void {
  switch (ast.kind) {
    case "call":
      if (!SUPPORTED_CLIENT_WHERE_FUNCTIONS.has(ast.fnName)) {
        throw new ShapeValidationError(
          field,
          `Unknown or unsupported function ${ast.fnName}/${ast.args.length}`
        );
      }
      for (const arg of ast.args) {
        assertSupportedFunctionsInAst(arg, field);
      }
      break;
    case "row_tuple":
    case "array":
      for (const el of ast.elements) assertSupportedFunctionsInAst(el, field);
      break;
    case "unary":
    case "is":
    case "cast":
      assertSupportedFunctionsInAst(ast.expr, field);
      break;
    case "binary":
    case "is_distinct":
    case "quantified":
      assertSupportedFunctionsInAst(ast.left, field);
      assertSupportedFunctionsInAst(ast.right, field);
      break;
    case "in":
      assertSupportedFunctionsInAst(ast.expr, field);
      for (const item of ast.list) assertSupportedFunctionsInAst(item, field);
      break;
    case "in_subquery":
      assertSupportedFunctionsInAst(ast.expr, field);
      if (ast.subquery.whereAst) {
        assertSupportedFunctionsInAst(ast.subquery.whereAst, field);
      }
      break;
    case "between":
      assertSupportedFunctionsInAst(ast.expr, field);
      assertSupportedFunctionsInAst(ast.low, field);
      assertSupportedFunctionsInAst(ast.high, field);
      break;
    case "like":
      assertSupportedFunctionsInAst(ast.expr, field);
      assertSupportedFunctionsInAst(ast.pattern, field);
      break;
    case "literal":
    case "param":
    case "const":
    case "column":
      break;
  }
}

function quoteIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

class AuthPolicyDeniedError extends Error {
  public readonly status: number;
  constructor(message: string, status = 403) {
    super(message);
    this.name = "AuthPolicyDeniedError";
    this.status = status;
  }
}

interface ParamSpan {
  readonly start: number;
  readonly end: number;
  readonly index: number;
}

interface CompiledPredicate {
  readonly sql: string;
  readonly params?: Record<string, unknown>;
  readonly paramCount: number;
  readonly paramSpans: readonly ParamSpan[];
}

interface CompiledTablePolicy {
  readonly mapKey: string;
  readonly schema: string;
  readonly table: string;
  readonly isPublic: boolean;
  readonly hasDynamicCallbacks: boolean;
  readonly allow?: SlipstreamTablePolicy["allow"];
  readonly where?: SlipstreamTablePolicy["where"];
  readonly staticWhere?: CompiledPredicate | null;
  readonly columns?: readonly string[];
  readonly allowedColumnsSet?: ReadonlySet<string>;
  readonly replica?: ReplicaMode;
  readonly cache: "private" | "public";
  readonly headers?: SlipstreamTablePolicy["headers"];
}

/**
 * Shifts `$1..$k` in a `CompiledPredicate` by `offset` using pre-recorded token spans
 * in O(paramCount) string slices with zero re-lexing.
 */
function shiftCompiledPredicateSql(
  pred: CompiledPredicate,
  offset: number
): string {
  if (offset === 0 || pred.paramSpans.length === 0) {
    return pred.sql;
  }
  let out = "";
  let cursor = 0;
  for (const span of pred.paramSpans) {
    out += pred.sql.slice(cursor, span.start);
    out += `$${span.index + offset}`;
    cursor = span.end;
  }
  out += pred.sql.slice(cursor);
  return out;
}

export function compileWhereRecordToSql(
  record: SlipstreamWhereRecord
): CompiledPredicate | null {
  if (!isPlainObject(record)) {
    throw new AuthPolicyDeniedError(
      "Table policy `where` object must be a plain object"
    );
  }

  const entries = Object.entries(record);
  if (entries.length === 0) {
    return null;
  }

  const clauses: Array<{
    prefix: string;
    suffix: string;
    paramIndex?: number;
  }> = [];
  const params: Record<string, unknown> = {};
  let paramIdx = 0;

  for (const [col, val] of entries) {
    if (!col || col.trim().length === 0) {
      throw new AuthPolicyDeniedError(
        "Table policy `where` contains an empty column name"
      );
    }
    if (val === undefined) {
      throw new AuthPolicyDeniedError(
        `Table policy \`where\` value for column "${col}" is undefined`
      );
    }

    const quotedCol = quoteIdent(col);

    if (val === null) {
      clauses.push({ prefix: `${quotedCol} IS NULL`, suffix: "" });
      continue;
    }

    if (Array.isArray(val)) {
      const cleanArr: Array<string | number | boolean> = [];
      for (const elem of val) {
        if (
          typeof elem !== "string" &&
          typeof elem !== "boolean" &&
          typeof elem !== "bigint" &&
          (typeof elem !== "number" || !Number.isFinite(elem))
        ) {
          throw new AuthPolicyDeniedError(
            `Table policy \`where\` array for column "${col}" contains an invalid element`
          );
        }
        cleanArr.push(typeof elem === "bigint" ? elem.toString() : elem);
      }
      paramIdx++;
      // Single-element array `[x]` compiles to `"col" = $N` so `ShapeManager` indexes
      // it in O(1) WAL hash-routing buckets rather than falling back to O(N) `ANY($N)`.
      if (cleanArr.length === 1) {
        params[String(paramIdx)] = cleanArr[0]!;
        clauses.push({
          prefix: `${quotedCol} = `,
          suffix: "",
          paramIndex: paramIdx,
        });
      } else {
        params[String(paramIdx)] = cleanArr;
        clauses.push({
          prefix: `${quotedCol} = ANY(`,
          suffix: ")",
          paramIndex: paramIdx,
        });
      }
      continue;
    }

    if (
      typeof val === "string" ||
      typeof val === "boolean" ||
      typeof val === "bigint" ||
      (typeof val === "number" && Number.isFinite(val))
    ) {
      paramIdx++;
      params[String(paramIdx)] =
        typeof val === "bigint" ? val.toString() : val;
      clauses.push({
        prefix: `${quotedCol} = `,
        suffix: "",
        paramIndex: paramIdx,
      });
      continue;
    }

    throw new AuthPolicyDeniedError(
      `Table policy \`where\` value for column "${col}" has unsupported type`
    );
  }

  const wrapParens = clauses.length > 1;
  const paramSpans: ParamSpan[] = [];
  let sql = "";

  for (let i = 0; i < clauses.length; i++) {
    if (i > 0) sql += " AND ";
    const c = clauses[i]!;
    if (wrapParens) sql += "(";
    sql += c.prefix;
    if (c.paramIndex !== undefined) {
      const placeholder = `$${c.paramIndex}`;
      const start = sql.length;
      sql += placeholder;
      paramSpans.push({
        start,
        end: start + placeholder.length,
        index: c.paramIndex,
      });
    }
    sql += c.suffix;
    if (wrapParens) sql += ")";
  }

  return {
    sql,
    params: paramIdx > 0 ? params : undefined,
    paramCount: paramIdx,
    paramSpans,
  };
}

function compileServerWhereSql(
  rawSqlInput: string,
  rawParams?: AuthParamsInput
): CompiledPredicate | null {
  const rawSql = rawSqlInput.trim();

  if (rawParams !== undefined) {
    const values = Array.isArray(rawParams)
      ? rawParams
      : isPlainObject(rawParams)
        ? Object.values(rawParams)
        : null;
    if (!values) {
      throw new AuthPolicyDeniedError(
        "Table policy `where.params` must be an array or plain object"
      );
    }
    for (const v of values) {
      if (v === undefined) {
        throw new AuthPolicyDeniedError(
          "Table policy `where.params` contains an undefined value"
        );
      }
    }
  }

  const normalizedParams = normalizeAuthParams(rawParams);
  const paramCount = normalizedParams ? Object.keys(normalizedParams).length : 0;

  if (!rawSql) {
    if (paramCount > 0) {
      throw new AuthPolicyDeniedError(
        "Table policy `where` supplied `params` with an empty SQL string"
      );
    }
    return null;
  }

  parseWhereClause(rawSql);
  const tokens = tokenizeWhereClause(rawSql);
  const paramSpans: ParamSpan[] = [];
  let highest = 0;
  for (const tok of tokens) {
    if (tok.type === "PARAM") {
      const idx = Number(tok.value);
      if (idx > highest) highest = idx;
      paramSpans.push({
        start: tok.position,
        end: tok.endPosition,
        index: idx,
      });
    }
  }
  if (highest > paramCount) {
    throw new AuthPolicyDeniedError(
      `Table policy \`where\` references $${highest} but only ${paramCount} parameter(s) were supplied`
    );
  }

  return {
    sql: rawSql,
    params: normalizedParams,
    paramCount,
    paramSpans,
  };
}

function compileLiveQueryTableWhereInput(
  input: SlipstreamTableWhere
): CompiledPredicate | null {
  try {
    return compileTableWhereInput(input);
  } catch (err) {
    // Allow full PostgreSQL expressions (such as `EXISTS (...)`, JSONB operators, etc.) in dynamic
    // `tables.*.where` predicates on `/v1/query` when `/v1/shape`'s subset `parseWhereClause` rejects syntax.
    if (!(err instanceof SqlSyntaxError)) {
      throw err;
    }
    const rawSql =
      typeof input === "string"
        ? input.trim()
        : isPlainObject(input) && typeof input.sql === "string"
          ? input.sql.trim()
          : null;
    if (rawSql === null) throw err;
    const rawParams =
      isPlainObject(input) && "sql" in input
        ? (input.params as AuthParamsInput | undefined)
        : undefined;
    const normalizedParams = normalizeAuthParams(rawParams);
    const paramCount = normalizedParams ? Object.keys(normalizedParams).length : 0;
    if (!rawSql) {
      if (paramCount > 0) {
        throw new AuthPolicyDeniedError(
          "Table policy `where` supplied `params` with an empty SQL string"
        );
      }
      return null;
    }
    parseLiveSelectSync(`SELECT 1 WHERE ${rawSql}`, "public");
    const scanned = scanSync(rawSql);
    const buf = Buffer.from(rawSql, "utf8");
    const paramSpans: ParamSpan[] = [];
    let highest = 0;
    for (const tok of scanned.tokens ?? []) {
      if (tok.tokenName === "PARAM") {
        const idx = Number(buf.subarray(tok.start, tok.end).toString("utf8").slice(1));
        if (idx > highest) highest = idx;
        paramSpans.push({
          start: tok.start,
          end: tok.end,
          index: idx,
        });
      }
    }
    if (highest > paramCount) {
      throw new AuthPolicyDeniedError(
        `Table policy \`where\` references $${highest} but only ${paramCount} parameter(s) were supplied`
      );
    }
    return {
      sql: rawSql,
      params: normalizedParams,
      paramCount,
      paramSpans,
    };
  }
}

function derivePrincipalIdFromUserAndPolicies(
  user: unknown,
  tablePolicies: Readonly<Record<string, LiveQueryTableSecurityPolicy>>
): string | undefined {
  let userHint: string | undefined;
  if (user && typeof user === "object") {
    const rec = user as Record<string, unknown>;
    const candidate = rec.id ?? rec.userId ?? rec.sub;
    if (typeof candidate === "string" && candidate.length > 0) {
      userHint = candidate;
    } else if (typeof candidate === "number" && Number.isFinite(candidate)) {
      userHint = String(candidate);
    }
  }
  if (userHint) {
    return userHint;
  }
  const keys = Object.keys(tablePolicies).sort();
  const scoped: Record<string, unknown> = {};
  let hasWhere = false;
  for (const k of keys) {
    const tp = tablePolicies[k]!;
    if (tp.where !== undefined) {
      setOwn(scoped, k, tp.where);
      hasWhere = true;
    }
  }
  if (hasWhere) {
    return createHash("sha256")
      .update(JSON.stringify(scoped), "utf8")
      .digest("hex")
      .slice(0, 24);
  }
  return undefined;
}

export function compileTableWhereInput(
  input: SlipstreamTableWhere
): CompiledPredicate | null {
  if (typeof input === "string") {
    return compileServerWhereSql(input);
  }
  if (isPlainObject(input)) {
    if ("sql" in input) {
      if (typeof input.sql !== "string") {
        throw new AuthPolicyDeniedError(
          "Table policy `where.sql` must be a SQL string"
        );
      }
      for (const k of Object.keys(input)) {
        if (k !== "sql" && k !== "params") {
          throw new AuthPolicyDeniedError(
            `Table policy \`where\` SQL object contains unknown key "${k}"`
          );
        }
      }
      return compileServerWhereSql(
        input.sql,
        input.params as AuthParamsInput | undefined
      );
    }
    return compileWhereRecordToSql(input as SlipstreamWhereRecord);
  }
  throw new AuthPolicyDeniedError(
    "Table policy `where` must be a `{ column: value }` object, a SQL string, or `{ sql, params }`"
  );
}

function highestParamFromTokens(tokens: readonly Token[]): number {
  let highest = 0;
  for (const tok of tokens) {
    if (tok.type === "PARAM") {
      const n = Number(tok.value);
      if (n > highest) highest = n;
    }
  }
  return highest;
}

function assertValidColumnQualifier(
  qualifier: string | undefined,
  schema: string,
  table: string,
  alias?: string
): void {
  if (qualifier === undefined) return;
  if (alias !== undefined) {
    if (qualifier !== alias) {
      throw new ShapeValidationError(
        "where",
        `Invalid column qualifier "${qualifier}" in subquery on table "${table}"`
      );
    }
    return;
  }
  if (qualifier !== table && qualifier !== `${schema}.${table}`) {
    throw new ShapeValidationError(
      "where",
      `Invalid column qualifier "${qualifier}" on table "${table}"`
    );
  }
}

/**
 * Validates column qualifiers and rewrites every column reference (`col`, `alias.col`,
 * `tbl.col`, `schema.tbl.col`) in the flat token slice `[sliceStartIdx, sliceEndIdx)`
 * (which contains no `SELECT ... FROM` headers) to `"schema"."table"."col"`.
 *
 * Explicit 2-part qualification guarantees PostgreSQL never resolves an unqualified
 * column inside a subquery as a correlated reference to an outer table's hidden column,
 * and allows stripping subquery aliases (`AS p`) cleanly so server policies using
 * table-qualified SQL (`projects.org_id = $1`) and standalone dependency snapshots both work.
 */
function qualifyAndValidateTokenSlice(
  tokens: readonly Token[],
  rawSql: string,
  sliceStartIdx: number,
  sliceEndIdx: number,
  sliceEndCharPos: number,
  scope: { schema: string; table: string; alias?: string; tableQual: string }
): string {
  if (sliceStartIdx >= sliceEndIdx) {
    return "";
  }
  let out = "";
  let charCursor = tokens[sliceStartIdx]!.position;
  let k = sliceStartIdx;

  while (k < sliceEndIdx) {
    const t = tokens[k]!;

    // `expr::type[(precision, ...)]` — type name after `::` is not a column
    if (t.type === "CAST") {
      k++;
      if (k < sliceEndIdx) k++;
      if (k < sliceEndIdx && tokens[k]!.type === "LPAREN") {
        let depth = 1;
        k++;
        while (k < sliceEndIdx && depth > 0) {
          if (tokens[k]!.type === "LPAREN") depth++;
          else if (tokens[k]!.type === "RPAREN") depth--;
          k++;
        }
      }
      continue;
    }

    if (t.type === "IDENT" || t.type === "QUOTED_IDENT") {
      // Typed string literal (`uuid '...'`, `timestamptz '...'`)
      if (t.type === "IDENT" && tokens[k + 1]?.type === "STRING") {
        k += 2;
        continue;
      }
      // Function call (`lower(col)`, `coalesce(a, b)`) — arguments inside `(...)` are still visited
      if (t.type === "IDENT" && tokens[k + 1]?.type === "LPAREN") {
        k++;
        continue;
      }

      const parts = [t.value];
      let endIdx = k;
      while (
        endIdx + 2 < sliceEndIdx &&
        tokens[endIdx + 1]?.type === "DOT" &&
        (tokens[endIdx + 2]?.type === "IDENT" ||
          tokens[endIdx + 2]?.type === "QUOTED_IDENT")
      ) {
        endIdx += 2;
        parts.push(tokens[endIdx]!.value);
      }

      if (parts.length > 1) {
        assertValidColumnQualifier(
          parts.slice(0, -1).join("."),
          scope.schema,
          scope.table,
          scope.alias
        );
      }

      const colName = parts[parts.length - 1]!;
      out += rawSql.slice(charCursor, t.position);
      out += `${scope.tableQual}.${quoteIdent(colName)}`;
      charCursor = tokens[endIdx]!.endPosition;
      k = endIdx + 1;
      continue;
    }

    k++;
  }

  if (charCursor < sliceEndCharPos) {
    out += rawSql.slice(charCursor, sliceEndCharPos);
  }
  return out;
}

/**
 * Recursively canonicalizes every `IN (SELECT ...)` subquery in `[startTokIdx, endTokIdx)`:
 * - Rewrites `FROM [schema.]table [AS alias]` to canonical `FROM "schema"."table"`
 * - Qualifies every subquery column reference (`SELECT` list and `WHERE` body) as `"schema"."table"."col"`
 * - Splices per-table row policies in strictly ascending left-to-right `$N` order
 */
function rewriteSubqueriesInTokenRange(
  tokens: readonly Token[],
  rawSql: string,
  startTokIdx: number,
  endTokIdx: number,
  subqueryPredicates: ReadonlyArray<{
    schema: string;
    table: string;
    alias?: string;
    predicate: CompiledPredicate | null;
  }>,
  cursorState: { idx: number },
  allocateShiftedSql: (pred: CompiledPredicate) => string,
  enclosingScope?: {
    schema: string;
    table: string;
    alias?: string;
    tableQual: string;
  }
): string {
  let out = "";
  let segmentStartTokIdx = startTokIdx;
  let charCursor = tokens[startTokIdx]!.position;
  let i = startTokIdx;

  const flushPlainSegment = (upToTokIdx: number, upToCharPos: number): void => {
    if (enclosingScope) {
      if (upToTokIdx > segmentStartTokIdx) {
        const segPos = tokens[segmentStartTokIdx]!.position;
        if (charCursor < segPos) {
          out += rawSql.slice(charCursor, segPos);
        }
        out += qualifyAndValidateTokenSlice(
          tokens,
          rawSql,
          segmentStartTokIdx,
          upToTokIdx,
          upToCharPos,
          enclosingScope
        );
      } else if (charCursor < upToCharPos) {
        out += rawSql.slice(charCursor, upToCharPos);
      }
    } else if (charCursor < upToCharPos) {
      out += rawSql.slice(charCursor, upToCharPos);
    }
    charCursor = upToCharPos;
  };

  while (i < endTokIdx) {
    const tok = tokens[i]!;
    if (tok.type === "KEYWORD" && tok.value === "SELECT") {
      flushPlainSegment(i, tok.position);

      const subEntry = subqueryPredicates[cursorState.idx++];
      if (!subEntry) {
        throw new Error("Internal subquery AST/token mismatch");
      }

      let parenDepth = 0;
      let fromTokIdx = -1;
      let whereTokIdx = -1;
      let j = i + 1;
      while (j < endTokIdx) {
        const t = tokens[j]!;
        if (t.type === "LPAREN") {
          parenDepth++;
        } else if (t.type === "RPAREN") {
          if (parenDepth === 0) break;
          parenDepth--;
        } else if (parenDepth === 0 && t.type === "KEYWORD") {
          if (fromTokIdx === -1 && t.value === "FROM") {
            fromTokIdx = j;
          } else if (whereTokIdx === -1 && t.value === "WHERE") {
            whereTokIdx = j;
          }
        }
        j++;
      }

      const closeParenIdx = j;
      const subScope = {
        schema: subEntry.schema,
        table: subEntry.table,
        alias: subEntry.alias,
        tableQual: `${quoteIdent(subEntry.schema)}.${quoteIdent(subEntry.table)}`,
      };

      // 1. Validate & qualify `SELECT ...` column targets up to `FROM`
      out += qualifyAndValidateTokenSlice(
        tokens,
        rawSql,
        i,
        fromTokIdx,
        tokens[fromTokIdx]!.position,
        subScope
      );

      // 2. Canonicalize `FROM [schema.]table [AS alias]` -> `FROM "schema"."table"`
      out += `FROM ${subScope.tableQual}`;

      // 3. Rewrite subquery `WHERE` clause (recursively qualifying nested scopes) + splice server policy
      if (whereTokIdx === -1) {
        if (subEntry.predicate) {
          const shifted = allocateShiftedSql(subEntry.predicate);
          out += ` WHERE (${shifted}\n)`;
        }
      } else {
        const whereExprStartIdx = whereTokIdx + 1;
        const rewrittenInner = rewriteSubqueriesInTokenRange(
          tokens,
          rawSql,
          whereExprStartIdx,
          closeParenIdx,
          subqueryPredicates,
          cursorState,
          allocateShiftedSql,
          subScope
        );
        if (subEntry.predicate) {
          const shifted = allocateShiftedSql(subEntry.predicate);
          out += ` WHERE (${rewrittenInner}\n) AND (${shifted}\n)`;
        } else {
          out += ` WHERE ${rewrittenInner}`;
        }
      }

      out += ")";
      charCursor = tokens[closeParenIdx]!.endPosition;
      i = closeParenIdx + 1;
      segmentStartTokIdx = i;
      continue;
    }
    i++;
  }

  flushPlainSegment(endTokIdx, tokens[endTokIdx]!.position);
  return out;
}

/**
 * Validates client-supplied `columns`, `where`, and `subset` for low-level `shape` hooks
 * (where no declarative `tables` map exists, so client subqueries remain disallowed).
 */
export function validateClientFilterScope(options: {
  table: string;
  clientColumns?: readonly string[];
  clientWhere?: string;
  clientParams?: Record<string, unknown>;
  subset?: SubsetParams;
  allowedColumnsSet?: ReadonlySet<string>;
}): void {
  const {
    clientColumns,
    clientWhere,
    clientParams,
    subset,
    allowedColumnsSet,
  } = options;

  if (clientColumns && allowedColumnsSet) {
    for (const col of clientColumns) {
      if (!allowedColumnsSet.has(col)) {
        throw new ShapeValidationError(
          "columns",
          `Column "${col}" is not available in this shape`
        );
      }
    }
  }

  const trimmedWhere = clientWhere?.trim();
  if (trimmedWhere) {
    let compiled;
    try {
      compiled = compileWhereClause(trimmedWhere, clientParams);
    } catch (err) {
      const msg =
        err instanceof SqlSyntaxError || err instanceof Error
          ? err.message
          : "Invalid WHERE clause";
      throw new ShapeValidationError("where", msg);
    }

    if (compiled.subqueries.length > 0) {
      throw new ShapeValidationError(
        "where",
        "Subqueries are not allowed in a client-supplied where clause when a low-level auth hook is active; use declarative `tables` policies for RLS-scoped subqueries"
      );
    }

    assertSupportedFunctionsInAst(compiled.ast, "where");

    const clientParamCount = clientParams ? Object.keys(clientParams).length : 0;
    const highestClientParam = highestPositionalParam(trimmedWhere);
    if (highestClientParam > clientParamCount) {
      throw new ShapeValidationError(
        "params",
        `where clause references $${highestClientParam} but only ${clientParamCount} ` +
          `parameter${clientParamCount === 1 ? " was" : "s were"} supplied`
      );
    }

    if (allowedColumnsSet) {
      for (const col of compiled.referencedColumns) {
        if (!allowedColumnsSet.has(col)) {
          throw new ShapeValidationError(
            "where",
            `Column "${col}" is not available in this shape`
          );
        }
      }
    }
  }

  validateClientSubsetScope(subset, allowedColumnsSet);
}

function validateClientSubsetScope(
  subset: SubsetParams | undefined,
  allowedColumnsSet: ReadonlySet<string> | undefined
): void {
  if (!subset) return;
  const normSubset = normalizeAndValidateSubset(subset);
  if (normSubset.where) {
    const whereField = subset.where ? "subset.where" : "subset.where_expr";
    const compiledSubset = compileWhereClause(
      normSubset.where,
      normSubset.params
    );
    assertSupportedFunctionsInAst(compiledSubset.ast, whereField);
    if (allowedColumnsSet) {
      for (const col of compiledSubset.referencedColumns) {
        if (!allowedColumnsSet.has(col)) {
          throw new ShapeValidationError(
            whereField,
            `Column "${col}" is not available in this shape`
          );
        }
      }
    }
  }
  if (normSubset.orderBy && allowedColumnsSet) {
    const orderField = subset.orderBy
      ? "subset.order_by"
      : "subset.order_by_expr";
    for (const item of parseOrderBySql(normSubset.orderBy)) {
      if (!allowedColumnsSet.has(item.column)) {
        throw new ShapeValidationError(
          orderField,
          `Column "${item.column}" is not available in this shape`
        );
      }
    }
  }
}

function compileTablePoliciesAuth(
  config: SlipstreamPolicyAuthConfig<unknown>
): NormalizedSlipstreamAuth {
  if (
    config.authenticate !== undefined &&
    typeof config.authenticate !== "function"
  ) {
    throw new Error(
      "Invalid Slipstream configuration: `authenticate` must be a function."
    );
  }
  if (!isPlainObject(config.tables)) {
    throw new Error(
      "Invalid Slipstream configuration: `tables` must be a plain object mapping table names to policies."
    );
  }

  const compiledTables = new Map<string, CompiledTablePolicy>();

  for (const [rawKey, rawPolicy] of Object.entries(config.tables)) {
    if (!isPlainObject(rawPolicy)) {
      throw new Error(
        `Invalid policy for table "${rawKey}": expected a policy object.`
      );
    }
    for (const key of Object.keys(rawPolicy)) {
      if (!ALLOWED_TABLE_POLICY_KEYS.has(key)) {
        throw new Error(
          `Invalid policy for table "${rawKey}": unknown option "${key}".`
        );
      }
    }

    const { schema, table } = parseTableIdentifier(rawKey);
    const mapKey = `${schema}\0${table}`;
    if (compiledTables.has(mapKey)) {
      throw new Error(
        `Duplicate table policy for "${schema}"."${table}" in Slipstream configuration.`
      );
    }

    const policy = rawPolicy as unknown as SlipstreamTablePolicy<unknown>;
    if (policy.public !== undefined && typeof policy.public !== "boolean") {
      throw new Error(
        `Invalid policy for table "${rawKey}": \`public\` must be a boolean.`
      );
    }
    const isPublic = policy.public === true;

    if (
      policy.allow !== undefined &&
      typeof policy.allow !== "boolean" &&
      typeof policy.allow !== "function"
    ) {
      throw new Error(
        `Invalid policy for table "${rawKey}": \`allow\` must be a boolean or function.`
      );
    }

    let staticWhere: CompiledPredicate | null | undefined;
    if (policy.where !== undefined) {
      if (typeof policy.where === "function") {
        staticWhere = undefined;
      } else if (
        typeof policy.where === "string" ||
        isPlainObject(policy.where)
      ) {
        staticWhere = compileTableWhereInput(policy.where);
      } else {
        throw new Error(
          `Invalid policy for table "${rawKey}": \`where\` must be a \`{ column: value }\` object, SQL string, \`{ sql, params }\`, or function.`
        );
      }
    }

    let columns: readonly string[] | undefined;
    let allowedColumnsSet: ReadonlySet<string> | undefined;
    if (policy.columns !== undefined) {
      if (!Array.isArray(policy.columns) || policy.columns.length === 0) {
        throw new Error(
          `Invalid policy for table "${rawKey}": \`columns\` must be a non-empty string array.`
        );
      }
      for (const c of policy.columns) {
        if (typeof c !== "string" || c.trim().length === 0) {
          throw new Error(
            `Invalid policy for table "${rawKey}": \`columns\` entries must be non-empty strings.`
          );
        }
      }
      columns = [...policy.columns];
      allowedColumnsSet = new Set(columns);
    }

    if (
      policy.replica !== undefined &&
      policy.replica !== "default" &&
      policy.replica !== "full"
    ) {
      throw new Error(
        `Invalid policy for table "${rawKey}": \`replica\` must be "default" or "full".`
      );
    }

    if (
      policy.cache !== undefined &&
      policy.cache !== "private" &&
      policy.cache !== "public"
    ) {
      throw new Error(
        `Invalid policy for table "${rawKey}": \`cache\` must be "private" or "public".`
      );
    }

    if (
      policy.headers !== undefined &&
      typeof policy.headers !== "function" &&
      !isPlainObject(policy.headers)
    ) {
      throw new Error(
        `Invalid policy for table "${rawKey}": \`headers\` must be a plain object or function.`
      );
    }

    const hasDynamicCallbacks =
      typeof policy.allow === "function" ||
      typeof policy.where === "function" ||
      typeof policy.headers === "function";

    const cache: "private" | "public" =
      policy.cache ?? (isPublic && !hasDynamicCallbacks ? "public" : "private");

    compiledTables.set(mapKey, {
      mapKey,
      schema,
      table,
      isPublic,
      hasDynamicCallbacks,
      allow: policy.allow,
      where: policy.where,
      staticWhere,
      columns,
      allowedColumnsSet,
      replica: policy.replica,
      cache,
      headers: policy.headers,
    });
  }

  const shapeHook: SlipstreamAuthFn = async (ctx) => {
    const outerPolicy = compiledTables.get(
      `${ctx.shape.schema}\0${ctx.shape.table}`
    );
    if (!outerPolicy) {
      return Response.json({ error: "Forbidden" }, { status: 403 });
    }

    // Lazily authenticate at most once per HTTP request across the outer table and any subqueries
    let authResolved = false;
    let resolvedUser: unknown = null;
    let authFailureResponse: Response | null = null;

    const resolveAuthOnce = async (
      requireAuth: boolean
    ): Promise<{ ok: true; user: unknown } | { ok: false; response: Response }> => {
      if (!authResolved) {
        authResolved = true;
        if (!config.authenticate) {
          resolvedUser = null;
        } else {
          const authOut = await config.authenticate(ctx.request, ctx);
          if (authOut instanceof Response) {
            authFailureResponse = authOut;
            resolvedUser = null;
          } else if (
            authOut === null ||
            authOut === undefined ||
            authOut === false
          ) {
            resolvedUser = null;
          } else {
            resolvedUser = authOut;
          }
        }
      }

      if (requireAuth) {
        if (authFailureResponse) {
          return { ok: false, response: authFailureResponse };
        }
        if (resolvedUser === null && !config.authenticate) {
          return {
            ok: false,
            response: Response.json({ error: "Unauthorized" }, { status: 401 }),
          };
        }
        if (resolvedUser === null) {
          return {
            ok: false,
            response: Response.json({ error: "Unauthorized" }, { status: 401 }),
          };
        }
        return { ok: true, user: resolvedUser };
      }

      if (authFailureResponse && authFailureResponse.status !== 401) {
        return { ok: false, response: authFailureResponse };
      }
      return { ok: true, user: resolvedUser };
    };

    let effectiveCache: "private" | "public" = outerPolicy.cache;
    const policyEvalCache = new Map<
      string,
      { ok: true; predicate: CompiledPredicate | null; user: unknown } | { ok: false; response: Response }
    >();

    const evaluatePolicyForTable = async (
      policy: CompiledTablePolicy
    ): Promise<
      | { ok: true; predicate: CompiledPredicate | null; user: unknown }
      | { ok: false; response: Response }
    > => {
      const cached = policyEvalCache.get(policy.mapKey);
      if (cached) return cached;

      let userForPolicy: unknown = null;
      if (!policy.isPublic) {
        const authRes = await resolveAuthOnce(true);
        if (!authRes.ok) {
          policyEvalCache.set(policy.mapKey, authRes);
          return authRes;
        }
        userForPolicy = authRes.user;
      } else if (policy.hasDynamicCallbacks && config.authenticate) {
        const authRes = await resolveAuthOnce(false);
        if (!authRes.ok) {
          policyEvalCache.set(policy.mapKey, authRes);
          return authRes;
        }
        userForPolicy = authRes.user;
      }

      if (policy.cache === "private") {
        effectiveCache = "private";
      }

      if (policy.allow !== undefined) {
        const decision =
          typeof policy.allow === "function"
            ? await policy.allow(userForPolicy, ctx)
            : policy.allow;
        if (decision instanceof Response) {
          const denied = { ok: false as const, response: decision };
          policyEvalCache.set(policy.mapKey, denied);
          return denied;
        }
        if (decision !== true) {
          const denied = {
            ok: false as const,
            response: Response.json({ error: "Forbidden" }, { status: 403 }),
          };
          policyEvalCache.set(policy.mapKey, denied);
          return denied;
        }
      }

      let predicate: CompiledPredicate | null = null;
      if (policy.where !== undefined) {
        try {
          predicate =
            typeof policy.where === "function"
              ? compileTableWhereInput(await policy.where(userForPolicy, ctx))
              : (policy.staticWhere ?? null);
        } catch (err) {
          if (err instanceof AuthPolicyDeniedError) {
            console.error(
              JSON.stringify({
                level: "error",
                msg: "auth table policy rejected invalid where value",
                table: `${policy.schema}.${policy.table}`,
                reason: err.message,
              })
            );
            const denied = {
              ok: false as const,
              response: Response.json(
                { error: "Forbidden" },
                { status: err.status }
              ),
            };
            policyEvalCache.set(policy.mapKey, denied);
            return denied;
          }
          throw err;
        }
      }

      const result = { ok: true as const, predicate, user: userForPolicy };
      policyEvalCache.set(policy.mapKey, result);
      return result;
    };

    // 1. Evaluate outer table policy (auth + allow + where)
    const outerEval = await evaluatePolicyForTable(outerPolicy);
    if (!outerEval.ok) {
      return outerEval.response;
    }

    // 2. Validate client `columns` & `subset` against outer table's `columns` ceiling
    if (ctx.shape.columns && outerPolicy.allowedColumnsSet) {
      for (const col of ctx.shape.columns) {
        if (!outerPolicy.allowedColumnsSet.has(col)) {
          throw new ShapeValidationError(
            "columns",
            `Column "${col}" is not available in this shape`
          );
        }
      }
    }
    validateClientSubsetScope(ctx.subset, outerPolicy.allowedColumnsSet);

    // 3. Validate & RLS-rewrite client `where` (including nested `IN (SELECT ...)` subqueries) in 1 pass
    let finalWhere: string | undefined;
    let finalParams: Record<string, unknown> | undefined;

    const trimmedClientWhere = ctx.shape.where?.trim();
    if (!trimmedClientWhere) {
      if (outerEval.predicate) {
        finalWhere = outerEval.predicate.sql;
        finalParams = outerEval.predicate.params
          ? { ...outerEval.predicate.params }
          : undefined;
      }
    } else {
      let tokens: Token[];
      let rootAst: WhereAst;
      try {
        tokens = tokenizeWhereClause(trimmedClientWhere);
        rootAst = parseWhereClause(trimmedClientWhere);
      } catch (err) {
        const msg =
          err instanceof SqlSyntaxError || err instanceof Error
            ? err.message
            : "Invalid WHERE clause";
        throw new ShapeValidationError("where", msg);
      }

      const clientParamCount = ctx.shape.params
        ? Object.keys(ctx.shape.params).length
        : 0;
      const highestClientParam = highestParamFromTokens(tokens);
      if (highestClientParam > clientParamCount) {
        throw new ShapeValidationError(
          "params",
          `where clause references $${highestClientParam} but only ${clientParamCount} ` +
            `parameter${clientParamCount === 1 ? " was" : "s were"} supplied`
        );
      }

      const subqueryEntries: Array<{
        schema: string;
        table: string;
        alias?: string;
        predicate: CompiledPredicate | null;
      }> = [];

      const validateAstForTable = async (
        ast: WhereAst,
        tablePolicy: CompiledTablePolicy,
        alias?: string
      ): Promise<Response | null> => {
        const localColumns = new Set<string>();

        const walk = async (node: WhereAst): Promise<Response | null> => {
          switch (node.kind) {
            case "column":
              assertValidColumnQualifier(
                node.qualifier,
                tablePolicy.schema,
                tablePolicy.table,
                alias
              );
              localColumns.add(node.name);
              return null;

            case "row_tuple":
            case "array":
              for (const el of node.elements) {
                const denied = await walk(el);
                if (denied) return denied;
              }
              return null;

            case "unary":
            case "is":
            case "cast":
              return walk(node.expr);

            case "binary":
            case "is_distinct":
            case "quantified": {
              const leftDenied = await walk(node.left);
              if (leftDenied) return leftDenied;
              return walk(node.right);
            }

            case "in": {
              const exprDenied = await walk(node.expr);
              if (exprDenied) return exprDenied;
              for (const item of node.list) {
                const itemDenied = await walk(item);
                if (itemDenied) return itemDenied;
              }
              return null;
            }

            case "between": {
              const e1 = await walk(node.expr);
              if (e1) return e1;
              const e2 = await walk(node.low);
              if (e2) return e2;
              return walk(node.high);
            }

            case "like": {
              const e1 = await walk(node.expr);
              if (e1) return e1;
              return walk(node.pattern);
            }

            case "call":
              if (!SUPPORTED_CLIENT_WHERE_FUNCTIONS.has(node.fnName)) {
                throw new ShapeValidationError(
                  "where",
                  `Unknown or unsupported function ${node.fnName}/${node.args.length}`
                );
              }
              for (const arg of node.args) {
                const denied = await walk(arg);
                if (denied) return denied;
              }
              return null;

            case "in_subquery": {
              // 1. Validate left-hand expression in current table's scope
              const leftDenied = await walk(node.expr);
              if (leftDenied) return leftDenied;

              // 2. Resolve and enforce referenced subquery table's policy relative to the containing table's schema
              const sub = node.subquery;
              const subSchema = sub.schema ?? tablePolicy.schema;
              const subPolicy = compiledTables.get(
                `${subSchema}\0${sub.table}`
              );
              if (!subPolicy) {
                return Response.json({ error: "Forbidden" }, { status: 403 });
              }

              const subEval = await evaluatePolicyForTable(subPolicy);
              if (!subEval.ok) {
                return subEval.response;
              }

              // Validate projected `SELECT col1, col2` columns against `subPolicy.columns`
              if (subPolicy.allowedColumnsSet) {
                for (const selCol of sub.columns) {
                  if (!subPolicy.allowedColumnsSet.has(selCol)) {
                    throw new ShapeValidationError(
                      "where",
                      `Column "${selCol}" is not available on table "${subPolicy.table}"`
                    );
                  }
                }
              }

              // Record in pre-order (before recursing into `sub.whereAst`) to match `SELECT` tokens
              subqueryEntries.push({
                schema: subSchema,
                table: sub.table,
                alias: sub.alias,
                predicate: subEval.predicate,
              });

              // Validate `WHERE ...` inside the subquery against `subPolicy.columns`
              if (sub.whereAst) {
                const innerDenied = await validateAstForTable(
                  sub.whereAst,
                  subPolicy,
                  sub.alias
                );
                if (innerDenied) return innerDenied;
              }
              return null;
            }

            case "literal":
            case "param":
            case "const":
              return null;
          }
        };

        const subDenied = await walk(ast);
        if (subDenied) return subDenied;

        if (tablePolicy.allowedColumnsSet) {
          for (const col of localColumns) {
            if (!tablePolicy.allowedColumnsSet.has(col)) {
              throw new ShapeValidationError(
                "where",
                `Column "${col}" is not available on table "${tablePolicy.table}"`
              );
            }
          }
        }

        return null;
      };

      const astDenied = await validateAstForTable(rootAst, outerPolicy);
      if (astDenied) {
        return astDenied;
      }

      const mergedParams: Record<string, unknown> = ctx.shape.params
        ? { ...ctx.shape.params }
        : {};
      let paramCounter = clientParamCount;

      const allocateShiftedSql = (pred: CompiledPredicate): string => {
        if (pred.paramCount === 0 || !pred.params) {
          return pred.sql;
        }
        const offset = paramCounter;
        for (let k = 1; k <= pred.paramCount; k++) {
          paramCounter++;
          mergedParams[String(paramCounter)] = pred.params[String(k)];
        }
        return shiftCompiledPredicateSql(pred, offset);
      };

      const rewrittenClientSql =
        subqueryEntries.length === 0
          ? trimmedClientWhere
          : rewriteSubqueriesInTokenRange(
              tokens,
              trimmedClientWhere,
              0,
              tokens.length - 1,
              subqueryEntries,
              { idx: 0 },
              allocateShiftedSql
            );

      if (outerEval.predicate) {
        const outerPolicySql = allocateShiftedSql(outerEval.predicate);
        finalWhere = `(${rewrittenClientSql}\n) AND (${outerPolicySql}\n)`;
      } else {
        finalWhere = rewrittenClientSql;
      }
      finalParams = paramCounter > 0 ? mergedParams : undefined;
    }

    // 4. Resolve headers on outer table policy
    let resolvedHeaders: Record<string, string> | undefined;
    if (outerPolicy.headers !== undefined) {
      const rawHeaders =
        typeof outerPolicy.headers === "function"
          ? await outerPolicy.headers(outerEval.user, ctx)
          : outerPolicy.headers;
      if (rawHeaders !== undefined) {
        if (!isPlainObject(rawHeaders)) {
          console.error(
            JSON.stringify({
              level: "error",
              msg: "auth table policy headers must return a plain object",
              table: `${outerPolicy.schema}.${outerPolicy.table}`,
            })
          );
          return Response.json({ error: "Forbidden" }, { status: 403 });
        }
        resolvedHeaders = rawHeaders as Record<string, string>;
      }
    }

    const effectiveColumns = outerPolicy.columns
      ? ctx.shape.columns
        ? [...ctx.shape.columns]
        : [...outerPolicy.columns]
      : undefined;

    const prevalidated: PrevalidatedSlipstreamAuthTransform = {
      [PREVALIDATED_AUTH_TRANSFORM]: true,
      where: finalWhere,
      normalizedParams: finalParams,
      policyAllowedColumnsSet: outerPolicy.allowedColumnsSet,
      cache: effectiveCache,
      ...(effectiveColumns !== undefined ? { columns: effectiveColumns } : {}),
      ...(outerPolicy.replica !== undefined
        ? { replica: outerPolicy.replica }
        : {}),
      ...(resolvedHeaders !== undefined ? { headers: resolvedHeaders } : {}),
    };
    return prevalidated;
  };

  const hasAnyPublicTable = [...compiledTables.values()].some((p) => p.isPublic);

  const queryHook: SlipstreamLiveQueryAuthFn = async (qCtx) => {
    let sql = qCtx.sql;
    let params: readonly unknown[] = qCtx.params;
    let customPrincipalId: string | undefined;
    let customCache: "private" | "public" | undefined;
    let customHeaders: Record<string, string> | undefined;
    let customAndWhere: SlipstreamLiveQueryAuthTransform["andWhere"];
    let customTablePolicies:
      | Readonly<Record<string, LiveQueryTableSecurityPolicy>>
      | undefined;

    // 1. If user also supplied a custom `query` hook alongside `tables` (e.g. named-query resolution),
    // run it first, then enforce declarative `tables` RLS policies on every table in the resulting SQL.
    if (config.query) {
      const customRes = await config.query(qCtx);
      if (customRes instanceof Response) {
        return customRes;
      }
      if (customRes === false) {
        return Response.json({ error: "Forbidden" }, { status: 403 });
      }
      if (
        customRes !== true &&
        customRes !== null &&
        customRes !== undefined
      ) {
        const invalidReason = invalidLiveQueryAuthTransformReason(customRes);
        if (invalidReason) {
          console.error(
            JSON.stringify({
              level: "error",
              msg: "auth query hook returned an unsupported value, request denied",
              returned: invalidReason,
            })
          );
          return Response.json(
            { message: "Auth hook returned an unsupported value" },
            { status: 500 }
          );
        }
        if ("sql" in customRes && customRes.sql !== undefined) {
          sql = customRes.sql;
          params = normalizeLiveAuthParams(customRes.params);
        } else if (customRes.params !== undefined) {
          params = normalizeLiveAuthParams(customRes.params);
        }
        customAndWhere = customRes.andWhere;
        customTablePolicies = customRes.tablePolicies;
        customPrincipalId = customRes.principalId;
        customCache = customRes.cache;
        customHeaders = customRes.headers;
      }
    }

    const trimmedSql = sql.trim();
    if (!trimmedSql) {
      return Response.json(
        { message: "Missing required `sql` (or `query`) parameter" },
        { status: 400 }
      );
    }

    if (compiledTables.size === 0) {
      return Response.json({ error: "Forbidden" }, { status: 403 });
    }

    await ensurePgParserLoaded();
    let parsed;
    try {
      parsed = parseLiveSelectSync(trimmedSql, "public");
    } catch (err) {
      if (
        err instanceof LiveSqlSyntaxError ||
        err instanceof LiveSqlValidationError
      ) {
        return Response.json(
          { message: err.message },
          { status: err.statusCode }
        );
      }
      throw err;
    }

    let authResolved = false;
    let resolvedUser: unknown = null;
    let authFailureResponse: Response | null = null;

    const makeCompatAuthCtx = (
      schema: string,
      table: string
    ): SlipstreamAuthContext => ({
      request: qCtx.request,
      url: qCtx.url,
      method: qCtx.method,
      shape: { schema, table, replica: "full" },
      hasValidSecret: qCtx.hasValidSecret,
    });

    const resolveAuthOnce = async (
      requireAuth: boolean,
      forSchema: string,
      forTable: string
    ): Promise<
      { ok: true; user: unknown } | { ok: false; response: Response }
    > => {
      if (!authResolved) {
        authResolved = true;
        if (!config.authenticate) {
          resolvedUser = null;
        } else {
          const authOut = await config.authenticate(
            qCtx.request,
            makeCompatAuthCtx(forSchema, forTable)
          );
          if (authOut instanceof Response) {
            authFailureResponse = authOut;
            resolvedUser = null;
          } else if (
            authOut === null ||
            authOut === undefined ||
            authOut === false
          ) {
            resolvedUser = null;
          } else {
            resolvedUser = authOut;
          }
        }
      }

      if (requireAuth) {
        if (authFailureResponse) {
          return { ok: false, response: authFailureResponse };
        }
        if (resolvedUser === null) {
          return {
            ok: false,
            response: Response.json({ error: "Unauthorized" }, { status: 401 }),
          };
        }
        return { ok: true, user: resolvedUser };
      }

      if (authFailureResponse && authFailureResponse.status !== 401) {
        return { ok: false, response: authFailureResponse };
      }
      return { ok: true, user: resolvedUser };
    };

    if (parsed.baseTables.length === 0) {
      if (!hasAnyPublicTable) {
        const authCheck = await resolveAuthOnce(true, "public", "");
        if (!authCheck.ok) return authCheck.response;
      }
      const derivedPrincipal =
        customPrincipalId ??
        derivePrincipalIdFromUserAndPolicies(resolvedUser, {});
      return {
        sql: trimmedSql,
        params,
        ...(customTablePolicies ? { tablePolicies: customTablePolicies } : {}),
        ...(customAndWhere !== undefined ? { andWhere: customAndWhere } : {}),
        ...(derivedPrincipal ? { principalId: derivedPrincipal } : {}),
        cache:
          customCache ??
          (hasAnyPublicTable && !config.authenticate ? "public" : "private"),
        ...(customHeaders ? { headers: customHeaders } : {}),
      };
    }

    let effectiveCache: "private" | "public" = customCache ?? "public";
    const mergedHeaders: Record<string, string> = {};
    let hasAnyHeaders = false;
    const tablePolicies: Record<string, LiveQueryTableSecurityPolicy> =
      customTablePolicies ? { ...customTablePolicies } : {};

    for (const qt of parsed.baseTables) {
      const policy = compiledTables.get(`${qt.schema}\0${qt.table}`);
      if (!policy) {
        return Response.json({ error: "Forbidden" }, { status: 403 });
      }

      const compatCtx = makeCompatAuthCtx(policy.schema, policy.table);
      let userForPolicy: unknown = null;
      if (!policy.isPublic) {
        const authRes = await resolveAuthOnce(
          true,
          policy.schema,
          policy.table
        );
        if (!authRes.ok) return authRes.response;
        userForPolicy = authRes.user;
      } else if (policy.hasDynamicCallbacks && config.authenticate) {
        const authRes = await resolveAuthOnce(
          false,
          policy.schema,
          policy.table
        );
        if (!authRes.ok) return authRes.response;
        userForPolicy = authRes.user;
      }

      if (customCache === undefined && policy.cache === "private") {
        effectiveCache = "private";
      }

      if (policy.allow !== undefined) {
        const decision =
          typeof policy.allow === "function"
            ? await policy.allow(userForPolicy, compatCtx)
            : policy.allow;
        if (decision instanceof Response) return decision;
        if (decision !== true) {
          return Response.json({ error: "Forbidden" }, { status: 403 });
        }
      }

      let predicate: CompiledPredicate | null = null;
      if (policy.where !== undefined) {
        try {
          predicate =
            typeof policy.where === "function"
              ? compileLiveQueryTableWhereInput(
                  await policy.where(userForPolicy, compatCtx)
                )
              : (policy.staticWhere ?? null);
        } catch (err) {
          if (err instanceof AuthPolicyDeniedError) {
            console.error(
              JSON.stringify({
                level: "error",
                msg: "auth table policy rejected invalid where value",
                table: `${policy.schema}.${policy.table}`,
                reason: err.message,
              })
            );
            return Response.json(
              { error: "Forbidden" },
              { status: err.status }
            );
          }
          throw err;
        }
      }

      if (policy.headers !== undefined) {
        const rawHeaders =
          typeof policy.headers === "function"
            ? await policy.headers(userForPolicy, compatCtx)
            : policy.headers;
        if (rawHeaders !== undefined) {
          if (!isPlainObject(rawHeaders)) {
            console.error(
              JSON.stringify({
                level: "error",
                msg: "auth table policy headers must return a plain object",
                table: `${policy.schema}.${policy.table}`,
              })
            );
            return Response.json({ error: "Forbidden" }, { status: 403 });
          }
          Object.assign(mergedHeaders, rawHeaders);
          hasAnyHeaders = true;
        }
      }

      tablePolicies[`${policy.schema}.${policy.table}`] = {
        ...(policy.columns ? { columns: policy.columns } : {}),
        ...(predicate
          ? {
              where: {
                sql: predicate.sql,
                ...(predicate.params ? { params: predicate.params } : {}),
              },
            }
          : {}),
      };
    }

    if (customHeaders) {
      Object.assign(mergedHeaders, customHeaders);
      hasAnyHeaders = true;
    }

    const derivedPrincipal =
      customPrincipalId ??
      derivePrincipalIdFromUserAndPolicies(resolvedUser, tablePolicies);

    return {
      sql: trimmedSql,
      params,
      tablePolicies,
      ...(customAndWhere !== undefined ? { andWhere: customAndWhere } : {}),
      ...(derivedPrincipal ? { principalId: derivedPrincipal } : {}),
      cache: effectiveCache,
      ...(hasAnyHeaders ? { headers: mergedHeaders } : {}),
    };
  };

  return {
    onRequest: config.onRequest,
    shape: shapeHook,
    onDelete: config.onDelete,
    query: queryHook,
    onDeleteQuery: config.onDeleteQuery,
  };
}

const LIMIT_KEYS = new Set([
  "maxQueries", "queriesPerIdentity", "queryGraceMs", "idleMs", "expireMs",
  "maxEvaluationMs", "maxValueBytes", "maxBuiltBytes",
]);

export function normalizeServerSettings({ dashboard, cors, limits }: ServerSettings): ServerSettings {
  if (dashboard !== undefined) {
    if (!isPlainObject(dashboard) || Object.keys(dashboard).some(k => !["enabled", "password", "path"].includes(k))) {
      throw new Error("Expected dashboard: { enabled, password, path }");
    }
    const { enabled = false, password, path } = dashboard;
    if (typeof enabled !== "boolean") throw new Error("dashboard.enabled must be a boolean");
    if ((enabled || password !== undefined) &&
        (typeof password !== "string" || !password || password.trim() !== password || /[^ -~]/.test(password))) {
      throw new Error("dashboard.password must be a non-empty printable ASCII string without surrounding spaces");
    }
    if (path !== undefined && (typeof path !== "string" || !/^\/[A-Za-z0-9_-]+(?:\/[A-Za-z0-9_-]+)*$/.test(path))) {
      throw new Error("dashboard.path must be an absolute path such as /dashboard");
    }
  }
  if (limits !== undefined) {
    if (!isPlainObject(limits)) throw new Error("limits must be an object");
    for (const [key, value] of Object.entries(limits)) {
      if (!LIMIT_KEYS.has(key)) throw new Error(`Unknown limits option: ${key}`);
      if (value !== undefined) checkNumber(`limits.${key}`, value, { integer: true, max: Number.MAX_SAFE_INTEGER });
    }
  }
  return { dashboard, cors: normalizeCors(cors), limits };
}

export function normalizeSlipstreamAuth(
  config: SlipstreamAuthConfig
): NormalizedSlipstreamAuth {
  if (typeof config === "function") {
    return { shape: config };
  }
  if (isPlainObject(config)) {
    const { onEvent } = config as ServerHooks;
    const hooks: ServerHooks = normalizeServerSettings(config as ServerHooks);
    if (onEvent !== undefined && typeof onEvent !== "function") {
      throw new Error("onEvent must be a function");
    }
    if (onEvent) hooks.onEvent = onEvent;
    if ("tables" in config && "shape" in config) {
      throw new Error(
        "Invalid Slipstream configuration: specify either declarative `tables` policies or a low-level `shape` hook, not both."
      );
    }

    if ("tables" in config) {
      for (const key of Object.keys(config)) {
        if (!ALLOWED_POLICY_TOP_KEYS.has(key)) {
          throw new Error(
            `Invalid Slipstream configuration: unknown option "${key}".`
          );
        }
      }
      return {
        ...compileTablePoliciesAuth(config as unknown as SlipstreamPolicyAuthConfig<unknown>),
        ...hooks,
      };
    }

    for (const key of Object.keys(config)) {
      if (!ALLOWED_HOOK_TOP_KEYS.has(key)) {
        throw new Error(
          `Invalid Slipstream configuration: unknown option "${key}".`
        );
      }
    }
    const hookConfig = config as SlipstreamAuthConfigObject;
    if (
      hooks.dashboard !== undefined || hooks.cors !== undefined || hooks.limits !== undefined || onEvent !== undefined ||
      typeof hookConfig.shape === "function" ||
      typeof hookConfig.onRequest === "function" ||
      typeof hookConfig.onDelete === "function" ||
      typeof hookConfig.query === "function" ||
      typeof hookConfig.onDeleteQuery === "function"
    ) {
      return {
        ...hooks,
        onRequest: hookConfig.onRequest,
        shape: hookConfig.shape,
        onDelete: hookConfig.onDelete,
        query: hookConfig.query,
        onDeleteQuery: hookConfig.onDeleteQuery,
      };
    }
  }
  throw new Error(
    "Invalid Slipstream configuration: expected `defineConfig({ authenticate, tables })`, a function, or an object with `shape`, `query`, `onRequest`, `onDelete`, or `onDeleteQuery`."
  );
}

export function normalizeAuthParams(
  input?: AuthParamsInput
): Record<string, unknown> | undefined {
  if (!input) return undefined;

  const out: Record<string, unknown> = {};
  if (Array.isArray(input)) {
    for (let i = 0; i < input.length; i++) {
      out[String(i + 1)] = normalizeJsonSafeParamValue(input[i]);
    }
  } else {
    const rec = input as Record<string, unknown>;
    for (const [rawKey, value] of Object.entries(rec)) {
      const cleanKey = rawKey.startsWith("$") ? rawKey.slice(1) : rawKey;
      setOwn(out, cleanKey, normalizeJsonSafeParamValue(value));
    }
  }

  if (Object.keys(out).length === 0) return undefined;
  validateSequentialParams(out, "params");
  return out;
}

/**
 * Shifts SQL positional parameters (`$1`, `$2`, ...) by `offset` using the SQL WHERE
 * tokenizer so string literals (e.g. `'costs $1'`) and identifiers are untouched.
 */
export function shiftSqlPositionalParams(sql: string, offset: number): string {
  const tokens = tokenizeWhereClause(sql);
  if (offset === 0) return sql;

  let out = "";
  let cursor = 0;
  for (const tok of tokens) {
    if (tok.type === "PARAM") {
      out += sql.slice(cursor, tok.position);
      out += `$${Number(tok.value) + offset}`;
      cursor = tok.endPosition;
    }
  }
  out += sql.slice(cursor);
  return out;
}

export function highestPositionalParam(sql: string): number {
  return highestParamFromTokens(tokenizeWhereClause(sql));
}

const AUTH_TRANSFORM_KEYS: ReadonlySet<string> = new Set([
  "schema",
  "table",
  "where",
  "params",
  "andWhere",
  "columns",
  "replica",
  "cache",
  "headers",
]);

/**
 * Returns a human-readable reason when a low-level `shape` hook returns an unrecognized
 * value (such as `{ andwhere: ... }` or a non-global `Response`), or `null` when valid.
 */
export function invalidAuthTransformReason(value: unknown): string | null {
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
    if (!AUTH_TRANSFORM_KEYS.has(key)) {
      return `an object with the unknown key "${key}"`;
    }
  }
  return null;
}

export function isPrevalidatedAuthTransform(
  value: unknown
): value is PrevalidatedSlipstreamAuthTransform {
  return (
    typeof value === "object" &&
    value !== null &&
    (value as PrevalidatedSlipstreamAuthTransform)[
      PREVALIDATED_AUTH_TRANSFORM
    ] === true
  );
}

export function applyAuthTransformToDefinition(
  base: ShapeDefinition,
  transform: SlipstreamShapeAuthTransform
): ShapeDefinition {
  if (isPrevalidatedAuthTransform(transform)) {
    return {
      schema: base.schema,
      table: base.table,
      where: transform.where,
      params: transform.normalizedParams,
      columns:
        transform.columns !== undefined
          ? transform.columns
          : base.columns
            ? [...base.columns]
            : undefined,
      replica: transform.replica ?? base.replica,
    };
  }

  const next: ShapeDefinition = {
    schema: transform.schema ?? base.schema,
    table: transform.table ?? base.table,
    where: base.where,
    params: base.params ? { ...base.params } : undefined,
    columns:
      transform.columns !== undefined
        ? [...transform.columns]
        : base.columns
          ? [...base.columns]
          : undefined,
    replica: transform.replica ?? base.replica,
  };

  if ("where" in transform) {
    next.where = transform.where?.trim() || undefined;
    next.params = normalizeAuthParams(transform.params);
  } else if (transform.params !== undefined) {
    next.params = normalizeAuthParams(transform.params);
  }

  if (transform.andWhere !== undefined) {
    const extraSql =
      typeof transform.andWhere === "string"
        ? transform.andWhere.trim()
        : transform.andWhere.sql.trim();
    const extraParams =
      typeof transform.andWhere === "string"
        ? undefined
        : normalizeAuthParams(transform.andWhere.params);

    if (extraSql) {
      if (next.where) {
        // Parse both predicates independently so unbalanced parens or `--` comments
        // in client-supplied `where` cannot break out of the `AND` tenant scope.
        parseWhereClause(next.where);
        parseWhereClause(extraSql);
        const baseCount = next.params ? Object.keys(next.params).length : 0;
        const highestBaseParam = highestPositionalParam(next.where);
        if (highestBaseParam > baseCount) {
          throw new ShapeValidationError(
            "params",
            `where clause references $${highestBaseParam} but only ${baseCount} ` +
              `parameter${baseCount === 1 ? " was" : "s were"} supplied`
          );
        }
        const shiftedSql = shiftSqlPositionalParams(extraSql, baseCount);
        next.where = `(${next.where}\n) AND (${shiftedSql}\n)`;
        if (extraParams) {
          const merged: Record<string, unknown> = { ...(next.params ?? {}) };
          for (const [k, v] of Object.entries(extraParams)) {
            merged[String(Number(k) + baseCount)] = v;
          }
          next.params = merged;
        }
      } else {
        parseWhereClause(extraSql);
        next.where = extraSql;
        next.params = extraParams;
      }
    }
  }

  return next;
}

export function discoverConfigFilePath(
  explicitPath?: string,
  cwd = process.cwd()
): string | null {
  if (explicitPath) {
    const resolved = path.resolve(cwd, explicitPath);
    if (!existsSync(resolved)) {
      throw new Error(`Slipstream config file not found at: ${resolved}`);
    }
    return resolved;
  }

  for (const filename of DEFAULT_CONFIG_FILENAMES) {
    const candidate = path.resolve(cwd, filename);
    if (existsSync(candidate)) {
      return candidate;
    }
  }
  return null;
}

export async function loadSlipstreamConfigFile(
  filePath: string
): Promise<NormalizedSlipstreamAuth> {
  const resolved = path.resolve(filePath);
  if (!existsSync(resolved)) {
    throw new Error(`Slipstream config file not found at: ${resolved}`);
  }

  const mod = (await import(pathToFileURL(resolved).href)) as Record<
    string,
    unknown
  >;

  const candidate =
    mod.default ??
    (typeof mod.config === "function" ||
    (mod.config && typeof mod.config === "object")
      ? mod.config
      : undefined);

  if (candidate !== undefined) {
    return normalizeSlipstreamAuth(candidate as SlipstreamAuthConfig);
  }

  const settings = {
    dashboard: mod.dashboard as ServerSettings["dashboard"],
    cors: mod.cors as CorsConfig | undefined,
    limits: mod.limits as ServerSettings["limits"],
    onEvent: mod.onEvent as ServerHooks["onEvent"],
    onRequest: mod.onRequest as SlipstreamAuthConfigObject["onRequest"],
    onDelete: mod.onDelete as SlipstreamAuthConfigObject["onDelete"],
    query: mod.query as SlipstreamAuthConfigObject["query"],
    onDeleteQuery: mod.onDeleteQuery as SlipstreamAuthConfigObject["onDeleteQuery"],
  };
  if (isPlainObject(mod.tables)) {
    return normalizeSlipstreamAuth({
      authenticate: mod.authenticate as SlipstreamPolicyAuthConfig["authenticate"],
      tables: mod.tables as SlipstreamPolicyAuthConfig["tables"],
      ...settings,
    });
  }

  if (typeof mod.shape === "function" || Object.values(settings).some(value => value !== undefined)) {
    return normalizeSlipstreamAuth({
      shape: mod.shape as SlipstreamAuthFn | undefined,
      ...settings,
    });
  }

  throw new Error(
    `Configuration file "${resolved}" must default-export \`defineConfig(...)\` or an auth function.`
  );
}
