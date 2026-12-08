/**
 * Optional in-process Auth & Declarative Row-Level Table Policies (`electric.auth.ts`).
 *
 * Eliminates the need to deploy a separate backend proxy in front of `electric-ts`:
 * users can verify Clerk / JWT / session tokens directly in-process and declare
 * fail-closed per-table row filters, column ceilings, and client `where` rules
 * before requests ever touch `ShapeManager` or PostgreSQL.
 */

import { existsSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import {
  parseTableIdentifier,
  ShapeValidationError,
} from "../engine/key.ts";
import type { ReplicaMode, ShapeDefinition, SubsetParams } from "../types.ts";
import { compileWhereClause } from "../where/evaluator.ts";
import { SqlSyntaxError, tokenizeWhereClause } from "../where/lexer.ts";
import {
  parseWhereClause,
  parseWhereClauseWithSubqueries,
} from "../where/parser.ts";
import {
  normalizeAndValidateSubset,
  parseOrderBySql,
  validateSequentialParams,
} from "../where/subset.ts";
import { baseCorsHeaders } from "./headers.ts";

export type AuthParamsInput = Record<string, unknown> | readonly unknown[];

export interface ElectricAuthContext {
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
  /** `true` when `ELECTRIC_SECRET` is configured and matched `?secret=` or `Bearer` */
  readonly hasValidSecret: boolean;
}

export interface ElectricDeleteAuthContext {
  readonly request: Request;
  readonly url: URL;
  readonly handle?: string;
  readonly shape?: Readonly<ShapeDefinition>;
  readonly hasValidSecret: boolean;
}

export interface ElectricShapeAuthTransform {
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
   * - `"private"` (default when `electric.auth.ts` is active): prevents cross-user CDN caching
   * - `"public"`: emits upstream Electric's CDN-friendly `public, max-age=..., stale-while-revalidate=...` headers
   */
  cache?: "private" | "public";
  /** Extra HTTP headers to attach to the `/v1/shape` response */
  headers?: Record<string, string>;
}

export type ElectricAuthResult =
  | Response
  | ElectricShapeAuthTransform
  | boolean
  | void
  | null
  | undefined;

export type ElectricAuthFn = (
  ctx: ElectricAuthContext
) => ElectricAuthResult | Promise<ElectricAuthResult>;

export interface ElectricAuthConfigObject {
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
  shape?: ElectricAuthFn;
  /**
   * Authorize `DELETE /v1/shape` requests when `ELECTRIC_SECRET` was not supplied.
   * When omitted, client `DELETE /v1/shape` calls without `ELECTRIC_SECRET` are rejected (`403`).
   */
  onDelete?: (
    ctx: ElectricDeleteAuthContext
  ) =>
    | Response
    | boolean
    | void
    | null
    | undefined
    | Promise<Response | boolean | void | null | undefined>;
}

// ============================================================================
// Declarative RLS-Style Table Policies (`defineAuth({ authenticate, tables })`)
// ============================================================================

export type ElectricFilterScalar = string | number | boolean | bigint;

export type ElectricFilterValue =
  | ElectricFilterScalar
  | null
  | readonly ElectricFilterScalar[];

export type ElectricFilterRecord = Record<string, ElectricFilterValue>;

export type ElectricWhereClause =
  | string
  | {
      sql: string;
      params?: AuthParamsInput;
    };

export interface ElectricBaseTablePolicy {
  /**
   * Ceiling of columns clients may project or reference in `where` / `subset__*`.
   * Include primary key column(s) so clients can filter or order by them.
   * If a client requests a narrower `columns` subset, it is intersected against this list.
   */
  columns?: readonly string[];
  /**
   * Controls whether and how clients may pass their own `where` filter on `/v1/shape`:
   * - `false`: disallow client `where` (enforces 1 canonical shape per user/tenant; `subset__*` still works)
   * - `readonly string[]`: allow client `where` ONLY over these listed columns (subqueries always blocked)
   * - `true` (default): allow any non-subquery client `where` over allowed `columns`
   */
  clientWhere?: boolean | readonly string[];
  /** Override replica mode (`"default"` | `"full"`) */
  replica?: ReplicaMode;
  /**
   * Override `Cache-Control` visibility for this table:
   * - `"private"` (default for authenticated or personalized tables)
   * - `"public"` (default for static `public: true` tables)
   */
  cache?: "private" | "public";
}

export interface ElectricAuthenticatedTablePolicy<TUser = unknown>
  extends ElectricBaseTablePolicy {
  public?: false;
  /** Optional gate check after `authenticate` succeeds (`false` -> `403`, or custom `Response`) */
  allow?:
    | boolean
    | ((
        user: TUser,
        ctx: ElectricAuthContext
      ) => boolean | Response | Promise<boolean | Response>);
  /**
   * Structured row-level equality/membership filter ANDed onto every shape request:
   * - `{ user_id: user.id }` -> `"user_id" = $N`
   * - `{ org_id: user.orgIds }` -> `"org_id" = ANY($N)`
   * - `{ deleted_at: null }` -> `"deleted_at" IS NULL`
   */
  filter?:
    | ElectricFilterRecord
    | ((
        user: TUser,
        ctx: ElectricAuthContext
      ) => ElectricFilterRecord | Promise<ElectricFilterRecord>);
  /**
   * SQL row-level predicate (`"published = true"` or `{ sql, params }`) ANDed onto every shape request.
   * Server `where` rules may use `IN (SELECT ...)` subqueries even though client `where` cannot.
   */
  where?:
    | ElectricWhereClause
    | ((
        user: TUser,
        ctx: ElectricAuthContext
      ) => ElectricWhereClause | Promise<ElectricWhereClause>);
  /** Extra HTTP headers to attach to `/v1/shape` responses */
  headers?:
    | Record<string, string>
    | ((
        user: TUser,
        ctx: ElectricAuthContext
      ) =>
        | Record<string, string>
        | undefined
        | Promise<Record<string, string> | undefined>);
}

export interface ElectricPublicTablePolicy<TUser = unknown>
  extends ElectricBaseTablePolicy {
  /** Allow unauthenticated access; static public tables default to `Cache-Control: public` */
  public: true;
  allow?:
    | boolean
    | ((
        user: TUser | null,
        ctx: ElectricAuthContext
      ) => boolean | Response | Promise<boolean | Response>);
  filter?:
    | ElectricFilterRecord
    | ((
        user: TUser | null,
        ctx: ElectricAuthContext
      ) => ElectricFilterRecord | Promise<ElectricFilterRecord>);
  where?:
    | ElectricWhereClause
    | ((
        user: TUser | null,
        ctx: ElectricAuthContext
      ) => ElectricWhereClause | Promise<ElectricWhereClause>);
  headers?:
    | Record<string, string>
    | ((
        user: TUser | null,
        ctx: ElectricAuthContext
      ) =>
        | Record<string, string>
        | undefined
        | Promise<Record<string, string> | undefined>);
}

export type ElectricTablePolicy<TUser = unknown> =
  | ElectricAuthenticatedTablePolicy<TUser>
  | ElectricPublicTablePolicy<TUser>;

export type InferAuthUser<TAuthReturn> = Exclude<
  Awaited<TAuthReturn>,
  Response | false | null | undefined | void
>;

export interface ElectricPolicyAuthConfigWithAuth<TAuthReturn> {
  /**
   * Verify the incoming request once and return a user/session context.
   * Returning `null`, `undefined`, or `false` rejects non-public tables with `401 Unauthorized`.
   * Returning a `Response` sends that response directly (with CORS headers preserved).
   */
  authenticate: (request: Request, ctx: ElectricAuthContext) => TAuthReturn;
  /**
   * Fail-closed allowlist of accessible tables (`"todos"` -> `"public"."todos"`, or `"schema.table"`).
   * Any table not listed in `tables` is automatically rejected with `403 Forbidden`.
   */
  tables: Record<
    string,
    ElectricTablePolicy<NoInfer<InferAuthUser<TAuthReturn>>>
  >;
  onRequest?: ElectricAuthConfigObject["onRequest"];
  onDelete?: ElectricAuthConfigObject["onDelete"];
}

export interface ElectricPolicyAuthConfigWithoutAuth {
  authenticate?: undefined;
  /**
   * Fail-closed allowlist of accessible tables (`"todos"` -> `"public"."todos"`, or `"schema.table"`).
   * Non-public tables without an `authenticate` hook are rejected with `401 Unauthorized`.
   */
  tables: Record<
    string,
    ElectricPublicTablePolicy<null> | ElectricAuthenticatedTablePolicy<undefined>
  >;
  onRequest?: ElectricAuthConfigObject["onRequest"];
  onDelete?: ElectricAuthConfigObject["onDelete"];
}

export interface ElectricPolicyAuthConfig<TUser = unknown> {
  authenticate?: (
    request: Request,
    ctx: ElectricAuthContext
  ) =>
    | TUser
    | Response
    | false
    | null
    | undefined
    | Promise<TUser | Response | false | null | undefined>;
  tables: Record<string, ElectricTablePolicy<TUser>>;
  onRequest?: ElectricAuthConfigObject["onRequest"];
  onDelete?: ElectricAuthConfigObject["onDelete"];
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type ElectricAuthConfig =
  | ElectricAuthFn
  | ElectricAuthConfigObject
  | ElectricPolicyAuthConfig<any>;

export interface NormalizedElectricAuth {
  onRequest?: ElectricAuthConfigObject["onRequest"];
  shape?: ElectricAuthFn;
  onDelete?: ElectricAuthConfigObject["onDelete"];
}

export const DEFAULT_AUTH_FILENAMES = [
  "electric.auth.ts",
  "electric.auth.mts",
  "electric.auth.js",
  "electric.auth.mjs",
] as const;

/**
 * Type-safe helper for authoring an `electric.auth.ts` module.
 */
export function defineAuth<TAuthReturn>(
  auth: ElectricPolicyAuthConfigWithAuth<TAuthReturn>
): ElectricPolicyAuthConfigWithAuth<TAuthReturn>;
export function defineAuth(
  auth: ElectricPolicyAuthConfigWithoutAuth
): ElectricPolicyAuthConfigWithoutAuth;
export function defineAuth<T extends ElectricAuthFn | ElectricAuthConfigObject>(
  auth: T
): T;
export function defineAuth(auth: ElectricAuthConfig): ElectricAuthConfig {
  return auth;
}

const ALLOWED_POLICY_TOP_KEYS: ReadonlySet<string> = new Set([
  "authenticate",
  "tables",
  "onRequest",
  "onDelete",
]);

const ALLOWED_HOOK_TOP_KEYS: ReadonlySet<string> = new Set([
  "shape",
  "onRequest",
  "onDelete",
]);

const ALLOWED_TABLE_POLICY_KEYS: ReadonlySet<string> = new Set([
  "public",
  "allow",
  "filter",
  "where",
  "columns",
  "clientWhere",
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

interface CompiledPredicate {
  sql: string;
  params?: Record<string, unknown>;
}

interface CompiledTablePolicy {
  readonly schema: string;
  readonly table: string;
  readonly isPublic: boolean;
  readonly hasDynamicCallbacks: boolean;
  readonly allow?: ElectricTablePolicy["allow"];
  readonly filter?: ElectricTablePolicy["filter"];
  readonly staticFilter?: CompiledPredicate | null;
  readonly where?: ElectricTablePolicy["where"];
  readonly staticWhere?: CompiledPredicate | null;
  readonly columns?: readonly string[];
  readonly allowedColumnsSet?: ReadonlySet<string>;
  readonly clientWhereMode: "allow" | "deny" | "columns";
  readonly allowedClientWhereSet?: ReadonlySet<string>;
  readonly replica?: ReplicaMode;
  readonly cache: "private" | "public";
  readonly headers?: ElectricTablePolicy["headers"];
}

export function compileFilterRecordToSql(
  record: ElectricFilterRecord
): CompiledPredicate | null {
  if (!isPlainObject(record)) {
    throw new AuthPolicyDeniedError(
      "Table policy `filter` must return a plain object"
    );
  }

  const entries = Object.entries(record);
  if (entries.length === 0) {
    return null;
  }

  const clauses: string[] = [];
  const params: Record<string, unknown> = {};
  let paramIdx = 0;

  for (const [col, val] of entries) {
    if (!col || col.trim().length === 0) {
      throw new AuthPolicyDeniedError(
        "Table policy `filter` contains an empty column name"
      );
    }
    if (val === undefined) {
      throw new AuthPolicyDeniedError(
        `Table policy \`filter\` value for column "${col}" is undefined`
      );
    }

    const quotedCol = quoteIdent(col);

    if (val === null) {
      clauses.push(`${quotedCol} IS NULL`);
      continue;
    }

    if (Array.isArray(val)) {
      const cleanArr: ElectricFilterScalar[] = [];
      for (const elem of val) {
        if (
          typeof elem !== "string" &&
          typeof elem !== "boolean" &&
          typeof elem !== "bigint" &&
          (typeof elem !== "number" || !Number.isFinite(elem))
        ) {
          throw new AuthPolicyDeniedError(
            `Table policy \`filter\` array for column "${col}" contains an invalid element`
          );
        }
        cleanArr.push(elem);
      }
      paramIdx++;
      params[String(paramIdx)] = cleanArr;
      clauses.push(`${quotedCol} = ANY($${paramIdx})`);
      continue;
    }

    if (
      typeof val === "string" ||
      typeof val === "boolean" ||
      typeof val === "bigint" ||
      (typeof val === "number" && Number.isFinite(val))
    ) {
      paramIdx++;
      params[String(paramIdx)] = val;
      clauses.push(`${quotedCol} = $${paramIdx}`);
      continue;
    }

    throw new AuthPolicyDeniedError(
      `Table policy \`filter\` value for column "${col}" has unsupported type`
    );
  }

  const sql =
    clauses.length === 1
      ? clauses[0]!
      : clauses.map((c) => `(${c})`).join(" AND ");
  return {
    sql,
    params: paramIdx > 0 ? params : undefined,
  };
}

function compileServerWhereInput(
  input: ElectricWhereClause
): CompiledPredicate | null {
  let rawSql: string;
  let rawParams: AuthParamsInput | undefined;

  if (typeof input === "string") {
    rawSql = input.trim();
  } else if (isPlainObject(input) && typeof input.sql === "string") {
    for (const k of Object.keys(input)) {
      if (k !== "sql" && k !== "params") {
        throw new AuthPolicyDeniedError(
          `Table policy \`where\` object contains unknown key "${k}"`
        );
      }
    }
    rawSql = input.sql.trim();
    rawParams = input.params as AuthParamsInput | undefined;
  } else {
    throw new AuthPolicyDeniedError(
      "Table policy `where` must be a SQL string or `{ sql, params }`"
    );
  }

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
  if (!rawSql) {
    if (normalizedParams) {
      throw new AuthPolicyDeniedError(
        "Table policy `where` supplied `params` with an empty SQL string"
      );
    }
    return null;
  }

  parseWhereClause(rawSql);
  const paramCount = normalizedParams ? Object.keys(normalizedParams).length : 0;
  const highest = highestPositionalParam(rawSql);
  if (highest > paramCount) {
    throw new AuthPolicyDeniedError(
      `Table policy \`where\` references $${highest} but only ${paramCount} parameter(s) were supplied`
    );
  }

  return {
    sql: rawSql,
    params: normalizedParams,
  };
}

function combineCompiledPredicates(
  first: CompiledPredicate | null,
  second: CompiledPredicate | null
): CompiledPredicate | null {
  if (!first) return second;
  if (!second) return first;

  const firstCount = first.params ? Object.keys(first.params).length : 0;
  const shiftedSecondSql = shiftSqlPositionalParams(second.sql, firstCount);
  const combinedSql = `(${first.sql}\n) AND (${shiftedSecondSql}\n)`;

  let combinedParams: Record<string, unknown> | undefined = first.params
    ? { ...first.params }
    : undefined;
  if (second.params) {
    combinedParams = combinedParams ?? {};
    for (const [k, v] of Object.entries(second.params)) {
      combinedParams[String(Number(k) + firstCount)] = v;
    }
  }

  return {
    sql: combinedSql,
    params: combinedParams,
  };
}

/**
 * Validates client-supplied `columns`, `where`, and `subset` against column ceilings
 * and subquery restrictions before `ShapeManager` or PostgreSQL ever sees the request.
 */
export function validateClientFilterScope(options: {
  table: string;
  clientColumns?: readonly string[];
  clientWhere?: string;
  clientParams?: Record<string, unknown>;
  subset?: SubsetParams;
  allowedColumnsSet?: ReadonlySet<string>;
  clientWhereMode?: "allow" | "deny" | "columns";
  allowedClientWhereSet?: ReadonlySet<string>;
}): void {
  const {
    table,
    clientColumns,
    clientWhere,
    clientParams,
    subset,
    allowedColumnsSet,
    clientWhereMode = "allow",
    allowedClientWhereSet,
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
    if (clientWhereMode === "deny") {
      throw new ShapeValidationError(
        "where",
        `Client where clauses are not allowed on table "${table}"`
      );
    }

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
        "Subqueries are not allowed in a client-supplied where clause when auth is active"
      );
    }

    const clientParamCount = clientParams ? Object.keys(clientParams).length : 0;
    const highestClientParam = highestPositionalParam(trimmedWhere);
    if (highestClientParam > clientParamCount) {
      throw new ShapeValidationError(
        "params",
        `where clause references $${highestClientParam} but only ${clientParamCount} ` +
          `parameter${clientParamCount === 1 ? " was" : "s were"} supplied`
      );
    }

    if (clientWhereMode === "columns" && allowedClientWhereSet) {
      for (const col of compiled.referencedColumns) {
        if (!allowedClientWhereSet.has(col)) {
          throw new ShapeValidationError(
            "where",
            `Column "${col}" is not allowed in client where clauses on table "${table}"`
          );
        }
      }
    } else if (allowedColumnsSet) {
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

  if (subset && allowedColumnsSet) {
    const normSubset = normalizeAndValidateSubset(subset);
    if (normSubset.where) {
      const whereField = subset.where ? "subset.where" : "subset.where_expr";
      const compiledSubset = compileWhereClause(
        normSubset.where,
        normSubset.params
      );
      for (const col of compiledSubset.referencedColumns) {
        if (!allowedColumnsSet.has(col)) {
          throw new ShapeValidationError(
            whereField,
            `Column "${col}" is not available in this shape`
          );
        }
      }
    }
    if (normSubset.orderBy) {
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
}

function compileTablePoliciesAuth(
  config: ElectricPolicyAuthConfig<unknown>
): NormalizedElectricAuth {
  if (
    config.authenticate !== undefined &&
    typeof config.authenticate !== "function"
  ) {
    throw new Error(
      "Invalid Electric auth configuration: `authenticate` must be a function."
    );
  }
  if (!isPlainObject(config.tables)) {
    throw new Error(
      "Invalid Electric auth configuration: `tables` must be a plain object mapping table names to policies."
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
        `Duplicate table policy for "${schema}"."${table}" in Electric auth configuration.`
      );
    }

    const policy = rawPolicy as unknown as ElectricTablePolicy<unknown>;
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

    let staticFilter: CompiledPredicate | null | undefined;
    if (policy.filter !== undefined) {
      if (typeof policy.filter === "function") {
        staticFilter = undefined;
      } else if (isPlainObject(policy.filter)) {
        staticFilter = compileFilterRecordToSql(policy.filter);
      } else {
        throw new Error(
          `Invalid policy for table "${rawKey}": \`filter\` must be a plain object or function.`
        );
      }
    }

    let staticWhere: CompiledPredicate | null | undefined;
    if (policy.where !== undefined) {
      if (typeof policy.where === "function") {
        staticWhere = undefined;
      } else if (
        typeof policy.where === "string" ||
        isPlainObject(policy.where)
      ) {
        staticWhere = compileServerWhereInput(policy.where);
      } else {
        throw new Error(
          `Invalid policy for table "${rawKey}": \`where\` must be a SQL string, \`{ sql, params }\`, or function.`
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

    let clientWhereMode: "allow" | "deny" | "columns" = "allow";
    let allowedClientWhereSet: ReadonlySet<string> | undefined;
    if (policy.clientWhere !== undefined) {
      if (policy.clientWhere === false) {
        clientWhereMode = "deny";
      } else if (policy.clientWhere === true) {
        clientWhereMode = "allow";
      } else if (Array.isArray(policy.clientWhere)) {
        for (const c of policy.clientWhere) {
          if (typeof c !== "string" || c.trim().length === 0) {
            throw new Error(
              `Invalid policy for table "${rawKey}": \`clientWhere\` entries must be non-empty strings.`
            );
          }
        }
        if (policy.clientWhere.length === 0) {
          clientWhereMode = "deny";
        } else {
          clientWhereMode = "columns";
          allowedClientWhereSet = new Set(policy.clientWhere);
        }
      } else {
        throw new Error(
          `Invalid policy for table "${rawKey}": \`clientWhere\` must be a boolean or string array.`
        );
      }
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
      typeof policy.filter === "function" ||
      typeof policy.where === "function" ||
      typeof policy.headers === "function";

    const cache: "private" | "public" =
      policy.cache ?? (isPublic && !hasDynamicCallbacks ? "public" : "private");

    compiledTables.set(mapKey, {
      schema,
      table,
      isPublic,
      hasDynamicCallbacks,
      allow: policy.allow,
      filter: policy.filter,
      staticFilter,
      where: policy.where,
      staticWhere,
      columns,
      allowedColumnsSet,
      clientWhereMode,
      allowedClientWhereSet,
      replica: policy.replica,
      cache,
      headers: policy.headers,
    });
  }

  const shapeHook: ElectricAuthFn = async (ctx) => {
    const policy = compiledTables.get(
      `${ctx.shape.schema}\0${ctx.shape.table}`
    );
    if (!policy) {
      return Response.json({ error: "Forbidden" }, { status: 403 });
    }

    let user: unknown = null;
    if (policy.isPublic) {
      if (policy.hasDynamicCallbacks && config.authenticate) {
        const authOut = await config.authenticate(ctx.request, ctx);
        if (authOut instanceof Response) {
          if (authOut.status !== 401) {
            return authOut;
          }
          user = null;
        } else if (
          authOut === null ||
          authOut === undefined ||
          authOut === false
        ) {
          user = null;
        } else {
          user = authOut;
        }
      }
    } else {
      if (!config.authenticate) {
        return Response.json({ error: "Unauthorized" }, { status: 401 });
      }
      const authOut = await config.authenticate(ctx.request, ctx);
      if (authOut instanceof Response) {
        return authOut;
      }
      if (authOut === null || authOut === undefined || authOut === false) {
        return Response.json({ error: "Unauthorized" }, { status: 401 });
      }
      user = authOut;
    }

    if (policy.allow !== undefined) {
      const decision =
        typeof policy.allow === "function"
          ? await policy.allow(user, ctx)
          : policy.allow;
      if (decision instanceof Response) {
        return decision;
      }
      if (decision !== true) {
        return Response.json({ error: "Forbidden" }, { status: 403 });
      }
    }

    validateClientFilterScope({
      table: policy.table,
      clientColumns: ctx.shape.columns,
      clientWhere: ctx.shape.where,
      clientParams: ctx.shape.params,
      subset: ctx.subset,
      allowedColumnsSet: policy.allowedColumnsSet,
      clientWhereMode: policy.clientWhereMode,
      allowedClientWhereSet: policy.allowedClientWhereSet,
    });

    let filterPred: CompiledPredicate | null = null;
    let wherePred: CompiledPredicate | null = null;
    let resolvedHeaders: Record<string, string> | undefined;

    try {
      if (policy.filter !== undefined) {
        filterPred =
          typeof policy.filter === "function"
            ? compileFilterRecordToSql(await policy.filter(user, ctx))
            : (policy.staticFilter ?? null);
      }

      if (policy.where !== undefined) {
        wherePred =
          typeof policy.where === "function"
            ? compileServerWhereInput(await policy.where(user, ctx))
            : (policy.staticWhere ?? null);
      }

      if (policy.headers !== undefined) {
        const rawHeaders =
          typeof policy.headers === "function"
            ? await policy.headers(user, ctx)
            : policy.headers;
        if (rawHeaders !== undefined) {
          if (!isPlainObject(rawHeaders)) {
            throw new AuthPolicyDeniedError(
              "Table policy `headers` must return a plain object or undefined"
            );
          }
          resolvedHeaders = rawHeaders as Record<string, string>;
        }
      }
    } catch (err) {
      if (err instanceof AuthPolicyDeniedError) {
        console.error(
          JSON.stringify({
            level: "error",
            msg: "auth table policy rejected invalid filter/where value",
            table: `${policy.schema}.${policy.table}`,
            reason: err.message,
          })
        );
        return Response.json({ error: "Forbidden" }, { status: err.status });
      }
      throw err;
    }

    const serverPredicate = combineCompiledPredicates(filterPred, wherePred);

    // Intersect client-requested columns with policy ceiling when both exist
    const effectiveColumns = policy.columns
      ? ctx.shape.columns
        ? [...ctx.shape.columns]
        : [...policy.columns]
      : undefined;

    const transform: ElectricShapeAuthTransform = {
      cache: policy.cache,
    };
    if (serverPredicate) {
      transform.andWhere = {
        sql: serverPredicate.sql,
        params: serverPredicate.params,
      };
    }
    if (effectiveColumns !== undefined) {
      transform.columns = effectiveColumns;
    }
    if (policy.replica !== undefined) {
      transform.replica = policy.replica;
    }
    if (resolvedHeaders !== undefined) {
      transform.headers = resolvedHeaders;
    }
    return transform;
  };

  return {
    onRequest: config.onRequest,
    shape: shapeHook,
    onDelete: config.onDelete,
  };
}

export function normalizeElectricAuth(
  config: ElectricAuthConfig
): NormalizedElectricAuth {
  if (typeof config === "function") {
    return { shape: config };
  }
  if (isPlainObject(config)) {
    if ("tables" in config && "shape" in config) {
      throw new Error(
        "Invalid Electric auth configuration: specify either declarative `tables` policies or a low-level `shape` hook, not both."
      );
    }

    if ("tables" in config) {
      for (const key of Object.keys(config)) {
        if (!ALLOWED_POLICY_TOP_KEYS.has(key)) {
          throw new Error(
            `Invalid Electric auth configuration: unknown option "${key}".`
          );
        }
      }
      return compileTablePoliciesAuth(
        config as unknown as ElectricPolicyAuthConfig<unknown>
      );
    }

    for (const key of Object.keys(config)) {
      if (!ALLOWED_HOOK_TOP_KEYS.has(key)) {
        throw new Error(
          `Invalid Electric auth configuration: unknown option "${key}".`
        );
      }
    }
    const hookConfig = config as ElectricAuthConfigObject;
    if (
      typeof hookConfig.shape === "function" ||
      typeof hookConfig.onRequest === "function" ||
      typeof hookConfig.onDelete === "function"
    ) {
      return {
        onRequest: hookConfig.onRequest,
        shape: hookConfig.shape,
        onDelete: hookConfig.onDelete,
      };
    }
  }
  throw new Error(
    "Invalid Electric auth configuration: expected `defineAuth({ authenticate, tables })`, a function, or an object with `shape`, `onRequest`, or `onDelete`."
  );
}

export function normalizeAuthParams(
  input?: AuthParamsInput
): Record<string, unknown> | undefined {
  if (!input) return undefined;

  const out: Record<string, unknown> = {};
  if (Array.isArray(input)) {
    for (let i = 0; i < input.length; i++) {
      out[String(i + 1)] = input[i];
    }
  } else {
    const rec = input as Record<string, unknown>;
    for (const [rawKey, value] of Object.entries(rec)) {
      const cleanKey = rawKey.startsWith("$") ? rawKey.slice(1) : rawKey;
      out[cleanKey] = value;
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
  let highest = 0;
  for (const tok of tokenizeWhereClause(sql)) {
    if (tok.type === "PARAM") {
      const n = Number(tok.value);
      if (n > highest) highest = n;
    }
  }
  return highest;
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

export function applyAuthTransformToDefinition(
  base: ShapeDefinition,
  transform: ElectricShapeAuthTransform
): ShapeDefinition {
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

/**
 * Checks whether a client-supplied `where` contains any `IN (SELECT ...)` subqueries.
 */
export function clientWhereHasSubqueries(whereSql: string): boolean {
  return parseWhereClauseWithSubqueries(whereSql).subqueries.length > 0;
}

/**
 * Ensures custom auth `Response`s (such as `401`/`403` JSON errors) carry CORS headers
 * by default so browser `@electric-sql/client` instances can read the HTTP status code
 * and trigger token refresh hooks instead of failing with an opaque CORS error.
 */
export function ensureAuthResponseCors(response: Response): Response {
  if (response.headers.has("access-control-allow-origin")) {
    return response;
  }
  const headers = new Headers(baseCorsHeaders());
  response.headers.forEach((value, key) => {
    headers.set(key, value);
  });
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

export function discoverAuthFilePath(
  explicitPath?: string,
  cwd = process.cwd()
): string | null {
  if (explicitPath) {
    const resolved = path.resolve(cwd, explicitPath);
    if (!existsSync(resolved)) {
      throw new Error(`Electric auth file not found at: ${resolved}`);
    }
    return resolved;
  }

  for (const filename of DEFAULT_AUTH_FILENAMES) {
    const candidate = path.resolve(cwd, filename);
    if (existsSync(candidate)) {
      return candidate;
    }
  }
  return null;
}

export async function loadElectricAuthFile(
  filePath: string
): Promise<NormalizedElectricAuth> {
  const resolved = path.resolve(filePath);
  if (!existsSync(resolved)) {
    throw new Error(`Electric auth file not found at: ${resolved}`);
  }

  const mod = (await import(pathToFileURL(resolved).href)) as Record<
    string,
    unknown
  >;

  const candidate =
    mod.default ??
    (typeof mod.auth === "function" ||
    (mod.auth && typeof mod.auth === "object")
      ? mod.auth
      : undefined);

  if (candidate !== undefined) {
    return normalizeElectricAuth(candidate as ElectricAuthConfig);
  }

  if (isPlainObject(mod.tables)) {
    return normalizeElectricAuth({
      authenticate: mod.authenticate as ElectricPolicyAuthConfig["authenticate"],
      tables: mod.tables as ElectricPolicyAuthConfig["tables"],
      onRequest: mod.onRequest as ElectricAuthConfigObject["onRequest"],
      onDelete: mod.onDelete as ElectricAuthConfigObject["onDelete"],
    });
  }

  if (
    typeof mod.shape === "function" ||
    typeof mod.onRequest === "function" ||
    typeof mod.onDelete === "function"
  ) {
    return normalizeElectricAuth({
      shape: mod.shape as ElectricAuthFn | undefined,
      onRequest: mod.onRequest as ElectricAuthConfigObject["onRequest"],
      onDelete: mod.onDelete as ElectricAuthConfigObject["onDelete"],
    });
  }

  throw new Error(
    `Auth module "${resolved}" must default-export \`defineAuth(...)\` or an auth function.`
  );
}
