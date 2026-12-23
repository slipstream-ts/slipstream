/**
 * Web-standard HTTP, Long-Polling (`live=true`), and Server-Sent Events (`live_sse=true`)
 * Handler for `/v1/query`, integrated directly with `Slipstream`'s built-in auth
 * architecture (`defineConfig` / `slipstream.config.ts` `query` hook + `SLIPSTREAM_SECRET`).
 *
 * Wire-compatible with ElectricSQL's ShapeLog HTTP protocol (`offset=-1`, `0_0`,
 * `electric-handle`, `electric-offset`, `electric-schema`, `electric-up-to-date`,
 * `electric-cursor`, `409 must-refetch`), so both `@electric-sql/client` `ShapeStream`
 * and `LiveQueryStream` work directly against `/v1/query` with zero extra proxy server.
 */

import { createHash } from "node:crypto";
import {
  applyCorsToPlan,
  initialChangesOnlyPlan,
  isTransientDatabaseError,
  requestFaultSqlState,
  jsonPlan,
  snapshotPlan,
  MAX_REQUEST_BODY_BYTES,
  mergeHeaderToken,
  type SyncResponsePlan,
  applyCorsToResponse,
  secretAuthSource,
  invalidPlainObjectReason,
  mustRefetchPlan,
  retryableUnavailablePlan,
  runOnRequestHook,
  serveSyncStreamPlan,
  type SyncStreamSource,
} from "../http/sync-protocol.ts";
import { scanSync, type Node, type RangeVar, type SelectStmt } from "libpg-query";
import type { SlipstreamAuthConfigObject } from "../http/auth.ts";
import { baseCorsHeaders, normalizeCors, type CorsConfig } from "../http/headers.ts";
import { webHandlerFromCore, type SlipstreamRequestView } from "../http/handler.ts";
import { isStorageWriteError } from "../storage/errors.ts";
import { isValidShapeOffset } from "../offset.ts";
import { getOwn } from "../own-keys.ts";
import { DbConfigurationError } from "../pg/publication-manager.ts";
import {
  isInsufficientPrivilegeError,
  rowSecurityRefusalMessage,
} from "../pg/row-security.ts";
import {
  LiveQueryManager,
  LiveQueryQuotaExceededError,
  SnapshotWalBufferOverflowError,
} from "./live-query-manager.ts";
import {
  assertLiveSqlLength,
  ensurePgParserLoaded,
  extractStringList,
  LiveSqlSyntaxError,
  LiveSqlValidationError,
  parseLiveSelectSync,
} from "./pg-ast.ts";

export type LiveAuthParamsInput = Record<string, unknown> | readonly unknown[];

export interface SlipstreamLiveQueryAuthContext {
  /** Incoming Web-standard Request (compatible with `@clerk/backend`, `jose`, `better-auth`, etc.) */
  readonly request: Request;
  /** Parsed request URL */
  readonly url: URL;
  /** HTTP method (`"GET"` | `"POST"`) */
  readonly method: string;
  /** Client-requested SQL string (empty string if client passed only a named `queryName`) */
  readonly sql: string;
  /** Optional named query identifier (`?name=...` or `body.name`) resolved by the auth hook */
  readonly queryName?: string;
  /** Positional `$1..$N` parameter array */
  readonly params: readonly unknown[];
  /** `true` when `SLIPSTREAM_SECRET` is configured and matched `?secret=` or `Authorization: Bearer` */
  readonly hasValidSecret: boolean;
}

export interface SlipstreamLiveQueryDeleteAuthContext {
  readonly request: Request;
  readonly url: URL;
  readonly handle?: string;
  readonly hasValidSecret: boolean;
}

export interface LiveQueryTableSecurityPolicy {
  /**
   * Optional ceiling of columns exposed to the client query (`SELECT "c1", "c2" ...`).
   * Note: `where` is evaluated against the underlying physical table BEFORE projecting `columns`,
   * so RLS policies can filter on hidden columns (such as `user_id` or `deleted_at`) without exposing them!
   */
  readonly columns?: readonly string[];
  /** Optional server-enforced row predicate (`WHERE (...)`) for this physical table. */
  readonly where?:
    | string
    | {
        sql: string;
        params?: LiveAuthParamsInput;
      };
}

export interface SlipstreamLiveQueryAuthTransform {
  /** Replace or define the SQL `SELECT` query to execute (e.g. resolving `queryName` or overriding client SQL) */
  sql?: string;
  /** Positional `$1..$N` parameters (`[v1, v2]` or `{ "1": v1, "2": v2 }`) */
  params?: LiveAuthParamsInput;
  /**
   * Per-table RLS security-barrier policies (`"schema.table"` or `"table"` -> `{ columns, where }`).
   * Automatically synthesized when using declarative `defineConfig({ authenticate, tables })`.
   */
  tablePolicies?: Readonly<Record<string, LiveQueryTableSecurityPolicy>>;
  /**
   * Safely scope any client `SELECT` query by rewriting every physical base-table scan
   * (across `FROM`, `JOIN`, subqueries, `UNION` branches, and CTE bodies) into a
   * PostgreSQL RLS-style security-barrier subquery `(SELECT * FROM "schema"."table" WHERE (<andWhere>)) AS "alias"`
   * BEFORE client `WHERE`, `JOIN`, aggregation, or `SELECT` projections run,
   * after AST validation via `libpg-query` and automatic `$1..$N` parameter shifting.
   */
  andWhere?:
    | string
    | {
        sql: string;
        params?: LiveAuthParamsInput;
      };
  /**
   * Optional tenant/user principal identifier used to isolate per-principal persistent live-query quotas
   * (`maxPersistedQueriesPerPrincipal`). Defaults automatically to a SHA-256 fingerprint of `andWhere` or `Authorization`.
   */
  principalId?: string;
  /**
   * Responses default to private. A request that authenticates the server secret
   * only through a bearer header stays private even when this is set to "public".
   */
  cache?: "private" | "public";
  /** Extra HTTP headers to attach to the `/v1/query` response */
  headers?: Record<string, string>;
}

export type SlipstreamLiveQueryAuthResult =
  | Response
  | SlipstreamLiveQueryAuthTransform
  | boolean
  | void
  | null
  | undefined;

export type SlipstreamLiveQueryAuthFn = (
  ctx: SlipstreamLiveQueryAuthContext
) => SlipstreamLiveQueryAuthResult | Promise<SlipstreamLiveQueryAuthResult>;

export interface LiveQueryHttpHandlerOptions {
  liveQueryManager: LiveQueryManager;
  /** Called when a request failed because the store could not write (volume full, I/O error). */
  onStorageWriteError?: () => void;
  defaultPageSize?: number;
  livePollTimeoutMs?: number;
  sseHeartbeatIntervalMs?: number;
  sseTimeoutMs?: number;
  cacheMaxAge?: number;
  cacheStaleAge?: number;
  allowQueryDeletion?: boolean;
  sendCacheHeaders?: boolean;
  secret?: string;
  /** False before the initial replication slot handshake completes on boot, answering `/v1/query` with 503 Retry-After: 1. */
  isReady?: () => boolean;
  cors?: CorsConfig;
  onRequest?: SlipstreamAuthConfigObject["onRequest"];
  /**
   * Built-in `slipstream.config.ts` / `defineConfig` hook for authorizing, resolving,
   * or tenant-scoping `/v1/query` requests directly in-process (no `seal()` round-trip required).
   */
  authorizeQuery?: SlipstreamLiveQueryAuthFn;
  authorizeDeleteQuery?: (
    ctx: SlipstreamLiveQueryDeleteAuthContext
  ) =>
    | Response
    | boolean
    | void
    | null
    | undefined
    | Promise<Response | boolean | void | null | undefined>;
}

/** Maximum positional parameters accepted on `/v1/query` (prevents sparse-array OOM DoS). */
const MAX_LIVE_QUERY_PARAMS = 10_000;
/** Statements longer than this wait for their turn before they are scanned and parsed. */
const LONG_STATEMENT_LENGTH = 4 * 1024;
const FORBIDDEN_PARAM_KEYS = new Set(["__proto__", "constructor", "prototype"]);
/**
 * Identity of every caller that presents the shared `SLIPSTREAM_SECRET`. Its prefix is one an auth
 * hook's `principalId` (always `principal:...`) cannot produce.
 */
const SHARED_SECRET_PRINCIPAL_ID = "secret:shared";

function jsonStringifyBigIntSafe(value: unknown): string {
  return JSON.stringify(value, (_k, v) =>
    typeof v === "bigint" ? `${v.toString()}n` : v
  );
}

const LIVE_QUERY_AUTH_TRANSFORM_KEYS: ReadonlySet<string> = new Set([
  "sql",
  "params",
  "tablePolicies",
  "andWhere",
  "principalId",
  "cache",
  "headers",
]);

export function invalidLiveQueryAuthTransformReason(value: unknown): string | null {
  return invalidPlainObjectReason(value, LIVE_QUERY_AUTH_TRANSFORM_KEYS);
}

export function normalizeLiveAuthParams(
  input: LiveAuthParamsInput | undefined
): unknown[] {
  if (!input) return [];
  if (Array.isArray(input)) {
    if (input.length > MAX_LIVE_QUERY_PARAMS) {
      throw new LiveSqlValidationError(
        `Too many query parameters (max ${MAX_LIVE_QUERY_PARAMS})`
      );
    }
    return [...input];
  }
  const rec = input as Record<string, unknown>;
  const rawKeys = Object.keys(rec);
  if (rawKeys.length === 0) return [];
  if (rawKeys.length > MAX_LIVE_QUERY_PARAMS) {
    throw new LiveSqlValidationError(
      `Too many query parameters (max ${MAX_LIVE_QUERY_PARAMS})`
    );
  }
  const nums: number[] = [];
  for (const k of rawKeys) {
    if (FORBIDDEN_PARAM_KEYS.has(k)) {
      throw new LiveSqlValidationError(`Invalid parameter key "${k}"`);
    }
    if (!/^[1-9]\d*$/.test(k)) {
      throw new LiveSqlValidationError(
        `Query parameter keys must be positive sequential integers starting at 1 (got "${k}")`
      );
    }
    const n = Number(k);
    if (!Number.isSafeInteger(n) || n > MAX_LIVE_QUERY_PARAMS) {
      throw new LiveSqlValidationError(
        `Query parameter index $${k} exceeds maximum allowed (${MAX_LIVE_QUERY_PARAMS})`
      );
    }
    nums.push(n);
  }
  nums.sort((a, b) => a - b);
  for (let i = 0; i < nums.length; i++) {
    if (nums[i] !== i + 1) {
      throw new LiveSqlValidationError(
        `Query parameters must be contiguous sequential integers 1..${nums.length} (missing $${i + 1})`
      );
    }
  }
  const out = new Array<unknown>(nums.length);
  for (let i = 1; i <= nums.length; i++) {
    const v = rec[String(i)];
    out[i - 1] = v === undefined ? null : v;
  }
  return out;
}

/**
 * Shifts `$1..$N` positional parameter tokens inside `sql` by `+offset` using
 * PostgreSQL's official `libpg-query` C lexer (`scanSync`), ignoring `$1` inside
 * string literals, dollar-quoted strings, or SQL comments!
 */
export function shiftPostgresParams(sql: string, offset: number): string {
  if (offset === 0) return sql;
  const scanned = scanSync(sql);
  const buf = Buffer.from(sql, "utf8");
  const pieces: string[] = [];
  let byteCursor = 0;

  for (const tok of scanned.tokens ?? []) {
    if (tok.tokenName === "PARAM") {
      pieces.push(buf.subarray(byteCursor, tok.start).toString("utf8"));
      const rawParam = buf.subarray(tok.start, tok.end).toString("utf8");
      const num = Number(rawParam.slice(1));
      pieces.push(`$${num + offset}`);
      byteCursor = tok.end;
    }
  }
  pieces.push(buf.subarray(byteCursor).toString("utf8"));
  return pieces.join("");
}

function quotePgIdent(ident: string): string {
  return `"${ident.replace(/"/g, '""')}"`;
}

function highestPostgresParam(sql: string): number {
  const scanned = scanSync(sql);
  const buf = Buffer.from(sql, "utf8");
  let highest = 0;
  for (const tok of scanned.tokens ?? []) {
    if (tok.tokenName === "PARAM") {
      const rawParam = buf.subarray(tok.start, tok.end).toString("utf8");
      const num = Number(rawParam.slice(1));
      if (num > highest) highest = num;
    }
  }
  return highest;
}

/**
 * Schema-qualifies any unqualified physical `RangeVar` inside a server-authored `where` / `andWhere`
 * predicate (`FROM featured_projects` -> `FROM "public"."featured_projects"`) so a malicious client
 * query can NEVER shadow a policy subquery table using `WITH featured_projects AS (...)`!
 */
function schemaQualifyPredicatePhysicalTables(
  predicateSql: string,
  defaultSchema: string
): { readonly sql: string; readonly physicalTableCount: number } {
  const prefix = "SELECT 1 WHERE ";
  const wrapped = `${prefix}${predicateSql}`;
  const parsedPred = parseLiveSelectSync(wrapped, defaultSchema);
  const unqualified = parsedPred.physicalRangeVars.filter(
    (rv) => !rv.schemaname && typeof rv.location === "number" && rv.location >= 0
  );
  if (unqualified.length === 0) {
    return {
      sql: predicateSql,
      physicalTableCount: parsedPred.physicalRangeVars.length,
    };
  }

  const prefixBytes = Buffer.byteLength(prefix, "utf8");
  const wrappedBuf = Buffer.from(wrapped, "utf8");
  const predBuf = Buffer.from(predicateSql, "utf8");
  const tokens = (scanSync(wrapped).tokens ?? []).filter(
    (t) => t.tokenName !== "C_COMMENT" && t.tokenName !== "SQL_COMMENT"
  );
  const idxByStart = new Map<number, number>();
  tokens.forEach((t, idx) => idxByStart.set(t.start, idx));

  const insertOffsets: number[] = [];
  for (const rv of unqualified) {
    let idx = idxByStart.get(rv.location!);
    if (idx === undefined) continue;
    const text = wrappedBuf
      .subarray(tokens[idx]!.start, tokens[idx]!.end)
      .toString("utf8");
    if (text.toLowerCase() === "only" && idx + 1 < tokens.length) {
      idx++;
    }
    const relByteOffset = tokens[idx]!.start - prefixBytes;
    if (relByteOffset >= 0 && relByteOffset <= predBuf.length) {
      insertOffsets.push(relByteOffset);
    }
  }

  insertOffsets.sort((a, b) => a - b);
  const schemaPrefix = `${quotePgIdent(defaultSchema)}.`;
  const pieces: string[] = [];
  let cursor = 0;
  for (const off of insertOffsets) {
    pieces.push(predBuf.subarray(cursor, off).toString("utf8"));
    pieces.push(schemaPrefix);
    cursor = off;
  }
  pieces.push(predBuf.subarray(cursor).toString("utf8"));

  return {
    sql: pieces.join(""),
    physicalTableCount: parsedPred.physicalRangeVars.length,
  };
}

/**
 * Rewrites every physical base-table `RangeVar` in `sql` into an RLS-style
 * security-barrier subquery `(SELECT <cols|*> FROM "schema"."table" [WHERE (<shiftedExtra>)]) AS "alias"`
 * so client projections (`SELECT 100 AS org_id`), excluded-column probes, `LEFT JOIN`s,
 * subqueries, and CTEs can NEVER bypass or spoof the server's per-table policies!
 */
function rewriteBaseTablesWithResolvedBarriers(
  sql: string,
  physicalRangeVars: readonly RangeVar[],
  resolveBarrierForTable: (
    schema: string,
    table: string
  ) => { readonly projSql: string; readonly shiftedWhere?: string },
  defaultSchema: string
): string {
  if (physicalRangeVars.length === 0) {
    throw new LiveSqlValidationError(
      "Tenant-scoped query must reference at least one base table"
    );
  }

  const scanned = scanSync(sql);
  const tokens = (scanned.tokens ?? []).filter(
    (t) => t.tokenName !== "C_COMMENT" && t.tokenName !== "SQL_COMMENT"
  );
  const buf = Buffer.from(sql, "utf8");
  const tokText = (idx: number): string => {
    const t = tokens[idx];
    if (!t) return "";
    return buf.subarray(t.start, t.end).toString("utf8");
  };
  const tokIdxByStart = new Map<number, number>();
  for (let i = 0; i < tokens.length; i++) {
    tokIdxByStart.set(tokens[i]!.start, i);
  }

  const edits: Array<{ start: number; end: number; replacement: string }> = [];

  for (const rv of physicalRangeVars) {
    const loc = rv.location;
    if (typeof loc !== "number" || loc < 0) {
      throw new LiveSqlValidationError("Unable to locate base table reference in query");
    }
    const baseIdx = tokIdxByStart.get(loc);
    if (baseIdx === undefined) {
      throw new LiveSqlValidationError("Unable to align base table token in query");
    }

    let startIdx = baseIdx;
    let cur = baseIdx;
    if (tokText(cur).toLowerCase() === "only") {
      cur++;
    } else if (
      rv.inh === false &&
      startIdx > 0 &&
      tokText(startIdx - 1).toLowerCase() === "only"
    ) {
      startIdx--;
    }

    if (rv.catalogname) {
      cur++;
      if (tokText(cur) !== ".") {
        throw new LiveSqlValidationError("Malformed catalog-qualified table reference");
      }
      cur++;
    }
    if (rv.schemaname) {
      cur++;
      if (tokText(cur) !== ".") {
        throw new LiveSqlValidationError("Malformed schema-qualified table reference");
      }
      cur++;
    }

    // Consume `relname`
    if (cur >= tokens.length) {
      throw new LiveSqlValidationError("Unexpected end of tokens in table reference");
    }
    cur++;

    // Optional `FROM tbl *` inheritance marker
    if (tokText(cur) === "*") {
      cur++;
    }

    if (rv.alias) {
      if (tokText(cur).toLowerCase() === "as") {
        cur++;
      }
      if (cur >= tokens.length) {
        throw new LiveSqlValidationError("Unexpected end of tokens in table alias");
      }
      cur++;

      if (rv.alias.colnames && rv.alias.colnames.length > 0) {
        if (tokText(cur) !== "(") {
          throw new LiveSqlValidationError("Expected '(' for column alias list");
        }
        let depth = 0;
        while (cur < tokens.length) {
          const t = tokText(cur);
          cur++;
          if (t === "(") depth++;
          else if (t === ")") {
            depth--;
            if (depth === 0) break;
          }
        }
        if (depth !== 0) {
          throw new LiveSqlValidationError("Unclosed column alias list");
        }
      }
    }

    const spanStart = tokens[startIdx]!.start;
    const spanEnd = tokens[cur - 1]!.end;

    const schema = rv.schemaname || defaultSchema;
    const table = rv.relname ?? "";
    const effectiveAlias = rv.alias?.aliasname || table;
    const onlyPrefix = rv.inh === false ? "ONLY " : "";
    const colAliases =
      rv.alias?.colnames && rv.alias.colnames.length > 0
        ? ` (${extractStringList(rv.alias.colnames).map(quotePgIdent).join(", ")})`
        : "";

    const barrier = resolveBarrierForTable(schema, table);
    const whereClause = barrier.shiftedWhere
      ? ` WHERE (${barrier.shiftedWhere}\n)`
      : "";
    const replacement = `(SELECT ${barrier.projSql} FROM ${onlyPrefix}${quotePgIdent(schema)}.${quotePgIdent(table)}${whereClause}) AS ${quotePgIdent(effectiveAlias)}${colAliases}`;
    edits.push({ start: spanStart, end: spanEnd, replacement });
  }

  edits.sort((a, b) => a.start - b.start);
  for (let i = 1; i < edits.length; i++) {
    if (edits[i]!.start < edits[i - 1]!.end) {
      throw new LiveSqlValidationError("Overlapping table references in query");
    }
  }

  const pieces: string[] = [];
  let cursor = 0;
  for (const edit of edits) {
    pieces.push(buf.subarray(cursor, edit.start).toString("utf8"));
    pieces.push(edit.replacement);
    cursor = edit.end;
  }
  pieces.push(buf.subarray(cursor).toString("utf8"));
  return pieces.join("");
}

/**
 * Post-rewrite structural AST invariant: verifies that 100% of client physical base-table
 * `RangeVar`s in the rewritten `SelectStmt` sit inside single-table barrier subqueries.
 */
function assertAllBaseTablesInsideAuthBarrier(
  stmt: SelectStmt,
  defaultSchema = "public",
  unfilteredAllowedTables: ReadonlySet<string> = new Set(),
  visibleCtes: ReadonlySet<string> = new Set(),
  isBarrierSubselect = false
): void {
  const nextCtes = new Set(visibleCtes);
  if (stmt.withClause?.ctes) {
    const isRecursive = Boolean(stmt.withClause.recursive);
    for (const cteNode of stmt.withClause.ctes) {
      if (!("CommonTableExpr" in cteNode) || !cteNode.CommonTableExpr) continue;
      const cte = cteNode.CommonTableExpr;
      const cteName = cte.ctename ?? "";
      if (isRecursive && cteName) nextCtes.add(cteName.toLowerCase());
      if (cte.ctequery && "SelectStmt" in cte.ctequery && cte.ctequery.SelectStmt) {
        assertAllBaseTablesInsideAuthBarrier(
          cte.ctequery.SelectStmt,
          defaultSchema,
          unfilteredAllowedTables,
          nextCtes,
          false
        );
      }
      if (cteName) nextCtes.add(cteName.toLowerCase());
    }
  }

  if (stmt.op && stmt.op !== "SETOP_NONE") {
    if (stmt.larg) {
      assertAllBaseTablesInsideAuthBarrier(
        stmt.larg,
        defaultSchema,
        unfilteredAllowedTables,
        nextCtes,
        false
      );
    }
    if (stmt.rarg) {
      assertAllBaseTablesInsideAuthBarrier(
        stmt.rarg,
        defaultSchema,
        unfilteredAllowedTables,
        nextCtes,
        false
      );
    }
    return;
  }

  const checkFrom = (node: Node, allowPhysical: boolean): void => {
    if ("RangeVar" in node && node.RangeVar) {
      const rv = node.RangeVar;
      if (!rv.schemaname && nextCtes.has((rv.relname ?? "").toLowerCase())) {
        return;
      }
      if (!allowPhysical) {
        throw new LiveSqlValidationError(
          "Internal auth scope error: unwrapped physical table scan detected"
        );
      }
      return;
    }
    if ("JoinExpr" in node && node.JoinExpr) {
      if (node.JoinExpr.larg) checkFrom(node.JoinExpr.larg, false);
      if (node.JoinExpr.rarg) checkFrom(node.JoinExpr.rarg, false);
      if (node.JoinExpr.quals) checkExpr(node.JoinExpr.quals);
      return;
    }
    if ("RangeSubselect" in node && node.RangeSubselect) {
      const sub = node.RangeSubselect.subquery;
      if (sub && "SelectStmt" in sub && sub.SelectStmt) {
        const s = sub.SelectStmt;
        let innerTableKey = "";
        if (s.fromClause?.length === 1 && "RangeVar" in s.fromClause[0]! && s.fromClause[0]!.RangeVar) {
          const innerRv = s.fromClause[0]!.RangeVar;
          innerTableKey = `${innerRv.schemaname || defaultSchema}.${innerRv.relname ?? ""}`;
        }
        const looksLikeBarrier =
          innerTableKey.length > 0 &&
          (Boolean(s.whereClause) || unfilteredAllowedTables.has(innerTableKey)) &&
          (!s.op || s.op === "SETOP_NONE");
        assertAllBaseTablesInsideAuthBarrier(
          s,
          defaultSchema,
          unfilteredAllowedTables,
          nextCtes,
          looksLikeBarrier
        );
      }
    }
  };

  const checkExpr = (node: unknown): void => {
    if (!node || typeof node !== "object") return;
    if (Array.isArray(node)) {
      for (const item of node) checkExpr(item);
      return;
    }
    const rec = node as Record<string, unknown>;
    if ("SubLink" in rec && rec.SubLink) {
      const sl = rec.SubLink as { testexpr?: unknown; subselect?: { SelectStmt?: SelectStmt } };
      checkExpr(sl.testexpr);
      if (sl.subselect?.SelectStmt) {
        assertAllBaseTablesInsideAuthBarrier(
          sl.subselect.SelectStmt,
          defaultSchema,
          unfilteredAllowedTables,
          nextCtes,
          false
        );
      }
      return;
    }
    for (const v of Object.values(rec)) checkExpr(v);
  };

  for (const fi of stmt.fromClause ?? []) {
    let allowHere = false;
    if (isBarrierSubselect && (stmt.fromClause?.length ?? 0) === 1 && "RangeVar" in fi && fi.RangeVar) {
      const tKey = `${fi.RangeVar.schemaname || defaultSchema}.${fi.RangeVar.relname ?? ""}`;
      allowHere = Boolean(stmt.whereClause) || unfilteredAllowedTables.has(tKey);
    }
    checkFrom(fi, allowHere);
  }
  checkExpr(stmt.targetList);
  // Inside a server-constructed barrier subselect, `stmt.whereClause` is the server's own trusted RLS predicate
  if (!isBarrierSubselect) {
    checkExpr(stmt.whereClause);
  }
  checkExpr(stmt.groupClause);
  checkExpr(stmt.havingClause);
  checkExpr(stmt.windowClause);
  checkExpr(stmt.sortClause);
  checkExpr(stmt.limitCount);
  checkExpr(stmt.limitOffset);
  checkExpr(stmt.valuesLists);
}

/**
 * Applies an `SlipstreamLiveQueryAuthTransform` (`sql`, `params`, `tablePolicies`, `andWhere`) safely
 * after validating SQL fragments through PostgreSQL's C parser (`libpg-query`).
 */
export function applyLiveQueryAuthTransform(
  baseSql: string,
  baseParams: readonly unknown[],
  transform: SlipstreamLiveQueryAuthTransform,
  defaultSchema = "public"
): { sql: string; params: unknown[] } {
  let sql = ("sql" in transform && transform.sql !== undefined
    ? transform.sql
    : baseSql
  ).trim();

  let params =
    "sql" in transform && transform.sql !== undefined
      ? normalizeLiveAuthParams(transform.params)
      : transform.params !== undefined
        ? normalizeLiveAuthParams(transform.params)
        : [...baseParams];

  if (!sql) {
    throw new LiveSqlValidationError("SQL query is required");
  }

  // Validate base query AST first so multi-statement or comment injection cannot escape parens
  let parsedBase = parseLiveSelectSync(sql, defaultSchema);

  if (transform.tablePolicies !== undefined || transform.andWhere !== undefined) {
    // Reject client queries that reference `$N` beyond `params.length` so clients
    // cannot probe parameters appended by `tablePolicies` or `andWhere`!
    const highestBaseParam = highestPostgresParam(sql);
    if (highestBaseParam > params.length) {
      throw new LiveSqlValidationError(
        `there is no parameter $${highestBaseParam}`
      );
    }
  }

  if (
    transform.tablePolicies !== undefined &&
    parsedBase.physicalRangeVars.length > 0
  ) {
    const policiesRecord = transform.tablePolicies;
    const resolvedByTableKey = new Map<
      string,
      {
        projSql: string;
        shiftedWhere?: string;
        predPhysicalTableCount: number;
      }
    >();
    const unfilteredAllowedTables = new Set<string>();
    const nextParams = [...params];

    for (const rv of parsedBase.physicalRangeVars) {
      const schema = rv.schemaname || defaultSchema;
      const table = rv.relname ?? "";
      const tKey = `${schema}.${table}`;
      if (resolvedByTableKey.has(tKey)) continue;

      // Own members only: a table named `constructor`, `toString` or `__proto__` must not
      // find Object.prototype's members and pass as an unfiltered policy (issue 306).
      const tp =
        getOwn(policiesRecord, tKey) ??
        (schema === defaultSchema ? getOwn(policiesRecord, table) : undefined);
      if (!tp) {
        throw new LiveSqlValidationError(
          `Table "${tKey}" is not permitted by tablePolicies`
        );
      }

      const uniqueCols =
        tp.columns && tp.columns.length > 0
          ? [...new Set(tp.columns)]
          : undefined;
      const projSql = uniqueCols
        ? uniqueCols.map(quotePgIdent).join(", ")
        : "*";

      const extraRaw =
        tp.where === undefined
          ? ""
          : typeof tp.where === "string"
            ? tp.where.trim()
            : tp.where.sql.trim();
      const extraParams =
        tp.where === undefined || typeof tp.where === "string"
          ? []
          : normalizeLiveAuthParams(tp.where.params);

      let shiftedWhere: string | undefined;
      let predPhysicalTableCount = 0;

      if (extraRaw.length > 0) {
        const highestExtraParam = highestPostgresParam(extraRaw);
        if (highestExtraParam > extraParams.length) {
          throw new LiveSqlValidationError(
            `Table policy predicate for "${tKey}" references $${highestExtraParam} but only ${extraParams.length} parameter(s) were supplied`
          );
        }
        const qualifiedPred = schemaQualifyPredicatePhysicalTables(
          extraRaw,
          defaultSchema
        );
        shiftedWhere = shiftPostgresParams(qualifiedPred.sql, nextParams.length);
        nextParams.push(...extraParams);
        predPhysicalTableCount = qualifiedPred.physicalTableCount;
      } else {
        unfilteredAllowedTables.add(tKey);
      }

      resolvedByTableKey.set(tKey, {
        projSql,
        shiftedWhere,
        predPhysicalTableCount,
      });
    }

    let expectedPhysicalCount = 0;
    for (const rv of parsedBase.physicalRangeVars) {
      const tKey = `${rv.schemaname || defaultSchema}.${rv.relname ?? ""}`;
      const info = resolvedByTableKey.get(tKey)!;
      expectedPhysicalCount += 1 + info.predPhysicalTableCount;
    }

    sql = rewriteBaseTablesWithResolvedBarriers(
      sql,
      parsedBase.physicalRangeVars,
      (schema, table) => resolvedByTableKey.get(`${schema}.${table}`)!,
      defaultSchema
    );
    params = nextParams;

    const reparsed = parseLiveSelectSync(sql, defaultSchema);
    if (reparsed.physicalRangeVars.length !== expectedPhysicalCount) {
      throw new LiveSqlValidationError(
        "Unexpected base table count after applying tablePolicies"
      );
    }
    assertAllBaseTablesInsideAuthBarrier(
      reparsed.stmt,
      defaultSchema,
      unfilteredAllowedTables
    );
    parsedBase = reparsed;
  }

  if (transform.andWhere !== undefined) {
    const extraRaw =
      typeof transform.andWhere === "string"
        ? transform.andWhere.trim()
        : transform.andWhere.sql.trim();
    const extraParams =
      typeof transform.andWhere === "string"
        ? []
        : normalizeLiveAuthParams(transform.andWhere.params);

    if (extraRaw.length > 0) {
      // Validate predicate independently via Postgres parser & schema-qualify subquery tables against CTE shadowing
      const highestExtraParam = highestPostgresParam(extraRaw);
      if (highestExtraParam > extraParams.length) {
        throw new LiveSqlValidationError(
          `andWhere predicate references $${highestExtraParam} but only ${extraParams.length} parameter(s) were supplied`
        );
      }
      const qualifiedPred = schemaQualifyPredicatePhysicalTables(
        extraRaw,
        defaultSchema
      );

      const shiftedExtra = shiftPostgresParams(qualifiedPred.sql, params.length);
      sql = rewriteBaseTablesWithResolvedBarriers(
        sql,
        parsedBase.physicalRangeVars,
        () => ({ projSql: "*", shiftedWhere: shiftedExtra }),
        defaultSchema
      );
      params = [...params, ...extraParams];
      // Verify combined query parses cleanly and all physical base tables are inside auth barriers
      const reparsed = parseLiveSelectSync(sql, defaultSchema);
      if (
        reparsed.physicalRangeVars.length !==
        parsedBase.physicalRangeVars.length +
          qualifiedPred.physicalTableCount * parsedBase.physicalRangeVars.length
      ) {
        throw new LiveSqlValidationError(
          "Unexpected base table count after applying auth scope"
        );
      }
      assertAllBaseTablesInsideAuthBarrier(reparsed.stmt, defaultSchema);
    }
  }

  return { sql, params };
}

export function createLiveQueryHttpHandler(
  options: LiveQueryHttpHandlerOptions
): (request: Request) => Promise<Response> {
  return webHandlerFromCore(createLiveQueryCoreHandler(options));
}

export function createLiveQueryCoreHandler(
  options: LiveQueryHttpHandlerOptions
): (request: SlipstreamRequestView) => Promise<SyncResponsePlan> {
  const defaultPageSize = options.defaultPageSize ?? 100_000;
  const livePollTimeoutMs = options.livePollTimeoutMs ?? 20_000;
  const sseHeartbeatIntervalMs = options.sseHeartbeatIntervalMs ?? 15_000;
  const sseTimeoutMs = options.sseTimeoutMs ?? 60_000;
  const cacheMaxAge = options.cacheMaxAge ?? 60;
  const cacheStaleAge = options.cacheStaleAge ?? 300;
  const allowQueryDeletion = options.allowQueryDeletion ?? true;
  const sendCacheHeaders = options.sendCacheHeaders ?? true;
  const cors = normalizeCors(options.cors);
  const { liveQueryManager } = options;

  return async function handleLiveQueryRequest(
    request: SlipstreamRequestView
  ): Promise<SyncResponsePlan> {
    const requestOrigin = request.getHeader("origin");
    const response = await handleLiveQueryRequestInner(request, requestOrigin);
    return applyCorsToPlan(response, requestOrigin, cors);
  };

  async function handleLiveQueryRequestInner(
    request: SlipstreamRequestView,
    requestOrigin: string | null
  ): Promise<SyncResponsePlan> {
    const url = request.url;

    if (request.method === "OPTIONS") {
      return {
        status: 204,
        body: { kind: "empty" },
        headers: baseCorsHeaders(requestOrigin, cors),
      };
    }

    if (options.onRequest) {
      const intercepted = await runOnRequestHook(
        options.onRequest,
        () => request.toWebRequest(),
        false
      );
      if (intercepted) {
        return intercepted;
      }
    }

    if (url.pathname !== "/v1/query") {
      return jsonResponse({ error: "Not found" }, 404, sendCacheHeaders);
    }

    if (liveQueryManager.isDraining) {
      return retryableUnavailablePlan("Server is shutting down, retry shortly", sendCacheHeaders);
    }

    if (options.isReady && !options.isReady()) {
      return retryableUnavailablePlan("Sync service is starting replication, retry shortly", sendCacheHeaders);
    }

    const secretSource = secretAuthSource(
      url,
      request.getHeader("authorization"),
      options.secret
    );
    const hasValidSecret = secretSource !== null;
    const secretOnlyInHeader = secretSource === "header";

    // When no query auth hook can handle this method, enforce `options.secret` if set
    const canDelegateToAuth =
      Boolean(options.authorizeQuery) ||
      (request.method === "DELETE" && Boolean(options.authorizeDeleteQuery));
    if (!canDelegateToAuth && options.secret && !hasValidSecret) {
      return attachExtraHeaders(
        jsonResponse(
          { message: "Unauthorized: invalid or missing secret" },
          401,
          false
        ),
        undefined,
        true
      );
    }

    if (request.method === "DELETE") {
      return handleDeleteLiveQuery(
        request.toWebRequest(),
        url,
        hasValidSecret,
        liveQueryManager,
        allowQueryDeletion,
        sendCacheHeaders,
        options.secret,
        options.authorizeQuery,
        options.authorizeDeleteQuery
      );
    }

    if (request.method !== "GET" && request.method !== "POST") {
      return jsonResponse(
        { message: `Method ${request.method} not allowed` },
        405,
        sendCacheHeaders
      );
    }

    let postBody: Record<string, unknown> | null = null;
    if (request.method === "POST") {
      const text = await request.readBodyText();
      if (Buffer.byteLength(text, "utf8") > MAX_REQUEST_BODY_BYTES) {
        return jsonResponse({ error: "Payload too large" }, 413, false);
      }
      try {
        if (text.trim().length > 0) {
          const parsed = JSON.parse(text);
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            return jsonResponse(
              { message: "POST body must be a JSON object" },
              400,
              sendCacheHeaders
            );
          }
          postBody = parsed as Record<string, unknown>;
        }
      } catch {
        return jsonResponse(
          { message: "Invalid JSON in POST body" },
          400,
          sendCacheHeaders
        );
      }
    }

    // Electric puts subset predicates in the URL (GET) or a separate body
    // (POST). A normal SQL log page is not a filtered snapshot response.
    const subsetBody = postBody && url.searchParams.has("offset") &&
      !("sql" in postBody || "query" in postBody || "name" in postBody) &&
      ("where" in postBody || "where_expr" in postBody || "order_by" in postBody ||
       "order_by_expr" in postBody || "limit" in postBody || typeof postBody.offset === "number");
    if (subsetBody || Array.from(url.searchParams.keys()).some(k => k.startsWith("subset__"))) {
      return jsonResponse({ message: "Subset snapshots require /v1/shape" }, 400, false);
    }

    let sql = (
      (typeof postBody?.sql === "string" ? postBody.sql : undefined) ??
      (typeof postBody?.query === "string" ? postBody.query : undefined) ??
      url.searchParams.get("sql") ??
      url.searchParams.get("query") ??
      ""
    ).trim();
    // Refuse an oversized statement before anything scans or parses it (#70).
    try {
      assertLiveSqlLength(sql);
    } catch (err) {
      return jsonResponse(
        { message: (err as Error).message },
        400,
        sendCacheHeaders
      );
    }

    // Scanning and parsing a long statement can take over 100 ms, before any limit on
    // its evaluation applies, so a burst of them takes turns from here on (#368).
    if (sql.length > LONG_STATEMENT_LENGTH) await liveQueryManager.nextEvaluationTurn();

    const queryName =
      (typeof postBody?.name === "string" ? postBody.name : undefined) ??
      url.searchParams.get("name") ??
      undefined;

    let params: unknown[];
    try {
      params = extractQueryParams(url, postBody);
    } catch (err) {
      return jsonResponse(
        { message: err instanceof Error ? err.message : "Invalid params" },
        400,
        sendCacheHeaders
      );
    }

    let forcePrivateCache = Boolean(options.secret);
    let extraAuthHeaders: Record<string, string> | undefined;
    let principalId: string | undefined = hasValidSecret
      ? SHARED_SECRET_PRINCIPAL_ID
      : undefined;

    if (options.authorizeQuery) {
      await ensurePgParserLoaded();
      forcePrivateCache = true;
      let authRes: SlipstreamLiveQueryAuthResult;
      try {
        authRes = await options.authorizeQuery({
          request: request.toWebRequest(),
          url,
          method: request.method,
          sql,
          queryName,
          params,
          hasValidSecret,
        });
      } catch (err) {
        console.error(
          JSON.stringify({
            level: "error",
            msg: "auth query hook threw an exception",
            error: err instanceof Error ? err.message : String(err),
          })
        );
        return attachExtraHeaders(
          jsonResponse(
            { message: "Internal authentication error" },
            500,
            false
          ),
          undefined,
          true
        );
      }

      if (authRes instanceof Response) {
        return customResponse(applyCorsToResponse(authRes, null, undefined, true));
      }
      if (authRes === false) {
        return attachExtraHeaders(
          jsonResponse({ message: "Forbidden" }, 403, false),
          undefined,
          true
        );
      }
      if (
        authRes !== true &&
        authRes !== null &&
        authRes !== undefined
      ) {
        const invalidReason = invalidLiveQueryAuthTransformReason(authRes);
        if (invalidReason) {
          console.error(
            JSON.stringify({
              level: "error",
              msg: "auth query hook returned an unsupported value, request denied",
              returned: invalidReason,
            })
          );
          return attachExtraHeaders(
            jsonResponse(
              { message: "Auth hook returned an unsupported value" },
              500,
              false
            ),
            undefined,
            true
          );
        }
      }
      if (authRes && typeof authRes === "object") {
        try {
          const transformed = applyLiveQueryAuthTransform(sql, params, authRes);
          sql = transformed.sql;
          params = transformed.params;
        } catch (err) {
          if (
            err instanceof LiveSqlSyntaxError ||
            err instanceof LiveSqlValidationError
          ) {
            return attachExtraHeaders(
              jsonResponse(
                { message: err.message },
                err.statusCode,
                false
              ),
              undefined,
              true
            );
          }
          throw err;
        }
        if (typeof authRes.principalId === "string" && authRes.principalId.length > 0) {
          principalId = `principal:${authRes.principalId}`;
        } else if (authRes.tablePolicies !== undefined) {
          principalId = `scope:${createHash("sha256").update(jsonStringifyBigIntSafe(authRes.tablePolicies), "utf8").digest("hex").slice(0, 24)}`;
        } else if (authRes.andWhere !== undefined) {
          principalId = `scope:${createHash("sha256").update(jsonStringifyBigIntSafe(authRes.andWhere), "utf8").digest("hex").slice(0, 24)}`;
        }
        if (authRes.cache === "public" && !secretOnlyInHeader) {
          forcePrivateCache = false;
        }
        extraAuthHeaders = authRes.headers;
      }
      if (!principalId) {
        const rawCookieHeader = request.getHeader("cookie");
        const rawAuthHeader = request.getHeader("authorization");
        if (rawCookieHeader) {
          principalId = `cookie:${createHash("sha256").update(rawCookieHeader, "utf8").digest("hex").slice(0, 24)}`;
        } else if (rawAuthHeader) {
          principalId = `auth:${createHash("sha256").update(rawAuthHeader, "utf8").digest("hex").slice(0, 24)}`;
        } else {
          principalId = "anon";
        }
      }
    } else if (!principalId) {
      principalId = "anon";
    }
    // Callers of a shared `SLIPSTREAM_SECRET` (a trusted backend speaking for all of its users), and
    // every caller of a server without auth, are one identity that stands for the whole deployment.
    // A per-identity limit on it would silently become the deployment's limit (#90), so only the
    // total limit (`maxPersistedQueries`) applies to their queries.
    const quotaPrincipalId =
      principalId === SHARED_SECRET_PRINCIPAL_ID ||
      (!options.authorizeQuery && principalId === "anon")
        ? undefined
        : principalId;

    if (!sql) {
      return jsonResponse(
        { message: "Missing required `sql` (or `query`) parameter" },
        400,
        !forcePrivateCache && sendCacheHeaders
      );
    }

    const format =
      (typeof postBody?.format === "string" ? postBody.format : undefined) ??
      url.searchParams.get("format");
    const rawOffset =
      (typeof postBody?.offset === "string" ? postBody.offset : undefined) ??
      url.searchParams.get("offset");

    const effectiveSendCache = !forcePrivateCache && sendCacheHeaders;
    // A sort key encodes the ORDER BY values. A named or rewritten query may
    // sort by data the caller is never allowed to see, even with a new client.
    const sortKeys = !queryName && !options.authorizeQuery && url.searchParams.get("sort_keys") === "1";

    // Convenience direct snapshot mode (`?format=rows`) returning `{ handle, offset, columns, rows }`
    if (format === "rows") {
      try {
        const { instance } = await liveQueryManager.getOrCreateQuery({
          sortKeys,
          sql,
          params,
          principalId: quotaPrincipalId,
        });
        return attachExtraHeaders(
          snapshotPlan(
            { ...baseCorsHeaders(), "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
            { handle: instance.handle, offset: instance.getLatestOffset(), columns: instance.getColumns() },
            "rows",
            instance.getCurrentOrderedRows()
          ),
          extraAuthHeaders,
          forcePrivateCache
        );
      } catch (err) {
        return mapQueryErrorToResponse(err, effectiveSendCache, options.onStorageWriteError);
      }
    }

    if (!rawOffset) {
      return jsonResponse(
        { message: "Missing required `offset` parameter (use `offset=-1` for initial sync or `format=rows` for a direct snapshot)" },
        400,
        effectiveSendCache
      );
    }
    if (!isValidShapeOffset(rawOffset)) {
      return jsonResponse(
        { message: `Invalid offset: "${rawOffset}"` },
        400,
        effectiveSendCache
      );
    }

    const log = postBody?.log ?? url.searchParams.get("log") ?? "full";
    if (log !== "full" && log !== "changes_only") {
      return jsonResponse({ message: "log must be full or changes_only" }, 400, effectiveSendCache);
    }

    const isLive =
      url.searchParams.get("live") === "true" || postBody?.live === true;
    const isSse =
      url.searchParams.get("live_sse") === "true" ||
      url.searchParams.get("experimental_live_sse") === "true" ||
      postBody?.live_sse === true;

    if (isLive && rawOffset === "-1") {
      return jsonResponse(
        { message: "Cannot use `live=true` with `offset=-1`; fetch initial snapshot first" },
        400,
        effectiveSendCache
      );
    }

    const requestedHandle =
      (typeof postBody?.handle === "string" ? postBody.handle : undefined) ??
      url.searchParams.get("handle") ??
      undefined;

    if (isLive && !requestedHandle) {
      return jsonResponse(
        { message: "Missing required `handle` parameter when `live=true`" },
        400,
        effectiveSendCache
      );
    }

    let instance;
    let handleStale: boolean;
    try {
      const resolved = await liveQueryManager.getOrCreateQuery({
        sortKeys,
        sql,
        params,
        handle: requestedHandle,
        principalId: quotaPrincipalId,
      });
      instance = resolved.instance;
      handleStale = resolved.handleStale;
    } catch (err) {
      return mapQueryErrorToResponse(err, effectiveSendCache, options.onStorageWriteError);
    }

    if (handleStale || instance.isOffsetBelowPurgedWatermark(rawOffset)) {
      return attachExtraHeaders(
        mustRefetchPlan(instance.handle, effectiveSendCache),
        extraAuthHeaders,
        forcePrivateCache
      );
    }

    if (rawOffset === "-1" && log === "changes_only") {
      return attachExtraHeaders(initialChangesOnlyPlan({
        handle: instance.handle,
        offset: instance.getSnapshotEndOffset(),
        schemaJson: instance.getSchemaJson(),
        snapshot: instance.querySnapshotWire(),
        method: request.method,
        sendCacheHeaders: effectiveSendCache,
        ifNoneMatch: request.getHeader("if-none-match"),
      }), extraAuthHeaders, forcePrivateCache);
    }

    const prevCursor = url.searchParams.get("cursor");

    const syncSource: SyncStreamSource = {
      handle: instance.handle,
      get isInvalidated() {
        return instance.isInvalidated();
      },
      get nextHandleAfterInvalidation() {
        return null;
      },
      getLatestOffset: () => instance.getLatestOffset(),
      getSchemaJson: () => instance.getSchemaJson(),
      getGlobalLastSeenLsnString: () =>
        String(
          liveQueryManager.getGlobalLastSeenLsn() ||
            instance.getGlobalLastSeenLsn()
        ),
      readChunkRaw: (afterOffset, limit) => instance.readChunkRaw(afterOffset, limit),
      waitForChanges: (afterOffset, timeoutMs, signal) =>
        instance.waitForChanges(afterOffset, timeoutMs, signal),
      holdForBacklog: () => liveQueryManager.holdForBacklog(),
      isOffsetBelowPurgedWatermark: (offset) =>
        instance.isOffsetBelowPurgedWatermark(offset),
      recreateOnInvalidation: async () => {
        const fresh = await liveQueryManager.getOrCreateQuery({
          sortKeys,
          sql,
          params,
          principalId: quotaPrincipalId,
        });
        return fresh.instance.handle;
      },
      beginActiveStream: () => instance.beginActiveStream(),
      endActiveStream: () => instance.endActiveStream(),
      touch: () => instance.touch(),
    };

    const plan = await serveSyncStreamPlan({
      source: syncSource,
      method: request.method,
      signal: request.getSignal(),
      offset: rawOffset,
      live: isLive,
      liveSse: isSse,
      limit: defaultPageSize,
      cursor: prevCursor,
      ifNoneMatch: request.getHeader("if-none-match"),
      livePollTimeoutMs,
      sseHeartbeatIntervalMs,
      sseTimeoutMs,
      isDraining: () => liveQueryManager.isDraining,
      sendCacheHeaders: effectiveSendCache,
      cacheMaxAge,
      cacheStaleAge,
      includeEtagOnLongPoll: false,
      exposeEtagInCors: true,
      includeOffsetInSseUpToDate: false,
      sseContentType: "text/event-stream; charset=utf-8",
      sseAccelBufferingNo: true,
    });
    return attachExtraHeaders(
      plan ?? mustRefetchPlan(instance.handle, effectiveSendCache),
      extraAuthHeaders,
      forcePrivateCache
    );
  };
}

async function handleDeleteLiveQuery(
  request: Request,
  url: URL,
  hasValidSecret: boolean,
  manager: LiveQueryManager,
  allowQueryDeletion: boolean,
  sendCacheHeaders: boolean,
  secret?: string,
  authorizeQuery?: SlipstreamLiveQueryAuthFn,
  authorizeDeleteQuery?: LiveQueryHttpHandlerOptions["authorizeDeleteQuery"]
): Promise<SyncResponsePlan> {
  if (!allowQueryDeletion) {
    return jsonResponse(
      { message: "Query deletion is disabled" },
      405,
      sendCacheHeaders
    );
  }

  const handle = url.searchParams.get("handle") ?? undefined;

  if (authorizeDeleteQuery) {
    let res: unknown;
    try {
      res = await authorizeDeleteQuery({
        request,
        url,
        handle,
        hasValidSecret,
      });
    } catch (err) {
      console.error(
        JSON.stringify({
          level: "error",
          msg: "auth onDeleteQuery hook threw an exception",
          error: err instanceof Error ? err.message : String(err),
        })
      );
      return jsonResponse(
        { message: "Internal authentication error" },
        500,
        false
      );
    }
    if (res instanceof Response) return customResponse(res);
    if (res !== true) {
      return jsonResponse({ message: "Forbidden" }, 403, false);
    }
  } else if (authorizeQuery && !hasValidSecret) {
    // Match `slipstream.config.ts` safe default: client DELETE without secret or explicit delete hook is 403
    return jsonResponse({ message: "Forbidden" }, 403, false);
  } else if (secret && !hasValidSecret) {
    return jsonResponse({ message: "Unauthorized" }, 401, false);
  }

  if (!handle) {
    return jsonResponse(
      { message: "Missing required `handle` parameter for DELETE" },
      400,
      sendCacheHeaders
    );
  }

  await manager.deleteQuery(handle);
  return { status: 202, headers: baseCorsHeaders(), body: { kind: "empty" } };
}

function extractQueryParams(
  url: URL,
  postBody: Record<string, unknown> | null
): unknown[] {
  if (postBody?.params !== undefined) {
    if (
      Array.isArray(postBody.params) ||
      (typeof postBody.params === "object" && postBody.params !== null)
    ) {
      return normalizeLiveAuthParams(postBody.params as LiveAuthParamsInput);
    }
    throw new Error("`params` must be an array or positional parameter map");
  }

  // Support both `?params=[1,"foo"]` / `?params={"1":"foo"}` AND `?params[1]=foo` (matching `/v1/shape`!)
  const indexedRecord: Record<string, unknown> = Object.create(null);
  let hasIndexed = false;
  for (const [k, v] of url.searchParams.entries()) {
    const m = /^params\[([^\]]+)\]$/.exec(k);
    if (m) {
      const idxKey = m[1]!;
      if (FORBIDDEN_PARAM_KEYS.has(idxKey) || !/^[1-9]\d*$/.test(idxKey)) {
        throw new LiveSqlValidationError(
          `Query parameter keys must be positive sequential integers starting at 1 (got "${idxKey}")`
        );
      }
      indexedRecord[idxKey] = v;
      hasIndexed = true;
    }
  }
  if (hasIndexed) {
    return normalizeLiveAuthParams(indexedRecord);
  }

  const rawParams = url.searchParams.get("params");
  if (!rawParams) return [];
  const parsed = JSON.parse(rawParams);
  if (
    Array.isArray(parsed) ||
    (typeof parsed === "object" && parsed !== null)
  ) {
    return normalizeLiveAuthParams(parsed as LiveAuthParamsInput);
  }
  throw new Error("`params` query parameter must be a JSON array or object");
}

function mapQueryErrorToResponse(
  err: unknown,
  sendCacheHeaders: boolean,
  onStorageWriteError?: () => void
): SyncResponsePlan {
  if (err instanceof SnapshotWalBufferOverflowError) {
    const res = jsonResponse(
      { message: err.message },
      err.statusCode,
      sendCacheHeaders
    );
    res.headers["retry-after"] = "1";
    return res;
  }
  if (
    err instanceof LiveSqlSyntaxError ||
    err instanceof LiveSqlValidationError
  ) {
    return jsonResponse({ message: err.message }, err.statusCode, sendCacheHeaders);
  }
  if (err instanceof LiveQueryQuotaExceededError) {
    const res = jsonResponse({ message: err.message }, err.statusCode, false);
    res.headers["retry-after"] = "1";
    return res;
  }
  if (err instanceof DbConfigurationError && err.type === "table_lock_timeout") {
    // Another session holds one of the query's tables; nothing is wrong with the request.
    const res = jsonResponse({ message: err.message }, 503, sendCacheHeaders);
    res.headers["retry-after"] = String(Math.max(1, Math.ceil((err.retryAfterMs ?? 1000) / 1000)));
    return res;
  }
  if (err instanceof DbConfigurationError && err.type === "unsupported_table") {
    // A table the server will not publish (#110): the request asks for it, so it is the
    // request that cannot be served.
    return jsonResponse({ message: err.message }, 400, sendCacheHeaders);
  }
  // The server's store could not write (volume full, I/O error, #130): the server's
  // condition, not the request's. The SQLite text goes to the log, not the client.
  if (isStorageWriteError(err)) {
    onStorageWriteError?.();
    console.error(
      JSON.stringify({
        level: "warn",
        msg: "live query could not be stored",
        error: err instanceof Error ? err.message : String(err),
      })
    );
    const res = jsonResponse(
      { message: "Storage is temporarily unavailable, retry shortly" },
      503,
      false
    );
    res.headers["retry-after"] = "1";
    return res;
  }
  // Postgres unreachable, refusing TLS, restarting or out of connections. The driver's
  // text names the database host and TLS settings, so it goes to the log, not the client.
  if (isTransientDatabaseError(err)) {
    console.error(
      JSON.stringify({
        level: "warn",
        msg: "live query could not reach the database",
        error: err instanceof Error ? err.message : String(err),
      })
    );
    const res = jsonResponse(
      { message: "Database is temporarily unavailable, retry shortly" },
      503,
      false
    );
    res.headers["retry-after"] = "1";
    return res;
  }
  // Backstop for the nesting limit in `parseLiveSelectSync`: a statement that still
  // overflows the stack in some walk is too complex, which is the request's fault.
  if (err instanceof RangeError && /call stack/i.test(err.message)) {
    return jsonResponse(
      { message: "Live SQL query is too deeply nested" },
      400,
      sendCacheHeaders
    );
  }
  // A table the server cannot follow as Postgres is configured (not in the operator's
  // publication, replica identity not FULL, dropped meanwhile): the operator has to change
  // something, and a 5xx would make clients retry forever (#121). A lock timeout is "not
  // now", not a configuration problem, so it is answered 503 above.
  if (err instanceof DbConfigurationError && err.type !== "table_lock_timeout") {
    return jsonResponse({ message: err.message }, 400, sendCacheHeaders);
  }
  // The role may not read a table or column the query touches, or row-level security
  // applies to it (#114): what was asked for is not available, which is no server fault.
  if (isInsufficientPrivilegeError(err)) {
    const message = rowSecurityRefusalMessage(err) ?? (err as Error).message;
    return jsonResponse({ message }, 400, sendCacheHeaders);
  }
  const message = err instanceof Error ? err.message : String(err);
  // A value Postgres cannot read (an empty uuid, a date that does not exist, a cast of a
  // row that holds something else), an invalid pattern, a statement past a limit: the
  // request's or the data's fault (#313). 400 is final for clients; a 500 made the packaged
  // client retry for good, each time at the cost of a round of Postgres queries.
  const sqlState = requestFaultSqlState(err);
  if (sqlState) {
    return jsonResponse({ message, code: sqlState }, 400, sendCacheHeaders);
  }
  if (/does not exist/i.test(message)) {
    return jsonResponse({ message }, 400, sendCacheHeaders);
  }
  return jsonResponse({ message }, 500, sendCacheHeaders);
}

function jsonResponse(
  payload: unknown,
  status: number,
  sendCacheHeaders = true
): SyncResponsePlan {
  return jsonPlan(payload, status, !sendCacheHeaders || status >= 400 ? false : undefined);
}

function customResponse(response: Response): SyncResponsePlan {
  return { status: response.status, headers: {}, body: { kind: "web-response", response } };
}

function attachExtraHeaders(
  plan: SyncResponsePlan,
  extra?: Record<string, string>,
  varyAuthorization = false
): SyncResponsePlan {
  if (!extra && !varyAuthorization) return plan;
  const { headers } = plan;
  if (extra) {
    const overrides = new Headers();
    for (const [key, value] of Object.entries(extra)) overrides.set(key, value);
    for (const [key, value] of overrides) headers[key] = value;
  }
  if (varyAuthorization) {
    headers.vary = mergeHeaderToken(headers.vary, "Authorization");
  }
  if (headers.etag) {
    const expose = "access-control-expose-headers";
    headers[expose] = mergeHeaderToken(headers[expose], "etag");
  }
  return plan;
}
