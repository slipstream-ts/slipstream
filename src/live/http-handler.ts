/**
 * Web-standard HTTP, Long-Polling (`live=true`), and Server-Sent Events (`live_sse=true`)
 * Handler for `/v1/query`, integrated directly with `electric-ts`'s built-in auth
 * architecture (`defineAuth` / `electric.auth.ts` `query` hook + `ELECTRIC_SECRET`).
 *
 * Wire-compatible with ElectricSQL's ShapeLog HTTP protocol (`offset=-1`, `0_0`,
 * `electric-handle`, `electric-offset`, `electric-schema`, `electric-up-to-date`,
 * `electric-cursor`, `409 must-refetch`), so both `@electric-sql/client` `ShapeStream`
 * and `LiveQueryStream` work directly against `/v1/query` with zero extra proxy server.
 */

import { createHash, timingSafeEqual } from "node:crypto";
import { scanSync, type Node, type RangeVar, type SelectStmt } from "libpg-query";
import type { ElectricAuthConfigObject } from "../http/auth.ts";
import {
  baseCorsHeaders,
  buildShapeResponseHeaders,
  computeNextLiveCursor,
  parseCorsOrigins,
  SHAPE_HANDLE_HEADER,
} from "../http/headers.ts";
import { compareOffsets, isValidShapeOffset } from "../offset.ts";
import type { ControlMessage } from "../types.ts";
import {
  LiveQueryManager,
  LiveQueryQuotaExceededError,
  SnapshotWalBufferOverflowError,
} from "./live-query-manager.ts";
import {
  ensurePgParserLoaded,
  extractStringList,
  LiveSqlSyntaxError,
  LiveSqlValidationError,
  parseLiveSelectSync,
} from "./pg-ast.ts";

export type LiveAuthParamsInput = Record<string, unknown> | readonly unknown[];

export interface ElectricLiveQueryAuthContext {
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
  /** `true` when `ELECTRIC_SECRET` is configured and matched `?secret=` or `Authorization: Bearer` */
  readonly hasValidSecret: boolean;
}

export interface ElectricLiveQueryDeleteAuthContext {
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

export interface ElectricLiveQueryAuthTransform {
  /** Replace or define the SQL `SELECT` query to execute (e.g. resolving `queryName` or overriding client SQL) */
  sql?: string;
  /** Positional `$1..$N` parameters (`[v1, v2]` or `{ "1": v1, "2": v2 }`) */
  params?: LiveAuthParamsInput;
  /**
   * Per-table RLS security-barrier policies (`"schema.table"` or `"table"` -> `{ columns, where }`).
   * Automatically synthesized when using declarative `defineAuth({ authenticate, tables })`.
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
   * Override `Cache-Control` visibility (defaults to `"private"` when `authorizeQuery` is active
   * to prevent cross-user CDN caching, or `"public"` when `"public"` is specified).
   */
  cache?: "private" | "public";
  /** Extra HTTP headers to attach to the `/v1/query` response */
  headers?: Record<string, string>;
}

export type ElectricLiveQueryAuthResult =
  | Response
  | ElectricLiveQueryAuthTransform
  | boolean
  | void
  | null
  | undefined;

export type ElectricLiveQueryAuthFn = (
  ctx: ElectricLiveQueryAuthContext
) => ElectricLiveQueryAuthResult | Promise<ElectricLiveQueryAuthResult>;

export interface LiveQueryHttpHandlerOptions {
  liveQueryManager: LiveQueryManager;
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
  /** True under critical disk pressure, rejecting creation of brand-new live queries with 503 Retry-After: 5. */
  isRejectingNewResources?: () => boolean;
  corsOrigin?: string | readonly string[];
  onRequest?: ElectricAuthConfigObject["onRequest"];
  /**
   * Built-in `electric.auth.ts` / `defineAuth` hook for authorizing, resolving,
   * or tenant-scoping `/v1/query` requests directly in-process (no `seal()` round-trip required).
   */
  authorizeQuery?: ElectricLiveQueryAuthFn;
  authorizeDeleteQuery?: (
    ctx: ElectricLiveQueryDeleteAuthContext
  ) =>
    | Response
    | boolean
    | void
    | null
    | undefined
    | Promise<Response | boolean | void | null | undefined>;
}

const MAX_REQUEST_BODY_BYTES = 1024 * 1024; // 1 MiB
const textEncoder = new TextEncoder();
let monotonicEtagNonce = 1;

const LIVE_QUERY_AUTH_TRANSFORM_KEYS: ReadonlySet<string> = new Set([
  "sql",
  "params",
  "tablePolicies",
  "andWhere",
  "principalId",
  "cache",
  "headers",
]);

function constantTimeSecretEqual(a: string | null, b: string): boolean {
  if (a === null) return false;
  const da = createHash("sha256").update(a, "utf8").digest();
  const db = createHash("sha256").update(b, "utf8").digest();
  return timingSafeEqual(da, db);
}

export function invalidLiveQueryAuthTransformReason(value: unknown): string | null {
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
    if (!LIVE_QUERY_AUTH_TRANSFORM_KEYS.has(key)) {
      return `an object with the unknown key "${key}"`;
    }
  }
  return null;
}

function applyLiveCorsHeaders(
  res: Response,
  requestOrigin: string | null,
  allowedOrigins: readonly string[] | undefined
): Response {
  if (!allowedOrigins) {
    return ensureCorsHeaders(res);
  }
  const cors = baseCorsHeaders(requestOrigin, allowedOrigins);
  const headers = new Headers();
  res.headers.forEach((value, key) => {
    if (key.toLowerCase() === "set-cookie") return;
    headers.set(key, value);
  });
  for (const cookie of res.headers.getSetCookie()) {
    headers.append("set-cookie", cookie);
  }
  headers.delete("access-control-allow-origin");
  headers.delete("access-control-allow-credentials");
  for (const [k, v] of Object.entries(cors)) {
    if (k === "vary") {
      appendHeaderToken(headers, "vary", v);
    } else {
      headers.set(k, v);
    }
  }
  return new Response(res.body, {
    status: res.status,
    statusText: res.statusText,
    headers,
  });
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

function appendHeaderToken(
  headers: Headers,
  headerName: string,
  token: string
): void {
  const existing = headers.get(headerName);
  if (!existing) {
    headers.set(headerName, token);
    return;
  }
  const hasToken = existing
    .split(",")
    .some((p) => p.trim().toLowerCase() === token.toLowerCase());
  if (!hasToken) {
    headers.set(headerName, `${existing}, ${token}`);
  }
}

export function normalizeLiveAuthParams(
  input: LiveAuthParamsInput | undefined
): unknown[] {
  if (!input) return [];
  if (Array.isArray(input)) return [...input];
  const rec = input as Record<string, unknown>;
  const keys = Object.keys(rec)
    .map((k) => Number(k))
    .filter((n) => Number.isInteger(n) && n >= 1);
  if (keys.length === 0) return [];
  const maxIdx = Math.max(...keys);
  const out = new Array<unknown>(maxIdx).fill(null);
  for (let i = 1; i <= maxIdx; i++) {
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
 * Applies an `ElectricLiveQueryAuthTransform` (`sql`, `params`, `tablePolicies`, `andWhere`) safely
 * after validating SQL fragments through PostgreSQL's C parser (`libpg-query`).
 */
export function applyLiveQueryAuthTransform(
  baseSql: string,
  baseParams: readonly unknown[],
  transform: ElectricLiveQueryAuthTransform,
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

      const tp =
        policiesRecord[tKey] ??
        (schema === defaultSchema ? policiesRecord[table] : undefined);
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

function ensureCorsHeaders(res: Response, varyAuth = false): Response {
  const headers = new Headers();
  if (!res.headers.has("access-control-allow-origin")) {
    for (const [k, v] of Object.entries(baseCorsHeaders())) {
      headers.set(k, v);
    }
  }
  res.headers.forEach((value, key) => {
    if (key.toLowerCase() === "set-cookie") return;
    headers.set(key, value);
  });
  for (const cookie of res.headers.getSetCookie()) {
    headers.append("set-cookie", cookie);
  }
  if (varyAuth) {
    appendHeaderToken(headers, "vary", "Authorization");
  }
  return new Response(res.body, {
    status: res.status,
    statusText: res.statusText,
    headers,
  });
}

export function createLiveQueryHttpHandler(
  options: LiveQueryHttpHandlerOptions
): (request: Request) => Promise<Response> {
  const defaultPageSize = options.defaultPageSize ?? 100_000;
  const livePollTimeoutMs = options.livePollTimeoutMs ?? 20_000;
  const sseHeartbeatIntervalMs = options.sseHeartbeatIntervalMs ?? 15_000;
  const sseTimeoutMs = options.sseTimeoutMs ?? 60_000;
  const cacheMaxAge = options.cacheMaxAge ?? 60;
  const cacheStaleAge = options.cacheStaleAge ?? 300;
  const allowQueryDeletion = options.allowQueryDeletion ?? true;
  const sendCacheHeaders = options.sendCacheHeaders ?? true;
  const allowedCorsOrigins = parseCorsOrigins(options.corsOrigin);
  const { liveQueryManager } = options;

  return async function handleLiveQueryRequest(
    request: Request
  ): Promise<Response> {
    const requestOrigin = request.headers.get("origin");
    const response = await handleLiveQueryRequestInner(request, requestOrigin);
    return applyLiveCorsHeaders(response, requestOrigin, allowedCorsOrigins);
  };

  async function handleLiveQueryRequestInner(
    request: Request,
    requestOrigin: string | null
  ): Promise<Response> {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, {
        status: 204,
        headers: baseCorsHeaders(requestOrigin, allowedCorsOrigins),
      });
    }

    if (options.onRequest) {
      let intercepted: unknown;
      try {
        intercepted = await options.onRequest(
          request.body !== null ? request.clone() : request
        );
      } catch (err) {
        console.error(
          JSON.stringify({
            level: "error",
            msg: "auth onRequest hook threw an exception",
            error: err instanceof Error ? err.message : String(err),
          })
        );
        return jsonResponse(
          { message: "Internal authentication error" },
          500,
          false
        );
      }
      if (intercepted instanceof Response) {
        return ensureCorsHeaders(intercepted);
      }
      if (intercepted !== undefined && intercepted !== null) {
        console.error(
          JSON.stringify({
            level: "error",
            msg: "auth onRequest hook returned a non-Response value, request denied",
          })
        );
        return jsonResponse(
          { message: "Auth hook returned an unsupported value" },
          500,
          false
        );
      }
    }

    if (url.pathname !== "/v1/query") {
      return jsonResponse({ error: "Not found" }, 404, sendCacheHeaders);
    }

    if (liveQueryManager.isDraining) {
      const res = jsonResponse(
        { message: "Server is shutting down, retry shortly" },
        503,
        sendCacheHeaders
      );
      res.headers.set("retry-after", "1");
      res.headers.set("cache-control", "no-store");
      return res;
    }

    if (options.isReady && !options.isReady()) {
      const res = jsonResponse(
        { message: "Sync service is starting replication, retry shortly" },
        503,
        sendCacheHeaders
      );
      res.headers.set("retry-after", "1");
      res.headers.set("cache-control", "no-store");
      return res;
    }

    const hasValidSecret = checkSecretMatch(request, url, options.secret);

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
        request,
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
    let postBodyText: string | undefined;
    if (request.method === "POST") {
      const text = await request.text();
      if (Buffer.byteLength(text, "utf8") > MAX_REQUEST_BODY_BYTES) {
        return jsonResponse({ error: "Payload too large" }, 413, false);
      }
      postBodyText = text;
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

    let sql = (
      (typeof postBody?.sql === "string" ? postBody.sql : undefined) ??
      (typeof postBody?.query === "string" ? postBody.query : undefined) ??
      url.searchParams.get("sql") ??
      url.searchParams.get("query") ??
      ""
    ).trim();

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
      ? "principal:__secret__"
      : undefined;

    if (options.authorizeQuery) {
      await ensurePgParserLoaded();
      forcePrivateCache = true;
      const hookRequest =
        postBodyText !== undefined
          ? new Request(request.url, {
              method: request.method,
              headers: request.headers,
              body: postBodyText,
              signal: request.signal,
            })
          : request;

      let authRes: ElectricLiveQueryAuthResult;
      try {
        authRes = await options.authorizeQuery({
          request: hookRequest,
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
        return ensureCorsHeaders(authRes, true);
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
          principalId = `scope:${createHash("sha256").update(JSON.stringify(authRes.tablePolicies), "utf8").digest("hex").slice(0, 24)}`;
        } else if (authRes.andWhere !== undefined) {
          principalId = `scope:${createHash("sha256").update(JSON.stringify(authRes.andWhere), "utf8").digest("hex").slice(0, 24)}`;
        }
        if (authRes.cache === "public") {
          forcePrivateCache = false;
        }
        extraAuthHeaders = authRes.headers;
      }
      if (!principalId) {
        const rawCookieHeader = request.headers.get("cookie");
        const rawAuthHeader = request.headers.get("authorization");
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

    // Convenience direct snapshot mode (`?format=rows`) returning `{ handle, offset, columns, rows }`
    if (format === "rows") {
      if (
        options.isRejectingNewResources?.() &&
        !liveQueryManager.hasActiveQuery(sql, params)
      ) {
        const res = jsonResponse(
          { message: "Server disk space is critically low, retry shortly" },
          503,
          effectiveSendCache
        );
        res.headers.set("retry-after", "5");
        res.headers.set("cache-control", "no-store");
        return res;
      }
      try {
        const { instance } = await liveQueryManager.getOrCreateQuery({
          sql,
          params,
          principalId,
        });
        return attachExtraHeaders(
          jsonResponse(
            {
              handle: instance.handle,
              offset: instance.getLatestOffset(),
              columns: instance.getColumns(),
              rows: instance.getCurrentOrderedRows(),
            },
            200,
            false
          ),
          extraAuthHeaders,
          forcePrivateCache
        );
      } catch (err) {
        return mapQueryErrorToResponse(err, effectiveSendCache);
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
    if (
      options.isRejectingNewResources?.() &&
      !liveQueryManager.hasActiveQuery(sql, params)
    ) {
      const res = jsonResponse(
        { message: "Server disk space is critically low, retry shortly" },
        503,
        effectiveSendCache
      );
      res.headers.set("retry-after", "5");
      res.headers.set("cache-control", "no-store");
      return res;
    }
    try {
      const resolved = await liveQueryManager.getOrCreateQuery({
        sql,
        params,
        handle: requestedHandle,
        principalId,
      });
      instance = resolved.instance;
      handleStale = resolved.handleStale;
    } catch (err) {
      return mapQueryErrorToResponse(err, effectiveSendCache);
    }

    if (handleStale) {
      return attachExtraHeaders(
        mustRefetchResponse(instance.handle, effectiveSendCache),
        extraAuthHeaders,
        forcePrivateCache
      );
    }

    // If log compaction with `purgeTombstones: true` advanced `minValidOffset` past the client's
    // requested `rawOffset`, instruct the client to re-sync from `offset=-1` via `409 must-refetch`.
    if (instance.isOffsetBelowPurgedWatermark(rawOffset)) {
      return attachExtraHeaders(
        mustRefetchResponse(instance.handle, effectiveSendCache),
        extraAuthHeaders,
        forcePrivateCache
      );
    }

    const prevCursor = url.searchParams.get("cursor");

    // `"now"` jumps immediately to the current tip with an `up-to-date` control message
    if (rawOffset === "now") {
      const latest = instance.getLatestOffset();
      const lsnStr = String(
        liveQueryManager.getGlobalLastSeenLsn() ||
          instance.getGlobalLastSeenLsn()
      );
      const upToDate: ControlMessage = {
        headers: {
          control: "up-to-date",
          global_last_seen_lsn: lsnStr,
        },
      };
      const headers = buildShapeResponseHeaders({
        handle: instance.handle,
        offset: latest,
        schemaJson: instance.getSchemaJson(),
        isLive: false,
        isUpToDate: true,
        isInitialOffset: false,
        hasData: false,
        method: request.method,
        sendCacheHeaders: effectiveSendCache,
        cacheMaxAge,
        cacheStaleAge,
      });
      if (request.method === "GET") {
        headers.set(
          "etag",
          `"${instance.handle}:now:${latest}:${monotonicEtagNonce++}"`
        );
        appendHeaderToken(headers, "access-control-expose-headers", "etag");
      }
      return attachExtraHeaders(
        new Response(`[${JSON.stringify(upToDate)}]`, { status: 200, headers }),
        extraAuthHeaders,
        forcePrivateCache
      );
    }

    if (isLive && isSse) {
      const sseRes = serveLiveQuerySse({
        request,
        instance,
        liveQueryManager,
        afterOffset: rawOffset,
        pageSize: defaultPageSize,
        heartbeatIntervalMs: sseHeartbeatIntervalMs,
        sseTimeoutMs,
        prevCursor,
        sendCacheHeaders: effectiveSendCache,
      });
      return attachExtraHeaders(sseRes, extraAuthHeaders, forcePrivateCache);
    }

    if (isLive) {
      let chunk = instance.readChunkRaw(rawOffset, defaultPageSize);
      if (chunk.rawJsonItems.length === 0) {
        const waitRes = await instance.waitForChanges(
          rawOffset,
          liveQueryManager.isDraining ? 0 : livePollTimeoutMs,
          request.signal
        );
        if (waitRes === "invalidated" || instance.isInvalidated()) {
          if (
            options.isRejectingNewResources?.() &&
            !liveQueryManager.hasActiveQuery(sql, params)
          ) {
            const res = jsonResponse(
              { message: "Server disk space is critically low, retry shortly" },
              503,
              effectiveSendCache
            );
            res.headers.set("retry-after", "5");
            res.headers.set("cache-control", "no-store");
            return attachExtraHeaders(res, extraAuthHeaders, forcePrivateCache);
          }
          let fresh;
          try {
            fresh = await liveQueryManager.getOrCreateQuery({
              sql,
              params,
              principalId,
            });
          } catch (err) {
            return mapQueryErrorToResponse(err, effectiveSendCache);
          }
          return attachExtraHeaders(
            mustRefetchResponse(fresh.instance.handle, effectiveSendCache),
            extraAuthHeaders,
            forcePrivateCache
          );
        }
        if (instance.isOffsetBelowPurgedWatermark(rawOffset)) {
          return attachExtraHeaders(
            mustRefetchResponse(instance.handle, effectiveSendCache),
            extraAuthHeaders,
            forcePrivateCache
          );
        }
        chunk = instance.readChunkRaw(rawOffset, defaultPageSize);
      }

      const isUpToDate = !chunk.hasMore;
      const items = [...chunk.rawJsonItems];
      if (isUpToDate) {
        const lsnStr = String(
          liveQueryManager.getGlobalLastSeenLsn() ||
            instance.getGlobalLastSeenLsn()
        );
        items.push(
          JSON.stringify({
            headers: {
              control: "up-to-date",
              global_last_seen_lsn: lsnStr,
            },
          } satisfies ControlMessage)
        );
      }

      const headers = buildShapeResponseHeaders({
        handle: instance.handle,
        offset: chunk.nextOffset,
        isLive: true,
        isUpToDate,
        isInitialOffset: false,
        hasData: chunk.rawJsonItems.length > 0,
        method: request.method,
        sendCacheHeaders: effectiveSendCache,
        cacheMaxAge,
        cacheStaleAge,
        cursor: computeNextLiveCursor(prevCursor),
      });
      return attachExtraHeaders(
        new Response(`[${items.join(",")}]`, { status: 200, headers }),
        extraAuthHeaders,
        forcePrivateCache
      );
    }

    // Non-live initial / catch-up chunk read (`offset=-1` or concrete offset)
    const isInitialOffset = rawOffset === "-1";
    const chunk = instance.readChunkRaw(rawOffset, defaultPageSize);

    // Protocol invariant (AGENTS.md): `offset=-1` responses must NEVER include `electric-up-to-date`!
    const isUpToDate = !isInitialOffset && !chunk.hasMore;

    const headers = buildShapeResponseHeaders({
      handle: instance.handle,
      offset: chunk.nextOffset,
      schemaJson: instance.getSchemaJson(),
      isLive: false,
      isUpToDate,
      isInitialOffset,
      hasData: chunk.rawJsonItems.length > 0,
      method: request.method,
      sendCacheHeaders: effectiveSendCache,
      cacheMaxAge,
      cacheStaleAge,
    });

    if (request.method === "GET") {
      const etag = `"${instance.handle}:${rawOffset}:${chunk.nextOffset}"`;
      headers.set("etag", etag);
      appendHeaderToken(headers, "access-control-expose-headers", "etag");
      if (matchIfNoneMatch(request.headers.get("if-none-match"), etag)) {
        return attachExtraHeaders(
          new Response(null, { status: 304, headers }),
          extraAuthHeaders,
          forcePrivateCache
        );
      }
    }

    const items = [...chunk.rawJsonItems];
    if (isUpToDate) {
      const lsnStr = String(
        liveQueryManager.getGlobalLastSeenLsn() ||
          instance.getGlobalLastSeenLsn()
      );
      items.push(
        JSON.stringify({
          headers: {
            control: "up-to-date",
            global_last_seen_lsn: lsnStr,
          },
        } satisfies ControlMessage)
      );
    }

    return attachExtraHeaders(
      new Response(`[${items.join(",")}]`, { status: 200, headers }),
      extraAuthHeaders,
      forcePrivateCache
    );
  };
}

function serveLiveQuerySse(opts: {
  request: Request;
  instance: import("./live-query-instance.ts").LiveQueryInstance;
  liveQueryManager: LiveQueryManager;
  afterOffset: string;
  pageSize: number;
  heartbeatIntervalMs: number;
  sseTimeoutMs: number;
  prevCursor: string | null;
  sendCacheHeaders: boolean;
}): Response {
  const {
    request,
    instance,
    liveQueryManager,
    pageSize,
    heartbeatIntervalMs,
    sseTimeoutMs,
    prevCursor,
    sendCacheHeaders,
  } = opts;

  let cursorOffset = opts.afterOffset;
  let closed = false;
  let streamHeld = false;
  const acquireStreamHold = () => {
    if (!streamHeld) {
      streamHeld = true;
      instance.beginActiveStream();
    }
  };
  const releaseStreamHold = () => {
    if (streamHeld) {
      streamHeld = false;
      instance.endActiveStream();
    }
  };
  let pullResolve: (() => void) | null = null;
  const wakePull = () => {
    const r = pullResolve;
    pullResolve = null;
    r?.();
  };
  const abortController = new AbortController();
  const onReqAbort = () => {
    closed = true;
    abortController.abort();
    wakePull();
  };

  const stream = new ReadableStream<Uint8Array>(
    {
      start(controller) {
        acquireStreamHold();
        if (request.signal.aborted) {
          onReqAbort();
        } else {
          request.signal.addEventListener("abort", onReqAbort, { once: true });
        }

        const deadline = Date.now() + sseTimeoutMs;
        let sentUpToDate = false;
        let sentMustRefetch = false;

        const emitMustRefetch = () => {
          if (closed || sentMustRefetch) return;
          sentMustRefetch = true;
          const refetchMsg = JSON.stringify({
            headers: { control: "must-refetch" },
          });
          controller.enqueue(textEncoder.encode(`data: ${refetchMsg}\n\n`));
          closed = true;
        };

        const waitForConsumerDemand = async () => {
          while (
            !closed &&
            !request.signal.aborted &&
            controller.desiredSize !== null &&
            controller.desiredSize <= 0
          ) {
            await new Promise<void>((resolve) => {
              pullResolve = resolve;
            });
          }
        };

        const emitItems = async (rawItems: string[], emitUpToDate: boolean) => {
          const BATCH = 256;
          for (let i = 0; i < rawItems.length && !closed; i += BATCH) {
            const slice = rawItems.slice(i, i + BATCH);
            controller.enqueue(
              textEncoder.encode(`data: ${slice.join("\n\ndata: ")}\n\n`)
            );
            if ((controller.desiredSize ?? 1) <= 0) {
              await waitForConsumerDemand();
            }
          }
          if (emitUpToDate && !closed) {
            sentUpToDate = true;
            const lsnStr = String(
              liveQueryManager.getGlobalLastSeenLsn() ||
                instance.getGlobalLastSeenLsn()
            );
            const upMsg = JSON.stringify({
              headers: {
                control: "up-to-date",
                global_last_seen_lsn: lsnStr,
              },
            });
            controller.enqueue(textEncoder.encode(`data: ${upMsg}\n\n`));
          }
        };

        const drainPending = async (): Promise<boolean> => {
          const readStep = Math.max(1, Math.min(pageSize, 1024));
          if (
            instance.isInvalidated() ||
            instance.isOffsetBelowPurgedWatermark(cursorOffset)
          ) {
            emitMustRefetch();
            return false;
          }
          instance.touch();
          let batch = instance.readChunkRaw(cursorOffset, readStep);
          while (batch.rawJsonItems.length > 0 && !closed) {
            cursorOffset = batch.nextOffset;
            await emitItems(batch.rawJsonItems, !batch.hasMore);
            if (!batch.hasMore || closed) break;
            if ((controller.desiredSize ?? 1) <= 0) {
              await waitForConsumerDemand();
            } else {
              await new Promise<void>((r) => setImmediate(r));
            }
            if (closed) break;
            if (
              instance.isInvalidated() ||
              instance.isOffsetBelowPurgedWatermark(cursorOffset)
            ) {
              emitMustRefetch();
              return false;
            }
            instance.touch();
            batch = instance.readChunkRaw(cursorOffset, readStep);
          }
          return true;
        };

        void (async () => {
          try {
            // Drain any already-queued entries; if already caught up, emit `up-to-date` (NEVER eager `: keep-alive`!)
            const initialOk = await drainPending();
            if (!initialOk) return;

            while (!closed && !request.signal.aborted) {
              const remainingMs = deadline - Date.now();
              if (remainingMs <= 0 || liveQueryManager.isDraining) {
                sentUpToDate = false;
                const finalOk = await drainPending();
                if (finalOk && !closed && !sentUpToDate) {
                  await emitItems([], true);
                }
                break;
              }

              const waitDuration = Math.min(heartbeatIntervalMs, remainingMs);
              const waitRes = await instance.waitForChanges(
                cursorOffset,
                waitDuration,
                abortController.signal
              );
              if (closed || request.signal.aborted) break;

              if (
                waitRes === "invalidated" ||
                instance.isInvalidated() ||
                instance.isOffsetBelowPurgedWatermark(cursorOffset)
              ) {
                emitMustRefetch();
                break;
              }

              if (waitRes === "timeout") {
                if (liveQueryManager.isDraining || Date.now() >= deadline) {
                  continue;
                }
                // Protocol invariant (AGENTS.md): send `: keep-alive` ONLY on idle heartbeat intervals!
                controller.enqueue(textEncoder.encode(`: keep-alive\n\n`));
                if ((controller.desiredSize ?? 1) <= 0) {
                  await waitForConsumerDemand();
                }
                continue;
              }

              if (waitRes === "changes") {
                const ok = await drainPending();
                if (!ok) break;
              }
            }
          } catch {
            // Client disconnected
          } finally {
            closed = true;
            releaseStreamHold();
            wakePull();
            request.signal.removeEventListener("abort", onReqAbort);
            try {
              controller.close();
            } catch {
              // Already closed
            }
          }
        })();
      },
      pull() {
        wakePull();
      },
      cancel() {
        closed = true;
        releaseStreamHold();
        abortController.abort();
        wakePull();
        request.signal.removeEventListener("abort", onReqAbort);
      },
    },
    { highWaterMark: 4 }
  );

  const headers = buildShapeResponseHeaders({
    handle: instance.handle,
    offset: cursorOffset,
    isLive: true,
    isSse: true,
    isUpToDate: true,
    isInitialOffset: false,
    sendCacheHeaders,
    sseTimeoutMs,
    cursor: computeNextLiveCursor(prevCursor),
    contentType: "text/event-stream; charset=utf-8",
  });
  headers.set("x-accel-buffering", "no");

  return new Response(stream, { status: 200, headers });
}

async function handleDeleteLiveQuery(
  request: Request,
  url: URL,
  hasValidSecret: boolean,
  manager: LiveQueryManager,
  allowQueryDeletion: boolean,
  sendCacheHeaders: boolean,
  secret?: string,
  authorizeQuery?: ElectricLiveQueryAuthFn,
  authorizeDeleteQuery?: LiveQueryHttpHandlerOptions["authorizeDeleteQuery"]
): Promise<Response> {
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
    if (res instanceof Response) return ensureCorsHeaders(res);
    if (res !== true) {
      return jsonResponse({ message: "Forbidden" }, 403, false);
    }
  } else if (authorizeQuery && !hasValidSecret) {
    // Match `electric.auth.ts` safe default: client DELETE without secret or explicit delete hook is 403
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
  return new Response(null, { status: 202, headers: baseCorsHeaders() });
}

function checkSecretMatch(
  request: Request,
  url: URL,
  secret?: string
): boolean {
  if (!secret) return false;
  const qSecret = url.searchParams.get("secret");
  const authHeader = request.headers.get("authorization");
  const bearer = authHeader?.startsWith("Bearer ")
    ? authHeader.slice(7).trim()
    : null;
  return (
    constantTimeSecretEqual(qSecret, secret) ||
    constantTimeSecretEqual(bearer, secret)
  );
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
  const indexedRecord: Record<string, unknown> = {};
  let hasIndexed = false;
  for (const [k, v] of url.searchParams.entries()) {
    const m = /^params\[(\d+)\]$/.exec(k);
    if (m) {
      indexedRecord[m[1]!] = v;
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

function mustRefetchResponse(
  newHandle: string,
  sendCacheHeaders: boolean
): Response {
  const headers = new Headers(baseCorsHeaders());
  headers.set("content-type", "application/json; charset=utf-8");
  headers.set(SHAPE_HANDLE_HEADER, newHandle);
  headers.set(
    "cache-control",
    sendCacheHeaders ? "no-store" : "max-age=0, private, must-revalidate"
  );
  const body = JSON.stringify([{ headers: { control: "must-refetch" } }]);
  return new Response(body, { status: 409, headers });
}

function mapQueryErrorToResponse(
  err: unknown,
  sendCacheHeaders: boolean
): Response {
  if (err instanceof SnapshotWalBufferOverflowError) {
    const res = jsonResponse(
      { message: err.message },
      err.statusCode,
      sendCacheHeaders
    );
    res.headers.set("retry-after", "1");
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
    res.headers.set("retry-after", "1");
    return res;
  }
  const message = err instanceof Error ? err.message : String(err);
  if (/does not exist/i.test(message)) {
    return jsonResponse({ message }, 400, sendCacheHeaders);
  }
  return jsonResponse({ message }, 500, sendCacheHeaders);
}

function jsonResponse(
  payload: unknown,
  status: number,
  sendCacheHeaders = true
): Response {
  const headers = new Headers(baseCorsHeaders());
  headers.set("content-type", "application/json; charset=utf-8");
  if (!sendCacheHeaders || status >= 400) {
    headers.set("cache-control", "no-store");
  }
  return new Response(JSON.stringify(payload), { status, headers });
}

function attachExtraHeaders(
  response: Response,
  extra?: Record<string, string>,
  varyAuthorization = false
): Response {
  if (!extra && !varyAuthorization) return response;
  const headers = new Headers(response.headers);
  if (extra) {
    for (const [k, v] of Object.entries(extra)) {
      headers.set(k, v);
    }
  }
  if (varyAuthorization) {
    appendHeaderToken(headers, "vary", "Authorization");
  }
  if (headers.has("etag")) {
    appendHeaderToken(headers, "access-control-expose-headers", "etag");
  }
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}
