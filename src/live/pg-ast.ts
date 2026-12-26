/**
 * PostgreSQL Official C Parser (`libpg-query` WASM) Wrapper, Read-Only Deterministic
 * Query Validator, Protobuf3 AST Helpers, and Base-Table Dependency Extractor.
 */

import {
  loadModule,
  parseSync,
  scanSync,
  type A_Const,
  type CommonTableExpr,
  type FuncCall,
  type Node,
  type ParseResult,
  type RangeVar,
  type ResTarget,
  type SelectStmt,
} from "libpg-query";
import type { QualifiedTable } from "../types.ts";
import {
  AGGREGATE_FUNCTION_NAMES,
  SCALAR_FUNCTION_NAMES,
  SET_RETURNING_FUNCTION_NAMES,
  WINDOW_ONLY_FUNCTION_NAMES,
} from "./function-names.ts";

export class LiveSqlSyntaxError extends Error {
  public readonly statusCode = 400;
  public readonly cursorPosition?: number;

  constructor(message: string, cursorPosition?: number) {
    super(message);
    this.name = "LiveSqlSyntaxError";
    this.cursorPosition = cursorPosition;
  }
}

export class LiveSqlValidationError extends Error {
  public readonly statusCode = 400;

  constructor(message: string) {
    super(message);
    this.name = "LiveSqlValidationError";
  }
}

let wasmLoaded = false;
let wasmLoadPromise: Promise<void> | null = null;

/**
 * Longest live SQL statement accepted, in UTF-8 bytes. Parsing and planning cost grows
 * with the statement and runs on the event loop: a 100,000-item `IN` list (600 kB)
 * held it for seconds (#70). Env: `SLIPSTREAM_LIVE_MAX_SQL_BYTES` (default 256 KiB).
 */
export const MAX_LIVE_SQL_BYTES = (() => {
  const raw = Number(process.env.SLIPSTREAM_LIVE_MAX_SQL_BYTES?.trim() || NaN);
  return Number.isSafeInteger(raw) && raw > 0 ? raw : 256 * 1024;
})();
/** Most parse-tree nodes in one statement. */
const MAX_LIVE_SQL_NODES = 100_000;
/** Most entries in one SELECT list, PostgreSQL's own limit (`MaxTupleAttributeNumber`). */
const MAX_LIVE_SQL_TARGETS = 1_664;

/** Throws a 400 when `sql` is longer than {@link MAX_LIVE_SQL_BYTES}. */
export function assertLiveSqlLength(sql: string): void {
  // Each UTF-16 unit is at most 3 UTF-8 bytes, so most statements need no count.
  if (sql.length * 3 <= MAX_LIVE_SQL_BYTES) return;
  const bytes = Buffer.byteLength(sql, "utf8");
  if (bytes > MAX_LIVE_SQL_BYTES) {
    throw new LiveSqlValidationError(
      `SQL statement is ${bytes} bytes; the limit is ${MAX_LIVE_SQL_BYTES} (SLIPSTREAM_LIVE_MAX_SQL_BYTES)`
    );
  }
}

/**
 * Initializes the `libpg-query` WebAssembly module once per process.
 */
export async function ensurePgParserLoaded(): Promise<void> {
  if (wasmLoaded) return;
  if (!wasmLoadPromise) {
    wasmLoadPromise = loadModule().then(() => {
      wasmLoaded = true;
    });
  }
  await wasmLoadPromise;
}

export function isPgParserLoaded(): boolean {
  return wasmLoaded;
}

/**
 * Normalizes a SQL string into a comment- & whitespace-invariant canonical token representation
 * using PostgreSQL's C lexer (`scanSync`) when loaded, so inert comment/whitespace variants
 * (e.g. `SELECT 1 /* nonce *\/`) coalesce onto the exact same deduplicated `queryKey`.
 */
export function normalizeSqlForQueryKey(sql: string): string {
  const trimmed = sql.trim();
  if (!wasmLoaded || !trimmed) return trimmed;
  // Every request to a live query (each long-poll, each reconnect) computes its key,
  // and lexing through WebAssembly costs about a millisecond. The result depends only
  // on the text, so remember it for the queries clients keep asking for.
  const cached = normalizedSqlCache.get(trimmed);
  if (cached !== undefined) return cached;
  const normalized = scanNormalizedSql(trimmed);
  if (trimmed.length <= NORMALIZED_SQL_CACHE_MAX_SQL_LENGTH) {
    if (normalizedSqlCache.size >= NORMALIZED_SQL_CACHE_MAX_ENTRIES) {
      // Oldest first: a Map iterates in insertion order.
      const oldest = normalizedSqlCache.keys().next().value;
      if (oldest !== undefined) normalizedSqlCache.delete(oldest);
    }
    normalizedSqlCache.set(trimmed, normalized);
  }
  return normalized;
}

/**
 * Bounds for `normalizeSqlForQueryKey`'s cache. Clients choose the text, so the cache
 * must stay small however many distinct queries arrive: 256 texts of up to 4 KiB, with
 * their token lists, is a few MB at most. Longer texts are lexed every time.
 */
const NORMALIZED_SQL_CACHE_MAX_ENTRIES = 256;
const NORMALIZED_SQL_CACHE_MAX_SQL_LENGTH = 4 * 1024;
const normalizedSqlCache = new Map<string, string>();

function scanNormalizedSql(trimmed: string): string {
  try {
    const scanned = scanSync(trimmed);
    const tokens = scanned.tokens;
    if (!tokens || tokens.length === 0) return trimmed;
    const buf = Buffer.from(trimmed, "utf8");
    const parts: string[] = [];
    for (let i = 0; i < tokens.length; i++) {
      const tok = tokens[i]!;
      if (tok.tokenName === "C_COMMENT" || tok.tokenName === "SQL_COMMENT") {
        continue;
      }
      parts.push(
        `${tok.tokenName ?? ""}:${buf.subarray(tok.start, tok.end).toString("utf8")}`
      );
    }
    return parts.join("\0");
  } catch {
    return trimmed;
  }
}

/**
 * Non-deterministic / volatile functions rejected in Live SQL subscriptions
 * (matching Neon Realtime & `pg_ivm` deterministic query rules: live queries
 * react to WAL table mutations, not wall-clock ticks or random generators).
 */
const VOLATILE_FUNCTIONS = new Set([
  "random",
  "setseed",
  "gen_random_uuid",
  "uuid_generate_v4",
  "clock_timestamp",
  "timeofday",
  "statement_timestamp",
  "transaction_timestamp",
  "now",
  "txid_current",
  "pg_current_xact_id",
  "pg_sleep",
  "nextval",
  "setval",
  "currval",
  "lastval",
]);

const SYSTEM_COLUMNS = new Set([
  "xmin",
  "xmax",
  "cmin",
  "cmax",
  "ctid",
  "tableoid",
]);

export interface ParsedLiveSelect {
  readonly sql: string;
  readonly stmt: SelectStmt;
  readonly baseTables: QualifiedTable[];
  readonly physicalRangeVars: readonly RangeVar[];
}

/**
 * Parses and validates a read-only deterministic PostgreSQL `SELECT` statement.
 * `ensurePgParserLoaded()` must have resolved prior to calling `parseLiveSelectSync`.
 */
export function parseLiveSelectSync(
  sql: string,
  defaultSchema = "public"
): ParsedLiveSelect {
  if (!wasmLoaded) {
    throw new Error(
      "libpg-query WASM module is not initialized; await ensurePgParserLoaded() first"
    );
  }
  const trimmed = sql.trim();
  if (!trimmed) {
    throw new LiveSqlSyntaxError("SQL query must not be empty");
  }
  assertLiveSqlLength(trimmed);

  let parsed: ParseResult;
  try {
    parsed = parseSync(trimmed);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    const pos =
      err &&
      typeof err === "object" &&
      "sqlDetails" in err &&
      typeof (err as { sqlDetails?: { cursorPosition?: number } }).sqlDetails
        ?.cursorPosition === "number"
        ? (err as { sqlDetails: { cursorPosition: number } }).sqlDetails
            .cursorPosition
        : undefined;
    throw new LiveSqlSyntaxError(msg, pos);
  }

  assertLiveSqlLimits(parsed);

  const stmts = parsed.stmts ?? [];
  if (stmts.length === 0) {
    throw new LiveSqlSyntaxError("SQL query contained no statements");
  }
  if (stmts.length > 1) {
    throw new LiveSqlValidationError(
      "Live SQL queries must contain exactly one SELECT statement"
    );
  }

  const rootNode = stmts[0]?.stmt;
  if (!rootNode || !("SelectStmt" in rootNode) || !rootNode.SelectStmt) {
    throw new LiveSqlValidationError(
      "Live SQL queries must be read-only SELECT statements"
    );
  }

  const selectStmt = rootNode.SelectStmt;
  const tableMap = new Map<string, QualifiedTable>();
  const physicalRangeVars: RangeVar[] = [];
  validateAndCollectSelect(
    selectStmt,
    new Set<string>(),
    defaultSchema,
    tableMap,
    physicalRangeVars
  );

  return {
    sql: trimmed,
    stmt: selectStmt,
    baseTables: [...tableMap.values()],
    physicalRangeVars,
  };
}

/**
 * Maximum nesting depth of a live SQL statement, counted in levels of the parse tree as
 * `libpg-query` returns it, with every reference to a CTE counted as containing the CTE's
 * query (the compiler compiles the CTE where it is referenced).
 *
 * The validator, compiler, evaluator and policy checks all recurse once or more per level,
 * and overflow the stack somewhere above 1,500 levels (a chain of about 1,500 `UNION ALL`
 * branches, an 800-term `+` expression, or about 800 CTEs that each read the previous one).
 * 512 keeps a wide margin below that, matches the WHERE parser's height limit, and is far
 * deeper than hand-written or generated SQL goes: about 500 `UNION ALL` branches, 250 terms
 * of one operator, 100 nested subqueries or 100 chained CTEs.
 */
export const MAX_LIVE_SQL_NESTING_DEPTH = 512;

/**
 * Check size and SELECT width while resolving CTEs, then bound nesting depth.
 * Iterative, so it cannot overflow the stack itself, and
 * linear in the size of the tree: each reference links to the one CTE it resolves to,
 * and each subtree's height is computed once.
 */
function assertLiveSqlLimits(root: ParseResult): void {
  const limit = MAX_LIVE_SQL_NESTING_DEPTH;
  const tooDeep = (): LiveSqlValidationError =>
    new LiveSqlValidationError(
      `Live SQL query nesting exceeds the maximum depth of ${limit}`
    );

  // Resolve each unqualified table reference to the CTE it names, by lexical scope: a
  // WITH clause's CTEs are visible in the statement that owns it (its CTE bodies
  // included), and an inner WITH shadows an outer one. Iterative, with a stack of
  // definitions per name, so each node is visited once and each lookup is O(1).
  const cteFor = new Map<object, object>();
  const visible = new Map<string, object[]>();
  type Step = { value: unknown } | { leave: string[] };
  let nodes = 0;
  const steps: Step[] = [{ value: root }];
  while (steps.length > 0) {
    const step = steps.pop()!;
    if ("leave" in step) {
      for (const name of step.leave) visible.get(name)!.pop();
      continue;
    }
    const value = step.value;
    if (!value || typeof value !== "object") continue;
    if (value !== root && ++nodes > MAX_LIVE_SQL_NODES) {
      throw new LiveSqlValidationError(
        `SQL statement is too large (more than ${MAX_LIVE_SQL_NODES} parse nodes)`
      );
    }
    if (Array.isArray(value)) {
      for (const item of value) steps.push({ value: item });
      continue;
    }
    const rec = value as Record<string, unknown>;
    if (Array.isArray(rec.targetList) && rec.targetList.length > MAX_LIVE_SQL_TARGETS) {
      throw new LiveSqlValidationError(
        `target lists can have at most ${MAX_LIVE_SQL_TARGETS} entries`
      );
    }
    const ctes = (rec.withClause as { ctes?: unknown } | undefined)?.ctes;
    if (Array.isArray(ctes)) {
      const names: string[] = [];
      for (const item of ctes) {
        const cte = (item as { CommonTableExpr?: Record<string, unknown> } | null)
          ?.CommonTableExpr;
        if (
          cte &&
          typeof cte.ctename === "string" &&
          cte.ctequery &&
          typeof cte.ctequery === "object"
        ) {
          const defs = visible.get(cte.ctename);
          if (defs) defs.push(cte.ctequery);
          else visible.set(cte.ctename, [cte.ctequery]);
          names.push(cte.ctename);
        }
      }
      // Runs after everything below this node, since the stack is last in, first out.
      steps.push({ leave: names });
    }
    if (typeof rec.relname === "string" && rec.schemaname === undefined) {
      const defs = visible.get(rec.relname);
      if (defs && defs.length > 0) cteFor.set(rec, defs[defs.length - 1]!);
    }
    for (const key in rec) steps.push({ value: rec[key] });
  }

  const childrenOf = (node: object): object[] => {
    const out: object[] = [];
    const values = Array.isArray(node) ? node : Object.values(node);
    for (const v of values) if (v && typeof v === "object") out.push(v);
    const cte = cteFor.get(node);
    if (cte) out.push(cte);
    return out;
  };

  // Post-order walk with an explicit stack. `height` holds finished subtrees; a CTE query
  // met again through another reference reuses it. A node already on the path (a
  // recursive CTE reading itself) adds nothing.
  const height = new Map<object, number>();
  const onPath = new Set<object>();
  interface Frame {
    node: object;
    children: object[];
    next: number;
    tallest: number;
  }
  const path: Frame[] = [
    { node: root, children: childrenOf(root), next: 0, tallest: 0 },
  ];
  onPath.add(root);
  while (path.length > 0) {
    const frame = path[path.length - 1]!;
    if (frame.next < frame.children.length) {
      const child = frame.children[frame.next++]!;
      const known = height.get(child);
      if (known !== undefined) {
        if (path.length + known > limit) throw tooDeep();
        if (known > frame.tallest) frame.tallest = known;
        continue;
      }
      if (onPath.has(child)) continue;
      if (path.length + 1 > limit) throw tooDeep();
      onPath.add(child);
      path.push({ node: child, children: childrenOf(child), next: 0, tallest: 0 });
      continue;
    }
    const h = frame.tallest + 1;
    height.set(frame.node, h);
    onPath.delete(frame.node);
    path.pop();
    const parent = path[path.length - 1];
    if (parent && h > parent.tallest) parent.tallest = h;
  }
}

export async function parseLiveSelect(
  sql: string,
  defaultSchema = "public"
): Promise<ParsedLiveSelect> {
  await ensurePgParserLoaded();
  return parseLiveSelectSync(sql, defaultSchema);
}

function validateAndCollectSelect(
  stmt: SelectStmt,
  visibleCtes: ReadonlySet<string>,
  defaultSchema: string,
  tableMap: Map<string, QualifiedTable>,
  physicalRangeVars: RangeVar[]
): void {
  if (stmt.intoClause) {
    throw new LiveSqlValidationError("SELECT INTO is not allowed in live queries");
  }
  if (stmt.lockingClause && stmt.lockingClause.length > 0) {
    throw new LiveSqlValidationError(
      "FOR UPDATE / FOR SHARE locking clauses are not allowed in live queries"
    );
  }
  if (stmt.limitOption === "LIMIT_OPTION_WITH_TIES") {
    throw new LiveSqlValidationError(
      "FETCH FIRST ... WITH TIES is not supported in live queries; use LIMIT, or rank() in a subquery"
    );
  }

  refuseWholeRowExpressions(stmt);

  const nextCtes = new Set(visibleCtes);
  if (stmt.withClause?.ctes) {
    const isRecursive = Boolean(stmt.withClause.recursive);
    for (const cteNode of stmt.withClause.ctes) {
      if (!("CommonTableExpr" in cteNode) || !cteNode.CommonTableExpr) continue;
      const cte: CommonTableExpr = cteNode.CommonTableExpr;
      const cteName = cte.ctename ?? "";
      if (isRecursive && cteName) {
        nextCtes.add(cteName.toLowerCase());
      }
      if (
        !cte.ctequery ||
        !("SelectStmt" in cte.ctequery) ||
        !cte.ctequery.SelectStmt
      ) {
        throw new LiveSqlValidationError(
          `CTE "${cteName}" must be a read-only SELECT query (data-modifying CTEs are not allowed)`
        );
      }
      validateAndCollectSelect(
        cte.ctequery.SelectStmt,
        nextCtes,
        defaultSchema,
        tableMap,
        physicalRangeVars
      );
      if (cteName) {
        nextCtes.add(cteName.toLowerCase());
      }
    }
  }

  if (stmt.op && stmt.op !== "SETOP_NONE") {
    if (stmt.larg) {
      validateAndCollectSelect(stmt.larg, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
    if (stmt.rarg) {
      validateAndCollectSelect(stmt.rarg, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
    if (stmt.sortClause) {
      for (const s of stmt.sortClause) {
        walkExprNode(s, nextCtes, defaultSchema, tableMap, physicalRangeVars);
      }
    }
    if (stmt.limitCount) {
      walkExprNode(stmt.limitCount, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
    if (stmt.limitOffset) {
      walkExprNode(stmt.limitOffset, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
    return;
  }

  if (
    (!stmt.targetList || stmt.targetList.length === 0) &&
    (!stmt.valuesLists || stmt.valuesLists.length === 0)
  ) {
    throw new LiveSqlValidationError("SELECT target list cannot be empty");
  }

  if (stmt.fromClause) {
    for (const fromItem of stmt.fromClause) {
      collectFromItem(fromItem, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
  }

  if (stmt.valuesLists) {
    for (const row of stmt.valuesLists) {
      if (Array.isArray(row)) {
        for (const cell of row) walkExprNode(cell, nextCtes, defaultSchema, tableMap, physicalRangeVars);
      } else {
        walkExprNode(row as Node, nextCtes, defaultSchema, tableMap, physicalRangeVars);
      }
    }
  }

  if (stmt.targetList) {
    for (const t of stmt.targetList) {
      walkExprNode(t, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
  }
  if (stmt.distinctClause) {
    for (const d of stmt.distinctClause) {
      walkExprNode(d, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
  }
  if (stmt.whereClause) {
    walkExprNode(stmt.whereClause, nextCtes, defaultSchema, tableMap, physicalRangeVars);
  }
  if (stmt.groupClause) {
    for (const g of stmt.groupClause) {
      walkExprNode(g, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
  }
  if (stmt.havingClause) {
    walkExprNode(stmt.havingClause, nextCtes, defaultSchema, tableMap, physicalRangeVars);
  }
  if (stmt.windowClause) {
    for (const w of stmt.windowClause) {
      walkExprNode(w, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
  }
  if (stmt.sortClause) {
    for (const s of stmt.sortClause) {
      walkExprNode(s, nextCtes, defaultSchema, tableMap, physicalRangeVars);
    }
  }
  if (stmt.limitCount) {
    walkExprNode(stmt.limitCount, nextCtes, defaultSchema, tableMap, physicalRangeVars);
  }
  if (stmt.limitOffset) {
    walkExprNode(stmt.limitOffset, nextCtes, defaultSchema, tableMap, physicalRangeVars);
  }
}

/** Functions that, given `t.*` as their one argument, answer as PostgreSQL if the row exists. */
const WHOLE_ROW_JSON_FUNCTIONS: ReadonlySet<string> = new Set([
  "to_json",
  "to_jsonb",
  "json_agg",
  "jsonb_agg",
]);

/** As {@link WHOLE_ROW_JSON_FUNCTIONS}, for `t.*` as any of the arguments. */
const JSON_BUILD_FUNCTIONS: ReadonlySet<string> = new Set([
  "json_build_object",
  "jsonb_build_object",
  "json_build_array",
  "jsonb_build_array",
]);
/**
 * Refuses `t.*` as a value where the answer can differ from PostgreSQL's. The evaluator holds
 * the row of an outer join's missing side as an object of NULLs, and PostgreSQL as NULL, so
 * `to_jsonb(u.*)` and `count(u.*)` over such a table were wrong. Kept: `SELECT t.*`, and
 * `count`, {@link WHOLE_ROW_JSON_FUNCTIONS} and {@link JSON_BUILD_FUNCTIONS} of a table that no
 * outer join of the query can leave out. Other uses (`t.* IS NULL`, `t.* = u.*`) follow rules for composite values that
 * the evaluator does not have.
 *
 * Covers this SELECT only: each nested SELECT is validated on its own.
 */
function refuseWholeRowExpressions(stmt: SelectStmt): void {
  const alwaysPresent = new Set<string>();
  // `FROM t AS p(a, b)`: PostgreSQL's whole row keeps the table's own column names. (That of
  // a derived table, `(SELECT ...) AS q(a, b)`, does take the names in the alias.)
  const renamed = new Set<string>();
  const collect = (node: Node | undefined, optional: boolean): void => {
    if (!node) return;
    if ("JoinExpr" in node && node.JoinExpr) {
      const { jointype, larg, rarg } = node.JoinExpr;
      collect(larg, optional || jointype === "JOIN_RIGHT" || jointype === "JOIN_FULL");
      collect(rarg, optional || jointype === "JOIN_LEFT" || jointype === "JOIN_FULL");
      return;
    }
    if (optional) return;
    const source =
      "RangeVar" in node
        ? node.RangeVar
        : "RangeSubselect" in node
          ? node.RangeSubselect
          : undefined;
    const name = source?.alias?.aliasname ?? (source as RangeVar | undefined)?.relname;
    if (!name) return;
    alwaysPresent.add(name);
    if ("RangeVar" in node && source?.alias?.colnames?.length) renamed.add(name);
  };
  for (const item of stmt.fromClause ?? []) collect(item, false);

  const starQualifier = (node: unknown): string | null | undefined => {
    const fields = (node as { ColumnRef?: { fields?: Node[] } } | undefined)?.ColumnRef?.fields;
    const last = fields?.[fields.length - 1];
    if (!fields || !last || !("A_Star" in last)) return undefined;
    return extractPgString(fields[fields.length - 2]);
  };

  const visit = (node: unknown): void => {
    if (!node || typeof node !== "object") return;
    if (Array.isArray(node)) {
      for (const item of node) visit(item);
      return;
    }
    if ("SelectStmt" in node) return;
    if (starQualifier(node) !== undefined) {
      throw new LiveSqlValidationError(
        "a whole row (table.*) inside an expression is supported in live queries only as the argument of " +
          "count, to_json(b), json(b)_agg or json(b)_build_object/array, for a table that no outer join can leave out; " +
          "name the columns"
      );
    }
    const call = (node as { FuncCall?: FuncCall }).FuncCall;
    if (call && JSON_BUILD_FUNCTIONS.has(extractQualifiedNameLast(call.funcname).toLowerCase())) {
      for (const arg of call.args ?? []) {
        const name = starQualifier(arg);
        if (!name || !alwaysPresent.has(name) || renamed.has(name)) visit(arg);
      }
      return;
    }
    const table = call?.args?.length === 1 ? starQualifier(call.args[0]) : undefined;
    const fnName = table ? extractQualifiedNameLast(call!.funcname).toLowerCase() : "";
    if (
      call &&
      table &&
      !call.agg_distinct &&
      alwaysPresent.has(table) &&
      (fnName === "count" || (WHOLE_ROW_JSON_FUNCTIONS.has(fnName) && !renamed.has(table)))
    ) {
      visit(call.agg_order);
      visit(call.agg_filter);
      visit(call.over);
      return;
    }
    for (const value of Object.values(node)) visit(value);
  };

  for (const target of stmt.targetList ?? []) {
    const val = (target as { ResTarget?: ResTarget }).ResTarget?.val;
    if (starQualifier(val) === undefined) visit(target);
  }
  for (const [key, value] of Object.entries(stmt)) {
    if (!["targetList", "withClause", "larg", "rarg"].includes(key)) visit(value);
  }
}

function collectFromItem(
  node: Node,
  visibleCtes: ReadonlySet<string>,
  defaultSchema: string,
  tableMap: Map<string, QualifiedTable>,
  physicalRangeVars: RangeVar[]
): void {
  if ("RangeVar" in node && node.RangeVar) {
    const rv = node.RangeVar;
    const relname = rv.relname ?? "";
    if (!rv.schemaname && visibleCtes.has(relname.toLowerCase())) {
      return;
    }
    physicalRangeVars.push(rv);
    const schema = rv.schemaname || defaultSchema;
    const key = `${schema}.${relname}`;
    if (!tableMap.has(key)) {
      tableMap.set(key, { schema, table: relname });
    }
    return;
  }

  if ("JoinExpr" in node && node.JoinExpr) {
    const j = node.JoinExpr;
    if (j.larg) collectFromItem(j.larg, visibleCtes, defaultSchema, tableMap, physicalRangeVars);
    if (j.rarg) collectFromItem(j.rarg, visibleCtes, defaultSchema, tableMap, physicalRangeVars);
    if (j.quals) walkExprNode(j.quals, visibleCtes, defaultSchema, tableMap, physicalRangeVars);
    return;
  }

  if ("RangeSubselect" in node && node.RangeSubselect) {
    const sub = node.RangeSubselect.subquery;
    if (sub && "SelectStmt" in sub && sub.SelectStmt) {
      validateAndCollectSelect(
        sub.SelectStmt,
        visibleCtes,
        defaultSchema,
        tableMap,
        physicalRangeVars
      );
    }
    return;
  }

  if ("RangeFunction" in node && node.RangeFunction) {
    const rf = node.RangeFunction;
    if (rf.functions) {
      for (const fnItem of rf.functions) {
        // Each item is a list: the call, then its column definitions.
        const call = "List" in fnItem ? fnItem.List?.items?.[0] : undefined;
        if (call && "FuncCall" in call && call.FuncCall) {
          assertSupportedFunction(call.FuncCall, true);
          walkExprNode(call.FuncCall, visibleCtes, defaultSchema, tableMap, physicalRangeVars);
        } else {
          walkExprNode(fnItem, visibleCtes, defaultSchema, tableMap, physicalRangeVars);
        }
      }
    }
    return;
  }

  if ("RangeTableSample" in node) {
    throw new LiveSqlValidationError(
      "TABLESAMPLE is non-deterministic and not supported in live queries"
    );
  }
}

/**
 * Refuses a call the engine has no implementation for where the call stands: in an expression
 * (scalar, aggregate or window function) or as a FROM item (set-returning function). The name
 * is taken as Postgres resolves it, so `other_schema.lower(x)` and `"Lower"(x)` are not `lower`.
 */
function assertSupportedFunction(fc: FuncCall, inFrom: boolean): void {
  const path = extractStringList(fc.funcname);
  const name = path[path.length - 1] ?? "";
  if (VOLATILE_FUNCTIONS.has(name.toLowerCase())) {
    throw new LiveSqlValidationError(
      `Volatile/non-deterministic function "${name.toLowerCase()}()" is not allowed in live queries`
    );
  }
  const builtin = path.length === 1 || (path.length === 2 && path[0] === "pg_catalog");
  const shown = builtin ? name : path.join(".");
  if (inFrom) {
    if (builtin && SET_RETURNING_FUNCTION_NAMES.has(name)) return;
    throw new LiveSqlValidationError(`Unsupported set-returning function "${shown}()"`);
  }
  if (builtin && WINDOW_ONLY_FUNCTION_NAMES.has(name)) {
    if (fc.over) return;
    throw new LiveSqlValidationError(`window function ${name} requires an OVER clause`);
  }
  if (builtin && AGGREGATE_FUNCTION_NAMES.has(name)) return;
  if (fc.over) {
    throw new LiveSqlValidationError(`Unsupported window function "${shown}()"`);
  }
  if (builtin && SCALAR_FUNCTION_NAMES.has(name)) return;
  throw new LiveSqlValidationError(`Unsupported SQL function "${shown}()"`);
}

function isTextConstant(node: Node | undefined): boolean {
  if (!node) return false;
  if ("A_Const" in node) return node.A_Const !== undefined && "sval" in node.A_Const;
  if (!("TypeCast" in node) || !node.TypeCast) return false;
  return (
    extractQualifiedNameLast(node.TypeCast.typeName?.names) === "text" &&
    isTextConstant(node.TypeCast.arg)
  );
}

function walkExprNode(
  node: unknown,
  visibleCtes: ReadonlySet<string>,
  defaultSchema: string,
  tableMap: Map<string, QualifiedTable>,
  physicalRangeVars: RangeVar[]
): void {
  if (!node || typeof node !== "object") return;
  if (Array.isArray(node)) {
    for (const item of node) {
      walkExprNode(item, visibleCtes, defaultSchema, tableMap, physicalRangeVars);
    }
    return;
  }

  const rec = node as Record<string, unknown>;

  if ("SQLValueFunction" in rec && rec.SQLValueFunction) {
    const svf = rec.SQLValueFunction as { op?: string };
    const op = svf.op ?? "";
    if (
      op === "SVFOP_CURRENT_TIMESTAMP" ||
      op === "SVFOP_CURRENT_TIMESTAMP_N" ||
      op === "SVFOP_CURRENT_DATE" ||
      op === "SVFOP_CURRENT_TIME" ||
      op === "SVFOP_CURRENT_TIME_N" ||
      op === "SVFOP_LOCALTIME" ||
      op === "SVFOP_LOCALTIME_N" ||
      op === "SVFOP_LOCALTIMESTAMP" ||
      op === "SVFOP_LOCALTIMESTAMP_N"
    ) {
      throw new LiveSqlValidationError(
        `Time-dependent SQL value function (${op.replace("SVFOP_", "")}) is non-deterministic in live queries; pass timestamps as $1 parameters instead`
      );
    }
  }

  if ("FuncCall" in rec && rec.FuncCall) {
    const fc = rec.FuncCall as FuncCall;
    assertSupportedFunction(fc, false);
    // A quoted second argument is a pattern to PostgreSQL, even when it is all digits. The
    // evaluator, which refuses the other patterns, would read it as a start position.
    if (
      extractQualifiedNameLast(fc.funcname) === "substring" &&
      isTextConstant(fc.args?.[1])
    ) {
      throw new LiveSqlValidationError(
        "substring() with a pattern is not supported in live queries; give a start position"
      );
    }
  }

  if ("ColumnRef" in rec && rec.ColumnRef) {
    const cr = rec.ColumnRef as { fields?: Node[] };
    const parts = extractStringList(cr.fields);
    const colName = parts[parts.length - 1]?.toLowerCase();
    if (colName && SYSTEM_COLUMNS.has(colName)) {
      throw new LiveSqlValidationError(
        `System column "${colName}" cannot be referenced in live queries`
      );
    }
  }

  if ("SubLink" in rec && rec.SubLink) {
    const sl = rec.SubLink as { testexpr?: Node; subselect?: Node };
    if (sl.testexpr) {
      walkExprNode(sl.testexpr, visibleCtes, defaultSchema, tableMap, physicalRangeVars);
    }
    if (sl.subselect && "SelectStmt" in sl.subselect && sl.subselect.SelectStmt) {
      validateAndCollectSelect(
        sl.subselect.SelectStmt,
        visibleCtes,
        defaultSchema,
        tableMap,
        physicalRangeVars
      );
    }
    return;
  }

  for (const val of Object.values(rec)) {
    if (val && typeof val === "object") {
      walkExprNode(val, visibleCtes, defaultSchema, tableMap, physicalRangeVars);
    }
  }
}

/**
 * Decodes a `libpg-query` protobuf3 `String` node (`{ String: { sval?: string } }`),
 * accounting for protobuf3 omitting empty strings (`{ String: {} }`).
 */
export function extractPgString(node: Node | undefined): string | null {
  if (!node || typeof node !== "object") return null;
  if ("String" in node && node.String !== undefined) {
    return node.String.sval ?? "";
  }
  return null;
}

export function extractStringList(nodes: Node[] | undefined): string[] {
  if (!nodes) return [];
  const out: string[] = [];
  for (const n of nodes) {
    const s = extractPgString(n);
    if (s !== null) out.push(s);
  }
  return out;
}

export function extractQualifiedNameLast(nodes: Node[] | undefined): string {
  const list = extractStringList(nodes);
  return list[list.length - 1] ?? "";
}

/**
 * Decodes a `libpg-query` `A_Const` literal node, properly handling protobuf3's
 * zero-value omission (`{ ival: {} }` === `0`, `{ boolval: {} }` === `false`,
 * `{ sval: {} }` === `""`, `{ isnull: true }` === `null`).
 */
export function decodeAConst(ac: A_Const): unknown {
  if (ac.isnull) return null;
  if ("ival" in ac && ac.ival !== undefined) {
    return ac.ival.ival ?? 0;
  }
  if ("fval" in ac && ac.fval !== undefined) {
    const raw = ac.fval.fval ?? "0";
    if (/^-?\d+$/.test(raw)) {
      const asNum = Number(raw);
      return Number.isSafeInteger(asNum) ? asNum : BigInt(raw);
    }
    return Number(raw);
  }
  if ("boolval" in ac && ac.boolval !== undefined) {
    return ac.boolval.boolval ?? false;
  }
  if ("sval" in ac && ac.sval !== undefined) {
    return ac.sval.sval ?? "";
  }
  if ("bsval" in ac && ac.bsval !== undefined) {
    return ac.bsval.bsval ?? "";
  }
  return null;
}

/**
 * Infers PostgreSQL's default output column name (`FigureColname` in `parse_target.c`)
 * when a `SELECT` target lacks an explicit `AS alias`.
 */
export function inferTargetColumnName(target: ResTarget): string {
  if (target.name) return target.name;
  const val = target.val;
  if (!val) return "?column?";
  return inferExprColname(val) ?? "?column?";
}

function inferExprColname(node: Node): string | null {
  if ("ColumnRef" in node && node.ColumnRef) {
    const fields = node.ColumnRef.fields ?? [];
    const last = fields[fields.length - 1];
    return extractPgString(last);
  }
  if ("FuncCall" in node && node.FuncCall) {
    return extractQualifiedNameLast(node.FuncCall.funcname).toLowerCase() || null;
  }
  if ("TypeCast" in node && node.TypeCast) {
    const inner = node.TypeCast.arg ? inferExprColname(node.TypeCast.arg) : null;
    if (inner) return inner;
    const names = extractStringList(node.TypeCast.typeName?.names).map((n) =>
      n.toLowerCase()
    );
    const lastType = names[names.length - 1];
    if (!lastType) return null;
    const pgTypeAliasMap: Record<string, string> = {
      int2: "int2",
      int4: "int4",
      int8: "int8",
      float4: "float4",
      float8: "float8",
      bool: "bool",
      bpchar: "bpchar",
      varchar: "varchar",
      numeric: "numeric",
      timestamptz: "timestamptz",
      timestamp: "timestamp",
    };
    return pgTypeAliasMap[lastType] ?? lastType;
  }
  if ("CaseExpr" in node && node.CaseExpr) {
    if (node.CaseExpr.defresult) {
      const d = inferExprColname(node.CaseExpr.defresult);
      if (d) return d;
    }
    return "case";
  }
  if ("CoalesceExpr" in node) return "coalesce";
  if ("NullIf" in node) return "nullif";
  if ("MinMaxExpr" in node && node.MinMaxExpr) {
    return node.MinMaxExpr.op === "IS_LEAST" ? "least" : "greatest";
  }
  if ("SubLink" in node && node.SubLink) {
    if (node.SubLink.subLinkType === "EXISTS_SUBLINK") return "exists";
    if (node.SubLink.subLinkType === "ARRAY_SUBLINK") return "array";
    const sub = node.SubLink.subselect;
    if (sub && "SelectStmt" in sub && sub.SelectStmt?.targetList?.[0]) {
      const rt = sub.SelectStmt.targetList[0];
      if ("ResTarget" in rt && rt.ResTarget) {
        return inferTargetColumnName(rt.ResTarget);
      }
    }
  }
  if ("A_ArrayExpr" in node) return "array";
  if ("RowExpr" in node) return "row";
  if ("A_Indirection" in node && node.A_Indirection?.arg) {
    return inferExprColname(node.A_Indirection.arg);
  }
  return null;
}
