/**
 * AST-validated PostgreSQL RLS security-barrier SQL rewriter for `/v1/query`.
 * Extracted from `src/live/http-handler.ts`.
 */

import { scanSync, type Node, type RangeVar, type SelectStmt } from "libpg-query";
import {
  extractStringList,
  LiveSqlValidationError,
  parseLiveSelectSync,
  type ParsedLiveSelect,
} from "./pg-ast.ts";
import type {
  ElectricLiveQueryAuthTransform,
  LiveAuthParamsInput,
  LiveQueryTableSecurityPolicy,
} from "./http-handler.ts";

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
