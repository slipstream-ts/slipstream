/**
 * Binds a parsed join query to the Postgres catalog and produces the SQL the engine runs.
 *
 * Everything sent to Postgres is rebuilt here from the validated syntax tree. No text from the
 * request is passed through: identifiers are checked against the catalog and quoted, functions
 * and cast targets come from an allowlist, and user values travel as bind parameters.
 *
 * Three statements are derived from one query:
 *   - the full query, for the initial snapshot,
 *   - the same query limited to a set of root rows, to recompute their output rows,
 *   - a "probe" per joined table, which finds the root rows a changed row is joined to.
 */

import { createHash } from "node:crypto";
import type { RelationColumn, RelationInfo, RowData } from "../types.ts";
import type { WhereAst } from "../where/parser.ts";
import {
  JoinQueryError,
  type JoinQueryAst,
  type JoinTableRef,
} from "./sql.ts";

export interface JoinTableCatalog {
  /**
   * Column name -> collation as SQL text (`"schema"."name"`), for the columns whose collation
   * is not the default of their type. A value standing in for such a column needs it spelled
   * out, or comparisons with it follow other rules than comparisons with the column do.
   */
  collations?: ReadonlyMap<string, string>;
  /**
   * Stored generated columns. Postgres leaves them out of the replication stream unless the
   * publication asks for them, so a change to one cannot be seen directly.
   */
  generatedColumns?: ReadonlySet<string>;
  relation: RelationInfo;
  /**
   * Other tables inherit from this one (`CREATE TABLE child () INHERITS (parent)`). A query on
   * the parent returns their rows too, but their changes arrive under their own names.
   */
  hasChildren?: boolean;
  /** Column name -> SQL type as written by `format_type`, used to cast bind parameters. */
  sqlTypes: ReadonlyMap<string, string>;
}

export interface BoundAlias {
  index: number;
  /** Name used in the query text. */
  name: string;
  schema: string;
  table: string;
  tableKey: string;
  relation: RelationInfo;
  sqlTypes: ReadonlyMap<string, string>;
  collations: ReadonlyMap<string, string>;
  joinType: "root" | "inner" | "left";
  pkColumns: string[];
  /** Columns of this table that its own ON condition reads. They decide which roots it joins to. */
  joinColumns: string[];
  /** Every column of this table the query reads. An update that changes none of them is ignored. */
  relevantColumns: Set<string>;
  generatedColumns: ReadonlySet<string>;
  /**
   * The query reads a generated column of this table. Its value is missing from replicated rows,
   * so no update to the table can be ruled out as irrelevant.
   */
  readsGenerated: boolean;
}

export interface JoinOutputColumn {
  name: string;
  aliasIndex: number;
  column: string;
  relationColumn: RelationColumn;
  isKey: boolean;
}

export interface SqlStatement {
  sql: string;
  params: unknown[];
}

const PARAM_MARK = "\u0001";
const PARAM_PATTERN = /\u0001(\d+)\u0001/g;

/** Immutable built-in functions. Anything else is rejected before it can reach Postgres. */
const PLAIN_FUNCTIONS = new Set([
  "LOWER",
  "UPPER",
  "LENGTH",
  "CHAR_LENGTH",
  "ABS",
  "BTRIM",
  "LTRIM",
  "RTRIM",
  "ROUND",
  "FLOOR",
  "CEIL",
]);
const SYNTAX_FUNCTIONS = new Set(["COALESCE", "NULLIF", "GREATEST", "LEAST"]);

const CAST_TYPES: Record<string, string> = {
  bool: "boolean",
  boolean: "boolean",
  int2: "smallint",
  smallint: "smallint",
  int4: "integer",
  int: "integer",
  integer: "integer",
  int8: "bigint",
  bigint: "bigint",
  float4: "real",
  real: "real",
  float8: "double precision",
  numeric: "numeric",
  decimal: "numeric",
  text: "text",
  varchar: "character varying",
  uuid: "uuid",
  date: "date",
  timestamp: "timestamp without time zone",
  timestamptz: "timestamp with time zone",
  time: "time without time zone",
  interval: "interval",
  jsonb: "jsonb",
  json: "json",
};

const SINGLE_KEY_CHUNK = 2000;
const MAX_PARAMS_PER_STATEMENT = 20_000;

export function quoteIdent(name: string): string {
  return `"${name.replace(/"/g, '""')}"`;
}

function quoteLiteral(value: string): string {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code < 0x20 && code !== 0x09 && code !== 0x0a && code !== 0x0d) {
      throw new JoinQueryError(
        "String literals with control characters are not supported. Send the value as a parameter"
      );
    }
  }
  return `'${value.replace(/'/g, "''")}'`;
}

/**
 * Identity of a table for routing changes. Schema and table are kept apart by a character no
 * Postgres identifier can contain, so `public."a.b"` and `"public.a".b` stay different tables.
 */
export function tableKeyOf(schema: string, table: string): string {
  return `${schema}\u0000${table}`;
}

function describeTable(ref: { schema: string; table: string }): string {
  return `"${ref.schema}"."${ref.table}"`;
}

class Binder {
  readonly aliases: BoundAlias[] = [];
  readonly userParamIndexes = new Set<number>();

  /** Resolves a column reference among the first `visibleCount` tables, as Postgres scoping does. */
  resolveColumn(
    qualifier: string | undefined,
    column: string,
    visibleCount: number
  ): { alias: BoundAlias; column: RelationColumn } {
    if (qualifier !== undefined) {
      if (qualifier.includes(".")) {
        throw new JoinQueryError(
          `Schema-qualified column reference "${qualifier}.${column}" is not supported. Give the table an alias`
        );
      }
      const alias = this.aliases.find((a) => a.name === qualifier);
      if (!alias) {
        throw new JoinQueryError(
          `There is no table or alias named "${qualifier}" in the FROM clause`
        );
      }
      if (alias.index >= visibleCount) {
        throw new JoinQueryError(
          `"${qualifier}" cannot be referenced in an ON condition that comes before it is joined`
        );
      }
      const col = alias.relation.columns.find((c) => c.name === column);
      if (!col) {
        throw new JoinQueryError(
          `Column "${column}" does not exist on table ${describeTable(alias)}`
        );
      }
      return { alias, column: col };
    }

    let found: { alias: BoundAlias; column: RelationColumn } | null = null;
    for (const alias of this.aliases) {
      if (alias.index >= visibleCount) continue;
      const col = alias.relation.columns.find((c) => c.name === column);
      if (!col) continue;
      if (found) {
        throw new JoinQueryError(
          `Column reference "${column}" is ambiguous. Qualify it with a table alias`
        );
      }
      found = { alias, column: col };
    }
    if (!found) {
      throw new JoinQueryError(`Column "${column}" does not exist`);
    }
    return found;
  }

  /**
   * Serialises a validated expression. `onRef` is told about every column the expression reads.
   */
  expr(
    ast: WhereAst,
    visibleCount: number,
    onRef: (alias: BoundAlias, column: string) => void
  ): string {
    const e = (node: WhereAst): string => this.expr(node, visibleCount, onRef);

    switch (ast.kind) {
      case "literal": {
        const v = ast.value;
        if (v === null) return "NULL";
        if (typeof v === "boolean") return v ? "TRUE" : "FALSE";
        if (typeof v === "bigint") return v.toString(10);
        if (typeof v === "number") {
          if (!Number.isFinite(v)) {
            throw new JoinQueryError("Numeric literal is out of range");
          }
          return String(v);
        }
        return quoteLiteral(v);
      }
      case "param": {
        if (!Number.isInteger(ast.index) || ast.index < 1) {
          throw new JoinQueryError(`Invalid parameter $${ast.index}`);
        }
        this.userParamIndexes.add(ast.index);
        return `${PARAM_MARK}${ast.index}${PARAM_MARK}`;
      }
      case "column": {
        const { alias, column } = this.resolveColumn(
          ast.qualifier,
          ast.name,
          visibleCount
        );
        onRef(alias, column.name);
        return `t${alias.index}.${quoteIdent(column.name)}`;
      }
      case "row_tuple":
        return `ROW(${ast.elements.map(e).join(", ")})`;
      case "array":
        return `ARRAY[${ast.elements.map(e).join(", ")}]`;
      case "unary":
        return `(${ast.op} ${e(ast.expr)})`;
      case "binary": {
        const op = ast.op === "!=" ? "<>" : ast.op;
        return `(${e(ast.left)} ${op} ${e(ast.right)})`;
      }
      case "is":
        return `(${e(ast.expr)} IS ${ast.not ? "NOT " : ""}${ast.target})`;
      case "is_distinct":
        return `(${e(ast.left)} IS ${ast.not ? "NOT " : ""}DISTINCT FROM ${e(ast.right)})`;
      case "in": {
        if (ast.list.length === 0) {
          throw new JoinQueryError("IN needs at least one value");
        }
        return `(${e(ast.expr)} ${ast.not ? "NOT " : ""}IN (${ast.list.map(e).join(", ")}))`;
      }
      case "in_subquery":
        throw new JoinQueryError("Subqueries are not supported in join queries");
      case "between":
        return `(${e(ast.expr)} ${ast.not ? "NOT " : ""}BETWEEN ${e(ast.low)} AND ${e(ast.high)})`;
      case "like":
        return `(${e(ast.expr)} ${ast.not ? "NOT " : ""}${
          ast.caseInsensitive ? "ILIKE" : "LIKE"
        } ${e(ast.pattern)})`;
      case "quantified": {
        const op = ast.op === "!=" ? "<>" : ast.op;
        return `(${e(ast.left)} ${op} ${ast.quantifier}(${e(ast.right)}))`;
      }
      case "cast": {
        const target = CAST_TYPES[ast.targetType];
        if (!target) {
          throw new JoinQueryError(
            `Casting to "${ast.targetType}" is not supported in join queries`
          );
        }
        return `CAST(${e(ast.expr)} AS ${target}${ast.isArray ? "[]" : ""})`;
      }
      case "call": {
        const name = ast.fnName.toUpperCase();
        if (name === "LIKE" || name === "ILIKE") {
          if (ast.args.length !== 2) {
            throw new JoinQueryError(`${name}() takes two arguments`);
          }
          return `(${e(ast.args[0]!)} ${name} ${e(ast.args[1]!)})`;
        }
        const args = ast.args.map(e).join(", ");
        if (SYNTAX_FUNCTIONS.has(name)) {
          if (ast.args.length === 0) {
            throw new JoinQueryError(`${name}() needs at least one argument`);
          }
          return `${name}(${args})`;
        }
        if (PLAIN_FUNCTIONS.has(name)) {
          return `pg_catalog.${name.toLowerCase()}(${args})`;
        }
        throw new JoinQueryError(
          `Function ${ast.fnName.toLowerCase()}() is not supported in join queries`
        );
      }
    }
  }
}

export class JoinPlan {
  readonly aliases: BoundAlias[];
  readonly outputs: JoinOutputColumn[];
  /** Output names of the root table's primary key, in key order. */
  readonly rootKeyOutputs: string[];
  readonly userParams: string[];
  readonly virtualRelation: RelationInfo;
  /** Stable name of this query + parameters. Used as the shape's table name and key prefix. */
  readonly virtualTable: string;
  readonly tableKeys: Set<string>;

  private readonly selectSql: string;
  private readonly fromRootSql: string;
  private readonly joinSql: string[];
  private readonly whereSql: string | null;

  constructor(
    ast: JoinQueryAst,
    catalogs: JoinTableCatalog[],
    params: Record<string, unknown> | undefined
  ) {
    const refs: JoinTableRef[] = [ast.from, ...ast.joins.map((j) => j.ref)];
    if (refs.length !== catalogs.length) {
      throw new Error("JoinPlan: one catalog entry is required per table");
    }

    const binder = new Binder();
    const seenNames = new Set<string>();
    refs.forEach((ref, index) => {
      const catalog = catalogs[index]!;
      const relation = catalog.relation;
      if (seenNames.has(ref.alias)) {
        throw new JoinQueryError(
          `Table name "${ref.alias}" is used more than once. Give each table its own alias`
        );
      }
      seenNames.add(ref.alias);

      if (relation.relkind === "p") {
        throw new JoinQueryError(
          `${describeTable(relation)} is a partitioned table. Partitioned tables are not supported in join queries yet`
        );
      }
      if (catalog.hasChildren) {
        throw new JoinQueryError(
          `${describeTable(relation)} has child tables that inherit from it. Their rows are part of the table but their changes are not followed yet, so it cannot be used in a join query`
        );
      }
      const pkColumns = relation.columns
        .filter((c) => c.isKey && c.pkIndex !== undefined)
        .sort((a, b) => a.pkIndex! - b.pkIndex!)
        .map((c) => c.name);
      if (pkColumns.length === 0) {
        throw new JoinQueryError(
          `${describeTable(relation)} has no primary key. Every table in a join query needs one`
        );
      }

      const generatedColumns = catalog.generatedColumns ?? new Set<string>();
      for (const pk of pkColumns) {
        if (generatedColumns.has(pk)) {
          throw new JoinQueryError(
            `${describeTable(relation)} has a generated column ("${pk}") in its primary key, which join queries cannot follow`
          );
        }
      }

      binder.aliases.push({
        index,
        name: ref.alias,
        schema: relation.schema,
        table: relation.table,
        tableKey: tableKeyOf(relation.schema, relation.table),
        relation,
        sqlTypes: catalog.sqlTypes,
        collations: catalog.collations ?? new Map(),
        joinType: index === 0 ? "root" : ast.joins[index - 1]!.type,
        pkColumns,
        joinColumns: [],
        relevantColumns: new Set(pkColumns),
        generatedColumns,
        readsGenerated: false,
      });
    });

    const markRelevant = (alias: BoundAlias, column: string) => {
      if (column === "__proto__") {
        // Rows travel as plain objects, where this one name is not an ordinary property.
        throw new JoinQueryError(
          `Column "${alias.name}"."__proto__" cannot be used in a join query`
        );
      }
      alias.relevantColumns.add(column);
      if (alias.generatedColumns.has(column)) alias.readsGenerated = true;
    };

    // FROM / JOIN ... ON
    const root = binder.aliases[0]!;
    this.fromRootSql = `${quoteIdent(root.schema)}.${quoteIdent(root.table)} AS t0`;
    this.joinSql = ast.joins.map((join, i) => {
      const alias = binder.aliases[i + 1]!;
      const joinCols = new Set<string>();
      const onSql = binder.expr(join.on, alias.index + 1, (refAlias, column) => {
        markRelevant(refAlias, column);
        if (refAlias === alias) joinCols.add(column);
      });
      alias.joinColumns = Array.from(joinCols).sort();
      for (const column of alias.joinColumns) {
        if (alias.generatedColumns.has(column)) {
          // The probe needs the old and new value of this column, and replicated rows of this
          // table do not carry it.
          throw new JoinQueryError(
            `Generated column "${alias.name}"."${column}" cannot be used in the ON condition that joins its own table. Use the columns it is computed from`
          );
        }
      }
      return onSql;
    });

    this.whereSql = ast.where
      ? binder.expr(ast.where, binder.aliases.length, markRelevant)
      : null;

    // Select list
    const outputs: JoinOutputColumn[] = [];
    const outputNames = new Set<string>();
    const addOutput = (alias: BoundAlias, col: RelationColumn, name: string) => {
      if (outputNames.has(name)) {
        throw new JoinQueryError(
          `Output column "${name}" appears more than once. Rename one with AS`
        );
      }
      if (name === "__proto__") {
        throw new JoinQueryError(`Output column "__proto__" is not supported. Rename it with AS`);
      }
      outputNames.add(name);
      markRelevant(alias, col.name);
      outputs.push({
        name,
        aliasIndex: alias.index,
        column: col.name,
        relationColumn: col,
        isKey: false,
      });
    };

    for (const item of ast.select) {
      if (item.kind === "star") {
        const targets =
          item.qualifier === undefined
            ? binder.aliases
            : binder.aliases.filter((a) => a.name === item.qualifier);
        if (targets.length === 0) {
          throw new JoinQueryError(
            `There is no table or alias named "${item.qualifier}" in the FROM clause`
          );
        }
        for (const alias of targets) {
          for (const col of alias.relation.columns) {
            addOutput(alias, col, col.name);
          }
        }
      } else {
        const { alias, column } = binder.resolveColumn(
          item.qualifier,
          item.column,
          binder.aliases.length
        );
        addOutput(alias, column, item.as ?? column.name);
      }
    }

    // Every table's primary key is part of the row identity. Keys the query did not select are
    // added under the name `alias.column`.
    for (const alias of binder.aliases) {
      for (const pk of alias.pkColumns) {
        const existing = outputs.find(
          (o) => o.aliasIndex === alias.index && o.column === pk
        );
        if (existing) {
          existing.isKey = true;
          continue;
        }
        const col = alias.relation.columns.find((c) => c.name === pk)!;
        addOutput(alias, col, `${alias.name}.${pk}`);
        outputs[outputs.length - 1]!.isKey = true;
      }
    }

    this.aliases = binder.aliases;
    this.outputs = outputs;
    this.rootKeyOutputs = root.pkColumns.map(
      (pk) => outputs.find((o) => o.aliasIndex === 0 && o.column === pk && o.isKey)!.name
    );
    this.selectSql = outputs
      .map((o, i) => `t${o.aliasIndex}.${quoteIdent(o.column)} AS c${i}`)
      .join(", ");
    this.tableKeys = new Set(binder.aliases.map((a) => a.tableKey));

    // User parameters must be exactly $1..$N, each with a value
    const maxParam = Math.max(0, ...binder.userParamIndexes);
    const provided = params ?? {};
    const userParams: string[] = [];
    for (let i = 1; i <= maxParam; i++) {
      if (!binder.userParamIndexes.has(i)) {
        throw new JoinQueryError(
          `Parameters must be numbered without gaps: $${i} is not used but $${maxParam} is`
        );
      }
      // Own entries only: the request cache and the stored shape see nothing else either.
      const value = Object.hasOwn(provided, String(i)) ? provided[String(i)] : undefined;
      if (value === undefined) {
        throw new JoinQueryError(`No value was given for parameter $${i}`);
      }
      if (value === null) {
        throw new JoinQueryError(
          `Parameter $${i} must not be null. Write NULL in the query instead`
        );
      }
      if (typeof value === "object") {
        throw new JoinQueryError(`Parameter $${i} must be a plain value`);
      }
      userParams.push(String(value));
    }
    for (const key of Object.keys(provided)) {
      const n = Number(key);
      if (!Number.isInteger(n) || n < 1 || n > maxParam) {
        throw new JoinQueryError(
          `A value was given for parameter $${key}, but the query does not use it`
        );
      }
    }
    this.userParams = userParams;

    const digest = createHash("sha256")
      .update(
        JSON.stringify({
          select: this.selectSql,
          names: outputs.map((o) => o.name),
          from: this.fromRootSql,
          joins: this.aliases
            .slice(1)
            .map((a, i) => [a.joinType, a.schema, a.table, this.joinSql[i]]),
          where: this.whereSql,
          params: userParams,
        })
      )
      .digest("hex")
      .slice(0, 20);
    this.virtualTable = `join_${digest}`;

    let pkCounter = 0;
    this.virtualRelation = {
      oid: 0,
      schema: "public",
      table: this.virtualTable,
      replicaIdentity: "f",
      relkind: "r",
      columns: outputs.map((o) => {
        const src = o.relationColumn;
        const nullable = this.aliases[o.aliasIndex]!.joinType === "left";
        const col: RelationColumn = {
          name: o.name,
          typeOid: src.typeOid,
          typeName: src.typeName,
          typeMod: src.typeMod,
          isKey: o.isKey,
          notNull: Boolean(src.notNull) && !nullable,
          dimensions: src.dimensions,
          isBuiltinType: src.isBuiltinType,
        };
        if (o.isKey) col.pkIndex = pkCounter++;
        return col;
      }),
    };
  }

  private joinClause(aliasIndex: number, tableSql?: string): string {
    const alias = this.aliases[aliasIndex]!;
    const keyword = alias.joinType === "left" && !tableSql ? "LEFT JOIN" : "INNER JOIN";
    const table =
      tableSql ?? `${quoteIdent(alias.schema)}.${quoteIdent(alias.table)} AS t${aliasIndex}`;
    return `${keyword} ${table} ON ${this.joinSql[aliasIndex - 1]}`;
  }

  private fromSql(): string {
    let sql = this.fromRootSql;
    for (let i = 1; i < this.aliases.length; i++) {
      sql += ` ${this.joinClause(i)}`;
    }
    return sql;
  }

  /** Replaces user parameter marks with `$n` placeholders numbered for this one statement. */
  private finish(template: string, extraParams: unknown[]): SqlStatement {
    const params: unknown[] = [];
    const slotByUserIndex = new Map<number, number>();
    const sqlWithUser = template.replace(PARAM_PATTERN, (_m, digits: string) => {
      const userIndex = Number(digits);
      let slot = slotByUserIndex.get(userIndex);
      if (slot === undefined) {
        params.push(this.userParams[userIndex - 1]!);
        slot = params.length;
        slotByUserIndex.set(userIndex, slot);
      }
      return `$${slot}`;
    });
    const base = params.length;
    const sql = sqlWithUser.replace(/\u0002(\d+)\u0002/g, (_m, digits: string) => {
      return `$${base + Number(digits) + 1}`;
    });
    return { sql, params: [...params, ...extraParams] };
  }

  /** The whole query, for the initial snapshot. */
  fullStatement(): SqlStatement {
    const where = this.whereSql ? ` WHERE ${this.whereSql}` : "";
    return this.finish(`SELECT ${this.selectSql} FROM ${this.fromSql()}${where}`, []);
  }

  /**
   * The query limited to the given root rows, each a tuple of primary key values in text form.
   * Large sets are split over several statements.
   */
  rootStatements(rootKeys: ReadonlyArray<ReadonlyArray<string>>): SqlStatement[] {
    const root = this.aliases[0]!;
    const types = root.pkColumns.map((pk) => root.sqlTypes.get(pk) ?? "text");
    const where = this.whereSql ? `${this.whereSql} AND ` : "";
    const head = `SELECT ${this.selectSql} FROM ${this.fromSql()} WHERE ${where}`;
    const out: SqlStatement[] = [];

    // One array parameter for a single scalar key. An array-typed key cannot use this form
    // (`= ANY` would compare against the key's elements), so it takes the general path.
    if (root.pkColumns.length === 1 && !types[0]!.endsWith("]")) {
      for (let i = 0; i < rootKeys.length; i += SINGLE_KEY_CHUNK) {
        const chunk = rootKeys.slice(i, i + SINGLE_KEY_CHUNK).map((k) => k[0]!);
        out.push(
          this.finish(
            `${head}t0.${quoteIdent(root.pkColumns[0]!)} = ANY(CAST(\u00020\u0002 AS ${types[0]}[]))`,
            [chunk]
          )
        );
      }
      return out;
    }

    const perChunk = Math.max(1, Math.floor(MAX_PARAMS_PER_STATEMENT / root.pkColumns.length));
    for (let i = 0; i < rootKeys.length; i += perChunk) {
      const chunk = rootKeys.slice(i, i + perChunk);
      const extra: unknown[] = [];
      const alternatives = chunk.map((key) => {
        const parts = root.pkColumns.map((pk, c) => {
          extra.push(key[c]!);
          return `t0.${quoteIdent(pk)} = CAST(\u0002${extra.length - 1}\u0002 AS ${types[c]})`;
        });
        return `(${parts.join(" AND ")})`;
      });
      out.push(this.finish(`${head}(${alternatives.join(" OR ")})`, extra));
    }
    return out;
  }

  /**
   * Finds the root rows that row versions of table `aliasIndex` are joined to.
   *
   * The changed table is replaced by the given row versions (only the columns its ON condition
   * reads), and the join is cut off after that table. Tables joined later cannot change which
   * roots a row belongs to, and leaving them out means a missing or changed row further down
   * the chain cannot hide a root.
   */
  probeStatements(
    aliasIndex: number,
    rowVersions: ReadonlyArray<ReadonlyArray<string | null>>
  ): SqlStatement[] {
    if (aliasIndex < 1 || rowVersions.length === 0) return [];
    const alias = this.aliases[aliasIndex]!;
    const root = this.aliases[0]!;
    const cols = alias.joinColumns;

    const select = root.pkColumns
      .map((pk, i) => `t0.${quoteIdent(pk)} AS r${i}`)
      .join(", ");
    let prefix = this.fromRootSql;
    for (let i = 1; i < aliasIndex; i++) {
      prefix += ` ${this.joinClause(i)}`;
    }

    if (cols.length === 0) {
      const derived = `(VALUES (1)) AS t${aliasIndex}("?")`;
      return [
        this.finish(
          `SELECT DISTINCT ${select} FROM ${prefix} ${this.joinClause(aliasIndex, derived)}`,
          []
        ),
      ];
    }

    const types = cols.map((c) => alias.sqlTypes.get(c) ?? "text");
    // A cast value has the default collation of its type. Where the column has another one, the
    // value gets it too. The ON condition then reads it through the derived table exactly as it
    // reads the column: a collation that came with the operand, which gives way to an explicit
    // COLLATE in the condition and wins over an operand that only has the default. Without it a
    // case-insensitive column would be compared case-sensitively here, and the probe would miss
    // roots the query itself joins.
    const collate = cols.map((c) => {
      const collation = alias.collations.get(c);
      return collation ? ` COLLATE ${collation}` : "";
    });
    const perChunk = Math.max(1, Math.floor(MAX_PARAMS_PER_STATEMENT / cols.length));
    const out: SqlStatement[] = [];
    for (let i = 0; i < rowVersions.length; i += perChunk) {
      const chunk = rowVersions.slice(i, i + perChunk);
      const extra: unknown[] = [];
      const rows = chunk.map((version) => {
        const cells = cols.map((_c, ci) => {
          extra.push(version[ci] ?? null);
          return `CAST(\u0002${extra.length - 1}\u0002 AS ${types[ci]})${collate[ci]}`;
        });
        return `(${cells.join(", ")})`;
      });
      const derived = `(VALUES ${rows.join(", ")}) AS t${aliasIndex}(${cols
        .map(quoteIdent)
        .join(", ")})`;
      out.push(
        this.finish(
          `SELECT DISTINCT ${select} FROM ${prefix} ${this.joinClause(aliasIndex, derived)}`,
          extra
        )
      );
    }
    return out;
  }

  /** Converts a result row (`c0`, `c1`, ...) into an output row keyed by output name. */
  outputRow(
    raw: Record<string, string | null>,
    normalize: (value: string | null, typeName: string, dimensions: number) => string | null
  ): RowData {
    const row: RowData = {};
    for (let i = 0; i < this.outputs.length; i++) {
      const o = this.outputs[i]!;
      row[o.name] = normalize(
        raw[`c${i}`] ?? null,
        o.relationColumn.typeName,
        o.relationColumn.dimensions ?? 0
      );
    }
    return row;
  }

  /** Identity of the root row an output row belongs to. */
  rootKeyOf(row: RowData): string {
    return encodeKeyTuple(this.rootKeyOutputs.map((name) => row[name] as string));
  }
}

export function encodeKeyTuple(values: ReadonlyArray<string | null>): string {
  return JSON.stringify(values);
}

export function decodeKeyTuple(encoded: string): string[] {
  return JSON.parse(encoded) as string[];
}
