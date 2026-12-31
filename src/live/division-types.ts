/**
 * Decides, when a query is compiled, which divisions are integer divisions.
 *
 * Postgres picks the operator from the SQL types of the operands: `7 / 2` is 3, and
 * `7 / 2.0`, or `f / 2` with a `float8` column that holds 7, is 3.5. The evaluator holds
 * integers, floats and many numerics as JS numbers, where 7.0 is 7, so the value cannot tell.
 *
 * {@link typeDivisions} walks a parsed statement once with the types of its tables' columns,
 * and marks each `/` whose operand types it knows. The mark is a property of the parse node,
 * so it stays with the expression wherever the compiler moves or copies it, and it is part of
 * the texts that identify an expression, a shared join or a stored plan. A division whose
 * types are not known here gets no mark, and the evaluator goes by the values.
 */

import type { A_Const, A_Expr, FuncCall, JoinExpr, Node, SelectStmt } from "libpg-query";
import {
  extractPgString,
  extractQualifiedNameLast,
  extractStringList,
  inferTargetColumnName,
} from "./pg-ast.ts";
import type { RelationColumn, RelationInfo } from "../types.ts";

export type DivisionKind = "integer" | "fractional";

const DIVISION_KIND = "divisionKind";

export function divisionKindOf(expr: A_Expr): DivisionKind | undefined {
  return (expr as { [DIVISION_KIND]?: DivisionKind })[DIVISION_KIND];
}

/**
 * What division needs to know of a type. `int8` is apart from the shorter integers because its
 * sum is a numeric. `untyped` is a quoted constant, NULL or a parameter: it takes the type of
 * what it is used with. `undefined` stands for every other type and for "not known".
 */
type NumberType = "integer" | "int8" | "fractional" | "untyped";
type ValueType = NumberType | { readonly elementType: ValueType } | undefined;

interface Column {
  readonly name: string;
  readonly type: ValueType;
  /** Merged by `USING`: an unqualified name, and `*`, mean the merged column. */
  merged?: boolean;
}
interface Relation {
  readonly alias: string;
  readonly columns: Column[];
}
interface Scope {
  readonly relations: Relation[];
  readonly parent?: Scope;
}
type Ctes = ReadonlyMap<string, Column[]>;

export interface DivisionTypingOptions {
  readonly getRelation: (schema: string, table: string) => RelationInfo | undefined;
  readonly defaultSchema: string;
  readonly params: readonly unknown[];
}

/** Marks the divisions of a statement. Returns whether it marked any. */
export function typeDivisions(stmt: SelectStmt, options: DivisionTypingOptions): boolean {
  const typer = new DivisionTyper(options);
  typer.select(stmt, undefined, new Map());
  return typer.marked;
}

/** Marks the divisions of conditions that read one table, whatever name they call it by. */
export function typeDivisionsOfTableConditions(
  conditions: readonly Node[],
  relation: RelationInfo,
  params: readonly unknown[]
): void {
  const typer = new DivisionTyper({ getRelation: () => relation, defaultSchema: "", params });
  typer.anyQualifier = true;
  const scope = { relations: [{ alias: "", columns: tableColumns(relation) }] };
  typer.visit(conditions, scope, new Map());
}

const TYPE_OF_NAME: Readonly<Record<string, NumberType>> = {
  int2: "integer",
  smallint: "integer",
  int4: "integer",
  int: "integer",
  integer: "integer",
  int8: "int8",
  bigint: "int8",
  float4: "fractional",
  real: "fractional",
  float8: "fractional",
  numeric: "fractional",
  decimal: "fractional",
};

const INT4_FUNCTIONS: ReadonlySet<string> = new Set([
  "length", "char_length", "character_length", "octet_length", "position", "strpos",
  "array_length", "array_position", "cardinality", "ntile", "num_nulls", "num_nonnulls",
]);
const INT8_FUNCTIONS: ReadonlySet<string> = new Set(["count", "row_number", "rank", "dense_rank"]);
/** Double precision or numeric, whatever the argument: `ceil(int4)` is a double precision. */
const FRACTIONAL_FUNCTIONS: ReadonlySet<string> = new Set([
  "avg", "ceil", "ceiling", "floor", "round", "trunc", "sign", "sqrt", "power", "pow", "exp",
  "ln", "log", "log10", "extract", "date_part", "percent_rank", "cume_dist",
]);

function typeOfName(name: string | undefined): ValueType {
  const lower = (name ?? "").toLowerCase();
  return Object.hasOwn(TYPE_OF_NAME, lower) ? TYPE_OF_NAME[lower] : undefined;
}

function tableColumns(relation: RelationInfo): Column[] {
  return relation.columns.map((c: RelationColumn) => {
    const type = typeOfName(c.typeName);
    return { name: c.name, type: (c.dimensions ?? 0) > 0 ? { elementType: type } : type };
  });
}

/** The type Postgres converts operands or branches of these types to. */
function commonType(types: readonly ValueType[]): ValueType {
  let common: ValueType = "untyped";
  for (const type of types) {
    if (type === "fractional") return "fractional";
    if (type === "untyped" || common === undefined) continue;
    if (type === undefined || common === "untyped") {
      common = type;
    } else if (typeof type === "object" || typeof common === "object") {
      common =
        typeof type === "object" && typeof common === "object"
          ? { elementType: commonType([common.elementType, type.elementType]) }
          : undefined;
    } else if (type === "int8") {
      common = "int8";
    }
  }
  return common;
}

function divisionKind(left: ValueType, right: ValueType): DivisionKind | undefined {
  const type = commonType([left, right]);
  if (type === "fractional") return "fractional";
  return type === "integer" || type === "int8" ? "integer" : undefined;
}

/** A constant without a type. One such as `'2.5'` can only be meant as a fractional number. */
function untypedConstant(value: unknown): NumberType {
  const text = typeof value === "string" ? value.trim() : value;
  if (text === "" || text === null || typeof text === "boolean") return "untyped";
  const number = Number(text);
  return Number.isNaN(number) || Number.isInteger(number) ? "untyped" : "fractional";
}

function constantType(constant: A_Const): ValueType {
  if (constant.isnull) return "untyped";
  if (constant.ival !== undefined) return "integer";
  if (constant.sval !== undefined) return untypedConstant(constant.sval.sval ?? "");
  if (constant.fval === undefined) return undefined;
  // An integer constant beyond int4 is parsed as a "float" too: int8, or numeric beyond that.
  const text = constant.fval.fval ?? "";
  if (!/^\d+$/.test(text)) return "fractional";
  return BigInt(text) < 2n ** 63n ? "int8" : "fractional";
}

function renamed(columns: readonly Column[], names: readonly string[]): Column[] {
  return columns.map((c, i) => ({ name: names[i] ?? c.name, type: c.type }));
}

class DivisionTyper {
  public marked = false;
  public anyQualifier = false;
  private readonly options: DivisionTypingOptions;
  /** Every node stands in one place of the statement, so its type is found once. */
  private readonly types = new Map<Node, ValueType>();
  private readonly outputs = new Map<SelectStmt, Column[]>();
  private readonly ctesRead = new Set<Column[]>();

  constructor(options: DivisionTypingOptions) {
    this.options = options;
  }

  /** Marks the divisions below `value`, subqueries included. */
  public visit(value: unknown, scope: Scope | undefined, ctes: Ctes): void {
    if (value === null || typeof value !== "object") return;
    if (Array.isArray(value)) {
      for (const item of value) this.visit(item, scope, ctes);
      return;
    }
    const node = value as Node;
    if ("SelectStmt" in node && node.SelectStmt) {
      this.select(node.SelectStmt, scope, ctes);
      return;
    }
    for (const child of Object.values(value)) this.visit(child, scope, ctes);
    if ("A_Expr" in node && node.A_Expr) this.markDivision(node.A_Expr, scope, ctes);
  }

  private markDivision(expr: A_Expr, scope: Scope | undefined, ctes: Ctes): void {
    if (expr.kind !== "AEXPR_OP" || !expr.lexpr || !expr.rexpr) return;
    if (extractQualifiedNameLast(expr.name) !== "/") return;
    const kind = divisionKind(
      this.typeOf(expr.lexpr, scope, ctes),
      this.typeOf(expr.rexpr, scope, ctes)
    );
    const target = expr as { [DIVISION_KIND]?: DivisionKind };
    if (kind) {
      target[DIVISION_KIND] = kind;
      this.marked = true;
    } else {
      delete target[DIVISION_KIND];
    }
  }

  /** The output columns of a query, after marking the divisions in it. */
  public select(stmt: SelectStmt, outer: Scope | undefined, outerCtes: Ctes): Column[] {
    const known = this.outputs.get(stmt);
    if (known) return known;
    const ctes = this.withClause(stmt, outer, outerCtes);

    let output: Column[];
    let scope: Scope = { relations: [], parent: outer };
    if (stmt.larg && stmt.rarg) {
      const left = this.select(stmt.larg, outer, ctes);
      const right = this.select(stmt.rarg, outer, ctes);
      output = left.map((c, i) => ({ name: c.name, type: commonType([c.type, right[i]?.type]) }));
      scope = { relations: [{ alias: "", columns: output }], parent: outer };
    } else if (stmt.valuesLists?.length) {
      this.visit(stmt.valuesLists, scope, ctes);
      const rows = stmt.valuesLists.map((row) => ("List" in row ? (row.List?.items ?? []) : []));
      output = (rows[0] ?? []).map((_, i) => ({
        name: `column${i + 1}`,
        type: commonType(rows.map((row) => this.typeOf(row[i], scope, ctes))),
      }));
    } else {
      for (const item of stmt.fromClause ?? []) this.fromItem(item, scope, ctes);
      output = this.targets(stmt, scope, ctes);
    }
    this.outputs.set(stmt, output);

    this.visit(
      [
        stmt.targetList, stmt.whereClause, stmt.groupClause, stmt.havingClause,
        stmt.windowClause, stmt.distinctClause, stmt.sortClause, stmt.limitCount, stmt.limitOffset,
      ],
      scope,
      ctes
    );
    return output;
  }

  private withClause(stmt: SelectStmt, outer: Scope | undefined, outerCtes: Ctes): Ctes {
    if (!stmt.withClause?.ctes?.length) return outerCtes;
    const ctes = new Map(outerCtes);
    for (const item of stmt.withClause.ctes) {
      const cte = "CommonTableExpr" in item ? item.CommonTableExpr : undefined;
      const query = cte?.ctequery && "SelectStmt" in cte.ctequery ? cte.ctequery.SelectStmt : null;
      if (!cte?.ctename || !query) continue;
      const names = extractStringList(cte.aliascolnames);
      const name = cte.ctename.toLowerCase();
      if (stmt.withClause.recursive && query.larg) {
        // A query that reads itself has the column types of its first arm.
        const inner = this.withClause(query, outer, ctes);
        const own = renamed(this.select(query.larg, outer, inner), names);
        ctes.set(name, own);
        this.select(query, outer, ctes);
        if (this.ctesRead.has(own)) continue;
      }
      ctes.set(name, renamed(this.select(query, outer, ctes), names));
    }
    return ctes;
  }

  private fromItem(item: Node, scope: Scope, ctes: Ctes): void {
    if ("JoinExpr" in item && item.JoinExpr) {
      this.join(item.JoinExpr, scope, ctes);
    } else if ("RangeVar" in item && item.RangeVar) {
      const { relname = "", schemaname, alias } = item.RangeVar;
      const cte = schemaname ? undefined : ctes.get(relname.toLowerCase());
      if (cte) this.ctesRead.add(cte);
      const table = cte
        ? undefined
        : this.options.getRelation(schemaname || this.options.defaultSchema, relname);
      const columns = cte ?? (table ? tableColumns(table) : []);
      scope.relations.push({
        alias: alias?.aliasname ?? relname,
        columns: renamed(columns, extractStringList(alias?.colnames)),
      });
    } else if ("RangeSubselect" in item && item.RangeSubselect) {
      const { subquery, lateral, alias } = item.RangeSubselect;
      if (!subquery || !("SelectStmt" in subquery) || !subquery.SelectStmt) return;
      const columns = this.select(subquery.SelectStmt, lateral ? scope : scope.parent, ctes);
      scope.relations.push({
        alias: alias?.aliasname ?? "",
        columns: renamed(columns, extractStringList(alias?.colnames)),
      });
    } else if ("RangeFunction" in item && item.RangeFunction) {
      const { functions, alias } = item.RangeFunction;
      this.visit(functions, scope, ctes);
      const list = functions?.[0];
      const call = list && "List" in list ? list.List?.items?.[0] : undefined;
      if (!call || !("FuncCall" in call) || !call.FuncCall) return;
      const name = extractQualifiedNameLast(call.FuncCall.funcname).toLowerCase();
      const args = (call.FuncCall.args ?? []).map((arg) => this.typeOf(arg, scope, ctes));
      const type =
        name === "generate_series"
          ? commonType(args)
          : name === "unnest" && typeof args[0] === "object"
            ? args[0].elementType
            : undefined;
      const aliasName = alias?.aliasname ?? name;
      const columnName = extractStringList(alias?.colnames)[0] ?? aliasName;
      scope.relations.push({ alias: aliasName, columns: [{ name: columnName, type }] });
    }
  }

  private join(join: JoinExpr, scope: Scope, ctes: Ctes): void {
    const start = scope.relations.length;
    if (join.larg) this.fromItem(join.larg, scope, ctes);
    const middle = scope.relations.length;
    if (join.rarg) this.fromItem(join.rarg, scope, ctes);
    this.visit(join.quals, scope, ctes);

    const visible = (relations: Relation[]) =>
      relations.flatMap((r) => r.columns).filter((c) => !c.merged);
    const left = visible(scope.relations.slice(start, middle));
    const right = visible(scope.relations.slice(middle));
    const using = join.isNatural
      ? left.map((c) => c.name).filter((name) => right.some((c) => c.name === name))
      : extractStringList(join.usingClause);
    if (using.length > 0) {
      const columns = using.map((name) => {
        const inputs = [findColumn(left, name), findColumn(right, name)];
        for (const input of inputs) if (input) input.merged = true;
        return { name, type: commonType(inputs.map((input) => input?.type)) };
      });
      scope.relations.splice(start, 0, { alias: "", columns });
    }
    if (join.alias?.aliasname) {
      const columns = visible(scope.relations.slice(start));
      scope.relations.splice(start, Infinity, {
        alias: join.alias.aliasname,
        columns: renamed(columns, extractStringList(join.alias.colnames)),
      });
    }
  }

  private targets(stmt: SelectStmt, scope: Scope, ctes: Ctes): Column[] {
    const output: Column[] = [];
    for (const item of stmt.targetList ?? []) {
      const target = "ResTarget" in item ? item.ResTarget : undefined;
      const value = target?.val;
      const fields = value && "ColumnRef" in value ? (value.ColumnRef?.fields ?? []) : [];
      const last = fields[fields.length - 1];
      if (last && "A_Star" in last) {
        const qualifier = extractPgString(fields[fields.length - 2])?.toLowerCase();
        for (const relation of scope.relations) {
          if (qualifier !== undefined && relation.alias.toLowerCase() !== qualifier) continue;
          for (const { name, type, merged } of relation.columns) {
            if (qualifier !== undefined || !merged) output.push({ name, type });
          }
        }
        continue;
      }
      if (!target) continue;
      output.push({ name: inferTargetColumnName(target), type: this.typeOf(value, scope, ctes) });
    }
    return output;
  }

  private typeOf(node: Node | undefined, scope: Scope | undefined, ctes: Ctes): ValueType {
    if (!node) return "untyped";
    if (this.types.has(node)) return this.types.get(node);
    const type = this.findType(node, scope, ctes);
    this.types.set(node, type);
    return type;
  }

  private findType(node: Node, scope: Scope | undefined, ctes: Ctes): ValueType {
    const typeOf = (n: Node | undefined) => this.typeOf(n, scope, ctes);
    if ("A_Const" in node && node.A_Const) return constantType(node.A_Const);
    if ("ParamRef" in node && node.ParamRef) {
      return untypedConstant(this.options.params[(node.ParamRef.number ?? 1) - 1] ?? null);
    }
    if ("ColumnRef" in node && node.ColumnRef) return this.columnType(node.ColumnRef.fields, scope);
    if ("TypeCast" in node && node.TypeCast) {
      const type = typeOfName(extractQualifiedNameLast(node.TypeCast.typeName?.names));
      return node.TypeCast.typeName?.arrayBounds?.length ? { elementType: type } : type;
    }
    if ("A_Expr" in node && node.A_Expr) return this.operatorType(node.A_Expr, typeOf);
    if ("FuncCall" in node && node.FuncCall) return functionType(node.FuncCall, typeOf);
    if ("CaseExpr" in node && node.CaseExpr) {
      const results = (node.CaseExpr.args ?? []).map((when) =>
        "CaseWhen" in when ? when.CaseWhen?.result : undefined
      );
      return commonType([...results, node.CaseExpr.defresult].map(typeOf));
    }
    if ("CoalesceExpr" in node && node.CoalesceExpr) {
      return commonType((node.CoalesceExpr.args ?? []).map(typeOf));
    }
    if ("MinMaxExpr" in node && node.MinMaxExpr) {
      return commonType((node.MinMaxExpr.args ?? []).map(typeOf));
    }
    if ("A_ArrayExpr" in node && node.A_ArrayExpr) {
      return { elementType: commonType((node.A_ArrayExpr.elements ?? []).map(typeOf)) };
    }
    if ("A_Indirection" in node && node.A_Indirection) {
      let type = typeOf(node.A_Indirection.arg);
      for (const step of node.A_Indirection.indirection ?? []) {
        if (typeof type !== "object" || !("A_Indices" in step)) return undefined;
        if (!step.A_Indices?.is_slice) type = type.elementType;
      }
      return type;
    }
    if ("SubLink" in node && node.SubLink) {
      const query = node.SubLink.subselect;
      if (!query || !("SelectStmt" in query) || !query.SelectStmt) return undefined;
      const type = this.select(query.SelectStmt, scope, ctes)[0]?.type;
      if (node.SubLink.subLinkType === "EXPR_SUBLINK") return type;
      return node.SubLink.subLinkType === "ARRAY_SUBLINK" ? { elementType: type } : undefined;
    }
    return undefined;
  }

  private columnType(fields: Node[] | undefined, scope: Scope | undefined): ValueType {
    const name = extractPgString(fields?.[fields.length - 1]);
    if (name === null) return undefined;
    const qualifier = this.anyQualifier
      ? undefined
      : extractPgString(fields?.[fields.length - 2])?.toLowerCase();
    for (let s = scope; s; s = s.parent) {
      const columns = s.relations
        .filter((r) => qualifier === undefined || r.alias.toLowerCase() === qualifier)
        .flatMap((r) => r.columns)
        .filter((c) => qualifier !== undefined || !c.merged);
      const column = findColumn(columns, name);
      if (column) return column.type;
    }
    return undefined;
  }

  private operatorType(expr: A_Expr, typeOf: (n: Node | undefined) => ValueType): ValueType {
    if (expr.kind === "AEXPR_NULLIF") return commonType([typeOf(expr.lexpr), typeOf(expr.rexpr)]);
    if (expr.kind !== "AEXPR_OP") return undefined;
    const op = extractQualifiedNameLast(expr.name);
    if (!expr.lexpr) {
      const type = typeOf(expr.rexpr);
      if (op !== "+" && op !== "-" && op !== "@" && op !== "~") return undefined;
      return type === "untyped" ? "fractional" : type;
    }
    switch (op) {
      case "+":
      case "-":
      case "*":
      case "/":
      case "%":
      case "&":
      case "|":
      case "#":
        return commonType([typeOf(expr.lexpr), typeOf(expr.rexpr)]);
      case "<<":
      case ">>":
        return typeOf(expr.lexpr);
      case "^":
        return "fractional";
      default:
        return undefined;
    }
  }
}

function findColumn(columns: readonly Column[], name: string): Column | undefined {
  const lower = name.toLowerCase();
  return (
    columns.find((c) => c.name === name) ?? columns.find((c) => c.name.toLowerCase() === lower)
  );
}

function functionType(call: FuncCall, typeOf: (n: Node | undefined) => ValueType): ValueType {
  const name = extractQualifiedNameLast(call.funcname).toLowerCase();
  if (INT4_FUNCTIONS.has(name)) return "integer";
  if (INT8_FUNCTIONS.has(name)) return "int8";
  if (FRACTIONAL_FUNCTIONS.has(name)) return "fractional";
  const args = call.args ?? [];
  switch (name) {
    case "abs": {
      const type = typeOf(args[0]);
      return type === "untyped" ? "fractional" : type;
    }
    case "sum": {
      const type = typeOf(args[0]);
      if (type === "integer") return "int8";
      return type === "int8" ? "fractional" : type;
    }
    case "min":
    case "max":
    case "first_value":
    case "last_value":
    case "nth_value":
    case "bit_and":
    case "bit_or":
    case "bit_xor":
      return typeOf(args[0]);
    case "lag":
    case "lead":
      return commonType([typeOf(args[0]), typeOf(args[2])]);
    case "mod":
    case "nullif":
    case "coalesce":
      return commonType(args.map(typeOf));
    case "array_agg":
      return { elementType: typeOf(args[0]) };
    default:
      return undefined;
  }
}
