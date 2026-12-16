/**
 * Recursive-descent SQL WHERE clause AST parser following PostgreSQL operator precedence,
 * including `IN (SELECT ...)` / `NOT IN (SELECT ...)` subqueries and `(a, b)` row tuples.
 */

import { SqlSyntaxError, tokenizeWhereClause, type Token } from "./lexer.ts";
import { NUMERIC_MAX_INPUT_EXPONENT, numericExponentOutOfRange } from "./numeric.ts";

/** Scalar functions the evaluator implements (see `evalExpr` "call" in evaluator.ts). */
export const SUPPORTED_WHERE_FUNCTIONS: ReadonlySet<string> = new Set([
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

export interface SubquerySpec {
  columns: string[];
  /** True when a SELECT target carries a cast, so the keys are not in the column's own type. */
  hasCasts?: boolean;
  /**
   * Cast target of each SELECT target (`SELECT r::float8` gives "float8", an array cast ends in
   * "[]"), undefined for a plain column. Only present when `hasCasts` is.
   */
  columnCasts?: (string | undefined)[];
  /**
   * Postgres type name of each selected column (undefined for arrays and unknown columns),
   * filled in by the shape once the dependency's relation is known. The evaluator needs it to
   * test membership the way `expr = column` is resolved for the two types.
   */
  columnTypes?: (string | undefined)[];
  schema?: string;
  table: string;
  alias?: string;
  whereSql?: string;
  whereAst?: WhereAst;
}

export type WhereAst =
  | {
      kind: "literal";
      value: string | number | bigint | boolean | null;
      /**
       * Source text of a numeric-typed constant (`1.50`, `1e3`, or an integer too large for
       * int8). Postgres types these as `numeric`, so the evaluator does exact decimal math.
       */
      numericText?: string;
    }
  | { kind: "param"; index: number }
  | {
      /**
       * Never produced by the parser. A constant that Postgres has converted to its canonical
       * text for `type` (see constants.ts): a string, or for `isArray` an array of strings and
       * nulls. `enumType` is a `PgEnumType` when `type` is "enum".
       */
      kind: "const";
      value: unknown;
      type: import("./typing.ts").SqlType;
      isArray: boolean;
      enumType?: import("./typing.ts").PgEnumType;
    }
  | { kind: "column"; name: string; qualifier?: string }
  | { kind: "row_tuple"; elements: WhereAst[] }
  | { kind: "array"; elements: WhereAst[] }
  | { kind: "unary"; op: "NOT" | "+" | "-"; expr: WhereAst }
  | {
      kind: "binary";
      op:
        | "AND"
        | "OR"
        | "="
        | "!="
        | "<"
        | "<="
        | ">"
        | ">="
        | "||"
        | "+"
        | "-"
        | "*"
        | "/"
        | "%"
        | "@>"
        | "<@"
        | "&&";
      left: WhereAst;
      right: WhereAst;
    }
  | {
      kind: "is";
      expr: WhereAst;
      not: boolean;
      target: "NULL" | "TRUE" | "FALSE" | "UNKNOWN";
    }
  | {
      kind: "is_distinct";
      left: WhereAst;
      right: WhereAst;
      not: boolean; // true = IS NOT DISTINCT FROM, false = IS DISTINCT FROM
    }
  | {
      kind: "in";
      expr: WhereAst;
      list: WhereAst[];
      not: boolean;
    }
  | {
      kind: "in_subquery";
      expr: WhereAst;
      subquery: SubquerySpec;
      not: boolean;
      dependencyIndex: number;
    }
  | {
      kind: "between";
      expr: WhereAst;
      low: WhereAst;
      high: WhereAst;
      not: boolean;
      /** BETWEEN SYMMETRIC: the bounds are accepted in either order. */
      symmetric?: boolean;
    }
  | {
      kind: "like";
      expr: WhereAst;
      pattern: WhereAst;
      caseInsensitive: boolean;
      not: boolean;
    }
  | {
      kind: "quantified";
      op: "=" | "!=" | "<" | "<=" | ">" | ">=";
      quantifier: "ANY" | "ALL";
      left: WhereAst;
      right: WhereAst;
    }
  | {
      kind: "cast";
      expr: WhereAst;
      targetType: string;
      isArray: boolean;
    }
  | {
      kind: "call";
      fnName: string;
      args: WhereAst[];
    };

const MAX_PARSE_DEPTH = 64;
const MAX_SUBQUERY_DEPTH = 8;

/**
 * Maximum height of a parsed expression tree across all constructs.
 *
 * `MAX_PARSE_DEPTH` only limits recursive constructs (`(`, `NOT`, unary signs, function args).
 * Left-associative and postfix constructs (`a OR b OR ...`, `x + 1 + 1 ...`, `x::int::int ...`,
 * `x IS NULL IS NULL ...`) are parsed in loops without parser recursion, yet downstream AST
 * walkers recurse once per tree level and would overflow the stack around ~1,100–1,400 levels.
 */
const MAX_AST_DEPTH = 512;

function pushAstChildren(node: WhereAst, out: WhereAst[]): void {
  switch (node.kind) {
    case "literal":
    case "param":
    case "const":
    case "column":
      return;
    case "row_tuple":
    case "array":
      for (const el of node.elements) out.push(el);
      return;
    case "unary":
    case "is":
    case "cast":
      out.push(node.expr);
      return;
    case "binary":
    case "is_distinct":
    case "quantified":
      out.push(node.left, node.right);
      return;
    case "in":
      out.push(node.expr);
      for (const item of node.list) out.push(item);
      return;
    case "in_subquery":
      out.push(node.expr);
      if (node.subquery.whereAst) out.push(node.subquery.whereAst);
      return;
    case "between":
      out.push(node.expr, node.low, node.high);
      return;
    case "like":
      out.push(node.expr, node.pattern);
      return;
    case "call":
      for (const arg of node.args) out.push(arg);
      return;
    default: {
      const _exhaustive: never = node;
      return _exhaustive;
    }
  }
}

/** Every `$n` parameter number the expression refers to, including inside subqueries. */
export function referencedParamIndexes(root: WhereAst): Set<number> {
  const out = new Set<number>();
  const stack: WhereAst[] = [root];
  while (stack.length > 0) {
    const node = stack.pop()!;
    if (node.kind === "param") out.add(node.index);
    else pushAstChildren(node, stack);
  }
  return out;
}

function assertAstDepthWithinLimit(root: WhereAst): void {
  let level: WhereAst[] = [root];
  let depth = 0;
  while (level.length > 0) {
    if (++depth > MAX_AST_DEPTH) {
      throw new SqlSyntaxError(
        `expression nesting exceeds maximum depth of ${MAX_AST_DEPTH}`,
        0
      );
    }
    const next: WhereAst[] = [];
    for (const node of level) pushAstChildren(node, next);
    level = next;
  }
}

class Parser {
  private readonly rawSql: string;
  private readonly tokens: Token[];
  private pos = 0;
  private depth = 0;
  private subqueryDepth = 0;
  public subqueries: SubquerySpec[] = [];

  constructor(rawSql: string, tokens: Token[]) {
    this.rawSql = rawSql;
    this.tokens = tokens;
  }

  private peek(offset = 0): Token {
    return (
      this.tokens[this.pos + offset] ??
      this.tokens[this.tokens.length - 1]!
    );
  }

  private consume(): Token {
    const tok = this.peek();
    if (tok.type !== "EOF") this.pos++;
    return tok;
  }

  private matchKeyword(kw: string): boolean {
    const tok = this.peek();
    if (tok.type === "KEYWORD" && tok.value === kw) {
      this.pos++;
      return true;
    }
    return false;
  }

  private expectKeyword(kw: string): Token {
    const tok = this.peek();
    if (tok.type !== "KEYWORD" || tok.value !== kw) {
      throw new SqlSyntaxError(
        tok.type === "EOF"
          ? "syntax error at end of input"
          : `syntax error at or near "${tok.value}"`,
        tok.position
      );
    }
    this.pos++;
    return tok;
  }

  private expect(type: Token["type"]): Token {
    const tok = this.peek();
    if (tok.type !== type) {
      throw new SqlSyntaxError(
        tok.type === "EOF"
          ? "syntax error at end of input"
          : `syntax error at or near "${tok.value}"`,
        tok.position
      );
    }
    this.pos++;
    return tok;
  }

  parseRoot(): WhereAst {
    const expr = this.parseOr();
    const trailing = this.peek();
    if (trailing.type !== "EOF") {
      throw new SqlSyntaxError(
        `syntax error at or near "${trailing.value}"`,
        trailing.position
      );
    }
    assertAstDepthWithinLimit(expr);
    return expr;
  }

  private withDepth<T>(fn: () => T): T {
    if (++this.depth > MAX_PARSE_DEPTH) {
      throw new SqlSyntaxError(
        `expression nesting exceeds maximum depth of ${MAX_PARSE_DEPTH}`,
        this.peek().position
      );
    }
    try {
      return fn();
    } finally {
      this.depth--;
    }
  }

  private parseOr(): WhereAst {
    return this.withDepth(() => {
      let left = this.parseAnd();
      while (this.matchKeyword("OR")) {
        const right = this.parseAnd();
        left = { kind: "binary", op: "OR", left, right };
      }
      return left;
    });
  }

  private parseAnd(): WhereAst {
    let left = this.parseNot();
    while (this.matchKeyword("AND")) {
      const right = this.parseNot();
      left = { kind: "binary", op: "AND", left, right };
    }
    return left;
  }

  private parseNot(): WhereAst {
    if (this.matchKeyword("NOT")) {
      return this.withDepth(() => ({
        kind: "unary",
        op: "NOT",
        expr: this.parseNot(),
      }));
    }
    return this.parsePredicate();
  }

  private parsePredicate(): WhereAst {
    let left = this.parseConcat();

    while (true) {
      // IS [NOT] (NULL | TRUE | FALSE | UNKNOWN | DISTINCT FROM expr)
      if (this.matchKeyword("IS")) {
        const not = this.matchKeyword("NOT");
        if (this.matchKeyword("DISTINCT")) {
          this.expectKeyword("FROM");
          const right = this.parseConcat();
          left = { kind: "is_distinct", left, right, not };
          continue;
        }
        const tok = this.peek();
        if (
          tok.type === "KEYWORD" &&
          (tok.value === "NULL" ||
            tok.value === "TRUE" ||
            tok.value === "FALSE" ||
            tok.value === "UNKNOWN")
        ) {
          this.consume();
          left = {
            kind: "is",
            expr: left,
            not,
            target: tok.value as "NULL" | "TRUE" | "FALSE" | "UNKNOWN",
          };
          continue;
        }
        throw new SqlSyntaxError(
          `syntax error at or near "${tok.value || "end of input"}"`,
          tok.position
        );
      }

      // Optional NOT before IN / BETWEEN / LIKE / ILIKE
      const savedPos = this.pos;
      const hasNot = this.matchKeyword("NOT");

      if (this.matchKeyword("IN")) {
        this.expect("LPAREN");
        if (this.peek().type === "KEYWORD" && this.peek().value === "SELECT") {
          const subquery = this.parseSubquerySelect();
          this.expect("RPAREN");
          const dependencyIndex = this.subqueries.length;
          this.subqueries.push(subquery);
          left = {
            kind: "in_subquery",
            expr: left,
            subquery,
            not: hasNot,
            dependencyIndex,
          };
          continue;
        }

        const list: WhereAst[] = [];
        if (this.peek().type !== "RPAREN") {
          list.push(this.parseOr());
          while (this.peek().type === "COMMA") {
            this.consume();
            list.push(this.parseOr());
          }
        }
        this.expect("RPAREN");
        left = { kind: "in", expr: left, list, not: hasNot };
        continue;
      }

      if (this.matchKeyword("BETWEEN")) {
        // BETWEEN [ASYMMETRIC | SYMMETRIC]: the symmetric form accepts the bounds in either
        // order, x BETWEEN SYMMETRIC a AND b = (x BETWEEN a AND b) OR (x BETWEEN b AND a).
        // It stays one node: writing it out as that OR would put x, a and b in the tree twice,
        // and nesting it n deep would make every walk of the tree visit 2^n nodes.
        const modifier = this.peek();
        const modifierName =
          modifier.type === "IDENT" || modifier.type === "KEYWORD" ? modifier.value.toUpperCase() : "";
        const symmetric = modifierName === "SYMMETRIC";
        if (symmetric || modifierName === "ASYMMETRIC") this.consume();
        const low = this.parseConcat();
        this.expectKeyword("AND");
        const high = this.parseConcat();
        left = symmetric
          ? { kind: "between", expr: left, low, high, not: hasNot, symmetric: true }
          : { kind: "between", expr: left, low, high, not: hasNot };
        continue;
      }

      if (this.matchKeyword("LIKE") || this.matchKeyword("ILIKE")) {
        const kw = this.tokens[this.pos - 1]!.value;
        const pattern = this.parseConcat();
        left = {
          kind: "like",
          expr: left,
          pattern,
          caseInsensitive: kw === "ILIKE",
          not: hasNot,
        };
        continue;
      }

      if (hasNot) {
        this.pos = savedPos;
      }

      // Comparison operators `=`, `!=`, `<`, `<=`, `>`, `>=`, `@>`, `<@`, `&&`
      const tok = this.peek();
      if (
        tok.type === "OP" &&
        (tok.value === "=" ||
          tok.value === "!=" ||
          tok.value === "<" ||
          tok.value === "<=" ||
          tok.value === ">" ||
          tok.value === ">=" ||
          tok.value === "@>" ||
          tok.value === "<@" ||
          tok.value === "&&")
      ) {
        this.consume();
        const op = tok.value as
          | "="
          | "!="
          | "<"
          | "<="
          | ">"
          | ">="
          | "@>"
          | "<@"
          | "&&";

        if (
          op !== "@>" &&
          op !== "<@" &&
          op !== "&&" &&
          this.peek().type === "KEYWORD" &&
          (this.peek().value === "ANY" ||
            this.peek().value === "SOME" ||
            this.peek().value === "ALL")
        ) {
          const qTok = this.consume();
          this.expect("LPAREN");
          const right = this.parseOr();
          this.expect("RPAREN");
          left = {
            kind: "quantified",
            op,
            quantifier: qTok.value === "ALL" ? "ALL" : "ANY",
            left,
            right,
          };
          continue;
        }

        const right = this.parseConcat();
        left = { kind: "binary", op, left, right };
        continue;
      }

      break;
    }

    return left;
  }

  private parseSubquerySelect(): SubquerySpec {
    this.expectKeyword("SELECT");
    // Optional DISTINCT
    this.matchKeyword("DISTINCT");

    // Parse 1+ target columns (`col` or `tbl.col`, optional `::cast`)
    let selectTargets: WhereAst[];
    if (this.peek().type === "LPAREN") {
      const firstTarget = this.parseOr();
      if (firstTarget.kind === "row_tuple") {
        selectTargets = firstTarget.elements;
      } else {
        selectTargets = [firstTarget];
      }
    } else {
      selectTargets = [this.parsePostfix()];
      while (this.peek().type === "COMMA") {
        this.consume();
        selectTargets.push(this.parsePostfix());
      }
    }

    const columns = selectTargets.map((target) => {
      const unwrapped = target.kind === "cast" ? target.expr : target;
      if (unwrapped.kind !== "column") {
        throw new SqlSyntaxError(
          "Subquery SELECT list must reference columns",
          this.peek().position
        );
      }
      return unwrapped.name;
    });

    this.expectKeyword("FROM");

    const firstIdent = this.expectIdentName();
    let schema: string | undefined;
    let table = firstIdent;
    if (this.peek().type === "DOT") {
      this.consume();
      schema = firstIdent;
      table = this.expectIdentName();
    }

    let alias: string | undefined;
    if (this.matchKeyword("AS")) {
      alias = this.expectIdentName();
    } else if (
      this.peek().type === "IDENT" ||
      this.peek().type === "QUOTED_IDENT"
    ) {
      alias = this.consume().value;
    }

    let whereSql: string | undefined;
    let whereAst: WhereAst | undefined;

    if (this.matchKeyword("WHERE")) {
      if (++this.subqueryDepth > MAX_SUBQUERY_DEPTH) {
        throw new SqlSyntaxError(
          `subquery nesting exceeds maximum depth of ${MAX_SUBQUERY_DEPTH}`,
          this.peek().position
        );
      }
      const exprStart = this.peek().position;
      const savedSubqueries = this.subqueries;
      this.subqueries = [];
      try {
        whereAst = this.parseOr();
        const exprEnd = this.peek().position;
        whereSql = this.rawSql.slice(exprStart, exprEnd).trim();
      } finally {
        this.subqueries = savedSubqueries;
        this.subqueryDepth--;
      }
    }

    return {
      columns,
      ...(selectTargets.some((target) => target.kind === "cast")
        ? {
            hasCasts: true,
            columnCasts: selectTargets.map((target) =>
              target.kind === "cast" ? `${target.targetType}${target.isArray ? "[]" : ""}` : undefined
            ),
          }
        : {}),
      schema,
      table,
      alias,
      whereSql,
      whereAst,
    };
  }

  private expectIdentName(): string {
    const tok = this.peek();
    if (tok.type === "IDENT" || tok.type === "QUOTED_IDENT") {
      this.consume();
      return tok.value;
    }
    throw new SqlSyntaxError(
      `syntax error at or near "${tok.value || "end of input"}"`,
      tok.position
    );
  }

  private parseConcat(): WhereAst {
    let left = this.parseAdditive();
    while (this.peek().type === "OP" && this.peek().value === "||") {
      this.consume();
      const right = this.parseAdditive();
      left = { kind: "binary", op: "||", left, right };
    }
    return left;
  }

  private parseAdditive(): WhereAst {
    let left = this.parseMultiplicative();
    while (
      this.peek().type === "OP" &&
      (this.peek().value === "+" || this.peek().value === "-")
    ) {
      const op = this.consume().value as "+" | "-";
      const right = this.parseMultiplicative();
      left = { kind: "binary", op, left, right };
    }
    return left;
  }

  private parseMultiplicative(): WhereAst {
    let left = this.parseUnary();
    while (
      this.peek().type === "OP" &&
      (this.peek().value === "*" ||
        this.peek().value === "/" ||
        this.peek().value === "%")
    ) {
      const op = this.consume().value as "*" | "/" | "%";
      const right = this.parseUnary();
      left = { kind: "binary", op, left, right };
    }
    return left;
  }

  private parseUnary(): WhereAst {
    const tok = this.peek();
    if (tok.type === "OP" && (tok.value === "+" || tok.value === "-")) {
      this.consume();
      return this.withDepth((): WhereAst => {
        const expr = this.parseUnary();
        // Postgres folds a minus sign into a numeric constant before typing it, so
        // -9223372036854775808 is an int8, although 9223372036854775808 alone is numeric.
        if (
          tok.value === "-" &&
          expr.kind === "literal" &&
          expr.value === 9223372036854775808n &&
          expr.numericText !== undefined
        ) {
          return { kind: "literal", value: -9223372036854775808n };
        }
        return { kind: "unary", op: tok.value as "+" | "-", expr };
      });
    }
    return this.parsePostfix();
  }

  private parsePostfix(): WhereAst {
    let expr = this.parsePrimary();
    while (this.peek().type === "CAST") {
      this.consume();
      const typeTok = this.peek();
      if (
        typeTok.type !== "IDENT" &&
        typeTok.type !== "QUOTED_IDENT" &&
        typeTok.type !== "KEYWORD"
      ) {
        throw new SqlSyntaxError(
          `syntax error at or near "${typeTok.value || "end of input"}"`,
          typeTok.position
        );
      }
      this.consume();
      const targetType = typeTok.value.toLowerCase();
      if (this.peek().type === "LPAREN") {
        this.consume();
        while (this.peek().type !== "RPAREN" && this.peek().type !== "EOF") {
          this.consume();
        }
        this.expect("RPAREN");
      }
      let isArray = false;
      while (this.peek().type === "LBRACKET") {
        this.consume();
        this.expect("RBRACKET");
        isArray = true;
      }
      expr = { kind: "cast", expr, targetType, isArray };
    }
    return expr;
  }

  private parsePrimary(): WhereAst {
    const tok = this.peek();

    if (tok.type === "LPAREN") {
      this.consume();
      const first = this.parseOr();
      if (this.peek().type === "COMMA") {
        const elements: WhereAst[] = [first];
        while (this.peek().type === "COMMA") {
          this.consume();
          elements.push(this.parseOr());
        }
        this.expect("RPAREN");
        return { kind: "row_tuple", elements };
      }
      this.expect("RPAREN");
      return first;
    }

    if (tok.type === "STRING") {
      this.consume();
      return { kind: "literal", value: tok.value };
    }

    if (tok.type === "NUMBER") {
      this.consume();
      if (/^\d+$/.test(tok.value)) {
        const asNum = Number(tok.value);
        if (Number.isSafeInteger(asNum)) {
          return { kind: "literal", value: asNum };
        }
        const big = BigInt(tok.value);
        return big <= 9223372036854775807n
          ? { kind: "literal", value: big }
          : { kind: "literal", value: big, numericText: tok.value };
      }
      if (numericExponentOutOfRange(tok.value)) {
        throw new SqlSyntaxError(
          `numeric constant "${tok.value.slice(0, 40)}" is out of range: where clauses support exponents up to ${NUMERIC_MAX_INPUT_EXPONENT}`,
          tok.position
        );
      }
      return { kind: "literal", value: Number(tok.value), numericText: tok.value };
    }

    if (tok.type === "PARAM") {
      this.consume();
      return { kind: "param", index: Number(tok.value) };
    }

    if (tok.type === "KEYWORD") {
      if (tok.value === "NULL") {
        this.consume();
        return { kind: "literal", value: null };
      }
      if (tok.value === "TRUE") {
        this.consume();
        return { kind: "literal", value: true };
      }
      if (tok.value === "FALSE") {
        this.consume();
        return { kind: "literal", value: false };
      }
      if (tok.value === "ARRAY") {
        this.consume();
        this.expect("LBRACKET");
        const elements: WhereAst[] = [];
        if (this.peek().type !== "RBRACKET") {
          elements.push(this.parseOr());
          while (this.peek().type === "COMMA") {
            this.consume();
            elements.push(this.parseOr());
          }
        }
        this.expect("RBRACKET");
        return { kind: "array", elements };
      }
      if (
        (tok.value === "LIKE" || tok.value === "ILIKE") &&
        this.peek(1).type === "LPAREN"
      ) {
        this.consume();
        this.consume(); // LPAREN
        const args: WhereAst[] = [];
        if (this.peek().type !== "RPAREN") {
          args.push(this.parseOr());
          while (this.peek().type === "COMMA") {
            this.consume();
            args.push(this.parseOr());
          }
        }
        this.expect("RPAREN");
        return { kind: "call", fnName: tok.value, args };
      }
    }

    if (tok.type === "IDENT" || tok.type === "QUOTED_IDENT") {
      this.consume();

      if (tok.type === "IDENT" && this.peek().type === "STRING") {
        const strTok = this.consume();
        return {
          kind: "cast",
          expr: { kind: "literal", value: strTok.value },
          targetType: tok.value.toLowerCase(),
          isArray: false,
        };
      }

      if (tok.type === "IDENT" && this.peek().type === "LPAREN") {
        this.consume();
        const args: WhereAst[] = [];
        if (this.peek().type !== "RPAREN") {
          args.push(this.parseOr());
          while (this.peek().type === "COMMA") {
            this.consume();
            args.push(this.parseOr());
          }
        }
        this.expect("RPAREN");
        const fnName = tok.value.toUpperCase();
        // Reject unknown functions here, as a 400. Postgres would happily run them for the
        // initial snapshot, and the evaluator would then throw on every row/WAL change.
        if (!SUPPORTED_WHERE_FUNCTIONS.has(fnName)) {
          throw new SqlSyntaxError(
            `Unknown or unsupported function ${tok.value}/${args.length}`,
            tok.position
          );
        }
        return { kind: "call", fnName, args };
      }

      const parts = [tok.value];
      while (this.peek().type === "DOT") {
        this.consume();
        const nextPart = this.peek();
        if (nextPart.type !== "IDENT" && nextPart.type !== "QUOTED_IDENT") {
          throw new SqlSyntaxError(
            `syntax error at or near "${nextPart.value || "end of input"}"`,
            nextPart.position
          );
        }
        this.consume();
        parts.push(nextPart.value);
      }

      if (parts.length === 1) {
        return { kind: "column", name: parts[0]! };
      }
      return {
        kind: "column",
        qualifier: parts.slice(0, -1).join("."),
        name: parts[parts.length - 1]!,
      };
    }

    throw new SqlSyntaxError(
      tok.type === "EOF"
        ? "syntax error at end of input"
        : `syntax error at or near "${tok.value}"`,
      tok.position
    );
  }
}

export function parseWhereClauseWithSubqueries(whereSql: string): {
  ast: WhereAst;
  subqueries: SubquerySpec[];
} {
  const tokens = tokenizeWhereClause(whereSql);
  const parser = new Parser(whereSql, tokens);
  const ast = parser.parseRoot();
  return { ast, subqueries: parser.subqueries };
}

export function parseWhereClause(whereSql: string): WhereAst {
  return parseWhereClauseWithSubqueries(whereSql).ast;
}

/**
 * Writes the schema in front of every table that a subquery names without one, so Postgres
 * reads the same table the server follows for later changes (#133). The server's rule (see
 * `sub.schema ?? def.schema` in the shape manager) is that a subquery's table without a schema
 * is in the schema of the enclosing query's table: `defaultSchema` for the outermost subqueries,
 * the schema of the enclosing subquery's table for nested ones. Postgres would look the name
 * up on the connection's search path instead. Everything else in the text is left as written.
 */
export function qualifySubqueryTables(whereSql: string, defaultSchema: string): string {
  let tokens: Token[];
  try {
    tokens = tokenizeWhereClause(whereSql);
  } catch {
    // Already parsed once by the shape; text the lexer refuses never reaches Postgres anyway.
    return whereSql;
  }
  const frames: Array<{ depth: number; schema?: string; fromDone: boolean }> = [];
  const edits: Array<{ at: number; text: string }> = [];
  let depth = 0;
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;
    if (tok.type === "LPAREN") {
      depth++;
      const next = tokens[i + 1];
      if (next?.type === "KEYWORD" && next.value === "SELECT") {
        frames.push({ depth, fromDone: false });
      }
      continue;
    }
    if (tok.type === "RPAREN") {
      if (frames.length > 0 && frames[frames.length - 1]!.depth === depth) frames.pop();
      depth--;
      continue;
    }
    const frame = frames[frames.length - 1];
    if (
      !frame ||
      frame.fromDone ||
      depth !== frame.depth ||
      tok.type !== "KEYWORD" ||
      tok.value !== "FROM"
    ) {
      continue;
    }
    // The first FROM at the subquery's own level names its table (a later one is
    // `IS DISTINCT FROM`; `EXTRACT(x FROM y)` sits inside deeper parentheses).
    frame.fromDone = true;
    const name = tokens[i + 1];
    if (!name || (name.type !== "IDENT" && name.type !== "QUOTED_IDENT")) continue;
    const dot = tokens[i + 2];
    const qualifiedTable = tokens[i + 3];
    if (
      dot?.type === "DOT" &&
      (qualifiedTable?.type === "IDENT" || qualifiedTable?.type === "QUOTED_IDENT")
    ) {
      frame.schema = name.value;
      continue;
    }
    const parent = frames.length > 1 ? frames[frames.length - 2]!.schema : undefined;
    frame.schema = parent ?? defaultSchema;
    edits.push({ at: name.position, text: `"${frame.schema.replace(/"/g, '""')}".` });
  }
  if (edits.length === 0) return whereSql;
  let out = whereSql;
  for (let k = edits.length - 1; k >= 0; k--) {
    const { at, text } = edits[k]!;
    out = out.slice(0, at) + text + out.slice(at);
  }
  return out;
}
