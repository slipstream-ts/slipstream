/**
 * Parser for the restricted `SELECT ... FROM ... JOIN ...` statements accepted by join shapes.
 *
 * It reuses the WHERE lexer and expression parser, so `ON` and `WHERE` conditions accept exactly
 * the expression grammar that ordinary shapes accept. This file only produces a syntactic tree.
 * Names are resolved against the Postgres catalog in `plan.ts`.
 *
 *   SELECT select_item [, ...]
 *   FROM table [[AS] alias]
 *     { [INNER] JOIN | LEFT [OUTER] JOIN } table [[AS] alias] ON condition
 *     [...]
 *   [WHERE condition]
 *
 *   select_item := * | alias.* | [alias.]column [[AS] output_name]
 */

import { SqlSyntaxError, tokenizeWhereClause, type Token } from "../where/lexer.ts";
import { parseWhereClause, type WhereAst } from "../where/parser.ts";

/** A query the join engine cannot accept. Reported to the client as a 400 on the `query` field. */
export class JoinQueryError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "JoinQueryError";
  }
}

export interface JoinTableRef {
  schema?: string;
  table: string;
  /** Name the table is visible under: the explicit alias, or the table name. */
  alias: string;
}

export type JoinSelectItem =
  | { kind: "star"; qualifier?: string }
  | { kind: "column"; qualifier?: string; column: string; as?: string };

export interface JoinClauseAst {
  type: "inner" | "left";
  ref: JoinTableRef;
  on: WhereAst;
}

export interface JoinQueryAst {
  select: JoinSelectItem[];
  from: JoinTableRef;
  joins: JoinClauseAst[];
  where?: WhereAst;
}

/** Unquoted words that end a table reference or a condition. All are reserved in Postgres. */
const CLAUSE_WORDS = new Set([
  "join",
  "inner",
  "left",
  "right",
  "full",
  "cross",
  "natural",
  "on",
  "using",
  "group",
  "having",
  "order",
  "limit",
  "offset",
  "fetch",
  "for",
  "union",
  "intersect",
  "except",
  "window",
  "lateral",
]);

const UNSUPPORTED_AFTER_WHERE: Record<string, string> = {
  group: "GROUP BY",
  having: "HAVING",
  order: "ORDER BY",
  limit: "LIMIT",
  offset: "OFFSET",
  fetch: "FETCH",
  for: "FOR UPDATE/SHARE",
  union: "UNION",
  intersect: "INTERSECT",
  except: "EXCEPT",
  window: "WINDOW",
};

const MAX_QUERY_LENGTH = 16_384;
const MAX_JOINED_TABLES = 8;

function isIdentLike(tok: Token): boolean {
  return tok.type === "IDENT" || tok.type === "QUOTED_IDENT";
}

function isWord(tok: Token, word: string): boolean {
  return tok.type === "IDENT" && tok.value === word;
}

function describe(tok: Token): string {
  return tok.type === "EOF" ? "end of input" : `"${tok.value}"`;
}

class StatementParser {
  private readonly sql: string;
  private readonly tokens: Token[];
  private pos = 0;

  constructor(sql: string, tokens: Token[]) {
    this.sql = sql;
    this.tokens = tokens;
  }

  private peek(offset = 0): Token {
    return this.tokens[this.pos + offset] ?? this.tokens[this.tokens.length - 1]!;
  }

  private next(): Token {
    const tok = this.peek();
    if (tok.type !== "EOF") this.pos++;
    return tok;
  }

  private fail(message: string, tok: Token = this.peek()): never {
    throw new JoinQueryError(`${message} (at position ${tok.position + 1})`);
  }

  parse(): JoinQueryAst {
    const first = this.next();
    if (first.type !== "KEYWORD" || first.value !== "SELECT") {
      this.fail("A join query must start with SELECT", first);
    }
    if (this.peek().type === "KEYWORD" && this.peek().value === "DISTINCT") {
      this.fail("SELECT DISTINCT is not supported in join queries");
    }
    if (this.peek().type === "KEYWORD" && this.peek().value === "ALL") {
      this.fail("SELECT ALL is not supported in join queries");
    }

    const select = this.parseSelectList();

    const fromTok = this.next();
    if (fromTok.type !== "KEYWORD" || fromTok.value !== "FROM") {
      this.fail(`Expected FROM but found ${describe(fromTok)}`, fromTok);
    }
    const from = this.parseTableRef();

    const joins: JoinClauseAst[] = [];
    for (;;) {
      const type = this.parseJoinKeyword();
      if (!type) break;
      const ref = this.parseTableRef();
      const onTok = this.peek();
      if (isWord(onTok, "using")) {
        this.fail("JOIN ... USING is not supported. Write the condition with ON");
      }
      if (!isWord(onTok, "on")) {
        this.fail(`Expected ON after the joined table but found ${describe(onTok)}`);
      }
      this.next();
      const on = this.parseCondition("ON");
      joins.push({ type, ref, on });
      if (joins.length + 1 > MAX_JOINED_TABLES) {
        this.fail(`A join query can use at most ${MAX_JOINED_TABLES} tables`);
      }
    }

    let where: WhereAst | undefined;
    if (this.peek().type === "KEYWORD" && this.peek().value === "WHERE") {
      this.next();
      where = this.parseCondition("WHERE");
    }

    const trailing = this.peek();
    if (trailing.type !== "EOF") {
      const unsupported =
        trailing.type === "IDENT" ? UNSUPPORTED_AFTER_WHERE[trailing.value] : undefined;
      if (unsupported) {
        this.fail(`${unsupported} is not supported in join queries`);
      }
      if (trailing.type === "COMMA") {
        this.fail(
          "Comma-separated tables in FROM are not supported. Use JOIN ... ON instead"
        );
      }
      this.fail(`Unexpected ${describe(trailing)}`);
    }

    return { select, from, joins, where };
  }

  private parseSelectList(): JoinSelectItem[] {
    const items: JoinSelectItem[] = [];
    for (;;) {
      items.push(this.parseSelectItem());
      if (this.peek().type === "COMMA") {
        this.next();
        continue;
      }
      break;
    }
    return items;
  }

  private parseSelectItem(): JoinSelectItem {
    const tok = this.peek();
    if (tok.type === "OP" && tok.value === "*") {
      this.next();
      return { kind: "star" };
    }
    if (!isIdentLike(tok)) {
      this.fail(
        `Only plain columns can be selected in a join query (found ${describe(tok)}). ` +
          `Expressions, functions and aggregates in the select list are not supported`
      );
    }
    this.next();

    let qualifier: string | undefined;
    let column = tok.value;

    if (this.peek().type === "DOT") {
      this.next();
      const after = this.peek();
      if (after.type === "OP" && after.value === "*") {
        this.next();
        return { kind: "star", qualifier: tok.value };
      }
      if (!isIdentLike(after)) {
        this.fail(`Expected a column name after "${tok.value}."`);
      }
      this.next();
      qualifier = tok.value;
      column = after.value;
      if (this.peek().type === "DOT") {
        this.fail(
          "Schema-qualified column references are not supported. Give the table an alias"
        );
      }
    }

    if (this.peek().type === "LPAREN") {
      this.fail(
        "Functions and aggregates in the select list are not supported in join queries",
        tok
      );
    }

    let as: string | undefined;
    if (this.peek().type === "KEYWORD" && this.peek().value === "AS") {
      this.next();
      const nameTok = this.peek();
      if (!isIdentLike(nameTok)) {
        this.fail(`Expected an output name after AS but found ${describe(nameTok)}`);
      }
      this.next();
      as = nameTok.value;
    } else if (isIdentLike(this.peek()) && !this.isClauseWord(this.peek())) {
      as = this.next().value;
    }

    const after = this.peek();
    if (
      after.type !== "COMMA" &&
      !(after.type === "KEYWORD" && after.value === "FROM")
    ) {
      this.fail(
        `Only plain columns can be selected in a join query (found ${describe(after)})`
      );
    }

    return { kind: "column", qualifier, column, as };
  }

  private isClauseWord(tok: Token): boolean {
    return tok.type === "IDENT" && CLAUSE_WORDS.has(tok.value);
  }

  private parseTableRef(): JoinTableRef {
    const first = this.peek();
    if (first.type === "LPAREN") {
      this.fail("Subqueries and parenthesised joins in FROM are not supported");
    }
    if (isWord(first, "lateral")) {
      this.fail("LATERAL is not supported in join queries");
    }
    if (!isIdentLike(first) || this.isClauseWord(first)) {
      this.fail(`Expected a table name but found ${describe(first)}`);
    }
    this.next();

    let schema: string | undefined;
    let table = first.value;
    if (this.peek().type === "DOT") {
      this.next();
      const second = this.peek();
      if (!isIdentLike(second)) {
        this.fail(`Expected a table name after "${first.value}."`);
      }
      this.next();
      schema = first.value;
      table = second.value;
      if (this.peek().type === "DOT") {
        this.fail("Database-qualified table names are not supported");
      }
    }

    let alias = table;
    if (this.peek().type === "KEYWORD" && this.peek().value === "AS") {
      this.next();
      const aliasTok = this.peek();
      if (!isIdentLike(aliasTok)) {
        this.fail(`Expected an alias after AS but found ${describe(aliasTok)}`);
      }
      this.next();
      alias = aliasTok.value;
    } else if (isIdentLike(this.peek()) && !this.isClauseWord(this.peek())) {
      alias = this.next().value;
    }

    if (this.peek().type === "LPAREN") {
      this.fail("Table functions and column alias lists are not supported");
    }

    return { schema, table, alias };
  }

  private parseJoinKeyword(): "inner" | "left" | null {
    const tok = this.peek();
    if (tok.type !== "IDENT") return null;

    if (tok.value === "join") {
      this.next();
      return "inner";
    }
    if (tok.value === "inner" && isWord(this.peek(1), "join")) {
      this.next();
      this.next();
      return "inner";
    }
    if (tok.value === "left") {
      if (isWord(this.peek(1), "join")) {
        this.next();
        this.next();
        return "left";
      }
      if (isWord(this.peek(1), "outer") && isWord(this.peek(2), "join")) {
        this.next();
        this.next();
        this.next();
        return "left";
      }
    }
    if (tok.value === "right" || tok.value === "full") {
      this.fail(
        `${tok.value.toUpperCase()} JOIN is not supported. Only INNER JOIN and LEFT JOIN are`
      );
    }
    if (tok.value === "cross") {
      this.fail("CROSS JOIN is not supported. Use JOIN ... ON with a condition");
    }
    if (tok.value === "natural") {
      this.fail("NATURAL JOIN is not supported. Write the condition with ON");
    }
    return null;
  }

  /**
   * Takes the tokens of one condition, up to the next clause at parenthesis depth zero,
   * and hands that slice of the original text to the shared WHERE expression parser.
   */
  private parseCondition(clause: "ON" | "WHERE"): WhereAst {
    const startTok = this.peek();
    let depth = 0;
    let endPos = this.pos;

    for (;;) {
      const tok = this.tokens[endPos]!;
      if (tok.type === "EOF") break;
      if (tok.type === "LPAREN" || tok.type === "LBRACKET") {
        depth++;
      } else if (tok.type === "RPAREN" || tok.type === "RBRACKET") {
        depth--;
        if (depth < 0) {
          this.fail(`Unbalanced "${tok.value}" in the ${clause} condition`, tok);
        }
      } else if (depth === 0) {
        if (tok.type === "KEYWORD" && tok.value === "WHERE") break;
        if (tok.type === "IDENT" && this.endsCondition(endPos)) break;
      }
      if (tok.type === "KEYWORD" && tok.value === "SELECT") {
        this.fail("Subqueries are not supported in join queries", tok);
      }
      checkCast(tok, this.tokens[endPos + 1], this.tokens[endPos + 2], (m, t) =>
        this.fail(m, t)
      );
      endPos++;
    }

    if (endPos === this.pos) {
      this.fail(`The ${clause} condition is empty`, startTok);
    }
    checkOperatorOrder(this.sql, this.tokens.slice(this.pos, endPos), (m, t) =>
      this.fail(m, t)
    );

    const lastTok = this.tokens[endPos - 1]!;
    const text = this.sql.slice(startTok.position, lastTok.endPosition);
    const startPos = this.pos;
    this.pos = endPos;

    // Postgres types `2.0` and `1e3` as numeric, and that picks the operators: `id / 2.0` is not
    // integer division. The expression parser keeps only a double, which loses the type and, for
    // long or tiny literals, the value. So each such literal is handed over as its own text with
    // an explicit numeric cast, which the parser keeps as written.
    const decimals = this.tokens
      .slice(startPos, endPos)
      .filter((tok) => tok.type === "NUMBER" && !/^\d+$/.test(tok.value));

    try {
      const ast = parseWhereClause(text);
      if (decimals.length === 0) return ast;
      let typed = text;
      for (const tok of decimals.reverse()) {
        const from = tok.position - startTok.position;
        const to = tok.endPosition - startTok.position;
        typed = `${typed.slice(0, from)}('${tok.value}'::numeric)${typed.slice(to)}`;
      }
      return parseWhereClause(typed);
    } catch (err) {
      if (err instanceof SqlSyntaxError) {
        throw new JoinQueryError(
          `${err.rawReason} in the ${clause} condition (at position ${
            startTok.position + err.position + 1
          })`
        );
      }
      throw err;
    }
  }

  private endsCondition(index: number): boolean {
    const tok = this.tokens[index]!;
    const nextTok = this.tokens[index + 1];
    switch (tok.value) {
      case "join":
      case "right":
      case "full":
      case "cross":
      case "natural":
        return true;
      case "inner":
        return nextTok !== undefined && isWord(nextTok, "join");
      case "left":
        // `left(...)` is the string function; `LEFT JOIN` / `LEFT OUTER JOIN` starts a join
        return (
          nextTok !== undefined && (isWord(nextTok, "join") || isWord(nextTok, "outer"))
        );
      default:
        return tok.value in UNSUPPORTED_AFTER_WHERE;
    }
  }
}

/**
 * Rejects what the shared expression parser accepts but silently loses detail on, which would
 * change the meaning of the SQL sent to Postgres: cast type modifiers such as `::numeric(10,2)`.
 * (Decimal literals are passed through as text, see `parseCondition`.)
 */
function checkCast(
  tok: Token,
  next: Token | undefined,
  afterNext: Token | undefined,
  fail: (message: string, tok: Token) => never
): void {
  if (tok.type === "CAST" && next && afterNext && afterNext.type === "LPAREN") {
    fail(
      `Type modifiers in casts are not supported (::${next.value}(...)). Cast without the modifier`,
      next
    );
  }
}

/**
 * How tightly Postgres binds the operators that the shared expression parser reads on one level,
 * strictly left to right. Loosest first. `IS NULL` and its relatives are not here: they end
 * whatever stands to their left in both readings.
 */
const Binding = {
  IsDistinct: 1,
  Comparison: 2,
  /** IN, BETWEEN, LIKE and ILIKE, with or without NOT */
  Pattern: 3,
  /** `@>`, `<@` and `&&`, which Postgres ranks with `||` */
  Other: 4,
} as const;
type Binding = (typeof Binding)[keyof typeof Binding];

/**
 * Refuses a condition that Postgres would group differently from the shared expression parser.
 * The parser takes `a = b IN (c)` as `(a = b) IN (c)`; Postgres reads `a = (b IN (c))`, because
 * IN binds tighter than `=`. The query sent to Postgres is rebuilt, fully parenthesized, from what
 * the parser read, so such a condition would quietly select other rows than the query as written.
 *
 * Walking one run of operands and operators (between AND, OR, commas and parentheses), the two
 * readings agree as long as each operator binds no tighter than the one before it. So a run is
 * refused when
 *
 * - an operator binds tighter than the one before it (`a = b IN (c)`, `a IS DISTINCT FROM b = c`,
 *   `a LIKE b @> c`),
 * - two operators meet that Postgres does not chain (it rejects `a = b = c`), or
 * - `||` follows `@>`, `<@` or `&&`: the parser applies `||` first, Postgres goes left to right.
 *
 * Parentheses around the part that belongs together make any of these acceptable.
 */
function checkOperatorOrder(
  sql: string,
  tokens: Token[],
  fail: (message: string, tok: Token) => never
): void {
  interface Run {
    /** The last operator of this run that is still open on its right side */
    last: { binding: Binding; name: string } | null;
    /** BETWEENs that have not met their AND yet */
    betweens: number;
  }
  const needsParentheses = (first: string, second: string) =>
    `${first} followed by ${second} needs parentheses to say which of the two applies first`;
  const runs: Run[] = [{ last: null, betweens: 0 }];
  const written = (tok: Token) => sql.slice(tok.position, tok.endPosition);

  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i]!;
    const run = runs[runs.length - 1]!;
    const operator = (binding: Binding, name: string): void => {
      const before = run.last;
      const chains = binding === Binding.Other;
      if (before && (binding > before.binding || (binding === before.binding && !chains))) {
        fail(needsParentheses(before.name, name), tok);
      }
      run.last = { binding, name };
    };

    if (tok.type === "LPAREN" || tok.type === "LBRACKET") {
      runs.push({ last: null, betweens: 0 });
    } else if (tok.type === "RPAREN" || tok.type === "RBRACKET") {
      if (runs.length > 1) runs.pop();
    } else if (tok.type === "COMMA") {
      run.last = null;
      run.betweens = 0;
    } else if (tok.type === "OP") {
      if (tok.value === "@>" || tok.value === "<@" || tok.value === "&&") {
        operator(Binding.Other, written(tok));
      } else if (tok.value === "||") {
        if (run.last?.binding === Binding.Other) {
          fail(needsParentheses(run.last.name, "||"), tok);
        }
      } else if (["=", "!=", "<", "<=", ">", ">="].includes(tok.value)) {
        operator(Binding.Comparison, written(tok));
      }
    } else if (tok.type === "KEYWORD") {
      if (tok.value === "OR") {
        run.last = null;
        run.betweens = 0;
      } else if (tok.value === "AND") {
        if (run.betweens > 0) run.betweens--;
        else run.last = null;
      } else if (tok.value === "IS") {
        const afterNot = tokens[i + 1]?.type === "KEYWORD" && tokens[i + 1]!.value === "NOT" ? 2 : 1;
        const target = tokens[i + afterNot];
        if (target?.type === "KEYWORD" && target.value === "DISTINCT") {
          operator(Binding.IsDistinct, "IS DISTINCT FROM");
          i += afterNot + 1; // past DISTINCT and FROM
        } else {
          if (run.last?.binding === Binding.IsDistinct) operator(Binding.IsDistinct, "IS");
          run.last = null;
          i += afterNot; // past NULL, TRUE, FALSE or UNKNOWN
        }
      } else if (tok.value === "IN" || tok.value === "LIKE" || tok.value === "ILIKE") {
        operator(Binding.Pattern, tok.value);
      } else if (tok.value === "BETWEEN") {
        operator(Binding.Pattern, tok.value);
        run.betweens++;
      }
    }
  }
}

export function parseJoinQuery(sql: string): JoinQueryAst {
  if (typeof sql !== "string" || sql.trim().length === 0) {
    throw new JoinQueryError("The query is empty");
  }
  if (sql.length > MAX_QUERY_LENGTH) {
    throw new JoinQueryError(
      `The query is longer than ${MAX_QUERY_LENGTH} characters`
    );
  }
  const text = sql.replace(/;\s*$/, "");

  let tokens: Token[];
  try {
    tokens = tokenizeWhereClause(text);
  } catch (err) {
    if (err instanceof SqlSyntaxError) {
      throw new JoinQueryError(`${err.rawReason} (at position ${err.position + 1})`);
    }
    throw err;
  }
  checkStringLiterals(text, tokens);
  return new StatementParser(text, tokens).parse();
}

/**
 * The shared lexer reads the string forms shape filters need. Postgres has more, and reading
 * one of those differently from Postgres would quietly change which rows the query returns,
 * because the query sent to Postgres is rebuilt from what was read. They are refused instead:
 *
 * - In `E'...'`, the escapes `\b`, `\f`, octal (`\101`), hex (`\x41`) and Unicode (`\u0041`,
 *   `\U00000041`). The lexer knows `\n`, `\r`, `\t`, `\\` and `\'`; after any other backslash
 *   both it and Postgres take the next character as it is.
 * - `B'...'`, `X'...'` and `N'...'`, which the lexer would read as a cast to a type of that name.
 */
function checkStringLiterals(text: string, tokens: Token[]): void {
  for (let t = 0; t < tokens.length; t++) {
    const tok = tokens[t]!;
    if (tok.type !== "STRING") continue;
    const fail = (message: string, position: number): never => {
      throw new JoinQueryError(
        `${message} (at position ${position + 1}). Write the characters themselves or send the value as a parameter`
      );
    };

    const prev = tokens[t - 1];
    if (
      prev &&
      prev.endPosition === tok.position &&
      /^[bxn]$/i.test(text.slice(prev.position, prev.endPosition))
    ) {
      fail(`${text[prev.position]!.toUpperCase()}'...' literals are not supported`, prev.position);
    }

    const first = text[tok.position];
    if (first !== "e" && first !== "E") continue;
    for (let i = tok.position + 2; i < tok.endPosition - 1; i++) {
      if (text[i] !== "\\") continue;
      const next = text[++i]!;
      const special =
        next === "b" ||
        next === "f" ||
        next === "u" ||
        next === "U" ||
        (next >= "0" && next <= "7") ||
        (next === "x" && /[0-9a-fA-F]/.test(text[i + 1] ?? ""));
      if (special) {
        fail(`The escape \\${next} in an E'...' string is not supported`, tok.position);
      }
    }
  }
}
