/**
 * SQL WHERE expression tokenizer supporting PostgreSQL identifiers, literals,
 * positional parameters (`$1`), casts (`::`), containment (`@>`, `<@`), subqueries, and keywords.
 */

export type TokenType =
  | "IDENT"
  | "QUOTED_IDENT"
  | "STRING"
  | "NUMBER"
  | "PARAM"
  | "KEYWORD"
  | "OP"
  | "LPAREN"
  | "RPAREN"
  | "LBRACKET"
  | "RBRACKET"
  | "COMMA"
  | "DOT"
  | "CAST"
  | "EOF";

export interface Token {
  type: TokenType;
  value: string;
  position: number;
  endPosition: number;
}

const KEYWORDS = new Set([
  "AND",
  "OR",
  "NOT",
  "IS",
  "NULL",
  "TRUE",
  "FALSE",
  "UNKNOWN",
  "IN",
  "LIKE",
  "ILIKE",
  "BETWEEN",
  "ANY",
  "SOME",
  "ALL",
  "ARRAY",
  "DISTINCT",
  "FROM",
  "SELECT",
  "WHERE",
  "AS",
]);

/**
 * Matches upstream Electric `Electric.Replication.Eval.Parser` error location offset
 * (`"SELECT 1 WHERE "`.length === 15 -> `At location ${15 + position}: ...`).
 */
export const WHERE_QUERY_PREFIX_LENGTH = 15;

export class SqlSyntaxError extends Error {
  public readonly position: number;
  public readonly rawReason: string;

  constructor(message: string, position: number) {
    super(`At location ${WHERE_QUERY_PREFIX_LENGTH + position}: ${message}`);
    this.name = "SqlSyntaxError";
    this.position = position;
    this.rawReason = message;
  }
}

export function tokenizeWhereClause(input: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;
  const len = input.length;

  while (i < len) {
    const ch = input[i]!;

    // Whitespace
    if (ch === " " || ch === "\t" || ch === "\n" || ch === "\r") {
      i++;
      continue;
    }

    // Single-line SQL comment `-- ...`. PostgreSQL ends it at \n or \r, and the
    // raw text is what PostgreSQL runs, so the comment must end here at both too:
    // anything this lexer skips but PostgreSQL does not is unchecked SQL.
    if (ch === "-" && input[i + 1] === "-") {
      i += 2;
      while (i < len && input[i] !== "\n" && input[i] !== "\r") i++;
      continue;
    }

    // Punctuation
    if (ch === "(") {
      tokens.push({ type: "LPAREN", value: "(", position: i, endPosition: i + 1 });
      i++;
      continue;
    }
    if (ch === ")") {
      tokens.push({ type: "RPAREN", value: ")", position: i, endPosition: i + 1 });
      i++;
      continue;
    }
    if (ch === "[") {
      tokens.push({ type: "LBRACKET", value: "[", position: i, endPosition: i + 1 });
      i++;
      continue;
    }
    if (ch === "]") {
      tokens.push({ type: "RBRACKET", value: "]", position: i, endPosition: i + 1 });
      i++;
      continue;
    }
    if (ch === ",") {
      tokens.push({ type: "COMMA", value: ",", position: i, endPosition: i + 1 });
      i++;
      continue;
    }
    if (ch === ".") {
      tokens.push({ type: "DOT", value: ".", position: i, endPosition: i + 1 });
      i++;
      continue;
    }

    // Type cast `::`
    if (ch === ":" && input[i + 1] === ":") {
      tokens.push({ type: "CAST", value: "::", position: i, endPosition: i + 2 });
      i += 2;
      continue;
    }

    // Positional parameter `$1`, `$2`, ...
    if (ch === "$") {
      const start = i;
      i++;
      let digits = "";
      while (i < len && input[i]! >= "0" && input[i]! <= "9") {
        digits += input[i++]!;
      }
      if (!digits) {
        throw new SqlSyntaxError(`syntax error at or near "$"`, start);
      }
      tokens.push({ type: "PARAM", value: digits, position: start, endPosition: i });
      continue;
    }

    // Escape string literal `E'...'` or standard `'...'`
    if (
      ch === "'" ||
      ((ch === "e" || ch === "E") && input[i + 1] === "'")
    ) {
      const start = i;
      const isEscaped = ch === "e" || ch === "E";
      if (isEscaped) i++;
      i++; // skip opening `'`
      let str = "";
      let closed = false;
      while (i < len) {
        const c = input[i]!;
        if (isEscaped && c === "\\") {
          i++;
          if (i >= len) break;
          const esc = input[i++]!;
          switch (esc) {
            case "n":
              str += "\n";
              break;
            case "r":
              str += "\r";
              break;
            case "t":
              str += "\t";
              break;
            case "\\":
              str += "\\";
              break;
            case "'":
              str += "'";
              break;
            default:
              str += esc;
              break;
          }
          continue;
        }
        if (c === "'") {
          if (input[i + 1] === "'") {
            str += "'";
            i += 2;
            continue;
          }
          i++;
          closed = true;
          break;
        }
        str += c;
        i++;
      }
      if (!closed) {
        throw new SqlSyntaxError("unterminated quoted string", start);
      }
      tokens.push({ type: "STRING", value: str, position: start, endPosition: i });
      continue;
    }

    // Double-quoted identifier `"colName"`
    if (ch === '"') {
      const start = i;
      i++;
      let ident = "";
      let closed = false;
      while (i < len) {
        const c = input[i]!;
        if (c === '"') {
          if (input[i + 1] === '"') {
            ident += '"';
            i += 2;
            continue;
          }
          i++;
          closed = true;
          break;
        }
        ident += c;
        i++;
      }
      if (!closed) {
        throw new SqlSyntaxError("unterminated quoted identifier", start);
      }
      tokens.push({
        type: "QUOTED_IDENT",
        value: ident,
        position: start,
        endPosition: i,
      });
      continue;
    }

    // Numbers
    if (ch >= "0" && ch <= "9") {
      const start = i;
      let num = "";
      while (i < len && input[i]! >= "0" && input[i]! <= "9") {
        num += input[i++]!;
      }
      if (
        i < len &&
        input[i] === "." &&
        input[i + 1]! >= "0" &&
        input[i + 1]! <= "9"
      ) {
        num += input[i++]!;
        while (i < len && input[i]! >= "0" && input[i]! <= "9") {
          num += input[i++]!;
        }
      }
      if (i < len && (input[i] === "e" || input[i] === "E")) {
        num += input[i++]!;
        if (i < len && (input[i] === "+" || input[i] === "-")) {
          num += input[i++]!;
        }
        let expDigits = "";
        while (i < len && input[i]! >= "0" && input[i]! <= "9") {
          expDigits += input[i++]!;
        }
        if (!expDigits) {
          throw new SqlSyntaxError("invalid numeric exponent", start);
        }
        num += expDigits;
      }
      tokens.push({ type: "NUMBER", value: num, position: start, endPosition: i });
      continue;
    }

    // Multi-char and single-char operators
    const twoChar = input.slice(i, i + 2);
    if (
      twoChar === "!=" ||
      twoChar === "<>" ||
      twoChar === "<=" ||
      twoChar === ">=" ||
      twoChar === "||" ||
      twoChar === "@>" ||
      twoChar === "<@" ||
      twoChar === "&&"
    ) {
      tokens.push({
        type: "OP",
        value: twoChar === "<>" ? "!=" : twoChar,
        position: i,
        endPosition: i + 2,
      });
      i += 2;
      continue;
    }

    if (
      ch === "=" ||
      ch === "<" ||
      ch === ">" ||
      ch === "+" ||
      ch === "-" ||
      ch === "*" ||
      ch === "/" ||
      ch === "%"
    ) {
      tokens.push({ type: "OP", value: ch, position: i, endPosition: i + 1 });
      i++;
      continue;
    }

    // Unquoted identifier or keyword
    if (isIdentStart(ch)) {
      const start = i;
      let word = "";
      while (i < len && isIdentPart(input[i]!)) {
        word += input[i++]!;
      }
      const upper = word.toUpperCase();
      if (KEYWORDS.has(upper)) {
        tokens.push({
          type: "KEYWORD",
          value: upper,
          position: start,
          endPosition: i,
        });
      } else {
        // PostgreSQL folds unquoted identifiers to lowercase
        tokens.push({
          type: "IDENT",
          value: word.toLowerCase(),
          position: start,
          endPosition: i,
        });
      }
      continue;
    }

    throw new SqlSyntaxError(`syntax error at or near "${ch}"`, i);
  }

  tokens.push({ type: "EOF", value: "", position: len, endPosition: len });
  return tokens;
}

function isIdentStart(ch: string): boolean {
  return (
    (ch >= "a" && ch <= "z") ||
    (ch >= "A" && ch <= "Z") ||
    ch === "_"
  );
}

function isIdentPart(ch: string): boolean {
  return (
    isIdentStart(ch) ||
    (ch >= "0" && ch <= "9") ||
    ch === "$"
  );
}
