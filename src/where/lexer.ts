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

  // A NUL can never be part of PostgreSQL text, and on the wire it ends the
  // query string early, so PostgreSQL would run a different (shorter) text than
  // the one checked here. Reject it everywhere, including inside string
  // literals, quoted identifiers and comments.
  const nul = input.indexOf("\0");
  if (nul !== -1) {
    throw new SqlSyntaxError("invalid NUL character in expression", nul);
  }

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
          const escStart = i;
          i++;
          if (i >= len) break;
          const decoded = readEscapeSequence(input, i, escStart);
          str += decoded.text;
          i = decoded.next;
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

function isHexDigit(ch: string | undefined): boolean {
  return (
    ch !== undefined &&
    ((ch >= "0" && ch <= "9") ||
      (ch >= "a" && ch <= "f") ||
      (ch >= "A" && ch <= "F"))
  );
}

function isOctalDigit(ch: string | undefined): boolean {
  return ch !== undefined && ch >= "0" && ch <= "7";
}

/** Reads exactly `digits` hex digits at `pos`, or returns null. */
function readHexCodePoint(
  input: string,
  pos: number,
  digits: number
): number | null {
  for (let k = 0; k < digits; k++) {
    if (!isHexDigit(input[pos + k])) return null;
  }
  return parseInt(input.slice(pos, pos + digits), 16);
}

/**
 * Decodes one backslash escape of an `E'...'` string the way PostgreSQL does
 * (`scan.l`: `\b \f \n \r \t`, octal `\o` `\oo` `\ooo`, hex `\xh` `\xhh`, Unicode
 * `\uXXXX` / `\UXXXXXXXX`, and any other character standing for itself).
 *
 * The evaluator compares rows against the decoded value while PostgreSQL runs
 * the raw text, so the two must agree. Escapes whose result PostgreSQL rejects,
 * or that cannot be represented here exactly (a NUL, a single byte above 0x7F,
 * and `\v`, which PostgreSQL versions read differently), are rejected.
 *
 * `pos` is the index of the character after the backslash at `escStart`.
 */
function readEscapeSequence(
  input: string,
  pos: number,
  escStart: number
): { text: string; next: number } {
  const esc = input[pos]!;

  if (isOctalDigit(esc)) {
    let end = pos + 1;
    while (end < pos + 3 && isOctalDigit(input[end])) end++;
    // PostgreSQL keeps the low 8 bits (`\777` is the byte 0xFF).
    const byte = parseInt(input.slice(pos, end), 8) & 0xff;
    return { text: escapedByteToText(byte, escStart), next: end };
  }

  if (esc === "x" && isHexDigit(input[pos + 1])) {
    let end = pos + 2;
    if (isHexDigit(input[end])) end++;
    const byte = parseInt(input.slice(pos + 1, end), 16);
    return { text: escapedByteToText(byte, escStart), next: end };
  }

  if (esc === "u" || esc === "U") {
    const digits = esc === "u" ? 4 : 8;
    let codePoint = readHexCodePoint(input, pos + 1, digits);
    let end = pos + 1 + digits;
    if (codePoint === null) {
      throw new SqlSyntaxError("invalid Unicode escape", escStart);
    }
    if (codePoint >= 0xd800 && codePoint <= 0xdbff) {
      // A high surrogate must be followed directly by an escaped low surrogate.
      let low: number | null = null;
      if (input[end] === "\\" && (input[end + 1] === "u" || input[end + 1] === "U")) {
        const lowDigits = input[end + 1] === "u" ? 4 : 8;
        low = readHexCodePoint(input, end + 2, lowDigits);
        if (low !== null) end += 2 + lowDigits;
      }
      if (low === null || low < 0xdc00 || low > 0xdfff) {
        throw new SqlSyntaxError("invalid Unicode surrogate pair", escStart);
      }
      codePoint = 0x10000 + ((codePoint - 0xd800) << 10) + (low - 0xdc00);
    } else if (codePoint >= 0xdc00 && codePoint <= 0xdfff) {
      throw new SqlSyntaxError("invalid Unicode surrogate pair", escStart);
    }
    if (codePoint === 0 || codePoint > 0x10ffff) {
      throw new SqlSyntaxError("invalid Unicode escape value", escStart);
    }
    return { text: String.fromCodePoint(codePoint), next: end };
  }

  switch (esc) {
    case "b":
      return { text: "\b", next: pos + 1 };
    case "f":
      return { text: "\f", next: pos + 1 };
    case "n":
      return { text: "\n", next: pos + 1 };
    case "r":
      return { text: "\r", next: pos + 1 };
    case "t":
      return { text: "\t", next: pos + 1 };
    case "v":
      throw new SqlSyntaxError(
        "unsupported escape sequence \\v in string literal",
        escStart
      );
    default:
      // Any other character stands for itself (`\\`, `\'`, `\x` without digits, ...).
      return { text: esc, next: pos + 1 };
  }
}

function escapedByteToText(byte: number, escStart: number): string {
  if (byte === 0 || byte > 0x7f) {
    // PostgreSQL rejects a NUL, and reads a byte above 0x7F as part of a
    // multi-byte character in the server encoding.
    throw new SqlSyntaxError(
      "unsupported byte escape in string literal (use \\uXXXX for non-ASCII characters)",
      escStart
    );
  }
  return String.fromCharCode(byte);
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
