import type { ShapeSchema } from "../types.ts";

const GROUP = 256 * 1024;

// The wire stores jsonb as an escaped string. Decode bounded pieces of that
// string, then let JSON.parse validate groups of complete array elements.
// A single large element still has to fit in memory.
class ArrayGroups {
  readonly values: unknown[] = [];
  private pending = "";
  private depth = 0;
  private quoted = false;
  private escaped = false;

  push(raw: string, final: boolean) {
    const text: string = JSON.parse('"' + raw + '"');
    let start = 0;
    const tokens = /["\\{},[\]]/g;
    if (this.escaped && text.length) {
      tokens.lastIndex = 1;
      this.escaped = false;
    }
    for (let m; (m = tokens.exec(text));) {
      const c = m[0];
      if (this.quoted && c === "\\") {
        this.escaped = tokens.lastIndex === text.length;
        tokens.lastIndex++;
      } else if (c === '"') {
        this.quoted = !this.quoted;
      } else if (!this.quoted) {
        if (c === "[" || c === "{") this.depth++;
        else if (c === "]" || c === "}") this.depth--;
        else if (c === "," && this.depth === 1 && this.pending.length + m.index - start >= GROUP) {
          this.append(this.pending + text.slice(start, m.index) + "]");
          this.pending = "[";
          start = m.index + 1;
        }
      }
    }
    this.pending += text.slice(start);
    if (final) this.append(this.pending, this.values.length === 0);
  }

  private append(group: string, allowEmpty = false) {
    const items = JSON.parse(group);
    // A comma that separates groups must have an element on both sides.
    if (!Array.isArray(items) || (!items.length && !allowEmpty)) {
      throw new SyntaxError("Invalid JSON array");
    }
    for (const item of items) this.values.push(item);
  }
}

// Only used for unusually long lines. Keep the message envelope for native
// parsing, replacing array strings in value/old_value with a null placeholder.
// Non-string values already pass through MessageParser.transformRow unchanged.
export class LargeBatch {
  private envelope = "";
  private row = 0;
  private depth = 0;
  private readingKey = false;
  private field = "";
  private column = "";
  private quoted = false;
  private keyText = "";
  private array?: ArrayGroups;
  private carry = "";
  private readonly arrays = new Map<string, {
    row: number; field: string; columns: Map<string, ArrayGroups>;
  }>();

  private readonly schema: ShapeSchema;

  constructor(schema: ShapeSchema) {
    this.schema = schema;
  }

  push(input: string) {
    const text = this.carry + input;
    this.carry = "";
    // Chunks may end inside a key, a Unicode escape, or just after an opening quote.
    let start = 0;
    const tokens = /["\\{}:,\[\]]/g;
    for (let m; (m = tokens.exec(text));) {
      const c = m[0];
      if (this.quoted) {
        if (c === "\\") {
          const end = m.index + (text[m.index + 1] === "u" ? 6 : 2);
          if (end > text.length) {
            this.carry = text.slice(m.index);
            break;
          }
          tokens.lastIndex = end;
        } else if (c === '"') {
          this.quoted = false;
          if (this.array) {
            this.array.push(text.slice(start, m.index), true);
            this.array = undefined;
            start = m.index + 1;
          } else if (this.readingKey) {
            const name = JSON.parse('"' + this.keyText + text.slice(start, m.index) + '"');
            // JSON.parse keeps the last occurrence of a key. Discard any
            // earlier decoded arrays, including when a whole row is replaced.
            if (this.depth === 1) {
              this.field = name;
              this.arrays.delete(`${this.row}:${name}`);
            } else {
              this.column = name;
              this.arrays.get(`${this.row}:${this.field}`)?.columns.delete(name);
            }
            this.keyText = "";
          }
          this.readingKey = false;
        }
        continue;
      }
      if (c === '"') {
        if (m.index + 1 === text.length) {
          this.carry = c;
          break;
        }
        this.quoted = true;
        if (this.readingKey) {
          this.envelope += text.slice(start, m.index + 1);
          start = m.index + 1;
        } else if (this.depth === 2 && (this.field === "value" || this.field === "old_value")
          && text[m.index + 1] === "[" && Object.hasOwn(this.schema, this.column)
          && this.schema[this.column]?.type === "jsonb" && !this.schema[this.column]?.dims) {
          this.envelope += text.slice(start, m.index) + "null";
          start = m.index + 1;
          this.array = new ArrayGroups();
          const key = `${this.row}:${this.field}`;
          let entry = this.arrays.get(key);
          if (!entry) {
            entry = { row: this.row, field: this.field, columns: new Map() };
            this.arrays.set(key, entry);
          }
          entry.columns.set(this.column, this.array);
        }
      } else {
        if (c === "{" || c === "[") this.depth++;
        if (c === "}" || c === "]") this.depth--;
        if (c === "," && this.depth === 0) this.row++;
        this.readingKey = (c === "{" || c === ",") && (this.depth === 1 || this.depth === 2);
      }
    }
    const tail = text.slice(start, text.length - this.carry.length);
    if (this.array) this.array.push(tail, false);
    else {
      if (this.quoted && this.readingKey) this.keyText += tail;
      this.envelope += tail;
    }
  }

  finish() {
    if (this.quoted || this.carry) throw new SyntaxError("Incomplete JSON string");
    const rows = JSON.parse("[" + this.envelope + "]");
    for (const { row, field, columns } of this.arrays.values()) {
      const target = rows[row]?.[field];
      for (const [column, group] of columns) {
        if (target?.[column] !== null) throw new SyntaxError("Invalid JSONB column");
        target[column] = group.values;
      }
    }
    return rows;
  }
}
