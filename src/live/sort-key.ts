/**
 * Sort keys for the rows of a live query with `ORDER BY` (#304).
 *
 * Each row of an ordered result is sent with `headers.sort_key`: a string that orders the
 * same way as the query's `ORDER BY`. A client keeps the result in order by comparing
 * these strings (plain code-unit comparison, `a < b`) and, for equal keys, the message
 * `key`. A row that is added, moved or removed is then one message, whatever the number
 * of rows around it. Absolute positions, which this replaces, change for every later row
 * whenever one row is added or removed.
 *
 * The bytes are the prefix-free, order-preserving encoding that top-N (`LIMIT`) state
 * already uses (`encodeNonNullValuePrefixFree` in `sqlite-ivm-store.ts`), so a client
 * orders rows by the same rules that decide which rows are in a top-N result.
 */

import { encodeNonNullValuePrefixFree } from "./sqlite-ivm-store.ts";

export interface SortKeyColumn {
  readonly dir: "asc" | "desc";
  /** PostgreSQL's default when not given: `NULLS LAST` for `ASC`, `NULLS FIRST` for `DESC`. */
  readonly nulls?: "first" | "last";
}

/**
 * 64 characters in ascending code-unit order, safe in JSON and in URLs. Six bits per
 * character, most significant first, so comparing two encoded strings compares the bytes
 * they were made from.
 */
const ORDERED_ALPHABET =
  "-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz";

export function bytesToOrderedText(bytes: readonly number[]): string {
  let out = "";
  const full = bytes.length - (bytes.length % 3);
  let i = 0;
  for (; i < full; i += 3) {
    const n = (bytes[i]! << 16) | (bytes[i + 1]! << 8) | bytes[i + 2]!;
    out +=
      ORDERED_ALPHABET[n >>> 18]! +
      ORDERED_ALPHABET[(n >>> 12) & 63]! +
      ORDERED_ALPHABET[(n >>> 6) & 63]! +
      ORDERED_ALPHABET[n & 63]!;
  }
  const rest = bytes.length - full;
  if (rest === 1) {
    const n = bytes[i]! << 16;
    out += ORDERED_ALPHABET[n >>> 18]! + ORDERED_ALPHABET[(n >>> 12) & 63]!;
  } else if (rest === 2) {
    const n = (bytes[i]! << 16) | (bytes[i + 1]! << 8);
    out +=
      ORDERED_ALPHABET[n >>> 18]! +
      ORDERED_ALPHABET[(n >>> 12) & 63]! +
      ORDERED_ALPHABET[(n >>> 6) & 63]!;
  }
  return out;
}

/** The sort key of one row, from the values of its `ORDER BY` expressions in order. */
export function encodeRowSortKey(
  values: readonly unknown[],
  columns: readonly SortKeyColumn[]
): string {
  const out: number[] = [];
  const comp: number[] = [];
  for (let c = 0; c < columns.length; c++) {
    const col = columns[c]!;
    const v = values[c];
    const nulls = col.nulls ?? (col.dir === "asc" ? "last" : "first");
    if (v === null || v === undefined) {
      out.push(nulls === "first" ? 0x00 : 0x02);
      continue;
    }
    out.push(0x01);
    comp.length = 0;
    encodeNonNullValuePrefixFree(comp, v);
    if (col.dir === "desc") {
      for (let i = 0; i < comp.length; i++) out.push(comp[i]! ^ 0xff);
    } else {
      for (let i = 0; i < comp.length; i++) out.push(comp[i]!);
    }
  }
  return bytesToOrderedText(out);
}
