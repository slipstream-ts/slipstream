/**
 * PostgreSQL built-in OID metadata, `Electric.Schema` type modifier decoding,
 * and `@electric-sql/client`-compatible `MessageParser` & `pgArrayParser`.
 */

import type { ColumnSchema, ShapeSchema } from "../types.ts";
import { getOwn, setOwn } from "../own-keys.ts";

export interface PgTypeInfo {
  oid: number;
  name: string;
  arrayOid?: number;
  isArray?: boolean;
  elementTypeName?: string;
}

const SCALAR_TYPES: Array<{ oid: number; arrayOid: number; name: string }> = [
  { oid: 16, arrayOid: 1000, name: "bool" },
  { oid: 17, arrayOid: 1001, name: "bytea" },
  { oid: 18, arrayOid: 1002, name: "char" },
  { oid: 19, arrayOid: 1003, name: "name" },
  { oid: 20, arrayOid: 1016, name: "int8" },
  { oid: 21, arrayOid: 1005, name: "int2" },
  { oid: 23, arrayOid: 1007, name: "int4" },
  { oid: 25, arrayOid: 1009, name: "text" },
  { oid: 26, arrayOid: 1028, name: "oid" },
  { oid: 114, arrayOid: 199, name: "json" },
  { oid: 142, arrayOid: 143, name: "xml" },
  { oid: 600, arrayOid: 1017, name: "point" },
  { oid: 601, arrayOid: 1018, name: "lseg" },
  { oid: 602, arrayOid: 1019, name: "path" },
  { oid: 603, arrayOid: 1020, name: "box" },
  { oid: 604, arrayOid: 1027, name: "polygon" },
  { oid: 628, arrayOid: 629, name: "line" },
  { oid: 650, arrayOid: 651, name: "cidr" },
  { oid: 700, arrayOid: 1021, name: "float4" },
  { oid: 701, arrayOid: 1022, name: "float8" },
  { oid: 718, arrayOid: 719, name: "circle" },
  { oid: 774, arrayOid: 775, name: "macaddr8" },
  { oid: 790, arrayOid: 791, name: "money" },
  { oid: 829, arrayOid: 1040, name: "macaddr" },
  { oid: 869, arrayOid: 1041, name: "inet" },
  { oid: 1042, arrayOid: 1014, name: "bpchar" },
  { oid: 1043, arrayOid: 1015, name: "varchar" },
  { oid: 1082, arrayOid: 1182, name: "date" },
  { oid: 1083, arrayOid: 1183, name: "time" },
  { oid: 1114, arrayOid: 1115, name: "timestamp" },
  { oid: 1184, arrayOid: 1185, name: "timestamptz" },
  { oid: 1186, arrayOid: 1187, name: "interval" },
  { oid: 1266, arrayOid: 1270, name: "timetz" },
  { oid: 1560, arrayOid: 1561, name: "bit" },
  { oid: 1562, arrayOid: 1563, name: "varbit" },
  { oid: 1700, arrayOid: 1231, name: "numeric" },
  { oid: 2950, arrayOid: 2951, name: "uuid" },
  { oid: 3220, arrayOid: 3221, name: "pg_lsn" },
  { oid: 3614, arrayOid: 3643, name: "tsvector" },
  { oid: 3615, arrayOid: 3645, name: "tsquery" },
  { oid: 3802, arrayOid: 3807, name: "jsonb" },
  { oid: 3904, arrayOid: 3905, name: "int4range" },
  { oid: 3906, arrayOid: 3907, name: "numrange" },
  { oid: 3908, arrayOid: 3909, name: "tsrange" },
  { oid: 3910, arrayOid: 3911, name: "tstzrange" },
  { oid: 3912, arrayOid: 3913, name: "daterange" },
  { oid: 3926, arrayOid: 3927, name: "int8range" },
];

const OID_MAP = new Map<number, PgTypeInfo>();
const BUILTIN_TYPE_NAMES = new Set<string>();

for (const entry of SCALAR_TYPES) {
  BUILTIN_TYPE_NAMES.add(entry.name);
  OID_MAP.set(entry.oid, {
    oid: entry.oid,
    name: entry.name,
    arrayOid: entry.arrayOid,
    isArray: false,
  });
  OID_MAP.set(entry.arrayOid, {
    oid: entry.arrayOid,
    name: entry.name,
    isArray: true,
    elementTypeName: entry.name,
  });
}

export function isBuiltinPgTypeName(typeName: string): boolean {
  return BUILTIN_TYPE_NAMES.has(typeName);
}

export function resolvePgTypeOid(
  oid: number,
  customTypes?: ReadonlyMap<number, { name: string; isArray?: boolean }>
): { typeName: string; dimensions: number; isBuiltin: boolean } {
  const builtin = OID_MAP.get(oid);
  if (builtin) {
    return {
      typeName: builtin.name,
      dimensions: builtin.isArray ? 1 : 0,
      isBuiltin: true,
    };
  }
  const custom = customTypes?.get(oid);
  if (custom) {
    const treatAsArray =
      custom.isArray === true ||
      (custom.isArray === undefined && custom.name.startsWith("_"));
    if (treatAsArray) {
      const elem = custom.name.startsWith("_")
        ? custom.name.slice(1)
        : custom.name;
      return {
        typeName: elem,
        dimensions: 1,
        isBuiltin: BUILTIN_TYPE_NAMES.has(elem),
      };
    }
    return {
      typeName: custom.name,
      dimensions: 0,
      isBuiltin: BUILTIN_TYPE_NAMES.has(custom.name),
    };
  }
  return { typeName: "text", dimensions: 0, isBuiltin: true };
}

export function getOidForTypeName(typeName: string, isArray = false): number {
  const normalized = typeName.toLowerCase();
  for (const entry of SCALAR_TYPES) {
    if (entry.name === normalized) {
      return isArray ? entry.arrayOid : entry.oid;
    }
  }
  return isArray ? 1009 : 25;
}

const INTERVAL_FIELD_MASKS: Array<{ unit: string; mask: number }> = [
  { unit: "YEAR", mask: 1 << 2 },
  { unit: "MONTH", mask: 1 << 1 },
  { unit: "DAY", mask: 1 << 3 },
  { unit: "HOUR", mask: 1 << 10 },
  { unit: "MINUTE", mask: 1 << 11 },
  { unit: "SECOND", mask: 1 << 12 },
];

const INTERVAL_ALL_SET = 0x7fff;
const TIME_TYPES_WITH_PRECISION = new Set([
  "time",
  "timetz",
  "timestamp",
  "timestamptz",
]);

/**
 * Applies exact `Electric.Schema.add_modifier/2` rules (`packages/sync-service/lib/electric/schema.ex`)
 * to populate `max_length`, `length`, `precision`, `scale`, `fields`, or `type_mod`.
 */
export function applyTypeModifierToSchema(
  target: ColumnSchema,
  typeName: string,
  typeMod: number,
  isBuiltin = isBuiltinPgTypeName(typeName)
): void {
  if ((typeName === "varchar" || typeName === "text") && typeMod > 0) {
    if (typeMod > 4) {
      target.max_length = typeMod - 4;
    }
    return;
  }

  if (typeName === "bpchar" && typeMod > 0) {
    if (typeMod > 4) {
      target.length = typeMod - 4;
    }
    return;
  }

  if (typeName === "bit" || typeName === "varbit") {
    if (typeMod > 0) {
      target.length = typeMod;
    }
    return;
  }

  if (typeName === "interval" && typeMod > -1) {
    const buf = new ArrayBuffer(4);
    const view = new DataView(buf);
    view.setInt32(0, typeMod, false);
    const range = view.getInt16(0, false);
    const precision = view.getInt16(2, false);

    if (range !== INTERVAL_ALL_SET && range > 0) {
      const units = INTERVAL_FIELD_MASKS.filter((m) => (range & m.mask) > 0).map(
        (m) => m.unit
      );
      if (units.length === 1) {
        target.fields = units[0]!;
      } else if (units.length > 1) {
        target.fields = `${units[0]!} TO ${units[units.length - 1]!}`;
      }
    }
    if (precision !== -1) {
      target.precision = precision;
    }
    return;
  }

  if (TIME_TYPES_WITH_PRECISION.has(typeName) && typeMod >= 0) {
    target.precision = typeMod;
    return;
  }

  if (typeName === "numeric" && typeMod > -1) {
    const buf = new ArrayBuffer(4);
    const view = new DataView(buf);
    view.setInt32(0, typeMod - 4, false);
    target.precision = view.getInt16(0, false);
    target.scale = view.getInt16(2, false);
    return;
  }

  if (!isBuiltin && typeMod > -1) {
    target.type_mod = typeMod;
  }
}

/**
 * Normalizes raw PostgreSQL text-formatted values for the Electric JSON wire payload.
 */
export function normalizeWireValue(
  rawText: string | null,
  typeName: string,
  dimensions = 0
): string | null {
  if (rawText === null) return null;
  if (dimensions === 0 && typeName === "bool") {
    if (
      rawText === "t" ||
      rawText === "true" ||
      rawText === "TRUE" ||
      rawText === "1"
    ) {
      return "true";
    }
    if (
      rawText === "f" ||
      rawText === "false" ||
      rawText === "FALSE" ||
      rawText === "0"
    ) {
      return "false";
    }
  }
  return rawText;
}

export class ParserNullValueError extends Error {
  constructor(columnName: string) {
    super(`Column "${columnName}" does not allow NULL values`);
    this.name = "ParserNullValueError";
  }
}

export type ScalarParserFn = (val: string) => unknown;

const parseJsonb: ScalarParserFn = (v) => JSON.parse(v);

export const defaultParser: Record<string, ScalarParserFn> = {
  int2: (v) => Number(v),
  int4: (v) => Number(v),
  int8: (v) => BigInt(v),
  bool: (v) => v === "true" || v === "t",
  float4: (v) => Number(v),
  float8: (v) => Number(v),
  json: (v) => JSON.parse(v),
  jsonb: parseJsonb,
};

/**
 * Parses 1D or multi-dimensional PostgreSQL array literals (`{1,2,NULL}`, `{{1,2},{3,4}}`, `{"a","NULL",NULL}`).
 * Compatible with `@electric-sql/client`'s `pgArrayParser`.
 */
export function pgArrayParser(
  value: string,
  elementParser?: (val: string | null) => unknown
): unknown[] {
  const applyParser = elementParser ?? ((v: string | null) => v);
  const s = value.trim().replace(/^(?:\[-?\d+:-?\d+\])+=/, "");
  if (s === "{}") return [];

  let i = 0;
  const n = s.length;

  function skipWs(): void {
    while (i < n && (s[i] === " " || s[i] === "\t" || s[i] === "\n" || s[i] === "\r")) {
      i++;
    }
  }

  function parseArrayBody(): unknown[] {
    // Assumes `s[i] === '{'`
    i++; // consume '{'
    const result: unknown[] = [];

    skipWs();
    if (i < n && s[i] === "}") {
      i++;
      return result;
    }

    while (i < n) {
      skipWs();
      if (i >= n) break;

      if (s[i] === "{") {
        result.push(parseArrayBody());
      } else if (s[i] === '"') {
        i++; // consume opening '"'
        let elem = "";
        while (i < n) {
          const ch = s[i]!;
          if (ch === "\\") {
            i++;
            if (i < n) elem += s[i++]!;
          } else if (ch === '"') {
            if (s[i + 1] === '"') {
              elem += '"';
              i += 2;
            } else {
              i++; // consume closing '"'
              break;
            }
          } else {
            elem += ch;
            i++;
          }
        }
        result.push(applyParser(elem));
      } else {
        let raw = "";
        while (i < n && s[i] !== "," && s[i] !== "}") {
          raw += s[i++]!;
        }
        const trimmedElem = raw.trim();
        // An unquoted NULL is a null element in any letter case ('{1,null}'), as in array_in.
        const isNull = trimmedElem.length === 4 && trimmedElem.toUpperCase() === "NULL";
        result.push(isNull ? applyParser(null) : applyParser(trimmedElem));
      }

      skipWs();
      if (i < n && s[i] === ",") {
        i++;
        continue;
      }
      if (i < n && s[i] === "}") {
        i++;
        break;
      }
    }

    return result;
  }

  if (s[0] !== "{") {
    return [applyParser(s === "NULL" ? null : s)];
  }
  return parseArrayBody();
}

export function parsePgArrayLiteral(
  input: string,
  elementTypeName = "text"
): unknown[] {
  const elemParser = getOwn(defaultParser, elementTypeName);
  return pgArrayParser(input, (val) => {
    if (val === null) return null;
    return elemParser ? elemParser(val) : val;
  });
}

/**
 * `@electric-sql/client`-compatible `MessageParser` for deserializing JSON shape responses
 * using the `electric-schema` header.
 */
export class MessageParser {
  private readonly parsers: Record<string, ScalarParserFn>;

  constructor(customParsers?: Record<string, ScalarParserFn>) {
    this.parsers = { ...defaultParser, ...(customParsers ?? {}) };
  }

  get usesDefaultJsonbParser(): boolean {
    return this.parsers.jsonb === parseJsonb;
  }

  parse<T = unknown>(jsonText: string, schema: ShapeSchema): T {
    return JSON.parse(jsonText, (key, value) => {
      if (
        (key === "value" || key === "old_value") &&
        typeof value === "object" &&
        value !== null &&
        !Array.isArray(value)
      ) {
        return this.transformRow(value as Record<string, unknown>, schema);
      }
      return value;
    }) as T;
  }

  transformRow(
    row: Record<string, unknown>,
    schema: ShapeSchema
  ): Record<string, unknown> {
    const out: Record<string, unknown> = {};
    for (const [colName, rawVal] of Object.entries(row)) {
      const colInfo = getOwn(schema, colName);
      if (!colInfo) {
        setOwn(out, colName, rawVal);
        continue;
      }
      const isNullable = !(colInfo.not_null ?? false);
      if (rawVal === null) {
        if (!isNullable) {
          throw new ParserNullValueError(colName);
        }
        setOwn(out, colName, null);
        continue;
      }
      if (typeof rawVal !== "string") {
        setOwn(out, colName, rawVal);
        continue;
      }
      const scalarParser = getOwn(this.parsers, colInfo.type) ?? ((v: string) => v);
      if (colInfo.dims && colInfo.dims > 0) {
        setOwn(
          out,
          colName,
          pgArrayParser(rawVal, (elem) => (elem === null ? null : scalarParser(elem)))
        );
      } else {
        setOwn(out, colName, scalarParser(rawVal));
      }
    }
    return out;
  }
}

class JsonNull {
  toJSON(): null {
    return null;
  }
  toString(): string {
    return "null";
  }
}

/**
 * The JSON value `null` of a json/jsonb column or cast (`'null'::jsonb`). It is a value and not
 * SQL NULL: `j IS NULL` is false for it, `j = 'null'::jsonb` is true, and it does not make a
 * row comparison unknown. Only the top-level value needs this: a null inside an array or
 * object stays a JavaScript null.
 */
export const JSON_NULL: unknown = Object.freeze(new JsonNull());

/**
 * Coerces a wire value into a comparable JS value for server-side SQL `WHERE` evaluation.
 * (Unlike client `MessageParser`, `numeric` is coerced to `number` so `amount > 10.5` compares numerically.)
 */
export function coerceTypedValue(
  raw: unknown,
  typeName: string,
  dimensions = 0
): unknown {
  if (raw === null || raw === undefined) return null;
  if (dimensions > 0) {
    if (Array.isArray(raw)) return raw;
    if (typeof raw === "string") {
      return pgArrayParser(raw, (elem) =>
        elem === null ? null : coerceTypedValue(elem, typeName, 0)
      );
    }
    return [raw];
  }

  switch (typeName) {
    case "bool": {
      if (typeof raw === "boolean") return raw;
      if (typeof raw === "number") return raw !== 0;
      const s = String(raw).trim().toLowerCase();
      if (s === "t" || s === "true" || s === "1" || s === "yes" || s === "on")
        return true;
      if (s === "f" || s === "false" || s === "0" || s === "no" || s === "off")
        return false;
      return Boolean(raw);
    }
    case "int2":
    case "int4":
    case "oid": {
      if (typeof raw === "number") return raw;
      const n = Number(raw);
      return Number.isNaN(n) ? raw : Math.trunc(n);
    }
    case "int8": {
      if (typeof raw === "bigint") return raw;
      if (typeof raw === "number") return BigInt(Math.trunc(raw));
      try {
        return BigInt(String(raw).trim());
      } catch {
        return raw;
      }
    }
    case "float4": {
      if (typeof raw === "number") return Math.fround(raw);
      const s = String(raw).trim();
      if (s === "NaN") return Number.NaN;
      if (s === "Infinity") return Number.POSITIVE_INFINITY;
      if (s === "-Infinity") return Number.NEGATIVE_INFINITY;
      const n = Number(s);
      return Number.isNaN(n) ? raw : Math.fround(n);
    }
    case "float8":
    case "numeric": {
      if (typeof raw === "number") return raw;
      const s = String(raw).trim();
      if (s === "NaN") return Number.NaN;
      if (s === "Infinity") return Number.POSITIVE_INFINITY;
      if (s === "-Infinity") return Number.NEGATIVE_INFINITY;
      const n = Number(s);
      return Number.isNaN(n) ? raw : n;
    }
    case "json":
    case "jsonb": {
      if (typeof raw === "string") {
        try {
          const parsed: unknown = JSON.parse(raw);
          return parsed === null ? JSON_NULL : parsed;
        } catch {
          return raw;
        }
      }
      return raw;
    }
    default:
      if (raw instanceof Date) {
        return typeName === "date"
          ? raw.toISOString().slice(0, 10)
          : raw.toISOString();
      }
      return typeof raw === "string" ? raw : String(raw);
  }
}
