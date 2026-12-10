/**
 * Canonical Shape keys, RFC-4180 column list parsing, row primary-key formatting,
 * and `Electric.Schema` serialization.
 */

import { createHash } from "node:crypto";
import { applyTypeModifierToSchema, isBuiltinPgTypeName } from "../pg/oids.ts";
import type {
  ColumnSchema,
  RelationColumn,
  RelationInfo,
  RowData,
  ShapeDefinition,
  ShapeSchema,
} from "../types.ts";

export class ShapeValidationError extends Error {
  public readonly field: string;
  public readonly reasons: string[];

  constructor(field: string, reason: string | string[]) {
    const reasons = Array.isArray(reason) ? reason : [reason];
    super(reasons[0] ?? "Invalid request");
    this.name = "ShapeValidationError";
    this.field = field;
    this.reasons = reasons;
  }
}

/**
 * Parses a table parameter like `"items"`, `"public.items"`, or `"\"my.schema\".\"my.table\""`
 * into `{ schema, table }`, rejecting empty/zero-length delimited identifiers.
 */
export function parseTableIdentifier(
  rawTable: string,
  explicitSchema?: string
): {
  schema: string;
  table: string;
} {
  if (!rawTable || rawTable.trim() === "") {
    throw new ShapeValidationError("table", "can't be blank");
  }

  if (explicitSchema !== undefined) {
    const schema = parseSingleIdentifier(explicitSchema, "schema");
    const table = parseSingleIdentifier(rawTable, "table");
    return { schema, table };
  }

  const parts = splitQualifiedIdentifier(rawTable, "table");
  if (parts.length === 1) {
    return { schema: "public", table: parts[0]! };
  }
  if (parts.length === 2) {
    return { schema: parts[0]!, table: parts[1]! };
  }
  throw new ShapeValidationError(
    "table",
    `Invalid table identifier: "${rawTable}"`
  );
}

function parseSingleIdentifier(raw: string, field: string): string {
  const trimmed = raw.trim();
  if (!trimmed) {
    throw new ShapeValidationError(
      field,
      "Invalid zero-length delimited identifier"
    );
  }
  if (trimmed.startsWith('"')) {
    if (!trimmed.endsWith('"') || trimmed.length < 2) {
      throw new ShapeValidationError(field, "Unterminated quoted identifier");
    }
    const unquoted = trimmed.slice(1, -1).replace(/""/g, '"');
    if (unquoted.length === 0) {
      throw new ShapeValidationError(
        field,
        "Invalid zero-length delimited identifier"
      );
    }
    return unquoted;
  }
  return trimmed;
}

function splitQualifiedIdentifier(input: string, field: string): string[] {
  const parts: string[] = [];
  let current = "";
  let inQuotes = false;
  let wasQuoted = false;

  for (let i = 0; i < input.length; i++) {
    const ch = input[i]!;
    if (inQuotes) {
      if (ch === '"') {
        if (input[i + 1] === '"') {
          current += '"';
          i++;
        } else {
          inQuotes = false;
        }
      } else {
        current += ch;
      }
    } else if (ch === '"') {
      inQuotes = true;
      wasQuoted = true;
    } else if (ch === ".") {
      if (current.length === 0) {
        throw new ShapeValidationError(
          field,
          "Invalid zero-length delimited identifier"
        );
      }
      parts.push(wasQuoted ? current : current.trim());
      current = "";
      wasQuoted = false;
    } else {
      current += ch;
    }
  }

  if (inQuotes) {
    throw new ShapeValidationError(field, "Unterminated quoted identifier");
  }
  if (current.length === 0) {
    throw new ShapeValidationError(
      field,
      "Invalid zero-length delimited identifier"
    );
  }
  parts.push(wasQuoted ? current : current.trim());
  return parts;
}

/**
 * Parses a comma-separated `columns` parameter supporting RFC-4180 double-quoting
 * for column names containing commas, quotes, or spaces (e.g. `id,"has,comma","has""quote"`).
 */
export function parseColumnsParameter(raw: string | unknown[]): string[] {
  if (Array.isArray(raw)) {
    if (raw.length === 0) {
      throw new ShapeValidationError(
        "columns",
        "Invalid zero-length delimited identifier"
      );
    }
    return raw.map((item) => {
      if (typeof item !== "string" || item.length === 0) {
        throw new ShapeValidationError(
          "columns",
          "Invalid zero-length delimited identifier"
        );
      }
      return item;
    });
  }

  if (raw.length === 0) {
    throw new ShapeValidationError(
      "columns",
      "Invalid zero-length delimited identifier"
    );
  }

  const cols: string[] = [];
  let i = 0;
  const n = raw.length;

  while (i <= n) {
    if (i === n) {
      // Trailing comma e.g. `id,`
      throw new ShapeValidationError(
        "columns",
        "Invalid zero-length delimited identifier"
      );
    }

    if (raw[i] === '"') {
      i++; // skip opening quote
      let val = "";
      let closed = false;
      while (i < n) {
        if (raw[i] === '"') {
          if (raw[i + 1] === '"') {
            val += '"';
            i += 2;
          } else {
            i++;
            closed = true;
            break;
          }
        } else {
          val += raw[i++]!;
        }
      }
      if (!closed || val.length === 0) {
        throw new ShapeValidationError(
          "columns",
          "Invalid zero-length delimited identifier"
        );
      }
      cols.push(val);
      if (i === n) break;
      if (raw[i] !== ",") {
        throw new ShapeValidationError(
          "columns",
          `Unexpected character '${raw[i]}' after quoted column`
        );
      }
      i++; // consume comma and loop to next column
    } else {
      let val = "";
      while (i < n && raw[i] !== ",") {
        val += raw[i++]!;
      }
      const trimmed = val.trim();
      if (trimmed.length === 0) {
        throw new ShapeValidationError(
          "columns",
          "Invalid zero-length delimited identifier"
        );
      }
      cols.push(trimmed);
      if (i === n) break;
      i++; // consume comma
    }
  }

  return cols;
}

/**
 * Computes a deterministic canonical key string for a `ShapeDefinition`.
 */
export function computeShapeKey(def: ShapeDefinition): string {
  const normalizedParams: Record<string, unknown> = {};
  if (def.params) {
    for (const k of Object.keys(def.params).sort()) {
      normalizedParams[k] = def.params[k];
    }
  }

  const normalizedColumns = def.columns
    ? Array.from(new Set(def.columns)).sort()
    : null;

  const payload = JSON.stringify({
    schema: def.schema,
    table: def.table,
    where: def.where?.trim() || null,
    params: Object.keys(normalizedParams).length > 0 ? normalizedParams : null,
    columns: normalizedColumns,
    replica: def.replica,
  });

  const digest = createHash("sha256").update(payload).digest("hex").slice(0, 24);
  return `${def.schema}.${def.table}:${digest}`;
}

interface CachedRelationKeyMeta {
  keyCols: RelationColumn[];
  escapedPrefix: string;
}

const relationKeyMetaCache = new WeakMap<RelationInfo, CachedRelationKeyMeta>();

function getRelationKeyMeta(relation: RelationInfo): CachedRelationKeyMeta {
  let meta = relationKeyMetaCache.get(relation);
  if (!meta) {
    const keyCols = relation.columns.filter((c) => c.isKey);
    // Without a key, a row is identified by its values. Generated columns are left out:
    // they follow from the others, and logical replication does not carry them (#112),
    // so a key that included them would differ between the snapshot and the stream.
    const valueCols = relation.columns.filter((c) => !c.isGenerated);
    meta = {
      keyCols:
        keyCols.length > 0
          ? keyCols
          : valueCols.length > 0
            ? valueCols
            : relation.columns,
      escapedPrefix: `${escapeKeySegment(relation.schema)}.${escapeKeySegment(relation.table)}`,
    };
    relationKeyMetaCache.set(relation, meta);
  }
  return meta;
}

/**
 * Builds Electric's canonical row key: `"schema"."table"/"pkVal1"/"pkVal2"`.
 */
export function buildRowKey(relation: RelationInfo, row: RowData): string {
  const { keyCols, escapedPrefix } = getRelationKeyMeta(relation);
  if (keyCols.length === 1) {
    const val = row[keyCols[0]!.name];
    const seg =
      val === null || val === undefined ? "NULL" : escapeKeySegment(String(val));
    return `${escapedPrefix}/${seg}`;
  }
  let out = escapedPrefix;
  for (let i = 0; i < keyCols.length; i++) {
    const val = row[keyCols[i]!.name];
    out +=
      "/" +
      (val === null || val === undefined
        ? "NULL"
        : escapeKeySegment(String(val)));
  }
  return out;
}

export function getEffectiveKeyColumns(
  relation: RelationInfo
): RelationColumn[] {
  return getRelationKeyMeta(relation).keyCols;
}

function escapeKeySegment(seg: string): string {
  if (!seg.includes('"') && !seg.includes("/")) {
    return `"${seg}"`;
  }
  const escaped = seg.replace(/"/g, '""').replace(/\//g, "\\/");
  return `"${escaped}"`;
}

/**
 * Validates and resolves the set of projected columns for a Shape.
 * Matches upstream `Electric.Shapes.Shape.Validators`: requires all PK columns to be included
 * when `columns` is explicitly specified!
 */
export function resolveProjectedColumns(
  relation: RelationInfo,
  requestedColumns?: string[]
): Set<string> | null {
  if (!requestedColumns || requestedColumns.length === 0) {
    return null; // All columns
  }

  const validNames = new Set(relation.columns.map((c) => c.name));
  const projected = new Set<string>();

  for (const col of requestedColumns) {
    if (!validNames.has(col)) {
      throw new ShapeValidationError(
        "columns",
        `Column "${col}" does not exist on table "${relation.schema}"."${relation.table}"`
      );
    }
    projected.add(col);
  }

  const pkCols = relation.columns.filter((c) => c.isKey).map((c) => c.name);
  const missingPks = pkCols.filter((pk) => !projected.has(pk));
  if (missingPks.length > 0) {
    throw new ShapeValidationError(
      "columns",
      `The list of columns must include all primary key columns, missing: ${missingPks.join(", ")}`
    );
  }

  return projected;
}

/**
 * Serializes `RelationInfo` into the `electric-schema` header object
 * matching `Electric.Schema.from_column_info/2` (`packages/sync-service/lib/electric/schema.ex`).
 */
export function buildShapeSchema(
  relation: RelationInfo,
  projectedColumns: Set<string> | null
): ShapeSchema {
  const schema: ShapeSchema = {};
  for (const col of relation.columns) {
    if (projectedColumns && !projectedColumns.has(col.name)) {
      continue;
    }
    const entry: ColumnSchema = {
      type: col.typeName,
    };
    if (col.dimensions && col.dimensions > 0) {
      entry.dims = col.dimensions;
    }
    if (col.pkIndex !== undefined) {
      entry.pk_index = col.pkIndex;
    }
    if (col.notNull) {
      entry.not_null = true;
    }
    const isBuiltin = col.isBuiltinType ?? isBuiltinPgTypeName(col.typeName);
    applyTypeModifierToSchema(entry, col.typeName, col.typeMod, isBuiltin);
    schema[col.name] = entry;
  }
  return schema;
}

/**
 * Why no shape can follow `relation`, as a sentence for a 400 response, or undefined when
 * Postgres can publish it. Postgres writes no logical replication for system catalogs,
 * unlogged tables or temporary tables, so a snapshot of them could never be kept current.
 */
export function notSyncableMessage(relation: RelationInfo): string | undefined {
  const name = `"${relation.schema}"."${relation.table}"`;
  switch (relation.notSyncable) {
    case "system":
      return `Table ${name} is a system table. Postgres does not publish changes to system tables, so it cannot be synced.`;
    case "unlogged":
      return `Table ${name} is unlogged. Postgres does not publish changes to unlogged tables, so it cannot be synced.`;
    case "temporary":
      return `Table ${name} is a temporary table. Postgres does not publish changes to temporary tables, so it cannot be synced.`;
    default:
      return undefined;
  }
}

/**
 * The generated columns a shape reads: the ones it returns (every column when `columns`
 * is not given) and the ones its where clause looks at. Postgres before 18 never sends
 * generated columns in logical replication, and 18 sends stored ones only when the
 * publication asks for them, so a shape holding one would keep the snapshot's value.
 */
export function generatedColumnsRead(
  relation: RelationInfo,
  requestedColumns: readonly string[] | undefined,
  whereColumns: Iterable<string>
): { stored: string[]; virtual: string[]; inWhere: boolean } {
  const stored: string[] = [];
  const virtual: string[] = [];
  let inWhere = false;
  if (!relation.columns.some((c) => c.isGenerated)) {
    return { stored, virtual, inWhere };
  }
  const where = new Set(whereColumns);
  const projected =
    requestedColumns && requestedColumns.length > 0
      ? new Set(requestedColumns)
      : null;
  for (const col of relation.columns) {
    if (!col.isGenerated) continue;
    const read = !projected || projected.has(col.name) || where.has(col.name);
    if (!read) continue;
    if (where.has(col.name)) inWhere = true;
    (col.isVirtual ? virtual : stored).push(col.name);
  }
  return { stored, virtual, inWhere };
}

/** The 400 message for a shape that reads generated columns Postgres will not replicate. */
export function generatedColumnsMessage(
  relation: RelationInfo,
  columns: readonly string[],
  virtual: boolean
): string {
  const list = columns.map((c) => `"${c}"`).join(", ");
  const plural = columns.length > 1;
  const others = relation.columns
    .filter((c) => !c.isGenerated)
    .map((c) => (/^[a-z_][a-z0-9_]*$/.test(c.name) ? c.name : `"${c.name.replace(/"/g, '""')}"`));
  const why = virtual
    ? "Postgres never sends virtual generated columns in logical replication"
    : "Postgres sends generated columns in logical replication only from version 18, and only when the publication sets publish_generated_columns = stored";
  const hint =
    others.length > 0
      ? ` Leave ${plural ? "them" : "it"} out with the columns parameter (for example columns=${others.join(",")}) and out of the where clause.`
      : "";
  return `Column${plural ? "s" : ""} ${list} ${plural ? "are" : "is"} generated. ${why}, so a shape could not keep ${plural ? "them" : "it"} up to date.${hint}`;
}
