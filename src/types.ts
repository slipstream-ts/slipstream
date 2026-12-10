/**
 * Core protocol, WAL, schema, storage, and configuration types for electric-ts.
 * Aligned 1:1 with upstream ElectricSQL (`packages/sync-service` & `@electric-sql/client`).
 */

export type ReplicaMode = "default" | "full";

export type LogMode = "full" | "changes_only";

export type ChangeOperation = "insert" | "update" | "delete";

export type ControlAction =
  | "up-to-date"
  | "must-refetch"
  | "snapshot-end"
  | "subset-end";

/**
 * Offset inside a Shape Log:
 * - `"-1"`: Before initial snapshot (request from beginning of log)
 * - `"now"`: Skip historical entries and start from current log tip
 * - `"0_0"` .. `"0_<n>"` .. `"0_inf"`: Initial snapshot chunks
 * - `"<txLsn>_<opIndex>"` / `"<txLsn>_inf"`: Post-snapshot WAL change entries
 */
export type ShapeOffset =
  | "-1"
  | "now"
  | `${string}_${number}`
  | `${string}_inf`;

/**
 * Transaction visibility metadata from PostgreSQL (`pg_current_snapshot()`).
 * Wire-serialized as decimal strings because `xid8` values are uint64.
 */
export interface PostgresSnapshotWire {
  xmin: string;
  xmax: string;
  xip_list: string[];
}

export interface PgSnapshot {
  xmin: bigint;
  xmax: bigint;
  xipList: bigint[];
}

export interface SnapshotMetadata extends PostgresSnapshotWire {
  snapshot_mark: number;
  database_lsn: string;
}

/**
 * Subquery move-in / move-out tag and pattern types.
 */
export type MoveTag = string;

export interface MovePattern {
  pos: number;
  value: string;
}

/**
 * Structured subset query expression AST (`subset__where_expr` / `where_expr`).
 */
export type SerializedExpression =
  | { type: "ref"; column: string }
  | { type: "val"; paramIndex: number }
  | { type: "func"; name: string; args: SerializedExpression[] };

/**
 * Structured ORDER BY clause (`subset__order_by_expr` / `order_by_expr`).
 */
export interface SerializedOrderByClause {
  column: string;
  direction?: "asc" | "desc";
  nulls?: "first" | "last";
}

export interface SubsetParams {
  where?: string;
  params?: Record<string, unknown>;
  limit?: number;
  offset?: number;
  orderBy?: string;
  whereExpr?: SerializedExpression;
  orderByExpr?: SerializedOrderByClause[];
  method?: "GET" | "POST";
}

/**
 * Column schema descriptor serialized into the `electric-schema` HTTP header.
 * Matches `Electric.Schema` (`packages/sync-service/lib/electric/schema.ex`).
 */
export interface ColumnSchema {
  type: string;
  dims?: number;
  pk_index?: number;
  not_null?: boolean;
  max_length?: number;
  length?: number;
  precision?: number;
  scale?: number;
  fields?: string;
  type_mod?: number;
}

export type ShapeSchema = Record<string, ColumnSchema>;

/**
 * Internal table relation metadata learned from Postgres catalog or pgoutput `Relation` messages.
 */
export interface RelationColumn {
  name: string;
  typeOid: number;
  typeName: string;
  typeMod: number;
  isKey: boolean;
  pkIndex?: number;
  notNull?: boolean;
  dimensions?: number;
  isBuiltinType?: boolean;
  /** The column's type is an enum (pg_type.typtype 'e'), from the catalog. */
  isEnum?: boolean;
  isGenerated?: boolean;
  /** Schema of a user-defined type (enum, domain, ...), for building casts to it. */
  typeSchema?: string;
  /**
   * False when the type's unqualified name does not refer to it on the catalog connection's
   * search_path (`pg_type_is_visible`), so `::name` in a where clause is a different type or
   * none. Absent for built-in types and for metadata that predates the field.
   */
  typeVisible?: boolean;
  /**
   * Labels of an enum type in sort order (`pg_enum.enumsortorder`). Enum values compare by
   * this order, not by their text. For an enum[] column these are the element type's labels.
   */
  enumLabels?: string[];
  /** Effective collation of a collatable (text-like) column, from the catalog. */
  collation?: PgCollationInfo;
  /**
   * For a domain (or an array of one) whose base type the where evaluator models: that base
   * type's name (`numeric`, `text`, `citext`, ...). Filters evaluate the column as the base
   * type. Absent for other types and for metadata from before catalog version 4.
   */
  baseTypeName?: string;
  /**
   * The column holds a composite (row) value. `IS NULL` on a row is true when every field is
   * null, so the evaluator can't treat it as a scalar. From catalog version 4.
   */
  isComposite?: true;
}

/**
 * What the WHERE evaluator needs to know about a Postgres collation. JS compares strings by
 * code unit/code point, which only matches Postgres under "C"-style collations.
 */
export interface PgCollationInfo {
  /** Collation (or database locale) name, for error messages. */
  name: string;
  /** Text sorts by code point / UTF-8 byte order ("C", "POSIX", builtin "C.UTF-8"). */
  byteOrder: boolean;
  /** lower()/upper()/ILIKE only fold ASCII letters ("C"/"POSIX" ctype). */
  asciiCase: boolean;
  /**
   * How lower()/upper()/ILIKE map case (see `src/where/case-mapping.ts`): "ascii" for a "C"
   * ctype, "simple" (one character to one) for libc and builtin "C.UTF-8", "full" for ICU and
   * builtin "PG_UNICODE_FAST". Absent in metadata stored before catalog version 3.
   */
  caseRules?: "ascii" | "simple" | "full";
  /**
   * Postgres' builtin provider ("C.UTF-8"): initcap() starts a word wherever Unicode letters
   * and ASCII digits start or stop, where libc follows the previous character.
   */
  builtinProvider?: true;
  /** Language whose own case rules apply ("tr", "az", "lt"), if any. */
  caseLanguage?: string;
  /** False for nondeterministic ICU collations (e.g. case-insensitive equality). */
  deterministic: boolean;
  /**
   * The column uses the database's default collation. When an expression mixes it with a
   * column of another collation, Postgres uses the other one (`c || s` has c's collation).
   */
  databaseDefault?: true;
}

export interface QualifiedTable {
  oid?: number;
  schema: string;
  table: string;
}

export interface RelationInfo {
  oid: number;
  schema: string;
  table: string;
  replicaIdentity: "d" | "n" | "f" | "i";
  relkind?: "r" | "p";
  parent?: QualifiedTable;
  children?: QualifiedTable[];
  columns: RelationColumn[];
  /** The database's default collation (used for text literals compared to each other). */
  defaultCollation?: PgCollationInfo;
  /**
   * Version of the catalog introspection that produced this metadata. Shapes persist their
   * relation, so this tells a restored shape whether fields added later (2: `enumLabels`)
   * would be present if they applied.
   */
  catalogVersion?: number;
}

export type RowData = Record<string, unknown>;

/**
 * Data change message in a Shape Log JSON response array.
 * Matches `Electric.LogItems` (`packages/sync-service/lib/electric/log_items.ex`).
 */
export interface ChangeMessage {
  key: string;
  value: RowData;
  old_value?: RowData;
  headers: {
    operation: ChangeOperation;
    relation?: [string, string];
    txids?: number[];
    lsn?: string;
    op_position?: number;
    last?: boolean;
    key_change_to?: string;
    key_change_from?: string;
    tags?: MoveTag[];
    removed_tags?: MoveTag[];
    active_conditions?: boolean[];
    snapshot_mark?: number;
    is_move_in?: boolean;
  };
  offset: `${string}_${number}` | `${string}_inf`;
}

/**
 * Control message in a Shape Log JSON response array.
 */
export interface ControlMessage {
  headers: {
    control: ControlAction;
    global_last_seen_lsn?: string;
    xmin?: string;
    xmax?: string;
    xip_list?: string[];
    snapshot_mark?: number;
    database_lsn?: string;
    [key: string]: unknown;
  };
  offset?: `${string}_${number}` | `${string}_inf`;
}

/**
 * Subquery move-out / move-in event message in a Shape Log JSON response array.
 */
export interface EventMessage {
  headers: {
    event: "move-out" | "move-in";
    patterns: MovePattern[];
    txids?: number[];
    lsn?: string;
  };
  offset?: `${string}_${number}` | `${string}_inf`;
}

export type ShapeLogMessage = ChangeMessage | ControlMessage | EventMessage;

export function isControlMessage(msg: ShapeLogMessage): msg is ControlMessage {
  return "control" in msg.headers;
}

export function isEventMessage(msg: ShapeLogMessage): msg is EventMessage {
  return "event" in msg.headers;
}

export function isChangeMessage(msg: ShapeLogMessage): msg is ChangeMessage {
  return "operation" in msg.headers;
}

export function isUpToDateMessage(msg: ShapeLogMessage): msg is ControlMessage {
  return isControlMessage(msg) && msg.headers.control === "up-to-date";
}

/**
 * Canonical definition of a Shape subscription.
 */
export interface ShapeDefinition {
  schema: string;
  table: string;
  where?: string;
  params?: Record<string, unknown>;
  /**
   * Set by the server, never by a request, and not part of the shape's identity: the
   * Postgres-canonical text of each constant in `where` that is compared with a date/time,
   * interval, uuid, enum or bytea value (see `src/where/constants.ts`). Persisted with the
   * shape so a restart restores the filter without asking Postgres again.
   */
  whereConstants?: Record<string, string | null>;
  columns?: string[];
  replica: ReplicaMode;
  logMode?: LogMode;
}

/**
 * Decoded WAL operation inside a committed Postgres transaction.
 */
export type WalChange =
  | {
      kind: "insert";
      relation: RelationInfo;
      newRow: RowData;
    }
  | {
      kind: "update";
      relation: RelationInfo;
      oldRow: RowData | null;
      keyRow: RowData | null;
      newRow: RowData;
      unchangedToastColumns: Set<string>;
    }
  | {
      kind: "delete";
      relation: RelationInfo;
      oldRow: RowData | null;
      keyRow: RowData | null;
    }
  | {
      kind: "truncate";
      relations: RelationInfo[];
      cascade: boolean;
      restartIdentity: boolean;
    };

/**
 * Atomic committed transaction emitted by the WAL ingestor.
 */
export interface CommittedTransaction {
  xid: number;
  lsn: bigint;
  commitTimestampUs: bigint;
  changes: WalChange[];
}

/**
 * Snapshot query result returned when initializing a new Shape from Postgres.
 */
export interface TableSnapshot {
  relation: RelationInfo;
  lsn: bigint;
  pgSnapshot?: PgSnapshot;
  rows: RowData[];
}

export interface SubsetSnapshotResult {
  relation: RelationInfo;
  lsn: bigint;
  pgSnapshot: PgSnapshot;
  rows: RowData[];
}

/**
 * Pluggable snapshot provider so ShapeManager works against live Postgres
 * or an in-memory/mock database in tests.
 */
export interface PgCanonicalizeRequest {
  /** Input text, as it would appear in a quoted literal or a bound parameter. */
  value: string;
  /** SQL name of the target type, already quoted where needed (`date`, `"public"."mood"`). */
  type: string;
  /** SQL name of the type `value` is first read as; omitted for an untyped literal. */
  from?: string;
  /** The target (and `from`) is an array of the type. */
  isArray: boolean;
  /**
   * Answer with the value as Postgres prints it in a row (its output function) instead of its
   * cast to text, which differs for inet (`10.0.0.1/32` vs `10.0.0.1`).
   */
  output?: boolean;
}

export type PgCanonicalizeResult =
  | { ok: true; text: string | null }
  | { ok: false; error: string };

export interface SnapshotProvider {
  queryTableSnapshot(def: ShapeDefinition): Promise<TableSnapshot>;
  queryTableSnapshotStream?(
    def: ShapeDefinition,
    onRowsBatch: (
      rows: RowData[],
      meta: { relation: RelationInfo; lsn: bigint; pgSnapshot?: PgSnapshot }
    ) => void | Promise<void>,
    batchSize?: number,
    knownRelation?: RelationInfo
  ): Promise<{ relation: RelationInfo; lsn: bigint; pgSnapshot?: PgSnapshot }>;
  querySubsetSnapshot?(
    def: ShapeDefinition,
    subset: SubsetParams,
    knownRelation?: RelationInfo
  ): Promise<SubsetSnapshotResult>;
  getRelationInfo?(schema: string, table: string): Promise<RelationInfo | null>;
  getRelationInfoByOid?(oid: number): Promise<RelationInfo | null>;
  /** The database's default collation, for queries that read no table. */
  getDatabaseDefaultCollation?(): Promise<PgCollationInfo | undefined>;
  /**
   * Converts each value to the text Postgres prints for it in the given type
   * (`$1::type::text`), with the session settings snapshots and replication use. A value
   * Postgres rejects comes back as an error, not a rejection of the whole call.
   */
  canonicalizeValues?(requests: readonly PgCanonicalizeRequest[]): Promise<PgCanonicalizeResult[]>;
  queryRows?(
    schema: string,
    table: string,
    where?: string,
    params?: unknown[]
  ): Promise<{ relation: RelationInfo; lsn: bigint; pgSnapshot: PgSnapshot; rows: RowData[] }>;
  close?(): Promise<void> | void;
}
