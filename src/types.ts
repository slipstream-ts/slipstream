/**
 * Core protocol, WAL, schema, storage, and configuration types for Slipstream.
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
  /** Upper bound for the end LSN of every commit visible in this snapshot. */
  walInsertLsn?: bigint;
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
   * The column's number in the table (`pg_attribute.attnum`), never reused: a column dropped
   * and added back gets a new one. Absent when unknown: metadata stored before the field
   * existed, or read from a replication `Relation` message, which does not carry it.
   */
  attnum?: number;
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
  /** False for nondeterministic ICU collations (e.g. case-insensitive equality). */
  deterministic: boolean;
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
  /** The topmost table this one is a partition of. */
  parent?: QualifiedTable;
  /** Every table this one is a partition of, from the nearest to `parent`. */
  ancestors?: QualifiedTable[];
  /** Every partition below this table, at any depth. */
  children?: QualifiedTable[];
  columns: RelationColumn[];
  /** The database's default collation (used for text literals compared to each other). */
  defaultCollation?: PgCollationInfo;
  /**
   * Set when Postgres cannot publish this table (`is_publishable_class`), so its changes
   * never reach logical replication: a system catalog, an unlogged or a temporary table.
   */
  notSyncable?: "system" | "unlogged" | "temporary";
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
    /**
     * Live queries (`/v1/query`) with `ORDER BY`: orders the row within the result. Order
     * rows by comparing these strings (code units, `a < b`), then by `key`. On every
     * insert and update of such a query.
     */
    sort_key?: string;
    /** Absolute position for clients or queries using positional ordering. */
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
  /** Internal live SQL snapshot hint, including columns used by predicates. */
  snapshotColumns?: { targets: string[]; filters: string[] };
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
  /** End of the commit record (pgoutput `end_lsn`): the position saved once it is applied. */
  lsn: bigint;
  /**
   * Start of the commit record (pgoutput `commit_lsn`). Asking Postgres to stream from
   * here makes it send this commit again, which is how a restart checks that the
   * database still has the history the server applied (see `database-history.ts`).
   */
  commitRecordLsn?: bigint;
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
}

export type PgCanonicalizeResult =
  | { ok: true; text: string | null }
  | { ok: false; error: string };

/** One table of a snapshot that covers several. */
export interface SnapshotTableRequest {
  def: ShapeDefinition;
  knownRelation?: RelationInfo;
}

export interface SnapshotProvider {
  /** One upgrade probe for persisted snapshots that predate WAL insert bounds. */
  getRestoreHorizon?(): Promise<{ lsn: bigint; xid: bigint }>;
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
  /**
   * Reads several tables as of one snapshot, one after the other. `onRowsBatch` gets the
   * table's index in `tables`; all results carry the same `lsn` and `pgSnapshot`. Without
   * it the tables of a query are read one by one, each at its own moment.
   */
  queryTablesSnapshotStream?(
    tables: readonly SnapshotTableRequest[],
    onRowsBatch: (
      index: number,
      rows: RowData[],
      meta: { relation: RelationInfo; lsn: bigint; pgSnapshot?: PgSnapshot }
    ) => void | Promise<void>,
    batchSize?: number
  ): Promise<Array<{ relation: RelationInfo; lsn: bigint; pgSnapshot?: PgSnapshot }>>;
  querySubsetSnapshot?(
    def: ShapeDefinition,
    subset: SubsetParams,
    knownRelation?: RelationInfo
  ): Promise<SubsetSnapshotResult>;
  getRelationInfo?(schema: string, table: string): Promise<RelationInfo | null>;
  getRelationInfoByOid?(oid: number): Promise<RelationInfo | null>;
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
  /**
   * Called for every commit replication delivers, before anything applies it. A commit
   * can arrive before Postgres makes it visible to queries; a provider that implements
   * this waits with each later snapshot until the snapshot shows the commit.
   */
  noteReplicatedCommit?(xid: number): void;
  /** Called once replication starts over from a new slot: no earlier commit needs waiting for. */
  forgetReplicatedCommits?(): void;
  close?(): Promise<void> | void;
}
