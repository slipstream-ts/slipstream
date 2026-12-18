export interface DashboardSample {
  t: number;
  lsnBytesPerSec: number;
  rssBytes: number;
  heapUsedBytes: number;
  eventLoopP99Ms: number;
  liveClients: number;
}

export interface DashboardShapeRow {
  handle: string;
  kind: "shape" | "query";
  executionMode: "stateless" | "dbsp" | null;
  table: string;
  sql: string | null;
  where: string | null;
  columns: string[] | null;
  status: "active" | "hibernated" | "invalidated" | "unloaded";
  /** Materialized rows; may lag behind the log (see `countsAsOfMs`). Null until first counted. */
  rowCount: number | null;
  logEntries: number | null;
  chunkCount: number | null;
  /** When `rowCount`/`chunkCount` were last counted. Counting is throttled to protect the event loop. */
  countsAsOfMs: number | null;
  latestOffset: string;
  createdAtMs: number;
}

export interface DashboardStats {
  now: number;
  replication: {
    enabled: boolean;
    connected: boolean;
    slotName: string | null;
    publicationName: string | null;
    lastAppliedLsn: string;
    lsnBytesPerSec: number;
  };
  runtime: {
    runtime: string;
    pid: number;
    uptimeSec: number;
    rssBytes: number;
    heapUsedBytes: number;
    heapTotalBytes: number;
    externalBytes: number;
    cpuPercent: number;
    eventLoop: { meanMs: number; p99Ms: number; maxMs: number };
    openConnections: number | null;
    liveClients: { longPoll: number; sse: number };
  };
  storage: {
    kind: "sqlite" | "memory" | "custom";
    path: string | null;
    fileBytes: number | null;
    walBytes: number | null;
  };
  shapes: { total: number; truncated: boolean; rows: DashboardShapeRow[] };
  history: DashboardSample[];
}

export interface PostgresHealth {
  enabled: boolean;
  error?: string;
  server?: {
    current_lsn?: string;
    wal_level?: string;
    server_version?: string;
  } | null;
  slot?: {
    name: string | null;
    exists: boolean;
    active?: boolean;
    activePid?: string | null;
    walStatus?: string | null;
    restartLsn?: string | null;
    confirmedFlushLsn?: string | null;
    retainedBytes?: number | null;
    lagBytes?: number | null;
  };
  publication?: {
    name: string | null;
    exists: boolean;
    allTables?: boolean;
    tables?: Array<{ table: string; replicaIdentity: string | null }>;
  };
}
