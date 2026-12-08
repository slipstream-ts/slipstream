/**
 * Runs the join engine's read queries against Postgres.
 *
 * Each `read` call is one `REPEATABLE READ READ ONLY` transaction, so the probes and the re-query
 * of one pass all see the same database state, and that state's snapshot is known.
 */

import { parseLsn } from "../offset.ts";
import { parsePgSnapshot } from "../pg/xid.ts";
import {
  PostgresQueryError,
  PostgresWireClient,
  type PgTransportStream,
} from "../pg/wire.ts";
import type { PgSnapshot } from "../types.ts";
import type { SqlStatement } from "./plan.ts";

export type JoinResultRow = Record<string, string | null>;

/**
 * True when Postgres rejected the statement itself, so running it again cannot help. Connection
 * trouble, cancelled statements, shutdowns and resource limits are not that.
 */
export function isPermanentQueryError(err: unknown): boolean {
  return err instanceof PostgresQueryError && !/^(08|40|53|57|58)/.test(err.code);
}

export interface JoinQuerySession {
  readonly lsn: bigint;
  readonly pgSnapshot: PgSnapshot;
  query(statement: SqlStatement): Promise<JoinResultRow[]>;
  queryBatches(
    statement: SqlStatement,
    batchSize: number,
    onBatch: (rows: JoinResultRow[]) => void | Promise<void>
  ): Promise<void>;
}

export interface JoinQueryRunner {
  read<T>(fn: (session: JoinQuerySession) => Promise<T>): Promise<T>;
  close(): Promise<void>;
}

export interface PgJoinQueryRunnerOptions {
  databaseUrl: string;
  pgStreamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  maxConnections?: number;
  /** Server-side limit for one join query. 0 disables it. */
  statementTimeoutMs?: number;
}

export class PgJoinQueryRunner implements JoinQueryRunner {
  private readonly databaseUrl: string;
  private readonly streamFactory?: () => PgTransportStream | Promise<PgTransportStream>;
  private readonly maxConnections: number;
  private readonly statementTimeoutMs: number;
  private readonly idle: PostgresWireClient[] = [];
  /** Every open connection, idle or in use, so shutdown can end running queries too. */
  private readonly all = new Set<PostgresWireClient>();
  private readonly waiters: Array<{
    resolve: (client: PostgresWireClient) => void;
    reject: (err: Error) => void;
  }> = [];
  private open = 0;
  private closed = false;

  constructor(options: PgJoinQueryRunnerOptions) {
    this.databaseUrl = options.databaseUrl;
    this.streamFactory = options.pgStreamFactory;
    this.maxConnections = Math.max(1, options.maxConnections ?? 2);
    this.statementTimeoutMs = Math.max(0, Math.floor(options.statementTimeoutMs ?? 120_000));
  }

  private async connect(): Promise<PostgresWireClient> {
    const client = PostgresWireClient.fromUrl(this.databaseUrl, false, this.streamFactory);
    this.all.add(client);
    try {
      await client.connect();
      await client.applyDisplaySettings();
      await client.query("SET standard_conforming_strings = on");
      await client.query(`SET statement_timeout = ${this.statementTimeoutMs}`);
      if (this.closed) throw new Error("Join query runner is closed");
    } catch (err) {
      this.all.delete(client);
      await client.close().catch(() => {});
      throw err;
    }
    return client;
  }

  private async acquire(): Promise<PostgresWireClient> {
    if (this.closed) throw new Error("Join query runner is closed");
    while (this.idle.length > 0) {
      const client = this.idle.pop()!;
      if (client.isConnected) {
        client.ref();
        return client;
      }
      this.all.delete(client);
      this.open--;
    }
    if (this.open < this.maxConnections) {
      this.open++;
      try {
        return await this.connect();
      } catch (err) {
        this.open--;
        this.wakeWaiter();
        throw err;
      }
    }
    return new Promise<PostgresWireClient>((resolve, reject) => {
      this.waiters.push({ resolve, reject });
    });
  }

  private wakeWaiter(): void {
    const waiter = this.waiters.shift();
    if (!waiter) return;
    this.acquire().then(waiter.resolve, waiter.reject);
  }

  private async release(client: PostgresWireClient, healthy: boolean): Promise<void> {
    if (!healthy || this.closed || !client.isConnected) {
      this.open--;
      this.all.delete(client);
      await client.close().catch(() => {});
      if (!this.closed) this.wakeWaiter();
      return;
    }
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter.resolve(client);
      return;
    }
    client.unref();
    this.idle.push(client);
  }

  async read<T>(fn: (session: JoinQuerySession) => Promise<T>): Promise<T> {
    const client = await this.acquire();
    let healthy = true;
    // Set when a batch callback throws mid-result. The connection is then part-way through a
    // portal, so it is closed instead of reused.
    let abandonedPortal = false;
    try {
      await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
      const ctx = await client.query(
        "SELECT pg_current_wal_lsn() AS lsn, pg_current_snapshot()::text AS snapshot"
      );
      const row = ctx[0]?.rows[0];
      const session: JoinQuerySession = {
        lsn: parseLsn(row?.lsn ?? "0/0"),
        pgSnapshot: row?.snapshot
          ? parsePgSnapshot(row.snapshot)
          : { xmin: 0n, xmax: 0n, xipList: [] },
        async query(statement) {
          const res = await client.queryParams(statement.sql, statement.params);
          return res[res.length - 1]?.rows ?? [];
        },
        async queryBatches(statement, batchSize, onBatch) {
          await client.queryPortalBatches(
            statement.sql,
            statement.params,
            batchSize,
            async (rows) => {
              try {
                await onBatch(rows);
              } catch (err) {
                abandonedPortal = true;
                throw err;
              }
            }
          );
        },
      };
      const result = await fn(session);
      await client.query("COMMIT");
      return result;
    } catch (err) {
      try {
        if (client.isConnected && !abandonedPortal && !this.closed) {
          await client.query("ROLLBACK");
        } else {
          healthy = false;
        }
      } catch {
        healthy = false;
      }
      throw err;
    } finally {
      await this.release(client, healthy);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const waiter of this.waiters.splice(0)) {
      waiter.reject(new Error("Join query runner is closed"));
    }
    this.idle.length = 0;
    // Closing a connection that is running a query makes that query fail in `read`, which then
    // releases it. Nothing keeps running after shutdown.
    const clients = Array.from(this.all);
    this.all.clear();
    await Promise.allSettled(clients.map((c) => c.close()));
  }
}
