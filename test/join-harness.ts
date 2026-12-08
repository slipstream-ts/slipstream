/**
 * Shared setup for the join shape suites that run against a real PostgreSQL server.
 */

import { parseLsn } from "../src/offset.ts";
import {
  startElectricServer,
  type ElectricServerConfig,
  type RunningElectricServer,
} from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { RowData, ShapeLogMessage } from "../src/types.ts";
import { LIVE_PG_URL } from "./live-pg.ts";

export type TextRow = Record<string, string | null>;

export interface JoinLog {
  handle: string;
  offset: string;
  schema: Record<string, { type: string; pk_index?: number; not_null?: boolean }>;
  /** Rows by key, after replaying every insert, update and delete in the log. */
  rows: Map<string, RowData>;
  messages: ShapeLogMessage[];
}

export interface JoinHarness {
  readonly schema: string;
  readonly electric: RunningElectricServer;
  /** Errors the server reported for join shapes. A healthy run leaves this empty. */
  readonly shapeErrors: Error[];
  /** Runs one or more statements as the superuser. */
  exec(sql: string): Promise<void>;
  /** Runs a query and returns its rows as text, with the server's display settings. */
  rows(sql: string): Promise<TextRow[]>;
  /** Waits until every join shape reflects everything committed so far. */
  settle(): Promise<void>;
  joinUrl(query: string, extra?: Record<string, string>): string;
  /** Reads a join shape's log from the start over HTTP and replays it. */
  readLog(query: string, extra?: Record<string, string>): Promise<JoinLog>;
  stop(): Promise<void>;
}

export async function waitFor(
  fn: () => boolean | Promise<boolean>,
  what = "condition",
  timeoutMs = 8000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    if (await fn()) return;
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

export async function startJoinHarness(
  name: string,
  config: Partial<ElectricServerConfig> = {}
): Promise<JoinHarness> {
  const tag = `${name}_${Date.now().toString(36)}${Math.floor(Math.random() * 1e4)}`;
  const schema = `ets_${tag}`;
  const slotName = `ets_slot_${tag}`;
  const publicationName = `ets_pub_${tag}`;

  const admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
  await admin.connect();
  await admin.applyDisplaySettings();
  await admin.query(`CREATE SCHEMA "${schema}"`);
  await admin.query(`CREATE TABLE "${schema}".tick (id serial PRIMARY KEY)`);

  const errors: Error[] = [];
  const electric = await startElectricServer({
    port: 0,
    hostname: "127.0.0.1",
    databaseUrl: LIVE_PG_URL,
    slotName,
    publicationName,
    livePollTimeoutMs: 400,
    sseHeartbeatIntervalMs: 300,
    experimentalJoins: true,
    onShapeError: (_handle, error) => errors.push(error),
    ...config,
  });

  const exec = async (sql: string): Promise<void> => {
    await admin.query(sql);
  };
  const rows = async (sql: string): Promise<TextRow[]> => {
    const results = await admin.query(sql);
    return results[results.length - 1]?.rows ?? [];
  };

  // A plain shape on the tick table puts it in the publication. Every `settle` writes to it, so
  // the server always sees a transaction newer than the changes a test is waiting for.
  if (electric.joinManager) {
    const res = await electric.handler(
      new Request(
        `http://test/v1/shape?table=${encodeURIComponent(`"${schema}".tick`)}&offset=-1`
      )
    );
    if (res.status !== 200) throw new Error(`tick shape failed: ${await res.text()}`);
  }

  const joinUrl = (query: string, extra: Record<string, string> = {}): string => {
    const url = new URL(`${electric.url}/v1/join`);
    url.searchParams.set("query", query);
    for (const [k, v] of Object.entries(extra)) url.searchParams.set(k, v);
    return url.toString();
  };

  return {
    schema,
    electric,
    shapeErrors: errors,
    exec,
    rows,
    joinUrl,
    async settle() {
      const [row] = await rows(`SELECT pg_current_wal_lsn()::text AS lsn`);
      const lsn = parseLsn(row!.lsn!);
      await exec(`INSERT INTO "${schema}".tick DEFAULT VALUES`);
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        electric.joinManager!.whenSettled(lsn),
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () =>
              reject(
                new Error(
                  `Join shapes did not settle. Shape errors: ${errors.map((e) => e.message).join("; ") || "none"}`
                )
              ),
            15_000
          );
        }),
      ]).finally(() => clearTimeout(timer));
    },
    async readLog(query, extra = {}) {
      const log: JoinLog = {
        handle: "",
        offset: "-1",
        schema: {},
        rows: new Map(),
        messages: [],
      };
      for (let page = 0; page < 10_000; page++) {
        const url = new URL(joinUrl(query, extra));
        url.searchParams.set("offset", log.offset);
        if (log.handle) url.searchParams.set("handle", log.handle);
        const res = await electric.handler(new Request(url));
        if (res.status !== 200) {
          throw new Error(`GET /v1/join returned ${res.status}: ${await res.text()}`);
        }
        log.handle = res.headers.get("electric-handle")!;
        log.offset = res.headers.get("electric-offset")!;
        const schemaHeader = res.headers.get("electric-schema");
        if (schemaHeader) log.schema = JSON.parse(schemaHeader);
        const messages = (await res.json()) as ShapeLogMessage[];
        let upToDate = res.headers.has("electric-up-to-date");
        for (const message of messages) {
          log.messages.push(message);
          const m = message as {
            key?: string;
            value?: RowData;
            headers: { operation?: string; control?: string };
          };
          if (m.headers.control === "up-to-date") upToDate = true;
          if (!m.key || !m.headers.operation) continue;
          if (m.headers.operation === "delete") {
            log.rows.delete(m.key);
          } else if (m.headers.operation === "insert") {
            log.rows.set(m.key, { ...m.value });
          } else {
            log.rows.set(m.key, { ...(log.rows.get(m.key) ?? {}), ...m.value });
          }
        }
        if (upToDate) return log;
      }
      throw new Error("The join shape log never reached up-to-date");
    },
    async stop() {
      await electric.stop().catch(() => {});
      await admin.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
      await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${publicationName}"`).catch(() => {});
      await admin.close().catch(() => {});
    },
  };
}

/** Rows as a sorted list of JSON strings over the given columns: a multiset that is easy to diff. */
export function canonicalRows(
  rows: Iterable<Record<string, unknown>>,
  columns: string[]
): string[] {
  const out: string[] = [];
  for (const row of rows) {
    out.push(JSON.stringify(columns.map((c) => (row[c] === undefined ? null : row[c]))));
  }
  return out.sort();
}
