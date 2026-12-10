/**
 * After a schema change, a client holds what Postgres holds, or is told to start over.
 *
 * A migration changes what a shape means: a column listed in `columns` is renamed away
 * and another takes its name, the column in `where` is dropped, a table is dropped
 * because its data has to go. If the server keeps answering from what it stored before,
 * clients are handed data that no longer exists in the database, under a definition that
 * no longer says what it said. Deleted data that is still served is a disclosure; a
 * filter evaluated against the wrong column is a scope escape.
 *
 * Each case gets its own table, one client on `/v1/shape` and one on `/v1/query`. The
 * change is made while the server runs, and again while it is down (a deploy in the
 * middle of a migration). Then two clients are compared with Postgres, value by value:
 * the one that was following, and one that arrives new. Where the definition is no
 * longer valid in Postgres, both must be refused.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, messagesOf, openAdmin, qs, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const UNANNOUNCED =
  "Postgres announces a schema change on the replication stream only with the next write to the table, and never announces a dropped table; until then the server answers from what it stored (#102)";

/**
 * How long a schema change that Postgres does not announce may go unnoticed. The server
 * can only find such a change by looking, so it gets time for a look; the setting below
 * asks it to look often (a server that does not know the setting ignores it).
 */
const NOTICED_WITHIN_MS = 8_000;
const SERVER_ENV = { ELECTRIC_INSECURE: "true", ELECTRIC_SCHEMA_CHECK_INTERVAL_MS: "500" };

type Route = "/v1/shape" | "/v1/query";
type When = "running" | "down";

interface Scenario {
  name: string;
  columns?: string;
  where?: string;
  /** `{t}` is the table, `{pk}` its primary key constraint, `{r}` a second name for it. */
  ddl: string[];
  /** Writes after the change. Empty: nothing touches the table again. */
  dml: string[];
  /** Cases the server gets wrong today. */
  gap?: (when: When) => boolean;
  /**
   * While the server runs, checked on a server of its own. Any schema change the server
   * does hear about (on another table) makes it look at all of them again, and a quiet
   * deployment has no such event.
   */
  alone?: boolean;
}

const UPDATE_ONE = `UPDATE {t} SET val = 'changed' WHERE id = 1`;

const SCENARIOS: Scenario[] = [
  {
    name: "the table is dropped",
    ddl: [`DROP TABLE {t}`],
    dml: [],
    gap: (when) => when === "running",
    alone: true,
  },
  {
    name: "the table is dropped and another is created under its name",
    ddl: [`DROP TABLE {t}`, `CREATE TABLE {t} (id int PRIMARY KEY, val text, n int, status text)`],
    dml: [`INSERT INTO {t} (id, val, n, status) VALUES (61, 'recreated', 9, 'open')`],
    gap: (when) => when === "running",
    alone: true,
  },
  {
    name: "a column with a default is added and nothing writes to the table afterwards",
    ddl: [`ALTER TABLE {t} ADD COLUMN extra text DEFAULT 'dflt'`],
    dml: [],
    gap: () => true,
  },
  {
    name: "a column changes type and value and nothing writes to the table afterwards",
    ddl: [`ALTER TABLE {t} ALTER COLUMN n TYPE text USING 'n' || n`],
    dml: [],
    gap: () => true,
  },
  { name: "a nullable column is added", ddl: [`ALTER TABLE {t} ADD COLUMN extra text`], dml: [`UPDATE {t} SET extra = 'e' WHERE id = 2`] },
  { name: "a column with a default is added", ddl: [`ALTER TABLE {t} ADD COLUMN extra text DEFAULT 'dflt'`], dml: [`INSERT INTO {t} (id, val, n, status) VALUES (50, 'new', 5, 'open')`] },
  { name: "a NOT NULL column with a default is added", ddl: [`ALTER TABLE {t} ADD COLUMN extra int NOT NULL DEFAULT 7`], dml: [UPDATE_ONE] },
  { name: "a column is dropped", ddl: [`ALTER TABLE {t} DROP COLUMN n`], dml: [UPDATE_ONE] },
  { name: "a column is renamed", ddl: [`ALTER TABLE {t} RENAME COLUMN val TO label`], dml: [`UPDATE {t} SET label = 'changed' WHERE id = 1`] },
  { name: "a column changes type and every value with it", ddl: [`ALTER TABLE {t} ALTER COLUMN n TYPE text USING 'n' || n`], dml: [UPDATE_ONE] },
  { name: "a column changes type to numeric(10,2)", ddl: [`ALTER TABLE {t} ALTER COLUMN n TYPE numeric(10,2)`], dml: [UPDATE_ONE] },
  {
    name: "columns=id,val, and a column the client may not see is added",
    columns: "id,val",
    ddl: [`ALTER TABLE {t} ADD COLUMN secret text DEFAULT 's3cret'`],
    dml: [`UPDATE {t} SET val = 'changed', secret = 'new secret' WHERE id = 1`, `INSERT INTO {t} (id, val, n, status, secret) VALUES (51, 'new', 1, 'open', 'zzz')`],
  },
  {
    name: "columns=id,val, and another column takes the name val",
    columns: "id,val",
    ddl: [`ALTER TABLE {t} RENAME COLUMN val TO old_val`, `ALTER TABLE {t} ADD COLUMN val text DEFAULT 'fresh'`],
    dml: [`UPDATE {t} SET n = n + 1 WHERE id = 1`],
  },
  {
    name: "the column in the filter is dropped",
    where: "status = 'open'",
    ddl: [`ALTER TABLE {t} DROP COLUMN status`],
    dml: [UPDATE_ONE, `INSERT INTO {t} (id, val, n) VALUES (52, 'new', 1)`],
  },
  {
    name: "another column takes the name used in the filter",
    where: "status = 'open'",
    ddl: [`ALTER TABLE {t} RENAME COLUMN status TO old_status`, `ALTER TABLE {t} ADD COLUMN status text DEFAULT 'open'`],
    dml: [UPDATE_ONE],
  },
  { name: "the filter's column changes to a type the filter cannot compare", where: "n > 5", ddl: [`ALTER TABLE {t} ALTER COLUMN n TYPE text`], dml: [UPDATE_ONE] },
  { name: "a migration adds and fills a column in one transaction", ddl: [`BEGIN; ALTER TABLE {t} ADD COLUMN extra int; UPDATE {t} SET extra = id * 2; COMMIT`], dml: [UPDATE_ONE] },
  {
    name: "a migration drops a column and adds it back with another meaning",
    ddl: [`BEGIN; ALTER TABLE {t} DROP COLUMN n; ALTER TABLE {t} ADD COLUMN n text DEFAULT 'text now'; COMMIT`],
    dml: [UPDATE_ONE],
  },
  {
    name: "the primary key moves to another column",
    ddl: [`ALTER TABLE {t} ADD COLUMN k int`, `UPDATE {t} SET k = id + 1000`, `ALTER TABLE {t} DROP CONSTRAINT {pk}`, `ALTER TABLE {t} ADD PRIMARY KEY (k)`],
    dml: [UPDATE_ONE, `DELETE FROM {t} WHERE id = 3`],
  },
  { name: "the table is truncated", ddl: [`TRUNCATE {t}`], dml: [`INSERT INTO {t} (id, val, n, status) VALUES (60, 'after', 9, 'open')`] },
  { name: "the table is renamed", ddl: [`ALTER TABLE {t} RENAME TO {r}`], dml: [`UPDATE {r} SET val = 'changed' WHERE id = 1`] },
];

/** A client that keeps what it was sent, and starts over when told to, as the official client does. */
class Mirror {
  readonly rows = new Map<string, Record<string, unknown>>();
  /** Set when the server refused the definition: status and the start of the body. */
  refused: string | undefined;
  private handle = "";
  private offset = "-1";
  private readonly port: () => number;
  private readonly route: Route;
  private readonly params: Record<string, string>;

  constructor(port: () => number, route: Route, params: Record<string, string>) {
    this.port = port;
    this.route = route;
    this.params = params;
  }

  private startOver(handle?: string): void {
    this.rows.clear();
    this.handle = handle ?? "";
    this.offset = "-1";
  }

  /** Reads until the server says there is no more for now, or refuses. */
  async catchUp(): Promise<void> {
    this.refused = undefined;
    for (let i = 0; i < 100; i++) {
      const query = qs({ ...this.params, offset: this.offset, ...(this.handle ? { handle: this.handle } : {}) });
      const res = await request(this.port(), `${this.route}?${query}`, { timeoutMs: 15_000 });
      if (res.status === 409) {
        this.startOver(res.headers["electric-handle"]);
        continue;
      }
      if (res.status !== 200) {
        this.refused = `${res.status} ${res.body.slice(0, 200)}`;
        return;
      }
      this.handle = res.headers["electric-handle"] ?? this.handle;
      this.offset = res.headers["electric-offset"] ?? this.offset;
      const messages = messagesOf(res);
      if (messages.some((m) => m.headers.control === "must-refetch")) {
        this.startOver();
        continue;
      }
      for (const m of messages) {
        if (!m.key) continue;
        const op = m.headers.operation;
        if (op === "insert") this.rows.set(m.key, { ...(m.value ?? {}) });
        else if (op === "update") this.rows.set(m.key, { ...(this.rows.get(m.key) ?? {}), ...(m.value ?? {}) });
        else if (op === "delete") this.rows.delete(m.key);
      }
      if ("electric-up-to-date" in res.headers) return;
    }
    throw new Error(`${this.route} never said the client was up to date`);
  }
}

type Truth = { rows: Map<string, Record<string, string | null>> } | { invalid: string };

/** What the definition selects in Postgres right now, every value as text, or why it no longer can. */
async function truthOf(admin: PostgresWireClient, table: string, s: Scenario): Promise<Truth> {
  try {
    const columns = s.columns
      ? s.columns.split(",")
      : (
          await rowsOf(
            admin,
            `SELECT attname FROM pg_attribute WHERE attrelid = '"${table}"'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum`
          )
        ).map((r) => r.attname!);
    const list = columns.map((c) => `"${c}"::text AS "${c}"`).join(", ");
    const rows = new Map<string, Record<string, string | null>>();
    for (const row of await rowsOf(admin, `SELECT ${list} FROM "${table}"${s.where ? ` WHERE ${s.where}` : ""}`)) {
      rows.set(String(row.id), row);
    }
    return { rows };
  } catch (err) {
    return { invalid: String(err instanceof Error ? err.message : err).slice(0, 160) };
  }
}

/** `/v1/shape` sends text, `/v1/query` sends JSON values: 2 and "2.00" are the same number. */
function sameValue(have: unknown, want: string | null): boolean {
  if (have === want) return true;
  if (have === null || have === undefined || want === null) return false;
  if (String(have) === want) return true;
  return want.trim() !== "" && Number.isFinite(Number(want)) && Number(have) === Number(want);
}

/** Every way `mirror` differs from Postgres. Empty when the client is right. */
function differences(who: string, mirror: Mirror, truth: Truth): string[] {
  if ("invalid" in truth) {
    if (mirror.refused && /^4\d\d /.test(mirror.refused)) return [];
    return [
      mirror.refused
        ? `${who}: answered ${mirror.refused} for a definition Postgres rejects (${truth.invalid})`
        : `${who}: was served ${mirror.rows.size} rows for a definition Postgres rejects (${truth.invalid})`,
    ];
  }
  if (mirror.refused) return [`${who}: refused with ${mirror.refused}, but the definition is valid in Postgres`];
  const problems: string[] = [];
  const byId = new Map<string, Record<string, unknown>>();
  for (const row of mirror.rows.values()) byId.set(String(row.id), row);
  for (const [id, want] of truth.rows) {
    const have = byId.get(id);
    if (!have) {
      problems.push(`${who}: row ${id} is missing`);
      continue;
    }
    for (const [column, value] of Object.entries(want)) {
      // A column the client never heard of reads as NULL to it.
      if (have[column] === undefined && value === null) continue;
      if (!sameValue(have[column], value)) problems.push(`${who}: row ${id} has ${column}=${JSON.stringify(have[column])}, Postgres has ${JSON.stringify(value)}`);
    }
    for (const column of Object.keys(have)) {
      if (!(column in want)) problems.push(`${who}: row ${id} still has ${column}=${JSON.stringify(have[column])}, which the definition no longer selects`);
    }
  }
  for (const id of byId.keys()) {
    if (!truth.rows.has(id)) problems.push(`${who}: has row ${id}, which is not in Postgres under this definition`);
  }
  return problems;
}

interface Case {
  route: Route;
  table: string;
  scenario: Scenario;
  params: Record<string, string>;
  follower: Mirror;
}

const ROUTES: Route[] = ["/v1/shape", "/v1/query"];

function suite(title: string, when: When, scenarios: Scenario[]): void {
  describe(title, { skip: !pgAvailable }, () => {
    let admin: PostgresWireClient;
    let server: TargetServer;
    const cases = new Map<string, Case>();
    const tables: string[] = [];
    const clock = `ddl_clock_${uniqueTag()}`;

    /** Waits until the server has applied everything committed so far. */
    async function applied(): Promise<void> {
      const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
      // A write to a synced table: the slot is confirmed past it once it is stored.
      await admin.query(`UPDATE "${clock}" SET tick = tick + 1`);
      for (const deadline = Date.now() + 20_000; Date.now() < deadline; ) {
        const rows = await rowsOf(
          admin,
          `SELECT confirmed_flush_lsn > '${lsn}'::pg_lsn AS past FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`
        );
        if (rows[0]?.past === "t") {
          await sleep(200);
          return;
        }
        await sleep(50);
      }
      throw new Error("the server did not apply the changes within 20 s");
    }

    /**
     * Changes Postgres does not announce: waits until a new client of each of them gets
     * what Postgres has, for at most NOTICED_WITHIN_MS. The tests then judge what is there.
     */
    async function noticed(): Promise<void> {
      // After a restart there is no grace: a server that is up has looked at the tables.
      const pending = when === "running" ? [...cases.values()].filter((c) => c.scenario.gap?.(when)) : [];
      for (const deadline = Date.now() + NOTICED_WITHIN_MS; pending.length > 0 && Date.now() < deadline; ) {
        for (const c of [...pending]) {
          const arriving = new Mirror(() => server.port, c.route, c.params);
          await arriving.catchUp();
          if (differences("a new client", arriving, await truthOf(admin, c.table, c.scenario)).length === 0) pending.splice(pending.indexOf(c), 1);
        }
        if (pending.length > 0) await sleep(250);
      }
    }

    before(async () => {
      admin = await openAdmin();
      server = await TargetServer.start({ env: SERVER_ENV });
      tables.push(clock);
      await admin.query(`CREATE TABLE "${clock}" (id int PRIMARY KEY, tick int); INSERT INTO "${clock}" VALUES (1, 0)`);
      const clockShape = await request(server.port, `/v1/shape?table=${clock}&offset=-1`);
      assert.equal(clockShape.status, 200);

      for (const scenario of scenarios) {
        for (const route of ROUTES) {
          const table = `ddl_${uniqueTag()}`;
          tables.push(table, `${table}_r`);
          await admin.query(
            `CREATE TABLE "${table}" (id int PRIMARY KEY, val text, n int, status text);
             INSERT INTO "${table}" SELECT g, 'v' || g, g, CASE WHEN g % 2 = 0 THEN 'open' ELSE 'closed' END FROM generate_series(1, 10) g`
          );
          const params: Record<string, string> =
            route === "/v1/shape"
              ? { table, ...(scenario.columns ? { columns: scenario.columns } : {}), ...(scenario.where ? { where: scenario.where } : {}) }
              : { sql: `SELECT ${scenario.columns ?? "*"} FROM "${table}"${scenario.where ? ` WHERE ${scenario.where}` : ""}` };
          const follower = new Mirror(() => server.port, route, params);
          await follower.catchUp();
          assert.equal(follower.refused, undefined, `${route}: the first sync of "${scenario.name}" was refused`);
          assert.equal(follower.rows.size, scenario.where ? 5 : 10);
          cases.set(`${route} ${scenario.name}`, { route, table, scenario, params, follower });
        }
      }

      if (when === "down") await server.end("SIGTERM");
      for (const { table, scenario } of cases.values()) {
        for (const sql of [...scenario.ddl, ...scenario.dml]) {
          await admin.query(sql.replaceAll("{pk}", `"${table}_pkey"`).replaceAll("{r}", `"${table}_r"`).replaceAll("{t}", `"${table}"`));
        }
      }
      if (when === "down") server = await TargetServer.start({ env: SERVER_ENV, resume: server });
      await applied();
      await noticed();
    });

    after(async () => {
      await server?.stop().catch(() => {});
      if (admin) {
        await server?.dropReplicationObjects(admin).catch(() => {});
        for (const table of tables) await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    for (const scenario of scenarios) {
      for (const route of ROUTES) {
        it(`${route}: ${scenario.name}`, scenario.gap?.(when) ? knownGap(UNANNOUNCED) : {}, async () => {
          const c = cases.get(`${route} ${scenario.name}`);
          assert.ok(c, "the case was not set up");
          assert.ok(server.alive(), `the server ended: ${server.logs().slice(-400)}`);
          const truth = await truthOf(admin, c.table, scenario);

          await c.follower.catchUp();
          const arriving = new Mirror(() => server.port, route, c.params);
          await arriving.catchUp();

          const problems = [...differences("the client that was following", c.follower, truth), ...differences("a new client", arriving, truth)];
          assert.deepEqual(problems.slice(0, 6), [], `${problems.length} differences from Postgres`);
        });
      }
    }
  });
}

suite("schema changes while the server runs", "running", SCENARIOS.filter((s) => !s.alone));
suite("a table is dropped while the server runs and nothing else changes", "running", SCENARIOS.filter((s) => s.alone));
suite("schema changes while the server is down", "down", SCENARIOS);
