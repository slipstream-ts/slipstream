/**
 * Settings attached to the role the server connects with.
 *
 * Postgres lets an operator attach settings to a role or a database (`ALTER ROLE ... SET`,
 * `ALTER DATABASE ... SET`), and every connection of that role starts with them: a
 * statement timeout as a safety net for the application, a search path for a layout with
 * one schema per tenant, a time zone, a date order. The operator set them for the
 * application and may not think of the sync service at all. This file starts the server
 * under such roles and holds it to four rules:
 *
 * 1. Settings that only change how a session behaves (idle timeouts, a default isolation
 *    level, output formats, planner knobs) change nothing a client sees.
 * 2. A timeout meant for the application's queries does not make a table impossible to
 *    sync. A first read that takes longer than the role's statement timeout is cancelled
 *    every time it is tried, so retrying never helps. (pg_dump and Postgres's own
 *    replication workers lift these timeouts on their connections for the same reason.)
 * 3. A table name without a schema means the same table everywhere in one definition.
 *    `table=t` and live SQL read `public.t` whatever the role's search path is, so a
 *    subquery inside a shape's `where` has to as well, for the first read and for later
 *    changes alike.
 * 4. A filter selects the rows Postgres selects for the same text on a connection of the
 *    server's role, or it is refused. That is what an operator sees when they try the
 *    filter in psql, and dates like `02/01/2026` or timestamps without a zone are read
 *    according to the role's DateStyle and TimeZone there.
 *
 * Every role here is a superuser: what a role may do is the subject of
 * `db-roles.security.ts`, this file is about what a role is set to.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import {
  StartupFailure,
  StartupTimeout,
  TargetServer,
  knownGap,
  openAdmin,
  request,
  rowsOf,
  sleep,
  uniqueTag,
} from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const TIMEOUT_GAP = "a statement timeout on the server's role makes a large table impossible to sync (#132)";
const SEARCH_PATH_GAP = "a subquery in a shape reads the table the role's search path finds first (#133)";
const LITERAL_GAP = "dates and times in a filter are read day-first and in UTC whatever the role is set to (#134)";

const TAG = uniqueTag().toLowerCase().replace(/[^a-z0-9_]/g, "_");
const P = `ss_${TAG}`;
/** Every role of this file has this password. It contains no character a URL would escape. */
const PASSWORD = `pw${TAG}`;
const ENV = { SLIPSTREAM_INSECURE: "true" };

function urlFor(role: string): string {
  const url = new URL(LIVE_PG_URL);
  url.username = role;
  url.password = PASSWORD;
  return url.toString();
}

async function createRole(admin: PostgresWireClient, role: string, settings: string[]): Promise<void> {
  await admin.query(`CREATE ROLE ${role} LOGIN SUPERUSER PASSWORD '${PASSWORD}'`);
  for (const setting of settings) await admin.query(`ALTER ROLE ${role} SET ${setting}`);
}

async function dropRole(admin: PostgresWireClient, role: string): Promise<void> {
  await admin.query(`DROP OWNED BY ${role}`).catch(() => {});
  await admin.query(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
}

/** A second connection as the server's role: it starts with the same settings the server's do. */
async function connectAs(role: string): Promise<PostgresWireClient> {
  const client = PostgresWireClient.fromUrl(urlFor(role), false);
  await client.connect();
  return client;
}

async function serverVersion(admin: PostgresWireClient): Promise<number> {
  const [row] = await rowsOf(admin, "SELECT current_setting('server_version_num') AS v");
  return Number(row?.v ?? 0);
}

/** Waits until the server has confirmed everything written so far, then a moment for clients. */
async function applied(admin: PostgresWireClient, server: TargetServer): Promise<boolean> {
  const [{ lsn }] = (await rowsOf(admin, "SELECT pg_current_wal_lsn()::text AS lsn")) as [{ lsn: string }];
  for (let i = 0; i < 200; i++) {
    const [row] = await rowsOf(
      admin,
      `SELECT (confirmed_flush_lsn >= '${lsn}'::pg_lsn)::text AS ok FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`
    );
    if (row?.ok === "true") {
      await sleep(300);
      return true;
    }
    await sleep(50);
  }
  return false;
}

/** Reads like a client that keeps trying: an answer the reference client retries is asked for again. */
async function follow(mirror: ShapeMirror, patienceMs = 0): Promise<void> {
  const deadline = Date.now() + patienceMs;
  for (;;) {
    await mirror.catchUp();
    const status = mirror.refused ? Number.parseInt(mirror.refused, 10) : 200;
    if (status < 500 && status !== 429) return;
    if (Date.now() >= deadline) return;
    await sleep(250);
  }
}

/** What a client holds compared with a query's rows: undefined when equal. One at a time: they share a connection. */
async function difference(
  oracle: PostgresWireClient,
  mirror: ShapeMirror,
  truth: string,
  patienceMs = 0
): Promise<string | undefined> {
  try {
    await follow(mirror, patienceMs);
  } catch (err) {
    return `no answer: ${String(err).slice(0, 120)}`;
  }
  if (mirror.refused) return `refused: ${mirror.refused.slice(0, 200)}`;
  const want = (await rowsOf(oracle, truth)).map(canonicalRow);
  const got = [...mirror.rows.values()].map(canonicalRow);
  const wanted = new Set(want);
  const held = new Set(got);
  const missing = want.filter((row) => !held.has(row));
  const extra = got.filter((row) => !wanted.has(row));
  if (missing.length === 0 && extra.length === 0 && want.length === got.length) return undefined;
  return `Postgres has ${want.length} rows, the client ${got.length}; ${missing.length} missing, ${extra.length} that Postgres does not have`;
}

async function startServer(role: string): Promise<TargetServer | string> {
  try {
    return await TargetServer.start({ env: ENV, databaseUrl: urlFor(role), startTimeoutMs: 20_000 });
  } catch (err) {
    if (err instanceof StartupFailure) return `exited at startup: ${err.logs.split("\n").filter(Boolean).slice(-2).join(" | ")}`;
    if (err instanceof StartupTimeout) return `never became healthy: ${err.logs.split("\n").filter(Boolean).slice(-2).join(" | ")}`;
    throw err;
  }
}

async function stopServer(admin: PostgresWireClient, server: TargetServer | string | undefined): Promise<void> {
  if (!server || typeof server === "string") return;
  if (server.alive()) await server.stop();
  await server.dropReplicationObjects(admin).catch(() => {});
}

interface Client {
  label: string;
  route?: "/v1/query";
  params: (t: string) => Record<string, string>;
  truth: (t: string) => string;
}

// ---------------------------------------------------------------------------------------
// Rule 1: settings that only change how a session behaves
// ---------------------------------------------------------------------------------------

interface RoleSetting {
  name: string;
  set: string[];
  /** Leave the server alone this long between two writes: longer than the idle timeouts. */
  idleMs?: number;
}

const HARMLESS: RoleSetting[] = [
  { name: "nothing set", set: [] },
  { name: "idle sessions are closed after half a second", set: ["idle_session_timeout = '500ms'"], idleMs: 1_500 },
  {
    name: "idle transactions are closed after 100 ms",
    set: ["idle_in_transaction_session_timeout = '100ms'"],
    idleMs: 600,
  },
  { name: "lock waits give up after 100 ms", set: ["lock_timeout = '100ms'"] },
  { name: "transactions are serializable by default", set: ["default_transaction_isolation = 'serializable'"] },
  { name: "triggers and rules do not fire for the role", set: ["session_replication_role = 'replica'"] },
  // The server reads a backslash in '...' as an ordinary character, as standard SQL does.
  { name: "a backslash in a string is an escape", set: ["standard_conforming_strings = off"] },
  { name: "x = NULL means x IS NULL", set: ["transform_null_equals = on"] },
  { name: "little memory and no sequential scans", set: ["work_mem = '64kB'", "enable_seqscan = off"] },
  { name: "debug messages are sent to the client", set: ["client_min_messages = 'debug5'"] },
  {
    name: "other output formats",
    set: [
      "extra_float_digits = -15",
      "bytea_output = 'escape'",
      "DateStyle = 'German, DMY'",
      "IntervalStyle = 'sql_standard'",
      "TimeZone = 'Asia/Kolkata'",
    ],
  },
];

const PLAIN_CLIENTS: Client[] = [
  { label: "a shape", params: (t) => ({ table: t }), truth: (t) => `SELECT id, grp, body FROM public.${t}` },
  {
    label: "a filtered shape with a column list",
    params: (t) => ({ table: t, where: "grp = 1", columns: "id,grp" }),
    truth: (t) => `SELECT id, grp FROM public.${t} WHERE grp = 1`,
  },
  {
    label: "a shape filtered on a string with a backslash",
    params: (t) => ({ table: t, where: "body = 'back\\slash'" }),
    truth: (t) => `SELECT id, grp, body FROM public.${t} WHERE body = 'back\\slash'`,
  },
  {
    label: "a live query that returns rows",
    route: "/v1/query",
    params: (t) => ({ sql: `SELECT id, grp FROM ${t} WHERE grp = 1` }),
    truth: (t) => `SELECT id, grp FROM public.${t} WHERE grp = 1`,
  },
  {
    label: "a live query that counts",
    route: "/v1/query",
    params: (t) => ({ sql: `SELECT count(*) AS n, sum(id) AS total FROM ${t}` }),
    truth: (t) => `SELECT count(*) AS n, sum(id) AS total FROM public.${t}`,
  },
];

for (const [index, setting] of HARMLESS.entries()) {
  describe(`role settings that change nothing: ${setting.name}`, { skip: !pgAvailable }, () => {
    const role = `${P}_h${index}`;
    const table = `${P}_h${index}_t`;
    let admin: PostgresWireClient;
    let server: TargetServer | string | undefined;
    let setupError: string | undefined;
    const first = new Map<string, string | undefined>();
    const later = new Map<string, string | undefined>();
    let healthy = false;

    before(async () => {
      admin = await openAdmin();
      try {
        await admin.query(`CREATE TABLE public.${table} (id int PRIMARY KEY, grp int NOT NULL, body text)`);
        await admin.query(
          `INSERT INTO public.${table} SELECT g, g % 3, CASE g % 4 WHEN 0 THEN 'back\\slash' WHEN 1 THEN 'backslash' WHEN 2 THEN NULL ELSE 'plain ' || g END FROM generate_series(1, 60) g`
        );
        await createRole(admin, role, setting.set);
        server = await startServer(role);
        if (typeof server === "string") return;
        const running = server;
        const port = (): number => running.port;
        const followers = PLAIN_CLIENTS.map((c) => new ShapeMirror(port, c.params(table), c.route));
        for (const [i, c] of PLAIN_CLIENTS.entries()) {
          first.set(c.label, await difference(admin, followers[i]!, c.truth(table), 5_000));
        }
        await admin.query(
          `BEGIN; INSERT INTO public.${table} VALUES (901, 1, 'back\\slash'), (902, 2, NULL); UPDATE public.${table} SET grp = 1, body = 'moved' WHERE id = 2; DELETE FROM public.${table} WHERE id = 4; COMMIT`
        );
        await applied(admin, running);
        if (setting.idleMs) await sleep(setting.idleMs);
        await admin.query(
          `UPDATE public.${table} SET grp = 2 WHERE id = 7; INSERT INTO public.${table} VALUES (903, 1, 'late')`
        );
        await applied(admin, running);
        for (const [i, c] of PLAIN_CLIENTS.entries()) {
          const follower = await difference(admin, followers[i]!, c.truth(table), 5_000);
          const fresh = await difference(admin, new ShapeMirror(port, c.params(table), c.route), c.truth(table), 5_000);
          later.set(
            c.label,
            follower ? `a client that followed: ${follower}` : fresh ? `a new client: ${fresh}` : undefined
          );
        }
        healthy = running.alive() && (await request(running.port, "/v1/health", { timeoutMs: 5_000 })).status === 200;
      } catch (err) {
        setupError = String(err).slice(0, 300);
      }
    });

    after(async () => {
      await stopServer(admin, server);
      await admin.query(`DROP TABLE IF EXISTS public.${table}`).catch(() => {});
      await dropRole(admin, role);
      await admin.close();
    });

    it("the server starts and stays healthy", () => {
      assert.equal(setupError, undefined);
      assert.ok(typeof server !== "string", String(server));
      assert.ok(healthy, "the server was not healthy at the end");
    });

    for (const c of PLAIN_CLIENTS) {
      it(`${c.label}: the first sync is what Postgres holds`, () => {
        assert.ok(first.has(c.label), `not reached: ${setupError ?? server}`);
        assert.equal(first.get(c.label), undefined);
      });
      it(`${c.label}: later changes arrive, and a new client gets the same`, () => {
        assert.ok(later.has(c.label), `not reached: ${setupError ?? server}`);
        assert.equal(later.get(c.label), undefined);
      });
    }
  });
}

describe("a role that may only read by default", { skip: !pgAvailable }, () => {
  const role = `${P}_ro`;
  let admin: PostgresWireClient;
  let server: TargetServer | string | undefined;

  before(async () => {
    admin = await openAdmin();
    await createRole(admin, role, ["default_transaction_read_only = on"]);
    server = await startServer(role);
  });

  after(async () => {
    await stopServer(admin, server);
    await dropRole(admin, role);
    await admin.close();
  });

  it("stops the server at startup with the reason in the log, instead of a server that syncs nothing", () => {
    if (typeof server !== "string") return; // a server that copes with it is fine too
    assert.match(server, /exited at startup/);
    assert.match(server, /read-only/);
  });
});

// ---------------------------------------------------------------------------------------
// Rule 2: a timeout meant for the application's queries
// ---------------------------------------------------------------------------------------

const BIG_ROWS = 200_000;
const TIMEOUT_MS = 150;

interface TimeoutSetting {
  name: string;
  set: string;
  /** The first Postgres version that has the setting. */
  since: number;
  /** Not run locally (Postgres 16 has no such setting): every case is a known gap until it was seen to pass. */
  unverified?: boolean;
}

const TIMEOUTS: TimeoutSetting[] = [
  { name: "statement_timeout", set: `statement_timeout = '${TIMEOUT_MS}ms'`, since: 0 },
  { name: "transaction_timeout", set: `transaction_timeout = '${TIMEOUT_MS}ms'`, since: 170_000, unverified: true },
];

const BIG_CLIENTS: Client[] = [
  { label: "a shape", params: (t) => ({ table: t }), truth: (t) => `SELECT id, grp, body FROM public.${t}` },
  {
    label: "a filtered shape with a column list",
    params: (t) => ({ table: t, where: "grp = 1", columns: "id,grp" }),
    truth: (t) => `SELECT id, grp FROM public.${t} WHERE grp = 1`,
  },
  {
    label: "a live query that counts",
    route: "/v1/query",
    params: (t) => ({ sql: `SELECT count(*) AS n, sum(id) AS total FROM ${t}` }),
    truth: (t) => `SELECT count(*) AS n, sum(id) AS total FROM public.${t}`,
  },
];

for (const [index, timeout] of TIMEOUTS.entries()) {
  describe(`a ${TIMEOUT_MS} ms ${timeout.name} on the server's role`, { skip: !pgAvailable }, () => {
    const role = `${P}_to${index}`;
    const big = `${P}_to${index}_big`;
    const small = `${P}_to${index}_small`;
    let admin: PostgresWireClient;
    let server: TargetServer | string | undefined;
    let supported = true;
    let setupError: string | undefined;
    /** Whether Postgres cancels the role's own read of the big table: the premise of this suite. */
    let cancelled: boolean | undefined;
    let smallFirst: string | undefined = "not reached";
    let smallLater: string | undefined = "not reached";
    const first = new Map<string, string | undefined>();
    const later = new Map<string, string | undefined>();
    let aliveAtEnd = false;
    let logs = "";
    const gap = timeout.unverified ? knownGap(`${TIMEOUT_GAP}, not yet run on a Postgres that has ${timeout.name}`) : {};

    before(async () => {
      admin = await openAdmin();
      try {
        supported = (await serverVersion(admin)) >= timeout.since;
        if (!supported) return;
        await admin.query(`CREATE TABLE public.${big} (id int PRIMARY KEY, grp int NOT NULL, body text)`);
        await admin.query(
          `INSERT INTO public.${big} SELECT g, g % 3, repeat(md5(g::text), 4) FROM generate_series(1, ${BIG_ROWS}) g`
        );
        await admin.query(`CREATE TABLE public.${small} (id int PRIMARY KEY, grp int NOT NULL, body text)`);
        await admin.query(`INSERT INTO public.${small} SELECT g, g % 3, 'row ' || g FROM generate_series(1, 20) g`);
        await createRole(admin, role, [timeout.set]);

        const asRole = await connectAs(role);
        try {
          await asRole.query(`SELECT * FROM public.${big}`);
          cancelled = false;
        } catch (err) {
          cancelled = /timeout/i.test(String(err));
        } finally {
          await asRole.close().catch(() => {});
        }

        server = await startServer(role);
        if (typeof server === "string") return;
        const running = server;
        const port = (): number => running.port;
        const smallTruth = `SELECT id, grp, body FROM public.${small}`;
        const smallFollower = new ShapeMirror(port, { table: small });
        smallFirst = await difference(admin, smallFollower, smallTruth, 10_000);

        // A client keeps asking for three seconds: twenty times the timeout.
        const followers = BIG_CLIENTS.map((c) => new ShapeMirror(port, c.params(big), c.route));
        for (const [i, c] of BIG_CLIENTS.entries()) {
          first.set(c.label, await difference(admin, followers[i]!, c.truth(big), 3_000));
        }

        await sleep(TIMEOUT_MS * 4);
        await admin.query(
          `INSERT INTO public.${small} VALUES (901, 1, 'late'); UPDATE public.${big} SET grp = 1, body = 'changed' WHERE id = 5; INSERT INTO public.${big} VALUES (${BIG_ROWS + 1}, 1, 'late')`
        );
        await applied(admin, running);
        smallLater = await difference(admin, smallFollower, smallTruth, 10_000);
        for (const [i, c] of BIG_CLIENTS.entries()) {
          later.set(c.label, await difference(admin, followers[i]!, c.truth(big), 3_000));
        }
        aliveAtEnd = running.alive();
        logs = running.logs();
      } catch (err) {
        setupError = String(err).slice(0, 300);
      }
    });

    after(async () => {
      await stopServer(admin, server);
      await admin.query(`DROP TABLE IF EXISTS public.${big}, public.${small}`).catch(() => {});
      await dropRole(admin, role);
      await admin.close();
    });

    it("the premise: Postgres cancels the role's own read of the large table", (t) => {
      if (!supported) return t.skip(`this Postgres has no ${timeout.name}`);
      assert.equal(setupError, undefined);
      if (cancelled === false) return t.skip("this machine reads the table within the timeout");
      assert.equal(cancelled, true);
    });

    it("the server starts and keeps running", gap, (t) => {
      if (!supported) return t.skip(`this Postgres has no ${timeout.name}`);
      assert.ok(server !== undefined && typeof server !== "string", String(server ?? setupError));
      assert.ok(aliveAtEnd, "the server process ended");
    });

    it("a small table next to it syncs and keeps following", gap, (t) => {
      if (!supported) return t.skip(`this Postgres has no ${timeout.name}`);
      assert.equal(smallFirst, undefined);
      assert.equal(smallLater, undefined);
    });

    for (const c of BIG_CLIENTS) {
      it(`${c.label} on the large table: the first sync arrives`, knownGap(TIMEOUT_GAP), (t) => {
        if (!supported) return t.skip(`this Postgres has no ${timeout.name}`);
        assert.ok(first.has(c.label), `not reached: ${setupError ?? server}`);
        assert.equal(first.get(c.label), undefined);
      });
      it(`${c.label} on the large table: later changes arrive`, knownGap(TIMEOUT_GAP), (t) => {
        if (!supported) return t.skip(`this Postgres has no ${timeout.name}`);
        assert.ok(later.has(c.label), `not reached: ${setupError ?? server}`);
        assert.equal(later.get(c.label), undefined);
      });
    }

    it("a read that Postgres cancelled leaves a line in the server's log", knownGap(TIMEOUT_GAP), (t) => {
      if (!supported) return t.skip(`this Postgres has no ${timeout.name}`);
      const refusedSome = [...first.values(), ...later.values()].some((d) => d?.startsWith("refused"));
      if (!refusedSome) return;
      assert.match(logs, /timeout|cancel/i);
    });
  });
}

// ---------------------------------------------------------------------------------------
// Rule 3: a table name without a schema
// ---------------------------------------------------------------------------------------

interface SearchPath {
  name: string;
  /** The other schema is named like the role, which the default search path looks in first. */
  schemaIsRole?: boolean;
  set?: (schema: string) => string;
}

const SEARCH_PATHS: SearchPath[] = [
  { name: "the default search path and a schema named like the role", schemaIsRole: true },
  { name: "another schema before public", set: (schema) => `search_path = ${schema}, public` },
  { name: "another schema and no public", set: (schema) => `search_path = ${schema}` },
];

interface PathClient {
  label: string;
  route?: "/v1/query";
  params: (other: string) => Record<string, string>;
  truth: (other: string) => string;
  gap?: boolean;
}

const CHILD = `${P}_c`;
const PARENT = `${P}_p`;
const ELSEWHERE = `${P}_only`;

const PATH_CLIENTS: PathClient[] = [
  {
    label: "a shape on a table named without a schema",
    params: () => ({ table: CHILD }),
    truth: () => `SELECT id, parent, body FROM public.${CHILD}`,
  },
  {
    label: "a shape on the other schema's table, named with its schema",
    params: (other) => ({ table: `${other}.${CHILD}` }),
    truth: (other) => `SELECT id, parent, body FROM ${other}.${CHILD}`,
  },
  {
    label: "a live query that joins two tables named without a schema",
    route: "/v1/query",
    params: () => ({
      sql: `SELECT c.id, c.body FROM ${CHILD} c JOIN ${PARENT} p ON p.id = c.parent WHERE p.active`,
    }),
    truth: () =>
      `SELECT c.id, c.body FROM public.${CHILD} c JOIN public.${PARENT} p ON p.id = c.parent WHERE p.active`,
  },
  {
    label: "a shape whose subquery names its table without a schema",
    params: () => ({ table: CHILD, where: `parent IN (SELECT id FROM ${PARENT} WHERE active)` }),
    truth: () =>
      `SELECT id, parent, body FROM public.${CHILD} WHERE parent IN (SELECT id FROM public.${PARENT} WHERE active)`,
    gap: true,
  },
  {
    label: "the same shape with public. written out",
    params: () => ({ table: CHILD, where: `parent IN (SELECT id FROM public.${PARENT} WHERE active)` }),
    truth: () =>
      `SELECT id, parent, body FROM public.${CHILD} WHERE parent IN (SELECT id FROM public.${PARENT} WHERE active)`,
  },
  {
    label: "a shape and its subquery both in the other schema, named with it",
    params: (other) => ({
      table: `${other}.${CHILD}`,
      where: `parent IN (SELECT id FROM ${other}.${PARENT} WHERE active)`,
    }),
    truth: (other) =>
      `SELECT id, parent, body FROM ${other}.${CHILD} WHERE parent IN (SELECT id FROM ${other}.${PARENT} WHERE active)`,
  },
];

for (const [index, variant] of SEARCH_PATHS.entries()) {
  describe(`tables with the same name in two schemas: ${variant.name}`, { skip: !pgAvailable }, () => {
    const role = `${P}_sp${index}`;
    const other = variant.schemaIsRole ? role : `${P}_sp${index}_x`;
    let admin: PostgresWireClient;
    let server: TargetServer | string | undefined;
    let setupError: string | undefined;
    const first = new Map<string, string | undefined>();
    const followed = new Map<string, string | undefined>();
    const fresh = new Map<string, string | undefined>();
    let missingTable = "";

    before(async () => {
      admin = await openAdmin();
      try {
        await admin.query(`DROP TABLE IF EXISTS public.${CHILD}, public.${PARENT}`);
        await admin.query(`CREATE SCHEMA ${other}`);
        for (const schema of ["public", other]) {
          await admin.query(`CREATE TABLE ${schema}.${PARENT} (id int PRIMARY KEY, active boolean NOT NULL)`);
          await admin.query(
            `CREATE TABLE ${schema}.${CHILD} (id int PRIMARY KEY, parent int NOT NULL, body text NOT NULL)`
          );
        }
        // In public parents 1 and 3 are active, in the other schema 2 and 4.
        await admin.query(`INSERT INTO public.${PARENT} VALUES (1, true), (2, false), (3, true), (4, false)`);
        await admin.query(`INSERT INTO ${other}.${PARENT} VALUES (1, false), (2, true), (3, false), (4, true)`);
        await admin.query(
          `INSERT INTO public.${CHILD} SELECT g, g % 4 + 1, 'public ' || g FROM generate_series(1, 40) g`
        );
        await admin.query(
          `INSERT INTO ${other}.${CHILD} SELECT g, g % 4 + 1, 'other schema ' || g FROM generate_series(1, 12) g`
        );
        await admin.query(`CREATE TABLE ${other}.${ELSEWHERE} (id int PRIMARY KEY)`);
        await admin.query(`INSERT INTO ${other}.${ELSEWHERE} VALUES (1), (2)`);
        await createRole(admin, role, variant.set ? [variant.set(other)] : []);

        server = await startServer(role);
        if (typeof server === "string") return;
        const running = server;
        const port = (): number => running.port;
        const followers = PATH_CLIENTS.map((c) => new ShapeMirror(port, c.params(other), c.route));
        for (const [i, c] of PATH_CLIENTS.entries()) {
          first.set(c.label, await difference(admin, followers[i]!, c.truth(other), 5_000));
        }
        const only = new ShapeMirror(port, { table: CHILD, where: `parent IN (SELECT id FROM ${ELSEWHERE})` });
        await only.catchUp();
        missingTable = only.refused ?? `served ${only.rows.size} rows`;

        await admin.query(
          `BEGIN; UPDATE public.${PARENT} SET active = true WHERE id = 2; UPDATE public.${PARENT} SET active = false WHERE id = 1; UPDATE ${other}.${PARENT} SET active = true WHERE id = 1; INSERT INTO public.${CHILD} VALUES (901, 2, 'public late'), (902, 4, 'public late'); INSERT INTO ${other}.${CHILD} VALUES (901, 1, 'other schema late'); COMMIT`
        );
        await applied(admin, running);
        await sleep(500);
        for (const [i, c] of PATH_CLIENTS.entries()) {
          followed.set(c.label, await difference(admin, followers[i]!, c.truth(other), 5_000));
          fresh.set(
            c.label,
            await difference(admin, new ShapeMirror(port, c.params(other), c.route), c.truth(other), 5_000)
          );
        }
      } catch (err) {
        setupError = String(err).slice(0, 300);
      }
    });

    after(async () => {
      await stopServer(admin, server);
      await admin.query(`DROP TABLE IF EXISTS public.${CHILD}, public.${PARENT}`).catch(() => {});
      await admin.query(`DROP SCHEMA IF EXISTS ${other} CASCADE`).catch(() => {});
      await dropRole(admin, role);
      await admin.close();
    });

    it("the server starts", () => {
      assert.equal(setupError, undefined);
      assert.ok(typeof server !== "string", String(server));
    });

    for (const c of PATH_CLIENTS) {
      const opts = c.gap ? knownGap(SEARCH_PATH_GAP) : {};
      it(`${c.label}: the first sync`, opts, () => {
        assert.ok(first.has(c.label), `not reached: ${setupError ?? server}`);
        assert.equal(first.get(c.label), undefined);
      });
      it(`${c.label}: a client that followed later changes`, opts, () => {
        assert.ok(followed.has(c.label), `not reached: ${setupError ?? server}`);
        assert.equal(followed.get(c.label), undefined);
      });
      it(`${c.label}: a new client after those changes`, opts, () => {
        assert.ok(fresh.has(c.label), `not reached: ${setupError ?? server}`);
        assert.equal(fresh.get(c.label), undefined);
      });
    }

    it("a subquery on a table that only the other schema has is refused as a client error", () => {
      assert.match(missingTable, /^4\d\d /);
    });

    it("that refusal names the table that is missing", knownGap(SEARCH_PATH_GAP), () => {
      assert.ok(missingTable.includes(ELSEWHERE), missingTable);
    });
  });
}

// ---------------------------------------------------------------------------------------
// Rule 4: dates and times written in a filter
// ---------------------------------------------------------------------------------------

/** Filters on the columns of `literalRows`. Each is a shape with `columns=id`. */
const FILTERS = [
  "ts > '2026-01-03 00:00:00'",
  "ts >= '2026-01-03'",
  "ts::date = '2026-01-03'",
  "ts < '2026-01-03 00:00:00+00'",
  "ts > '2026-01-03 00:00:00 Europe/Berlin'",
  "tsn > '2026-01-03 00:00:00'",
  "d = '2026-01-03'",
  "d > 'January 5, 2026'",
  "d > '02/01/2026'",
  "d = '03.01.2026'",
  "ts > '02/01/2026 12:00'",
  "tm > '03:00'",
  "ttz > '03:00'",
  "ttz > '03:00+02'",
  "iv > '1 day'",
  "iv = '1-2'",
  "iv > '-1 2:03:04'",
] as const;
type Filter = (typeof FILTERS)[number];

/** Read day-first by the server. A month-first role reads another date; a year-first role refuses them. */
const ORDER_OF_THE_ROLE: Filter[] = ["d > '02/01/2026'", "d = '03.01.2026'", "ts > '02/01/2026 12:00'"];
/** Read in UTC by the server, in the role's time zone by Postgres. */
const ZONE_OF_THE_ROLE: Filter[] = [
  "ts > '2026-01-03 00:00:00'",
  "ts >= '2026-01-03'",
  "ts::date = '2026-01-03'",
  "ts > '02/01/2026 12:00'",
  "ttz > '03:00'",
];

interface Reading {
  name: string;
  set: string[];
  /** Filters the role's settings make Postgres read differently from the server. */
  differs: Filter[];
}

const READINGS: Reading[] = [
  {
    name: "a stock database: month before day, UTC",
    set: ["DateStyle = 'ISO, MDY'", "TimeZone = 'UTC'"],
    differs: ORDER_OF_THE_ROLE,
  },
  { name: "day before month, UTC", set: ["DateStyle = 'ISO, DMY'", "TimeZone = 'UTC'"], differs: [] },
  { name: "German dates", set: ["DateStyle = 'German, DMY'", "TimeZone = 'UTC'"], differs: [] },
  { name: "year first", set: ["DateStyle = 'ISO, YMD'", "TimeZone = 'UTC'"], differs: ORDER_OF_THE_ROLE },
  {
    name: "the role's time zone is Asia/Kolkata",
    set: ["DateStyle = 'ISO, DMY'", "TimeZone = 'Asia/Kolkata'"],
    differs: ZONE_OF_THE_ROLE,
  },
  {
    name: "the role's time zone is America/Los_Angeles",
    set: ["DateStyle = 'ISO, DMY'", "TimeZone = 'America/Los_Angeles'"],
    differs: ZONE_OF_THE_ROLE,
  },
  {
    name: "intervals in the SQL standard style",
    set: ["DateStyle = 'ISO, DMY'", "TimeZone = 'UTC'", "IntervalStyle = 'sql_standard'"],
    // There a leading minus sign applies to every field: -1 day -2:03:04, where the server reads -1 day +2:03:04.
    differs: ["iv > '-1 2:03:04'"],
  },
];

function literalRows(table: string, from: number, to: number): string {
  return `INSERT INTO public.${table} SELECT g,
    '2026-01-02 12:00:00+00'::timestamptz + g * interval '2 hours',
    '2026-01-02 12:00:00'::timestamp + g * interval '2 hours',
    '2026-01-01'::date + (g % 40),
    '00:00'::time + g * interval '17 minutes',
    '00:00+00'::timetz + g * interval '17 minutes',
    CASE WHEN g % 7 = 0 THEN interval '1 year 2 months' WHEN g % 7 = 1 THEN g * interval '-1 hour' ELSE g * interval '5 hours' END
    FROM generate_series(${from}, ${to}) g`;
}

/** The ids Postgres selects on a connection of the role, or the error it answers with. */
async function selectedBy(asRole: PostgresWireClient, table: string, filter: string): Promise<string> {
  try {
    const rows = await rowsOf(asRole, `SELECT id FROM public.${table} WHERE ${filter} ORDER BY id`);
    return rows.map((r) => r.id).join(",");
  } catch (err) {
    return `error: ${String(err).slice(0, 100)}`;
  }
}

function heldIds(mirror: ShapeMirror): string {
  return [...mirror.rows.values()]
    .map((r) => Number(r.id))
    .sort((a, b) => a - b)
    .join(",");
}

/** undefined when the client holds what Postgres selects, or was refused where Postgres refuses or reads differently. */
function verdict(mirror: ShapeMirror, postgres: string): string | undefined {
  if (mirror.refused) {
    return /^4\d\d /.test(mirror.refused) ? undefined : `answered ${mirror.refused.slice(0, 160)}`;
  }
  if (postgres.startsWith("error")) return `Postgres refuses the filter (${postgres}), the server served it`;
  const held = heldIds(mirror);
  if (held === postgres) return undefined;
  const count = (ids: string): number => ids.split(",").filter(Boolean).length;
  return `Postgres selects ${count(postgres)} rows (${postgres.slice(0, 40)}), the client holds ${count(held)} (${held.slice(0, 40)})`;
}

for (const [index, reading] of READINGS.entries()) {
  describe(`dates and times in a filter: ${reading.name}`, { skip: !pgAvailable }, () => {
    const role = `${P}_rd${index}`;
    const table = `${P}_rd${index}_t`;
    let admin: PostgresWireClient;
    let asRole: PostgresWireClient | undefined;
    let server: TargetServer | string | undefined;
    let setupError: string | undefined;
    const first = new Map<string, string | undefined>();
    const later = new Map<string, string | undefined>();

    before(async () => {
      admin = await openAdmin();
      try {
        await admin.query(
          `CREATE TABLE public.${table} (id int PRIMARY KEY, ts timestamptz, tsn timestamp, d date, tm time, ttz timetz, iv interval)`
        );
        await admin.query(literalRows(table, 1, 40));
        await createRole(admin, role, reading.set);
        asRole = await connectAs(role);
        server = await startServer(role);
        if (typeof server === "string") return;
        const running = server;
        const port = (): number => running.port;
        const followers = FILTERS.map((where) => new ShapeMirror(port, { table, where, columns: "id" }));
        for (const [i, filter] of FILTERS.entries()) {
          await follow(followers[i]!, 5_000);
          first.set(filter, verdict(followers[i]!, await selectedBy(asRole, table, filter)));
        }
        await admin.query(literalRows(table, 41, 80));
        await admin.query(
          `UPDATE public.${table} SET ts = ts + interval '1 day', tsn = tsn + interval '1 day', d = d + 1, tm = tm + interval '1 hour', ttz = ttz + interval '1 hour', iv = iv + interval '1 hour' WHERE id <= 20`
        );
        await applied(admin, running);
        for (const [i, filter] of FILTERS.entries()) {
          const postgres = await selectedBy(asRole, table, filter);
          await follow(followers[i]!, 5_000);
          const follower = verdict(followers[i]!, postgres);
          const newcomer = new ShapeMirror(port, { table, where: filter, columns: "id" });
          await follow(newcomer, 5_000);
          const fresh = verdict(newcomer, postgres);
          later.set(
            filter,
            follower ? `a client that followed: ${follower}` : fresh ? `a new client: ${fresh}` : undefined
          );
        }
      } catch (err) {
        setupError = String(err).slice(0, 300);
      }
    });

    after(async () => {
      await asRole?.close().catch(() => {});
      await stopServer(admin, server);
      await admin.query(`DROP TABLE IF EXISTS public.${table}`).catch(() => {});
      await dropRole(admin, role);
      await admin.close();
    });

    it("the server starts", () => {
      assert.equal(setupError, undefined);
      assert.ok(typeof server !== "string", String(server));
    });

    for (const filter of FILTERS) {
      const opts = reading.differs.includes(filter) ? knownGap(LITERAL_GAP) : {};
      it(`${filter}: the first sync is what Postgres selects for the role, or the filter is refused`, opts, () => {
        assert.ok(first.has(filter), `not reached: ${setupError ?? server}`);
        assert.equal(first.get(filter), undefined);
      });
      it(`${filter}: the same after later changes, for a client that followed and a new one`, opts, () => {
        assert.ok(later.has(filter), `not reached: ${setupError ?? server}`);
        assert.equal(later.get(filter), undefined);
      });
    }
  });
}
