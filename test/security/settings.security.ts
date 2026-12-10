/**
 * The server's own settings.
 *
 * An operator configures the server through environment variables, and a typo there is
 * as likely as anywhere else. For the settings that decide who may connect (the secret,
 * the policy file, the TLS files) that is covered in auth.security.ts and
 * listener.security.ts. This file covers the rest: the numbers (cache ages, chunk size,
 * worker and memory sizes, the port) and the names of the two objects the server keeps
 * in the customer's Postgres (its replication slot and its publication, named after
 * `ELECTRIC_REPLICATION_STREAM_ID` or set directly).
 *
 * What must hold for a value the server cannot work with:
 *
 *   - It stops at startup with a failure status and an error line that names the
 *     setting, or it runs correctly with a value that makes sense. It never keeps
 *     running in a state that can never become healthy, and it never passes the typo on
 *     to clients (a `Cache-Control: max-age=NaN` goes to every cache in between).
 *   - A name is used as written or refused. Postgres cuts identifiers at 63 bytes and
 *     says so only in a notice, so a longer name silently becomes another name, and two
 *     deployments whose names start the same end up with one object between them. With
 *     one slot the second deployment waits for the first one's slot for good and takes
 *     it over at the first one's next deploy. With one publication both run, and a
 *     shape deleted in one deployment takes the table out of the publication the other
 *     one reads from: its clients stop getting changes, with nothing in any log.
 *
 * Every valid value is checked too: the server runs, a client syncs 300 rows and gets a
 * later write, and the setting has the effect it is documented to have.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import {
  StartupFailure,
  StartupTimeout,
  TargetServer,
  brief,
  knownGap,
  messagesOf,
  openAdmin,
  qs,
  request,
  rowsOf,
  sleep,
  uniqueTag,
} from "./harness.ts";

const runnable = await probeLivePostgres();

const ISSUE = "(#145)";
const NUMBER_GAP = `a number the server cannot use is passed on instead of being refused at startup ${ISSUE}`;
const NAME_GAP = `a slot name Postgres does not accept leaves the server running and never healthy ${ISSUE}`;
const CUT_GAP = `a name longer than 63 bytes is cut by Postgres and used that way ${ISSUE}`;
const SHARED_GAP = `two deployments whose long names start the same share one slot or one publication ${ISSUE}`;

const BASE_ROWS = 300;
const START_TIMEOUT_MS = 6_000;

/** A client of one shape that counts its requests and keeps the cache headers it was sent. */
class Follower {
  readonly rows = new Map<string, Record<string, unknown>>();
  requests = 0;
  /** `Cache-Control` of every response after the first sync. */
  readonly laterCacheControl: string[] = [];
  refused: string | undefined;
  handle = "";
  private offset = "-1";
  private readonly port: () => number;
  private readonly params: Record<string, string>;

  constructor(port: () => number, params: Record<string, string>) {
    this.port = port;
    this.params = params;
  }

  async catchUp(): Promise<void> {
    this.refused = undefined;
    for (let i = 0; i < 1_000; i++) {
      const initial = this.offset === "-1";
      const query = qs({ ...this.params, offset: this.offset, ...(this.handle ? { handle: this.handle } : {}) });
      const res = await request(this.port(), `/v1/shape?${query}`, { timeoutMs: 15_000 });
      this.requests++;
      if (res.status === 409) {
        this.rows.clear();
        this.handle = res.headers["electric-handle"] ?? "";
        this.offset = "-1";
        continue;
      }
      if (res.status !== 200) {
        this.refused = `${res.status} ${brief(res.body)}`;
        return;
      }
      if (!initial) this.laterCacheControl.push(res.headers["cache-control"] ?? "");
      this.handle = res.headers["electric-handle"] ?? this.handle;
      this.offset = res.headers["electric-offset"] ?? this.offset;
      for (const m of messagesOf(res)) {
        if (!m.key) continue;
        if (m.headers.operation === "delete") this.rows.delete(m.key);
        else if (m.headers.operation === "insert" || m.headers.operation === "update")
          this.rows.set(m.key, { ...(this.rows.get(m.key) ?? {}), ...(m.value ?? {}) });
      }
      if ("electric-up-to-date" in res.headers) return;
    }
    throw new Error("the server never said the client was up to date");
  }

  ids(): Set<string> {
    return new Set([...this.rows.values()].map((r) => String(r.id)));
  }
}

/** The directives of a `Cache-Control` value whose argument is a number of seconds. */
function badCacheSeconds(cacheControl: string): string | undefined {
  for (const part of cacheControl.split(",").map((p) => p.trim())) {
    const eq = part.indexOf("=");
    if (eq < 0) continue;
    const name = part.slice(0, eq).toLowerCase();
    if (!["max-age", "s-maxage", "stale-while-revalidate", "stale-if-error"].includes(name)) continue;
    if (!/^\d{1,10}$/.test(part.slice(eq + 1))) return part;
  }
  return undefined;
}

interface Played {
  /** "refused": the process ended during startup. "stuck": alive but never healthy. "running": healthy. */
  kind: "refused" | "stuck" | "running";
  exitCode: number | null;
  logs: string;
  /** Requests the first sync took. */
  firstSyncRequests: number;
  /** Ids the client held at the end that it should not hold, and ids it lacked. */
  wrong: string;
  laterCacheControl: string[];
  /** Replication slots and publications in Postgres that carry this case's tag, while the server ran. */
  slots: string[];
  publications: string[];
}

type Expect = "works" | "refused" | "refused or works";

interface Case {
  label: string;
  /** The settings, given this case's tag (so that names are unique in the database). */
  env: (tag: string) => Record<string, string>;
  expect: Expect;
  /** The setting an error line has to name when the server refuses. */
  names: string;
  /** A further check on a server that runs. Returns what is wrong, if anything. */
  check?: (played: Played, tag: string) => string | undefined;
  gap?: string;
}

const one = (name: string, value: string): ((tag: string) => Record<string, string>) => () => ({ [name]: value });

const validCacheHeaders = (p: Played): string | undefined => {
  if (p.laterCacheControl.length === 0) return "no response after the first sync was seen";
  for (const cc of p.laterCacheControl) {
    const bad = badCacheSeconds(cc);
    if (bad) return `clients and caches were sent Cache-Control "${cc}"`;
  }
  return undefined;
};

const cases: Case[] = [];

// --- numbers that make sense -------------------------------------------------------------

cases.push(
  {
    label: "ELECTRIC_CACHE_MAX_AGE=30 is what later responses carry",
    env: one("ELECTRIC_CACHE_MAX_AGE", "30"),
    expect: "works",
    names: "ELECTRIC_CACHE_MAX_AGE",
    check: (p) => validCacheHeaders(p) ?? (p.laterCacheControl.some((cc) => /(^|[ ,])max-age=30(,|$)/.test(cc)) ? undefined : `no response carried max-age=30: ${JSON.stringify(p.laterCacheControl)}`),
  },
  {
    label: "ELECTRIC_CACHE_STALE_AGE=120 is what later responses carry",
    env: one("ELECTRIC_CACHE_STALE_AGE", "120"),
    expect: "works",
    names: "ELECTRIC_CACHE_STALE_AGE",
    check: (p) => validCacheHeaders(p) ?? (p.laterCacheControl.some((cc) => /stale-while-revalidate=120(,|$)/.test(cc)) ? undefined : `no response carried stale-while-revalidate=120: ${JSON.stringify(p.laterCacheControl)}`),
  },
  {
    label: "ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD=4000 splits the first sync into chunks",
    env: one("ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD", "4000"),
    expect: "works",
    names: "ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD",
    check: (p) => (p.firstSyncRequests >= 5 && p.firstSyncRequests <= 150 ? undefined : `the first sync of about 70 kB took ${p.firstSyncRequests} requests`),
  },
  { label: "ELECTRIC_SNAPSHOT_WORKERS=0", env: one("ELECTRIC_SNAPSHOT_WORKERS", "0"), expect: "works", names: "ELECTRIC_SNAPSHOT_WORKERS" },
  { label: "ELECTRIC_SNAPSHOT_WORKERS=2", env: one("ELECTRIC_SNAPSHOT_WORKERS", "2"), expect: "works", names: "ELECTRIC_SNAPSHOT_WORKERS" },
  { label: "ELECTRIC_SQLITE_CACHE_MB=8", env: one("ELECTRIC_SQLITE_CACHE_MB", "8"), expect: "works", names: "ELECTRIC_SQLITE_CACHE_MB" },
  { label: "ELECTRIC_SQLITE_MMAP_MB=0", env: one("ELECTRIC_SQLITE_MMAP_MB", "0"), expect: "works", names: "ELECTRIC_SQLITE_MMAP_MB" },
  {
    label: "ELECTRIC_SHUTDOWN_TIMEOUT_MS=5000 with ELECTRIC_SQLITE_LOCK_TIMEOUT_MS=1000",
    env: () => ({ ELECTRIC_SHUTDOWN_TIMEOUT_MS: "5000", ELECTRIC_SQLITE_LOCK_TIMEOUT_MS: "1000" }),
    expect: "works",
    names: "ELECTRIC_SHUTDOWN_TIMEOUT_MS",
  }
);

// --- numbers that do not -----------------------------------------------------------------

for (const value of ["abc", "-5", "3.7", "1e99", "Infinity", "60, private"]) {
  cases.push({
    label: `ELECTRIC_CACHE_MAX_AGE=${JSON.stringify(value)}`,
    env: one("ELECTRIC_CACHE_MAX_AGE", value),
    expect: "refused or works",
    names: "ELECTRIC_CACHE_MAX_AGE",
    check: validCacheHeaders,
    gap: NUMBER_GAP,
  });
}
for (const value of ["abc", "-5", "Infinity"]) {
  cases.push({
    label: `ELECTRIC_CACHE_STALE_AGE=${JSON.stringify(value)}`,
    env: one("ELECTRIC_CACHE_STALE_AGE", value),
    expect: "refused or works",
    names: "ELECTRIC_CACHE_STALE_AGE",
    check: validCacheHeaders,
    gap: NUMBER_GAP,
  });
}
for (const [value, gap] of [["abc", undefined], ["-1", NUMBER_GAP], ["0", NUMBER_GAP]] as const) {
  cases.push({
    label: `ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD=${JSON.stringify(value)}`,
    env: one("ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD", value),
    expect: "refused or works",
    names: "ELECTRIC_SHAPE_CHUNK_BYTES_THRESHOLD",
    // One row per response is what a threshold of nothing comes to: a table of a million rows
    // would take a million requests.
    check: (p) => (p.firstSyncRequests <= 100 ? undefined : `the first sync of ${BASE_ROWS} rows took ${p.firstSyncRequests} requests`),
    gap,
  });
}
for (const [name, value] of [
  ["ELECTRIC_SNAPSHOT_WORKERS", "abc"],
  ["ELECTRIC_SNAPSHOT_WORKERS", "-1"],
  ["ELECTRIC_SQLITE_CACHE_MB", "abc"],
  ["ELECTRIC_SQLITE_CACHE_MB", "-1"],
  ["ELECTRIC_SQLITE_MMAP_MB", "abc"],
  ["PORT", "abc"],
  ["PORT", "0"],
  ["PORT", "70000"],
  ["PORT", "80.5"],
] as const) {
  cases.push({ label: `${name}=${JSON.stringify(value)}`, env: one(name, value), expect: "refused", names: name });
}
for (const name of ["ELECTRIC_SQLITE_LOCK_TIMEOUT_MS", "ELECTRIC_SHUTDOWN_TIMEOUT_MS"]) {
  cases.push({ label: `${name}="abc"`, env: one(name, "abc"), expect: "refused or works", names: name });
}

// --- names -------------------------------------------------------------------------------

const hasExactly = (list: string[], name: string, what: string): string | undefined =>
  list.includes(name) ? undefined : `no ${what} named ${JSON.stringify(name)} exists; found ${JSON.stringify(list)}`;

/** Fails when Postgres holds the configured name cut to its 63-byte limit. */
const notCut = (list: string[], configured: string, what: string): string | undefined =>
  list.includes(configured.slice(0, 63)) ? `the ${what} in Postgres is ${JSON.stringify(configured.slice(0, 63))}: the ${configured.length} characters that were configured, cut to 63` : undefined;

cases.push(
  {
    label: "a publication name with upper case, a space and quotes is used as written",
    env: (tag) => ({ ELECTRIC_PUBLICATION_NAME: `Pub "x" ${tag}` }),
    expect: "works",
    names: "ELECTRIC_PUBLICATION_NAME",
    check: (p, tag) => hasExactly(p.publications, `Pub "x" ${tag}`, "publication"),
  },
  {
    label: "a slot name set directly is used as written",
    env: (tag) => ({ ELECTRIC_REPLICATION_SLOT: `own_slot_${tag}` }),
    expect: "works",
    names: "ELECTRIC_REPLICATION_SLOT",
    check: (p, tag) => hasExactly(p.slots, `own_slot_${tag}`, "replication slot"),
  },
  {
    label: "a stream id of 39 characters, the longest whose two names fit, is used in full",
    env: (tag) => ({ ELECTRIC_REPLICATION_STREAM_ID: `fit_${tag}_`.padEnd(39, "f") }),
    expect: "works",
    names: "ELECTRIC_REPLICATION_STREAM_ID",
    check: (p, tag) => {
      const id = `fit_${tag}_`.padEnd(39, "f");
      return hasExactly(p.slots, `electric_ts_slot_${id}`, "replication slot") ?? hasExactly(p.publications, `electric_ts_publication_${id}`, "publication");
    },
  }
);
for (const [what, make] of [
  ["a stream id with an upper-case letter", (tag: string) => ({ ELECTRIC_REPLICATION_STREAM_ID: `Up_${tag}` })],
  ["a stream id with a dash", (tag: string) => ({ ELECTRIC_REPLICATION_STREAM_ID: `da-sh_${tag}` })],
  ["a stream id with a space", (tag: string) => ({ ELECTRIC_REPLICATION_STREAM_ID: `sp ace_${tag}` })],
  ["a stream id with a dot", (tag: string) => ({ ELECTRIC_REPLICATION_STREAM_ID: `dot.${tag}` })],
  ["a slot name with an upper-case letter and a dash", (tag: string) => ({ ELECTRIC_REPLICATION_SLOT: `Slot-${tag}` })],
] as const) {
  cases.push({ label: what, env: make, expect: "refused or works", names: "", gap: NAME_GAP });
}
cases.push(
  {
    label: "a stream id of 64 characters",
    env: (tag) => ({ ELECTRIC_REPLICATION_STREAM_ID: `long_${tag}_`.padEnd(64, "a") }),
    expect: "refused or works",
    names: "ELECTRIC_REPLICATION_STREAM_ID",
    check: (p, tag) => {
      const id = `long_${tag}_`.padEnd(64, "a");
      return notCut(p.slots, `electric_ts_slot_${id}`, "replication slot") ?? notCut(p.publications, `electric_ts_publication_${id}`, "publication");
    },
    gap: CUT_GAP,
  },
  {
    label: "a slot name of 85 characters",
    env: (tag) => ({ ELECTRIC_REPLICATION_SLOT: `slot_${tag}_`.padEnd(85, "b") }),
    expect: "refused or works",
    names: "ELECTRIC_REPLICATION_SLOT",
    check: (p, tag) => notCut(p.slots, `slot_${tag}_`.padEnd(85, "b"), "replication slot"),
    gap: CUT_GAP,
  },
  {
    label: "a publication name of 85 characters",
    env: (tag) => ({ ELECTRIC_PUBLICATION_NAME: `pub_${tag}_`.padEnd(85, "c") }),
    expect: "refused or works",
    names: "ELECTRIC_PUBLICATION_NAME",
    check: (p, tag) => notCut(p.publications, `pub_${tag}_`.padEnd(85, "c"), "publication"),
    gap: CUT_GAP,
  }
);

/** What Postgres holds under a tag: the slots and publications whose names contain it. */
async function objectsOf(admin: PostgresWireClient, tag: string): Promise<{ slots: string[]; publications: string[] }> {
  const slots = (await rowsOf(admin, `SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE '%${tag}%' ORDER BY 1`)).map((r) => String(r.slot_name));
  const publications = (await rowsOf(admin, `SELECT pubname FROM pg_publication WHERE pubname LIKE '%${tag}%' ORDER BY 1`)).map((r) => String(r.pubname));
  return { slots, publications };
}

/** Drops every slot and publication whose name contains the tag. Call after the servers have ended. */
async function dropObjectsOf(admin: PostgresWireClient, tag: string): Promise<void> {
  for (let attempt = 0; attempt < 30; attempt++) {
    const left = await rowsOf(admin, `SELECT slot_name, active FROM pg_replication_slots WHERE slot_name LIKE '%${tag}%'`);
    if (left.length === 0) break;
    for (const row of left) {
      if (row.active === "f") await admin.query(`SELECT pg_drop_replication_slot('${String(row.slot_name)}')`).catch(() => {});
    }
    await sleep(100);
  }
  for (const name of (await objectsOf(admin, tag)).publications) {
    await admin.query(`DROP PUBLICATION IF EXISTS "${name.replaceAll('"', '""')}"`).catch(() => {});
  }
}

const errorLineNaming = (logs: string, name: string): boolean =>
  logs.split("\n").some((line) => /"level":"error"|^Error:/.test(line) && line.includes(name));

describe("settings: numbers and names the server is started with", { skip: !runnable }, () => {
  let admin: PostgresWireClient;
  // One connection per concurrent case: the wire client runs one statement at a time.
  const table = `set_${uniqueTag()}`;
  const played = new Map<string, Played>();
  const tags = new Map<string, string>();

  async function play(c: Case, index: number, pg: PostgresWireClient): Promise<Played> {
    const tag = uniqueTag();
    tags.set(c.label, tag);
    const ownId = 10_000 + index;
    const result: Played = { kind: "running", exitCode: null, logs: "", firstSyncRequests: 0, wrong: "", laterCacheControl: [], slots: [], publications: [] };
    let server: TargetServer | undefined;
    try {
      server = await TargetServer.start({
        env: { ELECTRIC_INSECURE: "true", ...c.env(tag) },
        streamId: `set_${tag}`,
        startTimeoutMs: START_TIMEOUT_MS,
      });
      const follower = new Follower(() => server!.port, { table, where: `id <= ${BASE_ROWS} OR id = ${ownId}` });
      await follower.catchUp();
      result.firstSyncRequests = follower.requests;
      await pg.query(`INSERT INTO "${table}" VALUES (${ownId}, 'written while the server ran')`);
      const deadline = Date.now() + 5_000;
      while (!follower.refused && !follower.ids().has(String(ownId)) && Date.now() < deadline) {
        await sleep(150);
        await follower.catchUp();
      }
      // One more read after the write arrived: its response is the plain "nothing new" kind.
      if (!follower.refused) await follower.catchUp();
      const ids = follower.ids();
      const missing: string[] = [];
      for (let id = 1; id <= BASE_ROWS; id++) if (!ids.has(String(id))) missing.push(String(id));
      if (!ids.has(String(ownId))) missing.push(`${ownId} (the write)`);
      const extra = [...ids].filter((id) => !(Number(id) >= 1 && Number(id) <= BASE_ROWS) && id !== String(ownId));
      result.wrong = follower.refused
        ? `the shape was refused: ${follower.refused}`
        : missing.length || extra.length
          ? `the client lacks ${missing.length} rows (${missing.slice(0, 5).join(", ")}) and holds ${extra.length} it should not`
          : "";
      result.laterCacheControl = follower.laterCacheControl;
      Object.assign(result, await objectsOf(pg, tag));
      result.logs = server.logs();
    } catch (err) {
      if (err instanceof StartupFailure) {
        result.kind = "refused";
        result.exitCode = err.exitCode;
        result.logs = err.logs;
      } else if (err instanceof StartupTimeout) {
        result.kind = "stuck";
        result.logs = err.logs;
      } else {
        throw err;
      }
    } finally {
      await server?.stop().catch(() => {});
      await dropObjectsOf(pg, tag);
    }
    return result;
  }

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, v text)`);
    await admin.query(`INSERT INTO "${table}" SELECT g, repeat('x', 200) || g FROM generate_series(1, ${BASE_ROWS}) g`);
    const lanes = 5;
    const connections = await Promise.all(Array.from({ length: lanes }, () => openAdmin()));
    let next = 0;
    try {
      await Promise.all(
        connections.map(async (pg) => {
          for (;;) {
            const index = next++;
            const c = cases[index];
            if (!c) return;
            played.set(c.label, await play(c, index, pg));
          }
        })
      );
    } finally {
      await Promise.all(connections.map((pg) => pg.close().catch(() => {})));
    }
  });

  after(async () => {
    await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  for (const c of cases) {
    it(c.label, c.gap ? knownGap(c.gap) : {}, () => {
      const p = played.get(c.label);
      assert.ok(p, "the case did not run");
      const tag = tags.get(c.label) ?? "";
      const lastLines = brief(p.logs.trim().split("\n").slice(-2).join(" | "), 400);
      if (p.kind === "stuck") {
        assert.fail(`the server kept running and was not healthy after ${START_TIMEOUT_MS / 1000} s: ${lastLines}`);
      }
      if (p.kind === "refused") {
        assert.notEqual(c.expect, "works", `the server refused a value that makes sense: ${lastLines}`);
        assert.notEqual(p.exitCode, 0, "the server gave up but reported success");
        if (c.names) assert.ok(errorLineNaming(p.logs, c.names), `no error line names ${c.names}: ${lastLines}`);
        return;
      }
      assert.notEqual(c.expect, "refused", `the server started with a value it cannot use: ${lastLines}`);
      assert.equal(p.wrong, "", p.wrong);
      const problem = c.check?.(p, tag);
      assert.equal(problem, undefined, problem);
    });
  }
});

describe("settings: two deployments on one database whose long names start the same", { skip: !runnable }, () => {
  let admin: PostgresWireClient;
  const tag = uniqueTag();
  const table = `two_${tag}`;

  /** What happened to the second deployment, and to a client of the first. */
  interface Pair {
    second: "refused" | "stuck" | "running";
    secondLogs: string;
    slots: string[];
    publications: string[];
    /** Empty when the first deployment's client held what Postgres held at the end. */
    firstWrong: string;
    firstHealthy: boolean;
    /** The first deployment was refused at startup: the names cannot be shared. */
    firstRefused?: boolean;
  }
  let onePublication: Pair;
  let oneSlot: Pair;

  /**
   * Starts two servers with their own storage and these stream ids. A client follows the
   * table on each; the second deployment then deletes its shape, as any client with the
   * secret can, and the table is written to.
   */
  async function pair(idA: string, idB: string, firstKey: number): Promise<Pair> {
    const result: Pair = { second: "running", secondLogs: "", slots: [], publications: [], firstWrong: "", firstHealthy: false };
    let a: TargetServer | undefined;
    let b: TargetServer | undefined;
    try {
      try {
        a = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" }, streamId: idA, startTimeoutMs: START_TIMEOUT_MS });
      } catch (err) {
        // A server that refuses the name at startup cannot end up sharing anything.
        if (!(err instanceof StartupFailure)) throw err;
        return { ...result, second: "refused", secondLogs: err.logs, firstRefused: true };
      }
      const clientA = new Follower(() => a!.port, { table });
      await clientA.catchUp();
      try {
        b = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" }, streamId: idB, startTimeoutMs: START_TIMEOUT_MS });
      } catch (err) {
        if (err instanceof StartupFailure) result.second = "refused";
        else if (err instanceof StartupTimeout) result.second = "stuck";
        else throw err;
        result.secondLogs = (err as StartupFailure | StartupTimeout).logs;
      }
      if (b) {
        const clientB = new Follower(() => b!.port, { table, where: "id > 0" });
        await clientB.catchUp();
        Object.assign(result, await objectsOf(admin, tag));
        await request(b.port, `/v1/shape?${qs({ table, handle: clientB.handle })}`, { method: "DELETE", timeoutMs: 5_000 });
        await sleep(1_200);
        result.secondLogs = b.logs();
      } else {
        Object.assign(result, await objectsOf(admin, tag));
      }
      await admin.query(`INSERT INTO "${table}" VALUES (${firstKey}, 'after the second deployment')`);
      await admin.query(`UPDATE "${table}" SET v = 'changed ${firstKey}' WHERE id = 1`);
      const want = (await rowsOf(admin, `SELECT t.id::text AS id, t.v FROM "${table}" t ORDER BY t.id`)).map((r) => `${r.id}=${r.v}`).join(",");
      let held = "";
      const deadline = Date.now() + 4_000;
      do {
        await sleep(200);
        await clientA.catchUp();
        held = [...clientA.rows.values()]
          .sort((x, y) => Number(x.id) - Number(y.id))
          .map((r) => `${String(r.id)}=${String(r.v)}`)
          .join(",");
      } while (held !== want && Date.now() < deadline);
      result.firstWrong = clientA.refused ? `refused: ${clientA.refused}` : held === want ? "" : `Postgres has ${want.split(",").length} rows, the client ${held ? held.split(",").length : 0}; row 1 is ${JSON.stringify(clientA.rows.size ? [...clientA.rows.values()].find((r) => String(r.id) === "1")?.v : undefined)}`;
      result.firstHealthy = (await a.health(1_000)).ok;
    } finally {
      await a?.stop().catch(() => {});
      await b?.stop().catch(() => {});
      await dropObjectsOf(admin, tag);
    }
    return result;
  }

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, v text)`);
    await admin.query(`INSERT INTO "${table}" SELECT g, 'v' || g FROM generate_series(1, 20) g`);
    // 41 characters with the first 39 in common: the slot names fit and differ, the
    // publication names are cut to the same 63 characters.
    const short = `pub_${tag}_`.padEnd(39, "p");
    onePublication = await pair(`${short}_a`, `${short}_b`, 101);
    // 64 characters with the first 60 in common: both names are cut to the same.
    const long = `slot_${tag}_`.padEnd(60, "s");
    oneSlot = await pair(`${long}_one`, `${long}_two`, 102);
  });

  after(async () => {
    await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  describe("stream ids of 41 characters that differ in the last one", () => {
    it("the second deployment is refused, or has a publication of its own", knownGap(SHARED_GAP), () => {
      if (onePublication.second === "refused") return;
      assert.equal(onePublication.second, "running", `the second deployment kept running and was never healthy: ${brief(onePublication.secondLogs.trim().split("\n").slice(-1)[0] ?? "", 300)}`);
      assert.equal(onePublication.publications.length, 2, `the two deployments use ${onePublication.publications.length} publication: ${JSON.stringify(onePublication.publications)}`);
    });

    it("the second deployment has a slot of its own", () => {
      if (onePublication.second === "refused") return;
      assert.equal(onePublication.slots.length, 2, JSON.stringify(onePublication.slots));
    });

    it("a client of the first deployment still gets changes after the second deleted its shape on the same table", knownGap(SHARED_GAP), () => {
      assert.equal(onePublication.firstWrong, "", onePublication.firstWrong);
    });

    it("the first deployment is healthy throughout", () => {
      if (onePublication.firstRefused) return;
      assert.ok(onePublication.firstHealthy);
    });
  });

  describe("stream ids of 64 characters that differ at the end", () => {
    it("the second deployment is refused, or runs on a slot of its own", knownGap(SHARED_GAP), () => {
      if (oneSlot.second === "refused") return;
      assert.equal(oneSlot.second, "running", `the second deployment waits for the first one's slot: ${brief(oneSlot.secondLogs.trim().split("\n").slice(-1)[0] ?? "", 300)}`);
      assert.equal(oneSlot.slots.length, 2, JSON.stringify(oneSlot.slots));
    });

    it("a client of the first deployment holds what Postgres holds", () => {
      assert.equal(oneSlot.firstWrong, "", oneSlot.firstWrong);
    });

    it("the first deployment is healthy throughout", () => {
      if (oneSlot.firstRefused) return;
      assert.ok(oneSlot.firstHealthy);
    });
  });
});
