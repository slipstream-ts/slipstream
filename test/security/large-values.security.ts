/**
 * Very large values.
 *
 * Postgres accepts one value of up to 1 GB: a file in a `bytea` column, a long text, a
 * large JSON document. Such a value travels through the server as one piece, in the first
 * sync and as a change, and every row of every other table is behind it in the same
 * stream.
 *
 * The part that always runs sends values of 4 to 22 MB, and one row of 34 MB, through a
 * shape, a shape that does not select the large columns, and a live query: at first sync,
 * as changes a client follows, to a new client, and after a restart. Values are compared
 * with Postgres by their MD5, so every byte counts. The text is made of characters of one
 * to four bytes, which is where a reader that cuts a value at a buffer boundary goes
 * wrong. A row of another table written after the large ones has to arrive promptly, and
 * the server's memory has to stay within sight of what it was sent.
 *
 * The second part writes one value the runtime cannot hold as a string: a `bytea` of
 * 257 MB, whose text form is 514 MB of hex. Whatever the server does with that row, it
 * must not stop serving the others. That part needs about 5 GB of free memory for a
 * minute, so it only runs with `SECURITY_HUGE_VALUES=1`.
 */

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import fs from "node:fs";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, knownGap, openAdmin, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror, type Row } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();
const HUGE = process.env.SECURITY_HUGE_VALUES === "1";

const ISSUE = "#308";
const STALL_GAP = `one value larger than the longest string stops replication for every table (${ISSUE})`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

const md5 = (text: string): string => createHash("md5").update(text, "utf8").digest("hex");

/** The most resident memory the server process has had, in MiB (0 when it cannot be read). */
function peakMb(server: TargetServer): number {
  try {
    const status = fs.readFileSync(`/proc/${server.pid}/status`, "utf8");
    const kb = /VmHWM:\s+(\d+)/.exec(status);
    return kb ? Math.round(Number(kb[1]) / 1024) : 0;
  } catch {
    return 0;
  }
}

/** Text of characters of 1, 2, 3 and 4 bytes: 11 bytes for each repetition of the unit. */
const textOf = (unit: string, megabytes: number): string => `repeat('${unit}', ${Math.round((megabytes * 1024 * 1024) / 11)})`;
/** Binary of every other byte value pattern: 4 bytes for each repetition of the unit. */
const binaryOf = (hexUnit: string, megabytes: number): string => `decode(repeat('${hexUnit}', ${megabytes * 1024 * 256}), 'hex')`;
/** A document with one long string member and a long array. */
const documentOf = (unit: string, megabytes: number): string =>
  `jsonb_build_object('s', repeat('${unit}', ${megabytes * 1024 * 512}), 'n', (SELECT jsonb_agg(g) FROM generate_series(1, 50000) g))`;

describe("large values arrive whole and do not hold up other tables", { skip: !pgAvailable && "needs a live Postgres" }, () => {
  const tag = uniqueTag();
  const v = `large_${tag}`;
  const o = `beside_${tag}`;
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;

  /** What Postgres holds, as one line per row. */
  async function truth(): Promise<string[]> {
    const rows = await rowsOf(
      admin,
      `SELECT id, md5(t) AS t, md5(b::text) AS b, md5(j::text) AS j, md5(j ->> 's') AS js, jsonb_array_length(j -> 'n') AS jn
         FROM "${v}" ORDER BY id`
    );
    return rows.map((r) => `${r.id} t=${r.t} b=${r.b} j=${r.j} js=${r.js} jn=${r.jn}`);
  }

  const hashed = (value: unknown): string | null => (value === null || value === undefined ? null : md5(String(value)));

  /** What a client of the whole table holds, in the form of `truth()`. */
  function held(rows: Iterable<Row>, typed: boolean): string[] {
    const lines: Array<[number, string]> = [];
    for (const row of rows) {
      const doc = row.j === null || row.j === undefined ? null : typed ? (row.j as { s: string; n: unknown[] }) : (JSON.parse(String(row.j)) as { s: string; n: unknown[] });
      // A live query delivers the document as a JSON value, so its text cannot be compared: the member and the array are.
      const j = typed ? "-" : hashed(row.j);
      lines.push([Number(row.id), `${row.id} t=${hashed(row.t)} b=${hashed(row.b)} j=${j} js=${doc ? md5(doc.s) : null} jn=${doc ? doc.n.length : null}`]);
    }
    return lines.sort((a, b) => a[0] - b[0]).map((line) => line[1]);
  }

  const READERS = [
    { label: "a shape", route: "/v1/shape", params: { table: v }, typed: false, whole: true },
    { label: "a shape that selects only the key", route: "/v1/shape", params: { table: v, columns: "id" }, typed: false, whole: false },
    { label: "a live query", route: "/v1/query", params: { sql: `SELECT id, t, b, j FROM "${v}"` }, typed: true, whole: true },
  ] as const;

  const outcomes = new Map<string, string | null>();
  let followers: ShapeMirror[] = [];

  /** Compares one reader with Postgres, waiting for changes on their way. */
  async function compare(reader: (typeof READERS)[number], mirror: ShapeMirror, stage: string): Promise<void> {
    const expected = await truth();
    const want = reader.whole
      ? reader.typed
        ? expected.map((line) => line.replace(/ j=\S+/, " j=-"))
        : expected
      : expected.map((line) => line.split(" ")[0]!);
    let got: string[] = [];
    const deadline = Date.now() + 30_000;
    for (;;) {
      await mirror.catchUp();
      if (mirror.refused) break;
      got = reader.whole ? held(mirror.rows.values(), reader.typed) : [...mirror.rows.values()].map((r) => String(r.id)).sort((a, b) => Number(a) - Number(b));
      if (got.join("\n") === want.join("\n") || Date.now() > deadline) break;
      await sleep(250);
    }
    const key = `${reader.label}, ${stage}`;
    if (mirror.refused) outcomes.set(key, `refused: ${brief(mirror.refused, 160)}`);
    else if (got.join("\n") !== want.join("\n")) {
      const at = want.findIndex((line, i) => line !== got[i]);
      outcomes.set(key, `row ${at + 1} of ${want.length}: Postgres has ${want[at] ?? "no such row"}, the client ${got[at] ?? "no such row"}`);
    } else outcomes.set(key, null);
  }

  const STAGES = ["at first sync", "after the values changed", "for a new client", "after a restart"] as const;
  let besideMs = -1;
  let startMb = 0;
  let peak = 0;
  let startedOver = 0;

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${v}" (id int PRIMARY KEY, t text, b bytea, j jsonb)`);
    await admin.query(`CREATE TABLE "${o}" (id int PRIMARY KEY, note text)`);
    await admin.query(`INSERT INTO "${v}" (id, t) SELECT 1, ${textOf("aé☃𝄞-", 22)}`);
    await admin.query(`INSERT INTO "${v}" (id, b) SELECT 2, ${binaryOf("00ff10a5", 8)}`);
    await admin.query(`INSERT INTO "${v}" (id, j) SELECT 3, ${documentOf("é", 4)}`);
    await admin.query(`INSERT INTO "${v}" (id, t, b, j) SELECT 4, ${textOf("𝄞☃éa\\", 22)}, ${binaryOf("fe01807f", 4)}, ${documentOf("☃", 4)}`);
    await admin.query(`INSERT INTO "${v}" (id) VALUES (5)`);
    await admin.query(`INSERT INTO "${o}" VALUES (1, 'before')`);

    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });
    startMb = peakMb(server);
    const beside = new ShapeMirror(port, { table: o });
    await beside.catchUp();

    followers = READERS.map((reader) => new ShapeMirror(port, reader.params, reader.route));
    for (const [i, reader] of READERS.entries()) await compare(reader, followers[i]!, STAGES[0]);

    // Every large value is replaced, one row gets its first, one loses its own, and another table writes a row.
    await admin.query(`UPDATE "${v}" SET t = ${textOf("-𝄞é☃b", 22)} WHERE id = 1`);
    await admin.query(`UPDATE "${v}" SET b = ${binaryOf("a5ff0010", 8)} WHERE id = 2`);
    await admin.query(`UPDATE "${v}" SET j = ${documentOf("𝄞", 2)} WHERE id = 3`);
    await admin.query(`UPDATE "${v}" SET t = NULL, b = ${binaryOf("0001feff", 4)} WHERE id = 4`);
    await admin.query(`UPDATE "${v}" SET t = ${textOf("é☃a-𝄞", 12)} WHERE id = 5`);
    await admin.query(`INSERT INTO "${v}" (id, t) SELECT 6, ${textOf("☃-a𝄞é", 12)}`);
    const wrote = Date.now();
    await admin.query(`INSERT INTO "${o}" VALUES (2, 'after')`);
    while (Date.now() - wrote < 40_000) {
      await beside.catchUp();
      if ([...beside.rows.values()].some((row) => row.note === "after")) {
        besideMs = Date.now() - wrote;
        break;
      }
      await sleep(50);
    }
    for (const [i, reader] of READERS.entries()) await compare(reader, followers[i]!, STAGES[1]);
    startedOver = followers.reduce((sum, follower) => sum + follower.refetches, 0);
    for (const reader of READERS) await compare(reader, new ShapeMirror(port, reader.params, reader.route), STAGES[2]);
    peak = peakMb(server);

    const down = server;
    await server.end("SIGTERM");
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: down });
    await admin.query(`UPDATE "${v}" SET b = ${binaryOf("10203040", 4)} WHERE id = 5`);
    for (const reader of READERS) await compare(reader, new ShapeMirror(port, reader.params, reader.route), STAGES[3]);
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.dropReplicationObjects(admin).catch(() => {});
    await server?.stop().catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "${v}", "${o}"`).catch(() => {});
    await admin.close();
  });

  for (const stage of STAGES) {
    for (const reader of READERS) {
      it(`${reader.label} holds what Postgres holds ${stage}`, () => {
        const outcome = outcomes.get(`${reader.label}, ${stage}`);
        assert.notEqual(outcome, undefined, "the comparison did not run");
        assert.equal(outcome, null, outcome ?? "");
      });
    }
  }

  it("clients that follow are not made to start over by a large value", () => {
    assert.equal(startedOver, 0, `followers were made to start over ${startedOver} times`);
  });

  it("a row of another table written after the large values arrives within 20 seconds", () => {
    assert.ok(besideMs >= 0, "the row of the other table did not arrive within 40 seconds");
    assert.ok(besideMs < 20_000, `it took ${besideMs} ms`);
  });

  it("the server's memory stays under 2 GB for 150 MB of values", (t) => {
    if (startMb === 0 || peak === 0) return t.skip("the server's memory cannot be read on this system");
    t.diagnostic(`resident memory went from ${startMb} MB to a peak of ${peak} MB; the other table's row took ${besideMs} ms`);
    assert.ok(peak < 2048, `resident memory went from ${startMb} MB to a peak of ${peak} MB`);
  });

  it("the server is ready and serves both tables at the end", async () => {
    const health = await request(server.port, "/v1/health", { timeoutMs: 5000 });
    assert.equal(health.status, 200, brief(health.body, 120));
    const beside = new ShapeMirror(port, { table: o });
    await beside.catchUp();
    assert.equal(beside.refused, undefined);
    assert.equal(beside.rows.size, 2);
  });
});

describe(
  "one value the runtime cannot hold does not stop the others",
  { skip: (!pgAvailable && "needs a live Postgres") || (!HUGE && "needs about 5 GB of free memory: set SECURITY_HUGE_VALUES=1") },
  () => {
    const tag = uniqueTag();
    const files = `files_${tag}`;
    const notes = `notes_${tag}`;
    const wide = `halves_${tag}`;
    const env = { SLIPSTREAM_INSECURE: "true" };
    let admin: Admin;
    let server: TargetServer;
    const port = (): number => server.port;

    const seen = { before: false, afterRestart: false, afterHalves: false };
    let healthBefore = "";
    let healthAfter = "";
    let slotMoved = false;
    let errors = 0;
    let aliveAtEnd = false;
    let ownFirstSync = "";

    async function arrives(mirror: ShapeMirror, note: string, ms: number): Promise<boolean> {
      const deadline = Date.now() + ms;
      while (Date.now() < deadline) {
        await mirror.catchUp().catch(() => {});
        if ([...mirror.rows.values()].some((row) => row.note === note)) return true;
        await sleep(500);
      }
      return false;
    }

    before(async () => {
      if (!pgAvailable || !HUGE) return;
      admin = await openAdmin();
      await admin.query(`CREATE TABLE "${files}" (id int PRIMARY KEY, body bytea)`);
      await admin.query(`CREATE TABLE "${wide}" (id int PRIMARY KEY, a text, b text)`);
      await admin.query(`CREATE TABLE "${notes}" (id int PRIMARY KEY, note text)`);
      server = await TargetServer.start({ env });
      const beside = new ShapeMirror(port, { table: notes });
      await beside.catchUp();
      const halves = new ShapeMirror(port, { table: wide, columns: "id" });
      await halves.catchUp();
      const keys = new ShapeMirror(port, { table: files, columns: "id" });
      await keys.catchUp();

      // Each column fits in a string, the row does not.
      await admin.query(`INSERT INTO "${wide}" SELECT 1, repeat('x', 280 * 1024 * 1024), repeat('y', 280 * 1024 * 1024)`);
      await admin.query(`INSERT INTO "${notes}" VALUES (1, 'after the halves')`);
      seen.afterHalves = await arrives(beside, "after the halves", 60_000);

      // One value whose text form does not fit in a string.
      await admin.query(`INSERT INTO "${files}" SELECT 1, convert_to(repeat('x', 257 * 1024 * 1024), 'UTF8')`);
      const [mark] = await rowsOf(admin, "SELECT pg_current_wal_lsn()::text AS lsn");
      await admin.query(`INSERT INTO "${notes}" VALUES (2, 'after the file')`);
      seen.before = await arrives(beside, "after the file", 45_000);
      healthBefore = (await request(server.port, "/v1/health", { timeoutMs: 5000 })).body;

      const down = server;
      await server.end("SIGTERM");
      server = await TargetServer.start({ env, resume: down, startTimeoutMs: 60_000 }).catch(() => down);
      await admin.query(`INSERT INTO "${notes}" VALUES (3, 'after the restart')`);
      const fresh = new ShapeMirror(port, { table: notes });
      seen.afterRestart = (await arrives(beside, "after the restart", 45_000)) || (await arrives(fresh, "after the restart", 5_000));
      const health = await request(server.port, "/v1/health", { timeoutMs: 5000 });
      healthAfter = `${health.status} ${health.body}`;
      const [slot] = await rowsOf(
        admin,
        `SELECT (confirmed_flush_lsn >= '${mark!.lsn}'::pg_lsn)::text AS moved FROM pg_replication_slots WHERE slot_name LIKE '%${server.streamId}'`
      );
      slotMoved = slot?.moved === "true";
      errors = server.logs().split("\n").filter((line) => line.includes("Cannot create a string longer")).length;
      const own = await request(server.port, `/v1/shape?table=${files}&columns=id&offset=-1`, { timeoutMs: 30_000 });
      ownFirstSync = `${own.status} ${brief(own.body, 120)}`;
      aliveAtEnd = server.alive();
    });

    after(async () => {
      if (!pgAvailable || !HUGE) return;
      await server?.dropReplicationObjects(admin).catch(() => {});
      await server?.stop().catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${files}", "${wide}", "${notes}"`).catch(() => {});
      await admin.close();
    });

    it("a row whose columns are together larger than a string does not hold up another table", () => {
      assert.ok(seen.afterHalves, "the other table's row did not arrive within 60 seconds");
    });

    it("after the value, a row of another table still arrives", knownGap(STALL_GAP), () => {
      assert.ok(seen.before, `the other table's row did not arrive within 45 seconds; health said ${brief(healthBefore, 60)}`);
    });

    it("the server does not meet the same error again and again", knownGap(STALL_GAP), () => {
      assert.ok(errors <= 1, `the log has "Cannot create a string longer than ..." ${errors} times`);
    });

    it("after a restart the server becomes ready and the other table's rows arrive", knownGap(STALL_GAP), () => {
      const ready = seen.afterRestart && healthAfter.startsWith("200");
      assert.ok(ready, `arrived: ${seen.afterRestart}; health: ${brief(healthAfter, 80)}`);
    });

    it("Postgres is not made to keep its log: the slot moves past the value", knownGap(STALL_GAP), () => {
      assert.ok(slotMoved, "the slot's confirmed position is still before the row a minute later");
    });

    it("the server is alive and a first sync of the table's keys is answered", () => {
      assert.ok(aliveAtEnd, "the server process ended");
      assert.match(ownFirstSync, /^(200|4\d\d|503) /, ownFirstSync);
    });
  }
);
