/**
 * Clients that are still reading a large shape, page by page, while the table changes.
 *
 * A first sync of a large table is many requests, and on a phone it can take minutes.
 * Meanwhile the application keeps writing, the server compacts its log, and a deploy
 * restarts it. A client in the middle of its pages must come out with exactly the rows
 * Postgres holds, without being told to start over.
 *
 * The server runs with a page size of 20 kB, so a table of 2,500 rows is about 70 pages
 * and every reader here is in the middle of them when something happens. Readers go at
 * different paces, some start late, and one starts after everything is over.
 */

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { messagesOf, openAdmin, qs, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const PAGE_BYTES = "20000";
const ROWS = 2_500;
const ROUNDS = Number(process.env.PAGED_READ_ROUNDS ?? 240);
const SEED = Number(process.env.PAGED_READ_SEED ?? 20261216);

type Admin = Awaited<ReturnType<typeof openAdmin>>;

interface Reader {
  label: string;
  rows: Map<string, Record<string, unknown>>;
  pages: number;
  /** Pages read before the client was first told it was up to date. */
  firstSyncPages: number;
  startOvers: string[];
  refused: string[];
  largestPage: number;
  /** Inserts for a row the reader already held: what a compacted log sends (#127), harmless here. */
  repeatedInserts: number;
  finished: boolean;
}

interface Kind {
  label: string;
  route: string;
  params: (table: string) => Record<string, string>;
}

const KINDS: Kind[] = [
  { label: "a shape on the whole table", route: "/v1/shape", params: (t) => ({ table: t }) },
  { label: "a shape with a filter", route: "/v1/shape", params: (t) => ({ table: t, where: "n >= 0" }) },
  { label: "a live query", route: "/v1/query", params: (t) => ({ sql: `select id, n, pad from ${t}` }) },
];

function digest(n: unknown, pad: unknown): string {
  return `${String(n)}|${createHash("md5").update(String(pad)).digest("hex")}`;
}

describe("clients reading a large shape page by page while it changes", { skip: !pgAvailable }, () => {
  let admin: Admin;
  let server: TargetServer;
  const env = { SLIPSTREAM_INSECURE: "true", SLIPSTREAM_SHAPE_CHUNK_BYTES_THRESHOLD: PAGE_BYTES };
  const tables: string[] = [];
  const readers = new Map<Kind, Reader[]>();
  const truth = new Map<Kind, Map<string, string>>();
  let settled = false;
  /** Readers per kind that were still in their first pages when the server was stopped. */
  const midRead = new Map<Kind, number>();
  const live = new Map<Kind, Reader[]>();

  async function read(kind: Kind, table: string, label: string, pace: number, delay: number): Promise<Reader> {
    const reader: Reader = { label, rows: new Map(), pages: 0, firstSyncPages: 0, startOvers: [], refused: [], largestPage: 0, repeatedInserts: 0, finished: false };
    const params = kind.params(table);
    live.set(kind, [...(live.get(kind) ?? []), reader]);
    let offset = "-1";
    let handle = "";
    await sleep(delay);
    const deadline = Date.now() + 100_000;
    while (Date.now() < deadline) {
      let res: Awaited<ReturnType<typeof request>>;
      try {
        res = await request(server.port, `${kind.route}?${qs({ ...params, offset, ...(handle ? { handle } : {}) })}`, { timeoutMs: 20_000 });
      } catch {
        // The server is restarting.
        await sleep(100);
        continue;
      }
      if (res.status === 409) {
        reader.startOvers.push(`409 after ${reader.pages} pages`);
        reader.rows.clear();
        offset = "-1";
        handle = res.headers["electric-handle"] ?? "";
        continue;
      }
      if (res.status !== 200) {
        // No answer (status 0) while the server is down and 503 while it starts or stops are
        // what a deploy looks like to a client; anything else is recorded.
        if (res.status !== 0 && res.status !== 503) reader.refused.push(`${res.status} ${res.body.slice(0, 120)}`);
        if (reader.refused.length > 20) break;
        await sleep(100);
        continue;
      }
      reader.pages++;
      reader.largestPage = Math.max(reader.largestPage, res.body.length);
      handle = res.headers["electric-handle"] ?? handle;
      offset = res.headers["electric-offset"] ?? offset;
      for (const message of messagesOf(res) as Array<{ key?: string; value?: Record<string, unknown>; headers?: { operation?: string; control?: string } }>) {
        const op = message.headers?.operation;
        if (message.headers?.control === "must-refetch") {
          reader.startOvers.push(`must-refetch after ${reader.pages} pages`);
          reader.rows.clear();
          offset = "-1";
          handle = "";
        } else if (op === "insert") {
          if (reader.rows.has(message.key!)) reader.repeatedInserts++;
          reader.rows.set(message.key!, { ...message.value });
        }
        else if (op === "update") reader.rows.set(message.key!, { ...(reader.rows.get(message.key!) ?? {}), ...message.value });
        else if (op === "delete") reader.rows.delete(message.key!);
      }
      const upToDate = "electric-up-to-date" in res.headers;
      if (upToDate && !reader.firstSyncPages) reader.firstSyncPages = reader.pages;
      if (upToDate && settled) {
        reader.finished = true;
        break;
      }
      await sleep(upToDate ? 40 : pace);
    }
    return reader;
  }

  before(async () => {
    admin = await openAdmin();
    server = await TargetServer.start({ env });
    for (const _kind of KINDS) {
      const table = `paged_${uniqueTag()}`;
      tables.push(table);
      await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, n int NOT NULL, pad text NOT NULL)`);
      await admin.query(`INSERT INTO "${table}" SELECT g, 0, repeat(md5(g::text), 14) FROM generate_series(1, ${ROWS}) g`);
    }

    // Readers at four paces, half of them starting while the writes are already under way.
    const running = KINDS.map((kind, k) =>
      Promise.all([
        read(kind, tables[k]!, "a fast reader", 0, 0),
        read(kind, tables[k]!, "a reader pausing 15 ms a page", 15, 0),
        read(kind, tables[k]!, "a reader pausing 40 ms a page", 40, 0),
        read(kind, tables[k]!, "a reader pausing 90 ms a page", 90, 0),
        read(kind, tables[k]!, "a reader that starts during the writes", 25, 1_500),
        read(kind, tables[k]!, "a reader that starts just before the restart", 60, 3_000),
      ])
    );

    let state = SEED;
    const random = (below: number) => {
      state = (state * 1103515245 + 12345) & 0x7fffffff;
      return state % below;
    };
    let next = ROWS;
    const write = async (round: number) => {
      const table = tables[round % tables.length]!;
      const at = 1 + random(ROWS);
      switch (random(5)) {
        case 0:
          return admin.query(`UPDATE "${table}" SET n = n + 1 WHERE id BETWEEN ${at} AND ${at + 400}`);
        case 1:
          return admin.query(`DELETE FROM "${table}" WHERE id BETWEEN ${at} AND ${at + 8}`);
        case 2:
          next += 12;
          return admin.query(`INSERT INTO "${table}" SELECT g, 1, repeat('x', 300) FROM generate_series(${next - 11}, ${next}) g`);
        case 3:
          return admin.query(`UPDATE "${table}" SET n = n + 1, pad = repeat('y', 200) WHERE id % 397 = ${random(397)}`);
        default:
          return admin.query(`INSERT INTO "${table}" SELECT g, 2, 'back' FROM generate_series(${at}, ${at + 8}) g ON CONFLICT (id) DO UPDATE SET n = "${table}".n + 5`);
      }
    };

    for (let round = 0; round < ROUNDS; round++) {
      await write(round);
      await sleep(12);
      if (round === Math.floor(ROUNDS / 2)) {
        // A deploy in the middle of everyone's pages, with writes while the server is down.
        const down = server;
        for (const kind of KINDS) midRead.set(kind, (live.get(kind) ?? []).filter((reader) => reader.pages > 0 && !reader.firstSyncPages).length);
        await down.end("SIGTERM");
        for (let k = 0; k < 6; k++) await write(round + k);
        server = await TargetServer.start({ env, resume: down });
      }
    }
    await sleep(500);
    settled = true;

    for (const [k, kind] of KINDS.entries()) {
      const done = await running[k]!;
      // One more client, after everything: it reads the whole history from its first page.
      done.push(await read(kind, tables[k]!, "a reader that starts after everything", 0, 0));
      readers.set(kind, done);
      const held = await rowsOf(admin, `SELECT id, n, pad FROM "${tables[k]!}"`);
      truth.set(kind, new Map(held.map((row) => [String(row.id), digest(row.n, row.pad)])));
    }
  });

  after(async () => {
    await server?.stop();
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const table of tables) await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close();
  });

  for (const kind of KINDS) {
    it(`${kind.label}: every reader ends with the rows Postgres holds`, () => {
      const want = truth.get(kind)!;
      const problems: string[] = [];
      for (const reader of readers.get(kind)!) {
        if (!reader.finished) problems.push(`${reader.label} was never up to date (${reader.pages} pages, ${reader.refused.slice(0, 2).join("; ")})`);
        let wrong = 0;
        const seen = new Set<string>();
        for (const row of reader.rows.values()) {
          const id = String(row.id);
          seen.add(id);
          if (want.get(id) !== digest(row.n, row.pad)) wrong++;
        }
        const missing = [...want.keys()].filter((id) => !seen.has(id)).length;
        if (wrong || missing) problems.push(`${reader.label}: ${wrong} rows differ from Postgres or are not in it, ${missing} are missing (holds ${reader.rows.size} of ${want.size})`);
      }
      assert.deepEqual(problems, []);
    });

    it(`${kind.label}: no reader was told to start over or was refused, through the writes and the restart`, () => {
      const problems = readers
        .get(kind)!
        .filter((reader) => reader.startOvers.length || reader.refused.length)
        .map((reader) => `${reader.label}: ${[...reader.startOvers, ...reader.refused].slice(0, 3).join("; ")}`);
      assert.deepEqual(problems, []);
    });

    it(`${kind.label}: the first sync really was many pages, and no page was far over the page size`, (t) => {
      const all = readers.get(kind)!;
      t.diagnostic(all.map((reader) => `${reader.firstSyncPages} pages, largest ${reader.largestPage} bytes`).join("; "));
      t.diagnostic(`rows sent again as inserts (the log was compacted under the reader): ${all.map((reader) => reader.repeatedInserts).join(", ")}`);
      t.diagnostic(`${midRead.get(kind)} readers were in the middle of their first pages when the server was stopped`);
      assert.ok((midRead.get(kind) ?? 0) >= 1, "no reader was in the middle of its pages at the restart: the test did not test it");
      for (const reader of all) {
        assert.ok(reader.firstSyncPages >= 20, `${reader.label} was up to date after ${reader.firstSyncPages} pages: the page size is not applied`);
        assert.ok(reader.largestPage <= 5 * Number(PAGE_BYTES), `${reader.label} was sent a page of ${reader.largestPage} bytes with a page size of ${PAGE_BYTES}`);
      }
    });
  }
});
