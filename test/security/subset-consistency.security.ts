/**
 * A subset snapshot and the log after it must cover every change.
 *
 * In on-demand sync a client does not read the whole shape. It follows the
 * `changes_only` log and asks for the rows it needs with subset requests
 * (`subset__where`, `subset__order_by`, `subset__limit`). The answer to a subset request
 * names an offset, and the client goes on reading the log from that offset
 * (`@electric-sql/client` 1.5.28 takes offset and handle from every snapshot answer;
 * `@tanstack/electric-db-collection` in `on-demand` mode works this way). So the rows of
 * the snapshot plus the log after that offset have to add up to what Postgres holds: a
 * change may arrive twice, it may never be in neither.
 *
 * Here one connection writes all the time (updates, inserts, deletes, one row each)
 * while readers take a snapshot of the whole table, read the log from the offset of the
 * answer until the writer has stopped, and compare with Postgres. A first reader does
 * the same with no writer, which must always work.
 *
 * On main the offset of the answer is read after the query, so a transaction that
 * commits in between is lost for that reader (#159): about one reader in nine at 300
 * writes a second. With that many readers a run that loses nothing is very unlikely, so
 * the gap shows in every strict run, but which reader loses which row differs.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, knownGap, messagesOf, openAdmin, qs, request, rowsOf, sleep, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();
const GAP = "the offset a subset answer names is read after its query, so a change that commits in between is lost (#159)";
const READERS = 80;

type Reader = { rows: Map<string, Record<string, unknown>>; offset: string; handle: string };

describe("a subset snapshot and the log after it cover every change", { skip: !pgAvailable }, () => {
  const tag = uniqueTag();
  const t = `subcon_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;
  const refusals: string[] = [];
  let quiet: Reader | undefined;
  const fromNow: Reader[] = [];
  const fromOwnOffset: Reader[] = [];
  let writes = 0;

  const canon = (rows: Iterable<Record<string, unknown>>): string[] => [...rows].map((r) => `${String(r.id)}|${String(r.n)}|${String(r.name)}`).sort();

  /** One subset request for the whole table; the reader goes on from the offset of the answer. */
  const snapshot = async (position: { offset: string; handle?: string }): Promise<Reader | undefined> => {
    const res = await request(server.port, `/v1/shape?${qs({ table: t, log: "changes_only", offset: position.offset, ...(position.handle ? { handle: position.handle } : {}), subset__where: "true = true", subset__params: "{}" })}`);
    if (res.status !== 200) {
      refusals.push(`${res.status} ${res.body.slice(0, 120)}`);
      return undefined;
    }
    const body = JSON.parse(res.body) as { data: Array<{ key: string; value: Record<string, unknown> }> };
    return { rows: new Map(body.data.map((m) => [m.key, { ...m.value }])), offset: res.headers["electric-offset"] ?? "", handle: res.headers["electric-handle"] ?? "" };
  };

  /** Reads the changes_only log from the reader's offset until the server says up to date. */
  const follow = async (reader: Reader): Promise<void> => {
    for (let i = 0; i < 500; i++) {
      const res = await request(server.port, `/v1/shape?${qs({ table: t, log: "changes_only", offset: reader.offset, handle: reader.handle })}`);
      assert.equal(res.status, 200, `the log after a snapshot answers ${res.status}: ${res.body.slice(0, 200)}`);
      for (const m of messagesOf(res)) {
        if (!m.key || typeof m.headers.operation !== "string") continue;
        if (m.headers.operation === "delete") reader.rows.delete(m.key);
        else if (m.headers.operation === "insert") reader.rows.set(m.key, { ...(m.value ?? {}) });
        else reader.rows.set(m.key, { ...(reader.rows.get(m.key) ?? {}), ...(m.value ?? {}) });
      }
      reader.offset = res.headers["electric-offset"] ?? reader.offset;
      if ("electric-up-to-date" in res.headers) return;
    }
    throw new Error("the log after a snapshot never said up to date");
  };

  /** How many of the readers hold other rows than Postgres, with the first differences. */
  const wrongAmong = async (readers: Reader[]): Promise<{ wrong: number; examples: string[] }> => {
    const truth = canon((await rowsOf(admin, `SELECT id, n, name FROM "${t}"`)) as Array<Record<string, unknown>>);
    const examples: string[] = [];
    let wrong = 0;
    for (const [i, reader] of readers.entries()) {
      await follow(reader);
      const have = canon(reader.rows.values());
      if (JSON.stringify(have) === JSON.stringify(truth)) continue;
      wrong++;
      if (examples.length < 3) examples.push(`reader ${i}: not in Postgres ${JSON.stringify(have.filter((x) => !truth.includes(x)).slice(0, 2))}, missing ${JSON.stringify(truth.filter((x) => !have.includes(x)).slice(0, 2))}`);
    }
    return { wrong, examples };
  };

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, n int NOT NULL, name text)`);
    await admin.query(`INSERT INTO "${t}" SELECT g, g, 'name ' || g FROM generate_series(1, 300) g`);
    server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
    // The shape exists before anything is written.
    await request(server.port, `/v1/shape?${qs({ table: t, offset: "-1" })}`);
    quiet = await snapshot({ offset: "now" });
    await admin.query(`UPDATE "${t}" SET n = n + 1000 WHERE id <= 5; DELETE FROM "${t}" WHERE id = 6; INSERT INTO "${t}" VALUES (1000, 1, 'after the snapshot')`);

    let stop = false;
    const writer = (async () => {
      const w = await openAdmin();
      let seed = 11;
      const rnd = (n: number): number => {
        seed = (seed * 1103515245 + 12345) & 0x7fffffff;
        return seed % n;
      };
      while (!stop) {
        const id = 1 + rnd(330);
        const kind = rnd(10);
        if (kind < 6) await w.query(`UPDATE "${t}" SET n = ${rnd(1000)} WHERE id = ${id}`);
        else if (kind < 8) await w.query(`INSERT INTO "${t}" VALUES (${id}, ${rnd(1000)}, 'new') ON CONFLICT (id) DO UPDATE SET name = 'again', n = excluded.n`);
        else await w.query(`DELETE FROM "${t}" WHERE id = ${id}`);
        writes++;
      }
      await w.close();
    })();
    for (let i = 0; i < READERS; i++) {
      // The way a new on-demand client starts: no position yet.
      const first = await snapshot({ offset: "now" });
      if (first) fromNow.push(first);
      // The way it asks for its next subset: with the position it has, which is then replaced by the answer's.
      const position = await request(server.port, `/v1/shape?${qs({ table: t, log: "changes_only", offset: "now" })}`);
      const next = await snapshot({ offset: position.headers["electric-offset"] ?? "now", handle: position.headers["electric-handle"] });
      if (next) fromOwnOffset.push(next);
      await sleep(10);
    }
    stop = true;
    await writer;
    await sleep(500);
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${t}"`).catch(() => {});
      await admin.close();
    }
  });

  it("every subset request was answered", () => {
    assert.deepEqual(refusals, []);
    assert.equal(fromNow.length, READERS);
    assert.equal(fromOwnOffset.length, READERS);
    assert.ok(writes > 200, `the writer made ${writes} writes while the readers took their snapshots`);
  });

  it("a reader whose snapshot was taken while nothing was written ends with the rows Postgres holds", async () => {
    assert.ok(quiet, "the first subset request was answered");
    const { wrong, examples } = await wrongAmong([quiet]);
    assert.equal(wrong, 0, examples.join("; "));
  });

  it(`${READERS} readers that start with offset=now during writes end with the rows Postgres holds`, knownGap(GAP), async () => {
    const { wrong, examples } = await wrongAmong(fromNow);
    assert.equal(wrong, 0, `${wrong} of ${fromNow.length} readers missed a change (${writes} writes): ${examples.join("; ")}`);
  });

  it(`${READERS} readers that ask with an offset of their own during writes end with the rows Postgres holds`, knownGap(GAP), async () => {
    const { wrong, examples } = await wrongAmong(fromOwnOffset);
    assert.equal(wrong, 0, `${wrong} of ${fromOwnOffset.length} readers missed a change (${writes} writes): ${examples.join("; ")}`);
  });
});
