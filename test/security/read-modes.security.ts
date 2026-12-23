/**
 * Every way of reading a shape ends with the rows Postgres holds.
 *
 * The protocol gives a client several ways to follow the same shape, and the other files
 * in this suite use only one of them (asking again until the server says "up to date").
 * Here seven clients follow each of four shapes at once, each in another way:
 *
 *   - by asking again, by long-polling (`live=true`), and over a streaming response
 *     (`live_sse=true`), resuming a stream the way the official client does;
 *   - with `replica=full`, where an update carries the whole row and the old values of
 *     what changed, by asking again and over a stream;
 *   - with `log=changes_only`, where the client starts with nothing and is sent changes
 *     only, by asking again and by long-polling.
 *
 * The tables then go through thirteen kinds of change. Among them are a deploy and a
 * crash of the server with writes while it is down, and the deletion of the shape itself
 * under its clients. After each, every client must hold
 * what Postgres holds for its shape (a `changes_only` client: every row that changed
 * since it started, and no row that Postgres does not hold). With `replica=full` every
 * message is also checked as it arrives: an insert and an update carry every column of
 * the shape, `old_value` holds exactly the columns that changed with the values the
 * client held, and a delete carries the row the client held.
 *
 * Responses can be cached, so the last part checks revalidation: a request repeated with
 * its ETag is answered 304 only while its answer would be the same.
 */

import assert from "node:assert/strict";
import http from "node:http";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, brief, messagesOf, openAdmin, qs, request, rowsOf, sleep, uniqueTag, type HttpResult, type ShapeMessage } from "./harness.ts";
import { ShapeMirror, canonicalRow, type Row } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

interface ShapeDef {
  label: string;
  columns: string[];
  params: (t: string, p: string) => Record<string, string>;
  truth: (t: string, p: string) => string;
}

const ALL = ["id", "parent_id", "n", "name", "big"];
const SHAPES: ShapeDef[] = [
  { label: "the whole table", columns: ALL, params: (t) => ({ table: t }), truth: (t) => `SELECT ${ALL.join(", ")} FROM "${t}"` },
  { label: "a filter", columns: ALL, params: (t) => ({ table: t, where: "n > 50" }), truth: (t) => `SELECT ${ALL.join(", ")} FROM "${t}" WHERE n > 50` },
  {
    label: "a filter and a column list",
    columns: ["id", "name"],
    params: (t) => ({ table: t, where: "n > 50", columns: "id,name" }),
    truth: (t) => `SELECT id, name FROM "${t}" WHERE n > 50`,
  },
  {
    label: "a subquery filter",
    columns: ALL,
    params: (t, p) => ({ table: t, where: `parent_id IN (SELECT id FROM "${p}" WHERE active)` }),
    truth: (t, p) => `SELECT ${ALL.join(", ")} FROM "${t}" WHERE parent_id IN (SELECT id FROM "${p}" WHERE active)`,
  },
];

type Transport = "asking again" | "long-polling" | "a stream";
interface Mode {
  label: string;
  transport: Transport;
  extra: Record<string, string>;
}
const MODES: Mode[] = [
  { label: "asking again", transport: "asking again", extra: {} },
  { label: "long-polling", transport: "long-polling", extra: {} },
  { label: "a stream", transport: "a stream", extra: {} },
  { label: "replica=full, asking again", transport: "asking again", extra: { replica: "full" } },
  { label: "replica=full, a stream", transport: "a stream", extra: { replica: "full" } },
  { label: "changes_only, asking again", transport: "asking again", extra: { log: "changes_only", replica: "full" } },
  { label: "changes_only, long-polling", transport: "long-polling", extra: { log: "changes_only", replica: "full" } },
];

/** A value Postgres stores out of line, so an update that leaves it alone does not carry it. */
const BIG = `(SELECT string_agg(md5(g::text || '-' || i::text), '') FROM generate_series(1, 150) i)`;

const ROUNDS: Array<{ label: string; deleteShapes?: boolean; restart?: "SIGTERM" | "SIGKILL"; sql: (t: string, p: string) => string[] }> = [
  { label: "inserts", sql: (t) => [`INSERT INTO "${t}" SELECT 500 + g, 1 + g % 6, g * 9, 'added ' || g, NULL FROM generate_series(1, 12) g`] },
  { label: "an update of a column no filter uses", sql: (t) => [`UPDATE "${t}" SET name = name || ' renamed' WHERE id % 5 = 0`] },
  { label: "updates that move rows into and out of a filter", sql: (t) => [`UPDATE "${t}" SET n = 101 - n WHERE id % 7 = 0`] },
  { label: "primary keys that change", sql: (t) => [`UPDATE "${t}" SET id = id + 1000 WHERE id IN (3, 60, 64)`] },
  { label: "deletes", sql: (t) => [`DELETE FROM "${t}" WHERE id % 11 = 0`] },
  { label: "updates that leave a large value alone", sql: (t) => [`UPDATE "${t}" SET n = n + 40 WHERE big IS NOT NULL AND id % 3 = 0`, `UPDATE "${t}" SET name = 'large ' || id WHERE big IS NOT NULL AND id % 3 = 1`] },
  {
    label: "one transaction that touches the same rows several times",
    sql: (t) => [
      `BEGIN; INSERT INTO "${t}" VALUES (2001, 1, 10, 'in and', NULL); UPDATE "${t}" SET n = 90 WHERE id = 2001; UPDATE "${t}" SET name = 'twice' WHERE id = 2001; ` +
        `INSERT INTO "${t}" VALUES (2002, 2, 99, 'gone again', NULL); DELETE FROM "${t}" WHERE id = 2002; UPDATE "${t}" SET n = 5 WHERE id = 5; UPDATE "${t}" SET n = 95 WHERE id = 5; ` +
        `DELETE FROM "${t}" WHERE id = 7; INSERT INTO "${t}" VALUES (7, 3, 77, 'reborn', NULL); COMMIT`,
    ],
  },
  { label: "an update that changes nothing, then one more row", sql: (t) => [`UPDATE "${t}" SET n = n WHERE id < 30`, `INSERT INTO "${t}" VALUES (3000, 1, 60, 'after nothing', NULL)`] },
  { label: "a parent that starts to match and one that stops", sql: (_t, p) => [`UPDATE "${p}" SET active = NOT active WHERE id IN (1, 2)`] },
  {
    label: "the server is stopped and started again (a deploy), with writes while it is down",
    restart: "SIGTERM",
    sql: (t) => [`UPDATE "${t}" SET name = name || ' during the deploy' WHERE id % 6 = 2`, `INSERT INTO "${t}" VALUES (5000, 4, 80, 'new during the deploy', NULL)`, `DELETE FROM "${t}" WHERE id = 9`],
  },
  {
    label: "the server is killed and started again, with writes while it is down",
    restart: "SIGKILL",
    sql: (t) => [`UPDATE "${t}" SET n = n + 1, name = name || ' during the outage' WHERE id % 6 = 4`, `INSERT INTO "${t}" VALUES (5001, 2, 90, 'new during the outage', NULL)`, `DELETE FROM "${t}" WHERE id = 13`],
  },
  {
    label: "the shape is deleted under its clients (DELETE /v1/shape), then rows change",
    deleteShapes: true,
    sql: (t) => [`UPDATE "${t}" SET name = name || ' after the delete' WHERE id % 4 = 1`, `INSERT INTO "${t}" VALUES (4000, 2, 70, 'new after the delete', NULL)`],
  },
  { label: "TRUNCATE and new rows", sql: (t) => [`TRUNCATE "${t}"`, `INSERT INTO "${t}" SELECT g, 1 + g % 6, g * 5, 'second life ' || g, NULL FROM generate_series(1, 20) g`] },
];

/** One client. The rows live in a ShapeMirror; this class brings the messages to it. */
class Reader {
  readonly mirror: ShapeMirror;
  readonly problems: string[] = [];
  /** For `changes_only`: ids of rows that changed since this client last started over. */
  readonly expected = new Set<string>();
  refused: string | undefined;
  refetches = 0;
  /** Row messages that arrived on a held request or a stream, not on a plain one. */
  pushed = 0;
  private handle = "";
  private offset = "-1";
  private cursor = "";
  private synced = false;
  private stopped = false;
  private streamReq: http.ClientRequest | undefined;
  private loop: Promise<void> | undefined;
  private readonly port: () => number;
  private readonly params: Record<string, string>;
  readonly shape: ShapeDef;
  readonly mode: Mode;

  constructor(port: () => number, shape: ShapeDef, mode: Mode, t: string, p: string) {
    this.port = port;
    this.shape = shape;
    this.mode = mode;
    this.params = { ...shape.params(t, p), ...mode.extra };
    this.mirror = new ShapeMirror(port, this.params);
  }

  get changesOnly(): boolean {
    return this.mode.extra.log === "changes_only";
  }

  private note(problem: string): void {
    if (this.problems.length < 5) this.problems.push(problem);
  }

  private startOver(handle?: string): void {
    this.mirror.startOver(handle);
    this.handle = handle ?? "";
    this.offset = "-1";
    this.cursor = "";
    this.synced = false;
    this.refetches++;
    this.expected.clear();
  }

  /** The checks on each message as it arrives, then the mirror applies it. Returns true on must-refetch. */
  private take(messages: ShapeMessage[]): boolean {
    const full = this.mode.extra.replica === "full";
    const redelivery = this.mode.transport === "a stream";
    if (messages.some((m) => m.headers.control === "must-refetch")) return this.mirror.apply(messages);
    for (const m of messages) {
      this.check(m, full, redelivery);
      this.mirror.apply([m]);
    }
    return false;
  }

  private check(m: ShapeMessage, full: boolean, redelivery: boolean): void {
    const op = m.headers.operation;
    if (!m.key || typeof op !== "string") return;
    const held = this.mirror.rows.get(m.key);
    const value = (m.value ?? {}) as Row;
    const missing = this.shape.columns.filter((c) => !(c in value));
    const foreign = Object.keys(value).filter((c) => !this.shape.columns.includes(c));
    if (foreign.length) this.note(`${op} for ${m.key} carries columns outside the shape: ${foreign.join(", ")}`);
    if (op === "insert" && missing.length) this.note(`insert for ${m.key} lacks ${missing.join(", ")}`);
    if (op === "update" && !held && !this.changesOnly && !redelivery) this.note(`update for ${m.key}, which the client does not hold`);
    if (!full) return;
    if ((op === "update" || op === "delete") && missing.length) this.note(`${op} for ${m.key} lacks ${missing.join(", ")} although replica=full`);
    if (op === "update" && held) {
      const old = ((m as { old_value?: Row }).old_value ?? {}) as Row;
      const repeated = this.shape.columns.every((c) => held[c] === value[c]);
      for (const c of this.shape.columns) {
        const changed = held[c] !== value[c];
        if (changed && !(c in old)) this.note(`update for ${m.key}: ${c} changed and is not in old_value`);
        if (c in old && old[c] !== held[c] && !(redelivery && repeated)) this.note(`update for ${m.key}: old_value.${c} is ${brief(String(old[c]))}, the client held ${brief(String(held[c]))}`);
        if (c in old && !changed && !(redelivery && repeated)) this.note(`update for ${m.key}: old_value names ${c}, which did not change`);
      }
    }
    if (op === "delete" && held && !missing.length && canonicalRow(value) !== canonicalRow(held)) this.note(`delete for ${m.key} carries another row than the client held`);
  }

  private url(live: Record<string, string> = {}): string {
    return `/v1/shape?${qs({ ...this.params, offset: this.offset, ...(this.handle ? { handle: this.handle } : {}), ...live })}`;
  }

  /** Plain requests until the server says "up to date". */
  async sync(): Promise<void> {
    this.refused = undefined;
    for (let i = 0; i < 200; i++) {
      const res = await request(this.port(), this.url(), { timeoutMs: 15_000 });
      if (res.status === 409) {
        this.startOver(res.headers["electric-handle"]);
        continue;
      }
      if (res.status !== 200) {
        this.refused = `${res.status} ${brief(res.body)}`;
        return;
      }
      this.handle = res.headers["electric-handle"] ?? this.handle;
      this.offset = res.headers["electric-offset"] ?? this.offset;
      this.cursor = res.headers["electric-cursor"] ?? this.cursor;
      if (this.take(messagesOf(res))) {
        this.startOver();
        continue;
      }
      if ("electric-up-to-date" in res.headers) {
        this.synced = true;
        return;
      }
    }
    throw new Error("the server never said the client was up to date");
  }

  private async longPoll(): Promise<void> {
    while (!this.stopped) {
      if (!this.synced) {
        await this.sync().catch(() => {});
        if (!this.synced) await sleep(100);
        continue;
      }
      let res: HttpResult;
      try {
        res = await request(this.port(), this.url({ live: "true", ...(this.cursor ? { cursor: this.cursor } : {}) }), { timeoutMs: 40_000 });
      } catch {
        await sleep(50);
        continue;
      }
      if (this.stopped) return;
      // No answer at all: the server is away (a restart). A client waits and asks again.
      if (res.status === 0) {
        await sleep(50);
        continue;
      }
      // A refusal only counts while it lasts: the next answer that is not one clears it.
      if (res.status === 200 || res.status === 204 || res.status === 409) this.refused = undefined;
      if (res.status === 409) this.startOver(res.headers["electric-handle"]);
      else if (res.status === 200) {
        this.handle = res.headers["electric-handle"] ?? this.handle;
        this.offset = res.headers["electric-offset"] ?? this.offset;
        this.cursor = res.headers["electric-cursor"] ?? this.cursor;
        const messages = messagesOf(res);
        this.pushed += messages.filter((m) => m.headers.operation).length;
        if (this.take(messages)) this.startOver();
      } else if (res.status !== 204) {
        this.refused = `${res.status} ${brief(res.body)}`;
        await sleep(100);
      }
    }
  }

  /** One streaming response, read to its end. The place to resume from comes from each `up-to-date` event, as in the official client. */
  private stream(): Promise<"ended" | "refetch" | "error"> {
    return new Promise((resolve) => {
      const req = http.get({ host: "127.0.0.1", port: this.port(), path: this.url({ live: "true", live_sse: "true" }), agent: false }, (res) => {
        if (res.statusCode !== 200) {
          res.resume();
          if (res.statusCode === 409) this.startOver(String(res.headers["electric-handle"] ?? "") || undefined);
          else this.refused = `${res.statusCode} on the stream`;
          resolve(res.statusCode === 409 ? "refetch" : "error");
          return;
        }
        this.refused = undefined;
        let buffered = "";
        let outcome: "ended" | "refetch" = "ended";
        res.on("data", (chunk: Buffer) => {
          if (outcome === "refetch") return;
          buffered += chunk.toString();
          for (let end = buffered.indexOf("\n\n"); end >= 0; end = buffered.indexOf("\n\n")) {
            const event = buffered.slice(0, end);
            buffered = buffered.slice(end + 2);
            if (!event.startsWith("data: ")) continue;
            let message: ShapeMessage;
            try {
              message = JSON.parse(event.slice(6)) as ShapeMessage;
            } catch {
              this.note(`an event that is not JSON: ${brief(event)}`);
              continue;
            }
            if (message.headers.operation) this.pushed++;
            if (this.take([message])) {
              outcome = "refetch";
              this.startOver();
              req.destroy();
              return;
            }
            if (message.headers.control === "up-to-date" && message.headers.global_last_seen_lsn) this.offset = `${String(message.headers.global_last_seen_lsn)}_0`;
          }
        });
        res.on("end", () => resolve(outcome));
        res.on("close", () => resolve(outcome));
        res.on("error", () => resolve(outcome === "refetch" ? "refetch" : "error"));
      });
      this.streamReq = req;
      req.on("error", () => resolve("error"));
    });
  }

  private async follow(): Promise<void> {
    while (!this.stopped) {
      if (!this.synced) {
        await this.sync().catch(() => {});
        if (!this.synced) await sleep(100);
        continue;
      }
      const outcome = await this.stream();
      if (outcome === "error" && !this.stopped) await sleep(50);
    }
  }

  async start(): Promise<void> {
    await this.sync();
    if (this.mode.transport === "long-polling") this.loop = this.longPoll();
    if (this.mode.transport === "a stream") this.loop = this.follow();
  }

  /** For the client that asks again: one more round of asking. The others are fed by their loops. */
  async advance(): Promise<void> {
    if (this.mode.transport === "asking again") await this.sync().catch((err) => void (this.refused = String((err as Error).message)));
  }

  stop(): void {
    this.stopped = true;
    this.streamReq?.destroy();
  }

  /** What differs from Postgres, or undefined. `truth` is the shape's rows in Postgres. */
  difference(truth: Row[]): string | undefined {
    if (this.refused) return `refused: ${this.refused}`;
    const want = new Set(truth.map(canonicalRow));
    const have = [...this.mirror.rows.values()];
    const extra = have.find((row) => !want.has(canonicalRow(row)));
    if (extra) return `holds a row Postgres does not: ${brief(canonicalRow(extra))}`;
    if (this.changesOnly) {
      const ids = new Set(have.map((row) => String(row.id)));
      const there = new Set(truth.map((row) => String(row.id)));
      const lacking = [...this.expected].filter((id) => there.has(id) && !ids.has(id));
      return lacking.length ? `${lacking.length} changed rows never arrived, for example id ${lacking[0]}` : undefined;
    }
    return have.length === truth.length ? undefined : `holds ${have.length} rows, Postgres holds ${truth.length}`;
  }
}

describe("every way of reading a shape ends with the rows Postgres holds", { skip: !pgAvailable }, () => {
  const tag = uniqueTag();
  const t = `modes_${tag}`;
  const p = `modes_parent_${tag}`;
  let admin: PostgresWireClient;
  let server: TargetServer;
  let setupError: string | undefined;
  const readers: Reader[] = [];
  /** "shape | mode | phase" to what differed. */
  const results = new Map<string, string | undefined>();
  const phases = ["the first sync", ...ROUNDS.map((r) => r.label)];
  /** Per restart round: the clients that had to start over, and the waiting clients that were sent nothing afterwards. */
  const acrossRestart = new Map<string, { startedOver: string[]; notPushed: string[] }>();

  const truthOf = (shape: ShapeDef): Promise<Row[]> => rowsOf(admin, shape.truth(t, p)) as Promise<Row[]>;

  const settle = async (phase: string, patienceMs: number): Promise<void> => {
    for (const deadline = Date.now() + patienceMs; ; await sleep(100)) {
      let differing = 0;
      for (const shape of SHAPES) {
        const mine = readers.filter((r) => r.shape === shape);
        await Promise.all(mine.map((r) => r.advance()));
        const truth = await truthOf(shape);
        for (const reader of mine) {
          const d = reader.difference(truth);
          results.set(`${shape.label} | ${reader.mode.label} | ${phase}`, d);
          if (d) differing++;
        }
      }
      if (differing === 0 || Date.now() > deadline) return;
    }
  };

  before(async () => {
    try {
      admin = await openAdmin();
      await admin.query(`CREATE TABLE "${p}" (id int PRIMARY KEY, active boolean NOT NULL)`);
      await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, parent_id int NOT NULL, n int NOT NULL, name text NOT NULL, big text)`);
      await admin.query(`ALTER TABLE "${t}" ALTER COLUMN big SET STORAGE EXTERNAL`);
      await admin.query(`INSERT INTO "${p}" SELECT g, g % 2 = 0 FROM generate_series(1, 6) g`);
      await admin.query(`INSERT INTO "${t}" SELECT g, 1 + g % 6, g, 'row ' || g, CASE WHEN g % 4 = 0 THEN ${BIG} END FROM generate_series(1, 100) g`);
      server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });
      for (const shape of SHAPES) for (const mode of MODES) readers.push(new Reader(() => server.port, shape, mode, t, p));
      for (const reader of readers) await reader.start();
      await settle(phases[0]!, 10_000);

      for (const round of ROUNDS) {
        const before = new Map<ShapeDef, Map<string, string>>();
        for (const shape of SHAPES) before.set(shape, new Map((await truthOf(shape)).map((row) => [String(row.id), canonicalRow(row)])));
        if (round.deleteShapes) {
          for (const shape of SHAPES) {
            for (const replica of [{}, { replica: "full" }] as Array<Record<string, string>>) {
              const res = await request(server.port, `/v1/shape?${qs({ ...shape.params(t, p), ...replica })}`, { method: "DELETE" });
              if (res.status < 200 || res.status > 204) throw new Error(`DELETE of ${shape.label} was answered ${res.status} ${brief(res.body)}`);
            }
          }
        }
        const down = round.restart ? server : undefined;
        const counts = readers.map((r) => ({ refetches: r.refetches, pushed: r.pushed }));
        if (down) await down.end(round.restart!);
        for (const sql of round.sql(t, p)) await admin.query(sql);
        if (down) server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: down });
        for (const shape of SHAPES) {
          const was = before.get(shape)!;
          const changed = (await truthOf(shape)).filter((row) => was.get(String(row.id)) !== canonicalRow(row)).map((row) => String(row.id));
          for (const reader of readers) if (reader.shape === shape && reader.changesOnly) for (const id of changed) reader.expected.add(id);
        }
        await settle(round.label, 15_000);
        if (down) {
          acrossRestart.set(round.label, {
            startedOver: readers.filter((r, i) => r.refetches > counts[i]!.refetches).map((r) => `${r.shape.label}, read by ${r.mode.label}`),
            notPushed: readers.filter((r, i) => r.mode.transport !== "asking again" && r.pushed === counts[i]!.pushed).map((r) => `${r.shape.label}, read by ${r.mode.label}`),
          });
        }
      }
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    for (const reader of readers) reader.stop();
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${t}", "${p}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  for (const shape of SHAPES) {
    for (const mode of MODES) {
      for (const phase of phases) {
        it(`${shape.label}, read by ${mode.label}: ${phase}`, () => {
          assert.equal(setupError, undefined);
          const key = `${shape.label} | ${mode.label} | ${phase}`;
          assert.ok(results.has(key), "this phase was not reached");
          assert.equal(results.get(key), undefined);
        });
      }
      it(`${shape.label}, read by ${mode.label}: every message was what the mode promises`, (ctx) => {
        assert.equal(setupError, undefined);
        const reader = readers.find((r) => r.shape === shape && r.mode === mode)!;
        ctx.diagnostic(`${reader.refetches} refetches, ${reader.mirror.repeatedInserts.length} inserts for rows already held, ${reader.pushed} row messages pushed`);
        assert.deepEqual(reader.problems, []);
        if (mode.transport !== "asking again") assert.ok(reader.pushed > 0, "nothing ever arrived on a held request or a stream");
      });
    }
  }

  // A restart keeps every shape: clients go on from where they were, and what was written meanwhile reaches the waiting ones.
  for (const round of ROUNDS.filter((r) => r.restart)) {
    it(`${round.label}: no client had to start over, and every waiting client was sent the changes`, () => {
      assert.equal(setupError, undefined);
      const seen = acrossRestart.get(round.label);
      assert.ok(seen, "this round was not reached");
      assert.deepEqual(seen.startedOver, [], "clients that were told to fetch the shape again");
      assert.deepEqual(seen.notPushed, [], "waiting clients that were sent nothing after the restart");
    });
  }

  // Revalidation. Runs after the rounds, on the same server.
  for (const shape of SHAPES) {
    it(`${shape.label}: a request repeated with its ETag is answered 304 only while its answer would be the same`, async () => {
      assert.equal(setupError, undefined);
      const params = shape.params(t, p);
      const get = (extra: Record<string, string>, etag?: string): Promise<HttpResult> =>
        request(server.port, `/v1/shape?${qs({ ...params, ...extra })}`, { headers: etag ? { "if-none-match": etag } : {}, timeoutMs: 15_000 });
      let res = await get({ offset: "-1" });
      assert.equal(res.status, 200, brief(res.body));
      const handle = String(res.headers["electric-handle"]);
      let offset = String(res.headers["electric-offset"]);
      for (let i = 0; i < 50 && !("electric-up-to-date" in res.headers); i++) {
        res = await get({ handle, offset });
        assert.equal(res.status, 200, brief(res.body));
        offset = String(res.headers["electric-offset"]);
      }
      const current = await get({ handle, offset });
      const etag = String(current.headers.etag ?? "");
      assert.ok(etag, "the response has no ETag");

      const same = await get({ handle, offset }, etag);
      assert.ok(same.status === 304 || (same.status === 200 && same.body === current.body), `repeated with its ETag: ${same.status} ${brief(same.body)}`);
      if (same.status === 304) assert.equal(same.body, "", "a 304 with a body");

      for (const other of [`"nonsense"`, etag.replace(/^"[^:]*/, '"another-handle')]) {
        const res2 = await get({ handle, offset }, other);
        assert.equal(res2.status, 200, `If-None-Match: ${other} was answered ${res2.status}`);
      }

      await admin.query(`UPDATE "${t}" SET name = name || ' +' WHERE id = (SELECT min(id) FROM (${shape.truth(t, p)}) s)`);
      let fresh = await get({ handle, offset });
      for (const deadline = Date.now() + 10_000; !messagesOf(fresh).some((m) => m.headers.operation) && Date.now() < deadline; await sleep(50)) fresh = await get({ handle, offset });
      assert.ok(messagesOf(fresh).some((m) => m.headers.operation), "the change never arrived on a plain request");
      const revalidated = await get({ handle, offset }, etag);
      assert.equal(revalidated.status, 200, "the old ETag still gets a 304 although the answer has changed");
      assert.ok(messagesOf(revalidated).some((m) => m.headers.operation), "the answer to the old ETag does not carry the change");
      assert.notEqual(String(revalidated.headers.etag), etag, "the changed answer has the old ETag");
    });
  }
});
