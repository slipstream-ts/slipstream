/**
 * Shapes with a column list.
 *
 * `columns=id,a` promises two things. A value of a column outside the list never leaves the
 * server: not at the first sync, not in an update's old values, not in a delete. And a
 * change that touches only columns outside the list is not a change to the shape, so no
 * message is sent for it: a client that is sent "row 1 was updated" with the values it
 * already holds re-renders for nothing, and the traffic says that something outside its
 * view has changed.
 *
 * Eight shapes with the list `id,a` are followed through the same writes: with and without
 * a subquery in the filter, with `replica=full` and without, on a table with the default
 * replica identity and on one with REPLICA IDENTITY FULL. Every response body is kept as
 * text and searched for the values of the columns outside the list.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, messagesOf, openAdmin, qs, request, sleep, TargetServer, uniqueTag, type ShapeMessage } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#319)";
const REPEAT_GAP = `a shape with a subquery sends an update with unchanged values when only a column outside its column list changes ${ISSUE}`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/** Follows one shape request by request and keeps what was sent. */
class Follower {
  readonly messages: ShapeMessage[] = [];
  readonly bodies: string[] = [];
  refused: string | undefined;
  private offset = "-1";
  private handle: string | undefined;
  private readonly port: () => number;
  readonly params: Record<string, string>;

  constructor(port: () => number, params: Record<string, string>) {
    this.port = port;
    this.params = params;
  }

  /** Reads until the server says there is no more for now. */
  async catchUp(): Promise<void> {
    for (let i = 0; i < 100; i++) {
      const query = qs({ ...this.params, offset: this.offset, ...(this.handle ? { handle: this.handle } : {}) });
      const res = await request(this.port(), `/v1/shape?${query}`, { timeoutMs: 15_000 });
      if (res.status !== 200) {
        this.refused = `${res.status} ${res.body.slice(0, 200)}`;
        return;
      }
      this.handle = res.headers["electric-handle"] ?? this.handle;
      this.offset = res.headers["electric-offset"] ?? this.offset;
      this.bodies.push(res.body);
      this.messages.push(...messagesOf(res));
      if ("electric-up-to-date" in res.headers) return;
    }
    throw new Error("the server never said the client was up to date");
  }

  /** Change messages (not control messages) received from position `from` on. */
  changes(from: number): ShapeMessage[] {
    return this.messages.slice(from).filter((m) => m.headers.operation !== undefined);
  }

  /** Reads until a change to the row with this id has arrived, for at most `waitMs`. */
  async until(from: number, id: string, waitMs: number): Promise<boolean> {
    const deadline = Date.now() + waitMs;
    for (;;) {
      await this.catchUp();
      if (this.refused) return false;
      if (this.changes(from).some((m) => idOf(m) === id)) return true;
      if (Date.now() > deadline) return false;
      await sleep(150);
    }
  }
}

function idOf(message: ShapeMessage): string | undefined {
  const value = (message as { value?: Record<string, unknown> }).value;
  return value?.id === undefined ? undefined : String(value.id);
}

describe("shapes with a column list", { skip: pgAvailable ? false : "needs a live Postgres" }, () => {
  const tag = uniqueTag();
  const tables = { default: `cl_${tag}`, full: `clf_${tag}` };
  const other = `clo_${tag}`;
  // Values of the columns outside the list. Each is one word found nowhere else.
  const hidden = (table: string, stage: string): string => `hid${stage}${table === tables.full ? "f" : "d"}${tag}`;

  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;

  type Shape = { title: string; table: string; subquery: boolean; follower: Follower; repeats: string[]; leaks: string[]; missing: string[] };
  const shapes: Shape[] = [];
  for (const [identity, table] of Object.entries(tables)) {
    for (const subquery of [false, true]) {
      for (const replica of ["default", "full"]) {
        shapes.push({
          title: `${subquery ? "with a subquery" : "plain"}, replica=${replica}, table with ${identity === "full" ? "REPLICA IDENTITY FULL" : "the default replica identity"}`,
          table,
          subquery,
          follower: new Follower(port, {
            table,
            columns: "id,a",
            ...(subquery ? { where: `id IN (SELECT id FROM "${other}")` } : {}),
            ...(replica === "full" ? { replica: "full" } : {}),
          }),
          repeats: [],
          leaks: [],
          missing: [],
        });
      }
    }
  }

  function searchForHidden(shape: Shape, stage: string): void {
    const text = shape.follower.bodies.join("\n");
    for (const word of ["one", "two", "three", "four"].map((s) => hidden(shape.table, s))) {
      if (text.includes(word)) shape.leaks.push(`${stage}: a response holds ${word}, a value of a column outside the list`);
    }
    for (const m of shape.follower.messages) {
      for (const part of ["value", "old_value"] as const) {
        const row = (m as unknown as Record<string, Record<string, unknown> | undefined>)[part];
        const extra = Object.keys(row ?? {}).filter((column) => column !== "id" && column !== "a");
        if (extra.length > 0) {
          shape.leaks.push(`${stage}: a message's ${part} has the columns ${extra.join(", ")}`);
          return;
        }
      }
    }
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${other}" (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${other}" SELECT g FROM generate_series(1, 100) g`);
    for (const table of Object.values(tables)) {
      await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, a text, b text, secret text)`);
      await admin.query(
        `INSERT INTO "${table}" SELECT g, 'a' || g, '${hidden(table, "one")}', '${hidden(table, "two")}' FROM generate_series(1, 6) g`
      );
    }
    await admin.query(`ALTER TABLE "${tables.full}" REPLICA IDENTITY FULL`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    for (const shape of shapes) {
      await shape.follower.catchUp();
      if (shape.follower.refused) shape.missing.push(`first sync refused: ${shape.follower.refused}`);
      else if (shape.follower.changes(0).length !== 6) shape.missing.push(`first sync sent ${shape.follower.changes(0).length} rows, the table has 6`);
      searchForHidden(shape, "at first sync");
    }

    // 1. Only columns outside the list change on rows 1 and 2; then row 6 changes inside the list.
    const marks = new Map<Shape, number>();
    for (const shape of shapes) marks.set(shape, shape.follower.messages.length);
    for (const table of Object.values(tables)) {
      await admin.query(`UPDATE "${table}" SET secret = '${hidden(table, "three")}' WHERE id = 1`);
      await admin.query(`UPDATE "${table}" SET b = '${hidden(table, "four")}', secret = NULL WHERE id = 2`);
      await admin.query(`UPDATE "${table}" SET a = 'marker' WHERE id = 6`);
    }
    for (const shape of shapes) {
      const from = marks.get(shape)!;
      if (!(await shape.follower.until(from, "6", 15_000))) shape.missing.push("the update of a listed column on row 6 did not arrive");
      const repeated = shape.follower.changes(from).filter((m) => idOf(m) === "1" || idOf(m) === "2");
      if (repeated.length > 0) {
        shape.repeats.push(`${repeated.length} message(s) for rows whose listed columns did not change, the first: ${JSON.stringify(repeated[0]).slice(0, 300)}`);
      }
      searchForHidden(shape, "after changes outside the list");
    }

    // 2. A listed column and a column outside the list change together; a row is deleted; a row arrives.
    for (const shape of shapes) marks.set(shape, shape.follower.messages.length);
    for (const table of Object.values(tables)) {
      await admin.query(`UPDATE "${table}" SET a = 'a3 again', secret = '${hidden(table, "three")}' WHERE id = 3`);
      await admin.query(`DELETE FROM "${table}" WHERE id = 4`);
      await admin.query(`INSERT INTO "${table}" VALUES (7, 'a7', '${hidden(table, "four")}', '${hidden(table, "three")}')`);
    }
    for (const shape of shapes) {
      const from = marks.get(shape)!;
      if (!(await shape.follower.until(from, "7", 15_000))) shape.missing.push("the insert of row 7 did not arrive");
      const got = shape.follower.changes(from).map((m) => `${m.headers.operation} ${idOf(m)}`).join(", ");
      if (got !== "update 3, delete 4, insert 7") shape.missing.push(`after an update, a delete and an insert the shape sent [${got}]`);
      searchForHidden(shape, "after changes inside the list");
    }

    // 3. A new client.
    for (const shape of shapes) {
      const fresh = new Follower(port, { ...shape.follower.params });
      await fresh.catchUp();
      // A new client may be sent the first rows and then the changes: what it holds at the end counts.
      const held = new Set<string>();
      for (const m of fresh.changes(0)) {
        if (m.headers.operation === "delete") held.delete(idOf(m)!);
        else held.add(idOf(m)!);
      }
      const ids = [...held].sort().join(",");
      if (fresh.refused) shape.missing.push(`a new client was refused: ${fresh.refused}`);
      else if (ids !== "1,2,3,5,6,7") shape.missing.push(`a new client holds the rows [${ids}]`);
      shape.follower.bodies.push(...fresh.bodies);
      shape.follower.messages.push(...fresh.messages);
      searchForHidden(shape, "for a new client");
    }
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.stop();
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const table of [...Object.values(tables), other]) await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close();
  });

  it("the server is up", async () => {
    assert.equal((await server.health()).ok, true);
  });

  for (const shape of shapes) {
    describe(shape.title, () => {
      it("never sends a value or a column outside the list", () => {
        assert.deepEqual(shape.leaks, []);
      });
      it("sends the changes to listed columns, the deletes and the inserts", () => {
        assert.deepEqual(shape.missing, []);
      });
      it("sends nothing when only columns outside the list change", shape.subquery ? knownGap(REPEAT_GAP) : {}, () => {
        assert.deepEqual(shape.repeats, []);
      });
    });
  }
});
