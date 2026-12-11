/**
 * Row tags, read the way the TanStack client reads them.
 *
 * A shape whose filter has a subquery does not send a delete for every row that leaves
 * when a row of the other table changes. It sends one `move-out` event with a pattern,
 * and the client works out which rows go from the `tags` each row came with. So the
 * client's rows are only right if the server writes tags the way the client reads
 * them. The client that reads them today is `@tanstack/electric-db-collection`
 * (1.0.0-rc.1.8, on `@electric-sql/client` 1.5.28), and it follows the format of the
 * current upstream server:
 *
 * - a tag has one slot per condition of the filter, joined with `/`; an empty slot
 *   means the condition is not part of that OR branch;
 * - a row carries one tag per OR branch, and `active_conditions` says which conditions
 *   hold for it now;
 * - on `move-out {pos, value}` the condition at `pos` becomes inactive for every row
 *   with `value` in that slot, and a row goes when no branch has all of its conditions
 *   active (without `active_conditions`: when its last tag is removed).
 *
 * `TagClient` below applies exactly those rules (a port of `tag-index.ts` and of the
 * tag handling in `electric.ts` of that package) and nothing this server-specific. For
 * eight filters it follows a shape through seven steps and must hold the rows Postgres
 * returns after each. The other suites follow the same filters with `ShapeMirror`,
 * which reads tags the way this server writes them, and pass; this file is about the
 * clients people really use. The same steps were run with the real packages; the
 * results are in the issue.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, knownGap, messagesOf, openAdmin, qs, request, rowsOf, sleep, uniqueTag, type ShapeMessage } from "./harness.ts";

const pgAvailable = await probeLivePostgres();
const GAP = "row tags are not in the format the TanStack client and the current upstream server use (#156)";

type Pattern = { pos: number; value: string };

/** A client that keeps its rows by the TanStack rules for tags and move events. */
class TagClient {
  readonly rows = new Map<string, Record<string, unknown>>();
  /** Every tag seen on a row message, for the checks of the format itself. */
  readonly seen: Array<{ tags: string[]; active: boolean[] | undefined }> = [];
  refetches = 0;
  private handle = "";
  private offset = "-1";
  private readonly tagSets = new Map<string, Set<string>>();
  private readonly index: Array<Map<string, Set<string>>> = [];
  private tagLength: number | undefined;
  private readonly active = new Map<string, boolean[]>();
  private branches: number[][] | undefined;
  private readonly port: () => number;
  private readonly params: Record<string, string>;

  constructor(port: () => number, params: Record<string, string>) {
    this.port = port;
    this.params = params;
  }

  async catchUp(): Promise<void> {
    for (let i = 0; i < 200; i++) {
      const res = await request(this.port(), `/v1/shape?${qs({ ...this.params, offset: this.offset, ...(this.handle ? { handle: this.handle } : {}) })}`);
      if (res.status === 409) {
        this.startOver();
        this.handle = res.headers["electric-handle"] ?? "";
        continue;
      }
      assert.equal(res.status, 200, `the shape answers ${res.status}: ${res.body.slice(0, 200)}`);
      for (const message of messagesOf(res)) this.apply(message);
      this.handle = res.headers["electric-handle"] ?? this.handle;
      this.offset = res.headers["electric-offset"] ?? this.offset;
      if ("electric-up-to-date" in res.headers) return;
    }
    throw new Error("the shape was not up to date after 200 requests");
  }

  private startOver(): void {
    this.refetches++;
    this.offset = "-1";
    this.rows.clear();
    this.tagSets.clear();
    this.index.length = 0;
    this.tagLength = undefined;
    this.active.clear();
    this.branches = undefined;
  }

  private static parse(tag: string): Array<string | null> {
    return tag.split("/").map((slot) => (slot === "" ? null : slot));
  }

  private apply(message: ShapeMessage): void {
    const headers = message.headers;
    if (headers.control === "must-refetch") return this.startOver();
    if (headers.event === "move-out") return this.moveOut(headers.patterns as Pattern[]);
    if (headers.event === "move-in") return this.moveIn(headers.patterns as Pattern[]);
    if (message.key === undefined || typeof headers.operation !== "string") return;
    const key = message.key;
    const tags = headers.tags as string[] | undefined;
    const removed = headers.removed_tags as string[] | undefined;
    const active = headers.active_conditions as boolean[] | undefined;
    if (tags) this.seen.push({ tags, active });
    if (headers.operation === "delete") {
      this.forget(key);
      this.rows.delete(key);
      return;
    }
    if (tags || removed) this.takeTags(key, tags, removed, active);
    if (headers.operation === "insert") this.rows.set(key, { ...message.value });
    // An update for a row the client does not hold does not bring it back.
    else if (this.rows.has(key)) this.rows.set(key, { ...this.rows.get(key), ...message.value });
  }

  private takeTags(key: string, tags: string[] | undefined, removed: string[] | undefined, active: boolean[] | undefined): void {
    let set = this.tagSets.get(key);
    if (!set) this.tagSets.set(key, (set = new Set()));
    for (const tag of tags ?? []) {
      const slots = TagClient.parse(tag);
      if (this.tagLength === undefined) {
        this.tagLength = slots.length;
        for (let i = 0; i < slots.length; i++) this.index[i] = new Map();
      }
      if (slots.length !== this.tagLength) continue;
      set.add(tag);
      slots.forEach((value, pos) => {
        if (value === null) return;
        const byValue = this.index[pos]!;
        if (!byValue.has(value)) byValue.set(value, new Set());
        byValue.get(value)!.add(key);
      });
    }
    // The branches of the filter are learned once, from the first tags that arrive.
    if (tags && this.branches === undefined) {
      this.branches = tags.map((tag) => TagClient.parse(tag).flatMap((value, pos) => (value === null ? [] : [pos])));
    }
    for (const tag of removed ?? []) {
      if (this.tagLength === undefined) break;
      set.delete(tag);
      this.unindex(key, tag);
    }
    if (active && active.length > 0) this.active.set(key, [...active]);
  }

  private unindex(key: string, tag: string): void {
    TagClient.parse(tag).forEach((value, pos) => {
      if (value === null) return;
      const keys = this.index[pos]?.get(value);
      keys?.delete(key);
      if (keys?.size === 0) this.index[pos]!.delete(value);
    });
  }

  private forget(key: string): void {
    if (this.tagLength === undefined) return;
    for (const tag of this.tagSets.get(key) ?? []) if (TagClient.parse(tag).length === this.tagLength) this.unindex(key, tag);
    this.tagSets.delete(key);
    this.active.delete(key);
  }

  private moveOut(patterns: Pattern[]): void {
    if (this.tagLength === undefined) return;
    for (const pattern of patterns) {
      for (const key of [...(this.index[pattern.pos]?.get(pattern.value) ?? [])]) {
        const set = this.tagSets.get(key);
        if (!set) continue;
        const active = this.active.get(key);
        let gone: boolean;
        if (active && this.branches) {
          active[pattern.pos] = false;
          gone = !this.branches.some((positions) => positions.every((pos) => active[pos]));
          if (gone) this.forget(key);
        } else {
          for (const tag of [...set]) {
            if (TagClient.parse(tag)[pattern.pos] !== pattern.value) continue;
            set.delete(tag);
            this.unindex(key, tag);
          }
          gone = set.size === 0;
          if (gone) this.tagSets.delete(key);
        }
        if (gone) this.rows.delete(key);
      }
    }
  }

  private moveIn(patterns: Pattern[]): void {
    if (this.tagLength === undefined) return;
    for (const pattern of patterns) {
      for (const key of this.index[pattern.pos]?.get(pattern.value) ?? []) {
        const active = this.active.get(key);
        if (active) active[pattern.pos] = true;
      }
    }
  }
}

describe("row tags as the TanStack client reads them", { skip: !pgAvailable }, () => {
  const tag = uniqueTag();
  const o = `tags_o_${tag}`;
  const p = `tags_p_${tag}`;
  const c = `tags_c_${tag}`;
  const inParents = `parent_id IN (SELECT id FROM "${p}" WHERE active)`;
  const inOrgs = `owner_id IN (SELECT id FROM "${o}" WHERE plan = 'pro')`;
  /** Whether, on main, a client by the TanStack rules holds the right rows, and whether the tags pass the two checks of their format. */
  const FILTERS: Array<{ label: string; where: string; rows: boolean; separator: boolean; slots: boolean }> = [
    { label: "one subquery", where: inParents, rows: true, separator: true, slots: true },
    { label: "two subqueries joined by AND", where: `${inParents} AND ${inOrgs}`, rows: false, separator: false, slots: true },
    { label: "two subqueries joined by OR", where: `${inParents} OR ${inOrgs}`, rows: false, separator: false, slots: false },
    { label: "a subquery AND a plain condition", where: `${inParents} AND n > 10`, rows: true, separator: true, slots: true },
    { label: "a subquery OR a plain condition", where: `${inParents} OR n > 40`, rows: false, separator: true, slots: false },
    { label: "NOT IN a subquery", where: `parent_id NOT IN (SELECT id FROM "${p}" WHERE active)`, rows: true, separator: true, slots: true },
    { label: "IN one subquery AND NOT IN another", where: `${inParents} AND owner_id NOT IN (SELECT id FROM "${o}" WHERE plan = 'pro')`, rows: true, separator: true, slots: true },
    { label: "two subqueries OR a plain condition", where: `${inParents} OR ${inOrgs} OR n > 44`, rows: false, separator: false, slots: false },
  ];
  const STEPS: Array<{ label: string; sql: string }> = [
    { label: "a parent stops matching", sql: `UPDATE "${p}" SET active = false WHERE id = 1` },
    { label: "an org stops matching", sql: `UPDATE "${o}" SET plan = 'free' WHERE id = 2` },
    { label: "a parent starts to match", sql: `UPDATE "${p}" SET active = true WHERE id = 3` },
    { label: "an org starts to match", sql: `UPDATE "${o}" SET plan = 'pro' WHERE id = 1` },
    { label: "two parents stop matching", sql: `UPDATE "${p}" SET active = false WHERE id IN (2, 3)` },
    { label: "children change parent", sql: `UPDATE "${c}" SET parent_id = 4 WHERE id <= 6` },
  ];
  let admin: PostgresWireClient;
  let server: TargetServer;
  const wrong = new Map<string, string[]>();
  const clients = new Map<string, TagClient>();
  let setupError: string | undefined;

  const printed = (row: Record<string, unknown>): string => `${row.id}: parent ${row.parent_id}, owner ${row.owner_id}, n ${row.n}`;

  before(async () => {
    try {
      admin = await openAdmin();
      await admin.query(`
        CREATE TABLE "${o}" (id int PRIMARY KEY, plan text NOT NULL);
        CREATE TABLE "${p}" (id int PRIMARY KEY, active boolean NOT NULL);
        CREATE TABLE "${c}" (id int PRIMARY KEY, parent_id int, owner_id int, n int NOT NULL);
        INSERT INTO "${o}" SELECT g, CASE WHEN g % 2 = 0 THEN 'pro' ELSE 'free' END FROM generate_series(1, 4) g;
        INSERT INTO "${p}" SELECT g, g % 3 <> 0 FROM generate_series(1, 6) g;
        INSERT INTO "${c}" SELECT g, 1 + g % 6, 1 + g % 4, g FROM generate_series(1, 48) g;
      `);
      server = await TargetServer.start({ env: { ELECTRIC_INSECURE: "true" } });
      for (const filter of FILTERS) {
        clients.set(filter.label, new TagClient(() => server.port, { table: c, where: filter.where }));
        wrong.set(filter.label, []);
      }
      const compare = async (step: string): Promise<void> => {
        const truth = new Map<string, string[]>();
        for (const filter of FILTERS) {
          truth.set(filter.label, (await rowsOf(admin, `SELECT id, parent_id, owner_id, n FROM "${c}" WHERE ${filter.where} ORDER BY id`)).map(printed));
        }
        const held = async (label: string): Promise<string[]> => {
          const client = clients.get(label)!;
          await client.catchUp();
          return [...client.rows.values()].sort((a, b) => Number(a.id) - Number(b.id)).map(printed);
        };
        // Filters that were right so far get time to become right again. One that has been
        // wrong before is looked at once after that, when the server has sent the step.
        const pending = new Set(FILTERS.filter((f) => wrong.get(f.label)!.length === 0).map((f) => f.label));
        for (const deadline = Date.now() + 5_000; pending.size > 0 && Date.now() < deadline; await sleep(100)) {
          for (const label of [...pending]) if (JSON.stringify(await held(label)) === JSON.stringify(truth.get(label))) pending.delete(label);
        }
        await sleep(300);
        for (const filter of FILTERS) {
          const have = await held(filter.label);
          const want = truth.get(filter.label)!;
          const extra = have.filter((row) => !want.includes(row));
          const missing = want.filter((row) => !have.includes(row));
          if (extra.length + missing.length > 0) {
            wrong.get(filter.label)!.push(`${step}: the client holds ${have.length} rows, Postgres returns ${want.length}; not in Postgres: ${JSON.stringify(extra.slice(0, 4))}; missing: ${JSON.stringify(missing.slice(0, 4))}`);
          }
        }
      };
      await compare("first sync");
      for (const step of STEPS) {
        await admin.query(step.sql);
        await compare(step.label);
      }
    } catch (err) {
      setupError = String((err as Error).stack ?? err);
    }
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin).catch(() => {});
      await admin.query(`DROP TABLE IF EXISTS "${c}", "${p}", "${o}" CASCADE`).catch(() => {});
      await admin.close();
    }
  });

  for (const filter of FILTERS) {
    it(`${filter.label}: the client holds the rows Postgres returns at first sync and after each of ${STEPS.length} changes`, filter.rows ? {} : knownGap(GAP), () => {
      assert.equal(setupError, undefined);
      assert.deepEqual(wrong.get(filter.label), []);
      assert.equal(clients.get(filter.label)!.refetches, 0, "the client had to start over");
    });

    it(`${filter.label}: the slots of a tag are joined with a slash`, filter.separator ? {} : knownGap(GAP), () => {
      assert.equal(setupError, undefined);
      const seen = clients.get(filter.label)!.seen;
      assert.ok(seen.length > 0, "no row message came with tags");
      assert.deepEqual([...new Set(seen.flatMap((s) => s.tags).filter((t) => t.includes("|")))].slice(0, 3), []);
    });

    it(`${filter.label}: every tag has one slot for each entry of active_conditions`, filter.slots ? {} : knownGap(GAP), () => {
      assert.equal(setupError, undefined);
      const seen = clients.get(filter.label)!.seen;
      assert.ok(seen.length > 0, "no row message came with tags");
      const odd = seen.filter((s) => s.tags.some((t) => s.active !== undefined && t.split("/").length !== s.active.length));
      assert.deepEqual(odd.slice(0, 3), []);
    });
  }
});
