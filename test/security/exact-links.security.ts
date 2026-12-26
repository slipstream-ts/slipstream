/**
 * Values that differ only past the precision of a double, used to link two tables.
 *
 * The usual way to scope a shape to a tenant is a subquery:
 * `org_id IN (SELECT org_id FROM memberships WHERE ...)`. When the ids are `numeric`
 * (`numeric(20,0)` is a common column type for ids made elsewhere) and a server reads
 * them as doubles, `9007199254740993` and `9007199254740992` are the same number: a row
 * of one organisation is sent to a member of the other, and `NOT IN` hides rows it should
 * show. No error, and nothing in the response says so.
 *
 * For each column type there is an outer table and an inner table whose values are near
 * misses of each other (they differ past the 16th digit, in the last microsecond, or only
 * in how the same value is written). Four readers per type are compared with Postgres by
 * the ids they hold:
 *
 * - a shape with `v IN (SELECT v FROM inner)`,
 * - a shape with `v NOT IN (SELECT v FROM inner)`,
 * - a live query that joins the two tables on `v`,
 * - a live query with `v IN (SELECT v FROM inner)`,
 *
 * at the first sync, after the inner table gains a value and every outer row is updated,
 * and after the inner table loses that value again, for a client that followed and for a
 * new client. A reader the server refuses with a 4xx is a safe answer and passes.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "(#108)";
const DECIMAL_GAP = `two decimals that are the same double link rows that Postgres keeps apart, so a filter with a subquery lets rows through and NOT IN hides rows ${ISSUE}`;
const JSON_GAP = `a live query treats two JSON documents as equal when their numbers are the same double ${ISSUE}`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;
type Reader = "in" | "notIn" | "liveJoin" | "liveIn";
const READERS: Array<[Reader, string]> = [
  ["in", "a shape with v IN (SELECT v ...)"],
  ["notIn", "a shape with v NOT IN (SELECT v ...)"],
  ["liveJoin", "a live query joining on v"],
  ["liveIn", "a live query with v IN (SELECT v ...)"],
];

/** Column type, the outer table's values, the inner table's near misses, and the readers that differ today. */
const TYPES: Array<[type: string, outer: string[], inner: string[], gaps?: Partial<Record<Reader, string>>]> = [
  [
    "numeric",
    ["9007199254740993", "0.10000000000000000001", "1.50", "1000000000000000000000000000001", "5", "123456789012345678901234567891"],
    ["9007199254740992", "0.1", "1.5", "1e30", "123456789012345678901234567890"],
    { in: DECIMAL_GAP, notIn: DECIMAL_GAP, liveJoin: DECIMAL_GAP, liveIn: DECIMAL_GAP },
  ],
  [
    "numeric(20,0)",
    ["9007199254740993", "12345678901234567891", "5"],
    ["9007199254740992", "12345678901234567890", "5"],
    { in: DECIMAL_GAP, notIn: DECIMAL_GAP, liveJoin: DECIMAL_GAP, liveIn: DECIMAL_GAP },
  ],
  ["bigint", ["9007199254740993", "-9223372036854775808", "5"], ["9007199254740992", "-9223372036854775807", "5"]],
  ["float8", ["0.30000000000000004", "5", "'-0'"], ["0.3", "5", "0"]],
  ["real", ["0.1", "16777218", "3"], ["0.1", "16777216", "4"]],
  ["text", ["'9007199254740993'", "'1.50'", "'5'", "'a '"], ["'9007199254740992'", "'1.5'", "'5'", "'a'"]],
  ["timestamptz", ["'2024-01-01 00:00:00.000001+00'", "'2024-01-01 00:00:00+00'"], ["'2024-01-01 00:00:00.000002+00'", "'2024-01-01 01:00:00+01'"]],
  ["time", ["'00:00:00.000001'", "'12:00'"], ["'00:00:00.000002'", "'12:00:00.000000'"]],
  ["uuid", ["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a12'"], ["'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'", "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13'"]],
  [
    "jsonb",
    [`'{"id":9007199254740993}'`, `'[1.50]'`, `'{"a":1,"b":2}'`],
    [`'{"id":9007199254740992}'`, `'[1.5]'`, `'{"b":2,"a":1}'`],
    { liveJoin: JSON_GAP, liveIn: JSON_GAP },
  ],
  [
    "numeric[]",
    ["'{9007199254740993}'", "'{1.50}'", "'{1,2}'"],
    ["'{9007199254740992}'", "'{1.5}'", "'{2,1}'"],
    { in: DECIMAL_GAP, notIn: DECIMAL_GAP, liveJoin: DECIMAL_GAP, liveIn: DECIMAL_GAP },
  ],
  ["bigint[]", ["'{9007199254740993}'", "'{5}'"], ["'{9007199254740992}'", "'{5}'"]],
];

describe("values that differ past the precision of a double, as the link between two tables", { skip: pgAvailable ? false : "needs a live Postgres" }, () => {
  const tag = uniqueTag();
  const outerTable = (k: number): string => `xla_${tag}_${k}`;
  const innerTable = (k: number): string => `xlb_${tag}_${k}`;
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;
  const problems = new Map<string, string[]>();

  function readers(k: number): Record<Reader, { mirror: ShapeMirror; truth: string }> {
    const a = outerTable(k);
    const b = innerTable(k);
    const isIn = `v IN (SELECT v FROM "${b}")`;
    const notIn = `v NOT IN (SELECT v FROM "${b}")`;
    const join = `SELECT x.id FROM "${a}" x JOIN "${b}" y ON x.v = y.v`;
    return {
      in: { mirror: new ShapeMirror(port, { table: a, where: isIn }, "/v1/shape"), truth: `SELECT id FROM "${a}" WHERE ${isIn}` },
      notIn: { mirror: new ShapeMirror(port, { table: a, where: notIn }, "/v1/shape"), truth: `SELECT id FROM "${a}" WHERE ${notIn}` },
      liveJoin: { mirror: new ShapeMirror(port, { sql: join }, "/v1/query"), truth: join },
      liveIn: { mirror: new ShapeMirror(port, { sql: `SELECT id FROM "${a}" WHERE ${isIn}` }, "/v1/query"), truth: `SELECT id FROM "${a}" WHERE ${isIn}` },
    };
  }

  const sorted = (ids: unknown[]): string =>
    ids
      .map(Number)
      .sort((x, y) => x - y)
      .join(",");

  /** Follows a reader until it holds the ids Postgres has, for at most `waitMs`, and records a difference. */
  async function compare(k: number, reader: Reader, who: string, mirror: ShapeMirror, truth: string, waitMs: number): Promise<void> {
    const want = sorted((await rowsOf(admin, truth)).map((row) => row.id));
    const deadline = Date.now() + waitMs;
    let got = "";
    for (;;) {
      await mirror.catchUp();
      if (mirror.refused) {
        // A refusal is a safe answer; anything but a 4xx is not.
        if (!/^4\d\d /.test(mirror.refused)) problems.get(`${k} ${reader}`)!.push(`${who}: ${mirror.refused.slice(0, 160)}`);
        return;
      }
      got = sorted([...mirror.rows.values()].map((row) => row.id));
      if (got === want || Date.now() > deadline) break;
      await sleep(200);
    }
    if (got !== want) problems.get(`${k} ${reader}`)!.push(`${who} holds the ids [${got}], Postgres has [${want}]`);
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    for (const [k, [type, outer, inner]] of TYPES.entries()) {
      await admin.query(`CREATE TABLE "${outerTable(k)}" (id int PRIMARY KEY, v ${type}, note text)`);
      await admin.query(`CREATE TABLE "${innerTable(k)}" (id int PRIMARY KEY, v ${type})`);
      await admin.query(`INSERT INTO "${outerTable(k)}" VALUES ${outer.map((v, i) => `(${i + 1}, ${v}, 'row ${i + 1}')`).join(", ")}`);
      await admin.query(`INSERT INTO "${innerTable(k)}" VALUES ${inner.map((v, i) => `(${i + 1}, ${v})`).join(", ")}`);
    }
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const followers = TYPES.map((_, k) => readers(k));
    for (const [k] of TYPES.entries()) {
      for (const [reader] of READERS) {
        problems.set(`${k} ${reader}`, []);
        const { mirror, truth } = followers[k]![reader];
        await compare(k, reader, "at the first sync, the client", mirror, truth, 0);
      }
    }
    const stages: Array<[string, (k: number) => Promise<unknown>]> = [
      [
        "after the inner table gained a value and every outer row was updated",
        async (k) => {
          const outer = TYPES[k]![1];
          await admin.query(`INSERT INTO "${innerTable(k)}" VALUES (50, ${outer[0]})`);
          await admin.query(`UPDATE "${outerTable(k)}" SET note = 'changed'`);
        },
      ],
      ["after the inner table lost that value", (k) => admin.query(`DELETE FROM "${innerTable(k)}" WHERE id = 50`)],
    ];
    for (const [stage, write] of stages) {
      for (const [k] of TYPES.entries()) await write(k);
      for (const [k, [, , , gaps]] of TYPES.entries()) {
        const fresh = readers(k);
        for (const [reader] of READERS) {
          // A reader that is expected to differ gets a short wait, so that a strict run stays short.
          const waitMs = gaps?.[reader] ? 1_000 : 15_000;
          await compare(k, reader, `${stage}, a client that followed`, followers[k]![reader].mirror, followers[k]![reader].truth, waitMs);
          await compare(k, reader, `${stage}, a new client`, fresh[reader].mirror, fresh[reader].truth, 0);
        }
      }
    }
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.stop();
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const [k] of TYPES.entries()) {
      await admin?.query(`DROP TABLE IF EXISTS "${outerTable(k)}"`).catch(() => {});
      await admin?.query(`DROP TABLE IF EXISTS "${innerTable(k)}"`).catch(() => {});
    }
    await admin?.close();
  });

  it("the server is up", async () => {
    assert.equal((await server.health()).ok, true);
  });

  for (const [k, [type, , , gaps]] of TYPES.entries()) {
    for (const [reader, title] of READERS) {
      it(`${type}: ${title} holds the rows Postgres selects`, gaps?.[reader] ? knownGap(gaps[reader]!) : {}, () => {
        assert.deepEqual(problems.get(`${k} ${reader}`), []);
      });
    }
  }
});
