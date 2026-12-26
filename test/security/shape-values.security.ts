/**
 * The rows a shape sends do not depend on the shape's filter.
 *
 * A plain shape passes each column value through as Postgres prints it. A shape whose
 * filter has a subquery is served by another part of the server, and it must send the
 * same rows in the same form: a client that parses `0.1` from a `real` column must not get
 * `0.10000000149011612` once an access rule is added to the filter, and an array of arrays
 * must stay an array of arrays.
 *
 * For each column type below there is one table. A plain shape and a shape with
 * `where=id IN (SELECT id FROM other)` follow it, and their rows are compared value by
 * value: at first sync, after every row was updated and copied, and for a new client.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { knownGap, openAdmin, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();

const ISSUE = "#314";
const GAP = `a shape with a subquery sends this type's values in another form than the plain shape (${ISSUE})`;

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/** Column type ("{mood}" is an enum made for the run), sample values as SQL, and whether the values differ today. */
const TYPES: Array<[type: string, values: string[], gap?: boolean]> = [
  ["bool", ["true", "false"]],
  ["smallint", ["-32768", "32767"]],
  ["int", ["-2147483648", "2147483647"]],
  ["bigint", ["9007199254740993", "-9223372036854775808"]],
  ["numeric", ["1.50", "12345678901234567890.123456789", "'NaN'", "0.000", "1e30", "-0.10"]],
  ["numeric(10,2)", ["1.5", "100", "-0.01"]],
  ["real", ["0.1", "1e10", "'NaN'", "'Infinity'", "1.17549435e-38", "16777217", "-0", "3.4028235e38"], true],
  ["float8", ["0.1", "1e300", "'NaN'", "'-Infinity'", "0.1::float8 + 0.2::float8", "-0", "5e-324", "1e21", "123456789012345680000"], true],
  ["money", ["'12.50'", "'-1'"]],
  ["text", ["''", "'a b'", "E'tab\\there'", "'ünï 😀'", "'\"quoted\"'", "'back\\\\slash'"]],
  ["varchar(5)", ["'a'", "'a  '"]],
  ["char(3)", ["'a'", "'abc'"]],
  ["name", ["'alice'"]],
  ["bytea", ["'\\x'", "'\\x00ff41'"]],
  ["uuid", ["'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'"]],
  ["date", ["'2024-02-29'", "'0001-01-01'", "'infinity'", "'0044-03-15 BC'", "'9999-12-31'"]],
  ["time", ["'16:05'", "'23:59:59.999999'", "'24:00'"]],
  ["timetz", ["'16:05+00'", "'01:00:00-08'"]],
  ["timestamp", ["'2024-01-01'", "'2024-06-01 12:30:45.123456'", "'infinity'", "'0044-03-15 12:00:00 BC'"]],
  ["timestamptz", ["'2024-01-01 00:00:00+00'", "'2024-06-01 12:30:45.123456+02'", "'-infinity'", "'1999-12-31 23:59:59.5-05'"]],
  ["interval", ["'1 day'", "'1 mon 2 days 03:04:05.5'", "'-90 minutes'", "'0'", "'1 year 2 mons'", "'25:00:00'"]],
  ["json", [`'{"b": 2,  "a": 1}'`, `'[1, 2.50, "x"]'`, `'"s"'`, `'null'`, `'9007199254740993'`], true],
  ["jsonb", [`'{"b": 2, "a": 1.50}'`, `'[1, 2, {"k": null}]'`, `'"s"'`, `'null'`, `'1e3'`, `'{"big": 12345678901234567890}'`], true],
  ["inet", ["'192.168.1.5'", "'10.1.2.3/24'", "'::1'"]],
  ["cidr", ["'10.0.0.0/8'"]],
  ["macaddr", ["'08:00:2b:01:02:03'"]],
  ["bit(4)", ["B'1010'"]],
  ["varbit", ["B'101'", "B''"]],
  ["{mood}", ["'sad'", "'happy'"]],
  ["int4range", ["'[1,5)'", "'empty'", "'[5,)'"]],
  ["numrange", ["'[1.5,2.50]'"]],
  ["daterange", ["'[2024-01-01,2024-02-01)'"]],
  ["tstzrange", ["'[2024-01-01 00:00+00,2024-02-01 00:00+00)'"]],
  ["int[]", ["'{1,2}'", "'{}'", "'{NULL,5}'", "'{{1,2},{3,4}}'"], true],
  ["text[]", ["'{a,b}'", `'{"a b",NULL,"c,d","","NULL"}'`, `'{"q\\"uote","back\\\\slash"}'`]],
  ["numeric[]", ["'{1.50,2.0}'"], true],
  ["bool[]", ["'{t,f,NULL}'"], true],
  ["real[]", ["'{0.1,1e10}'"], true],
  ["float8[]", ["'{0.1,NaN,Infinity}'"]],
  ["timestamptz[]", ["'{\"2024-01-01 00:00:00+00\"}'"]],
  ["uuid[]", ["'{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}'"]],
  ["jsonb[]", [`'{"{\\"a\\": 1}"}'`], true],
  ["interval[]", ["'{\"1 day\",\"01:30:00\"}'"]],
  ["xml", ["'<a>1</a>'"]],
  ["point", ["'(1,2)'"]],
  ["oid", ["42"]],
  ["pg_lsn", ["'0/3A'"]],
  ["tsvector", ["'a b'"]],
  [`"char"`, ["'a'"]],
];

describe("a shape with a subquery sends the rows the plain shape sends", { skip: !pgAvailable && "needs a live Postgres" }, () => {
  const tag = uniqueTag();
  const other = `svo_${tag}`;
  const mood = `svm_${tag}`;
  const tableOf = (k: number): string => `sv_${tag}_${k}`;
  let admin: Admin;
  let server: TargetServer;
  const port = (): number => server.port;
  const problems = new Map<number, string[]>(TYPES.map((_, k) => [k, []]));
  const ran = new Set<number>();
  let besideNumeric = "not run";

  const subquery = (): string => `id IN (SELECT id FROM "${other}")`;
  const rowsOf = (mirror: ShapeMirror): Map<string, string> => new Map([...mirror.rows.values()].map((row) => [String(row.id), JSON.stringify(row)]));

  /** The two shapes hold the same rows with the same values. */
  function compare(k: number, plain: ShapeMirror, withSubquery: ShapeMirror, stage: string): void {
    const found = problems.get(k)!;
    if (plain.refused || withSubquery.refused) {
      found.push(`${stage}: refused (${plain.refused ?? "plain accepted"}; ${withSubquery.refused ?? "subquery accepted"})`);
      return;
    }
    const want = rowsOf(plain);
    const got = rowsOf(withSubquery);
    if (want.size !== got.size) found.push(`${stage}: ${want.size} rows in the plain shape, ${got.size} with the subquery`);
    for (const [id, row] of want) {
      const theirs = got.get(id);
      if (theirs !== undefined && theirs !== row) {
        found.push(`${stage}: row ${id} is ${row} in the plain shape and ${theirs} with the subquery`);
        break;
      }
    }
  }

  /** Follows both shapes until they hold `count` rows, for at most 15 seconds. */
  async function settle(plain: ShapeMirror, withSubquery: ShapeMirror, count: number): Promise<void> {
    const deadline = Date.now() + 15_000;
    for (;;) {
      await plain.catchUp();
      await withSubquery.catchUp();
      if (plain.refused || withSubquery.refused) return;
      if ((plain.rows.size === count && withSubquery.rows.size === count) || Date.now() > deadline) return;
      await sleep(200);
    }
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TYPE "${mood}" AS ENUM ('sad', 'ok', 'happy')`);
    await admin.query(`CREATE TABLE "${other}" (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${other}" SELECT g FROM generate_series(1, 200) g`);
    for (const [k, [type, values]] of TYPES.entries()) {
      await admin.query(`CREATE TABLE "${tableOf(k)}" (id int PRIMARY KEY, c ${type.replace("{mood}", `"${mood}"`)}, k int)`);
      await admin.query(`INSERT INTO "${tableOf(k)}" VALUES ${values.map((value, n) => `(${n + 1}, ${value}, 0)`).join(", ")}, (${values.length + 1}, NULL, 0)`);
    }
    // The control: the same `real` values in a table that also has a numeric column.
    const control = `sv_${tag}_n`;
    await admin.query(`CREATE TABLE "${control}" (id int PRIMARY KEY, c real, n numeric)`);
    await admin.query(`INSERT INTO "${control}" VALUES (1, 0.1, 1.50), (2, 1e10, NULL)`);
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const followers: Array<[ShapeMirror, ShapeMirror]> = [];
    for (const [k, [, values]] of TYPES.entries()) {
      const plain = new ShapeMirror(port, { table: tableOf(k) }, "/v1/shape");
      const withSubquery = new ShapeMirror(port, { table: tableOf(k), where: subquery() }, "/v1/shape");
      await settle(plain, withSubquery, values.length + 1);
      compare(k, plain, withSubquery, "at first sync");
      followers.push([plain, withSubquery]);
    }
    // Every row is updated in a column beside the value, and copied.
    for (const [k] of TYPES.entries()) {
      await admin.query(`UPDATE "${tableOf(k)}" SET k = 1`);
      await admin.query(`INSERT INTO "${tableOf(k)}" SELECT id + 100, c, 2 FROM "${tableOf(k)}"`);
    }
    for (const [k, [, values]] of TYPES.entries()) {
      const [plain, withSubquery] = followers[k]!;
      await settle(plain, withSubquery, 2 * (values.length + 1));
      compare(k, plain, withSubquery, "after the writes");
      const freshPlain = new ShapeMirror(port, { table: tableOf(k) }, "/v1/shape");
      const freshSubquery = new ShapeMirror(port, { table: tableOf(k), where: subquery() }, "/v1/shape");
      await settle(freshPlain, freshSubquery, 2 * (values.length + 1));
      compare(k, freshPlain, freshSubquery, "for a new client");
      ran.add(k);
    }

    const plain = new ShapeMirror(port, { table: control }, "/v1/shape");
    const withSubquery = new ShapeMirror(port, { table: control, where: subquery() }, "/v1/shape");
    await settle(plain, withSubquery, 2);
    const want = [...rowsOf(plain).values()].join(" ");
    const got = [...rowsOf(withSubquery).values()].join(" ");
    besideNumeric = plain.refused || withSubquery.refused ? "refused" : want === got ? "same" : `plain ${want}; with the subquery ${got}`;
  });

  after(async () => {
    if (!pgAvailable) return;
    await server?.dropReplicationObjects(admin).catch(() => {});
    await server?.stop().catch(() => {});
    for (const [k] of TYPES.entries()) await admin.query(`DROP TABLE IF EXISTS "${tableOf(k)}"`).catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS "sv_${tag}_n", "${other}"`).catch(() => {});
    await admin.query(`DROP TYPE IF EXISTS "${mood}"`).catch(() => {});
    await admin.close();
  });

  for (const [k, [type, , gap]] of TYPES.entries()) {
    it(`${type.replace("{mood}", "an enum")} values are the same with and without a subquery`, gap ? knownGap(GAP) : {}, () => {
      assert.ok(ran.has(k), "the comparison did not run");
      const found = problems.get(k)!;
      assert.equal(found.length, 0, found.join("; "));
    });
  }

  it("real values beside a numeric column are the same with and without a subquery", () => {
    assert.equal(besideNumeric, "same");
  });

  it("the server is ready at the end", async () => {
    assert.ok(server.alive(), "the server process ended");
    const health = await server.health();
    assert.ok(health.ok, "the server does not say it is ready");
  });
});
