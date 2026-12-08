/**
 * Regression tests for bugs found while reviewing PR #23 (security hardening).
 *
 * The WHERE / ORDER BY text that a client sends is checked by the TypeScript
 * lexer and parser and then sent to PostgreSQL as text. So every place where
 * the two disagree about what the text means is a way around the checks.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import {
  buildOrderedParamList,
  PostgresWireClient,
  shiftSqlPlaceholders,
} from "../src/pg/wire.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { SqlSyntaxError } from "../src/where/lexer.ts";
import { parseWhereClause } from "../src/where/parser.ts";
import type { RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();

interface ShapeResponse {
  status: number;
  body: string;
  handle: string | null;
  offset: string | null;
}

async function getShape(
  server: RunningElectricServer,
  query: Record<string, string>
): Promise<ShapeResponse> {
  const url = new URL(`${server.url}/v1/shape`);
  for (const [k, v] of Object.entries(query)) url.searchParams.set(k, v);
  const res = await fetch(url);
  return {
    status: res.status,
    body: await res.text(),
    handle: res.headers.get("electric-handle"),
    offset: res.headers.get("electric-offset"),
  };
}

describe("PR #23 review: `--` comments end where PostgreSQL ends them", () => {
  it("ends a line comment at a carriage return, not only at a line feed", () => {
    // PostgreSQL ends a `--` comment at \n or \r. If the lexer only stops at \n,
    // everything between the \r and the next \n is hidden from the parser but
    // executed by PostgreSQL.
    const ast = parseWhereClause("org = 1 --\r OR org = 2");
    assert.equal(ast.kind, "binary");
    assert.equal(ast.kind === "binary" && ast.op, "OR");

    assert.throws(
      () => parseWhereClause("org = 1 --\r OR (SELECT pg_sleep(10)) IS NULL"),
      SqlSyntaxError
    );
  });
});

describe(
  "PR #23 review: SQL injection through line comments (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    const runTag = Date.now().toString(36);
    const table = `rv23_items_${runTag}`;
    const slotName = `rv23_slot_${runTag}`;
    const pubName = `rv23_pub_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningElectricServer;

    async function advisoryLocksHeld(key: number): Promise<number> {
      const res = await admin.query(
        `SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND objid = ${key}`
      );
      return Number(res[0]!.rows[0]!.n);
    }

    function orgsIn(body: string): string[] {
      const parsed = JSON.parse(body) as
        | Array<{ value?: { org?: string } }>
        | { data: Array<{ value?: { org?: string } }> };
      const items = Array.isArray(parsed) ? parsed : parsed.data;
      return items.filter((m) => m.value).map((m) => m.value!.org!);
    }

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(
        `CREATE TABLE "${table}" (id INT PRIMARY KEY, org INT, name TEXT);
         INSERT INTO "${table}" VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 2, 'c')`
      );
      electric = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: LIVE_PG_URL,
        slotName,
        publicationName: pubName,
      });
    });

    after(async () => {
      await electric?.stop();
      if (admin) {
        await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${pubName}"`)
          .catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    it("does not let `where` run SQL that the parser never saw", async () => {
      const key = 2323001;
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: `org = 1 --\r OR (SELECT pg_try_advisory_lock(${key}))`,
      });
      assert.equal(
        await advisoryLocksHeld(key),
        0,
        "PostgreSQL ran a subquery hidden behind `--\\r` in the where clause"
      );
      assert.equal(res.status, 400, res.body);
    });

    it("does not let `subset__where` escape the shape's own where clause", async () => {
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: "org = 1",
        subset__where: "1 = 1 --\r) OR (1 = 1",
        subset__order_by: "id",
        subset__limit: "10",
      });
      if (res.status === 200) {
        assert.deepEqual(
          orgsIn(res.body).filter((org) => org !== "1"),
          [],
          "subset snapshot returned rows outside the shape (where org = 1)"
        );
      } else {
        assert.equal(res.status, 400, res.body);
      }
    });

    it("does not let `subset__order_by` run SQL that the parser never saw", async () => {
      const key = 2323002;
      const res = await getShape(electric, {
        table,
        offset: "-1",
        subset__order_by: `id --\r, (SELECT pg_try_advisory_lock(${key}))::int`,
        subset__limit: "10",
      });
      assert.equal(
        await advisoryLocksHeld(key),
        0,
        "PostgreSQL ran a subquery hidden behind `--\\r` in order_by"
      );
      assert.equal(res.status, 400, res.body);
    });

    it("keeps LIMIT when `subset__order_by` ends with a line comment", async () => {
      const res = await getShape(electric, {
        table,
        offset: "-1",
        subset__order_by: "id -- newest last",
        subset__limit: "1",
      });
      assert.equal(res.status, 200, res.body);
      assert.equal(orgsIn(res.body).length, 1, "LIMIT 1 was commented out");
    });

    it("serves a subset when a where clause ends with a line comment", async () => {
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: "org = 2 -- tenant filter",
        subset__where: "id > 0 -- everything",
        subset__order_by: "id",
        subset__limit: "10",
      });
      assert.equal(res.status, 200, res.body);
      assert.deepEqual(orgsIn(res.body), ["2", "2"]);
    });

    it("runs subquery move-ins when the where clause ends with a line comment", async () => {
      const teams = `rv23_teams_${runTag}`;
      const members = `rv23_members_${runTag}`;
      await admin.query(
        `CREATE TABLE "${teams}" (id TEXT PRIMARY KEY, active BOOLEAN NOT NULL);
         CREATE TABLE "${members}" (id TEXT PRIMARY KEY, team_id TEXT NOT NULL, username TEXT NOT NULL);
         INSERT INTO "${teams}" VALUES ('t1', true), ('t2', false);
         INSERT INTO "${members}" VALUES ('m1', 't1', 'alice'), ('m2', 't2', 'bob')`
      );
      try {
        const where = `team_id IN (SELECT id FROM "${teams}" WHERE active = true) -- active teams only`;
        const first = await getShape(electric, { table: members, offset: "-1", where });
        assert.equal(first.status, 200, first.body);
        assert.match(first.body, /alice/);
        assert.doesNotMatch(first.body, /bob/);

        // Activating t2 moves bob in. The move-in query appends
        // `AND "team_id" = ANY($1)` after the where clause.
        await admin.query(`UPDATE "${teams}" SET active = true WHERE id = 't2'`);
        let offset = first.offset!;
        let seen = "";
        const deadline = Date.now() + 5000;
        while (Date.now() < deadline && !/bob/.test(seen)) {
          const live = await getShape(electric, {
            table: members,
            offset,
            handle: first.handle!,
            where,
            live: "true",
          });
          assert.equal(live.status, 200, live.body);
          seen += live.body;
          offset = live.offset ?? offset;
        }
        assert.match(seen, /bob/, "bob never moved in");
      } finally {
        await admin.query(`DROP TABLE IF EXISTS "${members}"`).catch(() => {});
        await admin.query(`DROP TABLE IF EXISTS "${teams}"`).catch(() => {});
      }
    });
  }
);

describe("PR #23 review: WHERE expression depth is bounded for every construct", () => {
  const rel: RelationInfo = {
    oid: 9302,
    schema: "public",
    table: "items",
    replicaIdentity: "d",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
      { name: "org", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    ],
  };

  // Each of these builds one AST level per repetition without nesting any
  // parentheses, so the nesting limit on `(`, NOT and subqueries never sees them.
  const chains: Record<string, string> = {
    "cast chain": "org" + "::int4".repeat(5000) + " > 0",
    "unary minus chain": "- ".repeat(5000) + "org < 0",
    "unary plus chain": "+ ".repeat(5000) + "org > 0",
    "IS NULL chain": "org" + " IS NULL".repeat(5000),
    "OR chain": "org = 1" + " OR org = 1".repeat(5000),
    "AND chain": "org = 1" + " AND org = 1".repeat(5000),
    "arithmetic chain": "org" + " + 1".repeat(5000) + " > 0",
    "concat chain": "org" + " || 'x'".repeat(5000) + " = 'y'",
    "comparison chain": "org" + " = 1".repeat(5000),
    "LIKE chain": "org" + " LIKE 'a'".repeat(5000),
    "IN chain": "org" + " IN (1)".repeat(5000),
    "BETWEEN chain": "org" + " BETWEEN 0 AND 5".repeat(5000),
  };

  for (const [name, where] of Object.entries(chains)) {
    it(`rejects a ${name} with SqlSyntaxError instead of overflowing the stack later`, () => {
      assert.throws(() => parseWhereClause(where), SqlSyntaxError);
    });
  }

  it("still accepts long but reasonable OR / AND lists and evaluates them", () => {
    const or = compileWhereClause(
      Array.from({ length: 400 }, (_, i) => `org = ${i}`).join(" OR ")
    );
    assert.equal(or.evaluate({ id: "1", org: "399" }, rel), true);
    assert.equal(or.evaluate({ id: "1", org: "400" }, rel), false);

    const and = compileWhereClause(
      Array.from({ length: 400 }, (_, i) => `org != ${i}`).join(" AND ")
    );
    assert.equal(and.evaluate({ id: "1", org: "400" }, rel), true);
    assert.equal(and.evaluate({ id: "1", org: "7" }, rel), false);
  });
});

describe(
  "PR #23 review: a deep WHERE clause cannot take the server down (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    const runTag = Date.now().toString(36);
    const table = `rv23_deep_${runTag}`;
    const slotName = `rv23_deep_slot_${runTag}`;
    const pubName = `rv23_deep_pub_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningElectricServer;

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(
        `CREATE TABLE "${table}" (id INT PRIMARY KEY, org INT);
         INSERT INTO "${table}" VALUES (1, 1), (2, 2)`
      );
      electric = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: LIVE_PG_URL,
        slotName,
        publicationName: pubName,
      });
    });

    after(async () => {
      await electric?.stop();
      if (admin) {
        await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${pubName}"`)
          .catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    it("answers 400 to a 9 KB cast chain instead of overflowing the stack in the snapshot callback", async () => {
      // PostgreSQL accepts this, so before the fix the rows came back and the
      // evaluator overflowed the stack inside the snapshot batch callback. That
      // rejection was unhandled, which ends a Node process.
      const unhandled: unknown[] = [];
      const onUnhandled = (err: unknown) => unhandled.push(err);
      process.on("unhandledRejection", onUnhandled);
      try {
        const res = await getShape(electric, {
          table,
          offset: "-1",
          where: "org" + "::int4".repeat(1500) + " > 0",
        });
        await new Promise((r) => setTimeout(r, 200));
        assert.equal(res.status, 400, res.body);
        assert.match(res.body, /maximum depth/);
        assert.deepEqual(unhandled, []);
      } finally {
        process.off("unhandledRejection", onUnhandled);
      }
    });
  }
);

describe(
  "PR #23 review: standard_conforming_strings = off (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    // A role-level setting, so that no other test's session is affected.
    const runTag = Date.now().toString(36);
    const role = `rv23_scs_${runTag}`;
    const table = `rv23_scs_items_${runTag}`;
    const pwned = `rv23_pwned_${runTag}`;
    const slotName = `rv23_scs_slot_${runTag}`;
    const pubName = `rv23_scs_pub_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningElectricServer;

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(
        `CREATE ROLE "${role}" LOGIN SUPERUSER PASSWORD 'password';
         ALTER ROLE "${role}" SET standard_conforming_strings = off;
         CREATE TABLE "${table}" (id INT PRIMARY KEY, name TEXT);
         INSERT INTO "${table}" VALUES (1, 'a')`
      );
      const url = new URL(LIVE_PG_URL);
      url.username = role;
      url.password = "password";
      electric = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: url.toString(),
        slotName,
        publicationName: pubName,
      });
    });

    after(async () => {
      await electric?.stop();
      if (admin) {
        await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
        await admin.query(`DROP TABLE IF EXISTS "${pwned}"`).catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${pubName}"`)
          .catch(() => {});
        await admin.query(`DROP ROLE IF EXISTS "${role}"`).catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    it("does not run stacked statements smuggled through the table name", async () => {
      // With standard_conforming_strings = off, \' is an escaped quote, so
      // doubling the quote no longer closes the hole in the catalog lookup,
      // which still goes through the Simple Query protocol.
      const res = await getShape(electric, {
        schema: "public",
        table: `x\\'; CREATE TABLE "${pwned}" (id INT); SELECT 1 FROM pg_class c WHERE true --`,
        offset: "-1",
      });
      const exists = await admin.query(
        `SELECT count(*) AS n FROM pg_class WHERE relname = '${pwned}'`
      );
      assert.equal(
        Number(exists[0]!.rows[0]!.n),
        0,
        "a CREATE TABLE smuggled through the table parameter was executed"
      );
      assert.equal(res.status, 400, res.body);
    });

    it("reads string literals in `where` the same way the lexer does", async () => {
      const key = 2323003;
      await getShape(electric, {
        table,
        offset: "-1",
        where: `name = '\\'' OR (SELECT pg_try_advisory_lock(${key})) --'`,
      });
      const res = await admin.query(
        `SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND objid = ${key}`
      );
      assert.equal(
        Number(res[0]!.rows[0]!.n),
        0,
        "PostgreSQL ran SQL that the lexer read as part of a string literal"
      );
    });
  }
);

describe(
  "PR #23 review: publication names with capitals (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    const runTag = Date.now().toString(36);
    const table = `rv23_pub_items_${runTag}`;
    const slotName = `rv23_pubcase_slot_${runTag}`;
    const pubName = `Rv23_Mixed,Case_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningElectricServer;

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(
        `CREATE TABLE "${table}" (id INT PRIMARY KEY, name TEXT);
         INSERT INTO "${table}" VALUES (1, 'a')`
      );
      electric = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: LIVE_PG_URL,
        slotName,
        publicationName: pubName,
        livePollTimeoutMs: 3000,
      });
    });

    after(async () => {
      await electric?.stop();
      if (admin) {
        await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${pubName}"`)
          .catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    it("streams changes when the publication name needs quoting", async () => {
      // pgoutput splits `publication_names` like a list of SQL identifiers: it
      // folds unquoted names to lower case and splits them at commas.
      const first = await getShape(electric, { table, offset: "-1" });
      assert.equal(first.status, 200, first.body);
      await admin.query(`INSERT INTO "${table}" VALUES (2, 'live')`);
      const live = await getShape(electric, {
        table,
        offset: first.offset!,
        handle: first.handle!,
        live: "true",
      });
      assert.equal(live.status, 200, live.body);
      assert.match(live.body, /"name":"live"/);
    });
  }
);

describe("PR #23 review: `$n` placeholders are found the way PostgreSQL finds them", () => {
  it("ignores `$n` inside string literals and comments when building the bind list", () => {
    assert.deepEqual(buildOrderedParamList(undefined, "name = '$5 off'"), []);
    assert.deepEqual(buildOrderedParamList(undefined, "org = 2 -- costs $3"), []);
    assert.deepEqual(
      buildOrderedParamList({ "1": "x" }, `"col$9" = $1 AND name = E'\\'$7'`),
      ["x"]
    );
    assert.deepEqual(buildOrderedParamList({ "1": "x" }, "a = $1 AND b = $2"), [
      "x",
      null,
    ]);
  });

  it("shifts placeholders that follow a comment with a quote or an E'' string", () => {
    assert.equal(
      shiftSqlPlaceholders("id > $1 -- it's\n AND name = $2", 1),
      "id > $2 -- it's\n AND name = $3"
    );
    assert.equal(
      shiftSqlPlaceholders("name = E'\\'' OR id = $1", 2),
      "name = E'\\'' OR id = $3"
    );
    assert.equal(
      shiftSqlPlaceholders(`name = '$1' AND "c$2" = $1 -- $3`, 4),
      `name = '$1' AND "c$2" = $5 -- $3`
    );
  });
});

describe(
  "PR #23 review: bind parameters reach PostgreSQL correctly (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    const runTag = Date.now().toString(36);
    const table = `rv23_bind_${runTag}`;
    const slotName = `rv23_bind_slot_${runTag}`;
    const pubName = `rv23_bind_pub_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningElectricServer;

    function idsIn(body: string): string[] {
      const parsed = JSON.parse(body) as
        | Array<{ value?: { id?: string } }>
        | { data: Array<{ value?: { id?: string } }> };
      const items = Array.isArray(parsed) ? parsed : parsed.data;
      return items.filter((m) => m.value).map((m) => m.value!.id!);
    }

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(
        `CREATE TABLE "${table}" (id INT PRIMARY KEY, org INT, name TEXT);
         INSERT INTO "${table}" VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 2, 'c'), (4, 2, '$5 off')`
      );
      electric = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: LIVE_PG_URL,
        slotName,
        publicationName: pubName,
      });
    });

    after(async () => {
      await electric?.stop();
      if (admin) {
        await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
        await admin
          .query(`SELECT pg_drop_replication_slot('${slotName}')`)
          .catch(() => {});
        await admin
          .query(`DROP PUBLICATION IF EXISTS "${pubName}"`)
          .catch(() => {});
        await admin.close().catch(() => {});
      }
    });

    it("creates a shape whose where clause has `$5` inside a string literal", async () => {
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: "name = '$5 off'",
      });
      assert.equal(res.status, 200, res.body);
      assert.deepEqual(idsIn(res.body), ["4"]);
    });

    it("creates a shape whose where clause has `$3` inside a comment", async () => {
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: "org = 1 -- costs $3",
      });
      assert.equal(res.status, 200, res.body);
      assert.deepEqual(idsIn(res.body), ["1"]);
    });

    it("binds subset parameters that follow a comment containing a quote", async () => {
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: "org = $1",
        "params[1]": "2",
        subset__where: "id > $1 -- it's a lower bound\n AND name = $2",
        "subset__params[1]": "0",
        "subset__params[2]": "c",
        subset__order_by: "id",
        subset__limit: "10",
      });
      assert.equal(res.status, 200, res.body);
      assert.deepEqual(idsIn(res.body), ["3"]);
    });

    it("binds subset parameters that follow an E'' string with an escaped quote", async () => {
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: "org = $1",
        "params[1]": "2",
        subset__where: "name = E'\\'' OR id = $1",
        "subset__params[1]": "3",
        subset__order_by: "id",
        subset__limit: "10",
      });
      assert.equal(res.status, 200, res.body);
      assert.deepEqual(idsIn(res.body), ["3"]);
    });
  }
);
