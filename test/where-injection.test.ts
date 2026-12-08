/**
 * SQL injection through WHERE / ORDER BY text, and the related ways around the
 * parser's checks.
 *
 * The `where`, `subset__where` and `subset__order_by` text a client sends is
 * checked by the TypeScript lexer and parser and then sent to PostgreSQL as
 * text. So every place where the two disagree about what the text means is a
 * way around the checks: SQL that the parser skips as a comment or reads as
 * part of a string, but that PostgreSQL executes.
 *
 * The tests ported from the review of PR #23 (in PR #40, test/review-pr23.test.ts)
 * keep their wording so that the two files are easy to compare.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { SqlSyntaxError, tokenizeWhereClause } from "../src/where/lexer.ts";
import { parseWhereClause } from "../src/where/parser.ts";
import { parseOrderBySql } from "../src/where/subset.ts";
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

describe("`--` comments end where PostgreSQL ends them", () => {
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
    assert.throws(
      () => parseOrderBySql("id --\r, (SELECT pg_sleep(10))"),
      /Unexpected token|Invalid ORDER BY/
    );
  });

  it("still treats \\r\\n and \\n line ends as the end of a comment", () => {
    for (const eol of ["\n", "\r\n", "\r"]) {
      const ast = parseWhereClause(`org = 1 -- first${eol}AND org = 2 -- second`);
      assert.equal(ast.kind === "binary" && ast.op, "AND", JSON.stringify(eol));
    }
  });

  it("does not end a comment at characters PostgreSQL keeps inside it", () => {
    // Form feed, vertical tab and the Unicode line separators do not end a
    // PostgreSQL comment, so the text after them must stay hidden here too.
    for (const ch of ["\f", "\v", " ", " ", "\u0085"]) {
      const ast = parseWhereClause(`org = 1 --${ch} OR org = 2`);
      assert.equal(ast.kind === "binary" && ast.op, "=", JSON.stringify(ch));
    }
  });
});

describe("constructs PostgreSQL reads as comments or strings are not accepted as anything else", () => {
  const hidden = "(SELECT pg_sleep(10)) IS NULL";

  const rejected: Record<string, string> = {
    "block comment": `org = 1 /* note */`,
    "block comment around SQL": `org = 1 /* OR ${hidden} */`,
    "block comment opened inside an operator": `org = 1 -/* x */ 2`,
    "nested block comment": `org = 1 /* a /* b */ OR ${hidden} */`,
    "block comment closed by a line comment": `org = 1 /* --\n OR ${hidden} */`,
    "block comment hiding a quote": `org = 1 /* ' */ OR ${hidden} /* ' */`,
    "dollar-quoted string": `name = $$a$$`,
    "dollar-quoted string hiding SQL": `name = $$ OR ${hidden} OR name = $$`,
    "tagged dollar-quoted string": `name = $t$a$t$`,
    "dollar quote after a parameter": `name = $1$ OR ${hidden} OR name = $1$`,
    "dollar quote after an identifier": `name = a$t$ OR ${hidden} OR $t$ = 'x'`,
    "Unicode-escape string": `name = U&'\\0041'`,
    "Unicode-escape identifier": `U&"name" = 'a'`,
    "adjacent string literals (continuation)": `name = 'a'\n'b'`,
    "backslash before the closing quote of a plain string": `name = '\\'' OR ${hidden} OR name = '\\''`,
    "escaped quote in an E string": `name = E'a\\' OR ${hidden} OR name = E'\\'`,
    "quote inside a quoted identifier": `"name" = 'a' OR "x'" = 'x' OR ${hidden} OR 'x' = "'x"`,
    "statement separator": `org = 1; SELECT 1`,
    "stray backslash": `org = 1 \\ 2`,
    "non-breaking space": `org = 1`,
  };

  for (const [name, where] of Object.entries(rejected)) {
    it(`rejects: ${name}`, () => {
      assert.throws(() => compileWhereClause(where, { "1": "a" }), SqlSyntaxError);
    });
  }

  it("reads `--` and `/*` inside string literals and quoted identifiers as plain text", () => {
    const tokens = tokenizeWhereClause(`"a--b" = '--' OR "c/*d" = '/* x */'`);
    assert.deepEqual(
      tokens.filter((t) => t.type === "STRING").map((t) => t.value),
      ["--", "/* x */"]
    );
    assert.deepEqual(
      tokens.filter((t) => t.type === "QUOTED_IDENT").map((t) => t.value),
      ["a--b", "c/*d"]
    );
  });
});

describe("NUL characters are rejected everywhere in an expression", () => {
  // On the wire a NUL ends the query string, so PostgreSQL would run a shorter
  // text than the one the parser checked.
  const cases: Record<string, string> = {
    "in a comment": "org = 1 --\0",
    "in a string literal": "name = 'a\0b'",
    "in an E string literal": "name = E'a\0b'",
    "in a quoted identifier": '"na\0me" = 1',
    "between tokens": "org = 1 \0",
  };
  for (const [name, where] of Object.entries(cases)) {
    it(`rejects a NUL ${name}`, () => {
      assert.throws(() => compileWhereClause(where), SqlSyntaxError);
    });
  }

  it("rejects a NUL in ORDER BY", () => {
    assert.throws(() => parseOrderBySql("id --\0"), SqlSyntaxError);
  });
});

describe("E'...' escapes decode to the value PostgreSQL reads", () => {
  const decoded: Array<[literal: string, value: string]> = [
    [`E'\\x41'`, "A"],
    [`e'\\x41'`, "A"],
    [`E'\\x4'`, "\x04"],
    [`E'\\x4G'`, "\x04G"],
    [`E'\\x411'`, "A1"],
    [`E'\\x'`, "x"],
    [`E'\\xg'`, "xg"],
    [`E'\\101'`, "A"],
    [`E'\\1011'`, "A1"],
    [`E'\\18'`, "\x018"],
    [`E'\\8'`, "8"],
    [`E'\\u0041'`, "A"],
    [`E'\\u00e9'`, "é"],
    [`E'\\U0001F600'`, "😀"],
    [`E'\\uD83D\\uDE00'`, "😀"],
    [`E'\\uD83D\\U0000DE00'`, "😀"],
    [`E'\\b\\f\\n\\r\\t'`, "\b\f\n\r\t"],
    [`E'\\\\'`, "\\"],
    [`E'\\''`, "'"],
    [`E'\\x27'`, "'"],
    [`E'\\047'`, "'"],
    [`E'\\u0027'`, "'"],
    [`E'a''b'`, "a'b"],
    [`E'\\q\\%\\_'`, "q%_"],
  ];

  for (const [literal, value] of decoded) {
    it(`${literal} is ${JSON.stringify(value)}`, () => {
      const tokens = tokenizeWhereClause(literal);
      assert.equal(tokens[0]!.type, "STRING");
      assert.equal(tokens[0]!.value, value);
      assert.equal(tokens[1]!.type, "EOF");
    });
  }

  // PostgreSQL rejects these, or reads them in a way a JavaScript string cannot
  // follow exactly (a lone byte above 0x7F is part of a multi-byte character).
  const invalid: string[] = [
    `E'\\0'`,
    `E'\\000'`,
    `E'\\x00'`,
    `E'\\u0000'`,
    `E'\\U00000000'`,
    `E'\\xff'`,
    `E'\\377'`,
    `E'\\777'`,
    `E'\\xC3\\xA9'`,
    `E'\\u12'`,
    `E'\\u'`,
    `E'\\U0041'`,
    `E'\\U00110000'`,
    `E'\\uD83D'`,
    `E'\\uD83Dx'`,
    `E'\\uD83D\\u0041'`,
    `E'\\uDE00'`,
    `E'\\v'`,
    `E'abc\\`,
  ];

  for (const literal of invalid) {
    it(`rejects ${literal}`, () => {
      assert.throws(() => tokenizeWhereClause(literal), SqlSyntaxError);
    });
  }
});

describe(
  "SQL injection through line comments (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    const runTag = Date.now().toString(36);
    const table = `inj_items_${runTag}`;
    const slotName = `inj_slot_${runTag}`;
    const pubName = `inj_pub_${runTag}`;
    let admin: PostgresWireClient;
    let electric: RunningElectricServer;

    async function advisoryLocksHeld(key: number): Promise<number> {
      const res = await admin.query(
        `SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND objid = ${key}`
      );
      return Number(res[0]!.rows[0]!.n);
    }

    function valuesIn(body: string): Array<Record<string, string>> {
      const parsed = JSON.parse(body) as
        | Array<{ value?: Record<string, string> }>
        | { data: Array<{ value?: Record<string, string> }> };
      const items = Array.isArray(parsed) ? parsed : parsed.data;
      return items.filter((m) => m.value).map((m) => m.value!);
    }

    function orgsIn(body: string): string[] {
      return valuesIn(body).map((v) => v.org!);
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

    it("does not let `where` return rows the parsed filter excludes", async () => {
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: "org = 1 --\r OR org = 2",
      });
      // Both sides must read this as `org = 1 OR org = 2`.
      assert.equal(res.status, 200, res.body);
      assert.deepEqual(orgsIn(res.body).sort(), ["1", "2", "2"]);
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

    it("does not run stacked statements hidden behind `--\\r` in a subset", async () => {
      // A subset query without parameters goes through the Simple Query
      // protocol, which runs several statements. COMMIT leaves the read-only
      // snapshot transaction, so what follows can write.
      const pwned = `inj_pwned_${runTag}`;
      try {
        const res = await getShape(electric, {
          table,
          offset: "-1",
          subset__where: `1 = 1 --\r); COMMIT; CREATE TABLE "${pwned}" (x INT); COMMIT; SELECT (1`,
          subset__order_by: "id",
          subset__limit: "5",
        });
        const exists = await admin.query(
          `SELECT count(*) AS n FROM pg_class WHERE relname = '${pwned}'`
        );
        assert.equal(
          Number(exists[0]!.rows[0]!.n),
          0,
          "a CREATE TABLE hidden behind `--\\r` in subset__where was executed"
        );
        assert.equal(res.status, 400, res.body);
      } finally {
        await admin.query(`DROP TABLE IF EXISTS "${pwned}"`).catch(() => {});
      }
    });

    it("does not run a subquery hidden behind `--\\r` inside an IN (SELECT ...) filter", async () => {
      const key = 2323004;
      const res = await getShape(electric, {
        table,
        offset: "-1",
        where: `org IN (SELECT org FROM "${table}" WHERE id = 1 --\r OR (SELECT pg_try_advisory_lock(${key}))\n)`,
      });
      assert.equal(await advisoryLocksHeld(key), 0);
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
      const teams = `inj_teams_${runTag}`;
      const members = `inj_members_${runTag}`;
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

    it("answers 400 to a NUL in where, subset__where or subset__order_by", async () => {
      const inWhere = await getShape(electric, {
        table,
        offset: "-1",
        where: "org = 1 --\0",
      });
      assert.equal(inWhere.status, 400, inWhere.body);
      assert.match(inWhere.body, /NUL/);

      const inSubsetWhere = await getShape(electric, {
        table,
        offset: "-1",
        subset__where: "name = 'a\0'",
        subset__order_by: "id",
        subset__limit: "10",
      });
      assert.equal(inSubsetWhere.status, 400, inSubsetWhere.body);
      assert.match(inSubsetWhere.body, /NUL/);

      const inOrderBy = await getShape(electric, {
        table,
        offset: "-1",
        subset__order_by: "id --\0",
        subset__limit: "10",
      });
      assert.equal(inOrderBy.status, 400, inOrderBy.body);
      assert.match(inOrderBy.body, /NUL/);
    });

    it("decodes E'...' escapes to the same value as PostgreSQL", async () => {
      const literals = [
        `E'\\x41'`,
        `E'\\x4G'`,
        `E'\\x411'`,
        `E'\\x'`,
        `E'\\101'`,
        `E'\\1011'`,
        `E'\\18'`,
        `E'\\8'`,
        `E'\\u0041'`,
        `E'\\u00e9'`,
        `E'\\U0001F600'`,
        `E'\\uD83D\\uDE00'`,
        `E'\\b\\f\\n\\r\\t'`,
        `E'\\\\'`,
        `E'\\''`,
        `E'\\x27'`,
        `E'\\047'`,
        `E'a''b'`,
        `E'\\q\\%\\_'`,
      ];
      for (const literal of literals) {
        const res = await admin.query(`SELECT ${literal} AS v`);
        assert.equal(
          tokenizeWhereClause(literal)[0]!.value,
          res[0]!.rows[0]!.v,
          `lexer and PostgreSQL disagree about ${literal}`
        );
      }
    });

    it("returns the rows PostgreSQL matches for a filter with an escaped literal", async () => {
      await admin.query(
        `INSERT INTO "${table}" VALUES (10, 9, 'A'), (11, 9, 'x41')`
      );
      try {
        const where = `name = E'\\x41'`;
        const res = await getShape(electric, { table, offset: "-1", where });
        assert.equal(res.status, 200, res.body);
        const ids = valuesIn(res.body).map((v) => v.id);
        assert.deepEqual(ids, ["10"]);

        // The live filter must agree with the snapshot PostgreSQL returned.
        const rel = {
          oid: 1,
          schema: "public",
          table,
          replicaIdentity: "d" as const,
          columns: [
            { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
            { name: "org", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
            { name: "name", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
          ],
        };
        const filter = compileWhereClause(where);
        assert.equal(filter.evaluate({ id: "10", org: "9", name: "A" }, rel), true);
        assert.equal(filter.evaluate({ id: "11", org: "9", name: "x41" }, rel), false);
      } finally {
        await admin.query(`DELETE FROM "${table}" WHERE id IN (10, 11)`);
      }
    });

    it("never lets PostgreSQL run a subquery hidden by comment or quote characters", async () => {
      // Wraps a subquery in every pair of comment / quote / separator sequences.
      // Whatever the parser accepts is sent to PostgreSQL the way a snapshot
      // sends it; the subquery takes an advisory lock, so it shows if it ran.
      // The parser never accepts a bare subquery, so any lock is an injection.
      const key = 2323005;
      const hidden = `(SELECT pg_try_advisory_lock(${key}))`;
      const delimiters = [
        "", "--", "\r", "\n", "\r\n", "\f", "\v", " ", "\u0085", "/*", "*/",
        "'", "''", '"', '""', "E'", "\\", "\\'", "$$", "$t$", "$1", "U&'", "B'",
        "N'", "X'", "\\x27", "\\047", "\\u0027", ";", "(", ")", "-", "'a'", "::",
        "--\r", "--\n", "/*'", "'--", "E'\\'", "'\\'",
      ];
      const templates: Array<(open: string, close: string) => string> = [
        (open, close) => `org = 1 ${open} OR ${hidden} ${close}`,
        (open, close) => `name = ${open} OR ${hidden} OR name = ${close}`,
        (open, close) => `org = 1 ${open}${hidden}${close}`,
      ];
      const conn = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await conn.connect();
      let accepted = 0;
      const injected: string[] = [];
      try {
        for (const template of templates) {
          for (const open of delimiters) {
            for (const close of delimiters) {
              const where = template(open, close);
              try {
                compileWhereClause(where, { "1": "a" });
              } catch {
                continue;
              }
              accepted++;
              await conn
                .queryParams(
                  `SELECT * FROM "${table}" WHERE (${where}\n)`,
                  where.includes("$1") ? ["a"] : []
                )
                .catch(() => {});
              if ((await advisoryLocksHeld(key)) > 0) {
                injected.push(where);
                await conn.query("SELECT pg_advisory_unlock_all()");
              }
            }
          }
        }
      } finally {
        await conn.close().catch(() => {});
      }
      assert.ok(accepted > 50, `only ${accepted} candidates were accepted`);
      assert.deepEqual(injected.map((w) => JSON.stringify(w)), []);
    });
  }
);

describe(
  "a filter PostgreSQL accepts but the shape rejects cannot crash the server (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    const runTag = Date.now().toString(36);
    const table = `inj_kw_${runTag}`;
    const slotName = `inj_kw_slot_${runTag}`;
    const pubName = `inj_kw_pub_${runTag}`;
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

    // The parser reads these as column names. PostgreSQL reads them as keywords
    // or system columns, so the snapshot query succeeds and returns rows, and
    // the column check then fails inside the snapshot batch callback. That
    // rejection was unhandled, which ends a Node process: one request took the
    // server down.
    const wheres = [
      "current_user IS NOT NULL",
      "user IS NOT NULL",
      "session_user IS NOT NULL",
      "current_catalog IS NOT NULL",
      "tableoid > 0",
      "ctid IS NOT NULL",
      "xmin IS NOT NULL",
    ];

    for (const where of wheres) {
      it(`answers 400 to where=${where}`, async () => {
        const unhandled: unknown[] = [];
        const onUnhandled = (err: unknown) => unhandled.push(err);
        process.on("unhandledRejection", onUnhandled);
        try {
          // The table is known after the first request, as on a running server.
          const warm = await getShape(electric, { table, offset: "-1" });
          assert.equal(warm.status, 200, warm.body);

          const res = await getShape(electric, { table, offset: "-1", where });
          await new Promise((r) => setTimeout(r, 200));
          assert.equal(res.status, 400, res.body);
          assert.match(res.body, /does not exist/);
          assert.deepEqual(unhandled, []);

          const again = await getShape(electric, { table, offset: "-1", where: "org = 2" });
          assert.equal(again.status, 200, again.body);
        } finally {
          process.off("unhandledRejection", onUnhandled);
        }
      });
    }

    it("answers 400 to a 9 KB postfix cast chain instead of overflowing the stack in the snapshot callback", async () => {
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
  "publication names with uppercase letters and commas (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    const runTag = Date.now().toString(36);
    const table = `inj_pub_items_${runTag}`;
    const slotName = `inj_pubcase_slot_${runTag}`;
    const pubName = `Inj_Mixed,Case_${runTag}`;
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

    it("streams changes when the publication name requires identifier quoting", async () => {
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

describe(
  "standard_conforming_strings = off (live PostgreSQL)",
  { skip: !pgAvailable },
  () => {
    // A role-level setting, so that no other test's session is affected.
    const runTag = Date.now().toString(36);
    const role = `inj_scs_${runTag}`;
    const table = `inj_scs_items_${runTag}`;
    const pwned = `inj_pwned_${runTag}`;
    const slotName = `inj_scs_slot_${runTag}`;
    const pubName = `inj_scs_pub_${runTag}`;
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
      // which goes through the Simple Query protocol.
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
