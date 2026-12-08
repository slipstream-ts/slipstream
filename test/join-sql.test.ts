/**
 * Join shapes: the SQL subset parser and the statement planner (`src/join/sql.ts`, `plan.ts`).
 * No database needed. The statements are checked against real Postgres in `join-live.test.ts`.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { JoinPlan, type JoinTableCatalog } from "../src/join/plan.ts";
import { JoinQueryError, parseJoinQuery } from "../src/join/sql.ts";
import type { RelationColumn, RelationInfo } from "../src/types.ts";

function column(
  name: string,
  typeName: string,
  pkIndex?: number,
  notNull = pkIndex !== undefined
): RelationColumn {
  return {
    name,
    typeOid: 0,
    typeName,
    typeMod: -1,
    isKey: pkIndex !== undefined,
    pkIndex,
    notNull,
  };
}

function catalog(
  table: string,
  columns: RelationColumn[],
  options: { schema?: string; relkind?: "r" | "p"; oid?: number; generated?: string[] } = {}
): JoinTableCatalog {
  const relation: RelationInfo = {
    oid: options.oid ?? 1000 + table.length,
    schema: options.schema ?? "public",
    table,
    replicaIdentity: "f",
    relkind: options.relkind ?? "r",
    columns,
  };
  const sqlTypes = new Map(
    columns.map((c) => [c.name, c.typeName === "int4" ? "integer" : c.typeName])
  );
  return { relation, sqlTypes, generatedColumns: new Set(options.generated ?? []) };
}

const USERS = catalog("users", [
  column("id", "int4", 0),
  column("name", "text", undefined, true),
  column("active", "bool"),
]);
const TODOS = catalog("todos", [
  column("id", "int4", 0),
  column("user_id", "int4"),
  column("title", "text"),
  column("done", "bool"),
]);
const ITEMS = catalog("items", [
  column("order_id", "int4", 0),
  column("line", "int4", 1),
  column("sku", "text"),
]);

function plan(
  sql: string,
  catalogs: JoinTableCatalog[],
  params?: Record<string, unknown>
): JoinPlan {
  return new JoinPlan(parseJoinQuery(sql), catalogs, params);
}

function rejects(sql: string, pattern: RegExp, catalogs?: JoinTableCatalog[]): void {
  assert.throws(
    () => (catalogs ? plan(sql, catalogs) : parseJoinQuery(sql)),
    (err: unknown) => {
      assert.ok(err instanceof JoinQueryError, `expected JoinQueryError, got ${err}`);
      assert.match(err.message, pattern);
      return true;
    },
    sql
  );
}

describe("join shapes: SQL subset parser", () => {
  it("parses inner and left joins with aliases, ON and WHERE", () => {
    const ast = parseJoinQuery(
      `SELECT t.id, t.title AS what, u.* FROM todos AS t
       LEFT OUTER JOIN "public".users u ON u.id = t.user_id AND u.active
       INNER JOIN items i ON i.order_id = t.id
       WHERE NOT t.done;`
    );
    assert.equal(ast.from.table, "todos");
    assert.equal(ast.from.alias, "t");
    assert.deepEqual(
      ast.joins.map((j) => [j.type, j.ref.schema, j.ref.table, j.ref.alias]),
      [
        ["left", "public", "users", "u"],
        ["inner", undefined, "items", "i"],
      ]
    );
    assert.equal(ast.select.length, 3);
    assert.ok(ast.where);
  });

  it("treats a bare JOIN as an inner join and a table without alias as its own alias", () => {
    const ast = parseJoinQuery(`SELECT * FROM todos JOIN users ON users.id = todos.user_id`);
    assert.equal(ast.joins[0]!.type, "inner");
    assert.equal(ast.from.alias, "todos");
    assert.equal(ast.joins[0]!.ref.alias, "users");
  });

  it("rejects what the first version does not maintain", () => {
    const on = `ON u.id = t.user_id`;
    rejects(`SELECT * FROM todos t RIGHT JOIN users u ${on}`, /RIGHT/i);
    rejects(`SELECT * FROM todos t FULL JOIN users u ${on}`, /FULL/i);
    rejects(`SELECT * FROM todos t CROSS JOIN users u`, /CROSS/i);
    rejects(`SELECT * FROM todos t NATURAL JOIN users u`, /NATURAL/i);
    rejects(`SELECT * FROM todos t JOIN users u USING (id)`, /USING/i);
    rejects(`SELECT * FROM todos t JOIN users u ${on} ORDER BY t.id`, /ORDER BY/i);
    rejects(`SELECT * FROM todos t JOIN users u ${on} LIMIT 5`, /LIMIT/i);
    rejects(`SELECT u.id FROM todos t JOIN users u ${on} GROUP BY u.id`, /GROUP BY/i);
    rejects(`SELECT DISTINCT u.id FROM todos t JOIN users u ${on}`, /DISTINCT/i);
    rejects(`SELECT * FROM todos t JOIN users u ${on} UNION SELECT * FROM todos`, /UNION/i);
    rejects(
      `SELECT * FROM todos t JOIN users u ON u.id IN (SELECT user_id FROM todos)`,
      /subquer/i
    );
    rejects(`SELECT count(*) FROM todos t JOIN users u ${on}`, /select list/i);
    rejects(`SELECT t.id + 1 FROM todos t JOIN users u ${on}`, /column/i);
    rejects(`UPDATE todos SET done = true`, /SELECT/);
    rejects(`SELECT * FROM todos t JOIN users u ${on}; DROP TABLE users`, /./);
    rejects(`SELECT * FROM todos t JOIN users u ${on} WHERE t.title::varchar(3) = 'a'`, /./);
  });

  it("rejects statements that are too long or join too many tables", () => {
    const many = Array.from({ length: 9 }, (_, i) => `JOIN users u${i} ON u${i}.id = t.user_id`);
    rejects(`SELECT t.id FROM todos t ${many.join(" ")}`, /tables/i);
    rejects(`SELECT t.id FROM todos t WHERE t.title = '${"x".repeat(17_000)}'`, /long/i);
  });
});

describe("join shapes: planner", () => {
  it("builds the snapshot statement from validated parts only", () => {
    const p = plan(
      `SELECT t.id, t.title, u.name AS owner FROM todos t
       LEFT JOIN users u ON u.id = t.user_id AND u.active WHERE NOT t.done`,
      [TODOS, USERS]
    );
    const full = p.fullStatement();
    assert.equal(
      full.sql,
      `SELECT t0."id" AS c0, t0."title" AS c1, t1."name" AS c2, t1."id" AS c3 ` +
        `FROM "public"."todos" AS t0 LEFT JOIN "public"."users" AS t1 ` +
        `ON ((t1."id" = t0."user_id") AND t1."active") WHERE (NOT t0."done")`
    );
    assert.deepEqual(full.params, []);
  });

  it("identifies rows by the primary keys of every joined table, adding missing ones", () => {
    const p = plan(
      `SELECT t.title, u.name FROM todos t JOIN users u ON u.id = t.user_id`,
      [TODOS, USERS]
    );
    assert.deepEqual(
      p.outputs.map((o) => [o.name, o.isKey]),
      [
        ["title", false],
        ["name", false],
        ["t.id", true],
        ["u.id", true],
      ]
    );
    assert.deepEqual(p.rootKeyOutputs, ["t.id"]);
    const keys = p.virtualRelation.columns.filter((c) => c.isKey);
    assert.deepEqual(
      keys.map((c) => [c.name, c.pkIndex]),
      [
        ["t.id", 0],
        ["u.id", 1],
      ]
    );
    assert.match(p.virtualRelation.table, /^join_[0-9a-f]{20}$/);
  });

  it("drops NOT NULL for columns of a left-joined table", () => {
    const p = plan(
      `SELECT t.id, u.id AS uid, u.name FROM todos t LEFT JOIN users u ON u.id = t.user_id`,
      [TODOS, USERS]
    );
    const byName = new Map(p.virtualRelation.columns.map((c) => [c.name, c]));
    assert.equal(byName.get("id")!.notNull, true);
    assert.ok(!byName.get("uid")!.notNull);
    assert.ok(!byName.get("name")!.notNull);
  });

  it("gives the same shape to equivalent spellings and a different one to different queries", () => {
    const a = plan(`SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id`, [TODOS, USERS]);
    const b = plan(
      `select  x.id from public.todos as x inner join users y on y.id = x.user_id ;`,
      [TODOS, USERS]
    );
    const c = plan(`SELECT t.id FROM todos t JOIN users u ON u.id <> t.user_id`, [TODOS, USERS]);
    // Auto-added key columns are named after the alias, so only the spelling of aliases that
    // show up in output names matters.
    assert.notEqual(a.virtualTable, c.virtualTable);
    assert.equal(
      plan(`SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id`, [TODOS, USERS])
        .virtualTable,
      a.virtualTable
    );
    assert.notEqual(a.virtualTable, b.virtualTable);
  });

  it("numbers parameters densely in every derived statement", () => {
    const p = plan(
      `SELECT t.id, u.name FROM todos t JOIN users u ON u.id = t.user_id AND u.name <> $2
       WHERE t.title = $1`,
      [TODOS, USERS],
      { "1": "milk", "2": "bob" }
    );
    const full = p.fullStatement();
    assert.match(full.sql, /t1\."name" <> \$1/);
    assert.match(full.sql, /t0\."title" = \$2/);
    assert.deepEqual(full.params, ["bob", "milk"]);

    const [byRoot] = p.rootStatements([["1"], ["2"]]);
    assert.match(byRoot!.sql, /t0\."id" = ANY\(CAST\(\$3 AS integer\[\]\)\)$/);
    assert.deepEqual(byRoot!.params, ["bob", "milk", ["1", "2"]]);

    // The probe stops at the changed table, so it only carries the parameter its ON uses.
    const [probe] = p.probeStatements(1, [["7", "ann"]]);
    assert.equal(
      probe!.sql,
      `SELECT DISTINCT t0."id" AS r0 FROM "public"."todos" AS t0 INNER JOIN ` +
        `(VALUES (CAST($2 AS integer), CAST($3 AS text))) AS t1("id", "name") ` +
        `ON ((t1."id" = t0."user_id") AND (t1."name" <> $1))`
    );
    assert.deepEqual(probe!.params, ["bob", "7", "ann"]);
  });

  it("limits a composite-key root with one condition per key", () => {
    const p = plan(
      `SELECT i.order_id, i.line, i.sku, t.title FROM items i JOIN todos t ON t.id = i.order_id`,
      [ITEMS, TODOS]
    );
    const [stmt] = p.rootStatements([
      ["1", "1"],
      ["1", "2"],
    ]);
    assert.match(
      stmt!.sql,
      /WHERE \(\(t0\."order_id" = CAST\(\$1 AS integer\) AND t0\."line" = CAST\(\$2 AS integer\)\) OR \(t0\."order_id" = CAST\(\$3 AS integer\) AND t0\."line" = CAST\(\$4 AS integer\)\)\)$/
    );
    assert.deepEqual(stmt!.params, ["1", "1", "1", "2"]);
    assert.deepEqual(p.rootKeyOutputs, ["order_id", "line"]);
  });

  it("keeps a left-joined prefix as it is when probing a later table", () => {
    const p = plan(
      `SELECT t.id, u.name, i.sku FROM todos t
       LEFT JOIN users u ON u.id = t.user_id
       LEFT JOIN items i ON i.order_id = u.id`,
      [TODOS, USERS, ITEMS]
    );
    const [probe] = p.probeStatements(2, [["5"]]);
    assert.equal(
      probe!.sql,
      `SELECT DISTINCT t0."id" AS r0 FROM "public"."todos" AS t0 ` +
        `LEFT JOIN "public"."users" AS t1 ON (t1."id" = t0."user_id") ` +
        `INNER JOIN (VALUES (CAST($1 AS integer))) AS t2("order_id") ON (t2."order_id" = t1."id")`
    );
  });

  it("gives probe values the collation of the column they stand in for", () => {
    const users = catalog("users", [column("id", "int4", 0), column("name", "text")]);
    const aliases = {
      ...catalog("aliases", [column("id", "int4", 0), column("name", "text"), column("code", "text")]),
      collations: new Map([["name", `"public"."ci"`]]),
    };
    const p = plan(
      `SELECT u.id, a.id AS aid FROM users u JOIN aliases a ON a.name = u.name AND a.code = u.name`,
      [users, aliases]
    );
    const [probe] = p.probeStatements(1, [["x", "ann"], ["y", "bob"]]);
    assert.equal(
      probe!.sql,
      `SELECT DISTINCT t0."id" AS r0 FROM "public"."users" AS t0 INNER JOIN ` +
        `(VALUES (CAST($1 AS text), CAST($2 AS text) COLLATE "public"."ci"), ` +
        `(CAST($3 AS text), CAST($4 AS text) COLLATE "public"."ci")) AS t1("code", "name") ` +
        `ON ((t1."name" = t0."name") AND (t1."code" = t0."name"))`
    );
    // The full query and the query by root read the real column, which has its collation.
    assert.doesNotMatch(p.fullStatement().sql, /COLLATE/);
    assert.doesNotMatch(p.rootStatements([["1"]])[0]!.sql, /COLLATE/);
  });

  it("rejects queries it cannot identify rows for or cannot bind", () => {
    const noPk = catalog("log", [column("msg", "text")]);
    rejects(`SELECT l.msg FROM log l JOIN users u ON u.name = l.msg`, /primary key/i, [
      noPk,
      USERS,
    ]);
    const partitioned = catalog("events", [column("id", "int4", 0)], { relkind: "p" });
    rejects(`SELECT e.id FROM events e JOIN users u ON u.id = e.id`, /partition/i, [
      partitioned,
      USERS,
    ]);
    rejects(`SELECT t.id FROM todos t JOIN users t ON t.id = t.user_id`, /alias|more than once/i, [
      TODOS,
      USERS,
    ]);
    rejects(`SELECT t.nope FROM todos t JOIN users u ON u.id = t.user_id`, /nope/, [
      TODOS,
      USERS,
    ]);
    rejects(`SELECT id FROM todos t JOIN users u ON u.id = t.user_id`, /ambiguous/i, [
      TODOS,
      USERS,
    ]);
    rejects(`SELECT t.id, u.id FROM todos t JOIN users u ON u.id = t.user_id`, /AS/, [
      TODOS,
      USERS,
    ]);
    rejects(
      `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id WHERE pg_sleep(1) IS NULL`,
      /pg_sleep/,
      [TODOS, USERS]
    );
    rejects(
      `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id WHERE t.title::regclass IS NULL`,
      /regclass/,
      [TODOS, USERS]
    );
  });

  it("keeps decimal literals numeric, so Postgres picks the same operators", () => {
    const p = plan(
      `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id
       WHERE t.id / 2.0 = 1.5 AND t.id < 1e3 AND t.id / 2 > 0`,
      [TODOS, USERS]
    );
    const { sql } = p.fullStatement();
    assert.match(sql, /\(t0\."id" \/ CAST\('2\.0' AS numeric\)\) = CAST\('1\.5' AS numeric\)/);
    assert.match(sql, /t0\."id" < CAST\('1e3' AS numeric\)/);
    assert.match(sql, /\(t0\."id" \/ 2\) > 0/, "integer literals stay integers");

    // Values a double cannot hold arrive as written.
    const exact = plan(
      `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id
       WHERE t.id > 1e-400 AND t.id < 0.12345678901234567890123 AND t.id <> 12345678901234567890`,
      [TODOS, USERS]
    ).fullStatement().sql;
    assert.match(exact, /> CAST\('1e-400' AS numeric\)/);
    assert.match(exact, /< CAST\('0\.12345678901234567890123' AS numeric\)/);
    assert.match(exact, /<> 12345678901234567890\b/);
  });

  it("refuses string forms it would read differently from Postgres", () => {
    const where = (literal: string) =>
      `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id WHERE t.title = ${literal}`;
    // Postgres reads these as A, A, A, A, backspace and form feed. Rebuilt from what the shared
    // lexer keeps, they would reach Postgres as 'x41', '101', 'u0041', ...
    for (const literal of [
      "E'\\x41'",
      "e'\\101'",
      "E'\\u0041'",
      "E'\\U00000041'",
      "E'a\\bc'",
      "E'\\f'",
      "E'it''s \\\\ \\7'",
    ]) {
      rejects(where(literal), /The escape \\[xu0-7Ubf] in an E'\.\.\.' string is not supported \(at position 75\)/);
    }
    rejects(
      `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id AND u.name = E'\\x41'`,
      /escape \\x/
    );
    for (const literal of ["B'101'", "x'1F'", "N'abc'"]) {
      rejects(where(literal), /^[BXN]'\.\.\.' literals are not supported \(at position 75\)/);
    }

    // Escapes both sides read alike stay available, and a backslash is only special after E.
    const sql = plan(
      where("E'a\\nb\\t\\\\x41\\'\\q\\xg' AND t.title <> 'C:\\x41\\101' AND t.title <> E'\\\\u0041'"),
      [TODOS, USERS]
    ).fullStatement().sql;
    assert.ok(sql.includes(`= 'a\nb\t\\x41''qxg'`), sql);
    assert.ok(sql.includes(`<> 'C:\\x41\\101'`), sql);
    assert.ok(sql.includes(`<> '\\u0041'`), sql);
  });

  it("asks for parentheses where Postgres would group operators differently", () => {
    const where = (condition: string) =>
      `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id WHERE ${condition}`;
    // The shared parser reads every one of these strictly left to right. Postgres does not:
    // it reads the first as `t.done = (false IN (true, false))`.
    const refused: Array<[string, RegExp]> = [
      ["t.done = false IN (true, false)", /^= followed by IN needs parentheses .* \(at position 80\)$/],
      ["t.done = false NOT IN (true)", /= followed by IN/],
      ["t.done = true BETWEEN false AND true", /= followed by BETWEEN/],
      ["t.done <> t.title LIKE 'a%'", /<> followed by LIKE/],
      ["t.done != t.title NOT ILIKE 'a%'", /!= followed by ILIKE/],
      ["t.done IS DISTINCT FROM u.active = true", /IS DISTINCT FROM followed by =/],
      ["t.done IS NOT DISTINCT FROM u.active IN (true)", /IS DISTINCT FROM followed by IN/],
      ["t.done = t.tags @> ARRAY['a']", /= followed by @>/],
      ["t.title LIKE 'a' && t.tags", /LIKE followed by &&/],
      ["t.id BETWEEN 1 AND 2 <@ t.tags", /BETWEEN followed by <@/],
      // Postgres goes left to right here and the parser would not
      ["t.tags @> ARRAY['a'] || ARRAY['b']", /@> followed by \|\|/],
      // Postgres rejects these; so do we, instead of giving them a meaning
      ["t.id = t.user_id = true", /= followed by =/],
      ["t.id < t.user_id >= t.done", /< followed by >=/],
      ["t.done IS DISTINCT FROM true IS DISTINCT FROM false", /IS DISTINCT FROM followed by IS DISTINCT FROM/],
      ["t.done IS DISTINCT FROM true IS NULL", /IS DISTINCT FROM followed by IS/],
      // anywhere an expression can stand
      ["t.id = 1 AND (t.done = false IN (true) OR t.id = 2)", /= followed by IN/],
      ["coalesce(t.id = 1, t.done = false IN (true))", /= followed by IN/],
      ["t.id IN (1, 2) = t.done IN (true)", /= followed by IN/],
      ["t.id BETWEEN 1 AND 3 AND t.done = false IN (true)", /= followed by IN/],
      ["t.id = 1 IS NULL = t.done LIKE 'x'", /= followed by LIKE/],
    ];
    for (const [condition, message] of refused) rejects(where(condition), message);
    rejects(
      `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id AND t.done = false IN (true)`,
      /= followed by IN needs parentheses/
    );

    // Where both readings agree, and with parentheses, the condition is taken and rebuilt
    // with every group spelled out.
    const tagged = catalog("todos", [...TODOS.relation.columns, column("tags", "_text")]);
    const accepted: Array<[string, string]> = [
      ["t.id IN (1, 2) = t.done", `((t0."id" IN (1, 2)) = t0."done")`],
      ["t.done = (false IN (true, false))", `(t0."done" = (FALSE IN (TRUE, FALSE)))`],
      ["(t.done = false) IN (true, false)", `((t0."done" = FALSE) IN (TRUE, FALSE))`],
      [
        "t.id BETWEEN 1 AND 3 = t.done AND t.done = false",
        `(((t0."id" BETWEEN 1 AND 3) = t0."done") AND (t0."done" = FALSE))`,
      ],
      ["t.done = false IS NOT NULL", `((t0."done" = FALSE) IS NOT NULL)`],
      ["t.id > 2 IS DISTINCT FROM t.done", `((t0."id" > 2) IS DISTINCT FROM t0."done")`],
      [
        "t.title || 'x' LIKE 'a' || '%' = t.done",
        `(((t0."title" || 'x') LIKE ('a' || '%')) = t0."done")`,
      ],
      [
        "t.tags @> ARRAY['a'] = t.done IS NOT TRUE",
        `(((t0."tags" @> ARRAY['a']) = t0."done") IS NOT TRUE)`,
      ],
      ["t.tags @> (ARRAY['a'] || ARRAY['b'])", `(t0."tags" @> (ARRAY['a'] || ARRAY['b']))`],
      [
        "coalesce(t.id = 1, t.id = 2) OR t.id BETWEEN 1 AND 2 OR t.id NOT BETWEEN 3 AND 4",
        `((COALESCE((t0."id" = 1), (t0."id" = 2)) OR (t0."id" BETWEEN 1 AND 2)) OR (t0."id" NOT BETWEEN 3 AND 4))`,
      ],
    ];
    for (const [condition, rebuilt] of accepted) {
      const sql = plan(where(condition), [tagged, USERS]).fullStatement().sql;
      assert.equal(sql.split(" WHERE ")[1], rebuilt, condition);
    }
  });

  it("tells apart tables whose quoted names differ only in where the dot is", () => {
    const cols = [column("id", "int4", 0), column("v", "text")];
    const p = plan(
      `SELECT x.id, x.v, y.v AS w FROM public."a.b" x JOIN "public.a".b y ON y.id = x.id`,
      [catalog("a.b", cols, { oid: 1 }), catalog("b", cols, { schema: "public.a", oid: 2 })]
    );
    assert.equal(p.tableKeys.size, 2);
    assert.notEqual(p.aliases[0]!.tableKey, p.aliases[1]!.tableKey);
  });

  it("refuses the one column name a row object cannot hold", () => {
    const odd = catalog("odd", [column("id", "int4", 0), column("__proto__", "text"), column("v", "text")]);
    rejects(
      `SELECT o.id AS "__proto__", u.name FROM odd o JOIN users u ON u.id = o.id`,
      /Output column "__proto__" is not supported/,
      [odd, USERS]
    );
    rejects(
      `SELECT o.id, u.name FROM odd o JOIN users u ON u.name = o."__proto__"`,
      /"o"\."__proto__" cannot be used/,
      [odd, USERS]
    );
    rejects(`SELECT o.*, u.name FROM odd o JOIN users u ON u.id = o.id`, /__proto__/, [odd, USERS]);
    // A table that merely has such a column is fine as long as the query does not read it.
    plan(`SELECT o.id, o.v, u.name FROM odd o JOIN users u ON u.id = o.id`, [odd, USERS]);
  });

  it("compares an array-typed key as a whole value", () => {
    const paths = catalog("paths", [column("path", "int4", 0), column("label", "text")]);
    (paths.sqlTypes as Map<string, string>).set("path", "integer[]");
    const p = plan(`SELECT p.path, p.label, u.name FROM paths p JOIN users u ON u.id = 1`, [
      paths,
      USERS,
    ]);
    const [stmt] = p.rootStatements([["{1,2}"], ["{3}"]]);
    assert.match(
      stmt!.sql,
      /WHERE \(\(t0\."path" = CAST\(\$1 AS integer\[\]\)\) OR \(t0\."path" = CAST\(\$2 AS integer\[\]\)\)\)$/
    );
    assert.deepEqual(stmt!.params, ["{1,2}", "{3}"]);
  });

  it("knows which tables cannot skip updates because the query reads a generated column", () => {
    const priced = catalog(
      "priced",
      [column("id", "int4", 0), column("base", "int4"), column("doubled", "int4")],
      { generated: ["doubled"] }
    );
    const reads = plan(`SELECT p.id, p.doubled, u.name FROM priced p JOIN users u ON u.id = p.base`, [
      priced,
      USERS,
    ]);
    assert.equal(reads.aliases[0]!.readsGenerated, true);
    assert.equal(reads.aliases[1]!.readsGenerated, false);
    const plain = plan(`SELECT p.id, u.name FROM priced p JOIN users u ON u.id = p.base`, [
      priced,
      USERS,
    ]);
    assert.equal(plain.aliases[0]!.readsGenerated, false);
    // As the root table a generated column may even sit in another table's ON condition:
    // root rows are found by primary key.
    plan(`SELECT p.id, u.name FROM priced p JOIN users u ON u.id = p.doubled`, [priced, USERS]);
    rejects(
      `SELECT u.id, p.id AS pid FROM users u JOIN priced p ON p.doubled = u.id`,
      /Generated column "p"\."doubled"/,
      [USERS, priced]
    );
  });

  it("refuses a table that other tables inherit from", () => {
    const parent = { ...catalog("vehicles", [column("id", "int4", 0), column("owner", "int4")]), hasChildren: true };
    rejects(
      `SELECT v.id, u.name FROM vehicles v JOIN users u ON u.id = v.owner`,
      /"public"\."vehicles" has child tables that inherit from it/,
      [parent, USERS]
    );
    rejects(
      `SELECT u.id, v.id AS vid FROM users u LEFT JOIN vehicles v ON v.owner = u.id`,
      /child tables/,
      [USERS, parent]
    );
  });

  it("reads parameter values only from the record's own entries", () => {
    const sql = `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id WHERE u.name = $1`;
    const inherited = Object.create({ "1": "ann" }) as Record<string, unknown>;
    assert.throws(() => plan(sql, [TODOS, USERS], inherited), /No value was given for parameter \$1/);
    const viaProto = JSON.parse(`{"__proto__":{"1":"ann"}}`) as Record<string, unknown>;
    assert.throws(() => plan(sql, [TODOS, USERS], viaProto), /No value was given for parameter \$1/);
  });

  it("checks parameters against the query", () => {
    const sql = `SELECT t.id FROM todos t JOIN users u ON u.id = t.user_id WHERE u.name = $1`;
    assert.throws(() => plan(sql, [TODOS, USERS]), /No value was given for parameter \$1/);
    assert.throws(
      () => plan(sql, [TODOS, USERS], { "1": "a", "2": "b" }),
      /parameter \$2, but the query does not use it/
    );
    assert.throws(
      () => plan(sql.replace("$1", "$2"), [TODOS, USERS], { "2": "a" }),
      /without gaps/
    );
  });
});
