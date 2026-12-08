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
import { PostgresWireClient } from "../src/pg/wire.ts";
import { SqlSyntaxError } from "../src/where/lexer.ts";
import { parseWhereClause } from "../src/where/parser.ts";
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
  }
);
