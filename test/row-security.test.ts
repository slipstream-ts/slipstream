/**
 * Row-level security on the server's own database role (#114).
 *
 * Postgres applies row-level security to queries and not to logical replication. A role
 * that a policy applies to used to get a filtered first sync and then every later change,
 * hidden rows included. Now the first sync of such a table is refused (snapshots run with
 * `row_security = off`, so Postgres raises instead of filtering), and a table that
 * row-level security starts to apply to after shapes were built on it is noticed by the
 * schema watcher, which drops what was built on it.
 *
 * The black-box version of these checks is test/security/db-roles.security.ts.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import {
  postgresSqlState,
  rowSecurityRefusalMessage,
} from "../src/pg/row-security.ts";
import { catalogQuery, compareWithCatalog, parseCatalogRows } from "../src/pg/schema-watcher.ts";
import { PostgresQueryError, PostgresWireClient } from "../src/pg/wire.ts";
import type { RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const CHECK_MS = 100;

describe("row-level security refusals", () => {
  it("refuses a connection when the single-statement fallback cannot set row_security", async () => {
    const client = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    client.query = async (sql) => {
      if (sql.includes(";")) throw new Error("one statement at a time");
      if (sql === "SET row_security = off") throw new Error("row_security refused");
      return [];
    };
    await assert.rejects(client.applyDisplaySettings(), /row_security refused/);
  });

  it("rewords Postgres's refusal, also after it crossed the snapshot worker as text", () => {
    const pgErr = new PostgresQueryError({
      C: "42501",
      M: 'query would be affected by row-level security policy for table "my ""docs"""',
    });
    assert.equal(postgresSqlState(pgErr), "42501");
    const msg = rowSecurityRefusalMessage(pgErr);
    assert.match(msg ?? "", /^Table "my "docs"" has row-level security that applies to the server's database role/);
    assert.match(msg ?? "", /BYPASSRLS/);

    const crossed = new Error(pgErr.message);
    assert.equal(postgresSqlState(crossed), "42501");
    assert.equal(rowSecurityRefusalMessage(crossed), msg);
  });

  it("leaves other errors alone", () => {
    const denied = new Error("Postgres query error (42501): permission denied for table people");
    assert.equal(postgresSqlState(denied), "42501");
    assert.equal(rowSecurityRefusalMessage(denied), null);
    assert.equal(postgresSqlState(new Error("boom")), undefined);
    assert.equal(rowSecurityRefusalMessage("not an error"), null);
  });
});

describe("row-level security in the schema check", () => {
  const relation: RelationInfo = {
    oid: 4242,
    schema: "s",
    table: "t",
    replicaIdentity: "f",
    columns: [{ name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true }],
  };
  const columns = [{ name: "id", typeOid: 23, typeMod: -1 }];

  it("reports a table that row-level security applies to, and nothing otherwise", () => {
    assert.equal(compareWithCatalog(relation, { oid: 4242, schema: "s", table: "t", columns }), null);
    assert.equal(
      compareWithCatalog(relation, { oid: 4242, schema: "s", table: "t", columns, rowSecurity: false }),
      null
    );
    const stale = compareWithCatalog(relation, { oid: 4242, schema: "s", table: "t", columns, rowSecurity: true });
    assert.equal(stale?.kind, "row-security");
    assert.match(stale?.reason ?? "", /row-level security/);
  });

  it("asks Postgres whether row-level security applies to the role, and parses the answer", () => {
    assert.match(catalogQuery([1]), /row_security_active\(c\.oid\)/);
    const parsed = parseCatalogRows([
      { oid: "16400", schema_name: "s", rel_name: "a", columns: "[]", row_security: "t" },
      { oid: "16401", schema_name: "s", rel_name: "b", columns: "[]", row_security: "f" },
    ]);
    assert.equal(parsed.get(16400)?.rowSecurity, true);
    assert.equal(parsed.get(16401)?.rowSecurity, undefined);
  });
});

interface Follow {
  path: string;
  handle: string;
  offset: string;
}

async function get(
  base: string,
  pathAndQuery: string
): Promise<{ status: number; handle: string; offset: string; text: string; body: unknown }> {
  const res = await fetch(base + pathAndQuery);
  const text = await res.text();
  return {
    status: res.status,
    handle: res.headers.get("electric-handle") ?? "",
    offset: res.headers.get("electric-offset") ?? "",
    text,
    body: text ? JSON.parse(text) : null,
  };
}

/** Reads a definition until it is up to date and returns where the client stands. */
async function follow(base: string, p: string): Promise<Follow & { text: string }> {
  let res = await get(base, `${p}&offset=-1`);
  assert.equal(res.status, 200, `${p}: ${res.text}`);
  let text = res.text;
  let state = { path: p, handle: res.handle, offset: res.offset };
  for (let i = 0; i < 20; i++) {
    res = await get(base, `${p}&handle=${encodeURIComponent(state.handle)}&offset=${state.offset}`);
    assert.equal(res.status, 200, `${p}: ${res.status} ${res.text}`);
    text += res.text;
    state = { ...state, offset: res.offset };
    const messages = res.body as Array<{ headers?: { control?: string } }>;
    if (messages.some((m) => m.headers?.control === "up-to-date")) return { ...state, text };
  }
  throw new Error(`${p} never got up to date`);
}

async function statusOf(base: string, f: Follow): Promise<number> {
  return (await get(base, `${f.path}&handle=${encodeURIComponent(f.handle)}&offset=${f.offset}`)).status;
}

describe("a server whose database role is subject to row-level security (#114)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36) + Math.floor(Math.random() * 1e4).toString(36);
  const schema = `ets_rls_${tag}`;
  const role = `ets_rls_role_${tag}`;
  const password = `pw${tag}`;
  const slotName = `ets_rls_slot_${tag}`;
  const pubName = `ets_rls_pub_${tag}`;
  const dir = mkdtempSync(path.join(tmpdir(), "ets-rls-"));
  let admin: PostgresWireClient;
  let server: RunningElectricServer | undefined;

  const roleUrl = (() => {
    const url = new URL(LIVE_PG_URL);
    url.username = role;
    url.password = password;
    return url.toString();
  })();

  const start = async () => {
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: roleUrl,
      slotName,
      publicationName: pubName,
      sqlitePath: path.join(dir, "shapes.sqlite"),
      ivmSqlitePath: path.join(dir, "ivm.sqlite"),
      livePollTimeoutMs: 300,
      schemaCheckIntervalMs: CHECK_MS,
    });
    return server.url;
  };
  const q = (sql: string) => admin.query(sql);
  const shape = (table: string, extra = "") => `/v1/shape?table=${schema}.${table}${extra}`;
  const live = (table: string) => `/v1/query?sql=${encodeURIComponent(`SELECT id, tenant, body FROM "${schema}".${table}`)}`;

  /** Hidden rows carry this marker, so it in any response is a leak. */
  const HIDDEN = "HIDDENROW";

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await q(`CREATE ROLE ${role} LOGIN REPLICATION PASSWORD '${password}'`);
    await q(`CREATE SCHEMA "${schema}"`);
    await q(`GRANT USAGE ON SCHEMA "${schema}" TO ${role}`);
    await q(`SET search_path TO "${schema}"`);
    const tables = ["open", "policy", "deny", "forced", "owned", "later", "later2"];
    for (const t of tables) {
      await q(`CREATE TABLE ${t} (id int PRIMARY KEY, tenant text, body text)`);
      await q(`INSERT INTO ${t} VALUES (1, 'a', 'a1'), (2, 'b', '${HIDDEN}-b1')`);
      await q(`ALTER TABLE ${t} REPLICA IDENTITY FULL`);
      await q(`GRANT SELECT ON ${t} TO ${role}`);
    }
    // A policy that shows the role one tenant.
    await q(`CREATE POLICY one_tenant ON policy FOR SELECT TO ${role} USING (tenant = 'a')`);
    await q(`ALTER TABLE policy ENABLE ROW LEVEL SECURITY`);
    // Row-level security and no policy for the role: it sees no row (the usual Supabase setup).
    await q(`ALTER TABLE deny ENABLE ROW LEVEL SECURITY`);
    // The role owns the table, which forces row-level security on its owner.
    await q(`ALTER TABLE forced OWNER TO ${role}`);
    await q(`CREATE POLICY one_tenant ON forced FOR SELECT TO ${role} USING (tenant = 'a')`);
    await q(`ALTER TABLE forced ENABLE ROW LEVEL SECURITY, FORCE ROW LEVEL SECURITY`);
    // The role owns the table without FORCE: row-level security does not apply to it.
    await q(`ALTER TABLE owned OWNER TO ${role}`);
    await q(`CREATE POLICY one_tenant ON owned FOR SELECT USING (tenant = 'a')`);
    await q(`ALTER TABLE owned ENABLE ROW LEVEL SECURITY`);
    // Issue 121: a table left out of the operator's publication, and one published
    // without REPLICA IDENTITY FULL. The role can fix neither.
    await q(`CREATE TABLE unpub (id int PRIMARY KEY, tenant text, body text)`);
    await q(`CREATE TABLE noident (id int PRIMARY KEY, tenant text, body text)`);
    await q(`INSERT INTO unpub VALUES (1, 'a', 'a1'); INSERT INTO noident VALUES (1, 'a', 'a1')`);
    await q(`GRANT SELECT ON unpub, noident TO ${role}`);
    await q(`CREATE PUBLICATION "${pubName}" FOR TABLE ${[...tables, "noident"].join(", ")}`);
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await q(
      `SELECT pg_drop_replication_slot('${slotName}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slotName}')`
    ).catch(() => {});
    await q(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await q(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await q(`DROP OWNED BY ${role}`).catch(() => {});
    await q(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
    await admin?.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  it("refuses the first sync of a table that row-level security filters for the role, with a 400 that says why", async () => {
    const base = await start();
    const asks = [
      ...["policy", "deny", "forced"].flatMap((t) => [shape(t), live(t)]),
      // A table read only in a subquery of the where clause.
      shape("open", `&where=${encodeURIComponent(`id IN (SELECT id FROM "${schema}".policy)`)}`),
      // A join on /v1/query.
      `/v1/query?sql=${encodeURIComponent(`SELECT o.id, p.body FROM "${schema}".open o JOIN "${schema}".deny p ON p.id = o.id`)}`,
    ];
    for (const p of asks) {
      const res = await get(base, `${p}&offset=-1`);
      assert.equal(res.status, 400, `${p}: ${res.status} ${res.text}`);
      assert.match(res.text, /row-level security/, p);
      assert.doesNotMatch(res.text, new RegExp(HIDDEN), p);
    }
    // Asked again: still refused, nothing was kept from the first attempt.
    const again = await get(base, `${shape("policy")}&offset=-1`);
    assert.equal(again.status, 400);
  });

  it("refuses with a 400 on both routes a table the operator did not publish, or published without REPLICA IDENTITY FULL (#121)", async () => {
    const base = server!.url;
    const cases: Array<[string, RegExp]> = [
      ["unpub", /Database table "[^"]+"\."unpub" is missing from the publication/],
      ["noident", /Database table "[^"]+"\."noident" does not have its replica identity set to FULL/],
    ];
    for (const [t, message] of cases) {
      for (const p of [shape(t), live(t)]) {
        const res = await get(base, `${p}&offset=-1`);
        assert.equal(res.status, 400, `${p}: ${res.status} ${res.text}`);
        assert.match((res.body as { message?: string }).message ?? "", message, `${p}: ${res.text}`);
      }
    }
  });

  it("serves in full a table the role owns without FORCE, and a table without row-level security", async () => {
    const base = server!.url;
    for (const t of ["owned", "open"]) {
      const s = await follow(base, shape(t));
      assert.match(s.text, new RegExp(`${HIDDEN}-b1`), t);
      const l = await follow(base, live(t));
      assert.match(l.text, new RegExp(`${HIDDEN}-b1`), t);
    }
  });

  it("drops shapes and live queries on a table once row-level security applies to the role, and refuses them afterwards", async () => {
    const base = server!.url;
    const s = await follow(base, shape("later"));
    const l = await follow(base, live("later"));
    const keep = await follow(base, shape("open"));
    await q(`CREATE POLICY one_tenant ON later FOR SELECT TO ${role} USING (tenant = 'a')`);
    await q(`ALTER TABLE later ENABLE ROW LEVEL SECURITY`);
    await sleep(CHECK_MS * 6);
    // Written after row-level security was enabled; must reach no client.
    await q(`INSERT INTO later VALUES (3, 'b', '${HIDDEN}-b3')`);
    await sleep(CHECK_MS * 3);
    assert.equal(await statusOf(base, s), 409);
    assert.ok([400, 409].includes(await statusOf(base, l)));
    for (const p of [shape("later"), live("later")]) {
      const res = await get(base, `${p}&offset=-1`);
      assert.equal(res.status, 400, `${p}: ${res.text}`);
      assert.doesNotMatch(res.text, new RegExp(HIDDEN));
    }
    assert.equal(await statusOf(base, keep), 200, "a shape on another table was dropped");
  });

  it("drops a stored shape at startup when row-level security started to apply while the server was down", async () => {
    let base = server!.url;
    const s = await follow(base, shape("later2"));
    const keep = await follow(base, shape("open"));
    await server!.stop();
    await q(`ALTER TABLE later2 ENABLE ROW LEVEL SECURITY`);
    base = await start();
    assert.equal(await statusOf(base, s), 409);
    assert.equal(await statusOf(base, keep), 200);
    const fresh = await get(base, `${shape("later2")}&offset=-1`);
    assert.equal(fresh.status, 400, fresh.text);
  });
});
