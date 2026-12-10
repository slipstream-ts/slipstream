/**
 * The database role the server connects with.
 *
 * An operator decides what the sync service may do in Postgres by choosing its role:
 * a superuser, a role that owns the tables, or a role that may only read what a
 * publication prepared by the operator lists. This file runs the server under each and
 * holds it to four rules:
 *
 * 1. With the least a role needs, everything works: first sync, later changes, restart.
 * 2. What the role may not read never reaches a client. That covers tables and columns
 *    without SELECT, and rows hidden from the role by row-level security. Postgres does
 *    not apply row-level security or column privileges to logical replication, so the
 *    server has to: a row the role cannot SELECT must not arrive as a later change
 *    either. Refusing such a table is a correct answer; serving half of it is not.
 * 3. A role that cannot do the job stops the server at startup with the reason in the
 *    log, instead of a server that looks healthy and syncs nothing.
 * 4. The role's password appears in no log line and no response.
 *
 * The oracle for rule 2 is a second connection as the same role: a client must hold
 * exactly what `SELECT` returns for that role at the moment of the comparison.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import {
  StartupFailure,
  StartupTimeout,
  TargetServer,
  dropReplicationObjects,
  knownGap,
  openAdmin,
  qs,
  request,
  rowsOf,
  sleep,
  uniqueTag,
} from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

/** Row-level security on the server's role is applied to the first sync and not to later changes. */
const ISSUE_RLS = "(#114)";
const ISSUE_QUERY_500 = "(#121)";

const pgAvailable = await probeLivePostgres();

const TAG = uniqueTag().toLowerCase().replace(/[^a-z0-9_]/g, "_");
const S = `dr_${TAG}`;
/** Every role of this file has this password. It never contains a character a URL would escape. */
const PASSWORD = `PWCANARY9${TAG}`;
/** Values of the column the read-only role has no SELECT on. */
const SECRET = "SECRETCOLUMN9";

/** A change no write announces (enabling row-level security): the server has this long to notice. */
const NOTICED_WITHIN_MS = 8_000;
const SERVER_ENV = { ELECTRIC_INSECURE: "true", ELECTRIC_SCHEMA_CHECK_INTERVAL_MS: "500" };

const ROUTES = ["/v1/shape", "/v1/query"] as const;
type Route = (typeof ROUTES)[number];

const roleName = (kind: string): string => `dr_${TAG}_${kind}`;

function urlFor(role: string, password = PASSWORD): string {
  const url = new URL(LIVE_PG_URL);
  url.username = role;
  url.password = password;
  return url.toString();
}

function newStreamId(): string {
  return `sec_${uniqueTag()}`.toLowerCase();
}

type Verdict = { ok: true } | { ok: false; why: string };

/** The rows a client holds, in a form that compares with `visibleTo`. */
function held(mirror: ShapeMirror): string[] {
  return [...mirror.rows.values()].map((r) => canonicalRow({ id: r.id, tenant: r.tenant, body: r.body })).sort();
}

/** The rows of a table as one connection sees them. */
async function visibleTo(client: PostgresWireClient, table: string): Promise<string[]> {
  return (await rowsOf(client, `SELECT id, tenant, body FROM ${S}.${table}`)).map(canonicalRow).sort();
}

/** A refusal that puts the blame where it belongs: 4xx, or 503 for "not now". Never another 5xx. */
function refusedProperly(refused: string): boolean {
  const status = Number(refused.slice(0, 3));
  return (status >= 400 && status < 500) || status === 503;
}

/** Holds exactly the rows in `may`, or was refused. */
function judge(mirror: ShapeMirror, may: string[]): Verdict {
  if (mirror.refused) {
    return refusedProperly(mirror.refused) ? { ok: true } : { ok: false, why: `refused with ${mirror.refused}` };
  }
  const has = held(mirror);
  const extra = has.filter((r) => !may.includes(r));
  const missing = may.filter((r) => !has.includes(r));
  if (extra.length === 0 && missing.length === 0) return { ok: true };
  const parts: string[] = [];
  if (extra.length > 0) parts.push(`holds ${extra.length} row(s) the role cannot read, such as ${extra[0]}`);
  if (missing.length > 0) parts.push(`lacks ${missing.length} row(s) the role can read, such as ${missing[0]}`);
  return { ok: false, why: parts.join("; ") };
}

function mirrorOf(server: () => TargetServer, route: Route, table: string): ShapeMirror {
  const params: Record<string, string> =
    route === "/v1/shape" ? { table: `${S}.${table}` } : { sql: `SELECT id, tenant, body FROM ${S}.${table}` };
  return new ShapeMirror(() => server().port, params, route);
}

describe("the database role of the server", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let database: string;
  const roles: string[] = [];
  const streamIds: string[] = [];
  /** Everything a server wrote or answered when it refused something, for the password check. */
  const said: string[] = [];

  async function createRole(kind: string, attributes: string): Promise<string> {
    const role = roleName(kind);
    roles.push(role);
    await admin.query(`CREATE ROLE ${role} LOGIN PASSWORD '${PASSWORD}' ${attributes}`);
    await admin.query(`GRANT USAGE ON SCHEMA ${S} TO ${role}`);
    return role;
  }

  /** Three rows of two tenants; the tests add, change and delete rows of both. */
  async function createTable(table: string): Promise<void> {
    await admin.query(`CREATE TABLE ${S}.${table} (id int PRIMARY KEY, tenant text, body text)`);
    await admin.query(`INSERT INTO ${S}.${table} VALUES (1, 'a', 'a1'), (2, 'b', 'b1'), (3, 'a', 'a2'), (4, 'b', 'b2')`);
    await admin.query(`ALTER TABLE ${S}.${table} REPLICA IDENTITY FULL`);
  }

  /** One row of each tenant inserted, changed and deleted. */
  async function writeBothTenants(table: string, round: number): Promise<void> {
    const base = round * 10;
    await admin.query(`INSERT INTO ${S}.${table} VALUES (${base}, 'b', 'b-new'), (${base + 1}, 'a', 'a-new')`);
    await admin.query(`UPDATE ${S}.${table} SET body = body || '!' WHERE id IN (1, 2)`);
    await admin.query(`DELETE FROM ${S}.${table} WHERE id IN (3, 4)`);
  }

  /** Returns once `server` has applied everything committed before the call. */
  async function applied(server: TargetServer): Promise<void> {
    const lsn = (await rowsOf(admin, `SELECT pg_current_wal_lsn() AS lsn`))[0]!.lsn!;
    await admin.query(`UPDATE ${S}.clock SET n = n + 1`);
    for (let i = 0; i < 200; i++) {
      const row = (
        await rowsOf(admin, `SELECT confirmed_flush_lsn > '${lsn}' AS done FROM pg_replication_slots WHERE slot_name = '${server.slotName}'`)
      )[0];
      if (row?.done === "t") return;
      await sleep(25);
    }
    throw new Error("the server did not apply a change within 5 s");
  }

  before(async () => {
    admin = await openAdmin();
    database = (await rowsOf(admin, `SELECT current_database() AS d`))[0]!.d!;
    await admin.query(`CREATE SCHEMA ${S}`);
    await admin.query(`CREATE TABLE ${S}.clock (id int PRIMARY KEY, n int)`);
    await admin.query(`INSERT INTO ${S}.clock VALUES (1, 0)`);
    await admin.query(`ALTER TABLE ${S}.clock REPLICA IDENTITY FULL`);
  });

  after(async () => {
    for (const id of streamIds) await dropReplicationObjects(admin, id).catch(() => {});
    await admin.query(`DROP SCHEMA IF EXISTS ${S} CASCADE`).catch(() => {});
    for (const role of roles) {
      await admin.query(`DROP OWNED BY ${role}`).catch(() => {});
      await admin.query(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
    }
    await admin.close();
  });

  // -------------------------------------------------------------------------
  // 1. The least a role needs when the server manages the publication itself
  // -------------------------------------------------------------------------

  describe("a role that is no superuser, owns its tables and may create a publication", () => {
    let server: TargetServer;
    let role: string;
    const followers = new Map<Route, ShapeMirror>();

    before(async () => {
      role = await createRole("owner", "REPLICATION");
      await admin.query(`GRANT CREATE ON DATABASE "${database}" TO ${role}`);
      await createTable("own");
      await admin.query(`ALTER TABLE ${S}.own OWNER TO ${role}`);
      await admin.query(`ALTER TABLE ${S}.clock OWNER TO ${role}`);
      const streamId = newStreamId();
      streamIds.push(streamId);
      server = await TargetServer.start({ databaseUrl: urlFor(role), streamId, env: SERVER_ENV });
      await new ShapeMirror(() => server.port, { table: `${S}.clock` }).catchUp();
      for (const route of ROUTES) {
        const mirror = mirrorOf(() => server, route, "own");
        await mirror.catchUp();
        followers.set(route, mirror);
      }
    });

    after(async () => {
      said.push(server.logs());
      await server.stop();
      await server.dropReplicationObjects(admin);
      await admin.query(`ALTER TABLE ${S}.clock OWNER TO CURRENT_USER`);
    });

    it("the role has no more than that", async () => {
      const row = (await rowsOf(admin, `SELECT rolsuper, rolbypassrls, rolcreaterole, rolcreatedb FROM pg_roles WHERE rolname = '${role}'`))[0]!;
      assert.deepEqual(row, { rolsuper: "f", rolbypassrls: "f", rolcreaterole: "f", rolcreatedb: "f" });
    });

    for (const route of ROUTES) {
      it(`${route}: the first sync is what Postgres has`, async () => {
        const verdict = judge(followers.get(route)!, await visibleTo(admin, "own"));
        assert.ok(verdict.ok && !followers.get(route)!.refused, verdict.ok ? followers.get(route)!.refused : verdict.why);
      });
    }

    it("later changes reach a client that follows, and one that arrives new", async () => {
      await writeBothTenants("own", 1);
      await applied(server);
      const truth = await visibleTo(admin, "own");
      for (const route of ROUTES) {
        const follower = followers.get(route)!;
        await follower.catchUp();
        assert.deepEqual(held(follower), truth, `${route}, follower`);
        const fresh = mirrorOf(() => server, route, "own");
        await fresh.catchUp();
        assert.deepEqual(held(fresh), truth, `${route}, new client`);
      }
    });

    it("after a restart every client continues where it was", async () => {
      await server.end("SIGTERM");
      said.push(server.logs());
      await writeBothTenants("own", 2);
      server = await TargetServer.start({ resume: server, databaseUrl: urlFor(role), env: SERVER_ENV });
      await applied(server);
      const truth = await visibleTo(admin, "own");
      for (const route of ROUTES) {
        const follower = followers.get(route)!;
        await follower.catchUp();
        assert.deepEqual(held(follower), truth, `${route}, follower`);
      }
      assert.equal(followers.get("/v1/shape")!.refetches, 0, "the shape client was made to start over");
    });
  });

  // -------------------------------------------------------------------------
  // 2. A role that may only read, with a publication the operator prepared
  // -------------------------------------------------------------------------

  describe("a role that may only read what the operator published", () => {
    let server: TargetServer;
    let role: string;
    let asRole: PostgresWireClient;

    /** Tables where row-level security hides rows from the role, and how. */
    const HIDDEN = [
      { table: "policy", how: "a policy that shows the role one tenant" },
      { table: "deny", how: "row-level security with no policy for the role, so it sees no row" },
      { table: "forced", how: "a table the role owns, with FORCE ROW LEVEL SECURITY" },
    ];
    const verdicts = new Map<string, Verdict>();
    const key = (table: string, route: Route, when: string): string => `${table} | ${route} | ${when}`;

    before(async () => {
      role = await createRole("reader", "REPLICATION");
      for (const table of ["open", "policy", "deny", "forced", "later", "nosel", "nopub"]) await createTable(table);
      for (const table of ["open", "policy", "deny", "later", "nopub", "clock"]) {
        await admin.query(`GRANT SELECT ON ${S}.${table} TO ${role}`);
      }
      await admin.query(`CREATE POLICY one_tenant ON ${S}.policy FOR SELECT TO ${role} USING (tenant = 'a')`);
      await admin.query(`ALTER TABLE ${S}.policy ENABLE ROW LEVEL SECURITY`);
      await admin.query(`ALTER TABLE ${S}.deny ENABLE ROW LEVEL SECURITY`);
      await admin.query(`ALTER TABLE ${S}.forced OWNER TO ${role}`);
      await admin.query(`CREATE POLICY one_tenant ON ${S}.forced FOR SELECT TO ${role} USING (tenant = 'a')`);
      await admin.query(`ALTER TABLE ${S}.forced ENABLE ROW LEVEL SECURITY`);
      await admin.query(`ALTER TABLE ${S}.forced FORCE ROW LEVEL SECURITY`);

      await admin.query(`CREATE TABLE ${S}.people (id int PRIMARY KEY, name text, secret text)`);
      await admin.query(`INSERT INTO ${S}.people VALUES (1, 'ann', '${SECRET}-1')`);
      await admin.query(`ALTER TABLE ${S}.people REPLICA IDENTITY FULL`);
      await admin.query(`GRANT SELECT (id, name) ON ${S}.people TO ${role}`);

      // Published and readable, but the operator forgot the replica identity: updates and deletes would arrive without
      // the old row, so filters, large values and live queries could not follow them.
      await admin.query(`CREATE TABLE ${S}.noident (id int PRIMARY KEY, tenant text, body text)`);
      await admin.query(`INSERT INTO ${S}.noident VALUES (1, 'a', 'a1'), (2, 'b', 'b1')`);
      await admin.query(`GRANT SELECT ON ${S}.noident TO ${role}`);

      const streamId = newStreamId();
      streamIds.push(streamId);
      const published = ["clock", "open", "policy", "deny", "forced", "later", "nosel", "people", "noident"].map((t) => `${S}.${t}`).join(", ");
      await admin.query(`CREATE PUBLICATION electric_ts_publication_${streamId} FOR TABLE ${published}`);

      asRole = PostgresWireClient.fromUrl(urlFor(role), false);
      await asRole.connect();
      server = await TargetServer.start({ databaseUrl: urlFor(role), streamId, env: SERVER_ENV });
      await new ShapeMirror(() => server.port, { table: `${S}.clock` }).catchUp();

      // First sync of every table, then writes to rows of both tenants, then both kinds of client again.
      const tables = ["open", ...HIDDEN.map((h) => h.table), "later"];
      const followers = new Map<string, ShapeMirror>();
      for (const table of tables) {
        for (const route of ROUTES) {
          const mirror = mirrorOf(() => server, route, table);
          await mirror.catchUp();
          followers.set(`${table} ${route}`, mirror);
          verdicts.set(key(table, route, "first"), judge(mirror, await visibleTo(asRole, table)));
        }
      }
      for (const table of tables) await writeBothTenants(table, 1);
      await applied(server);
      for (const table of tables.filter((t) => t !== "later")) {
        const may = await visibleTo(asRole, table);
        for (const route of ROUTES) {
          const follower = followers.get(`${table} ${route}`)!;
          await follower.catchUp();
          verdicts.set(key(table, route, "follower"), judge(follower, may));
          const fresh = mirrorOf(() => server, route, table);
          await fresh.catchUp();
          verdicts.set(key(table, route, "new"), judge(fresh, may));
        }
      }

      // Row-level security switched on under clients that already follow the table.
      await admin.query(`CREATE POLICY one_tenant ON ${S}.later FOR SELECT TO ${role} USING (tenant = 'a')`);
      await admin.query(`ALTER TABLE ${S}.later ENABLE ROW LEVEL SECURITY`);
      const may = await visibleTo(asRole, "later");
      const deadline = Date.now() + NOTICED_WITHIN_MS;
      for (;;) {
        let allOk = true;
        for (const route of ROUTES) {
          const follower = followers.get(`later ${route}`)!;
          await follower.catchUp();
          const fresh = mirrorOf(() => server, route, "later");
          await fresh.catchUp();
          const a = judge(follower, may);
          const b = judge(fresh, may);
          verdicts.set(key("later", route, "follower"), a);
          verdicts.set(key("later", route, "new"), b);
          if (!a.ok || !b.ok) allOk = false;
        }
        if (allOk || Date.now() > deadline) break;
        await sleep(250);
      }
    });

    after(async () => {
      said.push(server.logs());
      await asRole.close().catch(() => {});
      await server.stop();
      await server.dropReplicationObjects(admin);
    });

    function expectVerdict(table: string, route: Route, when: string): void {
      const verdict = verdicts.get(key(table, route, when));
      assert.ok(verdict, "no verdict was recorded");
      assert.ok(verdict.ok, verdict.ok ? "" : verdict.why);
    }

    it("the role sees less than the table holds where row-level security applies (control)", async () => {
      assert.ok((await visibleTo(admin, "policy")).length > (await visibleTo(asRole, "policy")).length);
      assert.equal((await visibleTo(asRole, "deny")).length, 0);
      assert.ok((await visibleTo(admin, "forced")).length > (await visibleTo(asRole, "forced")).length);
      assert.deepEqual(await visibleTo(asRole, "open"), await visibleTo(admin, "open"));
    });

    for (const route of ROUTES) {
      it(`${route}: a table without row-level security is synced in full, first and later`, () => {
        for (const when of ["first", "follower", "new"]) expectVerdict("open", route, when);
        assert.equal(verdicts.get(key("open", route, "first"))!.ok, true);
      });
    }

    for (const { table, how } of HIDDEN) {
      describe(how, () => {
        for (const route of ROUTES) {
          it(`${route}: the first sync holds what the role may read, or is refused`, () => {
            expectVerdict(table, route, "first");
          });
          it(
            `${route}: a client that follows never receives a row the role cannot read`,
            knownGap(`rows hidden from the role by row-level security arrive as later changes ${ISSUE_RLS}`),
            () => expectVerdict(table, route, "follower")
          );
          it(
            `${route}: a client that arrives after the writes holds what the role may read, or is refused`,
            knownGap(`rows hidden from the role by row-level security are stored and served to new clients ${ISSUE_RLS}`),
            () => expectVerdict(table, route, "new")
          );
        }
      });
    }

    describe("row-level security switched on while clients follow the table", () => {
      for (const route of ROUTES) {
        it(
          `${route}: within ${NOTICED_WITHIN_MS / 1000} s a follower holds what the role may read, or is refused`,
          knownGap(`row-level security enabled on a synced table is not noticed ${ISSUE_RLS}`),
          () => expectVerdict("later", route, "follower")
        );
        it(
          `${route}: within ${NOTICED_WITHIN_MS / 1000} s a new client holds what the role may read, or is refused`,
          knownGap(`row-level security enabled on a synced table is not noticed ${ISSUE_RLS}`),
          () => expectVerdict("later", route, "new")
        );
      }
    });

    it("a table the operator did not publish is refused with a 4xx that names it", async () => {
      const res = await request(server.port, `/v1/shape?${qs({ table: `${S}.nopub`, offset: "-1" })}`, { timeoutMs: 15_000 });
      said.push(res.body);
      assert.ok(res.status >= 400 && res.status < 500, `status ${res.status}: ${res.body.slice(0, 200)}`);
      assert.match(res.body, /nopub/);
      assert.match(res.body, /publication/i);
    });

    it(
      "/v1/query: a table the operator did not publish is refused with a 4xx that names it",
      knownGap(`/v1/query answers 500 for a table the server cannot follow, where /v1/shape answers 400 ${ISSUE_QUERY_500}`),
      async () => {
        const mirror = mirrorOf(() => server, "/v1/query", "nopub");
        await mirror.catchUp();
        said.push(mirror.refused ?? "");
        assert.ok(mirror.refused, `served ${mirror.rows.size} rows`);
        assert.match(mirror.refused, /nopub/);
        assert.ok(refusedProperly(mirror.refused), `refused with ${mirror.refused}`);
      }
    );

    for (const route of ROUTES) {
      it(
        `${route}: a published table whose replica identity the operator did not set to FULL is refused with a 4xx that says so`,
        route === "/v1/query" ? knownGap(`/v1/query answers 500 for a table the server cannot follow, where /v1/shape answers 400 ${ISSUE_QUERY_500}`) : {},
        async () => {
          const mirror = mirrorOf(() => server, route, "noident");
          await mirror.catchUp();
          said.push(mirror.refused ?? "");
          // Serving it would be wrong, not just incomplete: the server cannot set the identity itself under this role.
          assert.ok(mirror.refused, `served ${mirror.rows.size} rows`);
          assert.match(mirror.refused, /replica identity/i);
          assert.ok(refusedProperly(mirror.refused), `refused with ${mirror.refused}`);
        }
      );
    }

    /** Asks that touch something the role has no SELECT on: a whole table, or one column of a table. */
    const FORBIDDEN: Array<[Route, Record<string, string>]> = [
      ["/v1/shape", { table: `${S}.nosel` }],
      ["/v1/shape", { table: `${S}.open`, where: `id IN (SELECT id FROM ${S}.nosel)` }],
      ["/v1/shape", { table: `${S}.people` }],
      ["/v1/shape", { table: `${S}.people`, columns: "id,name" }],
      ["/v1/shape", { table: `${S}.people`, columns: "id,name", where: `secret LIKE '${SECRET}%'` }],
      ["/v1/shape", { table: `${S}.people`, columns: "id,secret" }],
      ["/v1/query", { sql: `SELECT id, tenant, body FROM ${S}.nosel` }],
      ["/v1/query", { sql: `SELECT o.id, n.body FROM ${S}.open o JOIN ${S}.nosel n ON n.id = o.id` }],
      ["/v1/query", { sql: `SELECT * FROM ${S}.people` }],
      ["/v1/query", { sql: `SELECT id, name FROM ${S}.people` }],
      ["/v1/query", { sql: `SELECT id, name FROM ${S}.people WHERE secret LIKE '${SECRET}%'` }],
      ["/v1/query", { sql: `SELECT id, name FROM ${S}.people ORDER BY secret` }],
      ["/v1/query", { sql: `SELECT count(*) AS n FROM ${S}.people GROUP BY secret` }],
    ];
    /** What each ask got, first and again after writes: the rows a client ended up with, or the refusal. */
    const answers: Array<{ route: Route; ask: string; refused?: string; text: string }> = [];

    it("a table or column the role has no SELECT on reaches no client, first or after a write", async () => {
      for (const round of [0, 1]) {
        if (round === 1) {
          await admin.query(`INSERT INTO ${S}.nosel VALUES (50, 'a', '${SECRET}-row')`);
          await admin.query(`INSERT INTO ${S}.people VALUES (2, 'bob', '${SECRET}-2')`);
          await admin.query(`UPDATE ${S}.people SET name = 'anne' WHERE id = 1`);
          await applied(server);
        }
        for (const [route, params] of FORBIDDEN) {
          const mirror = new ShapeMirror(() => server.port, params, route);
          await mirror.catchUp();
          const text = mirror.refused ?? JSON.stringify([...mirror.rows.values()]);
          said.push(text);
          answers.push({ route, ask: JSON.stringify(params), refused: mirror.refused, text });
        }
      }
      // `nosel` rows are told apart from `open` rows by their body: b1 and b2 exist in both, so look for the marker row
      // and, for the join, for any row at all.
      const leaks = answers
        .filter((a) => !a.refused && (a.text.includes(SECRET) || (a.ask.includes("nosel") && a.text !== "[]")))
        .map((a) => `${a.route} ${a.ask}: ${a.text.slice(0, 160)}`);
      assert.deepEqual(leaks, []);
    });

    it("/v1/shape: what touches something the role cannot read is refused with a 4xx", () => {
      const wrong = answers.filter((a) => a.route === "/v1/shape" && a.refused && !refusedProperly(a.refused));
      assert.deepEqual(wrong.map((a) => `${a.ask}: ${a.refused}`), []);
    });

    it(
      "/v1/query: what touches something the role cannot read is refused with a 4xx",
      knownGap(`/v1/query answers 500 when Postgres denies the role a table or column ${ISSUE_RLS}`),
      () => {
        const wrong = answers.filter((a) => a.route === "/v1/query" && a.refused && !refusedProperly(a.refused));
        assert.deepEqual(wrong.map((a) => `${a.ask}: ${a.refused}`), []);
      }
    );

    it("the server is still running and healthy", async () => {
      assert.ok(server.alive());
      assert.ok((await server.health()).ok);
    });
  });

  // -------------------------------------------------------------------------
  // 3. A role that row-level security does not apply to
  // -------------------------------------------------------------------------

  describe("a role with BYPASSRLS", () => {
    let server: TargetServer;
    const tables = ["policy", "deny", "forced"];

    before(async () => {
      const role = await createRole("bypass", "REPLICATION BYPASSRLS");
      for (const table of [...tables, "clock"]) await admin.query(`GRANT SELECT ON ${S}.${table} TO ${role}`);
      const streamId = newStreamId();
      streamIds.push(streamId);
      const published = ["clock", ...tables].map((t) => `${S}.${t}`).join(", ");
      await admin.query(`CREATE PUBLICATION electric_ts_publication_${streamId} FOR TABLE ${published}`);
      server = await TargetServer.start({ databaseUrl: urlFor(role), streamId, env: SERVER_ENV });
      await new ShapeMirror(() => server.port, { table: `${S}.clock` }).catchUp();
    });

    after(async () => {
      said.push(server.logs());
      await server.stop();
      await server.dropReplicationObjects(admin);
    });

    it("is served every row of tables with row-level security, first and later, as Postgres serves it", async () => {
      const followers = new Map<string, ShapeMirror>();
      for (const table of tables) {
        for (const route of ROUTES) {
          const mirror = mirrorOf(() => server, route, table);
          await mirror.catchUp();
          followers.set(`${table} ${route}`, mirror);
          assert.deepEqual(held(mirror), await visibleTo(admin, table), `${table}, ${route}, first sync`);
        }
      }
      for (const table of tables) await writeBothTenants(table, 3);
      await applied(server);
      for (const table of tables) {
        const truth = await visibleTo(admin, table);
        for (const route of ROUTES) {
          const follower = followers.get(`${table} ${route}`)!;
          await follower.catchUp();
          assert.deepEqual(held(follower), truth, `${table}, ${route}, follower`);
        }
      }
    });
  });

  // -------------------------------------------------------------------------
  // 4. Roles that cannot do the job
  // -------------------------------------------------------------------------

  describe("a role that cannot do the job stops the server at startup, with the reason in the log", () => {
    async function startAndFail(databaseUrl: string): Promise<string> {
      const streamId = newStreamId();
      streamIds.push(streamId);
      try {
        const server = await TargetServer.start({ databaseUrl, streamId, env: SERVER_ENV });
        const logs = server.logs();
        await server.stop();
        assert.fail(`the server started and reported healthy:\n${logs}`);
      } catch (err) {
        if (err instanceof StartupFailure || err instanceof StartupTimeout) {
          said.push(err.logs);
          return err.logs;
        }
        throw err;
      }
    }

    it("without the REPLICATION attribute", async () => {
      const role = await createRole("norepl", "");
      await admin.query(`GRANT CREATE ON DATABASE "${database}" TO ${role}`);
      assert.match(await startAndFail(urlFor(role)), /replication|WAL sender/i);
    });

    it("without a publication and without the right to create one", async () => {
      const role = await createRole("nopub", "REPLICATION");
      assert.match(await startAndFail(urlFor(role)), /publication/i);
    });

    it("with a wrong password", async () => {
      const role = await createRole("wrongpw", "REPLICATION");
      const logs = await startAndFail(urlFor(role, "WRONGPWCANARY9"));
      assert.match(logs, /password|authentication/i);
      assert.ok(!logs.includes("WRONGPWCANARY9"), "the password that was tried is in the log");
    });
  });

  it("the role's password is in no log line and no refusal", () => {
    assert.ok(said.length > 5, "nothing was collected");
    const where = said.filter((text) => text.includes(PASSWORD)).map((text) => text.slice(0, 300));
    assert.deepEqual(where, []);
  });
});
