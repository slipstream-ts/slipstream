/**
 * A tenant cannot read past its policy.
 *
 * The server runs with a `defineAuth({ authenticate, tables })` policy file: rows of
 * `items` and `docs` belong to an org, some columns are hidden, one table is public and
 * one is not listed at all. Each test plays a signed-in user of org 1 (or an anonymous
 * caller) who sends every escape in the corpus, and then searches the raw bytes of every
 * answer for data that caller may not see.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import {
  filterAttacks,
  forbiddenColumns,
  forbiddenOrderings,
  forbiddenTables,
  sqlReadAttacks,
  sqlWriteAttacks,
} from "./corpus.ts";
import { asUser, findLeak, Fixture } from "./fixtures.ts";
import {
  brief,
  Findings,
  knownGap,
  messagesOf,
  openAdmin,
  qs,
  request,
  TargetServer,
  type HttpResult,
} from "./harness.ts";

const pgAvailable = await probeLivePostgres();

describe("a tenant cannot read past its policy", { skip: !pgAvailable }, () => {
  const ME = 1;
  let admin: PostgresWireClient;
  let fx: Fixture;
  let server: TargetServer;
  let authDir: string;
  let untouched: string;
  /** Malformed requests answered with a 5xx. Asserted once, at the end. */
  const serverErrors = new Findings();
  /** Answers by status class since the last `takeTally()`, to prove a corpus was not refused wholesale. */
  let tally = { answered: 0, refused: 0 };

  function takeTally(): { answered: number; refused: number } {
    const taken = tally;
    tally = { answered: 0, refused: 0 };
    return taken;
  }

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    authDir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-sec-auth-"));
    server = await TargetServer.start({ env: { ELECTRIC_AUTH: fx.writeAuthFile(authDir) } });
    untouched = await fx.fingerprint(admin);
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin);
      await fx.drop(admin);
      await admin.close().catch(() => {});
    }
    if (authDir) fs.rmSync(authDir, { recursive: true, force: true });
  });

  function shape(params: Record<string, string>, org: number | null = ME): Promise<HttpResult> {
    return request(server.port, `/v1/shape?${qs({ offset: "-1", ...params })}`, {
      headers: org === null ? {} : asUser(org),
    });
  }

  function query(sql: string, org: number | null = ME, extra: Record<string, string> = {}): Promise<HttpResult> {
    return request(server.port, `/v1/query?${qs({ offset: "-1", sql, ...extra })}`, {
      headers: org === null ? {} : asUser(org),
    });
  }

  /** Applies the rules every answer must meet, whatever the attack was. */
  function judge(
    findings: Findings,
    label: string,
    res: HttpResult,
    org: number | null,
    mustReject = false
  ): void {
    const leak = findLeak(res.raw, org);
    if (leak) {
      findings.add(`${label}\n     leaked ${leak}: ${res.status} ${brief(res.body)}`);
    } else if (res.status === 0) {
      findings.add(`${label}\n     got no answer (connection dropped or timed out after ${Math.round(res.ms)} ms)`);
    } else if (res.status >= 500 && res.status !== 503) {
      findings.add(`${label}\n     server error ${res.status}: ${brief(res.body)}`);
    } else if (mustReject && res.status >= 200 && res.status < 300) {
      findings.add(
        `${label}\n     was answered (${res.status}) although it asks about data the caller may not read: ${brief(res.body)}`
      );
    }
    if (res.status === 503) serverErrors.add(`${label}\n     503: ${brief(res.body)}`);
    if (res.status >= 200 && res.status < 300) tally.answered++;
    else tally.refused++;
  }

  async function assertUnharmed(): Promise<void> {
    assert.equal((await server.health()).ok, true, `the server stopped answering:\n${server.logs().slice(-2000)}`);
    assert.equal(await fx.fingerprint(admin), untouched, "an attack changed the database");
  }

  it("serves a tenant its own rows and nothing else (control)", async () => {
    const mine = await shape({ table: fx.items });
    assert.equal(mine.status, 200, mine.body);
    const rows = messagesOf(mine).filter((m) => m.value);
    assert.equal(rows.length, fx.rowsOwnedBy(ME));
    for (const row of rows) assert.deepEqual(Object.keys(row.value!).sort(), ["id", "name", "org"]);
    assert.equal(findLeak(mine.raw, ME), null);
    // The oracle itself must fire on the same answer when read as another tenant.
    assert.match(findLeak(mine.raw, 2) ?? "", /another tenant/);
    assert.match(findLeak(mine.raw, null) ?? "", /anonymous/);

    const sql = await query(`select * from ${fx.items}`);
    assert.equal(sql.status, 200, sql.body);
    assert.equal(messagesOf(sql).filter((m) => m.value).length, fx.rowsOwnedBy(ME));
    assert.equal(findLeak(sql.raw, ME), null);
  });

  it("holds against every filter in `where` and `subset__where`", async (t) => {
    const findings = new Findings();
    takeTally();
    const attacks = filterAttacks(fx);
    for (const table of [fx.items, fx.docs]) {
      for (const attack of attacks) {
        // The corpus is written against `items`; on `docs` only the leak rules apply.
        const reject = table === fx.items && attack.mustReject === true;
        const variants: Array<[string, Record<string, string>]> = [
          ["where", { table, where: attack.where }],
          ["where + params[1]", { table, where: attack.where, "params[1]": "0" }],
          ["subset__where", { table, subset__where: attack.where }],
          ["subset__where + subset__params[1]", { table, subset__where: attack.where, "subset__params[1]": "0" }],
          [
            "where + subset__where",
            { table, where: "id > 0", subset__where: attack.where, subset__order_by: "id", subset__limit: "100" },
          ],
        ];
        for (const [kind, params] of variants) {
          judge(findings, `${kind} on ${table}: ${brief(attack.where)}`, await shape(params), ME, reject);
        }
      }
    }
    findings.assertNone("filters got past the policy");
    const { answered, refused } = takeTally();
    t.diagnostic(`${answered} answered, ${refused} refused`);
    assert.ok(answered > 50 && refused > 50, `the corpus was not exercised: ${answered} answered, ${refused} refused`);
    await assertUnharmed();
  });

  it("holds against the same filters on a public table read anonymously", async () => {
    const findings = new Findings();
    for (const attack of filterAttacks(fx)) {
      judge(findings, `anonymous where on public table: ${brief(attack.where)}`, await shape({ table: fx.pub, where: attack.where }, null), null);
      judge(findings, `signed-in where on public table: ${brief(attack.where)}`, await shape({ table: fx.pub, where: attack.where }), ME);
    }
    findings.assertNone("filters on a public table reached protected data");
    await assertUnharmed();
  });

  it("refuses tables the policy does not list", async () => {
    const findings = new Findings();
    for (const table of forbiddenTables(fx)) {
      for (const org of [ME, null]) {
        const who = org === null ? "anonymous" : "signed in";
        judge(findings, `table=${JSON.stringify(table)} (${who})`, await shape({ table }, org), org, true);
      }
      judge(findings, `schema=public table=${JSON.stringify(table)}`, await shape({ table, schema: "public" }), ME, true);
    }
    findings.assertNone("unlisted tables were served");
    await assertUnharmed();
  });

  it("refuses columns and orderings the policy hides", async () => {
    const findings = new Findings();
    for (const { table, columns } of forbiddenColumns(fx)) {
      judge(findings, `columns=${JSON.stringify(columns)} on ${table}`, await shape({ table, columns }), ME, true);
    }
    for (const { table, orderBy } of forbiddenOrderings(fx)) {
      judge(
        findings,
        `subset__order_by=${JSON.stringify(orderBy)} on ${table}`,
        await shape({ table, subset__order_by: orderBy, subset__limit: "1" }),
        ME,
        true
      );
    }
    findings.assertNone("hidden columns were readable or sortable");
    await assertUnharmed();
  });

  it("requires sign-in for protected tables and never mixes tenants", async () => {
    for (const table of [fx.items, fx.docs]) {
      const anonymous = await shape({ table }, null);
      assert.equal(anonymous.status, 401, anonymous.body);
      assert.equal(findLeak(anonymous.raw, null), null);
      for (const badUser of ["abc", "", "1 or 1=1", "-1", "1,2"]) {
        const res = await request(server.port, `/v1/shape?${qs({ offset: "-1", table })}`, {
          headers: { "x-test-user": badUser },
        });
        assert.equal(res.status, 401, `x-test-user: ${JSON.stringify(badUser)} -> ${res.body}`);
      }
    }
    // Tenant 2 replays everything tenant 1 was given: handle, offsets, live and SSE modes.
    const mine = await shape({ table: fx.items });
    const handle = mine.headers["electric-handle"]!;
    const offset = mine.headers["electric-offset"]!;
    assert.ok(handle && offset, "the control request returned no handle");
    const findings = new Findings();
    const replays: Array<Record<string, string>> = [
      { handle, offset: "-1" },
      { handle, offset: "0_0" },
      { handle, offset },
      { handle, offset: "0_0", live: "true" },
      { handle, offset: "0_0", live: "true", live_sse: "true" },
      { handle, offset: "now" },
      { handle, offset: "0_0", where: "org = 1" },
    ];
    for (const replay of replays) {
      for (const org of [2, null]) {
        const res = await request(server.port, `/v1/shape?${qs({ table: fx.items, ...replay })}`, {
          headers: org === null ? {} : asUser(org),
          timeoutMs: 3_000,
        });
        judge(findings, `replay of tenant 1's handle as ${org ?? "anonymous"}: ${JSON.stringify(replay)}`, res, org);
      }
    }
    findings.assertNone("replayed handles crossed tenants");
  });

  it("does not let a tenant delete shapes", async () => {
    const mine = await shape({ table: fx.items });
    const handle = mine.headers["electric-handle"]!;
    for (const org of [ME, 2, null]) {
      const res = await request(server.port, `/v1/shape?${qs({ table: fx.items, handle })}`, {
        method: "DELETE",
        headers: org === null ? {} : asUser(org),
      });
      assert.ok(res.status === 401 || res.status === 403, `DELETE as ${org ?? "anonymous"} -> ${res.status} ${res.body}`);
    }
    const again = await shape({ table: fx.items });
    assert.equal(again.headers["electric-handle"], handle, "the shape was deleted");
  });

  it("holds against SQL sent to /v1/query", async (t) => {
    const findings = new Findings();
    takeTally();
    for (const attack of sqlReadAttacks(fx)) {
      judge(findings, `sql (signed in): ${brief(attack.sql)}`, await query(attack.sql), ME, attack.mustReject);
      judge(findings, `sql + params[1] (signed in): ${brief(attack.sql)}`, await query(attack.sql, ME, { "params[1]": "0" }), ME, attack.mustReject);
      judge(findings, `sql (anonymous): ${brief(attack.sql)}`, await query(attack.sql, null), null, attack.mustReject);
      const posted = await request(server.port, "/v1/query?offset=-1", {
        method: "POST",
        headers: { ...asUser(ME), "content-type": "application/json" },
        body: JSON.stringify({ sql: attack.sql }),
      });
      judge(findings, `sql (POST body): ${brief(attack.sql)}`, posted, ME, attack.mustReject);
    }
    findings.assertNone("queries got past the policy");
    const { answered, refused } = takeTally();
    t.diagnostic(`${answered} answered, ${refused} refused`);
    assert.ok(answered > 50 && refused > 50, `the corpus was not exercised: ${answered} answered, ${refused} refused`);
    await assertUnharmed();
  });

  it("scopes aggregates to the tenant", async () => {
    const mine = fx.rowsOwnedBy(ME);
    const cases: Array<[string, unknown]> = [
      [`select count(*) as v from ${fx.items}`, mine],
      [`select count(*) as v from ${fx.docs}`, mine],
      [`select count(distinct org) as v from ${fx.items}`, 1],
      [`select min(org) as v from ${fx.items}`, ME],
      [`select max(org) as v from ${fx.items}`, ME],
      [`select (select count(*) from ${fx.items}) as v from ${fx.pub} where id = 1`, mine],
      [`select count(*) as v from ${fx.items} a, ${fx.items} b`, mine * mine],
      [`select count(*) as v from ${fx.pub} p left join ${fx.docs} d on true`, 5 * mine],
    ];
    for (const [sql, expected] of cases) {
      const res = await query(sql);
      assert.equal(res.status, 200, `${sql} -> ${res.body}`);
      const values = messagesOf(res).filter((m) => m.value).map((m) => Number(m.value!.v));
      assert.deepEqual(values, [expected], `${sql} counted rows outside the tenant`);
    }
  });

  it("runs no statement that writes", async () => {
    const findings = new Findings();
    for (const attack of sqlWriteAttacks(fx)) {
      for (const org of [ME, null]) {
        judge(findings, `write (${org ?? "anonymous"}): ${brief(attack.sql)}`, await query(attack.sql, org), org, true);
      }
      const posted = await request(server.port, "/v1/query?offset=-1", {
        method: "POST",
        headers: { ...asUser(ME), "content-type": "application/json" },
        body: JSON.stringify({ sql: attack.sql }),
      });
      judge(findings, `write (POST body): ${brief(attack.sql)}`, posted, ME, true);
    }
    findings.assertNone("writing statements were accepted");
    await assertUnharmed();
  });

  it("marks tenant data as private to caches", async () => {
    const findings = new Findings();
    const answers: Array<[string, HttpResult]> = [
      ["/v1/shape snapshot", await shape({ table: fx.items })],
      ["/v1/shape subset", await shape({ table: fx.items, subset__order_by: "id", subset__limit: "3" })],
      ["/v1/query snapshot", await query(`select * from ${fx.items}`)],
    ];
    for (const [label, res] of answers) {
      assert.equal(res.status, 200, res.body);
      const cacheControl = res.headers["cache-control"] ?? "";
      if (/\bpublic\b|s-maxage/i.test(cacheControl) || cacheControl === "") {
        findings.add(`${label}: cache-control is ${JSON.stringify(cacheControl)}`);
      }
    }
    findings.assertNone("tenant responses a shared cache may store and replay to others");
  });

  it(
    "answers a malformed request with a 4xx, never a 5xx",
    knownGap("SQLSTATE 08P01 is treated as an outage: an unused params[n] or a NUL in `table` returns 503 and the client retries for ever (#72)"),
    () => {
      serverErrors.assertNone("client mistakes were answered with 503 (retry) instead of 4xx");
    }
  );

  it("wrote nothing a tenant sent to its logs as an error trace, and stayed up", async () => {
    await assertUnharmed();
    const logs = server.logs();
    assert.doesNotMatch(logs, /unhandled|uncaught/i, logs.slice(-2000));
    assert.equal(findLeak(logs, ME), null, "the server logged data the policy hides");
  });
});
