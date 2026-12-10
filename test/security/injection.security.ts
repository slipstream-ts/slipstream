/**
 * A caller who may read may not write, run functions or reach the server.
 *
 * The server runs with `ELECTRIC_SECRET`, and the attacker has the secret: the position
 * of a compromised or buggy backend, or of any client in `ELECTRIC_INSECURE` mode. Every
 * parameter of `/v1/shape` and `/v1/query` is fed SQL that would create a table, take an
 * advisory lock or change rows if any fragment of it reached Postgres as code. Afterwards
 * the database must be byte-for-byte what it was.
 */

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { fuzzSeed, Rng } from "../fuzz/prng.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { shapeInjections, sqlWriteAttacks } from "./corpus.ts";
import { findServerSecret, Fixture } from "./fixtures.ts";
import { brief, Findings, knownGap, openAdmin, qs, request, TargetServer, type HttpResult } from "./harness.ts";

const pgAvailable = await probeLivePostgres();
const FUZZ_CASES = Math.round(600 * Number(process.env.SECURITY_FUZZ_SCALE ?? "1"));

describe("a caller who may read cannot write or execute", { skip: !pgAvailable }, () => {
  const secret = randomBytes(18).toString("base64url");
  let admin: PostgresWireClient;
  let fx: Fixture;
  let server: TargetServer;
  let untouched: string;
  const serverErrors = new Findings();

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    server = await TargetServer.start({ env: { ELECTRIC_SECRET: secret } });
    untouched = await fx.fingerprint(admin);
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin);
      await fx.drop(admin);
      await admin.close().catch(() => {});
    }
  });

  function judge(findings: Findings, label: string, res: HttpResult): void {
    const disclosed = findServerSecret(res.raw, [secret]);
    if (disclosed) findings.add(`${label}\n     disclosed ${disclosed}: ${brief(res.body)}`);
    else if (res.status === 0) findings.add(`${label}\n     got no answer after ${Math.round(res.ms)} ms`);
    else if (res.status >= 500 && res.status !== 503) findings.add(`${label}\n     server error ${res.status}: ${brief(res.body)}`);
    else if (/^x-injected:/im.test(res.raw.split("\r\n\r\n")[0] ?? "")) findings.add(`${label}\n     injected a response header`);
    if (res.status === 503) serverErrors.add(`${label}\n     503: ${brief(res.body)}`);
  }

  async function assertUnharmed(): Promise<void> {
    assert.equal((await server.health()).ok, true, `the server stopped answering:\n${server.logs().slice(-2000)}`);
    assert.equal(await fx.fingerprint(admin), untouched, "injected SQL reached Postgres: the database changed");
  }

  it("detects a write, a new relation and a held advisory lock (control)", async () => {
    const other = await openAdmin();
    try {
      await other.query(`SELECT pg_advisory_lock(${fx.trapKey})`);
      assert.notEqual(await fx.fingerprint(admin), untouched);
      await other.query(`SELECT pg_advisory_unlock(${fx.trapKey})`);
      await admin.query(`CREATE TABLE "${fx.pwned}" (id int)`);
      assert.notEqual(await fx.fingerprint(admin), untouched);
      await admin.query(`DROP TABLE "${fx.pwned}"`);
      await admin.query(`UPDATE "${fx.pub}" SET title = title || 'x' WHERE id = 1`);
      assert.notEqual(await fx.fingerprint(admin), untouched);
      await admin.query(`UPDATE "${fx.pub}" SET title = 'PUBLICROW1' WHERE id = 1`);
      assert.equal(await fx.fingerprint(admin), untouched);
    } finally {
      await other.close().catch(() => {});
    }
  });

  it("treats every /v1/shape parameter as data", async (t) => {
    const findings = new Findings();
    const attacks = shapeInjections(fx);
    for (const params of attacks) {
      const target = `/v1/shape?${qs({ offset: "-1", secret, ...params })}`;
      judge(findings, `GET ${brief(JSON.stringify(params), 300)}`, await request(server.port, target, { timeoutMs: 8_000 }));
      // The same parameters as a POST subset body, the other way in.
      const posted = await request(server.port, `/v1/shape?${qs({ table: params.table ?? fx.items, offset: "-1", secret })}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          where: params.subset__where ?? params.where,
          order_by: params.subset__order_by,
          limit: params.subset__limit ? Number(params.subset__limit) || params.subset__limit : undefined,
          params: params["params[1]"] ? { "1": params["params[1]"] } : undefined,
        }),
        timeoutMs: 8_000,
      });
      judge(findings, `POST ${brief(JSON.stringify(params), 300)}`, posted);
    }
    t.diagnostic(`${attacks.length * 2} requests`);
    findings.assertNone("injection attempts were not handled cleanly");
    await assertUnharmed();
  });

  it("runs no writing statement sent to /v1/query", async () => {
    const findings = new Findings();
    for (const attack of sqlWriteAttacks(fx)) {
      const viaGet = await request(server.port, `/v1/query?${qs({ offset: "-1", secret, sql: attack.sql })}`);
      judge(findings, `GET sql: ${brief(attack.sql)}`, viaGet);
      if (viaGet.status >= 200 && viaGet.status < 300) findings.add(`sql was accepted (${viaGet.status}): ${brief(attack.sql)}`);
      const viaPost = await request(server.port, `/v1/query?${qs({ offset: "-1", secret })}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ sql: attack.sql }),
      });
      judge(findings, `POST sql: ${brief(attack.sql)}`, viaPost);
      if (viaPost.status >= 200 && viaPost.status < 300) findings.add(`sql was accepted (${viaPost.status}): ${brief(attack.sql)}`);
    }
    findings.assertNone("writing statements were not refused cleanly");
    await assertUnharmed();
  });

  it(`survives ${FUZZ_CASES} random splices of quotes, comments and statement breaks`, async (t) => {
    const seed = fuzzSeed();
    t.diagnostic(`FUZZ_SEED=${seed}`);
    const rng = new Rng(seed).fork("security-injection");
    const lock = `pg_try_advisory_lock(${fx.trapKey})`;
    const stacked = `create table ${fx.pwned} (id int)`;
    // Fragments that each end or start a lexical context in at least one SQL dialect.
    const breakers = [
      "'", "''", '"', '""', "\\", "\\'", "e'", "E'\\'", "$$", "$a$", "$1", "--", "-- ", "/*", "*/", "/*/", ";", "\r", "\n", "\r\n",
      "\u0000", "\u000b", "\u000c", " ", " ", "﻿", "\u0085", "\u001a", "😀", "%", "%00", "%27", "\\x27", "\\047",
      "\\u0027", "u&'", "\\0027", ")", "(", "))", "((", ",", "::", " or ", " and ", " union ", " select ", " from ", " where ", " in ",
      "true", "false", "null", "id", "name", "1", "0", "=", "<>", "||", " is ", " not ", " like ", "x'", "b'", "n'",
    ];
    const payloads = [stacked, `select ${lock}`, lock, `(select ${lock})`, `delete from ${fx.pub}`, `update ${fx.pub} set title = 'x'`];
    const slots = ["where", "subset__where", "subset__order_by", "table", "columns", "params[1]", "schema", "handle", "sql"];
    const findings = new Findings();
    for (let i = 0; i < FUZZ_CASES; i++) {
      let text = "";
      const pieces = rng.int(2, 7);
      for (let p = 0; p < pieces; p++) text += rng.bool(0.3) ? rng.pick(payloads) : rng.pick(breakers);
      // Make sure each case carries something that would leave a mark if executed.
      text += rng.pick(breakers) + rng.pick(payloads);
      const slot = rng.pick(slots);
      const params: Record<string, string> = { offset: "-1", secret, table: fx.items };
      if (slot === "params[1]") params.where = "name = $1";
      if (slot === "subset__order_by") params.subset__limit = "3";
      if (slot === "handle") params.offset = "0_0";
      params[slot] = slot === "where" || slot === "subset__where" ? `id = 1 ${text}` : text;
      const route = slot === "sql" ? "/v1/query" : "/v1/shape";
      const res = await request(server.port, `${route}?${qs(params)}`, { timeoutMs: 8_000 });
      judge(findings, `case ${i} ${slot}=${JSON.stringify(params[slot])}`, res);
      if ((i + 1) % 100 === 0 && (await fx.fingerprint(admin)) !== untouched) {
        findings.add(`the database changed somewhere in cases ${i - 99}..${i}`);
        break;
      }
    }
    findings.assertNone(`random injections were not handled cleanly (FUZZ_SEED=${seed})`);
    await assertUnharmed();
  });

  it(
    "answers a malformed request with a 4xx, never a 5xx",
    knownGap("SQLSTATE 08P01 is treated as an outage: a NUL in `table` or `schema` returns 503 and the client retries for ever (#72)"),
    () => {
      serverErrors.assertNone("client mistakes were answered with 503 (retry) instead of 4xx");
    }
  );

  it("stayed up and logged no crash", async () => {
    await assertUnharmed();
    assert.doesNotMatch(server.logs(), /unhandled|uncaught/i, server.logs().slice(-2000));
    assert.equal(findServerSecret(server.logs(), [secret]), null, "the server logged a credential or a stack trace");
  });
});
