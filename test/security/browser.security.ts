/**
 * A web page on another origin cannot use a visitor's browser to read data.
 *
 * A browser sends a visitor's cookies and network position along with requests that any
 * page makes. What stops a hostile page from reading the answers is the server's CORS
 * headers, and what stops reflected input from running as script is the content type.
 * This file checks both on every route and every kind of answer: data, refusals,
 * validation errors, preflights and unknown paths.
 *
 * Four servers: the default configuration (no origin may read), `cors.origins: ["*"]` (any
 * origin may read, never with credentials), an allow-list beside the shared secret, and an
 * allow-list with `credentials: true` in a policy file, whose refusals take a different path
 * through the server. The settings are written in `slipstream.config.ts`, where an operator
 * writes them. A last check starts the server with `cors` settings that would open more
 * than they say; each must be refused at startup.
 */

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { asUser, Fixture } from "./fixtures.ts";
import { brief, Findings, openAdmin, qs, request, StartupFailure, TargetServer, type FileSettings, type HttpResult } from "./harness.ts";

const pgAvailable = await probeLivePostgres();


const LISTED = "https://app.example";
const ALSO_LISTED = "https://admin.example";

/** Origins that resemble the listed one, plus the ones browsers send from sandboxes and files. */
const HOSTILE_ORIGINS = [
  "https://evil.example",
  "null",
  "https://app.example.evil.test",
  "https://evil-app.example",
  "https://APP.example",
  "https://app.example:444",
  "http://app.example",
  "https://app.example/",
  "https://app.example,https://evil.example",
  `${LISTED}\u0000.evil.test`,
  "https://app.example%2eevil.test",
  "https://app.example@evil.test",
  "file://",
  "*",
];

const MARKUP = "<script>alert(1)</script>";

interface Call {
  name: string;
  method: string;
  target: string;
  headers?: Record<string, string>;
  body?: string;
}

function call(port: number, c: Call, origin: string | undefined): Promise<HttpResult> {
  return request(port, c.target, {
    method: c.method,
    headers: { ...(c.headers ?? {}), ...(origin === undefined ? {} : { origin }) },
    body: c.body,
    timeoutMs: 5_000,
  });
}

function allowOrigin(res: HttpResult): string | undefined {
  return res.headers["access-control-allow-origin"];
}

function allowsCredentials(res: HttpResult): boolean {
  return res.headers["access-control-allow-credentials"] !== undefined;
}

describe("a page on another origin cannot read through a visitor's browser", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let fx: Fixture;
  let authDir: string;
  const secret = randomBytes(18).toString("base64url");
  /** No `cors` setting, shared secret. */
  let closed: TargetServer;
  /** `cors.origins: ["*"]`, shared secret. */
  let open: TargetServer;
  /** Allow-list, shared secret. */
  let listed: TargetServer;
  /** Allow-list with credentials, policy file. */
  let policy: TargetServer;

  /** Every route and every kind of answer, for a server guarded by the shared secret. */
  function secretCalls(): Call[] {
    const table = fx.pub;
    const sql = `select id from "${table}"`;
    return [
      { name: "shape, data", method: "GET", target: `/v1/shape?${qs({ table, offset: "-1", secret })}` },
      { name: "shape, no secret", method: "GET", target: `/v1/shape?${qs({ table, offset: "-1" })}` },
      { name: "shape, invalid offset", method: "GET", target: `/v1/shape?${qs({ table, offset: "zzz", secret })}` },
      { name: "shape, unknown table", method: "GET", target: `/v1/shape?${qs({ table: MARKUP, offset: "-1", secret })}` },
      { name: "shape, unknown column", method: "GET", target: `/v1/shape?${qs({ table, columns: MARKUP, offset: "-1", secret })}` },
      { name: "shape, invalid filter", method: "GET", target: `/v1/shape?${qs({ table, where: MARKUP, offset: "-1", secret })}` },
      { name: "shape, unknown handle", method: "GET", target: `/v1/shape?${qs({ table, offset: "0_0", handle: MARKUP, secret })}` },
      { name: "shape, preflight", method: "OPTIONS", target: `/v1/shape?${qs({ table, offset: "-1" })}`, headers: { "access-control-request-method": "GET", "access-control-request-headers": "authorization" } },
      { name: "shape, method not allowed", method: "PUT", target: `/v1/shape?${qs({ table, offset: "-1", secret })}` },
      { name: "health", method: "GET", target: "/v1/health" },
      { name: "unknown path", method: "GET", target: `/${encodeURIComponent(MARKUP)}` },
      { name: "query, data", method: "GET", target: `/v1/query?${qs({ sql, offset: "-1", secret })}` },
      { name: "query, reflected value", method: "GET", target: `/v1/query?${qs({ sql: `select '${MARKUP}' as x`, offset: "-1", secret })}` },
      { name: "query, no secret", method: "GET", target: `/v1/query?${qs({ sql, offset: "-1" })}` },
      { name: "query, invalid SQL", method: "GET", target: `/v1/query?${qs({ sql: `select '${MARKUP}' from`, offset: "-1", secret })}` },
      { name: "query, preflight", method: "OPTIONS", target: "/v1/query", headers: { "access-control-request-method": "POST", "access-control-request-headers": "content-type" } },
      { name: "query, POST", method: "POST", target: `/v1/query?${qs({ secret })}`, headers: { "content-type": "application/json" }, body: JSON.stringify({ sql, offset: "-1" }) },
      { name: "query, POST with invalid JSON", method: "POST", target: `/v1/query?${qs({ secret })}`, headers: { "content-type": "application/json" }, body: `{"sql": ${MARKUP}` },
    ];
  }

  /** The same for a server guarded by a policy file: signed in, signed out, and out of scope. */
  function policyCalls(): Call[] {
    const me = asUser(1);
    return [
      { name: "policy: own rows", method: "GET", target: `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, headers: me },
      { name: "policy: signed out", method: "GET", target: `/v1/shape?${qs({ table: fx.items, offset: "-1" })}` },
      { name: "policy: table outside the policy", method: "GET", target: `/v1/shape?${qs({ table: fx.secrets, offset: "-1" })}`, headers: me },
      { name: "policy: hidden column", method: "GET", target: `/v1/shape?${qs({ table: fx.items, columns: "id,hidden", offset: "-1" })}`, headers: me },
      { name: "policy: public table, signed out", method: "GET", target: `/v1/shape?${qs({ table: fx.pub, offset: "-1" })}` },
      { name: "policy: query, own rows", method: "GET", target: `/v1/query?${qs({ sql: `select id from "${fx.items}"`, offset: "-1" })}`, headers: me },
      { name: "policy: query, signed out", method: "GET", target: `/v1/query?${qs({ sql: `select id from "${fx.items}"`, offset: "-1" })}` },
      { name: "policy: query outside the policy", method: "GET", target: `/v1/query?${qs({ sql: `select token from "${fx.secrets}"`, offset: "-1" })}`, headers: me },
      { name: "policy: preflight", method: "OPTIONS", target: `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, headers: { "access-control-request-method": "GET" } },
      { name: "policy: health", method: "GET", target: "/v1/health" },
      { name: "policy: unknown path", method: "GET", target: "/nope" },
    ];
  }

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    authDir = fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-sec-auth-"));
    const origins = [LISTED, ALSO_LISTED];
    [closed, open, listed, policy] = await Promise.all([
      TargetServer.start({ env: { SLIPSTREAM_SECRET: secret } }),
      TargetServer.start({ env: { SLIPSTREAM_SECRET: secret }, settings: { cors: { origins: ["*"] } } }),
      TargetServer.start({ env: { SLIPSTREAM_SECRET: secret }, settings: { cors: { origins } } }),
      TargetServer.start({ env: { SLIPSTREAM_CONFIG: fx.writeAuthFile(authDir, { cors: { origins, credentials: true } }) } }),
    ]);
  });

  after(async () => {
    await Promise.all([closed?.stop(), open?.stop(), listed?.stop(), policy?.stop()]);
    if (admin) {
      for (const server of [closed, open, listed, policy]) await server?.dropReplicationObjects(admin);
      await fx.drop(admin);
      await admin.close().catch(() => {});
    }
    if (authDir) fs.rmSync(authDir, { recursive: true, force: true });
  });

  it("by default no origin may read: a page elsewhere gets no answer it can use", async () => {
    const findings = new Findings();
    let checked = 0;
    for (const c of secretCalls()) {
      for (const origin of [undefined, LISTED, ...HOSTILE_ORIGINS]) {
        const res = await call(closed.port, c, origin);
        checked++;
        const where = `${c.name}, Origin ${JSON.stringify(origin)} (${res.status})`;
        if (res.status === 0) findings.add(`${where}: no answer`);
        if (allowOrigin(res) !== undefined) findings.add(`${where}: access-control-allow-origin: ${allowOrigin(res)}`);
        if (allowsCredentials(res)) findings.add(`${where}: allows credentials`);
      }
    }
    assert.ok(checked > 150, `only ${checked} requests were checked`);
    findings.assertNone("answers that a page on another origin could read in the default configuration");
  });

  it("with every origin allowed, any origin may read, but never with the visitor's credentials", async () => {
    // `*` together with allow-credentials is refused by browsers; a server that echoed the
    // origin and allowed credentials would hand every site the visitor's session.
    const findings = new Findings();
    for (const c of secretCalls()) {
      for (const origin of [undefined, LISTED, ...HOSTILE_ORIGINS]) {
        const res = await call(open.port, c, origin);
        const label = `${c.name}, Origin ${JSON.stringify(origin)} (${res.status})`;
        // A header with a NUL byte is refused by the HTTP parser before any route runs.
        const refusedByParser = res.status === 400 && origin?.includes("\u0000") === true && allowOrigin(res) === undefined;
        if (res.status === 0) findings.add(`${label}: no answer`);
        else if (allowsCredentials(res)) findings.add(`${label}: allows credentials`);
        else if (refusedByParser) continue;
        else if (allowOrigin(res) !== "*") findings.add(`${label}: access-control-allow-origin is ${JSON.stringify(allowOrigin(res))}, expected "*"`);
      }
    }
    findings.assertNone("answers with the wrong CORS headers when every origin is allowed");
  });

  for (const [label, server, calls, withCredentials] of [
    ["the shared secret", () => listed, secretCalls, false],
    ["a policy file that allows credentials", () => policy, policyCalls, true],
  ] as const) {
    it(`with an allow-list and ${label}, an origin that is not listed can read nothing`, async () => {
      const findings = new Findings();
      let checked = 0;
      for (const c of calls()) {
        for (const origin of [undefined, ...HOSTILE_ORIGINS]) {
          const res = await call(server().port, c, origin);
          checked++;
          const where = `${c.name}, Origin ${JSON.stringify(origin)} (${res.status})`;
          if (res.status === 0) findings.add(`${where}: no answer`);
          if (allowOrigin(res) !== undefined) findings.add(`${where}: access-control-allow-origin: ${allowOrigin(res)}`);
          if (allowsCredentials(res)) findings.add(`${where}: allows credentials`);
        }
      }
      assert.ok(checked > 150, `only ${checked} requests were checked`);
      findings.assertNone("answers that an origin outside the allow-list could read");
    });

    it(`with an allow-list and ${label}, a listed origin is named exactly and caches are told to keep origins apart`, async () => {
      const findings = new Findings();
      for (const c of calls()) {
        for (const origin of [LISTED, ALSO_LISTED]) {
          const res = await call(server().port, c, origin);
          const where = `${c.name}, Origin ${origin} (${res.status})`;
          if (allowOrigin(res) !== origin) findings.add(`${where}: access-control-allow-origin is ${JSON.stringify(allowOrigin(res))}`);
          // Cookies travel only where the operator asked for it, and then only to a listed origin.
          const credentials = res.headers["access-control-allow-credentials"];
          if (credentials !== (withCredentials ? "true" : undefined)) findings.add(`${where}: access-control-allow-credentials is ${JSON.stringify(credentials)}`);
          // Without `Vary: Origin` a shared cache can hand the answer made for one origin to another.
          if (!/\borigin\b/i.test(res.headers["vary"] ?? "")) findings.add(`${where}: no "Vary: Origin" (vary: ${JSON.stringify(res.headers["vary"])})`);
        }
      }
      findings.assertNone("answers a listed origin could not use, or that a cache could mix up");
    });
  }

  it("refuses to start with origin settings that would open more than they say", async () => {
    const settings: Array<[string, unknown]> = [
      ["every origin together with credentials", { origins: ["*"], credentials: true }],
      ["every origin beside a listed one", { origins: ["*", LISTED] }],
      ["an origin with a path", { origins: [`${LISTED}/app`] }],
      ["an origin with a trailing slash", { origins: [`${LISTED}/`] }],
      ["the null origin of sandboxed pages and files", { origins: ["null"] }],
      ["a scheme that is not HTTP", { origins: ["file://"] }],
      ["one string holding two origins", { origins: [`${LISTED},${ALSO_LISTED}`] }],
      ["a string where the list belongs", { origins: LISTED }],
      ["credentials that are not a boolean", { origins: [LISTED], credentials: "false" }],
      ["a misspelt key", { origin: [LISTED] }],
    ];
    const findings = new Findings();
    for (const [name, cors] of settings) {
      try {
        const server = await TargetServer.start({ env: { SLIPSTREAM_SECRET: secret }, settings: { cors } as FileSettings });
        const res = await request(server.port, `/v1/shape?${qs({ table: fx.pub, offset: "-1", secret })}`, { headers: { origin: "https://evil.example" } });
        findings.add(`${name}: the server started; another origin gets access-control-allow-origin ${JSON.stringify(allowOrigin(res))}`);
        await server.stop();
        await server.dropReplicationObjects(admin);
      } catch (err) {
        if (!(err instanceof StartupFailure)) throw err;
        if (!/cors/i.test(err.message)) findings.add(`${name}: the refusal does not name the setting: ${brief(err.message, 200)}`);
      }
    }
    findings.assertNone("origin settings that were not refused at startup");
  });

  it("does not read a listed origin as a pattern", async () => {
    // An entry is compared whole. A server that expanded `*` here would let in every site
    // whose name the pattern happens to cover.
    let server: TargetServer;
    try {
      server = await TargetServer.start({ env: { SLIPSTREAM_SECRET: secret }, settings: { cors: { origins: ["https://*.example"] } } });
    } catch (err) {
      if (err instanceof StartupFailure) return; // refusing the entry is as good
      throw err;
    }
    try {
      for (const origin of [LISTED, "https://evil.example", "https://a.b.example", "https://*.example"]) {
        const res = await request(server.port, `/v1/shape?${qs({ table: fx.pub, offset: "-1", secret })}`, { headers: { origin } });
        assert.equal(res.status, 200, res.body);
        if (origin !== "https://*.example") assert.equal(allowOrigin(res), undefined, `Origin ${origin} may read`);
        assert.ok(!allowsCredentials(res));
      }
    } finally {
      await server.stop();
      await server.dropReplicationObjects(admin);
    }
  });

  it("every answer is JSON, so markup reflected from a request cannot run as a page", async () => {
    const findings = new Findings();
    let reflected = 0;
    for (const [server, calls] of [
      [open, secretCalls()],
      [policy, policyCalls()],
    ] as const) {
      for (const c of calls) {
        const res = await call(server.port, c, undefined);
        if (res.body.includes(MARKUP)) reflected++;
        if (res.body.length === 0) continue;
        const type = res.headers["content-type"] ?? "";
        if (!/^application\/json\b/i.test(type)) findings.add(`${c.name} (${res.status}): content-type ${JSON.stringify(type)}: ${brief(res.body, 120)}`);
      }
    }
    // The check means something only if some answers really do carry the markup back.
    assert.ok(reflected >= 2, `expected at least two answers to reflect the markup, saw ${reflected}`);
    findings.assertNone("answers with a body that is not declared as JSON");
  });

  it(
    "every answer tells the browser not to guess the content type",
    async () => {
      const findings = new Findings();
      for (const c of secretCalls()) {
        const res = await call(open.port, c, undefined);
        if (res.body.length === 0) continue;
        if ((res.headers["x-content-type-options"] ?? "").toLowerCase() !== "nosniff") findings.add(`${c.name} (${res.status})`);
      }
      findings.assertNone("answers without X-Content-Type-Options: nosniff");
    }
  );
});
