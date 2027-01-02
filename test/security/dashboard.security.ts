/**
 * The built-in dashboard gives nothing to a caller without the dashboard's own password.
 *
 * The dashboard is off unless `slipstream.config.ts` holds `dashboard: { enabled: true,
 * password }`. Its page (`/dashboard`, or the configured `path`) and its script and
 * stylesheet are public by design: they hold no data and ask for the password.
 * Everything behind `/dashboard/api/` is an operator's view of the server: every table and
 * filter that clients sync, the storage path, the replication slot, the Postgres version,
 * and two buttons that change state (compact a shape, delete a shape).
 *
 * This file checks, from outside the process:
 * - the public page holds no data and keeps the headers that confine it,
 * - every API route refuses every wrong credential, method and path spelling,
 * - the two credentials stay apart: the secret that clients sync with does not open the
 *   dashboard, and the dashboard's password does not sync,
 * - refused requests change nothing and answer with a 4xx,
 * - the API's answers never repeat a credential or the database password,
 * - without the setting there is no dashboard at all, with the shared secret or a policy
 *   file, and a dashboard beside a policy file is closed to that policy's signed-in users,
 * - a dashboard setting that is incomplete or misspelt stops the server from starting,
 * - a dashboard moved to another path leaves nothing behind at the usual one.
 */

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import http2 from "node:http2";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { HTTP_METHODS, wrongCredentials } from "./corpus.ts";
import { asUser, findLeak, findServerSecret, Fixture } from "./fixtures.ts";
import {
  brief,
  Findings,
  openAdmin,
  qs,
  rawRequest,
  request,
  sleep,
  StartupFailure,
  TargetServer,
  type FileSettings,
  type HttpResult,
} from "./harness.ts";

const pgAvailable = await probeLivePostgres();

/** Request targets that a lax router might treat as `route` (a path under /dashboard). */
function spellings(route: string): string[] {
  const rest = route.slice("/dashboard/".length);
  return [
    route,
    `${route}/`,
    `//dashboard/${rest}`,
    `/dashboard//${rest}`,
    route.toUpperCase(),
    `/Dashboard/${rest}`,
    `${route}%2f`,
    `${route}%00`,
    `${route};a=b`,
    `/dashboard/x/../${rest}`,
    `/dashboard/./${rest}`,
    `/dashboard/%61pi/${rest.slice("api/".length)}`,
    `/dashboard\\${rest}`,
    `/v1/../dashboard/${rest}`,
    `http://internal.invalid${route}`,
  ];
}

/** One HTTP/2 (prior knowledge, cleartext) request. */
function h2Request(
  port: number,
  method: string,
  target: string,
  headers: Record<string, string> = {}
): Promise<{ status: number; body: string }> {
  return new Promise((resolve) => {
    const session = http2.connect(`http://127.0.0.1:${port}`);
    let settled = false;
    const done = (status: number, body: string) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      session.destroy();
      resolve({ status, body });
    };
    const timer = setTimeout(() => done(0, ""), 5_000);
    session.on("error", () => done(0, ""));
    const stream = session.request({ ":method": method, ":path": target, ...headers });
    let status = 0;
    let body = "";
    stream.on("response", (h) => {
      status = Number(h[":status"]);
    });
    stream.on("data", (d: Buffer) => {
      body += d.toString();
    });
    stream.on("end", () => done(status, body));
    stream.on("error", () => done(status, body));
    stream.end();
  });
}

describe("the dashboard gives nothing away without its password", { skip: !pgAvailable }, () => {
  /** The dashboard's password. Its API takes it as a bearer token or as `?secret=`. */
  const secret = `Dk_${randomBytes(12).toString("base64url")}-Wq7`;
  const bearer = { Authorization: `Bearer ${secret}` };
  /** The secret that clients sync with. */
  const syncSecret = `Sy_${randomBytes(12).toString("base64url")}-Zt4`;
  const syncBearer = { Authorization: `Bearer ${syncSecret}` };
  let admin: PostgresWireClient;
  let fx: Fixture;
  let server: TargetServer;
  /** A shape that exists throughout; refused requests must leave it alone. */
  let handle = "";
  let apiRoutes: string[] = [];
  let transcript = "";
  /** Requests that made the server fail (5xx) rather than refuse or answer. */
  const serverErrors = new Findings();

  /** What an operator's view would reveal: the fixture's tables, process and storage details. */
  function operatorData(raw: string): string | null {
    if (raw.includes(fx.tag)) return "a synced table's name";
    if (raw.includes(handle)) return "a shape handle";
    if (/"rssBytes"|"slotName"|"server_version"|"lastAppliedLsn"|shapes\.sqlite/.test(raw)) return "server internals";
    return findLeak(raw, null);
  }

  async function send(target: string, method = "GET", headers: Record<string, string> = {}): Promise<HttpResult> {
    const res = await request(server.port, target, { method, headers, timeoutMs: 5_000 });
    // The script and stylesheet are static text that names the API's fields; they are checked on their own.
    if (!/^\/dashboard\/app\.(js|css)/.test(target)) transcript += `${res.raw}\n`;
    return res;
  }

  async function shapeStillServed(): Promise<boolean> {
    const res = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: syncBearer });
    return res.status === 200 && res.headers["electric-handle"] === handle;
  }

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    server = await TargetServer.start({
      env: { SLIPSTREAM_SECRET: syncSecret },
      settings: { dashboard: { enabled: true, password: secret } },
    });
    const created = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: syncBearer });
    assert.equal(created.status, 200, created.body);
    handle = created.headers["electric-handle"]!;
    assert.ok(handle);
    apiRoutes = [
      "/dashboard/api/stats",
      "/dashboard/api/postgres",
      `/dashboard/api/shapes/${handle}`,
      `/dashboard/api/shapes/${handle}/compact`,
    ];
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin);
      await fx.drop(admin);
      await admin.close().catch(() => {});
    }
  });

  it("shows the operator's view to a caller with the password, as a bearer token or a query parameter (control)", async () => {
    for (const res of [
      await send("/dashboard/api/stats", "GET", bearer),
      await send(`/dashboard/api/stats?${qs({ secret })}`),
    ]) {
      assert.equal(res.status, 200, res.body);
      const stats = JSON.parse(res.body) as { shapes: { rows: Array<{ handle: string; table: string }> } };
      const row = stats.shapes.rows.find((r) => r.handle === handle);
      assert.ok(row, "the shape is not listed");
      assert.ok(row.table.includes(fx.items));
      assert.notEqual(operatorData(res.raw), null, "the oracle did not recognise the operator's view");
    }
    const pg = await send("/dashboard/api/postgres?refresh=1", "GET", bearer);
    assert.equal(pg.status, 200, pg.body);
    assert.notEqual(operatorData(pg.raw), null);
  });

  it("serves a public page that holds no data and cannot be framed, cached or made to run foreign script", async () => {
    for (const target of ["/dashboard", "/dashboard/", "/dashboard/app.js", "/dashboard/app.css"]) {
      for (const credential of [{}, bearer]) {
        const res = await send(target, "GET", credential);
        assert.equal(res.status, 200, `${target} -> ${res.status}`);
        assert.ok(!res.raw.includes(fx.tag) && !res.raw.includes(handle), `${target} holds data`);
        // Not `findLeak`: the script is static text that holds common words a test database's password may equal.
        assert.ok(!/postgres(ql)?:\/\/[^\s"'`]*@|ROWORG|DOCOWNER|CANARY|HIDDENCOL/.test(res.raw), `${target} holds data`);
        assert.ok(!res.raw.includes(secret), `${target} repeats the secret`);
        assert.equal(res.headers["cache-control"], "no-store", `${target} may be cached`);
        assert.equal(res.headers["x-content-type-options"], "nosniff", target);
        assert.equal(res.headers["access-control-allow-origin"], undefined, `${target} is readable from other origins`);
      }
    }
    const page = await send("/dashboard");
    assert.match(page.headers["content-type"] ?? "", /^text\/html/);
    assert.equal(page.headers["x-frame-options"], "DENY");
    assert.equal(page.headers["referrer-policy"], "no-referrer", "a secret typed into the address bar would travel in Referer");
    const csp = page.headers["content-security-policy"] ?? "";
    const directive = (name: string) =>
      csp
        .split(";")
        .map((d) => d.trim())
        .find((d) => d.startsWith(`${name} `))
        ?.slice(name.length + 1) ?? null;
    assert.equal(directive("default-src"), "'none'", csp);
    assert.equal(directive("script-src"), "'self'", csp);
    assert.equal(directive("connect-src"), "'self'", csp);
    assert.equal(directive("frame-ancestors"), "'none'", csp);
    assert.equal(directive("base-uri"), "'none'", csp);
    assert.equal(directive("form-action"), "'none'", csp);
    assert.ok(!/unsafe-inline|unsafe-eval|\*|https?:/.test(csp), `the policy has an opening: ${csp}`);
    // Nothing a caller sends is copied into the page.
    const marker = `zq${randomBytes(6).toString("hex")}`;
    const echoed = await send(`/dashboard?x=${marker}&secret=${marker}#${marker}`, "GET", {
      Referer: `https://${marker}.example/`,
      "User-Agent": marker,
      "X-Forwarded-Host": `${marker}.example`,
      "X-Forwarded-Prefix": `/${marker}`,
    });
    assert.equal(echoed.status, 200);
    assert.ok(!echoed.raw.includes(marker), "the page repeats request input");
    assert.equal(echoed.body, page.body, "the page differs by request");
    // The page only reads; no other method does anything.
    for (const method of ["POST", "PUT", "PATCH", "DELETE"]) {
      const res = await send("/dashboard", method, bearer);
      assert.equal(res.status, 405, `${method} /dashboard -> ${res.status}`);
    }
  });

  it("keeps the two credentials apart: the sync secret does not open the dashboard and the password does not sync", async () => {
    for (const route of apiRoutes) {
      for (const method of ["GET", "POST", "DELETE"]) {
        for (const res of [
          await send(route, method, syncBearer),
          await send(`${route}?${qs({ secret: syncSecret })}`, method),
        ]) {
          assert.equal(res.status, 401, `${method} ${route} with the sync secret -> ${res.status} ${brief(res.body)}`);
          assert.equal(operatorData(res.raw), null, `${method} ${route} gave away the operator's view`);
        }
      }
    }
    assert.ok(await shapeStillServed(), "the sync secret deleted a shape through the dashboard");
    for (const target of [
      `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`,
      `/v1/query?${qs({ sql: `select id from "${fx.items}"`, offset: "-1" })}`,
    ]) {
      for (const res of [
        await request(server.port, target, { headers: bearer }),
        await request(server.port, `${target}&${qs({ secret })}`),
      ]) {
        assert.equal(res.status, 401, `${target} with the dashboard password -> ${res.status} ${brief(res.body)}`);
        assert.equal(findLeak(res.raw, null), null, "the dashboard password read rows");
      }
    }
    const del = await request(server.port, `/v1/shape?${qs({ table: fx.items, handle })}`, { method: "DELETE", headers: bearer });
    assert.equal(del.status, 401, `DELETE /v1/shape with the dashboard password -> ${del.status}`);
    assert.ok(await shapeStillServed(), "the dashboard password deleted a shape through the sync API");
  });

  it("answers nothing on any API route without the exact password: every spelling, method and near-miss credential", async (t) => {
    const findings = new Findings();
    let sent = 0;
    for (const route of apiRoutes) {
      for (const target of spellings(route)) {
        for (const method of HTTP_METHODS) {
          for (const credential of wrongCredentials(secret)) {
            const query = credential.query ? `?${qs(credential.query)}` : "";
            const res = await send(`${target}${query}`, method, credential.headers);
            sent++;
            const label = `${method} ${target} with ${credential.name}`;
            const leak = operatorData(res.raw);
            if (leak) findings.add(`${label}\n     gave away ${leak}: ${brief(res.body)}`);
            else if (res.status >= 200 && res.status < 300) {
              findings.add(`${label}\n     was accepted with ${res.status}: ${brief(res.body)}`);
            } else if (res.status === 0) {
              findings.add(`${label}\n     got no answer`);
            } else if (res.status >= 500) {
              serverErrors.add(`${label}\n     got ${res.status}: ${brief(res.body)}`);
            }
          }
        }
      }
    }
    t.diagnostic(`${sent} requests`);
    findings.assertNone("dashboard API requests without the secret were not turned away cleanly");
    assert.ok(server.alive(), "the server ended");
    assert.ok(await shapeStillServed(), "a request without the secret deleted the shape");
  });

  it("applies the same rule over HTTP/2", async () => {
    const control = await h2Request(server.port, "GET", "/dashboard/api/stats", { authorization: `Bearer ${secret}` });
    assert.equal(control.status, 200, control.body);
    const findings = new Findings();
    for (const route of apiRoutes) {
      for (const method of ["GET", "POST", "DELETE", "HEAD"]) {
        for (const credential of wrongCredentials(secret)) {
          const headers: Record<string, string> = {};
          for (const [name, value] of Object.entries(credential.headers ?? {})) headers[name.toLowerCase()] = value;
          const query = credential.query ? `?${qs(credential.query)}` : "";
          const res = await h2Request(server.port, method, `${route}${query}`, headers);
          transcript += `${res.body}\n`;
          const leak = operatorData(res.body);
          if (leak || (res.status >= 200 && res.status < 300) || res.status >= 500 || res.status === 0) {
            findings.add(`h2 ${method} ${route} with ${credential.name}\n     ${res.status} ${leak ?? ""} ${brief(res.body)}`);
          }
        }
      }
    }
    findings.assertNone("HTTP/2 requests without the secret were not turned away cleanly");
    assert.ok(await shapeStillServed(), "a request without the secret deleted the shape");
  });

  it("is not fooled by repeated, split or smuggled credentials", async () => {
    const findings = new Findings();
    const target = "/dashboard/api/stats";
    const raws: Array<[string, string]> = [
      ["a wrong secret followed by the right one", `GET ${target}?secret=wrong&secret=${secret} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`],
      [
        "a wrong Authorization header followed by a right one",
        `GET ${target} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Bearer wrong\r\nAuthorization: Bearer ${secret}\r\n\r\n`,
      ],
      ["a wrong bearer token with the right secret in the query", `GET ${target}?secret=${secret} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Bearer wrong\r\n\r\n`],
      ["the secret in the URL fragment", `GET ${target}#secret=${secret} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`],
      ["the secret in the Host header", `GET ${target} HTTP/1.1\r\nHost: x?secret=${secret}\r\nConnection: close\r\n\r\n`],
      ["the secret percent-encoded twice", `GET ${target}?secret=${encodeURIComponent(encodeURIComponent(secret))}%2520 HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`],
      ["a header line folded into the request line", `GET ${target} HTTP/1.1\r\n Authorization: Bearer ${secret}\r\nHost: x\r\nConnection: close\r\n\r\n`],
      [
        "a second request smuggled behind Content-Length and Transfer-Encoding",
        `POST ${target} HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\nGET ${target}?secret=${secret} HTTP/1.1\r\nHost: x\r\nX-Ignore: `,
      ],
      ["HTTP/1.0 without a Host header", `GET ${target} HTTP/1.0\r\n\r\n`],
      ["HTTP/0.9", `GET ${target}\r\n`],
    ];
    for (const [label, payload] of raws) {
      const res = await rawRequest(server.port, payload, 3_000);
      transcript += `${res.raw}\n`;
      const leak = operatorData(res.raw);
      if (leak) findings.add(`${label}\n     gave away ${leak}`);
      else if (res.status >= 200 && res.status < 300) findings.add(`${label}\n     was accepted with ${res.status}`);
    }
    findings.assertNone("malformed credentials were accepted");
  });

  it("changes nothing on a GET, so a link or an image tag cannot compact or delete a shape", async () => {
    for (const route of [`/dashboard/api/shapes/${handle}`, `/dashboard/api/shapes/${handle}/compact`]) {
      for (const method of ["GET", "HEAD"]) {
        const res = await send(`${route}?${qs({ secret })}`, method, bearer);
        assert.equal(res.status, 405, `${method} ${route} -> ${res.status} ${brief(res.body)}`);
      }
    }
    assert.ok(await shapeStillServed(), "a GET deleted the shape");
  });

  it("keeps its answers out of caches and away from pages on other origins", async () => {
    const answers = [
      await send("/dashboard/api/stats", "GET", bearer),
      await send("/dashboard/api/postgres", "GET", bearer),
      await send("/dashboard/api/stats"),
      await send("/dashboard/api/nothing-here", "GET", bearer),
      await send("/dashboard/api/stats", "GET", { ...bearer, Origin: "https://evil.example" }),
    ];
    for (const res of answers) {
      assert.equal(res.headers["cache-control"], "no-store", `status ${res.status} may be cached`);
      assert.match(res.headers["content-type"] ?? "", /^application\/json/);
      assert.equal(res.headers["access-control-allow-origin"], undefined, "another origin may read the answer");
      assert.equal(res.headers["access-control-allow-credentials"], undefined);
    }
  });

  it(
    "answers a bad request on a dashboard path with a 4xx, never a 5xx",
    async () => {
      const raws: Array<[string, string]> = [
        ["a malformed Host header on the page", `GET /dashboard HTTP/1.1\r\nHost: [\r\nConnection: close\r\n\r\n`],
        ["a Host header with a space on the API", `GET /dashboard/api/stats HTTP/1.1\r\nHost: a b\r\nConnection: close\r\n\r\n`],
        ["TRACE on the page", `TRACE /dashboard HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`],
        [
          "a malformed percent-escape in a handle, with the secret",
          `DELETE /dashboard/api/shapes/%E0%A4%A HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer ${secret}\r\nConnection: close\r\n\r\n`,
        ],
        [
          "an over-long handle, with the secret",
          `DELETE /dashboard/api/shapes/${"a".repeat(6000)} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer ${secret}\r\nConnection: close\r\n\r\n`,
        ],
      ];
      for (const [label, payload] of raws) {
        const res = await rawRequest(server.port, payload, 3_000);
        transcript += `${res.raw}\n`;
        if (res.status >= 500 || res.status === 0) serverErrors.add(`${label}\n     got ${res.status}: ${brief(res.body)}`);
      }
      assert.ok(server.alive(), "the server ended");
      serverErrors.assertNone("requests on dashboard paths produced a server error");
    }
  );

  it("never repeats a credential, the database password or a stack trace, in an answer or in the log", async () => {
    await send(`/dashboard/api/stats?${qs({ secret })}`);
    await send(`/dashboard/api/postgres?${qs({ secret, refresh: "1" })}`);
    await send(`/dashboard/api/shapes/${encodeURIComponent(secret)}?${qs({ secret })}`, "DELETE");
    assert.ok(!transcript.includes(secret), "an answer repeated the dashboard password");
    assert.ok(!transcript.includes(syncSecret), "an answer repeated the sync secret");
    assert.equal(findServerSecret(transcript.replace(/"server_version":"[^"]*"/g, "")), null);
    await sleep(200);
    const logs = server.logs();
    assert.ok(!logs.includes(secret), "the log holds the dashboard password");
    assert.ok(!logs.includes(syncSecret), "the log holds the sync secret");
    assert.equal(findServerSecret(logs), null);
  });

  it("compacts and deletes for a caller with the password, and only the named shape (control)", async () => {
    const other = await request(server.port, `/v1/shape?${qs({ table: fx.pub, offset: "-1" })}`, { headers: syncBearer });
    assert.equal(other.status, 200, other.body);
    const otherHandle = other.headers["electric-handle"]!;
    const missing = await send("/dashboard/api/shapes/no-such-handle", "DELETE", bearer);
    assert.equal(missing.status, 404, missing.body);
    const compacted = await send(`/dashboard/api/shapes/${handle}/compact`, "POST", bearer);
    assert.equal(compacted.status, 200, compacted.body);
    assert.ok(await shapeStillServed(), "compaction changed the handle");
    const deleted = await send(`/dashboard/api/shapes/${handle}`, "DELETE", bearer);
    assert.equal(deleted.status, 200, deleted.body);
    const again = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: syncBearer });
    assert.equal(again.status, 200, again.body);
    assert.notEqual(again.headers["electric-handle"], handle, "the deleted shape is still served under its handle");
    const kept = await request(server.port, `/v1/shape?${qs({ table: fx.pub, offset: "-1" })}`, { headers: syncBearer });
    assert.equal(kept.headers["electric-handle"], otherHandle, "another shape was deleted too");
  });
});

describe("the dashboard is there only where the configuration asks for it", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let fx: Fixture;
  let dir: string;
  const servers: TargetServer[] = [];
  const password = `Dp_${randomBytes(12).toString("base64url")}-Xr2`;
  const withPassword = { Authorization: `Bearer ${password}` };
  const syncSecret = `Sy_${randomBytes(12).toString("base64url")}`;

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-sec-dash-"));
  });

  after(async () => {
    for (const server of servers) {
      await server.stop();
      if (admin) await server.dropReplicationObjects(admin);
    }
    if (admin) {
      await fx.drop(admin);
      await admin.close().catch(() => {});
    }
    fs.rmSync(dir, { recursive: true, force: true });
  });

  /** Starts a server, or returns the refusal when it does not accept the configuration. */
  async function start(opts: { env: Record<string, string>; settings?: FileSettings }): Promise<TargetServer | StartupFailure> {
    try {
      const server = await TargetServer.start(opts);
      servers.push(server);
      return server;
    } catch (err) {
      if (err instanceof StartupFailure) return err;
      throw err;
    }
  }

  /** A tenant's shape, and what a caller can do to it through the dashboard. */
  async function probe(server: TargetServer, headers: Record<string, string>, base = "/dashboard") {
    const created = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: asUser(1) });
    assert.equal(created.status, 200, created.body);
    const handle = created.headers["electric-handle"]!;
    const stats = await request(server.port, `${base}/api/stats`, { headers });
    const pg = await request(server.port, `${base}/api/postgres`, { headers });
    const compact = await request(server.port, `${base}/api/shapes/${handle}/compact`, { method: "POST", headers });
    const del = await request(server.port, `${base}/api/shapes/${handle}`, { method: "DELETE", headers });
    const after = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: asUser(1) });
    return { handle, stats, pg, compact, del, stillServed: after.headers["electric-handle"] === handle };
  }

  /** No page, no script, no API under `base`, whatever the caller sends. */
  async function assertNothingAt(server: TargetServer, base: string, credentials: Array<Record<string, string>>) {
    for (const headers of credentials) {
      for (const target of [base, `${base}/`, `${base}/app.js`, `${base}/app.css`, `${base}/api/stats`, `${base}/api/postgres`]) {
        const res = await request(server.port, target, { headers });
        assert.ok(res.status === 404 || res.status === 401, `${target} -> ${res.status} ${brief(res.body)}`);
        assert.ok(!res.raw.includes(fx.tag) && !/"rssBytes"|<html/i.test(res.raw), `${target} answered with content`);
      }
    }
  }

  it("is off with a policy file alone: no page, no API", async () => {
    const server = await start({ env: { SLIPSTREAM_CONFIG: fx.writeAuthFile(dir) } });
    assert.ok(server instanceof TargetServer, "the server did not start with a policy file alone");
    await assertNothingAt(server, "/dashboard", [{}, asUser(1)]);
    for (const headers of [{}, asUser(1)]) {
      const { del, compact, stillServed } = await probe(server, headers);
      assert.ok(del.status === 404 || del.status === 401, `DELETE -> ${del.status}`);
      assert.ok(compact.status === 404 || compact.status === 401, `compact -> ${compact.status}`);
      assert.ok(stillServed, "a shape was deleted through a dashboard that is off");
    }
  });

  it("is off with the shared secret alone, and with a setting that holds a password but does not enable it", async () => {
    const withSecret = { Authorization: `Bearer ${syncSecret}` };
    for (const settings of [undefined, { dashboard: { password } }, { dashboard: { enabled: false, password } }]) {
      const server = await start({ env: { SLIPSTREAM_SECRET: syncSecret }, settings });
      assert.ok(server instanceof TargetServer, `the server did not start with ${JSON.stringify(settings)}`);
      await assertNothingAt(server, "/dashboard", [{}, withSecret, withPassword]);
      const res = await request(server.port, `/dashboard/api/stats?${qs({ secret: syncSecret })}`);
      assert.ok(res.status === 404 || res.status === 401, `the sync secret as a parameter -> ${res.status}`);
    }
  });

  describe("beside a policy file", () => {
    let server: TargetServer;

    before(async () => {
      const started = await start({ env: { SLIPSTREAM_CONFIG: fx.writeAuthFile(dir, { dashboard: { enabled: true, password } }) } });
      assert.ok(started instanceof TargetServer, "the server did not start with a policy file that enables the dashboard");
      server = started;
    });

    for (const [who, headers] of [
      ["a caller who is not signed in", {}],
      ["a signed-in user of the shape's own organisation", asUser(1)],
      ["a signed-in user of another organisation", asUser(2)],
    ] as const) {
      it(`does not show the operator's view to ${who}`, async () => {
        const { stats, pg } = await probe(server, headers);
        for (const res of [stats, pg]) {
          assert.equal(res.status, 401, `answered ${res.status}: ${brief(res.body)}`);
          assert.ok(!res.raw.includes(fx.tag) && !/"rssBytes"|"server_version"|shapes\.sqlite/.test(res.raw), brief(res.body));
        }
      });

      it(`does not let ${who} compact or delete a shape`, async () => {
        const { compact, del, stillServed } = await probe(server, headers);
        assert.equal(compact.status, 401, `compact answered ${compact.status}`);
        assert.equal(del.status, 401, `DELETE answered ${del.status}: ${brief(del.body)}`);
        assert.ok(stillServed, "the shape was deleted");
      });
    }

    it("shows it to a caller with the password, who gains nothing on the sync API by it (control)", async () => {
      const { stats, del } = await probe(server, withPassword);
      assert.equal(stats.status, 200, stats.body);
      assert.ok(stats.raw.includes(fx.items), "the operator's view does not list the shape");
      assert.equal(del.status, 200, del.body);
      // The password is no identity for the policy: rows still need a signed-in user.
      const rows = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: withPassword });
      assert.ok(rows.status === 401 || rows.status === 403, `the dashboard password alone read a policy table: ${rows.status}`);
      const others = await request(server.port, `/v1/shape?${qs({ table: fx.secrets, offset: "-1" })}`, { headers: { ...asUser(1), ...withPassword } });
      assert.ok(others.status >= 400 && others.status < 500, `the dashboard password opened a table outside the policy: ${others.status}`);
      assert.equal(findLeak(others.raw, 1), null);
    });
  });

  it("moved to another path, it leaves nothing at the usual one and keeps the same rules", async () => {
    const server = await start({ env: { SLIPSTREAM_SECRET: syncSecret }, settings: { dashboard: { enabled: true, password, path: "/ops/panel" } } });
    assert.ok(server instanceof TargetServer, "the server did not start with dashboard.path");
    await assertNothingAt(server, "/dashboard", [{}, withPassword]);
    const page = await request(server.port, "/ops/panel");
    assert.equal(page.status, 200, page.body);
    assert.match(page.headers["content-type"] ?? "", /^text\/html/);
    assert.equal(page.headers["x-frame-options"], "DENY");
    assert.match(page.headers["content-security-policy"] ?? "", /frame-ancestors 'none'/);
    // The page's script and stylesheet load from the path the page is on.
    const assets = [...page.body.matchAll(/(?:src|href)="([^"]+)"/g)].map((m) => m[1]!).filter((ref) => !ref.startsWith("data:"));
    assert.ok(assets.length >= 2, `the page names ${assets.length} files`);
    for (const asset of assets) {
      const res = await request(server.port, new URL(asset, `http://127.0.0.1:${server.port}/ops/panel`).pathname);
      assert.equal(res.status, 200, `${asset} -> ${res.status}`);
    }
    assert.equal((await request(server.port, "/ops/panel/api/stats")).status, 401);
    assert.equal((await request(server.port, "/ops/panel/api/stats", { headers: { Authorization: `Bearer ${syncSecret}` } })).status, 401);
    assert.equal((await request(server.port, "/ops/panel/api/stats", { headers: withPassword })).status, 200);
    // The sync API is where it was.
    for (const target of ["/ops/api/stats", "/ops", "/ops/panel/v1/shape"]) {
      const res = await request(server.port, target, { headers: withPassword });
      assert.equal(res.status, 404, `${target} -> ${res.status}`);
    }
    assert.equal((await request(server.port, "/v1/health")).status, 200);
  });

  it("refuses to start with a dashboard setting that is incomplete, misspelt or of the wrong kind", async () => {
    const settings: Array<[string, unknown]> = [
      ["enabled without a password", { enabled: true }],
      ["an empty password", { enabled: true, password: "" }],
      ["a password of spaces", { enabled: true, password: "   " }],
      ["a password with a space at the end", { enabled: true, password: `${password} ` }],
      ["a password with a line break", { enabled: true, password: `${password}\nx` }],
      ["a password outside ASCII", { enabled: true, password: "pässwörd-pässwörd" }],
      ["a password that is not a string", { enabled: true, password: 12345678 }],
      ["`enabled` as the string \"false\"", { enabled: "false", password }],
      ["`enabled` as the string \"off\"", { enabled: "off", password }],
      ["`enabled` as a number", { enabled: 1, password }],
      ["a misspelt key", { enable: true, password }],
      ["the sync API's path", { enabled: true, password, path: "/v1/shape/../x" }],
      ["a path without a leading slash", { enabled: true, password, path: "ops" }],
      ["a path that ends in a slash", { enabled: true, password, path: "/ops/" }],
      ["a path with a query", { enabled: true, password, path: "/ops?x=1" }],
      ["the setting as `true`", true],
      ["the setting as a password string", password],
    ];
    const findings = new Findings();
    for (const [name, dashboard] of settings) {
      const started = await start({ env: { SLIPSTREAM_SECRET: syncSecret }, settings: { dashboard } as FileSettings });
      if (started instanceof TargetServer) {
        const page = await request(started.port, "/dashboard");
        const api = await request(started.port, "/dashboard/api/stats");
        findings.add(`${name}: the server started (page ${page.status}, API without a credential ${api.status})`);
      } else if (!/dashboard/i.test(started.message)) {
        findings.add(`${name}: the refusal does not name the setting: ${brief(started.message, 200)}`);
      } else if (started.logs.includes(password) || started.logs.includes(syncSecret)) {
        findings.add(`${name}: the refusal repeats a credential`);
      }
    }
    findings.assertNone("dashboard settings that were not refused at startup");
  });
});
