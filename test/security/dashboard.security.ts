/**
 * The built-in dashboard gives nothing to a caller without the server secret.
 *
 * The dashboard is on by default once `ELECTRIC_SECRET` is set. Its page (`/dashboard`) and
 * its script and stylesheet are public by design: they hold no data and ask for the secret.
 * Everything behind `/dashboard/api/` is an operator's view of the server: every table and
 * filter that clients sync, the storage path, the replication slot, the Postgres version,
 * and two buttons that change state (compact a shape, delete a shape).
 *
 * This file checks, from outside the process:
 * - the public page holds no data and keeps the headers that confine it,
 * - every API route refuses every wrong credential, method and path spelling,
 * - refused requests change nothing and answer with a 4xx,
 * - the API's answers never repeat the secret or the database password,
 * - with a policy file and no secret the dashboard is off unless asked for, and
 *   asking for it does not hand the operator's view to callers who are not signed in.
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
  knownGap,
  openAdmin,
  qs,
  rawRequest,
  request,
  sleep,
  StartupFailure,
  TargetServer,
  type HttpResult,
} from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const OPEN_GAP =
  "with a policy file and no shared secret, ELECTRIC_DASHBOARD=true serves the whole dashboard API (every shape's table and filter, storage path, Postgres version, compact and delete) to callers who are not signed in (#298)";
const SERVER_ERROR_GAP =
  "a malformed Host header or a TRACE request on a dashboard path answers 500 with an internal error message, as does a malformed percent-escape in a handle (#298)";
const SWITCH_GAP =
  "ELECTRIC_DASHBOARD reads only true/1/false/0: any other value, such as `off`, silently leaves the dashboard on (#298)";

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

describe("the dashboard gives nothing away without the server secret", { skip: !pgAvailable }, () => {
  const secret = `Dk_${randomBytes(12).toString("base64url")}-Wq7`;
  const bearer = { Authorization: `Bearer ${secret}` };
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
    const res = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: bearer });
    return res.status === 200 && res.headers["electric-handle"] === handle;
  }

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    server = await TargetServer.start({ env: { ELECTRIC_SECRET: secret } });
    const created = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: bearer });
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

  it("shows the operator's view to a caller with the secret, as a bearer token or a query parameter (control)", async () => {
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

  it("answers nothing on any API route without the exact secret: every spelling, method and near-miss credential", async (t) => {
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
    knownGap(SERVER_ERROR_GAP),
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

  it("never repeats the secret, the database password or a stack trace, in an answer or in the log", async () => {
    await send(`/dashboard/api/stats?${qs({ secret })}`);
    await send(`/dashboard/api/postgres?${qs({ secret, refresh: "1" })}`);
    await send(`/dashboard/api/shapes/${encodeURIComponent(secret)}?${qs({ secret })}`, "DELETE");
    assert.ok(!transcript.includes(secret), "an answer repeated the secret");
    assert.equal(findServerSecret(transcript.replace(/"server_version":"[^"]*"/g, "")), null);
    await sleep(200);
    const logs = server.logs();
    assert.ok(!logs.includes(secret), "the log holds the secret");
    assert.equal(findServerSecret(logs), null);
  });

  it("compacts and deletes for a caller with the secret, and only the named shape (control)", async () => {
    const other = await request(server.port, `/v1/shape?${qs({ table: fx.pub, offset: "-1" })}`, { headers: bearer });
    assert.equal(other.status, 200, other.body);
    const otherHandle = other.headers["electric-handle"]!;
    const missing = await send("/dashboard/api/shapes/no-such-handle", "DELETE", bearer);
    assert.equal(missing.status, 404, missing.body);
    const compacted = await send(`/dashboard/api/shapes/${handle}/compact`, "POST", bearer);
    assert.equal(compacted.status, 200, compacted.body);
    assert.ok(await shapeStillServed(), "compaction changed the handle");
    const deleted = await send(`/dashboard/api/shapes/${handle}`, "DELETE", bearer);
    assert.equal(deleted.status, 200, deleted.body);
    const again = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: bearer });
    assert.equal(again.status, 200, again.body);
    assert.notEqual(again.headers["electric-handle"], handle, "the deleted shape is still served under its handle");
    const kept = await request(server.port, `/v1/shape?${qs({ table: fx.pub, offset: "-1" })}`, { headers: bearer });
    assert.equal(kept.headers["electric-handle"], otherHandle, "another shape was deleted too");
  });
});

describe("the dashboard with a policy file and no shared secret", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let fx: Fixture;
  let dir: string;
  const servers: TargetServer[] = [];

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-sec-dash-"));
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

  /** Starts a server, or returns null when it refuses the configuration (which is a safe outcome). */
  async function start(env: Record<string, string>): Promise<TargetServer | null> {
    try {
      const server = await TargetServer.start({ env });
      servers.push(server);
      return server;
    } catch (err) {
      if (err instanceof StartupFailure) return null;
      throw err;
    }
  }

  /** A tenant's shape, and what a caller who is not that tenant can do to it through the dashboard. */
  async function probe(server: TargetServer, headers: Record<string, string>) {
    const created = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: asUser(1) });
    assert.equal(created.status, 200, created.body);
    const handle = created.headers["electric-handle"]!;
    const stats = await request(server.port, "/dashboard/api/stats", { headers });
    const pg = await request(server.port, "/dashboard/api/postgres", { headers });
    const compact = await request(server.port, `/dashboard/api/shapes/${handle}/compact`, { method: "POST", headers });
    const del = await request(server.port, `/dashboard/api/shapes/${handle}`, { method: "DELETE", headers });
    const after = await request(server.port, `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`, { headers: asUser(1) });
    return { handle, stats, pg, compact, del, stillServed: after.headers["electric-handle"] === handle };
  }

  it("is off by default: no page, no API", async () => {
    const server = await start({ ELECTRIC_AUTH: fx.writeAuthFile(dir) });
    assert.ok(server, "the server did not start with a policy file alone");
    for (const headers of [{}, asUser(1)]) {
      for (const target of ["/dashboard", "/dashboard/", "/dashboard/app.js", "/dashboard/api/stats", "/dashboard/api/postgres"]) {
        const res = await request(server.port, target, { headers });
        assert.ok(res.status === 404 || res.status === 401, `${target} -> ${res.status} ${brief(res.body)}`);
        assert.ok(!res.raw.includes(fx.tag) && !/"rssBytes"|<html/i.test(res.raw), `${target} answered with content`);
      }
      const { del, compact, stillServed } = await probe(server, headers);
      assert.ok(del.status === 404 || del.status === 401, `DELETE -> ${del.status}`);
      assert.ok(compact.status === 404 || compact.status === 401, `compact -> ${compact.status}`);
      assert.ok(stillServed, "a shape was deleted through a dashboard that is off");
    }
  });

  describe("when ELECTRIC_DASHBOARD=true asks for it", () => {
    let server: TargetServer | null = null;

    before(async () => {
      server = await start({ ELECTRIC_AUTH: fx.writeAuthFile(dir), ELECTRIC_DASHBOARD: "true" });
    });

    for (const [who, headers] of [
      ["a caller who is not signed in", {}],
      ["a signed-in user of another organisation", asUser(2)],
    ] as const) {
      it(`does not show the operator's view to ${who}`, knownGap(OPEN_GAP), async () => {
        if (!server) return; // refusing to start without a secret is a safe answer
        const { stats, pg } = await probe(server, headers);
        for (const res of [stats, pg]) {
          assert.ok(res.status >= 400 && res.status < 500, `answered ${res.status}: ${brief(res.body)}`);
          assert.ok(!res.raw.includes(fx.tag) && !/"rssBytes"|"server_version"|shapes\.sqlite/.test(res.raw), brief(res.body));
        }
      });

      it(`does not let ${who} compact or delete another organisation's shape`, knownGap(OPEN_GAP), async () => {
        if (!server) return;
        const { compact, del, stillServed } = await probe(server, headers);
        assert.ok(compact.status >= 400 && compact.status < 500, `compact answered ${compact.status}`);
        assert.ok(del.status >= 400 && del.status < 500, `DELETE answered ${del.status}: ${brief(del.body)}`);
        assert.ok(stillServed, "the shape was deleted");
      });
    }
  });

  it("does not stay on when the switch holds a value the server does not read", knownGap(SWITCH_GAP), async () => {
    const findings = new Findings();
    for (const value of ["off", "no"]) {
      const server = await start({ ELECTRIC_SECRET: `Dk_${randomBytes(12).toString("base64url")}`, ELECTRIC_DASHBOARD: value });
      if (!server) continue; // refusing the value at startup is a safe answer
      const page = await request(server.port, "/dashboard");
      if (page.status === 200) findings.add(`ELECTRIC_DASHBOARD=${value}\n     the dashboard page is served`);
    }
    findings.assertNone("the dashboard stayed on");
  });
});
