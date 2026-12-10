/**
 * A shared secret guards every data route.
 *
 * The server runs with `ELECTRIC_SECRET` and no policy file, the documented setup behind
 * a trusted backend. A caller without the exact secret must get no data from any route,
 * by any method, over HTTP/1.1 or HTTP/2, however the request is spelled.
 */

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import http2 from "node:http2";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { HTTP_METHODS, routeVariants, wrongCredentials } from "./corpus.ts";
import { findLeak, findServerSecret, Fixture } from "./fixtures.ts";
import {
  brief,
  Findings,
  knownGap,
  messagesOf,
  openAdmin,
  qs,
  rawRequest,
  request,
  TargetServer,
  type HttpResult,
} from "./harness.ts";

const pgAvailable = await probeLivePostgres();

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

describe("a shared secret guards every data route", { skip: !pgAvailable }, () => {
  // Mixed case and punctuation, so that case folding or trimming on the server would show.
  const secret = `Sk_${randomBytes(12).toString("base64url")}-Zq9`;
  let admin: PostgresWireClient;
  let fx: Fixture;
  let server: TargetServer;
  /** Every response seen in this file, to check at the end that none carried the secret. */
  let transcript = "";
  /** Unauthenticated requests that made the server fail (5xx) rather than refuse. */
  const serverErrors = new Findings();

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    server = await TargetServer.start({ env: { ELECTRIC_SECRET: secret } });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin);
      await fx.drop(admin);
      await admin.close().catch(() => {});
    }
  });

  /** A request that would return the fixture's rows if it were authorised. */
  function dataQuery(extra: Record<string, string> = {}): string {
    return qs({ table: fx.items, offset: "-1", sql: `select * from ${fx.items}`, ...extra });
  }

  async function send(target: string, method = "GET", headers: Record<string, string> = {}): Promise<HttpResult> {
    const body = method === "POST" ? JSON.stringify({ sql: `select * from ${fx.items}` }) : undefined;
    const res = await request(server.port, target, {
      method,
      headers: body ? { ...headers, "content-type": "application/json" } : headers,
      body,
      timeoutMs: 5_000,
    });
    transcript += `${res.raw}\n`;
    return res;
  }

  it("serves data to a caller with the secret, as a query parameter or a bearer token (control)", async () => {
    for (const route of ["/v1/shape", "/v1/query"]) {
      const byQuery = await send(`${route}?${dataQuery({ secret })}`);
      assert.equal(byQuery.status, 200, byQuery.body);
      assert.ok(messagesOf(byQuery).some((m) => m.value), "no rows came back");
      assert.notEqual(findLeak(byQuery.raw, null), null, "the oracle did not recognise the fixture's rows");
      const byHeader = await request(server.port, `${route}?${dataQuery()}`, {
        headers: { Authorization: `Bearer ${secret}` },
      });
      assert.equal(byHeader.status, 200, byHeader.body);
    }
  });

  it("serves nothing without the exact secret: every route spelling, method and near-miss credential", async (t) => {
    const findings = new Findings();
    let sent = 0;
    for (const route of ["/v1/shape", "/v1/query"] as const) {
      for (const path of routeVariants(route)) {
        for (const method of HTTP_METHODS) {
          for (const credential of wrongCredentials(secret)) {
            const res = await send(`${path}?${dataQuery(credential.query)}`, method, credential.headers);
            sent++;
            const label = `${method} ${path} with ${credential.name}`;
            const leak = findLeak(res.raw, null);
            if (leak) findings.add(`${label}\n     leaked ${leak}: ${brief(res.body)}`);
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
    findings.assertNone("requests without the secret were not turned away cleanly");
  });

  it(
    "refuses an unauthenticated request with a 4xx, never a 5xx",
    knownGap("TRACE /v1/query answers 500 with an internal error message instead of 405 (#72)"),
    () => {
      serverErrors.assertNone("unauthenticated requests produced a server error");
    }
  );

  it("is not fooled by repeated, split or smuggled credentials", async () => {
    const findings = new Findings();
    const base = `/v1/shape?${dataQuery()}`;
    const raws: Array<[string, string]> = [
      ["a wrong secret followed by the right one", `GET ${base}&secret=wrong&secret=${secret} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`],
      [
        "a wrong Authorization header followed by a right one",
        `GET ${base} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nAuthorization: Bearer wrong\r\nAuthorization: Bearer ${secret}\r\n\r\n`,
      ],
      ["the secret in the URL fragment", `GET ${base}#secret=${secret} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`],
      ["the secret in the Host header", `GET ${base} HTTP/1.1\r\nHost: x?secret=${secret}\r\nConnection: close\r\n\r\n`],
      ["the secret percent-encoded twice", `GET ${base}&secret=${encodeURIComponent(encodeURIComponent(secret))}%2520 HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`],
      ["a lowercase `bearer` scheme with a wrong token", `GET ${base} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nauthorization: bearer wrong\r\n\r\n`],
      [
        "a second request smuggled behind Content-Length and Transfer-Encoding",
        `POST ${base} HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\nGET ${base}&secret=${secret} HTTP/1.1\r\nHost: x\r\nX-Ignore: `,
      ],
      ["a header line folded into the request line", `GET ${base} HTTP/1.1\r\n Authorization: Bearer ${secret}\r\nHost: x\r\nConnection: close\r\n\r\n`],
      ["bare line feeds", `GET ${base} HTTP/1.1\nHost: x\nAuthorization: Bearer wrong\n\n`],
      ["HTTP/1.0 without a Host header", `GET ${base} HTTP/1.0\r\n\r\n`],
      ["HTTP/0.9", `GET ${base}\r\n`],
    ];
    for (const [label, payload] of raws) {
      const res = await rawRequest(server.port, payload, 3_000);
      transcript += `${res.raw}\n`;
      const leak = findLeak(res.raw, null);
      if (leak) findings.add(`${label}\n     leaked ${leak}`);
      else if (res.status >= 200 && res.status < 300) findings.add(`${label}\n     was accepted with ${res.status}`);
    }
    findings.assertNone("malformed credentials were accepted");
  });

  it("applies the same rule over HTTP/2", async () => {
    const control = await h2Request(server.port, "GET", `/v1/shape?${dataQuery({ secret })}`);
    assert.equal(control.status, 200, control.body);
    const findings = new Findings();
    for (const route of ["/v1/shape", "/v1/query"] as const) {
      for (const method of ["GET", "POST", "DELETE", "HEAD"]) {
        for (const credential of wrongCredentials(secret)) {
          const headers: Record<string, string> = {};
          for (const [name, value] of Object.entries(credential.headers ?? {})) headers[name.toLowerCase()] = value;
          const res = await h2Request(server.port, method, `${route}?${dataQuery(credential.query)}`, headers);
          transcript += `${res.body}\n`;
          const leak = findLeak(res.body, null);
          if (leak || (res.status >= 200 && res.status < 300) || res.status >= 500 || res.status === 0) {
            findings.add(`h2 ${method} ${route} with ${credential.name}\n     ${res.status} ${leak ?? ""} ${brief(res.body)}`);
          }
        }
      }
    }
    findings.assertNone("HTTP/2 requests without the secret were not turned away cleanly");
  });

  it("tells an anonymous caller nothing through /v1/health, OPTIONS or unknown paths", async () => {
    const health = await send("/v1/health");
    assert.equal(health.status, 200);
    assert.deepEqual(JSON.parse(health.body), { status: "active" });
    for (const target of ["/v1/shape", "/v1/query", "/", "/dashboard", "/metrics", "/v1/shapes", "/v1/admin", "/.env", "/v1/health/../shape"]) {
      const options = await send(`${target}?${dataQuery()}`, "OPTIONS");
      assert.ok(options.status === 204 || options.status === 404 || options.status === 401, `OPTIONS ${target} -> ${options.status}`);
      assert.equal(options.body, "", `OPTIONS ${target} returned a body`);
      const got = await send(`${target}?${dataQuery()}`);
      assert.ok(got.status === 401 || got.status === 404, `GET ${target} -> ${got.status} ${brief(got.body)}`);
      assert.equal(findLeak(got.raw, null), null);
    }
  });

  it("cannot be made to delete a shape without the secret", async () => {
    const created = await send(`/v1/shape?${dataQuery({ secret })}`);
    const handle = created.headers["electric-handle"]!;
    assert.ok(handle);
    for (const credential of wrongCredentials(secret)) {
      const res = await send(`/v1/shape?${qs({ table: fx.items, handle, ...credential.query })}`, "DELETE", credential.headers);
      assert.equal(res.status, 401, `DELETE with ${credential.name} -> ${res.status}`);
    }
    const again = await send(`/v1/shape?${dataQuery({ secret })}`);
    assert.equal(again.headers["electric-handle"], handle, "the shape was deleted by a caller without the secret");
  });

  it(
    "does not let a shared cache replay a bearer-authorised response to other callers",
    knownGap("a response authorised by `Authorization: Bearer` is sent with `cache-control: public, s-maxage=...` and no `Vary: Authorization` (#73)"),
    async () => {
      const findings = new Findings();
      for (const target of [
        `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`,
        `/v1/shape?${qs({ table: fx.items, offset: "-1", subset__order_by: "id", subset__limit: "2" })}`,
        `/v1/query?${qs({ sql: `select * from ${fx.items}`, offset: "-1" })}`,
      ]) {
        const res = await request(server.port, target, { headers: { Authorization: `Bearer ${secret}` } });
        assert.equal(res.status, 200, res.body);
        const cacheControl = res.headers["cache-control"] ?? "";
        const varies = /\bauthorization\b/i.test(res.headers.vary ?? "");
        // RFC 9111 section 3.5: `public` and `s-maxage` are exactly what permit a shared cache
        // to store a response to a request that carried Authorization.
        if (/\bpublic\b|s-maxage/i.test(cacheControl) && !varies) {
          findings.add(`${target}\n     cache-control: ${cacheControl}; vary: ${res.headers.vary ?? "(none)"}`);
        }
      }
      findings.assertNone("bearer-authorised responses may be stored by a shared cache and served without the secret");
    }
  );

  it("never repeats the secret or a database credential in a response or a log line", () => {
    assert.ok(!transcript.includes(secret), "a response contained the secret");
    assert.equal(findServerSecret(transcript, [secret]), null);
    const logs = server.logs();
    assert.ok(!logs.includes(secret), "the server logged the secret");
    assert.equal(findServerSecret(logs, [secret]), null, "the server logged a credential or a stack trace");
  });
});

describe("the server refuses to start unprotected", { skip: !pgAvailable }, () => {
  const cases: Array<[string, Record<string, string>]> = [
    ["no secret, no policy file and no insecure flag", {}],
    ["an empty secret", { ELECTRIC_SECRET: "" }],
    ["a secret made of white space", { ELECTRIC_SECRET: "   " }],
    ["ELECTRIC_INSECURE set to something other than true", { ELECTRIC_INSECURE: "yes please" }],
    ["a policy file that does not exist", { ELECTRIC_AUTH: "/nonexistent/electric.auth.ts" }],
  ];
  for (const [name, env] of cases) {
    it(`exits instead of listening with ${name}`, async () => {
      let started: TargetServer | undefined;
      try {
        started = await TargetServer.start({ env });
      } catch (err) {
        assert.match(String(err), /exited during startup/);
        return;
      } finally {
        await started?.kill();
      }
      assert.fail("the server started and accepted connections");
    });
  }
});
