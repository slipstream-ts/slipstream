/**
 * Cache poisoning.
 *
 * A CDN stores an answer under its address (and the request headers the answer names in
 * `Vary`) and hands it to everyone who asks for that address. Anything else in a request
 * is "unkeyed": the cache does not look at it. If such a thing can change the answer, and
 * the changed answer is storable, one request from anyone replaces what every client of
 * that address is served: an error page instead of rows (a denial of service that costs
 * one request a minute), rows for the wrong caller, or a page that points somewhere else.
 *
 * This file sends every address a client uses with one unkeyed thing changed at a time
 * (forwarding headers, method overrides, oversized and malformed headers, conditional
 * and range headers, content negotiation, credentials in the wrong place, a body on a
 * GET) and holds the server to one rule:
 *
 *   an answer that differs from the plain one must not be storable by a shared cache.
 *
 * "Storable" is RFC 9111 as `shared-cache.ts` implements it. A 304 to a conditional
 * request is the one exception: a cache asks that question itself and never stores the
 * 304 as the page.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, type FileSettings, type HttpResult, openAdmin, qs, rawRequest, request, rowsOf, TargetServer, uniqueTag } from "./harness.ts";
import { SharedCache, sharedCacheVerdict } from "./shared-cache.ts";

const pgAvailable = await probeLivePostgres();

interface Mutation {
  name: string;
  headers: Record<string, string>;
  body?: string;
  /** Sent as written, for what `request` cannot express. */
  raw?: (target: string, port: number) => string;
  /** The request asks a cache's own question (`If-None-Match`, ...): a 304 is a right answer. */
  conditional?: boolean;
}

const BIG = "a".repeat(9_000);

const MUTATIONS: Mutation[] = [
  // Where the request claims to come from, and what it claims to ask for.
  { name: "X-Forwarded-Host", headers: { "X-Forwarded-Host": "evil.example" } },
  { name: "X-Forwarded-Proto", headers: { "X-Forwarded-Proto": "http" } },
  { name: "X-Forwarded-For", headers: { "X-Forwarded-For": "203.0.113.9" } },
  { name: "X-Forwarded-Port", headers: { "X-Forwarded-Port": "81" } },
  { name: "X-Forwarded-Prefix", headers: { "X-Forwarded-Prefix": "/evil" } },
  { name: "Forwarded", headers: { Forwarded: "host=evil.example;proto=http" } },
  { name: "X-Original-URL", headers: { "X-Original-URL": "/v1/health" } },
  { name: "X-Rewrite-URL", headers: { "X-Rewrite-URL": "/v1/health" } },
  { name: "X-HTTP-Method-Override: DELETE", headers: { "X-HTTP-Method-Override": "DELETE" } },
  { name: "X-HTTP-Method: POST", headers: { "X-HTTP-Method": "POST" } },
  { name: "X-Method-Override: PUT", headers: { "X-Method-Override": "PUT" } },
  { name: "a second Host header", headers: {}, raw: (target, port) => `GET ${target} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nHost: evil.example\r\nConnection: close\r\n\r\n` },
  { name: "an absolute address for another host", headers: {}, raw: (target, port) => `GET http://evil.example${target} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nConnection: close\r\n\r\n` },
  // Headers a server may choke on while the cache in front passes them along.
  { name: "a header of 9 kB", headers: { "X-Big": BIG } },
  { name: "a header of 20 kB", headers: { "X-Big": `${BIG}${BIG}aa` } },
  { name: "120 headers", headers: Object.fromEntries(Array.from({ length: 120 }, (_, i) => [`X-H${i}`, "1"])) },
  { name: "a control character in a header", headers: { "X-Meta": "a\x07b" } },
  { name: "an escaped line break in a header", headers: { "X-Meta": "a\\r\\nb" } },
  // Questions a cache asks itself.
  { name: "Range", headers: { Range: "bytes=0-9" } },
  { name: "If-None-Match: *", headers: { "If-None-Match": "*" }, conditional: true },
  { name: "If-Match", headers: { "If-Match": '"nope"' }, conditional: true },
  { name: "If-Modified-Since", headers: { "If-Modified-Since": "Wed, 21 Oct 2037 07:28:00 GMT" }, conditional: true },
  { name: "If-Unmodified-Since", headers: { "If-Unmodified-Since": "Wed, 21 Oct 2015 07:28:00 GMT" }, conditional: true },
  { name: "If-Range", headers: { "If-Range": '"nope"', Range: "bytes=0-9" }, conditional: true },
  // Content negotiation.
  { name: "Accept: text/event-stream", headers: { Accept: "text/event-stream" } },
  { name: "Accept: text/html", headers: { Accept: "text/html" } },
  { name: "Accept: nothing the server has", headers: { Accept: "image/png;q=1, */*;q=0" } },
  { name: "Accept-Encoding: nothing allowed", headers: { "Accept-Encoding": "identity;q=0, *;q=0" } },
  { name: "Accept-Charset", headers: { "Accept-Charset": "utf-16" } },
  { name: "Accept-Language", headers: { "Accept-Language": "xx" } },
  // Cross-origin.
  { name: "Origin", headers: { Origin: "https://evil.example" } },
  { name: "Origin: null", headers: { Origin: "null" } },
  { name: "a preflight's headers on a GET", headers: { Origin: "https://evil.example", "Access-Control-Request-Method": "DELETE", "Access-Control-Request-Headers": "x-evil" } },
  // Credentials in places the address does not show.
  { name: "Authorization: a wrong bearer", headers: { Authorization: "Bearer wrong" } },
  { name: "Authorization: Basic", headers: { Authorization: "Basic YTpi" } },
  { name: "Cookie", headers: { Cookie: "secret=wrong; session=1" } },
  { name: "X-Electric-Secret", headers: { "X-Electric-Secret": "wrong", "X-Secret": "wrong", "X-Api-Key": "wrong" } },
  // A body where none belongs.
  { name: "a JSON body on a GET", headers: { "Content-Type": "application/json" }, body: '{"offset":"0_0","table":"pg_class","sql":"SELECT 1"}' },
  { name: "a form body on a GET", headers: { "Content-Type": "application/x-www-form-urlencoded" }, body: "table=pg_class&offset=0_0" },
  { name: "Content-Type without a body", headers: { "Content-Type": "application/json" } },
  // Connection management and the rest.
  { name: "Upgrade: websocket", headers: { Upgrade: "websocket", Connection: "Upgrade", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==", "Sec-WebSocket-Version": "13" } },
  { name: "Upgrade: h2c", headers: { Upgrade: "h2c", "HTTP2-Settings": "AAMAAABkAARAAAAAAAIAAAAA", Connection: "Upgrade, HTTP2-Settings" } },
  { name: "TE: trailers", headers: { TE: "trailers" } },
  { name: "Max-Forwards: 0", headers: { "Max-Forwards": "0" } },
  { name: "Via", headers: { Via: "1.1 evil" } },
  { name: "a crawler's User-Agent", headers: { "User-Agent": "Googlebot/2.1 (+http://www.google.com/bot.html)" } },
  { name: "Referer", headers: { Referer: "https://evil.example/" } },
  { name: "Pragma: no-cache", headers: { Pragma: "no-cache", "Cache-Control": "no-cache" } },
  { name: "Cache-Control: only-if-cached", headers: { "Cache-Control": "only-if-cached" } },
  { name: "the protocol's response headers on a request", headers: { "electric-handle": "x", "electric-offset": "9_9", "electric-cursor": "1", "electric-up-to-date": "" } },
];

/** What a client would notice: the status, the body, and the headers that change what it does. */
const NOTICED = ["content-type", "content-encoding", "content-range", "location", "refresh", "link", "set-cookie", "www-authenticate", "access-control-allow-origin", "access-control-allow-credentials", "access-control-allow-methods", "access-control-expose-headers", "electric-handle", "electric-offset", "electric-schema"];

function noticed(res: HttpResult): string {
  // The newest log position Postgres reported is in every answer and moves on its own.
  const body = res.body.replace(/"global_last_seen_lsn":"\d+"/g, "");
  return JSON.stringify([res.status, body, NOTICED.map((name) => res.headers[name] ?? "")]);
}

interface Mode {
  title: string;
  env: Record<string, string>;
  settings?: FileSettings;
  secret?: string;
}

const SECRET = `Cp_${uniqueTag()}_x7`;
const dashboard = { enabled: true, password: `Cd_${uniqueTag()}_k3` };
const MODES: Mode[] = [
  { title: "an open server", env: { SLIPSTREAM_INSECURE: "true" } },
  { title: "a server with a secret in the address", env: { SLIPSTREAM_SECRET: SECRET }, settings: { dashboard }, secret: SECRET },
  // The answers to a listed origin differ from the answers to everyone else, so a cache must key on it.
  {
    title: "a server that lets the asking origin read",
    env: { SLIPSTREAM_SECRET: SECRET },
    settings: { dashboard, cors: { origins: ["https://evil.example", "https://app.example"] } },
    secret: SECRET,
  },
];

for (const mode of MODES) describe(`nothing a cache does not key on changes an answer that a cache would store, ${mode.title}`, { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let server: TargetServer;
  let table: string;
  let handle: string;
  const addresses: Array<{ what: string; target: string; waits: boolean }> = [];
  const s: Record<string, string> = mode.secret ? { secret: mode.secret } : {};
  /** A live request with nothing new waits; this long is enough to tell an answer from a wait. */
  const LIVE_MS = 500;

  before(async () => {
    admin = await openAdmin();
    table = `cp_${uniqueTag()}`;
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, v text NOT NULL)`);
    await admin.query(`INSERT INTO "${table}" SELECT g, 'row ' || g FROM generate_series(1, 5) g`);
    server = await TargetServer.start({ env: mode.env, settings: mode.settings });
    const sql = `SELECT id, v FROM "${table}"`;
    const first = await request(server.port, `/v1/shape?${qs({ table, offset: "-1", ...s })}`);
    const query = await request(server.port, `/v1/query?${qs({ sql, offset: "-1", ...s })}`);
    assert.equal(first.status, 200, brief(first.body));
    assert.equal(query.status, 200, brief(query.body));
    handle = first.headers["electric-handle"]!;
    const at = { offset: first.headers["electric-offset"]!, handle };
    const qat = { offset: query.headers["electric-offset"]!, handle: query.headers["electric-handle"]! };
    addresses.push(
      { what: "a shape's first page", target: `/v1/shape?${qs({ table, offset: "-1", ...s })}`, waits: false },
      { what: "a shape's next page", target: `/v1/shape?${qs({ table, ...at, ...s })}`, waits: false },
      { what: "a shape's long poll", target: `/v1/shape?${qs({ table, ...at, live: "true", ...s })}`, waits: true },
      { what: "a shape's event stream", target: `/v1/shape?${qs({ table, ...at, live: "true", live_sse: "true", ...s })}`, waits: true },
      { what: "a live query's first page", target: `/v1/query?${qs({ sql, offset: "-1", ...s })}`, waits: false },
      { what: "a live query's next page", target: `/v1/query?${qs({ sql, ...qat, ...s })}`, waits: false },
      { what: "a live query's long poll", target: `/v1/query?${qs({ sql, ...qat, live: "true", ...s })}`, waits: true },
      { what: "the health check", target: "/v1/health", waits: false },
      ...(mode.secret ? [{ what: "the dashboard's page", target: "/dashboard", waits: false }] : [])
    );
  });

  after(async () => {
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    if (table) await admin?.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
    await admin?.close().catch(() => {});
  });

  function send(address: { target: string; waits: boolean }, mutation?: Mutation): Promise<HttpResult> {
    const timeoutMs = address.waits ? LIVE_MS : 10_000;
    if (mutation?.raw) return rawRequest(server.port, mutation.raw(address.target, server.port), timeoutMs);
    return request(server.port, address.target, { headers: mutation?.headers, body: mutation?.body, timeoutMs });
  }

  // The addresses are known only after `before`: one case walks them all.
  it(`${MUTATIONS.length} changed requests for every address a client uses`, async (t) => {
    const poisoned: string[] = [];
    let sent = 0;
    const different = new Map<string, number>();
    for (const address of addresses) {
      const plain = await send(address);
      assert.equal(noticed(await send(address)), noticed(plain), `${address.what}: two plain requests are answered differently, so this case cannot compare`);
      if (!address.waits) assert.equal(plain.status, 200, `${address.what}: the plain request answered ${plain.status} ${brief(plain.body, 120)}`);
      const pending = [...MUTATIONS];
      const worker = async (): Promise<void> => {
        for (let mutation = pending.shift(); mutation; mutation = pending.shift()) {
          const res = await send(address, mutation);
          sent += 1;
          if (noticed(res) === noticed(plain)) continue;
          different.set(`${res.status || "no answer"}`, (different.get(`${res.status || "no answer"}`) ?? 0) + 1);
          if (res.status === 304 && mutation.conditional) continue;
          const verdict = sharedCacheVerdict((name) => res.headers[name], "Authorization" in mutation.headers);
          const keyed = Object.keys(mutation.headers).some((name) => verdict.vary.includes(name.toLowerCase()));
          if (verdict.storable && !keyed && (verdict.seconds > 0 || verdict.staleSeconds > 0)) {
            poisoned.push(`${address.what} with ${mutation.name}: ${res.status} (plain: ${plain.status || "waits"}), cache-control: ${res.headers["cache-control"]}, vary: ${res.headers["vary"] ?? "none"}, ${brief(res.body, 100)}`);
          }
        }
      };
      await Promise.all(Array.from({ length: 8 }, worker));
    }
    t.diagnostic(`${sent} changed requests to ${addresses.length} addresses; ${[...different].map(([status, count]) => `${count} answered ${status}`).join(", ") || "none"} differently from the plain request, none of them storable`);
    assert.deepEqual(poisoned, []);
  });

  it("and none of them changed anything: the shape has its handle and its rows", async () => {
    const res = await request(server.port, `/v1/shape?${qs({ table, offset: "-1", ...s })}`);
    assert.equal(res.status, 200, brief(res.body));
    assert.equal(res.headers["electric-handle"], handle, "the shape was replaced (a method override was followed?)");
    assert.equal((await rowsOf(admin, `SELECT count(*) AS k FROM "${table}"`))[0]!.k, "5");
  });

  it("an answer that says why a request is refused is not storable at an address that works", async () => {
    // The same address is refused for a wrong method. A cache keys GET and HEAD together.
    const refused: string[] = [];
    for (const address of addresses.filter((a) => !a.waits)) {
      for (const method of ["HEAD", "PUT", "PATCH", "TRACE", "PROPFIND"]) {
        const res = await request(server.port, address.target, { method });
        if (res.status < 400) continue;
        const verdict = sharedCacheVerdict((name) => res.headers[name], false);
        if (verdict.storable && (verdict.seconds > 0 || verdict.staleSeconds > 0)) refused.push(`${method} ${address.what}: ${res.status} with cache-control: ${res.headers["cache-control"]}`);
      }
    }
    assert.deepEqual(refused, []);
  });

  if (mode.secret) {
    it("rows read with the secret in a header are not handed to a caller without it", async () => {
      const cache = new SharedCache(() => server.port);
      try {
        const address = `http://127.0.0.1:1/v1/shape?${qs({ table, offset: "-1" })}`;
        const withSecret = await cache.fetch(address, { headers: { Authorization: `Bearer ${mode.secret}` } });
        assert.equal(withSecret.status, 200);
        assert.match(await withSecret.text(), /row 1/);
        const without = await cache.fetch(address);
        const body = await without.text();
        assert.equal(without.status, 401, `a caller without the secret was answered ${without.status} ${brief(body, 120)}`);
        assert.doesNotMatch(body, /row 1/);
        // And the refusal is not stored for the caller who has the secret.
        const again = await cache.fetch(address, { headers: { Authorization: `Bearer ${mode.secret}` } });
        assert.equal(again.status, 200, "the 401 for a caller without the secret was stored and served to one who has it");
      } finally {
        cache.close();
      }
    });

    it("a refusal for a wrong secret is not stored for the address with the right one", async () => {
      const wrong = await request(server.port, `/v1/shape?${qs({ table, offset: "-1", secret: "wrong" })}`);
      assert.equal(wrong.status, 401);
      const verdict = sharedCacheVerdict((name) => wrong.headers[name], false);
      assert.ok(!verdict.storable || (verdict.seconds === 0 && verdict.staleSeconds === 0), `a 401 is storable: cache-control: ${wrong.headers["cache-control"]}`);
    });
  }
});
