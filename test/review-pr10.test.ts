/**
 * Regression tests for the direct `node:http` path (`startElectricServer` with a
 * listening socket). The other HTTP suites call the Web `handler` in-process, so
 * these use raw sockets to cover what only the `node:http` dispatch does:
 * request-target parsing, header serialisation and streamed gzip bodies.
 */

import assert from "node:assert/strict";
import net from "node:net";
import { Transform } from "node:stream";
import { after, before, describe, it } from "node:test";
import zlib from "node:zlib";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import type { RelationInfo } from "../src/types.ts";

const todosRel: RelationInfo = {
  oid: 4101,
  schema: "public",
  table: "todos",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "title", typeOid: 1043, typeName: "varchar", typeMod: 124, isKey: false },
  ],
};

// A column name outside Latin-1, one inside Latin-1 and one astral code point.
const unicodeRel: RelationInfo = {
  oid: 4102,
  schema: "public",
  table: "unicode_cols",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "名前", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "café", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "emoji_😀", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const mediumRel: RelationInfo = { ...todosRel, oid: 4104, table: "medium" };
const bigRel: RelationInfo = { ...todosRel, oid: 4103, table: "big" };

interface RawResponse {
  /** Everything the server sent before the socket closed or the wait elapsed. */
  bytes: Buffer;
  /** `true` when the server closed the socket (as opposed to the wait elapsing). */
  closedByServer: boolean;
  statusLine: string;
  status: number;
  headers: Record<string, string[]>;
  body: Buffer;
}

function sendRaw(
  port: number,
  request: string,
  waitMs = 2000
): Promise<RawResponse> {
  return new Promise((resolve) => {
    const sock = net.connect(port, "127.0.0.1");
    const chunks: Buffer[] = [];
    let settled = false;
    const finish = (closedByServer: boolean) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      sock.destroy();
      const bytes = Buffer.concat(chunks);
      const headEnd = bytes.indexOf("\r\n\r\n");
      const headLines =
        headEnd < 0 ? [] : bytes.subarray(0, headEnd).toString("latin1").split("\r\n");
      const headers: Record<string, string[]> = {};
      for (const line of headLines.slice(1)) {
        const colon = line.indexOf(":");
        const name = line.slice(0, colon).toLowerCase();
        (headers[name] ??= []).push(line.slice(colon + 1).trim());
      }
      const statusLine = headLines[0] ?? "";
      let body = headEnd < 0 ? Buffer.alloc(0) : bytes.subarray(headEnd + 4);
      const contentLength = headers["content-length"]?.[0];
      if (contentLength !== undefined) body = body.subarray(0, Number(contentLength));
      resolve({
        bytes,
        closedByServer,
        statusLine,
        status: Number(statusLine.split(" ")[1] ?? 0),
        headers,
        body,
      });
    };
    const timer = setTimeout(() => finish(false), waitMs);
    sock.on("data", (d) => chunks.push(d));
    sock.on("close", () => finish(true));
    sock.on("error", () => finish(true));
    sock.on("connect", () => sock.write(request));
  });
}

describe("node:http direct dispatch (PR #10 review)", () => {
  let server: RunningElectricServer;
  let port: number;
  const authorizeCalls: string[] = [];

  before(async () => {
    server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      authorizeRequest: (req) => {
        const url = new URL(req.url);
        authorizeCalls.push(url.pathname);
        if (url.searchParams.get("deny") === "cookies") {
          const headers = new Headers({ "content-type": "text/plain" });
          headers.append("set-cookie", "a=1; Path=/");
          headers.append("set-cookie", "b=2; Path=/");
          return new Response("denied", { status: 403, headers });
        }
        if (url.searchParams.get("deny") === "sse") {
          const enc = new TextEncoder();
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(enc.encode("data: custom-event\n\n"));
              // Leave stream open until client disconnects!
            },
          });
          return new Response(stream, {
            status: 200,
            headers: { "content-type": "text/event-stream; charset=utf-8" },
          });
        }
        return null;
      },
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table === "unicode_cols") {
            return {
              relation: unicodeRel,
              lsn: 100n,
              rows: [{ id: "1", 名前: "太郎", café: "noir", "emoji_😀": "x" }],
            };
          }
          if (def.table === "medium") {
            const rows: Record<string, string>[] = [];
            for (let i = 0; i < 2500; i++) {
              rows.push({ id: String(i), title: `row-${"x".repeat(120)}-${i}` });
            }
            return { relation: mediumRel, lsn: 100n, rows };
          }
          if (def.table === "big") {
            // > 1 MiB serialized JSON so it takes the byte-budgeted streaming gzip path
            const rows: Record<string, string>[] = [];
            for (let i = 0; i < 4000; i++) {
              rows.push({ id: String(i), title: `row-${"x".repeat(300)}-${i}` });
            }
            return { relation: bigRel, lsn: 100n, rows };
          }
          return {
            relation: todosRel,
            lsn: 100n,
            rows: [{ id: "1", title: "First" }],
          };
        },
      },
    });
    port = server.port;
  });

  after(async () => {
    await server.stop();
  });

  const get = (target: string, host = `127.0.0.1:${port}`, extra = "") =>
    `GET ${target} HTTP/1.1\r\nHost: ${host}\r\nConnection: close\r\n${extra}\r\n`;

  it("does not read `//host/...` or `/\\host/...` request targets as an authority", async () => {
    const query = "table=todos&offset=-1";

    const plain = await sendRaw(port, get(`/v1/shape?${query}`));
    assert.equal(plain.status, 200);

    // `new URL("//evil.example/v1/shape", origin)` parses `evil.example` as the
    // host and leaves pathname `/v1/shape`. A path-based rule in a fronting
    // proxy sees `//evil.example/v1/shape`, so the two must not disagree.
    for (const target of [
      `//evil.example/v1/shape?${query}`,
      `/\\evil.example/v1/shape?${query}`,
      `///v1/shape?${query}`,
    ]) {
      authorizeCalls.length = 0;
      const res = await sendRaw(port, get(target));
      assert.equal(res.status, 404, `${target} -> ${res.statusLine}`);
      assert.deepEqual(JSON.parse(res.body.toString()), { error: "Not found" });
      assert.deepEqual(authorizeCalls, [], `${target} reached authorizeRequest`);
    }

    // Absolute-form targets are valid HTTP/1.1 (RFC 9112 §3.2.2) and stay served.
    const absolute = await sendRaw(
      port,
      get(`http://127.0.0.1:${port}/v1/shape?${query}`)
    );
    assert.equal(absolute.status, 200);
  });

  it("answers a malformed Host header with 400, not 500, and never lets it rewrite the path", async () => {
    for (const host of ["a b", "example.com:99999", "exa mple.com"]) {
      const res = await sendRaw(port, get("/v1/shape?table=todos&offset=-1", host));
      assert.equal(res.status, 400, `Host: ${host} -> ${res.statusLine}`);
      assert.equal(res.headers["access-control-allow-origin"]?.[0], "*");
    }

    // A Host value carrying a path and `?` must not turn `/x&table=...` into a
    // `/v1/shape` request.
    authorizeCalls.length = 0;
    const smuggled = await sendRaw(
      port,
      get("/x&table=todos&offset=-1", "example.com/v1/shape?")
    );
    assert.notEqual(smuggled.status, 200, smuggled.statusLine);
    assert.deepEqual(authorizeCalls, []);
  });

  it("serves a table whose column names are outside Latin-1", async () => {
    const res = await fetch(
      `http://127.0.0.1:${port}/v1/shape?table=unicode_cols&offset=-1`
    );
    const text = await res.text();
    assert.equal(res.status, 200, text);
    const schema = JSON.parse(res.headers.get("electric-schema")!) as Record<
      string,
      unknown
    >;
    assert.deepEqual(Object.keys(schema), ["id", "名前", "café", "emoji_😀"]);
    const rows = JSON.parse(text) as { value: Record<string, string> }[];
    assert.equal(rows[0]!.value["名前"], "太郎");

    // The header must be plain ASCII on the wire: HTTP/2, CDNs and proxies do
    // not agree on what bytes above 0x7f in a field value mean.
    const raw = await sendRaw(port, get("/v1/shape?table=unicode_cols&offset=-1"));
    assert.equal(raw.status, 200);
    assert.match(raw.headers["electric-schema"]![0]!, /^[\x20-\x7e]+$/);

    // Same request through the Web handler (`Response` rejects non-ByteString headers).
    const webRes = await server.handler(
      new Request(`http://127.0.0.1:${port}/v1/shape?table=unicode_cols&offset=-1`)
    );
    assert.equal(webRes.status, 200);
    assert.deepEqual(
      Object.keys(JSON.parse(webRes.headers.get("electric-schema")!)),
      ["id", "名前", "café", "emoji_😀"]
    );
  });

  it("keeps every Set-Cookie header of a response returned by authorizeRequest", async () => {
    const res = await sendRaw(
      port,
      get("/v1/shape?table=todos&offset=-1&deny=cookies")
    );
    assert.equal(res.status, 403);
    assert.deepEqual(res.headers["set-cookie"], ["a=1; Path=/", "b=2; Path=/"]);
    assert.equal(res.body.toString(), "denied");
  });

  it("aborts the connection when the gzip stream fails after the headers were sent", async () => {
    // Sanity check: the large response streams as chunked gzip and decodes.
    const ok = await fetch(`http://127.0.0.1:${port}/v1/shape?table=big&offset=-1`, {
      headers: { "accept-encoding": "gzip" },
    });
    assert.equal(ok.headers.get("content-encoding"), "gzip");
    assert.equal(((await ok.json()) as unknown[]).length, 4000);

    const original = Object.getOwnPropertyDescriptor(zlib, "createGzip")!;
    let transformed = 0;
    Object.defineProperty(zlib, "createGzip", {
      configurable: true,
      writable: true,
      value: () =>
        new Transform({
          transform(chunk, _enc, cb) {
            // Pass the first slice through, then fail like zlib does on an
            // allocation error.
            if (transformed++ === 0) cb(null, chunk);
            else cb(new Error("simulated zlib failure"));
          },
        }),
    });
    try {
      const res = await sendRaw(
        port,
        `GET /v1/shape?table=big&offset=-1 HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nAccept-Encoding: gzip\r\n\r\n`,
        1500
      );
      assert.equal(res.status, 200);
      assert.ok(transformed >= 2, "the failing compressor was not used");
      // A truncated body must not be framed as a complete chunked response
      // (a cache would store it), and the request must not hang either.
      assert.ok(
        !res.bytes.subarray(-5).equals(Buffer.from("0\r\n\r\n")),
        "truncated body was terminated as if it were complete"
      );
      assert.equal(
        res.closedByServer,
        true,
        "response was left open after the compressor failed"
      );
    } finally {
      Object.defineProperty(zlib, "createGzip", original);
    }

    // The server keeps serving afterwards.
    const again = await fetch(`http://127.0.0.1:${port}/v1/shape?table=big&offset=-1`);
    assert.equal(((await again.json()) as unknown[]).length, 4000);
  });

  it("rejects POST bodies exceeding 1 MiB with 413 on the direct node:http fast path", async () => {
    const oversized = `{"where":"${"a".repeat(1024 * 1024 + 64)}"}`;
    const res = await fetch(`http://127.0.0.1:${port}/v1/shape?table=todos&offset=-1`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: oversized,
    });
    assert.equal(res.status, 413);
    assert.deepEqual(await res.json(), { error: "Payload too large" });
  });

  it("gives pending writes time to drain after 413, then closes an unfinished upload", async () => {
    const short = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      requestTimeoutMs: 140,
      snapshotProvider: { async queryTableSnapshot() { throw new Error("Unexpected snapshot"); } },
    });
    try {
      const start = performance.now();
      const result = await sendRaw(short.port,
        "POST /v1/shape?table=todos&offset=-1 HTTP/1.1\r\nHost: localhost\r\n" +
        "Content-Length: 1048704\r\n\r\n"
      );
      assert.equal(result.status, 413);
      assert.deepEqual(JSON.parse(result.body.toString()), { error: "Payload too large" });
      assert.ok(result.closedByServer);
      // Neither res.end() cutting the drain short nor a second response on timeout.
      assert.ok(performance.now() - start >= 80);
      assert.ok(!result.bytes.includes("HTTP/1.1 408"));
    } finally {
      await short.stop();
    }
  });

  it("streams open text/event-stream responses returned by authorizeRequest without buffering", async () => {
    const ac = new AbortController();
    const res = await fetch(`http://127.0.0.1:${port}/v1/shape?table=todos&offset=-1&deny=sse`, {
      signal: ac.signal,
    });
    assert.equal(res.status, 200);
    assert.match(res.headers.get("content-type") ?? "", /text\/event-stream/);
    const reader = res.body!.getReader();
    const first = await reader.read();
    assert.equal(first.done, false);
    assert.match(new TextDecoder().decode(first.value), /data: custom-event/);
    ac.abort();
    reader.releaseLock();
  });

  it("compresses medium (>512 rows, <=1 MiB) chunks with one-shot gzip and Content-Length", async () => {
    const res = await fetch(`http://127.0.0.1:${port}/v1/shape?table=medium&offset=-1`, {
      headers: { "accept-encoding": "gzip" },
    });
    assert.equal(res.status, 200);
    assert.equal(res.headers.get("content-encoding"), "gzip");
    assert.ok(
      Number(res.headers.get("content-length") ?? "0") > 0,
      "medium gzip payload should include Content-Length from one-shot threadpool gzip"
    );
    assert.equal(((await res.json()) as unknown[]).length, 2500);
  });

  it("decodes percent-encoded params and subset__ query keys identically to full scans", async () => {
    // %70arams[1] -> params[1], %73ubset__order_by / %73ubset__limit -> subset__order_by / subset__limit
    const res = await fetch(
      `http://127.0.0.1:${port}/v1/shape?table=todos&where=id%3D%241&%70arams%5B1%5D=1&%73ubset__order_by=id&%73ubset__limit=1&offset=-1`
    );
    assert.equal(res.status, 200);
    const body = (await res.json()) as { data: unknown[] };
    assert.equal(body.data.length, 1);
  });

  it("strips a leading UTF-8 BOM on POST JSON bodies just like Web Request.text()", async () => {
    const bomJson = Buffer.from([0xef, 0xbb, 0xbf, 0x7b, 0x7d]); // UTF-8 BOM + "{}"
    const res = await fetch(`http://127.0.0.1:${port}/v1/shape?table=todos`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: bomJson,
    });
    assert.equal(res.status, 200);
  });
});
