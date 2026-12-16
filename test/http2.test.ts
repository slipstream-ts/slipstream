import assert from "node:assert/strict";
import fs from "node:fs";
import http2 from "node:http2";
import https from "node:https";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { Transform } from "node:stream";
import { after, before, describe, it } from "node:test";
import zlib from "node:zlib";
import { resolveTlsConfig } from "../src/cli.ts";
import {
  CHUNK_LAST_OFFSET_HEADER,
  SHAPE_HANDLE_HEADER,
} from "../src/http/headers.ts";
import {
  startElectricServer,
  type RunningElectricServer,
} from "../src/http/server.ts";
import type { RelationInfo, ShapeLogMessage } from "../src/types.ts";

// Named-curve ECDSA P-256 self-signed localhost test fixture (compatible with OpenSSL & BoringSSL/Bun)
const TEST_TLS_CERT = `-----BEGIN CERTIFICATE-----
MIIBFjCBvgIJAK8lLOVx/yTDMAoGCCqGSM49BAMCMBQxEjAQBgNVBAMMCWxvY2Fs
aG9zdDAeFw0yNjEyMDgwMDE1MjRaFw0zNjEyMDUwMDE1MjRaMBQxEjAQBgNVBAMM
CWxvY2FsaG9zdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABJIM2mbSVyNORbDJ
xm67WUDVp2beRz6TmMJu3ZODH4S30fXlpUHkB3xXYqJGJsEiQ1LnbM0OqMdvod0g
VAPsHagwCgYIKoZIzj0EAwIDRwAwRAIgEBeBmlhqf0lsSuTa9THEEO1ZzWRCqR1J
lZyIyKqFyGECICdelJ7gNJK5cQaV0ly1Q6nod0iD4gqn0/i30Le1tQK8
-----END CERTIFICATE-----`;

const TEST_TLS_KEY = `-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgmo4q72s3NZFoXuN8
DBuxUcM65PCpqN/ZMhthdEEUdrOhRANCAASSDNpm0lcjTkWwycZuu1lA1adm3kc+
k5jCbt2Tgx+Et9H15aVB5Ad8V2KiRibBIkNS52zNDqjHb6HdIFQD7B2o
-----END PRIVATE KEY-----`;

const todosRel: RelationInfo = {
  oid: 4101,
  schema: "public",
  table: "todos",
  replicaIdentity: "f",
  columns: [
    {
      name: "id",
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: true,
      pkIndex: 0,
      notNull: true,
    },
    {
      name: "title",
      typeOid: 1043,
      typeName: "varchar",
      typeMod: 124,
      isKey: false,
    },
  ],
};

function h2Request(
  session: http2.ClientHttp2Session,
  headers: http2.OutgoingHttpHeaders,
  body?: string
): Promise<{
  status: number;
  headers: http2.IncomingHttpHeaders;
  body: string;
}> {
  return new Promise((resolve, reject) => {
    const req = session.request(headers);
    let resHeaders: http2.IncomingHttpHeaders = {};
    const chunks: Buffer[] = [];

    req.on("response", (h) => {
      resHeaders = h;
    });
    req.on("data", (chunk) => {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    });
    req.on("end", () => {
      resolve({
        status: Number(resHeaders[":status"] ?? 0),
        headers: resHeaders,
        body: Buffer.concat(chunks).toString("utf8"),
      });
    });
    req.on("error", reject);

    if (body !== undefined) {
      req.end(body);
    } else {
      req.end();
    }
  });
}

describe("Native HTTP/2 (h2 + h2c) & HTTP/1.1 Server Support", () => {
  describe("Cleartext dual-protocol listener (h2c + HTTP/1.1 on one port)", () => {
    let server: RunningElectricServer;

    before(async () => {
      server = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        livePollTimeoutMs: 250,
        sseHeartbeatIntervalMs: 30,
        snapshotProvider: {
          async queryTableSnapshot() {
            return {
              relation: todosRel,
              lsn: 100n,
              rows: [
                { id: "1", title: "Alpha" },
                { id: "2", title: "Beta" },
              ],
            };
          },
        },
      });
    });

    after(async () => {
      await server.stop();
    });

    it("serves HTTP/1.1 GET, OPTIONS, and POST alongside cleartext HTTP/2 (h2c) on the same port", async () => {
      assert.ok(server.url.startsWith("http://127.0.0.1:"));

      // 1. Standard HTTP/1.1 fetch (GET & POST — note POST starts with 'P', testing preface disambiguation)
      const h1Health = await fetch(`${server.url}/v1/health`);
      assert.equal(h1Health.status, 200);
      assert.deepEqual(await h1Health.json(), { status: "active" });

      const h1Initial = await fetch(
        `${server.url}/v1/shape?table=todos&offset=-1`
      );
      assert.equal(h1Initial.status, 200);
      const handle = h1Initial.headers.get(SHAPE_HANDLE_HEADER)!;
      const offset = h1Initial.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
      assert.ok(handle);
      assert.ok(offset);

      const h1PostSubset = await fetch(
        `${server.url}/v1/shape?table=todos&offset=-1`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ where: "id = $1", params: { "1": "1" } }),
        }
      );
      assert.equal(h1PostSubset.status, 200);
      const subsetBody = (await h1PostSubset.json()) as { data: unknown[] };
      assert.equal(subsetBody.data.length, 1);

      // 2. Cleartext HTTP/2 (h2c prior knowledge) over the exact same port, multiplexing 12 concurrent streams (> browser 6-conn HTTP/1.1 limit)
      const session = http2.connect(server.url);
      try {
        const healthRes = await h2Request(session, {
          ":method": "GET",
          ":path": "/v1/health",
        });
        assert.equal(healthRes.status, 200);
        assert.deepEqual(JSON.parse(healthRes.body), { status: "active" });

        // Launch 12 concurrent live long-polls multiplexed on 1 TCP connection
        const livePromises = Array.from({ length: 12 }, (_, idx) =>
          h2Request(session, {
            ":method": "GET",
            ":path": `/v1/shape?table=todos&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(offset)}&live=true&cursor=${idx}`,
          })
        );

        // Give all 12 streams a brief moment to register waiters, then apply a WAL insert
        await new Promise((r) => setTimeout(r, 30));
        server.shapeManager.applyTransaction({
          xid: 101,
          lsn: 120n,
          commitTimestampUs: 5000n,
          changes: [
            {
              kind: "insert",
              relation: todosRel,
              newRow: { id: "3", title: "Multiplexed over H2" },
            },
          ],
        });

        const results = await Promise.all(livePromises);
        assert.equal(results.length, 12);
        for (const res of results) {
          assert.equal(res.status, 200);
          const msgs = JSON.parse(res.body) as ShapeLogMessage[];
          assert.ok(msgs.length >= 2);
        }
      } finally {
        session.close();
      }
    });

    it("correctly routes fragmented 1-byte-at-a-time HTTP/1.1 POST requests starting with 'P'", async () => {
      const responseText = await new Promise<string>((resolve, reject) => {
        const socket = net.connect(server.port, "127.0.0.1", () => {
          const rawReq =
            `POST /v1/shape?table=todos&offset=-1 HTTP/1.1\r\n` +
            `Host: 127.0.0.1:${server.port}\r\n` +
            `Content-Length: 2\r\n` +
            `Content-Type: application/json\r\n` +
            `Connection: close\r\n\r\n{}`;
          // Write 'P' alone first (matches byte 0 of "PRI * HTTP/2.0"), then the rest
          socket.write(rawReq.slice(0, 1));
          setTimeout(() => socket.write(rawReq.slice(1)), 10);
        });
        const chunks: Buffer[] = [];
        socket.on("data", (c) =>
          chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
        );
        socket.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
        socket.on("error", reject);
      });

      assert.ok(responseText.startsWith("HTTP/1.1 "));
    });

    it("enforces headersTimeoutMs and requestTimeoutMs (408 + close) on handed-off HTTP/1.1 sockets", async () => {
      const shortServer = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        headersTimeoutMs: 100,
        requestTimeoutMs: 140,
        keepAliveTimeoutMs: 220,
        snapshotProvider: {
          async queryTableSnapshot() {
            return {
              relation: todosRel,
              lsn: 100n,
              rows: [{ id: "1", title: "Alpha" }],
            };
          },
        },
      });

      try {
        // 1. Incomplete initial HTTP/1.1 headers after handoff -> 408 Request Timeout & close
        const incompleteInitial = await new Promise<string>(
          (resolve, reject) => {
            const client = net.connect(shortServer.port, "127.0.0.1", () => {
              client.write(
                `GET /v1/shape?table=todos&offset=-1 HTTP/1.1\r\nHost: 127.0.0.1:${shortServer.port}\r\n`
              );
            });
            const chunks: Buffer[] = [];
            client.on("data", (c) =>
              chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
            );
            client.on("close", () =>
              resolve(Buffer.concat(chunks).toString("utf8"))
            );
            client.on("error", reject);
          }
        );
        assert.ok(incompleteInitial.startsWith("HTTP/1.1 408 "));

        // 2. Keep-alive connection: complete 1st request followed by stalled 2nd request -> 408 & close
        const incompleteSecond = await new Promise<string>(
          (resolve, reject) => {
            const client = net.connect(shortServer.port, "127.0.0.1", () => {
              client.write(
                `GET /v1/health HTTP/1.1\r\nHost: 127.0.0.1:${shortServer.port}\r\n\r\n`
              );
            });
            let sentSecond = false;
            const chunks: Buffer[] = [];
            client.on("data", (c) => {
              chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
              const text = Buffer.concat(chunks).toString("utf8");
              if (!sentSecond && text.includes('{"status":"active"}')) {
                sentSecond = true;
                client.write(
                  `GET /v1/shape?table=todos HTTP/1.1\r\nHost: 127.0.0.1:${shortServer.port}\r\n`
                );
              }
            });
            client.on("close", () =>
              resolve(Buffer.concat(chunks).toString("utf8"))
            );
            client.on("error", reject);
          }
        );
        assert.ok(incompleteSecond.includes("HTTP/1.1 200 "));
        assert.ok(incompleteSecond.includes("HTTP/1.1 408 "));

        // 3. Complete POST headers followed by stalled request body -> 408 & close
        const stalledBody = await new Promise<string>((resolve, reject) => {
          const client = net.connect(shortServer.port, "127.0.0.1", () => {
            client.write(
              `POST /v1/shape?table=todos&offset=-1 HTTP/1.1\r\n` +
                `Host: 127.0.0.1:${shortServer.port}\r\n` +
                `Content-Type: application/json\r\n` +
                `Content-Length: 500\r\n\r\n` +
                `{"where":`
            );
          });
          const chunks: Buffer[] = [];
          client.on("data", (c) =>
            chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
          );
          client.on("close", () =>
            resolve(Buffer.concat(chunks).toString("utf8"))
          );
          client.on("error", reject);
        });
        assert.ok(stalledBody.startsWith("HTTP/1.1 408 "));
      } finally {
        await shortServer.stop();
      }
    });
  });

  describe("TLS listener (ALPN h2 + HTTPS/1.1 fallback + SSE)", () => {
    let server: RunningElectricServer;

    before(async () => {
      server = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        tls: {
          cert: TEST_TLS_CERT,
          key: TEST_TLS_KEY,
        },
        livePollTimeoutMs: 300,
        sseHeartbeatIntervalMs: 40,
        sseTimeoutMs: 400,
        snapshotProvider: {
          async queryTableSnapshot() {
            return {
              relation: todosRel,
              lsn: 200n,
              rows: [{ id: "1", title: "Secure H2" }],
            };
          },
        },
      });
    });

    after(async () => {
      await server.stop();
    });

    it("negotiates ALPN h2, strips HTTP/2-forbidden SSE connection headers, and supports HTTPS/1.1 fallback", async () => {
      assert.ok(server.url.startsWith("https://127.0.0.1:"));

      const session = http2.connect(server.url, {
        ca: TEST_TLS_CERT,
        servername: "localhost",
      });

      try {
        // 1. Initial snapshot over TLS HTTP/2
        const initRes = await h2Request(session, {
          ":method": "GET",
          ":path": "/v1/shape?table=todos&offset=-1",
        });
        assert.equal(initRes.status, 200);
        const handle = String(initRes.headers[SHAPE_HANDLE_HEADER]);
        const nextOffset = String(initRes.headers[CHUNK_LAST_OFFSET_HEADER]);
        assert.ok(handle);
        assert.ok(nextOffset);

        // 2. Live SSE over TLS HTTP/2 (`live_sse=true`) — verifies `connection: keep-alive` is omitted cleanly
        const sseResult = await new Promise<{
          status: number;
          headers: http2.IncomingHttpHeaders;
          data: string;
        }>((resolve, reject) => {
          const req = session.request({
            ":method": "GET",
            ":path": `/v1/shape?table=todos&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(nextOffset)}&live=true&live_sse=true`,
          });
          let headers: http2.IncomingHttpHeaders = {};
          let acc = "";

          req.on("response", (h) => {
            headers = h;
            // Push a live change once SSE stream headers arrive
            setTimeout(() => {
              server.shapeManager.applyTransaction({
                xid: 202,
                lsn: 210n,
                commitTimestampUs: 6000n,
                changes: [
                  {
                    kind: "insert",
                    relation: todosRel,
                    newRow: { id: "2", title: "SSE over H2" },
                  },
                ],
              });
            }, 15);
          });

          req.on("data", (chunk) => {
            acc += Buffer.isBuffer(chunk)
              ? chunk.toString("utf8")
              : String(chunk);
            if (acc.includes("SSE over H2")) {
              req.close();
              resolve({
                status: Number(headers[":status"] ?? 0),
                headers,
                data: acc,
              });
            }
          });
          req.on("error", reject);
          req.end();
        });

        assert.equal(sseResult.status, 200);
        assert.equal(sseResult.headers["connection"], undefined);
        assert.ok(
          String(sseResult.headers["content-type"]).includes(
            "text/event-stream"
          )
        );
        assert.ok(sseResult.data.includes("SSE over H2"));
      } finally {
        session.close();
      }

      // 3. HTTPS/1.1 fallback (`allowHTTP1: true`) against the same TLS listener
      const h1Options: https.RequestOptions & { ALPNProtocols?: string[] } = {
        ca: TEST_TLS_CERT,
        servername: "localhost",
        ALPNProtocols: ["http/1.1"],
      };
      const h1Fallback = await new Promise<{
        statusCode: number;
        httpVersion: string;
        body: string;
      }>((resolve, reject) => {
        const req = https.get(
          `${server.url}/v1/health`,
          h1Options,
          (res) => {
            const chunks: Buffer[] = [];
            res.on("data", (c) =>
              chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
            );
            res.on("end", () =>
              resolve({
                statusCode: res.statusCode ?? 0,
                httpVersion: res.httpVersion,
                body: Buffer.concat(chunks).toString("utf8"),
              })
            );
          }
        );
        req.on("error", reject);
      });

      assert.equal(h1Fallback.statusCode, 200);
      assert.equal(h1Fallback.httpVersion, "1.1");
      assert.deepEqual(JSON.parse(h1Fallback.body), { status: "active" });
    });
  });

  describe("CLI TLS resolution & mkcert auto-discovery", () => {
    it("rejects unrecognised ELECTRIC_HTTPS values instead of serving plain HTTP (issue 93)", () => {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-https-env-"));
      try {
        for (const bad of ["ture", "enabled", "y", "2"]) {
          assert.throws(
            () => resolveTlsConfig({ argv: [], env: { ELECTRIC_HTTPS: bad }, cwd: tmpDir }),
            /Invalid ELECTRIC_HTTPS value/,
            bad
          );
        }
        // Any spelling of "on" asks for HTTPS (and fails here: no certificate).
        for (const on of ["true", "TRUE", "1", "yes", "On", " true "]) {
          assert.throws(
            () => resolveTlsConfig({ argv: [], env: { ELECTRIC_HTTPS: on }, cwd: tmpDir }),
            /no TLS certificate was found/,
            on
          );
        }
        for (const off of ["false", "FALSE", "0", "no", "off", ""]) {
          assert.equal(resolveTlsConfig({ argv: [], env: { ELECTRIC_HTTPS: off }, cwd: tmpDir }), undefined, off);
        }
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });

    it("resolves explicit cert/key flags, auto-discovers mkcert files with --https, and validates missing pairs", () => {
      assert.equal(resolveTlsConfig({ argv: [], env: {} }), undefined);

      assert.throws(
        () =>
          resolveTlsConfig({
            argv: ["--tls-cert", "only-cert.pem"],
            env: {},
          }),
        /Both ELECTRIC_TLS_CERT/
      );

      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-tls-"));
      try {
        assert.throws(
          () => resolveTlsConfig({ argv: ["--https"], env: {}, cwd: tmpDir }),
          /mkcert -install && mkcert localhost/
        );

        const certsDir = path.join(tmpDir, ".certs");
        fs.mkdirSync(certsDir);
        fs.writeFileSync(
          path.join(certsDir, "localhost+2.pem"),
          TEST_TLS_CERT
        );
        fs.writeFileSync(
          path.join(certsDir, "localhost+2-key.pem"),
          TEST_TLS_KEY
        );

        const discovered = resolveTlsConfig({
          argv: ["--https"],
          env: {},
          cwd: tmpDir,
        });
        assert.ok(discovered);
        assert.equal(
          discovered.cert.toString("utf8").trim(),
          TEST_TLS_CERT.trim()
        );
        assert.equal(
          discovered.key.toString("utf8").trim(),
          TEST_TLS_KEY.trim()
        );

        const explicit = resolveTlsConfig({
          argv: [],
          env: {
            ELECTRIC_TLS_CERT: ".certs/localhost+2.pem",
            ELECTRIC_TLS_KEY: ".certs/localhost+2-key.pem",
          },
          cwd: tmpDir,
        });
        assert.ok(explicit);
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });

  describe("HTTP/2 + TLS Red-Team Security, Streaming & Graceful Drain", () => {
    const H2_FORBIDDEN_HEADERS = [
      "connection",
      "keep-alive",
      "transfer-encoding",
      "upgrade",
      "proxy-connection",
    ] as const;

    const assertNoForbiddenH2Headers = (
      headers: http2.IncomingHttpHeaders,
      context: string
    ) => {
      for (const forbidden of H2_FORBIDDEN_HEADERS) {
        assert.equal(
          headers[forbidden],
          undefined,
          `${context}: forbidden HTTP/2 header "${forbidden}" must be omitted`
        );
      }
    };

    const bigRel: RelationInfo = { ...todosRel, oid: 4199, table: "big_h2" };
    const mediumRel: RelationInfo = {
      ...todosRel,
      oid: 4198,
      table: "medium_h2",
    };

    it("enforces RFC 9113 header hygiene, :authority/Host parsing, 413 limits, UTF-8 BOM, authorizeRequest cookies/SSE, and gzip RST_STREAM over h2c and TLS h2", async () => {
      for (const mode of ["h2c", "h2"] as const) {
        const authorizeCalls: string[] = [];
        let customSseCancelled = false;
        const server = await startElectricServer({
          port: 0,
          hostname: "127.0.0.1",
          tls:
            mode === "h2"
              ? { cert: TEST_TLS_CERT, key: TEST_TLS_KEY }
              : undefined,
          requestTimeoutMs: 120,
          authorizeRequest: (req) => {
            const url = new URL(req.url);
            authorizeCalls.push(url.pathname);
            if (url.searchParams.get("deny") === "cookies-forbidden") {
              const headers = new Headers({
                "content-type": "text/plain",
                connection: "keep-alive",
                "keep-alive": "timeout=5",
                "transfer-encoding": "chunked",
                upgrade: "h2c",
                "proxy-connection": "keep-alive",
              });
              headers.append("set-cookie", "a=1; Path=/");
              headers.append("set-cookie", "b=2; Path=/");
              return new Response("denied", { status: 403, headers });
            }
            if (url.searchParams.get("deny") === "sse") {
              const enc = new TextEncoder();
              const stream = new ReadableStream<Uint8Array>({
                start(controller) {
                  controller.enqueue(enc.encode("data: auth-sse-event\n\n"));
                },
                cancel() {
                  customSseCancelled = true;
                },
              });
              return new Response(stream, {
                status: 200,
                headers: {
                  "content-type": "text/event-stream; charset=utf-8",
                  connection: "keep-alive",
                  "keep-alive": "timeout=5",
                },
              });
            }
            return null;
          },
          snapshotProvider: {
            async queryTableSnapshot(def) {
              if (def.table === "medium_h2") {
                const rows: Record<string, string>[] = [];
                for (let i = 0; i < 2000; i++) {
                  rows.push({
                    id: String(i),
                    title: `med-${"m".repeat(120)}-${i}`,
                  });
                }
                return { relation: mediumRel, lsn: 300n, rows };
              }
              if (def.table === "big_h2") {
                const rows: Record<string, string>[] = [];
                for (let i = 0; i < 4000; i++) {
                  rows.push({
                    id: String(i),
                    title: `big-${"x".repeat(300)}-${i}`,
                  });
                }
                return { relation: bigRel, lsn: 300n, rows };
              }
              return {
                relation: todosRel,
                lsn: 300n,
                rows: [
                  { id: "1", title: "Alpha" },
                  { id: "2", title: "Beta" },
                ],
              };
            },
          },
        });

        const session =
          mode === "h2"
            ? http2.connect(server.url, {
                ca: TEST_TLS_CERT,
                servername: "localhost",
              })
            : http2.connect(server.url);

        try {
          // 1. Authority confusion & malformed :authority / Host
          for (const target of [
            "//evil.example/v1/shape?table=todos&offset=-1",
            "/\\evil.example/v1/shape?table=todos&offset=-1",
            "///v1/shape?table=todos&offset=-1",
          ]) {
            authorizeCalls.length = 0;
            const res = await h2Request(session, {
              ":method": "GET",
              ":path": target,
            });
            assert.equal(res.status, 404, `${mode} ${target}`);
            assertNoForbiddenH2Headers(res.headers, `${mode} 404`);
            assert.deepEqual(authorizeCalls, []);
          }

          const badPortAuth = await h2Request(session, {
            ":method": "GET",
            ":path": "/v1/shape?table=todos&offset=-1",
            ":authority": "example.com:99999",
          });
          assert.equal(badPortAuth.status, 400);
          assert.equal(badPortAuth.headers["access-control-allow-origin"], "*");
          assertNoForbiddenH2Headers(badPortAuth.headers, `${mode} 400 bad port`);

          const mismatchedHost = await h2Request(session, {
            ":method": "GET",
            ":path": "/v1/shape?table=todos&offset=-1",
            ":authority": `127.0.0.1:${server.port}`,
            host: "evil.example",
          });
          assert.equal(mismatchedHost.status, 400);
          assert.equal(
            mismatchedHost.headers["access-control-allow-origin"],
            "*"
          );
          assertNoForbiddenH2Headers(
            mismatchedHost.headers,
            `${mode} 400 mismatched host`
          );

          // Node nghttp2 rejects slash-containing `:authority` at the frame layer with
          // NGHTTP2_PROTOCOL_ERROR; Bun forwards to JS where parseRequestTarget returns 400.
          authorizeCalls.length = 0;
          let smuggledRes: {
            status: number;
            headers: http2.IncomingHttpHeaders;
            body: string;
          } | null = null;
          let smuggledErr: NodeJS.ErrnoException | null = null;
          try {
            smuggledRes = await h2Request(session, {
              ":method": "GET",
              ":path": "/x&table=todos&offset=-1",
              ":authority": "example.com/v1/shape?",
            });
          } catch (err) {
            smuggledErr = err as NodeJS.ErrnoException;
          }
          if (smuggledRes) {
            assert.equal(smuggledRes.status, 400);
            assert.equal(
              smuggledRes.headers["access-control-allow-origin"],
              "*"
            );
            assertNoForbiddenH2Headers(
              smuggledRes.headers,
              `${mode} 400 smuggled authority`
            );
          } else {
            assert.equal(smuggledErr?.code, "ERR_HTTP2_STREAM_ERROR");
          }
          assert.deepEqual(authorizeCalls, []);

          // 2. Multi-Set-Cookie + forbidden header stripping on custom authorizeRequest response
          const deniedRes = await h2Request(session, {
            ":method": "GET",
            ":path": "/v1/shape?table=todos&offset=-1&deny=cookies-forbidden",
          });
          assert.equal(deniedRes.status, 403);
          assertNoForbiddenH2Headers(
            deniedRes.headers,
            `${mode} custom auth 403`
          );
          assert.deepEqual(deniedRes.headers["set-cookie"], [
            "a=1; Path=/",
            "b=2; Path=/",
          ]);
          assert.equal(deniedRes.body, "denied");

          // 3. Open text/event-stream from authorizeRequest over HTTP/2 (including backpressure) + abort cancellation
          customSseCancelled = false;
          await new Promise<void>((resolve, reject) => {
            const req = session.request({
              ":method": "GET",
              ":path": "/v1/shape?table=todos&offset=-1&deny=sse",
            });
            let headers: http2.IncomingHttpHeaders = {};
            let acc = "";
            req.on("response", (h) => {
              headers = h;
            });
            req.on("data", (chunk) => {
              acc += Buffer.isBuffer(chunk)
                ? chunk.toString("utf8")
                : String(chunk);
              if (acc.includes("auth-sse-event")) {
                assert.equal(Number(headers[":status"]), 200);
                assertNoForbiddenH2Headers(headers, `${mode} custom sse`);
                req.close();
                resolve();
              }
            });
            req.on("error", reject);
            req.end();
          });
          await new Promise((r) => setTimeout(r, 30));
          assert.equal(
            customSseCancelled,
            true,
            `${mode}: cancelling H2 SSE stream must cancel authorizeRequest ReadableStream`
          );

          // 3b. Backpressured live_sse=true over HTTP/2 (> 256 KiB batch while client pauses reads)
          const sseInit = await h2Request(session, {
            ":method": "GET",
            ":path": "/v1/shape?table=todos&offset=-1",
          });
          assert.equal(sseInit.status, 200);
          const sseHandle = String(sseInit.headers[SHAPE_HANDLE_HEADER]);
          const sseOffset = String(sseInit.headers[CHUNK_LAST_OFFSET_HEADER]);
          // Apply 40 updates (~256+ KiB) before subscribing via SSE, and pause reader briefly
          const bigTitle = "bp-" + "z".repeat(7000);
          for (let i = 0; i < 40; i++) {
            server.shapeManager.applyTransaction({
              xid: 5000 + i + (mode === "h2" ? 1000 : 0),
              lsn: BigInt(10_000 + i + (mode === "h2" ? 1000 : 0)),
              commitTimestampUs: BigInt(10_000 + i),
              changes: [
                {
                  kind: "insert",
                  relation: todosRel,
                  newRow: { id: String(100 + i), title: `${bigTitle}-${i}` },
                },
              ],
            });
          }
          const bpSseBody = await new Promise<string>((resolve, reject) => {
            const req = session.request({
              ":method": "GET",
              ":path": `/v1/shape?table=todos&handle=${encodeURIComponent(sseHandle)}&offset=${encodeURIComponent(sseOffset)}&live=true&live_sse=true`,
            });
            let headers: http2.IncomingHttpHeaders = {};
            let acc = "";
            let pausedOnce = false;
            req.on("response", (h) => {
              headers = h;
            });
            req.on("data", (chunk) => {
              acc += Buffer.isBuffer(chunk)
                ? chunk.toString("utf8")
                : String(chunk);
              if (!pausedOnce) {
                pausedOnce = true;
                req.pause();
                setTimeout(() => req.resume(), 40);
              }
              if (acc.includes('"control":"up-to-date"')) {
                assert.equal(Number(headers[":status"]), 200);
                assertNoForbiddenH2Headers(headers, `${mode} backpressured sse`);
                req.close();
                resolve(acc);
              }
            });
            req.on("error", reject);
            req.end();
          });
          assert.ok(bpSseBody.includes(`${bigTitle}-39`));

          // 4. UTF-8 BOM stripping on POST /v1/shape over HTTP/2
          const bomPayload = Buffer.concat([
            Buffer.from([0xef, 0xbb, 0xbf]),
            Buffer.from(
              JSON.stringify({ where: "id = $1", params: { "1": "1" } }),
              "utf8"
            ),
          ]);
          const bomRes = await new Promise<{
            status: number;
            body: string;
          }>((resolve, reject) => {
            const req = session.request({
              ":method": "POST",
              ":path": "/v1/shape?table=todos&offset=-1",
              "content-type": "application/json",
            });
            let status = 0;
            const chunks: Buffer[] = [];
            req.on("response", (h) => {
              status = Number(h[":status"] ?? 0);
            });
            req.on("data", (c) =>
              chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
            );
            req.on("end", () =>
              resolve({
                status,
                body: Buffer.concat(chunks).toString("utf8"),
              })
            );
            req.on("error", reject);
            req.end(bomPayload);
          });
          assert.equal(bomRes.status, 200, `${mode} UTF-8 BOM POST`);
          assert.equal(
            ((JSON.parse(bomRes.body) as { data: unknown[] }).data ?? [])
              .length,
            1
          );

          // Also verify HTTP/1.1 UTF-8 BOM POST parity on h2c cleartext server
          if (mode === "h2c") {
            const h1BomRes = await fetch(
              `${server.url}/v1/shape?table=todos&offset=-1`,
              {
                method: "POST",
                headers: { "content-type": "application/json" },
                body: bomPayload,
              }
            );
            assert.equal(h1BomRes.status, 200);
            const h1BomJson = (await h1BomRes.json()) as { data: unknown[] };
            assert.equal(h1BomJson.data.length, 1);
          }

          // Stalled POST body over HTTP/2 triggers requestTimeoutMs -> 408
          const h2StalledPost = await new Promise<{
            status: number;
            headers: http2.IncomingHttpHeaders;
            body: string;
          }>((resolve, reject) => {
            const req = session.request({
              ":method": "POST",
              ":path": "/v1/shape?table=todos&offset=-1",
              "content-type": "application/json",
            });
            let headers: http2.IncomingHttpHeaders = {};
            const chunks: Buffer[] = [];
            req.on("response", (h) => {
              headers = h;
            });
            req.on("data", (c) =>
              chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
            );
            req.on("end", () =>
              resolve({
                status: Number(headers[":status"] ?? 0),
                headers,
                body: Buffer.concat(chunks).toString("utf8"),
              })
            );
            req.on("error", reject);
            req.write('{"where":');
          });
          assert.equal(h2StalledPost.status, 408);
          assertNoForbiddenH2Headers(h2StalledPost.headers, `${mode} 408`);

          // 5. POST /v1/shape > 1 MiB -> 413 (both immediate and multi-chunk exceeding flow-control window)
          // Exercise declared length without racing the 120 ms stalled-body timer.
          // The streaming case below still enforces the limit without a length.
          const oversizedBody = `{"where":"${"a".repeat(1024 * 1024 + 64)}"}`;
          const oversizedSingle = await h2Request(
            session,
            {
              ":method": "POST",
              ":path": "/v1/shape?table=todos&offset=-1",
              "content-type": "application/json",
              "content-length": Buffer.byteLength(oversizedBody),
            },
            oversizedBody
          );
          assert.equal(oversizedSingle.status, 413);
          assertNoForbiddenH2Headers(oversizedSingle.headers, `${mode} 413`);
          assert.deepEqual(JSON.parse(oversizedSingle.body), {
            error: "Payload too large",
          });

          const oversizedStreaming = await new Promise<{
            status: number;
            body: string;
          }>((resolve, reject) => {
            const req = session.request({
              ":method": "POST",
              ":path": "/v1/shape?table=todos&offset=-1",
              "content-type": "application/json",
            });
            let status = 0;
            const chunks: Buffer[] = [];
            req.on("response", (h) => {
              status = Number(h[":status"] ?? 0);
            });
            req.on("data", (c) =>
              chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
            );
            req.on("end", () =>
              resolve({
                status,
                body: Buffer.concat(chunks).toString("utf8"),
              })
            );
            req.on("error", reject);
            req.write("a".repeat(600 * 1024));
            setTimeout(() => {
              if (!req.closed && !req.destroyed) {
                req.write("b".repeat(600 * 1024));
                setTimeout(() => {
                  if (!req.closed && !req.destroyed) req.end();
                }, 25);
              }
            }, 15);
          });
          assert.equal(oversizedStreaming.status, 413);
          assert.deepEqual(JSON.parse(oversizedStreaming.body), {
            error: "Payload too large",
          });

          // 6. Medium (>512 rows, <=1 MiB) one-shot gzip & Large (>1 MiB) streaming gzip over HTTP/2
          for (const table of ["medium_h2", "big_h2"] as const) {
            const expectedCount = table === "medium_h2" ? 2000 : 4000;
            const gzRes = await new Promise<{
              status: number;
              headers: http2.IncomingHttpHeaders;
              raw: Buffer;
            }>((resolve, reject) => {
              const req = session.request({
                ":method": "GET",
                ":path": `/v1/shape?table=${table}&offset=-1`,
                "accept-encoding": "gzip",
              });
              let headers: http2.IncomingHttpHeaders = {};
              const chunks: Buffer[] = [];
              req.on("response", (h) => {
                headers = h;
              });
              req.on("data", (c) =>
                chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
              );
              req.on("end", () =>
                resolve({
                  status: Number(headers[":status"] ?? 0),
                  headers,
                  raw: Buffer.concat(chunks),
                })
              );
              req.on("error", reject);
              req.end();
            });
            assert.equal(gzRes.status, 200);
            assert.equal(gzRes.headers["content-encoding"], "gzip");
            assertNoForbiddenH2Headers(gzRes.headers, `${mode} gzip ${table}`);
            const decoded = JSON.parse(
              zlib.gunzipSync(gzRes.raw).toString("utf8")
            ) as unknown[];
            assert.equal(decoded.length, expectedCount);
          }

          // 7. Mid-stream gzip failure must send RST_STREAM(INTERNAL_ERROR), never clean close
          const origCreateGzip = Object.getOwnPropertyDescriptor(
            zlib,
            "createGzip"
          )!;
          let slicesSeen = 0;
          Object.defineProperty(zlib, "createGzip", {
            configurable: true,
            writable: true,
            value: () =>
              new Transform({
                transform(chunk, _enc, cb) {
                  if (slicesSeen++ === 0) cb(null, chunk);
                  else cb(new Error("simulated h2 gzip failure"));
                },
              }),
          });
          try {
            const failedStream = await new Promise<{
              status: number;
              ended: boolean;
              errorCode: string | null;
              rstCode: number;
            }>((resolve) => {
              const req = session.request({
                ":method": "GET",
                ":path": "/v1/shape?table=big_h2&offset=-1",
                "accept-encoding": "gzip",
              });
              let status = 0;
              let ended = false;
              let errorCode: string | null = null;
              req.on("response", (h) => {
                status = Number(h[":status"] ?? 0);
              });
              req.resume();
              req.on("end", () => {
                ended = true;
              });
              req.on("error", (err: NodeJS.ErrnoException) => {
                errorCode = err.code ?? err.message;
              });
              req.on("close", () => {
                resolve({
                  status,
                  ended,
                  errorCode,
                  rstCode: req.rstCode,
                });
              });
              req.end();
            });
            assert.equal(failedStream.status, 200);
            assert.ok(slicesSeen >= 2);
            assert.equal(
              failedStream.ended,
              false,
              `${mode}: truncated gzip stream must NOT emit clean 'end'`
            );
            assert.equal(failedStream.errorCode, "ERR_HTTP2_STREAM_ERROR");
            assert.notEqual(failedStream.rstCode, 0);
          } finally {
            Object.defineProperty(zlib, "createGzip", origCreateGzip);
          }
        } finally {
          session.close();
          await server.stop();
        }
      }
    });

    it("handles 1-byte TCP fragmentation of the full 24-byte h2c preface", async () => {
      const server = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        headersTimeoutMs: 5_000,
        snapshotProvider: {
          async queryTableSnapshot() {
            return {
              relation: todosRel,
              lsn: 100n,
              rows: [{ id: "1", title: "Alpha" }],
            };
          },
        },
      });

      try {
        const h2WireResponse = await new Promise<Buffer>((resolve, reject) => {
          const sock = net.connect(server.port, "127.0.0.1", () => {
            const preface = Buffer.from("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
            // Empty client SETTINGS frame (9 bytes)
            const settings = Buffer.from([0, 0, 0, 4, 0, 0, 0, 0, 0]);
            // Stream 1 HEADERS (END_STREAM | END_HEADERS):
            // :method GET (0x82), :scheme http (0x86), :path /v1/health, :authority 127.0.0.1
            const pathVal = Buffer.from("/v1/health");
            const authVal = Buffer.from("127.0.0.1");
            const hpack = Buffer.concat([
              Buffer.from([0x82, 0x86, 0x04, pathVal.length]),
              pathVal,
              Buffer.from([0x01, authVal.length]),
              authVal,
            ]);
            const headersFrame = Buffer.concat([
              Buffer.from([
                (hpack.length >> 16) & 0xff,
                (hpack.length >> 8) & 0xff,
                hpack.length & 0xff,
                0x01, // HEADERS
                0x05, // END_STREAM | END_HEADERS
                0,
                0,
                0,
                1, // Stream 1
              ]),
              hpack,
            ]);
            const wire = Buffer.concat([preface, settings, headersFrame]);
            let offset = 0;
            const sendNextByte = () => {
              if (offset >= wire.length || sock.destroyed) return;
              sock.write(wire.subarray(offset, offset + 1));
              offset++;
              setTimeout(sendNextByte, 1);
            };
            sendNextByte();
          });
          const chunks: Buffer[] = [];
          sock.on("data", (c) => {
            chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
            const joined = Buffer.concat(chunks);
            if (joined.toString("utf8").includes('{"status":"active"}')) {
              sock.destroy();
              resolve(joined);
            }
          });
          sock.on("error", reject);
          setTimeout(() => {
            sock.destroy();
            reject(new Error("Timed out waiting for fragmented h2c response"));
          }, 4000).unref?.();
        });
        assert.ok(
          h2WireResponse.toString("utf8").includes('{"status":"active"}')
        );
      } finally {
        await server.stop();
      }
    });

    it("times out stalled <14-byte, 14..23-byte, 0-byte, and handshake-stalled connections without leaking sockets", async () => {
      const server = await startElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        headersTimeoutMs: 75,
        requestTimeoutMs: 100,
        keepAliveTimeoutMs: 120,
        snapshotProvider: {
          async queryTableSnapshot() {
            return {
              relation: todosRel,
              lsn: 100n,
              rows: [{ id: "1", title: "Alpha" }],
            };
          },
        },
      });

      try {
        const expectClosed = (payload?: Buffer | string, endHalf = false) =>
          new Promise<{ closedAt: number; data: string }>((resolve, reject) => {
            const started = Date.now();
            const chunks: Buffer[] = [];
            const sock = net.connect(server.port, "127.0.0.1", () => {
              if (payload !== undefined) sock.write(payload);
              if (endHalf) sock.end();
            });
            sock.on("data", (c) =>
              chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
            );
            sock.on("error", () => {});
            sock.on("close", () =>
              resolve({
                closedAt: Date.now() - started,
                data: Buffer.concat(chunks).toString("utf8"),
              })
            );
            setTimeout(
              () => reject(new Error("Slowloris socket leaked open")),
              1500
            ).unref?.();
          });

        const [
          zeroBytes,
          oneByteP,
          partialSix,
          partialEighteen,
          prefaceNoSettings,
          halfClosed,
        ] = await Promise.all([
          expectClosed(undefined),
          expectClosed("P"),
          expectClosed("PRI * "),
          expectClosed("PRI * HTTP/2.0\r\n\r\n"),
          expectClosed("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"),
          expectClosed("PRI", true),
        ]);

        assert.ok(zeroBytes.closedAt < 1000);
        assert.ok(oneByteP.data.startsWith("HTTP/1.1 408 "));
        assert.ok(partialSix.closedAt < 1000);
        assert.ok(partialEighteen.closedAt < 1000);
        assert.ok(prefaceNoSettings.closedAt < 1000);
        assert.ok(halfClosed.closedAt < 1000);
      } finally {
        const stopStarted = Date.now();
        await server.stop();
        assert.ok(
          Date.now() - stopStarted < 500,
          "server.stop() should finish immediately with zero leaked slowloris sockets"
        );
      }
    });

    it("gracefully drains active HTTP/2 long-poll & SSE streams with GOAWAY + 503 during server.stop() without forbidden connection headers", async () => {
      for (const mode of ["h2c", "h2"] as const) {
        const server = await startElectricServer({
          port: 0,
          hostname: "127.0.0.1",
          tls:
            mode === "h2"
              ? { cert: TEST_TLS_CERT, key: TEST_TLS_KEY }
              : undefined,
          livePollTimeoutMs: 60_000,
          sseTimeoutMs: 60_000,
          sseHeartbeatIntervalMs: 30_000,
          drainTimeoutMs: 2_000,
          snapshotProvider: {
            async queryTableSnapshot() {
              return {
                relation: todosRel,
                lsn: 400n,
                rows: [{ id: "1", title: "Drain H2" }],
              };
            },
          },
        });

        const session =
          mode === "h2"
            ? http2.connect(server.url, {
                ca: TEST_TLS_CERT,
                servername: "localhost",
              })
            : http2.connect(server.url);

        let goawayCount = 0;
        session.on("goaway", () => {
          goawayCount++;
        });
        session.on("error", () => {});

        const initRes = await h2Request(session, {
          ":method": "GET",
          ":path": "/v1/shape?table=todos&offset=-1",
        });
        assert.equal(initRes.status, 200);
        const handle = String(initRes.headers[SHAPE_HANDLE_HEADER]);
        const offset = String(initRes.headers[CHUNK_LAST_OFFSET_HEADER]);

        // Open active long-poll + active SSE stream over the same HTTP/2 session
        const pollPromise = h2Request(session, {
          ":method": "GET",
          ":path": `/v1/shape?table=todos&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(offset)}&live=true`,
        });

        const ssePromise = new Promise<{
          status: number;
          headers: http2.IncomingHttpHeaders;
          body: string;
        }>((resolve, reject) => {
          const req = session.request({
            ":method": "GET",
            ":path": `/v1/shape?table=todos&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(offset)}&live=true&live_sse=true`,
          });
          let headers: http2.IncomingHttpHeaders = {};
          const chunks: Buffer[] = [];
          req.on("response", (h) => {
            headers = h;
          });
          req.on("data", (c) =>
            chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c))
          );
          req.on("end", () =>
            resolve({
              status: Number(headers[":status"] ?? 0),
              headers,
              body: Buffer.concat(chunks).toString("utf8"),
            })
          );
          req.on("error", reject);
          req.end();
        });

        await new Promise((r) => setTimeout(r, 80));

        const stopStarted = Date.now();
        const stopPromise = server.stop();

        // While draining, a separate H2 connection receives 503 with NO forbidden connection header
        const drainCheckSess =
          mode === "h2"
            ? http2.connect(server.url, {
                ca: TEST_TLS_CERT,
                servername: "localhost",
              })
            : http2.connect(server.url);
        drainCheckSess.on("error", () => {});
        let drainResponses:
          | [
              { status: number; headers: http2.IncomingHttpHeaders; body: string },
              { status: number; headers: http2.IncomingHttpHeaders; body: string },
            ]
          | null = null;
        try {
          drainResponses = await Promise.all([
            h2Request(drainCheckSess, {
              ":method": "GET",
              ":path": "/v1/shape?table=todos&offset=-1",
            }),
            h2Request(drainCheckSess, {
              ":method": "GET",
              ":path": "/v1/health",
            }),
          ]);
        } catch {
          // Listener may close immediately after in-flight drains
        } finally {
          drainCheckSess.close();
        }
        assert.ok(
          drainResponses,
          `${mode}: expected draining 503 responses before listener closed`
        );
        const [drainShape, drainHealth] = drainResponses;
        assert.equal(drainShape.status, 503);
        assertNoForbiddenH2Headers(drainShape.headers, `${mode} draining 503`);
        assert.equal(drainHealth.status, 503);
        assertNoForbiddenH2Headers(
          drainHealth.headers,
          `${mode} draining health 503`
        );
        assert.deepEqual(JSON.parse(drainHealth.body), {
          status: "draining",
        });

        const [pollRes, sseRes] = await Promise.all([pollPromise, ssePromise]);
        await stopPromise;

        assert.ok(
          Date.now() - stopStarted < 2_000,
          `${mode}: stop() must drain quickly without waiting 60s live timeouts`
        );
        assert.ok(goawayCount >= 1, `${mode}: expected GOAWAY on stop()`);

        assert.equal(pollRes.status, 200);
        assertNoForbiddenH2Headers(pollRes.headers, `${mode} drained poll`);
        const pollMsgs = JSON.parse(pollRes.body) as Array<{
          headers: { control?: string };
        }>;
        assert.equal(pollMsgs.at(-1)?.headers.control, "up-to-date");

        assert.equal(sseRes.status, 200);
        assertNoForbiddenH2Headers(sseRes.headers, `${mode} drained sse`);
        assert.match(sseRes.body, /"control":"up-to-date"/);
        assert.doesNotMatch(sseRes.body, /: keep-alive/);

        session.close();
      }
    });
  });
});
