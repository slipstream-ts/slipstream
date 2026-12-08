import assert from "node:assert/strict";
import fs from "node:fs";
import http2 from "node:http2";
import https from "node:https";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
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
});
