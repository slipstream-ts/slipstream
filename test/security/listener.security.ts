/**
 * The server's own HTTPS port (`SLIPSTREAM_TLS_CERT` and `SLIPSTREAM_TLS_KEY`, or `SLIPSTREAM_HTTPS`).
 *
 * `tls.security.ts` covers the connection from the server to Postgres. This file covers
 * the other side: what a client, or someone on the network path, can make the listener do.
 * It must refuse old protocol versions and cipher suites without encryption or without
 * authentication, never answer a request that arrives unencrypted, keep enforcing the
 * secret on both HTTP versions, and refuse to start rather than fall back to plain HTTP
 * when its TLS settings are wrong.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import http2 from "node:http2";
import net from "node:net";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import tls from "node:tls";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import {
  brief,
  dropReplicationObjects,
  Findings,
  knownGap,
  openAdmin,
  request,
  sleep,
  StartupFailure,
  StartupTimeout,
  TargetServer,
  uniqueTag,
} from "./harness.ts";
import { makeCertificates, opensslAvailable, type TestCertificates } from "./tls-certs.ts";

const pgAvailable = await probeLivePostgres();
const runnable = pgAvailable && opensslAvailable();

const HTTPS_TYPO = "#93";

const SECRET = "listener-secret-0b6f2d";

interface Handshake {
  ok: boolean;
  /** Protocol version, cipher suite and application protocol when the handshake completed; the error otherwise. */
  detail: string;
  alpn?: string | false | null;
}

/** One TLS handshake with the options given. Never throws. */
function handshake(port: number, options: tls.ConnectionOptions): Promise<Handshake> {
  return new Promise((resolve) => {
    let sock: tls.TLSSocket;
    const timer = setTimeout(() => {
      sock?.destroy();
      resolve({ ok: false, detail: "no answer in 3 s" });
    }, 3_000);
    try {
      sock = tls.connect({ host: "127.0.0.1", port, rejectUnauthorized: false, ...options }, () => {
        clearTimeout(timer);
        const result = { ok: true, detail: `${sock.getProtocol()} ${sock.getCipher().name}`, alpn: sock.alpnProtocol };
        sock.destroy();
        resolve(result);
      });
    } catch (err) {
      // The local TLS library cannot even offer this: nothing to test against the server.
      clearTimeout(timer);
      resolve({ ok: false, detail: `not offered: ${(err as Error).message}` });
      return;
    }
    sock.on("error", (err: NodeJS.ErrnoException) => {
      clearTimeout(timer);
      resolve({ ok: false, detail: err.code ?? err.message });
    });
  });
}

/** One HTTP/1.1 request over TLS. Returns the status line's code and the whole answer. */
function overTls(port: number, target: string, headers: Record<string, string> = {}): Promise<{ status: number; raw: string }> {
  return new Promise((resolve) => {
    let raw = "";
    const done = (): void => resolve({ status: Number(/^HTTP\/1\.1 (\d{3})/.exec(raw)?.[1] ?? 0), raw });
    const sock = tls.connect({ host: "127.0.0.1", port, rejectUnauthorized: false, ALPNProtocols: ["http/1.1"] }, () => {
      let head = `GET ${target} HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nConnection: close\r\n`;
      for (const [name, value] of Object.entries(headers)) head += `${name}: ${value}\r\n`;
      sock.write(`${head}\r\n`);
    });
    sock.setTimeout(5_000, () => sock.destroy());
    sock.on("data", (d: Buffer) => (raw += d.toString("latin1")));
    sock.on("close", done);
    sock.on("error", done);
  });
}

/** One HTTP/2 request over TLS. Status 0 when the connection could not be made. */
function overHttp2(port: number, target: string, headers: Record<string, string> = {}): Promise<{ status: number; body: string }> {
  return new Promise((resolve) => {
    const session = http2.connect(`https://127.0.0.1:${port}`, { rejectUnauthorized: false });
    const timer = setTimeout(() => {
      session.destroy();
      resolve({ status: 0, body: "" });
    }, 5_000);
    session.on("error", () => {
      clearTimeout(timer);
      resolve({ status: 0, body: "" });
    });
    const req = session.request({ ":path": target, ...headers });
    let status = 0;
    let body = "";
    req.on("response", (h) => (status = Number(h[":status"])));
    req.on("data", (d: Buffer) => (body += d.toString()));
    req.on("end", () => {
      clearTimeout(timer);
      session.close();
      resolve({ status, body });
    });
    req.end();
  });
}

describe("the HTTPS port", { skip: !runnable }, () => {
  let certs: TestCertificates;
  let server: TargetServer;
  let port: number;

  before(async () => {
    certs = makeCertificates();
    server = await TargetServer.start({
      env: { SLIPSTREAM_SECRET: SECRET, SLIPSTREAM_TLS_CERT: certs.good.certPath, SLIPSTREAM_TLS_KEY: certs.good.keyPath },
      https: true,
    });
    port = server.port;
  });

  after(async () => {
    await server?.stop();
    const admin = await openAdmin();
    await server?.dropReplicationObjects(admin);
    await admin.close().catch(() => {});
    certs?.cleanup();
  });

  it("presents the configured certificate, which a client that trusts its authority accepts", async () => {
    const trusted = await handshake(port, { ca: fs.readFileSync(certs.caPath), servername: "localhost", rejectUnauthorized: true });
    assert.ok(trusted.ok, `a client that trusts the authority was refused: ${trusted.detail}`);
    const stranger = await handshake(port, { ca: fs.readFileSync(certs.rogueCaPath), servername: "localhost", rejectUnauthorized: true });
    assert.ok(!stranger.ok, "a client that trusts only another authority accepted the certificate");
  });

  it("never answers a request that arrives unencrypted", async () => {
    const findings = new Findings();
    for (const target of ["/v1/health", `/v1/shape?table=t&offset=-1&secret=${SECRET}`, "/"]) {
      const res = await request(port, target, { timeoutMs: 2_000 });
      // No status line, no JSON: at most a TLS alert, which is not text.
      if (res.status !== 0 || /HTTP\/|\{/.test(res.raw)) findings.add(`GET ${target} in plain HTTP was answered: ${brief(res.raw)}`);
    }
    findings.assertNone("the TLS port answered plain HTTP");
  });

  it("refuses TLS 1.0 and 1.1 and accepts 1.2 and 1.3", async () => {
    for (const version of ["TLSv1", "TLSv1.1"] as const) {
      const old = await handshake(port, { minVersion: version, maxVersion: version, ciphers: "DEFAULT:@SECLEVEL=0" });
      assert.ok(!old.ok, `${version} was accepted: ${old.detail}`);
    }
    for (const version of ["TLSv1.2", "TLSv1.3"] as const) {
      const current = await handshake(port, { minVersion: version, maxVersion: version });
      assert.ok(current.ok, `${version} was refused: ${current.detail}`);
      assert.ok(current.detail.startsWith(version), `asked for ${version}, got ${current.detail}`);
    }
  });

  it("refuses cipher suites without encryption, without authentication, or long broken", async () => {
    const findings = new Findings();
    // Each list offers only suites of one weak kind; @SECLEVEL=0 lets the client offer them at all.
    const weak = ["eNULL", "aNULL", "EXPORT", "RC4", "3DES", "DES", "MD5", "PSK", "SRP", "ADH-AES128-SHA", "AECDH-AES128-SHA", "NULL-SHA256"];
    let offered = 0;
    for (const suites of weak) {
      const res = await handshake(port, { maxVersion: "TLSv1.2", ciphers: `${suites}:@SECLEVEL=0` });
      if (res.detail.startsWith("not offered")) continue;
      offered++;
      if (res.ok) findings.add(`a client offering only ${suites} was accepted with ${res.detail}`);
    }
    assert.ok(offered >= 3, "the local TLS library could offer too few weak suites for this test to mean anything");
    findings.assertNone("weak cipher suites accepted");
    // The check can tell yes from no: a modern suite of the same protocol version is accepted.
    const modern = await handshake(port, { maxVersion: "TLSv1.2", ciphers: "ECDHE-ECDSA-AES128-GCM-SHA256" });
    assert.ok(modern.ok, `a modern TLS 1.2 suite was refused: ${modern.detail}`);
  });

  it("speaks HTTP/2 and HTTP/1.1 and refuses an application protocol it does not know", async () => {
    assert.equal((await handshake(port, { ALPNProtocols: ["h2"] })).alpn, "h2");
    assert.equal((await handshake(port, { ALPNProtocols: ["http/1.1"] })).alpn, "http/1.1");
    const unknown = await handshake(port, { ALPNProtocols: ["spdy/3"] });
    assert.ok(!unknown.ok, `a client that speaks only spdy/3 was accepted: ${unknown.detail}`);
  });

  it("enforces the secret on both HTTP versions", async () => {
    const target = "/v1/shape?table=listener_no_such_table&offset=-1";
    const auth = { authorization: `Bearer ${SECRET}` };
    assert.equal((await overTls(port, target)).status, 401, "HTTP/1.1 without the secret");
    assert.equal((await overTls(port, target, { authorization: "Bearer wrong" })).status, 401, "HTTP/1.1 with a wrong secret");
    assert.equal((await overHttp2(port, target)).status, 401, "HTTP/2 without the secret");
    assert.equal((await overHttp2(port, target, { authorization: "Bearer wrong" })).status, 401, "HTTP/2 with a wrong secret");
    // With the secret the request gets as far as the table lookup.
    const h1 = await overTls(port, target, auth);
    const h2 = await overHttp2(port, target, auth);
    assert.ok(h1.status !== 401 && h1.status !== 0, `HTTP/1.1 with the secret: ${h1.status}`);
    assert.equal(h2.status, h1.status, "HTTP/2 and HTTP/1.1 disagree about the same request");
  });

  it("stays responsive with 1,000 connections that never start the handshake", async () => {
    const sockets: net.Socket[] = [];
    try {
      for (let i = 0; i < 1_000; i++) {
        const sock = net.connect(port, "127.0.0.1");
        sock.on("error", () => {});
        sockets.push(sock);
      }
      await sleep(1_000);
      for (let i = 0; i < 5; i++) {
        const health = await server.health(2_000);
        assert.ok(health.ok, "the health check over TLS failed while 1,000 silent connections were open");
        assert.ok(health.ms < 1_000, `the health check took ${Math.round(health.ms)} ms`);
        await sleep(100);
      }
    } finally {
      for (const sock of sockets) sock.destroy();
    }
  });

  it("does not write the private key to its log", () => {
    const key = fs.readFileSync(certs.good.keyPath, "utf8");
    const body = key.split("\n").filter((line) => line && !line.startsWith("-----"));
    assert.ok(body.length > 0, "could not read the key to look for");
    assert.ok(!server.logs().includes("PRIVATE KEY"), "the log contains a PEM private key header");
    assert.ok(!server.logs().includes(body[0]!), "the log contains the first line of the private key");
  });
});

describe("the HTTPS port: wrong settings", { skip: !runnable }, () => {
  let certs: TestCertificates;
  let admin: PostgresWireClient;

  before(async () => {
    certs = makeCertificates();
    fs.writeFileSync(path.join(certs.dir, "garbage.pem"), "this is not a certificate\n");
    admin = await openAdmin();
  });

  after(async () => {
    await admin?.close().catch(() => {});
    certs?.cleanup();
  });

  /**
   * Starts a server with these settings. Returns "refused" when it exits with an error,
   * "tls" when it serves TLS, and "plain" when it serves plain HTTP. `probe` is the kind of
   * health check to try: the answer comes at once when it matches what the server does.
   */
  async function outcome(env: Record<string, string>, probe: "tls" | "plain" = "tls"): Promise<"refused" | "tls" | "plain"> {
    let server: TargetServer | undefined;
    // A start that fails returns no server to clean up after, so the name is chosen here.
    const streamId = `sec_${uniqueTag()}`;
    try {
      server = await TargetServer.start({ env: { SLIPSTREAM_SECRET: SECRET, ...env }, https: probe === "tls", startTimeoutMs: 4_000, streamId });
      return probe;
    } catch (err) {
      if (err instanceof StartupFailure) {
        assert.notEqual(err.exitCode, 0, "the server gave up but reported success");
        return "refused";
      }
      // Alive, but never healthy the way it was asked: it is serving the other kind.
      assert.ok(err instanceof StartupTimeout, String(err));
      return probe === "tls" ? "plain" : "tls";
    } finally {
      await server?.stop();
      await dropReplicationObjects(admin, streamId);
    }
  }

  it("refuses to start with half a key pair, unreadable files, or a key that does not match", async () => {
    const good = certs.good;
    const cases: Array<[string, Record<string, string>]> = [
      ["a certificate without a key", { SLIPSTREAM_TLS_CERT: good.certPath }],
      ["a key without a certificate", { SLIPSTREAM_TLS_KEY: good.keyPath }],
      ["files that do not exist", { SLIPSTREAM_TLS_CERT: "/nonexistent/cert.pem", SLIPSTREAM_TLS_KEY: "/nonexistent/key.pem" }],
      ["a certificate file that is not a certificate", { SLIPSTREAM_TLS_CERT: path.join(certs.dir, "garbage.pem"), SLIPSTREAM_TLS_KEY: good.keyPath }],
      ["a key that belongs to another certificate", { SLIPSTREAM_TLS_CERT: good.certPath, SLIPSTREAM_TLS_KEY: certs.wrongHost.keyPath }],
      ["SLIPSTREAM_HTTPS=true with no certificate to be found", { SLIPSTREAM_HTTPS: "true" }],
    ];
    const findings = new Findings();
    for (const [name, env] of cases) {
      const result = await outcome(env);
      if (result !== "refused") findings.add(`${name}: the server started and serves ${result === "plain" ? "plain HTTP" : "TLS"}`);
    }
    findings.assertNone("the server started with TLS settings that cannot work");
  });

  it(
    "refuses to start when SLIPSTREAM_HTTPS has a value it does not understand",
    knownGap(`only "true" and "1" turn HTTPS on; TRUE, yes, on and any other value are read as "off" and the server serves plain HTTP (${HTTPS_TYPO})`),
    async () => {
      const findings = new Findings();
      for (const value of ["TRUE", "yes", "on", "enabled", "ture"]) {
        const result = await outcome({ SLIPSTREAM_HTTPS: value }, "plain");
        if (result !== "refused") findings.add(`SLIPSTREAM_HTTPS=${value}: the server started and serves ${result === "plain" ? "plain HTTP" : "TLS"}`);
      }
      findings.assertNone("a mistyped SLIPSTREAM_HTTPS was not rejected");
    }
  );

  it("with HTTP/2 switched off, serves HTTP/1.1 over TLS only", async () => {
    const server = await TargetServer.start({
      env: { SLIPSTREAM_SECRET: SECRET, SLIPSTREAM_TLS_CERT: certs.good.certPath, SLIPSTREAM_TLS_KEY: certs.good.keyPath, SLIPSTREAM_HTTP2: "false" },
      https: true,
    });
    try {
      const both = await handshake(server.port, { ALPNProtocols: ["h2", "http/1.1"] });
      // Node answers "http/1.1"; Bun completes the handshake without naming a protocol.
      assert.ok(both.ok && both.alpn !== "h2", `offered h2 and http/1.1, the server chose ${String(both.alpn)} (${both.detail})`);
      assert.equal((await request(server.port, "/v1/health", { timeoutMs: 2_000 })).status, 0, "plain HTTP was answered");
      assert.equal((await overTls(server.port, "/v1/health")).status, 200);
    } finally {
      await server.stop();
      await server.dropReplicationObjects(admin);
    }
  });
});
