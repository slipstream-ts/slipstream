/**
 * Postgres TLS verification modes against a mock TLS Postgres endpoint.
 *
 * Found by the cloud smoke test (issue #4): `sslmode=verify-full` with an IP address in
 * DATABASE_URL always failed, because Node compared the certificate with "localhost".
 * Also covers libpq's `sslrootcert` / `sslcert` / `sslkey` parameters, the PGSSL*
 * environment fallbacks, `verify-ca` (chain only) and `require` + `sslrootcert`
 * (libpq upgrades it to verify-ca).
 */

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import tls from "node:tls";
import { after, before, describe, it } from "node:test";
import { buildPgSslOption, parsePostgresUrl, PostgresWireClient } from "../src/pg/wire.ts";

function frame(typeChar: string, body: Uint8Array): Buffer {
  const out = Buffer.alloc(1 + 4 + body.byteLength);
  out[0] = typeChar.charCodeAt(0);
  out.writeInt32BE(4 + body.byteLength, 1);
  out.set(body, 5);
  return out;
}

function openssl(args: string[]): void {
  execFileSync("openssl", args, { stdio: "ignore" });
}

let dir = "";
let caPath = "";
let otherCaPath = "";

/** Issues a server cert from `ca` with the given subjectAltName. */
function issue(name: string, san: string): { key: string; cert: string } {
  const key = path.join(dir, `${name}.key`);
  const csr = path.join(dir, `${name}.csr`);
  const crt = path.join(dir, `${name}.crt`);
  const ext = path.join(dir, `${name}.ext`);
  fs.writeFileSync(ext, `subjectAltName=${san}\n`);
  openssl(["req", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", csr, "-subj", "/CN=pg"]);
  openssl([
    "x509", "-req", "-in", csr, "-CA", caPath, "-CAkey", path.join(dir, "ca.key"),
    "-CAcreateserial", "-out", crt, "-days", "1", "-extfile", ext,
  ]);
  return { key: fs.readFileSync(key, "utf8"), cert: fs.readFileSync(crt, "utf8") };
}

/** Accepts SSLRequest, upgrades to TLS, answers the startup with AuthOk + ReadyForQuery. */
async function mockTlsPostgres(
  creds: { key: string; cert: string },
  opts: { requestCert?: boolean; maxVersion?: tls.SecureVersion; authReply?: Buffer } = {}
): Promise<{
  port: number;
  close: () => Promise<void>;
  clientCertSubjects: string[];
  connections: () => Promise<number>;
}> {
  const clientCertSubjects: string[] = [];
  const server = net.createServer((sock) => {
    sock.on("error", () => {});
    sock.once("data", () => {
      sock.write("S", () => {
        const t = new tls.TLSSocket(sock, {
          isServer: true,
          ...creds,
          requestCert: opts.requestCert ?? false,
          ...(opts.maxVersion ? { maxVersion: opts.maxVersion } : {}),
          rejectUnauthorized: false,
        });
        t.on("error", () => {});
        t.once("secure", () => {
          const peer = t.getPeerCertificate();
          const cn = peer?.subject?.CN;
          if (cn) clientCertSubjects.push(...(Array.isArray(cn) ? cn : [cn]));
        });
        t.once("data", () => {
          t.write(
            opts.authReply ??
              Buffer.concat([frame("R", Buffer.from([0, 0, 0, 0])), frame("Z", Buffer.from("I"))])
          );
        });
        sock.resume();
      });
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
  return {
    port: (server.address() as net.AddressInfo).port,
    clientCertSubjects,
    connections: () => new Promise<number>((r) => server.getConnections((_e, n) => r(n))),
    close: () =>
      new Promise<void>((r) => {
        server.close(() => r());
        // Drop any lingering sockets so close() resolves.
        (server as unknown as { closeAllConnections?: () => void }).closeAllConnections?.();
      }),
  };
}

async function connect(url: string): Promise<void> {
  const client = PostgresWireClient.fromUrl(url);
  await client.connect();
  assert.equal(client.isTls, true);
  await client.close();
}

describe("Postgres TLS verification modes", () => {
  let ipCert: { key: string; cert: string };
  let dnsOnlyCert: { key: string; cert: string };

  before(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-pg-tls-"));
    caPath = path.join(dir, "ca.crt");
    openssl([
      "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", path.join(dir, "ca.key"),
      "-out", caPath, "-days", "1", "-subj", "/CN=test-ca",
    ]);
    otherCaPath = path.join(dir, "other-ca.crt");
    openssl([
      "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", path.join(dir, "other-ca.key"),
      "-out", otherCaPath, "-days", "1", "-subj", "/CN=other-ca",
    ]);
    ipCert = issue("ip", "IP:127.0.0.1");
    dnsOnlyCert = issue("dns", "DNS:db.example.internal");
  });

  after(() => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it("verify-full accepts a certificate whose IP SAN matches an IP host", async () => {
    const pg = await mockTlsPostgres(ipCert);
    try {
      await connect(
        `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-full&sslrootcert=${encodeURIComponent(caPath)}`
      );
    } finally {
      await pg.close();
    }
  });

  it("verify-full rejects a certificate that does not name the IP host", async () => {
    const pg = await mockTlsPostgres(dnsOnlyCert);
    try {
      await assert.rejects(
        connect(
          `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-full&sslrootcert=${encodeURIComponent(caPath)}`
        ),
        /127\.0\.0\.1|altnames/i
      );
    } finally {
      await pg.close();
    }
  });

  it("verify-ca checks the chain but not the host name", async () => {
    const pg = await mockTlsPostgres(dnsOnlyCert);
    try {
      await connect(
        `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-ca&sslrootcert=${encodeURIComponent(caPath)}`
      );
      await assert.rejects(
        connect(
          `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-ca&sslrootcert=${encodeURIComponent(otherCaPath)}`
        ),
        /self[- ]signed|unable to verify|certificate/i
      );
    } finally {
      await pg.close();
    }
  });

  it("require + sslrootcert verifies the chain, like libpq", async () => {
    assert.equal(
      parsePostgresUrl(`postgres://u@h/db?sslmode=require&sslrootcert=${caPath}`).sslMode,
      "verify-ca"
    );
    // sslrootcert=system implies verify-full and refuses weaker modes (libpq 16+).
    assert.equal(parsePostgresUrl("postgres://u@h/db?sslrootcert=system").sslMode, "verify-full");
    assert.equal(
      parsePostgresUrl("postgres://u@h/db?sslmode=verify-full&sslrootcert=system").sslMode,
      "verify-full"
    );
    for (const weak of ["disable", "allow", "prefer", "require", "no-verify", "verify-ca"]) {
      assert.throws(
        () => parsePostgresUrl(`postgres://u@h/db?sslmode=${weak}&sslrootcert=system`),
        /may not be used with sslrootcert=system/,
        weak
      );
    }
    assert.throws(
      () => parsePostgresUrl("postgres://u@h/db?ssl=true&sslrootcert=system"),
      /may not be used with sslrootcert=system/
    );
    // ...and trusts the OS certificate store, not only Node's bundled roots.
    const getCA = (tls as { getCACertificates?: (type: string) => string[] }).getCACertificates;
    const systemCAs = getCA?.("system") ?? [];
    if (systemCAs.length) {
      const opt = buildPgSslOption(parsePostgresUrl("postgres://u@h/db?sslrootcert=system"));
      assert.ok(typeof opt === "object" && opt !== null);
      assert.deepEqual(opt.ca, systemCAs);
      assert.equal(opt.rejectUnauthorized, true);
    }
    const pg = await mockTlsPostgres(ipCert);
    try {
      await assert.rejects(
        connect(
          `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=require&sslrootcert=${encodeURIComponent(otherCaPath)}`
        ),
        /self[- ]signed|unable to verify|certificate/i
      );
      // Plain require still skips verification.
      await connect(`postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=require`);
    } finally {
      await pg.close();
    }
  });

  it("falls back to PGSSLMODE / PGSSLROOTCERT when the URL has no TLS parameters", async () => {
    const saved = { mode: process.env.PGSSLMODE, root: process.env.PGSSLROOTCERT };
    process.env.PGSSLMODE = "verify-full";
    process.env.PGSSLROOTCERT = caPath;
    const pg = await mockTlsPostgres(ipCert);
    try {
      const cfg = parsePostgresUrl(`postgresql://u:p@127.0.0.1:${pg.port}/db`);
      assert.equal(cfg.sslMode, "verify-full");
      assert.equal(cfg.sslRootCert, caPath);
      await connect(`postgresql://u:p@127.0.0.1:${pg.port}/db`);
      // URL parameters win over the environment.
      assert.equal(parsePostgresUrl("postgresql://u@h/db?sslmode=disable").sslMode, "disable");
    } finally {
      await pg.close();
      if (saved.mode === undefined) delete process.env.PGSSLMODE;
      else process.env.PGSSLMODE = saved.mode;
      if (saved.root === undefined) delete process.env.PGSSLROOTCERT;
      else process.env.PGSSLROOTCERT = saved.root;
    }
  });

  it("sends a client certificate from sslcert / sslkey", async () => {
    const client = issue("client", "DNS:client");
    fs.writeFileSync(path.join(dir, "client.pem"), client.cert);
    const pg = await mockTlsPostgres(ipCert, { requestCert: true });
    try {
      await connect(
        `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-full` +
          `&sslrootcert=${encodeURIComponent(caPath)}` +
          `&sslcert=${encodeURIComponent(path.join(dir, "client.pem"))}` +
          `&sslkey=${encodeURIComponent(path.join(dir, "client.key"))}`
      );
      assert.deepEqual(pg.clientCertSubjects, ["pg"]);
    } finally {
      await pg.close();
    }
  });

  it("accepts an encrypted sslkey with its passphrase", async () => {
    const client = issue("enc", "DNS:client");
    const encKey = path.join(dir, "enc-encrypted.key");
    openssl(["pkey", "-in", path.join(dir, "enc.key"), "-out", encKey, "-aes256", "-passout", "pass:hunter2"]);
    fs.writeFileSync(path.join(dir, "enc.pem"), client.cert);
    const pg = await mockTlsPostgres(ipCert, { requestCert: true });
    try {
      const url =
        `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-full` +
        `&sslrootcert=${encodeURIComponent(caPath)}` +
        `&sslcert=${encodeURIComponent(path.join(dir, "enc.pem"))}` +
        `&sslkey=${encodeURIComponent(encKey)}`;
      await assert.rejects(connect(url), /Invalid Postgres TLS credentials/);
      // libpq's sslpassword...
      await connect(`${url}&sslpassword=hunter2`);
      // ...or a passphrase in tlsOptions.
      const cfg = parsePostgresUrl(url);
      cfg.tlsOptions = { passphrase: "hunter2" };
      const viaOptions = new PostgresWireClient(cfg);
      await viaOptions.connect();
      await viaOptions.close();
      assert.deepEqual(pg.clientCertSubjects, ["pg", "pg"]);
    } finally {
      await pg.close();
    }
  });

  it("reports an unreadable sslrootcert clearly", async () => {
    const pg = await mockTlsPostgres(ipCert);
    try {
      await assert.rejects(
        connect(`postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-full&sslrootcert=/nope/ca.pem`),
        /Cannot read Postgres TLS file/
      );
    } finally {
      await pg.close();
    }
  });

  it("verifies against an explicit tlsOptions.servername (tunnel to an IP)", async () => {
    const pg = await mockTlsPostgres(dnsOnlyCert);
    try {
      const config = parsePostgresUrl(
        `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-full&sslrootcert=${encodeURIComponent(caPath)}`
      );
      const client = new PostgresWireClient({
        ...config,
        tlsOptions: { servername: "db.example.internal" },
      });
      await client.connect();
      assert.equal(client.isTls, true);
      await client.close();
    } finally {
      await pg.close();
    }
  });

  it("closes the connection when sslcert/sslkey are not valid PEM", async () => {
    const pg = await mockTlsPostgres(ipCert);
    const junk = path.join(dir, "junk.pem");
    fs.writeFileSync(junk, "not a certificate\n");
    try {
      await assert.rejects(
        connect(
          `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=require` +
            `&sslcert=${encodeURIComponent(junk)}&sslkey=${encodeURIComponent(junk)}`
        ),
        /Invalid Postgres TLS credentials/
      );
      const deadline = Date.now() + 2000;
      while ((await pg.connections()) > 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 20));
      }
      assert.equal(await pg.connections(), 0);
    } finally {
      await pg.close();
    }
  });

  it("enforces ssl_min_protocol_version", async () => {
    const pg = await mockTlsPostgres(ipCert, { maxVersion: "TLSv1.2" });
    try {
      const url = `postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=verify-full&sslrootcert=${encodeURIComponent(caPath)}`;
      await connect(url);
      await assert.rejects(connect(`${url}&ssl_min_protocol_version=TLSv1.3`));
    } finally {
      await pg.close();
    }
  });

  it("uses TLS for sslrootcert or a protocol version given without sslmode", async () => {
    const pg = await mockTlsPostgres(ipCert);
    try {
      const base = `postgresql://u:p@127.0.0.1:${pg.port}/db`;
      // connect() asserts the connection is TLS.
      await connect(`${base}?sslrootcert=${encodeURIComponent(caPath)}`);
      await connect(`${base}?ssl_min_protocol_version=TLSv1.2`);
      await assert.rejects(
        connect(`${base}?sslrootcert=${encodeURIComponent(otherCaPath)}`),
        /self[- ]signed|unable to verify|certificate/i
      );
    } finally {
      await pg.close();
    }
  });

  it("channel_binding=require refuses logins without SCRAM-SHA-256-PLUS", async () => {
    // A server that skips authentication ("none").
    let pg = await mockTlsPostgres(ipCert);
    try {
      await assert.rejects(
        connect(`postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=require&channel_binding=require`),
        /channel_binding=require.*"none"/
      );
      await connect(`postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=require&channel_binding=prefer`);
    } finally {
      await pg.close();
    }
    // A server that offers SCRAM without channel binding.
    const mechanisms = Buffer.from("SCRAM-SHA-256\0\0");
    const sasl = Buffer.concat([Buffer.from([0, 0, 0, 10]), mechanisms]);
    pg = await mockTlsPostgres(ipCert, { authReply: frame("R", sasl) });
    try {
      await assert.rejects(
        connect(`postgresql://u:p@127.0.0.1:${pg.port}/db?sslmode=require&channel_binding=require`),
        /does not offer SCRAM-SHA-256-PLUS/
      );
    } finally {
      await pg.close();
    }
  });

  it("sslrootcert=system refuses an empty OS certificate store", () => {
    const mod = tls as { getCACertificates?: (type?: string) => string[] };
    const original = mod.getCACertificates;
    if (!original) return;
    try {
      mod.getCACertificates = (type?: string) => (type === "system" ? [] : original(type));
    } catch {
      return; // read-only binding in this runtime
    }
    try {
      if (mod.getCACertificates("system").length !== 0) return;
      assert.throws(
        () => buildPgSslOption(parsePostgresUrl("postgres://u@h/db?sslrootcert=system")),
        /certificate store is empty/
      );
    } finally {
      mod.getCACertificates = original;
    }
  });

  it("strips brackets from IPv6 hosts", () => {
    assert.equal(parsePostgresUrl("postgres://u@[::1]:5432/db").host, "::1");
    assert.equal(parsePostgresUrl("postgres://u@db.example.com/db").host, "db.example.com");
  });
});
