/**
 * DATABASE_URL security options (issue #81). A mistyped sslmode used to fall back to
 * "disable" and connect in plaintext, and libpq options such as channel_binding,
 * require_auth and ssl_min_protocol_version were accepted and silently ignored. Now they
 * are enforced, and channel_binding=require uses pg's SCRAM-SHA-256-PLUS support.
 */

import assert from "node:assert/strict";
import net from "node:net";
import { afterEach, beforeEach, describe, it } from "node:test";
import { parsePostgresUrl, PostgresSnapshotProvider, PostgresWireClient } from "../src/pg/wire.ts";

const BASE = "postgres://u:p@127.0.0.1:5432/db";

function frame(typeChar: string, body: Uint8Array): Buffer {
  const out = Buffer.alloc(1 + 4 + body.byteLength);
  out[0] = typeChar.charCodeAt(0);
  out.writeInt32BE(4 + body.byteLength, 1);
  out.set(body, 5);
  return out;
}

const authRequest = (code: number) => {
  const body = Buffer.alloc(code === 5 ? 8 : 4);
  body.writeInt32BE(code, 0);
  return frame("R", body);
};
const authOkReady = () => Buffer.concat([authRequest(0), frame("Z", Buffer.from("I"))]);

/** Plaintext mock: answers the startup with `firstAuthCode`, then AuthOk on the next message. */
async function mockPostgres(firstAuthCode: number) {
  const server = net.createServer((sock) => {
    sock.on("error", () => {});
    sock.once("data", () => {
      if (firstAuthCode === 0) {
        sock.write(authOkReady());
        return;
      }
      sock.write(authRequest(firstAuthCode));
      sock.once("data", () => sock.write(authOkReady()));
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", () => r()));
  return {
    connections: () => new Promise<number>((r) => server.getConnections((_e, n) => r(n))),
    url: (params: string) =>
      `postgres://u:p@127.0.0.1:${(server.address() as net.AddressInfo).port}/db?${params}`,
    close: () =>
      new Promise<void>((r) => {
        server.close(() => r());
        (server as unknown as { closeAllConnections?: () => void }).closeAllConnections?.();
      }),
  };
}

async function connect(url: string): Promise<void> {
  const client = PostgresWireClient.fromUrl(url);
  try {
    await client.connect();
  } finally {
    await client.close().catch(() => {});
  }
}

describe("DATABASE_URL sslmode validation", () => {
  let savedEnv: string | undefined;
  beforeEach(() => {
    savedEnv = process.env.PGSSLMODE;
    delete process.env.PGSSLMODE;
  });
  afterEach(() => {
    if (savedEnv === undefined) delete process.env.PGSSLMODE;
    else process.env.PGSSLMODE = savedEnv;
  });

  it("rejects mistyped sslmode values instead of connecting in plaintext", () => {
    for (const bad of ["verify_full", "required", "on", "true", "verifyfull"]) {
      assert.throws(() => parsePostgresUrl(`${BASE}?sslmode=${bad}`), /Invalid sslmode/, bad);
    }
  });

  it("rejects a mistyped PGSSLMODE", () => {
    process.env.PGSSLMODE = "verify_full";
    assert.throws(() => parsePostgresUrl(BASE), /Invalid sslmode "verify_full".*PGSSLMODE/);
  });

  it("lets URL TLS settings win over PGSSLMODE", () => {
    process.env.PGSSLMODE = "disable";
    assert.equal(parsePostgresUrl(`${BASE}?ssl=true`).sslMode, "require");
    assert.equal(parsePostgresUrl(`${BASE}?sslmode=verify-full`).sslMode, "verify-full");
    assert.equal(parsePostgresUrl(BASE).sslMode, "disable");
    process.env.PGSSLMODE = "require";
    assert.equal(parsePostgresUrl(BASE).sslMode, "require");
  });

  it("accepts every libpq sslmode, case-insensitively", () => {
    for (const mode of ["disable", "allow", "prefer", "require", "verify-ca", "verify-full", "no-verify"]) {
      assert.equal(parsePostgresUrl(`${BASE}?sslmode=${mode.toUpperCase()}`).sslMode, mode);
    }
    assert.equal(parsePostgresUrl(BASE).sslMode, "disable");
  });

  it("rejects an empty sslmode instead of reading it as unset (plaintext)", () => {
    assert.throws(() => parsePostgresUrl(`${BASE}?sslmode=`), /Empty sslmode/);
  });

  it("uses TLS when TLS settings are given without sslmode", () => {
    // Our default is plaintext; a URL naming TLS settings must not quietly ignore them.
    assert.equal(parsePostgresUrl(`${BASE}?ssl_min_protocol_version=TLSv1.3`).sslMode, "prefer");
    assert.equal(parsePostgresUrl(`${BASE}?ssl_max_protocol_version=TLSv1.2`).sslMode, "prefer");
    assert.equal(parsePostgresUrl(`${BASE}?sslcert=/c.pem&sslkey=/k.pem`).sslMode, "prefer");
    // A CA file means the chain is checked and plaintext is not an option.
    assert.equal(parsePostgresUrl(`${BASE}?sslrootcert=/ca.pem`).sslMode, "verify-ca");
    // An explicit sslmode still wins.
    assert.equal(parsePostgresUrl(`${BASE}?sslmode=disable&sslrootcert=/ca.pem`).sslMode, "disable");
    assert.equal(parsePostgresUrl(`${BASE}?sslmode=prefer&sslrootcert=/ca.pem`).sslMode, "prefer");
  });

  it("validates the ssl=true|false shorthand", () => {
    assert.equal(parsePostgresUrl(`${BASE}?ssl=true`).sslMode, "require");
    assert.equal(parsePostgresUrl(`${BASE}?ssl=false`).sslMode, "disable");
    assert.throws(() => parsePostgresUrl(`${BASE}?ssl=yes`), /Invalid ssl value/);
  });
});

describe("DATABASE_URL libpq security options", () => {
  it("parses ssl_min_protocol_version and ssl_max_protocol_version", () => {
    const cfg = parsePostgresUrl(`${BASE}?sslmode=require&ssl_min_protocol_version=tlsv1.3&ssl_max_protocol_version=TLSv1.3`);
    assert.equal(cfg.sslMinProtocolVersion, "TLSv1.3");
    assert.equal(cfg.sslMaxProtocolVersion, "TLSv1.3");
    assert.throws(
      () => parsePostgresUrl(`${BASE}?ssl_min_protocol_version=TLS1.3`),
      /Invalid ssl_min_protocol_version/
    );
  });

  it("parses channel_binding and refuses channel_binding=require without TLS", () => {
    // Neon's documented URL.
    assert.equal(
      parsePostgresUrl(`${BASE}?sslmode=require&channel_binding=require`).channelBinding,
      "require"
    );
    assert.equal(parsePostgresUrl(`${BASE}?sslmode=require&channel_binding=Prefer`).channelBinding, "prefer");
    assert.equal(parsePostgresUrl(`${BASE}?channel_binding=disable`).channelBinding, "disable");
    assert.equal(parsePostgresUrl(BASE).channelBinding, undefined);
    assert.throws(() => parsePostgresUrl(`${BASE}?channel_binding=require`), /channel_binding=require needs TLS/);
    assert.throws(() => parsePostgresUrl(`${BASE}?sslmode=require&channel_binding=yes`), /Invalid channel_binding/);
  });

  it("refuses options that ask for protection the client does not provide", () => {
    assert.throws(() => parsePostgresUrl(`${BASE}?gssencmode=require`), /gssencmode/);
    assert.throws(() => parsePostgresUrl(`${BASE}?sslcrl=/tmp/x.crl`), /sslcrl/);
    assert.throws(() => parsePostgresUrl(`${BASE}?sslnegotiation=direct`), /sslnegotiation/);
    // Settings that ask for nothing extra still parse.
    parsePostgresUrl(`${BASE}?channel_binding=prefer&gssencmode=prefer&sslnegotiation=postgres`);
    parsePostgresUrl(`${BASE}?channel_binding=disable&gssencmode=disable`);
  });

  it("parses require_auth lists and rejects unknown or mixed methods", () => {
    const cfg = parsePostgresUrl(`${BASE}?require_auth=scram-sha-256,md5`);
    assert.deepEqual([...cfg.requireAuth!.methods], ["scram-sha-256", "md5"]);
    assert.equal(cfg.requireAuth!.negated, false);
    assert.equal(parsePostgresUrl(`${BASE}?require_auth=!password`).requireAuth!.negated, true);
    assert.throws(() => parsePostgresUrl(`${BASE}?require_auth=gss`), /Unsupported require_auth method "gss"/);
    assert.throws(() => parsePostgresUrl(`${BASE}?require_auth=md5,!password`), /mixes negated/);
  });
});

describe("require_auth against a server", () => {
  it("refuses a cleartext password request when require_auth=scram-sha-256", async () => {
    const pg = await mockPostgres(3);
    try {
      await assert.rejects(connect(pg.url("require_auth=scram-sha-256")), /"password".*require_auth/);
      await assert.rejects(connect(pg.url("require_auth=!password")), /"password".*require_auth/);
      await connect(pg.url("require_auth=password,scram-sha-256"));
      await connect(pg.url("require_auth=!md5"));
    } finally {
      await pg.close();
    }
  });

  it("closes the socket when require_auth refuses, without close()", async () => {
    const pg = await mockPostgres(3);
    try {
      for (let i = 0; i < 3; i++) {
        const client = PostgresWireClient.fromUrl(pg.url("require_auth=scram-sha-256"));
        await assert.rejects(client.connect(), /require_auth/);
      }
      const deadline = Date.now() + 2000;
      while ((await pg.connections()) > 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 20));
      }
      assert.equal(await pg.connections(), 0);
    } finally {
      await pg.close();
    }
  });

  it("enforces require_auth on snapshot pool connections too", async () => {
    const pg = await mockPostgres(3);
    try {
      const provider = new PostgresSnapshotProvider(pg.url("require_auth=scram-sha-256"));
      try {
        await assert.rejects(provider.queryRows("public", "t"), /"password".*require_auth/);
      } finally {
        await provider.close();
      }
    } finally {
      await pg.close();
    }
  });

  it("snapshot pool reports a refused server that skips authentication, without crashing", async () => {
    // AuthenticationOk and ReadyForQuery in one packet: pg finishes connecting before the
    // refusal lands, and the error used to reach the pool client with no listener.
    const pg = await mockPostgres(0);
    try {
      const provider = new PostgresSnapshotProvider(pg.url("require_auth=scram-sha-256"));
      try {
        await assert.rejects(provider.queryRows("public", "t"), /"none".*require_auth/);
      } finally {
        await provider.close();
      }
    } finally {
      await pg.close();
    }
  });

  it("refuses a server that skips authentication unless none is allowed", async () => {
    const pg = await mockPostgres(0);
    try {
      await assert.rejects(connect(pg.url("require_auth=scram-sha-256")), /"none".*require_auth/);
      await connect(pg.url("require_auth=scram-sha-256,none"));
      await connect(pg.url("require_auth=!password"));
      await connect(pg.url(""));
    } finally {
      await pg.close();
    }
  });
});
