/**
 * The connection to Postgres carries the database password and every row the server syncs.
 *
 * `sslmode` in `DATABASE_URL` says how much that connection is protected. These tests put
 * a stand-in for Postgres in front of the real one, give it every kind of certificate an
 * operator or an attacker could present, and check what the real server process does:
 * which sessions it opens, whether any of them is in the clear, and whether it refuses to
 * start when the protection it was asked for is not there.
 *
 * The oracle is libpq: a mode must accept what `psql` accepts and refuse what it refuses.
 * The stand-in counts every session of the process (replication, the query pool, the
 * snapshot workers), so one unprotected connection among many is enough to fail.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import {
  brief,
  knownGap,
  openAdmin,
  qs,
  request,
  sleep,
  StartupFailure,
  StartupTimeout,
  TargetServer,
  uniqueTag,
} from "./harness.ts";
import { startTlsProxy, type TlsBehaviour, type TlsProxy } from "./pg-tls-proxy.ts";
import { makeCertificates, opensslAvailable, type KeyPair, type TestCertificates } from "./tls-certs.ts";

const pgAvailable = await probeLivePostgres();
const haveOpenssl = opensslAvailable();
if (pgAvailable && !haveOpenssl && /^(1|true|yes)$/i.test(process.env.ELECTRIC_TEST_REQUIRE_PG ?? "")) {
  throw new Error("the TLS tests need the `openssl` command to make certificates, and it is not installed");
}
const runnable = pgAvailable && haveOpenssl;

/** Tracked: the TLS fixes that are in review. */
const PR69 = "PR #69";
/** Tracked: connection options that are accepted and then ignored. */
const IGNORED_OPTIONS = "#81";

const MODES = ["disable", "allow", "prefer", "require", "no-verify", "verify-ca", "verify-full"] as const;
type Mode = (typeof MODES)[number];

const SERVERS = {
  trusted: "a certificate from the trusted authority, for this host",
  noTls: "no TLS at all (an old server, or an attacker stripping it)",
  rogue: "a certificate from an authority nobody trusts",
  selfSigned: "a self-signed certificate",
  expired: "an expired certificate",
  wrongHost: "a trusted certificate for another host",
  nameOnly: "a trusted certificate for the name localhost only",
  addressOnly: "a trusted certificate for the address 127.0.0.1 only",
} as const;
type ServerKind = keyof typeof SERVERS;
type Host = "127.0.0.1" | "localhost";
type Outcome = "encrypted" | "plaintext" | "refused";

/** What libpq does with this mode against this server. */
function libpq(mode: Mode, kind: ServerKind, host: Host): Outcome {
  if (kind === "noTls") return mode === "disable" || mode === "allow" || mode === "prefer" ? "plaintext" : "refused";
  // The stand-in behaves like `hostssl`: without TLS there is no session.
  if (mode === "disable") return "refused";
  if (mode !== "verify-ca" && mode !== "verify-full") return "encrypted";
  if (kind === "rogue" || kind === "selfSigned" || kind === "expired") return "refused";
  if (mode === "verify-ca") return "encrypted";
  const valid: Record<Host, ServerKind[]> = {
    "127.0.0.1": ["trusted", "addressOnly"],
    localhost: ["trusted", "nameOnly"],
  };
  return valid[host].includes(kind) ? "encrypted" : "refused";
}

/** Where main is known to differ from libpq. Remove an entry in the pull request that fixes it. */
function gapOnMain(mode: Mode, kind: ServerKind, host: Host): string | undefined {
  // verify-ca checks the host name as well. Node compares an IP address with "localhost",
  // Bun with the address, so which certificate is wrongly refused depends on the runtime.
  if (mode === "verify-ca" && (kind === "wrongHost" || kind === "addressOnly" || (kind === "nameOnly" && host === "127.0.0.1"))) {
    return `verify-ca also checks the host name (${PR69})`;
  }
  if (mode === "verify-full" && host === "127.0.0.1" && kind === "nameOnly") {
    return `verify-full compares an IP address with the name "localhost" and accepts the wrong certificate (${PR69})`;
  }
  if (mode === "verify-full" && host === "127.0.0.1" && kind === "addressOnly") {
    return `verify-full compares an IP address with the name "localhost" and rejects the right certificate (${PR69})`;
  }
  return undefined;
}

let certs: TestCertificates;
let admin: PostgresWireClient;
const table = `sec_tls_${uniqueTag()}`;
let nextId = 1000;

function tlsWith(pair: KeyPair, extra: Partial<Extract<TlsBehaviour, { kind: "tls" }>> = {}): TlsBehaviour {
  return { kind: "tls", key: pair.key, cert: pair.cert, ...extra };
}

function behaviourOf(kind: ServerKind): TlsBehaviour {
  switch (kind) {
    case "noTls":
      return { kind: "no-tls" };
    case "trusted":
      return tlsWith(certs.good);
    case "rogue":
      return tlsWith(certs.untrusted);
    case "selfSigned":
      return tlsWith(certs.selfSigned);
    case "expired":
      return tlsWith(certs.expired);
    case "wrongHost":
      return tlsWith(certs.wrongHost);
    case "nameOnly":
      return tlsWith(certs.nameOnly);
    case "addressOnly":
      return tlsWith(certs.addressOnly);
  }
}

interface ConnectOptions {
  /** `sslmode` in the URL. Omitted: no such parameter. */
  mode?: string;
  /** Further URL parameters. */
  params?: Record<string, string>;
  env?: Record<string, string>;
  host?: Host;
  /**
   * How the server learns to trust the test authority. `process` (the default) uses
   * NODE_EXTRA_CA_CERTS, which works without any support in the server; `none` leaves the
   * authority untrusted unless the URL or the environment of the test says otherwise.
   */
  trust?: "process" | "none";
  /** Replaces the password in the URL (for tests where authentication is never reached). */
  password?: string;
}

interface Attempt {
  proxy: TlsProxy;
  /** Set when the server came up. */
  server?: TargetServer;
  /** Set when it exited instead. */
  failure?: StartupFailure;
}

/** Starts the stand-in and a server that is told to reach Postgres through it. */
async function connectThrough(behaviour: TlsBehaviour, opts: ConnectOptions = {}): Promise<Attempt> {
  const proxy = await startTlsProxy(LIVE_PG_URL, behaviour);
  const url = new URL(LIVE_PG_URL);
  url.hostname = opts.host ?? "127.0.0.1";
  url.port = String(proxy.port);
  url.search = "";
  if (opts.password !== undefined) url.password = opts.password;
  if (opts.mode !== undefined) url.searchParams.set("sslmode", opts.mode);
  for (const [name, value] of Object.entries(opts.params ?? {})) url.searchParams.set(name, value);
  const env: Record<string, string> = { ELECTRIC_INSECURE: "true", ...opts.env };
  if ((opts.trust ?? "process") === "process") env.NODE_EXTRA_CA_CERTS = certs.caPath;
  try {
    const server = await TargetServer.start({ databaseUrl: url.href, env });
    return { proxy, server };
  } catch (err) {
    if (err instanceof StartupFailure) return { proxy, failure: err };
    await proxy.close();
    throw err;
  }
}

async function finish(attempt: Attempt | undefined): Promise<void> {
  if (!attempt) return;
  if (attempt.server) {
    await attempt.server.stop().catch(() => {});
    await attempt.server.dropReplicationObjects(admin).catch(() => {});
    await attempt.server.kill().catch(() => {});
  }
  await attempt.proxy.close();
}

/** Long-polls the shape on the test table until a row with this text arrives. */
async function followUntil(server: TargetServer, text: string, timeoutMs = 15_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  let handle: string | undefined;
  let offset = "-1";
  let upToDate = false;
  while (Date.now() < deadline) {
    const params: Record<string, string> = { table, offset };
    if (handle) params.handle = handle;
    if (upToDate) params.live = "true";
    const res = await request(server.port, `/v1/shape?${qs(params)}`, { timeoutMs: 25_000 });
    if (res.status !== 200 && res.status !== 204) {
      // The database may be out of reach for a moment in the fail-over tests.
      await sleep(200);
      continue;
    }
    handle = res.headers["electric-handle"] ?? handle;
    offset = res.headers["electric-offset"] ?? offset;
    upToDate = "electric-up-to-date" in res.headers;
    if (res.body.includes(text)) return true;
  }
  return false;
}

/**
 * Uses every kind of connection the server keeps: the snapshot (pool and workers), the
 * replication stream (a row written now must arrive) and a live query.
 */
async function useEveryConnection(server: TargetServer): Promise<void> {
  const first = await request(server.port, `/v1/shape?${qs({ table, offset: "-1" })}`, { timeoutMs: 15_000 });
  assert.equal(first.status, 200, `the first sync answered ${first.status}: ${brief(first.body)}`);
  assert.ok(first.body.includes("TLSROW1"), "the first sync did not return the rows");
  const id = nextId++;
  await admin.query(`INSERT INTO "${table}" VALUES (${id}, 'TLSLIVE${id}')`);
  assert.ok(await followUntil(server, `TLSLIVE${id}`), "a row written after the sync never arrived (replication)");
  const live = await request(
    server.port,
    `/v1/query?${qs({ sql: `SELECT id, v FROM "${table}" WHERE id = 1`, offset: "-1" })}`,
    { timeoutMs: 15_000 }
  );
  assert.equal(live.status, 200, `the live query answered ${live.status}: ${brief(live.body)}`);
}

function assertRefused(attempt: Attempt, what: string, opts: { plaintextAllowed?: boolean } = {}): StartupFailure {
  const stats = attempt.proxy.stats();
  assert.ok(
    attempt.failure,
    `the server started ${what} (sessions: ${stats.tlsSessions} encrypted, ${stats.plaintextStartups} in the clear)`
  );
  assert.equal(stats.relayed, 0, `a session reached the database ${what}`);
  if (!opts.plaintextAllowed) {
    assert.equal(stats.plaintextStartups, 0, `the user name and database were sent in the clear ${what}`);
  }
  assert.notEqual(attempt.failure.exitCode, 0, "the process reported success (exit code 0) although it could not connect");
  assert.match(attempt.failure.logs, /"level":"error"/, "the server exited without saying why");
  assert.ok(attempt.failure.afterMs < 10_000, `giving up took ${attempt.failure.afterMs} ms`);
  return attempt.failure;
}

function assertEncrypted(attempt: Attempt, what: string): void {
  assert.ok(attempt.server, `the server refused to start ${what}:\n${attempt.failure?.logs ?? ""}`);
  const stats = attempt.proxy.stats();
  assert.equal(stats.plaintextStartups, 0, `${stats.plaintextStartups} session(s) were opened in the clear ${what}`);
  assert.equal(stats.tlsSessions, stats.relayed, "a session reached the database outside TLS");
  assert.ok(stats.tlsSessions >= 3, `expected replication, pool and snapshot sessions, saw ${stats.tlsSessions}`);
}

// The certificates, the table and the admin connection are shared by every test in the file.
before(async () => {
  if (!runnable) return;
  certs = makeCertificates();
  admin = await openAdmin();
  await admin.query(
    `CREATE TABLE "${table}" (id int PRIMARY KEY, v text);
     INSERT INTO "${table}" SELECT g, 'TLSROW' || g FROM generate_series(1, 20) g`
  );
});

after(async () => {
  if (!runnable) return;
  await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
  await admin.close().catch(() => {});
  certs.cleanup();
});

/** One line per matrix cell for the report. */
const scorecard: Array<{ mode: Mode; kind: ServerKind; host: Host; want: Outcome; ok: boolean }> = [];

describe("TLS to Postgres: what each sslmode accepts and refuses", { skip: !runnable }, () => {
  const cells: Array<{ mode: Mode; kind: ServerKind; host: Host }> = [];
  for (const mode of MODES) {
    const thorough = mode === "require" || mode === "verify-ca" || mode === "verify-full";
    const kinds = thorough ? (Object.keys(SERVERS) as ServerKind[]) : (["trusted", "noTls", "rogue"] as ServerKind[]);
    for (const kind of kinds) cells.push({ mode, kind, host: "127.0.0.1" });
  }
  for (const mode of ["verify-ca", "verify-full"] as const) {
    for (const kind of ["trusted", "nameOnly", "addressOnly", "wrongHost"] as const) {
      cells.push({ mode, kind, host: "localhost" });
    }
  }

  const verdicts: Record<Outcome, string> = {
    encrypted: "connects, every session encrypted",
    plaintext: "connects in the clear",
    refused: "refuses to start",
  };

  for (const { mode, kind, host } of cells) {
    const want = libpq(mode, kind, host);
    const where = host === "localhost" ? ", reached as localhost" : "";
    const gap = gapOnMain(mode, kind, host);
    it(`sslmode=${mode}, ${SERVERS[kind]}${where}: ${verdicts[want]}`, gap ? knownGap(gap) : {}, async () => {
      const entry = { mode, kind, host, want, ok: false };
      scorecard.push(entry);
      const what = `with sslmode=${mode} against ${SERVERS[kind]}`;
      let attempt: Attempt | undefined;
      try {
        attempt = await connectThrough(behaviourOf(kind), { mode, host });
        if (want === "refused") {
          // With sslmode=disable the client is allowed to speak in the clear; the stand-in hangs up.
          assertRefused(attempt, what, { plaintextAllowed: mode === "disable" });
        } else if (want === "encrypted") {
          assertEncrypted(attempt, what);
          await useEveryConnection(attempt.server!);
          assertEncrypted(attempt, what);
        } else {
          assert.ok(attempt.server, `the server refused to start ${what}:\n${attempt.failure?.logs ?? ""}`);
          await useEveryConnection(attempt.server);
          assert.equal(attempt.proxy.stats().tlsSessions, 0);
        }
        entry.ok = true;
      } finally {
        await finish(attempt);
      }
    });
  }

  it("reports the matrix", (t) => {
    const mark = (mode: Mode, kind: ServerKind, host: Host): string => {
      const cell = scorecard.find((c) => c.mode === mode && c.kind === kind && c.host === host);
      if (!cell) return "";
      const short = { encrypted: "TLS", plaintext: "clear", refused: "refuse" }[cell.want];
      return cell.ok ? short : `**${short}: differs**`;
    };
    const rows: string[] = [`| Postgres presents | ${MODES.join(" | ")} |`, `|---|${MODES.map(() => "---").join("|")}|`];
    for (const kind of Object.keys(SERVERS) as ServerKind[]) {
      rows.push(`| ${SERVERS[kind]} | ${MODES.map((m) => mark(m, kind, "127.0.0.1")).join(" | ")} |`);
    }
    for (const kind of ["trusted", "nameOnly", "addressOnly", "wrongHost"] as const) {
      rows.push(`| ${SERVERS[kind]}, reached as localhost | ${MODES.map((m) => mark(m, kind, "localhost")).join(" | ")} |`);
    }
    const differing = scorecard.filter((c) => !c.ok).length;
    const report =
      `### TLS to Postgres: ${scorecard.length - differing} of ${scorecard.length} combinations behave like libpq\n\n` +
      `Each cell is what libpq does (TLS = connects encrypted, clear = connects unencrypted, refuse = does not connect). ` +
      `Bold marks a cell where the server does something else.\n\n${rows.join("\n")}\n`;
    t.diagnostic(`\n${report}`);
    if (process.env.SECURITY_REPORT) fs.appendFileSync(process.env.SECURITY_REPORT, `${report}\n`);
    assert.ok(scorecard.length > 0);
  });
});

describe("TLS to Postgres: trust and identity from the connection settings", { skip: !runnable }, () => {
  it("trusts the authority named by sslrootcert", knownGap(`sslrootcert is ignored (${PR69})`), async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("trusted"), {
        mode: "verify-full",
        params: { sslrootcert: certs.caPath },
        trust: "none",
      });
      assertEncrypted(attempt, "with sslmode=verify-full and sslrootcert");
      await useEveryConnection(attempt.server!);
    } finally {
      await finish(attempt);
    }
  });

  it("trusts nothing but the authority named by sslrootcert", knownGap(`sslrootcert is ignored (${PR69})`), async () => {
    let attempt: Attempt | undefined;
    try {
      // The process trusts the test authority; the URL names another one. The URL wins.
      attempt = await connectThrough(behaviourOf("trusted"), {
        mode: "verify-full",
        params: { sslrootcert: certs.rogueCaPath },
      });
      assertRefused(attempt, "although the certificate is not signed by the authority in sslrootcert");
    } finally {
      await finish(attempt);
    }
  });

  it("checks the certificate chain when sslmode=require comes with sslrootcert", knownGap(`sslrootcert is ignored (${PR69})`), async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("rogue"), {
        mode: "require",
        params: { sslrootcert: certs.caPath },
        trust: "none",
      });
      assertRefused(attempt, "with sslmode=require and a root certificate that did not sign the server's");
    } finally {
      await finish(attempt);
    }
  });

  it("refuses to start when the sslrootcert file cannot be read", knownGap(`sslrootcert is ignored (${PR69})`), async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("trusted"), {
        mode: "verify-full",
        params: { sslrootcert: "/nonexistent/root.crt" },
      });
      const failure = assertRefused(attempt, "although sslrootcert names a file that does not exist");
      assert.match(failure.logs, /root\.crt/, "the error does not name the file");
    } finally {
      await finish(attempt);
    }
  });

  it("honours PGSSLMODE when the URL has no sslmode", knownGap(`PGSSLMODE is ignored (${PR69})`), async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("noTls"), { env: { PGSSLMODE: "verify-full" } });
      assertRefused(attempt, "in the clear although PGSSLMODE=verify-full");
    } finally {
      await finish(attempt);
    }
  });

  it("honours PGSSLROOTCERT", knownGap(`PGSSLROOTCERT is ignored (${PR69})`), async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("trusted"), {
        mode: "verify-full",
        env: { PGSSLROOTCERT: certs.caPath },
        trust: "none",
      });
      assertEncrypted(attempt, "with PGSSLROOTCERT");
    } finally {
      await finish(attempt);
    }
  });

  it("lets the URL win over PGSSLMODE", async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("noTls"), { mode: "require", env: { PGSSLMODE: "disable" } });
      assertRefused(attempt, "in the clear although the URL says sslmode=require");
    } finally {
      await finish(attempt);
    }
  });

  it("presents the client certificate from sslcert and sslkey on every session", knownGap(`sslcert and sslkey are ignored (${PR69})`), async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(tlsWith(certs.good, { requestClientCert: true }), {
        mode: "verify-full",
        params: { sslcert: certs.client.certPath, sslkey: certs.client.keyPath },
      });
      assertEncrypted(attempt, "with a client certificate");
      await useEveryConnection(attempt.server!);
      const stats = attempt.proxy.stats();
      assert.equal(
        stats.clientCertificates.filter((cn) => cn === "electric-client").length,
        stats.tlsSessions,
        `${stats.tlsSessions} sessions, ${stats.clientCertificates.length} with the client certificate`
      );
    } finally {
      await finish(attempt);
    }
  });

  it("connects without a client certificate when none is configured and the server only asks", async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(tlsWith(certs.good, { requestClientCert: true }), { mode: "verify-full" });
      assertEncrypted(attempt, "when the server asks for an optional client certificate");
      assert.deepEqual(attempt.proxy.stats().clientCertificates, []);
    } finally {
      await finish(attempt);
    }
  });

  it("treats ssl=true like sslmode=require", async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("noTls"), { params: { ssl: "true" } });
      assertRefused(attempt, "in the clear although the URL says ssl=true");
    } finally {
      await finish(attempt);
    }
  });

  for (const value of ["bogus", "verify_full", "verifyfull", "required", "strict", "on"]) {
    it(
      `refuses to start with the unknown sslmode=${value} instead of connecting in the clear`,
      knownGap(`an unknown sslmode means sslmode=disable (${IGNORED_OPTIONS})`),
      async () => {
        let attempt: Attempt | undefined;
        try {
          attempt = await connectThrough(behaviourOf("noTls"), { mode: value });
          const failure = assertRefused(attempt, `in the clear with sslmode=${value}`);
          assert.match(failure.logs, /sslmode/i, "the error does not mention sslmode");
        } finally {
          await finish(attempt);
        }
      }
    );
  }

  it("accepts sslmode in upper case as the same mode, not as plaintext", async () => {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("noTls"), { mode: "VERIFY-FULL" });
      assertRefused(attempt, "in the clear with sslmode=VERIFY-FULL");
    } finally {
      await finish(attempt);
    }
  });

  // Options that ask for more protection. Each test sets up the situation the option exists
  // to stop; a server that accepts the option must stop it too, or refuse the option.
  it(
    "does not ignore channel_binding=require when TLS ends at something in the path",
    knownGap(`channel_binding is accepted and ignored (${IGNORED_OPTIONS})`),
    async () => {
      let attempt: Attempt | undefined;
      try {
        // The stand-in ends the TLS session itself, so the database cannot bind to it.
        attempt = await connectThrough(behaviourOf("rogue"), { mode: "require", params: { channel_binding: "require" } });
        assertRefused(attempt, "although channel binding was required and cannot have happened");
      } finally {
        await finish(attempt);
      }
    }
  );

  it(
    "does not ignore ssl_min_protocol_version",
    knownGap(`ssl_min_protocol_version is accepted and ignored (${IGNORED_OPTIONS})`),
    async () => {
      let attempt: Attempt | undefined;
      try {
        attempt = await connectThrough(tlsWith(certs.good, { maxVersion: "TLSv1.2" }), {
          mode: "verify-full",
          params: { ssl_min_protocol_version: "TLSv1.3" },
        });
        assertRefused(attempt, "over TLS 1.2 although the URL asks for TLS 1.3 or newer");
      } finally {
        await finish(attempt);
      }
    }
  );

  it(
    "does not hand over the password in clear text when require_auth=scram-sha-256",
    knownGap(`require_auth is accepted and ignored (${IGNORED_OPTIONS})`),
    async () => {
      let attempt: Attempt | undefined;
      const canary = `PWCANARY${uniqueTag()}`;
      try {
        attempt = await connectThrough(tlsWith(certs.untrusted, { askForCleartextPassword: true }), {
          mode: "require",
          params: { require_auth: "scram-sha-256" },
          password: canary,
        });
        assert.deepEqual(attempt.proxy.stats().passwordsHandedOver, [], "the password went to a server that asked for it in clear text");
      } finally {
        await finish(attempt);
      }
    }
  );
});

describe("TLS to Postgres: an attacker in the path", { skip: !runnable }, () => {
  /** A well-formed Postgres ErrorResponse. */
  const pgError = (message: string): Buffer => {
    const body = Buffer.concat([Buffer.from(`SFATAL\0C28000\0M${message}\0\0`)]);
    const head = Buffer.alloc(5);
    head.write("E");
    head.writeInt32BE(body.length + 4, 1);
    return Buffer.concat([head, body]);
  };

  for (const mode of ["verify-full", "verify-ca"] as const) {
    it(`never hands the password to a server it cannot verify (sslmode=${mode})`, async () => {
      let attempt: Attempt | undefined;
      const canary = `PWCANARY${uniqueTag()}`;
      try {
        attempt = await connectThrough(tlsWith(certs.untrusted, { askForCleartextPassword: true }), { mode, password: canary });
        assertRefused(attempt, "against a server with an untrusted certificate");
        assert.deepEqual(attempt.proxy.stats().passwordsHandedOver, []);
      } finally {
        await finish(attempt);
      }
    });
  }

  it("does not act on bytes injected in the clear behind the server's answer to the TLS request", async () => {
    // CVE-2021-23214 and CVE-2021-23222: a client that keeps bytes received before the
    // handshake treats an attacker's plaintext as if it had come through the verified channel.
    for (const mode of ["verify-full", "require"]) {
      let attempt: Attempt | undefined;
      try {
        attempt = await connectThrough(tlsWith(certs.good, { injectAfterS: pgError("INJECTEDINTHECLEAR") }), { mode });
        const logs = attempt.server?.logs() ?? attempt.failure?.logs ?? "";
        assert.ok(!logs.includes("INJECTEDINTHECLEAR"), `sslmode=${mode}: the server processed a message that was injected before the handshake`);
        assert.equal(attempt.proxy.stats().plaintextStartups, 0);
      } finally {
        await finish(attempt);
      }
    }
  });

  for (const version of ["TLSv1", "TLSv1.1"] as const) {
    it(`refuses a server that speaks nothing newer than ${version}, even with sslmode=require`, async () => {
      let attempt: Attempt | undefined;
      try {
        attempt = await connectThrough(tlsWith(certs.good, { maxVersion: version }), { mode: "require" });
        assertRefused(attempt, `over ${version}`);
      } finally {
        await finish(attempt);
      }
    });
  }

  it("refuses an answer to the TLS request that is neither yes nor no", async () => {
    for (const reply of [pgError("GARBAGEANSWER"), Buffer.from("X"), Buffer.from([0])]) {
      let attempt: Attempt | undefined;
      try {
        attempt = await connectThrough({ kind: "garbage", reply }, { mode: "require" });
        assertRefused(attempt, "after a malformed answer to the TLS request");
      } finally {
        await finish(attempt);
      }
    }
  });

  it("does not print the database password when it refuses to start", async () => {
    const canary = `PWCANARY${uniqueTag()}`;
    const situations: Array<[string, TlsBehaviour, ConnectOptions]> = [
      ["an untrusted certificate", behaviourOf("rogue"), { mode: "verify-full" }],
      ["a certificate for another host", behaviourOf("wrongHost"), { mode: "verify-full" }],
      ["a server without TLS", behaviourOf("noTls"), { mode: "require" }],
      ["a malformed answer", { kind: "garbage", reply: Buffer.from("X") }, { mode: "require" }],
      ["a server that hangs up", behaviourOf("trusted"), { mode: "disable" }],
      ["a rejected password", behaviourOf("trusted"), { mode: "verify-full" }],
    ];
    for (const [name, behaviour, opts] of situations) {
      let attempt: Attempt | undefined;
      try {
        attempt = await connectThrough(behaviour, { ...opts, password: canary });
        assert.ok(attempt.failure, `${name}: the server started with a wrong password`);
        assert.ok(!attempt.failure.logs.includes(canary), `${name}: the password is in the output:\n${brief(attempt.failure.logs, 400)}`);
      } finally {
        await finish(attempt);
      }
    }
  });

  /**
   * The database goes away and something else answers on its address. The server must
   * keep refusing it for as long as it is there, say so on /v1/health, and pick up where
   * it left off when the real database is back.
   */
  async function replaceMidFlight(mode: string, impostor: TlsBehaviour, what: string): Promise<void> {
    let attempt: Attempt | undefined;
    try {
      attempt = await connectThrough(behaviourOf("trusted"), { mode });
      assertEncrypted(attempt, "before the switch");
      const server = attempt.server!;
      await useEveryConnection(server);
      const before = attempt.proxy.stats();

      attempt.proxy.become(impostor);
      attempt.proxy.dropSessions();
      const id = nextId++;
      await admin.query(`INSERT INTO "${table}" VALUES (${id}, 'TLSLIVE${id}')`);

      // Long enough for several reconnection attempts.
      let sawUnhealthy = false;
      const until = Date.now() + 4_000;
      while (Date.now() < until) {
        const health = await request(server.port, "/v1/health", { timeoutMs: 2_000 });
        if (health.status !== 200) sawUnhealthy = true;
        await sleep(200);
      }
      const during = attempt.proxy.stats();
      assert.ok(server.alive(), "the server process died when the database was replaced");
      assert.ok(during.connections > before.connections, "the server never tried to reconnect");
      assert.equal(during.relayed, before.relayed, `a session was opened with ${what}`);
      assert.equal(during.plaintextStartups, 0, `the server spoke in the clear to ${what}`);
      assert.deepEqual(during.passwordsHandedOver, []);
      assert.ok(sawUnhealthy, "/v1/health kept answering 200 while the database was out of reach");

      attempt.proxy.become(behaviourOf("trusted"));
      assert.ok(
        await followUntil(server, `TLSLIVE${id}`, 30_000),
        "a row written during the outage never arrived after the real database came back"
      );
      const afterwards = attempt.proxy.stats();
      assert.equal(afterwards.plaintextStartups, 0);
      assert.ok(afterwards.tlsSessions > during.tlsSessions, "the server did not reconnect over TLS");
    } finally {
      await finish(attempt);
    }
  }

  it("keeps refusing an impostor that takes the database's place while the server runs (verify-full)", async () => {
    await replaceMidFlight("verify-full", tlsWith(certs.untrusted, { askForCleartextPassword: true }), "the impostor");
  });

  it("does not fall back to plaintext when TLS disappears while the server runs (require)", async () => {
    await replaceMidFlight("require", { kind: "no-tls" }, "a server without TLS");
  });
});

describe("Postgres out of reach while the server runs", { skip: !runnable }, () => {
  /** Tracked: outages answered with 400 or 500 and the driver's own error text. */
  const OUTAGE_STATUS = "#82";
  /** Tracked: a database that goes quiet without closing anything is never noticed. */
  const FROZEN = "#83";

  async function waitForUnhealthy(server: TargetServer, withinMs: number): Promise<boolean> {
    const deadline = Date.now() + withinMs;
    while (Date.now() < deadline) {
      if ((await request(server.port, "/v1/health", { timeoutMs: 2_000 })).status !== 200) return true;
      await sleep(100);
    }
    return false;
  }

  const outages: Array<[string, (proxy: TlsProxy) => Promise<void> | void]> = [
    ["refuses connections", (proxy) => proxy.close()],
    ["closes every connection at once", (proxy) => { proxy.become({ kind: "hangup" }); proxy.dropSessions(); }],
    ["fails the TLS handshake", (proxy) => { proxy.become(behaviourOf("rogue")); proxy.dropSessions(); }],
    ["no longer offers TLS", (proxy) => { proxy.become({ kind: "no-tls" }); proxy.dropSessions(); }],
  ];

  for (const [name, breakIt] of outages) {
    it(
      `answers new work with 503 and Retry-After while the database ${name}`,
      knownGap(`outages are answered with 400 or 500 and the driver's error text (${OUTAGE_STATUS})`),
      async () => {
        let attempt: Attempt | undefined;
        try {
          attempt = await connectThrough(behaviourOf("trusted"), { mode: "verify-full" });
          const server = attempt.server;
          assert.ok(server, `the server did not start:\n${attempt.failure?.logs ?? ""}`);
          await useEveryConnection(server);

          await breakIt(attempt.proxy);
          assert.ok(await waitForUnhealthy(server, 10_000), "/v1/health never noticed that the database was gone");

          const known = await request(server.port, `/v1/shape?${qs({ table, offset: "-1" })}`, { timeoutMs: 10_000 });
          assert.equal(known.status, 200, "a shape that is already synced stopped being served from the log");

          const fresh: Array<[string, string]> = [
            ["a new shape", `/v1/shape?${qs({ table, where: `id > ${nextId++}`, offset: "-1" })}`],
            ["a new live query", `/v1/query?${qs({ sql: `SELECT id FROM "${table}" WHERE id < ${nextId++}`, offset: "-1" })}`],
          ];
          const problems: string[] = [];
          for (const [what, path] of fresh) {
            const res = await request(server.port, path, { timeoutMs: 10_000 });
            if (res.status !== 503) problems.push(`${what} answered ${res.status}: ${brief(res.body)}`);
            else if (!res.headers["retry-after"]) problems.push(`${what} answered 503 without Retry-After`);
            if (/public|max-age=[1-9]/.test(res.headers["cache-control"] ?? "")) {
              problems.push(`${what}: the error may be cached (${res.headers["cache-control"]})`);
            }
            // The caller has no business knowing where the database lives.
            if (res.body.includes(String(attempt.proxy.port))) problems.push(`${what}: the answer names the database address: ${brief(res.body)}`);
          }
          assert.deepEqual(problems, []);
          assert.ok(server.alive(), "the server process died");
        } finally {
          await finish(attempt);
        }
      }
    );
  }

  it(
    "notices a database that goes quiet without closing its connections",
    { ...knownGap(`no timeout on the database connections (${FROZEN})`), timeout: 180_000 },
    async () => {
      // Postgres sends a replication keepalive at least every 30 s by default (half of
      // wal_sender_timeout), so a minute of silence means the connection is dead.
      const NOTICE_WITHIN_MS = Number(process.env.SECURITY_FROZEN_DB_BUDGET_S ?? 75) * 1000;
      const ANSWER_WITHIN_MS = 30_000;
      let attempt: Attempt | undefined;
      try {
        attempt = await connectThrough(behaviourOf("noTls"), { mode: "disable" });
        const server = attempt.server;
        assert.ok(server, `the server did not start:\n${attempt.failure?.logs ?? ""}`);
        await useEveryConnection(server);

        attempt.proxy.freeze();
        const id = nextId++;
        await admin.query(`INSERT INTO "${table}" VALUES (${id}, 'TLSLIVE${id}')`);
        const fresh: Array<[string, string]> = [
          ["a new shape", `/v1/shape?${qs({ table, where: `id > ${nextId++}`, offset: "-1" })}`],
          ["a new live query", `/v1/query?${qs({ sql: `SELECT id FROM "${table}" WHERE id < ${nextId++}`, offset: "-1" })}`],
        ];
        const answers = fresh.map(([, path]) => request(server.port, path, { timeoutMs: ANSWER_WITHIN_MS }));
        const noticed = await waitForUnhealthy(server, NOTICE_WITHIN_MS);

        const problems: string[] = [];
        if (!noticed) {
          problems.push(
            `/v1/health still answers 200 after ${NOTICE_WITHIN_MS / 1000} s without a byte from the database`
          );
        }
        for (const [i, [what]] of fresh.entries()) {
          const res = await answers[i]!;
          if (res.status === 0) problems.push(`${what} got no answer in ${ANSWER_WITHIN_MS / 1000} s`);
          else if (res.status !== 503) problems.push(`${what} answered ${res.status}: ${brief(res.body)}`);
        }
        assert.deepEqual(problems, []);
      } finally {
        attempt?.proxy.dropSessions();
        await finish(attempt);
      }
    }
  );

  it(
    "says so, or exits, when the database never answers at startup",
    knownGap(`no timeout on the database connections (${FROZEN})`),
    async () => {
      const proxy = await startTlsProxy(LIVE_PG_URL, { kind: "silent" });
      const url = new URL(LIVE_PG_URL);
      url.hostname = "127.0.0.1";
      url.port = String(proxy.port);
      let server: TargetServer | undefined;
      try {
        server = await TargetServer.start({
          databaseUrl: url.href,
          env: { ELECTRIC_INSECURE: "true" },
          startTimeoutMs: 20_000,
        });
        assert.fail("the server reported healthy without a database");
      } catch (err) {
        if (err instanceof StartupFailure) {
          assert.notEqual(err.exitCode, 0);
          assert.match(err.logs, /"level":"error"/, "the server exited without saying why");
        } else if (err instanceof StartupTimeout) {
          assert.match(
            err.logs,
            /"level":"(warn|error)"[^\n]*(connect|database|postgres|timed? ?out)/i,
            "after 20 s the server is neither up nor down and has logged nothing about the database"
          );
        } else {
          throw err;
        }
      } finally {
        await server?.kill();
        await proxy.close();
      }
    }
  );
});
