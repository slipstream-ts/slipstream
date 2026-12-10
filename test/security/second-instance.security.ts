/**
 * Two instances of the server for one deployment.
 *
 * One deployment has one replication slot, and Postgres lets one connection read from
 * it. A second instance with the same stream id still happens all the time: a rolling
 * deploy starts the new instance before the old one has stopped, an orchestrator is
 * told to run two replicas, a crashed instance comes back while its replacement runs.
 *
 * Two layouts are played here against the shared test database:
 *
 *   - Each instance has storage of its own (two replicas, or a platform without a
 *     shared volume). The second one cannot know the shapes of the first.
 *   - Both use one storage directory (a rolling deploy on a volume). The new instance
 *     continues where the old one stopped, and clients must not have to start over.
 *   - Storage of their own again, but nothing stops: the serving instance freezes for a
 *     moment and Postgres ends its replication connection, the waiting instance takes
 *     the slot, and the first one carries on without it.
 *
 * What must hold:
 *
 *   - The instance that does not have the slot keeps running, says it is not ready,
 *     tells clients to retry, and does not fill its log. It never serves a client a
 *     first sync it cannot keep current.
 *   - It takes over within seconds once the other one stops or dies.
 *   - Whichever instance a client is sent to afterwards, and whatever it held before,
 *     it ends up with what Postgres holds: three shapes (plain, filtered, filtered by a
 *     subquery) and two live queries, for clients that followed along and for new ones.
 *   - On shared storage a deploy costs the shape clients no refetch.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, knownGap, openAdmin, qs, request, rowsOf, sleep, uniqueTag } from "./harness.ts";
import { ShapeMirror, canonicalRow } from "./mirror.ts";

const pgAvailable = await probeLivePostgres();
const ENV = { ELECTRIC_INSECURE: "true" };

/** An instance that can have the slot is expected to be healthy within this time. */
const TAKEOVER_LIMIT_MS = 10_000;
/**
 * An instance that returns on storage older than the slot resets its shapes at startup
 * and takes their tables out of the publication, although another instance is reading
 * from it.
 */
const RETURN_GAP =
  "an instance that restarts on old storage takes the tables out of the publication the serving instance reads: its clients stop getting changes (#147)";

/**
 * A crash between the store's commit of a transaction and the live queries' update loses
 * that transaction for live queries. Here the instance that takes over on the same
 * storage inherits the loss. It depends on where the crash lands, so these cases pass on
 * some runs.
 */
const CRASH_GAP = "a crash can lose a transaction for live queries, and the instance that takes over on the same storage inherits that (#95)";

/** A waiting instance may log this many lines a second. It polls for the slot four times a second. */
const LOG_LINES_PER_SECOND = 10;

interface Client {
  label: string;
  route?: "/v1/query";
  params: (p: string, c: string) => Record<string, string>;
  truth: (p: string, c: string) => string;
}
const CLIENTS: Client[] = [
  { label: "a shape", params: (_p, c) => ({ table: c }), truth: (_p, c) => `SELECT * FROM "${c}"` },
  { label: "a filtered shape", params: (_p, c) => ({ table: c, where: "n > 50" }), truth: (_p, c) => `SELECT * FROM "${c}" WHERE n > 50` },
  {
    label: "a shape filtered by a subquery",
    params: (p, c) => ({ table: c, where: `parent_id IN (SELECT id FROM "${p}" WHERE active)` }),
    truth: (p, c) => `SELECT * FROM "${c}" WHERE parent_id IN (SELECT id FROM "${p}" WHERE active)`,
  },
  { label: "a live query", route: "/v1/query", params: (_p, c) => ({ sql: `SELECT id, n FROM "${c}" WHERE n > 50` }), truth: (_p, c) => `SELECT id, n FROM "${c}" WHERE n > 50` },
  {
    label: "a live count",
    route: "/v1/query",
    params: (_p, c) => ({ sql: `SELECT count(*) AS cnt, sum(n) AS total FROM "${c}"` }),
    truth: (_p, c) => `SELECT count(*) AS cnt, sum(n) AS total FROM "${c}"`,
  },
];
const SHAPES = CLIENTS.filter((c) => !c.route);
const WHO = ["clients that followed along", "new clients"] as const;

/** What a not-ready instance answered: status and `Retry-After` (status 0: no answer at all). */
interface Answer {
  status: number;
  retryAfter: string | undefined;
}

/** Tables, clients and the instance clients are currently sent to. */
class Stage {
  readonly tag = uniqueTag().toLowerCase();
  readonly parents = `sip_${this.tag}`;
  readonly children = `sic_${this.tag}`;
  admin!: PostgresWireClient;
  /** The instance the load balancer sends clients to. */
  target!: TargetServer;
  followers = new Map<Client, ShapeMirror>();
  private round = 0;

  async open(first: TargetServer): Promise<void> {
    this.target = first;
    this.followers = new Map(CLIENTS.map((c) => [c, this.mirrorOf(c)]));
    const start = await this.settle(10_000);
    const wrong = [...start].filter(([, d]) => d !== undefined);
    if (wrong.length) throw new Error(`first sync differs: ${JSON.stringify(wrong.slice(0, 2))}`);
  }

  async createTables(): Promise<void> {
    this.admin = await openAdmin();
    await this.admin.query(`CREATE TABLE "${this.parents}" (id int PRIMARY KEY, active boolean NOT NULL)`);
    await this.admin.query(`CREATE TABLE "${this.children}" (id int PRIMARY KEY, parent_id int NOT NULL, n int NOT NULL)`);
    await this.admin.query(`INSERT INTO "${this.parents}" SELECT g, g % 2 = 0 FROM generate_series(1, 10) g`);
    await this.admin.query(`INSERT INTO "${this.children}" SELECT g, 1 + g % 10, (g * 7) % 100 FROM generate_series(1, 100) g`);
  }

  mirrorOf(c: Client): ShapeMirror {
    return new ShapeMirror(() => this.target.port, c.params(this.parents, this.children), c.route);
  }

  /** Inserts, updates, deletes and a parent that changes sides, different in every round. */
  async write(): Promise<void> {
    const r = ++this.round;
    await this.admin.query(`INSERT INTO "${this.children}" SELECT ${1000 * r} + g, 1 + g % 10, (g * 13 + ${r}) % 100 FROM generate_series(1, 10) g`);
    await this.admin.query(`UPDATE "${this.children}" SET n = (n + 37) % 100 WHERE id % 7 = ${r % 7}`);
    await this.admin.query(`DELETE FROM "${this.children}" WHERE id % 23 = ${r}`);
    await this.admin.query(`UPDATE "${this.parents}" SET active = NOT active WHERE id = ${1 + (r % 10)}`);
  }

  private async difference(mirror: ShapeMirror, want: string[]): Promise<string | undefined> {
    await mirror.catchUp().catch((err: unknown) => {
      mirror.refused = `no answer: ${String(err).slice(0, 120)}`;
    });
    if (mirror.refused) return `refused with ${mirror.refused}`;
    const got = [...mirror.rows.values()].map(canonicalRow);
    const wanted = new Set(want);
    const held = new Set(got);
    const missing = want.filter((row) => !held.has(row));
    const extra = got.filter((row) => !wanted.has(row));
    if (!missing.length && !extra.length && want.length === got.length) return undefined;
    return `Postgres has ${want.length} rows, the client ${got.length}; ${missing.length} not held by the client (${missing[0] ?? "none"}); ${extra.length} held but not in Postgres (${extra[0] ?? "none"})`;
  }

  /**
   * Compares every client with Postgres, on the instance clients are sent to now, until
   * all agree or the time is up. Keys are "<who> | <client>".
   */
  async settle(patienceMs: number): Promise<Map<string, string | undefined>> {
    const found = new Map<string, string | undefined>();
    for (const deadline = Date.now() + patienceMs; ; await sleep(250)) {
      let differing = 0;
      for (const c of CLIENTS) {
        const truth = (await rowsOf(this.admin, c.truth(this.parents, this.children))).map(canonicalRow);
        const results = [await this.difference(this.followers.get(c)!, truth), await this.difference(this.mirrorOf(c), truth)];
        WHO.forEach((who, i) => {
          found.set(`${who} | ${c.label}`, results[i]);
          if (results[i]) differing++;
        });
      }
      if (differing === 0 || Date.now() > deadline) return found;
    }
  }

  /** Which of the two tables are in this deployment's publication, sorted. */
  async publishedTables(server: TargetServer): Promise<string[]> {
    const rows = await rowsOf(
      this.admin,
      `SELECT tablename FROM pg_publication_tables WHERE pubname = '${server.publicationName}' AND tablename IN ('${this.parents}', '${this.children}') ORDER BY tablename`,
    );
    return rows.map((row) => String(row.tablename));
  }

  /** How often the shape clients that followed along were made to start over, in total. */
  shapeRefetches(): number {
    return SHAPES.reduce((sum, c) => sum + (this.followers.get(c)?.refetches ?? 0), 0);
  }

  async close(servers: Array<TargetServer | undefined>): Promise<void> {
    for (const server of servers) await server?.stop().catch(() => {});
    const any = servers.find((s) => s !== undefined);
    await any?.dropReplicationObjects(this.admin).catch(() => {});
    await this.admin?.query(`DROP TABLE IF EXISTS "${this.children}", "${this.parents}"`).catch(() => {});
    await this.admin?.close().catch(() => {});
  }
}

async function answerOf(server: TargetServer, target: string): Promise<Answer> {
  const res = await request(server.port, target, { timeoutMs: 4_000 }).catch(() => undefined);
  return { status: res?.status ?? 0, retryAfter: res?.headers["retry-after"] };
}

/**
 * Waits until the instance accepts connections. One that waits for the slot listens only
 * after its first connection attempt has timed out, about five seconds after it started.
 */
async function listening(server: TargetServer, limitMs = 10_000): Promise<void> {
  for (const deadline = Date.now() + limitMs; Date.now() < deadline && server.alive(); await sleep(200)) {
    if ((await answerOf(server, "/v1/health")).status !== 0) return;
  }
}

/** Milliseconds until the instance answers its health check with 200, or undefined. */
async function healthyWithin(server: TargetServer, limitMs: number): Promise<number | undefined> {
  const started = Date.now();
  while (Date.now() - started < limitMs) {
    if (!server.alive()) return undefined;
    if ((await server.health(1_000).catch(() => ({ ok: false }))).ok) return Date.now() - started;
    await sleep(100);
  }
  return undefined;
}

const lineCount = (server: TargetServer): number => server.logs().split("\n").length;

/** One test per client and kind of client for a phase. */
function clientCases(
  phase: string,
  results: () => Map<string, string | undefined> | undefined,
  setupError: () => string | undefined,
  gapOf: (c: Client) => string | undefined = () => undefined,
): void {
  describe(phase, () => {
    for (const c of CLIENTS) {
      const gap = gapOf(c);
      for (const who of WHO) {
        it(`${who} of ${c.label} hold what Postgres holds`, gap ? knownGap(gap) : {}, () => {
          assert.equal(setupError(), undefined, "the scenario could not be set up");
          const found = results();
          assert.ok(found, "the scenario did not get this far");
          const difference = found.get(`${who} | ${c.label}`);
          assert.equal(difference, undefined, difference);
        });
      }
    }
  });
}

describe("a second instance with the same stream id and storage of its own", { skip: !pgAvailable }, () => {
  const stage = new Stage();
  let a: TargetServer | undefined;
  let b: TargetServer | undefined;
  let setupError: string | undefined;
  const phases: Array<Map<string, string | undefined>> = [];
  const facts: {
    secondAlive?: boolean;
    secondHealth?: Answer;
    secondShape?: Answer;
    secondQuery?: Answer;
    secondLogRate?: number;
    firstHealthyBeside?: boolean;
    takeoverMs?: number;
    /** The synced tables in the publication just after the first instance returned. */
    published?: string[];
    returnedAlive?: boolean;
    returnedHealth?: Answer;
    returnedShape?: Answer;
    takeBackMs?: number;
    endedAlone: string[];
  } = { endedAlone: [] };

  before(async () => {
    try {
      await stage.createTables();
      a = await TargetServer.start({ env: ENV });
      await stage.open(a);

      // The second instance starts beside the first.
      b = await TargetServer.start({ env: ENV, streamId: a.streamId, startTimeoutMs: 3_000, keepUnhealthy: true });
      await listening(b);
      const linesAt = { n: lineCount(b), t: Date.now() };
      facts.secondAlive = b.alive();
      facts.secondHealth = await answerOf(b, "/v1/health");
      facts.secondShape = await answerOf(b, `/v1/shape?${qs({ table: stage.children, offset: "-1" })}`);
      facts.secondQuery = await answerOf(b, `/v1/query?${qs({ sql: `SELECT id FROM "${stage.children}"`, offset: "-1" })}`);
      await stage.write();
      phases[0] = await stage.settle(8_000);
      facts.firstHealthyBeside = (await a.health(1_000)).ok;
      const waited = Math.max(0, 3_000 - (Date.now() - linesAt.t));
      await sleep(waited);
      facts.secondLogRate = ((lineCount(b) - linesAt.n) * 1000) / (Date.now() - linesAt.t);
      if (!b.alive()) facts.endedAlone.push("the second instance, while it waited");

      // The first instance is lost. Clients are sent to the second.
      await a.end("SIGKILL");
      facts.takeoverMs = await healthyWithin(b, TAKEOVER_LIMIT_MS);
      stage.target = b;
      await stage.write();
      phases[1] = await stage.settle(10_000);

      // The first instance comes back on its old storage while the second has the slot.
      a = await TargetServer.start({ env: ENV, resume: a, startTimeoutMs: 3_000, keepUnhealthy: true });
      facts.published = await stage.publishedTables(a);
      await listening(a);
      facts.returnedAlive = a.alive();
      facts.returnedHealth = await answerOf(a, "/v1/health");
      facts.returnedShape = await answerOf(a, `/v1/shape?${qs({ table: stage.parents, offset: "-1" })}`);
      await stage.write();
      phases[2] = await stage.settle(8_000);
      if (!a.alive()) facts.endedAlone.push("the first instance, back and waiting");

      // The second instance stops. Clients are sent to the first again.
      await b.end("SIGTERM");
      facts.takeBackMs = await healthyWithin(a, TAKEOVER_LIMIT_MS);
      stage.target = a;
      await stage.write();
      phases[3] = await stage.settle(10_000);
    } catch (err) {
      setupError = String((err as Error)?.stack ?? err).slice(0, 600);
    }
  });

  after(async () => {
    await stage.close([a, b]);
  });

  const ready = (): void => assert.equal(setupError, undefined, "the scenario could not be set up");

  it("the second instance keeps running and says it is not ready", () => {
    ready();
    assert.equal(facts.secondAlive, true, "the second instance ended");
    assert.equal(facts.secondHealth?.status, 503, `health answered ${facts.secondHealth?.status}`);
  });

  it("the second instance tells shape clients to retry", () => {
    ready();
    assert.equal(facts.secondShape?.status, 503, `a first sync was answered ${facts.secondShape?.status}`);
    assert.ok(facts.secondShape?.retryAfter, "no Retry-After");
  });

  it("the second instance tells live query clients to retry", () => {
    ready();
    assert.equal(facts.secondQuery?.status, 503, `a live query was answered ${facts.secondQuery?.status}`);
    assert.ok(facts.secondQuery?.retryAfter, "no Retry-After");
  });

  it("the second instance does not fill its log while it waits", () => {
    ready();
    assert.ok(facts.secondLogRate !== undefined && facts.secondLogRate <= LOG_LINES_PER_SECOND, `${facts.secondLogRate?.toFixed(1)} lines a second`);
  });

  it("the first instance stays healthy with the second beside it", () => {
    ready();
    assert.equal(facts.firstHealthyBeside, true);
  });

  clientCases("on the first instance while the second waits", () => phases[0], () => setupError);

  it(`the second instance is ready within ${TAKEOVER_LIMIT_MS / 1000} s of the first one being lost`, () => {
    ready();
    assert.ok(facts.takeoverMs !== undefined, "it never became healthy");
  });

  clientCases("on the second instance after the first was lost", () => phases[1], () => setupError);

  it("the first instance, back on its old storage, waits its turn", () => {
    ready();
    assert.equal(facts.returnedAlive, true, "it ended");
    assert.equal(facts.returnedHealth?.status, 503, `health answered ${facts.returnedHealth?.status}`);
    assert.equal(facts.returnedShape?.status, 503, `a first sync of a table it had no shape for was answered ${facts.returnedShape?.status}`);
  });

  it("the returning instance leaves the publication of the serving one alone", knownGap(RETURN_GAP), () => {
    ready();
    assert.deepEqual(facts.published, [stage.children, stage.parents].sort(), "tables in the publication after the first instance returned");
  });

  clientCases("on the second instance with the first back and waiting", () => phases[2], () => setupError, () => RETURN_GAP);

  it(`the first instance is ready within ${TAKEOVER_LIMIT_MS / 1000} s of the second one stopping`, () => {
    ready();
    assert.ok(facts.takeBackMs !== undefined, "it never became healthy");
  });

  clientCases("on the first instance after it took the slot back", () => phases[3], () => setupError);

  it("no instance ended on its own", () => {
    ready();
    assert.deepEqual(facts.endedAlone, []);
  });
});

describe("a rolling deploy on shared storage: the new instance starts before the old one stops", { skip: !pgAvailable }, () => {
  const stage = new Stage();
  let old: TargetServer | undefined;
  let next: TargetServer | undefined;
  let third: TargetServer | undefined;
  let setupError: string | undefined;
  const phases: Array<Map<string, string | undefined>> = [];
  const facts: {
    newAlive?: boolean;
    newHealthStatus?: number;
    oldHealthyBeside?: boolean;
    deployMs?: number;
    refetchesAfterDeploy?: number;
    thirdAlive?: boolean;
    crashMs?: number;
  } = {};

  before(async () => {
    try {
      await stage.createTables();
      old = await TargetServer.start({ env: ENV });
      await stage.open(old);

      // The new instance starts on the same storage while the old one serves.
      next = await TargetServer.start({ env: ENV, beside: old, startTimeoutMs: 3_000, keepUnhealthy: true });
      facts.newAlive = next.alive();
      facts.newHealthStatus = (await answerOf(next, "/v1/health")).status;
      await stage.write();
      phases[0] = await stage.settle(8_000);
      facts.oldHealthyBeside = (await old.health(1_000)).ok;

      // The old instance is stopped, as the deploy does, with a write on its heels.
      const before = stage.shapeRefetches();
      await old.end("SIGTERM");
      await stage.write();
      facts.deployMs = await healthyWithin(next, TAKEOVER_LIMIT_MS);
      stage.target = next;
      await stage.write();
      phases[1] = await stage.settle(10_000);
      facts.refetchesAfterDeploy = stage.shapeRefetches() - before;

      // The same again, but this time the serving instance dies instead of stopping.
      third = await TargetServer.start({ env: ENV, beside: old, startTimeoutMs: 3_000, keepUnhealthy: true });
      facts.thirdAlive = third.alive();
      await stage.write();
      await next.end("SIGKILL");
      await stage.write();
      facts.crashMs = await healthyWithin(third, TAKEOVER_LIMIT_MS);
      stage.target = third;
      phases[2] = await stage.settle(10_000);
    } catch (err) {
      setupError = String((err as Error)?.stack ?? err).slice(0, 600);
    }
  });

  after(async () => {
    // The storage is the first server's: stop it last, which removes the directory.
    await stage.close([third, next, old]);
  });

  const ready = (): void => assert.equal(setupError, undefined, "the scenario could not be set up");

  it("the new instance waits for the old one without ending, and is not ready", () => {
    ready();
    assert.equal(facts.newAlive, true, "the new instance ended");
    assert.notEqual(facts.newHealthStatus, 200, "the new instance says it is ready while the old one has the slot");
  });

  it("the old instance stays healthy with the new one waiting", () => {
    ready();
    assert.equal(facts.oldHealthyBeside, true);
  });

  clientCases("on the old instance while the new one waits", () => phases[0], () => setupError);

  it(`the new instance is ready within ${TAKEOVER_LIMIT_MS / 1000} s of the old one stopping`, () => {
    ready();
    assert.ok(facts.deployMs !== undefined, "it never became healthy");
  });

  clientCases("on the new instance after the old one stopped", () => phases[1], () => setupError);

  it("the deploy cost the shape clients no refetch", () => {
    ready();
    assert.equal(facts.refetchesAfterDeploy, 0, `shape clients were made to start over ${facts.refetchesAfterDeploy} times`);
  });

  it(`a waiting instance is ready within ${TAKEOVER_LIMIT_MS / 1000} s of the serving one dying`, () => {
    ready();
    assert.equal(facts.thirdAlive, true, "the waiting instance ended before the crash");
    assert.ok(facts.crashMs !== undefined, "it never became healthy");
  });

  clientCases("on the waiting instance after the serving one died", () => phases[2], () => setupError, (c) => (c.route ? CRASH_GAP : undefined));
});

describe("the serving instance loses its replication connection for a moment while another one waits", { skip: !pgAvailable }, () => {
  const stage = new Stage();
  let a: TargetServer | undefined;
  let b: TargetServer | undefined;
  let setupError: string | undefined;
  const phases: Array<Map<string, string | undefined>> = [];
  const facts: {
    swapMs?: number;
    published?: string[];
    loserAlive?: boolean;
    loserHealth?: Answer;
    backMs?: number;
  } = {};

  before(async () => {
    try {
      await stage.createTables();
      a = await TargetServer.start({ env: ENV });
      await stage.open(a);
      b = await TargetServer.start({ env: ENV, streamId: a.streamId, startTimeoutMs: 3_000, keepUnhealthy: true });
      await listening(b);

      // The serving instance freezes (a stalled container, a long pause) and its
      // replication connection is ended. The waiting instance takes the slot.
      const [slot] = await rowsOf(stage.admin, `SELECT active_pid::text AS pid FROM pg_replication_slots WHERE slot_name = '${a.slotName}'`);
      process.kill(a.pid!, "SIGSTOP");
      try {
        await stage.admin.query(`SELECT pg_terminate_backend(${Number(slot?.pid)})`);
        facts.swapMs = await healthyWithin(b, TAKEOVER_LIMIT_MS);
      } finally {
        process.kill(a.pid!, "SIGCONT");
      }
      await sleep(1_000);
      facts.loserAlive = a.alive();
      facts.loserHealth = await answerOf(a, "/v1/health");

      // The first instance is not ready any more, so clients are sent to the second.
      // Its first transaction moves the slot past what the first instance had applied,
      // which is when that one notices that it cannot continue from where it was.
      stage.target = b;
      phases[0] = await stage.settle(10_000);
      await stage.write();
      await sleep(2_000);
      facts.published = await stage.publishedTables(a);
      await stage.write();
      phases[1] = await stage.settle(10_000);

      // The second instance stops and the first one gets the slot back.
      await b.end("SIGTERM");
      facts.backMs = await healthyWithin(a, TAKEOVER_LIMIT_MS);
      stage.target = a;
      await stage.write();
      phases[2] = await stage.settle(10_000);
    } catch (err) {
      setupError = String((err as Error)?.stack ?? err).slice(0, 600);
    }
  });

  after(async () => {
    await stage.close([a, b]);
  });

  const ready = (): void => assert.equal(setupError, undefined, "the scenario could not be set up");

  it(`the waiting instance is ready within ${TAKEOVER_LIMIT_MS / 1000} s of the slot becoming free`, () => {
    ready();
    assert.ok(facts.swapMs !== undefined, "it never became healthy");
  });

  it("the instance that lost the slot keeps running and says it is not ready", () => {
    ready();
    assert.equal(facts.loserAlive, true, "it ended");
    assert.equal(facts.loserHealth?.status, 503, `health answered ${facts.loserHealth?.status}`);
  });

  it("the instance that lost the slot leaves the publication of the serving one alone", knownGap(RETURN_GAP), () => {
    ready();
    assert.deepEqual(facts.published, [stage.children, stage.parents].sort(), "tables in the publication after the slot changed hands");
  });

  clientCases("on the instance that took the slot, before anything is written", () => phases[0], () => setupError);

  clientCases("on the instance that took the slot, after writes", () => phases[1], () => setupError, () => RETURN_GAP);

  it(`the first instance is ready within ${TAKEOVER_LIMIT_MS / 1000} s of the second one stopping`, () => {
    ready();
    assert.ok(facts.backMs !== undefined, "it never became healthy");
  });

  clientCases("back on the first instance after the second one stopped", () => phases[2], () => setupError);
});
