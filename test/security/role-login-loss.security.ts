/**
 * The server's database login stops working while the server runs.
 *
 * Credentials get rotated, a role is locked by mistake, a password expires, or the
 * database runs out of connections. None of this touches the connections the server
 * already holds, so nothing happens at first. The next time a connection is lost (a
 * restart of Postgres, a network blip, an idle timeout) the server cannot get back in.
 *
 * Nothing the server can do repairs this: an operator has to. So the rule is about what
 * everyone is told in the meantime, and about what happens once the login works again:
 *
 * 1. The server keeps running and keeps answering clients of the shapes it has.
 * 2. Work that needs Postgres is answered with 503 and Retry-After, never with a 4xx:
 *    the reference client stops for good on a 400, and the request was not wrong.
 * 3. No answer names the database role, and the password is in no answer or log line.
 * 4. The health check and the log tell the operator what is wrong, without a reconnect
 *    loop that fills the log.
 * 5. When the login works again the server recovers by itself: every client, old or
 *    new, holds what Postgres has, including what was written in between.
 *
 * Each scenario gets a server and a role of its own. The role is no superuser (a
 * superuser is exempt from most of these limits). The scenarios run side by side.
 *
 * Known gaps are marked with their issue and fail under SECURITY_STRICT=1.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "../live-pg.ts";
import {
  TargetServer,
  dropReplicationObjects,
  knownGap,
  openAdmin,
  qs,
  request,
  rowsOf,
  sleep,
  uniqueTag,
} from "./harness.ts";
import { ShapeMirror } from "./mirror.ts";

/** A database that cannot be reached is answered with 400 or 500 and the driver's text. */
const ISSUE = "(#82)";

const pgAvailable = await probeLivePostgres();

const TAG = uniqueTag().toLowerCase().replace(/[^a-z0-9_]/g, "_");
/** Never contains a character a URL would escape. */
const PASSWORD = `PWCANARY9${TAG}`;
const OTHER_PASSWORD = `OTHERPW9${TAG}`;
/** How long clients are watched while the login does not work. */
const OUTAGE_MS = 4_000;
/** The server has this long to be right again once the login works. */
const RECOVERS_WITHIN_MS = 20_000;
/** Log lines allowed during the outage: a reconnect with backoff writes about five. */
const MAX_LOG_LINES = 30;

interface Loss {
  name: string;
  title: string;
  apply: (role: string) => string;
  undo: (role: string) => string;
  /** Whether the replication connection can come back while the change is in place. */
  replication: "down" | "up";
  /** Whether an ordinary connection can still be opened while the change is in place. */
  queries: "refused" | "possible";
  /** What the operator should find in the log. */
  logSays: RegExp;
}

const LOSSES: Loss[] = [
  {
    name: "password",
    title: "the role's password is changed",
    apply: (role) => `ALTER ROLE ${role} PASSWORD '${OTHER_PASSWORD}'`,
    undo: (role) => `ALTER ROLE ${role} PASSWORD '${PASSWORD}'`,
    replication: "down",
    queries: "refused",
    logSays: /password authentication failed/,
  },
  {
    name: "nologin",
    title: "the role is locked (NOLOGIN)",
    apply: (role) => `ALTER ROLE ${role} NOLOGIN`,
    undo: (role) => `ALTER ROLE ${role} LOGIN`,
    replication: "down",
    queries: "refused",
    logSays: /not permitted to log in/,
  },
  {
    name: "expired",
    title: "the role's password expires (VALID UNTIL)",
    apply: (role) => `ALTER ROLE ${role} VALID UNTIL '2020-01-01'`,
    undo: (role) => `ALTER ROLE ${role} VALID UNTIL 'infinity'`,
    replication: "down",
    queries: "refused",
    logSays: /password authentication failed/,
  },
  {
    // Postgres does not count a replication connection against a role's limit, so the
    // stream comes back and only ordinary connections are refused. The same error
    // (53300) is what a database that is out of connections for everyone answers.
    name: "connections",
    title: "the role has no connections left (CONNECTION LIMIT)",
    apply: (role) => `ALTER ROLE ${role} CONNECTION LIMIT 0`,
    undo: (role) => `ALTER ROLE ${role} CONNECTION LIMIT -1`,
    replication: "up",
    queries: "refused",
    logSays: /too many connections/,
  },
  {
    name: "noreplication",
    title: "the role loses REPLICATION",
    apply: (role) => `ALTER ROLE ${role} NOREPLICATION`,
    undo: (role) => `ALTER ROLE ${role} REPLICATION`,
    replication: "down",
    queries: "possible",
    logSays: /WAL sender|replication/i,
  },
  {
    // The control: connections are lost and nothing else is wrong.
    name: "none",
    title: "every connection is closed and the login still works",
    apply: () => `SELECT 1`,
    undo: () => `SELECT 1`,
    replication: "up",
    queries: "possible",
    logSays: /terminating connection/,
  },
];

interface Answer {
  status: number;
  retryAfter: string | undefined;
  body: string;
}

/** What one scenario saw. Filled in `before`, read by the tests. */
interface Outcome {
  failed?: string;
  role: string;
  aliveDuring: boolean;
  /** Health statuses from the second second of the outage on. */
  healthDuring: number[];
  followerDuring: string | undefined;
  subDuring: string | undefined;
  liveDuring: string | undefined;
  freshDuring: { rows: number; refused: string | undefined };
  newShape: Answer;
  newQuery: Answer;
  logDuring: string;
  everything: string;
  recoveredMs: number | undefined;
  aliveAfter: boolean;
  postgres: { all: number; selected: number };
  follower: { rows: number; refetches: number; refused: string | undefined };
  fresh: { rows: number; refused: string | undefined };
  sub: { rows: number; refused: string | undefined };
  freshSub: { rows: number; refused: string | undefined };
  live: { count: number | undefined; refused: string | undefined };
  newShapeAfter: number;
  healthAfter: number;
}

function urlFor(role: string): string {
  const url = new URL(LIVE_PG_URL);
  url.username = role;
  url.password = PASSWORD;
  return url.toString();
}

function answerOf(res: { status: number; headers: Record<string, string>; body: string }): Answer {
  return { status: res.status, retryAfter: res.headers["retry-after"], body: res.body.slice(0, 400) };
}

async function quietly(mirror: ShapeMirror): Promise<void> {
  await mirror.catchUp().catch((err: unknown) => {
    mirror.refused ??= `threw ${err instanceof Error ? err.message : String(err)}`.slice(0, 200);
  });
}

interface Names {
  role: string;
  table: string;
  parents: string;
}

/** The table names must not contain the role's name: a row key in an answer names its table. */
function namesOf(loss: Loss): Names {
  return { role: `rl_${TAG}_${loss.name}`, table: `lt_${TAG}_${loss.name}`, parents: `lp_${TAG}_${loss.name}` };
}

/** Role and tables of one scenario. Run for one scenario at a time: grants on the database collide. */
async function prepare(admin: PostgresWireClient, loss: Loss): Promise<void> {
  const { role, table, parents } = namesOf(loss);
  const database = (await rowsOf(admin, `SELECT current_database() AS d`))[0]!.d!;
  await admin.query(`CREATE ROLE ${role} LOGIN REPLICATION PASSWORD '${PASSWORD}'`);
  await admin.query(`GRANT CREATE ON DATABASE "${database}" TO ${role}`);
  await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, n int, body text)`);
  await admin.query(`INSERT INTO ${table} SELECT g, g, 'before' FROM generate_series(1, 20) g`);
  await admin.query(`CREATE TABLE ${parents} (id int PRIMARY KEY, active boolean)`);
  await admin.query(`INSERT INTO ${parents} SELECT g, g <= 10 FROM generate_series(1, 40) g`);
  for (const t of [table, parents]) {
    await admin.query(`ALTER TABLE ${t} REPLICA IDENTITY FULL`);
    await admin.query(`ALTER TABLE ${t} OWNER TO ${role}`);
  }
}

async function cleanUp(admin: PostgresWireClient, loss: Loss, streamId: string | undefined): Promise<void> {
  const { role, table, parents } = namesOf(loss);
  await admin.query(loss.undo(role)).catch(() => {});
  if (streamId) await dropReplicationObjects(admin, streamId).catch(() => {});
  await admin.query(`DROP TABLE IF EXISTS ${table}, ${parents}`).catch(() => {});
  await admin.query(`DROP OWNED BY ${role}`).catch(() => {});
  await admin.query(`DROP ROLE IF EXISTS ${role}`).catch(() => {});
}

async function play(loss: Loss, streamId: string): Promise<Outcome> {
  const admin: PostgresWireClient = await openAdmin();
  const { role, table, parents } = namesOf(loss);
  const subWhere = `n IN (SELECT id FROM ${parents} WHERE active)`;
  let server: TargetServer | undefined;
  let undone = false;
  const out = { role } as Outcome;
  try {
    server = await TargetServer.start({ databaseUrl: urlFor(role), streamId, env: { ELECTRIC_INSECURE: "true" } });
    const port = (): number => server!.port;
    const follower = new ShapeMirror(port, { table });
    const sub = new ShapeMirror(port, { table, where: subWhere });
    const live = new ShapeMirror(port, { sql: `SELECT count(*) AS c FROM ${table}` }, "/v1/query");
    for (const mirror of [follower, sub, live]) await mirror.catchUp();
    assert.equal(follower.rows.size, 20, "the follower did not sync before the change");
    assert.equal(sub.rows.size, 10, "the subquery follower did not sync before the change");
    const logsBefore = server.logs().length;

    // The login stops working, every connection of the role is closed, and the
    // application keeps writing: rows arrive, and rows enter and leave the subquery shape.
    await admin.query(loss.apply(role));
    await admin.query(`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '${role}'`);
    await admin.query(`INSERT INTO ${table} SELECT g, g, 'during' FROM generate_series(21, 25) g`);
    await admin.query(`UPDATE ${parents} SET active = true WHERE id IN (15, 21, 22, 23)`);
    await admin.query(`UPDATE ${parents} SET active = false WHERE id IN (1, 2)`);

    out.healthDuring = [];
    const outageStarted = Date.now();
    while (Date.now() - outageStarted < OUTAGE_MS) {
      const res = await request(port(), "/v1/health", { timeoutMs: 2_000 });
      if (Date.now() - outageStarted > 1_500) out.healthDuring.push(res.status);
      await sleep(250);
    }
    out.aliveDuring = server.alive();
    await quietly(follower);
    await quietly(sub);
    await quietly(live);
    out.followerDuring = follower.refused;
    out.subDuring = sub.refused;
    out.liveDuring = live.refused;
    const freshDuring = new ShapeMirror(port, { table });
    await quietly(freshDuring);
    out.freshDuring = { rows: freshDuring.rows.size, refused: freshDuring.refused };
    out.newShape = answerOf(
      await request(port(), `/v1/shape?${qs({ table, where: "n > 3", offset: "-1" })}`, { timeoutMs: 8_000 })
    );
    out.newQuery = answerOf(
      await request(port(), `/v1/query?${qs({ sql: `SELECT id FROM ${table} WHERE n > 5`, offset: "-1" })}`, {
        timeoutMs: 8_000,
      })
    );
    out.logDuring = server.logs().slice(logsBefore);

    // The operator repairs the login. Nobody restarts the server.
    await admin.query(loss.undo(role));
    undone = true;
    await admin.query(`INSERT INTO ${table} SELECT g, g, 'after' FROM generate_series(26, 30) g`);
    await admin.query(`UPDATE ${parents} SET active = true WHERE id IN (16, 26, 27)`);
    const wanted = async (): Promise<{ all: number; selected: number }> => ({
      all: Number((await rowsOf(admin, `SELECT count(*) AS n FROM ${table}`))[0]!.n),
      selected: Number((await rowsOf(admin, `SELECT count(*) AS n FROM ${table} WHERE ${subWhere}`))[0]!.n),
    });
    out.postgres = await wanted();
    const repaired = Date.now();
    while (Date.now() - repaired < RECOVERS_WITHIN_MS && server.alive()) {
      await quietly(follower);
      await quietly(sub);
      if (follower.rows.size === out.postgres.all && sub.rows.size === out.postgres.selected && !sub.refused) {
        out.recoveredMs = Date.now() - repaired;
        break;
      }
      await sleep(200);
    }
    out.aliveAfter = server.alive();
    await quietly(live);
    const fresh = new ShapeMirror(port, { table });
    const freshSub = new ShapeMirror(port, { table, where: subWhere });
    await quietly(fresh);
    await quietly(freshSub);
    out.follower = { rows: follower.rows.size, refetches: follower.refetches, refused: follower.refused };
    out.sub = { rows: sub.rows.size, refused: sub.refused };
    out.fresh = { rows: fresh.rows.size, refused: fresh.refused };
    out.freshSub = { rows: freshSub.rows.size, refused: freshSub.refused };
    const counted = [...live.rows.values()][0] as { c?: unknown } | undefined;
    out.live = { count: counted?.c === undefined ? undefined : Number(counted.c), refused: live.refused };
    out.newShapeAfter = (
      await request(port(), `/v1/shape?${qs({ table, where: "n > 4", offset: "-1" })}`, { timeoutMs: 8_000 })
    ).status;
    out.healthAfter = (await request(port(), "/v1/health", { timeoutMs: 2_000 })).status;
    out.everything = [
      server.logs(),
      out.newShape.body,
      out.newQuery.body,
      out.followerDuring,
      out.subDuring,
      out.liveDuring,
      out.freshDuring.refused,
    ].join("\n");
  } catch (err) {
    out.failed = err instanceof Error ? (err.stack ?? err.message) : String(err);
  } finally {
    if (!undone) await admin.query(loss.undo(role)).catch(() => {});
    await server?.stop().catch(() => {});
    await admin.close();
  }
  return out;
}

describe("the server's database login stops working", { skip: !pgAvailable && "no live Postgres" }, () => {
  const outcomes = new Map<string, Outcome>();

  const streamIds = new Map<string, string>();

  before(async () => {
    const admin = await openAdmin();
    try {
      for (const loss of LOSSES) {
        streamIds.set(loss.name, `sec_${uniqueTag()}`.toLowerCase());
        await prepare(admin, loss);
      }
    } finally {
      await admin.close();
    }
    const played = await Promise.all(LOSSES.map((loss) => play(loss, streamIds.get(loss.name)!)));
    LOSSES.forEach((loss, i) => outcomes.set(loss.name, played[i]!));
  });

  after(async () => {
    const admin = await openAdmin();
    for (const loss of LOSSES) await cleanUp(admin, loss, streamIds.get(loss.name));
    await admin.close();
  });

  for (const loss of LOSSES) {
    describe(loss.title, () => {
      /** The outcome of this scenario; fails the test when the scenario itself broke. */
      const seen = (): Outcome => {
        const out = outcomes.get(loss.name)!;
        assert.equal(out.failed, undefined, "the scenario did not run to its end");
        return out;
      };
      const refusedToday = loss.queries === "refused" ? knownGap(`a login that fails is answered as a client mistake ${ISSUE}`) : {};

      it("the server keeps running", () => {
        assert.ok(seen().aliveDuring, "the server exited");
      });

      if (loss.replication === "down") {
        it("the health check does not say that all is well", () => {
          const statuses = seen().healthDuring;
          assert.ok(statuses.length > 0);
          assert.ok(!statuses.includes(200), `health answered ${[...new Set(statuses)].join(", ")}`);
        });
      } else {
        it("changes keep arriving, because the replication connection comes back", () => {
          assert.ok(seen().freshDuring.rows >= 25, `a new client got ${seen().freshDuring.rows} of 25 rows`);
        });
      }

      it("a new client of a shape the server already has is answered", () => {
        const fresh = seen().freshDuring;
        assert.equal(fresh.refused, undefined);
        assert.ok(fresh.rows >= 20, `${fresh.rows} rows`);
      });

      // Only where the stream is up does a follower meet the refusal: its subquery shape
      // gains rows, the read for them fails, and the client is sent back to start over.
      const followerRefusedToday = loss.name === "connections" ? refusedToday : {};

      it("a client that was following is not told that its request is wrong", followerRefusedToday, () => {
        const out = seen();
        for (const [who, refused] of [
          ["the follower", out.followerDuring],
          ["the follower of the subquery shape", out.subDuring],
          ["the follower of the live query", out.liveDuring],
        ] as const) {
          assert.ok(refused === undefined || refused.startsWith("503"), `${who} was answered ${refused}`);
        }
      });

      it(
        loss.queries === "refused"
          ? "a new shape is told to retry: 503 with Retry-After"
          : "a new shape is served or told to retry",
        refusedToday,
        () => {
          const answer = seen().newShape;
          if (loss.queries === "possible" && answer.status === 200) return;
          assert.equal(answer.status, 503, answer.body);
          assert.ok(answer.retryAfter, "no Retry-After");
        }
      );

      it(
        loss.queries === "refused"
          ? "a new live query is told to retry: 503 with Retry-After"
          : "a new live query is served or told to retry",
        refusedToday,
        () => {
          const answer = seen().newQuery;
          if (loss.queries === "possible" && answer.status === 200) return;
          assert.equal(answer.status, 503, answer.body);
          assert.ok(answer.retryAfter, "no Retry-After");
        }
      );

      it("no answer names the database role", refusedToday, () => {
        const out = seen();
        const answers = [out.newShape.body, out.newQuery.body, out.followerDuring, out.subDuring, out.liveDuring];
        const naming = answers.filter((text) => text?.includes(out.role));
        assert.deepEqual(naming, []);
      });

      it(
        "the log says what is wrong",
        loss.name === "connections" ? knownGap(`a refused connection is not logged ${ISSUE}`) : {},
        () => {
          assert.match(seen().logDuring, loss.logSays);
        }
      );

      it("the log is not filled by a reconnect loop", () => {
        const lines = seen().logDuring.split("\n").filter((line) => line.trim() !== "").length;
        assert.ok(lines <= MAX_LOG_LINES, `${lines} log lines in ${OUTAGE_MS / 1000} s`);
      });

      it("no password is in a log line or an answer", () => {
        const out = seen();
        assert.ok(!out.everything.includes(PASSWORD), "the role's password");
        assert.ok(!out.everything.includes(OTHER_PASSWORD), "the password it was changed to");
      });

      describe("once the login works again", () => {
        it("the server is still running and recovers by itself", () => {
          const out = seen();
          assert.ok(out.aliveAfter, "the server exited");
          assert.notEqual(out.recoveredMs, undefined, `clients were not right within ${RECOVERS_WITHIN_MS / 1000} s`);
        });

        it("a client that was following holds what Postgres has", () => {
          const out = seen();
          assert.equal(out.follower.refused, undefined);
          assert.equal(out.follower.rows, out.postgres.all);
        });

        it("a client that was following a plain shape did not have to start over", () => {
          assert.equal(seen().follower.refetches, 0);
        });

        it("a new client holds what Postgres has", () => {
          const out = seen();
          assert.equal(out.fresh.refused, undefined);
          assert.equal(out.fresh.rows, out.postgres.all);
        });

        it("a follower of a subquery shape holds the rows that entered and left in between", () => {
          const out = seen();
          assert.equal(out.sub.refused, undefined);
          assert.equal(out.sub.rows, out.postgres.selected);
        });

        it("a new client of the subquery shape holds what Postgres has", () => {
          const out = seen();
          assert.equal(out.freshSub.refused, undefined);
          assert.equal(out.freshSub.rows, out.postgres.selected);
        });

        it("a live query that was followed has the right answer", () => {
          const out = seen();
          assert.equal(out.live.refused, undefined);
          assert.equal(out.live.count, out.postgres.all);
        });

        it("new shapes are served and the health check says so", () => {
          const out = seen();
          assert.equal(out.newShapeAfter, 200);
          assert.equal(out.healthAfter, 200);
        });
      });
    });
  }
});
