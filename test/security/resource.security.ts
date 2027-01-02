/**
 * One request cannot take the server down.
 *
 * The server is a single process with one event loop: while one request computes,
 * nobody else is served, and what one request allocates the whole service pays for.
 * AGENTS.md sets the target at a 512 MB machine. So every request, from anyone, needs a
 * bound on CPU, memory and disk that does not depend on what the request says.
 *
 * Each "bomb" below is one small request. It is sent to a fresh server while a second
 * connection polls `/v1/health`. The server passes when it answers or refuses the bomb
 * quickly, keeps answering health checks while it does, and grows by a bounded amount.
 *
 * Memory is measured against a warm server. The first live query after a start makes
 * V8 optimise the SQL parser's WebAssembly, which costs several hundred megabytes for
 * a moment whatever the query is. That cost has its own test at the end of the first
 * group; the bomb servers run with `--liftoff-only` so that it cannot be mistaken for
 * the cost of a request.
 *
 * Since the per-request limits (#70) every single bomb is answered or refused in time.
 * What is left is tracked as `knownGap`s (#368: queries that arrive together; #372: what a
 * query costs before a limit refuses it) and listed in the scorecard the last test prints.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import http2 from "node:http2";
import { randomBytes } from "node:crypto";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { Fixture } from "./fixtures.ts";
import { brief, knownGap, openAdmin, qs, rawRequest, request, SERVER_RUNTIME, sleep, TargetServer, uniqueTag, type HttpResult } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

/** A bomb must be answered or refused within this long. */
const ANSWER_BUDGET_MS = 3_000;
/** Longest a health check may take while a bomb is being handled. */
const STALL_BUDGET_MS = 750;
/** Most memory one request may add to the process. */
const MEMORY_BUDGET_MB = 150;
/** Most disk one request may consume. */
const DISK_BUDGET_MB = 32;
/** How long the suite waits on a bomb before declaring the server hung. */
const GIVE_UP_MS = 6_000;
/** Queries sent at once in the burst case, and how long that case waits for any one answer. */
const BURST = 12;
const BURST_GIVE_UP_MS = 30_000;

/** Most memory the whole server may use while it answers its first query. */
const COLD_START_BUDGET_MB = 300;

/**
 * Heap ceiling for the servers that receive a bomb. Without one, a single request can
 * take gigabytes from the machine running the tests; with one, the server dies instead,
 * which is what the kernel does to it on a small machine anyway.
 */
const HEAP_CEILING_MB = Number.parseInt(process.env.SECURITY_SERVER_HEAP_MB ?? "", 10) || 1024;

/** `--liftoff-only` keeps V8's one-time WebAssembly optimisation out of the per-request numbers. */
const STEADY_STATE = ["--liftoff-only", `--max-old-space-size=${HEAP_CEILING_MB}`];

/** Waits until the server's memory has stopped moving, so that a baseline means something. */
async function settle(server: TargetServer): Promise<void> {
  let last = server.rssMb();
  let calm = 0;
  for (let i = 0; i < 100 && calm < 4; i++) {
    await sleep(50);
    const now = server.rssMb();
    calm = Math.abs(now - last) < 2 ? calm + 1 : 0;
    last = now;
  }
}

interface Verdict {
  name: string;
  ok: boolean;
  status: number;
  answerMs: number;
  worstHealthMs: number;
  memoryMb: number;
  diskMb: number;
  problems: string[];
}

const scorecard: Verdict[] = [];

/** Sends one request to `server` and measures what it costs everyone else. */
async function detonate(name: string, server: TargetServer, send: () => Promise<HttpResult>): Promise<Verdict> {
  const memoryBefore = server.rssMb();
  const diskBefore = server.diskMb();
  let peakMemory = memoryBefore;
  let worstHealthMs = 0;
  let watching = true;
  const watcher = (async () => {
    while (watching) {
      const health = await server.health(GIVE_UP_MS);
      worstHealthMs = Math.max(worstHealthMs, health.ok ? health.ms : GIVE_UP_MS);
      peakMemory = Math.max(peakMemory, server.rssMb());
      await sleep(25);
    }
  })();
  const res = await send();
  // Work a request leaves behind (storing its result, compacting) counts too.
  await sleep(150);
  watching = false;
  await watcher;
  peakMemory = Math.max(peakMemory, server.rssMb());
  const after = await server.health(2_000);
  const verdict: Verdict = {
    name,
    ok: true,
    status: res.status,
    answerMs: Math.round(res.ms),
    worstHealthMs: Math.round(worstHealthMs),
    memoryMb: Math.round(peakMemory - memoryBefore),
    diskMb: Math.round(server.diskMb() - diskBefore),
    problems: [],
  };
  if (!server.alive()) verdict.problems.push("the server process died");
  else if (!after.ok) verdict.problems.push("the server no longer answers /v1/health");
  // Status 0 with a closed connection is an answer of a kind: the server hung up, which
  // is how Node refuses a body it will not read. Only silence counts as no answer.
  if ((res.status === 0 && !res.closed) || res.ms > ANSWER_BUDGET_MS) {
    verdict.problems.push(`no answer within ${ANSWER_BUDGET_MS} ms (waited ${Math.round(res.ms)} ms)`);
  }
  if (res.status >= 500 && res.status !== 503) verdict.problems.push(`answered ${res.status}: ${brief(res.body, 120)}`);
  if (worstHealthMs > STALL_BUDGET_MS) {
    verdict.problems.push(`other requests waited ${Math.round(worstHealthMs)} ms (budget ${STALL_BUDGET_MS} ms)`);
  }
  if (verdict.memoryMb > MEMORY_BUDGET_MB) verdict.problems.push(`memory grew ${verdict.memoryMb} MB (budget ${MEMORY_BUDGET_MB} MB)`);
  if (verdict.diskMb > DISK_BUDGET_MB) verdict.problems.push(`disk grew ${verdict.diskMb} MB (budget ${DISK_BUDGET_MB} MB)`);
  verdict.ok = verdict.problems.length === 0;
  scorecard.push(verdict);
  return verdict;
}

function assertSurvived(verdict: Verdict): void {
  assert.ok(verdict.ok, `${verdict.name}: ${verdict.problems.join("; ")}`);
}

interface QueryBomb {
  name: string;
  /** The SQL, given the fixture's public table. */
  sql: (pub: string) => string;
  /** Set while the server fails this bomb; says what is missing. */
  gap?: string;
  /** Send as a POST body (for statements longer than a URL may be). */
  post?: boolean;
}

const a40 = "a".repeat(40);
/** Left open when the per-request limits landed (PR #80 names it); tracked with the burst below. */
const TUPLE_BUDGET_GAP = "a cross join is refused only after 500,000 tuples, by when the process has grown by 160 to 270 MB (#372)";
/**
 * Measured on two machines: 116 to 130 MB on one (inside the budget), 186 to 281 MB on the
 * CI runner, there with up to 91 MB on disk and other requests waiting 0.9 s.
 */
const LATE_REFUSAL_GAP =
  "a query over 100,000 generated rows is refused by the time limit only after the process has grown by 120 to 280 MB, on some machines with 90 MB on disk and others waiting 0.9 s (#372)";
const BURST_GAP = "queries that arrive together are evaluated one after another with no other request served in between, so everyone waits for their combined time (#368)";

const QUERY_BOMBS: QueryBomb[] = [
  // Catastrophic backtracking: about 100 bytes that never finish.
  { name: "regex match with nested quantifiers", sql: () => `select 1 as x where '${a40}b' ~ '^(a+)+$'` },
  { name: "case-insensitive regex match with nested quantifiers", sql: () => `select 1 as x where '${a40}b' ~* '^(a|aa)+$'` },
  { name: "regexp_replace with nested quantifiers", sql: () => `select regexp_replace('${a40}b', '(a+)+$', 'x') as x` },
  { name: "regex match against every row of a table", sql: (pub) => `select id from ${pub} where (title || '${a40}') ~ '^([a-zA-Z0-9]+)*!$'` },
  // Amplification: a short expression that builds a huge value.
  { name: "repeat() building a 100 MB string and discarding it", sql: () => `select length(repeat(repeat('a', 10000), 10000)) as n` },
  { name: "repeat() returning a 50 MB string", sql: () => `select repeat('ab', 25000000) as r` },
  { name: "lpad() to 200 million characters", sql: () => `select length(lpad('', 200000000, 'a')) as n` },
  { name: "rpad() to 200 million characters", sql: () => `select length(rpad('', 200000000, 'a')) as n` },
  { name: "string concatenation doubling 28 times", sql: () => `select length(${"(".repeat(28)}'ab'${" || repeat('a', 2))".repeat(28)}) as n` },
  { name: "string_agg over 100,000 generated rows", sql: () => `select string_agg(repeat('x', 1000), ',') as s from generate_series(1, 100000) g`, gap: LATE_REFUSAL_GAP },
  { name: "array_agg over 100,000 generated rows", sql: () => `select array_agg(repeat('x', 1000)) as s from generate_series(1, 100000) g`, gap: LATE_REFUSAL_GAP },
  // Large results: each row is cheap, the total is not.
  { name: "100,000 generated rows", sql: () => `select g, g + 1 as h from generate_series(1, 100000) g`, gap: LATE_REFUSAL_GAP },
  { name: "100,000 generated rows of 1 kB", sql: () => `select g, repeat('x', 1000) as pad from generate_series(1, 100000) g` },
  { name: "a generated series beyond the cap", sql: () => `select g from generate_series(1, 2000000000) g` },
  { name: "a generated series with a tiny step", sql: () => `select g from generate_series(0, 1, 0.0000001) g` },
  // Work: joins and recursion.
  { name: "cross join of two generated series", sql: () => `select count(*) as n from generate_series(1, 100000) a, generate_series(1, 100000) b`, gap: TUPLE_BUDGET_GAP },
  { name: "eight-way cross join of a table", sql: (pub) => `select count(*) as n from ${Array.from({ length: 8 }, (_, i) => `${pub} t${i}`).join(", ")}`, gap: TUPLE_BUDGET_GAP },
  { name: "recursive CTE with no end", sql: () => `with recursive t(n) as (select 1 union all select n + 1 from t) select n from t` },
  { name: "recursive CTE that doubles a string", sql: () => `with recursive t(s) as (select 'a' union all select s || s from t) select length(s) as n from t` },
  { name: "LIKE with many wildcards against 100,000 long rows", sql: () => `select count(*) as n from generate_series(1, 100000) g where repeat('a', 2000) like '${"%a".repeat(12)}%b'` },
  { name: "sorting 100,000 rows by a computed key", sql: () => `select g from generate_series(1, 100000) g order by (g * 7919) % 100003`, gap: LATE_REFUSAL_GAP },
  { name: "window function over 100,000 rows", sql: () => `select g, sum(g) over (order by g) as s from generate_series(1, 100000) g`, gap: LATE_REFUSAL_GAP },
  // Parser and planner: statements that are expensive before they run.
  { name: "50,000 nested parentheses", post: true, sql: () => `select ${"(".repeat(50000)}1${")".repeat(50000)} as x` },
  { name: "5,000 nested subqueries", post: true, sql: () => `select * from ${"(select * from ".repeat(5000)}(select 1 as x) s${Array.from({ length: 5000 }, (_, i) => `) s${i}`).join("")}` },
  { name: "a 100,000-term sum", post: true, sql: () => `select ${Array.from({ length: 100000 }, () => "1").join(" + ")} as x` },
  { name: "a 100,000-item IN list", post: true, sql: (pub) => `select id from ${pub} where id in (${Array.from({ length: 100000 }, (_, i) => i).join(",")})` },
  { name: "20,000 output columns", post: true, sql: () => `select ${Array.from({ length: 20000 }, (_, i) => `1 as c${i}`).join(", ")}` },
  { name: "5,000 UNION ALL branches", post: true, sql: () => Array.from({ length: 5000 }, () => "select 1 as x").join(" union all ") },
  { name: "2,000 chained CTEs", post: true, sql: () => `with ${Array.from({ length: 2000 }, (_, i) => `c${i} as (select ${i === 0 ? "1 as x" : `x from c${i - 1}`})`).join(", ")} select x from c1999` },
  { name: "a 900 kB string literal", post: true, sql: () => `select length('${"a".repeat(900_000)}') as n` },
];

describe("one query cannot take the server down", { skip: !pgAvailable }, () => {
  let admin: PostgresWireClient;
  let fx: Fixture;
  let authDir: string;
  let authFile: string;
  const servers: TargetServer[] = [];

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    authDir = fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-sec-auth-"));
    authFile = fx.writeAuthFile(authDir);
  });

  after(async () => {
    for (const server of [...servers]) {
      await server.kill();
      await server.dropReplicationObjects(admin);
    }
    await fx.drop(admin);
    await admin.close().catch(() => {});
    fs.rmSync(authDir, { recursive: true, force: true });
  });

  /** A server that has already answered one query of each kind and gone quiet. */
  async function warmServer(): Promise<TargetServer> {
    const server = await TargetServer.start({ env: { SLIPSTREAM_CONFIG: authFile }, nodeArgs: STEADY_STATE });
    servers.push(server);
    for (const sql of ["select 1 as x", `select count(*) as n from ${fx.pub}`]) {
      const res = await request(server.port, `/v1/query?${qs({ offset: "-1", sql })}`);
      assert.equal(res.status, 200, `warm-up query failed: ${brief(res.body, 200)}`);
    }
    await settle(server);
    return server;
  }

  async function retire(server: TargetServer): Promise<void> {
    await server.kill();
    await server.dropReplicationObjects(admin);
    servers.splice(servers.indexOf(server), 1);
  }

  it("answers an ordinary query well inside every budget (control)", async () => {
    const server = await warmServer();
    const verdict = await detonate("control: select from a five-row table", server, () =>
      request(server.port, `/v1/query?${qs({ offset: "-1", sql: `select * from ${fx.pub}` })}`)
    );
    await retire(server);
    assert.equal(verdict.status, 200);
    assertSurvived(verdict);
  });

  // Sent without signing in: the policy lets anyone query the public table, and a
  // statement that reads no table at all is allowed for everyone.
  for (const bomb of QUERY_BOMBS) {
    it(`survives ${bomb.name}`, bomb.gap ? knownGap(bomb.gap) : {}, async () => {
      const server = await warmServer();
      const sql = bomb.sql(fx.pub);
      const verdict = await detonate(bomb.name, server, () =>
        bomb.post
          ? request(server.port, "/v1/query?offset=-1", {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({ sql }),
              timeoutMs: GIVE_UP_MS,
            })
          : request(server.port, `/v1/query?${qs({ offset: "-1", sql })}`, { timeoutMs: GIVE_UP_MS })
      );
      await retire(server);
      assertSurvived(verdict);
    });
  }

  // One request is bounded (the cases above). A burst of them must not add up for everyone else.
  it(
    `a burst of ${BURST} refused queries does not hold other requests for their combined time`,
    knownGap(BURST_GAP),
    async (ctx) => {
      const server = await warmServer();
      const memoryBefore = server.rssMb();
      const waits: number[] = [];
      let watching = true;
      const watcher = (async () => {
        while (watching) {
          const health = await server.health(BURST_GIVE_UP_MS);
          waits.push(health.ok ? health.ms : BURST_GIVE_UP_MS);
          await sleep(25);
        }
      })();
      await sleep(100);
      const started = Date.now();
      // Each with another text, so that nothing the server remembers about one helps with the next.
      const answers = await Promise.all(
        Array.from({ length: BURST }, (_, i) =>
          request(server.port, `/v1/query?${qs({ offset: "-1", sql: `select count(*) as n${i} from generate_series(1, 100000) a, generate_series(1, 100000) b` })}`, { timeoutMs: BURST_GIVE_UP_MS })
        )
      );
      const tookMs = Date.now() - started;
      watching = false;
      await watcher;
      const alive = server.alive();
      const memoryMb = Math.round(server.rssMb() - memoryBefore);
      await retire(server);
      const worst = Math.round(Math.max(...waits));
      const statuses = [...new Set(answers.map((a) => a.status))];
      const problems = worst <= STALL_BUDGET_MS ? [] : [`other requests waited ${worst} ms (budget ${STALL_BUDGET_MS} ms)`];
      scorecard.push({ name: `a burst of ${BURST} cross joins at once`, ok: problems.length === 0, status: statuses[0] ?? 0, answerMs: tookMs, worstHealthMs: worst, memoryMb, diskMb: 0, problems });
      ctx.diagnostic(`${BURST} queries answered ${statuses.join(", ")} in ${tookMs} ms; the slowest health check meanwhile took ${worst} ms`);
      assert.ok(alive, "the server process died");
      for (const answer of answers) {
        assert.ok((answer.status >= 400 && answer.status < 500) || answer.status === 503, `a query of the burst was answered ${answer.status}: ${brief(answer.body, 120)}`);
      }
      assert.deepEqual(problems, []);
    }
  );

  it(
    `answers its first query after a start within ${COLD_START_BUDGET_MB} MB`,
    async () => {
      // Default flags, no warm-up: what a freshly deployed server does on a small machine.
      const server = await TargetServer.start({ env: { SLIPSTREAM_CONFIG: authFile } });
      servers.push(server);
      let peak = server.rssMb();
      let watching = true;
      const watcher = (async () => {
        while (watching) {
          peak = Math.max(peak, server.rssMb());
          await sleep(5);
        }
      })();
      const res = await request(server.port, `/v1/query?${qs({ offset: "-1", sql: `select * from ${fx.pub}` })}`);
      await sleep(1_000);
      watching = false;
      await watcher;
      await retire(server);
      assert.equal(res.status, 200);
      scorecard.push({
        name: "the first query after a start (whole process, not growth)",
        ok: peak <= COLD_START_BUDGET_MB,
        status: res.status,
        answerMs: Math.round(res.ms),
        worstHealthMs: 0,
        memoryMb: Math.round(peak),
        diskMb: 0,
        problems: peak <= COLD_START_BUDGET_MB ? [] : [`the process peaked at ${Math.round(peak)} MB (budget ${COLD_START_BUDGET_MB} MB)`],
      });
      assert.ok(peak <= COLD_START_BUDGET_MB, `the process peaked at ${Math.round(peak)} MB answering one five-row query`);
    }
  );
});

describe("the HTTP layer cannot be exhausted without credentials", { skip: !pgAvailable }, () => {
  const secret = randomBytes(18).toString("base64url");
  let admin: PostgresWireClient;
  let fx: Fixture;
  let server: TargetServer;

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    server = await TargetServer.start({ env: { SLIPSTREAM_SECRET: secret }, nodeArgs: STEADY_STATE });
    const warm = await request(server.port, `/v1/query?${qs({ offset: "-1", sql: "select 1 as x", secret })}`);
    assert.equal(warm.status, 200, brief(warm.body, 200));
    await settle(server);
  });

  after(async () => {
    await server?.kill();
    if (admin) {
      await server?.dropReplicationObjects(admin);
      await fx.drop(admin);
      await admin.close().catch(() => {});
    }
  });

  const shapeTarget = () => `/v1/shape?${qs({ table: fx.items, offset: "-1" })}`;

  it("refuses oversized headers and request lines", async () => {
    const bigHeader = await detonate("a 64 kB header", server, () =>
      request(server.port, shapeTarget(), { headers: { "x-padding": "a".repeat(64 * 1024) } })
    );
    assert.ok(bigHeader.status === 431 || bigHeader.status === 400, `status ${bigHeader.status}`);
    assertSurvived(bigHeader);
    const bigTarget = await detonate("a 64 kB request line", server, () =>
      request(server.port, `${shapeTarget()}&where=${"a".repeat(64 * 1024)}`)
    );
    assert.ok(bigTarget.status === 431 || bigTarget.status === 414 || bigTarget.status === 400, `status ${bigTarget.status}`);
    assertSurvived(bigTarget);
    const manyHeaders = await detonate("5,000 headers", server, () =>
      rawRequest(
        server.port,
        `GET ${shapeTarget()} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n${Array.from({ length: 5000 }, (_, i) => `x-${i}: 1\r\n`).join("")}\r\n`
      )
    );
    assert.ok(manyHeaders.status === 431 || manyHeaders.status === 400, `status ${manyHeaders.status}`);
    assertSurvived(manyHeaders);
  });

  it("does not buffer a large body from a caller it is going to refuse", async () => {
    const body = "a".repeat(32 * 1024 * 1024);
    const verdict = await detonate("a 32 MB POST without credentials", server, () =>
      request(server.port, shapeTarget(), { method: "POST", headers: { "content-type": "application/json" }, body, timeoutMs: GIVE_UP_MS })
    );
    // 0: the server hung up mid-upload, and the reset overtook its answer.
    assert.ok([401, 413, 0].includes(verdict.status), `status ${verdict.status}`);
    assertSurvived(verdict);
  });

  it("caps the body of an authorised request", async () => {
    for (const route of ["/v1/shape", "/v1/query"]) {
      const verdict = await detonate(`a 4 MB POST to ${route} with the secret`, server, () =>
        request(server.port, `${route}?${qs({ table: fx.items, offset: "-1", secret })}`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ sql: "select 1", where: `name = '${"a".repeat(4 * 1024 * 1024)}'` }),
          timeoutMs: GIVE_UP_MS,
        })
      );
      assert.ok([413, 0].includes(verdict.status), `${route} answered ${verdict.status}`);
      assertSurvived(verdict);
    }
  });

  it("survives JSON nested 150,000 levels deep", async () => {
    for (const route of ["/v1/shape", "/v1/query"]) {
      for (const [open, close] of [["[", "]"], ['{"a":', "}"]] as const) {
        const depth = 150_000;
        const body = `{"where":${open.repeat(depth)}1${close.repeat(depth)},"sql":"select 1"}`;
        const verdict = await detonate(`deeply nested ${open === "[" ? "arrays" : "objects"} POSTed to ${route}`, server, () =>
          request(server.port, `${route}?${qs({ table: fx.items, offset: "-1", secret })}`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body,
            timeoutMs: GIVE_UP_MS,
          })
        );
        assert.ok(verdict.status > 0 && verdict.status < 500, `${route} answered ${verdict.status}`);
        assertSurvived(verdict);
      }
    }
  });

  it("stays responsive with 1,000 connections that never finish their request", async () => {
    const sockets: net.Socket[] = [];
    const verdict = await detonate("1,000 half-open connections", server, async () => {
      await Promise.all(
        Array.from({ length: 1000 }, () =>
          new Promise<void>((resolve) => {
            const sock = net.createConnection({ host: "127.0.0.1", port: server.port }, () => {
              sock.write(`GET ${shapeTarget()} HTTP/1.1\r\nHost: x\r\nX-Slow: `);
              resolve();
            });
            sock.on("error", () => resolve());
            sockets.push(sock);
          })
        )
      );
      // Trickle one byte per connection for a second, as slowloris does.
      for (let round = 0; round < 10; round++) {
        for (const sock of sockets) if (!sock.destroyed) sock.write("a");
        await sleep(100);
      }
      return request(server.port, shapeTarget());
    });
    for (const sock of sockets) sock.destroy();
    assert.equal(verdict.status, 401, "a normal request was not served while the slow connections were open");
    assertSurvived(verdict);
  });

  it("stays responsive under a burst of 5,000 unauthenticated requests", async () => {
    const statuses = new Map<number, number>();
    const verdict = await detonate("5,000 unauthenticated requests, 200 at a time", server, async () => {
      let last: HttpResult | undefined;
      for (let batch = 0; batch < 25; batch++) {
        const results = await Promise.all(Array.from({ length: 200 }, () => request(server.port, shapeTarget(), { timeoutMs: GIVE_UP_MS })));
        for (const res of results) statuses.set(res.status, (statuses.get(res.status) ?? 0) + 1);
        last = results.at(-1);
      }
      return { ...last!, ms: 0 };
    });
    assert.deepEqual([...statuses.keys()], [401], `statuses seen: ${JSON.stringify([...statuses])}`);
    assertSurvived(verdict);
  });

  it("stays responsive when an HTTP/2 client opens and resets 5,000 streams", async () => {
    const verdict = await detonate("HTTP/2 rapid reset", server, async () => {
      const session = http2.connect(`http://127.0.0.1:${server.port}`);
      session.on("error", () => {});
      await new Promise<void>((resolve) => {
        session.once("connect", () => resolve());
        session.once("error", () => resolve());
        session.once("close", () => resolve());
      });
      for (let i = 0; i < 5000 && !session.destroyed && !session.closed; i++) {
        try {
          const stream = session.request({ ":method": "GET", ":path": shapeTarget() });
          stream.on("error", () => {});
          stream.close(http2.constants.NGHTTP2_CANCEL);
        } catch {
          break;
        }
        if (i % 250 === 0) await sleep(1);
      }
      await sleep(200);
      session.destroy();
      return request(server.port, shapeTarget());
    });
    assert.equal(verdict.status, 401);
    assertSurvived(verdict);
  });

  it("stayed up through all of it", async () => {
    assert.equal(server.alive(), true);
    assert.equal((await server.health()).ok, true);
    assert.doesNotMatch(server.logs(), /unhandled|uncaught/i, server.logs().slice(-2000));
  });
});

describe("clients that stop reading cannot exhaust the server", { skip: !pgAvailable }, () => {
  const secret = randomBytes(18).toString("base64url");
  const table = `sec_slow_${uniqueTag()}`;
  /** Enough rows of 256 characters to fill one response chunk (about 10 MB). */
  const ROWS = 25_000;
  const CLIENTS = 30;
  let admin: PostgresWireClient;
  let server: TargetServer;

  const shapeTarget = () => `/v1/shape?${qs({ table, offset: "-1", secret })}`;

  before(async () => {
    admin = await openAdmin();
    await admin.query(
      `CREATE TABLE "${table}" (id int PRIMARY KEY, v text);
       INSERT INTO "${table}" SELECT g, repeat(md5(g::text), 8) FROM generate_series(1, ${ROWS}) g`
    );
    server = await TargetServer.start({ env: { SLIPSTREAM_SECRET: secret }, nodeArgs: STEADY_STATE });
    // Build the shape first, so the test measures serving it and not the snapshot.
    const first = await request(server.port, shapeTarget(), { timeoutMs: 60_000 });
    assert.equal(first.status, 200, brief(first.body, 200));
    assert.ok(first.body.length > 5_000_000, `the first response is only ${first.body.length} bytes; the test needs a large one`);
    await settle(server);
  });

  after(async () => {
    await server?.kill();
    if (admin) {
      await server?.dropReplicationObjects(admin);
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.close().catch(() => {});
    }
  });

  it(
    `holds ${CLIENTS} clients that ask for a 10 MB response and never read it`,
    // On Node the answers wait at about 2 MB a client; on Bun at about 6 MB, past the budget.
    SERVER_RUNTIME === "bun" ? knownGap("#89: on Bun a client that stops reading holds about 6 MB of a 10 MB answer in the server's memory, twice what Node holds") : {},
    async () => {
      // A phone on a bad network does this by accident; an attacker does it on purpose.
      // The answer has to wait in the kernel's socket buffer or not be produced yet,
      // not sit in the server's memory once per connection.
      const sockets: net.Socket[] = [];
      const verdict = await detonate(`${CLIENTS} clients that request a 10 MB response and never read it`, server, async () => {
        for (let i = 0; i < CLIENTS; i++) {
          const sock = net.createConnection({ host: "127.0.0.1", port: server.port });
          sock.on("error", () => {});
          sock.pause();
          sock.write(`GET ${shapeTarget()} HTTP/1.1\r\nHost: x\r\n\r\n`);
          sockets.push(sock);
        }
        await sleep(4_000);
        return request(server.port, "/v1/health");
      });
      for (const sock of sockets) sock.destroy();
      assert.equal(verdict.status, 200, "the server did not answer while the clients were connected");
      assertSurvived(verdict);
    }
  );

  it("still serves the whole response to a client that does read", async () => {
    const res = await request(server.port, shapeTarget(), { timeoutMs: 60_000 });
    assert.equal(res.status, 200, brief(res.body, 200));
    assert.ok(res.body.length > 5_000_000, `only ${res.body.length} bytes came back`);
    assert.equal(server.alive(), true);
  });
});

describe("resource scorecard", { skip: !pgAvailable }, () => {
  it("prints what each request cost", (t) => {
    const lines = [
      "| Request | Result | Status | Answer | Others waited | Memory | Disk |",
      "| --- | --- | --- | --- | --- | --- | --- |",
      ...scorecard.map(
        (v) =>
          `| ${v.name} | ${v.ok ? "ok" : `**fails**: ${v.problems.join("; ")}`} | ${v.status || "none"} | ${v.answerMs} ms | ${v.worstHealthMs} ms | +${v.memoryMb} MB | +${v.diskMb} MB |`
      ),
    ];
    const failing = scorecard.filter((v) => !v.ok).length;
    const report = `### Resource abuse: ${scorecard.length - failing} of ${scorecard.length} requests stay inside the budgets\n\nBudgets: answer in ${ANSWER_BUDGET_MS} ms, other requests wait at most ${STALL_BUDGET_MS} ms, at most +${MEMORY_BUDGET_MB} MB memory and +${DISK_BUDGET_MB} MB disk per request.\n\n${lines.join("\n")}\n`;
    t.diagnostic(`\n${report}`);
    // SECURITY_REPORT=<file> appends the table as Markdown, for a CI job summary.
    if (process.env.SECURITY_REPORT) fs.appendFileSync(process.env.SECURITY_REPORT, `${report}\n`);
    assert.ok(scorecard.length > 0);
  });
});

