/**
 * Regression tests for issue #368: many live queries that arrive together must not keep
 * every other request waiting for their combined evaluation time.
 *
 * Each evaluation is bounded, but a burst used to be evaluated back to back without the
 * server reading a socket in between, so a health check waited for the whole burst.
 */

import assert from "node:assert/strict";
import http from "node:http";
import { describe, it } from "node:test";
import { nextEventLoopTurn, SharedTurns } from "../src/event-loop.ts";
import {
  startServer,
  type RelationInfo,
  type SnapshotProvider,
} from "../src/index.ts";

function busyWait(ms: number): void {
  const until = performance.now() + ms;
  while (performance.now() < until) {
    // Spin: stands in for a synchronous evaluation.
  }
}

const relation: RelationInfo = {
  oid: 368,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "v", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false, notNull: true },
  ],
};
// Enough rows that a burst takes many times as long as one health check may wait, on a fast
// machine too: with few rows the ordinary wait of a turn or two is a large part of the burst.
const rows = Array.from({ length: 20_000 }, (_, i) => ({ id: String(i), v: String(i % 7) }));

const snapshotProvider: SnapshotProvider = {
  async getRelationInfo(_schema, table) {
    return table === "items" ? relation : null;
  },
  async queryTableSnapshot() {
    return { relation, lsn: 100n, pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] }, rows };
  },
};

interface Answer {
  status: number;
  body: string;
  ms: number;
}

/** One request on a connection of its own, as a health check or a new client makes it. */
function get(url: string, sql?: string): Promise<Answer> {
  const began = performance.now();
  return new Promise((resolve, reject) => {
    const req = http.request(
      url,
      {
        agent: false,
        method: sql === undefined ? "GET" : "POST",
        headers: sql === undefined ? {} : { "content-type": "application/json" },
      },
      (res) => {
        let body = "";
        res.setEncoding("utf8");
        res.on("data", (chunk) => (body += chunk));
        res.on("end", () =>
          resolve({ status: res.statusCode ?? 0, body, ms: performance.now() - began })
        );
      }
    );
    req.on("error", reject);
    req.end(sql === undefined ? undefined : JSON.stringify({ sql }));
  });
}

/** Sends `statements` at once and reports how long health checks took meanwhile. */
async function burst(base: string, statements: readonly string[]) {
  const began = performance.now();
  let running = true;
  const answers = Promise.all(
    statements.map((sql) => get(`${base}/v1/query?offset=-1`, sql))
  ).finally(() => {
    running = false;
  });
  const health: Answer[] = [];
  while (running) {
    health.push(await get(`${base}/v1/health`));
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  return {
    answers: await answers,
    burstMs: performance.now() - began,
    slowestHealthMs: Math.max(...health.map((h) => h.ms)),
    health,
  };
}

async function withServer(run: (base: string) => Promise<void>): Promise<void> {
  const server = await startServer({ port: 0, hostname: "127.0.0.1", snapshotProvider });
  try {
    // The first statements also load and warm up the parser, which is not what is measured.
    for (let i = 1; i <= 5; i++) {
      const warmUp = `select v, count(*) as n, sum(id) as s from items where id < ${i} group by v`;
      await get(`${server.url}/v1/query?offset=-1`, warmUp);
    }
    await run(server.url);
  } finally {
    await server.stop();
  }
}

function assertServedMeanwhile(
  result: Awaited<ReturnType<typeof burst>>,
  what: string
): void {
  assert.ok(result.health.every((h) => h.status === 200));
  // The burst is worth many evaluations; a health check may wait for one or two.
  assert.ok(
    result.slowestHealthMs < result.burstMs / 3,
    `${what}: a health check waited ${result.slowestHealthMs.toFixed(0)} ms of a burst of ${result.burstMs.toFixed(0)} ms`
  );
}

describe("SharedTurns", () => {
  it("lets the event loop go round between two pieces of work that use the budget", async () => {
    const turns = new SharedTurns(10);
    let polls = 0;
    let running = true;
    const count = () => {
      polls++;
      if (running) setImmediate(count);
    };
    setImmediate(count);
    const pollsAtStart: number[] = [];
    await Promise.all(
      Array.from({ length: 8 }, async () => {
        await turns.next();
        pollsAtStart.push(polls);
        busyWait(12);
      })
    );
    running = false;
    for (let i = 1; i < pollsAtStart.length; i++) {
      assert.ok(
        pollsAtStart[i]! - pollsAtStart[i - 1]! >= 2,
        `pieces ${i - 1} and ${i} ran without a full turn in between: ${pollsAtStart.join(", ")}`
      );
    }
  });

  it("keeps the order of arrival, and a newcomer does not go ahead", async () => {
    const turns = new SharedTurns(5);
    const order: string[] = [];
    const task = async (name: string) => {
      await turns.next();
      order.push(name);
      busyWait(6);
    };
    const first = [task("a"), task("b"), task("c"), task("d")];
    while (order.length < 2) await nextEventLoopTurn();
    const late = task("late");
    await Promise.all([...first, late]);
    assert.deepEqual(order, ["a", "b", "c", "d", "late"]);
  });

  it("does not hold a lone caller, and runs small pieces of many callers in one turn", async () => {
    const turns = new SharedTurns(1_000);
    let polls = 0;
    let running = true;
    const count = () => {
      polls++;
      if (running) setImmediate(count);
    };
    setImmediate(count);
    await turns.next();
    assert.equal(polls, 0, "a lone caller goes on at once");
    const pollsAtStart: number[] = [];
    await Promise.all(
      Array.from({ length: 50 }, async () => {
        await turns.next();
        pollsAtStart.push(polls);
      })
    );
    running = false;
    assert.equal(pollsAtStart.length, 50);
    assert.ok(new Set(pollsAtStart).size <= 2, `spread over many turns: ${pollsAtStart.join(", ")}`);
  });

  it("goes on after a caller that throws, and after a pause", async () => {
    const turns = new SharedTurns(5);
    const results = await Promise.allSettled(
      [0, 1, 2, 3].map(async (i) => {
        await turns.next();
        busyWait(6);
        if (i % 2 === 0) throw new Error("refused");
        return i;
      })
    );
    assert.deepEqual(
      results.map((r) => r.status),
      ["rejected", "fulfilled", "rejected", "fulfilled"]
    );
    await new Promise((resolve) => setTimeout(resolve, 20));
    await turns.next();
  });
});

describe("a burst of live queries (#368)", () => {
  it("does not hold other requests while refused queries are evaluated", async () => {
    await withServer(async (base) => {
      const result = await burst(
        base,
        Array.from(
          { length: 20 },
          (_, i) =>
            `select count(*) as n${i} from generate_series(1, 100000) a, generate_series(1, 100000) b`
        )
      );
      assert.deepEqual([...new Set(result.answers.map((a) => a.status))], [400]);
      assertServedMeanwhile(result, "refused queries");
    });
  });

  it("does not hold other requests while queries on a table take their first snapshot", async () => {
    await withServer(async (base) => {
      const result = await burst(
        base,
        Array.from(
          { length: 24 },
          (_, i) => `select v, count(*) as n, sum(id) as s from items where id >= ${i} group by v`
        )
      );
      for (const [i, answer] of result.answers.entries()) {
        assert.equal(answer.status, 200, answer.body);
        const counted = (JSON.parse(answer.body) as Array<{ value?: { n: unknown } }>)
          .reduce((n, m) => n + Number(m.value?.n ?? 0), 0);
        assert.equal(counted, rows.length - i, "every query has its whole answer");
      }
      assertServedMeanwhile(result, "queries on a table");
    });
  });

  it("does not hold other requests while very long statements are parsed", async () => {
    await withServer(async (base) => {
      const long = (i: number) =>
        `select ${i} as x where ${Array.from({ length: 2500 }, (_, k) => `${k} = ${k + i}`).join(" or ")}`;
      const result = await burst(base, Array.from({ length: 14 }, (_, i) => long(i)));
      assert.deepEqual([...new Set(result.answers.map((a) => a.status))], [200]);
      assertServedMeanwhile(result, "long statements");
    });
  });
});
