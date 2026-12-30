/**
 * The offset a subset answer names, and the log after it (#159).
 *
 * In on-demand sync (`log=changes_only` plus subset requests, TanStack's `on-demand`
 * mode) the client takes the `electric-offset` of every subset answer as its new
 * position in the log. The rows of the snapshot plus the log after that offset must
 * therefore hold every change: a change may arrive twice, never not at all.
 *
 * The mock provider below lets a transaction reach the shape log while the subset query
 * is running and answers with the rows from before it, which is what Postgres does for a
 * commit after the query took its snapshot.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  SHAPE_HANDLE_HEADER,
} from "../src/http/headers.ts";
import { startServer } from "../src/http/server.ts";
import { SubsetAnswerOffsets } from "../src/http/subset-answer-offsets.ts";
import { compareOffsets } from "../src/offset.ts";
import { parsePgSnapshot } from "../src/pg/xid.ts";
import {
  isChangeMessage,
  type CommittedTransaction,
  type RelationInfo,
  type RowData,
  type ShapeLogMessage,
} from "../src/types.ts";

const rel: RelationInfo = {
  oid: 15901,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "tenant", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "n", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

type Row = Record<string, unknown>;

function update(xid: number, lsn: bigint, oldRow: RowData, newRow: RowData): CommittedTransaction {
  return {
    xid,
    lsn,
    commitTimestampUs: lsn,
    changes: [
      {
        kind: "update",
        relation: rel,
        oldRow,
        keyRow: null,
        newRow,
        unchangedToastColumns: new Set<string>(),
      },
    ],
  };
}

/**
 * A server over a table whose rows the test controls. `duringSubsetQuery` runs while a
 * subset query is in progress, after Postgres would have taken its snapshot: the rows the
 * query returns are those from before it ran.
 */
async function setup(listenHttp = false) {
  const table = new Map<string, RowData>();
  for (let i = 1; i <= 6; i++) {
    table.set(String(i), { id: String(i), tenant: String(i <= 3 ? 1 : 2), n: "0" });
  }
  let duringSubsetQuery: (() => Promise<void>) | null = null;
  const server = await startServer({
    listenHttp,
    port: 0,
    hostname: "127.0.0.1",
    snapshotProvider: {
      async queryTableSnapshot() {
        return {
          relation: rel,
          lsn: 100n,
          pgSnapshot: parsePgSnapshot("100:100:"),
          rows: [...table.values()].map((r) => ({ ...r })),
        };
      },
      async querySubsetSnapshot(_def, subset) {
        const tenant = /tenant = (\d+)/.exec(subset.where ?? "")?.[1];
        const rows = [...table.values()]
          .filter((r) => tenant === undefined || r.tenant === tenant)
          .map((r) => ({ ...r }));
        const hook = duringSubsetQuery;
        duringSubsetQuery = null;
        if (hook) await hook();
        return { relation: rel, lsn: 100n, pgSnapshot: parsePgSnapshot("100:100:"), rows };
      },
    },
  });
  let nextXid = 200;
  let nextLsn = 1000n;
  /** Commits an update: in the table and through the shape log, as replication would. */
  const commit = async (id: string, n: string) => {
    const row = table.get(id)!;
    const oldRow = { ...row };
    row.n = n;
    await server.shapeManager.applyTransaction(update(nextXid++, nextLsn, oldRow, { ...row }));
    nextLsn += 10n;
  };
  const get = (path: string) => server.handler(new Request(`http://localhost:3000${path}`));
  return {
    server,
    get,
    commit,
    setDuringSubsetQuery(fn: () => Promise<void>) {
      duringSubsetQuery = fn;
    },
  };
}

type Client = { rows: Map<string, Row>; offset: string; handle: string };

async function subset(
  env: Awaited<ReturnType<typeof setup>>,
  client: Client,
  where: string
): Promise<void> {
  const qs = new URLSearchParams({ table: "items", log: "changes_only", offset: client.offset, subset__where: where });
  if (client.handle) qs.set("handle", client.handle);
  const res = await env.get(`/v1/shape?${qs.toString()}`);
  assert.equal(res.status, 200, await res.clone().text());
  const body = (await res.json()) as { data: Array<{ key: string; value: Row }> };
  for (const m of body.data) client.rows.set(m.key, { ...m.value });
  // What @electric-sql/client does after every snapshot answer.
  client.offset = res.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
  client.handle = res.headers.get(SHAPE_HANDLE_HEADER)!;
}

async function follow(env: Awaited<ReturnType<typeof setup>>, client: Client): Promise<void> {
  for (let i = 0; i < 50; i++) {
    const qs = new URLSearchParams({ table: "items", log: "changes_only", offset: client.offset, handle: client.handle });
    const res = await env.get(`/v1/shape?${qs.toString()}`);
    assert.equal(res.status, 200);
    for (const m of ((await res.json()) as ShapeLogMessage[]).filter(isChangeMessage)) {
      if (m.headers.operation === "delete") client.rows.delete(m.key);
      else client.rows.set(m.key, { ...(client.rows.get(m.key) ?? {}), ...(m.value as Row) });
    }
    client.offset = res.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
    if (res.headers.has(CHUNK_UP_TO_DATE_HEADER)) return;
  }
  throw new Error("never up to date");
}

const nOf = (client: Client, id: string) => String(client.rows.get(`"public"."items"/"${id}"`)?.n);

describe("subset answers name a position the client can go on from (#159)", () => {
  it("a change that commits while the subset query runs is in the log after the answer's offset (offset=now)", async () => {
    const env = await setup();
    try {
      // The shape exists and has a log position past its first snapshot.
      await env.get("/v1/shape?table=items&offset=-1");
      await env.commit("1", "1");

      const client: Client = { rows: new Map(), offset: "now", handle: "" };
      env.setDuringSubsetQuery(() => env.commit("2", "42"));
      await subset(env, client, "tenant = 1");
      assert.equal(nOf(client, "2"), "0", "the snapshot is from before the commit");

      await follow(env, client);
      assert.equal(nOf(client, "2"), "42", "the commit during the query reaches the client through the log");
    } finally {
      await env.server.stop();
    }
  });

  it("a subset request with the client's own offset does not move it past changes to its other rows", async () => {
    const env = await setup();
    try {
      await env.get("/v1/shape?table=items&offset=-1");
      await env.commit("1", "1");

      const client: Client = { rows: new Map(), offset: "now", handle: "" };
      await subset(env, client, "tenant = 1");
      const position = client.offset;

      // A row of the first subset changes; the client has not read the log since.
      await env.commit("2", "7");
      // It loads another subset with the position it holds.
      await subset(env, client, "tenant = 2");
      assert.equal(client.offset, position, "the answer keeps the client's own position");

      await follow(env, client);
      assert.equal(nOf(client, "2"), "7", "the change between the client's position and the tip is not skipped");
      assert.equal(client.rows.size, 6);
    } finally {
      await env.server.stop();
    }
  });

  it("the same, with a change to the requested rows during the query: rows end where the table is", async () => {
    const env = await setup();
    try {
      await env.get("/v1/shape?table=items&offset=-1");
      const client: Client = { rows: new Map(), offset: "now", handle: "" };
      await subset(env, client, "tenant = 1");

      await env.commit("4", "5"); // before the query: in the snapshot and again in the log
      await env.commit("1", "8"); // a row the client holds
      env.setDuringSubsetQuery(async () => {
        await env.commit("5", "9");
        await env.commit("2", "3");
      });
      await subset(env, client, "tenant = 2");
      await env.commit("4", "6");

      await follow(env, client);
      assert.deepEqual(
        [1, 2, 3, 4, 5, 6].map((id) => nOf(client, String(id))),
        ["8", "3", "0", "6", "9", "0"]
      );
    } finally {
      await env.server.stop();
    }
  });
});

describe("first subset requests sent together (offset=now)", () => {
  // A new client sends several subset requests at once, all with offset=now, and takes
  // the offset of each answer as its position in the order the answers arrive. An answer
  // that arrives last may have been computed after another one's snapshot; its offset
  // must still not be past changes to that snapshot's rows.
  it("keeps the earlier offset across Web and native requests to one server", async () => {
    const env = await setup(true);
    try {
      const first: Client = { rows: new Map(), offset: "now", handle: "" };
      const second: Client = { rows: new Map(), offset: "now", handle: "" };
      await subset(env, first, "tenant = 1");
      await env.commit("2", "77");
      const native = { ...env, get: (path: string) => fetch(env.server.url + path) };
      await subset(native, second, "tenant = 2");
      assert.equal(second.handle, first.handle);
      assert.equal(second.offset, first.offset);
    } finally {
      await env.server.stop();
    }
  });

  for (const overlap of [true, false]) {
    it(`the answer applied last does not move the client past changes to rows of an earlier answer (${overlap ? "queries overlap" : "one after the other"})`, async () => {
      const env = await setup();
      try {
        await env.get("/v1/shape?table=items&offset=-1");
        await env.commit("1", "1");
        const first: Client = { rows: new Map(), offset: "now", handle: "" };
        const second: Client = { rows: new Map(), offset: "now", handle: "" };

        let release!: () => void;
        const released = new Promise<void>((r) => (release = r));
        let changed!: () => void;
        const hasChanged = new Promise<void>((r) => (changed = r));
        // The first query's snapshot is taken; then a row of it changes.
        env.setDuringSubsetQuery(async () => {
          await env.commit("2", "77");
          changed();
          if (overlap) await released;
        });
        const firstDone = subset(env, first, "tenant = 1");
        await hasChanged;
        if (!overlap) await firstDone;
        // The second request reaches the server after the change.
        const secondDone = subset(env, second, "tenant = 2");
        if (overlap) {
          await new Promise((r) => setTimeout(r, 20));
          release();
        }
        await firstDone;
        await secondDone;

        // The first answer arrives first, the second last.
        const client: Client = { rows: new Map(), offset: "now", handle: "" };
        for (const part of [first, second]) {
          for (const [k, v] of part.rows) client.rows.set(k, v);
          client.offset = part.offset;
          client.handle = part.handle;
        }
        assert.equal(nOf(client, "2"), "0", "the first snapshot is from before the change");
        await follow(env, client);
        assert.equal(nOf(client, "2"), "77");
      } finally {
        await env.server.stop();
      }
    });
  }
});

describe("SubsetAnswerOffsets", () => {
  it("answers a request with a position of its own with that position, or the tip when it is past the tip", () => {
    const offsets = new SubsetAnswerOffsets();
    const at = (req: string, tip: string) => offsets.begin("h", req, tip as "1_0").offset;
    assert.equal(at("900_0", "1000_2"), "900_0");
    assert.equal(at("0_inf", "1000_2"), "0_inf");
    assert.equal(at("1000_2", "1000_2"), "1000_2");
    assert.equal(at("1000_3", "1000_2"), "1000_2");
    assert.equal(at("2000_0", "1000_2"), "1000_2");
    assert.equal(offsets.trackedShapes, 0, "requests with a position are not tracked");
  });

  it("answers a request with no position with the lowest tip of position-less queries running or ended within the window", () => {
    let now = 0;
    const offsets = new SubsetAnswerOffsets({ windowMs: 1000, now: () => now });
    const a = offsets.begin("h", "now", "100_0");
    assert.equal(a.offset, "100_0");
    const b = offsets.begin("h", "-1", "200_0");
    assert.equal(b.offset, "100_0", "a is running");
    b.end();
    a.end();
    now = 500;
    assert.equal(offsets.begin("h", "now", "300_0").offset, "100_0", "a ended within the window");
    assert.equal(offsets.begin("other", "now", "300_0").offset, "300_0", "per shape");
    now = 1200;
    const c = offsets.begin("h", "now", "400_0");
    // the third query (tip 300) is still running: it was never ended
    assert.equal(c.offset, "300_0");
    c.end();
    c.end();
  });

  it("keeps only the entries that can still be the lowest", () => {
    let now = 0;
    const offsets = new SubsetAnswerOffsets({ windowMs: 1000, now: () => now });
    for (let i = 0; i < 10_000; i++) {
      now = i / 100;
      offsets.begin("h", "now", `${1000 + i}_0`).end();
    }
    now = 200;
    assert.equal(offsets.begin("h", "now", "99999_0").offset, "1000_0");
    now = 1101;
    assert.equal(offsets.begin("h", "now", "99999_0").offset, "99999_0", "older entries expired");
  });

  it("sweeps expired shapes at most once a second, not on every request", () => {
    let now = 0;
    const offsets = new SubsetAnswerOffsets({ windowMs: 1000, now: () => now });
    const internals = offsets as unknown as { sweep(now: number): void };
    const sweep = internals.sweep.bind(offsets);
    let sweeps = 0;
    internals.sweep = (at) => {
      sweeps++;
      sweep(at);
    };
    for (let i = 0; i < 2000; i++) offsets.begin(`h${i}`, "now", "1_0").end();
    assert.equal(sweeps, 1);
    assert.equal(offsets.trackedShapes, 2000);

    now = 5000;
    offsets.begin("later", "now", "1_0").end();
    assert.equal(sweeps, 2);
    assert.equal(offsets.trackedShapes, 1, "expired shapes are gone");
  });
});
