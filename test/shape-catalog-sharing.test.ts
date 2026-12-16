import assert from "node:assert/strict";
import { it } from "node:test";
import { setImmediate as turn } from "node:timers/promises";
import { startElectricServer, type RelationInfo } from "../src/index.ts";

const relation: RelationInfo = {
  schema: "public", table: "items", oid: 101, replicaIdentity: "f",
  columns: [{ name: "id", typeName: "text", typeOid: 25, typeMod: -1, isKey: true }],
};
const shape = (id: string) => ({
  schema: "public", table: "items", replica: "default" as const, where: `id = '${id}'`,
});

it("shares cold catalog reads without sharing distinct filters or retaining results", async () => {
  let reads = 0;
  const server = await startElectricServer({
    listenHttp: false,
    snapshotProvider: {
      async getRelationInfo() { reads++; await turn(); return relation; },
      async queryTableSnapshot() {
        return { relation, lsn: 10n, rows: [{ id: "a" }, { id: "b" }] };
      },
    },
  });
  try {
    const open = (id: string) => server.shapeManager.getOrCreateShape(shape(id));
    const [a, b, again] = await Promise.all([open("a"), open("b"), open("a")]);
    assert.equal(reads, 1);
    assert.equal(a.handle, again.handle);
    assert.notEqual(a.handle, b.handle);
    for (const [handle, id] of [[a.handle, "a"], [b.handle, "b"]] as const) {
      assert.deepEqual([...server.store.getAllRowStates(handle).values()], [{ id }]);
    }
    await open("c");
    assert.equal(reads, 2);
  } finally {
    await server.stop();
  }
});

it("forgets failed reads and separates work across schema changes", async () => {
  let reads = 0;
  let fail!: (err: Error) => void;
  let finish!: (rel: RelationInfo) => void;
  let started!: () => void;
  const first = new Promise<RelationInfo>((_, reject) => { fail = reject; });
  const second = new Promise<RelationInfo>((resolve) => { finish = resolve; });
  const providerStarted = new Promise<void>((resolve) => { started = resolve; });
  const server = await startElectricServer({
    listenHttp: false,
    snapshotProvider: {
      async getRelationInfo() {
        reads++;
        started();
        return reads === 1 ? first : second;
      },
      async queryTableSnapshot() { return { relation, lsn: 10n, rows: [] }; },
    },
  });
  try {
    const open = (id: string) => server.shapeManager.getOrCreateShape(shape(id));
    const before = assert.rejects(open("a"), /stale read/);
    await providerStarted;
    server.liveQueryManager.handleSchemaChange({ previous: relation, current: relation });
    const after = open("b");
    await turn();
    fail(new Error("stale read"));
    await before;
    const retry = open("a");
    await turn();
    finish(relation);
    await Promise.all([after, retry]);
    assert.equal(reads, 2);
  } finally {
    await server.stop();
  }
});

it("rechecks publication metadata after a queued shape gets its slot", async () => {
  let reads = 0;
  const server = await startElectricServer({
    listenHttp: false, maxConcurrentSnapshots: 1, maxQueuedSnapshots: 2,
    snapshotProvider: {
      async getRelationInfo() { reads++; await turn(); return relation; },
      async queryTableSnapshot() { await turn(); return { relation, lsn: 10n, rows: [] }; },
    },
  });
  try {
    await Promise.all(["a", "b"].map(id => server.shapeManager.getOrCreateShape(shape(id))));
    assert.equal(reads, 2);
  } finally {
    await server.stop();
  }
});
