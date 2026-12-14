import assert from "node:assert/strict";
import { it } from "node:test";
import { startElectricServer, type RelationInfo } from "../src/index.ts";

it("passes the configured cursor size to streaming snapshots and rejects invalid sizes", async () => {
  const relation: RelationInfo = {
    schema: "public", table: "items", oid: 9001, replicaIdentity: "f",
    columns: [{ name: "id", typeName: "text", typeOid: 25, typeMod: -1, isKey: true }],
  };
  async function run(snapshotBatchSize?: number) {
    let size: number | undefined;
    const server = await startElectricServer({
      listenHttp: false, snapshotBatchSize,
      snapshotProvider: {
        async getRelationInfo() { return relation; },
        async queryTableSnapshot() { throw new Error("expected streaming snapshot"); },
        async queryTableSnapshotStream(_def, _onBatch, requested) {
          size = requested;
          return { relation, lsn: 10n };
        },
      },
    });
    try {
      await server.shapeManager.getOrCreateShape({ schema: "public", table: "items", replica: "default" });
      return size;
    } finally {
      await server.stop();
    }
  }

  const name = "ELECTRIC_SNAPSHOT_BATCH_SIZE";
  const saved = process.env[name];
  try {
    delete process.env[name];
    assert.equal(await run(), 2000);
    process.env[name] = "250";
    assert.equal(await run(), 250);
    for (const bad of ["0", "-1", "1.5", "2147483648", "oops"]) {
      process.env[name] = bad;
      await assert.rejects(run(), /ELECTRIC_SNAPSHOT_BATCH_SIZE/);
    }
    assert.equal(await run(42), 42);
    await assert.rejects(run(0), /snapshotBatchSize/);
  } finally {
    if (saved === undefined) delete process.env[name];
    else process.env[name] = saved;
  }
});
