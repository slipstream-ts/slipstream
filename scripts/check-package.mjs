// Run against a built package via self-reference, or copy to a clean npm install.
import assert from "node:assert/strict";
import { Shape, ShapeStream } from "slipstream-ts";
import { useShape } from "slipstream-ts/react";
import { startServer } from "slipstream-ts/server";

assert.equal(typeof useShape, "function");
const server = await startServer({
  hostname: "127.0.0.1",
  port: 0,
  sqlitePath: ":memory:",
  snapshotProvider: {
    async queryTableSnapshot() {
      return {
        relation: {
          oid: 1, schema: "public", table: "items", replicaIdentity: "d",
          columns: [{ name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true }],
        },
        lsn: 1n,
        rows: [{ id: "1" }],
      };
    },
  },
});
const stream = new ShapeStream({
  url: server.url + "/v1/shape",
  params: { table: "items" },
  signal: AbortSignal.timeout(10000),
});
const shape = new Shape(stream);
try {
  const rows = await shape.rows;
  assert.equal(rows.length, 1);
  assert.equal(String(rows[0].id), "1");
} finally {
  shape.unsubscribe();
  stream.stop();
  await server.stop();
}
