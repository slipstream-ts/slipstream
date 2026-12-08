/**
 * Startup must not serve persisted shapes that were never re-registered with the
 * PublicationManager: the next publication update would drop their tables. A
 * transient failure while restoring is retried, and a persistent one fails startup.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { startElectricServer } from "../src/http/server.ts";
import type { PublicationManager } from "../src/pg/publication-manager.ts";
import type { RelationInfo, SnapshotProvider } from "../src/types.ts";

const rel: RelationInfo = {
  oid: 5001,
  schema: "public",
  table: "todos",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0 },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const provider: SnapshotProvider = {
  async queryTableSnapshot() {
    return { relation: rel, lsn: 10n, rows: [{ id: "1", title: "a" }] };
  },
};

function fakePublicationManager(failures: number) {
  const calls = { getTables: 0, restored: [] as string[] };
  const pm = {
    publicationName: "fake",
    async ensurePublicationExists() {
      return { created: false, canAlter: true };
    },
    async getPublicationTables() {
      calls.getTables++;
      if (calls.getTables <= failures) throw new Error("connection refused");
      return [{ oid: rel.oid, schema: rel.schema, table: rel.table, replicaIdentity: "f" }];
    },
    async restoreShapes(entries: Array<{ handle: string }>) {
      calls.restored.push(...entries.map((e) => e.handle));
    },
    async addShape() {},
    async removeShape() {},
    async close() {},
  } as unknown as PublicationManager;
  return { pm, calls };
}

describe("publication restore at startup", () => {
  let dir: string;
  let sqlitePath: string;
  let handle: string;

  before(async () => {
    dir = mkdtempSync(path.join(tmpdir(), "electric-ts-pubretry-"));
    sqlitePath = path.join(dir, "shapes.sqlite");
    const server = await startElectricServer({
      listenHttp: false,
      sqlitePath,
      snapshotProvider: provider,
    });
    const res = await server.handler(
      new Request("http://localhost/v1/shape?table=todos&offset=-1")
    );
    await res.arrayBuffer();
    handle = res.headers.get("electric-handle")!;
    await server.stop();
  });

  after(() => rmSync(dir, { recursive: true, force: true }));

  it("retries a transient failure and registers the persisted shape", async () => {
    const { pm, calls } = fakePublicationManager(2);
    const server = await startElectricServer({
      listenHttp: false,
      sqlitePath,
      snapshotProvider: provider,
      publicationManager: pm,
    });
    try {
      assert.equal(calls.getTables, 3);
      assert.deepEqual(calls.restored, [handle]);
    } finally {
      await server.stop();
    }
  });

  it("fails startup when restoring keeps failing, and releases the SQLite file", async () => {
    const { pm } = fakePublicationManager(Number.POSITIVE_INFINITY);
    await assert.rejects(
      () =>
        startElectricServer({
          listenHttp: false,
          sqlitePath,
          snapshotProvider: provider,
          publicationManager: pm,
        }),
      /Could not restore publication tables/
    );
    // The file lock was released, so the next start works at once.
    const server = await startElectricServer({
      listenHttp: false,
      sqlitePath,
      snapshotProvider: provider,
      sqliteLockTimeoutMs: 500,
    });
    await server.stop();
  });

  it("invalidates a persisted shape when its published table was recreated under a new OID while offline", async () => {
    const subDir = mkdtempSync(path.join(tmpdir(), "electric-ts-puboid-"));
    const subSqlite = path.join(subDir, "shapes.sqlite");
    try {
      const s1 = await startElectricServer({
        listenHttp: false,
        sqlitePath: subSqlite,
        snapshotProvider: provider,
      });
      const r1 = await s1.handler(
        new Request("http://localhost/v1/shape?table=todos&offset=-1")
      );
      await r1.arrayBuffer();
      const oldHandle = r1.headers.get("electric-handle")!;
      await s1.stop();

      const restored: string[] = [];
      const pmNewOid = {
        publicationName: "fake",
        async ensurePublicationExists() {
          return { created: false, canAlter: true };
        },
        async getPublicationTables() {
          return [
            {
              oid: 99999,
              schema: rel.schema,
              table: rel.table,
              replicaIdentity: "f",
            },
          ];
        },
        async restoreShapes(entries: Array<{ handle: string }>) {
          restored.push(...entries.map((e) => e.handle));
        },
        async addShape() {},
        async removeShape() {},
        async close() {},
      } as unknown as PublicationManager;

      const s2 = await startElectricServer({
        listenHttp: false,
        sqlitePath: subSqlite,
        snapshotProvider: provider,
        publicationManager: pmNewOid,
      });
      try {
        assert.deepEqual(restored, []);
        const r2 = await s2.handler(
          new Request(
            `http://localhost/v1/shape?table=todos&offset=0_0&handle=${oldHandle}`
          )
        );
        assert.equal(r2.status, 409);
      } finally {
        await s2.stop();
      }
    } finally {
      rmSync(subDir, { recursive: true, force: true });
    }
  });
});
