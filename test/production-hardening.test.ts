/**
 * Production Hardening Verification Suite:
 * 1. PostgreSQL `SSLRequest` + `node:tls` socket upgrade (`sslmode=require|prefer|verify-ca`)
 * 2. Bounded Portal Batch Streaming (`queryPortalBatches` / `PortalSuspended` `'s'`)
 * 3. Multi-threaded `WorkerSnapshotProvider` (`node:worker_threads`) streaming snapshots off-thread
 * 4. Zero-copy pre-serialized JSON chunk streaming (`readChunkRaw` + large chunk streaming)
 * 5. Per-shape fault isolation in `ShapeManager` (isolated `409 must-refetch` without breaking sibling shapes)
 */

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { duplexPair } from "node:stream";
import { describe, it } from "node:test";
import tls from "node:tls";
import { ShapeInstance } from "../src/engine/shape-instance.ts";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { createElectricHttpHandler } from "../src/http/handler.ts";
import { WorkerSnapshotProvider } from "../src/pg/snapshot-worker.ts";
import {
  parsePostgresUrl,
  PostgresSnapshotProvider,
  PostgresWireClient,
} from "../src/pg/wire.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type {
  CommittedTransaction,
  RelationInfo,
  ShapeDefinition,
  SnapshotProvider,
} from "../src/types.ts";

const PG_SUPER_URL =
  process.env.DATABASE_URL ??
  "postgresql://postgres:password@127.0.0.1:5432/electric";

async function checkPostgresReachable(): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    const sock = net.createConnection({ host: "127.0.0.1", port: 5432 });
    const done = (ok: boolean) => {
      sock.destroy();
      resolve(ok);
    };
    sock.setTimeout(600, () => done(false));
    sock.once("connect", () => done(true));
    sock.once("error", () => done(false));
  });
}

function generateSelfSignedCert(): { key: string; cert: string } {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-tls-test-"));
  const keyPath = path.join(tmpDir, "server.key");
  const certPath = path.join(tmpDir, "server.crt");
  try {
    execFileSync(
      "openssl",
      [
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        keyPath,
        "-out",
        certPath,
        "-days",
        "1",
        "-subj",
        "/CN=localhost",
      ],
      { stdio: "ignore" }
    );
    return {
      key: fs.readFileSync(keyPath, "utf8"),
      cert: fs.readFileSync(certPath, "utf8"),
    };
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

function buildBackendFrame(typeChar: string, body: Uint8Array): Buffer {
  const out = Buffer.alloc(1 + 4 + body.byteLength);
  out[0] = typeChar.charCodeAt(0);
  out.writeInt32BE(4 + body.byteLength, 1);
  out.set(body, 5);
  return out;
}

const ITEMS_REL: RelationInfo = {
  oid: 50001,
  schema: "public",
  table: "hardening_items",
  replicaIdentity: "d",
  columns: [
    {
      name: "id",
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: true,
      pkIndex: 0,
    },
    {
      name: "title",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
  ],
};

describe("1. Cloud Postgres TLS Negotiation (SSLRequest + node:tls)", () => {
  it("parses sslmode and ssl query parameters from Postgres URLs", () => {
    assert.equal(
      parsePostgresUrl("postgres://u:p@db.neon.tech:5432/app?sslmode=require")
        .sslMode,
      "require"
    );
    assert.equal(
      parsePostgresUrl("postgres://u:p@db.neon.tech:5432/app?sslmode=verify-full")
        .sslMode,
      "verify-full"
    );
    assert.equal(
      parsePostgresUrl("postgres://u:p@db.neon.tech:5432/app?ssl=true").sslMode,
      "require"
    );
    assert.equal(
      parsePostgresUrl("postgres://u:p@localhost:5432/app").sslMode,
      "disable"
    );
  });

  it("upgrades socket to TLS when server replies 'S' to 8-byte SSLRequest", async () => {
    const { key, cert } = generateSelfSignedCert();
    let sawSslRequest = false;

    const tlsBackend = tls.createServer({ key, cert }, (tlsServer) => {
      tlsServer.once("data", () => {
        // StartupMessage received inside encrypted TLS tunnel!
        const authOk = buildBackendFrame("R", Buffer.from([0, 0, 0, 0]));
        const ready = buildBackendFrame("Z", Buffer.from("I", "ascii"));
        tlsServer.write(Buffer.concat([authOk, ready]));

        tlsServer.once("data", (qBuf: Buffer) => {
          if (qBuf[0] === 0x51 /* 'Q' */) {
            const emptyRes = buildBackendFrame("I", new Uint8Array(0));
            const rdy = buildBackendFrame("Z", Buffer.from("I", "ascii"));
            tlsServer.write(Buffer.concat([emptyRes, rdy]));
          }
        });
        tlsServer.resume();
      });
      tlsServer.resume();
    });
    await new Promise<void>((resolve) =>
      tlsBackend.listen(0, "127.0.0.1", () => resolve())
    );
    const tlsPort = (tlsBackend.address() as net.AddressInfo).port;

    const tcpServer = net.createServer((tcpSock) => {
      tcpSock.once("data", (chunk: Buffer) => {
        assert.equal(chunk.length, 8);
        assert.equal(chunk.readInt32BE(0), 8);
        assert.equal(chunk.readInt32BE(4), 80877103); // 0x04d2162f
        sawSslRequest = true;

        const upstream = net.createConnection(
          { host: "127.0.0.1", port: tlsPort },
          () => {
            tcpSock.write(Buffer.from("S", "ascii"), () => {
              tcpSock.pipe(upstream);
              upstream.pipe(tcpSock);
            });
          }
        );
        tcpSock.on("error", () => upstream.destroy());
        upstream.on("error", () => tcpSock.destroy());
      });
    });

    await new Promise<void>((resolve) =>
      tcpServer.listen(0, "127.0.0.1", () => resolve())
    );
    const port = (tcpServer.address() as net.AddressInfo).port;

    try {
      const client = PostgresWireClient.fromUrl(
        `postgresql://postgres:secret@127.0.0.1:${port}/electric?sslmode=require`,
        false
      );

      await client.connect();
      assert.equal(sawSslRequest, true);
      assert.equal(client.isTls, true);

      const qRes = await client.query("");
      assert.equal(qRes.length, 1);
      await client.close();
    } finally {
      await new Promise<void>((resolve) => tcpServer.close(() => resolve()));
      await new Promise<void>((resolve) => tlsBackend.close(() => resolve()));
    }
  });

  it("falls back to plaintext on 'N' for sslmode=prefer and rejects on 'N' for sslmode=require", async () => {
    // 1. sslmode=prefer -> falls back cleanly when server responds 'N'
    {
      const [clientSide, serverSide] = duplexPair();
      serverSide.once("data", (chunk: Buffer) => {
        assert.equal(chunk.readInt32BE(4), 80877103);
        serverSide.once("data", () => {
          const authOk = buildBackendFrame("R", Buffer.from([0, 0, 0, 0]));
          const ready = buildBackendFrame("Z", Buffer.from("I", "ascii"));
          serverSide.write(Buffer.concat([authOk, ready]));
        });
        serverSide.resume();
        serverSide.write(Buffer.from("N", "ascii"));
      });

      const preferClient = PostgresWireClient.fromUrl(
        "postgresql://postgres@localhost:5432/electric?sslmode=prefer",
        false,
        () => clientSide
      );
      await preferClient.connect();
      assert.equal(preferClient.isTls, false);
      await preferClient.close();
      serverSide.destroy();
    }

    // 2. sslmode=require -> throws hard error when server responds 'N'
    {
      const [clientSide, serverSide] = duplexPair();
      serverSide.once("data", () => {
        serverSide.write(Buffer.from("N", "ascii"));
      });

      const requireClient = PostgresWireClient.fromUrl(
        "postgresql://postgres@localhost:5432/electric?sslmode=require",
        false,
        () => clientSide
      );
      await assert.rejects(
        () => requireClient.connect(),
        /refused SSL connection/i
      );
      serverSide.destroy();
    }
  });
});

describe("2. Zero-Copy Pre-Serialized JSON Chunk Streaming (readChunkRaw)", () => {
  it("returns byte-for-byte identical JSON across MemoryShapeLogStore and SqliteShapeLogStore including post-compaction", async () => {
    const memStore = new MemoryShapeLogStore();
    const sqlStore = new SqliteShapeLogStore(":memory:");

    const def: ShapeDefinition = {
      schema: "public",
      table: "hardening_items",
      replica: "default",
    };

    const rows = Array.from({ length: 650 }, (_, i) => ({
      id: i + 1,
      title: `Item #${i + 1} "quoted" & UTF-8 🚀`,
    }));

    const memShape = new ShapeInstance({
      handle: "h-mem",
      shapeKey: "k-1",
      definition: def,
      store: memStore,
    });
    const sqlShape = new ShapeInstance({
      handle: "h-sql",
      shapeKey: "k-1",
      definition: def,
      store: sqlStore,
    });

    const pgSnapshot = { xmin: 100n, xmax: 105n, xipList: [102n] };
    memShape.seedFromSnapshot({
      relation: ITEMS_REL,
      lsn: 500n,
      pgSnapshot,
      rows,
    });
    sqlShape.seedFromSnapshot({
      relation: ITEMS_REL,
      lsn: 500n,
      pgSnapshot,
      rows,
    });

    const memParsed = memShape.readChunk("-1", 10_000)!;
    const memRaw = memShape.readChunkRaw("-1", 10_000)!;
    const sqlRaw = sqlShape.readChunkRaw("-1", 10_000)!;

    assert.equal(memRaw.rawJsonItems.length, 651); // 650 inserts + 1 snapshot-end
    assert.equal(sqlRaw.rawJsonItems.length, 651);
    assert.equal(memRaw.nextOffset, memParsed.nextOffset);
    assert.equal(sqlRaw.nextOffset, memParsed.nextOffset);

    assert.deepEqual(
      JSON.parse(`[${memRaw.rawJsonItems.join(",")}]`),
      memParsed.entries
    );
    assert.deepEqual(
      JSON.parse(`[${sqlRaw.rawJsonItems.join(",")}]`),
      memParsed.entries
    );

    // Apply an UPDATE + compact, ensuring cached rawJson invalidates & re-serializes merged state cleanly
    const tx: CommittedTransaction = {
      xid: 200,
      lsn: 900n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "update",
          relation: ITEMS_REL,
          oldRow: { id: 1, title: rows[0]!.title },
          keyRow: { id: 1 },
          newRow: { id: 1, title: "Updated Title After WAL" },
          unchangedToastColumns: new Set(),
        },
      ],
    };
    memShape.applyChanges(tx, tx.changes);
    sqlShape.applyChanges(tx, tx.changes);

    memShape.compact({ keepTailCount: 0 });
    sqlShape.compact({ keepTailCount: 0 });

    const readAllRaw = (inst: ShapeInstance) => {
      const items: unknown[] = [];
      let cursor = "-1";
      while (true) {
        const chunk = inst.readChunkRaw(cursor, 10_000)!;
        items.push(...JSON.parse(`[${chunk.rawJsonItems.join(",")}]`));
        if (!chunk.hasMore) break;
        cursor = chunk.nextOffset;
      }
      return items as Array<{ key?: string; value?: Record<string, unknown> }>;
    };

    const memAfterCompact = readAllRaw(memShape);
    const sqlAfterCompact = readAllRaw(sqlShape);
    assert.deepEqual(sqlAfterCompact, memAfterCompact);
    const updatedItem1 = memAfterCompact.find(
      (m) => m.key === `"public"."hardening_items"/"1"`
    );
    assert.equal(updatedItem1?.value?.title, "Updated Title After WAL");

    // Verify large chunk (>512 items) HTTP ReadableStream assembly in handler.ts
    const manager = new ShapeManager({
      store: sqlStore,
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: ITEMS_REL, lsn: 500n, pgSnapshot, rows };
        },
      },
    });
    const handler = createElectricHttpHandler({ shapeManager: manager });
    const resp = await handler(
      new Request("http://localhost:3000/v1/shape?table=hardening_items&offset=-1")
    );
    assert.equal(resp.status, 200);
    const bodyArr = (await resp.json()) as unknown[];
    assert.equal(bodyArr.length, 651);

    sqlStore.close();
  });
});

describe("3. Per-Shape Fault Isolation in ShapeManager", () => {
  it("isolates a throwing shape to 409 must-refetch while sibling shapes keep replicating cleanly", async () => {
    const store = new MemoryShapeLogStore();
    const isolatedErrors: Array<{ handle: string; message: string }> = [];

    const snapshotProvider: SnapshotProvider = {
      async queryTableSnapshot() {
        return {
          relation: ITEMS_REL,
          lsn: 10n,
          pgSnapshot: { xmin: 10n, xmax: 10n, xipList: [] },
          rows: [{ id: 1, title: "seed" }],
        };
      },
    };

    const manager = new ShapeManager({
      store,
      snapshotProvider,
      onShapeError: (handle, error) => {
        isolatedErrors.push({ handle, message: error.message });
      },
    });

    const brokenShape = await manager.getOrCreateShape({
      schema: "public",
      table: "hardening_items",
      where: "id = 1",
      replica: "default",
    });
    const healthySibling = await manager.getOrCreateShape({
      schema: "public",
      table: "hardening_items",
      replica: "default",
    });

    // Inject an unexpected runtime fault into `brokenShape.applyChanges`
    brokenShape.applyChanges = () => {
      throw new Error("Simulated corrupt shape state");
    };

    const tx: CommittedTransaction = {
      xid: 55,
      lsn: 25n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "insert",
          relation: ITEMS_REL,
          newRow: { id: 1, title: "new-row" },
        },
      ],
    };

    // Replication loop applyTransaction MUST NOT throw!
    await manager.applyTransaction(tx);

    assert.equal(isolatedErrors.length, 1);
    assert.equal(isolatedErrors[0]!.handle, brokenShape.handle);
    assert.match(isolatedErrors[0]!.message, /Simulated corrupt shape state/);

    // Broken shape is invalidated -> HTTP handler returns 409 must-refetch with fresh handle
    assert.equal(brokenShape.isInvalidated, true);
    assert.equal(healthySibling.isInvalidated, false);

    // Healthy sibling shape received the WAL insert cleanly!
    const siblingDelta = healthySibling.readAfter("0_0", 100)!;
    assert.equal(siblingDelta.entries.length, 1);
    assert.equal(siblingDelta.entries[0]!.value.title, "new-row");

    const handler = createElectricHttpHandler({ shapeManager: manager });
    const res409 = await handler(
      new Request(
        `http://localhost:3000/v1/shape?table=hardening_items&where=${encodeURIComponent("id = 1")}&offset=0_0&handle=${brokenShape.handle}`
      )
    );
    assert.equal(res409.status, 409);
    const body409 = (await res409.json()) as Array<{
      headers: { control: string };
    }>;
    assert.equal(body409[0]!.headers.control, "must-refetch");
  });
});

const pgAvailable = await checkPostgresReachable();

const describeLivePg = pgAvailable ? describe : describe.skip;

describeLivePg(
  "4. Live PostgreSQL Portal Batch Streaming & WorkerSnapshotProvider",
  () => {
    it("streams multi-batch portal snapshots (PortalSuspended 's') and executes snapshots off-thread via WorkerSnapshotProvider", async () => {
      const tableName = `hardening_portal_${Date.now().toString(36)}`;
      const admin = PostgresWireClient.fromUrl(PG_SUPER_URL, false);
      await admin.connect();

      try {
        await admin.query(`
          CREATE TABLE public.${tableName} (
            id INT PRIMARY KEY,
            label TEXT NOT NULL
          );
          INSERT INTO public.${tableName} (id, label)
          SELECT g, 'row-' || g FROM generate_series(1, 23) AS g;
        `);

        // 1. Direct Portal Batching (`batchSize = 5` over 23 rows -> 5 batches: 5, 5, 5, 5, 3)
        const directProvider = new PostgresSnapshotProvider(PG_SUPER_URL);
        const batchLengths: number[] = [];
        const meta = await directProvider.queryTableSnapshotStream(
          { schema: "public", table: tableName, replica: "default" },
          (rows, snapMeta) => {
            assert.equal(snapMeta.relation.table, tableName);
            batchLengths.push(rows.length);
          },
          5
        );
        assert.equal(meta.relation.table, tableName);
        assert.deepEqual(batchLengths, [5, 5, 5, 5, 3]);

        // 2. Multi-threaded `WorkerSnapshotProvider` (`node:worker_threads`)
        const workerProvider = new WorkerSnapshotProvider({
          databaseUrl: PG_SUPER_URL,
          poolSize: 2,
        });
        try {
          const workerBatches: number[] = [];
          const collectedIds: number[] = [];
          await workerProvider.queryTableSnapshotStream(
            { schema: "public", table: tableName, replica: "default" },
            (rows) => {
              workerBatches.push(rows.length);
              for (const r of rows) collectedIds.push(Number(r.id));
            },
            7
          );
          assert.deepEqual(workerBatches, [7, 7, 7, 2]);
          assert.equal(collectedIds.length, 23);
          assert.equal(collectedIds[0], 1);
          assert.equal(collectedIds[22], 23);

          // Concurrent subset snapshot + catalog inspection across worker pool
          const [subsetRes, relInfo] = await Promise.all([
            workerProvider.querySubsetSnapshot(
              { schema: "public", table: tableName, replica: "default" },
              { where: "id > $1", params: { "1": "18" }, orderBy: "id ASC" }
            ),
            workerProvider.getRelationInfo("public", tableName),
          ]);
          assert.equal(subsetRes.rows.length, 5);
          assert.equal(relInfo?.table, tableName);
        } finally {
          await workerProvider.close();
        }
      } finally {
        await admin
          .query(`DROP TABLE IF EXISTS public.${tableName}`)
          .catch(() => {});
        await admin.close();
      }
    });
  }
);
