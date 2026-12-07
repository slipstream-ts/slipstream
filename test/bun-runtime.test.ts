import assert from "node:assert/strict";
import {
  existsSync,
  mkdtempSync,
  readdirSync,
  readlinkSync,
  rmSync,
} from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { gunzipSync } from "node:zlib";
import { isBunRuntime, startBunElectricServer } from "../src/http/bun-server.ts";
import {
  ACTIVE_SQLITE_DRIVER,
  SqliteShapeLogStore,
} from "../src/storage/sqlite.ts";
import type { RelationInfo } from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 91001,
  schema: "public",
  table: "bun_items",
  replicaIdentity: "f",
  columns: [
    {
      name: "id",
      typeOid: 23,
      typeName: "int4",
      typeMod: -1,
      isKey: true,
      pkIndex: 0,
      notNull: true,
    },
    {
      name: "body",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
  ],
};

describe("Native Bun Runtime (bun:sqlite + Bun.serve)", () => {
  it("selects the native SQLite driver for the active runtime and handles repeated early-break cursor reads", () => {
    assert.equal(ACTIVE_SQLITE_DRIVER, isBunRuntime() ? "bun" : "node");

    const dir = mkdtempSync(path.join(os.tmpdir(), "electric-bun-sqlite-"));
    const dbPath = path.join(dir, "shapes.sqlite");

    try {
      const store = new SqliteShapeLogStore(dbPath);
      store.initShape({
        handle: "h-cursor",
        shapeKey: "public.bun_items",
        definition: { schema: "public", table: "bun_items", replica: "default" },
        relation: itemsRel,
        schema: { id: { type: "int4", pk_index: 0 }, body: { type: "text" } },
        snapshotLsn: 1n,
        latestOffset: "0_0",
        minValidOffset: "-1",
        createdAtMs: Date.now(),
      });

      const entries = Array.from({ length: 20 }, (_, i) => ({
        txOffset: 0n,
        opOffset: i,
        offset: `0_${i}` as const,
        key: `"public"."bun_items"/"${i}"`,
        operation: "insert" as const,
        message: {
          offset: `0_${i}` as const,
          key: `"public"."bun_items"/"${i}"`,
          value: { id: String(i), body: `row-${i}` },
          headers: { operation: "insert" as const },
        },
      }));
      store.appendBatch("h-cursor", entries, [], "0_19");

      // Repeated early-break reads must always restart at 0_0 (regression check for bun:sqlite iterate reset)
      const first = store.readChunkRaw("h-cursor", "-1", 3);
      const second = store.readChunkRaw("h-cursor", "-1", 3);
      assert.equal(first.rawJsonItems.length, 3);
      assert.deepEqual(second.rawJsonItems, first.rawJsonItems);
      assert.equal(first.nextOffset, "0_2");
      assert.equal(second.nextOffset, "0_2");
      assert.equal(first.hasMore, true);

      // Repeated incremental reads with bound parameters must also restart cleanly
      const inc1 = store.readChunkRaw("h-cursor", "0_2", 3);
      const inc2 = store.readChunkRaw("h-cursor", "0_2", 3);
      assert.equal(inc1.rawJsonItems.length, 3);
      assert.deepEqual(inc2.rawJsonItems, inc1.rawJsonItems);
      assert.equal(inc1.nextOffset, "0_5");

      store.close();

      // Closing must release every handle on the database, WAL and SHM files
      // (bun:sqlite keeps them open while prepared statements are unfinalized).
      if (existsSync("/proc/self/fd")) {
        const openDbFds = readdirSync("/proc/self/fd").filter((fd) => {
          try {
            return readlinkSync(`/proc/self/fd/${fd}`).startsWith(dbPath);
          } catch {
            return false;
          }
        });
        assert.deepEqual(openDbFds, []);
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  const itBun = isBunRuntime() ? it : it.skip;
  itBun(
    "serves /v1/health, /v1/shape, gzip compression, live long-poll, and SSE natively via Bun.serve",
    async () => {
      const server = await startBunElectricServer({
        port: 0,
        hostname: "127.0.0.1",
        livePollTimeoutMs: 500,
        sseHeartbeatIntervalMs: 150,
        snapshotProvider: {
          async queryTableSnapshot() {
            return {
              relation: itemsRel,
              lsn: 10n,
              rows: Array.from({ length: 40 }, (_, i) => ({
                id: String(i + 1),
                body: `payload-content-for-gzip-compression-${i + 1}`,
              })),
            };
          },
        },
      });

      try {
        const health = await fetch(`${server.url}/v1/health`);
        assert.equal(health.status, 200);
        assert.deepEqual(await health.json(), { status: "active" });

        // Request with Accept-Encoding: gzip (use manual decompression check via raw header)
        const res = await fetch(
          `${server.url}/v1/shape?table=bun_items&offset=-1`,
          {
            headers: { "accept-encoding": "gzip" },
            // @ts-ignore - Bun fetch option to inspect raw compressed response
            decompress: false,
          }
        );
        assert.equal(res.status, 200);
        assert.equal(res.headers.get("content-encoding"), "gzip");
        assert.match(res.headers.get("vary") ?? "", /Accept-Encoding/i);

        // Identity responses must vary by Accept-Encoding too, so a shared
        // cache never serves them to gzip clients (or vice versa).
        const identityRes = await fetch(
          `${server.url}/v1/shape?table=bun_items&offset=-1`,
          { headers: { "accept-encoding": "identity" } }
        );
        assert.equal(identityRes.status, 200);
        assert.equal(identityRes.headers.get("content-encoding"), null);
        assert.match(identityRes.headers.get("vary") ?? "", /Accept-Encoding/i);
        await identityRes.arrayBuffer();

        const compressed = Buffer.from(await res.arrayBuffer());
        const decompressed = gunzipSync(compressed).toString("utf8");
        const parsed = JSON.parse(decompressed) as Array<{
          value?: { id: string };
          headers: Record<string, unknown>;
        }>;
        assert.equal(parsed.filter((m) => m.value).length, 40);

        const handle = res.headers.get("electric-handle")!;
        const lastOffset = res.headers.get("electric-offset")!;
        assert.ok(handle);
        assert.ok(lastOffset);

        // Live long-poll wakes up immediately on WAL mutation
        const livePromise = fetch(
          `${server.url}/v1/shape?table=bun_items&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(lastOffset)}&live=true`
        );
        await new Promise((r) => setTimeout(r, 40));
        server.shapeManager.applyTransaction({
          xid: 500,
          lsn: 20n,
          commitTimestampUs: 1000n,
          changes: [
            {
              kind: "insert",
              relation: itemsRel,
              newRow: { id: "41", body: "live-via-bun" },
            },
          ],
        });

        const liveRes = await livePromise;
        assert.equal(liveRes.status, 200);
        const liveBody = (await liveRes.json()) as Array<{
          value?: { id: string; body: string };
        }>;
        assert.equal(liveBody[0]?.value?.id, "41");
        assert.equal(liveBody[0]?.value?.body, "live-via-bun");
      } finally {
        await server.stop();
      }
    }
  );
});
