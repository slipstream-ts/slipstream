/**
 * Upstream Ports:
 * - `packages/sync-service/test/electric/shapes/shape/subset_test.exs`
 * - `packages/typescript-client/test/expression-compiler.test.ts`
 * - Byte-size log chunking & `snapshot-end` + `changes_only` protocol conformance
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { ShapeStream } from "../src/client/shape-stream.ts";
import {
  CHUNK_LAST_OFFSET_HEADER,
  CHUNK_UP_TO_DATE_HEADER,
  SHAPE_HANDLE_HEADER,
  SNAPSHOT_HEADER,
} from "../src/http/headers.ts";
import { startElectricServer } from "../src/http/server.ts";
import { parsePgSnapshot } from "../src/pg/xid.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import {
  isChangeMessage,
  isControlMessage,
  type RelationInfo,
  type RowData,
  type ShapeLogMessage,
} from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 11001,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "score", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "category", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

describe("Upstream Port: Structured Subset Queries, Snapshot Visibility & Byte Chunking", () => {
  it("validates subset parameters, sequential $1..$n numbering, order_by requirements, and rejects subqueries & SSE", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: itemsRel,
            lsn: 500n,
            pgSnapshot: parsePgSnapshot("100:105:102"),
            rows: [
              { id: "1", title: "Alpha", score: "30", category: "a" },
              { id: "2", title: "Beta", score: "10", category: "b" },
              { id: "3", title: "Gamma", score: "20", category: "a" },
              { id: "4", title: "Delta", score: null, category: "b" },
            ],
          };
        },
      },
    });
    const doFetch = (path: string, init?: RequestInit) =>
      server.handler(new Request(`http://localhost:3000${path}`, init));

    try {
      // 1. Non-sequential params ($2 without $1) -> 400
      const rNonSeq = await doFetch("/v1/shape?table=items&offset=-1", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          where: "score > $2",
          params: { "2": 10 },
        }),
      });
      assert.equal(rNonSeq.status, 400);
      const errNonSeq = (await rNonSeq.json()) as { errors: Record<string, string[]> };
      assert.ok(
        errNonSeq.errors["subset.params"]?.[0]?.includes(
          "Parameters must be numbered sequentially, starting from 1"
        )
      );

      // 2. limit=0 -> 400
      const rZeroLimit = await doFetch(
        "/v1/shape?table=items&offset=-1&subset__limit=0&subset__order_by=id"
      );
      assert.equal(rZeroLimit.status, 400);

      // 3. limit without order_by -> 400
      const rNoOrder = await doFetch(
        "/v1/shape?table=items&offset=-1&subset__limit=2"
      );
      assert.equal(rNoOrder.status, 400);
      const errNoOrder = (await rNoOrder.json()) as { errors: Record<string, string[]> };
      assert.ok(
        errNoOrder.errors["subset.order_by"]?.[0]?.includes("order_by is required")
      );

      // 4. Subquery in subset -> 400
      const rSubq = await doFetch("/v1/shape?table=items&offset=-1", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          where: "id IN (SELECT id FROM items)",
        }),
      });
      assert.equal(rSubq.status, 400);

      // 5. live_sse=true on subset -> 400
      const rSseSubset = await doFetch(
        "/v1/shape?table=items&offset=-1&subset__where=id%3D1&live_sse=true"
      );
      assert.equal(rSseSubset.status, 400);

      // 6. Structured `where_expr` + `order_by_expr` + `limit` + `offset` via POST & GET!
      const postExprRes = await doFetch("/v1/shape?table=items", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          where_expr: {
            type: "func",
            name: "or",
            args: [
              {
                type: "func",
                name: "gte",
                args: [
                  { type: "ref", column: "score" },
                  { type: "val", paramIndex: 1 },
                ],
              },
              {
                type: "func",
                name: "isNull",
                args: [{ type: "ref", column: "score" }],
              },
            ],
          },
          params: { "1": 20 },
          order_by_expr: [
            { column: "score", direction: "asc", nulls: "first" },
          ],
          limit: 2,
          offset: 0,
        }),
      });
      assert.equal(postExprRes.status, 200);
      assert.equal(postExprRes.headers.get(SNAPSHOT_HEADER), "true");
      assert.equal(postExprRes.headers.get("cache-control"), "no-cache");
      const subsetBody = (await postExprRes.json()) as {
        metadata: {
          snapshot_mark: number;
          xmin: string;
          xmax: string;
          xip_list: string[];
          database_lsn: string;
        };
        data: Array<{ key: string; value: RowData; headers: { snapshot_mark: number } }>;
      };
      assert.equal(subsetBody.metadata.xmin, "100");
      assert.equal(subsetBody.metadata.xmax, "105");
      assert.deepEqual(subsetBody.metadata.xip_list, ["102"]);
      assert.equal(subsetBody.metadata.database_lsn, "500");
      // NULLS FIRST -> id=4 (score=null), then id=3 (score=20)
      assert.deepEqual(
        subsetBody.data.map((d) => d.value.id),
        ["4", "3"]
      );
      assert.equal(
        subsetBody.data[0]!.headers.snapshot_mark,
        subsetBody.metadata.snapshot_mark
      );

      // 7. `ShapeStream.requestSnapshot` in `changes_only` mode
      const stream = new ShapeStream({
        url: "http://localhost:3000/v1/shape",
        params: { table: "items", log: "changes_only" },
        subscribe: false,
        fetchClient: (input, init) => server.handler(new Request(input, init)),
      });
      const seenMessages: ShapeLogMessage[] = [];
      await new Promise<void>((resolve) => {
        stream.subscribe((msgs) => {
          seenMessages.push(...msgs);
          if (msgs.some((m) => isControlMessage(m) && m.headers.control === "up-to-date")) {
            resolve();
          }
        });
      });

      // Initial `changes_only` sync emitted `snapshot-end` + `up-to-date`, 0 rows!
      assert.equal(seenMessages.filter(isChangeMessage).length, 0);
      assert.equal(
        seenMessages.some((m) => isControlMessage(m) && m.headers.control === "snapshot-end"),
        true
      );

      const { data } = await stream.requestSnapshot({
        where: "category = $1",
        params: { "1": "a" },
        orderBy: "score ASC",
      });
      assert.deepEqual(
        data.map((d) => d.value.id),
        [3, 1]
      );

      // A real expired handle must recover through the same subset endpoint.
      const statuses: number[] = [];
      const stale = new ShapeStream({
        url: "http://localhost:3000/v1/shape",
        params: { table: "items", log: "changes_only" },
        handle: "gone", offset: "123_0", autoStart: false,
        fetchClient: async (input, init) => {
          const res = await server.handler(new Request(input, init));
          statuses.push(res.status);
          return res;
        },
      });
      try {
        const recovered = await stale.requestSnapshot({ method: "POST", orderBy: "id", limit: 1 });
        assert.deepEqual(statuses, [409, 200]);
        assert.equal(stale.shapeHandle, stream.shapeHandle);
        assert.deepEqual(recovered.data.map(row => row.value.id), [1]);
      } finally {
        stale.stop();
      }
    } finally {
      await server.stop();
    }
  });

  it("filters WAL transactions using pgSnapshot (xmin/xmax/xip_list) and splits chunks by byte threshold across Memory and SQLite stores", async () => {
    for (const storeKind of ["memory", "sqlite"] as const) {
      const store =
        storeKind === "memory"
          ? new SqliteShapeLogStore(":memory:")
          : new SqliteShapeLogStore(":memory:");

      const rows: RowData[] = Array.from({ length: 30 }, (_, idx) => ({
        id: String(idx + 1),
        title: `Row_${idx + 1}_${"x".repeat(80)}`,
        score: String(idx * 10),
        category: "bulk",
      }));

      const server = await startElectricServer({
        listenHttp: false,
        store,
        chunkBytesThreshold: 1200, // ~1.2 kB chunks -> multiple chunks across 30 rows!
        snapshotProvider: {
          async queryTableSnapshot() {
            return {
              relation: itemsRel,
              lsn: 1000n,
              // xid 201 was committed (<205, not in xip_list); xid 202 was in-progress (in xip_list)!
              pgSnapshot: parsePgSnapshot("200:205:202"),
              rows,
            };
          },
        },
      });

      try {
        const chunks: ShapeLogMessage[][] = [];
        let offset = "-1";
        let handle: string | undefined;

        while (true) {
          const qs = new URLSearchParams({ table: "items", offset });
          if (handle) qs.set("handle", handle);
          const res = await server.handler(
            new Request(`http://localhost:3000/v1/shape?${qs.toString()}`)
          );
          assert.equal(res.status, 200);
          handle = res.headers.get(SHAPE_HANDLE_HEADER)!;
          offset = res.headers.get(CHUNK_LAST_OFFSET_HEADER)!;
          const batch = (await res.json()) as ShapeLogMessage[];
          chunks.push(batch);
          if (res.headers.has(CHUNK_UP_TO_DATE_HEADER)) {
            break;
          }
        }

        // Must have split into >= 3 chunks before up-to-date!
        assert.ok(
          chunks.length >= 3,
          `Expected >=3 byte-sized chunks for ${storeKind}, got ${chunks.length}`
        );

        const allChanges = chunks.flat().filter(isChangeMessage);
        assert.equal(allChanges.length, 30);

        // Apply xid=201 (visible in snapshot 200:205:202 even with higher LSN 1050!) -> MUST BE SKIPPED!
        await server.shapeManager.applyTransaction({
          xid: 201,
          lsn: 1050n,
          commitTimestampUs: 1000n,
          changes: [
            {
              kind: "insert",
              relation: itemsRel,
              newRow: { id: "999", title: "AlreadyVisible", score: "1", category: "x" },
            },
          ],
        });

        // Apply xid=202 (in xip_list of 200:205:202 -> parallel uncommitted at snapshot time!) -> MUST BE APPLIED!
        await server.shapeManager.applyTransaction({
          xid: 202,
          lsn: 1060n,
          commitTimestampUs: 2000n,
          changes: [
            {
              kind: "insert",
              relation: itemsRel,
              newRow: { id: "1000", title: "ParallelInFlight", score: "2", category: "x" },
            },
          ],
        });

        const deltaRes = await server.handler(
          new Request(
            `http://localhost:3000/v1/shape?table=items&handle=${handle}&offset=${offset}`
          )
        );
        const deltaMsgs = ((await deltaRes.json()) as ShapeLogMessage[]).filter(
          isChangeMessage
        );
        assert.deepEqual(
          deltaMsgs.map((m) => m.value.id),
          ["1000"]
        );
      } finally {
        await server.stop();
      }
    }
  });
});

it("streams large subsets as ordinary JSON and decodes batches across arbitrary byte splits", async () => {
  const meta = { relation: itemsRel, lsn: 50n, pgSnapshot: parsePgSnapshot("100:105:102") };
  const rows = Array.from({ length: 9 }, (_, i) => ({
    id: String(i), title: "🦊\n,]}\\\"".padEnd(190_000, String(i)), score: null, category: "a",
  }));
  const server = await startElectricServer({
    listenHttp: false,
    corsOrigin: "https://example.org",
    snapshotProvider: {
      async queryTableSnapshot() { return { ...meta, rows: [] }; },
      async querySubsetSnapshot() { return { ...meta, rows }; },
    },
  });
  try {
    const url = "http://localhost/v1/shape?table=items&log=changes_only&offset=-1&subset__order_by=id";
    const response = await server.handler(new Request(url, { headers: { origin: "https://example.org" } }));
    assert.equal(response.status, 200);
    assert.match(response.headers.get("access-control-expose-headers")!, /slipstream-json-batches/);
    assert.equal(response.headers.get("slipstream-json-batches"), "lines-v1");
    const bytes = new Uint8Array(await response.arrayBuffer());
    const wire = JSON.parse(new TextDecoder().decode(bytes));
    assert.equal(wire.data.length, rows.length);
    const split = bytes.indexOf(0xf0) + 1;
    assert.ok(split > 0);
    const stream = new ShapeStream({
      url, params: { table: "items" }, subscribe: false, offset: "now",
      fetchClient: async () => {
        const body = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(bytes.slice(0, split));
            controller.enqueue(bytes.slice(split, -1));
            controller.enqueue(bytes.slice(-1));
            controller.close();
          },
        });
        const res = new Response(body, { headers: response.headers });
        res.json = async () => { throw new Error("buffered whole response"); };
        return res;
      },
    });
    stream.pause();
    const batches: ShapeLogMessage[][] = [];
    stream.subscribe(messages => { batches.push(messages); });
    const { data, metadata } = await stream.requestSnapshot({ orderBy: "id" });
    assert.equal(batches.length, 1);
    assert.equal(batches[0]!.length, rows.length + 2);
    assert.deepEqual(metadata, wire.metadata);
    assert.equal(data.length, rows.length);
    for (const [i, msg] of data.entries()) {
      assert.equal(msg.value.id, i);
      assert.equal(msg.value.title, rows[i]!.title);
      assert.equal(msg.headers.snapshot_mark, metadata.snapshot_mark);
    }
    stream.stop();
  } finally {
    await server.stop();
  }
});

it("does not commit a partial subset or advance its cursor on truncation", async () => {
  const first = '{"metadata":{"snapshot_mark":7,"xmin":"1","xmax":"2","xip_list":[],"database_lsn":"5"},"data":[\n{"value":{"id":1}}\n';
  for (const tail of ["", "]", "]}junk", '{"value":{"id":2}}\n]}', ',{\n]}']) {
    const stream = new ShapeStream({
      url: "http://localhost/v1/shape", params: { table: "items" }, offset: "now",
      fetchClient: async () => new Response(first + tail, { headers: {
        "slipstream-json-batches": "lines-v1", "electric-handle": "new", "electric-offset": "50_0",
      } }),
    });
    stream.pause();
    let calls = 0;
    stream.subscribe(() => { calls++; });
    await assert.rejects(stream.requestSnapshot({ orderBy: "id" }));
    assert.equal(calls, 0);
    assert.equal(stream.shapeHandle, undefined);
    assert.equal(stream.lastOffset, "now");
    assert.equal(stream.isUpToDate, false);
    stream.stop();
  }
});
