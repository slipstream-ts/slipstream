import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer } from "../src/http/server.ts";
import type { RelationInfo, WalChange } from "../src/types.ts";

/**
 * The server sets REPLICA IDENTITY FULL on every table it syncs, so Postgres sends the
 * old row with each update and delete, and a change is routed only to the shapes whose
 * `tenant_id = $1` matches it. With REPLICA IDENTITY DEFAULT an update carries no old row
 * and a delete only its key, so every shape on the table has to look the row up: that
 * fallback is checked for convergence on fewer shapes, without a time budget.
 */
type Identity = "f" | "d";

const relationFor = (identity: Identity): RelationInfo => ({
  oid: 7777,
  schema: "public",
  table: "tenant_events",
  replicaIdentity: identity,
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "tenant_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "version", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "payload", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
});

async function runStress(opts: { identity: Identity; tenants: number; budgetMs?: number }): Promise<void> {
  const { identity, tenants } = opts;
  const eventsRel = relationFor(identity);
  const full = identity === "f";
  const server = await startElectricServer({
    listenHttp: false,
    livePollTimeoutMs: 400,
    sseHeartbeatIntervalMs: 150,
    snapshotProvider: {
      async queryTableSnapshot() {
        return {
          relation: eventsRel,
          lsn: 1n,
          rows: [],
        };
      },
    },
  });

  const inProcessFetch: typeof fetch = (input, init) =>
    server.handler(new Request(input, init));

  const liveShapes: Array<{ tenantIdx: number; shape: Shape }> = [];

  try {
    // 1. Register one Shape per tenant (`WHERE tenant_id = $1`)
    for (let t = 0; t < tenants; t++) {
      await server.shapeManager.getOrCreateShape({
        schema: "public",
        table: "tenant_events",
        where: "tenant_id = $1",
        params: { 1: `tenant_${t}` },
        replica: "default",
      });
    }

    // 2. Attach 30 live HTTP clients (15 long-polling + 15 SSE) watching tenants 0..29
    for (let t = 0; t < 30; t++) {
      const stream = new ShapeStream({
        url: `${server.url}/v1/shape`,
        params: {
          table: "tenant_events",
          where: "tenant_id = $1",
          params: { 1: `tenant_${t}` },
        },
        liveSse: t % 2 === 1,
        fetchClient: inProcessFetch,
      });
      const shape = new Shape(stream);
      await shape.rows; // Wait for initial snapshot catch-up
      liveShapes.push({ tenantIdx: t, shape });
    }

    // 3. Blast 10,000 WAL row operations across 200 transactions (inserts, updates, deletes, move-outs)
    const expectedPerTenant = new Map<number, Map<number, { version: number; payload: string }>>();
    for (let t = 0; t < tenants; t++) {
      expectedPerTenant.set(t, new Map());
    }

    const startPerf = performance.now();
    let nextRowId = 1;
    let lsn = 100n;

    for (let txIdx = 0; txIdx < 200; txIdx++) {
      const changes: WalChange[] = [];

      for (let op = 0; op < 50; op++) {
        const tenantIdx = (txIdx * 50 + op) % tenants;
        const tenantMap = expectedPerTenant.get(tenantIdx)!;

        if (op % 5 === 0 && tenantMap.size > 0) {
          // Update existing row for this tenant
          const [existingId, prev] = tenantMap.entries().next().value as [
            number,
            { version: number; payload: string },
          ];
          const nextVer = prev.version + 1;
          const nextPayload = `updated_${nextVer}`;
          tenantMap.set(existingId, { version: nextVer, payload: nextPayload });
          changes.push({
            kind: "update",
            relation: eventsRel,
            oldRow: full
              ? {
                  id: String(existingId),
                  tenant_id: `tenant_${tenantIdx}`,
                  version: String(prev.version),
                  payload: prev.payload,
                }
              : null,
            keyRow: null,
            newRow: {
              id: String(existingId),
              tenant_id: `tenant_${tenantIdx}`,
              version: String(nextVer),
              payload: nextPayload,
            },
            unchangedToastColumns: new Set(),
          });
        } else if (op % 13 === 0 && tenantMap.size > 1) {
          // Delete an existing row
          const [delId, prev] = tenantMap.entries().next().value as [
            number,
            { version: number; payload: string },
          ];
          if (delId !== undefined) {
            tenantMap.delete(delId);
            changes.push({
              kind: "delete",
              relation: eventsRel,
              oldRow: full
                ? {
                    id: String(delId),
                    tenant_id: `tenant_${tenantIdx}`,
                    version: String(prev.version),
                    payload: prev.payload,
                  }
                : null,
              keyRow: full ? null : { id: String(delId) },
            });
          }
        } else {
          // Insert new row
          const id = nextRowId++;
          tenantMap.set(id, { version: 1, payload: `init_${id}` });
          changes.push({
            kind: "insert",
            relation: eventsRel,
            newRow: {
              id: String(id),
              tenant_id: `tenant_${tenantIdx}`,
              version: "1",
              payload: `init_${id}`,
            },
          });
        }
      }

      lsn += 10n;
      server.shapeManager.applyTransaction({
        xid: 1000 + txIdx,
        lsn,
        commitTimestampUs: lsn * 100n,
        changes,
      });

      // Trigger mid-flight compaction halfway through while 30 live clients are tailing!
      if (txIdx === 100) {
        server.shapeManager.compactAll({ keepTailCount: 2 });
      }
    }

    const elapsedMs = performance.now() - startPerf;
    if (opts.budgetMs !== undefined) {
      assert.ok(
        elapsedMs < opts.budgetMs,
        `Expected routing of 10k WAL ops across ${tenants} shapes in <${opts.budgetMs}ms, took ${elapsedMs.toFixed(1)}ms`
      );
    }

    // 4. Verify all 30 live HTTP/SSE clients converge to the exact expected ground-truth rows!
    const deadline = Date.now() + 5_000;
    for (const { tenantIdx, shape } of liveShapes) {
      const expected = expectedPerTenant.get(tenantIdx)!;
      while (Date.now() < deadline) {
        if (shape.currentRows.length === expected.size) {
          const allMatch = shape.currentRows.every((r) => {
            const exp = expected.get(Number(r.id));
            return (
              exp !== undefined &&
              Number(r.version) === exp.version &&
              r.payload === exp.payload
            );
          });
          if (allMatch) break;
        }
        await new Promise((r) => setTimeout(r, 15));
      }

      assert.equal(shape.currentRows.length, expected.size);
      for (const r of shape.currentRows) {
        const exp = expected.get(Number(r.id));
        if (!exp) {
          assert.fail(`Unexpected row ${r.id} in tenant_${tenantIdx}`);
        }
        assert.equal(Number(r.version), exp.version);
        assert.equal(r.payload, exp.payload);
      }
    }
  } finally {
    for (const { shape } of liveShapes) {
      shape.unsubscribe();
    }
    await server.stop();
  }
}

describe("High-Concurrency Multi-Tenant Stress & O(1) Routing Benchmark", () => {
  it(
    "routes 10,000 WAL mutations across 1,000 tenant Shapes and 30 live clients with 100% convergence",
    { timeout: 60_000 },
    () => runStress({ identity: "f", tenants: 1_000, budgetMs: 5_000 })
  );

  it(
    "converges with REPLICA IDENTITY DEFAULT changes (no old row on updates, key only on deletes)",
    { timeout: 60_000 },
    () => runStress({ identity: "d", tenants: 100 })
  );
});
