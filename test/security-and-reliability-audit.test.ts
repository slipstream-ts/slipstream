/**
 * Adversarial Security & Deeper Reliability Audit Suite
 * (GitHub #171 | Linear MISC-225)
 *
 * Targets the unified single-engine `/v1/shape` + `/v1/query` architecture (#149/#150/#152):
 *   1. Pre-auth sparse parameter array OOM DoS resistance on `/v1/query`
 *   2. Cross-endpoint `DELETE` and handle isolation (`/v1/shape` vs `/v1/query`)
 *   3. Cross-tenant handle hijacking & invalidated-handle replacement leak prevention
 *   4. Prototype pollution & reserved-key injection on `params` (`/v1/shape` & `/v1/query`)
 *   5. `BigInt` tenant policy scoping on `/v1/query` without JSON serialization crashes
 *   6. RLS barrier enforcement (CTE shadowing, disallowed tables/columns, volatile/DDL/system columns,
 *      `Cache-Control: no-store` & `Vary: Authorization`, fail-closed `DELETE`, `413` oversized POST)
 *   7. Deeper reliability:
 *      - Slow/stalled SSE consumer alongside fast consumers (zero head-of-line blocking)
 *      - Concurrent compaction with `purgeTombstones: true` & watermark `409` recovery
 *      - 5 rapid consecutive disk-SQLite restart/rehydrate cycles with 0 `409` storms on `/v1/shape` + `/v1/query`
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  defineConfig,
  LiveQueryStream,
  startServer,
  type CommittedTransaction,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";

const itemsRel: RelationInfo = {
  oid: 8101,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "secret_note", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const secretsRel: RelationInfo = {
  oid: 8102,
  schema: "public",
  table: "secrets",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "api_key", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

function createTestFixture() {
  const state = {
    lsn: 100n,
    items: [
      { id: 1, org_id: 10, title: "Org10-A", secret_note: "top-secret-10" },
      { id: 2, org_id: 10, title: "Org10-B", secret_note: "top-secret-10b" },
      { id: 3, org_id: 20, title: "Org20-A", secret_note: "top-secret-20" },
    ] as RowData[],
    secrets: [{ id: 1, api_key: "sk_live_do_not_leak" }] as RowData[],
    failNextSnapshotForOrg: null as number | null,
  };

  const snapshotProvider: SnapshotProvider = {
    getRelationInfo: async (_schema, table) => {
      if (table === "items") return itemsRel;
      if (table === "secrets") return secretsRel;
      return null;
    },
    queryTableSnapshot: async (def) => {
      if (def.table === "items") {
        if (
          state.failNextSnapshotForOrg !== null &&
          (def.where?.includes(String(state.failNextSnapshotForOrg)) ||
            Object.values(def.params ?? {}).includes(state.failNextSnapshotForOrg))
        ) {
          state.failNextSnapshotForOrg = null;
          throw new Error("simulated transient snapshot failure");
        }
        return { relation: itemsRel, lsn: state.lsn, rows: state.items.map((r) => ({ ...r })) };
      }
      if (def.table === "secrets") {
        return { relation: secretsRel, lsn: state.lsn, rows: state.secrets.map((r) => ({ ...r })) };
      }
      throw new Error(`Relation "${def.schema}.${def.table}" does not exist`);
    },
  };

  return { state, snapshotProvider };
}

function createMultiTenantAuth() {
  const tokens: Record<string, { id: string; orgId: number; orgBigInt: bigint }> = {
    "tok-org-10": { id: "user-10", orgId: 10, orgBigInt: 10n },
    "tok-org-20": { id: "user-20", orgId: 20, orgBigInt: 20n },
  };
  return defineConfig({
    authenticate: (req) => {
      const hdr = req.headers.get("authorization") ?? "";
      const tok = hdr.startsWith("Bearer ") ? hdr.slice(7).trim() : "";
      return tokens[tok] ?? null;
    },
    tables: {
      items: {
        columns: ["id", "org_id", "title"],
        where: (user) => ({ org_id: user.orgId }),
      },
    },
  });
}

describe("Security Audit — Unified Single-Engine /v1/shape & /v1/query", () => {
  it("blocks pre-auth sparse-array OOM DoS and excessive/non-contiguous params on /v1/query", async () => {
    const { snapshotProvider } = createTestFixture();
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: createMultiTenantAuth(),
    });

    try {
      const rssBefore = process.memoryUsage().rss;
      const attackUrls = [
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM items")}&offset=-1&params[500000000]=x`,
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM items")}&offset=-1&params[4294967296]=x`,
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM items")}&offset=-1&params=${encodeURIComponent(JSON.stringify({ "500000000": "x" }))}`,
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM items")}&offset=-1&params[1]=a&params[5]=b`,
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM items")}&offset=-1&params[0]=zero`,
      ];

      for (const u of attackUrls) {
        const t0 = performance.now();
        const res = await fetch(u, {
          headers: { authorization: "Bearer tok-org-10" },
        });
        const dt = performance.now() - t0;
        assert.equal(res.status, 400, `Expected 400 for ${u}, got ${res.status}`);
        assert.ok(dt < 500, `Expected fast rejection (<500ms) for ${u}, took ${dt.toFixed(1)}ms`);
      }

      // Also test POST /v1/query with sparse object params and oversized array params
      const sparsePost = await fetch(`${server.url}/v1/query`, {
        method: "POST",
        headers: {
          authorization: "Bearer tok-org-10",
          "content-type": "application/json",
        },
        body: JSON.stringify({
          sql: "SELECT id FROM items",
          offset: "-1",
          params: { "500000000": "boom" },
        }),
      });
      assert.equal(sparsePost.status, 400);

      const hugeArrPost = await fetch(`${server.url}/v1/query`, {
        method: "POST",
        headers: {
          authorization: "Bearer tok-org-10",
          "content-type": "application/json",
        },
        body: JSON.stringify({
          sql: "SELECT id FROM items",
          offset: "-1",
          params: new Array(10_005).fill("x"),
        }),
      });
      assert.equal(hugeArrPost.status, 400);

      const rssAfter = process.memoryUsage().rss;
      assert.ok(
        rssAfter - rssBefore < 64 * 1024 * 1024,
        `RSS grew by ${((rssAfter - rssBefore) / 1048576).toFixed(1)} MB during param DoS probes`
      );
    } finally {
      await server.stop();
    }
  });

  it("enforces strict cross-endpoint DELETE and handle isolation between /v1/shape and /v1/query", async () => {
    const { snapshotProvider } = createTestFixture();
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: {
        shape: () => true,
        query: () => true,
        onDelete: () => false,
        onDeleteQuery: () => true,
      },
    });

    try {
      const shapeRes = await fetch(`${server.url}/v1/shape?table=items&offset=-1`);
      assert.equal(shapeRes.status, 200);
      const shapeHandle = shapeRes.headers.get("electric-handle")!;
      assert.ok(shapeHandle);

      const queryRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id, title FROM items")}&offset=-1`
      );
      assert.equal(queryRes.status, 200);
      const queryHandle = queryRes.headers.get("electric-handle")!;
      assert.ok(queryHandle);
      assert.notEqual(shapeHandle, queryHandle);

      // Attack 1: Try to delete a protected /v1/shape handle via DELETE /v1/query (where deletion IS enabled!)
      const crossDel = await fetch(
        `${server.url}/v1/query?handle=${encodeURIComponent(shapeHandle)}`,
        { method: "DELETE" }
      );
      assert.equal(crossDel.status, 202);
      // The /v1/shape handle MUST still exist and serve catch-up without 409!
      const shapeCheck = await fetch(
        `${server.url}/v1/shape?table=items&handle=${encodeURIComponent(shapeHandle)}&offset=${shapeRes.headers.get("electric-offset")}`
      );
      assert.equal(shapeCheck.status, 200, "DELETE /v1/query must NEVER evict a /v1/shape handle");
      assert.equal(shapeCheck.headers.get("electric-handle"), shapeHandle);

      // Attack 2: Pass a /v1/shape handle to GET /v1/query -> must not alias the shape instance
      const crossGet = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id, title FROM items")}&handle=${encodeURIComponent(shapeHandle)}&offset=-1`
      );
      assert.equal(crossGet.status, 409);
      assert.equal(crossGet.headers.get("electric-handle"), queryHandle);
    } finally {
      await server.stop();
    }

    // Reverse direction: /v1/shape DELETE allowed, /v1/query DELETE forbidden
    const server2 = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: {
        shape: () => true,
        query: () => true,
        onDelete: () => true,
        onDeleteQuery: () => false,
      },
    });
    try {
      const queryRes = await fetch(
        `${server2.url}/v1/query?sql=${encodeURIComponent("SELECT id, title FROM items")}&offset=-1`
      );
      assert.equal(queryRes.status, 200);
      const queryHandle = queryRes.headers.get("electric-handle")!;

      // Attack: Try to delete protected /v1/query handle via DELETE /v1/shape
      const crossDel = await fetch(
        `${server2.url}/v1/shape?handle=${encodeURIComponent(queryHandle)}`,
        { method: "DELETE" }
      );
      assert.equal(crossDel.status, 404, "DELETE /v1/shape must not find or evict a /v1/query handle");

      // The /v1/query handle MUST still exist and serve catch-up without 409!
      const queryCheck = await fetch(
        `${server2.url}/v1/query?sql=${encodeURIComponent("SELECT id, title FROM items")}&handle=${encodeURIComponent(queryHandle)}&offset=${queryRes.headers.get("electric-offset")}`
      );
      assert.equal(queryCheck.status, 200, "DELETE /v1/shape must NEVER evict a /v1/query handle");
      assert.equal(queryCheck.headers.get("electric-handle"), queryHandle);
    } finally {
      await server2.stop();
    }
  });

  it("does not accept a DELETE without the secret or onDelete when only authorizeRequest is set", async () => {
    const { snapshotProvider } = createTestFixture();
    const cases = [
      { options: {}, query: "", expected: 403 },
      { options: { secret: "s3cret" }, query: "", expected: 401 },
      { options: { secret: "s3cret" }, query: "&secret=s3cret", expected: 202 },
      { options: { auth: { onDelete: () => false } }, query: "", expected: 403 },
      { options: { auth: { onDelete: () => true } }, query: "", expected: 202 },
    ];
    for (const { options, query, expected } of cases) {
      const methods: string[] = [];
      const server = await startServer({
        port: 0,
        hostname: "127.0.0.1",
        snapshotProvider,
        ...options,
        authorizeRequest: (req) => {
          methods.push(req.method);
          return null;
        },
      });
      try {
        const secret = "secret" in options ? "&secret=s3cret" : "";
        const shapeUrl = `${server.url}/v1/shape?table=items${secret}`;
        for (const by of ["table", "handle"]) {
          const label = `${JSON.stringify(options)}${query} by ${by}`;
          const read = await fetch(`${shapeUrl}&offset=-1`);
          assert.equal(read.status, 200, label);
          const handle = read.headers.get("electric-handle")!;
          const target = by === "table" ? "table=items" : `handle=${encodeURIComponent(handle)}`;
          const deleted = await fetch(`${server.url}/v1/shape?${target}${query}`, { method: "DELETE" });
          assert.equal(deleted.status, expected, label);
          const after = await fetch(`${shapeUrl}&offset=-1`);
          assert.equal(after.headers.get("electric-handle") === handle, expected !== 202, label);
        }
        assert.ok(methods.length > 0 && !methods.includes("DELETE"), "a read hook does not judge deletes");
      } finally {
        await server.stop();
      }
    }
  });

  it("prevents cross-tenant handle hijacking and invalidated-handle replacement leaks", async () => {
    const { state, snapshotProvider } = createTestFixture();
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: createMultiTenantAuth(),
    });

    try {
      // Tenant 10 creates a shape and a live query
      const s10 = await fetch(`${server.url}/v1/shape?table=items&offset=-1`, {
        headers: { authorization: "Bearer tok-org-10" },
      });
      assert.equal(s10.status, 200);
      const h10 = s10.headers.get("electric-handle")!;
      const body10 = await s10.text();
      assert.ok(body10.includes("Org10-A"));
      assert.ok(!body10.includes("Org20-A"));
      assert.ok(!body10.includes("top-secret-10"), "Excluded column must never leak");

      const q10 = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id, title FROM items")}&offset=-1`,
        { headers: { authorization: "Bearer tok-org-10" } }
      );
      assert.equal(q10.status, 200);
      const qh10 = q10.headers.get("electric-handle")!;
      const q10Cc = (q10.headers.get("cache-control") ?? "").toLowerCase();
      assert.ok(q10Cc.includes("private") && !q10Cc.includes("public"), `Expected private cache-control, got "${q10Cc}"`);
      assert.ok((q10.headers.get("vary") ?? "").toLowerCase().includes("authorization"));

      // Tenant 20 tries to replay Tenant 10's active shape handle
      const hijackShape = await fetch(
        `${server.url}/v1/shape?table=items&handle=${encodeURIComponent(h10)}&offset=0_0`,
        { headers: { authorization: "Bearer tok-org-20" } }
      );
      assert.equal(hijackShape.status, 409);
      assert.notEqual(hijackShape.headers.get("electric-handle"), h10);
      assert.ok(!(await hijackShape.text()).includes("Org10-A"));

      // Tenant 20 tries to replay Tenant 10's active Live SQL handle
      const hijackQuery = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id, title FROM items")}&handle=${encodeURIComponent(qh10)}&offset=0_0`,
        { headers: { authorization: "Bearer tok-org-20" } }
      );
      assert.equal(hijackQuery.status, 409);
      assert.notEqual(hijackQuery.headers.get("electric-handle"), qh10);
      assert.ok(!(await hijackQuery.text()).includes("Org10-A"));

      // Invalidate Tenant 10's shape and force Tenant 20's snapshot to fail transiently;
      // Tenant 20 replaying Tenant 10's old handle MUST NOT receive Tenant 10's replacement handle!
      server.shapeManager.resetAllShapes(101n);
      const s10Fresh = await fetch(`${server.url}/v1/shape?table=items&offset=-1`, {
        headers: { authorization: "Bearer tok-org-10" },
      });
      const h10Replacement = s10Fresh.headers.get("electric-handle")!;
      state.failNextSnapshotForOrg = 20;
      const leakProbe = await fetch(
        `${server.url}/v1/shape?table=items&handle=${encodeURIComponent(h10)}&offset=0_0`,
        { headers: { authorization: "Bearer tok-org-20" } }
      );
      assert.equal(leakProbe.status, 409);
      assert.notEqual(
        leakProbe.headers.get("electric-handle"),
        h10Replacement,
        "Tenant 20 must never be handed Tenant 10's replacement handle"
      );
    } finally {
      await server.stop();
    }
  });

  it("blocks prototype pollution, CTE shadowing, disallowed tables/columns, volatile SQL, and oversized POSTs", async () => {
    const { snapshotProvider } = createTestFixture();
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: createMultiTenantAuth(),
    });

    try {
      // 1. Prototype pollution probes on /v1/shape and /v1/query
      for (const badParam of ["__proto__", "constructor", "prototype"]) {
        const sRes = await fetch(
          `${server.url}/v1/shape?table=items&offset=-1&params[${badParam}]=polluted`,
          { headers: { authorization: "Bearer tok-org-10" } }
        );
        assert.equal(sRes.status, 400, `/v1/shape should reject params[${badParam}]`);

        const qRes = await fetch(
          `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM items")}&offset=-1&params[${badParam}]=polluted`,
          { headers: { authorization: "Bearer tok-org-10" } }
        );
        assert.equal(qRes.status, 400, `/v1/query should reject params[${badParam}]`);
      }
      assert.equal(({} as Record<string, unknown>).polluted, undefined);

      // 2. Disallowed table, disallowed column, CTE spoofing, volatile/DDL/stacked SQL
      const blockedQueries = [
        "SELECT * FROM secrets",
        "SELECT i.id, s.api_key FROM items i JOIN secrets s ON s.id = i.id",
        "SELECT id, secret_note FROM items",
        "SELECT id FROM items WHERE secret_note = 'top-secret-10'",
        "SELECT id, now() FROM items",
        "SELECT id, xmin FROM items",
        "SELECT id FROM items; DROP TABLE items",
        "DELETE FROM items",
        "WITH secrets AS (SELECT 1 AS id) SELECT id FROM items WHERE id IN (SELECT id FROM public.secrets)",
      ];
      for (const sql of blockedQueries) {
        const res = await fetch(
          `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=-1`,
          { headers: { authorization: "Bearer tok-org-10" } }
        );
        assert.ok(
          res.status === 400 || res.status === 403,
          `Expected 400/403 for blocked SQL "${sql}", got ${res.status}: ${await res.text()}`
        );
      }

      // 3. Fail-closed DELETE without secret or onDelete/onDeleteQuery hook
      const delShape = await fetch(`${server.url}/v1/shape?table=items`, {
        method: "DELETE",
        headers: { authorization: "Bearer tok-org-10" },
      });
      assert.equal(delShape.status, 403);

      const delQuery = await fetch(`${server.url}/v1/query?handle=lq-1`, {
        method: "DELETE",
        headers: { authorization: "Bearer tok-org-10" },
      });
      assert.equal(delQuery.status, 403);

      // 4. Oversized POST > 1 MiB rejected with 413 on /v1/query
      const bigPost = await fetch(`${server.url}/v1/query`, {
        method: "POST",
        headers: {
          authorization: "Bearer tok-org-10",
          "content-type": "application/json",
        },
        body: "a".repeat(1024 * 1024 + 128),
      });
      assert.equal(bigPost.status, 413);
    } finally {
      await server.stop();
    }
  });

  it("handles BigInt tenant policy params on /v1/query without JSON serialization crashes", async () => {
    const { snapshotProvider } = createTestFixture();
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      auth: {
        query: ({ request }) => {
          const tok = request.headers.get("authorization");
          const orgBig = tok === "Bearer org10" ? 10n : 20n;
          return {
            tablePolicies: {
              items: {
                columns: ["id", "org_id", "title"],
                where: { sql: "org_id = $1", params: [orgBig] },
              },
            },
          };
        },
      },
    });

    try {
      const res = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id, title FROM items")}&offset=-1`,
        { headers: { authorization: "Bearer org10" } }
      );
      assert.equal(res.status, 200);
      const body = await res.text();
      assert.ok(body.includes("Org10-A"));
      assert.ok(!body.includes("Org20-A"));
    } finally {
      await server.stop();
    }
  });
});

describe("Deeper Reliability Audit — Slow SSE, Compaction Watermarks & Rapid Restart Cycles", () => {
  it("isolates a stalled SSE consumer so fast consumers still receive live writes immediately", async () => {
    const { state, snapshotProvider } = createTestFixture();
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      sseHeartbeatIntervalMs: 500,
    });

    const slowAc = new AbortController();
    const fastAc = new AbortController();
    try {
      const init = await fetch(`${server.url}/v1/shape?table=items&offset=-1`);
      const handle = init.headers.get("electric-handle")!;
      const offset = init.headers.get("electric-offset")!;
      await init.text();

      // Open a stalled SSE client that NEVER reads from its response body
      const slowRes = await fetch(
        `${server.url}/v1/shape?table=items&handle=${handle}&offset=${offset}&live=true&live_sse=true`,
        { headers: { accept: "text/event-stream" }, signal: slowAc.signal }
      );
      assert.equal(slowRes.status, 200);

      // Open a fast LiveQueryStream SSE client
      const fastStream = new LiveQueryStream<{ id: number; title: string }>({
        url: `${server.url}/v1/query`,
        sql: "SELECT id, title FROM items ORDER BY id ASC",
        liveSse: true,
        signal: fastAc.signal,
      });
      await fastStream.waitForUpToDate();

      // Push 50 WAL mutations while slow SSE client is completely stalled
      const t0 = performance.now();
      for (let i = 1; i <= 50; i++) {
        state.lsn += 10n;
        const row = { id: 100 + i, org_id: 10, title: `burst-${i}`, secret_note: "s" };
        state.items.push(row);
        const tx: CommittedTransaction = {
          xid: i,
          lsn: state.lsn,
          commitTimestampUs: BigInt(Date.now()) * 1000n,
          changes: [{ kind: "insert", relation: itemsRel, newRow: row }],
        };
        server.shapeManager.applyTransaction(tx);
      }

      // Fast consumer must receive all 50 rows rapidly without blocking on the stalled SSE client
      const deadline = Date.now() + 5_000;
      while (fastStream.rows.length < 53 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 20));
      }
      assert.equal(fastStream.rows.length, 53);
      assert.ok(
        performance.now() - t0 < 3_000,
        "Stalled SSE consumer must not block fast consumers"
      );
      fastStream.close();
    } finally {
      slowAc.abort();
      fastAc.abort();
      await server.stop();
    }
  });

  it("handles compaction with purgeTombstones cleanly and returns 409 for lagging offsets", async () => {
    const { state, snapshotProvider } = createTestFixture();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "rel-compact-"));
    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      sqlitePath: path.join(dir, "shapes.sqlite"),
    });

    try {
      const init = await fetch(`${server.url}/v1/shape?table=items&offset=-1`);
      assert.equal(init.status, 200);
      const handle = init.headers.get("electric-handle")!;
      const oldOffset = init.headers.get("electric-offset")!;
      await init.text();

      // Apply 100 updates + deletes so compaction exceeds default tail and actually compacts/purges
      for (let i = 1; i <= 100; i++) {
        state.lsn += 10n;
        const row = { id: 1, org_id: 10, title: `v${i}`, secret_note: "s" };
        state.items[0] = row;
        server.shapeManager.applyTransaction({
          xid: i,
          lsn: state.lsn,
          commitTimestampUs: BigInt(Date.now()) * 1000n,
          changes: [
            {
              kind: "update",
              relation: itemsRel,
              newRow: row,
              oldRow: { ...row, title: `v${i - 1}` },
              keyRow: null,
              unchangedToastColumns: new Set(),
            },
          ],
        });
      }
      state.lsn += 10n;
      server.shapeManager.applyTransaction({
        xid: 101,
        lsn: state.lsn,
        commitTimestampUs: BigInt(Date.now()) * 1000n,
        changes: [{ kind: "delete", relation: itemsRel, oldRow: state.items[1]!, keyRow: null }],
      });
      state.items.splice(1, 1);

      // Compact with tombstone purging
      const compacted = server.shapeManager.compactAll({ purgeTombstones: true, keepTailCount: 5 });
      assert.ok(compacted > 0, `Expected compaction to remove superseded ops, got ${compacted}`);

      // Client catching up from pre-compaction offset must either get valid compacted data or clean 409
      const catchup = await fetch(
        `${server.url}/v1/shape?table=items&handle=${encodeURIComponent(handle)}&offset=${encodeURIComponent(oldOffset)}`
      );
      assert.ok(
        catchup.status === 200 || catchup.status === 409,
        `Expected 200 or 409 after purge compaction, got ${catchup.status}`
      );
      // Fresh sync from offset=-1 draining through up-to-date must reflect exact post-compaction state
      const rowsById = new Map<string, Record<string, unknown>>();
      let curOffset = "-1";
      let curHandle: string | null = null;
      for (let page = 0; page < 10; page++) {
        const qs = new URLSearchParams({ table: "items", offset: curOffset });
        if (curHandle) qs.set("handle", curHandle);
        const fresh = await fetch(`${server.url}/v1/shape?${qs}`);
        assert.equal(fresh.status, 200);
        curHandle = fresh.headers.get("electric-handle");
        curOffset = fresh.headers.get("electric-offset")!;
        const msgs = (await fresh.json()) as Array<{
          headers: { operation?: string; control?: string };
          value?: Record<string, unknown>;
        }>;
        for (const m of msgs) {
          if (m.headers.operation === "insert" || m.headers.operation === "update") {
            const idKey = String(m.value!.id);
            rowsById.set(idKey, { ...(rowsById.get(idKey) ?? {}), ...m.value! });
          } else if (m.headers.operation === "delete" && m.value?.id !== undefined) {
            rowsById.delete(String(m.value.id));
          }
        }
        if (fresh.headers.has("electric-up-to-date")) break;
      }
      assert.equal(rowsById.get("1")?.title, "v100");
      assert.equal(rowsById.has("2"), false);
      assert.equal(rowsById.get("3")?.title, "Org20-A");
    } finally {
      await server.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("survives 5 consecutive disk-SQLite restart/rehydrate cycles with 0 409 refetches on /v1/shape & /v1/query", async () => {
    const { state, snapshotProvider } = createTestFixture();
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "rel-5restarts-"));
    const sqlitePath = path.join(dir, "shapes.sqlite");

    let shapeHandle = "";
    let shapeOffset = "-1";
    let queryHandle = "";
    let queryOffset = "-1";
    const shapeRows = new Map<string, Record<string, string>>();
    const queryRows = new Map<string, Record<string, string>>();
    const sql = "SELECT org_id, COUNT(id) AS cnt FROM items GROUP BY org_id";

    const applyBatch = (
      target: Map<string, Record<string, string>>,
      msgs: Array<{ headers: { operation?: string }; key?: string; value?: Record<string, string> }>
    ) => {
      for (const m of msgs) {
        const op = m.headers.operation;
        if (!op || !m.key) continue;
        if (op === "delete") target.delete(m.key);
        else if (m.value) target.set(m.key, { ...(target.get(m.key) ?? {}), ...m.value });
      }
    };

    try {
      for (let cycle = 0; cycle < 5; cycle++) {
        const server = await startServer({
          port: 0,
          hostname: "127.0.0.1",
          snapshotProvider,
          sqlitePath,
        });
        try {
          if (cycle === 0) {
            const sRes = await fetch(`${server.url}/v1/shape?table=items&offset=-1`);
            assert.equal(sRes.status, 200);
            shapeHandle = sRes.headers.get("electric-handle")!;
            shapeOffset = sRes.headers.get("electric-offset")!;
            applyBatch(shapeRows, await sRes.json());

            const qRes = await fetch(
              `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&offset=-1`
            );
            assert.equal(qRes.status, 200);
            queryHandle = qRes.headers.get("electric-handle")!;
            queryOffset = qRes.headers.get("electric-offset")!;
            applyBatch(queryRows, await qRes.json());
          } else {
            // Re-attach using the pre-restart handle & offset -> MUST be 200 (zero 409 storms!)
            const sRes = await fetch(
              `${server.url}/v1/shape?table=items&handle=${encodeURIComponent(shapeHandle)}&offset=${encodeURIComponent(shapeOffset)}`
            );
            assert.equal(sRes.status, 200, `Cycle ${cycle}: /v1/shape must not 409 across restart`);
            assert.equal(sRes.headers.get("electric-handle"), shapeHandle);
            shapeOffset = sRes.headers.get("electric-offset")!;
            applyBatch(shapeRows, await sRes.json());

            const qRes = await fetch(
              `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&handle=${encodeURIComponent(queryHandle)}&offset=${encodeURIComponent(queryOffset)}`
            );
            assert.equal(qRes.status, 200, `Cycle ${cycle}: /v1/query must not 409 across restart`);
            assert.equal(qRes.headers.get("electric-handle"), queryHandle);
            queryOffset = qRes.headers.get("electric-offset")!;
            applyBatch(queryRows, await qRes.json());
          }

          // Commit 2 new rows in this cycle, catch up both endpoints, then cleanly stop()
          for (let j = 0; j < 2; j++) {
            state.lsn += 10n;
            const id = 500 + cycle * 10 + j;
            const row = { id, org_id: j === 0 ? 10 : 20, title: `c${cycle}-${j}`, secret_note: "s" };
            state.items.push(row);
            server.shapeManager.applyTransaction({
              xid: cycle * 10 + j + 1,
              lsn: state.lsn,
              commitTimestampUs: BigInt(Date.now()) * 1000n,
              changes: [{ kind: "insert", relation: itemsRel, newRow: row }],
            });
          }

          const sCatch = await fetch(
            `${server.url}/v1/shape?table=items&handle=${encodeURIComponent(shapeHandle)}&offset=${encodeURIComponent(shapeOffset)}`
          );
          assert.equal(sCatch.status, 200);
          shapeOffset = sCatch.headers.get("electric-offset")!;
          applyBatch(shapeRows, await sCatch.json());

          const qCatch = await fetch(
            `${server.url}/v1/query?sql=${encodeURIComponent(sql)}&handle=${encodeURIComponent(queryHandle)}&offset=${encodeURIComponent(queryOffset)}`
          );
          assert.equal(qCatch.status, 200);
          queryOffset = qCatch.headers.get("electric-offset")!;
          applyBatch(queryRows, await qCatch.json());
        } finally {
          await server.stop();
        }
      }

      // Final exact truth check after 5 consecutive restarts (3 initial + 10 inserted = 13 items)
      assert.equal(shapeRows.size, 13);
      const countsByOrg = new Map<string, string>();
      for (const r of queryRows.values()) {
        countsByOrg.set(String(r.org_id), String(r.cnt));
      }
      assert.equal(countsByOrg.get("10"), "7");
      assert.equal(countsByOrg.get("20"), "6");
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
