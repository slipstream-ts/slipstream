import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { startElectricServer, type DashboardStats } from "../src/index.ts";
import type { RelationInfo, SnapshotProvider, TableSnapshot } from "../src/types.ts";

const ITEMS_RELATION: RelationInfo = {
  oid: 16384,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, notNull: true },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "done", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false, notNull: true },
  ],
};

function makeFakeSnapshotProvider(rows: Record<string, string | null>[]): SnapshotProvider {
  const pgSnapshot = { xmin: 1n, xmax: 2n, xipList: [] as bigint[] };
  return {
    async queryTableSnapshot(): Promise<TableSnapshot> {
      return {
        relation: ITEMS_RELATION,
        lsn: 100n,
        pgSnapshot,
        rows,
      };
    },
    async queryRows() {
      return {
        relation: ITEMS_RELATION,
        lsn: 100n,
        pgSnapshot,
        rows,
      };
    },
  };
}

describe("Built-in /dashboard status page", () => {
  it("is enabled by default when secret is configured, gates API routes, and serves strict-CSP HTML", async () => {
    const server = await startElectricServer({
      port: 0,
      secret: "top-secret-token",
      snapshotProvider: makeFakeSnapshotProvider([
        { id: "1", title: "Buy coffee beans", done: "true" },
        { id: "2", title: "Ship status page", done: "false" },
      ]),
    });

    try {
      // Static HTML shell + React JS/CSS assets are accessible without auth under strict CSP
      const htmlRes = await fetch(`${server.url}/dashboard`);
      assert.equal(htmlRes.status, 200);
      assert.match(htmlRes.headers.get("content-type") ?? "", /text\/html/);
      assert.equal(htmlRes.headers.get("x-frame-options"), "DENY");
      assert.match(
        htmlRes.headers.get("content-security-policy") ?? "",
        /default-src 'none'; script-src 'self'; style-src 'self'/
      );
      const html = await htmlRes.text();
      assert.match(html, /electric-ts/);
      assert.match(html, /\/dashboard\/app\.js/);
      assert.match(html, /\/dashboard\/app\.css/);
      assert.doesNotMatch(html, /top-secret-token/);

      const cssRes = await fetch(`${server.url}/dashboard/app.css`);
      assert.equal(cssRes.status, 200);
      assert.match(cssRes.headers.get("content-type") ?? "", /text\/css/);
      const css = await cssRes.text();
      assert.match(css, /#1f69eb/);
      assert.match(css, /#040507/);

      const jsRes = await fetch(`${server.url}/dashboard/app.js`);
      assert.equal(jsRes.status, 200);
      assert.match(jsRes.headers.get("content-type") ?? "", /application\/javascript/);
      const js = await jsRes.text();
      assert.ok(js.length > 10_000);
      assert.doesNotMatch(js, /top-secret-token/);

      // API rejects missing or wrong secret
      const unauth = await fetch(`${server.url}/dashboard/api/stats`);
      assert.equal(unauth.status, 401);

      const wrong = await fetch(`${server.url}/dashboard/api/stats`, {
        headers: { authorization: "Bearer wrong-secret" },
      });
      assert.equal(wrong.status, 401);

      // Bearer auth succeeds
      const statsRes = await fetch(`${server.url}/dashboard/api/stats`, {
        headers: { authorization: "Bearer top-secret-token" },
      });
      assert.equal(statsRes.status, 200);
      const stats = (await statsRes.json()) as DashboardStats;
      assert.equal(stats.replication.enabled, false);
      assert.equal(stats.storage.kind, "memory");
      assert.equal(stats.shapes.total, 0);
      assert.equal(typeof stats.runtime.rssBytes, "number");
      assert.equal(typeof stats.runtime.pid, "number");

      // Query-param secret also succeeds
      const pgRes = await fetch(`${server.url}/dashboard/api/postgres?secret=top-secret-token`);
      assert.equal(pgRes.status, 200);
      const pgBody = (await pgRes.json()) as { enabled: boolean };
      assert.equal(pgBody.enabled, false);
    } finally {
      await server.stop();
    }
  });

  it("is disabled by default when no secret is set, and can be opted in or out explicitly", async () => {
    const serverOff = await startElectricServer({
      port: 0,
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const res = await fetch(`${serverOff.url}/dashboard`);
      assert.equal(res.status, 404);
    } finally {
      await serverOff.stop();
    }

    const serverExplicitOff = await startElectricServer({
      port: 0,
      secret: "s3cr3t",
      dashboard: false,
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const res = await fetch(`${serverExplicitOff.url}/dashboard`);
      assert.equal(res.status, 404);
    } finally {
      await serverExplicitOff.stop();
    }

    const serverLocalOn = await startElectricServer({
      port: 0,
      dashboard: true,
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const res = await fetch(`${serverLocalOn.url}/dashboard/api/stats`);
      assert.equal(res.status, 200);
    } finally {
      await serverLocalOn.stop();
    }
  });

  it("lists both shapes and live SQL queries, reports SQLite file sizes, compacts, and deletes with 409", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-dash-"));
    const sqlitePath = path.join(tmpDir, "shapes.sqlite");
    const server = await startElectricServer({
      port: 0,
      secret: "dash-secret",
      sqlitePath,
      snapshotProvider: makeFakeSnapshotProvider([
        { id: "1", title: "Alpha", done: "false" },
        { id: "2", title: "Beta", done: "true" },
      ]),
    });

    try {
      const authHeaders = { authorization: "Bearer dash-secret" };

      // Create a /v1/shape
      const shapeRes = await fetch(
        `${server.url}/v1/shape?table=public.items&offset=-1&secret=dash-secret`
      );
      assert.equal(shapeRes.status, 200);
      const shapeHandle = shapeRes.headers.get("electric-handle");
      assert.ok(shapeHandle);

      // Create a /v1/query live SQL query
      const queryRes = await fetch(`${server.url}/v1/query`, {
        method: "POST",
        headers: {
          ...authHeaders,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          sql: "SELECT id, title FROM public.items WHERE done = false",
          offset: "-1",
        }),
      });
      assert.equal(queryRes.status, 200);
      const queryHandle = queryRes.headers.get("electric-handle");
      assert.ok(queryHandle);

      // Apply an update so compaction has something to inspect
      server.shapeManager.applyTransaction({
        xid: 1,
        lsn: 200n,
        commitTimestampUs: BigInt(Date.now()) * 1000n,
        changes: [
          {
            kind: "update",
            relation: ITEMS_RELATION,
            oldRow: { id: "1", title: "Alpha", done: "false" },
            keyRow: { id: "1" },
            newRow: { id: "1", title: "Alpha v2", done: "false" },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      const statsRes = await fetch(`${server.url}/dashboard/api/stats`, {
        headers: authHeaders,
      });
      assert.equal(statsRes.status, 200);
      const stats = (await statsRes.json()) as DashboardStats;

      assert.equal(stats.storage.kind, "sqlite");
      assert.equal(stats.storage.path, sqlitePath);
      assert.ok((stats.storage.fileBytes ?? 0) > 0);
      assert.equal(stats.shapes.total, 2);

      const shapeRow = stats.shapes.rows.find((r) => r.handle === shapeHandle);
      const queryRow = stats.shapes.rows.find((r) => r.handle === queryHandle);
      assert.ok(shapeRow);
      assert.equal(shapeRow.kind, "shape");
      assert.equal(shapeRow.table, "public.items");
      assert.equal(shapeRow.status, "active");
      assert.equal(shapeRow.rowCount, 2);

      assert.ok(queryRow);
      assert.equal(queryRow.kind, "query");
      assert.match(queryRow.sql ?? "", /SELECT id, title FROM public\.items/i);
      assert.equal(queryRow.status, "active");

      // Compact shape via dashboard API
      const compactRes = await fetch(
        `${server.url}/dashboard/api/shapes/${encodeURIComponent(shapeHandle)}/compact`,
        { method: "POST", headers: authHeaders }
      );
      assert.equal(compactRes.status, 200);
      const compactBody = (await compactRes.json()) as {
        ok: boolean;
        removedEntries: number;
        remainingEntries: number;
      };
      assert.equal(compactBody.ok, true);
      assert.ok(compactBody.remainingEntries >= 1);

      // Delete shape via dashboard API -> existing handle returns 409 must-refetch
      const delRes = await fetch(
        `${server.url}/dashboard/api/shapes/${encodeURIComponent(shapeHandle)}`,
        { method: "DELETE", headers: authHeaders }
      );
      assert.equal(delRes.status, 200);

      const refetchRes = await fetch(
        `${server.url}/v1/shape?table=public.items&handle=${encodeURIComponent(shapeHandle)}&offset=0_0&secret=dash-secret`
      );
      assert.equal(refetchRes.status, 409);

      // Second delete returns 404
      const delAgain = await fetch(
        `${server.url}/dashboard/api/shapes/${encodeURIComponent(shapeHandle)}`,
        { method: "DELETE", headers: authHeaders }
      );
      assert.equal(delAgain.status, 404);
    } finally {
      await server.stop();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
