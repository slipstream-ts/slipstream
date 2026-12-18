import { describe, it } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import net from "node:net";
import { spawnSync } from "node:child_process";
import { parseDashboardSwitch } from "../src/cli.ts";
import { defineAuth, normalizeElectricAuth, startElectricServer, type DashboardStats, type SlipstreamEvent } from "../src/index.ts";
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

function rawRequest(port: number, payload: string): Promise<{ status: number; body: string }> {
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, "127.0.0.1", () => socket.write(payload));
    let data = "";
    socket.setEncoding("utf8");
    socket.on("data", (chunk) => (data += chunk));
    socket.on("error", reject);
    socket.on("close", () => {
      const status = Number(/^HTTP\/1\.1 (\d{3})/.exec(data)?.[1] ?? 0);
      resolve({ status, body: data.slice(data.indexOf("\r\n\r\n") + 4) });
    });
  });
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
      assert.match(html, /Slipstream/);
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

    // Turned on with no secret (a policy-file deployment): the API stays closed (issue 298).
    const serverNoSecret = await startElectricServer({
      port: 0,
      dashboard: true,
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const page = await fetch(`${serverNoSecret.url}/dashboard`);
      assert.equal(page.status, 200);
      await page.arrayBuffer();
      for (const [method, route] of [
        ["GET", "stats"],
        ["GET", "postgres?refresh=1"],
        ["POST", "shapes/lq-anything/compact"],
        ["DELETE", "shapes/lq-anything"],
      ] as const) {
        const res = await fetch(`${serverNoSecret.url}/dashboard/api/${route}`, { method });
        assert.equal(res.status, 401, `${method} ${route}`);
        const body = (await res.json()) as { error: string };
        assert.match(body.error, /ELECTRIC_DASHBOARD_SECRET/);
      }
      // An empty bearer or ?secret= must not match the missing secret.
      const empty = await fetch(`${serverNoSecret.url}/dashboard/api/stats?secret=`, {
        headers: { authorization: "Bearer " },
      });
      assert.equal(empty.status, 401);
    } finally {
      await serverNoSecret.stop();
    }

    // Local development can open it explicitly.
    const serverLocalOn = await startElectricServer({
      port: 0,
      dashboard: { allowUnauthenticated: true },
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const res = await fetch(`${serverLocalOn.url}/dashboard/api/stats`);
      assert.equal(res.status, 200);
    } finally {
      await serverLocalOn.stop();
    }
  });


  it("uses defineAuth's dashboard password separately from the API secret", async () => {
    const server = await startElectricServer({
      port: 0, secret: "api-only",
      auth: defineAuth({ dashboardPassword: "operator-only" }),
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const request = async (route: string, password: string) => {
        const res = await fetch(server.url + route, { headers: { authorization: "Bearer " + password } });
        await res.arrayBuffer();
        return res.status;
      };
      assert.equal(await request("/dashboard/api/stats", "operator-only"), 200);
      assert.equal(await request("/dashboard/api/stats", "api-only"), 401);
      for (const route of ["/v1/shape?table=items&offset=-1", "/v1/query?sql=SELECT%20id%20FROM%20items&offset=-1"]) {
        assert.equal(await request(route, "operator-only"), 401);
        assert.equal(await request(route, "api-only"), 200);
      }
    } finally {
      await server.stop();
    }
  });

  it("sends pressure transitions and recovery once, independently of hook failures", async () => {
    const events: Extract<SlipstreamEvent, { type: "memory_pressure" | "disk_pressure" }>[] = [];
    const server = await startElectricServer({
      port: 0,
      auth: defineAuth({
        tables: { items: { public: true } },
        dashboardPassword: "private-dashboard",
        onEvent(event) {
          if (event.type !== "memory_pressure" && event.type !== "disk_pressure") return;
          events.push(event);
          if (events.length === 1) throw new Error("hook threw");
          if (events.length === 2) return Promise.reject(new Error("hook rejected"));
        },
      }),
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const res = await fetch(server.url + "/dashboard/api/stats", {
        headers: { authorization: "Bearer private-dashboard" },
      });
      assert.equal(res.status, 200);
      await res.arrayBuffer();
      const manager = server.liveQueryManager;
      manager["checkPressure"]({ level: "high", source: "cgroup", availableMemoryBytes: 12345 }, "normal");
      manager["checkPressure"]("high", "normal");
      manager["checkPressure"]("critical", "critical");
      manager["checkPressure"]("high", "critical");
      manager["checkPressure"]("normal", "normal");
      assert.equal(events.length, 0);
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.deepEqual(events.map(e => [e.type, e.previousLevel, e.level]), [
        ["memory_pressure", "normal", "high"],
        ["memory_pressure", "high", "critical"],
        ["disk_pressure", "normal", "critical"],
        ["memory_pressure", "critical", "normal"],
        ["disk_pressure", "critical", "normal"],
      ]);
      assert.equal(events[0]!.memorySource, "cgroup");
      assert.equal(events[0]!.availableMemoryBytes, 12345);
      assert.ok(events[0]!.rssBytes > 0);
      assert.equal(events[0]!.queryCount, 0);
      assert.ok(!JSON.stringify(events).includes("private-dashboard"));
    } finally {
      await server.stop();
    }
  });

  it("bounds pending hooks without waiting for them to settle", async () => {
    let calls = 0;
    let release!: () => void;
    const blocked = new Promise<void>((resolve) => { release = resolve; });
    const server = await startElectricServer({
      port: 0, secret: "api-only",
      auth: defineAuth({ onEvent() { calls++; return blocked; } }),
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const manager = server.liveQueryManager;
      for (let i = 0; i < 20; i++) manager["checkPressure"](i % 2 ? "normal" : "high", "normal");
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(calls, 8);
      const res = await fetch(server.url + "/v1/health");
      await res.text();
      assert.equal(res.status, 200);
      release();
      await blocked;
      manager["checkPressure"]("high", "normal");
      await new Promise<void>((resolve) => setImmediate(resolve));
      assert.equal(calls, 9);
    } finally {
      release();
      await server.stop();
    }
  });

  it("allows explicitly open development sync while protecting the dashboard", async () => {
    const server = await startElectricServer({
      port: 0,
      allowUnauthenticatedSync: true,
      dashboard: { allowUnauthenticated: true },
      auth: defineAuth({ dashboardPassword: "dev-dashboard", onEvent() {} }),
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const shape = await fetch(server.url + "/v1/shape?table=items&offset=-1");
      assert.equal(shape.status, 200);
      await shape.arrayBuffer();
      const dashboard = server.url + "/dashboard/api/stats";
      assert.equal((await fetch(dashboard)).status, 401);
      const res = await fetch(dashboard, { headers: { authorization: "Bearer dev-dashboard" } });
      assert.equal(res.status, 200);
      await res.arrayBuffer();
    } finally {
      await server.stop();
    }
  });

  it("rejects invalid options and requires independent sync authorization", async () => {
    assert.throws(() => normalizeElectricAuth({ tables: {}, dashboardPassword: "  " }), /dashboardPassword/);
    assert.throws(() => normalizeElectricAuth({ onEvent: 1 as never }), /onEvent/);
    await assert.rejects(startElectricServer({
      auth: defineAuth({ onEvent: () => {} }),
      snapshotProvider: makeFakeSnapshotProvider([]),
    }), /do not authorize sync/);
  });

  it("uses a separate dashboard secret when one is given", async () => {
    const server = await startElectricServer({
      port: 0,
      secret: "shape-secret",
      dashboard: { secret: "dash-only-secret", allowUnauthenticated: true },
      auth: defineAuth({ dashboardPassword: "from-auth" }),
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const none = await fetch(`${server.url}/dashboard/api/stats`);
      assert.equal(none.status, 401, "allowUnauthenticated is ignored when a secret is set");
      const shapeSecret = await fetch(`${server.url}/dashboard/api/stats`, {
        headers: { authorization: "Bearer shape-secret" },
      });
      assert.equal(shapeSecret.status, 401);
      const overridden = await fetch(`${server.url}/dashboard/api/stats`, {
        headers: { authorization: "Bearer from-auth" },
      });
      assert.equal(overridden.status, 401);
      const dashSecret = await fetch(`${server.url}/dashboard/api/stats`, {
        headers: { authorization: "Bearer dash-only-secret" },
      });
      assert.equal(dashSecret.status, 200);
    } finally {
      await server.stop();
    }
  });

  it("answers 400/405, not 500, for a malformed Host, TRACE or a bad handle on dashboard paths", async () => {
    const server = await startElectricServer({
      port: 0,
      secret: "s3cr3t",
      snapshotProvider: makeFakeSnapshotProvider([]),
    });
    try {
      const port = Number(new URL(server.url).port);
      const cases: Array<[string, string, number]> = [
        ["GET", "/dashboard", 400],
        ["GET", "/dashboard/api/stats", 400],
      ];
      for (const host of ["[", "a b"]) {
        for (const [method, target, want] of cases) {
          const { status, body } = await rawRequest(port, `${method} ${target} HTTP/1.1\r\nHost: ${host}\r\nConnection: close\r\n\r\n`);
          assert.equal(status, want, `${method} ${target} Host: ${host}`);
          assert.doesNotMatch(body, /Failed to parse URL/);
        }
      }
      for (const target of ["/dashboard", "/dashboard/api/stats", "/dashboard/app.js"]) {
        const { status, body } = await rawRequest(port, `TRACE ${target} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n`);
        assert.equal(status, 405, `TRACE ${target}`);
        assert.doesNotMatch(body, /unsupported/);
      }
      const bad = await fetch(`${server.url}/dashboard/api/shapes/%E0%A4%A`, {
        method: "DELETE",
        headers: { authorization: "Bearer s3cr3t" },
      });
      assert.equal(bad.status, 400);
      const badBody = (await bad.json()) as { error: string };
      assert.doesNotMatch(badBody.error, /URI malformed/);
    } finally {
      await server.stop();
    }
  });

  it("parses ELECTRIC_DASHBOARD as on/off and refuses anything else", () => {
    for (const v of ["true", "1", "yes", "on", " ON "]) assert.equal(parseDashboardSwitch(v), true, v);
    for (const v of ["false", "0", "no", "off", "Off"]) assert.equal(parseDashboardSwitch(v), false, v);
    for (const v of [undefined, "", "  "]) assert.equal(parseDashboardSwitch(v), undefined);
    for (const v of ["disabled", "enable", "of", "2"]) {
      assert.throws(() => parseDashboardSwitch(v), /Invalid ELECTRIC_DASHBOARD/, v);
    }
  });

  it("CLI exits with an error for an unrecognised ELECTRIC_DASHBOARD value", () => {
    const result = spawnSync(process.execPath, [path.join(import.meta.dirname, "../src/cli.ts")], {
      env: {
        ...process.env,
        DATABASE_URL: "postgres://nobody@127.0.0.1:1/none",
        ELECTRIC_SECRET: "s3cr3t",
        ELECTRIC_DASHBOARD: "disabled",
        ELECTRIC_AUTH: "",
      },
      cwd: os.tmpdir(),
      encoding: "utf8",
      timeout: 30_000,
    });
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /Invalid ELECTRIC_DASHBOARD value "disabled"/);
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
