/**
 * Round 2 Adversarial Security & Vulnerability Audit Suite
 * (GitHub #178 | Linear MISC-226)
 *
 * Covers vulnerabilities identified and patched in Round 2:
 *   1. CRITICAL: `/v1/shape` & `buildOrderedParamList` sparse `$N` index OOM/CPU freeze DoS
 *   2. HIGH: `/v1/query` `tablePolicies` `Object.prototype` allowlist bypass (`"constructor"`, `"toString"`, etc.)
 *   3. HIGH: `/v1/query` dangerous Postgres system/I/O/side-effect/RLS-bypass functions & session SQLValueFunctions
 *   4. HIGH: `/v1/query` bearer-only `secret` shared-cache bypass (`cache: "public"` override parity with #76)
 *   5. MEDIUM-HIGH: Streaming byte-bounded Web `Request` body reads (`413`) on `POST /v1/shape` & `POST /v1/query`
 *   6. MEDIUM: `/v1/shape` dot-syntax `params.*`, `subset__params`, and `POST` prototype-key / non-finite limit hardening
 *   7. MEDIUM: HTTP/2 (`h2c` / `h2`) explicit session & header-list DoS bounds (`maxConcurrentStreams`, `maxHeaderListSize`)
 */

import assert from "node:assert/strict";
import http2 from "node:http2";
import { describe, it } from "node:test";
import {
  createElectricHttpHandler,
  createLiveQueryHttpHandler,
  LiveQueryManager,
  SqliteShapeLogStore,
  startElectricServer,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";
import { applyLiveQueryAuthTransform } from "../src/live/http-handler.ts";
import {
  ensurePgParserLoaded,
  LiveSqlValidationError,
  parseLiveSelectSync,
} from "../src/live/pg-ast.ts";
import { buildOrderedParamList, MAX_ORDERED_PARAMS } from "../src/pg/wire.ts";

const itemsRel: RelationInfo = {
  oid: 9201,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const constructorRel: RelationInfo = {
  oid: 9202,
  schema: "public",
  table: "constructor",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "secret", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

function createFixture() {
  const rows: RowData[] = [
    { id: 1, org_id: 10, title: "Alpha" },
    { id: 2, org_id: 20, title: "Beta" },
  ];
  const secretRows: RowData[] = [{ id: 1, secret: "should-never-leak" }];

  const snapshotProvider: SnapshotProvider = {
    getRelationInfo: async (_schema, table) => {
      if (table === "items") return itemsRel;
      if (table === "constructor") return constructorRel;
      return null;
    },
    queryTableSnapshot: async (def) => {
      if (def.table === "items") {
        return { relation: itemsRel, lsn: 100n, rows: rows.map((r) => ({ ...r })) };
      }
      if (def.table === "constructor") {
        return {
          relation: constructorRel,
          lsn: 100n,
          rows: secretRows.map((r) => ({ ...r })),
        };
      }
      throw new Error(`Relation "${def.schema}.${def.table}" does not exist`);
    },
  };

  return { snapshotProvider };
}

describe("Round 2 Security & Vulnerability Audit (#178 / MISC-226)", () => {
  it("1. blocks sparse $N index OOM/CPU freeze DoS in buildOrderedParamList and across /v1/shape", async () => {
    assert.throws(
      () => buildOrderedParamList({ "500000000": "1" }, "id = $500000000"),
      (err: unknown) => err instanceof RangeError && err.message.includes(String(MAX_ORDERED_PARAMS))
    );
    assert.throws(
      () => buildOrderedParamList({ "$500000000": "1" }),
      (err: unknown) => err instanceof RangeError
    );
    assert.throws(
      () => buildOrderedParamList(undefined, "id = $500000000"),
      (err: unknown) => err instanceof RangeError
    );
    assert.deepEqual(buildOrderedParamList({ "1": "a", "2": "b" }, "a = $1 AND b = $2"), [
      "a",
      "b",
    ]);

    const { snapshotProvider } = createFixture();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      store: new SqliteShapeLogStore(":memory:"),
      managePublications: false,
    });

    try {
      const attackUrls = [
        `${server.url}/v1/shape?table=items&offset=-1&where=id%3D%24500000000&params[500000000]=1`,
        `${server.url}/v1/shape?table=items&offset=-1&where=id%3D%24500000000&params.500000000=1`,
        `${server.url}/v1/shape?table=items&offset=-1&where=id%3D%24500000000`,
        `${server.url}/v1/shape?table=items&offset=-1&subset__where=id%3D%24500000000&subset__params[500000000]=1`,
        `${server.url}/v1/shape?table=items&offset=-1&subset__where=id%3D%24500000000&subset__params.500000000=1`,
      ];

      for (const attackUrl of attackUrls) {
        const start = performance.now();
        const res = await fetch(attackUrl);
        const elapsedMs = performance.now() - start;
        assert.equal(res.status, 400, `expected 400 for ${attackUrl}, got ${res.status}`);
        assert.ok(elapsedMs < 500, `attack request took ${elapsedMs.toFixed(1)}ms`);
        await res.text();
      }

      // POST /v1/shape sparse params and subset.params
      for (const payload of [
        { table: "items", where: "id = $500000000", params: { "500000000": "1" } },
        {
          table: "items",
          subset: { where: "id = $500000000", params: { "500000000": "1" } },
        },
      ]) {
        const start = performance.now();
        const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(payload),
        });
        const elapsedMs = performance.now() - start;
        assert.equal(res.status, 400);
        assert.ok(elapsedMs < 500, `POST attack took ${elapsedMs.toFixed(1)}ms`);
        await res.text();
      }
    } finally {
      await server.stop();
    }
  });

  it("2. prevents Object.prototype allowlist bypass in /v1/query tablePolicies", async () => {
    await ensurePgParserLoaded();

    const prototypeQueries = [
      'SELECT * FROM "constructor"',
      'SELECT * FROM "toString"',
      'SELECT * FROM "valueOf"',
      'SELECT * FROM "hasOwnProperty"',
      'SELECT * FROM "__proto__"',
      'SELECT * FROM public."constructor"',
      'SELECT * FROM items JOIN "constructor" ON items.id = "constructor".id',
    ];

    for (const q of prototypeQueries) {
      assert.throws(
        () =>
          applyLiveQueryAuthTransform(q, [], {
            tablePolicies: {
              items: { where: "org_id = 10" },
            },
          }),
        (err: unknown) =>
          err instanceof LiveSqlValidationError &&
          /not permitted by tablePolicies/i.test(err.message),
        `expected tablePolicies to reject: ${q}`
      );
    }

    // End-to-end HTTP check against a live table literally named "constructor"
    const { snapshotProvider } = createFixture();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      store: new SqliteShapeLogStore(":memory:"),
      managePublications: false,
      authorizeQuery: () => ({
        tablePolicies: {
          items: { where: "org_id = 10" },
        },
      }),
    });

    try {
      const res = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent('SELECT * FROM "constructor"')}&offset=-1`
      );
      assert.equal(res.status, 400);
      const body = await res.text();
      assert.match(body, /not permitted by tablePolicies/i);
      assert.ok(!body.includes("should-never-leak"));

      // Legitimate allowed table still works and remains RLS-scoped
      const okRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id, org_id FROM items")}&offset=-1`
      );
      assert.equal(okRes.status, 200);
      const okBody = (await okRes.json()) as Array<{ value?: { org_id?: string | number } }>;
      const dataRows = okBody.filter((m) => m.value);
      assert.equal(dataRows.length, 1);
      assert.equal(String(dataRows[0]!.value!.org_id), "10");
    } finally {
      await server.stop();
    }
  });

  it("3. blocks dangerous Postgres system, I/O, RLS-bypass, side-effect, and session functions in /v1/query", async () => {
    await ensurePgParserLoaded();

    const forbiddenQueries = [
      // Sleep / DoS variants
      "SELECT pg_sleep_for('1 second') FROM items",
      "SELECT pg_sleep_until('2030-01-01'::timestamptz) FROM items",
      // Dynamic SQL / RLS bypass
      "SELECT query_to_xml('SELECT * FROM secrets', true, false, '') FROM items",
      "SELECT table_to_xml('secrets', true, false, '') FROM items",
      "SELECT database_to_xml(true, false, '') FROM items",
      "SELECT dblink('dbname=postgres', 'SELECT 1') FROM items",
      "SELECT dblink_exec('dbname=postgres', 'SELECT 1') FROM items",
      // Filesystem & large-object I/O (including schema-qualified and FROM RangeFunction)
      "SELECT pg_read_file('/etc/passwd') FROM items",
      "SELECT pg_catalog.pg_read_binary_file('/etc/passwd') FROM items",
      "SELECT pg_ls_dir('.') FROM items",
      "SELECT pg_stat_file('/etc/passwd') FROM items",
      "SELECT * FROM pg_read_file('/etc/passwd')",
      "SELECT * FROM pg_ls_dir('.')",
      "SELECT lo_import('/etc/passwd') FROM items",
      "SELECT lo_export(1, '/tmp/out') FROM items",
      "SELECT lo_get(1) FROM items",
      // Side-effects, config, replication slots, locks, notifications
      "SELECT set_config('search_path', 'pg_catalog', false) FROM items",
      "SELECT current_setting('is_superuser') FROM items",
      "SELECT pg_terminate_backend(1) FROM items",
      "SELECT pg_cancel_backend(1) FROM items",
      "SELECT pg_drop_replication_slot('electric_slot') FROM items",
      "SELECT pg_create_logical_replication_slot('x', 'pgoutput') FROM items",
      "SELECT pg_advisory_lock(1) FROM items",
      "SELECT pg_notify('ch', 'msg') FROM items",
      // Server / session fingerprinting
      "SELECT version() FROM items",
      "SELECT inet_server_addr() FROM items",
      "SELECT pg_backend_pid() FROM items",
      // Session SQLValueFunctions
      "SELECT CURRENT_USER FROM items",
      "SELECT SESSION_USER FROM items",
      "SELECT USER FROM items",
      "SELECT CURRENT_ROLE FROM items",
      "SELECT CURRENT_CATALOG FROM items",
      "SELECT CURRENT_SCHEMA FROM items",
    ];

    for (const q of forbiddenQueries) {
      assert.throws(
        () => parseLiveSelectSync(q),
        (err: unknown) => err instanceof LiveSqlValidationError,
        `expected parseLiveSelectSync to reject: ${q}`
      );
    }

    // Legitimate pure deterministic SQL functions remain allowed
    for (const allowed of [
      "SELECT id, lower(title), coalesce(title, 'none') FROM items",
      "SELECT org_id, count(*), sum(id) FROM items GROUP BY org_id",
      "SELECT id FROM items WHERE title ILIKE 'a%'",
    ]) {
      assert.doesNotThrow(() => parseLiveSelectSync(allowed), `should allow: ${allowed}`);
    }

    // Verify HTTP 400 on /v1/query
    const { snapshotProvider } = createFixture();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      store: new SqliteShapeLogStore(":memory:"),
      managePublications: false,
    });
    try {
      for (const q of [
        "SELECT pg_read_file('/etc/passwd') FROM items",
        "SELECT query_to_xml('SELECT 1', true, false, '') FROM items",
        "SELECT CURRENT_USER FROM items",
      ]) {
        const res = await fetch(
          `${server.url}/v1/query?sql=${encodeURIComponent(q)}&offset=-1`
        );
        assert.equal(res.status, 400, `expected 400 for ${q}`);
        await res.text();
      }
    } finally {
      await server.stop();
    }
  });

  it("4. hardens /v1/shape dot-syntax params.*, subset__params, and POST prototype keys", async () => {
    const { snapshotProvider } = createFixture();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      store: new SqliteShapeLogStore(":memory:"),
      managePublications: false,
    });

    try {
      const badUrls = [
        `${server.url}/v1/shape?table=items&offset=-1&params.__proto__=polluted`,
        `${server.url}/v1/shape?table=items&offset=-1&params.constructor=polluted`,
        `${server.url}/v1/shape?table=items&offset=-1&params.prototype=polluted`,
        `${server.url}/v1/shape?table=items&offset=-1&subset__params[__proto__]=polluted`,
        `${server.url}/v1/shape?table=items&offset=-1&subset__params.__proto__=polluted`,
        `${server.url}/v1/shape?table=items&offset=-1&subset__params.constructor=polluted`,
        `${server.url}/v1/shape?table=items&offset=-1&subset__params=${encodeURIComponent('{"__proto__":{"polluted":true}}')}`,
      ];

      for (const u of badUrls) {
        const res = await fetch(u);
        assert.equal(res.status, 400, `expected 400 for ${u}, got ${res.status}`);
        await res.text();
      }

      const badBodies = [
        '{"table":"items","params":{"__proto__":{"polluted":true}}}',
        '{"table":"items","params":{"constructor":"x"}}',
        '{"table":"items","subset":{"params":{"__proto__":{"polluted":true}}}}',
        '{"table":"items","subset":{"params":{"prototype":"x"}}}',
      ];
      for (const rawJson of badBodies) {
        const res = await fetch(`${server.url}/v1/shape?table=items&offset=-1`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: rawJson,
        });
        assert.equal(res.status, 400, `expected 400 for body ${rawJson}`);
        await res.text();
      }

      assert.equal(({} as Record<string, unknown>).polluted, undefined);
    } finally {
      await server.stop();
    }
  });

  it("5. advertises bounded HTTP/2 DoS settings on h2c servers", async () => {
    const { snapshotProvider } = createFixture();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      http2: true,
      snapshotProvider,
      store: new SqliteShapeLogStore(":memory:"),
      managePublications: false,
    });

    try {
      const remoteSettings = await new Promise<http2.Settings>((resolve, reject) => {
        const client = http2.connect(server.url);
        const timer = setTimeout(() => {
          client.close();
          reject(new Error("Timed out waiting for HTTP/2 remoteSettings"));
        }, 5_000);
        client.on("error", (err) => {
          clearTimeout(timer);
          reject(err);
        });
        client.on("remoteSettings", (settings) => {
          clearTimeout(timer);
          client.close();
          resolve(settings);
        });
      });

      assert.ok(
        typeof remoteSettings.maxConcurrentStreams === "number" &&
          remoteSettings.maxConcurrentStreams > 0 &&
          remoteSettings.maxConcurrentStreams <= 256,
        `expected maxConcurrentStreams <= 256, got ${remoteSettings.maxConcurrentStreams}`
      );
      assert.ok(
        typeof remoteSettings.maxHeaderListSize === "number" &&
          remoteSettings.maxHeaderListSize > 0 &&
          remoteSettings.maxHeaderListSize <= 65_536,
        `expected maxHeaderListSize <= 65536, got ${remoteSettings.maxHeaderListSize}`
      );
    } finally {
      await server.stop();
    }
  });

  it("6. keeps bearer-authorized /v1/query responses private even if auth hook requests cache: 'public'", async () => {
    const { snapshotProvider } = createFixture();
    const server = await startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      secret: "top-secret-r2",
      snapshotProvider,
      store: new SqliteShapeLogStore(":memory:"),
      managePublications: false,
      authorizeQuery: () => ({ cache: "public" }),
    });

    try {
      // Secret ONLY in Authorization header -> MUST stay private (never shared CDN public)
      const bearerRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM items")}&offset=-1`,
        { headers: { authorization: "Bearer top-secret-r2" } }
      );
      assert.equal(bearerRes.status, 200);
      const bearerCC = (bearerRes.headers.get("cache-control") ?? "").toLowerCase();
      assert.ok(
        !bearerCC.includes("public"),
        `bearer-only /v1/query response must not be public, got cache-control: ${bearerCC}`
      );
      assert.match(bearerRes.headers.get("vary") ?? "", /authorization/i);
      await bearerRes.text();

      // Secret in URL -> cache: "public" is permitted
      const urlSecretRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent("SELECT id FROM items")}&offset=-1&secret=top-secret-r2`
      );
      assert.equal(urlSecretRes.status, 200);
      const urlCC = (urlSecretRes.headers.get("cache-control") ?? "").toLowerCase();
      assert.match(urlCC, /\bpublic\b/);
      await urlSecretRes.text();
    } finally {
      await server.stop();
    }
  });

  it("7. aborts oversized streaming POST bodies on both Web handlers before buffering in RAM", async () => {
    const { snapshotProvider } = createFixture();
    const store = new SqliteShapeLogStore(":memory:");
    const lqm = new LiveQueryManager({ store, snapshotProvider });
    const shapeHandler = createElectricHttpHandler({ liveQueryManager: lqm });
    const queryHandler = createLiveQueryHttpHandler({ liveQueryManager: lqm });

    const makeStreamingOversizedBody = () => {
      let chunksPulled = 0;
      const chunk = new Uint8Array(64 * 1024).fill(0x61); // 64 KiB 'a'
      const totalChunks = 320; // 20 MiB if fully buffered
      const stream = new ReadableStream<Uint8Array>({
        pull(controller) {
          if (chunksPulled >= totalChunks) {
            controller.close();
            return;
          }
          chunksPulled++;
          controller.enqueue(chunk);
        },
      });
      return { stream, getChunksPulled: () => chunksPulled };
    };

    try {
      const shapeStream = makeStreamingOversizedBody();
      const shapeReq = new Request("http://127.0.0.1/v1/shape?table=items&offset=-1", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: shapeStream.stream,
        // @ts-expect-error Node fetch RequestInit supports duplex
        duplex: "half",
      });
      const shapeRes = await shapeHandler(shapeReq);
      assert.equal(shapeRes.status, 413);
      assert.ok(
        shapeStream.getChunksPulled() <= 20,
        `expected /v1/shape to abort stream near 1 MiB, pulled ${shapeStream.getChunksPulled()} chunks`
      );

      const queryStream = makeStreamingOversizedBody();
      const queryReq = new Request("http://127.0.0.1/v1/query?offset=-1", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: queryStream.stream,
        // @ts-expect-error Node fetch RequestInit supports duplex
        duplex: "half",
      });
      const queryRes = await queryHandler(queryReq);
      assert.equal(queryRes.status, 413);
      assert.ok(
        queryStream.getChunksPulled() <= 20,
        `expected /v1/query to abort stream near 1 MiB, pulled ${queryStream.getChunksPulled()} chunks`
      );
    } finally {
      lqm.close();
      store.close();
    }
  });
});
