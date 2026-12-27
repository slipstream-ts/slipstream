/**
 * Low-RAM Live SQL Architecture Verification Suite:
 * 1. Tier 1 — Stateless `O(1)`-RAM linear single-table fast-path (`executionMode === "stateless"`)
 * 2. Tier 2 — Sound relational `WHERE` / outer-join `ON` pushdown into Postgres snapshots & WAL gates
 *    (including anti-join `WHERE b.id IS NULL` and self-join / same-table subquery soundness guards)
 * 3. Tier 3 — Disk `SqliteIvmStateStore` operator B-trees & **zero-resnapshot instant server restarts**
 * 4. Tier 4 — Idle query hibernation (`idleQueryTtlMs` & `maxActiveQueries` LRU) with zero-`409` wake
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import {
  CHUNK_LAST_OFFSET_HEADER,
  LiveQueryManager,
  LiveQueryStream,
  SHAPE_HANDLE_HEADER,
  SqliteShapeLogStore,
  startServer,
  type CommittedTransaction,
  type RelationInfo,
  type RowData,
  type ShapeDefinition,
  type SnapshotProvider,
} from "../src/index.ts";

const postsRel: RelationInfo = {
  oid: 8101,
  schema: "public",
  table: "posts",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    { name: "views", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

const commentsRel: RelationInfo = {
  oid: 8102,
  schema: "public",
  table: "comments",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "post_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "approved", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
    { name: "points", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

describe("Low-RAM Live SQL Architecture (Stateless Fast-Path, Pushdown, SQLite DBSP & Hibernation)", () => {
  it("runs single-table PK-preserving queries in stateless O(1)-RAM mode with streaming snapshots & atomic intra-tx coalescing", async () => {
    const observedDefs: ShapeDefinition[] = [];
    const baseRows: RowData[] = [
      { id: 1, org_id: 10, title: "Hello", views: 5 },
      { id: 2, org_id: 20, title: "Other Org", views: 50 },
      { id: 3, org_id: 10, title: "Low Views", views: 1 },
      { id: 4, org_id: 10, title: "Popular", views: 100 },
    ];

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_schema, table) {
        return table === "posts" ? postsRel : null;
      },
      async queryTableSnapshot(def) {
        observedDefs.push(def);
        return { relation: postsRel, lsn: 10n, rows: baseRows };
      },
      async queryTableSnapshotStream(def, onRowsBatch) {
        observedDefs.push(def);
        const meta = { relation: postsRel, lsn: 10n };
        // Stream in small 2-row portal batches
        await onRowsBatch(baseRows.slice(0, 2), meta);
        await onRowsBatch(baseRows.slice(2, 4), meta);
        return meta;
      },
    };

    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({
      store,
      snapshotProvider,
      snapshotBatchSize: 2,
    });

    try {
      const { instance } = await manager.getOrCreateQuery({
        sql: `
          SELECT p.id, upper(p.title) AS shout, p.views * 2 AS score
          FROM posts p
          WHERE p.org_id = $1 AND p.views >= $2
        `,
        params: [10, 5],
      });

      // 1. Confirmed stateless O(1)-RAM execution mode
      assert.equal(instance.getExecutionMode(), "stateless");

      // 2. Confirmed WHERE predicate was pushed down to `queryTableSnapshotStream`
      assert.equal(observedDefs.length, 1);
      assert.equal(
        observedDefs[0]!.where,
        '("org_id" = $1) AND ("views" >= $2)'
      );
      assert.deepEqual(observedDefs[0]!.params, { "1": 10, "2": 5 });

      // 3. Zero DBSP scratch rows written to `SqliteIvmStateStore`
      const ivmStore = manager.getIvmStore();
      assert.deepEqual(ivmStore.getPositiveOutputs(instance.handle), []);
      assert.equal(
        ivmStore.getBaseRow(instance.handle, "public.posts", "PK|D:1"),
        null
      );

      assert.deepEqual(instance.getCurrentOrderedRows(), [
        { id: 1, shout: "HELLO", score: 10 },
        { id: 4, shout: "POPULAR", score: 200 },
      ]);

      // 4. Multi-op atomic WAL transaction:
      // - id=5 inserted then updated in same tx -> coalesces to 1 insert with updated values
      // - id=6 inserted then deleted in same tx -> cancels out completely
      // - id=3 updated from views=1 -> views=25 -> enters filter (insert)
      // - id=1 updated from views=5 -> views=2  -> exits filter (delete)
      // - id=4 updated with unchanged TOAST `title` -> preserves `POPULAR`!
      const tx1: CommittedTransaction = {
        xid: 11,
        lsn: 20n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "insert",
            relation: postsRel,
            newRow: { id: 5, org_id: 10, title: "draft", views: 10 },
          },
          {
            kind: "update",
            relation: postsRel,
            oldRow: { id: 5, org_id: 10, title: "draft", views: 10 },
            keyRow: null,
            newRow: { id: 5, org_id: 10, title: "final", views: 15 },
            unchangedToastColumns: new Set(),
          },
          {
            kind: "insert",
            relation: postsRel,
            newRow: { id: 6, org_id: 10, title: "ephemeral", views: 10 },
          },
          {
            kind: "delete",
            relation: postsRel,
            oldRow: null,
            keyRow: { id: 6 },
          },
          {
            kind: "update",
            relation: postsRel,
            oldRow: { id: 3, org_id: 10, title: "Low Views", views: 1 },
            keyRow: null,
            newRow: { id: 3, org_id: 10, title: "Now Hot", views: 25 },
            unchangedToastColumns: new Set(),
          },
          {
            kind: "update",
            relation: postsRel,
            oldRow: { id: 1, org_id: 10, title: "Hello", views: 5 },
            keyRow: null,
            newRow: { id: 1, org_id: 10, title: "Hello", views: 2 },
            unchangedToastColumns: new Set(),
          },
          {
            kind: "update",
            relation: postsRel,
            oldRow: { id: 4, org_id: 10, title: "Popular", views: 100 },
            keyRow: null,
            newRow: { id: 4, org_id: 10, views: 150 },
            unchangedToastColumns: new Set(["title"]),
          },
        ],
      };

      await manager.applyTransaction(tx1);

      const rowsAfterTx1 = instance
        .getCurrentOrderedRows()
        .sort((a, b) => Number(a.id) - Number(b.id));
      assert.deepEqual(rowsAfterTx1, [
        { id: 3, shout: "NOW HOT", score: 50 },
        { id: 4, shout: "POPULAR", score: 300 },
        { id: 5, shout: "FINAL", score: 30 },
      ]);

      // 5. TRUNCATE retracts all stateless output rows cleanly
      await manager.applyTransaction({
        xid: 12,
        lsn: 30n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "truncate",
            relations: [postsRel],
            cascade: false,
            restartIdentity: false,
          },
        ],
      });
      assert.deepEqual(instance.getCurrentOrderedRows(), []);
    } finally {
      manager.close();
    }
  });

  it("pushes outer-join WHERE & ON predicates soundly while guarding LEFT JOIN anti-joins and self-joins", async () => {
    const snapshotCalls = new Map<string, ShapeDefinition>();

    const postsData: RowData[] = [
      { id: 1, org_id: 10, title: "P1", views: 10 },
      { id: 2, org_id: 10, title: "P2-no-comments", views: 20 },
      { id: 3, org_id: 99, title: "OtherOrg", views: 30 },
    ];
    const commentsData: RowData[] = [
      { id: 101, post_id: 1, approved: true, points: 5 },
      { id: 102, post_id: 1, approved: false, points: 99 },
      { id: 103, post_id: 2, approved: false, points: 50 },
      { id: 104, post_id: 3, approved: true, points: 10 },
    ];

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_schema, table) {
        if (table === "posts") return postsRel;
        if (table === "comments") return commentsRel;
        return null;
      },
      async queryTableSnapshot(def) {
        snapshotCalls.set(`${def.schema}.${def.table}`, def);
        if (def.table === "posts") {
          return { relation: postsRel, lsn: 50n, rows: postsData };
        }
        return { relation: commentsRel, lsn: 50n, rows: commentsData };
      },
    };

    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider,
    });

    try {
      // Case A: `LEFT JOIN` with `WHERE p.org_id = $1` AND `ON c.approved = true`
      // Both `p.org_id = $1` (preserved side) and `c.approved = true` (nullable side ON conjunct) push down!
      snapshotCalls.clear();
      const qJoin = await manager.getOrCreateQuery({
        sql: `
          SELECT p.id, COUNT(c.id) AS approved_cnt, COALESCE(SUM(c.points), 0) AS pts
          FROM posts p
          LEFT JOIN comments c ON c.post_id = p.id AND c.approved = true
          WHERE p.org_id = $1
          GROUP BY p.id
          ORDER BY p.id ASC
        `,
        params: [10],
      });

      assert.equal(
        snapshotCalls.get("public.posts")?.where,
        '("org_id" = $1)'
      );
      assert.deepEqual(snapshotCalls.get("public.posts")?.params, { "1": 10 });
      assert.equal(
        snapshotCalls.get("public.comments")?.where,
        '("approved" = TRUE)'
      );

      // Unapproved comments were dropped at the gate — never stored in `ivm_base_rows`!
      assert.equal(
        manager
          .getIvmStore()
          .getBaseRow(qJoin.instance.handle, "public.comments", "PK|D:102"),
        null
      );

      assert.deepEqual(qJoin.instance.getCurrentOrderedRows(), [
        { id: 1, approved_cnt: 1, pts: 5 },
        { id: 2, approved_cnt: 0, pts: 0 },
      ]);

      // WAL gate transition on `comments`: unapproved comment 103 becomes approved (`out -> in`),
      // and approved comment 101 becomes unapproved (`in -> out`)!
      await manager.applyTransaction({
        xid: 51,
        lsn: 60n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: commentsRel,
            oldRow: { id: 103, post_id: 2, approved: false, points: 50 },
            keyRow: null,
            newRow: { id: 103, post_id: 2, approved: true, points: 50 },
            unchangedToastColumns: new Set(),
          },
          {
            kind: "update",
            relation: commentsRel,
            oldRow: { id: 101, post_id: 1, approved: true, points: 5 },
            keyRow: null,
            newRow: { id: 101, post_id: 1, approved: false, points: 5 },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      assert.deepEqual(qJoin.instance.getCurrentOrderedRows(), [
        { id: 1, approved_cnt: 0, pts: 0 },
        { id: 2, approved_cnt: 1, pts: 50 },
      ]);

      // Case B: Anti-join `LEFT JOIN comments c ON c.post_id = p.id WHERE p.org_id = $1 AND c.id IS NULL`
      // `p.org_id = $1` MUST push down, while `c.id IS NULL` MUST NOT push down to `comments`!
      snapshotCalls.clear();
      const qAnti = await manager.getOrCreateQuery({
        sql: `
          SELECT p.id
          FROM posts p
          LEFT JOIN comments c ON c.post_id = p.id
          WHERE p.org_id = $1 AND c.id IS NULL
          ORDER BY p.id ASC
        `,
        params: [10],
      });
      assert.equal(
        snapshotCalls.get("public.posts")?.where,
        '("org_id" = $1)'
      );
      assert.equal(snapshotCalls.get("public.comments")?.where, undefined);
      // Both post 1 (has comments 101, 102) and post 2 (has comment 103) have comments, so 0 unmatched!
      assert.deepEqual(qAnti.instance.getCurrentOrderedRows(), []);

      // Case C: Same-table correlated subquery (`posts p` + `EXISTS (SELECT 1 FROM posts p2 ...)`)
      // `posts` appears twice in the AST, so `p.views >= 20` MUST NOT push to the shared `public.posts` snapshot!
      snapshotCalls.clear();
      const qSelf = await manager.getOrCreateQuery({
        sql: `
          SELECT p.id
          FROM posts p
          WHERE p.views >= 20
            AND EXISTS (
              SELECT 1 FROM posts p2
              WHERE p2.org_id = p.org_id AND p2.views < 15
            )
          ORDER BY p.id ASC
        `,
      });
      assert.equal(snapshotCalls.get("public.posts")?.where, undefined);
      // Post 2 (org 10, views 20) sees Post 1 (org 10, views 10 < 15) -> returns [{ id: 2 }]!
      assert.deepEqual(qSelf.instance.getCurrentOrderedRows(), [{ id: 2 }]);
    } finally {
      manager.close();
    }
  });

  it("recovers complex stateful DBSP joins/subqueries/TopK across restarts with ZERO Postgres snapshot queries", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "ets-zero-resnap-"));
    const dbPath = path.join(tmpDir, "electric.sqlite");

    let snapshotQueryCount = 0;
    const initialPosts: RowData[] = [
      { id: 1, org_id: 10, title: "Alpha", views: 10 },
      { id: 2, org_id: 10, title: "Beta", views: 40 },
      { id: 3, org_id: 10, title: "Gamma", views: 25 },
    ];
    const initialComments: RowData[] = [
      { id: 1, post_id: 1, approved: true, points: 100 },
      { id: 2, post_id: 3, approved: true, points: 30 },
    ];

    const sql = `
      SELECT
        p.id,
        p.title,
        COUNT(c.id) AS c_cnt,
        COALESCE(SUM(c.points), 0) + p.views AS rank_score
      FROM posts p
      LEFT JOIN comments c ON c.post_id = p.id AND c.approved = true
      WHERE p.org_id = $1
      GROUP BY p.id, p.title, p.views
      ORDER BY rank_score DESC, p.id ASC
      LIMIT 2
    `;

    let savedHandle = "";
    let savedOffset = "";

    // Boot #1: initialize stateful DBSP + TopK query and persist both logs & IVM B-trees on disk
    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({
      store: store1,
      rehydrateMode: "persisted",
      snapshotProvider: {
        getRelationInfo: async (_schema, table) => (table === "posts" ? postsRel : commentsRel),
        async queryTableSnapshot(def) {
          snapshotQueryCount++;
          if (def.table === "posts") {
            return { relation: postsRel, lsn: 100n, rows: initialPosts };
          }
          return { relation: commentsRel, lsn: 100n, rows: initialComments };
        },
      },
    });

    try {
      const { instance } = await manager1.getOrCreateQuery({
        sql,
        params: [10],
      });
      savedHandle = instance.handle;
      savedOffset = instance.getLatestOffset();
      assert.equal(snapshotQueryCount, 2);
      assert.deepEqual(instance.getCurrentOrderedRows(), [
        { id: 1, title: "Alpha", c_cnt: 1, rank_score: 110 },
        { id: 3, title: "Gamma", c_cnt: 1, rank_score: 55 },
      ]);
    } finally {
      manager1.close();
      store1.close();
    }

    // Boot #2: snapshotProvider THROWS if called — proving 100% zero-resnapshot restart!
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({
      store: store2,
      rehydrateMode: "persisted",
      snapshotProvider: {
        async queryTableSnapshot() {
          throw new Error(
            "Postgres snapshot MUST NOT be queried during zero-resnapshot persisted restart!"
          );
        },
      },
    });

    try {
      await manager2.ensureRehydrated();
      const resumed = await manager2.getOrCreateQuery({
        sql,
        params: [10],
        handle: savedHandle,
      });
      assert.equal(resumed.handleStale, false);
      assert.equal(resumed.instance.handle, savedHandle);
      assert.deepEqual(resumed.instance.getCurrentOrderedRows(), [
        { id: 1, title: "Alpha", c_cnt: 1, rank_score: 110 },
        { id: 3, title: "Gamma", c_cnt: 1, rank_score: 55 },
      ]);

      // Apply live WAL transaction after restart: boost Post 2 ("Beta", views=40) with a 90-point comment -> rank_score = 130 (#1)!
      await manager2.applyTransaction({
        xid: 105,
        lsn: 120n,
        commitTimestampUs: 5000n,
        changes: [
          {
            kind: "insert",
            relation: commentsRel,
            newRow: { id: 3, post_id: 2, approved: true, points: 90 },
          },
        ],
      });

      assert.deepEqual(resumed.instance.getCurrentOrderedRows(), [
        { id: 2, title: "Beta", c_cnt: 1, rank_score: 130 },
        { id: 1, title: "Alpha", c_cnt: 1, rank_score: 110 },
      ]);

      const deltaChunk = resumed.instance.readChunk(savedOffset, 100);
      assert.ok(deltaChunk.entries.length > 0);
    } finally {
      manager2.close();
      store2.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("hibernates idle queries via maxActiveQueries / TTL while protecting SSE waiters, and wakes with zero 409 storms", async () => {
    const state = {
      lsn: 10n,
      posts: [
        { id: 1, org_id: 10, title: "One", views: 5 },
        { id: 2, org_id: 20, title: "Two", views: 15 },
        { id: 3, org_id: 30, title: "Three", views: 25 },
      ] as RowData[],
      comments: [
        { id: 1, post_id: 1, approved: true, points: 10 },
      ] as RowData[],
    };

    let snapshotFetches = 0;
    const snapshotProvider: SnapshotProvider = {
      async queryTableSnapshot(def) {
        snapshotFetches++;
        if (def.table === "posts") {
          return {
            relation: postsRel,
            lsn: state.lsn,
            rows: state.posts.map((r) => ({ ...r })),
          };
        }
        return {
          relation: commentsRel,
          lsn: state.lsn,
          rows: state.comments.map((r) => ({ ...r })),
        };
      },
    };

    const server = await startServer({
      port: 0,
      hostname: "127.0.0.1",
      snapshotProvider,
      maxActiveQueries: 2,
      livePollTimeoutMs: 120,
    });

    try {
      const mgr = server.liveQueryManager;

      // Query 1: stateful join for org 10
      const q1Sql = `
        SELECT p.id, COUNT(c.id) AS cnt
        FROM posts p
        LEFT JOIN comments c ON c.post_id = p.id
        WHERE p.org_id = $1
        GROUP BY p.id
      `;
      const res1 = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(q1Sql)}&params=${encodeURIComponent("[10]")}&offset=-1`
      );
      assert.equal(res1.status, 200);
      const h1 = res1.headers.get(SHAPE_HANDLE_HEADER)!;
      const off1 = res1.headers.get(CHUNK_LAST_OFFSET_HEADER)!;

      // Query 2: hold an active live waiter on q2 so LRU MUST protect q2 and hibernate q1 instead!
      const q2Sql = `SELECT id, title FROM posts WHERE org_id = $1`;
      const { instance: inst2 } = await mgr.getOrCreateQuery({
        sql: q2Sql,
        params: [20],
      });
      const abortWaiter = new AbortController();
      const activeWaitPromise = inst2.waitForChanges(
        inst2.getLatestOffset(),
        5_000,
        abortWaiter.signal
      );
      assert.equal(inst2.hasActiveWaiters(), true);

      // Query 3: exceeds `maxActiveQueries: 2` -> hibernates idle `h1`, protects `inst2`!
      const { instance: inst3 } = await mgr.getOrCreateQuery({
        sql: q2Sql,
        params: [30],
      });

      const inst1 = mgr.getByHandle(h1)!;
      assert.equal(inst1.isHibernated(), true);
      assert.equal(inst2.isHibernated(), false);
      assert.equal(inst3.isHibernated(), false);

      // Clean stateless hibernation & zero-query wake check on `inst3`:
      const fetchesBeforeCleanWake = snapshotFetches;
      assert.equal(mgr.hibernateQuery(inst3.handle), true);
      assert.equal(inst3.isHibernated(), true);
      await mgr.getOrCreateQuery({
        sql: q2Sql,
        params: [30],
        handle: inst3.handle,
      });
      assert.equal(inst3.isHibernated(), false);
      assert.equal(snapshotFetches, fetchesBeforeCleanWake);

      // Mutate `comments` + WAL while `inst1` (stateful join) is hibernated!
      state.lsn = 40n;
      const newComment = { id: 2, post_id: 1, approved: true, points: 20 };
      state.comments.push(newComment);
      await mgr.applyTransaction({
        xid: 41,
        lsn: 40n,
        commitTimestampUs: 9000n,
        changes: [
          {
            kind: "insert",
            relation: commentsRel,
            newRow: newComment,
          },
        ],
      });
      assert.equal(inst1.isHibernated(), true);
      assert.equal(inst1.isDirtyWhileHibernated(), true);

      // Client reconnects to hibernated `h1` at `off1` -> wakes transparently with 200 OK (NO 409!) and receives `cnt: 2`!
      const resumeRes = await fetch(
        `${server.url}/v1/query?sql=${encodeURIComponent(q1Sql)}&params=${encodeURIComponent("[10]")}&handle=${h1}&offset=${off1}`
      );
      assert.equal(resumeRes.status, 200);
      assert.equal(resumeRes.headers.get(SHAPE_HANDLE_HEADER), h1);

      const fullStream = new LiveQueryStream({
        url: `${server.url}/v1/query`,
        sql: q1Sql,
        params: [10],
        subscribe: false,
      });
      const converged = await fullStream.waitForUpToDate();
      fullStream.close();
      assert.deepEqual(converged, [{ id: 1, cnt: 2 }]);

      abortWaiter.abort();
      await activeWaitPromise;
    } finally {
      await server.stop();
    }
  });

  it("maintains O(1) algebraic GROUP BY accumulators (COUNT, SUM, AVG, BOOL_AND, BOOL_OR, FILTER, BigInt & empty-table global aggregates)", async () => {
    const ledgerRel: RelationInfo = {
      oid: 8201,
      schema: "public",
      table: "ledger",
      replicaIdentity: "f",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
        { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
        { name: "cents", typeOid: 20, typeName: "int8", typeMod: -1, isKey: false },
        { name: "settled", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
      ],
    };

    const initialRows: RowData[] = [
      { id: 1, org_id: 10, cents: "100", settled: true },
      { id: 2, org_id: 10, cents: "300", settled: false },
    ];

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "ledger" ? ledgerRel : null;
      },
      async queryTableSnapshot() {
        return { relation: ledgerRel, lsn: 10n, rows: initialRows };
      },
    };

    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider,
    });

    try {
      const groupedSql = `
        SELECT
          org_id,
          COUNT(*) AS total_cnt,
          COUNT(*) FILTER (WHERE settled) AS settled_cnt,
          SUM(cents) AS sum_cents,
          AVG(cents) AS avg_cents,
          BOOL_AND(settled) AS all_settled,
          BOOL_OR(settled) AS any_settled
        FROM ledger
        GROUP BY org_id
        ORDER BY org_id ASC
      `;

      const globalSql = `
        SELECT
          COUNT(*) AS cnt,
          COALESCE(SUM(cents), 0) AS total
        FROM ledger
        WHERE org_id = $1
      `;

      const { instance: grouped } = await manager.getOrCreateQuery({
        sql: groupedSql,
      });
      // Empty-group ungrouped aggregate (`org_id = 99` initially has 0 rows -> must emit 1 row with `cnt = 0, total = 0`!)
      const { instance: globalEmpty } = await manager.getOrCreateQuery({
        sql: globalSql,
        params: [99],
      });

      assert.deepEqual(grouped.getCurrentOrderedRows(), [
        {
          org_id: 10,
          total_cnt: 2,
          settled_cnt: 1,
          sum_cents: 400,
          avg_cents: 200,
          all_settled: false,
          any_settled: true,
        },
      ]);
      assert.deepEqual(globalEmpty.getCurrentOrderedRows(), [
        { cnt: 0, total: 0 },
      ]);

      // Update row 2 to settled=true and insert row 3 in org 99
      await manager.applyTransaction({
        xid: 21,
        lsn: 21n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: ledgerRel,
            oldRow: { id: 2, org_id: 10, cents: "300", settled: false },
            keyRow: null,
            newRow: { id: 2, org_id: 10, cents: "500", settled: true },
            unchangedToastColumns: new Set(),
          },
          {
            kind: "insert",
            relation: ledgerRel,
            newRow: { id: 3, org_id: 99, cents: "750", settled: true },
          },
        ],
      });

      assert.deepEqual(grouped.getCurrentOrderedRows(), [
        {
          org_id: 10,
          total_cnt: 2,
          settled_cnt: 2,
          sum_cents: 600,
          avg_cents: 300,
          all_settled: true,
          any_settled: true,
        },
        {
          org_id: 99,
          total_cnt: 1,
          settled_cnt: 1,
          sum_cents: 750,
          avg_cents: 750,
          all_settled: true,
          any_settled: true,
        },
      ]);
      assert.deepEqual(globalEmpty.getCurrentOrderedRows(), [
        { cnt: 1, total: 750 },
      ]);

      // Delete row 3 from org 99: grouped removes org 99 completely, while global aggregate returns to `{ cnt: 0, total: 0 }`!
      await manager.applyTransaction({
        xid: 22,
        lsn: 22n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "delete",
            relation: ledgerRel,
            oldRow: { id: 3, org_id: 99, cents: "750", settled: true },
            keyRow: null,
          },
        ],
      });

      assert.deepEqual(grouped.getCurrentOrderedRows().length, 1);
      assert.equal(grouped.getCurrentOrderedRows()[0]!.org_id, 10);
      assert.deepEqual(globalEmpty.getCurrentOrderedRows(), [
        { cnt: 0, total: 0 },
      ]);
    } finally {
      manager.close();
    }
  });

  it("routes partitioned WAL updates in O(1) including cross-tenant UPDATE moves and REPLICA IDENTITY DEFAULT keyRow deletes", async () => {
    const postsDefaultRel: RelationInfo = {
      ...postsRel,
      replicaIdentity: "d",
    };
    const initialPosts: RowData[] = [
      { id: 1, org_id: 10, title: "Ten-A", views: 5 },
      { id: 2, org_id: 20, title: "Twenty-A", views: 8 },
    ];

    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "posts" ? postsDefaultRel : null;
      },
      async queryTableSnapshot() {
        return { relation: postsDefaultRel, lsn: 10n, rows: initialPosts };
      },
    };

    const manager = new LiveQueryManager({
      store: new SqliteShapeLogStore(":memory:"),
      snapshotProvider,
    });

    try {
      const qSql = `SELECT org_id, COUNT(*) AS cnt, COALESCE(SUM(views), 0) AS v FROM posts WHERE org_id = $1 GROUP BY org_id`;
      const { instance: q10 } = await manager.getOrCreateQuery({
        sql: qSql,
        params: [10],
      });
      const { instance: q20 } = await manager.getOrCreateQuery({
        sql: qSql,
        params: [20],
      });

      assert.deepEqual(q10.getCurrentOrderedRows(), [{ org_id: 10, cnt: 1, v: 5 }]);
      assert.deepEqual(q20.getCurrentOrderedRows(), [{ org_id: 20, cnt: 1, v: 8 }]);

      // 1. Move row id=1 from org_id=10 -> org_id=20 in a single UPDATE
      await manager.applyTransaction({
        xid: 31,
        lsn: 31n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "update",
            relation: postsDefaultRel,
            oldRow: { id: 1, org_id: 10, title: "Ten-A", views: 5 },
            keyRow: null,
            newRow: { id: 1, org_id: 20, title: "Moved", views: 12 },
            unchangedToastColumns: new Set(),
          },
        ],
      });

      assert.deepEqual(q10.getCurrentOrderedRows(), []);
      assert.deepEqual(q20.getCurrentOrderedRows(), [{ org_id: 20, cnt: 2, v: 20 }]);

      // 2. Delete row id=2 using `REPLICA IDENTITY DEFAULT` (`oldRow: null, keyRow: { id: 2 }`)
      await manager.applyTransaction({
        xid: 32,
        lsn: 32n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "delete",
            relation: postsDefaultRel,
            oldRow: null,
            keyRow: { id: 2 },
          },
        ],
      });

      assert.deepEqual(q20.getCurrentOrderedRows(), [{ org_id: 20, cnt: 1, v: 12 }]);
    } finally {
      manager.close();
    }
  });

  it("shares parameter-free right-hand equijoin B-trees across tenants (1 right-table snapshot, simultaneous ΔA⋈ΔB, TRUNCATE, and 0-resnapshot disk restart)", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "slipstream-ts-shared-join-")
    );
    const dbPath = path.join(tmpDir, "shapes.db");

    const postsData: RowData[] = [
      { id: 1, org_id: 1, title: "Org1-P1", views: 10 },
      { id: 2, org_id: 2, title: "Org2-P2", views: 20 },
      { id: 3, org_id: 3, title: "Org3-P3", views: 30 },
    ];
    const commentsData: RowData[] = [
      { id: 101, post_id: 1, approved: true, points: 5 },
      { id: 102, post_id: 1, approved: false, points: 99 },
      { id: 103, post_id: 2, approved: true, points: 15 },
    ];

    const pgSnapshot = { xmin: 50n, xmax: 50n, xipList: [], walInsertLsn: 50n };
    let commentsSnapshotCount = 0;
    let postsSnapshotCount = 0;

    const makeProvider = (): SnapshotProvider => ({
      async getRelationInfo(_s, t) {
        if (t === "posts") return postsRel;
        if (t === "comments") return commentsRel;
        return null;
      },
      async queryTableSnapshot(def) {
        if (def.table === "comments") {
          commentsSnapshotCount++;
          return { relation: commentsRel, lsn: 50n, pgSnapshot, rows: commentsData };
        }
        postsSnapshotCount++;
        const orgParam =
          def.params?.["1"] !== undefined ? Number(def.params["1"]) : null;
        const filtered = orgParam
          ? postsData.filter((p) => p.org_id === orgParam)
          : postsData;
        return { relation: postsRel, lsn: 50n, rows: filtered };
      },
    });

    const tenantJoinSql = `
      SELECT
        p.id,
        p.title,
        COUNT(c.id) AS approved_cnt,
        COALESCE(SUM(c.points), 0) AS pts
      FROM posts p
      LEFT JOIN comments c ON c.post_id = p.id AND c.approved = true
      WHERE p.org_id = $1
      GROUP BY p.id, p.title
      ORDER BY p.id ASC
    `;

    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({
      store: store1,
      snapshotProvider: makeProvider(),
    });

    let h1 = "";
    let h2 = "";
    let h3 = "";

    try {
      const r1 = await manager1.getOrCreateQuery({
        sql: tenantJoinSql,
        params: [1],
      });
      const r2 = await manager1.getOrCreateQuery({
        sql: tenantJoinSql,
        params: [2],
      });
      const r3 = await manager1.getOrCreateQuery({
        sql: tenantJoinSql,
        params: [3],
      });

      h1 = r1.instance.handle;
      h2 = r2.instance.handle;
      h3 = r3.instance.handle;

      assert.equal(r1.instance.getSharedRightTables().has("public.comments"), true);
      // `comments` was snapshotted ONCE across all 3 tenant queries!
      assert.equal(commentsSnapshotCount, 1);
      assert.equal(postsSnapshotCount, 3);

      assert.deepEqual(r1.instance.getCurrentOrderedRows(), [
        { id: 1, title: "Org1-P1", approved_cnt: 1, pts: 5 },
      ]);
      assert.deepEqual(r2.instance.getCurrentOrderedRows(), [
        { id: 2, title: "Org2-P2", approved_cnt: 1, pts: 15 },
      ]);
      assert.deepEqual(r3.instance.getCurrentOrderedRows(), [
        { id: 3, title: "Org3-P3", approved_cnt: 0, pts: 0 },
      ]);

      // 1. Simultaneous ΔA (new post id=4 in org 2) + ΔB (approved comment for post id=4) in ONE WAL tx!
      await manager1.applyTransaction({
        xid: 51,
        lsn: 51n,
        commitTimestampUs: 1000n,
        changes: [
          {
            kind: "insert",
            relation: postsRel,
            newRow: { id: 4, org_id: 2, title: "Org2-P4", views: 1 },
          },
          {
            kind: "insert",
            relation: commentsRel,
            newRow: { id: 104, post_id: 4, approved: true, points: 40 },
          },
        ],
      });

      assert.deepEqual(r2.instance.getCurrentOrderedRows(), [
        { id: 2, title: "Org2-P2", approved_cnt: 1, pts: 15 },
        { id: 4, title: "Org2-P4", approved_cnt: 1, pts: 40 },
      ]);

      // 2. Subsequent comment insert on post id=4 wakes org 2 via `ivm_shared_key_subs`!
      await manager1.applyTransaction({
        xid: 52,
        lsn: 52n,
        commitTimestampUs: 2000n,
        changes: [
          {
            kind: "insert",
            relation: commentsRel,
            newRow: { id: 105, post_id: 4, approved: true, points: 10 },
          },
        ],
      });

      assert.deepEqual(r2.instance.getCurrentOrderedRows(), [
        { id: 2, title: "Org2-P2", approved_cnt: 1, pts: 15 },
        { id: 4, title: "Org2-P4", approved_cnt: 2, pts: 50 },
      ]);
    } finally {
      manager1.close();
      store1.close();
    }

    // 3. Zero-resnapshot disk restart: 0 snapshot calls on restart, and shared right join + TRUNCATE continue seamlessly!
    commentsSnapshotCount = 0;
    postsSnapshotCount = 0;

    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({
      store: store2,
      snapshotProvider: makeProvider(),
    });

    try {
      await manager2.ensureRehydrated();
      assert.equal(commentsSnapshotCount, 0);
      assert.equal(postsSnapshotCount, 0);

      const q1 = (
        await manager2.getOrCreateQuery({
          sql: tenantJoinSql,
          params: [1],
          handle: h1,
        })
      ).instance;
      const q2 = (
        await manager2.getOrCreateQuery({
          sql: tenantJoinSql,
          params: [2],
          handle: h2,
        })
      ).instance;
      const q3 = (
        await manager2.getOrCreateQuery({
          sql: tenantJoinSql,
          params: [3],
          handle: h3,
        })
      ).instance;

      assert.equal(commentsSnapshotCount, 0);
      assert.equal(postsSnapshotCount, 0);

      // More than half the XID space has passed since the persisted shared
      // snapshot. Both TRUNCATE and the following insert must still apply.
      await manager2.applyTransaction({
        xid: 0x80000000 + 50,
        lsn: 60n,
        commitTimestampUs: 3000n,
        changes: [
          {
            kind: "truncate",
            relations: [commentsRel],
            cascade: false,
            restartIdentity: false,
          },
          {
            kind: "insert",
            relation: commentsRel,
            newRow: { id: 201, post_id: 3, approved: true, points: 77 },
          },
        ],
      });

      assert.deepEqual(q1.getCurrentOrderedRows(), [
        { id: 1, title: "Org1-P1", approved_cnt: 0, pts: 0 },
      ]);
      assert.deepEqual(q2.getCurrentOrderedRows(), [
        { id: 2, title: "Org2-P2", approved_cnt: 0, pts: 0 },
        { id: 4, title: "Org2-P4", approved_cnt: 0, pts: 0 },
      ]);
      assert.deepEqual(q3.getCurrentOrderedRows(), [
        { id: 3, title: "Org3-P3", approved_cnt: 1, pts: 77 },
      ]);
    } finally {
      manager2.close();
      store2.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});

it("keeps a persisted shape current past the XID half-range without replaying snapshot rows", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "xid-fence-"));
  const db = path.join(dir, "state.db");
  let snapshots = 0;
  const start = () => startServer({
    listenHttp: false,
    sqlitePath: db,
    liveQueryRehydrateMode: "persisted",
    snapshotProvider: {
      async queryTableSnapshot() {
        snapshots++;
        return {
          relation: postsRel, rows: [], lsn: 10n,
          pgSnapshot: { xmin: 100n, xmax: 110n, xipList: [102n], walInsertLsn: 20n },
        };
      },
    },
  });
  let server = await start();
  try {
    const { handle } = await server.shapeManager.getOrCreateShape({
      schema: "public", table: "posts", replica: "default",
    });
    const insert = (xid: number, lsn: bigint) => server.shapeManager.applyTransaction({
      xid, lsn, commitTimestampUs: 0n,
      changes: [{ kind: "insert", relation: postsRel, newRow: { id: String(xid), title: "post", org_id: "1", views: "0" } }],
    });
    await insert(101, 15n); // Already visible, despite ending above the WAL write position.
    await insert(102, 20n); // Still in progress when the snapshot was taken.
    await insert(0x80000000 + 100, 30n);
    assert.equal(server.store.getAllRowStates(handle).size, 2);
    await server.stop();
    server = await start();
    await insert(0x80000000 + 101, 40n);
    assert.equal(snapshots, 1);
    assert.deepEqual([...server.store.getAllRowStates(handle).values()].map(r => r.id).sort(),
      ["102", "2147483748", "2147483749"]);
    assert.equal(server.store.getLastAppliedLsn(), 40n);
  } finally {
    await server.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

for (const distance of [0x7fffffffn, 0x80000000n]) {
  it(`upgrades legacy fences once and keeps handles at XID distance ${distance}`, async () => {
    let probes = 0;
    const retry = distance === 0x7fffffffn;
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "legacy-fence-"));
    let snapshots = 0;
    const start = () => startServer({
      listenHttp: false, sqlitePath: path.join(dir, "state.db"), liveQueryRehydrateMode: "persisted",
      snapshotProvider: {
        async getRestoreHorizon() {
          probes++;
          if (retry && probes === 1) throw new Error("temporary outage");
          return { lsn: 20n, xid: 100n + distance };
        },
        async queryTableSnapshot() {
          snapshots++;
          return {
            relation: postsRel, rows: [], lsn: 10n,
            pgSnapshot: { xmin: 100n, xmax: 100n, xipList: [], walInsertLsn: 12n },
          };
        },
      },
    });
    let server = await start();
    try {
      const handles = [];
      for (const org of ["1", "2"]) {
        const shape = await server.shapeManager.getOrCreateShape({
          schema: "public", table: "posts", replica: "default",
          where: "org_id = $1", params: { "1": org },
        });
        handles.push(shape.handle);
      }
      const db = (server.store as SqliteShapeLogStore).getSharedSqliteHandle().db;
      db.exec(`UPDATE ivm_query_state SET fences_json =
        json_remove(fences_json, '$[0].walInsertLsn', '$.fences[0].walInsertLsn')`);
      for (let i = 0; i < 2; i++) {
        await server.stop();
        server = await start();
        for (const handle of handles) assert.ok(server.shapeManager.getShapeByHandle(handle));
        assert.equal(probes, retry ? 2 : 1);
        assert.equal(snapshots, distance < 0x80000000n ? 2 : 4);
      }
      // A new commit must still reach only the matching tenant after another restart.
      await server.shapeManager.applyTransaction({
        xid: 0x80000000 + 101, lsn: 30n, commitTimestampUs: 0n,
        changes: [{ kind: "insert", relation: postsRel, newRow: { id: "1", title: "post", org_id: "1", views: "0" } }],
      });
      assert.deepEqual(handles.map(h => server.store.getAllRowStates(h).size), [1, 0]);
    } finally {
      await server.stop();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
}

it("skips stored-row reads only when every input to a direct projection is unchanged", async () => {
  const row = { id: 1, org_id: 10, title: "a", views: 0 };
  const store = new SqliteShapeLogStore(":memory:");
  const manager = new LiveQueryManager({
    store, snapshotProvider: {
      async queryTableSnapshot() { return { relation: postsRel, lsn: 1n, rows: [row] }; },
    },
  });
  try {
    const { instance } = await manager.getOrCreateQuery({
      sql: "SELECT id, title AS label FROM posts WHERE org_id > 5",
    });
    let reads = 0;
    const read = store.getRowState.bind(store);
    store.getRowState = (handle, key) => { reads++; return read(handle, key); };
    const update = (oldRow: RowData | null, newRow: RowData, toast: string[] = []) => ({
      kind: "update" as const, relation: postsRel, oldRow, newRow,
      keyRow: null, unchangedToastColumns: new Set(toast),
    });
    const edited = { ...row, views: 1 };
    manager.applyTransaction({ xid: 2, lsn: 2n, commitTimestampUs: 1n, changes: [update(row, edited)] });
    assert.equal(reads, 0);
    const renamed = { ...edited, title: "b" };
    const again = { ...renamed, views: 2 };
    manager.applyTransaction({ xid: 3, lsn: 3n, commitTimestampUs: 1n,
      changes: [update(edited, renamed), update(renamed, again)] });
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 1, label: "b" }]);
    const moved = { ...again, id: 2 };
    manager.applyTransaction({ xid: 4, lsn: 4n, commitTimestampUs: 1n, changes: [update(again, moved)] });
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 2, label: "b" }]);
    reads = 0;
    manager.applyTransaction({ xid: 5, lsn: 5n, commitTimestampUs: 1n,
      changes: [update(moved, { id: 2, org_id: 10, views: 3 }, ["title"])] });
    assert.ok(reads > 0);
    assert.deepEqual(instance.getCurrentOrderedRows(), [{ id: 2, label: "b" }]);
    manager.applyTransaction({ xid: 6, lsn: 6n, commitTimestampUs: 1n,
      changes: [update(moved, { ...moved, org_id: 1 })] });
    assert.deepEqual(instance.getCurrentOrderedRows(), []);
  } finally {
    manager.close();
    store.close();
  }
});
