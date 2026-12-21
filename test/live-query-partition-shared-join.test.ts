/**
 * A partitioned table on the right of a join that many live queries share (#118).
 *
 * When one of its partitions is truncated, the server does not know which of the shared
 * copy's rows came from it, so the copy must be thrown away: a live query created later
 * has to load the table again. A live query still loading the copy at that moment kept it
 * alive, and the next live query reused rows Postgres had already removed.
 */

import { PublicationManager } from "../src/pg/publication-manager.ts";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  LiveQueryManager,
  SqliteShapeLogStore,
  type RelationInfo,
  type RowData,
  type SnapshotProvider,
} from "../src/index.ts";

const postsRel: RelationInfo = {
  oid: 9101,
  schema: "public",
  table: "posts",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "org_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const commentColumns: RelationInfo["columns"] = [
  { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
  { name: "post_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  { name: "points", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
];

const commentsRel: RelationInfo = {
  oid: 9102,
  schema: "public",
  table: "comments",
  replicaIdentity: "f",
  relkind: "p",
  children: [
    { oid: 9103, schema: "public", table: "comments_a" },
    { oid: 9104, schema: "public", table: "comments_b" },
  ],
  columns: commentColumns,
};

const commentsARel: RelationInfo = {
  oid: 9103,
  schema: "public",
  table: "comments_a",
  replicaIdentity: "f",
  relkind: "r",
  columns: commentColumns,
};

const likesRel: RelationInfo = {
  oid: 9105,
  schema: "public",
  table: "likes",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "post_id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
  ],
};

const joinSql = `
  SELECT p.id, p.title, COUNT(c.id) AS cnt, COALESCE(SUM(c.points), 0) AS pts
  FROM posts p
  LEFT JOIN comments c ON c.post_id = p.id
  WHERE p.org_id = $1
  GROUP BY p.id, p.title
  ORDER BY p.id ASC
`;

describe("shared join copy of a partitioned table (#118)", () => {
  for (const state of ["complete", "parent only", "missing parent", "recreated child"]) {
    it(`restores partitioned live SQL without resnapshotting (publication: ${state})`, async () => {
      const store = new SqliteShapeLogStore(":memory:");
      let snapshots = 0;
      const provider: SnapshotProvider = {
        async getRelationInfo() { return commentsRel; },
        async queryTableSnapshot() {
          snapshots++;
          return { relation: commentsRel, lsn: 50n, rows: [] };
        },
      };
      const pm = new PublicationManager({ publicationName: "test", databaseUrl: "postgres://localhost/test" });
      const restored: string[] = [];
      pm.restoreShapes = async (entries) => {
        for (const entry of entries) restored.push(...entry.relations.map((r) => r.table));
      };
      let manager = new LiveQueryManager({ store, snapshotProvider: provider });
      try {
        const { instance } = await manager.getOrCreateQuery({ sql: "SELECT id FROM comments" });
        manager.close();
        manager = new LiveQueryManager({
          store, snapshotProvider: provider, rehydrateMode: "persisted",
          publicationManager: pm, deferPublicationRestore: true,
        });
        await manager.ensureRehydrated();
        const published = state === "missing parent" ? [] : [commentsRel];
        if (state !== "parent only") {
          published.push(commentsARel, {
            ...commentsARel, oid: state === "recreated child" ? 9999 : 9104, table: "comments_b",
          });
        }
        await manager.restorePublication(published);
        const valid = state === "complete" || state === "parent only";
        assert.equal(Boolean(manager.getByHandle(instance.handle)), valid);
        assert.equal(snapshots, 1);
        assert.deepEqual(restored.sort(), valid ? ["comments", "comments_a", "comments_b"] : []);
      } finally {
        manager.close();
        await pm.close();
        store.close();
      }
    });
  }

  it("retries a private snapshot when a child joins during the read", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const child = { ...commentsARel, oid: 9107, table: "comments_c", parent: commentsRel };
    const manager = new LiveQueryManager({
      store,
      snapshotProvider: {
        async getRelationInfo() { return commentsRel; },
        async getRelationInfoByOid() { return child; },
        async queryTableSnapshot() {
          await manager.handleObservedRelation(child);
          return { relation: commentsRel, lsn: 50n, rows: [] };
        },
      },
    });
    try {
      await assert.rejects(manager.getOrCreateQuery({ sql: "SELECT id FROM comments" }), /partition joined/);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("retries an in-flight read even if the watcher saw a different catalog object", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({
      store,
      snapshotProvider: {
        async getRelationInfo() { return { ...commentsRel }; },
        async queryTableSnapshot() {
          manager.invalidateQueriesBuiltOn([commentsRel]);
          return { relation: { ...commentsRel }, lsn: 50n, rows: [] };
        },
      },
    });
    try {
      await assert.rejects(manager.getOrCreateQuery({ sql: "SELECT id FROM comments" }), /Schema changed/);
    } finally {
      manager.close();
      store.close();
    }
  });

  it("refuses a snapshot that saw an unpublished child while registration waited", async () => {
    const store = new SqliteShapeLogStore(":memory:");
    const pm = new PublicationManager({ publicationName: "test", databaseUrl: "postgres://localhost/test" });
    pm.addShape = async () => {};
    pm.removeShape = async () => {};
    const manager = new LiveQueryManager({
      store, publicationManager: pm,
      snapshotProvider: {
        async getRelationInfo() { return { ...commentsRel, children: [] }; },
        async queryTableSnapshot() { return { relation: commentsRel, lsn: 50n, rows: [] }; },
      },
    });
    try {
      await assert.rejects(manager.getOrCreateQuery({ sql: "SELECT id FROM comments" }), /Partitions changed/);
    } finally {
      manager.close();
      await pm.close();
      store.close();
    }
  });

  for (const event of ["truncate", "attach", "empty attach", "schema check", "catalog read"]) {
    it(`retires a shared copy during ${event} while a second query loads`, async () => {
      const posts: RowData[] = [
        { id: 1, org_id: 1, title: "P1" },
        { id: 2, org_id: 2, title: "P2" },
      ];
      // Comments 101 and 102 live in partition comments_a, 103 in comments_b.
      let comments: RowData[] = [
        { id: 101, post_id: 1, points: 5 },
        { id: 102, post_id: 2, points: 7 },
        { id: 103, post_id: 1, points: 11 },
      ];
      let commentSnapshots = 0;
      let holdOrg2: Promise<void> | null = null;
      let org2Reached: () => void = () => {};
      const org2Started = new Promise<void>((r) => (org2Reached = r));

      const child = { ...commentsARel, oid: 9107, table: "comments_c", parent: commentsRel };
      let catalog = commentsRel;
      const provider: SnapshotProvider = {
        async getRelationInfoByOid() { return child; },
        async getRelationInfo(_s, t) {
          if (t === "posts") return postsRel;
          if (t === "comments") return catalog;
          return null;
        },
        async queryTableSnapshot(def) {
          if (def.table === "comments") {
            commentSnapshots++;
            return { relation: catalog, lsn: 50n, rows: comments };
          }
          const org = def.params?.["1"] !== undefined ? Number(def.params["1"]) : null;
          if (org === 2 && holdOrg2) {
            org2Reached();
            await holdOrg2;
          }
          return {
            relation: postsRel,
            lsn: 50n,
            rows: org === null ? posts : posts.filter((p) => p.org_id === org),
          };
        },
      };

      const store = new SqliteShapeLogStore(":memory:");
      const manager = new LiveQueryManager({ store, snapshotProvider: provider });
      try {
        const first = await manager.getOrCreateQuery({ sql: joinSql, params: [1] });
        assert.equal(first.instance.getSharedRightTables().has("public.comments"), true);
        assert.equal(commentSnapshots, 1);
        assert.deepEqual(first.instance.getCurrentOrderedRows(), [
          { id: 1, title: "P1", cnt: 2, pts: 16 },
        ]);

        // A second tenant starts loading and stops in its own table, bound to the shared copy.
        let release: () => void = () => {};
        holdOrg2 = new Promise<void>((r) => (release = r));
        const loading = manager
          .getOrCreateQuery({ sql: joinSql, params: [2] })
          .then(
            () => "served",
            (err: unknown) => `failed: ${(err as Error).message}`
          );
        await org2Started;

        if (event === "truncate") {
          comments = comments.filter((c) => c.id === 103);
          manager.applyTransaction({
            xid: 60, lsn: 60n, commitTimestampUs: 1000n,
            changes: [{ kind: "truncate", relations: [commentsARel], cascade: false, restartIdentity: false }],
          });
        } else {
          const added = { schema: child.schema, table: child.table, oid: child.oid };
          catalog = { ...commentsRel, children: [...commentsRel.children!, added] };
          if (event !== "empty attach") {
            comments.push({ id: 105, post_id: 1, points: 2 });
            if (event === "attach") await manager.handleObservedRelation(child);
            else if (event === "schema check") manager.invalidateQueriesBuiltOn([commentsRel]);
          } else {
            manager.adoptEmptyPartitions(commentsRel, [added]);
          }
        }


        // A new live query arrives while the second tenant is still loading.
        const sql = event === "catalog read" ? joinSql.replace("p.title,", "p.title AS title,") : joinSql;
        const later = await manager.getOrCreateQuery({ sql, params: [1] });
        assert.equal(first.instance.isInvalidated(), true, "the served query starts over");
        assert.equal(commentSnapshots, 2, "the comments table is loaded again");
        const cnt = event === "truncate" ? 1 : event === "empty attach" ? 2 : 3;
        const pts = event === "truncate" ? 11 : event === "empty attach" ? 16 : 18;
        assert.deepEqual(later.instance.getCurrentOrderedRows(), [
          { id: 1, title: "P1", cnt, pts },
        ]);

        holdOrg2 = null;
        release();
        const outcome = await loading;
        assert.match(outcome, /^failed/, "the tenant loading during the change starts over");
        assert.equal(later.instance.isInvalidated(), false, "the new query keeps its copy");

        // The new copy still follows the table.
        manager.applyTransaction({
          xid: 61,
          lsn: 61n,
          commitTimestampUs: 2000n,
          changes: [
            {
              kind: "insert",
              relation: { ...commentsARel, oid: 9104, table: "comments_b" },
              newRow: { id: 104, post_id: 1, points: 100 },
            },
          ],
        });
        assert.deepEqual(later.instance.getCurrentOrderedRows(), [
          { id: 1, title: "P1", cnt: cnt + 1, pts: pts + 100 },
        ]);
      } finally {
        manager.close();
        store.close();
      }
    });
  }

  it("is not used by a live query that bound it and was still loading another joined table", async () => {
    const posts: RowData[] = [{ id: 1, org_id: 1, title: "P1" }];
    let comments: RowData[] = [
      { id: 101, post_id: 1, points: 5 },
      { id: 103, post_id: 1, points: 11 },
    ];
    const likes: RowData[] = [{ id: 201, post_id: 1 }];
    let commentSnapshots = 0;
    let holdLikes: Promise<void> | null = null;
    let likesReached: () => void = () => {};
    const likesStarted = new Promise<void>((r) => (likesReached = r));

    const provider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        if (t === "posts") return postsRel;
        if (t === "comments") return commentsRel;
        if (t === "likes") return likesRel;
        return null;
      },
      async queryTableSnapshot(def) {
        if (def.table === "comments") {
          commentSnapshots++;
          return { relation: commentsRel, lsn: 50n, rows: comments };
        }
        if (def.table === "likes") {
          if (holdLikes) {
            likesReached();
            await holdLikes;
          }
          return { relation: likesRel, lsn: 50n, rows: likes };
        }
        const org = def.params?.["1"] !== undefined ? Number(def.params["1"]) : null;
        return {
          relation: postsRel,
          lsn: 50n,
          rows: org === null ? posts : posts.filter((p) => p.org_id === org),
        };
      },
    };
    const twoJoinSql = `
      SELECT p.id AS pid, c.id AS cid, l.id AS lid
      FROM posts p
      JOIN comments c ON c.post_id = p.id
      JOIN likes l ON l.post_id = p.id
      WHERE p.org_id = $1
    `;

    const store = new SqliteShapeLogStore(":memory:");
    const manager = new LiveQueryManager({ store, snapshotProvider: provider });
    try {
      // The comments copy exists before the two-join query starts.
      const first = await manager.getOrCreateQuery({ sql: joinSql, params: [1] });
      assert.equal(first.instance.getSharedRightTables().has("public.comments"), true);
      assert.equal(commentSnapshots, 1);

      // The two-join query binds the comments copy, then waits for likes.
      let release: () => void = () => {};
      holdLikes = new Promise<void>((r) => (release = r));
      const loading = manager.getOrCreateQuery({ sql: twoJoinSql, params: [1] }).then(
        (r) => r,
        (err: unknown) => err as Error
      );
      await likesStarted;

      comments = comments.filter((c) => c.id === 103);
      manager.applyTransaction({
        xid: 60,
        lsn: 60n,
        commitTimestampUs: 1000n,
        changes: [
          { kind: "truncate", relations: [commentsARel], cascade: false, restartIdentity: false },
        ],
      });
      const replacement = await manager.getOrCreateQuery({ sql: joinSql, params: [1] });
      holdLikes = null;
      release();
      const outcome = await loading;
      if (!(outcome instanceof Error)) {
        assert.equal(
          outcome.instance.getSharedRightTables().size,
          2,
          "the query joins both tables through shared copies"
        );
        assert.fail(
          `the query completed against the thrown-away copy: ${JSON.stringify(
            outcome.instance.getCurrentOrderedRows()
          )}`
        );
      }

      assert.equal(replacement.instance.isInvalidated(), false);
      const again = await manager.getOrCreateQuery({ sql: twoJoinSql, params: [1] });
      assert.equal(commentSnapshots, 2, "the comments table is loaded again");
      assert.deepEqual(again.instance.getCurrentOrderedRows(), [{ pid: 1, cid: 103, lid: 201 }]);
    } finally {
      manager.close();
      store.close();
    }
  });
});
