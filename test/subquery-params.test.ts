import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  remapSubqueryWhereAndParams,
  ShapeManager,
} from "../src/engine/shape-manager.ts";
import { buildOrderedParamList, shiftSqlPlaceholders } from "../src/pg/wire.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import {
  isChangeMessage,
  isEventMessage,
  type RelationInfo,
  type RowData,
  type ShapeDefinition,
} from "../src/types.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";

const invitesRel: RelationInfo = {
  oid: 7001,
  schema: "public",
  table: "invites",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "room_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "person_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
  ],
};

const roomsRel: RelationInfo = {
  oid: 7002,
  schema: "public",
  table: "rooms",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "status", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "owner_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const messagesRel: RelationInfo = {
  oid: 7003,
  schema: "public",
  table: "messages",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 25, typeName: "text", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "org", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "room_id", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
    { name: "body", typeOid: 25, typeName: "text", typeMod: -1, isKey: false, notNull: true },
  ],
};

describe("Parameterized Subquery Dependency Scoping & $N Placeholder Compaction", () => {
  it("compacts non-leading $N placeholders without touching quoted literals or identifiers", () => {
    const remapped = remapSubqueryWhereAndParams(
      `status <> '$2' AND "col$3" = $3 AND (owner_id = $2 OR person_id = $3)`,
      { "1": "org_unused", "2": "alice", "3": "role_admin" }
    );
    assert.equal(
      remapped.where,
      `status <> '$2' AND "col$3" = $1 AND (owner_id = $2 OR person_id = $1)`
    );
    assert.deepEqual(remapped.params, {
      "1": "role_admin",
      "2": "alice",
    });

    const noParams = remapSubqueryWhereAndParams(`active = true`, {
      "1": "org_1",
    });
    assert.equal(noParams.where, "active = true");
    assert.equal(noParams.params, undefined);
  });

  it("handles PostgreSQL E'...' escape strings, escaped backslashes, unquoted $ identifiers, dollar quotes, and nested comments", () => {
    // E'can\'$2' contains a backslash-escaped quote followed by `$2` inside the literal,
    // and E'trailing\\' ends with an escaped backslash before a real closing quote.
    const esc = remapSubqueryWhereAndParams(
      `status <> E'can\\'$2' AND note <> e'trailing\\\\' AND owner_id = $3 AND person_id = $2`,
      { "1": "unused", "2": "alice", "3": "bob" }
    );
    assert.equal(
      esc.where,
      `status <> E'can\\'$2' AND note <> e'trailing\\\\' AND owner_id = $1 AND person_id = $2`
    );
    assert.deepEqual(esc.params, {
      "1": "bob",
      "2": "alice",
    });

    // Typed literal `date'...'` ends with `e` before `'`, so `'` is a standard string (not E'...'),
    // unquoted identifier `col$2` is not a parameter, dollar-quoted `$tag$...$tag$` and nested
    // block comments `/* /* $2 */ $3 */` do not count as placeholders.
    const complex = remapSubqueryWhereAndParams(
      `d > date'2024-01-01' AND col$2 = $4 AND body <> $tag$hello $2$tag$ /* outer /* $2 */ $3 */`,
      { "4": "target_val" }
    );
    assert.equal(
      complex.where,
      `d > date'2024-01-01' AND col$2 = $1 AND body <> $tag$hello $2$tag$ /* outer /* $2 */ $3 */`
    );
    assert.deepEqual(complex.params, { "1": "target_val" });

    // `buildOrderedParamList` and `shiftSqlPlaceholders` ignore `$99` inside E'...' and '...' literals
    assert.deepEqual(
      buildOrderedParamList(
        { "1": "o1" },
        `org = $1 AND note <> E'can\\'$99' AND tag <> '$50'`
      ),
      ["o1"]
    );
    assert.equal(
      shiftSqlPlaceholders(`note <> E'can\\'$1' AND owner_id = $1`, 2),
      `note <> E'can\\'$1' AND owner_id = $3`
    );

    // `--` comments end at `\r` as well as `\n`, so placeholders after `\r` are remapped & counted
    const crComment = remapSubqueryWhereAndParams(
      "status = 'open' -- comment $2\r AND owner_id = $3",
      { "2": "ignored", "3": "alice" }
    );
    assert.equal(
      crComment.where,
      "status = 'open' -- comment $2\r AND owner_id = $1"
    );
    assert.deepEqual(crComment.params, { "1": "alice" });
  });

  it("isolates multi-tenant 3-level parameterized subqueries and binds dense $1..$K snapshot parameters", async () => {
    const dbTables: Record<string, { rel: RelationInfo; rows: RowData[] }> = {
      invites: {
        rel: invitesRel,
        rows: [
          { id: "inv1", room_id: "r_alice_inv", person_id: "alice" },
          { id: "inv2", room_id: "r_bob_inv", person_id: "bob" },
        ],
      },
      rooms: {
        rel: roomsRel,
        rows: [
          { id: "r_alice_own", status: "open", owner_id: "alice" },
          { id: "r_alice_inv", status: "open", owner_id: "other" },
          { id: "r_bob_inv", status: "open", owner_id: "other" },
          { id: "r_closed", status: "closed", owner_id: "alice" },
        ],
      },
      messages: {
        rel: messagesRel,
        rows: [
          { id: "m1", org: "o1", room_id: "r_alice_own", body: "Alice owned" },
          { id: "m2", org: "o1", room_id: "r_alice_inv", body: "Alice invited" },
          { id: "m3", org: "o1", room_id: "r_bob_inv", body: "Bob invited" },
          { id: "m4", org: "o1", room_id: "r_closed", body: "Closed room" },
        ],
      },
    };

    const observedSnapshotDefs: ShapeDefinition[] = [];

    // Mock Postgres-like snapshot provider that enforces dense $1..$K placeholder binding
    // (simulating PostgreSQL 42P18 if an unused $1 hole exists) and evaluates SQL with bound params
    const evalRowsForTable = (
      table: string,
      whereSql?: string,
      params?: Record<string, unknown>
    ): RowData[] => {
      const entry = dbTables[table]!;
      if (!whereSql) return [...entry.rows];

      // Verify dense $1..$K placeholders (no unused $1 holes that break Postgres Extended Query Parse)
      const ordered = buildOrderedParamList(params, whereSql);
      for (let idx = 1; idx <= ordered.length; idx++) {
        assert.ok(
          whereSql.includes(`$${idx}`),
          `Expected dense placeholder $${idx} in subquery SQL: ${whereSql}`
        );
      }

      const compiled = compileWhereClause(whereSql, params);
      const subSets = new Map<number, Set<string>>();
      for (let i = 0; i < compiled.subqueries.length; i++) {
        const sub = compiled.subqueries[i]!;
        const innerRemapped = remapSubqueryWhereAndParams(sub.whereSql, params);
        const innerRows = evalRowsForTable(
          sub.table,
          innerRemapped.where,
          innerRemapped.params
        );
        const vals = new Set<string>();
        for (const r of innerRows) {
          vals.add(`v:${String(r[sub.columns[0]!])}`);
        }
        subSets.set(i, vals);
      }
      return entry.rows.filter((r) => compiled.evaluate(r, entry.rel, subSets));
    };

    const manager = new ShapeManager({
      store: new MemoryShapeLogStore(),
      snapshotProvider: {
        async queryTableSnapshot(def) {
          observedSnapshotDefs.push(def);
          return {
            relation: dbTables[def.table]!.rel,
            lsn: 100n,
            rows: evalRowsForTable(def.table, def.where, def.params),
          };
        },
      },
    });

    const where3Level =
      `org = $1 AND room_id IN (` +
      `SELECT id FROM rooms WHERE status <> $2 AND (` +
      `owner_id = $3 OR id IN (SELECT room_id FROM invites WHERE person_id = $3)` +
      `))`;

    const aliceShape = await manager.getOrCreateShape({
      schema: "public",
      table: "messages",
      where: where3Level,
      params: { "1": "o1", "2": "closed", "3": "alice" },
      replica: "default",
    });

    const bobShape = await manager.getOrCreateShape({
      schema: "public",
      table: "messages",
      where: where3Level,
      params: { "1": "o1", "2": "closed", "3": "bob" },
      replica: "default",
    });

    assert.notEqual(aliceShape.handle, bobShape.handle);

    // Verify initial snapshots are strictly isolated per tenant parameter $3
    const aliceInit = aliceShape
      .readChunk("-1", 100)!
      .entries.filter(isChangeMessage)
      .map((m) => m.value.id)
      .sort();
    assert.deepEqual(aliceInit, ["m1", "m2"]);

    const bobInit = bobShape
      .readChunk("-1", 100)!
      .entries.filter(isChangeMessage)
      .map((m) => m.value.id);
    assert.deepEqual(bobInit, ["m3"]);

    const aliceOffsetBefore = aliceShape.currentOffset;
    const bobOffsetBefore = bobShape.currentOffset;

    // Live WAL: grant Alice an invite to `r_bob_inv` -> moves `m3` into Alice's shape without affecting Bob!
    const newInvite = { id: "inv3", room_id: "r_bob_inv", person_id: "alice" };
    dbTables.invites!.rows.push(newInvite);
    await manager.applyTransaction({
      xid: 201,
      lsn: 150n,
      commitTimestampUs: 1000n,
      changes: [
        {
          kind: "insert",
          relation: invitesRel,
          newRow: newInvite,
        },
      ],
    });

    const aliceLive = aliceShape
      .readChunk(aliceOffsetBefore, 100)!
      .entries.filter(
        (m): m is Extract<typeof m, { value: Record<string, unknown> }> =>
          isChangeMessage(m) && m.headers.operation === "insert"
      );
    assert.deepEqual(
      aliceLive.map((m) => m.value.id),
      ["m3"]
    );

    const bobLive = bobShape
      .readChunk(bobOffsetBefore, 100)!
      .entries;
    assert.equal(bobLive.length, 0);

    // Revoke Alice's invite `inv3` -> emits move-out on Alice's shape only
    const aliceAfterMoveIn = aliceShape.currentOffset;
    dbTables.invites!.rows = dbTables.invites!.rows.filter(
      (r) => r.id !== "inv3"
    );
    await manager.applyTransaction({
      xid: 202,
      lsn: 160n,
      commitTimestampUs: 2000n,
      changes: [
        {
          kind: "delete",
          relation: invitesRel,
          oldRow: newInvite,
          keyRow: newInvite,
        },
      ],
    });

    const aliceMoveOut = aliceShape
      .readChunk(aliceAfterMoveIn, 100)!
      .entries;
    assert.equal(
      aliceMoveOut.some(
        (m) => isEventMessage(m) && m.headers.event === "move-out"
      ),
      true
    );

    // Ensure innermost `invites` dependency definitions carried remapped `$1`
    const invitesDefs = observedSnapshotDefs.filter(
      (d) => d.table === "invites"
    );
    assert.equal(invitesDefs.length, 2);
    assert.equal(invitesDefs[0]?.where, "person_id = $1");
    assert.deepEqual(invitesDefs[0]?.params, { "1": "alice" });
    assert.deepEqual(invitesDefs[1]?.params, { "1": "bob" });
  });
});
