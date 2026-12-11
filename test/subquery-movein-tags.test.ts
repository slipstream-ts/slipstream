/**
 * A subquery move-in can find a row the shape already holds under a different subquery
 * value: the row changed tenant in Postgres, and the move-in query for the new tenant sees
 * it before (or instead of) the row's own WAL update. The move-in then re-tags the row,
 * and the message must tell the client which tag it lost. Otherwise the client keeps the
 * old tag, and when the new tenant later moves out the row stays on the client for good.
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer } from "../src/http/server.ts";
import { isChangeMessage, type RelationInfo, type RowData, type ShapeLogMessage } from "../src/types.ts";

const text = (name: string, isKey = false) => ({
  name,
  typeOid: 25,
  typeName: "text",
  typeMod: -1,
  isKey,
  ...(isKey ? { pkIndex: 0, notNull: true } : {}),
});
const tenantsRel: RelationInfo = {
  oid: 7001,
  schema: "public",
  table: "tenants",
  replicaIdentity: "f",
  columns: [text("id", true), text("active")],
};
const itemsRel: RelationInfo = {
  oid: 7002,
  schema: "public",
  table: "items",
  replicaIdentity: "f",
  columns: [text("id", true), text("tenant"), text("title")],
};

describe("subquery move-in of a row the shape already holds", () => {
  it("removes the row's old tag, so a later move-out removes the row", async () => {
    const db: Record<string, { rel: RelationInfo; rows: RowData[] }> = {
      tenants: {
        rel: tenantsRel,
        rows: [
          { id: "a", active: "t" },
          { id: "b", active: "f" },
        ],
      },
      items: {
        rel: itemsRel,
        rows: [
          { id: "i-1", tenant: "a", title: "moves from a to b" },
          { id: "i-2", tenant: "a", title: "stays in a" },
        ],
      },
    };

    const server = await startElectricServer({
      listenHttp: false,
      livePollTimeoutMs: 200,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          const entry = db[def.table]!;
          return { relation: entry.rel, lsn: 10n, rows: entry.rows.map((r) => ({ ...r })) };
        },
      },
    });
    const stream = new ShapeStream({
      url: "http://localhost:3000/v1/shape",
      params: { table: "items", where: "tenant IN (SELECT id FROM tenants WHERE active = true)" },
      fetchClient: (input, init) => server.handler(new Request(input, init)),
    });
    const shape = new Shape(stream);
    const log: ShapeLogMessage[] = [];
    stream.subscribe((msgs) => {
      log.push(...msgs);
    });
    const ids = () => shape.currentRows.map((r) => r.id).sort();
    const waitUntil = async (what: string, fn: () => boolean) => {
      const deadline = Date.now() + 2000;
      while (Date.now() < deadline) {
        if (fn()) return;
        await new Promise((r) => setTimeout(r, 15));
      }
      assert.fail(`timed out waiting for ${what}; client rows: ${JSON.stringify(shape.currentRows)}`);
    };
    const tenantUpdate = (lsn: bigint, id: string, from: string, to: string) =>
      server.shapeManager.applyTransaction({
        xid: Number(lsn),
        lsn,
        commitTimestampUs: lsn * 1000n,
        changes: [
          {
            kind: "update",
            relation: tenantsRel,
            oldRow: { id, active: from },
            keyRow: null,
            newRow: { id, active: to },
            unchangedToastColumns: new Set(),
          },
        ],
      });

    try {
      await shape.rows;
      assert.deepEqual(ids(), ["i-1", "i-2"]);
      const tagOfA = log.find((m) => isChangeMessage(m) && m.value.id === "i-1");
      assert.ok(tagOfA && isChangeMessage(tagOfA) && tagOfA.headers.tags?.length === 1);
      const [oldTag] = tagOfA.headers.tags!;

      // In Postgres, i-1 has already moved to tenant b when tenant b switches on, so the
      // move-in query for b returns it while the shape still holds it under tenant a.
      db.items!.rows[0]!.tenant = "b";
      db.tenants!.rows[1]!.active = "t";
      await tenantUpdate(20n, "b", "f", "t");

      await waitUntil("the move-in to re-tag i-1", () =>
        log.some((m) => isChangeMessage(m) && m.value.id === "i-1" && m.value.tenant === "b")
      );
      const moveIn = log.find((m) => isChangeMessage(m) && m.value.id === "i-1" && m.value.tenant === "b");
      assert.ok(moveIn && isChangeMessage(moveIn));
      assert.equal(moveIn.headers.tags?.length, 1);
      assert.notEqual(moveIn.headers.tags![0], oldTag, "i-1 is now tagged for tenant b");
      // The tags it lost come in their own message just before (the TanStack client adds a
      // message's tags before it removes its removed_tags).
      const removal = log[log.indexOf(moveIn) - 1];
      assert.ok(removal && isChangeMessage(removal) && removal.key === moveIn.key);
      assert.deepEqual(removal.headers.removed_tags, [oldTag], "and the message before drops its tenant a tag");
      assert.equal(removal.headers.tags, undefined);
      assert.equal(moveIn.headers.removed_tags, undefined);
      assert.deepEqual(ids(), ["i-1", "i-2"]);

      // Tenant b switches off again: i-1 belongs to no active tenant and must go.
      db.tenants!.rows[1]!.active = "f";
      await tenantUpdate(30n, "b", "t", "f");
      await waitUntil("i-1 to leave with tenant b", () => !ids().includes("i-1"));
      assert.deepEqual(ids(), ["i-2"]);
    } finally {
      shape.unsubscribe();
      stream.stop();
      await server.stop();
    }
  });
});
