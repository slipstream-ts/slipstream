/**
 * After a restart, shapes of one table share the parsed columns and schema. Nothing may
 * change them: here they are frozen, so an attempt throws.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import {
  answerOf,
  catchUp,
  itemsRel,
  newClient,
  snapshotProvider,
  startServer,
  subscriptionOf,
  SUBSCRIPTIONS,
  tablesAfter,
  TRANSACTIONS,
} from "./creation-crash-fixture.ts";

function deepFreeze<T>(value: T): T {
  if (value && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    Object.values(value).forEach(deepFreeze);
  }
  return value;
}

/** Makes every store freeze what it shares, as soon as it is parsed. Returns the undo. */
function freezeShared(): () => void {
  const proto = SqliteShapeLogStore.prototype as unknown as {
    parseShared(json: string): unknown;
  };
  const parse = proto.parseShared;
  proto.parseShared = function (json) {
    return deepFreeze(parse.call(this, json));
  };
  return () => {
    proto.parseShared = parse;
  };
}

describe("shapes of one table after a restart", () => {
  it("share its columns, and can still change on their own", async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "shared-columns-"));
    const dbFile = path.join(dir, "db.sqlite");
    const clients = SUBSCRIPTIONS.map((s) => newClient(s.name));
    const where = encodeURIComponent("tenant = 'b'");
    let unfreeze = () => {};
    try {
      const first = await startServer(dbFile, snapshotProvider(() => 0));
      for (const c of clients) await catchUp(first.server.url, c);
      const res = await fetch(`${first.server.url}/v1/shape?table=items&offset=-1&where=${where}`);
      await res.arrayBuffer();
      const other = res.headers.get("electric-handle")!;
      await first.server.stop();

      // Before the start, so that the restored queries hold the frozen objects too.
      unfreeze = freezeShared();
      const provider = snapshotProvider(() => 0);
      const { server, store } = await startServer(dbFile, provider);
      try {
        const shape = clients[0]!.handle!;
        const a = store.getShapeMeta(shape)!;
        const b = store.getShapeMeta(other)!;
        assert.equal(a.relation!.columns, b.relation!.columns);
        assert.equal(a.schema, b.schema);
        assert.notEqual(a.relation, b.relation);

        const live = server.liveQueryManager;
        for (const [i, tx] of TRANSACTIONS.entries()) {
          live.applyTransaction(tx);
          for (const c of clients) {
            await catchUp(server.url, c);
            assert.deepEqual(answerOf(c), subscriptionOf(c).expected(tablesAfter(i + 1)), c.name);
            assert.equal(c.refetches, 0);
          }
        }
        assert.equal(provider.calls, 0);
        store.compact(shape);

        // A partition adopted by one shape is not taken over by the other.
        a.relation!.children = [{ oid: 9, schema: "public", table: "items_p1" }];
        assert.equal(b.relation!.children, undefined);
        assert.deepEqual(b.relation, itemsRel);
      } finally {
        await server.stop();
      }

      // A server's restored queries read their relations from their own state. An embedded
      // `ShapeManager` restores shapes from the shared objects themselves.
      const embedded = new SqliteShapeLogStore(dbFile);
      try {
        const manager = new ShapeManager({ store: embedded, snapshotProvider: provider });
        const live = manager.liveQueryManager;
        const inUse = live.relationsInUse();
        assert.ok(inUse.length >= 2);
        assert.ok(inUse.every((r) => Object.isFrozen(r.columns)), "restored from the shared columns");
        live.applyTransaction({
          xid: 900,
          lsn: 9000n,
          commitTimestampUs: 9n,
          changes: [{
            kind: "insert",
            relation: itemsRel,
            newRow: { id: "90", tenant: "b", val: "1" },
          }],
        });
        assert.ok([...embedded.getAllRowStates(other).values()].some((r) => String(r.id) === "90"));
        embedded.compact(other);
      } finally {
        embedded.close();
      }
    } finally {
      unfreeze();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
