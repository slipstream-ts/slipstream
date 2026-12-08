import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { TodoPriority, TodoTag } from "../src/generated/prisma/browser.ts";
import {
  createTodosCollection,
  type TodosCollection,
} from "../src/lib/collections.ts";
import { INITIAL_SEED_TODOS } from "../src/lib/seed-data.ts";
import {
  startLocalSyncStack,
  type RunningLocalSyncStack,
} from "../scripts/sync-stack.ts";

describe("Next.js Todos: Prisma + Server Actions + TanStack DB + electric-ts", () => {
  let stack: RunningLocalSyncStack;
  let collection: TodosCollection;

  before(async () => {
    stack = await startLocalSyncStack({
      electricPort: 0,
      inMemory: true,
      forceEmbeddedPg: true,
    });

    collection = createTodosCollection({
      shapeUrl: `${stack.electricUrl}/v1/shape`,
    });
    await collection.preload();
  });

  after(async () => {
    await collection?.cleanup();
    await new Promise((r) => setTimeout(r, 30));
    await stack?.stop();
  });

  it("preloads all Prisma-seeded todos into the TanStack DB collection with Date fields", () => {
    assert.equal(collection.size, INITIAL_SEED_TODOS.length);
    for (const seeded of INITIAL_SEED_TODOS) {
      const item = collection.get(seeded.id);
      assert.ok(item, `Expected seeded todo "${seeded.id}" in collection`);
      assert.equal(item.title, seeded.title);
      assert.equal(item.completed, seeded.completed);
      assert.ok(
        item.created_at instanceof Date,
        "Expected timestamptz parser to hydrate created_at as Date"
      );
    }
  });

  it("persists optimistic insert, update, and delete via Prisma Server Actions + awaitTxId", async () => {
    const id = "todo-tanstack-prisma-e2e";

    const insertTx = collection.insert({
      id,
      title: "Verify Prisma Server Action + awaitTxId",
      completed: false,
      priority: TodoPriority.high,
      tag: TodoTag.Engine,
      created_at: new Date(),
    });
    await insertTx.when("settled");

    const inserted = collection.get(id);
    assert.ok(inserted);
    assert.equal(inserted.title, "Verify Prisma Server Action + awaitTxId");
    assert.equal(inserted.completed, false);

    const updateTx = collection.update(id, (draft) => {
      draft.completed = true;
      draft.priority = TodoPriority.low;
      draft.tag = TodoTag.Design;
    });
    await updateTx.when("settled");

    const updated = collection.get(id);
    assert.ok(updated);
    assert.equal(updated.completed, true);
    assert.equal(updated.priority, TodoPriority.low);
    assert.equal(updated.tag, TodoTag.Design);

    const deleteTx = collection.delete(id);
    await deleteTx.when("settled");

    assert.equal(collection.get(id), undefined);
    assert.equal(collection.size, INITIAL_SEED_TODOS.length);
  });

  it("clears completed todos in bulk via collection.delete(ids)", async () => {
    const completedIds = Array.from(collection.values())
      .filter((t) => t.completed)
      .map((t) => t.id);
    assert.ok(completedIds.length > 0);

    const bulkDeleteTx = collection.delete(completedIds);
    await bulkDeleteTx.when("settled");

    const activeExpected = INITIAL_SEED_TODOS.filter((t) => !t.completed).length;
    assert.equal(collection.size, activeExpected);
  });
});
