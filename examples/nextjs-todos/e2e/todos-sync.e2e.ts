import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  deleteTodosAction,
  updateTodoAction,
} from "../src/app/actions/todos.ts";
import { TodoPriority, TodoTag } from "../src/generated/prisma/browser.ts";
import {
  createTodosCollection,
  type TodosCollection,
} from "../src/lib/collections.ts";
import { getPrisma } from "../src/lib/prisma.ts";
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

  it("persists optimistic insert, update (including tag), and delete via Prisma Server Actions + awaitTxId", async () => {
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

  it("rolls back uncommitted writes when a Prisma transaction fails", async () => {
    const prisma = getPrisma();
    const beforeCount = await prisma.todo.count();

    await assert.rejects(async () => {
      await prisma.$transaction(async (tx) => {
        await tx.todo.create({
          data: {
            id: "todo-should-rollback",
            title: "Should never persist",
            completed: false,
            priority: TodoPriority.medium,
            tag: TodoTag.Engine,
          },
        });
        throw new Error("Simulated failure after write");
      });
    }, /Simulated failure after write/);

    const afterCount = await prisma.todo.count();
    assert.equal(afterCount, beforeCount);
    const ghost = await prisma.todo.findUnique({
      where: { id: "todo-should-rollback" },
    });
    assert.equal(ghost, null);
    assert.equal(collection.get("todo-should-rollback"), undefined);
  });

  it("settles a trimmed title without a phantom sync event", { timeout: 5000 }, async () => {
    const { id, title } = INITIAL_SEED_TODOS[0]!;
    const edit = collection.update(id, draft => { draft.title = title + " "; });
    await edit.when("settled");
    assert.equal(collection.get(id)?.title, title);
  });

  it("handles empty DELETE predicates (WHERE 1=0) without deleting existing rows", async () => {
    const prisma = getPrisma();
    const beforeCount = await prisma.todo.count();
    assert.equal((await deleteTodosAction([])).collectionChanged, false);
    const afterCount = await prisma.todo.count();
    assert.equal(afterCount, beforeCount);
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

describe("On-disk embedded LSN persistence across restarts", () => {
  it("continues syncing mutations after restarting against persisted SQLite files", async () => {
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "electric-nextjs-todos-restart-")
    );
    try {
      const stack1 = await startLocalSyncStack({
        electricPort: 0,
        inMemory: false,
        forceEmbeddedPg: true,
        dataDir: tmpDir,
      });

      const col1 = createTodosCollection({
        shapeUrl: `${stack1.electricUrl}/v1/shape`,
      });
      await col1.preload();
      assert.equal(col1.size, INITIAL_SEED_TODOS.length);
      await col1.cleanup();
      await new Promise((r) => setTimeout(r, 20));
      await stack1.stop();

      // Restart against the same on-disk todos-pg.sqlite + shapes.sqlite
      const stack2 = await startLocalSyncStack({
        electricPort: 0,
        inMemory: false,
        forceEmbeddedPg: true,
        dataDir: tmpDir,
      });

      const col2 = createTodosCollection({
        shapeUrl: `${stack2.electricUrl}/v1/shape`,
      });
      await col2.preload();

      const { txid } = await updateTodoAction("todo-3", {
        title: "Updated after restart",
      });
      await col2.utils.awaitTxId(txid, 3000);
      assert.equal(col2.get("todo-3")?.title, "Updated after restart");

      await col2.cleanup();
      await new Promise((r) => setTimeout(r, 20));
      await stack2.stop();
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
