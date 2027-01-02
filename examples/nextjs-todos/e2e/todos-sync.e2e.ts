import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  createTodoAction,
  deleteTodosAction,
  resetTodosSeedAction,
  updateTodoAction,
} from "../src/app/actions/todos.ts";
import { TodoPriority, TodoTag } from "../src/generated/prisma/browser.ts";
import {
  createTodosCollection,
  type TodosCollection,
} from "../src/lib/collections.ts";
import { createListToken, verifyListToken } from "../src/lib/list-auth.ts";
import { getPrisma } from "../src/lib/prisma.ts";
import {
  MAX_TITLE_LENGTH,
  resetRateLimiterForTests,
  WRITE_LIMIT_PER_LIST,
} from "../src/lib/rate-limit.ts";
import { seedListTodos } from "../src/lib/seed.ts";
import { INITIAL_SEED_TODOS } from "../src/lib/seed-data.ts";
import {
  startLocalSyncStack,
  type RunningLocalSyncStack,
} from "../scripts/sync-stack.ts";

describe("Next.js Todos: Prisma + Server Actions + TanStack DB + slipstream-ts", () => {
  let stack: RunningLocalSyncStack;
  let collectionA: TodosCollection;
  let collectionB: TodosCollection;
  let listA: { listId: string; token: string };
  let listB: { listId: string; token: string };

  before(async () => {
    resetRateLimiterForTests();
    stack = await startLocalSyncStack({
      slipstreamPort: 0,
      inMemory: true,
      forceEmbeddedPg: true,
    });

    listA = createListToken();
    listB = createListToken();
    await seedListTodos(listA.listId);
    await seedListTodos(listB.listId);

    collectionA = createTodosCollection({
      slipstreamUrl: stack.slipstreamUrl,
      listId: listA.listId,
      listToken: listA.token,
    });
    collectionB = createTodosCollection({
      slipstreamUrl: stack.slipstreamUrl,
      listId: listB.listId,
      listToken: listB.token,
    });
    await Promise.all([collectionA.preload(), collectionB.preload()]);
  });

  after(async () => {
    await Promise.all([collectionA?.cleanup(), collectionB?.cleanup()]);
    await new Promise((r) => setTimeout(r, 30));
    await stack?.stop();
  });

  it("rejects unauthenticated and forged token requests to /v1/query", async () => {
    const queryUrl = new URL("/v1/query", stack.slipstreamUrl);
    queryUrl.searchParams.set("sql", "SELECT id, title FROM todos");
    queryUrl.searchParams.set("offset", "-1");

    const unauthRes = await fetch(queryUrl);
    assert.equal(unauthRes.status, 401);

    const forgedRes = await fetch(queryUrl, {
      headers: { authorization: "Bearer deadbeefdeadbeef.00000000000000000000000000000000" },
    });
    assert.equal(forgedRes.status, 401);

    assert.equal(verifyListToken("invalid"), null);
    assert.equal(verifyListToken(`${listA.listId}.00000000000000000000000000000000`), null);
    assert.equal(verifyListToken(listA.token)?.listId, listA.listId);
  });

  it("preloads only the visitor's own private list into TanStack DB with Date fields", () => {
    assert.equal(collectionA.size, INITIAL_SEED_TODOS.length);
    assert.equal(collectionB.size, INITIAL_SEED_TODOS.length);

    for (const seeded of INITIAL_SEED_TODOS) {
      const idA = `${listA.listId}-${seeded.id}`;
      const idB = `${listB.listId}-${seeded.id}`;
      const itemA = collectionA.get(idA);
      assert.ok(itemA, `Expected seeded todo "${idA}" in list A`);
      assert.equal(itemA.list_id, listA.listId);
      assert.equal(itemA.title, seeded.title);
      assert.equal(itemA.completed, seeded.completed);
      assert.ok(
        itemA.created_at instanceof Date,
        "Expected timestamptz parser to hydrate created_at as Date"
      );
      assert.equal(collectionA.get(idB), undefined, "List A must not see list B rows");
      assert.equal(collectionB.get(idA), undefined, "List B must not see list A rows");
    }
  });

  it("persists optimistic insert, update (including tag), and delete via Prisma Server Actions + awaitTxId", async () => {
    const id = `${listA.listId}-tanstack-prisma-e2e`;

    const insertTx = collectionA.insert({
      id,
      list_id: listA.listId,
      title: "Verify Prisma Server Action + awaitTxId",
      completed: false,
      priority: TodoPriority.high,
      tag: TodoTag.Engine,
      created_at: new Date(),
    });
    await insertTx.when("settled");

    const inserted = collectionA.get(id);
    assert.ok(inserted);
    assert.equal(inserted.title, "Verify Prisma Server Action + awaitTxId");
    assert.equal(inserted.completed, false);
    assert.equal(collectionB.get(id), undefined, "Visitor A insert must not leak to Visitor B");

    const updateTx = collectionA.update(id, (draft) => {
      draft.completed = true;
      draft.priority = TodoPriority.low;
      draft.tag = TodoTag.Design;
    });
    await updateTx.when("settled");

    const updated = collectionA.get(id);
    assert.ok(updated);
    assert.equal(updated.completed, true);
    assert.equal(updated.priority, TodoPriority.low);
    assert.equal(updated.tag, TodoTag.Design);

    const deleteTx = collectionA.delete(id);
    await deleteTx.when("settled");

    assert.equal(collectionA.get(id), undefined);
    assert.equal(collectionA.size, INITIAL_SEED_TODOS.length);
  });

  it("blocks cross-list update, delete, and reset via Server Actions", async () => {
    const targetIdA = `${listA.listId}-todo-3`;
    const beforeTitle = collectionA.get(targetIdA)?.title;
    assert.ok(beforeTitle);

    await assert.rejects(
      () => updateTodoAction(targetIdA, { title: "Hijacked!" }, listB.token),
      /not found/i
    );
    await deleteTodosAction([targetIdA], listB.token);
    await resetTodosSeedAction(listB.token);

    const prisma = getPrisma();
    const stillThere = await prisma.todo.findFirst({
      where: { id: targetIdA, list_id: listA.listId },
    });
    assert.ok(stillThere, "Visitor A's todo must survive Visitor B's reset/delete attempts");
    assert.equal(stillThere.title, beforeTitle);

    const countA = await prisma.todo.count({ where: { list_id: listA.listId } });
    assert.equal(countA, INITIAL_SEED_TODOS.length);
  });

  it("enforces title length caps and per-list write rate limits", async () => {
    await assert.rejects(
      () =>
        createTodoAction(
          {
            id: `${listA.listId}-too-long`,
            title: "x".repeat(MAX_TITLE_LENGTH + 1),
          },
          listA.token
        ),
      /200 characters or fewer/i
    );

    const spamList = createListToken();
    resetRateLimiterForTests();
    for (let i = 0; i < WRITE_LIMIT_PER_LIST.limit; i++) {
      await deleteTodosAction([], spamList.token);
    }
    await assert.rejects(
      () => deleteTodosAction([], spamList.token),
      /Too many requests/i
    );
    resetRateLimiterForTests();
  });

  it("rolls back uncommitted writes when a Prisma transaction fails", async () => {
    const prisma = getPrisma();
    const beforeCount = await prisma.todo.count({ where: { list_id: listA.listId } });

    await assert.rejects(async () => {
      await prisma.$transaction(async (tx) => {
        await tx.todo.create({
          data: {
            id: "todo-should-rollback",
            list_id: listA.listId,
            title: "Should never persist",
            completed: false,
            priority: TodoPriority.medium,
            tag: TodoTag.Engine,
          },
        });
        throw new Error("Simulated failure after write");
      });
    }, /Simulated failure after write/);

    const afterCount = await prisma.todo.count({ where: { list_id: listA.listId } });
    assert.equal(afterCount, beforeCount);
    const ghost = await prisma.todo.findUnique({
      where: { id: "todo-should-rollback" },
    });
    assert.equal(ghost, null);
    assert.equal(collectionA.get("todo-should-rollback"), undefined);
  });

  it("handles empty DELETE predicates (WHERE 1=0) without deleting existing rows", async () => {
    const prisma = getPrisma();
    const beforeCount = await prisma.todo.count({ where: { list_id: listA.listId } });
    await deleteTodosAction([], listA.token);
    const afterCount = await prisma.todo.count({ where: { list_id: listA.listId } });
    assert.equal(afterCount, beforeCount);
  });

  it("clears completed todos in bulk via collection.delete(ids)", async () => {
    const completedIds = Array.from(collectionA.values())
      .filter((t) => t.completed)
      .map((t) => t.id);
    assert.ok(completedIds.length > 0);

    const bulkDeleteTx = collectionA.delete(completedIds);
    await bulkDeleteTx.when("settled");

    const activeExpected = INITIAL_SEED_TODOS.filter((t) => !t.completed).length;
    assert.equal(collectionA.size, activeExpected);
  });
});

describe("On-disk embedded LSN persistence across restarts", () => {
  it("continues syncing mutations after restarting against persisted SQLite files", async () => {
    resetRateLimiterForTests();
    const prevSecret = process.env.DEMO_LIST_SECRET;
    process.env.DEMO_LIST_SECRET = "e2e-restart-signing-secret";
    const tmpDir = fs.mkdtempSync(
      path.join(os.tmpdir(), "slipstream-nextjs-todos-restart-")
    );
    try {
      const list = createListToken();
      const stack1 = await startLocalSyncStack({
        slipstreamPort: 0,
        inMemory: false,
        forceEmbeddedPg: true,
        dataDir: tmpDir,
      });
      await seedListTodos(list.listId);

      const col1 = createTodosCollection({
        slipstreamUrl: stack1.slipstreamUrl,
        listId: list.listId,
        listToken: list.token,
      });
      await col1.preload();
      assert.equal(col1.size, INITIAL_SEED_TODOS.length);
      await col1.cleanup();
      await new Promise((r) => setTimeout(r, 20));
      await stack1.stop();

      // Restart against the same on-disk todos-pg.sqlite + shapes.sqlite
      const stack2 = await startLocalSyncStack({
        slipstreamPort: 0,
        inMemory: false,
        forceEmbeddedPg: true,
        dataDir: tmpDir,
      });

      const col2 = createTodosCollection({
        slipstreamUrl: stack2.slipstreamUrl,
        listId: list.listId,
        listToken: list.token,
      });
      await col2.preload();

      const targetId = `${list.listId}-todo-3`;
      const { txid } = await updateTodoAction(
        targetId,
        { title: "Updated after restart" },
        list.token
      );
      await col2.utils.awaitTxId(txid, 3000);
      assert.equal(col2.get(targetId)?.title, "Updated after restart");

      await col2.cleanup();
      await new Promise((r) => setTimeout(r, 20));
      await stack2.stop();
    } finally {
      if (prevSecret === undefined) {
        delete process.env.DEMO_LIST_SECRET;
      } else {
        process.env.DEMO_LIST_SECRET = prevSecret;
      }
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
