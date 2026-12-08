import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { Shape, ShapeStream } from "@electric-sql/client";
import {
  clearCompletedTodos,
  createTodo,
  deleteTodo,
  updateTodo,
} from "../src/lib/db.ts";
import { INITIAL_SEED_TODOS } from "../src/lib/seed-data.ts";
import type { Todo } from "../src/lib/types.ts";
import {
  startLocalSyncStack,
  type RunningLocalSyncStack,
} from "../scripts/sync-stack.ts";

async function waitForShape(
  shape: Shape<Todo>,
  predicate: (rows: Todo[]) => boolean,
  timeoutMs = 4000
): Promise<Todo[]> {
  if (predicate(shape.currentRows)) {
    return shape.currentRows;
  }
  return new Promise<Todo[]>((resolve, reject) => {
    const timer = setTimeout(() => {
      unsubscribe();
      reject(
        new Error(
          `Timed out waiting for shape state (current rows: ${shape.currentRows.length})`
        )
      );
    }, timeoutMs);

    const unsubscribe = shape.subscribe(({ rows }) => {
      if (predicate(rows)) {
        clearTimeout(timer);
        unsubscribe();
        resolve(rows);
      }
    });
  });
}

describe("Next.js Todos + electric-ts real-time sync", () => {
  let stack: RunningLocalSyncStack;
  let controller: AbortController;
  let shape: Shape<Todo>;

  before(async () => {
    stack = await startLocalSyncStack({
      electricPort: 0,
      inMemory: true,
      forceEmbeddedPg: true,
    });

    controller = new AbortController();
    const stream = new ShapeStream<Todo>({
      url: `${stack.electricUrl}/v1/shape`,
      params: { table: "todos" },
      liveSse: true,
      signal: controller.signal,
    });
    shape = new Shape<Todo>(stream);
  });

  after(async () => {
    controller?.abort();
    shape?.unsubscribeAll();
    await new Promise((r) => setTimeout(r, 30));
    await stack?.stop();
  });

  it("streams all seeded todos on initial snapshot", async () => {
    const rows = await shape.rows;
    assert.equal(rows.length, INITIAL_SEED_TODOS.length);
    const titles = new Set(rows.map((r) => r.title));
    for (const seeded of INITIAL_SEED_TODOS) {
      assert.ok(
        titles.has(seeded.title),
        `Expected seeded todo "${seeded.title}"`
      );
    }
  });

  it("streams live INSERT, UPDATE, and DELETE mutations over SSE", async () => {
    const created = await createTodo({
      title: "Verify live SSE sync end-to-end",
      priority: "high",
      tag: "Engine",
    });

    const afterInsert = await waitForShape(shape, (rows) =>
      rows.some((r) => r.id === created.id)
    );
    const syncedInsert = afterInsert.find((r) => r.id === created.id)!;
    assert.equal(syncedInsert.title, "Verify live SSE sync end-to-end");
    assert.equal(Boolean(syncedInsert.completed), false);

    await updateTodo(created.id, { completed: true });
    await waitForShape(shape, (rows) =>
      rows.some(
        (r) =>
          r.id === created.id &&
          (r.completed === true || String(r.completed) === "true")
      )
    );

    await deleteTodo(created.id);
    const afterDelete = await waitForShape(
      shape,
      (rows) => !rows.some((r) => r.id === created.id)
    );
    assert.equal(afterDelete.length, INITIAL_SEED_TODOS.length);
  });

  it("clears completed todos in bulk", async () => {
    await clearCompletedTodos();
    const activeExpected = INITIAL_SEED_TODOS.filter((t) => !t.completed).length;
    const rows = await waitForShape(
      shape,
      (r) => r.length === activeExpected
    );
    assert.equal(rows.length, activeExpected);
  });
});
