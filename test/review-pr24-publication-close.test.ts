/**
 * PR #24 review: `close()` now rejects the waiters that were pending when it ran,
 * but a shape request that reaches `addShape()` after that (a request still in
 * flight during shutdown) queued a waiter that nothing would ever settle, because
 * `scheduleFlush()` returns early once the manager is closed.
 */
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { PublicationManager } from "../src/pg/publication-manager.ts";

describe("PublicationManager after close()", () => {
  it("addShape() rejects instead of hanging forever", async () => {
    // Nothing connects: the flush that would open a connection never runs.
    const manager = new PublicationManager({
      databaseUrl: "postgresql://postgres:password@127.0.0.1:1/unused",
      publicationName: "rv24_closed_publication",
    });
    await manager.close();

    let timer: ReturnType<typeof setTimeout> | undefined;
    const outcome = await Promise.race([
      manager
        .addShape("handle-1", { oid: 16400, schema: "public", table: "items" })
        .then(
          () => "resolved",
          () => "rejected"
        ),
      new Promise<string>((resolve) => {
        timer = setTimeout(() => resolve("still pending after 300ms"), 300);
      }),
    ]);
    clearTimeout(timer);
    assert.equal(outcome, "rejected");
  });
});
