import type { LiveQueryManager } from "../live/live-query-manager.ts";
import type { CommittedTransaction } from "../types.ts";
import type { ShapeManager } from "./shape-manager.ts";

/**
 * Applies one committed WAL transaction to everything that stores it: the shapes,
 * the live queries and the saved replication position.
 *
 * All three go into ONE store transaction. The position is what replication resumes
 * from after a restart, so whatever is stored together with it is exactly what
 * Postgres will not send again. Storing the live queries in a second transaction
 * (as this used to) leaves a window in which a crash keeps the position without the
 * live queries' share of the commit: Postgres never resends it, clients keep their
 * handles and offsets, and their answers differ from Postgres for good (#95).
 *
 * With one transaction a crash leaves either
 * - nothing of the commit, and Postgres resends it to shapes and live queries alike, or
 * - all of it, and Postgres resumes after it,
 * so every stored commit is applied to every shape and live query exactly once.
 *
 * Failures that are not crashes keep the same guarantee:
 * - one shape or one live query fails: it alone is dropped (`409 must-refetch`), as
 *   before, and the commit is stored for everyone else;
 * - the live query pass fails as a whole: every live query is dropped, the shapes
 *   and the position still commit (`LiveQueryManager.applyTransactionInStoreTx`);
 * - the store transaction itself fails (disk full, I/O error): nothing is stored,
 *   the shapes it touched are dropped by `ShapeManager`, the live queries by
 *   `handleFailedStoreCommit`, and the error ends the replication stream so that
 *   the reconnect asks Postgres for the commit again.
 *
 * Shape work that needs Postgres (subquery move-ins) still runs after the store
 * transaction, which is what the returned promise waits for.
 */
export function applyWalCommit(
  shapeManager: ShapeManager,
  liveQueryManager: LiveQueryManager,
  tx: CommittedTransaction
): void | Promise<void> {
  let liveQueriesApplied = false;
  try {
    return shapeManager.applyTransaction(tx, () => {
      liveQueriesApplied = true;
      liveQueryManager.applyTransactionInStoreTx(tx);
    });
  } catch (err) {
    if (liveQueriesApplied) {
      liveQueryManager.handleFailedStoreCommit(tx, err);
    }
    throw err;
  }
}
