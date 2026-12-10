/**
 * Cooperative yielding for long runs of work on the main thread.
 *
 * Work that is chained through promises (`await` on values that are already there)
 * runs entirely in the microtask queue, so Node never gets back to the event loop to
 * accept connections, read sockets or answer requests until the whole run is done.
 * The replication loop is the main example: while Postgres has frames queued, every
 * `await nextFrame()` resolves at once, and a burst of WAL can hold the loop for as
 * long as it takes to apply.
 *
 * `TurnBudget` notices such runs and hands the event loop a turn once one has gone on
 * for `budgetMs`. Callers only ask for a turn at points where their loop already gives
 * way whenever it has to wait for input, so yielding there adds no new interleaving.
 */

/** How long a run of work may keep the event loop before it lets other work in. */
export const DEFAULT_TURN_BUDGET_MS = 10;

/** Resolves after the event loop has run its I/O and timer callbacks once. */
export function nextEventLoopTurn(): Promise<void> {
  return new Promise<void>((resolve) => {
    if (typeof setImmediate === "function") {
      setImmediate(resolve);
    } else {
      setTimeout(resolve, 0);
    }
  });
}

export class TurnBudget {
  private readonly budgetMs: number;
  /** When the current run began, or -1 when the event loop has had a turn since. */
  private busySince = -1;
  private readonly markTurn = (): void => {
    this.busySince = -1;
  };

  /** `budgetMs <= 0` turns yielding off. */
  constructor(budgetMs: number = DEFAULT_TURN_BUDGET_MS) {
    this.budgetMs = budgetMs;
  }

  /**
   * True once the current run has kept the event loop for the whole budget. Cheap
   * enough to call for every unit of work.
   *
   * The first call of a run schedules a check-phase callback that marks the end of the
   * run. If the caller waits for I/O in between, that callback fires on its own and
   * the next call starts a fresh run, so a caller that already yields is never asked
   * to yield again.
   */
  due(): boolean {
    if (this.budgetMs <= 0) return false;
    const now = performance.now();
    if (this.busySince < 0) {
      this.busySince = now;
      if (typeof setImmediate === "function") {
        setImmediate(this.markTurn);
      } else {
        setTimeout(this.markTurn, 0);
      }
      return false;
    }
    return now - this.busySince >= this.budgetMs;
  }

  /** Waits for the next event loop turn. The run ends with it. */
  async yield(): Promise<void> {
    await nextEventLoopTurn();
    this.busySince = -1;
  }

  /** Yields if the run has used its budget. */
  async yieldIfDue(): Promise<void> {
    if (this.due()) await this.yield();
  }
}
