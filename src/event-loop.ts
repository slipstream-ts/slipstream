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

/** What a `TurnBudget` tells its owner about the runs it times. */
export interface TurnBudgetHooks {
  /** The run used its budget and is about to give the event loop a turn with work left. */
  onYield?(): void;
  /**
   * The event loop had a turn that the run did not ask for: the caller waited for
   * input, so whatever it was working through has run out.
   */
  onIdleTurn?(): void;
}

export class TurnBudget {
  private readonly budgetMs: number;
  private readonly hooks: TurnBudgetHooks | undefined;
  /** When the current run began, or -1 when the event loop has had a turn since. */
  private busySince = -1;
  /** True while `yield()` waits, so that its own turn is not taken for an idle one. */
  private yielding = false;
  private readonly markTurn = (): void => {
    this.busySince = -1;
    if (!this.yielding) this.hooks?.onIdleTurn?.();
  };

  /** `budgetMs <= 0` turns yielding off. */
  constructor(budgetMs: number = DEFAULT_TURN_BUDGET_MS, hooks?: TurnBudgetHooks) {
    this.budgetMs = budgetMs;
    this.hooks = hooks;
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
    this.hooks?.onYield?.();
    this.yielding = true;
    try {
      await nextEventLoopTurn();
    } finally {
      this.yielding = false;
    }
    this.busySince = -1;
    // With hooks, time the work that follows as a new run right away: if the caller
    // goes on to wait for input instead, that wait is then seen as an idle turn.
    if (this.hooks) this.due();
  }

  /** Yields if the run has used its budget. */
  async yieldIfDue(): Promise<void> {
    if (this.due()) await this.yield();
  }
}

/**
 * How long a reader may be held back while the replication stream has a backlog: the
 * most a held answer is delayed, and so about how often waiting clients are answered
 * while a burst is applied.
 */
export const DEFAULT_BACKLOG_HOLD_MS = 30;

/**
 * Lets live readers (long-polls and event streams of shapes and live queries) wait
 * while the replication loop works through a backlog of WAL, so that one answer
 * carries many transactions instead of one.
 *
 * Without it, once the replication loop yields during a burst (`TurnBudget`), every
 * client is answered on every turn: it gets the transaction or two applied since its
 * last request, comes straight back, and is answered again on the next turn. With many
 * clients that is most of the server's work, and the burst drains far more slowly.
 *
 * The replication loop reports `noteBacklog()` whenever it gives up a turn with frames
 * still queued, and `noteCaughtUp()` when it next has to wait for input. While there is
 * a backlog, `hold()` returns a promise that every reader in the same window shares; it
 * resolves `holdMs` after the window opened, or as soon as the backlog is gone. With no
 * backlog `hold()` returns null and readers answer at once, as before.
 *
 * Holding only decides when a reader looks at the log. What it reads, and the
 * `up-to-date` it sends, are worked out after the hold exactly as without it, so whole
 * transactions in commit order are all a client can see.
 */
export class BacklogPacer {
  readonly holdMs: number;
  private backlogged = false;
  private lastBacklogAt = 0;
  private window: {
    readonly promise: Promise<void>;
    readonly release: () => void;
    readonly timer: ReturnType<typeof setTimeout>;
  } | null = null;

  /** `holdMs <= 0` turns holding off. */
  constructor(holdMs: number = DEFAULT_BACKLOG_HOLD_MS) {
    this.holdMs = holdMs;
  }

  /** The replication loop is giving up a turn with work still queued. */
  noteBacklog(): void {
    this.backlogged = true;
    this.lastBacklogAt = performance.now();
  }

  /** The replication loop waited for input: it has caught up. Releases held readers. */
  noteCaughtUp(): void {
    if (!this.backlogged) return;
    this.backlogged = false;
    this.release();
  }

  /** True while the replication loop is working through a backlog. */
  get active(): boolean {
    if (!this.backlogged || this.holdMs <= 0) return false;
    // A backlog is reported at least once per turn budget. If none has been for a
    // while (the stream ended, or the loop is stuck on something else), stop holding.
    if (performance.now() - this.lastBacklogAt > this.holdMs * 2) {
      this.backlogged = false;
      this.release();
      return false;
    }
    return true;
  }

  /**
   * Null when readers should go ahead now; otherwise a promise to wait for before
   * reading. It never rejects and resolves within `holdMs`.
   */
  hold(): Promise<void> | null {
    if (!this.active) return null;
    if (this.window === null) {
      let release!: () => void;
      const promise = new Promise<void>((resolve) => {
        release = resolve;
      });
      const timer = setTimeout(() => this.release(), this.holdMs);
      timer.unref?.();
      this.window = { promise, release, timer };
    }
    return this.window.promise;
  }

  private release(): void {
    const window = this.window;
    if (window === null) return;
    this.window = null;
    clearTimeout(window.timer);
    window.release();
  }
}
