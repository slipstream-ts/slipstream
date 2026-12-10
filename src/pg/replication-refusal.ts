/**
 * Postgres can accept ordinary connections and still turn the replication connection
 * away (issue #142). Queries work, so every startup check passes, and the one line
 * the retry loop logs gives the SQLSTATE but not what to do about it. This module
 * recognises the refusals that retrying alone may never fix and says what to change.
 */

/** A next step for a refused replication connection, or undefined for other errors. */
export function replicationRefusalHint(err: unknown): string | undefined {
  const msg = err instanceof Error ? err.message : String(err);
  if (/max_wal_senders/i.test(msg)) {
    return (
      "Every walsender of this Postgres is in use (replicas and other replication " +
      "clients count). Free one or raise max_wal_senders. Syncing starts by itself " +
      "once one is free."
    );
  }
  if (
    /unsupported startup parameter:? *"?replication/i.test(msg) ||
    (/\(08P01\)/.test(msg) && /replication/i.test(msg))
  ) {
    return (
      "DATABASE_URL seems to point at a connection pooler (PgBouncer, or the pooled " +
      "URL of a hosted Postgres) that does not pass replication connections. Use the " +
      "direct connection URL of the database."
    );
  }
  return undefined;
}

export interface ReplicationRefusalLine {
  level: "error";
  msg: string;
  error: string;
  hint: string;
}

/**
 * Decides when a refusal is worth an error line of its own. The retry loop already
 * logs every attempt as a warning, so the hint is printed when the cause is new and
 * then again every `repeatAfterMs` for as long as it lasts, not on every attempt.
 */
export class ReplicationRefusalReporter {
  private readonly repeatAfterMs: number;
  private readonly now: () => number;
  private lastHint: string | undefined;
  private lastAt = 0;

  constructor(opts: { repeatAfterMs?: number; now?: () => number } = {}) {
    this.repeatAfterMs = opts.repeatAfterMs ?? 5 * 60_000;
    this.now = opts.now ?? (() => performance.now());
  }

  /** Logs the line for this failed attempt, if it is due one. */
  log(err: unknown, write: (line: string) => void = console.error): void {
    const line = this.note(err);
    if (line) write(JSON.stringify(line));
  }

  /** The line to log for this failed attempt, if any. */
  note(err: unknown): ReplicationRefusalLine | undefined {
    const hint = replicationRefusalHint(err);
    if (!hint) {
      this.lastHint = undefined;
      return undefined;
    }
    const now = this.now();
    if (hint === this.lastHint && now - this.lastAt < this.repeatAfterMs) {
      return undefined;
    }
    this.lastHint = hint;
    this.lastAt = now;
    return {
      level: "error",
      msg: "Postgres refuses the replication connection; still retrying",
      error: err instanceof Error ? err.message : String(err),
      hint,
    };
  }
}
