/**
 * Tells storage failures (a full volume, an I/O error) apart from everything else.
 *
 * These are the server's condition, not the client's: while they last, requests are
 * answered 503 with Retry-After and `/v1/health` reports `storage_unavailable` (#130).
 */

/** SQLite primary result codes (https://sqlite.org/rescode.html). */
const SQLITE_IOERR = 10;
const SQLITE_FULL = 13;

/** The text SQLite gives these codes, for errors that lost their `errcode` on the way. */
const STORAGE_MESSAGE = /(?:^|: )(?:database or disk is full|disk I\/O error)$/;

/**
 * SQLite rolled the open transaction back by itself, which it does after SQLITE_FULL,
 * SQLITE_IOERR or SQLITE_NOMEM, and the error that caused it was caught on the way.
 * Thrown instead of COMMIT or RELEASE, which would fail with "no transaction is active".
 */
export class SqliteTransactionLostError extends Error {
  constructor() {
    super("SQLite rolled back the transaction by itself after a write failed (storage full or I/O error)");
    this.name = "SqliteTransactionLostError";
  }
}

/**
 * Whether `err` (or an error it wraps as `cause`) is SQLite failing to write: SQLITE_FULL,
 * or SQLITE_IOERR with any extended code. Both `node:sqlite` on Node and Bun set
 * `errcode` on the error they throw.
 */
export function isStorageWriteError(err: unknown): boolean {
  for (let depth = 0; depth < 5 && err instanceof Error; depth++) {
    if (err instanceof SqliteTransactionLostError) return true;
    const errcode = (err as { errcode?: unknown }).errcode;
    if (typeof errcode === "number") {
      const primary = errcode & 0xff;
      return primary === SQLITE_FULL || primary === SQLITE_IOERR;
    }
    // Postgres errors can quote anything a client sent; never read their text.
    if (/^Postgres query error \(/.test(err.message)) return false;
    if (STORAGE_MESSAGE.test(err.message)) return true;
    err = err.cause;
  }
  return false;
}
