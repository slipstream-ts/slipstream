import { PostgresQueryError } from "./wire.ts";

/** SQLSTATE classes and codes that mean "try again", not "your request is wrong". */
const TRANSIENT_SQLSTATE =
  /^(?:08...|53...|57...|40001|40P01|55P03|55006)$/;

/** Connection-level failures, as thrown by `src/pg/wire.ts`, node:net and the snapshot worker. */
const TRANSIENT_CONNECTION_MESSAGE =
  /stream ended by server|socket closed|socket is not open|is not connected|closed connection|Snapshot worker exited|PostgresSnapshotProvider closed|PublicationManager closed|\bE(?:CONNRESET|CONNREFUSED|CONNABORTED|PIPE|TIMEDOUT|HOSTUNREACH|NETUNREACH|NOTFOUND|AI_AGAIN)\b/i;

/**
 * True when creating a shape failed because Postgres could not be reached or was shutting
 * down, restarting or out of connections, rather than because of the shape definition.
 * Errors that cross the snapshot worker boundary arrive as plain `Error`s, so the SQLSTATE
 * is also read from the `Postgres query error (XXXXX): ...` message.
 */
export function isTransientDatabaseError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const sqlState =
    err instanceof PostgresQueryError
      ? err.code
      : /^Postgres query error \(([0-9A-Z]{5})\)/.exec(err.message)?.[1];
  if (sqlState) return TRANSIENT_SQLSTATE.test(sqlState);
  const errno = (err as NodeJS.ErrnoException).code;
  if (typeof errno === "string" && TRANSIENT_CONNECTION_MESSAGE.test(errno)) {
    return true;
  }
  return TRANSIENT_CONNECTION_MESSAGE.test(err.message);
}
