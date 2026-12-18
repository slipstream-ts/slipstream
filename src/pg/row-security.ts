/**
 * Row-level security on the server's own database role (#114).
 *
 * Postgres applies row-level security to queries but not to logical replication. A role
 * that a policy applies to would get a filtered first sync and then every later change,
 * including rows the policy hides. So every snapshot connection runs with
 * `row_security = off` (`PG_DISPLAY_SETTINGS`): a query that a policy would filter fails
 * with 42501 instead, and the request is refused. The schema watcher refuses the same
 * tables when row-level security starts to apply after shapes were built on them.
 *
 * The role is expected to bypass row-level security: a superuser, a role with BYPASSRLS,
 * or the owner of the table when the table does not FORCE ROW LEVEL SECURITY.
 */

const ROW_SECURITY_ERROR =
  /query would be affected by row-level security policy for table "((?:[^"]|"")*)"/;

/** The SQLSTATE of a Postgres error, also after it crossed the snapshot worker as text. */
export function postgresSqlState(err: unknown): string | undefined {
  if (!(err instanceof Error)) return undefined;
  const code = (err as { code?: unknown }).code;
  if (typeof code === "string" && /^[0-9A-Z]{5}$/.test(code)) return code;
  return /^Postgres query error \(([0-9A-Z]{5})\)/.exec(err.message)?.[1];
}

/** Whether Postgres refused the query because the role lacks a privilege (42501). */
export function isInsufficientPrivilegeError(err: unknown): boolean {
  return postgresSqlState(err) === "42501";
}

/**
 * The message a client gets when a table it asked for has row-level security that applies
 * to the server's role, or null when `err` is not that refusal.
 */
export function rowSecurityRefusalMessage(err: unknown): string | null {
  if (!(err instanceof Error)) return null;
  const m = ROW_SECURITY_ERROR.exec(err.message);
  if (!m) return null;
  return rowSecurityMessage(m[1]!.replace(/""/g, '"'));
}

/** Why a table with row-level security for the server's role cannot be synced. */
export function rowSecurityMessage(table: string): string {
  return (
    `Table "${table}" has row-level security that applies to the server's database role, ` +
    `so it cannot be synced: Postgres does not apply row-level security to logical replication. ` +
    `The role must bypass row-level security (BYPASSRLS, or own the table without FORCE ROW LEVEL SECURITY).`
  );
}
