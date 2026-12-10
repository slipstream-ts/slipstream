/**
 * Keeps on-disk SQLite state readable by the server's own account only.
 *
 * The shape log and the live-query state hold every synced row of every tenant, so a
 * copy of them bypasses the shared secret and every policy. The CLI creates its own
 * storage directory with mode 0700, but operators often create the directory
 * themselves (or a container volume arrives with the platform's permissions), and
 * library users pass any path. So the files themselves have to be private.
 *
 * SQLite's unix VFS creates the `-wal`, `-shm` and `-journal` files with the same
 * permission bits as the main database file, so creating the main file with mode 0600
 * before SQLite opens it covers its companions too.
 */

import fs from "node:fs";

/** Companion files SQLite keeps next to a database file. */
const SQLITE_COMPANION_SUFFIXES = ["", "-wal", "-shm", "-journal"] as const;

/** Permission bits for files that hold synced rows: owner read and write only. */
export const PRIVATE_FILE_MODE = 0o600;

/**
 * True when `filename` names a file on disk that this module should manage. In-memory
 * databases and SQLite `file:` URIs (whose path and options SQLite parses itself) are
 * left alone, and so is everything on Windows, where these permission bits mean nothing.
 */
function isManagedDatabasePath(filename: string): boolean {
  if (process.platform === "win32") return false;
  if (filename === "" || filename === ":memory:") return false;
  if (filename.startsWith("file:")) return false;
  return true;
}

/**
 * Prepares a SQLite database path so that the database and its companion files can be
 * read and written by the owning account only. Call it before `new DatabaseSync(path)`.
 *
 * - A missing database file is created empty with mode 0600 (SQLite treats an empty file
 *   as a new database), so the files SQLite creates next to it get 0600 as well.
 * - An existing database file or companion that other accounts can read (for example
 *   one written by an earlier version as 0644) has its group and other bits removed.
 *
 * Failures never stop the server: a file it cannot create here is left for SQLite to
 * create (with the process umask), and a file it cannot tighten, such as one owned by
 * another account, produces a warning.
 */
export function preparePrivateDatabaseFile(
  filename: string,
  warn: (message: string) => void = (message) => console.warn(message)
): void {
  if (!isManagedDatabasePath(filename)) return;

  try {
    // "a" creates the file if it is missing and never truncates an existing one. The
    // mode only applies on creation and the umask can only narrow it further.
    fs.closeSync(fs.openSync(filename, "a", PRIVATE_FILE_MODE));
  } catch {
    // The directory may be missing or read-only; SQLite reports that itself on open.
    return;
  }

  for (const suffix of SQLITE_COMPANION_SUFFIXES) {
    const file = filename + suffix;
    let mode: number;
    try {
      const stat = fs.statSync(file);
      if (!stat.isFile()) continue;
      mode = stat.mode & 0o777;
    } catch {
      continue; // Companion does not exist (yet).
    }
    if ((mode & 0o077) === 0) continue;
    const privateMode = mode & 0o700;
    try {
      fs.chmodSync(file, privateMode);
    } catch (err) {
      const reason = err instanceof Error ? err.message : String(err);
      warn(
        `electric-ts: "${file}" can be read by other accounts (mode 0${mode.toString(8)}) ` +
          `and could not be made private: ${reason}. It holds synced rows; ` +
          `run \`chmod 600\` on it or restrict its directory.`
      );
    }
  }
}
