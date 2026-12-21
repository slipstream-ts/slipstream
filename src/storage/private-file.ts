import fs from "node:fs";

/**
 * SQLite copies the database permissions to new WAL, SHM and journal files.
 * Create the database privately before SQLite opens it, and tighten any files
 * left by older releases without granting the owner additional permissions.
 */
export function preparePrivateDatabaseFile(filename: string): void {
  if (process.platform === "win32" || !filename || filename === ":memory:" || filename.startsWith("file:")) {
    return;
  }

  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    const file = filename + suffix;
    try {
      const stat = fs.statSync(file, { throwIfNoEntry: false });
      if (!stat && suffix === "") {
        fs.closeSync(fs.openSync(file, "ax", 0o600));
      } else if (stat?.isFile() && (stat.mode & 0o077) !== 0) {
        fs.chmodSync(file, stat.mode & 0o700);
      }
    } catch (err) {
      const reason = err instanceof Error ? err.message : String(err);
      console.warn(`Slipstream could not secure "${file}": ${reason}. Restrict access to the file or its directory.`);
    }
  }
}
