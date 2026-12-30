/**
 * Keeps Node's compile cache next to the shape storage. A start from source (`node
 * src/cli.ts`, which the deploy templates use) loads Node's TypeScript compiler, about
 * 23 MB that stay resident. With a warm cache Node reads the stripped code from disk and
 * never loads it.
 *
 * Node runs what it finds in the cache, so the directory must be one that no other account
 * can change. When there is no such directory, the server starts without a cache.
 */

import fs from "node:fs";
import * as nodeModule from "node:module";
import path from "node:path";

export const COMPILE_CACHE_ENV = "NODE_COMPILE_CACHE";
const DIRECTORY_NAME = "compile-cache";

/** Whether only this account and root can replace `dir` or anything above it. */
function isPrivatePath(dir: string, uid: number): boolean {
  for (let current = dir; ; current = path.dirname(current)) {
    const stat = fs.lstatSync(current);
    if (!stat.isDirectory() || (stat.uid !== uid && stat.uid !== 0)) return false;
    const othersCanWrite = (stat.mode & 0o022) !== 0;
    // In a sticky directory such as /tmp, others cannot rename or delete what we own.
    const sticky = (stat.mode & 0o1000) !== 0;
    if (othersCanWrite && (current === dir || !sticky)) return false;
    if (current === path.dirname(current)) return true;
  }
}

/**
 * Creates `<storageDir>/compile-cache` with mode 0700 and returns its path, or returns
 * undefined when it cannot be made or is not safe. Never throws. A missing `storageDir` is
 * not created: it can be a volume that is not mounted, and must stay an error.
 */
export function prepareCompileCacheDir(storageDir: string): string | undefined {
  const uid = process.getuid?.();
  if (uid === undefined) return undefined;
  try {
    const parent = fs.realpathSync(storageDir);
    if (!isPrivatePath(parent, uid)) return undefined;
    const dir = path.join(parent, DIRECTORY_NAME);
    try {
      fs.mkdirSync(dir, { mode: 0o700 });
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "EEXIST") throw err;
    }
    const stat = fs.lstatSync(dir);
    if (!stat.isDirectory() || stat.uid !== uid || (stat.mode & 0o077) !== 0) return undefined;
    fs.accessSync(dir, fs.constants.W_OK | fs.constants.X_OK);
    return dir;
  } catch {
    return undefined;
  }
}

/**
 * Environment to add when the CLI re-executes itself. Empty when the operator already set
 * or disabled Node's compile cache.
 */
export function compileCacheEnv(
  storageDir: string | undefined,
  env: Record<string, string | undefined> = process.env
): Record<string, string> {
  if (!storageDir || env[COMPILE_CACHE_ENV] !== undefined || env.NODE_DISABLE_COMPILE_CACHE) {
    return {};
  }
  const dir = prepareCompileCacheDir(storageDir);
  return dir ? { [COMPILE_CACHE_ENV]: dir } : {};
}

/** Saves the cache now. Node otherwise writes it only at a normal exit, never after a SIGKILL. */
export function saveCompileCache(): void {
  try {
    nodeModule.flushCompileCache?.();
  } catch {
    // A missing cache only costs memory and time at the next start.
  }
}
