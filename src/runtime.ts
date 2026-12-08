/**
 * Which JavaScript runtime is running `electric-ts`.
 *
 * Node.js 24+ is the default runtime. Bun is opt-in (`bun src/cli.ts`, `npm run start:bun`)
 * and runs the same code: `node:http`, `node:sqlite`, `node:zlib` and `node:worker_threads`
 * through Bun's Node compatibility layer. That needs Bun 1.4+, the first release that ships
 * `node:sqlite`; older releases stop at startup with "No such built-in module: node:sqlite".
 */

export type RuntimeName = "node" | "bun";

export interface RuntimeInfo {
  readonly name: RuntimeName;
  readonly version: string;
}

export function detectRuntime(
  versions: Readonly<Record<string, string | undefined>> = process.versions
): RuntimeInfo {
  const bunVersion = versions.bun;
  if (bunVersion) return { name: "bun", version: bunVersion };
  return { name: "node", version: versions.node ?? "unknown" };
}
