#!/usr/bin/env node
/**
 * Dual-mode CLI bin shim for `electric-ts`:
 * - When installed from npm (`npx electric-ts` / `node_modules/.bin/electric-ts`),
 *   loads pre-compiled `../dist/cli.js` so Node 24 never hits
 *   `ERR_UNSUPPORTED_NODE_MODULES_TYPE_STRIPPING`.
 * - In local git checkouts without a build step, falls back directly to `../src/cli.ts`.
 */

import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";

const distCliUrl = new URL("../dist/cli.js", import.meta.url);
const targetUrl = existsSync(fileURLToPath(distCliUrl))
  ? distCliUrl
  : new URL("../src/cli.ts", import.meta.url);

const mod = await import(targetUrl.href);
if (typeof mod.runMain === "function") {
  mod.runMain();
}
