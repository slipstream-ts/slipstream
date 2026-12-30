/**
 * Loaded into every Node test process by `scripts/test.ts`. Keeps compiled source between
 * runs, which saves each process about a third of a second of CPU. Set from code and not
 * with `NODE_COMPILE_CACHE`, which the servers that tests start would see and act on.
 */

import { enableCompileCache } from "node:module";
import path from "node:path";

enableCompileCache(path.resolve(import.meta.dirname, "../node_modules/.cache/slipstream-tests"));
