/**
 * Runs ONE sample of ONE scenario in this (fresh) process and prints a single JSON line:
 *   node --expose-gc bench/worker.ts <scenario> <srcDir> [--quick]
 * Used by run.ts; not meant to be called directly.
 */

import { loadElectric } from "./lib.ts";
import { closePg } from "./pg-support.ts";
import { SCENARIOS } from "./scenarios.ts";

const [name, srcDir] = process.argv.slice(2);
const quick = process.argv.includes("--quick");
const scenario = SCENARIOS.find((s) => s.name === name);
if (!scenario || !srcDir) {
  console.error(`usage: worker.ts <scenario> <srcDir> [--quick]; scenarios: ${SCENARIOS.map((s) => s.name).join(", ")}`);
  process.exit(2);
}

try {
  const electric = await loadElectric(srcDir);
  const metrics = await scenario.run({ srcDir, quick, electric });
  process.stdout.write(`\n@@BENCH@@${JSON.stringify(metrics)}\n`);
  await closePg();
  process.exit(0);
} catch (err) {
  console.error(err instanceof Error ? err.stack : err);
  await closePg();
  process.exit(1);
}
