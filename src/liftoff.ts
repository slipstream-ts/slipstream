/**
 * Keeps V8 from optimising the SQL parser's WebAssembly, which briefly needs about 550 MB.
 *
 * `libpg-query` (used by `/v1/query` and auth policies) is a 1.7 MB WebAssembly module. V8
 * first compiles it with its baseline compiler (Liftoff); after a few parses it re-compiles
 * the hot functions with its optimising compiler, and optimising the Postgres grammar
 * function takes about 550 MB for a few hundred milliseconds. On a 512 MB machine that is
 * an out-of-memory kill on the first live query after every start (issue #71).
 *
 * `node --liftoff-only` keeps WebAssembly on the baseline compiler: the spike goes away and
 * parsing gets about 2 µs per statement slower. JavaScript is not affected. The flag is not
 * allowed in `NODE_OPTIONS` and V8 freezes its flags at startup, so the CLI re-executes
 * itself with the flag (same PID, via `process.execve`) when it was started without it.
 */

export const LIFTOFF_FLAG = "--liftoff-only";

/** Set on the re-executed process so that a refused flag can never cause a loop. */
export const LIFTOFF_RELAUNCH_MARKER = "SLIPSTREAM_LIFTOFF_RELAUNCHED";

/** `SLIPSTREAM_LIFTOFF_ONLY=false` (or `0`) keeps V8's default WebAssembly tiering. */
export const LIFTOFF_OPT_OUT_ENV = "SLIPSTREAM_LIFTOFF_ONLY";

export type LiftoffPlan =
  | { action: "keep"; reason: "not-node" | "already-set" | "opted-out" | "relaunched" }
  | { action: "relaunch"; file: string; args: string[]; env: Record<string, string | undefined> }
  | { action: "warn"; message: string };

export interface LiftoffPlanInput {
  execPath: string;
  execArgv: readonly string[];
  argv: readonly string[];
  env: Record<string, string | undefined>;
  versions: Record<string, string | undefined>;
  canExecve: boolean;
}

const WARNING =
  "slipstream-ts: start Node with --liftoff-only (e.g. `node --liftoff-only src/cli.ts`); " +
  "without it the first live query after a start briefly needs about 600 MB. " +
  "See docs/deploy-tuning.md.";

/** Decides, without side effects, whether the CLI should re-execute itself with `--liftoff-only`. */
export function planLiftoff(input: LiftoffPlanInput): LiftoffPlan {
  // Bun (JavaScriptCore) does not have the spike and does not take V8 flags.
  if (input.versions.bun || !input.versions.v8) {
    return { action: "keep", reason: "not-node" };
  }
  if (input.execArgv.includes(LIFTOFF_FLAG)) {
    return { action: "keep", reason: "already-set" };
  }
  const optOut = input.env[LIFTOFF_OPT_OUT_ENV]?.trim().toLowerCase();
  if (optOut === "false" || optOut === "0") {
    return { action: "keep", reason: "opted-out" };
  }
  if (input.env[LIFTOFF_RELAUNCH_MARKER]) {
    return { action: "keep", reason: "relaunched" };
  }
  if (!input.canExecve || !input.argv[1]) {
    return { action: "warn", message: WARNING };
  }
  return {
    action: "relaunch",
    file: input.execPath,
    args: [input.execPath, ...input.execArgv, LIFTOFF_FLAG, ...input.argv.slice(1)],
    env: { ...input.env, [LIFTOFF_RELAUNCH_MARKER]: "1" },
  };
}

type Execve = (file: string, args?: readonly string[], env?: Record<string, string | undefined>) => never;

/**
 * Re-executes the current process with `--liftoff-only` when needed. Returns only when the
 * process keeps running as it is (flag already set, opted out, Bun, or re-exec unavailable).
 */
export function ensureLiftoffOnly(
  log: (line: string) => void = (line) => console.error(line),
  /** More environment for the re-executed process, asked for only when there is one. */
  relaunchEnv: () => Record<string, string> = () => ({})
): void {
  const execve = (process as unknown as { execve?: Execve }).execve;
  const plan = planLiftoff({
    execPath: process.execPath,
    execArgv: process.execArgv,
    argv: process.argv,
    env: process.env,
    versions: process.versions as Record<string, string | undefined>,
    canExecve: typeof execve === "function",
  });
  if (plan.action === "warn") {
    log(JSON.stringify({ level: "warn", msg: plan.message }));
    return;
  }
  if (plan.action !== "relaunch") return;
  try {
    execve!.call(process, plan.file, plan.args, { ...plan.env, ...relaunchEnv() });
  } catch (err) {
    log(
      JSON.stringify({
        level: "warn",
        msg: WARNING,
        error: err instanceof Error ? err.message : String(err),
      })
    );
  }
}
