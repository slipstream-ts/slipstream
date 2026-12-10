/**
 * A server process that ends because its event loop ran empty has not finished: it
 * lost track of its work. Node ends such a process with status 0, which a supervisor
 * (`Restart=on-failure`) and a deploy script both read as a clean stop (issue #142).
 *
 * Every intended way out of the CLI calls `process.exit`, which does not emit
 * `beforeExit`. So when `beforeExit` fires, nobody asked the process to stop: say so
 * and end with a failure status instead.
 */
export function failOnEmptyEventLoop(
  proc: Pick<NodeJS.Process, "once" | "exitCode"> = process,
  log: (line: string) => void = console.error
): void {
  proc.once("beforeExit", () => {
    if (proc.exitCode !== undefined && proc.exitCode !== null && proc.exitCode !== 0) {
      return;
    }
    log(
      JSON.stringify({
        level: "error",
        msg: "electric-ts is exiting because it had nothing left to wait for, without being asked to stop. This is a bug in electric-ts, please report it. Exiting with status 1 so that a supervisor restarts it.",
      })
    );
    proc.exitCode = 1;
  });
}
