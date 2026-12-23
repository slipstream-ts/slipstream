/**
 * Per-request limits for live SQL evaluation (`/v1/query`).
 *
 * Live SQL runs synchronously on the one event loop the whole server shares. Without a
 * bound, one request can hold that loop for good (a regular expression that backtracks,
 * a window over a big series) or allocate gigabytes (`repeat`, `lpad`, `string_agg`),
 * and every other client waits, health checks included (#70).
 *
 * The evaluator is synchronous, so the limits live in one module-level "guard" that is
 * active while a synchronous evaluation slice runs (compiling a query, evaluating a
 * snapshot batch, finishing the initial result). Hot paths call `chargeEvalSteps` and
 * `chargeBuiltValue`; when a slice goes over a limit they throw a
 * `LiveSqlValidationError`, which the HTTP layer answers with a 400 that names the limit.
 *
 * Limits on single values (`maxValueBytes`) apply everywhere, including WAL changes
 * applied to an existing query, because they do not depend on timing. The time and
 * allocation limits apply only inside a guarded slice.
 */

import { LiveSqlValidationError } from "./pg-ast.ts";

export interface LiveEvalLimits {
  /**
   * Most CPU time one synchronous evaluation slice may use, in milliseconds. While it
   * runs no other request is served. Time during which the server was not running, because
   * the machine was busy with something else, does not count (#373). `0` disables.
   * Env: `SLIPSTREAM_LIVE_MAX_EVAL_MS` (default 500).
   */
  readonly maxEvalMs: number;
  /**
   * Largest single text, array or JSON value an expression may build, in bytes
   * (approximate: string length). `0` disables. Env: `SLIPSTREAM_LIVE_MAX_VALUE_BYTES`
   * (default 1 MiB).
   */
  readonly maxValueBytes: number;
  /**
   * Most bytes of values that expressions may build in one evaluation slice. `0`
   * disables. Env: `SLIPSTREAM_LIVE_MAX_BUILT_BYTES` (default 64 MiB).
   */
  readonly maxBuiltBytes: number;
}

const MiB = 1024 * 1024;

function readLimit(name: string, fallback: number): number {
  const raw = process.env[name]?.trim();
  if (!raw) return fallback;
  const n = Number(raw);
  // Only an explicit zero should disable a limit.
  return Number.isSafeInteger(n) && n >= 0 ? n : fallback;
}

/** Defaults, read once from the environment when the module loads. */
export const DEFAULT_LIVE_EVAL_LIMITS: LiveEvalLimits = Object.freeze({
  maxEvalMs: readLimit("SLIPSTREAM_LIVE_MAX_EVAL_MS", 500),
  maxValueBytes: readLimit("SLIPSTREAM_LIVE_MAX_VALUE_BYTES", 1 * MiB),
  maxBuiltBytes: readLimit("SLIPSTREAM_LIVE_MAX_BUILT_BYTES", 64 * MiB),
});

/** Fills in the fields `overrides` leaves out from the defaults. */
export function resolveLiveEvalLimits(
  overrides?: Partial<LiveEvalLimits>
): LiveEvalLimits {
  if (!overrides) return DEFAULT_LIVE_EVAL_LIMITS;
  return {
    maxEvalMs: overrides.maxEvalMs ?? DEFAULT_LIVE_EVAL_LIMITS.maxEvalMs,
    maxValueBytes: overrides.maxValueBytes ?? DEFAULT_LIVE_EVAL_LIMITS.maxValueBytes,
    maxBuiltBytes: overrides.maxBuiltBytes ?? DEFAULT_LIVE_EVAL_LIMITS.maxBuiltBytes,
  };
}

/**
 * CPU time used so far, in milliseconds, by the thread that evaluates queries.
 *
 * Runtimes without a per-thread reading fall back to that of the whole process, which also
 * counts garbage collector and snapshot worker threads. A slice is only ever stopped once
 * its elapsed time is over the limit too, so the fallback is at worst as strict as a plain
 * deadline.
 */
const cpuTimeMs: () => number = (() => {
  const total = (u: NodeJS.CpuUsage): number => (u.user + u.system) / 1000;
  try {
    total(process.threadCpuUsage());
    return () => total(process.threadCpuUsage());
  } catch {
    return () => total(process.cpuUsage());
  }
})();

interface Guard {
  readonly limits: LiveEvalLimits;
  /** `cpuTimeMs()` when the slice began, or null until its first clock check. */
  cpuStart: number | null;
  /**
   * `performance.now()` before which the slice cannot have used up its CPU time. Moves on
   * when it passes and the slice turns out to have been waiting for a CPU.
   */
  nextCpuCheck: number;
  built: number;
  ticks: number;
}

/** Steps between two clock reads. A step is roughly one expression node or one regex state. */
const STEPS_PER_CLOCK_CHECK = 2048;

let active: Guard | null = null;
/** Limits that apply outside a guarded slice (single-value caps only). */
let ambientLimits: LiveEvalLimits = DEFAULT_LIVE_EVAL_LIMITS;

/**
 * Runs `fn` as one guarded evaluation slice. Nested calls join the outer slice, so the
 * time limit is the outer one's.
 */
export function runWithEvalLimits<T>(limits: LiveEvalLimits, fn: () => T): T {
  if (active) return fn();
  return runSlice(limits, limits.maxEvalMs > 0 ? cpuTimeMs() : null, fn);
}

function runSlice<T>(limits: LiveEvalLimits, cpuStart: number | null, fn: () => T): T {
  active = {
    limits,
    cpuStart,
    nextCpuCheck: performance.now() + limits.maxEvalMs,
    built: 0,
    ticks: 0,
  };
  try {
    return fn();
  } finally {
    active = null;
  }
}

/**
 * Runs `fn` inside the current guarded slice or, when none is active (WAL changes
 * applied to an existing query), as a slice of its own under the ambient limits. For
 * single operations whose cost is not linear in their input, such as a global
 * `regexp_replace` that looks for the longest match at every position, so that one
 * value cannot stall the event loop on the WAL path either.
 *
 * Most such operations end before their first clock check, so the CPU clock is first read
 * there: reading it for every value would nearly double the cost of a short match.
 */
export function runInEvalSlice<T>(fn: () => T): T {
  return active ? fn() : runSlice(ambientLimits, null, fn);
}

/**
 * Runs `fn` (synchronous) with `limits` as the single-value limits that apply outside a
 * guarded slice, such as WAL changes applied to existing queries. Scoped rather than
 * global so two managers with different limits never see each other's.
 */
export function withAmbientLiveEvalLimits<T>(limits: LiveEvalLimits, fn: () => T): T {
  const previous = ambientLimits;
  ambientLimits = limits;
  try {
    return fn();
  } finally {
    ambientLimits = previous;
  }
}

export class LiveQueryLimitError extends LiveSqlValidationError {
  public readonly limit: keyof LiveEvalLimits;

  constructor(limit: keyof LiveEvalLimits, message: string) {
    super(message);
    this.name = "LiveQueryLimitError";
    this.limit = limit;
  }
}

function overTime(guard: Guard): never {
  throw new LiveQueryLimitError(
    "maxEvalMs",
    `Query exceeded the evaluation time limit of ${guard.limits.maxEvalMs} ms of CPU time (SLIPSTREAM_LIVE_MAX_EVAL_MS); add filters, a LIMIT or simpler expressions`
  );
}

/**
 * Throws once the slice has used more CPU time than it may.
 *
 * The limit is on CPU time, not on elapsed time: on a machine that is busy with other work
 * (Postgres beside the server, a backup, neighbours on a shared core) the same query takes
 * several times as long, and refusing it would end a live query that is well within its
 * limit on an idle machine, because clients take a 400 as final (#373).
 *
 * A thread cannot use CPU time faster than time passes, so the CPU clock (a system call) is
 * read only when enough time has passed for the limit to be reachable.
 */
function checkTime(guard: Guard): void {
  if (guard.limits.maxEvalMs <= 0) return;
  guard.cpuStart ??= cpuTimeMs();
  const now = performance.now();
  if (now <= guard.nextCpuCheck) return;
  const leftMs = guard.limits.maxEvalMs - (cpuTimeMs() - guard.cpuStart);
  if (leftMs < 0) overTime(guard);
  guard.nextCpuCheck = now + leftMs;
}

/**
 * Counts `steps` units of work against the current slice and throws once the slice is
 * over its time limit. Cheap enough to call per expression node.
 */
export function chargeEvalSteps(steps = 1): void {
  const guard = active;
  if (guard === null) return;
  guard.ticks += steps;
  if (guard.ticks < STEPS_PER_CLOCK_CHECK) return;
  guard.ticks = 0;
  checkTime(guard);
}

/**
 * Throws when a single value of `bytes` that `what` is about to build is over
 * `maxValueBytes`. Charges nothing against the slice; use it for a projected final size
 * that is built in pieces, and `chargeBuiltValue` for the pieces.
 */
export function checkValueSize(bytes: number, what: string): void {
  const limits = active?.limits ?? ambientLimits;
  if (limits.maxValueBytes > 0 && bytes > limits.maxValueBytes) {
    throw new LiveQueryLimitError(
      "maxValueBytes",
      `${what} would build a value of ${formatBytes(bytes)}; the limit is ${formatBytes(limits.maxValueBytes)} (SLIPSTREAM_LIVE_MAX_VALUE_BYTES)`
    );
  }
}

/**
 * Checks a value of `bytes` that `what` is about to build, before it is built. Throws
 * when the single value is over `maxValueBytes`, or when the slice has built more than
 * `maxBuiltBytes` in total.
 */
export function chargeBuiltValue(bytes: number, what: string): void {
  // Built values are never given back within a slice: a negative or NaN size charges nothing.
  if (!(bytes > 0)) bytes = 0;
  checkValueSize(bytes, what);
  const guard = active;
  if (guard === null) return;
  const limits = guard.limits;
  guard.built += bytes;
  if (limits.maxBuiltBytes > 0 && guard.built > limits.maxBuiltBytes) {
    throw new LiveQueryLimitError(
      "maxBuiltBytes",
      `Query built more than ${formatBytes(limits.maxBuiltBytes)} of values (SLIPSTREAM_LIVE_MAX_BUILT_BYTES); add filters or a LIMIT`
    );
  }
  // Building a value costs time in proportion to its size.
  chargeEvalSteps(1 + (bytes >>> 8));
}

/** Rough byte size of an evaluated value, for the limits above. */
export function approxValueBytes(v: unknown): number {
  if (v === null || v === undefined) return 1;
  switch (typeof v) {
    case "string":
      return v.length;
    case "number":
    case "boolean":
      return 8;
    case "bigint":
      return 16;
    case "object": {
      if (Array.isArray(v)) {
        let n = 8;
        for (const item of v) n += approxValueBytes(item);
        return n;
      }
      if (v instanceof Date || v instanceof Uint8Array) return 16;
      let n = 8;
      for (const key in v as Record<string, unknown>) {
        n += key.length + approxValueBytes((v as Record<string, unknown>)[key]);
      }
      return n;
    }
    default:
      return 8;
  }
}

function formatBytes(n: number): string {
  if (n >= MiB && n % MiB === 0) return `${n / MiB} MiB`;
  if (n >= 1024 && n % 1024 === 0) return `${n / 1024} KiB`;
  if (n >= 10 * MiB) return `${(n / MiB).toFixed(1)} MiB`;
  return `${n} bytes`;
}
