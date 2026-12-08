/**
 * Seeded PRNG + fuzz configuration shared by the fuzz/property suites.
 *
 * Every suite logs its seed. To reproduce a failure, re-run with the printed seed:
 *   FUZZ_SEED=123456 npm run test:fuzz
 * Scale the number of cases with FUZZ_ITERATIONS (default per-suite, multiplied in nightly CI).
 */

export class Rng {
  private state: number;
  readonly seed: number;

  constructor(seed: number) {
    this.seed = seed >>> 0;
    this.state = this.seed || 0x9e3779b9;
  }

  /** mulberry32: fast, decent-quality 32-bit generator. */
  next(): number {
    let t = (this.state = (this.state + 0x6d2b79f5) >>> 0);
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  }

  int(min: number, max: number): number {
    return min + Math.floor(this.next() * (max - min + 1));
  }

  bool(pTrue = 0.5): boolean {
    return this.next() < pTrue;
  }

  pick<T>(items: readonly T[]): T {
    return items[Math.floor(this.next() * items.length)]!;
  }

  bytes(len: number): Uint8Array {
    const out = new Uint8Array(len);
    for (let i = 0; i < len; i++) out[i] = Math.floor(this.next() * 256);
    return out;
  }

  /** Random string drawn from the code points of `alphabet` (never splits surrogate pairs). */
  string(alphabet: string, minLen: number, maxLen: number): string {
    const chars = Array.from(alphabet);
    const len = this.int(minLen, maxLen);
    let s = "";
    for (let i = 0; i < len; i++) s += chars[Math.floor(this.next() * chars.length)];
    return s;
  }

  /** Derive an independent child generator (stable for a given seed + label). */
  fork(label: string): Rng {
    let h = this.seed ^ 0x811c9dc5;
    for (let i = 0; i < label.length; i++) {
      h = Math.imul(h ^ label.charCodeAt(i), 16777619);
    }
    return new Rng(h >>> 0);
  }
}

export function fuzzSeed(): number {
  const fromEnv = process.env.FUZZ_SEED;
  if (fromEnv && /^\d+$/.test(fromEnv)) return Number(fromEnv) >>> 0;
  return (Date.now() ^ (Math.random() * 0xffffffff)) >>> 0;
}

/** Scale a suite's default case count by FUZZ_ITERATIONS / FUZZ_SCALE. */
export function fuzzIterations(defaultCount: number): number {
  const abs = process.env.FUZZ_ITERATIONS;
  if (abs && /^\d+$/.test(abs)) return Number(abs);
  const scale = Number(process.env.FUZZ_SCALE ?? "1");
  return Math.max(1, Math.round(defaultCount * (Number.isFinite(scale) ? scale : 1)));
}

/** Wrap a property check so a failure reports the seed and case index needed to reproduce it. */
export function withRepro<T>(suite: string, seed: number, caseIdx: number, detail: () => string, fn: () => T): T {
  try {
    return fn();
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    const wrapped = new Error(
      `[${suite}] case #${caseIdx} failed (reproduce with FUZZ_SEED=${seed}):\n${detail()}\n${msg}`
    );
    (wrapped as Error & { cause?: unknown }).cause = err;
    throw wrapped;
  }
}
