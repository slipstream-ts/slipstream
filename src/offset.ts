/**
 * ElectricSQL Shape Offset and PostgreSQL LSN utilities.
 *
 * Offsets have the form `<txOffset>_<opOffset>` where:
 * - `txOffset` is an unsigned integer (usually `0` for initial snapshot rows,
 *   or a decimal 64-bit WAL LSN for live replication changes).
 * - `opOffset` is an unsigned integer (or `"inf"`, represented as `Number.POSITIVE_INFINITY`)
 *   indexing operations within that snapshot/tx.
 * Special sentinel values:
 * - `"-1"` means "before the very beginning of the shape log".
 * - `"now"` means "skip history and jump straight to the current log tip".
 * - `"0_inf"` is `LogOffset.last_before_real_offsets()`, the end of the virtual snapshot space.
 */

import type { ShapeOffset } from "./types.ts";

export type ShapeLogOffset = `${string}_${number}` | `${string}_inf`;

export interface ParsedOffset {
  txOffset: bigint;
  opOffset: number; // non-negative safe integer or Number.POSITIVE_INFINITY for "_inf"
}

const OFFSET_REGEX = /^(\d+)_(\d+|inf)$/;

export const INITIAL_OFFSET: ShapeOffset = "-1";
export const NOW_OFFSET: ShapeOffset = "now";
export const ZERO_OFFSET: `${string}_${number}` = "0_0";
export const LAST_SNAPSHOT_OFFSET: `${string}_inf` = "0_inf";

export function isValidShapeOffset(raw: string): raw is ShapeOffset {
  if (raw === "-1" || raw === "now") {
    return true;
  }
  return parseConcreteOffset(raw) !== null;
}

function isAsciiDigits(str: string, start: number, end: number): boolean {
  if (start >= end) return false;
  for (let i = start; i < end; i++) {
    const c = str.charCodeAt(i);
    if (c < 48 || c > 57) return false;
  }
  return true;
}

export function parseConcreteOffset(offset: string): ParsedOffset | null {
  const sep = offset.indexOf("_");
  if (sep <= 0 || sep >= offset.length - 1) return null;
  if (!isAsciiDigits(offset, 0, sep)) return null;

  const opPart = offset.slice(sep + 1);
  try {
    const txOffset = BigInt(offset.slice(0, sep));
    if (opPart === "inf") {
      return { txOffset, opOffset: Number.POSITIVE_INFINITY };
    }
    if (!isAsciiDigits(opPart, 0, opPart.length)) return null;
    const opOffset = Number(opPart);
    if (!Number.isSafeInteger(opOffset) || opOffset < 0) {
      return null;
    }
    return { txOffset, opOffset };
  } catch {
    return null;
  }
}

export function compareNumericOffsets(
  aTx: bigint,
  aOp: number,
  bTx: bigint,
  bOp: number
): number {
  if (aTx < bTx) return -1;
  if (aTx > bTx) return 1;
  if (aOp < bOp) return -1;
  if (aOp > bOp) return 1;
  return 0;
}

export function formatOffset(
  txOffset: bigint,
  opOffset: number
): `${string}_${number}` | `${string}_inf` {
  if (opOffset === Number.POSITIVE_INFINITY) {
    return `${txOffset.toString(10)}_inf`;
  }
  return `${txOffset.toString(10)}_${opOffset}`;
}

/**
 * Lexicographically/numerically compares two offsets in log order:
 * `"-1"` < `"0_0"` < `"0_1"` < `"0_inf"` < `"100_0"` < `"100_1"`.
 * Note: `"now"` is resolved to the current tip before comparison.
 */
export function compareOffsets(a: string, b: string): number {
  if (a === b) return 0;
  if (a === "-1") return -1;
  if (b === "-1") return 1;

  const pa = parseConcreteOffset(a);
  const pb = parseConcreteOffset(b);
  if (!pa || !pb) {
    throw new Error(`Cannot compare invalid offsets "${a}" and "${b}"`);
  }

  if (pa.txOffset < pb.txOffset) return -1;
  if (pa.txOffset > pb.txOffset) return 1;
  if (pa.opOffset < pb.opOffset) return -1;
  if (pa.opOffset > pb.opOffset) return 1;
  return 0;
}

/**
 * Increments a concrete offset matching `LogOffset.increment/2`.
 * Specifically, incrementing `0_inf` moves to `1_0`.
 */
export function incrementOffset(
  offset: string,
  step = 1
): `${string}_${number}` | `${string}_inf` {
  const parsed = parseConcreteOffset(offset);
  if (!parsed) {
    return formatOffset(0n, Math.max(0, step - 1));
  }
  if (parsed.opOffset === Number.POSITIVE_INFINITY) {
    const nextTx = parsed.txOffset === 0n ? 1n : parsed.txOffset + 1n;
    return formatOffset(nextTx, Math.max(0, step - 1));
  }
  return formatOffset(parsed.txOffset, parsed.opOffset + step);
}

/**
 * Formats a 64-bit PostgreSQL LSN (`bigint`) into standard `X/Y` hex string (e.g., `0/16B3748`).
 */
export function formatLsn(lsn: bigint): string {
  if (lsn < 0n) {
    throw new RangeError(`LSN must be non-negative, got ${lsn}`);
  }
  const high = Number((lsn >> 32n) & 0xffffffffn);
  const low = Number(lsn & 0xffffffffn);
  return `${high.toString(16).toUpperCase()}/${low.toString(16).toUpperCase()}`;
}

/**
 * Parses a PostgreSQL LSN string (`"0/16B3748"` or decimal string `"23803720"`) into a 64-bit `bigint`.
 */
export function parseLsn(input: string): bigint {
  const trimmed = input.trim();
  if (trimmed.includes("/")) {
    const parts = trimmed.split("/");
    if (parts.length !== 2 || !parts[0] || !parts[1]) {
      throw new Error(`Invalid Postgres LSN format: "${input}"`);
    }
    const high = BigInt(`0x${parts[0]}`);
    const low = BigInt(`0x${parts[1]}`);
    if (high < 0n || high > 0xffffffffn || low < 0n || low > 0xffffffffn) {
      throw new Error(`LSN component out of uint32 range: "${input}"`);
    }
    return (high << 32n) | low;
  }
  if (/^\d+$/.test(trimmed)) {
    return BigInt(trimmed);
  }
  throw new Error(`Invalid LSN string: "${input}"`);
}

/**
 * PostgreSQL epoch is 2000-01-01T00:00:00Z (946684800 seconds after Unix epoch).
 */
export const PG_EPOCH_UNIX_MS = 946_684_800_000n;

export function unixMsToPgTimestampUs(unixMs: number = Date.now()): bigint {
  return (BigInt(Math.trunc(unixMs)) - PG_EPOCH_UNIX_MS) * 1000n;
}

export function pgTimestampUsToUnixMs(pgUs: bigint): number {
  return Number(pgUs / 1000n + PG_EPOCH_UNIX_MS);
}
