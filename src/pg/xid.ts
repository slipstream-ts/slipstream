/**
 * PostgreSQL 32-bit `xid` / 64-bit `xid8` modulo-2^32 wraparound arithmetic
 * and `pg_snapshot` (`xmin:xmax:xip_list`) transaction visibility checks.
 *
 * Aligned 1:1 with `Electric.Postgres.Xid` (`packages/sync-service/lib/electric/postgres/xid.ex`)
 * and `Electric.Replication.Changes.Transaction.visible_in_snapshot?/2`.
 */

import type { PgSnapshot, PostgresSnapshotWire } from "../types.ts";

const UINT32_MAX = 0xffffffffn;
const UINT32_MOD = 0x100000000n;
const UINT32_HALF = 0x80000000n;

function isUint32Xid(xid: bigint): boolean {
  return xid > 0n && xid <= UINT32_MAX;
}

/**
 * Compares two PostgreSQL transaction IDs (`xid` uint32 or `xid8` uint64)
 * using Postgres modulo-2^32 signed difference semantics when either operand is 32-bit,
 * or standard 64-bit ordering when both are `xid8` (> 2^32 - 1).
 */
export function compareXid(aInput: number | bigint, bInput: number | bigint): -1 | 0 | 1 {
  const a = BigInt(aInput);
  const b = BigInt(bInput);

  if (a <= 0n || b <= 0n) {
    return a < b ? -1 : a > b ? 1 : 0;
  }

  // Both are 64-bit xid8 (> uint32 max): regular comparison
  if (!isUint32Xid(a) && !isUint32Xid(b)) {
    return a < b ? -1 : a > b ? 1 : 0;
  }

  // At least one is 32-bit: compare modulo 2^32
  const diff = (((a - b) % UINT32_MOD) + UINT32_MOD) % UINT32_MOD;
  if (diff === 0n) return 0;
  return diff >= UINT32_HALF ? -1 : 1;
}

export function isXidLt(a: number | bigint, b: number | bigint): boolean {
  return compareXid(a, b) === -1;
}

export function isXidEq(a: number | bigint, b: number | bigint): boolean {
  return compareXid(a, b) === 0;
}

/**
 * Resolves a 32-bit `xid` into the 64-bit epoch nearest `referenceXid8`.
 */
export function toXid8(xid: number | bigint, referenceXid8: bigint): bigint {
  const x = BigInt(xid);
  if (x > UINT32_MAX) return x;
  return referenceXid8 + BigInt.asIntN(32, x - referenceXid8);
}

/**
 * Parses PostgreSQL text-formatted `pg_current_snapshot()` output (`"xmin:xmax:xip1,xip2"`).
 */
export function parsePgSnapshot(text: string): PgSnapshot {
  const trimmed = text.trim();
  const parts = trimmed.split(":");
  if (parts.length < 2 || !parts[0] || !parts[1]) {
    throw new Error(`Invalid pg_snapshot string: "${text}"`);
  }
  const xmin = BigInt(parts[0]);
  const xmax = BigInt(parts[1]);
  const xipRaw = parts.slice(2).join(":").trim();
  const xipList =
    xipRaw === ""
      ? []
      : xipRaw.split(",").map((s) => BigInt(s.trim()));
  return { xmin, xmax, xipList };
}

export function formatPgSnapshotWire(snap: PgSnapshot): PostgresSnapshotWire {
  return {
    xmin: snap.xmin.toString(10),
    xmax: snap.xmax.toString(10),
    xip_list: snap.xipList.map((x) => x.toString(10)),
  };
}

/**
 * Returns `true` if `xid` was committed and visible when `snapshot` was taken:
 * - `xid < xmin` => visible (`true`)
 * - `xid >= xmax` => not yet started (`false`)
 * - `xmin <= xid < xmax` => visible iff `xid` is NOT in `xipList` (in-progress at snapshot time)
 */
export function isVisibleInSnapshot(
  xidInput: number | bigint,
  snapshot: PgSnapshot,
  commitEndLsn?: bigint
): boolean {
  // A long-lived snapshot can outlive the signed half-range of a 32-bit
  // WAL XID. A commit ending after snapshot capture cannot be visible,
  // regardless of its XID. At or below the bound still check the XID:
  // a concurrent transaction could have been in progress at capture.
  if (commitEndLsn !== undefined && snapshot.walInsertLsn !== undefined &&
      commitEndLsn > snapshot.walInsertLsn) return false;
  const xid = BigInt(xidInput);
  if (xid <= 0n) return false;

  if (isXidLt(xid, snapshot.xmin)) {
    return true;
  }
  if (!isXidLt(xid, snapshot.xmax)) {
    return false;
  }
  if (snapshot.xipList.length === 0) {
    return true;
  }
  for (const activeXid of snapshot.xipList) {
    if (isXidEq(xid, activeXid)) {
      return false;
    }
  }
  return true;
}

/**
 * Returns `true` if `xid >= snapshot.xmax`, meaning this transaction (and any subsequent
 * monotonically higher XIDs) started after the snapshot was taken.
 */
export function isAfterSnapshot(
  xidInput: number | bigint,
  snapshot: PgSnapshot
): boolean {
  const xid = BigInt(xidInput);
  if (xid <= 0n) return false;
  return !isXidLt(xid, snapshot.xmax);
}

/**
 * Compares two snapshots matching `Electric.Postgres.Xid.compare_snapshots/2`:
 * ordered by `xmax` first, then `xmin` (`xipList` is ignored when `xmin` and `xmax` match).
 */
export function compareSnapshots(a: PgSnapshot, b: PgSnapshot): -1 | 0 | 1 {
  const xmaxCmp = compareXid(a.xmax, b.xmax);
  if (xmaxCmp !== 0) return xmaxCmp;
  return compareXid(a.xmin, b.xmin);
}

/** Whether rows read at `snapshot` lack the commit `tx`. */
export function isMissingFrom(
  tx: { xid: number; lsn: bigint },
  snapshot: { lsn: bigint; pgSnapshot?: PgSnapshot }
): boolean {
  if (snapshot.pgSnapshot && tx.xid > 0) {
    return !isVisibleInSnapshot(tx.xid, snapshot.pgSnapshot, tx.lsn);
  }
  return !(snapshot.lsn > 0n && tx.lsn > 0n) || tx.lsn > snapshot.lsn;
}
