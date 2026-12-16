/**
 * Noticing that the database no longer has the history the server applied.
 *
 * The server's shapes, live queries and saved replication position describe one
 * history of the database. Restoring a backup, rolling a volume back to a snapshot,
 * point-in-time recovery, promoting a replica that missed the last commits, or
 * pointing the server at another cluster all replace that history. Postgres reports
 * none of it: the replication slot is often still there (it is part of the restored
 * data directory) with a confirmed position *behind* the server's, which is also what
 * a plain Postgres crash looks like. Left alone the server keeps serving rows that no
 * longer exist and drops new commits as replays until the log passes its old position.
 *
 * Three checks, all run before `START_REPLICATION`:
 *
 * 1. Cluster: `IDENTIFY_SYSTEM`'s system identifier must be the one saved with the
 *    position. Another value is another cluster (a restored dump, a logical replica).
 * 2. Log end: the database's flushed WAL position must not be behind the saved
 *    position. Logical decoding only sends flushed WAL, so after a crash the log end is
 *    always at or past anything we applied; only a rewound history is behind it.
 * 3. Timeline: on a new timeline (point-in-time recovery, promoted replica) the saved
 *    position must be at or before the point where the history left the saved
 *    timeline (`TIMELINE_HISTORY`). Otherwise commits we applied are not in it.
 *
 * And one check while streaming, for a restore noticed only after the database wrote
 * past the old position: the last applied commit (end and start of its commit record,
 * xid, commit time) is saved with the position. When the slot's confirmed position is
 * behind that commit, the stream starts at the commit record, so Postgres sends it
 * again. `ReplayVerifier` requires it to come back unchanged before anything newer is
 * applied. A different commit there, a commit past it but before the saved position,
 * or a stream that moves past it without sending it means another history.
 *
 * On any mismatch the caller drops every shape and live query (clients refetch with
 * `409 must-refetch`), starts again from a fresh slot and logs why.
 */

import { formatLsn, parseLsn } from "../offset.ts";
import type { AppliedCommit, DatabaseIdentity } from "../storage/interface.ts";
import type { CommittedTransaction, RelationInfo } from "../types.ts";
import type { PostgresWireClient } from "./wire.ts";
import { relationsHaveSameShape, type SchemaChangeEvent } from "./ingestor.ts";

export interface SystemIdentification extends DatabaseIdentity {
  /** Flushed WAL position: the end of the history Postgres can stream. */
  xlogPos: bigint;
}

/**
 * Runs `IDENTIFY_SYSTEM` on a replication connection. Returns null when the server
 * does not answer it with a row (test doubles); real Postgres always does.
 */
export async function identifySystem(
  client: PostgresWireClient
): Promise<SystemIdentification | null> {
  const results = await client.query("IDENTIFY_SYSTEM");
  const row = results[results.length - 1]?.rows[0];
  if (!row?.systemid || !row.timeline || !row.xlogpos) return null;
  return {
    systemId: row.systemid,
    timeline: Number(row.timeline),
    xlogPos: parseLsn(row.xlogpos),
  };
}

/**
 * Reads where the database's current timeline history left `fromTimeline`: the
 * switch point in the history file of `currentTimeline`. Null when `fromTimeline`
 * is not an ancestor of the current timeline (or the file cannot be read).
 */
export async function readTimelineSwitchPoint(
  client: PostgresWireClient,
  currentTimeline: number,
  fromTimeline: number
): Promise<bigint | null> {
  let content: string;
  try {
    const results = await client.query(`TIMELINE_HISTORY ${currentTimeline}`);
    const row = results[results.length - 1]?.rows[0];
    content = row?.content ?? "";
  } catch {
    return null;
  }
  return parseTimelineHistory(content, fromTimeline);
}

/**
 * Parses a timeline history file (`<parentTLI>\t<switchpoint>\t<reason>` per line, as
 * written by Postgres; a bytea in hex form is accepted too) and returns where
 * `fromTimeline` ended.
 */
export function parseTimelineHistory(
  content: string,
  fromTimeline: number
): bigint | null {
  let text = content;
  if (text.startsWith("\\x")) {
    text = Buffer.from(text.slice(2), "hex").toString("utf8");
  }
  for (const rawLine of text.split("\n")) {
    const line = rawLine.trim();
    if (line === "" || line.startsWith("#")) continue;
    const [tli, switchPoint] = line.split(/\s+/);
    if (!tli || !switchPoint) continue;
    if (Number(tli) !== fromTimeline) continue;
    try {
      return parseLsn(switchPoint);
    } catch {
      return null;
    }
  }
  return null;
}

export type HistoryCheck = { kind: "same" } | { kind: "changed"; reason: string };

/**
 * Checks 1 to 3 above. `stored` is null for a store written before identities were
 * saved: then only the log end can be compared.
 */
export async function checkDatabaseHistory(input: {
  current: SystemIdentification;
  stored: DatabaseIdentity | null;
  storedLsn: bigint;
  readSwitchPoint: (fromTimeline: number) => Promise<bigint | null>;
}): Promise<HistoryCheck> {
  const { current, stored, storedLsn } = input;
  if (storedLsn <= 0n) return { kind: "same" };
  if (stored && stored.systemId !== current.systemId) {
    return {
      kind: "changed",
      reason: `the database is another Postgres cluster (system identifier ${current.systemId}, was ${stored.systemId})`,
    };
  }
  if (current.xlogPos < storedLsn) {
    return {
      kind: "changed",
      reason: `the database's log ends at ${formatLsn(current.xlogPos)}, before ${formatLsn(storedLsn)} that the server already applied; it was restored to an earlier state`,
    };
  }
  if (stored && stored.timeline !== current.timeline) {
    const switchPoint = await input.readSwitchPoint(stored.timeline);
    if (switchPoint === null) {
      return {
        kind: "changed",
        reason: `the database moved from timeline ${stored.timeline} to ${current.timeline}, which does not descend from it`,
      };
    }
    if (switchPoint < storedLsn) {
      return {
        kind: "changed",
        reason: `the database moved from timeline ${stored.timeline} to ${current.timeline} at ${formatLsn(switchPoint)}, before ${formatLsn(storedLsn)} that the server already applied (point-in-time recovery or a promoted replica)`,
      };
    }
  }
  return { kind: "same" };
}

export class HistoryDivergedError extends Error {
  constructor(reason: string) {
    super(`database history changed: ${reason}`);
    this.name = "HistoryDivergedError";
  }
}

/**
 * Where to start streaming. With a verifier, Postgres is asked to start at the last
 * applied commit's record so it sends that commit again.
 */
export function planReplayCheck(input: {
  storedLsn: bigint;
  lastCommit: AppliedCommit | null;
  slotConfirmedLsn: bigint | null;
}): { startLsn: bigint; verifier: ReplayVerifier | null } {
  const { storedLsn, lastCommit, slotConfirmedLsn } = input;
  const usable =
    lastCommit !== null &&
    lastCommit.lsn <= storedLsn &&
    lastCommit.commitRecordLsn > 0n &&
    lastCommit.commitRecordLsn < lastCommit.lsn;
  // Without a recorded commit (a store from an older version) nothing can be compared.
  // A slot at or past the saved position vouches for everything: a restored slot never
  // confirms more than the history it was restored with.
  if (!usable || slotConfirmedLsn === null || slotConfirmedLsn >= storedLsn) {
    return { startLsn: storedLsn, verifier: null };
  }
  if (slotConfirmedLsn < lastCommit.lsn) {
    return {
      startLsn: lastCommit.commitRecordLsn,
      verifier: new ReplayVerifier(lastCommit, storedLsn),
    };
  }
  // The slot vouches for the last commit but not for the stretch after it, which the
  // server saved without any commit in it (a keepalive position). Any commit Postgres
  // sends there belongs to another history.
  return {
    startLsn: slotConfirmedLsn,
    verifier: new ReplayVerifier(lastCommit, storedLsn, { lastCommitSeen: true }),
  };
}

/**
 * Checks the start of a stream that was asked to resend the last applied commit.
 * `onCommit` says whether a commit is new (`apply`) or a replay of what the store
 * already has (`skip`), and throws `HistoryDivergedError` when the stream is not the
 * history the store was built from.
 */
export class ReplayVerifier {
  private verified = false;
  private readonly lastCommit: AppliedCommit;
  private readonly storedLsn: bigint;

  constructor(
    lastCommit: AppliedCommit,
    storedLsn: bigint,
    options: { lastCommitSeen?: boolean } = {}
  ) {
    this.lastCommit = lastCommit;
    this.storedLsn = storedLsn;
    this.verified = options.lastCommitSeen ?? false;
  }

  get isVerified(): boolean {
    return this.verified;
  }

  onCommit(tx: CommittedTransaction): "apply" | "skip" {
    const last = this.lastCommit;
    if (tx.lsn <= last.lsn && this.verified) {
      throw new HistoryDivergedError(
        `commit ${formatLsn(tx.lsn)} arrived after ${formatLsn(last.lsn)}`
      );
    }
    // Before the last commit comes back: an older commit, already in the store.
    if (tx.lsn < last.lsn) return "skip";
    if (tx.lsn === last.lsn) {
      if (
        tx.xid !== last.xid ||
        tx.commitTimestampUs !== last.commitTimestampUs ||
        (tx.commitRecordLsn !== undefined &&
          tx.commitRecordLsn !== last.commitRecordLsn)
      ) {
        throw new HistoryDivergedError(
          `the commit at ${formatLsn(last.lsn)} is transaction ${tx.xid}, but the server applied transaction ${last.xid} there`
        );
      }
      this.verified = true;
      return "skip";
    }
    if (!this.verified) {
      throw new HistoryDivergedError(
        `the stream reached ${formatLsn(tx.lsn)} without the commit at ${formatLsn(last.lsn)} (transaction ${last.xid}) that the server applied`
      );
    }
    if (tx.lsn <= this.storedLsn) {
      // Nothing was applied between the last commit and the saved position, so a
      // commit there belongs to another history.
      throw new HistoryDivergedError(
        `commit ${formatLsn(tx.lsn)} is in a range the server applied without it`
      );
    }
    return "apply";
  }

  /**
   * A keepalive's position is how far Postgres has read and sent. Past the last
   * applied commit without having sent it, the commit is not in this history.
   * Only call it between transactions.
   */
  onStreamPosition(walEnd: bigint): void {
    if (this.verified) return;
    if (walEnd >= this.lastCommit.lsn) {
      throw new HistoryDivergedError(
        `the stream passed ${formatLsn(this.lastCommit.lsn)} without the commit there (transaction ${this.lastCommit.xid}) that the server applied`
      );
    }
  }
}

/**
 * Keeps a replayed commit's relation messages from reaching shapes and live queries.
 *
 * A replayed commit is older than what the server applied, so pgoutput sends the
 * relation as it was then. Shapes created after a later ALTER TABLE hold the newer
 * relation; treating the replayed one as a schema change would drop them for nothing,
 * and so would the next relation message, which brings the table back to its current
 * form. While the replay lasts, schema changes are held back and the relation each
 * table had before the replay is kept as its baseline. The first relation message
 * after the replay is compared with that baseline: a schema change is reported only
 * if they differ. The assembler keeps the replayed relation, because pgoutput sends a
 * relation only once per session unless the table changes again.
 */
export class ReplayRelationGuard {
  private readonly isReplaying: () => boolean;
  /**
   * One entry per table touched by the replay: its relation from before the replay,
   * and every OID and name it went by since. A table dropped and recreated after the
   * last applied commit comes back under another OID than the one replayed, so the
   * entry is found by either.
   */
  private readonly entries: Array<{ base: RelationInfo; oids: Set<number>; names: Set<string> }> = [];

  constructor(isReplaying: () => boolean) {
    this.isReplaying = isReplaying;
  }

  private find(rel: RelationInfo) {
    const name = relationName(rel);
    return this.entries.find((e) => e.oids.has(rel.oid) || e.names.has(name));
  }

  /** The schema change to report now, or null to hold it back. */
  onSchemaChange(evt: SchemaChangeEvent): SchemaChangeEvent | null {
    if (this.isReplaying()) {
      const entry = this.find(evt.current) ?? this.find(evt.previous);
      if (entry) {
        entry.oids.add(evt.current.oid);
        entry.names.add(relationName(evt.current));
      } else {
        this.entries.push({
          base: evt.previous,
          oids: new Set([evt.previous.oid, evt.current.oid]),
          names: new Set([relationName(evt.previous), relationName(evt.current)]),
        });
      }
      return null;
    }
    // After the replay, onRelation compares with the baseline instead.
    return this.find(evt.current) ? null : evt;
  }

  /**
   * Whether shapes and live queries should observe this relation, and the schema
   * change against the pre-replay baseline, if any.
   */
  onRelation(rel: RelationInfo): { observe: boolean; schemaChange: SchemaChangeEvent | null } {
    const entry = this.find(rel);
    if (this.isReplaying()) return { observe: entry === undefined, schemaChange: null };
    if (entry === undefined) return { observe: true, schemaChange: null };
    this.entries.splice(this.entries.indexOf(entry), 1);
    const base = entry.base;
    const same = base.oid === rel.oid && relationsHaveSameShape(base, rel);
    return { observe: true, schemaChange: same ? null : { previous: base, current: rel } };
  }
}

function relationName(rel: RelationInfo): string {
  return JSON.stringify([rel.schema, rel.table]);
}
