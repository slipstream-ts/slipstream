import type { DatabaseSync } from "node:sqlite";
import type { ShapeLogOffset } from "../offset.ts";

export interface PendingShape {
  handle: string;
  floor: string;
  latest: ShapeLogOffset;
  chunkBytes: number;
  rows: number;
  entries: number;
  emptyBase: boolean;
}

// A durable marker precedes the first page. Removing it and advancing the
// replication position are one commit. Leftover undo rows without a marker
// are garbage, never a reason to undo an already published transaction.
export class StagingJournal {
  private readonly db: DatabaseSync;
  readonly pending = new Map<string, PendingShape>();
  readonly remember;
  readonly previous;
  private readonly clearPage;

  constructor(db: DatabaseSync) {
    this.db = db;
    db.exec(`
      CREATE TABLE IF NOT EXISTS pending_shapes (
        handle TEXT PRIMARY KEY, floor TEXT NOT NULL, empty_base INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS pending_rows (
        handle TEXT NOT NULL, row_key TEXT NOT NULL, row_json TEXT,
        PRIMARY KEY (handle,row_key)
      );
    `);
    this.remember = db.prepare(`INSERT OR IGNORE INTO pending_rows VALUES
      (?,?,(SELECT row_json FROM shape_rows WHERE handle=? AND row_key=?))`);
    this.previous = db.prepare("SELECT row_json FROM pending_rows WHERE handle=? AND row_key=?");
    this.clearPage = db.prepare(
      "DELETE FROM pending_rows WHERE rowid IN (SELECT rowid FROM pending_rows LIMIT 512)"
    );
  }

  start(shape: PendingShape): void {
    this.db
      .prepare("INSERT INTO pending_shapes VALUES (?,?,?)")
      .run(shape.handle, shape.floor, Number(shape.emptyBase));
    this.pending.set(shape.handle, shape);
  }

  publish(): void {
    const update = this.db.prepare(`UPDATE shapes SET latest_offset=?, current_chunk_bytes=?,
      log_count=log_count+?,row_count=row_count+? WHERE handle=?`);
    for (const s of this.pending.values()) {
      if (!update.run(s.latest, s.chunkBytes, s.entries, s.rows, s.handle).changes) {
        throw new Error("Shape removed during transaction");
      }
    }
    this.db.exec("DELETE FROM pending_shapes");
  }

  // Each page is independently restartable. For imports into empty shapes the log
  // itself is the undo list. Remove rows and their log entries in one commit.
  *recover(): Generator<void> {
    const db = this.db;
    const markers = db.prepare("SELECT * FROM pending_shapes").all();
    for (const marker of markers) {
      const handle = marker.handle as string;
      const floor = marker.floor as string;
      const log =
        "SELECT seq FROM shape_log WHERE handle=? AND tx_sort>=? ORDER BY tx_sort,op_offset,seq LIMIT 512";
      const removeLog = db.prepare("DELETE FROM shape_log WHERE seq IN (" + log + ")");
      const removeInserts = db.prepare(`DELETE FROM shape_rows WHERE handle=? AND row_key IN
        (SELECT row_key FROM shape_log WHERE seq IN (${log}))`);
      const undo = "SELECT rowid FROM pending_rows WHERE handle=? ORDER BY row_key LIMIT 512";
      const remove = db.prepare(`DELETE FROM shape_rows WHERE handle=? AND row_key IN
        (SELECT row_key FROM pending_rows WHERE rowid IN (${undo}))`);
      const restore = db.prepare(`INSERT INTO shape_rows SELECT handle,row_key,row_json
        FROM pending_rows WHERE rowid IN (${undo}) AND row_json IS NOT NULL`);
      const forget = db.prepare("DELETE FROM pending_rows WHERE rowid IN (" + undo + ")");
      const page = (fn: () => number | bigint) => {
        db.exec("BEGIN IMMEDIATE");
        try {
          const n = fn();
          db.exec("COMMIT");
          return Number(n);
        } catch (err) {
          if (db.isTransaction) db.exec("ROLLBACK");
          throw err;
        }
      };
      if (!marker.empty_base) {
        while (
          page(() => {
            remove.run(handle, handle);
            restore.run(handle);
            return forget.run(handle).changes;
          })
        )
          yield;
      }
      while (
        page(() => {
          if (marker.empty_base) removeInserts.run(handle, handle, floor);
          return removeLog.run(handle, floor).changes;
        })
      )
        yield;
      const chunks = db.prepare(`DELETE FROM shape_chunks WHERE handle=? AND offset_str IN
        (SELECT offset_str FROM shape_chunks WHERE handle=? AND tx_sort>=? LIMIT 512)`);
      while (chunks.run(handle, handle, floor).changes) yield;
      db.prepare("DELETE FROM pending_shapes WHERE handle=?").run(handle);
      this.pending.delete(handle);
    }
    while (this.clearPage.run().changes) yield;
  }
}
