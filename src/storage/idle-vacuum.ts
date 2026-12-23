import type { DatabaseSync } from "node:sqlite";

/** 1 MiB of 4 KiB pages: about 1 ms of work per slice. */
const SLICE_PAGES = 256;
const START_DELAY_MS = 1_000;
const SLICE_INTERVAL_MS = 50;
const CHECKPOINT_RETRY_MS = 5_000;
/**
 * Slices between checkpoints. A slice only writes to the WAL, and the file gets shorter at a
 * checkpoint, so waiting for the automatic one would first take 16 MB more of a full disk.
 */
const CHECKPOINT_SLICES = 4;
/** Free space below these is kept: later writes reuse it without growing the file again. */
const START_ABOVE_BYTES = 16 * 1024 * 1024;
const STOP_AT_BYTES = 8 * 1024 * 1024;
/**
 * The shares of a large file that are kept stop here. The server evicts queries when a disk
 * has less than 512 MB left, and what that frees must reach the disk.
 */
const MAX_START_ABOVE_BYTES = 128 * 1024 * 1024;
const MAX_STOP_AT_BYTES = 64 * 1024 * 1024;

/**
 * Returns free pages of an `auto_vacuum = INCREMENTAL` database to the filesystem, in
 * short slices between other work. It starts once more than a fifth of the file (at most
 * 128 MB) is free and stops at a tenth, so a file whose space is freed and reused does not shrink and
 * grow in turns. No timer runs while there is nothing to free.
 */
export class IdleVacuum {
  private readonly db: DatabaseSync;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private running = false;
  /** Slices whose pages the file does not reflect yet. */
  private uncheckpointed = 0;
  /** The last slice failed, with nothing to checkpoint from the slices before it. */
  private failedBefore = false;
  private closed = false;

  constructor(db: DatabaseSync) {
    this.db = db;
    // Databases created before `auto_vacuum` was set cannot give pages back.
    if (this.pragma("auto_vacuum") !== 2) this.closed = true;
    // Free space can also be left from before a restart.
    this.schedule();
  }

  /** Call after work that can free many pages. Cheap, also inside a transaction. */
  schedule(): void {
    if (!this.closed && this.timer === null) this.arm(START_DELAY_MS);
  }

  close(): void {
    this.closed = true;
    if (this.timer !== null) clearTimeout(this.timer);
    this.timer = null;
  }

  private arm(delayMs: number): void {
    this.timer = setTimeout(() => {
      this.timer = null;
      if (this.closed || !this.db.isOpen) return;
      const next = this.step();
      if (next !== null) this.arm(next);
    }, delayMs);
    this.timer.unref?.();
  }

  /** Does the next piece of work. Returns the wait until the one after it, or null when done. */
  private step(): number | null {
    if (this.db.isTransaction) return SLICE_INTERVAL_MS;
    let more = true;
    let failed = false;
    if (this.uncheckpointed < CHECKPOINT_SLICES) {
      try {
        more = this.slice();
      } catch {
        failed = true; // No room or an I/O error.
      }
    }
    if (!failed && this.uncheckpointed < (more ? CHECKPOINT_SLICES : 1)) {
      return more ? SLICE_INTERVAL_MS : null;
    }
    const freed = this.uncheckpointed > 0;
    // More slices would only grow the WAL while another process reads an older state.
    if (!this.checkpoint()) return freed ? CHECKPOINT_RETRY_MS : null;
    if (!failed) return more ? SLICE_INTERVAL_MS : null;
    // A checkpoint needs no new space and makes some: the file gets shorter, or the WAL
    // starts over. When that does not help either, wait until something is freed again.
    if (!freed && this.failedBefore) {
      this.failedBefore = false;
      return null;
    }
    this.failedBefore = !freed;
    return SLICE_INTERVAL_MS;
  }

  /** Copies the WAL into the file, which then gets shorter. Returns whether all of it went. */
  private checkpoint(): boolean {
    try {
      const row = this.db.prepare("PRAGMA wal_checkpoint(PASSIVE)").get() as {
        busy: number;
        log: number;
        checkpointed: number;
      };
      if (Number(row.busy) !== 0 || Number(row.log) !== Number(row.checkpointed)) return false;
    } catch {
      return false;
    }
    this.uncheckpointed = 0;
    return true;
  }

  /** Frees one slice. Returns whether to come back for another. */
  private slice(): boolean {
    const free = this.pragma("freelist_count");
    const pages = this.pragma("page_count");
    const pageSize = this.pragma("page_size");
    const keep = this.running
      ? Math.max(STOP_AT_BYTES / pageSize, Math.min(pages / 10, MAX_STOP_AT_BYTES / pageSize))
      : Math.max(START_ABOVE_BYTES / pageSize, Math.min(pages / 5, MAX_START_ABOVE_BYTES / pageSize));
    this.running = free > keep;
    if (!this.running) return false;
    this.db.exec(`PRAGMA incremental_vacuum(${SLICE_PAGES});`);
    this.running = this.pragma("freelist_count") < free;
    if (this.running) {
      this.uncheckpointed++;
      this.failedBefore = false;
    }
    return this.running;
  }

  private pragma(name: string): number {
    const row = this.db.prepare(`PRAGMA ${name}`).get() as Record<string, number>;
    return Number(row[name]);
  }
}
