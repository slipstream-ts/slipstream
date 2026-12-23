import type { DatabaseSync } from "node:sqlite";

/** 1 MiB of 4 KiB pages: about 1 ms of work per slice. */
const SLICE_PAGES = 256;
const START_DELAY_MS = 1_000;
const SLICE_INTERVAL_MS = 50;
/**
 * Slices between checkpoints. A slice only writes to the WAL, and the file gets shorter at a
 * checkpoint, so waiting for the automatic one would first take 16 MB more of a full disk.
 */
const CHECKPOINT_SLICES = 4;
/** Free space below these is kept: later writes reuse it without growing the file again. */
const START_ABOVE_BYTES = 16 * 1024 * 1024;
const STOP_AT_BYTES = 8 * 1024 * 1024;

/**
 * Returns free pages of an `auto_vacuum = INCREMENTAL` database to the filesystem, in
 * short slices between other work. It starts once more than a fifth of the file is free
 * and stops at a tenth, so a file whose space is freed and reused does not shrink and
 * grow in turns. No timer runs while there is nothing to free.
 */
export class IdleVacuum {
  private readonly db: DatabaseSync;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private running = false;
  /** Slices whose pages the file does not reflect yet. */
  private uncheckpointed = 0;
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
      try {
        const more = this.slice();
        if (this.uncheckpointed >= (more ? CHECKPOINT_SLICES : 1)) this.checkpoint();
        if (more) this.arm(SLICE_INTERVAL_MS);
      } catch {
        // No room or an I/O error: wait until something is freed again. What was freed so far
        // is still in the WAL, and copying it into the file needs no new space.
        this.running = false;
        try {
          if (this.uncheckpointed > 0) this.checkpoint();
        } catch {
          // The next run or automatic checkpoint does it.
        }
      }
    }, delayMs);
    this.timer.unref?.();
  }

  private checkpoint(): void {
    if (this.db.isTransaction) return;
    const row = this.db.prepare("PRAGMA wal_checkpoint(PASSIVE)").get() as { busy: number };
    // Busy: another process reads the file. The next checkpoint covers these pages too.
    if (Number(row.busy) === 0) this.uncheckpointed = 0;
  }

  /** Frees one slice. Returns whether to come back for another. */
  private slice(): boolean {
    if (this.db.isTransaction) return true;
    const free = this.pragma("freelist_count");
    const pages = this.pragma("page_count");
    const pageSize = this.pragma("page_size");
    const keep = this.running
      ? Math.max(STOP_AT_BYTES / pageSize, pages / 10)
      : Math.max(START_ABOVE_BYTES / pageSize, pages / 5);
    this.running = free > keep;
    if (!this.running) return false;
    this.db.exec(`PRAGMA incremental_vacuum(${SLICE_PAGES});`);
    this.running = this.pragma("freelist_count") < free;
    if (this.running) this.uncheckpointed++;
    return this.running;
  }

  private pragma(name: string): number {
    const row = this.db.prepare(`PRAGMA ${name}`).get() as Record<string, number>;
    return Number(row[name]);
  }
}
