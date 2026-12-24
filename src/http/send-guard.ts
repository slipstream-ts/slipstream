/**
 * Keeps clients that read slowly, or not at all, from using up the server's memory.
 *
 * A response that the client has not taken yet has to wait somewhere. Small ones wait
 * in the kernel's socket buffer. Large ones wait in this process, and without a limit
 * a few dozen connections that ask for a large response and then stop reading are
 * enough to exhaust a small machine. `SendGuard` bounds that in two ways:
 *
 * - A budget for response data held in memory for clients that have not taken it yet.
 *   A large response has to be admitted before it is sent; beyond the budget the
 *   caller answers `503` with `Retry-After` instead. Data shared by several responses
 *   (the same chunk of the same shape) is counted once.
 * - A send timeout: a response whose client accepted nothing for that long is aborted,
 *   which closes the connection and returns its share of the budget.
 */

import os from "node:os";
import {
  LARGE_READ_BYTES,
  rawItemsSize,
  type ReadGate,
} from "../engine/read-gate.ts";

const MIB = 1024 * 1024;

/**
 * Bodies up to this size are written in one piece and are not counted against the
 * budget: the kernel's socket buffer usually takes them at once. Larger bodies are
 * admitted first and written in slices of this size, so that the send timeout sees
 * progress at least once per slice (60 s per 64 KiB is about 1 kB/s).
 */
export const SEND_SLICE_BYTES = 64 * 1024;

/** Memory one value takes besides its text: object header, pointer, number. */
const VALUE_OVERHEAD_BYTES = 16;

/**
 * About how much memory `value` holds, for rows that wait in memory until they are
 * sent: the length of every string in it plus a fixed amount per value. One pass
 * that builds no text, so it costs little next to serializing the rows, and unlike
 * a sample of the first rows it sees a few huge rows among many small ones.
 */
export function approxValueBytes(value: unknown, depth = 0): number {
  if (typeof value === "string") return value.length + VALUE_OVERHEAD_BYTES;
  if (value === null || typeof value !== "object") return VALUE_OVERHEAD_BYTES;
  if (ArrayBuffer.isView(value)) return value.byteLength + VALUE_OVERHEAD_BYTES;
  // Deeper than any row the server builds: count the rest as one value.
  if (depth >= 32) return VALUE_OVERHEAD_BYTES;
  let total = VALUE_OVERHEAD_BYTES;
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      total += approxValueBytes(value[i], depth + 1);
    }
    return total;
  }
  const record = value as Record<string, unknown>;
  for (const key of Object.keys(record)) {
    total += approxValueBytes(record[key], depth + 1);
  }
  return total;
}

/**
 * Charged to every streamed response on top of the data it shares: the compressor's
 * window and output buffer plus the slice being written.
 */
export const STREAM_OVERHEAD_BYTES = 512 * 1024;

export const DEFAULT_SEND_TIMEOUT_MS = 60_000;

/** One eighth of the memory available to the process, between 32 MiB and 256 MiB. */
export function defaultResponseBufferBytes(): number {
  let limit = os.totalmem();
  // Inside a container the cgroup limit is what counts, not the host's memory.
  const constrained =
    typeof process.constrainedMemory === "function"
      ? process.constrainedMemory()
      : 0;
  if (constrained > 0 && constrained < limit) limit = constrained;
  return Math.min(256 * MIB, Math.max(32 * MIB, Math.floor(limit / 8)));
}

export interface SendGuardOptions {
  /**
   * Most bytes of response data held in memory for clients that have not taken them
   * yet. `0` turns the limit off. Default: `defaultResponseBufferBytes()`.
   */
  maxBufferedBytes?: number;
  /**
   * How long a client may accept nothing of a response that is waiting for it before
   * the response is aborted. `0` turns the timeout off. Default: 60 s.
   */
  sendTimeoutMs?: number;
  /** Receives one JSON line per warning (default: `console.error`). */
  log?: (line: string) => void;
}

/** A share of the budget. `release()` gives it back and may be called more than once. */
export interface BufferLease {
  /** Bytes this lease added to the budget when it was granted. */
  readonly bytes: number;
  release(): void;
}

/**
 * Cuts `text` into pieces whose UTF-8 encoding is at most `maxBytes` (unless a single
 * code point exceeds `maxBytes`), for writing one at a time. Each piece is encoded on
 * its own, so a cut never falls between the two halves of a surrogate pair. One row can
 * be many times the slice size, and the send timeout only sees progress between writes.
 */
export function* splitForSending(
  text: string,
  maxBytes: number = SEND_SLICE_BYTES
): Generator<string, void, undefined> {
  if (text.length * 3 <= maxBytes || Buffer.byteLength(text, "utf8") <= maxBytes) {
    yield text;
    return;
  }
  const limit = Math.max(4, maxBytes);
  let at = 0;
  while (at < text.length) {
    let end = at;
    let bytes = 0;
    while (end < text.length) {
      const code = text.charCodeAt(end);
      let charBytes: number;
      let step = 1;
      if (code < 0x80) {
        charBytes = 1;
      } else if (code < 0x800) {
        charBytes = 2;
      } else if (
        code >= 0xd800 &&
        code <= 0xdbff &&
        end + 1 < text.length &&
        text.charCodeAt(end + 1) >= 0xdc00 &&
        text.charCodeAt(end + 1) <= 0xdfff
      ) {
        charBytes = 4;
        step = 2;
      } else {
        charBytes = 3;
      }
      if (bytes + charBytes > limit && end > at) break;
      bytes += charBytes;
      end += step;
    }
    yield text.slice(at, end);
    at = end;
  }
}

/**
 * `splitForSending(text)` with `before` added to the first piece and `after` to the
 * last. The framed text as a whole is never built: for a row of many megabytes that
 * would be a copy of the row for every response that sends it, held for as long as
 * its client does not read, while the row itself is shared.
 */
export function* splitFramed(
  before: string,
  text: string,
  after: string,
  maxBytes: number = SEND_SLICE_BYTES
): Generator<string, void, undefined> {
  // One piece behind, so that `after` goes out with the last one.
  let pending: string | null = null;
  for (const piece of splitForSending(text, maxBytes)) {
    if (pending !== null) yield pending;
    pending = pending === null ? before + piece : piece;
  }
  yield (pending ?? before) + after;
}

/** The part of a Node HTTP/1.1 or HTTP/2 response that the send timeout looks at. */
export interface WatchableResponse {
  /** Bytes written to the response that the socket has not taken yet. */
  readonly writableLength?: number;
  on(event: "drain" | "close" | "finish", listener: () => void): unknown;
  off(event: "drain" | "close" | "finish", listener: () => void): unknown;
}

export interface SendGuardStats {
  /** Bytes currently counted against the budget. */
  bufferedBytes: number;
  maxBufferedBytes: number;
  /** Responses currently watched by the send timeout. */
  watchedResponses: number;
  /** Large responses refused because the budget was used up, since start. */
  refused: number;
  /** Responses aborted because the client stopped accepting data, since start. */
  timedOut: number;
}

interface SharedEntry {
  bytes: number;
  leases: number;
}

interface Watch {
  res: WatchableResponse;
  abort: () => void;
  lastProgressAt: number;
  lastPending: number;
  onDrain: () => void;
  onDone: () => void;
}

const NO_LEASE: BufferLease = Object.freeze({ bytes: 0, release() {} });

/** At most one log line of each kind per this many ms; the rest are counted. */
const REPORT_INTERVAL_MS = 10_000;

/**
 * How long reads that could be large are refused up front after a large response
 * did not fit. Within it a flood of such requests costs one read, not one each.
 */
const REFUSAL_HOLD_MS = 1_000;

export class SendGuard implements ReadGate {
  readonly maxBufferedBytes: number;
  readonly sendTimeoutMs: number;

  private readonly log: (line: string) => void;
  private bufferedBytes = 0;
  private readonly shared = new Map<object, SharedEntry>();
  private readonly watches = new Set<Watch>();
  private sweepTimer: ReturnType<typeof setInterval> | null = null;
  private refused = 0;
  private timedOut = 0;
  private lastRefusedAt = 0;
  private lastRefusedBytes = 0;
  private readonly reports = {
    refused: { lastAt: 0, pending: 0 },
    timedOut: { lastAt: 0, pending: 0 },
  };

  constructor(options: SendGuardOptions = {}) {
    this.maxBufferedBytes = Math.max(
      0,
      Math.floor(options.maxBufferedBytes ?? defaultResponseBufferBytes())
    );
    this.sendTimeoutMs = Math.max(
      0,
      Math.floor(options.sendTimeoutMs ?? DEFAULT_SEND_TIMEOUT_MS)
    );
    this.log = options.log ?? ((line) => console.error(line));
  }

  /**
   * Asks for room to hold a response until its client has taken it: `ownBytes` that
   * belong to this response alone, plus `sharedItems`, a `readChunkRaw` result that
   * other responses may be sending too and that is counted once however many do.
   *
   * Returns `null` when the budget does not allow it; answer `503` then. The first
   * response is always admitted, so one that is larger than the whole budget can still
   * be served when nothing else is in flight. Release the lease when the response has
   * been sent or its connection is gone.
   */
  admit(ownBytes: number, sharedItems?: readonly string[]): BufferLease | null {
    let sharedEntry = sharedItems ? this.shared.get(sharedItems) : undefined;
    const sharedBytes =
      sharedItems && !sharedEntry ? rawItemsSize(sharedItems) : 0;
    // Shared data too small to matter is not tracked at all.
    const trackShared =
      sharedItems !== undefined &&
      (sharedEntry !== undefined || sharedBytes > LARGE_READ_BYTES);
    const needed = ownBytes + (trackShared ? sharedBytes : 0);
    if (needed <= 0 && !trackShared) return NO_LEASE;

    // Joining data that is already held costs nothing and is always allowed.
    if (
      needed > 0 &&
      this.maxBufferedBytes > 0 &&
      this.bufferedBytes > 0 &&
      this.bufferedBytes + needed > this.maxBufferedBytes
    ) {
      this.refused++;
      this.lastRefusedAt = Date.now();
      this.lastRefusedBytes = needed;
      this.report(
        "refused",
        "response buffer is full: answered large responses with 503"
      );
      return null;
    }

    this.bufferedBytes += needed;
    if (trackShared) {
      if (sharedEntry) {
        sharedEntry.leases++;
      } else {
        sharedEntry = { bytes: sharedBytes, leases: 1 };
        this.shared.set(sharedItems!, sharedEntry);
      }
    }

    let released = false;
    return {
      bytes: needed,
      release: () => {
        if (released) return;
        released = true;
        this.bufferedBytes -= ownBytes;
        if (trackShared && --sharedEntry!.leases === 0) {
          this.shared.delete(sharedItems!);
          this.bufferedBytes -= sharedEntry!.bytes;
        }
      },
    };
  }

  /**
   * `admit` for a response that sends `sharedItems` piece by piece, such as an event
   * stream. When the data is large enough to be counted, the stream's own buffers
   * (`STREAM_OVERHEAD_BYTES`) are counted with it; small data costs nothing and is
   * never refused.
   */
  admitStreamed(sharedItems: readonly string[]): BufferLease | null {
    const counted =
      this.shared.has(sharedItems) ||
      rawItemsSize(sharedItems) > LARGE_READ_BYTES;
    return this.admit(counted ? STREAM_OVERHEAD_BYTES : 0, sharedItems);
  }

  /**
   * True for a moment after a large response was refused, while there is still no
   * room for one of that size. Callers use it to refuse before producing the next.
   */
  get refusingLargeReads(): boolean {
    return (
      this.lastRefusedBytes > 0 &&
      this.maxBufferedBytes - this.bufferedBytes < this.lastRefusedBytes &&
      Date.now() - this.lastRefusedAt < REFUSAL_HOLD_MS
    );
  }

  /**
   * Aborts `res` (by calling `abort`) once its client has accepted nothing for
   * `sendTimeoutMs` while data was waiting for it. A response with nothing waiting,
   * such as an idle event stream, is never aborted. Stops watching by itself when the
   * response finishes or closes.
   */
  watch(res: WatchableResponse, abort: () => void): void {
    if (this.sendTimeoutMs <= 0) return;
    const watch: Watch = {
      res,
      abort,
      lastProgressAt: Date.now(),
      lastPending: 0,
      // The socket took everything that was waiting: the client is reading.
      onDrain: () => {
        watch.lastProgressAt = Date.now();
      },
      onDone: () => this.unwatch(watch),
    };
    res.on("drain", watch.onDrain);
    res.on("close", watch.onDone);
    res.on("finish", watch.onDone);
    this.watches.add(watch);
    if (!this.sweepTimer) {
      const everyMs = Math.max(20, Math.min(5_000, this.sendTimeoutMs / 4));
      this.sweepTimer = setInterval(() => this.sweep(), everyMs);
      this.sweepTimer.unref?.();
    }
  }

  /** Like `watch`, but only if the socket did not take the whole response at once. */
  watchIfPending(res: WatchableResponse, abort: () => void): void {
    if (this.sendTimeoutMs > 0 && (res.writableLength ?? 0) > 0) {
      this.watch(res, abort);
    }
  }

  stats(): SendGuardStats {
    return {
      bufferedBytes: this.bufferedBytes,
      maxBufferedBytes: this.maxBufferedBytes,
      watchedResponses: this.watches.size,
      refused: this.refused,
      timedOut: this.timedOut,
    };
  }

  /** Stops the timer and forgets every watched response. Leases stay valid. */
  close(): void {
    for (const watch of Array.from(this.watches)) this.unwatch(watch);
  }

  private unwatch(watch: Watch): void {
    if (!this.watches.delete(watch)) return;
    watch.res.off("drain", watch.onDrain);
    watch.res.off("close", watch.onDone);
    watch.res.off("finish", watch.onDone);
    if (this.watches.size === 0 && this.sweepTimer) {
      clearInterval(this.sweepTimer);
      this.sweepTimer = null;
    }
  }

  private sweep(): void {
    const now = Date.now();
    for (const watch of Array.from(this.watches)) {
      const pending = watch.res.writableLength ?? 0;
      if (pending === 0 || pending < watch.lastPending) {
        // Nothing is waiting, or a write completed since the last look.
        watch.lastProgressAt = now;
      } else if (now - watch.lastProgressAt >= this.sendTimeoutMs) {
        this.unwatch(watch);
        this.timedOut++;
        this.report(
          "timedOut",
          "closed connections whose clients stopped reading the response"
        );
        try {
          watch.abort();
        } catch {
          // The response is already gone.
        }
        continue;
      }
      watch.lastPending = pending;
    }
  }

  private report(kind: "refused" | "timedOut", msg: string): void {
    const slot = this.reports[kind];
    slot.pending++;
    const now = Date.now();
    if (now - slot.lastAt < REPORT_INTERVAL_MS) return;
    slot.lastAt = now;
    const count = slot.pending;
    slot.pending = 0;
    this.log(
      JSON.stringify({
        level: "warn",
        msg,
        count,
        bufferedBytes: this.bufferedBytes,
        maxBufferedBytes: this.maxBufferedBytes,
        sendTimeoutMs: this.sendTimeoutMs,
      })
    );
  }
}
