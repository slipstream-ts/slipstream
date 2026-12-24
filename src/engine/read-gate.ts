/**
 * Lets whoever sends responses tell the engine that it has no room for another
 * large one, so that a shape does not read a chunk from storage only for the
 * response to be refused afterwards.
 *
 * Reading a 10 MB chunk takes tens of milliseconds on the main thread and leaves
 * about twice its size for the garbage collector. A burst of requests that are all
 * going to be refused must not each pay that first.
 */

import type { ShapeLogStore } from "../storage/interface.ts";

/** A read result above this size counts as large. */
export const LARGE_READ_BYTES = 64 * 1024;

/** Memory one pre-serialized item takes besides its text: string header and array slot. */
const ITEM_OVERHEAD_BYTES = 32;

/**
 * Approximate memory held by pre-serialized JSON items: their length in UTF-16 code
 * units (one byte each for ASCII rows) plus a fixed overhead per item.
 */
export function rawItemsSize(items: readonly string[]): number {
  let total = items.length * ITEM_OVERHEAD_BYTES;
  for (let i = 0; i < items.length; i++) total += items[i]!.length;
  return total;
}

export interface ReadGate {
  /**
   * True for a short while after a large response had to be refused, as long as
   * there is still no room for one like it.
   */
  readonly refusingLargeReads: boolean;
}

/** Thrown instead of reading when the gate is refusing. Answer `503` with `Retry-After`. */
export class ReadRefusedError extends Error {
  constructor() {
    super("No room to send another large response right now");
    this.name = "ReadRefusedError";
  }
}

// Keyed by store: a server has one store, and every shape already holds it, so the
// gate reaches each shape without passing through the constructors in between.
const gates = new WeakMap<ShapeLogStore, ReadGate>();

export function setReadGate(store: ShapeLogStore, gate: ReadGate | null): void {
  if (gate) gates.set(store, gate);
  else gates.delete(store);
}

export function readGateFor(store: ShapeLogStore): ReadGate | undefined {
  return gates.get(store);
}
