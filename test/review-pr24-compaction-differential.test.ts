/**
 * Randomised differential test for log compaction (review of PR #24).
 *
 * A client that stopped at any offset it could legally hold must converge to the
 * same final row set after compaction as a client that read the uncompacted log,
 * and the in-memory and SQLite stores must serve the same messages.
 */
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { compareOffsets, formatOffset, type ShapeLogOffset } from "../src/offset.ts";
import type {
  RowStateMutation,
  ShapeLogStore,
  StoredLogEntry,
} from "../src/storage/interface.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import {
  isChangeMessage,
  type ChangeMessage,
  type RowData,
  type ShapeLogMessage,
} from "../src/types.ts";

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

type ClientState = Map<string, RowData>;

/**
 * TanStack DB throws on an insert for a row it holds, and an update for a row it lacks
 * leaves a partial row. A delete for an unknown row is ignored.
 */
function applyToClient(state: ClientState, msgs: ShapeLogMessage[], label = "log"): void {
  for (const m of msgs) {
    if (!isChangeMessage(m)) continue;
    const op = m.headers.operation;
    if (op === "insert") {
      assert.ok(!state.has(m.key), `${label}: insert for a row the client already has: ${m.key}`);
      state.set(m.key, { ...m.value });
    } else if (op === "update") {
      assert.ok(state.has(m.key), `${label}: update for a row the client lacks: ${m.key}`);
      state.set(m.key, { ...state.get(m.key), ...m.value });
    } else {
      state.delete(m.key);
    }
  }
}

function snapshotOf(state: ClientState): Record<string, RowData> {
  const out: Record<string, RowData> = {};
  for (const k of [...state.keys()].sort()) out[k] = state.get(k)!;
  return out;
}

/** Reads everything after `offset` with `readChunk`, following chunk boundaries. */
function drain(
  store: ShapeLogStore,
  handle: string,
  offset: string,
  limit: number
): { messages: ShapeLogMessage[]; offsets: string[] } {
  const messages: ShapeLogMessage[] = [];
  const offsets: string[] = [];
  let cursor = offset;
  for (let guard = 0; guard < 100_000; guard++) {
    const res = store.readChunk(handle, cursor, limit);
    messages.push(...res.entries);
    for (const e of res.entries) offsets.push((e as { offset?: string }).offset ?? "?");
    if (!res.hasMore) return { messages, offsets };
    assert.ok(
      cursor === "-1" || compareOffsets(res.nextOffset, cursor) > 0,
      `readChunk made no progress after ${cursor} (next ${res.nextOffset})`
    );
    cursor = res.nextOffset;
  }
  throw new Error("drain did not terminate");
}

interface Scenario {
  handle: string;
  stores: Array<{ name: string; store: ShapeLogStore }>;
  truth: ClientState;
  /** Client state as it was after reading up to and including each offset. */
  history: Array<{ offset: string; state: Record<string, RowData> }>;
  cleanup: () => void;
  sqlitePath: string;
}

function makeScenario(seed: number): Scenario {
  const handle = `h-${seed}`;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "pr24-compact-"));
  const sqlitePath = path.join(dir, "log.sqlite");
  const stores: Scenario["stores"] = [
    { name: "memory", store: new SqliteShapeLogStore(":memory:") },
    { name: "sqlite", store: new SqliteShapeLogStore(sqlitePath) },
  ];
  for (const { store } of stores) {
    store.initShape({
      handle,
      shapeKey: "public.items",
      definition: { schema: "public", table: "items", replica: "default" },
      schema: { id: { type: "int4" }, v: { type: "text" }, w: { type: "text" } },
      snapshotLsn: 10n,
      chunkBytesThreshold: 400,
      latestOffset: "0_0",
      minValidOffset: "-1",
      createdAtMs: 1,
    });
  }
  return {
    handle,
    stores,
    truth: new Map(),
    history: [{ offset: "-1", state: {} }],
    sqlitePath,
    cleanup: () => {
      for (const { store } of stores) store.close?.();
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}

const keyOf = (id: number) => `"public"."items"/"${id}"`;

function appendAll(
  sc: Scenario,
  entries: StoredLogEntry[],
  muts: RowStateMutation[],
  latest: ShapeLogOffset,
  options?: { forceChunkCheckpoint?: boolean; snapshotEndOffset?: ShapeLogOffset }
): void {
  for (const { store } of sc.stores) {
    // Each store gets its own entry objects (stores cache rawJson on them).
    const copy = entries.map((e) => ({
      ...e,
      message: JSON.parse(JSON.stringify(e.message)) as ShapeLogMessage,
    }));
    store.appendBatch(sc.handle, copy, muts, latest, options);
  }
  for (const e of entries) {
    applyToClient(sc.truth, [e.message]);
    sc.history.push({ offset: e.offset, state: snapshotOf(sc.truth) });
  }
}

function seedSnapshot(sc: Scenario, rand: () => number, keys: number): void {
  const entries: StoredLogEntry[] = [];
  const muts: RowStateMutation[] = [];
  let op = 0;
  for (let id = 0; id < keys; id++) {
    if (rand() < 0.5) continue;
    const offset = formatOffset(0n, op);
    const row = { id: String(id), v: `s${id}`, w: "w0" };
    entries.push({
      txOffset: 0n,
      opOffset: op,
      offset,
      key: keyOf(id),
      operation: "insert",
      message: {
        key: keyOf(id),
        value: row,
        headers: { operation: "insert", relation: ["public", "items"] },
        offset,
      },
    });
    muts.push({ kind: "upsert", key: keyOf(id), row });
    op++;
  }
  if (entries.length > 0) {
    appendAll(sc, entries, muts, entries[entries.length - 1]!.offset);
  }
  const endOffset = formatOffset(0n, Math.max(0, op - 1));
  const control: StoredLogEntry = {
    txOffset: 0n,
    opOffset: Math.max(0, op - 1),
    offset: endOffset,
    key: "__control:snapshot-end",
    operation: "control",
    message: {
      headers: { control: "snapshot-end", xmin: "1", xmax: "2", xip_list: [] },
      offset: endOffset,
    } as ShapeLogMessage,
  };
  appendAll(sc, [control], [], endOffset, {
    forceChunkCheckpoint: true,
    snapshotEndOffset: endOffset,
  });
}

function appendRandomTx(
  sc: Scenario,
  rand: () => number,
  lsn: bigint,
  keys: number
): void {
  const entries: StoredLogEntry[] = [];
  const muts: RowStateMutation[] = [];
  const overlay = new Map<string, RowData | null>();
  const current = (k: string) =>
    overlay.has(k) ? overlay.get(k)! : (sc.truth.get(k) ?? null);
  const nOps = 1 + Math.floor(rand() * 4);
  for (let i = 0; i < nOps; i++) {
    const id = Math.floor(rand() * keys);
    const key = keyOf(id);
    const existing = current(key);
    const offset = formatOffset(lsn, entries.length);
    let msg: ChangeMessage;
    let operation: "insert" | "update" | "delete";
    if (existing === null) {
      operation = "insert";
      const row = { id: String(id), v: `i${lsn}`, w: `w${lsn}` };
      msg = { key, value: row, headers: { operation, relation: ["public", "items"] }, offset };
      overlay.set(key, row);
      muts.push({ kind: "upsert", key, row });
    } else if (rand() < 0.35) {
      operation = "delete";
      msg = {
        key,
        value: { id: String(id) },
        headers: { operation, relation: ["public", "items"] },
        offset,
      };
      overlay.set(key, null);
      muts.push({ kind: "delete", key });
    } else {
      operation = "update";
      // Partial update: the key plus one changed column, like replica=default.
      const patch: RowData =
        rand() < 0.5
          ? { id: String(id), v: `u${lsn}_${i}` }
          : { id: String(id), w: `x${lsn}_${i}` };
      msg = { key, value: patch, headers: { operation, relation: ["public", "items"] }, offset };
      const row = { ...existing, ...patch };
      overlay.set(key, row);
      muts.push({ kind: "upsert", key, row });
    }
    entries.push({ txOffset: lsn, opOffset: entries.length, offset, key, operation, message: msg });
  }
  appendAll(sc, entries, muts, entries[entries.length - 1]!.offset);
}

function checkConvergence(sc: Scenario, label: string, minValid: string): void {
  const finalState = snapshotOf(sc.truth);
  const reference = new Map<string, string>();
  for (const { name, store } of sc.stores) {
    assert.equal(
      store.getShapeMeta(sc.handle)!.minValidOffset,
      minValid,
      `${label}: ${name} minValidOffset`
    );
    for (const start of sc.history) {
      if (
        start.offset !== "-1" &&
        minValid !== "-1" &&
        compareOffsets(start.offset, minValid) < 0
      ) {
        continue; // this client is told to refetch
      }
      for (const limit of [3, 1000]) {
        const { messages, offsets } = drain(store, sc.handle, start.offset, limit);
        const state: ClientState = new Map(Object.entries(start.state));
        applyToClient(state, messages, `${label}: ${name} from ${start.offset}`);
        assert.deepEqual(
          snapshotOf(state),
          finalState,
          `${label}: ${name} client resuming from ${start.offset} (limit ${limit}) did not converge`
        );
        for (let i = 1; i < offsets.length; i++) {
          assert.ok(
            compareOffsets(offsets[i]!, offsets[i - 1]!) >= 0,
            `${label}: ${name} served offsets out of order after ${start.offset}`
          );
        }
        const sig = JSON.stringify(messages);
        const refKey = `${start.offset}|${limit}`;
        const prior = reference.get(refKey);
        if (prior === undefined) reference.set(refKey, sig);
        else {
          assert.equal(
            sig,
            prior,
            `${label}: memory and sqlite served different logs after ${start.offset}`
          );
        }
      }
    }
    // Row state is never touched by compaction.
    const rows: Record<string, RowData> = {};
    const all = store.getAllRowStates(sc.handle);
    for (const k of [...all.keys()].sort()) rows[k] = all.get(k)!;
    assert.deepEqual(rows, finalState, `${label}: ${name} row state`);
    const { messages } = drain(store, sc.handle, "-1", 1_000_000);
    void messages;
  }
}

describe("Compaction differential (memory vs SQLite vs uncompacted replay)", () => {
  for (const purgeTombstones of [false, true]) {
    // 60 seeds against an on-disk SQLite file take several seconds on a busy
    // machine; Bun's default per-test limit is 5 s.
    it(`clients at every offset converge after repeated compaction (purgeTombstones=${purgeTombstones})`, { timeout: 120_000 }, () => {
      for (let seed = 1; seed <= 60; seed++) {
        const rand = mulberry32(seed * 7919 + (purgeTombstones ? 1 : 0));
        const sc = makeScenario(seed);
        try {
          const keys = 3 + Math.floor(rand() * 6);
          seedSnapshot(sc, rand, keys);
          let lsn = 100n;
          let minValid = "-1";
          const rounds = 2 + Math.floor(rand() * 4);
          for (let round = 0; round < rounds; round++) {
            const txs = 1 + Math.floor(rand() * 8);
            for (let t = 0; t < txs; t++) {
              lsn += BigInt(1 + Math.floor(rand() * 50));
              appendRandomTx(sc, rand, lsn, keys);
            }
            checkConvergence(sc, `seed ${seed} round ${round} before compact`, minValid);

            const keepTailCount = Math.floor(rand() * 6);
            const counts: number[] = [];
            let lastHeadOffset: string | null = null;
            for (const { store } of sc.stores) {
              const total = store.getEntryCount(sc.handle);
              if (total - keepTailCount > 1) {
                const all = drainAllOffsets(store, sc.handle);
                lastHeadOffset = all[total - keepTailCount - 1]!;
              }
              const stats = store.compact(sc.handle, { keepTailCount, purgeTombstones });
              counts.push(stats.remainingEntries);
              assert.equal(
                store.getEntryCount(sc.handle),
                stats.remainingEntries,
                `seed ${seed}: getEntryCount after compact`
              );
            }
            assert.equal(counts[0], counts[1], `seed ${seed}: remainingEntries differ`);
            if (
              purgeTombstones &&
              lastHeadOffset !== null &&
              // A snapshot-only head has no WAL deletes. Its earlier pages must still resume.
              !lastHeadOffset.startsWith("0_") &&
              (minValid === "-1" || compareOffsets(lastHeadOffset, minValid) > 0)
            ) {
              minValid = lastHeadOffset;
            }
            checkConvergence(sc, `seed ${seed} round ${round} after compact`, minValid);
          }

          // Restart: a fresh SQLite store over the same file serves the same log.
          const sqlite = sc.stores[1]!.store as SqliteShapeLogStore;
          const before = JSON.stringify(drain(sqlite, sc.handle, "-1", 1000).messages);
          const countBefore = sqlite.getEntryCount(sc.handle);
          sqlite.close();
          const reopened = new SqliteShapeLogStore(sc.sqlitePath);
          sc.stores[1] = { name: "sqlite", store: reopened };
          assert.equal(
            JSON.stringify(drain(reopened, sc.handle, "-1", 1000).messages),
            before,
            `seed ${seed}: log differs after reopening the SQLite file`
          );
          assert.equal(reopened.getEntryCount(sc.handle), countBefore);
          checkConvergence(sc, `seed ${seed} after reopen`, minValid);
        } finally {
          sc.cleanup();
        }
      }
    });
  }
});

/** All entry offsets in log order, including control entries. */
function drainAllOffsets(store: ShapeLogStore, handle: string): string[] {
  const out: string[] = [];
  let cursor = "-1";
  for (let guard = 0; guard < 100_000; guard++) {
    const res = store.readChunk(handle, cursor, 1_000_000);
    for (const e of res.entries) out.push((e as { offset: string }).offset);
    if (!res.hasMore) return out;
    cursor = res.nextOffset;
  }
  throw new Error("drainAllOffsets did not terminate");
}
