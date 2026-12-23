/**
 * Clients that read a large response slowly, or not at all, must not be able to use up
 * the server's memory or hold up other requests (issue #89).
 *
 * The socket tests need a response that is larger than what the kernel's socket
 * buffers take on their own. Where a machine's buffers are large enough to take a
 * whole response, those tests skip themselves instead of asserting on a stall that
 * did not happen. The HTTP/2 tests do not depend on the kernel: an unread stream
 * stops at its 64 KiB flow-control window.
 */
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import http from "node:http";
import http2 from "node:http2";
import net from "node:net";
import { after, before, describe, it, type TestContext } from "node:test";
import v8 from "node:v8";
import vm from "node:vm";
import { RawChunkCache } from "../src/engine/raw-chunk-cache.ts";
import { LARGE_READ_BYTES, rawItemsSize } from "../src/engine/read-gate.ts";
import {
  SEND_SLICE_BYTES,
  SendGuard,
  splitForSending,
  splitFramed,
  STREAM_OVERHEAD_BYTES,
  type WatchableResponse,
} from "../src/http/send-guard.ts";
import {
  startServer as startSlipstreamServer,
  type SlipstreamServerConfig,
  type RunningSlipstreamServer,
} from "../src/http/server.ts";
import {
  jsonLinePieces,
  snapshotPlan,
  yieldRawJsonArraySlices,
} from "../src/http/sync-protocol.ts";
import type { ReadRawChunkResult } from "../src/storage/interface.ts";
import { SqliteShapeLogStore } from "../src/storage/sqlite.ts";
import type { RelationInfo, ShapeDefinition } from "../src/types.ts";

const MIB = 1024 * 1024;
const ROW_BODY = "x".repeat(4000);
/** One row of the `wide` table: 150,000 characters, about 260 kB, not all ASCII. */
const WIDE_BODY = "é😀xy".repeat(30_000);
/** Rows per table. One row is a little over 4 kB on the wire. */
const TABLE_ROWS = {
  small: 3,
  mid: 100,
  big: 3_900,
  chunks: 9_000,
  sse: 2_000,
  wide: 8,
};
type Table = keyof typeof TABLE_ROWS;

function relationFor(table: Table): RelationInfo {
  return {
    oid: 7000 + Object.keys(TABLE_ROWS).indexOf(table),
    schema: "public",
    table,
    replicaIdentity: "d",
    columns: [
      { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "body", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };
}

const snapshotProvider = {
  async queryTableSnapshot(def: ShapeDefinition) {
    if (!(def.table in TABLE_ROWS)) throw new Error(`no such table: ${def.table}`);
    const table = def.table as Table;
    const count = TABLE_ROWS[table];
    const rows: Record<string, string>[] = [];
    const body = table === "wide" ? WIDE_BODY : ROW_BODY;
    for (let i = 1; i <= count; i++) rows.push({ id: String(i), body });
    return { relation: relationFor(table), lsn: 100n, rows };
  },
};

/** A store that counts the chunk reads that reach it, by the offset they start after. */
class CountingStore extends SqliteShapeLogStore {
  readonly reads = new Map<string, number>();

  constructor() {
    super(":memory:");
  }

  override readChunkRaw(
    handle: string,
    afterOffset: string,
    limit: number
  ): ReadRawChunkResult {
    this.reads.set(afterOffset, (this.reads.get(afterOffset) ?? 0) + 1);
    return super.readChunkRaw(handle, afterOffset, limit);
  }

  readsAfter(offset: string): number {
    return this.reads.get(offset) ?? 0;
  }

  get totalReads(): number {
    let total = 0;
    for (const n of this.reads.values()) total += n;
    return total;
  }
}

async function startServer(
  config: Partial<SlipstreamServerConfig>
): Promise<{ server: RunningSlipstreamServer; store: CountingStore; port: number }> {
  const store = new CountingStore();
  const server = await startSlipstreamServer({
    port: 0,
    snapshotProvider,
    store,
    ...config,
  });
  return { server, store, port: Number(new URL(server.url).port) };
}

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitFor(
  what: string,
  condition: () => boolean,
  timeoutMs = 10_000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(5);
  }
}

/** Sends a request on a raw socket and never reads the answer. */
function stalledClient(port: number, path: string): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, "127.0.0.1");
    socket.pause();
    socket.once("error", reject);
    socket.once("connect", () => {
      socket.off("error", reject);
      socket.on("error", () => {});
      socket.write(`GET ${path} HTTP/1.1\r\nHost: localhost\r\n\r\n`);
      resolve(socket);
    });
  });
}

interface Got {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: string;
}

/** A request whose answer is read right away, or `everyBytes` at a time with pauses. */
function get(
  port: number,
  path: string,
  options: { headers?: Record<string, string>; pauseMs?: number; everyBytes?: number } = {}
): Promise<Got> {
  return new Promise((resolve, reject) => {
    const req = http.get(
      { host: "127.0.0.1", port, path, headers: options.headers, agent: false },
      (res) => {
        const parts: Buffer[] = [];
        let sinceLastPause = 0;
        res.on("data", (part: Buffer) => {
          parts.push(part);
          sinceLastPause += part.byteLength;
          if (options.pauseMs && sinceLastPause >= (options.everyBytes ?? MIB)) {
            sinceLastPause = 0;
            res.pause();
            setTimeout(() => res.resume(), options.pauseMs);
          }
        });
        res.on("error", reject);
        res.on("end", () =>
          resolve({
            status: res.statusCode ?? 0,
            headers: res.headers,
            body: Buffer.concat(parts).toString("utf8"),
          })
        );
      }
    );
    req.on("error", reject);
  });
}

function rowIds(body: string): number[] {
  const messages = JSON.parse(body) as { value?: { id: string } }[];
  return messages.filter((m) => m.value).map((m) => Number(m.value!.id));
}

function assertAllRows(body: string, table: Table, from = 1): void {
  const ids = rowIds(body);
  assert.equal(ids.length, TABLE_ROWS[table] - from + 1);
  assert.equal(ids[0], from);
  assert.equal(ids[ids.length - 1], TABLE_ROWS[table]);
}

/**
 * True once every stalled client's response is waiting in the server. False when the
 * kernel took whole responses, so that nothing is left waiting.
 */
async function responsesAreWaiting(
  server: RunningSlipstreamServer,
  clients: number
): Promise<boolean> {
  try {
    await waitFor(
      "the stalled responses",
      () => server.sendGuard.stats().watchedResponses >= clients,
      5_000
    );
  } catch {
    return false;
  }
  await sleep(150);
  return server.sendGuard.stats().watchedResponses >= clients;
}

const KERNEL_TOOK_IT = "the kernel's socket buffers took the whole response";

describe("RawChunkCache", () => {
  const result = (items: string[]): ReadRawChunkResult => ({
    rawJsonItems: items,
    hasMore: true,
    nextOffset: "0_1",
    hitChunkBoundary: true,
  });

  it("gives every reader of the same range the same rows while one of them holds them", () => {
    const cache = new RawChunkCache();
    let loads = 0;
    const load = () => {
      loads++;
      return result(["a", "b"]);
    };
    // A response keeps the rows, not the object around them.
    const rows = cache.read("-1", 100, load).rawJsonItems;
    const second = cache.read("-1", 100, load);
    assert.equal(second.rawJsonItems, rows);
    assert.deepEqual(second, result(["a", "b"]));
    assert.equal(loads, 1);

    // Another start or another limit is another read.
    assert.notEqual(cache.read("0_1", 100, load).rawJsonItems, rows);
    assert.notEqual(cache.read("-1", 50, load).rawJsonItems, rows);
    assert.equal(loads, 3);
  });

  it("forgets everything on clear() and does not keep empty reads", () => {
    const cache = new RawChunkCache();
    let loads = 0;
    const first = cache.read("-1", 100, () => (loads++, result(["a"])));
    cache.clear();
    assert.equal(cache.size, 0);
    const second = cache.read("-1", 100, () => (loads++, result(["a", "b"])));
    assert.deepEqual(first.rawJsonItems, ["a"]);
    assert.deepEqual(second.rawJsonItems, ["a", "b"]);
    assert.equal(loads, 2);

    // An empty read is the tail of the log: the next one may find new rows.
    cache.read("9_9", 100, () => (loads++, result([])));
    cache.read("9_9", 100, () => (loads++, result([])));
    assert.equal(loads, 4);
  });

  it("stays small however many ranges are read, and remembers a large read", () => {
    const cache = new RawChunkCache();
    const held: unknown[] = [];
    for (let i = 0; i < 500; i++) {
      held.push(cache.read(`0_${i}`, 100, () => result(["a"])));
    }
    assert.ok(cache.size <= 500);
    assert.equal(cache.sawLargeRead, false);
    held.length = 0;

    cache.read("-1", 100, () => result(["y".repeat(LARGE_READ_BYTES + 1)]));
    assert.equal(cache.sawLargeRead, true);
  });
});

describe("SendGuard budget", () => {
  const chunk = (bytes: number) => ["z".repeat(bytes)];

  it("counts data shared by several responses once and gives it back with the last one", () => {
    const guard = new SendGuard({ maxBufferedBytes: 10 * MIB, sendTimeoutMs: 0 });
    const shared = chunk(4 * MIB);
    const size = rawItemsSize(shared);

    const a = guard.admit(1000, shared);
    const b = guard.admit(1000, shared);
    assert.ok(a && b);
    assert.equal(guard.stats().bufferedBytes, size + 2000);

    a.release();
    a.release(); // releasing twice gives nothing back twice
    assert.equal(guard.stats().bufferedBytes, size + 1000);
    b.release();
    assert.equal(guard.stats().bufferedBytes, 0);
    guard.close();
  });

  it("refuses what does not fit, but always lets the first response and joiners in", () => {
    const guard = new SendGuard({
      maxBufferedBytes: 10 * MIB,
      sendTimeoutMs: 0,
      log: () => {},
    });

    // Larger than the whole budget, but nothing else is in flight.
    const huge = chunk(12 * MIB);
    const first = guard.admit(0, huge);
    assert.ok(first);

    assert.equal(guard.admit(0, chunk(MIB)), null);
    assert.equal(guard.admit(MIB), null);
    assert.equal(guard.stats().refused, 2);
    assert.equal(guard.refusingLargeReads, true);

    // The same data again costs nothing more.
    const joiner = guard.admit(0, huge);
    assert.ok(joiner);

    first.release();
    joiner.release();
    assert.equal(guard.stats().bufferedBytes, 0);
    assert.equal(guard.refusingLargeReads, false);
    assert.ok(guard.admit(MIB));
    guard.close();
  });

  it("counts a stream's own buffers only together with data that is large", () => {
    const guard = new SendGuard({
      maxBufferedBytes: 6 * MIB,
      sendTimeoutMs: 0,
      log: () => {},
    });
    const small = guard.admitStreamed(["a few new rows"]);
    assert.ok(small);
    assert.equal(small.bytes, 0);

    const large = chunk(4 * MIB);
    const first = guard.admitStreamed(large);
    assert.ok(first);
    assert.equal(first.bytes, rawItemsSize(large) + STREAM_OVERHEAD_BYTES);
    const second = guard.admitStreamed(large);
    assert.ok(second);
    assert.equal(second.bytes, STREAM_OVERHEAD_BYTES);

    // Full for large data, and small data is still let through.
    assert.equal(guard.admitStreamed(chunk(2 * MIB)), null);
    assert.ok(guard.admitStreamed(["more new rows"]));
    first.release();
    second.release();
    assert.equal(guard.stats().bufferedBytes, 0);
    guard.close();
  });

  it("does not track small shared data, and a limit of 0 admits everything", () => {
    const guard = new SendGuard({ maxBufferedBytes: MIB, sendTimeoutMs: 0 });
    guard.admit(0, ["small"]);
    assert.equal(guard.stats().bufferedBytes, 0);
    guard.close();

    const unlimited = new SendGuard({ maxBufferedBytes: 0, sendTimeoutMs: 0 });
    assert.ok(unlimited.admit(100 * MIB));
    assert.ok(unlimited.admit(100 * MIB));
    assert.equal(unlimited.stats().refused, 0);
    unlimited.close();
  });
});

describe("splitForSending", () => {
  it("cuts long text into bounded pieces without breaking a character", () => {
    assert.deepEqual([...splitForSending("short", 10)], ["short"]);

    const text = "a😀".repeat(1000) + "é".repeat(999) + "😀";
    for (const max of [2, 3, 7, 64, 1000]) {
      const pieces = [...splitForSending(text, max)];
      assert.equal(pieces.join(""), text);
      const encoder = new TextEncoder();
      const decoder = new TextDecoder("utf-8", { fatal: true });
      let decoded = "";
      for (const piece of pieces) {
        assert.ok(piece.length > 0 && piece.length <= max);
        // A piece that ended inside a surrogate pair would not survive this.
        decoded += decoder.decode(encoder.encode(piece));
      }
      assert.equal(decoded, text);
    }
  });
});

describe("pieces of framed rows", () => {
  const byteLength = (text: string) => Buffer.byteLength(text, "utf8");

  it("frames the first and the last piece and keeps every piece bounded", () => {
    assert.deepEqual([...splitFramed("data: ", "", "\n\n")], ["data: \n\n"]);
    assert.deepEqual([...splitFramed("data: ", "row", "\n\n")], ["data: row\n\n"]);

    const text = "a😀é".repeat(500);
    for (const max of [4, 7, 64, 100_000]) {
      const pieces = [...splitFramed("<", text, ">", max)];
      assert.equal(pieces.join(""), `<${text}>`);
      for (const piece of pieces) assert.ok(byteLength(piece) <= max + 2);
    }
  });

  it("writes the lines of a large JSON response in bounded pieces whatever the size of its rows", () => {
    const small = Array.from({ length: 300 }, (_, i) => JSON.stringify({ i, text: "é😀" }));
    const huge = JSON.stringify({ body: "é😀xy".repeat(5_000) });
    const trailing = '{"headers":{"control":"up-to-date"}}';
    const cases: Array<[string[], string | null]> = [
      [[], null],
      [[], trailing],
      [["{}"], null],
      [small, trailing],
      [[huge], null],
      [[...small.slice(0, 3), huge, huge, ...small.slice(3, 9), huge], trailing],
    ];
    for (const [rows, tail] of cases) {
      for (const max of [64, 1000, SEND_SLICE_BYTES]) {
        // Lines of a few rows, of many, and the size the server uses.
        for (const lineChars of [1, 200, 5_000, undefined]) {
          const pieces = [...jsonLinePieces(rows, tail, max, lineChars)];
          // Byte for byte what the unbounded writer sends, line breaks included.
          assert.equal(
            pieces.join(""),
            [...yieldRawJsonArraySlices(rows, tail, lineChars)].join("")
          );
          assert.equal(
            (JSON.parse(pieces.join("")) as unknown[]).length,
            rows.length + (tail ? 1 : 0)
          );
          for (const piece of pieces) {
            // A piece is one slice plus its separator and the closing control.
            assert.ok(
              byteLength(piece) <= max + 4 + (tail ? tail.length : 0),
              `a piece of ${byteLength(piece)} bytes with a limit of ${max}`
            );
          }
        }
      }
    }
  });

  it("counts every row of a streamed subset response, not only the first ones", () => {
    const even = Array.from({ length: 5_000 }, (_, i) => ({
      id: i,
      text: "x".repeat(100 + (i % 7) * 40),
    }));
    const plan = snapshotPlan({}, { metadata: {} }, "rows", even);
    assert.ok(plan.body.kind === "json-slices");
    const estimate = plan.body.approxBytes ?? 0;
    const sent = [...plan.body.slices].join("").length;
    assert.ok(
      estimate > sent * 0.8 && estimate < sent * 1.5,
      `estimated ${estimate} for a response of ${sent}`
    );

    // Many small rows first, a few huge ones at the end: the first batch says
    // nothing about what the response holds.
    const huge = "y".repeat(MIB);
    const uneven: unknown[] = Array.from({ length: 3_000 }, (_, i) => ({
      id: i,
      body: "x".repeat(100),
    }));
    for (let i = 0; i < 16; i++) uneven.push({ id: 3_000 + i, body: huge, tags: [huge.slice(0, 10)] });
    const { body } = snapshotPlan({}, { metadata: {} }, "data", uneven);
    assert.ok(body.kind === "json-slices");
    assert.ok(
      (body.approxBytes ?? 0) >= 16 * MIB,
      `estimated ${body.approxBytes} for 16 MiB of rows`
    );
  });

  it("does not copy a large row for every response that is sending it", (t: TestContext) => {
    // Other engines build strings differently; the copy this guards against is V8's.
    if (process.versions.bun) return t.skip("measures V8's heap");
    let collect: () => void;
    try {
      v8.setFlagsFromString("--expose-gc");
      collect = vm.runInNewContext("gc") as () => void;
    } catch {
      return t.skip("cannot collect garbage on demand");
    }
    const held = () => {
      collect();
      const usage = process.memoryUsage();
      return usage.heapUsed + usage.external;
    };

    const row = JSON.stringify({ id: 1, body: "x".repeat(4 * MIB) });
    const start = held();
    // Sixteen responses of each kind, each stalled after its first piece.
    const stalled: Array<Generator<string>> = [];
    for (let i = 0; i < 16; i++) {
      stalled.push(jsonLinePieces([row], null), splitFramed("data: ", row, "\n\n"));
    }
    for (const pieces of stalled) assert.equal(pieces.next().done, false);
    const grown = held() - start;
    // A framed copy each would be 128 MiB.
    assert.ok(
      grown < 16 * MIB,
      `${stalled.length} stalled responses hold ${Math.round(grown / MIB)} MiB besides the row`
    );
  });
});

describe("SendGuard send timeout", () => {
  class FakeResponse extends EventEmitter {
    writableLength = 0;
  }
  const asWatchable = (res: FakeResponse) => res as unknown as WatchableResponse;

  it("aborts a response whose client takes nothing, and only that one", async () => {
    const guard = new SendGuard({ sendTimeoutMs: 80, log: () => {} });
    const aborted: string[] = [];

    const stalled = new FakeResponse();
    stalled.writableLength = 50_000;
    guard.watch(asWatchable(stalled), () => {
      aborted.push("stalled");
      stalled.emit("close");
    });

    // Nothing is waiting: an idle event stream.
    const idle = new FakeResponse();
    guard.watch(asWatchable(idle), () => aborted.push("idle"));

    // Slow, but the amount waiting keeps shrinking.
    const slow = new FakeResponse();
    slow.writableLength = 1_000_000;
    guard.watch(asWatchable(slow), () => aborted.push("slow"));
    const shrink = setInterval(() => (slow.writableLength -= 1000), 20);

    // Always something waiting, but the socket keeps draining it.
    const draining = new FakeResponse();
    draining.writableLength = 65_536;
    guard.watch(asWatchable(draining), () => aborted.push("draining"));
    const drain = setInterval(() => draining.emit("drain"), 20);

    await sleep(400);
    clearInterval(shrink);
    clearInterval(drain);
    assert.deepEqual(aborted, ["stalled"]);
    assert.equal(guard.stats().timedOut, 1);
    assert.equal(guard.stats().watchedResponses, 3);

    for (const res of [idle, slow, draining]) res.emit("finish");
    assert.equal(guard.stats().watchedResponses, 0);
    guard.close();
  });

  it("watches nothing when the timeout is off, and only pending responses otherwise", () => {
    const off = new SendGuard({ sendTimeoutMs: 0 });
    off.watch(asWatchable(new FakeResponse()), () => {});
    assert.equal(off.stats().watchedResponses, 0);
    off.close();

    const guard = new SendGuard({ sendTimeoutMs: 1000 });
    guard.watchIfPending(asWatchable(new FakeResponse()), () => {});
    assert.equal(guard.stats().watchedResponses, 0);
    const pending = new FakeResponse();
    pending.writableLength = 10;
    guard.watchIfPending(asWatchable(pending), () => {});
    assert.equal(guard.stats().watchedResponses, 1);
    guard.close();
  });
});

describe("large responses to clients that do not read (HTTP/1.1)", () => {
  let server: RunningSlipstreamServer;
  let store: CountingStore;
  let port: number;
  const sockets: net.Socket[] = [];

  before(async () => {
    ({ server, store, port } = await startServer({
      responseBufferBytes: 24 * MIB,
      chunkBytesThreshold: 16 * MIB,
    }));
  });

  after(async () => {
    for (const socket of sockets) socket.destroy();
    await server.stop();
  });

  async function releaseAll(): Promise<void> {
    for (const socket of sockets.splice(0)) socket.destroy();
    await waitFor(
      "the budget to be given back",
      () => server.sendGuard.stats().bufferedBytes === 0
    );
  }

  it("reads a chunk once for all of them and holds it once", async (t: TestContext) => {
    const clients = 8;
    const path = "/v1/shape?table=big&offset=-1";
    for (let i = 0; i < clients; i++) sockets.push(await stalledClient(port, path));
    if (!(await responsesAreWaiting(server, clients))) {
      const refused = server.sendGuard.stats().refused;
      await releaseAll();
      assert.equal(refused, 0, "clients of one chunk fit in the budget together");
      return t.skip(KERNEL_TOOK_IT);
    }

    assert.equal(store.readsAfter("-1"), 1, "one storage read for all clients");
    const stats = server.sendGuard.stats();
    const oneChunk = TABLE_ROWS.big * ROW_BODY.length;
    assert.ok(stats.bufferedBytes > oneChunk, "the chunk is counted");
    assert.ok(
      stats.bufferedBytes < oneChunk * 1.2 + clients * STREAM_OVERHEAD_BYTES,
      `the chunk is counted once, not ${clients} times (${stats.bufferedBytes} bytes)`
    );

    // Others are still served, and a client that does read gets the whole response.
    const started = Date.now();
    const health = await get(port, "/v1/health");
    assert.equal(health.status, 200);
    assert.ok(Date.now() - started < 1000, "health is answered promptly");

    const reader = await get(port, path);
    assert.equal(reader.status, 200);
    assertAllRows(reader.body, "big");
    assert.equal(store.readsAfter("-1"), 1, "the reader shared the same read");

    await releaseAll();
    assert.equal(server.sendGuard.stats().watchedResponses, 0);
  });

  it("answers 503 when the budget is used up, before reading, and recovers", async (t: TestContext) => {
    // Find where the first two chunks end while nothing else is going on.
    const base = "/v1/shape?table=chunks";
    const first = await get(port, `${base}&offset=-1`);
    assert.equal(first.status, 200);
    const handle = String(first.headers["electric-handle"]);
    const afterFirst = String(first.headers["electric-offset"]);
    const second = await get(port, `${base}&handle=${handle}&offset=${afterFirst}`);
    assert.equal(second.status, 200);
    const afterSecond = String(second.headers["electric-offset"]);
    assert.notEqual(afterSecond, afterFirst);
    const firstCount = rowIds(first.body).length;
    assert.ok(firstCount < TABLE_ROWS.chunks, "the table spans several chunks");

    // A write drops what is cached, so every read below is a new one.
    server.shapeManager.applyTransaction({
      xid: 1,
      lsn: 200n,
      commitTimestampUs: 0n,
      changes: [
        {
          kind: "insert",
          relation: relationFor("chunks"),
          newRow: { id: String(TABLE_ROWS.chunks + 1), body: "new" },
        },
      ],
    });
    store.reads.clear();

    // One stalled client holds the first chunk: about 16 MB of the 24 MiB budget.
    sockets.push(await stalledClient(port, `${base}&handle=${handle}&offset=-1`));
    if (!(await responsesAreWaiting(server, 1))) {
      await releaseAll();
      return t.skip(KERNEL_TOOK_IT);
    }
    assert.equal(store.readsAfter("-1"), 1);

    // The second chunk does not fit next to it.
    const refused = await get(port, `${base}&handle=${handle}&offset=${afterFirst}`);
    assert.equal(refused.status, 503);
    assert.equal(refused.headers["retry-after"], "2");
    assert.equal(refused.headers["cache-control"], "no-store");
    assert.equal(refused.headers["electric-handle"], undefined);
    assert.match(JSON.parse(refused.body).message, /busy/);
    assert.equal(server.sendGuard.stats().refused, 1);

    // Right after a refusal the next large read is refused without reading at all.
    const refusedEarly = await get(port, `${base}&handle=${handle}&offset=${afterSecond}`);
    assert.equal(refusedEarly.status, 503);
    assert.equal(refusedEarly.headers["retry-after"], "2");
    assert.equal(store.readsAfter(afterSecond), 0, "refused before reading");

    // The chunk that is already held can still be served to one more client,
    // small responses are not affected, and neither is a client that is up to date.
    const joiner = await get(port, `${base}&handle=${handle}&offset=-1`);
    assert.equal(joiner.status, 200);
    assert.equal(rowIds(joiner.body).length, firstCount);
    assert.equal(store.readsAfter("-1"), 1);
    assert.equal((await get(port, "/v1/shape?table=small&offset=-1")).status, 200);
    assert.equal((await get(port, "/v1/health")).status, 200);

    // Once the stalled client is gone the same requests are served again.
    await releaseAll();
    const retried = await get(port, `${base}&handle=${handle}&offset=${afterFirst}`);
    assert.equal(retried.status, 200);
    assert.deepEqual(rowIds(retried.body), rowIds(second.body));
    const rest = await get(port, `${base}&handle=${handle}&offset=${afterSecond}`);
    assert.equal(rest.status, 200);
    assert.ok(rowIds(rest.body).includes(TABLE_ROWS.chunks), "the last chunk is served");
  });

  it("sends mid-sized and compressed responses whole", async () => {
    const plain = await get(port, "/v1/shape?table=mid&offset=-1");
    assert.equal(plain.status, 200);
    assertAllRows(plain.body, "mid");
    assert.equal(Number(plain.headers["content-length"]), Buffer.byteLength(plain.body));

    const gzipped = await fetch(`${server.url}/v1/shape?table=mid&offset=-1`, {
      headers: { "accept-encoding": "gzip" },
    });
    assert.equal(gzipped.headers.get("content-encoding"), "gzip");
    assertAllRows(await gzipped.text(), "mid");

    const bigGzipped = await fetch(`${server.url}/v1/shape?table=big&offset=-1`, {
      headers: { "accept-encoding": "gzip" },
    });
    assert.equal(bigGzipped.headers.get("content-encoding"), "gzip");
    assertAllRows(await bigGzipped.text(), "big");
    await waitFor(
      "the budget to be given back",
      () => server.sendGuard.stats().bufferedBytes === 0
    );
  });

  it("never serves a read from before a write or a compaction", async () => {
    const base = "/v1/shape?table=small";
    const first = await get(port, `${base}&offset=-1`);
    const handle = String(first.headers["electric-handle"]);
    const tail = String(first.headers["electric-offset"]);
    const insert = (xid: number, id: number) =>
      server.shapeManager.applyTransaction({
        xid,
        lsn: BigInt(300 + xid),
        commitTimestampUs: 0n,
        changes: [
          {
            kind: "insert",
            relation: relationFor("small"),
            newRow: { id: String(id), body: `row ${id}` },
          },
        ],
      });

    insert(1, 10);
    const one = await get(port, `${base}&handle=${handle}&offset=${tail}`);
    assert.deepEqual(rowIds(one.body), [10]);

    // The read above may still be cached. It must not be served after the next write.
    insert(2, 11);
    const two = await get(port, `${base}&handle=${handle}&offset=${tail}`);
    assert.deepEqual(rowIds(two.body), [10, 11]);

    const readsBefore = store.readsAfter(tail);
    server.shapeManager.compactAll();
    const afterCompaction = await get(port, `${base}&handle=${handle}&offset=${tail}`);
    assert.equal(afterCompaction.status, 200);
    assert.equal(
      store.readsAfter(tail),
      readsBefore + 1,
      "a compaction is followed by a new read"
    );
  });
});

describe("initial pages for clients that do not read (HTTP/2)", () => {
  let server: RunningSlipstreamServer;
  let port: number;

  before(async () => {
    // The default send timeout (60 s) is far longer than this test.
    ({ server, port } = await startServer({}));
  });

  after(async () => {
    await server.stop();
  });

  it("does not make other first syncs wait for them", async () => {
    // More stalled first pages than initial pages are prepared at once (32). Each
    // is about 400 kB, far more than an HTTP/2 stream takes unread.
    const session = http2.connect(server.url);
    session.on("error", () => {});
    try {
      for (let i = 0; i < 40; i++) {
        const stalled = session.request({ ":path": "/v1/shape?table=mid&offset=-1" });
        stalled.on("error", () => {});
        stalled.pause();
        stalled.end();
      }
      await waitFor(
        "the stalled pages to be waiting",
        () => server.sendGuard.stats().watchedResponses >= 32
      );
      const other = await Promise.race([
        get(port, "/v1/shape?table=small&offset=-1"),
        sleep(5_000).then(() => null),
      ]);
      assert.ok(other, "a small first sync was held up by stalled clients");
      assert.equal(other.status, 200);
      assertAllRows(other.body, "small");
      await waitFor(
        "every stalled page to be waiting",
        () => server.sendGuard.stats().watchedResponses === 40
      );
    } finally {
      session.destroy();
    }
  });
});

describe("send timeout", () => {
  let server: RunningSlipstreamServer;
  let store: CountingStore;
  let port: number;

  before(async () => {
    ({ server, store, port } = await startServer({
      sendTimeoutMs: 300,
      chunkBytesThreshold: 32 * MIB,
    }));
  });

  after(async () => {
    await server.stop();
  });

  it("closes a connection whose client stopped reading and frees its memory", async (t: TestContext) => {
    const socket = await stalledClient(port, "/v1/shape?table=big&offset=-1");
    try {
      if (!(await responsesAreWaiting(server, 1))) return t.skip(KERNEL_TOOK_IT);
      await waitFor("the send timeout", () => server.sendGuard.stats().timedOut === 1);
      await waitFor(
        "the budget to be given back",
        () => server.sendGuard.stats().bufferedBytes === 0
      );
      assert.equal(server.sendGuard.stats().watchedResponses, 0);

      // The client finds a cut-off response when it finally reads.
      let received = 0;
      socket.on("data", (part: Buffer) => (received += part.byteLength));
      const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
      socket.resume();
      await closed;
      assert.ok(received < TABLE_ROWS.big * ROW_BODY.length, "the response was cut off");
    } finally {
      socket.destroy();
    }
  });

  it("lets a slow client that keeps reading finish", async () => {
    const before = server.sendGuard.stats().timedOut;
    // Pauses of 120 ms are well inside the 300 ms timeout; the whole response takes
    // several times the timeout.
    const slow = await get(port, "/v1/shape?table=big&offset=-1", {
      pauseMs: 120,
      everyBytes: MIB,
    });
    assert.equal(slow.status, 200);
    assertAllRows(slow.body, "big");
    assert.equal(server.sendGuard.stats().timedOut, before);
  });

  it("closes a stalled event stream with a backlog, but not an idle one", async (t: TestContext) => {
    const first = await get(port, "/v1/shape?table=big&offset=-1");
    const handle = String(first.headers["electric-handle"]);
    const tail = String(first.headers["electric-offset"]);
    const live = `/v1/shape?table=big&handle=${handle}&live=true&live_sse=true`;
    const before = server.sendGuard.stats().timedOut;

    // Up to date and idle for longer than the timeout: nothing is waiting to be sent.
    const idle = await stalledClient(port, `${live}&offset=${tail}`);
    // The whole table but its first row is waiting for this one.
    const stalled = await stalledClient(port, `${live}&offset=0_0`);
    try {
      if (!(await responsesAreWaiting(server, 2))) return t.skip(KERNEL_TOOK_IT);
      await waitFor(
        "the send timeout",
        () => server.sendGuard.stats().timedOut === before + 1
      );
      await sleep(400);
      const stats = server.sendGuard.stats();
      assert.equal(stats.timedOut, before + 1, "the idle stream is left alone");
      assert.equal(stats.watchedResponses, 1);
      await waitFor("the budget to be given back", () => server.sendGuard.stats().bufferedBytes === 0);
    } finally {
      idle.destroy();
      stalled.destroy();
    }
  });

  it("resets a stalled HTTP/2 stream and keeps the connection usable", async () => {
    const before = server.sendGuard.stats().timedOut;
    const session = http2.connect(server.url);
    session.on("error", () => {});
    try {
      const stalled = session.request({ ":path": "/v1/shape?table=big&offset=-1" });
      stalled.on("error", () => {});
      stalled.pause();
      const closed = new Promise<void>((resolve) => stalled.once("close", () => resolve()));
      stalled.end();

      await waitFor(
        "the send timeout",
        () => server.sendGuard.stats().timedOut === before + 1
      );
      stalled.resume();
      await closed;
      await waitFor(
        "the budget to be given back",
        () => server.sendGuard.stats().bufferedBytes === 0
      );

      // The same connection still answers, and a stream that reads gets everything.
      const body = await new Promise<string>((resolve, reject) => {
        const req = session.request({ ":path": "/v1/shape?table=big&offset=-1" });
        const parts: Buffer[] = [];
        req.on("data", (part: Buffer) => parts.push(part));
        req.on("error", reject);
        req.on("end", () => resolve(Buffer.concat(parts).toString("utf8")));
        req.end();
      });
      assertAllRows(body, "big");
      assert.equal(server.sendGuard.stats().timedOut, before + 1);
    } finally {
      session.destroy();
    }
  });

  it("lets a slow HTTP/2 client finish rows that take longer than the timeout each", async () => {
    const before = server.sendGuard.stats().timedOut;
    const session = http2.connect(server.url);
    session.on("error", () => {});
    try {
      // About 64 kB every 120 ms: one 260 kB row takes longer than the 300 ms timeout.
      const body = await new Promise<string>((resolve, reject) => {
        const req = session.request({ ":path": "/v1/shape?table=wide&offset=-1" });
        const parts: Buffer[] = [];
        let sinceLastPause = 0;
        req.on("data", (part: Buffer) => {
          parts.push(part);
          sinceLastPause += part.byteLength;
          if (sinceLastPause >= 64 * 1024) {
            sinceLastPause = 0;
            req.pause();
            setTimeout(() => req.resume(), 120);
          }
        });
        req.on("error", reject);
        req.on("end", () => resolve(Buffer.concat(parts).toString("utf8")));
        req.end();
      });
      const rows = JSON.parse(body) as { value?: { id: string; body: string } }[];
      const values = rows.filter((row) => row.value).map((row) => row.value!);
      assert.equal(values.length, TABLE_ROWS.wide);
      for (const value of values) assert.equal(value.body, WIDE_BODY);
      assert.equal(server.sendGuard.stats().timedOut, before);
    } finally {
      session.destroy();
    }
  });

  it("reports what it holds and has refused", () => {
    const stats = server.sendGuard.stats();
    assert.ok(stats.maxBufferedBytes >= 32 * MIB, "the default budget is at least 32 MiB");
    assert.equal(stats.refused, 0);
    assert.ok(store.totalReads > 0);
  });
});

describe("shape event stream with a slow consumer", () => {
  let server: RunningSlipstreamServer;
  let store: CountingStore;

  before(async () => {
    store = new CountingStore();
    server = await startSlipstreamServer({
      listenHttp: false,
      snapshotProvider,
      store,
      chunkBytesThreshold: 512 * 1024,
      sseHeartbeatIntervalMs: 20,
    });
  });

  after(async () => {
    await server.stop();
  });

  it("reads the backlog only as fast as it is taken and never announces rows it has not sent", async () => {
    const base = `${server.url}/v1/shape?table=sse`;
    const first = await server.handler(new Request(`${base}&offset=-1`));
    const handle = first.headers.get("electric-handle");
    await first.body?.cancel();
    assert.ok(handle);
    store.reads.clear();

    // Everything after the first row is the backlog of this stream.
    const abort = new AbortController();
    const res = await server.handler(
      new Request(`${base}&handle=${handle}&offset=0_0&live=true&live_sse=true`, {
        signal: abort.signal,
      })
    );
    assert.equal(res.status, 200);
    const reader = res.body!.getReader();

    // Nobody reads: the server must not walk through the whole backlog.
    await sleep(200);
    assert.ok(
      store.totalReads <= 2,
      `read ${store.totalReads} chunks for a consumer that took nothing`
    );

    // A transaction arrives while the backlog is still being delivered.
    const newId = TABLE_ROWS.sse + 1;
    const newLsn = 900n;
    const decoder = new TextDecoder();
    let buffered = "";
    const ids: number[] = [];
    let applied = false;
    let done = false;
    let maxReadsAhead = 0;

    while (!done) {
      const { done: ended, value } = await reader.read();
      if (ended) break;
      buffered += decoder.decode(value, { stream: true });
      let end: number;
      while ((end = buffered.indexOf("\n\n")) !== -1) {
        const event = buffered.slice(0, end);
        buffered = buffered.slice(end + 2);
        const data = event
          .split("\n")
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trimStart())
          .join("\n");
        if (!data) continue;
        const parsed = JSON.parse(data) as unknown;
        const messages = (Array.isArray(parsed) ? parsed : [parsed]) as {
          value?: { id: string };
          headers: { control?: string; global_last_seen_lsn?: string };
        }[];
        for (const message of messages) {
          if (message.value) ids.push(Number(message.value.id));
          if (message.headers.control === "up-to-date") {
            const seen = BigInt(message.headers.global_last_seen_lsn ?? "0");
            if (seen >= newLsn) {
              assert.ok(
                ids.includes(newId),
                "up-to-date covers a transaction whose rows were not sent"
              );
              done = true;
            }
          }
        }
      }
      if (!applied && ids.length >= 300) {
        applied = true;
        server.shapeManager.applyTransaction({
          xid: 9,
          lsn: newLsn,
          commitTimestampUs: 0n,
          changes: [
            {
              kind: "insert",
              relation: relationFor("sse"),
              newRow: { id: String(newId), body: "new" },
            },
          ],
        });
      }
      if (ids.length < TABLE_ROWS.sse - 1) {
        maxReadsAhead = Math.max(maxReadsAhead, store.totalReads);
      }
    }
    abort.abort();
    await reader.cancel().catch(() => {});

    assert.ok(applied);
    assert.equal(ids.length, TABLE_ROWS.sse, "every row exactly once");
    for (let i = 0; i < ids.length; i++) assert.equal(ids[i], i + 2);
    assert.ok(maxReadsAhead > 2, "the backlog spans several chunks");
  });

  it("holds one bounded piece per stream and keeps a large chunk reserved until it is taken", async () => {
    const base = `${server.url}/v1/shape?table=wide`;
    const first = await server.handler(new Request(`${base}&offset=-1`));
    const handle = first.headers.get("electric-handle");
    await first.body?.cancel();
    assert.ok(handle);
    await waitFor(
      "the budget to be given back",
      () => server.sendGuard.stats().bufferedBytes === 0
    );

    const abort = new AbortController();
    const res = await server.handler(
      new Request(`${base}&handle=${handle}&offset=0_0&live=true&live_sse=true`, {
        signal: abort.signal,
      })
    );
    assert.equal(res.status, 200);
    const reader = res.body!.getReader();

    // Nobody reads: the chunk and the stream's share stay counted.
    await sleep(100);
    assert.ok(
      server.sendGuard.stats().bufferedBytes > STREAM_OVERHEAD_BYTES,
      "a large chunk queued for an event stream is counted"
    );

    const decoder = new TextDecoder("utf-8", { fatal: true });
    let text = "";
    let largestPiece = 0;
    while (!text.includes('"up-to-date"')) {
      const { done, value } = await reader.read();
      if (done) break;
      largestPiece = Math.max(largestPiece, value.byteLength);
      text += decoder.decode(value, { stream: true });
    }
    // One slice, and the event framing and the closing control with it.
    assert.ok(
      largestPiece <= SEND_SLICE_BYTES + 512,
      `one piece was ${largestPiece} bytes`
    );
    const bodies = text
      .split("\n\n")
      .filter((event) => event.startsWith("data:"))
      .map((event) => JSON.parse(event.slice(5)) as { value?: { id: string; body: string } })
      .filter((message) => message.value)
      .map((message) => message.value!);
    assert.equal(bodies.length, TABLE_ROWS.wide - 1);
    for (const value of bodies) assert.equal(value.body, WIDE_BODY);

    await waitFor(
      "the budget to be given back",
      () => server.sendGuard.stats().bufferedBytes === 0
    );
    abort.abort();
    await reader.cancel().catch(() => {});
  });
});

describe("HTTP/2 large responses", () => {
  it("delivers a large response whole to several streams of one connection", async () => {
    const { server, store } = await startServer({ chunkBytesThreshold: 32 * MIB });
    const session = http2.connect(server.url);
    session.on("error", () => {});
    try {
      const fetchAll = () =>
        new Promise<string>((resolve, reject) => {
          const req = session.request({ ":path": "/v1/shape?table=big&offset=-1" });
          const parts: Buffer[] = [];
          req.on("data", (part: Buffer) => parts.push(part));
          req.on("error", reject);
          req.on("end", () => resolve(Buffer.concat(parts).toString("utf8")));
          req.end();
        });
      const bodies = await Promise.all([fetchAll(), fetchAll(), fetchAll(), fetchAll()]);
      for (const body of bodies) assertAllRows(body, "big");
      assert.ok(store.readsAfter("-1") <= 2, "concurrent streams share the read");
      await waitFor(
        "the budget to be given back",
        () => server.sendGuard.stats().bufferedBytes === 0
      );
    } finally {
      session.destroy();
      await server.stop();
    }
  });
});
