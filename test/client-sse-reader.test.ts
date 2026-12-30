import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { consumeSseStreamAtomic, createLiveRequestWatchdog } from "../src/client/transport.ts";

const encoder = new TextEncoder();

async function read(bytes: Uint8Array, cuts: number[] | number) {
  const reads: Uint8Array[] = [];
  if (typeof cuts === "number") {
    for (let i = 0; i < bytes.length; i += cuts) reads.push(bytes.subarray(i, i + cuts));
  } else {
    let from = 0;
    for (const cut of [...cuts, bytes.length]) {
      reads.push(bytes.subarray(from, cut));
      from = cut;
    }
  }
  const batches: unknown[][] = [];
  const result = await consumeSseStreamAtomic({
    body: new ReadableStream({
      pull(controller) {
        const next = reads.shift();
        if (next) controller.enqueue(next);
        else controller.close();
      },
    }),
    watchdog: createLiveRequestWatchdog(new AbortController().signal, false),
    initialOffset: "0_0",
    responseHeaderOffset: null,
    onMustRefetch() {},
    onUpToDateBatch(messages) { batches.push(messages); },
  });
  return { batches, result };
}

const upToDate = { headers: { control: "up-to-date" } };
const row = (id: string) => ({ key: id, value: { id }, headers: { operation: "insert" }, offset: "1_0" });

describe("SSE reader", () => {
  it("finds events wherever the reads are split", async () => {
    const expected = [[row("é😀"), upToDate], [row("two"), upToDate]];
    for (const eol of ["\n", "\r\n", "\r"]) {
      const event = (message: unknown) => {
        // The first event of each batch has its data on two lines.
        const json = JSON.stringify(message);
        const comma = json.indexOf(",");
        return comma < 0
          ? `data: ${json}${eol}${eol}`
          : `data: ${json.slice(0, comma + 1)}${eol}data: ${json.slice(comma + 1)}${eol}${eol}`;
      };
      const bytes = encoder.encode(
        `: keep-alive${eol}${eol}` +
        expected.flat().map(event).join(`: keep-alive${eol}${eol}`)
      );
      for (const size of [1, 2, 3, 7, bytes.length]) {
        const { batches, result } = await read(bytes, size);
        assert.deepEqual(batches, expected, `${JSON.stringify(eol)} in reads of ${size}`);
        assert.equal(result.outcome, "closed");
        assert.equal(result.hadUnflushedMessages, false);
      }
      for (let cut = 0; cut <= bytes.length; cut++) {
        // An empty read in the middle must not change anything either.
        const { batches } = await read(bytes, [cut, cut]);
        assert.deepEqual(batches, expected, `${JSON.stringify(eol)} cut at ${cut}`);
      }
    }
  });

  it("does not deliver an event without its closing blank line", async () => {
    const { batches, result } = await read(
      encoder.encode(`data: ${JSON.stringify(row("1"))}\n\ndata: ${JSON.stringify(upToDate)}\n`), 5);
    assert.deepEqual(batches, []);
    assert.equal(result.hadUnflushedMessages, true);
  });

  it("reads a large row in time proportional to its size", { timeout: 60_000 }, async () => {
    const readRow = async (megabytes: number) => {
      const bytes = encoder.encode(
        `data: ${JSON.stringify({ ...row("1"), value: { v: "x".repeat(megabytes << 20) } })}\n\n` +
        `data: ${JSON.stringify(upToDate)}\n\n`);
      const startedAt = performance.now();
      const { batches } = await read(bytes, 16 * 1024);
      assert.equal(batches.length, 1);
      return performance.now() - startedAt;
    };
    await readRow(4);
    const small = await readRow(4);
    const large = await readRow(32);
    // Eight times the size. Searching the whole text on every read makes it about 64 times slower.
    assert.ok(large < Math.max(small * 30, 1_500), `4 MB: ${small} ms, 32 MB: ${large} ms`);
  });
});
