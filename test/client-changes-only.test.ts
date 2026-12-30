import assert from "node:assert/strict";
import { it } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { Shape, ShapeStream } from "../src/client/index.ts";

const upToDate = { headers: { control: "up-to-date" } };
const change = (id: number, operation: string, value: object, offset: string) => ({
  key: `"public"."items"/"${id}"`, value: { id: String(id), ...value }, headers: { operation }, offset,
});

async function rowsAfter(log: "full" | "changes_only", pages: unknown[][]) {
  let allApplied = false;
  const stream = new ShapeStream({
    url: "http://client.test/v1/shape",
    params: { table: "items", log },
    liveSse: false,
    fetchClient: async (_url, init) => {
      const messages = pages.shift();
      if (!messages) {
        allApplied = true;
        return new Promise((_, reject) =>
          init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason)));
      }
      return Response.json([...messages, upToDate], {
        headers: { "electric-handle": "h", "electric-offset": `${10 - pages.length}_0` },
      });
    },
  });
  const shape = new Shape(stream);
  while (!allApplied) await sleep(1);
  const rows = shape.currentRows;
  shape.unsubscribe();
  return rows;
}

it("a changes_only shape applies updates only to rows it holds", async () => {
  const rows = await rowsAfter("changes_only", [
    [change(1, "insert", { name: "one", note: "x" }, "5_0")],
    // Row 2 was never loaded, and an update has only its key and the changed column.
    [change(1, "update", { name: "ONE" }, "6_0"), change(2, "update", { name: "TWO" }, "6_1")],
    // A deleted row is not held any more; a row inserted again is.
    [change(1, "delete", {}, "7_0"), change(1, "update", { name: "late" }, "7_1"),
      change(3, "insert", { name: "three" }, "7_2"), change(3, "update", { name: "THREE" }, "7_3")],
  ]);
  assert.deepEqual(rows, [{ id: "3", name: "THREE" }]);
});

it("a full shape still applies every update", async () => {
  const rows = await rowsAfter("full", [[change(2, "update", { name: "TWO" }, "5_0")]]);
  assert.deepEqual(rows, [{ id: "2", name: "TWO" }]);
});
