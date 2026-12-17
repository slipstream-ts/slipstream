import { strict as assert } from "node:assert";
import { it } from "node:test";
import { syncPlanToWebResponse } from "../src/http/sync-protocol.ts";

function response(rawItems: string[]) {
  return syncPlanToWebResponse({
    status: 200,
    headers: {},
    body: { kind: "raw-json-array", rawItems, trailingJson: '{"done":true}' },
  });
}

it("leaves later slices untouched when a large response is cancelled", async () => {
  const items = Array<string>(32).fill(JSON.stringify("é".repeat(256 * 1024)));
  let reachedEnd = false;
  Object.defineProperty(items, 31, { get() { reachedEnd = true; return "null"; } });
  const reader = response(items).body!.getReader();
  assert.equal((await reader.read()).done, false);
  await reader.cancel();
  assert.equal(reachedEnd, false);
});

it("streams large JSON arrays with intact separators, Unicode and trailing control", async () => {
  const items = Array.from({ length: 17 }, (_, id) => JSON.stringify({ id, text: "é".repeat(65536) }));
  const res = response(items);
  assert.equal(res.headers.get("slipstream-json-batches"), "lines-v1");
  assert.equal((await res.text()).replaceAll("\n", ""), '[' + items.join(',') + ',{"done":true}]');
});
