import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { it } from "node:test";
import { promisify } from "node:util";

it("a waiting retry keeps a Node process alive until the stream is closed", { timeout: 20_000 }, async () => {
  const client = new URL("../src/client/index.ts", import.meta.url).href;
  // Three failures mean two waits. The process then ends on its own once the stream is closed.
  const script = `
    import { LiveQueryStream } from ${JSON.stringify(client)};
    let failures = 0;
    const stream = new LiveQueryStream({
      url: "http://client.test/v1/query",
      sql: "select 1",
      fetchClient: async () => { throw new TypeError("fetch failed"); },
      onError() {
        console.log("failure " + ++failures);
        if (failures === 3) stream.close();
      },
    });
  `;
  const { stdout } = await promisify(execFile)(process.execPath, ["--input-type=module", "-e", script]);
  assert.equal(stdout, "failure 1\nfailure 2\nfailure 3\n");
});
