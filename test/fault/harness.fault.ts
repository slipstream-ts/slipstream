/**
 * Regression test for the fault harness itself.
 *
 * Resetting a socket that is in the middle of its own shutdown used to leave a TCP handle that
 * Node could never close, so the test process hung at exit after every test had passed (CI
 * cancelled the job at its time limit). See `resetSocket` in harness.ts.
 */

import assert from "node:assert/strict";
import { once } from "node:events";
import net from "node:net";
import { describe, it } from "node:test";
import { failIfProcessLingers, resetSocket } from "./harness.ts";

failIfProcessLingers();

describe("fault harness", () => {
  it("resetSocket closes a socket that is already shutting down without an error", async () => {
    const errors: Error[] = [];
    let closed!: () => void;
    const serverSideClosed = new Promise<void>((resolve) => (closed = resolve));
    const server = net.createServer((sock) => {
      sock.on("error", (err) => errors.push(err));
      sock.on("close", closed);
      // When the peer closes, Node ends this side too. Two ticks later that shutdown has been
      // started but has not finished: the window in which a reset fails with EINVAL.
      sock.on("end", () => process.nextTick(() => process.nextTick(() => resetSocket(sock))));
      sock.resume();
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
      const client = net.connect((server.address() as net.AddressInfo).port, "127.0.0.1");
      await once(client, "connect");
      client.destroy();
      await serverSideClosed;
      assert.deepEqual(errors, []);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it("resetSocket resets an open connection", async () => {
    const server = net.createServer((sock) => {
      sock.on("error", () => {});
      sock.once("data", () => resetSocket(sock));
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    try {
      const client = net.connect((server.address() as net.AddressInfo).port, "127.0.0.1");
      await once(client, "connect");
      client.write("x");
      const [err] = (await once(client, "error")) as [NodeJS.ErrnoException];
      assert.equal(err.code, "ECONNRESET");
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });
});
