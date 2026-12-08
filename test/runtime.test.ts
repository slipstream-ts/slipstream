/**
 * Runtime support: Node.js 24+ is the default, Bun 1.4+ is opt-in and runs the same code.
 *
 * - Runtime detection (`src/runtime.ts`).
 * - The deploy script's `--runtime` option (`scripts/deploy.ts`).
 * - A CLI smoke test that starts `src/cli.ts` as a child process on the runtime running this
 *   file. `npm test` covers Node and `npm run test:bun` covers Bun, so each runtime proves
 *   that its own start command serves compressed shapes and shuts down cleanly.
 */

import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import http from "node:http";
import net from "node:net";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { gunzipSync } from "node:zlib";
import { parseDeployArgs } from "../scripts/deploy.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { detectRuntime } from "../src/runtime.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const CLI_PATH = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  "..",
  "src",
  "cli.ts"
);

describe("Runtime detection", () => {
  it("reports Bun when `process.versions.bun` is set and Node otherwise", () => {
    assert.deepEqual(detectRuntime({ node: "24.11.0" }), {
      name: "node",
      version: "24.11.0",
    });
    // Bun also sets `process.versions.node` to the Node release it emulates.
    assert.deepEqual(detectRuntime({ node: "24.3.0", bun: "1.4.4" }), {
      name: "bun",
      version: "1.4.4",
    });
  });

  it("matches the runtime that is running this test", () => {
    const isBun = typeof (globalThis as { Bun?: unknown }).Bun !== "undefined";
    assert.equal(detectRuntime().name, isBun ? "bun" : "node");
  });
});

describe("Deploy script runtime option", () => {
  it("deploys on Node unless Bun is asked for", () => {
    assert.deepEqual(parseDeployArgs([], {}), { target: undefined, runtime: "node" });
    assert.deepEqual(parseDeployArgs(["fly"], {}), { target: "fly", runtime: "node" });
    assert.deepEqual(parseDeployArgs(["Fly", "--runtime", "bun"], {}), {
      target: "fly",
      runtime: "bun",
    });
    assert.deepEqual(parseDeployArgs(["--runtime=Bun", "vps"], {}), {
      target: "vps",
      runtime: "bun",
    });
    assert.deepEqual(parseDeployArgs(["render"], { ELECTRIC_DEPLOY_RUNTIME: "bun" }), {
      target: "render",
      runtime: "bun",
    });
    // The flag wins over the environment variable.
    assert.deepEqual(
      parseDeployArgs(["fly", "--runtime", "node"], { ELECTRIC_DEPLOY_RUNTIME: "bun" }),
      { target: "fly", runtime: "node" }
    );
  });

  it("rejects an unknown or missing runtime name", () => {
    assert.throws(() => parseDeployArgs(["fly", "--runtime", "deno"], {}), /Unknown runtime "deno"/);
    assert.throws(() => parseDeployArgs(["fly", "--runtime"], {}), /Unknown runtime/);
    assert.throws(() => parseDeployArgs([], { ELECTRIC_DEPLOY_RUNTIME: "bunn" }), /Unknown runtime/);
  });
});

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once("error", reject);
    srv.listen(0, "127.0.0.1", () => {
      const { port } = srv.address() as net.AddressInfo;
      srv.close(() => resolve(port));
    });
  });
}

interface RawResponse {
  status: number;
  headers: http.IncomingHttpHeaders;
  body: Buffer;
}

/** Raw `node:http` GET, so the response is not transparently decompressed like `fetch` does. */
function rawGet(url: string, headers: Record<string, string> = {}): Promise<RawResponse> {
  return new Promise((resolve, reject) => {
    const req = http.get(url, { headers }, (res) => {
      const chunks: Buffer[] = [];
      res.on("data", (c: Buffer) => chunks.push(c));
      res.on("end", () =>
        resolve({
          status: res.statusCode ?? 0,
          headers: res.headers,
          body: Buffer.concat(chunks),
        })
      );
      res.on("error", reject);
    });
    req.on("error", reject);
  });
}

const pgAvailable = await probeLivePostgres();

describe(
  "CLI smoke test on the current runtime",
  { skip: !pgAvailable },
  () => {
    const runtime = detectRuntime();
    const runTag = `${Date.now().toString(36)}_${process.pid}`;
    const table = `ets_runtime_${runTag}`;
    const slotName = `ets_runtime_slot_${runTag}`;
    const pubName = `ets_runtime_pub_${runTag}`;
    const rowCount = 200;
    let admin: PostgresWireClient;
    let child: ChildProcess | undefined;
    let output = "";

    before(async () => {
      admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await admin.connect();
      await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, body text NOT NULL)`);
      await admin.query(
        `INSERT INTO "${table}" SELECT i, md5(i::text) || md5((i * 7)::text) FROM generate_series(1, ${rowCount}) i`
      );
    });

    after(async () => {
      if (child && child.exitCode === null && child.signalCode === null) {
        child.kill("SIGKILL");
        await new Promise((r) => child!.once("exit", r));
      }
      await admin.query(`DROP TABLE IF EXISTS "${table}"`).catch(() => {});
      await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
      await admin
        .query(
          `SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${slotName}'`
        )
        .catch(() => {});
      await admin.close();
    });

    it("starts, reports its runtime, serves gzip and identity shapes, and exits 0 on SIGTERM", async () => {
      const port = await freePort();
      child = spawn(process.execPath, [CLI_PATH], {
        env: {
          ...process.env,
          DATABASE_URL: LIVE_PG_URL,
          SQLITE_PATH: ":memory:",
          HOST: "127.0.0.1",
          PORT: String(port),
          ELECTRIC_INSECURE: "true",
          ELECTRIC_REPLICATION_SLOT: slotName,
          ELECTRIC_PUBLICATION_NAME: pubName,
        },
        stdio: ["ignore", "pipe", "pipe"],
      });
      child.stdout?.on("data", (d: Buffer) => (output += d.toString()));
      child.stderr?.on("data", (d: Buffer) => (output += d.toString()));
      const exited = new Promise<number | null>((resolve) =>
        child!.once("exit", (code) => resolve(code))
      );

      const listening = await new Promise<Record<string, unknown>>((resolve, reject) => {
        const deadline = setTimeout(
          () => reject(new Error(`CLI did not start listening:\n${output}`)),
          20_000
        );
        const check = () => {
          for (const line of output.split("\n")) {
            if (!line.includes("sync service listening")) continue;
            clearTimeout(deadline);
            resolve(JSON.parse(line) as Record<string, unknown>);
            return;
          }
          if (child!.exitCode !== null) {
            clearTimeout(deadline);
            reject(new Error(`CLI exited during startup:\n${output}`));
            return;
          }
          setTimeout(check, 25);
        };
        check();
      });

      assert.equal(listening.runtime, runtime.name);
      assert.equal(listening.runtimeVersion, runtime.version);

      const base = `http://127.0.0.1:${port}`;
      const health = await rawGet(`${base}/v1/health`);
      assert.equal(health.status, 200);

      const shapeUrl = `${base}/v1/shape?table=${table}&offset=-1`;
      const gzipped = await rawGet(shapeUrl, { "accept-encoding": "gzip" });
      assert.equal(gzipped.status, 200);
      assert.equal(gzipped.headers["content-encoding"], "gzip");
      assert.match(String(gzipped.headers.vary ?? ""), /accept-encoding/i);
      const gzipRows = JSON.parse(gunzipSync(gzipped.body).toString("utf8")) as Array<{
        value?: { id: string };
      }>;
      assert.equal(gzipRows.filter((m) => m.value).length, rowCount);

      const identity = await rawGet(shapeUrl, { "accept-encoding": "identity" });
      assert.equal(identity.status, 200);
      assert.equal(identity.headers["content-encoding"], undefined);
      assert.match(String(identity.headers.vary ?? ""), /accept-encoding/i);
      assert.equal(identity.headers["electric-handle"], gzipped.headers["electric-handle"]);
      const identityRows = JSON.parse(identity.body.toString("utf8")) as Array<{
        value?: { id: string };
      }>;
      assert.equal(identityRows.filter((m) => m.value).length, rowCount);
      assert.ok(
        gzipped.body.byteLength < identity.body.byteLength,
        "the gzip response should be smaller than the identity one"
      );

      child.kill("SIGTERM");
      assert.equal(await exited, 0, `CLI should exit 0 on SIGTERM:\n${output}`);
    });
  }
);
