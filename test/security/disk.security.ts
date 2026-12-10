/**
 * Another account on the same machine cannot read the data at rest.
 *
 * The shape log holds every synced row of every tenant, so a copy of it bypasses the
 * secret and the policy. When the server creates its own storage directory it makes it
 * private (0700). Operators often create the directory themselves, and a container volume
 * arrives with whatever permissions the platform gave it; there the files themselves have
 * to be private. Postgres refuses to start on a data directory that others can read.
 *
 * Skipped on Windows, where these permission bits mean nothing.
 */

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { databasePassword, knownGap, openAdmin, qs, request, sleep, TargetServer, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const WORLD_READABLE = "#87";

interface StoredFile {
  name: string;
  mode: number;
  holdsRows: boolean;
  holdsSecret: boolean;
}

function storedFiles(dir: string, markers: { row: string; secrets: string[] }): StoredFile[] {
  const out: StoredFile[] = [];
  const walk = (current: string): void => {
    for (const entry of fs.readdirSync(current, { withFileTypes: true })) {
      const full = path.join(current, entry.name);
      if (entry.isDirectory()) {
        walk(full);
        continue;
      }
      const bytes = fs.readFileSync(full);
      out.push({
        name: path.relative(dir, full),
        mode: fs.statSync(full).mode & 0o777,
        holdsRows: bytes.includes(markers.row),
        holdsSecret: markers.secrets.some((value) => bytes.includes(value)),
      });
    }
  };
  walk(dir);
  return out;
}

describe("data at rest", { skip: !pgAvailable || process.platform === "win32" }, () => {
  let admin: PostgresWireClient;
  const table = `sec_disk_${uniqueTag()}`;
  const secret = randomBytes(18).toString("base64url");
  const servers: TargetServer[] = [];

  /** Starts a server, syncs a shape and a live query, and lets a change arrive. */
  async function serverWithData(storageDirMode?: number): Promise<TargetServer> {
    const server = await TargetServer.start({ env: { ELECTRIC_SECRET: secret }, storageDirMode });
    servers.push(server);
    const shape = await request(server.port, `/v1/shape?${qs({ table, offset: "-1", secret })}`);
    assert.equal(shape.status, 200, shape.body);
    const query = await request(server.port, `/v1/query?${qs({ sql: `select v from "${table}" where id < 50`, offset: "-1", secret })}`);
    assert.equal(query.status, 200, query.body);
    await admin.query(`UPDATE "${table}" SET v = v || 'x' WHERE id < 10`);
    await sleep(500);
    return server;
  }

  before(async () => {
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${table}" (id int PRIMARY KEY, v text); INSERT INTO "${table}" SELECT g, 'DISKROW' || g FROM generate_series(1, 2000) g`);
  });

  after(async () => {
    for (const server of servers) {
      await server.stop();
      if (admin) await server.dropReplicationObjects(admin);
    }
    if (admin) {
      await admin.query(`DROP TABLE IF EXISTS "${table}"`);
      await admin.close().catch(() => {});
    }
  });

  it("neither the shared secret nor the database password is written to the storage directory", async () => {
    const server = await serverWithData();
    const files = storedFiles(server.storageDir, { row: "DISKROW", secrets: [secret, databasePassword()] });
    // The check means something only if the rows really are on disk by now.
    assert.ok(files.some((file) => file.holdsRows), `no stored file holds the synced rows: ${files.map((file) => file.name).join(", ")}`);
    assert.deepEqual(files.filter((file) => file.holdsSecret).map((file) => file.name), [], "files that contain a credential");
  });

  it(
    "in a storage directory that others can enter, the files are still private",
    knownGap(`the shape log is created with mode 0644, so in a directory the operator made (0755) any local account can read every synced row (${WORLD_READABLE})`),
    async () => {
      const server = await serverWithData(0o755);
      const files = storedFiles(server.storageDir, { row: "DISKROW", secrets: [] });
      assert.ok(files.some((file) => file.holdsRows), "no stored file holds the synced rows");
      const directoryMode = fs.statSync(server.storageDir).mode & 0o777;
      // Either the server closed the directory, or every file in it is private.
      const exposed = (directoryMode & 0o077) === 0 ? [] : files.filter((file) => (file.mode & 0o077) !== 0);
      assert.deepEqual(
        exposed.map((file) => `${file.name} (mode 0${file.mode.toString(8)}${file.holdsRows ? ", holds synced rows" : ""})`),
        [],
        `files that other accounts can read, in a directory with mode 0${directoryMode.toString(8)}`
      );
    }
  );
});
