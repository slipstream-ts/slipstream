/** Offline layout experiment on disposable Electric data. No changes to the running store. */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { SqliteShapeLogStore, startElectricServer, type RelationInfo } from "../src/index.ts";

const [percent = 50, width = 1024, count = 1000, groups = 6] = process.argv.slice(2).map(Number);
for (const n of [percent, width, count, groups]) assert.ok(Number.isSafeInteger(n) && n >= 0);
assert.ok(percent <= 100 && width > 0 && count > 0 && groups > 1);
const common = Math.floor(count * percent / 100);
const relation: RelationInfo = {
  schema: "public", table: "items", oid: 9001, replicaIdentity: "f",
  columns: ["id", "team", "body", "version"].map(name => ({
    name, typeName: "text", typeOid: 25, typeMod: -1, isKey: name === "id",
  })),
};
const rows = Array.from({ length: common + groups * (count - common) }, (_, i) => ({
  id: String(i), team: i < common ? "all" : String(Math.floor((i - common) / (count - common))),
  body: "x".repeat(width), version: "0",
}));

async function populate(file: string) {
  const store = new SqliteShapeLogStore(file);
  const server = await startElectricServer({
    listenHttp: false, store,
    snapshotProvider: {
      async getRelationInfo() { return relation; },
      async queryTableSnapshot() { return { relation, lsn: 10n, rows }; },
    },
  });
  try {
    const handles = new Set<string>();
    for (let i = 0; i < groups; i++) {
      const shape = await server.shapeManager.getOrCreateShape({
        schema: "public", table: "items", replica: "default", where: `team = 'all' OR team = '${i}'`,
      });
      handles.add(shape.handle);
    }
    assert.equal(handles.size, groups);
    // Each shape receives one update per row regardless of overlap.
    for (let i = 0; i < rows.length; i += 50) {
      await server.shapeManager.applyTransaction({
        xid: i + 100, lsn: BigInt(i + 100), commitTimestampUs: 1n,
        changes: rows.slice(i, i + 50).map(oldRow => ({
          kind: "update", relation, oldRow, keyRow: null, unchangedToastColumns: new Set<string>(),
          newRow: { ...oldRow, version: "1" },
        })),
      });
    }
    for (const handle of handles) {
      const state = store.getAllRowStates(handle);
      assert.equal(state.size, count);
      for (const row of state.values()) assert.equal(row.version, "1");
    }
  } finally {
    await server.stop();
  }
}

function compare(file: string) {
  const db = new DatabaseSync(file);
  try {
    // Vacuum both layouts equally. Keep history, metadata and every other index.
    const bytes = () => {
      db.exec("VACUUM; PRAGMA wal_checkpoint(TRUNCATE)");
      return statSync(file).size;
    };
    // Use the same set of randomized point reads before and after the rewrite.
    const probes = db.prepare("SELECT handle, row_key FROM shape_rows ORDER BY handle, row_key").all();
    let seed = 13;
    for (let i = probes.length - 1; i > 0; i--) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      const j = seed % (i + 1);
      [probes[i], probes[j]] = [probes[j]!, probes[i]!];
    }
    function pointReads(sql: string) {
      const read = db.prepare(sql);
      const times = [];
      for (let round = 0; round < 6; round++) {
        const start = performance.now();
        for (const probe of probes) {
          const row = read.get(String(probe.handle), String(probe.row_key));
          assert.ok(row && typeof row.row_json === "string");
        }
        if (round > 0) times.push(performance.now() - start);
      }
      return times.sort((a, b) => a - b)[2]!;
    }
    const baseline = bytes();
    const baselineReadMs = pointReads("SELECT row_json FROM shape_rows WHERE handle=? AND row_key=?");
    db.exec(`
      CREATE TABLE payloads(id INTEGER PRIMARY KEY, row_key TEXT, row_json TEXT, refs INTEGER);
      CREATE INDEX versions ON payloads(row_key);
      CREATE TABLE membership(handle TEXT, row_key TEXT, payload INTEGER,
        PRIMARY KEY(handle, row_key)) WITHOUT ROWID;
      BEGIN;
      INSERT INTO payloads(row_key, row_json, refs)
        SELECT row_key, row_json, COUNT(*) FROM shape_rows GROUP BY row_key, row_json;
      INSERT INTO membership
        SELECT r.handle, r.row_key, p.id FROM shape_rows r
        JOIN payloads p ON p.row_key = r.row_key AND p.row_json = r.row_json;
      COMMIT;
    `);
    const unique = db.prepare("SELECT count(*) AS n FROM payloads").get()!.n;
    assert.equal(unique, rows.length);
    assert.equal(db.prepare("SELECT count(*) AS n FROM membership").get()!.n, groups * count);
    assert.equal(db.prepare(`
      SELECT count(*) AS n FROM shape_rows r JOIN membership m USING(handle, row_key)
      JOIN payloads p ON p.id = m.payload AND p.row_json = r.row_json AND p.row_key = r.row_key
    `).get()!.n, groups * count);
    db.exec("DROP TABLE shape_rows");
    const shared = bytes();
    const sharedReadMs = pointReads(`
      SELECT p.row_json FROM membership m JOIN payloads p ON p.id = m.payload
      WHERE m.handle=? AND m.row_key=?
    `);
    assert.equal(db.prepare("PRAGMA integrity_check").get()!.integrity_check, "ok");
    console.log(JSON.stringify({ percent, width, count, groups, unique, baseline, shared,
      baselineReadMs, sharedReadMs,
      savedPercent: Number((100 * (1 - shared / baseline)).toFixed(2)) }));
  } finally {
    db.close();
  }
}

const dir = mkdtempSync(path.join(tmpdir(), "electric-overlap-"));
try {
  const file = path.join(dir, "state.sqlite");
  await populate(file);
  compare(file);
} finally {
  rmSync(dir, { recursive: true, force: true });
}
