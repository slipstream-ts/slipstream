/**
 * Under REPLICA IDENTITY FULL, pgoutput marks every column as part of the key. For a table
 * without a primary key the server took that at its word: a query that woke from hibernation
 * stored equal rows of the table once, so deleting them left one behind in its joins.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { startServer } from "../src/http/server.ts";
import { PgOutputTransactionAssembler } from "../src/pg/ingestor.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { RelationInfo } from "../src/types.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const keysAfterFullRelation = async (
  seed: Array<[name: string, isKey: boolean]> | null,
  columns: string[],
): Promise<string[]> => {
  let seen: RelationInfo | undefined;
  const assembler = new PgOutputTransactionAssembler({ onRelation: (rel) => { seen = rel; } });
  if (seed) {
    assembler.seedRelation({
      oid: 7, schema: "public", table: "t", replicaIdentity: "d",
      columns: seed.map(([name, isKey]) => ({
        name, typeOid: 23, typeName: "int4", typeMod: -1, isKey, notNull: isKey,
      })),
    });
  }
  await assembler.pushMessage({
    tag: "relation", relationOid: 7, namespace: "public", relationName: "t", replicaIdentity: "f",
    columns: columns.map((name) => ({ flags: 1, name, typeOid: 23, typeMod: -1 })),
  });
  return seen!.columns.filter((c) => c.isKey).map((c) => c.name);
};

describe("key columns of a REPLICA IDENTITY FULL relation message", () => {
  it("keeps a table without a primary key keyless", async () => {
    assert.deepEqual(await keysAfterFullRelation([["g", false]], ["g"]), []);
    assert.deepEqual(await keysAfterFullRelation([["g", false], ["s", false]], ["g", "s"]), []);
    assert.deepEqual(await keysAfterFullRelation([["g", false]], ["g", "added"]), []);
  });

  it("keeps the primary key the catalog gave", async () => {
    assert.deepEqual(await keysAfterFullRelation([["id", true], ["g", false]], ["id", "g"]), ["id"]);
    assert.deepEqual(await keysAfterFullRelation([["a", true], ["b", true]], ["a", "b"]), ["a", "b"]);
  });

  it("goes by the message for a table the catalog was not read for", async () => {
    assert.deepEqual(await keysAfterFullRelation(null, ["a", "b"]), ["a", "b"]);
  });
});

describe("duplicate rows of a keyless table after a wake", { skip: !(await probeLivePostgres()) }, () => {
  it("retracts every copy", async () => {
    const tag = Math.random().toString(36).slice(2, 10);
    const [a, k, slot, pub] = [`kri_a_${tag}`, `kri_k_${tag}`, `kri_slot_${tag}`, `kri_pub_${tag}`];
    const dir = mkdtempSync(path.join(tmpdir(), "kri-"));
    const pg = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await pg.connect();
    let server: Awaited<ReturnType<typeof startServer>> | undefined;
    try {
      await pg.query(`CREATE TABLE ${a} (id int PRIMARY KEY, g int); CREATE TABLE ${k} (g int);
        INSERT INTO ${a} VALUES (1, 1), (2, 2), (3, 3); INSERT INTO ${k} VALUES (1)`);
      server = await startServer({
        port: 0, hostname: "127.0.0.1", databaseUrl: LIVE_PG_URL, slotName: slot,
        publicationName: pub, sqlitePath: path.join(dir, "s.sqlite"),
      });
      const manager = server.liveQueryManager;
      const sql = `SELECT id FROM ${a} a WHERE NOT EXISTS (SELECT 1 FROM ${k} k WHERE k.g = a.g)`;
      const open = async () => (await manager.getOrCreateQuery({ sql })).instance.handle;
      const settle = async (expected: number[]) => {
        let ids: number[] = [];
        for (let i = 0; i < 200; i++) {
          ids = [...server!.store.getAllRowStates(handle).values()].map((r) => Number(r.id)).sort();
          if (ids.join() === expected.join()) return;
          await new Promise((r) => setTimeout(r, 25));
        }
        assert.deepEqual(ids, expected);
      };

      let handle = await open();
      await settle([2, 3]);
      // The first change makes Postgres describe the table in the stream.
      await pg.query(`INSERT INTO ${k} VALUES (3)`);
      await settle([2]);
      assert.equal(manager.hibernateQuery(handle), true);
      handle = await open();

      await pg.query(`INSERT INTO ${k} VALUES (2), (2)`);
      await settle([]);
      await pg.query(`TRUNCATE ${k}`);
      await settle([1, 2, 3]);
    } finally {
      await server?.stop();
      await pg.query(`SELECT pg_drop_replication_slot('${slot}')`).catch(() => {});
      await pg.query(`DROP PUBLICATION IF EXISTS ${pub}`).catch(() => {});
      await pg.query(`DROP TABLE IF EXISTS ${a}, ${k}`).catch(() => {});
      await pg.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
