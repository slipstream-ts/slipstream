import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { isTransientDatabaseError } from "../src/http/handler.ts";
import { startElectricServer } from "../src/http/server.ts";
import { PostgresQueryError } from "../src/pg/wire.ts";
import type { RelationInfo } from "../src/types.ts";

const itemsRel: RelationInfo = {
  oid: 5001,
  schema: "public",
  table: "items",
  replicaIdentity: "d",
  columns: [{ name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true }],
};

/** A server whose first snapshot query fails with `failure`, and whose later ones succeed. */
async function serverFailingOnce(failure: Error) {
  let calls = 0;
  const server = await startElectricServer({
    listenHttp: false,
    snapshotProvider: {
      async queryTableSnapshot() {
        if (calls++ === 0) throw failure;
        return { relation: itemsRel, lsn: 100n, rows: [{ id: "1" }] };
      },
    },
  });
  const get = () => server.handler(new Request("http://localhost/v1/shape?table=items&offset=-1"));
  return { server, get };
}

describe("a Postgres outage while a shape is being created", () => {
  it("answers 503 with retry-after, and the retry succeeds", async () => {
    // What src/pg/wire.ts throws when the connection drops mid-query.
    const { server, get } = await serverFailingOnce(new Error("PostgreSQL stream ended by server"));
    try {
      const failed = await get();
      assert.equal(failed.status, 503);
      assert.equal(failed.headers.get("retry-after"), "1");
      assert.equal(failed.headers.get("cache-control"), "no-store");
      assert.match(((await failed.json()) as { message: string }).message, /temporarily unavailable/);

      const retried = await get();
      assert.equal(retried.status, 200);
      assert.equal(((await retried.json()) as unknown[]).length > 0, true);
    } finally {
      await server.stop();
    }
  });

  it("answers 503 when Postgres is shutting down (57P01 reported through the snapshot worker)", async () => {
    const { server, get } = await serverFailingOnce(
      new Error("Postgres query error (57P01): terminating connection due to administrator command")
    );
    try {
      assert.equal((await get()).status, 503);
    } finally {
      await server.stop();
    }
  });

  it("still answers 400 for an error retrying cannot fix", async () => {
    const { server, get } = await serverFailingOnce(
      new PostgresQueryError({ C: "42501", M: "permission denied for table items" })
    );
    try {
      const res = await get();
      assert.equal(res.status, 400);
      assert.match(((await res.json()) as { message: string }).message, /permission denied/);
    } finally {
      await server.stop();
    }
  });
});

describe("isTransientDatabaseError", () => {
  const pg = (code: string) => new PostgresQueryError({ C: code, M: "x" });
  const errno = (code: string) => Object.assign(new Error(`connect ${code} 127.0.0.1:5432`), { code });

  it("is true for connection loss, shutdown, and exhausted resources", () => {
    for (const err of [
      new Error("PostgreSQL stream ended by server"),
      new Error("PostgreSQL TCP socket closed"),
      new Error("PostgreSQL socket is not open"),
      new Error("PostgresWireClient is not connected"),
      new Error("Snapshot worker exited with code 1"),
      new Error("connect ECONNREFUSED 127.0.0.1:5432"), // errno lost crossing the worker boundary
      errno("ECONNRESET"),
      errno("ETIMEDOUT"),
      pg("08006"), // connection_failure
      pg("53300"), // too_many_connections
      pg("57P01"), // admin_shutdown
      pg("57P03"), // cannot_connect_now
      pg("40001"), // serialization_failure
      new Error("Postgres query error (57P02): terminating connection because of crash of another server process"),
    ]) {
      assert.equal(isTransientDatabaseError(err), true, err.message);
    }
  });

  it("is false for errors caused by the request or the schema", () => {
    for (const err of [
      pg("42501"), // insufficient_privilege
      pg("42P01"), // undefined_table
      pg("42703"), // undefined_column
      pg("22P02"), // invalid_text_representation
      new Error("Postgres query error (42601): syntax error at or near \"FROM\""),
      new Error('Relation "public"."nope" does not exist'),
      new Error("something else entirely"),
      "not an error",
      null,
    ]) {
      assert.equal(isTransientDatabaseError(err), false, String(err));
    }
  });
});
