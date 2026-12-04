import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { startElectricServer } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import type { RelationInfo } from "../src/types.ts";
import { MockPostgresTcpServer } from "./mock-pg-server.ts";

const usersRel: RelationInfo = {
  oid: 25000,
  schema: "public",
  table: "users",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "score", typeOid: 20, typeName: "int8", typeMod: -1, isKey: false },
    { name: "active", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
    { name: "roles", typeOid: 1009, typeName: "text", typeMod: -1, isKey: false, dimensions: 1 },
    { name: "profile", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
  ],
};

async function waitForCondition(
  predicate: () => boolean,
  timeoutMs = 3000
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error("Timed out waiting for condition");
}

describe("End-to-End PostgreSQL v3 Wire + pgoutput + HTTP + Shape Client", () => {
  for (const authMode of ["cleartext", "md5", "scram-sha-256"] as const) {
    it(`authenticates with PostgreSQL via ${authMode} wire protocol`, async () => {
      const pg = new MockPostgresTcpServer({
        authMode,
        expectedUser: "electric",
        expectedPassword: "correct-horse-battery-staple",
      });
      try {
        const client = PostgresWireClient.fromUrl(pg.connectionUrl, false, () =>
          pg.connectInMemoryStream()
        );
        await client.connect();
        assert.equal(client.serverParameters.server_version, "16.4");
        await client.close();
      } finally {
        await pg.stop();
      }
    });
  }

  it("streams real binary pgoutput over CopyBoth wire, ACKs LSNs, recovers from stream drop, and materializes typed rows in Shape client", async () => {
    const pg = new MockPostgresTcpServer({
      authMode: "scram-sha-256",
      initialLsn: 0x2000n,
    });

    pg.registerTable(usersRel, [
      {
        id: "1",
        score: "9007199254740993",
        active: "t",
        roles: "{admin,editor}",
        profile: '{"name":"Ada"}',
      },
    ]);

    const electric = await startElectricServer({
      listenHttp: false,
      databaseUrl: pg.connectionUrl,
      pgStreamFactory: () => pg.connectInMemoryStream(),
      livePollTimeoutMs: 300,
    });

    const inProcessFetch: typeof fetch = (input, init) =>
      electric.handler(new Request(input, init));

    const stream = new ShapeStream({
      url: `${electric.url}/v1/shape`,
      params: {
        table: "users",
        where: "active = true",
      },
      fetchClient: inProcessFetch,
    });

    interface TypedUser {
      id: number;
      score: bigint;
      active: boolean;
      roles: string[];
      profile: { name: string };
      [key: string]: unknown;
    }

    const shape = new Shape<TypedUser>(stream);

    try {
      // 1. Verify initial snapshot deserialized into native JS runtime types via `electric-schema`!
      const initialRows = await shape.rows;
      assert.equal(initialRows.length, 1);
      assert.equal(initialRows[0]!.id, 1);
      assert.equal(initialRows[0]!.score, 9007199254740993n);
      assert.equal(initialRows[0]!.active, true);
      assert.deepEqual(initialRows[0]!.roles, ["admin", "editor"]);
      assert.deepEqual(initialRows[0]!.profile, { name: "Ada" });

      await waitForCondition(() => pg.activeReplicationClientCount === 1);

      // 2. Test PrimaryKeepaliveMessage (`replyRequested = true`) -> StandbyStatusUpdate ACK
      pg.sendKeepalive(true);
      await waitForCondition(() => pg.statusAcks.length >= 1);

      // 3. Stream a live binary `pgoutput` transaction (`Relation` + `Insert`)
      const relMsg = {
        tag: "relation" as const,
        relationOid: usersRel.oid,
        namespace: "public",
        relationName: "users",
        replicaIdentity: "d" as const,
        columns: usersRel.columns.map((c) => ({
          flags: c.isKey ? 1 : 0,
          name: c.name,
          typeOid: c.typeOid,
          typeMod: c.typeMod,
        })),
      };

      pg.broadcastPgOutputTransaction(301, 0x2100n, [
        relMsg,
        {
          tag: "insert",
          relationOid: usersRel.oid,
          newTuple: [
            { kind: "text", value: "2" },
            { kind: "text", value: "42" },
            { kind: "text", value: "t" },
            { kind: "text", value: "{viewer}" },
            { kind: "text", value: '{"name":"Grace"}' },
          ],
        },
      ]);

      await waitForCondition(() => shape.currentRows.length === 2);
      assert.equal(
        shape.currentRows.find((r) => r.id === 2)?.profile.name,
        "Grace"
      );

      // Verify StandbyStatusUpdate ACK advanced to `0x2100n`
      await waitForCondition(() =>
        pg.statusAcks.some((ack) => ack.applyLsn >= 0x2100n)
      );

      // 4. Simulate abrupt replication disconnect -> verify automatic reconnect from `0/2100`!
      pg.dropReplicationConnections();
      await waitForCondition(() => pg.activeReplicationClientCount === 1);
      assert.equal(
        pg.startReplicationLsnHistory[pg.startReplicationLsnHistory.length - 1],
        "0/2100"
      );

      // Stream another live commit after reconnect
      pg.broadcastPgOutputTransaction(302, 0x2200n, [
        relMsg,
        {
          tag: "update",
          relationOid: usersRel.oid,
          oldTupleType: null,
          oldTuple: null,
          newTuple: [
            { kind: "text", value: "1" },
            { kind: "text", value: "9007199254740993" },
            { kind: "text", value: "f" }, // active = false -> moves OUT of `where: "active = true"`!
            { kind: "text", value: "{admin}" },
            { kind: "text", value: '{"name":"Ada"}' },
          ],
        },
      ]);

      await waitForCondition(() => shape.currentRows.length === 1);
      assert.equal(shape.currentRows[0]!.id, 2);

      // 5. Simulate `TRUNCATE users` -> triggers `409 must-refetch` -> client wipes & re-snapshots cleanly!
      pg.setTableRows("public", "users", [
        {
          id: "100",
          score: "1",
          active: "t",
          roles: "{owner}",
          profile: '{"name":"PostTruncate"}',
        },
      ]);
      pg.broadcastPgOutputTransaction(303, 0x2300n, [
        relMsg,
        {
          tag: "truncate",
          options: 0,
          cascade: false,
          restartIdentity: false,
          relationOids: [usersRel.oid],
        },
      ]);

      await waitForCondition(
        () =>
          shape.currentRows.length === 1 && shape.currentRows[0]!.id === 100
      );
      assert.equal(shape.currentRows[0]!.profile.name, "PostTruncate");
    } finally {
      shape.unsubscribe();
      await electric.stop();
      await pg.stop();
    }
  });
});
