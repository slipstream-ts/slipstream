/**
 * Ported directly from upstream ElectricSQL:
 * - `packages/sync-service/test/electric/shapes/api_test.exs`
 * - `packages/typescript-client/test/integration.test.ts`
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { Shape, ShapeStream } from "../src/client/shape-stream.ts";
import { SHAPE_HANDLE_HEADER } from "../src/http/headers.ts";
import { startElectricServer } from "../src/http/server.ts";
import {
  isChangeMessage,
  isUpToDateMessage,
  type RelationInfo,
  type RowData,
} from "../src/types.ts";

const usersRel: RelationInfo = {
  oid: 9100,
  schema: "public",
  table: "users",
  replicaIdentity: "d",
  columns: [
    { name: "id", typeOid: 20, typeName: "int8", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
    { name: "value", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

describe("Upstream Port: Electric.Shapes.ApiTest (api_test.exs)", () => {
  it("validates table, offset, handle, live, columns PK inclusion, and 409 handle-mismatch redirects", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        async queryTableSnapshot(def) {
          if (def.table !== "users") {
            throw new Error(`Relation "${def.schema}"."${def.table}" does not exist`);
          }
          return {
            relation: usersRel,
            lsn: 100n,
            rows: [{ id: "1", value: "alice" }],
          };
        },
      },
    });
    const req = (path: string, init?: RequestInit) =>
      server.handler(new Request(`http://localhost:3000${path}`, init));

    try {
      // 1. Invalid zero-length delimited table `.invalid_shape`
      const r1 = await req("/v1/shape?table=.invalid_shape&offset=-1");
      assert.equal(r1.status, 400);
      assert.deepEqual(await r1.json(), {
        message: "Invalid request",
        errors: { table: ["Invalid zero-length delimited identifier"] },
      });

      // 2. Invalid offset format
      const r2 = await req("/v1/shape?table=users&offset=invalid");
      assert.equal(r2.status, 400);
      assert.deepEqual(await r2.json(), {
        message: "Invalid request",
        errors: { offset: ["has invalid format"] },
      });

      // 3. Non-existent table
      const r3 = await req("/v1/shape?table=missing_tbl&offset=-1");
      assert.equal(r3.status, 400);
      const b3 = (await r3.json()) as { errors: { table: string[] } };
      assert.ok(b3.errors.table[0]!.includes("does not exist"));

      // 4. Omitting primary key column in `columns=value` -> 400!
      const r4 = await req("/v1/shape?table=public.users&offset=-1&columns=value");
      assert.equal(r4.status, 400);
      assert.deepEqual(await r4.json(), {
        message: "Invalid request",
        errors: {
          columns: [
            "The list of columns must include all primary key columns, missing: id",
          ],
        },
      });

      // 5. Invalid `columns=,,,` -> 400!
      const r5 = await req("/v1/shape?table=public.users&offset=-1&columns=,,,");
      assert.equal(r5.status, 400);
      assert.deepEqual(await r5.json(), {
        message: "Invalid request",
        errors: { columns: ["Invalid zero-length delimited identifier"] },
      });

      // 6. `offset=now` with `live=true` -> 400!
      const r6 = await req(
        "/v1/shape?table=public.users&offset=now&handle=h1&live=true"
      );
      assert.equal(r6.status, 400);
      assert.deepEqual(await r6.json(), {
        message: "Invalid request",
        errors: { live: ["can't be true when offset is 'now'"] },
      });

      // 7. Handle mismatch (sending handle from unfiltered `users` to filtered `where=value='admin'`) -> 409!
      const baseRes = await req("/v1/shape?table=public.users&offset=-1");
      const unfilteredHandle = baseRes.headers.get(SHAPE_HANDLE_HEADER)!;

      const mismatchRes = await req(
        `/v1/shape?table=public.users&where=${encodeURIComponent("value = 'admin'")}&handle=${unfilteredHandle}&offset=0_0`
      );
      assert.equal(mismatchRes.status, 409);
      const redirectedHandle = mismatchRes.headers.get(SHAPE_HANDLE_HEADER)!;
      assert.ok(redirectedHandle && redirectedHandle !== unfilteredHandle);
      assert.deepEqual(await mismatchRes.json(), [
        { headers: { control: "must-refetch" } },
      ]);

      // 8. `DELETE /v1/shape` validation rules (404 on unknown shape, 400 on mismatched handle, 202 on match)
      const delMissing = await req(
        `/v1/shape?table=public.users&where=${encodeURIComponent("value = 'nobody'")}`,
        { method: "DELETE" }
      );
      assert.equal(delMissing.status, 404);

      const delMismatch = await req(
        `/v1/shape?table=public.users&handle=${redirectedHandle}`,
        { method: "DELETE" }
      );
      assert.equal(delMismatch.status, 400);

      const delOk = await req(
        `/v1/shape?table=public.users&handle=${unfilteredHandle}`,
        { method: "DELETE" }
      );
      assert.equal(delOk.status, 202);
    } finally {
      await server.stop();
    }
  });

  it("respects sendCacheHeaders=false and allowShapeDeletion=false options", async () => {
    const server = await startElectricServer({
      listenHttp: false,
      sendCacheHeaders: false,
      allowShapeDeletion: false,
      snapshotProvider: {
        async queryTableSnapshot() {
          return { relation: usersRel, lsn: 10n, rows: [] };
        },
      },
    });
    try {
      const r1 = await server.handler(
        new Request("http://localhost:3000/v1/shape?table=users&offset=-1")
      );
      assert.equal(r1.status, 200);
      assert.equal(
        r1.headers.get("cache-control"),
        "max-age=0, private, must-revalidate"
      );

      const rDel = await server.handler(
        new Request("http://localhost:3000/v1/shape?table=users", {
          method: "DELETE",
        })
      );
      assert.equal(rDel.status, 405);
    } finally {
      await server.stop();
    }
  });
});

describe("Upstream Port: @electric-sql/client integration.test.ts", () => {
  for (const liveSse of [false, true]) {
    it(`syncs multitype 20-column Postgres table & live updates identically (liveSse=${liveSse})`, async () => {
      const multiRel: RelationInfo = {
        oid: 9200,
        schema: "public",
        table: "multitype",
        replicaIdentity: "d",
        columns: [
          { name: "txt", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
          { name: "i2", typeOid: 21, typeName: "int2", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
          { name: "i4", typeOid: 23, typeName: "int4", typeMod: -1, isKey: false },
          { name: "i8", typeOid: 20, typeName: "int8", typeMod: -1, isKey: false },
          { name: "f8", typeOid: 701, typeName: "float8", typeMod: -1, isKey: false },
          { name: "b", typeOid: 16, typeName: "bool", typeMod: -1, isKey: false },
          { name: "json", typeOid: 114, typeName: "json", typeMod: -1, isKey: false },
          { name: "jsonb", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
          { name: "ints", typeOid: 1016, typeName: "int8", typeMod: -1, dimensions: 1, isKey: false },
          { name: "ints2", typeOid: 1016, typeName: "int8", typeMod: -1, dimensions: 2, isKey: false },
          { name: "int4s", typeOid: 1007, typeName: "int4", typeMod: -1, dimensions: 1, isKey: false },
          { name: "bools", typeOid: 1000, typeName: "bool", typeMod: -1, dimensions: 1, isKey: false },
          { name: "moods", typeOid: 61001, typeName: "mood", typeMod: -1, dimensions: 1, isKey: false, isBuiltinType: false },
          { name: "moods2", typeOid: 61001, typeName: "mood", typeMod: -1, dimensions: 2, isKey: false, isBuiltinType: false },
          { name: "complexes", typeOid: 61002, typeName: "complex", typeMod: -1, dimensions: 1, isKey: false, isBuiltinType: false },
          { name: "posints", typeOid: 61003, typeName: "posint", typeMod: -1, dimensions: 1, isKey: false, isBuiltinType: false },
          { name: "jsons", typeOid: 199, typeName: "json", typeMod: -1, dimensions: 1, isKey: false },
          { name: "txts", typeOid: 1009, typeName: "text", typeMod: -1, dimensions: 1, isKey: false },
          { name: "value", typeOid: 3802, typeName: "jsonb", typeMod: -1, isKey: false },
          { name: "doubles", typeOid: 1022, typeName: "float8", typeMod: -1, dimensions: 1, isKey: false },
        ],
      };

      const initialRow: RowData = {
        txt: "test",
        i2: "1",
        i4: "2147483647",
        i8: "9223372036854775807",
        f8: "4.5",
        b: "true",
        json: '{"foo": "bar"}',
        jsonb: '{"foo": "bar"}',
        ints: "{1,2,3}",
        ints2: "{{1,2,3},{4,5,6}}",
        int4s: "{1,2,3}",
        bools: "{t,f,t}",
        moods: "{sad,ok,happy}",
        moods2: "{{sad,ok},{ok,happy}}",
        complexes: '{"(1.1,2.2)","(3.3,4.4)"}',
        posints: "{5,9,2}",
        jsons: '{"{\\"foo\\":\\"bar\\"}","{\\"bar\\":\\"baz\\"}"}',
        txts: "{foo,bar,baz}",
        value: '{"a":5,"b":[{"c":"foo"}]}',
        doubles: "{Infinity,-Infinity,NaN}",
      };

      const server = await startElectricServer({
        listenHttp: false,
        livePollTimeoutMs: 250,
        sseHeartbeatIntervalMs: 100,
        snapshotProvider: {
          async queryTableSnapshot() {
            return { relation: multiRel, lsn: 10n, rows: [initialRow] };
          },
        },
      });

      const inProcessFetch: typeof fetch = (input, init) =>
        server.handler(new Request(input, init));

      const stream = new ShapeStream({
        url: "http://localhost:3000/v1/shape",
        params: { table: "multitype" },
        liveSse,
        fetchClient: inProcessFetch,
      });
      const shape = new Shape(stream);

      try {
        const rows = await shape.rows;
        assert.equal(rows.length, 1);
        const r = rows[0]!;
        assert.equal(r.txt, "test");
        assert.equal(r.i2, 1);
        assert.equal(r.i4, 2147483647);
        assert.equal(r.i8, BigInt("9223372036854775807"));
        assert.equal(r.f8, 4.5);
        assert.equal(r.b, true);
        assert.deepEqual(r.json, { foo: "bar" });
        assert.deepEqual(r.jsonb, { foo: "bar" });
        assert.deepEqual(r.ints, [1n, 2n, 3n]);
        assert.deepEqual(r.ints2, [
          [1n, 2n, 3n],
          [4n, 5n, 6n],
        ]);
        assert.deepEqual(r.int4s, [1, 2, 3]);
        assert.deepEqual(r.bools, [true, false, true]);
        assert.deepEqual(r.moods, ["sad", "ok", "happy"]);
        assert.deepEqual(r.moods2, [
          ["sad", "ok"],
          ["ok", "happy"],
        ]);
        // Domain & composite types stay strings (matching integration.test.ts line 293!)
        assert.deepEqual(r.complexes, ["(1.1,2.2)", "(3.3,4.4)"]);
        assert.deepEqual(r.posints, ["5", "9", "2"]);
        assert.deepEqual(r.jsons, [{ foo: "bar" }, { bar: "baz" }]);
        assert.deepEqual(r.txts, ["foo", "bar", "baz"]);
        assert.deepEqual(r.value, { a: 5, b: [{ c: "foo" }] });
        const dbls = r.doubles as number[];
        assert.equal(dbls[0], Infinity);
        assert.equal(dbls[1], -Infinity);
        assert.ok(Number.isNaN(dbls[2]));

        // Live update
        server.shapeManager.applyTransaction({
          xid: 500,
          lsn: 20n,
          commitTimestampUs: 1000n,
          changes: [
            {
              kind: "update",
              relation: multiRel,
              oldRow: null,
              keyRow: null,
              newRow: {
                ...initialRow,
                txt: "changed",
                i4: "20",
                i8: "30",
                b: "false",
              },
              unchangedToastColumns: new Set(),
            },
          ],
        });

        const deadline = Date.now() + 2000;
        while (Date.now() < deadline && shape.currentRows[0]?.txt !== "changed") {
          await new Promise((res) => setTimeout(res, 15));
        }

        const updated = shape.currentRows[0]!;
        assert.equal(updated.txt, "changed");
        assert.equal(updated.i4, 20);
        assert.equal(updated.i8, 30n);
        assert.equal(updated.b, false);
      } finally {
        shape.unsubscribe();
        await server.stop();
      }
    });
  }

  it("handles columns with commas, double quotes, and spaces (integration.test.ts special columns)", async () => {
    const specialRel: RelationInfo = {
      oid: 9300,
      schema: "public",
      table: "special_cols",
      replicaIdentity: "d",
      columns: [
        { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
        { name: "normal", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "has,comma", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: 'has"quote', typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
        { name: "has space", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
      ],
    };

    const server = await startElectricServer({
      listenHttp: false,
      snapshotProvider: {
        async queryTableSnapshot() {
          return {
            relation: specialRel,
            lsn: 1n,
            rows: [
              {
                id: "1",
                normal: "normal_value",
                "has,comma": "comma_value",
                'has"quote': "quote_value",
                "has space": "space_value",
              },
            ],
          };
        },
      },
    });

    const aborter = new AbortController();
    const stream = new ShapeStream({
      url: "http://localhost:3000/v1/shape",
      params: {
        table: "special_cols",
        columns: ["id", "normal", "has,comma", 'has"quote'],
      },
      subscribe: false,
      signal: aborter.signal,
      fetchClient: (input, init) => server.handler(new Request(input, init)),
    });

    try {
      const received: RowData[] = [];
      await new Promise<void>((resolve) => {
        stream.subscribe((msgs) => {
          for (const m of msgs) {
            if (isChangeMessage(m)) received.push(m.value);
            if (isUpToDateMessage(m)) resolve();
          }
        });
      });

      assert.deepEqual(received, [
        {
          id: 1,
          normal: "normal_value",
          "has,comma": "comma_value",
          'has"quote': "quote_value",
        },
      ]);
      assert.equal("has space" in received[0]!, false);
    } finally {
      aborter.abort();
      await server.stop();
    }
  });
});
