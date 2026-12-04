/**
 * Ported directly from upstream ElectricSQL:
 * - `packages/typescript-client/test/parser.test.ts`
 * - `packages/sync-service/test/electric/schema_test.exs`
 */

import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { buildShapeSchema } from "../src/engine/key.ts";
import {
  defaultParser,
  MessageParser,
  ParserNullValueError,
  pgArrayParser,
} from "../src/pg/oids.ts";
import type { RelationColumn, RelationInfo, ShapeSchema } from "../src/types.ts";

describe("Upstream Port: @electric-sql/client parser.test.ts", () => {
  it("parses integers, bigints, booleans, float4/float8 (with Infinity/NaN), and json/jsonb", () => {
    assert.equal(defaultParser.int2!("0"), 0);
    assert.equal(defaultParser.int2!("-32768"), -32768);
    assert.equal(defaultParser.int2!("32767"), 32767);

    assert.equal(defaultParser.int4!("0"), 0);
    assert.equal(defaultParser.int4!("2147483647"), 2147483647);
    assert.equal(defaultParser.int4!("-2147483648"), -2147483648);

    assert.equal(
      defaultParser.int8!("-9223372036854775808"),
      BigInt("-9223372036854775808")
    );
    assert.equal(
      defaultParser.int8!("9223372036854775807"),
      BigInt("9223372036854775807")
    );
    assert.equal(defaultParser.int8!("0"), 0n);

    assert.equal(defaultParser.bool!("t"), true);
    assert.equal(defaultParser.bool!("true"), true);
    assert.equal(defaultParser.bool!("false"), false);
    assert.equal(defaultParser.bool!("f"), false);

    assert.equal(defaultParser.float4!("0"), 0);
    assert.equal(defaultParser.float4!("Infinity"), Infinity);
    assert.equal(defaultParser.float4!("-Infinity"), -Infinity);
    assert.ok(Number.isNaN(defaultParser.float4!("NaN")));

    assert.equal(defaultParser.float8!("1.797e308"), 1.797e308);
    assert.equal(defaultParser.float8!("-1.797e+308"), -1.797e308);
    assert.equal(defaultParser.float8!("Infinity"), Infinity);
    assert.equal(defaultParser.float8!("-Infinity"), -Infinity);
    assert.ok(Number.isNaN(defaultParser.float8!("NaN")));

    for (const fn of [defaultParser.json!, defaultParser.jsonb!]) {
      assert.deepEqual(fn("true"), true);
      assert.deepEqual(fn("5"), 5);
      assert.deepEqual(fn('"foo"'), "foo");
      assert.deepEqual(fn("{}"), {});
      assert.deepEqual(fn("null"), null);
      assert.deepEqual(fn('{"a":null}'), { a: null });
      assert.deepEqual(fn("[]"), []);
      assert.deepEqual(fn('[{"a":1,"b":2},{"c": [{"d": 5}]}]'), [
        { a: 1, b: 2 },
        { c: [{ d: 5 }] },
      ]);
    }
  });

  it("parses 1D and nested multi-dimensional Postgres arrays via pgArrayParser", () => {
    const nullable = (fn: (v: string) => unknown) => (v: string | null) =>
      v === null ? null : fn(v);

    assert.deepEqual(
      pgArrayParser("{1,2,3,4,5,NULL}", nullable(defaultParser.int2!)),
      [1, 2, 3, 4, 5, null]
    );
    assert.deepEqual(
      pgArrayParser("{1,2,3,4,5,NULL}", nullable(defaultParser.int8!)),
      [1n, 2n, 3n, 4n, 5n, null]
    );
    assert.deepEqual(pgArrayParser('{"foo","bar","NULL",NULL}', (v) => v), [
      "foo",
      "bar",
      "NULL",
      null,
    ]);
    assert.deepEqual(pgArrayParser('{foo,"}"}', (v) => v), ["foo", "}"]);
    assert.deepEqual(
      pgArrayParser("{t,f,f,NULL}", nullable(defaultParser.bool!)),
      [true, false, false, null]
    );
    assert.deepEqual(pgArrayParser("{}", nullable(defaultParser.json!)), []);
    assert.deepEqual(pgArrayParser('{"{}"}', nullable(defaultParser.json!)), [
      {},
    ]);
    assert.deepEqual(
      pgArrayParser('{"{\\"a\\":null}"}', nullable(defaultParser.json!)),
      [{ a: null }]
    );

    // Nested 2D arrays
    assert.deepEqual(
      pgArrayParser("{{1,2},{3,4}}", nullable(defaultParser.int2!)),
      [
        [1, 2],
        [3, 4],
      ]
    );
    assert.deepEqual(
      pgArrayParser("{{t,f}, {f,t}}", nullable(defaultParser.bool!)),
      [
        [true, false],
        [false, true],
      ]
    );
    assert.deepEqual(
      pgArrayParser("{{},{}}", nullable(defaultParser.json!)),
      [[], []]
    );
    assert.deepEqual(
      pgArrayParser(
        '{"{\\"a\\":null}", "{\\"b\\":null}"}',
        nullable(defaultParser.json!)
      ),
      [{ a: null }, { b: null }]
    );
  });

  it("enforces not_null in MessageParser and distinguishes literal 'NULL' string from SQL NULL", () => {
    const parser = new MessageParser();
    const messages = `[ { "value": { "a": null } }, { "value": { "value": null } } ]`;

    for (const dims of [undefined, 1, 2]) {
      assert.throws(
        () =>
          parser.parse(messages, {
            a: { type: "int2", dims, not_null: true },
          }),
        ParserNullValueError
      );

      const okSchema: ShapeSchema = {
        a: { type: "int2", dims },
        value: { type: "int2", dims },
      };
      assert.deepEqual(parser.parse(messages, okSchema), [
        { value: { a: null } },
        { value: { value: null } },
      ]);
    }

    assert.deepEqual(
      parser.parse(`[ { "value": { "a": "NULL" } } ]`, {
        a: { type: "text", not_null: true },
      }),
      [{ value: { a: "NULL" } }]
    );

    assert.deepEqual(
      parser.parse(
        `[ { "value": { "a": "{\\"a\\",\\"NULL\\",NULL,\\"b\\"}" } } ]`,
        { a: { type: "text", dims: 1 } }
      ),
      [{ value: { a: ["a", "NULL", null, "b"] } }]
    );
  });
});

describe("Upstream Port: Electric.SchemaTest (schema_test.exs)", () => {
  function encodeIntervalTypmod(rangeMask: number, precision: number): number {
    const buf = new ArrayBuffer(4);
    const v = new DataView(buf);
    v.setInt16(0, rangeMask, false);
    v.setInt16(2, precision, false);
    return v.getInt32(0, false);
  }

  function encodeNumericTypmod(precision: number, scale: number): number {
    const buf = new ArrayBuffer(4);
    const v = new DataView(buf);
    v.setInt16(0, precision, false);
    v.setInt16(2, scale, false);
    return v.getInt32(0, false) + 4;
  }

  it("produces identical electric-schema column definitions across all Postgres types and modifiers", () => {
    const columns: RelationColumn[] = [
      { name: "c_int2", typeOid: 21, typeName: "int2", typeMod: -1, isKey: true, pkIndex: 0, notNull: true },
      { name: "c_varchar", typeOid: 1043, typeName: "varchar", typeMod: 127, isKey: false }, // VARCHAR(123)
      { name: "c_varchar_2d", typeOid: 1015, typeName: "varchar", typeMod: 127, dimensions: 2, isKey: false },
      { name: "c_bpchar", typeOid: 1042, typeName: "bpchar", typeMod: 13, isKey: false }, // BPCHAR(9)
      { name: "c_time3", typeOid: 1083, typeName: "time", typeMod: 3, isKey: false },
      { name: "c_timestamptz3", typeOid: 1184, typeName: "timestamptz", typeMod: 3, isKey: false },
      { name: "c_interval_all", typeOid: 1186, typeName: "interval", typeMod: encodeIntervalTypmod(0x7fff, -1), isKey: false },
      { name: "c_interval_ym", typeOid: 1186, typeName: "interval", typeMod: encodeIntervalTypmod((1 << 2) | (1 << 1), -1), isKey: false },
      { name: "c_interval_ds", typeOid: 1186, typeName: "interval", typeMod: encodeIntervalTypmod((1 << 3) | (1 << 10) | (1 << 11) | (1 << 12), -1), isKey: false },
      { name: "c_interval_sec4_arr", typeOid: 1187, typeName: "interval", typeMod: encodeIntervalTypmod(1 << 12, 4), dimensions: 1, isKey: false },
      { name: "c_numeric_10_2", typeOid: 1700, typeName: "numeric", typeMod: encodeNumericTypmod(10, 2), isKey: false },
      { name: "c_bit5", typeOid: 1560, typeName: "bit", typeMod: 5, isKey: false },
      { name: "c_varbit5_arr", typeOid: 1563, typeName: "varbit", typeMod: 5, dimensions: 1, isKey: false },
      { name: "c_custom_domain", typeOid: 99999, typeName: "custom_domain", typeMod: 42, isKey: false, isBuiltinType: false },
    ];

    const rel: RelationInfo = {
      oid: 1,
      schema: "public",
      table: "all_types",
      replicaIdentity: "d",
      columns,
    };

    const schema = buildShapeSchema(rel, null);

    assert.deepEqual(schema.c_int2, { type: "int2", pk_index: 0, not_null: true });
    assert.deepEqual(schema.c_varchar, { type: "varchar", max_length: 123 });
    assert.deepEqual(schema.c_varchar_2d, { type: "varchar", max_length: 123, dims: 2 });
    assert.deepEqual(schema.c_bpchar, { type: "bpchar", length: 9 });
    assert.deepEqual(schema.c_time3, { type: "time", precision: 3 });
    assert.deepEqual(schema.c_timestamptz3, { type: "timestamptz", precision: 3 });
    assert.deepEqual(schema.c_interval_all, { type: "interval" });
    assert.deepEqual(schema.c_interval_ym, { type: "interval", fields: "YEAR TO MONTH" });
    assert.deepEqual(schema.c_interval_ds, { type: "interval", fields: "DAY TO SECOND" });
    assert.deepEqual(schema.c_interval_sec4_arr, {
      type: "interval",
      dims: 1,
      fields: "SECOND",
      precision: 4,
    });
    assert.deepEqual(schema.c_numeric_10_2, { type: "numeric", precision: 10, scale: 2 });
    assert.deepEqual(schema.c_bit5, { type: "bit", length: 5 });
    assert.deepEqual(schema.c_varbit5_arr, { type: "varbit", dims: 1, length: 5 });
    assert.deepEqual(schema.c_custom_domain, { type: "custom_domain", type_mod: 42 });
  });
});
