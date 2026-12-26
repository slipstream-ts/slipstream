/**
 * Live SQL (`/v1/query`) answers are the values Postgres answers (issue #108).
 *
 * Two parts:
 *  - unit checks of the typed value module against answers taken from Postgres 16;
 *  - a comparison with a real Postgres: every case is answered by the live query and by
 *    Postgres itself, first from the initial rows and again after changes that arrive
 *    through replication. A case the engine cannot compute the way Postgres does must be
 *    refused with a 400, never answered differently.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import {
  LiveQueryManager,
  PostgresWireClient,
  SqliteShapeLogStore,
  startServer,
  type RelationInfo,
  type RowData,
  type RunningSlipstreamServer,
  type SnapshotProvider,
} from "../src/index.ts";
import { rowMayContainToastedValues } from "../src/live/live-query-instance.ts";
import { normalizeOutputValue } from "../src/live/row-output.ts";
import { decodeIvmValue, encodeIvmValue } from "../src/live/sqlite-ivm-store.ts";
import { hashLiveRowKeyShort, STATELESS_PLAN_SIGNATURE } from "../src/live/predicate-pushdown.ts";
import * as V from "../src/live/sql-values.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

// ---------------------------------------------------------------------------
// Typed values, without a database
// ---------------------------------------------------------------------------

const N = (s: string) => V.PgNumeric.parse(s)!;
const D = (s: string) => V.castSqlScalar(s, "date");
const TS = (s: string) => V.castSqlScalar(s, "timestamp");
const TZ = (s: string) => V.castSqlScalar(s, "timestamptz");
const IV = (s: string) => V.castSqlScalar(s, "interval");
const F4 = (s: string) => V.castSqlScalar(s, "float4");

/** `<text>:<type>` of a value, or `ERR <message>`. */
function show(f: () => unknown): string {
  try {
    const v = f();
    return v === null ? "NULL" : `${V.sqlValueToText(v, true)}:${V.sqlTypeNameOf(v)}`;
  } catch (err) {
    return `ERR ${(err as Error).message}`;
  }
}

describe("live SQL typed values (answers from Postgres 16)", () => {
  const cases: Array<[string, () => unknown, string]> = [
    // Arithmetic keeps the type Postgres gives the result.
    ["5.0 / 2", () => V.sqlArith("/", N("5.0"), 2), "2.5000000000000000:numeric"],
    ["7 / 2", () => V.sqlArith("/", 7, 2), "3:integer"],
    ["-7 / 2", () => V.sqlArith("/", -7, 2), "-3:integer"],
    ["-7 % 3", () => V.sqlArith("%", -7, 3), "-1:integer"],
    ["2 ^ 10", () => V.sqlArith("^", 2, 10), "1024:double precision"],
    ["2147483647 + 1", () => V.sqlArith("+", 2147483647, 1), "ERR integer out of range"],
    ["int8 * 2", () => V.sqlArith("*", 4611686018427387904n, 2), "ERR bigint out of range"],
    ["7::numeric / 3", () => V.sqlArith("/", N("7"), 3), "2.3333333333333333:numeric"],
    ["0.1 + 0.2", () => V.sqlArith("+", N("0.1"), N("0.2")), "0.3:numeric"],
    ["10::real / 3", () => V.sqlArith("/", F4("10"), 3), "3.3333333333333335:double precision"],
    ["0.1::real + 0.2::real", () => V.sqlArith("+", F4("0.1"), F4("0.2")), "0.3:real"],
    ["mod(7.5, 2)", () => V.sqlArith("%", N("7.5"), 2), "1.5:numeric"],
    ["1::float8 / NaN", () => V.sqlArith("/", new V.SqlFloat(1), new V.SqlFloat(NaN)), "NaN:double precision"],
    ["NaN / 0::float8", () => V.sqlArith("/", new V.SqlFloat(NaN), new V.SqlFloat(0)), "NaN:double precision"],
    ["1::float8 / 0", () => V.sqlArith("/", new V.SqlFloat(1), new V.SqlFloat(0)), "ERR division by zero"],
    ["1e308::float8 * 10", () => V.sqlArith("*", new V.SqlFloat(1e308), new V.SqlFloat(10)), "ERR value out of range: overflow"],
    ["Infinity - Infinity", () => V.sqlArith("-", new V.SqlFloat(Infinity), new V.SqlFloat(Infinity)), "NaN:double precision"],
    // Casts round the way Postgres does.
    ["0.1::real::float8", () => V.castSqlScalar(F4("0.1"), "float8"), "0.10000000149011612:double precision"],
    ["0.1::real::numeric", () => V.castSqlScalar(F4("0.1"), "numeric"), "0.1:numeric"],
    ["16777217::real", () => V.castSqlScalar(16777217, "float4"), "1.6777216e+07:real"],
    ["1.5::int", () => V.castSqlScalar(N("1.5"), "int4"), "2:integer"],
    ["2.5::int", () => V.castSqlScalar(N("2.5"), "int4"), "3:integer"],
    ["-2.5::int", () => V.castSqlScalar(N("-2.5"), "int4"), "-3:integer"],
    ["2.5::float8::int8", () => V.castSqlScalar(new V.SqlFloat(2.5), "int8"), "2:bigint"],
    ["12.7::numeric(10,0)", () => V.castSqlScalar(N("12.7"), "numeric", [10, 0]), "13:numeric"],
    ["123.456::numeric(5,2)", () => V.castSqlScalar(N("123.456"), "numeric", [5, 2]), "123.46:numeric"],
    ["1.005::numeric(10,2)", () => V.castSqlScalar(N("1.005"), "numeric", [10, 2]), "1.01:numeric"],
    ["1e-400::numeric::float8", () => V.castSqlScalar(N("1e-400"), "float8"), `ERR "0.${"0".repeat(75)}..." is out of range for type double precision`],
    ["1e-320::numeric::float8", () => V.castSqlScalar(N("1e-320"), "float8"), "1e-320:double precision"],
    ["0.012::numeric(2,3)", () => V.castSqlScalar(N("0.012"), "numeric", [2, 3]), "0.012:numeric"],
    [
      "0.0995::numeric(2,3)",
      () => V.castSqlScalar(N("0.0995"), "numeric", [2, 3]),
      "ERR numeric field overflow: a field with precision 2, scale 3 must round to an absolute value less than 10^-1",
    ],
    ["true::text", () => V.castSqlScalar(true, "text"), "true:text"],
    ["'abc'::varchar(2)", () => V.castSqlScalar("abc", "varchar", [2]), "ab:text"],
    // Rounding functions.
    ["round(2.567, 1)", () => V.sqlRoundTo("round", N("2.567"), 1), "2.6:numeric"],
    ["round(1234.5678, -2)", () => V.sqlRoundTo("round", N("1234.5678"), -2), "1200:numeric"],
    ["trunc(-2.567, 2)", () => V.sqlRoundTo("trunc", N("-2.567"), 2), "-2.56:numeric"],
    ["round(-2.5)", () => V.sqlRoundingFunction("round", N("-2.5")), "-3:numeric"],
    ["round(2.5::float8)", () => V.sqlRoundingFunction("round", new V.SqlFloat(2.5)), "2:double precision"],
    ["ceil(-2.5)", () => V.sqlRoundingFunction("ceil", N("-2.5")), "-2:numeric"],
    ["floor(-2.5)", () => V.sqlRoundingFunction("floor", N("-2.5")), "-3:numeric"],
    ["abs(-2.50)", () => V.sqlAbs(N("-2.50")), "2.50:numeric"],
    ["sqrt(-1)", () => V.sqlFloatFunction("sqrt", -1), "ERR cannot take square root of a negative number"],
    // Dates, timestamps and intervals.
    ["date + 1", () => V.sqlArith("+", D("2024-01-31"), 1), "2024-02-01:date"],
    ["date - date", () => V.sqlArith("-", D("2024-03-01"), D("2024-01-01")), "60:integer"],
    ["date + 1 month", () => V.sqlArith("+", D("2024-01-31"), IV("1 month")), "2024-02-29 00:00:00:timestamp without time zone"],
    ["timestamp - 1 month", () => V.sqlArith("-", TS("2024-03-31 10:00"), IV("1 month")), "2024-02-29 10:00:00:timestamp without time zone"],
    ["date - timestamp", () => V.sqlArith("-", D("2024-01-02"), TS("2024-01-01 12:00")), "PT12H:interval"],
    ["timestamp - date", () => V.sqlArith("-", TS("2024-01-01"), D("2023-01-01")), "P365D:interval"],
    ["timestamptz - timestamptz", () => V.sqlArith("-", TZ("2024-01-01 01:00:00+00"), TZ("2024-01-01 00:00:00.5+00")), "PT59M59.5S:interval"],
    ["timestamptz with an offset", () => TZ("2024-03-10 14:30:00.5+02"), "2024-03-10 12:30:00.5+00:timestamp with time zone"],
    ["timestamp::date", () => V.castSqlScalar(TS("2024-03-10 14:30:00"), "date"), "2024-03-10:date"],
    ["a BC timestamptz", () => TZ("0044-03-15 10:00:00+00 BC"), "0044-03-15 10:00:00+00 BC:timestamp with time zone"],
    ["interval * 1.5", () => V.sqlArith("*", IV("1 day"), N("1.5")), "P1DT12H:interval"],
    ["interval / 2", () => V.sqlArith("/", IV("1 month"), 2), "P15D:interval"],
    ["interval + interval", () => V.sqlArith("+", IV("1 day"), IV("36 hours")), "P1DT36H:interval"],
    ["extract(second)", () => V.sqlExtract("second", TS("2024-03-10 14:30:30.5"), false), "30.500000:numeric"],
    ["extract(epoch from date)", () => V.sqlExtract("epoch", D("2024-01-01"), false), "1704067200:numeric"],
    ["extract(epoch from timestamptz)", () => V.sqlExtract("epoch", TZ("1999-12-31 23:59:59.999999+00"), false), "946684799.999999:numeric"],
    ["extract(week)", () => V.sqlExtract("week", D("2024-01-01"), false), "1:numeric"],
    ["extract(isoyear)", () => V.sqlExtract("isoyear", D("2021-01-01"), false), "2020:numeric"],
    ["extract(isodow)", () => V.sqlExtract("isodow", D("2024-03-10"), false), "7:numeric"],
    ["extract(doy)", () => V.sqlExtract("doy", D("2024-03-01"), false), "61:numeric"],
    ["extract(century)", () => V.sqlExtract("century", D("2000-12-31"), false), "20:numeric"],
    ["extract(epoch from interval)", () => V.sqlExtract("epoch", IV("1 day 1.5 s"), false), "86401.500000:numeric"],
    ["extract(hour from interval)", () => V.sqlExtract("hour", IV("25 hours"), false), "25:numeric"],
    ["date_part('hour')", () => V.sqlExtract("hour", TS("2024-03-10 14:30:30.5"), true), "14:double precision"],
    ["date_trunc('week')", () => V.sqlDateTrunc("week", TS("2024-01-03 10:00")), "2024-01-01 00:00:00:timestamp without time zone"],
    ["date_trunc('quarter')", () => V.sqlDateTrunc("quarter", TS("2024-05-03")), "2024-04-01 00:00:00:timestamp without time zone"],
    ["date_trunc('month', date)", () => V.sqlDateTrunc("month", D("2024-05-03")), "2024-05-01 00:00:00+00:timestamp with time zone"],
    ["age()", () => V.sqlAge(TS("2024-03-10"), TS("2000-01-01")), "P24Y2M9D:interval"],
  ];
  for (const [label, f, want] of cases) {
    it(label, () => assert.equal(show(f), want));
  }

  it("reads interval input the way Postgres does", () => {
    const inputs: Array<[string, string]> = [
      ["1 year 2 mons 3 days 04:05:06.5", "P1Y2M3DT4H5M6.5S"],
      ["-1 year -2 mons +3 days -04:05:06.5", "P-1Y-2M3DT-4H-5M-6.5S"],
      ["0", "PT0S"],
      ["1.5 hours", "PT1H30M"],
      ["1.5 days", "P1DT12H"],
      ["1.5 months", "P1M15D"],
      ["1.5 years", "P1Y6M"],
      ["-00:00:00.5", "PT-0.5S"],
      ["1 week", "P7D"],
      ["25 hours", "PT25H"],
      ["P1Y2M3DT4H5M6.5S", "P1Y2M3DT4H5M6.5S"],
      ["3 days ago", "P-3D"],
    ];
    for (const [input, output] of inputs) assert.equal(show(() => IV(input)), `${output}:interval`, input);
  });

  it("casts a jsonb value to a number or a boolean by its JSON kind", () => {
    // Answers measured on Postgres 16 and 17; "ERR: ..." is the error Postgres raises.
    const cast = (text: string, type: string, typmods: number[] = []): string => {
      try {
        const out = V.castJsonbValue(V.castSqlScalar(text, "jsonb"), type, typmods, false, false);
        return out === null ? "NULL" : V.sqlValueToText(out, true);
      } catch (err) {
        return `ERR: ${(err as Error).message}`;
      }
    };
    const cases: Array<[text: string, type: string, want: string]> = [
      ["2.5", "int4", "3"], ["3.5", "int4", "4"], ["-2.5", "int2", "-3"], ["0.5", "int8", "1"], ["-0.5", "int4", "-1"],
      ["1.5", "int4", "2"], ["1e2", "int4", "100"], ["2.4999999999999999", "int4", "2"],
      ["9007199254740993", "int8", "9007199254740993"], ["2.5", "numeric", "2.5"], ["2.5", "float8", "2.5"],
      ["0.1", "float4", "0.1"], ["true", "bool", "true"], ["false", "boolean", "false"],
      ["12345678901234567890.5", "int8", "ERR: bigint out of range"],
      ['"2"', "int4", "ERR: cannot cast jsonb string to type integer"],
      ["true", "int4", "ERR: cannot cast jsonb boolean to type integer"],
      ["1", "bool", "ERR: cannot cast jsonb numeric to type boolean"],
      ['"t"', "bool", "ERR: cannot cast jsonb string to type boolean"],
      ["[1]", "int8", "ERR: cannot cast jsonb array to type bigint"],
      ['{"a": 1}', "float8", "ERR: cannot cast jsonb object to type double precision"],
      ['"2.5"', "numeric", "ERR: cannot cast jsonb string to type numeric"],
      ["1", "date", "ERR: cannot cast type jsonb to date"],
    ];
    for (const [text, type, want] of cases) assert.equal(cast(text, type), want, `${text}::jsonb::${type}`);
    assert.equal(cast("2.5", "numeric", [3, 0]), "3");
    // A JSON null is NULL, as Postgres 17 gives it (16 raises an error).
    assert.equal(cast("null", "int4"), "NULL");
    assert.throws(() => V.castJsonbValue(1, "int4", [], true, false), /cannot cast type jsonb to int4\[\]/);
    assert.throws(() => V.castJsonbValue(1, "int4", [], false, true), /cannot cast type json to integer/);
  });

  it("rounds what is below a microsecond in interval and timestamp constants as Postgres does", () => {
    // Answers measured on Postgres 16 (IntervalStyle iso_8601). A clock time rounds a half to
    // the even side, a field with a unit keeps a half down, and an ISO 8601 field takes its
    // fraction from the double of the whole number.
    const intervals: Array<[text: string, want: string]> = [
      ["-00:00:00.0000005", "PT0S"], ["00:00:00.0000015", "PT0.000002S"], ["00:00:00.0000025", "PT0.000002S"],
      ["00:00:59.9999995", "PT1M"], ["0.0000005 seconds", "PT0S"], ["0.0000015 seconds", "PT0.000001S"],
      ["-0.0000015 seconds", "PT-0.000001S"], ["0.0000025", "PT0.000002S"], ["0.9999995 seconds", "PT0.999999S"],
      ["PT40.0000015S", "PT40.000002S"], ["PT0.0000005S", "PT0S"], ["0.5 us", "PT0S"], ["1.5 us", "PT0.000001S"],
      ["0.0015 ms", "PT0.000001S"], ["1.0000035 hours", "PT1H0.0126S"], ["0.00006103515625 days", "PT5.273437S"],
      ["-0.00006103515625 days", "PT-5.273437S"], ["1234567.3 days", "P1234567DT7H12M"], ["1.5 weeks", "P10DT12H"],
      ["0.00006103515625 months", "PT2M38.203125S"], ["1.55 years", "P1Y7M"],
      ["1 day 02:03:04.0000005", "P1DT2H3M4S"], ["3.0000005 seconds ago", "PT-3S"],
    ];
    for (const [text, want] of intervals) assert.equal(V.parseIntervalInput(text).toString(), want, text);
    const timestamps: Array<[text: string, want: bigint]> = [
      ["2000-01-01 00:00:00.0000005", 946684800000000n], ["2000-01-01 00:00:00.0000015", 946684800000002n],
      ["2000-01-01 00:00:00.0000025", 946684800000002n], ["2000-01-01 23:59:59.9999995", 946771200000000n],
      ["1999-12-31 12:00:00.1234565", 946641600123456n], ["2000-01-01 00:00:00.00000149", 946684800000001n],
    ];
    for (const [text, want] of timestamps) assert.equal(V.parseTemporalInput(text, "timestamp").micros, want, text);
  });

  it("reads time, bytea and array constants the way Postgres does, or refuses them", () => {
    // Answers measured on Postgres 16 (TimeZone UTC). "ERR" is an input Postgres rejects.
    const read = (text: string, type: string): string => {
      try {
        return JSON.stringify(V.readConstantInput(text, type), (_key, v) =>
          v !== null && typeof v === "object" && !Array.isArray(v) ? V.sqlValueToText(v, true) : v
        );
      } catch {
        return "ERR";
      }
    };
    const cases: Array<[type: string, text: string, want: string]> = [
      ["uuid", "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", '"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"'],
      ["uuid", "{a0eebc999c0b4ef8bb6d6bb9bd380a11}", '"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"'],
      ["uuid", " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "ERR"],
      ["bit", "1010", '"1010"'],
      ["bit", "b1010", '"1010"'],
      ["varbit", "B", '""'],
      ["varbit", "X1f", '"00011111"'],
      ["varbit", "x", '""'],
      ["varbit", "", '""'],
      ["bit", " 1010", "ERR"],
      ["bit", "12", "ERR"],
      ["varbit", "xg", "ERR"],
      ["varbit[]", "{101,b11,X3}", '["101","11","0011"]'],
      ["time", "16:05", '"16:05:00"'],
      ["time", "04:05 PM", '"16:05:00"'],
      ["time", "12:00 am", '"00:00:00"'],
      ["time", "160500.25", '"16:05:00.25"'],
      ["time", "T1605", '"16:05:00"'],
      ["time", "16:05:60", '"16:06:00"'],
      ["time", "24:00", '"24:00:00"'],
      ["time", "16:05+02", '"16:05:00"'],
      ["time", " 16:5 ", '"16:05:00"'],
      ["time", "24:00:01", "ERR"],
      ["time", "16:05 PM", "ERR"],
      ["time", "16", "ERR"],
      ["time", "16:05+16", "ERR"],
      ["time", "noon", "ERR"],
      ["timetz", "16:05", '"16:05:00+00"'],
      ["timetz", "16:05+0230", '"16:05:00+02:30"'],
      ["timetz", "16:05 -8", '"16:05:00-08"'],
      ["timetz", "16:05 z", '"16:05:00+00"'],
      ["timetz", "16:05-00", '"16:05:00+00"'],
      ["timetz", "16:05+02:30:15", '"16:05:00+02:30:15"'],
      ["bytea", "A", '"\\\\x41"'],
      ["bytea", "\\x 41 4a", '"\\\\x414a"'],
      ["bytea", "a\\\\\\101", '"\\\\x615c41"'],
      ["bytea", "é", '"\\\\xc3a9"'],
      ["bytea", "\\x4", "ERR"],
      ["bytea", "\\400", "ERR"],
      ["bytea", "a\\b", "ERR"],
      ["text[]", '{ a , "b c" , NULL, "NULL", d\\,e }', '["a","b c",null,"NULL","d,e"]'],
      ["text[]", "{}", "[]"],
      ["text[]", "{{a,b},{c,d}}", '[["a","b"],["c","d"]]'],
      ["text[]", "{a,}", "ERR"],
      ["text[]", "{a}x", "ERR"],
      ["text[]", "{{a},{b,c}}", "ERR"],
      ["text[]", "a", "ERR"],
      ["int4[]", "{ 1, 02 ,-3}", "[1,2,-3]"],
      ["int4[]", "{1,x}", "ERR"],
      ["numeric[]", "{1.50, 2}", '["1.50","2"]'],
      ["uuid[]", "{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}", '["a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"]'],
      ["time[]", '{4:05 pm,"00:30"}', '["16:05:00","00:30:00"]'],
    ];
    for (const [type, text, want] of cases) assert.equal(read(text, type), want, `${type} ${JSON.stringify(text)}`);
    // Forms Postgres reads by rules the engine does not follow are refused, not guessed.
    for (const text of ["16:05+023", "4:05 PM-8", "1605-03:30", "16:05:00.1234567", "4:05 PMZ"]) {
      assert.throws(() => V.readConstantInput(text, "time"), /live queries do not read/, text);
    }
    assert.throws(() => V.readConstantInput("[0:1]={1,2}", "int4[]"), /explicit bounds/);
    assert.equal(V.constantInputTypeName("time without time zone"), "time");
    assert.equal(V.constantInputTypeName("UUID[]"), "uuid[]");
    assert.equal(V.constantInputTypeName("int4"), undefined);
    assert.equal(V.constantInputTypeName("inet[]"), undefined);
  });

  it("sum and avg stay exact, also after a row is taken out again", () => {
    const ints = V.newSumState();
    for (const v of [1, 2, 3]) V.sumStateAdd(ints, "sum", v, 1);
    assert.equal(show(() => V.sumStateSum(ints)), "6:bigint");
    assert.equal(show(() => V.sumStateAvg(ints)), "2.0000000000000000:numeric");

    const decimals = V.newSumState();
    for (const v of ["0.1", "0.2", "2.25"]) V.sumStateAdd(decimals, "sum", N(v), 1);
    assert.equal(show(() => V.sumStateSum(decimals)), "2.55:numeric");
    V.sumStateAdd(decimals, "sum", N("2.25"), -1);
    assert.equal(show(() => V.sumStateSum(decimals)), "0.3:numeric");

    // avg(real) adds its inputs as double precision; sum(real) stays real.
    const reals = V.newSumState();
    for (const v of ["0.1", "2.5"]) V.sumStateAdd(reals, "avg", F4(v), 1);
    assert.equal(show(() => V.sumStateAvg(reals)), "1.300000000745058:double precision");
    assert.equal(show(() => V.sumStateSum(reals)), "2.6:real");

    // A float sum keeps no rounding error behind when a large value is taken out again.
    const floats = V.newSumState();
    for (const v of [0.1, 2.3e19, 3]) V.sumStateAdd(floats, "sum", new V.SqlFloat(v), 1);
    V.sumStateAdd(floats, "sum", new V.SqlFloat(2.3e19), -1);
    assert.equal(show(() => V.sumStateSum(floats)), "3.1:double precision");
    assert.equal(show(() => V.sumStateAvg(floats)), "1.55:double precision");

    const intervals = V.newSumState();
    for (const v of ["1 day 02:00:00", "1 mon", "-3 days"]) V.sumStateAdd(intervals, "sum", IV(v), 1);
    assert.equal(show(() => V.sumStateSum(intervals)), "P1M-2DT2H:interval");
    assert.equal(show(() => V.sumStateAvg(intervals)), "P10DT-15H-20M:interval");
  });

  it("equal numbers of different types share one key, as they do in GROUP BY and joins", () => {
    const one = [N("1.0"), 1, 1n, new V.SqlFloat(1)].map((v) => V.numberKeyText(v));
    assert.deepEqual(new Set(one).size, 1);
    assert.notEqual(V.numberKeyText(N("1.0000000000000000001")), one[0]);
  });

  it("JSON output never loses digits", () => {
    assert.deepEqual(
      [N("1.50"), N("12345678901234567890.123"), new V.SqlFloat(0.1, true), 5n, 2n ** 62n, new V.SqlFloat(NaN)].map(
        (v) => V.sqlValueToJson(v)
      ),
      [1.5, "12345678901234567890.123", 0.1, 5, "4611686018427387904", "NaN"]
    );
  });

  it("a value inside a JSON document is written as jsonb writes it", () => {
    const doc = {
      n: N("1.50"),
      big: 2n ** 62n,
      f: new V.SqlFloat(1e21),
      nan: new V.SqlFloat(NaN),
      ts: TS("2024-03-10 14:30:00.5"),
      tz: TZ("2024-03-10 01:30:00-05"),
      d: D("2024-01-31"),
      iv: IV("1 day 2 hours"),
      list: [N("0.10"), null, true, "x"],
    };
    const inDocument = V.sqlValueToJsonDocument(Object.values(doc)) as unknown[];
    assert.equal(
      V.jsonElementText(Object.fromEntries(Object.keys(doc).map((k, i) => [k, inDocument[i]]))),
      // Members in jsonb's order (a shorter name first), whatever order the value holds them in.
      '{"d": "2024-01-31", "f": 1000000000000000000000, "n": 1.50, "iv": "P1DT2H", ' +
        '"ts": "2024-03-10T14:30:00.5", "tz": "2024-03-10T06:30:00+00:00", "big": 4611686018427387904, ' +
        '"nan": "NaN", "list": [0.10, null, true, "x"]}'
    );
    // What ->> gives for one element: the digits, not a quoted or internal form.
    assert.deepEqual(
      [N("1.50"), 2n ** 62n, new V.SqlFloat(1e21), true, "x"].map((v) => V.jsonElementText(V.sqlValueToJsonDocument(v))),
      ["1.50", "4611686018427387904", "1000000000000000000000", "true", "x"]
    );
  });

  it("a jsonb object prints its members in jsonb's order, stored and read back or not", () => {
    // Postgres: SELECT '{"bb":1,"a":2,"c":3,"é":4,"zz":5,"":6,"Z":7}'::jsonb::text
    const expected = '{"": 6, "Z": 7, "a": 2, "c": 3, "bb": 1, "zz": 5, "é": 4}';
    const doc = V.parseJsonDocument('{"bb":1,"a":2,"c":3,"é":4,"zz":5,"":6,"Z":7}', true);
    assert.equal(V.jsonbText(doc), expected);
    const stored = decodeIvmValue<unknown[]>(encodeIvmValue([new V.SqlFloat(1.5), doc]));
    assert.equal(V.jsonbText(stored[1]), expected);
    assert.equal(V.jsonbText([{ bb: { y: 1, x: 2, ww: 3 }, a: 1 }]), '[{"a": 1, "bb": {"x": 2, "y": 1, "ww": 3}}]');
    // A name of more bytes sorts after a shorter one, and names of one length by their bytes.
    assert.ok(V.compareJsonbKeys("é", "zz") > 0);
    assert.ok(V.compareJsonbKeys("😀", "\uffff") > 0);
  });

  it("a JSON member named __proto__ stays in a stored row and in the output", () => {
    const text = '{"b": [{"__proto__": 2}], "$ivm": "n", "__proto__": {"x": 1.50}}';
    const doc = V.parseJsonDocument(text, true);
    // Beside a float the row is stored in the tagged form, which rebuilds every object.
    const stored = decodeIvmValue<unknown[]>(encodeIvmValue([1, new V.SqlFloat(1.5), doc]));
    assert.equal(V.jsonElementText(stored[2]), text);
    assert.equal(Object.getPrototypeOf(stored[2]), Object.prototype);
    // The exact 1.50 makes the output rebuild the document too.
    const out = normalizeOutputValue(doc) as Record<string, unknown>;
    assert.deepEqual(Object.keys(out).sort(), ["$ivm", "__proto__", "b"]);
    assert.deepEqual(JSON.parse(JSON.stringify(out)), JSON.parse(text));
  });

  it("a number in a JSON document keeps the digits and the scale Postgres prints", () => {
    const leaf = (text: string, rowValue = true) => {
      const v = (V.parseJsonDocument(`[${text}]`, rowValue) as unknown[])[0];
      return `${typeof v === "number" ? "double" : "numeric"}:${V.jsonElementText(v)}`;
    };
    assert.deepEqual(
      ["1.5", "1.50", "150e-1", "1e2", "1e-7", "1.0e-3", "-0", "-0.0", "100.0", "0.10", "9007199254740993", "1e400"].map((t) => leaf(t)),
      [
        "double:1.5", "numeric:1.50", "numeric:15.0", "double:100", "double:0.0000001", "numeric:0.0010", "double:0",
        "numeric:0.0", "numeric:100.0", "numeric:0.10", "numeric:9007199254740993", `numeric:1${"0".repeat(400)}`,
      ]
    );
    // A value of a row has the limits of numeric; a constant of the query the engine's own.
    assert.equal(leaf("1e1001").length, "numeric:".length + 1002);
    assert.equal(leaf("1e-1001").length, "numeric:0.".length + 1001);
    assert.throws(() => leaf("1e1001", false), SyntaxError);
    assert.throws(() => leaf("1e200000"), SyntaxError);
    assert.throws(() => leaf("1e-20000"), SyntaxError);
    // A string is not searched for numbers, and the text of a document that cannot be read is told
    // apart from a JSON string.
    assert.deepEqual(V.parseJsonDocument('{"s":"v1.0 2e5","n":2}', true), { s: "v1.0 2e5", n: 2 });
    assert.deepEqual(
      ['{"large":1e200000,"small":3}', "[1e-20000]", '{"a":1e1001}', "abc 1e200000", '{"a":1.50}', '"x"', ""].map(
        V.isUnreadableJsonText
      ),
      [true, true, false, false, false, false, false]
    );
  });

  it("a date keeps the checks of the time and zone written after it", () => {
    for (const ok of ["2024-01-01 24:00:00", "2024-01-01 12:00:60", "2024-01-01 12:00:00+15:59", "2024-01-01T12:00:00Z"]) {
      assert.equal(show(() => D(ok)), "2024-01-01:date", ok);
    }
    for (const bad of [
      "2024-01-01 25:00:00", "2024-01-01 12:61:00", "2024-01-01 24:00:01", "2024-01-01 12:00:61",
      "2024-01-01 24:00:00.1", "2024-01-01 12:00:00+25", "2024-01-01 12:00:00+16", "2024-01-01 12:00:00+15:60",
    ]) {
      assert.match(show(() => D(bad)), /^ERR /, bad);
    }
    // Second 60 is the next minute, and nothing goes past 24:00:00.
    assert.equal(show(() => TS("2024-01-01 12:00:60")), "2024-01-01 12:01:00:timestamp without time zone");
    assert.equal(show(() => TS("2024-01-01 23:59:60")), "2024-01-02 00:00:00:timestamp without time zone");
    assert.match(show(() => TS("2024-01-01 23:59:60.5")), /^ERR /);
    assert.match(show(() => TS("2024-01-01 12:00:00+16")), /^ERR /);
    assert.equal(show(() => TS("2024-01-01 12:00:00+05")), "2024-01-01 12:00:00:timestamp without time zone");
  });

  it("a number in a JSON document keeps every digit and compares as a numeric", () => {
    const wide = V.parseJsonDocument('{"a": 9007199254740993, "b": [0.1000000000000000055, 1e400], "c": 1.5, "d": "9007199254740993"}') as {
      a: unknown; b: unknown[]; c: unknown; d: unknown;
    };
    assert.equal(show(() => wide.a), "9007199254740993:numeric");
    assert.equal(show(() => wide.b[0]), "0.1000000000000000055:numeric");
    assert.equal(V.jsonElementText(wide.b[1]).length, 401);
    assert.equal(wide.c, 1.5);
    assert.equal(wide.d, "9007199254740993");
    // Short numbers stay plain numbers while a double prints the digits jsonb prints.
    assert.deepEqual(V.parseJsonDocument("[1, -2.5, 1e2, 123456789012345, 0.000001]"), [1, -2.5, 100, 123456789012345, 0.000001]);
    assert.throws(() => V.parseJsonDocument("{oops"), SyntaxError);
    // 2^53 + 1 is not 2^53, also next to the double of a shorter number.
    assert.notEqual(V.compareSqlNumbers(9007199254740993n, wide.a as never), 1);
    assert.equal(V.compareSqlNumbers(9007199254740993n, V.parseJsonDocument("9007199254740992") as never), 1);
    assert.equal(V.compareSqlNumbers(N("0.1000000000000000055"), 0.1), 1);
    assert.equal(V.compareSqlNumbers(0.1, N("0.10")), 0);
    assert.equal(V.compareSqlNumbers(1e20, 10n ** 20n + 1n), -1);
    // A float goes into a document as the decimal its text spells.
    assert.equal(V.sqlValueToJsonDocument(new V.SqlFloat(0.1, true)), 0.1);
    assert.equal(V.compareSqlNumbers(V.sqlValueToJsonDocument(new V.SqlFloat(0.1)) as never, N("0.1000000000000000055")), -1);
  });

  it("typed values of fixed width do not make a row count as possibly TOASTed", () => {
    const compact = {
      id: 1, f: new V.SqlFloat(0.5), r: F4("0.1"), d: D("2024-01-31"), ts: TS("2024-03-10 14:30:00"),
      tz: TZ("2024-03-10 01:30:00-05"), iv: IV("1 day"), a: N("12345678901.12345678"), big: 2n ** 62n, flag: true, n: null,
    };
    assert.equal(rowMayContainToastedValues(compact), false);
    // A numeric is a varlena: a long one can be stored out of line, like a long text.
    assert.equal(rowMayContainToastedValues({ ...compact, a: N("1".repeat(120)) }), true);
    assert.equal(rowMayContainToastedValues({ ...compact, s: "x".repeat(96) }), true);
    assert.equal(rowMayContainToastedValues({ ...compact, j: { k: 1 } }), true);
  });
});

describe("rows a simple live query stored before typed row keys", () => {
  const itemsRel: RelationInfo = {
    oid: 9701,
    schema: "public",
    table: "items",
    replicaIdentity: "d",
    columns: [
      { name: "id", typeOid: 1700, typeName: "numeric", typeMod: -1, isKey: true },
      { name: "label", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
    ],
  };

  it("are matched again after an upgrade, so that a later DELETE removes them", async () => {
    const dbPath = path.join(fs.mkdtempSync(path.join(os.tmpdir(), "electric-ts-stateless-keys-")), "shapes.db");
    const rows: RowData[] = [
      { id: "1000000000000000000000", label: "big" },
      { id: "0.5", label: "half" },
    ];
    let snaps = 0;
    const snapshotProvider: SnapshotProvider = {
      async getRelationInfo(_s, t) {
        return t === "items" ? itemsRel : null;
      },
      async queryTableSnapshot() {
        snaps++;
        return { relation: itemsRel, lsn: 20n, rows };
      },
    };
    const sql = "SELECT id, label FROM items";

    const store1 = new SqliteShapeLogStore(dbPath);
    const manager1 = new LiveQueryManager({ store: store1, snapshotProvider });
    let handle = "";
    // The key the previous build gave the first row: its primary key was a double there.
    const oldKey = `live/g/${hashLiveRowKeyShort("D:1e+21")}`;
    try {
      const { instance } = await manager1.getOrCreateQuery({ sql });
      handle = instance.handle;
      assert.equal(instance.getExecutionMode(), "stateless");
      const stored = manager1.getIvmStore().getQueryState(handle)!;
      assert.equal(stored.planSignature, STATELESS_PLAN_SIGNATURE);

      const keys = [...store1.getAllRowStates(handle).keys()];
      assert.equal(keys.length, 2);
      assert.ok(!keys.includes(oldKey));
      const bigKey = keys.find((k) => store1.getRowState(handle, k)!.label === "big")!;
      // Put the store in the state the previous build left: the row under its old key, and
      // query state without a version.
      store1.appendBatch(
        handle,
        [],
        [
          { kind: "delete", key: bigKey },
          { kind: "upsert", key: oldKey, row: store1.getRowState(handle, bigKey)! },
        ],
        store1.getShapeMeta(handle)!.latestOffset
      );
      manager1.getIvmStore().saveQueryState({
        handle: stored.handle,
        queryKey: stored.queryKey,
        executionMode: stored.executionMode,
        lastAppliedLsn: stored.lastAppliedLsn,
        fences: stored.fences,
      });
    } finally {
      manager1.close();
      store1.close();
    }

    const snapsBeforeBoot = snaps;
    const store2 = new SqliteShapeLogStore(dbPath);
    const manager2 = new LiveQueryManager({ store: store2, snapshotProvider });
    try {
      await manager2.ensureRehydrated();
      // State of another version is compared with a fresh snapshot instead of being trusted.
      assert.equal(snaps, snapsBeforeBoot + 1);
      assert.equal(manager2.getIvmStore().getQueryState(handle)?.planSignature, STATELESS_PLAN_SIGNATURE);
      const keys = [...store2.getAllRowStates(handle).keys()];
      assert.equal(keys.length, 2);
      assert.ok(!keys.includes(oldKey));

      await manager2.applyTransaction({
        xid: 25,
        lsn: 25n,
        commitTimestampUs: 1000n,
        changes: [{ kind: "delete", relation: itemsRel, oldRow: null, keyRow: { id: "1000000000000000000000" } }],
      });
      assert.deepEqual(
        [...store2.getAllRowStates(handle).values()].map((r) => r.label),
        ["half"]
      );
    } finally {
      manager2.close();
      store2.close();
    }
  });
});

// ---------------------------------------------------------------------------
// The same questions asked of a live query and of Postgres
// ---------------------------------------------------------------------------

const pgAvailable = await probeLivePostgres();

/** The exact value of a number written as text (plain or with an exponent), or null. */
function decimal(text: string): string | null {
  const m = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(text.trim());
  if (!m) return null;
  let int = m[2]!;
  let frac = m[3] ?? "";
  const exp = Number(m[4] ?? 0);
  if (exp > 0) {
    frac = frac.padEnd(exp, "0");
    int += frac.slice(0, exp);
    frac = frac.slice(exp);
  } else if (exp < 0) {
    int = int.padStart(-exp + 1, "0");
    frac = int.slice(int.length + exp) + frac;
    int = int.slice(0, int.length + exp);
  }
  int = int.replace(/^0+(?=\d)/, "");
  frac = frac.replace(/0+$/, "");
  const zero = /^0*$/.test(int) && frac === "";
  return (zero ? "" : m[1]) + int + (frac ? `.${frac}` : "");
}

/**
 * One form for a value from either side. A number may arrive as a JSON number or, when a
 * double could not hold its digits, as text: both are compared by their exact decimal value.
 */
function canonical(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean") return value ? "t" : "f";
  if (typeof value === "object") return JSON.stringify(value);
  const text = String(value);
  // Postgres writes a boolean as t or f.
  if (text === "true" || text === "t") return "t";
  if (text === "false" || text === "f") return "f";
  const exact = decimal(text);
  return exact === null ? `s:${text}` : `n:${exact}`;
}

function canonicalRow(row: Record<string, unknown>): string {
  return Object.keys(row)
    .sort()
    .map((k) => `${k}=${canonical(row[k])}`)
    .join("|");
}

interface LiveAnswer {
  status: number;
  body: string;
  handle: string;
  offset: string;
  rows: Map<string, Record<string, unknown>>;
}

async function pull(baseUrl: string, sql: string, answer: LiveAnswer, bindings?: string[]): Promise<void> {
  for (let i = 0; i < 50; i++) {
    const params = new URLSearchParams({ sql, offset: answer.offset });
    if (bindings) params.set("params", JSON.stringify(bindings));
    if (answer.handle) params.set("handle", answer.handle);
    const res = await fetch(`${baseUrl}/v1/query?${params}`);
    answer.status = res.status;
    answer.body = await res.text();
    if (res.status !== 200) return;
    answer.handle = res.headers.get("electric-handle") ?? answer.handle;
    answer.offset = res.headers.get("electric-offset") ?? answer.offset;
    for (const message of JSON.parse(answer.body) as Array<{
      key?: string;
      value?: Record<string, unknown>;
      headers?: { operation?: string };
    }>) {
      const operation = message.headers?.operation;
      if (!operation || message.key === undefined) continue;
      if (operation === "delete") answer.rows.delete(message.key);
      else answer.rows.set(message.key, { ...(answer.rows.get(message.key) ?? {}), ...message.value });
    }
    if (res.headers.has("electric-up-to-date")) return;
  }
}

const sorted = (rows: string[]) => [...rows].sort();

interface Suite {
  /** `CREATE DATABASE` options after `TEMPLATE template0`. */
  databaseOptions: string;
  /** Every case must be answered exactly as Postgres answers it. */
  answered: string[];
  /** Every case must get a 400 whose message matches. */
  refused: Array<[sql: string, message: RegExp]>;
}

const CREATE_TABLE = `
  CREATE TABLE t (
    id int PRIMARY KEY,
    a numeric, p numeric, i int, j int, big bigint, f float8, r real,
    s text, c text COLLATE "C", d date, ts timestamp, tz timestamptz, iv interval, flag bool, n int,
    g float8
  );
  CREATE TABLE k (
    id int PRIMARY KEY,
    u uuid, tm time, tmz timetz, by bytea, ta text[], ia int[], ua uuid[], na numeric[],
    bt bit(4), vb varbit, js json, jb jsonb, jx json
  )`;
const INITIAL_ROWS = `
  INSERT INTO t VALUES
    (1, 0.1,   12345678901.12345678,    7,     2, 9007199254740993,     0.5,   0.1,  'apple',      'apple',      '2024-01-31', '2024-03-10 14:30:00',      '2024-03-10 01:30:00-05',        '1 day 02:00:00',   true,  NULL, NULL),
    (2, 1.005, 99999999999999999999.99, -7,    2, 4611686018427387903,  2.5,   2.5,  'Banana',     'Banana',     '2024-02-29', '2024-02-29 23:59:59.5',    '2024-11-03 01:30:00-04',        '1 mon',            false, 5, 0.1),
    (3, 2.675, 0.000000000000000001,    30000, 1, -4611686018427387904, -2.5,  -1.5, 'cherry pie', 'cherry pie', '2023-12-31', '1999-12-31 23:59:59.999999', '1999-12-31 23:59:59.999999+00', '-3 days',          NULL,  0, 9007199254740992),
    (4, -2.5,  123456789012345678,      0,     3, 1,                    0.25,  3.25, '',           '',           '2024-03-31', '2024-03-31 10:00:00',      '2024-06-15 12:00:00+00',        '36:00:00',         true,  -3, NULL),
    (5, 3.50,  -0.00000001,             1,     3, 2,                    1e300, 1e10, '日本 go',     '日本 go',     '0001-01-01', '2024-01-01 00:00:00',      '2038-01-19 03:14:08+00',        '1 year 2 mons',    false, 10, -2.5),
    (6, NULL,  NULL,                    NULL,  1, NULL,                 NULL,  NULL, NULL,         NULL,         NULL,         NULL,                       NULL,                            NULL,               NULL,  NULL, NULL);
  INSERT INTO k VALUES
    (1, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '16:05',      '16:05+00',    'A',      '{a,b}',        '{1,2}', '{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}', '{1.50}'),
    (2, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '00:30:00.5', '00:30+02',    '\\x4142', '{c}',          '{3}',   '{}',                                     '{2}'),
    (3, 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '24:00',      '23:59:59-08', '',       '{"a b",NULL}', '{}',    NULL,                                     NULL),
    (4, NULL,                                   NULL,         NULL,          NULL,     NULL,           NULL,    NULL,                                     NULL);
  UPDATE k SET bt = B'1010', vb = B'101' WHERE id = 1;
  UPDATE k SET bt = B'0000', vb = B'' WHERE id = 2;
  UPDATE k SET bt = B'1111', vb = B'1010' WHERE id = 3;
  UPDATE k SET js = '{"large":1e1001,"small":1,"u":1.50}',
    jb = '{"large":1e1001,"small":1,"u":1.50,"f":[10.00,2.5e3,-0.0],"k":150e-1,"s":"v1.0"}' WHERE id = 1;
  UPDATE k SET js = '{"small":2,"t":1e-1001,"u":1.5}', jb = '[1e400, 2.0]' WHERE id = 2;
  UPDATE k SET js = '7.0', jb = '7.0', jx = '{"large":1e200000,"small":3}' WHERE id = 3`;
const CHANGES = `
  BEGIN;
  INSERT INTO t VALUES
    (7, 0.005, 12345678901.12345679, 100, 2, 3, 123456.75, 0.75, 'apple ', 'apple ', '2024-12-25', '2024-12-25 08:00:00', '2024-01-01 00:00:00+00', '00:00:00.5', true, 1, 0.2),
    (8, 1e-20, 1e25,                 -1,  7, -9007199254740993, -0.125, 16777216, 'Zebra', 'Zebra', '2025-01-01', '2025-01-01 00:00:00.000001', '2025-01-01 00:00:00+09', '-1 mon +1 day', false, 2, 1e300);
  UPDATE t SET a = 0.2, i = 8, f = 0.75, d = '2024-02-28', iv = '2 days', c = 'apricot' WHERE id = 1;
  UPDATE t SET p = -1.50, big = 9007199254740992, ts = '2024-03-01 00:00:00', n = NULL WHERE id = 2;
  DELETE FROM t WHERE id = 4;
  -- The same values written another way: they compare equal and print differently.
  UPDATE t SET iv = '-72:00:00', a = 2.6750 WHERE id = 3;
  UPDATE k SET u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', tm = '4:05 PM', tmz = '18:05+02', by = '\\x41', ta = '{ a, "b" }',
    ia = '{1,2}', ua = '{A0EEBC999C0B4EF8BB6D6BB9BD380A11}', na = '{1.5}' WHERE id = 2;
  INSERT INTO k VALUES (5, 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '00:30', '00:30+02', '\\x4142', '{c,d}', '{3}', '{}', '{2}', B'1010', B'11111111101');
  UPDATE k SET bt = B'0101', vb = B'1010' WHERE id = 1;
  UPDATE k SET tm = '23:59:59.999999', bt = B'1010', vb = B'101' WHERE id = 4;
  -- The same numbers written with another scale: equal as jsonb, printed differently.
  UPDATE k SET js = '{"small":1,"u":1.500}', jb = '{"small":1,"u":1.5,"f":[10.0]}' WHERE id = 1;
  UPDATE k SET js = '{"small":4,"u":0.10}', jb = '{"small":4,"u":1.50,"large":1e-1001}', jx = '[1e-200000]' WHERE id = 4;
  UPDATE k SET js = '9.90', jb = '9.90' WHERE id = 5;
  DELETE FROM k WHERE id = 3;
  COMMIT;`;

const value = (expr: string) => `SELECT id, ${expr} AS v FROM t`;
const filter = (cond: string) => `SELECT id FROM t WHERE ${cond}`;
const grouped = (expr: string) => `SELECT j, ${expr} AS v FROM t GROUP BY j`;
const top = (order: string) => `SELECT id FROM t ORDER BY ${order}`;
const kFilter = (cond: string) => `SELECT id FROM k WHERE ${cond}`;
const kValue = (expr: string) => `SELECT id, ${expr} AS v FROM k`;

const UPPER_UUID = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11";

/**
 * A quoted constant beside a uuid, time, timetz, bytea or array expression is a value of that
 * type, however it is written: Postgres reads it with the type's input function, and the
 * engine holds the text Postgres prints.
 */
const CONSTANT_FORM_CASES: string[] = [
  ...[
    `u = '${UPPER_UUID}'`, `u <> '{${UPPER_UUID}}'`, "u = 'a0eebc999c0b4ef8bb6d6bb9bd380a11'", `u IN ('${UPPER_UUID}', 'C0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11')`,
    `u = ANY ('{${UPPER_UUID}}')`, `u <> ALL ('{${UPPER_UUID},b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}')`, `'${UPPER_UUID}' = ANY (ua)`,
    `ua = '{ ${UPPER_UUID} }'`, `ua @> '{${UPPER_UUID}}'`, `ua[1] = '${UPPER_UUID}'`, `u IS NOT DISTINCT FROM '${UPPER_UUID}'`,
    `u IS DISTINCT FROM '${UPPER_UUID}'`, `u = '${UPPER_UUID}'::uuid`, `u > 'B0000000-0000-0000-0000-000000000000'`,
    `u BETWEEN '${UPPER_UUID}' AND 'B0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'`, `(u, id) IN (('${UPPER_UUID}', 1), ('${UPPER_UUID}', 2))`,
    `'${UPPER_UUID}' IN (SELECT u FROM k k2 WHERE k2.id = k.id)`, `id > 1 AND u = '${UPPER_UUID}'`,
    // Times of day.
    "tm = '16:05'", "tm = '04:05 PM'", "tm = '160500'", "tm = 'T1605'", "tm < '4:05 pm'", "tm BETWEEN '00:00' AND '0100'",
    "tm = '16:05'::time", "tm = time '24:00'", "tm >= '00:30:00.5'", "tm = '16:05:00+02'", "tm = ' 16:5 '", "tm IN ('16:05:00.000', '0:30')",
    "tm <> '16:05:60'", "tm = '16:04:60'",
    "tmz = '16:05'", "tmz = '16:05+00'", "tmz = '18:05+02'", "tmz = '16:05 Z'", "tmz <> '00:30+02'", "tmz IN ('16:05', '00:30:00+02:00')",
    "tmz = '16:05-0000'", "tmz = '23:59:59 -8'", "tmz = '16:05'::timetz",
    // Bytes, in the hex and the escape form.
    "by = 'A'", "by <> 'A'", "by = '\\x41'", "by = '\\101'", "by = '\\x 41 42'", "by > 'A'", "by = ''", "by = 'A'::bytea", "by IN ('A', '\\x4142')",
    "by BETWEEN 'A' AND 'AB'",
    // Arrays.
    `ta = '{"a","b"}'`, "ta = '{ a , b }'", "ta <> '{c}'", "ta @> '{a}'", "ta && '{c,d}'", "ta <@ '{a,b,z}'", `ta = '{"a b",NULL}'`,
    `ta = '{a b,null}'`, "ta = '{a\\,b}'", "ia = '{ 1, 2 }'", "ia <> '{ 1, 2 }'", "ia = '{}'", "ia @> '{1}'", "ia && '{ 3 , 9 }'", "ia = '{+1,02}'",
    "na = '{1.5}'", "na = '{ 1.500 }'", "ia = ARRAY['1', '2']::int[]", "ia IS DISTINCT FROM '{3}'",
  ].map(kFilter),
  ...[
    `coalesce(u, '${UPPER_UUID}')`, `CASE u WHEN '${UPPER_UUID}' THEN 1 ELSE 0 END`, `nullif(u, '${UPPER_UUID}')`,
    "coalesce(tm, '4:05 pm')", "nullif('16:05', tm)", "tmz::time", "tm::timetz", "'4:05 pm'::time", "coalesce(ta, '{ x }') = '{x}'",
    "u = 'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' OR tm = '1605'",
  ].map(kValue),
  // The same inside a subquery, which is how a shape with a subquery filter runs.
  `SELECT id FROM t WHERE id IN (SELECT id FROM k WHERE u = '${UPPER_UUID}')`,
  "SELECT id FROM t WHERE id IN (SELECT id FROM k WHERE tm = '04:05 PM' AND by = 'A')",
  "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM k WHERE k.id = t.id AND ta = '{ a , b }')",
  `SELECT a.id FROM k a JOIN k b ON a.u = b.u AND b.tm = '4:05 pm' AND a.u = '${UPPER_UUID}'`,
];

/**
 * Times of day, bytea values and bit strings are held as the text Postgres prints. What is
 * computed from them is computed from the value, not from that text: a time and an interval
 * give a time, `length` counts bytes or bits, `B'1010'` is the bit string 1010.
 */
const PRINTED_VALUE_CASES: string[] = [
  ...[
    // A time and an interval: only the interval's hours, minutes and seconds count, and the
    // result wraps at midnight.
    "tm + interval '1 hour'", "tm - interval '90 minutes'", "interval '25 hours' + tm", "tm + interval '1 day 2 hours'",
    "tm + interval '1 month'", "tm - interval '00:00:00.000001'", "tm + '1 hour'", "(tm + interval '1 hour') + interval '1 hour'",
    "coalesce(tm, '00:00') + interval '1 minute'", "CASE WHEN id = 1 THEN tm ELSE '00:00' END + interval '1 hour'",
    "tmz + interval '10 hours'", "tmz - interval '20 hours'", "interval '1 hour' + tmz",
    // The difference of two times is an interval; beside a date or a timestamp a time is the
    // interval since midnight.
    "tm - time '00:30'", "tm - tm", "tm - '01:00'", "'01:00' - tm", "date '2024-02-29' + tm", "tm + date '2024-02-29'",
    "date '2024-03-01' - tm", "timestamp '2024-01-01 10:00' + tm", "timestamp '2024-01-01 10:00' - tm", "-tm", "interval '1 day' - tm",
    "tm::interval", "tm || ' h'", "tm::text || '!'", "length(tm::text)",
    // bytea: bytes, not the characters of the hex text.
    "length(by)", "octet_length(by)", "bit_length(by)", "by || by", "by || 'A'", "'A' || by", "by || '\\x00'::bytea",
    "length(by || by)", "by || u::text", "by::text || '!'", "length(by::text)", "coalesce(by, '') || 'B'",
    // Bit strings.
    "bt", "vb", "B'1010'", "X'1f'", "bt = B'1010'", "vb = B'101'", "bt = X'A'", "bt = 'b1010'", "bt <> '1010'", "bt < B'1011'",
    "vb > B'10'", "bt IN (B'1010', '0101')", "length(bt)", "length(vb)", "bit_length(vb)", "octet_length(vb)", "octet_length(bt)",
    "bt || vb", "bt || '11'", "'x1' || vb", "bt & B'1100'", "bt | '0101'", "bt # X'F'", "~ bt", "~ vb", "bt << 1", "bt >> 1",
    "vb << 2", "bt << -1", "bt >> 9", "bt::int", "bt::bigint", "B'1010'::int", "(bt || bt)::text", "bt::text",
    "X'FFFFFFFF'::int", "X'80000000'::bigint", "bit_length(u::text)",
  ].map(kValue),
  ...[
    "tm + interval '1 hour' > time '17:00'", "tm + interval '1 hour' = '17:05'", "tm - time '00:30' > interval '1 hour'",
    "length(by) = 2", "length(by) = 0", "by || 'B' = 'AB'", "bt = B'1010'", "bt <> B'1010'", "vb = B'101'", "vb = B''",
    "bt & B'1000' = B'1000'", "bt = ANY ('{1010,b0101}')",
  ].map(kFilter),
  // Through a derived table, an aggregate and a grouping, the value is still a time or a bytea.
  "SELECT q.id, q.x + interval '1 hour' AS v, length(q.y) AS n FROM (SELECT id, tm + interval '2 hours' AS x, by || by AS y FROM k) q",
  "SELECT max(tm) + interval '1 hour' AS v, min(tm) - interval '1 hour' AS w, sum(length(by)) AS n, count(*) FILTER (WHERE bt = X'A') AS c FROM k",
  "SELECT tm + interval '30 minutes' AS x, count(*) AS n FROM k GROUP BY tm + interval '30 minutes'",
  "SELECT id, lag(tm) OVER (ORDER BY id) + interval '1 hour' AS v FROM k",
  "SELECT id, (ia || NULL::numeric[])[1] / 2 AS v, (NULL::numeric[] || ia)::text AS w, (ia || na)[1] / 2 AS x, (na || ia)::text AS y FROM k",
  "SELECT id, (ia || NULL::float8[] || ia)[2] / 2 AS v, (na || NULL::int[])::text AS w, (greatest(ia, na))[1] / 2 AS x FROM k",
  "SELECT q.id, (q.v)[1] / 2 AS v, q.v::text AS w FROM (SELECT id, ARRAY[i] || NULL::numeric[] AS v FROM t) q",
  "SELECT q.id, q.v::text AS v, q.v - date '2024-01-01' AS w FROM (SELECT id, coalesce(d, date_trunc('day', ts)) AS v FROM t) q",
  "SELECT q.id, q.v::text AS v, (q.v)[1] - date '2024-01-01' AS w FROM (SELECT id, ARRAY[d] || ARRAY[ts] AS v FROM t) q",
  // A quoted default beside a time, uuid or bytea value is a value of that type, and so is a
  // quoted value beside such a default; GREATEST and LEAST read it before they compare.
  "SELECT id, lag(time '16:05', 1, '16:05') OVER (ORDER BY id) = time '16:05' AS v FROM k",
  "SELECT id, (lag(tm, 1, '9:5') OVER (ORDER BY id))::text AS v, lead(tm, 1, '09:05:00.50') OVER (ORDER BY id) = time '09:05:00.5' AS w FROM k",
  `SELECT id, (lag(tmz, 1, '9:05+02') OVER (ORDER BY id))::text AS v, (lag(u, 1, '${UPPER_UUID}') OVER (ORDER BY id))::text AS w FROM k`,
  "SELECT id, (lag(by, 1, '\\x0A') OVER (ORDER BY id))::text AS v, (lead(bt, 2, '1111') OVER (ORDER BY id))::text AS w FROM k",
  "SELECT id, (lag('9:5', 1, tm) OVER (ORDER BY id))::text AS v, lead('9:5', 1, tm) OVER (ORDER BY id) = '09:05' AS w FROM k",
  "SELECT id, (greatest(tm, '9:5'))::text AS v, (least('9:5', tm))::text AS w, greatest(tm, '9:5') = '9:05' AS x FROM k",
  `SELECT id, (greatest(u, '${UPPER_UUID}'))::text AS v, (least(by, '\\x01FF00'))::text AS w, (greatest(ia, '{9}'))::text AS x FROM k`,
  `SELECT id FROM k WHERE greatest(tm, '9:5') = '9:05' OR least(u, '${UPPER_UUID}') = '${UPPER_UUID}'`,
  "SELECT DISTINCT length(by) AS n FROM k",
  // Inside a subquery, which is how a shape with a subquery filter runs.
  "SELECT id FROM t WHERE id IN (SELECT id FROM k WHERE length(by) = 1 AND bt = B'1010')",
  "SELECT id FROM t WHERE id IN (SELECT id FROM k WHERE tm + interval '1 hour' < time '02:00' OR vb = B'101')",
];

/**
 * Numbers inside a JSON document. A jsonb number is a numeric: it keeps its scale (`1.50`)
 * and can be far outside the range of a double. The `json` type keeps the document's text.
 */
const JSON_NUMBER_CASES: string[] = [
  ...[
    "js ->> 'small'", "jb ->> 'small'", "length(jb ->> 'large')", "(js ->> 'small')::int + 1", "jb ->> 'u'", "js ->> 'u'",
    "(jb -> 'f')::text", "jb -> 'f' ->> 0", "jb -> 'f' ->> 2", "jb ->> 'k'", "length(jb::text)", "jb #>> '{u}'",
    "jb #>> '{}'", "(jb ->> 'u')::numeric * 2", "(jb -> 'u')::numeric + 1", "(jb -> 'u')::float8",
    "CASE WHEN id = 2 THEN jb -> 0 = '1e400' END", "jb ->> 1", "(js -> 'u')::text", "js::text = '7.0'", "jsonb_build_array(jb -> 'u')::text",
    "js ->> 't' IS NULL", "jb -> 'u' = '1.500'", "jb ->> 'u' = '1.50'", "jb ->> 's'", "jb = '9.9'",
  ].map(kValue),
  ...[
    "(js ->> 'small')::int >= 1", "jb ->> 'u' = '1.50'", "jb -> 'u' = '1.5'", `jb @> '{"u":1.500}'`, "js ->> 'u' = '1.50'",
    "jb = '7' OR jb = '9.900'", "(jb ->> 'small')::int < 4",
  ].map(kFilter),
  "SELECT (jb -> 'u')::text AS x, count(*) AS n FROM k GROUP BY (jb -> 'u')::text",
  "SELECT count(DISTINCT jb -> 'u') AS n, count(DISTINCT jb ->> 'u') AS m, min(jb ->> 'u') AS lo, max((js -> 'u')::text) AS hi FROM k",
  "SELECT id FROM t WHERE id IN (SELECT id FROM k WHERE jb ->> 'u' = '1.50' OR js ->> 'small' = '2')",
  // A json value holding a number no numeric can hold goes out as the text Postgres sent
  // while nothing is computed from it.
  "SELECT id, jx FROM k",
  "SELECT q.id, q.jx AS v FROM (SELECT * FROM k) q WHERE q.id > 1",
];

/** The result type of `^` and of the functions Postgres has for double precision only. */
const POWER_TYPE_CASES: string[] = [
  ...[
    "coalesce(0.10000000000000001, 2.0 ^ 2::float8) = 0.1", "coalesce(0.10000000000000001, 2.0 ^ 2) = 0.1",
    "coalesce(0.10000000000000001, 2 ^ 2) = 0.1", "coalesce(0.10000000000000001, i ^ j) = 0.1",
    "coalesce(0.10000000000000001, power(2.0, r)) = 0.1", "coalesce(0.10000000000000001, power(i, 2.0)) = 0.1",
    "coalesce(0.10000000000000001, cbrt(a)) = 0.1", "coalesce(0.10000000000000001, atan2(a, a)) = 0.1",
    "coalesce(0.10000000000000001, sin(a)) = 0.1", "coalesce(0.10000000000000001, sqrt(a)) = 0.1",
    // The picked branch is converted to that type: a numeric beside `f ^ 2.0` is divided as a float.
    "coalesce(a, abs(f) ^ 2.0) / 3", "coalesce(a, power(abs(f), 2.0)) / 3", "coalesce(a, 2.0 ^ r) / 3",
    "coalesce(a, i ^ j) / 3", "coalesce(a, i ^ 2.0) / 3", "(CASE WHEN id < 4 THEN a ELSE abs(r) ^ a END) / 3",
  ].map(value),
];

const DERIVED_COLUMN_CASES: string[] = [
  "SELECT q.id, coalesce(q.x, 0.0) / 2 AS v FROM (SELECT id, i + 0 AS x FROM t) q",
  "SELECT q.id, CASE WHEN q.x > 5 THEN 0.5 ELSE q.x END / 2 AS v FROM (SELECT id, i * 1 AS x FROM t) q",
  "WITH q AS (SELECT id, big + 1 AS x, f * 2 AS y FROM t WHERE big < 100) SELECT id, coalesce(x, 0.5) / 2 AS v, coalesce(y, 1) / 3 AS w FROM q",
  "SELECT q.j, coalesce(q.s, 0.5) / 2 AS v, coalesce(q.c, 0.5) / 2 AS w, greatest(q.m, 0.5) AS g FROM (SELECT j, sum(i) AS s, count(*) AS c, max(i) AS m FROM t GROUP BY j) q",
  "SELECT q.id, coalesce(q.x, 0.5) / 2 AS v FROM (SELECT id, x + 1 AS x FROM (SELECT id, -i AS x FROM t) p) q",
  // The type also says how `=` compares: a float against a computed integer is compared as floats.
  "SELECT x.id, y.id AS yid FROM (SELECT id, big + 0 AS b FROM t) x JOIN t y ON x.b = y.g",
  "SELECT x.id, y.id AS yid FROM (SELECT id, g * 1 AS gg FROM t) x JOIN t y ON x.gg = y.big",
  // And that ordering it is not a text ordering.
  "SELECT q.id FROM (SELECT id, i + 0 AS x FROM t) q ORDER BY q.x NULLS LAST, q.id LIMIT 3",
  "SELECT q.j, max(q.x) AS v, min(q.y) AS w FROM (SELECT j, i + 0 AS x, f * 2 AS y FROM t) q GROUP BY q.j",
];

const ANSWERED: string[] = [
  // Exact numbers: no rounding to doubles.
  ...[
    "a", "p", "big", "a + 0.1", "a + 0.2", "a * a", "p * 3", "p + 0.00000001", "a - p", "big + 1", "big - 1",
    "-a", "a / 3", "5.0 / 2", "i / 2", "i % 3", "i / 2.0", "i * 1.5", "i::numeric / 3", "j / 2", "1 / 3.0",
    "coalesce(n, 0) + a", "a * j", "n * a",
    // COALESCE, CASE, GREATEST and LEAST have one type on every row: the common type of their branches.
    "coalesce(n, 0.5) / 2", "coalesce(i, 0.0) / 2", "coalesce(n, f) / 2", "coalesce(big, r)", "coalesce(a, r)",
    "(CASE WHEN flag THEN i ELSE 0.5 END) / 2", "(CASE WHEN i > 0 THEN j ELSE f END) / 2",
    "greatest(i, 0.5) / 2", "least(j, big) / 2", "coalesce(n, j) / 2", "(CASE WHEN flag THEN j END) / 2",
  ].map(value),
  // Floats stay floats, and real is not double precision.
  ...["f", "r", "f / 3", "f * 2", "r + 1", "r::float8", "r * r", "i::float8 / 3", "f + i", "r::numeric", "least(f, 1e30)::real"].map(value),
  // Rounding and casts.
  ...[
    "round((-1.5)::numeric, 0)", "(-1.5)::numeric::integer", "9007199254740993::numeric + 1",
    "round(a, 1)", "round(a, 2)", "round(a)", "trunc(a, 1)", "ceil(a)", "floor(a)", "abs(a)", "sign(a)",
    "a::int", "a::bigint", "(r / 1000)::int", "a::numeric(10,1)", "a::numeric(10,2)", "a::text", "f::text", "r::text",
    "i::text", "big::text", "flag::text", "i::bigint * 3000000000", "i::smallint", "round(f)", "floor(f / 7)",
    "mod(i, 4)", "abs(i)", "power(j, 2)", "sqrt(j)", "a::float8", "i::numeric", "(a * 100)::int",
  ].map(value),
  // Dates, timestamps, intervals.
  ...[
    "d", "ts", "tz", "iv", "d + 1", "d - 7", "d + interval '1 month'", "d - interval '1 day'",
    "d - date '2024-01-01'", "ts + interval '1 day 2 hours'", "ts - interval '1 month'",
    "tz - interval '90 minutes'", "tz + interval '1 year'", "ts::date", "tz::date", "d::timestamp",
    "d::timestamptz", "ts - timestamp '2024-01-01 00:00:00'", "tz - timestamptz '2024-01-01 00:00:00+00'",
    "iv * 2", "iv / 2", "iv + interval '1 hour'", "-iv", "d + iv", "ts + iv",
    "extract(epoch from tz)", "extract(epoch from ts)", "extract(year from d)", "extract(month from ts)",
    "extract(dow from d)", "extract(doy from d)", "extract(week from d)", "extract(second from ts)",
    "extract(epoch from iv)", "extract(day from iv)", "date_part('hour', ts)", "date_part('year', d)",
    "date_trunc('month', ts)", "date_trunc('hour', tz)", "date_trunc('day', ts)", "date_trunc('year', d)",
    "age(ts, timestamp '2000-01-01 00:00:00')", "d < date '2024-02-01'", "ts > '2024-03-01'",
    "tz >= '2024-03-10 06:30:00+00'", "iv > interval '1 day'", "d::text", "ts::text", "tz::text", "iv::text",
    "d = '2024-02-29'", "ts::date = d",
    // Constants finer than a microsecond: a clock time, a field with a unit and an ISO 8601
    // field are each rounded by a rule of their own.
    "ts + interval '00:00:00.0000015'", "ts + interval '0.0000015 seconds'", "ts + interval 'PT40.0000015S'",
    "ts - interval '-00:00:00.0000005'", "ts + '0.9999995'::interval", "ts + '00:00:59.9999995'",
    "d + interval '0.00006103515625 days'", "iv + interval '1.5 us'", "iv - interval '0.0015 ms'",
    "ts - timestamp '2024-01-01 00:00:00.0000025'", "ts - '2024-01-01 00:00:00.0000005'::timestamp",
    "tz - timestamptz '2024-01-01 00:00:00.1234565+00'", "interval '00:00:00.0000015' > interval '0.0000015 seconds'",
    "ts - interval '0.0000005 seconds' = ts", "iv + interval '00:00:00.0000025' > iv + interval '0.000002 seconds'",
  ].map(value),
  // Text: COLLATE "C" is computed, and so is a column that has it.
  ...[
    `s COLLATE "C"`, `s COLLATE "C" < 'b'`, `c < 'b'`, `c >= 'B'`, `c || '!'`, `a::text || 'x'`, `s = 'apple'`,
    `s || c`, `length(s)`, `upper(c)`, `greatest(c, 'b')`, `least(c, 'b')`, `c BETWEEN 'A' AND 'b'`,
  ].map(value),
  // Filters, also the ones Postgres evaluates for the first answer.
  ...[
    "a = 0.1", "a + 0.2 = 0.3", "a + 0.1 = 0.3", "p = 12345678901.12345678", "p > 12345678901.12345677",
    "p >= 99999999999999999999.99", "big > 9007199254740992", "big = 9007199254740993", "i / 2 = 3",
    "i / 2.0 = 3.5", "f > 0.1", "r = 0.1::real", "r < 0.75", "d + 1 > date '2024-02-29'",
    "ts::date = date '2024-03-10'", "d - date '2024-01-01' > 30", "tz < '2024-03-10 06:30:00+00'",
    "iv > interval '1 day'", "iv = interval '24 hours' + interval '2 hours'", "c > 'B'", `s COLLATE "C" > 'B'`,
    "s = 'apple'", "a::int = 1", "round(a, 2) = 1.01", "a IN (0.1, 0.2, 2.675)", "a BETWEEN 0.1 AND 1.005",
    "n IS NULL", "flag", "d IN ('2024-01-31', '2024-02-28')",
  ].map(filter),
  // Aggregates.
  ...[
    "sum(a)", "avg(a)", "sum(i)", "avg(i)", "sum(big)", "avg(big)", "sum(p)", "min(a)", "max(p)", "min(big)",
    "max(f)", "sum(r)", "avg(r)", "min(d)", "max(ts)", "min(tz)", "max(iv)", "sum(iv)", "avg(iv)", "count(*)", "count(a)",
    "min(c)", "max(c)", `max(s COLLATE "C")`, "sum(a * 2)", "sum(i) / count(*)", "avg(a)::numeric(20,4)",
    "bool_and(flag)", "max(d) - min(d)", "sum(n)", "count(DISTINCT a::int)",
  ].map(grouped),
  // Which rows are first: the stored sort keys must order as Postgres does.
  ...[
    "p DESC NULLS LAST, id LIMIT 3", "p, id LIMIT 3", "a, id LIMIT 4", "a DESC NULLS LAST LIMIT 2",
    "big DESC NULLS LAST LIMIT 2", "big NULLS FIRST, id LIMIT 3", "f DESC NULLS LAST LIMIT 3", "r, id LIMIT 3",
    "d NULLS LAST LIMIT 2", "ts DESC NULLS LAST LIMIT 2", "tz NULLS LAST LIMIT 3", "iv DESC NULLS LAST, id LIMIT 2",
    "iv NULLS LAST, id LIMIT 3", "c NULLS LAST, id LIMIT 3", "c DESC NULLS LAST LIMIT 2",
    `s COLLATE "C" NULLS LAST, id LIMIT 3`, "a * j DESC NULLS LAST, id LIMIT 3", "abs(a) NULLS LAST, id LIMIT 3",
    "i / 2 NULLS LAST, id LIMIT 4", "(d + iv) NULLS LAST, id LIMIT 3",
  ].map(top),
  "SELECT DISTINCT a::int AS v FROM t",
  "SELECT a::int AS k, count(*) AS v FROM t GROUP BY a::int",
  "SELECT x.id, y.id AS other FROM t x JOIN t y ON x.a = y.r::numeric",
  "SELECT x.id, y.id AS other FROM t x JOIN t y ON x.i = y.big",
  // A number met by a float is compared as double precision: 9007199254740993 equals the
  // double 9007199254740992, and 0.50000000000000000001 equals 0.5.
  "SELECT x.id, y.id AS other FROM t x JOIN t y ON x.big = y.g",
  "SELECT x.id, y.id AS other FROM t x LEFT JOIN t y ON y.g = x.big",
  "SELECT x.id, y.id AS other FROM t x JOIN t y USING (g)",
  "SELECT x.id, y.id AS other FROM t x JOIN t y ON x.a * 5 + 1e-20 = y.f * 2 - 0.5",
  "SELECT x.id, y.id AS other FROM t x JOIN t y ON x.r = y.g",
  "SELECT x.id, y.id AS other FROM t x JOIN t y ON x.a = y.r",
  filter("a * 5 + 1e-20 IN (SELECT f * 2 - 0.5 FROM t)"),
  filter("f * 2 - 0.5 IN (SELECT a * 5 + 1e-20 FROM t)"),
  filter("big IN (SELECT g FROM t)"),
  filter("g IN (SELECT big FROM t)"),
  filter("a IN (SELECT g FROM t)"),
  filter("EXISTS (SELECT 1 FROM t y WHERE y.g = t.big)"),
  filter("EXISTS (SELECT 1 FROM t y WHERE y.big = t.g)"),
  // A negated integer constant is an integer (int4, or int8 beyond it), not a numeric.
  ...[
    "-2147483649 / 2", "-2147483648 / 2", "-9223372036854775808 / 3", "-99999999999999999999 / 2",
    "i + -2147483649", "-2147483649 & 255", "-0.10000000000000000001 + a",
    // A scale larger than the precision: values below 0.1.
    "0.012::numeric(2,3)", "(a / 1000)::numeric(2,3)", "(a / 1000)::numeric(3,5)",
    // Values inside JSON keep their digits and are written as JSON writes them.
    "jsonb_build_object('n', 1.5)->>'n'", "jsonb_build_object('n', a)->>'n'", "json_build_object('n', p)->>'n'",
    "jsonb_build_object('b', big, 'i', i, 'n', p)::text", "jsonb_build_object('a', p, 'b', f, 'c', big, 'd', r)::text",
    "jsonb_build_object('a', d, 'b', ts, 'c', tz, 'd', iv, 'e', flag, 'f', s)::text", "jsonb_build_array(a, f) ->> 1", "jsonb_build_array(d, ts, tz) ->> 2",
    "to_jsonb(p) #>> '{}'", "to_jsonb(a)::text", "jsonb_build_object('n', a) @> jsonb_build_object('n', 3.5)",
    "jsonb_build_object('o', jsonb_build_array(a, big)) ->> 'o'",
  ].map(value),
  // A number in a JSON document is a scalar: it has no keys.
  ...[
    "to_jsonb(a)->>'scale'", "to_jsonb(f)->'v'", "to_jsonb(a) #>> '{digits}'", "to_jsonb(a) ? 'scale'",
    `to_jsonb(a) @> '{"scale": 1}'::jsonb`, `jsonb_build_object('n', a) @> '{"n": {"scale": 2}}'::jsonb`,
    "to_jsonb(a) @> to_jsonb(3.5)", "jsonb_build_object('n', a)->'n'->>'scale'",
    // NaN is a value, not an overflow: it passes through arithmetic.
    "f / 'NaN'::float8", "r / 'NaN'::real", "'NaN'::float8 / (i - 7)", "f * 'NaN'::float8", "'NaN'::float8 - f",
    "f / 'Infinity'::float8", "'Infinity'::float8 / f",
    // infinity is later than every date and timestamp Postgres can hold.
    "ts < 'infinity'", "d > '-infinity'", "timestamp '200000-01-01' < 'infinity'::timestamp",
    "date '5874897-12-31' < 'infinity'::date", "timestamptz '294276-12-31 00:00:00+00' < 'infinity'::timestamptz",
    "greatest(ts, timestamp '200000-01-01') < 'infinity'", "least('infinity'::date, d + 100000000)",
    "greatest(ts, 'infinity')", "date '4713-01-01 BC' > '-infinity'::date",
  ].map(value),
  grouped("max(coalesce(ts, timestamp '250000-06-01'))"),
  grouped("max(coalesce(ts, 'infinity'))"),
  top("coalesce(ts, 'infinity') DESC, greatest(ts, timestamp '200000-01-01') DESC, id LIMIT 4"),
  grouped("jsonb_build_object('v', jsonb_agg(a ORDER BY id))::text"),
  grouped("jsonb_agg(f ORDER BY id) ->> 0"),
  // An untyped argument of a math function is double precision, as Postgres resolves it:
  // round('2.5') is 2 (half to even) and abs('-3.0') prints as 3.
  ...[
    "sqrt('4')", "ln('1') + i", "exp('0')", "abs('-3.0')", "round('2.5')", "round('3.5') / 2", "ceil('2.5') / 2",
    "floor('-2.5')", "sign('-2')", "power('2', '3')", "power('2', j)", "log('100')", "log10('1000')",
    "round('2.567', 2)", "trunc('2.567', 1)", "abs('-0.1') + a",
    // ... and that type is the one a COALESCE, CASE or GREATEST around it converts to.
    "coalesce(2147483647, abs('1')) + 1", "coalesce(0.10000000000000001, abs('1')) = 0.1", "coalesce(n, abs('-3')) / 2",
    "CASE WHEN flag THEN 2147483647 ELSE abs('-1') END + 1", "greatest(i, abs('3')) / 2", "coalesce(a, abs('3')) / 2",
    "coalesce(n, sign('-3')) / 2", "coalesce(n, ceil('1.5')) / 2", "coalesce(n, round('2.55', 1)) / 2",
    // `^` and power() exist for double precision and numeric only: beside an integer or a
    // float, an untyped operand is a double precision.
    "power('2.5', 2)", "power(2, '0.5')", "power('2.5', j)", "power(abs(j)::bigint, '0.5')", "power('2', sign(r)::real)", "power(sign(f), '3')",
    "'2.5' ^ 2", "2 ^ '0.5'", "'1.5' ^ j", "abs(i) ^ '0.5'", "'2' ^ 3::smallint",
    // The smallest floats are read; zero is zero whatever its exponent.
    "'1.4e-45'::real", "'2.5e-324'::float8", "'0e-500'::real", "'-0.0e-400'::float8::text", "'-0'::real::text",
  ].map(value),
  // NULLIF returns its first value in the type it was compared as, and the elements of an
  // array have one type.
  ...[
    "nullif(i, 0.5) / 2", "nullif(i, f) / 2", "nullif(j, big) / 2", "nullif(a, r)", "nullif(big, 0.5) + 1",
    "nullif(2147483647, 0.5) + i", "nullif('5', j)", "nullif('7', i) + 1", "nullif(i, NULL::numeric) / 2",
    "nullif('2024-01-31', d)", "nullif(r, 0.5) / 3", "nullif(i, r) / 2",
    "(ARRAY[i, a])[1] / 2", "(ARRAY[2147483647, 0.5])[1] + i", "(ARRAY[j, f, a])[3]", "ARRAY[big, f]::text",
    "(ARRAY[i, NULL::numeric])[1] / 2", "(ARRAY[i, big])[1] / 2", "(ARRAY[j, 2.50])[1]::text", "i = ANY(ARRAY[7, 0.5])",
  ].map(value),
  // The entries of an IN list that read no column have one type, together with the left side.
  ...[
    "0.10000000000000001 IN (0.1, 0::float8)", "0.10000000000000001 IN (0.1, 0)", "0.1::real IN (0.1, 2.5)",
    "0.1::real IN (0.1)", "16777216 IN (0.5::real, 16777217)", "9007199254740993 IN (9007199254740992, 1.5::float8)",
    "i IN ('7', 2.5)", "0.10000000000000001 IN ('0.1', 0::float8)", "r IN (0.1, 2.5)", "r IN (0.1, a)",
    "big IN (9007199254740992, 1.5::float8)", "a IN (0.1::float8, 3)", "a NOT IN (0.1::float8, 3.5)",
    "i IN (j, 7.0, 0.5::float8)", "i IN (NULL, 0.5, 7)", "f IN (0.1, i, 2.5)", "s IN ('apple', 'b')",
    "(i, j) IN ((7, 1), (2, 2.0))",
  ].map(value),
  ...["r IN (0.1, 2.5)", "a IN (0.1::float8, 3.5)", "big NOT IN (9007199254740992, 1.5::float8)"].map(filter),
  // lag and lead give the value and the default one type.
  "SELECT id, lag(i, 1, 0.5) OVER (ORDER BY id) + 1 AS v, lead(i, 1, 0.5) OVER (ORDER BY id) / 2 AS w FROM t",
  "SELECT id, lead(big, 1, 2.5::float8) OVER (ORDER BY id) AS v, lag(a, 1, 2) OVER (ORDER BY id) AS w FROM t",
  "SELECT id, lag(i, 1, '3') OVER (ORDER BY id) / 2 AS v, lag(r, 2, 2.5) OVER (ORDER BY id) AS w FROM t",
  "SELECT id, lag(2147483647, 1, 0.5) OVER (ORDER BY id) + i AS v, lag(i) OVER (ORDER BY id) / 2 AS w FROM t",
  "SELECT id, coalesce(lag(i, 1, 0.5) OVER (ORDER BY id), 0) / 2 AS v, lead(s, 1, 'none') OVER (ORDER BY id) AS w FROM t",
  // The same beside an interval or a boolean value, also one computed in a subquery or a group.
  "SELECT id, (lag(iv, 1, '24 hours') OVER (ORDER BY id))::text AS v, (lead(flag, 1, 'yes') OVER (ORDER BY id))::text AS w, (lead(NOT flag, 2, 'no') OVER (ORDER BY id))::text AS x FROM t",
  "SELECT id, (lag('24 hours', 1, iv) OVER (ORDER BY id))::text AS v, (lead('yes', 1, flag) OVER (ORDER BY id))::text AS w FROM t",
  "SELECT q.id, (coalesce(q.v, '36 hours'))::text AS v, (coalesce(q.f, 'no'))::text AS w, (least(q.v, '3 hours'))::text AS x FROM (SELECT id, iv + interval '1 hour' AS v, i > 5 AS f FROM t) q",
  "SELECT flag, (least(max(iv), '3 hours'))::text AS v, (coalesce(bool_and(n > 3), 'yes'))::text AS w, (coalesce(min(iv), '36 hours'))::text AS x FROM t GROUP BY flag",
  "SELECT id FROM t WHERE coalesce(flag, 'yes') AND coalesce(iv, '1 day') >= '24 hours'",
  "SELECT q.id, q.v / 2 AS v, coalesce(q.n, q.v) / 2 AS w FROM (SELECT id, n, abs('3') AS v FROM t) q",
  // The same for arrays: the value and the default are arrays of one element type.
  "SELECT id, (lag(ARRAY[2147483647], 1, ARRAY[0.5]) OVER (ORDER BY id))[1] + 1 AS v, (lead(ARRAY[i], 1, ARRAY[0.5]) OVER (ORDER BY id))[1] / 2 AS w FROM t",
  "SELECT id, (lag(ARRAY[0.5], 1, ARRAY[i]) OVER (ORDER BY id))[1] / 2 AS v, (lead(ARRAY[[i], [j]], 1, ARRAY[[a]]) OVER (ORDER BY id))[2][1] / 4 AS w FROM t",
  "SELECT id, (lag(ARRAY[i, j], 2, ARRAY[f]) OVER (ORDER BY id))[1] / 4 AS v, (nth_value(ARRAY[a, i], 1) OVER (ORDER BY id))[2] / 4 AS w FROM t",
  "SELECT id, (lag(ARRAY[i], 1, ARRAY[big]) OVER (ORDER BY id))::text AS v, coalesce(lag(ARRAY[i], 1, ARRAY[j]) OVER (ORDER BY id), ARRAY[0.5])::text AS w FROM t",
  // Dates and timestamps in the branches of COALESCE, CASE, GREATEST and LEAST have one
  // type: a date beside a timestamp is a timestamp, also on the rows where the date is taken.
  ...[
    "coalesce(d, ts)", "coalesce(d, tz)", "coalesce(ts, tz)", "coalesce(d, ts) - d", "coalesce(d, ts) - date '2023-12-31'",
    "CASE WHEN i > 0 THEN d ELSE ts END", "CASE WHEN n IS NULL THEN d WHEN i > 0 THEN ts ELSE tz END",
    "greatest(d, ts)", "least(d, ts)::text", "least(d, ts, tz)", "(ARRAY[d, ts])[1]", "ARRAY[d, ts]::text",
    "coalesce(NULL::timestamp, '2024-01-02')", "coalesce(NULL::date, '2024-01-02') + 1", "coalesce(d, '2024-01-02')",
    "coalesce(d + iv, d)", "coalesce(d, ts - iv)", "coalesce(tz + iv, d)", "coalesce(d - 1, ts)::text",
    "nullif(d, ts)", "coalesce(d, ts)::date = d", "coalesce(coalesce(d, ts), tz)",
  ].map(value),
  "SELECT id, lag(d, 1, ts) OVER (ORDER BY id) AS v, lead(ts, 1, tz) OVER (ORDER BY id) AS w FROM t",
  "SELECT id FROM t WHERE coalesce(d, ts) - d = interval '0'",
  // A cast keeps its modifiers where the filter is also given to Postgres.
  ...[
    "a::numeric(8,0) = 3", "a::numeric(8,0) >= 1", "(a * j)::numeric(6,1) = 0.2", "s::varchar(3) = 'app'",
    "c::char(3) = 'che'", "a::varchar(1) = '0'", "p::numeric(30,2) = -1.50",
  ].map(filter),
  // A column of a UNION, INTERSECT, EXCEPT or VALUES has one type on every row: the common
  // type of its branches. An untyped constant in one branch takes the type of the other.
  "SELECT x + 1 AS v FROM (SELECT 2147483647 AS x UNION ALL SELECT 0.5) q",
  "SELECT q.id, q.x / 2 AS v FROM (SELECT id, i AS x FROM t UNION ALL SELECT id + 100, a FROM t) q",
  "SELECT q.id, q.x / 2 AS v, q.y::text AS w FROM (SELECT id, j AS x, d AS y FROM t UNION ALL SELECT id + 100, f, ts FROM t) q",
  "SELECT q.id, q.x / 2 AS v FROM (SELECT id, big AS x FROM t WHERE big BETWEEN 0 AND 100 UNION ALL SELECT id + 100, i FROM t) q",
  "SELECT q.id, q.x / 2 AS v FROM (SELECT id, i AS x FROM t UNION ALL SELECT 0, '7') q",
  "SELECT q.id, q.x / 2 AS v FROM (SELECT 0 AS id, '7' AS x UNION ALL SELECT id, a FROM t UNION ALL SELECT -1, NULL) q",
  "SELECT x / 2 AS v FROM (SELECT i AS x FROM t UNION SELECT a FROM t) q",
  "SELECT x AS v FROM (SELECT r AS x FROM t INTERSECT SELECT a FROM t) q",
  "SELECT x / 2 AS v FROM (SELECT j AS x FROM t EXCEPT SELECT 2.0) q",
  "SELECT x::text AS v FROM (SELECT d AS x FROM t UNION SELECT ts FROM t UNION SELECT '2024-01-31') q",
  "SELECT id, i / 2 AS v FROM t UNION ALL SELECT id + 100, a FROM t",
  "SELECT t.id, q.x / 2 AS v FROM t, (VALUES (5), (0.5)) q(x)",
  "SELECT t.id, q.x / t.j AS v, q.y::text AS w FROM t, (VALUES (5, date '2024-01-01'), ('7', timestamp '2024-01-02 03:00:00'), (0.5, NULL)) q(x, y)",
  // A number inside a jsonb value is a numeric, with every digit.
  ...[
    "to_jsonb(big) = '9007199254740992'::jsonb", "to_jsonb(big) = '9007199254740993'::jsonb",
    "'9007199254740993'::jsonb = '9007199254740992'::jsonb", "'9007199254740993'::jsonb = to_jsonb(big)",
    `'{"a":9007199254740993}'::jsonb @> '{"a":9007199254740992}'::jsonb`, `jsonb_build_object('a', big) @> '{"a":9007199254740993}'::jsonb`,
    `'{"a":12345678901234567890.5}'::jsonb ->> 'a'`, `('{"a":12345678901234567890.5}'::jsonb -> 'a')::numeric + a`,
    "to_jsonb(p) = '12345678901.12345678'::jsonb", "to_jsonb(p) = to_jsonb(p::float8)", "to_jsonb(a) = to_jsonb(a::float8)",
    "to_jsonb(a) = '0.1'::jsonb", "to_jsonb(a) = '0.1000000000000000055'::jsonb", "to_jsonb(f) = to_jsonb(f::numeric)",
    "to_jsonb(r) = '0.1'::jsonb", "to_jsonb(r) = to_jsonb(r::float8)", `jsonb_build_object('a', r) @> '{"a":0.1}'::jsonb`,
    "'[1e400]'::jsonb -> 0 = '1e400'::jsonb", "'1e-400'::jsonb = '0'::jsonb", "to_jsonb(g) = '9007199254740992'::jsonb",
  ].map(value),
  // A jsonb value next to a quoted literal is compared as jsonb, not as text: the document
  // that is the string apple equals '"apple"', and an object whatever the order of its keys.
  ...[
    `to_jsonb(c) = '"apple"'`, `'"apple"' = to_jsonb(c)`, `to_jsonb(c) <> '"apple"'`, `to_jsonb(c) = '""'`,
    `to_jsonb(c) IN ('"apple"', '""')`, `to_jsonb(c) NOT IN ('"apple"', '"Banana"')`, `to_jsonb(c) IN ('"apple"', NULL)`,
    "to_jsonb(i) = '7.0'", `to_jsonb(i) = '"7"'`, "to_jsonb(flag) = 'true'", "to_jsonb(flag) <> 'false'", "to_jsonb(i) = NULL",
    `jsonb_build_object('k', i, 's', c) = '{"s": "apple", "k": 7}'`, `jsonb_build_object('k', jsonb_build_array(i, j)) -> 'k' = '[7, 2]'`,
    `jsonb_build_object('k', c) -> 'k' = '"apple"'`, `jsonb_build_object('big', big) -> 'big' = '9007199254740992'`,
    `to_jsonb(c) @> '"apple"'`, `'"apple"' <@ to_jsonb(c)`, `jsonb_build_array(c, i) @> '"apple"'`, "'[2, 7]' <@ jsonb_build_array(i, j)",
    `jsonb_build_object('k', i, 's', c) @> '{"k": 7.00}'`,
    `to_jsonb(c) IS NOT DISTINCT FROM '"apple"'`, "to_jsonb(i) IS DISTINCT FROM '7'", "to_jsonb(c) IS NOT DISTINCT FROM NULL",
    "to_jsonb(i) IS NOT DISTINCT FROM to_jsonb(n)",
    `to_jsonb(i) = ANY (ARRAY['7', '"x"', '1.0']::jsonb[])`, "to_jsonb(i) <> ALL (ARRAY['7', '0']::jsonb[])",
    `to_jsonb(c) = ANY (ARRAY['"apple"', to_jsonb(i), 'null'])`, "to_jsonb(i) = ANY ('{7,1.0}')",
    "nullif(to_jsonb(i), '7.0')::text", `nullif(to_jsonb(c), '"apple"') IS NULL`,
    `CASE to_jsonb(c) WHEN '"apple"' THEN 1 WHEN '""' THEN 2 ELSE 3 END`, "CASE to_jsonb(i) WHEN '7.00' THEN 'a' WHEN to_jsonb(j - 1) THEN 'b' END",
    // Ordering between jsonb scalars: null, then strings, then numbers, then booleans.
    "to_jsonb(i) > '0.5'", "to_jsonb(i) < to_jsonb(a)", "to_jsonb(i) >= to_jsonb(flag)", "to_jsonb(c) < to_jsonb(i)",
    "'null' < to_jsonb(c)", "to_jsonb(big) <= '9007199254740992'", "to_jsonb(i) BETWEEN '0' AND '7.0'",
    "to_jsonb(i) NOT BETWEEN '0' AND 'true'", "to_jsonb(i) < ANY (ARRAY['1', '-10']::jsonb[])", "to_jsonb(flag) > 'false'",
    // json to jsonb is the same document, whatever kind it is.
    `to_json(c)::jsonb = '"apple"'`, "json_build_array(i, j)::jsonb::text", "to_json(c)::jsonb::text", "to_json(i)::jsonb = to_jsonb(i)",
    "(json_build_array(i, c)::jsonb)[1]::text", `json_build_object('k', c)::jsonb @> '{"k": "apple"}'`, "to_jsonb(c)::json::text",
  ].map(value),
  "SELECT id FROM t WHERE to_jsonb(c) = '\"apple\"'",
  "SELECT id FROM t WHERE jsonb_build_object('k', c) -> 'k' IN ('\"apple\"', '\"Zebra\"', '\"apricot\"')",
  // Among json/jsonb branches a quoted literal is a document, not a string.
  ...[
    "coalesce('[1,2]', '[]'::jsonb)::text", "coalesce('1', '[]'::jsonb)::text", "coalesce(to_jsonb(n), '[1, 2]')::text",
    `(CASE WHEN flag THEN jsonb_build_object('a', i) ELSE '{"a": 0.5}' END) -> 'a'`, `(CASE WHEN id = 2 THEN '"q"' ELSE to_jsonb(c) END)::text`,
    `coalesce(to_jsonb(n), '"s"') = '"s"'`, "nullif(jsonb_build_array(i, j), '[7, 2]')::text",
    `coalesce(to_jsonb(n), '{"big": 9007199254740993}')::text`, `coalesce(to_json(n), '[1,  2]')::jsonb::text`,
  ].map(value),
  // NULLIF returns its first argument as it was compared: beside a jsonb value a quoted
  // literal is a document, also for a cast, an operator or a derived table that reads it.
  ...[
    "nullif('2.5', '0'::jsonb)::integer", "nullif('2.5', to_jsonb(i))::numeric + 1", "nullif('7', to_jsonb(i))::int IS NULL",
    `nullif('{"a": 1}', to_jsonb(c)) -> 'a'`, "nullif('[1, 2]', jsonb_build_array(i, j))::text", `(nullif('"s"', to_jsonb(c)))::text`,
    "coalesce(nullif('[7, 2]', jsonb_build_array(i, j)), '[0]') -> 0", "nullif(nullif('5', to_jsonb(i)), '5') IS NULL",
    "(SELECT q.x FROM (SELECT nullif('[1, 2]', to_jsonb(i)) AS x) q)::text", "nullif('2.50', to_jsonb(a))::text",
  ].map(value),
  // LAG and LEAD give the value and the default one type: beside a json/jsonb value a quoted
  // default is a document (2.5, not the string "2.5"), and so is a quoted value beside a
  // json/jsonb default. A document that is a string stays one.
  "SELECT id, (lag('0'::jsonb, 1, '2.5') OVER (ORDER BY id))::text AS v, (lead(jsonb_build_array(i, c), 1, '[5,  6]') OVER (ORDER BY id))::text AS w FROM t",
  "SELECT id, (lag(to_jsonb(i), 1, '2.5') OVER (ORDER BY id))::numeric + 1 AS v, (lead(to_jsonb(a), 2, '2.50') OVER (ORDER BY id))::text AS w FROM t",
  `SELECT id, (lag('[7, 8]', 1, jsonb_build_array(i)) OVER (ORDER BY id))::text AS v, lead('"apple"', 1, to_jsonb(c)) OVER (ORDER BY id) = to_jsonb(c) AS w FROM t`,
  `SELECT id, (lag(to_jsonb(c), 1, '"x"') OVER (ORDER BY id))::text AS v, lead(to_jsonb(c), 1, '"apple"') OVER (ORDER BY id) = '"apple"' AS w FROM t`,
  `SELECT q.id, q.v::text AS v, (q.v -> 'a')::text AS w FROM (SELECT id, lag(jsonb_build_object('a', i), 1, '{"a": [2.50]}') OVER (ORDER BY id) AS v FROM t) q`,
  `SELECT id, (coalesce(lag(to_jsonb(n), 1, '[1, 2]') OVER (ORDER BY id), '{"k": 0.5}'))::text AS v, (lag(to_json(i), 2, '[3]') OVER (ORDER BY id))::jsonb::text AS w FROM t`,
  // jsonb || jsonb: two objects are merged, the right one winning; anything else is joined
  // as arrays, a value that is not an array counting as an array of itself. A quoted literal
  // beside a jsonb value is a document.
  ...[
    `(jsonb_build_object('a', i, 'b', c) || '{"b": 2.50, "c": [1]}')::text`, "(jsonb_build_object('k', i) || jsonb_build_object('k', a, 'z', j))::text",
    "(jsonb_build_array(i, c) || jsonb_build_array(a))::text", `(jsonb_build_array(i) || '[[1.50]]'::jsonb || '"s"')::text`,
    "(to_jsonb(i) || to_jsonb(c))::text", "(jsonb_build_object('a', i) || to_jsonb(a))::text", "('[0]' || jsonb_build_object('a', n))::text",
    "(to_jsonb(c) || 'null')::text", "(to_jsonb(n) || '[1]')::text", "(to_jsonb(i) || NULL)::text", "('{}' || to_jsonb(flag))::text",
    `(jsonb_build_object('a', i) || '{"a": 0}') ->> 'a'`, "jsonb_build_object('a', i) || '{}' = jsonb_build_object('a', i)",
    `((jsonb_build_object('a', 1) || '{"__proto__": [1.50]}') -> '__proto__')::text`, `(coalesce(to_jsonb(n), '[]') || jsonb_build_array(i))::text`,
    // Beside text, and for json, || joins the JSON text: a string keeps its quotes.
    "to_jsonb(c) || s", "s || jsonb_build_array(i, c)", "to_json(c) || 'x'", "json_build_array(i, a) || s", "jsonb_build_object('a', i) || c || '!'",
    "'x' || to_json(i)", "(jsonb_build_array(i) || '[1]') || c", "to_jsonb(i) || i::text",
  ].map(value),
  `SELECT id FROM t WHERE (jsonb_build_object('a', i) || '{"b": 1}') @> '{"a": 7, "b": 1}'`,
  "SELECT q.id, q.v::text AS v, q.w AS w FROM (SELECT id, jsonb_build_array(i) || to_jsonb(c) AS v, to_jsonb(c) || s AS w FROM t) q",
  `SELECT id, (jb || '{"zz": 1}') ->> 'zz' AS v, (jb || jb) = jb AS e, ((jb || '[1.50]') -> -1)::text AS w, (js -> 'small') || 'x' AS x FROM k`,
  // array_position: a quoted value is read as the array's element type and a quoted array
  // as an array of the value's type, as Postgres resolves the pair.
  ...[
    "array_position(ARRAY[d], '2024-1-31')", "array_position(ARRAY[ts, NULL], '2024-03-10 14:30')", "array_position(ARRAY[iv], '24 hours')",
    "array_position(ARRAY[flag], 't')", "array_position(ARRAY[i, j], '2')", "array_position(ARRAY[a], '0.10')", "array_position(ARRAY[f], '0.50')",
    "array_position(ARRAY[big], '9007199254740993')", "array_position('{7,2}', i)", "array_position('{t,f}', flag)", "array_position('{apple,pear}', s)",
    "array_position('{1 day 02:00:00}', iv)", "array_position('{2024-1-31}', d)", "array_position(ARRAY[i, 2, j], '2', 3)",
    // The prefix operator @ has its operand's type, and float8 for a quoted one.
    "coalesce(2147483647, @ '1') + 1", "coalesce(i, @ '-1.5') / 2", "CASE WHEN flag THEN i ELSE @ '2' END / 2", "greatest(i, @ '-9.5')",
    "coalesce(n, @ (-3)) / 2", "coalesce(i, @ a) / 2", "coalesce(j, @ f) / 2", "@ big", "(@ r)::text",
    // Prefix + on a quoted value is the float8 operator too (prefix - on one is refused).
    "coalesce(2147483647, +'1') + 1", "coalesce(i, +'-1.5') / 2", "CASE WHEN flag THEN i ELSE +'3' END / 2", "greatest(i, +'1.5')",
    "(+'1') / 3", "+'0.1' + 0.2", "i + +'1.5'", "+ i", "+ a", "(+ f)::text", "- iv", "- (-i)", "+ NULL",
    // mod of a quoted value and a typed one is the typed one's mod.
    "mod('7', 2.0)", "coalesce(2147483647, mod('1', 1.0)) + 1", "mod(i, '2')", "mod(big, '3')", "mod(a, '2')", "coalesce(i, mod('7', 2.0)) / 2",
    "coalesce(32767::smallint, mod('1', 2::smallint)) + 1", "CASE WHEN i IS NULL THEN mod('9', 2.0) ELSE i END / 2",
    // sqrt, ln, log and exp of a numeric are numeric, and power of two quoted values is float8:
    // the type counts where the branch is not taken.
    "coalesce(i, sqrt(a)) / 2", "coalesce(i, ln(a)) / 2", "coalesce(i, exp(a)) / 2", "coalesce(i, log(a)) / 2", "coalesce(i, log10(a)) / 2",
    "coalesce(2147483647, ln(p)) + 1", "coalesce(2147483647, sqrt(2.5)) + 1", "CASE WHEN i IS NOT NULL THEN i ELSE sqrt(a) END / 2",
    "coalesce(2147483647, power('3', '2')) + 1", "coalesce(i, pow('3', '2')) / 2", "coalesce(j, sqrt(f)) / 2", "coalesce(j, exp('1')) / 2",
    // A quoted branch beside an interval or a boolean one is a value of that type.
    "(coalesce(iv, '24 hours'))::text", "(greatest(iv, '3 hours'))::text", "(least(iv, '3 hours'))::text", "(CASE WHEN id = 1 THEN '36 hours' ELSE iv END)::text",
    "(coalesce(flag, 'yes'))::text", "(greatest(flag, 'no'))::text", "(coalesce(NOT flag, 'no'))::text", "(CASE WHEN id = 1 THEN 'no' ELSE flag END)::text",
    "(coalesce(n IS NULL, 'no'))::text", "(coalesce(n > 3, 'f'))::text", "coalesce(iv, '24 hours') = interval '1 day'", "(coalesce(- iv, '36 hours'))::text",
    "(coalesce(nullif(flag, true), 'yes'))::text", "NOT coalesce(flag, 'no')", "(coalesce(s, 'yes'))", "(greatest(s, 'yes'))",
    // A NULL array beside an array adds no element and still decides the element type.
    "(ARRAY[i] || NULL::numeric[])[1] / 2", "(NULL::numeric[] || ARRAY[i])[1] / 2", "(ARRAY[2147483647] || NULL::numeric[])[1] + 1",
    "(ARRAY[i, j] || NULL::float8[])[1] / 2", "(ARRAY[i] || NULL::bigint[])[1] + 2147483647", "(ARRAY[n] || NULL::numeric[])::text",
    "(ARRAY[r] || NULL::float8[])::text", "(ARRAY[i] || NULL::numeric[] || ARRAY[j])[2] / 2", "(ARRAY[i] || NULL)[1] / 2",
    "(ARRAY[d] || NULL::timestamp[])::text", "(ARRAY[d] || NULL::timestamp[])[1] - d", "(NULL::timestamptz[] || ARRAY[d])::text",
    // A date beside a timestamp in an array is a timestamp, as a number beside a wider one is.
    "(ARRAY[d] || ARRAY[ts])::text", "(ARRAY[d] || ts)::text", "(ts || ARRAY[d])::text", "(ARRAY[d] || ARRAY[ts])[1] - d",
    "(ARRAY[[d]] || ARRAY[ts])::text", "(ARRAY[d] || tz)::text", "(ARRAY[d, ts])::text",
    // date_trunc gives a timestamp (with time zone for a date), also where a branch is not taken.
    "coalesce(d, date_trunc('day', ts)) - date '2023-12-31'", "(coalesce(d, date_trunc('month', tz)))::text",
    "(CASE WHEN flag THEN d ELSE date_trunc('month', ts) END)::text", "(greatest(d, date_trunc('month', ts)))::text",
    "(coalesce(d, date_trunc('year', d)))::text", "(ARRAY[d, date_trunc('day', ts)])::text",
    "(lag(d, 1, date_trunc('day', ts)) OVER (ORDER BY id))::text", "(coalesce(d, age(ts, ts) + ts))::text", "(nullif(date_trunc('day', ts), d))::text",
    // The difference of two timestamps, age() and an interval times a number are intervals.
    "(coalesce(ts - d, '36 hours'))::text", "(greatest(ts - d, '36 hours'))::text", "(coalesce(iv * 2, '36 hours'))::text",
    "(least(iv / 2, '36 hours'))::text", "(greatest(age(ts, d), '36 hours'))::text", "(coalesce(2 * iv, '36 hours'))::text",
    // Arrays of one element type are compared; COALESCE and GREATEST convert, comparison does not.
    "ARRAY[i] = ARRAY[j]", "ARRAY[i]::numeric[] = ARRAY[a]", "ARRAY[i, 2] = ARRAY[j, n]", "ARRAY[a] = ARRAY[p]", "ARRAY[f] = ARRAY[g]",
    "ARRAY[i] IN (SELECT ARRAY[j] FROM t t2)", "ARRAY[a] IN (ARRAY[p], ARRAY[0.1])", "ARRAY[d] = ARRAY[d]", "ARRAY[i] @> ARRAY[j]",
    "ARRAY[i] IS DISTINCT FROM ARRAY[n]", "ARRAY[i] = '{7}'", "greatest(ARRAY[i], ARRAY[1.5])::text", "coalesce(ARRAY[n], ARRAY[0.5])::text",
    // A quoted element of an ARRAY beside an interval or a boolean one is of that type.
    "(ARRAY[flag, 'yes'])::text", "(ARRAY[iv, '24 hours'])::text", "(ARRAY['1 day', iv])[1] = interval '24 hours'", "(ARRAY[i > 3, 'f', NULL])::text",
    "(ARRAY[interval '1 hour', '90 minutes'])::text",
  ].map(value),
  "SELECT id, array_position(ARRAY[tm], '16:05') AS v, array_position(ta, 'b') AS w, array_position(ARRAY[tmz], '16:05+02') AS x, array_position('{16:05,17:00}', tm) AS y FROM k",
  "SELECT id, array_position(ARRAY[u], 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11') AS v, array_position(ua, 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11') AS w, array_position(ARRAY[by], 'A') AS x FROM k",
  `SELECT id, array_position(ARRAY[jb -> 'small'], '1') AS v, array_position(ARRAY[tm, '17:00'], '17:00', 2) AS w, array_position(ia, '2') AS x, array_position(na, '1.5') AS y FROM k`,
  "SELECT id, (ARRAY[tm, '17:00'])::text AS v, (ARRAY[tm, '17:00'])[2]::text AS w, (ARRAY['A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11', u])[1]::text AS x, (ARRAY[by, 'A'])::text AS y, (ARRAY[tmz, '1:00+01'])::text AS z FROM k",
  "SELECT id, (ARRAY[[tm, '17:00'], ['1:00', tm]])::text AS v, (ARRAY[tm, NULL, '17:00'])[3] + interval '1 hour' AS w, (ARRAY[bt, '0001'])::text AS x FROM k",
  // ARRAY(SELECT ...) is an array of the subquery column's type, so an element of it has
  // that type where a COALESCE, a CASE or GREATEST brings it together with another branch.
  ...[
    "coalesce(2147483647, (ARRAY(SELECT 0.5))[1]) + 1", "coalesce(i, (ARRAY(SELECT a FROM t t2 WHERE t2.id = t.id))[1]) / 2",
    "CASE WHEN flag THEN i ELSE (ARRAY(SELECT a FROM t t2 WHERE t2.id = 2))[1] END / 2", "greatest(i, (ARRAY(SELECT p FROM t t2 WHERE t2.id = 3))[1])",
    "coalesce((ARRAY(SELECT i FROM t t2 WHERE false))[1], 0.5) / 2", "coalesce(j, (ARRAY(SELECT f FROM t t2 WHERE t2.id = t.id))[1]) / 2",
    "(ARRAY(SELECT i FROM t t2 WHERE t2.id = 1))[1] / 2", "(ARRAY(SELECT r FROM t t2 WHERE t2.id = 1))[1] * 3",
    "array_position(ARRAY(SELECT d FROM t t2 WHERE t2.id = t.id), '2024-1-31')", "array_position(ARRAY(SELECT iv FROM t t2 WHERE t2.id = 1), '26 hours')",
    "(ARRAY(SELECT a FROM t t2 WHERE t2.id = t.id) || i)::text", "(ARRAY(SELECT i FROM t t2 WHERE t2.id = t.id) || a)[1] / 2",
    "(ARRAY(SELECT i FROM t t2 WHERE t2.id = t.id) || '{4}')::text", "(SELECT (ARRAY(SELECT a FROM t t3 WHERE t3.id = t2.id))[1] FROM t t2 WHERE t2.id = t.id) + 2147483647",
    // array || 'literal': the quoted side is an array of the other side's type.
    "(ARRAY[i, j] || '{5,6}')::text", "('{5}' || ARRAY[i])::text", "(ARRAY[a] || '{7}')[2] / 2", "(ARRAY[i] || '{9}')[2] / 2",
    `(ARRAY[c] || '{x,"y z",NULL}')::text`, "(ARRAY[d] || '{2024-3-9}')::text", "(ARRAY[flag] || '{yes,0}')::text", "(ARRAY[f] || '{1e3}')::text",
    "(ARRAY[iv] || '{24 hours}')::text", "(ARRAY[i] || '{}')::text", "(ARRAY[ts] || '{2024-03-10 14:30}')::text", "(ARRAY['a'] || '{b}')::text",
    "(array_agg(i) OVER (PARTITION BY id) || '{0}')::text",
    // Arrays of different dimensions: the one with fewer is one more row of the other.
    "(ARRAY[[i, j]] || ARRAY[j, i])::text", "(ARRAY[i, j] || ARRAY[[j, i]])::text", "(ARRAY[[i, j]] || '{3,4}')::text", "(ARRAY[i, j] || '{{3,4}}')::text",
    "(ARRAY[[i]] || ARRAY[a])[1][1] / 2", "(ARRAY[[i, j]] || ARRAY[[a, p]])::text", "(ARRAY[[i, j]] || ARRAY[[[1, 2]]])::text", "(ARRAY[[i, j], [j, i]] || ARRAY[[n, n]])::text",
    // A NULL array beside an element is the array of that element, and of a NULL one too.
    "(NULL::int[] || i)::text", "(i || NULL::int[])::text", "(NULL::numeric[] || i)[1] / 2", "(NULL::text[] || s)::text", "(NULL::date[] || d)::text",
    "(ARRAY[i] || n)::text", "(ARRAY[n] || NULL::int)::text", "(ARRAY[s] || NULL)::text", "(NULL || ARRAY[c])::text",
  ].map(value),
  "SELECT id, (ta || '{z,w}')::text AS v, ('{z}' || ta)::text AS w, (ia || '{5,6}')::text AS x, (na || '{7}')::text AS y, (ua || '{B0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A22}')::text AS z FROM k",
  "SELECT id, (ia || '{5}')[1] / 2 AS v, (na || '{7}')[1] / 2 AS w, (ta || tm::text)::text AS x, (ia || id)::text AS y, (id || na)::text AS z FROM k",
  "SELECT id, (ARRAY(SELECT u FROM k k2 WHERE k2.id = k.id) = '{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}') AS v, array_position(ARRAY(SELECT tm FROM k k2 WHERE k2.id = 1), '16:05') AS w, (ARRAY(SELECT ia FROM k k2 WHERE k2.id = 1))::text AS x FROM k",
  `SELECT id, array_position(ARRAY(SELECT jb -> 'small' FROM k k2 WHERE k2.id = 1), '1') AS v, '1' = ANY (ARRAY(SELECT jb -> 'small' FROM k k2 WHERE k2.id = 1)) AS w, (ARRAY(SELECT by FROM k k2 WHERE k2.id = k.id) || '{A}')::text AS x FROM k`,
  "SELECT id, array_length(ARRAY[jb] || jb, 1) AS v, array_length(jb || ARRAY[jb, jb], 1) AS w, (ta || ta)::text AS x FROM k",
  // A computed json column stays json, not jsonb, where a derived table, a CTE, a grouped
  // query or an array hands it on: `||` joins its text, where it merges jsonb documents.
  "SELECT q.id, (q.x || '[]') AS v, (q.x || q.c) AS w FROM (SELECT id, c, coalesce(to_json(i), '{}'::json) AS x FROM t) q",
  "WITH q AS (SELECT id, CASE WHEN flag THEN to_json(c) ELSE '[]'::json END AS x FROM t) SELECT id, (x || '[1]') AS v FROM q",
  "SELECT q.j, (q.x || '[]') AS v, (q.x -> 0 || '!') AS w FROM (SELECT j, json_agg(i ORDER BY id) AS x FROM t GROUP BY j) q",
  "SELECT j, (json_agg(i ORDER BY id) || '[]') AS v, (to_json(count(*)) || 'x') AS w FROM t GROUP BY j",
  "SELECT q.id, (q.a[1] || '[]') AS v, (q.a[2] || '!') AS w FROM (SELECT id, ARRAY[to_json(i), to_json(c)] AS a FROM t) q",
  "SELECT j, ((array_agg(to_json(i) ORDER BY id))[1] || '[]') AS v, ((array_agg(to_jsonb(i) ORDER BY id))[1] || '[7]')::text AS w FROM t GROUP BY j",
  "SELECT q.id, (q.x || '[]') AS v, (q.y || '[9]')::text AS w FROM (SELECT id, coalesce(js -> 'small', '0'::json) AS x, coalesce(jb -> 'small', '0') AS y FROM k) q",
  "SELECT q.id, (q.x || '[]') AS v FROM (SELECT id, first_value(to_json(i)) OVER (PARTITION BY j ORDER BY id) AS x FROM t) q",
  "SELECT q.id, (q.x || '!') AS v FROM (SELECT id, to_json(c) AS x FROM t UNION ALL SELECT id + 100, to_json(i) FROM t) q",
  // jsonb - text, text[] and integer: the member of that name, the strings of an array that
  // equal it, the array element at that place (from the end when negative).
  ...[
    "(jsonb_build_object('a', i, 'b', c) - 'a')::text", "(jsonb_build_object('a', i, 'b', c, 'cc', a) - ARRAY['a', 'cc', NULL])::text",
    "(jsonb_build_array(c, i, 'apple', c) - c)::text", "(jsonb_build_array(i, c, a) - 1)::text", "(jsonb_build_array(i, c, a) - (-1))::text",
    "(jsonb_build_array(i, c) - 5)::text", "(jsonb_build_object('a', i, 'apple', 1) - s)::text", "(jsonb_build_object('a', i) - NULL::text)::text",
    "(jsonb_build_object('a', i, 'b', 1) - 'a' - 'b')::text", "jsonb_build_object('a', i) - 'a' = '{}'", "(jsonb_build_array(i, j, n, a) - j)::text",
    `(('{"__proto__": [1.50], "k": 2}'::jsonb - 'k') -> '__proto__')::text`,
  ].map(value),
  `SELECT id FROM t WHERE jsonb_build_object('a', i, 'b', 1) - 'a' = '{"b": 1}'`,
  "SELECT q.id, (q.v - 'a')::text AS v, (q.v - 'z') ->> 'a' AS w FROM (SELECT id, jsonb_build_object('a', i, 'z', a) AS v FROM t) q",
  // A member named __proto__ is a member like any other, also in a row an ordered query or
  // a group keeps (those rows are stored and read back).
  `SELECT q.id, q.f, (q.v -> '__proto__')::text AS p, q.v ? '__proto__' AS h FROM (SELECT id, f, '{"__proto__": [1.50], "k": {"__proto__": 1}}'::jsonb AS v FROM t ORDER BY id LIMIT 4) q`,
  `SELECT j, (jsonb_agg('{"__proto__": {"x": 1.50}}'::jsonb ORDER BY id) -> 0 -> '__proto__')::text AS v, max(f) AS m FROM t GROUP BY j`,
  // A computed JSON column is still a JSON document where a derived table, a CTE, an
  // aggregate, a window function or an array hands it on: its text is `[7, 2]`, not `{7,2}`.
  "SELECT q.id, q.x::text AS v, q.y = '[7, 2]' AS e FROM (SELECT id, jsonb_build_array(i, j) AS y, jsonb_build_object('k', jsonb_build_array(i)) -> 'k' AS x FROM t) q",
  `WITH q AS (SELECT id, jsonb_build_array(id, c) AS y FROM t) SELECT id, y::text AS v, y @> '"apple"' AS c FROM q`,
  "SELECT j, (array_agg(jsonb_build_array(i) ORDER BY id))[1]::text AS v FROM t GROUP BY j",
  "SELECT id, first_value(jsonb_build_array(i, c)) OVER (ORDER BY id)::text AS v FROM t",
  "SELECT q.j, q.a[1]::text AS v, q.b::text AS w FROM (SELECT j, array_agg(jsonb_build_array(i) ORDER BY id) AS a, jsonb_agg(id ORDER BY id) AS b FROM t GROUP BY j) q",
  value("(ARRAY[jsonb_build_array(i), to_jsonb(c)])[1]::text"),
  // A scalar or ARRAY subquery whose value is rewritten in another form (`-3 days` as
  // `-72:00:00`, 2.675 as 2.6750) shows the new form.
  "SELECT (SELECT iv FROM t WHERE id = 3)::text AS iv, (SELECT a FROM t WHERE id = 3)::text AS a",
  "SELECT ARRAY(SELECT iv FROM t WHERE id = 3)::text AS ivs, ARRAY(SELECT a FROM t WHERE id IN (1, 3) ORDER BY id)::text AS arr",
  "SELECT id, (SELECT iv FROM t x WHERE x.id = 3)::text AS iv, (SELECT ROW(a, iv) FROM t x WHERE x.id = 3)::text AS r FROM t",
  "SELECT id, coalesce((SELECT a FROM t x WHERE x.id = 3), 0)::text AS v FROM t WHERE id < 3",
  // The same for the row DISTINCT and DISTINCT ON keep, and for an outer value a correlated
  // subquery or a LATERAL item shows: the form shown is the one a row holds now.
  "SELECT DISTINCT ON (id) id, iv, a FROM t ORDER BY id",
  "SELECT q.id, q.iv::text AS iv, q.a::text AS a FROM (SELECT DISTINCT ON (id) id, iv, a FROM t ORDER BY id) q",
  "SELECT q.id, q.iv::text AS iv, q.a::text AS a FROM (SELECT DISTINCT ON (id) id, iv, a FROM t) q",
  "SELECT DISTINCT iv FROM t WHERE id = 3",
  "SELECT q.id, q.iv::text AS iv, q.a::text AS a FROM (SELECT DISTINCT id, iv, a FROM t) q",
  "SELECT q.iv::text AS iv, q.a::text AS a FROM (SELECT DISTINCT iv, a FROM t WHERE id = 3) q",
  "WITH q AS (SELECT DISTINCT iv FROM t WHERE id = 3) SELECT id, (SELECT iv::text FROM q) AS iv FROM t",
  "SELECT id FROM t WHERE a IN (SELECT DISTINCT a FROM t WHERE id = 3)",
  "SELECT x.id, (SELECT x.iv)::text AS iv, (SELECT x.a::text) AS a FROM t x",
  "SELECT x.id, l.iv::text AS iv, l.a FROM t x, LATERAL (SELECT x.iv AS iv, x.a::text AS a) l",
  "SELECT x.id, l.iv::text AS iv FROM t x, LATERAL (SELECT DISTINCT y.iv FROM t y WHERE y.id = x.id) l",
  "SELECT x.id, EXISTS (SELECT 1 FROM t y WHERE y.a::text = x.a::text AND y.iv::text = x.iv::text) AS e FROM t x",
  "SELECT x.id, (SELECT count(*) FROM t y WHERE y.a::text = x.a::text) AS n FROM t x",
  // A jsonb number cast to a number type goes through numeric: 2.5 is 3 as an integer, where
  // a float8 2.5 is 2.
  ...[
    "('[0.5, 2.5, -2.5]'::jsonb -> (j - 1))::int", "('[0.5, 2.5, -2.5]'::jsonb -> (j - 1))::smallint",
    "('[0.5, 2.5, -2.5]'::jsonb -> (j - 1))::bigint", "('[0.5, 2.5, -2.5]'::jsonb -> (j - 1))::numeric(3,0)",
    "('[0.5, 2.5, 1e2]'::jsonb -> (j - 1))::float8", "to_jsonb(r)::bigint", "to_jsonb(a)::int", "to_jsonb(flag)::bool",
    "(jsonb_build_object('k', coalesce(i, 0) + 0.5) -> 'k')::int", "to_jsonb(big)::bigint", "'12345678901234567890.5'::jsonb::numeric",
    "coalesce(to_jsonb(n), '2.5')::int",
  ].map(value),
  // Arrays of different element types that meet in a COALESCE, a CASE, a UNION or a VALUES
  // list have one element type, on every row.
  ...[
    "(coalesce(ARRAY[2147483647], ARRAY[0.5]))[1] + 1", "(CASE WHEN flag THEN ARRAY[i] ELSE ARRAY[0.5] END)[1] / 2",
    "(coalesce(ARRAY[big], ARRAY[f]))[1]", "(coalesce(NULL, ARRAY[i], ARRAY[0.5]))[1] / 2", "(greatest(ARRAY[i], ARRAY[0.5]))[1] / 2",
    "(coalesce(ARRAY[[i, 1]], ARRAY[[0.5, 1]]))[1][1] / 2", "(coalesce(ARRAY[d], ARRAY[ts]))[1]::text",
    "(ARRAY[1] || coalesce(ARRAY[i], ARRAY[0.5]))[2] / 2", "coalesce(ARRAY[i], ARRAY[a])::text",
  ].map(value),
  "SELECT (x.arr)[1] / 2 AS v FROM (SELECT ARRAY[i] AS arr FROM t UNION ALL SELECT ARRAY[0.5]) x",
  "SELECT (x.arr)[1] + 1 AS v FROM (SELECT ARRAY[2147483647] AS arr UNION ALL SELECT ARRAY[0.5]) x",
  "SELECT (x.arr)[1] / 2 AS v FROM (SELECT ARRAY[i] AS arr FROM t WHERE i IS NOT NULL INTERSECT SELECT ARRAY[1.0]) x",
  "SELECT (x.arr)[1] / 2 AS v FROM (VALUES (ARRAY[1]), (ARRAY[0.5])) x(arr)",
  "SELECT q.id, (q.arr)[1] / 2 AS v, (q.arr)[2] / 2 AS w FROM (SELECT id, ARRAY[i, 1] AS arr FROM t) q",
  "WITH q AS (SELECT id, ARRAY[a, i] AS arr FROM t) SELECT id, (arr)[2] / 2 AS v FROM q",
  // A row of the recursive term has the column types of the non-recursive term.
  "WITH RECURSIVE q(x, n) AS (SELECT 5.0, 1 UNION ALL SELECT 5, n + 1 FROM q WHERE n < 2) SELECT n, x / 2 AS v FROM q",
  "WITH RECURSIVE q(x, n) AS (SELECT 5.0, 1 UNION ALL SELECT 5, n + 1 FROM q WHERE n < 3) SELECT n, x::text AS v FROM q",
  "WITH RECURSIVE q(x, n) AS (SELECT 1::bigint, 1 UNION ALL SELECT 2147483647, n + 1 FROM q WHERE n < 2) SELECT n, x + 1 AS v FROM q",
  "WITH RECURSIVE q(x, n) AS (SELECT 5.0, 1 UNION SELECT 5, n + 1 FROM q WHERE n < 4) SELECT count(*) AS c, sum(x)::text AS s FROM q",
  "WITH RECURSIVE q(x, n) AS (SELECT 0.5::float8, 1 UNION ALL SELECT t.i, q.n + 1 FROM q, t WHERE q.n < 2) SELECT n, x / 2 AS v FROM q",
  "WITH RECURSIVE q(x, n) AS (SELECT ts, 1 FROM t WHERE id = 2 UNION ALL SELECT date '2024-01-01', n + 1 FROM q WHERE n < 2) SELECT n, x::text AS v FROM q",
  // The blanks char(n) pads with do not count where the value is compared or converted.
  ...[
    "'a'::char(3) = 'a'", "'a'::char(3)::text", "length(c::char(8))", "c::char(8) || '|'", "c::char(2) = left(c, 2)",
    "'a '::char(3) = 'a'::char(2)", "c::char(8)::varchar = c", "upper(c::char(3)) || '|'", "'abcd'::char(3)::varchar(2)",
  ].map(value),
  // array_position compares in the common type of the array and the value searched for.
  ...[
    "array_position(ARRAY[0.10000000000000001], 0.1::float8)", "array_position(ARRAY[0.1::float8], 0.10000000000000001)",
    "array_position(ARRAY[a, 0.5], f)", "array_position(ARRAY[f, r], a)", "array_position(ARRAY[r], a)", "array_position(ARRAY[a, p], r)",
    "array_position(ARRAY[r], r::float8)", "array_position(ARRAY[big, id], g)", "array_position(ARRAY[i, j], 2.0)",
    "array_position(ARRAY[a, 2.5], '2.5')", "array_position(ARRAY[n, i, j], NULL)", "array_position(ARRAY[j, i, j], j, 2)",
    "array_position(ARRAY[d], ts)", "array_position(ARRAY[s, c], c)",
  ].map(value),
  // A date written with a time: the time and zone are read, then dropped.
  ...["'2024-01-01 24:00:00'::date", "'2024-01-01 12:00:60'::date - d", "'2024-01-01 12:00:00+15:59'::date", "'2024-01-01 12:00:60'::timestamp"].map(value),
  // A computed column of a derived table or CTE keeps its number type.
  ...DERIVED_COLUMN_CASES,
  // So does a value after GROUP BY, and an aggregate.
  ...[
    "coalesce(j, 0.5) / 2", "coalesce(sum(i), 0.5) / 2", "coalesce(max(i), 0.5) / 2", "coalesce(count(n), 0.5) / 2",
    "CASE WHEN sum(i) > 5 THEN 1.5 ELSE min(i) END / 2", "coalesce(max(big), 0.5) / 2", "greatest(min(i), 0.5) / 2",
    "coalesce(sum(i) + j, 0.5) / 2",
  ].map(grouped),
  "SELECT i % 2 AS k, coalesce(i % 2, 0.5) / 2 AS v, count(*) AS c FROM t GROUP BY i % 2",
  "SELECT j, coalesce(max(i), 0.5) / 2 AS v FROM t GROUP BY j HAVING coalesce(max(i), 0.5) / 2 > 3.7",
  "SELECT id, coalesce(sum(i) OVER (PARTITION BY j), 0.5) / 2 AS v, coalesce(row_number() OVER (ORDER BY id), 0.5) / 2 AS w FROM t",
  // GROUP BY any expression, not only a column or an operator.
  "SELECT upper(c) AS k, count(*) AS n FROM t GROUP BY upper(c)",
  "SELECT upper(c) || '!' AS k, count(*) AS n FROM t GROUP BY upper(c)",
  "SELECT length(c) AS k, sum(i) AS n FROM t GROUP BY length(c) HAVING length(c) > 0",
  "SELECT greatest(i, 5) AS k, count(*) AS n FROM t GROUP BY greatest(i, 5)",
  "SELECT (a IS NULL) AS k, count(*) AS n FROM t GROUP BY (a IS NULL)",
  "SELECT (i > 0 AND flag) AS k, count(*) AS n FROM t GROUP BY (i > 0 AND flag)",
  "SELECT abs(i) AS k, count(*) AS n FROM t GROUP BY 1",
  "SELECT coalesce(abs(i), 0.5) / 2 AS k, count(*) AS n FROM t GROUP BY abs(i)",
  "SELECT upper(c) AS k FROM t GROUP BY upper(c) ORDER BY upper(c) NULLS LAST LIMIT 3",
  // A USING column has the common type of the two columns it merges.
  "SELECT x + 1 AS v FROM (SELECT 2147483647 AS x) l JOIN (SELECT 2147483647::float8 AS x) r USING (x)",
  "SELECT l.id, x / 2 AS v FROM (SELECT id, j AS x FROM t) l JOIN (SELECT DISTINCT j::numeric AS x FROM t) r USING (x)",
  "SELECT x / 2 AS v FROM (SELECT j AS x FROM t) l FULL JOIN (SELECT 2.0 AS x UNION ALL SELECT 9.5) r USING (x)",
  "SELECT l.id, d::text AS v FROM (SELECT id, d FROM t) l LEFT JOIN (SELECT ts AS d FROM t) r USING (d)",
  // A JSON document cast to text is its JSON text, also when it is an array or a string.
  ...[
    "to_jsonb(ARRAY[i, j])::text", "jsonb_build_array(i, c, flag, a)::text", `('{"a":[1,null,"x",[2]]}'::jsonb -> 'a')::text`,
    `'"s"'::jsonb::text`, "'[1, 2]'::jsonb::varchar(4)", "to_jsonb(c)::text", "'[]'::jsonb::text", "ARRAY[i, j]::text",
    `coalesce('[1,2]'::jsonb, '{}'::jsonb)::text`,
  ].map(value),
  // A jsonb subscript reads by key and from 0, an array subscript from 1; ROW(a, b) has
  // the fields f1, f2.
  ...[
    `('{"a": 1}'::jsonb)['a']::text`, "(jsonb_build_object('a', i, 'b', jsonb_build_array(j, c)))['b'][0]::text",
    "(to_jsonb(ARRAY[i, j]))[1]::text", `('{"a": [1, {"b": null}]}'::jsonb)['a'][1]['b']::text`,
    "('[1, 2, 3]'::jsonb)[-1]::text", "('[10, 20, 30, 40, 50, 60, 70, 80, 90]'::jsonb)[i]::text",
    "('[1, 2, 3]'::jsonb)['1']::text", `('{"1": "x"}'::jsonb)[1]::text`, "('[1, 2]'::jsonb)[NULL::int]::text",
    "(ARRAY[i, j, 3])[2]", "(ARRAY[i, j, 3])[2:3]::text", "('{4,5,6}'::int[])[1]",
    "(ROW(i, a)).f1", "(ROW(i, a, s)).f2 / 2", "(ROW(d, ts)).f2::text", "(ROW(i, NULL::int)).f2",
  ].map(value),
  "SELECT id FROM t WHERE (jsonb_build_array(i, j))[0] = to_jsonb(1)",
  // GREATEST and LEAST convert every argument to the common type before comparing.
  ...[
    "greatest(2, '10.0', 0.0)", "least(20, '3.5', 4.0)", "greatest(i, '7.5', 0.5)", "least(i, '100', big)",
    "greatest(i, '9')", "greatest('10', '9')", "greatest(a, '10', i)", "least(f, '0.25', i)",
    "greatest(d, '2024-03-10 12:00', ts)::text", "least('2024-01-01', ts)::text", "greatest(n, '5', 2.5)",
  ].map(value),
  // Concatenated arrays have one element type, the common type of both sides.
  ...[
    "(ARRAY[2147483647] || ARRAY[0.5])[1] + 1", "(ARRAY[i] || 0.5)[1] / 2", "(0.5 || ARRAY[i])[2] / 2",
    "(ARRAY[i] || ARRAY[f])[1] / 2", "(ARRAY[i] || ARRAY[]::numeric[])[1] / 2", "(ARRAY[i] || big)[1] + 2147483647",
    "(ARRAY[i] || ARRAY[j])[2] / 2", "(ARRAY[i] || ARRAY[j] || 0.5)[1] / 2", "(ARRAY[s] || ARRAY[c])[2]",
    "(ARRAY[i, j] || NULL::int)[2] / 2", `('[1]'::jsonb || '[2.5]'::jsonb)::text`,
    "(ARRAY[i, j] || NULL::int)::text", "(ARRAY[i] || NULL)::text", "(NULL::int[] || ARRAY[i, j])::text",
    "(n || ARRAY[i, j])::text", "(ARRAY[0.5] || n)::text",
  ].map(value),
  // A branch of COALESCE, CASE, GREATEST or LEAST that is an array element, a row field, a
  // scalar subquery, a bit operation or a recursive CTE column has its type like any other.
  ...[
    "coalesce((ARRAY[2147483647])[1], 0.0) + 1", "coalesce((ARRAY[i, j])[1], 0.5) / 2",
    "CASE WHEN flag THEN 1 ELSE (ARRAY[0.5, a])[1] END / 2", "CASE WHEN flag THEN (ARRAY[i, 2])[2] ELSE 0.5 END / 2",
    "coalesce(('{1,2}'::int[])[1], 0.5) / 2", "coalesce((ARRAY[i, 1] || ARRAY[2])[1], 0.5) / 2",
    "(ARRAY[[1, 2], [3, 0.5]])[1][1] / 2", "(ARRAY[[i, j], [3, 4]])[2][1] / 2",
    "(ARRAY[[i, j], [big, 4]])[1][1] + 2147483647", "ARRAY[[i, 2], [3, 0.5]]::text",
    "greatest((ARRAY[i, j])[2], 0.5) / 2", "CASE WHEN flag THEN 1 ELSE (ROW(i, a)).f2 END / 2",
    "coalesce((ROW(n, a)).f1, 0.5) / 2", "coalesce((SELECT max(i) FROM t), 0.5) / 2",
    "coalesce((SELECT a FROM t WHERE false), 1) / 2",
    "coalesce((SELECT t2.a FROM t t2 WHERE t2.id = t.id AND t2.id > 2), 1) / 2",
    "CASE WHEN flag THEN (SELECT 1) ELSE 0.5 END / 2", "greatest((SELECT min(j) FROM t), 0.5) / 2",
    "(SELECT max(i) FROM t) / 2", "coalesce((SELECT max(big) FROM t), 1) + 0.5",
    "CASE WHEN EXISTS (SELECT 1 FROM t WHERE id = 1) THEN (SELECT min(j) FROM t) ELSE 0.5 END / 2",
    "coalesce(i & 3, 0.5) / 2", "coalesce(big | 1, 0.5) / 2", "coalesce(i << 1, 0.5) / 4", "coalesce(i # j, 0.5) / 2",
    "coalesce(num_nulls(n, i), 0.5) / 2", "coalesce(array_position(ARRAY[7, 1], i), 0.5) / 2",
    "CASE WHEN flag THEN (ARRAY['a', s])[2] ELSE 'b' END", "coalesce((ARRAY[d])[1], ts)::text",
    "coalesce(~i, 0.5) / 2",
  ].map(value),
  "SELECT id, CASE WHEN id = 1 THEN 1 ELSE first_value(a) OVER (ORDER BY id) END / 2 AS v, CASE WHEN id = 1 THEN 1 ELSE last_value(a) OVER (ORDER BY id) END / 2 AS w FROM t",
  "SELECT id, CASE WHEN id = 1 THEN 1 ELSE nth_value(a, 1) OVER (ORDER BY id) END / 2 AS v, CASE WHEN id = 1 THEN 1 ELSE (array_agg(a) OVER (ORDER BY id))[1] END / 2 AS w FROM t",
  "SELECT j, CASE WHEN count(*) > 5 THEN (array_agg(a ORDER BY id))[1] ELSE 1 END / 2 AS v FROM t GROUP BY j",
  // Where one branch has no type the engine can tell (an element of a derived table's array column), the others decide.
  "SELECT q.j, coalesce((q.arr)[1], 0.5) / 2 AS v FROM (SELECT j, array_agg(i ORDER BY id) AS arr FROM t GROUP BY j) q",
  "SELECT j, coalesce((array_agg(i ORDER BY id))[1], 0.5) / 2 AS v FROM t GROUP BY j",
  "SELECT id, greatest((array_agg(i))[1], 0.5, 1) / 2 AS v, CASE WHEN id > 2 THEN (array_agg(big))[1] ELSE 0.5 END + 1 AS w FROM t GROUP BY id",
  "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n, coalesce(n, 0.5) / 2 AS v, CASE WHEN n = 1 THEN 1 ELSE n * 0.5 END / 2 AS w FROM r",
  "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT x / 2 AS v FROM (SELECT n FROM r UNION ALL SELECT 0.5) q(x)",
  "WITH RECURSIVE r(n, x) AS (SELECT 1, 0.5 UNION ALL SELECT n + 1, x * 2 FROM r WHERE n < 3) SELECT n, CASE WHEN n = 1 THEN 1 ELSE x END / 2 AS v FROM r",
  "SELECT x / 2 AS v FROM (SELECT (SELECT max(i) FROM t) AS x UNION ALL SELECT 0.5) q",
  "SELECT x / 2 AS v FROM (SELECT (ARRAY[i, 1])[1] AS x FROM t UNION ALL SELECT 0.5) q",
  // A computed timestamp column of a derived table or CTE keeps its type.
  "SELECT q.id, coalesce(q.d, q.x) - date '2023-12-31' AS v FROM (SELECT id, d, ts + interval '1 day' AS x FROM t) q",
  "SELECT q.id, coalesce(q.d, q.x)::text AS v, (q.x - q.d)::text AS w FROM (SELECT id, d, ts + interval '1 day' AS x FROM t) q",
  "WITH q AS (SELECT id, tz + interval '1 hour' AS z, ts FROM t) SELECT id, coalesce(ts, z)::text AS v, greatest(z, ts)::text AS w FROM q",
  "SELECT q.id, CASE WHEN q.id > 3 THEN q.d ELSE q.x END::text AS v FROM (SELECT id, d, max(ts) + interval '1 day' AS x FROM t GROUP BY id, d) q",
  // generate_series gives integers, bigints or numerics, as its arguments are.
  "SELECT t.id, x / 2 AS v FROM t, generate_series(5.0, 5.0) AS s(x)",
  "SELECT x / 2 AS v, x + 2147483647 AS w FROM generate_series(1::bigint, 3::bigint) AS s(x)",
  "SELECT x AS v, x / 3 AS w FROM generate_series(1.5, 3, 0.5) AS s(x)",
  "SELECT x / 2 AS v FROM generate_series(3, 1, -1) AS s(x)",
  "SELECT x AS v FROM generate_series(2147483646, 2147483647) AS s(x)",
  "SELECT coalesce(x, 0.5) / 2 AS v FROM generate_series(1, 3) AS s(x)",
  "SELECT x AS v FROM generate_series(1, 0) AS s(x)",
  // A value that is only written another way (an interval of -3 days as -72 hours) is a
  // change for a query that is kept in state, too.
  "SELECT t.id, t.iv AS v, t.a::text AS w FROM t CROSS JOIN (SELECT 1) q",
  "SELECT id, iv AS v FROM t ORDER BY id LIMIT 4",
  "SELECT t.id, t.iv AS v, q.c FROM t LEFT JOIN (SELECT 5 AS c) q ON q.c = t.id",
  "SELECT id, iv AS v, row_number() OVER (ORDER BY id) AS rn FROM t",
  "SELECT id, max(iv) AS v, max(a)::text AS w FROM t GROUP BY id",
  ...CONSTANT_FORM_CASES,
  ...PRINTED_VALUE_CASES,
  ...JSON_NUMBER_CASES,
  ...POWER_TYPE_CASES,
  // An IN list of reals beside a numeric: both sides are compared as double precision, so the
  // numeric 0.1 is not the real 0.1.
  ...["0.1 IN (0.1::real, 1::real)", "a IN (0.1::real, 2.5::real)", "a IN (r, 5)", "r IN (0.1, 2.5)"].map(value),
  // A list of eight or more literals beside an integer or text value is looked up in a set.
  // Every other list is compared item by item, with the types the items have.
  ...[
    "i IN (1, 2, 3, 4, 5, 6, 7, 8)", "i NOT IN (1, 2, 3, 4, 5, 6, 7, 8)", "i IN (1, 2, 3, 4, 5, 6, 7, NULL)",
    "i NOT IN (1, 2, 3, 4, 5, 6, 7, NULL)", "i IN (-7, 2, 3, 4, 5, 6, 30000, 9, 3000000000)",
    "big IN (1, 2, 3, 4, 5, 6, 7, 9007199254740993)", "big IN (1, 2, 3, 4, 5, 6, 7, 9007199254740992)",
    "big NOT IN (1, 2, 3, 4, 5, 6, 7, 8, NULL)", "i::bigint IN (1, 2, 3, 4, 5, 6, 9, 10, 7)",
    "i IN (1, 2, 3, 4, 5, 6, 8.0, 7.0)", "i IN (1, 2, 3, 4, 5, 6, 8, 7.0000000000000000000001)",
    "a IN (1, 2, 3, 4, 5, 6, 7, 0.1)", "a IN (1, 2, 3, 4, 5, 6, 7, 0.10)", "f IN (1, 2, 3, 4, 5, 6, 7, 0.5)",
    "r IN (1, 2, 3, 4, 5, 6, 7, 0.1)", "i IN ('7', '2', '3', '4', '5', '6', '1', '9')",
    "c IN ('apple', 'b', 'c', 'd', 'e', 'f', 'g', '')", "c NOT IN ('apple ', 'b', 'c', 'd', 'e', 'f', 'g', NULL)",
    "s IN ('Apple', 'banana', 'c', 'd', 'e', 'f', 'cherry pie', 'Zebra')", "i::text IN ('7', '8', '-7', '4', '5', '6', '07', '9')",
    "(i::text)::int IN (1, 2, 3, 4, 5, 6, 7, 8)",
    "d IN ('2024-1-31', '2024-02-29', '2020-01-01', '2020-01-02', '2020-01-03', '2020-01-04', '2020-01-05', '2020-01-06')",
    "tz IN ('2024-03-10 06:30:00+00', '2020-01-01', '2020-01-02', '2020-01-03', '2020-01-04', '2020-01-05', '2020-01-06', '2020-01-07')",
  ].map(value),
  ...[
    `u IN ('${UPPER_UUID}', 'b0eebc999c0b4ef8bb6d6bb9bd380a11', '${UPPER_UUID}', '${UPPER_UUID}', '${UPPER_UUID}', '${UPPER_UUID}', '${UPPER_UUID}', '${UPPER_UUID}')`,
    "tm IN ('16:5', '1:00', '2:00', '3:00', '4:00', '5:00', '6:00', '00:30')",
    "jb IN ('7', '1', '2', '3', '4', '5', '6', '[1e400, 2]')",
  ].map(kValue),
  "SELECT id FROM t WHERE i IN (1, 7, 8, 100, 30000, -1, 5, 6, 9) OR c IN ('apple ', 'b', 'c', 'd', 'e', 'f', 'g', 'h')",
  "SELECT id FROM t WHERE i NOT IN (1, 7, 8, 100, 30000, -1, 5, 6, 9)",
  // A quoted value or NULL in date/time arithmetic takes its type from the other side: added
  // to a timestamp it is an interval, taken from a timestamp, a date or a time it is one of
  // those, beside an interval it is an interval. The result has a type the branches of a
  // COALESCE or CASE and the columns of a subquery are converted to.
  "SELECT id, coalesce(date '2024-01-01', timestamp '2024-01-02' + '1 day') - date '2023-12-31' AS v FROM t",
  ...[
    "(coalesce(d, ts + '1 day') - date '2023-12-31')::text", "(coalesce(d, '1 day' + ts))::text", "(coalesce(d, tz + '1 day'))::text",
    "(coalesce(d, '1 day' + tz) - date '2023-12-31')::text", "(coalesce(ts - '2024-01-01', '1 hour'))::text",
    "(coalesce(tz - '2024-01-01', '1 hour'))::text", "(coalesce('2024-01-05' - ts, '1 hour'))::text",
    "coalesce(d - '2023-12-01', 0.5) / 2", "coalesce('2024-02-01' - d, 0.5) / 2", "coalesce(d - NULL, 0.5) / 2",
    "(coalesce(iv + '1 hour', '2 days'))::text", "(coalesce(iv - '1 hour', '2 days'))::text", "(coalesce('1 day' - iv, '2 days'))::text",
    "(coalesce('1 day' + iv, '2 days'))::text", "(coalesce(- iv, '2 days'))::text", "(coalesce(d, ts + NULL))::text",
    "(coalesce(ts - NULL, '1 hour'))::text", "(coalesce(iv + NULL, '1 hour'))::text",
    "(CASE WHEN id = 1 THEN d ELSE ts + '1 day' END - date '2023-12-31')::text", "(greatest(ts - '2024-01-01', '1 hour'))::text",
    "(lag(iv + '1 hour', 1, '2 days') OVER (ORDER BY id))::text", "(ARRAY[d] || (ts + '1 day'))::text",
    "(coalesce(d, (ts + '1 day') + '1 hour'))::text", "(coalesce(d, d + iv + '1 hour'))::text",
  ].map(value),
  "SELECT q.id, (q.v - date '2023-12-31')::text AS v, q.w::text AS w, q.x / 2 AS x FROM (SELECT id, coalesce(d, ts + '1 day') AS v, coalesce(ts - '2024-01-01', '1 hour') AS w, coalesce(d - '2023-12-01', 0.5) AS x FROM t) q",
  ...[
    "(coalesce(tm - '1:00', '2 days'))::text", "(coalesce('11:00' - tm, '2 days'))::text", "(coalesce(tm - time '09:00', '2 days'))::text",
    "(coalesce(tm + '1 hour', '9:5'))::text",
  ].map(kValue),
  // bit_and, bit_or and bit_xor are integers of their argument's width, so what is computed
  // from them, or picked beside them, has that type too. Of bit strings they are bit strings.
  "SELECT coalesce(2147483647, bit_and(big)) + 1 AS v, coalesce(2147483647, bit_or(big)) + 1 AS w, coalesce(2147483647, bit_xor(big)) + 1 AS x FROM t",
  ...[
    "bit_and(i)", "bit_or(i)", "bit_xor(i)", "bit_and(big)", "bit_or(big)::text", "bit_xor(big)", "bit_and(n)", "bit_or(n)",
    "coalesce(2147483647, bit_and(big)) + 1", "coalesce(bit_or(big), 2147483647) + 1", "coalesce(bit_xor(n), 2147483647)::bigint + 1",
    "bit_or(i) / 2.0", "coalesce(bit_and(i), 0.5) / 2", "bit_or(big) / 2", "bit_xor(i) / 2", "bit_or(i::smallint)",
    "bit_and(i::smallint) + 32767", "coalesce(bit_xor(i::smallint), 32767) + 1", "bit_and(i) FILTER (WHERE id <> 2)",
    "bit_or(DISTINCT i)", "bit_xor(DISTINCT big)", "bit_or(big ORDER BY id)", "CASE WHEN j = 1 THEN 2147483647 ELSE bit_or(big) END + 1",
    "nullif(bit_or(i), 7)", "greatest(bit_and(big), 2147483647) + 1", "bit_or(i + 1)", "bit_and(a::int)", "bit_or(i) + bit_and(big)",
    "max(i::smallint) - 100::smallint", "min(i::smallint) + 2::smallint", "bit_or(i::smallint) & 255::smallint",
  ].map(grouped),
  "SELECT q.j, q.v + 1 AS v, q.w / 2 AS w FROM (SELECT j, coalesce(2147483647, bit_and(big)) AS v, bit_or(i) AS w FROM t GROUP BY j) q",
  ...[
    "coalesce(2147483647, bit_and(big) OVER (PARTITION BY j)) + 1", "bit_or(i) OVER (ORDER BY id)", "bit_xor(big) OVER (ORDER BY id)",
    "bit_and(i) OVER (PARTITION BY j ORDER BY id)", "abs(i::smallint) + 100::smallint", "coalesce(i::smallint, 1::smallint) + 2::smallint",
    "lag(i::smallint) OVER (ORDER BY id) - 1::smallint", "nullif(i::smallint, 7::smallint) * 1::smallint",
  ].map(value),
  "SELECT bit_and(bt)::text AS v, bit_or(bt)::text AS w, bit_xor(bt)::text AS x FROM k",
  "SELECT (bit_or(bt) = '1111') AS v, (coalesce(bit_and(bt), '1111'))::text AS w, (bit_xor(bt) & B'0111')::text AS x FROM k",
  "SELECT (q.v & B'0111')::text AS a, (q.v = '1111') AS b, (q.w | '0001')::text AS c FROM (SELECT bit_or(bt) AS v, bit_and(bt) AS w FROM k) q",
  "SELECT bit_or(bt) FILTER (WHERE id > 1)::text AS v, bit_and(bt || bt)::text AS w, bit_xor(DISTINCT bt)::text AS x FROM k",
  ...["(bit_or(bt) OVER (ORDER BY id))::text", "(bit_and(bt) OVER ())::text", "(bit_xor(bt) OVER (ORDER BY id DESC))::text"].map(kValue),
  // `ARRAY[a, b]` over arrays is an array of one more dimension: its rows have the same
  // dimensions and one element type, and rows that are all NULL or empty make the empty array.
  ...[
    "ARRAY[ia, ia]::text", "cardinality(ARRAY[ia, ia])", "array_length(ARRAY[ia, ia], 1)", "array_length(ARRAY[ia, ia], 2)",
    "array_length(ARRAY[ia, ia], 3)", "ARRAY[ta, ta]::text", "cardinality(ARRAY[ta, ta])", "array_length(ARRAY[ta, ta], 2)",
    "cardinality(ARRAY[ua, ua])", "ARRAY[ua, ua]::text", "ARRAY[ia[1:1], na]::text", "(ARRAY[ia[1:1], na])[1][1] / 2",
    "(ARRAY[na, ia[1:1]])[2][1] / 2", "cardinality(ARRAY[ia[1:1], na])", "ARRAY[ARRAY[ia, ia], ARRAY[ia, ia]]::text",
    "cardinality(ARRAY[ARRAY[ia, ia], ARRAY[ia, ia]])", "array_length(ARRAY[ARRAY[ia, ia]], 3)", "ARRAY[NULL::int[], NULL]::text",
    "cardinality(ARRAY[NULL::int[], NULL::int[]])", "(ARRAY[ia, ia])[2][1] / 2", "cardinality(ARRAY[ia, ia] || ia)",
    "array_length(ARRAY[ia, ia] || ARRAY[ia], 1)", "cardinality(coalesce(ARRAY[ia, ia], ARRAY[ia]))",
    // The elements of a jsonb[] are not dimensions, also where they are JSON arrays.
    "cardinality(ARRAY[jb, jb])", "array_length(ARRAY[jb, jb], 1)", "array_length(ARRAY[jb, jb], 2)", "cardinality(ARRAY[jb] || jb)",
  ].map(kValue),
  "SELECT id, ARRAY[ia, NULL]::text AS v, cardinality(ARRAY[ia, NULL]) AS w FROM k WHERE id = 4",
  "SELECT id, ARRAY[ia, ARRAY[0.5, 1.5]]::text AS v, (ARRAY[ia, ARRAY[0.5, 1.5]])[1][1] / 2 AS w, (ARRAY[ARRAY[0.5, 1.5], ia])[2][1] / 2 AS x FROM k WHERE id = 1",
  "SELECT id, ARRAY[ia, '{7,8}']::text AS v, (ARRAY[ia, '{7,8}'])[2][1] / 2 AS w, ARRAY[ta, '{x,y}']::text AS x, ARRAY['{x,y}', ta]::text AS y FROM k WHERE id = 1",
  "SELECT q.id, cardinality(q.x) AS a, array_length(q.x, 2) AS b, q.x[1][1] / 2 AS c FROM (SELECT id, ARRAY[ia, ARRAY[0.5, 1.5]] AS x FROM k WHERE id = 1) q",
  ...[
    "ARRAY[[i, j], [j, i]]::text", "cardinality(ARRAY[[i, j], [j, i]])", "array_length(ARRAY[[i, j], [3, 4], [5, 6]], 1)",
    "array_length(ARRAY[[i, j, 1], [3, 4, 5]], 2)", "array_length(ARRAY[[i, j]], 3)", "cardinality(ARRAY[[[i], [j]], [[1], [2]]])",
    "array_length(ARRAY[[[i], [j]], [[1], [2]]], 3)", "ARRAY[[[[[[i]]]]]]::text", "cardinality(ARRAY[[[[[[i, j]]]]]])",
    "array_length(ARRAY[[i, j]], 0)", "array_length(ARRAY[i, j], 2)", "(ARRAY[[i, 2], [3, 0.5]])[1][1] / 2",
    "cardinality(ARRAY[[a, p], [p, a]])", "array_length(ARRAY[[d, d]], 2)", "cardinality(ARRAY[ARRAY[s, c], ARRAY[c, s]])",
  ].map(value),
  // DISTINCT in a collecting aggregate: Postgres finds duplicates by sorting, so the values come
  // in ascending order with one NULL last, whatever their type.
  ...[
    "array_agg(DISTINCT i)::text", "array_agg(DISTINCT big)::text", "array_agg(DISTINCT f)::text", "array_agg(DISTINCT d)::text",
    "array_agg(DISTINCT ts)::text", "array_agg(DISTINCT tz)::text", "array_agg(DISTINCT iv)::text", "array_agg(DISTINCT flag)::text",
    "array_agg(DISTINCT c)::text", "string_agg(DISTINCT c, ',')", "jsonb_agg(DISTINCT i)::text", "jsonb_agg(DISTINCT f)::text",
    "array_agg(DISTINCT i ORDER BY i DESC)::text", "(array_agg(DISTINCT n) FILTER (WHERE id < 4))::text", "array_agg(DISTINCT i / 2.0)::text",
    "array_agg(DISTINCT coalesce(i, 0.5))::text", "string_agg(DISTINCT i::text, '-')", "array_agg(DISTINCT r)::text",
  ].map(grouped),
  "SELECT array_agg(DISTINCT i)::text AS v, array_agg(DISTINCT a::float8)::text AS w, jsonb_agg(DISTINCT big)::text AS x, count(DISTINCT iv) AS y FROM t",
  "SELECT array_agg(DISTINCT u)::text AS v, array_agg(DISTINCT tm)::text AS w, array_agg(DISTINCT bt)::text AS x, array_agg(DISTINCT by)::text AS y FROM k",
  // ntile takes an integer, a quoted one too; a NULL count gives NULLs.
  "SELECT id, ntile(2) OVER (ORDER BY id) AS a, ntile(NULL) OVER (ORDER BY id) AS b, ntile('3') OVER (ORDER BY id) AS c, ntile(2000000000) OVER (ORDER BY id) AS e FROM t",
  "SELECT id, ntile(n) OVER (PARTITION BY id) AS v, ntile(2::smallint) OVER (ORDER BY id) AS w FROM t WHERE n > 0",
  // BETWEEN SYMMETRIC with a NULL bound is unknown unless the other bound already decides it.
  ...[
    "i BETWEEN SYMMETRIC NULL AND 3", "i NOT BETWEEN SYMMETRIC 3 AND NULL", "a BETWEEN SYMMETRIC p AND i", "a NOT BETWEEN SYMMETRIC big AND NULL",
    "c BETWEEN SYMMETRIC 'c' AND 'B'", "d BETWEEN SYMMETRIC '2030-01-01' AND '2020-01-01'", "iv BETWEEN SYMMETRIC '2 days' AND '1 hour'",
    "f BETWEEN SYMMETRIC 'NaN' AND 0", "big BETWEEN SYMMETRIC 9007199254740993 AND i", "i BETWEEN SYMMETRIC j AND NULL",
    "ts NOT BETWEEN SYMMETRIC d AND NULL", "a BETWEEN SYMMETRIC NULL AND NULL",
  ].map(value),
  filter("i NOT BETWEEN SYMMETRIC j AND NULL"),
  filter("(a BETWEEN SYMMETRIC NULL AND p) IS NULL"),
  // A NULL array element equals nothing, also in an array that an expression builds.
  ...[
    "ia @> ARRAY[NULL]::int[]", "ia @> '{1,NULL}'", "ia && ARRAY[NULL]::int[]", "ia && ARRAY[NULL, 1]", "ia <@ ia", "ia <@ ARRAY[1, 2, NULL]",
    "ia @> '{}'", "(ia || NULL::int) <@ (ia || NULL::int)", "(ia || NULL::int) && ia", "coalesce(ia, ARRAY[NULL]::int[]) <@ ARRAY[1, 2, 3]",
    "ia[1:2] <@ ARRAY[1, 2, 3]", "ta @> ARRAY[NULL]::text[]", "na <@ (na || NULL::numeric)", "jb @> '[null]'", "ua <@ (NULL::uuid || ua)",
  ].map(kValue),
  // A shift keeps the type of its left side: a smallint wraps at 16 bits, a bigint at 64.
  ...[
    "(i % 100)::smallint << 14", "(i % 100)::smallint >> 1", "((i % 100)::smallint << 10) + 1", "(i % 100)::smallint << 20", "big << 70", "big >> 65",
    "1::bigint << 63", "i << 33", "i >> 33", "coalesce((i % 100)::smallint << 9, 0) + 32767",
  ].map(value),
  // The column of unnest has the element type of its array, like a column of a table; an
  // array of arrays hands out the elements of every dimension.
  "SELECT coalesce(0.10000000000000001, x) = 0.1 AS v FROM unnest(ARRAY[0.5::float8]) AS u(x)",
  "SELECT x, coalesce(2147483647, x) + 1 AS b FROM unnest(ARRAY[9007199254740993, 5]) AS u(x)",
  "SELECT x, coalesce(2147483647, x) + 1 AS b, x / 2 AS h FROM unnest(ARRAY[7, 5]::bigint[]) AS u(x)",
  "SELECT x, x / 2 AS h, coalesce(x, 0.5) / 2 AS w FROM unnest(ARRAY[[1, 2], [3, 4]]) AS u(x)",
  "SELECT x, x / 2 AS h FROM unnest(ARRAY[1, 2] || 0.5) AS u(x)",
  "SELECT k.id, x, x / 2 AS h, coalesce(x, 0.5) / 2 AS w FROM k, LATERAL unnest(k.ia) AS u(x)",
  `SELECT k.id, x, x = '${UPPER_UUID}' AS b FROM k, LATERAL unnest(k.ua) AS u(x)`,
  "SELECT k.id, x, x / 2 AS h, coalesce(0.10000000000000001, x::float8) = 0.1 AS v FROM k, LATERAL unnest(k.na) AS u(x)",
  "SELECT k.id, x, x || '!' AS b FROM k, LATERAL unnest(k.ta) AS u(x)",
  "SELECT k.id, x::text AS x, (x -> 0)::text AS a, (x || '[2]')::text AS c FROM k, LATERAL unnest(ARRAY[k.jb, '[true]']) AS u(x) WHERE k.jb IS NOT NULL",
  // jsonb prints an object's members with a shorter name first, whatever order they were written
  // or built in, and the same after the row was stored and read back for a later change.
  "SELECT k.id, l.x::text AS v FROM k, LATERAL (SELECT k.jb AS x) l",
  "SELECT k.id, l.x::text AS v, (l.x -> 'u')::text AS u FROM k, LATERAL (SELECT k.jb || '{\"zz\": 1, \"e\": 2}' AS x) l",
  kValue("jsonb_build_object('bb', 1, 'a', 2, 'c', id)::text"),
  kValue("jsonb_build_object('é', 1, 'zz', 2, 'z', id, '', 4, 'Z', 5)::text"),
  kValue("('{\"bb\":1,\"a\":2,\"c\":{\"yy\":1,\"x\":[{\"qq\":1,\"p\":2}]}}'::jsonb)::text"),
  kValue("(jb || '{\"zz\":1,\"e\":1}')::text"),
  kValue("('{\"bb\":1,\"a\":2}'::jsonb -> 'missing' IS NULL)::text || (jsonb_build_object('bb', 1, 'a', id) ->> 'a')"),
  kValue("jsonb_build_object('bb', jb, 'a', 2) #>> '{bb}'"),
  kValue("to_jsonb(jb)::text"),
  kValue("jsonb_build_array(jsonb_build_object('bb', 1, 'a', id), jb)::text"),
  "SELECT id, jsonb_agg(jsonb_build_object('bb', id, 'a', 2))::text AS v, jsonb_agg(jb)::text AS w FROM k GROUP BY id",
  "SELECT (id > 2) AS g, jsonb_agg(jsonb_build_object('bb', id, 'a', 2) ORDER BY id)::text AS v FROM k GROUP BY (id > 2)",
  "SELECT k.id, (SELECT coalesce(max(x), 0.5) / 2 FROM unnest(k.ia) AS u(x)) AS s FROM k",
  "SELECT t.id, x, coalesce(0.10000000000000001, x) = 0.1 AS v FROM t, LATERAL unnest(ARRAY[t.f, t.f + 1]) AS u(x) WHERE t.f < 1e100",
  "SELECT t.id, x, coalesce(2147483647, x) + 1 AS b FROM t, LATERAL unnest(ARRAY[t.big, 1]) AS u(x) WHERE t.big > 1",
  "SELECT t.id, x, x / 2 AS h FROM t, LATERAL unnest(ARRAY[[t.i, t.j + 1000000], [t.i + 2000000, t.j + 3000000]]) AS u(x) WHERE t.i <> t.j",
  // The columns of a LATERAL subquery keep their types.
  "SELECT t.id, coalesce(0.10000000000000001, l.x) = 0.1 AS v, coalesce(2147483647, l.b) + 1 AS w FROM t, LATERAL (SELECT t.f + 0 AS x, t.big AS b) l",
  // A jsonb scalar is stored as an array of one element, so element 0 or -1 of it is the
  // scalar (not so for json, nor for #>). A JSON string has no members, whatever its text reads as;
  // a text key names no array element and an integer no member.
  ...[
    "(to_jsonb(c) -> 0)::text", "(to_jsonb(c) -> -1)::text", "(to_jsonb(c) -> 1)::text", "to_jsonb(c) ->> 0", "(to_jsonb(i) -> 0)::text",
    "to_jsonb(flag) ->> -1", "(to_json(c) -> 0)::text", "to_json(i) ->> 0", "(to_jsonb(c) #> '{0}')::text", "to_jsonb(c) #>> '{0}'",
    "(to_jsonb('[1,2]'::text) -> 0)::text", "(to_jsonb('[1,2]'::text) -> 1)::text", `(to_jsonb('{"a":1}'::text) -> 'a')::text`,
    "to_jsonb('[1,2]'::text) #>> '{1}'", "(jsonb_build_array(i, j) -> '0')::text", "(jsonb_build_object('0', i) -> 0)::text",
    "(jsonb_build_object('0', i) -> '0')::text", "((to_jsonb(i) -> 0) -> 0)::text", "(jsonb_build_array(i) -> 0 -> 0)::text",
    "('null'::jsonb -> 0)::text", "'null'::jsonb ->> 0", "(to_json('[1,2]'::text) -> 0)::text", "(jsonb_build_array(i, j) -> j)::text",
    "(jsonb_build_object('a', i) - 'b')::text", "(jsonb_build_array(c, 'x') - 'x')::text", "(jsonb_build_array(c, i) - 'zzz')::text",
    "(jsonb_build_array(c, i) - 5)::text", "(jsonb_build_object('a', i, 'b', c) - ARRAY['a', 'z'])::text",
  ].map(value),
  // Window aggregates over a frame that starts at the first row are computed in one pass,
  // with the types and the exact sums of the aggregates themselves.
  ...[
    "sum(i) OVER (ORDER BY id)", "avg(i) OVER (ORDER BY id)", "count(i) OVER (ORDER BY id)", "count(*) OVER (ORDER BY id)",
    "min(i) OVER (ORDER BY id)", "max(i) OVER (ORDER BY id DESC)", "sum(big) OVER (ORDER BY id)", "avg(big) OVER (ORDER BY id)",
    "max(big) OVER (ORDER BY id)", "sum(a) OVER (ORDER BY id)", "avg(a) OVER (ORDER BY id)", "sum(p) OVER (ORDER BY id DESC)",
    "min(p) OVER (ORDER BY id)", "sum(f) OVER (ORDER BY id)", "avg(f) FILTER (WHERE f < 1e100) OVER (ORDER BY id)", "max(f) OVER (ORDER BY id)",
    "sum(g) OVER (ORDER BY id)", "avg(r) OVER (ORDER BY id)", "sum(i + a) OVER (ORDER BY id)", "sum(i + f) OVER (ORDER BY id)",
    "(sum(iv) OVER (ORDER BY id))::text", "(max(iv) OVER (ORDER BY id))::text", "min(d) OVER (ORDER BY id)",
    "max(ts) OVER (ORDER BY id)", "min(tz) OVER (ORDER BY id DESC)", "max(c) OVER (ORDER BY id)", "min(c) OVER (ORDER BY id DESC)",
    "bool_and(flag) OVER (ORDER BY id)", "bool_or(flag) OVER (ORDER BY id)", "every(flag) OVER (ORDER BY id DESC)",
    "sum(i) FILTER (WHERE j <> 2) OVER (ORDER BY id)", "count(*) FILTER (WHERE flag) OVER (ORDER BY id)",
    "avg(a) FILTER (WHERE a < 2) OVER (ORDER BY id)", "sum(i) OVER (ORDER BY j)", "avg(a) OVER (ORDER BY j)",
    "count(*) OVER (ORDER BY j)", "max(big) OVER (ORDER BY j DESC)", "sum(i) OVER (PARTITION BY j ORDER BY id)",
    "avg(a) OVER (PARTITION BY j ORDER BY id)", "sum(a) OVER ()", "avg(i) OVER (PARTITION BY j)",
    "sum(i) OVER (ORDER BY id ROWS UNBOUNDED PRECEDING)", "sum(a) OVER (ORDER BY j, id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
    "sum(i) OVER (ORDER BY j RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
    "avg(big) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
    "sum(i) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING)",
    "sum(i) OVER (ORDER BY id) / 2", "avg(i) OVER (ORDER BY id) * 2", "count(*) OVER (ORDER BY id) / 2",
    "(sum(a) OVER (ORDER BY id))::text", "sum(i) OVER (ORDER BY id) + 0.5", "coalesce(sum(n) OVER (ORDER BY id), 0.5) / 2",
  ].map(value),
];

const REFUSED: Array<[string, RegExp]> = [
  // Only a JSON number converts to a number type and only a JSON boolean to boolean.
  [value("to_jsonb(c)::int"), /cannot cast jsonb string to type integer/],
  [value("to_jsonb(flag)::int"), /cannot cast jsonb boolean to type integer/],
  [value("to_jsonb(i)::bool"), /cannot cast jsonb numeric to type boolean/],
  [value("jsonb_build_array(i)::numeric"), /cannot cast jsonb array to type numeric/],
  [value("jsonb_build_object('k', i)::float8"), /cannot cast jsonb object to type double precision/],
  [value("to_jsonb(i)::date"), /cannot cast type jsonb to date/],
  [value("jsonb_build_array(i)::int[]"), /cannot cast type jsonb to/],
  [value("array_position(ARRAY[i], '7.5')"), /invalid input syntax for type integer/],
  [value("array_position(ARRAY[d], 'junk')"), /invalid input syntax for type date/],
  [value("(ARRAY[iv, 'junk'])::text"), /invalid input syntax for type interval/],
  [value("(ARRAY[flag, 'maybe'])::text"), /invalid input syntax for type boolean/],
  ["SELECT id, (ARRAY[tm, 'junk'])::text AS v FROM k", /invalid input syntax for type time/],
  // array || 'literal': what is not an array of the other side's type is Postgres' own error.
  [value("(ARRAY[i] || '5')::text"), /malformed array literal: \\"5\\"/],
  [value("(ARRAY[c] || 'b')::text"), /malformed array literal: \\"b\\"/],
  [value("(ARRAY[i, j] || '{2.5}')::text"), /invalid input syntax for type integer: \\"2.5\\"/],
  ["SELECT id, (ta || 'z')::text AS v FROM k", /malformed array literal: \\"z\\"/],
  ["SELECT id, (ua || '{junk}')::text AS v FROM k", /invalid input syntax for type uuid/],
  // Arrays whose dimensions do not fit, and an element beside a two-dimensional array.
  [value("(ARRAY[[i, j]] || ARRAY[1, 2, 3])::text"), /cannot concatenate incompatible arrays/],
  [value("(ARRAY[[i, j]] || ARRAY[[[1, 2, 3]]])::text"), /cannot concatenate incompatible arrays/],
  [value("(ARRAY[[i, j]] || 5)::text"), /argument must be empty or one-dimensional array/],
  [value("(5 || ARRAY[[i, j]])::text"), /argument must be empty or one-dimensional array/],
  // ARRAY(SELECT ...) takes one column.
  [value("(ARRAY(SELECT i, a FROM t t2 WHERE t2.id = 1))::text"), /subquery must return only one column/],
  // Postgres does not choose between the prefix minus of numbers and the one of intervals
  // for a quoted value, and has no sign for text or prefix plus for an interval.
  // A quoted value that is not one of the type beside it.
  [value("lag(flag, 1, 'maybe') OVER (ORDER BY id)"), /invalid input syntax for type boolean/],
  [value("(greatest(iv, 'soon'))::text"), /invalid input syntax for type interval/],
  ["SELECT id, lag(u, 1, 'junk') OVER (ORDER BY id) AS v FROM k", /invalid input syntax for type uuid/],
  ["SELECT id, greatest(tm, 'junk') AS v FROM k", /invalid input syntax for type time/],
  [value("mod('7', '2')"), /is not unique/],
  [value("date_trunc('day', NULL)"), /function date_trunc\(unknown, unknown\) is not unique/],
  [value("date_trunc('day', '2024-01-02 10:00')"), /function date_trunc\(unknown, unknown\) is not unique/],
  // There is no || for a number beside a date or a timestamp.
  [value("(ARRAY[i] || ARRAY[ts])::text"), /operator does not exist: integer\[\] \|\| timestamp without time zone\[\]/],
  [value("(ARRAY[d] || i)::text"), /operator does not exist: date\[\] \|\| integer/],
  [value("(ARRAY[d] || NULL::int[])::text"), /operator does not exist: date\[\] \|\| integer\[\]/],
  [value("-'1'"), /operator is not unique: - unknown/],
  [value("i - -'1'"), /operator is not unique: - unknown/],
  [value("- NULL"), /operator is not unique: - unknown/],
  [value("+ c"), /operator does not exist: \+ text/],
  [value("- s"), /operator does not exist: - text/],
  [value("@ c"), /operator does not exist: @ text/],
  [value("+ iv"), /operator does not exist: \+ interval/],
  // Its comparisons take two arrays of one type: there is no integer[] = numeric[].
  [value("ARRAY[i] = ARRAY[a]"), /operator does not exist: integer\[\] = numeric\[\]/],
  [value("ARRAY[a] = ARRAY[f]"), /operator does not exist: numeric\[\] = double precision\[\]/],
  [value("ARRAY[i] < ARRAY[big]"), /operator does not exist: integer\[\] < bigint\[\]/],
  [value("ARRAY[f] = ARRAY[0.5]"), /operator does not exist: double precision\[\] = numeric\[\]/],
  [value("ARRAY[a] IN (SELECT ARRAY[f] FROM t t2)"), /operator does not exist: numeric\[\] = double precision\[\]/],
  [value("ARRAY[i] IN (ARRAY[1], ARRAY[2.0])"), /operator does not exist: integer\[\] = numeric\[\]/],
  [value("ARRAY[i] NOT IN (ARRAY[1.0])"), /operator does not exist: integer\[\] <> numeric\[\]/],
  [value("ARRAY[i] IS DISTINCT FROM ARRAY[a]"), /operator does not exist: integer\[\] = numeric\[\]/],
  [value("nullif(ARRAY[i], ARRAY[1.0])::text"), /operator does not exist: integer\[\] = numeric\[\]/],
  [value("ARRAY[d] = ARRAY[ts]"), /operator does not exist: date\[\] = timestamp without time zone\[\]/],
  [value("ARRAY[i] @> ARRAY[a]"), /operator does not exist: integer\[\] @> numeric\[\]/],
  [value("(ARRAY[i], 2) = (ARRAY[1.0], 2)"), /operator does not exist: integer\[\] = numeric\[\]/],
  ["SELECT id, ia = na AS v FROM k", /operator does not exist: integer\[\] = numeric\[\]/],
  // jsonb -: errors of Postgres' own, and the operand types it has no operator for.
  [value("(to_jsonb(n) - 'a')::text"), /cannot delete from scalar/],
  [value("(jsonb_build_object('a', i) - 1)::text"), /cannot delete from object using integer index/],
  [value("(jsonb_build_array(i) - big)::text"), /operator does not exist: jsonb - bigint/],
  [value("(jsonb_build_array(i) - jsonb_build_array(i))::text"), /operator does not exist: jsonb - jsonb/],
  [value("i + 2147483647"), /out of range/],
  [filter("i + 2147483647 > 0"), /out of range/],
  [value("big * 4"), /out of range/],
  [value("10 / (i - 7)"), /division by zero/],
  [value("s::int"), /invalid input syntax/],
  [value("p::numeric(5,2)"), /numeric field overflow/],
  [value("a::numeric(2,3)"), /numeric field overflow/],
  [value("f::real"), /out of range/],
  [value("r::int"), /out of range/],
  [value(`s COLLATE "de-DE-x-icu"`), /collat/i],
  [value("d + ts"), /./],
  [value("to_char(d, 'YYYY')"), /to_char/],
  [value("trunc('2.5')"), /not unique/],
  [value("'1e-46'::real"), /1e-46.+ is out of range for type real/],
  [value("'-7e-46'::real"), /out of range for type real/],
  [value("'1e-400'::float8"), /1e-400.+ is out of range for type double precision/],
  [value("'2.4e-324'::float8"), /out of range for type double precision/],
  [value("'1e400'::float8"), /1e400.+ is out of range for type double precision/],
  [value("f + '1e-400'"), /out of range for type double precision/],
  [value("'2.5' * j"), /invalid input syntax for type integer/],
  [value("a::numeric(5,-1001)"), /NUMERIC scale -1001 must be between -1000 and 1000/],
  [value("a::numeric(5,-100000000)"), /NUMERIC scale/],
  [value("a::numeric(5,1001)"), /NUMERIC scale/],
  [value("a::numeric(1001,2)"), /NUMERIC precision/],
  [value("s::char(10485761)"), /length for type char cannot exceed 10485760/],
  [value("s::varchar(0)"), /length for type varchar must be at least 1/],
  [value("abs('x')"), /invalid input syntax for type double precision/],
  [value("array_position(ARRAY[i, j], 1, NULL)"), /initial position must not be null/],
  [value("array_position(ARRAY[[i, j], [j, i]], 1)"), /multidimensional arrays/],
  [value("'2024-01-01 25:00:00'::date"), /invalid input syntax for type date/],
  [value("'2024-01-01 12:61:00'::date"), /invalid input syntax for type date/],
  [value("'2024-01-01 24:00:01'::date"), /invalid input syntax for type date/],
  [value("'2024-01-01 12:00:00+16'::date"), /invalid input syntax for type date/],
  [value("d = '2024-01-31 12:00:00+25'"), /invalid input syntax for type date/],
  [value("'2024-01-01 12:00:00+16'::timestamp"), /invalid input syntax for type timestamp/],
  ["SELECT x FROM generate_series(1.5::float8, 3) AS s(x)", /does not exist/],
  // Subscripts and fields Postgres rejects were answered with NULL.
  [value("('[1, 2]'::json)[0]"), /cannot subscript type json/],
  [value("('[1, 2]'::jsonb)[0:1]"), /does not support slices/],
  [value("('[1, 2]'::jsonb)[1.5]"), /subscript/],
  [value("(i)[1]"), /cannot subscript/],
  [value("(s)[1]"), /cannot subscript/],
  [value("(ROW(i, a)).x"), /could not identify column/],
  [value(`('{"a": 1}'::jsonb).a`), /not a composite type/],
  ["SELECT id, (ROW(i, a)).* FROM t", /Unsupported expression/],
  ["SELECT x FROM generate_series(1, 3, 0) AS s(x)", /step size cannot equal zero/],
  // The order of jsonb arrays and objects is not computed (shape filters refuse it too).
  [value("jsonb_build_array(i) < '[1]'"), /jsonb arrays and objects/],
  [value("jsonb_build_object('k', i) >= '{}'"), /jsonb arrays and objects/],
  [value("to_jsonb(i) < jsonb_build_array(j)"), /jsonb arrays and objects/],
  [value("to_jsonb(i) = 'nope'"), /invalid input syntax for type json/],
  [value("coalesce(to_jsonb(n), 'nope')::text"), /invalid input syntax for type json/],
  // Constants beside a uuid, time, bytea or array column that Postgres rejects, or that it
  // reads by rules the engine does not follow: refused when the query is created, also where
  // no row reaches the comparison.
  [kFilter("u = 'x'"), /invalid input syntax for type uuid/],
  [kFilter("tm = '25:00'"), /out of range/],
  [kFilter("tm = '16:05+023'"), /a form live queries do not read/],
  [kFilter("id = 99 AND tm = '16:05+023'"), /a form live queries do not read/],
  [kFilter("tm = '4:05 PM-8'"), /a form live queries do not read/],
  [kFilter("tm = '16:05:00.1234567'"), /a form live queries do not read/],
  [kFilter("tmz = '16:05+02:3'"), /a form live queries do not read/],
  [kFilter("tmz < '17:00'"), /timetz/],
  [kFilter("ia = '[0:1]={1,2}'"), /explicit bounds/],
  [kFilter("id = 99 AND ia = ANY ('[0:1]={{1,2}}')"), /could not find array type/],
  [kFilter("ta = '{a,}'"), /malformed array literal/],
  [kFilter("ia = ANY ('{{1,2},{3,4}}')"), /could not find array type/],
  [kFilter("ia = '{1,x}'"), /invalid input syntax for type integer/],
  [kFilter("by = '\\x4'"), /invalid hexadecimal/],
  [kValue("tm::time(3)"), /with a precision/],
  [`SELECT id, ts::time AS v FROM t`, /to time is not supported/],
  // What Postgres computes from a time, a bytea value or a bit string and the engine does not
  // is refused, as is what Postgres itself rejects: nothing is computed from the text the
  // value is held as.
  [kValue("tm * 2"), /operator \* on a value of type time/],
  [kValue("tm + tm"), /operator \+ on a value of type time/],
  [kValue("tmz - tmz"), /operator - on a value of type timetz/],
  [kValue("date '2024-01-01' + tmz"), /operator \+ on a value of type timetz/],
  [kValue("tm + 1"), /operator \+ on a value of type time/],
  [kValue("substring(by from 1 for 1)"), /function substring\(bytea\) is not supported/],
  [kValue("position('\\x41'::bytea in by)"), /function position\(bytea\) is not supported/],
  [kValue("upper(by)"), /function upper\(bytea\) is not supported/],
  [kValue("length(tm)"), /function length\(time\) is not supported/],
  [kValue("left(u, 3)"), /function left\(uuid\) is not supported/],
  [kValue("substr(bt, 1, 2)"), /function substr\(bit\) is not supported/],
  [kValue("by LIKE 'A%'"), /operator LIKE on a value of type bytea/],
  [kValue("tm ~ '^16'"), /operator ~ on a value of type time/],
  [kValue("by + 1"), /operator \+ on a value of type bytea/],
  [kValue("bt & vb"), /cannot AND bit strings of different sizes/],
  [kValue("bt | B'1'"), /cannot OR bit strings of different sizes/],
  [kValue("bt + 1"), /operator \+ on a value of type bit/],
  [kValue("tm::int"), /cannot cast type time to int4/],
  [kValue("u::bytea"), /cannot cast type uuid to bytea/],
  [kValue("vb::int"), /cannot cast type varbit to int4/],
  [kValue("by::int"), /cannot cast type bytea to int4/],
  [kValue("X'1FFFFFFFF'::int"), /integer out of range/],
  // A json value holding a number no numeric can hold: nothing is computed from it.
  [kValue("jx ->> 'small'"), /holds a number outside the range of numeric/],
  [kFilter("jx IS NOT NULL"), /holds a number outside the range of numeric/],
  [kValue("jx::text"), /holds a number outside the range of numeric/],
  // The order of two timetz values is not the order of their text, also when computed.
  [kFilter("tmz + interval '1 hour' < '17:00+00'"), /timetz/],
  [kFilter("tm::timetz < '17:00+00'"), /timetz/],
  [kFilter("bt = '1012'"), /is not a valid binary digit/],
  [kFilter("bt = 'xg'"), /is not a valid hexadecimal digit/],
  [`SELECT id FROM t WHERE id IN (SELECT id FROM k WHERE tm = '16:05+023')`, /a form live queries do not read/],
  // Postgres has bit_and, bit_or and bit_xor for integers and bit strings only.
  [grouped("bit_and(a)"), /function bit_and\(numeric\) does not exist/],
  [grouped("bit_or(s)"), /function bit_or\(text\) does not exist/],
  [grouped("bit_xor(f)"), /function bit_xor\(double precision\) does not exist/],
  [grouped("bit_xor('5')"), /function bit_xor\(unknown\) is not unique/],
  [grouped("bit_or(NULL)"), /function bit_or\(unknown\) is not unique/],
  ["SELECT bit_or(u) AS v FROM k", /function bit_or\(uuid\) does not exist/],
  ["SELECT bit_and(vb)::text AS v FROM k", /cannot AND bit strings of different sizes/],
  // A smallint computed from smallints overflows as one, also through a function or a choice.
  [grouped("bit_or(i::smallint) + 32767::smallint"), /smallint out of range/],
  [grouped("max(i::smallint) + 32767::smallint"), /smallint out of range/],
  [value("abs(i::smallint) + 32767::smallint"), /smallint out of range/],
  [value("coalesce(i::smallint, 1::smallint) * 32767::smallint"), /smallint out of range/],
  [value("greatest(i::smallint, 5::smallint) + 32767::smallint"), /smallint out of range/],
  // The rows of an array of arrays have the same dimensions, and six dimensions are the most.
  [value("ARRAY[[[[[[[i]]]]]]]::text"), /number of array dimensions \(7\) exceeds the maximum allowed \(6\)/],
  // unnest takes an array: Postgres has none for a quoted literal, a jsonb value or a number.
  ["SELECT x FROM unnest('{1,2,3}') AS u(x)", /function unnest\(unknown\) is not unique/],
  ["SELECT x FROM unnest(NULL) AS u(x)", /function unnest\(unknown\) is not unique/],
  ["SELECT k.id, x FROM k, LATERAL unnest(k.jb) AS u(x)", /function unnest\(jsonb\) does not exist/],
  ["SELECT x FROM unnest(5) AS u(x)", /function unnest\(integer\) does not exist/],
  ["SELECT t.id, x FROM t, LATERAL unnest(t.a) AS u(x)", /function unnest\(numeric\) does not exist/],
  ["SELECT t.id, x FROM t, LATERAL unnest(t.d) AS u(x)", /function unnest\(date\) does not exist/],
  // ntile has no bigint, numeric or float8 form.
  [value("ntile(0) OVER (ORDER BY id)"), /argument of ntile must be greater than zero/],
  [value("ntile(coalesce(big, 2)) OVER (ORDER BY id)"), /function ntile\(bigint\) does not exist/],
  [value("ntile(2.5) OVER (ORDER BY id)"), /function ntile\(numeric\) does not exist/],
  [value("ntile(coalesce(f, 2)) OVER (ORDER BY id)"), /function ntile\(double precision\) does not exist/],
  [value("ntile('x') OVER (ORDER BY id)"), /invalid input syntax for type integer/],
  [value("ARRAY[[i, j], [1]]::text"), /multidimensional arrays must have array expressions with matching dimensions/],
  [kValue("ARRAY[ia, na]::text"), /multidimensional arrays must have array expressions with matching dimensions/],
  [kValue("ARRAY[ia, NULL]::text"), /multidimensional arrays must have array expressions with matching dimensions/],
  [kValue("ARRAY[ARRAY[ia, ia], ia]::text"), /multidimensional arrays must have array expressions with matching dimensions/],
  ["SELECT id, ARRAY[ia, '{}']::text AS v FROM k WHERE id = 1", /multidimensional arrays must have array expressions with matching dimensions/],
  ["SELECT id, ARRAY[ia, '{7,8,9}']::text AS v FROM k WHERE id = 1", /multidimensional arrays must have array expressions with matching dimensions/],
];

const SUITES: Record<string, Suite> = {
  'a database with the "C" collation': {
    databaseOptions: `LOCALE 'C'`,
    answered: [
      ...ANSWERED,
      // The database default orders text by code point, so the engine computes it.
      value("s < 'b'"),
      filter("s > 'B'"),
      top("s NULLS LAST, id LIMIT 3"),
      top("s DESC NULLS LAST LIMIT 3"),
      grouped("min(s)"),
      grouped("max(s)"),
      grouped("array_agg(DISTINCT s)::text"),
      "SELECT string_agg(DISTINCT s, ',') AS v FROM t",
      "SELECT id, s FROM t ORDER BY s",
      // COLLATE "default" is the database's collation, which orders by code point here.
      value(`s COLLATE "default" < 'b'`),
      value(`c COLLATE "default" < 'b'`),
      top(`s COLLATE "default" NULLS LAST, id LIMIT 3`),
      grouped(`min(s COLLATE "default")`),
      // Two jsonb strings are ordered as text of the database's collation.
      value(`to_jsonb(c) < '"b"'`),
      value("to_jsonb(s) >= to_jsonb(c)"),
      value(`jsonb_build_object('k', s) -> 'k' BETWEEN '"B"' AND '"c"'`),
    ],
    refused: REFUSED,
  },
  "a database with a language collation": {
    databaseOptions: `LOCALE_PROVIDER icu ICU_LOCALE 'en-US' LOCALE 'C'`,
    answered: [
      // What does not depend on text order is answered as before.
      value("a + 0.2"),
      value("s = 'apple'"),
      value("s || '!'"),
      filter("s = 'apple'"),
      grouped("count(s)"),
      top("a, id LIMIT 3"),
      // COLLATE "C", written in the query or on the column, is computed.
      value(`s COLLATE "C" < 'b'`),
      value("c < 'b'"),
      filter("c > 'B'"),
      filter(`s COLLATE "C" > 'B'`),
      top("c NULLS LAST, id LIMIT 3"),
      top(`s COLLATE "C" DESC NULLS LAST LIMIT 3`),
      grouped("min(c)"),
      grouped(`max(s COLLATE "C")`),
      grouped("array_agg(DISTINCT c)::text"),
      `SELECT string_agg(DISTINCT s COLLATE "C", ',') AS v, array_agg(DISTINCT s COLLATE "C")::text AS w FROM t`,
      "SELECT id, c FROM t ORDER BY c",
      ...DERIVED_COLUMN_CASES,
      // A computed time, bytea value or bit string is not text: its order needs no collation.
      kFilter("tm + interval '1 hour' > time '17:00'"),
      kFilter("tm + interval '1 hour' < '02:00'"),
      kFilter("by || 'B' > 'AA'"),
      kFilter("bt & B'1100' < B'1100'"),
      kValue("vb > B'10'"),
      "SELECT id FROM k ORDER BY tm + interval '1 hour' NULLS LAST, id LIMIT 2",
      "SELECT max(tm + interval '1 hour') AS v, min(tm - interval '1 hour') AS w FROM k",
      "SELECT upper(c) AS k, count(*) AS n FROM t GROUP BY upper(c)",
      "SELECT j FROM t GROUP BY j ORDER BY j LIMIT 2",
      // COLLATE "default" does not change equality, and an outer COLLATE "C" replaces it.
      value(`s COLLATE "default" = 'apple'`),
      value(`(s COLLATE "default") COLLATE "C" < 'b'`),
    ],
    refused: [
      // Text order under en-US is not code point order ('Banana' sorts between 'apple' and
      // 'cherry'), and the engine cannot compute it: refused, not answered in another order.
      [value("s < 'b'"), /collation/],
      [filter("s > 'B'"), /collation/],
      [top("s NULLS LAST, id LIMIT 3"), /collation/],
      [top("s DESC NULLS LAST LIMIT 3"), /collation/],
      [grouped("min(s)"), /collation/],
      [grouped("max(s)"), /collation/],
      // DISTINCT in a collecting aggregate sorts its values.
      ["SELECT array_agg(DISTINCT s)::text AS v FROM t", /collation/],
      ["SELECT string_agg(DISTINCT s, ',') AS v FROM t", /collation/],
      [value("greatest(s, 'b')"), /collation/],
      ["SELECT id, s FROM t ORDER BY s", /collation/],
      // COLLATE "default" names the database's collation, also on a column declared "C".
      [value(`s COLLATE "default" < 'b'`), /collation/],
      [value(`c COLLATE "default" < 'b'`), /collation/],
      [filter(`s COLLATE "default" > 'B'`), /collation/],
      [top(`s COLLATE "default" NULLS LAST, id LIMIT 3`), /collation/],
      [top(`c COLLATE "default" DESC NULLS LAST LIMIT 3`), /collation/],
      [grouped(`min(c COLLATE "default")`), /collation/],
      [`SELECT id, s FROM t ORDER BY s COLLATE "default"`, /collation/],
      // Two jsonb strings are ordered under the database's collation, also from a "C" column.
      [value(`to_jsonb(c) < '"b"'`), /collation/],
      [value(`jsonb_build_object('k', c) -> 'k' >= to_jsonb(c)`), /collation/],
    ],
  },
};

/** For each test that waits for the comparison of a whole suite with Postgres. */
const COMPARISON_TIMEOUT_MS = 120_000;

for (const [title, suite] of Object.entries(SUITES)) {
  describe(`live SQL answers are Postgres' answers in ${title}`, { skip: !pgAvailable }, () => {
    const tag = `${Date.now().toString(36)}${Math.floor(Math.random() * 1e6).toString(36)}`;
    const database = `ets_lsv_${tag}`;
    let owner: PostgresWireClient | undefined;
    let admin: PostgresWireClient | undefined;
    let electric: RunningSlipstreamServer | undefined;
    let unavailable: string | undefined;
    const answers = new Map<string, LiveAnswer>();
    const problems = new Map<string, string[]>();

    async function truth(sql: string): Promise<string[]> {
      const rows = (await admin!.query(sql))[0]?.rows ?? [];
      return sorted(rows.map((r) => canonicalRow(r as Record<string, unknown>)));
    }

    const live = (sql: string) => sorted([...answers.get(sql)!.rows.values()].map(canonicalRow));

    async function pullAll(sqls: string[]): Promise<void> {
      for (let i = 0; i < sqls.length; i += 12) {
        await Promise.all(sqls.slice(i, i + 12).map((sql) => pull(electric!.url, sql, answers.get(sql)!)));
      }
    }

    function note(sql: string, problem: string): void {
      problems.set(sql, [...(problems.get(sql) ?? []), problem]);
    }

    async function compare(phase: string, sqls: string[]): Promise<string[]> {
      const differing: string[] = [];
      for (const sql of sqls) {
        const answer = answers.get(sql)!;
        if (answer.status !== 200) continue;
        const want = await truth(sql);
        const got = live(sql);
        if (JSON.stringify(want) !== JSON.stringify(got)) {
          differing.push(sql);
          problems.set(`${phase}\n${sql}`, [`live:     ${got.join("  ")}`, `Postgres: ${want.join("  ")}`]);
        } else {
          problems.delete(`${phase}\n${sql}`);
        }
      }
      return differing;
    }

    before(async () => {
      owner = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
      await owner.connect();
      try {
        await owner.query(`CREATE DATABASE "${database}" TEMPLATE template0 ${suite.databaseOptions}`);
      } catch (err) {
        if (!/icu/i.test(suite.databaseOptions)) throw err;
        // A Postgres built without ICU has no such database to compare with.
        unavailable = `no database with a language collation: ${String(err).slice(0, 200)}`;
        return;
      }
      const url = new URL(LIVE_PG_URL);
      url.pathname = `/${database}`;
      admin = PostgresWireClient.fromUrl(url.toString(), false);
      await admin.connect();
      await admin.applyDisplaySettings();
      await admin.query(CREATE_TABLE);
      await admin.query(INITIAL_ROWS);

      electric = await startServer({
        port: 0,
        hostname: "127.0.0.1",
        databaseUrl: url.toString(),
        slotName: `ets_lsv_slot_${tag}`,
        publicationName: `ets_lsv_pub_${tag}`,
        livePollTimeoutMs: 300,
      });
    });

    // Asking every query, and again after the changes, takes longer than the 5 s Bun gives a
    // hook (it has no option to give one more), so the tests below start it and wait for it.
    let comparing: Promise<void> | undefined;
    const compared = () => (comparing ??= compareAll());

    async function compareAll(): Promise<void> {
      if (unavailable) return;
      const all = [...suite.answered, ...suite.refused.map(([sql]) => sql)];
      for (const sql of all) answers.set(sql, { status: 0, body: "", handle: "", offset: "-1", rows: new Map() });
      await pullAll(all);
      for (const sql of suite.answered) {
        const answer = answers.get(sql)!;
        if (answer.status !== 200) note(sql, `first answer: ${answer.status} ${answer.body.slice(0, 200)}`);
      }
      await compare("first answer", suite.answered);

      // New rows, changed rows and a deleted row: everything now arrives through replication.
      await admin!.query(CHANGES);
      const open = suite.answered.filter((sql) => answers.get(sql)!.status === 200);
      let differing = open;
      for (const deadline = Date.now() + 20_000; differing.length > 0 && Date.now() < deadline; ) {
        await new Promise((r) => setTimeout(r, 150));
        await pullAll(differing);
        differing = await compare("after changes", differing);
      }
    }

    after(async () => {
      // A comparison that is still going must not outlive the server it asks.
      await comparing?.catch(() => {});
      await electric?.stop().catch(() => {});
      await admin?.close().catch(() => {});
      await owner?.query(`DROP DATABASE IF EXISTS "${database}" WITH (FORCE)`).catch(() => {});
      await owner?.close().catch(() => {});
    });

    it(`answers ${suite.answered.length} queries exactly as Postgres does, before and after changes`, { timeout: COMPARISON_TIMEOUT_MS }, async (t) => {
      if (unavailable) return t.skip(unavailable);
      await compared();
      const report = [...problems].map(([sql, lines]) => `${sql}\n    ${lines.join("\n    ")}`);
      assert.deepEqual(report, [], `${report.length} of ${suite.answered.length} queries differ from Postgres`);
    });

    it("infers numeric types for untyped parameters in common branches", { timeout: COMPARISON_TIMEOUT_MS }, async (t) => {
      if (unavailable) return t.skip(unavailable);
      // After the comparison: its changes to the rows are part of what this one reads.
      await compared();
      const sql = `SELECT id, coalesce($1, 0.5) / 2 AS v,
        (CASE WHEN id IS NOT NULL THEN $2 ELSE 0.5 END) / 2 AS w,
        greatest(0.5, $3) / 2 AS g FROM t`;
      const bindings = ["5", "7", "9"];
      const answer: LiveAnswer = { status: 0, body: "", handle: "", offset: "-1", rows: new Map() };
      await pull(electric!.url, sql, answer, bindings);
      assert.equal(answer.status, 200, answer.body);
      const expected = (await admin!.queryParams(sql, bindings))[0]!.rows;
      assert.ok(expected.length > 0);
      assert.deepEqual(sorted([...answer.rows.values()].map(canonicalRow)), sorted(expected.map(canonicalRow)));
    });

    it(`refuses ${suite.refused.length} queries it cannot answer as Postgres would with a 400`, { timeout: COMPARISON_TIMEOUT_MS }, async (t) => {
      if (unavailable) return t.skip(unavailable);
      await compared();
      const wrong: string[] = [];
      for (const [sql, message] of suite.refused) {
        const answer = answers.get(sql)!;
        if (answer.status !== 400 || !message.test(answer.body)) {
          wrong.push(`${sql}\n    ${answer.status} ${answer.body.slice(0, 200)}`);
        }
      }
      assert.deepEqual(wrong, []);
    });
  });
}
