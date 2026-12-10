/**
 * Date/time, interval, uuid, enum, bytea and jsonb columns in WHERE clauses.
 *
 * These values reach the evaluator as the text Postgres prints. Before this suite existed they
 * were compared as plain text, so only a constant written in Postgres's own output format
 * matched: `tm = '10:00'`, `iv = '24 hours'`, `d = '2026-1-1'`, `m > 'sad'` on an enum and
 * `j @> '{"k":1}'` all selected no rows, although the initial snapshot query matched them.
 *
 * The live section runs a real server against Postgres and checks both halves of a shape: the
 * initial snapshot and rows arriving over replication.
 */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { ShapeManager } from "../src/engine/shape-manager.ts";
import { startElectricServer, type RunningElectricServer } from "../src/http/server.ts";
import { PostgresWireClient, buildOrderedParamList } from "../src/pg/wire.ts";
import { MemoryShapeLogStore } from "../src/storage/memory.ts";
import type {
  PgCanonicalizeRequest,
  PgCanonicalizeResult,
  RelationInfo,
  RowData,
  SnapshotProvider,
} from "../src/types.ts";
import { resolveWhereConstants, restoreWhereConstants } from "../src/where/constants.ts";
import { compileWhereClause } from "../src/where/evaluator.ts";
import { pgJsonbContains, pgJsonbEquals } from "../src/where/jsonb.ts";
import { canonicalRoutingKey } from "../src/where/typing.ts";
import {
  canonicalizeUuid,
  castPgInstantText,
  comparePgInstants,
  comparePgIntervals,
  comparePgTimes,
  isCanonicalPgText,
} from "../src/where/pgtypes.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const MOOD = ["sad", "ok", "happy"];

function relation(): RelationInfo {
  const col = (name: string, typeOid: number, typeName: string, extra: object = {}) => ({
    name,
    typeOid,
    typeName,
    typeMod: -1,
    isKey: name === "id",
    ...(name === "id" ? { pkIndex: 0 } : {}),
    ...extra,
  });
  const mood = { isBuiltinType: false, isEnum: true, typeSchema: "public", enumLabels: MOOD };
  return {
    oid: 8001,
    schema: "public",
    table: "events",
    replicaIdentity: "f",
    catalogVersion: 2,
    columns: [
      col("id", 23, "int4"),
      col("d", 1082, "date"),
      col("tm", 1083, "time"),
      col("ttz", 1266, "timetz"),
      col("ts", 1114, "timestamp"),
      col("tz", 1184, "timestamptz"),
      col("iv", 1186, "interval"),
      col("u", 2950, "uuid"),
      col("m", 90001, "mood", mood),
      col("j", 3802, "jsonb"),
      col("j2", 3802, "jsonb"),
      col("js", 3807, "jsonb", { dimensions: 1 }),
      col("jn", 114, "json"),
      col("ba", 17, "bytea"),
      col("t", 25, "text"),
      col("i", 23, "int4"),
      col("ds", 1182, "date", { dimensions: 1 }),
      col("ivs", 1187, "interval", { dimensions: 1 }),
    ],
  };
}

const rel = relation();

/** Stands in for Postgres: answers the conversions these tests need, rejects the rest. */
const CANONICAL: Record<string, string> = {
  "date:2026-1-1": "2026-01-01",
  "date:Jan 5 2026": "2026-01-05",
  "time:10:00": "10:00:00",
  "interval:24 hours": "PT24H",
  "interval:1 day": "P1D",
  "timestamptz:2026-01-01 05:00-05": "2026-01-01 10:00:00+00",
  "timestamp:2026-01-01T10:00:00": "2026-01-01 10:00:00",
  'uuid:A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11': "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
  '"public"."mood":sad': "sad",
  '"public"."mood":ok': "ok",
  '"public"."mood":happy': "happy",
  "date[]:{2026-1-1,2026-2-1}": "{2026-01-01,2026-02-01}",
  "date>timestamp:2026-01-01": "2026-01-01 00:00:00",
  "date:epoch": "1970-01-01",
  "date[]:{2026-1-1}": "{2026-01-01}",
  "date[]:{9999-12-31}": "{9999-12-31}",
  "date[]:{0001-1-1}": "{0001-01-01}",
  '"public"."mood"[]:{sad}': "{sad}",
  "date[]:{}": "{}",
  "timestamp:2026-01-01 00:00 America/New_York": "2026-01-01 00:00:00",
  'jsonb:{"k":1}': '{"k": 1}',
  'jsonb:{"k":1.0}': '{"k": 1.0}',
  'jsonb:{"a":[2,1], "k":1}': '{"a": [2, 1], "k": 1}',
  "jsonb:1": "1",
  "jsonb:[]": "[]",
  'jsonb:"x"': '"x"',
  "jsonb:[1e0, 2]": "[1, 2]",
  "jsonb[]:{1.0}": "{1.0}",
  "jsonb[]:{}": "{}",
  "jsonb[]:{2}": "{2}",
  "interval[]:{PT24H}": "{PT24H}",
};

let canonicalizeCalls = 0;

async function fakeCanonicalize(
  requests: readonly PgCanonicalizeRequest[]
): Promise<PgCanonicalizeResult[]> {
  canonicalizeCalls += requests.length;
  return requests.map((req) => {
    const key = `${req.from ? `${req.from}>` : ""}${req.type}${req.isArray ? "[]" : ""}:${req.value}`;
    // Postgres prints a value that is already in output form unchanged.
    const sqlType = req.type as "date" | "timestamp" | "timestamptz" | "time";
    const asIs = !req.from && !req.isArray && isCanonicalPgText(sqlType, req.value);
    const text = asIs ? req.value : CANONICAL[key];
    return text === undefined
      ? { ok: false, error: `invalid input syntax for type ${req.type}: "${req.value}"` }
      : { ok: true, text };
  });
}

async function matches(
  where: string,
  row: RowData,
  params?: Record<string, unknown>
): Promise<boolean> {
  const compiled = compileWhereClause(where, params);
  assert.deepEqual(compiled.typeProblems(rel), [], where);
  const { filter, unresolved } = await resolveWhereConstants(compiled, rel, fakeCanonicalize);
  assert.equal(unresolved, 0, where);
  return filter.evaluate({ id: "1", ...row }, rel);
}

describe("Postgres output text: ordering and equality", () => {
  it("orders dates and timestamps by value, not by text", () => {
    assert.equal(comparePgInstants("9999-12-31", "10000-01-01"), -1);
    assert.equal(comparePgInstants("0044-03-15 BC", "0001-01-01"), -1);
    assert.equal(comparePgInstants("0044-03-15 BC", "0100-01-01 BC"), 1);
    assert.equal(comparePgInstants("infinity", "294276-12-31 23:59:59.999999"), 1);
    assert.equal(comparePgInstants("-infinity", "4713-01-01 BC"), -1);
    assert.equal(comparePgInstants("2026-01-01 10:00:00.5", "2026-01-01 10:00:00.25"), 1);
    // a date is midnight, and a timestamp is UTC, so the three types compare with each other
    assert.equal(comparePgInstants("2026-01-01", "2026-01-01 00:00:00"), 0);
    assert.equal(comparePgInstants("2026-01-01", "2026-01-01 00:00:00+00"), 0);
    assert.equal(comparePgInstants("2026-01-01 10:00:00", "2026-01-01 10:00:00+00"), 0);
    assert.equal(comparePgInstants("2026-01-01", "2025-12-31 23:59:59.999999"), 1);
    assert.equal(comparePgInstants("2026-1-1", "2026-01-01"), undefined); // not output form
  });

  it("compares intervals like interval_cmp: a month is 30 days, a day is 24 hours", () => {
    assert.equal(comparePgIntervals("P1D", "PT24H"), 0);
    assert.equal(comparePgIntervals("P1M", "P30D"), 0);
    assert.equal(comparePgIntervals("P1Y", "P360D"), 0);
    assert.equal(comparePgIntervals("P1M", "P31D"), -1);
    assert.equal(comparePgIntervals("P1DT-25H-0.25S", "PT-1H"), -1);
    assert.equal(comparePgIntervals("PT-0.000001S", "PT0S"), -1);
    assert.equal(comparePgIntervals("P-1Y-2M", "P1M-1DT3.5S"), -1);
    assert.equal(comparePgIntervals("infinity", "P1000Y"), 1); // Postgres 17
    assert.equal(comparePgIntervals("24 hours", "PT24H"), undefined);
  });

  it("compares times, and timetz by instant and then by zone", () => {
    assert.equal(comparePgTimes("10:00:00", "10:00:00.5", false), -1);
    assert.equal(comparePgTimes("24:00:00", "23:59:59.999999", false), 1);
    assert.equal(comparePgTimes("10:00:00+00", "11:00:00+01", true), 1); // same instant, not equal
    assert.equal(comparePgTimes("10:00:00+00", "09:00:00-01", true), -1);
    assert.equal(comparePgTimes("10:00:00", "10:00:00+00", true), 0); // time is read as UTC
    assert.equal(comparePgTimes("10:00:00+05:30", "04:30:00+00", true), -1);
  });

  it("reads uuids the way uuid_in does", () => {
    const canonical = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    assert.equal(canonicalizeUuid("A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"), canonical);
    assert.equal(canonicalizeUuid("{a0eebc999c0b4ef8bb6d6bb9bd380a11}"), canonical);
    assert.equal(canonicalizeUuid("a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11"), canonical);
    assert.equal(canonicalizeUuid(` ${canonical}`), null);
    assert.equal(canonicalizeUuid("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1"), null);
    assert.equal(canonicalizeUuid("a0e-ebc999c0b4ef8bb6d6bb9bd380a11"), null);
    assert.equal(canonicalizeUuid(`{${canonical}`), null);
  });

  it("recognizes output form only when it is exactly that", () => {
    assert.equal(isCanonicalPgText("date", "2026-01-01"), true);
    assert.equal(isCanonicalPgText("date", "0044-03-15 BC"), true);
    assert.equal(isCanonicalPgText("date", "2026-1-1"), false);
    assert.equal(isCanonicalPgText("date", "2026-02-30"), false);
    assert.equal(isCanonicalPgText("date", "02026-01-01"), false);
    assert.equal(isCanonicalPgText("timestamp", "2026-01-01 10:00:00"), true);
    assert.equal(isCanonicalPgText("timestamp", "2026-01-01 10:00:00.50"), false);
    assert.equal(isCanonicalPgText("timestamp", "2026-01-01T10:00:00"), false);
    assert.equal(isCanonicalPgText("timestamptz", "2026-01-01 10:00:00+00"), true);
    assert.equal(isCanonicalPgText("timestamptz", "2026-01-01 05:00:00-05"), false);
    assert.equal(isCanonicalPgText("time", "10:00:00"), true);
    assert.equal(isCanonicalPgText("time", "10:00"), false);
    assert.equal(isCanonicalPgText("interval", "P1D"), false); // always asks Postgres
  });

  it("casts between date, timestamp and timestamptz as Postgres does in UTC", () => {
    assert.equal(castPgInstantText("2026-01-01", "date", "timestamp"), "2026-01-01 00:00:00");
    assert.equal(castPgInstantText("0044-03-15 BC", "date", "timestamptz"), "0044-03-15 00:00:00+00 BC");
    assert.equal(castPgInstantText("2026-01-01 10:00:00.5+00", "timestamptz", "timestamp"), "2026-01-01 10:00:00.5");
    assert.equal(castPgInstantText("2026-01-01 10:00:00.5", "timestamp", "date"), "2026-01-01");
    assert.equal(castPgInstantText("2026-01-01 10:00:00+00", "timestamptz", "time"), "10:00:00");
    assert.equal(castPgInstantText("infinity", "date", "timestamp"), "infinity");
    assert.equal(castPgInstantText("infinity", "timestamp", "time"), null);
  });
});

describe("WHERE on date/time, interval, uuid and enum columns", () => {
  it("matches constants written in any format Postgres accepts", async () => {
    assert.equal(await matches("tm = '10:00'", { tm: "10:00:00" }), true);
    assert.equal(await matches("iv = '24 hours'", { iv: "P1D" }), true);
    assert.equal(await matches("iv = '24 hours'", { iv: "PT24H" }), true);
    assert.equal(await matches("iv = '24 hours'", { iv: "PT23H" }), false);
    assert.equal(await matches("tz = '2026-01-01 05:00-05'", { tz: "2026-01-01 10:00:00+00" }), true);
    assert.equal(await matches("ts = '2026-01-01T10:00:00'", { ts: "2026-01-01 10:00:00" }), true);
    assert.equal(await matches("d = '2026-1-1'", { d: "2026-01-01" }), true);
    assert.equal(await matches("d = $1", { d: "2026-01-05" }, { "1": "Jan 5 2026" }), true);
    assert.equal(await matches("d <> '2026-1-1'", { d: "2026-01-01" }), false);
    assert.equal(
      await matches("u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'", {
        u: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
      }),
      true
    );
  });

  it("casts a text value to uuid at evaluation time", async () => {
    const u = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    assert.equal(await matches("u = upper(u::text)::uuid", { u }), true);
    assert.equal(await matches("u = t::uuid", { u, t: `{${u.toUpperCase()}}` }), true);
    const filter = compileWhereClause("u = t::uuid");
    assert.throws(() => filter.evaluate({ u, t: "nope" }, rel), /invalid input syntax for type uuid/);
  });

  it("orders enums by their declared order, not alphabetically", async () => {
    assert.equal(await matches("m > 'sad'", { m: "ok" }), true);
    assert.equal(await matches("m > 'sad'", { m: "happy" }), true); // 'happy' < 'sad' as text
    assert.equal(await matches("m > 'sad'", { m: "sad" }), false);
    assert.equal(await matches("m BETWEEN 'sad' AND 'ok'", { m: "happy" }), false);
    // BETWEEN SYMMETRIC takes the bounds in either order, in the enum's order
    assert.equal(await matches("m BETWEEN SYMMETRIC 'happy' AND 'ok'", { m: "happy" }), true);
    assert.equal(await matches("m BETWEEN SYMMETRIC 'happy' AND 'ok'", { m: "sad" }), false);
    assert.equal(await matches("m NOT BETWEEN SYMMETRIC $1 AND $2", { m: "sad" }, { "1": "happy", "2": "ok" }), true);
    assert.equal(await matches("greatest(m, 'ok') = 'ok'", { m: "sad" }), true);
    assert.equal(await matches("m = 'ok'", { m: "ok" }), true);
    assert.equal(await matches("m::text > 'ok'", { m: "sad" }), true); // text order when cast
  });

  it("fails the shape when a row has an enum label the shape doesn't know", async () => {
    const { filter } = await resolveWhereConstants(compileWhereClause("m > 'sad'"), rel, fakeCanonicalize);
    assert.throws(() => filter.evaluate({ m: "ecstatic" }, rel), /not a known label of enum/);
  });

  it("orders dates beyond year 9999, BC dates and infinity", async () => {
    assert.equal(await matches("d > '9999-12-31'", { d: "12345-06-07" }), true);
    assert.equal(await matches("d < '0001-01-01'", { d: "0044-03-15 BC" }), true);
    assert.equal(await matches("d > '9999-12-31'", { d: "infinity" }), true);
    assert.equal(await matches("ts < '2026-01-01 00:00:00'", { ts: "-infinity" }), true);
  });

  it("compares a date with a timestamp or timestamptz column", async () => {
    assert.equal(await matches("d = ts", { d: "2026-01-01", ts: "2026-01-01 00:00:00" }), true);
    assert.equal(await matches("d < ts", { d: "2026-01-01", ts: "2026-01-01 00:00:00.000001" }), true);
    assert.equal(await matches("ts = tz", { ts: "2026-01-01 10:00:00", tz: "2026-01-01 10:00:00+00" }), true);
    assert.equal(await matches("d::timestamp = ts", { d: "2026-01-01", ts: "2026-01-01 00:00:00" }), true);
    assert.equal(await matches("ts::date = d", { d: "2026-01-01", ts: "2026-01-01 23:59:59" }), true);
    assert.equal(await matches("ts > '2026-01-01'::date", { ts: "2026-01-01 00:00:01" }), true);
  });

  it("canonicalizes IN lists, ANY arrays and array operands", async () => {
    assert.equal(await matches("d IN ('2026-1-1', NULL)", { d: "2026-01-01" }), true);
    assert.equal(await matches("d = ANY('{2026-1-1,2026-2-1}')", { d: "2026-02-01" }), true);
    assert.equal(
      await matches("d = ANY($1)", { d: "2026-02-01" }, { "1": ["2026-1-1", "2026-2-1"] }),
      true
    );
    assert.equal(await matches("ds @> '{2026-1-1,2026-2-1}'", { ds: "{2026-02-01,2026-01-01,2026-03-01}" }), true);
    assert.equal(await matches("ds @> '{2026-1-1,2026-2-1}'", { ds: "{2026-02-01}" }), false);
  });

  it("gives equality routing keys in the stored form, and none for intervals", async () => {
    const eq = async (where: string) => {
      const { filter } = await resolveWhereConstants(compileWhereClause(where), rel, fakeCanonicalize);
      return Object.fromEntries(filter.extractStaticEqualities(rel));
    };
    assert.deepEqual(await eq("d = '2026-1-1'"), { d: "2026-01-01" });
    assert.deepEqual(await eq("tm = '10:00'"), { tm: "10:00:00" });
    assert.deepEqual(await eq("tz = '2026-01-01 05:00-05'"), { tz: "2026-01-01 10:00:00+00" });
    assert.deepEqual(await eq("m = 'ok'"), { m: "ok" });
    assert.deepEqual(await eq("iv = '24 hours'"), {}); // P1D and PT24H both match
    assert.deepEqual(await eq("ts = '2026-01-01'::date"), {}); // compared as timestamp
    // without Postgres the constant can't be trusted, so the shape is evaluated row by row
    assert.deepEqual(
      Object.fromEntries(compileWhereClause("d = '2026-1-1'").extractStaticEqualities(rel)),
      {}
    );
  });

  it("types NULLIF by its first argument, and COALESCE/LEAST by the common type", async () => {
    // nullif(timestamp, timestamptz) is a timestamp, so the constant is read without its zone
    assert.equal(
      await matches(
        "nullif(d::timestamp, '2026-01-01 05:00-05'::timestamptz) <> '2026-01-01 00:00 America/New_York'",
        { d: "2026-01-01" }
      ),
      false
    );
    assert.equal(await matches("coalesce(d, ts)::text = '2026-01-01 00:00:00'", { d: "2026-01-01" }), true);
    assert.equal(await matches("greatest(d, ts)::text = '2026-01-02 00:00:00'", { d: "2026-01-02", ts: "2026-01-01 10:00:00" }), true);
    assert.equal(await matches("nullif(d, ts)::text = '2026-01-01'", { d: "2026-01-01", ts: "2026-01-01 10:00:00" }), true);
    assert.equal(await matches("least(tm, ttz)::text = '10:00:00+00'", { tm: "10:00:00", ttz: "11:00:00+00" }), true);
    assert.equal(await matches("tm::timetz = ttz", { tm: "10:00:00", ttz: "10:00:00+00" }), true);
    assert.equal(await matches("ttz::time = tm", { tm: "10:00:00", ttz: "10:00:00+05:30" }), true);
  });

  it("orders arrays by element value and reads constants next to them as arrays", async () => {
    assert.equal(await matches("ARRAY[d] > '{9999-12-31}'", { d: "12345-06-07" }), true);
    assert.equal(await matches("ARRAY[d] < '{0001-1-1}'", { d: "0044-03-15 BC" }), true);
    assert.equal(await matches("ARRAY[m] > '{sad}'", { m: "happy" }), true); // 'happy' < 'sad' as text
    assert.equal(await matches("ARRAY[m] BETWEEN '{sad}' AND '{sad}'", { m: "ok" }), false);
    assert.equal(await matches("greatest(ARRAY[m], '{sad}') = ARRAY[m]", { m: "happy" }), true);
    assert.equal(await matches("ds IN ('{2026-1-1}', '{}')", { ds: "{2026-01-01}" }), true);
    assert.equal(await matches("coalesce(ds, '{2026-1-1}') @> ARRAY[d]", { ds: null, d: "2026-01-01" }), true);
  });

  it("promotes date and time arrays that are combined with a wider type (Codex review on #39)", async () => {
    const row = {
      d: "2026-01-01",
      ts: "2026-01-01 12:00:00",
      tz: "2026-01-01 12:00:00+00",
      tm: "10:00:00",
      ttz: "11:00:00+00",
      ds: "{2026-01-01}",
    };
    for (const where of [
      // select_common_type: date[] and timestamp[] make timestamp[], so the date is printed as one
      `coalesce(ARRAY[d], ARRAY[ts])::text = '{"2026-01-01 00:00:00"}'`,
      `coalesce(NULL, ARRAY[d], ARRAY[ts])::text = '{"2026-01-01 00:00:00"}'`,
      `coalesce(ARRAY[d], ARRAY[tz])::text = '{"2026-01-01 00:00:00+00"}'`,
      `least(ARRAY[tm], ARRAY[ttz])::text = '{10:00:00+00}'`,
      `greatest(ARRAY[d], ARRAY[ts])::text = '{"2026-01-01 12:00:00"}'`,
      `(ARRAY[d] || ARRAY[ts])::text = '{"2026-01-01 00:00:00","2026-01-01 12:00:00"}'`,
      `(ARRAY[ts] || ARRAY[d])::text = '{"2026-01-01 12:00:00","2026-01-01 00:00:00"}'`,
      `(ds || ts)::text = '{"2026-01-01 00:00:00","2026-01-01 12:00:00"}'`,
      `ARRAY[ARRAY[d], ARRAY[ts]]::text = '{{"2026-01-01 00:00:00"},{"2026-01-01 12:00:00"}}'`,
      "coalesce(ARRAY[d], ARRAY[ts])::text = ARRAY[coalesce(d, ts)]::text",
    ]) {
      assert.equal(await matches(where, row), true, where);
    }
  });

  it("looks at every element of an array of arrays for @>, <@, && and ANY", async () => {
    const row = { d: "2026-01-01", ds: "{2026-01-01}", i: "1" };
    for (const where of [
      "ARRAY[ARRAY[d], ARRAY[d]] @> ARRAY[d]",
      "ARRAY[d] <@ ARRAY[ARRAY[d], ARRAY[d]]",
      "ARRAY[ARRAY[d], ARRAY[d]] && ds",
      "d = ANY(ARRAY[ARRAY[d], ARRAY[d]])",
      "ARRAY[ARRAY[i], ARRAY[0]] @> ARRAY[i]",
      "i = ANY('{{3,2},{1,4}}')",
      "i <> ALL('{{3,2},{5,4}}')",
      "'{{3,2},{1,4}}' @> ARRAY[i]",
      "'{{3,2},{1,4}}' && ARRAY[i]",
    ]) {
      assert.equal(await matches(where, row), true, where);
    }
    assert.equal(await matches("ARRAY[ARRAY[i], ARRAY[0]] <@ '{1}'", row), false);
    assert.equal(await matches("i = ANY('{{3,2},{5,4}}')", row), false);
  });

  it("concatenates arrays as Postgres does when one side is NULL", async () => {
    assert.equal(await matches("ds || '{2026-1-1}' = ARRAY[d]", { ds: null, d: "2026-01-01" }), true);
    assert.equal(await matches("'{2026-1-1}' || ds = ARRAY[d]", { ds: null, d: "2026-01-01" }), true);
    assert.equal(await matches("(ds || d)::text = '{2026-01-01}'", { ds: null, d: "2026-01-01" }), true);
    assert.equal(await matches("(ds || d)::text = '{2026-01-01,NULL}'", { ds: "{2026-01-01}", d: null }), true);
    assert.equal(await matches("ds || NULL IS NULL", { ds: null }), true);
    assert.equal(await matches("ds || NULL IS NULL", { ds: "{}" }), false);
  });

  it("prints an array cast to text the way Postgres does", async () => {
    assert.equal(await matches("ds::text = '{2026-01-01,NULL,\"0044-03-15 BC\"}'", { ds: '{2026-01-01,NULL,"0044-03-15 BC"}' }), true);
    assert.equal(await matches(`ARRAY[t, 'a b', '', 'null', 'x"y', NULL]::text = $1`, { t: "plain" }, { "1": '{plain,"a b","","null","x\\"y",NULL}' }), true);
    assert.equal(await matches("ARRAY[i, i]::text = '{7,7}'", { i: "7" }), true);
  });

  it("refuses constants that depend on the current time", async () => {
    const reject = (where: string, params?: Record<string, unknown>) =>
      assert.rejects(
        resolveWhereConstants(compileWhereClause(where, params), rel, fakeCanonicalize),
        /depends on the current date or time/,
        where
      );
    await reject("d = 'today'");
    await reject("ts > $1", { "1": "Now" });
    await reject("tz < 'tomorrow 10:00'");
    await reject("d = ANY('{yesterday,2026-01-01}')");
    await reject("tm < 'now'::time");
    // fixed values, and text that only looks like one
    assert.equal(await matches("d = 'epoch'", { d: "1970-01-01" }), true);
    assert.equal(await matches("t = 'today'", { t: "today" }), true);
    assert.equal(await matches("d::text = 'now'", { d: "2026-01-01" }), false);
  });

  it("reads ::name as the enum on the search_path, not the first column's (Codex review on #39)", async () => {
    // other.mood ('happy', 'sad') comes first; public.mood ('sad', 'ok', 'happy') is the one
    // an unqualified ::mood means with the default search_path.
    const col = (name: string, typeOid: number, typeName: string, extra: object = {}) => ({
      name,
      typeOid,
      typeName,
      typeMod: -1,
      isKey: name === "id",
      ...extra,
    });
    const enumCol = (schema: string, labels: string[], visible: boolean) => ({
      isBuiltinType: false,
      isEnum: true,
      typeSchema: schema,
      enumLabels: labels,
      ...(visible ? {} : { typeVisible: false }),
    });
    const table = (columns: RelationInfo["columns"]): RelationInfo => ({
      oid: 8002,
      schema: "public",
      table: "moods",
      replicaIdentity: "f",
      catalogVersion: 2,
      columns: [col("id", 23, "int4"), col("t", 25, "text"), ...columns],
    });
    const both = table([
      col("om", 90002, "mood", enumCol("other", ["happy", "sad"], false)),
      col("pm", 90001, "mood", enumCol("public", MOOD, true)),
    ]);
    const asked: string[] = [];
    const canonicalize = async (requests: readonly PgCanonicalizeRequest[]) => {
      asked.push(...requests.map((r) => r.type));
      return requests.map((r) => ({ ok: true as const, text: r.value }));
    };
    const evaluate = async (where: string, row: RowData) => {
      const compiled = compileWhereClause(where);
      assert.deepEqual(compiled.typeProblems(both), [], where);
      const { filter } = await resolveWhereConstants(compiled, both, canonicalize);
      return filter.evaluate({ id: "1", ...row }, both);
    };
    assert.equal(await evaluate("t::mood > 'sad'", { t: "happy" }), true); // false in other.mood
    assert.equal(await evaluate("t::mood >= 'ok'", { t: "happy" }), true); // 'ok' is only in public.mood
    assert.equal(await evaluate("om::text::mood > 'sad'", { om: "happy" }), true);
    assert.deepEqual([...new Set(asked)], ['"public"."mood"']);
    // the columns keep their own types
    assert.equal(await evaluate("om > 'happy'", { om: "sad" }), true);
    assert.equal(await evaluate("pm > 'sad'", { pm: "happy" }), true);

    // Only other.mood is in the table: ::mood is some other type (or none) to Postgres.
    const hidden = table([col("om", 90002, "mood", enumCol("other", ["happy", "sad"], false))]);
    for (const where of ["t::mood > 'sad'", "'sad'::mood = om", "om::text::mood = 'sad'"]) {
      assert.match(
        compileWhereClause(where).typeProblems(hidden).join("\n"),
        /cast ::mood is not supported.*not the enum type "other"\."mood"/,
        where
      );
    }
    assert.deepEqual(compileWhereClause("om > 'happy'").typeProblems(hidden), []);

    // "Mood" and mood are two types; the parser does not keep the quotes that tell them apart.
    const mixed = table([
      col("a", 90003, "Mood", enumCol("public", ["x", "y"], true)),
      col("b", 90001, "mood", enumCol("public", MOOD, true)),
    ]);
    assert.match(compileWhereClause("t::mood = 'x'").typeProblems(mixed)[0] ?? "", /differ only in letter case/);
  });

  it("refuses a constant cast through a type it can't hand to Postgres", async () => {
    // (citext is a string type now: `'ok'::citext::mood` is read as `'ok'::mood`, as Postgres does.)
    await assert.rejects(
      resolveWhereConstants(compileWhereClause("m < '(1,2)'::point::mood"), rel, fakeCanonicalize),
      /Casting a value of an unsupported type to enum is not supported/
    );
  });

  it("turns a constant Postgres rejects into an error", async () => {
    await assert.rejects(
      resolveWhereConstants(compileWhereClause("d = '2026-13-45'"), rel, fakeCanonicalize),
      /invalid input syntax for type date: "2026-13-45"/
    );
    await assert.rejects(
      resolveWhereConstants(compileWhereClause("m = 'angry'"), rel, fakeCanonicalize),
      /invalid input syntax/
    );
  });
});

describe("jsonb equality and containment", () => {
  it("contains as Postgres's @> does", () => {
    // [container, subset, container @> subset] as Postgres 16 answers them
    const table: Array<[string, string, boolean]> = [
      ['{"k": 1, "a": [1, 2]}', '{"k": 1}', true],
      ['{"k": 1}', '{"k": 1.00}', true],
      ['{"k": 1}', '{"k": "1"}', false],
      ['{"k": 1}', "{}", true],
      ['{"k": 1}', "[]", false],
      ['{"a": [1, 2, {"b": null}]}', '{"a": [{"b": null}]}', true],
      ['{"a": [1, 2]}', '{"a": [2, 1, 1]}', true],
      ['{"a": [1, 2]}', '{"a": 1}', false], // array-contains-scalar is top level only
      ['{"a": [1, 2]}', '{"a": {}}', false],
      ['{"a": {"b": 1}}', '{"a": []}', false],
      ["[1, 2]", "1", true],
      ["[1, 2]", "[1]", true],
      ["[1, 2]", "3", false],
      ["[1, 2]", '"1"', false],
      ["[[1, 2]]", "[1]", false],
      ["[[1, 2]]", "[[1]]", true],
      ["[[1, 2], {\"a\": 1}]", "[{}]", true],
      ["[[1, 2]]", "[{}]", false],
      ["[1]", "[[]]", false],
      ["[null]", "[null]", true],
      ["[null]", "null", true],
      ["null", "null", true],
      ["1", "[1]", false],
      ["1", "[]", false],
      ["1.0", "1", true],
      ['"x"', '"x"', true],
      ["true", "false", false],
      ['{"a": 1}', "1", false],
      ['{"n": 9007199254740993}', '{"n": 9007199254740992}', false],
      ['{"n": 9007199254740993}', '{"n": 9007199254740993.0}', true],
      ['{"s": "\\u00e9"}', '{"s": "é"}', true],
      ["[]", "[]", true],
      ["{}", "{}", true],
    ];
    for (const [container, subset, want] of table) {
      assert.equal(pgJsonbContains(container, subset), want, `${container} @> ${subset}`);
    }
  });

  it("compares numbers as numeric and objects without key order", () => {
    assert.equal(pgJsonbEquals('{"a": 1, "b": [1, 2]}', '{"b": [1.0, 2], "a": 1.00}'), true);
    assert.equal(pgJsonbEquals("[1, 2]", "[2, 1]"), false);
    assert.equal(pgJsonbEquals("1", '"1"'), false);
    assert.equal(pgJsonbEquals("9007199254740993", "9007199254740992"), false);
    assert.equal(pgJsonbEquals("1000", "1e3"), true);
    assert.equal(pgJsonbEquals("null", "null"), true);
    assert.equal(pgJsonbEquals("{}", "[]"), false);
    assert.throws(() => pgJsonbEquals("{", "1"), /invalid input syntax for type json/);
  });

  it("reads an untyped constant next to a jsonb column as jsonb", async () => {
    const row = { j: '{"a": [1, 2], "k": 1}', j2: '{"k": 1.0}' };
    assert.equal(await matches(`j @> '{"k":1}'`, row), true);
    assert.equal(await matches(`j @> $1`, row, { "1": '{"k":1.0}' }), true);
    assert.equal(await matches(`'{"k":1}' <@ j`, row), true);
    assert.equal(await matches(`j <@ '{"k":1}'`, row), false);
    assert.equal(await matches(`j = '{"a":[2,1], "k":1}'`, row), false);
    assert.equal(await matches(`j2 = '{"k":1}'`, row), true);
    assert.equal(await matches(`j2 != '{"k":1}'`, row), false);
    assert.equal(await matches(`j2 IN ('1', '{"k":1}')`, row), true);
    assert.equal(await matches("j @> j2 AND NOT j2 @> j", row), true);
    assert.equal(await matches(`j2 IS NOT DISTINCT FROM '{"k":1}'`, row), true);
    assert.equal(await matches(`nullif(j2, '{"k":1}') IS NULL`, row), true);
    assert.equal(await matches(`'[1e0, 2]'::jsonb @> '1'`, row), true);
    assert.equal(await matches(`j @> '1'`, { j: null }), false);
    // the text is still exactly what Postgres printed
    assert.equal(await matches(`j2::text = '{"k": 1.0}'`, row), true);
    await assert.rejects(matches("j @> '{nope'", row), /invalid input syntax for type jsonb/);
  });

  it("compares array fields of a row by their element type (Codex review on #39)", async () => {
    // (js, id) = ('{1.0}', 1) compares two jsonb[] in its first field, as js = '{1.0}' does
    const row = { js: '{"1"}', ivs: "{P1D}", ds: '{"0044-03-15 BC"}' };
    assert.equal(await matches("(js, id) = ('{1.0}', 1)", row), true);
    assert.equal(await matches("(js, id) <> ('{1.0}', 1)", row), false);
    assert.equal(await matches("(js, id) IN (('{1.0}', 1), ('{}', 2))", row), true);
    assert.equal(await matches("(js, id) IS NOT DISTINCT FROM ('{1.0}', 1)", row), true);
    assert.equal(await matches("(id, js) = (1, '{2}')", row), false);
    assert.equal(await matches("(ivs, id) = ('{PT24H}', 1)", row), true);
    assert.equal(await matches("(ivs, id) IS DISTINCT FROM ('{PT24H}', 1)", row), false);
    // ordered by value, not by text: 44 BC is before year 1
    assert.equal(await matches("(ds, id) < ('{0001-1-1}', 0)", row), true);
    assert.equal(await matches("(ds, id) BETWEEN ('{0001-1-1}', 0) AND ('{9999-12-31}', 9)", row), false);
  });

  it("has no routing key for jsonb equality", () => {
    const j = rel.columns.find((c) => c.name === "j");
    assert.equal(canonicalRoutingKey('{"k": 1}', j), null);
  });
});

describe("WHERE clauses the evaluator can't reproduce are reported", () => {
  const problems = (where: string, params?: Record<string, unknown>) =>
    compileWhereClause(where, params).typeProblems(rel);

  it("accepts jsonb equality and containment, and rejects the rest of JSON", () => {
    for (const ok of [
      `j @> '{"k":1}'`,
      `'{"k":1}'::jsonb <@ j`,
      `j = '{"k":1}'`,
      `j IN ('1', '2')`,
      "j IS DISTINCT FROM j2",
      "j @> j2",
      "j IS NOT NULL",
      `j::text = '{"k": 1}'`,
      "jn::text = '{}'",
      "ds @> '{2026-01-01}'", // array containment
    ]) {
      assert.deepEqual(problems(ok), [], ok);
    }
    assert.match(problems("j < '1'")[0]!, /"<" orders jsonb values/);
    assert.match(problems("j BETWEEN '1' AND '2'")[0]!, /orders jsonb values/);
    assert.match(problems("greatest(j, j2) = '1'")[0]!, /orders jsonb values/);
    assert.match(problems("j && j2")[0]!, /"&&" on jsonb values is not supported/);
    assert.match(problems(`j || '{}' IS NULL`)[0]!, /"\|\|" on jsonb values/);
    assert.match(problems("j @> t")[0]!, /"@>" between jsonb and text/);
    assert.match(problems("j = t")[0]!, /"=" between jsonb and text/);
    assert.match(problems("j::int = 1")[0]!, /Casting a json\/jsonb value to integer/);
    assert.match(problems("t::jsonb = j")[0]!, /Casting a text column value to jsonb/);
    assert.match(problems("jn::jsonb = j")[0]!, /Casting a json column value to jsonb/);
    assert.match(problems("j LIKE '%k%'")[0]!, /LIKE on json\/jsonb values/);
    // Postgres has no operators for json at all
    assert.match(problems("jn = '{}'")[0]!, /"=" on json values is not supported/);
    assert.match(problems("jn @> '{}'")[0]!, /"@>" on json values is not supported/);
  });

  it("rejects date/time arithmetic and casts of column values it can't perform", () => {
    assert.match(problems("d + 1 > '2026-01-01'")[0]!, /"\+" on date values is not supported/);
    assert.match(problems("ts - iv < '2026-01-01'")[0]!, /"-" on timestamp values/);
    assert.match(problems("- iv = '1 day'")[0]!, /"-" on interval values/);
    assert.match(problems("t::date = d")[0]!, /Casting a text column value to date/);
    assert.match(problems("t::interval = iv")[0]!, /Casting a text column value to interval/);
    assert.deepEqual(problems("t::uuid = u"), []);
    assert.deepEqual(problems("d::timestamp = ts AND tz::date = d"), []);
    assert.deepEqual(problems("d::text || 'x' = t"), []);
  });

  it("rejects comparisons between types Postgres has no operator for", () => {
    assert.match(problems("d = 5")[0]!, /"=" between date and integer is not supported/);
    assert.match(problems("m = t")[0]!, /"=" between enum and text/);
    assert.match(problems("u IN (t)")[0]!, /IN between uuid and text/);
    assert.match(problems("d = tm")[0]!, /"=" between date and time/);
    assert.match(problems("ivs @> '{PT1H}'")[0]!, /interval\[\] values is not supported/);
    assert.deepEqual(problems("d = ts AND ts < tz AND tm < ttz"), []);
  });

  it("rejects ANY/ALL over a value that is not an array, as Postgres does", () => {
    // Postgres: "op ANY/ALL (array) requires array on right side". The evaluator read the
    // value as an array literal instead, and `j = ANY(j)` on a jsonb column threw for the row.
    for (const [where, what] of [
      ["j = ANY(j)", "jsonb"],
      ["j2 <> ALL(j)", "jsonb"],
      ["i = ANY(j)", "jsonb"],
      ["j = ANY(t)", "text"],
      ["i = ANY(i)", "integer"],
      ["i = ANY(5)", "integer"],
      ["t = ANY(lower(t))", "text"],
      ["t = ANY(ds::text)", "text"],
      ["d = ANY(ts)", "timestamp"],
      ["u = ANY(u)", "uuid"],
      ["m > ALL(m)", "enum"],
      ["i = ANY((i, t))", "a row"],
    ] as const) {
      assert.match(
        problems(where).join("\n"),
        new RegExp(`ANY|ALL" needs an array on its right side, and ${what} is not an array\\.`),
        where
      );
    }
    for (const ok of [
      "d = ANY(ds)",
      "j = ANY(js)",
      "j = ANY('{1}')",
      "j = ANY(ARRAY[j, j2])",
      "i = ANY($1)",
      "i = ANY(NULL)",
      "d = ANY(coalesce(ds, '{}'))",
      "d = ANY(ds || d)",
      "t = ANY('{a}'::text[])",
      "t = ANY((ds::text[]))",
      "j = ANY(ARRAY[]::jsonb[])",
      "j = ANY(ARRAY[ARRAY[]]::jsonb[])",
      "i = ANY((ARRAY[])::int[])",
      "i = ANY(ARRAY[ARRAY[]]::int[])",
      "i = ANY(ARRAY[ARRAY[], ARRAY[]]::int[])",
    ]) {
      assert.deepEqual(problems(ok, { "1": "{1}" }), [], ok);
    }
    // A cast to a type name the evaluator doesn't know, next to a value it compares by type.
    assert.match(
      problems("j <> ANY(''::intjs)")[0]!,
      /"!= ANY" between jsonb and a value of a type electric-ts does not know/
    );
    assert.match(problems("d = ANY('{}'::sometype)")[0]!, /"= ANY" between date and a value of a type/);
    // Non-empty ARRAY[...] over untyped literals resolves to text[] as in Postgres, so jsonb/date
    // comparisons reject it rather than decoding arbitrary text as JSON on evaluation.
    assert.match(problems("j = ANY(ARRAY['not json'])")[0]!, /"= ANY" between jsonb and an array of text/);
    assert.match(problems("j = ANY(ARRAY[NULL])")[0]!, /"= ANY" between jsonb and an array of text/);
    assert.match(problems("d = ANY(ARRAY['2026-1-1'])")[0]!, /"= ANY" between date and an array of text/);
    assert.match(problems("j = ANY(coalesce(ARRAY['not json'], js))")[0]!, /"= ANY" between jsonb and an array of/);
    assert.equal(compileWhereClause("js = ARRAY['not json']").evaluate({ js: '{"{\\"k\\": 1}"}' }, rel), false);
    // Uncast empty ARRAY[] is rejected as Postgres 42P18 rejects it (including nested ones
    // without an outer array cast, or hidden inside a non-constructor expression).
    assert.match(problems("j = ANY(ARRAY[])")[0]!, /empty ARRAY\[\] needs a type cast/);
    assert.match(problems("j = ANY(ARRAY[ARRAY[]])")[0]!, /empty ARRAY\[\] needs a type cast/);
    assert.match(problems("i = ANY(ARRAY[coalesce(ARRAY[], ARRAY[1])]::int[])")[0]!, /empty ARRAY\[\] needs a type cast/);
    assert.match(problems("j = ANY(ARRAY[] || 'not json')")[0]!, /empty ARRAY\[\] needs a type cast/);
    assert.equal(compileWhereClause("ARRAY[ARRAY[]]::int[] = '{}'::int[]").evaluate({}, rel), true);
    assert.equal(compileWhereClause("(ARRAY[ARRAY[]]::int[])::text = '{}'").evaluate({}, rel), true);
    // Row constructors and arrays on the left side of ANY/ALL cannot be evaluated faithfully.
    assert.match(
      problems("(j, i) = ANY(ARRAY[(j2, 1)])")[0]!,
      /"= ANY" with a row on its left side is not supported/
    );
    assert.match(
      problems("ds = ANY(ARRAY[ds])")[0]!,
      /"= ANY" cannot have an array on its left side/
    );
    assert.match(
      problems("ARRAY[i] = ANY('{{1}}')")[0]!,
      /"= ANY" cannot have an array on its left side/
    );
    // Restored v1 catalog shapes without enum labels cannot order enum columns in ANY/ALL either.
    const staleRel: RelationInfo = {
      ...rel,
      catalogVersion: 1,
      columns: [
        ...rel.columns.map((c) => (c.enumLabels ? { ...c, enumLabels: undefined } : c)),
        {
          name: "ms",
          typeOid: 90002,
          typeName: "mood",
          typeMod: -1,
          isKey: false,
          isBuiltinType: false,
          dimensions: 1,
        },
      ],
    };
    assert.match(
      compileWhereClause("m < ANY('{ok}')").typeProblems(staleRel, { restored: true })[0]!,
      /"< ANY" on column "m" needs the sort order/
    );
    assert.match(
      compileWhereClause("'ok' < ANY(ms)").typeProblems(staleRel, { restored: true })[0]!,
      /"< ANY" on column "ms" needs the sort order/
    );
    // Out-of-range numeric constant on the left of ANY/ALL is caught like `'1e1001' = n`.
    const numericRel: RelationInfo = {
      ...rel,
      columns: [...rel.columns, { name: "n", typeOid: 1700, typeName: "numeric", typeMod: -1, isKey: false }],
    };
    assert.match(
      compileWhereClause("'1e1001' = ANY(ARRAY[n])").collationProblems(numericRel)[0]!,
      /numeric constant "1e1001" is out of range/
    );
    assert.match(
      compileWhereClause("$1 = ANY(ARRAY[n])", { "1": "1e1001" }).collationProblems(numericRel)[0]!,
      /numeric constant "1e1001" is out of range/
    );
  });

  it("rejects a parameter used as two types (Codex review on #39)", () => {
    const numbers: RelationInfo = {
      ...rel,
      columns: [
        ...rel.columns,
        { name: "n", typeOid: 1700, typeName: "numeric", typeMod: -1, isKey: false },
        { name: "f", typeOid: 701, typeName: "float8", typeMod: -1, isKey: false },
        { name: "r", typeOid: 700, typeName: "float4", typeMod: -1, isKey: false },
      ],
    };
    const numberProblems = (where: string, params: Record<string, unknown>) =>
      compileWhereClause(where, params).typeProblems(numbers);
    // Postgres reads $1 as the type of its first use everywhere; the evaluator reads each use
    // on its own, so with '2026-01-01 12:00' the first clause selected other rows than Postgres.
    const p = { "1": "2026-01-01 12:00:00", "2": "2026-01-02" };
    for (const [where, first, second] of [
      ["d = $1 AND ts = $1", "date", "timestamp"],
      ["ts = $1 OR d = $1", "timestamp", "date"],
      ["ts = $1 OR tz = $1", "timestamp", "timestamptz"],
      ["tm = $1 OR ttz = $1", "time", "timetz"],
      ["d = $1 AND $1 = '2026-01-01'", "date", "text"],
      ["d = $1::date AND ts = $1", "date", "timestamp"],
      ["d = $1 AND ts = $1::timestamp", "date", "timestamp"],
      ["d = ANY($1) AND ts = ANY($1)", "date\\[\\]", "timestamp\\[\\]"],
      ["d IN ($1, '2026-01-02') AND ts = $1", "date", "timestamp"],
      ["coalesce(d, $1) = d AND ts = $1", "date", "timestamp"],
      ["d BETWEEN $2 AND $1 AND ts = $1", "date", "timestamp"],
      ["d IS DISTINCT FROM $1 AND ts IS DISTINCT FROM $1", "date", "timestamp"],
      ["(d, ts) = ($1, $1)", "date", "timestamp"],
      ["m = $1 OR t = $1", '"public"."mood"', "text"],
      ["t LIKE $1 OR u = $1", "text", "uuid"],
      ["iv = $1 OR lower($1) = t", "interval", "text"],
      ["j @> $1 OR i = $1", "jsonb", "int"],
      // one column-free IN item is its own `=`: $1 is a time here, not the list's common type
      ["tm IN ($1, ttz) OR ttz < $1", "time", "timetz"],
    ] as const) {
      const found = problems(where, p).join("\n");
      assert.match(found, new RegExp(`Parameter \\$1 is used as ${first} and as ${second}\\.`), where);
    }
    for (const ok of [
      "d = $1 OR d > $1",
      "d = $1 AND ts = $2",
      "d = $1::date AND ts = $1::date",
      "d = $1::timestamp OR ts = $1::timestamp",
      "d IN ($1, $2) OR d = $1",
      "d IN ($1, $2, ts) OR d = $1",
      "d = ANY($1) OR ds = $1",
      "d BETWEEN $1 AND $2 OR d = $2",
      "coalesce(d, $1) = $1",
      "(d, i) = ($1, $2) OR d = $1",
      "j @> $1 OR j = $1",
      "m = $1 OR m > $1",
      "d = $1 AND $1 IS NOT NULL",
      "t = $1 OR lower(t) = $1 OR t LIKE $1",
    ]) {
      assert.deepEqual(problems(ok, p), [], ok);
    }
    // Number types too: as a float8, 0.1 is not the real 0.1, and i / $1 divides as floats.
    for (const [where, first, second] of [
      ["f = $1 AND r = $1", "float8", "float4"],
      ["r >= $1 AND n >= $1", "float4", "numeric"],
      ["f = $1 OR i / $1 = 2", "float8", "int"],
      ["n = $1 OR i = $1", "numeric", "int"],
      ["i = $1::int OR n = $1::numeric", "int", "numeric"],
      ["i = $1 OR n > $1 * 1.5", "int", "numeric"],
      ["n = ANY($1) OR i = ANY($1)", "numeric\\[\\]", "int\\[\\]"],
    ] as const) {
      const found = numberProblems(where, { "1": "2" }).join("\n");
      assert.match(found, new RegExp(`Parameter \\$1 is used as ${first} and as ${second}\\.`), where);
    }
    assert.match(numberProblems("f = $1 AND r = $1", { "1": "0.1" })[0]!, /\(\$1::float8\)/);
    assert.match(numberProblems("n = $1 OR i = $1", { "1": "2" })[0]!, /\(\$1::numeric\)/);
    for (const ok of [
      "i = $1 OR i > $1 + 1",
      "i IN ($1, 5) OR i = $1",
      "r = $1 OR r > $1",
      "f = $1::float8 AND r = $1::float8",
      "n = $1 OR n * $1 > 4",
      "i = $1 OR t = $2 OR n = $3",
    ]) {
      assert.deepEqual(numberProblems(ok, { "1": "2", "2": "x", "3": "0.1" }), [], ok);
    }
  });

  it("rejects a parameter that was not provided", () => {
    assert.throws(() => compileWhereClause("t = $1"), /parameter \$1 was not provided/);
    assert.throws(() => compileWhereClause("t = $1 AND i = $3", { "1": "a" }), /parameter \$3 was not provided/);
    assert.throws(
      () => compileWhereClause("i IN (SELECT id FROM other WHERE x = $2)", { "1": "a" }),
      /parameter \$2 was not provided/
    );
    assert.doesNotThrow(() => compileWhereClause("t = $1", { "1": null }));
  });
});

describe("Shapes keep their canonical constants across a restart", () => {
  const eventsProvider = (rows: RowData[]): SnapshotProvider => ({
    async queryTableSnapshot() {
      return { relation: rel, lsn: 10n, rows };
    },
    async getRelationInfo() {
      return rel;
    },
    canonicalizeValues: fakeCanonicalize,
  });

  const insert = (lsn: bigint, row: RowData) => ({
    xid: Number(lsn),
    lsn,
    commitTimestampUs: lsn,
    changes: [{ kind: "insert" as const, relation: rel, newRow: row }],
  });

  it("stores what Postgres answered and reuses it without asking again", async () => {
    const store = new MemoryShapeLogStore();
    const manager1 = new ShapeManager({
      store,
      snapshotProvider: eventsProvider([
        { id: "1", d: "2026-01-01", iv: "P1D" },
        { id: "2", d: "2026-01-02", iv: "PT24H" },
      ]),
    });
    const shape = await manager1.getOrCreateShape({
      schema: "public",
      table: "events",
      where: "d = '2026-1-1' AND iv = '24 hours'",
      replica: "default",
    });
    assert.deepEqual(shape.readAfter("-1", 10)!.entries.map((e) => e.value.id), ["1"]);
    assert.deepEqual(store.getShapeMeta(shape.handle)!.definition.whereConstants, {
      ">date:2026-1-1": "2026-01-01",
      ">interval:24 hours": "PT24H",
    });

    canonicalizeCalls = 0;
    const manager2 = new ShapeManager({
      store,
      snapshotProvider: {
        async queryTableSnapshot() {
          throw new Error("a restored shape must not be snapshotted again");
        },
      },
    });
    const restored = manager2.getShapeByHandle(shape.handle);
    assert.ok(restored, "the shape survives the restart");
    manager2.applyTransaction(insert(20n, { id: "3", d: "2026-01-01", iv: "PT24H" }));
    manager2.applyTransaction(insert(21n, { id: "4", d: "2026-01-01", iv: "PT1H" }));
    assert.deepEqual(restored.readAfter("-1", 10)!.entries.map((e) => e.value.id), ["1", "3"]);
    assert.equal(canonicalizeCalls, 0);
  });

  it("keeps a shape from before this change when its constants need no conversion", async () => {
    const store = new MemoryShapeLogStore();
    // No canonicalizeValues: the constants are stored as written, like an older version did.
    const legacy: SnapshotProvider = {
      async queryTableSnapshot() {
        return { relation: rel, lsn: 10n, rows: [] };
      },
    };
    const manager1 = new ShapeManager({ store, snapshotProvider: legacy });
    const kept = await manager1.getOrCreateShape({
      schema: "public",
      table: "events",
      where: "d = '2026-01-01' AND u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11' AND m = 'ok'",
      replica: "default",
    });
    const dropped = await manager1.getOrCreateShape({
      schema: "public",
      table: "events",
      where: "d = '2026-1-1'",
      replica: "default",
    });
    const droppedJson = await manager1
      .getOrCreateShape({ schema: "public", table: "events", where: "j < '1'", replica: "default" })
      .then(
        () => "created",
        (err: Error) => err.message
      );
    // #27's check (findCollationProblems) reports this before findTypeProblems does.
    assert.match(droppedJson, /"<" on jsonb is not supported/);

    const errors: string[] = [];
    const manager2 = new ShapeManager({
      store,
      snapshotProvider: legacy,
      onShapeError: (_handle, err) => errors.push(err.message),
    });
    const restored = manager2.getShapeByHandle(kept.handle);
    assert.ok(restored, "a shape whose constants are already canonical is kept");
    manager2.applyTransaction(
      insert(20n, { id: "1", d: "2026-01-01", u: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", m: "ok" })
    );
    assert.equal(restored.readAfter("-1", 10)!.entries.length, 1);
    // `d = '2026-1-1'` never matched a row before; its clients must re-create it.
    assert.equal(manager2.getShapeByHandle(dropped.handle), undefined);
    assert.equal(store.getShapeMeta(dropped.handle), null);
    assert.equal(errors.length, 1);
    assert.match(errors[0]!, /Dropping persisted shape/);
  });

  it("restores from stored answers, then from what needs no conversion", () => {
    const compiled = compileWhereClause("d = '2026-1-1' AND tm = '10:00:00'");
    assert.equal(restoreWhereConstants(compiled, rel, undefined).unresolved, 1);
    const { filter, unresolved } = restoreWhereConstants(compiled, rel, { ">date:2026-1-1": "2026-01-01" });
    assert.equal(unresolved, 0);
    assert.equal(filter.evaluate({ d: "2026-01-01", tm: "10:00:00" }, rel), true);
  });
});

const pgOk = await probeLivePostgres();

describe("Typed WHERE values against live Postgres", { skip: !pgOk }, () => {
  const tag = Date.now().toString(36);
  const schema = `ets_typed_${tag}`;
  const slotName = `ets_typed_slot_${tag}`;
  const pubName = `ets_typed_pub_${tag}`;
  const tmpDir = mkdtempSync(path.join(tmpdir(), "electric-ts-typed-"));
  const sqlitePath = path.join(tmpDir, "shapes.sqlite");
  let admin: PostgresWireClient;
  let electric: RunningElectricServer;

  const start = () =>
    startElectricServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      slotName,
      publicationName: pubName,
      livePollTimeoutMs: 300,
      sqlitePath,
    });

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    await admin.query(`CREATE SCHEMA "${schema}"`);
    await admin.query(`CREATE TYPE "${schema}".mood AS ENUM ('sad', 'ok', 'happy')`);
    await admin.query(
      `CREATE TABLE "${schema}".events (
         id int PRIMARY KEY, d date, tm time, ts timestamp, tz timestamptz, iv interval,
         u uuid, m "${schema}".mood, j jsonb, t text)`
    );
    await admin.query(
      `INSERT INTO "${schema}".events VALUES
        (1, '2026-01-01', '10:00', '2026-01-01 10:00', '2026-01-01 10:00+00', '1 day',
            'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'sad', '{"k": 1}', 'one'),
        (2, '0044-03-15 BC', '23:59:59.5', '-infinity', 'infinity', '24 hours',
            'b0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'ok', '{"k": 2}', 'two'),
        (3, '12345-06-07', '00:00', '2026-01-01 00:00', '1999-12-31 23:59:59.999999+00', '1 mon',
            NULL, 'happy', NULL, NULL),
        (4, '2026-03-01', NULL, '2026-03-01 00:00', NULL, NULL, NULL, NULL, NULL, NULL)`
    );
    electric = await start();
  });

  after(async () => {
    await electric?.stop();
    await admin?.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await admin?.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
    await admin?.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await admin?.close().catch(() => {});
    rmSync(tmpDir, { recursive: true, force: true });
  });

  const shapeUrl = (where: string, extra = "") =>
    `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.events`)}&where=${encodeURIComponent(where)}${extra}`;

  type Message = { value?: { id: string }; headers: { operation?: string } };

  const ids = (messages: Message[]) =>
    messages.filter((m) => m.value && m.headers.operation !== "delete").map((m) => m.value!.id);

  /** The rows Postgres itself selects for `where`. */
  const expected = async (where: string) => {
    const [res] = await admin.query(`SELECT id FROM "${schema}".events WHERE ${where} ORDER BY id`);
    return res!.rows.map((r) => r.id!);
  };

  const CASES = [
    "tm = '10:00'",
    "iv = '24 hours'",
    "tz = '2026-01-01 05:00-05'",
    "ts = '2026-01-01T10:00:00'",
    "d = '2026-1-1'",
    "u = upper(u::text)::uuid",
    "m > 'sad'",
    "m >= 'ok' AND m < 'happy'",
    "d > '9999-12-31'",
    "d < '0001-01-01'",
    "tz = 'infinity' OR ts = '-infinity'",
    "iv < '1 month' AND iv >= interval '1 day'",
    "d = ts",
    "d IN ('Jan 1 2026', '12345-6-7')",
    "d = ANY('{2026-1-1,0044-3-15 BC}')",
    "u = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'",
    `j::text = '{"k": 1}'`,
    `j @> '{"k":1}'`,
    `j <@ '{"k": 2.0, "z": [null]}'`,
    `j = '{ "k" : 1.00 }'`,
    `j IN ('1', '{"k":2e0}')`,
    `j IS DISTINCT FROM '{"k":1}'`,
    "coalesce(d, '2000-1-1') >= '2026-01-01'",
    "nullif(d::timestamp, '2026-01-01 05:00-05'::timestamptz) <> '2026-01-01 00:00 America/New_York'",
    "coalesce(d, ts)::text = '2026-01-01 00:00:00'",
    "least(tm, tm::timetz)::text = '10:00:00+00'",
    "tm::timetz = '10:00+00'",
    "ARRAY[d] > '{9999-12-31}'",
    "ARRAY[d] < '{0001-1-1}'",
    "ARRAY[m] > '{sad}'",
    "ARRAY[d] IN ('{2026-1-1}', '{}')",
    "ARRAY[d, NULL]::text = '{2026-01-01,NULL}'",
    "nullif(ARRAY[d], ARRAY[d]) || '{2026-3-1}' = '{2026-03-01}'",
    // date and time arrays combined with a wider type (Codex review on #39)
    "coalesce(ARRAY[d], ARRAY[ts])::text = ARRAY[coalesce(d, ts)]::text",
    `(ARRAY[d] || ARRAY[ts])::text = '{"2026-01-01 00:00:00","2026-01-01 10:00:00"}'`,
    `ARRAY[ARRAY[d], ARRAY[ts]]::text = '{{"2026-03-01 00:00:00"},{"2026-03-01 00:00:00"}}'`,
    "least(ARRAY[tm], ARRAY[tm::timetz])::text = '{10:00:00+00}'",
    // arrays of arrays: containment and ANY go over every element (found by the fuzzer)
    "ARRAY[ARRAY[d], ARRAY[ts::date]] @> ARRAY[d]",
    "'{{2026-1-1,2026-3-1},{2026-1-2,2026-1-3}}' @> ARRAY[d]",
    "d = ANY('{{2026-1-1,2026-3-1},{2026-1-2,2026-1-3}}')",
    "ARRAY[ARRAY[d], ARRAY[d]] && '{2026-3-1}'",
    "j <> ALL(ARRAY[ARRAY[]]::jsonb[]) AND id <> ALL(ARRAY[ARRAY[]]::int[])",
  ];

  for (const where of CASES) {
    it(`serves the rows Postgres selects for: ${where}`, async () => {
      const want = await expected(where);
      assert.ok(want.length > 0, "the case must select something to be meaningful");
      const res = await fetch(shapeUrl(where, "&offset=-1"));
      assert.equal(res.status, 200, await res.clone().text());
      assert.deepEqual(ids((await res.json()) as Message[]).sort(), [...want].sort());
    });
  }

  it("delivers a matching row that arrives over replication", async () => {
    const where = "tm = '10:00' AND iv = '24 hours' AND m > 'sad' AND d = '2026-1-1'";
    const first = await fetch(shapeUrl(where, "&offset=-1"));
    assert.equal(first.status, 200);
    assert.deepEqual(ids((await first.json()) as Message[]), []);
    const handle = first.headers.get("electric-handle")!;
    let offset = first.headers.get("electric-offset")!;

    await admin.query(
      `INSERT INTO "${schema}".events (id, d, tm, iv, m) VALUES
         (10, '2026-01-01', '10:00', '1 day', 'happy'),
         (11, '2026-01-01', '10:00', '1 day', 'sad'),
         (12, '2026-01-02', '10:00', '1 day', 'happy')`
    );
    const seen: string[] = [];
    for (let attempt = 0; attempt < 40 && seen.length === 0; attempt++) {
      const res = await fetch(shapeUrl(where, `&handle=${handle}&offset=${offset}&live=true`));
      assert.equal(res.status, 200, await res.clone().text());
      seen.push(...ids((await res.json()) as Message[]));
      offset = res.headers.get("electric-offset") ?? offset;
    }
    assert.deepEqual(seen, ["10"]);
  });

  it("keeps serving the shape after a restart", async () => {
    const where = "d = 'Feb 2 2026' AND u = 'C0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'";
    const first = await fetch(shapeUrl(where, "&offset=-1"));
    assert.equal(first.status, 200);
    const handle = first.headers.get("electric-handle")!;
    let offset = first.headers.get("electric-offset")!;

    await electric.stop();
    electric = await start();
    await admin.query(
      `INSERT INTO "${schema}".events (id, d, u) VALUES
         (20, '2026-02-02', 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'),
         (21, '2026-02-03', 'c0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')`
    );
    const seen: string[] = [];
    for (let attempt = 0; attempt < 40 && seen.length === 0; attempt++) {
      const res = await fetch(shapeUrl(where, `&handle=${handle}&offset=${offset}&live=true`));
      assert.equal(res.status, 200, "the handle is still valid after the restart");
      seen.push(...ids((await res.json()) as Message[]));
      offset = res.headers.get("electric-offset") ?? offset;
    }
    assert.deepEqual(seen, ["20"]);
  });

  const whereError = async (where: string, extra = "") => {
    const res = await fetch(shapeUrl(where, `&offset=-1${extra}`));
    assert.equal(res.status, 400, `${where}: ${await res.clone().text()}`);
    return ((await res.json()) as { errors: Record<string, string[]> }).errors;
  };

  it("answers 400 for what it can't reproduce of JSON", async () => {
    assert.match((await whereError("j < '1'")).where![0]!, /"<" on jsonb is not supported/);
    assert.match((await whereError(`(j || '{}') IS NOT NULL`)).where![0]!, /"\|\|" on jsonb values/);
    assert.match((await whereError("j @> '{not json'")).where![0]!, /invalid input syntax for type json/);
    assert.match((await whereError("j = ANY(j)")).where![0]!, /"= ANY" needs an array on its right side, and jsonb is not an array/);
    assert.match((await whereError("j = ANY(ARRAY['not json'])")).where![0]!, /"= ANY" between jsonb and an array of text/);
    assert.match((await whereError("(j, id) = ANY(ARRAY[(j, 1)])")).where![0]!, /"= ANY" with a row on its left side/);
  });

  it("answers 400 with Postgres's message for a constant it rejects", async () => {
    assert.match((await whereError("d = '2026-13-45'")).where![0]!, /date\/time field value out of range/);
    assert.match((await whereError("m = 'angry'")).where![0]!, /invalid input value for enum/);
    assert.match((await whereError("u = 'not-a-uuid'")).where![0]!, /invalid input syntax for type uuid/);
    assert.match((await whereError("iv > 'soon'")).where![0]!, /invalid input syntax for type interval/);
  });

  it("reads a ::name cast as the enum Postgres resolves the name to (Codex review on #39)", async () => {
    // Two enums of one name: the table's first column has the one outside the search_path.
    const name = `ets_mood_${tag}`;
    await admin.query(`CREATE TYPE "${schema}"."${name}" AS ENUM ('happy', 'sad')`);
    await admin.query(`CREATE TYPE public."${name}" AS ENUM ('sad', 'ok', 'happy')`);
    try {
      await admin.query(
        `CREATE TABLE "${schema}".moods (id int PRIMARY KEY, om "${schema}"."${name}", pm public."${name}", t text)`
      );
      await admin.query(`CREATE TABLE "${schema}".moods_hidden (id int PRIMARY KEY, om "${schema}"."${name}", t text)`);
      await admin.query(
        `INSERT INTO "${schema}".moods VALUES (1, 'happy', 'happy', 'happy'), (2, 'sad', 'sad', 'sad'), (3, 'sad', 'ok', 'ok'), (4, NULL, NULL, NULL)`
      );
      const url = (table: string, where: string) =>
        `${electric.url}/v1/shape?table=${encodeURIComponent(`${schema}.${table}`)}&where=${encodeURIComponent(where)}&offset=-1`;
      for (const where of [
        `t::${name} > 'sad'`,
        `t::${name} >= 'ok'`,
        `om::text::${name} > 'sad'`,
        `'ok'::${name} < pm`,
        `om > 'happy'`,
      ]) {
        const res = await fetch(url("moods", where));
        assert.equal(res.status, 200, `${where}: ${await res.clone().text()}`);
        const [rows] = await admin.query(`SELECT id FROM "${schema}".moods WHERE ${where} ORDER BY id`);
        assert.deepEqual(ids((await res.json()) as Message[]).sort(), rows!.rows.map((r) => r.id!), where);
      }
      // Postgres takes this one (public's enum); electric-ts can't tell which type it is.
      const res = await fetch(url("moods_hidden", `t::${name} > 'sad'`));
      assert.equal(res.status, 400);
      const { errors } = (await res.json()) as { errors: Record<string, string[]> };
      assert.match(errors.where![0]!, /with the database's search_path that name is not the enum type/);
    } finally {
      await admin.query(`DROP TABLE IF EXISTS "${schema}".moods, "${schema}".moods_hidden`).catch(() => {});
      await admin.query(`DROP TYPE IF EXISTS public."${name}"`).catch(() => {});
    }
  });

  it("answers 400 for a constant that depends on the current time", async () => {
    assert.match((await whereError("d = 'today'")).where![0]!, /depends on the current date or time/);
    assert.match((await whereError("tz > $1", "&params[1]=now")).where![0]!, /depends on the current date/);
  });

  it("answers 400 for a parameter used as two types (Codex review on #39)", async () => {
    // Postgres reads $1 as a date in both comparisons (row 3: midnight); read one use at a
    // time it would be noon in the second, and the snapshot and the live rows would differ.
    const noon = encodeURIComponent("2026-01-01 12:00:00");
    for (const where of ["d = $1 AND ts = $1", "ts = $1 OR d = $1", "d = $1::date OR ts = $1"]) {
      assert.match(
        (await whereError(where, `&params[1]=${noon}`)).where![0]!,
        /Parameter \$1 is used as (date and as timestamp|timestamp and as date)\. .* cast every use to the same type/
      );
    }
    // With every use cast to one type the shape is served, with the rows Postgres selects.
    for (const where of ["d = $1::date OR ts = $1::date", "d = $1 OR d > $1", "d = ANY($2) OR d IN ($1, '12345-6-7')"]) {
      const params = { "1": "2026-01-01 12:00:00", "2": "{0044-3-15 BC}" };
      const used = Object.entries(params).filter(([k]) => where.includes(`$${k}`));
      const [rows] = await admin.queryParams(
        `SELECT id FROM "${schema}".events WHERE ${where} ORDER BY id`,
        buildOrderedParamList(Object.fromEntries(used), where)
      );
      const want = rows!.rows.map((r) => r.id!);
      assert.ok(want.length > 0, where);
      const extra = used.map(([k, v]) => `&params[${k}]=${encodeURIComponent(v)}`).join("");
      const res = await fetch(shapeUrl(where, `&offset=-1${extra}`));
      assert.equal(res.status, 200, `${where}: ${await res.clone().text()}`);
      assert.deepEqual(ids((await res.json()) as Message[]).sort(), [...want].sort(), where);
    }
  });

  it("answers 400 for a parameter that was not provided", async () => {
    assert.match((await whereError("t = $1")).where![0]!, /parameter \$1 was not provided/);
    const res = await fetch(shapeUrl("t = $1", `&offset=-1&params[1]=one`));
    assert.equal(res.status, 200);
    assert.deepEqual(ids((await res.json()) as Message[]), ["1"]);
  });

  it("names the column, not the table, when a column doesn't exist", async () => {
    const errors = await whereError("nope = 1");
    assert.equal(errors.table, undefined);
    assert.match(errors.where![0]!, /Column "nope" does not exist/);
  });
});
