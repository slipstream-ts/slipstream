/**
 * Groups and DISTINCT keys whose equal char(n) values print differently (issue 309) keep each
 * printed form in its own indexed row: a delta touches only its own forms, the group's
 * metadata stays small, and every stored form is charged to the materialized state.
 */

import assert from "node:assert/strict";
import { it } from "node:test";
import { D2, MultiSet, output, type KeyValue } from "@tanstack/db-ivm";
import type { Node } from "libpg-query";
import { RowLayout, type TupleValues } from "../src/live/sql-evaluator.ts";
import {
  createSqliteAlgebraicGroupByOperator,
  createSqliteDistinctOperator,
  SqliteIvmStateStore,
} from "../src/live/sqlite-ivm-store.ts";

const layout = new RowLayout([{ tableAlias: "t", name: "tx", index: 0, typeName: "text" }]);
// tx::bpchar: equal when they differ only in trailing spaces, printed as written.
const groupExpr = {
  TypeCast: {
    arg: { ColumnRef: { fields: [{ String: { sval: "tx" } }] } },
    typeName: { names: [{ String: { sval: "pg_catalog" } }, { String: { sval: "bpchar" } }], typemod: -1 },
  },
} as unknown as Node;

it("keeps a group's printed forms out of its metadata, charged to the materialized state", () => {
  const store = new SqliteIvmStateStore(":memory:");
  let stateUnits = 0;
  let workUnits = 0;
  const graph = new D2();
  const input = graph.newInput<KeyValue<string, TupleValues>>();
  const seen = new Map<string, number>();
  input
    .pipe(
      createSqliteAlgebraicGroupByOperator({
        store,
        handle: "h",
        opId: 1,
        specs: [{ kind: "count_star" }],
        groupExprs: [groupExpr],
        corrIndicesInInput: [],
        preGroupCtx: { layout, params: [] },
        chargeWork: (u) => (workUnits += u),
        chargeMaterializedState: (u) => (stateUnits += u),
      }),
      output((msg) => {
        for (const [[, tup], diff] of msg.getInner()) {
          const k = JSON.stringify(tup);
          seen.set(k, (seen.get(k) ?? 0) + diff);
        }
      })
    );
  graph.finalize();
  const send = (tx: string, diff: number) => {
    input.sendData(new MultiSet([[["", [tx]], diff]]));
    graph.run();
  };
  const shown = () => [...seen].filter(([, n]) => n > 0).map(([k]) => JSON.parse(k) as unknown[]);
  try {
    const forms = Array.from({ length: 1000 }, (_v, i) => "a" + " ".repeat(i));
    for (const f of forms) send(f, 1);
    assert.deepEqual(shown(), [["a", 1000]]);
    // The group's metadata holds only the shown form's key, whatever the number of forms.
    const metaSizes = (store as unknown as { db: { prepare(sql: string): { all(): Array<{ n: number }> } } }).db
      .prepare("SELECT length(meta_json) AS n FROM ivm_group_acc")
      .all();
    assert.equal(metaSizes.length, 1);
    assert.ok(metaSizes[0]!.n < 200, `metadata of ${metaSizes[0]!.n} bytes`);
    assert.ok(stateUnits >= 1000, `charged ${stateUnits} units for 1,000 stored forms`);
    assert.ok(workUnits >= 1000);
    // Deleting the shown form's only row shows another; deleting every row frees every form.
    send("a", -1);
    assert.equal(shown().length, 1);
    assert.equal(shown()[0]![1], 999);
    assert.notEqual(shown()[0]![0], "a");
    for (const f of forms.slice(1)) send(f, -1);
    assert.deepEqual(shown(), []);
    assert.equal(stateUnits, 0);
  } finally {
    store.close();
  }
});

it("keeps DISTINCT printed forms in indexed rows and shows a surviving one", () => {
  const store = new SqliteIvmStateStore(":memory:");
  let stateUnits = 0;
  const graph = new D2();
  const input = graph.newInput<KeyValue<string, string>>();
  const seen = new Map<string, number>();
  input.pipe(
    createSqliteDistinctOperator<string, string>(
      store,
      "h",
      2,
      ([, v]) => v.trimEnd(),
      undefined,
      (v) => v,
      (u) => (stateUnits += u)
    ),
    output((msg) => {
      for (const [[, v], diff] of msg.getInner()) seen.set(v, (seen.get(v) ?? 0) + diff);
    })
  );
  graph.finalize();
  const send = (v: string, diff: number) => {
    input.sendData(new MultiSet([[["", v], diff]]));
    graph.run();
  };
  const shown = () => [...seen].filter(([, n]) => n > 0).map(([k]) => k);
  try {
    for (let i = 0; i < 300; i++) send("b" + " ".repeat(i), 1);
    assert.deepEqual(shown(), ["b"]);
    const sizes = (store as unknown as { db: { prepare(sql: string): { all(): Array<{ n: number }> } } }).db
      .prepare("SELECT length(val_json) AS n FROM ivm_distinct_entries")
      .all();
    assert.ok(sizes[0]!.n < 200, `entry of ${sizes[0]!.n} bytes`);
    assert.ok(stateUnits >= 300);
    send("b", -1);
    assert.equal(shown().length, 1);
    assert.notEqual(shown()[0], "b");
    for (let i = 1; i < 300; i++) send("b" + " ".repeat(i), -1);
    assert.deepEqual(shown(), []);
    assert.equal(stateUnits, 0);
  } finally {
    store.close();
  }
});
