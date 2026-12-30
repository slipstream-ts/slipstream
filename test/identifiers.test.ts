import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { parseColumnsParameter, parseTableIdentifier, ShapeValidationError } from "../src/engine/key.ts";

describe("Quoted table and column names", () => {
  it("reads a doubled quote as one quote, and dots inside quotes as part of the name", () => {
    assert.deepEqual(parseTableIdentifier('"my.schema"."odd""name"'), { schema: "my.schema", table: 'odd"name' });
    assert.deepEqual(parseTableIdentifier('"a""b"'), { schema: "public", table: 'a"b' });
    assert.deepEqual(parseTableIdentifier('""""'), { schema: "public", table: '"' });
    assert.throws(() => parseTableIdentifier('"open'), ShapeValidationError);
    assert.throws(() => parseTableIdentifier("a."), ShapeValidationError);
  });

  it("reads column lists with quoted commas and quotes", () => {
    assert.deepEqual(parseColumnsParameter('id,"has,comma","has""quote"'), ["id", "has,comma", 'has"quote']);
    assert.deepEqual(parseColumnsParameter('"a""","b"'), ['a"', "b"]);
    for (const raw of ["", ",", "id,", ",id", '""', '"open', []]) {
      assert.throws(() => parseColumnsParameter(raw), ShapeValidationError, JSON.stringify(raw));
    }
  });
});
