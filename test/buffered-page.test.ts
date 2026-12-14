import assert from "node:assert/strict";
import { it } from "node:test";
import { createPageEncoder } from "../src/http/buffered-page.ts";

it("shares only identical live pages until the next immediate", async () => {
  const encode = createPageEncoder();
  const rows = ['"é"', '"two"'];
  const tail = '{"lsn":"1"}';
  const page = encode(rows, tail, true);
  assert.equal(page.raw.toString(), '["é","two",{"lsn":"1"}]');
  assert.notEqual(encode(rows, tail, false), page);
  assert.equal(encode([...rows], tail, true), page);
  rows[1] = '"new"';
  const changed = encode(rows, tail, true);
  assert.equal(changed.raw.toString(), '["é","new",{"lsn":"1"}]');
  const advanced = encode(rows, '{"lsn":"2"}', true);
  assert.equal(advanced.raw.toString(), '["é","new",{"lsn":"2"}]');
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.notEqual(encode(rows, '{"lsn":"2"}', true), advanced);
  assert.equal(encode(rows, null, true).raw.toString(), '["é","new"]');
  assert.equal(encode([], null, true).raw.toString(), "[]");
  assert.equal(encode([], tail, true).raw.toString(), '[{"lsn":"1"}]');
});
