import assert from "node:assert/strict";
import { it } from "node:test";
import { createPageEncoder, gzipPage } from "../src/http/buffered-page.ts";

it("shares only identical live pages until the next immediate", async () => {
  const encode = createPageEncoder();
  const first = JSON.stringify("é".repeat(600));
  const rows = [first, '"two"'];
  const tail = '{"lsn":"1"}';
  const page = encode(rows, tail, true);
  assert.equal(page.raw.toString(), `[${first},"two",{"lsn":"1"}]`);
  assert.notEqual(encode(rows, tail, false), page);
  for (const other of [[], [JSON.stringify("é".repeat(33000))]]) {
    assert.notEqual(encode(other, tail, true), encode(other, tail, true));
  }
  assert.equal(encode([...rows], tail, true), page);
  rows[1] = '"new"';
  const changed = encode(rows, tail, true);
  assert.equal(changed.raw.toString(), `[${first},"new",{"lsn":"1"}]`);
  const advanced = encode(rows, '{"lsn":"2"}', true);
  assert.equal(advanced.raw.toString(), `[${first},"new",{"lsn":"2"}]`);
  await new Promise<void>((resolve) => setImmediate(resolve));
  assert.notEqual(encode(rows, '{"lsn":"2"}', true), advanced);
  assert.equal(encode(rows, null, true).raw.toString(), `[${first},"new"]`);
  assert.equal(encode([], null, true).raw.toString(), "[]");
  assert.equal(encode([], tail, true).raw.toString(), '[{"lsn":"1"}]');
});

it("shares concurrent compression and retries after a rejected attempt", async () => {
  const page = createPageEncoder()([JSON.stringify("x".repeat(2048))], null, true);
  let calls = 0;
  const compress = async (raw: Buffer) => {
    assert.equal(raw, page.raw);
    if (++calls === 1) throw new Error("compression failed");
    return Buffer.from("compressed");
  };
  const first = gzipPage(page, compress);
  assert.equal(gzipPage(page, compress), first);
  await assert.rejects(first, /compression failed/);
  const retry = gzipPage(page, compress);
  assert.equal((await retry).toString(), "compressed");
  assert.equal(gzipPage(page, compress), retry);
  assert.equal(calls, 2);
});
