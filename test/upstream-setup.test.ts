import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "node:test";
import { checkUpstreamSsePatch } from "../scripts/upstream-config.ts";

it("checks the installed SSE files inside an upstream Git checkout without modifying them", t => {
  const root = mkdtempSync(join(tmpdir(), "upstream-setup-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  execFileSync("git", ["init", "-q", root]);
  const client = join(root, "packages/typescript-client");
  const dep = join(client, "node_modules/@microsoft/fetch-event-source");
  mkdirSync(dep, { recursive: true });
  mkdirSync(join(root, "patches"));
  writeFileSync(join(root, "patches/@microsoft__fetch-event-source.patch"),
    "--- a/fetch.js\n+++ b/fetch.js\n@@ -1 +1 @@\n-before\n+after\n");
  writeFileSync(join(dep, "fetch.js"), "before\n");
  assert.throws(() => checkUpstreamSsePatch(client), /SSE refresh/);
  writeFileSync(join(dep, "fetch.js"), "after\n");
  checkUpstreamSsePatch(client);
  checkUpstreamSsePatch(client);
});
