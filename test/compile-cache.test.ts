import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, beforeEach, describe, it } from "node:test";
import { compileCacheEnv, prepareCompileCacheDir } from "../src/compile-cache.ts";

describe("compile cache directory", { skip: process.platform === "win32" }, () => {
  let root: string;
  beforeEach(() => {
    root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "compile-cache-")));
  });
  afterEach(() => {
    fs.chmodSync(root, 0o700);
    fs.rmSync(root, { recursive: true, force: true });
  });

  it("creates a private directory inside the storage directory, and reuses it", () => {
    const storage = path.join(root, "data");
    fs.mkdirSync(storage);
    const dir = prepareCompileCacheDir(storage);
    assert.equal(dir, path.join(storage, "compile-cache"));
    assert.equal(fs.statSync(dir!).mode & 0o777, 0o700);
    assert.equal(prepareCompileCacheDir(storage), dir);
  });

  it("refuses a storage directory that others can write to, sticky or not", () => {
    for (const mode of [0o777, 0o1777, 0o770]) {
      fs.chmodSync(root, mode);
      assert.equal(prepareCompileCacheDir(root), undefined, mode.toString(8));
    }
    assert.deepEqual(fs.readdirSync(root), []);
  });

  it("refuses when a directory further up can be replaced by others", () => {
    const open = path.join(root, "open");
    fs.mkdirSync(path.join(open, "data"), { recursive: true });
    fs.chmodSync(open, 0o777);
    assert.equal(prepareCompileCacheDir(path.join(open, "data")), undefined);
  });

  it("refuses an existing cache that is a link, a file or open to others", () => {
    const cache = path.join(root, "compile-cache");
    const elsewhere = path.join(root, "elsewhere");
    fs.mkdirSync(elsewhere, { mode: 0o700 });
    fs.symlinkSync(elsewhere, cache);
    assert.equal(prepareCompileCacheDir(root), undefined);
    fs.unlinkSync(cache);
    fs.writeFileSync(cache, "");
    assert.equal(prepareCompileCacheDir(root), undefined);
    fs.unlinkSync(cache);
    fs.mkdirSync(cache);
    fs.chmodSync(cache, 0o755);
    assert.equal(prepareCompileCacheDir(root), undefined);
  });

  it("does not create a missing storage directory", () => {
    const missing = path.join(root, "volume", "data");
    assert.equal(prepareCompileCacheDir(missing), undefined);
    assert.deepEqual(fs.readdirSync(root), []);
  });

  it("gives no cache, and no error, when the directory cannot be made", () => {
    const file = path.join(root, "file");
    fs.writeFileSync(file, "");
    assert.equal(prepareCompileCacheDir(path.join(file, "data")), undefined);
  });

  it("leaves the operator's own setting alone", () => {
    assert.deepEqual(compileCacheEnv(root, { NODE_COMPILE_CACHE: "/mine" }), {});
    assert.deepEqual(compileCacheEnv(root, { NODE_COMPILE_CACHE: "" }), {});
    assert.deepEqual(compileCacheEnv(root, { NODE_DISABLE_COMPILE_CACHE: "1" }), {});
    assert.deepEqual(compileCacheEnv(undefined, {}), {});
    assert.deepEqual(compileCacheEnv(root, {}), {
      NODE_COMPILE_CACHE: path.join(root, "compile-cache"),
    });
  });

  it("is passed to the re-executed server, which still starts with a damaged cache",
    { skip: Boolean(process.versions.bun) || typeof (process as { execve?: unknown }).execve !== "function" },
    () => {
      const liftoff = JSON.stringify(new URL("../src/liftoff.ts", import.meta.url).href);
      const cache = JSON.stringify(new URL("../src/compile-cache.ts", import.meta.url).href);
      const script = path.join(root, "start.mjs");
      fs.writeFileSync(script, `
        import { ensureLiftoffOnly } from ${liftoff};
        import { compileCacheEnv, saveCompileCache } from ${cache};
        ensureLiftoffOnly(undefined, () => compileCacheEnv(process.env.STORAGE));
        saveCompileCache();
        console.log(process.env.NODE_COMPILE_CACHE);
        process.kill(process.pid, "SIGKILL");
      `);
      const env: NodeJS.ProcessEnv = { ...process.env, STORAGE: root };
      delete env.NODE_COMPILE_CACHE;
      delete env.NODE_DISABLE_COMPILE_CACHE;
      delete env.SLIPSTREAM_LIFTOFF_ONLY;
      delete env.SLIPSTREAM_LIFTOFF_RELAUNCHED;
      const dir = path.join(root, "compile-cache");
      const start = () => spawnSync(process.execPath, [script], { env, encoding: "utf8" });
      assert.equal(start().stdout.trim(), dir);
      const files = fs.readdirSync(dir, { recursive: true, encoding: "utf8" })
        .map((f) => path.join(dir, f)).filter((f) => fs.statSync(f).isFile());
      assert.ok(files.length > 0, "nothing was saved before the SIGKILL");
      for (const f of files) fs.writeFileSync(f, fs.readFileSync(f).subarray(0, 40));
      assert.equal(start().stdout.trim(), dir);
    });
});
