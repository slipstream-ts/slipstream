/**
 * Runs the built package the way `npx slipstream-ts` does: from outside the folder that
 * holds `slipstream.config.ts`, which may have no local install and any package type.
 */
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { promisify } from "node:util";

const run = promisify(execFile);
const REPO_ROOT = path.resolve(import.meta.dirname, "..");
const COMMONJS_MANIFEST = JSON.stringify({ name: "app", version: "1.0.0", type: "commonjs" });
const CONFIG = `import { defineConfig } from "slipstream-ts/server";
const password: string = "test";
console.log("config loaded");
export default defineConfig({ dashboard: { enabled: true, password } });
`;

// Bun resolves and loads config files by its own rules.
describe("config files with npx", { skip: "bun" in process.versions, concurrency: true }, () => {
  let root: string;
  let cli: string;

  before(async () => {
    root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-npx-")));
    const pkg = path.join(root, "npx-cache", "slipstream-ts");
    fs.mkdirSync(pkg, { recursive: true });
    fs.copyFileSync(path.join(REPO_ROOT, "package.json"), path.join(pkg, "package.json"));
    fs.symlinkSync(path.join(REPO_ROOT, "node_modules"), path.join(pkg, "node_modules"), "junction");
    await run(process.execPath, [
      path.join(REPO_ROOT, "node_modules", "typescript", "bin", "tsc"),
      "-p", path.join(REPO_ROOT, "tsconfig.package.json"),
      "--outDir", path.join(pkg, "dist"),
    ]);
    cli = path.join(pkg, "dist", "cli.js");
  });

  after(() => fs.rmSync(root, { recursive: true, force: true }));

  /** Starts the CLI with a database that refuses connections, so that it always exits. */
  async function start(name: string, files: Record<string, string>): Promise<string> {
    const cwd = path.join(root, name);
    for (const [file, content] of Object.entries(files)) {
      fs.mkdirSync(path.dirname(path.join(cwd, file)), { recursive: true });
      fs.writeFileSync(path.join(cwd, file), content);
    }
    const env: NodeJS.ProcessEnv = { PATH: process.env.PATH, HOME: process.env.HOME };
    Object.assign(env, {
      DATABASE_URL: "postgres://u:p@127.0.0.1:1/none",
      HOST: "127.0.0.1",
      SLIPSTREAM_INSECURE: "true",
      SQLITE_PATH: ":memory:",
    });
    const result = await run(process.execPath, [cli], { cwd, env, timeout: 30_000 }).catch(
      (error: { stdout: string; stderr: string }) => error
    );
    return result.stdout + result.stderr;
  }

  function assertLoaded(output: string, marker = "config loaded"): void {
    assert.ok(output.includes(marker), output);
    assert.match(output, /PostgreSQL connection failed/);
  }

  it("loads a config from a folder with nothing else in it", async () => {
    assertLoaded(await start("empty", { "slipstream.config.ts": CONFIG }));
  });

  it("loads ES module configs and their helpers in a CommonJS package", async () => {
    const [ts, js] = await Promise.all([
      start("commonjs-ts", {
        "package.json": COMMONJS_MANIFEST,
        "slipstream.config.ts": `import { note } from "./helper.ts";\nnote();\n${CONFIG}`,
        "helper.ts": `export const note = (): void => console.log("helper loaded");\n`,
      }),
      start("commonjs-js", {
        "package.json": COMMONJS_MANIFEST,
        "slipstream.config.js": CONFIG.replace(": string", ""),
      }),
    ]);
    assertLoaded(ts);
    assertLoaded(ts, "helper loaded");
    assertLoaded(js);
  });

  it("still loads a config written as CommonJS", async () => {
    const body = `const path = require("node:path");
console.log("config loaded", path.basename(__filename));
module.exports = { dashboard: { enabled: true, password: "test" } };
`;
    const [ts, js] = await Promise.all([
      start("require-ts", { "package.json": COMMONJS_MANIFEST, "slipstream.config.ts": body }),
      start("require-js", { "package.json": COMMONJS_MANIFEST, "slipstream.config.js": body }),
    ]);
    assertLoaded(ts, "config loaded slipstream.config.ts");
    assertLoaded(js, "config loaded slipstream.config.js");
  });

  it("prefers the version installed in the project", async () => {
    const output = await start("installed", {
      "package.json": COMMONJS_MANIFEST,
      "slipstream.config.ts": CONFIG,
      "node_modules/slipstream-ts/package.json": JSON.stringify({
        name: "slipstream-ts",
        type: "module",
        exports: { "./server": "./server.js" },
      }),
      "node_modules/slipstream-ts/server.js": `console.log("local copy");\nexport const defineConfig = (config) => config;\n`,
    });
    assertLoaded(output);
    assertLoaded(output, "local copy");
  });

  it("still reports other packages that are not installed", async () => {
    const output = await start("missing", {
      "slipstream.config.ts": `import "some-auth-sdk";\n${CONFIG}`,
    });
    assert.match(output, /Cannot find package 'some-auth-sdk'/);
  });
});
