/**
 * Typechecks small apps against the published type declarations, with only the type
 * packages that such an app would have. `skipLibCheck` is off, so our own `.d.ts` count.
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
const TSC = path.join(REPO_ROOT, "node_modules", "typescript", "bin", "tsc");

// The compiler gives the same result under Bun, whose 5 s hook limit it can exceed in CI.
describe("published type declarations", { skip: "bun" in process.versions, concurrency: true }, () => {
  let root: string;

  before(async () => {
    root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-types-")));
    await run(process.execPath, [
      TSC,
      "-p", path.join(REPO_ROOT, "tsconfig.package.json"),
      "--emitDeclarationOnly",
      "--outDir", path.join(root, "dist"),
    ]);
  });

  after(() => fs.rmSync(root, { recursive: true, force: true }));

  async function typecheck(name: string, source: string, installed: string[]): Promise<string> {
    const app = path.join(root, name);
    const pkg = path.join(app, "node_modules", "slipstream-ts");
    fs.mkdirSync(pkg, { recursive: true });
    fs.cpSync(path.join(root, "dist"), path.join(pkg, "dist"), { recursive: true });
    fs.copyFileSync(path.join(REPO_ROOT, "package.json"), path.join(pkg, "package.json"));
    for (const dependency of installed) {
      const link = path.join(app, "node_modules", dependency);
      fs.mkdirSync(path.dirname(link), { recursive: true });
      fs.symlinkSync(path.join(REPO_ROOT, "node_modules", dependency), link, "junction");
    }
    fs.writeFileSync(path.join(app, "package.json"), JSON.stringify({ name, type: "module" }));
    fs.writeFileSync(path.join(app, "app.ts"), source);
    const args = ["--noEmit", "--strict", "--skipLibCheck", "false", "--target", "es2022"];
    args.push("--module", "nodenext", "--lib", "es2023,dom,dom.iterable,dom.asynciterable");
    // Since TypeScript 6, an app has to name the global type packages it uses.
    if (installed.includes("@types/node")) args.push("--types", "node");
    args.push("app.ts");
    return run(process.execPath, [TSC, ...args], { cwd: app }).then(
      () => "",
      (error: { stdout: string; stderr: string }) => error.stdout + error.stderr
    );
  }

  it("needs no Node.js or pg types in a browser app", async () => {
    const source = `import { ShapeStream, createLiveQuery } from "slipstream-ts";
import { useLiveQuery } from "slipstream-ts/react";
export const used = [ShapeStream, createLiveQuery, useLiveQuery];
`;
    assert.equal(await typecheck("client", source, ["react", "@types/react"]), "");
  });

  it("needs only Node.js types in a server app", async () => {
    const source = `import { defineConfig, startServer } from "slipstream-ts/server";
export const start: typeof startServer = startServer;
export default defineConfig({ dashboard: { enabled: true, password: process.env.DASHBOARD_PASSWORD } });
`;
    const installed = ["@types/node", "libpg-query", "@tanstack/db-ivm"];
    assert.equal(await typecheck("server", source, installed), "");
  });
});
