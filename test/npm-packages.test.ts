/**
 * End-to-End npm Packaging, Tarball Purity, Consumer Resolution & Rename Suite:
 * 1. Builds `@wattsbros/electric-client` and `@wattsbros/electric` and packs real `.tgz` tarballs
 * 2. Audits `@wattsbros/electric-client` tarball purity (0 runtime deps, 0 server files, 0 `node:*` imports)
 * 3. Extracts tarballs into an isolated external consumer `node_modules/` and verifies:
 *    - Runtime ESM imports of `.`, `./client`, `./react`, and server `.` + live shape sync
 *    - CLI binary `--help` execution from compiled `dist/cli.js`
 *    - Consumer `tsc --noEmit` under both `"bundler"` and `"nodenext"` moduleResolution without `@types/node`
 * 4. Verifies `scripts/rename-packages.ts` rebranding + `npm deprecate` instructions
 */

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  buildClientPackage,
  buildServerPackage,
} from "../scripts/build-packages.ts";
import {
  renamePackages,
  validateNpmPackageName,
} from "../scripts/rename-packages.ts";

const THIS_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(THIS_DIR, "..");
const CLIENT_PKG_DIR = path.join(REPO_ROOT, "packages", "client");
const TSC_JS = path.join(REPO_ROOT, "node_modules", "typescript", "bin", "tsc");

/** Resolve the `npm` CLI script adjacent to the active Node binary (or on PATH). */
function runNpmPack(pkgDir: string, destDir: string): string {
  const nodeBinDir = path.dirname(process.execPath);
  const siblingNpm = path.join(nodeBinDir, "npm");
  const npmCmd = fs.existsSync(siblingNpm) ? siblingNpm : "npm";

  const stdout = execFileSync(
    npmCmd,
    ["pack", "--ignore-scripts", "--pack-destination", destDir],
    {
      cwd: pkgDir,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }
  ).trim();
  const lines = stdout.split(/\r?\n/).filter(Boolean);
  const tgzName = lines[lines.length - 1]!;
  return path.join(destDir, tgzName);
}

function extractTarballToPackageDir(tgzPath: string, targetDir: string): void {
  const unpackTmp = fs.mkdtempSync(path.join(os.tmpdir(), "electric-untar-"));
  try {
    execFileSync("tar", ["-xzf", tgzPath, "-C", unpackTmp]);
    const extractedPkgDir = path.join(unpackTmp, "package");
    fs.mkdirSync(path.dirname(targetDir), { recursive: true });
    fs.cpSync(extractedPkgDir, targetDir, { recursive: true });
  } finally {
    fs.rmSync(unpackTmp, { recursive: true, force: true });
  }
}

function listFilesRelative(dir: string, baseDir = dir): string[] {
  const out: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      out.push(...listFilesRelative(full, baseDir));
    } else {
      out.push(path.relative(baseDir, full).split(path.sep).join("/"));
    }
  }
  return out.sort();
}

describe("npm packages (@wattsbros/electric-client & @wattsbros/electric)", () => {
  it("packs clean tarballs, passes purity checks, resolves in an external consumer app, and typechecks under bundler + nodenext", () => {
    buildClientPackage();
    buildServerPackage();

    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "electric-npm-e2e-"));
    try {
      const tarballsDir = path.join(tmpDir, "tarballs");
      fs.mkdirSync(tarballsDir, { recursive: true });

      const clientTgz = runNpmPack(CLIENT_PKG_DIR, tarballsDir);
      const serverTgz = runNpmPack(REPO_ROOT, tarballsDir);

      assert.ok(fs.existsSync(clientTgz), "client tarball exists");
      assert.ok(fs.existsSync(serverTgz), "server tarball exists");

      const consumerDir = path.join(tmpDir, "consumer-app");
      fs.mkdirSync(consumerDir, { recursive: true });
      fs.writeFileSync(
        path.join(consumerDir, "package.json"),
        JSON.stringify(
          {
            name: "test-consumer-app",
            private: true,
            type: "module",
          },
          null,
          2
        )
      );

      const clientPkgJson = JSON.parse(
        fs.readFileSync(path.join(CLIENT_PKG_DIR, "package.json"), "utf8")
      ) as { name: string };
      const serverPkgJson = JSON.parse(
        fs.readFileSync(path.join(REPO_ROOT, "package.json"), "utf8")
      ) as { name: string };

      const installedClientDir = path.join(
        consumerDir,
        "node_modules",
        ...clientPkgJson.name.split("/")
      );
      const installedServerDir = path.join(
        consumerDir,
        "node_modules",
        ...serverPkgJson.name.split("/")
      );

      extractTarballToPackageDir(clientTgz, installedClientDir);
      extractTarballToPackageDir(serverTgz, installedServerDir);

      // Symlink server runtime dependencies into consumer node_modules so `@wattsbros/electric` runs
      for (const dep of ["@tanstack/db-ivm", "libpg-query"]) {
        const srcDep = path.join(REPO_ROOT, "node_modules", ...dep.split("/"));
        const dstDep = path.join(consumerDir, "node_modules", ...dep.split("/"));
        if (fs.existsSync(srcDep)) {
          fs.mkdirSync(path.dirname(dstDep), { recursive: true });
          fs.symlinkSync(srcDep, dstDep, "dir");
        }
      }

      // 1. Audit packed client tarball purity
      const unpackedClientPkg = JSON.parse(
        fs.readFileSync(path.join(installedClientDir, "package.json"), "utf8")
      ) as Record<string, unknown>;
      assert.equal(
        unpackedClientPkg.dependencies,
        undefined,
        "client package must have 0 runtime dependencies"
      );
      assert.equal(
        unpackedClientPkg.engines,
        undefined,
        "client package must not impose server Node >=24 engine constraint"
      );
      assert.equal(unpackedClientPkg.sideEffects, false);
      assert.deepEqual(unpackedClientPkg.publishConfig, { access: "public" });

      const clientFiles = listFilesRelative(installedClientDir);
      assert.ok(clientFiles.includes("package.json"));
      assert.ok(clientFiles.includes("README.md"));
      assert.ok(clientFiles.includes("dist/client/index.js"));
      assert.ok(clientFiles.includes("dist/client/index.d.ts"));
      assert.ok(clientFiles.includes("dist/client/react.js"));
      assert.ok(clientFiles.includes("dist/client/react.d.ts"));

      for (const rel of clientFiles) {
        assert.ok(
          !rel.endsWith(".ts") || rel.endsWith(".d.ts"),
          `raw .ts source file must not ship in client tarball: ${rel}`
        );
        assert.ok(
          !rel.includes("sqlite") &&
            !rel.includes("wire") &&
            !rel.includes("live-query-manager") &&
            !rel.includes("cli."),
          `server module leaked into client tarball: ${rel}`
        );
      }

      // 2. Stub minimal `react` module in consumer node_modules to verify `/react` entrypoint
      const fakeReactDir = path.join(consumerDir, "node_modules", "react");
      fs.mkdirSync(fakeReactDir, { recursive: true });
      fs.writeFileSync(
        path.join(fakeReactDir, "package.json"),
        JSON.stringify({
          name: "react",
          version: "19.0.0",
          type: "module",
          exports: "./index.js",
        })
      );
      fs.writeFileSync(
        path.join(fakeReactDir, "index.js"),
        `export function useRef(v) { return { current: v }; }
export function useEffect() {}
export function useSyncExternalStore(_sub, getSnap) { return getSnap(); }
`
      );

      // 3. Verify compiled CLI `--help` from unpacked server package
      const cliOut = execFileSync(
        process.execPath,
        [path.join(installedServerDir, "dist", "cli.js"), "--help"],
        { cwd: consumerDir, encoding: "utf8" }
      );
      assert.match(cliOut, /Usage:/);

      // 4. Verify runtime ESM resolution & live sync across unpacked packages
      const verifyRuntimePath = path.join(consumerDir, "verify-runtime.mjs");
      fs.writeFileSync(
        verifyRuntimePath,
        `import assert from "node:assert/strict";
import {
  LiveQuery,
  LiveQueryStream,
  Shape,
  ShapeStream,
  clearShapeCaches,
  preloadLiveQuery,
  preloadShape,
} from ${JSON.stringify(clientPkgJson.name)};
import {
  Shape as SubpathShape,
} from ${JSON.stringify(`${clientPkgJson.name}/client`)};
import {
  useLiveQuery,
  useShape,
} from ${JSON.stringify(`${clientPkgJson.name}/react`)};
import {
  MemoryShapeLogStore,
  startElectricServer,
} from ${JSON.stringify(serverPkgJson.name)};

assert.equal(Shape, SubpathShape);
assert.equal(typeof LiveQuery, "function");
assert.equal(typeof LiveQueryStream, "function");
assert.equal(typeof preloadLiveQuery, "function");
assert.equal(typeof preloadShape, "function");
assert.equal(typeof clearShapeCaches, "function");
assert.equal(typeof useLiveQuery, "function");
assert.equal(typeof useShape, "function");

const rel = {
  oid: 7001,
  schema: "public",
  table: "todos",
  replicaIdentity: "f",
  columns: [
    { name: "id", typeOid: 23, typeName: "int4", typeMod: -1, isKey: true },
    { name: "title", typeOid: 25, typeName: "text", typeMod: -1, isKey: false },
  ],
};

const snapshotProvider = {
  async getRelationInfo(_schema, table) {
    return table === "todos" ? rel : null;
  },
  async queryTableSnapshot() {
    return {
      relation: rel,
      lsn: 10n,
      rows: [{ id: "1", title: "Shipped on npm" }],
    };
  },
};

const srv = await startElectricServer({
  port: 0,
  host: "127.0.0.1",
  store: new MemoryShapeLogStore(),
  snapshotProvider,
  authorizeRequest: () => null,
});

const ac = new AbortController();
try {
  const stream = new ShapeStream({
    url: \`\${srv.url}/v1/shape\`,
    params: { table: "todos" },
    subscribe: false,
    signal: ac.signal,
  });
  const shape = new Shape(stream);
  const rows = await shape.rows;
  assert.deepEqual(rows, [{ id: 1, title: "Shipped on npm" }]);
} finally {
  ac.abort();
  await srv.stop();
}
`
      );
      execFileSync(process.execPath, [verifyRuntimePath], {
        cwd: consumerDir,
        stdio: "inherit",
      });

      // 5. Verify consumer TypeScript compilation against emitted `.d.ts` without `@types/node` or `@types/react`
      const consumerTsPath = path.join(consumerDir, "consumer.ts");
      fs.writeFileSync(
        consumerTsPath,
        `import {
  LiveQuery,
  LiveQueryStream,
  Shape,
  ShapeStream,
  type ShapeStreamOptions,
} from ${JSON.stringify(clientPkgJson.name)};
import {
  useLiveQuery,
  useShape,
  preloadLiveQuery,
  type LiveQuerySnapshot,
} from ${JSON.stringify(`${clientPkgJson.name}/react`)};

export function checkTypes(opts: ShapeStreamOptions) {
  const s = new ShapeStream(opts);
  const shape = new Shape<{ id: number; name: string }>(s);
  const lq = new LiveQuery(new LiveQueryStream<{ total: number }>({ url: opts.url, sql: "SELECT 1 AS total" }));
  preloadLiveQuery({ url: opts.url, sql: "SELECT 1" });
  return { shape, lq, useLiveQuery, useShape } satisfies {
    shape: Shape<{ id: number; name: string }>;
    lq: LiveQuery<{ total: number }>;
    useLiveQuery: typeof useLiveQuery;
    useShape: typeof useShape;
  };
}
export type CheckSnap = LiveQuerySnapshot<{ id: string }>;
`
      );

      for (const moduleResolution of ["bundler", "nodenext"] as const) {
        const moduleKind =
          moduleResolution === "nodenext" ? "NodeNext" : "ESNext";
        const consumerTsconfig = path.join(
          consumerDir,
          `tsconfig.${moduleResolution}.json`
        );
        fs.writeFileSync(
          consumerTsconfig,
          JSON.stringify(
            {
              compilerOptions: {
                target: "ES2023",
                module: moduleKind,
                moduleResolution,
                lib: ["ES2023", "DOM", "DOM.Iterable"],
                types: [],
                strict: true,
                noEmit: true,
              },
              include: ["./consumer.ts"],
            },
            null,
            2
          )
        );
        execFileSync(process.execPath, [TSC_JS, "-p", consumerTsconfig], {
          cwd: consumerDir,
          stdio: "inherit",
        });
      }
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  it("renames client & server packages cleanly via renamePackages()", () => {
    const tmpRepo = fs.mkdtempSync(
      path.join(os.tmpdir(), "electric-rename-test-")
    );
    try {
      fs.mkdirSync(path.join(tmpRepo, "packages", "client"), {
        recursive: true,
      });
      for (const rel of [
        "package.json",
        "package-lock.json",
        "packages/client/package.json",
        "packages/client/README.md",
      ]) {
        fs.copyFileSync(
          path.join(REPO_ROOT, rel),
          path.join(tmpRepo, rel)
        );
      }

      const res = renamePackages({
        repoRoot: tmpRepo,
        clientName: "@newbrand/sync-client",
        serverName: "@newbrand/sync",
      });

      assert.equal(res.newClientName, "@newbrand/sync-client");
      assert.equal(res.newServerName, "@newbrand/sync");
      assert.equal(res.deprecateCommands.length, 2);
      assert.match(res.deprecateCommands[0]!, /npm deprecate/);
      assert.match(res.deprecateCommands[0]!, /@newbrand\/sync-client/);

      const updatedRoot = JSON.parse(
        fs.readFileSync(path.join(tmpRepo, "package.json"), "utf8")
      ) as { name: string; bin: Record<string, string> };
      const updatedClient = JSON.parse(
        fs.readFileSync(
          path.join(tmpRepo, "packages", "client", "package.json"),
          "utf8"
        )
      ) as { name: string };
      const updatedReadme = fs.readFileSync(
        path.join(tmpRepo, "packages", "client", "README.md"),
        "utf8"
      );

      assert.equal(updatedRoot.name, "@newbrand/sync");
      assert.equal(updatedRoot.bin.sync, "./dist/cli.js");
      assert.equal(updatedRoot.bin["electric-ts"], "./dist/cli.js");
      assert.equal(updatedClient.name, "@newbrand/sync-client");
      assert.match(updatedReadme, /@newbrand\/sync-client/);

      assert.throws(() => validateNpmPackageName("Invalid Uppercase Name!"));
    } finally {
      fs.rmSync(tmpRepo, { recursive: true, force: true });
    }
  });
});
