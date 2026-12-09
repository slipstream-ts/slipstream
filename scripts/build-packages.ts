/**
 * Package build script for `@wattsbros/electric` (root server + full SDK)
 * and `@wattsbros/electric-client` (zero-dependency universal browser/React client).
 *
 * Local development (`npm start`, `npm test`, `npm run typecheck`) continues to run
 * raw `.ts` directly on Node 24+ / Bun with zero build step. This script is invoked
 * during `prepack` / `npm run build` to emit standards-compliant ESM `.js` + `.d.ts`
 * outputs for `node_modules` consumers, bundlers (Next.js, Vite, Rollup, Webpack), and `tsc`.
 */

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const THIS_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(THIS_DIR, "..");
const CLIENT_PKG_DIR = path.join(REPO_ROOT, "packages", "client");
const TSC_JS = path.join(REPO_ROOT, "node_modules", "typescript", "bin", "tsc");

interface PackageExportTarget {
  types?: string;
  default?: string;
}

function runTsc(tsconfigPath: string): void {
  if (!fs.existsSync(TSC_JS)) {
    throw new Error(
      `TypeScript compiler not found at ${TSC_JS}. Run \`npm ci\` first.`
    );
  }
  execFileSync(process.execPath, [TSC_JS, "-p", tsconfigPath], {
    cwd: REPO_ROOT,
    stdio: "inherit",
  });
}

function collectFilesRecursive(dir: string): string[] {
  const results: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectFilesRecursive(fullPath));
    } else {
      results.push(fullPath);
    }
  }
  return results;
}

function assertExportsExist(pkgDir: string): void {
  const pkgJsonPath = path.join(pkgDir, "package.json");
  const pkg = JSON.parse(fs.readFileSync(pkgJsonPath, "utf8")) as {
    name: string;
    main?: string;
    types?: string;
    bin?: string | Record<string, string>;
    exports?: Record<string, string | PackageExportTarget>;
  };

  const checkRel = (label: string, relPath: string | undefined) => {
    if (!relPath) return;
    const abs = path.resolve(pkgDir, relPath);
    if (!fs.existsSync(abs)) {
      throw new Error(
        `[${pkg.name}] Missing build artifact for ${label}: ${relPath} (${abs})`
      );
    }
  };

  checkRel("main", pkg.main);
  checkRel("types", pkg.types);

  if (typeof pkg.bin === "string") {
    checkRel("bin", pkg.bin);
  } else if (pkg.bin && typeof pkg.bin === "object") {
    for (const [binName, binTarget] of Object.entries(pkg.bin)) {
      checkRel(`bin.${binName}`, binTarget);
    }
  }

  if (pkg.exports) {
    for (const [subpath, target] of Object.entries(pkg.exports)) {
      if (typeof target === "string") {
        checkRel(`exports["${subpath}"]`, target);
      } else if (target && typeof target === "object") {
        checkRel(`exports["${subpath}"].types`, target.types);
        checkRel(`exports["${subpath}"].default`, target.default);
      }
    }
  }
}

function rewriteDeclarationExtensions(distDir: string): void {
  const dtsFiles = collectFilesRecursive(distDir).filter((f) =>
    f.endsWith(".d.ts")
  );
  for (const file of dtsFiles) {
    const content = fs.readFileSync(file, "utf8");
    const rewritten = content
      .replace(
        /((?:from|import)\s+["'])(\.\.?\/[^"']+?)\.ts(["'])/g,
        "$1$2.js$3"
      )
      .replace(
        /(import\(\s*["'])(\.\.?\/[^"']+?)\.ts(["']\s*\))/g,
        "$1$2.js$3"
      );
    if (rewritten !== content) {
      fs.writeFileSync(file, rewritten);
    }
  }
}

function assertNoRelativeTsImports(distDir: string): void {
  const files = collectFilesRecursive(distDir).filter(
    (f) => f.endsWith(".js") || f.endsWith(".d.ts")
  );
  for (const file of files) {
    const content = fs.readFileSync(file, "utf8");
    const matches = [
      ...content.matchAll(/(?:from|import)\s+["'](\.\.?\/[^"']+)["']/g),
      ...content.matchAll(/import\(\s*["'](\.\.?\/[^"']+)["']\s*\)/g),
    ];
    for (const match of matches) {
      const spec = match[1]!;
      if (spec.endsWith(".ts")) {
        throw new Error(
          `Unrewritten .ts import "${spec}" found in build artifact ${path.relative(
            REPO_ROOT,
            file
          )}`
        );
      }
    }
  }
}

function auditClientDistPurity(clientDistDir: string): void {
  const files = collectFilesRecursive(clientDistDir).filter(
    (f) => f.endsWith(".js") || f.endsWith(".d.ts")
  );
  if (files.length === 0) {
    throw new Error(`No emitted files found in ${clientDistDir}`);
  }

  const forbiddenSpecifiers = /^node:|libpg-query|@tanstack\/db-ivm/;

  for (const file of files) {
    const content = fs.readFileSync(file, "utf8");
    const importMatches = content.matchAll(
      /(?:from|import)\s+["']([^"']+)["']/g
    );
    for (const match of importMatches) {
      const spec = match[1]!;
      if (forbiddenSpecifiers.test(spec)) {
        throw new Error(
          `Forbidden server/Node import "${spec}" leaked into client artifact ${path.relative(
            REPO_ROOT,
            file
          )}`
        );
      }
    }
  }
  assertNoRelativeTsImports(clientDistDir);
}

export function buildServerPackage(): void {
  const distDir = path.join(REPO_ROOT, "dist");
  fs.rmSync(distDir, { recursive: true, force: true });
  runTsc(path.join(REPO_ROOT, "tsconfig.build.json"));
  rewriteDeclarationExtensions(distDir);
  assertNoRelativeTsImports(distDir);

  const cliJs = path.join(distDir, "cli.js");
  if (fs.existsSync(cliJs)) {
    fs.chmodSync(cliJs, 0o755);
  }
  assertExportsExist(REPO_ROOT);
}

export function buildClientPackage(): void {
  const clientDistDir = path.join(CLIENT_PKG_DIR, "dist");
  fs.rmSync(clientDistDir, { recursive: true, force: true });
  runTsc(path.join(CLIENT_PKG_DIR, "tsconfig.build.json"));
  rewriteDeclarationExtensions(clientDistDir);
  auditClientDistPurity(clientDistDir);
  assertExportsExist(CLIENT_PKG_DIR);
}

function main(): void {
  const args = new Set(process.argv.slice(2));
  const onlyServer = args.has("--server") && !args.has("--client");
  const onlyClient = args.has("--client") && !args.has("--server");

  if (!onlyClient) {
    buildServerPackage();
  }
  if (!onlyServer) {
    buildClientPackage();
  }
}

if (
  process.argv[1] &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  main();
}
