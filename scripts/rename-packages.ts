/**
 * One-command package rename helper for rebranding both npm packages cleanly.
 *
 * Examples:
 *   npm run rename-packages -- --client @newbrand/client --server @newbrand/server
 *   npm run rename-packages -- --scope @newbrand --base sync
 *   npm run rename-packages -- --client mybrand-client --server mybrand --bin mybrand
 *   npm run rename-packages -- --client @newbrand/client --server @newbrand/server --dry-run
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const THIS_DIR = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(THIS_DIR, "..");

const NPM_PACKAGE_NAME_RE =
  /^(?:@[a-z0-9-~][a-z0-9-._~]*\/)?[a-z0-9-~][a-z0-9-._~]*$/;

export interface RenamePackagesOptions {
  repoRoot?: string;
  clientName: string;
  serverName: string;
  binName?: string;
  dryRun?: boolean;
}

export interface RenamePackagesResult {
  oldClientName: string;
  newClientName: string;
  oldServerName: string;
  newServerName: string;
  updatedFiles: string[];
  deprecateCommands: string[];
}

export function validateNpmPackageName(name: string): void {
  if (!name || name.length > 214 || !NPM_PACKAGE_NAME_RE.test(name)) {
    throw new Error(
      `Invalid npm package name "${name}". Must be lowercase, <= 214 chars, and match npm naming rules.`
    );
  }
}

function defaultBinNameFromPackage(pkgName: string): string {
  const slashIdx = pkgName.indexOf("/");
  return slashIdx >= 0 ? pkgName.slice(slashIdx + 1) : pkgName;
}

export function renamePackages(
  options: RenamePackagesOptions
): RenamePackagesResult {
  const repoRoot = options.repoRoot ?? REPO_ROOT;
  const { clientName, serverName, dryRun = false } = options;

  validateNpmPackageName(clientName);
  validateNpmPackageName(serverName);
  if (clientName === serverName) {
    throw new Error(
      `Client package name ("${clientName}") and server package name ("${serverName}") must be distinct.`
    );
  }

  const rootPkgPath = path.join(repoRoot, "package.json");
  const rootLockPath = path.join(repoRoot, "package-lock.json");
  const clientPkgPath = path.join(repoRoot, "packages", "client", "package.json");
  const clientReadmePath = path.join(repoRoot, "packages", "client", "README.md");

  const rootPkg = JSON.parse(fs.readFileSync(rootPkgPath, "utf8")) as Record<
    string,
    unknown
  >;
  const clientPkg = JSON.parse(fs.readFileSync(clientPkgPath, "utf8")) as Record<
    string,
    unknown
  >;

  const oldServerName = String(rootPkg.name);
  const oldClientName = String(clientPkg.name);

  rootPkg.name = serverName;
  const primaryBin = options.binName ?? defaultBinNameFromPackage(serverName);
  const existingBins =
    rootPkg.bin && typeof rootPkg.bin === "object"
      ? (rootPkg.bin as Record<string, string>)
      : {};
  const cliTarget =
    Object.values(existingBins)[0] ?? "./dist/cli.js";
  const nextBins: Record<string, string> = {
    [primaryBin]: cliTarget,
  };
  if (primaryBin !== "electric-ts") {
    nextBins["electric-ts"] = cliTarget;
  }
  rootPkg.bin = nextBins;

  clientPkg.name = clientName;

  const updatedFiles: string[] = [];

  if (!dryRun) {
    fs.writeFileSync(rootPkgPath, `${JSON.stringify(rootPkg, null, 2)}\n`);
    fs.writeFileSync(clientPkgPath, `${JSON.stringify(clientPkg, null, 2)}\n`);
  }
  updatedFiles.push("package.json", "packages/client/package.json");

  if (fs.existsSync(rootLockPath)) {
    const rootLock = JSON.parse(fs.readFileSync(rootLockPath, "utf8")) as Record<
      string,
      unknown
    >;
    rootLock.name = serverName;
    const packagesMap = rootLock.packages as
      | Record<string, Record<string, unknown>>
      | undefined;
    if (packagesMap && packagesMap[""]) {
      packagesMap[""].name = serverName;
    }
    if (!dryRun) {
      fs.writeFileSync(rootLockPath, `${JSON.stringify(rootLock, null, 2)}\n`);
    }
    updatedFiles.push("package-lock.json");
  }

  if (fs.existsSync(clientReadmePath)) {
    const readme = fs.readFileSync(clientReadmePath, "utf8");
    const nextReadme = readme.split(oldClientName).join(clientName);
    if (nextReadme !== readme) {
      if (!dryRun) {
        fs.writeFileSync(clientReadmePath, nextReadme);
      }
      updatedFiles.push("packages/client/README.md");
    }
  }

  const deprecateCommands: string[] = [];
  if (oldClientName !== clientName) {
    deprecateCommands.push(
      `npm deprecate "${oldClientName}@*" "Renamed to ${clientName} — please install ${clientName} instead"`
    );
  }
  if (oldServerName !== serverName) {
    deprecateCommands.push(
      `npm deprecate "${oldServerName}@*" "Renamed to ${serverName} — please install ${serverName} instead"`
    );
  }

  return {
    oldClientName,
    newClientName: clientName,
    oldServerName,
    newServerName: serverName,
    updatedFiles,
    deprecateCommands,
  };
}

function readFlag(argv: readonly string[], flag: string): string | undefined {
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg === flag) return argv[i + 1];
    if (arg.startsWith(`${flag}=`)) return arg.slice(flag.length + 1);
  }
  return undefined;
}

function printUsage(): void {
  console.log(`Usage:
  npm run rename-packages -- --client <new-client-pkg> --server <new-server-pkg> [--bin <cli-name>] [--dry-run]
  npm run rename-packages -- --scope <@org> [--base <brand>] [--dry-run]

Examples:
  npm run rename-packages -- --client @acme/sync-client --server @acme/sync
  npm run rename-packages -- --scope @acme --base sync
  npm run rename-packages -- --client syncdb-client --server syncdb --bin syncdb`);
}

function main(): void {
  const argv = process.argv.slice(2);
  if (argv.includes("--help") || argv.includes("-h") || argv.length === 0) {
    printUsage();
    process.exit(argv.length === 0 ? 1 : 0);
  }

  const scope = readFlag(argv, "--scope");
  const base = readFlag(argv, "--base") ?? "electric";
  let clientName = readFlag(argv, "--client");
  let serverName = readFlag(argv, "--server");

  if (scope) {
    const normalizedScope = scope.startsWith("@") ? scope : `@${scope}`;
    serverName = serverName ?? `${normalizedScope}/${base}`;
    clientName = clientName ?? `${normalizedScope}/${base}-client`;
  }

  if (!clientName || !serverName) {
    console.error(
      "Error: Provide either `--client <name> --server <name>` or `--scope <@org> [--base <brand>]`."
    );
    printUsage();
    process.exit(1);
  }

  const binName = readFlag(argv, "--bin");
  const dryRun = argv.includes("--dry-run");

  const result = renamePackages({
    clientName,
    serverName,
    binName,
    dryRun,
  });

  console.log(
    `${dryRun ? "[dry-run] Would rename" : "Renamed"} npm packages:`
  );
  console.log(`  Client: ${result.oldClientName} -> ${result.newClientName}`);
  console.log(`  Server: ${result.oldServerName} -> ${result.newServerName}`);
  console.log(`  Files:  ${result.updatedFiles.join(", ")}`);

  if (result.deprecateCommands.length > 0) {
    console.log(`\nNext steps to publish under the new brand & redirect old npm names:`);
    console.log(`  1. Commit & push a release tag (e.g. \`git tag v0.2.0 && git push --tags\`), or run:`);
    console.log(`       npm --prefix packages/client publish --access public`);
    console.log(`       npm publish --access public`);
    console.log(`  2. Point existing npm installs of the old names at the new ones:`);
    for (const cmd of result.deprecateCommands) {
      console.log(`       ${cmd}`);
    }
  }
}

if (
  process.argv[1] &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  main();
}
