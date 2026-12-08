#!/usr/bin/env node
/**
 * Idempotent Always-On Single-Replica Deployer for `electric-ts`:
 *   npm run deploy
 *   npm run deploy:railway
 *   npm run deploy:fly
 *   npm run deploy:render
 *   npm run deploy:vps
 *
 * Node 24 is the default runtime. Add `--runtime bun` (or set `ELECTRIC_DEPLOY_RUNTIME=bun`)
 * to deploy on Bun instead, e.g. `npm run deploy:fly -- --runtime bun`.
 */

import { spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { realpathSync } from "node:fs";
import readline from "node:readline/promises";
import { pathToFileURL } from "node:url";

type Target = "railway" | "fly" | "render" | "vps";
type Runtime = "node" | "bun";

/**
 * Splits `--runtime <name>` / `--runtime=<name>` out of the arguments. The flag wins over
 * `ELECTRIC_DEPLOY_RUNTIME`; with neither, the runtime is Node.
 */
export function parseDeployArgs(
  argv: readonly string[],
  env: Readonly<Record<string, string | undefined>> = process.env
): { target: string | undefined; runtime: Runtime } {
  let requested = env.ELECTRIC_DEPLOY_RUNTIME;
  const rest: string[] = [];
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg === "--runtime") {
      requested = argv[++i] ?? "";
    } else if (arg.startsWith("--runtime=")) {
      requested = arg.slice("--runtime=".length);
    } else {
      rest.push(arg);
    }
  }
  const runtime = (requested ?? "node").trim().toLowerCase();
  if (runtime !== "node" && runtime !== "bun") {
    throw new Error(`Unknown runtime "${requested}". Use "node" (default) or "bun".`);
  }
  return { target: rest[0]?.toLowerCase(), runtime };
}

function run(cmd: string, args: string[]): number {
  return spawnSync(cmd, args, { stdio: "inherit", encoding: "utf8" }).status ?? 1;
}

function captureJson<T>(cmd: string, args: string[]): T | null {
  const res = spawnSync(cmd, args, { stdio: "pipe", encoding: "utf8" });
  if (res.status !== 0 || !res.stdout) return null;
  try {
    return JSON.parse(res.stdout) as T;
  } catch {
    return null;
  }
}

function hasBinary(bin: string): boolean {
  return spawnSync("which", [bin], { stdio: "ignore" }).status === 0;
}

async function main(): Promise<void> {
  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout,
  });

  try {
    let parsed: ReturnType<typeof parseDeployArgs>;
    try {
      parsed = parseDeployArgs(process.argv.slice(2));
    } catch (err) {
      console.error(err instanceof Error ? err.message : String(err));
      process.exit(1);
    }
    const { runtime } = parsed;
    let target = parsed.target as Target | undefined;
    if (!target || !["railway", "fly", "render", "vps"].includes(target)) {
      console.log("\n⚡ electric-ts — Always-On Deployer\n");
      console.log("  1) railway  — Native Node 24 + /data volume (~$2-$3/mo usage)");
      console.log("  2) fly      — 512MB Fly Machine + 3GB NVMe (~$4.14/mo)");
      console.log("  3) render   — Render Starter + 3GB disk (~$7.75/mo)");
      console.log("  4) vps      — Linux VM systemd service (~$4-$6/mo)\n");
      const ans = (await rl.question("Choose target [1-4]: ")).trim().toLowerCase();
      target = ({ "1": "railway", railway: "railway", "2": "fly", fly: "fly", "3": "render", render: "render", "4": "vps", vps: "vps" } as Record<string, Target>)[ans];
      if (!target) {
        console.error("Invalid target.");
        process.exit(1);
      }
    }

    if (target === "railway") {
      if (runtime === "bun") {
        // `railway up` always uses `railway.json`, so the start command cannot be switched from here.
        console.error("\nBun on Railway needs a one-line change to `railway.json` first:");
        console.error('  "startCommand": "bun src/cli.ts"');
        console.error("Railpack installs Bun when the start command uses it. Pin the version with");
        console.error("the service variable RAILPACK_BUN_VERSION (1.4 or newer), then run");
        console.error("`npm run deploy:railway` without `--runtime`.");
        process.exit(1);
      }
      console.log("\n🚂 Deploying to Railway (Node 24, zero Docker)...");
      const existingVars =
        captureJson<Record<string, string>>("npx", [
          "-y",
          "@railway/cli",
          "variable",
          "list",
          "--json",
        ]) ?? {};

      let databaseUrl = process.env.DATABASE_URL ?? existingVars.DATABASE_URL ?? "";
      if (!databaseUrl) {
        databaseUrl = (
          await rl.question("Enter DATABASE_URL (postgres://...): ")
        ).trim();
      }

      const secret =
        process.env.ELECTRIC_SECRET ??
        existingVars.ELECTRIC_SECRET ??
        randomBytes(32).toString("hex");
      const createdNewSecret = !existingVars.ELECTRIC_SECRET && !process.env.ELECTRIC_SECRET;

      const volumes = captureJson<unknown[]>("npx", [
        "-y",
        "@railway/cli",
        "volume",
        "list",
        "--json",
      ]);
      if (Array.isArray(volumes) && volumes.length === 0) {
        console.log("📦 Attaching persistent /data volume...");
        run("npx", ["-y", "@railway/cli", "volume", "add", "--mount-path", "/data"]);
      }

      const varArgs = [
        "-y",
        "@railway/cli",
        "variable",
        "set",
        `ELECTRIC_SECRET=${secret}`,
        "ELECTRIC_STORAGE_DIR=/data",
        "HOST=0.0.0.0",
        "PORT=3000",
        "RAILWAY_RUN_UID=0",
      ];
      if (databaseUrl && databaseUrl !== existingVars.DATABASE_URL) {
        varArgs.push(`DATABASE_URL=${databaseUrl}`);
      }
      run("npx", varArgs);
      run("npx", ["-y", "@railway/cli", "domain"]);

      const code = run("npx", ["-y", "@railway/cli", "up", "--ci"]);
      if (code !== 0) process.exit(code);
      if (createdNewSecret) {
        console.log(`\n🔑 Generated ELECTRIC_SECRET=${secret}`);
      }
      console.log("\n✅ Live on Railway!");
      return;
    }

    if (target === "fly") {
      const flyBin = hasBinary("fly") ? "fly" : hasBinary("flyctl") ? "flyctl" : null;
      if (!flyBin) {
        console.error("Install Fly CLI first: brew install flyctl");
        process.exit(1);
      }

      const existingSecrets =
        captureJson<Array<{ Name?: string; name?: string }>>(flyBin, [
          "secrets",
          "list",
          "--json",
        ]) ?? [];
      const hasSecret = existingSecrets.some(
        (s) => (s.Name ?? s.name) === "ELECTRIC_SECRET"
      );
      const hasDb = existingSecrets.some(
        (s) => (s.Name ?? s.name) === "DATABASE_URL"
      );

      let databaseUrl = process.env.DATABASE_URL ?? "";
      if (!databaseUrl && !hasDb) {
        databaseUrl = (
          await rl.question("Enter DATABASE_URL (postgres://...): ")
        ).trim();
      }

      run(flyBin, ["apps", "create", "electric-ts"]);

      const secretPairs: string[] = [];
      if (databaseUrl) secretPairs.push(`DATABASE_URL=${databaseUrl}`);
      let generatedSecret: string | null = null;
      if (process.env.ELECTRIC_SECRET) {
        secretPairs.push(`ELECTRIC_SECRET=${process.env.ELECTRIC_SECRET}`);
      } else if (!hasSecret) {
        generatedSecret = randomBytes(32).toString("hex");
        secretPairs.push(`ELECTRIC_SECRET=${generatedSecret}`);
      }
      if (secretPairs.length > 0) {
        run(flyBin, ["secrets", "set", ...secretPairs]);
      }

      // `fly.toml` [[mounts]] auto-provisions `electric_data` on first `--ha=false` deploy
      const deployArgs = ["deploy", "--ha=false"];
      if (runtime === "bun") {
        console.log("\n🥟 Building the Bun image (deploy/fly.bun.Dockerfile)...");
        deployArgs.push("--dockerfile", "deploy/fly.bun.Dockerfile");
      }
      const code = run(flyBin, deployArgs);
      if (code !== 0) process.exit(code);
      if (generatedSecret) {
        console.log(`\n🔑 Generated ELECTRIC_SECRET=${generatedSecret}`);
      }
      console.log("\n✅ Live on Fly.io!");
      return;
    }

    if (target === "render") {
      console.log("\n🎯 Render Blueprint (`render.yaml`):");
      console.log("  1. Push this repo to GitHub.");
      console.log("  2. Open https://dashboard.render.com/blueprints -> New Blueprint Instance -> select your repo.");
      console.log("  3. Enter `DATABASE_URL` when prompted (Render auto-creates the 3GB `/data` disk & `ELECTRIC_SECRET`).");
      if (runtime === "bun") {
        console.log("\n  For Bun, edit `render.yaml` before step 1:");
        console.log("    startCommand: bun src/cli.ts");
        console.log("    envVars: add `BUN_VERSION` with a 1.4+ version (Render only installs Bun when it is set)");
      }
      return;
    }

    const secret = process.env.ELECTRIC_SECRET ?? randomBytes(32).toString("hex");
    console.log("\n🖥️  Linux VPS (`deploy/electric-ts.service`):");
    console.log("  sudo git clone <repo-url> /opt/electric-ts && sudo mkdir -p /var/lib/electric-ts");
    console.log(`  printf 'DATABASE_URL="postgres://..."\\nELECTRIC_SECRET="${secret}"\\n' | sudo tee /etc/electric-ts.env >/dev/null`);
    console.log("  sudo cp /opt/electric-ts/deploy/electric-ts.service /etc/systemd/system/");
    if (runtime === "bun") {
      console.log("  sudo sed -i 's|/usr/bin/env node src/cli.ts|/usr/bin/env bun src/cli.ts|' /etc/systemd/system/electric-ts.service");
    }
    console.log("  sudo systemctl daemon-reload && sudo systemctl enable --now electric-ts");
  } finally {
    rl.close();
  }
}

// Run only when invoked directly, so tests can import `parseDeployArgs`.
function isMainModule(): boolean {
  const invokedPath = process.argv[1];
  if (!invokedPath) return false;
  try {
    return import.meta.url === pathToFileURL(realpathSync(invokedPath)).href;
  } catch {
    return false;
  }
}

if (isMainModule()) {
  void main();
}
