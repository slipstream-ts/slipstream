#!/usr/bin/env node
/**
 * Idempotent Always-On Single-Replica Deployer for Slipstream:
 *   npm run deploy
 *   npm run deploy:railway
 *   npm run deploy:fly
 *   npm run deploy:render
 *   npm run deploy:vps
 *
 * Optional flags:
 *   --db-region <region>   Database location (e.g. us-east-1, eu-central-1, oregon)
 *   --region <code/slug>   Provider deployment region (e.g. iad, fra, virginia, us-east4-eqdc4a)
 *   --no-write-config      Skip writing region updates to fly.toml / railway.json / render.yaml
 */

import { spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import readline from "node:readline/promises";
import {
  DB_REGIONS,
  PROVIDER_REGIONS,
  detectDbLocationFromUrl,
  recommendProviderRegion,
  resolveDbRegionInput,
  resolveProviderRegionInput,
  updateFlyTomlRegion,
  updateRailwayJsonRegion,
  updateRenderYamlRegion,
  type DbRegionId,
  type DeployTarget,
  type ProviderRegionOption,
} from "./regions.ts";

interface CliOptions {
  target?: DeployTarget;
  dbRegion?: string;
  region?: string;
  writeConfig: boolean;
}

const TARGET_LABELS: Record<DeployTarget, string> = {
  railway: "Railway",
  fly: "Fly.io",
  render: "Render",
  vps: "Linux VPS",
};

function parseArgs(argv: string[]): CliOptions {
  const opts: CliOptions = {
    dbRegion: process.env.SLIPSTREAM_DB_REGION,
    region: process.env.SLIPSTREAM_REGION,
    writeConfig: true,
  };

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (!arg) continue;
    if (arg === "--db-region" && argv[i + 1]) {
      opts.dbRegion = argv[++i];
    } else if (arg.startsWith("--db-region=")) {
      opts.dbRegion = arg.slice("--db-region=".length);
    } else if (arg === "--region" && argv[i + 1]) {
      opts.region = argv[++i];
    } else if (arg.startsWith("--region=")) {
      opts.region = arg.slice("--region=".length);
    } else if (arg === "--no-write-config") {
      opts.writeConfig = false;
    } else if (
      !arg.startsWith("-") &&
      !opts.target &&
      ["railway", "fly", "render", "vps"].includes(arg.toLowerCase())
    ) {
      opts.target = arg.toLowerCase() as DeployTarget;
    }
  }

  return opts;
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

class Prompter {
  private readonly rl: readline.Interface;
  private readonly iter: AsyncIterator<string>;

  constructor() {
    this.rl = readline.createInterface({
      input: process.stdin,
      output: process.stdout,
    });
    this.iter = this.rl[Symbol.asyncIterator]();
  }

  async question(prompt: string): Promise<string | null> {
    process.stdout.write(prompt);
    const next = await this.iter.next();
    return next.done ? null : next.value;
  }

  close(): void {
    this.rl.close();
  }
}

async function promptForDbRegion(
  rl: Prompter,
  databaseUrl: string,
  presetDbRegion?: string
): Promise<DbRegionId> {
  if (presetDbRegion) {
    const resolved = resolveDbRegionInput(presetDbRegion);
    if (resolved) {
      const opt = DB_REGIONS.find((r) => r.id === resolved)!;
      console.log(`🌎 Database location: ${opt.label} (from --db-region)`);
      return resolved;
    }
    console.warn(`⚠️  Unrecognized --db-region "${presetDbRegion}"; falling back to prompt.`);
  }

  const detected = databaseUrl ? detectDbLocationFromUrl(databaseUrl) : null;
  const detectedOption = detected?.dbRegion
    ? DB_REGIONS.find((r) => r.id === detected.dbRegion) ?? null
    : null;

  console.log("\n🌎 Database Location (colocate Slipstream near Postgres for lowest WAL latency)\n");
  if (detected?.provider && detectedOption) {
    console.log(
      `  🔎 Detected ${detected.provider} in ${detected.rawRegion} -> ${detectedOption.label}\n`
    );
  } else if (detectedOption && detected?.rawRegion) {
    console.log(
      `  🔎 Detected region ${detected.rawRegion} from DATABASE_URL -> ${detectedOption.label}\n`
    );
  } else if (detected?.provider) {
    console.log(
      `  🔎 Detected ${detected.provider} (region not encoded in URL — choose below)\n`
    );
  }

  DB_REGIONS.forEach((opt, idx) => {
    const num = String(idx + 1).padStart(2, " ");
    const tag = detectedOption?.id === opt.id ? "  ★ detected" : "";
    console.log(`  ${num}) ${opt.label} (${opt.examples})${tag}`);
  });
  console.log("");

  while (true) {
    const promptText = detectedOption
      ? `Where is your Postgres database hosted? [1-${DB_REGIONS.length} or cloud region, Enter for ${detectedOption.label}]: `
      : `Where is your Postgres database hosted? [1-${DB_REGIONS.length} or cloud region like us-east-1, eu-central-1]: `;
    const rawAnswer = await rl.question(promptText);
    if (rawAnswer === null) {
      if (detectedOption) return detectedOption.id;
      console.error("\nInput closed before a database region was selected.");
      process.exit(1);
    }
    const answer = rawAnswer.trim();
    if (!answer && detectedOption) {
      return detectedOption.id;
    }
    const resolved = resolveDbRegionInput(answer);
    if (resolved) {
      return resolved;
    }
    console.log(
      `  Please enter 1-${DB_REGIONS.length} or a cloud region (e.g. us-east-1, us-west-2, eu-central-1, ap-southeast-1).`
    );
  }
}

async function promptForProviderRegion(
  rl: Prompter,
  target: DeployTarget,
  dbRegion: DbRegionId,
  presetRegion?: string
): Promise<ProviderRegionOption> {
  const providerLabel = TARGET_LABELS[target];
  if (presetRegion) {
    const resolved = resolveProviderRegionInput(target, presetRegion);
    if (resolved) {
      console.log(`📍 ${providerLabel} region: ${resolved.code} — ${resolved.label} (from --region)`);
      return resolved;
    }
    console.warn(
      `⚠️  Unrecognized ${providerLabel} region "${presetRegion}"; falling back to prompt.`
    );
  }

  const rec = recommendProviderRegion(target, dbRegion);
  const options = PROVIDER_REGIONS[target];

  console.log(
    `\n📍 Recommended ${providerLabel} region: ${rec.region.code} — ${rec.region.label} (${rec.reason})\n`
  );

  options.forEach((opt, idx) => {
    const num = String(idx + 1).padStart(2, " ");
    const tag = opt.code === rec.region.code ? "  ★ recommended" : "";
    console.log(`  ${num}) ${opt.code.padEnd(23, " ")} — ${opt.label}${tag}`);
  });
  console.log("");

  while (true) {
    const rawAnswer = await rl.question(
      `Choose ${providerLabel} region [1-${options.length} or code, Enter for ${rec.region.code}]: `
    );
    if (rawAnswer === null || !rawAnswer.trim()) {
      return rec.region;
    }
    const answer = rawAnswer.trim();
    const resolved = resolveProviderRegionInput(target, answer);
    if (resolved) {
      return resolved;
    }
    console.log(
      `  Please enter 1-${options.length} or one of: ${options.map((o) => o.code).join(", ")}.`
    );
  }
}

function updateConfigFile(
  relativePath: string,
  updater: (content: string) => string
): boolean {
  const fullPath = resolve(process.cwd(), relativePath);
  try {
    const current = readFileSync(fullPath, "utf8");
    const updated = updater(current);
    if (updated !== current) {
      writeFileSync(fullPath, updated, "utf8");
      return true;
    }
    return false;
  } catch {
    return false;
  }
}

async function main(): Promise<void> {
  const cli = parseArgs(process.argv.slice(2));
  const rl = new Prompter();

  try {
    let target = cli.target;
    if (!target) {
      console.log("\n⚡ Slipstream — Always-On Deployer\n");
      console.log("  1) railway  — Native Node 24 + /data volume (~$2-$3/mo usage)");
      console.log("  2) fly      — 512MB Fly Machine + 3GB NVMe (~$4.14/mo)");
      console.log("  3) render   — Render Starter + 3GB disk (~$7.75/mo)");
      console.log("  4) vps      — Linux VM systemd service (~$4-$6/mo)\n");
      const ans = ((await rl.question("Choose target [1-4]: ")) ?? "").trim().toLowerCase();
      target = (
        {
          "1": "railway",
          railway: "railway",
          "2": "fly",
          fly: "fly",
          "3": "render",
          render: "render",
          "4": "vps",
          vps: "vps",
        } as Record<string, DeployTarget>
      )[ans];
      if (!target) {
        console.error("Invalid target.");
        process.exit(1);
      }
    }

    if (target === "railway") {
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
          (await rl.question("Enter DATABASE_URL (postgres://...): ")) ?? ""
        ).trim();
      }

      const dbRegion = await promptForDbRegion(rl, databaseUrl, cli.dbRegion);
      const chosenRegion = await promptForProviderRegion(rl, "railway", dbRegion, cli.region);

      if (cli.writeConfig) {
        const changed = updateConfigFile("railway.json", (content) =>
          updateRailwayJsonRegion(content, chosenRegion.code)
        );
        console.log(
          changed
            ? `📝 Updated railway.json with region "${chosenRegion.code}" (${chosenRegion.label}).`
            : `📝 railway.json already configured for region "${chosenRegion.code}".`
        );
      }
      console.log(
        `ℹ️  Tip: You can also verify/change this anytime in Railway Dashboard -> Service Settings -> Regions.`
      );

      const secret =
        process.env.SLIPSTREAM_SECRET ??
        existingVars.SLIPSTREAM_SECRET ??
        randomBytes(32).toString("hex");
      const createdNewSecret = !existingVars.SLIPSTREAM_SECRET && !process.env.SLIPSTREAM_SECRET;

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
        `SLIPSTREAM_SECRET=${secret}`,
        "SLIPSTREAM_STORAGE_DIR=/data",
        "HOST=0.0.0.0",
        "PORT=3000",
        "RAILWAY_RUN_UID=0",
        "RAILWAY_DEPLOYMENT_DRAINING_SECONDS=25",
      ];
      if (databaseUrl && databaseUrl !== existingVars.DATABASE_URL) {
        varArgs.push(`DATABASE_URL=${databaseUrl}`);
      }
      run("npx", varArgs);
      run("npx", ["-y", "@railway/cli", "domain"]);

      const code = run("npx", ["-y", "@railway/cli", "up", "--ci"]);
      if (code !== 0) process.exit(code);
      if (createdNewSecret) {
        console.log(`\n🔑 Generated SLIPSTREAM_SECRET=${secret}`);
      }
      console.log(`\n✅ Live on Railway (${chosenRegion.code} — ${chosenRegion.label})!`);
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
        (s) => (s.Name ?? s.name) === "SLIPSTREAM_SECRET"
      );
      const hasDb = existingSecrets.some(
        (s) => (s.Name ?? s.name) === "DATABASE_URL"
      );

      let databaseUrl = process.env.DATABASE_URL ?? "";
      if (!databaseUrl && !hasDb) {
        databaseUrl = (
          (await rl.question("Enter DATABASE_URL (postgres://...): ")) ?? ""
        ).trim();
      }

      const dbRegion = await promptForDbRegion(rl, databaseUrl, cli.dbRegion);
      const chosenRegion = await promptForProviderRegion(rl, "fly", dbRegion, cli.region);

      if (cli.writeConfig) {
        const changed = updateConfigFile("fly.toml", (content) =>
          updateFlyTomlRegion(content, chosenRegion.code)
        );
        console.log(
          changed
            ? `📝 Updated fly.toml primary_region = "${chosenRegion.code}" (${chosenRegion.label}).`
            : `📝 fly.toml already set to primary_region = "${chosenRegion.code}".`
        );
      }

      // Warn if an existing Fly volume is pinned to a different region
      const existingVolumes =
        captureJson<Array<{ Region?: string; region?: string; Name?: string; name?: string }>>(
          flyBin,
          ["volumes", "list", "--json"]
        ) ?? [];
      const mismatchedVol = existingVolumes.find((v) => {
        const volRegion = (v.Region ?? v.region ?? "").toLowerCase();
        return volRegion && volRegion !== chosenRegion.code;
      });
      if (mismatchedVol) {
        const oldRegion = mismatchedVol.Region ?? mismatchedVol.region;
        console.warn(
          `\n⚠️  Existing Fly volume is in region "${oldRegion}", while target region is "${chosenRegion.code}".`
        );
        console.warn(
          `   Fly volumes are region-locked. To move regions, create a volume in "${chosenRegion.code}" first:`
        );
        console.warn(
          `   ${flyBin} volumes create slipstream_data --region ${chosenRegion.code} --size 3\n`
        );
      }

      run(flyBin, ["apps", "create", "slipstream-ts"]);

      const secretPairs: string[] = [];
      if (databaseUrl) secretPairs.push(`DATABASE_URL=${databaseUrl}`);
      let generatedSecret: string | null = null;
      if (process.env.SLIPSTREAM_SECRET) {
        secretPairs.push(`SLIPSTREAM_SECRET=${process.env.SLIPSTREAM_SECRET}`);
      } else if (!hasSecret) {
        generatedSecret = randomBytes(32).toString("hex");
        secretPairs.push(`SLIPSTREAM_SECRET=${generatedSecret}`);
      }
      if (secretPairs.length > 0) {
        run(flyBin, ["secrets", "set", ...secretPairs]);
      }

      // `fly.toml` [[mounts]] auto-provisions `slipstream_data` in `primary_region` on first `--ha=false` deploy
      const code = run(flyBin, ["deploy", "--ha=false"]);
      if (code !== 0) process.exit(code);
      if (generatedSecret) {
        console.log(`\n🔑 Generated SLIPSTREAM_SECRET=${generatedSecret}`);
      }
      console.log(`\n✅ Live on Fly.io (${chosenRegion.code} — ${chosenRegion.label})!`);
      return;
    }

    if (target === "render") {
      let databaseUrl = process.env.DATABASE_URL ?? "";
      if (!databaseUrl && !cli.dbRegion) {
        databaseUrl = (
          (await rl.question(
            "Enter DATABASE_URL (optional — press Enter to pick DB region manually): "
          )) ?? ""
        ).trim();
      }

      const dbRegion = await promptForDbRegion(rl, databaseUrl, cli.dbRegion);
      const chosenRegion = await promptForProviderRegion(rl, "render", dbRegion, cli.region);

      if (cli.writeConfig) {
        const changed = updateConfigFile("render.yaml", (content) =>
          updateRenderYamlRegion(content, chosenRegion.code)
        );
        console.log(
          changed
            ? `📝 Updated render.yaml with region: ${chosenRegion.code} (${chosenRegion.label}).`
            : `📝 render.yaml already configured for region: ${chosenRegion.code}.`
        );
      }

      console.log(`\n🎯 Render Blueprint (\`render.yaml\` — region: ${chosenRegion.code}):`);
      console.log("  1. Commit and push your updated `render.yaml` to GitHub.");
      console.log("  2. Open https://dashboard.render.com/blueprints -> New Blueprint Instance -> select your repo.");
      console.log("  3. Enter `DATABASE_URL` when prompted (Render auto-creates the 3GB `/data` disk & `SLIPSTREAM_SECRET`).");
      console.log(
        "  ℹ️  Note: Render locks a service's region on creation, so setting `region` before importing ensures it stays colocated with Postgres."
      );
      return;
    }

    // target === "vps"
    let databaseUrl = process.env.DATABASE_URL ?? "";
    if (!databaseUrl && !cli.dbRegion) {
      databaseUrl = (
        (await rl.question(
          "Enter DATABASE_URL (optional — press Enter to pick DB region manually): "
        )) ?? ""
      ).trim();
    }

    const dbRegion = await promptForDbRegion(rl, databaseUrl, cli.dbRegion);
    const chosenRegion = await promptForProviderRegion(rl, "vps", dbRegion, cli.region);

    const secret = process.env.SLIPSTREAM_SECRET ?? randomBytes(32).toString("hex");
    const dbPlaceholder = databaseUrl || "postgres://...";

    console.log(`\n🖥️  Linux VPS (\`deploy/slipstream-ts.service\`) — Target: ${chosenRegion.label}`);
    if (chosenRegion.vpsHints) {
      console.log("\n  Recommended VPS datacenters near your database:");
      if (chosenRegion.vpsHints.hetzner) {
        console.log(`    • Hetzner Cloud: ${chosenRegion.vpsHints.hetzner}`);
      }
      if (chosenRegion.vpsHints.digitalocean) {
        console.log(`    • DigitalOcean:  ${chosenRegion.vpsHints.digitalocean}`);
      }
      if (chosenRegion.vpsHints.lightsail) {
        console.log(`    • AWS Lightsail: ${chosenRegion.vpsHints.lightsail}`);
      }
    }
    console.log("\n  Provision the VM in that location, then run:");
    console.log("    sudo git clone <repo-url> /opt/slipstream-ts && sudo mkdir -p /var/lib/slipstream-ts");
    console.log(
      `    printf 'DATABASE_URL="${dbPlaceholder}"\\nSLIPSTREAM_SECRET="${secret}"\\n' | sudo tee /etc/slipstream-ts.env >/dev/null`
    );
    console.log("    sudo cp /opt/slipstream-ts/deploy/slipstream-ts.service /etc/systemd/system/");
    console.log("    sudo systemctl daemon-reload && sudo systemctl enable --now slipstream-ts");
  } finally {
    rl.close();
  }
}

void main();
