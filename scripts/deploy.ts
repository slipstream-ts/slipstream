#!/usr/bin/env node
/**
 * Zero-dependency deployment helper for `electric-ts` across always-on hosts:
 *   npm run deploy -- railway
 *   npm run deploy -- fly
 *   npm run deploy -- render
 *   npm run deploy -- vps
 *
 * Ensures single-replica + persistent `/data` storage + `DATABASE_URL` + `ELECTRIC_SECRET`
 * so the PostgreSQL logical replication stream stays always-on 24/7.
 */

import { spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import readline from "node:readline/promises";

type Target = "railway" | "fly" | "render" | "vps";

function run(cmd: string, args: string[], inherit = true): number {
  const res = spawnSync(cmd, args, {
    stdio: inherit ? "inherit" : "pipe",
    encoding: "utf8",
  });
  return res.status ?? 1;
}

function hasBinary(bin: string): boolean {
  const res = spawnSync("which", [bin], { stdio: "ignore" });
  return res.status === 0;
}

async function promptLine(
  rl: readline.Interface,
  question: string
): Promise<string> {
  const ans = await rl.question(question);
  return ans.trim();
}

async function main(): Promise<void> {
  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout,
  });

  try {
    let rawTarget = process.argv[2]?.toLowerCase() as Target | undefined;
    if (!rawTarget || !["railway", "fly", "render", "vps"].includes(rawTarget)) {
      console.log("\n⚡ electric-ts — Always-On Single-Replica Deployer\n");
      console.log("  1) railway  — Native Node 24 + /data volume (~$5/mo Hobby included)");
      console.log("  2) fly      — Always-on 512MB Fly Machine + 3GB NVMe (~$4.15/mo)");
      console.log("  3) render   — Always-on Render Starter + 3GB disk (~$7.75/mo)");
      console.log("  4) vps      — Bare Linux VM systemd + Cloudflare DNS (~$4/mo Hetzner/DO)\n");
      const choice = await promptLine(rl, "Choose target [1-4 or name]: ");
      const map: Record<string, Target> = {
        "1": "railway",
        railway: "railway",
        "2": "fly",
        fly: "fly",
        "3": "render",
        render: "render",
        "4": "vps",
        vps: "vps",
      };
      rawTarget = map[choice.toLowerCase()];
      if (!rawTarget) {
        console.error("Invalid deployment target.");
        process.exit(1);
      }
    }

    const secret =
      process.env.ELECTRIC_SECRET ?? randomBytes(32).toString("hex");

    if (rawTarget === "railway") {
      console.log("\n🚂 Deploying always-on electric-ts to Railway (zero Docker, Node 24)...");
      let databaseUrl = process.env.DATABASE_URL ?? "";
      if (!databaseUrl) {
        databaseUrl = await promptLine(
          rl,
          "Enter DATABASE_URL (leave blank if already set on Railway): "
        );
      }
      if (databaseUrl) {
        run("npx", [
          "-y",
          "@railway/cli",
          "variable",
          "set",
          `DATABASE_URL=${databaseUrl}`,
          `ELECTRIC_SECRET=${secret}`,
          "ELECTRIC_STORAGE_DIR=/data",
          "HOST=0.0.0.0",
          "PORT=3000",
          "RAILWAY_RUN_UID=0",
        ]);
      }
      const code = run("npx", ["-y", "@railway/cli", "up", "--ci"]);
      if (code !== 0) process.exit(code);
      console.log("\n✅ Deployed! Put a Cloudflare DNS record (orange cloud ON) in front of your Railway domain for free global CDN chunk caching + HTTP/2/3.");
      return;
    }

    if (rawTarget === "fly") {
      if (!hasBinary("fly") && !hasBinary("flyctl")) {
        console.error(
          "Fly CLI (`flyctl`) not found. Install it first: brew install flyctl"
        );
        process.exit(1);
      }
      const flyBin = hasBinary("fly") ? "fly" : "flyctl";
      let databaseUrl = process.env.DATABASE_URL ?? "";
      if (!databaseUrl) {
        databaseUrl = await promptLine(
          rl,
          "Enter DATABASE_URL (leave blank if already set in `fly secrets`): "
        );
      }
      console.log("\n🪁 Ensuring Fly app & 3GB persistent volume (`electric_data`)...");
      run(flyBin, ["apps", "create", "electric-ts"]);
      run(flyBin, [
        "volumes",
        "create",
        "electric_data",
        "--size",
        "3",
        "--yes",
      ]);
      if (databaseUrl) {
        run(flyBin, [
          "secrets",
          "set",
          `DATABASE_URL=${databaseUrl}`,
          `ELECTRIC_SECRET=${secret}`,
        ]);
      }
      const code = run(flyBin, ["deploy", "--ha=false"]);
      if (code !== 0) process.exit(code);
      console.log(`\n✅ Deployed always-on single Fly Machine! ELECTRIC_SECRET=${secret}`);
      return;
    }

    if (rawTarget === "render") {
      console.log("\n🎯 Render Always-On Blueprint (`render.yaml` is ready in repo root):");
      console.log("  1. Push this repo to GitHub.");
      console.log("  2. Open https://dashboard.render.com/blueprints -> New Blueprint Instance -> select your repo.");
      console.log("  3. Render will read `render.yaml` (`plan: starter` always-on, `numInstances: 1`, 3GB `/data` disk, auto-generated `ELECTRIC_SECRET`) and prompt ONLY for `DATABASE_URL`.");
      console.log("  4. Optional: Point a Cloudflare proxied CNAME (orange cloud ON) at your `.onrender.com` URL for edge chunk caching.");
      return;
    }

    if (rawTarget === "vps") {
      console.log("\n🖥️  Always-On Linux VPS Setup (`deploy/electric-ts.service`):");
      console.log("  1. Install Node 24+ on your VM (Hetzner / DigitalOcean / Lightsail).");
      console.log("  2. Clone this repo to `/opt/electric-ts` and create `/var/lib/electric-ts`.");
      console.log("  3. Write `/etc/electric-ts.env` containing:");
      console.log(`       DATABASE_URL="postgres://..."`);
      console.log(`       ELECTRIC_SECRET="${secret}"`);
      console.log("  4. Copy `deploy/electric-ts.service` to `/etc/systemd/system/` and run:");
      console.log("       sudo systemctl daemon-reload && sudo systemctl enable --now electric-ts");
      console.log("  5. Put Cloudflare Tunnel (`cloudflared`) or Cloudflare DNS (orange cloud ON) in front — zero Nginx config needed!");
    }
  } finally {
    rl.close();
  }
}

void main();
