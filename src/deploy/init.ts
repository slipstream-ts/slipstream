/**
 * `electric-ts init` — Scaffolds an official GitHub Actions continuous-deployment
 * workflow (`.github/workflows/deploy-electric.yml`) in a consumer project so users
 * can deploy `electric-ts` + `electric.auth.ts` without cloning the engine repo.
 */

import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";

export type DeployActionTarget = "fly" | "railway" | "render" | "vps";
export type DeployRuntime = "node" | "bun";

export interface InitWorkflowOptions {
  target: DeployActionTarget;
  runtime?: DeployRuntime;
  actionRef?: string;
  branch?: string;
  flyApp?: string;
  flyRegion?: string;
  railwayService?: string;
  vpsUser?: string;
  healthcheckUrl?: string;
}

export interface ParsedInitCliArgs extends InitWorkflowOptions {
  outputPath: string;
  force: boolean;
  help: boolean;
}

const VALID_TARGETS = new Set<DeployActionTarget>([
  "fly",
  "railway",
  "render",
  "vps",
]);

function yamlScalar(value: string): string {
  if (/^[a-zA-Z0-9._/-]+$/.test(value)) {
    return value;
  }
  return JSON.stringify(value);
}

export function parseInitArgs(argv: readonly string[]): ParsedInitCliArgs {
  let target: DeployActionTarget | undefined;
  let runtime: DeployRuntime = "node";
  let actionRef = "main";
  let branch = "main";
  let flyApp = "electric-ts";
  let flyRegion = "iad";
  let railwayService = "electric-ts";
  let vpsUser = "root";
  let healthcheckUrl: string | undefined;
  let outputPath = ".github/workflows/deploy-electric.yml";
  let force = false;
  let help = false;

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    const nextValue = (): string => {
      const val = argv[++i];
      if (!val || val.startsWith("-")) {
        throw new Error(`Option "${arg}" requires a value.`);
      }
      return val;
    };

    if (arg === "--help" || arg === "-h") {
      help = true;
    } else if (arg === "--force" || arg === "-f") {
      force = true;
    } else if (arg === "--target" || arg === "-t") {
      const raw = nextValue().toLowerCase() as DeployActionTarget;
      if (!VALID_TARGETS.has(raw)) {
        throw new Error(
          `Unsupported target "${raw}". Expected one of: fly, railway, render, vps.`
        );
      }
      target = raw;
    } else if (arg.startsWith("--target=")) {
      const raw = arg.slice("--target=".length).toLowerCase() as DeployActionTarget;
      if (!VALID_TARGETS.has(raw)) {
        throw new Error(
          `Unsupported target "${raw}". Expected one of: fly, railway, render, vps.`
        );
      }
      target = raw;
    } else if (arg === "--runtime") {
      const raw = nextValue().toLowerCase();
      if (raw !== "node" && raw !== "bun") {
        throw new Error(`Unsupported runtime "${raw}". Expected "node" or "bun".`);
      }
      runtime = raw;
    } else if (arg.startsWith("--runtime=")) {
      const raw = arg.slice("--runtime=".length).toLowerCase();
      if (raw !== "node" && raw !== "bun") {
        throw new Error(`Unsupported runtime "${raw}". Expected "node" or "bun".`);
      }
      runtime = raw;
    } else if (arg === "--output" || arg === "-o") {
      outputPath = nextValue();
    } else if (arg.startsWith("--output=")) {
      outputPath = arg.slice("--output=".length);
    } else if (arg === "--branch") {
      branch = nextValue();
    } else if (arg.startsWith("--branch=")) {
      branch = arg.slice("--branch=".length);
    } else if (arg === "--ref") {
      actionRef = nextValue();
    } else if (arg.startsWith("--ref=")) {
      actionRef = arg.slice("--ref=".length);
    } else if (arg === "--app" || arg === "--fly-app") {
      flyApp = nextValue();
    } else if (arg.startsWith("--app=") || arg.startsWith("--fly-app=")) {
      flyApp = arg.slice(arg.indexOf("=") + 1);
    } else if (arg === "--region" || arg === "--fly-region") {
      flyRegion = nextValue();
    } else if (arg.startsWith("--region=") || arg.startsWith("--fly-region=")) {
      flyRegion = arg.slice(arg.indexOf("=") + 1);
    } else if (arg === "--service" || arg === "--railway-service") {
      railwayService = nextValue();
    } else if (
      arg.startsWith("--service=") ||
      arg.startsWith("--railway-service=")
    ) {
      railwayService = arg.slice(arg.indexOf("=") + 1);
    } else if (arg === "--vps-user") {
      vpsUser = nextValue();
    } else if (arg.startsWith("--vps-user=")) {
      vpsUser = arg.slice("--vps-user=".length);
    } else if (arg === "--healthcheck-url") {
      healthcheckUrl = nextValue();
    } else if (arg.startsWith("--healthcheck-url=")) {
      healthcheckUrl = arg.slice("--healthcheck-url=".length);
    } else if (!arg.startsWith("-") && !target) {
      const raw = arg.toLowerCase() as DeployActionTarget;
      if (!VALID_TARGETS.has(raw)) {
        throw new Error(
          `Unsupported target "${raw}". Expected one of: fly, railway, render, vps.`
        );
      }
      target = raw;
    } else {
      throw new Error(`Unknown argument "${arg}". Run "electric-ts init --help".`);
    }
  }

  return {
    target: target ?? "fly",
    runtime,
    actionRef,
    branch,
    flyApp,
    flyRegion,
    railwayService,
    vpsUser,
    healthcheckUrl,
    outputPath,
    force,
    help,
  };
}

export function renderDeployWorkflow(
  options: InitWorkflowOptions,
  workflowPath = ".github/workflows/deploy-electric.yml"
): string {
  const target = options.target;
  const runtime = options.runtime ?? "node";
  const actionRef = options.actionRef ?? "main";
  const branch = options.branch ?? "main";
  const normalizedWorkflowPath = workflowPath.split(path.sep).join("/");

  const watchPaths = [
    '"electric.auth.*"',
    '"package.json"',
    '"package-lock.json"',
  ];
  if (target === "fly") watchPaths.push('"fly.toml"');
  if (target === "railway") watchPaths.push('"railway.json"');
  if (target === "render") watchPaths.push('"render.yaml"');
  watchPaths.push(JSON.stringify(normalizedWorkflowPath));

  const withLines: string[] = [`          target: ${target}`];
  if (runtime !== "node") {
    withLines.push(`          runtime: ${runtime}`);
  }

  if (target === "fly") {
    withLines.push("          token: ${{ secrets.FLY_API_TOKEN }}");
    withLines.push(`          fly-app: ${yamlScalar(options.flyApp ?? "electric-ts")}`);
    withLines.push(`          fly-region: ${yamlScalar(options.flyRegion ?? "iad")}`);
  } else if (target === "railway") {
    withLines.push("          token: ${{ secrets.RAILWAY_TOKEN }}");
    withLines.push(
      `          railway-service: ${yamlScalar(options.railwayService ?? "electric-ts")}`
    );
  } else if (target === "render") {
    withLines.push(
      "          render-deploy-hook: ${{ secrets.RENDER_DEPLOY_HOOK }}"
    );
  } else if (target === "vps") {
    withLines.push("          vps-host: ${{ secrets.VPS_HOST }}");
    withLines.push(`          vps-user: ${yamlScalar(options.vpsUser ?? "root")}`);
    withLines.push("          token: ${{ secrets.VPS_SSH_KEY }}");
  }

  if (options.healthcheckUrl) {
    withLines.push(
      `          healthcheck-url: ${yamlScalar(options.healthcheckUrl)}`
    );
  }

  const labelByTarget: Record<DeployActionTarget, string> = {
    fly: "Fly.io",
    railway: "Railway",
    render: "Render",
    vps: "Linux VPS",
  };

  return `name: Deploy Electric Sync (${labelByTarget[target]})

on:
  push:
    branches: [${yamlScalar(branch)}]
    paths:
${watchPaths.map((p) => `      - ${p}`).join("\n")}
  workflow_dispatch:

# Serialize deploys so two runs never contend for the single Postgres replication slot
concurrency:
  group: electric-ts-deploy
  cancel-in-progress: false

jobs:
  deploy:
    name: Deploy Single-Replica electric-ts (${labelByTarget[target]})
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Deploy electric-ts
        uses: WattsBros/electric-ts@${actionRef}
        with:
${withLines.join("\n")}
`;
}

export function requiredSecretsForTarget(
  target: DeployActionTarget
): readonly string[] {
  switch (target) {
    case "fly":
      return ["FLY_API_TOKEN"];
    case "railway":
      return ["RAILWAY_TOKEN"];
    case "render":
      return ["RENDER_DEPLOY_HOOK"];
    case "vps":
      return ["VPS_HOST", "VPS_SSH_KEY"];
  }
}

export function runInitCommand(
  argv: readonly string[],
  cwd = process.cwd()
): { writtenPath?: string } {
  const parsed = parseInitArgs(argv);
  if (parsed.help) {
    console.log(
      `Usage: electric-ts init [--target <fly|railway|render|vps>] [options]\n\nScaffolds .github/workflows/deploy-electric.yml for continuous single-replica deploys.\n\nOptions:\n  -t, --target <name>      Target platform: fly (default), railway, render, or vps\n      --runtime <name>     Target runtime: node (default) or bun\n      --app <name>         Fly.io app name (default: electric-ts)\n      --region <code>      Fly.io region code (default: iad)\n      --service <name>     Railway service name (default: electric-ts)\n      --vps-user <user>    SSH user for VPS deploys (default: root)\n      --branch <branch>    Git branch trigger (default: main)\n  -o, --output <path>      Output workflow path (default: .github/workflows/deploy-electric.yml)\n  -f, --force              Overwrite existing workflow file\n  -h, --help               Show this help message`
    );
    return {};
  }

  const destPath = path.resolve(cwd, parsed.outputPath);
  if (existsSync(destPath) && !parsed.force) {
    throw new Error(
      `Workflow file already exists at ${parsed.outputPath}. Pass --force to overwrite.`
    );
  }

  const relForPaths = path.isAbsolute(parsed.outputPath)
    ? path.relative(cwd, destPath)
    : parsed.outputPath;
  const yaml = renderDeployWorkflow(parsed, relForPaths);

  mkdirSync(path.dirname(destPath), { recursive: true });
  writeFileSync(destPath, yaml, "utf8");

  const secrets = requiredSecretsForTarget(parsed.target).join(", ");
  console.log(
    `Created ${parsed.outputPath} (target: ${parsed.target}).\nNext: add ${secrets} to your GitHub repository Actions secrets and push to ${parsed.branch}.`
  );
  return { writtenPath: destPath };
}
