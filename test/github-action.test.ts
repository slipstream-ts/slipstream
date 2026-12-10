import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import {
  chmodSync,
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:http";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import {
  parseInitArgs,
  renderDeployWorkflow,
  runInitCommand,
} from "../src/deploy/init.ts";

const REPO_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  ".."
);
const ACTION_SCRIPT = path.join(REPO_ROOT, "deploy", "github-action.sh");

function withTempDir<T>(fn: (dir: string) => T): T {
  const dir = mkdtempSync(path.join(os.tmpdir(), "electric-gh-action-"));
  try {
    return fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

async function withTempDirAsync<T>(
  fn: (dir: string) => Promise<T>
): Promise<T> {
  const dir = mkdtempSync(path.join(os.tmpdir(), "electric-gh-action-"));
  try {
    return await fn(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function runActionAsync(
  env: NodeJS.ProcessEnv
): Promise<{ status: number | null; stdout: string; stderr: string }> {
  return new Promise((resolve, reject) => {
    const child = spawn("bash", [ACTION_SCRIPT], {
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk: string) => {
      stdout += chunk;
    });
    child.stderr.on("data", (chunk: string) => {
      stderr += chunk;
    });
    child.on("error", reject);
    child.on("close", (status) => resolve({ status, stdout, stderr }));
  });
}

describe("Official Composite GitHub Actions (action.yml & deploy/action.yml)", () => {
  it("defines valid, shell-injection-safe composite actions at root and deploy/", () => {
    const rootYml = readFileSync(path.join(REPO_ROOT, "action.yml"), "utf8");
    const subYml = readFileSync(
      path.join(REPO_ROOT, "deploy", "action.yml"),
      "utf8"
    );

    for (const [label, yml] of [
      ["action.yml", rootYml],
      ["deploy/action.yml", subYml],
    ] as const) {
      assert.match(yml, /using:\s*"composite"/, `${label} must be composite`);
      assert.match(yml, /deployed-target:/, `${label} must expose outputs`);
      assert.match(yml, /healthcheck-status:/, `${label} must expose healthcheck output`);

      // Security invariant: never interpolate ${{ inputs.* }} inside a shell `run:` line.
      for (const line of yml.split("\n")) {
        if (line.trimStart().startsWith("run:")) {
          assert.doesNotMatch(
            line,
            /\$\{\{\s*inputs\./,
            `${label} must not interpolate inputs directly inside run:`
          );
        }
      }
    }

    for (const tpl of ["fly.yml", "railway.yml", "render.yml", "vps.yml"]) {
      const p = path.join(REPO_ROOT, "deploy", "workflows", tpl);
      assert.ok(existsSync(p), `Missing workflow template ${tpl}`);
      const content = readFileSync(p, "utf8");
      assert.match(content, /uses:\s*WattsBros\/electric-ts@/);
      assert.match(content, /concurrency:/);
    }
  });

  it("stages minimal monorepo bundle with electric.auth.ts + transitive auth imports only", () => {
    withTempDir((tmp) => {
      const appDir = path.join(tmp, "nextjs-app");
      const outDir = path.join(tmp, "staged");
      mkdirSync(path.join(appDir, "lib"), { recursive: true });

      writeFileSync(
        path.join(appDir, "package.json"),
        JSON.stringify({
          name: "my-saas-web",
          private: true,
          dependencies: {
            next: "15.2.0",
            react: "19.0.0",
            "react-dom": "19.0.0",
            "@clerk/backend": "^1.25.0",
            jose: "^5.9.0",
            "electric-ts": "^0.1.0",
          },
        })
      );

      writeFileSync(
        path.join(appDir, "electric.auth.ts"),
        `import { createClerkClient } from "@clerk/backend";
import { verifyCustomClaim } from "./lib/claims";
import { defineAuth } from "electric-ts";
export default defineAuth(async ({ request }) => {
  void createClerkClient;
  return verifyCustomClaim(request);
});
`
      );

      writeFileSync(
        path.join(appDir, "lib", "claims.ts"),
        `import { jwtVerify } from "jose";
export function verifyCustomClaim(_req: Request) {
  void jwtVerify;
  return { andWhere: { sql: "org_id = $1", params: ["org_1"] } };
}
`
      );

      const res = spawnSync("bash", [ACTION_SCRIPT], {
        encoding: "utf8",
        env: {
          ...process.env,
          INPUT_TARGET: "fly",
          INPUT_DRY_RUN: "true",
          INPUT_FLY_APP: "my-saas-sync",
          INPUT_FLY_REGION: "ord",
          INPUT_WORKING_DIRECTORY: appDir,
          ELECTRIC_DRY_RUN_OUT: outDir,
        },
      });

      assert.equal(res.status, 0, res.stderr || res.stdout);

      const stagedPkg = JSON.parse(
        readFileSync(path.join(outDir, "package.json"), "utf8")
      );
      assert.deepEqual(stagedPkg.dependencies, {
        "electric-ts": "^0.1.0",
        "@clerk/backend": "^1.25.0",
        jose: "^5.9.0",
      });
      assert.equal(stagedPkg.dependencies.next, undefined);
      assert.equal(stagedPkg.dependencies.react, undefined);

      assert.ok(existsSync(path.join(outDir, "electric.auth.ts")));
      assert.ok(existsSync(path.join(outDir, "lib", "claims.ts")));

      const flyToml = readFileSync(path.join(outDir, "fly.toml"), "utf8");
      assert.match(flyToml, /app = "my-saas-sync"/);
      assert.match(flyToml, /primary_region = "ord"/);
      assert.match(flyToml, /auto_stop_machines = "off"/);
      assert.match(flyToml, /min_machines_running = 1/);
      assert.match(flyToml, /destination = "\/data"/);

      const dockerfile = readFileSync(path.join(outDir, "Dockerfile"), "utf8");
      assert.match(dockerfile, /FROM node:24-slim/);
      assert.match(dockerfile, /CMD \["\.\/node_modules\/\.bin\/electric-ts"\]/);
    });
  });

  it("executes fly, railway, render, and vps deploys with single-replica flags and /v1/health verification", async () => {
    await withTempDirAsync(async (tmp) => {
      const binDir = path.join(tmp, "bin");
      const appDir = path.join(tmp, "consumer");
      const logFile = path.join(tmp, "invocations.log");
      const outputFile = path.join(tmp, "github_output.txt");
      mkdirSync(binDir, { recursive: true });
      mkdirSync(appDir, { recursive: true });

      writeFileSync(
        path.join(appDir, "package.json"),
        JSON.stringify({
          name: "consumer-app",
          type: "module",
          dependencies: { "electric-ts": "^0.1.0" },
        })
      );

      // Mock flyctl, railway, and ssh binaries recording arguments
      for (const cmd of ["flyctl", "railway", "ssh"]) {
        const scriptPath = path.join(binDir, cmd);
        writeFileSync(
          scriptPath,
          `#!/usr/bin/env bash
printf '%s %s\\n' "${cmd}" "$*" >> "${logFile}"
cat >/dev/null || true
`
        );
        chmodSync(scriptPath, 0o755);
      }

      let healthHits = 0;
      let renderHookHits = 0;
      const server = createServer((req, res) => {
        if (req.url === "/v1/health") {
          healthHits++;
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ status: "active" }));
          return;
        }
        if (req.url === "/render-hook" && req.method === "POST") {
          renderHookHits++;
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ deploy: { id: "dep-1" } }));
          return;
        }
        res.writeHead(404);
        res.end();
      });

      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const addr = server.address();
      assert.ok(addr && typeof addr === "object");
      const baseUrl = `http://127.0.0.1:${addr.port}`;

      try {
        // 1. Fly.io deploy
        writeFileSync(outputFile, "");
        const flyRes = await runActionAsync({
          ...process.env,
          PATH: `${binDir}:${process.env.PATH}`,
          GITHUB_OUTPUT: outputFile,
          INPUT_TARGET: "fly",
          INPUT_TOKEN: "fly_tok_test",
          INPUT_FLY_APP: "demo-sync",
          INPUT_DATABASE_URL: "postgres://u:p@db.internal:5432/app",
          INPUT_WORKING_DIRECTORY: appDir,
          INPUT_HEALTHCHECK_URL: baseUrl,
          INPUT_HEALTHCHECK_RETRIES: "2",
          INPUT_HEALTHCHECK_INTERVAL: "0",
        });
        assert.equal(flyRes.status, 0, flyRes.stderr || flyRes.stdout);
        const flyOut = readFileSync(outputFile, "utf8");
        assert.match(flyOut, /deployed-target=fly/);
        assert.match(flyOut, /healthcheck-status=passed/);
        assert.equal(healthHits, 1);

        // 2. Railway deploy
        const rwRes = await runActionAsync({
          ...process.env,
          PATH: `${binDir}:${process.env.PATH}`,
          INPUT_TARGET: "railway",
          INPUT_TOKEN: "rw_tok_test",
          INPUT_RAILWAY_SERVICE: "electric-sync",
          INPUT_WORKING_DIRECTORY: appDir,
          INPUT_SKIP_HEALTHCHECK: "true",
        });
        assert.equal(rwRes.status, 0, rwRes.stderr || rwRes.stdout);

        // 3. Render deploy hook
        const renderRes = await runActionAsync({
          ...process.env,
          PATH: `${binDir}:${process.env.PATH}`,
          INPUT_TARGET: "render",
          INPUT_RENDER_DEPLOY_HOOK: `${baseUrl}/render-hook`,
          INPUT_WORKING_DIRECTORY: appDir,
          INPUT_HEALTHCHECK_URL: `${baseUrl}/v1/health`,
          INPUT_HEALTHCHECK_INTERVAL: "0",
        });
        assert.equal(renderRes.status, 0, renderRes.stderr || renderRes.stdout);
        assert.equal(renderHookHits, 1);
        assert.equal(healthHits, 2);

        // 4. Linux VPS deploy
        const vpsRes = await runActionAsync({
          ...process.env,
          PATH: `${binDir}:${process.env.PATH}`,
          INPUT_TARGET: "vps",
          INPUT_VPS_HOST: "203.0.113.42",
          INPUT_VPS_USER: "deploy",
          INPUT_TOKEN: "-----BEGIN OPENSSH PRIVATE KEY-----\ntest\n-----END OPENSSH PRIVATE KEY-----",
          INPUT_WORKING_DIRECTORY: appDir,
          INPUT_SKIP_HEALTHCHECK: "true",
        });
        assert.equal(vpsRes.status, 0, vpsRes.stderr || vpsRes.stdout);

        const invocations = readFileSync(logFile, "utf8");
        assert.match(invocations, /flyctl secrets set --app demo-sync --stage/);
        assert.match(
          invocations,
          /flyctl deploy --config .* --app demo-sync --ha=false --strategy immediate/
        );
        assert.match(invocations, /railway up .* --ci --service electric-sync/);
        assert.match(invocations, /ssh .* deploy@203\.0\.113\.42 .*systemctl restart/);
      } finally {
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }
    });
  });

  it("rejects unsafe or invalid inputs cleanly", () => {
    const badVps = spawnSync("bash", [ACTION_SCRIPT], {
      encoding: "utf8",
      env: {
        ...process.env,
        INPUT_TARGET: "vps",
        INPUT_VPS_HOST: "203.0.113.10",
        INPUT_VPS_DIR: "/",
        INPUT_DRY_RUN: "true",
      },
    });
    assert.notEqual(badVps.status, 0);
    assert.match(badVps.stderr, /Invalid vps-dir/);

    const badFlyApp = spawnSync("bash", [ACTION_SCRIPT], {
      encoding: "utf8",
      env: {
        ...process.env,
        INPUT_TARGET: "fly",
        INPUT_FLY_APP: "UPPERCASE_INVALID!",
        INPUT_DRY_RUN: "true",
      },
    });
    assert.notEqual(badFlyApp.status, 0);
    assert.match(badFlyApp.stderr, /Invalid fly-app/);
  });
});

describe("CLI `electric-ts init` & Node 24 `node_modules` npx packaging", () => {
  it("scaffolds target-specific GitHub Actions workflows and protects existing files", () => {
    const parsed = parseInitArgs([
      "--target",
      "fly",
      "--app",
      "acme-sync",
      "--region",
      "sjc",
      "--runtime",
      "bun",
    ]);
    assert.equal(parsed.target, "fly");
    assert.equal(parsed.flyApp, "acme-sync");
    assert.equal(parsed.flyRegion, "sjc");
    assert.equal(parsed.runtime, "bun");

    const yaml = renderDeployWorkflow(parsed);
    assert.match(yaml, /uses: WattsBros\/electric-ts@main/);
    assert.match(yaml, /target: fly/);
    assert.match(yaml, /runtime: bun/);
    assert.match(yaml, /fly-app: acme-sync/);
    assert.match(yaml, /fly-region: sjc/);
    assert.match(yaml, /group: electric-ts-deploy/);

    withTempDir((tmp) => {
      const res = runInitCommand(["--target", "railway", "--service", "my-sync"], tmp);
      assert.ok(res.writtenPath && existsSync(res.writtenPath));
      const written = readFileSync(res.writtenPath, "utf8");
      assert.match(written, /target: railway/);
      assert.match(written, /railway-service: my-sync/);

      assert.throws(
        () => runInitCommand(["--target", "railway"], tmp),
        /already exists/
      );

      runInitCommand(["--target", "vps", "--force"], tmp);
      const overwritten = readFileSync(res.writtenPath, "utf8");
      assert.match(overwritten, /target: vps/);
    });
  });

  it("compiles dist/ cleanly, keeps zero runtime dependencies, and runs from inside node_modules/ under Node 24", () => {
    const pkg = JSON.parse(
      readFileSync(path.join(REPO_ROOT, "package.json"), "utf8")
    );
    assert.equal(
      pkg.dependencies,
      undefined,
      "package.json dependencies must remain empty"
    );

    withTempDir((tmp) => {
      const distOut = path.join(tmp, "built-dist");
      const tscBin = path.join(
        REPO_ROOT,
        "node_modules",
        "typescript",
        "bin",
        "tsc"
      );
      const buildRes = spawnSync(
        process.execPath,
        [tscBin, "-p", path.join(REPO_ROOT, "tsconfig.build.json"), "--outDir", distOut],
        { encoding: "utf8", cwd: REPO_ROOT }
      );
      assert.equal(
        buildRes.status,
        0,
        `tsc build failed: ${buildRes.stderr || buildRes.stdout}`
      );

      // Simulate an installed consumer `node_modules/electric-ts` directory
      // (where Node 24 throws ERR_UNSUPPORTED_NODE_MODULES_TYPE_STRIPPING on raw .ts files)
      const consumerDir = path.join(tmp, "consumer-project");
      const installedPkgDir = path.join(
        consumerDir,
        "node_modules",
        "electric-ts"
      );
      mkdirSync(installedPkgDir, { recursive: true });
      writeFileSync(
        path.join(consumerDir, "package.json"),
        JSON.stringify({ name: "consumer", type: "module" })
      );

      cpSync(
        path.join(REPO_ROOT, "package.json"),
        path.join(installedPkgDir, "package.json")
      );
      cpSync(path.join(REPO_ROOT, "bin"), path.join(installedPkgDir, "bin"), {
        recursive: true,
      });
      cpSync(distOut, path.join(installedPkgDir, "dist"), { recursive: true });

      const nodeBin = process.versions.bun ? "node" : process.execPath;

      // 1. Run CLI binary from inside node_modules/electric-ts
      const helpRes = spawnSync(
        nodeBin,
        [path.join(installedPkgDir, "bin", "electric-ts.mjs"), "--help"],
        { encoding: "utf8", cwd: consumerDir }
      );
      assert.equal(helpRes.status, 0, helpRes.stderr || helpRes.stdout);
      assert.match(helpRes.stdout, /electric-ts init/);

      // 2. Run ESM `import("electric-ts")` from consumer project root
      const importRes = spawnSync(
        nodeBin,
        [
          "-e",
          'import("electric-ts").then((m) => { if (typeof m.startElectricServer !== "function" || typeof m.renderDeployWorkflow !== "function") process.exit(1); })',
        ],
        { encoding: "utf8", cwd: consumerDir }
      );
      assert.equal(importRes.status, 0, importRes.stderr || importRes.stdout);
    });
  });
});
