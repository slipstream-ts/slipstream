import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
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
  type DeployTarget,
} from "../scripts/regions.ts";

describe("detectDbLocationFromUrl", () => {
  it("detects Neon AWS and Azure regions", () => {
    const aws = detectDbLocationFromUrl(
      "postgres://user:pass@ep-cool-rain-123456-pooler.us-east-2.aws.neon.tech/neondb?sslmode=require"
    );
    assert.equal(aws?.provider, "Neon (AWS)");
    assert.equal(aws?.rawRegion, "us-east-2");
    assert.equal(aws?.dbRegion, "us-east-oh");

    const azure = detectDbLocationFromUrl(
      "postgresql://user:pass@ep-cool-rain-123456.germanywestcentral.azure.neon.tech/neondb"
    );
    assert.equal(azure?.provider, "Neon (Azure)");
    assert.equal(azure?.rawRegion, "germanywestcentral");
    assert.equal(azure?.dbRegion, "eu-central");
  });

  it("detects Supabase pooler region and direct Supabase provider", () => {
    const pooler = detectDbLocationFromUrl(
      "postgres://postgres.proj:pw@aws-0-eu-central-1.pooler.supabase.com:5432/postgres"
    );
    assert.equal(pooler?.provider, "Supabase");
    assert.equal(pooler?.rawRegion, "eu-central-1");
    assert.equal(pooler?.dbRegion, "eu-central");

    const direct = detectDbLocationFromUrl(
      "postgresql://postgres:pw@db.abcdefghijklmnop.supabase.co:5432/postgres"
    );
    assert.equal(direct?.provider, "Supabase");
    assert.equal(direct?.dbRegion, null);
  });

  it("detects AWS RDS and Render Postgres regions", () => {
    const rds = detectDbLocationFromUrl(
      "postgres://admin:pw@prod-db.c1234567890.us-west-2.rds.amazonaws.com:5432/app"
    );
    assert.equal(rds?.provider, "AWS RDS");
    assert.equal(rds?.rawRegion, "us-west-2");
    assert.equal(rds?.dbRegion, "us-west-or");

    const render = detectDbLocationFromUrl(
      "postgres://user:pw@dpg-abc123-a.frankfurt-postgres.render.com/app"
    );
    assert.equal(render?.provider, "Render Postgres");
    assert.equal(render?.rawRegion, "frankfurt");
    assert.equal(render?.dbRegion, "eu-central");
  });

  it("detects Railway, Fly, DigitalOcean, Azure, and handles invalid URLs", () => {
    assert.equal(
      detectDbLocationFromUrl("postgres://u:p@postgres.railway.internal:5432/railway")?.provider,
      "Railway Postgres (internal)"
    );
    assert.equal(
      detectDbLocationFromUrl("postgres://u:p@my-db.flycast:5432/app")?.provider,
      "Fly.io Postgres"
    );
    assert.equal(
      detectDbLocationFromUrl("postgres://u:p@db-do-user-123-0.b.db.ondigitalocean.com:25060/app")
        ?.provider,
      "DigitalOcean Managed Postgres"
    );
    assert.equal(
      detectDbLocationFromUrl("postgres://u:p@myserver.postgres.database.azure.com:5432/app")
        ?.provider,
      "Azure Postgres"
    );
    assert.equal(detectDbLocationFromUrl("not a url"), null);
    assert.equal(detectDbLocationFromUrl(""), null);
  });
});

describe("resolveDbRegionInput & recommendProviderRegion", () => {
  it("resolves menu numbers and cloud region aliases", () => {
    assert.equal(resolveDbRegionInput("1"), "us-east-va");
    assert.equal(resolveDbRegionInput("5"), "eu-central");
    assert.equal(resolveDbRegionInput("0"), null);
    assert.equal(resolveDbRegionInput("99"), null);

    assert.equal(resolveDbRegionInput("us-east-1"), "us-east-va");
    assert.equal(resolveDbRegionInput("US-EAST-2"), "us-east-oh");
    assert.equal(resolveDbRegionInput("europe-west4"), "eu-west");
    assert.equal(resolveDbRegionInput("ap-southeast-1"), "ap-southeast");
    assert.equal(resolveDbRegionInput("sao paulo"), "sa-east");
    assert.equal(resolveDbRegionInput("fra"), "eu-central");
  });

  it("recommends a valid provider region for every DB region and target", () => {
    const targets: DeployTarget[] = ["railway", "fly", "render", "vps"];
    for (const target of targets) {
      for (const db of DB_REGIONS) {
        const rec = recommendProviderRegion(target, db.id);
        assert.ok(rec.reason.length > 0);
        assert.ok(
          PROVIDER_REGIONS[target].some((r) => r.code === rec.region.code),
          `Recommended region ${rec.region.code} missing from ${target}`
        );
      }
    }

    assert.equal(recommendProviderRegion("fly", "eu-central").region.code, "fra");
    assert.equal(recommendProviderRegion("render", "eu-central").region.code, "frankfurt");
    assert.equal(
      recommendProviderRegion("railway", "eu-central").region.code,
      "europe-west4-drams3a"
    );
    assert.equal(recommendProviderRegion("fly", "ap-northeast").region.code, "nrt");
    assert.equal(recommendProviderRegion("render", "us-east-va").region.code, "virginia");
  });

  it("resolves provider region inputs by index and code", () => {
    assert.equal(resolveProviderRegionInput("fly", "fra")?.code, "fra");
    assert.equal(resolveProviderRegionInput("fly", "1")?.code, "iad");
    assert.equal(resolveProviderRegionInput("render", "virginia")?.code, "virginia");
    assert.equal(
      resolveProviderRegionInput("railway", "us-east4-eqdc4a")?.code,
      "us-east4-eqdc4a"
    );
    assert.equal(resolveProviderRegionInput("render", "mars"), null);
  });
});

describe("config file region updaters", () => {
  it("updates primary_region in fly.toml", () => {
    const original = readFileSync(resolve(process.cwd(), "fly.toml"), "utf8");
    const updated = updateFlyTomlRegion(original, "fra");
    assert.match(updated, /^primary_region = "fra"$/m);
    assert.ok(!updated.includes('primary_region = "iad"'));

    const inserted = updateFlyTomlRegion('app = "slipstream-ts"\n', "sin");
    assert.equal(inserted, 'app = "slipstream-ts"\nprimary_region = "sin"\n');
  });

  it("updates deploy.multiRegionConfig in railway.json", () => {
    const original = readFileSync(resolve(process.cwd(), "railway.json"), "utf8");
    const updated = updateRailwayJsonRegion(original, "europe-west4-drams3a");
    const parsed = JSON.parse(updated) as {
      deploy: {
        startCommand: string;
        numReplicas: number;
        multiRegionConfig: Record<string, { numReplicas: number }>;
      };
    };
    assert.equal(parsed.deploy.startCommand, "exec node src/cli.ts");
    assert.equal(parsed.deploy.numReplicas, 1);
    assert.deepEqual(parsed.deploy.multiRegionConfig, {
      "europe-west4-drams3a": { numReplicas: 1 },
    });
  });

  it("inserts and updates region in render.yaml", () => {
    const original = readFileSync(resolve(process.cwd(), "render.yaml"), "utf8");
    const inserted = updateRenderYamlRegion(original, "frankfurt");
    assert.match(inserted, /^\s+runtime: node\n\s+region: frankfurt$/m);

    const replaced = updateRenderYamlRegion(inserted, "virginia");
    assert.match(replaced, /^\s+region: virginia$/m);
    assert.ok(!replaced.includes("region: frankfurt"));
  });
});

describe("deploy.ts interactive region flow", () => {
  const cleanEnv = { ...process.env };
  delete cleanEnv.DATABASE_URL;
  delete cleanEnv.SLIPSTREAM_DB_REGION;
  delete cleanEnv.SLIPSTREAM_REGION;

  it("auto-detects Neon Frankfurt DB and recommends Render frankfurt", () => {
    const res = spawnSync(
      process.execPath,
      ["scripts/deploy.ts", "render", "--no-write-config"],
      {
        input:
          "postgres://u:p@ep-test-123.eu-central-1.aws.neon.tech/neondb\n\n\n",
        encoding: "utf8",
        env: cleanEnv,
      }
    );
    assert.equal(res.status, 0, res.stderr);
    assert.match(res.stdout, /Detected Neon \(AWS\) in eu-central-1/);
    assert.match(res.stdout, /Recommended Render region: frankfurt/);
    assert.match(res.stdout, /region: frankfurt/);
  });

  it("recommends VPS datacenters when given --db-region", () => {
    const res = spawnSync(
      process.execPath,
      ["scripts/deploy.ts", "vps", "--no-write-config", "--db-region", "us-east-1"],
      {
        input: "\n",
        encoding: "utf8",
        env: cleanEnv,
      }
    );
    assert.equal(res.status, 0, res.stderr);
    assert.match(res.stdout, /Recommended Linux VPS region: us-east/);
    assert.match(res.stdout, /Hetzner Cloud: ash/);
    assert.match(res.stdout, /DigitalOcean:\s+nyc1/);
  });
});
