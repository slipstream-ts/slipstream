/**
 * Ephemeral 2-VM Hetzner Cloud Benchmark Lab Orchestrator (`bench/hetzner-lab.ts`).
 *
 * Zero external dependencies — speaks directly to `https://api.hetzner.cloud/v1` using
 * `HCLOUD_TOKEN`. Spins up:
 *   1. Private Hetzner VPC network (`10.10.0.0/16`)
 *   2. VM 1 (`electric-sut`): tiny target box (`cx22` in EU by default, running
 *      512 MB / 1 vCPU capped `electric-ts` on :3001 and `electricsql/electric:latest` on :3002)
 *   3. VM 2 (`electric-loadgen`): beefy 8-vCPU box (`cx42`/`cpx41`) running Postgres 17
 *      (`wal_level=logical`) + `bench:parity` / `bench:cliff` / `bench:edge` against VM 1
 *      over the private `10.10.0.x` network (zero public jitter, zero egress fees).
 *
 * Always destroys both VMs, the ephemeral SSH key, and the private network in `finally`
 * (unless `--keep-sut` is passed to leave the tiny staging VM running).
 *
 * Usage:
 *   npm run bench:hetzner -- --dry-run
 *   HCLOUD_TOKEN=... npm run bench:hetzner -- --mode parity --location fsn1
 *   HCLOUD_TOKEN=... npm run bench:hetzner -- --mode cliff --axis write --location fsn1
 *   HCLOUD_TOKEN=... npm run bench:hetzner -- --mode all --out-dir bench-results/hetzner
 */

import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { parseArgs } from "node:util";
import { sleep } from "./eval-lib.ts";

const API_BASE = "https://api.hetzner.cloud/v1";

interface ServerTypeCost {
  name: string;
  vcpu: number;
  ramGb: number;
  approxEurPerHour: number;
  approxEurPerMonth: number;
}

const KNOWN_TYPES: Record<string, ServerTypeCost> = {
  cx23: { name: "cx23", vcpu: 2, ramGb: 4, approxEurPerHour: 0.0104, approxEurPerMonth: 6.49 },
  cx33: { name: "cx33", vcpu: 4, ramGb: 8, approxEurPerHour: 0.0160, approxEurPerMonth: 9.99 },
  cx43: { name: "cx43", vcpu: 8, ramGb: 16, approxEurPerHour: 0.0296, approxEurPerMonth: 18.49 },
  cax11: { name: "cax11", vcpu: 2, ramGb: 4, approxEurPerHour: 0.0112, approxEurPerMonth: 6.99 },
  cax31: { name: "cax31", vcpu: 8, ramGb: 16, approxEurPerHour: 0.0400, approxEurPerMonth: 24.99 },
  cpx11: { name: "cpx11", vcpu: 2, ramGb: 2, approxEurPerHour: 0.0096, approxEurPerMonth: 5.99 },
  cpx31: { name: "cpx31", vcpu: 4, ramGb: 8, approxEurPerHour: 0.0328, approxEurPerMonth: 20.49 },
  cpx41: { name: "cpx41", vcpu: 8, ramGb: 16, approxEurPerHour: 0.0609, approxEurPerMonth: 37.99 },
};

export interface HetznerLabPlan {
  location: string;
  networkZone: string;
  sutType: string;
  loadgenType: string;
  repoUrl: string;
  branch: string;
  mode: string;
  axis: string;
  estimatedHourlyEur: number;
}

export function buildLabPlan(opts: {
  location: string;
  sutType?: string;
  loadgenType?: string;
  repoUrl: string;
  branch: string;
  mode: string;
  axis: string;
}): HetznerLabPlan {
  const isUs = opts.location === "ash" || opts.location === "hil";
  const networkZone = isUs
    ? opts.location === "ash"
      ? "us-east"
      : "us-west"
    : "eu-central";
  // Default to x86 `cx23` + `cx43` in EU (supports official x86 Elixir Electric & Node/Bun images cleanly)
  // and `cpx11` + `cpx31` in US where CX/CAX are unavailable.
  const sutType = opts.sutType ?? (isUs ? "cpx11" : "cx23");
  const loadgenType = opts.loadgenType ?? (isUs ? "cpx31" : "cx43");
  const sutCost = KNOWN_TYPES[sutType]?.approxEurPerHour ?? 0.01;
  const lgCost = KNOWN_TYPES[loadgenType]?.approxEurPerHour ?? 0.03;

  return {
    location: opts.location,
    networkZone,
    sutType,
    loadgenType,
    repoUrl: opts.repoUrl,
    branch: opts.branch,
    mode: opts.mode,
    axis: opts.axis,
    estimatedHourlyEur: Number((sutCost + lgCost + 0.002).toFixed(4)),
  };
}

class HetznerClient {
  private readonly token: string;

  constructor(token: string) {
    this.token = token;
  }

  async req<T>(method: string, endpoint: string, body?: unknown): Promise<T> {
    const res = await fetch(`${API_BASE}${endpoint}`, {
      method,
      headers: {
        Authorization: `Bearer ${this.token}`,
        "Content-Type": "application/json",
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    if (res.status === 204) return undefined as T;
    const text = await res.text();
    let parsed: unknown = null;
    try {
      parsed = text ? JSON.parse(text) : null;
    } catch {
      parsed = text;
    }
    if (!res.ok) {
      throw new Error(`Hetzner API ${method} ${endpoint} failed (${res.status}): ${JSON.stringify(parsed)}`);
    }
    return parsed as T;
  }

  async waitAction(actionId: number, timeoutMs = 180_000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const { action } = await this.req<{ action: { status: string; error?: { message: string } } }>(
        "GET",
        `/actions/${actionId}`
      );
      if (action.status === "success") return;
      if (action.status === "error") throw new Error(`Hetzner action ${actionId} failed: ${action.error?.message}`);
      await sleep(1500);
    }
    throw new Error(`Timed out waiting for Hetzner action ${actionId}`);
  }
}

function sshRun(host: string, keyPath: string, script: string, timeoutMs = 15 * 60_000): string {
  const res = spawnSync(
    "ssh",
    [
      "-i",
      keyPath,
      "-o",
      "StrictHostKeyChecking=no",
      "-o",
      "UserKnownHostsFile=/dev/null",
      "-o",
      "ConnectTimeout=10",
      "-o",
      "ServerAliveInterval=15",
      "-o",
      "ServerAliveCountMax=4",
      `root@${host}`,
      "bash -s",
    ],
    { input: script, encoding: "utf8", maxBuffer: 20 * 1024 * 1024, timeout: timeoutMs }
  );
  if (res.error) {
    throw new Error(`SSH command on ${host} errored: ${res.error.message}`);
  }
  if (res.status !== 0) {
    throw new Error(`SSH command on ${host} failed (exit ${res.status}):\n${res.stderr}\n${res.stdout}`);
  }
  return res.stdout;
}

async function waitForSsh(host: string, keyPath: string, timeoutMs = 180_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = spawnSync(
      "ssh",
      [
        "-i",
        keyPath,
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-o",
        "ConnectTimeout=5",
        `root@${host}`,
        "echo ready",
      ],
      { encoding: "utf8" }
    );
    if (res.status === 0 && res.stdout.includes("ready")) return;
    await sleep(3000);
  }
  throw new Error(`Timed out waiting for SSH on ${host}`);
}

function sutSetupScript(pgPrivateIp: string, skipElixir = false): string {
  return `set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq ca-certificates curl docker.io >/dev/null
systemctl enable --now docker

rm -rf /opt/electric-ts
mkdir -p /opt/electric-ts
tar -xzf /tmp/electric-ts.tar.gz -C /opt/electric-ts
cd /opt/electric-ts

docker build -q -f deploy/fly.Dockerfile -t electric-ts:bench .
${skipElixir ? "# skipping elixir image pull for reliability mode" : "docker pull -q electricsql/electric:latest"}

mkdir -p /var/lib/electric-ts-data /var/lib/electric-elixir-data
docker rm -f electric-ts electric-elixir 2>/dev/null || true

cat <<'CTLEOF' >/usr/local/bin/sut-ctl.sh
#!/usr/bin/env bash
set -euo pipefail
PG_IP="${pgPrivateIp}"
cmd="\${1:-}"
target="\${2:-}"
flag="\${3:-}"

wait_health() {
  local port="\$1"
  for i in \$(seq 1 60); do
    if curl -fsS "http://127.0.0.1:\${port}/v1/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "SUT port \${port} failed healthcheck" >&2
  docker logs --tail 40 "\$([ "\$port" = "3001" ] && echo electric-ts || echo electric-elixir)" >&2 || true
  return 1
}

case "\$cmd" in
  start)
    if [ "\$target" = "ts" ]; then
      docker rm -f electric-elixir 2>/dev/null || true
      docker rm -f electric-ts 2>/dev/null || true
      if [ "\$flag" = "--clean" ]; then
        rm -rf /var/lib/electric-ts-data/*
      fi
      docker run -d --name electric-ts --restart unless-stopped \
        --memory=512m --memory-swap=512m --cpus=1.0 --ulimit nofile=65536:65536 \
        -p 3001:3000 \
        -v /var/lib/electric-ts-data:/data \
        -e DATABASE_URL="postgresql://postgres:password@\${PG_IP}:5432/electric" \
        -e ELECTRIC_INSECURE=true \
        -e ELECTRIC_STORAGE_DIR=/data \
        -e ELECTRIC_REPLICATION_SLOT=electric_ts_slot_parity \
        -e ELECTRIC_PUBLICATION_NAME=electric_ts_pub_parity \
        -e HOST=0.0.0.0 -e PORT=3000 \
        electric-ts:bench >/dev/null
      wait_health 3001
    elif [ "\$target" = "elixir" ]; then
      docker rm -f electric-ts 2>/dev/null || true
      docker rm -f electric-elixir 2>/dev/null || true
      if [ "\$flag" = "--clean" ]; then
        rm -rf /var/lib/electric-elixir-data/*
      fi
      docker run -d --name electric-elixir --restart unless-stopped \
        --memory=512m --memory-swap=512m --cpus=1.0 --ulimit nofile=65536:65536 \
        -p 3002:3000 \
        -v /var/lib/electric-elixir-data:/data \
        -e DATABASE_URL="postgresql://postgres:password@\${PG_IP}:5432/electric" \
        -e ELECTRIC_INSECURE=true \
        -e ELECTRIC_STORAGE_DIR=/data \
        -e ELECTRIC_REPLICATION_STREAM_ID=parity \
        -e ELECTRIC_PORT=3000 \
        -e 'ELECTRIC_MAX_CONCURRENT_REQUESTS={"initial":2000,"existing":20000}' \
        electricsql/electric:latest >/dev/null
      wait_health 3002
    elif [ "\$target" = "both" ]; then
      docker rm -f electric-ts electric-elixir 2>/dev/null || true
      docker run -d --name electric-ts --restart unless-stopped \
        --memory=512m --memory-swap=512m --cpus=1.0 --ulimit nofile=65536:65536 \
        -p 3001:3000 \
        -v /var/lib/electric-ts-data:/data \
        -e DATABASE_URL="postgresql://postgres:password@\${PG_IP}:5432/electric" \
        -e ELECTRIC_INSECURE=true \
        -e ELECTRIC_STORAGE_DIR=/data \
        -e ELECTRIC_REPLICATION_SLOT=electric_ts_slot_parity \
        -e ELECTRIC_PUBLICATION_NAME=electric_ts_pub_parity \
        -e HOST=0.0.0.0 -e PORT=3000 \
        electric-ts:bench >/dev/null
      docker run -d --name electric-elixir --restart unless-stopped \
        --memory=512m --memory-swap=512m --cpus=1.0 --ulimit nofile=65536:65536 \
        -p 3002:3000 \
        -v /var/lib/electric-elixir-data:/data \
        -e DATABASE_URL="postgresql://postgres:password@\${PG_IP}:5432/electric" \
        -e ELECTRIC_INSECURE=true \
        -e ELECTRIC_STORAGE_DIR=/data \
        -e ELECTRIC_REPLICATION_STREAM_ID=parity \
        -e ELECTRIC_PORT=3000 \
        -e 'ELECTRIC_MAX_CONCURRENT_REQUESTS={"initial":2000,"existing":20000}' \
        electricsql/electric:latest >/dev/null
      wait_health 3001
      wait_health 3002
    fi
    ;;
  restart)
    cname="\$([ "\$target" = "ts" ] && echo electric-ts || echo electric-elixir)"
    port="\$([ "\$target" = "ts" ] && echo 3001 || echo 3002)"
    docker stop -t 10 "\$cname" >/dev/null
    docker start "\$cname" >/dev/null
    wait_health "\$port"
    ;;
  kill-restart)
    cname="\$([ "\$target" = "ts" ] && echo electric-ts || echo electric-elixir)"
    port="\$([ "\$target" = "ts" ] && echo 3001 || echo 3002)"
    docker kill -s KILL "\$cname" >/dev/null 2>&1 || true
    sleep 1
    docker start "\$cname" >/dev/null 2>&1 || true
    wait_health "\$port"
    ;;
  stats-start)
    cname="\$([ "\$target" = "ts" ] && echo electric-ts || echo electric-elixir)"
    logfile="\${3:-/tmp/sut-stats.log}"
    rm -f "\$logfile" /tmp/sut-stats.pid
    nohup bash -c 'while true; do docker stats --no-stream --format "{{.MemUsage}}\\t{{.CPUPerc}}\\t{{.MemPerc}}" "\$1" >>"\$2" 2>/dev/null || true; sleep 2; done' _ "\$cname" "\$logfile" </dev/null >/dev/null 2>&1 &
    echo \$! >/tmp/sut-stats.pid
    ;;
  stats-stop)
    logfile="\${2:-/tmp/sut-stats.log}"
    if [ -f /tmp/sut-stats.pid ]; then
      kill "\$(cat /tmp/sut-stats.pid)" 2>/dev/null || true
      rm -f /tmp/sut-stats.pid
    fi
    cname="\${3:-}"
    oom="false"
    restarts="0"
    if [ -n "\$cname" ]; then
      oom="\$(docker inspect -f '{{.State.OOMKilled}}' "\$cname" 2>/dev/null || echo false)"
      restarts="\$(docker inspect -f '{{.RestartCount}}' "\$cname" 2>/dev/null || echo 0)"
    fi
    awk -F'\\t' -v oom="\$oom" -v restarts="\$restarts" '
      function to_mib(s,   v) {
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", s);
        v = s;
        sub(/[^0-9.].*$/, "", v);
        v = v + 0;
        if (index(s, "GiB") > 0) return v * 1024;
        if (index(s, "MiB") > 0) return v;
        if (index(s, "KiB") > 0) return v / 1024;
        return v;
      }
      NF >= 2 {
        split(\$1, m, "/");
        mem = to_mib(m[1]);
        cpu = \$2; gsub(/%/, "", cpu); cpu += 0;
        if (mem > maxMem) maxMem = mem;
        if (cpu > maxCpu) maxCpu = cpu;
        endMem = mem;
        n++;
      }
      END {
        printf "samples=%d peakMemMiB=%.1f endMemMiB=%.1f peakCpuPct=%.1f oomKilled=%s restarts=%s\\n", n, maxMem, endMem, maxCpu, oom, restarts;
      }
    ' "\$logfile" 2>/dev/null || echo "samples=0"
    ;;
esac
CTLEOF
chmod +x /usr/local/bin/sut-ctl.sh
/usr/local/bin/sut-ctl.sh start ts --clean
echo "SUT ready (sut-ctl.sh installed)"
`;
}

function loadgenSetupScript(): string {
  return `set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq ca-certificates curl docker.io >/dev/null
systemctl enable --now docker

# Install Node 24
curl -fsSL https://deb.nodesource.com/setup_24.x | bash - >/dev/null
apt-get install -y -qq nodejs >/dev/null

# Start Postgres 17 listening on private VPC + localhost
docker rm -f pg-bench 2>/dev/null || true
docker run -d --name pg-bench \
  -p 0.0.0.0:5432:5432 \
  -e POSTGRES_USER=postgres \
  -e POSTGRES_PASSWORD=password \
  -e POSTGRES_DB=electric \
  postgres:17 \
  -c wal_level=logical \
  -c max_replication_slots=30 \
  -c max_wal_senders=30 \
  -c max_connections=300 \
  -c shared_buffers=2GB \
  -c max_slot_wal_keep_size=4GB

for i in $(seq 1 40); do
  if docker exec pg-bench pg_isready -U postgres -d electric >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
docker exec pg-bench pg_isready -U postgres -d electric

rm -rf /opt/electric-ts
mkdir -p /opt/electric-ts
tar -xzf /tmp/electric-ts.tar.gz -C /opt/electric-ts
cd /opt/electric-ts
npm ci --silent
mkdir -p bench-results
`;
}

function benchmarkRunScript(plan: HetznerLabPlan, sutPrivateIp: string): string {
  const cmds: string[] = [
    "set -euo pipefail",
    "cd /opt/electric-ts",
    'export DATABASE_URL="postgresql://postgres:password@127.0.0.1:5432/electric"',
  ];

  if (plan.mode === "parity" || plan.mode === "all") {
    cmds.push(
      `npm run bench:parity -- --mode load --ts-url http://${sutPrivateIp}:3001 --elixir-url http://${sutPrivateIp}:3002 --shapes 200 --clients 400 --rate 100 --duration 45 --out bench-results/parity-load.json | tee bench-results/parity-load.md`
    );
  }
  if (plan.mode === "cliff" || plan.mode === "all") {
    cmds.push(
      `npm run bench:parity -- --mode cliff --axis ${plan.axis} --ts-url http://${sutPrivateIp}:3001 --elixir-url http://${sutPrivateIp}:3002 --duration 30 --out bench-results/parity-cliff-${plan.axis}.json | tee bench-results/parity-cliff-${plan.axis}.md`
    );
  }
  if (plan.mode === "edge" || plan.mode === "all") {
    cmds.push(
      `npm run bench:edge -- --eval bulk-tx --target-url http://${sutPrivateIp}:3001 --slot electric_ts_slot_parity --sizes 10000,50000 --clients 100 --out bench-results/edge-bulk-tx.json`
    );
    cmds.push(
      `npm run bench:edge -- --eval herd --target-url http://${sutPrivateIp}:3001 --clients 200 --shapes 100 --out bench-results/edge-herd.json`
    );
  }
  return cmds.join("\n");
}

async function main(): Promise<void> {
  const { values: a } = parseArgs({
    options: {
      mode: { type: "string", default: "parity" },
      axis: { type: "string", default: "write" },
      location: { type: "string", default: "ash" },
      "sut-type": { type: "string" },
      "loadgen-type": { type: "string" },
      repo: { type: "string", default: "https://github.com/WattsBros/electric-ts.git" },
      branch: { type: "string", default: "HEAD" },
      "out-dir": { type: "string", default: "bench-results/hetzner" },
      "keep-sut": { type: "boolean", default: false },
      "dry-run": { type: "boolean", default: false },
    },
  });

  const plan = buildLabPlan({
    location: a.location,
    sutType: a["sut-type"],
    loadgenType: a["loadgen-type"],
    repoUrl: a.repo,
    branch: a.branch,
    mode: a.mode,
    axis: a.axis,
  });

  console.log(
    [
      "## Hetzner 2-VM Performance Lab Plan",
      "",
      `- **Location:** \`${plan.location}\` (network zone: \`${plan.networkZone}\`)`,
      `- **VM 1 (SUT, 512MB/1vCPU cgroup):** \`${plan.sutType}\` (runs \`electric-ts\` :3001 + \`electricsql/electric:latest\` :3002)`,
      `- **VM 2 (Postgres 17 + Load Gen):** \`${plan.loadgenType}\``,
      `- **Repo / Branch:** \`${plan.repoUrl}\` @ \`${plan.branch}\``,
      `- **Mode:** \`${plan.mode}\`${plan.mode === "cliff" || plan.mode === "all" ? ` (axis=\`${plan.axis}\`)` : ""}`,
      `- **Keep SUT after run:** ${a["keep-sut"] ? "yes" : "no (auto-destroy both VMs in finally)"}`,
      `- **Estimated cost:** ~€${plan.estimatedHourlyEur.toFixed(3)}/hr (~$${(plan.estimatedHourlyEur * 1.1).toFixed(3)}/hr; typical 20-min run billed as 1 hour)`,
    ].join("\n")
  );

  if (a["dry-run"]) {
    console.log("\n(dry-run: no Hetzner API calls made)");
    return;
  }

  const token = process.env.HCLOUD_TOKEN;
  if (!token) {
    throw new Error(
      "HCLOUD_TOKEN environment variable is required. Create a Read & Write token in Hetzner Console -> Project -> Security -> API Tokens."
    );
  }

  const client = new HetznerClient(token);
  const runId = Date.now().toString(36);
  const keyDir = mkdtempSync(path.join(tmpdir(), "electric-hcloud-key-"));
  const privKey = path.join(keyDir, "id_ed25519");
  const pubKey = `${privKey}.pub`;
  execFileSync("ssh-keygen", ["-t", "ed25519", "-N", "", "-f", privKey, "-C", `electric-bench-${runId}`], {
    stdio: "ignore",
  });
  const pubKeyContent = readFileSync(pubKey, "utf8").trim();

  let sshKeyId: number | null = null;
  let networkId: number | null = null;
  let sutId: number | null = null;
  let loadgenId: number | null = null;

  try {
    console.error(`[hetzner] uploading ephemeral SSH key...`);
    const keyRes = await client.req<{ ssh_key: { id: number } }>("POST", "/ssh_keys", {
      name: `electric-bench-${runId}`,
      public_key: pubKeyContent,
    });
    sshKeyId = keyRes.ssh_key.id;

    console.error(`[hetzner] creating private network 10.10.0.0/16 (${plan.networkZone})...`);
    const netRes = await client.req<{ network: { id: number } }>("POST", "/networks", {
      name: `electric-bench-net-${runId}`,
      ip_range: "10.10.0.0/16",
      subnets: [{ type: "cloud", ip_range: "10.10.0.0/24", network_zone: plan.networkZone }],
    });
    networkId = netRes.network.id;

    console.error(`[hetzner] provisioning LoadGen (${plan.loadgenType}) and SUT (${plan.sutType}) in ${plan.location}...`);
    const createServer = async (name: string, serverType: string) =>
      client.req<{
        server: { id: number; public_net: { ipv4: { ip: string } }; private_net: Array<{ ip: string }> };
        action: { id: number };
      }>("POST", "/servers", {
        name,
        server_type: serverType,
        location: plan.location,
        image: "ubuntu-24.04",
        ssh_keys: [sshKeyId],
        networks: [networkId],
      });

    // Provision sequentially so a placement error on server #2 never leaks server #1.
    const lgRes = await createServer(`electric-loadgen-${runId}`, plan.loadgenType);
    loadgenId = lgRes.server.id;
    const sutRes = await createServer(`electric-sut-${runId}`, plan.sutType);
    sutId = sutRes.server.id;
    await Promise.all([client.waitAction(lgRes.action.id), client.waitAction(sutRes.action.id)]);

    const [lgInfo, sutInfo] = await Promise.all([
      client.req<{ server: { public_net: { ipv4: { ip: string } }; private_net: Array<{ ip: string }> } }>(
        "GET",
        `/servers/${loadgenId}`
      ),
      client.req<{ server: { public_net: { ipv4: { ip: string } }; private_net: Array<{ ip: string }> } }>(
        "GET",
        `/servers/${sutId}`
      ),
    ]);

    const lgPubIp = lgInfo.server.public_net.ipv4.ip;
    const lgPrivIp = lgInfo.server.private_net[0]?.ip;
    const sutPubIp = sutInfo.server.public_net.ipv4.ip;
    const sutPrivIp = sutInfo.server.private_net[0]?.ip;
    if (!lgPrivIp || !sutPrivIp) throw new Error("Failed to resolve private VPC IPs from Hetzner");

    console.error(`[hetzner] LoadGen=${lgPubIp} (priv ${lgPrivIp}) | SUT=${sutPubIp} (priv ${sutPrivIp})`);
    await Promise.all([waitForSsh(lgPubIp, privKey), waitForSsh(sutPubIp, privKey)]);

    // Upload tracked git archive directly via SCP so private repos need no GitHub token on VMs
    const tarball = path.join(keyDir, "electric-ts.tar.gz");
    console.error(`[hetzner] archiving git ref "${plan.branch}" and uploading to both VMs...`);
    execFileSync("git", ["archive", "--format=tar.gz", "-o", tarball, plan.branch], { stdio: "inherit" });
    for (const host of [lgPubIp, sutPubIp]) {
      const scpRes = spawnSync(
        "scp",
        [
          "-i",
          privKey,
          "-o",
          "StrictHostKeyChecking=no",
          "-o",
          "UserKnownHostsFile=/dev/null",
          tarball,
          `root@${host}:/tmp/electric-ts.tar.gz`,
        ],
        { encoding: "utf8" }
      );
      if (scpRes.status !== 0) {
        throw new Error(`SCP upload to ${host} failed: ${scpRes.stderr}`);
      }
    }

    console.error(`[hetzner] bootstrapping Postgres 17 + Node 24 on LoadGen...`);
    sshRun(lgPubIp, privKey, loadgenSetupScript());

    console.error(`[hetzner] bootstrapping 512MB ${plan.mode === "reliability" ? "electric-ts" : "electric-ts + Elixir Electric"} container(s) on SUT...`);
    sshRun(sutPubIp, privKey, sutSetupScript(lgPrivIp, plan.mode === "reliability"));

    const outDir = path.resolve(a["out-dir"]);
    mkdirSync(outDir, { recursive: true });
    let sutStatsSummary: Record<string, string> | undefined;

    console.error(`[hetzner] running benchmark suite (${plan.mode}) over private VPC...`);
    if (plan.mode === "matrix") {
      // Strictly isolated single-SUT-at-a-time matrix covering all key small-machine caveats:
      // 1. Fair Parity Load (200 shapes, 400 clients, 100 tx/s, Elixir initial cap raised to 2000)
      // 2. Shapes Cliff (500 -> 1000 -> 2500 -> 5000 materialized shapes, 200 live clients, 25 tx/s)
      // 3. Clients Cliff h1 (250 -> 500 -> 1000 -> 2500 clients, 100 shapes, 25 tx/s)
      // 4. Clients Cliff sse (250 -> 500 -> 1000 -> 2500 SSE clients, 100 shapes, 25 tx/s)
      // 5. Non-equality Range WHERE Load (200 shapes, 400 clients, 100 tx/s, where="tenant >= N AND tenant < N+1")
      interface MatrixPhase {
        id: string;
        target: "ts" | "elixir";
        cmd: string;
      }
      const baseEnv = 'ulimit -n 65536 2>/dev/null || true; cd /opt/electric-ts && export DATABASE_URL="postgresql://postgres:password@127.0.0.1:5432/electric"';
      const tsUrl = `http://${sutPrivIp}:3001`;
      const elUrl = `http://${sutPrivIp}:3002`;
      const phases: MatrixPhase[] = [
        {
          id: "01-parity-load-ts",
          target: "ts",
          cmd: `npm run bench:parity -- --mode load --only ts --ts-url ${tsUrl} --elixir-url ${elUrl} --shapes 200 --clients 400 --rate 100 --duration 45 --out bench-results/01-parity-load-ts.json`,
        },
        {
          id: "01-parity-load-elixir",
          target: "elixir",
          cmd: `npm run bench:parity -- --mode load --only elixir --ts-url ${tsUrl} --elixir-url ${elUrl} --shapes 200 --clients 400 --rate 100 --duration 45 --out bench-results/01-parity-load-elixir.json`,
        },
        {
          id: "02-cliff-shapes-ts",
          target: "ts",
          cmd: `npm run bench:parity -- --mode cliff --axis shapes --only ts --ts-url ${tsUrl} --elixir-url ${elUrl} --steps 500,1000,2500,5000 --clients 200 --rate 25 --duration 30 --out bench-results/02-cliff-shapes-ts.json`,
        },
        {
          id: "02-cliff-shapes-elixir",
          target: "elixir",
          cmd: `npm run bench:parity -- --mode cliff --axis shapes --only elixir --ts-url ${tsUrl} --elixir-url ${elUrl} --steps 500,1000,2500,5000 --clients 200 --rate 25 --duration 30 --out bench-results/02-cliff-shapes-elixir.json`,
        },
        {
          id: "03-cliff-clients-h1-ts",
          target: "ts",
          cmd: `npm run bench:parity -- --mode cliff --axis clients --transport h1 --only ts --ts-url ${tsUrl} --elixir-url ${elUrl} --steps 250,500,1000,2500 --shapes 100 --rate 25 --duration 30 --out bench-results/03-cliff-clients-h1-ts.json`,
        },
        {
          id: "03-cliff-clients-h1-elixir",
          target: "elixir",
          cmd: `npm run bench:parity -- --mode cliff --axis clients --transport h1 --only elixir --ts-url ${tsUrl} --elixir-url ${elUrl} --steps 250,500,1000,2500 --shapes 100 --rate 25 --duration 30 --out bench-results/03-cliff-clients-h1-elixir.json`,
        },
        {
          id: "04-cliff-clients-sse-ts",
          target: "ts",
          cmd: `npm run bench:parity -- --mode cliff --axis clients --transport sse --only ts --ts-url ${tsUrl} --elixir-url ${elUrl} --steps 250,500,1000,2500 --shapes 100 --rate 25 --duration 30 --out bench-results/04-cliff-clients-sse-ts.json`,
        },
        {
          id: "04-cliff-clients-sse-elixir",
          target: "elixir",
          cmd: `npm run bench:parity -- --mode cliff --axis clients --transport sse --only elixir --ts-url ${tsUrl} --elixir-url ${elUrl} --steps 250,500,1000,2500 --shapes 100 --rate 25 --duration 30 --out bench-results/04-cliff-clients-sse-elixir.json`,
        },
        {
          id: "05-where-range-ts",
          target: "ts",
          cmd: `npm run bench:parity -- --mode load --where-mode range --only ts --ts-url ${tsUrl} --elixir-url ${elUrl} --shapes 200 --clients 400 --rate 100 --duration 30 --out bench-results/05-where-range-ts.json`,
        },
        {
          id: "05-where-range-elixir",
          target: "elixir",
          cmd: `npm run bench:parity -- --mode load --where-mode range --only elixir --ts-url ${tsUrl} --elixir-url ${elUrl} --shapes 200 --clients 400 --rate 100 --duration 30 --out bench-results/05-where-range-elixir.json`,
        },
      ];

      sutStatsSummary = {};
      for (const phase of phases) {
        const cname = phase.target === "ts" ? "electric-ts" : "electric-elixir";
        const slot = phase.target === "ts" ? "electric_ts_slot_parity" : "electric_slot_parity";
        console.error(`\n[hetzner] === Phase ${phase.id} (isolated ${cname}) ===`);
        // Stop idle container, drop old PG replication slot, start fresh clean target container
        sshRun(sutPubIp, privKey, "docker rm -f electric-ts electric-elixir 2>/dev/null || true", 60_000);
        sshRun(
          lgPubIp,
          privKey,
          `docker exec pg-bench psql -U postgres -d electric -c "SELECT pg_drop_replication_slot('${slot}') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '${slot}');" >/dev/null || true`,
          60_000
        );
        sshRun(sutPubIp, privKey, `/usr/local/bin/sut-ctl.sh start ${phase.target} --clean`, 120_000);
        sshRun(sutPubIp, privKey, `/usr/local/bin/sut-ctl.sh stats-start ${phase.target} /tmp/stats-${phase.id}.log`, 30_000);
        try {
          const phaseOut = sshRun(lgPubIp, privKey, `set -euo pipefail; ${baseEnv}; ${phase.cmd}`, 10 * 60_000);
          console.log(`[${phase.id}]\n${phaseOut.trim()}`);
        } catch (err) {
          console.error(`[${phase.id}] FAILED: ${err instanceof Error ? err.message : String(err)}`);
        }
        const statsLine = sshRun(
          sutPubIp,
          privKey,
          `/usr/local/bin/sut-ctl.sh stats-stop /tmp/stats-${phase.id}.log ${cname}`,
          30_000
        ).trim();
        sutStatsSummary[phase.id] = statsLine;
        console.log(`[${phase.id}] SUT stats: ${statsLine}`);
      }
      console.log("\n## Isolated SUT Resource Telemetry (512 MiB / 1 vCPU)\n```json\n" + JSON.stringify(sutStatsSummary, null, 2) + "\n```");
      writeFileSync(path.join(outDir, "sut-stats.json"), JSON.stringify(sutStatsSummary, null, 2));
    } else if (plan.mode === "reliability") {
      // Upload ephemeral SSH key to LoadGen so bench/reliability.ts can execute real Docker SIGTERM/SIGKILL restarts on SUT over private VPC
      const keyScp = spawnSync(
        "scp",
        [
          "-i",
          privKey,
          "-o",
          "StrictHostKeyChecking=no",
          "-o",
          "UserKnownHostsFile=/dev/null",
          privKey,
          `root@${lgPubIp}:/tmp/sut_id_ed25519`,
        ],
        { encoding: "utf8" }
      );
      if (keyScp.status !== 0) {
        throw new Error(`Failed to upload ephemeral key to LoadGen: ${keyScp.stderr}`);
      }
      sshRun(lgPubIp, privKey, "chmod 600 /tmp/sut_id_ed25519", 30_000);

      const baseEnv = 'ulimit -n 65536 2>/dev/null || true; cd /opt/electric-ts && export DATABASE_URL="postgresql://postgres:password@127.0.0.1:5432/electric"';
      const tsUrl = `http://${sutPrivIp}:3001`;
      const sutSsh = `ssh -i /tmp/sut_id_ed25519 -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10 root@${sutPrivIp}`;
      const sutRestartCmd = `${sutSsh} '/usr/local/bin/sut-ctl.sh restart ts'`;
      const sutKillCmd = `${sutSsh} '/usr/local/bin/sut-ctl.sh kill-restart ts'`;
      const pgRestartCmd = `docker restart pg-bench && for i in $(seq 1 40); do docker exec pg-bench pg_isready -U postgres -d electric >/dev/null 2>&1 && break; sleep 1; done`;

      const scenarios = [
        "restart-sigterm",
        "restart-sigkill",
        "pg-bounce",
        "toast-jsonb",
        "ddl-and-livesql",
      ];
      sutStatsSummary = {};
      for (const sc of scenarios) {
        console.error(`\n[hetzner] === Reliability Scenario: ${sc} (512 MiB / 1 vCPU electric-ts) ===`);
        sshRun(sutPubIp, privKey, "docker rm -f electric-ts electric-elixir 2>/dev/null || true", 60_000);
        sshRun(
          lgPubIp,
          privKey,
          `docker exec pg-bench psql -U postgres -d electric -c "SELECT pg_drop_replication_slot('electric_ts_slot_parity') WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'electric_ts_slot_parity');" >/dev/null || true`,
          60_000
        );
        sshRun(sutPubIp, privKey, "/usr/local/bin/sut-ctl.sh start ts --clean", 120_000);
        sshRun(sutPubIp, privKey, `/usr/local/bin/sut-ctl.sh stats-start ts /tmp/stats-rel-${sc}.log`, 30_000);
        const shellQuote = (s: string) => `'${s.replace(/'/g, "'\\''")}'`;
        const cmd = [
          "npm run bench:reliability --",
          `--eval ${sc}`,
          `--target-url ${tsUrl}`,
          "--slot electric_ts_slot_parity",
          `--sut-restart-cmd ${shellQuote(sutRestartCmd)}`,
          `--sut-kill-cmd ${shellQuote(sutKillCmd)}`,
          `--pg-restart-cmd ${shellQuote(pgRestartCmd)}`,
          `--out bench-results/rel-${sc}.json`,
        ].join(" ");
        try {
          const out = sshRun(lgPubIp, privKey, `set -euo pipefail; ${baseEnv}; ${cmd}`, 10 * 60_000);
          console.log(`[rel:${sc}]\n${out.trim()}`);
        } catch (err) {
          console.error(`[rel:${sc}] FAILED: ${err instanceof Error ? err.message : String(err)}`);
          const logs = sshRun(sutPubIp, privKey, "docker logs --tail 60 electric-ts 2>&1 || true", 30_000);
          console.error(`[rel:${sc}] SUT tail logs:\n${logs.trim()}`);
        }
        const statsLine = sshRun(
          sutPubIp,
          privKey,
          `/usr/local/bin/sut-ctl.sh stats-stop /tmp/stats-rel-${sc}.log electric-ts`,
          30_000
        ).trim();
        sutStatsSummary[`rel-${sc}`] = statsLine;
        console.log(`[rel:${sc}] SUT stats: ${statsLine}`);
      }
      console.log("\n## Reliability SUT Telemetry (512 MiB / 1 vCPU)\n```json\n" + JSON.stringify(sutStatsSummary, null, 2) + "\n```");
      writeFileSync(path.join(outDir, "sut-stats.json"), JSON.stringify(sutStatsSummary, null, 2));
    } else {
      sshRun(sutPubIp, privKey, "/usr/local/bin/sut-ctl.sh start both");
      const out = sshRun(lgPubIp, privKey, benchmarkRunScript(plan, sutPrivIp));
      console.log(out);
      const containerStats = sshRun(sutPubIp, privKey, "docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}'");
      console.log("\n## SUT Container Resource Usage (512MB / 1 vCPU cap)\n```\n" + containerStats.trim() + "\n```");
    }

    spawnSync(
      "scp",
      [
        "-i",
        privKey,
        "-o",
        "StrictHostKeyChecking=no",
        "-o",
        "UserKnownHostsFile=/dev/null",
        "-r",
        `root@${lgPubIp}:/opt/electric-ts/bench-results/.`,
        outDir,
      ],
      { stdio: "inherit" }
    );
    writeFileSync(
      path.join(outDir, `run-${runId}-meta.json`),
      JSON.stringify({ runId, plan, sutPubIp, sutPrivIp, lgPubIp, lgPrivIp }, null, 2)
    );
    console.error(`[hetzner] results downloaded to ${outDir}`);
  } finally {
    if (loadgenId) {
      console.error(`[hetzner] destroying LoadGen VM ${loadgenId}...`);
      await client.req("DELETE", `/servers/${loadgenId}`).catch(() => {});
    }
    if (sutId && !a["keep-sut"]) {
      console.error(`[hetzner] destroying SUT VM ${sutId}...`);
      await client.req("DELETE", `/servers/${sutId}`).catch(() => {});
    } else if (sutId && a["keep-sut"]) {
      console.error(`[hetzner] keeping SUT VM ${sutId} running (--keep-sut).`);
    }
    if (networkId && !a["keep-sut"]) {
      await sleep(3000);
      await client.req("DELETE", `/networks/${networkId}`).catch(() => {});
    }
    if (sshKeyId && !a["keep-sut"]) {
      await client.req("DELETE", `/ssh_keys/${sshKeyId}`).catch(() => {});
    }
    if (existsSync(keyDir)) rmSync(keyDir, { recursive: true, force: true });
  }
}

const isEntrypoint =
  process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isEntrypoint) {
  void main();
}
