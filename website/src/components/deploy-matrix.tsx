"use client";

import { useState } from "react";
import { DitherCanvas } from "./dither-canvas";

const DEPLOY_TARGETS = [
  {
    id: "railway",
    name: "RAILWAY",
    cost: "~$1.50–$3/mo",
    note: "Covered by $5 Hobby credit · runs node src/cli.ts directly via railway.json (zero Docker)",
    cmd: `npx @railway/cli init --name electric-ts
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:railway`,
  },
  {
    id: "fly",
    name: "FLY.IO",
    cost: "~$4.14/mo",
    note: "1 always-on 512 MB Machine + 3 GB persistent NVMe (/data/shapes.sqlite)",
    cmd: `DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:fly`,
  },
  {
    id: "render",
    name: "RENDER",
    cost: "~$7.75/mo",
    note: "Starter Always-On Blueprint + 3 GB persistent disk & auto-generated ELECTRIC_SECRET",
    cmd: `# render.yaml auto-configures /data volume & ELECTRIC_SECRET
DATABASE_URL="postgres://user:pass@host/db?sslmode=require" npm run deploy:render`,
  },
  {
    id: "vps",
    name: "LINUX VPS (SYSTEMD)",
    cost: "~$4.00/mo",
    note: "Bare-metal Hetzner / DigitalOcean systemd service with persistent /var/lib/electric-ts",
    cmd: `sudo git clone https://github.com/WattsBros/electric-ts.git /opt/electric-ts
sudo cp /opt/electric-ts/deploy/electric-ts.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now electric-ts`,
  },
] as const;

const COMPARISON_ROWS = [
  {
    metric: "External Runtime Dependencies",
    ours: "0 (package.json dependencies is empty)",
    traditional: "Elixir / Erlang OTP + multi-package runtime tree",
  },
  {
    metric: "Required Deployment Containers",
    ours: "1 single Node 24+ (or Bun) process",
    traditional: "Sync container + Docker runtime + reverse-proxy cache",
  },
  {
    metric: "Shape Log & Handle Persistence",
    ours: "Built-in node:sqlite (/data/shapes.sqlite)",
    traditional: "External volume state or cold 409 must-refetch on restart",
  },
  {
    metric: "Cloud Postgres TLS (Neon / Supabase / RDS)",
    ours: "Native 8-byte wire SSLRequest + node:tls SNI",
    traditional: "External driver / SSL pooler configuration",
  },
  {
    metric: "Target Machine Footprint",
    ours: "256–512 MB RAM single instance ($1.50–$4/mo)",
    traditional: "1–2 GB+ container allocation recommended",
  },
  {
    metric: "@electric-sql/client v1.5.28 Test Suite",
    ours: "699 / 699 passing (100% protocol drop-in)",
    traditional: "699 / 699 passing (reference upstream)",
  },
];

export function DeployMatrix() {
  const [targetId, setTargetId] =
    useState<(typeof DEPLOY_TARGETS)[number]["id"]>("railway");
  const [copied, setCopied] = useState(false);

  const activeTarget =
    DEPLOY_TARGETS.find((t) => t.id === targetId) ?? DEPLOY_TARGETS[0];

  const copyCmd = () => {
    navigator.clipboard?.writeText(activeTarget.cmd);
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <>
      <section
        id="deploy"
        className="w-full border-t border-[#0b222c]/15 bg-white text-[#0b222c]"
      >
        {/* Footprint & Operational Comparison Table */}
        <div className="mx-auto max-w-[1440px] border-x border-b border-[#0b222c]/15 px-6 py-16 sm:px-12 sm:py-20">
          <div className="max-w-[680px]">
            <div className="font-mono text-xs tracking-[0.14em] text-[#1f69eb] uppercase">
              FOOTPRINT &amp; PARITY BENCHMARK
            </div>
            <h2 className="mt-3 text-[34px] leading-[1.06] font-medium tracking-[-0.035em] text-[#0b222c] sm:text-[44px]">
              Same wire protocol. A fraction of the moving parts.
            </h2>
          </div>

          <div className="mt-10 overflow-x-auto border border-[#0b222c]/20">
            <table className="w-full border-collapse text-left">
              <thead>
                <tr className="border-b border-[#0b222c]/20 bg-[#0b222c] font-mono text-[11px] tracking-[0.12em] text-white uppercase">
                  <th className="p-4">DIMENSION</th>
                  <th className="border-l border-white/15 bg-[#1f69eb] p-4">
                    ELECTRIC-TS (NODE 24 / BUN)
                  </th>
                  <th className="border-l border-white/15 p-4 text-zinc-300">
                    MULTI-CONTAINER SYNC STACK
                  </th>
                </tr>
              </thead>
              <tbody className="divide-y divide-[#0b222c]/15 text-[14px]">
                {COMPARISON_ROWS.map((row) => (
                  <tr key={row.metric} className="hover:bg-[#f7f9fc]">
                    <td className="p-4 font-medium text-[#0b222c]">
                      {row.metric}
                    </td>
                    <td className="border-l border-[#0b222c]/15 bg-[#1f69eb]/[0.04] p-4 font-mono text-[13px] font-medium text-[#0b222c]">
                      {row.ours}
                    </td>
                    <td className="border-l border-[#0b222c]/15 p-4 font-mono text-[13px] text-[#4b616b]">
                      {row.traditional}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        {/* 1-Command Always-On Single-Replica Deployer */}
        <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-[#0b222c]/15 lg:grid-cols-12">
          <div className="p-8 sm:p-12 lg:col-span-5 lg:border-r lg:border-[#0b222c]/15">
            <div className="font-mono text-xs tracking-[0.14em] text-[#4b616b] uppercase">
              SINGLE-REPLICA STATEFUL DEPLOY
            </div>
            <h3 className="mt-3 text-[30px] leading-[1.1] font-medium tracking-[-0.03em] text-[#0b222c]">
              Deploy on a $1.50/mo instance in 30 seconds.
            </h3>
            <p className="mt-4 text-[15px] leading-[1.6] text-[#425863]">
              PostgreSQL logical replication slots attach to one active listener
              at a time. Run{" "}
              <code className="bg-[#eff2f6] px-1.5 py-0.5 font-mono text-[13px]">
                electric-ts
              </code>{" "}
              as a single always-on process with a small{" "}
              <code className="bg-[#eff2f6] px-1.5 py-0.5 font-mono text-[13px]">
                /data
              </code>{" "}
              volume so SQLite handles survive restarts cleanly.
            </p>

            <div className="mt-6 border border-[#0b222c]/15 bg-[#f7f8fa] p-4 font-mono text-xs text-[#0b222c]">
              <div className="text-[10px] tracking-[0.12em] text-[#4b616b]">
                INTERACTIVE CLI DEPLOYER
              </div>
              <div className="mt-1 font-semibold">$ npm run deploy</div>
            </div>
          </div>

          <div className="flex flex-col justify-between bg-[#040507] text-white lg:col-span-7">
            <div className="grid grid-cols-2 border-b border-white/15 sm:grid-cols-4">
              {DEPLOY_TARGETS.map((t) => {
                const active = t.id === activeTarget.id;
                return (
                  <button
                    key={t.id}
                    type="button"
                    onClick={() => setTargetId(t.id)}
                    className={`border-r border-b sm:border-b-0 border-white/15 px-4 py-3.5 text-left font-mono transition-colors last:border-r-0 cursor-pointer ${
                      active
                        ? "bg-[#1f69eb] text-white"
                        : "bg-transparent text-zinc-400 hover:bg-white/[0.05] hover:text-white"
                    }`}
                  >
                    <div className="text-[11px] font-semibold tracking-[0.1em]">
                      {t.name}
                    </div>
                    <div
                      className={`mt-0.5 text-[11px] ${
                        active ? "text-white/90" : "text-zinc-500"
                      }`}
                    >
                      {t.cost}
                    </div>
                  </button>
                );
              })}
            </div>

            <div className="flex-1 p-6 sm:p-8">
              <div className="flex items-center justify-between gap-4">
                <span className="font-mono text-xs text-[#c4f86b]">
                  {activeTarget.note}
                </span>
                <button
                  type="button"
                  onClick={copyCmd}
                  className="shrink-0 border border-white/20 bg-white/10 px-3 py-1 font-mono text-[11px] tracking-[0.1em] text-white hover:bg-white hover:text-black transition-colors cursor-pointer"
                >
                  {copied ? "COPIED ✓" : "COPY"}
                </button>
              </div>

              <pre className="mt-5 overflow-x-auto border border-white/15 bg-black p-4 font-mono text-[13px] leading-[1.7] text-zinc-100">
                <code>{activeTarget.cmd}</code>
              </pre>
            </div>

            <div className="flex items-center justify-between border-t border-white/15 px-6 py-3 font-mono text-[11px] text-zinc-400">
              <span>HEALTHCHECK: GET /v1/health</span>
              <span>AUTH: ELECTRIC_SECRET Bearer / ?secret=</span>
            </div>
          </div>
        </div>
      </section>

      {/* UNUSUAL.AI FULL-BLEED ELECTRIC COBALT FOOTER WITH DITHER STREAM */}
      <footer className="w-full border-t border-white/20 bg-[#1f69eb] text-white">
        <div className="h-14 w-full border-b border-white/20">
          <DitherCanvas
            variant="stream"
            fgColor="#ffffff"
            bgColor="#1f69eb"
            pixelSize={3}
            speed={0.9}
          />
        </div>

        <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-white/20 md:grid-cols-12">
          <div className="p-8 sm:p-12 md:col-span-7 md:border-r md:border-white/20">
            <div className="font-mono text-xs tracking-[0.14em] text-white/80 uppercase">
              OPEN SOURCE · APACHE-2.0
            </div>
            <div className="mt-3 text-[34px] leading-[1.05] font-medium tracking-[-0.035em] sm:text-[44px]">
              electric-ts
            </div>
            <p className="mt-3 max-w-[460px] text-[16px] leading-[1.55] text-white/85">
              Pure TypeScript, zero external runtime dependencies, 100%
              compatible with the official ElectricSQL v1 HTTP Shape client.
            </p>
          </div>

          <div className="flex flex-col justify-between p-8 sm:p-12 md:col-span-5">
            <div className="grid grid-cols-2 gap-6 font-mono text-xs">
              <div className="space-y-2.5">
                <div className="text-white/60">ENGINE</div>
                <a
                  href="#sync-flow"
                  className="block hover:underline"
                >
                  Bidirectional Flow
                </a>
                <a
                  href="#architecture"
                  className="block hover:underline"
                >
                  Subsystems
                </a>
                <a
                  href="#protocol-lab"
                  className="block hover:underline"
                >
                  WHERE Protocol Lab
                </a>
              </div>
              <div className="space-y-2.5">
                <div className="text-white/60">REPOSITORY</div>
                <a
                  href="https://electric-ts-demo.vercel.app"
                  target="_blank"
                  rel="noreferrer"
                  className="block hover:underline"
                >
                  Live Demo App ↗
                </a>
                <a
                  href="https://github.com/WattsBros/electric-ts"
                  target="_blank"
                  rel="noreferrer"
                  className="block hover:underline"
                >
                  GitHub ↗
                </a>
                <a
                  href="#conformance"
                  className="block hover:underline"
                >
                  699/699 Test Matrix
                </a>
                <a
                  href="#deploy"
                  className="block hover:underline"
                >
                  1-Command Deploy
                </a>
              </div>
            </div>

            <div className="mt-10 border-t border-white/20 pt-4 font-mono text-[11px] text-white/75">
              NODE.JS 24+ &amp; BUN · BUILT WITH ZERO RUNTIME DEPENDENCIES
            </div>
          </div>
        </div>
      </footer>
    </>
  );
}
