"use client";

import { useState } from "react";
import { DitherCanvas } from "./dither-canvas";

const ECOSYSTEM_TARGETS = [
  "POSTGRESQL 16 & 17",
  "@ELECTRIC-SQL/CLIENT v1.5.28",
  "TANSTACK DB",
  "PGLITE",
  "NEON / SUPABASE TLS",
  "NODE.JS 24+ & BUN",
];

const SUBSYSTEM_TABS = [
  {
    id: "wire",
    code: "01",
    name: "Raw PG v3 Wire & TLS",
    file: "src/pg/wire.ts · src/pg/pgoutput.ts",
    bg: "#1f69eb",
    fg: "#ffffff",
    accent: "#b9d5ff",
    headline: "Direct TCP & SSLRequest binary replication — no native C addons or libpq.",
    summary:
      "Speaks PostgreSQL's v3 wire protocol directly over node:net and node:tls: 8-byte SSLRequest upgrade, SCRAM-SHA-256 auth, binary pgoutput CopyBoth decoding, unchanged TOAST column reconstruction, and StandbyStatusUpdate LSN heartbeats.",
    snippet: `// 8-byte PostgreSQL SSLRequest wire handshake before StartupMessage
// 00 00 00 08  04 d2 16 2f  -> 'S' (0x53) upgrades socket via node:tls
START_REPLICATION SLOT "electric_ts_slot_default" LOGICAL 0/16B3748 (
  proto_version '1',
  publication_names 'electric_ts_publication_default'
)`,
    statLabel: "AUTH & WIRE COVERAGE",
    statValue: "Trust · MD5 · SCRAM-SHA-256 · TLS SNI",
  },
  {
    id: "workers",
    code: "02",
    name: "Portal Snapshot Worker Pool",
    file: "src/pg/snapshot-worker.ts",
    bg: "#0b222c",
    fg: "#ffffff",
    accent: "#67e8f9",
    headline: "1M-row initial snapshots never stall live WAL or SSE heartbeats.",
    summary:
      "Initial REPEATABLE READ table snapshots execute inside a lazy node:worker_threads pool using Extended Query portal suspension (Execute maxRows=2,000 + PortalSuspended 's'), streaming normalized batches straight into ShapeLogStore without buffering tables in V8 RAM.",
    snippet: `// Extended Query Portal Suspension inside WorkerSnapshotProvider
Parse("", "SELECT * FROM \\"public\\".\\"events\\"", [])
Bind("", "", params) -> Execute("", 2000) -> Flush('H')
// Loops on PortalSuspended ('s') in 2,000-row IPC batches -> 0ms main-thread block`,
    statLabel: "BOUNDED SNAPSHOT BATCH",
    statValue: "2,000 rows / PortalSuspended frame",
  },
  {
    id: "sqlite",
    code: "03",
    name: "Zero-Copy node:sqlite Logs",
    file: "src/storage/sqlite.ts · src/http/handler.ts",
    bg: "#082919",
    fg: "#ffffff",
    accent: "#c4f86b",
    headline: "Pre-serialized UTF-8 JSON slices & zero-refetch deploys.",
    summary:
      "Uses Node 24's built-in node:sqlite (DatabaseSync) to persist shape handles, schemas, and LSN offsets across restarts—preventing 409 must-refetch storms on deploy. Serving cached chunks reads pre-serialized message_json strings with zero JSON.parse / JSON.stringify churn.",
    snippet: `// Zero-copy HTTP chunk assembly (src/http/handler.ts)
const rawSlices = shape.readChunkRaw(afterOffset, limit);
// Streams UTF-8 slices > 512 messages via ReadableStream<Uint8Array>
// Restart recovery: shapes.sqlite reloads handles + LSNs seamlessly`,
    statLabel: "HTTP SERIALIZATION OVERHEAD",
    statValue: "0 JSON.parse round-trips on cache hit",
  },
  {
    id: "isolation",
    code: "04",
    name: "Per-Shape Fault Isolation",
    file: "src/engine/shape-manager.ts",
    bg: "#eb3615",
    fg: "#ffffff",
    accent: "#ffd5cc",
    headline: "Elixir GenServer-grade fault boundaries inside a single JS runtime.",
    summary:
      "Every per-shape mutation, auto-compaction pass, dependency projection, and subquery move-in/move-out listener runs inside isolateShapeError. A corrupt or failing shape rotates only its own handle to 409 must-refetch while sibling shapes and WAL replication keep streaming.",
    snippet: `// Per-shape supervisor boundary in ShapeManager.applyTransaction()
isolateShapeError(shape.handle, () => {
  shape.applyChanges(txChanges, commitLsn);
  flushDependencyProjections(shape);
}); // Fault -> rotates single shape to 409 must-refetch; WAL loop stays up`,
    statLabel: "BLAST RADIUS OF A BAD SHAPE",
    statValue: "1 handle rotated · 0 WAL downtime",
  },
] as const;

export function ArchitectureThesis() {
  const [activeTabId, setActiveTabId] =
    useState<(typeof SUBSYSTEM_TABS)[number]["id"]>("wire");

  const activeTab =
    SUBSYSTEM_TABS.find((t) => t.id === activeTabId) ?? SUBSYSTEM_TABS[0];

  return (
    <section
      id="architecture"
      className="w-full bg-white text-[#0b222c]"
    >
      {/* Ecosystem compatibility bar */}
      <div className="border-b border-[#0b222c]/15 bg-[#f7f8fa]">
        <div className="mx-auto grid max-w-[1440px] grid-cols-2 border-x border-[#0b222c]/15 sm:grid-cols-3 lg:grid-cols-6">
          {ECOSYSTEM_TARGETS.map((item, idx) => (
            <div
              key={item}
              className={`flex h-12 items-center justify-center px-3 text-center font-mono text-[11px] tracking-[0.11em] text-[#0b222c]/75 ${
                idx < ECOSYSTEM_TARGETS.length - 1
                  ? "border-b sm:border-b-0 border-r border-[#0b222c]/12"
                  : ""
              }`}
            >
              {item}
            </div>
          ))}
        </div>
      </div>

      {/* Asymmetric Unusual.ai Swiss Editorial Split + Cobalt Dither Wave */}
      <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-b border-[#0b222c]/15 lg:grid-cols-12">
        <div className="flex flex-col justify-between p-8 sm:p-12 lg:col-span-7 lg:border-r lg:border-[#0b222c]/15 xl:p-16">
          <div>
            <div className="inline-flex items-center gap-2 border border-[#0b222c]/20 bg-[#f4f6f9] px-2.5 py-1 font-mono text-[11px] tracking-[0.12em] text-[#0b222c] uppercase">
              <span className="h-2 w-2 bg-[#1f69eb]" />
              <span>ARCHITECTURAL THESIS</span>
            </div>

            <h2 className="mt-6 max-w-[620px] text-[36px] leading-[1.04] font-medium tracking-[-0.035em] text-[#0b222c] sm:text-[48px] xl:text-[56px]">
              Collapse four infra layers into one native TypeScript process.
            </h2>

            <p className="mt-6 max-w-[560px] text-[17px] leading-[1.6] text-[#425863]">
              Upstream ElectricSQL is awesome, but running a second language
              runtime, Docker sidecars, and proxy caches shouldn&apos;t be mandatory
              for a small app or single-node VPS.{" "}
              <strong className="font-medium text-[#0b222c]">
                electric-ts
              </strong>{" "}
              speaks raw PostgreSQL logical replication and persists directly to
              Node 24&apos;s built-in{" "}
              <code className="bg-[#eff2f6] px-1.5 py-0.5 font-mono text-[14px] text-[#0b222c]">
                node:sqlite
              </code>{" "}
              with empty{" "}
              <code className="bg-[#eff2f6] px-1.5 py-0.5 font-mono text-[14px] text-[#0b222c]">
                dependencies: &#123;&#125;
              </code>
              .
            </p>
          </div>

          <div className="mt-10 flex flex-wrap items-center gap-4">
            <a
              href="#protocol-lab"
              className="inline-flex h-12 items-center gap-3 bg-[#0b222c] px-6 font-mono text-xs font-medium tracking-[0.1em] text-white transition-colors hover:bg-[#1f69eb]"
            >
              <span>TEST LIVE /v1/shape QUERIES</span>
              <span aria-hidden="true">→</span>
            </a>
            <span className="font-mono text-xs tracking-[0.06em] text-[#4b616b]">
              NO ELIXIR · NO DOCKER REQUIRED · NO NGINX SIDECAR
            </span>
          </div>
        </div>

        {/* Right Column: Unusual.ai Stippled Electric-Cobalt Shader Panel + Stack Collapse Overlay */}
        <div className="relative min-h-[380px] overflow-hidden bg-white lg:col-span-5">
          <DitherCanvas
            variant="wave"
            fgColor="#1f69eb"
            bgColor="#ffffff"
            pixelSize={3}
            speed={1.0}
          />

          <div className="pointer-events-none absolute inset-0 flex flex-col justify-between p-6 sm:p-8">
            <div className="self-end border border-[#0b222c]/20 bg-white/95 px-3 py-2 shadow-sm">
              <div className="font-mono text-[10px] tracking-[0.12em] text-[#4b616b]">
                BEFORE (MULTI-CONTAINER)
              </div>
              <div className="mt-1 font-mono text-xs text-[#0b222c] line-through decoration-[#eb3615] decoration-2">
                BEAM VM + Docker + Nginx + Disk Volumes
              </div>
            </div>

            <div className="border-2 border-[#0b222c] bg-white p-4 shadow-lg">
              <div className="flex items-center justify-between font-mono text-[10px] tracking-[0.12em] text-[#1f69eb] uppercase">
                <span>AFTER (SINGLE PROCESS)</span>
                <span>package.json deps: 0</span>
              </div>
              <div className="mt-1.5 font-mono text-sm font-semibold text-[#0b222c]">
                node src/cli.ts → /data/shapes.sqlite
              </div>
              <div className="mt-1 font-mono text-[11px] text-[#4b616b]">
                Direct TCP/TLS WAL → Worker Snapshots → HTTP/SSE
              </div>
            </div>
          </div>
        </div>
      </div>

      {/* Unusual.ai Color-Shifting Interactive Subsystem Stage */}
      <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-b border-[#0b222c]/15 lg:grid-cols-12">
        {/* Left Vertical Tab Selector */}
        <div className="flex flex-col border-b border-[#0b222c]/15 lg:col-span-4 lg:border-r lg:border-b-0">
          <div className="border-b border-[#0b222c]/15 bg-[#f7f8fa] px-6 py-3.5 font-mono text-[11px] tracking-[0.14em] text-[#4b616b] uppercase">
            CORE ENGINE SUBSYSTEMS (4)
          </div>
          {SUBSYSTEM_TABS.map((tab) => {
            const selected = tab.id === activeTab.id;
            return (
              <button
                key={tab.id}
                type="button"
                onClick={() => setActiveTabId(tab.id)}
                className={`group flex flex-1 flex-col justify-center border-b border-[#0b222c]/15 px-6 py-5 text-left transition-colors last:border-b-0 cursor-pointer ${
                  selected
                    ? "bg-[#0b222c] text-white"
                    : "bg-white text-[#0b222c] hover:bg-[#f4f6f9]"
                }`}
              >
                <div className="flex items-center justify-between font-mono text-[11px] tracking-[0.12em]">
                  <span
                    className={
                      selected ? "text-[#7fb2ff]" : "text-[#4b616b]"
                    }
                  >
                    MODULE {tab.code}
                  </span>
                  <span>{selected ? "ACTIVE →" : "INSPECT"}</span>
                </div>
                <div className="mt-1.5 text-lg font-medium tracking-[-0.02em]">
                  {tab.name}
                </div>
                <div
                  className={`mt-1 font-mono text-[11px] ${
                    selected ? "text-zinc-400" : "text-[#4b616b]"
                  }`}
                >
                  {tab.file}
                </div>
              </button>
            );
          })}
        </div>

        {/* Right Color-Shifting Evidence Panel */}
        <div
          className="relative flex flex-col justify-between overflow-hidden p-8 transition-colors duration-300 sm:p-12 lg:col-span-8"
          style={{ backgroundColor: activeTab.bg, color: activeTab.fg }}
        >
          {/* Unusual.ai corner dither texture block */}
          <div className="pointer-events-none absolute right-0 bottom-0 h-36 w-36 opacity-35">
            <DitherCanvas
              variant="corner"
              fgColor={activeTab.accent}
              bgColor={activeTab.bg}
              transparentBg
              pixelSize={4}
            />
          </div>

          <div className="relative z-10">
            <div
              className="font-mono text-xs tracking-[0.14em] uppercase"
              style={{ color: activeTab.accent }}
            >
              {activeTab.code} // {activeTab.file}
            </div>

            <h3 className="mt-4 max-w-[640px] text-[28px] leading-[1.12] font-medium tracking-[-0.03em] sm:text-[36px]">
              {activeTab.headline}
            </h3>

            <p className="mt-4 max-w-[640px] text-[16px] leading-[1.6] text-white/85">
              {activeTab.summary}
            </p>

            <pre className="mt-7 overflow-x-auto border border-white/20 bg-black/35 p-4 font-mono text-[12px] leading-[1.65] text-white/95">
              <code>{activeTab.snippet}</code>
            </pre>
          </div>

          <div className="relative z-10 mt-8 flex flex-wrap items-center justify-between gap-4 border-t border-white/20 pt-5 font-mono text-xs">
            <span className="text-white/70">{activeTab.statLabel}</span>
            <span
              className="font-semibold"
              style={{ color: activeTab.accent }}
            >
              {activeTab.statValue}
            </span>
          </div>
        </div>
      </div>

      {/* 3-Column Flush Swiss Grid: Data Path Guarantees */}
      <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-[#0b222c]/15 md:grid-cols-3">
        {[
          {
            step: "PATH 01 · WRITE UP ↑",
            title: "Optimistic writes use your normal Postgres API",
            body: "Clients mutate local state in 0ms and POST normal SQL transactions to your Next.js, Hono, or Express API. No proprietary write-proxy lock-in—Postgres remains your single source of truth.",
            ditherColor: "#1f69eb",
          },
          {
            step: "PATH 02 · WAL INGEST",
            title: "64-bit XID visibility & automatic publications",
            body: "PublicationManager registers tables on demand and upgrades REPLICA IDENTITY FULL under SHARE MODE lock so concurrent transactions never slip into a WAL visibility gap.",
            ditherColor: "#eb3615",
          },
          {
            step: "PATH 03 · STREAM DOWN ↓",
            title: "CDN-cacheable chunks, Long-Poll & Live SSE",
            body: "Clients catch up via byte-chunked offset=0_0 logs with ETag revalidation, then tail real-time txids over live=true long-polling or live_sse=true Server-Sent Events.",
            ditherColor: "#082919",
          },
        ].map((card, i) => (
          <div
            key={card.step}
            className={` swiss-crosshair-light relative flex min-h-[270px] flex-col justify-between p-8 ${
              i < 2 ? "border-b md:border-r md:border-b-0 border-[#0b222c]/15" : ""
            }`}
          >
            <div>
              <div className="font-mono text-[11px] tracking-[0.14em] text-[#4b616b]">
                {card.step}
              </div>
              <h3 className="mt-3 text-[22px] leading-[1.2] font-medium tracking-[-0.025em] text-[#0b222c]">
                {card.title}
              </h3>
              <p className="mt-3 max-w-[340px] text-[14.5px] leading-[1.6] text-[#425863]">
                {card.body}
              </p>
            </div>

            <div className="mt-6 flex items-end justify-between">
              <span className="font-mono text-[11px] font-medium text-[#0b222c]">
                VERIFIED IN LIVE PG 17 →
              </span>
              <div className="h-12 w-12 border border-[#0b222c]/15">
                <DitherCanvas
                  variant="corner"
                  fgColor={card.ditherColor}
                  bgColor="#ffffff"
                  pixelSize={3}
                />
              </div>
            </div>
          </div>
        ))}
      </div>
    </section>
  );
}
