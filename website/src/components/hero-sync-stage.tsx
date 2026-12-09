"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { DitherCanvas } from "./dither-canvas";

interface SyncedTodo {
  id: string;
  title: string;
  done: boolean;
  txid: number;
  optimistic?: boolean;
}

type FlowPhase = "idle" | "write_up" | "wal_ingest" | "fanout_down";

const INITIAL_TODOS: SyncedTodo[] = [
  { id: "101", title: "Negotiate wire SSLRequest", done: true, txid: 908 },
  { id: "102", title: "Stream pgoutput CopyBoth", done: true, txid: 911 },
  { id: "103", title: "Persist shapes.sqlite offset", done: false, txid: 914 },
];

const SAMPLE_MUTATIONS = [
  "Zero-copy readChunkRaw() slice",
  "Evaluate IN (SELECT ...) tags",
  "PortalSuspended 2k snapshot",
  "Isolate per-shape 409 boundary",
  "Advance global_last_seen_lsn",
  "Upgrade REPLICA IDENTITY FULL",
];

const CLI_MODES = [
  {
    id: "npx",
    label: "NPX",
    cmd: 'DATABASE_URL="postgres://localhost:5432/app" ELECTRIC_INSECURE=true npx electric-ts',
  },
  {
    id: "node24",
    label: "NODE 24",
    cmd: 'DATABASE_URL="postgres://localhost:5432/app" node src/cli.ts',
  },
  {
    id: "bun",
    label: "BUN",
    cmd: 'DATABASE_URL="postgres://localhost:5432/app" bun src/cli.ts',
  },
] as const;

export function HeroSyncStage() {
  const [todos, setTodos] = useState<SyncedTodo[]>(INITIAL_TODOS);
  const [phase, setPhase] = useState<FlowPhase>("idle");
  const [xid, setXid] = useState(914);
  const [lsnOffset, setLsnOffset] = useState(0x16b3840);
  const [shapeOffset, setShapeOffset] = useState("23803968_0");
  const [lastOp, setLastOp] = useState<"insert" | "update">("insert");
  const [lastKey, setLastKey] = useState('"public"."todos"/"103"');
  const [lastTitle, setLastTitle] = useState("Persist shapes.sqlite offset");
  const [autoFlow, setAutoFlow] = useState(true);
  const [cliMode, setCliMode] = useState<(typeof CLI_MODES)[number]["id"]>("npx");
  const [copied, setCopied] = useState(false);

  const mutationIdxRef = useRef(0);
  const timersRef = useRef<number[]>([]);

  const clearTimers = () => {
    for (const id of timersRef.current) {
      window.clearTimeout(id);
    }
    timersRef.current = [];
  };

  const triggerSyncCycle = useCallback(
    (action?: { type: "toggle"; id: string } | { type: "insert" }) => {
      clearTimers();

      const nextXid = xid + 1;
      const nextLsn = lsnOffset + 0x2c0;
      const nextOffsetStr = `${nextLsn}_0`;

      let targetId = "104";
      let targetTitle = "";
      let op: "insert" | "update" = "insert";

      if (action?.type === "toggle") {
        op = "update";
        targetId = action.id;
        setTodos((prev) =>
          prev.map((row) => {
            if (row.id !== action.id) return row;
            targetTitle = row.title;
            return { ...row, done: !row.done, optimistic: true };
          })
        );
      } else {
        op = "insert";
        const nextNum = 104 + (mutationIdxRef.current % 89);
        targetId = String(nextNum);
        targetTitle =
          SAMPLE_MUTATIONS[mutationIdxRef.current % SAMPLE_MUTATIONS.length];
        mutationIdxRef.current += 1;

        setTodos((prev) => {
          const next: SyncedTodo = {
            id: targetId,
            title: targetTitle,
            done: false,
            txid: nextXid,
            optimistic: true,
          };
          return [next, ...prev.slice(0, 2)];
        });
      }

      // Phase 1: User client writes UP to Postgres via app mutation endpoint
      setPhase("write_up");
      setLastOp(op);
      setLastKey(`"public"."todos"/"${targetId}"`);
      if (targetTitle) setLastTitle(targetTitle);

      // Phase 2: Postgres commits XID to WAL -> streams pgoutput to electric-ts
      const t1 = window.setTimeout(() => {
        setPhase("wal_ingest");
        setXid(nextXid);
        setLsnOffset(nextLsn);
      }, 520);

      // Phase 3: electric-ts routes shape, writes rawJson to node:sqlite, fans DOWN via SSE
      const t2 = window.setTimeout(() => {
        setPhase("fanout_down");
        setShapeOffset(nextOffsetStr);
        setTodos((prev) =>
          prev.map((row) =>
            row.optimistic ? { ...row, txid: nextXid, optimistic: false } : row
          )
        );
      }, 1080);

      // Settle back to steady heartbeat
      const t3 = window.setTimeout(() => {
        setPhase("idle");
      }, 1850);

      timersRef.current.push(t1, t2, t3);
    },
    [xid, lsnOffset]
  );

  useEffect(() => {
    if (!autoFlow) return;
    const interval = window.setInterval(() => {
      triggerSyncCycle({ type: "insert" });
    }, 4400);
    return () => window.clearInterval(interval);
  }, [autoFlow, triggerSyncCycle]);

  useEffect(() => () => clearTimers(), []);

  const activeCli = CLI_MODES.find((m) => m.id === cliMode) ?? CLI_MODES[0];
  const formattedLsn = `0/${lsnOffset.toString(16).toUpperCase()}`;
  const pulseBoost = phase === "idle" ? 0 : phase === "wal_ingest" ? 0.55 : 0.3;

  const copyCommand = () => {
    navigator.clipboard?.writeText(activeCli.cmd);
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  return (
    <section
      id="sync-flow"
      className="prime-crosshair-grid relative w-full border-b border-white/15 text-white"
    >
      {/* Subtle coordinate ruler along top edge */}
      <div className="mx-auto flex max-w-[1440px] items-center justify-between border-x border-b border-white/10 px-5 py-2 font-mono text-[10px] tracking-[0.16em] text-zinc-500 uppercase">
        <span>STAGE [00, 01] · BIDIRECTIONAL LOCAL-FIRST DATA LOOP</span>
        <div className="flex items-center gap-4">
          <span className="hidden sm:inline">
            SLOT: <strong className="text-zinc-300">electric_ts_slot_default</strong>
          </span>
          <span>
            LSN: <strong className="text-[#c4f86b]">{formattedLsn}</strong>
          </span>
        </div>
      </div>

      <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-white/10 lg:grid-cols-12">
        {/* LEFT HERO COLUMN (Prime Intellect typography + stark actions + CLI bar) */}
        <div className="flex flex-col justify-between border-b border-white/15 p-7 sm:p-10 lg:col-span-5 lg:border-r lg:border-b-0 xl:p-12">
          <div>
            {/* Directional cycle kicker */}
            <div className="mb-6 flex flex-wrap items-center gap-2 font-mono text-[11px] tracking-[0.14em] text-zinc-400 uppercase">
              <span
                className={
                  phase === "write_up" ? "text-[#c4f86b] font-semibold" : ""
                }
              >
                WRITE UP ↑
              </span>
              <span className="text-zinc-600">→</span>
              <span
                className={
                  phase === "wal_ingest" ? "text-white font-semibold" : ""
                }
              >
                PG LOGICAL WAL
              </span>
              <span className="text-zinc-600">→</span>
              <span
                className={
                  phase === "fanout_down" ? "text-[#5ea0ff] font-semibold" : ""
                }
              >
                SHAPE STREAM ↓
              </span>
            </div>

            <h1 className="text-[44px] leading-[0.98] font-medium tracking-[-0.04em] text-white sm:text-[58px] xl:text-[66px]">
              Own Your
              <br />
              Sync Engine.
            </h1>

            <p className="mt-6 max-w-[440px] text-[16px] leading-[1.55] text-zinc-400 sm:text-[17px]">
              Zero-dependency TypeScript &amp; Node 24 re-implementation of{" "}
              <span className="text-zinc-200">ElectricSQL v1</span>. Stream
              PostgreSQL logical replication down to every user—and loop
              optimistic writes back up—on one{" "}
              <span className="text-white font-medium">$1.50/mo</span> process.
            </p>

            {/* Flush sharp CTA row */}
            <div className="mt-8 flex flex-wrap items-stretch gap-0">
              <button
                type="button"
                onClick={() => triggerSyncCycle({ type: "insert" })}
                className="flex h-12 items-center gap-2.5 border border-white bg-white px-6 font-mono text-xs font-semibold tracking-[0.1em] text-[#040507] transition-colors hover:bg-[#1f69eb] hover:border-[#1f69eb] hover:text-white cursor-pointer"
              >
                <span>MUTATE &amp; TRACE LOOP</span>
                <span aria-hidden="true">↑↓</span>
              </button>

              <a
                href="https://electric-ts-demo.vercel.app"
                target="_blank"
                rel="noreferrer"
                className="flex h-12 items-center gap-2 border border-l-0 border-white/25 bg-white/[0.03] px-5 font-mono text-xs tracking-[0.1em] text-[#c4f86b] transition-colors hover:bg-white/[0.09]"
              >
                <span>TRY LIVE DEMO</span>
                <span aria-hidden="true">↗</span>
              </a>

              <a
                href="#architecture"
                className="flex h-12 items-center gap-2 border border-l-0 border-white/25 bg-white/[0.03] px-5 font-mono text-xs tracking-[0.1em] text-zinc-200 transition-colors hover:bg-white/[0.09]"
              >
                <span>ARCHITECTURE</span>
                <span aria-hidden="true">&gt;</span>
              </a>
            </div>

            {/* Key hard numbers strip */}
            <div className="mt-10 grid grid-cols-3 border border-white/15 bg-[#080b10]">
              <div className="border-r border-white/15 p-3.5">
                <div className="font-mono text-[10px] tracking-[0.12em] text-zinc-500 uppercase">
                  RUNTIME DEPS
                </div>
                <div className="mt-1 font-mono text-xl font-semibold text-white">
                  0
                </div>
              </div>
              <div className="border-r border-white/15 p-3.5">
                <div className="font-mono text-[10px] tracking-[0.12em] text-zinc-500 uppercase">
                  CLIENT SUITE
                </div>
                <div className="mt-1 font-mono text-xl font-semibold text-[#c4f86b]">
                  699/699
                </div>
              </div>
              <div className="p-3.5">
                <div className="font-mono text-[10px] tracking-[0.12em] text-zinc-500 uppercase">
                  IDLE FOOTPRINT
                </div>
                <div className="mt-1 font-mono text-xl font-semibold text-white">
                  ~32 MB
                </div>
              </div>
            </div>
          </div>

          {/* Bottom-left Prime Intellect style interactive CLI prompt */}
          <div className="mt-10 border border-white/15 bg-[#07090d]">
            <div className="flex items-center justify-between border-b border-white/10 px-3 py-1.5">
              <div className="flex items-center gap-1">
                {CLI_MODES.map((m) => (
                  <button
                    key={m.id}
                    type="button"
                    onClick={() => setCliMode(m.id)}
                    className={`px-2 py-0.5 font-mono text-[10px] tracking-[0.1em] transition-colors cursor-pointer ${
                      cliMode === m.id
                        ? "bg-[#1f69eb] text-white"
                        : "text-zinc-400 hover:text-white"
                    }`}
                  >
                    {m.label}
                  </button>
                ))}
              </div>
              <button
                type="button"
                onClick={copyCommand}
                className="font-mono text-[10px] tracking-[0.1em] text-zinc-400 hover:text-white cursor-pointer"
              >
                {copied ? "[COPIED ✓]" : "[COPY]"}
              </button>
            </div>
            <div className="overflow-x-auto px-3.5 py-3 font-mono text-[12px] leading-relaxed text-zinc-200">
              <span className="mr-2 text-zinc-500 select-none">$</span>
              <span>{activeCli.cmd}</span>
              <span className="animate-cursor-blink ml-1 inline-block h-3.5 w-2 translate-y-0.5 bg-white" />
            </div>
          </div>
        </div>

        {/* RIGHT HERO STAGE: Prime Intellect Orbital Engine + Bidirectional Up/Down User Flowchart */}
        <div className="relative flex flex-col justify-between p-5 sm:p-8 lg:col-span-7">
          {/* Diagram interactive toolbar */}
          <div className="mb-4 flex flex-wrap items-center justify-between gap-3 border border-white/15 bg-[#080a0f]/90 px-3.5 py-2">
            <div className="flex items-center gap-3 font-mono text-[11px]">
              <span className="flex items-center gap-1.5 text-[#c4f86b]">
                <span className="inline-block h-2 w-2 bg-[#c4f86b]" />
                <span>UP ↑ MUTATION</span>
              </span>
              <span className="text-zinc-600">/</span>
              <span className="flex items-center gap-1.5 text-[#5ea0ff]">
                <span className="inline-block h-2 w-2 bg-[#1f69eb]" />
                <span>DOWN ↓ /v1/shape</span>
              </span>
            </div>

            <div className="flex items-center gap-2">
              <button
                type="button"
                onClick={() => triggerSyncCycle({ type: "insert" })}
                className="border border-[#c4f86b]/50 bg-[#c4f86b]/10 px-2.5 py-1 font-mono text-[10px] tracking-[0.1em] text-[#c4f86b] hover:bg-[#c4f86b] hover:text-black transition-colors cursor-pointer"
              >
                + WRITE ROW UP ↑
              </button>
              <button
                type="button"
                onClick={() => setAutoFlow((v) => !v)}
                className="border border-white/15 bg-white/[0.04] px-2.5 py-1 font-mono text-[10px] tracking-[0.1em] text-zinc-300 hover:bg-white/10 cursor-pointer"
              >
                {autoFlow ? "AUTO: LIVE" : "AUTO: PAUSED"}
              </button>
            </div>
          </div>

          {/* DESKTOP COORDINATE STAGE (Exact SVG leader lines + Prime Intellect corner anchor squares) */}
          <div className="relative hidden h-[600px] w-full select-none md:block">
            {/* SVG Connector & Orbital Layer (1000 x 600 coordinate space) */}
            <svg
              viewBox="0 0 1000 600"
              preserveAspectRatio="none"
              className="pointer-events-none absolute inset-0 h-full w-full"
              aria-hidden="true"
            >
              {/* 1. UPSTREAM WRITE PATH: User A (x=220, y=264) -> UP -> Postgres Primary (x=220, y=156) */}
              <line
                x1="195"
                y1="264"
                x2="195"
                y2="156"
                stroke={
                  phase === "write_up"
                    ? "#c4f86b"
                    : "rgba(196, 248, 107, 0.28)"
                }
                strokeWidth={phase === "write_up" ? "2.2" : "1.2"}
                strokeDasharray="5 5"
                className="animate-dash-flow"
              />
              {/* Arrowhead pointing UP into Postgres */}
              <polygon
                points="195,158 190,168 200,168"
                fill={phase === "write_up" ? "#c4f86b" : "rgba(196,248,107,0.6)"}
              />

              {/* 2. WAL REPLICATION LINE: Postgres Primary bottom-right (430, 140) -> Orbital Ring left-top (625, 225) */}
              <line
                x1="430"
                y1="140"
                x2="635"
                y2="232"
                stroke={
                  phase === "wal_ingest"
                    ? "#ffffff"
                    : "rgba(255, 255, 255, 0.24)"
                }
                strokeWidth={phase === "wal_ingest" ? "2.2" : "1.1"}
              />
              {phase === "wal_ingest" ? (
                <circle r="5" fill="#ffffff">
                  <animateMotion
                    dur="0.48s"
                    repeatCount="1"
                    path="M430,140 L635,232"
                  />
                </circle>
              ) : null}

              {/* 3. SQLITE / SNAPSHOT WORKER LINE: Top-right node (640, 144) <-> Orbital Ring top (755, 185) */}
              <line
                x1="670"
                y1="144"
                x2="745"
                y2="188"
                stroke={
                  phase === "wal_ingest" || phase === "fanout_down"
                    ? "#5ea0ff"
                    : "rgba(255, 255, 255, 0.22)"
                }
                strokeWidth="1.2"
                strokeDasharray="3 3"
              />

              {/* 4. DOWNSTREAM SHAPE STREAM TO USER A: Orbital Ring left (612, 315) -> User A right-top (450, 315) */}
              <line
                x1="612"
                y1="318"
                x2="450"
                y2="318"
                stroke={
                  phase === "fanout_down"
                    ? "#1f69eb"
                    : "rgba(31, 105, 235, 0.38)"
                }
                strokeWidth={phase === "fanout_down" ? "2.4" : "1.2"}
                strokeDasharray="6 4"
                className="animate-dash-flow"
              />
              <polygon
                points="452,318 462,313 462,323"
                fill={phase === "fanout_down" ? "#5ea0ff" : "rgba(31,105,235,0.7)"}
              />
              {phase === "fanout_down" ? (
                <circle r="5" fill="#5ea0ff">
                  <animateMotion
                    dur="0.52s"
                    repeatCount="1"
                    path="M612,318 L450,318"
                  />
                </circle>
              ) : null}

              {/* 5. DOWNSTREAM SHAPE STREAM TO USER B: Orbital Ring bottom-left (655, 412) -> User B top-right (520, 462) */}
              <line
                x1="655"
                y1="412"
                x2="520"
                y2="462"
                stroke={
                  phase === "fanout_down"
                    ? "#1f69eb"
                    : "rgba(31, 105, 235, 0.38)"
                }
                strokeWidth={phase === "fanout_down" ? "2.4" : "1.2"}
                strokeDasharray="6 4"
                className="animate-dash-flow"
              />
              <polygon
                points="522,461 533,462 529,453"
                fill={phase === "fanout_down" ? "#5ea0ff" : "rgba(31,105,235,0.7)"}
              />
              {phase === "fanout_down" ? (
                <circle r="5" fill="#5ea0ff">
                  <animateMotion
                    dur="0.52s"
                    repeatCount="1"
                    path="M655,412 L520,462"
                  />
                </circle>
              ) : null}

              {/* Traveling UP packet animation when User writes */}
              {phase === "write_up" ? (
                <circle r="5" fill="#c4f86b">
                  <animateMotion
                    dur="0.48s"
                    repeatCount="1"
                    path="M195,264 L195,156"
                  />
                </circle>
              ) : null}
            </svg>

            {/* CARD 01: POSTGRES 17 PRIMARY (TOP-LEFT: left 2%, top 2%, width 41%, height 24%) */}
            <div className="absolute top-[12px] left-[2%] h-[144px] w-[41%] border border-white/20 bg-[#090d14]/95 p-3.5 shadow-2xl">
              {/* Prime Intellect 5x5 crisp white corner anchor square */}
              <span className="absolute -right-[3px] -bottom-[3px] h-1.5 w-1.5 bg-white" />
              <span className="absolute -bottom-[3px] left-[41%] h-1.5 w-1.5 bg-[#c4f86b]" />

              <div className="flex items-center justify-between border-b border-white/10 pb-2">
                <span className="font-mono text-[10px] font-semibold tracking-[0.12em] text-white uppercase">
                  01 · POSTGRES 17 PRIMARY
                </span>
                <span className="border border-emerald-400/30 bg-emerald-400/10 px-1.5 py-0.5 font-mono text-[9px] text-emerald-300">
                  wal_level=logical · TLS
                </span>
              </div>

              <div className="mt-2.5 space-y-1.5 font-mono text-[11px]">
                <div className="flex items-center justify-between text-zinc-400">
                  <span>ACTIVE XID / LSN</span>
                  <span className="text-white">
                    txid {xid} · <span className="text-[#c4f86b]">{formattedLsn}</span>
                  </span>
                </div>
                <div className="truncate bg-white/[0.04] px-2 py-1 text-[10px] text-zinc-300">
                  {phase === "write_up" ? (
                    <span className="text-[#c4f86b]">
                      ↑ RECV SQL: {lastOp.toUpperCase()} {lastKey}
                    </span>
                  ) : (
                    <span>
                      pgoutput: Begin({xid}) → {lastOp.toUpperCase()} → Commit
                    </span>
                  )}
                </div>
                <div className="flex items-center justify-between text-[10px] text-zinc-500">
                  <span>REPLICA IDENTITY FULL</span>
                  <span className="text-zinc-300">CopyBoth TCP/v3 ↘</span>
                </div>
              </div>
            </div>

            {/* INLINE DIRECTIONAL LABEL BETWEEN USER A AND POSTGRES */}
            <div className="pointer-events-none absolute top-[186px] left-[4%] flex items-center gap-2 font-mono text-[10px] tracking-[0.1em]">
              <span
                className={`border px-2 py-0.5 transition-colors ${
                  phase === "write_up"
                    ? "border-[#c4f86b] bg-[#c4f86b] text-black font-semibold"
                    : "border-[#c4f86b]/30 bg-[#070a0e] text-[#c4f86b]"
                }`}
              >
                ↑ WRITE UP: POST /api/mutations
              </span>
            </div>

            {/* CARD 02: NODE:SQLITE + WORKER SNAPSHOT POOL (TOP-RIGHT: left 51%, top 12px, width 46%) */}
            <div className="absolute top-[12px] left-[51%] h-[132px] w-[46%] border border-white/20 bg-[#090d14]/95 p-3.5">
              <span className="absolute -bottom-[3px] left-[32%] h-1.5 w-1.5 bg-white" />
              <div className="flex items-center justify-between border-b border-white/10 pb-2">
                <span className="font-mono text-[10px] font-semibold tracking-[0.12em] text-white uppercase">
                  02 · NODE:SQLITE + WORKER POOL
                </span>
                <span className="bg-[#1f69eb]/25 px-1.5 py-0.5 font-mono text-[9px] text-[#7fb2ff]">
                  ZERO-COPY
                </span>
              </div>
              <div className="mt-2 grid grid-cols-2 gap-2 font-mono text-[10px]">
                <div className="border border-white/10 bg-white/[0.02] p-2">
                  <div className="text-zinc-500">DISK PERSISTENCE</div>
                  <div className="mt-0.5 text-zinc-200">/data/shapes.sqlite</div>
                  <div className="mt-0.5 text-[9px] text-emerald-400">
                    0 refetch on deploy
                  </div>
                </div>
                <div className="border border-white/10 bg-white/[0.02] p-2">
                  <div className="text-zinc-500">PORTAL SNAPSHOTS</div>
                  <div className="mt-0.5 text-zinc-200">2,000 rows / batch</div>
                  <div className="mt-0.5 text-[9px] text-[#7fb2ff]">
                    worker_threads IPC
                  </div>
                </div>
              </div>
            </div>

            {/* ORBITAL ENGINE RING (Prime Intellect "MODEL FACTORY" circular loop on right side) */}
            <div className="absolute top-[178px] right-[2%] flex h-[270px] w-[38%] items-center justify-center">
              {/* Circular Bayer Dither Shader inside the core */}
              <div className="relative flex h-[232px] w-[232px] items-center justify-center">
                <div className="absolute inset-[34px] overflow-hidden rounded-full opacity-80">
                  <DitherCanvas
                    variant="orbital"
                    fgColor="#1f69eb"
                    bgColor="#040507"
                    pixelSize={3}
                    speed={1.25}
                    pulseBoost={pulseBoost}
                  />
                </div>

                {/* Crisp geometric SVG orbital ring with directional arrows */}
                <svg
                  viewBox="0 0 240 240"
                  className="absolute inset-0 h-full w-full"
                  aria-hidden="true"
                >
                  <circle
                    cx="120"
                    cy="120"
                    r="104"
                    fill="none"
                    stroke="rgba(255,255,255,0.16)"
                    strokeWidth="1"
                  />
                  <circle
                    cx="120"
                    cy="120"
                    r="104"
                    fill="none"
                    stroke={phase !== "idle" ? "#1f69eb" : "rgba(255,255,255,0.45)"}
                    strokeWidth={phase !== "idle" ? "2" : "1.2"}
                    strokeDasharray="155 48"
                    className="animate-dash-flow-reverse"
                  />
                  {/* Right chevron on ring (exact Prime Intellect detail) */}
                  <polyline
                    points="219,115 224,122 229,115"
                    fill="none"
                    stroke="#ffffff"
                    strokeWidth="1.6"
                  />
                  {/* Bottom-left chevron on ring */}
                  <polyline
                    points="45,188 38,186 40,193"
                    fill="none"
                    stroke="#5ea0ff"
                    strokeWidth="1.6"
                  />
                </svg>

                {/* Perimeter labels */}
                <span className="absolute -top-2 bg-[#040507] px-2 font-mono text-[9px] tracking-[0.14em] text-zinc-400 uppercase">
                  PGOUTPUT WAL
                </span>
                <span className="absolute -bottom-2 right-3 bg-[#040507] px-1.5 font-mono text-[9px] tracking-[0.14em] text-zinc-400 uppercase">
                  WHERE AST
                </span>
                <span className="absolute -bottom-2 left-3 bg-[#040507] px-1.5 font-mono text-[9px] tracking-[0.14em] text-[#7fb2ff] uppercase">
                  LIVE SSE ↓
                </span>

                {/* Center core readout */}
                <div className="relative z-10 border border-white/20 bg-[#05070b]/90 px-3.5 py-2.5 text-center backdrop-blur-xs">
                  <div className="font-mono text-[10px] font-semibold tracking-[0.16em] text-white">
                    ELECTRIC-TS
                  </div>
                  <div className="mt-0.5 font-mono text-[9px] text-[#7fb2ff]">
                    NODE 24 · 0 DEPS
                  </div>
                </div>
              </div>
            </div>

            {/* CARD 03: USER A — INTERACTIVE LOCAL-FIRST CLIENT (WRITE UP ↑ & SYNC DOWN ↓) */}
            <div className="absolute top-[264px] left-[2%] w-[43%] border border-white/25 bg-[#090d14]/95 p-3.5 shadow-2xl">
              <span className="absolute -top-[3px] left-[41%] h-1.5 w-1.5 bg-[#c4f86b]" />
              <span className="absolute top-[52px] -right-[3px] h-1.5 w-1.5 bg-[#5ea0ff]" />

              <div className="flex items-center justify-between border-b border-white/10 pb-2">
                <div>
                  <span className="font-mono text-[10px] font-semibold tracking-[0.12em] text-white uppercase">
                    03 · USER A (WEB / TANSTACK DB)
                  </span>
                </div>
                <button
                  type="button"
                  onClick={() => triggerSyncCycle({ type: "insert" })}
                  className="bg-[#c4f86b] px-2 py-0.5 font-mono text-[9px] font-semibold tracking-[0.08em] text-black hover:bg-white transition-colors cursor-pointer"
                >
                  + WRITE ↑
                </button>
              </div>

              <div className="mt-2 space-y-1">
                {todos.map((item) => (
                  <button
                    key={item.id}
                    type="button"
                    onClick={() =>
                      triggerSyncCycle({ type: "toggle", id: item.id })
                    }
                    className="flex w-full items-center justify-between border border-white/10 bg-white/[0.02] px-2 py-1 text-left font-mono text-[10px] transition-colors hover:border-white/30 hover:bg-white/[0.05] cursor-pointer"
                  >
                    <span className="flex items-center gap-2 truncate">
                      <span
                        className={`inline-block h-2.5 w-2.5 shrink-0 border ${
                          item.done
                            ? "border-[#1f69eb] bg-[#1f69eb]"
                            : "border-zinc-500"
                        }`}
                      />
                      <span
                        className={`truncate ${
                          item.done ? "text-zinc-500 line-through" : "text-zinc-200"
                        }`}
                      >
                        {item.title}
                      </span>
                    </span>
                    <span
                      className={`ml-2 shrink-0 px-1 text-[9px] ${
                        item.optimistic
                          ? "bg-[#c4f86b]/20 text-[#c4f86b]"
                          : "text-zinc-500"
                      }`}
                    >
                      {item.optimistic ? "↑ pending" : `tx:${item.txid}`}
                    </span>
                  </button>
                ))}
              </div>

              <div className="mt-2 flex items-center justify-between font-mono text-[9px] text-zinc-500">
                <span>CLICK ANY ROW TO MUTATE UP ↑</span>
                <span className="text-[#7fb2ff]">← /v1/shape SYNC ↓</span>
              </div>
            </div>

            {/* CARD 04: USER B — SUBSCRIBED EDGE / MOBILE CLIENT RECEIVING LIVE SSE STREAM DOWN ↓ */}
            <div className="absolute bottom-[10px] left-[10%] w-[54%] border border-white/20 bg-[#080b11]/95 p-3.5">
              <span className="absolute -top-[3px] right-[18%] h-1.5 w-1.5 bg-[#5ea0ff]" />
              <div className="flex items-center justify-between border-b border-white/10 pb-1.5">
                <span className="font-mono text-[10px] font-semibold tracking-[0.12em] text-white uppercase">
                  04 · USER B · SUBSCRIBED CLIENTS (DOWN ↓)
                </span>
                <span className="font-mono text-[9px] text-[#7fb2ff]">
                  GET /v1/shape?offset={shapeOffset}&amp;live_sse=true
                </span>
              </div>

              <div className="mt-2 overflow-x-auto bg-black/60 p-2 font-mono text-[10px] leading-relaxed text-zinc-300">
                <div className="truncate text-[#7fb2ff]">
                  {`data: [{"key":${JSON.stringify(lastKey)},"headers":{"operation":"${lastOp}","txids":[${xid}]},"value":{"title":${JSON.stringify(lastTitle)}}}]`}
                </div>
                <div className="truncate text-emerald-400">
                  {`data: [{"headers":{"control":"up-to-date","global_last_seen_lsn":"${lsnOffset}"}}]`}
                </div>
              </div>
            </div>
          </div>

          {/* MOBILE / TABLET STACKED BIDIRECTIONAL FLOWCHART (< md) */}
          <div className="space-y-3 md:hidden">
            <div className="border border-white/20 bg-[#090d14] p-4">
              <div className="flex items-center justify-between font-mono text-[10px] text-[#c4f86b]">
                <span>01 · USER CLIENT (OPTIMISTIC WRITE UP ↑)</span>
                <button
                  type="button"
                  onClick={() => triggerSyncCycle({ type: "insert" })}
                  className="bg-[#c4f86b] px-2 py-0.5 font-semibold text-black"
                >
                  + MUTATE ↑
                </button>
              </div>
              <div className="mt-2 space-y-1">
                {todos.map((t) => (
                  <div
                    key={t.id}
                    className="flex justify-between border border-white/10 px-2 py-1 font-mono text-[11px]"
                  >
                    <span className="truncate text-zinc-200">{t.title}</span>
                    <span className="text-zinc-400">
                      {t.optimistic ? "↑ writing" : `tx:${t.txid}`}
                    </span>
                  </div>
                ))}
              </div>
            </div>

            <div className="flex items-center justify-center gap-3 font-mono text-[10px] text-zinc-400">
              <span className="text-[#c4f86b]">↑ POST /api/mutations</span>
              <span>·</span>
              <span className="text-[#5ea0ff]">↓ /v1/shape?live_sse=true</span>
            </div>

            <div className="border border-[#1f69eb] bg-[#090d14] p-4">
              <div className="font-mono text-[10px] font-semibold text-white">
                02 · POSTGRES 17 WAL → ELECTRIC-TS (NODE 24 + NODE:SQLITE)
              </div>
              <div className="mt-1 font-mono text-[11px] text-zinc-400">
                txid {xid} · LSN {formattedLsn} · offset {shapeOffset}
              </div>
            </div>
          </div>

          {/* Bottom diagram caption strip */}
          <div className="mt-3 flex flex-wrap items-center justify-between gap-2 border-t border-white/10 pt-3 font-mono text-[10px] tracking-[0.08em] text-zinc-500">
            <span>
              WRITE PATH: CLIENT → APP API → POSTGRES (COMMIT XID {xid})
            </span>
            <span>
              READ PATH: PGOUTPUT WAL → ELECTRIC-TS → ALL SUBSCRIBERS (&lt;4ms)
            </span>
          </div>
        </div>
      </div>
    </section>
  );
}
