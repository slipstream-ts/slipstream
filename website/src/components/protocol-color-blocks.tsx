"use client";

import { useEffect, useState } from "react";

const WHERE_PRESETS = [
  {
    id: "equality",
    token: "status = 'open' AND team_id = 'core'",
    router: "O(1) CONJUNCTIVE HASH ROUTER",
    complexity: "Constant-time bucket lookup regardless of active shape count",
    headers: [
      ['electric-handle', '"17489201-todos-9f2c"'],
      ['electric-offset', '"0_0"'],
      ['electric-schema', '{"id":{"type":"int8","pk_index":0},"status":{"type":"text"}}'],
      ['electric-up-to-date', '""'],
    ],
    payload: `[
  {"key": "\\"public\\".\\"issues\\"/\\"42\\"", "value": {"id": "42", "status": "open", "team_id": "core"}, "headers": {"operation": "insert", "txids": [918]}},
  {"headers": {"control": "snapshot-end", "xmin": "910", "xmax": "919", "xip_list": []}}
]`,
  },
  {
    id: "params",
    token: "priority = ANY($1) AND archived IS NOT TRUE",
    router: "3-VALUED POSTGRES AST EVALUATOR",
    complexity: "Parameterized $1 binding + 3-valued SQL NULL semantics (= ANY, @>, ILIKE, ::casts)",
    headers: [
      ['electric-handle', '"17489201-issues-p1"'],
      ['electric-offset', '"23804144_0"'],
      ['electric-params', '{"1":"{urgent,high}"}'],
      ['electric-up-to-date', '""'],
    ],
    payload: `[
  {"key": "\\"public\\".\\"issues\\"/\\"88\\"", "value": {"id": "88", "priority": "urgent", "archived": "false"}, "headers": {"operation": "update", "txids": [921]}},
  {"headers": {"control": "up-to-date", "global_last_seen_lsn": "23804144"}}
]`,
  },
  {
    id: "subquery",
    token: "project_id IN (SELECT id FROM projects WHERE org_id = $1)",
    router: "MULTI-LEVEL DNF SUBQUERY TAG GRAPH",
    complexity: "Tracks parent changes dynamically -> emits live move-in snapshots & move-out pattern events",
    headers: [
      ['electric-handle', '"17489201-subq-dnf"'],
      ['electric-offset', '"23804912_1"'],
      ['electric-up-to-date', '""'],
      ['cache-control', '"public, max-age=60, stale-while-revalidate=300"'],
    ],
    payload: `[
  {"key": "\\"public\\".\\"issues\\"/\\"109\\"", "value": {"id": "109", "project_id": "p_7"}, "headers": {"operation": "insert", "tags": ["9e107d9d372bb682"]}},
  {"headers": {"event": "move-out", "patterns": [{"pos": 0, "value": "9e107d9d372bb682"}]}}
]`,
  },
  {
    id: "partition",
    token: "created_at >= '2026-01-01' /* partitioned parent */",
    router: "BIDIRECTIONAL PARTITION REGISTRY",
    complexity: "Routes child partition WAL frames to parent shapes & auto-discovers newly attached partitions",
    headers: [
      ['electric-handle', '"17489201-events-part"'],
      ['electric-offset', '"0_0"'],
      ['electric-snapshot', '"true"'],
      ['etag', '"17489201-events-part:0_0:1"'],
    ],
    payload: `[
  {"key": "\\"public\\".\\"events\\"/\\"2026-12-07\\"/\\"9001\\"", "value": {"id": "9001", "created_at": "2026-12-07T22:50:00Z"}, "headers": {"operation": "insert", "relation": ["public", "events_2026_12"]}}
]`,
  },
] as const;

const CONFORMANCE_SUITES = [
  {
    id: "sse",
    label: "LIVE SSE & LONG-POLL",
    passed: 142,
    squares: 14,
    actor: "live_sse=true & ETag cursoring",
    invariant:
      "Emits ': keep-alive' comments strictly on idle heartbeat timers (never eagerly on stream open) and advances global_last_seen_lsn monotonically across multi-op transactions.",
  },
  {
    id: "snapshots",
    label: "SNAPSHOTS & 0_0 ALIGNMENT",
    passed: 138,
    squares: 14,
    actor: "offset=-1 & snapshot-end",
    invariant:
      "offset=-1 responses never include electric-up-to-date, and snapshot-end aligns at Math.max(0, opIdx - 1) so 0-row and 1-row snapshots both converge cleanly on 0_0.",
  },
  {
    id: "where",
    label: "WHERE AST & SUBSET POST",
    passed: 164,
    squares: 16,
    actor: "POST /v1/shape structured subsets",
    invariant:
      "Full 3-valued PostgreSQL boolean algebra (IS NOT DISTINCT FROM, LIKE/ILIKE, = ANY, array @> <@ &&, COALESCE) plus on-demand subset__ snapshots with ORDER BY / LIMIT / OFFSET.",
  },
  {
    id: "subqueries",
    label: "SUBQUERY MOVE-IN / OUT",
    passed: 135,
    squares: 13,
    actor: "Multi-level IN (SELECT ...) graphs",
    invariant:
      "Compiles DNF active_conditions with MD5 value-hashed tags/removed_tags, streaming live move-in query rows and move-out revocation patterns as parent rows change.",
  },
  {
    id: "storage",
    label: "PARTITIONS, TOAST & COMPACTION",
    passed: 120,
    squares: 12,
    actor: "Canonical keys & rawJson invalidation",
    invariant:
      'Canonical keys follow "schema"."table"/"pk1"/"pk2", unchanged TOAST columns reconstruct from old tuples, and log compaction automatically invalidates cached rawJson slices.',
  },
] as const;

export function ProtocolColorBlocks() {
  const [presetIdx, setPresetIdx] = useState(0);
  const [autoCycle, setAutoCycle] = useState(true);
  const [activeSuiteId, setActiveSuiteId] =
    useState<(typeof CONFORMANCE_SUITES)[number]["id"]>("sse");

  useEffect(() => {
    if (!autoCycle) return;
    const id = window.setInterval(() => {
      setPresetIdx((i) => (i + 1) % WHERE_PRESETS.length);
    }, 4200);
    return () => window.clearInterval(id);
  }, [autoCycle]);

  const preset = WHERE_PRESETS[presetIdx];
  const suite =
    CONFORMANCE_SUITES.find((s) => s.id === activeSuiteId) ??
    CONFORMANCE_SUITES[0];

  return (
    <div>
      {/* BLOCK 1: UNUSUAL.AI FULL-BLEED VERMILION RED INTERACTIVE WHERE CLAUSE MODULE */}
      <section
        id="protocol-lab"
        className="w-full border-t border-black/15 bg-[#eb3615] text-white"
      >
        <div className="mx-auto max-w-[1440px] border-x border-black/15 px-6 py-16 sm:px-12 sm:py-24">
          <div className="flex flex-wrap items-center justify-between gap-4">
            <div>
              <div className="font-mono text-xs tracking-[0.14em] text-white/80 uppercase">
                PROTOCOL LAB // DYNAMIC SHAPE ROUTING
              </div>
              <h2 className="mt-2 max-w-[460px] text-[24px] leading-[1.2] font-medium tracking-[-0.025em] text-white sm:text-[28px]">
                Changing one WHERE clause changes how electric-ts compiles and streams the Shape
              </h2>
            </div>

            <div className="flex flex-wrap items-center gap-1.5">
              {WHERE_PRESETS.map((p, idx) => (
                <button
                  key={p.id}
                  type="button"
                  onClick={() => {
                    setAutoCycle(false);
                    setPresetIdx(idx);
                  }}
                  className={`px-3 py-1.5 font-mono text-[11px] tracking-[0.08em] transition-colors cursor-pointer ${
                    idx === presetIdx
                      ? "bg-[#1a0502] text-white"
                      : "bg-black/15 text-white/85 hover:bg-black/30"
                  }`}
                >
                  0{idx + 1}
                </button>
              ))}
            </div>
          </div>

          {/* Unusual.ai giant editorial prompt statement with stark dark highlight box */}
          <div className="my-14 text-center sm:my-20">
            <p className="mx-auto max-w-[1080px] text-[26px] leading-[1.35] font-medium tracking-[-0.03em] text-[#1a0502] sm:text-[40px] lg:text-[46px]">
              <span>GET /v1/shape?table=issues&amp;where=</span>{" "}
              <button
                type="button"
                onClick={() => {
                  setAutoCycle(false);
                  setPresetIdx((i) => (i + 1) % WHERE_PRESETS.length);
                }}
                title="Click to cycle WHERE clause"
                className="inline-block bg-[#1a0502] px-3.5 py-1 font-mono text-[20px] font-normal tracking-[-0.02em] text-[#ff5a36] transition-transform hover:scale-[1.01] sm:text-[30px] lg:text-[36px] cursor-pointer"
              >
                {preset.token}
              </button>
            </p>
            <div className="mt-4 font-mono text-xs tracking-[0.12em] text-[#1a0502]/80 uppercase">
              COMPILER ROUTE: <strong>{preset.router}</strong> — {preset.complexity}
            </div>
          </div>

          {/* Live Wire Response Inspector (Headers + Streamed RawJson Chunk) */}
          <div className="grid grid-cols-1 border border-[#1a0502]/30 bg-[#1a0502] text-white lg:grid-cols-12">
            <div className="border-b border-white/10 p-5 lg:col-span-5 lg:border-r lg:border-b-0">
              <div className="font-mono text-[10px] tracking-[0.14em] text-[#ff7b5f] uppercase">
                HTTP/1.1 200 OK · RESPONSE HEADERS
              </div>
              <div className="mt-3 space-y-1.5 font-mono text-[12px]">
                {preset.headers.map(([k, v]) => (
                  <div key={k} className="truncate">
                    <span className="text-zinc-400">{k}: </span>
                    <span className="text-[#ffd7ce]">{v}</span>
                  </div>
                ))}
              </div>
            </div>

            <div className="p-5 lg:col-span-7">
              <div className="flex items-center justify-between font-mono text-[10px] tracking-[0.14em] text-[#ff7b5f] uppercase">
                <span>ZERO-COPY RAWJSON STREAM BODY</span>
                <span>UTF-8 SLICE · 0 JSON.PARSE</span>
              </div>
              <pre className="mt-3 whitespace-pre-wrap break-words font-mono text-[12px] leading-[1.6] text-zinc-200">
                <code>{preset.payload}</code>
              </pre>
            </div>
          </div>
        </div>
      </section>

      {/* BLOCK 2: UNUSUAL.AI FULL-BLEED DEEP VIOLET + LILAC PIXEL-MATRIX CONFORMANCE MODULE */}
      <section
        id="conformance"
        className="w-full border-t border-white/10 bg-[#240d4a] text-white"
      >
        <div className="mx-auto max-w-[1440px] border-x border-white/10 px-6 py-16 sm:px-12 sm:py-24">
          <div className="flex flex-wrap items-start justify-between gap-6">
            <div>
              <div className="font-mono text-xs tracking-[0.14em] text-[#dab8ff] uppercase">
                UPSTREAM PROTOCOL VERIFICATION // VITEST SUITE
              </div>
              <h2 className="mt-2 max-w-[440px] text-[24px] leading-[1.2] font-medium tracking-[-0.025em] text-white sm:text-[28px]">
                Every subtle quirk of @electric-sql/client is tested against a live server
              </h2>
            </div>

            <div className="border border-[#dab8ff]/35 bg-white/[0.04] px-4 py-2.5 font-mono text-xs text-[#dab8ff]">
              npm run test:upstream → <strong>20/20 FILES · 699/699 PASSING</strong>
            </div>
          </div>

          {/* Unusual.ai Lilac Highlight Headline + Square Pixel-Matrix Chart */}
          <div className="mx-auto mt-14 max-w-[980px]">
            <div className="text-[28px] leading-[1.25] font-medium tracking-[-0.03em] text-[#dab8ff] sm:text-[40px]">
              <span>Running unmodified client tests for</span>{" "}
              <span className="inline-block bg-[#dab8ff] px-3 py-0.5 text-[#240d4a]">
                {suite.actor}
              </span>
              <div className="mt-1 text-white">
                How many protocol assertions pass?
              </div>
            </div>

            {/* Interactive Square Pixel-Matrix Rows (Exact Unusual.ai Purple Card Aesthetic) */}
            <div className="mt-10 space-y-3">
              {CONFORMANCE_SUITES.map((row) => {
                const active = row.id === suite.id;
                return (
                  <button
                    key={row.id}
                    type="button"
                    onClick={() => setActiveSuiteId(row.id)}
                    onMouseEnter={() => setActiveSuiteId(row.id)}
                    className={`grid w-full grid-cols-1 items-center gap-3 border px-4 py-3 text-left transition-colors sm:grid-cols-12 cursor-pointer ${
                      active
                        ? "border-[#dab8ff] bg-[#dab8ff]/12"
                        : "border-white/10 bg-white/[0.02] hover:border-white/30"
                    }`}
                  >
                    <div className="font-mono text-[11px] tracking-[0.12em] text-[#dab8ff] sm:col-span-4">
                      {row.label}
                    </div>

                    <div className="flex flex-wrap items-center gap-1.5 sm:col-span-6">
                      {Array.from({ length: 16 }).map((_, idx) => {
                        const filled = idx < row.squares;
                        return (
                          <span
                            key={idx}
                            className={`inline-block h-4 w-4 border ${
                              filled
                                ? active
                                  ? "border-[#dab8ff] bg-[#dab8ff]"
                                  : "border-[#dab8ff]/70 bg-[#dab8ff]/75"
                                : "border-[#dab8ff]/30 bg-transparent"
                            }`}
                          />
                        );
                      })}
                    </div>

                    <div className="font-mono text-xs font-semibold text-white sm:col-span-2 sm:text-right">
                      {row.passed} / {row.passed} PASS
                    </div>
                  </button>
                );
              })}
            </div>

            {/* Selected Suite Non-Obvious Protocol Invariant Callout */}
            <div className="mt-6 border border-[#dab8ff]/40 bg-[#170733] p-5">
              <div className="font-mono text-[10px] tracking-[0.14em] text-[#dab8ff] uppercase">
                INVARIANT PRESERVED // {suite.label}
              </div>
              <p className="mt-2 font-mono text-[13px] leading-[1.6] text-white/90">
                {suite.invariant}
              </p>
            </div>
          </div>
        </div>
      </section>
    </div>
  );
}
