const CAPABILITIES = [
  {
    code: "01",
    title: "Live SQL Filtering & Subqueries",
    body: "Filter synced tables with parameterized WHERE clauses, arrays, JSONB, and nested IN (SELECT ...) subqueries—rows move in and out live as parent records change.",
  },
  {
    code: "02",
    title: "Built-In Auth & Row Policies",
    body: "Verify Clerk, JWT, or Better Auth tokens inside electric.auth.ts with fail-closed per-table row filters and column ceilings. No extra API proxy required.",
  },
  {
    code: "03",
    title: "Zero-Refetch Deploys",
    body: "Built-in node:sqlite persists shape handles, schemas, and WAL offsets on disk so restarts and deploys resume cleanly without forcing clients to re-download.",
  },
  {
    code: "04",
    title: "Native HTTP/2 & Cloud TLS",
    body: "Connects directly to Neon, Supabase, RDS, or self-hosted Postgres over raw TCP/TLS and multiplexes hundreds of live SSE streams over native HTTP/2.",
  },
  {
    code: "05",
    title: "Non-Blocking Snapshots",
    body: "Streams large initial table snapshots in bounded 2,000-row batches on worker threads so heavy first-time loads never stall live WAL updates or heartbeats.",
  },
  {
    code: "06",
    title: "Single-Process Isolation",
    body: "Runs as one tiny Node 24+ or Bun process with zero external npm dependencies. Per-shape fault boundaries keep replication up even if one shape resets.",
  },
] as const;

export function Capabilities() {
  return (
    <section
      id="capabilities"
      className="w-full border-b border-[#0b222c]/15 bg-[#f7f8fa] text-[#0b222c]"
    >
      <div className="mx-auto max-w-[1440px] border-x border-[#0b222c]/15">
        <div className="border-b border-[#0b222c]/15 bg-white px-7 py-14 sm:px-12 sm:py-16">
          <div className="inline-flex items-center gap-2 border border-[#0b222c]/20 bg-[#f4f6f9] px-2.5 py-1 font-mono text-[11px] tracking-[0.12em] text-[#0b222c] uppercase">
            <span className="h-2 w-2 bg-[#1f69eb]" />
            <span>WHAT IT DOES</span>
          </div>

          <h2 className="mt-5 max-w-[680px] text-[34px] leading-[1.06] font-medium tracking-[-0.035em] text-[#0b222c] sm:text-[46px]">
            Everything you need for real-time Postgres sync, in one process.
          </h2>
        </div>

        <div className="grid grid-cols-1 gap-px bg-[#0b222c]/15 md:grid-cols-2 lg:grid-cols-3">
          {CAPABILITIES.map((cap) => (
            <div
              key={cap.code}
              className="flex flex-col justify-between bg-white p-8"
            >
              <div>
                <div className="font-mono text-[11px] tracking-[0.14em] text-[#1f69eb]">
                  {cap.code}
                </div>
                <h3 className="mt-3 text-[21px] leading-[1.2] font-medium tracking-[-0.025em] text-[#0b222c]">
                  {cap.title}
                </h3>
                <p className="mt-3 text-[14.5px] leading-[1.6] text-[#425863]">
                  {cap.body}
                </p>
              </div>
            </div>
          ))}
        </div>
      </div>
    </section>
  );
}
