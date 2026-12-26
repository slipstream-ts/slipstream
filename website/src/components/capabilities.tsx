const CAPABILITIES = [
  {
    code: "01",
    title: "Arbitrary Live SQL Queries",
    body: "Stream live SELECT queries—JOINs, parameterized WHERE filters, ORDER BY, LIMIT, and subqueries—straight from Postgres as rows change in real time.",
  },
  {
    code: "02",
    title: "Built-In Auth & Row Policies",
    body: "Verify Clerk, JWT, or Better Auth tokens inside slipstream.config.ts with fail-closed per-table row filters and allowed columns. No extra API proxy required.",
  },
  {
    code: "03",
    title: "Zero-Downtime Deploys",
    body: "Graceful connection draining and built-in node:sqlite state persistence let you roll out deploys cleanly without dropping live clients or forcing full re-downloads.",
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
    body: "Slipstream runs in a single Node.js 24+ or Bun process. If one shape resets, replication continues for the others.",
  },
] as const;

export function Capabilities() {
  return (
    <section
      id="how-it-works"
      className="w-full border-b border-[#0b222c]/15 bg-[#f7f8fa] text-[#0b222c]"
    >
      <div className="mx-auto max-w-[1440px] border-x border-[#0b222c]/15">
        <div className="border-b border-[#0b222c]/15 bg-white px-7 py-14 sm:px-12 sm:py-16">
          <div className="inline-flex items-center gap-2 border border-[#0b222c]/20 bg-[#f4f6f9] px-2.5 py-1 font-mono text-[11px] tracking-[0.12em] text-[#0b222c] uppercase">
            <span className="h-2 w-2 bg-[#1f69eb]" />
            <span>HOW IT WORKS</span>
          </div>

          <h2 className="mt-5 max-w-[680px] text-[34px] leading-[1.06] font-medium tracking-[-0.035em] text-[#0b222c] sm:text-[46px]">
            Everything you need for real-time Postgres sync, in one process.
          </h2>

          <p className="mt-4 max-w-[580px] text-[16px] leading-[1.6] text-[#425863]">
            Keep writing to your database the way you always have. Slipstream
            listens for changes in Postgres and fans them out to every client
            that&apos;s listening, so their screens update in real time.
          </p>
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
