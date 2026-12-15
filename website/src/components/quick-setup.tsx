"use client";

import { useState } from "react";
import { CodeBlock } from "./code-block";

const DEPLOY_OPTIONS = [
  {
    id: "interactive",
    name: "INTERACTIVE",
    meta: "guided CLI",
    note: "Walks you through Railway, Fly.io, Render, or a Linux VPS step by step.",
    code: `npm run deploy`,
  },
  {
    id: "railway",
    name: "RAILWAY",
    meta: "~$1.50/mo",
    note: "Runs natively on Node 24 via railway.json — zero Docker.",
    code: `DATABASE_URL="postgres://user:pass@host/db?sslmode=require" \\
  npm run deploy:railway`,
  },
  {
    id: "fly",
    name: "FLY.IO",
    meta: "~$4.14/mo",
    note: "1 always-on 512 MB Machine + persistent /data NVMe volume.",
    code: `DATABASE_URL="postgres://user:pass@host/db?sslmode=require" \\
  npm run deploy:fly`,
  },
  {
    id: "render",
    name: "RENDER",
    meta: "~$7.75/mo",
    note: "Always-on Blueprint + persistent disk & auto-generated secret.",
    code: `DATABASE_URL="postgres://user:pass@host/db?sslmode=require" \\
  npm run deploy:render`,
  },
  {
    id: "vps",
    name: "LINUX VPS",
    meta: "~$4/mo",
    note: "Bare-metal Hetzner / DigitalOcean systemd service.",
    code: `sudo git clone https://github.com/WattsBros/slipstream-ts.git /opt/electric-ts
sudo cp /opt/electric-ts/deploy/electric-ts.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now electric-ts`,
  },
  {
    id: "local",
    name: "LOCAL",
    meta: "node 24+",
    note: "Run locally in one command against any Postgres with wal_level=logical.",
    code: `DATABASE_URL="postgres://localhost:5432/app" \\
  HOST=127.0.0.1 ELECTRIC_INSECURE=true npx slipstream-ts@alpha`,
  },
] as const;

const AUTH_CODE = `import { defineAuth } from "slipstream-ts/server";

export default defineAuth({
  async authenticate(req) {
    // Verify JWT, Clerk, Better Auth, or session cookie
    const user = await verifySession(req);
    return { id: user.id };
  },
  // Control which tables and rows each user can sync (all others are blocked)
  tables: {
    todos: {
      // Scopes every client query & subquery to this user
      where: (user) => ({ user_id: user.id }),
      columns: ["id", "title", "done"],
    },
  },
});`;

const TANSTACK_CODE = `import { createCollection, useLiveQuery } from "@tanstack/react-db";
import { electricCollectionOptions } from "@tanstack/electric-db-collection";

type Todo = { id: string; title: string; done: boolean };

const todos = createCollection(
  electricCollectionOptions<Todo>({
    id: "todos",
    getKey: (todo) => todo.id,
    shapeOptions: {
      url: "https://sync.myapp.com/v1/query",
      params: {
        sql: "SELECT id, title, done FROM todos WHERE done = false",
      },
      headers: { Authorization: () => \`Bearer \${getToken()}\` },
    },
    // Keep the edit visible until the sync stream confirms the write.
    onInsert: async (tx) => {
      const { txid, collectionChanged } = await api.createTodo(tx);
      if (collectionChanged !== false) await tx.collection.utils.awaitTxId(txid);
    },
    onUpdate: async (tx) => {
      const { txid, collectionChanged } = await api.updateTodo(tx);
      if (collectionChanged !== false) await tx.collection.utils.awaitTxId(txid);
    },
    onDelete: async (tx) => {
      const { txid, collectionChanged } = await api.deleteTodo(tx);
      if (collectionChanged !== false) await tx.collection.utils.awaitTxId(txid);
    },
  })
);

export function Todos() {
  const { data } = useLiveQuery((q) => q.from({ todo: todos }));
  return data.map((t) => (
    <button key={t.id} onClick={() => todos.update(t.id, (d) => { d.done = !d.done })}>
      {t.title}
    </button>
  ));
}`;

export function QuickSetup() {
  const [deployId, setDeployId] =
    useState<(typeof DEPLOY_OPTIONS)[number]["id"]>("local");
  const [copiedId, setCopiedId] = useState<string | null>(null);

  const activeDeploy =
    DEPLOY_OPTIONS.find((d) => d.id === deployId) ?? DEPLOY_OPTIONS[0];

  const copyCode = (id: string, code: string) => {
    navigator.clipboard?.writeText(code);
    setCopiedId(id);
    setTimeout(() => {
      setCopiedId((prev) => (prev === id ? null : prev));
    }, 1800);
  };

  return (
    <section
      id="setup"
      className="w-full border-b border-[#0b222c]/15 bg-white text-[#0b222c]"
    >
      <div className="mx-auto max-w-[1440px] 2xl:border-x 2xl:border-[#0b222c]/15">
        {/* Section header */}
        <div className="border-b border-[#0b222c]/15 px-7 py-14 sm:px-12 sm:py-16">
          <div className="inline-flex items-center gap-2 border border-[#0b222c]/20 bg-[#f4f6f9] px-2.5 py-1 font-mono text-[11px] tracking-[0.12em] text-[#0b222c] uppercase">
            <span className="h-2 w-2 bg-[#1f69eb]" />
            <span>1 · 2 · 3 SETUP</span>
          </div>

          <h2 className="mt-5 max-w-[680px] text-[34px] leading-[1.06] font-medium tracking-[-0.035em] text-[#0b222c] sm:text-[46px]">
            Deploy, scope auth, and sync into TanStack DB.
          </h2>

          <p className="mt-4 max-w-[580px] text-[16px] leading-[1.6] text-[#425863]">
            One always-on Node 24 process, a tiny{" "}
            <code className="bg-[#eff2f6] px-1.5 py-0.5 font-mono text-[14px] text-[#0b222c]">
              electric.auth.ts
            </code>{" "}
            file, and a live TanStack DB collection in React.
          </p>
        </div>

        <div className="divide-y divide-[#0b222c]/15">
          {/* STEP 01: DEPLOY WITH TABS */}
          <div className="grid grid-cols-1 lg:grid-cols-12">
            <div className="flex flex-col justify-between p-7 sm:p-10 lg:col-span-5 lg:border-r lg:border-[#0b222c]/15">
              <div>
                <div className="flex items-center gap-3 font-mono text-xs tracking-[0.12em] uppercase">
                  <span className="bg-[#1f69eb] px-2 py-0.5 font-semibold text-white">
                    01
                  </span>
                  <span className="text-[#4b616b]">DEPLOY THE SYNC SERVER</span>
                </div>

                <h3 className="mt-4 text-[24px] leading-[1.15] font-medium tracking-[-0.025em] text-[#0b222c] sm:text-[28px]">
                  Ship one always-on process
                </h3>

                <p className="mt-3 max-w-[420px] text-[15px] leading-[1.6] text-[#425863]">
                  Deploy directly to Railway, Fly.io, Render, or a bare Linux
                  VPS with a small{" "}
                  <code className="bg-[#eff2f6] px-1 py-0.5 font-mono text-[13px] text-[#0b222c]">
                    /data
                  </code>{" "}
                  volume for zero-downtime deploys and restarts. Run{" "}
                  <code className="bg-[#eff2f6] px-1 py-0.5 font-mono text-[13px] text-[#0b222c]">
                    npm run deploy
                  </code>{" "}
                  from a source checkout for the interactive CLI.
                </p>
              </div>

              <p className="mt-6 border-t border-[#0b222c]/10 pt-4 font-mono text-[11px] leading-relaxed text-[#4b616b]">
                Tip: co-locate in the same region as your Postgres database for
                the lowest sync latency.
              </p>
            </div>

            <div className="flex flex-col bg-[#040507] text-white lg:col-span-7">
              {/* Deploy target tabs */}
              <div className="grid grid-cols-2 border-b border-white/15 sm:grid-cols-3 xl:grid-cols-6">
                {DEPLOY_OPTIONS.map((opt) => {
                  const active = opt.id === activeDeploy.id;
                  return (
                    <button
                      key={opt.id}
                      type="button"
                      onClick={() => setDeployId(opt.id)}
                      className={`border-r border-b border-white/15 px-3 py-2.5 text-left font-mono transition-colors last:border-r-0 xl:border-b-0 cursor-pointer ${
                        active
                          ? "bg-[#1f69eb] text-white"
                          : "bg-transparent text-zinc-400 hover:bg-white/[0.05] hover:text-white"
                      }`}
                    >
                      <div className="text-[10px] font-semibold tracking-[0.1em]">
                        {opt.name}
                      </div>
                      <div
                        className={`mt-0.5 text-[10px] ${
                          active ? "text-white/90" : "text-zinc-500"
                        }`}
                      >
                        {opt.meta}
                      </div>
                    </button>
                  );
                })}
              </div>

              {/* Note + Copy bar */}
              <div className="flex items-center justify-between gap-4 border-b border-white/10 px-5 py-2.5 font-mono text-[11px]">
                <span className="truncate text-[#c4f86b]">
                  {activeDeploy.note}
                </span>
                <button
                  type="button"
                  onClick={() => copyCode("01", activeDeploy.code)}
                  className="shrink-0 border border-white/20 bg-white/[0.06] px-2.5 py-0.5 text-[10px] tracking-[0.1em] text-zinc-200 transition-colors hover:bg-white hover:text-black cursor-pointer"
                >
                  {copiedId === "01" ? "COPIED ✓" : "COPY"}
                </button>
              </div>

              <CodeBlock code={activeDeploy.code} language="bash" />
            </div>
          </div>

          {/* STEP 02: ELECTRIC.AUTH.TS */}
          <div className="grid grid-cols-1 lg:grid-cols-12">
            <div className="flex flex-col justify-between p-7 sm:p-10 lg:col-span-5 lg:border-r lg:border-[#0b222c]/15">
              <div>
                <div className="flex items-center gap-3 font-mono text-xs tracking-[0.12em] uppercase">
                  <span className="bg-[#1f69eb] px-2 py-0.5 font-semibold text-white">
                    02
                  </span>
                  <span className="text-[#4b616b]">ADD IN-PROCESS AUTH</span>
                </div>

                <h3 className="mt-4 text-[24px] leading-[1.15] font-medium tracking-[-0.025em] text-[#0b222c] sm:text-[28px]">
                  Scope rows in electric.auth.ts
                </h3>

                <p className="mt-3 max-w-[420px] text-[15px] leading-[1.6] text-[#425863]">
                  Drop an{" "}
                  <code className="bg-[#eff2f6] px-1 py-0.5 font-mono text-[13px] text-[#0b222c]">
                    electric.auth.ts
                  </code>{" "}
                  file in your project root to verify tokens and enforce
                  fail-closed row and column policies—no separate auth proxy
                  server needed.
                </p>
              </div>

              <p className="mt-6 border-t border-[#0b222c]/10 pt-4 font-mono text-[11px] leading-relaxed text-[#4b616b]">
                Auto-discovered on boot. Unlisted tables return 403 and policies
                apply recursively inside subqueries.
              </p>
            </div>

            <div className="flex flex-col bg-[#040507] text-white lg:col-span-7">
              <div className="flex items-center justify-between border-b border-white/10 px-5 py-2.5 font-mono text-[11px]">
                <span className="text-zinc-400">electric.auth.ts</span>
                <button
                  type="button"
                  onClick={() => copyCode("02", AUTH_CODE)}
                  className="border border-white/20 bg-white/[0.06] px-2.5 py-0.5 text-[10px] tracking-[0.1em] text-zinc-200 transition-colors hover:bg-white hover:text-black cursor-pointer"
                >
                  {copiedId === "02" ? "COPIED ✓" : "COPY"}
                </button>
              </div>

              <CodeBlock code={AUTH_CODE} language="ts" />
            </div>
          </div>

          {/* STEP 03: TANSTACK DB IN REACT */}
          <div className="grid grid-cols-1 lg:grid-cols-12">
            <div className="flex flex-col justify-between p-7 sm:p-10 lg:col-span-5 lg:border-r lg:border-[#0b222c]/15">
              <div>
                <div className="flex items-center gap-3 font-mono text-xs tracking-[0.12em] uppercase">
                  <span className="bg-[#1f69eb] px-2 py-0.5 font-semibold text-white">
                    03
                  </span>
                  <span className="text-[#4b616b]">SYNC WITH TANSTACK DB</span>
                </div>

                <h3 className="mt-4 text-[24px] leading-[1.15] font-medium tracking-[-0.025em] text-[#0b222c] sm:text-[28px]">
                  Stream live SQL queries in React
                </h3>

                <p className="mt-3 max-w-[420px] text-[15px] leading-[1.6] text-[#425863]">
                  Bind a TanStack DB collection to any live SQL query—joins,
                  filters, sorts, and limits—against{" "}
                  <code className="bg-[#eff2f6] px-1 py-0.5 font-mono text-[13px] text-[#0b222c]">
                    /v1/query
                  </code>
                  . Results load automatically and stay in sync as rows change.
                </p>
              </div>

              <p className="mt-6 border-t border-[#0b222c]/10 pt-4 font-mono text-[11px] leading-relaxed text-[#4b616b]">
                Optimistic updates are built in — mutations apply in 0ms and
                reconcile automatically when the Postgres txid streams back.
              </p>
            </div>

            <div className="flex flex-col bg-[#040507] text-white lg:col-span-7">
              <div className="flex items-center justify-between border-b border-white/10 px-5 py-2.5 font-mono text-[11px]">
                <span className="text-zinc-400">Todos.tsx</span>
                <button
                  type="button"
                  onClick={() => copyCode("03", TANSTACK_CODE)}
                  className="border border-white/20 bg-white/[0.06] px-2.5 py-0.5 text-[10px] tracking-[0.1em] text-zinc-200 transition-colors hover:bg-white hover:text-black cursor-pointer"
                >
                  {copiedId === "03" ? "COPIED ✓" : "COPY"}
                </button>
              </div>

              <CodeBlock code={TANSTACK_CODE} language="ts" />
            </div>
          </div>
        </div>
      </div>
    </section>
  );
}
