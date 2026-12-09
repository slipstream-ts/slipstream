"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { DitherCanvas } from "./dither-canvas";

interface TodoItem {
  id: string;
  title: string;
  done: boolean;
  flash?: "local" | "remote";
}

type ClientId = "a" | "b";
type SyncPhase = "idle" | "to_api" | "to_pg" | "to_electric" | "to_peer";

const INITIAL_TODOS: TodoItem[] = [
  { id: "1", title: "Buy coffee beans", done: true },
  { id: "2", title: "Book flights", done: false },
  { id: "3", title: "Send design link", done: false },
];

const AUTO_TASKS = [
  "Walk the dog",
  "Pick up groceries",
  "Water the plants",
  "Review launch checklist",
  "Text Sam about dinner",
  "Update billing card",
];

const CLI_MODES = [
  {
    id: "npx",
    label: "NPX",
    cmd: 'DATABASE_URL="postgres://localhost:5432/app" npx electric-ts',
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
  const [clientATodos, setClientATodos] = useState<TodoItem[]>(INITIAL_TODOS);
  const [clientBTodos, setClientBTodos] = useState<TodoItem[]>(INITIAL_TODOS);
  const [draftA, setDraftA] = useState("");
  const [draftB, setDraftB] = useState("");

  const [phase, setPhase] = useState<SyncPhase>("idle");
  const [writer, setWriter] = useState<ClientId>("a");
  const [clicking, setClicking] = useState<{
    client: ClientId;
    todoId?: string;
    kind: "toggle" | "add";
  } | null>(null);

  const [cliMode, setCliMode] =
    useState<(typeof CLI_MODES)[number]["id"]>("npx");
  const [copied, setCopied] = useState(false);

  const nextIdRef = useRef(4);
  const autoTaskIdxRef = useRef(0);
  const todosRef = useRef<TodoItem[]>(INITIAL_TODOS);
  const timersRef = useRef<number[]>([]);
  const userInteractedRef = useRef(false);

  useEffect(() => {
    todosRef.current = clientATodos;
  }, [clientATodos]);

  const schedule = (fn: () => void, ms: number) => {
    const id = window.setTimeout(fn, ms);
    timersRef.current.push(id);
  };

  useEffect(() => {
    return () => {
      for (const id of timersRef.current) window.clearTimeout(id);
    };
  }, []);

  const syncMutation = useCallback(
    (
      source: ClientId,
      apply: (list: TodoItem[], flash?: "local" | "remote") => TodoItem[]
    ) => {
      const setSource = source === "a" ? setClientATodos : setClientBTodos;
      const setPeer = source === "a" ? setClientBTodos : setClientATodos;

      // 1. 0ms optimistic update on the writing client -> dot travels UP to Your Backend
      setSource((prev) => apply(prev, "local"));
      setWriter(source);
      setPhase("to_api");

      // 2. Your Backend -> Postgres
      schedule(() => {
        setPhase("to_pg");
      }, 420);

      // 3. Postgres -> electric-ts
      schedule(() => {
        setPhase("to_electric");
      }, 840);

      // 4. electric-ts -> other client (blue sync arrow flows down)
      schedule(() => {
        setPhase("to_peer");
      }, 1240);

      // 5. Other client receives update with blue highlight
      schedule(() => {
        setPeer((prev) => apply(prev, "remote"));
        setSource((prev) =>
          prev.map((t) => (t.flash ? { ...t, flash: undefined } : t))
        );
      }, 1520);

      // 6. Settle cleanly
      schedule(() => {
        setPeer((prev) =>
          prev.map((t) => (t.flash ? { ...t, flash: undefined } : t))
        );
        setPhase("idle");
      }, 2250);
    },
    []
  );

  const handleToggle = useCallback(
    (source: ClientId, id: string, isAuto = false) => {
      if (!isAuto) userInteractedRef.current = true;
      syncMutation(source, (list, flash) =>
        list.map((t) => (t.id === id ? { ...t, done: !t.done, flash } : t))
      );
    },
    [syncMutation]
  );

  const handleAdd = (source: ClientId, e: React.FormEvent) => {
    e.preventDefault();
    userInteractedRef.current = true;
    const raw = source === "a" ? draftA : draftB;
    const title = raw.trim();
    if (!title) return;

    const id = String(nextIdRef.current++);
    if (source === "a") setDraftA("");
    else setDraftB("");

    syncMutation(source, (list, flash) =>
      [{ id, title, done: false, flash }, ...list].slice(0, 5)
    );
  };

  const handleDelete = (source: ClientId, id: string) => {
    userInteractedRef.current = true;
    syncMutation(source, (list) => list.filter((t) => t.id !== id));
  };

  const runAutoInteraction = useCallback(() => {
    if (userInteractedRef.current) return;
    const current = todosRef.current;
    const source: ClientId = Math.random() < 0.5 ? "a" : "b";
    const shouldAdd = current.length === 0 || (current.length < 4 && Math.random() < 0.28);

    if (shouldAdd) {
      const title = AUTO_TASKS[autoTaskIdxRef.current % AUTO_TASKS.length];
      autoTaskIdxRef.current += 1;
      if (source === "a") setDraftA(title);
      else setDraftB(title);
      setClicking({ client: source, kind: "add" });

      schedule(() => {
        if (userInteractedRef.current) {
          setClicking(null);
          return;
        }
        setClicking(null);
        if (source === "a") setDraftA("");
        else setDraftB("");
        const id = String(nextIdRef.current++);
        syncMutation(source, (list, flash) =>
          [{ id, title, done: false, flash }, ...list].slice(0, 5)
        );
      }, 360);
      return;
    }

    const pick = current[Math.floor(Math.random() * current.length)];
    if (!pick) return;

    setClicking({ client: source, todoId: pick.id, kind: "toggle" });
    schedule(() => {
      if (userInteractedRef.current) {
        setClicking(null);
        return;
      }
      setClicking(null);
      handleToggle(source, pick.id, true);
    }, 340);
  }, [handleToggle, syncMutation]);

  useEffect(() => {
    const initial = window.setTimeout(runAutoInteraction, 1500);
    const interval = window.setInterval(runAutoInteraction, 4800);
    return () => {
      window.clearTimeout(initial);
      window.clearInterval(interval);
    };
  }, [runAutoInteraction]);

  const activeCli = CLI_MODES.find((m) => m.id === cliMode) ?? CLI_MODES[0];
  const pulseBoost =
    phase === "to_peer" ? 0.55 : phase === "to_electric" ? 0.4 : 0;

  const copyCommand = () => {
    navigator.clipboard?.writeText(activeCli.cmd);
    setCopied(true);
    setTimeout(() => setCopied(false), 1800);
  };

  const renderInnerArrow = (active: boolean, color: string) => (
    <div className="flex items-center justify-center">
      {/* Desktop horizontal arrow */}
      <svg
        viewBox="0 0 28 20"
        className="hidden h-5 w-7 sm:block"
        aria-hidden="true"
      >
        <line
          x1="1"
          y1="10"
          x2="21"
          y2="10"
          stroke={active ? color : "rgba(255,255,255,0.22)"}
          strokeWidth={active ? "2" : "1.2"}
          strokeDasharray="4 4"
          className={active ? "animate-dash-flow" : undefined}
        />
        <polygon
          points="26,10 19,6.5 19,13.5"
          fill={active ? color : "rgba(255,255,255,0.38)"}
        />
      </svg>

      {/* Mobile vertical arrow */}
      <svg
        viewBox="0 0 20 20"
        className="h-5 w-5 sm:hidden"
        aria-hidden="true"
      >
        <line
          x1="10"
          y1="1"
          x2="10"
          y2="14"
          stroke={active ? color : "rgba(255,255,255,0.22)"}
          strokeWidth={active ? "2" : "1.2"}
          strokeDasharray="4 4"
          className={active ? "animate-dash-flow" : undefined}
        />
        <polygon
          points="10,19 6.5,13 13.5,13"
          fill={active ? color : "rgba(255,255,255,0.38)"}
        />
      </svg>
    </div>
  );

  const renderUnifiedServerBox = () => {
    const backendActive = phase === "to_api" || phase === "to_pg";
    const pgGreen = phase === "to_pg";
    const pgBlue = phase === "to_electric";
    const electricActive = phase === "to_electric" || phase === "to_peer";

    return (
      <div
        className={`border bg-[#080c12]/95 px-4 py-3.5 transition-colors duration-200 ${
          electricActive
            ? "border-[#5ea0ff]"
            : backendActive || pgGreen
              ? "border-[#c4f86b]/80"
              : "border-white/25"
        }`}
      >
        <div className="grid grid-cols-1 items-center gap-2 sm:grid-cols-[1fr_40px_1fr_40px_1fr] sm:gap-0">
          {/* 1. Your Backend */}
          <div className="flex min-w-0 items-center justify-center gap-2.5">
            <div
              className={`flex h-7 w-7 shrink-0 items-center justify-center border bg-[#040507] transition-colors ${
                backendActive ? "border-[#c4f86b]/80" : "border-white/20"
              }`}
            >
              <svg
                viewBox="0 0 12 12"
                className="h-5 w-5"
                shapeRendering="crispEdges"
                aria-hidden="true"
              >
                {/* Pixel stacked server rack */}
                <rect x="1" y="1" width="10" height="4" fill={backendActive ? "#c4f86b" : "#a1a1aa"} />
                <rect x="2" y="2" width="8" height="2" fill="#090d14" />
                <rect x="3" y="2" width="1" height="2" fill="#c4f86b" />
                <rect x="6" y="3" width="3" height="1" fill={backendActive ? "#c4f86b" : "#71717a"} />

                <rect x="1" y="7" width="10" height="4" fill={backendActive ? "#c4f86b" : "#a1a1aa"} />
                <rect x="2" y="8" width="8" height="2" fill="#090d14" />
                <rect x="3" y="8" width="1" height="2" fill="#c4f86b" />
                <rect x="6" y="9" width="3" height="1" fill={backendActive ? "#c4f86b" : "#71717a"} />
              </svg>
            </div>
            <div
              className={`truncate text-xs font-medium transition-colors ${
                backendActive ? "text-[#c4f86b]" : "text-white"
              }`}
            >
              Your Backend
            </div>
          </div>

          {renderInnerArrow(phase === "to_pg", "#c4f86b")}

          {/* 2. Postgres */}
          <div className="flex min-w-0 items-center justify-center gap-2.5">
            <div
              className={`flex h-7 w-7 shrink-0 items-center justify-center border bg-[#040507] transition-colors ${
                pgGreen
                  ? "border-[#c4f86b]/80"
                  : pgBlue
                    ? "border-[#5ea0ff]"
                    : "border-white/20"
              }`}
            >
              <svg
                viewBox="0 0 12 12"
                className="h-5 w-5"
                shapeRendering="crispEdges"
                aria-hidden="true"
              >
                {/* Pixel database cylinder */}
                <rect x="3" y="1" width="6" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="2" y="2" width="1" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="3" y="2" width="6" height="1" fill="#1e3a5f" />
                <rect x="9" y="2" width="1" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="2" y="3" width="8" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="2" y="4" width="1" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="3" y="4" width="6" height="1" fill="#0f233d" />
                <rect x="9" y="4" width="1" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="2" y="5" width="8" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="2" y="6" width="1" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="3" y="6" width="6" height="1" fill="#0f233d" />
                <rect x="9" y="6" width="1" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="2" y="7" width="8" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="2" y="8" width="1" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="3" y="8" width="6" height="1" fill="#0f233d" />
                <rect x="9" y="8" width="1" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="2" y="9" width="8" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
                <rect x="3" y="10" width="6" height="1" fill={pgGreen ? "#c4f86b" : pgBlue ? "#67e8f9" : "#5ea0ff"} />
              </svg>
            </div>
            <div
              className={`truncate text-xs font-medium transition-colors ${
                pgGreen
                  ? "text-[#c4f86b]"
                  : pgBlue
                    ? "text-[#7fb2ff]"
                    : "text-white"
              }`}
            >
              Postgres
            </div>
          </div>

          {renderInnerArrow(phase === "to_electric", "#5ea0ff")}

          {/* 3. electric-ts */}
          <div className="flex min-w-0 items-center justify-center gap-2.5">
            <div
              className={`relative h-7 w-7 shrink-0 overflow-hidden rounded-full border transition-colors ${
                electricActive ? "border-[#5ea0ff]" : "border-white/20"
              }`}
            >
              <DitherCanvas
                variant="orbital"
                fgColor="#1f69eb"
                bgColor="#040507"
                pixelSize={2}
                speed={1.15}
                pulseBoost={pulseBoost}
              />
              <div className="absolute inset-0 flex items-center justify-center">
                <span className="h-1.5 w-1.5 rounded-full bg-white" />
              </div>
            </div>

            <div
              className={`truncate text-xs font-medium transition-colors ${
                electricActive ? "text-[#7fb2ff]" : "text-white"
              }`}
            >
              electric-ts
            </div>
          </div>
        </div>
      </div>
    );
  };

  const renderClientCard = (
    id: ClientId,
    name: string,
    todos: TodoItem[],
    draft: string,
    setDraft: (v: string) => void
  ) => {
    const isWriting =
      (phase === "to_api" || phase === "to_pg") && writer === id;
    const isReceiving = phase === "to_peer" && writer !== id;

    return (
      <div
        className={`flex flex-col border bg-[#090d14]/95 transition-colors duration-200 ${
          isWriting
            ? "border-[#c4f86b]"
            : isReceiving
              ? "border-[#5ea0ff]"
              : "border-white/20"
        }`}
      >
        <div className="flex items-center justify-between border-b border-white/10 px-3.5 py-2.5">
          <div className="flex items-center gap-2 text-xs font-medium text-white">
            <span
              className={`inline-block h-2 w-2 rounded-full ${
                isWriting
                  ? "bg-[#c4f86b]"
                  : isReceiving
                    ? "bg-[#5ea0ff]"
                    : "bg-emerald-400"
              }`}
            />
            <span>{name}</span>
          </div>
          <span
            className={`text-[11px] ${
              isWriting
                ? "text-[#c4f86b]"
                : isReceiving
                  ? "text-[#7fb2ff]"
                  : "text-zinc-500"
            }`}
          >
            {isWriting ? "Instant" : isReceiving ? "Updated!" : "Synced"}
          </span>
        </div>

        <form
          onSubmit={(e) => handleAdd(id, e)}
          className="flex border-b border-white/10"
        >
          <input
            type="text"
            value={draft}
            onFocus={() => {
              userInteractedRef.current = true;
            }}
            onChange={(e) => setDraft(e.target.value)}
            placeholder="Add a task…"
            className="min-w-0 flex-1 bg-transparent px-3 py-2 text-xs text-white placeholder:text-zinc-600 focus:outline-none"
          />
          <button
            type="submit"
            className={`relative border-l border-white/10 px-3 text-xs font-medium transition-colors cursor-pointer ${
              clicking?.client === id && clicking.kind === "add"
                ? "bg-[#c4f86b] text-black"
                : "text-zinc-300 hover:bg-[#1f69eb] hover:text-white"
            }`}
          >
            Add
            {clicking?.client === id && clicking.kind === "add" ? (
              <span
                className="pointer-events-none absolute -right-1 -bottom-2 z-20 flex items-center"
                aria-hidden="true"
              >
                <span className="absolute -top-1 -left-1 h-4 w-4 animate-ping rounded-full bg-[#c4f86b]/70" />
                <svg
                  width="14"
                  height="14"
                  viewBox="0 0 16 16"
                  fill="none"
                  className="drop-shadow-[0_1px_2px_rgba(0,0,0,0.9)]"
                >
                  <path
                    d="M3 1.5L13 8.2L8.4 9.1L6.2 13.8L3 1.5Z"
                    fill="#c4f86b"
                    stroke="#040507"
                    strokeWidth="1.2"
                  />
                </svg>
              </span>
            ) : null}
          </button>
        </form>

        <div className="flex-1 divide-y divide-white/[0.06] p-2">
          {todos.length === 0 ? (
            <div className="py-5 text-center text-xs text-zinc-600">
              No tasks yet — add one above
            </div>
          ) : (
            todos.map((item) => {
              const isBeingClicked =
                clicking?.client === id &&
                clicking.kind === "toggle" &&
                clicking.todoId === item.id;

              return (
                <div
                  key={item.id}
                  className={`group relative flex items-center justify-between gap-2 px-2 py-2 transition-all duration-150 ${
                    isBeingClicked
                      ? "scale-[0.985] bg-[#c4f86b]/20 ring-1 ring-[#c4f86b]/70"
                      : item.flash === "local"
                        ? "bg-[#c4f86b]/15 ring-1 ring-[#c4f86b]/50"
                        : item.flash === "remote"
                          ? "bg-[#1f69eb]/25 ring-1 ring-[#5ea0ff]/70"
                          : "hover:bg-white/[0.03]"
                  }`}
                >
                  <button
                    type="button"
                    onClick={() => handleToggle(id, item.id)}
                    className="flex min-w-0 flex-1 items-center gap-2.5 text-left text-[13px] cursor-pointer"
                  >
                    <span
                      className={`relative flex h-4 w-4 shrink-0 items-center justify-center border text-[10px] ${
                        isBeingClicked
                          ? "border-[#c4f86b] bg-[#c4f86b]/25 text-[#c4f86b]"
                          : item.done
                            ? "border-[#1f69eb] bg-[#1f69eb] text-white"
                            : "border-zinc-500"
                      }`}
                    >
                      {item.done ? "✓" : ""}
                      {isBeingClicked ? (
                        <span
                          className="pointer-events-none absolute top-1 left-1 z-20"
                          aria-hidden="true"
                        >
                          <span className="absolute -top-2 -left-2 h-5 w-5 animate-ping rounded-full bg-[#c4f86b]/75" />
                          <svg
                            width="15"
                            height="15"
                            viewBox="0 0 16 16"
                            fill="none"
                            className="drop-shadow-[0_1px_2px_rgba(0,0,0,0.9)]"
                          >
                            <path
                              d="M3 1.5L13 8.2L8.4 9.1L6.2 13.8L3 1.5Z"
                              fill="#c4f86b"
                              stroke="#040507"
                              strokeWidth="1.2"
                            />
                          </svg>
                        </span>
                      ) : null}
                    </span>
                    <span
                      className={`truncate ${
                        item.done
                          ? "text-zinc-500 line-through"
                          : "text-zinc-100"
                      }`}
                    >
                      {item.title}
                    </span>
                  </button>
                  <button
                    type="button"
                    onClick={() => handleDelete(id, item.id)}
                    aria-label={`Delete ${item.title}`}
                    className="px-1 text-xs text-zinc-600 opacity-0 transition-opacity hover:text-rose-400 group-hover:opacity-100 cursor-pointer"
                  >
                    ×
                  </button>
                </div>
              );
            })
          )}
        </div>
      </div>
    );
  };

  return (
    <section
      id="sync-flow"
      className="prime-crosshair-grid relative w-full border-b border-white/15 text-white"
    >
      <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-white/10 lg:grid-cols-12">
        {/* LEFT HERO COLUMN */}
        <div className="flex flex-col justify-between border-b border-white/15 p-7 sm:p-10 lg:col-span-5 lg:border-r lg:border-b-0 xl:p-12">
          <div>
            <div className="mb-6 font-mono text-[11px] tracking-[0.14em] text-zinc-400 uppercase">
              REAL-TIME POSTGRES SYNC
            </div>

            <h1 className="text-[44px] leading-[0.98] font-medium tracking-[-0.04em] text-white sm:text-[56px] xl:text-[64px]">
              Own Your
              <br />
              Sync Engine.
            </h1>

            <p className="mt-6 max-w-[440px] text-[16px] leading-[1.6] text-zinc-400 sm:text-[17px]">
              Zero-dependency TypeScript &amp; Node 24 re-implementation of{" "}
              <span className="text-zinc-200">ElectricSQL v1</span>. Stream live
              PostgreSQL tables to your React app—with built-in auth, row-level
              security, and optimistic updates on one{" "}
              <span className="font-medium text-white">$1.50/mo</span> process.
            </p>

            {/* Two clean CTAs */}
            <div className="mt-8 flex flex-wrap items-stretch gap-0">
              <a
                href="#setup"
                className="flex h-12 items-center gap-2.5 border border-white bg-white px-6 font-mono text-xs font-semibold tracking-[0.1em] text-[#040507] transition-colors hover:border-[#1f69eb] hover:bg-[#1f69eb] hover:text-white"
              >
                <span>1-2-3 SETUP</span>
                <span aria-hidden="true">→</span>
              </a>

              <a
                href="https://electric-ts-demo.vercel.app"
                target="_blank"
                rel="noreferrer"
                className="flex h-12 items-center gap-2 border border-l-0 border-white/25 bg-white/[0.03] px-5 font-mono text-xs tracking-[0.1em] text-[#c4f86b] transition-colors hover:bg-white/[0.09]"
              >
                <span>TRY LIVE DEMO</span>
                <span aria-hidden="true">↗</span>
              </a>
            </div>

            {/* Clean 3-stat strip */}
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
                  IDLE MEMORY
                </div>
                <div className="mt-1 font-mono text-xl font-semibold text-white">
                  ~32 MB
                </div>
              </div>
              <div className="p-3.5">
                <div className="font-mono text-[10px] tracking-[0.12em] text-zinc-500 uppercase">
                  SINGLE INSTANCE
                </div>
                <div className="mt-1 font-mono text-xl font-semibold text-[#c4f86b]">
                  $1.50/mo
                </div>
              </div>
            </div>
          </div>

          {/* Interactive CLI snippet */}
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

        {/* RIGHT HERO COLUMN: 2-Device Todo Sync Demo */}
        <div className="flex flex-col justify-center p-6 sm:p-10 lg:col-span-7 xl:p-12">
          <div className="mb-4 flex flex-wrap items-center justify-between gap-2 text-xs text-zinc-400">
            <span className="font-medium text-zinc-200">
              Try it — edit either list
            </span>
            <span className="inline-flex items-center gap-1.5 border border-[#5ea0ff]/50 bg-[#1f69eb]/15 px-2.5 py-1 font-mono text-[11px] font-medium tracking-[0.06em] text-[#9ec5ff] uppercase">
              <span className="h-1.5 w-1.5 rounded-full bg-[#5ea0ff]" />
              <span>Slowed down to visualize</span>
            </span>
          </div>

          {/* DESKTOP (sm+): Unified server box on top, single clean forked connector to side-by-side devices */}
          <div className="hidden sm:block">
            {renderUnifiedServerBox()}

            <div className="grid grid-cols-2 gap-4">
              {/* Straight vertical connector: Alec <-> Server box */}
              <div className="flex h-12 items-center justify-center">
                <svg
                  viewBox="0 0 24 48"
                  className="h-full w-6"
                  aria-hidden="true"
                >
                  <line
                    x1="12"
                    y1="7"
                    x2="12"
                    y2="41"
                    stroke={
                      phase === "to_api" && writer === "a"
                        ? "#c4f86b"
                        : phase === "to_peer" && writer === "b"
                          ? "#5ea0ff"
                          : "rgba(255,255,255,0.2)"
                    }
                    strokeWidth={
                      (phase === "to_api" && writer === "a") ||
                      (phase === "to_peer" && writer === "b")
                        ? "2"
                        : "1.2"
                    }
                    strokeDasharray="4 4"
                    className={
                      phase === "to_api" && writer === "a"
                        ? "animate-dash-flow-reverse"
                        : phase === "to_peer" && writer === "b"
                          ? "animate-dash-flow"
                          : undefined
                    }
                  />
                  {/* Top arrowhead (write up) */}
                  <polygon
                    points="12,1 8.5,7 15.5,7"
                    fill={
                      phase === "to_api" && writer === "a"
                        ? "#c4f86b"
                        : "rgba(255,255,255,0.28)"
                    }
                  />
                  {/* Bottom arrowhead (sync down) */}
                  <polygon
                    points="12,47 8.5,41 15.5,41"
                    fill={
                      phase === "to_peer" && writer === "b"
                        ? "#5ea0ff"
                        : "rgba(255,255,255,0.28)"
                    }
                  />
                </svg>
              </div>

              {/* Straight vertical connector: Sam <-> Server box */}
              <div className="flex h-12 items-center justify-center">
                <svg
                  viewBox="0 0 24 48"
                  className="h-full w-6"
                  aria-hidden="true"
                >
                  <line
                    x1="12"
                    y1="7"
                    x2="12"
                    y2="41"
                    stroke={
                      phase === "to_api" && writer === "b"
                        ? "#c4f86b"
                        : phase === "to_peer" && writer === "a"
                          ? "#5ea0ff"
                          : "rgba(255,255,255,0.2)"
                    }
                    strokeWidth={
                      (phase === "to_api" && writer === "b") ||
                      (phase === "to_peer" && writer === "a")
                        ? "2"
                        : "1.2"
                    }
                    strokeDasharray="4 4"
                    className={
                      phase === "to_api" && writer === "b"
                        ? "animate-dash-flow-reverse"
                        : phase === "to_peer" && writer === "a"
                          ? "animate-dash-flow"
                          : undefined
                    }
                  />
                  {/* Top arrowhead (write up) */}
                  <polygon
                    points="12,1 8.5,7 15.5,7"
                    fill={
                      phase === "to_api" && writer === "b"
                        ? "#c4f86b"
                        : "rgba(255,255,255,0.28)"
                    }
                  />
                  {/* Bottom arrowhead (sync down) */}
                  <polygon
                    points="12,47 8.5,41 15.5,41"
                    fill={
                      phase === "to_peer" && writer === "a"
                        ? "#5ea0ff"
                        : "rgba(255,255,255,0.28)"
                    }
                  />
                </svg>
              </div>
            </div>

            <div className="grid grid-cols-2 gap-4">
              {renderClientCard(
                "a",
                "Alec's laptop",
                clientATodos,
                draftA,
                setDraftA
              )}
              {renderClientCard(
                "b",
                "Sam's browser",
                clientBTodos,
                draftB,
                setDraftB
              )}
            </div>
          </div>

          {/* MOBILE (< sm): Alec -> Unified Server Box -> Sam */}
          <div className="flex flex-col sm:hidden">
            {renderClientCard(
              "a",
              "Alec's laptop",
              clientATodos,
              draftA,
              setDraftA
            )}

            <div className="flex h-9 w-full items-center justify-center">
              <svg viewBox="0 0 24 36" className="h-full w-6" aria-hidden="true">
                <line
                  x1="12"
                  y1="6"
                  x2="12"
                  y2="30"
                  stroke={
                    phase === "to_api" && writer === "a"
                      ? "#c4f86b"
                      : phase === "to_peer" && writer === "b"
                        ? "#5ea0ff"
                        : "rgba(255,255,255,0.2)"
                  }
                  strokeWidth={
                    (phase === "to_api" && writer === "a") ||
                    (phase === "to_peer" && writer === "b")
                      ? "2"
                      : "1.2"
                  }
                  strokeDasharray="4 4"
                  className={
                    phase === "to_api" && writer === "a"
                      ? "animate-dash-flow"
                      : phase === "to_peer" && writer === "b"
                        ? "animate-dash-flow-reverse"
                        : undefined
                  }
                />
                <polygon
                  points="12,1 8.5,6 15.5,6"
                  fill={
                    phase === "to_peer" && writer === "b"
                      ? "#5ea0ff"
                      : "rgba(255,255,255,0.28)"
                  }
                />
                <polygon
                  points="12,35 8.5,30 15.5,30"
                  fill={
                    phase === "to_api" && writer === "a"
                      ? "#c4f86b"
                      : "rgba(255,255,255,0.28)"
                  }
                />
              </svg>
            </div>

            {renderUnifiedServerBox()}

            <div className="flex h-9 w-full items-center justify-center">
              <svg viewBox="0 0 24 36" className="h-full w-6" aria-hidden="true">
                <line
                  x1="12"
                  y1="6"
                  x2="12"
                  y2="30"
                  stroke={
                    phase === "to_api" && writer === "b"
                      ? "#c4f86b"
                      : phase === "to_peer" && writer === "a"
                        ? "#5ea0ff"
                        : "rgba(255,255,255,0.2)"
                  }
                  strokeWidth={
                    (phase === "to_api" && writer === "b") ||
                    (phase === "to_peer" && writer === "a")
                      ? "2"
                      : "1.2"
                  }
                  strokeDasharray="4 4"
                  className={
                    phase === "to_api" && writer === "b"
                      ? "animate-dash-flow-reverse"
                      : phase === "to_peer" && writer === "a"
                        ? "animate-dash-flow"
                        : undefined
                  }
                />
                <polygon
                  points="12,1 8.5,6 15.5,6"
                  fill={
                    phase === "to_api" && writer === "b"
                      ? "#c4f86b"
                      : "rgba(255,255,255,0.28)"
                  }
                />
                <polygon
                  points="12,35 8.5,30 15.5,30"
                  fill={
                    phase === "to_peer" && writer === "a"
                      ? "#5ea0ff"
                      : "rgba(255,255,255,0.28)"
                  }
                />
              </svg>
            </div>

            {renderClientCard(
              "b",
              "Sam's browser",
              clientBTodos,
              draftB,
              setDraftB
            )}
          </div>
        </div>
      </div>
    </section>
  );
}
