"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { SlipstreamMark } from "./slipstream-mark";

interface TodoItem {
  id: string;
  title: string;
  done: boolean;
  flash?: "local" | "remote";
}

type ClientId = "a" | "b";
type SyncPhase = "idle" | "backend" | "postgres" | "slipstream" | "to_peer";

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

interface Traffic {
  /** What the writing client sends to your backend. */
  request: string;
  /** What Slipstream streams to the other client (shortened). */
  update: string;
}

function shorten(title: string): string {
  return title.length > 16 ? `${title.slice(0, 15)}…` : title;
}

function toggleTraffic(id: string, done: boolean): Traffic {
  return {
    request: `PATCH /api/todos/${id}`,
    update: `update {"done":${done}}`,
  };
}

function addTraffic(title: string): Traffic {
  return {
    request: "POST /api/todos",
    update: `insert {"title":${JSON.stringify(shorten(title))}}`,
  };
}

function deleteTraffic(id: string): Traffic {
  return {
    request: `DELETE /api/todos/${id}`,
    update: `delete {"id":${id}}`,
  };
}

export function HeroSyncStage() {
  const [clientATodos, setClientATodos] = useState<TodoItem[]>(INITIAL_TODOS);
  const [clientBTodos, setClientBTodos] = useState<TodoItem[]>(INITIAL_TODOS);
  const [draftA, setDraftA] = useState("");
  const [draftB, setDraftB] = useState("");

  const [phase, setPhase] = useState<SyncPhase>("idle");
  const [writer, setWriter] = useState<ClientId>("a");
  const [traffic, setTraffic] = useState<Traffic | null>(null);
  const [clicking, setClicking] = useState<{
    client: ClientId;
    todoId?: string;
    kind: "toggle" | "add";
  } | null>(null);

  const nextIdRef = useRef(4);
  const autoTaskIdxRef = useRef(0);
  const todosRef = useRef<TodoItem[]>(INITIAL_TODOS);
  const peerTodosRef = useRef<TodoItem[]>(INITIAL_TODOS);
  const timersRef = useRef<number[]>([]);
  const userInteractedRef = useRef(false);
  const runRef = useRef(0);

  useEffect(() => {
    todosRef.current = clientATodos;
  }, [clientATodos]);

  useEffect(() => {
    peerTodosRef.current = clientBTodos;
  }, [clientBTodos]);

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
      nextTraffic: Traffic,
      apply: (list: TodoItem[], flash?: "local" | "remote") => TodoItem[]
    ) => {
      // The arrows follow the newest write; older writes still reach the peer.
      const run = ++runRef.current;
      const showPhase = (next: SyncPhase) => {
        if (runRef.current === run) setPhase(next);
      };

      const setSource = source === "a" ? setClientATodos : setClientBTodos;
      const setPeer = source === "a" ? setClientBTodos : setClientATodos;

      // 1. The writer updates instantly while its request goes up.
      setSource((prev) => apply(prev, "local"));
      setWriter(source);
      setTraffic(nextTraffic);
      setPhase("backend");

      // 2. The change passes through Postgres to Slipstream.
      schedule(() => showPhase("postgres"), 900);
      schedule(() => showPhase("slipstream"), 1300);

      // 3. The update streams down to the other client.
      schedule(() => showPhase("to_peer"), 1700);
      schedule(() => {
        setPeer((prev) => apply(prev, "remote"));
        setSource((prev) =>
          prev.map((t) => (t.flash ? { ...t, flash: undefined } : t))
        );
      }, 2100);

      // 4. Settle.
      schedule(() => {
        setPeer((prev) =>
          prev.map((t) => (t.flash ? { ...t, flash: undefined } : t))
        );
        showPhase("idle");
      }, 3500);
    },
    []
  );

  const handleToggle = useCallback(
    (source: ClientId, id: string, isAuto = false) => {
      if (!isAuto) userInteractedRef.current = true;
      const list = source === "a" ? todosRef.current : peerTodosRef.current;
      const done = !list.find((t) => t.id === id)?.done;
      syncMutation(source, toggleTraffic(id, done), (list, flash) =>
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

    syncMutation(source, addTraffic(title), (list, flash) =>
      [{ id, title, done: false, flash }, ...list].slice(0, 5)
    );
  };

  const handleDelete = (source: ClientId, id: string) => {
    userInteractedRef.current = true;
    syncMutation(source, deleteTraffic(id), (list) => list.filter((t) => t.id !== id));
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
          // Drop the demo's own text, but keep anything the visitor typed.
          const clearDemoDraft = (draft: string) =>
            draft === title ? "" : draft;
          if (source === "a") setDraftA(clearDemoDraft);
          else setDraftB(clearDemoDraft);
          return;
        }
        setClicking(null);
        if (source === "a") setDraftA("");
        else setDraftB("");
        const id = String(nextIdRef.current++);
        syncMutation(source, addTraffic(title), (list, flash) =>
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
    const interval = window.setInterval(runAutoInteraction, 5800);
    return () => {
      window.clearTimeout(initial);
      window.clearInterval(interval);
    };
  }, [runAutoInteraction]);

  const renderServerPart = (
    step: SyncPhase,
    icon: React.ReactNode,
    label: string
  ) => (
    <div className="flex items-center gap-2.5">
      <div
        className={`flex h-7 w-7 shrink-0 items-center justify-center border transition-colors duration-200 ${
          phase === step
            ? "border-[#5ea0ff] bg-[#1f69eb]/30"
            : "border-white/20 bg-[#040507]"
        }`}
      >
        {icon}
      </div>
      <span
        className={`text-xs font-medium whitespace-nowrap transition-colors duration-200 ${
          phase === step ? "text-[#7fb2ff]" : "text-white"
        }`}
      >
        {label}
      </span>
    </div>
  );

  /** Lights up as the change arrives at the step it points to. */
  const renderServerArrow = (step: SyncPhase) => (
    <svg
      viewBox="0 0 40 10"
      className="h-2.5 w-10 shrink-0"
      aria-hidden="true"
    >
      <line
        x1="0"
        y1="5"
        x2="32"
        y2="5"
        stroke={phase === step ? "#5ea0ff" : "rgba(255,255,255,0.22)"}
        strokeWidth={phase === step ? 2 : 1.2}
        strokeDasharray="4 4"
        className={phase === step ? "animate-dash-flow" : undefined}
      />
      <polygon
        points="39,5 32,1 32,9"
        fill={phase === step ? "#5ea0ff" : "rgba(255,255,255,0.38)"}
      />
    </svg>
  );

  const renderServerRow = () => (
    <div className="flex h-16 items-center justify-between border border-white/25 bg-[#080c12]/95 px-4 md:px-8">
      {renderServerPart(
        "backend",
        <svg
          viewBox="0 0 12 12"
          className="h-5 w-5"
          shapeRendering="crispEdges"
          aria-hidden="true"
        >
          {/* Pixel stacked server rack */}
          <rect x="1" y="1" width="10" height="4" fill="#a1a1aa" />
          <rect x="2" y="2" width="8" height="2" fill="#090d14" />
          <rect x="3" y="2" width="1" height="2" fill="#5ea0ff" />
          <rect x="6" y="3" width="3" height="1" fill="#71717a" />

          <rect x="1" y="7" width="10" height="4" fill="#a1a1aa" />
          <rect x="2" y="8" width="8" height="2" fill="#090d14" />
          <rect x="3" y="8" width="1" height="2" fill="#5ea0ff" />
          <rect x="6" y="9" width="3" height="1" fill="#71717a" />
        </svg>,
        "Your Backend"
      )}
      {renderServerArrow("postgres")}
      {renderServerPart(
        "postgres",
        <svg
          viewBox="0 0 12 12"
          className="h-5 w-5"
          shapeRendering="crispEdges"
          aria-hidden="true"
        >
          {/* Pixel database cylinder */}
          <rect x="3" y="1" width="6" height="1" fill="#5ea0ff" />
          <rect x="2" y="2" width="1" height="1" fill="#5ea0ff" />
          <rect x="3" y="2" width="6" height="1" fill="#1e3a5f" />
          <rect x="9" y="2" width="1" height="1" fill="#5ea0ff" />
          <rect x="2" y="3" width="8" height="1" fill="#5ea0ff" />
          <rect x="2" y="4" width="1" height="1" fill="#5ea0ff" />
          <rect x="3" y="4" width="6" height="1" fill="#0f233d" />
          <rect x="9" y="4" width="1" height="1" fill="#5ea0ff" />
          <rect x="2" y="5" width="8" height="1" fill="#5ea0ff" />
          <rect x="2" y="6" width="1" height="1" fill="#5ea0ff" />
          <rect x="3" y="6" width="6" height="1" fill="#0f233d" />
          <rect x="9" y="6" width="1" height="1" fill="#5ea0ff" />
          <rect x="2" y="7" width="8" height="1" fill="#5ea0ff" />
          <rect x="2" y="8" width="1" height="1" fill="#5ea0ff" />
          <rect x="3" y="8" width="6" height="1" fill="#0f233d" />
          <rect x="9" y="8" width="1" height="1" fill="#5ea0ff" />
          <rect x="2" y="9" width="8" height="1" fill="#5ea0ff" />
          <rect x="3" y="10" width="6" height="1" fill="#5ea0ff" />
        </svg>,
        "Postgres"
      )}
      {renderServerArrow("slipstream")}
      {renderServerPart(
        "slipstream",
        <SlipstreamMark className="h-6 w-6" />,
        "Slipstream"
      )}
    </div>
  );

  /** One line per client: requests travel up it, updates travel down it. */
  const renderWire = (id: ClientId) => {
    const sending = phase === "backend" && writer === id;
    const receiving = phase === "to_peer" && writer !== id;
    const active = sending || receiving;

    return (
      <div className="relative flex h-[72px] items-center justify-center">
        <svg
          viewBox="0 0 12 72"
          className="absolute inset-y-0 left-1/2 h-full w-3 -translate-x-1/2"
          aria-hidden="true"
        >
          <line
            x1="6"
            x2="6"
            y1={sending ? 72 : 0}
            y2={sending ? 0 : 72}
            stroke={active ? "#5ea0ff" : "rgba(255,255,255,0.22)"}
            strokeWidth={active ? 2 : 1.2}
            strokeDasharray="4 4"
            className={active ? "animate-dash-flow" : undefined}
          />
          {active ? (
            <polygon
              points={sending ? "6,0 1,8 11,8" : "6,72 1,64 11,64"}
              fill="#5ea0ff"
            />
          ) : null}
        </svg>
        {active && traffic ? (
          <div
            aria-hidden="true"
            className="relative border border-[#5ea0ff]/70 bg-[#0b1a33] px-2 py-1 font-mono text-[11px] leading-4 whitespace-nowrap text-[#b9d4ff]"
          >
            {sending ? traffic.request : traffic.update}
          </div>
        ) : null}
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
      (clicking?.client === id) || (phase === "backend" && writer === id);
    const isReceiving = phase === "to_peer" && writer !== id;

    return (
      <div
        className={`flex flex-col border bg-[#090d14]/95 transition-colors duration-200 ${
          isWriting || isReceiving ? "border-[#5ea0ff]" : "border-white/20"
        }`}
      >
        <div className="flex items-center justify-between border-b border-white/10 px-3.5 py-2.5">
          <div className="flex items-center gap-2 text-xs font-medium text-white">
            <span
              className={`inline-block h-2 w-2 rounded-full ${
                isWriting || isReceiving ? "bg-[#5ea0ff]" : "bg-emerald-400"
              }`}
            />
            <span>{name}</span>
          </div>
          <span
            className={`text-[11px] ${
              isWriting || isReceiving ? "text-[#7fb2ff]" : "text-zinc-500"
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
                ? "bg-[#1f69eb] text-white"
                : "text-zinc-300 hover:bg-[#1f69eb] hover:text-white"
            }`}
          >
            Add
            {clicking?.client === id && clicking.kind === "add" ? (
              <span
                className="pointer-events-none absolute -right-1 -bottom-2 z-20 flex items-center"
                aria-hidden="true"
              >
                <span className="absolute -top-1 -left-1 h-4 w-4 animate-ping rounded-full bg-[#5ea0ff]/75" />
                <svg
                  width="14"
                  height="14"
                  viewBox="0 0 16 16"
                  fill="none"
                  className="drop-shadow-[0_1px_2px_rgba(0,0,0,0.9)]"
                >
                  <path
                    d="M3 1.5L13 8.2L8.4 9.1L6.2 13.8L3 1.5Z"
                    fill="#5ea0ff"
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
                      ? "scale-[0.985] bg-[#1f69eb]/25 ring-1 ring-[#5ea0ff]/80"
                      : item.flash === "local" || item.flash === "remote"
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
                          ? "border-[#5ea0ff] bg-[#1f69eb]/35 text-[#7fb2ff]"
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
                          <span className="absolute -top-2 -left-2 h-5 w-5 animate-ping rounded-full bg-[#5ea0ff]/75" />
                          <svg
                            width="15"
                            height="15"
                            viewBox="0 0 16 16"
                            fill="none"
                            className="drop-shadow-[0_1px_2px_rgba(0,0,0,0.9)]"
                          >
                            <path
                              d="M3 1.5L13 8.2L8.4 9.1L6.2 13.8L3 1.5Z"
                              fill="#5ea0ff"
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
      className="prime-crosshair-grid relative w-full border-b border-white/15 text-white"
    >
      <div className="mx-auto grid max-w-[1440px] grid-cols-1 border-x border-white/10 lg:grid-cols-12">
        {/* LEFT HERO COLUMN */}
        <div className="flex flex-col justify-center p-7 sm:border-b sm:border-white/15 sm:p-10 lg:col-span-5 lg:border-r lg:border-b-0 xl:p-12">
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
              Stream live PostgreSQL tables to your React app—with built-in
              auth, row-level security, and optimistic updates. TypeScript &amp;
              Node 24, inspired by{" "}
              <a
                href="https://electric.ax"
                target="_blank"
                rel="noreferrer"
                className="whitespace-nowrap text-zinc-200 underline decoration-white/30 underline-offset-4 transition-colors hover:text-white hover:decoration-white"
              >
                ElectricSQL v1
              </a>
              .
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
                href="https://slipstream-ts-demo.vercel.app"
                target="_blank"
                rel="noreferrer"
                className="flex h-12 items-center gap-2 border border-l-0 border-white/25 bg-white/[0.03] px-5 font-mono text-xs tracking-[0.1em] text-[#c4f86b] transition-colors hover:bg-white/[0.09]"
              >
                <span>TRY LIVE DEMO</span>
                <span aria-hidden="true">↗</span>
              </a>
            </div>
          </div>
        </div>

        {/* RIGHT HERO COLUMN: 2-Device Todo Sync Demo (hidden on mobile) */}
        <div className="hidden flex-col justify-center p-6 sm:flex sm:p-10 lg:col-span-7 xl:p-12">
          <div className="mb-4 flex flex-wrap items-center justify-between gap-2 text-xs text-zinc-400">
            <span className="font-medium text-zinc-200">
              Try it — edit either list
            </span>
            <span className="inline-flex items-center gap-1.5 border border-[#5ea0ff]/50 bg-[#1f69eb]/15 px-2.5 py-1 font-mono text-[11px] font-medium tracking-[0.06em] text-[#9ec5ff] uppercase">
              <span className="h-1.5 w-1.5 rounded-full bg-[#5ea0ff]" />
              <span>Slowed down to visualize</span>
            </span>
          </div>

          <div>
            {renderServerRow()}
            <div className="grid grid-cols-2 gap-4" aria-hidden="true">
              {renderWire("a")}
              {renderWire("b")}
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
        </div>
      </div>
    </section>
  );
}
