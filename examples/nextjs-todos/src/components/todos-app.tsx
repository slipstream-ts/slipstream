"use client";

import * as React from "react";
import { Shape, ShapeStream } from "@electric-sql/client";
import {
  CheckCircle2,
  CircleDot,
  Command,
  Flame,
  Layers,
  Moon,
  Plus,
  RotateCcw,
  Sparkles,
  Sun,
  Tag,
  Trash2,
  Zap,
} from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { Checkbox } from "@/components/ui/checkbox";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuLabel,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { Input } from "@/components/ui/input";
import { Progress } from "@/components/ui/progress";
import { Tabs, TabsList, TabsTrigger } from "@/components/ui/tabs";
import type { Todo, TodoPriority, TodoTag } from "@/lib/types";
import { cn } from "@/lib/utils";

const PRIORITIES: {
  value: TodoPriority;
  label: string;
  dotClass: string;
}[] = [
  { value: "high", label: "High", dotClass: "bg-rose-500" },
  { value: "medium", label: "Medium", dotClass: "bg-amber-500" },
  { value: "low", label: "Low", dotClass: "bg-zinc-400 dark:bg-zinc-500" },
];

const TAGS: TodoTag[] = ["Engine", "Infra", "Design", "Docs"];

const TAG_STYLES: Record<TodoTag, string> = {
  Engine:
    "border-emerald-500/20 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300",
  Infra:
    "border-sky-500/20 bg-sky-500/10 text-sky-700 dark:text-sky-300",
  Design:
    "border-violet-500/20 bg-violet-500/10 text-violet-700 dark:text-violet-300",
  Docs:
    "border-amber-500/20 bg-amber-500/10 text-amber-700 dark:text-amber-300",
};

function coerceTodo(raw: Record<string, unknown>): Todo {
  const completed =
    raw.completed === true ||
    raw.completed === "true" ||
    raw.completed === "t" ||
    raw.completed === 1 ||
    raw.completed === "1";
  const p = raw.priority;
  const t = raw.tag;
  return {
    id: String(raw.id),
    title: String(raw.title ?? ""),
    completed,
    priority: p === "low" || p === "medium" || p === "high" ? p : "medium",
    tag:
      t === "Engine" || t === "Infra" || t === "Design" || t === "Docs"
        ? t
        : "Engine",
    created_at: String(raw.created_at ?? new Date().toISOString()),
  };
}

function formatRelativeTime(iso: string): string {
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return "now";
  const diffSec = Math.max(0, Math.floor((Date.now() - ts) / 1000));
  if (diffSec < 45) return "just now";
  const mins = Math.floor(diffSec / 60);
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.floor(mins / 60);
  if (hrs < 24) return `${hrs}h ago`;
  return `${Math.floor(hrs / 24)}d ago`;
}

interface SyncState {
  status: "connecting" | "live" | "error";
  offset: string;
  handle?: string;
  pulseKey: number;
  errorMessage?: string;
}

type TodoPatch = Partial<
  Pick<Todo, "title" | "completed" | "priority" | "tag">
>;

function applyPatch(base: Todo, patch: TodoPatch): Todo {
  return {
    ...base,
    title: patch.title !== undefined ? patch.title : base.title,
    completed: patch.completed !== undefined ? patch.completed : base.completed,
    priority: patch.priority !== undefined ? patch.priority : base.priority,
    tag: patch.tag !== undefined ? patch.tag : base.tag,
  };
}

export function TodosApp({
  initialTodos,
  electricUrl,
}: {
  initialTodos: Todo[];
  electricUrl?: string;
}) {
  const [serverTodos, setServerTodos] = React.useState<Todo[]>(initialTodos);
  const [optimisticPatches, setOptimisticPatches] = React.useState<
    Record<string, TodoPatch | null>
  >({});
  const [optimisticAdds, setOptimisticAdds] = React.useState<Todo[]>([]);

  const [title, setTitle] = React.useState("");
  const [priority, setPriority] = React.useState<TodoPriority>("medium");
  const [tag, setTag] = React.useState<TodoTag>("Engine");
  const [filterTab, setFilterTab] = React.useState<
    "all" | "active" | "completed"
  >("all");
  const [activeTagFilter, setActiveTagFilter] = React.useState<TodoTag | "all">(
    "all"
  );
  const [editingId, setEditingId] = React.useState<string | null>(null);
  const [editingTitle, setEditingTitle] = React.useState("");
  const [isResetting, setIsResetting] = React.useState(false);
  const [isDark, setIsDark] = React.useState(false);
  const [sync, setSync] = React.useState<SyncState>({
    status: "connecting",
    offset: "-1",
    pulseKey: 0,
  });

  const inputRef = React.useRef<HTMLInputElement>(null);

  // Sync theme state on mount
  React.useEffect(() => {
    setIsDark(document.documentElement.classList.contains("dark"));
  }, []);

  // Cmd/Ctrl + K focuses task composer
  React.useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        inputRef.current?.focus();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  // Connect @electric-sql/client ShapeStream -> electric-ts
  React.useEffect(() => {
    const controller = new AbortController();
    const resolvedUrl =
      electricUrl ??
      (typeof window !== "undefined"
        ? `${window.location.origin}/api/shape`
        : "http://127.0.0.1:3001/v1/shape");

    const stream = new ShapeStream<Todo>({
      url: resolvedUrl,
      params: { table: "todos" },
      liveSse: true,
      signal: controller.signal,
      onError: (err) => {
        setSync((prev) => ({
          ...prev,
          status: "error",
          errorMessage: err instanceof Error ? err.message : String(err),
        }));
      },
    });

    const shape = new Shape<Todo>(stream);

    const applySnapshot = (rawRows: Todo[]) => {
      const normalized = rawRows.map((r) => coerceTodo(r));
      setServerTodos(normalized);
      // Clear optimistic adds/patches that have arrived from WAL
      const seenIds = new Set(normalized.map((t) => t.id));
      setOptimisticAdds((prev) =>
        prev.length === 0 ? prev : prev.filter((t) => !seenIds.has(t.id))
      );
      setOptimisticPatches((prev) => {
        if (Object.keys(prev).length === 0) return prev;
        const next: Record<string, TodoPatch | null> = {};
        for (const [id, patch] of Object.entries(prev)) {
          const serverRow = normalized.find((r) => r.id === id);
          if (patch === null) {
            if (serverRow) next[id] = null;
          } else if (serverRow) {
            const matches = Object.entries(patch).every(
              ([k, v]) => serverRow[k as keyof Todo] === v
            );
            if (!matches) next[id] = patch;
          }
        }
        return next;
      });
      setSync((prev) => ({
        status: "live",
        offset: shape.lastOffset,
        handle: shape.handle,
        pulseKey: prev.pulseKey + 1,
      }));
    };

    const unsubscribe = shape.subscribe(({ rows }) => {
      applySnapshot(rows);
    });

    void shape.rows
      .then((rows) => {
        if (!controller.signal.aborted) {
          applySnapshot(rows);
        }
      })
      .catch(() => {});

    return () => {
      unsubscribe();
      controller.abort();
    };
  }, [electricUrl]);

  const toggleTheme = () => {
    const next = !isDark;
    setIsDark(next);
    document.documentElement.classList.toggle("dark", next);
    try {
      localStorage.setItem("electric-todos-theme", next ? "dark" : "light");
    } catch {
      // ignore storage restrictions
    }
  };

  // Merge server WAL state + in-flight optimistic mutations, sorted newest first
  const todos = React.useMemo(() => {
    const byId = new Map<string, Todo>();
    for (const item of serverTodos) {
      const patch = optimisticPatches[item.id];
      if (patch === null) continue;
      byId.set(item.id, patch ? applyPatch(item, patch) : item);
    }
    for (const added of optimisticAdds) {
      if (!byId.has(added.id) && optimisticPatches[added.id] !== null) {
        const patch = optimisticPatches[added.id];
        byId.set(added.id, patch ? applyPatch(added, patch) : added);
      }
    }
    return Array.from(byId.values()).toSorted((a, b) =>
      b.created_at.localeCompare(a.created_at)
    );
  }, [serverTodos, optimisticPatches, optimisticAdds]);

  const counts = React.useMemo(() => {
    let completed = 0;
    for (const t of todos) {
      if (t.completed) completed++;
    }
    const total = todos.length;
    const active = total - completed;
    const pct = total === 0 ? 0 : Math.round((completed / total) * 100);
    return { total, active, completed, pct };
  }, [todos]);

  const visibleTodos = React.useMemo(() => {
    return todos.filter((t) => {
      if (filterTab === "active" && t.completed) return false;
      if (filterTab === "completed" && !t.completed) return false;
      if (activeTagFilter !== "all" && t.tag !== activeTagFilter) return false;
      return true;
    });
  }, [todos, filterTab, activeTagFilter]);

  async function handleAddTodo(e: React.FormEvent) {
    e.preventDefault();
    const trimmed = title.trim();
    if (!trimmed) return;

    const tempId = `optimistic-${Date.now()}`;
    const optimisticTodo: Todo = {
      id: tempId,
      title: trimmed,
      completed: false,
      priority,
      tag,
      created_at: new Date().toISOString(),
    };

    setTitle("");
    setOptimisticAdds((prev) => [optimisticTodo, ...prev]);

    try {
      const res = await fetch("/api/todos", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ title: trimmed, priority, tag }),
      });
      if (res.ok) {
        const data = (await res.json()) as { todo: Todo };
        setOptimisticAdds((prev) =>
          prev.map((item) => (item.id === tempId ? data.todo : item))
        );
      } else {
        setOptimisticAdds((prev) => prev.filter((item) => item.id !== tempId));
      }
    } catch {
      setOptimisticAdds((prev) => prev.filter((item) => item.id !== tempId));
    }
  }

  async function handleToggle(todo: Todo) {
    const nextCompleted = !todo.completed;
    setOptimisticPatches((prev) => ({
      ...prev,
      [todo.id]: { ...prev[todo.id], completed: nextCompleted },
    }));

    try {
      await fetch(`/api/todos/${encodeURIComponent(todo.id)}`, {
        method: "PATCH",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ completed: nextCompleted }),
      });
    } catch {
      setOptimisticPatches((prev) => {
        const copy = { ...prev };
        delete copy[todo.id];
        return copy;
      });
    }
  }

  async function handlePriorityChange(todo: Todo, nextPriority: TodoPriority) {
    setOptimisticPatches((prev) => ({
      ...prev,
      [todo.id]: { ...prev[todo.id], priority: nextPriority },
    }));
    await fetch(`/api/todos/${encodeURIComponent(todo.id)}`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ priority: nextPriority }),
    });
  }

  async function handleSaveEdit(todo: Todo) {
    const trimmed = editingTitle.trim();
    setEditingId(null);
    if (!trimmed || trimmed === todo.title) return;

    setOptimisticPatches((prev) => ({
      ...prev,
      [todo.id]: { ...prev[todo.id], title: trimmed },
    }));
    await fetch(`/api/todos/${encodeURIComponent(todo.id)}`, {
      method: "PATCH",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ title: trimmed }),
    });
  }

  async function handleDelete(id: string) {
    setOptimisticPatches((prev) => ({ ...prev, [id]: null }));
    await fetch(`/api/todos/${encodeURIComponent(id)}`, {
      method: "DELETE",
    });
  }

  async function handleClearCompleted() {
    const completedIds = todos.filter((t) => t.completed).map((t) => t.id);
    if (completedIds.length === 0) return;

    setOptimisticPatches((prev) => {
      const next = { ...prev };
      for (const id of completedIds) next[id] = null;
      return next;
    });
    await fetch("/api/todos", { method: "DELETE" });
  }

  async function handleResetSeed() {
    setIsResetting(true);
    try {
      const res = await fetch("/api/todos/reset", { method: "POST" });
      if (res.ok) {
        const data = (await res.json()) as { todos: Todo[] };
        setOptimisticAdds([]);
        setOptimisticPatches({});
        setServerTodos(data.todos);
      }
    } finally {
      setIsResetting(false);
    }
  }

  const currentPriorityMeta =
    PRIORITIES.find((p) => p.value === priority) ?? PRIORITIES[1]!;

  return (
    <div className="relative min-h-screen overflow-x-hidden">
      {/* Subtle radial & grid surface wash */}
      <div
        aria-hidden="true"
        className="pointer-events-none fixed inset-0 -z-10 bg-[radial-gradient(ellipse_80%_50%_at_50%_-15%,rgba(16,185,129,0.09),transparent)] dark:bg-[radial-gradient(ellipse_80%_50%_at_50%_-15%,rgba(16,185,129,0.14),transparent)]"
      />

      <main className="mx-auto flex max-w-2xl flex-col gap-6 px-4 py-10 sm:px-6 sm:py-16">
        {/* Top bar */}
        <header className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2.5">
            <div className="bg-primary text-primary-foreground flex size-8 items-center justify-center rounded-lg shadow-xs">
              <Zap className="size-4 fill-current" />
            </div>
            <div className="flex flex-col">
              <div className="flex items-center gap-2">
                <span className="text-sm font-semibold tracking-tight">
                  electric-ts
                </span>
                <span className="text-muted-foreground/50 text-xs">/</span>
                <span className="text-muted-foreground text-xs font-medium">
                  nextjs-todos
                </span>
              </div>
              <span className="text-muted-foreground text-[11px]">
                Zero-dependency Postgres WAL sync engine
              </span>
            </div>
          </div>

          <div className="flex items-center gap-2">
            {/* Live Sync Status Pill */}
            <div
              data-testid="sync-status-pill"
              className="bg-card/80 flex items-center gap-2 rounded-full border px-3 py-1 text-xs shadow-2xs backdrop-blur-xs"
            >
              <span className="relative flex size-2">
                {sync.status === "live" ? (
                  <span
                    key={sync.pulseKey}
                    className="absolute inline-flex h-full w-full animate-ping rounded-full bg-emerald-400 opacity-75"
                  />
                ) : null}
                <span
                  className={cn(
                    "relative inline-flex size-2 rounded-full",
                    sync.status === "live"
                      ? "bg-emerald-500"
                      : sync.status === "error"
                        ? "bg-rose-500"
                        : "bg-amber-500"
                  )}
                />
              </span>
              <span className="font-medium">
                {sync.status === "live"
                  ? "Live"
                  : sync.status === "error"
                    ? "Offline"
                    : "Syncing"}
              </span>
              <span className="text-muted-foreground font-mono text-[11px]">
                {sync.offset}
              </span>
            </div>

            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={handleResetSeed}
              disabled={isResetting}
              title="Reset sample tasks"
              className="h-7 gap-1.5 rounded-full px-2.5 text-xs"
            >
              <RotateCcw
                className={cn("size-3", isResetting && "animate-spin")}
              />
              <span className="hidden sm:inline">Reset</span>
            </Button>

            <Button
              type="button"
              variant="outline"
              size="icon"
              onClick={toggleTheme}
              aria-label="Toggle color theme"
              className="size-7 rounded-full"
            >
              {isDark ? (
                <Sun className="size-3.5" />
              ) : (
                <Moon className="size-3.5" />
              )}
            </Button>
          </div>
        </header>

        {/* Main Tasks Card */}
        <Card className="border-border/80 overflow-hidden shadow-sm">
          <CardHeader className="border-border/60 bg-muted/20 border-b pb-5">
            <div className="flex items-start justify-between gap-4">
              <div className="space-y-1">
                <CardTitle className="text-xl font-semibold tracking-tight">
                  Workspace Tasks
                </CardTitle>
                <CardDescription className="text-xs sm:text-sm">
                  Streamed straight from Postgres logical replication into{" "}
                  <code className="bg-muted text-foreground rounded px-1 py-0.5 font-mono text-[11px]">
                    @electric-sql/client
                  </code>
                </CardDescription>
              </div>

              <div className="text-right">
                <div className="font-mono text-lg font-semibold tabular-nums">
                  {counts.pct}%
                </div>
                <div className="text-muted-foreground text-[11px] tabular-nums">
                  {counts.completed} of {counts.total} done
                </div>
              </div>
            </div>

            <Progress value={counts.pct} className="mt-3" />
          </CardHeader>

          <CardContent className="flex flex-col gap-5 pt-5">
            {/* Quick-Add Form */}
            <form onSubmit={handleAddTodo} className="flex flex-col gap-2.5">
              <div className="flex items-center gap-2">
                <div className="relative flex-1">
                  <Plus className="text-muted-foreground pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2" />
                  <Input
                    ref={inputRef}
                    value={title}
                    onChange={(e) => setTitle(e.target.value)}
                    placeholder="Add a task and watch it sync live…"
                    className="h-10 pr-14 pl-9 text-sm"
                    data-testid="new-todo-input"
                  />
                  <kbd className="bg-muted text-muted-foreground pointer-events-none absolute top-1/2 right-2.5 hidden -translate-y-1/2 items-center gap-0.5 rounded border px-1.5 py-0.5 font-mono text-[10px] font-medium sm:inline-flex">
                    <Command className="size-2.5" />K
                  </kbd>
                </div>

                <Button
                  type="submit"
                  disabled={!title.trim()}
                  className="h-10 px-4"
                  data-testid="add-todo-button"
                >
                  Add
                </Button>
              </div>

              {/* Composer metadata selectors */}
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="flex items-center gap-1.5">
                  <DropdownMenu>
                    <DropdownMenuTrigger asChild>
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="h-7 gap-1.5 rounded-md px-2.5 text-xs font-normal"
                      >
                        <span
                          className={cn(
                            "size-2 rounded-full",
                            currentPriorityMeta.dotClass
                          )}
                        />
                        <span>{currentPriorityMeta.label}</span>
                      </Button>
                    </DropdownMenuTrigger>
                    <DropdownMenuContent align="start">
                      <DropdownMenuLabel>Priority</DropdownMenuLabel>
                      <DropdownMenuRadioGroup
                        value={priority}
                        onValueChange={(v) => setPriority(v as TodoPriority)}
                      >
                        {PRIORITIES.map((p) => (
                          <DropdownMenuRadioItem key={p.value} value={p.value}>
                            <span
                              className={cn("size-2 rounded-full", p.dotClass)}
                            />
                            {p.label}
                          </DropdownMenuRadioItem>
                        ))}
                      </DropdownMenuRadioGroup>
                    </DropdownMenuContent>
                  </DropdownMenu>

                  <DropdownMenu>
                    <DropdownMenuTrigger asChild>
                      <Button
                        type="button"
                        variant="outline"
                        size="sm"
                        className="h-7 gap-1.5 rounded-md px-2.5 text-xs font-normal"
                      >
                        <Tag className="text-muted-foreground size-3" />
                        <span>{tag}</span>
                      </Button>
                    </DropdownMenuTrigger>
                    <DropdownMenuContent align="start">
                      <DropdownMenuLabel>Category</DropdownMenuLabel>
                      <DropdownMenuRadioGroup
                        value={tag}
                        onValueChange={(v) => setTag(v as TodoTag)}
                      >
                        {TAGS.map((t) => (
                          <DropdownMenuRadioItem key={t} value={t}>
                            {t}
                          </DropdownMenuRadioItem>
                        ))}
                      </DropdownMenuRadioGroup>
                    </DropdownMenuContent>
                  </DropdownMenu>
                </div>

                <span className="text-muted-foreground hidden text-[11px] sm:inline">
                  Double-click any task title to edit inline
                </span>
              </div>
            </form>

            {/* Filter Tabs & Tag Filter Pills */}
            <div className="flex flex-wrap items-center justify-between gap-2">
              <Tabs
                value={filterTab}
                onValueChange={(v) =>
                  setFilterTab(v as "all" | "active" | "completed")
                }
              >
                <TabsList>
                  <TabsTrigger value="all">
                    All
                    <span className="text-muted-foreground ml-1 font-mono text-[11px] tabular-nums">
                      {counts.total}
                    </span>
                  </TabsTrigger>
                  <TabsTrigger value="active">
                    Active
                    <span className="text-muted-foreground ml-1 font-mono text-[11px] tabular-nums">
                      {counts.active}
                    </span>
                  </TabsTrigger>
                  <TabsTrigger value="completed">
                    Done
                    <span className="text-muted-foreground ml-1 font-mono text-[11px] tabular-nums">
                      {counts.completed}
                    </span>
                  </TabsTrigger>
                </TabsList>
              </Tabs>

              <div className="flex flex-wrap items-center gap-1">
                {(["all", ...TAGS] as const).map((item) => {
                  const selected = activeTagFilter === item;
                  return (
                    <button
                      key={item}
                      type="button"
                      onClick={() => setActiveTagFilter(item)}
                      className={cn(
                        "cursor-pointer rounded-md px-2 py-1 text-[11px] font-medium transition-colors",
                        selected
                          ? "bg-secondary text-secondary-foreground"
                          : "text-muted-foreground hover:text-foreground hover:bg-muted/60"
                      )}
                    >
                      {item === "all" ? "All tags" : item}
                    </button>
                  );
                })}
              </div>
            </div>

            {/* Todo Rows */}
            <div
              data-testid="todos-list"
              className="border-border/70 bg-background/40 divide-border/60 divide-y overflow-hidden rounded-lg border"
            >
              {visibleTodos.length === 0 ? (
                <div className="flex flex-col items-center justify-center gap-2 px-6 py-12 text-center">
                  <div className="bg-muted flex size-9 items-center justify-center rounded-full">
                    {filterTab === "completed" ? (
                      <CircleDot className="text-muted-foreground size-4" />
                    ) : (
                      <CheckCircle2 className="text-muted-foreground size-4" />
                    )}
                  </div>
                  <p className="text-sm font-medium">
                    {filterTab === "completed"
                      ? "No completed tasks yet"
                      : filterTab === "active"
                        ? "All caught up"
                        : "No matching tasks"}
                  </p>
                  <p className="text-muted-foreground max-w-xs text-xs">
                    {activeTagFilter !== "all"
                      ? `No tasks tagged "${activeTagFilter}" in this view.`
                      : "Add a new task above or reset the seeded workspace tasks."}
                  </p>
                </div>
              ) : (
                visibleTodos.map((todo) => {
                  const priorityMeta =
                    PRIORITIES.find((p) => p.value === todo.priority) ??
                    PRIORITIES[1]!;
                  const isEditing = editingId === todo.id;

                  return (
                    <div
                      key={todo.id}
                      data-testid="todo-item"
                      className={cn(
                        "group hover:bg-muted/35 flex items-center gap-3 px-3.5 py-3 transition-colors",
                        todo.completed && "bg-muted/15"
                      )}
                    >
                      <Checkbox
                        checked={todo.completed}
                        onCheckedChange={() => void handleToggle(todo)}
                        aria-label={`Mark "${todo.title}" as ${
                          todo.completed ? "incomplete" : "complete"
                        }`}
                      />

                      <div className="min-w-0 flex-1">
                        {isEditing ? (
                          <Input
                            autoFocus
                            value={editingTitle}
                            onChange={(e) => setEditingTitle(e.target.value)}
                            onBlur={() => void handleSaveEdit(todo)}
                            onKeyDown={(e) => {
                              if (e.key === "Enter") {
                                void handleSaveEdit(todo);
                              } else if (e.key === "Escape") {
                                setEditingId(null);
                              }
                            }}
                            className="h-7 px-2 text-sm"
                          />
                        ) : (
                          <p
                            onDoubleClick={() => {
                              setEditingId(todo.id);
                              setEditingTitle(todo.title);
                            }}
                            className={cn(
                              "truncate text-sm font-medium transition-colors select-none",
                              todo.completed &&
                                "text-muted-foreground line-through decoration-zinc-400/70"
                            )}
                          >
                            {todo.title}
                          </p>
                        )}
                      </div>

                      <div className="flex shrink-0 items-center gap-2">
                        <Badge
                          variant="outline"
                          className={cn(
                            "hidden rounded-md px-1.5 py-0 text-[10px] font-medium sm:inline-flex",
                            TAG_STYLES[todo.tag]
                          )}
                        >
                          {todo.tag}
                        </Badge>

                        <DropdownMenu>
                          <DropdownMenuTrigger asChild>
                            <button
                              type="button"
                              title={`Priority: ${priorityMeta.label}`}
                              className="hover:bg-muted flex size-6 cursor-pointer items-center justify-center rounded-md transition-colors"
                            >
                              <span
                                className={cn(
                                  "size-2 rounded-full",
                                  priorityMeta.dotClass
                                )}
                              />
                            </button>
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end">
                            <DropdownMenuLabel>Priority</DropdownMenuLabel>
                            <DropdownMenuRadioGroup
                              value={todo.priority}
                              onValueChange={(v) =>
                                void handlePriorityChange(
                                  todo,
                                  v as TodoPriority
                                )
                              }
                            >
                              {PRIORITIES.map((p) => (
                                <DropdownMenuRadioItem
                                  key={p.value}
                                  value={p.value}
                                >
                                  <span
                                    className={cn(
                                      "size-2 rounded-full",
                                      p.dotClass
                                    )}
                                  />
                                  {p.label}
                                </DropdownMenuRadioItem>
                              ))}
                            </DropdownMenuRadioGroup>
                          </DropdownMenuContent>
                        </DropdownMenu>

                        <span className="text-muted-foreground hidden w-14 text-right font-mono text-[11px] tabular-nums md:inline-block">
                          {formatRelativeTime(todo.created_at)}
                        </span>

                        <Button
                          type="button"
                          variant="ghost"
                          size="icon"
                          onClick={() => void handleDelete(todo.id)}
                          aria-label={`Delete "${todo.title}"`}
                          className="text-muted-foreground hover:text-destructive size-7 opacity-70 transition-opacity group-hover:opacity-100 sm:opacity-0"
                        >
                          <Trash2 className="size-3.5" />
                        </Button>
                      </div>
                    </div>
                  );
                })
              )}
            </div>

            {/* Footer bar inside Card */}
            <div className="text-muted-foreground flex flex-wrap items-center justify-between gap-2 pt-1 text-xs">
              <div className="flex items-center gap-2 font-mono text-[11px]">
                <Layers className="size-3.5 shrink-0" />
                <span>GET /v1/shape?table=todos</span>
                {sync.handle ? (
                  <span className="text-muted-foreground/70 hidden sm:inline">
                    · handle {sync.handle.slice(0, 12)}
                  </span>
                ) : null}
              </div>

              {counts.completed > 0 ? (
                <button
                  type="button"
                  onClick={() => void handleClearCompleted()}
                  className="text-muted-foreground hover:text-foreground cursor-pointer text-xs underline-offset-4 transition-colors hover:underline"
                >
                  Clear completed ({counts.completed})
                </button>
              ) : (
                <span className="inline-flex items-center gap-1 text-[11px]">
                  <Sparkles className="size-3" />
                  Open a second tab to watch live WAL sync
                </span>
              )}
            </div>
          </CardContent>
        </Card>

        {/* Subtle architectural callout */}
        <footer className="text-muted-foreground flex flex-wrap items-center justify-between gap-2 px-1 text-[11px]">
          <span className="inline-flex items-center gap-1.5">
            <Flame className="size-3 text-emerald-500" />
            Mutations write to Postgres via{" "}
            <code className="font-mono">/api/todos</code>; updates stream back
            via <code className="font-mono">electric-ts</code> SSE.
          </span>
          <span className="font-mono">Node 24 · node:sqlite · shadcn/ui</span>
        </footer>
      </main>
    </div>
  );
}
