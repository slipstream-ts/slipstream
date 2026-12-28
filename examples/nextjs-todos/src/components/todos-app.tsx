"use client";

import * as React from "react";
import { useLiveQuery } from "@tanstack/react-db";
import {
  Check,
  CheckCircle2,
  CircleDot,
  Command,
  Flame,
  Layers,
  Lock,
  Moon,
  Plus,
  RotateCcw,
  Share2,
  Sparkles,
  Sun,
  Tag,
  Trash2,
  X,
  Zap,
} from "lucide-react";
import { resetTodosSeedAction } from "@/app/actions/todos";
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
import {
  TodoPriority,
  TodoTag,
  type Todo,
} from "@/generated/prisma/browser";
import {
  createTodosCollection,
  type SyncStatusSnapshot,
  type TodosCollection,
} from "@/lib/collections";
import { MAX_TITLE_LENGTH } from "@/lib/rate-limit";
import { cn } from "@/lib/utils";

const PRIORITIES: {
  value: TodoPriority;
  label: string;
  dotClass: string;
}[] = [
  { value: TodoPriority.high, label: "High", dotClass: "bg-rose-500" },
  { value: TodoPriority.medium, label: "Medium", dotClass: "bg-amber-500" },
  {
    value: TodoPriority.low,
    label: "Low",
    dotClass: "bg-zinc-400 dark:bg-zinc-500",
  },
];

const TAGS: TodoTag[] = [
  TodoTag.Engine,
  TodoTag.Infra,
  TodoTag.Design,
  TodoTag.Docs,
];

const TAG_DOT_STYLES: Record<TodoTag, string> = {
  Engine: "bg-emerald-500",
  Infra: "bg-sky-500",
  Design: "bg-violet-500",
  Docs: "bg-amber-500",
};

const TAG_STYLES: Record<TodoTag, string> = {
  Engine:
    "border-emerald-500/20 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300",
  Infra: "border-sky-500/20 bg-sky-500/10 text-sky-700 dark:text-sky-300",
  Design:
    "border-violet-500/20 bg-violet-500/10 text-violet-700 dark:text-violet-300",
  Docs: "border-amber-500/20 bg-amber-500/10 text-amber-700 dark:text-amber-300",
};

function toMillis(date: Date | string): number {
  return date instanceof Date ? date.getTime() : Date.parse(String(date));
}

function formatRelativeTime(date: Date | string): string {
  const ts = toMillis(date);
  if (Number.isNaN(ts)) return "now";
  const diffSec = Math.max(0, Math.floor((Date.now() - ts) / 1000));
  if (diffSec < 45) return "just now";
  const mins = Math.floor(diffSec / 60);
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.floor(mins / 60);
  if (hrs < 24) return `${hrs}h ago`;
  return `${Math.floor(hrs / 24)}d ago`;
}

export function TodosApp({
  initialTodos,
  listId,
  listToken,
  slipstreamUrl,
}: {
  initialTodos: Todo[];
  listId: string;
  listToken: string;
  slipstreamUrl: string;
}) {
  const [collection, setCollection] = React.useState<TodosCollection | null>(
    null
  );
  const [sync, setSync] = React.useState<SyncStatusSnapshot>({
    status: "connecting",
    pulseKey: 0,
  });

  React.useEffect(() => {
    const col = createTodosCollection({
      slipstreamUrl,
      listId,
      listToken,
      onSyncActivity: (patch) => {
        setSync((prev) => ({
          ...prev,
          ...patch,
          pulseKey: prev.pulseKey + 1,
        }));
      },
    });
    setCollection(col);
    return () => {
      void col.cleanup();
    };
  }, [slipstreamUrl, listId, listToken]);

  if (!collection) {
    return (
      <TodosSurface
        todos={initialTodos}
        listId={listId}
        listToken={listToken}
        sync={sync}
        isInteractive={false}
        onAdd={() => {}}
        onToggle={() => {}}
        onPriorityChange={() => {}}
        onTagChange={() => {}}
        onSaveTitle={() => {}}
        onDelete={() => {}}
        onClearCompleted={() => {}}
        onResetSeed={async () => {}}
      />
    );
  }

  return (
    <LiveTodosBridge
      key={`${slipstreamUrl}:${listId}`}
      collection={collection}
      initialTodos={initialTodos}
      listId={listId}
      listToken={listToken}
      sync={sync}
      onSyncUpdate={(patch) =>
        setSync((prev) => ({
          ...prev,
          ...patch,
          pulseKey: prev.pulseKey + 1,
        }))
      }
    />
  );
}

function LiveTodosBridge({
  collection,
  initialTodos,
  listId,
  listToken,
  sync,
  onSyncUpdate,
}: {
  collection: TodosCollection;
  initialTodos: Todo[];
  listId: string;
  listToken: string;
  sync: SyncStatusSnapshot;
  onSyncUpdate: (patch: Partial<SyncStatusSnapshot>) => void;
}) {
  const { data: liveRows, isReady } = useLiveQuery({
    queryKey: ["todos", listId],
    query: (q) => q.from({ todo: collection }),
  });

  React.useEffect(() => {
    if (isReady && sync.status === "connecting") {
      onSyncUpdate({ status: "live" });
    }
  }, [isReady, sync.status, onSyncUpdate]);

  const todos = isReady ? liveRows : initialTodos;

  return (
    <TodosSurface
      todos={todos}
      listId={listId}
      listToken={listToken}
      sync={isReady && sync.status === "connecting" ? { ...sync, status: "live" } : sync}
      isInteractive={isReady}
      onAdd={(input) => {
        collection.insert({
          id: crypto.randomUUID(),
          list_id: listId,
          title: input.title,
          completed: false,
          priority: input.priority,
          tag: input.tag,
          created_at: new Date(),
        });
      }}
      onToggle={(todo) => {
        collection.update(todo.id, (draft) => {
          draft.completed = !draft.completed;
        });
      }}
      onPriorityChange={(todo, nextPriority) => {
        collection.update(todo.id, (draft) => {
          draft.priority = nextPriority;
        });
      }}
      onTagChange={(todo, nextTag) => {
        collection.update(todo.id, (draft) => {
          draft.tag = nextTag;
        });
      }}
      onSaveTitle={(todo, nextTitle) => {
        collection.update(todo.id, (draft) => {
          draft.title = nextTitle;
        });
      }}
      onDelete={(id) => {
        collection.delete(id);
      }}
      onClearCompleted={(completedIds) => {
        if (completedIds.length > 0) {
          collection.delete(completedIds);
        }
      }}
      onResetSeed={async () => {
        const result = await resetTodosSeedAction(listToken);
        await collection.utils.awaitTxId(result.txid);
        onSyncUpdate({ status: "live", txid: result.txid });
      }}
    />
  );
}

function TodosSurface({
  todos: rawTodos,
  listId,
  listToken,
  sync,
  isInteractive,
  onAdd,
  onToggle,
  onPriorityChange,
  onTagChange,
  onSaveTitle,
  onDelete,
  onClearCompleted,
  onResetSeed,
}: {
  todos: Todo[];
  listId: string;
  listToken: string;
  sync: SyncStatusSnapshot;
  isInteractive: boolean;
  onAdd: (input: {
    title: string;
    priority: TodoPriority;
    tag: TodoTag;
  }) => void;
  onToggle: (todo: Todo) => void;
  onPriorityChange: (todo: Todo, priority: TodoPriority) => void;
  onTagChange: (todo: Todo, tag: TodoTag) => void;
  onSaveTitle: (todo: Todo, title: string) => void;
  onDelete: (id: string) => void;
  onClearCompleted: (completedIds: string[]) => void;
  onResetSeed: () => Promise<void>;
}) {
  const [title, setTitle] = React.useState("");
  const [priority, setPriority] = React.useState<TodoPriority>(
    TodoPriority.medium
  );
  const [tag, setTag] = React.useState<TodoTag>(TodoTag.Engine);
  const [filterTab, setFilterTab] = React.useState<
    "all" | "active" | "completed"
  >("all");
  const [activeTagFilter, setActiveTagFilter] = React.useState<TodoTag | "all">(
    "all"
  );
  const [editingId, setEditingId] = React.useState<string | null>(null);
  const [editingTitle, setEditingTitle] = React.useState("");
  const [isResetting, setIsResetting] = React.useState(false);
  const [isCreatingList, setIsCreatingList] = React.useState(false);
  const [copiedInvite, setCopiedInvite] = React.useState(false);
  const [actionError, setActionError] = React.useState<string | null>(null);
  const [isDark, setIsDark] = React.useState(false);

  const inputRef = React.useRef<HTMLInputElement>(null);

  React.useEffect(() => {
    setIsDark(document.documentElement.classList.contains("dark"));
  }, []);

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

  const toggleTheme = () => {
    const next = !isDark;
    setIsDark(next);
    document.documentElement.classList.toggle("dark", next);
    try {
      localStorage.setItem("slipstream-todos-theme", next ? "dark" : "light");
    } catch {
      // ignore storage restrictions
    }
  };

  const todos = React.useMemo(
    () =>
      rawTodos.toSorted(
        (a, b) => toMillis(b.created_at) - toMillis(a.created_at)
      ),
    [rawTodos]
  );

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

  function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    const trimmed = title.trim();
    if (!trimmed) return;
    setTitle("");
    onAdd({ title: trimmed, priority, tag });
  }

  function commitInlineEdit(todo: Todo) {
    const trimmed = editingTitle.trim();
    setEditingId(null);
    if (!trimmed || trimmed === todo.title) return;
    onSaveTitle(todo, trimmed);
  }

  async function handleReset() {
    setIsResetting(true);
    setActionError(null);
    try {
      await onResetSeed();
    } catch (err) {
      setActionError(
        err instanceof Error ? err.message : "Failed to reset list."
      );
    } finally {
      setIsResetting(false);
    }
  }

  async function handleShareInvite() {
    setActionError(null);
    const inviteUrl = `${window.location.origin}/api/list?invite=${encodeURIComponent(listToken)}`;
    try {
      await navigator.clipboard.writeText(inviteUrl);
      setCopiedInvite(true);
      setTimeout(() => setCopiedInvite(false), 2000);
    } catch {
      window.prompt("Copy this invite link to share your private list:", inviteUrl);
    }
  }

  async function handleNewList() {
    setIsCreatingList(true);
    setActionError(null);
    try {
      const res = await fetch("/api/list", { method: "POST" });
      if (!res.ok) throw new Error("Failed to create a new list.");
      window.location.reload();
    } catch (err) {
      setActionError(
        err instanceof Error ? err.message : "Failed to create a new list."
      );
      setIsCreatingList(false);
    }
  }

  const currentPriorityMeta =
    PRIORITIES.find((p) => p.value === priority) ?? PRIORITIES[1]!;

  return (
    <div className="relative min-h-screen overflow-x-hidden">
      <div
        aria-hidden="true"
        className="pointer-events-none fixed inset-0 -z-10 bg-[radial-gradient(ellipse_80%_50%_at_50%_-15%,rgba(16,185,129,0.09),transparent)] dark:bg-[radial-gradient(ellipse_80%_50%_at_50%_-15%,rgba(16,185,129,0.14),transparent)]"
      />

      <main className="mx-auto flex max-w-2xl flex-col gap-6 px-4 py-10 sm:px-6 sm:py-16">
        <header className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-2.5">
            <div className="bg-primary text-primary-foreground flex size-8 items-center justify-center rounded-lg shadow-xs">
              <Zap className="size-4 fill-current" />
            </div>
            <div className="flex flex-col">
              <div className="flex items-center gap-2">
                <span className="text-sm font-semibold tracking-tight">
                  Slipstream
                </span>
                <span className="text-muted-foreground/50 text-xs">/</span>
                <span className="text-muted-foreground text-xs font-medium">
                  nextjs-todos
                </span>
              </div>
              <span className="text-muted-foreground text-[11px]">
                TanStack DB · Prisma · Next.js Server Actions
              </span>
            </div>
          </div>

          <div className="flex items-center gap-2">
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
              {sync.txid !== undefined ? (
                <span className="text-muted-foreground font-mono text-[11px]">
                  tx {sync.txid}
                </span>
              ) : null}
            </div>

            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => void handleShareInvite()}
              title="Copy invite link for this private list"
              data-testid="share-list-button"
              className="h-7 gap-1.5 rounded-full px-2.5 text-xs"
            >
              {copiedInvite ? (
                <Check className="size-3 text-emerald-500" />
              ) : (
                <Share2 className="size-3" />
              )}
              <span className="hidden sm:inline">
                {copiedInvite ? "Copied!" : "Share"}
              </span>
            </Button>

            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => void handleNewList()}
              disabled={isCreatingList}
              title="Start a brand-new private list"
              data-testid="new-list-button"
              className="h-7 gap-1.5 rounded-full px-2.5 text-xs"
            >
              <Plus className="size-3" />
              <span className="hidden sm:inline">New list</span>
            </Button>

            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => void handleReset()}
              disabled={isResetting}
              title="Reset sample tasks in your private list"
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

        <Card className="border-border/80 overflow-hidden shadow-sm">
          <CardHeader className="border-border/60 bg-muted/20 border-b pb-5">
            <div className="flex items-start justify-between gap-4">
              <div className="space-y-1">
                <CardTitle className="text-xl font-semibold tracking-tight">
                  Workspace Tasks
                </CardTitle>
                <CardDescription className="text-xs sm:text-sm">
                  <span className="inline-flex items-center gap-1.5">
                    <Lock className="text-emerald-600 size-3 dark:text-emerald-400" />
                    <span>
                      Private list{" "}
                      <code className="bg-muted text-foreground rounded px-1 py-0.5 font-mono text-[11px]">
                        {listId.slice(0, 6)}
                      </code>{" "}
                      · Share link to sync another tab or device
                    </span>
                  </span>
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
            {actionError ? (
              <div
                role="alert"
                className="flex items-center justify-between gap-2 rounded-md border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs text-rose-700 dark:text-rose-300"
              >
                <span>{actionError}</span>
                <button
                  type="button"
                  onClick={() => setActionError(null)}
                  aria-label="Dismiss error"
                  className="cursor-pointer opacity-70 hover:opacity-100"
                >
                  <X className="size-3.5" />
                </button>
              </div>
            ) : null}

            <form onSubmit={handleSubmit} className="flex flex-col gap-2.5">
              <div className="flex items-center gap-2">
                <div className="relative flex-1">
                  <Plus className="text-muted-foreground pointer-events-none absolute top-1/2 left-3 size-4 -translate-y-1/2" />
                  <Input
                    ref={inputRef}
                    value={title}
                    maxLength={MAX_TITLE_LENGTH}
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
                        disabled={!isInteractive}
                        onCheckedChange={() => {
                          if (isInteractive) onToggle(todo);
                        }}
                        aria-label={`Mark "${todo.title}" as ${
                          todo.completed ? "incomplete" : "complete"
                        }`}
                      />

                      <div className="min-w-0 flex-1">
                        {isEditing ? (
                          <Input
                            autoFocus
                            value={editingTitle}
                            maxLength={MAX_TITLE_LENGTH}
                            onChange={(e) => setEditingTitle(e.target.value)}
                            onBlur={() => commitInlineEdit(todo)}
                            onKeyDown={(e) => {
                              if (e.key === "Enter") {
                                commitInlineEdit(todo);
                              } else if (e.key === "Escape") {
                                setEditingId(null);
                              }
                            }}
                            className="h-7 px-2 text-sm"
                          />
                        ) : (
                          <p
                            onDoubleClick={() => {
                              if (!isInteractive) return;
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
                        <DropdownMenu>
                          <DropdownMenuTrigger asChild>
                            <button
                              type="button"
                              disabled={!isInteractive}
                              title={`Category: ${todo.tag} (click to change)`}
                              className="cursor-pointer rounded-md outline-none focus-visible:ring-2 disabled:pointer-events-none disabled:opacity-50"
                            >
                              <Badge
                                variant="outline"
                                className={cn(
                                  "rounded-md px-1.5 py-0 text-[10px] font-medium transition-opacity hover:opacity-80",
                                  TAG_STYLES[todo.tag]
                                )}
                              >
                                {todo.tag}
                              </Badge>
                            </button>
                          </DropdownMenuTrigger>
                          <DropdownMenuContent align="end">
                            <DropdownMenuLabel>Category</DropdownMenuLabel>
                            <DropdownMenuRadioGroup
                              value={todo.tag}
                              onValueChange={(v) =>
                                onTagChange(todo, v as TodoTag)
                              }
                            >
                              {TAGS.map((t) => (
                                <DropdownMenuRadioItem key={t} value={t}>
                                  <span
                                    className={cn(
                                      "size-2 rounded-full",
                                      TAG_DOT_STYLES[t]
                                    )}
                                  />
                                  {t}
                                </DropdownMenuRadioItem>
                              ))}
                            </DropdownMenuRadioGroup>
                          </DropdownMenuContent>
                        </DropdownMenu>

                        <DropdownMenu>
                          <DropdownMenuTrigger asChild>
                            <button
                              type="button"
                              disabled={!isInteractive}
                              title={`Priority: ${priorityMeta.label}`}
                              className="hover:bg-muted flex size-6 cursor-pointer items-center justify-center rounded-md transition-colors disabled:pointer-events-none disabled:opacity-50"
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
                                onPriorityChange(todo, v as TodoPriority)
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
                          disabled={!isInteractive}
                          onClick={() => onDelete(todo.id)}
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

            <div className="text-muted-foreground flex flex-wrap items-center justify-between gap-2 pt-1 text-xs">
              <div className="flex items-center gap-2 font-mono text-[11px]">
                <Layers className="size-3.5 shrink-0" />
                <span>Live SQL · /v1/query</span>
              </div>

              {counts.completed > 0 ? (
                <button
                  type="button"
                  disabled={!isInteractive}
                  onClick={() =>
                    onClearCompleted(
                      todos.filter((t) => t.completed).map((t) => t.id)
                    )
                  }
                  className="text-muted-foreground hover:text-foreground cursor-pointer text-xs underline-offset-4 transition-colors hover:underline disabled:pointer-events-none disabled:opacity-50"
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

        <footer className="text-muted-foreground flex flex-wrap items-center justify-between gap-2 px-1 text-[11px]">
          <span className="inline-flex items-center gap-1.5">
            <Flame className="size-3 text-emerald-500" />
            Optimistic mutations via{" "}
            <code className="font-mono">@tanstack/react-db</code> → Prisma
            Server Actions → <code className="font-mono">awaitTxId</code>
          </span>
          <span className="font-mono">Prisma · TanStack DB · shadcn/ui</span>
        </footer>
      </main>
    </div>
  );
}
