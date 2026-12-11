// Live todo list on the official Electric client.
//
// Reads:  ShapeStream -> /api/shape (the demo server proxies to electric-ts)
// Writes: fetch -> /api/todos (plain SQL on the server), applied optimistically
//         here and confirmed when the write's Postgres txid shows up in the stream.

import { ShapeStream, isChangeMessage, isControlMessage } from "@electric-sql/client";

const $ = (id) => document.getElementById(id);
const query = new URLSearchParams(location.search);

// ---------------------------------------------------------------------------
// Who am I? Each tab gets a name so you can tell clients apart.
// ---------------------------------------------------------------------------

const NAMES = ["Ada", "Grace", "Linus", "Margaret", "Alan", "Barbara", "Edsger", "Katherine", "Dennis", "Radia"];

function pickName() {
  const fromUrl = query.get("name");
  if (fromUrl) return fromUrl.slice(0, 40);
  let name = sessionStorage.getItem("demo-name");
  if (!name) {
    name = NAMES[Math.floor(Math.random() * NAMES.length)];
    sessionStorage.setItem("demo-name", name);
  }
  return name;
}

function colorFor(name) {
  if (name === "psql" || name === "seed") return "var(--muted)";
  let hash = 0;
  for (const ch of name) hash = (hash * 33 + ch.codePointAt(0)) >>> 0;
  return `hsl(${hash % 360} 70% 55%)`;
}

const me = pickName();
$("me-name").textContent = me;
$("me-avatar").style.background = colorFor(me);

// ---------------------------------------------------------------------------
// Sync: materialise the shape log into a Map of rows
// ---------------------------------------------------------------------------

/**
 * The shape log applied in order. Between "up-to-date" messages this can hold
 * states the database was never in from our point of view (a new client first
 * gets a snapshot, then replays what happened since), so it is never rendered.
 */
const log = new Map();
/** The last consistent copy of `log`, keyed by todo id. This is what the view shows. */
let synced = new Map();
/** Local writes the stream has not confirmed yet, applied on top of `synced`. */
const pending = [];
/** Transaction ids seen in the stream, so a write knows when it has come back. */
const seenTxids = new Set();
const txidWaiters = new Map();
let unpublishedTxids = [];

let upToDate = false;

const stream = new ShapeStream({
  url: new URL("/api/shape", location.href).href,
  // The server decides which table and rows this client gets; see proxyShape() in server.ts.
});

stream.subscribe(
  (messages) => {
    for (const msg of messages) {
      if (isChangeMessage(msg)) {
        const id = msg.value.id;
        switch (msg.headers.operation) {
          case "insert":
            log.set(id, msg.value);
            break;
          case "update": // updates carry the primary key plus the columns that changed
            log.set(id, { ...log.get(id), ...msg.value });
            break;
          case "delete":
            log.delete(id);
            break;
        }
        for (const txid of msg.headers.txids ?? []) unpublishedTxids.push(txid);
      } else if (isControlMessage(msg)) {
        if (msg.headers.control === "must-refetch") {
          // The server no longer has our position (for example it restarted). The
          // client starts over; keep showing the old rows until the new copy is complete.
          log.clear();
        } else if (msg.headers.control === "up-to-date") {
          synced = new Map(log);
          upToDate = true;
          for (const txid of unpublishedTxids) markTxidSeen(txid);
          unpublishedTxids = [];
          render("sync");
        }
      }
    }
    updateStatus();
  },
  () => updateStatus()
);

function markTxidSeen(txid) {
  seenTxids.add(txid);
  if (seenTxids.size > 500) seenTxids.delete(seenTxids.values().next().value);
  txidWaiters.get(txid)?.();
  txidWaiters.delete(txid);
}

function awaitTxid(txid, timeoutMs = 5000) {
  if (seenTxids.has(txid)) return Promise.resolve(true);
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      txidWaiters.delete(txid);
      resolve(false);
    }, timeoutMs);
    txidWaiters.set(txid, () => {
      clearTimeout(timer);
      resolve(true);
    });
  });
}

// ---------------------------------------------------------------------------
// Writes: optimistic, then confirmed by txid
// ---------------------------------------------------------------------------

async function api(method, path, body) {
  const res = await fetch(path, {
    method,
    headers: body ? { "content-type": "application/json" } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error ?? `Request failed (${res.status})`);
  return data;
}

/**
 * Show the change at once, send it, and keep the optimistic version on screen
 * until the same transaction arrives through the sync stream.
 */
async function mutate(applyOptimistic, send) {
  const mutation = { apply: applyOptimistic };
  const startedAt = performance.now();
  pending.push(mutation);
  render("local");
  try {
    const { txid } = await send();
    if (await awaitTxid(txid)) showLatency(performance.now() - startedAt);
  } catch (err) {
    toast(err.message);
  } finally {
    pending.splice(pending.indexOf(mutation), 1);
    render("local");
  }
}

/**
 * crypto.randomUUID() only exists on secure origins (https or localhost), so it
 * is missing when the demo is opened over plain http at a LAN address.
 */
function newId() {
  if (crypto.randomUUID) return crypto.randomUUID();
  const b = crypto.getRandomValues(new Uint8Array(16));
  b[6] = (b[6] & 0x0f) | 0x40; // version 4
  b[8] = (b[8] & 0x3f) | 0x80; // RFC 4122 variant
  const hex = Array.from(b, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function addTodo(title) {
  const id = newId();
  const row = { id, title, completed: false, created_by: me, created_at: null };
  return mutate(
    (rows) => rows.set(id, row),
    () => api("POST", "/api/todos", { id, title, created_by: me })
  );
}

function updateTodo(id, patch) {
  return mutate(
    (rows) => rows.has(id) && rows.set(id, { ...rows.get(id), ...patch }),
    () => api("PATCH", `/api/todos/${id}`, patch)
  );
}

function deleteTodo(id) {
  return mutate(
    (rows) => rows.delete(id),
    () => api("DELETE", `/api/todos/${id}`)
  );
}

function clearCompleted() {
  return mutate(
    (rows) => {
      for (const [id, row] of rows) if (row.completed) rows.delete(id);
    },
    () => api("POST", "/api/todos/clear-completed")
  );
}

// ---------------------------------------------------------------------------
// View
// ---------------------------------------------------------------------------

let filter = "all";
const list = $("list");
const elements = new Map(); // todo id -> <li>

/** Postgres prints timestamptz as "2026-01-02 03:04:05.678901+00"; turn it into sortable microseconds. */
function micros(ts) {
  if (ts === null || ts === undefined) return Infinity; // optimistic rows sort as newest
  const m = /^(\d{4})-(\d\d)-(\d\d)[ T](\d\d):(\d\d):(\d\d)(?:\.(\d{1,6}))?(?:Z|([+-])(\d\d)(?::?(\d\d))?)?/.exec(ts);
  if (!m) return 0;
  const offsetMin = m[8] ? (m[8] === "-" ? -1 : 1) * (Number(m[9]) * 60 + Number(m[10] ?? 0)) : 0;
  const ms = Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]) - offsetMin * 60_000;
  return ms * 1000 + Number((m[7] ?? "").padEnd(6, "0"));
}

function currentRows() {
  const rows = new Map(synced);
  for (const mutation of pending) mutation.apply(rows);
  return [...rows.values()].sort(
    (a, b) => micros(b.created_at) - micros(a.created_at) || (a.id < b.id ? -1 : 1)
  );
}

function createElement(row) {
  const li = document.createElement("li");
  li.className = "todo";
  li.dataset.id = row.id;
  li.innerHTML = `
    <label class="check">
      <input type="checkbox" />
      <span class="box" aria-hidden="true"><svg viewBox="0 0 16 16"><path d="m3.5 8.5 3 3 6-7" /></svg></span>
    </label>
    <span class="title" title="Double-click to edit"></span>
    <span class="by"><i></i><span></span></span>
    <button class="delete" type="button" aria-label="Delete todo">
      <svg viewBox="0 0 16 16" aria-hidden="true"><path d="m4 4 8 8m0-8-8 8" /></svg>
    </button>`;
  const checkbox = li.querySelector("input");
  checkbox.addEventListener("change", () => updateTodo(row.id, { completed: checkbox.checked }));
  li.querySelector(".delete").addEventListener("click", () => deleteTodo(row.id));
  li.querySelector(".title").addEventListener("dblclick", () => startEditing(li));
  return li;
}

function startEditing(li) {
  if (li.classList.contains("editing")) return;
  const title = li.querySelector(".title");
  const original = title.textContent;
  const input = document.createElement("input");
  input.className = "edit";
  input.maxLength = 200;
  input.value = original;
  li.classList.add("editing");
  title.replaceChildren(input);
  input.focus();
  input.select();

  let finished = false;
  const finish = (save) => {
    if (finished) return;
    finished = true;
    const next = input.value.trim();
    li.classList.remove("editing");
    title.textContent = original;
    // The row may have been renamed by someone else while the editor was open;
    // dropping the signature makes the next render write the current title.
    delete li.dataset.signature;
    if (save && next && next !== original) updateTodo(li.dataset.id, { title: next });
    else render("local");
  };
  input.addEventListener("keydown", (event) => {
    if (event.key === "Enter") finish(true);
    if (event.key === "Escape") finish(false);
  });
  input.addEventListener("blur", () => finish(true));
}

function flash(li) {
  li.classList.remove("flash");
  void li.offsetWidth; // restart the animation
  li.classList.add("flash");
}

/**
 * @param {"sync" | "local"} cause  Rows that change because of a sync message
 *   (someone else's write) are highlighted; our own optimistic changes are not.
 */
function render(cause) {
  const all = currentRows();
  const visible = all.filter((row) =>
    filter === "all" ? true : filter === "done" ? row.completed : !row.completed
  );

  const keep = new Set();
  let cursor = list.firstElementChild;
  for (const row of visible) {
    while (cursor && cursor.classList.contains("leaving")) cursor = cursor.nextElementSibling;
    keep.add(row.id);
    let li = elements.get(row.id);
    const isNew = !li;
    if (isNew) {
      li = createElement(row);
      elements.set(row.id, li);
    }

    const signature = JSON.stringify([row.completed, row.title, row.created_by]);
    const changed = li.dataset.signature !== signature;
    if (changed) {
      li.dataset.signature = signature;
      li.classList.toggle("done", row.completed);
      li.querySelector("input[type=checkbox]").checked = row.completed;
      if (!li.classList.contains("editing")) li.querySelector(".title").textContent = row.title;
      li.querySelector(".by i").style.background = colorFor(row.created_by);
      li.querySelector(".by span").textContent = row.created_by;
    }

    if (li !== cursor) list.insertBefore(li, cursor);
    else cursor = cursor.nextElementSibling;

    if (isNew && initialRenderDone) li.classList.add("entering");
    if (cause === "sync" && initialRenderDone && changed) flash(li);
  }

  for (const [id, li] of elements) {
    if (keep.has(id)) continue;
    elements.delete(id);
    li.classList.add("leaving");
    li.addEventListener("animationend", () => li.remove(), { once: true });
    setTimeout(() => li.remove(), 400);
  }

  const done = all.filter((row) => row.completed).length;
  $("count-all").textContent = all.length;
  $("count-active").textContent = all.length - done;
  $("count-done").textContent = done;
  $("clear-completed").disabled = done === 0;

  const empty = $("empty");
  empty.hidden = visible.length > 0 || !upToDate;
  empty.textContent =
    all.length === 0 ? "Nothing here yet. Add the first todo above." : `No ${filter} todos.`;

  if (upToDate) initialRenderDone = true;
}
let initialRenderDone = false;

function updateStatus() {
  const state = !upToDate ? "connecting" : stream.isConnected() ? "live" : "reconnecting";
  const pill = $("status");
  pill.dataset.state = state;
  pill.querySelector("span").textContent = state;
}
setInterval(updateStatus, 1000);

function showLatency(ms) {
  const el = $("latency");
  el.textContent = `Last write synced in ${Math.max(1, Math.round(ms))} ms`;
  el.classList.remove("pop");
  void el.offsetWidth;
  el.classList.add("pop");
}

let toastTimer;
function toast(message) {
  const el = $("toast");
  el.textContent = message;
  el.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => (el.hidden = true), 4000);
}

// ---------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------

$("new-todo").addEventListener("submit", (event) => {
  event.preventDefault();
  const input = $("new-title");
  const title = input.value.trim();
  if (!title) return;
  input.value = "";
  addTodo(title);
});

for (const tab of document.querySelectorAll("[data-filter]")) {
  tab.addEventListener("click", () => {
    filter = tab.dataset.filter;
    for (const other of document.querySelectorAll("[data-filter]")) {
      other.setAttribute("aria-selected", String(other === tab));
    }
    render("local");
  });
}

$("clear-completed").addEventListener("click", () => clearCompleted());

render("local");
