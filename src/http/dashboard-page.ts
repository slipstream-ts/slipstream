/**
 * Self-contained HTML for the built-in dashboard: inline CSS + JS, no external assets, no data.
 * All data comes from `/dashboard/api/*` with the secret sent as a Bearer header.
 */

export const DASHBOARD_HTML = /* html */ `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>electric-ts dashboard</title>
<style>
  :root {
    --bg: #f6f6f4; --surface: #ffffff; --border: #e4e4e0; --grid: #ededea;
    --text: #1b1b1a; --muted: #6b6b66; --accent: #257de0; --accent-soft: rgba(37,125,224,.12);
    --good: #0aac23; --warn: #fbb315; --crit: #dc3c3d; --good-text: #006c10; --crit-text: #b02a2b; --warn-text: #8a5a00;
    --mono: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  }
  @media (prefers-color-scheme: dark) {
    :root {
      --bg: #111110; --surface: #191919; --border: #2c2c2a; --grid: #262624;
      --text: #ececea; --muted: #9b9b95; --accent: #338ced; --accent-soft: rgba(51,140,237,.16);
      --good-text: #53c556; --crit-text: #f07070; --warn-text: #fbb315;
    }
  }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--text);
    font: 14px/1.45 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
  header { display: flex; align-items: center; gap: 12px; padding: 14px 24px;
    border-bottom: 1px solid var(--border); background: var(--surface); position: sticky; top: 0; z-index: 2; }
  header h1 { font-size: 15px; margin: 0; font-weight: 600; letter-spacing: -.01em; }
  header .meta { color: var(--muted); font-size: 12px; margin-left: auto; display: flex; gap: 14px; align-items: center; }
  main { padding: 20px 24px 40px; max-width: 1280px; margin: 0 auto; display: grid; gap: 16px; }
  .tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 12px; }
  .card { background: var(--surface); border: 1px solid var(--border); border-radius: 10px; padding: 14px 16px; min-width: 0; }
  .card h2 { font-size: 12px; font-weight: 600; color: var(--muted); margin: 0 0 8px; text-transform: uppercase; letter-spacing: .04em; }
  .big { font-size: 24px; font-weight: 600; letter-spacing: -.02em; font-variant-numeric: tabular-nums; }
  .sub { color: var(--muted); font-size: 12px; margin-top: 2px; font-variant-numeric: tabular-nums; }
  .mono { font-family: var(--mono); font-size: 12px; }
  .pill { display: inline-flex; align-items: center; gap: 6px; font-size: 12px; font-weight: 600; padding: 2px 9px 2px 7px;
    border-radius: 999px; border: 1px solid var(--border); white-space: nowrap; }
  .pill::before { content: ""; width: 8px; height: 8px; border-radius: 50%; background: var(--muted); }
  .pill.good { color: var(--good-text); } .pill.good::before { background: var(--good); }
  .pill.warn { color: var(--warn-text); } .pill.warn::before { background: var(--warn); }
  .pill.crit { color: var(--crit-text); } .pill.crit::before { background: var(--crit); }
  .charts { display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 12px; }
  .chart { position: relative; }
  .chart .value { font-size: 18px; font-weight: 600; font-variant-numeric: tabular-nums; }
  .chart svg { display: block; width: 100%; height: 72px; margin-top: 6px; overflow: visible; }
  .chart .tip { position: absolute; pointer-events: none; background: var(--text); color: var(--surface);
    font-size: 11px; padding: 3px 7px; border-radius: 5px; white-space: nowrap; transform: translate(-50%, -100%); display: none; }
  .two { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
  @media (max-width: 860px) { .two { grid-template-columns: 1fr; } }
  dl { display: grid; grid-template-columns: max-content 1fr; gap: 6px 16px; margin: 0; }
  dt { color: var(--muted); } dd { margin: 0; font-variant-numeric: tabular-nums; overflow-wrap: anywhere; }
  table { width: 100%; border-collapse: collapse; font-variant-numeric: tabular-nums; }
  th, td { text-align: left; padding: 7px 10px; border-bottom: 1px solid var(--grid); vertical-align: top; }
  th { font-size: 12px; color: var(--muted); font-weight: 600; position: sticky; top: 0; background: var(--surface); }
  td.num, th.num { text-align: right; }
  tbody tr:hover { background: var(--accent-soft); }
  .table-wrap { max-height: 560px; overflow: auto; margin: 0 -16px -14px; }
  .toolbar { display: flex; gap: 10px; align-items: center; margin-bottom: 10px; }
  .toolbar h2 { margin: 0; }
  input[type=search], input[type=password] { font: inherit; padding: 6px 10px; border-radius: 7px; border: 1px solid var(--border);
    background: var(--bg); color: var(--text); min-width: 220px; }
  button { font: inherit; font-size: 12px; padding: 4px 10px; border-radius: 6px; border: 1px solid var(--border);
    background: var(--surface); color: var(--text); cursor: pointer; }
  button:hover { border-color: var(--accent); }
  button.danger:hover { border-color: var(--crit); color: var(--crit-text); }
  button.primary { background: var(--accent); color: #fff; border-color: var(--accent); padding: 6px 14px; font-size: 14px; }
  .where { color: var(--muted); max-width: 340px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .actions { white-space: nowrap; display: flex; gap: 6px; justify-content: flex-end; }
  .empty { color: var(--muted); padding: 18px 10px; text-align: center; }
  #login { max-width: 420px; margin: 12vh auto; }
  #login form { display: flex; gap: 8px; margin-top: 12px; }
  #login input { flex: 1; min-width: 0; }
  .err { color: var(--crit-text); font-size: 12px; margin-top: 8px; min-height: 1em; }
  .hidden { display: none !important; }
  .muted { color: var(--muted); }
</style>
</head>
<body>
<header>
  <svg width="18" height="18" viewBox="0 0 24 24" aria-hidden="true"><path fill="var(--accent)" d="M13 2 4 14h6l-1 8 9-12h-6l1-8z"/></svg>
  <h1>electric-ts</h1>
  <span id="conn" class="pill">loading</span>
  <div class="meta"><span id="runtime"></span><span id="updated"></span><button id="pause" type="button" class="hidden">Pause</button><button id="logout" type="button" class="hidden">Sign out</button></div>
</header>

<section id="login" class="card hidden">
  <h2>Dashboard sign-in</h2>
  <div>Enter the server's <span class="mono">ELECTRIC_SECRET</span>. It is kept in this tab only.</div>
  <form id="login-form"><input id="secret" type="password" autocomplete="current-password" placeholder="Secret" aria-label="Secret"><button class="primary" type="submit">Open</button></form>
  <div id="login-err" class="err"></div>
</section>

<main id="app" class="hidden">
  <div class="tiles">
    <div class="card"><h2>Replication</h2><div id="t-repl" class="big">–</div><div id="t-repl-sub" class="sub mono"></div></div>
    <div class="card"><h2>WAL ingest</h2><div id="t-wal" class="big">–</div><div id="t-wal-sub" class="sub"></div></div>
    <div class="card"><h2>Live clients</h2><div id="t-live" class="big">–</div><div id="t-live-sub" class="sub"></div></div>
    <div class="card"><h2>Memory (RSS)</h2><div id="t-mem" class="big">–</div><div id="t-mem-sub" class="sub"></div></div>
    <div class="card"><h2>Event-loop lag p99</h2><div id="t-loop" class="big">–</div><div id="t-loop-sub" class="sub"></div></div>
    <div class="card"><h2>Shapes</h2><div id="t-shapes" class="big">–</div><div id="t-shapes-sub" class="sub"></div></div>
  </div>

  <div class="charts">
    <div class="card chart" data-key="lsnBytesPerSec" data-fmt="rate"><h2>WAL ingest rate</h2><div class="value"></div><svg role="img" aria-label="WAL ingest rate, last 5 minutes"></svg><div class="tip"></div></div>
    <div class="card chart" data-key="rssBytes" data-fmt="bytes"><h2>Memory (RSS)</h2><div class="value"></div><svg role="img" aria-label="Resident memory, last 5 minutes"></svg><div class="tip"></div></div>
    <div class="card chart" data-key="eventLoopP99Ms" data-fmt="ms"><h2>Event-loop lag p99</h2><div class="value"></div><svg role="img" aria-label="Event loop delay p99, last 5 minutes"></svg><div class="tip"></div></div>
    <div class="card chart" data-key="liveClients" data-fmt="int"><h2>Live clients</h2><div class="value"></div><svg role="img" aria-label="Live long-poll and SSE clients, last 5 minutes"></svg><div class="tip"></div></div>
  </div>

  <div class="two">
    <div class="card"><h2>Postgres slot &amp; publication</h2><div id="pg"><span class="muted">Loading…</span></div></div>
    <div class="card"><h2>Runtime &amp; storage</h2><dl id="rt"></dl></div>
  </div>

  <div class="card">
    <div class="toolbar"><h2>Active shapes</h2><span id="shape-count" class="muted"></span><input id="filter" type="search" placeholder="Filter by table, where or handle" aria-label="Filter shapes" style="margin-left:auto"></div>
    <div class="table-wrap">
      <table>
        <thead><tr><th>Table</th><th>Where</th><th>Status</th><th class="num">Rows</th><th class="num">Log entries</th><th class="num">Chunks</th><th>Last offset</th><th>Handle</th><th>Created</th><th class="num">Actions</th></tr></thead>
        <tbody id="shapes"></tbody>
      </table>
    </div>
  </div>
</main>

<script>
(() => {
  const BASE = location.pathname.replace(/\\/+$/, "");
  const KEY = "electric-ts-dashboard-secret";
  const $ = (id) => document.getElementById(id);
  let secret = sessionStorage.getItem(KEY) || "";
  const qs = new URLSearchParams(location.search);
  if (qs.has("secret")) {
    secret = qs.get("secret") || "";
    sessionStorage.setItem(KEY, secret);
    qs.delete("secret");
    history.replaceState(null, "", location.pathname + (qs.toString() ? "?" + qs : ""));
  }
  let paused = false, timer = null, lastStats = null, pgAt = 0;

  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
  const fmtBytes = (n) => {
    if (n == null) return "–";
    const u = ["B", "KB", "MB", "GB", "TB"]; let i = 0; let v = Number(n);
    while (Math.abs(v) >= 1024 && i < u.length - 1) { v /= 1024; i++; }
    return (i === 0 ? v.toFixed(0) : v.toFixed(v >= 100 ? 0 : 1)) + " " + u[i];
  };
  const fmtInt = (n) => n == null ? "–" : Number(n).toLocaleString();
  const fmtMs = (n) => n == null ? "–" : (n < 10 ? n.toFixed(1) : n.toFixed(0)) + " ms";
  const fmtRate = (n) => fmtBytes(n) + "/s";
  const FMT = { bytes: fmtBytes, int: fmtInt, ms: fmtMs, rate: fmtRate };
  const fmtDur = (s) => {
    const d = Math.floor(s / 86400), h = Math.floor(s % 86400 / 3600), m = Math.floor(s % 3600 / 60);
    return d ? d + "d " + h + "h" : h ? h + "h " + m + "m" : m + "m " + (s % 60) + "s";
  };
  const ago = (ms) => {
    const s = Math.max(0, Math.round((Date.now() - ms) / 1000));
    return s < 60 ? s + "s ago" : s < 3600 ? Math.floor(s / 60) + "m ago" : s < 86400 ? Math.floor(s / 3600) + "h ago" : Math.floor(s / 86400) + "d ago";
  };
  const pill = (cls, label) => '<span class="pill ' + cls + '">' + esc(label) + "</span>";

  async function api(path, init = {}) {
    const headers = Object.assign({}, init.headers || {});
    if (secret) headers.authorization = "Bearer " + secret;
    const res = await fetch(BASE + "/api/" + path, Object.assign({}, init, { headers, cache: "no-store" }));
    if (res.status === 401) { showLogin(secret ? "That secret was rejected." : ""); throw new Error("unauthorized"); }
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(body.error || res.statusText);
    return body;
  }

  function showLogin(msg) {
    stop();
    $("app").classList.add("hidden"); $("logout").classList.add("hidden"); $("pause").classList.add("hidden");
    $("login").classList.remove("hidden"); $("login-err").textContent = msg || "";
    $("conn").className = "pill"; $("conn").textContent = "signed out";
    $("secret").focus();
  }
  function showApp() {
    $("login").classList.add("hidden"); $("app").classList.remove("hidden"); $("pause").classList.remove("hidden");
    if (secret) $("logout").classList.remove("hidden");
  }
  $("login-form").addEventListener("submit", (e) => {
    e.preventDefault(); secret = $("secret").value.trim();
    sessionStorage.setItem(KEY, secret); $("secret").value = ""; start();
  });
  $("logout").addEventListener("click", () => { sessionStorage.removeItem(KEY); secret = ""; showLogin(""); });
  $("pause").addEventListener("click", () => {
    paused = !paused; $("pause").textContent = paused ? "Resume" : "Pause";
    if (!paused) tick();
  });
  $("filter").addEventListener("input", () => lastStats && renderShapes(lastStats.shapes));

  function sparkline(card, history) {
    const key = card.dataset.key, fmt = FMT[card.dataset.fmt];
    const svg = card.querySelector("svg"), tip = card.querySelector(".tip");
    const pts = history.map((h) => [h.t, h[key]]);
    const last = pts.length ? pts[pts.length - 1][1] : null;
    card.querySelector(".value").textContent = last == null ? "–" : fmt(last);
    const W = svg.clientWidth || 300, H = 72, pad = 2;
    if (pts.length < 2) { tip.style.display = "none"; svg.innerHTML = '<text x="0" y="40" fill="var(--muted)" font-size="12">Collecting samples…</text>'; return; }
    const t0 = pts[0][0], t1 = pts[pts.length - 1][0];
    const max = Math.max(...pts.map((p) => p[1]), key === "liveClients" ? 1 : 1e-9) * 1.1;
    const x = (t) => (t1 === t0 ? 0 : (t - t0) / (t1 - t0)) * W;
    const y = (v) => H - pad - (v / max) * (H - pad * 2);
    const line = pts.map((p, i) => (i ? "L" : "M") + x(p[0]).toFixed(1) + " " + y(p[1]).toFixed(1)).join("");
    svg.setAttribute("viewBox", "0 0 " + W + " " + H);
    svg.innerHTML =
      '<line x1="0" x2="' + W + '" y1="' + (H - pad) + '" y2="' + (H - pad) + '" stroke="var(--grid)" />' +
      '<path d="' + line + "L" + W + " " + (H - pad) + "L0 " + (H - pad) + 'Z" fill="var(--accent-soft)" />' +
      '<path d="' + line + '" fill="none" stroke="var(--accent)" stroke-width="2" stroke-linejoin="round" stroke-linecap="round" />' +
      '<line class="xh" y1="0" y2="' + H + '" stroke="var(--muted)" stroke-dasharray="2 3" visibility="hidden" />' +
      '<circle class="dot" r="4" fill="var(--accent)" stroke="var(--surface)" stroke-width="2" visibility="hidden" />' +
      '<rect width="' + W + '" height="' + H + '" fill="transparent" />';
    const xh = svg.querySelector(".xh"), dot = svg.querySelector(".dot");
    const showAt = (mx) => {
      const r = svg.getBoundingClientRect();
      let best = pts[0];
      for (const p of pts) if (Math.abs(x(p[0]) - mx) < Math.abs(x(best[0]) - mx)) best = p;
      const px = x(best[0]), py = y(best[1]);
      xh.setAttribute("x1", px); xh.setAttribute("x2", px); xh.setAttribute("visibility", "visible");
      dot.setAttribute("cx", px); dot.setAttribute("cy", py); dot.setAttribute("visibility", "visible");
      tip.textContent = fmt(best[1]) + " · " + new Date(best[0]).toLocaleTimeString();
      tip.style.display = "block";
      // SVG elements have no offsetLeft/Top: position relative to the card's box instead.
      const c = card.getBoundingClientRect();
      const half = tip.offsetWidth / 2, sx = px * (r.width / W);
      tip.style.left = (r.left - c.left + Math.min(Math.max(sx, half), r.width - half)) + "px";
      tip.style.top = (r.top - c.top + py * (r.height / H) - 8) + "px";
    };
    svg.onmousemove = (e) => {
      const r = svg.getBoundingClientRect();
      card._hoverX = (e.clientX - r.left) * (W / r.width);
      showAt(card._hoverX);
    };
    svg.onmouseleave = () => {
      card._hoverX = null;
      xh.setAttribute("visibility", "hidden"); dot.setAttribute("visibility", "hidden"); tip.style.display = "none";
    };
    if (card._hoverX != null) showAt(card._hoverX);
  }

  function render(s) {
    lastStats = s;
    const r = s.replication, rt = s.runtime, st = s.storage;
    const replState = !r.enabled ? ["", "no replication"] : r.connected ? ["good", "replicating"] : ["crit", "disconnected"];
    $("conn").className = "pill " + replState[0]; $("conn").textContent = replState[1];
    $("runtime").textContent = rt.runtime + " · up " + fmtDur(rt.uptimeSec);
    $("updated").textContent = "updated " + new Date(s.now).toLocaleTimeString();

    $("t-repl").innerHTML = pill(replState[0], replState[1]);
    $("t-repl-sub").textContent = "LSN " + r.lastAppliedLsn;
    $("t-wal").textContent = fmtRate(r.lsnBytesPerSec);
    $("t-wal-sub").textContent = r.slotName ? "slot " + r.slotName : "WAL bytes applied per second";
    $("t-live").textContent = fmtInt(rt.liveClients.longPoll + rt.liveClients.sse);
    $("t-live-sub").textContent = rt.liveClients.longPoll + " long-poll · " + rt.liveClients.sse + " SSE" + (rt.openConnections != null ? " · " + rt.openConnections + " sockets" : "");
    $("t-mem").textContent = fmtBytes(rt.rssBytes);
    $("t-mem-sub").textContent = "heap " + fmtBytes(rt.heapUsedBytes) + " / " + fmtBytes(rt.heapTotalBytes);
    $("t-loop").textContent = fmtMs(rt.eventLoop.p99Ms);
    $("t-loop-sub").textContent = "mean " + fmtMs(rt.eventLoop.meanMs) + " · max " + fmtMs(rt.eventLoop.maxMs);
    const active = s.shapes.rows.filter((x) => x.status === "active").length;
    $("t-shapes").textContent = fmtInt(s.shapes.total);
    $("t-shapes-sub").textContent = active + " active · " + fmtInt(s.shapes.rows.reduce((a, x) => a + (x.rowCount || 0), 0)) + " rows";

    for (const card of document.querySelectorAll(".chart")) sparkline(card, s.history);

    $("rt").innerHTML = [
      ["Runtime", esc(rt.runtime) + " · pid " + rt.pid],
      ["CPU", rt.cpuPercent.toFixed(1) + "%"],
      ["Heap used", fmtBytes(rt.heapUsedBytes) + " of " + fmtBytes(rt.heapTotalBytes)],
      ["External", fmtBytes(rt.externalBytes)],
      ["Storage", esc(st.kind) + (st.path ? ' · <span class="mono">' + esc(st.path) + "</span>" : "")],
      ["SQLite file", fmtBytes(st.fileBytes)],
      ["SQLite WAL", fmtBytes(st.walBytes)],
      ["Open sockets", fmtInt(rt.openConnections)],
    ].map(([k, v]) => "<dt>" + k + "</dt><dd>" + v + "</dd>").join("");

    renderShapes(s.shapes);
  }

  function renderShapes(shapes) {
    const q = $("filter").value.trim().toLowerCase();
    const rows = shapes.rows.filter((x) => !q || (x.table + " " + (x.where || "") + " " + x.handle).toLowerCase().includes(q));
    $("shape-count").textContent = rows.length + " of " + shapes.total + (shapes.truncated ? " (list capped)" : "");
    if (!rows.length) { $("shapes").innerHTML = '<tr><td colspan="10" class="empty">' + (shapes.total ? "No shapes match the filter." : "No shapes yet. They appear here once a client requests one.") + "</td></tr>"; return; }
    const statusPill = { active: ["good", "active"], invalidated: ["crit", "invalidated"], unloaded: ["warn", "snapshotting"] };
    $("shapes").innerHTML = rows.map((x) => {
      const [cls, label] = statusPill[x.status];
      const canCompact = x.status === "active" && !x.hasSubqueries;
      return "<tr>" +
        '<td class="mono">' + esc(x.table) + (x.columns ? '<div class="muted">' + esc(x.columns.join(", ")) + "</div>" : "") + "</td>" +
        '<td class="mono where" title="' + esc(x.where || "") + '">' + (x.where ? esc(x.where) : '<span class="muted">all rows</span>') + "</td>" +
        "<td>" + pill(cls, label) + "</td>" +
        '<td class="num"' + (x.countsAsOfMs ? ' title="counted ' + esc(ago(x.countsAsOfMs)) + '"' : "") + ">" + fmtInt(x.rowCount) + "</td>" +
        '<td class="num">' + fmtInt(x.logEntries) + "</td>" +
        '<td class="num">' + fmtInt(x.chunkCount) + "</td>" +
        '<td class="mono">' + esc(x.latestOffset) + "</td>" +
        '<td class="mono" title="' + esc(x.handle) + '">' + esc(x.handle.length > 18 ? x.handle.slice(0, 18) + "…" : x.handle) + "</td>" +
        '<td title="' + esc(new Date(x.createdAtMs).toLocaleString()) + '">' + ago(x.createdAtMs) + "</td>" +
        '<td><div class="actions">' +
          (canCompact ? '<button type="button" data-act="compact" data-h="' + esc(x.handle) + '">Compact</button>' : "") +
          (x.status !== "unloaded" ? '<button type="button" class="danger" data-act="delete" data-h="' + esc(x.handle) + '" data-t="' + esc(x.table) + '">Delete</button>' : "") +
        "</div></td></tr>";
    }).join("");
  }

  $("shapes").addEventListener("click", async (e) => {
    const b = e.target.closest("button[data-act]"); if (!b) return;
    const h = b.dataset.h;
    if (b.dataset.act === "delete" && !confirm("Delete shape " + h + " on " + b.dataset.t + "?\\n\\nConnected clients get 409 must-refetch and re-sync from scratch.")) return;
    b.disabled = true;
    try {
      if (b.dataset.act === "delete") await api("shapes/" + encodeURIComponent(h), { method: "DELETE" });
      else await api("shapes/" + encodeURIComponent(h) + "/compact", { method: "POST" });
      await tick();
    } catch (err) { if (err.message !== "unauthorized") alert("Failed: " + err.message); b.disabled = false; }
  });

  function renderPg(pg) {
    if (!pg.enabled) { $("pg").innerHTML = '<span class="muted">No DATABASE_URL configured (custom snapshot provider).</span>'; return; }
    if (pg.error) { $("pg").innerHTML = pill("crit", "query failed") + '<div class="sub mono" style="margin-top:6px">' + esc(pg.error) + "</div>"; return; }
    const sl = pg.slot, pub = pg.publication;
    const slotState = !sl.exists ? ["crit", "missing"] : sl.walStatus === "lost" ? ["crit", "WAL lost"] : sl.active ? ["good", "active"] : ["warn", "inactive"];
    const notFull = pub.tables.filter((t) => t.replicaIdentity !== "full");
    let html = "<dl>" +
      "<dt>Slot</dt><dd>" + pill(slotState[0], slotState[1]) + ' <span class="mono">' + esc(sl.name) + "</span></dd>";
    if (sl.exists) html +=
      "<dt>Lag (unconfirmed)</dt><dd>" + fmtBytes(sl.lagBytes) + "</dd>" +
      "<dt>WAL retained</dt><dd>" + fmtBytes(sl.retainedBytes) + (sl.walStatus ? ' <span class="muted">(' + esc(sl.walStatus) + ")</span>" : "") + "</dd>" +
      '<dt>Confirmed flush</dt><dd class="mono">' + esc(sl.confirmedFlushLsn) + "</dd>";
    html +=
      '<dt>Server LSN</dt><dd class="mono">' + esc(pg.server && pg.server.current_lsn) + ' <span class="muted">PG ' + esc(pg.server && pg.server.server_version) + " · wal_level " + esc(pg.server && pg.server.wal_level) + "</span></dd>" +
      "<dt>Publication</dt><dd>" + pill(pub.exists ? "good" : "crit", pub.exists ? "ok" : "missing") + ' <span class="mono">' + esc(pub.name) + "</span></dd>" +
      "<dt>Tables</dt><dd>" + (pub.tables.length ? pub.tables.map((t) => '<span class="mono">' + esc(t.table) + "</span>" + (t.replicaIdentity !== "full" ? " " + pill("warn", "identity " + t.replicaIdentity) : "")).join("<br>") : '<span class="muted">none yet</span>') + "</dd>" +
      "</dl>";
    if (notFull.length) html += '<div class="sub" style="margin-top:8px">Tables without REPLICA IDENTITY FULL send partial old rows on update/delete.</div>';
    $("pg").innerHTML = html;
  }

  async function tick() {
    if (timer) clearTimeout(timer);
    try {
      const s = await api("stats");
      showApp(); render(s);
      if (Date.now() - pgAt > 10000) { pgAt = Date.now(); api("postgres").then(renderPg).catch(() => {}); }
    } catch (err) {
      if (err.message === "unauthorized") return;
      $("conn").className = "pill crit"; $("conn").textContent = "server unreachable";
    }
    if (!paused) timer = setTimeout(tick, 2000);
  }
  function stop() { if (timer) clearTimeout(timer); timer = null; }
  function start() { pgAt = 0; tick(); }
  window.addEventListener("resize", () => lastStats && document.querySelectorAll(".chart").forEach((c) => sparkline(c, lastStats.history)));
  start();
})();
</script>
</body>
</html>
`;
