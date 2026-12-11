/**
 * Self-contained HTML/CSS/JS shell for the built-in `/dashboard` status UI.
 *
 * Styled to match the `electric-ts` website design system:
 * - Zero border-radius Swiss / Prime Intellect technical geometry
 * - Pitch-black `#040507` stage with 36px `+` coordinate crosshair grid (plus optional Swiss light mode)
 * - Cobalt `#1f69eb`, Electric Lime `#c4f86b`, Vermilion `#eb3615`, Lilac `#dab8ff`
 * - Zero external network requests; strict CSP (`default-src 'none'`).
 */

const FAVICON_SVG = encodeURIComponent(
  `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16" shape-rendering="crispEdges">` +
    `<rect x="5" y="1" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="1" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="6" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="8" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="11" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="13" y="2" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="3" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="7" y="3" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="11" y="3" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="2" y="4" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="4" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="9" y="4" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="14" y="4" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="5" width="9" height="1" fill="#1f69eb"/>` +
    `<rect x="13" y="5" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="2" y="6" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="6" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="6" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="7" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="7" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="1" y="8" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="8" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="8" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="14" y="8" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="2" y="9" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="9" width="4" height="1" fill="#1f69eb"/>` +
    `<rect x="3" y="10" width="5" height="1" fill="#1f69eb"/>` +
    `<rect x="9" y="10" width="5" height="1" fill="#1f69eb"/>` +
    `<rect x="2" y="11" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="11" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="8" y="11" width="5" height="1" fill="#1f69eb"/>` +
    `<rect x="4" y="12" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="7" y="12" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="12" width="3" height="1" fill="#1f69eb"/>` +
    `<rect x="5" y="13" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="8" y="13" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="10" y="13" width="2" height="1" fill="#1f69eb"/>` +
    `<rect x="6" y="14" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="9" y="14" width="1" height="1" fill="#1f69eb"/>` +
    `<rect x="6" y="6" width="4" height="4" fill="#ffffff"/>` +
    `</svg>`
);

export const DASHBOARD_HTML = `<!doctype html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>electric-ts — Status</title>
<link rel="icon" type="image/svg+xml" href="data:image/svg+xml,${FAVICON_SVG}" />
<style>
  :root {
    --stage-black: #040507;
    --stage-panel: #0a0d12;
    --stage-elevated: #0f141c;
    --paper: #ffffff;
    --paper-muted: #f5f6f8;
    --ink: #0b222c;
    --ink-muted: #4b616b;
    --cobalt: #1f69eb;
    --cobalt-hover: #1554c7;
    --cobalt-deep: #1248b3;
    --vermilion: #eb3615;
    --lime: #c4f86b;
    --lilac: #dab8ff;
    --amber: #f59e0b;
    --font-sans: "Geist", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    --font-mono: "Geist Mono", ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;

    /* Dark theme (default — matches website pitch-black hero stage) */
    --bg: #040507;
    --panel: #0a0d12;
    --panel-alt: #0e131b;
    --fg: #f4f6f8;
    --fg-muted: #8b9aa4;
    --fg-dim: #5d6c76;
    --hairline: rgba(255, 255, 255, 0.13);
    --hairline-strong: rgba(255, 255, 255, 0.24);
    --hover-bg: rgba(255, 255, 255, 0.045);
    --badge-bg: rgba(255, 255, 255, 0.06);
    --ok: #c4f86b;
    --ok-bg: rgba(196, 248, 107, 0.10);
    --ok-border: rgba(196, 248, 107, 0.35);
    --warn: #f59e0b;
    --warn-bg: rgba(245, 158, 11, 0.12);
    --warn-border: rgba(245, 158, 11, 0.40);
    --err: #eb3615;
    --err-bg: rgba(235, 54, 21, 0.14);
    --err-border: rgba(235, 54, 21, 0.45);
    --accent: #1f69eb;
    --accent-bg: rgba(31, 105, 235, 0.16);
    --accent-border: rgba(31, 105, 235, 0.45);
    --query-fg: #dab8ff;
    --query-bg: rgba(218, 184, 255, 0.12);
    --query-border: rgba(218, 184, 255, 0.35);
    --grid-bg: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='36' height='36' viewBox='0 0 36 36'%3E%3Cpath d='M18 15.5v5M15.5 18h5' stroke='rgba(255,255,255,0.13)' stroke-width='1'/%3E%3C/svg%3E");
  }

  html[data-theme="light"] {
    --bg: #f5f6f8;
    --panel: #ffffff;
    --panel-alt: #f7f8fa;
    --fg: #0b222c;
    --fg-muted: #4b616b;
    --fg-dim: #738892;
    --hairline: rgba(11, 34, 44, 0.14);
    --hairline-strong: rgba(11, 34, 44, 0.28);
    --hover-bg: rgba(11, 34, 44, 0.04);
    --badge-bg: #f4f6f9;
    --ok: #127a3e;
    --ok-bg: rgba(18, 122, 62, 0.08);
    --ok-border: rgba(18, 122, 62, 0.32);
    --warn: #b45309;
    --warn-bg: rgba(180, 83, 9, 0.08);
    --warn-border: rgba(180, 83, 9, 0.32);
    --err: #d12a0c;
    --err-bg: rgba(209, 42, 12, 0.08);
    --err-border: rgba(209, 42, 12, 0.32);
    --accent: #1f69eb;
    --accent-bg: rgba(31, 105, 235, 0.09);
    --accent-border: rgba(31, 105, 235, 0.35);
    --query-fg: #5b21b6;
    --query-bg: rgba(91, 33, 182, 0.08);
    --query-border: rgba(91, 33, 182, 0.30);
    --grid-bg: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='40' height='40' viewBox='0 0 40 40'%3E%3Cpath d='M20 17.5v5M17.5 20h5' stroke='rgba(11,34,44,0.10)' stroke-width='1'/%3E%3C/svg%3E");
  }

  * {
    box-sizing: border-box;
    border-radius: 0px;
  }

  ::selection {
    background: #1f69eb;
    color: #ffffff;
  }

  html, body {
    margin: 0;
    padding: 0;
    min-height: 100%;
    background-color: var(--bg);
    background-image: var(--grid-bg);
    background-position: center top;
    color: var(--fg);
    font-family: var(--font-sans);
    font-size: 13px;
    line-height: 1.45;
    -webkit-font-smoothing: antialiased;
    -moz-osx-font-smoothing: grayscale;
  }

  .mono {
    font-family: var(--font-mono);
    font-variant-numeric: tabular-nums;
  }

  .nums {
    font-variant-numeric: tabular-nums;
  }

  /* Sticky Website-style Top Nav */
  .topbar {
    position: sticky;
    top: 0;
    z-index: 40;
    width: 100%;
    border-bottom: 1px solid rgba(255, 255, 255, 0.15);
    background: rgba(4, 5, 7, 0.96);
    color: #ffffff;
    backdrop-filter: blur(10px);
  }

  .topbar-inner {
    margin: 0 auto;
    max-width: 1440px;
    height: 56px;
    display: flex;
    align-items: stretch;
    justify-content: space-between;
  }

  .topbar-left, .topbar-right {
    display: flex;
    align-items: stretch;
    min-width: 0;
  }

  .brand-emblem {
    width: 56px;
    flex-shrink: 0;
    display: flex;
    align-items: center;
    justify-content: center;
    background: #1f69eb;
    color: #ffffff;
  }

  .brand-title {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 0 16px;
    font-size: 14px;
    font-weight: 600;
    letter-spacing: -0.02em;
    color: #ffffff;
    border-right: 1px solid rgba(255, 255, 255, 0.15);
    white-space: nowrap;
  }

  .brand-pill {
    border: 1px solid rgba(255, 255, 255, 0.22);
    background: rgba(255, 255, 255, 0.06);
    padding: 2px 6px;
    font-family: var(--font-mono);
    font-size: 10px;
    letter-spacing: 0.12em;
    color: #d4d4d8;
    text-transform: uppercase;
  }

  .nav-meta {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 0 16px;
    font-family: var(--font-mono);
    font-size: 11px;
    letter-spacing: 0.08em;
    color: #a1a1aa;
    border-right: 1px solid rgba(255, 255, 255, 0.15);
    white-space: nowrap;
  }

  .nav-status {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 0 16px;
    border-left: 1px solid rgba(255, 255, 255, 0.15);
    font-family: var(--font-mono);
    font-size: 11px;
    letter-spacing: 0.10em;
    text-transform: uppercase;
    white-space: nowrap;
  }

  .sq-dot {
    width: 7px;
    height: 7px;
    display: inline-block;
    flex-shrink: 0;
    background: #71717a;
  }

  .sq-dot.ok { background: #c4f86b; box-shadow: 0 0 8px rgba(196, 248, 107, 0.55); }
  .sq-dot.warn { background: #f59e0b; }
  .sq-dot.err { background: #eb3615; box-shadow: 0 0 8px rgba(235, 54, 21, 0.55); }
  .sq-dot.accent { background: #1f69eb; }

  .nav-btn {
    appearance: none;
    border: none;
    border-left: 1px solid rgba(255, 255, 255, 0.15);
    background: transparent;
    color: #d4d4d8;
    padding: 0 16px;
    font-family: var(--font-mono);
    font-size: 11px;
    letter-spacing: 0.10em;
    text-transform: uppercase;
    cursor: pointer;
    transition: background-color 120ms ease, color 120ms ease;
    white-space: nowrap;
  }

  .nav-btn:hover {
    background: rgba(255, 255, 255, 0.08);
    color: #ffffff;
  }

  .nav-btn.primary {
    background: #ffffff;
    color: #040507;
    font-weight: 600;
    border-left-color: #ffffff;
  }

  .nav-btn.primary:hover {
    background: #1f69eb;
    color: #ffffff;
    border-left-color: #1f69eb;
  }

  /* Main Swiss Framed Container */
  .frame {
    margin: 0 auto;
    max-width: 1440px;
    border-left: 1px solid var(--hairline);
    border-right: 1px solid var(--hairline);
    min-height: calc(100vh - 56px);
  }

  /* Banner / Toast */
  .banner {
    display: none;
    padding: 10px 24px;
    border-bottom: 1px solid var(--hairline);
    font-family: var(--font-mono);
    font-size: 11px;
    letter-spacing: 0.06em;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
  }

  .banner.show { display: flex; }
  .banner.err { background: var(--err-bg); color: var(--err); border-bottom-color: var(--err-border); }
  .banner.ok { background: var(--ok-bg); color: var(--ok); border-bottom-color: var(--ok-border); }

  /* Section Header Band */
  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 12px;
    padding: 14px 24px;
    background: var(--panel);
    border-bottom: 1px solid var(--hairline);
  }

  .section-tag {
    display: inline-flex;
    align-items: center;
    gap: 10px;
    font-family: var(--font-mono);
    font-size: 11px;
    letter-spacing: 0.14em;
    text-transform: uppercase;
    color: var(--fg);
  }

  .section-num {
    color: var(--accent);
    font-weight: 600;
  }

  .section-sub {
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--fg-muted);
    letter-spacing: 0.04em;
  }

  /* Hairline Grid System (matches capabilities.tsx gap-px grid) */
  .grid-4 {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 1px;
    background: var(--hairline);
    border-bottom: 1px solid var(--hairline);
  }

  .grid-2 {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 1px;
    background: var(--hairline);
    border-bottom: 1px solid var(--hairline);
  }

  .cell {
    background: var(--panel);
    padding: 20px 24px;
    min-width: 0;
  }

  .cell-alt {
    background: var(--panel-alt);
  }

  .k-label {
    font-family: var(--font-mono);
    font-size: 10px;
    letter-spacing: 0.13em;
    text-transform: uppercase;
    color: var(--fg-muted);
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .k-val {
    margin-top: 8px;
    font-size: 26px;
    font-weight: 500;
    letter-spacing: -0.03em;
    line-height: 1.1;
    color: var(--fg);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .k-sub {
    margin-top: 8px;
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--fg-muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  /* Sparklines */
  .spark-wrap {
    margin-top: 14px;
    position: relative;
    height: 54px;
    border: 1px solid var(--hairline);
    background: var(--panel-alt);
    cursor: crosshair;
  }

  .spark-wrap svg {
    display: block;
    width: 100%;
    height: 100%;
  }

  .spark-readout {
    font-family: var(--font-mono);
    font-size: 10px;
    color: var(--fg-muted);
    letter-spacing: 0.04em;
  }

  /* Key-value metadata rows */
  .kv-list {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 10px 24px;
    margin-top: 14px;
  }

  .kv-item {
    min-width: 0;
    border-top: 1px solid var(--hairline);
    padding-top: 8px;
  }

  .kv-k {
    font-family: var(--font-mono);
    font-size: 10px;
    letter-spacing: 0.10em;
    text-transform: uppercase;
    color: var(--fg-muted);
  }

  .kv-v {
    margin-top: 3px;
    font-family: var(--font-mono);
    font-size: 12px;
    color: var(--fg);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  /* Pills / Badges */
  .pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 2px 7px;
    border: 1px solid var(--hairline);
    background: var(--badge-bg);
    font-family: var(--font-mono);
    font-size: 10px;
    letter-spacing: 0.10em;
    text-transform: uppercase;
    color: var(--fg-muted);
    white-space: nowrap;
  }

  .pill.ok { color: var(--ok); background: var(--ok-bg); border-color: var(--ok-border); }
  .pill.warn { color: var(--warn); background: var(--warn-bg); border-color: var(--warn-border); }
  .pill.err { color: var(--err); background: var(--err-bg); border-color: var(--err-border); }
  .pill.accent { color: #ffffff; background: var(--accent); border-color: var(--accent); }
  .pill.shape { color: var(--accent); background: var(--accent-bg); border-color: var(--accent-border); }
  .pill.query { color: var(--query-fg); background: var(--query-bg); border-color: var(--query-border); }

  /* Publication Tables Chips */
  .pub-tables {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    margin-top: 12px;
  }

  /* Shapes & Live Queries Toolbar + Table */
  .toolbar {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 12px;
    padding: 12px 24px;
    background: var(--panel-alt);
    border-bottom: 1px solid var(--hairline);
  }

  .filter-tabs {
    display: inline-flex;
    border: 1px solid var(--hairline);
  }

  .filter-tab {
    appearance: none;
    border: none;
    border-right: 1px solid var(--hairline);
    background: var(--panel);
    color: var(--fg-muted);
    padding: 6px 12px;
    font-family: var(--font-mono);
    font-size: 10px;
    letter-spacing: 0.12em;
    text-transform: uppercase;
    cursor: pointer;
  }

  .filter-tab:last-child { border-right: none; }
  .filter-tab:hover { background: var(--hover-bg); color: var(--fg); }
  .filter-tab.active { background: var(--accent); color: #ffffff; }

  .search-input {
    width: 280px;
    max-width: 100%;
    padding: 6px 10px;
    border: 1px solid var(--hairline);
    background: var(--panel);
    color: var(--fg);
    font-family: var(--font-mono);
    font-size: 12px;
    outline: none;
  }

  .search-input:focus {
    border-color: var(--accent);
  }

  .table-wrap {
    width: 100%;
    overflow-x: auto;
    background: var(--panel);
    border-bottom: 1px solid var(--hairline);
  }

  table {
    width: 100%;
    border-collapse: collapse;
    text-align: left;
  }

  thead th {
    padding: 10px 16px;
    border-bottom: 1px solid var(--hairline);
    background: var(--panel-alt);
    font-family: var(--font-mono);
    font-size: 10px;
    font-weight: 500;
    letter-spacing: 0.12em;
    text-transform: uppercase;
    color: var(--fg-muted);
    white-space: nowrap;
  }

  tbody td {
    padding: 11px 16px;
    border-bottom: 1px solid var(--hairline);
    vertical-align: middle;
  }

  tbody tr:hover {
    background: var(--hover-bg);
  }

  .num-col {
    text-align: right;
    white-space: nowrap;
  }

  .target-main {
    font-family: var(--font-mono);
    font-size: 12px;
    color: var(--fg);
    max-width: 380px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .target-sub {
    margin-top: 3px;
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--fg-muted);
    max-width: 380px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }

  .handle-code {
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--fg-muted);
  }

  .actions-cell {
    display: flex;
    gap: 6px;
    justify-content: flex-end;
    white-space: nowrap;
  }

  .btn {
    appearance: none;
    border: 1px solid var(--hairline-strong);
    background: transparent;
    color: var(--fg);
    padding: 4px 10px;
    font-family: var(--font-mono);
    font-size: 10px;
    letter-spacing: 0.10em;
    text-transform: uppercase;
    cursor: pointer;
    transition: background-color 120ms ease, border-color 120ms ease, color 120ms ease;
  }

  .btn:hover:not(:disabled) {
    border-color: var(--accent);
    background: var(--accent-bg);
    color: var(--fg);
  }

  .btn.danger:hover:not(:disabled) {
    border-color: var(--err);
    background: var(--err-bg);
    color: var(--err);
  }

  .btn:disabled {
    opacity: 0.45;
    cursor: not-allowed;
  }

  .empty-state {
    padding: 48px 24px;
    text-align: center;
    font-family: var(--font-mono);
    font-size: 12px;
    color: var(--fg-muted);
  }

  /* Sign-in Gate */
  .auth-stage {
    display: none;
    min-height: calc(100vh - 56px);
    align-items: center;
    justify-content: center;
    padding: 24px;
  }

  .auth-stage.show {
    display: flex;
  }

  .auth-card {
    width: 100%;
    max-width: 420px;
    background: var(--panel);
    border: 1px solid var(--hairline-strong);
  }

  .auth-head {
    padding: 20px 24px;
    border-bottom: 1px solid var(--hairline);
    display: flex;
    align-items: center;
    gap: 12px;
  }

  .auth-icon {
    width: 32px;
    height: 32px;
    background: #1f69eb;
    color: #ffffff;
    display: flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }

  .auth-body {
    padding: 24px;
  }

  .auth-label {
    display: block;
    font-family: var(--font-mono);
    font-size: 10px;
    letter-spacing: 0.12em;
    text-transform: uppercase;
    color: var(--fg-muted);
    margin-bottom: 8px;
  }

  .auth-input {
    width: 100%;
    padding: 10px 12px;
    border: 1px solid var(--hairline-strong);
    background: var(--panel-alt);
    color: var(--fg);
    font-family: var(--font-mono);
    font-size: 13px;
    outline: none;
  }

  .auth-input:focus {
    border-color: var(--accent);
  }

  .auth-submit {
    margin-top: 14px;
    width: 100%;
    padding: 10px 16px;
    border: 1px solid #1f69eb;
    background: #1f69eb;
    color: #ffffff;
    font-family: var(--font-mono);
    font-size: 11px;
    font-weight: 600;
    letter-spacing: 0.12em;
    text-transform: uppercase;
    cursor: pointer;
  }

  .auth-submit:hover {
    background: #1554c7;
  }

  .auth-err {
    margin-top: 12px;
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--err);
    min-height: 16px;
  }

  .footer-bar {
    padding: 12px 24px;
    background: var(--panel);
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 12px;
    font-family: var(--font-mono);
    font-size: 11px;
    color: var(--fg-muted);
  }

  @media (max-width: 1024px) {
    .grid-4 { grid-template-columns: repeat(2, minmax(0, 1fr)); }
    .grid-2 { grid-template-columns: 1fr; }
    .nav-meta { display: none; }
  }

  @media (max-width: 640px) {
    .grid-4 { grid-template-columns: 1fr; }
    .kv-list { grid-template-columns: 1fr; }
    .brand-pill { display: none; }
    .cell { padding: 16px; }
    .section-head, .toolbar { padding: 12px 16px; }
  }
</style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="topbar-left">
        <div class="brand-emblem" aria-hidden="true">
          <svg width="20" height="20" viewBox="0 0 20 20" fill="none">
            <path d="M11.5 2L4 11H10L8.5 18L16 9H10L11.5 2Z" fill="currentColor"/>
          </svg>
        </div>
        <div class="brand-title">
          <span>electric-ts</span>
          <span class="brand-pill">STATUS</span>
        </div>
        <div class="nav-meta" id="nav-runtime">NODE · PID —</div>
      </div>
      <div class="topbar-right">
        <div class="nav-status" id="nav-status">
          <span class="sq-dot" id="nav-dot"></span>
          <span id="nav-status-text">CONNECTING</span>
        </div>
        <button type="button" class="nav-btn" id="btn-refresh">REFRESH</button>
        <button type="button" class="nav-btn" id="btn-theme">LIGHT</button>
        <button type="button" class="nav-btn primary" id="btn-signout" style="display:none">SIGN OUT</button>
      </div>
    </div>
  </header>

  <div class="auth-stage" id="auth-stage">
    <div class="auth-card">
      <div class="auth-head">
        <div class="auth-icon" aria-hidden="true">
          <svg width="16" height="16" viewBox="0 0 20 20" fill="none">
            <path d="M11.5 2L4 11H10L8.5 18L16 9H10L11.5 2Z" fill="currentColor"/>
          </svg>
        </div>
        <div>
          <div style="font-weight:600;font-size:14px;letter-spacing:-0.02em">electric-ts // Status Console</div>
          <div class="mono" style="font-size:10px;letter-spacing:0.10em;color:var(--fg-muted);text-transform:uppercase">AUTHENTICATION REQUIRED</div>
        </div>
      </div>
      <form class="auth-body" id="auth-form">
        <label class="auth-label" for="secret-input">ELECTRIC_SECRET</label>
        <input class="auth-input" id="secret-input" type="password" autocomplete="current-password" placeholder="Enter server secret" required />
        <button class="auth-submit" type="submit">UNLOCK STATUS CONSOLE</button>
        <div class="auth-err" id="auth-err"></div>
      </form>
    </div>
  </div>

  <main class="frame" id="app-main" style="display:none">
    <div class="banner" id="banner">
      <span id="banner-text"></span>
      <button type="button" class="btn" id="banner-close">DISMISS</button>
    </div>

    <!-- 01 // REPLICATION & POSTGRES -->
    <div class="section-head">
      <div class="section-tag"><span class="section-num">01</span><span>REPLICATION &amp; POSTGRES</span></div>
      <div class="section-sub" id="pg-updated">POLLING EVERY 2S · PG CACHED 10S</div>
    </div>
    <div class="grid-2">
      <div class="cell">
        <div class="k-label">
          <span>WAL REPLICATION STREAM</span>
          <span class="pill" id="rep-pill">CHECKING</span>
        </div>
        <div class="k-val mono" id="rep-lsn">0/0</div>
        <div class="k-sub" id="rep-rate">Ingest rate: 0 B/s</div>
        <div class="kv-list">
          <div class="kv-item">
            <div class="kv-k">REPLICATION SLOT</div>
            <div class="kv-v" id="rep-slot">—</div>
          </div>
          <div class="kv-item">
            <div class="kv-k">PUBLICATION</div>
            <div class="kv-v" id="rep-pub">—</div>
          </div>
          <div class="kv-item">
            <div class="kv-k">UNCONFIRMED LAG</div>
            <div class="kv-v" id="pg-lag">—</div>
          </div>
          <div class="kv-item">
            <div class="kv-k">RETAINED WAL</div>
            <div class="kv-v" id="pg-retained">—</div>
          </div>
        </div>
      </div>

      <div class="cell">
        <div class="k-label">
          <span>POSTGRES HEALTH &amp; PUBLICATION TABLES</span>
          <span class="pill" id="pg-pill">PENDING</span>
        </div>
        <div class="k-val mono" id="pg-server-lsn">—</div>
        <div class="k-sub" id="pg-version">Waiting for Postgres health probe…</div>
        <div class="kv-list">
          <div class="kv-item">
            <div class="kv-k">CONFIRMED FLUSH LSN</div>
            <div class="kv-v" id="pg-flush">—</div>
          </div>
          <div class="kv-item">
            <div class="kv-k">SLOT WAL STATUS</div>
            <div class="kv-v" id="pg-wal-status">—</div>
          </div>
        </div>
        <div class="pub-tables" id="pg-tables"></div>
      </div>
    </div>

    <!-- 02 // RUNTIME TELEMETRY -->
    <div class="section-head">
      <div class="section-tag"><span class="section-num">02</span><span>RUNTIME TELEMETRY</span></div>
      <div class="section-sub" id="rt-uptime">UPTIME —</div>
    </div>
    <div class="grid-4">
      <div class="cell">
        <div class="k-label">
          <span>WAL INGEST RATE</span>
          <span class="spark-readout" id="sp-wal-readout">5M</span>
        </div>
        <div class="k-val nums" id="m-wal">0 B/s</div>
        <div class="k-sub" id="m-wal-sub">LSN delta / sec</div>
        <div class="spark-wrap" data-spark="lsnBytesPerSec" data-color="#1f69eb" data-unit="B/s" id="sp-wal"></div>
      </div>

      <div class="cell">
        <div class="k-label">
          <span>MEMORY RSS</span>
          <span class="spark-readout" id="sp-rss-readout">5M</span>
        </div>
        <div class="k-val nums" id="m-rss">0 MiB</div>
        <div class="k-sub" id="m-heap">Heap: 0 / 0 MiB · Ext: 0 MiB</div>
        <div class="spark-wrap" data-spark="rssBytes" data-color="#dab8ff" data-unit="bytes" id="sp-rss"></div>
      </div>

      <div class="cell">
        <div class="k-label">
          <span>EVENT LOOP P99</span>
          <span class="spark-readout" id="sp-loop-readout">5M</span>
        </div>
        <div class="k-val nums" id="m-loop">0.0 ms</div>
        <div class="k-sub" id="m-cpu">CPU: 0.0% · mean 0.0 ms · max 0.0 ms</div>
        <div class="spark-wrap" data-spark="eventLoopP99Ms" data-color="#f59e0b" data-unit="ms" id="sp-loop"></div>
      </div>

      <div class="cell">
        <div class="k-label">
          <span>LIVE CLIENTS</span>
          <span class="spark-readout" id="sp-clients-readout">5M</span>
        </div>
        <div class="k-val nums" id="m-clients">0</div>
        <div class="k-sub" id="m-clients-sub">SSE: 0 · Long-poll: 0 · Sockets: —</div>
        <div class="spark-wrap" data-spark="liveClients" data-color="#c4f86b" data-unit="clients" id="sp-clients"></div>
      </div>
    </div>

    <!-- 03 // STORAGE -->
    <div class="section-head">
      <div class="section-tag"><span class="section-num">03</span><span>STORAGE ENGINE</span></div>
      <div class="section-sub" id="st-kind-sub">SQLITE PERSISTENCE</div>
    </div>
    <div class="grid-4">
      <div class="cell">
        <div class="k-label"><span>BACKEND</span></div>
        <div class="k-val mono" id="st-kind">—</div>
        <div class="k-sub" id="st-path">—</div>
      </div>
      <div class="cell">
        <div class="k-label"><span>DATABASE FILE</span></div>
        <div class="k-val nums" id="st-db-size">—</div>
        <div class="k-sub">Main SQLite file</div>
      </div>
      <div class="cell">
        <div class="k-label"><span>SQLITE WAL FILE</span></div>
        <div class="k-val nums" id="st-wal-size">—</div>
        <div class="k-sub">Uncheckpointed WAL pages</div>
      </div>
      <div class="cell">
        <div class="k-label"><span>REGISTERED HANDLES</span></div>
        <div class="k-val nums" id="st-handles">0</div>
        <div class="k-sub" id="st-handles-sub">0 shapes · 0 live SQL</div>
      </div>
    </div>

    <!-- 04 // SHAPES & LIVE QUERIES -->
    <div class="section-head">
      <div class="section-tag"><span class="section-num">04</span><span>SHAPES &amp; LIVE QUERIES</span></div>
      <div class="section-sub" id="shapes-summary">0 TOTAL</div>
    </div>
    <div class="toolbar">
      <div class="filter-tabs" role="tablist">
        <button type="button" class="filter-tab active" data-filter="all">ALL</button>
        <button type="button" class="filter-tab" data-filter="shape">SHAPES</button>
        <button type="button" class="filter-tab" data-filter="query">LIVE SQL</button>
      </div>
      <input type="search" class="search-input" id="shape-search" placeholder="Filter by table, SQL, handle, status…" />
    </div>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>TYPE</th>
            <th>TARGET / QUERY</th>
            <th>STATUS</th>
            <th class="num-col">ROWS</th>
            <th class="num-col">LOG</th>
            <th class="num-col">CHUNKS</th>
            <th>OFFSET</th>
            <th>HANDLE</th>
            <th class="num-col">AGE</th>
            <th class="num-col">ACTIONS</th>
          </tr>
        </thead>
        <tbody id="shapes-tbody">
          <tr><td colspan="10" class="empty-state">Loading shapes and live queries…</td></tr>
        </tbody>
      </table>
    </div>

    <div class="footer-bar">
      <span id="footer-left">electric-ts · Built-in Status Console</span>
      <span id="footer-right">Last updated: —</span>
    </div>
  </main>

<script>
(() => {
  const BASE = location.pathname.replace(/\\/+$/, "");
  const API = BASE + "/api";
  const SECRET_KEY = "electric_ts_dashboard_secret";
  const THEME_KEY = "electric_ts_dashboard_theme";

  let secret = sessionStorage.getItem(SECRET_KEY) || "";
  let requiresAuth = false;
  let filterKind = "all";
  let searchQuery = "";
  let lastStats = null;
  let lastPg = null;
  let pollTimer = null;
  let pgTimer = null;

  const $ = (id) => document.getElementById(id);

  // Strip ?secret= from URL on load so it doesn't linger in browser history
  const qs = new URLSearchParams(location.search);
  if (qs.has("secret")) {
    secret = qs.get("secret") || "";
    if (secret) sessionStorage.setItem(SECRET_KEY, secret);
    qs.delete("secret");
    const clean = location.pathname + (qs.toString() ? "?" + qs.toString() : "") + location.hash;
    history.replaceState(null, "", clean);
  }

  // Theme initialization (default dark to match website hero stage)
  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    $("btn-theme").textContent = theme === "dark" ? "LIGHT" : "DARK";
    try { localStorage.setItem(THEME_KEY, theme); } catch {}
  }
  const savedTheme = (() => { try { return localStorage.getItem(THEME_KEY); } catch { return null; } })();
  applyTheme(savedTheme === "light" ? "light" : "dark");
  $("btn-theme").addEventListener("click", () => {
    const cur = document.documentElement.getAttribute("data-theme");
    applyTheme(cur === "dark" ? "light" : "dark");
  });

  function showBanner(msg, kind) {
    const el = $("banner");
    el.className = "banner show " + (kind || "ok");
    $("banner-text").textContent = msg;
  }
  $("banner-close").addEventListener("click", () => {
    $("banner").className = "banner";
  });

  function showAuth(errMsg) {
    requiresAuth = true;
    stopPolling();
    $("app-main").style.display = "none";
    $("auth-stage").classList.add("show");
    $("btn-signout").style.display = "none";
    $("nav-dot").className = "sq-dot warn";
    $("nav-status-text").textContent = "LOCKED";
    $("auth-err").textContent = errMsg || "";
    $("secret-input").focus();
  }

  function showApp() {
    $("auth-stage").classList.remove("show");
    $("app-main").style.display = "block";
    $("btn-signout").style.display = secret ? "inline-block" : "none";
  }

  $("auth-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    secret = $("secret-input").value.trim();
    if (!secret) return;
    sessionStorage.setItem(SECRET_KEY, secret);
    $("auth-err").textContent = "";
    const ok = await fetchStats();
    if (ok) {
      showApp();
      fetchPg();
      startPolling();
    }
  });

  $("btn-signout").addEventListener("click", () => {
    secret = "";
    sessionStorage.removeItem(SECRET_KEY);
    $("secret-input").value = "";
    showAuth("");
  });

  $("btn-refresh").addEventListener("click", () => {
    fetchStats();
    fetchPg(true);
  });

  document.querySelectorAll(".filter-tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      filterKind = btn.getAttribute("data-filter") || "all";
      document.querySelectorAll(".filter-tab").forEach((b) => b.classList.toggle("active", b === btn));
      if (lastStats) renderShapes(lastStats);
    });
  });

  $("shape-search").addEventListener("input", (e) => {
    searchQuery = (e.target.value || "").trim().toLowerCase();
    if (lastStats) renderShapes(lastStats);
  });

  async function apiFetch(path, init) {
    const headers = new Headers((init && init.headers) || {});
    if (secret) headers.set("Authorization", "Bearer " + secret);
    const res = await fetch(API + path, Object.assign({}, init, { headers }));
    if (res.status === 401) {
      sessionStorage.removeItem(SECRET_KEY);
      showAuth(secret ? "Invalid secret. Please try again." : "");
      return null;
    }
    return res;
  }

  function fmtBytes(n) {
    if (n === null || n === undefined || !Number.isFinite(n)) return "—";
    if (n < 1024) return Math.round(n) + " B";
    const units = ["KiB", "MiB", "GiB", "TiB"];
    let v = n / 1024;
    let i = 0;
    while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
    return (v >= 100 ? v.toFixed(0) : v >= 10 ? v.toFixed(1) : v.toFixed(2)) + " " + units[i];
  }

  function fmtRate(n) {
    if (!Number.isFinite(n) || n <= 0) return "0 B/s";
    return fmtBytes(n) + "/s";
  }

  function fmtUptime(sec) {
    if (!Number.isFinite(sec)) return "—";
    const d = Math.floor(sec / 86400);
    const h = Math.floor((sec % 86400) / 3600);
    const m = Math.floor((sec % 3600) / 60);
    const s = Math.floor(sec % 60);
    if (d > 0) return d + "d " + h + "h " + m + "m";
    if (h > 0) return h + "h " + m + "m " + s + "s";
    if (m > 0) return m + "m " + s + "s";
    return s + "s";
  }

  function fmtAge(createdAtMs, now) {
    if (!createdAtMs) return "—";
    const sec = Math.max(0, Math.floor((now - createdAtMs) / 1000));
    if (sec < 60) return sec + "s";
    if (sec < 3600) return Math.floor(sec / 60) + "m";
    if (sec < 86400) return Math.floor(sec / 3600) + "h";
    return Math.floor(sec / 86400) + "d";
  }

  function fmtSparkVal(val, unit) {
    if (unit === "bytes") return fmtBytes(val);
    if (unit === "B/s") return fmtRate(val);
    if (unit === "ms") return val.toFixed(1) + " ms";
    return String(Math.round(val));
  }

  function esc(s) {
    return String(s).replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  }

  function renderSparkline(container, history, key, color, unit, readoutEl) {
    const w = 240;
    const h = 54;
    const pad = 4;
    if (!history || history.length === 0) {
      container.innerHTML = '<svg viewBox="0 0 240 54" preserveAspectRatio="none"></svg>';
      return;
    }
    const vals = history.map((pt) => Number(pt[key] || 0));
    const max = Math.max(1e-9, ...vals);
    const step = vals.length > 1 ? w / (vals.length - 1) : w;
    const pts = vals.map((v, i) => {
      const x = vals.length > 1 ? i * step : w;
      const y = h - pad - (v / max) * (h - pad * 2);
      return [x, y];
    });
    const poly = pts.map((p) => p[0].toFixed(1) + "," + p[1].toFixed(1)).join(" ");
    const area = "0," + h + " " + poly + " " + w + "," + h;
    container.innerHTML =
      '<svg viewBox="0 0 ' + w + ' ' + h + '" preserveAspectRatio="none">' +
      '<polygon points="' + area + '" fill="' + color + '" fill-opacity="0.14" />' +
      '<polyline points="' + poly + '" fill="none" stroke="' + color + '" stroke-width="1.5" vector-effect="non-scaling-stroke" />' +
      '<line class="spark-guide" x1="0" y1="0" x2="0" y2="' + h + '" stroke="' + color + '" stroke-width="1" stroke-dasharray="2,2" opacity="0" vector-effect="non-scaling-stroke" />' +
      "</svg>";

    container.onmousemove = (ev) => {
      const rect = container.getBoundingClientRect();
      const ratio = Math.max(0, Math.min(1, (ev.clientX - rect.left) / Math.max(1, rect.width)));
      const idx = Math.min(history.length - 1, Math.round(ratio * (history.length - 1)));
      const pt = history[idx];
      const v = Number(pt[key] || 0);
      const t = new Date(pt.t).toLocaleTimeString([], { hour12: false });
      readoutEl.textContent = fmtSparkVal(v, unit) + " @ " + t;
      const guide = container.querySelector(".spark-guide");
      if (guide) {
        const gx = pts[idx][0].toFixed(1);
        guide.setAttribute("x1", gx);
        guide.setAttribute("x2", gx);
        guide.setAttribute("opacity", "0.9");
      }
    };
    container.onmouseleave = () => {
      readoutEl.textContent = "5M · MAX " + fmtSparkVal(max, unit);
      const guide = container.querySelector(".spark-guide");
      if (guide) guide.setAttribute("opacity", "0");
    };
    if (!container.matches(":hover")) {
      readoutEl.textContent = "5M · MAX " + fmtSparkVal(max, unit);
    }
  }

  function renderStats(data) {
    lastStats = data;
    const rep = data.replication;
    const rt = data.runtime;
    const st = data.storage;

    // Topbar
    $("nav-runtime").textContent = rt.runtime.toUpperCase() + " · PID " + rt.pid;
    if (!rep.enabled) {
      $("nav-dot").className = "sq-dot accent";
      $("nav-status-text").textContent = "LOCAL MODE";
    } else if (rep.connected) {
      $("nav-dot").className = "sq-dot ok";
      $("nav-status-text").textContent = "LIVE · CONNECTED";
    } else {
      $("nav-dot").className = "sq-dot err";
      $("nav-status-text").textContent = "DISCONNECTED";
    }

    // Section 01: Replication
    const repPill = $("rep-pill");
    if (!rep.enabled) {
      repPill.className = "pill";
      repPill.textContent = "DISABLED";
    } else if (rep.connected) {
      repPill.className = "pill ok";
      repPill.textContent = "CONNECTED";
    } else {
      repPill.className = "pill err";
      repPill.textContent = "DISCONNECTED";
    }
    $("rep-lsn").textContent = rep.lastAppliedLsn || "0/0";
    $("rep-rate").textContent = "Ingest rate: " + fmtRate(rep.lsnBytesPerSec);
    $("rep-slot").textContent = rep.slotName || "—";
    $("rep-pub").textContent = rep.publicationName || "—";

    // Section 02: Runtime
    $("rt-uptime").textContent = "UPTIME " + fmtUptime(rt.uptimeSec).toUpperCase() + " · " + rt.runtime.toUpperCase();
    $("m-wal").textContent = fmtRate(rep.lsnBytesPerSec);
    $("m-rss").textContent = fmtBytes(rt.rssBytes);
    $("m-heap").textContent = "Heap: " + fmtBytes(rt.heapUsedBytes) + " / " + fmtBytes(rt.heapTotalBytes) + " · Ext: " + fmtBytes(rt.externalBytes);
    $("m-loop").textContent = rt.eventLoop.p99Ms.toFixed(1) + " ms";
    $("m-cpu").textContent = "CPU: " + rt.cpuPercent.toFixed(1) + "% · mean " + rt.eventLoop.meanMs.toFixed(1) + " ms · max " + rt.eventLoop.maxMs.toFixed(1) + " ms";
    const totalLive = rt.liveClients.sse + rt.liveClients.longPoll;
    $("m-clients").textContent = String(totalLive);
    $("m-clients-sub").textContent =
      "SSE: " + rt.liveClients.sse + " · Long-poll: " + rt.liveClients.longPoll +
      " · Sockets: " + (rt.openConnections === null ? "—" : rt.openConnections);

    renderSparkline($("sp-wal"), data.history, "lsnBytesPerSec", "#1f69eb", "B/s", $("sp-wal-readout"));
    renderSparkline($("sp-rss"), data.history, "rssBytes", "#dab8ff", "bytes", $("sp-rss-readout"));
    renderSparkline($("sp-loop"), data.history, "eventLoopP99Ms", "#f59e0b", "ms", $("sp-loop-readout"));
    renderSparkline($("sp-clients"), data.history, "liveClients", "#c4f86b", "clients", $("sp-clients-readout"));

    // Section 03: Storage
    $("st-kind").textContent = st.kind.toUpperCase();
    $("st-kind-sub").textContent = st.kind === "sqlite" ? "NODE:SQLITE WAL MODE" : st.kind.toUpperCase() + " BACKEND";
    $("st-path").textContent = st.path || (st.kind === "memory" ? ":memory:" : "custom store");
    $("st-db-size").textContent = st.fileBytes !== null ? fmtBytes(st.fileBytes) : "—";
    $("st-wal-size").textContent = st.walBytes !== null ? fmtBytes(st.walBytes) : "—";

    const shapeCount = data.shapes.rows.filter((r) => r.kind === "shape").length;
    const queryCount = data.shapes.rows.filter((r) => r.kind === "query").length;
    $("st-handles").textContent = String(data.shapes.total);
    $("st-handles-sub").textContent = shapeCount + " shapes · " + queryCount + " live SQL";

    renderShapes(data);
    $("footer-right").textContent = "Last updated: " + new Date(data.now).toLocaleTimeString([], { hour12: false });
  }

  function renderPg(pg) {
    lastPg = pg;
    const pill = $("pg-pill");
    const tablesEl = $("pg-tables");
    if (!pg || !pg.enabled) {
      pill.className = "pill";
      pill.textContent = "NO DATABASE_URL";
      $("pg-server-lsn").textContent = "—";
      $("pg-version").textContent = "Server running with custom snapshot provider";
      $("pg-lag").textContent = "—";
      $("pg-retained").textContent = "—";
      $("pg-flush").textContent = "—";
      $("pg-wal-status").textContent = "—";
      tablesEl.innerHTML = "";
      return;
    }
    if (pg.error) {
      pill.className = "pill err";
      pill.textContent = "ERROR";
      $("pg-server-lsn").textContent = "UNREACHABLE";
      $("pg-version").textContent = pg.error;
      tablesEl.innerHTML = "";
      return;
    }

    const slot = pg.slot || {};
    const pub = pg.publication || {};
    const srv = pg.server || {};

    $("pg-server-lsn").textContent = srv.current_lsn || "—";
    $("pg-version").textContent =
      "PostgreSQL " + (srv.server_version || "?") + " · wal_level=" + (srv.wal_level || "?");
    $("pg-lag").textContent = slot.exists ? fmtBytes(slot.lagBytes) : "SLOT MISSING";
    $("pg-retained").textContent = slot.exists ? fmtBytes(slot.retainedBytes) : "—";
    $("pg-flush").textContent = slot.confirmedFlushLsn || "—";
    $("pg-wal-status").textContent = slot.exists
      ? (slot.walStatus || "unknown") + (slot.active ? " (pid " + slot.activePid + ")" : " (inactive)")
      : "missing";

    if (!slot.exists || slot.walStatus === "lost") {
      pill.className = "pill err";
      pill.textContent = !slot.exists ? "SLOT MISSING" : "WAL LOST";
    } else if (!slot.active || !pub.exists) {
      pill.className = "pill warn";
      pill.textContent = !slot.active ? "SLOT INACTIVE" : "PUB MISSING";
    } else {
      pill.className = "pill ok";
      pill.textContent = "HEALTHY";
    }

    if (pub.exists && pub.tables && pub.tables.length > 0) {
      tablesEl.innerHTML = pub.tables.map((t) => {
        const isFull = t.replicaIdentity === "full";
        return '<span class="pill ' + (isFull ? "ok" : "warn") + '" title="REPLICA IDENTITY ' + esc(t.replicaIdentity || "unknown") + '">' +
          esc(t.table) + (isFull ? "" : " · " + esc((t.replicaIdentity || "?").toUpperCase())) +
          "</span>";
      }).join("");
    } else if (pub.exists && pub.allTables) {
      tablesEl.innerHTML = '<span class="pill ok">FOR ALL TABLES</span>';
    } else if (pub.exists) {
      tablesEl.innerHTML = '<span class="pill">TABLES: NONE YET</span>';
    } else {
      tablesEl.innerHTML = '<span class="pill warn">PUBLICATION NOT FOUND</span>';
    }
  }

  function renderShapes(data) {
    const tbody = $("shapes-tbody");
    const all = data.shapes.rows || [];
    const filtered = all.filter((r) => {
      if (filterKind !== "all" && r.kind !== filterKind) return false;
      if (!searchQuery) return true;
      const hay = [r.table, r.where || "", r.sql || "", r.handle, r.status, r.kind].join(" ").toLowerCase();
      return hay.includes(searchQuery);
    });

    $("shapes-summary").textContent =
      filtered.length + " SHOWN · " + data.shapes.total + " TOTAL" +
      (data.shapes.truncated ? " (TRUNCATED)" : "");

    if (filtered.length === 0) {
      tbody.innerHTML = '<tr><td colspan="10" class="empty-state">' +
        (all.length === 0 ? "No active shapes or live queries yet." : "No matching handles for current filter.") +
        "</td></tr>";
      return;
    }

    tbody.innerHTML = filtered.map((r) => {
      const kindBadge = r.kind === "query"
        ? '<span class="pill query">LIVE SQL</span>'
        : '<span class="pill shape">SHAPE</span>';
      const modeBadge = r.executionMode === "dbsp"
        ? ' <span class="pill" title="DBSP Incremental View Maintenance">DBSP</span>'
        : "";
      const stCls = r.status === "active" ? "ok" : r.status === "hibernated" ? "warn" : r.status === "invalidated" ? "err" : "";
      const mainTarget = r.kind === "query" && r.sql ? r.sql : r.table;
      const subParts = [];
      if (r.kind === "query" && r.table) subParts.push("tables: " + r.table);
      if (r.where) subParts.push("WHERE " + r.where);
      if (r.columns && r.columns.length) subParts.push("cols: " + r.columns.join(", "));
      const subLine = subParts.join(" · ");
      const canCompact = r.status === "active";
      const canDelete = r.status !== "unloaded";

      return "<tr>" +
        "<td>" + kindBadge + modeBadge + "</td>" +
        '<td><div class="target-main" title="' + esc(mainTarget) + '">' + esc(mainTarget) + "</div>" +
          (subLine ? '<div class="target-sub" title="' + esc(subLine) + '">' + esc(subLine) + "</div>" : "") + "</td>" +
        '<td><span class="pill ' + stCls + '">' + esc(r.status) + "</span></td>" +
        '<td class="num-col mono">' + (r.rowCount === null ? "…" : r.rowCount.toLocaleString()) + "</td>" +
        '<td class="num-col mono">' + r.logEntries.toLocaleString() + "</td>" +
        '<td class="num-col mono">' + (r.chunkCount === null ? "…" : r.chunkCount.toLocaleString()) + "</td>" +
        '<td class="mono">' + esc(r.latestOffset) + "</td>" +
        '<td class="handle-code" title="' + esc(r.handle) + '">' + esc(r.handle) + "</td>" +
        '<td class="num-col mono">' + fmtAge(r.createdAtMs, data.now) + "</td>" +
        '<td><div class="actions-cell">' +
          '<button type="button" class="btn" data-act="compact" data-handle="' + esc(r.handle) + '"' + (canCompact ? "" : " disabled") + ">COMPACT</button>" +
          '<button type="button" class="btn danger" data-act="delete" data-handle="' + esc(r.handle) + '"' + (canDelete ? "" : " disabled") + ">DELETE</button>" +
        "</div></td>" +
      "</tr>";
    }).join("");
  }

  $("shapes-tbody").addEventListener("click", async (e) => {
    const btn = e.target.closest("button[data-act]");
    if (!btn) return;
    const act = btn.getAttribute("data-act");
    const handle = btn.getAttribute("data-handle");
    if (!handle) return;

    if (act === "delete") {
      if (!confirm("Delete handle " + handle + "? Active clients will receive 409 must-refetch.")) return;
      btn.disabled = true;
      const res = await apiFetch("/shapes/" + encodeURIComponent(handle), { method: "DELETE" });
      if (!res) return;
      if (res.ok) {
        showBanner("Deleted handle " + handle + " (clients notified with 409 must-refetch).", "ok");
        fetchStats();
      } else {
        const body = await res.json().catch(() => ({}));
        showBanner("Delete failed: " + (body.error || res.status), "err");
        btn.disabled = false;
      }
    } else if (act === "compact") {
      btn.disabled = true;
      const res = await apiFetch("/shapes/" + encodeURIComponent(handle) + "/compact", { method: "POST" });
      if (!res) return;
      const body = await res.json().catch(() => ({}));
      if (res.ok) {
        showBanner("Compacted " + handle + ": removed " + (body.removedEntries || 0) + " entries (" + (body.remainingEntries || 0) + " remaining).", "ok");
        fetchStats();
      } else {
        showBanner("Compact failed: " + (body.error || res.status), "err");
        btn.disabled = false;
      }
    }
  });

  async function fetchStats() {
    try {
      const res = await apiFetch("/stats");
      if (!res) return false;
      if (!res.ok) {
        showBanner("Failed to load stats (HTTP " + res.status + ")", "err");
        return false;
      }
      const data = await res.json();
      renderStats(data);
      return true;
    } catch (err) {
      $("nav-dot").className = "sq-dot err";
      $("nav-status-text").textContent = "OFFLINE";
      return false;
    }
  }

  async function fetchPg(force) {
    try {
      const res = await apiFetch("/postgres" + (force ? "?refresh=1" : ""));
      if (!res || !res.ok) return;
      renderPg(await res.json());
    } catch {}
  }

  function startPolling() {
    stopPolling();
    pollTimer = setInterval(fetchStats, 2000);
    pgTimer = setInterval(() => fetchPg(false), 10000);
  }

  function stopPolling() {
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
    if (pgTimer) { clearInterval(pgTimer); pgTimer = null; }
  }

  // Boot
  (async () => {
    const ok = await fetchStats();
    if (ok) {
      showApp();
      fetchPg(false);
      startPolling();
    } else if (!requiresAuth) {
      showAuth("");
    }
  })();
})();
</script>
</body>
</html>
`;
