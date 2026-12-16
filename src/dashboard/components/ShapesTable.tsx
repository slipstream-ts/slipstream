import { useMemo, useState } from "react";
import { fmtAge } from "../format.ts";
import type { DashboardShapeRow, DashboardStats } from "../types.ts";

type FilterKind = "all" | "shape" | "query";

interface ShapesTableProps {
  stats: DashboardStats;
  onCompact: (handle: string) => Promise<void>;
  onDelete: (handle: string) => Promise<void>;
}

export function ShapesTable({ stats, onCompact, onDelete }: ShapesTableProps) {
  const [filterKind, setFilterKind] = useState<FilterKind>("all");
  const [search, setSearch] = useState("");
  const [busyHandle, setBusyHandle] = useState<string | null>(null);
  const [expanded, setExpanded] = useState<Record<string, boolean>>({});
  const [copiedHandle, setCopiedHandle] = useState<string | null>(null);

  const filtered = useMemo(() => {
    const q = search.trim().toLowerCase();
    return stats.shapes.rows.filter((r) => {
      if (filterKind !== "all" && r.kind !== filterKind) return false;
      if (!q) return true;
      const hay = [r.table, r.where || "", r.sql || "", r.handle, r.status, r.kind]
        .join(" ")
        .toLowerCase();
      return hay.includes(q);
    });
  }, [stats.shapes.rows, filterKind, search]);

  const handleCopy = (handle: string) => {
    navigator.clipboard?.writeText(handle).catch(() => {});
    setCopiedHandle(handle);
    setTimeout(() => {
      setCopiedHandle((cur) => (cur === handle ? null : cur));
    }, 1400);
  };

  const runCompact = async (row: DashboardShapeRow) => {
    setBusyHandle(row.handle);
    try {
      await onCompact(row.handle);
    } finally {
      setBusyHandle(null);
    }
  };

  const runDelete = async (row: DashboardShapeRow) => {
    if (!window.confirm(`Delete handle ${row.handle}? Active clients will receive 409 must-refetch.`)) {
      return;
    }
    setBusyHandle(row.handle);
    try {
      await onDelete(row.handle);
    } finally {
      setBusyHandle(null);
    }
  };

  return (
    <>
      <div className="section-head">
        <div className="section-tag">
          <span className="section-num">04</span>
          <span>SHAPES &amp; LIVE QUERIES</span>
        </div>
        <div className="section-sub">
          {filtered.length} SHOWN · {stats.shapes.total} TOTAL
          {stats.shapes.truncated ? " (TRUNCATED)" : ""}
        </div>
      </div>
      <div className="toolbar">
        <div className="filter-tabs" role="tablist">
          {(["all", "shape", "query"] as const).map((kind) => (
            <button
              key={kind}
              type="button"
              className={`filter-tab${filterKind === kind ? " active" : ""}`}
              onClick={() => setFilterKind(kind)}
            >
              {kind === "all" ? "ALL" : kind === "shape" ? "SHAPES" : "LIVE SQL"}
            </button>
          ))}
        </div>
        <input
          type="search"
          className="search-input"
          placeholder="Filter by table, SQL, handle, status…"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
      </div>
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>TYPE</th>
              <th>TARGET / QUERY</th>
              <th>STATUS</th>
              <th className="num-col">ROWS</th>
              <th className="num-col">LOG</th>
              <th className="num-col">CHUNKS</th>
              <th>OFFSET</th>
              <th>HANDLE</th>
              <th className="num-col">AGE</th>
              <th className="num-col">ACTIONS</th>
            </tr>
          </thead>
          <tbody>
            {filtered.length === 0 ? (
              <tr>
                <td colSpan={10} className="empty-state">
                  {stats.shapes.rows.length === 0
                    ? "No active shapes or live queries yet."
                    : "No matching handles for current filter."}
                </td>
              </tr>
            ) : (
              filtered.map((r) => {
                const stCls =
                  r.status === "active"
                    ? "ok"
                    : r.status === "hibernated"
                      ? "warn"
                      : r.status === "invalidated"
                        ? "err"
                        : "";
                const mainTarget = r.kind === "query" && r.sql ? r.sql : r.table;
                const subParts: string[] = [];
                if (r.kind === "query" && r.table) subParts.push(`tables: ${r.table}`);
                if (r.where) subParts.push(`WHERE ${r.where}`);
                if (r.columns && r.columns.length > 0) subParts.push(`cols: ${r.columns.join(", ")}`);
                const subLine = subParts.join(" · ");
                const isExpanded = Boolean(expanded[r.handle]);
                const isBusy = busyHandle === r.handle;

                return (
                  <tr key={r.handle}>
                    <td>
                      <span className={`pill ${r.kind === "query" ? "query" : "shape"}`}>
                        {r.kind === "query" ? "LIVE SQL" : "SHAPE"}
                      </span>
                      {r.executionMode === "dbsp" && (
                        <>
                          {" "}
                          <span className="pill" title="DBSP Incremental View Maintenance">
                            DBSP
                          </span>
                        </>
                      )}
                    </td>
                    <td>
                      <button
                        type="button"
                        className="target-btn"
                        title="Click to expand/collapse"
                        onClick={() =>
                          setExpanded((prev) => ({ ...prev, [r.handle]: !prev[r.handle] }))
                        }
                      >
                        <div className={`target-main${isExpanded ? " expanded" : ""}`}>
                          {mainTarget}
                        </div>
                        {subLine && (
                          <div className={`target-sub${isExpanded ? " expanded" : ""}`}>
                            {subLine}
                          </div>
                        )}
                      </button>
                    </td>
                    <td>
                      <span className={`pill${stCls ? ` ${stCls}` : ""}`}>{r.status}</span>
                    </td>
                    <td className="num-col mono">
                      {r.rowCount === null ? "—" : r.rowCount.toLocaleString()}
                    </td>
                    <td className="num-col mono">
                      {r.logEntries === null ? "—" : r.logEntries.toLocaleString()}
                    </td>
                    <td className="num-col mono">
                      {r.chunkCount === null ? "—" : r.chunkCount.toLocaleString()}
                    </td>
                    <td className="mono">{r.latestOffset}</td>
                    <td>
                      <button
                        type="button"
                        className="handle-btn"
                        title="Click to copy handle"
                        onClick={() => handleCopy(r.handle)}
                      >
                        {copiedHandle === r.handle ? "COPIED" : r.handle}
                      </button>
                    </td>
                    <td className="num-col mono">{fmtAge(r.createdAtMs, stats.now)}</td>
                    <td>
                      <div className="actions-cell">
                        <button
                          type="button"
                          className="btn"
                          disabled={r.status !== "active" || isBusy}
                          onClick={() => runCompact(r)}
                        >
                          COMPACT
                        </button>
                        <button
                          type="button"
                          className="btn danger"
                          disabled={r.status === "unloaded" || isBusy}
                          onClick={() => runDelete(r)}
                        >
                          DELETE
                        </button>
                      </div>
                    </td>
                  </tr>
                );
              })
            )}
          </tbody>
        </table>
      </div>
    </>
  );
}
