import { fmtBytes } from "../format.ts";
import type { DashboardStats } from "../types.ts";

interface StorageSectionProps {
  stats: DashboardStats;
}

export function StorageSection({ stats }: StorageSectionProps) {
  const { storage, shapes } = stats;
  const shapeCount = shapes.rows.filter((r) => r.kind === "shape").length;
  const queryCount = shapes.rows.filter((r) => r.kind === "query").length;

  return (
    <>
      <div className="section-head">
        <div className="section-tag">
          <span className="section-num">03</span>
          <span>STORAGE ENGINE</span>
        </div>
        <div className="section-sub">
          {storage.kind === "sqlite" ? "NODE:SQLITE WAL MODE" : `${storage.kind.toUpperCase()} BACKEND`}
        </div>
      </div>
      <div className="grid-4">
        <div className="cell">
          <div className="k-label">
            <span>BACKEND</span>
          </div>
          <div className="k-val mono">{storage.kind.toUpperCase()}</div>
          <div className="k-sub" title={storage.path ?? undefined}>
            {storage.path || (storage.kind === "memory" ? ":memory:" : "custom store")}
          </div>
        </div>
        <div className="cell">
          <div className="k-label">
            <span>DATABASE FILE</span>
          </div>
          <div className="k-val nums">
            {storage.fileBytes !== null ? fmtBytes(storage.fileBytes) : "—"}
          </div>
          <div className="k-sub">Main SQLite file</div>
        </div>
        <div className="cell">
          <div className="k-label">
            <span>SQLITE WAL FILE</span>
          </div>
          <div className="k-val nums">
            {storage.walBytes !== null ? fmtBytes(storage.walBytes) : "—"}
          </div>
          <div className="k-sub">Uncheckpointed WAL pages</div>
        </div>
        <div className="cell">
          <div className="k-label">
            <span>REGISTERED HANDLES</span>
          </div>
          <div className="k-val nums">{shapes.total}</div>
          <div className="k-sub">
            {shapeCount} shapes · {queryCount} live SQL
          </div>
        </div>
      </div>
    </>
  );
}
