import { fmtBytes, fmtRate } from "../format.ts";
import type { DashboardStats, PostgresHealth } from "../types.ts";

interface ReplicationSectionProps {
  replication: DashboardStats["replication"];
  pg: PostgresHealth | null;
}

export function ReplicationSection({ replication, pg }: ReplicationSectionProps) {
  const repPill = !replication.enabled
    ? { cls: "", label: "DISABLED" }
    : replication.connected
      ? { cls: "ok", label: "CONNECTED" }
      : { cls: "err", label: "DISCONNECTED" };

  let pgPill = { cls: "", label: "PENDING" };
  let serverLsn = "—";
  let serverSub = "Waiting for Postgres health probe…";
  let lagText = "—";
  let retainedText = "—";
  let flushText = "—";
  let walStatusText = "—";

  if (pg) {
    if (!pg.enabled) {
      pgPill = { cls: "", label: "NO DATABASE_URL" };
      serverSub = "Server running with custom snapshot provider";
    } else if (pg.error) {
      pgPill = { cls: "err", label: "ERROR" };
      serverLsn = "UNREACHABLE";
      serverSub = pg.error;
    } else {
      const slot = pg.slot;
      const pub = pg.publication;
      const srv = pg.server;
      serverLsn = srv?.current_lsn || "—";
      serverSub = `PostgreSQL ${srv?.server_version ?? "?"} · wal_level=${srv?.wal_level ?? "?"}`;
      lagText = slot?.exists ? fmtBytes(slot.lagBytes) : "SLOT MISSING";
      retainedText = slot?.exists ? fmtBytes(slot.retainedBytes) : "—";
      flushText = slot?.confirmedFlushLsn || "—";
      walStatusText = slot?.exists
        ? `${slot.walStatus || "unknown"} (${slot.active ? `pid ${slot.activePid}` : "inactive"})`
        : "missing";

      if (!slot?.exists || slot.walStatus === "lost") {
        pgPill = { cls: "err", label: !slot?.exists ? "SLOT MISSING" : "WAL LOST" };
      } else if (!slot.active || !pub?.exists) {
        pgPill = { cls: "warn", label: !slot.active ? "SLOT INACTIVE" : "PUB MISSING" };
      } else {
        pgPill = { cls: "ok", label: "HEALTHY" };
      }
    }
  }

  const pub = pg?.enabled && !pg.error ? pg.publication : undefined;

  return (
    <>
      <div className="section-head">
        <div className="section-tag">
          <span className="section-num">01</span>
          <span>REPLICATION &amp; POSTGRES</span>
        </div>
        <div className="section-sub">POLLING EVERY 2S · PG CACHED 10S</div>
      </div>
      <div className="grid-2">
        <div className="cell">
          <div className="k-label">
            <span>WAL REPLICATION STREAM</span>
            <span className={`pill${repPill.cls ? ` ${repPill.cls}` : ""}`}>{repPill.label}</span>
          </div>
          <div className="k-val mono">{replication.lastAppliedLsn || "0/0"}</div>
          <div className="k-sub">Ingest rate: {fmtRate(replication.lsnBytesPerSec)}</div>
          <div className="kv-list">
            <div className="kv-item">
              <div className="kv-k">REPLICATION SLOT</div>
              <div className="kv-v">{replication.slotName || "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-k">PUBLICATION</div>
              <div className="kv-v">{replication.publicationName || "—"}</div>
            </div>
            <div className="kv-item">
              <div className="kv-k">UNCONFIRMED LAG</div>
              <div className="kv-v">{lagText}</div>
            </div>
            <div className="kv-item">
              <div className="kv-k">RETAINED WAL</div>
              <div className="kv-v">{retainedText}</div>
            </div>
          </div>
        </div>

        <div className="cell">
          <div className="k-label">
            <span>POSTGRES HEALTH &amp; PUBLICATION TABLES</span>
            <span className={`pill${pgPill.cls ? ` ${pgPill.cls}` : ""}`}>{pgPill.label}</span>
          </div>
          <div className="k-val mono">{serverLsn}</div>
          <div className="k-sub">{serverSub}</div>
          <div className="kv-list">
            <div className="kv-item">
              <div className="kv-k">CONFIRMED FLUSH LSN</div>
              <div className="kv-v">{flushText}</div>
            </div>
            <div className="kv-item">
              <div className="kv-k">SLOT WAL STATUS</div>
              <div className="kv-v">{walStatusText}</div>
            </div>
          </div>
          {pub && (
            <div className="pub-tables">
              {pub.exists && pub.tables && pub.tables.length > 0 ? (
                pub.tables.map((t) => {
                  const isFull = t.replicaIdentity === "full";
                  return (
                    <span
                      key={t.table}
                      className={`pill ${isFull ? "ok" : "warn"}`}
                      title={`REPLICA IDENTITY ${t.replicaIdentity || "unknown"}`}
                    >
                      {t.table}
                      {isFull ? "" : ` · ${(t.replicaIdentity || "?").toUpperCase()}`}
                    </span>
                  );
                })
              ) : pub.exists && pub.allTables ? (
                <span className="pill ok">FOR ALL TABLES</span>
              ) : pub.exists ? (
                <span className="pill">TABLES: NONE YET</span>
              ) : (
                <span className="pill warn">PUBLICATION NOT FOUND</span>
              )}
            </div>
          )}
        </div>
      </div>
    </>
  );
}
