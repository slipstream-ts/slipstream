import { useState } from "react";
import { fmtBytes, fmtRate, fmtSparkVal, fmtUptime } from "../format.ts";
import type { DashboardSample, DashboardStats } from "../types.ts";
import { Sparkline } from "./Sparkline.tsx";

interface TelemetrySectionProps {
  stats: DashboardStats;
}

function defaultMaxLabel(
  history: readonly DashboardSample[],
  key: keyof Omit<DashboardSample, "t">,
  unit: "bytes" | "B/s" | "ms" | "clients"
): string {
  if (history.length === 0) return "5M";
  const max = Math.max(0, ...history.map((pt) => Number(pt[key] ?? 0)));
  return `5M · MAX ${fmtSparkVal(max, unit)}`;
}

export function TelemetrySection({ stats }: TelemetrySectionProps) {
  const { runtime, replication, history } = stats;
  const [walHover, setWalHover] = useState<string | null>(null);
  const [rssHover, setRssHover] = useState<string | null>(null);
  const [loopHover, setLoopHover] = useState<string | null>(null);
  const [clientsHover, setClientsHover] = useState<string | null>(null);

  const totalLive = runtime.liveClients.sse + runtime.liveClients.longPoll;

  return (
    <>
      <div className="section-head">
        <div className="section-tag">
          <span className="section-num">02</span>
          <span>RUNTIME TELEMETRY</span>
        </div>
        <div className="section-sub">
          UPTIME {fmtUptime(runtime.uptimeSec).toUpperCase()} · {runtime.runtime.toUpperCase()}
        </div>
      </div>
      <div className="grid-4">
        <div className="cell">
          <div className="k-label">
            <span>WAL INGEST RATE</span>
            <span className="spark-readout">
              {walHover ?? defaultMaxLabel(history, "lsnBytesPerSec", "B/s")}
            </span>
          </div>
          <div className="k-val nums">{fmtRate(replication.lsnBytesPerSec)}</div>
          <div className="k-sub">LSN delta / sec</div>
          <Sparkline
            history={history}
            metricKey="lsnBytesPerSec"
            color="#1f69eb"
            unit="B/s"
            onHoverChange={setWalHover}
          />
        </div>

        <div className="cell">
          <div className="k-label">
            <span>MEMORY RSS</span>
            <span className="spark-readout">
              {rssHover ?? defaultMaxLabel(history, "rssBytes", "bytes")}
            </span>
          </div>
          <div className="k-val nums">{fmtBytes(runtime.rssBytes)}</div>
          <div className="k-sub">
            Heap: {fmtBytes(runtime.heapUsedBytes)} / {fmtBytes(runtime.heapTotalBytes)} ·{" "}
            <span
              className="k-hint"
              title="V8 external memory includes reserved WASM virtual address space (e.g. libpg-query), most of which is not resident in RSS."
            >
              Ext: {fmtBytes(runtime.externalBytes)}
            </span>
          </div>
          <Sparkline
            history={history}
            metricKey="rssBytes"
            color="#dab8ff"
            unit="bytes"
            onHoverChange={setRssHover}
          />
        </div>

        <div className="cell">
          <div className="k-label">
            <span>EVENT LOOP P99</span>
            <span className="spark-readout">
              {loopHover ?? defaultMaxLabel(history, "eventLoopP99Ms", "ms")}
            </span>
          </div>
          <div className="k-val nums">{runtime.eventLoop.p99Ms.toFixed(1)} ms</div>
          <div className="k-sub">
            CPU: {runtime.cpuPercent.toFixed(1)}% · mean {runtime.eventLoop.meanMs.toFixed(1)} ms ·
            max {runtime.eventLoop.maxMs.toFixed(1)} ms
          </div>
          <Sparkline
            history={history}
            metricKey="eventLoopP99Ms"
            color="#f59e0b"
            unit="ms"
            onHoverChange={setLoopHover}
          />
        </div>

        <div className="cell">
          <div className="k-label">
            <span
              className="k-hint"
              title="Counts active SSE streams and long-poll requests on this server. Multiple tabs can share one stream, and one tab can open several."
            >
              ACTIVE STREAMS
            </span>
            <span className="spark-readout">
              {clientsHover ?? defaultMaxLabel(history, "liveClients", "clients")}
            </span>
          </div>
          <div className="k-val nums">{totalLive}</div>
          <div className="k-sub">
            SSE: {runtime.liveClients.sse} · Long-poll: {runtime.liveClients.longPoll} · Sockets:{" "}
            {runtime.openConnections === null ? "—" : runtime.openConnections}
          </div>
          <Sparkline
            history={history}
            metricKey="liveClients"
            color="#c4f86b"
            unit="clients"
            onHoverChange={setClientsHover}
          />
        </div>
      </div>
    </>
  );
}
