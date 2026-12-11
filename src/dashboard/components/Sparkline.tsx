import { useState } from "react";
import { fmtSparkVal } from "../format.ts";
import type { DashboardSample } from "../types.ts";

interface SparklineProps {
  history: readonly DashboardSample[];
  metricKey: keyof Omit<DashboardSample, "t">;
  color: string;
  unit: "bytes" | "B/s" | "ms" | "clients";
  onHoverChange?: (label: string | null) => void;
}

export function Sparkline({
  history,
  metricKey,
  color,
  unit,
  onHoverChange,
}: SparklineProps) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);
  const w = 240;
  const h = 54;
  const pad = 4;

  if (history.length === 0) {
    return (
      <div className="spark-wrap">
        <svg viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" />
      </div>
    );
  }

  const vals = history.map((pt) => Number(pt[metricKey] ?? 0));
  const max = Math.max(1e-9, ...vals);
  const step = vals.length > 1 ? w / (vals.length - 1) : w;
  const pts = vals.map((v, i) => {
    const x = vals.length > 1 ? i * step : w;
    const y = h - pad - (v / max) * (h - pad * 2);
    return [x, y] as const;
  });
  const poly = pts.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(" ");
  const area = `0,${h} ${poly} ${w},${h}`;

  const handleMouseMove = (ev: React.MouseEvent<HTMLDivElement>) => {
    const rect = ev.currentTarget.getBoundingClientRect();
    const ratio = Math.max(0, Math.min(1, (ev.clientX - rect.left) / Math.max(1, rect.width)));
    const idx = Math.min(history.length - 1, Math.round(ratio * (history.length - 1)));
    setHoverIdx(idx);
    const pt = history[idx];
    if (pt && onHoverChange) {
      const v = Number(pt[metricKey] ?? 0);
      const timeStr = new Date(pt.t).toLocaleTimeString([], { hour12: false });
      onHoverChange(`${fmtSparkVal(v, unit)} @ ${timeStr}`);
    }
  };

  const handleMouseLeave = () => {
    setHoverIdx(null);
    onHoverChange?.(null);
  };

  const guideX = hoverIdx !== null && pts[hoverIdx] ? pts[hoverIdx][0] : null;

  return (
    <div
      className="spark-wrap"
      onMouseMove={handleMouseMove}
      onMouseLeave={handleMouseLeave}
    >
      <svg viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none">
        <polygon points={area} fill={color} fillOpacity={0.14} />
        <polyline
          points={poly}
          fill="none"
          stroke={color}
          strokeWidth={1.5}
          vectorEffect="non-scaling-stroke"
        />
        {guideX !== null && (
          <line
            x1={guideX}
            y1={0}
            x2={guideX}
            y2={h}
            stroke={color}
            strokeWidth={1}
            strokeDasharray="2,2"
            opacity={0.9}
            vectorEffect="non-scaling-stroke"
          />
        )}
      </svg>
    </div>
  );
}
