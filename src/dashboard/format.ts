export function fmtBytes(n: number | null | undefined): string {
  if (n === null || n === undefined || !Number.isFinite(n)) return "—";
  if (n < 1024) return `${Math.round(n)} B`;
  const units = ["KiB", "MiB", "GiB", "TiB"];
  let v = n / 1024;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v >= 100 ? v.toFixed(0) : v >= 10 ? v.toFixed(1) : v.toFixed(2)} ${units[i]}`;
}

export function fmtRate(n: number): string {
  if (!Number.isFinite(n) || n <= 0) return "0 B/s";
  return `${fmtBytes(n)}/s`;
}

export function fmtUptime(sec: number): string {
  if (!Number.isFinite(sec)) return "—";
  const d = Math.floor(sec / 86400);
  const h = Math.floor((sec % 86400) / 3600);
  const m = Math.floor((sec % 3600) / 60);
  const s = Math.floor(sec % 60);
  if (d > 0) return `${d}d ${h}h ${m}m`;
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}

export function fmtAge(createdAtMs: number, now: number): string {
  if (!createdAtMs) return "—";
  const sec = Math.max(0, Math.floor((now - createdAtMs) / 1000));
  if (sec < 60) return `${sec}s`;
  if (sec < 3600) return `${Math.floor(sec / 60)}m`;
  if (sec < 86400) return `${Math.floor(sec / 3600)}h`;
  return `${Math.floor(sec / 86400)}d`;
}

export function fmtSparkVal(val: number, unit: "bytes" | "B/s" | "ms" | "clients"): string {
  if (unit === "bytes") return fmtBytes(val);
  if (unit === "B/s") return fmtRate(val);
  if (unit === "ms") return `${val.toFixed(1)} ms`;
  return String(Math.round(val));
}
