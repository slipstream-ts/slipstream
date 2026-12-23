import { execFile } from "node:child_process";
import { readFileSync, watch, type FSWatcher } from "node:fs";
import { totalmem } from "node:os";
import { dirname, join, normalize } from "node:path";
import { getHeapStatistics } from "node:v8";

const MiB = 1024 * 1024;
export type Pressure = "normal" | "high" | "critical";
export interface MemorySample {
  level: Pressure;
  source: "cgroup" | "host" | "runtime" | "macos" | "heap";
  availableMemoryBytes?: number;
}

type Read = (path: string) => string | undefined;
function read(path: string): string | undefined {
  try {
    return readFileSync(path, "utf8").trim();
  } catch {
    return undefined;
  }
}

function bytes(value?: string): number | undefined {
  return value && /^\d+$/.test(value) ? Number(value) : undefined;
}

function sample(free: number, limit: number, source: MemorySample["source"]): MemorySample {
  const level = free <= Math.min(limit * 0.25, 384 * MiB) ? "critical"
    : free <= Math.min(limit * 0.35, 512 * MiB) ? "high" : "normal";
  return { level, source, availableMemoryBytes: free };
}

interface Groups {
  v1: boolean;
  paths: string[];
}

// A cgroup namespace can hide parents. Walk only the part of the hierarchy
// visible under this mount, pairing each limit with usage from the same group.
export function memoryGroups(membership: string, mounts: string): Groups | undefined {
  const legacy = membership.match(/^\d+:(?:[^,:\n]+,)*memory(?:,[^,:\n]+)*:(\/.*)$/m);
  const path = legacy?.[1] ?? membership.match(/^0::(\/.*)$/m)?.[1];
  if (!path || path.split("/").includes("..")) return;
  for (const line of mounts.split("\n")) {
    const [fields, fs] = line.split(" - ");
    const [kind, , options] = fs?.split(" ") ?? [];
    if (legacy ? kind !== "cgroup" || !options?.split(",").includes("memory") : kind !== "cgroup2") continue;
    const unescape = (s: string) => s.replace(/\\([0-7]{3})/g, (_, n) => String.fromCharCode(parseInt(n, 8)));
    const [, , , root, rawMount] = fields!.split(" ").map(unescape);
    if (!rawMount?.startsWith("/") || !root) continue;
    const mount = normalize(rawMount).replace(/\/$/, "") || "/";
    const relative = root === "/" ? path : path === root || path === "/" ? ""
      : path.startsWith(root + "/") ? path.slice(root.length) : undefined;
    if (relative === undefined) continue;
    const paths = [];
    for (let dir = join(mount, relative); ; dir = dirname(dir)) {
      paths.push(dir);
      if (dir === mount || dir === dirname(dir)) break;
    }
    return { v1: !!legacy, paths };
  }
}

function cacheCredit(stat: string, v1: boolean): number {
  const counter = (key: string) => Number(new RegExp(`^${v1 ? "total_" : ""}${key} (\\d+)$`, "m").exec(stat)?.[1] ?? 0);
  // An estimate: inactive pages may still need writeback. Don't give tmpfs,
  // dirty pages or a runtime's host-wide free-memory reading extra credit.
  return Math.max(0, counter("inactive_file") -
    counter(v1 ? "dirty" : "file_dirty") - counter(v1 ? "writeback" : "file_writeback"));
}

const severity = { normal: 0, high: 1, critical: 2 };
function stronger(a: MemorySample | undefined, b: MemorySample): MemorySample {
  if (!a) return b;
  if (a.level !== b.level) return severity[a.level] > severity[b.level] ? a : b;
  return (a.availableMemoryBytes ?? Infinity) < (b.availableMemoryBytes ?? Infinity) ? a : b;
}

export function linuxMemory(groups: Groups | undefined, load: Read, hostLimit: number, fallback?: () => MemorySample): MemorySample | undefined {
  const available = bytes(load("/proc/meminfo")?.match(/^MemAvailable:\s+(\d+) kB/m)?.[1]);
  let result = available === undefined ? undefined : sample(available * 1024, hostLimit, "host");
  let measuredLimit = false;
  const { v1, paths } = groups ?? { v1: false, paths: [] };
  for (const dir of paths) {
    const file = (name: string) => load(join(dir, "memory." + name));
    const max = bytes(file(v1 ? "limit_in_bytes" : "max"));
    const high = v1 ? undefined : bytes(file("high"));
    if ((max === undefined || max > hostLimit) && high === undefined) continue;
    const used = bytes(file(v1 ? "usage_in_bytes" : "current"));
    if (used === undefined) continue;
    if (max !== undefined && max <= hostLimit) measuredLimit = true;
    const limit = Math.min(max ?? hostLimit, hostLimit);
    let free = limit - used;
    if (free <= Math.min(limit * 0.35, 512 * MiB)) {
      free += Math.min(used, cacheCredit(file("stat") ?? "", v1));
    }
    const group = sample(Math.max(0, free), limit, "cgroup");
    if (high !== undefined && used >= high && group.level === "normal") group.level = "high";
    result = stronger(result, group);
  }
  return !measuredLimit && fallback ? stronger(result, fallback()) : result;
}

let groups: Groups | undefined;
let refreshAt = 0;
function currentGroups(): Groups | undefined {
  const now = performance.now();
  if (now >= refreshAt) {
    groups = memoryGroups(read("/proc/self/cgroup") ?? "", read("/proc/self/mountinfo") ?? "");
    refreshAt = now + 30_000;
  }
  return groups;
}

// memory.events counters can change in bursts. A notification asks for a fresh
// reading, never an eviction. The regular timer also catches recovery and moves.
export function watchMemory(refresh: () => void): () => void {
  const hierarchy = process.platform === "linux" && currentGroups();
  const watchers: FSWatcher[] = [];
  let next = 0;
  if (hierarchy && !hierarchy.v1) {
    for (const dir of hierarchy.paths) {
      try {
        const watcher = watch(join(dir, "memory.events"), { persistent: false }, () => {
          if (performance.now() < next) return;
          next = performance.now() + 100;
          refresh();
        });
        watcher.on("error", () => watcher.close());
        watchers.push(watcher);
      } catch {
        // Read-only or restricted mounts may not support inotify.
      }
    }
  }
  return () => { for (const w of watchers) w.close(); };
}

export function darwinLevel(value: string): Pressure | undefined {
  return value === "1" ? "normal" : value === "2" ? "high" : value === "4" ? "critical" : undefined;
}

let darwin: Pressure | undefined;
let reading: Promise<void> | undefined;
let sampledAt = -Infinity;
// macOS exposes the Dispatch pressure flags via sysctl. Share the async probe
// across embedded servers. Never launch a subprocess on the admission path.
export function refreshDarwinPressure(): Promise<void> | undefined {
  if (process.platform !== "darwin" || performance.now() - sampledAt < 900) return;
  return reading ??= new Promise<void>((resolve) => {
    execFile("/usr/sbin/sysctl", ["-n", "kern.memorystatus_vm_pressure_level"],
      { timeout: 750 }, (err, stdout) => {
        darwin = err ? undefined : darwinLevel(stdout.trim());
        sampledAt = performance.now();
        resolve();
      });
  }).catch(() => {
    darwin = undefined;
    sampledAt = performance.now();
  }).finally(() => { reading = undefined; });
}

function runtimeMemory(total: number): MemorySample {
  const limit = Math.min(process.constrainedMemory?.() || Infinity, total);
  const free = process.availableMemory?.() ?? limit;
  // Some runtimes report host availability even inside a limited container.
  const ceiling = limit < total ? Math.max(0, limit - process.memoryUsage.rss()) : limit;
  return sample(Math.min(ceiling, free), limit, "runtime");
}

export function memorySample(): MemorySample {
  const total = totalmem();
  let system: MemorySample | undefined;
  if (process.platform === "linux") {
    system = linuxMemory(currentGroups(), read, total, () => runtimeMemory(total));
  } else if (darwin && performance.now() - sampledAt < 5_000) {
    system = { source: "macos", level: darwin };
  }
  system ??= runtimeMemory(total);
  if (!process.versions.bun && system.level !== "critical") {
    const { heap_size_limit, used_heap_size } = getHeapStatistics();
    const fraction = used_heap_size / heap_size_limit;
    if (fraction >= 0.8 || (fraction >= 0.7 && system.level === "normal")) {
      return { ...system, source: "heap", level: fraction >= 0.8 ? "critical" : "high" };
    }
  }
  return system;
}
