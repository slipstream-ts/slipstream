/**
 * Adaptive Disk & Memory Resource Guard + Alert Webhooks.
 *
 * Automatically detects container memory limits (cgroup v2/v1 -> `os.totalmem()`) to size
 * SQLite caches without hamstringing larger hosts, monitors disk pressure via Node/Bun's
 * built-in `fs.statfsSync()` (+ optional `ELECTRIC_MAX_DISK_MB` ceiling), runs graduated
 * compaction -> incremental vacuum -> unified `/v1/shape` + `/v1/query` LRU eviction,
 * sheds *new* resource creation with `503 Retry-After: 5` before hitting `SQLITE_FULL`,
 * and fires HMAC-signed alert webhooks on pressure transitions and evictions.
 *
 * Zero external runtime dependencies.
 */

import { createHmac } from "node:crypto";
import { readFileSync, statSync, statfsSync } from "node:fs";
import os from "node:os";
import path from "node:path";

export type DiskPressureLevel = "healthy" | "soft" | "high" | "critical";

export type ResourceAlertEventType =
  | "disk.pressure.soft"
  | "disk.pressure.high"
  | "disk.pressure.critical"
  | "disk.pressure.recovered"
  | "disk.eviction";

export interface AdaptiveSqliteLimits {
  readonly detectedMemoryBytes: number;
  readonly cacheSizeMb: number;
  readonly mmapSizeMb: number;
}

export interface DiskUsageSnapshot {
  readonly fsTotalBytes: number;
  readonly fsFreeBytes: number;
  readonly fsUsedRatio: number;
  readonly sqliteBytes: number;
  readonly maxDiskBytes: number | null;
  readonly effectiveTotalBytes: number;
  readonly effectiveFreeBytes: number;
  readonly effectiveUsedRatio: number;
}

export interface ResourceAlertEvent {
  readonly type: ResourceAlertEventType;
  readonly timestamp: string;
  readonly level: DiskPressureLevel;
  readonly previousLevel: DiskPressureLevel;
  readonly disk: DiskUsageSnapshot;
  readonly evictedShapes?: number;
  readonly evictedQueries?: number;
  readonly compactedShapes?: number;
  readonly compactedQueries?: number;
}

export interface EvictionCandidate {
  readonly kind: "shape" | "query";
  readonly handle: string;
  readonly lastAccessedAtMs: number;
  readonly hasActiveWaiters: boolean;
}

export interface ResourceGuardShapeTarget {
  evictStaleShapes(options: { ttlMs?: number; maxShapes?: number }): number;
  listEvictionCandidates(options?: { idleOnly?: boolean }): EvictionCandidate[];
  evictShapeByHandle(handle: string): boolean;
  compactAllShapes(options?: {
    purgeTombstones?: boolean;
    maxCount?: number;
  }): number;
}

export interface ResourceGuardQueryTarget {
  listEvictionCandidates(options?: { idleOnly?: boolean }): EvictionCandidate[];
  evictQueryByHandle(handle: string): boolean;
  compactAllQueries(options?: {
    purgeTombstones?: boolean;
    maxCount?: number;
  }): number;
}

export interface ResourceGuardStorageTarget {
  reclaimDiskSpace?(options?: {
    maxPages?: number;
    checkpointMode?: "PASSIVE" | "TRUNCATE";
  }): void;
}

export interface DiskStatsSample {
  readonly fsTotalBytes: number;
  readonly fsFreeBytes: number;
  readonly sqliteBytes?: number;
}

export interface ResourceGuardOptions {
  /** Path to primary SQLite DB file (skipped for `:memory:` unless `diskStatsProvider` is supplied). */
  sqlitePath?: string;
  /** Additional SQLite file paths (e.g. IVM sidecar) to include in SQLite byte accounting. */
  extraSqlitePaths?: readonly string[];
  /** Optional explicit disk budget cap in bytes (`ELECTRIC_MAX_DISK_MB`). */
  maxDiskBytes?: number;
  /** Optional static shape cap (`ELECTRIC_MAX_SHAPES`). */
  maxShapes?: number;
  /** Optional static shape idle TTL in ms (`ELECTRIC_SHAPE_TTL_SECONDS`). */
  shapeTtlMs?: number;
  /** Periodic check interval in ms (default `10_000`; `0` disables timer). */
  checkIntervalMs?: number;
  /** Soft pressure ratio threshold (default `0.80`). */
  softUsedRatio?: number;
  /** High pressure ratio threshold (default `0.88`). */
  highUsedRatio?: number;
  /** Critical pressure ratio threshold (default `0.95`). */
  criticalUsedRatio?: number;
  /** Minimum free bytes before soft pressure on large disks (default `256 MiB`). */
  softFreeBytes?: number;
  /** Minimum free bytes before high pressure on large disks (default `128 MiB`). */
  highFreeBytes?: number;
  /** Minimum free bytes before critical pressure on large disks (default `64 MiB`). */
  criticalFreeBytes?: number;
  /** Optional webhook URL (`ELECTRIC_ALERT_WEBHOOK_URL`) for pressure & eviction alerts. */
  alertWebhookUrl?: string;
  /** Optional HMAC-SHA256 signing secret (`ELECTRIC_ALERT_WEBHOOK_SECRET`). */
  alertWebhookSecret?: string;
  /** Cooldown (ms) for repeated `disk.eviction` alerts (default `60_000`). */
  webhookCooldownMs?: number;
  /** Webhook HTTP timeout in ms (default `5_000`). */
  webhookTimeoutMs?: number;
  /** Custom `fetch` implementation for webhook delivery tests. */
  fetchClient?: typeof fetch;
  /** Optional in-process callback invoked for every alert event. */
  onResourceEvent?: (event: ResourceAlertEvent) => void | Promise<void>;
  /** Custom disk stats provider for deterministic testing. */
  diskStatsProvider?: () => DiskStatsSample | null;
  shapeTarget?: ResourceGuardShapeTarget;
  queryTarget?: ResourceGuardQueryTarget;
  storageTargets?: readonly ResourceGuardStorageTarget[];
}

const MIB = 1024 * 1024;

/**
 * Detects the effective memory limit of the current host or Linux container
 * (checking cgroup v2 `memory.max`, cgroup v1 `memory.limit_in_bytes`, then `os.totalmem()`).
 */
export function detectContainerMemoryBytes(
  hostTotalBytes = os.totalmem()
): number {
  if (process.platform === "linux") {
    // cgroup v2
    try {
      const raw = readFileSync("/sys/fs/cgroup/memory.max", "utf8").trim();
      if (raw && raw !== "max") {
        const parsed = Number(raw);
        if (Number.isFinite(parsed) && parsed > 0 && parsed < hostTotalBytes) {
          return parsed;
        }
      }
    } catch {
      // Not cgroup v2 or unreadable
    }
    // cgroup v1
    try {
      const raw = readFileSync(
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
        "utf8"
      ).trim();
      const parsed = Number(raw);
      if (
        Number.isFinite(parsed) &&
        parsed > 0 &&
        parsed < 1e15 &&
        parsed < hostTotalBytes
      ) {
        return parsed;
      }
    } catch {
      // Not cgroup v1 or unreadable
    }
  }
  return hostTotalBytes;
}

/**
 * Computes RAM-proportional SQLite `cache_size` and `mmap_size` defaults so 512 MiB
 * containers stay within budget without throttling larger 2–16+ GiB hosts.
 */
export function computeAdaptiveSqliteLimits(
  memoryBytes = detectContainerMemoryBytes()
): AdaptiveSqliteLimits {
  const mib = memoryBytes / MIB;
  if (mib <= 640) {
    return {
      detectedMemoryBytes: memoryBytes,
      cacheSizeMb: 16,
      mmapSizeMb: 32,
    };
  }
  if (mib <= 1536) {
    return {
      detectedMemoryBytes: memoryBytes,
      cacheSizeMb: 32,
      mmapSizeMb: 128,
    };
  }
  return {
    detectedMemoryBytes: memoryBytes,
    cacheSizeMb: 64,
    mmapSizeMb: 256,
  };
}

function safeFileSize(filePath: string): number {
  try {
    return statSync(filePath).size;
  } catch {
    return 0;
  }
}

export function measureSqliteFootprintBytes(
  paths: readonly string[]
): number {
  let total = 0;
  for (const p of paths) {
    if (!p || p === ":memory:") continue;
    total += safeFileSize(p);
    total += safeFileSize(`${p}-wal`);
    total += safeFileSize(`${p}-shm`);
  }
  return total;
}

export function validateWebhookUrl(rawUrl: string): URL {
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    throw new Error(`Invalid alert webhook URL: "${rawUrl}"`);
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error(
      `Alert webhook URL must use http: or https:, got "${parsed.protocol}"`
    );
  }
  return parsed;
}

export function signWebhookPayload(body: string, secret: string): string {
  const digest = createHmac("sha256", secret).update(body, "utf8").digest("hex");
  return `sha256=${digest}`;
}

export class AlertWebhookDispatcher {
  private readonly url: string;
  private readonly secret?: string;
  private readonly timeoutMs: number;
  private readonly cooldownMs: number;
  private readonly fetchClient: typeof fetch;
  private readonly lastSentByType = new Map<ResourceAlertEventType, number>();
  private readonly inflight = new Set<Promise<void>>();

  constructor(options: {
    url: string;
    secret?: string;
    timeoutMs?: number;
    cooldownMs?: number;
    fetchClient?: typeof fetch;
  }) {
    this.url = validateWebhookUrl(options.url).toString();
    this.secret = options.secret;
    this.timeoutMs = options.timeoutMs ?? 5_000;
    this.cooldownMs = options.cooldownMs ?? 60_000;
    this.fetchClient = options.fetchClient ?? fetch;
  }

  dispatch(event: ResourceAlertEvent): void {
    // State transitions always send immediately; repeated `disk.eviction` events honor cooldown
    if (event.type === "disk.eviction" && this.cooldownMs > 0) {
      const now = Date.now();
      const prev = this.lastSentByType.get(event.type) ?? 0;
      if (now - prev < this.cooldownMs) {
        return;
      }
      this.lastSentByType.set(event.type, now);
    }

    const job = this.deliverWithRetry(event).finally(() => {
      this.inflight.delete(job);
    });
    this.inflight.add(job);
  }

  async flush(): Promise<void> {
    if (this.inflight.size === 0) return;
    await Promise.allSettled([...this.inflight]);
  }

  private async deliverWithRetry(event: ResourceAlertEvent): Promise<void> {
    const body = JSON.stringify(event);
    const headers: Record<string, string> = {
      "content-type": "application/json; charset=utf-8",
      "x-electric-event": event.type,
    };
    if (this.secret) {
      headers["x-electric-signature-256"] = signWebhookPayload(
        body,
        this.secret
      );
    }

    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        const res = await this.fetchClient(this.url, {
          method: "POST",
          headers,
          body,
          signal: AbortSignal.timeout(this.timeoutMs),
        });
        await res.body?.cancel().catch(() => {});
        if (res.ok || (res.status >= 400 && res.status < 500 && res.status !== 429)) {
          return;
        }
      } catch (err) {
        if (attempt === 1) {
          console.error(
            JSON.stringify({
              level: "warn",
              msg: "alert webhook delivery failed",
              event: event.type,
              error: err instanceof Error ? err.message : String(err),
            })
          );
          return;
        }
      }
      if (attempt === 0) {
        await new Promise<void>((resolve) => {
          const t = setTimeout(resolve, 500);
          t.unref?.();
        });
      }
    }
  }
}

export class ResourceGuard {
  private readonly sqlitePaths: readonly string[];
  private readonly statfsDir: string | null;
  private readonly maxDiskBytes: number | null;
  private readonly maxShapes?: number;
  private readonly shapeTtlMs?: number;
  private readonly checkIntervalMs: number;
  private readonly softUsedRatio: number;
  private readonly highUsedRatio: number;
  private readonly criticalUsedRatio: number;
  private readonly softFreeBytes: number;
  private readonly highFreeBytes: number;
  private readonly criticalFreeBytes: number;
  private readonly diskStatsProvider?: () => DiskStatsSample | null;
  private readonly shapeTarget?: ResourceGuardShapeTarget;
  private readonly queryTarget?: ResourceGuardQueryTarget;
  private readonly storageTargets: readonly ResourceGuardStorageTarget[];
  private readonly onResourceEvent?: (
    event: ResourceAlertEvent
  ) => void | Promise<void>;
  private readonly webhook?: AlertWebhookDispatcher;

  private timer: ReturnType<typeof setInterval> | null = null;
  private currentLevel: DiskPressureLevel = "healthy";
  private lastSnapshot: DiskUsageSnapshot | null = null;
  private checking = false;

  constructor(options: ResourceGuardOptions = {}) {
    const primary =
      options.sqlitePath && options.sqlitePath !== ":memory:"
        ? options.sqlitePath
        : null;
    const allPaths: string[] = [];
    if (primary) allPaths.push(primary);
    for (const p of options.extraSqlitePaths ?? []) {
      if (p && p !== ":memory:") allPaths.push(p);
    }
    this.sqlitePaths = allPaths;
    this.statfsDir = primary ? path.dirname(path.resolve(primary)) : null;
    this.maxDiskBytes =
      options.maxDiskBytes !== undefined && options.maxDiskBytes > 0
        ? options.maxDiskBytes
        : null;
    this.maxShapes = options.maxShapes;
    this.shapeTtlMs = options.shapeTtlMs;
    this.checkIntervalMs = options.checkIntervalMs ?? 10_000;
    this.softUsedRatio = options.softUsedRatio ?? 0.8;
    this.highUsedRatio = options.highUsedRatio ?? 0.88;
    this.criticalUsedRatio = options.criticalUsedRatio ?? 0.95;
    this.softFreeBytes = options.softFreeBytes ?? 256 * MIB;
    this.highFreeBytes = options.highFreeBytes ?? 128 * MIB;
    this.criticalFreeBytes = options.criticalFreeBytes ?? 64 * MIB;
    this.diskStatsProvider = options.diskStatsProvider;
    this.shapeTarget = options.shapeTarget;
    this.queryTarget = options.queryTarget;
    this.storageTargets = options.storageTargets ?? [];
    this.onResourceEvent = options.onResourceEvent;

    if (options.alertWebhookUrl) {
      this.webhook = new AlertWebhookDispatcher({
        url: options.alertWebhookUrl,
        secret: options.alertWebhookSecret,
        cooldownMs: options.webhookCooldownMs,
        timeoutMs: options.webhookTimeoutMs,
        fetchClient: options.fetchClient,
      });
    }
  }

  get pressureLevel(): DiskPressureLevel {
    return this.currentLevel;
  }

  get isRejectingNewResources(): boolean {
    return this.currentLevel === "critical";
  }

  get lastDiskSnapshot(): DiskUsageSnapshot | null {
    return this.lastSnapshot;
  }

  start(): void {
    if (this.timer || this.checkIntervalMs <= 0) return;
    const hasWork =
      Boolean(this.statfsDir) ||
      Boolean(this.diskStatsProvider) ||
      this.maxShapes !== undefined ||
      this.shapeTtlMs !== undefined;
    if (!hasWork) return;

    this.timer = setInterval(() => {
      this.checkNow();
    }, this.checkIntervalMs);
    this.timer.unref?.();
  }

  async stop(): Promise<void> {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
    await this.webhook?.flush();
  }

  async flushWebhooks(): Promise<void> {
    await this.webhook?.flush();
  }

  sampleDiskUsage(): DiskUsageSnapshot | null {
    let fsTotalBytes = 0;
    let fsFreeBytes = 0;
    let sqliteBytes: number | undefined;

    if (this.diskStatsProvider) {
      const sample = this.diskStatsProvider();
      if (!sample) return null;
      fsTotalBytes = Math.max(1, sample.fsTotalBytes);
      fsFreeBytes = Math.max(0, Math.min(sample.fsFreeBytes, fsTotalBytes));
      sqliteBytes = sample.sqliteBytes;
    } else if (this.statfsDir) {
      try {
        const st = statfsSync(this.statfsDir);
        fsTotalBytes = Math.max(1, Number(st.bsize) * Number(st.blocks));
        fsFreeBytes = Math.max(
          0,
          Math.min(Number(st.bsize) * Number(st.bavail), fsTotalBytes)
        );
      } catch {
        return null;
      }
    } else {
      return null;
    }

    const measuredSqlite =
      sqliteBytes !== undefined
        ? Math.max(0, sqliteBytes)
        : measureSqliteFootprintBytes(this.sqlitePaths);
    const fsUsedRatio = Math.max(
      0,
      Math.min(1, 1 - fsFreeBytes / fsTotalBytes)
    );

    const effectiveTotalBytes = this.maxDiskBytes
      ? Math.min(fsTotalBytes, this.maxDiskBytes)
      : fsTotalBytes;
    const budgetFreeBytes = this.maxDiskBytes
      ? Math.max(0, this.maxDiskBytes - measuredSqlite)
      : fsFreeBytes;
    const effectiveFreeBytes = Math.min(fsFreeBytes, budgetFreeBytes);
    const budgetUsedRatio = this.maxDiskBytes
      ? Math.min(1, measuredSqlite / this.maxDiskBytes)
      : 0;
    const effectiveUsedRatio = Math.max(fsUsedRatio, budgetUsedRatio);

    return {
      fsTotalBytes,
      fsFreeBytes,
      fsUsedRatio,
      sqliteBytes: measuredSqlite,
      maxDiskBytes: this.maxDiskBytes,
      effectiveTotalBytes,
      effectiveFreeBytes,
      effectiveUsedRatio,
    };
  }

  classifyPressure(snap: DiskUsageSnapshot): DiskPressureLevel {
    // Cap absolute free-byte thresholds proportionally on tiny volumes/caps so a 100 MiB
    // disk budget doesn't permanently trigger the 256 MiB free-space floor at 0% usage.
    const critFreeFloor = Math.min(
      this.criticalFreeBytes,
      Math.floor(snap.effectiveTotalBytes * (1 - this.criticalUsedRatio))
    );
    const highFreeFloor = Math.min(
      this.highFreeBytes,
      Math.floor(snap.effectiveTotalBytes * (1 - this.highUsedRatio))
    );
    const softFreeFloor = Math.min(
      this.softFreeBytes,
      Math.floor(snap.effectiveTotalBytes * (1 - this.softUsedRatio))
    );

    if (
      snap.effectiveUsedRatio >= this.criticalUsedRatio ||
      snap.effectiveFreeBytes <= critFreeFloor
    ) {
      return "critical";
    }
    if (
      snap.effectiveUsedRatio >= this.highUsedRatio ||
      snap.effectiveFreeBytes <= highFreeFloor
    ) {
      return "high";
    }
    if (
      snap.effectiveUsedRatio >= this.softUsedRatio ||
      snap.effectiveFreeBytes <= softFreeFloor
    ) {
      return "soft";
    }
    return "healthy";
  }

  /**
   * Executes one synchronous maintenance & pressure-relief cycle.
   */
  checkNow(): {
    level: DiskPressureLevel;
    evictedShapes: number;
    evictedQueries: number;
    compactedShapes: number;
    compactedQueries: number;
  } {
    if (this.checking) {
      return {
        level: this.currentLevel,
        evictedShapes: 0,
        evictedQueries: 0,
        compactedShapes: 0,
        compactedQueries: 0,
      };
    }
    this.checking = true;
    try {
      let evictedShapes = 0;
      let evictedQueries = 0;
      let compactedShapes = 0;
      let compactedQueries = 0;

      // 1. Optional static shape TTL / maxShapes caps
      if (
        this.shapeTarget &&
        (this.shapeTtlMs !== undefined || this.maxShapes !== undefined)
      ) {
        evictedShapes += this.shapeTarget.evictStaleShapes({
          ttlMs: this.shapeTtlMs,
          maxShapes: this.maxShapes,
        });
      }

      // 2. Adaptive disk pressure monitoring
      let snap = this.sampleDiskUsage();
      if (!snap) {
        if (evictedShapes > 0) {
          this.reclaimAll("PASSIVE");
        }
        return {
          level: this.currentLevel,
          evictedShapes,
          evictedQueries,
          compactedShapes,
          compactedQueries,
        };
      }

      this.lastSnapshot = snap;
      const initialLevel = this.classifyPressure(snap);
      const previousLevel = this.currentLevel;

      if (initialLevel !== "healthy") {
        // Tier 1 (soft+): compact logs & reclaim freed pages.
        // Keep shape tombstones so multi-page `offset=-1` initial pagination never breaks
        // against `minValidOffset`; live queries handle purged watermarks safely.
        // Start with non-blocking `PASSIVE` checkpoint; if pressure remains high/critical
        // (e.g. a large stale `-wal` file), escalate to `TRUNCATE` before evicting handles!
        compactedShapes =
          this.shapeTarget?.compactAllShapes({ purgeTombstones: false }) ?? 0;
        compactedQueries =
          this.queryTarget?.compactAllQueries({ purgeTombstones: true }) ?? 0;
        this.reclaimAll("PASSIVE");

        snap = this.sampleDiskUsage() ?? snap;
        this.lastSnapshot = snap;
        const postPassive = this.classifyPressure(snap);
        if (postPassive === "high" || postPassive === "critical") {
          this.reclaimAll("TRUNCATE");
          snap = this.sampleDiskUsage() ?? snap;
          this.lastSnapshot = snap;
        }
      }

      let afterCompactionLevel = this.classifyPressure(snap);

      if (afterCompactionLevel === "high" || afterCompactionLevel === "critical") {
        // Tier 2 (high+): unified LRU eviction across idle `/v1/shape` + `/v1/query` handles
        const idleEvicted = this.evictUntilRelieved(
          true,
          afterCompactionLevel === "critical" ? "high" : "soft"
        );
        evictedShapes += idleEvicted.shapes;
        evictedQueries += idleEvicted.queries;

        snap = this.sampleDiskUsage() ?? snap;
        this.lastSnapshot = snap;
        afterCompactionLevel = this.classifyPressure(snap);
      }

      if (afterCompactionLevel === "critical") {
        // Tier 3 (critical): evict oldest handles even if they have waiters to avoid SQLITE_FULL
        const emergencyEvicted = this.evictUntilRelieved(false, "high");
        evictedShapes += emergencyEvicted.shapes;
        evictedQueries += emergencyEvicted.queries;

        snap = this.sampleDiskUsage() ?? snap;
        this.lastSnapshot = snap;
        afterCompactionLevel = this.classifyPressure(snap);
      }

      this.currentLevel = afterCompactionLevel;

      // 3. Emit transition & eviction alerts (non-blocking)
      if (this.currentLevel !== previousLevel) {
        const type: ResourceAlertEventType =
          this.currentLevel === "healthy"
            ? "disk.pressure.recovered"
            : this.currentLevel === "soft"
              ? "disk.pressure.soft"
              : this.currentLevel === "high"
                ? "disk.pressure.high"
                : "disk.pressure.critical";
        this.emitEvent({
          type,
          timestamp: new Date().toISOString(),
          level: this.currentLevel,
          previousLevel,
          disk: snap,
          ...(evictedShapes > 0 ? { evictedShapes } : {}),
          ...(evictedQueries > 0 ? { evictedQueries } : {}),
          ...(compactedShapes > 0 ? { compactedShapes } : {}),
          ...(compactedQueries > 0 ? { compactedQueries } : {}),
        });
      } else if (evictedShapes > 0 || evictedQueries > 0) {
        this.emitEvent({
          type: "disk.eviction",
          timestamp: new Date().toISOString(),
          level: this.currentLevel,
          previousLevel,
          disk: snap,
          evictedShapes,
          evictedQueries,
          ...(compactedShapes > 0 ? { compactedShapes } : {}),
          ...(compactedQueries > 0 ? { compactedQueries } : {}),
        });
      }

      return {
        level: this.currentLevel,
        evictedShapes,
        evictedQueries,
        compactedShapes,
        compactedQueries,
      };
    } finally {
      this.checking = false;
    }
  }

  private evictUntilRelieved(
    idleOnly: boolean,
    stopBelow: "soft" | "high"
  ): { shapes: number; queries: number } {
    let shapes = 0;
    let queries = 0;
    const maxBatch = 64;

    for (let i = 0; i < maxBatch; i++) {
      const candidates: EvictionCandidate[] = [
        ...(this.shapeTarget?.listEvictionCandidates({ idleOnly }) ?? []),
        ...(this.queryTarget?.listEvictionCandidates({ idleOnly }) ?? []),
      ];
      if (candidates.length === 0) break;

      // Global LRU order (oldest accessed first; idle handles strictly before active-waiter handles)
      candidates.sort((a, b) => {
        if (a.hasActiveWaiters !== b.hasActiveWaiters) {
          return a.hasActiveWaiters ? 1 : -1;
        }
        return a.lastAccessedAtMs - b.lastAccessedAtMs;
      });

      let evictedAny = false;
      for (const victim of candidates) {
        const ok =
          victim.kind === "shape"
            ? (this.shapeTarget?.evictShapeByHandle(victim.handle) ?? false)
            : (this.queryTarget?.evictQueryByHandle(victim.handle) ?? false);
        if (ok) {
          if (victim.kind === "shape") shapes++;
          else queries++;
          evictedAny = true;
          break;
        }
      }
      if (!evictedAny) break;

      // Reclaim all freed pages from this eviction (in bounded passes) before evicting
      // another handle, so deleting one large >16 MiB shape can relieve pressure alone.
      let snap = this.sampleDiskUsage();
      for (let pass = 0; pass < 16; pass++) {
        const beforeBytes = snap?.sqliteBytes ?? 0;
        this.reclaimAll("TRUNCATE");
        const nextSnap = this.sampleDiskUsage();
        if (!nextSnap) {
          snap = null;
          break;
        }
        snap = nextSnap;
        this.lastSnapshot = snap;
        const lvl = this.classifyPressure(snap);
        if (stopBelow === "soft" && lvl === "healthy") return { shapes, queries };
        if (stopBelow === "high" && (lvl === "healthy" || lvl === "soft")) {
          return { shapes, queries };
        }
        if (nextSnap.sqliteBytes >= beforeBytes) break;
      }
      if (!snap) break;
    }

    return { shapes, queries };
  }

  private reclaimAll(checkpointMode: "PASSIVE" | "TRUNCATE"): void {
    for (const st of this.storageTargets) {
      try {
        st.reclaimDiskSpace?.({ checkpointMode });
      } catch {
        // Best effort — never crash the guard loop
      }
    }
  }

  private emitEvent(event: ResourceAlertEvent): void {
    if (this.onResourceEvent) {
      try {
        const res = this.onResourceEvent(event);
        if (res && typeof (res as Promise<void>).catch === "function") {
          (res as Promise<void>).catch(() => {});
        }
      } catch {
        // Never allow user callback errors to crash guard
      }
    }
    this.webhook?.dispatch(event);
  }
}
