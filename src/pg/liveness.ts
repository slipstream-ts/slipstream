/**
 * Noticing a Postgres that has stopped answering without closing its connections.
 *
 * A closed connection is reported by the socket at once. A silent one is not: a NAT
 * gateway that dropped an idle mapping, a frozen database host, or a fail-over that
 * left the old address unanswered all look like "nothing to read yet", for ever.
 * Three guards cover that, all built from the pieces in this file:
 *
 * 1. A deadline on opening a connection (TCP connect, TLS handshake, authentication).
 * 2. A watchdog on the replication stream. A walsender answers a status update that
 *    asks for a reply straight away, so a stream that stays silent while we keep
 *    asking is dead, however idle the database is.
 * 3. A watchdog on ordinary queries. Silence alone proves nothing there (a lock wait
 *    or a scan with no rows yet is silent too), so a silent query only makes us try a
 *    fresh connection. The query is given up only if that gets no answer either.
 *
 * The transport-specific parts (what counts as activity, how to ask, how to close)
 * are passed in, so this does not depend on `wire.ts`.
 */

export const DEFAULT_PG_CONNECT_TIMEOUT_MS = 10_000;
export const DEFAULT_PG_RESPONSE_TIMEOUT_MS = 10_000;
export const DEFAULT_REPLICATION_IDLE_TIMEOUT_MS = 60_000;

/**
 * Idle time before the kernel starts TCP keepalive probes. On Linux, Node follows the
 * delay with 10 probes one second apart, so a peer that vanished while the connection
 * was idle is noticed about 10 s later. It does not help once unacknowledged data is
 * queued (the kernel retransmits for many minutes instead), which is why the
 * watchdogs exist.
 */
export const PG_TCP_KEEPALIVE_DELAY_MS = 30_000;

/**
 * Postgres did not answer in time. `code` and the message carry `ETIMEDOUT` so the
 * error is handled like any other lost connection (retried, answered with 503), also
 * after it crossed a worker boundary as a plain `Error`.
 */
export class PgTimeoutError extends Error {
  public readonly code = "ETIMEDOUT";

  constructor(message: string) {
    super(message.includes("ETIMEDOUT") ? message : `${message} (ETIMEDOUT)`);
    this.name = "PgTimeoutError";
  }
}

/**
 * Reads a timeout in milliseconds from the environment. `0` turns the guard off.
 * Anything that is not a non-negative number falls back to the default rather than
 * failing a connection attempt deep inside a reconnect loop.
 */
export function pgTimeoutFromEnv(name: string, fallbackMs: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return fallbackMs;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0 ? n : fallbackMs;
}

export function formatSeconds(ms: number): string {
  return `${Math.round(ms / 10) / 100} s`;
}

/**
 * Settles with `work`, or rejects with the error from `onTimeout` if `work` has not
 * settled after `timeoutMs` (`0` waits for ever). `onTimeout` must also make `work`
 * give up, typically by destroying its socket.
 */
export function withDeadline<T>(
  work: Promise<T>,
  timeoutMs: number,
  onTimeout: () => Error
): Promise<T> {
  if (!(timeoutMs > 0)) return work;
  return new Promise<T>((resolve, reject) => {
    let timedOut = false;
    const timer = setTimeout(() => {
      timedOut = true;
      reject(onTimeout());
    }, timeoutMs);
    work.then(
      (value) => {
        clearTimeout(timer);
        if (!timedOut) resolve(value);
      },
      (err) => {
        clearTimeout(timer);
        if (!timedOut) reject(err);
      }
    );
  });
}

export interface SilenceWatchdogOptions {
  /**
   * Silence, in milliseconds, after which `onTimeout` runs. A function is read on
   * every check, so the timeout of a running watchdog can change; `0` or less then
   * means "no timeout for now".
   */
  timeoutMs: number | (() => number);
  /** A counter that grows whenever the peer sends anything. */
  activity: () => number;
  /**
   * False while the peer owes us nothing (an idle pooled connection). The silence
   * clock only runs while this is true. Defaults to always true.
   */
  expecting?: () => boolean;
  /** True once the connection is gone; the watchdog then stops itself. */
  isClosed?: () => boolean;
  /** Silence after which `onQuiet` runs on every check (default: never). */
  quietAfterMs?: number;
  /** Ask the peer to say something, for protocols that have a way to ask. */
  onQuiet?: (silentMs: number) => void;
  /**
   * The peer has been silent for `timeoutMs`. Return true to start the clock again
   * (the peer turned out to be alive), false to stop watching (the connection was
   * closed). While a returned promise is pending no further checks run.
   */
  onTimeout: (silentMs: number) => boolean | Promise<boolean>;
  /**
   * How often to check (default: a twelfth of `timeoutMs` as it is when the watchdog
   * is created, between 20 ms and 5 s).
   */
  checkIntervalMs?: number;
  /** False leaves calling `check()` to the caller (tests with a fake clock). */
  autoCheck?: boolean;
  now?: () => number;
}

/**
 * Measures how long a peer has said nothing, in time the event loop was actually
 * running. Activity is read from a counter on each check instead of taking a
 * timestamp per packet, so the hot receive path pays one integer increment.
 *
 * Time during which this process itself was stalled (a long synchronous task, a
 * suspended container) is not counted as silence: a late check moves the clock
 * forward, and a timeout is only acted on after pending socket reads had a chance to
 * run. Otherwise our own pause would be blamed on the database.
 */
export class SilenceWatchdog {
  private readonly opts: SilenceWatchdogOptions;
  private readonly checkIntervalMs: number;
  private readonly now: () => number;
  private timer: ReturnType<typeof setInterval> | null = null;
  private started = false;
  private lastCount = 0;
  private lastActivityAt = 0;
  private lastCheckAt = 0;
  private wasExpecting = false;
  private deciding = false;

  constructor(opts: SilenceWatchdogOptions) {
    this.opts = opts;
    this.now = opts.now ?? (() => performance.now());
    this.checkIntervalMs =
      opts.checkIntervalMs ??
      Math.min(5_000, Math.max(20, Math.floor(this.timeoutMs() / 12)));
  }

  private timeoutMs(): number {
    const t = this.opts.timeoutMs;
    return typeof t === "function" ? t() : t;
  }

  get running(): boolean {
    return this.started;
  }

  start(): void {
    if (this.started || !(this.timeoutMs() > 0)) return;
    this.started = true;
    const now = this.now();
    this.lastCount = this.opts.activity();
    this.lastActivityAt = now;
    this.lastCheckAt = now;
    this.wasExpecting = false;
    if (this.opts.autoCheck === false) return;
    this.timer = setInterval(() => this.check(), this.checkIntervalMs);
    // Never keeps the process alive: an idle pooled connection is not work.
    if (typeof this.timer === "object" && "unref" in this.timer) {
      this.timer.unref();
    }
  }

  stop(): void {
    this.started = false;
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  /** One check. Public so tests can drive the watchdog with a fake clock. */
  check(): void {
    if (!this.started || this.deciding) return;
    if (this.opts.isClosed?.()) {
      this.stop();
      return;
    }
    const now = this.now();
    const sinceLastCheck = now - this.lastCheckAt;
    this.lastCheckAt = now;
    if (sinceLastCheck > this.checkIntervalMs * 2) {
      // We were stalled, not the peer.
      this.lastActivityAt += sinceLastCheck - this.checkIntervalMs;
    }

    const count = this.opts.activity();
    const expecting = this.opts.expecting ? this.opts.expecting() : true;
    if (count !== this.lastCount || !expecting || !this.wasExpecting) {
      this.lastCount = count;
      this.lastActivityAt = now;
      this.wasExpecting = expecting;
      return;
    }

    const silentMs = now - this.lastActivityAt;
    const timeoutMs = this.timeoutMs();
    if (timeoutMs > 0 && silentMs >= timeoutMs) {
      this.decide(count);
      return;
    }
    if (
      this.opts.onQuiet &&
      this.opts.quietAfterMs !== undefined &&
      silentMs >= this.opts.quietAfterMs
    ) {
      this.opts.onQuiet(silentMs);
    }
  }

  private decide(countAtTimeout: number): void {
    this.deciding = true;
    // Timers run before socket reads in an event-loop turn. Look again after the
    // reads, so bytes that arrived while we were busy count.
    setImmediate(() => {
      const resume = (restart: boolean) => {
        this.deciding = false;
        if (!restart) {
          this.stop();
          return;
        }
        const now = this.now();
        this.lastCount = this.opts.activity();
        this.lastActivityAt = now;
        this.lastCheckAt = now;
      };
      if (!this.started || this.opts.isClosed?.()) {
        resume(false);
        return;
      }
      if (this.opts.activity() !== countAtTimeout) {
        resume(true);
        return;
      }
      let outcome: boolean | Promise<boolean>;
      try {
        outcome = this.opts.onTimeout(this.now() - this.lastActivityAt);
      } catch {
        resume(true);
        return;
      }
      if (typeof outcome === "boolean") {
        resume(outcome);
      } else {
        outcome.then(resume, () => resume(true));
      }
    });
  }
}

/**
 * The idle timeout for the replication stream, across reconnects.
 *
 * A walsender has stretches in which it neither reads nor writes, for example while
 * it removes the spill files of a very large transaction. They are far shorter than
 * the default timeout, but they grow with the transaction. If one ever outlasts the
 * timeout, closing the stream does not help: the next walsender decodes the same
 * transaction and goes quiet at the same place. So when streams keep timing out
 * with nothing applied in between, the timeout doubles (up to `maxScale` times the
 * base). It returns to the base when a stream applies a commit, which means it got
 * past the stall, or when a stream had been healthy for `forgetAfterMs` before it
 * went quiet, which means this is a new problem rather than the same one.
 *
 * The first timeout after a healthy period never lengthens anything, and a database
 * that is really gone fails its reconnects at the connect deadline, not here. So an
 * ordinary outage is always noticed after the base timeout.
 */
export class ReplicationIdlePolicy {
  public readonly baseMs: number;
  private readonly maxScale: number;
  private readonly forgetAfterMs: number;
  private readonly now: () => number;
  private stalls = 0;
  private streamStartedAt = 0;

  constructor(
    baseMs: number,
    opts: { maxScale?: number; forgetAfterMs?: number; now?: () => number } = {}
  ) {
    this.baseMs = baseMs;
    this.maxScale = opts.maxScale ?? 16;
    this.forgetAfterMs = opts.forgetAfterMs ?? 30 * 60_000;
    this.now = opts.now ?? (() => performance.now());
  }

  /**
   * The timeout that applies now (`0`: no timeout). A running stream reads it on
   * every check, so it comes back down as soon as that stream applies a commit.
   */
  get timeoutMs(): number {
    const scale = Math.min(this.maxScale, 2 ** Math.max(0, this.stalls - 1));
    return this.baseMs * scale;
  }

  noteStreamStart(): void {
    this.streamStartedAt = this.now();
  }

  /** The stream timed out after `silentMs` without a byte from Postgres. */
  noteIdleTimeout(silentMs: number): void {
    const healthyMs = this.now() - this.streamStartedAt - silentMs;
    if (healthyMs >= this.forgetAfterMs) this.stalls = 0;
    this.stalls++;
  }

  noteCommitApplied(): void {
    this.stalls = 0;
  }
}

const probesInFlight = new Map<string, Promise<boolean>>();

/**
 * Runs `probe` once per `key` at a time. Several silent connections to the same
 * database share one answer instead of each opening a connection of its own.
 */
export function sharedProbe(
  key: string,
  probe: () => Promise<boolean>
): Promise<boolean> {
  const running = probesInFlight.get(key);
  if (running) return running;
  const started = probe().finally(() => {
    probesInFlight.delete(key);
  });
  probesInFlight.set(key, started);
  return started;
}

/**
 * True when a failed connection attempt means nobody answered: a timeout, a refused
 * or reset connection, an unreachable host, or a stream that ended before Postgres
 * said anything. An error Postgres itself sent (wrong password, too many connections,
 * shutting down) is an answer, and so is a TLS failure or a name that does not
 * resolve right now: those say nothing about the server being gone.
 */
export function isNoAnswerError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  if (err instanceof PgTimeoutError) return true;
  // A wrapper such as `PostgresConnectionError` keeps what happened as its cause.
  if (err.cause instanceof Error && isNoAnswerError(err.cause)) return true;
  const errno = (err as NodeJS.ErrnoException).code;
  if (
    typeof errno === "string" &&
    /^E(?:TIMEDOUT|CONNREFUSED|CONNRESET|CONNABORTED|HOSTUNREACH|NETUNREACH|PIPE)$/.test(
      errno
    )
  ) {
    return true;
  }
  return /stream ended by server|socket closed|closed connection during|connection terminated|\bETIMEDOUT\b/i.test(
    err.message
  );
}
