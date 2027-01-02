/**
 * A shared HTTP cache in front of the server, as a CDN would be, for clients that take a
 * `fetch` function.
 *
 * It follows the rules of RFC 9111 that matter for this protocol:
 * - only GET is stored, and only what `cache-control` allows a shared cache to store
 *   (`no-store` and `private` are never stored; a request with `Authorization` is stored
 *   only when the answer says `public` or `s-maxage`),
 * - an answer is fresh for `s-maxage`, else `max-age`, and may be served stale for
 *   `stale-while-revalidate` more seconds while one request refreshes it,
 * - any status with explicit freshness is stored, a 409 included, as CDNs do,
 * - `Vary` splits the stored answers by the named request headers; `Vary: *` is not stored,
 * - concurrent requests for the same address wait for one request to the origin
 *   (request collapsing), and an answer is passed on while it arrives (a streaming miss):
 *   a storable event stream reaches every client that asked for it piece by piece, also
 *   one that asks while it is still running, and is stored when it ends,
 * - a stale answer with an entity tag is refreshed with `If-None-Match`; a 304 renews it.
 *
 * The address is the path and query exactly as the client wrote them: a parameter in
 * another order is another entry, as it is on a CDN without normalisation.
 */

interface Entry {
  status: number;
  headers: Array<[string, string]>;
  body: Uint8Array;
  storedAt: number;
  freshMs: number;
  staleMs: number;
  etag: string | null;
}

function directives(value: string | null): Map<string, string> {
  const out = new Map<string, string>();
  for (const part of (value ?? "").split(",")) {
    const [name, arg] = part.trim().split("=");
    if (name) out.set(name.toLowerCase(), (arg ?? "").replace(/^"|"$/g, ""));
  }
  return out;
}

/**
 * Whether a shared cache may store an answer (RFC 9111, section 3), and for how long it
 * is fresh. Only explicit freshness counts: an answer without `max-age` or `s-maxage` is
 * not stored here, though some CDNs keep a few statuses for seconds by default.
 */
export function sharedCacheVerdict(
  header: (name: string) => string | null | undefined,
  requestHadAuthorization: boolean
): { storable: boolean; seconds: number; staleSeconds: number; vary: string[] } {
  const cc = directives(header("cache-control") ?? null);
  const vary = (header("vary") ?? "").split(",").map((h) => h.trim().toLowerCase()).filter(Boolean);
  const seconds = cc.has("s-maxage") ? Number(cc.get("s-maxage")) : cc.has("max-age") ? Number(cc.get("max-age")) : NaN;
  const storable =
    !cc.has("no-store") &&
    !cc.has("private") &&
    !vary.includes("*") &&
    Number.isFinite(seconds) &&
    (!requestHadAuthorization || cc.has("public") || cc.has("s-maxage"));
  return { storable, seconds, staleSeconds: Number(cc.get("stale-while-revalidate") ?? 0) || 0, vary };
}

/** An answer that is arriving from the origin. */
interface Flight {
  status: number;
  headers: Array<[string, string]>;
  storable: boolean;
  /** Not storable: the one request that caused it reads it, the others ask the origin themselves. */
  taken: boolean;
  chunks: Uint8Array[];
  done: boolean;
  error: unknown;
  wake: Set<() => void>;
}

export class SharedCache {
  /** Requests that reached the origin, by path. */
  readonly origin = new Map<string, number>();
  /** Requests answered from the cache (fresh or stale), by path. */
  readonly served = new Map<string, number>();
  /** Requests that waited for another client's request to the origin. */
  collapsed = 0;
  /** Answers served while stale. */
  stale = 0;
  /** Every address that reached the origin, in order. */
  readonly originLog: string[] = [];
  private readonly entries = new Map<string, Entry>();
  private readonly varies = new Map<string, string[]>();
  private readonly inflight = new Map<string, Promise<Entry | Flight>>();
  private readonly flights = new Map<string, Flight>();
  private readonly closing = new AbortController();
  private readonly port: () => number;
  private readonly ignore: string[];

  /**
   * `ignore` names query parameters this cache leaves out of its key, as a CDN does that
   * is set up with a list of the parameters it knows: two addresses that differ only in
   * those are one entry.
   */
  constructor(port: () => number, options: { ignore?: string[] } = {}) {
    this.port = port;
    this.ignore = options.ignore ?? [];
  }

  /** Stops requests that are waiting at the origin (long polls). */
  close(): void {
    this.closing.abort();
  }

  clear(): void {
    this.entries.clear();
    this.varies.clear();
  }

  /** Lets time pass for everything stored: every answer is now `ms` older than it was. */
  age(ms: number): void {
    for (const entry of this.entries.values()) entry.storedAt -= ms;
  }

  /** Addresses of storable answers that are still arriving: the event streams that are open. */
  get arriving(): string[] {
    return [...this.flights.keys()];
  }

  get size(): number {
    return this.entries.size;
  }

  originTotal(pathname?: string): number {
    return pathname ? (this.origin.get(pathname) ?? 0) : [...this.origin.values()].reduce((a, b) => a + b, 0);
  }

  servedTotal(pathname?: string): number {
    return pathname ? (this.served.get(pathname) ?? 0) : [...this.served.values()].reduce((a, b) => a + b, 0);
  }

  private keyOf(address: string, headers: Headers): string {
    const vary = this.varies.get(address) ?? [];
    return vary.length ? `${address}\n${vary.map((h) => `${h}=${headers.get(h) ?? ""}`).join("\n")}` : address;
  }

  private answer(entry: Entry): Response {
    const headers = new Headers(entry.headers);
    headers.set("age", String(Math.floor((Date.now() - entry.storedAt) / 1000)));
    const noBody = entry.status === 204 || entry.status === 304;
    return new Response(noBody ? null : entry.body.slice(), { status: entry.status, headers });
  }

  /** The answer as far as it has arrived, and the rest as it comes. */
  private follow(flight: Flight, signal: AbortSignal | undefined): Response {
    const noBody = flight.status === 204 || flight.status === 304;
    let next = 0;
    const body = new ReadableStream<Uint8Array>({
      async pull(controller) {
        for (;;) {
          if (signal?.aborted) return controller.error(signal.reason ?? new DOMException("This operation was aborted", "AbortError"));
          if (next < flight.chunks.length) return controller.enqueue(flight.chunks[next++]!.slice());
          if (flight.error) return controller.error(flight.error);
          if (flight.done) return controller.close();
          await new Promise<void>((resolve) => {
            flight.wake.add(resolve);
            signal?.addEventListener("abort", () => resolve(), { once: true });
          });
        }
      },
    });
    return new Response(noBody ? null : body, { status: flight.status, headers: new Headers(flight.headers) });
  }

  private async toOrigin(url: URL, address: string, key: string, headers: Headers, stale: Entry | undefined): Promise<Entry | Flight> {
    this.origin.set(url.pathname, (this.origin.get(url.pathname) ?? 0) + 1);
    this.originLog.push(address);
    const sent = new Headers(headers);
    if (stale?.etag) sent.set("if-none-match", stale.etag);
    const res = await fetch(url, { headers: sent, signal: this.closing.signal });
    const cc = directives(res.headers.get("cache-control"));
    const { storable, seconds, vary } = sharedCacheVerdict((name) => res.headers.get(name), headers.has("authorization"));
    if (res.status === 304 && stale) {
      // The stored answer is still good: renew it with the freshness the 304 names.
      const renewed: Entry = { ...stale, storedAt: Date.now(), freshMs: Number.isFinite(seconds) ? seconds * 1000 : stale.freshMs };
      this.entries.set(key, renewed);
      return renewed;
    }
    const flight: Flight = {
      status: res.status,
      headers: [...res.headers].filter(([name]) => name !== "content-length" && name !== "content-encoding" && name !== "transfer-encoding"),
      storable,
      taken: false,
      chunks: [],
      done: false,
      error: undefined,
      wake: new Set(),
    };
    const wakeAll = (): void => {
      const waiting = [...flight.wake];
      flight.wake.clear();
      for (const resolve of waiting) resolve();
    };
    const finish = (): void => {
      flight.done = true;
      if (storable && !flight.error) {
        const body = new Uint8Array(flight.chunks.reduce((sum, c) => sum + c.length, 0));
        let at = 0;
        for (const c of flight.chunks) {
          body.set(c, at);
          at += c.length;
        }
        this.varies.set(address, vary);
        this.entries.set(this.keyOf(address, headers), {
          status: flight.status,
          headers: flight.headers,
          body,
          storedAt: Date.now(),
          freshMs: seconds * 1000,
          staleMs: Number(cc.get("stale-while-revalidate") ?? 0) * 1000 || 0,
          etag: res.headers.get("etag"),
        });
      }
      if (this.flights.get(key) === flight) this.flights.delete(key);
      wakeAll();
    };
    if (storable) this.flights.set(key, flight);
    if (!res.body) finish();
    else {
      const reader = res.body.getReader();
      void (async () => {
        try {
          for (;;) {
            const piece = await reader.read();
            if (piece.done) break;
            flight.chunks.push(piece.value);
            wakeAll();
          }
        } catch (err) {
          flight.error = err;
        }
        finish();
      })();
    }
    return flight;
  }

  /** Every request a client made, by address. */
  readonly asked = new Map<string, number>();

  readonly fetch: typeof fetch = async (input, init) => {
    // No answer arrives in the same turn of the event loop, stored or not: a network is in between.
    await new Promise<void>((resolve) => setImmediate(resolve));
    const url = new URL(typeof input === "string" ? input : input instanceof URL ? input.href : input.url);
    this.asked.set(url.pathname + url.search, (this.asked.get(url.pathname + url.search) ?? 0) + 1);
    url.port = String(this.port());
    const method = (init?.method ?? "GET").toUpperCase();
    const headers = new Headers(init?.headers);
    if (method !== "GET") {
      this.origin.set(url.pathname, (this.origin.get(url.pathname) ?? 0) + 1);
      return fetch(url, init);
    }
    const keyed = new URL(url);
    for (const name of this.ignore) keyed.searchParams.delete(name);
    const address = this.ignore.length ? keyed.pathname + keyed.search : url.pathname + url.search;
    const key = this.keyOf(address, headers);
    const count = (): void => void this.served.set(url.pathname, (this.served.get(url.pathname) ?? 0) + 1);
    const stored = this.entries.get(key);
    const age = stored ? Date.now() - stored.storedAt : 0;
    if (stored && age < stored.freshMs) {
      count();
      return this.answer(stored);
    }
    const refresh = (): Promise<Entry | Flight> => {
      let going = this.inflight.get(key);
      if (going) {
        this.collapsed += 1;
        return going;
      }
      going = this.toOrigin(url, address, key, headers, stored).finally(() => this.inflight.delete(key));
      this.inflight.set(key, going);
      return going;
    };
    if (stored && age < stored.freshMs + stored.staleMs) {
      count();
      this.stale += 1;
      if (!this.flights.has(key)) void refresh().catch(() => {});
      return this.answer(stored);
    }
    // A storable answer that is still arriving (an event stream): join it.
    const running = this.flights.get(key);
    if (running) {
      this.collapsed += 1;
      return this.follow(running, init?.signal ?? undefined);
    }
    const waited = refresh();
    const aborted = new Promise<never>((_, reject) => {
      const signal = init?.signal;
      if (!signal) return;
      const fail = (): void => reject(signal.reason ?? new DOMException("This operation was aborted", "AbortError"));
      if (signal.aborted) fail();
      else signal.addEventListener("abort", fail, { once: true });
    });
    waited.catch(() => {});
    aborted.catch(() => {});
    const got = await Promise.race([waited, aborted]);
    if ("storedAt" in got) return this.answer(got);
    if (got.storable) return this.follow(got, init?.signal ?? undefined);
    // Not storable: the first to arrive reads it, the others ask the origin themselves.
    if (!got.taken) {
      got.taken = true;
      return this.follow(got, init?.signal ?? undefined);
    }
    this.origin.set(url.pathname, (this.origin.get(url.pathname) ?? 0) + 1);
    this.originLog.push(address);
    return fetch(url, init);
  };
}
