/**
 * Native Bun HTTP server entrypoint (`Bun.serve` + `Bun.gzipSync`).
 *
 * Plugs the web-standard `(Request) => Promise<Response>` handler directly into
 * `Bun.serve` without the `node:http` adapter bridge, while reusing all core
 * Postgres replication, publication management, worker snapshot pooling, and
 * `ShapeManager` wiring from `startElectricServer({ listenHttp: false })`.
 */

import {
  startElectricServer,
  type ElectricServerConfig,
  type RunningElectricServer,
} from "./server.ts";

interface BunServerLike {
  readonly port: number;
  readonly hostname: string;
  stop(closeActiveConnections?: boolean): void | Promise<void>;
}

interface BunGlobalLike {
  readonly version?: string;
  serve(options: {
    port: number;
    hostname: string;
    idleTimeout?: number;
    fetch: (request: Request) => Response | Promise<Response>;
  }): BunServerLike;
  gzipSync(data: Uint8Array, options?: { level?: number }): Uint8Array<ArrayBuffer>;
}

const GZIP_MIN_BYTES = 1024;
// Bun's default idleTimeout is 10s, which would prematurely close 20s live long-polls
// and 60s SSE streams. 255s is the maximum supported value in Bun.serve.
const BUN_IDLE_TIMEOUT_SECONDS = 255;

function getBunGlobal(): BunGlobalLike | null {
  const g = globalThis as unknown as { Bun?: BunGlobalLike };
  return g.Bun && typeof g.Bun.serve === "function" ? g.Bun : null;
}

export function isBunRuntime(): boolean {
  return getBunGlobal() !== null;
}

function acceptsGzipEncoding(acceptEncoding: string): boolean {
  if (!acceptEncoding.includes("gzip")) return false;
  for (const part of acceptEncoding.split(",")) {
    const trimmed = part.trim().toLowerCase();
    if (trimmed === "gzip" || trimmed.startsWith("gzip;")) {
      return !/;\s*q\s*=\s*0(?:\.0+)?\s*$/.test(trimmed);
    }
  }
  return false;
}

function appendVaryAcceptEncoding(headers: Headers): void {
  const existing = headers.get("vary");
  if (!existing) {
    headers.set("vary", "Accept-Encoding");
  } else if (!existing.toLowerCase().includes("accept-encoding")) {
    headers.set("vary", `${existing}, Accept-Encoding`);
  }
}

export async function startBunElectricServer(
  config: ElectricServerConfig
): Promise<RunningElectricServer> {
  const bun = getBunGlobal();
  if (!bun) {
    return startElectricServer(config);
  }

  if (config.listenHttp === false) {
    return startElectricServer(config);
  }

  const inner = await startElectricServer({
    ...config,
    listenHttp: false,
  });

  const hostname = config.hostname ?? "127.0.0.1";
  const requestedPort = config.port ?? 3000;
  const { handler } = inner;

  const bunServer = bun.serve({
    hostname,
    port: requestedPort,
    idleTimeout: BUN_IDLE_TIMEOUT_SECONDS,
    async fetch(request: Request): Promise<Response> {
      try {
        const res = await handler(request);
        if (!res.body || request.method === "HEAD") {
          return res;
        }

        const contentType = res.headers.get("content-type") ?? "";
        if (
          contentType.includes("text/event-stream") ||
          res.headers.has("content-encoding")
        ) {
          return res;
        }

        // Every compressible response varies by Accept-Encoding, including the
        // identity one, so shared caches never serve one encoding to a client
        // that asked for another.
        const acceptEncoding = request.headers.get("accept-encoding") ?? "";
        if (!acceptsGzipEncoding(acceptEncoding)) {
          const identityHeaders = new Headers(res.headers);
          appendVaryAcceptEncoding(identityHeaders);
          return new Response(res.body, {
            status: res.status,
            statusText: res.statusText,
            headers: identityHeaders,
          });
        }

        const rawBytes = new Uint8Array(await res.arrayBuffer());
        const headers = new Headers(res.headers);
        appendVaryAcceptEncoding(headers);
        if (rawBytes.byteLength < GZIP_MIN_BYTES) {
          headers.set("content-length", String(rawBytes.byteLength));
          return new Response(rawBytes, {
            status: res.status,
            statusText: res.statusText,
            headers,
          });
        }

        const compressed = bun.gzipSync(rawBytes, { level: 4 });
        headers.set("content-encoding", "gzip");
        headers.set("content-length", String(compressed.byteLength));

        return new Response(compressed, {
          status: res.status,
          statusText: res.statusText,
          headers,
        });
      } catch (err) {
        return new Response(
          JSON.stringify({
            message:
              err instanceof Error ? err.message : "Internal Server Error",
          }),
          {
            status: 500,
            headers: { "content-type": "application/json; charset=utf-8" },
          }
        );
      }
    },
  });

  const actualPort = bunServer.port;
  const url = `http://${hostname}:${actualPort}`;

  return {
    port: actualPort,
    url,
    handler,
    shapeManager: inner.shapeManager,
    publicationManager: inner.publicationManager,
    store: inner.store,
    async stop() {
      await Promise.resolve(bunServer.stop(true));
      await inner.stop();
    },
  };
}
