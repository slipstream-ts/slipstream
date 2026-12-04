/**
 * Starts a live `electric-ts` server + HTTP caching proxy against local PostgreSQL
 * (`DATABASE_URL` or `postgresql://postgres:password@127.0.0.1:5432/electric`) and runs
 * the upstream `@electric-sql/client` Vitest suite (`/tmp/electric-upstream/packages/typescript-client`).
 */

import { spawn } from "node:child_process";
import http from "node:http";
import { startElectricServer } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";

interface CachedEntry {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
  storedAtMs: number;
  maxAgeMs: number;
  staleAgeMs: number;
  etag?: string;
}

function parseCacheControlDirectives(cc: string | undefined): {
  cacheable: boolean;
  maxAgeMs: number;
  staleAgeMs: number;
} {
  if (!cc) return { cacheable: false, maxAgeMs: 0, staleAgeMs: 0 };
  const lower = cc.toLowerCase();
  if (
    lower.includes("no-store") ||
    lower.includes("no-cache") ||
    lower.includes("private")
  ) {
    return { cacheable: false, maxAgeMs: 0, staleAgeMs: 0 };
  }
  const sMaxMatch = /s-maxage=(\d+)/.exec(lower);
  const maxMatch = /(?:^|[,\s])max-age=(\d+)/.exec(lower);
  const swrMatch = /stale-while-revalidate=(\d+)/.exec(lower);
  const maxAgeSec = sMaxMatch
    ? Number(sMaxMatch[1])
    : maxMatch
      ? Number(maxMatch[1])
      : 0;
  const staleSec = swrMatch ? Number(swrMatch[1]) : 0;
  if (maxAgeSec <= 0) {
    return { cacheable: false, maxAgeMs: 0, staleAgeMs: 0 };
  }
  return {
    cacheable: true,
    maxAgeMs: maxAgeSec * 1000,
    staleAgeMs: staleSec * 1000,
  };
}

async function startProxyCacheServer(originUrl: string, port: number) {
  const cache = new Map<string, CachedEntry>();
  const inflight = new Map<
    string,
    Promise<{ status: number; headers: Record<string, string>; body: Buffer }>
  >();

  const fetchFromOrigin = async (
    fullUrl: string,
    method: string,
    reqHeaders: http.IncomingHttpHeaders,
    reqBody?: Buffer,
    extraHeaders?: Record<string, string>
  ) => {
    const fwdHeaders: Record<string, string> = {};
    for (const [k, v] of Object.entries(reqHeaders)) {
      if (k.toLowerCase() === "host" || k.toLowerCase() === "connection") {
        continue;
      }
      if (typeof v === "string") fwdHeaders[k] = v;
      else if (Array.isArray(v)) fwdHeaders[k] = v.join(", ");
    }
    if (extraHeaders) Object.assign(fwdHeaders, extraHeaders);

    const res = await fetch(fullUrl, {
      method,
      headers: fwdHeaders,
      body:
        reqBody && reqBody.length > 0 ? new Uint8Array(reqBody) : undefined,
    });
    const arrBuf = await res.arrayBuffer();
    const body = Buffer.from(arrBuf);
    const headers: Record<string, string> = {};
    res.headers.forEach((val, key) => {
      const lower = key.toLowerCase();
      if (
        lower === "content-encoding" ||
        lower === "content-length" ||
        lower === "transfer-encoding"
      ) {
        return;
      }
      headers[key] = val;
    });
    return { status: res.status, headers, body };
  };

  const server = http.createServer(async (req, res) => {
    try {
      if (req.url === "/__clear_cache" && req.method === "POST") {
        cache.clear();
        res.statusCode = 200;
        res.end("ok");
        return;
      }

      const method = req.method ?? "GET";
      const targetUrl = `${originUrl}${req.url ?? "/"}`;

      if (
        method !== "GET" ||
        req.headers.accept?.includes("text/event-stream") ||
        (req.url ?? "").includes("live_sse=true")
      ) {
        const chunks: Buffer[] = [];
        if (method !== "GET" && method !== "HEAD") {
          for await (const c of req) {
            chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
          }
        }
        const upstream = await fetchFromOrigin(
          targetUrl,
          method,
          req.headers,
          Buffer.concat(chunks)
        );
        res.statusCode = upstream.status;
        for (const [k, v] of Object.entries(upstream.headers)) {
          res.setHeader(k, v);
        }
        res.setHeader("X-Proxy-Cache", "MISS");
        res.end(upstream.body);
        return;
      }

      const cacheKey = req.url ?? "/";
      const now = Date.now();
      const existing = cache.get(cacheKey);

      if (existing) {
        const ageMs = now - existing.storedAtMs;
        if (ageMs < existing.maxAgeMs) {
          res.statusCode = existing.status;
          for (const [k, v] of Object.entries(existing.headers)) {
            res.setHeader(k, v);
          }
          res.setHeader("X-Proxy-Cache", "HIT");
          res.end(existing.body);
          return;
        }

        if (ageMs < existing.staleAgeMs) {
          res.statusCode = existing.status;
          for (const [k, v] of Object.entries(existing.headers)) {
            res.setHeader(k, v);
          }
          res.setHeader("X-Proxy-Cache", "STALE");
          res.end(existing.body);
          return;
        }

        if (existing.etag) {
          const reval = await fetchFromOrigin(
            targetUrl,
            "GET",
            req.headers,
            undefined,
            { "if-none-match": existing.etag }
          );
          if (reval.status === 304) {
            existing.storedAtMs = Date.now();
            res.statusCode = existing.status;
            for (const [k, v] of Object.entries(existing.headers)) {
              res.setHeader(k, v);
            }
            res.setHeader("X-Proxy-Cache", "REVALIDATED");
            res.end(existing.body);
            return;
          }
          const cc = parseCacheControlDirectives(
            reval.headers["cache-control"]
          );
          if (cc.cacheable && (reval.status === 200 || reval.status === 409)) {
            cache.set(cacheKey, {
              status: reval.status,
              headers: reval.headers,
              body: reval.body,
              storedAtMs: Date.now(),
              maxAgeMs: cc.maxAgeMs,
              staleAgeMs: cc.staleAgeMs,
              etag: reval.headers.etag,
            });
          }
          res.statusCode = reval.status;
          for (const [k, v] of Object.entries(reval.headers)) {
            res.setHeader(k, v);
          }
          res.setHeader("X-Proxy-Cache", "EXPIRED");
          res.end(reval.body);
          return;
        }
      }

      const activeLock = inflight.get(cacheKey);
      if (activeLock) {
        const shared = await activeLock;
        res.statusCode = shared.status;
        for (const [k, v] of Object.entries(shared.headers)) {
          res.setHeader(k, v);
        }
        res.setHeader(
          "X-Proxy-Cache",
          shared.status === 200 ? "HIT" : "MISS"
        );
        res.end(shared.body);
        return;
      }

      const fetchPromise = fetchFromOrigin(targetUrl, "GET", req.headers);
      inflight.set(cacheKey, fetchPromise);
      let originRes;
      try {
        originRes = await fetchPromise;
      } finally {
        inflight.delete(cacheKey);
      }

      const cc = parseCacheControlDirectives(
        originRes.headers["cache-control"]
      );
      if (
        cc.cacheable &&
        (originRes.status === 200 || originRes.status === 409)
      ) {
        cache.set(cacheKey, {
          status: originRes.status,
          headers: originRes.headers,
          body: originRes.body,
          storedAtMs: Date.now(),
          maxAgeMs: cc.maxAgeMs,
          staleAgeMs: cc.staleAgeMs,
          etag: originRes.headers.etag,
        });
      }

      res.statusCode = originRes.status;
      for (const [k, v] of Object.entries(originRes.headers)) {
        res.setHeader(k, v);
      }
      res.setHeader("X-Proxy-Cache", "MISS");
      res.end(originRes.body);
    } catch (err) {
      res.statusCode = 502;
      res.end(String(err));
    }
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, "127.0.0.1", () => resolve());
  });

  return {
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
      }),
  };
}

async function main() {
  const dbUrl =
    process.env.DATABASE_URL ??
    "postgresql://postgres:password@127.0.0.1:5432/electric";
  const upstreamDir =
    process.env.UPSTREAM_CLIENT_DIR ??
    "/tmp/electric-upstream/packages/typescript-client";
  const electricPort = Number(process.env.ELECTRIC_TEST_PORT ?? "3300");
  const proxyPort = Number(process.env.ELECTRIC_PROXY_PORT ?? "3302");

  const runId = Date.now().toString(36);
  const slotName = `electric_vitest_${runId}`;
  const publicationName = `electric_pub_${runId}`;

  const electric = await startElectricServer({
    port: electricPort,
    hostname: "127.0.0.1",
    databaseUrl: dbUrl,
    slotName,
    publicationName,
    chunkBytesThreshold: 10_000,
    cacheMaxAge: 1,
    cacheStaleAge: 3,
    livePollTimeoutMs: 4_000,
    sseHeartbeatIntervalMs: 3_000,
    sseTimeoutMs: 60_000,
  });

  const proxy = await startProxyCacheServer(
    `http://127.0.0.1:${electricPort}`,
    proxyPort
  );

  const extraArgs = process.argv.slice(2);
  const vitestArgs = [
    `${upstreamDir}/node_modules/vitest/vitest.mjs`,
    "run",
    "--no-file-parallelism",
    "--typecheck.enabled=false",
    ...extraArgs,
  ];

  let exitCode = 0;
  try {
    exitCode = await new Promise<number>((resolve) => {
      const child = spawn(process.execPath, vitestArgs, {
        cwd: upstreamDir,
        stdio: "inherit",
        env: {
          ...process.env,
          ELECTRIC_URL: `http://127.0.0.1:${electricPort}`,
          ELECTRIC_PROXY_CACHE_URL: `http://127.0.0.1:${proxyPort}`,
          PGPORT: process.env.PGPORT ?? "5432",
        },
      });
      child.on("exit", (code) => resolve(code ?? 1));
    });
  } finally {
    await proxy.close();
    await electric.stop();

    const cleanup = PostgresWireClient.fromUrl(dbUrl, false);
    try {
      await cleanup.connect();
      await cleanup
        .query(`SELECT pg_drop_replication_slot('${slotName}')`)
        .catch(() => {});
      await cleanup
        .query(`DROP PUBLICATION IF EXISTS "${publicationName}"`)
        .catch(() => {});
    } finally {
      await cleanup.close().catch(() => {});
    }
  }

  process.exit(exitCode);
}

void main();
