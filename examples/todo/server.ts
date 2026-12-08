/**
 * electric-ts todo demo.
 *
 * One process that plays the role of "your app's backend":
 *
 *   browser ──GET /api/shape──▶ this server ──▶ electric-ts ──▶ Postgres (logical replication)
 *   browser ──POST/PATCH/DELETE /api/todos──▶ this server ──▶ Postgres (plain SQL)
 *
 * Reads are synced by electric-ts and the official `@electric-sql/client`.
 * Writes are ordinary SQL through a tiny REST API. Nothing here is specific to
 * electric-ts except the ~30-line shape proxy.
 *
 * For convenience it also starts electric-ts as a child process, so
 * `npm run demo` is the only command you need. Set ELECTRIC_URL to use a sync
 * service you already run instead.
 */

import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { createReadStream, existsSync, mkdtempSync, rmSync, statSync } from "node:fs";
import http, { type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import { fileURLToPath } from "node:url";
import { ELECTRIC_PROTOCOL_QUERY_PARAMS } from "@electric-sql/client";
import pg from "pg";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(HERE, "../..");
const PUBLIC_DIR = path.join(HERE, "public");

const DATABASE_URL =
  process.env.DATABASE_URL ??
  "postgres://postgres:password@127.0.0.1:5432/electric_demo";
const PORT = Number(process.env.PORT ?? 4000);
// Local only by default: the demo API has no login. DEMO_HOST=0.0.0.0 opens it to your network.
const HOST = process.env.DEMO_HOST ?? "127.0.0.1";
const ELECTRIC_PORT = Number(process.env.ELECTRIC_PORT ?? 4001);
const EXTERNAL_ELECTRIC_URL = process.env.ELECTRIC_URL;
const SLOT = process.env.ELECTRIC_REPLICATION_SLOT ?? "electric_ts_demo_slot";
const PUBLICATION =
  process.env.ELECTRIC_PUBLICATION_NAME ?? "electric_ts_demo_publication";

const MAX_TITLE = 200;
const MAX_BODY_BYTES = 16 * 1024;

// ---------------------------------------------------------------------------
// Postgres: create the database and table on first run
// ---------------------------------------------------------------------------

const SCHEMA = `
  CREATE TABLE IF NOT EXISTS todos (
    id          uuid PRIMARY KEY,
    title       text NOT NULL CHECK (char_length(title) BETWEEN 1 AND ${MAX_TITLE}),
    completed   boolean NOT NULL DEFAULT false,
    created_by  text NOT NULL DEFAULT 'psql',
    created_at  timestamptz NOT NULL DEFAULT clock_timestamp()
  )`;

/** First-run rows, in the order the app shows them (newest first). */
const SEED = [
  "Open this page in a second window",
  "Tick a box and watch it sync",
  "Write to Postgres from anywhere",
  "Bring your own Postgres",
];

function redact(url: string): string {
  try {
    const u = new URL(url);
    if (u.password) u.password = "***";
    return u.toString();
  } catch {
    return "(unparseable DATABASE_URL)";
  }
}

async function ensureDatabase(): Promise<void> {
  const probe = new pg.Client({ connectionString: DATABASE_URL });
  try {
    await probe.connect();
    await probe.end();
    return;
  } catch (err) {
    await probe.end().catch(() => {});
    if ((err as { code?: string }).code !== "3D000") throw err; // 3D000 = database does not exist
  }
  const target = new URL(DATABASE_URL);
  const dbName = decodeURIComponent(target.pathname.slice(1));
  const adminUrl = new URL(DATABASE_URL);
  adminUrl.pathname = "/postgres";
  const admin = new pg.Client({ connectionString: adminUrl.toString() });
  await admin.connect();
  try {
    await admin.query(`CREATE DATABASE "${dbName.replaceAll('"', '""')}"`);
    log(`created database ${dbName}`);
  } finally {
    await admin.end();
  }
}

async function prepareDatabase(pool: pg.Pool): Promise<void> {
  const wal = await pool.query<{ wal_level: string }>("SHOW wal_level");
  if (wal.rows[0]?.wal_level !== "logical") {
    throw new DemoError(
      `Postgres has wal_level = ${wal.rows[0]?.wal_level}, but logical replication needs wal_level = logical.\n` +
        `  Fix: run  ALTER SYSTEM SET wal_level = logical;  as a superuser, then restart Postgres.`
    );
  }
  await pool.query(SCHEMA);
  const count = await pool.query<{ n: number }>("SELECT count(*)::int AS n FROM todos");
  if (count.rows[0]?.n === 0) {
    for (const title of SEED.toReversed()) {
      await pool.query(
        "INSERT INTO todos (id, title, completed, created_by) VALUES ($1, $2, $3, 'seed')",
        [randomUUID(), title, title === SEED.at(-1)]
      );
    }
  }
}

/**
 * The demo keeps no sync state between runs: electric-ts gets a fresh storage
 * directory each time, and the replication slot is dropped on the way out so a
 * stopped demo never makes your Postgres retain WAL.
 */
async function dropReplicationObjects(pool: pg.Pool): Promise<void> {
  try {
    // A slot that is in use belongs to a sync service that is still running
    // (another copy of the demo, say). Its publication must be left alone too.
    const slot = await pool.query<{ active: boolean }>(
      "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
      [SLOT]
    );
    if (slot.rows[0]?.active) return;
    if (slot.rows.length > 0) await pool.query("SELECT pg_drop_replication_slot($1)", [SLOT]);
    await pool.query(`DROP PUBLICATION IF EXISTS "${PUBLICATION.replaceAll('"', '""')}"`);
  } catch (err) {
    log(`could not clean up replication slot ${SLOT}: ${(err as Error).message}`);
  }
}

/** Refuses to start next to a sync service that already holds the demo's slot. */
async function assertSlotIsFree(pool: pg.Pool): Promise<void> {
  const slot = await pool.query(
    "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 AND active",
    [SLOT]
  );
  if (slot.rows.length > 0) {
    throw new DemoError(
      `Replication slot ${SLOT} is in use, so the demo is probably already running against this Postgres.\n` +
        `  Stop the other copy, or give this one its own names:\n` +
        `  ELECTRIC_REPLICATION_SLOT=demo2_slot ELECTRIC_PUBLICATION_NAME=demo2_pub PORT=4100 ELECTRIC_PORT=4101 npm run demo`
    );
  }
}

// ---------------------------------------------------------------------------
// electric-ts: run the sync service from this repo as a child process
// ---------------------------------------------------------------------------

interface Electric {
  url: string;
  secret: string | undefined;
  stop(): Promise<void>;
}

/**
 * Stops the child and waits for it to exit. Set as soon as the child is
 * spawned, so a shutdown that arrives while it is still starting can stop it
 * before the replication slot is dropped (an active slot cannot be dropped).
 */
let stopElectricChild: (() => Promise<void>) | undefined;

/** Parks a startup step once shutdown has begun; shutdown() ends the process. */
const never = () => new Promise<never>(() => {});

async function startElectric(): Promise<Electric> {
  if (EXTERNAL_ELECTRIC_URL) {
    return {
      url: EXTERNAL_ELECTRIC_URL,
      secret: process.env.ELECTRIC_SECRET,
      async stop() {},
    };
  }

  if (shuttingDown) return never();

  // The secret stays on the server: the browser only ever talks to /api/shape.
  const secret = randomBytes(24).toString("hex");
  const storageDir = mkdtempSync(path.join(tmpdir(), "electric-ts-demo-"));
  const url = `http://127.0.0.1:${ELECTRIC_PORT}`;

  const child: ChildProcess = spawn(
    process.execPath,
    [path.join(REPO_ROOT, "src/cli.ts")],
    {
      cwd: HERE,
      stdio: ["ignore", "pipe", "pipe"],
      env: {
        ...process.env,
        DATABASE_URL,
        ELECTRIC_SECRET: secret,
        ELECTRIC_INSECURE: "false",
        ELECTRIC_STORAGE_DIR: storageDir,
        ELECTRIC_REPLICATION_SLOT: SLOT,
        ELECTRIC_PUBLICATION_NAME: PUBLICATION,
        ELECTRIC_PORT: String(ELECTRIC_PORT),
        PORT: String(ELECTRIC_PORT),
        HOST: "127.0.0.1",
      },
    }
  );

  // Safety net: never leave the sync service running after this process is gone.
  process.once("exit", () => child.kill("SIGKILL"));

  const verbose = process.env.DEMO_VERBOSE === "1";
  const tail: string[] = [];
  const onOutput = (chunk: Buffer) => {
    for (const line of chunk.toString("utf8").split("\n")) {
      if (!line.trim()) continue;
      tail.push(line);
      if (tail.length > 20) tail.shift();
      if (verbose) console.log(`\x1b[2m[electric-ts] ${line}\x1b[0m`);
    }
  };
  child.stdout?.on("data", onOutput);
  child.stderr?.on("data", onOutput);

  let exited = false;
  const exit = new Promise<void>((resolve) => {
    child.once("exit", () => {
      exited = true;
      resolve();
    });
  });

  const stop = async () => {
    if (!exited) {
      child.kill("SIGTERM");
      const killTimer = setTimeout(() => child.kill("SIGKILL"), 5000);
      await exit;
      clearTimeout(killTimer);
    }
    rmSync(storageDir, { recursive: true, force: true });
  };
  stopElectricChild = stop;

  // Wait until replication is connected.
  const deadline = Date.now() + 30_000;
  for (;;) {
    if (shuttingDown) return never();
    if (exited) {
      rmSync(storageDir, { recursive: true, force: true });
      throw new DemoError(
        tail.some((line) => line.includes("EADDRINUSE"))
          ? `Port ${ELECTRIC_PORT} (for electric-ts) is already in use. Pick another, for example: ELECTRIC_PORT=4101 npm run demo`
          : `electric-ts exited while starting. Its last output:\n  ${tail.join("\n  ")}`
      );
    }
    try {
      const res = await fetch(`${url}/v1/health`, { signal: AbortSignal.timeout(1000) });
      await res.body?.cancel();
      if (res.ok) break;
    } catch {
      // not listening yet
    }
    if (Date.now() > deadline) {
      await stop();
      throw new DemoError(
        `electric-ts did not become healthy within 30 s. Its last output:\n  ${tail.join("\n  ")}`
      );
    }
    await new Promise((r) => setTimeout(r, 100));
  }

  child.once("exit", (code) => {
    if (!shuttingDown) {
      console.error(`electric-ts exited unexpectedly (code ${code}). Last output:\n  ${tail.join("\n  ")}`);
      void shutdown(1);
    }
  });

  return { url, secret, stop };
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

class DemoError extends Error {}

class HttpError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

function log(message: string): void {
  console.log(`\x1b[2m${message}\x1b[0m`);
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "content-length": Buffer.byteLength(payload),
    "cache-control": "no-store",
  });
  res.end(payload);
}

async function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += (chunk as Buffer).length;
    if (size > MAX_BODY_BYTES) throw new HttpError(413, "Request body is too large");
    chunks.push(chunk as Buffer);
  }
  if (size === 0) return {};
  try {
    const parsed: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
  } catch {
    // fall through
  }
  throw new HttpError(400, "Request body must be a JSON object");
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function parseTitle(value: unknown): string {
  if (typeof value !== "string") throw new HttpError(400, "title must be a string");
  const title = value.trim();
  if (title.length === 0) throw new HttpError(400, "title must not be empty");
  if (title.length > MAX_TITLE) throw new HttpError(400, `title must be at most ${MAX_TITLE} characters`);
  return title;
}

function parseId(value: unknown): string {
  if (typeof value !== "string" || !UUID_RE.test(value)) throw new HttpError(400, "id must be a UUID");
  return value.toLowerCase();
}

// ---------------------------------------------------------------------------
// Writes: plain SQL. Each one returns the Postgres transaction id, which the
// client uses to tell when that exact write has come back through the sync
// stream (the stream's change messages carry `headers.txids`).
// ---------------------------------------------------------------------------

async function write(
  pool: pg.Pool,
  sql: string,
  params: unknown[] = []
): Promise<{ txid: number; rowCount: number }> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const result = await client.query(sql, params);
    const tx = await client.query<{ txid: string }>(
      "SELECT pg_current_xact_id()::xid::text AS txid"
    );
    await client.query("COMMIT");
    return { txid: Number(tx.rows[0]!.txid), rowCount: result.rowCount ?? 0 };
  } catch (err) {
    await client.query("ROLLBACK").catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Canned statements for the "psql" pane of the split view. They stand in for
 * any other writer to your database: a cron job, an admin tool, another
 * service. The sync engine reads the WAL, so it does not care who wrote.
 */
const SQL_PRESETS: Record<string, { label: string; sql: string }> = {
  insert: {
    label: "INSERT a row",
    sql: "INSERT INTO todos (id, title) VALUES (gen_random_uuid(), 'Hello from psql at ' || to_char(clock_timestamp(), 'HH24:MI:SS'))",
  },
  "complete-all": {
    label: "UPDATE every row",
    sql: "UPDATE todos SET completed = NOT (SELECT bool_and(completed) FROM todos)",
  },
  "delete-completed": {
    label: "DELETE completed",
    sql: "DELETE FROM todos WHERE completed",
  },
};

async function handleApi(
  pool: pg.Pool,
  electric: Electric,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL
): Promise<void> {
  const method = req.method ?? "GET";
  const segments = url.pathname.split("/").filter(Boolean); // ["api", ...]

  if (segments[1] === "shape" && segments.length === 2 && method === "GET") {
    return proxyShape(electric, req, res, url);
  }

  if (segments[1] === "todos") {
    if (segments.length === 2 && method === "POST") {
      const body = await readJson(req);
      const id = body.id === undefined ? randomUUID() : parseId(body.id);
      const title = parseTitle(body.title);
      const createdBy =
        typeof body.created_by === "string" && body.created_by.trim()
          ? body.created_by.trim().slice(0, 40)
          : "anonymous";
      const { txid } = await write(
        pool,
        "INSERT INTO todos (id, title, created_by) VALUES ($1, $2, $3)",
        [id, title, createdBy]
      );
      return sendJson(res, 201, { id, txid });
    }

    if (segments.length === 3 && segments[2] === "clear-completed" && method === "POST") {
      const { txid, rowCount } = await write(pool, "DELETE FROM todos WHERE completed");
      return sendJson(res, 200, { txid, deleted: rowCount });
    }

    if (segments.length === 3 && method === "PATCH") {
      const id = parseId(segments[2]);
      const body = await readJson(req);
      const title = body.title === undefined ? null : parseTitle(body.title);
      if (body.completed !== undefined && typeof body.completed !== "boolean") {
        throw new HttpError(400, "completed must be a boolean");
      }
      const completed = (body.completed as boolean | undefined) ?? null;
      if (title === null && completed === null) {
        throw new HttpError(400, "Nothing to update: send title and/or completed");
      }
      const { txid, rowCount } = await write(
        pool,
        "UPDATE todos SET title = COALESCE($2, title), completed = COALESCE($3, completed) WHERE id = $1",
        [id, title, completed]
      );
      if (rowCount === 0) throw new HttpError(404, "No such todo");
      return sendJson(res, 200, { id, txid });
    }

    if (segments.length === 3 && method === "DELETE") {
      const id = parseId(segments[2]);
      const { txid } = await write(pool, "DELETE FROM todos WHERE id = $1", [id]);
      return sendJson(res, 200, { id, txid });
    }
  }

  if (segments[1] === "sql") {
    if (segments.length === 2 && method === "GET") {
      return sendJson(res, 200, {
        database: decodeURIComponent(new URL(DATABASE_URL).pathname.slice(1)),
        statements: Object.entries(SQL_PRESETS).map(([id, p]) => ({ id, ...p })),
      });
    }
    if (segments.length === 3 && method === "POST") {
      const preset = SQL_PRESETS[segments[2]!];
      if (!preset) throw new HttpError(404, "No such statement");
      const { txid, rowCount } = await write(pool, preset.sql);
      return sendJson(res, 200, { txid, rowCount, sql: preset.sql });
    }
  }

  throw new HttpError(404, "Not found");
}

// ---------------------------------------------------------------------------
// Reads: proxy the shape request to electric-ts. This is where a real app
// decides what each user may sync. The browser cannot pick the table or the
// WHERE clause; the server sets them (and adds the secret).
// ---------------------------------------------------------------------------

async function proxyShape(
  electric: Electric,
  req: IncomingMessage,
  res: ServerResponse,
  url: URL
): Promise<void> {
  const origin = new URL("/v1/shape", electric.url);
  for (const [key, value] of url.searchParams) {
    if (ELECTRIC_PROTOCOL_QUERY_PARAMS.includes(key)) origin.searchParams.set(key, value);
  }
  origin.searchParams.set("table", "todos");
  // A real app would scope rows here, for example:
  //   origin.searchParams.set("where", "org_id = $1");
  //   origin.searchParams.set("params[1]", session.orgId);

  const abort = new AbortController();
  res.on("close", () => abort.abort());

  let upstream: Response;
  try {
    upstream = await fetch(origin, {
      signal: abort.signal,
      headers: electric.secret ? { authorization: `Bearer ${electric.secret}` } : {},
    });
  } catch (err) {
    if (abort.signal.aborted) return;
    throw new HttpError(502, `Sync service is unreachable: ${(err as Error).message}`);
  }

  const headers: Record<string, string> = {};
  upstream.headers.forEach((value, key) => {
    // fetch() already decompressed the body, so these two no longer describe it.
    if (key === "content-encoding" || key === "content-length") return;
    headers[key] = value;
  });
  res.writeHead(upstream.status, headers);
  if (!upstream.body) {
    res.end();
    return;
  }
  Readable.fromWeb(upstream.body as import("node:stream/web").ReadableStream)
    .on("error", () => res.destroy())
    .pipe(res);
}

// ---------------------------------------------------------------------------
// Static files (no bundler: the browser loads ES modules directly)
// ---------------------------------------------------------------------------

const MIME: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".mjs": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".svg": "image/svg+xml",
  ".png": "image/png",
  ".map": "application/json",
};

const CLIENT_BUNDLE = path.join(
  HERE,
  "node_modules/@electric-sql/client/dist/index.browser.mjs"
);

function serveStatic(res: ServerResponse, pathname: string): void {
  let file: string;
  if (pathname === "/vendor/electric-client.js") {
    file = CLIENT_BUNDLE;
  } else {
    const rel = pathname === "/" ? "index.html" : pathname === "/split" ? "split.html" : pathname.slice(1);
    file = path.resolve(PUBLIC_DIR, rel);
    if (file !== PUBLIC_DIR && !file.startsWith(PUBLIC_DIR + path.sep)) {
      throw new HttpError(404, "Not found");
    }
  }
  if (!existsSync(file) || !statSync(file).isFile()) throw new HttpError(404, "Not found");
  res.writeHead(200, {
    "content-type": MIME[path.extname(file)] ?? "application/octet-stream",
    "cache-control": "no-cache",
  });
  createReadStream(file).pipe(res);
}

// ---------------------------------------------------------------------------
// Boot
// ---------------------------------------------------------------------------

let shuttingDown = false;
let shutdown: (code: number) => Promise<void> = async (code) => process.exit(code);

async function main(): Promise<void> {
  try {
    await ensureDatabase();
  } catch (err) {
    if (err instanceof DemoError) throw err;
    throw new DemoError(
      `Could not connect to Postgres at ${redact(DATABASE_URL)}\n  ${(err as Error).message}\n` +
        `  Set DATABASE_URL to a Postgres you can reach (the user needs CREATE and REPLICATION rights).`
    );
  }

  const pool = new pg.Pool({ connectionString: DATABASE_URL, max: 5 });
  pool.on("error", () => {}); // idle connection errors are retried on next use
  await prepareDatabase(pool);

  let electric: Electric | undefined;

  const server = http.createServer((req, res) => {
    void (async () => {
      try {
        let url: URL;
        try {
          // Only the path and query matter, so the Host header is never parsed.
          url = new URL(req.url ?? "/", "http://localhost");
        } catch {
          throw new HttpError(400, "Malformed request URL");
        }
        if (url.pathname.startsWith("/api/")) {
          if (!electric) throw new HttpError(503, "The demo is still starting");
          await handleApi(pool, electric, req, res, url);
        } else if (req.method === "GET" || req.method === "HEAD") {
          serveStatic(res, url.pathname);
        } else {
          throw new HttpError(405, "Method not allowed");
        }
      } catch (err) {
        if (res.headersSent) {
          res.destroy();
          return;
        }
        if (err instanceof HttpError) {
          sendJson(res, err.status, { error: err.message });
        } else if ((err as { code?: string }).code === "23505") {
          sendJson(res, 409, { error: "A todo with that id already exists" });
        } else {
          console.error(err);
          sendJson(res, 500, { error: "Internal error" });
        }
      }
    })();
  });

  // Claim the web port first, so a busy port fails before anything else starts.
  try {
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(PORT, HOST, resolve);
    });
  } catch (err) {
    await pool.end().catch(() => {});
    throw new DemoError(
      (err as NodeJS.ErrnoException).code === "EADDRINUSE"
        ? `Port ${PORT} is already in use. Pick another, for example: PORT=4100 npm run demo`
        : (err as Error).message
    );
  }

  shutdown = async (code: number) => {
    if (shuttingDown) return;
    shuttingDown = true;
    log("\nstopping…");
    server.close();
    server.closeAllConnections();
    await stopElectricChild?.().catch(() => {});
    if (!EXTERNAL_ELECTRIC_URL) await dropReplicationObjects(pool);
    await pool.end().catch(() => {});
    process.exit(code);
  };
  process.on("SIGINT", () => void shutdown(0));
  process.on("SIGTERM", () => void shutdown(0));

  try {
    if (!EXTERNAL_ELECTRIC_URL) {
      await assertSlotIsFree(pool);
      await dropReplicationObjects(pool); // left over from a crashed run
    }
    electric = await startElectric();
  } catch (err) {
    shuttingDown = true;
    server.close();
    server.closeAllConnections();
    await pool.end().catch(() => {});
    throw err;
  }

  const bold = (s: string) => `\x1b[1m${s}\x1b[0m`;
  console.log(
    [
      "",
      `  ${bold("electric-ts todo demo")}`,
      "",
      `  App          ${bold(`http://localhost:${PORT}`)}`,
      `  Split view   ${bold(`http://localhost:${PORT}/split`)}   two clients and a psql pane side by side`,
      "",
      `  Postgres     ${redact(DATABASE_URL)}`,
      `  Sync         ${electric.url}  (electric-ts${EXTERNAL_ELECTRIC_URL ? ", external" : ""})`,
      "",
      "  Ctrl+C stops the demo and drops its replication slot.",
      "",
    ].join("\n")
  );
}

main().catch((err: unknown) => {
  if (err instanceof DemoError) {
    console.error(`\n${err.message}\n`);
  } else {
    console.error(err);
  }
  process.exit(1);
});
