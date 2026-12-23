/**
 * Shared local sync stack bootstrapper used by both `npm run dev` and `npm test`.
 *
 * 1. Connects to `DATABASE_URL` (or local Postgres on `127.0.0.1:5432`) if reachable;
 *    otherwise starts `EmbeddedTodosPgServer` (`node:sqlite` + Postgres v3 TCP wire)
 *    so the example works out-of-the-box with zero external setup.
 * 2. Seeds `public.todos` with initial tasks if empty.
 * 3. Starts the local `slipstream-ts` sync engine (`startServer`).
 */

import { mkdirSync } from "node:fs";
import net from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { startServer, type RunningSlipstreamServer } from "slipstream-ts/server";
import config from "../slipstream.config.ts";
import { closePrisma } from "../src/lib/prisma.ts";
import { ensureAndSeedTodos } from "../src/lib/seed.ts";
import { EmbeddedTodosPgServer } from "./embedded-pg.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const EXAMPLE_ROOT = path.resolve(__dirname, "..");

async function canReachTcp(host: string, port: number, timeoutMs = 600): Promise<boolean> {
  return new Promise<boolean>((resolve) => {
    const sock = net.createConnection({ host, port });
    const done = (ok: boolean) => {
      sock.removeAllListeners();
      sock.destroy();
      resolve(ok);
    };
    sock.setTimeout(timeoutMs);
    sock.once("connect", () => done(true));
    sock.once("timeout", () => done(false));
    sock.once("error", () => done(false));
  });
}

export interface LocalSyncStackOptions {
  slipstreamPort?: number;
  nextPort?: number;
  inMemory?: boolean;
  forceEmbeddedPg?: boolean;
  dataDir?: string;
}

export interface RunningLocalSyncStack {
  databaseUrl: string;
  slipstreamUrl: string;
  mode: "postgres" | "embedded";
  slipstream: RunningSlipstreamServer;
  stop(): Promise<void>;
}

async function isPortFree(port: number): Promise<boolean> {
  const [v4, v6] = await Promise.all([
    canReachTcp("127.0.0.1", port, 150),
    canReachTcp("::1", port, 150),
  ]);
  return !v4 && !v6;
}

export async function findAvailablePort(
  startPort: number,
  excludePort?: number
): Promise<number> {
  for (let p = startPort; p < startPort + 25; p++) {
    if (p === excludePort) continue;
    if (await isPortFree(p)) return p;
  }
  return 0;
}

export async function startLocalSyncStack(
  options: LocalSyncStackOptions = {}
): Promise<RunningLocalSyncStack> {
  const slipstreamPort =
    options.slipstreamPort ??
    (process.env.SLIPSTREAM_PORT
      ? Number(process.env.SLIPSTREAM_PORT)
      : await findAvailablePort(3001, options.nextPort));
  const port = options.nextPort ?? 3000;
  const cors = { origins: [`http://localhost:${port}`, `http://127.0.0.1:${port}`] };
  const dataDir = options.dataDir ?? path.join(EXAMPLE_ROOT, "data");
  if (!options.inMemory) {
    mkdirSync(dataDir, { recursive: true });
  }

  const shapesSqlitePath = options.inMemory
    ? ":memory:"
    : path.join(dataDir, "shapes.sqlite");

  const envDbUrl = process.env.DATABASE_URL;
  let useRealPostgres = false;
  let databaseUrl =
    envDbUrl ?? "postgresql://postgres:password@127.0.0.1:5432/electric";

  if (!options.forceEmbeddedPg) {
    if (envDbUrl) {
      useRealPostgres = true;
    } else if (await canReachTcp("127.0.0.1", 5432)) {
      useRealPostgres = true;
    }
  }

  let embeddedPg: EmbeddedTodosPgServer | null = null;
  let slipstream: RunningSlipstreamServer;

  if (useRealPostgres) {
    process.env.DATABASE_URL = databaseUrl;
    await ensureAndSeedTodos(false);

    slipstream = await startServer({
      port: slipstreamPort,
      auth: config,
      cors,
      hostname: "127.0.0.1",
      databaseUrl,
      sqlitePath: shapesSqlitePath,
      slotName:
        process.env.SLIPSTREAM_REPLICATION_SLOT ?? "slipstream_nextjs_todos_slot",
      publicationName:
        process.env.SLIPSTREAM_PUBLICATION_NAME ??
        "slipstream_nextjs_todos_pub",
      createSlotIfMissing: true,
    });
  } else {
    const embeddedDbPath = options.inMemory
      ? ":memory:"
      : path.join(dataDir, "todos-pg.sqlite");
    embeddedPg = new EmbeddedTodosPgServer(embeddedDbPath);
    await embeddedPg.start(0);
    databaseUrl = embeddedPg.connectionUrl;
    process.env.DATABASE_URL = databaseUrl;

    slipstream = await startServer({
      port: slipstreamPort,
      auth: config,
      cors,
      hostname: "127.0.0.1",
      sqlitePath: shapesSqlitePath,
      snapshotProvider: embeddedPg.snapshotProvider,
    });

    embeddedPg.onTransaction(async (tx) => {
      await slipstream.shapeManager.applyTransaction(tx);
    });

    await ensureAndSeedTodos(false);
  }

  return {
    databaseUrl,
    slipstreamUrl: slipstream.url,
    mode: useRealPostgres ? "postgres" : "embedded",
    slipstream,
    async stop() {
      await closePrisma();
      await slipstream.stop();
      if (embeddedPg) {
        await embeddedPg.stop();
      }
    },
  };
}
