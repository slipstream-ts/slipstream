/**
 * Issue #147: two instances of one deployment, each with storage of its own. B serves
 * from the slot; A comes back on storage older than the slot. A must not drop its
 * shapes (and with them tables from the publication B reads) before it holds the slot.
 * It resets only once it takes the slot over, and then its old clients refetch.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { startServer, type RunningSlipstreamServer } from "../src/http/server.ts";
import { PostgresWireClient } from "../src/pg/wire.ts";
import { LIVE_PG_URL, probeLivePostgres } from "./live-pg.ts";

const pgAvailable = await probeLivePostgres();
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe("a second instance on old storage waits for the slot before resetting (#147)", { skip: !pgAvailable }, () => {
  const tag = Date.now().toString(36);
  const table = `second_inst_${tag}`;
  const slotName = `ets_second_${tag}`;
  const pubName = `ets_second_${tag}`;
  let admin: PostgresWireClient;
  let dir: string;
  const logLines: string[] = [];
  const origError = console.error;

  before(async () => {
    admin = PostgresWireClient.fromUrl(LIVE_PG_URL, false);
    await admin.connect();
    dir = mkdtempSync(path.join(tmpdir(), "second-inst-"));
    await admin.query(`CREATE TABLE ${table} (id int PRIMARY KEY, n int NOT NULL);
      INSERT INTO ${table} SELECT g, g FROM generate_series(1, 20) g`);
    console.error = (...args: unknown[]) => {
      logLines.push(args.map(String).join(" "));
    };
  });

  after(async () => {
    console.error = origError;
    for (let i = 0; i < 100; i++) {
      const r = await admin.query(`SELECT active FROM pg_replication_slots WHERE slot_name = '${slotName}'`);
      if (r[0]?.rows[0]?.active !== "t") break;
      await sleep(50);
    }
    await admin.query(`SELECT pg_drop_replication_slot('${slotName}')`).catch(() => {});
    await admin.query(`DROP PUBLICATION IF EXISTS "${pubName}"`).catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS ${table}`).catch(() => {});
    await admin.query(`DROP TABLE IF EXISTS ${table}_noise`).catch(() => {});
    await admin.close().catch(() => {});
    rmSync(dir, { recursive: true, force: true });
  });

  const start = (name: string) =>
    startServer({
      port: 0,
      hostname: "127.0.0.1",
      databaseUrl: LIVE_PG_URL,
      sqlitePath: path.join(dir, `${name}.sqlite`),
      slotName,
      publicationName: pubName,
      livePollTimeoutMs: 300,
      initialConnectTimeoutMs: 1_000,
    });

  const base = (s: RunningSlipstreamServer) => s.url.replace(/\/$/, "");

  async function waitHealthy(s: RunningSlipstreamServer, ms = 15_000): Promise<void> {
    const deadline = Date.now() + ms;
    while (Date.now() < deadline) {
      const res = await fetch(`${base(s)}/v1/health`).catch(() => null);
      await res?.arrayBuffer();
      if (res?.ok) return;
      await sleep(50);
    }
    throw new Error("server never became healthy");
  }

  type Mirror = { handle: string; offset: string; ids: Set<string> };

  async function readAll(s: RunningSlipstreamServer): Promise<Mirror> {
    let offset = "-1";
    let handle = "";
    const ids = new Set<string>();
    for (;;) {
      const res = await fetch(`${base(s)}/v1/shape?table=${table}&offset=${offset}${handle ? `&handle=${handle}` : ""}`);
      assert.equal(res.status, 200, await res.clone().text());
      for (const m of (await res.json()) as Array<{ value?: { id: string }; headers: { operation?: string } }>) {
        if (m.headers.operation === "delete") ids.delete(String(m.value!.id));
        else if (m.value) ids.add(String(m.value.id));
      }
      handle = res.headers.get("electric-handle")!;
      offset = res.headers.get("electric-offset")!;
      if (res.headers.get("electric-up-to-date") !== null) return { handle, offset, ids };
    }
  }

  /** Follows until `id` arrives or time runs out; returns the last status. */
  async function followUntil(s: RunningSlipstreamServer, m: Mirror, id: string, ms = 8_000): Promise<number> {
    const deadline = Date.now() + ms;
    while (Date.now() < deadline && !m.ids.has(id)) {
      const res = await fetch(`${base(s)}/v1/shape?table=${table}&handle=${m.handle}&offset=${m.offset}&live=true`);
      if (res.status !== 200) {
        await res.arrayBuffer();
        return res.status;
      }
      for (const msg of (await res.json()) as Array<{ value?: { id: string }; headers: { operation?: string } }>) {
        if (msg.headers.operation === "delete") m.ids.delete(String(msg.value!.id));
        else if (msg.value) m.ids.add(String(msg.value.id));
      }
      m.offset = res.headers.get("electric-offset") ?? m.offset;
    }
    return 200;
  }

  async function published(): Promise<boolean> {
    const r = await admin.query(
      `SELECT 1 FROM pg_publication_tables WHERE pubname = '${pubName}' AND tablename = '${table}'`
    );
    return (r[0]?.rows.length ?? 0) > 0;
  }

  it("leaves the serving instance's publication alone, then resets on takeover", { timeout: 60_000 }, async () => {
    let a: RunningSlipstreamServer | null = await start("a");
    let b: RunningSlipstreamServer | null = null;
    try {
      await waitHealthy(a);
      const onA = await readAll(a);
      assert.equal(onA.ids.size, 20);
      await a.stop();
      a = null;

      b = await start("b");
      await waitHealthy(b);
      const onB = await readAll(b);
      await admin.query(`INSERT INTO ${table} VALUES (21, 21)`);
      assert.equal(await followUntil(b, onB, "21"), 200);
      assert.ok(onB.ids.has("21"), "B follows the slot");

      // A returns on its old storage: its position is behind the slot B moved on.
      const linesBefore = logLines.length;
      a = await start("a");
      await sleep(1_500);
      const aHealth = await fetch(`${base(a)}/v1/health`);
      await aHealth.arrayBuffer();
      assert.notEqual(aHealth.status, 200, "A waits for the slot");
      assert.ok(await published(), "the table B serves is still published");
      assert.ok(
        !logLines.slice(linesBefore).some((l) => l.includes("dropped them so clients refetch")),
        "A does not reset before it holds the slot"
      );

      await admin.query(`INSERT INTO ${table} VALUES (22, 22)`);
      assert.equal(await followUntil(b, onB, "22"), 200);
      assert.ok(onB.ids.has("22"), "B keeps getting changes while A waits");
      const fresh = await readAll(b);
      assert.equal(fresh.ids.size, 22, "a new client on B is right");

      // B goes away; A takes the slot, and only now resets.
      await b.stop();
      b = null;
      await waitHealthy(a);
      assert.equal(
        logLines.slice(linesBefore).filter((l) => l.includes("dropped them so clients refetch")).length,
        1,
        "A resets once, after taking the slot"
      );
      const stale = await fetch(`${base(a)}/v1/shape?table=${table}&handle=${onA.handle}&offset=${onA.offset}`);
      await stale.arrayBuffer();
      assert.equal(stale.status, 409, "A's old clients refetch");
      const onA2 = await readAll(a);
      assert.equal(onA2.ids.size, 22);
      await admin.query(`INSERT INTO ${table} VALUES (23, 23)`);
      assert.equal(await followUntil(a, onA2, "23"), 200);
      assert.ok(onA2.ids.has("23"), "A follows the slot after the takeover");
    } finally {
      await b?.stop().catch(() => {});
      await a?.stop().catch(() => {});
    }
  });
  it("an instance that loses the slot on a reconnect leaves the new holder alone", { timeout: 60_000 }, async () => {
    let a: RunningSlipstreamServer | null = null;
    let b: RunningSlipstreamServer | null = null;
    try {
      a = await start("ra");
      await waitHealthy(a);
      const onA = await readAll(a);
      b = await start("rb");
      await sleep(500);
      // Writes elsewhere in the database move the slot past the position B recorded
      // when it started (A confirms idle keepalive positions). B has nothing stored,
      // so taking the slot over must not log a reset.
      await admin.query(`CREATE TABLE ${table}_noise (id serial PRIMARY KEY)`);
      for (let i = 0; i < 20; i++) await admin.query(`INSERT INTO ${table}_noise DEFAULT VALUES`);
      await sleep(2_500);

      // Cut the serving connection until B wins the race for the slot.
      const linesBefore = logLines.length;
      let bHolds = false;
      for (let i = 0; i < 20 && !bHolds; i++) {
        await admin.query(
          `SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '${slotName}' AND active_pid IS NOT NULL`
        );
        await sleep(600);
        const res = await fetch(`${base(b)}/v1/health`).catch(() => null);
        await res?.arrayBuffer();
        bHolds = res?.ok ?? false;
      }
      assert.ok(bHolds, "B took the slot on a reconnect");

      // B confirms past A's position; A keeps retrying and must not reset.
      const onB = await readAll(b);
      await admin.query(`INSERT INTO ${table} SELECT g, g FROM generate_series(100, 104) g`);
      assert.equal(await followUntil(b, onB, "104"), 200);
      await sleep(1_500);
      assert.ok(await published(), "the table B serves is still published");
      assert.ok(
        !logLines.slice(linesBefore).some((l) => l.includes("dropped them so clients refetch")),
        "A does not reset while B holds the slot"
      );
      await admin.query(`INSERT INTO ${table} VALUES (105, 105)`);
      assert.equal(await followUntil(b, onB, "105"), 200);
      assert.ok(onB.ids.has("105"), "B keeps getting changes");

      // B goes away; A takes the slot back, resets once, and its old clients refetch.
      await b.stop();
      b = null;
      await waitHealthy(a);
      for (let i = 0; i < 40; i++) {
        if (logLines.slice(linesBefore).some((l) => l.includes("dropped them so clients refetch"))) break;
        await sleep(50);
      }
      const stale = await fetch(`${base(a)}/v1/shape?table=${table}&handle=${onA.handle}&offset=${onA.offset}`);
      await stale.arrayBuffer();
      assert.equal(stale.status, 409, "A's old clients refetch");
      const onA2 = await readAll(a);
      assert.ok(onA2.ids.has("105"));
    } finally {
      await b?.stop().catch(() => {});
      await a?.stop().catch(() => {});
    }
  });
});
