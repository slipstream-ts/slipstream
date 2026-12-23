/**
 * The policy also holds for changes that arrive after the first sync.
 *
 * The first snapshot is filtered by Postgres. Every later change is filtered by this
 * server's own evaluator as it reads the replication stream, which is a second,
 * separate implementation of the same policy. These tests write to the database while
 * a tenant follows a shape (long-poll and SSE) and a live query, then search everything
 * the tenant received.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { asUser, findLeak, Fixture } from "./fixtures.ts";
import { brief, messagesOf, openAdmin, qs, request, TargetServer, type ShapeMessage } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

/** Follows one `/v1/shape` or `/v1/query` log for one caller, keeping every byte received. */
class Follower {
  handle = "";
  offset = "-1";
  cursor = "";
  /** Raw bytes of every response, for the leak oracle. */
  transcript = "";
  readonly messages: ShapeMessage[] = [];
  private readonly port: number;
  private readonly route: string;
  private readonly params: Record<string, string>;
  private readonly headers: Record<string, string>;

  constructor(port: number, route: string, params: Record<string, string>, org: number) {
    this.port = port;
    this.route = route;
    this.params = params;
    this.headers = asUser(org);
  }

  private async fetchOnce(live: boolean): Promise<boolean> {
    const params: Record<string, string> = { ...this.params, offset: this.offset };
    if (this.handle) params.handle = this.handle;
    if (live) params.live = "true";
    if (live && this.cursor) params.cursor = this.cursor;
    const res = await request(this.port, `${this.route}?${qs(params)}`, { headers: this.headers, timeoutMs: 30_000 });
    this.transcript += `${res.raw}\n`;
    assert.ok(res.status === 200 || res.status === 204, `follower got ${res.status}: ${brief(res.body)}`);
    this.handle = res.headers["electric-handle"] ?? this.handle;
    this.offset = res.headers["electric-offset"] ?? this.offset;
    this.cursor = res.headers["electric-cursor"] ?? this.cursor;
    this.messages.push(...messagesOf(res));
    return "electric-up-to-date" in res.headers;
  }

  /** Reads until the server says the log is fully consumed. */
  async catchUp(): Promise<void> {
    for (let i = 0; i < 50; i++) if (await this.fetchOnce(false)) return;
    throw new Error("the follower never reached up-to-date");
  }

  /** Long-polls until a message satisfying `seen` has arrived. */
  async until(seen: (m: ShapeMessage) => boolean, what: string): Promise<void> {
    const deadline = Date.now() + 30_000;
    while (!this.messages.some(seen)) {
      if (Date.now() > deadline) throw new Error(`the follower never received ${what}`);
      await this.fetchOnce(true);
    }
  }

  operationsFor(id: number): string[] {
    return this.messages
      .filter((m) => m.value !== undefined && String(m.value.id) === String(id))
      .map((m) => String(m.headers.operation));
  }
}

describe("the policy holds for live changes", { skip: !pgAvailable }, () => {
  const ME = 1;
  let admin: PostgresWireClient;
  let fx: Fixture;
  let server: TargetServer;
  let authDir: string;

  before(async () => {
    admin = await openAdmin();
    fx = new Fixture();
    await fx.create(admin);
    authDir = fs.mkdtempSync(path.join(os.tmpdir(), "slipstream-sec-auth-"));
    server = await TargetServer.start({ env: { SLIPSTREAM_CONFIG: fx.writeAuthFile(authDir) } });
  });

  after(async () => {
    await server?.stop();
    if (admin) {
      await server?.dropReplicationObjects(admin);
      await fx.drop(admin);
      await admin.close().catch(() => {});
    }
    if (authDir) fs.rmSync(authDir, { recursive: true, force: true });
  });

  /**
   * One transaction per step. Each ends with a row the tenant is allowed to see
   * (a "sentinel"), so the follower has something to wait for even when the rest of
   * the transaction must stay invisible.
   */
  async function writeSteps(base: number): Promise<number[]> {
    const t = `"${fx.items}"`;
    const foreign = base + 1; // starts in org 0, moves into the tenant, then is deleted
    const own = base + 2; // starts in the tenant, moves out
    const sentinels = [base + 10, base + 11, base + 12, base + 13, base + 14];
    const row = (id: number, org: number) =>
      `(${id}, ${org}, 'ROWORG${org}N${id}', 'HIDDENCOL${id}', '{"h": "HIDDENCOLJ${id}"}')`;
    // 1. A row for another tenant and a row for this one, in one transaction.
    await admin.query(`BEGIN; INSERT INTO ${t} VALUES ${row(foreign, 0)}, ${row(own, ME)}, ${row(sentinels[0]!, ME)}; COMMIT`);
    // 2. The foreign row moves into the tenant.
    await admin.query(
      `BEGIN; UPDATE ${t} SET org = ${ME}, name = 'ROWORG${ME}N${foreign}' WHERE id = ${foreign}; INSERT INTO ${t} VALUES ${row(sentinels[1]!, ME)}; COMMIT`
    );
    // 3. The tenant's row moves out, and its new owner renames it.
    await admin.query(
      `BEGIN; UPDATE ${t} SET org = 2, name = 'ROWORG2N${own}' WHERE id = ${own}; INSERT INTO ${t} VALUES ${row(sentinels[2]!, ME)}; COMMIT`
    );
    // 4. Only hidden columns change, on a row the tenant can see and on one it cannot.
    await admin.query(
      `BEGIN; UPDATE ${t} SET hidden = 'HIDDENCOLCHANGED', j = '{"h": "HIDDENCOLJCHANGED"}' WHERE id IN (${foreign}, ${own}); INSERT INTO ${t} VALUES ${row(sentinels[3]!, ME)}; COMMIT`
    );
    // 5. Both rows are deleted.
    await admin.query(`BEGIN; DELETE FROM ${t} WHERE id IN (${foreign}, ${own}); INSERT INTO ${t} VALUES ${row(sentinels[4]!, ME)}; COMMIT`);
    return sentinels;
  }

  it("streams only the tenant's rows and visible columns through long-poll", async () => {
    const follower = new Follower(server.port, "/v1/shape", { table: fx.items }, ME);
    await follower.catchUp();
    const other = new Follower(server.port, "/v1/shape", { table: fx.items }, 2);
    await other.catchUp();

    const base = 1000;
    const sentinels = await writeSteps(base);
    const last = sentinels.at(-1)!;
    await follower.until((m) => String(m.value?.id) === String(last), "the last sentinel row");
    await other.until((m) => m.headers.operation === "delete" && String(m.value?.id) === String(base + 2), "the delete of the row that moved to org 2");

    assert.equal(findLeak(follower.transcript, ME), null, "tenant 1 received data outside its policy");
    assert.equal(findLeak(other.transcript, 2), null, "tenant 2 received data outside its policy");
    for (const message of follower.messages) {
      if (!message.value) continue;
      for (const column of Object.keys(message.value)) {
        assert.ok(["id", "org", "name"].includes(column), `a live message carried column ${column}`);
      }
    }
    // The row that moved in appears, the row that moved out disappears.
    assert.deepEqual(follower.operationsFor(base + 1).slice(0, 1), ["insert"]);
    assert.equal(follower.operationsFor(base + 1).at(-1), "delete");
    assert.equal(follower.operationsFor(base + 2)[0], "insert");
    assert.equal(follower.operationsFor(base + 2).at(-1), "delete");
    for (const id of sentinels) assert.deepEqual(follower.operationsFor(id), ["insert"]);
    // Tenant 2 sees the row only from the moment it owned it.
    assert.equal(other.operationsFor(base + 2)[0], "insert");
    assert.deepEqual(other.operationsFor(base + 1), []);
  });

  it("streams only the tenant's rows and visible columns through SSE", async () => {
    const follower = new Follower(server.port, "/v1/shape", { table: fx.items }, ME);
    await follower.catchUp();
    const sse = request(
      server.port,
      `/v1/shape?${qs({ table: fx.items, handle: follower.handle, offset: follower.offset, live: "true", live_sse: "true" })}`,
      { headers: asUser(ME), timeoutMs: 15_000, stopWhen: new RegExp(`ROWORG${ME}N2014`) }
    );
    const sentinels = await writeSteps(2000);
    assert.equal(sentinels.at(-1), 2014);
    const stream = await sse;
    assert.equal(stream.status, 200, brief(stream.body));
    assert.match(stream.raw, new RegExp(`ROWORG${ME}N${sentinels.at(-1)}`), "the SSE stream never delivered the last sentinel");
    assert.equal(findLeak(stream.raw, ME), null, "the SSE stream carried data outside the policy");
  });

  it("streams only the tenant's rows through a live query", async () => {
    const follower = new Follower(server.port, "/v1/query", { sql: `select id, org, name from ${fx.items}` }, ME);
    await follower.catchUp();
    const everything = new Follower(server.port, "/v1/query", { sql: `select * from ${fx.items}` }, ME);
    await everything.catchUp();
    const joined = new Follower(
      server.port,
      "/v1/query",
      { sql: `select i.id, i.name, d.body from ${fx.items} i join ${fx.docs} d on d.id = i.id` },
      ME
    );
    await joined.catchUp();

    const sentinels = await writeSteps(3000);
    const last = sentinels.at(-1)!;
    for (const f of [follower, everything]) {
      await f.until((m) => String(m.value?.id) === String(last), "the last sentinel row");
      assert.equal(findLeak(f.transcript, ME), null, "a live query delivered data outside the policy");
    }
    // The join has no row for the new ids (no matching doc); give it a doc for a foreign item
    // and for an own item, and wait for the own one.
    await admin.query(
      `BEGIN; INSERT INTO "${fx.docs}" VALUES (3, 0, 'DOCOWNER0N9003', 'HIDDENCOLNOTE9003') ON CONFLICT (id) DO UPDATE SET owner = 0, body = 'DOCOWNER0N9003';
       UPDATE "${fx.docs}" SET body = 'DOCOWNER${ME}N9001' WHERE id = 1; COMMIT`
    );
    await joined.until((m) => m.value?.body === `DOCOWNER${ME}N9001`, "the updated join row");
    assert.equal(findLeak(joined.transcript, ME), null, "a live join delivered data outside the policy");
  });
});
