/**
 * The packaged client in a real browser.
 *
 * Every other test here drives the client (`src/client`) from Node, where `fetch` shows
 * every response header, opens as many connections as it likes, keeps no HTTP cache and
 * asks no permission to send a header. A browser does none of that: a page on another
 * origin reads only the headers the server exposes, a request with an `Authorization`
 * header is preflighted, answers are kept in the browser's own cache and reused after a
 * reload, and the page cannot open a socket of its own.
 *
 * So this file loads the client's own source files (types stripped, nothing bundled) into
 * headless Chromium from a page on another origin and lets it follow shapes and live
 * queries on a real server while Postgres changes:
 *
 * - the client loads from the files it claims to need and nothing from `node:`,
 * - shapes and live queries over long polling and over server-sent events hold what
 *   Postgres holds, with the secret as a parameter and as a preflighted header,
 * - a page without the secret gets nothing,
 * - with `cors.origins` naming the page's origin, the page syncs and the browser keeps a
 *   page on another origin out, even when that page knows the secret; with no `cors`
 *   setting, which is the default, the browser keeps every page out,
 * - a reloaded page (same URLs, the browser's cache in between) holds what Postgres holds,
 * - a page that was offline while rows changed catches up,
 * - a hidden tab that was told to pause (`backgroundPauseDelayMs`) sends nothing while
 *   hidden and catches up when it is shown again,
 * - a shape deleted on the server under an open page is started over, with server-sent
 *   events and with long polling (where the browser's cache still holds the first page),
 * - the values the page holds are the values the same client holds in Node,
 * - over the server's own HTTPS port the browser speaks HTTP/2 and twelve shapes on
 *   twelve tables in one page each get their change at once. (Over plain HTTP a browser
 *   opens six connections per origin, so more than six live shapes wait for each other;
 *   the documentation says so and that case is not asserted here.)
 *
 * Needs Playwright with Chromium on the machine (`require("playwright")`) and `openssl`.
 * Without them, or when Chromium does not start on the machine, the file is skipped: look
 * for "real browser" in the output to see whether it ran.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import http from "node:http";
import { stripTypeScriptTypes } from "node:module";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { LiveQuery, Shape, ShapeStream } from "../../src/client/index.ts";
import { probeLivePostgres } from "../live-pg.ts";
import { browserSkip, findChromium, launchOrReason, type Browser, type Context, type Page, type Requested } from "./chromium.ts";
import { openAdmin, qs, REPO_ROOT, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";
import { makeCertificates, opensslAvailable } from "./tls-certs.ts";

const pgAvailable = await probeLivePostgres();

const chromium = findChromium();
const skip = !pgAvailable ? "no Postgres" : browserSkip(chromium) || (!opensslAvailable() ? "needs openssl" : false);

const SECRET = "real-browser-secret";
const WAIT_MS = 10_000;

/** What the page keeps: one entry per opened shape or live query. */
interface Opened {
  kind: "shape" | "live";
  url: string;
  params?: Record<string, string>;
  sql?: string;
  liveSse: boolean;
  secret?: string;
  bearer?: string;
  /** Stop asking this long after the tab is hidden (the client's `backgroundPauseDelayMs`). */
  pauseDelayMs?: number;
}

type Admin = Awaited<ReturnType<typeof openAdmin>>;

describe("the packaged client in a real browser", { skip }, () => {
  const tag = uniqueTag();
  const t = `rb_t_${tag}`;
  const o = `rb_o_${tag}`;
  const typed = `rb_v_${tag}`;
  const many = Array.from({ length: 12 }, (_, k) => `rb_m${k}_${tag}`);
  let admin: Admin;
  let plain: TargetServer;
  let secure: TargetServer;
  let listed: TargetServer;
  /** No `cors` setting: the default. */
  let closed: TargetServer;
  let pages: http.Server;
  let pageUrl = "";
  let browser: Browser;
  let context: Context;
  let page: Page;
  const served = new Set<string>();
  const pageErrors: string[] = [];
  /** Set when Chromium is installed but does not start here (missing system libraries, for example). */
  let unavailable: string | undefined;

  /** A test that is skipped, with the reason, when the browser did not start. */
  const inBrowser = (name: string, fn: () => void | Promise<void>, options: { todo?: string } = {}): void => {
    it(name, options, async (ctx) => {
      if (unavailable) return ctx.skip(unavailable);
      await fn();
    });
  };

  const shapeUrl = (): string => `http://127.0.0.1:${plain.port}/v1/shape`;
  const queryUrl = (): string => `http://127.0.0.1:${plain.port}/v1/query`;

  /** Opens a shape or live query in the page under a name. */
  async function open(name: string, what: Opened): Promise<void> {
    await page.evaluate(
      ({ name, what }) => {
        const w = window as unknown as {
          client: { Shape: typeof Shape; ShapeStream: typeof ShapeStream; LiveQuery: typeof LiveQuery };
          held: Record<string, { rows(): unknown[]; errors: string[] }>;
        };
        const errors: string[] = [];
        const onError = (err: unknown): void => void errors.push(String((err as Error)?.message ?? err));
        const headers = what.bearer ? { Authorization: `Bearer ${what.bearer}` } : undefined;
        if (what.kind === "shape") {
          const stream = new w.client.ShapeStream({ url: what.url, params: what.params as never, liveSse: what.liveSse, secret: what.secret, headers, onError, backgroundPauseDelayMs: what.pauseDelayMs });
          const shape = new w.client.Shape(stream);
          w.held[name] = { rows: () => shape.currentRows, errors };
        } else {
          const query = new w.client.LiveQuery({ url: what.url, sql: what.sql, liveSse: what.liveSse, secret: what.secret, headers, onError, backgroundPauseDelayMs: what.pauseDelayMs });
          w.held[name] = { rows: () => query.rows, errors };
        }
      },
      { name, what },
    );
  }

  /** The rows the page holds under a name, as JSON text with big integers spelled out, and its errors. */
  async function held(name: string): Promise<{ rows: Array<Record<string, unknown>>; errors: string[] }> {
    const text = await page.evaluate((name) => {
      const w = window as unknown as { held: Record<string, { rows(): unknown[]; errors: string[] }> };
      const entry = w.held[name];
      if (!entry) return JSON.stringify({ rows: [], errors: ["not opened"] });
      return JSON.stringify({ rows: entry.rows(), errors: entry.errors }, (_key, value) => (typeof value === "bigint" ? `${value}n` : value));
    }, name);
    return JSON.parse(text) as { rows: Array<Record<string, unknown>>; errors: string[] };
  }

  const canon = (rows: Array<Record<string, unknown>>, columns: string[]): string =>
    rows
      .map((row) => columns.map((c) => String(row[c])).join(":"))
      .sort()
      .join(" ");

  /** Waits until the page holds what the query answers; returns the difference, or undefined. */
  async function difference(name: string, truth: string, columns: string[], waitMs = WAIT_MS): Promise<string | undefined> {
    const want = canon((await rowsOf(admin, truth)) as Array<Record<string, unknown>>, columns);
    const deadline = Date.now() + waitMs;
    for (;;) {
      const { rows, errors } = await held(name);
      const got = canon(rows, columns);
      if (got === want) return undefined;
      if (Date.now() > deadline) return `Postgres has [${want}], the page [${got}]${errors.length ? `; client errors: ${errors.slice(0, 2).join(" | ").slice(0, 200)}` : ""}`;
      await sleep(100);
    }
  }

  async function loadPage(): Promise<void> {
    await page.goto(pageUrl);
    await page.waitForFunction("window.ready === true", undefined, { timeout: 15_000 });
  }

  before(async () => {
    const started = await launchOrReason(chromium);
    if (typeof started === "string") {
      unavailable = started;
      return;
    }
    browser = started;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${t}" (id int PRIMARY KEY, v text)`);
    await admin.query(`INSERT INTO "${t}" SELECT g, 'v' || g FROM generate_series(1, 20) g`);
    await admin.query(`CREATE TABLE "${o}" (id int PRIMARY KEY)`);
    await admin.query(`INSERT INTO "${o}" VALUES (2), (4), (6)`);
    await admin.query(`CREATE TABLE "${typed}" (id int PRIMARY KEY, big bigint, n numeric, f float8, b boolean, ts timestamptz, d date, j jsonb, a int[], tx text)`);
    await admin.query(
      `INSERT INTO "${typed}" VALUES (1, 9007199254740993, 1.50, 0.1, true, '2024-01-02 03:04:05.678901+00', '2024-01-02', '{"k":[1,"two",null]}', '{1,2,NULL}', 'plain'), ` +
        `(2, -9223372036854775808, 1e30, 'NaN', false, 'infinity', '0044-03-15 BC', '"text"', '{}', E'line\\nbreak \\u00e9 \\U0001F600'), (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)`,
    );
    for (const name of many) {
      await admin.query(`CREATE TABLE "${name}" (id int PRIMARY KEY, v text)`);
      await admin.query(`INSERT INTO "${name}" VALUES (1, 'first')`);
    }

    const certs = makeCertificates();
    // The page is on another origin than the servers, so they are told to let pages read.
    const anyOrigin = { cors: { origins: ["*"] } };
    plain = await TargetServer.start({ env: { SLIPSTREAM_SECRET: SECRET }, settings: anyOrigin });
    secure = await TargetServer.start({
      env: { SLIPSTREAM_SECRET: SECRET, SLIPSTREAM_TLS_CERT: certs.good.certPath, SLIPSTREAM_TLS_KEY: certs.good.keyPath },
      settings: anyOrigin,
      https: true,
    });
    closed = await TargetServer.start({ env: { SLIPSTREAM_SECRET: SECRET } });

    // The page's own origin: one HTML page and the client's source files with the types stripped.
    pages = http.createServer((req, res) => {
      const pathname = new URL(req.url ?? "/", "http://page").pathname;
      if (pathname === "/") {
        res.writeHead(200, { "content-type": "text/html", "cache-control": "no-store" });
        res.end(
          `<!doctype html><title>real browser</title><script type="module">` +
            `import * as client from "/src/client/index.ts"; window.client = client; window.held = {}; window.ready = true;</script>`,
        );
        return;
      }
      const file = path.join(REPO_ROOT, pathname);
      if (pathname.startsWith("/src/") && pathname.endsWith(".ts") && !pathname.includes("..") && fs.existsSync(file)) {
        served.add(pathname);
        res.writeHead(200, { "content-type": "text/javascript", "cache-control": "no-store" });
        res.end(stripTypeScriptTypes(fs.readFileSync(file, "utf8")));
        return;
      }
      res.writeHead(404);
      res.end();
    });
    await new Promise<void>((resolve) => pages.listen(0, "127.0.0.1", resolve));
    pageUrl = `http://localhost:${(pages.address() as { port: number }).port}/`;

    // A third server that lets only the page's origin read.
    listed = await TargetServer.start({ env: { SLIPSTREAM_SECRET: SECRET }, settings: { cors: { origins: [new URL(pageUrl).origin] } } });

    context = await browser.newContext({ ignoreHTTPSErrors: true });
    page = await context.newPage();
    page.on("pageerror", (err) => pageErrors.push(String(err.message)));
    await loadPage();
  });

  after(async () => {
    await context?.close().catch(() => {});
    await browser?.close().catch(() => {});
    pages?.close();
    if (!admin) return;
    for (const server of [plain, secure, listed, closed]) {
      await server?.stop().catch(() => {});
      await server?.dropReplicationObjects(admin).catch(() => {});
    }
    for (const name of [t, o, typed, ...many]) await admin.query(`DROP TABLE IF EXISTS "${name}"`);
    await admin.close();
  });

  inBrowser("the client loads from its own files, with nothing from Node", () => {
    assert.deepEqual(pageErrors, []);
    const outside = [...served].filter((file) => !/^\/src\/(client\/[\w-]+|types|offset|own-keys|pg\/oids|http\/headers)\.ts$/.test(file));
    assert.deepEqual(outside, [], "the client pulled in files beyond the ones a browser build is said to need");
    for (const file of served) {
      const source = fs.readFileSync(path.join(REPO_ROOT, file), "utf8");
      assert.ok(!/from\s+["']node:/.test(source), `${file} imports from node:`);
    }
  });

  inBrowser("shapes and live queries hold what Postgres holds, over long polling and over server-sent events", async () => {
    const join = `SELECT t.id, t.v FROM "${t}" t JOIN "${o}" o ON o.id = t.id`;
    const count = `SELECT count(*) AS n FROM "${t}" WHERE id > 10`;
    const sub = `id IN (SELECT id FROM "${o}")`;
    const problems: string[] = [];
    // One page load per transport, five connections each: a browser opens six to an origin over
    // plain HTTP, and a seventh request would wait for one of the others to come back.
    for (const [round, liveSse] of [false, true].entries()) {
      const s = liveSse ? "server-sent events" : "long polling";
      await loadPage();
      await open("all", { kind: "shape", url: shapeUrl(), params: { table: t }, liveSse, secret: SECRET });
      await open("where", { kind: "shape", url: shapeUrl(), params: { table: t, where: "id > 15" }, liveSse, secret: SECRET });
      await open("sub", { kind: "shape", url: shapeUrl(), params: { table: t, where: sub }, liveSse, secret: SECRET });
      await open("join", { kind: "live", url: queryUrl(), sql: join, liveSse, secret: SECRET });
      await open("count", { kind: "live", url: queryUrl(), sql: count, liveSse, secret: SECRET });
      const check = async (stage: string): Promise<void> => {
        const note = (name: string, diff: string | undefined): void => void (diff && problems.push(`${s}, ${stage}, ${name}: ${diff}`));
        note("shape", await difference("all", `SELECT id, v FROM "${t}"`, ["id", "v"]));
        note("shape with a filter", await difference("where", `SELECT id, v FROM "${t}" WHERE id > 15`, ["id", "v"]));
        note("shape with a subquery", await difference("sub", `SELECT id, v FROM "${t}" WHERE ${sub}`, ["id", "v"]));
        note("join", await difference("join", join, ["id", "v"]));
        note("count", await difference("count", count, ["n"]));
      };
      await check("at first sync");
      await admin.query(`INSERT INTO "${t}" VALUES (${21 + 2 * round}, 'new'), (${22 + 2 * round}, 'new')`);
      await admin.query(`UPDATE "${t}" SET v = 'changed ${round}' WHERE id IN (2, 16)`);
      await admin.query(`DELETE FROM "${t}" WHERE id IN (${round === 0 ? "4, 17" : "7, 18"})`);
      await admin.query(`INSERT INTO "${o}" VALUES (${round === 0 ? "8), (21" : "10), (23"})`);
      await admin.query(`DELETE FROM "${o}" WHERE id = ${round === 0 ? 6 : 8}`);
      await check("after writes");
    }
    assert.deepEqual(problems, []);
  });

  inBrowser("the secret in an Authorization header (a preflighted request) works from another origin", async () => {
    await loadPage();
    await open("bearer", { kind: "shape", url: shapeUrl(), params: { table: t, where: "id < 10" }, liveSse: false, bearer: SECRET });
    await open("bearer-live", { kind: "live", url: queryUrl(), sql: `SELECT id, v FROM "${t}" WHERE id < 5`, liveSse: true, bearer: SECRET });
    const problems = [
      await difference("bearer", `SELECT id, v FROM "${t}" WHERE id < 10`, ["id", "v"]),
      await difference("bearer-live", `SELECT id, v FROM "${t}" WHERE id < 5`, ["id", "v"]),
    ];
    await admin.query(`UPDATE "${t}" SET v = 'bearer' WHERE id = 1`);
    problems.push(await difference("bearer", `SELECT id, v FROM "${t}" WHERE id < 10`, ["id", "v"]));
    problems.push(await difference("bearer-live", `SELECT id, v FROM "${t}" WHERE id < 5`, ["id", "v"]));
    assert.deepEqual(problems.filter(Boolean), []);
  });

  inBrowser("a page without the secret, or with a wrong one, gets no rows", async () => {
    await loadPage();
    await open("none", { kind: "shape", url: shapeUrl(), params: { table: t }, liveSse: false });
    await open("wrong", { kind: "shape", url: shapeUrl(), params: { table: t }, liveSse: false, secret: "not-the-secret" });
    await open("wrong-bearer", { kind: "live", url: queryUrl(), sql: `SELECT id FROM "${t}"`, liveSse: false, bearer: "not-the-secret" });
    await sleep(1_500);
    for (const name of ["none", "wrong", "wrong-bearer"]) {
      const { rows } = await held(name);
      assert.equal(rows.length, 0, `${name}: the page holds ${rows.length} rows`);
    }
  });

  inBrowser("with an allow-list, a page on the listed origin syncs and the browser keeps a page on another origin out", async () => {
    const url = `http://127.0.0.1:${listed.port}/v1/shape`;
    await loadPage();
    await open("listed", { kind: "shape", url, params: { table: t, where: "id < 10" }, liveSse: false, secret: SECRET });
    await open("listed-bearer", { kind: "shape", url, params: { table: t, where: "id < 5" }, liveSse: true, bearer: SECRET });
    assert.equal(await difference("listed", `SELECT id, v FROM "${t}" WHERE id < 10`, ["id", "v"]), undefined);
    assert.equal(await difference("listed-bearer", `SELECT id, v FROM "${t}" WHERE id < 5`, ["id", "v"]), undefined);
    // The same page from 127.0.0.1 instead of localhost is another origin, and it knows the secret.
    await page.goto(pageUrl.replace("localhost", "127.0.0.1"));
    await page.waitForFunction("window.ready === true", undefined, { timeout: 15_000 });
    await open("unlisted", { kind: "shape", url, params: { table: t, where: "id < 10" }, liveSse: false, secret: SECRET });
    await open("unlisted-bearer", { kind: "shape", url, params: { table: t, where: "id < 5" }, liveSse: true, bearer: SECRET });
    await open("unlisted-live", { kind: "live", url: url.replace("/v1/shape", "/v1/query"), sql: `SELECT id FROM "${t}"`, liveSse: false, secret: SECRET });
    await sleep(1_500);
    for (const name of ["unlisted", "unlisted-bearer", "unlisted-live"]) {
      const { rows } = await held(name);
      assert.equal(rows.length, 0, `${name}: a page on an origin that is not listed holds ${rows.length} rows`);
    }
  });

  inBrowser("with no origins configured, the browser keeps every page out, even one that knows the secret", async () => {
    const url = `http://127.0.0.1:${closed.port}/v1/shape`;
    // The server itself answers a caller with the secret: only the browser stands in between.
    const direct = await request(closed.port, `/v1/shape?${qs({ table: t, offset: "-1", secret: SECRET })}`, { headers: { origin: new URL(pageUrl).origin } });
    assert.equal(direct.status, 200, direct.body);
    await loadPage();
    await open("closed", { kind: "shape", url, params: { table: t, where: "id < 10" }, liveSse: false, secret: SECRET });
    await open("closed-bearer", { kind: "shape", url, params: { table: t, where: "id < 5" }, liveSse: true, bearer: SECRET });
    await open("closed-live", { kind: "live", url: url.replace("/v1/shape", "/v1/query"), sql: `SELECT id FROM "${t}"`, liveSse: false, secret: SECRET });
    await sleep(1_500);
    for (const name of ["closed", "closed-bearer", "closed-live"]) {
      const { rows } = await held(name);
      assert.equal(rows.length, 0, `${name}: a page holds ${rows.length} rows of a server that names no origin`);
    }
  });

  inBrowser("a reloaded page holds what Postgres holds, every time", async () => {
    const problems: string[] = [];
    for (let round = 0; round < 4; round++) {
      await loadPage();
      await open("reload", { kind: "shape", url: shapeUrl(), params: { table: t, where: "id <= 12" }, liveSse: round % 2 === 1, secret: SECRET });
      await open("reload-live", { kind: "live", url: queryUrl(), sql: `SELECT id, v FROM "${t}" WHERE id <= 12`, liveSse: false, secret: SECRET });
      const a = await difference("reload", `SELECT id, v FROM "${t}" WHERE id <= 12`, ["id", "v"]);
      const b = await difference("reload-live", `SELECT id, v FROM "${t}" WHERE id <= 12`, ["id", "v"]);
      if (a) problems.push(`load ${round + 1}, shape: ${a}`);
      if (b) problems.push(`load ${round + 1}, live query: ${b}`);
      // Changes the page sees before it goes, and one it does not wait for.
      await admin.query(`UPDATE "${t}" SET v = 'round ${round}' WHERE id IN (1, 3)`);
      await difference("reload", `SELECT id, v FROM "${t}" WHERE id <= 12`, ["id", "v"]);
      await admin.query(`UPDATE "${t}" SET v = 'unseen ${round}' WHERE id = 5`);
    }
    assert.deepEqual(problems, []);
  });

  inBrowser("a page that was offline while rows changed catches up", async () => {
    await loadPage();
    await open("offline", { kind: "shape", url: shapeUrl(), params: { table: t, where: "id <= 12" }, liveSse: false, secret: SECRET });
    await open("offline-sse", { kind: "shape", url: shapeUrl(), params: { table: t, where: "id > 12" }, liveSse: true, secret: SECRET });
    assert.equal(await difference("offline", `SELECT id, v FROM "${t}" WHERE id <= 12`, ["id", "v"]), undefined);
    assert.equal(await difference("offline-sse", `SELECT id, v FROM "${t}" WHERE id > 12`, ["id", "v"]), undefined);
    await context.setOffline(true);
    await admin.query(`UPDATE "${t}" SET v = 'while offline'`);
    await admin.query(`INSERT INTO "${t}" VALUES (30, 'while offline')`);
    await sleep(2_000);
    await context.setOffline(false);
    // The client backs off while requests fail, so it is given longer.
    const problems = [
      await difference("offline", `SELECT id, v FROM "${t}" WHERE id <= 12`, ["id", "v"], 40_000),
      await difference("offline-sse", `SELECT id, v FROM "${t}" WHERE id > 12`, ["id", "v"], 40_000),
    ];
    assert.deepEqual(problems.filter(Boolean), []);
  });

  inBrowser("a hidden tab stops asking the server, and holds what Postgres holds once it is shown again", async () => {
    await loadPage();
    const asked: string[] = [];
    const listen = (req: Requested): void => void (req.url().includes(`:${plain.port}/v1/`) && asked.push(req.url()));
    page.on("request", listen);
    try {
      await open("hidden", { kind: "shape", url: shapeUrl(), params: { table: t, where: "id <= 12" }, liveSse: false, secret: SECRET, pauseDelayMs: 0 });
      await open("hidden-sse", { kind: "shape", url: shapeUrl(), params: { table: t, where: "id > 12" }, liveSse: true, secret: SECRET, pauseDelayMs: 0 });
      await open("hidden-live", { kind: "live", url: queryUrl(), sql: `SELECT id, v FROM "${t}" WHERE id <= 3`, liveSse: false, secret: SECRET, pauseDelayMs: 0 });
      const truths: Array<[string, string]> = [
        ["hidden", `SELECT id, v FROM "${t}" WHERE id <= 12`],
        ["hidden-sse", `SELECT id, v FROM "${t}" WHERE id > 12`],
        ["hidden-live", `SELECT id, v FROM "${t}" WHERE id <= 3`],
      ];
      for (const [name, truth] of truths) assert.equal(await difference(name, truth, ["id", "v"]), undefined, `${name} at first sync`);
      // A headless browser never hides a tab by itself, so the page is told it is hidden the way a browser tells it.
      const show = (state: "hidden" | "visible"): Promise<void> =>
        page.evaluate((state) => {
          Object.defineProperty(document, "visibilityState", { configurable: true, get: () => state });
          document.dispatchEvent(new Event("visibilitychange"));
        }, state);
      await show("hidden");
      await sleep(300);
      const before = new Map<string, string>();
      for (const [name] of truths) before.set(name, canon((await held(name)).rows, ["id", "v"]));
      asked.length = 0;
      await admin.query(`UPDATE "${t}" SET v = 'while hidden'`);
      await admin.query(`INSERT INTO "${t}" VALUES (31, 'while hidden')`);
      await sleep(2_500);
      assert.deepEqual(asked.map((url) => new URL(url).pathname), [], "the hidden tab went on asking the server");
      for (const [name] of truths) assert.equal(canon((await held(name)).rows, ["id", "v"]), before.get(name), `${name} changed while the tab was hidden`);
      await show("visible");
      const problems: string[] = [];
      for (const [name, truth] of truths) {
        const diff = await difference(name, truth, ["id", "v"]);
        if (diff) problems.push(`${name} after the tab was shown again: ${diff}`);
      }
      assert.deepEqual(problems, []);
    } finally {
      page.off("request", listen);
    }
  });

  /**
   * Deletes shapes on the server while the page holds them, twice, with writes around each delete.
   * Returns what the page then holds wrongly, and how many handles it asked with per shape.
   */
  async function deletedUnderThePage(wheres: Record<string, { where: string; liveSse: boolean }>, base: number, waitMs: number): Promise<string[]> {
    await loadPage();
    const handles = new Map<string, Set<string>>();
    const listen = (req: Requested): void => {
      const url = new URL(req.url());
      const handle = url.searchParams.get("handle");
      const where = url.searchParams.get("where");
      if (handle && where) handles.set(where, (handles.get(where) ?? new Set()).add(handle));
    };
    page.on("request", listen);
    try {
      for (const [name, { where, liveSse }] of Object.entries(wheres)) await open(`gone-${name}`, { kind: "shape", url: shapeUrl(), params: { table: t, where }, liveSse, secret: SECRET });
      const check = async (stage: string, wait: number): Promise<string[]> => {
        const out: string[] = [];
        for (const [name, { where }] of Object.entries(wheres)) {
          const diff = await difference(`gone-${name}`, `SELECT id, v FROM "${t}" WHERE ${where}`, ["id", "v"], wait);
          if (diff) out.push(`${stage}, ${name}: ${diff}`);
        }
        return out;
      };
      assert.deepEqual(await check("at first sync", WAIT_MS), []);
      const problems: string[] = [];
      for (let round = 0; round < 2; round++) {
        await admin.query(`UPDATE "${t}" SET v = 'before delete ${base + round}' WHERE id IN (1, 2, 13, 14)`);
        for (const { where } of Object.values(wheres)) {
          // A shape the page did not ask for again after the last delete is not there to delete: 404.
          const res = await request(plain.port, `/v1/shape?${qs({ table: t, where, secret: SECRET })}`, { method: "DELETE" });
          assert.ok(res.status < 300 || (round > 0 && res.status === 404), `DELETE /v1/shape answered ${res.status}`);
        }
        await admin.query(`DELETE FROM "${t}" WHERE id = ${base + round - 1}`);
        await admin.query(`INSERT INTO "${t}" VALUES (${base + round}, 'after delete')`);
        await admin.query(`UPDATE "${t}" SET v = 'after delete ${base + round}' WHERE id IN (2, 14)`);
        problems.push(...(await check(`after delete ${round + 1}`, waitMs)));
      }
      for (const [name, { where }] of Object.entries(wheres)) {
        const seen = handles.get(where)?.size ?? 0;
        if (seen < 2) problems.push(`${name}: the page asked with ${seen} handle(s), so the delete did not make it start over`);
      }
      return problems;
    } finally {
      page.off("request", listen);
    }
  }

  inBrowser("a shape followed by server-sent events that is deleted on the server is started over by the page", async () => {
    assert.deepEqual(await deletedUnderThePage({ sse: { where: "id > 11", liveSse: true } }, 40, WAIT_MS), []);
  });

  // The browser's own cache still holds the first page of the deleted shape, and the client asks for exactly that page.
  inBrowser(
    "a shape followed by long polling that is deleted on the server is started over by the page",
    async () => {
      const wheres = { poll: { where: "id <= 11", liveSse: false }, subquery: { where: `id IN (SELECT id FROM "${o}")`, liveSse: false } };
      assert.deepEqual(await deletedUnderThePage(wheres, 50, 4_000), []);
    },
  );

  inBrowser("the page holds the values the same client holds in Node", async () => {
    await loadPage();
    await open("typed", { kind: "shape", url: shapeUrl(), params: { table: typed }, liveSse: false, secret: SECRET });
    await open("typed-live", { kind: "live", url: queryUrl(), sql: `SELECT * FROM "${typed}"`, liveSse: false, secret: SECRET });
    const spell = (rows: unknown[]): string =>
      JSON.stringify(
        [...(rows as Array<Record<string, unknown>>)].sort((x, y) => Number(x.id) - Number(y.id)),
        (_key, value) => (typeof value === "bigint" ? `${value}n` : value),
      );
    const abort = new AbortController();
    const nodeShape = new Shape(new ShapeStream({ url: shapeUrl(), params: { table: typed }, liveSse: false, secret: SECRET, signal: abort.signal }));
    const nodeQuery = new LiveQuery({ url: queryUrl(), sql: `SELECT * FROM "${typed}"`, liveSse: false, secret: SECRET, signal: abort.signal });
    try {
      const inNode = spell(await nodeShape.rows);
      const deadline = Date.now() + WAIT_MS;
      let inPage = "";
      let liveInPage = "";
      let liveInNode = "";
      for (;;) {
        inPage = JSON.stringify((await held("typed")).rows.sort((x, y) => Number(x.id) - Number(y.id)));
        liveInPage = JSON.stringify((await held("typed-live")).rows.sort((x, y) => Number(x.id) - Number(y.id)));
        liveInNode = spell(nodeQuery.rows);
        if ((inPage === inNode && liveInPage === liveInNode && liveInNode !== "[]") || Date.now() > deadline) break;
        await sleep(100);
      }
      assert.equal(JSON.parse(inNode).length, 3, "the client in Node did not get the three rows");
      assert.equal(inPage, inNode, "shape values differ between the page and Node");
      assert.equal(liveInPage, liveInNode, "live query values differ between the page and Node");
    } finally {
      abort.abort();
    }
  });

  inBrowser("over the HTTPS port the browser speaks HTTP/2, and twelve shapes on twelve tables each get their change at once", async () => {
    await loadPage();
    // A page cannot see the protocol of a request to another origin, so the browser is asked.
    const protocols = new Set<string>();
    const devtools = await context.newCDPSession(page);
    await devtools.send("Network.enable");
    devtools.on("Network.responseReceived", (event) => {
      if (event.response.url.startsWith(`https://127.0.0.1:${secure.port}/`)) protocols.add(event.response.protocol);
    });
    const url = `https://127.0.0.1:${secure.port}/v1/shape`;
    for (const [k, name] of many.entries()) await open(`many-${k}`, { kind: "shape", url, params: { table: name }, liveSse: k % 2 === 0, secret: SECRET });
    const problems: string[] = [];
    for (const [k, name] of many.entries()) {
      const diff = await difference(`many-${k}`, `SELECT id, v FROM "${name}"`, ["id", "v"]);
      if (diff) problems.push(`first sync of shape ${k + 1}: ${diff}`);
    }
    // One table at a time, so that a shape waiting for a free connection would show.
    for (const k of [0, 7, 11, 3, 9, 6]) {
      const started = Date.now();
      await admin.query(`INSERT INTO "${many[k]}" VALUES (2, 'second')`);
      const diff = await difference(`many-${k}`, `SELECT id, v FROM "${many[k]}"`, ["id", "v"], 5_000);
      if (diff) problems.push(`change to table ${k + 1} after ${Date.now() - started} ms: ${diff}`);
    }
    assert.deepEqual(problems, []);
    assert.deepEqual([...protocols], ["h2"], "the requests to the HTTPS port did not all use HTTP/2");
  });
});
