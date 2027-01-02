/**
 * The built-in dashboard in a real browser, shown hostile names.
 *
 * The dashboard lists every table, filter, column list and live SQL text that clients
 * sync. A client chooses most of that text, and whoever may create a table chooses its
 * name. The operator who opens the dashboard holds the dashboard's password in that tab. So
 * text from a client must stay text: markup in a name must not become an element, run a
 * script, or send the operator's browser anywhere.
 *
 * `dashboard.security.ts` checks the HTTP side (who may read the API, the page's headers).
 * This file opens the page in headless Chromium with tables, columns, filters and live SQL
 * whose text is markup (`<img onerror>`, `<script>`, `<svg onload>`, `javascript:`, an
 * `<iframe srcdoc>`), and checks:
 *
 * - nothing from that text runs, and no element comes from it,
 * - the text is shown, as text,
 * - the browser reports no blocked content (a block would mean markup reached the page and
 *   only the content policy stopped it),
 * - no request leaves the dashboard's origin,
 * - the secret leaves the address bar at once, goes to the API in a header only, is not in
 *   any later request address or referrer, is kept for the tab only, and is not in the
 *   server's log,
 * - signing out forgets it,
 * - a page on another origin cannot put the dashboard in a frame.
 *
 * Needs Playwright with Chromium on the machine (see `chromium.ts`); skipped without it.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { browserSkip, findChromium, launchOrReason, type Browser, type Context, type Page } from "./chromium.ts";
import { openAdmin, qs, request, sleep, TargetServer, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();
const chromium = findChromium();
const skip = !pgAvailable ? "no Postgres" : browserSkip(chromium);

/** The dashboard's own password, which its page calls the secret. */
const SECRET = "dashboard-browser-secret-0123456789";
/** The secret that clients sync with; the operator's browser never holds it. */
const SYNC_SECRET = "dashboard-browser-sync-secret-9876543210";

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/** What every hostile text tries to set. */
interface Hostile {
  __xss?: number;
}

describe("the dashboard in a real browser, shown hostile names", { skip }, () => {
  const tag = uniqueTag();
  const names = [`<img src=x onerror=window.__xss=1>${tag}`, `"><script>window.__xss=2</script>${tag}`, `'><svg onload=window.__xss=3>${tag}`];
  const column = `<b onmouseover=window.__xss=4>c</b>`;
  const where = `v <> '<iframe srcdoc="<script>parent.__xss=5</script>">' AND v <> 'javascript:window.__xss=6'`;
  const liveSql = (name: string): string => `SELECT id, '<script>window.__xss=7</script>' AS "<svg onload=window.__xss=8>" FROM ${quoted(name)}`;
  const quoted = (name: string): string => `"${name.replaceAll('"', '""')}"`;
  let admin: Admin;
  let server: TargetServer;
  let browser: Browser;
  let context: Context;
  let page: Page;
  let unavailable: string | undefined;
  const asked: Array<{ url: string; authorization: boolean; referer: string }> = [];
  const dialogs: string[] = [];
  const blocked: string[] = [];
  const pageErrors: string[] = [];

  const inBrowser = (name: string, fn: () => void | Promise<void>): void => {
    it(name, async (ctx) => {
      if (unavailable) return ctx.skip(unavailable);
      await fn();
    });
  };

  const origin = (): string => `http://127.0.0.1:${server.port}`;

  /** Opens every row of the table of shapes, so that filters, column lists and SQL are on the page. */
  async function expandAll(): Promise<number> {
    return page.evaluate(() => {
      const buttons = [...document.querySelectorAll<HTMLElement>('[title="Click to expand/collapse"]')];
      for (const button of buttons) button.click();
      return buttons.length;
    }, undefined);
  }

  before(async () => {
    const started = await launchOrReason(chromium);
    if (typeof started === "string") {
      unavailable = started;
      return;
    }
    browser = started;
    admin = await openAdmin();
    for (const name of names) {
      await admin.query(`CREATE TABLE ${quoted(name)} (id int PRIMARY KEY, v text, ${quoted(column)} text)`);
      await admin.query(`INSERT INTO ${quoted(name)} VALUES (1, '<script>window.__xss=9</script>', '<img src=x onerror=window.__xss=10>')`);
    }
    server = await TargetServer.start({
      env: { SLIPSTREAM_SECRET: SYNC_SECRET },
      settings: { dashboard: { enabled: true, password: SECRET } },
    });
    for (const name of names) {
      const targets = [
        `/v1/shape?${qs({ table: quoted(name), offset: "-1", secret: SYNC_SECRET })}`,
        `/v1/shape?${qs({ table: quoted(name), offset: "-1", secret: SYNC_SECRET, where })}`,
        `/v1/shape?${qs({ table: quoted(name), offset: "-1", secret: SYNC_SECRET, columns: `id,${quoted(column)}` })}`,
        `/v1/query?${qs({ sql: liveSql(name), offset: "-1", secret: SYNC_SECRET })}`,
      ];
      for (const target of targets) {
        const res = await request(server.port, target);
        assert.equal(res.status, 200, `the server refused a request this test needs: ${target.slice(0, 80)} answered ${res.status}`);
      }
    }
    context = await browser.newContext();
    page = await context.newPage();
    page.on("request", (req) => void asked.push({ url: req.url(), authorization: Boolean(req.headers().authorization), referer: req.headers().referer ?? "" }));
    page.on("dialog", (dialog) => {
      dialogs.push(dialog.message());
      void dialog.dismiss();
    });
    page.on("console", (message) => void (/content security policy|refused to/i.test(message.text()) && blocked.push(message.text().slice(0, 200))));
    page.on("pageerror", (err) => void pageErrors.push(String(err.message)));
    await page.goto(`${origin()}/dashboard?secret=${SECRET}`);
    // Asked from here in a loop: the page's content policy forbids evaluating a string, which is
    // how a browser-side wait for an expression works.
    const deadline = Date.now() + 15_000;
    while (!(await page.evaluate((needle) => document.body.innerText.toLowerCase().includes(needle), tag.toLowerCase()))) {
      assert.ok(Date.now() < deadline, "the dashboard did not show the tables of this test within 15 s");
      await sleep(100);
    }
    await page.evaluate(() => {
      // A violation the console does not print is still an event on the page.
      const w = window as unknown as { violations: string[] };
      w.violations = [];
      document.addEventListener("securitypolicyviolation", (event) => void w.violations.push(`${event.violatedDirective} ${event.blockedURI}`));
    }, undefined);
    assert.ok((await expandAll()) >= names.length * 4, "the page did not list every shape and live query of this test");
    // Two polls of the dashboard with every row open.
    await sleep(4_500);
  });

  after(async () => {
    await context?.close().catch(() => {});
    await browser?.close().catch(() => {});
    if (!admin) return;
    await server?.stop().catch(() => {});
    await server?.dropReplicationObjects(admin).catch(() => {});
    for (const name of names) await admin.query(`DROP TABLE IF EXISTS ${quoted(name)}`);
    await admin.close();
  });

  inBrowser("nothing from a hostile name runs, and no element comes from it", async () => {
    const found = await page.evaluate(() => {
      const w = window as unknown as Hostile & { violations: string[] };
      const scripts = [...document.querySelectorAll("script")].filter((s) => !s.src || new URL(s.src).origin !== location.origin).length;
      const handlers = [...document.querySelectorAll("*")].filter((el) => [...el.attributes].some((a) => /^on/i.test(a.name))).length;
      const links = [...document.querySelectorAll("a[href]")].filter((a) => /^\s*javascript:/i.test(a.getAttribute("href") ?? "")).length;
      return {
        ran: w.__xss,
        scripts,
        handlers,
        links,
        frames: document.querySelectorAll("iframe, object, embed").length,
        images: [...document.querySelectorAll("img")].filter((img) => !img.src.startsWith("data:")).length,
        violations: w.violations,
      };
    }, undefined);
    assert.deepEqual(found, { ran: undefined, scripts: 0, handlers: 0, links: 0, frames: 0, images: 0, violations: [] });
    assert.deepEqual(dialogs, [], "a dialog opened");
    assert.deepEqual(blocked, [], "the browser blocked content on the page");
    assert.deepEqual(pageErrors, [], "the page raised errors");
  });

  inBrowser("the hostile text is on the page, as text", async () => {
    const text = (await page.evaluate(() => document.body.innerText, undefined)).toLowerCase();
    const expected = [...names, column, `<iframe srcdoc="<script>parent.__xss=5</script>">`, "javascript:window.__xss=6", "<script>window.__xss=7</script>", "<svg onload=window.__xss=8>"];
    const missing = expected.filter((piece) => !text.includes(piece.toLowerCase()));
    assert.deepEqual(missing, [], "the dashboard does not show these, so the check above proves nothing for them");
  });

  inBrowser("no request leaves the dashboard's origin", () => {
    const elsewhere = asked.filter((req) => !req.url.startsWith(`${origin()}/`) && !req.url.startsWith("data:")).map((req) => req.url.slice(0, 120));
    assert.deepEqual(elsewhere, []);
    assert.ok(asked.some((req) => req.url.includes("/dashboard/api/")), "the page never asked the API, so the test saw no data");
  });

  inBrowser("the secret leaves the address bar at once and travels in a header only", async () => {
    assert.equal(page.url(), `${origin()}/dashboard`);
    const later = asked.slice(1);
    assert.deepEqual(later.filter((req) => req.url.includes(SECRET)).map((req) => req.url.slice(0, 80)), [], "a later request has the secret in its address");
    assert.deepEqual(later.filter((req) => req.referer.includes(SECRET)).map((req) => req.url.slice(0, 80)), [], "a request names the secret in its referrer");
    const api = asked.filter((req) => req.url.includes("/dashboard/api/"));
    assert.deepEqual(api.filter((req) => !req.authorization).map((req) => req.url.slice(0, 80)), [], "an API request went without the header");
    const others = asked.filter((req) => !req.url.includes("/dashboard/api/") && req.authorization);
    assert.deepEqual(others.map((req) => req.url.slice(0, 80)), [], "the secret was sent to something other than the API");
    // The colour theme is the one thing the page keeps for longer than the tab.
    const kept = await page.evaluate(
      () => ({ local: Object.entries(localStorage).map(([key, value]) => `${key}=${value}`), cookie: document.cookie, session: sessionStorage.length }),
      undefined,
    );
    assert.deepEqual(kept.local.filter((entry) => !/^[\w.:-]*theme[\w.:-]*=(light|dark)$/i.test(entry)), [], "the page keeps more than its theme beyond the tab");
    assert.deepEqual({ cookie: kept.cookie, session: kept.session }, { cookie: "", session: 1 });
    assert.ok(!server.logs().includes(SECRET), "the server's log holds the secret");
  });

  inBrowser("another tab of the same browser does not have the secret", async () => {
    const other = await context.newPage();
    try {
      const calls: number[] = [];
      other.on("request", (req) => void (req.url().includes("/dashboard/api/") && req.headers().authorization && calls.push(1)));
      await other.goto(`${origin()}/dashboard`);
      await sleep(1_500);
      const seen = await other.evaluate(() => ({ session: sessionStorage.length, asksForSecret: document.querySelectorAll('input[type="password"]').length, text: document.body.innerText }), undefined);
      assert.equal(seen.session, 0);
      assert.equal(calls.length, 0, "the other tab called the API with a secret");
      assert.ok(seen.asksForSecret >= 1, "the other tab does not ask for the secret");
      assert.ok(!seen.text.toLowerCase().includes(tag.toLowerCase()), "the other tab shows the tables");
    } finally {
      await other.close();
    }
  });

  inBrowser("a page on another origin cannot put the dashboard in a frame", async () => {
    const other = await context.newPage();
    try {
      await other.setContent(`<iframe id="f" src="${origin()}/dashboard"></iframe>`);
      await sleep(1_500);
      const inside = other.frames().filter((frame) => frame.url().startsWith(`${origin()}/`));
      assert.deepEqual(inside.map((frame) => frame.url()), [], "the dashboard loaded inside a frame");
    } finally {
      await other.close();
    }
  });

  inBrowser("signing out forgets the secret and stops the requests", async () => {
    const clicked = await page.evaluate(() => {
      const button = [...document.querySelectorAll("button")].find((b) => /sign out/i.test(b.textContent ?? ""));
      button?.click();
      return Boolean(button);
    }, undefined);
    assert.ok(clicked, "no sign out button");
    await sleep(500);
    const before = asked.length;
    await sleep(4_500);
    const after = asked.slice(before).filter((req) => req.url.includes("/dashboard/api/"));
    assert.deepEqual(after.map((req) => req.url.slice(0, 80)), [], "the page went on calling the API after signing out");
    const kept = await page.evaluate(() => ({ session: sessionStorage.length, text: document.body.innerText }), undefined);
    assert.equal(kept.session, 0);
    assert.ok(!kept.text.toLowerCase().includes(tag.toLowerCase()), "the page still shows the tables after signing out");
  });
});
