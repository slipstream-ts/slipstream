/**
 * Headless Chromium for the tests that need a real browser.
 *
 * Playwright is not a dependency of this repository. Where it is on the machine with its
 * Chromium (`require("playwright")` resolves), `findChromium()` returns it; where it is not,
 * the tests that need it are skipped and say so. With `SECURITY_REQUIRE_BROWSER=1` (the CI
 * job that installs the browser sets it) a missing browser, or one that does not start, is
 * a failure instead, so that job cannot pass by skipping.
 */

import fs from "node:fs";
import { createRequire } from "node:module";

/** The few Playwright calls the tests make. */
export interface Requested {
  url(): string;
  method(): string;
  headers(): Record<string, string>;
}
export interface Frame {
  url(): string;
}
export interface Page {
  goto(url: string): Promise<unknown>;
  reload(): Promise<unknown>;
  url(): string;
  evaluate<T, A>(fn: (arg: A) => T | Promise<T>, arg: A): Promise<T>;
  waitForFunction(expression: string, arg?: unknown, options?: { timeout: number }): Promise<unknown>;
  setContent(html: string): Promise<void>;
  frames(): Frame[];
  on(event: "pageerror", listener: (subject: { message?: string }) => void): void;
  on(event: "request", listener: (subject: Requested) => void): void;
  on(event: "dialog", listener: (subject: { message(): string; dismiss(): Promise<void> }) => void): void;
  on(event: "console", listener: (subject: { type(): string; text(): string }) => void): void;
  off(event: "request", listener: (subject: Requested) => void): void;
  close(): Promise<void>;
}
export interface DevTools {
  send(method: string): Promise<unknown>;
  on(event: string, listener: (event: { response: { url: string; protocol: string } }) => void): void;
}
export interface Context {
  newPage(): Promise<Page>;
  newCDPSession(page: Page): Promise<DevTools>;
  setOffline(offline: boolean): Promise<void>;
  close(): Promise<void>;
}
export interface Browser {
  newContext(options?: { ignoreHTTPSErrors?: boolean }): Promise<Context>;
  close(): Promise<void>;
}
export interface Chromium {
  launch(): Promise<Browser>;
  executablePath(): string;
}

/** Set where the browser must be there: a missing one fails the tests instead of skipping them. */
export const REQUIRE_BROWSER = process.env.SECURITY_REQUIRE_BROWSER === "1";

/** The reason to skip a browser suite, or false to run it. */
export function browserSkip(chromium: Chromium | undefined): string | false {
  return chromium || REQUIRE_BROWSER ? false : "needs Playwright with Chromium";
}

/** Starts the browser. Returns the reason when it cannot start and the tests may then be skipped. */
export async function launchOrReason(chromium: Chromium | undefined): Promise<Browser | string> {
  if (!chromium) throw new Error("SECURITY_REQUIRE_BROWSER is set, and Playwright with its Chromium is not on this machine");
  try {
    return await chromium.launch();
  } catch (err) {
    if (REQUIRE_BROWSER) throw err;
    return `Chromium did not start: ${String((err as Error).message).split("\n")[0]!.slice(0, 160)}`;
  }
}

/** Playwright's Chromium when both are on the machine. */
export function findChromium(): Chromium | undefined {
  try {
    const { chromium } = createRequire(import.meta.url)("playwright") as { chromium: Chromium };
    return fs.existsSync(chromium.executablePath()) ? chromium : undefined;
  } catch {
    return undefined;
  }
}
