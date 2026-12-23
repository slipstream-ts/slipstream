/**
 * What the random walks share: three tables (organisations, parents, children), a
 * seeded generator, one random statement over those tables, the comparison of what a
 * client holds with what Postgres returns, and the walk itself.
 *
 * A walk is a pure function of its seed. Each step is one transaction of one to four
 * random statements, now and then rolled back; every BURST_EVERY-th step is BURST
 * transactions back to back, so that the server is still working on one commit when
 * the next arrives. Halfway the server is stopped and started again while a step is
 * written. After every step each following client must hold what Postgres returns,
 * and at every checkpoint so must a client that starts from nothing.
 */

import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { TargetServer, brief, rowsOf, sleep, uniqueTag, type ShapeMessage } from "./harness.ts";
import { ShapeMirror, canonicalRow, type Row } from "./mirror.ts";

export interface Names {
  o: string;
  p: string;
  c: string;
}

export function generator(seed: number): () => number {
  let x = (seed * 2654435761) >>> 0 || 1;
  return () => {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    return x / 4294967296;
  };
}

export const ORG_IDS = 6;
export const PARENT_IDS = 14;
export const CHILD_IDS = 90;

/** One random statement. Never fails, whatever the tables hold. */
export function statement(rand: () => number, n: Names): string {
  const int = (max: number): number => 1 + Math.floor(rand() * max);
  const org = (): string => (rand() < 0.15 ? "NULL" : String(int(ORG_IDS)));
  const parent = (): string => (rand() < 0.1 ? "NULL" : String(int(PARENT_IDS + 2)));
  const pick = rand();
  // Organisations.
  if (pick < 0.05) return `UPDATE "${n.o}" SET plan = CASE WHEN plan = 'pro' THEN 'free' ELSE 'pro' END WHERE id = ${int(ORG_IDS)}`;
  if (pick < 0.08) return `DELETE FROM "${n.o}" WHERE id = ${int(ORG_IDS)}`;
  if (pick < 0.12) return `INSERT INTO "${n.o}" VALUES (${int(ORG_IDS)}, '${rand() < 0.5 ? "pro" : "free"}') ON CONFLICT (id) DO NOTHING`;
  if (pick < 0.14) {
    const to = int(ORG_IDS);
    return `UPDATE "${n.o}" SET id = ${to} WHERE id = ${int(ORG_IDS)} AND NOT EXISTS (SELECT 1 FROM "${n.o}" WHERE id = ${to})`;
  }
  // Parents.
  if (pick < 0.24) return `UPDATE "${n.p}" SET active = NOT active WHERE id = ${int(PARENT_IDS)}`;
  if (pick < 0.3) return `UPDATE "${n.p}" SET team = ${Math.floor(rand() * 3)} WHERE id = ${int(PARENT_IDS)}`;
  if (pick < 0.37) return `UPDATE "${n.p}" SET org_id = ${org()} WHERE id = ${int(PARENT_IDS)}`;
  if (pick < 0.41) return `DELETE FROM "${n.p}" WHERE id = ${int(PARENT_IDS)}`;
  if (pick < 0.47) return `INSERT INTO "${n.p}" VALUES (${int(PARENT_IDS)}, ${org()}, ${rand() < 0.6}, ${Math.floor(rand() * 3)}) ON CONFLICT (id) DO NOTHING`;
  if (pick < 0.5) {
    const to = int(PARENT_IDS);
    return `UPDATE "${n.p}" SET id = ${to} WHERE id = ${int(PARENT_IDS)} AND NOT EXISTS (SELECT 1 FROM "${n.p}" WHERE id = ${to})`;
  }
  if (pick < 0.53) return `UPDATE "${n.p}" SET active = NOT active WHERE team = ${Math.floor(rand() * 3)}`;
  if (pick < 0.55) return `UPDATE "${n.p}" SET active = active, team = team WHERE id = ${int(PARENT_IDS)}`;
  // Children.
  if (pick < 0.58) return `UPDATE "${n.c}" SET label = 'l${Math.floor(rand() * 5)}' WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.65) return `UPDATE "${n.c}" SET parent_id = ${parent()} WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.71) return `UPDATE "${n.c}" SET owner_id = ${parent()} WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.79) return `UPDATE "${n.c}" SET n = ${Math.floor(rand() * 101)} WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.86) return `INSERT INTO "${n.c}" VALUES (${int(CHILD_IDS)}, ${parent()}, ${parent()}, ${Math.floor(rand() * 101)}) ON CONFLICT (id) DO NOTHING`;
  if (pick < 0.91) return `DELETE FROM "${n.c}" WHERE id = ${int(CHILD_IDS)}`;
  if (pick < 0.94) {
    const to = int(CHILD_IDS);
    return `UPDATE "${n.c}" SET id = ${to} WHERE id = ${int(CHILD_IDS)} AND NOT EXISTS (SELECT 1 FROM "${n.c}" WHERE id = ${to})`;
  }
  if (pick < 0.97) return `UPDATE "${n.c}" SET parent_id = ${parent()} WHERE id % 10 = ${Math.floor(rand() * 10)}`;
  return `UPDATE "${n.c}" SET n = n + 1 WHERE parent_id = ${int(PARENT_IDS)}`;
}

/** What the held rows and Postgres disagree about, or undefined. */
export function differenceOf(have: Iterable<Row>, truth: Row[]): string | undefined {
  const want = new Map<string, number>();
  for (const row of truth) want.set(canonicalRow(row), (want.get(canonicalRow(row)) ?? 0) + 1);
  const extra: string[] = [];
  for (const row of have) {
    const text = canonicalRow(row);
    const left = want.get(text) ?? 0;
    if (left === 0) extra.push(text);
    else if (left === 1) want.delete(text);
    else want.set(text, left - 1);
  }
  const lacking = [...want.keys()];
  if (!extra.length && !lacking.length) return undefined;
  const parts: string[] = [];
  if (lacking.length) parts.push(`${lacking.length} rows of Postgres are not held, for example ${brief(lacking[0]!, 120)}`);
  if (extra.length) parts.push(`${extra.length} held rows are not in Postgres, for example ${brief(extra[0]!, 120)}`);
  return parts.join("; ");
}

/** One thing a client can follow: a shape, or a live query. */
export interface Def {
  label: string;
  /** The request's parameters: a shape definition, or `sql` for a live query. */
  params: (n: Names) => Record<string, string>;
  route?: "/v1/query";
  /** What Postgres says the client should hold. */
  truth: (n: Names) => string;
  /** Why the server is known to answer this one wrongly, for the cases that compare rows. */
  gap?: string;
}

export interface Followed {
  def: Def;
  mirror: ShapeMirror;
  /** Steps after which the following client was wrong. */
  wrong: string[];
  /** Checkpoints at which a client that started from nothing was wrong. */
  wrongFromNothing: string[];
  repeatedInserts: number;
  /** Steps in which the following client was sent an insert for a row it held. */
  repeatedAt: string[];
  refetches: number;
  refetchesAcrossRestart: number;
  /** Wrong in step after step, also for a client that starts from nothing: no longer waited for. */
  gaveUp: boolean;
  wrongInARow?: number;
}

/** A client that starts from nothing is compared every so many steps. */
export const CHECKPOINT = 20;
/** Every so many steps the step is a burst of this many transactions. */
export const BURST_EVERY = 6;
export const BURST = 6;
/** How long a following client may take to show a step. */
export const PATIENCE_MS = 8_000;
/** Steps in a row a definition may be wrong, also from nothing, before the walk stops waiting for it. */
export const GIVE_UP_AFTER = 3;

export class Walks {
  readonly walks = new Map<number, Followed[]>();
  /** The last step each walk finished. */
  readonly reached = new Map<number, number>();
  server!: TargetServer;
  private readonly made: Names[] = [];
  /** Per client, the last messages it was sent for each key, so that a failure can show them. */
  private readonly trails = new WeakMap<ShapeMirror, Map<string, string[]>>();
  private turn: Promise<unknown> = Promise.resolve();
  private readonly admin: PostgresWireClient;
  private readonly defs: Def[];
  private readonly steps: number;

  constructor(admin: PostgresWireClient, defs: Def[], steps: number) {
    this.admin = admin;
    this.defs = defs;
    this.steps = steps;
  }

  async start(): Promise<void> {
    this.server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });
  }

  async stop(): Promise<void> {
    await this.server?.stop().catch(() => {});
    await this.server?.dropReplicationObjects(this.admin).catch(() => {});
    for (const n of this.made) await this.admin.query(`DROP TABLE IF EXISTS "${n.c}", "${n.p}", "${n.o}"`).catch(() => {});
  }

  /** One query at a time: the admin connection does not queue them itself. */
  private ask(sql: string): Promise<Row[]> {
    const mine = this.turn.then(() => rowsOf(this.admin, sql) as Promise<Row[]>);
    this.turn = mine.catch(() => {});
    return mine;
  }

  private mirrorOf(def: Def, n: Names): ShapeMirror {
    const mirror = new ShapeMirror(() => this.server.port, def.params(n), def.route);
    const trail = new Map<string, string[]>();
    this.trails.set(mirror, trail);
    const apply = mirror.apply.bind(mirror);
    mirror.apply = (messages: ShapeMessage[]): boolean => {
      for (const m of messages) {
        if (!m.key || typeof m.headers.operation !== "string") continue;
        const { operation, ...rest } = m.headers;
        trail.set(m.key, [...(trail.get(m.key) ?? []), `${operation} ${JSON.stringify(m.value)} ${JSON.stringify(rest)}`].slice(-4));
      }
      return apply(messages);
    };
    return mirror;
  }

  private async held(mirror: ShapeMirror, def: Def, n: Names): Promise<string | undefined> {
    try {
      await mirror.catchUp();
    } catch (err) {
      return `the request failed: ${brief(String((err as Error).message), 120)}`;
    }
    if (mirror.refused) return `refused: ${brief(mirror.refused, 160)}`;
    return differenceOf(mirror.rows.values(), await this.ask(def.truth(n)));
  }

  async walk(seed: number): Promise<void> {
    const tag = `${uniqueTag()}_${seed}`;
    const n: Names = { o: `walk_o_${tag}`, p: `walk_p_${tag}`, c: `walk_c_${tag}` };
    this.made.push(n);
    const rand = generator(seed);
    const admin = this.admin;
    await admin.query(`CREATE TABLE "${n.o}" (id int PRIMARY KEY, plan text NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.p}" (id int PRIMARY KEY, org_id int, active boolean NOT NULL, team int NOT NULL)`);
    await admin.query(`CREATE TABLE "${n.c}" (id int PRIMARY KEY, parent_id int, owner_id int, n int NOT NULL, label text NOT NULL DEFAULT 'l0')`);
    await admin.query(`INSERT INTO "${n.o}" SELECT g, CASE WHEN g % 2 = 0 THEN 'pro' ELSE 'free' END FROM generate_series(1, 4) g`);
    await admin.query(`INSERT INTO "${n.p}" SELECT g, CASE WHEN g % 5 = 0 THEN NULL ELSE 1 + g % 5 END, g % 3 <> 0, g % 3 FROM generate_series(1, 10) g`);
    await admin.query(`INSERT INTO "${n.c}" SELECT g, CASE WHEN g % 9 = 0 THEN NULL ELSE 1 + g % 14 END, 1 + g % 12, (g * 37) % 101, 'l' || (g % 5) FROM generate_series(1, 60) g`);

    const followed: Followed[] = this.defs.map((def) => ({ def, mirror: this.mirrorOf(def, n), wrong: [], wrongFromNothing: [], repeatedInserts: 0, repeatedAt: [], refetches: 0, refetchesAcrossRestart: 0, gaveUp: false }));
    this.walks.set(seed, followed);
    const retire = (f: Followed): void => {
      f.repeatedInserts += f.mirror.repeatedInserts.length;
      f.refetches += f.mirror.refetches;
    };

    /**
     * Waits until every following client holds what Postgres holds; the ones that never do are
     * noted and replaced. A definition that is wrong GIVE_UP_AFTER times, each time also for a
     * client that starts from nothing, is not waited for again: the walk would otherwise spend
     * PATIENCE_MS on it in every step.
     */
    const compare = async (where: string, statements: string[]): Promise<void> => {
      let pending = followed.filter((f) => !f.gaveUp);
      const last = new Map<Followed, string>();
      const repeatedBefore = new Map(followed.map((f) => [f, f.mirror.repeatedInserts.length]));
      for (const deadline = Date.now() + PATIENCE_MS; ; await sleep(40)) {
        const outcomes = await Promise.all(pending.map(async (f) => [f, await this.held(f.mirror, f.def, n)] as const));
        pending = outcomes.filter(([, d]) => d !== undefined).map(([f]) => f);
        for (const [f, d] of outcomes) if (d) last.set(f, d);
        if (!pending.length || Date.now() > deadline) break;
      }
      for (const f of followed) {
        const again = f.mirror.repeatedInserts.slice(repeatedBefore.get(f));
        if (again.length && f.repeatedAt.length < 5) f.repeatedAt.push(`${where}: ${again.length} inserts for rows already held, for example ${again[0]}, whose last messages were: ${(this.trails.get(f.mirror)?.get(again[0]!) ?? []).join(" | ")}. Written in that step: ${statements.join(" ")}`);
      }
      for (const f of pending) {
        const fresh = this.mirrorOf(f.def, n);
        const fromNothing = await this.held(fresh, f.def, n);
        if (f.wrong.length < 5) f.wrong.push(`${where}: ${last.get(f)} (a client starting from nothing at that moment: ${fromNothing ?? "right"}). Written in that step: ${statements.join(" ")}`);
        retire(f);
        f.mirror = fresh;
        f.wrongInARow = fromNothing ? (f.wrongInARow ?? 0) + 1 : 0;
        if (f.wrongInARow >= GIVE_UP_AFTER) {
          f.gaveUp = true;
          if (f.wrong.length < 6) f.wrong.push(`wrong in ${GIVE_UP_AFTER} steps in a row, also for a client that starts from nothing: not followed after ${where}`);
        }
      }
    };

    await compare("the first sync", []);
    const half = Math.floor(this.steps / 2);
    for (let step = 1; step <= this.steps; step++) {
      const down = step === half ? this.server : undefined;
      const refetchesBefore = followed.map((f) => f.mirror.refetches);
      if (down) await down.end("SIGTERM");
      const transactions = step % BURST_EVERY === 0 ? BURST : 1;
      const written: string[] = [];
      for (let k = 0; k < transactions; k++) {
        const statements = Array.from({ length: 1 + Math.floor(rand() * 4) }, () => statement(rand, n));
        const rollback = rand() < 0.08;
        await this.ask("BEGIN");
        try {
          for (const sql of statements) await this.ask(sql);
        } catch (err) {
          await this.ask("ROLLBACK").catch(() => {});
          throw new Error(`seed ${seed}, step ${step}: Postgres refused a statement of the walk: ${String((err as Error).message)}`);
        }
        await this.ask(rollback ? "ROLLBACK" : "COMMIT");
        written.push(`BEGIN; ${statements.join("; ")}; ${rollback ? "ROLLBACK" : "COMMIT"}`);
      }
      if (down) this.server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" }, resume: down });
      await compare(`step ${step}${transactions > 1 ? ` (${transactions} transactions back to back)` : ""}${down ? " (written while the server was stopped)" : ""}`, written);
      if (down) followed.forEach((f, i) => void (f.refetchesAcrossRestart = Math.max(0, f.mirror.refetches - refetchesBefore[i]!)));
      if (step % CHECKPOINT === 0 || step === this.steps) {
        await Promise.all(
          followed.map(async (f) => {
            const d = await this.held(this.mirrorOf(f.def, n), f.def, n);
            if (d && f.wrongFromNothing.length < 5) f.wrongFromNothing.push(`after step ${step}: ${d}`);
          })
        );
      }
      this.reached.set(seed, step);
    }
    for (const f of followed) retire(f);
  }
}
