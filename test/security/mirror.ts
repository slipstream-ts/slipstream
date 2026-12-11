/**
 * A client that keeps a copy of one shape, the way an application does: it reads until
 * the server says it is up to date, applies inserts, updates and deletes by key, and
 * starts over when it is told to (409 or must-refetch). With the route `/v1/query` and
 * a `sql` parameter it keeps the answer of a live query the same way.
 *
 * For a shape whose filter has a subquery it follows the tag protocol. Rows whose tags
 * are in the upstream format (a slot for every entry of `active_conditions`, joined with
 * `/`) are kept by the rules of the TanStack client in `tag-rules.ts`. Rows tagged the
 * way this server tagged them before (slots joined with `|`, a tag only for an OR branch
 * that holds) are kept the way the client in `src/client/shape-stream.ts` did: a
 * `move-out` event removes the tags that match its patterns, and a row whose last tag is
 * gone is dropped. The first tagged row of a sync decides which.
 */

import { messagesOf, qs, request, type ShapeMessage } from "./harness.ts";
import { TanStackTags, inUpstreamFormat, type Pattern } from "./tag-rules.ts";

export type Row = Record<string, unknown>;

export class ShapeMirror {
  readonly rows = new Map<string, Row>();
  /** Set when the server refused the definition: status and the start of the body. */
  refused: string | undefined;
  /** How often the server made this client start over. */
  refetches = 0;
  /**
   * Inserts the server sent for a key this client already held. Recorded, never acted
   * on. (A delete for a key the client does not hold is not recorded: compaction leaves
   * such deletes in the log on purpose.)
   */
  readonly repeatedInserts: string[] = [];
  private readonly tags = new Map<string, Set<string>>();
  /** Set by the first tagged row: true when the tags are in the upstream format. */
  private upstream: boolean | undefined;
  private readonly upstreamTags = new TanStackTags();
  private handle = "";
  private offset = "-1";
  private readonly port: () => number;
  private readonly params: Record<string, string>;
  private readonly route: string;

  constructor(port: () => number, params: Record<string, string>, route = "/v1/shape") {
    this.port = port;
    this.params = params;
    this.route = route;
  }

  /** Forget everything held, as after a 409. */
  startOver(handle?: string): void {
    this.rows.clear();
    this.tags.clear();
    this.upstream = undefined;
    this.upstreamTags.reset();
    this.refetches++;
    this.handle = handle ?? "";
    this.offset = "-1";
  }

  private moveOut(patterns: Pattern[]): void {
    if (this.upstream) {
      for (const key of this.upstreamTags.moveOut(patterns)) this.rows.delete(key);
      return;
    }
    for (const [key, set] of [...this.tags]) {
      for (const tag of [...set]) {
        const parts = tag.split("|");
        if (patterns.some((p) => parts[p.pos] === p.value)) set.delete(tag);
      }
      if (set.size === 0) {
        this.tags.delete(key);
        this.rows.delete(key);
      }
    }
  }

  /**
   * Applies one batch of messages, whatever transport brought it. Returns true when the
   * server said to start over (the rows are dropped; the caller asks again from the start).
   */
  apply(messages: ShapeMessage[]): boolean {
    if (messages.some((m) => m.headers.control === "must-refetch")) {
      this.startOver();
      return true;
    }
    for (const m of messages) {
      if (m.headers.event === "move-out") {
        this.moveOut((m.headers.patterns ?? []) as Pattern[]);
        continue;
      }
      if (m.headers.event === "move-in") {
        if (this.upstream) this.upstreamTags.moveIn((m.headers.patterns ?? []) as Pattern[]);
        continue;
      }
      if (!m.key || typeof m.headers.operation !== "string") continue;
      const op = m.headers.operation;
      const added = (m.headers.tags ?? []) as string[];
      const removed = (m.headers.removed_tags ?? []) as string[];
      const active = m.headers.active_conditions as boolean[] | undefined;
      if (this.upstream === undefined && added.length) this.upstream = inUpstreamFormat(added, active);
      if (this.upstream) {
        if (op === "insert" && this.rows.has(m.key)) this.repeatedInserts.push(m.key);
        if (op === "delete") {
          this.rows.delete(m.key);
          this.upstreamTags.forget(m.key);
          continue;
        }
        this.rows.set(m.key, op === "insert" ? { ...(m.value ?? {}) } : { ...(this.rows.get(m.key) ?? {}), ...(m.value ?? {}) });
        this.upstreamTags.take(m.key, m.headers.tags as string[] | undefined, m.headers.removed_tags as string[] | undefined, active);
        continue;
      }
      if (op === "insert") {
        if (this.rows.has(m.key)) this.repeatedInserts.push(m.key);
        this.rows.set(m.key, { ...(m.value ?? {}) });
        if (added.length) this.tags.set(m.key, new Set([...(this.tags.get(m.key) ?? []), ...added]));
      } else if (op === "update") {
        this.rows.set(m.key, { ...(this.rows.get(m.key) ?? {}), ...(m.value ?? {}) });
        if (added.length || removed.length) {
          const set = this.tags.get(m.key) ?? new Set<string>();
          for (const tag of removed) set.delete(tag);
          for (const tag of added) set.add(tag);
          if (set.size) this.tags.set(m.key, set);
          else this.tags.delete(m.key);
        }
      } else if (op === "delete") {
        this.rows.delete(m.key);
        this.tags.delete(m.key);
      }
    }
    return false;
  }

  /** Reads until the server says there is no more for now, or refuses. */
  async catchUp(): Promise<void> {
    this.refused = undefined;
    for (let i = 0; i < 100; i++) {
      const query = qs({ ...this.params, offset: this.offset, ...(this.handle ? { handle: this.handle } : {}) });
      const res = await request(this.port(), `${this.route}?${query}`, { timeoutMs: 15_000 });
      if (res.status === 409) {
        this.startOver(res.headers["electric-handle"]);
        continue;
      }
      if (res.status !== 200) {
        this.refused = `${res.status} ${res.body.slice(0, 200)}`;
        return;
      }
      this.handle = res.headers["electric-handle"] ?? this.handle;
      this.offset = res.headers["electric-offset"] ?? this.offset;
      if (this.apply(messagesOf(res))) continue;
      if ("electric-up-to-date" in res.headers) return;
    }
    throw new Error("the server never said the client was up to date");
  }
}

/** One row as text that compares equal whatever the order of its columns. */
export function canonicalRow(row: Row): string {
  return JSON.stringify(
    Object.keys(row)
      .sort()
      .map((k) => [k, row[k] === null || row[k] === undefined ? null : String(row[k])])
  );
}
