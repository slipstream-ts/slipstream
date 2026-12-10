/**
 * A client that keeps a copy of one shape, the way an application does: it reads until
 * the server says it is up to date, applies inserts, updates and deletes by key, and
 * starts over when it is told to (409 or must-refetch). With the route `/v1/query` and
 * a `sql` parameter it keeps the answer of a live query the same way.
 */

import { messagesOf, qs, request } from "./harness.ts";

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

  private startOver(handle?: string): void {
    this.rows.clear();
    this.refetches++;
    this.handle = handle ?? "";
    this.offset = "-1";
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
      const messages = messagesOf(res);
      if (messages.some((m) => m.headers.control === "must-refetch")) {
        this.startOver();
        continue;
      }
      for (const m of messages) {
        if (!m.key) continue;
        const op = m.headers.operation;
        if (op === "insert") {
          if (this.rows.has(m.key)) this.repeatedInserts.push(m.key);
          this.rows.set(m.key, { ...(m.value ?? {}) });
        } else if (op === "update") this.rows.set(m.key, { ...(this.rows.get(m.key) ?? {}), ...(m.value ?? {}) });
        else if (op === "delete") this.rows.delete(m.key);
      }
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
