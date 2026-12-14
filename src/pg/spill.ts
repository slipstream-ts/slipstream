import { DatabaseSync } from "node:sqlite";
import type { RelationInfo, RowData, WalChange } from "../types.ts";

// The empty filename asks SQLite for a private, automatically deleted temporary
// file. This is scratch data only. PostgreSQL can resend it until publication.
export class TransactionSpill {
  private readonly db = new DatabaseSync("");
  private readonly relations = new Map<string, RelationInfo>();
  private readonly puts = new Map<string, ReturnType<DatabaseSync["prepare"]>>();
  private closed = false;
  readonly mixed = new Set<string>();

  constructor() {
    try {
      this.db.exec(`
        PRAGMA journal_mode=OFF;
        PRAGMA cache_size=-2048;
        BEGIN
      `);
    } catch (err) {
      this.close();
      throw err;
    }
  }

  append(change: WalChange): boolean {
    if (change.kind === "truncate") return false;
    const { relation, ...data } = change;
    const name = relation.schema + "." + relation.table;
    const previous = this.relations.get(name);
    if (previous && previous !== relation) return false;
    if (!previous) {
      this.relations.set(name, relation);
      // Use only local ordinals in SQL. One append-only table per relation
      // avoids a duplicate B-tree index over every row of a large import.
      const table = "changes_" + this.relations.size;
      this.db.exec("CREATE TABLE " + table + " (body TEXT)");
      this.puts.set(name, this.db.prepare("INSERT INTO " + table + " VALUES (?)"));
    }
    if (change.kind !== "insert") this.mixed.add(name);
    this.puts
      .get(name)!
      .run(
        JSON.stringify(
          change.kind === "update"
            ? { ...data, unchangedToastColumns: [...change.unchangedToastColumns] }
            : data
        )
      );
    return true;
  }

  *pages(name: string): Generator<WalChange[]> {
    const relation = this.relations.get(name);
    if (!relation) return;
    const id = [...this.relations.keys()].indexOf(name) + 1;
    const scan = this.db.prepare("SELECT body FROM changes_" + id + " ORDER BY rowid");
    let page: WalChange[] = [];
    let bytes = 0;
    for (const row of scan.iterate()) {
      const body = row.body as string;
      const c = JSON.parse(body);
      c.relation = relation;
      if (c.kind === "update") c.unchangedToastColumns = new Set(c.unchangedToastColumns);
      page.push(c);
      bytes += body.length;
      if (page.length >= 512 || bytes >= 256 * 1024) {
        yield page;
        page = [];
        bytes = 0;
      }
    }
    if (page.length) yield page;
  }

  overlay(): SpillOverlay {
    return new SpillOverlay(this.db);
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.db.close();
  }
}

export interface OverlayRow {
  before: RowData | undefined;
  current: RowData | null;
}

export class ChangePage {
  readonly rows = new Map<string, OverlayRow>();
  readonly from = new Map<string, string>();
  readonly to = new Map<string, string>();
}

// Preserve the first occurrence order (rowid), even when the same key is
// touched in many pages. Only a page of decoded row images is resident.
export class SpillOverlay {
  private readonly db: DatabaseSync;
  private readonly read;
  private readonly write;
  constructor(db: DatabaseSync) {
    this.db = db;
    db.exec(`DROP TABLE IF EXISTS overlay;
      CREATE TABLE overlay (k TEXT UNIQUE, images TEXT, src TEXT, dst TEXT)`);
    this.read = db.prepare("SELECT images FROM overlay WHERE k=?");
    this.write = db.prepare(`INSERT INTO overlay VALUES (?,?,?,?)
      ON CONFLICT(k) DO UPDATE SET images=excluded.images,
      src=coalesce(excluded.src,src),dst=coalesce(excluded.dst,dst)`);
  }

  get(key: string): OverlayRow | undefined {
    const row = this.read.get(key);
    return row ? JSON.parse(row.images as string) : undefined;
  }

  save(page: ChangePage): void {
    for (const [k, v] of page.rows) {
      this.write.run(k, JSON.stringify(v), page.from.get(k) ?? null, page.to.get(k) ?? null);
    }
  }

  *pages(): Generator<ChangePage> {
    let page = new ChangePage();
    let bytes = 0;
    for (const row of this.db.prepare("SELECT * FROM overlay ORDER BY rowid").iterate()) {
      const k = row.k as string;
      page.rows.set(k, JSON.parse(row.images as string));
      if (row.src !== null) page.from.set(k, row.src as string);
      if (row.dst !== null) page.to.set(k, row.dst as string);
      bytes += (row.images as string).length;
      if (page.rows.size >= 512 || bytes >= 256 * 1024) {
        yield page;
        page = new ChangePage();
        bytes = 0;
      }
    }
    if (page.rows.size) yield page;
  }
}
