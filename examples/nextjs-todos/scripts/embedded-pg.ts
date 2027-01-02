/**
 * Zero-install embedded Postgres v3 wire server backed by Node 24's built-in `node:sqlite`.
 *
 * Used automatically by `npm run dev` ONLY when no local PostgreSQL server is running
 * on `127.0.0.1:5432` and `DATABASE_URL` is not set — so anyone cloning the repo can run
 * `npm run dev` immediately without installing Docker or PostgreSQL first.
 *
 * Speaks standard PostgreSQL v3 TCP wire protocol (`Simple` + `Extended` queries, transactions,
 * `RETURNING`, and `pg_current_xact_id()`) so Prisma (`@prisma/adapter-pg`) runs unmodified
 * while every committed transaction emits a `CommittedTransaction` (with matching `xid`) into
 * `slipstream-ts`'s `ShapeManager`.
 */

import net from "node:net";
import { DatabaseSync } from "node:sqlite";
import type {
  CommittedTransaction,
  RelationInfo,
  RowData,
  ShapeDefinition,
  SnapshotProvider,
  TableSnapshot,
  WalChange,
} from "slipstream-ts/server";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8");

export const TODOS_RELATION: RelationInfo = {
  oid: 42001,
  schema: "public",
  table: "todos",
  replicaIdentity: "f",
  columns: [
    {
      name: "id",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: true,
      pkIndex: 0,
    },
    {
      name: "list_id",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
    {
      name: "title",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
    {
      name: "completed",
      typeOid: 16,
      typeName: "bool",
      typeMod: -1,
      isKey: false,
    },
    {
      name: "priority",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
    {
      name: "tag",
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
    {
      name: "created_at",
      typeOid: 1184,
      typeName: "timestamptz",
      typeMod: -1,
      isKey: false,
    },
  ],
};

const ALL_TODO_COLUMNS: Array<{ name: keyof SqliteTodoRow; typeOid: number }> = [
  { name: "id", typeOid: 25 },
  { name: "list_id", typeOid: 25 },
  { name: "title", typeOid: 25 },
  { name: "completed", typeOid: 16 },
  { name: "priority", typeOid: 25 },
  { name: "tag", typeOid: 25 },
  { name: "created_at", typeOid: 1184 },
];

const COL_TYPE_MAP: Record<string, number> = {
  id: 25,
  list_id: 25,
  title: 25,
  completed: 16,
  priority: 25,
  tag: 25,
  created_at: 1184,
};

function frame(typeChar: string, payload: Uint8Array): Buffer {
  const out = Buffer.allocUnsafe(5 + payload.byteLength);
  out[0] = typeChar.charCodeAt(0);
  out.writeInt32BE(4 + payload.byteLength, 1);
  out.set(payload, 5);
  return out;
}

function encodeReadyForQuery(txStatus: "I" | "T" | "E" = "I"): Buffer {
  return frame("Z", encoder.encode(txStatus));
}

function encodeCommandComplete(tag: string): Buffer {
  return frame("C", encoder.encode(`${tag}\0`));
}

function encodeError(code: string, message: string): Buffer {
  return frame("E", encoder.encode(`SERROR\0C${code}\0M${message}\0\0`));
}

function encodeRowDescription(
  cols: Array<{ name: string; typeOid: number }>
): Buffer {
  const parts: Uint8Array[] = [];
  let len = 2;
  for (const col of cols) {
    const nameBytes = encoder.encode(`${col.name}\0`);
    const meta = new Uint8Array(18);
    const view = new DataView(meta.buffer);
    view.setInt32(0, TODOS_RELATION.oid, false);
    view.setInt16(4, 1, false);
    view.setInt32(6, col.typeOid, false);
    view.setInt16(10, col.typeOid === 16 ? 1 : -1, false);
    view.setInt32(12, -1, false);
    view.setInt16(16, 0, false);
    parts.push(nameBytes, meta);
    len += nameBytes.byteLength + 18;
  }
  const body = new Uint8Array(len);
  new DataView(body.buffer).setInt16(0, cols.length, false);
  let offset = 2;
  for (const p of parts) {
    body.set(p, offset);
    offset += p.byteLength;
  }
  return frame("T", body);
}

function encodeDataRow(values: Array<string | null>): Buffer {
  const encoded = values.map((v) => (v === null ? null : encoder.encode(v)));
  let len = 2;
  for (const item of encoded) {
    len += 4 + (item ? item.byteLength : 0);
  }
  const body = new Uint8Array(len);
  const view = new DataView(body.buffer);
  view.setInt16(0, values.length, false);
  let offset = 2;
  for (const item of encoded) {
    if (item === null) {
      view.setInt32(offset, -1, false);
      offset += 4;
    } else {
      view.setInt32(offset, item.byteLength, false);
      offset += 4;
      body.set(item, offset);
      offset += item.byteLength;
    }
  }
  return frame("D", body);
}

interface SqliteTodoRow {
  id: string;
  list_id: string;
  title: string;
  completed: number;
  priority: string;
  tag: string;
  created_at: string;
}

function toRowData(row: SqliteTodoRow): RowData {
  return {
    id: row.id,
    list_id: row.list_id,
    title: row.title,
    completed: row.completed === 1 ? "true" : "false",
    priority: row.priority,
    tag: row.tag,
    created_at: row.created_at,
  };
}

function formatColWireValue(row: SqliteTodoRow, colName: string): string | null {
  switch (colName) {
    case "id":
      return row.id;
    case "list_id":
      return row.list_id;
    case "title":
      return row.title;
    case "completed":
      return row.completed === 1 ? "t" : "f";
    case "priority":
      return row.priority;
    case "tag":
      return row.tag;
    case "created_at":
      return row.created_at;
    default:
      return null;
  }
}

function parseBoolParam(val: string | null | undefined): number {
  if (!val) return 0;
  const v = val.toLowerCase();
  return v === "true" || v === "t" || v === "1" ? 1 : 0;
}

function normalizeTimestamp(val: string | null | undefined): string {
  if (!val) return new Date().toISOString();
  const parsed = Date.parse(val);
  return Number.isNaN(parsed) ? val : new Date(parsed).toISOString();
}

function splitTopLevel(input: string, sep = ","): string[] {
  const out: string[] = [];
  let cur = "";
  let depth = 0;
  let inSingle = false;
  let inDouble = false;
  for (let i = 0; i < input.length; i++) {
    const ch = input[i]!;
    if (ch === "'" && !inDouble) {
      inSingle = !inSingle;
      cur += ch;
    } else if (ch === '"' && !inSingle) {
      inDouble = !inDouble;
      cur += ch;
    } else if (!inSingle && !inDouble) {
      if (ch === "(") {
        depth++;
        cur += ch;
      } else if (ch === ")") {
        depth = Math.max(0, depth - 1);
        cur += ch;
      } else if (ch === sep && depth === 0) {
        out.push(cur.trim());
        cur = "";
      } else {
        cur += ch;
      }
    } else {
      cur += ch;
    }
  }
  if (cur.trim().length > 0) out.push(cur.trim());
  return out;
}

function extractBalancedParens(
  input: string,
  startIdx: number
): { content: string; endIdx: number } | null {
  const openIdx = input.indexOf("(", startIdx);
  if (openIdx === -1) return null;
  let depth = 0;
  let inSingle = false;
  let inDouble = false;
  for (let i = openIdx; i < input.length; i++) {
    const ch = input[i]!;
    if (ch === "'" && !inDouble) inSingle = !inSingle;
    else if (ch === '"' && !inSingle) inDouble = !inDouble;
    else if (!inSingle && !inDouble) {
      if (ch === "(") depth++;
      else if (ch === ")") {
        depth--;
        if (depth === 0) {
          return {
            content: input.slice(openIdx + 1, i),
            endIdx: i + 1,
          };
        }
      }
    }
  }
  return null;
}

function parseProjectionColumns(
  selectList: string
): Array<{ name: string; col: string; typeOid: number }> {
  const trimmed = selectList.trim();
  if (trimmed === "*") {
    return ALL_TODO_COLUMNS.map((c) => ({
      name: c.name,
      col: c.name,
      typeOid: c.typeOid,
    }));
  }
  return splitTopLevel(trimmed).map((part) => {
    const asMatch = /\bAS\s+"?([A-Za-z0-9_$.]+)"?\s*$/i.exec(part.trim());
    const rawExpr = asMatch
      ? part.trim().slice(0, asMatch.index).trim()
      : part.trim();
    const castInner = /^CAST\s*\((.+?)\s+AS\s+.+\)$/i.exec(rawExpr);
    const unwrapped = castInner ? castInner[1]! : rawExpr;
    const exprPart = unwrapped.replace(/::[A-Za-z0-9_".[\]]+/g, "").trim();
    const identParts = exprPart
      .split(".")
      .map((s) => s.replace(/^"|"$/g, "").trim());
    const col = identParts[identParts.length - 1]!.toLowerCase();
    const alias = asMatch ? asMatch[1]! : identParts[identParts.length - 1]!;
    return {
      name: alias,
      col,
      typeOid: rawExpr.includes("::text") ? 25 : (COL_TYPE_MAP[col] ?? 25),
    };
  });
}

function parsePostgresArrayLiteral(raw: string): string[] {
  const t = raw.trim();
  if (t.startsWith("[") && t.endsWith("]")) {
    try {
      const arr = JSON.parse(t) as unknown[];
      return arr.map(String);
    } catch {
      // fall through
    }
  }
  if (t.startsWith("{") && t.endsWith("}")) {
    const inner = t.slice(1, -1);
    if (!inner) return [];
    const out: string[] = [];
    let cur = "";
    let inQuotes = false;
    for (let i = 0; i < inner.length; i++) {
      const ch = inner[i]!;
      if (ch === '"' && inner[i - 1] !== "\\") {
        inQuotes = !inQuotes;
      } else if (ch === "," && !inQuotes) {
        out.push(cur);
        cur = "";
      } else {
        cur += ch;
      }
    }
    out.push(cur);
    return out;
  }
  return [t];
}

function splitTopLevelAnd(input: string): string[] {
  const parts: string[] = [];
  let depth = 0;
  let inSingle = false;
  let inDouble = false;
  let lastStart = 0;
  for (let i = 0; i < input.length; i++) {
    const ch = input[i]!;
    if (ch === "'" && !inDouble) inSingle = !inSingle;
    else if (ch === '"' && !inSingle) inDouble = !inDouble;
    else if (!inSingle && !inDouble) {
      if (ch === "(") depth++;
      else if (ch === ")") depth = Math.max(0, depth - 1);
      else if (
        depth === 0 &&
        /^\s+AND\s+/i.test(input.slice(i))
      ) {
        const m = /^\s+AND\s+/i.exec(input.slice(i))!;
        parts.push(input.slice(lastStart, i).trim());
        i += m[0].length - 1;
        lastStart = i + 1;
      }
    }
  }
  parts.push(input.slice(lastStart).trim());
  return parts.filter(Boolean);
}

function filterRowsByWhere(
  rows: SqliteTodoRow[],
  whereClause: string,
  params: Array<string | null>
): SqliteTodoRow[] {
  let w = whereClause.trim();
  while (w.startsWith("(") && w.endsWith(")")) {
    const inner = extractBalancedParens(w, 0);
    if (inner && inner.endIdx === w.length) {
      w = inner.content.trim();
    } else {
      break;
    }
  }

  const conjuncts = splitTopLevelAnd(w);
  if (conjuncts.length > 1) {
    let acc = rows;
    for (const part of conjuncts) {
      acc = filterRowsByWhere(acc, part, params);
    }
    return acc;
  }

  if (!w || /^(?:1\s*=\s*1|TRUE)$/i.test(w)) {
    return rows;
  }
  if (/^(?:1\s*=\s*0|0\s*=\s*1|FALSE)$/i.test(w)) {
    return [];
  }

  const idEqMatch =
    /^(?:(?:"?public"?\.)?"?todos"?\.)?"?id"?\s*=\s*\$(\d+)$/i.exec(w);
  if (idEqMatch) {
    const targetId = String(params[Number(idEqMatch[1]!) - 1] ?? "");
    return rows.filter((r) => r.id === targetId);
  }

  const listIdEqMatch =
    /^(?:(?:"?public"?\.)?"?todos"?\.)?"?list_id"?\s*=\s*\$(\d+)$/i.exec(w);
  if (listIdEqMatch) {
    const targetListId = String(params[Number(listIdEqMatch[1]!) - 1] ?? "");
    return rows.filter((r) => r.list_id === targetListId);
  }

  const inMatch =
    /^(?:(?:"?public"?\.)?"?todos"?\.)?"?id"?\s+IN\s*\(([^)]*)\)$/i.exec(w);
  if (inMatch) {
    const inner = inMatch[1]!.trim();
    if (!inner) return [];
    const tokens = splitTopLevel(inner);
    const ids = new Set<string>();
    for (const tok of tokens) {
      const m = /^\$(\d+)$/.exec(tok.trim());
      if (!m) {
        throw new Error(`Unsupported IN token in embedded-pg: ${tok}`);
      }
      ids.add(String(params[Number(m[1]!) - 1] ?? ""));
    }
    return rows.filter((r) => ids.has(r.id));
  }

  const anyMatch =
    /^(?:(?:"?public"?\.)?"?todos"?\.)?"?id"?\s*=\s*ANY\s*\(\$(\d+)(?:::[A-Za-z0-9_[\]"]+)?\)$/i.exec(
      w
    );
  if (anyMatch) {
    const raw = String(params[Number(anyMatch[1]!) - 1] ?? "{}");
    const ids = new Set(parsePostgresArrayLiteral(raw));
    return rows.filter((r) => ids.has(r.id));
  }

  const completedEqMatch =
    /^(?:(?:"?public"?\.)?"?todos"?\.)?"?completed"?\s*=\s*(?:\$(\d+)|(TRUE|FALSE))$/i.exec(
      w
    );
  if (completedEqMatch) {
    const want = completedEqMatch[1]
      ? parseBoolParam(params[Number(completedEqMatch[1]) - 1])
      : /TRUE/i.test(completedEqMatch[2] ?? "")
        ? 1
        : 0;
    return rows.filter((r) => r.completed === want);
  }

  throw new Error(`Unsupported WHERE predicate in embedded-pg: ${whereClause}`);
}

interface ActiveConnectionTx {
  xid: number;
  changes: WalChange[];
  savepoints: Map<string, number>;
  aborted: boolean;
  releaseLock: () => void;
}

function sanitizeSavepointName(raw: string): string {
  return raw.replace(/[^A-Za-z0-9_$]/g, "_");
}

export class EmbeddedTodosPgServer {
  public port = 0;
  private readonly db: DatabaseSync;
  private server: net.Server | null = null;
  private readonly sockets = new Set<net.Socket>();
  private currentLsn = 0x1000n;
  private currentXid = 500;
  private txListeners: Array<(tx: CommittedTransaction) => Promise<void> | void> =
    [];
  private mutationChain: Promise<void> = Promise.resolve();
  private dbLocked = false;
  private readonly dbLockQueue: Array<() => void> = [];

  constructor(sqlitePath = ":memory:") {
    this.db = new DatabaseSync(sqlitePath);
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS todos (
        id TEXT PRIMARY KEY,
        list_id TEXT NOT NULL DEFAULT 'default',
        title TEXT NOT NULL,
        completed INTEGER NOT NULL DEFAULT 0,
        priority TEXT NOT NULL DEFAULT 'medium',
        tag TEXT NOT NULL DEFAULT 'Engine',
        created_at TEXT NOT NULL
      );
      CREATE TABLE IF NOT EXISTS _wal_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        current_lsn TEXT NOT NULL,
        current_xid INTEGER NOT NULL
      );
    `);

    const meta = this.db
      .prepare("SELECT current_lsn, current_xid FROM _wal_meta WHERE id = 1")
      .get() as { current_lsn: string; current_xid: number } | undefined;
    if (meta) {
      this.currentLsn = BigInt(meta.current_lsn);
      this.currentXid = Number(meta.current_xid);
    } else {
      this.db
        .prepare(
          "INSERT INTO _wal_meta (id, current_lsn, current_xid) VALUES (1, ?, ?)"
        )
        .run(this.currentLsn.toString(), this.currentXid);
    }
  }

  private async acquireDbLock(): Promise<() => void> {
    if (!this.dbLocked) {
      this.dbLocked = true;
    } else {
      await new Promise<void>((resolve) => this.dbLockQueue.push(resolve));
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = this.dbLockQueue.shift();
      if (next) {
        next();
      } else {
        this.dbLocked = false;
      }
    };
  }

  private persistWalMeta(lsn: bigint, xid: number): void {
    this.db
      .prepare(
        "UPDATE _wal_meta SET current_lsn = ?, current_xid = ? WHERE id = 1"
      )
      .run(lsn.toString(), xid);
  }

  get connectionUrl(): string {
    return `postgresql://postgres:password@127.0.0.1:${this.port}/electric`;
  }

  onTransaction(fn: (tx: CommittedTransaction) => Promise<void> | void): void {
    this.txListeners.push(fn);
  }

  readonly snapshotProvider: SnapshotProvider = {
    queryTableSnapshot: async (_def: ShapeDefinition): Promise<TableSnapshot> => {
      const release = await this.acquireDbLock();
      try {
        const rows = this.selectAllRows().map(toRowData);
        return {
          relation: TODOS_RELATION,
          rows,
          lsn: this.currentLsn,
        };
      } finally {
        release();
      }
    },
  };

  async start(port = 0): Promise<number> {
    this.server = net.createServer((socket) => {
      socket.setNoDelay(true);
      this.sockets.add(socket);
      socket.on("close", () => this.sockets.delete(socket));
      const task = this.handleClient(socket).finally(() => {
        this.clientTasks.delete(task);
      });
      this.clientTasks.add(task);
    });

    await new Promise<void>((resolve, reject) => {
      this.server!.once("error", reject);
      this.server!.listen(port, "127.0.0.1", () => resolve());
    });

    const addr = this.server.address();
    this.port = typeof addr === "object" && addr ? addr.port : port;
    return this.port;
  }

  async stop(): Promise<void> {
    const clientPromises = Array.from(this.clientTasks);
    for (const s of this.sockets) s.destroy();
    this.sockets.clear();
    if (this.server) {
      await new Promise<void>((res) => this.server!.close(() => res()));
      this.server = null;
    }
    await Promise.allSettled(clientPromises);
    await this.mutationChain.catch(() => {});
    this.db.close();
  }

  private readonly clientTasks = new Set<Promise<void>>();

  private selectAllRows(dir: "ASC" | "DESC" = "DESC"): SqliteTodoRow[] {
    return this.db
      .prepare(
        `SELECT id, list_id, title, completed, priority, tag, created_at FROM todos ORDER BY created_at ${dir}`
      )
      .all() as unknown as SqliteTodoRow[];
  }

  private selectRowById(id: string): SqliteTodoRow | undefined {
    return this.db
      .prepare(
        "SELECT id, list_id, title, completed, priority, tag, created_at FROM todos WHERE id = ?"
      )
      .get(id) as unknown as SqliteTodoRow | undefined;
  }

  private broadcastCommittedTx(
    xid: number,
    lsn: bigint,
    changes: WalChange[]
  ): Promise<void> {
    if (changes.length === 0) return Promise.resolve();
    const tx: CommittedTransaction = {
      xid,
      lsn,
      commitTimestampUs: BigInt(Date.now()) * 1000n,
      changes,
    };
    this.mutationChain = this.mutationChain.then(async () => {
      for (const listener of this.txListeners) {
        await listener(tx);
      }
    });
    return this.mutationChain;
  }

  private rollbackActiveTx(active: ActiveConnectionTx | null): void {
    if (!active) return;
    try {
      this.db.exec("ROLLBACK");
    } catch {
      // SQLite may have auto-rolled back
    } finally {
      active.releaseLock();
    }
  }

  private describeSql(sql: string): Array<{ name: string; typeOid: number }> | null {
    const normalized = sql.trim().replace(/;$/, "").replace(/\s+/g, " ");

    if (/pg_current_xact_id/i.test(normalized)) {
      const aliasMatch = /\bAS\s+"?([A-Za-z0-9_$]+)"?/i.exec(normalized);
      return [{ name: aliasMatch?.[1] ?? "txid", typeOid: 25 }];
    }

    if (/^SELECT\s+COUNT\(/i.test(normalized)) {
      const aliasMatch = /\bAS\s+"?([A-Za-z0-9_$]+)"?/i.exec(normalized);
      return [{ name: aliasMatch?.[1] ?? "count", typeOid: 20 }];
    }

    if (/^SELECT\s+/i.test(normalized)) {
      const fromMatch = /^SELECT\s+(.+?)\s+FROM\s+/i.exec(normalized);
      if (fromMatch) {
        return parseProjectionColumns(fromMatch[1]!).map((p) => ({
          name: p.name,
          typeOid: p.typeOid,
        }));
      }
      return [{ name: "?column?", typeOid: 25 }];
    }

    const returningMatch = /\bRETURNING\s+(.+)$/i.exec(normalized);
    if (returningMatch) {
      return parseProjectionColumns(returningMatch[1]!).map((p) => ({
        name: p.name,
        typeOid: p.typeOid,
      }));
    }

    return null;
  }

  private async beginConnectionTx(): Promise<ActiveConnectionTx> {
    const releaseLock = await this.acquireDbLock();
    try {
      this.db.exec("BEGIN IMMEDIATE");
      this.currentXid += 1;
      return {
        xid: this.currentXid,
        changes: [],
        savepoints: new Map(),
        aborted: false,
        releaseLock,
      };
    } catch (err) {
      releaseLock();
      throw err;
    }
  }

  private async runWriteWithTx(
    getConnTx: () => ActiveConnectionTx | null,
    fn: () => {
      changes: WalChange[];
      response: {
        columns: Array<{ name: string; typeOid: number }> | null;
        rows: Array<Array<string | null>>;
        tag: string;
      };
    }
  ): Promise<{
    columns: Array<{ name: string; typeOid: number }> | null;
    rows: Array<Array<string | null>>;
    tag: string;
  }> {
    const active = getConnTx();
    if (active) {
      const { changes, response } = fn();
      if (changes.length > 0) {
        active.changes.push(...changes);
      }
      return response;
    }

    const release = await this.acquireDbLock();
    let xid = 0;
    let lsn = 0n;
    let committedChanges: WalChange[] = [];
    let response!: {
      columns: Array<{ name: string; typeOid: number }> | null;
      rows: Array<Array<string | null>>;
      tag: string;
    };
    try {
      this.db.exec("BEGIN IMMEDIATE");
      const out = fn();
      response = out.response;
      committedChanges = out.changes;
      if (committedChanges.length > 0) {
        this.currentXid += 1;
        this.currentLsn += 0x100n;
        xid = this.currentXid;
        lsn = this.currentLsn;
        this.persistWalMeta(lsn, xid);
      }
      this.db.exec("COMMIT");
    } catch (err) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // ignore
      }
      throw err;
    } finally {
      release();
    }

    if (committedChanges.length > 0) {
      await this.broadcastCommittedTx(xid, lsn, committedChanges);
    }
    return response;
  }

  private async runRead<T>(
    getConnTx: () => ActiveConnectionTx | null,
    fn: () => T
  ): Promise<T> {
    if (getConnTx()) {
      return fn();
    }
    const release = await this.acquireDbLock();
    try {
      return fn();
    } finally {
      release();
    }
  }

  private async executeSql(
    sql: string,
    params: Array<string | null>,
    getConnTx: () => ActiveConnectionTx | null,
    setConnTx: (tx: ActiveConnectionTx | null) => void
  ): Promise<{
    columns: Array<{ name: string; typeOid: number }> | null;
    rows: Array<Array<string | null>>;
    tag: string;
  }> {
    const normalized = sql.trim().replace(/;$/, "").replace(/\s+/g, " ");

    if (/^ROLLBACK\s+TO\b/i.test(normalized)) {
      const spMatch = /^ROLLBACK\s+TO\s+(?:SAVEPOINT\s+)?"?([A-Za-z0-9_$]+)"?/i.exec(
        normalized
      );
      const active = getConnTx();
      if (active && spMatch) {
        const sp = sanitizeSavepointName(spMatch[1]!);
        this.db.exec(`ROLLBACK TO SAVEPOINT "${sp}"`);
        const savedLen = active.savepoints.get(sp);
        if (savedLen !== undefined) {
          active.changes.length = savedLen;
        }
        active.aborted = false;
      }
      return { columns: null, rows: [], tag: "ROLLBACK" };
    }

    if (/^ROLLBACK\b/i.test(normalized)) {
      const active = getConnTx();
      setConnTx(null);
      this.rollbackActiveTx(active);
      return { columns: null, rows: [], tag: "ROLLBACK" };
    }

    const existingTx = getConnTx();
    if (existingTx?.aborted && !/^COMMIT\b/i.test(normalized)) {
      const err = new Error(
        "current transaction is aborted, commands ignored until end of transaction block"
      ) as Error & { pgCode?: string };
      err.pgCode = "25P02";
      throw err;
    }

    if (/^BEGIN\b|^START\s+TRANSACTION\b/i.test(normalized)) {
      if (!existingTx) {
        const nextTx = await this.beginConnectionTx();
        setConnTx(nextTx);
      }
      return { columns: null, rows: [], tag: "BEGIN" };
    }

    if (/^COMMIT\b/i.test(normalized)) {
      const active = getConnTx();
      setConnTx(null);
      if (!active) {
        return { columns: null, rows: [], tag: "COMMIT" };
      }
      if (active.aborted) {
        this.rollbackActiveTx(active);
        return { columns: null, rows: [], tag: "ROLLBACK" };
      }
      let committedLsn = this.currentLsn;
      try {
        if (active.changes.length > 0) {
          this.currentLsn += 0x100n;
          committedLsn = this.currentLsn;
        }
        this.persistWalMeta(committedLsn, active.xid);
        this.db.exec("COMMIT");
      } catch (err) {
        try {
          this.db.exec("ROLLBACK");
        } catch {
          // ignore
        }
        throw err;
      } finally {
        active.releaseLock();
      }
      if (active.changes.length > 0) {
        await this.broadcastCommittedTx(
          active.xid,
          committedLsn,
          active.changes
        );
      }
      return { columns: null, rows: [], tag: "COMMIT" };
    }

    if (/^SAVEPOINT\s+/i.test(normalized)) {
      const spMatch = /^SAVEPOINT\s+"?([A-Za-z0-9_$]+)"?/i.exec(normalized);
      const active = getConnTx();
      if (active && spMatch) {
        const sp = sanitizeSavepointName(spMatch[1]!);
        this.db.exec(`SAVEPOINT "${sp}"`);
        active.savepoints.set(sp, active.changes.length);
      }
      return { columns: null, rows: [], tag: "SAVEPOINT" };
    }

    if (/^RELEASE\s+(?:SAVEPOINT\s+)?/i.test(normalized)) {
      const spMatch = /^RELEASE\s+(?:SAVEPOINT\s+)?"?([A-Za-z0-9_$]+)"?/i.exec(
        normalized
      );
      const active = getConnTx();
      if (active && spMatch) {
        const sp = sanitizeSavepointName(spMatch[1]!);
        this.db.exec(`RELEASE SAVEPOINT "${sp}"`);
        active.savepoints.delete(sp);
      }
      return { columns: null, rows: [], tag: "RELEASE" };
    }

    if (/^(?:SET\b|DEALLOCATE\b|DISCARD\b)/i.test(normalized)) {
      return { columns: null, rows: [], tag: "OK" };
    }

    if (/^(?:DO\s+\$\$|CREATE\s+TYPE|CREATE\s+TABLE|ALTER\s+TABLE|CREATE\s+INDEX)/i.test(normalized)) {
      return { columns: null, rows: [], tag: "OK" };
    }

    if (/pg_current_xact_id/i.test(normalized)) {
      let active = getConnTx();
      if (!active) {
        active = await this.beginConnectionTx();
        setConnTx(active);
      }
      const cols = this.describeSql(normalized)!;
      return {
        columns: cols,
        rows: [[String(active.xid)]],
        tag: "SELECT 1",
      };
    }

    if (/^SELECT\s+1\b/i.test(normalized) && !/\bFROM\b/i.test(normalized)) {
      return {
        columns: [{ name: "?column?", typeOid: 23 }],
        rows: [["1"]],
        tag: "SELECT 1",
      };
    }

    // COUNT(*) queries from Prisma (`SELECT COUNT(*) AS "_count$_all" FROM ... [WHERE ...]`)
    if (/^SELECT\s+COUNT\(/i.test(normalized)) {
      return this.runRead(getConnTx, () => {
        const cols = this.describeSql(normalized)!;
        const tailMatch = /\bFROM\s+(?:"?public"?\.)?"?todos"?(.*)$/i.exec(
          normalized
        );
        const tail = tailMatch?.[1] ?? "";
        let matched = this.selectAllRows();
        if (/\bWHERE\b/i.test(tail)) {
          const whereMatch =
            /\bWHERE\s+(.+?)(?:\s+ORDER\s+BY\b|\s+LIMIT\b|\s+OFFSET\b|$)/i.exec(
              tail
            );
          if (whereMatch) {
            matched = filterRowsByWhere(matched, whereMatch[1]!, params);
          }
        }
        return {
          columns: cols,
          rows: [[String(matched.length)]],
          tag: "SELECT 1",
        };
      });
    }

    // SELECT FROM todos
    if (/^SELECT\s+(.+?)\s+FROM\s+(?:"?public"?\.)?"?todos"?/i.test(normalized)) {
      return this.runRead(getConnTx, () => {
        const fromMatch =
          /^SELECT\s+(.+?)\s+FROM\s+(?:"?public"?\.)?"?todos"?(.*)$/i.exec(
            normalized
          )!;
        const proj = parseProjectionColumns(fromMatch[1]!);
        const tail = fromMatch[2] ?? "";
        const asc = /\bORDER\s+BY\b[^]*\bASC\b/i.test(tail);
        let matched = this.selectAllRows(asc ? "ASC" : "DESC");

        if (/\bWHERE\b/i.test(tail)) {
          const whereMatch =
            /\bWHERE\s+(.+?)(?:\s+ORDER\s+BY\b|\s+LIMIT\b|\s+OFFSET\b|$)/i.exec(
              tail
            );
          if (!whereMatch) {
            throw new Error(`Unable to parse SELECT WHERE clause: ${tail}`);
          }
          matched = filterRowsByWhere(matched, whereMatch[1]!, params);
        }

        const limitMatch = /\bLIMIT\s+\$(\d+|\d+)/i.exec(normalized);
        if (limitMatch) {
          const raw = limitMatch[1]!;
          const lim = normalized.includes(`LIMIT $${raw}`)
            ? Number(params[Number(raw) - 1] ?? matched.length)
            : Number(raw);
          if (!Number.isNaN(lim) && lim >= 0) {
            matched = matched.slice(0, lim);
          }
        }

        return {
          columns: proj.map((p) => ({ name: p.name, typeOid: p.typeOid })),
          rows: matched.map((r) =>
            proj.map((p) => formatColWireValue(r, p.col))
          ),
          tag: `SELECT ${matched.length}`,
        };
      });
    }

    // INSERT INTO todos (...) VALUES (...) [RETURNING ...]
    if (/^INSERT\s+INTO\s+(?:"?public"?\.)?"?todos"?/i.test(normalized)) {
      return this.runWriteWithTx(getConnTx, () => {
        const tableHeader = /^INSERT\s+INTO\s+(?:"?public"?\.)?"?todos"?/i.exec(
          normalized
        )!;
        const colsParen = extractBalancedParens(
          normalized,
          tableHeader[0].length
        );
        const valuesKwIdx = colsParen
          ? normalized.toUpperCase().indexOf("VALUES", colsParen.endIdx)
          : normalized.toUpperCase().indexOf("VALUES");
        const valsParen =
          valuesKwIdx !== -1
            ? extractBalancedParens(normalized, valuesKwIdx)
            : null;

        const colNames = colsParen
          ? splitTopLevel(colsParen.content).map((c) =>
              c.replace(/"/g, "").trim().toLowerCase()
            )
          : ["id", "list_id", "title", "completed", "priority", "tag", "created_at"];
        const valTokens = valsParen
          ? splitTopLevel(valsParen.content)
          : ["$1", "$2", "$3", "$4", "$5", "$6", "$7"];

        const record: Record<string, string | null> = {};
        for (let i = 0; i < colNames.length; i++) {
          const col = colNames[i]!;
          const tok = valTokens[i] ?? "";
          const pMatch = /\$(\d+)/.exec(tok);
          if (pMatch) {
            record[col] = params[Number(pMatch[1]!) - 1] ?? null;
          } else if (/^DEFAULT$|^CURRENT_TIMESTAMP$|^NOW\(\)$/i.test(tok)) {
            record[col] = null;
          } else {
            record[col] = tok.replace(/^'|'$/g, "");
          }
        }

        const inserted: SqliteTodoRow = {
          id: String(record.id ?? crypto.randomUUID()),
          list_id: String(record.list_id ?? "default"),
          title: String(record.title ?? ""),
          completed: parseBoolParam(record.completed),
          priority: String(record.priority ?? "medium"),
          tag: String(record.tag ?? "Engine"),
          created_at: normalizeTimestamp(record.created_at),
        };

        this.db
          .prepare(
            "INSERT INTO todos (id, list_id, title, completed, priority, tag, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
          )
          .run(
            inserted.id,
            inserted.list_id,
            inserted.title,
            inserted.completed,
            inserted.priority,
            inserted.tag,
            inserted.created_at
          );

        const changes: WalChange[] = [
          {
            kind: "insert",
            relation: TODOS_RELATION,
            newRow: toRowData(inserted),
          },
        ];

        const returningMatch = /\bRETURNING\s+(.+)$/i.exec(normalized);
        if (returningMatch) {
          const proj = parseProjectionColumns(returningMatch[1]!);
          return {
            changes,
            response: {
              columns: proj.map((p) => ({ name: p.name, typeOid: p.typeOid })),
              rows: [proj.map((p) => formatColWireValue(inserted, p.col))],
              tag: "INSERT 0 1",
            },
          };
        }
        return {
          changes,
          response: { columns: null, rows: [], tag: "INSERT 0 1" },
        };
      });
    }

    // UPDATE todos SET ... WHERE ... [RETURNING ...]
    if (/^UPDATE\s+(?:"?public"?\.)?"?todos"?\s+SET\s+/i.test(normalized)) {
      return this.runWriteWithTx(getConnTx, () => {
        const updMatch =
          /^UPDATE\s+(?:"?public"?\.)?"?todos"?\s+SET\s+(.+?)\s+WHERE\s+(.+?)(?:\s+RETURNING\s+(.+))?$/i.exec(
            normalized
          );
        if (!updMatch) {
          return {
            changes: [],
            response: { columns: null, rows: [], tag: "UPDATE 0" },
          };
        }

        const setClause = updMatch[1]!;
        const whereClause = updMatch[2]!;
        const returningClause = updMatch[3];

        const matched = filterRowsByWhere(
          this.selectAllRows(),
          whereClause,
          params
        );
        const before = matched[0];
        if (!before) {
          return {
            changes: [],
            response: {
              columns: returningClause
                ? parseProjectionColumns(returningClause).map((p) => ({
                    name: p.name,
                    typeOid: p.typeOid,
                  }))
                : null,
              rows: [],
              tag: "UPDATE 0",
            },
          };
        }

        const after: SqliteTodoRow = { ...before };
        for (const assign of splitTopLevel(setClause)) {
          const eqIdx = assign.indexOf("=");
          if (eqIdx === -1) continue;
          const col = assign
            .slice(0, eqIdx)
            .replace(/"/g, "")
            .trim()
            .toLowerCase();
          const rhs = assign.slice(eqIdx + 1).trim();
          const pMatch = /\$(\d+)/.exec(rhs);
          const val = pMatch
            ? params[Number(pMatch[1]!) - 1]
            : rhs.replace(/^'|'$/g, "");

          if (col === "title" && val !== null && val !== undefined) {
            after.title = String(val);
          } else if (col === "list_id" && val !== null && val !== undefined) {
            after.list_id = String(val);
          } else if (col === "completed") {
            after.completed = parseBoolParam(val);
          } else if (col === "priority" && val !== null && val !== undefined) {
            after.priority = String(val);
          } else if (col === "tag" && val !== null && val !== undefined) {
            after.tag = String(val);
          } else if (col === "created_at" && val !== null && val !== undefined) {
            after.created_at = normalizeTimestamp(val);
          }
        }

        this.db
          .prepare(
            "UPDATE todos SET list_id = ?, title = ?, completed = ?, priority = ?, tag = ?, created_at = ? WHERE id = ?"
          )
          .run(
            after.list_id,
            after.title,
            after.completed,
            after.priority,
            after.tag,
            after.created_at,
            after.id
          );

        const changes: WalChange[] = [
          {
            kind: "update",
            relation: TODOS_RELATION,
            oldRow: toRowData(before),
            keyRow: null,
            newRow: toRowData(after),
            unchangedToastColumns: new Set(),
          },
        ];

        if (returningClause) {
          const proj = parseProjectionColumns(returningClause);
          return {
            changes,
            response: {
              columns: proj.map((p) => ({ name: p.name, typeOid: p.typeOid })),
              rows: [proj.map((p) => formatColWireValue(after, p.col))],
              tag: "UPDATE 1",
            },
          };
        }
        return {
          changes,
          response: { columns: null, rows: [], tag: "UPDATE 1" },
        };
      });
    }

    // DELETE FROM todos [WHERE ...] [RETURNING ...]
    if (/^DELETE\s+FROM\s+(?:"?public"?\.)?"?todos"?/i.test(normalized)) {
      return this.runWriteWithTx(getConnTx, () => {
        const delMatch =
          /^DELETE\s+FROM\s+(?:"?public"?\.)?"?todos"?(?:\s+WHERE\s+(.+?))?(?:\s+RETURNING\s+(.+))?$/i.exec(
            normalized
          );
        const whereClause = delMatch?.[1] ?? "";
        const returningClause = delMatch?.[2];

        const targets = filterRowsByWhere(
          this.selectAllRows(),
          whereClause,
          params
        );

        const delStmt = this.db.prepare("DELETE FROM todos WHERE id = ?");
        for (const row of targets) {
          delStmt.run(row.id);
        }

        const changes: WalChange[] = targets.map((r) => {
          const oldRow = toRowData(r);
          return {
            kind: "delete" as const,
            relation: TODOS_RELATION,
            oldRow,
            keyRow: oldRow,
          };
        });

        if (returningClause) {
          const proj = parseProjectionColumns(returningClause);
          return {
            changes,
            response: {
              columns: proj.map((p) => ({ name: p.name, typeOid: p.typeOid })),
              rows: targets.map((r) =>
                proj.map((p) => formatColWireValue(r, p.col))
              ),
              tag: `DELETE ${targets.length}`,
            },
          };
        }
        return {
          changes,
          response: {
            columns: null,
            rows: [],
            tag: `DELETE ${targets.length}`,
          },
        };
      });
    }

    return { columns: null, rows: [], tag: "OK" };
  }

  private async handleClient(socket: net.Socket): Promise<void> {
    let buffer: Buffer = Buffer.alloc(0);
    let closed = false;
    const txHolder: { current: ActiveConnectionTx | null } = { current: null };
    const getActiveTx = () => txHolder.current;
    const setActiveTx = (next: ActiveConnectionTx | null) => {
      txHolder.current = next;
    };
    const waiters: Array<() => void> = [];

    socket.on("data", (chunk: Buffer) => {
      buffer =
        buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([buffer, chunk]);
      const w = waiters.shift();
      if (w) w();
    });
    const markClosed = () => {
      closed = true;
      while (waiters.length > 0) waiters.shift()!();
    };
    socket.on("close", markClosed);
    socket.on("error", markClosed);

    const waitBytes = async (n: number): Promise<boolean> => {
      while (buffer.length < n && !closed) {
        await new Promise<void>((res) => waiters.push(res));
      }
      return buffer.length >= n;
    };

    if (!(await waitBytes(8))) return;
    let startupLen = buffer.readInt32BE(0);
    const startupCode = buffer.readInt32BE(4);
    if (startupLen === 8 && startupCode === 80877103) {
      buffer = buffer.subarray(8);
      socket.write("N");
      if (!(await waitBytes(8))) return;
      startupLen = buffer.readInt32BE(0);
    }
    if (!(await waitBytes(startupLen))) return;
    buffer = buffer.subarray(startupLen);

    const authOk = Buffer.alloc(4);
    authOk.writeInt32BE(0, 0);
    socket.write(frame("R", authOk));
    socket.write(frame("S", encoder.encode("server_version\0" + "17.0\0")));
    socket.write(frame("S", encoder.encode("client_encoding\0" + "UTF8\0")));
    socket.write(frame("S", encoder.encode("TimeZone\0" + "UTC\0")));
    const keyData = Buffer.alloc(8);
    keyData.writeInt32BE(1, 0);
    keyData.writeInt32BE(2, 4);
    socket.write(frame("K", keyData));
    socket.write(encodeReadyForQuery("I"));

    const statements = new Map<string, string>();
    const portals = new Map<
      string,
      { sql: string; params: Array<string | null> }
    >();

    const txStateChar = (): "I" | "T" | "E" =>
      !txHolder.current ? "I" : txHolder.current.aborted ? "E" : "T";

    try {
      while (!closed) {
        if (!(await waitBytes(5))) break;
        const type = String.fromCharCode(buffer[0]!);
        const len = buffer.readInt32BE(1);
        if (!(await waitBytes(1 + len))) break;
        const payload = buffer.subarray(5, 1 + len);
        buffer = buffer.subarray(1 + len);

        if (type === "X") {
          socket.end();
          return;
        }

        if (type === "Q") {
          const sql = decoder
            .decode(payload.subarray(0, payload.length - 1))
            .trim();
          try {
            const result = await this.executeSql(
              sql,
              [],
              getActiveTx,
              setActiveTx
            );
            if (result.columns) {
              socket.write(encodeRowDescription(result.columns));
              for (const row of result.rows) {
                socket.write(encodeDataRow(row));
              }
            }
            socket.write(encodeCommandComplete(result.tag));
          } catch (err) {
            if (txHolder.current) txHolder.current.aborted = true;
            const code =
              (err as { pgCode?: string })?.pgCode ??
              (err instanceof Error && /UNIQUE constraint failed/i.test(err.message)
                ? "23505"
                : "XX000");
            socket.write(
              encodeError(
                code,
                err instanceof Error ? err.message : String(err)
              )
            );
          }
          socket.write(encodeReadyForQuery(txStateChar()));
          continue;
        }

        if (type === "P") {
          let pos = 0;
          const nameEnd = payload.indexOf(0, pos);
          const stmtName = decoder.decode(payload.subarray(pos, nameEnd));
          pos = nameEnd + 1;
          const sqlEnd = payload.indexOf(0, pos);
          const sql = decoder.decode(payload.subarray(pos, sqlEnd));
          statements.set(stmtName, sql);
          socket.write(frame("1", new Uint8Array(0)));
          continue;
        }

        if (type === "B") {
          let pos = 0;
          const portalEnd = payload.indexOf(0, pos);
          const portalName = decoder.decode(payload.subarray(pos, portalEnd));
          pos = portalEnd + 1;
          const stmtEnd = payload.indexOf(0, pos);
          const stmtName = decoder.decode(payload.subarray(pos, stmtEnd));
          pos = stmtEnd + 1;

          const numFormats = payload.readInt16BE(pos);
          pos += 2;
          const formatCodes: number[] = [];
          for (let i = 0; i < numFormats; i++) {
            formatCodes.push(payload.readInt16BE(pos));
            pos += 2;
          }

          const numParams = payload.readInt16BE(pos);
          pos += 2;
          const params: Array<string | null> = [];
          for (let i = 0; i < numParams; i++) {
            const pLen = payload.readInt32BE(pos);
            pos += 4;
            if (pLen === -1) {
              params.push(null);
            } else {
              const raw = payload.subarray(pos, pos + pLen);
              pos += pLen;
              const fmt =
                formatCodes.length === 1
                  ? formatCodes[0]!
                  : (formatCodes[i] ?? 0);
              if (fmt === 1 && pLen === 1) {
                params.push(raw[0] === 1 ? "true" : "false");
              } else {
                params.push(decoder.decode(raw));
              }
            }
          }

          portals.set(portalName, {
            sql: statements.get(stmtName) ?? "",
            params,
          });
          socket.write(frame("2", new Uint8Array(0)));
          continue;
        }

        if (type === "D") {
          const kind = String.fromCharCode(payload[0]!);
          const nameEnd = payload.indexOf(0, 1);
          const name = decoder.decode(payload.subarray(1, nameEnd));
          const sql =
            kind === "P"
              ? (portals.get(name)?.sql ?? "")
              : (statements.get(name) ?? "");
          if (kind === "S") {
            const emptyParams = new Uint8Array(2);
            socket.write(frame("t", emptyParams));
          }
          const cols = this.describeSql(sql);
          if (cols) {
            socket.write(encodeRowDescription(cols));
          } else {
            socket.write(frame("n", new Uint8Array(0)));
          }
          continue;
        }

        if (type === "E") {
          const nameEnd = payload.indexOf(0, 0);
          const portalName = decoder.decode(payload.subarray(0, nameEnd));
          const portal = portals.get(portalName);
          if (!portal) {
            socket.write(encodeCommandComplete("OK"));
            continue;
          }
          try {
            const result = await this.executeSql(
              portal.sql,
              portal.params,
              getActiveTx,
              setActiveTx
            );
            for (const row of result.rows) {
              socket.write(encodeDataRow(row));
            }
            socket.write(encodeCommandComplete(result.tag));
          } catch (err) {
            if (txHolder.current) txHolder.current.aborted = true;
            const code =
              (err as { pgCode?: string })?.pgCode ??
              (err instanceof Error && /UNIQUE constraint failed/i.test(err.message)
                ? "23505"
                : "XX000");
            socket.write(
              encodeError(
                code,
                err instanceof Error ? err.message : String(err)
              )
            );
          }
          continue;
        }

        if (type === "C") {
          socket.write(frame("3", new Uint8Array(0)));
          continue;
        }

        if (type === "S") {
          socket.write(encodeReadyForQuery(txStateChar()));
          continue;
        }
      }
    } finally {
      if (txHolder.current) {
        const leftover = txHolder.current;
        txHolder.current = null;
        this.rollbackActiveTx(leftover);
      }
    }
  }
}
