/**
 * Zero-install embedded Postgres v3 wire server backed by Node 24's built-in `node:sqlite`.
 *
 * Used automatically by `npm run dev` ONLY when no local PostgreSQL server is running
 * on `127.0.0.1:5432` and `DATABASE_URL` is not set — so anyone cloning the repo can run
 * `npm run dev` immediately without installing Docker or PostgreSQL first.
 *
 * Speaks standard PostgreSQL v3 TCP wire protocol (`Simple` + `Extended` queries) so
 * Next.js API routes use unmodified `pg` (`node-postgres`) `Pool`, while every committed
 * mutation emits a `CommittedTransaction` directly into `electric-ts`'s `ShapeManager`.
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
} from "../../../src/types.ts";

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
      typeOid: 25,
      typeName: "text",
      typeMod: -1,
      isKey: false,
    },
  ],
};

const SELECT_TODOS_COLUMNS = [
  { name: "id", typeOid: 25 },
  { name: "title", typeOid: 25 },
  { name: "completed", typeOid: 16 },
  { name: "priority", typeOid: 25 },
  { name: "tag", typeOid: 25 },
  { name: "created_at", typeOid: 25 },
];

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
  title: string;
  completed: number;
  priority: string;
  tag: string;
  created_at: string;
}

function toRowData(row: SqliteTodoRow): RowData {
  return {
    id: row.id,
    title: row.title,
    completed: row.completed === 1 ? "true" : "false",
    priority: row.priority,
    tag: row.tag,
    created_at: row.created_at,
  };
}

function toWireValues(row: SqliteTodoRow): Array<string | null> {
  return [
    row.id,
    row.title,
    row.completed === 1 ? "t" : "f",
    row.priority,
    row.tag,
    row.created_at,
  ];
}

function parseBoolParam(val: string | null | undefined): number {
  if (!val) return 0;
  const v = val.toLowerCase();
  return v === "true" || v === "t" || v === "1" ? 1 : 0;
}

export class EmbeddedTodosPgServer {
  public port = 0;
  private readonly db: DatabaseSync;
  private server: net.Server | null = null;
  private readonly sockets = new Set<net.Socket>();
  private currentLsn = 0x1000n;
  private currentXid = 100;
  private txListeners: Array<(tx: CommittedTransaction) => Promise<void> | void> =
    [];
  private mutationChain: Promise<void> = Promise.resolve();

  constructor(sqlitePath = ":memory:") {
    this.db = new DatabaseSync(sqlitePath);
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS todos (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        completed INTEGER NOT NULL DEFAULT 0,
        priority TEXT NOT NULL DEFAULT 'medium',
        tag TEXT NOT NULL DEFAULT 'Engine',
        created_at TEXT NOT NULL
      );
    `);
  }

  get connectionUrl(): string {
    return `postgresql://postgres:password@127.0.0.1:${this.port}/electric`;
  }

  onTransaction(fn: (tx: CommittedTransaction) => Promise<void> | void): void {
    this.txListeners.push(fn);
  }

  readonly snapshotProvider: SnapshotProvider = {
    queryTableSnapshot: async (_def: ShapeDefinition): Promise<TableSnapshot> => {
      const rows = this.selectAllRows().map(toRowData);
      return {
        relation: TODOS_RELATION,
        rows,
        lsn: this.currentLsn,
      };
    },
  };

  async start(port = 0): Promise<number> {
    this.server = net.createServer((socket) => {
      socket.setNoDelay(true);
      this.sockets.add(socket);
      socket.on("close", () => this.sockets.delete(socket));
      void this.handleClient(socket);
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
    for (const s of this.sockets) s.destroy();
    this.sockets.clear();
    if (this.server) {
      await new Promise<void>((res) => this.server!.close(() => res()));
      this.server = null;
    }
    await this.mutationChain.catch(() => {});
    this.db.close();
  }

  private selectAllRows(): SqliteTodoRow[] {
    return this.db
      .prepare(
        "SELECT id, title, completed, priority, tag, created_at FROM todos ORDER BY created_at DESC"
      )
      .all() as unknown as SqliteTodoRow[];
  }

  private selectRowById(id: string): SqliteTodoRow | undefined {
    return this.db
      .prepare(
        "SELECT id, title, completed, priority, tag, created_at FROM todos WHERE id = ?"
      )
      .get(id) as unknown as SqliteTodoRow | undefined;
  }

  private emitTx(changes: WalChange[]): Promise<void> {
    if (changes.length === 0) return Promise.resolve();
    this.currentLsn += 0x100n;
    this.currentXid += 1;
    const tx: CommittedTransaction = {
      xid: this.currentXid,
      lsn: this.currentLsn,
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

  private describeSql(sql: string): Array<{ name: string; typeOid: number }> | null {
    const normalized = sql.trim().replace(/\s+/g, " ");
    if (/^SELECT\s+COUNT\(\*\)\s+AS\s+count/i.test(normalized)) {
      return [{ name: "count", typeOid: 20 }];
    }
    if (/^SELECT\s+/i.test(normalized)) {
      return SELECT_TODOS_COLUMNS;
    }
    return null;
  }

  private async executeSql(
    sql: string,
    params: Array<string | null>
  ): Promise<{
    columns: Array<{ name: string; typeOid: number }> | null;
    rows: Array<Array<string | null>>;
    tag: string;
  }> {
    const normalized = sql.trim().replace(/;$/, "").replace(/\s+/g, " ");

    if (/^CREATE\s+TABLE/i.test(normalized)) {
      return { columns: null, rows: [], tag: "CREATE TABLE" };
    }

    if (/^SELECT\s+COUNT\(\*\)\s+AS\s+count\s+FROM\s+(?:public\.)?todos/i.test(normalized)) {
      const row = this.db
        .prepare("SELECT COUNT(*) AS count FROM todos")
        .get() as { count: number };
      return {
        columns: [{ name: "count", typeOid: 20 }],
        rows: [[String(row.count)]],
        tag: "SELECT 1",
      };
    }

    if (/^SELECT\s+.*FROM\s+(?:public\.)?todos\s+WHERE\s+id\s*=\s*\$1/i.test(normalized)) {
      const found = this.selectRowById(String(params[0] ?? ""));
      return {
        columns: SELECT_TODOS_COLUMNS,
        rows: found ? [toWireValues(found)] : [],
        tag: `SELECT ${found ? 1 : 0}`,
      };
    }

    if (/^SELECT\s+.*FROM\s+(?:public\.)?todos/i.test(normalized)) {
      const all = this.selectAllRows();
      return {
        columns: SELECT_TODOS_COLUMNS,
        rows: all.map(toWireValues),
        tag: `SELECT ${all.length}`,
      };
    }

    if (/^INSERT\s+INTO\s+(?:public\.)?todos/i.test(normalized)) {
      const id = String(params[0] ?? "");
      const title = String(params[1] ?? "");
      const completed = parseBoolParam(params[2]);
      const priority = String(params[3] ?? "medium");
      const tag = String(params[4] ?? "Engine");
      const createdAt = String(params[5] ?? new Date().toISOString());

      this.db
        .prepare(
          "INSERT OR REPLACE INTO todos (id, title, completed, priority, tag, created_at) VALUES (?, ?, ?, ?, ?, ?)"
        )
        .run(id, title, completed, priority, tag, createdAt);

      const inserted: SqliteTodoRow = {
        id,
        title,
        completed,
        priority,
        tag,
        created_at: createdAt,
      };
      await this.emitTx([
        {
          kind: "insert",
          relation: TODOS_RELATION,
          newRow: toRowData(inserted),
        },
      ]);

      return { columns: null, rows: [], tag: "INSERT 0 1" };
    }

    if (/^UPDATE\s+(?:public\.)?todos\s+SET\s+completed\s*=\s*\$1\s+WHERE\s+id\s*=\s*\$2/i.test(normalized)) {
      const completed = parseBoolParam(params[0]);
      const id = String(params[1] ?? "");
      const before = this.selectRowById(id);
      if (!before) return { columns: null, rows: [], tag: "UPDATE 0" };

      this.db
        .prepare("UPDATE todos SET completed = ? WHERE id = ?")
        .run(completed, id);
      const after: SqliteTodoRow = { ...before, completed };
      await this.emitTx([
        {
          kind: "update",
          relation: TODOS_RELATION,
          oldRow: toRowData(before),
          keyRow: null,
          newRow: toRowData(after),
          unchangedToastColumns: new Set(),
        },
      ]);
      return { columns: null, rows: [], tag: "UPDATE 1" };
    }

    if (/^UPDATE\s+(?:public\.)?todos\s+SET\s+(title|priority|tag)\s*=\s*\$1\s+WHERE\s+id\s*=\s*\$2/i.test(normalized)) {
      const match = /^UPDATE\s+(?:public\.)?todos\s+SET\s+(title|priority|tag)\s*=/i.exec(
        normalized
      )!;
      const col = match[1]!.toLowerCase() as "title" | "priority" | "tag";
      const val = String(params[0] ?? "");
      const id = String(params[1] ?? "");
      const before = this.selectRowById(id);
      if (!before) return { columns: null, rows: [], tag: "UPDATE 0" };

      this.db
        .prepare(`UPDATE todos SET ${col} = ? WHERE id = ?`)
        .run(val, id);
      const after: SqliteTodoRow = { ...before, [col]: val };
      await this.emitTx([
        {
          kind: "update",
          relation: TODOS_RELATION,
          oldRow: toRowData(before),
          keyRow: null,
          newRow: toRowData(after),
          unchangedToastColumns: new Set(),
        },
      ]);
      return { columns: null, rows: [], tag: "UPDATE 1" };
    }

    if (/^UPDATE\s+(?:public\.)?todos\s+SET\s+title\s*=\s*\$1,\s*completed\s*=\s*\$2,\s*priority\s*=\s*\$3,\s*tag\s*=\s*\$4\s+WHERE\s+id\s*=\s*\$5/i.test(normalized)) {
      const title = String(params[0] ?? "");
      const completed = parseBoolParam(params[1]);
      const priority = String(params[2] ?? "medium");
      const tag = String(params[3] ?? "Engine");
      const id = String(params[4] ?? "");
      const before = this.selectRowById(id);
      if (!before) return { columns: null, rows: [], tag: "UPDATE 0" };

      this.db
        .prepare(
          "UPDATE todos SET title = ?, completed = ?, priority = ?, tag = ? WHERE id = ?"
        )
        .run(title, completed, priority, tag, id);
      const after: SqliteTodoRow = {
        ...before,
        title,
        completed,
        priority,
        tag,
      };
      await this.emitTx([
        {
          kind: "update",
          relation: TODOS_RELATION,
          oldRow: toRowData(before),
          keyRow: null,
          newRow: toRowData(after),
          unchangedToastColumns: new Set(),
        },
      ]);
      return { columns: null, rows: [], tag: "UPDATE 1" };
    }

    if (/^DELETE\s+FROM\s+(?:public\.)?todos\s+WHERE\s+id\s*=\s*\$1/i.test(normalized)) {
      const id = String(params[0] ?? "");
      const before = this.selectRowById(id);
      if (!before) return { columns: null, rows: [], tag: "DELETE 0" };

      this.db.prepare("DELETE FROM todos WHERE id = ?").run(id);
      const oldRow = toRowData(before);
      await this.emitTx([
        {
          kind: "delete",
          relation: TODOS_RELATION,
          oldRow,
          keyRow: oldRow,
        },
      ]);
      return { columns: null, rows: [], tag: "DELETE 1" };
    }

    if (/^DELETE\s+FROM\s+(?:public\.)?todos\s+WHERE\s+completed\s*=\s*TRUE/i.test(normalized)) {
      const targets = this.selectAllRows().filter((r) => r.completed === 1);
      this.db.prepare("DELETE FROM todos WHERE completed = 1").run();
      await this.emitTx(
        targets.map((r) => {
          const oldRow = toRowData(r);
          return {
            kind: "delete" as const,
            relation: TODOS_RELATION,
            oldRow,
            keyRow: oldRow,
          };
        })
      );
      return { columns: null, rows: [], tag: `DELETE ${targets.length}` };
    }

    if (/^DELETE\s+FROM\s+(?:public\.)?todos$/i.test(normalized)) {
      const targets = this.selectAllRows();
      this.db.prepare("DELETE FROM todos").run();
      await this.emitTx(
        targets.map((r) => {
          const oldRow = toRowData(r);
          return {
            kind: "delete" as const,
            relation: TODOS_RELATION,
            oldRow,
            keyRow: oldRow,
          };
        })
      );
      return { columns: null, rows: [], tag: `DELETE ${targets.length}` };
    }

    return { columns: null, rows: [], tag: "OK" };
  }

  private async handleClient(socket: net.Socket): Promise<void> {
    let buffer: Buffer = Buffer.alloc(0);
    let closed = false;
    const waiters: Array<() => void> = [];

    socket.on("data", (chunk: Buffer) => {
      buffer = buffer.length === 0 ? Buffer.from(chunk) : Buffer.concat([buffer, chunk]);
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

    // Read StartupMessage (or SSLRequest 80877103)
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

    // Trust AuthOk + Server metadata + ReadyForQuery
    const authOk = Buffer.alloc(4);
    authOk.writeInt32BE(0, 0);
    socket.write(frame("R", authOk));
    socket.write(
      frame("S", encoder.encode("server_version\0" + "17.0\0"))
    );
    socket.write(
      frame("S", encoder.encode("client_encoding\0" + "UTF8\0"))
    );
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
          const result = await this.executeSql(sql, []);
          if (result.columns) {
            socket.write(encodeRowDescription(result.columns));
            for (const row of result.rows) {
              socket.write(encodeDataRow(row));
            }
          }
          socket.write(encodeCommandComplete(result.tag));
        } catch (err) {
          socket.write(
            encodeError(
              "XX000",
              err instanceof Error ? err.message : String(err)
            )
          );
        }
        socket.write(encodeReadyForQuery("I"));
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
          const result = await this.executeSql(portal.sql, portal.params);
          for (const row of result.rows) {
            socket.write(encodeDataRow(row));
          }
          socket.write(encodeCommandComplete(result.tag));
        } catch (err) {
          socket.write(
            encodeError(
              "XX000",
              err instanceof Error ? err.message : String(err)
            )
          );
        }
        continue;
      }

      if (type === "C") {
        // Close statement or portal -> CloseComplete ('3')
        socket.write(frame("3", new Uint8Array(0)));
        continue;
      }

      if (type === "S") {
        socket.write(encodeReadyForQuery("I"));
        continue;
      }
    }
  }
}
