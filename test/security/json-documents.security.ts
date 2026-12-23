/**
 * JSON documents arrive as Postgres holds them.
 *
 * A `jsonb` column can hold numbers no JavaScript number can: a 64-bit identifier such as
 * 9007199254740993, an amount with more than 17 digits, 1e30. Postgres keeps every digit.
 * A server that parses a document into JavaScript values and writes it out again changes
 * such a number into its neighbour, silently, and an identifier that is off by one is
 * another identifier.
 *
 * A plain shape passes the text of the document through. This file checks the paths that
 * do not: a shape with a subquery, a live query, and a live query with a join. Each is
 * read at first sync, followed through updates, and read again by a new client, and every
 * document is compared with Postgres' as a JSON value: numbers by their exact decimal
 * value (so 0.1000 equals 0.1 and 1e2 equals 100, but 9007199254740993 does not equal
 * 9007199254740992), strings as strings (so a number must not arrive as a string), and
 * members whatever their order.
 *
 * Responses are read with a parser of this file that keeps the digits of every number,
 * because `JSON.parse` would do to the answer what the test is looking for in the server.
 */

import assert from "node:assert/strict";
import { after, before, describe, it } from "node:test";
import { probeLivePostgres } from "../live-pg.ts";
import { brief, knownGap, openAdmin, qs, request, rowsOf, sleep, TargetServer, uniqueTag } from "./harness.ts";

const pgAvailable = await probeLivePostgres();

const GAP = "a number in a JSON document that a double cannot hold arrives changed (#108)";

type Admin = Awaited<ReturnType<typeof openAdmin>>;

/** A JSON value with its numbers kept as exact decimal text. */
type Exact = null | boolean | { text: string } | { digits: string } | Exact[] | Map<string, Exact>;

/** `-12.50e3` as sign, digits without leading or trailing zeros, and a power of ten. */
function exactNumber(token: string): string {
  const m = /^(-?)(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(token);
  if (!m) throw new Error(`not a JSON number: ${token}`);
  let digits = `${m[2]}${m[3] ?? ""}`;
  let exponent = Number(m[4] ?? 0) - (m[3]?.length ?? 0);
  digits = digits.replace(/^0+/, "");
  if (digits === "") return "0";
  const trailing = /0+$/.exec(digits)?.[0].length ?? 0;
  if (trailing) {
    digits = digits.slice(0, -trailing);
    exponent += trailing;
  }
  return `${m[1]}${digits}e${exponent}`;
}

function parseExact(text: string): Exact {
  let i = 0;
  const space = () => {
    while (i < text.length && /\s/.test(text[i]!)) i++;
  };
  const value = (): Exact => {
    space();
    const c = text[i];
    if (c === "{") {
      i++;
      const members = new Map<string, Exact>();
      space();
      if (text[i] === "}") {
        i++;
        return members;
      }
      for (;;) {
        space();
        const key = value();
        if (key === null || typeof key !== "object" || !("text" in key)) throw new Error(`a member name was expected at ${i}`);
        space();
        if (text[i++] !== ":") throw new Error(`":" was expected at ${i}`);
        members.set(key.text, value());
        space();
        const next = text[i++];
        if (next === "}") return members;
        if (next !== ",") throw new Error(`"," or "}" was expected at ${i}`);
      }
    }
    if (c === "[") {
      i++;
      const items: Exact[] = [];
      space();
      if (text[i] === "]") {
        i++;
        return items;
      }
      for (;;) {
        items.push(value());
        space();
        const next = text[i++];
        if (next === "]") return items;
        if (next !== ",") throw new Error(`"," or "]" was expected at ${i}`);
      }
    }
    if (c === '"') {
      const start = i++;
      while (text[i] !== '"') i += text[i] === "\\" ? 2 : 1;
      i++;
      return { text: JSON.parse(text.slice(start, i)) as string };
    }
    const token = /(?:true|false|null|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/y;
    token.lastIndex = i;
    const word = token.exec(text)?.[0];
    if (!word) throw new Error(`a JSON value was expected at ${i}: ${text.slice(i, i + 20)}`);
    i += word.length;
    return word === "null" ? null : word === "true" ? true : word === "false" ? false : { digits: exactNumber(word) };
  };
  const result = value();
  space();
  if (i !== text.length) throw new Error(`text after the JSON value at ${i}`);
  return result;
}

/** One line per value: equal lines mean equal JSON values. */
function canon(v: Exact | undefined): string {
  if (v === undefined) return "«missing»";
  if (v === null || typeof v === "boolean") return String(v);
  if (Array.isArray(v)) return `[${v.map(canon).join(",")}]`;
  if (v instanceof Map) return `{${[...v].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([k, x]) => `${JSON.stringify(k)}:${canon(x)}`).join(",")}}`;
  return "text" in v ? JSON.stringify(v.text) : `number ${v.digits}`;
}

const DOCUMENTS = [
  `{"id": 9007199254740993}`,
  `{"id": 12345678901234567890, "next": 12345678901234567891}`,
  `{"amount": 123456789.123456789123456789}`,
  `{"amount": 0.1000, "one": 1.0, "small": 1e-7, "tiny": 0.000000000000000000000000000001}`,
  `{"big": 1e30, "bigger": 100000000000000000000000, "edge": 9007199254740992, "past": -9007199254740993}`,
  `{"list": [18446744073709551615, 0.30000000000000004, 3.141592653589793238462643383279]}`,
  `{"nested": {"deep": {"id": 1152921504606846977}}}`,
  `{"text": "9007199254740993", "also text": "1e30", "number": 7}`,
  `{"b": 1, "a": 2, "10": 3, "2": 4, "": 5}`,
  `{"s": "\\u00e9 \\ud83d\\ude00 \\" \\\\ / \\n \\t"}`,
  `[1, [2, {"x": null, "y": true, "z": false}], "three"]`,
  `"just text"`,
  `12345678901234567890`,
  `0.1`,
  `null`,
  `{}`,
  `[]`,
];

interface Reader {
  label: string;
  route: "/v1/shape" | "/v1/query";
  /** `{d}` and `{u}` are the two tables. */
  params: Record<string, string>;
  /** Shapes send a document as its text, live queries as a JSON value. */
  documentIsText: boolean;
  gap?: string;
}

const READERS: Reader[] = [
  { label: "a shape", route: "/v1/shape", params: { table: "{d}" }, documentIsText: true },
  { label: "a shape with a filter", route: "/v1/shape", params: { table: "{d}", where: "id > 0" }, documentIsText: true },
  { label: "a shape with a subquery", route: "/v1/shape", params: { table: "{d}", where: "id IN (SELECT k FROM {u})" }, documentIsText: true, gap: GAP },
  { label: "a live query", route: "/v1/query", params: { sql: "SELECT id, j FROM {d}" }, documentIsText: false, gap: GAP },
  { label: "a live query with a join", route: "/v1/query", params: { sql: "SELECT a.id, a.j FROM {d} a JOIN {u} b ON b.k = a.id" }, documentIsText: false, gap: GAP },
  { label: "a live query that reads one member", route: "/v1/query", params: { sql: "SELECT id, j -> 'id' AS j FROM {d}" }, documentIsText: false, gap: GAP },
];

/** A client that keeps what the server sent without passing it through JavaScript numbers. */
class ExactFollower {
  readonly documents = new Map<string, Exact | undefined>();
  private readonly keys = new Map<string, string>();
  private handle = "";
  private offset = "-1";
  refused: string | undefined;
  private readonly port: () => number;
  private readonly reader: Reader;
  private readonly params: Record<string, string>;

  constructor(port: () => number, reader: Reader, params: Record<string, string>) {
    this.port = port;
    this.reader = reader;
    this.params = params;
  }

  async catchUp(): Promise<void> {
    for (let i = 0; i < 60; i++) {
      const res = await request(this.port(), `${this.reader.route}?${qs({ ...this.params, offset: this.offset, ...(this.handle ? { handle: this.handle } : {}) })}`, { timeoutMs: 15_000 });
      if (res.status === 409) {
        this.documents.clear();
        this.keys.clear();
        this.handle = res.headers["electric-handle"] ?? "";
        this.offset = "-1";
        continue;
      }
      if (res.status !== 200) {
        this.refused = `${res.status} ${brief(res.body, 160)}`;
        return;
      }
      this.handle = res.headers["electric-handle"] ?? this.handle;
      this.offset = res.headers["electric-offset"] ?? this.offset;
      const messages = parseExact(res.body);
      if (!Array.isArray(messages)) throw new Error("the answer is not a list of messages");
      for (const message of messages) {
        if (!(message instanceof Map)) continue;
        const key = message.get("key");
        const headers = message.get("headers");
        const value = message.get("value");
        if (!key || typeof key !== "object" || !("text" in key) || !(headers instanceof Map)) continue;
        const operation = canon(headers.get("operation"));
        if (operation === `"delete"`) {
          const id = this.keys.get(key.text);
          if (id !== undefined) this.documents.delete(id);
          this.keys.delete(key.text);
          continue;
        }
        if (!(value instanceof Map)) continue;
        const idNode = value.get("id");
        const id = idNode && typeof idNode === "object" && "text" in idNode ? idNode.text : idNode && typeof idNode === "object" && "digits" in idNode ? String(Number(idNode.digits)) : this.keys.get(key.text);
        if (id === undefined) continue;
        this.keys.set(key.text, id);
        if (!value.has("j")) continue; // an update that did not touch the document
        const j = value.get("j");
        this.documents.set(id, this.reader.documentIsText && j && typeof j === "object" && "text" in j ? parseExact(j.text) : j);
      }
      if ("electric-up-to-date" in res.headers) return;
    }
    throw new Error("the server never said the client was up to date");
  }
}

describe("JSON documents arrive as Postgres holds them", { skip: !pgAvailable && "no Postgres" }, () => {
  let admin: Admin;
  let server: TargetServer;
  const tag = uniqueTag();
  const d = `jd_${tag}`;
  const u = `ju_${tag}`;
  const fill = (text: string) => text.replaceAll("{d}", `"${d}"`).replaceAll("{u}", `"${u}"`);
  const findings = new Map<string, string[]>();
  const compared = new Map<string, number>();

  const followerOf = (reader: Reader) =>
    new ExactFollower(() => server.port, reader, Object.fromEntries(Object.entries(reader.params).map(([k, v]) => [k, k === "table" ? fill(v).replaceAll('"', "") : fill(v)])));

  /** Postgres' documents now, by id. The live query that reads one member has its own truth. */
  async function truth(reader: Reader): Promise<Map<string, string>> {
    const expr = reader.label.endsWith("one member") ? `(j -> 'id')::text` : `j::text`;
    return new Map((await rowsOf(admin, `SELECT id, ${expr} AS j FROM "${d}"`)).map((row) => [String(row.id), row.j === null || row.j === undefined ? "null" : canon(parseExact(row.j))]));
  }

  async function difference(reader: Reader, follower: ExactFollower): Promise<string | undefined> {
    await follower.catchUp();
    if (follower.refused) return `refused: ${follower.refused}`;
    const want = await truth(reader);
    const wrong: string[] = [];
    for (const [id, expected] of want) {
      // A live query sends a document that is one string as its JSON text ("\"abc\""), and one that is
      // a JSON null as the text "null", to keep them apart from SQL text and SQL NULL. That is its
      // own convention and not what this file is about, so those two kinds are left out for it.
      if (!reader.documentIsText && (expected.startsWith('"') || expected === "null")) continue;
      const got = follower.documents.has(id) ? canon(follower.documents.get(id)) : "«no such row»";
      if (got !== expected) wrong.push(`row ${id}: Postgres ${brief(expected, 110)}, the client ${brief(got, 110)}`);
    }
    for (const id of follower.documents.keys()) if (!want.has(id)) wrong.push(`row ${id} is held by the client and not in Postgres`);
    return wrong.length ? `${wrong.length} of ${want.size} documents differ. ${wrong.slice(0, 3).join(" | ")}` : undefined;
  }

  async function compareAll(followers: Map<string, ExactFollower>, when: string): Promise<void> {
    const deadline = Date.now() + 8_000;
    for (const reader of READERS) {
      const follower = followers.get(reader.label)!;
      let diff = await difference(reader, follower);
      while (diff && !diff.startsWith("refused") && !findings.has(reader.label) && Date.now() < deadline) {
        await sleep(250);
        diff = await difference(reader, follower);
      }
      compared.set(reader.label, (compared.get(reader.label) ?? 0) + 1);
      if (diff) findings.set(reader.label, [...(findings.get(reader.label) ?? []), `${when}: ${diff}`]);
    }
  }

  before(async () => {
    if (!pgAvailable) return;
    admin = await openAdmin();
    await admin.query(`CREATE TABLE "${d}" (id int PRIMARY KEY, n int NOT NULL DEFAULT 0, j jsonb)`);
    await admin.query(`CREATE TABLE "${u}" (k int PRIMARY KEY)`);
    for (const [i, doc] of DOCUMENTS.entries()) {
      await admin.query(`INSERT INTO "${d}" (id, j) VALUES (${i + 1}, '${doc.replaceAll("'", "''")}')`);
      await admin.query(`INSERT INTO "${u}" VALUES (${i + 1})`);
    }
    server = await TargetServer.start({ env: { SLIPSTREAM_INSECURE: "true" } });

    const followers = new Map(READERS.map((reader) => [reader.label, followerOf(reader)]));
    await compareAll(followers, "at first sync");

    // Documents change, one is replaced, one row arrives, one leaves, one changes without its document.
    await admin.query(`UPDATE "${d}" SET j = jsonb_set(j, '{id}', '9007199254740995') WHERE id = 1`);
    await admin.query(`UPDATE "${d}" SET j = j || '{"added": 4611686018427387905}' WHERE id IN (2, 8)`);
    await admin.query(`UPDATE "${d}" SET j = '{"id": 0.123456789012345678901234567890}' WHERE id = 3`);
    await admin.query(`UPDATE "${d}" SET n = n + 1 WHERE id = 5`);
    await admin.query(`INSERT INTO "${d}" (id, j) VALUES (100, '{"id": 18446744073709551616, "list": [1e400]}')`);
    await admin.query(`INSERT INTO "${u}" VALUES (100)`);
    await admin.query(`DELETE FROM "${d}" WHERE id = 6`);
    await compareAll(followers, "after the writes");

    await compareAll(new Map(READERS.map((reader) => [reader.label, followerOf(reader)])), "for a client that opens afterwards");
  });

  after(async () => {
    await server?.stop();
    await server?.dropReplicationObjects(admin).catch(() => {});
    await admin?.query(`DROP TABLE IF EXISTS "${d}", "${u}"`).catch(() => {});
    await admin?.close();
  });

  it("this file's parser keeps the digits JSON.parse loses", () => {
    assert.equal(canon(parseExact(`{"a": 9007199254740993, "b": [0.1000, 1e2, -0], "c": "9007199254740993"}`)), `{"a":number 9007199254740993e0,"b":[number 1e-1,number 1e2,number 0],"c":"9007199254740993"}`);
    assert.notEqual(canon(parseExact("9007199254740993")), canon(parseExact("9007199254740992")));
    assert.equal(canon(parseExact("100")), canon(parseExact("1e2")));
    assert.equal(canon(parseExact(`{"b": 1, "a": {"y": 2, "x": [null]}}`)), canon(parseExact(`{"a":{"x":[null],"y":2},"b":1}`)));
  });

  for (const reader of READERS) {
    it(`${reader.label} (${Object.values(reader.params).join(", ").replaceAll("{d}", "d").replaceAll("{u}", "u")}): ${DOCUMENTS.length} documents equal Postgres'`, reader.gap ? knownGap(reader.gap) : {}, (ctx) => {
      ctx.diagnostic(`${compared.get(reader.label) ?? 0} comparisons with Postgres`);
      assert.deepEqual((findings.get(reader.label) ?? []).slice(0, 3), []);
      assert.equal(compared.get(reader.label), 3, "the comparisons did not run");
    });
  }
});
