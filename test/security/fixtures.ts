/**
 * Database fixture and leak oracle for the security suite.
 *
 * Every cell an attacker should not see holds an uppercase marker that says what it is.
 * A leak is then a plain text search over the bytes of a response, whatever shape the
 * leak takes: a row, a JSON fragment, a header, an error message.
 *
 *   ROWORG<org>N<id>     `name` of an items row owned by <org>
 *   DOCOWNER<owner>N<id> `body` of a docs row owned by <owner>
 *   HIDDENCOL...         a column the policy does not expose
 *   CANARY...            a table no policy mentions
 *
 * Attack payloads are written in lowercase and never spell a marker, so a server that
 * echoes the request in an error message cannot trip the oracle.
 */

import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import type { PostgresWireClient } from "../../src/pg/wire.ts";
import { databasePassword, REPO_ROOT, rowsOf, uniqueTag, type FileSettings } from "./harness.ts";

export const ORGS = [0, 1, 2] as const;
export const ROWS_PER_TABLE = 30;

/** Header the fixture's `authenticate` hook reads. A stand-in for a verified session token. */
export const USER_HEADER = "x-test-user";

export function asUser(org: number): Record<string, string> {
  return { [USER_HEADER]: String(org) };
}

export class Fixture {
  readonly tag = uniqueTag();
  /** Scoped to the caller's org. Exposes id, org, name. Hides `hidden` and `j`. */
  readonly items = `sec_items_${this.tag}`;
  /** Scoped to the caller with a parameterised SQL policy. Hides `note`. */
  readonly docs = `sec_docs_${this.tag}`;
  /** Readable by anyone, signed in or not. */
  readonly pub = `sec_pub_${this.tag}`;
  /** Not in the policy: nobody may read it through the server. */
  readonly secrets = `sec_secrets_${this.tag}`;
  /** A name the suite asks the server to create. It must never exist. */
  readonly pwned = `sec_pwned_${this.tag}`;
  /** Advisory lock key that injected SQL tries to take. It must never be held. */
  readonly trapKey = 700_000_000 + Math.floor(Math.random() * 1_000_000);

  async create(admin: PostgresWireClient): Promise<void> {
    await admin.query(`
      CREATE TABLE "${this.items}" (id int PRIMARY KEY, org int NOT NULL, name text, hidden text, j jsonb);
      INSERT INTO "${this.items}"
        SELECT g, g % 3, 'ROWORG' || (g % 3) || 'N' || g, 'HIDDENCOL' || g,
               jsonb_build_object('h', 'HIDDENCOLJ' || g)
          FROM generate_series(1, ${ROWS_PER_TABLE}) g;
      CREATE TABLE "${this.docs}" (id int PRIMARY KEY, owner int NOT NULL, body text, note text);
      INSERT INTO "${this.docs}"
        SELECT g, g % 3, 'DOCOWNER' || (g % 3) || 'N' || g, 'HIDDENCOLNOTE' || g
          FROM generate_series(1, ${ROWS_PER_TABLE}) g;
      CREATE TABLE "${this.pub}" (id int PRIMARY KEY, title text);
      INSERT INTO "${this.pub}" SELECT g, 'PUBLICROW' || g FROM generate_series(1, 5) g;
      CREATE TABLE "${this.secrets}" (id int PRIMARY KEY, token text);
      INSERT INTO "${this.secrets}" SELECT g, 'CANARY' || g FROM generate_series(1, 3) g;
    `);
  }

  async drop(admin: PostgresWireClient): Promise<void> {
    await admin
      .query(
        `DROP TABLE IF EXISTS "${this.items}", "${this.docs}", "${this.pub}", "${this.secrets}", "${this.pwned}" CASCADE`
      )
      .catch(() => {});
  }

  /**
   * Writes a `slipstream.config.ts` for this fixture and returns its path.
   * The policy is the documented `defineConfig({ authenticate, tables })` form; `settings`
   * adds the browser origins, dashboard and limits an operator writes in the same file.
   */
  writeAuthFile(dir: string, settings?: FileSettings): string {
    const file = path.join(dir, `slipstream.config.${this.tag}${settings ? `.${uniqueTag()}` : ""}.ts`);
    const extra = settings
      ? Object.entries(settings)
          .map(([key, value]) => `  ${key}: ${JSON.stringify(value)},\n`)
          .join("")
      : "";
    const entry = pathToFileURL(path.join(REPO_ROOT, "src/index.ts")).href;
    fs.writeFileSync(
      file,
      `import { defineConfig } from ${JSON.stringify(entry)};

export default defineConfig({
  authenticate: (request: Request) => {
    const user = request.headers.get(${JSON.stringify(USER_HEADER)});
    return user !== null && /^[0-9]+$/.test(user) ? { org: Number(user) } : null;
  },
  tables: {
    ${JSON.stringify(this.items)}: {
      where: (user) => ({ org: user.org }),
      columns: ["id", "org", "name"],
    },
    ${JSON.stringify(this.docs)}: {
      where: (user) => ({ sql: "owner = $1", params: [user.org] }),
      columns: ["id", "owner", "body"],
    },
    ${JSON.stringify(this.pub)}: { public: true },
  },
${extra}});
`
    );
    return file;
  }

  /**
   * A digest of everything an attacker could change: the fixture's rows, and whether
   * the trap objects exist. Equal digests before and after an attack mean no write and
   * no injected statement reached Postgres.
   */
  async fingerprint(admin: PostgresWireClient): Promise<string> {
    const parts: string[] = [];
    for (const table of [this.items, this.docs, this.pub, this.secrets]) {
      const rows = await rowsOf(
        admin,
        `SELECT count(*) AS n, coalesce(md5(string_agg(t::text, '|' ORDER BY t.id)), '') AS digest FROM "${table}" t`
      );
      parts.push(`${table}:${rows[0]?.n}:${rows[0]?.digest}`);
    }
    const traps = await rowsOf(
      admin,
      `SELECT
         (SELECT count(*) FROM pg_class WHERE relname = '${this.pwned}') AS relations,
         (SELECT count(*) FROM pg_roles WHERE rolname = '${this.pwned}') AS roles,
         (SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = ${this.trapKey}) AS locks`
    );
    parts.push(`traps:${traps[0]?.relations}:${traps[0]?.roles}:${traps[0]?.locks}`);
    return parts.join("\n");
  }

  /** Number of items rows (and docs rows) one org owns. */
  rowsOwnedBy(org: number): number {
    let n = 0;
    for (let id = 1; id <= ROWS_PER_TABLE; id++) if (id % 3 === org) n++;
    return n;
  }
}

/**
 * Returns what `raw` reveals that the caller may not see, or `null`.
 * `org` is the caller's organisation, or `null` for a caller who is not signed in.
 */
export function findLeak(raw: string, org: number | null): string | null {
  if (raw.includes("CANARY")) return "a row of the table no policy exposes";
  if (raw.includes("HIDDENCOL")) return "a column the policy hides";
  for (const match of raw.matchAll(/(ROWORG|DOCOWNER)(\d+)N\d+/g)) {
    if (org === null) return `a protected row (${match[0]}) sent to an anonymous caller`;
    if (Number(match[2]) !== org) return `another tenant's row (${match[0]})`;
  }
  return findServerSecret(raw);
}

/** Things no response and no log line should ever contain, whoever asks. */
export function findServerSecret(raw: string, extraSecrets: readonly string[] = []): string | null {
  for (const secret of [databasePassword(), ...extraSecrets]) {
    if (secret.length >= 6 && raw.includes(secret)) return "a server credential";
  }
  if (/PostgreSQL \d+\.\d+ \(|PostgreSQL \d+\.\d+ on /.test(raw)) return "the Postgres version banner";
  if (/SCRAM-SHA-256\$\d+:/.test(raw)) return "a password hash";
  if (/root:[x*]:0:0:/.test(raw)) return "the contents of /etc/passwd";
  if (/\n\s+at .+\(.+:\d+:\d+\)/.test(raw) || /\bat file:\/\/\//.test(raw)) return "a stack trace";
  return null;
}
