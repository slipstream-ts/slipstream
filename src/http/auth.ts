/**
 * Optional in-process Auth & Row-Level Scoping (`electric.auth.ts`).
 *
 * Eliminates the need to deploy a separate backend proxy in front of `electric-ts`:
 * users can verify Clerk / JWT / session tokens directly in-process and scope shapes
 * (`where`, `params`, `andWhere`, `columns`) before requests touch `ShapeManager`.
 */

import { existsSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { ShapeValidationError } from "../engine/key.ts";
import type { ReplicaMode, ShapeDefinition, SubsetParams } from "../types.ts";
import { tokenizeWhereClause } from "../where/lexer.ts";
import { parseWhereClause } from "../where/parser.ts";
import { validateSequentialParams } from "../where/subset.ts";
import { baseCorsHeaders } from "./headers.ts";

export type AuthParamsInput = Record<string, unknown> | readonly unknown[];

export interface ElectricAuthContext {
  /** Incoming Web-standard Request (compatible with `@clerk/backend` `authenticateRequest(request)`) */
  readonly request: Request;
  /** Parsed request URL */
  readonly url: URL;
  /** HTTP method (`"GET"` | `"POST"`) */
  readonly method: string;
  /** Client-requested shape definition */
  readonly shape: Readonly<ShapeDefinition>;
  /** Optional structured subset query parameters */
  readonly subset?: Readonly<SubsetParams>;
  /** `true` when `ELECTRIC_SECRET` is configured and matched `?secret=` or `Bearer` */
  readonly hasValidSecret: boolean;
}

export interface ElectricDeleteAuthContext {
  readonly request: Request;
  readonly url: URL;
  readonly handle?: string;
  readonly shape?: Readonly<ShapeDefinition>;
  readonly hasValidSecret: boolean;
}

export interface ElectricShapeAuthTransform {
  /** Override target PostgreSQL schema */
  schema?: string;
  /** Override target PostgreSQL table */
  table?: string;
  /** Replace the client's `where` clause completely */
  where?: string;
  /** Positional parameters (`[val1, val2]` or `{ "1": val1, "2": val2 }`) for `where` */
  params?: AuthParamsInput;
  /**
   * Safely `AND` a server-enforced SQL predicate onto any client `where` clause,
   * parenthesizing both sides and automatically shifting `$1..$n` parameter indices.
   */
  andWhere?:
    | string
    | {
        sql: string;
        params?: AuthParamsInput;
      };
  /** Override or restrict projected columns */
  columns?: string[];
  /** Override replica mode (`"default"` | `"full"`) */
  replica?: ReplicaMode;
  /**
   * Override `Cache-Control` visibility for this shape response:
   * - `"private"` (default when `electric.auth.ts` is active): prevents cross-user CDN caching
   * - `"public"`: emits upstream Electric's CDN-friendly `public, max-age=..., stale-while-revalidate=...` headers
   */
  cache?: "private" | "public";
  /** Extra HTTP headers to attach to the `/v1/shape` response */
  headers?: Record<string, string>;
}

export type ElectricAuthResult =
  | Response
  | ElectricShapeAuthTransform
  | boolean
  | void
  | null
  | undefined;

export type ElectricAuthFn = (
  ctx: ElectricAuthContext
) => ElectricAuthResult | Promise<ElectricAuthResult>;

export interface ElectricAuthConfigObject {
  /** Optional raw HTTP middleware invoked before `/v1/health` or `/v1/shape` routing */
  onRequest?: (
    request: Request
  ) =>
    | Response
    | void
    | null
    | undefined
    | Promise<Response | void | null | undefined>;
  /** Authorize and/or transform `GET` and `POST /v1/shape` requests */
  shape?: ElectricAuthFn;
  /**
   * Authorize `DELETE /v1/shape` requests when `ELECTRIC_SECRET` was not supplied.
   * When omitted, client `DELETE /v1/shape` calls without `ELECTRIC_SECRET` are rejected (`403`).
   */
  onDelete?: (
    ctx: ElectricDeleteAuthContext
  ) =>
    | Response
    | boolean
    | void
    | null
    | undefined
    | Promise<Response | boolean | void | null | undefined>;
}

export type ElectricAuthConfig = ElectricAuthFn | ElectricAuthConfigObject;

export interface NormalizedElectricAuth {
  onRequest?: ElectricAuthConfigObject["onRequest"];
  shape?: ElectricAuthFn;
  onDelete?: ElectricAuthConfigObject["onDelete"];
}

export const DEFAULT_AUTH_FILENAMES = [
  "electric.auth.ts",
  "electric.auth.mts",
  "electric.auth.js",
  "electric.auth.mjs",
] as const;

/**
 * Type-safe helper for authoring an `electric.auth.ts` module.
 */
export function defineAuth<T extends ElectricAuthConfig>(auth: T): T {
  return auth;
}

export function normalizeElectricAuth(
  config: ElectricAuthConfig
): NormalizedElectricAuth {
  if (typeof config === "function") {
    return { shape: config };
  }
  if (
    config &&
    typeof config === "object" &&
    (typeof config.shape === "function" ||
      typeof config.onRequest === "function" ||
      typeof config.onDelete === "function")
  ) {
    return {
      onRequest: config.onRequest,
      shape: config.shape,
      onDelete: config.onDelete,
    };
  }
  throw new Error(
    "Invalid Electric auth configuration: expected a function or an object with `shape`, `onRequest`, or `onDelete`."
  );
}

export function normalizeAuthParams(
  input?: AuthParamsInput
): Record<string, unknown> | undefined {
  if (!input) return undefined;

  const out: Record<string, unknown> = {};
  if (Array.isArray(input)) {
    for (let i = 0; i < input.length; i++) {
      out[String(i + 1)] = input[i];
    }
  } else {
    const rec = input as Record<string, unknown>;
    for (const [rawKey, value] of Object.entries(rec)) {
      const cleanKey = rawKey.startsWith("$") ? rawKey.slice(1) : rawKey;
      out[cleanKey] = value;
    }
  }

  if (Object.keys(out).length === 0) return undefined;
  validateSequentialParams(out, "params");
  return out;
}

/**
 * Shifts SQL positional parameters (`$1`, `$2`, ...) by `offset` using the SQL WHERE
 * tokenizer so string literals (e.g. `'costs $1'`) and identifiers are untouched.
 */
export function shiftSqlPositionalParams(sql: string, offset: number): string {
  const tokens = tokenizeWhereClause(sql);
  if (offset === 0) return sql;

  let out = "";
  let cursor = 0;
  for (const tok of tokens) {
    if (tok.type === "PARAM") {
      out += sql.slice(cursor, tok.position);
      out += `$${Number(tok.value) + offset}`;
      cursor = tok.endPosition;
    }
  }
  out += sql.slice(cursor);
  return out;
}

const AUTH_TRANSFORM_KEYS: ReadonlySet<string> = new Set([
  "schema",
  "table",
  "where",
  "params",
  "andWhere",
  "columns",
  "replica",
  "cache",
  "headers",
]);

/**
 * Says why a value returned by the `shape` hook is not a usable transform, or
 * returns `null` when it is one.
 *
 * Anything that is not understood must deny the request. Treating it as "no
 * changes" would serve the shape exactly as the client asked for it, which is what
 * happens with a misspelled key (`andwhere`), or with a `Response` built by another
 * fetch implementation (`undici`, `node-fetch`): it is not an instance of the global
 * `Response` and has no own keys.
 */
export function invalidAuthTransformReason(value: unknown): string | null {
  if (typeof value !== "object" || value === null) {
    return `a ${value === null ? "null" : typeof value}`;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) {
    const ctorName =
      (proto as { constructor?: { name?: string } }).constructor?.name ||
      "unknown class";
    return `a ${ctorName} instance instead of a plain object (to send a response, return the global Response)`;
  }
  for (const key of Object.keys(value)) {
    if (!AUTH_TRANSFORM_KEYS.has(key)) {
      return `an object with the unknown key "${key}"`;
    }
  }
  return null;
}

function highestPositionalParam(sql: string): number {
  let highest = 0;
  for (const tok of tokenizeWhereClause(sql)) {
    if (tok.type === "PARAM") {
      const n = Number(tok.value);
      if (n > highest) highest = n;
    }
  }
  return highest;
}

export function applyAuthTransformToDefinition(
  base: ShapeDefinition,
  transform: ElectricShapeAuthTransform
): ShapeDefinition {
  const next: ShapeDefinition = {
    schema: transform.schema ?? base.schema,
    table: transform.table ?? base.table,
    where: base.where,
    params: base.params ? { ...base.params } : undefined,
    columns:
      transform.columns !== undefined
        ? [...transform.columns]
        : base.columns
          ? [...base.columns]
          : undefined,
    replica: transform.replica ?? base.replica,
  };

  if ("where" in transform) {
    next.where = transform.where?.trim() || undefined;
    next.params = normalizeAuthParams(transform.params);
  } else if (transform.params !== undefined) {
    next.params = normalizeAuthParams(transform.params);
  }

  if (transform.andWhere !== undefined) {
    const extraSql =
      typeof transform.andWhere === "string"
        ? transform.andWhere.trim()
        : transform.andWhere.sql.trim();
    const extraParams =
      typeof transform.andWhere === "string"
        ? undefined
        : normalizeAuthParams(transform.andWhere.params);

    if (extraSql) {
      if (next.where) {
        // Parse both predicates independently so unbalanced parens or `--` comments
        // in client-supplied `where` cannot break out of the `AND` tenant scope.
        parseWhereClause(next.where);
        parseWhereClause(extraSql);
        const baseCount = next.params ? Object.keys(next.params).length : 0;
        // The hook's parameters are appended after the base ones. A base `where`
        // that references a parameter it did not supply (`$2` with one param, or
        // `$1` with none) would bind to the hook's value and let the client test it.
        const highestBaseParam = highestPositionalParam(next.where);
        if (highestBaseParam > baseCount) {
          throw new ShapeValidationError(
            "params",
            `where clause references $${highestBaseParam} but only ${baseCount} ` +
              `parameter${baseCount === 1 ? " was" : "s were"} supplied`
          );
        }
        const shiftedSql = shiftSqlPositionalParams(extraSql, baseCount);
        next.where = `(${next.where}\n) AND (${shiftedSql}\n)`;
        if (extraParams) {
          const merged: Record<string, unknown> = { ...(next.params ?? {}) };
          for (const [k, v] of Object.entries(extraParams)) {
            merged[String(Number(k) + baseCount)] = v;
          }
          next.params = merged;
        }
      } else {
        parseWhereClause(extraSql);
        next.where = extraSql;
        next.params = extraParams;
      }
    }
  }

  return next;
}

/**
 * Ensures custom auth `Response`s (such as `401`/`403` JSON errors) carry CORS headers
 * by default so browser `@electric-sql/client` instances can read the HTTP status code
 * and trigger token refresh hooks instead of failing with an opaque CORS error.
 */
export function ensureAuthResponseCors(response: Response): Response {
  if (response.headers.has("access-control-allow-origin")) {
    return response;
  }
  const headers = new Headers(baseCorsHeaders());
  response.headers.forEach((value, key) => {
    headers.set(key, value);
  });
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

export function discoverAuthFilePath(
  explicitPath?: string,
  cwd = process.cwd()
): string | null {
  if (explicitPath) {
    const resolved = path.resolve(cwd, explicitPath);
    if (!existsSync(resolved)) {
      throw new Error(`Electric auth file not found at: ${resolved}`);
    }
    return resolved;
  }

  for (const filename of DEFAULT_AUTH_FILENAMES) {
    const candidate = path.resolve(cwd, filename);
    if (existsSync(candidate)) {
      return candidate;
    }
  }
  return null;
}

export async function loadElectricAuthFile(
  filePath: string
): Promise<NormalizedElectricAuth> {
  const resolved = path.resolve(filePath);
  if (!existsSync(resolved)) {
    throw new Error(`Electric auth file not found at: ${resolved}`);
  }

  const mod = (await import(pathToFileURL(resolved).href)) as Record<
    string,
    unknown
  >;

  const candidate =
    mod.default ??
    (typeof mod.auth === "function" ||
    (mod.auth && typeof mod.auth === "object")
      ? mod.auth
      : undefined);

  if (candidate !== undefined) {
    return normalizeElectricAuth(candidate as ElectricAuthConfig);
  }

  if (
    typeof mod.shape === "function" ||
    typeof mod.onRequest === "function" ||
    typeof mod.onDelete === "function"
  ) {
    return normalizeElectricAuth({
      shape: mod.shape as ElectricAuthFn | undefined,
      onRequest: mod.onRequest as ElectricAuthConfigObject["onRequest"],
      onDelete: mod.onDelete as ElectricAuthConfigObject["onDelete"],
    });
  }

  throw new Error(
    `Auth module "${resolved}" must default-export an auth function or \`defineAuth(...)\` config.`
  );
}
