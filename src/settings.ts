/**
 * Startup checks for settings the server cannot work with.
 *
 * A bad value stops startup with an error that names the setting, instead of being cut,
 * ignored, retried for good or passed on to clients (issue #145).
 */

/** Postgres cuts identifiers to 63 bytes (NAMEDATALEN - 1), and only says so in a notice. */
export const PG_MAX_IDENTIFIER_BYTES = 63;

export const DEFAULT_SLOT_PREFIX = "electric_ts_slot_";
export const DEFAULT_PUBLICATION_PREFIX = "electric_ts_publication_";

/** The longest delta-seconds value RFC 9111 asks caches to accept (2^31). */
const MAX_CACHE_SECONDS = 2 ** 31;

export interface NumberRule {
  /** Whole numbers only. */
  integer?: boolean;
  min?: number;
  max?: number;
  /** Words for the error message, such as "a whole number of seconds". */
  describe?: string;
}

/**
 * Reads a number from the environment. Unset or blank gives undefined; anything that is not
 * a finite number within the rule throws an Error naming the setting.
 */
export function readEnvNumber(
  name: string,
  rule: NumberRule = {},
  env: NodeJS.ProcessEnv = process.env
): number | undefined {
  const raw = env[name];
  if (raw === undefined || raw.trim() === "") return undefined;
  return checkNumber(name, Number(raw.trim()), rule, `"${raw}"`);
}

/** Checks a number given in code (a config field) against the same rules. */
export function checkNumber(
  name: string,
  value: number,
  rule: NumberRule = {},
  shown: string = String(value)
): number {
  const min = rule.min ?? 0;
  const ok =
    Number.isFinite(value) &&
    (!rule.integer || Number.isInteger(value)) &&
    value >= min &&
    (rule.max === undefined || value <= rule.max);
  if (!ok) {
    const what =
      rule.describe ??
      (rule.integer
        ? min > 0
          ? `a whole number of at least ${min}`
          : "a non-negative whole number"
        : min > 0
          ? `a number of at least ${min}`
          : "a non-negative number");
    const upTo = rule.max === undefined ? "" : ` (at most ${rule.max})`;
    throw new Error(`${name} must be ${what}${upTo}, got ${shown}`);
  }
  return value;
}

export const CACHE_SECONDS_RULE: NumberRule = {
  integer: true,
  min: 0,
  max: MAX_CACHE_SECONDS,
  describe: "a whole number of seconds",
};

export const CHUNK_BYTES_RULE: NumberRule = {
  integer: true,
  min: 1,
  describe: "a whole number of bytes of at least 1",
};

const SLOT_NAME = /^[a-z0-9_]+$/;

function byteLength(s: string): number {
  return Buffer.byteLength(s, "utf8");
}

/** The name as Postgres stores it: cut to 63 bytes, never inside a character. */
function cutIdentifier(name: string): string {
  let bytes = 0;
  let out = "";
  for (const ch of name) {
    bytes += byteLength(ch);
    if (bytes > PG_MAX_IDENTIFIER_BYTES) break;
    out += ch;
  }
  return out;
}

/**
 * Throws when Postgres would refuse the slot name or cut it. `setting` is the setting the
 * name came from, so the error names what the operator has to change.
 */
export function checkSlotName(slotName: string, setting = "slotName"): string {
  if (!SLOT_NAME.test(slotName)) {
    throw new Error(
      `${setting} gives the replication slot name "${slotName}", which Postgres refuses: ` +
        "slot names may only contain lower-case letters, digits and underscores"
    );
  }
  if (byteLength(slotName) > PG_MAX_IDENTIFIER_BYTES) {
    throw new Error(
      `${setting} gives the replication slot name "${slotName}" (${byteLength(slotName)} bytes); ` +
        `Postgres cuts names to ${PG_MAX_IDENTIFIER_BYTES} bytes, so two deployments could end up sharing one slot`
    );
  }
  return slotName;
}

/** Throws when the publication name is empty, holds a NUL or would be cut by Postgres. */
export function checkPublicationName(publicationName: string, setting = "publicationName"): string {
  if (publicationName.length === 0 || publicationName.includes("\0")) {
    throw new Error(`${setting} gives an empty publication name or one with a NUL character`);
  }
  if (byteLength(publicationName) > PG_MAX_IDENTIFIER_BYTES) {
    throw new Error(
      `${setting} gives the publication name "${publicationName}" (${byteLength(publicationName)} bytes); ` +
        `Postgres cuts names to ${PG_MAX_IDENTIFIER_BYTES} bytes, so two deployments could end up sharing one publication`
    );
  }
  return publicationName;
}

/**
 * The replication slot and publication names from ELECTRIC_REPLICATION_SLOT,
 * ELECTRIC_PUBLICATION_NAME and ELECTRIC_REPLICATION_STREAM_ID, checked. A name derived
 * from the stream id is reported against the stream id, with how long it may be.
 */
export function resolveReplicationNames(env: NodeJS.ProcessEnv = process.env): {
  streamId: string;
  slotName: string;
  publicationName: string;
} {
  const streamId = env.ELECTRIC_REPLICATION_STREAM_ID ?? "default";
  const explicitSlot = env.ELECTRIC_REPLICATION_SLOT;
  const explicitPublication = env.ELECTRIC_PUBLICATION_NAME;

  if (explicitSlot === undefined || explicitPublication === undefined) {
    const limits: number[] = [];
    if (explicitSlot === undefined) limits.push(PG_MAX_IDENTIFIER_BYTES - DEFAULT_SLOT_PREFIX.length);
    if (explicitPublication === undefined) {
      limits.push(PG_MAX_IDENTIFIER_BYTES - DEFAULT_PUBLICATION_PREFIX.length);
    }
    const maxBytes = Math.min(...limits);
    const derived = [
      explicitSlot === undefined ? `the slot name ${DEFAULT_SLOT_PREFIX}<id>` : "",
      explicitPublication === undefined ? `the publication name ${DEFAULT_PUBLICATION_PREFIX}<id>` : "",
    ]
      .filter(Boolean)
      .join(" and ");
    if (explicitSlot === undefined && !SLOT_NAME.test(streamId) && streamId !== "") {
      throw new Error(
        `ELECTRIC_REPLICATION_STREAM_ID "${streamId}" may only contain lower-case letters, digits and underscores, ` +
          `because it becomes ${derived} (or set ELECTRIC_REPLICATION_SLOT)`
      );
    }
    if (byteLength(streamId) > maxBytes) {
      // A deployment that ran before this check used the names as Postgres cut them; setting
      // those names directly keeps its slot and publication.
      const keep = [
        explicitSlot === undefined
          ? `ELECTRIC_REPLICATION_SLOT=${cutIdentifier(`${DEFAULT_SLOT_PREFIX}${streamId}`)}`
          : "",
        explicitPublication === undefined
          ? `ELECTRIC_PUBLICATION_NAME='${cutIdentifier(`${DEFAULT_PUBLICATION_PREFIX}${streamId}`)}'`
          : "",
      ]
        .filter(Boolean)
        .join(" ");
      throw new Error(
        `ELECTRIC_REPLICATION_STREAM_ID "${streamId}" is ${byteLength(streamId)} bytes; it may be at most ${maxBytes}, ` +
          `because it becomes ${derived} and Postgres cuts names to ${PG_MAX_IDENTIFIER_BYTES} bytes, ` +
          `so two deployments whose ids start the same would share them. Use a shorter id, or to keep ` +
          `the names an existing deployment already uses, set ${keep}`
      );
    }
  }

  const slotName = checkSlotName(
    explicitSlot ?? `${DEFAULT_SLOT_PREFIX}${streamId}`,
    explicitSlot === undefined ? "ELECTRIC_REPLICATION_STREAM_ID" : "ELECTRIC_REPLICATION_SLOT"
  );
  const publicationName = checkPublicationName(
    explicitPublication ?? `${DEFAULT_PUBLICATION_PREFIX}${streamId}`,
    explicitPublication === undefined ? "ELECTRIC_REPLICATION_STREAM_ID" : "ELECTRIC_PUBLICATION_NAME"
  );
  return { streamId, slotName, publicationName };
}
