/**
 * Startup checks for settings the server cannot work with.
 *
 * A bad value stops startup with an error that names the setting, instead of being cut,
 * ignored, retried for good or passed on to clients (issue #145).
 */

/** Postgres cuts identifiers to 63 bytes (NAMEDATALEN - 1), and only says so in a notice. */
export const PG_MAX_IDENTIFIER_BYTES = 63;

export const DEFAULT_SLOT_PREFIX = "slipstream_slot_";
export const DEFAULT_PUBLICATION_PREFIX = "slipstream_publication_";

/** The longest delta-seconds value RFC 9111 asks caches to accept (2^31). */
const MAX_CACHE_SECONDS = 2 ** 31;

export class StartupSettingError extends Error {}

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
    throw new StartupSettingError(`${name} must be ${what}${upTo}, got ${shown}`);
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

/** Zero historically selects the default shutdown grace period. */
export function readShutdownTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  return Math.max(1_000, readEnvNumber("SLIPSTREAM_SHUTDOWN_TIMEOUT_MS", {}, env) || 20_000);
}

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

// JSON keeps quotes, spaces and multibyte publication names unambiguous.
// Never silently switch a running installation to another slot.
function recoveryHint(names: Record<string, string>): string {
  return "Check these names against the existing PostgreSQL objects before using them: " +
    JSON.stringify(names);
}

function checkLength(name: string, setting: string): string {
  const bytes = byteLength(name);
  if (bytes > PG_MAX_IDENTIFIER_BYTES) {
    throw new StartupSettingError(
      `${setting} is ${bytes} bytes. Postgres cuts names to ${PG_MAX_IDENTIFIER_BYTES} bytes. ` +
      recoveryHint({ [setting]: cutIdentifier(name) })
    );
  }
  return name;
}

function checkSlotCharacters(name: string, setting: string): void {
  if (!SLOT_NAME.test(name)) {
    throw new StartupSettingError(
      `${setting} gives the replication slot name ${JSON.stringify(name)}. ` +
      "Slot names may only contain lower-case letters, digits and underscores"
    );
  }
}

export function checkSlotName(slotName: string, setting = "slotName"): string {
  checkSlotCharacters(slotName, setting);
  return checkLength(slotName, setting);
}

export function checkPublicationName(publicationName: string, setting = "publicationName"): string {
  if (publicationName.length === 0 || publicationName.includes("\0")) {
    throw new StartupSettingError(`${setting} gives an empty publication name or one with a NUL character`);
  }
  return checkLength(publicationName, setting);
}

/**
 * The replication slot and publication names from SLIPSTREAM_REPLICATION_SLOT,
 * SLIPSTREAM_PUBLICATION_NAME and SLIPSTREAM_REPLICATION_STREAM_ID, checked. A name derived
 * from the stream id is reported against the stream id, with how long it may be.
 */
export function resolveReplicationNames(env: NodeJS.ProcessEnv = process.env): {
  streamId: string;
  slotName: string;
  publicationName: string;
} {
  const streamId = env.SLIPSTREAM_REPLICATION_STREAM_ID ?? "default";
  const explicitSlot = env.SLIPSTREAM_REPLICATION_SLOT;
  const explicitPublication = env.SLIPSTREAM_PUBLICATION_NAME;

  const slotName = explicitSlot ?? DEFAULT_SLOT_PREFIX + streamId;
  const publicationName = explicitPublication ?? DEFAULT_PUBLICATION_PREFIX + streamId;

  if (explicitPublication === undefined && streamId.includes("\0")) {
    throw new StartupSettingError("SLIPSTREAM_REPLICATION_STREAM_ID contains a NUL");
  }
  // Check characters before suggesting any shortened name.
  if (explicitSlot === undefined) checkSlotCharacters(slotName, "SLIPSTREAM_REPLICATION_STREAM_ID");
  else checkSlotName(slotName, "SLIPSTREAM_REPLICATION_SLOT");
  if (explicitPublication !== undefined) checkPublicationName(publicationName, "SLIPSTREAM_PUBLICATION_NAME");

  const prefixBytes = Math.max(
    explicitSlot === undefined ? DEFAULT_SLOT_PREFIX.length : 0,
    explicitPublication === undefined ? DEFAULT_PUBLICATION_PREFIX.length : 0
  );
  const maxBytes = PG_MAX_IDENTIFIER_BYTES - prefixBytes;
  if (prefixBytes && byteLength(streamId) > maxBytes) {
    const keep: Record<string, string> = {};
    if (explicitSlot === undefined) keep.SLIPSTREAM_REPLICATION_SLOT = cutIdentifier(slotName);
    if (explicitPublication === undefined) keep.SLIPSTREAM_PUBLICATION_NAME = cutIdentifier(publicationName);
    throw new StartupSettingError(
      `SLIPSTREAM_REPLICATION_STREAM_ID ${JSON.stringify(streamId)} may be at most ${maxBytes} bytes. ` +
      recoveryHint(keep)
    );
  }
  return { streamId, slotName, publicationName };
}
