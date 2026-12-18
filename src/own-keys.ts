/**
 * Objects whose member names come from data: column names, aliases, JSON members,
 * parameter names.
 *
 * Postgres treats `__proto__`, `constructor` or `toString` as ordinary names, but an
 * ordinary JavaScript object does not:
 *
 * - `obj["__proto__"] = value` creates no member. It replaces the object's prototype
 *   (or does nothing when `value` is not an object), so the member is silently lost.
 * - `obj[name]` and `name in obj` see inherited members: `{}["toString"]` is a function
 *   and `"constructor" in {}` is true.
 *
 * `JSON.parse`, object spread, `Object.fromEntries` and computed keys in an object
 * literal (`{ [name]: value }`) already create real members. Everything else that
 * stores or looks up a name taken from data goes through these helpers.
 *
 * This module has no imports, so the browser client can use it too.
 */

/** Sets `obj[key] = value` as an own, enumerable member, also when `key` is `"__proto__"`. */
export function setOwn<T>(obj: Record<string, T>, key: string, value: NoInfer<T>): void {
  if (key === "__proto__") {
    Object.defineProperty(obj, key, {
      value,
      writable: true,
      enumerable: true,
      configurable: true,
    });
  } else {
    obj[key] = value;
  }
}

/** True when `obj` has its own member `key` (inherited members such as `toString` do not count). */
export function hasOwn(obj: object, key: string): boolean {
  return Object.prototype.hasOwnProperty.call(obj, key);
}

/** `obj[key]` when `obj` has its own member `key`, otherwise `undefined`. */
export function getOwn<T>(obj: Readonly<Record<string, T>>, key: string): T | undefined {
  return Object.prototype.hasOwnProperty.call(obj, key) ? obj[key] : undefined;
}
