/**
 * The rules by which `@tanstack/electric-db-collection` (1.0.0-rc.1.8) reads row tags
 * and move events: a port of its `tag-index.ts` and of the tag handling in its
 * `electric.ts`, and nothing specific to this server. The format is that of the current
 * upstream server:
 *
 * - a tag has one slot per condition of the filter, joined with `/`; an empty slot means
 *   the condition is not part of that OR branch;
 * - a row carries one tag per OR branch, and `active_conditions` says which conditions
 *   hold for it now;
 * - on `move-out {pos, value}` the condition at `pos` becomes inactive for every row with
 *   `value` in that slot, and a row goes when no branch has all of its conditions active
 *   (without `active_conditions`: when its last tag is removed).
 *
 * Kept apart from `src/` on purpose: the tests must not read tags with the code they test.
 */

export type Pattern = { pos: number; value: string };

function parse(tag: string): Array<string | null> {
  return tag.split("/").map((slot) => (slot === "" ? null : slot));
}

/** Whether the tags of one row are in the upstream format: a slot for every entry of `active_conditions`. */
export function inUpstreamFormat(tags: string[], active: boolean[] | undefined): boolean {
  return active !== undefined && active.length > 0 && tags.length > 0 && tags.every((tag) => tag.split("/").length === active.length);
}

export class TanStackTags {
  private readonly tagSets = new Map<string, Set<string>>();
  private readonly index: Array<Map<string, Set<string>>> = [];
  private tagLength: number | undefined;
  private readonly active = new Map<string, boolean[]>();
  private branches: number[][] | undefined;

  /** Forget every row, as after a 409. */
  reset(): void {
    this.tagSets.clear();
    this.index.length = 0;
    this.tagLength = undefined;
    this.active.clear();
    this.branches = undefined;
  }

  /** The headers of an insert or update for `key`. */
  take(key: string, tags: string[] | undefined, removed: string[] | undefined, active: boolean[] | undefined): void {
    let set = this.tagSets.get(key);
    if (!set) this.tagSets.set(key, (set = new Set()));
    for (const tag of tags ?? []) {
      const slots = parse(tag);
      if (this.tagLength === undefined) {
        this.tagLength = slots.length;
        for (let i = 0; i < slots.length; i++) this.index[i] = new Map();
      }
      if (slots.length !== this.tagLength) continue;
      set.add(tag);
      slots.forEach((value, pos) => {
        if (value === null) return;
        const byValue = this.index[pos]!;
        if (!byValue.has(value)) byValue.set(value, new Set());
        byValue.get(value)!.add(key);
      });
    }
    // The branches of the filter are learned once, from the first tags that arrive.
    if (tags && this.branches === undefined) {
      this.branches = tags.map((tag) => parse(tag).flatMap((value, pos) => (value === null ? [] : [pos])));
    }
    for (const tag of removed ?? []) {
      if (this.tagLength === undefined) break;
      set.delete(tag);
      this.unindex(key, tag);
    }
    if (active && active.length > 0) this.active.set(key, [...active]);
  }

  private unindex(key: string, tag: string): void {
    parse(tag).forEach((value, pos) => {
      if (value === null) return;
      const keys = this.index[pos]?.get(value);
      keys?.delete(key);
      if (keys?.size === 0) this.index[pos]!.delete(value);
    });
  }

  /** The row was deleted, or left. */
  forget(key: string): void {
    if (this.tagLength === undefined) return;
    for (const tag of this.tagSets.get(key) ?? []) if (parse(tag).length === this.tagLength) this.unindex(key, tag);
    this.tagSets.delete(key);
    this.active.delete(key);
  }

  /** Applies a `move-out` event and returns the keys of the rows that leave. */
  moveOut(patterns: Pattern[]): string[] {
    const left: string[] = [];
    if (this.tagLength === undefined) return left;
    for (const pattern of patterns) {
      for (const key of [...(this.index[pattern.pos]?.get(pattern.value) ?? [])]) {
        const set = this.tagSets.get(key);
        if (!set) continue;
        const active = this.active.get(key);
        let gone: boolean;
        if (active && this.branches) {
          active[pattern.pos] = false;
          gone = !this.branches.some((positions) => positions.every((pos) => active[pos]));
          if (gone) this.forget(key);
        } else {
          for (const tag of [...set]) {
            if (parse(tag)[pattern.pos] !== pattern.value) continue;
            set.delete(tag);
            this.unindex(key, tag);
          }
          gone = set.size === 0;
          if (gone) this.tagSets.delete(key);
        }
        if (gone) left.push(key);
      }
    }
    return left;
  }

  /** Applies a `move-in` event: the condition holds again for the rows that carry the value. */
  moveIn(patterns: Pattern[]): void {
    if (this.tagLength === undefined) return;
    for (const pattern of patterns) {
      for (const key of this.index[pattern.pos]?.get(pattern.value) ?? []) {
        const active = this.active.get(key);
        if (active) active[pattern.pos] = true;
      }
    }
  }
}
