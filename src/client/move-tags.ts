/**
 * Client-side tracking of subquery row tags, by the rules of the TanStack client
 * (`@tanstack/electric-db-collection`, `tag-index.ts` and the tag handling in
 * `electric.ts`), which reads the format the upstream server writes:
 *
 * - a tag has one slot per condition of the filter, joined with `/`; an empty slot means
 *   the condition is not part of that tag's OR branch;
 * - the OR branches are learned once, from the first tags that arrive;
 * - `active_conditions` says which conditions hold for a row; it is overwritten by every
 *   message that carries it;
 * - `move-out {pos, value}` makes the condition at `pos` inactive for every row with
 *   `value` in that slot, and a row goes when no branch has all its conditions active
 *   (a row without `active_conditions` goes when its last matching tag is removed);
 * - `move-in {pos, value}` makes the condition active again for those rows.
 */

import type { MovePattern, MoveTag } from "../types.ts";

type ParsedTag = Array<string | null>;

function parseTag(tag: MoveTag): ParsedTag {
  return tag.split("/").map((slot) => (slot === "" ? null : slot));
}

export class MoveTagTracker {
  private readonly rowTags = new Map<string, Set<MoveTag>>();
  private readonly active = new Map<string, boolean[]>();
  private index: Array<Map<string, Set<string>>> = [];
  private tagLength: number | undefined;
  private branches: number[][] | undefined;

  /** Forgets everything (on `must-refetch` or a reset). */
  reset(): void {
    this.rowTags.clear();
    this.active.clear();
    this.index = [];
    this.tagLength = undefined;
    this.branches = undefined;
  }

  /** Takes the `tags`, `removed_tags` and `active_conditions` of an insert or update. */
  apply(
    key: string,
    tags: MoveTag[] | undefined,
    removedTags: MoveTag[] | undefined,
    activeConditions: boolean[] | undefined
  ): void {
    if (!tags && !removedTags && !activeConditions) return;
    let set = this.rowTags.get(key);
    if (!set) this.rowTags.set(key, (set = new Set()));
    // Removed tags go first: removing a tag unindexes every slot value it has, and the
    // new tags may share some of them (the owner of `parent/owner` when only the parent
    // changed). The TanStack client adds first; the server sends `removed_tags` in their
    // own message before the new `tags` so that it does not matter there.
    for (const tag of removedTags ?? []) {
      if (this.tagLength === undefined) break;
      if (!set.delete(tag)) continue;
      // Keep the slot values another tag of the row still has.
      const kept = [...set].map(parseTag);
      const slots = parseTag(tag).map((value, pos) =>
        value !== null && kept.some((other) => other[pos] === value) ? null : value
      );
      this.unindexTag(key, slots);
    }
    for (const tag of tags ?? []) {
      const slots = parseTag(tag);
      if (this.tagLength === undefined) {
        this.tagLength = slots.length;
        for (let i = 0; i < slots.length; i++) this.index[i] = new Map();
      }
      if (slots.length !== this.tagLength) continue;
      set.add(tag);
      this.indexTag(key, slots);
    }
    if (tags && this.branches === undefined) {
      this.branches = tags.map((tag) =>
        parseTag(tag).flatMap((slot, pos) => (slot === null ? [] : [pos]))
      );
    }
    if (activeConditions && activeConditions.length > 0) {
      this.active.set(key, [...activeConditions]);
    }
  }

  /** Forgets a deleted row. */
  delete(key: string): void {
    const set = this.rowTags.get(key);
    if (set && this.tagLength !== undefined) {
      for (const tag of set) {
        const slots = parseTag(tag);
        if (slots.length === this.tagLength) this.unindexTag(key, slots);
      }
    }
    this.rowTags.delete(key);
    this.active.delete(key);
  }

  /** Applies a `move-out` event; returns the keys of the rows that leave the shape. */
  moveOut(patterns: MovePattern[]): string[] {
    const gone: string[] = [];
    if (this.tagLength === undefined) return gone;
    for (const pattern of patterns) {
      for (const key of [...(this.index[pattern.pos]?.get(pattern.value) ?? [])]) {
        const set = this.rowTags.get(key);
        if (!set) continue;
        const active = this.active.get(key);
        if (active && this.branches) {
          active[pattern.pos] = false;
          if (!this.branches.some((positions) => positions.every((pos) => active[pos]))) {
            this.delete(key);
            gone.push(key);
          }
          continue;
        }
        for (const tag of [...set]) {
          const slots = parseTag(tag);
          if (slots[pattern.pos] !== pattern.value) continue;
          set.delete(tag);
          this.unindexTag(key, slots);
        }
        if (set.size === 0) {
          this.rowTags.delete(key);
          gone.push(key);
        }
      }
    }
    return gone;
  }

  /** Applies a `move-in` event: the conditions at the patterns' slots hold again. */
  moveIn(patterns: MovePattern[]): void {
    if (this.tagLength === undefined) return;
    for (const pattern of patterns) {
      for (const key of this.index[pattern.pos]?.get(pattern.value) ?? []) {
        const active = this.active.get(key);
        if (active) active[pattern.pos] = true;
      }
    }
  }

  private indexTag(key: string, slots: ParsedTag): void {
    slots.forEach((value, pos) => {
      if (value === null) return;
      const byValue = this.index[pos]!;
      let keys = byValue.get(value);
      if (!keys) byValue.set(value, (keys = new Set()));
      keys.add(key);
    });
  }

  private unindexTag(key: string, slots: ParsedTag): void {
    slots.forEach((value, pos) => {
      if (value === null) return;
      const keys = this.index[pos]?.get(value);
      if (!keys) return;
      keys.delete(key);
      if (keys.size === 0) this.index[pos]!.delete(value);
    });
  }
}
