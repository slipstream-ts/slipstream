import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import {
  LiveQuery,
  createSlipstreamReactHooks,
  type MinimalReactRuntime,
  type SlipstreamReactHooks,
} from "../src/client/index.ts";

const upToDate = { headers: { control: "up-to-date" } };
const change = (id: number, operation: string, name: string) => ({
  key: `"public"."items"/"${id}"`, value: { id, name }, headers: { operation },
});

let lastHandle = 0;

/** Answers each request with the next batch pushed by the test. */
function fakeServer() {
  const queue: unknown[][] = [];
  let wake: (() => void) | undefined;
  let offset = 0;
  let handle = `h${++lastHandle}`;
  return {
    /** Resolves when the client has applied the batch and waits for the next one. */
    async push(...messages: unknown[]) {
      queue.push([...messages, upToDate]);
      wake?.();
      wake = undefined;
      while (queue.length || !wake) await sleep(1);
    },
    fetchClient: (async (_url, init) => {
      while (!queue.length) {
        await new Promise<void>((resolve, reject) => {
          wake = resolve;
          init!.signal!.addEventListener("abort", () => reject(init!.signal!.reason));
        });
      }
      const messages = queue.shift()!;
      const headers = { "electric-handle": handle, "electric-offset": `${++offset}_0` };
      if (JSON.stringify(messages).includes("must-refetch")) handle = `h${++lastHandle}`;
      return Response.json(messages, { headers });
    }) as typeof fetch,
  };
}

/** Renders one component: hooks keep their refs, a changed snapshot renders again. */
function mount<Result>(component: (hooks: SlipstreamReactHooks) => Result) {
  const refs: Array<{ current: unknown }> = [];
  let cursor = 0;
  let snapshot: unknown;
  let subscribed: unknown;
  let unsubscribe = () => {};
  const results: Result[] = [];
  const hooks = createSlipstreamReactHooks({
    useRef: (initial: unknown) => (refs[cursor++] ??= { current: initial }),
    useSyncExternalStore(subscribe: (cb: () => void) => () => void, getSnapshot: () => unknown) {
      snapshot = getSnapshot();
      if (subscribed !== subscribe) {
        subscribed = subscribe;
        unsubscribe();
        unsubscribe = subscribe(() => {
          if (!Object.is(snapshot, getSnapshot())) render();
        });
      }
      return snapshot;
    },
  } as unknown as MinimalReactRuntime);
  function render() {
    cursor = 0;
    results.push(component(hooks));
    return results.at(-1)!;
  }
  render();
  return { results, render, last: () => results.at(-1)!, unmount: () => unsubscribe() };
}

const sources = {
  useLiveQuery: (hooks: SlipstreamReactHooks, extra: object) =>
    hooks.useLiveQuery<any, any>({ url: "http://client.test/v1/query", sql: "s", liveSse: false, ...extra }),
  useShape: (hooks: SlipstreamReactHooks, extra: object) =>
    hooks.useShape<any, any>({
      url: "http://client.test/v1/shape", params: { table: "items" }, liveSse: false, ...extra,
    }),
};

for (const [name, use] of Object.entries(sources)) {
  describe(name, () => {
    it("keeps the rows array while no row changes", async () => {
      const { push, fetchClient } = fakeServer();
      const rowsOnly = (snapshot: any) => snapshot.rows;
      const all = mount((hooks) => use(hooks, { fetchClient }));
      await push(change(1, "insert", "one"), change(2, "insert", "two"));
      const before = all.last();
      assert.equal(before.rows.length, 2);
      const selected = mount((hooks) => use(hooks, { fetchClient, selector: rowsOnly }));
      const renders = selected.results.length;

      await push();
      await push();
      const after = all.last();
      assert.notEqual(after, before);
      assert.notEqual(after.offset, before.offset);
      assert.equal(after.rows, before.rows);
      assert.equal(after.value, before.value);
      assert.equal(selected.results.length, renders, "a component that selects the rows does not render again");

      for (const [message, expected] of [
        [change(1, "update", "ONE"), ["ONE", "two"]],
        [change(2, "delete", ""), ["ONE"]],
        [{ headers: { control: "must-refetch" } }, []],
        [change(3, "insert", "three"), ["three"]],
      ] as const) {
        const previous = all.last().rows;
        await push(message);
        assert.notEqual(all.last().rows, previous);
        assert.deepEqual(all.last().rows.map((row: any) => row.name), expected);
        assert.deepEqual(selected.last(), all.last().rows);
      }
      all.unmount();
      selected.unmount();
    });

    it("an inline selector with isEqual keeps its result when the parent renders again", async () => {
      const { push, fetchClient } = fakeServer();
      let minimum = 0;
      const component = mount((hooks) => use(hooks, {
        fetchClient,
        selector: (snapshot: any) => snapshot.rows.map((row: any) => row.id).filter((id: number) => id > minimum),
        isEqual: (a: number[], b: number[]) => a.join() === b.join(),
      }));
      await push(change(1, "insert", "one"), change(2, "insert", "two"));
      const before = component.last();
      assert.deepEqual(before, [1, 2]);
      assert.equal(component.render(), before);
      assert.equal(component.render(), before);
      // The new selector is used, not the one from the first render.
      minimum = 1;
      assert.deepEqual(component.render(), [2]);
      component.unmount();
    });

    it("does not compare with a selection from before the selector was taken away", async () => {
      const { push, fetchClient } = fakeServer();
      let extra: object = { selector: (snapshot: any) => snapshot.rows.length };
      const component = mount((hooks) => use(hooks, { fetchClient, ...extra }));
      await push(change(1, "insert", "one"));
      assert.equal(component.last(), 1);
      extra = {};
      assert.equal((component.render() as any).rows.length, 1);
      extra = {
        selector: (snapshot: any) => snapshot.rows.map((row: any) => row.id),
        isEqual: (a: number[], b: number[]) => a.join() === b.join(),
      };
      assert.deepEqual(component.render(), [1]);
      component.unmount();
    });
  });
}

it("LiveQuery keeps the rows array while no row changes", async () => {
  const { push, fetchClient } = fakeServer();
  const query = new LiveQuery({ url: "http://client.test/v1/query", sql: "s", liveSse: false, fetchClient });
  await push(change(1, "insert", "one"));
  const { rows, offset } = query.getSnapshot();
  await push();
  assert.equal(query.rows, rows);
  assert.notEqual(query.offset, offset);
  await push(change(2, "insert", "two"));
  assert.equal(query.rows.length, 2);
  assert.equal(rows.length, 1);
  query.close();
});
