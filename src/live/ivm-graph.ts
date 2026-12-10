/**
 * Lightweight internal DBSP / Z-set multiset dataflow graph runner (`D2`, `MultiSet`,
 * `map`, `filter`, `concat`, `consolidate`, `output`, `reduce`, `distinct`).
 *
 * Replaces the `@tanstack/db-ivm` RC dependency since every production stateful operator
 * (`join`, `sharedRightJoin`, `reduce`, `distinct`, `topK`, `algebraicGroupBy`, `existsSummary`)
 * is already implemented in `src/live/sqlite-ivm-store.ts`.
 */

export type KeyValue<K, V> = [K, V];

export class MultiSet<T> {
  private readonly inner: Array<[T, number]>;

  constructor(entries: Array<[T, number]> = []) {
    this.inner = entries;
  }

  getInner(): Array<[T, number]> {
    return this.inner;
  }

  get length(): number {
    return this.inner.length;
  }
}

export interface StreamReader<T> {
  isEmpty(): boolean;
  drain(): MultiSet<T>[];
}

export interface StreamOperator {
  hasPendingWork(): boolean;
  run(): void;
}

export type PipedOperator<I, O> = (stream: IStreamBuilder<I>) => IStreamBuilder<O>;

export interface IStreamBuilder<T> {
  readonly graph: D2;
  connectReader(): StreamReader<T>;
  pipe<A>(op1: PipedOperator<T, A>): IStreamBuilder<A>;
  pipe<A, B>(op1: PipedOperator<T, A>, op2: PipedOperator<A, B>): IStreamBuilder<B>;
  pipe<A, B, C>(
    op1: PipedOperator<T, A>,
    op2: PipedOperator<A, B>,
    op3: PipedOperator<B, C>
  ): IStreamBuilder<C>;
  pipe<A, B, C, D>(
    op1: PipedOperator<T, A>,
    op2: PipedOperator<A, B>,
    op3: PipedOperator<B, C>,
    op4: PipedOperator<C, D>
  ): IStreamBuilder<D>;
  pipe<A, B, C, D, E>(
    op1: PipedOperator<T, A>,
    op2: PipedOperator<A, B>,
    op3: PipedOperator<B, C>,
    op4: PipedOperator<C, D>,
    op5: PipedOperator<D, E>
  ): IStreamBuilder<E>;
  pipe<A, B, C, D, E, F>(
    op1: PipedOperator<T, A>,
    op2: PipedOperator<A, B>,
    op3: PipedOperator<B, C>,
    op4: PipedOperator<C, D>,
    op5: PipedOperator<D, E>,
    op6: PipedOperator<E, F>
  ): IStreamBuilder<F>;
  pipe(...ops: Array<PipedOperator<any, any>>): IStreamBuilder<any>;
}

export interface RootStreamBuilder<T> extends IStreamBuilder<T> {
  readonly writer: { sendData(ms: MultiSet<T>): void };
  sendData(ms: MultiSet<T>): void;
}

class StreamChannel<T> implements RootStreamBuilder<T> {
  public readonly graph: D2;
  public readonly writer: { sendData(ms: MultiSet<T>): void };
  private readonly readers: Array<{ queue: MultiSet<T>[] }> = [];

  constructor(graph: D2) {
    this.graph = graph;
    this.writer = {
      sendData: (ms: MultiSet<T>) => this.sendData(ms),
    };
  }

  sendData(ms: MultiSet<T>): void {
    if (ms.getInner().length === 0) return;
    for (const r of this.readers) {
      r.queue.push(ms);
    }
  }

  connectReader(): StreamReader<T> {
    const state = { queue: [] as MultiSet<T>[] };
    this.readers.push(state);
    return {
      isEmpty: () => state.queue.length === 0,
      drain: () => {
        if (state.queue.length === 0) return [];
        const drained = state.queue;
        state.queue = [];
        return drained;
      },
    };
  }

  pipe(...ops: Array<PipedOperator<any, any>>): IStreamBuilder<any> {
    let current: IStreamBuilder<any> = this;
    for (const op of ops) {
      current = op(current);
    }
    return current;
  }
}

export class D2 {
  private readonly operators: StreamOperator[] = [];

  newInput<T>(): RootStreamBuilder<T> {
    return new StreamChannel<T>(this);
  }

  addOperator(op: StreamOperator): void {
    this.operators.push(op);
  }

  finalize(): void {
    // Operators are already registered in topological build order.
  }

  run(): void {
    let progress = true;
    while (progress) {
      progress = false;
      for (const op of this.operators) {
        if (op.hasPendingWork()) {
          op.run();
          progress = true;
        }
      }
    }
  }
}

function stableKey(val: unknown): string {
  if (val === null) return "N";
  if (val === undefined) return "U";
  const t = typeof val;
  if (t === "string") return `S:${val}`;
  if (t === "number") return Object.is(val, -0) ? "D:0" : `D:${val}`;
  if (t === "boolean") return val ? "B:1" : "B:0";
  if (t === "bigint") return `I:${val.toString()}`;
  if (Array.isArray(val)) {
    let s = "[";
    for (let i = 0; i < val.length; i++) {
      if (i > 0) s += ",";
      s += stableKey(val[i]);
    }
    return `${s}]`;
  }
  if (val instanceof Date) return `T:${val.getTime()}`;
  if (t === "object") {
    const rec = val as Record<string, unknown>;
    const keys = Object.keys(rec).sort();
    let s = "{";
    for (let i = 0; i < keys.length; i++) {
      if (i > 0) s += ",";
      const k = keys[i]!;
      s += `${JSON.stringify(k)}:${stableKey(rec[k])}`;
    }
    return `${s}}`;
  }
  return `O:${String(val)}`;
}

export function map<I, O>(fn: (item: I) => O): PipedOperator<I, O> {
  return (stream) => {
    const reader = stream.connectReader();
    const out = stream.graph.newInput<O>();
    stream.graph.addOperator({
      hasPendingWork: () => !reader.isEmpty(),
      run: () => {
        const res: Array<[O, number]> = [];
        for (const ms of reader.drain()) {
          for (const [item, mult] of ms.getInner()) {
            if (mult !== 0) res.push([fn(item), mult]);
          }
        }
        if (res.length > 0) out.sendData(new MultiSet(res));
      },
    });
    return out;
  };
}

export function filter<T>(pred: (item: T) => boolean): PipedOperator<T, T> {
  return (stream) => {
    const reader = stream.connectReader();
    const out = stream.graph.newInput<T>();
    stream.graph.addOperator({
      hasPendingWork: () => !reader.isEmpty(),
      run: () => {
        const res: Array<[T, number]> = [];
        for (const ms of reader.drain()) {
          for (const [item, mult] of ms.getInner()) {
            if (mult !== 0 && pred(item)) res.push([item, mult]);
          }
        }
        if (res.length > 0) out.sendData(new MultiSet(res));
      },
    });
    return out;
  };
}

export function concat<T>(other: IStreamBuilder<T>): PipedOperator<T, T> {
  return (stream) => {
    const readerA = stream.connectReader();
    const readerB = other.connectReader();
    const out = stream.graph.newInput<T>();
    stream.graph.addOperator({
      hasPendingWork: () => !readerA.isEmpty() || !readerB.isEmpty(),
      run: () => {
        const res: Array<[T, number]> = [];
        for (const ms of readerA.drain()) {
          for (const entry of ms.getInner()) res.push(entry);
        }
        for (const ms of readerB.drain()) {
          for (const entry of ms.getInner()) res.push(entry);
        }
        if (res.length > 0) out.sendData(new MultiSet(res));
      },
    });
    return out;
  };
}

export function consolidate<T>(): PipedOperator<T, T> {
  return (stream) => {
    const reader = stream.connectReader();
    const out = stream.graph.newInput<T>();
    stream.graph.addOperator({
      hasPendingWork: () => !reader.isEmpty(),
      run: () => {
        const counts = new Map<string, { item: T; mult: number }>();
        for (const ms of reader.drain()) {
          for (const [item, mult] of ms.getInner()) {
            if (mult === 0) continue;
            const k = stableKey(item);
            const ex = counts.get(k);
            if (!ex) {
              counts.set(k, { item, mult });
            } else {
              ex.mult += mult;
              if (ex.mult === 0) counts.delete(k);
            }
          }
        }
        if (counts.size > 0) {
          const res: Array<[T, number]> = [];
          for (const { item, mult } of counts.values()) {
            if (mult !== 0) res.push([item, mult]);
          }
          if (res.length > 0) out.sendData(new MultiSet(res));
        }
      },
    });
    return out;
  };
}

export function output<T>(cb: (ms: MultiSet<T>) => void): PipedOperator<T, T> {
  return (stream) => {
    const reader = stream.connectReader();
    const out = stream.graph.newInput<T>();
    stream.graph.addOperator({
      hasPendingWork: () => !reader.isEmpty(),
      run: () => {
        for (const ms of reader.drain()) {
          cb(ms);
          out.sendData(ms);
        }
      },
    });
    return out;
  };
}

export function distinct<K, V>(
  by?: (item: KeyValue<K, V>) => unknown
): PipedOperator<KeyValue<K, V>, KeyValue<number, V>> {
  return (stream) => {
    const reader = stream.connectReader();
    const out = stream.graph.newInput<KeyValue<number, V>>();
    const counts = new Map<string, { val: V; mult: number }>();
    stream.graph.addOperator({
      hasPendingWork: () => !reader.isEmpty(),
      run: () => {
        const emitted: Array<[KeyValue<number, V>, number]> = [];
        for (const ms of reader.drain()) {
          for (const [item, mult] of ms.getInner()) {
            if (mult === 0) continue;
            const dKey = by ? stableKey(by(item)) : stableKey(item);
            const ex = counts.get(dKey);
            const prev = ex?.mult ?? 0;
            const next = prev + mult;
            if (next === 0) {
              counts.delete(dKey);
            } else {
              counts.set(dKey, { val: item[1], mult: next });
            }
            if (prev <= 0 && next > 0) {
              emitted.push([[0, item[1]], 1]);
            } else if (prev > 0 && next <= 0) {
              emitted.push([[0, ex!.val], -1]);
            }
          }
        }
        if (emitted.length > 0) out.sendData(new MultiSet(emitted));
      },
    });
    return out;
  };
}

export function reduce<K, V1, V2>(
  fn: (values: Array<[V1, number]>) => Array<[V2, number]>
): PipedOperator<KeyValue<K, V1>, KeyValue<K, V2>> {
  return (stream) => {
    const reader = stream.connectReader();
    const out = stream.graph.newInput<KeyValue<K, V2>>();
    const inputByKey = new Map<
      string,
      { rawKey: K; entries: Map<string, { val: V1; mult: number }> }
    >();
    const prevOutByKey = new Map<string, Map<string, { val: V2; mult: number }>>();

    stream.graph.addOperator({
      hasPendingWork: () => !reader.isEmpty(),
      run: () => {
        const dirtyKeys = new Map<string, K>();
        for (const ms of reader.drain()) {
          for (const [[rawKey, val], mult] of ms.getInner()) {
            if (mult === 0) continue;
            const kStr = stableKey(rawKey);
            dirtyKeys.set(kStr, rawKey);
            let bucket = inputByKey.get(kStr);
            if (!bucket) {
              bucket = { rawKey, entries: new Map() };
              inputByKey.set(kStr, bucket);
            }
            const vStr = stableKey(val);
            const ex = bucket.entries.get(vStr);
            const next = (ex?.mult ?? 0) + mult;
            if (next === 0) {
              bucket.entries.delete(vStr);
            } else {
              bucket.entries.set(vStr, { val, mult: next });
            }
            if (bucket.entries.size === 0) {
              inputByKey.delete(kStr);
            }
          }
        }

        const emitted: Array<[KeyValue<K, V2>, number]> = [];
        for (const [kStr, rawKey] of dirtyKeys) {
          const bucket = inputByKey.get(kStr);
          const nextOutMap = new Map<string, { val: V2; mult: number }>();
          if (bucket && bucket.entries.size > 0) {
            const inputEntries: Array<[V1, number]> = [];
            for (const { val, mult } of bucket.entries.values()) {
              inputEntries.push([val, mult]);
            }
            for (const [outVal, outMult] of fn(inputEntries)) {
              if (outMult === 0) continue;
              const ovStr = stableKey(outVal);
              const ex = nextOutMap.get(ovStr);
              const next = (ex?.mult ?? 0) + outMult;
              if (next === 0) {
                nextOutMap.delete(ovStr);
              } else {
                nextOutMap.set(ovStr, { val: outVal, mult: next });
              }
            }
          }

          const prevOutMap = prevOutByKey.get(kStr);
          if (prevOutMap) {
            for (const [ovStr, { val, mult }] of prevOutMap) {
              const nextMult = nextOutMap.get(ovStr)?.mult ?? 0;
              const diff = nextMult - mult;
              if (diff !== 0) emitted.push([[rawKey, val], diff]);
            }
          }
          for (const [ovStr, { val, mult }] of nextOutMap) {
            if (!prevOutMap || !prevOutMap.has(ovStr)) {
              emitted.push([[rawKey, val], mult]);
            }
          }

          if (nextOutMap.size === 0) {
            prevOutByKey.delete(kStr);
          } else {
            prevOutByKey.set(kStr, nextOutMap);
          }
        }

        if (emitted.length > 0) out.sendData(new MultiSet(emitted));
      },
    });
    return out;
  };
}
