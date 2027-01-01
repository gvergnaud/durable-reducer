import type { HotOp } from './protocol.js';

/**
 * Runtime serializability validator: rejects functions, symbols, bigints,
 * circular references, and non-plain class instances (Map, Set, Date, RegExp, etc.).
 * Ensures durable state (`hot`, `logs`, step results) can never silently hold closures or handles.
 */
export class NonSerializableError extends Error {
  readonly path: string;
  constructor(path: string, reason: string) {
    super(`Non-serializable value at "${path}": ${reason}`);
    this.name = 'NonSerializableError';
    this.path = path;
  }
}

export function assertSerializable(value: unknown, path = '$', seen?: Set<object>): void {
  if (value === null || value === undefined) return;
  const t = typeof value;
  if (t === 'string' || t === 'boolean') return;
  if (t === 'number') {
    if (!Number.isFinite(value)) {
      throw new NonSerializableError(path, `non-finite number (${String(value)})`);
    }
    return;
  }
  if (t === 'function') {
    throw new NonSerializableError(path, 'functions/closures cannot be stored in durable state');
  }
  if (t === 'symbol') {
    throw new NonSerializableError(path, 'symbols cannot be stored in durable state');
  }
  if (t === 'bigint') {
    throw new NonSerializableError(path, 'bigints are not JSON/CBOR-portable without encoding');
  }
  if (t === 'object') {
    const obj = value as object;
    const visited = seen ?? new Set<object>();
    if (visited.has(obj)) {
      throw new NonSerializableError(path, 'circular reference detected');
    }
    visited.add(obj);
    if (Array.isArray(obj)) {
      for (let i = 0; i < obj.length; i++) {
        assertSerializable(obj[i], `${path}[${i}]`, visited);
      }
      visited.delete(obj);
      return;
    }
    const proto = Object.getPrototypeOf(obj);
    if (proto !== Object.prototype && proto !== null) {
      const ctorName = (obj as { constructor?: { name?: string } }).constructor?.name ?? 'UnknownClass';
      throw new NonSerializableError(path, `non-plain object (${ctorName}) cannot be stored in durable state`);
    }
    for (const [k, v] of Object.entries(obj as Record<string, unknown>)) {
      if (v !== undefined) {
        assertSerializable(v, `${path}.${k}`, visited);
      }
    }
    visited.delete(obj);
  }
}

/**
 * Fast structured clone for plain JSON-serializable objects (also validates serializability
 * and transparently unwraps any Draft Proxies).
 */
export function cloneDurable<T>(value: T, path = '$'): T {
  const unwrapped = unwrapDeep(value);
  assertSerializable(unwrapped, path);
  if (unwrapped === null || typeof unwrapped !== 'object') return unwrapped;
  return structuredClone(unwrapped);
}

/**
 * Apply a single HotOp in-place to a mutable hot_state object.
 */
export function applyHotOp(target: Record<string, unknown>, op: HotOp): void {
  if (op.path.length === 0) {
    if (op.op === 'set' && op.value !== null && typeof op.value === 'object' && !Array.isArray(op.value)) {
      for (const k of Object.keys(target)) delete target[k];
      Object.assign(target, structuredClone(op.value));
      return;
    }
    throw new Error(`Invalid HotOp "${op.op}" with empty path`);
  }

  // Traverse to parent container
  let cur: unknown = target;
  for (let i = 0; i < op.path.length - 1; i++) {
    const seg = op.path[i]!;
    if (cur === null || typeof cur !== 'object') {
      throw new Error(`Cannot traverse path ${op.path.join('.')} at segment "${seg}"`);
    }
    const container = cur as Record<string, unknown>;
    if (!(seg in container) || container[seg] === null || typeof container[seg] !== 'object') {
      container[seg] = {};
    }
    cur = container[seg];
  }

  const leaf = op.path[op.path.length - 1]!;
  if (cur === null || typeof cur !== 'object') {
    throw new Error(`Parent of "${op.path.join('.')}" is not an object`);
  }
  const parent = cur as Record<string, unknown>;

  switch (op.op) {
    case 'set': {
      parent[leaf] = op.value === undefined ? undefined : structuredClone(op.value);
      break;
    }
    case 'del': {
      if (Array.isArray(parent)) {
        const idx = Number(leaf);
        if (Number.isInteger(idx)) parent.splice(idx, 1);
      } else {
        delete parent[leaf];
      }
      break;
    }
    case 'inc': {
      const prev = parent[leaf];
      const base = typeof prev === 'number' ? prev : 0;
      parent[leaf] = base + op.delta;
      break;
    }
    case 'push': {
      let arr = parent[leaf];
      if (!Array.isArray(arr)) {
        arr = [];
        parent[leaf] = arr;
      }
      (arr as unknown[]).push(structuredClone(op.value));
      break;
    }
    case 'append_str': {
      const prev = parent[leaf];
      const base = typeof prev === 'string' ? prev : '';
      parent[leaf] = base + op.suffix;
      break;
    }
  }
}

export function applyHotOps(target: Record<string, unknown>, ops: readonly HotOp[]): void {
  for (const op of ops) {
    applyHotOp(target, op);
  }
}

/**
 * Draft-Proxy HotOp recorder: mutating `draft.phase = ...`, `draft.queue.push(x)`,
 * `draft.turnSeq += 1`, `delete draft.phase.pending[id]`, or `draft.note += "!"`
 * records minimal HotOp[] in O(mutations) with ZERO full-state diffing!
 *
 * Operates on a working copy of `baseState` so uncommitted/thrown transitions
 * never corrupt cached state.
 */
export interface HotDraftSession<T extends Record<string, unknown>> {
  readonly draft: T;
  readonly ops: HotOp[];
  /** Explicit helper methods for callers who prefer direct op methods */
  getOps(): HotOp[];
  /** Read final materialized hot state */
  snapshot(): T;
}

const RAW_TARGET = Symbol('RAW_TARGET');

function unwrapRaw<V>(val: V): V {
  if (val !== null && typeof val === 'object' && RAW_TARGET in (val as object)) {
    return (val as Record<symbol, V>)[RAW_TARGET]!;
  }
  return val;
}

export function unwrapDeep<V>(val: V): V {
  const raw = unwrapRaw(val);
  if (raw === null || typeof raw !== 'object') return raw;
  if (Array.isArray(raw)) {
    return raw.map((item) => unwrapDeep(item)) as unknown as V;
  }
  const proto = Object.getPrototypeOf(raw);
  if (proto !== Object.prototype && proto !== null) {
    return raw; // Let assertSerializable reject non-plain class instances
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(raw as Record<string, unknown>)) {
    if (v !== undefined) out[k] = unwrapDeep(v);
  }
  return out as V;
}

export function createHotDraft<T extends Record<string, unknown>>(baseState: T): HotDraftSession<T> {
  // Clone only once at transition start (hot state is small < 32 KB; zero tree diff at commit!)
  const working: T = structuredClone(baseState);
  const ops: HotOp[] = [];
  let proxyCache = new WeakMap<object, object>();

  function wrap<V extends object>(target: V, path: string[]): V {
    const cached = proxyCache.get(target);
    if (cached) return cached as V;

    const proxy = new Proxy(target, {
      get(obj, prop, receiver) {
        if (prop === RAW_TARGET) return obj;

        if (Array.isArray(obj) && typeof prop === 'string') {
          if (prop === 'push') {
            return (...items: unknown[]) => {
              for (const item of items) {
                const raw = unwrapDeep(item);
                assertSerializable(raw, [...path, 'push'].join('.'));
                const cloned = structuredClone(raw);
                obj.push(cloned);
                ops.push({ op: 'push', path: [...path], value: cloned });
              }
              return obj.length;
            };
          }
          if (prop === 'pop' || prop === 'shift' || prop === 'unshift' || prop === 'splice' || prop === 'reverse' || prop === 'sort') {
            return (...args: unknown[]) => {
              const rawArgs = args.map((a) => {
                const u = unwrapDeep(a);
                if (typeof u !== 'function') assertSerializable(u, [...path, prop].join('.'));
                return typeof u === 'function' ? u : structuredClone(u);
              });
              const res = (Array.prototype[prop as keyof typeof Array.prototype] as (...a: unknown[]) => unknown).apply(obj, rawArgs);
              // Reset cache so shifted element indices never retain stale paths
              proxyCache = new WeakMap<object, object>();
              ops.push({ op: 'set', path: [...path], value: structuredClone(obj) });
              return res;
            };
          }
        }

        const value = Reflect.get(obj, prop, receiver);
        if (typeof prop === 'symbol') return value;
        if (value !== null && typeof value === 'object') {
          return wrap(value as object, [...path, String(prop)]);
        }
        return value;
      },

      set(obj, prop, newValue) {
        if (typeof prop === 'symbol') {
          return Reflect.set(obj, prop, newValue);
        }
        const key = String(prop);
        const fullPath = [...path, key];
        const rawNew = unwrapDeep(newValue);
        assertSerializable(rawNew, fullPath.join('.'));

        const prev = (obj as Record<string, unknown>)[key];

        // Emit minimal HotOp when updating number (inc) or appending string (append_str)
        if (typeof prev === 'number' && typeof rawNew === 'number') {
          const delta = rawNew - prev;
          (obj as Record<string, unknown>)[key] = rawNew;
          if (delta !== 0) {
            ops.push({ op: 'inc', path: fullPath, delta });
          }
          return true;
        }
        if (typeof prev === 'string' && typeof rawNew === 'string' && rawNew.startsWith(prev) && rawNew.length > prev.length) {
          const suffix = rawNew.slice(prev.length);
          (obj as Record<string, unknown>)[key] = rawNew;
          ops.push({ op: 'append_str', path: fullPath, suffix });
          return true;
        }

        const cloned = rawNew === undefined ? undefined : structuredClone(rawNew);
        (obj as Record<string, unknown>)[key] = cloned;
        if (cloned === undefined) {
          ops.push({ op: 'del', path: fullPath });
        } else {
          ops.push({ op: 'set', path: fullPath, value: cloned });
        }
        return true;
      },

      deleteProperty(obj, prop) {
        if (typeof prop === 'symbol') {
          return Reflect.deleteProperty(obj, prop);
        }
        const key = String(prop);
        const existed = Object.prototype.hasOwnProperty.call(obj, key);
        const res = Reflect.deleteProperty(obj, key);
        if (existed) {
          ops.push({ op: 'del', path: [...path, key] });
        }
        return res;
      },
    });

    proxyCache.set(target, proxy);
    return proxy;
  }

  const draft = wrap(working, []);
  return {
    draft,
    ops,
    getOps: () => ops,
    snapshot: () => working,
  };
}
