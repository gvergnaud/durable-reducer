// Type tests: this file must compile, and every `@ts-expect-error` must be an
// error, or `tsc` fails. They pin what the typed API refuses.

import { test } from 'node:test';
import { defineEffects, defineEntity, entityRef, Client, type EffectFailure } from '../src/index.js';

interface CounterSpec {
  state: { count: number; saves: string[]; failures: number };
  actions: {
    add: { n: number };
    saved: { at: string };
    saveFailed: EffectFailure<{ count: number }>;
    tick: {};
  };
  updates: {
    get: { input: {}; output: number };
    reset: { input: { to: number }; output: { previous: number } };
  };
  effects: {
    save: { input: { count: number }; output: { at: string } };
  };
}

export const counter = defineEntity<CounterSpec>({
  type: 'counter',
  initial: () => ({ count: 0, saves: [], failures: 0 }),
  actions: {
    add: (s, { n }, fx) => {
      fx.run('save', { count: s.count + n }, { onOk: 'saved', onErr: 'saveFailed' });
      fx.after('tick', 1_000, 'tick', {});
      return { ...s, count: s.count + n };
    },
    saved: (s, { at }) => ({ ...s, saves: [...s.saves, at] }),
    saveFailed: (s, failure) => ({ ...s, failures: s.failures + failure.attempts }),
    tick: (s) => s,
  },
  updates: {
    get: (s) => [s, s.count],
    reset: (s, { to }) => [{ ...s, count: to }, { previous: s.count }],
  },
});

defineEntity<CounterSpec>({
  type: 'counter',
  initial: () => ({ count: 0, saves: [], failures: 0 }),
  // @ts-expect-error: a missing handler (tick) is a type error: handling is exhaustive
  actions: {
    add: (s) => s,
    saved: (s) => s,
    saveFailed: (s) => s,
  },
  updates: { get: (s) => [s, s.count], reset: (s) => [s, { previous: 0 }] },
});

defineEntity<CounterSpec>({
  type: 'counter',
  initial: () => ({ count: 0, saves: [], failures: 0 }),
  actions: {
    add: (s, p, fx) => {
      // @ts-expect-error: payload fields are typed
      p.m;
      // @ts-expect-error: unknown effect
      fx.run('delete', {});
      // @ts-expect-error: wrong effect input
      fx.run('save', { count: 'one' });
      // @ts-expect-error: onOk must accept the effect output ({ at }), `add` takes { n }
      fx.run('save', { count: 1 }, { onOk: 'add' });
      // @ts-expect-error: onErr must accept an EffectFailure
      fx.run('save', { count: 1 }, { onErr: 'saved' });
      // @ts-expect-error: timer action payload is typed
      fx.after('k', 10, 'add', { n: 'x' });
      return s;
    },
    saved: (s) => s,
    saveFailed: (s) => s,
    tick: (s) => s,
  },
  updates: {
    // @ts-expect-error: an update returns [state, output] with the declared output type
    get: (s) => [s, 'not a number'],
    reset: (s) => [s, { previous: 0 }],
  },
});

defineEffects(counter, {
  save: async ({ count }, ctx) => ({ at: `${ctx.idempotencyKey}:${count}` }),
});

// @ts-expect-error: effect handlers are exhaustive and typed
defineEffects(counter, {});

async function clientSide(client: Client) {
  const c = client.entity(counter, 'c1');
  await c.send('add', { n: 1 });
  // @ts-expect-error: unknown action
  await c.send('remove', { n: 1 });
  // @ts-expect-error: wrong payload
  await c.send('add', { n: '1' });
  const n: number = await c.update('get', {});
  const r: { previous: number } = await c.update('reset', { to: 3 });
  // @ts-expect-error: update output is typed
  const wrong: string = await c.update('get', {});
  // @ts-expect-error: actions are not updates
  await c.update('add', { n: 1 });
  // A type-only reference works for clients that do not load the reducer.
  await client.entity(entityRef<CounterSpec>('counter'), 'c2').send('tick', {});
  return [n, r, wrong];
}

test('the typed API compiles as intended', () => {
  void clientSide;
});
