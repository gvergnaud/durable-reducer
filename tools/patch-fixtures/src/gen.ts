// Cross-language fixtures for the patch.ts format: for each case, the patch TS's `diff` makes and the state TS's
// `apply` gives. Rust and Python must make the same patch and reach the same state.
import { apply, diff, type Patch } from "./patch/patch";

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };

function mulberry32(seed: number): () => number {
  let state = seed;
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const message = (text: string): Json => ({
  type: "message",
  generationStatus: "generating",
  annotations: { actionId: text },
  payload: { content: [{ type: "text", text }] },
});

// Hand cases, from patch.test.ts and compare.test.ts, plus the keys JSON Pointer escapes.
const hand: [string, Json, Json][] = [
  ["simple object mutation", { a: 1, b: "x" }, { a: 2, b: "x" }],
  ["string append", { text: "Hello" }, { text: "Hello, world" }],
  ["nested mutation", { a: { b: { c: 1, d: [1, 2] } } }, { a: { b: { c: 2, d: [1, 2, 3] } } }],
  ["array push", { items: [1, 2] }, { items: [1, 2, 3, 4] }],
  ["array pop", { items: [1, 2, 3] }, { items: [1] }],
  ["array middle change", { items: [1, 2, 3] }, { items: [1, 9, 3] }],
  ["not a prefix", { text: "Hello" }, { text: "Bye" }],
  ["empty string to string", { text: "" }, { text: "abc" }],
  ["number to string", { v: 1 }, { v: "1" }],
  ["string to number", { v: "1" }, { v: 1 }],
  ["object to array", { v: { a: 1 } }, { v: [1] }],
  ["array to object", { v: [1] }, { v: { a: 1 } }],
  ["null to object", { v: null }, { v: { a: 1 } }],
  ["key removed", { a: 1, b: 2, c: 3 }, { a: 1, c: 3 }],
  ["key added", { a: 1 }, { a: 1, b: { c: [1] } }],
  ["keys reordered and changed", { a: 1, b: 2 }, { b: 3, a: 1, c: 4 }],
  ["escaped keys", { "a/b": "x", "m~n": "y", "": "z" }, { "a/b": "xx", "m~n": "y!", "": "z", "c/~d": 1 }],
  ["unicode append", { t: "héllo 👋" }, { t: "héllo 👋 wörld 🌍" }],
  ["nested append in array", { m: [{ t: "a" }, { t: "b" }] }, { m: [{ t: "a" }, { t: "bc" }] }],
  ["message stream", { history: [message("Hel")] }, { history: [message("Hello"), message("Wor")] }],
  ["root literal", 1, 2],
  ["root string append", "abc", "abcdef"],
  ["root array", [1, 2], [1, 2, 3]],
  ["floats", { f: 1.5, g: 2 }, { f: 1.25, g: 2 }],
  ["big ints", { n: 9007199254740991 }, { n: 9007199254740990 }],
  ["deep remove", { a: { b: { c: { d: 1, e: 2 } } } }, { a: { b: { c: { e: 2 } } } }],
  ["array of arrays", { a: [[1], [2, 3]] }, { a: [[1, 0], [2]] }],
  ["empty to full", {}, { a: [], b: {}, c: "", d: null, e: false }],
  ["full to empty", { a: [1], b: { c: 1 } }, {}],
];

// Random trees and edits, as a Session state grows: appended items, growing text, changed and removed keys.
function randomValue(rand: () => number, depth: number): Json {
  const r = rand();
  if (depth > 3 || r < 0.3) {
    const k = rand();
    if (k < 0.2) return null;
    if (k < 0.35) return rand() < 0.5;
    if (k < 0.55) return Math.floor(rand() * 1000) - 500;
    return randomText(rand);
  }
  if (r < 0.6) {
    return Array.from({ length: Math.floor(rand() * 4) }, () => randomValue(rand, depth + 1));
  }
  const o: { [key: string]: Json } = {};
  for (let i = Math.floor(rand() * 4); i > 0; i--) o[randomKey(rand)] = randomValue(rand, depth + 1);
  return o;
}

function randomText(rand: () => number): string {
  const alphabet = ["a", "b", "é", "👋", " ", "/", "~", "\n", '"'];
  return Array.from({ length: Math.floor(rand() * 6) }, () => alphabet[Math.floor(rand() * alphabet.length)]).join("");
}

function randomKey(rand: () => number): string {
  const keys = ["a", "b", "c", "type", "text", "a/b", "m~n", "", "0", "10"];
  return keys[Math.floor(rand() * keys.length)]!;
}

function edit(rand: () => number, value: Json, depth: number): Json {
  if (rand() < 0.2 || depth > 4) {
    if (typeof value === "string" && rand() < 0.6) return value + randomText(rand) + "x";
    return randomValue(rand, depth);
  }
  if (Array.isArray(value)) {
    const out = value.map((v) => (rand() < 0.3 ? edit(rand, v, depth + 1) : v));
    const r = rand();
    if (r < 0.4) out.push(randomValue(rand, depth + 1));
    else if (r < 0.55 && out.length) out.pop();
    return out;
  }
  if (value !== null && typeof value === "object") {
    const out: { [key: string]: Json } = {};
    for (const [k, v] of Object.entries(value)) {
      const r = rand();
      if (r < 0.1) continue;
      out[k] = r < 0.4 ? edit(rand, v, depth + 1) : v;
    }
    if (rand() < 0.3) out[randomKey(rand)] = randomValue(rand, depth + 1);
    return out;
  }
  return edit(rand, randomValue(rand, depth), depth + 1);
}

const fixtures: { name: string; old: Json; new: Json; patch: Patch[]; applied: Json }[] = [];
for (const [name, before, after] of hand) {
  const patch = diff(before as object, after as object) as Patch[];
  fixtures.push({ name, old: before, new: after, patch, applied: apply(structuredClone(before) as object, patch) as Json });
}
const rand = mulberry32(42);
for (let i = 0; i < 600; i++) {
  const before = { s: randomValue(rand, 0), t: randomText(rand) } as Json;
  const after = edit(rand, before, 0);
  const patch = diff(before as object, after as object) as Patch[];
  fixtures.push({ name: `random ${i}`, old: before, new: after, patch, applied: apply(structuredClone(before) as object, patch) as Json });
}

// Apply-only cases: the ops `diff` never makes, and appends `apply` skips.
const applyOnly: { name: string; old: Json; patch: Patch[] }[] = [
  { name: "copy move test", old: { a: { x: 1 }, b: [1, 2] }, patch: [
    { op: "test", path: "/a/x", value: 1 },
    { op: "copy", from: "/a", path: "/c" },
    { op: "move", from: "/b/0", path: "/b/-" },
  ] as Patch[] },
  { name: "append to a missing path is skipped", old: { a: "x" }, patch: [
    { op: "append", path: "/missing", value: "y" },
    { op: "append", path: "/a", value: "y" },
  ] as Patch[] },
  { name: "append to a number is skipped", old: { a: 1, b: "s" }, patch: [
    { op: "append", path: "/a", value: "y" },
    { op: "replace", path: "/b", value: "t" },
  ] as Patch[] },
  { name: "add into an array", old: { a: [1, 3] }, patch: [
    { op: "add", path: "/a/1", value: 2 },
    { op: "add", path: "/a/-", value: 4 },
  ] as Patch[] },
  { name: "root replace", old: { a: 1 }, patch: [{ op: "replace", path: "/", value: { b: 2 } }] as Patch[] },
  { name: "escaped append", old: { "a/b": { "m~n": "x" } }, patch: [{ op: "append", path: "/a~1b/m~0n", value: "y" }] as Patch[] },
];
const applied = applyOnly.map((c) => ({ ...c, applied: apply(structuredClone(c.old) as object, c.patch) as Json }));

process.stdout.write(JSON.stringify({ diff: fixtures, apply: applied }));
