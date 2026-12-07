// Applies the patches of a fixtures file (TS-made, or Rust-made by
// `cargo run -p durable-patch --example diff_fixtures`) with the dashboard's patch.ts, and
// checks it reaches the state the fixtures say. Exits 1 on a mismatch.
import { readFileSync } from "node:fs";
import { isDeepStrictEqual } from "node:util";

import { apply, type Patch } from "./patch/patch";

type Case = { name: string; old: unknown; patch: Patch[]; applied: unknown };
const file = process.argv[2];
if (!file) throw new Error("usage: check <fixtures.json>");
const fixtures = JSON.parse(readFileSync(file, "utf8")) as { diff: Case[]; apply: Case[] };

let wrong = 0;
const cases = [...fixtures.diff, ...fixtures.apply];
for (const c of cases) {
  const state = apply(structuredClone(c.old) as object, c.patch);
  if (!isDeepStrictEqual(state, c.applied)) {
    wrong += 1;
    console.error(`${c.name}: got ${JSON.stringify(state)}, want ${JSON.stringify(c.applied)}`);
  }
}
console.log(`patch.ts applied ${cases.length - wrong}/${cases.length} cases`);
process.exit(wrong ? 1 : 0);
