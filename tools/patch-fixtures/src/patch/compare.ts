import {
  deepClone,
  escapePathComponent,
  type Operation,
} from "fast-json-patch";

type Indexable = Record<string, unknown>;

/**
 * Returns the same operations as `fast-json-patch`'s `compare` (3.1.1), in the
 * same order and with the same values.
 *
 * `compare` builds key and path strings for every array element before it
 * checks whether the element changed. Structurally shared updates keep
 * unchanged elements by reference, so with `compare` a diff after one append
 * costs O(array length) allocations. This port of its `_generate` first skips
 * array elements that hold the same value in both arrays, and otherwise follows
 * `_generate` step by step. Names match `_generate` to ease side-by-side review.
 */
export function compare(oldValue: unknown, newValue: unknown): Operation[] {
  const patches: Operation[] = [];
  generate(oldValue, newValue, patches, "");
  return patches;
}

function generate(
  mirror: unknown,
  value: unknown,
  patches: Operation[],
  path: string,
): void {
  if (value === mirror) return;

  let obj = value;
  if (typeof (obj as { toJSON?: unknown }).toJSON === "function") {
    obj = (obj as { toJSON: () => unknown }).toJSON();
  }

  if (Array.isArray(mirror) && Array.isArray(obj)) {
    generateArray(mirror, obj, patches, path);
    return;
  }

  const oldObject = mirror as Indexable;
  const newObject = obj as Indexable;
  const newKeys = objectKeys(newObject);
  const oldKeys = objectKeys(oldObject);
  let deleted = false;

  // Old keys from last to first, as in `_generate`. `oldKeys` is our own array.
  for (const key of oldKeys.reverse()) {
    const oldVal = oldObject[key];
    if (
      Object.hasOwn(newObject, key) &&
      !(
        newObject[key] === undefined &&
        oldVal !== undefined &&
        !Array.isArray(newObject)
      )
    ) {
      const newVal = newObject[key];
      if (areComparable(oldVal, newVal)) {
        generate(
          oldVal,
          newVal,
          patches,
          `${path}/${escapePathComponent(key)}`,
        );
      } else if (oldVal !== newVal) {
        patches.push({
          op: "replace",
          path: `${path}/${escapePathComponent(key)}`,
          value: deepClone(newVal),
        });
      }
    } else if (Array.isArray(oldObject) === Array.isArray(newObject)) {
      patches.push({
        op: "remove",
        path: `${path}/${escapePathComponent(key)}`,
      });
      deleted = true;
    } else {
      patches.push({ op: "replace", path, value: newObject });
    }
  }

  if (!deleted && newKeys.length === oldKeys.length) return;

  for (const key of newKeys) {
    if (!Object.hasOwn(oldObject, key) && newObject[key] !== undefined) {
      patches.push({
        op: "add",
        path: `${path}/${escapePathComponent(key)}`,
        value: deepClone(newObject[key]),
      });
    }
  }
}

/**
 * `_generate` for two arrays, with index keys inlined: `escapePathComponent`
 * leaves digits unchanged, and `hasOwnProperty` accepts numeric indices.
 */
function generateArray(
  mirror: unknown[],
  obj: unknown[],
  patches: Operation[],
  path: string,
): void {
  let deleted = false;
  let mirrorHasHoles = false;

  for (let t = mirror.length - 1; t >= 0; t--) {
    const oldVal = mirror[t];
    const newVal = obj[t];
    // `_generate` emits nothing for an element holding the same value in both
    // arrays. Holes read as `undefined`, so they take the full path below.
    if (oldVal === newVal && oldVal !== undefined) continue;

    if (oldVal === undefined && !Object.hasOwn(mirror, t)) {
      mirrorHasHoles = true;
    }
    if (!Object.hasOwn(obj, t)) {
      patches.push({ op: "remove", path: `${path}/${t}` });
      deleted = true;
    } else if (areComparable(oldVal, newVal)) {
      generate(oldVal, newVal, patches, `${path}/${t}`);
    } else if (oldVal !== newVal) {
      patches.push({
        op: "replace",
        path: `${path}/${t}`,
        value: deepClone(newVal),
      });
    }
  }

  if (!deleted && obj.length === mirror.length) return;

  // `_generate` only adds indices that `mirror` does not own. Without holes,
  // those start at `mirror.length`.
  for (let t = mirrorHasHoles ? 0 : mirror.length; t < obj.length; t++) {
    const newVal = obj[t];
    if (!Object.hasOwn(mirror, t) && newVal !== undefined) {
      patches.push({
        op: "add",
        path: `${path}/${t}`,
        value: deepClone(newVal),
      });
    }
  }
}

function areComparable(oldVal: unknown, newVal: unknown): boolean {
  return (
    typeof oldVal === "object" &&
    oldVal !== null &&
    typeof newVal === "object" &&
    newVal !== null &&
    Array.isArray(oldVal) === Array.isArray(newVal)
  );
}

function objectKeys(value: Indexable): string[] {
  return Array.isArray(value)
    ? Array.from(value, (_, index) => String(index))
    : Object.keys(value);
}
