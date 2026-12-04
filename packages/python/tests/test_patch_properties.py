"""Properties of the state patch: for any two JSON states, the patch Python computes turns the old one into the
new one, in Python and on the server (the Rust ``StatePatch::apply``, through the ``apply_patches`` example).

``PATCH_CASES`` sets the number of cases (default 10 000).
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any, Callable, List, Tuple

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from durable_reducer import _patch
from durable_reducer._patch import SPLICE_MIN_CHARS, state_patch

from .test_patch import apply

CASES = int(os.environ.get("PATCH_CASES", "10000"))
ROOT = Path(__file__).resolve().parents[3]

# Short text, and long text (spliced when it changes) with characters of 1 to 4 UTF-8 bytes.
ALPHABET = st.sampled_from(list("ab é€😀\n\"\\"))
short_text = st.text(ALPHABET, max_size=8)
long_text = st.builds(lambda part, times: (part * times)[: SPLICE_MIN_CHARS * 2], st.text(ALPHABET, min_size=1, max_size=40), st.integers(30, 3000))
scalars = st.one_of(st.none(), st.booleans(), st.integers(-3, 3), short_text, long_text)
keys = st.sampled_from(["a", "b", "c", "history", "é"])
values = st.recursive(
    scalars,
    lambda inner: st.one_of(st.lists(inner, max_size=6), st.dictionaries(keys, inner, max_size=4)),
    max_leaves=12,
)


@st.composite
def changed(draw: st.DrawFn, value: Any) -> Any:
    """A state near ``value``, as a session's next one is: a few items or characters changed, added or removed."""
    choice = draw(st.integers(0, 9))
    if choice == 0:
        return draw(values)
    if isinstance(value, dict) and value:
        out = dict(value)
        key = draw(st.sampled_from(sorted(out)))
        action = draw(st.integers(0, 2))
        if action == 0:
            del out[key]
        elif action == 1:
            out[key] = draw(changed(out[key]))
        else:
            out[draw(keys)] = draw(values)
        return out
    if isinstance(value, list):
        out = list(value)
        at = draw(st.integers(0, len(out)))
        action = draw(st.integers(0, 3))
        if action == 0:
            out[at:at] = draw(st.lists(values, min_size=1, max_size=3))
        elif action == 1 and out:
            del out[min(at, len(out) - 1) : at + draw(st.integers(1, 3))]
        elif action == 2 and out:
            index = min(at, len(out) - 1)
            out[index] = draw(changed(out[index]))
        else:
            out.extend(draw(st.lists(values, max_size=2)))
        return out
    if isinstance(value, str) and value:
        at = draw(st.integers(0, len(value)))
        delete = draw(st.integers(0, 50))
        return value[:at] + draw(st.text(ALPHABET, max_size=60)) + value[at + delete :]
    return draw(values)


@st.composite
def pairs(draw: st.DrawFn) -> Tuple[Any, Any]:
    old = draw(values)
    return old, draw(changed(old))


def _json(value: Any) -> str:
    # JSON equality, not Python's: False == 0 and 1 == 1.0 in Python, not in JSON.
    return json.dumps(value, sort_keys=True)


def _rust_apply(cases: List[Tuple[Any, list]]) -> List[dict]:
    lines = "".join(json.dumps({"state": old, "ops": ops}) + "\n" for old, ops in cases)
    done = subprocess.run(
        ["cargo", "run", "--quiet", "--release", "-p", "durable-engine", "--example", "apply_patches"],
        input=lines,
        capture_output=True,
        text=True,
        cwd=ROOT,
        check=True,
    )
    return [json.loads(line) for line in done.stdout.splitlines()]


def _check(diff: Callable[[Any, Any], list], cases: int) -> None:
    """Every patch turns old into new in Python, then on the server. Raises on the first that does not."""
    seen: List[Tuple[Any, Any, list]] = []

    @settings(max_examples=cases, deadline=None, database=None, suppress_health_check=list(HealthCheck))
    @given(pairs())
    def one(pair: Tuple[Any, Any]) -> None:
        old, new = pair
        ops = diff(old, new)
        assert _json(apply(old, ops)) == _json(new), (old, new, ops)
        if _json(old) == _json(new):
            assert ops == []
        seen.append((old, new, ops))

    one()
    answers = _rust_apply([(old, ops) for old, _, ops in seen])
    assert len(answers) == len(seen)
    for (old, new, ops), answer in zip(seen, answers):
        assert _json(answer) == _json({"state": new}), (old, new, ops, answer)


@pytest.mark.skipif(not (ROOT / "Cargo.toml").exists(), reason="needs the Rust workspace")
def test_any_patch_turns_old_into_new_in_python_and_on_the_server() -> None:
    _check(state_patch, CASES)


@pytest.mark.skipif(not (ROOT / "Cargo.toml").exists(), reason="needs the Rust workspace")
def test_the_property_catches_a_splice_one_character_off(monkeypatch: pytest.MonkeyPatch) -> None:
    # The seeded bug: the common prefix of a long string is one character shorter than it is, and the splice
    # starts there but deletes as if it started one later.
    real = _patch._string_change

    def off_by_one(old: str, new: str, path: List[Any]) -> dict:
        op = real(old, new, path)
        if op["op"] == "splice" and op["at"] > 0:
            op = {**op, "at": op["at"] - 1}
        return op

    monkeypatch.setattr(_patch, "_string_change", off_by_one)
    with pytest.raises(AssertionError):
        _check(state_patch, 2_000)
