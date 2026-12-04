"""The change a hosted owner sends for its state."""

import json

from durable_reducer._patch import SPLICE_MIN_CHARS, state_patch


def apply(state, ops):
    """The server's application of the operations, in Python, for the tests."""
    state = json.loads(json.dumps(state))
    for op in ops:
        *parent, last = op["path"]
        at = state
        for key in parent:
            at = at[key]
        if op["op"] == "set":
            at[last] = op["value"]
        elif op["op"] == "append":
            at[last].extend(op["values"])
        elif op["op"] == "remove":
            del at[last]
        elif op["op"] == "splice":
            text = at[last]
            at[last] = text[: op["at"]] + op["insert"] + text[op["at"] + op["delete"] :]
    return state


def test_a_long_string_changed_in_one_place_sends_only_that_place():
    messages = ["é" * 600, "b" * 600]
    old = {"checkpoint": json.dumps({"messages": messages}, ensure_ascii=False)}
    new = {"checkpoint": json.dumps({"messages": [*messages, "ü" * 50]}, ensure_ascii=False)}

    ops = state_patch(old, new)

    assert [op["op"] for op in ops] == ["splice"]
    assert len(ops[0]["insert"]) < 60
    assert apply(old, ops) == new


def test_a_long_string_changed_everywhere_is_set_whole():
    old = {"text": "a" * SPLICE_MIN_CHARS}
    new = {"text": "b" * SPLICE_MIN_CHARS}

    assert state_patch(old, new) == [{"op": "set", "path": ["text"], "value": new["text"]}]


def test_a_short_string_is_set_whole():
    assert state_patch({"turn": "a"}, {"turn": "b"}) == [{"op": "set", "path": ["turn"], "value": "b"}]


def test_an_unchanged_long_string_sends_nothing():
    state = {"checkpoint": "x" * (2 * SPLICE_MIN_CHARS)}

    assert state_patch(state, dict(state)) == []
