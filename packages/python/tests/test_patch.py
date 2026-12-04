"""The change a hosted owner sends for its state."""

import json

from durable_reducer._patch import SPLICE_MIN_CHARS, state_patch


def apply(state, ops):
    """The server's application of the operations, in Python, for the tests."""
    state = json.loads(json.dumps(state))
    for op in ops:
        if not op["path"]:
            # An empty path: the whole state, held in a box so the same code changes it.
            box = {"root": state}
            state = apply(box, [{**op, "path": ["root"]}])["root"]
            continue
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
            value = at[last]
            assert op["at"] + op["delete"] <= len(value)
            at[last] = value[: op["at"]] + op["insert"] + value[op["at"] + op["delete"] :]
    return state


def test_a_list_that_drops_its_first_item_sends_only_the_removal():
    old = {"pending": [{"id": n, "body": "x" * 500} for n in range(4)]}
    new = {"pending": old["pending"][1:]}

    ops = state_patch(old, new)

    assert ops == [{"op": "splice", "path": ["pending"], "at": 0, "delete": 1, "insert": []}]
    assert apply(old, ops) == new


def test_an_item_inserted_in_the_middle_travels_alone():
    old = {"history": ["a" * 300, "b" * 300, "c" * 300]}
    new = {"history": ["a" * 300, "new", "b" * 300, "c" * 300]}

    ops = state_patch(old, new)

    assert ops == [{"op": "splice", "path": ["history"], "at": 1, "delete": 0, "insert": ["new"]}]
    assert apply(old, ops) == new


def test_items_changed_in_place_send_their_own_change_then_the_extra_ones():
    old = {"items": [{"n": 1, "text": "y" * 400}, "gone", "kept"]}
    new = {"items": [{"n": 2, "text": "y" * 400}, "kept"]}

    ops = state_patch(old, new)

    assert ops == [
        {"op": "set", "path": ["items", 0, "n"], "value": 2},
        {"op": "splice", "path": ["items"], "at": 1, "delete": 1, "insert": []},
    ]
    assert apply(old, ops) == new
    grown = {"items": [*new["items"], "tail"]}
    assert state_patch(new, grown) == [{"op": "append", "path": ["items"], "values": ["tail"]}]


def test_any_list_change_applies():
    import random

    rng = random.Random(7)
    for _ in range(300):
        old = [rng.randrange(5) for _ in range(rng.randrange(8))]
        new = [rng.randrange(5) for _ in range(rng.randrange(8))]
        assert apply({"l": old}, state_patch({"l": old}, {"l": new})) == {"l": new}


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
