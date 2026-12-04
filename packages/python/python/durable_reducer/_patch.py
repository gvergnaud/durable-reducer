"""The change between two JSON states, as the server's ``state_patch`` operations.

A hosted owner commits after every step of a long-lived entity (an agent session's history grows by
a few entries per step): sending the change instead of the whole state keeps a commit's bytes and the
server's writes proportional to what changed, not to the state's size.
"""

from __future__ import annotations

from typing import Any, Callable, Dict, List

Patch = List[Dict[str, Any]]


def state_patch(old: Any, new: Any) -> Patch:
    """The operations that turn ``old`` into ``new``; empty when they are equal."""
    ops: Patch = []
    _diff(old, new, [], ops)
    return ops


def _same(a: Any, b: Any) -> bool:
    # JSON types, not Python equality: True == 1 and 1 == 1.0 in Python, not in JSON, inside lists and
    # dicts too. Python's == first (in C), then the types of what it found equal: ~1 ms on a 650 KB state.
    return type(a) is type(b) and a == b and (not isinstance(a, (dict, list)) or _same_types(a, b))


def _same_types(a: Any, b: Any) -> bool:
    """Two values Python finds equal hold the same JSON types everywhere."""
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return all(_same_types(value, b[key]) for key, value in a.items())
    if isinstance(a, list):
        return all(_same_types(x, y) for x, y in zip(a, b))
    return True


def _diff(old: Any, new: Any, path: List[Any], ops: Patch) -> None:
    if type(old) is not type(new):
        ops.append({"op": "set", "path": list(path), "value": new})
    elif isinstance(new, dict):
        for key in old.keys() - new.keys():
            ops.append({"op": "remove", "path": [*path, key]})
        for key, value in new.items():
            if key not in old:
                ops.append({"op": "set", "path": [*path, key], "value": value})
            elif not _same(old[key], value):
                _diff(old[key], value, [*path, key], ops)
    elif isinstance(new, list):
        _list_change(old, new, path, ops)
    elif isinstance(new, str) and len(new) >= SPLICE_MIN_CHARS:
        if old != new:
            ops.append(_string_change(old, new, path))
    elif not _same(old, new):
        ops.append({"op": "set", "path": list(path), "value": new})


def _list_change(old: List[Any], new: List[Any], path: List[Any], ops: Patch) -> None:
    """Item by item: the items both lists start and end with stay; between them, the items at the same place
    change in place (a growing item sends its own change), then the extra ones are inserted or removed there.
    A pending list that drops its first item, or a history that gains one in the middle, sends that item alone."""
    old_size, new_size = len(old), len(new)
    limit = min(old_size, new_size)
    prefix = 0
    while prefix < limit and _same(old[prefix], new[prefix]):
        prefix += 1
    suffix = 0
    while suffix < limit - prefix and _same(old[old_size - 1 - suffix], new[new_size - 1 - suffix]):
        suffix += 1
    old_middle = old_size - prefix - suffix
    new_middle = new_size - prefix - suffix
    paired = min(old_middle, new_middle)
    for index in range(prefix, prefix + paired):
        _diff(old[index], new[index], [*path, index], ops)
    at = prefix + paired
    if new_middle > paired:
        added = new[at : at + new_middle - paired]
        if at == old_size:
            ops.append({"op": "append", "path": list(path), "values": added})
        else:
            ops.append(
                {
                    "op": "splice",
                    "path": list(path),
                    "at": at,
                    "delete": 0,
                    "insert": added,
                }
            )
    elif old_middle > paired:
        ops.append(
            {
                "op": "splice",
                "path": list(path),
                "at": at,
                "delete": old_middle - paired,
                "insert": [],
            }
        )


# A string this long that changes sends only its changed part: a serialized checkpoint or a growing text
# changes in one place, and sending all of it on every commit makes what the server stores grow with the
# string's size times the commits, not with the change.
SPLICE_MIN_CHARS = 1024


def _common(same: Callable[[int], bool], limit: int) -> int:
    """The largest ``size <= limit`` with ``same(size)``, ``same`` holding up to it and not after: a binary
    search over slice comparisons, which run in C, not a loop over characters in Python."""
    low, high = 0, limit
    while low < high:
        middle = (low + high + 1) // 2
        if same(middle):
            low = middle
        else:
            high = middle - 1
    return low


def _string_change(old: str, new: str, path: List[Any]) -> Dict[str, Any]:
    """A ``splice`` of the part between the common prefix and suffix, or a ``set`` when most of it changed."""
    limit = min(len(old), len(new))
    prefix = _common(lambda size: old[:size] == new[:size], limit)
    suffix = _common(lambda size: old[len(old) - size :] == new[len(new) - size :], limit - prefix)
    insert = new[prefix : len(new) - suffix]
    if len(insert) * 2 > len(new):
        return {"op": "set", "path": list(path), "value": new}
    return {
        "op": "splice",
        "path": list(path),
        "at": prefix,
        "delete": len(old) - prefix - suffix,
        "insert": insert,
    }
