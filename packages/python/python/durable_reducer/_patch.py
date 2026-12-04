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
    # JSON types, not Python equality: True == 1 and 1 == 1.0 in Python, not in JSON.
    return type(a) is type(b) and a == b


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
        if len(new) < len(old):
            ops.append({"op": "set", "path": list(path), "value": new})
            return
        for index, (before, after) in enumerate(zip(old, new)):
            if not _same(before, after):
                _diff(before, after, [*path, index], ops)
        if len(new) > len(old):
            ops.append({"op": "append", "path": list(path), "values": new[len(old) :]})
    elif isinstance(new, str) and len(new) >= SPLICE_MIN_CHARS:
        if old != new:
            ops.append(_string_change(old, new, path))
    elif not _same(old, new):
        ops.append({"op": "set", "path": list(path), "value": new})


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
    return {"op": "splice", "path": list(path), "at": prefix, "delete": len(old) - prefix - suffix, "insert": insert}
