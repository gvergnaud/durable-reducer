"""The change between two JSON states, as the server's ``state_patch`` operations.

A hosted owner commits after every step of a long-lived entity (an agent session's history grows by
a few entries per step): sending the change instead of the whole state keeps a commit's bytes and the
server's writes proportional to what changed, not to the state's size.
"""

from __future__ import annotations

from typing import Any, Dict, List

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
    elif not _same(old, new):
        ops.append({"op": "set", "path": list(path), "value": new})
