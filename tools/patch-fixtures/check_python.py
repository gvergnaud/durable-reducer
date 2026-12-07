"""Applies the patches of a fixtures file with the dashboard's two Python appliers, and
checks they reach the state patch.ts reaches.

- `rendered_session_v1.apply_patch` (agents_sdk, the reader of the Session stream);
- `state_reducer._apply_json_patch` (harness: `jsonpatch` plus its own append).

Run it with the venv of each project, from the dashboard's `agents/`:
    agents_sdk/.venv/bin/python <this> sdk <fixtures.json>
    harness/.venv/bin/python <this> harness <fixtures.json>

Both appliers differ from patch.ts on purpose in a few places (no root replace, no
move/copy/test in the SDK; an append to a missing string raises in the harness): the
script counts those apart, by the reason, and fails only on any other mismatch.
"""

import copy
import json
import sys
from collections import Counter


def sdk_applier():
    from mistralai.vibe_agents.sessions_client.rendered_session_v1 import apply_patch

    def apply(document, patch):
        current = copy.deepcopy(document)
        for op in patch:
            if not apply_patch(current, op):
                raise ValueError(f"apply_patch refused {op['op']} {op['path']}")
        return current

    return apply


def harness_applier():
    from mistralai.vibe.harness.app_server.session.models.events import JsonPatchOperationAdapter
    from mistralai.vibe.harness.app_server.session.state_reducer import _apply_json_patch

    def apply(document, patch):
        ops = [JsonPatchOperationAdapter.validate_python(op) for op in patch]
        return _apply_json_patch(document, ops)

    return apply


def known_difference(case) -> str | None:
    """Why a Python applier may not reach patch.ts's state on this case, if it is a known one."""
    ops = case["patch"]
    if not isinstance(case["old"], dict | list):
        return "root literal"
    if any(op["path"] in ("", "/") for op in ops):
        return "root path"
    if any(op["op"] in ("move", "copy", "test") for op in ops):
        return "move/copy/test"
    if case["applied"] == case["old"] or any(op["op"] == "append" for op in ops):
        return "append skipped or root-relative"
    return None


def main() -> int:
    kind, path = sys.argv[1], sys.argv[2]
    apply = {"sdk": sdk_applier, "harness": harness_applier}[kind]()
    fixtures = json.load(open(path))
    cases = fixtures["diff"] + fixtures["apply"]
    ok, known, wrong = 0, Counter(), []
    for case in cases:
        try:
            state = apply(case["old"], case["patch"])
        except Exception as error:  # noqa: BLE001 - a refusal is a mismatch like any other
            state = error
        if state == case["applied"]:
            ok += 1
            continue
        reason = known_difference(case)
        if reason:
            known[reason] += 1
        else:
            wrong.append(f"{case['name']}: {state!r} != {case['applied']!r}")
    print(f"{kind}: {ok}/{len(cases)} same as patch.ts; known differences {dict(known)}; other {len(wrong)}")
    for line in wrong[:20]:
        print("  " + line[:400])
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
