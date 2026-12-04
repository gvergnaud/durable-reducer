"""Properties of a hosted owner's commit queue (``HostedContext.commit_nowait``), over random interleavings of
commits, server latencies and failures (``QUEUE_CASES``, default 10 000):

- the changes reach the server in call order, each once;
- a commit with an end, an ``active`` flag or timers leaves alone; others group;
- a commit's future resolves with its group's version once that group landed, and fails when it failed;
- when a group fails, every commit queued behind it fails too: nothing lands over the hole.
"""

from __future__ import annotations

import asyncio
import os
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from durable_reducer import HostedContext

CASES = int(os.environ.get("QUEUE_CASES", "10000"))

# A script: commits (alone or not), each followed by a number of loop turns before the next call.
script = st.lists(st.tuples(st.booleans(), st.integers(0, 3)), min_size=1, max_size=12)
# The server: per group sent, its latency in loop turns and whether it fails.
server = st.lists(st.tuples(st.integers(0, 4), st.integers(0, 9).map(lambda roll: roll == 0)), min_size=12, max_size=12)


class Failed(Exception):
    pass


def _context() -> HostedContext:
    act = {"entity": {"type": "t", "id": "1"}, "token": 1, "version": 0, "through_seq": 0, "items": []}
    return HostedContext(host=None, act=act, state=None, schema=None)  # type: ignore[arg-type]


async def _play(commits: List[Tuple[bool, int]], replies: List[Tuple[int, bool]]) -> None:
    ctx = _context()
    sent: List[List[int]] = []  # each group sent, as the ids of its changes
    outcome: Dict[int, Optional[int]] = {}  # group index -> version, or None when it failed
    stranded: List[int] = []  # ids queued behind a failed group
    version = 0

    async def send(changes: Sequence[Mapping[str, Any]]) -> int:
        nonlocal version
        group = len(sent)
        sent.append([change["events"][0] for change in changes])
        turns, fails = replies[group % len(replies)]
        for _ in range(turns):
            await asyncio.sleep(0)
        if fails:
            outcome[group] = None
            stranded.extend(change["events"][0] for change, _ in ctx._pending)
            raise Failed(group)
        version += 1
        outcome[group] = version
        return version

    ctx._send = send  # type: ignore[method-assign]
    futures: List[asyncio.Future[int]] = []
    for index, (alone, turns) in enumerate(commits):
        futures.append(ctx.commit_nowait(events=[index], active=True if alone else None))
        for _ in range(turns):
            await asyncio.sleep(0)
    await asyncio.gather(*futures, return_exceptions=True)

    order = [index for group in sent for index in group]
    assert order == sorted(order) and len(set(order)) == len(order), f"in call order, each once: {sent}"
    group_of = {index: g for g, group in enumerate(sent) for index in group}
    for g, group in enumerate(sent):
        if len(group) > 1:
            assert not any(commits[i][0] for i in group), f"a commit that leaves alone was grouped: {sent}"
    for index, future in enumerate(futures):
        if index in stranded:
            assert future.exception() is not None, f"{index} queued behind a failed group landed: {sent}"
            assert index not in group_of, f"{index} queued behind a failed group was sent: {sent}"
            continue
        assert index in group_of, f"{index} never sent: {sent}"
        landed = outcome[group_of[index]]
        if landed is None:
            assert isinstance(future.exception(), Failed)
        else:
            assert future.result() == landed


def _check(cases: int) -> None:
    @settings(max_examples=cases, deadline=None, database=None, suppress_health_check=list(HealthCheck))
    @given(script, server)
    def one(commits: List[Tuple[bool, int]], replies: List[Tuple[int, bool]]) -> None:
        asyncio.run(_play(commits, replies))

    one()


def test_commits_land_in_call_order_and_never_over_a_failed_one() -> None:
    _check(CASES)


def test_the_property_catches_commits_that_land_over_a_failed_one(monkeypatch: pytest.MonkeyPatch) -> None:
    # The seeded bug: a failed group no longer fails what was queued behind it.
    monkeypatch.setattr(HostedContext, "_fail_pending", lambda self, failure: None)
    # Hypothesis may find several distinct failures and raise them together.
    with pytest.raises((AssertionError, ExceptionGroup)):
        _check(2_000)


def test_the_property_catches_a_commit_that_should_leave_alone_grouped(monkeypatch: pytest.MonkeyPatch) -> None:
    # The seeded bug: every pending commit leaves in one group.
    def take_all(self: HostedContext) -> list:
        group, self._pending = self._pending, []
        return group

    monkeypatch.setattr(HostedContext, "_take_group", take_all)
    # Hypothesis may find several distinct failures and raise them together.
    with pytest.raises((AssertionError, ExceptionGroup)):
        _check(2_000)
