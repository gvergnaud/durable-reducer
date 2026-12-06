"""Hosted entities from Python: one owner per entity, its own commits, its
inbox as a stream, its event log, and a new owner after a loss (in-process
cancel without release, and kill -9 of a host process)."""

import asyncio
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from typing import Any, Dict, List

import pytest

from durable_reducer import Client, DevServer, Host, HostedContext, LeaseLost


async def counter(ctx: HostedContext) -> None:
    """Counts its messages; answers `get` updates with the count; ends on `end`."""
    state: Dict[str, Any] = ctx.state or {"count": 0, "owners": 0}
    state = {**state, "owners": state["owners"] + 1}
    await ctx.commit(state=state, events=[{"owner": state["owners"]}])
    async for item in ctx.items():
        if item.type == "add":
            state = {**state, "count": state["count"] + item.payload["n"]}
            await ctx.commit(state=state, consume=item.seq, events=[{"count": state["count"]}], active=True)
        elif item.type == "get":
            assert item.update_id is not None
            await ctx.commit(consume=item.seq, update_results={item.update_id: state["count"]})
        elif item.type == "end":
            await ctx.commit(consume=item.seq, end="completed", output={"count": state["count"]})
            return


def run(coro: Any) -> Any:
    return asyncio.run(coro)


def wait_for(pred: Any, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return
        time.sleep(0.05)
    raise AssertionError("condition not met in time")


def test_owner_streams_inbox_commits_and_answers(server: DevServer, client: Client) -> None:
    async def main() -> None:
        host = Host(server.url, types=["counter"], run_entity=counter, renew_wait_ms=300, poll_wait_ms=200)
        task = asyncio.create_task(host.run())
        h = client.entity("counter", "c1")
        await asyncio.to_thread(h.send, "add", {"n": 2})
        await asyncio.to_thread(h.send, "add", {"n": 3})
        assert await asyncio.to_thread(h.update, "get", None) == 5
        page = await asyncio.to_thread(h.read_events, 0, wait_ms=1000)
        assert [e["data"] for e in page["events"]] == [{"owner": 1}, {"count": 2}, {"count": 5}]
        await asyncio.to_thread(h.send, "end", None)
        for _ in range(100):
            status = await asyncio.to_thread(h.status)
            if status and status.get("ended"):
                break
            await asyncio.sleep(0.05)
        assert status is not None and status["ended"]["status"] == "completed"
        assert status["ended"]["output"] == {"count": 5}
        await host.stop()
        task.cancel()

    run(main())


def test_a_lost_owner_is_replaced_from_the_last_commit(server: DevServer, client: Client) -> None:
    """The first host vanishes without releasing (as a crash would): after the
    lease TTL (2 s here) a second host owns the entity, from the last commit."""

    async def main() -> None:
        first = Host(server.url, types=["counter"], run_entity=counter, renew_wait_ms=300, poll_wait_ms=200)
        t1 = asyncio.create_task(first.run())
        h = client.entity("counter", "c2")
        await asyncio.to_thread(h.send, "add", {"n": 7})
        assert await asyncio.to_thread(h.update, "get", None) == 7
        await first.stop(release=False)
        t1.cancel()
        second = Host(server.url, types=["counter"], run_entity=counter, renew_wait_ms=300, poll_wait_ms=200)
        t2 = asyncio.create_task(second.run())
        # Active (it committed active=True): taken over with an empty inbox.
        for _ in range(100):
            if second.owned:
                break
            await asyncio.sleep(0.05)
        assert second.owned == ["counter/c2"]
        await asyncio.to_thread(h.send, "add", {"n": 1})
        assert await asyncio.to_thread(h.update, "get", None) == 8
        page = await asyncio.to_thread(h.read_events, 0)
        owners = [e["data"]["owner"] for e in page["events"] if "owner" in e["data"]]
        assert owners == [1, 2]
        await second.stop()
        t2.cancel()

    run(main())


def test_a_handed_off_entity_restarts_from_its_last_commit(server: DevServer, client: Client) -> None:
    """``hand_off`` cancels one entity's run with nothing more committed and releases its lease:
    the next poll takes it again at once, from its last commit, while the host's other entities
    keep running."""

    async def main() -> None:
        host = Host(server.url, types=["counter"], run_entity=counter, renew_wait_ms=300, poll_wait_ms=200)
        task = asyncio.create_task(host.run())
        moved, kept = client.entity("counter", "h1"), client.entity("counter", "h2")
        await asyncio.to_thread(moved.send, "add", {"n": 4})
        await asyncio.to_thread(kept.send, "add", {"n": 1})
        assert await asyncio.to_thread(moved.update, "get", None) == 4
        assert await asyncio.to_thread(kept.update, "get", None) == 1
        await host.hand_off("counter/h1")
        await asyncio.to_thread(moved.send, "add", {"n": 1})
        assert await asyncio.to_thread(moved.update, "get", None) == 5
        moved_owners = [e["data"]["owner"] for e in (await asyncio.to_thread(moved.read_events, 0))["events"]
                        if "owner" in e["data"]]
        kept_owners = [e["data"]["owner"] for e in (await asyncio.to_thread(kept.read_events, 0))["events"]
                       if "owner" in e["data"]]
        assert moved_owners == [1, 2]
        assert kept_owners == [1]
        with pytest.raises(KeyError):
            await host.hand_off("counter/unknown")
        await host.stop()
        task.cancel()

    run(main())


def test_a_fenced_off_owner_cannot_commit(server: DevServer, client: Client) -> None:
    async def main() -> None:
        contexts: List[HostedContext] = []

        async def keep(ctx: HostedContext) -> None:
            contexts.append(ctx)
            await ctx.commit(state={"n": 1}, active=True)
            await asyncio.sleep(3600)

        host = Host(server.url, types=["k"], run_entity=keep, renew_wait_ms=300, poll_wait_ms=200)
        task = asyncio.create_task(host.run())
        h = client.entity("k", "k1")
        await asyncio.to_thread(h.send, "start", None)
        for _ in range(100):
            if contexts:
                break
            await asyncio.sleep(0.05)
        await asyncio.to_thread(h.terminate, "operator")
        with pytest.raises(LeaseLost):
            await contexts[0].commit(state={"n": 2})
        await host.stop()
        task.cancel()
        assert (await asyncio.to_thread(h.status) or {})["ended"]["status"] == "terminated"

    run(main())


HOST_SCRIPT = textwrap.dedent(
    """
    import asyncio, sys
    sys.path.insert(0, {tests!r})
    from test_hosted import counter
    from durable_reducer import Host
    asyncio.run(Host(sys.argv[1], types=["counter"], run_entity=counter, renew_wait_ms=300, poll_wait_ms=200).run())
    """
)


def test_kill_9_of_the_owning_process(server: DevServer, client: Client, tmp_path: Path) -> None:
    script = tmp_path / "host.py"
    script.write_text(HOST_SCRIPT.format(tests=str(Path(__file__).parent)))
    h = client.entity("counter", "c3")
    procs = [subprocess.Popen([sys.executable, str(script), server.url])]
    try:
        for i in range(1, 6):
            h.send("add", {"n": 1}, idempotency_key=f"add-{i}")
        assert h.update("get", None, timeout_ms=10_000) == 5
        os.kill(procs[0].pid, signal.SIGKILL)
        procs[0].wait()
        # Writes keep landing while nobody owns it; a new process takes over.
        for i in range(6, 9):
            h.send("add", {"n": 1}, idempotency_key=f"add-{i}")
        procs.append(subprocess.Popen([sys.executable, str(script), server.url]))
        assert h.update("get", None, timeout_ms=15_000) == 8
        events = h.read_events(0)["events"]
        counts = [e["data"]["count"] for e in events if "count" in e["data"]]
        # Every add counted once, in order, across the kill.
        assert counts == list(range(1, 9))
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
                p.wait()


async def history(ctx: HostedContext) -> None:
    """Appends each message to a growing history; answers `get` with it."""
    state: Dict[str, Any] = ctx.state or {"history": [], "last": None, "owner": 0}
    state = {**state, "owner": state["owner"] + 1}
    await ctx.commit(state=state)
    async for item in ctx.items():
        if item.type == "say":
            state = {**state, "history": [*state["history"], item.payload], "last": item.payload["text"]}
            await ctx.commit(state=state, consume=item.seq, active=True)
        elif item.type == "get":
            assert item.update_id is not None
            await ctx.commit(consume=item.seq, update_results={item.update_id: state})


def test_a_growing_state_commits_its_change_and_a_new_owner_reads_it_whole(
    server: DevServer, client: Client
) -> None:
    """Each commit of a hosted owner after the first sends only the change to its last state, which the
    server applies: a new owner, after a hand-off, reads the whole state, as the old one left it."""

    async def main() -> None:
        host = Host(server.url, types=["history"], run_entity=history, renew_wait_ms=300, poll_wait_ms=200)
        task = asyncio.create_task(host.run())
        entity = client.entity("history", "h1")
        for n in range(5):
            await asyncio.to_thread(entity.send, "say", {"text": "x" * 1000 + str(n)})
        before = await asyncio.to_thread(entity.update, "get", None)
        await host.hand_off("history/h1")
        await asyncio.to_thread(entity.send, "say", {"text": "after"})
        after = await asyncio.to_thread(entity.update, "get", None)
        assert [m["text"][-1] for m in before["history"]] == ["0", "1", "2", "3", "4"]
        assert after["history"] == [*before["history"], {"text": "after"}]
        assert (after["owner"], after["last"]) == (2, "after")
        await host.stop()
        task.cancel()

    run(main())


async def burst(ctx: HostedContext) -> None:
    """On `burst`, commits five events at once, each its own call, then answers how many commits the server got
    for them; on `end`, ends."""
    async for item in ctx.items():
        if item.type == "burst":
            sent = ctx.commits_sent
            versions = await asyncio.gather(*(ctx.commit(events=[{"n": n}]) for n in range(5)))
            await ctx.commit(
                consume=item.seq,
                update_results={item.update_id: {"versions": versions, "commits": ctx.commits_sent - sent}},
            )
        elif item.type == "end":
            await ctx.commit(consume=item.seq, events=[{"end": True}], end="completed")
            return


STREAMS: List[HostedContext] = []


async def stream(ctx: HostedContext) -> None:
    """On `go`, a durable start then two deltas, none of them awaited, then answers; on `finish`, the durable
    final message; on `end`, ends."""
    STREAMS.append(ctx)
    async for item in ctx.items():
        if item.type == "go":
            ctx.commit_nowait(events=[{"started": True}])
            ctx.publish_ephemeral_nowait({"delta": 1})
            ctx.publish_ephemeral_nowait({"delta": 2})
            await ctx.commit(consume=item.seq, update_results={item.update_id: "ok"})
        elif item.type == "finish":
            await ctx.commit(events=[{"final": "12"}], consume=item.seq, update_results={item.update_id: "ok"})
        elif item.type == "end":
            await ctx.commit(consume=item.seq, end="completed")
            return


def test_ephemeral_events_reach_tailing_readers_in_call_order_and_are_never_stored(
    server: DevServer, client: Client
) -> None:
    """Stream deltas published after a commit follow its events for a reader that asks for them, and the stored
    log has only the durable events. A reader tailing the entity is woken by a delta, not only by the next
    durable event. The next durable event supersedes the deltas before it, as a Workflows events replay skips the
    in-progress events before the last stored one: the final message carries what they streamed."""

    async def main() -> None:
        host = Host(server.url, types=["stream"], run_entity=stream, renew_wait_ms=300, poll_wait_ms=200)
        task = asyncio.create_task(host.run())
        entity = client.entity("stream", "s1")
        assert await asyncio.to_thread(entity.update, "go", None) == "ok"
        live = await asyncio.to_thread(entity.read_events, 0, include_ephemeral=True, wait_ms=1000)
        stored = await asyncio.to_thread(entity.read_events, 0, wait_ms=1000)
        assert [e["data"] for e in live["events"]] == [{"started": True}, {"delta": 1}, {"delta": 2}]
        assert [e["durable"] for e in live["events"]] == [True, False, False]
        assert [e["data"] for e in stored["events"]] == [{"started": True}]
        cursors = [e["cursor"] for e in live["events"]]
        assert cursors == sorted(cursors)

        # A reader waiting after the last event wakes on the next delta.
        tail = asyncio.create_task(
            asyncio.to_thread(entity.read_events, cursors[-1], include_ephemeral=True, wait_ms=5000)
        )
        await asyncio.sleep(0.3)
        started = time.monotonic()
        await STREAMS[-1].publish_ephemeral({"delta": 3})
        page = await tail
        assert [e["data"] for e in page["events"]] == [{"delta": 3}]
        assert time.monotonic() - started < 2

        assert await asyncio.to_thread(entity.update, "finish", None) == "ok"
        after = await asyncio.to_thread(entity.read_events, 0, include_ephemeral=True, wait_ms=1000)
        assert [e["data"] for e in after["events"]] == [{"started": True}, {"final": "12"}]
        await asyncio.to_thread(entity.send, "end", None)
        await host.stop()
        task.cancel()

    run(main())


def test_commits_made_while_one_is_in_flight_land_together_in_call_order(server: DevServer, client: Client) -> None:
    """Five commits made at once leave as one commit: each call returns once it is durable, with the same
    version, and the event log keeps their events in call order. An ending commit leaves alone."""

    async def main() -> None:
        host = Host(server.url, types=["burst"], run_entity=burst, renew_wait_ms=300, poll_wait_ms=200)
        task = asyncio.create_task(host.run())
        entity = client.entity("burst", "b1")
        answer = await asyncio.to_thread(entity.update, "burst", None)
        page = await asyncio.to_thread(entity.read_events, 0, wait_ms=1000)
        assert answer["commits"] == 1
        assert len(set(answer["versions"])) == 1
        assert [e["data"] for e in page["events"]] == [{"n": n} for n in range(5)]
        await asyncio.to_thread(entity.send, "end", None)
        for _ in range(100):
            if ((await asyncio.to_thread(entity.status)) or {}).get("ended") is not None:
                break
            await asyncio.sleep(0.05)
        page = await asyncio.to_thread(entity.read_events, 0, wait_ms=1000)
        assert [e["data"] for e in page["events"]][-1] == {"end": True}
        await host.stop()
        task.cancel()

    run(main())
