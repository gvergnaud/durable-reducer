"""Hosted entities: a long-lived owner per entity instead of one reducer call per batch.

A worker that hosts an entity type gets each entity's lease *for good*: it keeps the entity in memory (for
example a running agent session), receives its inbox as a stream, and commits by itself whenever its state
changes. Each commit is fenced by the lease token and is durable when it returns. It may carry the new state,
events for the entity's event log, update answers, timers and the entity's end.

    async def run_session(ctx: HostedContext) -> None:
        state = ctx.state or {"turns": 0}
        async for item in ctx.items():
            state = {"turns": state["turns"] + 1}
            await ctx.commit(state=state, consume=item.seq, events=[{"turn": state["turns"]}])

    host = Host(url, types=["session"], run_entity=run_session)
    await host.run()

When the owner is lost (crash, partition, missed renewals), another worker gets the entity once the lease
expires, from the last commit: the inbox items not consumed yet are delivered again, and an entity committed
``active=True`` is re-activated even with an empty inbox. A fenced-off owner's next call raises
:class:`LeaseLost` and its task is cancelled.

The plumbing runs in Rust (``durable-host``): polls, lease renewals, commit queues, state patches and commit
batching across entities. Python only queues commits (``NativeHost.queue_many``) and reads what happened as
events, woken by a byte on a pipe its event loop watches.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import time
import uuid
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable, Coroutine, Dict, List, Literal, Mapping, Optional, Sequence

from ._native import DurableError, NativeHost

__all__ = ["EndStatus", "Host", "HostedContext", "InboxItem", "LeaseLost"]

EndStatus = Literal["completed", "failed"]
_UNCHANGED: Any = object()


class LeaseLost(Exception):
    """This worker no longer owns the entity: another one does, or it ended."""


@dataclass(frozen=True)
class InboxItem:
    seq: int
    type: str
    payload: Any
    update_id: Optional[str]
    source: Mapping[str, Any]


def _item(raw: Mapping[str, Any]) -> InboxItem:
    action = raw["action"]
    return InboxItem(
        seq=raw["seq"],
        type=action["type"],
        payload=action.get("payload"),
        update_id=raw.get("update_id"),
        source=raw.get("source", {}),
    )


class HostedContext:
    """One owned entity, as its owner sees it."""

    def __init__(self, host: "Host", act: Mapping[str, Any], state: Any, schema: Optional[int]) -> None:
        self._host = host
        self.type: str = act["entity"]["type"]
        self.id: str = act["entity"]["id"]
        self.token: int = act["token"]
        self.version: int = act["version"]
        self._state: Any = state
        self.schema: Optional[int] = schema
        consumed = act["through_seq"] - len(act["items"])
        self.consumed: int = consumed if act["items"] else act["through_seq"]
        self._delivered: int = act["through_seq"]
        self._queue: "asyncio.Queue[InboxItem]" = asyncio.Queue()
        for raw in act["items"]:
            self._queue.put_nowait(_item(raw))
        self.lost = asyncio.Event()
        self.ended = False
        self._clock_ahead_ms = 0
        self._follow_clock(act.get("now_ms"))
        self.commits_sent = 0
        self.move_to: Optional[str] = None

    # The owner may commit its state as JSON text (``state_json``): read back only when someone asks.
    @property
    def state(self) -> Any:
        if isinstance(self._state, _JsonText):
            self._state = json.loads(self._state.text)
        return self._state

    @state.setter
    def state(self, value: Any) -> None:
        self._state = value

    @property
    def key(self) -> str:
        return f"{self.type}/{self.id}"

    def now_ms(self) -> int:
        return int(time.time() * 1000) + self._clock_ahead_ms

    def _follow_clock(self, server_now_ms: Optional[int]) -> None:
        if server_now_ms:
            self._clock_ahead_ms = server_now_ms - int(time.time() * 1000)

    async def items(self) -> AsyncIterator[InboxItem]:
        while True:
            yield await self.next_item()

    async def next_item(self) -> InboxItem:
        if self.lost.is_set():
            raise LeaseLost(self.key)
        get = asyncio.ensure_future(self._queue.get())
        lost = asyncio.ensure_future(self.lost.wait())
        try:
            done, _ = await asyncio.wait({get, lost}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            lost.cancel()
        if get in done:
            return get.result()
        get.cancel()
        raise LeaseLost(self.key)

    def pending_items(self) -> List[InboxItem]:
        items: List[InboxItem] = []
        while not self._queue.empty():
            items.append(self._queue.get_nowait())
        return items

    async def commit(self, **change: Any) -> int:
        """Durable when it returns; grouped with the commits queued meanwhile (see ``commit_nowait``)."""
        return await asyncio.shield(self.commit_nowait(**change))

    def commit_nowait(
        self,
        *,
        state: Any = _UNCHANGED,
        schema: int = 1,
        consume: Optional[int] = None,
        events: Sequence[Any] = (),
        update_results: Mapping[str, Any] | None = None,
        update_errors: Mapping[str, str] | None = None,
        active: Optional[bool] = None,
        pin: Optional[bool] = None,
        end: Optional[EndStatus] = None,
        output: Any = None,
        sends: Sequence[Mapping[str, Any]] = (),
        timers: Sequence[Mapping[str, Any]] = (),
        cancel_timers: Sequence[str] = (),
        promises: Sequence[str] = (),
        state_json: Optional[str] = None,
    ) -> "asyncio.Future[int]":
        """``state_json``: the new state as JSON text, instead of ``state``: Rust reads it, so a large state is
        never dumped to JSON by Python, and its diff with the last committed state is computed in Rust."""
        if self.lost.is_set():
            raise LeaseLost(self.key)
        results = [{"update_id": uid, "status": "ok", "result": r} for uid, r in (update_results or {}).items()]
        results += [{"update_id": uid, "status": "err", "error": e} for uid, e in (update_errors or {}).items()]
        change: Dict[str, Any] = {
            "schema": schema,
            "consume": consume,
            "events": list(events),
            "update_results": results,
            "active": active,
            "pin": pin,
            "end": end,
            "output": output,
            "sends": list(sends),
            "timers": list(timers),
            "cancel_timers": list(cancel_timers),
            "promises": list(promises),
        }
        if state is not _UNCHANGED:
            change["has_state"] = True
            change["state"] = state
        if state_json is not None:
            state = _JsonText(state_json)
        landed = self._host._expect(self, consume, state, schema, end)
        self._host._queue(self.key, "c", landed[0], json.dumps(change), state_json)
        return landed[1]

    async def publish_ephemeral(self, data: Any) -> int:
        return await asyncio.shield(self.publish_ephemeral_nowait(data))

    def publish_ephemeral_nowait(self, data: Any) -> "asyncio.Future[int]":
        if self.lost.is_set():
            raise LeaseLost(self.key)
        landed = self._host._expect(self, None, _UNCHANGED, None, None, ephemeral=True)
        self._host._queue(self.key, "e", landed[0], json.dumps(data), None)
        return landed[1]


class _JsonText:
    """A state committed as JSON text, parsed only if read."""

    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text


HostedRun = Callable[[HostedContext], Coroutine[Any, Any, None]]


class Host:
    """Owns entities of ``types``: one ``run_entity(ctx)`` task per entity."""

    def __init__(
        self,
        url: str,
        types: Sequence[str],
        run_entity: HostedRun,
        name: Optional[str] = None,
        max_entities: int = 1_000,
        poll_wait_ms: int = 2_000,
        renew_wait_ms: int = 3_000,
        retry_for_ms: int = 30_000,
        log: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        deployment: Optional[str] = None,
        build: Optional[str] = None,
        batch_commits: bool = os.environ.get("DURABLE_BATCH_COMMITS", "1") == "1",
        json_text_fields: Sequence[str] = (),
    ) -> None:
        """``json_text_fields``: JSON Pointers to strings of the state that hold JSON text (a serialized
        checkpoint). The server stores them parsed, so a commit sends what changed inside them; the entity's
        code commits and gets them back as text."""
        self.url = url
        self.types = list(types)
        self.run_entity = run_entity
        self.name = name or f"host-{uuid.uuid4().hex[:8]}"
        self.log = log
        self._read_fd, self._write_fd = os.pipe()
        os.set_blocking(self._read_fd, False)
        os.set_blocking(self._write_fd, False)
        self._native = NativeHost(
            url,
            self.types,
            self.name,
            self._write_fd,
            deployment,
            build,
            poll_wait_ms,
            renew_wait_ms,
            retry_for_ms,
            max_entities,
            batch_commits,
            list(json_text_fields),
        )
        self._contexts: Dict[str, HostedContext] = {}
        self._owned: Dict[str, "asyncio.Task[None]"] = {}
        self._works: Dict[str, "asyncio.Task[None]"] = {}
        self._waiting: Dict[int, tuple] = {}
        self._ids = itertools.count(1)
        self._stopped: Optional[asyncio.Event] = None
        self._release_on_stop = True
        # Commits and publishes queued during one loop tick, per entity in order: shipped together,
        # so the Rust flusher sees a whole tick's work at once.
        self._outbox: Dict[str, List[tuple]] = {}
        self._ship_scheduled = False

    def _queue(self, key: str, kind: str, id: int, data: str, state_json: Optional[str]) -> None:
        self._outbox.setdefault(key, []).append((kind, id, data, state_json))
        if not self._ship_scheduled:
            self._ship_scheduled = True
            asyncio.get_running_loop().call_soon(self._ship)

    def _ship(self) -> None:
        self._ship_scheduled = False
        outbox, self._outbox = self._outbox, {}
        for key, items in outbox.items():
            self._native.queue_many(key, items)

    @property
    def owned(self) -> List[str]:
        return list(self._owned)

    def counters(self) -> tuple[int, int]:
        """Commits sent, and the requests that carried them (fewer when commits of many entities batch)."""
        return self._native.counters()

    def _log(self, event: str, **detail: Any) -> None:
        if self.log:
            self.log(event, {"host": self.name, **detail})

    def _expect(
        self, ctx: HostedContext, consume: Optional[int], state: Any, schema: Optional[int], end: Any, ephemeral: bool = False
    ) -> tuple[int, "asyncio.Future[int]"]:
        id = next(self._ids)
        landed: "asyncio.Future[int]" = asyncio.get_running_loop().create_future()
        self._waiting[id] = (landed, ctx, consume, state, schema, end, ephemeral)
        return id, landed

    async def run(self) -> None:
        """Take entities until ``stop()``."""
        loop = asyncio.get_running_loop()
        self._stopped = asyncio.Event()
        loop.add_reader(self._read_fd, self._drain)
        self._native.start()
        try:
            await self._stopped.wait()
        finally:
            loop.remove_reader(self._read_fd)

    def _drain(self) -> None:
        try:
            while os.read(self._read_fd, 4096):
                pass
        except BlockingIOError:
            pass
        for kind, key, number, a, b, value in self._native.take_events():
            if kind == "landed":
                self._landed(number, value)
            elif kind == "failed":
                self._failed(number, a, b, bool(value))
            elif kind == "items":
                ctx = self._contexts.get(key)
                if ctx is None:
                    continue
                ctx._follow_clock(number)
                ctx.move_to = b
                for raw in json.loads(a):
                    ctx._delivered = max(ctx._delivered, raw["seq"])
                    ctx._queue.put_nowait(_item(raw))
            elif kind == "owned":
                act = json.loads(a)
                ctx = HostedContext(self, act, json.loads(b) if b is not None else None, value)
                self._contexts[key] = ctx
                self._log("owned", entity=key, version=ctx.version, items=len(act["items"]))
                self._owned[key] = asyncio.create_task(self._own(ctx), name=f"own {key}")
            elif kind == "lost":
                ctx = self._contexts.get(key)
                if ctx is not None:
                    ctx.lost.set()
            elif kind == "log":
                self._log(a, detail=b)

    def _landed(self, id: int, value: int) -> None:
        waiting = self._waiting.pop(id, None)
        if waiting is None:
            return
        landed, ctx, consume, state, schema, end, ephemeral = waiting
        if not ephemeral:
            # A group's commits land with one version: count the group once.
            if value != ctx.version:
                ctx.commits_sent += 1
            ctx.version = value
            if consume is not None:
                ctx.consumed = max(ctx.consumed, consume)
            if state is not _UNCHANGED:
                ctx.state, ctx.schema = state, schema
            if end is not None:
                ctx.ended = True
        if not landed.done():
            landed.set_result(value)

    def _failed(self, id: int, code: str, message: str, lost: bool) -> None:
        waiting = self._waiting.pop(id, None)
        if waiting is None:
            return
        landed, ctx = waiting[0], waiting[1]
        if lost:
            ctx.lost.set()
        failure: Exception = LeaseLost(f"{ctx.key}: {message}") if lost else DurableError(code, message)
        if not landed.done():
            landed.set_exception(failure)
            landed.exception()  # retrieved: a caller gone by now leaves no warning

    async def stop(self, *, release: bool = True) -> None:
        """Stop taking entities, cancel the owned ones and (by default) release their leases."""
        self._release_on_stop = release
        if os.environ.get("DURABLE_HOST_COUNTERS"):
            with open(os.environ["DURABLE_HOST_COUNTERS"], "a") as f:
                f.write(f"{self.name} {self._native.counters()}\n")
        self._ship()
        self._native.stop(release)
        tasks = list(self._owned.values())
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self._stopped is not None:
            self._stopped.set()

    async def hand_off(self, key: str) -> None:
        """Stop running one owned entity as a crashed owner stops, then release its lease."""
        work = self._works.get(key)
        if work is None:
            raise KeyError(f"{key} is not owned by {self.name}")
        work.cancel()
        owner = self._owned.get(key)
        if owner is not None:
            await asyncio.gather(owner, return_exceptions=True)

    async def _own(self, ctx: HostedContext) -> None:
        key = ctx.key
        work: "asyncio.Task[None]" = asyncio.create_task(self.run_entity(ctx))
        self._works[key] = work
        failure: Optional[BaseException] = None
        release = True
        try:
            lost = asyncio.ensure_future(ctx.lost.wait())
            try:
                await asyncio.wait({work, lost}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                lost.cancel()
            if ctx.lost.is_set() and not work.done():
                # The lease is gone: fence the owner's code off.
                work.cancel()
            await asyncio.gather(work, return_exceptions=True)
            if not work.cancelled() and work.exception() is not None:
                failure = work.exception()
                self._log("run_failed", entity=key, error=repr(failure))
        except asyncio.CancelledError:
            work.cancel()
            await asyncio.gather(work, return_exceptions=True)
            release = self._release_on_stop
            raise
        finally:
            self._ship()
            self._native.finish(key, repr(failure)[:2000] if failure is not None else None, release)
            self._log("released", entity=key, version=ctx.version, lost=ctx.lost.is_set())
            self._owned.pop(key, None)
            self._works.pop(key, None)
            self._contexts.pop(key, None)
            for id, waiting in list(self._waiting.items()):
                if waiting[1] is ctx and not waiting[0].done():
                    self._waiting.pop(id)
                    waiting[0].set_exception(LeaseLost(f"{key}: no longer owned"))
                    waiting[0].exception()
