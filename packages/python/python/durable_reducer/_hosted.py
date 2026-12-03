"""Hosted entities: a long-lived owner per entity instead of one reducer call
per batch.

A worker that hosts an entity type gets each entity's lease *for good*: it
keeps the entity in memory (for example a running agent session), receives its
inbox as a stream, and commits by itself whenever its state changes. Each
commit is fenced by the lease token and is durable (fsync) when it returns. It
may carry the new state, events for the entity's event log, update answers, and
the entity's end.

    async def run_session(ctx: HostedContext) -> None:
        state = ctx.state or {"turns": 0}
        async for item in ctx.items():
            state = {"turns": state["turns"] + 1}
            await ctx.commit(state=state, consume=item.seq, events=[{"turn": state["turns"]}])

    host = Host(url, types=["session"], run=run_session)
    await host.run()

When the owner is lost (crash, partition, missed renewals), another worker
gets the entity once the lease expires, from the last commit: the inbox items
not consumed yet are delivered again, and an entity committed ``active=True``
is re-activated even with an empty inbox. A fenced-off owner's next call raises
:class:`LeaseLost` and its task is cancelled.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import (
    Any,
    AsyncIterator,
    Awaitable,
    Callable,
    Coroutine,
    Dict,
    List,
    Literal,
    Mapping,
    Optional,
    Sequence,
    TypeVar,
)

from ._native import DurableError, NativeClient

__all__ = ["EndStatus", "Host", "HostedContext", "InboxItem", "LeaseLost"]

T = TypeVar("T")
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


def _code(e: BaseException) -> str:
    args = getattr(e, "args", ())
    return str(args[0]) if args else ""


class HostedContext:
    """One owned entity, as its owner sees it."""

    def __init__(self, host: "Host", act: Mapping[str, Any], state: Any, schema: Optional[int]) -> None:
        self._host = host
        self.type: str = act["entity"]["type"]
        self.id: str = act["entity"]["id"]
        self.token: int = act["token"]
        self.version: int = act["version"]
        self.state: Any = state
        """The last committed state (``None`` for a new entity)."""
        self.schema: Optional[int] = schema
        consumed = act["through_seq"] - len(act["items"])
        self.consumed: int = consumed if act["items"] else act["through_seq"]
        """The last inbox seq consumed by a commit."""
        self._delivered: int = act["through_seq"]
        self._queue: "asyncio.Queue[InboxItem]" = asyncio.Queue()
        for raw in act["items"]:
            self._queue.put_nowait(_item(raw))
        self.lost = asyncio.Event()
        self.ended = False
        self._lock = asyncio.Lock()

    @property
    def key(self) -> str:
        return f"{self.type}/{self.id}"

    async def items(self) -> AsyncIterator[InboxItem]:
        """The inbox, in order, as it arrives: delivered items not consumed by
        an earlier owner come first."""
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
        """The delivered items not taken yet, without waiting."""
        items: List[InboxItem] = []
        while not self._queue.empty():
            items.append(self._queue.get_nowait())
        return items

    async def commit(
        self,
        *,
        state: Any = _UNCHANGED,
        schema: int = 1,
        consume: Optional[int] = None,
        events: Sequence[Any] = (),
        update_results: Mapping[str, Any] | None = None,
        update_errors: Mapping[str, str] | None = None,
        active: Optional[bool] = None,
        end: Optional[EndStatus] = None,
        output: Any = None,
        sends: Sequence[Mapping[str, Any]] = (),
        timers: Sequence[Mapping[str, Any]] = (),
        cancel_timers: Sequence[str] = (),
    ) -> int:
        """Commit one transition; durable when it returns. ``consume``: the
        last inbox seq this commit consumes (default: none more). Commits of
        one entity are serialized. Returns the new version."""
        async with self._lock:
            if self.lost.is_set():
                raise LeaseLost(self.key)
            through = self.consumed if consume is None else max(consume, self.consumed)
            results: List[Dict[str, Any]] = [
                {"update_id": uid, "status": "ok", "result": r} for uid, r in (update_results or {}).items()
            ]
            results += [{"update_id": uid, "status": "err", "error": e} for uid, e in (update_errors or {}).items()]
            outcome: Dict[str, Any] = {
                "update_results": results,
                "events": list(events),
                "sends": list(sends),
                "timers": list(timers),
                "cancel_timers": list(cancel_timers),
            }
            if active is not None:
                outcome["active"] = active
            if end is not None:
                outcome["end"] = {"status": end, "output": output}
            request: Dict[str, Any] = {
                "entity": {"type": self.type, "id": self.id},
                "token": self.token,
                "base_version": self.version,
                "through_seq": through,
                "outcome": outcome,
                "outcome_hash": "",
                "hosted": True,
            }
            if state is not _UNCHANGED:
                request["state"] = {"schema": schema, "state": state}
            try:
                reply = json.loads(await self._host._call(self._host._client.commit, json.dumps(request)))
            except DurableError as e:
                if _code(e) in ("stale_lease", "ended", "version_conflict"):
                    self.lost.set()
                    raise LeaseLost(f"{self.key}: {e}") from e
                raise
            self.version = reply["version"]
            self.consumed = through
            if state is not _UNCHANGED:
                self.state = state
            if end is not None:
                self.ended = True
            return self.version

    async def publish_ephemeral(self, data: Any) -> None:
        """An event readers tailing the entity see in order, never stored."""
        try:
            await self._host._call(
                self._host._client.publish_ephemeral, self.type, self.id, self.token, json.dumps(data)
            )
        except DurableError as e:
            if _code(e) == "stale_lease":
                self.lost.set()
                raise LeaseLost(self.key) from e
            raise


HostedRun = Callable[[HostedContext], Coroutine[Any, Any, None]]


@dataclass
class Host:
    """Owns entities of ``types``: one ``run(ctx)`` task per entity."""

    url: str
    types: Sequence[str]
    run_entity: HostedRun
    name: str = field(default_factory=lambda: f"py-host-{uuid.uuid4().hex[:8]}")
    max_entities: int = 1_000
    poll_wait_ms: int = 2_000
    """Long-poll of new entities; also bounds how fast ``stop()`` returns."""
    renew_wait_ms: int = 5_000
    """Inbox long-poll, which renews the lease: keep it well under the lease TTL."""
    retry_for_ms: int = 30_000
    log: Optional[Callable[[str, Dict[str, Any]], None]] = None

    def __post_init__(self) -> None:
        self._client = NativeClient(self.url, self.retry_for_ms)
        self._owned: Dict[str, "asyncio.Task[None]"] = {}
        self._works: Dict[str, "asyncio.Task[None]"] = {}
        self._running = False
        self._pool = ThreadPoolExecutor(max_workers=2 * self.max_entities + 8, thread_name_prefix=self.name)

    async def _call(self, fn: Callable[..., T], *args: Any) -> T:
        return await asyncio.get_running_loop().run_in_executor(self._pool, fn, *args)

    def _log(self, event: str, **detail: Any) -> None:
        if self.log:
            self.log(event, {"host": self.name, **detail})

    @property
    def owned(self) -> List[str]:
        return list(self._owned)

    async def run(self) -> None:
        """Take entities until ``stop()``."""
        self._running = True
        backoff = 0.05
        while self._running:
            if len(self._owned) >= self.max_entities:
                await asyncio.sleep(0.05)
                continue
            try:
                raw = await self._call(
                    self._client.poll_hosted_activation, self.name, list(self.types), self.poll_wait_ms
                )
                backoff = 0.05
            except Exception as e:  # noqa: BLE001 - the loop must survive
                self._log("poll_error", error=repr(e))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 2.0)
                continue
            if raw is None or not self._running:
                continue
            act = json.loads(raw)
            key = f"{act['entity']['type']}/{act['entity']['id']}"
            self._owned[key] = asyncio.create_task(self._own(act), name=f"own {key}")

    async def stop(self, *, release: bool = True) -> None:
        """Stop taking entities, cancel the owned ones and (by default) release
        their leases so another worker takes them at once."""
        self._running = False
        tasks = list(self._owned.values())
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._release_on_exit = release

    async def hand_off(self, key: str) -> None:
        """Stop running one owned entity (``"type/id"``) as a crashed owner stops: its ``run`` is
        cancelled with nothing more committed. Its lease is then released, so the next poll, of
        this host or another, takes it over from its last commit."""
        work = self._works.get(key)
        if work is None:
            raise KeyError(f"{key} is not owned by {self.name}")
        work.cancel()
        owner = self._owned.get(key)
        if owner is not None:
            await asyncio.gather(owner, return_exceptions=True)

    async def _own(self, act: Mapping[str, Any]) -> None:
        ty, id = act["entity"]["type"], act["entity"]["id"]
        key = f"{ty}/{id}"
        try:
            r = json.loads(await self._call(self._client.rehydrate, ty, id))
            snap = r.get("snapshot")
            ctx = HostedContext(self, act, snap["state"] if snap else None, snap["schema"] if snap else None)
            if r["version"] != ctx.version:
                raise RuntimeError(f"{key}: rehydration at v{r['version']}, activation at v{ctx.version}")
            self._log("owned", entity=key, version=ctx.version, items=len(act["items"]))
            renew = asyncio.create_task(self._renew(ctx))
            work: "asyncio.Task[None]" = asyncio.create_task(self.run_entity(ctx))
            self._works[key] = work
            try:
                done, _ = await asyncio.wait({work, renew}, return_when=asyncio.FIRST_COMPLETED)
                if renew in done and not work.done():
                    # The lease is gone: fence the owner's code off.
                    work.cancel()
                await asyncio.gather(work, return_exceptions=True)
                if work.done() and not work.cancelled() and work.exception() is not None:
                    self._log("run_failed", entity=key, error=repr(work.exception()))
            finally:
                renew.cancel()
                await asyncio.gather(renew, return_exceptions=True)
            if not ctx.ended and not ctx.lost.is_set() and getattr(self, "_release_on_exit", True):
                try:
                    await self._call(self._client.release, ty, id, ctx.token)
                except DurableError:
                    pass
            self._log("released", entity=key, version=ctx.version, lost=ctx.lost.is_set())
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            self._log("own_failed", entity=key, error=repr(e))
        finally:
            self._owned.pop(key, None)
            self._works.pop(key, None)

    async def _renew(self, ctx: HostedContext) -> None:
        """Renew the lease and stream new inbox items, until the lease is lost."""
        failures = 0
        while not ctx.lost.is_set():
            try:
                raw = await self._call(
                    self._client.poll_inbox, ctx.type, ctx.id, ctx.token, ctx._delivered, self.renew_wait_ms
                )
                failures = 0
            except DurableError as e:
                if _code(e) in ("stale_lease", "ended", "not_found"):
                    ctx.lost.set()
                    return
                failures += 1
                if failures > 3:
                    ctx.lost.set()
                    return
                await asyncio.sleep(0.2)
                continue
            for item in json.loads(raw)["items"]:
                if item["seq"] > ctx._delivered:
                    ctx._delivered = item["seq"]
                    ctx._queue.put_nowait(_item(item))
