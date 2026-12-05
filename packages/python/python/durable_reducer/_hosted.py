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
import time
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
from ._patch import state_patch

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
        self._clock_ahead_ms = 0
        self._follow_clock(act.get("now_ms"))
        self._pending: List[tuple[Dict[str, Any], "asyncio.Future[int]"]] = []
        self._flusher: Optional["asyncio.Task[None]"] = None
        self.commits_sent = 0
        """Commits sent to the server: fewer than ``commit`` calls when they group."""
        self.move_to: Optional[str] = None
        """The build the server routes this entity to, when it is not this worker's: move it there
        once idle (commit ``pin=False`` and release)."""

    @property
    def key(self) -> str:
        return f"{self.type}/{self.id}"

    def now_ms(self) -> int:
        """The server's clock, as of its last reply: the entity's time (a Temporal Workflow's time is the
        server's). Its timers fire by this clock."""
        return int(time.time() * 1000) + self._clock_ahead_ms

    def _follow_clock(self, server_now_ms: Optional[int]) -> None:
        if server_now_ms:
            self._clock_ahead_ms = server_now_ms - int(time.time() * 1000)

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
        pin: Optional[bool] = None,
        end: Optional[EndStatus] = None,
        output: Any = None,
        sends: Sequence[Mapping[str, Any]] = (),
        timers: Sequence[Mapping[str, Any]] = (),
        cancel_timers: Sequence[str] = (),
        promises: Sequence[str] = (),
    ) -> int:
        """Commit one transition; durable when it returns. ``consume``: the
        last inbox seq this commit consumes (default: none more). Returns the
        new version.

        Commits of one entity are serialized, and they group: the ones made
        while another is in flight leave together, as one commit, once it
        lands (their events in call order, the last state). Each call still
        returns only once its own change is durable. A commit with an end, an
        ``active`` or ``pin`` flag or timers leaves alone. ``pin``: keep the
        entity on this worker's build (``True``) or let it move (``False``);
        ``None`` follows ``active``.
        """
        # Shielded: a caller cancelled while its commit is in flight leaves it to land for the others.
        return await asyncio.shield(
            self.commit_nowait(
                state=state,
                schema=schema,
                consume=consume,
                events=events,
                update_results=update_results,
                update_errors=update_errors,
                active=active,
                pin=pin,
                end=end,
                output=output,
                sends=sends,
                timers=timers,
                cancel_timers=cancel_timers,
                promises=promises,
            )
        )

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
    ) -> "asyncio.Future[int]":
        """Queue a commit now, in call order, without waiting for it: the
        future resolves with its version once it is durable (or fails as
        ``commit`` would). A later ``commit`` lands after it, so readers never
        see that one without this one; a crash before it lands loses it with
        everything queued after it."""
        if self.lost.is_set():
            raise LeaseLost(self.key)
        change: Dict[str, Any] = {
            "state": state,
            "schema": schema,
            "consume": consume,
            "events": list(events),
            "update_results": dict(update_results or {}),
            "update_errors": dict(update_errors or {}),
            "active": active,
            "pin": pin,
            "end": end,
            "output": output,
            "sends": list(sends),
            "timers": list(timers),
            "cancel_timers": list(cancel_timers),
            "promises": list(promises),
        }
        landed: "asyncio.Future[int]" = asyncio.get_running_loop().create_future()
        self._pending.append((change, landed))
        if self._flusher is None:
            self._flusher = asyncio.create_task(self._flush(), name=f"commit {self.key}")
        return landed

    async def _flush(self) -> None:
        """Send the pending commits, grouped, one group at a time, until none is left."""
        try:
            while self._pending:
                group = self._take_group()
                ephemeral = group[0][0].get("ephemeral", _UNCHANGED)
                if ephemeral is not _UNCHANGED:
                    landed = group[0][1]
                    try:
                        cursor = await self._publish(ephemeral)
                    except LeaseLost as e:
                        # Nothing after it can land either.
                        for future in (landed, *(f for _, f in self._pending)):
                            if not future.done():
                                future.set_exception(e)
                                future.exception()
                        self._pending.clear()
                        continue
                    except Exception as e:  # noqa: BLE001 - lost to its readers only
                        if not landed.done():
                            landed.set_exception(e)
                            landed.exception()
                        continue
                    if not landed.done():
                        landed.set_result(cursor)
                    continue
                try:
                    version = await self._send([change for change, _ in group])
                except BaseException as e:
                    failure = e if isinstance(e, Exception) else LeaseLost(f"{self.key}: commit cancelled")
                    for _, landed in group:
                        if not landed.done():
                            landed.set_exception(failure)
                            landed.exception()  # retrieved: a caller gone by now leaves no warning
                    # What was queued after it fails with it: no later commit lands over the hole.
                    self._fail_pending(failure)
                    if not isinstance(e, Exception):
                        raise
                    continue
                for _, landed in group:
                    if not landed.done():
                        landed.set_result(version)
        finally:
            self._flusher = None

    def _fail_pending(self, failure: BaseException) -> None:
        for _, landed in self._pending:
            if not landed.done():
                landed.set_exception(failure)
                landed.exception()
        self._pending.clear()

    def _take_group(self) -> List[tuple[Dict[str, Any], "asyncio.Future[int]"]]:
        def alone(change: Mapping[str, Any]) -> bool:
            return (
                "ephemeral" in change
                or change["end"] is not None
                or change["active"] is not None
                or change["pin"] is not None
                or bool(change["timers"])
                or bool(change["cancel_timers"])
            )

        count = 1
        if not alone(self._pending[0][0]):
            while count < len(self._pending) and not alone(self._pending[count][0]):
                count += 1
        group, self._pending = self._pending[:count], self._pending[count:]
        return group

    async def _send(self, changes: Sequence[Mapping[str, Any]]) -> int:
        if self.lost.is_set():
            raise LeaseLost(self.key)
        through = self.consumed
        results: List[Dict[str, Any]] = []
        events: List[Any] = []
        sends: List[Any] = []
        promises: List[str] = []
        state: Any = _UNCHANGED
        schema = 1
        for change in changes:
            if change["consume"] is not None:
                through = max(through, change["consume"])
            results += [
                {"update_id": uid, "status": "ok", "result": r} for uid, r in change["update_results"].items()
            ]
            results += [{"update_id": uid, "status": "err", "error": e} for uid, e in change["update_errors"].items()]
            events += change["events"]
            sends += change["sends"]
            promises += change["promises"]
            if change["state"] is not _UNCHANGED:
                state, schema = change["state"], change["schema"]
        # A group of one carries its own flags; a group of many has none (they leave alone).
        last = changes[-1]
        outcome: Dict[str, Any] = {
            "update_results": results,
            "events": events,
            "sends": sends,
            "timers": list(last["timers"]),
            "cancel_timers": list(last["cancel_timers"]),
        }
        if last["active"] is not None:
            outcome["active"] = last["active"]
        if last["pin"] is not None:
            outcome["pin"] = last["pin"]
        if promises:
            outcome["promises"] = promises
        if last["end"] is not None:
            outcome["end"] = {"status": last["end"], "output": last["output"]}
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
            if isinstance(self.state, dict) and isinstance(state, dict):
                # The change only: what the server stores grows with it, not with the state.
                ops = state_patch(self.state, state)
                if ops or schema != self.schema:
                    request["state_patch"] = {"schema": schema, "ops": ops}
            else:
                request["state"] = {"schema": schema, "state": state}
        try:
            reply = json.loads(await self._host._call(self._host._client.commit, json.dumps(request)))
        except DurableError as e:
            if _code(e) in ("stale_lease", "ended", "version_conflict"):
                self.lost.set()
                raise LeaseLost(f"{self.key}: {e}") from e
            raise
        self.commits_sent += 1
        self.version = reply["version"]
        self.consumed = through
        if state is not _UNCHANGED:
            self.state = state
            self.schema = schema
        if last["end"] is not None:
            self.ended = True
        return self.version

    async def publish_ephemeral(self, data: Any) -> int:
        """An event readers tailing the entity see in order, never stored; returns its cursor once the server
        has it. See ``publish_ephemeral_nowait``."""
        return await asyncio.shield(self.publish_ephemeral_nowait(data))

    def publish_ephemeral_nowait(self, data: Any) -> "asyncio.Future[int]":
        """Queue an event that readers tailing the entity see but the server never stores: a stream delta, a
        progress tick, whose final state a durable event carries later. It leaves in call order with the
        commits, after those queued before it, so a reader sees it after the events committed before it.

        The server keeps the last ones in memory for readers that come late, and loses them on a restart or a
        failover, as a broker drops what it keeps. A failed publish fails only its own future (lease lost
        aside): nothing durable depends on it."""
        if self.lost.is_set():
            raise LeaseLost(self.key)
        landed: "asyncio.Future[int]" = asyncio.get_running_loop().create_future()
        self._pending.append(({"ephemeral": data}, landed))
        if self._flusher is None:
            self._flusher = asyncio.create_task(self._flush(), name=f"commit {self.key}")
        return landed

    async def _publish(self, data: Any) -> int:
        if self.lost.is_set():
            raise LeaseLost(self.key)
        try:
            return int(
                await self._host._call(
                    self._host._client.publish_ephemeral,
                    self.type,
                    self.id,
                    self.token,
                    json.dumps(data),
                )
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
    renew_wait_ms: int = 3_000
    """Inbox long-poll, which renews the lease: keep it well under the lease TTL (10 s by default)."""
    retry_for_ms: int = 30_000
    log: Optional[Callable[[str, Dict[str, Any]], None]] = None
    deployment: Optional[str] = None
    """Sent with every poll: the server's worker registry answers whether it is alive."""
    build: Optional[str] = None
    """Sent with every hosted poll: this host takes only the entities routed to its build."""

    def __post_init__(self) -> None:
        self._client = NativeClient(self.url, self.retry_for_ms, self.deployment, self.build)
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
                    self._client.poll_hosted_activation,
                    self.name,
                    list(self.types),
                    self.poll_wait_ms,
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
        if not release:
            # As a dying process: the inbox polls' connections close, so the
            # server hands the leases over at once (a live owner's token
            # would still be fenced).
            self._client.abort_polls()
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
            ctx = HostedContext(
                self,
                act,
                snap["state"] if snap else None,
                snap["schema"] if snap else None,
            )
            if r["version"] != ctx.version:
                raise RuntimeError(f"{key}: rehydration at v{r['version']}, activation at v{ctx.version}")
            self._log("owned", entity=key, version=ctx.version, items=len(act["items"]))
            renew = asyncio.create_task(self._renew(ctx))
            failure: Optional[BaseException] = None
            work: "asyncio.Task[None]" = asyncio.create_task(self.run_entity(ctx))
            self._works[key] = work
            try:
                done, _ = await asyncio.wait({work, renew}, return_when=asyncio.FIRST_COMPLETED)
                if renew in done and not work.done():
                    # The lease is gone: fence the owner's code off.
                    work.cancel()
                await asyncio.gather(work, return_exceptions=True)
                if work.done() and not work.cancelled() and work.exception() is not None:
                    failure = work.exception()
                    self._log("run_failed", entity=key, error=repr(failure))
            finally:
                renew.cancel()
                await asyncio.gather(renew, return_exceptions=True)
            if failure is not None and not ctx.ended and not ctx.lost.is_set():
                # Retried after a backoff, paused once out of retries.
                try:
                    await self._call(self._client.fail_activation, ty, id, ctx.token, repr(failure)[:2000])
                except DurableError:
                    pass
            elif not ctx.ended and not ctx.lost.is_set() and getattr(self, "_release_on_exit", True):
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
                    self._client.poll_inbox,
                    ctx.type,
                    ctx.id,
                    ctx.token,
                    ctx._delivered,
                    self.renew_wait_ms,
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
            batch = json.loads(raw)
            ctx._follow_clock(batch.get("now_ms"))
            ctx.move_to = batch.get("move_to")
            for item in batch["items"]:
                if item["seq"] > ctx._delivered:
                    ctx._delivered = item["seq"]
                    ctx._queue.put_nowait(_item(item))
