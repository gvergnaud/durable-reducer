"""Python client for durable-reducer.

    from durable_reducer import Client

    client = Client("http://127.0.0.1:7233")
    bot = client.entity("bot", "gabriel")
    bot.send("userMessage", {"text": "hello"})
    status = bot.update("status", {})

The transport, the retries with backoff (while the server restarts) and the
idempotency keys live in Rust (PyO3); this module is the Python API.
``AsyncClient`` is the same API for asyncio.
"""

from __future__ import annotations

import asyncio
import functools
import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, TypedDict, TypeVar, Union, cast, overload

from ._entity import ActionMsg, Entity, UpdateCall

from ._native import DurableError as _NativeDurableError
from ._native import NativeClient, NativeDevServer

__all__ = [
    "AsyncClient",
    "AsyncEntityHandle",
    "Client",
    "DevServer",
    "DurableError",
    "EntityHandle",
    "SendResult",
    "UpdatePending",
    "UpdateRejected",
]

DurableError = _NativeDurableError
"""A server or client error. ``err.args == (code, message)``; codes include
``unavailable`` (the server stayed down for the whole retry window),
``invalid``, ``blocked``, ``not_found``."""


class UpdateRejected(Exception):
    """The update's handler threw: no state change. The message is its error."""


class UpdatePending(Exception):
    """The update is durable but not done yet. Call again with the same
    ``update_id`` to wait for (and get) its one result."""

    def __init__(self, update_id: str) -> None:
        super().__init__(f"update {update_id} is durable but still pending; call again with this update_id")
        self.update_id = update_id


class SendResult(TypedDict):
    seq: int
    duplicate: bool


P = TypeVar("P")
I = TypeVar("I")
O = TypeVar("O")


def _action(name: str, payload: Any) -> str:
    return json.dumps({"type": name, "payload": payload})


class EntityHandle:
    """One entity: ``(type, id)``."""

    def __init__(self, native: NativeClient, type: str, id: str) -> None:
        self._native = native
        self.type = type
        self.id = id

    @overload
    def send(self, msg: ActionMsg, /, *, idempotency_key: Optional[str] = None) -> SendResult: ...
    @overload
    def send(self, name: str, payload: Any = None, /, *, idempotency_key: Optional[str] = None) -> SendResult: ...

    def send(self, action: Any, payload: Any = None, /, *, idempotency_key: Optional[str] = None) -> SendResult:
        """Append an action to the entity's inbox; returns once it is durable.

        Pass a typed message (``add({"n": 1})``) or an action name and its
        payload (untyped, e.g. for entities written in another language). Retries inside this call are always
        safe. Pass ``idempotency_key`` to make retries across calls or
        processes safe too: the same key is enqueued once (``duplicate`` is
        then True).
        """
        if isinstance(action, ActionMsg):
            action, payload = action.name, action.payload
        raw = self._native.send(self.type, self.id, _action(action, payload), idempotency_key)
        return cast(SendResult, json.loads(raw))

    @overload
    def update(self, call: UpdateCall[O], /, *, update_id: Optional[str] = None, timeout_ms: int = 60_000) -> O: ...
    @overload
    def update(
        self, name: str, input: Any = None, /, *, update_id: Optional[str] = None, timeout_ms: int = 60_000
    ) -> Any: ...

    def update(
        self,
        update: Any,
        input: Any = None,
        /,
        *,
        update_id: Optional[str] = None,
        timeout_ms: int = 60_000,
    ) -> Any:
        """Run an update and return its handler's result, once the transition
        that ran it is durable.

        The update is registered durably first. The same ``update_id`` always
        means the same update: calling again (after a timeout, a crash) waits
        for and returns the same result, never runs it twice.

        Raises ``UpdateRejected`` if the handler threw, ``UpdatePending`` if
        ``timeout_ms`` passed before a worker ran it.
        """
        update_id = update_id or uuid.uuid4().hex
        if isinstance(update, UpdateCall):
            update, input = update.name, update.input
        body = _action(update, input)
        deadline = time.monotonic() + timeout_ms / 1000
        while True:
            wait_ms = max(0, min(int((deadline - time.monotonic()) * 1000), 20_000))
            reply = json.loads(self._native.update_once(self.type, self.id, body, update_id, wait_ms))
            if reply["state"] == "done":
                outcome = reply["outcome"]
                if outcome["status"] == "err":
                    raise UpdateRejected(outcome["error"])
                return outcome["result"]
            if time.monotonic() >= deadline:
                raise UpdatePending(update_id)

    def inspect(self) -> Optional[Dict[str, Any]]:
        """The server's view: version, inbox, snapshot, outbox, timers."""
        raw = self._native.entity(self.type, self.id)
        return None if raw is None else json.loads(raw)

    def journal(self) -> List[Dict[str, Any]]:
        """The recent history of the entity, for debugging."""
        return cast(List[Dict[str, Any]], json.loads(self._native.journal(self.type, self.id)))

    def unblock(self) -> None:
        """Resume an entity blocked after a non-determinism was detected."""
        self._native.unblock(self.type, self.id)

    # --- hosted entities ------------------------------------------------------

    def status(self) -> Optional[Dict[str, Any]]:
        """``{version, active, leased, inbox_len, ended?}``, or None if unknown.
        ``ended``: ``{status: completed|failed|terminated, output, at, version}``."""
        raw = self._native.status(self.type, self.id)
        return None if raw is None else cast(Dict[str, Any], json.loads(raw))

    def terminate(self, reason: str = "") -> None:
        """End the entity from outside: its pending updates fail, its owner is fenced off."""
        self._native.terminate(self.type, self.id, reason)

    def resolve_promise(self, promise: str, value: Any = None) -> SendResult:
        """Resolve the entity's open promise ``promise`` (opened by a commit's ``promises``): ``value`` enters
        its inbox once, as a ``__promise__`` item, even while it is out of memory. Resolving it again enqueues
        nothing and answers the first seq with ``duplicate`` True."""
        raw = self._native.resolve_promise(self.type, self.id, promise, json.dumps(value))
        return cast(SendResult, json.loads(raw))

    def read_events(
        self, after: int = 0, *, include_ephemeral: bool = False, limit: int = 1000, wait_ms: int = 0
    ) -> Dict[str, Any]:
        """Events after cursor ``after``: ``{events: [{cursor, durable, at, data}], next,
        first_available, ended?}``. ``wait_ms``: wait for one, or for the end."""
        raw = self._native.read_events(self.type, self.id, after, include_ephemeral, limit, wait_ms)
        return cast(Dict[str, Any], json.loads(raw))

    def trim_events(self, upto: int) -> None:
        """The events through cursor ``upto`` were consumed: drop them."""
        self._native.trim_events(self.type, self.id, upto)

    def __repr__(self) -> str:
        return f"EntityHandle({self.type!r}, {self.id!r})"


class Client:
    """A client of a durable-reducer server.

    ``retry_for_ms``: how long each call keeps retrying while the server is
    unreachable or restarting.
    """

    def __init__(self, url: str, *, retry_for_ms: int = 30_000) -> None:
        self.url = url
        self._native = NativeClient(url, retry_for_ms)

    def entity(self, entity: Union[Entity[Any], str], id: str) -> EntityHandle:
        """A handle on entity ``(type, id)``; pass the ``Entity`` or its type name."""
        return EntityHandle(self._native, entity if isinstance(entity, str) else entity.type, id)

    def health(self) -> Dict[str, Any]:
        return cast(Dict[str, Any], json.loads(self._native.health()))

    def deployment_liveness(self, deployment: str) -> Dict[str, Any]:
        """Whether workers of ``deployment`` poll: ``{"state": "active" | "inactive" | "unknown" |
        "not_found", "last_seen_ms": ...}`` (workers announce it with ``Host(deployment=...)``)."""
        return cast(Dict[str, Any], json.loads(self._native.deployment_liveness(deployment)))


class AsyncEntityHandle:
    """``EntityHandle`` for asyncio: each call runs in a thread of its client's
    pool (the native call releases the GIL while it waits)."""

    def __init__(self, handle: EntityHandle, pool: Optional[ThreadPoolExecutor] = None) -> None:
        self._h = handle
        self._pool = pool
        self.type = handle.type
        self.id = handle.id

    async def _call(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        return await asyncio.get_running_loop().run_in_executor(self._pool, functools.partial(fn, *args, **kwargs))

    async def send(self, action: Any, payload: Any = None, /, *, idempotency_key: Optional[str] = None) -> SendResult:
        return cast(SendResult, await self._call(self._h.send, action, payload, idempotency_key=idempotency_key))

    async def update(
        self, update: Any, input: Any = None, /, *, update_id: Optional[str] = None, timeout_ms: int = 60_000
    ) -> Any:
        return await self._call(self._h.update, update, input, update_id=update_id, timeout_ms=timeout_ms)

    async def inspect(self) -> Optional[Dict[str, Any]]:
        return cast(Optional[Dict[str, Any]], await self._call(self._h.inspect))

    async def journal(self) -> List[Dict[str, Any]]:
        return cast(List[Dict[str, Any]], await self._call(self._h.journal))

    async def unblock(self) -> None:
        await self._call(self._h.unblock)

    async def status(self) -> Optional[Dict[str, Any]]:
        return cast(Optional[Dict[str, Any]], await self._call(self._h.status))

    async def terminate(self, reason: str = "") -> None:
        await self._call(self._h.terminate, reason)

    async def resolve_promise(self, promise: str, value: Any = None) -> SendResult:
        return cast(SendResult, await self._call(self._h.resolve_promise, promise, value))

    async def read_events(
        self, after: int = 0, *, include_ephemeral: bool = False, limit: int = 1000, wait_ms: int = 0
    ) -> Dict[str, Any]:
        return cast(
            Dict[str, Any],
            await self._call(
                self._h.read_events, after, include_ephemeral=include_ephemeral, limit=limit, wait_ms=wait_ms
            ),
        )

    async def trim_events(self, upto: int) -> None:
        await self._call(self._h.trim_events, upto)


class AsyncClient:
    """``Client`` for asyncio.

    Its calls run in a pool of its own, not in asyncio's default executor: a
    long poll (``read_events`` with ``wait_ms``, an ``update`` waiting for its
    answer) holds a thread while it waits, and a process that follows many
    entities would otherwise fill the default executor (``cpu_count + 4``
    threads) and stall every other ``to_thread`` call in it. ``max_calls``:
    the most calls in flight at once; a blocked thread costs only its stack.
    """

    def __init__(self, url: str, *, retry_for_ms: int = 30_000, max_calls: int = 512) -> None:
        self._client = Client(url, retry_for_ms=retry_for_ms)
        self._pool = ThreadPoolExecutor(max_workers=max_calls, thread_name_prefix="durable-client")
        self.url = url

    def entity(self, entity: Union[Entity[Any], str], id: str) -> AsyncEntityHandle:
        return AsyncEntityHandle(self._client.entity(entity, id), self._pool)

    async def deployment_liveness(self, deployment: str) -> Dict[str, Any]:
        return await asyncio.get_running_loop().run_in_executor(
            self._pool, self._client.deployment_liveness, deployment
        )


class DevServer:
    """The server inside this process, for development and tests::

        with DevServer.start("./data") as server:
            client = Client(server.url)
    """

    def __init__(self, native: NativeDevServer) -> None:
        self._native = native
        self.url: str = native.url
        self.recovered_records: int = native.recovered_records

    @classmethod
    def start(
        cls,
        data_dir: str,
        *,
        port: int = 0,
        snapshot_every: Optional[int] = None,
        lease_ttl_ms: Optional[int] = None,
        max_batch: Optional[int] = None,
        checkpoint_every: Optional[int] = None,
    ) -> "DevServer":
        return cls(
            NativeDevServer.start(data_dir, port, snapshot_every, lease_ttl_ms, max_batch, checkpoint_every)
        )

    @property
    def port(self) -> int:
        return int(self.url.rsplit(":", 1)[1])

    def stop(self) -> None:
        self._native.stop()

    def __enter__(self) -> "DevServer":
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()
