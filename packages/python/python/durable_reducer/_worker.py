"""A Python worker: polls activations for its entity types, runs the reducer
on the state it keeps in memory, commits; polls effects, runs their handlers,
reports the results. The server owns durability: a worker can die anytime.

    worker = Worker(url, entities=[counter])
    asyncio.run(worker.run())          # until worker.stop()
    # or, in a script: worker.run_forever()  (SIGTERM stops it gracefully)
"""

from __future__ import annotations

import asyncio
import json
import signal
import time
import uuid
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence, TypeVar

from ._entity import EffectContext, Entity, NonRetryableError, apply_batch, migrate, outcome_digest_json, outcome_json
from ._native import DurableError, NativeClient, hash as native_hash

T = TypeVar("T")


class NonDeterminismError(Exception):
    """Replaying the log gave a different outcome than the one committed: the
    reducer changed or is not pure. The worker blocks the entity."""


@dataclass
class WorkerStats:
    activations: int = 0
    commits: int = 0
    rejected_commits: int = 0
    cache_hits: int = 0
    rehydrations: int = 0
    replayed_transitions: int = 0
    snapshots_sent: int = 0
    effects_run: int = 0
    effects_failed: int = 0
    eager_effects: int = 0
    """Effects this worker's own commits claimed and it ran with no dispatch hop."""
    eager_activations: int = 0
    """Effect results this worker applied itself, on the lease its completion got back."""
    nondeterminism: int = 0
    idle_evictions: int = 0
    """States dropped from the cache after ``cache_idle_ms`` without an activation (each handed over as a
    snapshot first, so the next activation replays nothing)."""


@dataclass
class _Cached:
    version: int
    state: Any
    touched: float = field(default_factory=time.monotonic)


def _code(e: BaseException) -> str:
    if isinstance(e, DurableError) and e.args:
        return str(e.args[0])
    return "unknown"


@dataclass
class Worker:
    url: str
    entities: Sequence[Entity[Any]]
    name: str = field(default_factory=lambda: f"py-worker-{uuid.uuid4().hex[:8]}")
    reducer_concurrency: int = 4
    effect_concurrency: int = 8
    poll_wait_ms: int = 5_000
    """Long-poll duration. Shorter means a faster ``stop()``."""
    retry_for_ms: int = 30_000
    max_cached_entities: int = 10_000
    cache_idle_ms: int = 300_000
    """An entity with no activation for this long leaves the cache (its state handed to the server as a snapshot
    first): one that sleeps on a timer for days holds no memory while it waits, and wakes from its snapshot."""
    log: Optional[Callable[[str, Dict[str, Any]], None]] = None
    eager: bool = True
    """Run the effects of this worker's own commits at once, and apply their results on the lease the completion
    gets back, instead of waiting for the server to dispatch each (Temporal's eager activities). The effects stay in
    the durable outbox: one this worker never completes is retried by any worker at its deadline."""

    def __post_init__(self) -> None:
        self.stats = WorkerStats()
        self._eager: "set[asyncio.Task[None]]" = set()
        self._eager_slots = asyncio.Semaphore(self.effect_concurrency)
        self._client = NativeClient(self.url, self.retry_for_ms)
        self._defs: Dict[str, Entity[Any]] = {e.type: e for e in self.entities}
        self._effect_types = [e.type for e in self.entities if e.effects]
        self._cache: "OrderedDict[str, _Cached]" = OrderedDict()
        self._running = False
        self._tasks: List["asyncio.Task[None]"] = []
        # Long polls hold a thread each (the native call releases the GIL).
        self._pool = ThreadPoolExecutor(
            max_workers=self.reducer_concurrency + 2 * self.effect_concurrency + 4,
            thread_name_prefix=f"durable-{self.name}",
        )

    async def _call(self, fn: Callable[..., T], *args: Any) -> T:
        return await asyncio.get_running_loop().run_in_executor(self._pool, fn, *args)

    def _log(self, event: str, **detail: Any) -> None:
        if self.log:
            self.log(event, {"worker": self.name, **detail})

    # --- lifecycle ------------------------------------------------------------

    async def run(self) -> None:
        """Poll and work until ``stop()``."""
        self._running = True
        self._stopped = asyncio.Event()
        self._tasks = [asyncio.create_task(self._loop(self._poll_activation)) for _ in range(self.reducer_concurrency)]
        if self._effect_types:
            self._tasks += [asyncio.create_task(self._loop(self._poll_effect)) for _ in range(self.effect_concurrency)]
        await asyncio.gather(*self._tasks)
        # Return only once stop() is done (its snapshots need this loop).
        await self._stopped.wait()

    async def stop(self, *, snapshot: bool = True) -> None:
        """Stop polling, finish what is in flight, then (by default) hand the
        server a snapshot of every state held in memory, so the next worker
        replays nothing (deploys, scale-down)."""
        self._running = False
        try:
            await self._stop(snapshot)
        finally:
            if hasattr(self, "_stopped"):
                self._stopped.set()

    async def _stop(self, snapshot: bool) -> None:
        await asyncio.gather(*self._tasks, *self._eager, return_exceptions=True)
        self._tasks = []
        if snapshot:
            for key, cached in list(self._cache.items()):
                await self._hand_over(key, cached)
        self._cache.clear()

    def run_forever(self) -> None:
        """Run in this thread until SIGTERM or SIGINT, then stop gracefully."""

        async def main() -> None:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(sig, lambda: asyncio.ensure_future(self.stop()))
            await self.run()

        asyncio.run(main())

    async def _loop(self, once: Callable[[], Awaitable[None]]) -> None:
        backoff = 0.05
        while self._running:
            try:
                await once()
                backoff = 0.05
            except Exception as e:  # noqa: BLE001 - a loop must survive
                self._log("loop_error", error=repr(e))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 2.0)

    # --- activations --------------------------------------------------------

    async def _poll_activation(self) -> None:
        raw = await self._call(self._client.poll_activation, self.name, list(self._defs), self.poll_wait_ms)
        if raw is not None:
            await self._activate(json.loads(raw))
        await self._evict_idle()

    @property
    def cached_entities(self) -> List[str]:
        """The ``type/id`` of each state held in memory."""
        return list(self._cache)

    async def _evict_idle(self) -> None:
        """Drop the states no activation touched for ``cache_idle_ms``, oldest first (the cache is in touch
        order), each handed to the server as a snapshot first."""
        horizon = time.monotonic() - self.cache_idle_ms / 1000
        while self._cache:
            key, cached = next(iter(self._cache.items()))
            if cached.touched > horizon:
                return
            del self._cache[key]
            self.stats.idle_evictions += 1
            await self._hand_over(key, cached)

    async def _hand_over(self, key: str, cached: _Cached) -> None:
        """Give the server this state as a snapshot, so the next activation, here or elsewhere, replays nothing."""
        ty, _, id = key.partition("/")
        entity = self._defs.get(ty)
        if entity is None or cached.version == 0:
            return
        try:
            stored = await self._call(
                self._client.snapshot, ty, id, cached.version, entity.schema, json.dumps(cached.state)
            )
            if stored:
                self.stats.snapshots_sent += 1
        except DurableError:
            pass  # the entity moved on: its newer owner has the state

    async def _activate(self, act: Dict[str, Any]) -> None:
        self.stats.activations += 1
        ty, id = act["entity"]["type"], act["entity"]["id"]
        entity = self._defs.get(ty)
        if entity is None:
            return  # not ours: the lease expires
        key = f"{ty}/{id}"
        cached = self._cache.get(key)
        if cached is not None and cached.version == act["version"]:
            self.stats.cache_hits += 1
            state = cached.state
        else:
            try:
                state = await self._rehydrate(entity, act)
            except NonDeterminismError as e:
                self.stats.nondeterminism += 1
                self._log("nondeterminism", entity=key, error=str(e))
                try:
                    await self._call(self._client.block, ty, id, str(e))
                except DurableError:
                    pass
                return

        next_state, outcome = apply_batch(entity, id, state, act["items"])
        body = outcome_json(outcome)
        snapshot = ""
        if act["snapshot_required"]:
            snapshot = f',"state":{{"schema":{entity.schema},"state":{json.dumps(next_state, separators=(",", ":"))}}}'
        eager = ""
        if self.eager and entity.effects:
            eager = f',"eager":{json.dumps({"worker": self.name, "types": self._effect_types})}'
        request = (
            f'{{"entity":{json.dumps(act["entity"])},"token":{act["token"]},"base_version":{act["version"]},'
            f'"through_seq":{act["through_seq"]},"outcome":{body},"outcome_hash":"{native_hash(outcome_digest_json(outcome))}"{snapshot}{eager}}}'
        )
        try:
            reply = json.loads(await self._call(self._client.commit, request))
        except DurableError as e:
            self.stats.rejected_commits += 1
            self._log("commit_rejected", entity=key, code=_code(e), error=str(e))
            current = self._cache.get(key)
            if current is not None and current.version == act["version"]:
                del self._cache[key]
            return
        self.stats.commits += 1
        if act["snapshot_required"]:
            self.stats.snapshots_sent += 1
        current = self._cache.get(key)
        if current is None or current.version < reply["version"]:
            self._cache.pop(key, None)
            self._cache[key] = _Cached(reply["version"], next_state)
            while len(self._cache) > self.max_cached_entities:
                self._cache.popitem(last=False)
        self._start_eager(reply.get("effects") or [])

    async def _rehydrate(self, entity: Entity[Any], act: Dict[str, Any]) -> Any:
        """Snapshot + log since, replayed; every replayed outcome must hash the
        same as the committed one."""
        ty, id = act["entity"]["type"], act["entity"]["id"]
        r = json.loads(await self._call(self._client.rehydrate, ty, id))
        if r["version"] != act["version"]:
            raise RuntimeError(f"rehydration at v{r['version']}, activation at v{act['version']}")
        self.stats.rehydrations += 1
        snap = r.get("snapshot")
        state = migrate(entity, snap["state"], snap["schema"]) if snap else entity.initial()
        for entry in r["log"]:
            state, outcome = apply_batch(entity, id, state, entry["items"])
            if native_hash(outcome_digest_json(outcome)) != entry["outcome_hash"]:
                raise NonDeterminismError(
                    f"replay of {ty}/{id} v{entry['version']} produced a different outcome "
                    "(the reducer changed or is not pure)"
                )
            self.stats.replayed_transitions += 1
        return state

    # --- effects ------------------------------------------------------------

    async def _poll_effect(self) -> None:
        raw = await self._call(self._client.poll_effect, self.name, self._effect_types, self.poll_wait_ms)
        if raw is None:
            return
        await self._run_effect(json.loads(raw))

    def _start_eager(self, tasks: List[Dict[str, Any]]) -> None:
        """Run the effects a commit of this worker claimed (eager), in the background."""
        for task in tasks:
            self.stats.eager_effects += 1
            running = asyncio.create_task(self._run_eager(task))
            self._eager.add(running)
            running.add_done_callback(self._eager.discard)

    async def _run_eager(self, task: Dict[str, Any]) -> None:
        async with self._eager_slots:
            try:
                await self._run_effect(task)
            except Exception as e:  # noqa: BLE001 - the effect's deadline brings it back
                self._log("eager_effect_error", effect_id=task["effect_id"], error=repr(e))

    async def _run_effect(self, task: Dict[str, Any]) -> None:
        self.stats.effects_run += 1
        entity = self._defs.get(task["entity"]["type"])
        effect = entity.effects.get(task["name"]) if entity else None
        effect_id, attempt = task["effect_id"], task["attempt"]

        async def heartbeat() -> None:
            await self._call(self._client.heartbeat_effect, effect_id, attempt)

        async def keep_alive() -> None:
            every = max(0.5, (task["deadline"] - time.time() * 1000) / 3000)
            while True:
                await asyncio.sleep(every)
                try:
                    await heartbeat()
                except DurableError:
                    pass

        beat = asyncio.create_task(keep_alive())
        try:
            if effect is None:
                raise NonRetryableError(f"no handler for effect {task['entity']['type']}.{task['name']}")
            ctx = EffectContext(
                idempotency_key=effect_id,
                attempt=attempt,
                entity_type=task["entity"]["type"],
                entity_id=task["entity"]["id"],
                _heartbeat=heartbeat,
            )
            if effect.is_async:
                output = await effect.fn(task["input"], ctx)
            else:
                output = await self._call(effect.fn, task["input"], ctx)
            result: Dict[str, Any] = {"status": "ok", "output": output}
        except Exception as e:  # noqa: BLE001 - an effect error is data
            self.stats.effects_failed += 1
            result = {
                "status": "err",
                "error": str(e) or type(e).__name__,
                "retryable": not isinstance(e, NonRetryableError),
            }
        finally:
            beat.cancel()
        if not self.eager:
            await self._call(self._client.complete_effect, effect_id, attempt, json.dumps(result))
            return
        # Eager: when the result makes the entity ready and nobody leases it, the lease comes back
        # in the same call and this worker applies the result itself, with no dispatch hop.
        reply = json.loads(
            await self._call(
                self._client.complete_effect_eager, effect_id, attempt, json.dumps(result), self.name, list(self._defs)
            )
        )
        if reply.get("activation") is not None:
            self.stats.eager_activations += 1
            await self._activate(reply["activation"])
