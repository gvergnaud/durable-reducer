"""Entities in Python: typed handlers and the pure reducer loop.

    class State(TypedDict):
        count: int

    class Add(TypedDict):
        n: int

    counter = Entity[State]("counter", initial=lambda: {"count": 0})

    @counter.action
    def add(s: State, p: Add, fx: Fx) -> State:
        fx.run(save({"count": s["count"] + p["n"]}), on_ok=saved)
        return {**s, "count": s["count"] + p["n"]}

    @counter.effect
    async def save(input: SaveInput, ctx: EffectContext) -> Saved: ...

Calling a declared action, update or effect builds a typed message:
``add({"n": 1})``, ``get(None)``, ``save({"count": 1})``. That is how a type
checker (mypy or pyright) checks every payload, and the routing: ``on_ok``
must be an action whose payload is the effect's output, ``on_err`` one whose
payload is an ``EffectFailure`` of its input.

The state must be plain JSON values (dict, list, str, int, float, bool,
None): it is rebuilt from a JSON snapshot on another worker, and a tuple
would come back as a list.
"""

from __future__ import annotations

import inspect
import json
from dataclasses import dataclass
from typing import (
    Any,
    Awaitable,
    Callable,
    Dict,
    Generic,
    List,
    Mapping,
    Optional,
    Tuple,
    TypedDict,
    TypeVar,
    Union,
    overload,
)

S = TypeVar("S")
P = TypeVar("P")
I = TypeVar("I")
O = TypeVar("O")


class EffectFailure(TypedDict, Generic[I]):
    """The payload of an effect's ``on_err`` action, once it gave up."""

    error: str
    attempts: int
    input: I


class NonRetryableError(Exception):
    """Raise it from an effect to give up at once (no retry)."""


class Action(Generic[S, P]):
    """An action of an entity: a handler ``(state, payload, fx) -> state``."""

    def __init__(self, entity: "Entity[S]", name: str, fn: Callable[[S, Any, "Fx"], S]) -> None:
        self.entity = entity
        self.name = name
        self.fn = fn

    def __call__(self, payload: P) -> "ActionMsg":
        """The typed message ``{type, payload}``: send it, schedule it, or
        hand it to another entity. (The handler itself is ``self.fn``.)"""
        return ActionMsg(self.entity.type, self.name, payload)

    def __repr__(self) -> str:
        return f"Action({self.entity.type}.{self.name})"


@dataclass(frozen=True)
class ActionMsg:
    """An action with its payload, built by calling an ``Action``."""

    entity_type: str
    name: str
    payload: Any


class Update(Generic[S, I, O]):
    """An update: a handler ``(state, input, fx) -> (state, result)``; the
    caller gets the result once the transition is durable."""

    def __init__(self, entity: "Entity[S]", name: str, fn: Callable[[S, Any, "Fx"], Tuple[S, Any]]) -> None:
        self.entity = entity
        self.name = name
        self.fn = fn

    def __call__(self, input: I) -> "UpdateCall[O]":
        """The typed request: ``client.entity(...).update(get(input))``
        returns an ``O``. (The handler itself is ``self.fn``.)"""
        return UpdateCall(self.entity.type, self.name, input)

    def __repr__(self) -> str:
        return f"Update({self.entity.type}.{self.name})"


@dataclass(frozen=True)
class UpdateCall(Generic[O]):
    """An update with its input, built by calling an ``Update``."""

    entity_type: str
    name: str
    input: Any


@dataclass(frozen=True)
class EffectContext:
    """What an effect handler knows about its run."""

    idempotency_key: str
    """Stable across attempts (``{entity}/{version}/{index}``): dedupe on it."""
    attempt: int
    entity_type: str
    entity_id: str
    _heartbeat: Callable[[], Awaitable[None]]

    async def heartbeat(self) -> None:
        """Push the deadline back. The worker also does it on its own while the
        handler runs, so ``timeout_ms`` acts as a heartbeat timeout."""
        await self._heartbeat()


class Effect(Generic[I, O]):
    """An effect of an entity: runs on a worker after the transition commits,
    at least once; its result comes back as an action."""

    def __init__(self, entity: "Entity[Any]", name: str, fn: Callable[[Any, EffectContext], Any]) -> None:
        self.entity = entity
        self.name = name
        self.fn = fn
        self.is_async = inspect.iscoroutinefunction(fn)

    def __call__(self, input: I) -> "EffectCall[I, O]":
        """The typed request for ``fx.run``. (The handler itself is ``self.fn``.)"""
        return EffectCall(self.entity.type, self.name, input)

    def __repr__(self) -> str:
        return f"Effect({self.entity.type}.{self.name})"


@dataclass(frozen=True)
class EffectCall(Generic[I, O]):
    """An effect with its input, built by calling an ``Effect``."""

    entity_type: str
    name: str
    input: Any


ActionFn = Callable[[S, P, "Fx"], S]
UpdateFn = Callable[[S, I, "Fx"], Tuple[S, O]]


class Entity(Generic[S]):
    """An entity type: its initial state, actions, updates and effects.

    ``schema`` is the version of the state's shape, stored with each
    snapshot; ``migrations[n]`` turns a schema ``n`` state into ``n + 1``.
    """

    def __init__(
        self,
        type: str,
        *,
        initial: Callable[[], S],
        schema: int = 1,
        migrations: Optional[Mapping[int, Callable[[Any], Any]]] = None,
    ) -> None:
        if not type or "/" in type:
            raise ValueError(f"bad entity type {type!r}")
        self.type = type
        self.initial = initial
        self.schema = schema
        self.migrations: Dict[int, Callable[[Any], Any]] = dict(migrations or {})
        self.actions: Dict[str, Action[S, Any]] = {}
        self.updates: Dict[str, Update[S, Any, Any]] = {}
        self.effects: Dict[str, Effect[Any, Any]] = {}

    def _name(self, kind: str, name: str, table: Mapping[str, Any]) -> str:
        if name in table:
            raise ValueError(f"{self.type}: {kind} {name!r} is defined twice")
        return name

    @overload
    def action(self, fn: ActionFn[S, P], /) -> Action[S, P]: ...
    @overload
    def action(self, /, *, name: str) -> Callable[[ActionFn[S, P]], Action[S, P]]: ...

    def action(self, fn: Any = None, /, *, name: Optional[str] = None) -> Any:
        """Declare an action handler. Its name is the function's, or ``name``
        (to match actions sent by other languages, like ``userMessage``)."""

        def make(f: Any) -> Action[S, Any]:
            a: Action[S, Any] = Action(self, self._name("action", name or f.__name__, self.actions), f)
            self.actions[a.name] = a
            return a

        return make(fn) if fn is not None else make

    @overload
    def update(self, fn: UpdateFn[S, I, O], /) -> Update[S, I, O]: ...
    @overload
    def update(self, /, *, name: str) -> Callable[[UpdateFn[S, I, O]], Update[S, I, O]]: ...

    def update(self, fn: Any = None, /, *, name: Optional[str] = None) -> Any:
        """Declare an update handler: it returns ``(new_state, result)``; raise
        to reject the update (no state change, the caller gets the error)."""

        def make(f: Any) -> Update[S, Any, Any]:
            u: Update[S, Any, Any] = Update(self, self._name("update", name or f.__name__, self.updates), f)
            self.updates[u.name] = u
            return u

        return make(fn) if fn is not None else make

    @overload
    def effect(self, fn: Callable[[I, EffectContext], Awaitable[O]], /) -> Effect[I, O]: ...
    @overload
    def effect(self, fn: Callable[[I, EffectContext], O], /) -> Effect[I, O]: ...
    @overload
    def effect(self, /, *, name: str) -> Callable[[Callable[[I, EffectContext], Union[Awaitable[O], O]]], Effect[I, O]]: ...

    def effect(self, fn: Any = None, /, *, name: Optional[str] = None) -> Any:
        """Declare an effect handler, async or not. Raise to fail the attempt
        (retried with backoff), ``NonRetryableError`` to give up at once."""

        def make(f: Any) -> Effect[Any, Any]:
            e: Effect[Any, Any] = Effect(self, self._name("effect", name or f.__name__, self.effects), f)
            self.effects[e.name] = e
            return e

        return make(fn) if fn is not None else make

    def __repr__(self) -> str:
        return f"Entity({self.type!r})"


_DEFAULT_RETRY = {"max_attempts": 5, "initial_backoff_ms": 200, "max_backoff_ms": 30_000}
_DEFAULT_TIMEOUT_MS = 30_000


class Fx:
    """What a handler asks for besides the new state. Collected, not run: the
    effects run after the transition commits."""

    def __init__(self, entity_type: str, entity_id: str) -> None:
        self.entity_type = entity_type
        self.entity_id = entity_id
        self._effects: List[Dict[str, Any]] = []
        self._timers: List[Dict[str, Any]] = []
        self._cancels: List[str] = []
        self._sends: List[Dict[str, Any]] = []

    def run(
        self,
        call: EffectCall[I, O],
        *,
        on_ok: Optional[Action[Any, O]] = None,
        on_err: Optional[Action[Any, EffectFailure[I]]] = None,
        max_attempts: Optional[int] = None,
        initial_backoff_ms: Optional[int] = None,
        max_backoff_ms: Optional[int] = None,
        timeout_ms: Optional[int] = None,
    ) -> None:
        """Run an effect after this transition commits (at least once, with
        retries and backoff): ``fx.run(save({...}), on_ok=saved)``. ``on_ok``
        gets its output, ``on_err`` an ``EffectFailure`` when it gives up."""
        if call.entity_type != self.entity_type:
            raise ValueError(f"effect {call.name} belongs to {call.entity_type}, not {self.entity_type}")
        spec: Dict[str, Any] = {"name": call.name, "input": call.input}
        if on_ok is not None:
            spec["on_ok"] = on_ok.name
        if on_err is not None:
            spec["on_err"] = on_err.name
        spec["retry"] = {
            "max_attempts": max_attempts or _DEFAULT_RETRY["max_attempts"],
            "initial_backoff_ms": initial_backoff_ms or _DEFAULT_RETRY["initial_backoff_ms"],
            "max_backoff_ms": max_backoff_ms or _DEFAULT_RETRY["max_backoff_ms"],
        }
        spec["timeout_ms"] = timeout_ms or _DEFAULT_TIMEOUT_MS
        self._effects.append(spec)

    def after(self, key: str, ms: int, msg: ActionMsg) -> None:
        """A durable timer: append ``msg`` to this entity after ``ms``
        (``fx.after("remind", 60_000, remind({}))``). The same key replaces a
        pending timer."""
        if msg.entity_type != self.entity_type:
            raise ValueError(f"a timer's action must be one of {self.entity_type}'s, not {msg.entity_type}'s")
        self._timers.append({"key": key, "after_ms": max(0, int(ms)), "action": {"type": msg.name, "payload": msg.payload}})

    def cancel(self, key: str) -> None:
        self._cancels.append(key)

    def send(self, msg: ActionMsg, *, to: str) -> None:
        """Send ``msg`` to entity ``(its type, to)``, exactly once, with this
        commit: ``fx.send(deposit({...}), to="frank")``."""
        self._sends.append(
            {"to": {"type": msg.entity_type, "id": to}, "action": {"type": msg.name, "payload": msg.payload}}
        )


def outcome_json(outcome: Dict[str, Any]) -> str:
    """The JSON of an outcome, as sent in a commit."""
    return json.dumps(outcome, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def outcome_digest_json(outcome: Dict[str, Any]) -> str:
    """The canonical JSON of an outcome (sorted keys): what is hashed at commit
    and on replay. Sorting makes the hash blind to key order, which may differ
    between a live state and one rebuilt from JSON."""
    return json.dumps(outcome, separators=(",", ":"), ensure_ascii=False, allow_nan=False, sort_keys=True)


def apply_batch(
    entity: Entity[Any], entity_id: str, state: Any, items: List[Dict[str, Any]]
) -> Tuple[Any, Dict[str, Any]]:
    """Run the reducer over a batch of inbox items. A handler that raises
    leaves the state as it was before that item: the item is recorded as
    rejected, or the update answered with the error."""
    outcome: Dict[str, Any] = {
        "effects": [],
        "timers": [],
        "cancel_timers": [],
        "sends": [],
        "update_results": [],
        "rejected": [],
    }
    for item in items:
        fx = Fx(entity.type, entity_id)
        name = item["action"]["type"]
        payload = item["action"].get("payload")
        update_id = item.get("update_id")
        if update_id is not None:
            try:
                u = entity.updates.get(name)
                if u is None:
                    raise LookupError(f"no update handler for {name}")
                state, result = u.fn(state, payload, fx)
                outcome["update_results"].append({"update_id": update_id, "status": "ok", "result": result})
                _merge(outcome, fx)
            except Exception as e:  # noqa: BLE001 - a handler error is data
                outcome["update_results"].append({"update_id": update_id, "status": "err", "error": _message(e)})
        else:
            try:
                a = entity.actions.get(name)
                if a is None:
                    raise LookupError(f"no action handler for {name}")
                state = a.fn(state, payload, fx)
                _merge(outcome, fx)
            except Exception as e:  # noqa: BLE001
                outcome["rejected"].append({"seq": item["seq"], "error": _message(e)})
    return state, outcome


def _message(e: BaseException) -> str:
    return str(e) or type(e).__name__


def _merge(outcome: Dict[str, Any], fx: Fx) -> None:
    outcome["effects"].extend(fx._effects)
    outcome["timers"].extend(fx._timers)
    outcome["cancel_timers"].extend(fx._cancels)
    outcome["sends"].extend(fx._sends)


def migrate(entity: Entity[Any], state: Any, from_schema: int) -> Any:
    """Bring a snapshot's state up to the entity's schema."""
    if from_schema > entity.schema:
        raise RuntimeError(
            f"{entity.type}: snapshot schema {from_schema} is newer than this worker's ({entity.schema})"
        )
    for v in range(from_schema, entity.schema):
        step = entity.migrations.get(v)
        if step is None:
            raise RuntimeError(f"{entity.type}: no migration from schema {v} to {v + 1}")
        state = step(state)
    return state
