"""Type tests, checked by mypy --strict --warn-unused-ignores (test_types.py).
Each ``# type: ignore[...]`` marks code the type checker must refuse: if it
stopped being an error, the unused ignore fails the check."""

from __future__ import annotations

from typing import TypedDict

from durable_reducer import Client, EffectContext, EffectFailure, Entity, Fx


class State(TypedDict):
    count: int
    saved: list[str]


class Add(TypedDict):
    n: int


class SaveInput(TypedDict):
    count: int


class Saved(TypedDict):
    at: str


counter = Entity[State]("counter", initial=lambda: {"count": 0, "saved": []})


@counter.action
def add(s: State, p: Add, fx: Fx) -> State:
    return {**s, "count": s["count"] + p["n"]}


@counter.action
def saved(s: State, p: Saved, fx: Fx) -> State:
    return {**s, "saved": [*s["saved"], p["at"]]}


@counter.action
def save_failed(s: State, p: EffectFailure[SaveInput], fx: Fx) -> State:
    return s


@counter.update
def get(s: State, _: None, fx: Fx) -> tuple[State, int]:
    return s, s["count"]


@counter.effect
async def save(input: SaveInput, ctx: EffectContext) -> Saved:
    return {"at": ctx.idempotency_key}


@counter.action  # type: ignore[arg-type]
def wrong_state(s: int, p: Add, fx: Fx) -> int:
    return s


def handler_side(s: State, p: Add, fx: Fx) -> None:
    # What is right type-checks.
    fx.run(save({"count": s["count"] + p["n"]}), on_ok=saved, on_err=save_failed)
    fx.after("tick", 1_000, add({"n": 0}))
    fx.send(add({"n": 1}), to="other")
    # What is wrong does not.
    p["m"]  # type: ignore[typeddict-item]
    save({"count": "one"})  # type: ignore[typeddict-item]
    add({"m": 0})  # type: ignore[typeddict-item]
    fx.run(save({"count": 1}), on_ok=add)  # type: ignore[misc]
    fx.run(save({"count": 1}), on_err=saved)  # type: ignore[arg-type]
    fx.after("tick", 1_000, get(None))  # type: ignore[arg-type]


def client_side(client: Client) -> None:
    c = client.entity(counter, "c1")
    c.send(add({"n": 1}))
    c.send(add({"n": "1"}))  # type: ignore[typeddict-item]
    n: int = c.update(get(None))
    s: str = c.update(get(None))  # type: ignore[assignment]
    c.send(get(None))  # type: ignore[call-overload]
    c.send("deposit", {"untyped": True})  # names stay available (other languages)
    print(n, s)
