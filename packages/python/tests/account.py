"""An account entity written in Python, used by the tests (and run as a worker
process by the kill -9 test: ``python -m tests.account``)."""

from __future__ import annotations

import os
from typing import Any, Literal, Optional, TypedDict

from durable_reducer import EffectContext, EffectFailure, Entity, Fx, NonRetryableError, Worker

Mode = Literal["ok", "flaky", "broken"]


class State(TypedDict):
    balance: int
    history: list[str]
    receipts: list[str]
    failures: list[str]
    reminders: int


class Deposit(TypedDict, total=False):
    id: str
    amount: int
    receipt: bool
    remind_in_ms: int


class Transfer(TypedDict):
    id: str
    to: str
    amount: int


class PrintInput(TypedDict):
    id: str
    mode: Mode


class Printed(TypedDict):
    id: str
    printed_by: str


class Withdraw(TypedDict):
    amount: int


class Balance(TypedDict):
    balance: int


def initial() -> State:
    return {"balance": 0, "history": [], "receipts": [], "failures": [], "reminders": 0}


def make_account(schema: int = 1, migrations: Optional[dict[int, Any]] = None, double_deposits: bool = False) -> Entity[State]:
    """A fresh definition (tests build changed variants of it)."""
    account = Entity[State]("account", initial=initial, schema=schema, migrations=migrations)

    @account.action
    def deposit(s: State, p: Deposit, fx: Fx) -> State:
        if p.get("receipt") and not double_deposits:
            mode: Mode = "broken" if "broken" in p["id"] else "flaky" if "flaky" in p["id"] else "ok"
            fx.run(
                print_receipt({"id": p["id"], "mode": mode}),
                on_ok=receipt,
                on_err=receipt_failed,
                max_attempts=4,
                initial_backoff_ms=10,
                max_backoff_ms=50,
            )
        if "remind_in_ms" in p:
            fx.after("remind", p["remind_in_ms"], remind({}))
        amount = p["amount"] * (2 if double_deposits else 1)
        return {**s, "balance": s["balance"] + amount, "history": [*s["history"], p["id"]]}

    @account.action
    def transfer(s: State, p: Transfer, fx: Fx) -> State:
        fx.send(deposit({"id": f"{p['id']}>rx", "amount": p["amount"]}), to=p["to"])
        return {**s, "balance": s["balance"] - p["amount"], "history": [*s["history"], p["id"]]}

    @account.action
    def receipt(s: State, p: Printed, fx: Fx) -> State:
        return {**s, "receipts": [*s["receipts"], p["id"]]}

    @account.action
    def receipt_failed(s: State, p: EffectFailure[PrintInput], fx: Fx) -> State:
        return {**s, "failures": [*s["failures"], f"{p['input']['id']}:{p['attempts']}"]}

    @account.action
    def remind(s: State, p: dict[str, Any], fx: Fx) -> State:
        return {**s, "reminders": s["reminders"] + 1}

    @account.action
    def explode(s: State, p: dict[str, Any], fx: Fx) -> State:
        raise RuntimeError("kaboom")

    @account.update
    def balance(s: State, _: dict[str, Any], fx: Fx) -> tuple[State, int]:
        return s, s["balance"]

    @account.update
    def withdraw(s: State, p: Withdraw, fx: Fx) -> tuple[State, Balance]:
        if p["amount"] > s["balance"]:
            raise ValueError(f"insufficient funds: {s['balance']}")
        left = s["balance"] - p["amount"]
        return {**s, "balance": left}, {"balance": left}

    @account.update
    def snapshot_state(s: State, _: dict[str, Any], fx: Fx) -> tuple[State, State]:
        return s, s

    flaky_attempts: dict[str, int] = {}

    @account.effect
    async def print_receipt(p: PrintInput, ctx: EffectContext) -> Printed:
        if p["mode"] == "broken":
            raise NonRetryableError("printer on fire")
        if p["mode"] == "flaky":
            flaky_attempts[p["id"]] = flaky_attempts.get(p["id"], 0) + 1
            if flaky_attempts[p["id"]] < 3:
                raise RuntimeError(f"jammed (attempt {ctx.attempt})")
        return {"id": p["id"], "printed_by": ctx.idempotency_key}

    account.flaky_attempts = flaky_attempts  # type: ignore[attr-defined]
    return account


if __name__ == "__main__":
    Worker(
        os.environ["DURABLE_URL"],
        entities=[make_account()],
        name=os.environ.get("WORKER_NAME", "py-account-worker"),
        poll_wait_ms=300,
    ).run_forever()
