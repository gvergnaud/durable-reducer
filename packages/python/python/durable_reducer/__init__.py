"""durable-reducer for Python: write entities (reducers, updates, effects)
and run them on workers, or drive them from a client.

    from typing import TypedDict
    from durable_reducer import Entity, Fx, EffectContext, Worker, Client

    class State(TypedDict):
        count: int

    class Add(TypedDict):
        n: int

    counter = Entity[State]("counter", initial=lambda: {"count": 0})

    @counter.action
    def add(s: State, p: Add, fx: Fx) -> State:
        return {"count": s["count"] + p["n"]}

    @counter.update
    def get(s: State, _: None, fx: Fx) -> tuple[State, int]:
        return s, s["count"]

    Worker(url, entities=[counter]).run_forever()        # a worker process
    Client(url).entity(counter, "c1").send(add({"n": 2}))  # anywhere

The transport, the retries and the idempotency keys live in Rust (PyO3).
"""

from ._client import (
    AsyncClient,
    AsyncEntityHandle,
    Client,
    DevServer,
    DurableError,
    EntityHandle,
    SendResult,
    UpdatePending,
    UpdateRejected,
)
from ._entity import (
    Action,
    ActionMsg,
    Effect,
    EffectCall,
    EffectContext,
    EffectFailure,
    Entity,
    Fx,
    NonRetryableError,
    Update,
    UpdateCall,
    apply_batch,
    outcome_json,
)
from ._hosted import EndStatus, Host, HostedContext, InboxItem, LeaseLost

if __import__("os").environ.get("DURABLE_RUST_HOST") == "1":
    # The hosted plumbing in Rust (durable-host): same API, polls and commit queues off the Python loop.
    from ._rhost import RustHost as Host  # noqa: F811
from ._worker import NonDeterminismError, Worker, WorkerStats

__all__ = [
    "EndStatus",
    "Host",
    "HostedContext",
    "InboxItem",
    "LeaseLost",
    "Action",
    "ActionMsg",
    "AsyncClient",
    "AsyncEntityHandle",
    "Client",
    "DevServer",
    "DurableError",
    "Effect",
    "EffectCall",
    "EffectContext",
    "EffectFailure",
    "Entity",
    "EntityHandle",
    "Fx",
    "NonDeterminismError",
    "NonRetryableError",
    "SendResult",
    "Update",
    "UpdateCall",
    "UpdatePending",
    "UpdateRejected",
    "Worker",
    "WorkerStats",
    "apply_batch",
    "outcome_json",
]
