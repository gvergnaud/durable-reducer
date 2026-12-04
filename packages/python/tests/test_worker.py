"""Reducers and effects written in Python, run by the Python worker, end to end
(the same scenarios as the TypeScript SDK's e2e tests)."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterator

import pytest

from durable_reducer import Client, DevServer, Entity, UpdatePending, UpdateRejected, Worker

from .account import State, make_account
from .conftest import wait_until


class Running:
    """A Python worker on its own event loop thread, like a worker process."""

    def __init__(self, worker: Worker) -> None:
        self.worker = worker
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self) -> None:
        self.loop.run_until_complete(self.worker.run())

    def stop(self, snapshot: bool = True) -> None:
        asyncio.run_coroutine_threadsafe(self.worker.stop(snapshot=snapshot), self.loop).result(timeout=20)
        self.thread.join(timeout=20)


@pytest.fixture
def start(server: DevServer) -> Iterator[Callable[..., Running]]:
    running: list[Running] = []

    def start_worker(*entities: Entity[Any]) -> Running:
        r = Running(Worker(server.url, entities=list(entities) or [make_account()], poll_wait_ms=200))
        running.append(r)
        return r

    yield start_worker
    for r in running:
        if r.thread.is_alive():
            r.stop(snapshot=False)


def test_actions_updates_effects_timers(client: Client, start: Callable[..., Running]) -> None:
    account = make_account()
    start(account)
    a = client.entity(account, "alice")
    a.send(account.actions["deposit"]({"id": "d1", "amount": 100, "receipt": True, "remind_in_ms": 50}))
    a.send("deposit", {"id": "d2", "amount": 20})
    assert a.update("balance", {}) == 120
    assert a.update("withdraw", {"amount": 70}) == {"balance": 50}
    with pytest.raises(UpdateRejected, match="insufficient funds"):
        a.update("withdraw", {"amount": 1_000})
    wait_until("the receipt and the reminder", lambda: (s := a.update("snapshot_state", {}))["reminders"] == 1 and s["receipts"] == ["d1"])
    view = a.inspect()
    assert view is not None and view["inbox"] == [] and view["effects"] == []


def test_an_entity_sleeping_on_a_timer_leaves_the_cache_and_wakes_from_its_snapshot(
    server: DevServer, client: Client
) -> None:
    """Idle past ``cache_idle_ms``, an entity waiting on a timer holds no memory in the worker: its state goes to
    the server as a snapshot. The timer still fires, and the entity wakes from that snapshot, replaying nothing."""
    account = make_account()
    running = Running(Worker(server.url, entities=[account], poll_wait_ms=100, cache_idle_ms=300))
    try:
        sleeper = client.entity(account, "sleeper")
        sleeper.send("deposit", {"id": "d1", "amount": 5, "remind_in_ms": 2_000})
        worker = running.worker
        wait_until("the deposit to be cached", lambda: worker.cached_entities == ["account/sleeper"])
        loaded = worker.stats.rehydrations
        wait_until("the idle entity to leave the cache", lambda: worker.cached_entities == [], timeout_s=5)
        # The state leaves the cache first, then goes to the server as a snapshot.
        wait_until("its snapshot to be handed over", lambda: worker.stats.snapshots_sent == 1, timeout_s=5)
        assert worker.stats.idle_evictions == 1
        view = sleeper.inspect()
        assert view is not None and len(view["timers"]) == 1, "the timer waits on the server, not in the worker"
        wait_until("the timer to wake the entity", lambda: worker.cached_entities == ["account/sleeper"], timeout_s=10)
        assert worker.stats.rehydrations == loaded + 1 and worker.stats.replayed_transitions == 0
        assert sleeper.update("snapshot_state", {})["reminders"] == 1
    finally:
        running.stop(snapshot=False)


@pytest.mark.parametrize("eager", [True, False], ids=["eager", "dispatched"])
def test_effects_run_eagerly_on_the_committing_worker(server: DevServer, client: Client, eager: bool) -> None:
    """With eager on, the worker runs its own commits' effects and applies their results on the lease its
    completion gets back; off, every effect and result goes through the server's dispatch. Same outcome."""
    account = make_account()
    running = Running(Worker(server.url, entities=[account], poll_wait_ms=200, eager=eager))
    try:
        a = client.entity(account, "erin")
        # One at a time: nothing else leases the entity when the receipt's result comes back.
        for i in range(5):
            a.send("deposit", {"id": f"e{i}", "amount": 1, "receipt": True})
            wait_until(f"receipt {i}", lambda: len(a.update("snapshot_state", {})["receipts"]) == i + 1)
        assert sorted(a.update("snapshot_state", {})["receipts"]) == [f"e{i}" for i in range(5)]
        stats = running.worker.stats
        if eager:
            assert stats.eager_effects == 5
            assert stats.eager_activations >= 1
        else:
            assert stats.eager_effects == 0 and stats.eager_activations == 0
    finally:
        running.stop(snapshot=False)


def test_an_update_is_exactly_once(client: Client, start: Callable[..., Running]) -> None:
    start()
    b = client.entity("account", "bob")
    b.send("deposit", {"id": "d1", "amount": 10})
    first = b.update("withdraw", {"amount": 3}, update_id="w-1")
    again = b.update("withdraw", {"amount": 3}, update_id="w-1")
    assert first == again == {"balance": 7}
    assert b.update("balance", {}) == 7


def test_a_raising_handler_rejects_its_item(client: Client, start: Callable[..., Running]) -> None:
    start()
    c = client.entity("account", "carol")
    c.send("deposit", {"id": "d1", "amount": 5})
    c.send("explode", {})
    c.send("deposit", {"id": "d2", "amount": 5})
    assert c.update("balance", {}) == 10
    committed = [e for e in c.journal() if e["event"] == "committed"]
    assert any("kaboom" in str(e["detail"]) for e in committed)


def test_effects_retry_then_give_up(client: Client, start: Callable[..., Running]) -> None:
    account = make_account()
    start(account)
    d = client.entity(account, "dave")
    d.send("deposit", {"id": "flaky-1", "amount": 1, "receipt": True})
    d.send("deposit", {"id": "broken-1", "amount": 1, "receipt": True})
    wait_until("both effects to settle", lambda: len(d.update("snapshot_state", {})["receipts"]) + len(d.update("snapshot_state", {})["failures"]) == 2)
    s = d.update("snapshot_state", {})
    assert s["receipts"] == ["flaky-1"]
    assert s["failures"] == ["broken-1:1"]
    assert account.flaky_attempts["flaky-1"] == 3  # type: ignore[attr-defined]
    events = [e["event"] for e in d.journal()]
    assert "effect_retry" in events and "effect_failed" in events


def test_sends_between_entities(client: Client, start: Callable[..., Running]) -> None:
    start()
    e, f = client.entity("account", "erin"), client.entity("account", "frank")
    e.send("deposit", {"id": "d1", "amount": 50})
    e.send("transfer", {"id": "t1", "to": "frank", "amount": 20})
    assert e.update("balance", {}) == 30
    wait_until("frank credited", lambda: f.update("balance", {}) == 20)


def test_a_crashed_worker_loses_nothing(tmp_path: Path) -> None:
    # Sparse snapshots, so the next worker has a log to replay.
    s = DevServer.start(str(tmp_path / "sparse"), snapshot_every=1_000, lease_ttl_ms=2_000)
    g = Client(s.url).entity("account", "grace")
    w1 = Running(Worker(s.url, entities=[make_account()], poll_wait_ms=200))
    w2 = None
    try:
        for i in range(6):
            g.send("deposit", {"id": f"d{i}", "amount": 1})
        assert g.update("balance", {}) == 6
        w1.stop(snapshot=False)  # as if killed: its memory is gone
        w2 = Running(Worker(s.url, entities=[make_account()], poll_wait_ms=200))
        g.send("deposit", {"id": "d6", "amount": 1})
        assert g.update("balance", {}) == 7
        assert w2.worker.stats.rehydrations >= 1
        assert w2.worker.stats.replayed_transitions >= 1, "rebuilt by replaying the log"
        assert g.update("snapshot_state", {})["history"] == [f"d{i}" for i in range(7)]
    finally:
        if w2:
            w2.stop(snapshot=False)
        s.stop()


def test_a_graceful_stop_hands_in_snapshots(client: Client, start: Callable[..., Running]) -> None:
    w1 = start()
    h = client.entity("account", "heidi")
    for i in range(3):
        h.send("deposit", {"id": f"d{i}", "amount": 2})
    assert h.update("balance", {}) == 6
    w1.stop()
    assert w1.worker.stats.snapshots_sent >= 1
    w2 = start()
    assert h.update("balance", {}) == 6
    assert w2.worker.stats.replayed_transitions == 0


def test_a_changed_reducer_is_caught_and_blocks_the_entity(client: Client, start: Callable[..., Running]) -> None:
    w1 = start()
    j = client.entity("account", "judy")
    j.send("deposit", {"id": "d1", "amount": 1, "receipt": True})
    j.update("balance", {})
    w1.stop(snapshot=False)
    w2 = start(make_account(double_deposits=True))  # a deploy that changed the reducer
    j.send("deposit", {"id": "d2", "amount": 1})
    wait_until("blocked", lambda: (j.inspect() or {}).get("blocked") is not None)
    assert w2.worker.stats.nondeterminism == 1
    w2.stop(snapshot=False)
    start()  # the fixed code is back
    j.unblock()
    assert j.update("balance", {}) == 2


def test_snapshots_migrate(client: Client, start: Callable[..., Running]) -> None:
    w1 = start()
    k = client.entity("account", "kim")
    k.send("deposit", {"id": "d1", "amount": 3})
    k.update("balance", {})
    w1.stop()  # snapshot at schema 1
    v2 = make_account(schema=2, migrations={1: lambda s: {**s, "balance": s["balance"] * 100}})
    start(v2)
    assert k.update("balance", {}) == 300


def test_server_restart_with_a_pending_update(data_dir: Path) -> None:
    s = DevServer.start(str(data_dir), lease_ttl_ms=2_000)
    port = s.port
    i = Client(s.url, retry_for_ms=10_000).entity("account", "ivan")
    i.send("deposit", {"id": "d1", "amount": 9})
    with pytest.raises(UpdatePending):
        i.update("withdraw", {"amount": 4}, update_id="ivan-w", timeout_ms=100)
    s.stop()
    s = DevServer.start(str(data_dir), port=port, lease_ttl_ms=2_000)
    r = Running(Worker(s.url, entities=[make_account()], poll_wait_ms=200))
    try:
        assert i.update("withdraw", {"amount": 4}, update_id="ivan-w") == {"balance": 5}
    finally:
        r.stop()
        s.stop()


def test_kill9_of_a_python_worker_process(server: DevServer, client: Client) -> None:
    """A real worker process, SIGKILLed while it holds state and effects."""
    root = Path(__file__).resolve().parents[1]

    def spawn(name: str) -> subprocess.Popen[bytes]:
        env = {**os.environ, "DURABLE_URL": server.url, "WORKER_NAME": name}
        return subprocess.Popen([sys.executable, "-m", "tests.account"], cwd=root, env=env)

    w = spawn("py-a")
    acct = client.entity("account", "kill9")
    acked = []
    for i in range(30):
        acct.send("deposit", {"id": f"d{i}", "amount": 1, "receipt": i % 3 == 0}, idempotency_key=f"d{i}")
        acked.append(f"d{i}")
        if i == 15:
            w.kill()  # SIGKILL mid-stream
            w.wait()
            w = spawn("py-b")
    try:
        wait_until("all deposits and receipts", lambda: len((s := acct.update("snapshot_state", {}, timeout_ms=20_000))["receipts"]) == 10 and s["balance"] == 30, timeout_s=40)
        s: State = acct.update("snapshot_state", {})
        assert s["history"] == acked, "every acknowledged deposit, once, in order"
        assert sorted(s["receipts"]) == sorted(f"d{i}" for i in range(0, 30, 3)), "every receipt once"
    finally:
        w.terminate()
        w.wait(timeout=20)


def test_a_rebuilt_state_replays_like_the_live_one(tmp_path: Path) -> None:
    """Regression: a snapshot used to come back with its keys sorted, so an
    update returning the state replayed to a different hash, and the entity
    was blocked as non-deterministic. Key order is kept now, and the outcome
    hash is computed over canonical JSON."""
    s = DevServer.start(str(tmp_path / "order"), snapshot_every=3, lease_ttl_ms=2_000)
    a = Client(s.url).entity("account", "order")
    w1 = Running(Worker(s.url, entities=[make_account()], poll_wait_ms=200))
    w2 = None
    try:
        a.send("deposit", {"id": "d1", "amount": 1})
        a.update("balance", {})
        a.update("balance", {})  # v3: the snapshot
        live = a.update("snapshot_state", {})  # v4: in the log, its result is the state
        assert list(live) == ["balance", "history", "receipts", "failures", "reminders"]
        w1.stop(snapshot=False)
        w2 = Running(Worker(s.url, entities=[make_account()], poll_wait_ms=200))
        assert a.update("balance", {}, timeout_ms=10_000) == 1
        assert w2.worker.stats.replayed_transitions >= 1
        assert w2.worker.stats.nondeterminism == 0
        rebuilt = a.update("snapshot_state", {})
        assert list(rebuilt) == list(live), "key order survives the snapshot"
    finally:
        if w2:
            w2.stop(snapshot=False)
        s.stop()
