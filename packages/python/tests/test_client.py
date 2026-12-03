"""The Python client against the embedded server, without a worker."""

import asyncio
from pathlib import Path

import pytest

from durable_reducer import AsyncClient, Client, DevServer, DurableError, UpdatePending


def test_send_is_durable_and_idempotent(client: Client) -> None:
    bot = client.entity("bot", "py-1")
    first = bot.send("userMessage", {"text": "hello"}, idempotency_key="msg-1")
    again = bot.send("userMessage", {"text": "hello"}, idempotency_key="msg-1")
    assert first == {"seq": 1, "duplicate": False}
    assert again == {"seq": 1, "duplicate": True}
    view = bot.inspect()
    assert view is not None
    assert [i["action"] for i in view["inbox"]] == [{"type": "userMessage", "payload": {"text": "hello"}}]
    assert [e["event"] for e in bot.journal()] == ["enqueued"]


def test_an_update_with_no_worker_is_durable_but_pending(client: Client) -> None:
    bot = client.entity("bot", "py-2")
    with pytest.raises(UpdatePending) as caught:
        bot.update("status", {}, update_id="u-1", timeout_ms=100)
    assert caught.value.update_id == "u-1"
    inbox = bot.inspect()["inbox"]  # type: ignore[index]
    assert inbox[0]["update_id"] == "u-1"
    # Registering it again is the same update, not a second one.
    with pytest.raises(UpdatePending):
        bot.update("status", {}, update_id="u-1", timeout_ms=50)
    assert len(bot.inspect()["inbox"]) == 1  # type: ignore[index]


def test_invalid_requests_raise_durable_error(client: Client) -> None:
    with pytest.raises(DurableError) as caught:
        client.entity("bad/type", "x").send("a", {})
    code, message = caught.value.args
    assert code == "invalid"
    assert "bad entity key" in message
    assert client.entity("bot", "nobody").inspect() is None


def test_a_server_restart_keeps_the_inbox(data_dir: Path) -> None:
    with DevServer.start(str(data_dir)) as s:
        port = s.port
        Client(s.url).entity("bot", "py-3").send("userMessage", {"text": "before"})
    with DevServer.start(str(data_dir), port=port) as s:
        assert s.recovered_records > 0
        view = Client(s.url).entity("bot", "py-3").inspect()
        assert view is not None and len(view["inbox"]) == 1


def test_a_client_rides_through_a_restart(data_dir: Path) -> None:
    s = DevServer.start(str(data_dir))
    client = Client(s.url, retry_for_ms=10_000)
    bot = client.entity("bot", "py-4")
    bot.send("userMessage", {"text": "one"}, idempotency_key="k1")
    port = s.port
    s.stop()

    import threading

    restarted = {}

    def restart() -> None:
        import time

        time.sleep(0.3)
        restarted["server"] = DevServer.start(str(data_dir), port=port)

    t = threading.Thread(target=restart)
    t.start()
    # Sent while the server is down: the client retries until it is back.
    bot.send("userMessage", {"text": "two"}, idempotency_key="k2")
    t.join()
    try:
        assert len(bot.inspect()["inbox"]) == 2  # type: ignore[index]
    finally:
        restarted["server"].stop()


def test_async_client(server: DevServer) -> None:
    async def run() -> None:
        bot = AsyncClient(server.url).entity("bot", "py-5")
        results = await asyncio.gather(*(bot.send("userMessage", {"text": f"m{i}"}) for i in range(20)))
        assert sorted(r["seq"] for r in results) == list(range(1, 21))
        view = await bot.inspect()
        assert view is not None and len(view["inbox"]) == 20

    asyncio.run(run())
