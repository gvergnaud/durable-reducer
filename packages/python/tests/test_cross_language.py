"""A Python client driving the Vibebot bot whose reducer and effects run in a
TypeScript worker (examples/vibebot), including a worker kill -9 mid-turn."""

import time

import pytest

from durable_reducer import Client, UpdateRejected

from .conftest import TsWorker, wait_until


def status(client: Client, bot_id: str) -> dict:
    return client.entity("bot", bot_id).update("status", {})


def test_python_client_typescript_worker(client: Client, ts_worker: TsWorker) -> None:
    ts_worker.start()
    bot = client.entity("bot", "py-gabriel")

    bot.send("userMessage", {"text": "hello from python"})
    wait_until("the reply", lambda: status(client, "py-gabriel") == {"status": "idle", "turn": 1, "messages": 2, "queued": 0})
    assert bot.update("transcript", {})[-1] == {"role": "assistant", "text": "You said: hello from python"}

    with pytest.raises(UpdateRejected, match="nothing to approve"):
        bot.update("approve", {"approved": True})

    bot.send("userMessage", {"text": "send an email to Bastien"})
    wait_until("the approval request", lambda: status(client, "py-gabriel")["status"] == "awaiting_approval")
    first = bot.update("approve", {"approved": True}, update_id="py-approve-1")
    again = bot.update("approve", {"approved": True}, update_id="py-approve-1")
    assert first == again == {"resumed": True}
    wait_until("the end of the turn", lambda: status(client, "py-gabriel")["status"] == "idle")
    transcript = [f"{m['role']}: {m['text']}" for m in bot.update("transcript", {})]
    assert any(t.startswith("tool: send_email: sent") for t in transcript)
    assert sum(t.startswith("tool: send_email") for t in transcript) == 1


def test_worker_kill9_mid_turn(client: Client, ts_worker: TsWorker) -> None:
    ts_worker.start("ts-a")
    bot = client.entity("bot", "py-crash")
    bot.send("userMessage", {"text": "what's the weather?"})
    bot.send("userMessage", {"text": "and then hello"})
    time.sleep(0.15)  # the LLM call (300 ms) is in flight
    ts_worker.kill9()
    ts_worker.start("ts-b")
    wait_until(
        "both turns",
        lambda: (s := status(client, "py-crash"))["status"] == "idle" and s["queued"] == 0 and s["turn"] == 2,
        timeout_s=30,
    )
    texts = [f"{m['role']}: {m['text']}" for m in bot.update("transcript", {})]
    assert texts.index("user: what's the weather?") < texts.index("tool: get_weather: 12°C, light rain")
    assert texts.index("tool: get_weather: 12°C, light rain") < texts.index("user: and then hello")
    assert texts[-1] == "assistant: You said: and then hello"
    assert sum(t == "user: what's the weather?" for t in texts) == 1
