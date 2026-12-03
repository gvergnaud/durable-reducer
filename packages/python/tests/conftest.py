import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Callable, Iterator, Optional

import pytest

from durable_reducer import Client, DevServer

ROOT = Path(__file__).resolve().parents[3]
WORKER_JS = ROOT / "examples" / "vibebot" / "dist" / "worker-main.js"
NODE_BINDING = ROOT / "packages" / "durable-reducer" / "native" / "durable_reducer.node"


@pytest.fixture
def data_dir(tmp_path: Path) -> Iterator[Path]:
    d = tmp_path / "data"
    d.mkdir()
    yield d
    shutil.rmtree(d, ignore_errors=True)


@pytest.fixture
def server(data_dir: Path) -> Iterator[DevServer]:
    s = DevServer.start(str(data_dir), lease_ttl_ms=2_000, snapshot_every=4)
    yield s
    s.stop()


@pytest.fixture
def client(server: DevServer) -> Client:
    return Client(server.url, retry_for_ms=10_000)


class TsWorker:
    """The Vibebot worker of examples/vibebot (TypeScript), as a process."""

    def __init__(self, url: str) -> None:
        self.url = url
        self.proc: Optional[subprocess.Popen] = None

    def start(self, name: str = "ts-worker") -> "TsWorker":
        env = {**os.environ, "DURABLE_URL": self.url, "WORKER_NAME": name, "LLM_LATENCY_MS": "300"}
        self.proc = subprocess.Popen(["node", str(WORKER_JS)], env=env, stdout=subprocess.DEVNULL)
        return self

    def kill9(self) -> None:
        if self.proc:
            self.proc.kill()  # SIGKILL
            self.proc.wait()
            self.proc = None

    def stop(self) -> None:
        if self.proc:
            self.proc.terminate()  # SIGTERM: graceful, hands in snapshots
            self.proc.wait(timeout=10)
            self.proc = None


@pytest.fixture
def ts_worker(server: DevServer) -> Iterator[TsWorker]:
    if not WORKER_JS.exists() or not NODE_BINDING.exists() or shutil.which("node") is None:
        pytest.skip("build the TS SDK and examples/vibebot first (scripts/test-all.sh does)")
    w = TsWorker(server.url)
    yield w
    w.kill9()


def wait_until(what: str, check: Callable[[], bool], timeout_s: float = 20.0) -> None:
    deadline = time.monotonic() + timeout_s
    while not check():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {what}")
        time.sleep(0.05)
