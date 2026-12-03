"""Types of the PyO3 extension (crates/python). Payloads cross as JSON strings."""

from typing import Optional

class DurableError(Exception):
    """args: (code, message). Codes: unavailable, stale_lease, version_conflict,
    blocked, invalid, too_large, not_found, protocol, start."""

class NativeClient:
    def __init__(self, url: str, retry_for_ms: int = 30_000) -> None: ...
    def health(self) -> str: ...
    def send(self, ty: str, id: str, action: str, idempotency_key: Optional[str] = None) -> str: ...
    def update_once(self, ty: str, id: str, action: str, update_id: str, wait_ms: int) -> str: ...
    def entity(self, ty: str, id: str) -> Optional[str]: ...
    def journal(self, ty: str, id: str) -> str: ...
    def unblock(self, ty: str, id: str) -> None: ...

class NativeDevServer:
    url: str
    recovered_records: int
    @staticmethod
    def start(
        data_dir: str,
        port: int = 0,
        snapshot_every: Optional[int] = None,
        lease_ttl_ms: Optional[int] = None,
        max_batch: Optional[int] = None,
        checkpoint_every: Optional[int] = None,
    ) -> "NativeDevServer": ...
    def stop(self) -> None: ...
