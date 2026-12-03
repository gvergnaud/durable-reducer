"""The typed API refuses what it should: runs mypy on typed_api.py."""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest


def test_the_typed_api_refuses_wrong_usage() -> None:
    mypy = shutil.which("mypy", path=str(Path(sys.executable).parent))
    if mypy is None:
        pytest.skip("mypy is not installed")
    here = Path(__file__).parent
    r = subprocess.run(
        [mypy, "--strict", "--warn-unused-ignores", "--no-incremental", str(here / "typed_api.py")],
        capture_output=True,
        text=True,
        cwd=here.parent,
    )
    assert r.returncode == 0, r.stdout + r.stderr
