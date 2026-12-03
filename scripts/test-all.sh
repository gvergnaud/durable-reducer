#!/usr/bin/env bash
# Everything, in order: Rust tests (engine, WAL, simulation, kill -9), the
# TypeScript SDK (types + end to end), the Vibebot demo with its kills, and
# the Python client (alone, and against the TypeScript worker).
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== rust: engine, WAL, simulation (${SIM_SEEDS:-150} seeds), kill -9"
cargo test --workspace --exclude durable-node --exclude durable-python --release

echo "== typescript sdk"
(cd packages/durable-reducer && pnpm install --ignore-workspace --silent && npm run all)

echo "== vibebot demo (worker kill -9, server kill -9)"
cargo build --release -p durable-server
(cd examples/vibebot && pnpm install --ignore-workspace --silent && pnpm build && pnpm demo)

echo "== python client (PyO3): alone, and against the TypeScript worker"
# The machine's extra Python index needs credentials we don't use here.
(
  cd packages/python
  unset UV_EXTRA_INDEX_URL
  uv venv -q --allow-existing .venv
  VIRTUAL_ENV="$PWD/.venv" uv pip install -q pytest
  VIRTUAL_ENV="$PWD/.venv" uv tool run maturin develop --uv -r -q
  .venv/bin/pytest -q
)
