#!/usr/bin/env bash
# Everything, in order: Rust tests (engine, WAL, simulation, kill -9), the
# TypeScript SDK (types + end to end), the Vibebot demo with its kills, and
# the Python SDK (reducers, effects, worker, client; mypy type tests;
# a Python client against the TypeScript worker).
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== postgres (docker) for the Postgres store and HA tests"
# A throwaway Postgres 16 on port 55432, reused between runs. Set
# DURABLE_PG_URL yourself to use another one.
if [ -z "${DURABLE_PG_URL:-}" ]; then
  if ! docker ps --format '{{.Names}}' | grep -qx durable-pg; then
    docker rm -f durable-pg >/dev/null 2>&1 || true
    docker run -d --name durable-pg -e POSTGRES_PASSWORD=durable -e POSTGRES_USER=durable \
      -e POSTGRES_DB=durable -p 55432:5432 postgres:16 >/dev/null
  fi
  for _ in $(seq 1 60); do
    docker exec durable-pg pg_isready -U durable -q 2>/dev/null && break
    sleep 0.5
  done
  export DURABLE_PG_URL="postgres://durable:durable@127.0.0.1:55432/durable"
  # The failover test restarts this Postgres under load.
  export DURABLE_PG_DOCKER=durable-pg
fi

echo "== rust: engine, WAL, simulations (${SIM_SEEDS:-150} seeds each: one node, cluster), Postgres store, auth, kill -9, 3-node failover"
cargo test --workspace --exclude durable-node --exclude durable-python --release

echo "== typescript sdk"
(cd packages/durable-reducer && pnpm install --ignore-workspace --silent && npm run all)

echo "== vibebot demo (worker kill -9, server kill -9)"
cargo build --release -p durable-server
(cd examples/vibebot && pnpm install --ignore-workspace --silent && pnpm build && pnpm demo)

echo "== python sdk (PyO3): reducers, effects, worker kill -9, types, client vs TS worker"
# The machine's extra Python index needs credentials we don't use here.
(
  cd packages/python
  unset UV_EXTRA_INDEX_URL
  uv venv -q --allow-existing .venv
  VIRTUAL_ENV="$PWD/.venv" uv pip install -q pytest mypy
  VIRTUAL_ENV="$PWD/.venv" uv tool run maturin develop --uv -r -q
  .venv/bin/pytest -q
)
