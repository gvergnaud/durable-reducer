#!/usr/bin/env bash
# Everything, in order: Rust tests (engine, WAL, simulation, kill -9), the
# TypeScript SDK (types + end to end), the Vibebot demo with its kills.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== rust: engine, WAL, simulation (${SIM_SEEDS:-150} seeds), kill -9"
cargo test --workspace --exclude durable-node --release

echo "== typescript sdk"
(cd packages/durable-reducer && pnpm install --ignore-workspace --silent && npm run all)

echo "== vibebot demo (worker kill -9, server kill -9)"
cargo build --release -p durable-server
(cd examples/vibebot && pnpm install --ignore-workspace --silent && pnpm build && pnpm demo)
