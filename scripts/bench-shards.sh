#!/bin/bash
# T20 bench: 3 nodes on Postgres, S shards, bench.rs at 256 callers.
cd ~/projects/durable-reducer-hosted
BIN=target/release/durable-server
BENCH=target/release/examples/bench
URL=postgres://durable:durable@127.0.0.1:55432/durable
run() {
  S=$1; P=bench_t20_s${S}_$$
  pids=()
  for i in 0 1 2; do
    port=$((7400+i))
    extra=()
    [ "$S" -gt 1 ] && extra=(--shards $S --node-index $i --nodes 3)
    RUST_LOG=warn $BIN --postgres $URL --pg-prefix $P --node-id n$i --port $port --advertise http://127.0.0.1:$port --lease-ms 2000 "${extra[@]}" > /dev/null 2>&1 &
    pids+=($!)
  done
  sleep 6
  EP=http://127.0.0.1:7400,http://127.0.0.1:7401,http://127.0.0.1:7402
  for c in ${CALLERS:-256 1024}; do
    echo "S=$S $($BENCH $EP $c 10 5000)"
  done
  kill ${pids[@]}; wait ${pids[@]} 2>/dev/null
}
for S in ${SHARDS:-1 8}; do run $S; done
