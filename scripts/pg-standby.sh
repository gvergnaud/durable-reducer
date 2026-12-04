#!/bin/bash
# A Postgres primary with a synchronous streaming standby, in Docker, for crates/server/tests/standby.rs.
#
#   scripts/pg-standby.sh up     # primary on 127.0.0.1:56432, standby on 127.0.0.1:56433
#   scripts/pg-standby.sh env    # the variables the test reads
#   scripts/pg-standby.sh down
#
# The primary runs with synchronous_commit = on and synchronous_standby_names = '*': it acknowledges a
# commit only once the standby has it, so a promoted standby holds every commit durable-server acknowledged.
set -euo pipefail
NET=durable-pgnet
PRIMARY=durable-pg-primary
STANDBY=durable-pg-standby
IMAGE=postgres:16
PW=pw

down() {
  docker rm -f "$PRIMARY" "$STANDBY" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}

wait_ready() {
  for _ in $(seq 1 60); do
    docker exec "$1" pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "$1 not ready" >&2
  docker logs "$1" | tail -20 >&2
  return 1
}

up() {
  down
  docker network create "$NET" >/dev/null
  docker run -d --name "$PRIMARY" --network "$NET" -p 56432:5432 -e POSTGRES_PASSWORD=$PW "$IMAGE" \
    -c wal_level=replica -c max_wal_senders=5 -c wal_keep_size=256MB \
    -c synchronous_commit=on -c "synchronous_standby_names=*" >/dev/null
  wait_ready "$PRIMARY"
  docker exec "$PRIMARY" bash -c 'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"'
  docker exec "$PRIMARY" psql -U postgres -qc "select pg_reload_conf()" >/dev/null
  docker run -d --name "$STANDBY" --network "$NET" -p 56433:5432 -e PGPASSWORD=$PW --user postgres \
    --entrypoint bash "$IMAGE" -c "
      rm -rf \"\$PGDATA\"/* && chmod 700 \"\$PGDATA\" &&
      pg_basebackup -h $PRIMARY -U postgres -D \"\$PGDATA\" -R -X stream &&
      exec postgres -c hot_standby=on" >/dev/null
  wait_ready "$STANDBY"
  for _ in $(seq 1 30); do
    state=$(docker exec "$PRIMARY" psql -U postgres -Atc "select sync_state from pg_stat_replication" || true)
    [ "$state" = "sync" ] && { echo "standby is synchronous"; return 0; }
    sleep 1
  done
  echo "standby did not become synchronous" >&2
  return 1
}

env_vars() {
  echo "export DURABLE_PG_PRIMARY_URL=postgres://postgres:$PW@127.0.0.1:56432/postgres"
  echo "export DURABLE_PG_STANDBY_URL=postgres://postgres:$PW@127.0.0.1:56433/postgres"
  echo "export DURABLE_PG_PRIMARY_DOCKER=$PRIMARY"
  echo "export DURABLE_PG_STANDBY_DOCKER=$STANDBY"
}

case "${1:-}" in
  up) up ;;
  down) down ;;
  env) env_vars ;;
  *) echo "usage: $0 up|env|down" >&2; exit 2 ;;
esac
