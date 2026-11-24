#!/usr/bin/env bash
# Starts a 3-server cluster plus a router, runs the functional test, stops
# everything.  Logs end up in ./log/.
#
#   scripts/demo.sh [number-of-servers]
set -euo pipefail
cd "$(dirname "$0")/.."

N=${1:-3}
HOST=${KV_HOST:-$(hostname -s)}
COOKIE=${KV_COOKIE:-kvstore}
LOGDIR=log
mkdir -p "$LOGDIR"

SEEDS=""
for i in $(seq 1 "$N"); do
  SEEDS="${SEEDS:+$SEEDS,}kv$i@$HOST"
done

echo "==> compiling"
mix deps.get >/dev/null
mix compile >/dev/null

pids=()
cleanup() {
  echo "==> stopping nodes"
  for pid in "${pids[@]:-}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT

for i in $(seq 1 "$N"); do
  echo "==> starting kv$i@$HOST"
  KV_ROLE=server KV_SERVERS="$SEEDS" \
    elixir --sname "kv$i@$HOST" --cookie "$COOKIE" -S mix run --no-halt \
    >"$LOGDIR/kv$i.log" 2>&1 &
  pids+=($!)
done

echo "==> starting router@$HOST"
KV_ROLE=router KV_SERVERS="$SEEDS" \
  elixir --sname "router@$HOST" --cookie "$COOKIE" -S mix run --no-halt \
  >"$LOGDIR/router.log" 2>&1 &
pids+=($!)

echo "==> waiting for the cluster to form"
sleep 5

echo "==> running the functional test"
elixir --sname "kvclient$$@$HOST" --cookie "$COOKIE" -S mix kv.client --router "router@$HOST"
