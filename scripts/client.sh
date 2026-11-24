#!/usr/bin/env bash
# Runs the functional smoke test against a running cluster.
#   scripts/client.sh [router@host]
set -euo pipefail
cd "$(dirname "$0")/.."

HOST=${KV_HOST:-$(hostname -s)}
ROUTER=${1:-router@$HOST}

exec elixir --sname "kvclient$$@$HOST" --cookie "${KV_COOKIE:-kvstore}" \
  -S mix kv.client --router "$ROUTER"
