#!/usr/bin/env bash
# Starts one server node.
#   scripts/server.sh kv1 "kv1@host,kv2@host,kv3@host" [data_dir]
set -euo pipefail
cd "$(dirname "$0")/.."

NAME=${1:?usage: server.sh <short-name> [seeds] [data-dir]}
SEEDS=${2:-}
DATA_DIR=${3:-}

# A bare name gets @$KV_HOST (default: the short host name) appended.
case $NAME in *@*) ;; *) NAME="$NAME@${KV_HOST:-$(hostname -s)}" ;; esac

export KV_ROLE=server
export KV_SERVERS="$SEEDS"
[ -n "$DATA_DIR" ] && export KV_DATA_DIR="$DATA_DIR"

exec elixir --sname "$NAME" --cookie "${KV_COOKIE:-kvstore}" -S mix run --no-halt
