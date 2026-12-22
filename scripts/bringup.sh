#!/bin/bash
set -e

DIR="$(pwd)"
BASE_DIR="${1:?Usage: $0 <base_directory> [count] [start_port]}"
COUNT="${2:-5}"
MASTER_PORT="${3:-4000}"

mkdir -p "$BASE_DIR"

PIDS=()

for ((i = 1; i <= COUNT; i++)); do
  PORT=$((MASTER_PORT + i))
  "$DIR/volume.sh" "$BASE_DIR/volume$i" "$PORT" &
  PIDS+=($!)
done

echo "Started:"
for ((i = 1; i <= COUNT; i++)); do
  echo "$((MASTER_PORT + i)) -> ${PIDS[$i-1]}"
done

sleep 2

ps -p "$(IFS=,; echo "${PIDS[*]}")" -o pid,cmd

