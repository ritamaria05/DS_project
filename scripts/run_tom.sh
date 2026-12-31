#!/bin/bash
# Usage: ./run_tom.sh [malicious]
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT_DIR/src/ds/assignment/tom" || exit 1

if [ "$1" = "malicious" ]; then
    F=docker-compose-malicious.yml
else
    F=docker-compose.yml
fi

trap 'docker compose -f "$F" down' EXIT
docker compose -f "$F" up --build -d || exit 1

echo "Running for 40 seconds..."
sleep 40

if [ "$1" = "malicious" ]; then
    docker compose -f "$F" stop p6
    echo "forged by p6:"
    docker compose -f "$F" logs --no-log-prefix p6 | grep "forged:" | head -4
    echo "rejected by p1:"
    docker compose -f "$F" logs --no-log-prefix p1 | grep "REJECTED" | head -4
fi

echo "first words printed by p1:"
docker compose -f "$F" logs --no-log-prefix p1 | grep "DELIVERED" | head -5

echo "the first 100 words must give the same number in every peer:"
for i in 1 2 3 4 5 6; do
    LOG=$(docker compose -f "$F" logs --no-log-prefix "p$i")
    REJECTED=$(echo "$LOG" | grep -c "REJECTED")
    LIST=$(echo "$LOG" | grep "DELIVERED" | head -100 | cksum)
    echo "p$i: rejected $REJECTED, list $LIST"
done


