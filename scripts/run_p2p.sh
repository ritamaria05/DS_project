#!/bin/bash
# Usage: ./run_p2p.sh [1 | 2 | random <N>]
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT_DIR/src/ds/assignment/p2p" || exit 1

if [ "$1" = "random" ]; then
    python3 generate_network.py "$2" || exit 1
    F=docker-compose-convergence.yml
    export LAMBDA=20
elif [ "$1" = "2" ]; then
    F=docker-compose-2.yml
else
    F=docker-compose-1.yml
fi

trap 'docker compose -f "$F" down' EXIT
docker compose -f "$F" up --build -d || exit 1

echo "Showing the values. Press Ctrl+C to stop."
docker compose -f "$F" logs -f | grep "VALUE"