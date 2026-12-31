#!/bin/bash
# Usage: ./run_tring.sh
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT_DIR/src/ds/assignment/tring" || exit 1
F=docker-compose.yml

trap 'docker compose -f "$F" down' EXIT
docker compose -f "$F" up --build -d || exit 1

echo "To make a peer fail, run in another terminal: docker stop tring-p3-1"
echo "Press Ctrl+C to stop."
docker compose -f "$F" logs -f | grep -E "got token|unreachable|next peer|handed over| = "