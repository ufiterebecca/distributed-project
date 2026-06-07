#!/usr/bin/env sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT_DIR"

PEERS=${PEERS:-"A=http://127.0.0.1:8001,B=http://127.0.0.1:8002,C=http://127.0.0.1:8003"}

mkdir -p data/A data/B data/C java/build
javac -d java/build java/src/kvstore/KvNode.java

cleanup() {
  if [ -n "${A_PID:-}" ]; then kill "$A_PID" 2>/dev/null || true; fi
  if [ -n "${B_PID:-}" ]; then kill "$B_PID" 2>/dev/null || true; fi
  if [ -n "${C_PID:-}" ]; then kill "$C_PID" 2>/dev/null || true; fi
}
trap cleanup INT TERM EXIT

PYTHONPATH=python python3 -m kvstore.node --node-id A --bind 127.0.0.1 --port 8001 --peers "$PEERS" --data-dir data/A &
A_PID=$!

PYTHONPATH=python python3 -m kvstore.node --node-id B --bind 127.0.0.1 --port 8002 --peers "$PEERS" --data-dir data/B &
B_PID=$!

java -cp java/build kvstore.KvNode --node-id C --bind 127.0.0.1 --port 8003 --peers "$PEERS" --data-dir data/C &
C_PID=$!

echo "Mixed cluster started:"
echo "  A Python: http://127.0.0.1:8001"
echo "  B Python: http://127.0.0.1:8002"
echo "  C Java:   http://127.0.0.1:8003"
echo "Press Ctrl-C to stop."

wait
