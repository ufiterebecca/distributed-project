#!/usr/bin/env sh
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT_DIR"

CLIENT="python3 -m kvstore.client"
export PYTHONPATH=python

echo "1. Cluster status from Python node A"
$CLIENT --node http://127.0.0.1:8001 status

echo "2. PUT alpha=one through Python node A"
$CLIENT --node http://127.0.0.1:8001 put alpha one

echo "3. GET alpha through Java node C"
$CLIENT --node http://127.0.0.1:8003 get alpha

echo "4. Show partition ownership for alpha"
$CLIENT --node http://127.0.0.1:8002 partition alpha

echo "5. PUT beta=two through Java node C"
$CLIENT --node http://127.0.0.1:8003 put beta two

echo "6. GET beta through Python node B"
$CLIENT --node http://127.0.0.1:8002 get beta

echo "7. DELETE alpha through Python node B"
$CLIENT --node http://127.0.0.1:8002 delete alpha

echo "8. Confirm alpha is deleted from Java node C"
if $CLIENT --node http://127.0.0.1:8003 get alpha; then
  echo "alpha unexpectedly exists"
  exit 1
else
  echo "alpha correctly returns not found"
fi
