#!/usr/bin/env bash
# Kill the majority while the disk queue is deep.
#
# The difference between `majority` (a majority holds the mutation in memory) and
# `persistToMajority` (a majority holds it on disk) exists only between
# acknowledgement and flush. Earlier runs killed nodes on a timer, found the disk
# queue empty, and therefore proved nothing — docs/findings/003.
#
# This waits for ep_queue_size to pass a threshold, meaning there are writes
# already acknowledged to clients but not yet on disk, and only then kills both
# other nodes. That is the state in which `majority` is allowed to lose data and
# `persistToMajority` is not.
#
#   ./scripts/durability-window.sh <durability> <seed>

set -euo pipefail

LEVEL="${1:-majority}"
SEED="${2:-9100}"
BUCKET="${BUCKET:-hw-r2}"
THRESHOLD="${THRESHOLD:-300}"
USER_NAME=Administrator
PASSWORD=highwater

cd "$(dirname "$0")/.."

queue() {
  docker exec hw1 /opt/couchbase/bin/cbstats 127.0.0.1:11210 \
    -u "$USER_NAME" -p "$PASSWORD" -b "$BUCKET" all 2>/dev/null \
    | awk '/^ ep_queue_size/ {print $2; exit}'
}

wait_healthy() {
  for _ in $(seq 1 80); do
    n=$(docker exec hw1 curl -sf -u "${USER_NAME}:${PASSWORD}" \
        http://127.0.0.1:8091/pools/default 2>/dev/null \
        | grep -o '"status":"healthy"' | wc -l)
    [ "$n" -ge 3 ] && return 0
    sleep 3
  done
  return 1
}

echo "=== ${LEVEL} (seed ${SEED}, bucket ${BUCKET}) ==="

# A previous experiment may have left nodes restarting. Driving load against a
# warming cluster produces an empty run that looks like a passing one.
if ! wait_healthy; then
  echo "  cluster never became healthy — aborting rather than reporting an empty run"
  exit 1
fi

HW_BUCKET="$BUCKET" ./bin/highwater run \
  -seed "$SEED" -duration 40s -workers 16 -keys 200 \
  -valuesize 8192 -durability "$LEVEL" -no-tap \
  > "/tmp/run-${SEED}.log" 2>&1 &
RUN_PID=$!

peak=0
fired=0
for _ in $(seq 1 120); do
  # Assign on failure rather than "|| echo 0": queue() already prints a value,
  # so appending another would concatenate into "441\n0" and every numeric
  # comparison after it fails.
  q=$(queue) || q=0
  q=${q:-0}
  [ "$q" -gt "$peak" ] && peak=$q
  if [ "$q" -ge "$THRESHOLD" ]; then
    echo "  disk queue ${q} >= ${THRESHOLD} — killing hw2 and hw3 now"
    docker kill --signal=SIGKILL hw2 hw3 > /dev/null 2>&1 || true
    fired=1
    break
  fi
  sleep 0.3
done

if [ "$fired" -eq 0 ]; then
  echo "  queue never reached ${THRESHOLD} (peak ${peak}) — nothing to test"
fi

wait "$RUN_PID" 2>/dev/null || true
grep -E "ops:|ops/sec" "/tmp/run-${SEED}.log" | sed 's/^/  /' || true
echo "  peak disk queue observed: ${peak}"

echo "  restarting nodes"
docker start hw2 hw3 > /dev/null 2>&1 || true
wait_healthy || echo "  warning: cluster did not fully recover"

echo
# -record appends the read-back into the history. Those reads really happened,
# after the fault, and without them the linearizability checker cannot see loss
# that only became observable once the workload had already stopped.
HW_BUCKET="$BUCKET" ./bin/highwater audit -seed "$SEED" -record 2>&1 | tail -n 12

echo
HW_BUCKET="$BUCKET" ./bin/highwater verify -seed "$SEED" -timeout 120s 2>&1 | tail -n 5
