#!/usr/bin/env bash
# Highwater — local 3-node Couchbase Server cluster on Docker.
#
#   ./cluster.sh up       create network + nodes, init cluster, rebalance, create buckets
#   ./cluster.sh down     stop and remove everything (data included)
#   ./cluster.sh status   cluster + bucket + vBucket summary
#   ./cluster.sh hosts    print the /etc/hosts lines the Go harness needs
#   ./cluster.sh logs N   tail node N's memcached.log
#
# Why static IPs: Couchbase's cluster map hands clients the nodes' own hostnames.
# A DCP client must connect to every node directly, so those names have to resolve
# from wherever the harness runs. Static IPs + /etc/hosts makes that stable forever.

set -euo pipefail

VERSION="${CB_VERSION:-8.0.2}"
IMAGE="couchbase/server:${VERSION}"
NET="hw-net"
SUBNET="172.28.0.0/16"
USER_NAME="${CB_USER:-Administrator}"
PASSWORD="${CB_PASS:-highwater}"

# Per-node service quota (MiB). Data service only — no index/query/search,
# which keeps startup fast and memory low.
RAM_QUOTA=512

# Buckets: Magma at 128 vBuckets needs only 100 MiB/node.
# Couchstore would force 1024 vBuckets on Linux — 8x the DCP streams.
BUCKET_QUOTA=256

NODES=(hw1 hw2 hw3)
IPS=(172.28.0.11 172.28.0.12 172.28.0.13)

BOLD=$'\033[1m'; GREEN=$'\033[32m'; YELLOW=$'\033[33m'; RED=$'\033[31m'; RESET=$'\033[0m'
step() { echo; echo "${BOLD}==> $*${RESET}"; }
ok()   { echo "${GREEN}  ok${RESET} $*"; }
warn() { echo "${YELLOW}  !!${RESET} $*"; }
die()  { echo "${RED}error:${RESET} $*" >&2; exit 1; }

cli() { docker exec "$1" couchbase-cli "${@:2}"; }

wait_for_node() {
  local name=$1 tries=0
  printf "  waiting for %s " "$name"
  until docker exec "$name" curl -sf -o /dev/null http://127.0.0.1:8091/pools 2>/dev/null; do
    tries=$((tries+1)); [ "$tries" -gt 120 ] && { echo; die "$name never came up"; }
    printf "."; sleep 2
  done
  echo " up"
}

wait_for_healthy() {
  local tries=0
  printf "  waiting for all nodes healthy "
  while true; do
    local out
    out=$(docker exec hw1 curl -sf -u "${USER_NAME}:${PASSWORD}" \
          http://127.0.0.1:8091/pools/default 2>/dev/null || true)
    if echo "$out" | grep -q '"status":"healthy"' \
       && [ "$(echo "$out" | grep -o '"status":"healthy"' | wc -l)" -ge "${#NODES[@]}" ]; then
      echo " ok"; return 0
    fi
    tries=$((tries+1)); [ "$tries" -gt 90 ] && { echo; die "nodes did not become healthy"; }
    printf "."; sleep 2
  done
}

cmd_up() {
  command -v docker >/dev/null || die "docker not found — run setup-wsl.sh first"
  docker info >/dev/null 2>&1 || die "cannot talk to the docker daemon (new shell needed for the docker group?)"

  step "Image ${IMAGE}"
  if docker image inspect "$IMAGE" >/dev/null 2>&1; then
    ok "already pulled"
  else
    echo "  pulling (~840 MB, one time) ..."
    docker pull "$IMAGE"
  fi

  step "Network ${NET} (${SUBNET})"
  if docker network inspect "$NET" >/dev/null 2>&1; then
    ok "exists"
  else
    docker network create --subnet "$SUBNET" "$NET" >/dev/null
    ok "created"
  fi

  step "Starting ${#NODES[@]} nodes"
  for i in "${!NODES[@]}"; do
    local n=${NODES[$i]} ip=${IPS[$i]}
    if docker ps -a --format '{{.Names}}' | grep -qx "$n"; then
      docker start "$n" >/dev/null; ok "$n restarted ($ip)"
    else
      # Only node 1 publishes to the host, for the admin UI. The harness reaches
      # every node directly over the bridge, which is why /etc/hosts matters.
      local pub=()
      [ "$i" -eq 0 ] && pub=(-p 8091:8091)
      docker run -d --name "$n" --hostname "$n" \
        --network "$NET" --ip "$ip" \
        --restart no \
        "${pub[@]}" \
        "$IMAGE" >/dev/null
      ok "$n started ($ip)"
    fi
  done

  for n in "${NODES[@]}"; do wait_for_node "$n"; done

  step "Initializing the cluster on hw1"
  if docker exec hw1 curl -sf -u "${USER_NAME}:${PASSWORD}" \
       http://127.0.0.1:8091/pools/default >/dev/null 2>&1; then
    ok "already initialized"
  else
    cli hw1 cluster-init \
      -c 127.0.0.1 \
      --cluster-username "$USER_NAME" \
      --cluster-password "$PASSWORD" \
      --services data \
      --cluster-ramsize "$RAM_QUOTA" >/dev/null
    ok "cluster-init (data service, ${RAM_QUOTA} MiB/node)"
  fi

  step "Joining hw2 and hw3"
  local known
  known=$(docker exec hw1 curl -sf -u "${USER_NAME}:${PASSWORD}" \
          http://127.0.0.1:8091/pools/default | grep -o '"otpNode":"[^"]*"' | wc -l)
  if [ "$known" -ge "${#NODES[@]}" ]; then
    ok "all ${#NODES[@]} nodes already members"
  else
    for i in 1 2; do
      local n=${NODES[$i]} ip=${IPS[$i]}
      if cli hw1 server-add \
           -c 127.0.0.1 -u "$USER_NAME" -p "$PASSWORD" \
           --server-add "$ip" \
           --server-add-username "$USER_NAME" \
           --server-add-password "$PASSWORD" \
           --services data >/dev/null 2>&1; then
        ok "$n added"
      else
        warn "$n add skipped (likely already a member)"
      fi
    done

    step "Rebalancing"
    cli hw1 rebalance -c 127.0.0.1 -u "$USER_NAME" -p "$PASSWORD" --no-progress-bar >/dev/null
    ok "rebalance complete"
  fi

  wait_for_healthy

  step "Creating buckets (Magma, 128 vBuckets, ${BUCKET_QUOTA} MiB)"
  make_bucket hw-r1 1 "majority = 2 of 3 — the ordinary case"
  make_bucket hw-r2 2 "majority is STILL 2 — invariant I10"

  step "Cluster is up"
  cmd_status
  echo
  cmd_hosts
}

make_bucket() {
  local name=$1 replicas=$2 note=$3
  if docker exec hw1 curl -sf -u "${USER_NAME}:${PASSWORD}" \
       "http://127.0.0.1:8091/pools/default/buckets/${name}" >/dev/null 2>&1; then
    ok "${name} exists"
    return
  fi
  # --num-vbuckets is 8.0+; fall back silently on older servers where Magma
  # already defaults to 128.
  if ! cli hw1 bucket-create \
        -c 127.0.0.1 -u "$USER_NAME" -p "$PASSWORD" \
        --bucket "$name" --bucket-type couchbase \
        --storage-backend magma \
        --bucket-ramsize "$BUCKET_QUOTA" \
        --bucket-replica "$replicas" \
        --num-vbuckets 128 \
        --wait >/dev/null 2>&1; then
    cli hw1 bucket-create \
      -c 127.0.0.1 -u "$USER_NAME" -p "$PASSWORD" \
      --bucket "$name" --bucket-type couchbase \
      --storage-backend magma \
      --bucket-ramsize "$BUCKET_QUOTA" \
      --bucket-replica "$replicas" \
      --wait >/dev/null
  fi
  ok "${name}  replicas=${replicas}  — ${note}"
}

cmd_status() {
  docker exec hw1 curl -sf -u "${USER_NAME}:${PASSWORD}" \
    http://127.0.0.1:8091/pools/default 2>/dev/null \
  | python3 -c '
import json,sys
d=json.load(sys.stdin)
print("  cluster : %s" % d.get("clusterName") or "(unnamed)")
for n in d["nodes"]:
    print("  node    : %-22s %-9s services=%s  mem=%d/%d MiB"
          % (n["hostname"], n["status"], ",".join(n["services"]),
             n["memoryTotal"]//1048576 - n["memoryFree"]//1048576,
             n["memoryTotal"]//1048576))
b=d.get("storageTotals",{}).get("ram",{})
if b: print("  quota   : %d MiB used of %d MiB" % (b.get("usedByData",0)//1048576, b.get("quotaTotal",0)//1048576))
' 2>/dev/null || warn "cluster not initialized yet"

  echo
  for b in hw-r1 hw-r2; do
    docker exec hw1 curl -sf -u "${USER_NAME}:${PASSWORD}" \
      "http://127.0.0.1:8091/pools/default/buckets/${b}" 2>/dev/null \
    | python3 -c '
import json,sys
try: d=json.load(sys.stdin)
except Exception: sys.exit(0)
print("  bucket  : %-8s replicas=%d  vbuckets=%d  backend=%s  quota=%d MiB"
      % (d["name"], d["replicaNumber"],
         len(d.get("vBucketServerMap",{}).get("vBucketMap",[])) or 0,
         d.get("storageBackend","?"),
         d["quota"]["ram"]//1048576//max(1,len(d["nodes"]))))
' 2>/dev/null || true
  done
}

cmd_hosts() {
  echo "${BOLD}Add these to /etc/hosts so the harness can reach every node:${RESET}"
  echo
  for i in "${!NODES[@]}"; do echo "    ${IPS[$i]}  ${NODES[$i]}"; done
  echo
  echo "  one-liner:"
  echo -n "    sudo tee -a /etc/hosts >/dev/null <<'EOF'"
  echo
  for i in "${!NODES[@]}"; do echo "${IPS[$i]}  ${NODES[$i]}"; done
  echo "EOF"
  echo
  echo "  Admin UI: http://localhost:8091   (${USER_NAME} / ${PASSWORD})"
}

cmd_down() {
  step "Removing cluster"
  for n in "${NODES[@]}"; do
    docker rm -f "$n" >/dev/null 2>&1 && ok "$n removed" || true
  done
  docker network rm "$NET" >/dev/null 2>&1 && ok "network removed" || true
}

cmd_logs() {
  local n="hw${1:-1}"
  docker exec "$n" tail -f /opt/couchbase/var/lib/couchbase/logs/memcached.log
}

case "${1:-}" in
  up)     cmd_up ;;
  down)   cmd_down ;;
  status) cmd_status ;;
  hosts)  cmd_hosts ;;
  logs)   cmd_logs "${2:-1}" ;;
  *)      sed -n '2,14p' "$0" | sed 's/^# \{0,1\}//' ;;
esac
