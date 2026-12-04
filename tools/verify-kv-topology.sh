#!/usr/bin/env bash
# Run KV topology, permissions, and Go interoperability against loopback NATS.
# Usage: NATS_SERVER=/path/to/nats-server NATS_PORT=7260 bash tools/verify-kv-topology.sh
# Uses six consecutive ports starting at NATS_PORT.
set -euo pipefail
cd "$(dirname "$0")/.."

server=${NATS_SERVER:-nats-server}
port=${NATS_PORT:-7260}
fixtures=tools/go-bench/kv/testdata
mkdir -p .amp/in
scratch=$(realpath "$(mktemp -d .amp/in/kv-topology.XXXXXX)")
pids=()
cleanup() {
    local result=$?
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
    if ((result != 0)); then
        for log in "$scratch"/*.log; do [[ ! -f $log ]] || { echo "==> $log <=="; tail -n 40 "$log"; }; done >&2
    fi
    rm -rf "$scratch"
}
trap cleanup EXIT

wait_for_log() {
    local pattern=$1 log=$2 pid=$3
    for ((attempt = 0; attempt < 200; attempt++)); do
        if grep -qF "$pattern" "$log"; then return; fi
        if ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep .025
    done
    echo "Did not observe '$pattern' in $log" >&2
    return 1
}

start_server() {
    local name=$1
    shift
    "$server" "$@" -sd "$scratch/$name" >"$scratch/$name.log" 2>&1 &
    pids+=("$!")
    wait_for_log 'Server is ready' "$scratch/$name.log" "$!"
}

"$server" -v
odin build tools/probe -out:"$scratch/odin"
(cd tools/go-bench && go build -mod=readonly -o "$scratch/go" ./kv)

local_endpoint=127.0.0.1:$port
account_endpoint=127.0.0.1:$((port + 1))
hub_endpoint=127.0.0.1:$((port + 2))
leaf_endpoint=127.0.0.1:$((port + 4))
sed "s/127\.0\.0\.1:7261/$account_endpoint/g" "$fixtures/accounts.conf" >"$scratch/accounts.conf"
sed -e "s/127\.0\.0\.1:7262/$hub_endpoint/g" -e "s/127\.0\.0\.1:7263/127.0.0.1:$((port + 3))/g" \
    "$fixtures/hub.conf" >"$scratch/hub.conf"
sed -e "s/127\.0\.0\.1:7264/$leaf_endpoint/g" -e "s/127\.0\.0\.1:7263/127.0.0.1:$((port + 3))/g" \
    "$fixtures/leaf.conf" >"$scratch/leaf.conf"

start_server local -a 127.0.0.1 -p "$port" -js
timeout 20 "$scratch/odin" kv "$local_endpoint" topology
timeout 15 "$scratch/go" "$local_endpoint" topology-local-go
timeout 20 "$scratch/odin" kv "$local_endpoint" topology-go
timeout 15 "$scratch/go" "$local_endpoint" topology-local-verify

start_server accounts -c "$scratch/accounts.conf"
timeout 15 "$scratch/go" "origin:test@$account_endpoint" topology-origin
timeout 15 "$scratch/go" "target:test@$account_endpoint" topology-external-go account
timeout 20 "$scratch/odin" kv "$account_endpoint" topology-account
timeout 15 "$scratch/go" "origin:test@$account_endpoint" topology-origin-verify
timeout 15 "$scratch/go" "target:test@$account_endpoint" topology-target-verify

start_server hub -c "$scratch/hub.conf"
start_server leaf -c "$scratch/leaf.conf"
wait_for_log 'JetStream using domains' "$scratch/leaf.log" "${pids[3]}"
timeout 15 "$scratch/go" "$hub_endpoint" topology-origin
timeout 15 "$scratch/go" "$leaf_endpoint" topology-external-go domain
timeout 20 "$scratch/odin" kv "$leaf_endpoint" topology-domain
timeout 15 "$scratch/go" "$hub_endpoint" topology-origin-verify
timeout 15 "$scratch/go" "$leaf_endpoint" topology-target-verify

wire_port=$((port + 5))
python3 tools/kv_topology_peer.py "$wire_port" >"$scratch/wire.log" 2>&1 &
wire_pid=$!
pids+=("$wire_pid")
wait_for_log LISTENING "$scratch/wire.log" "$wire_pid"
timeout 10 "$scratch/odin" kv "127.0.0.1:$wire_port" topology-script
wait "$wire_pid"
