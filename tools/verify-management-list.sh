#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

port=${NATS_PORT:-5572}
mkdir -p .amp/in
scratch=$(realpath "$(mktemp -d .amp/in/management-list.XXXXXX)")
pid=
trap 'if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi; rm -rf "$scratch"' EXIT

wait_for_log() {
    local pattern=$1 log=$2
    for ((attempt = 0; attempt < 100; attempt++)); do
        if grep -q "$pattern" "$log"; then return; fi
        if ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep .05
    done
    cat "$log" >&2
    return 1
}

odin build tools/management-list-probe -out:"$scratch/odin"
python3 tools/management-list-probe/peer.py "$port" > "$scratch/peer.log" 2>&1 &
pid=$!
wait_for_log ready "$scratch/peer.log"
timeout 15 "$scratch/odin" wire "127.0.0.1:$port" || { cat "$scratch/peer.log" >&2; exit 1; }
wait "$pid" || { cat "$scratch/peer.log" >&2; exit 1; }
pid=
cat "$scratch/peer.log"

if [[ ${1:-} == --wire-only ]]; then exit 0; fi
(cd tools/go-bench && go build -mod=readonly -o "$scratch/go" ./management-list)
for server in "${@:-${NATS_SERVER:-nats-server}}"; do
    "$server" -v
    cat > "$scratch/server.conf" <<EOF
listen: 127.0.0.1:$port
max_payload: 4MB
jetstream { store_dir: "$scratch/db" }
EOF
    "$server" -c "$scratch/server.conf" > "$scratch/server.log" 2>&1 &
    pid=$!
    wait_for_log 'Server is ready' "$scratch/server.log"
    timeout 50 "$scratch/go" "nats://127.0.0.1:$port"
    timeout 15 "$scratch/odin" broker "127.0.0.1:$port"
    kill "$pid"
    wait "$pid"
    pid=
    rm -rf "$scratch/db"
done
