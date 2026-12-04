#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
port=${NATS_PORT:-5280}
server=${NATS_SERVER:-nats-server}
mkdir -p .amp/in
scratch=$(mktemp -d .amp/in/consumers.XXXXXX)
pid=
trap 'if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi; rm -rf "$scratch"' EXIT
odin build tools/consumer-probe -out:"$scratch/odin"
(cd tools/go-bench && go build -mod=readonly -o "../../$scratch/go" ./consumers)
"$server" -a 127.0.0.1 -p "$port" -js -sd "$scratch/store" >"$scratch/server.log" 2>&1 &
pid=$!
for ((i=0; i<200; i++)); do
    if grep -q 'Server is ready' "$scratch/server.log"; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then cat "$scratch/server.log"; exit 1; fi
    sleep .025
done
endpoint="nats://127.0.0.1:$port"
"$server" -v
timeout 15 "$scratch/go" "$endpoint" setup
timeout 20 "$scratch/odin" "$endpoint"
timeout 15 "$scratch/go" "$endpoint" verify
if [[ -n ${NRC_ROOT:-} ]]; then
    export HEGEL_LIBHEGEL_PATH=${HEGEL_LIBHEGEL_PATH:-"$NRC_ROOT/.hegel/libhegel-0.47.1/libhegel-linux-amd64.so"}
    odin test tools/hegel-consumers -collection:nrc="$NRC_ROOT" -out:"$scratch/properties" \
        -define:HEGEL_REQUIRED=true -define:ODIN_TEST_THREADS=1 -define:ODIN_TEST_FAIL_ON_BAD_MEMORY=true
fi
