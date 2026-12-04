#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."
: "${NRC_ROOT:?Set NRC_ROOT to the NRC checkout with the Odin Hegel bindings}"
export HEGEL_LIBHEGEL_PATH=${HEGEL_LIBHEGEL_PATH:-"$NRC_ROOT/.hegel/libhegel-0.47.1/libhegel-linux-amd64.so"}
port=${NATS_PORT:-5248}
server=${NATS_SERVER:-nats-server}
mkdir -p .amp/in
scratch=$(mktemp -d .amp/in/object-hegel.XXXXXX)
pid=
trap 'if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi; rm -rf "$scratch"' EXIT
"$server" -a 127.0.0.1 -p "$port" -js -sd "$scratch/store" >"$scratch/server.log" 2>&1 &
pid=$!
for ((attempt = 0; attempt < 200; attempt++)); do
    if grep -qF 'Server is ready' "$scratch/server.log"; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then cat "$scratch/server.log" >&2; exit 1; fi
    sleep .025
done
export NATS_ENDPOINT="127.0.0.1:$port"
odin test tools/hegel/object -collection:nrc="$NRC_ROOT" -out:"$scratch/tests" \
    -define:HEGEL_REQUIRED=true -define:ODIN_TEST_THREADS=1 \
    -define:ODIN_TEST_FAIL_ON_BAD_MEMORY=true
