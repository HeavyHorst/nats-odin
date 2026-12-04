#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

: "${NRC_ROOT:?Set NRC_ROOT to the NRC checkout with the Odin Hegel bindings}"
export HEGEL_LIBHEGEL_PATH=${HEGEL_LIBHEGEL_PATH:-"$NRC_ROOT/.hegel/libhegel-0.47.1/libhegel-linux-amd64.so"}
port=${NATS_PORT:-5210}
server=${NATS_SERVER:-nats-server}
mkdir -p .amp/in
scratch=$(mktemp -d .amp/in/hegel-kv.XXXXXX)
server_pid=
cleanup() {
    if [[ -n $server_pid ]]; then kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; fi
    rm -rf "$scratch"
}
trap cleanup EXIT

# Reuse the public-API probe callbacks without adding an NRC dependency to
# normal builds. Preserve their relative imports in the disposable package.
mkdir -p "$scratch/tools/probe"
cp tools/probe/*.odin tools/hegel/kv_test.odin "$scratch/tools/probe/"
for package in jetstream nats micro; do
    if [[ -d $package ]]; then ln -s "$PWD/$package" "$scratch/$package"; fi
done
"$server" -js -a 127.0.0.1 -p "$port" -sd "$scratch/store" >"$scratch/server.log" 2>&1 &
server_pid=$!
ready=false
for ((attempt = 0; attempt < 200; attempt++)); do
    if grep -qF 'Server is ready' "$scratch/server.log"; then ready=true; break; fi
    if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
    sleep .025
done
if [[ $ready != true ]]; then cat "$scratch/server.log" >&2; exit 1; fi
odin test "$scratch/tools/probe" -collection:nrc="$NRC_ROOT" -out:"$scratch/tests" \
    -define:HEGEL_REQUIRED=true -define:ODIN_TEST_THREADS=1 \
    -define:ODIN_TEST_FAIL_ON_BAD_MEMORY=true -define:KV_HEGEL_ENDPOINT="127.0.0.1:$port"
