#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
port=${NATS_PORT:-7201}
mkdir -p .amp/in
scratch=$(mktemp -d .amp/in/consumer-wire.XXXXXX)
pid=
trap 'if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi; rm -rf "$scratch"' EXIT
odin build tools/consumer-probe -out:"$scratch/odin"
python3 tools/consumer-probe/pull_peer.py "$port" >"$scratch/peer.log" 2>&1 &
pid=$!
for ((i=0; i<200; i++)); do
    if grep -q '^READY$' "$scratch/peer.log"; then break; fi
    if ! kill -0 "$pid" 2>/dev/null; then cat "$scratch/peer.log"; exit 1; fi
    sleep .025
done
result=0
timeout 12 "$scratch/odin" "nats://127.0.0.1:$port" wire || result=$?
if ((result == 0)); then wait "$pid" || result=$?; fi
cat "$scratch/peer.log"
exit "$result"
