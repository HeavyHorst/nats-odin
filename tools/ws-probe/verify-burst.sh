#!/usr/bin/env bash
# Set WS_PORT to use a specific loopback port; otherwise let the OS pick one.
set -euo pipefail
cd "$(dirname "$0")/../.."
exclude=$(git rev-parse --git-path info/exclude)
if ! grep -Fxq '/.amp/in/' "$exclude"; then printf '\n/.amp/in/\n' >>"$exclude"; fi
mkdir -p .amp/in
scratch=$(mktemp -d .amp/in/ws-burst.XXXXXX)
pid=
trap 'if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi; rm -rf -- "$scratch"' EXIT

odin build tools/ws-probe -out:"$scratch/probe"
for mode in burst burst-stored; do
    log="$scratch/$mode.log"
    python3 tools/ws-probe/peer.py "$mode" "${WS_PORT:-0}" / >"$log" 2>&1 &
    pid=$!
    port=
    for ((i=0; i<200; i++)); do
        port=$(sed -n 's/^READY //p' "$log")
        [[ -n $port ]] && break
        kill -0 "$pid" 2>/dev/null || break
        sleep .025
    done
    if [[ -z $port ]]; then
        cat "$log" >&2
        echo "$mode: peer did not become ready" >&2
        exit 1
    fi
    result=0
    timeout 12 "$scratch/probe" burst "ws://127.0.0.1:$port" || result=$?
    if ((result == 0)); then
        wait "$pid" || result=$?
        pid=
    fi
    cat "$log"
    if ((result != 0)); then exit "$result"; fi
done
