#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

: "${NRC_ROOT:?Set NRC_ROOT to the NRC checkout with the Odin Hegel bindings}"
export HEGEL_LIBHEGEL_PATH=${HEGEL_LIBHEGEL_PATH:-"$NRC_ROOT/.hegel/libhegel-0.47.1/libhegel-linux-amd64.so"}
mkdir -p .amp/in
scratch=$(mktemp -d .amp/in/hegel.XXXXXX)
trap 'rm -rf "$scratch"' EXIT

# Compile the property in the client package without exporting parser internals
# or requiring NRC when building the client itself.
cp nats/*.odin tools/hegel/protocol_test.odin "$scratch/"
cp -R nats/wswire "$scratch/"
odin test "$scratch" -collection:nrc="$NRC_ROOT" -out:"$scratch/tests" \
    -define:HEGEL_REQUIRED=true -define:ODIN_TEST_THREADS=1 \
    -define:ODIN_TEST_FAIL_ON_BAD_MEMORY=true
