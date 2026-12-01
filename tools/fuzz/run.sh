#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

clang=${CLANG:-clang}
llvm_link=${LLVM_LINK:-llvm-link}
machine=$(uname -m)
runtime=$(find "$("$clang" -print-resource-dir)/lib" -name "libclang_rt.fuzzer_no_main-$machine.a" -print -quit)
if [[ ! -f $runtime ]]; then echo 'Missing Clang libFuzzer runtime' >&2; exit 1; fi

mkdir -p .amp/in/fuzz-artifacts
scratch=$(mktemp -d .amp/in/fuzz.XXXXXX)
trap 'rm -rf "$scratch"' EXIT
mkdir "$scratch/src" "$scratch/ir" "$scratch/corpus"
cp nats/*.odin tools/fuzz/target.odin "$scratch/src/"
cp -R nats/wswire "$scratch/src/"
odin build "$scratch/src" -build-mode:llvm-ir -sanitize:address -debug -out:"$scratch/ir"
"$llvm_link" -S "$scratch/ir"/*.ll -o "$scratch/combined.ll"
# Odin added ASan instrumentation; Clang adds only coverage to the IR.
"$clang" -c -O1 -g -fsanitize=fuzzer-no-link "$scratch/combined.ll" -o "$scratch/combined.o"
"$clang" -fsanitize=fuzzer-no-link,address -o "$scratch/fuzzer" \
    "$scratch/combined.o" "$runtime" -lstdc++ -lpthread -ldl -lm -lssl -lcrypto

export ASAN_OPTIONS=${ASAN_OPTIONS:-detect_leaks=0:abort_on_error=1}
if [[ ${1:-} == --replay ]]; then
    "$scratch/fuzzer" -runs=1 "${2:?Supply a crash artifact path}"
    exit
fi
printf '\001MSG subject 1 3\r\na\000b\r\nPING\r\n' >"$scratch/corpus/message"
printf '\017MSG subject 1 reply 0\r\n\r\nPONG\r\n' >"$scratch/corpus/reply"
printf '\000MSG subject 1 1\r\nx\r!-ERR bad\r\n' >"$scratch/corpus/malformed"
printf '\037INFO {}\r\n+OK\r\n-ERR bad\r\n' >"$scratch/corpus/control"
printf '\003HMSG inbox 1 16 16\r\nNATS/1.0 503\r\n\r\n\r\n' >"$scratch/corpus/status"
printf '\005HMSG inbox 1 reply 12 15\r\nNATS/1.0\r\n\r\na\000b\r\n' >"$scratch/corpus/headers"
"$scratch/fuzzer" -max_len=8192 -max_total_time=30 -print_final_stats=1 \
    -artifact_prefix=.amp/in/fuzz-artifacts/ "$@" "$scratch/corpus"
