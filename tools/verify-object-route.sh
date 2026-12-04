#!/usr/bin/env bash
# Run Object Store Route and Go interop against disposable local brokers.
set -euo pipefail
cd "$(dirname "$0")/.."

server=${NATS_SERVER:-nats-server}
port=${NATS_PORT:-4680}
mkdir -p .amp/in
scratch=$(realpath "$(mktemp -d .amp/in/object-route.XXXXXX)")
pids=()
cleanup() {
    local result=$?
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; done
    if ((result != 0)); then for log in "$scratch"/*.log; do [[ ! -f $log ]] || cat "$log" >&2; done; fi
    rm -rf "$scratch"
}
trap cleanup EXIT
"$server" -v

cat > "$scratch/hub.conf" <<EOF
server_name: HUB
listen: 127.0.0.1:$port
jetstream { domain: OBJECT_HUB, store_dir: "$scratch/hub" }
leafnodes { listen: 127.0.0.1:$((port + 1)) }
EOF
# The two same-name buckets share a data subject. Isolate only that subject;
# remote writes to ROUTE_WRITES still travel unprefixed across the leaf link.
cat > "$scratch/leaf.conf" <<EOF
server_name: LEAF
listen: 127.0.0.1:$((port + 2))
jetstream { domain: OBJECT_LEAF, store_dir: "$scratch/leaf" }
leafnodes { remotes: [{url: "leaf://127.0.0.1:$((port + 1))", deny_imports: ['\$O.ROUTE_SHARED.>'], deny_exports: ['\$O.ROUTE_SHARED.>']}] }
EOF
cat > "$scratch/import.conf" <<EOF
listen: 127.0.0.1:$((port + 3))
jetstream { store_dir: "$scratch/accounts" }
accounts {
 A: {
  jetstream: enabled
  users: [{user: a, password: test-a}]
  exports: [{service: '\$JS.API.>', response_type: stream}, {service: '\$O.ROUTE_WRITES.>'},
            {stream: 'objectRouteInbox.>'}]
 }
 I: {
  jetstream: enabled
  users: [{user: i, password: test-i}]
  imports: [{service: {account: A, subject: '\$JS.API.>'}, to: 'fromObject.>'},
            {service: {account: A, subject: '\$O.ROUTE_WRITES.>'}},
            {stream: {account: A, subject: 'objectRouteInbox.>'}}]
 }
}
EOF

wait_for_log() {
    local pattern=$1 log=$2 pid=$3
    for ((attempt = 0; attempt < 100; attempt++)); do
        if grep -qF "$pattern" "$log"; then return; fi
        if ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep .05
    done
    echo "did not observe: $pattern" >&2
    return 1
}

for name in hub leaf import; do
    "$server" -c "$scratch/$name.conf" > "$scratch/$name.log" 2>&1 &
    pids+=("$!")
    wait_for_log 'Server is ready' "$scratch/$name.log" "$!"
done
wait_for_log 'Leafnode connection created' "$scratch/leaf.log" "${pids[1]}"
(cd tools/go-bench && go build -mod=readonly -o "$scratch/go" ./object)
odin build tools/probe -out:"$scratch/odin"

for mode in domain prefix; do
    if [[ $mode == domain ]]; then
        endpoint="127.0.0.1:$((port + 2))"
        client="nats://$endpoint"
        owner="nats://127.0.0.1:$port"
    else
        endpoint="127.0.0.1:$((port + 3))"
        client="nats://i:test-i@$endpoint"
        owner="nats://a:test-a@$endpoint"
    fi
    timeout 15 "$scratch/go" "$client" route-setup "$owner" "$mode"
    timeout 20 "$scratch/odin" object "$endpoint" "route-$mode"
    timeout 15 "$scratch/go" "$client" route-verify "$owner" "$mode"
done
