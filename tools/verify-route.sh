#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

server=${NATS_SERVER:-nats-server}
port=${NATS_PORT:-4670}
mkdir -p .amp/in
scratch=$(realpath "$(mktemp -d .amp/in/jetstream-route.XXXXXX)")
printf -v long_prefix '%0128d' 0
pids=()
trap 'for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; done; rm -rf "$scratch"' EXIT
version=$("$server" -v)
printf '%s\n' "$version"
ack_v2=
if [[ $version == 'nats-server: v2.15.3' ]]; then ack_v2='feature_flags { js_ack_fc_v2: true }'; fi
hub_domain='Québec/eu'

cat > "$scratch/hub.conf" <<EOF
server_name: HUB
listen: 127.0.0.1:$port
$ack_v2
jetstream { domain: "$hub_domain", store_dir: "$scratch/hub" }
leafnodes { listen: 127.0.0.1:$((port + 1)) }
EOF
cat > "$scratch/leaf.conf" <<EOF
server_name: LEAF
listen: 127.0.0.1:$((port + 2))
jetstream { domain: LEAF, store_dir: "$scratch/leaf" }
leafnodes { remotes: [{url: "leaf://127.0.0.1:$((port + 1))"}] }
EOF
cat > "$scratch/import.conf" <<EOF
listen: 127.0.0.1:$((port + 3))
jetstream { store_dir: "$scratch/accounts" }
accounts {
 A: {
  jetstream: enabled
  users: [{user: a, password: test-a}]
  exports: [{service: '\$JS.API.>', response_type: stream}, {service: '\$KV.>'},
            {service: '\$JS.ACK.>'}, {stream: 'routeInbox.>'}]
 }
 I: {
  jetstream: enabled
  users: [{user: i, password: test-i}]
  imports: [{service: {account: A, subject: '\$JS.API.>'}, to: 'fromA.>'},
            {service: {account: A, subject: '\$JS.API.>'}, to: 'fromRead.>'},
            {service: {account: A, subject: '\$JS.API.>'}, to: '$long_prefix.>'},
            {service: {account: A, subject: '\$KV.>'}, to: 'fromA.\$KV.>'},
            {service: {account: A, subject: '\$KV.>'}, to: '$long_prefix.\$KV.>'},
            {service: {account: A, subject: '\$JS.ACK.>'}},
            {stream: {account: A, subject: 'routeInbox.>'}}]
 }
}
EOF

wait_for_log() {
    local pattern=$1 log=$2 pid=$3
    for ((attempt = 0; attempt < 100; attempt++)); do
        if grep -q "$pattern" "$log"; then return; fi
        if ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep .05
    done
    cat "$log" >&2
    return 1
}

for name in hub leaf import; do
    "$server" -c "$scratch/$name.conf" > "$scratch/$name.log" 2>&1 &
    pids+=("$!")
    wait_for_log 'Server is ready' "$scratch/$name.log" "$!"
done
wait_for_log 'Leafnode connection created' "$scratch/leaf.log" "${pids[1]}"
(cd tools/go-bench && go build -mod=readonly -o "$scratch/go" ./route)
"$scratch/go" "nats://127.0.0.1:$port" "nats://127.0.0.1:$((port + 2))" domain "$hub_domain"
"$scratch/go" "nats://a:test-a@127.0.0.1:$((port + 3))" "nats://i:test-i@127.0.0.1:$((port + 3))" prefix fromA
odin build tools/probe -out:"$scratch/odin"
timeout 20 "$scratch/odin" jetstream-route "127.0.0.1:$((port + 2))" "127.0.0.1:$port" "domain${ack_v2:+-v2}"
timeout 20 "$scratch/odin" jetstream-route "127.0.0.1:$((port + 3))" "127.0.0.1:$((port + 3))" prefix
