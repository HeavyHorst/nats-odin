#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

mode=${1:-test}
case "$mode" in test|bench|auth|tls|reconnect|heartbeat|permissions|core|ws|wss|jetstream|jetstream-replicas|kv|micro|object) ;; *) echo "usage: bash tools/verify.sh [test|bench|auth|tls|reconnect|heartbeat|permissions|core|ws|wss|jetstream|jetstream-replicas|kv|micro|object]" >&2; exit 2 ;; esac
port=${NATS_PORT:-4422}
server=${NATS_SERVER:-nats-server}
mkdir -p .amp/in
scratch=$(mktemp -d .amp/in/verify.XXXXXX)
server_pid=
secondary_pid=
cluster_pids=()
probe_pid=
proxy_pid=
cleanup() {
    if [[ -n $probe_pid ]]; then kill "$probe_pid" 2>/dev/null || true; wait "$probe_pid" 2>/dev/null || true; fi
    if [[ -n $proxy_pid ]]; then kill "$proxy_pid" 2>/dev/null || true; wait "$proxy_pid" 2>/dev/null || true; fi
    if [[ -n $server_pid ]]; then kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; fi
    if [[ -n $secondary_pid ]]; then kill "$secondary_pid" 2>/dev/null || true; wait "$secondary_pid" 2>/dev/null || true; fi
    if ((${#cluster_pids[@]})); then
        kill "${cluster_pids[@]}" 2>/dev/null || true
        wait "${cluster_pids[@]}" 2>/dev/null || true
    fi
    rm -rf "$scratch"
}
trap cleanup EXIT

wait_for_log() {
    local message=$1 log=$2 pid=$3
    for ((attempt = 0; attempt < 200; attempt++)); do
        if grep -qF "$message" "$log"; then return; fi
        if ! kill -0 "$pid" 2>/dev/null; then break; fi
        sleep .025
    done
    cat "$log" >&2
    echo "did not observe: $message" >&2
    return 1
}

server_prefix=()
client_prefix=()
if [[ -n ${SERVER_CPUS:-} ]]; then server_prefix=(taskset -c "$SERVER_CPUS"); fi
if [[ -n ${CLIENT_CPUS:-} ]]; then client_prefix=(taskset -c "$CLIENT_CPUS"); fi
probe_flags=()
object_peak_env=()
if [[ $mode == object && ${OBJECT_PROBE_PEAK:-0} == 1 ]]; then
    "${CC:-cc}" -std=c11 -O2 -Wall -Wextra -shared -fPIC tools/object_heap_probe.c -o "$scratch/object-heap.so"
    probe_flags+=(-define:OBJECT_PROBE_PEAK=true)
    object_peak_env=(env "LD_PRELOAD=$PWD/$scratch/object-heap.so")
fi
odin build tools/probe -o:speed -out:"$scratch/odin" "${probe_flags[@]}"
endpoint="127.0.0.1:$port"
if [[ $mode == jetstream-replicas ]]; then
    for i in 0 1 2; do
        first_peer=$((port + 3 + (i + 1) % 3))
        second_peer=$((port + 3 + (i + 2) % 3))
        cat >"$scratch/r$i.conf" <<EOF
server_name: replica-$i
server_tags: [kv-eligible]
jetstream { store_dir: "$scratch/store-$i" }
cluster {
    name: odin-replica-probe
    listen: 127.0.0.1:$((port + 3 + i))
    routes: [nats://127.0.0.1:$first_peer, nats://127.0.0.1:$second_peer]
}
EOF
        "$server" -a 127.0.0.1 -p "$((port + i))" -c "$scratch/r$i.conf" >"$scratch/r$i.log" 2>&1 &
        cluster_pids+=("$!")
    done
    for i in 0 1 2; do
        wait_for_log 'Server is ready' "$scratch/r$i.log" "${cluster_pids[i]}" || { cat "$scratch"/r*.log >&2; exit 1; }
    done
    # Wait for the leader itself, not a follower's view of the election.
    for ((attempt = 0; ; attempt++)); do
        if grep -qF 'Self is new JetStream cluster metadata leader' "$scratch"/r*.log; then break; fi
        if ((attempt >= 400)); then
            echo 'JetStream metadata leader did not start' >&2
            cat "$scratch"/r*.log >&2
            exit 1
        fi
        sleep .025
    done
    # The R3 create in the probe checks placement readiness after election.
    {
        timeout 15 "$scratch/odin" jetstream-replicas "$endpoint" &&
        timeout 15 "$scratch/odin" kv "$endpoint" management-replicas &&
        timeout 20 "$scratch/odin" kv "$endpoint" config-replicas
    } || { result=$?; cat "$scratch"/r*.log >&2; exit "$result"; }
    exit
fi
if [[ $mode == micro ]]; then
    "$server" -a 127.0.0.1 -p "$port" >"$scratch/server.log" 2>&1 &
    server_pid=$!
    wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
    timeout 15 "$scratch/odin" micro "$endpoint"
    (cd tools/go-bench && go build -mod=readonly -o "../../$scratch/go" ./micro)
    timeout 15 "$scratch/odin" micro-go "$endpoint" >"$scratch/micro.log" 2>&1 &
    probe_pid=$!
    wait_for_log MICRO_GO_READY "$scratch/micro.log" "$probe_pid"
    timeout 10 "$scratch/go" "$endpoint"
    wait "$probe_pid" || { cat "$scratch/micro.log" >&2; exit 1; }
    probe_pid=
    kill "$server_pid"
    wait "$server_pid"
    server_pid=
    for denied in primary secondary; do
        cat >"$scratch/$denied.conf" <<EOF
authorization { users: [{user: limited, password: test, permissions: {
    subscribe: {deny: ["micro.$denied"]}
}}] }
EOF
    done
    "$server" -a 127.0.0.1 -p "$port" -c "$scratch/secondary.conf" >"$scratch/primary.log" 2>&1 &
    server_pid=$!
    "$server" -a 127.0.0.1 -p "$((port + 1))" -c "$scratch/primary.conf" >"$scratch/secondary.log" 2>&1 &
    secondary_pid=$!
    wait_for_log 'Server is ready' "$scratch/primary.log" "$server_pid"
    wait_for_log 'Server is ready' "$scratch/secondary.log" "$secondary_pid"
    timeout 10 "$scratch/odin" micro-permissions "$endpoint"
    exit
fi
if [[ $mode == jetstream || $mode == kv || $mode == object ]]; then
    jetstream_config=()
    if [[ $mode == kv ]]; then
        echo 'jetstream { limits { max_request_batch: 16 } }' >"$scratch/kv.conf"
        jetstream_config=(-c "$scratch/kv.conf")
    fi
    start_jetstream() {
        "$server" -a 127.0.0.1 -p "$port" -js -sd "$scratch/store" "${jetstream_config[@]}" >"$scratch/server.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
    }
    "$server" -v
    start_jetstream
    if [[ $mode == object ]]; then
        timeout 30 "$scratch/odin" object "$endpoint" local
        timeout 15 "$scratch/odin" object "$endpoint" watch
        (cd tools/go-bench && go build -mod=readonly -o "../../$scratch/go" ./object)
        timeout 15 "$scratch/go" "$endpoint" setup
        timeout 30 "$scratch/odin" object "$endpoint" go
        timeout 15 "$scratch/go" "$endpoint" verify
        timeout 15 "$scratch/odin" object "$endpoint" go-rename
        timeout 15 "$scratch/go" "$endpoint" parity-setup
        timeout 30 "${object_peak_env[@]}" "$scratch/odin" object "$endpoint" parity
        timeout 15 "$scratch/go" "$endpoint" parity-verify
        python3 tools/object_peer.py "$((port + 1))" "$port" >"$scratch/object-peer.log" 2>&1 &
        proxy_pid=$!
        wait_for_log LISTENING "$scratch/object-peer.log" "$proxy_pid"
        timeout 15 "$scratch/odin" object "127.0.0.1:$((port + 1))" lost-ack || { cat "$scratch/object-peer.log" >&2; exit 1; }
        wait "$proxy_pid" || { cat "$scratch/object-peer.log" >&2; exit 1; }
        proxy_pid=
        kill "$server_pid"
        wait "$server_pid"
        server_pid=
        python3 tools/object_scan_peer.py "$((port + 1))" >"$scratch/object-scan-peer.log" 2>&1 &
        proxy_pid=$!
        wait_for_log LISTENING "$scratch/object-scan-peer.log" "$proxy_pid"
        timeout 10 "$scratch/odin" object "127.0.0.1:$((port + 1))" scan-script || { cat "$scratch/object-scan-peer.log" >&2; exit 1; }
        wait "$proxy_pid" || { cat "$scratch/object-scan-peer.log" >&2; exit 1; }
        proxy_pid=
        "$server" -a 127.0.0.1 -p "$port" >"$scratch/server.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
        timeout 15 "$scratch/odin" object "$endpoint" race
        exit
    fi
    if [[ $mode == kv ]]; then
        timeout 15 "$scratch/odin" kv "$endpoint" bulk
        timeout 15 "$scratch/odin" kv "$endpoint" topology
        timeout 15 "$scratch/odin" kv "$endpoint" recover
        timeout 15 "$scratch/odin" kv "$endpoint" config
        timeout 15 "$scratch/odin" kv "$endpoint" ttl
        (cd tools/go-bench && go build -mod=readonly -o "../../$scratch/go" ./kv)
        timeout 10 "$scratch/go" "$endpoint" parity-setup
        timeout 15 "$scratch/odin" kv "$endpoint" parity
        timeout 10 "$scratch/go" "$endpoint" parity-verify
        timeout 10 "$scratch/go" "$endpoint" setup
        timeout 15 "$scratch/odin" kv "$endpoint" core
        timeout 10 "$scratch/go" "$endpoint" exchange
        kill "$server_pid"
        wait "$server_pid"
        server_pid=
        start_jetstream
        timeout 10 "$scratch/odin" kv "$endpoint" after-restart
        kill "$server_pid"
        wait "$server_pid"
        server_pid=
        cat >"$scratch/bulk.conf" <<'EOF'
jetstream { domain: BULK }
mappings {
    "$JS.API.STREAM.PURGE.KV_BULK_RACE": "bulk.purge.gate"
    "$JS.API.DIRECT.GET.KV_DIRECT_ORIGIN": "$JS.API.DIRECT.GET.KV_DIRECT_MIRROR"
}
EOF
        "$server" -a 127.0.0.1 -p "$port" -sd "$scratch/bulk-store" -c "$scratch/bulk.conf" >"$scratch/server.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
        timeout 15 "$scratch/odin" kv "$endpoint" bulk-race
        timeout 15 "$scratch/odin" kv "$endpoint" direct-mirror
        kill "$server_pid"
        wait "$server_pid"
        server_pid=
        cat >"$scratch/server.conf" <<'EOF'
authorization {
    users: [{user: probe, password: probe, permissions: {
        publish: {deny: ["$JS.API.STREAM.INFO.KV_DENIED"]}
    }}]
}
EOF
        "$server" -a 127.0.0.1 -p "$port" -c "$scratch/server.conf" >"$scratch/server.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
        timeout 10 "$scratch/odin" kv "$endpoint" errors
        python3 tools/kv_scan_peer.py "$((port + 1))" >"$scratch/peer.log" 2>&1 &
        proxy_pid=$!
        wait_for_log LISTENING "$scratch/peer.log" "$proxy_pid"
        timeout 10 "$scratch/odin" kv "127.0.0.1:$((port + 1))" scan-script || { cat "$scratch/peer.log" >&2; exit 1; }
        wait "$proxy_pid" || { cat "$scratch/peer.log" >&2; exit 1; }
        proxy_pid=
        exit
    fi
    timeout 15 "$scratch/odin" jetstream "$endpoint" core
    (cd tools/go-bench && go build -mod=readonly -o "../../$scratch/go" ./jetstream)
    timeout 15 "$scratch/odin" jetstream-stream-options "$endpoint"
    timeout 10 "$scratch/go" "$endpoint"
    timeout 10 "$scratch/go" "$endpoint" stream-options
    timeout 10 "$scratch/odin" jetstream "$endpoint" go-reply
    timeout 15 "$scratch/odin" jetstream "$endpoint" reconnect >"$scratch/probe.log" 2>&1 &
    probe_pid=$!
    wait_for_log PULL_WAITING "$scratch/probe.log" "$probe_pid"
    kill "$server_pid"
    wait "$server_pid"
    server_pid=
    start_jetstream
    result=0
    wait "$probe_pid" || result=$?
    probe_pid=
    cat "$scratch/probe.log"
    if [[ $result != 0 ]]; then cat "$scratch/server.log" >&2; fi
    if [[ $result != 0 ]]; then exit "$result"; fi
    timeout 15 "$scratch/odin" jetstream-consume-disconnect "$endpoint" >"$scratch/probe.log" 2>&1 &
    probe_pid=$!
    wait_for_log CONSUME_WAITING "$scratch/probe.log" "$probe_pid"
    kill -KILL "$server_pid"
    wait "$server_pid" 2>/dev/null || true
    server_pid=
    wait "$probe_pid" || { cat "$scratch/probe.log" >&2; exit 1; }
    probe_pid=
    cat "$scratch/probe.log"
    python3 tools/jetstream_pull_peer.py "$((port + 1))" push >"$scratch/push.log" 2>&1 &
    proxy_pid=$!
    wait_for_log LISTENING "$scratch/push.log" "$proxy_pid"
    timeout 10 "$scratch/odin" jetstream-push-script "127.0.0.1:$((port + 1))" || { cat "$scratch/push.log" >&2; exit 1; }
    wait "$proxy_pid" || { cat "$scratch/push.log" >&2; exit 1; }
    proxy_pid=
    python3 tools/jetstream_pull_peer.py "$((port + 1))" >"$scratch/pull.log" 2>&1 &
    proxy_pid=$!
    wait_for_log LISTENING "$scratch/pull.log" "$proxy_pid"
    timeout 10 "$scratch/odin" jetstream-pull-script "127.0.0.1:$((port + 1))" || { cat "$scratch/pull.log" >&2; exit 1; }
    wait "$proxy_pid" || { cat "$scratch/pull.log" >&2; exit 1; }
    proxy_pid=
    "$server" -a 127.0.0.1 -p "$port" >"$scratch/ordered.log" 2>&1 &
    server_pid=$!
    wait_for_log 'Server is ready' "$scratch/ordered.log" "$server_pid"
    timeout 10 "$scratch/odin" jetstream-ordered-script "$endpoint"
    timeout 10 "$scratch/odin" jetstream-stored-wire "$endpoint"
    timeout 10 "$scratch/odin" jetstream-stream-options-wire "$endpoint"
    python3 tools/jetstream_pull_peer.py "$((port + 1))" ordered-shutdown >"$scratch/ordered-shutdown.log" 2>&1 &
    proxy_pid=$!
    wait_for_log LISTENING "$scratch/ordered-shutdown.log" "$proxy_pid"
    timeout 10 "$scratch/odin" jetstream-ordered-shutdown "127.0.0.1:$((port + 1))" || { cat "$scratch/ordered-shutdown.log" >&2; exit 1; }
    wait "$proxy_pid" || { cat "$scratch/ordered-shutdown.log" >&2; exit 1; }
    proxy_pid=
    exit
fi
if [[ $mode == permissions ]]; then
    cat >"$scratch/server.conf" <<'EOF'
authorization: {
    users: [{user: limited, password: test, permissions: {
        publish: {deny: ["denied.>"]}
        subscribe: {deny: ["denied.>"]}
    }}]
}
EOF
    "$server" -a 127.0.0.1 -p "$port" -c "$scratch/server.conf" >"$scratch/server.log" 2>&1 &
    server_pid=$!
    wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
    timeout 10 "$scratch/odin" permissions "$endpoint"
    exit
fi
if [[ $mode == heartbeat ]]; then
    "$server" -a 127.0.0.1 -p "$((port + 2))" >"$scratch/primary.log" 2>&1 &
    server_pid=$!
    "$server" -a 127.0.0.1 -p "$((port + 1))" >"$scratch/secondary.log" 2>&1 &
    secondary_pid=$!
    wait_for_log 'Server is ready' "$scratch/primary.log" "$server_pid"
    wait_for_log 'Server is ready' "$scratch/secondary.log" "$secondary_pid"
    python3 tools/heartbeat_proxy.py "$port" "$((port + 2))" "$scratch" >"$scratch/proxy.log" 2>&1 &
    proxy_pid=$!
    wait_for_log LISTENING "$scratch/proxy.log" "$proxy_pid"
    result=0
    timeout 10 "$scratch/odin" heartbeat "$endpoint" "$scratch" >"$scratch/probe.log" 2>&1 || result=$?
    cat "$scratch/proxy.log" "$scratch/probe.log"
    if [[ $result == 0 ]]; then grep -qF 'DROP:' "$scratch/proxy.log"; fi
    exit "$result"
fi
verify_reconnect() {
    "$server" -a 127.0.0.1 -p "$port" -c "$scratch/server.conf" >"$scratch/primary.log" 2>&1 &
    server_pid=$!
    "$server" -a 127.0.0.1 -p "$((port + 1))" -c "$scratch/server.conf" >"$scratch/secondary.log" 2>&1 &
    secondary_pid=$!
    wait_for_log 'Server is ready' "$scratch/primary.log" "$server_pid"
    wait_for_log 'Server is ready' "$scratch/secondary.log" "$secondary_pid"
    timeout 15 "$scratch/odin" reconnect "$endpoint" "$@" >"$scratch/reconnect.log" 2>&1 &
    probe_pid=$!
    wait_for_log PRIMARY_READY "$scratch/reconnect.log" "$probe_pid"
    kill "$server_pid"
    wait "$server_pid"
    server_pid=
    wait_for_log SECONDARY_READY "$scratch/reconnect.log" "$probe_pid"
    kill "$secondary_pid"
    wait "$secondary_pid"
    secondary_pid=
    local result=0
    wait "$probe_pid" || result=$?
    probe_pid=
    cat "$scratch/reconnect.log"
    return "$result"
}

if [[ $mode == tls || $mode == reconnect || $mode == wss ]]; then
    umask 077
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 1 \
        -subj /CN=Local-Test-CA -keyout "$scratch/ca.key" -out "$scratch/ca.pem" 2>"$scratch/openssl.log"
    for identity in server client; do
        openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc \
            -subj /CN=localhost -keyout "$scratch/$identity.key" -out "$scratch/$identity.csr" \
            2>>"$scratch/openssl.log"
        if [[ $identity == server ]]; then
            printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' >"$scratch/ext"
        else
            printf 'extendedKeyUsage=clientAuth\n' >"$scratch/ext"
        fi
        openssl x509 -req -in "$scratch/$identity.csr" -CA "$scratch/ca.pem" -CAkey "$scratch/ca.key" \
            -CAcreateserial -days 1 -extfile "$scratch/ext" -out "$scratch/$identity.pem" 2>>"$scratch/openssl.log"
    done
    if [[ $mode == wss ]]; then
        printf 'websocket { listen: "127.0.0.1:%s", tls { cert_file: "%s/server.pem", key_file: "%s/server.key" } }\n' \
            "$((port + 1))" "$scratch" "$scratch" >"$scratch/server.conf"
        "$server" -a 127.0.0.1 -p "$port" -c "$scratch/server.conf" >"$scratch/server.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
        timeout 15 "$scratch/odin" core "$endpoint" "wss://127.0.0.1:$((port + 1))" "$scratch/ca.pem"
        python3 tools/ws_close_peer.py "$((port + 2))" "$scratch/server.pem" "$scratch/server.key" >"$scratch/close.log" 2>&1 &
        proxy_pid=$!
        wait_for_log LISTENING "$scratch/close.log" "$proxy_pid"
        timeout 10 "$scratch/odin" ws-close "$endpoint" "wss://127.0.0.1:$((port + 2))" "$scratch/ca.pem" || { cat "$scratch/close.log"; exit 1; }
        wait "$proxy_pid" || { cat "$scratch/close.log"; exit 1; }
        proxy_pid=
        cat "$scratch/close.log"
        kill "$server_pid"
        wait "$server_pid"
        server_pid=

        # Both server certificates identify localhost, not the advertised IP.
        openssl x509 -req -in "$scratch/server.csr" -CA "$scratch/ca.pem" -CAkey "$scratch/ca.key" \
            -CAcreateserial -days 1 -extfile <(printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n') \
            -out "$scratch/server.pem" 2>>"$scratch/openssl.log"
        for offset in 1 3; do
            printf 'websocket { listen: "127.0.0.1:%s", advertise: "127.0.0.1:%s", tls { cert_file: "%s/server.pem", key_file: "%s/server.key" } }\n' \
                "$((port + offset))" "$((port + offset))" "$scratch" "$scratch" >"$scratch/ws-$offset.conf"
        done
        "$server" -a 127.0.0.1 -p "$port" -c "$scratch/ws-1.conf" -cluster "nats://127.0.0.1:$((port + 4))" \
            -cluster_name wss -client_advertise "$endpoint" >"$scratch/primary.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/primary.log" "$server_pid"
        timeout 15 "$scratch/odin" discovery "$endpoint" "wss://localhost:$((port + 1))" "$scratch/ca.pem" >"$scratch/discovery.log" 2>&1 &
        probe_pid=$!
        wait_for_log DISCOVERY_READY "$scratch/discovery.log" "$probe_pid"
        "$server" -a 127.0.0.1 -p "$((port + 2))" -c "$scratch/ws-3.conf" -cluster "nats://127.0.0.1:$((port + 5))" \
            -cluster_name wss -routes "nats://127.0.0.1:$((port + 4))" >"$scratch/secondary.log" 2>&1 &
        secondary_pid=$!
        wait_for_log 'Server is ready' "$scratch/secondary.log" "$secondary_pid"
        wait_for_log DISCOVERY_LEARNED "$scratch/discovery.log" "$probe_pid"
        kill "$server_pid"
        wait "$server_pid"
        server_pid=
        result=0
        wait "$probe_pid" || result=$?
        probe_pid=
        cat "$scratch/discovery.log"
        exit "$result"
    fi
    if [[ $mode == reconnect ]]; then
        printf 'ping_interval: "100ms"\nping_max: 1\n' >"$scratch/server.conf"
        verify_reconnect
        printf 'authorization: { token: "local-tls-test" }\ntls { cert_file: "%s/server.pem", key_file: "%s/server.key" }\n' \
            "$scratch" "$scratch" >"$scratch/server.conf"
        verify_reconnect "$scratch/ca.pem"
        "$server" -a 127.0.0.1 -p "$port" -cluster "nats://127.0.0.1:$((port + 3))" \
            -cluster_name discovery -client_advertise "$endpoint" >"$scratch/primary.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/primary.log" "$server_pid"
        timeout 15 "$scratch/odin" discovery "$endpoint" >"$scratch/discovery.log" 2>&1 &
        probe_pid=$!
        wait_for_log DISCOVERY_READY "$scratch/discovery.log" "$probe_pid"
        "$server" -a 127.0.0.1 -p "$((port + 1))" -cluster "nats://127.0.0.1:$((port + 4))" \
            -cluster_name discovery -client_advertise "127.0.0.1:$((port + 1))" \
            -routes "nats://127.0.0.1:$((port + 3))" >"$scratch/secondary.log" 2>&1 &
        secondary_pid=$!
        wait_for_log DISCOVERY_LEARNED "$scratch/discovery.log" "$probe_pid"
        kill "$server_pid"
        wait "$server_pid"
        server_pid=
        result=0
        wait "$probe_pid" || result=$?
        probe_pid=
        cat "$scratch/discovery.log"
        exit "$result"
    fi
    for tls_mode in info first mutual plain; do
        {
            printf 'ping_interval: "100ms"\nping_max: 1\nauthorization: { token: "local-tls-test" }\n'
            if [[ $tls_mode != plain ]]; then
                printf 'tls { cert_file: "%s/server.pem", key_file: "%s/server.key"\n' "$scratch" "$scratch"
                if [[ $tls_mode == first ]]; then printf 'handshake_first: true\n'; fi
                if [[ $tls_mode == mutual ]]; then printf 'verify: true\nca_file: "%s/ca.pem"\n' "$scratch"; fi
                printf '}\n'
            fi
        } >"$scratch/server.conf"
        "$server" -a 127.0.0.1 -p "$port" -c "$scratch/server.conf" >"$scratch/server.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
        timeout 15 "$scratch/odin" tls "$endpoint" "$tls_mode" "$scratch" || { cat "$scratch/server.log" >&2; exit 1; }
        kill "$server_pid"
        wait "$server_pid"
        server_pid=
    done
    python3 tools/tls_info_peer.py "$port" "$scratch/server.pem" "$scratch/server.key" >"$scratch/info-peer.log" 2>&1 &
    proxy_pid=$!
    wait_for_log LISTENING "$scratch/info-peer.log" "$proxy_pid"
    timeout 10 "$scratch/odin" tls-info-ldm "$endpoint" "$scratch/ca.pem" || { cat "$scratch/info-peer.log"; exit 1; }
    wait "$proxy_pid" || { cat "$scratch/info-peer.log"; exit 1; }
    proxy_pid=
    exit
fi
if [[ $mode == auth ]]; then
    (cd tools/go-bench && go run -mod=readonly ./fixtures "../../$scratch")
    for auth_mode in user token nkey creds jwt; do
        config=$auth_mode
        if [[ $auth_mode == jwt ]]; then config=creds; fi
        "$server" -a 127.0.0.1 -p "$port" -c "$scratch/$config.conf" >"$scratch/server.log" 2>&1 &
        server_pid=$!
        wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"
        timeout 15 "$scratch/odin" auth "$endpoint" "$auth_mode" "$scratch"
        kill "$server_pid"
        wait "$server_pid"
        server_pid=
    done
    exit
fi
if [[ $mode == ws ]]; then
    printf 'websocket { listen: "127.0.0.1:%s", no_tls: true }\n' "$((port + 1))" >"$scratch/server.conf"
    server_config=(-c "$scratch/server.conf")
elif [[ $mode == bench ]]; then
    (cd tools/go-bench && go build -mod=readonly -o "../../$scratch/go" .)
    server_config=()
else
    printf 'ping_interval: "100ms"\nping_max: 1\n' >"$scratch/server.conf"
    server_config=(-c "$scratch/server.conf")
fi
"${server_prefix[@]}" "$server" "${server_config[@]}" -a 127.0.0.1 -p "$port" >"$scratch/server.log" 2>&1 &
server_pid=$!
wait_for_log 'Server is ready' "$scratch/server.log" "$server_pid"

if [[ $mode == core ]]; then
    timeout 15 "$scratch/odin" core "$endpoint"
elif [[ $mode == ws ]]; then
    timeout 15 "$scratch/odin" core "$endpoint" "ws://127.0.0.1:$((port + 1))"
    python3 tools/ws_close_peer.py "$((port + 2))" >"$scratch/close.log" 2>&1 &
    proxy_pid=$!
    wait_for_log LISTENING "$scratch/close.log" "$proxy_pid"
    timeout 10 "$scratch/odin" ws-close "$endpoint" "ws://127.0.0.1:$((port + 2))" || { cat "$scratch/close.log"; exit 1; }
    wait "$proxy_pid" || { cat "$scratch/close.log"; exit 1; }
    proxy_pid=
    cat "$scratch/close.log"
elif [[ $mode == bench ]]; then
    echo 'client,payload_bytes,messages_per_sec,batch_mean_us'
    timeout 30 "${client_prefix[@]}" "$scratch/odin" bench "$endpoint"
    timeout 30 "${client_prefix[@]}" "$scratch/go" "$endpoint"
else
    timeout 15 "$scratch/odin" test "$endpoint"
    timeout 15 "$scratch/odin" disconnect "$endpoint" >"$scratch/disconnect.log" 2>&1 &
    probe_pid=$!
    wait_for_log 'READY' "$scratch/disconnect.log" "$probe_pid"
    kill "$server_pid"
    wait "$server_pid"
    server_pid=
    result=0
    wait "$probe_pid" || result=$?
    probe_pid=
    cat "$scratch/disconnect.log"
    exit "$result"
fi
