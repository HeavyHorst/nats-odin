#!/usr/bin/env bash
# Run the Object Store delete ACL fixture against a local broker.
set -euo pipefail
cd "$(dirname "$0")/.."
server=${NATS_SERVER:-nats-server}
port=${NATS_PORT:-4422}
mkdir -p .amp/in
scratch=$(mktemp -d .amp/in/object-permissions.XXXXXX)
server_pid=
cleanup() {
    local result=$?
    if [[ -n $server_pid ]]; then kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; fi
    if ((result != 0)) && [[ -f $scratch/server.log ]]; then cat "$scratch/server.log" >&2; fi
    rm -rf "$scratch"
}
trap cleanup EXIT

cat >"$scratch/server.conf" <<'EOF'
authorization: {
    users: [
        {user: admin, password: test},
        {user: info-delete, password: test, permissions: {
            publish: {allow: ["$JS.API.STREAM.INFO.OBJ_DELETE_ACL", "$JS.API.STREAM.DELETE.OBJ_DELETE_ACL"]}
            subscribe: {allow: ["_INBOX.>"]}
        }},
        {user: delete-only, password: test, permissions: {
            publish: {allow: ["$JS.API.STREAM.DELETE.OBJ_DELETE_ACL"]}
            subscribe: {allow: ["_INBOX.>"]}
        }}
    ]
}
EOF
odin build tools/probe -out:"$scratch/odin"
"$server" -a 127.0.0.1 -p "$port" -js -sd "$scratch/store" -c "$scratch/server.conf" >"$scratch/server.log" 2>&1 &
server_pid=$!
for ((attempt = 0; attempt < 200; attempt++)); do
    if grep -qF 'Server is ready' "$scratch/server.log"; then
        timeout 10 "$scratch/odin" object "127.0.0.1:$port" delete-permissions
        exit
    fi
    if ! kill -0 "$server_pid" 2>/dev/null; then break; fi
    sleep .025
done
echo 'NATS did not start' >&2
exit 1
