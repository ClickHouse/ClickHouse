#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts `clickhouse keeper`, an entrypoint the fasttest build does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The keeper storage API maps REST methods onto keeper operations, with the status codes listed
# under "Storage API" in docs/concepts/features/tools-and-utilities/clickhouse-keeper-http-api.mdx:
# POST creates a node (201), PUT at `?version=<v>` sets its data (200), GET reads it back. A keeper
# error becomes a status of its own, so a create of a node that is already there, a set at a
# version the node is not at and a delete of a node that has a child are all refused as a conflict -
# and the node keeps the data it had.
# These paths are served only where `keeper_server.http_control.port` is set, which no stateless
# config does, hence the own keeper.
if ! "$CLICKHOUSE_BINARY" help 2>&1 | grep -qF 'clickhouse keeper [args]'; then
    exit 0
fi

TMP_DIR="$(mktemp -d "${CLICKHOUSE_TMP}/keeper_http_storage.XXXXXX")"
KPID=""
NODE="n_${CLICKHOUSE_DATABASE}"
# The storage directory must outlive its process, so a keeper is waited for before it is removed.
trap 'kill "$KPID" 2>/dev/null ; wait "$KPID" 2>/dev/null ; rm -rf "$TMP_DIR"' EXIT

# Three free ports are needed, and keeper refuses a raft port equal to its own tcp_port, so none may
# be left at 0. A block is drawn at random and a collision retried rather than probed for: nothing
# here differs between the concurrent copies, so a derived port repeats, and probe-then-bind races.
# The draw avoids the ephemeral range, which a loaded runner keeps nearly full with its own source
# ports and their TIME_WAIT; a pool of every port leaves one block, so that case falls back to all.
read -r EPH_LO EPH_HI <<< "$(cat /proc/sys/net/ipv4/ip_local_port_range 2>/dev/null)"
: "${EPH_LO:=32768}" "${EPH_HI:=60999}"
POOL_LO=1024 POOL_HI=$((EPH_LO - 1))
[ "$((EPH_LO - 1024))" -lt "$((65535 - EPH_HI))" ] && { POOL_LO=$((EPH_HI + 1)) ; POOL_HI=65535 ; }
POOL_BLOCKS=$(((POOL_HI - 2 - POOL_LO) / 4 + 1))
[ "$POOL_BLOCKS" -lt 256 ] && { POOL_LO=1024 ; POOL_HI=65535 ; POOL_BLOCKS=16128 ; }

# Readiness must be the listener of the keeper started here: a copy that drew the same block answers
# /ready too, and trusting that answer would send the requests to a keeper that copy then stops.
# Ownership is proven by the captured stream of this process, which names the address it listens on
# ("Listening for HTTP Control: <address>", programs/keeper/Keeper.cpp) once it holds the socket.
# `tail --pid` ends that wait the moment the keeper exits - which is what a keeper that lost the
# bind race does - and then the next block is drawn. /ready answers 503 until the raft leader is
# there, so curl's own retry waits for it, and nothing but this keeper can answer that retry.
OWNED=0 READY=000
for _ in $(seq 1 10); do
    HTTP_PORT=$((POOL_LO + RANDOM % POOL_BLOCKS * 4))
    BASE_URL="http://127.0.0.1:${HTTP_PORT}"
    OWNED=0 ; rm -rf "${TMP_DIR}/coordination" ; : > "${TMP_DIR}/keeper.out"
    cat > "${TMP_DIR}/keeper_config.xml" <<EOF
<clickhouse><listen_host>127.0.0.1</listen_host>
    <logger><level>information</level><console>1</console></logger>
    <keeper_server><server_id>1</server_id><tcp_port>$((HTTP_PORT + 1))</tcp_port>
        <http_control><port>${HTTP_PORT}</port></http_control>
        <storage_path>${TMP_DIR}/coordination</storage_path>
        <coordination_settings><force_sync>false</force_sync><raft_logs_level>warning</raft_logs_level>
            <heart_beat_interval_ms>100</heart_beat_interval_ms>
            <election_timeout_lower_bound_ms>200</election_timeout_lower_bound_ms>
            <election_timeout_upper_bound_ms>400</election_timeout_upper_bound_ms></coordination_settings>
        <raft_configuration><server><id>1</id><hostname>127.0.0.1</hostname>
            <port>$((HTTP_PORT + 2))</port></server></raft_configuration></keeper_server>
</clickhouse>
EOF

    "$CLICKHOUSE_BINARY" keeper --config="${TMP_DIR}/keeper_config.xml" > "${TMP_DIR}/keeper.out" 2>&1 &
    KPID=$!
    timeout 60 grep -qF "Listening for HTTP Control: ${BASE_URL}" \
        <(tail -n +1 -f --pid="$KPID" "${TMP_DIR}/keeper.out") && OWNED=1
    if [ "$OWNED" = 1 ]; then
        READY="$(${CLICKHOUSE_CURL} -o /dev/null -w '%{http_code}' --retry 6 --retry-connrefused \
                     --retry-delay 0 --retry-max-time 120 --max-time 10 "${BASE_URL}/ready")"
        [ "$READY" = 200 ] && kill -0 "$KPID" 2>/dev/null && break
    fi
    kill "$KPID" 2>/dev/null ; wait "$KPID" 2>/dev/null ; KPID=""
done

if [ -z "$KPID" ]; then
    echo "keeper did not become ready: owned=${OWNED} code=${READY}" >&2
    cat "${TMP_DIR}/keeper.out" >&2 ; exit 1
fi

# $1 = label, $2 = path, the rest = the request. Only the status is read: the body of a refused
# request is one fixed sentence, which says no more than the code it comes with.
function request()
{
    local label="$1" path="$2"
    shift 2
    printf '%s\t%s\n' "$label" "$(${CLICKHOUSE_CURL} -o /dev/null -w '%{http_code}' --max-time 10 \
        "$@" "${BASE_URL}/api/v1/storage${path}")"
}
# What a GET of the node decodes to, which is what the requests above did or did not write.
function node_data()
{
    printf 'the node holds\t%s\n' \
        "$(${CLICKHOUSE_CURL} --max-time 10 "${BASE_URL}/api/v1/storage/${NODE}")"
}

echo '--- a create of a node that is not there'
request 'POST' "/${NODE}" --data-binary 'first'
node_data

echo '--- a create of a node that is already there'
request 'POST the same path again' "/${NODE}" --data-binary 'second'
node_data

echo '--- a set at a version the node is not at, the node being at version 0'
request 'PUT ?version=42' "/${NODE}?version=42" -X PUT --data-binary 'third'
node_data

# The same request at the version the node is at goes through, so the two codes above are about the
# state of the node and not about the shape of the request.
echo '--- a set at the version the node is at'
request 'PUT ?version=0' "/${NODE}?version=0" -X PUT --data-binary 'third'
node_data

# At ?version=-1, which matches any version, a delete of a node that has a child is refused as a
# conflict as well, so this 409 comes from the child and not from the version, and the node stays.
echo '--- a delete of a node that has a child'
request 'POST a child' "/${NODE}/child" --data-binary 'child'
request 'DELETE ?version=-1' "/${NODE}?version=-1" -X DELETE
node_data
