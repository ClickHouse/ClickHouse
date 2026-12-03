#!/bin/bash
# Verify that the temporary server of the initialization accepts only local connections when the configuration files
# have several `listen_host` and `interserver_listen_host` entries. The entrypoint replaces them from the command line,
# where a `listen_host` replaces only the entry with the same key (`listen_host`, `listen_host[1]`, ...): the others
# used to stay, and with `listen_reuse_port` they did not even fail to bind next to the replaced one.
# The streaming exchange of distributed queries has its own `streaming_exchange_listen_host`: the temporary server
# has no listener for it. A protocol with its own `host` is checked in `clickhouse-initdb-protocol-in-config`.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

cid="$(
  docker run -d \
    -e CLICKHOUSE_PASSWORD=listen_test_password \
    -v "$dir/initdb.sql":/docker-entrypoint-initdb.d/initdb.sql:ro \
    -v "$dir/listen.xml":/etc/clickhouse-server/config.d/listen.xml:ro \
    --name "$(cname)" \
    "$image"
)"
trap '[ $? -eq 0 ] || dumpServerLogs "$cid"; docker rm -vf "$cid" > /dev/null' EXIT

remoteQuery() {
  docker run --rm --link "$cid":clickhouse "$image" \
    clickhouse-client --host clickhouse --password listen_test_password --connect_timeout 2 --query "$*"
}

# Whether a port accepts TCP connections from another container. Not every port speaks the native protocol, so
# the client may fail on an open one too, but only a closed port fails with `Connection refused`.
portOpen() {
  local port="$1" out
  out="$(timeout 60 docker run --rm --link "$cid":clickhouse "$image" \
    clickhouse-client --host clickhouse --port "$port" --connect_timeout 2 --receive_timeout 2 --send_timeout 2 \
    --query 'SELECT 1' 2>&1 || true)"
  ! grep -F 'Connection refused' > /dev/null <<< "$out"
}

# Whether the entrypoint is still at the initialization: the main process of the container is not the server yet.
initializing() {
  local pid
  pid="$(docker inspect -f '{{.State.Pid}}' "$cid")"
  [ "$(docker top "$cid" -eo pid,args | awk -v pid="$pid" '$1 == pid { print $2 }')" != clickhouse-server ]
}

# Wait until the init script runs: its slow query keeps the temporary server up.
for _ in $(seq 1 120); do
  docker logs "$cid" 2>&1 | grep -F 'initdb.sql' > /dev/null && break
  [ "$(docker inspect -f '{{.State.Running}}' "$cid")" = true ] || { echo "the container stopped" >&2; exit 1; }
  sleep 1
done
docker logs "$cid" 2>&1 | grep -F 'initdb.sql' > /dev/null

# The query runs for 45 seconds, so the temporary server is still the one serving here.
# The native port is on `listen_host`, the interserver port is on `interserver_listen_host`, and the streaming
# exchange port is on `streaming_exchange_listen_host`.
for port in 9000 9009 19004; do
  if portOpen "$port" && initializing; then
    echo "the temporary server accepts remote connections on port $port during the initialization" >&2
    exit 1
  fi
done
if ! initializing; then
  echo "the initialization finished before its listeners were checked" >&2
  exit 1
fi

# Afterwards, the server listens on the network, as the configuration requests: a password is set.
# shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
. "$TESTS_LIB_DIR/retry.sh" \
  --tries 20 \
  --sleep "$CLICKHOUSE_TEST_SLEEP" \
  remoteQuery SELECT 1
portOpen 9009
