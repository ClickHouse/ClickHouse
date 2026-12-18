#!/bin/bash
# Verify that the temporary server of the initialization accepts only local connections, even when the server
# arguments override `listen_host`, add a repeated `listen_host[1]`, a protocol with its own `host`, or the streaming
# exchange of distributed queries with its own `streaming_exchange_listen_host`: an init script may be what sets the password, as here with
# `CLICKHOUSE_SKIP_USER_SETUP=1`, and until it is done the server must not be reachable from the network.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"
name="$(cname)"

cid="$(
  docker run -d \
    -e CLICKHOUSE_SKIP_USER_SETUP=1 \
    -v "$dir/../clickhouse-initdb-protocol-in-config/initdb.sql":/docker-entrypoint-initdb.d/initdb.sql:ro \
    --name "$name" \
    --hostname "$name" \
    "$image" \
    -- --listen_host=0.0.0.0 --listen_host[1]="$name" \
    --protocols.bootstrap.type=tcp --protocols.bootstrap.host=0.0.0.0 --protocols.bootstrap.port=19002 \
    --distributed_query.streaming_exchange_port=19004 --distributed_query.streaming_exchange_listen_host=0.0.0.0
)"
trap '[ $? -eq 0 ] || dumpServerLogs "$cid"; docker rm -vf "$cid" > /dev/null' EXIT

remoteQueryOnPort() {
  local port="$1"
  shift
  docker run --rm --link "$cid":clickhouse "$image" \
    clickhouse-client --host clickhouse --port "$port" --connect_timeout 2 --query "$*"
}

remoteQuery() {
  remoteQueryOnPort 9000 "$@"
}

# A client inside the container that connects to the address of the container in the network of the containers
# instead of the loopback interface: a server that listens only on the loopback interface refuses the connection.
# It needs no other container, which takes seconds to start.
networkClient() {
  local address
  address="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$cid")"
  docker exec "$cid" clickhouse-client --host "$address" --connect_timeout 2 "$@"
}

# Whether a port accepts TCP connections on the network address. Not every port speaks the native protocol, so
# the client may fail on an open one too, but only a closed port fails with `Connection refused`.
portOpen() {
  local port="$1" out
  out="$(networkClient --port "$port" --receive_timeout 2 --send_timeout 2 --query 'SELECT 1' 2>&1 || true)"
  ! grep -F 'Connection refused' > /dev/null <<< "$out"
}

# Whether the entrypoint is still at the initialization: the main process of the container is not the server yet.
initializing() {
  local pid
  pid="$(docker inspect -f '{{.State.Pid}}' "$cid")"
  [ "$(docker top "$cid" -eo pid,args | awk -v pid="$pid" '$1 == pid { print $2 }')" != clickhouse-server ]
}

# Whether the streaming exchange port accepts TCP connections from another container. It speaks its own protocol, so
# the client fails on it anyway, but only a closed port fails with `Connection refused`.
exchangeOpen() {
  local out
  # Short timeouts: an open exchange port may not answer the client's hello at all.
  out="$(timeout 30 docker run --rm --link "$cid":clickhouse "$image" \
    clickhouse-client --host clickhouse --port 19004 --connect_timeout 2 --receive_timeout 2 --send_timeout 2 \
    --query 'SELECT 1' 2>&1 || true)"
  ! grep -F 'Connection refused' > /dev/null <<< "$out"
}

# Wait until the init script runs: it keeps the temporary server up until the table `initdb_checked` is created.
for _ in $(seq 1 120); do
  docker logs "$cid" 2>&1 | grep -F 'initdb.sql' > /dev/null && break
  [ "$(docker inspect -f '{{.State.Running}}' "$cid")" = true ] || { echo "the container stopped" >&2; exit 1; }
  sleep 1
done
docker logs "$cid" 2>&1 | grep -F 'initdb.sql' > /dev/null

# The native port on `listen_host` and `listen_host[1]`, the port of the protocol with its own `host`, and the
# streaming exchange port on `streaming_exchange_listen_host`.
for port in 9000 19002 19004; do
  if portOpen "$port" && initializing; then
    echo "the temporary server accepts remote connections on port $port during the initialization" >&2
    exit 1
  fi
done
if remoteQuery 'SELECT 1' > /dev/null 2>&1 && initializing; then
  echo "the temporary server accepts connections from another container during the initialization" >&2
  exit 1
fi
if [ "$(docker inspect -f '{{.State.Running}}' "$cid")" != true ]; then
  echo "the container stopped during the initialization" >&2
  exit 1
fi
if ! initializing; then
  echo "the initialization finished before its listeners were checked" >&2
  exit 1
fi

# The temporary server accepts local connections: let the init script finish.
docker exec "$cid" clickhouse-client --query 'CREATE TABLE default.initdb_checked (x UInt8) ENGINE = Memory'

# Afterwards, the server listens on the network, as the arguments request.
# shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
. "$TESTS_LIB_DIR/retry.sh" \
  --tries 20 \
  --sleep "$CLICKHOUSE_TEST_SLEEP" \
  remoteQuery SELECT 1
remoteQueryOnPort 19002 SELECT 1
# shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
. "$TESTS_LIB_DIR/retry.sh" \
  --tries 20 \
  --sleep "$CLICKHOUSE_TEST_SLEEP" \
  exchangeOpen

# The probes of the initialization see the listeners of the final server on the network address.
for port in 9000 19002 19004; do
  if ! portOpen "$port"; then
    echo "the server does not listen on port $port of the network address after the initialization" >&2
    exit 1
  fi
done
# And the main process is the server now: the check of the initialization above can tell the two apart.
if initializing; then
  echo "the main process of the container is not the server after the initialization" >&2
  exit 1
fi
