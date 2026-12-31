#!/bin/bash
# Verify that the temporary server of the initialization accepts only local connections on every listener that the
# mounted configuration files define, not the server arguments:
# - a protocol with its own `host`: the entrypoint reads the protocols from the configuration files and gives each of
#   them a loopback address as its host for the temporary server;
# - several `listen_host` and `interserver_listen_host` entries: the entrypoint replaces them from the command line,
#   where a `listen_host` replaces only the entry with the same key (`listen_host`, `listen_host[1]`, ...): the others
#   used to stay, and with `listen_reuse_port` they did not even fail to bind next to the replaced one;
# - the streaming exchange of distributed queries, which has its own `streaming_exchange_listen_host`: the temporary
#   server has no listener for it.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"
name="$(cname)"

cid="$(
  docker run -d \
    -e CLICKHOUSE_SKIP_USER_SETUP=1 \
    -v "$dir/initdb.sql":/docker-entrypoint-initdb.d/initdb.sql:ro \
    -v "$dir/bootstrap-protocol.xml":/etc/clickhouse-server/config.d/bootstrap-protocol.xml:ro \
    -v "$dir/listen.xml":/etc/clickhouse-server/config.d/listen.xml:ro \
    --name "$name" \
    "$image"
)"
trap '[ $? -eq 0 ] || dumpServerLogs "$cid"; docker rm -vf "$cid" > /dev/null' EXIT

# From another container, on the port of the protocol.
remoteQuery() {
  docker run --rm --link "$cid":clickhouse "$image" \
    clickhouse-client --host clickhouse --port 19003 --connect_timeout 2 --query "$*"
}

# A client inside the container that connects to the address of the container in the network of the containers
# instead of the loopback interface: a server that listens only on the loopback interface refuses the connection.
# It needs no other container, which takes seconds to start.
networkClient() {
  local address
  address="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$cid")"
  docker exec "$cid" clickhouse-client --host "$address" --connect_timeout 2 "$@"
}

# The same on the port of the protocol. `retry.sh` takes a command without options.
networkQuery() {
  networkClient --port 19003 --query "$*"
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

# Wait until the init script runs: it keeps the temporary server up until the table `initdb_checked` is created.
for _ in $(seq 1 120); do
  docker logs "$cid" 2>&1 | grep -F 'initdb.sql' > /dev/null && break
  [ "$(docker inspect -f '{{.State.Running}}' "$cid")" = true ] || { echo "the container stopped" >&2; exit 1; }
  sleep 1
done
if ! docker logs "$cid" 2>&1 | grep -F 'initdb.sql' > /dev/null; then
  echo "the init script did not start" >&2
  exit 1
fi

# The port of the protocol, the native port on `listen_host`, the interserver port on `interserver_listen_host`, and
# the streaming exchange port on `streaming_exchange_listen_host`.
for port in 19003 9000 9009 19004; do
  if portOpen "$port" && initializing; then
    echo "the temporary server accepts remote connections on port $port during the initialization" >&2
    exit 1
  fi
done
if remoteQuery 'SELECT 1' > /dev/null 2>&1 && initializing; then
  echo "the temporary server accepts connections from another container on a protocol from a configuration file during the initialization" >&2
  exit 1
fi
if ! initializing; then
  echo "the initialization finished before its listeners were checked" >&2
  exit 1
fi

# The temporary server accepts local connections: let the init script finish.
docker exec "$cid" clickhouse-client --query 'CREATE TABLE default.initdb_checked (x UInt8) ENGINE = Memory'

# Afterwards, the server listens on the network, as the configuration requests.
# shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
. "$TESTS_LIB_DIR/retry.sh" \
  --tries 20 \
  --sleep "$CLICKHOUSE_TEST_SLEEP" \
  networkQuery SELECT 1
if ! portOpen 9009; then
  echo "the server does not listen on the interserver port after the initialization" >&2
  exit 1
fi
if ! remoteQuery 'SELECT 1' > /dev/null; then
  echo "the server does not accept connections from another container after the initialization" >&2
  exit 1
fi
# And the main process is the server now: the check of the initialization above can tell the two apart.
if initializing; then
  echo "the main process of the container is not the server after the initialization" >&2
  exit 1
fi
