#!/bin/bash
# The query profiler keeps a couple of timers for every thread of the server, and every timer counts towards the
# limit of pending signals (`ulimit -i`). When the limit is reached, the server logs `CANNOT_CREATE_TIMER` and does
# not profile the affected threads. The entrypoint raises the limit before it starts the server: the server cannot
# raise the hard limit itself, because it has no capabilities after the switch to its unprivileged user.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

cids=()
cleanup() {
  local status=$?
  local container
  for container in "${cids[@]}"; do
    [ "$status" -eq 0 ] || dumpServerLogs "$container"
    docker rm -vf "$container" > /dev/null
  done
}
trap cleanup EXIT

chCli() {
  docker exec "$cid" clickhouse-client --query "$*"
}

# Starts a server with the given `docker run` arguments and checks the limit of pending signals of its process.
checkPendingSignalsLimit() {
  local expected="$1"
  shift

  cid="$(docker run -d --name "$(cname)" "$@" "$image")"
  cids+=("$cid")

  # shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
  . "$TESTS_LIB_DIR/retry.sh" \
    --cid "$cid" \
    --image "$image" \
    --tries "$CLICKHOUSE_TEST_TRIES" \
    --sleep "$CLICKHOUSE_TEST_SLEEP" \
    chCli SELECT 1

  [ "$(chCli "SELECT if(value > 1e18, 'unlimited', toString(value)) FROM system.asynchronous_metrics WHERE metric = 'ProcessSignalQueueLimit'")" = "$expected" ]
}

# Without privileges, the soft limit is raised up to the hard one.
checkPendingSignalsLimit 100000 --ulimit sigpending=100:100000

# With the `SYS_RESOURCE` capability, the limit is lifted, while the server itself still runs without capabilities.
checkPendingSignalsLimit unlimited --ulimit sigpending=100:200 --cap-add=SYS_RESOURCE
server_uid="$(serverUid "$cid")"
[ -n "$server_uid" ]
[ "$server_uid" != 0 ]
