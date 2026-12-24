#!/bin/bash
# The server adjusts some of its resource limits (`ulimit`) by itself, but it runs as an unprivileged user, which can
# only raise a soft limit up to the hard one: after the switch of the user it has no capabilities, even in a container
# with `SYS_RESOURCE`. So the entrypoint raises the limits before it starts the server, as far as it is permitted to:
# - pending signals: the query profiler keeps a couple of timers for every thread, and every timer counts towards this
#   limit; when it is reached, the server logs `CANNOT_CREATE_TIMER` and does not profile the affected threads;
# - threads: the server warns if the limit is lower than 30000;
# - the size of a core dump, which the server sets to `core_dump.size_limit`;
# - open files, if `max_open_files` is set: it can ask for more than the hard limit.
#
# The switch of the user itself must not depend on the limit of pending signals.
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

# Starts a server with the given `docker run` arguments, the image and the arguments of the server, and waits for it.
startServer() {
  cid="$(docker run -d --name "$(cname)" "$@")"
  cids+=("$cid")

  # shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
  . "$TESTS_LIB_DIR/retry.sh" \
    --cid "$cid" \
    --image "$image" \
    --tries "$CLICKHOUSE_TEST_TRIES" \
    --sleep "$CLICKHOUSE_TEST_SLEEP" \
    chCli SELECT 1
}

# The soft and the hard limit of the server, which is the main process of the container, by the name of the limit in
# `/proc/1/limits`: e.g. `4096 4096` for `Max open files`.
serverLimit() {
  docker exec "$cid" clickhouse-local --query "
    SELECT arrayStringConcat(arraySlice(splitByWhitespace(substring(line, length('$1') + 1)), 1, 2), ' ')
    FROM file('/proc/1/limits', LineAsString)
    WHERE startsWith(line, '$1 ')"
}

# Without privileges, the soft limit of pending signals is raised up to the hard one.
startServer --ulimit sigpending=100:100000 "$image"
[ "$(serverLimit 'Max pending signals')" = '100000 100000' ]

# With the `SYS_RESOURCE` capability, the hard limits are raised as well, while the server itself still runs as an
# unprivileged user. The server sets the soft limits of the core dump size and of open files from its configuration:
# `max_open_files` is given the way only the server parses, in its arguments and with a suffix.
startServer \
  --cap-add=SYS_RESOURCE \
  --ulimit sigpending=100:200 \
  --ulimit nproc=20000:25000 \
  --ulimit core=0:0 \
  --ulimit nofile=2048:4096 \
  "$image" -- --max_open_files=100K
[ "$(serverLimit 'Max pending signals')" = 'unlimited unlimited' ]
[ "$(serverLimit 'Max processes')" = 'unlimited unlimited' ]
[[ "$(serverLimit 'Max core file size')" == *' unlimited' ]]
[[ "$(serverLimit 'Max open files')" == '100000 '* ]]
server_uid="$(serverUid "$cid")"
[ -n "$server_uid" ]
[ "$server_uid" != 0 ]

# The entrypoint switches to the user of the server even if not a single signal can be queued. The process that does
# the switch, `clickhouse su`, already has other threads, and the functions of libc that change the user (`setuid`
# and the others) apply the change to every thread by sending it a real-time signal, which the kernel does not queue
# over the limit. With musl, it was retried forever, and the container was running without the server.
startServer --ulimit sigpending=0:0 "$image"
server_uid="$(serverUid "$cid")"
[ -n "$server_uid" ]
[ "$server_uid" != 0 ]
