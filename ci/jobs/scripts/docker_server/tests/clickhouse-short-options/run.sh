#!/bin/bash
# Verify that a first argument with a single dash is an argument of the server, not a command to run, as in the
# other official images: `docker run <image> -V` prints the version of the server.
# The configuration file is the one that the entrypoint has prepared the directories and the users for, and it
# passes this file to the server with `--config-file`. So the option cannot be given once more, in its short form
# `-C` either: the server refuses to start, rather than run with another file than the one the entrypoint has read.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

fail() {
  echo "$*" >&2
  exit 1
}

out="$(docker run --rm "$image" -V 2>&1)" || fail "\`-V\` is not passed to the server: $out"
grep -F 'ClickHouse server version' > /dev/null <<< "$out" || fail "\`-V\` does not print the version of the server: $out"

cid="$(docker run -d --name "$(cname)" "$image" -C /etc/clickhouse-server/config.xml)"
trap 'docker rm -vf "$cid" > /dev/null' EXIT

# A server that started anyway keeps running, and `docker wait` does not return.
if ! exit_code="$(timeout 120 docker wait "$cid")"; then
  dumpServerLogs "$cid"
  fail "the container is still running instead of refusing the second configuration file option"
fi
[ "$exit_code" != 0 ] || fail "the container exited with code 0 instead of refusing the second configuration file option"
if ! docker logs "$cid" 2>&1 | grep -F 'Option must not be given more than once: config-file' > /dev/null; then
  dumpServerLogs "$cid"
  fail "the container failed for another reason than the second configuration file option"
fi
