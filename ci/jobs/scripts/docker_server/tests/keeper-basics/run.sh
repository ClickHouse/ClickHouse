#!/bin/bash
# Verify that the Keeper image starts with the defaults: the entrypoint (`entrypoint.sh`, or `clickhouse docker-init --keeper`
# of the `FROM scratch` image) starts as root, prepares the directories, and runs Keeper as the `clickhouse` user.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

cid="$(docker run -d --name "$(cname)" "$image")"
trap '[ $? -eq 0 ] || dumpServerLogs "$cid"; docker rm -vf "$cid" > /dev/null' EXIT

# Keeper listens on localhost only by default, so query it from inside its container.
keeperCli() {
  docker exec "$cid" \
    clickhouse-keeper-client \
    --port 9181 \
    --query "$*"
}

# shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
. "$TESTS_LIB_DIR/retry.sh" \
  --tries "$CLICKHOUSE_TEST_TRIES" \
  --sleep "$CLICKHOUSE_TEST_SLEEP" \
  keeperCli ruok

uid="$(serverUid "$cid")"
if [ "$uid" != 101 ]; then
  echo "FAIL: Keeper runs as uid '$uid' instead of 101" >&2
  exit 1
fi

for path in /var/lib/clickhouse/coordination/log /var/lib/clickhouse/coordination/snapshots; do
  owner="$(directoryOwner "$cid" "$path")"
  if [ "$owner" != 101 ]; then
    echo "FAIL: $path is owned by uid '$owner' instead of 101" >&2
    exit 1
  fi
done

keeperCli 'create /basics 1'
[ "$(keeperCli 'get /basics')" = 1 ]
