#!/bin/bash
# A local `storage_configuration` disk on an external mount that is absent at container start. The
# entrypoint (`entrypoint.sh` or `clickhouse docker-init`) must not create its directory: as root it
# would put an empty directory on the container's ephemeral filesystem, and the server would then
# write data there that silently disappears with the container. Instead, the server, which cannot
# create a directory under the `root:root` `/mnt`, must see the disk as broken.
# `skip_access_check` lets the server start with the broken disk, so its state can be inspected.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

# Dropping `CAP_DAC_OVERRIDE` makes the server unable to write into `root:root` directories regardless
# of the capabilities the container is given.
cid="$(
  docker run -d \
    -v "$dir/disk.xml":/etc/clickhouse-server/config.d/missing-disk.xml:ro \
    --cap-drop=DAC_OVERRIDE \
    --name "$(cname)" \
    "$image"
)"
trap '[ $? -eq 0 ] || dumpServerLogs "$cid"; docker rm -vf "$cid" > /dev/null' EXIT

chCli() {
  docker exec "$cid" clickhouse-client --query "$*"
}

# shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
. "$TESTS_LIB_DIR/retry.sh" \
  --cid "$cid" \
  --image "$image" \
  --tries "$CLICKHOUSE_TEST_TRIES" \
  --sleep "$CLICKHOUSE_TEST_SLEEP" \
  chCli SELECT 1

[ "$(chCli "SELECT is_broken FROM system.disks WHERE name = 'missing_mount'")" = 1 ]

if pathExists "$cid" /mnt/clickhouse-missing-disk; then
  echo "/mnt/clickhouse-missing-disk must not exist" >&2
  exit 1
fi
