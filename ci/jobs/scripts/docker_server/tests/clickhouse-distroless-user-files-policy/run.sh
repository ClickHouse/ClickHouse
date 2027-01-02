#!/bin/bash
# The distroless image starts through the compiled `clickhouse docker-init` entrypoint, like the Ubuntu
# and Alpine images, which must apply the same rule there: with `user_files_policy` configured `user_files_path` is a
# directory inside the policy's disk and is not prepared as a local directory, so a path that is unusable
# locally (here a path under `/dev/null`) must not stop the container. Shares the config of the `clickhouse-user-files-policy` test.
set -eo pipefail

dir="$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")"
source "$dir/../lib.sh"

image="$1"

# Without credentials `docker-init` disables network access for `default`, and the client runs in a
# separate container here.
export CLICKHOUSE_USER='user_files_policy_user'
export CLICKHOUSE_PASSWORD='user_files_policy_password'

cid="$(
  docker run -d \
    -e CLICKHOUSE_USER \
    -e CLICKHOUSE_PASSWORD \
    -v "$dir/../clickhouse-user-files-policy/user_files_policy.xml":/etc/clickhouse-server/config.d/user_files_policy.xml:ro \
    --name "$(cname)" \
    "$image"
)"
trap '[ $? -eq 0 ] || dumpServerLogs "$cid"; docker rm -vf "$cid" > /dev/null' EXIT

chCli() {
  docker run --rm -i \
    --link "$cid":clickhouse \
    -e CLICKHOUSE_USER \
    -e CLICKHOUSE_PASSWORD \
    "$image" \
    clickhouse-client \
    --host clickhouse \
    --user "$CLICKHOUSE_USER" \
    --password "$CLICKHOUSE_PASSWORD" \
    --query "$*"
}

# shellcheck source=../../../../../tmp/docker-library/official-images/test/retry.sh
. "$TESTS_LIB_DIR/retry.sh" \
  --tries "$CLICKHOUSE_TEST_TRIES" \
  --sleep "$CLICKHOUSE_TEST_SLEEP" \
  chCli SELECT 1

# The server is up although `user_files_path` cannot exist as a local path, and user files are served
# from the policy's disk, which the entrypoint prepared as a `storage_configuration` disk.
[ "$(chCli "SELECT value FROM system.server_settings WHERE name = 'user_files_policy'")" = docker_test_user_files ]
chCli "INSERT INTO FUNCTION file('numbers.csv', 'CSV', 'c1 UInt64') VALUES (1), (2), (3)"
[ "$(chCli "SELECT sum(c1) FROM file('numbers.csv', 'CSV', 'c1 UInt64')")" = 6 ]
