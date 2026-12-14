#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `system.named_collections` shows the collections that the user may see with `SHOW NAMED COLLECTIONS`. The hosts of
# `ON CLUSTER` run without the user, and the initiator cannot know which collections such a `SELECT` shows, so there they
# show none.

db="${CLICKHOUSE_DATABASE}_atomic"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS host = 'example';
    CREATE USER $user;
    GRANT CREATE TABLE, INSERT, SELECT ON $db.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT CLUSTER ON *.* TO $user;
    GRANT SELECT ON system.named_collections TO $user;"

# Prints how many rows of `system.named_collections` show the collection.
count()
{
    local client_args=$1
    # shellcheck disable=SC2086
    echo "local: $(${CLICKHOUSE_CLIENT} $client_args -q "SELECT count() FROM system.named_collections WHERE name = '$nc'")"
    # shellcheck disable=SC2086
    ${CLICKHOUSE_CLIENT} $client_args -q "
        CREATE TABLE $db.t ON CLUSTER test_shard_localhost ENGINE = MergeTree ORDER BY tuple()
        AS SELECT name FROM system.named_collections WHERE name = '$nc' FORMAT Null"
    echo "on cluster: $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM $db.t")"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE $db.t SYNC"
}

echo "without SHOW NAMED COLLECTIONS"
count "--user $user"

echo "with SHOW NAMED COLLECTIONS"
count ""
