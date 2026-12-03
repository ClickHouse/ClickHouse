#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: creates a user-defined function with the global name `ytsaurus`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A scalar function named like a table function that takes a named collection, a user-defined `ytsaurus`, does not read
# a named collection, so a view that calls it requires no grant on one, also with `ON CLUSTER`.

db="${CLICKHOUSE_DATABASE}_atomic"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP FUNCTION IF EXISTS ytsaurus; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE FUNCTION ytsaurus AS x -> x + 1;
    CREATE USER $user;
    GRANT CREATE VIEW, SELECT ON $db.* TO $user;
    GRANT CLUSTER ON *.* TO $user;"

for where in local "on cluster"; do
    on_cluster=""
    [ "$where" = "on cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
    output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
        CREATE VIEW $db.v $on_cluster AS SELECT ytsaurus(number) AS x FROM numbers(1) FORMAT Null" 2>&1 | grep -o -m1 "the grant [^:.()]*")
    echo "$where: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT x FROM $db.v")}"
    ${CLICKHOUSE_CLIENT} -q "DROP VIEW IF EXISTS $db.v SYNC"
done
