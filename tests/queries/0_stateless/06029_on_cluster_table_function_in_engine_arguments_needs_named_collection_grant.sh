#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table function in the arguments of an engine, `Remote('host', fuzzJSON(collection))`, reads its named collection, so it
# requires the grant `NAMED COLLECTION` on it, also with `ON CLUSTER`.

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
    CREATE NAMED COLLECTION $nc AS json_str = '{\"a\": 1}';
    CREATE USER $user;
    GRANT CREATE TABLE ON $db.* TO $user;
    GRANT TABLE ENGINE ON Remote TO $user;
    GRANT REMOTE ON *.* TO $user;
    GRANT CLUSTER ON *.* TO $user;"

# Prints the missing grant or whether the table was created.
create_table()
{
    local client_args=$1
    for where in local "on cluster"; do
        local on_cluster=""
        [ "$where" = "on cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
        local output
        # shellcheck disable=SC2086
        output=$(${CLICKHOUSE_CLIENT} $client_args -q "
            CREATE TABLE $db.t $on_cluster (json String) ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', fuzzJSON($nc))
            FORMAT Null" 2>&1 | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/")
        echo "$where: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't'")}"
        ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
    done
}

echo "without NAMED COLLECTION"
create_table "--user $user"

echo "with all the grants"
create_table ""
