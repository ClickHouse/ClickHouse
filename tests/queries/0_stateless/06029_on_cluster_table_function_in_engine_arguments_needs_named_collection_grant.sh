#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A table function in the arguments of an engine, `Remote('host', fuzzJSON(collection))`, also as a named argument
# `Remote(collection, database = fuzzJSON(other_collection))`, reads its named collection, so it requires the grant
# `NAMED COLLECTION` on it, also with `ON CLUSTER`.

db="${CLICKHOUSE_DATABASE}_atomic"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
nc_remote="nc_remote_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc; DROP NAMED COLLECTION IF EXISTS $nc_remote; DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS json_str = '{\"a\": 1}';
    CREATE NAMED COLLECTION $nc_remote AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP};
    CREATE USER $user;
    GRANT CREATE TABLE ON $db.* TO $user;
    GRANT TABLE ENGINE ON Remote TO $user;
    GRANT REMOTE ON *.* TO $user;
    GRANT CLUSTER ON *.* TO $user;
    GRANT NAMED COLLECTION ON $nc_remote TO $user;"

# Prints the missing grant or whether the table was created.
create_table()
{
    local label=$1 client_args=$2 engine=$3
    for where in local "on cluster"; do
        local on_cluster=""
        [ "$where" = "on cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
        local output
        # shellcheck disable=SC2086
        output=$(${CLICKHOUSE_CLIENT} $client_args -q "
            CREATE TABLE $db.t $on_cluster (json String) ENGINE = $engine
            FORMAT Null" 2>&1 | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/")
        echo "$label, $where: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't'")}"
        ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
    done
}

create_all()
{
    local client_args=$1
    create_table "argument" "$client_args" "Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', fuzzJSON($nc))"
    create_table "named argument" "$client_args" "Remote($nc_remote, database = fuzzJSON($nc))"
}

echo "without NAMED COLLECTION"
create_all "--user $user"

echo "with all the grants"
create_all ""
