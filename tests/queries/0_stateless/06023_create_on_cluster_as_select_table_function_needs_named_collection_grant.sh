#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The named collection connects as `default` to this server: the test covers the path on which the local shard is read
# in-process. With `prefer_localhost_replica = 0` the `SELECT` would go through a connection of the server to itself as
# `default` on behalf of the user, which is refused.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --prefer_localhost_replica 1"

# A table function that reads a named collection in the `SELECT` of `CREATE TABLE ... AS SELECT` requires the grant
# `NAMED COLLECTION` on it, also with `ON CLUSTER`, where the hosts run the `SELECT`. A view with `SQL SECURITY INVOKER`
# that reads it runs its query with the access of its reader: the hosts of `ON CLUSTER` have the rights on the named
# collections that the query itself names, so they refuse a collection read through a view.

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
    CREATE TABLE $db.source (x UInt32) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db.source VALUES (42);
    CREATE NAMED COLLECTION $nc AS host = 'localhost', port = ${CLICKHOUSE_PORT_TCP}, database = '$db', table = 'source', user = 'default', password = '';
    CREATE VIEW $db.view SQL SECURITY INVOKER AS SELECT x FROM remote($nc);
    CREATE USER $user;
    GRANT CREATE TABLE, INSERT, SELECT ON $db.* TO $user;
    GRANT TABLE ENGINE ON MergeTree TO $user;
    GRANT REMOTE ON *.* TO $user;
    GRANT CLUSTER ON *.* TO $user;"

# Prints the missing grant or the rows of the created table.
create_table()
{
    local label=$1 source=$2
    for where in local "on cluster"; do
        local on_cluster=""
        [ "$where" = "on cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
        local output
        output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
            CREATE TABLE $db.t $on_cluster ENGINE = MergeTree ORDER BY x AS SELECT x FROM $source FORMAT Null" 2>&1 \
            | grep -o -m1 "the grant [^:.()]*" | sed "s/$nc/nc/")
        echo "$label, $where: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT groupArray(x) FROM $db.t" 2>&1)}"
        ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
    done
}

echo "without NAMED COLLECTION"
create_table "remote" "remote($nc)"
create_table "invoker view" "$db.view"

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $nc TO $user"
create_table "remote" "remote($nc)"
create_table "invoker view" "$db.view"
