#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: creates a user-defined function with the global name `ytsaurus`

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A scalar function named like a table function that takes a named collection, a user-defined `ytsaurus`, does not read
# a named collection: in a `SELECT`, in the arguments of an engine or of a table function. So it requires no grant on
# one, also with `ON CLUSTER`.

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
    CREATE FUNCTION ytsaurus AS x -> '{\"a\": 1}';
    CREATE USER $user;
    GRANT CREATE TABLE, CREATE VIEW, INSERT, SELECT ON $db.* TO $user;
    GRANT TABLE ENGINE ON FuzzJSON, TABLE ENGINE ON Memory TO $user;
    GRANT CLUSTER ON *.* TO $user;"

# Prints the missing grant or whether the object was created.
create()
{
    local label=$1 query=$2
    for where in local "on cluster"; do
        local on_cluster=""
        [ "$where" = "on cluster" ] && on_cluster="ON CLUSTER test_shard_localhost"
        local output
        output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "${query//ON_CLUSTER/$on_cluster} FORMAT Null" 2>&1 | grep -o -m1 "the grant [^:.()]*")
        echo "$label, $where: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't'")}"
        ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
    done
}

create "select" "CREATE VIEW $db.t ON_CLUSTER AS SELECT ytsaurus(number) AS x FROM numbers(1)"
create "engine argument" "CREATE TABLE $db.t ON_CLUSTER (json String) ENGINE = FuzzJSON(ytsaurus(1))"
create "table function argument" "CREATE TABLE $db.t ON_CLUSTER ENGINE = Memory AS SELECT * FROM fuzzJSON(ytsaurus(1)) LIMIT 1"
