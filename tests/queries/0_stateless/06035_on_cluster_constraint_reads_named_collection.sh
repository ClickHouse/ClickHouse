#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A constraint of a table can read a named collection through a table function. `CREATE ... AS SELECT` checks it with
# the rights on that collection: a user with the grant may create the table, also `ON CLUSTER`, and one without may not.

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
    CREATE NAMED COLLECTION $nc AS json_str = '{\"a\":1}', probability = 0;
    CREATE USER $user;
    GRANT CREATE TABLE, INSERT, SELECT ON $db.* TO $user;
    GRANT TABLE ENGINE ON Memory TO $user;
    GRANT CLUSTER, CREATE TEMPORARY TABLE ON *.* TO $user;"

# Prints the missing grant or the rows of the table.
create_table()
{
    local label=$1 on_cluster=$2
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "$user" -q "
        CREATE TABLE $db.t $on_cluster (x String, CONSTRAINT c CHECK x IN (SELECT json FROM fuzzJSON($nc) LIMIT 1))
        ENGINE = Memory AS SELECT '{\"a\":1}' AS x FORMAT Null" 2>&1 | grep -o -m1 "the grant [^:.()]*" | head -1 | sed "s/$nc/nc/")
    echo "$label: ${output:-$(${CLICKHOUSE_CLIENT} -q "SELECT * FROM $db.t")}"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS $db.t SYNC"
}

echo "without NAMED COLLECTION"
create_table local ""
create_table "on cluster" "ON CLUSTER test_shard_localhost"

echo "with NAMED COLLECTION"
${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $nc TO $user"
create_table local ""
create_table "on cluster" "ON CLUSTER test_shard_localhost"
