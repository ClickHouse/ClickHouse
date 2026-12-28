#!/usr/bin/env bash
# Tags: zookeeper

# `ALTER TABLE ... MODIFY QUERY` gives a materialized view a new query, and the view then reads the tables of that
# query without the user. The storage analyzes the new query as the user, so a table that the user may not read
# is refused. With `ON CLUSTER` or in a `Replicated` database the statement is applied by a host that works
# without the user, so the new query has to be checked where the statement is submitted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
atomic="${CLICKHOUSE_DATABASE}_atomic"
replicated="${CLICKHOUSE_DATABASE}_replicated"
secret="${CLICKHOUSE_DATABASE}_secret"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP USER IF EXISTS ${user};
        DROP DATABASE IF EXISTS ${atomic} SYNC;
        DROP DATABASE IF EXISTS ${replicated} SYNC;
        DROP DATABASE IF EXISTS ${secret} SYNC;"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${atomic} ENGINE = Atomic;
    CREATE DATABASE ${replicated} ENGINE = Replicated('/clickhouse/databases/${CLICKHOUSE_TEST_UNIQUE_NAME}', 's', 'r');
    CREATE DATABASE ${secret} ENGINE = Atomic;
    CREATE TABLE ${secret}.t (id UInt64, s String) ENGINE = MergeTree ORDER BY id;

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT, ALTER ON ${atomic}.* TO ${user};
    GRANT SELECT, INSERT, ALTER ON ${replicated}.* TO ${user};
    GRANT CLUSTER ON *.* TO ${user};
"

for database in "${atomic}" "${replicated}"
do
    $CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "
        CREATE TABLE ${database}.source (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE ${database}.other (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
        CREATE TABLE ${database}.destination (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
        CREATE MATERIALIZED VIEW ${database}.mv TO ${database}.destination AS SELECT id, s FROM ${database}.source;
    "
done

# Prints the name of the error, or the output of the query.
function as_user()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "${user}" --distributed_ddl_output_mode=none -q "$1" 2>&1)
    if [[ "${output}" == *"Exception"* ]]
    then
        echo "${output}" | grep -o -m1 -E "ACCESS_DENIED" | head -n1
    elif [[ -n "${output}" ]]
    then
        echo "${output}"
    fi
}

# Arguments: a title, and the beginning of the statement up to `MODIFY QUERY`.
function check()
{
    echo "--- $1"
    as_user "$2 MODIFY QUERY SELECT id, s FROM ${secret}.t"
    as_user "$2 MODIFY QUERY SELECT id, s FROM source WHERE id IN (SELECT id FROM ${secret}.t)"
    as_user "$2 MODIFY QUERY WITH hidden AS (SELECT id, s FROM ${secret}.t) SELECT id, s FROM hidden"
    as_user "$2 MODIFY COMMENT 'c', MODIFY QUERY SELECT id, s FROM ${secret}.t"
}

check "a table of a database" "ALTER TABLE ${atomic}.mv"
check "with ON CLUSTER" "ALTER TABLE ${atomic}.mv ON CLUSTER test_shard_localhost"
check "a table of a Replicated database" "ALTER TABLE ${replicated}.mv"

echo "--- the views read nothing of the protected table"
$CLICKHOUSE_CLIENT -q "INSERT INTO ${secret}.t VALUES (1, 'canary')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${atomic}.destination"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${replicated}.destination"

echo "--- a query over the tables that the user may read, with names that are looked up in the database of the view"
as_user "ALTER TABLE ${atomic}.mv ON CLUSTER test_shard_localhost MODIFY QUERY SELECT id, s FROM other WHERE id IN (SELECT id FROM source)"
as_user "ALTER TABLE ${replicated}.mv MODIFY QUERY SELECT id, s FROM other WHERE id IN (SELECT id FROM source)"
as_user "INSERT INTO ${atomic}.source VALUES (1, 'x'), (2, 'y')"
as_user "INSERT INTO ${replicated}.source VALUES (1, 'x'), (2, 'y')"
as_user "INSERT INTO ${atomic}.other VALUES (2, 'mine'), (3, 'other')"
as_user "INSERT INTO ${replicated}.other VALUES (2, 'mine'), (3, 'other')"
as_user "SELECT * FROM ${atomic}.destination ORDER BY ALL"
as_user "SELECT * FROM ${replicated}.destination ORDER BY ALL"
