#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: `ON CLUSTER` is not allowed for a table of a `Replicated` database.

# The hosts of `ON CLUSTER` build the table of `CREATE TABLE ... AS remote(...)` without the user, so the access
# of the user to a target on a local shard has to be checked where the query is submitted, also for a definition
# with a list of columns, whose table function is not executed there.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
secret_database="${CLICKHOUSE_DATABASE}_secret"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${secret_database}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${secret_database};
    CREATE TABLE ${secret_database}.t (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${secret_database}.t VALUES ('canary');
    CREATE TABLE own (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO own VALUES ('mine');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE, CLUSTER ON *.* TO ${user};
"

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

echo "--- a table without and with a list of columns"
as_user "CREATE TABLE leak_1 ON CLUSTER test_shard_localhost AS remote('127.0.0.1', ${secret_database}.t)"
as_user "CREATE TABLE leak_2 ON CLUSTER test_shard_localhost (s String) AS remote('127.0.0.1', ${secret_database}.t)"

as_user "CREATE TABLE leak_3 ON CLUSTER test_shard_localhost (s String) AS remote('127.0.0.1', view(SELECT * FROM ${secret_database}.t))"

echo "--- nothing was created"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'leak%'"

echo "--- a target that the user may read and write"
as_user "CREATE TABLE remote_own ON CLUSTER test_shard_localhost (s String) AS remote('127.0.0.1', ${CLICKHOUSE_DATABASE}.own)"
as_user "SELECT * FROM remote_own"

$CLICKHOUSE_CLIENT -q "DROP TABLE remote_own; DROP TABLE own"
