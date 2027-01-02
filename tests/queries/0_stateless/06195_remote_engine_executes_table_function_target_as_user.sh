#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: in a `Replicated` database the definition of the table is executed with no user, so the check
# in the engine does not apply, as in `04318_remote_storage_engine_access`.
# See https://github.com/ClickHouse/ClickHouse/issues/111561

# A table of the `Remote` engine over a table function, with a shard on this server, executes the function with the
# credentials of the engine, not with the user's. So the user who defines the table has to be allowed to execute
# the function. The structure of the function does not tell that: the structure of a nested `remote` or of `loop`
# over a table requires only SHOW COLUMNS of the table, and a query requires SELECT.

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
    CREATE TABLE ${secret_database}.own (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${secret_database}.own VALUES ('canary');
    CREATE TABLE own (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO own VALUES ('mine');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT SHOW COLUMNS ON ${secret_database}.t TO ${user};
    GRANT TABLE ENGINE ON Remote TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user};
"

# Prints the name of the error, or the output of the query.
function as_user()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1)
    if [[ "${output}" == *"Exception"* ]]
    then
        echo "${output}" | grep -o -m1 -E "ACCESS_DENIED|BAD_ARGUMENTS" | head -n1
    elif [[ -n "${output}" ]]
    then
        echo "${output}"
    fi
}

echo "--- a table function that reads a table that the user may not read"
as_user "CREATE TABLE leak_1 (s String) ENGINE = Remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t))"
as_user "CREATE TABLE leak_2 ENGINE = Remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t))"
as_user "CREATE TABLE leak_3 (s String) ENGINE = Remote('127.0.0.1', remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t)))"
as_user "CREATE TABLE leak_4 (s String) ENGINE = Remote('127.0.0.1', loop(${secret_database}.t))"
# A nested `remote` that is inside another function, which executes it.
as_user "CREATE TABLE leak_5 (s String) ENGINE = Remote('127.0.0.1', loop(remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t))))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'leak%'"

echo "--- a table function that reads a table that the user may read"
as_user "CREATE TABLE nested (s String) ENGINE = Remote('127.0.0.1', remote('127.0.0.1', ${CLICKHOUSE_DATABASE}.own))"
as_user "SELECT * FROM nested"
as_user "SELECT * FROM nested SETTINGS prefer_localhost_replica = 0"

echo "--- the definition keeps the target that was checked: an expression in a nested \`remote\` is not evaluated again"
# The nested \`remote\` is analyzed again when a query comes back to this server with the credentials of the table,
# and by whoever loads the table. It is the target itself or inside another function (\`loop\`).
own_for_user="if(currentUser() = '${user}', '${CLICKHOUSE_DATABASE}', '${secret_database}')"
as_user "CREATE TABLE nested_expression_loop (s String) ENGINE = Remote('127.0.0.1', loop(remote('127.0.0.1', ${own_for_user}, 'own')))"
as_user "CREATE TABLE nested_expression_remote (s String) ENGINE = Remote('127.0.0.1', remote('127.0.0.1', ${own_for_user}, 'own'))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'nested_expression_%' AND create_table_query LIKE '%currentUser%'"
$CLICKHOUSE_CLIENT -q "DETACH TABLE nested_expression_remote; ATTACH TABLE nested_expression_remote"
$CLICKHOUSE_CLIENT -q "SELECT * FROM nested_expression_remote SETTINGS prefer_localhost_replica = 0"
$CLICKHOUSE_CLIENT -q "SELECT * FROM nested_expression_loop LIMIT 1 SETTINGS prefer_localhost_replica = 0"

$CLICKHOUSE_CLIENT -q "DROP TABLE nested; DROP TABLE nested_expression_loop; DROP TABLE nested_expression_remote; DROP TABLE own"
