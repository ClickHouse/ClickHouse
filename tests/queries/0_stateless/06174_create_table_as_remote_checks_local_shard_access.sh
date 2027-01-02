#!/usr/bin/env bash

# The `remote` table function checks the access of the user to its target when the target is on this server,
# because a query to it can come back to this server with the credentials of the function, not with the
# user's (e.g. with `prefer_localhost_replica = 0`). The table of `CREATE TABLE ... AS remote(...)` is built
# with full access, or, in a `Replicated` database, by a replica that executes the query without the user.
# So the user who defines the table has to be checked for it, as the `Remote` table engine does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
secret_database="${CLICKHOUSE_DATABASE}_secret"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_${CLICKHOUSE_DATABASE} ON ${secret_database}.policied"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${secret_database}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${secret_database};
    CREATE TABLE ${secret_database}.t (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${secret_database}.t VALUES ('canary');
    CREATE TABLE ${secret_database}.readable (s String) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE ${secret_database}.own (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${secret_database}.own VALUES ('canary');
    CREATE TABLE ${secret_database}.policied (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${secret_database}.policied VALUES ('visible'), ('hidden');
    CREATE TABLE own (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO own VALUES ('mine');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT SELECT ON ${secret_database}.readable TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user};
    GRANT SELECT, INSERT ON ${secret_database}.policied TO ${user};
    CREATE ROW POLICY p_${CLICKHOUSE_DATABASE} ON ${secret_database}.policied FOR SELECT USING s = 'visible' TO ${user};
"

# Prints the name of the error, or the output of the query.
# Some expressions below depend on the user, which `allow_nondeterministic_engine_arguments` has to allow. The value is
# what the definition keeps, so it is not evaluated again when the table is loaded.
function as_user()
{
    local output
    # The test computes the arguments of `remote` from `currentUser`, which is rejected by default.
    output=$($CLICKHOUSE_CLIENT --user "${user}" --allow_nondeterministic_engine_arguments 1 -q "$1" 2>&1)
    if [[ "${output}" == *"Exception"* ]]
    then
        echo "${output}" | grep -o -m1 -E "ACCESS_DENIED|BAD_ARGUMENTS" | head -n1
    elif [[ -n "${output}" ]]
    then
        echo "${output}"
    fi
}

echo "--- the function in a query"
as_user "SELECT * FROM remote('127.0.0.1', ${secret_database}.t)"

echo "--- a table without and with a list of columns"
as_user "CREATE TABLE leak_1 AS remote('127.0.0.1', ${secret_database}.t)"
as_user "CREATE TABLE leak_2 (s String) AS remote('127.0.0.1', ${secret_database}.t)"
as_user "CREATE TABLE leak_3 (s String) AS cluster('test_shard_localhost', ${secret_database}.t)"

echo "--- the table can be written to, so reading the target is not enough"
as_user "CREATE TABLE leak_4 (s String) AS remote('127.0.0.1', ${secret_database}.readable)"

echo "--- a row policy hides rows of the target from the user, which a query with the credentials of the function would read"
as_user "SELECT * FROM ${secret_database}.policied"
as_user "CREATE TABLE leak_16 (s String) AS remote('127.0.0.1', ${secret_database}.policied, 'default')"
as_user "CREATE TABLE leak_17 AS remote('127.0.0.1', ${secret_database}.policied)"
# Also when the target is read by a nested `remote`, which the analysis of the outer target does not filter by the policy.
as_user "CREATE TABLE leak_18 (s String) AS remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.policied, 'default'))"
as_user "CREATE TABLE leak_19 AS remote('127.0.0.1', loop(remote('127.0.0.1', ${secret_database}.policied)))"
as_user "CREATE TABLE leak_20 (s String) AS remote('127.0.0.1', view(SELECT * FROM cluster('test_shard_localhost', ${secret_database}.policied)))"

echo "--- a table function as the target is analyzed as the user, also when the columns are given"
# `merge` finds no table that the user may see.
as_user "CREATE TABLE leak_5 (s String) AS remote('127.0.0.1', merge('${secret_database}', '^t\$'))"
as_user "CREATE TABLE leak_6 (s String) AS remote('127.0.0.1', view(SELECT * FROM ${secret_database}.t))"
as_user "CREATE TABLE leak_7 AS remote('127.0.0.1', view(SELECT * FROM ${secret_database}.t))"

echo "--- a table function as the target is executed as the user: its structure can require less than a query to it"
# The structure of `remote`, `cluster` and `loop` over a table requires only SHOW COLUMNS of the table.
$CLICKHOUSE_CLIENT -q "GRANT SHOW COLUMNS ON ${secret_database}.t TO ${user}"
as_user "CREATE TABLE leak_8 (s String) AS remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t))"
as_user "CREATE TABLE leak_9 AS remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t))"
as_user "CREATE TABLE leak_10 (s String) AS remote('127.0.0.1', remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t)))"
as_user "CREATE TABLE leak_11 (s String) AS remote('127.0.0.1', cluster('test_shard_localhost', ${secret_database}.t))"
as_user "CREATE TABLE leak_12 (s String) AS remote('127.0.0.1', loop(${secret_database}.t))"
as_user "CREATE TABLE leak_13 (s String) AS remote('127.0.0.1', loop(remote('127.0.0.1', ${secret_database}.t)))"
# A nested `remote` that is inside another function, which executes it.
as_user "CREATE TABLE leak_14 (s String) AS remote('127.0.0.1', loop(remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t))))"
as_user "CREATE TABLE leak_15 (s String) AS remote('127.0.0.1', view(SELECT * FROM remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.t))))"

echo "--- nothing was created"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'leak%'"

echo "--- a target that the user may read and write"
as_user "CREATE TABLE remote_own (s String) AS remote('127.0.0.1', ${CLICKHOUSE_DATABASE}.own)"
as_user "SELECT * FROM remote_own"
as_user "SELECT * FROM remote_own SETTINGS prefer_localhost_replica = 0"

echo "--- a table function over what the user may read"
as_user "CREATE TABLE remote_function (s String) AS remote('127.0.0.1', view(SELECT * FROM ${CLICKHOUSE_DATABASE}.own))"
as_user "SELECT * FROM remote_function"

echo "--- a table over a table function cannot be written to, so reading what a nested function reads is enough"
as_user "CREATE TABLE remote_nested (s String) AS remote('127.0.0.1', remote('127.0.0.1', remote('127.0.0.1', ${CLICKHOUSE_DATABASE}.own)))"
as_user "SELECT * FROM remote_nested"
as_user "CREATE TABLE remote_nested_readable (s String) AS remote('127.0.0.1', remote('127.0.0.1', ${secret_database}.readable))"
as_user "SELECT count() FROM remote_nested_readable"

echo "--- the definition keeps the target that was checked: an expression is not evaluated again by whoever loads the table"
as_user "CREATE TABLE remote_expression (s String) AS remote('127.0.0.1', if(currentUser() = '${user}', '${CLICKHOUSE_DATABASE}', '${secret_database}'), 'own')"
$CLICKHOUSE_CLIENT -q "DETACH TABLE remote_expression; ATTACH TABLE remote_expression"
$CLICKHOUSE_CLIENT -q "SELECT * FROM remote_expression"
# Also for a nested `remote`, which is analyzed again when a query comes back to this server with the credentials
# of the outer one: inside another function (`loop`) and in a subquery (`view`).
as_user "CREATE TABLE remote_expression_loop (s String) AS remote('127.0.0.1', loop(remote('127.0.0.1', if(currentUser() = '${user}', '${CLICKHOUSE_DATABASE}', '${secret_database}'), 'own')))"
as_user "CREATE TABLE remote_expression_view (s String) AS remote('127.0.0.1', view(SELECT * FROM remote('127.0.0.1', if(currentUser() = '${user}', '${CLICKHOUSE_DATABASE}', '${secret_database}'), 'own')))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'remote_expression_%' AND create_table_query LIKE '%currentUser%'"
$CLICKHOUSE_CLIENT -q "DETACH TABLE remote_expression_view; ATTACH TABLE remote_expression_view"
$CLICKHOUSE_CLIENT -q "SELECT * FROM remote_expression_view SETTINGS prefer_localhost_replica = 0"
$CLICKHOUSE_CLIENT -q "SELECT * FROM remote_expression_loop LIMIT 1 SETTINGS prefer_localhost_replica = 0"

echo "--- a table that exists is loaded without the check"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.own FROM ${user}"
$CLICKHOUSE_CLIENT -q "DETACH TABLE remote_own; ATTACH TABLE remote_own"
$CLICKHOUSE_CLIENT -q "SELECT * FROM remote_own"

$CLICKHOUSE_CLIENT -q "DROP TABLE remote_own; DROP TABLE remote_function; DROP TABLE remote_nested; DROP TABLE remote_nested_readable; DROP TABLE remote_expression; DROP TABLE remote_expression_loop; DROP TABLE remote_expression_view; DROP TABLE own"
