#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: such a database creates the table with no user, so the `Remote` engine refuses nothing (as in `04318_remote_storage_engine_access`)

# A query to a table defined by `remote` over a local shard can come back to this server with the credentials of the
# function, which no row policy of the user filters. So `CREATE TABLE ... AS remote(...)` is refused when a row policy
# of the user filters a table that the target reads: in a `FROM` clause or on the right of `IN` in `view`, through an
# `INVOKER` view, through `loop` or `merge`. The definition keeps the computed arguments of `loop` and `merge` that
# were checked.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
free_user="f_${CLICKHOUSE_DATABASE}"
src="${CLICKHOUSE_DATABASE}_src"
secret="${CLICKHOUSE_DATABASE}_secret"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_${CLICKHOUSE_DATABASE} ON ${src}.t"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}, ${free_user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${src}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${secret}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${src};
    CREATE DATABASE ${secret};
    CREATE TABLE ${src}.t (s String) ENGINE = Memory;
    INSERT INTO ${src}.t VALUES ('visible'), ('hidden');
    CREATE TABLE ${src}.free (s String) ENGINE = Memory;
    INSERT INTO ${src}.free VALUES ('free'), ('hidden');
    CREATE VIEW ${src}.v SQL SECURITY INVOKER AS SELECT * FROM ${src}.t;
    CREATE TABLE ${secret}.free (s String) ENGINE = Memory;
    INSERT INTO ${secret}.free VALUES ('secret');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT SELECT, INSERT ON ${src}.* TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user};
    CREATE ROW POLICY p_${CLICKHOUSE_DATABASE} ON ${src}.t FOR SELECT USING s = 'visible' TO ${user};

    CREATE USER ${free_user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${free_user};
    GRANT SELECT, INSERT ON ${src}.free TO ${free_user};
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${free_user};
"

# Prints the name of the error, or the output of the query.
function as()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "$1" -q "$2" 2>&1)
    if [[ "${output}" == *"Exception"* ]]
    then
        echo "${output}" | grep -o -m1 -E "ACCESS_DENIED|BAD_ARGUMENTS" | head -n1
    elif [[ -n "${output}" ]]
    then
        echo "${output}"
    fi
}

echo "--- a user with a row policy, the target reads a table filtered by it"
as "${user}" "SELECT * FROM ${src}.v"
as "${user}" "CREATE TABLE in_view (s String) AS remote('127.0.0.1', view(SELECT * FROM ${src}.t))"
as "${user}" "CREATE TABLE in_view_inferred AS remote('127.0.0.1', view(SELECT * FROM ${src}.t))"
as "${user}" "CREATE TABLE in_view_join (s String) AS remote('127.0.0.1', view(SELECT a.s FROM ${src}.free AS a JOIN ${src}.t AS b ON a.s = b.s))"
as "${user}" "CREATE TABLE in_view_in (s String) AS remote('127.0.0.1', view(SELECT s FROM ${src}.free WHERE s IN (SELECT s FROM ${src}.t)))"
as "${user}" "CREATE TABLE in_view_in_table (s String) AS remote('127.0.0.1', view(SELECT 'hidden' AS s WHERE s IN ${src}.t))"
as "${user}" "CREATE TABLE in_invoker_view (s String) AS remote('127.0.0.1', view(SELECT * FROM ${src}.v))"
as "${user}" "CREATE TABLE invoker_view (s String) AS remote('127.0.0.1', ${src}.v)"
as "${user}" "CREATE TABLE in_loop (s String) AS remote('127.0.0.1', loop(${src}.t))"
as "${user}" "CREATE TABLE in_loop_two_arguments (s String) AS remote('127.0.0.1', loop(${src}, t))"
as "${user}" "CREATE TABLE in_merge (s String) AS remote('127.0.0.1', merge('${src}', '^t\$'))"
as "${user}" "CREATE TABLE in_engine_loop (s String) ENGINE = Remote('127.0.0.1', loop(${src}.t))"

echo "--- nothing was created"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase()"

echo "--- a user with a row policy, a target that does not read a table filtered by it"
as "${user}" "CREATE TABLE free_direct (s String) AS remote('127.0.0.1', ${src}.free)"
as "${user}" "SELECT * FROM free_direct ORDER BY s"
as "${user}" "CREATE TABLE free_view (s String) AS remote('127.0.0.1', view(SELECT * FROM ${src}.free WHERE s = 'free'))"
as "${user}" "SELECT * FROM free_view"
as "${user}" "CREATE TABLE free_loop (s String) AS remote('127.0.0.1', loop(${src}.free))"
as "${user}" "SELECT * FROM free_loop LIMIT 1"
# A string that names the filtered table is only a string for `values`.
as "${user}" "CREATE TABLE free_values AS remote('127.0.0.1', values('s String', 't'))"
as "${user}" "SELECT * FROM free_values"
as "${user}" "CREATE TABLE free_values_qualified AS remote('127.0.0.1', values('s String', '${src}', 't'))"
as "${user}" "SELECT count() FROM free_values_qualified"

echo "--- the definition keeps the arguments of loop and merge that were checked"
as "${free_user}" "CREATE TABLE free_loop_computed (s String) AS remote('127.0.0.1', view(SELECT * FROM loop(if(currentUser() = '${free_user}', '${src}', '${secret}'), 'free') WHERE s = 'free' LIMIT 1))"
as "${free_user}" "CREATE TABLE free_merge_computed (s String) AS remote('127.0.0.1', view(SELECT * FROM merge(if(currentUser() = '${free_user}', '${src}', '${secret}'), '^free\$') WHERE s = 'free'))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'free_%_computed' AND create_table_query LIKE '%currentUser%'"
$CLICKHOUSE_CLIENT -q "SELECT * FROM free_loop_computed SETTINGS prefer_localhost_replica = 0"
$CLICKHOUSE_CLIENT -q "SELECT * FROM free_merge_computed SETTINGS prefer_localhost_replica = 0"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE free_direct;
    DROP TABLE free_view;
    DROP TABLE free_loop;
    DROP TABLE free_values;
    DROP TABLE free_values_qualified;
    DROP TABLE free_loop_computed;
    DROP TABLE free_merge_computed;
"
