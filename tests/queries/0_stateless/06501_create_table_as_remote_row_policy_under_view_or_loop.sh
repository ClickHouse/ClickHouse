#!/usr/bin/env bash

# A query to a table defined by `remote` over a local shard can come back to this server with the credentials of the
# function, which no row policy of the user filters. So `CREATE TABLE ... AS remote(...)` is refused when a row policy
# of the user filters a table that the target reads, also when the table is wrapped in `view` or `loop`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
src="${CLICKHOUSE_DATABASE}_src"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_${CLICKHOUSE_DATABASE} ON ${src}.t"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${src}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${src};
    CREATE TABLE ${src}.t (s String) ENGINE = Memory;
    INSERT INTO ${src}.t VALUES ('visible'), ('hidden');
    CREATE TABLE ${src}.free (s String) ENGINE = Memory;
    INSERT INTO ${src}.free VALUES ('free');

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT SELECT, INSERT ON ${src}.t TO ${user};
    GRANT SELECT, INSERT ON ${src}.free TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${user};
    CREATE ROW POLICY p_${CLICKHOUSE_DATABASE} ON ${src}.t FOR SELECT USING s = 'visible' TO ${user};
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

echo "--- a table filtered by a row policy"
as_user "CREATE TABLE in_view (s String) AS remote('127.0.0.1', view(SELECT * FROM ${src}.t))"
as_user "CREATE TABLE in_view_inferred AS remote('127.0.0.1', view(SELECT * FROM ${src}.t))"
as_user "CREATE TABLE in_view_join (s String) AS remote('127.0.0.1', view(SELECT a.s FROM ${src}.free AS a JOIN ${src}.t AS b ON a.s = b.s))"
as_user "CREATE TABLE in_view_in (s String) AS remote('127.0.0.1', view(SELECT s FROM ${src}.free WHERE s IN (SELECT s FROM ${src}.t)))"
as_user "CREATE TABLE in_loop (s String) AS remote('127.0.0.1', loop(${src}.t))"
as_user "CREATE TABLE in_loop_two_arguments (s String) AS remote('127.0.0.1', loop(${src}, t))"
as_user "CREATE TABLE in_engine_loop (s String) ENGINE = Remote('127.0.0.1', loop(${src}.t))"

echo "--- a table without a row policy"
as_user "CREATE TABLE free_view (s String) AS remote('127.0.0.1', view(SELECT * FROM ${src}.free))"
as_user "SELECT * FROM free_view"
as_user "CREATE TABLE free_loop (s String) AS remote('127.0.0.1', loop(${src}.free))"
as_user "SELECT * FROM free_loop LIMIT 1"

$CLICKHOUSE_CLIENT -q "DROP TABLE free_view; DROP TABLE free_loop"
