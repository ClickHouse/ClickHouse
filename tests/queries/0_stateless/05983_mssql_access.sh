#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: the login to SQL Server needs TLS, and the build of the fast test has no OpenSSL.
# Tag no-replicated-database: with `access_control_improvements.enable_read_write_grants` disabled (the default),
# a replicated access storage round-trips the user through serialized SQL, which rewrites `READ ON MSSQL`
# into the old-style grant of the whole source, so the test cannot tell `READ` from `WRITE` there.

# The grants that the `mssql` table function and the `MSSQL` table engine need from a user:
# `READ ON MSSQL` to read and to get the structure, `WRITE ON MSSQL` to insert, and both to create a table.
# A query that is refused does not connect to the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

start_fake_mssql_server main

SOURCE="'127.0.0.1:$MSSQL_PORT', 'testdb'"
LOGIN="'tester', 'Pass word 😀'"
OPTIONS="SETTINGS trust_server_certificate = 1"
USER="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE="${CLICKHOUSE_DATABASE}.mssql_access"

# Runs a query as the user and prints the beginning of its result (or "ok" if it has none), or the grant that it lacks.
function as_user()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "$USER" -q "$1" 2>&1)
    if [ -z "$output" ]; then
        echo "ok"
    else
        echo "$output" | grep -o -E "^[0-9]+$|^id|necessary to have the grant [A-Z ]+ ON MSSQL|\([A-Z_]+\)$" | head -n 1
    fi
}

function run_all()
{
    as_user "SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS)"
    as_user "DESCRIBE TABLE mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS)"
    as_user "INSERT INTO TABLE FUNCTION mssql($SOURCE, 'sink', $LOGIN, $OPTIONS) (id) VALUES (1)"
    as_user "CREATE TABLE $TABLE (id Int32) ENGINE = MSSQL($SOURCE, 'numbers', $LOGIN) $OPTIONS"
    as_user "CREATE TABLE $TABLE AS mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS)"
}

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $USER;
    CREATE USER $USER;
    GRANT SELECT, INSERT, CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO $USER;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $USER"

echo "--- No grants on the source"
run_all
echo "logins: $(grep -c '^login' "$MSSQL_TEST_DIR/main/log")"

echo "--- READ"
$CLICKHOUSE_CLIENT -q "GRANT READ ON MSSQL TO $USER"
run_all

echo "--- WRITE"
$CLICKHOUSE_CLIENT -q "REVOKE READ ON MSSQL FROM $USER; GRANT WRITE ON MSSQL TO $USER"
run_all

echo "--- A table that exists needs only the grants on the table"
$CLICKHOUSE_CLIENT -q "
    REVOKE WRITE ON MSSQL FROM $USER;
    CREATE TABLE $TABLE (id Int32) ENGINE = MSSQL($SOURCE, 'numbers', $LOGIN) $OPTIONS"
as_user "SELECT count() FROM $TABLE"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE $TABLE;
    DROP USER $USER"
