#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: with the setting access_control_improvements.enable_read_write_grants disabled
# (the default) a replicated access storage round-trips the user through serialized SQL, which rewrites
# READ ON ORACLE into the old-style grant on the whole source, so the user can write as well.

# The grants that the `oracle` table function and the `Oracle` table engine need from a user:
# `READ ON ORACLE` to read and to get the structure, `WRITE ON ORACLE` to insert, and both to create a table.
# Nothing listens on the port 1: a query that is refused does not get as far as connecting,
# and a query that is allowed fails to connect.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SOURCE="'127.0.0.1:1', 'service'"
LOGIN="'user', 'password'"
USER="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
TABLE="${CLICKHOUSE_DATABASE}.oracle_access"

# Runs a query as the user and prints "ok" if it succeeds, or the grant that it lacks, or the name of another error.
function as_user()
{
    local output
    output=$($CLICKHOUSE_CLIENT --user "$USER" --enable_oracle 1 -q "$1" 2>&1)
    if [ -z "$output" ]; then
        echo "ok"
    else
        echo "$output" | grep -o -E "necessary to have the grant [A-Z, ]+ ON ORACLE|\([A-Z_]+\)$" | head -n 1
    fi
}

function run_all()
{
    as_user "SELECT count() FROM oracle($SOURCE, 'numbers', $LOGIN)"
    as_user "DESCRIBE TABLE oracle($SOURCE, 'numbers', $LOGIN)"
    as_user "INSERT INTO TABLE FUNCTION oracle($SOURCE, 'sink', $LOGIN) (id) VALUES (1)"
    as_user "CREATE TABLE $TABLE (id Int32) ENGINE = Oracle($SOURCE, 'numbers', $LOGIN)"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS $TABLE"
}

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $USER;
    CREATE USER $USER;
    GRANT SELECT, INSERT, CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO $USER;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $USER"

echo "--- No grants on the source"
run_all

echo "--- READ"
$CLICKHOUSE_CLIENT -q "GRANT READ ON ORACLE TO $USER"
run_all

echo "--- WRITE"
$CLICKHOUSE_CLIENT -q "REVOKE READ ON ORACLE FROM $USER; GRANT WRITE ON ORACLE TO $USER"
run_all

echo "--- READ and WRITE"
$CLICKHOUSE_CLIENT -q "GRANT READ ON ORACLE TO $USER"
run_all

echo "--- A table that exists needs only the grants on the table"
$CLICKHOUSE_CLIENT --enable_oracle 1 -q "
    REVOKE READ, WRITE ON ORACLE FROM $USER;
    CREATE TABLE $TABLE (id Int32) ENGINE = Oracle($SOURCE, 'numbers', $LOGIN)"
as_user "SELECT count() FROM $TABLE"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE $TABLE;
    DROP USER $USER"
