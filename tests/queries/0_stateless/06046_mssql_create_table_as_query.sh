#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the login to SQL Server needs TLS, and the build of the fast test has no OpenSSL.

# A table that is created from the `mssql` table function with a query is read, and an insert into it is refused.
# An insert into the table function with a query is refused before anything is sent to SQL Server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

start_fake_mssql_server main

SOURCE="'127.0.0.1:$MSSQL_PORT', 'testdb'"
LOGIN="'tester', 'Pass word 😀'"
OPTIONS="SETTINGS trust_server_certificate = 1"

# Runs queries that fail and prints the names of the errors.
function errors()
{
    $CLICKHOUSE_CLIENT --ignore-error -q "$1" 2>&1 | grep -E "^Code: " | grep -o -E "\([A-Z_]+\)$"
}

echo "--- A table that is created from the table function with a query is read"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE mssql_query AS mssql($SOURCE, query('SELECT id, name FROM numbers'), $LOGIN, $OPTIONS);
    SELECT engine, position(create_table_query, 'query(\'SELECT id, name FROM numbers\')') > 0, position(create_table_query, 'SETTINGS trust_server_certificate = 1') > 0, position(create_table_query, 'Pass word') FROM system.tables WHERE database = currentDatabase() AND name = 'mssql_query';
    SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'mssql_query' ORDER BY position;
    SELECT * FROM mssql_query ORDER BY id;
    SELECT count() FROM mssql_query WHERE id > 2;"

echo "--- Also after it is attached again"
$CLICKHOUSE_CLIENT -q "
    DETACH TABLE mssql_query;
    ATTACH TABLE mssql_query;
    SELECT count() FROM mssql_query;"

echo "--- An insert into it is refused"
errors "INSERT INTO mssql_query VALUES (6, 'six')"
mssql_new_log_lines main '^query: INSERT|^bulk'

echo "--- An insert into the table function with a query is refused, and nothing is sent to SQL Server, the query for the structure as well"
LOG_LINES_BEFORE=$(wc -l < "$MSSQL_TEST_DIR/main/log")
errors "INSERT INTO TABLE FUNCTION mssql($SOURCE, query('SELECT id, name FROM numbers'), $LOGIN, $OPTIONS) VALUES (6, 'six')"
echo "new lines in the log of SQL Server: $(($(wc -l < "$MSSQL_TEST_DIR/main/log") - LOG_LINES_BEFORE))"

$CLICKHOUSE_CLIENT -q "DROP TABLE mssql_query"
