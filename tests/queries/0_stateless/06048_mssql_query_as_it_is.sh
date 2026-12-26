#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the login to SQL Server needs TLS, and the build of the fast test has no OpenSSL.

# A query that is passed in place of the name of a table is sent to SQL Server as it is, not inside a subquery,
# so it can be anything that returns a result set. SQL Server describes its result without running it,
# and the columns that are needed are found in the result by their names.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

start_fake_mssql_server main

SOURCE="'127.0.0.1:$MSSQL_PORT', 'testdb'"
LOGIN="'tester', 'Pass word 😀'"
OPTIONS="SETTINGS trust_server_certificate = 1"
LOG="$MSSQL_TEST_DIR/main/log"

# Runs queries that fail and prints what identifies every error: the number of the error of SQL Server, if it has one, and the name.
function errors()
{
    $CLICKHOUSE_CLIENT --ignore-error -q "$1" 2>&1 | grep -E "^Code: " | grep -o -E "reported the error [0-9]+|\([A-Z_]+\)$" | sed -E "N; s/\n\(MSSQL_ERROR\)/ (MSSQL_ERROR)/; P; D"
}

echo "--- A common table expression, ORDER BY, a hint and a semicolon: what Transact-SQL does not accept in a subquery"
QUERY="WITH c AS (SELECT id, name FROM numbers) SELECT name, id FROM c ORDER BY id DESC OPTION (MAXDOP 1);"
$CLICKHOUSE_CLIENT -q "DESCRIBE TABLE mssql($SOURCE, query('$QUERY'), $LOGIN, $OPTIONS)" | cut -f 1,2
$CLICKHOUSE_CLIENT -q "SELECT * FROM mssql($SOURCE, query('$QUERY'), $LOGIN, $OPTIONS)"
mssql_new_log_lines main '^query: '
echo "what SQL Server was asked to describe:"
grep -E '^describe: ' "$LOG" | sort -u

echo "--- The columns that are needed are taken from the result by their names, and the other ones are skipped"
$CLICKHOUSE_CLIENT -q "
    SELECT name FROM mssql($SOURCE, query('SELECT id, name FROM numbers'), $LOGIN, $OPTIONS) WHERE id >= 4 ORDER BY id;
    SELECT count() FROM mssql($SOURCE, query('SELECT id, name FROM numbers'), $LOGIN, $OPTIONS);
    SELECT sum(c_int), count() FROM mssql($SOURCE, query('SELECT * FROM types'), $LOGIN, $OPTIONS);"
mssql_new_log_lines main '^query: '

echo "--- The result of a query has the structure and the values of the table"
diff <($CLICKHOUSE_CLIENT -q "SELECT * FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS) ORDER BY c_int FORMAT TSVWithNamesAndTypes") \
    <($CLICKHOUSE_CLIENT -q "SELECT * FROM mssql($SOURCE, query('SELECT * FROM types'), $LOGIN, $OPTIONS) ORDER BY c_int FORMAT TSVWithNamesAndTypes") \
    && echo "the same"

echo "--- A stored procedure"
$CLICKHOUSE_CLIENT -q "SELECT * FROM mssql($SOURCE, query('EXEC dbo.get_numbers'), $LOGIN, $OPTIONS) ORDER BY id"

echo "--- Quotes, a backslash right before a line break, and line breaks: SQL Server gets the same text to describe and to run"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mssql($SOURCE, query('SELECT id, name FROM numbers WHERE name <> ''it''''s\\\\\\nhere''\\r\\n'), $LOGIN, $OPTIONS)"
grep -E "^(describe|query): SELECT id, name FROM numbers WHERE name <> " "$LOG" | sort -u
echo "the batch that asks to describe it has the line breaks inside a string constant, except the one after the backslash:"
grep -F "query: DECLARE @tsql " "$LOG" | grep -F "WHERE name <> " | sort -u

echo "--- A table with declared columns: a part of the columns, in another order and of other types; nothing is asked to be described"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE mssql_declared (name String, id Int64) ENGINE = MSSQL($SOURCE, query('SELECT * FROM numbers ORDER BY id DESC'), $LOGIN) $OPTIONS;
    SELECT * FROM mssql_declared;
    SELECT id FROM mssql_declared LIMIT 2;
    CREATE TABLE mssql_unnamed (id Int32) ENGINE = MSSQL($SOURCE, query('SELECT 1, id FROM numbers'), $LOGIN) $OPTIONS;
    SELECT sum(id) FROM mssql_unnamed;"
echo "descriptions of these queries: $(grep -c -E '^describe: SELECT (\*|1, id) FROM numbers' "$LOG")"

echo "--- A column that is not declared may have a type that is not supported"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE mssql_variant (id Int32) ENGINE = MSSQL($SOURCE, query('SELECT id, v FROM variant'), $LOGIN) $OPTIONS;
    SELECT * FROM mssql_variant ORDER BY id;"

echo "--- A result whose structure cannot be used"
errors "
    SELECT * FROM mssql($SOURCE, query('SELECT id, id FROM numbers'), $LOGIN, $OPTIONS);
    SELECT * FROM mssql($SOURCE, query('SELECT id, 1 FROM numbers'), $LOGIN, $OPTIONS);
    SELECT * FROM mssql($SOURCE, query('SET NOCOUNT ON'), $LOGIN, $OPTIONS);
    SELECT * FROM mssql($SOURCE, query('SELECT id, v FROM variant'), $LOGIN, $OPTIONS);"

echo "--- An error of SQL Server about the query"
errors "
    SELECT * FROM mssql($SOURCE, query('SELECT id FROM nowhere'), $LOGIN, $OPTIONS);
    SELECT * FROM mssql($SOURCE, query('EXEC dbo.nothing'), $LOGIN, $OPTIONS);"

echo "--- A result that does not fit the declared columns"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE mssql_missing (id Int32, absent String) ENGINE = MSSQL($SOURCE, query('SELECT id, name FROM numbers'), $LOGIN) $OPTIONS;
    CREATE TABLE mssql_ambiguous (id Int32) ENGINE = MSSQL($SOURCE, query('SELECT id, id FROM numbers'), $LOGIN) $OPTIONS;
    CREATE TABLE mssql_no_result (id Int32) ENGINE = MSSQL($SOURCE, query('SET NOCOUNT ON'), $LOGIN) $OPTIONS;
    CREATE TABLE mssql_variant_needed (v String) ENGINE = MSSQL($SOURCE, query('SELECT id, v FROM variant'), $LOGIN) $OPTIONS;"
errors "
    SELECT * FROM mssql_missing;
    SELECT * FROM mssql_ambiguous;
    SELECT * FROM mssql_no_result;
    SELECT * FROM mssql_variant_needed;"

echo "--- The values that are skipped are in many packets"
start_fake_mssql_server small_packets --packet-size 512
$CLICKHOUSE_CLIENT -q "SELECT sum(id), count() FROM mssql('127.0.0.1:$MSSQL_PORT', 'testdb', query('SELECT * FROM pieces'), $LOGIN, $OPTIONS)"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE mssql_declared;
    DROP TABLE mssql_unnamed;
    DROP TABLE mssql_missing;
    DROP TABLE mssql_ambiguous;
    DROP TABLE mssql_no_result;
    DROP TABLE mssql_variant;
    DROP TABLE mssql_variant_needed;"
