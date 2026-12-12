#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the login to SQL Server needs TLS, and the build of the fast test has no OpenSSL.

# A condition with a constant of `smalldatetime` up to 2079-06-06 23:59, the last value of the type, is sent to SQL Server.
# A later constant is out of the range of the type, and SQL Server cannot convert it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

start_fake_mssql_server main

TABLE="mssql('127.0.0.1:$MSSQL_PORT', 'testdb', 'types', 'tester', 'Pass word 😀', SETTINGS trust_server_certificate = 1)"
CLIENT="$CLICKHOUSE_CLIENT --session_timezone UTC"

for value in '2078-12-31 23:59:00' '2079-01-01 00:00:00' '2079-06-06 23:59:00' '2079-06-07 00:00:00' '2079-07-01 00:00:00'; do
    $CLIENT -q "SELECT count() FROM $TABLE WHERE c_smalldatetime = '$value'"
    mssql_new_log_lines main '^query: SELECT '
done

echo "--- With external_table_strict_query, a constant out of the range is an error"
$CLIENT --external_table_strict_query 1 -q "SELECT count() FROM $TABLE WHERE c_smalldatetime = '2079-06-06 23:59:00'"
$CLIENT --external_table_strict_query 1 -q "SELECT count() FROM $TABLE WHERE c_smalldatetime = '2079-06-07 00:00:00'" 2>&1 | grep -q -F 'INCORRECT_QUERY' && echo 'INCORRECT_QUERY'
# Temporary line to make the flaky check run this test.
