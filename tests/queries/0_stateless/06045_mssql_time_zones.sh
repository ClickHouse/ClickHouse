#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the login to SQL Server needs TLS, and the build of the fast test has no OpenSSL.

# The dates and times of SQL Server that have no time zone, in sessions with different time zones:
# a table that is created in one session and read in another one shows the same values, and a filter gives the same rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

start_fake_mssql_server main

SOURCE="'127.0.0.1:$MSSQL_PORT', 'testdb'"
LOGIN="'tester', 'Pass word 😀'"
OPTIONS="SETTINGS trust_server_certificate = 1"

# The row of the fake server has c_datetime2_3 = 2024-02-29 12:34:56.789 and c_datetimeoffset_7 = 2024-02-29 23:30:00.1234567 +05:30.
VALUES="SELECT toUnixTimestamp64Milli(c_datetime2_3), c_datetime2_3, toHour(c_datetime2_3), c_datetimeoffset_7 FROM mssql_inferred LIMIT 1"

echo "--- The type of a table that is created in a session in another time zone has the time zone in it"
$CLICKHOUSE_CLIENT --session_timezone Asia/Tokyo -q "CREATE TABLE mssql_inferred ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS"
$CLICKHOUSE_CLIENT -q "
    SELECT name, type FROM system.columns
    WHERE database = currentDatabase() AND table = 'mssql_inferred' AND name IN ('c_datetime2_3', 'c_datetime', 'c_smalldatetime', 'c_datetimeoffset_7')
    ORDER BY name"

echo "--- A value is the same point in time and the same text in every session"
for time_zone in Asia/Tokyo UTC America/New_York; do
    $CLICKHOUSE_CLIENT --session_timezone "$time_zone" -q "$VALUES"
done

echo "--- Also after the table is attached again in a session in another time zone"
$CLICKHOUSE_CLIENT --session_timezone America/New_York -q "DETACH TABLE mssql_inferred; ATTACH TABLE mssql_inferred;"
for time_zone in Asia/Tokyo UTC; do
    $CLICKHOUSE_CLIENT --session_timezone "$time_zone" -q "$VALUES"
done

echo "--- A string and a date are compared as they are written, a point in time is sent as its local time in the time zone of the column"
MSSQL_LOG_LINES_SEEN=$(wc -l < "$MSSQL_TEST_DIR/main/log")
for time_zone in Asia/Tokyo UTC; do
    $CLICKHOUSE_CLIENT --session_timezone "$time_zone" --external_table_strict_query 1 -q "
        SELECT count() FROM mssql_inferred WHERE c_datetime2_3 = '2024-02-29 12:34:56.789';
        SELECT count() FROM mssql_inferred WHERE c_datetime2_3 >= toDate('2024-02-29') AND c_datetime2_3 < toDate('2024-03-01');
        SELECT count() FROM mssql_inferred WHERE c_datetime2_3 = toDateTime64('2024-02-29 21:34:56.789', 3, 'Asia/Tokyo');
        SELECT count() FROM mssql_inferred WHERE c_datetime2_3 >= toDateTime64('2024-02-29 21:34:56.789', 3) AND c_datetime2_3 < toDateTime('2024-02-29 21:34:57');
        SELECT count() FROM mssql_inferred WHERE c_datetime2_3 IN (toDateTime64('2024-02-29 21:34:56.789', 3), toDateTime64('2024-02-29 12:34:56.789', 3, 'UTC'));
        SELECT count() FROM mssql_inferred WHERE (c_int, c_datetime2_3) = (-2147483648, toNullable(toDateTime64('2024-02-29 21:34:56.789', 3, 'Asia/Tokyo')));
        SELECT count() FROM mssql_inferred WHERE c_datetime2_3 = '2024-02-29T12:34:56.789Z';"
    mssql_new_log_lines main '^query: SELECT'
done

$CLICKHOUSE_CLIENT -q "DROP TABLE mssql_inferred"

echo "--- A column that is declared with another time zone: the value is a local time of it, a point in time is sent as its local time in it"
$CLICKHOUSE_CLIENT --session_timezone Asia/Tokyo --external_table_strict_query 1 -q "
    CREATE TABLE mssql_new_york (c_datetime2_3 Nullable(DateTime64(3, 'America/New_York'))) ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS;
    SELECT toUnixTimestamp64Milli(c_datetime2_3), c_datetime2_3 FROM mssql_new_york LIMIT 1;
    SELECT count() FROM mssql_new_york WHERE c_datetime2_3 = '2024-02-29 12:34:56.789';
    SELECT count() FROM mssql_new_york WHERE c_datetime2_3 = toDateTime64('2024-02-29 17:34:56.789', 3, 'UTC');
    SELECT count() FROM mssql_new_york WHERE c_datetime2_3 > toDateTime64('2024-03-01 02:34:56', 0);
    DROP TABLE mssql_new_york;"
mssql_new_log_lines main '^query: SELECT.*WHERE'

echo "--- A column of another type gets the date and time as they are written, like CAST from the default type, with any time zone of the session"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE mssql_other_types (c_datetime2_3 String, c_datetime Nullable(String), c_smalldatetime Date, c_datetimeoffset_7 String, c_datetime2_7 Date32)
    ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS"
for time_zone in Asia/Tokyo UTC America/New_York Pacific/Kiritimati; do
    $CLICKHOUSE_CLIENT --session_timezone "$time_zone" -q "
        SELECT * FROM mssql_other_types LIMIT 1;
        SELECT CAST(c_datetime2_3 AS String), CAST(c_datetime AS Nullable(String)), CAST(c_smalldatetime AS Date), CAST(c_datetimeoffset_7 AS String), CAST(c_datetime2_7 AS Date32)
        FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS) LIMIT 1"
done
$CLICKHOUSE_CLIENT -q "DROP TABLE mssql_other_types"
