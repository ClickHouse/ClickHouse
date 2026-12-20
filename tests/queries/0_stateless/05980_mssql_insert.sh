#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the login to SQL Server needs TLS, and the build of the fast test has no OpenSSL.

# Inserting with the `mssql` table function and the `MSSQL` table engine into a fake SQL Server,
# which logs the bulk load that it receives.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

start_fake_mssql_server main

SOURCE="'127.0.0.1:$MSSQL_PORT', 'testdb'"
LOGIN="'tester', 'Pass word 😀'"
OPTIONS="SETTINGS trust_server_certificate = 1"
CLIENT="$CLICKHOUSE_CLIENT --session_timezone UTC"

# Runs queries that fail and prints the names of the errors.
function errors()
{
    $CLIENT --ignore-error -q "$1" 2>&1 | grep -E "^Code: " | grep -o -E "\([A-Z_]+\)$"
}

echo "--- All the types, NULL values, the least values"
$CLIENT -q "
    INSERT INTO TABLE FUNCTION mssql($SOURCE, 'sink', $LOGIN, $OPTIONS) VALUES
    (1, 255, -9223372036854775808, true, 1.5, -2.25, -214748.3648, 922337203685477.5807, -1234567890123456789012345678.0123456789,
        '2024-02-29', '23:59:59.9999999', '2024-02-29 12:34:56.1234567', '2024-02-29 18:00:00.123', '2024-02-29 12:34:56.997', '2024-02-29 12:34:00',
        '01234567-89ab-cdef-0123-456789abcdef', 'café', 'Ünïcödé 😀', 'bin', 7),
    (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (3, 0, 0, false, 0, 0, 0, 0, 0, '0001-01-01', '00:00:00', '0001-01-01 00:00:00', '1970-01-01 00:00:00', '1753-01-01 00:00:00', '1900-01-01 00:00:00',
        '00000000-0000-0000-0000-000000000000', '', '', '', 0)"
mssql_new_log_lines main '^query: INSERT|^bulk'

echo "--- A value is sent in the type of SQL Server that corresponds to its type in ClickHouse, a local time in the time zone of the column"
$CLIENT -q "
    CREATE TABLE mssql_sink (id UInt64, c_bigint Nullable(String), c_decimal Float64, c_datetime Nullable(DateTime64(6, 'Asia/Tokyo')), c_smalldatetime Nullable(DateTime), c_nvarchar LowCardinality(Nullable(String)), c_guid Nullable(String))
    ENGINE = MSSQL($SOURCE, 'sink', $LOGIN, 'dbo') $OPTIONS;
    INSERT INTO mssql_sink VALUES
        (1, '-5', 0.5, '2024-02-29 12:34:56.998999', '2024-02-29 12:34:29', 'a', 'fedcba98-7654-3210-fedc-ba9876543210'),
        (2, '7', -2, '2024-02-29 23:59:59.999000', '2024-02-29 23:59:30', NULL, '00000000-0000-0000-0000-000000000001');"
mssql_new_log_lines main '^query: INSERT|^bulk'

echo "--- Several blocks are one bulk load"
$CLIENT --max_insert_block_size 1000 --min_insert_block_size_rows 0 --min_insert_block_size_bytes 0 -q "
    INSERT INTO mssql_sink (id, c_nvarchar) SELECT number, toString(number) FROM numbers(3500) SETTINGS max_block_size = 1000"
mssql_new_log_lines main '^query: INSERT|^bulk load' 60

echo "--- The values of an identity column"
$CLIENT -q "
    CREATE TABLE mssql_sink_identity (id Int32) ENGINE = MSSQL($SOURCE, 'sink', $LOGIN) $OPTIONS, keep_identity = 1;
    INSERT INTO mssql_sink_identity VALUES (5);
    DROP TABLE mssql_sink_identity;"
mssql_new_log_lines main '^query: INSERT'

echo "--- What cannot be sent: a string that is not UTF-8, a negative time, an array. A wide number is sent as text"
$CLIENT -q "
    CREATE TABLE mssql_sink_other (c_decimal Nullable(UInt256), c_time Nullable(Time64(3)), c_nvarchar Nullable(String))
    ENGINE = MSSQL($SOURCE, 'sink', $LOGIN) $OPTIONS;
    CREATE TABLE mssql_sink_array (c_nvarchar Array(String)) ENGINE = MSSQL($SOURCE, 'sink', $LOGIN) $OPTIONS;"
errors "
    INSERT INTO mssql_sink_other (c_nvarchar) SELECT unhex('FF');
    INSERT INTO mssql_sink_other (c_time) SELECT '-00:00:01'::Time64(3);
    INSERT INTO mssql_sink_array VALUES (['a']);"
$CLIENT -q "
    INSERT INTO mssql_sink_other (c_decimal, c_time) SELECT '1000000000000000000000000000000000000000'::UInt256, '23:59:59.999'::Time64(3);
    DROP TABLE mssql_sink_other;
    DROP TABLE mssql_sink_array;"
mssql_new_log_lines main '^bulk'

echo "--- A query is read-only"
errors "INSERT INTO TABLE FUNCTION mssql($SOURCE, query('SELECT 1 AS x'), $LOGIN, $OPTIONS) VALUES (1)"

$CLIENT -q "DROP TABLE mssql_sink"
