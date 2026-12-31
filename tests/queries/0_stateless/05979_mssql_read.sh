#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the login to SQL Server needs TLS and the double-byte code pages need ICU, and the build of the fast test has neither OpenSSL nor ICU.

# Reading with the `mssql` table function and the `MSSQL` table engine from a fake SQL Server:
# the data types, the conditions that are sent to the server, and the answers that a real server never gives.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./mssql.lib
. "$CUR_DIR"/mssql.lib

start_fake_mssql_server main

SOURCE="'127.0.0.1:$MSSQL_PORT', 'testdb'"
LOGIN="'tester', 'Pass word 😀'"
OPTIONS="SETTINGS trust_server_certificate = 1"
CLIENT="$CLICKHOUSE_CLIENT --session_timezone UTC --output_format_pretty_single_large_number_tip_threshold 0"

# Runs queries that fail and prints what identifies every error: the number of the error of SQL Server, if it has one, and the name.
function errors()
{
    $CLIENT --ignore-error -q "$1" 2>&1 | grep -E "^Code: " | grep -o -E "reported the error [0-9]+|\([A-Z_]+\)$" | sed -E "N; s/\n\(MSSQL_ERROR\)/ (MSSQL_ERROR)/; P; D"
}

echo "--- The types of the columns"
$CLIENT -q "DESCRIBE TABLE mssql($SOURCE, 'types', $LOGIN, $OPTIONS)" | cut -f 1,2

echo "--- The values, the types without a length prefix, strings: code pages, UTF-16, values in chunks, legacy large values"
$CLIENT -q "
    SELECT * FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS) FORMAT Vertical;
    SELECT * FROM mssql($SOURCE, 'fixed_types', $LOGIN, $OPTIONS) FORMAT Vertical;
    SELECT * EXCEPT (c_varbinary, c_binary, c_varbinary_max, c_image, c_udt),
        hex(c_varbinary), hex(c_binary), hex(c_varbinary_max), hex(c_image), hex(c_udt)
    FROM mssql($SOURCE, 'strings', $LOGIN, $OPTIONS) ORDER BY id FORMAT Vertical;"

echo "--- A local time is shown as it is written with any time zone of the session, or read in the time zone of a declared column. A time with an offset is a point in time"
$CLIENT -q "
    SELECT c_datetime2_3, c_datetime, c_datetimeoffset_7 FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS) LIMIT 1 SETTINGS session_timezone = 'Asia/Tokyo';
    CREATE TABLE mssql_time_zones (c_datetime2_3 DateTime64(3, 'America/New_York'), c_datetimeoffset_7 DateTime64(7, 'America/New_York'))
    ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS;
    SELECT * FROM mssql_time_zones LIMIT 1;
    DROP TABLE mssql_time_zones;"

echo "--- Columns of other types: the values are converted. A NULL in a column that is not Nullable"
$CLIENT -q "
    CREATE TABLE mssql_other_types (c_int String, c_bigint Float64, c_date String, c_datetime DateTime, c_decimal_9_2 Int64, c_guid String, c_bit UInt8)
    ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS;
    SELECT * FROM mssql_other_types;
    DROP TABLE mssql_other_types;
    CREATE TABLE mssql_numbers (id Int32, name String) ENGINE = MSSQL($SOURCE, 'numbers', $LOGIN, 'dbo') $OPTIONS;
    SELECT id, name, _table FROM mssql_numbers ORDER BY id;
    SHOW CREATE TABLE mssql_numbers FORMAT TSVRaw;
    DROP TABLE mssql_numbers;
    SELECT toTypeName(name) FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) LIMIT 1 SETTINGS external_table_functions_use_nulls = 0;
    CREATE TABLE mssql_bool (c_tinyint Bool, c_int Nullable(Bool)) ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS;
    SELECT c_tinyint, toUInt8(c_tinyint), c_tinyint = 1, c_int, toUInt8(c_int) FROM mssql_bool;
    SELECT count() FROM mssql_bool WHERE c_tinyint = 1 OR c_int = true;
    DROP TABLE mssql_bool;" \
    | sed "s/127.0.0.1:$MSSQL_PORT/127.0.0.1:PORT/; s/^CREATE TABLE [a-zA-Z0-9_]*\./CREATE TABLE /"

echo "--- Many rows and values that span packets; a query instead of a table"
$CLIENT -q "
    SELECT count(), sum(length(payload)), sum(id) FROM mssql($SOURCE, 'big', $LOGIN, $OPTIONS);
    SELECT id FROM mssql($SOURCE, 'big', $LOGIN, $OPTIONS) WHERE payload != '' LIMIT 3;
    SELECT name FROM mssql($SOURCE, query('SELECT TOP 100 * FROM numbers'), $LOGIN, $OPTIONS) WHERE id = 5;"
errors "
    SELECT * FROM mssql($SOURCE, (SELECT 1), $LOGIN, $OPTIONS);
    SELECT * FROM mssql($SOURCE, query('SELECT 1'), $LOGIN, 'dbo', $OPTIONS);"

mssql_new_log_lines main 'no such line'

echo "--- Conditions that are sent to the server"
# The last one has a constant with a time zone: it is sent as the local time of the time zone of the session.
$CLIENT -q "
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) LIMIT 2;
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id >= 4 ORDER BY id;
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id IN (1, 2, 7) OR NOT (id < 5);
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name IS NULL;
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name = 'two' LIMIT 1;
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name = 'it''s ünï' OR name IN ('a', 'b');
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE (id, name) = (1, 'one');
    SELECT count() FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS)
    WHERE c_date >= '2024-01-01' AND c_datetime2_7 > '2020-01-01 00:00:00' AND c_datetime = '2024-02-29 12:34:56.997'
        AND c_smalldatetime < '2030-01-01 00:00:00' AND c_decimal_9_2 < 5 AND c_money != 1.5::Decimal(19, 4)
        AND c_guid = '01234567-89ab-cdef-0123-456789abcdef' AND c_bit = 1 AND c_bigint < 0 AND c_tinyint = 255 AND c_date = toDate('2024-02-29');
    SELECT count() FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS) WHERE c_datetime2_7 < toDateTime('2020-01-01 00:00:00', 'Asia/Tokyo');"
mssql_new_log_lines main '^query: SELECT'

echo "--- For the conditions, the server is asked only about the columns that the query reads"
$CLIENT -q "
    CREATE TABLE mssql_subset (c_smallint Nullable(Int16), c_int Nullable(Int32)) ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS;
    SELECT count() FROM mssql_subset WHERE c_smallint > 0;
    DROP TABLE mssql_subset;"
grep -F 'SELECT TOP 0 "c_smallint"' "$MSSQL_TEST_DIR/main/log" | cut -c1-100
MSSQL_LOG_LINES_SEEN=$(wc -l < "$MSSQL_TEST_DIR/main/log")

echo "--- Conditions that are not sent to the server"
$CLIENT -q "
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name != 'two';
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE NOT (name = 'two');
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name LIKE 't%' OR name > 'a';
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id > 1.5;
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id;
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id NOT IN (1, 2);
    SELECT count() FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS)
    WHERE c_datetime <= '2024-02-29 12:34:56.998' AND c_date <= toDateTime('2024-02-29 01:00:00') AND c_smalldatetime >= '2024-02-29 12:33:30'
        AND c_float < 0 AND c_guid > '00000000-0000-0000-0000-000000000000' AND c_datetime2_3 >= '2024-01-01 00:00:00.1234'
        AND c_time_0 > '00:00:01' AND c_bit = 2 AND c_int = '-2147483648';
    CREATE TABLE mssql_narrow (c_bigint Int32, c_datetime2_3 DateTime64(6, 'UTC'), c_decimal_9_2 Decimal(9, 3)) ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS;
    SELECT count() FROM mssql_narrow WHERE c_bigint != 5 AND c_datetime2_3 < '2030-01-01 00:00:00' AND c_decimal_9_2 < 5;
    DROP TABLE mssql_narrow;"
mssql_new_log_lines main '^query: SELECT'
errors "SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name != 'two' SETTINGS external_table_strict_query = 1"

echo "--- A NULL that is read as a default value is not compared by the server, and a comparison is not checked for NULL by it"
$CLIENT -q "
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name = '' SETTINGS external_table_functions_use_nulls = 0;
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name != 'two' AND id > 1 SETTINGS external_table_functions_use_nulls = 0;
    CREATE TABLE mssql_not_nullable (id Int32, name String) ENGINE = MSSQL($SOURCE, 'numbers', $LOGIN) $OPTIONS;
    SELECT count() FROM mssql_not_nullable WHERE name IS NOT NULL;
    SELECT count() FROM mssql_not_nullable WHERE name IN ('', 'one');
    DROP TABLE mssql_not_nullable;
    SELECT count() FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS) WHERE isNull(c_int > 3);
    SELECT count() FROM mssql($SOURCE, 'types', $LOGIN, $OPTIONS) WHERE c_int IS NULL;"
mssql_new_log_lines main '^query: SELECT'

echo "--- Local times close to a change of the offset of the time zone of the column: an equality is not sent, a bound is sent moved by two days"
$CLIENT -q "
    CREATE TABLE mssql_new_york
    (
        c_int Nullable(Int32),
        c_datetime2_7 Nullable(DateTime64(7, 'America/New_York')),
        c_datetime Nullable(DateTime64(3, 'America/New_York')),
        c_smalldatetime Nullable(DateTime64(0, 'America/New_York'))
    )
    ENGINE = MSSQL($SOURCE, 'types', $LOGIN) $OPTIONS;
    SELECT count() FROM mssql_new_york WHERE c_datetime2_7 = '2024-03-10 01:30:00';
    SELECT c_int FROM mssql_new_york WHERE c_datetime2_7 < '2024-03-10 01:30:00' AND NOT (c_datetime2_7 < '2024-03-09 12:00:00') LIMIT 1;
    SELECT c_int FROM mssql_new_york WHERE c_datetime >= '2024-11-01 00:00:00' AND c_smalldatetime > '2024-11-04 23:59:00' LIMIT 1;
    SELECT c_int FROM mssql_new_york WHERE c_datetime2_7 = '2024-06-10 01:30:00' OR c_datetime2_7 < '2024-03-07 01:30:00' LIMIT 1;
    SELECT c_int FROM mssql_new_york WHERE '2024-03-10 01:30:00' < c_datetime2_7 AND NOT ('2024-03-10 03:30:00' <= c_datetime2_7) LIMIT 1;
    DROP TABLE mssql_new_york;"
mssql_new_log_lines main '^query: SELECT'

echo "--- A string that stands for other strings of the server, or that cannot be written into a query, is not compared by the server"
$CLIENT -q "
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name = '\xEF\xBF\xBDA' OR name IN ('one', 'a\xEF\xBF\xBD');
    SELECT count() FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE name IN ('two', '\xFF');"
mssql_new_log_lines main '^query: SELECT'

echo "--- Transact-SQL has no boolean type: true and false are sent as comparisons, another constant in place of a condition is not sent"
$CLIENT -q "
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id > 2 AND true ORDER BY id;
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id < 2 OR false ORDER BY id;
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE NOT (id > 2 OR false) ORDER BY id;
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id > 2 AND 2 ORDER BY id;
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id > 2 OR NULL ORDER BY id;
    SELECT id FROM mssql($SOURCE, 'numbers', $LOGIN, $OPTIONS) WHERE id > 2 AND NULL ORDER BY id;"
mssql_new_log_lines main '^query: SELECT'

echo "--- Errors of the server"
errors "
    SELECT count() FROM mssql($SOURCE, 'error_after_rows', $LOGIN, $OPTIONS);
    SELECT * FROM mssql($SOURCE, 'error_without_message', $LOGIN, $OPTIONS);
    SELECT count() FROM mssql($SOURCE, 'no_such_table', $LOGIN, $OPTIONS);
    SELECT * FROM mssql($SOURCE, 'variant', $LOGIN, $OPTIONS);"

echo "--- Answers that a real server never gives"
QUERIES=""
for name in chunk text string decimal int time token bitmap row columns type scale precision packet
do
    QUERIES+="SELECT * FROM mssql($SOURCE, 'hostile_$name', $LOGIN, $OPTIONS) SETTINGS max_memory_usage = '100M';"
done
errors "$QUERIES"
