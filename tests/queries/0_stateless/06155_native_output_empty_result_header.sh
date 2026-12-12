#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A result without rows in the `Native` output format is one block with the names and types of the columns
# and no rows, so a client still learns the structure of the result (the native protocol sends such a block too).

out="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.native"
query="SELECT 1 AS x, 'a' AS s WHERE 0"

read_back()
{
    ${CLICKHOUSE_LOCAL} --input-format Native --query "DESCRIBE TABLE table SETTINGS describe_compact_output = 1" < "$out"
    ${CLICKHOUSE_LOCAL} --input-format Native --query "SELECT count() FROM table" < "$out"
}

echo "-- an empty result over HTTP"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native" --data-binary "$query" > "$out"
wc -c < "$out"
read_back

echo "-- the setting disabled, or an older compatibility: no output, as before"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native&output_format_native_write_header_for_empty_result=0" --data-binary "$query" | wc -c
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native&compatibility=26.11" --data-binary "$query" | wc -c

echo "-- a result with rows is unchanged"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native" --data-binary "SELECT 1 AS x, 'a' AS s" > "$out"
wc -c < "$out"
${CLICKHOUSE_LOCAL} --input-format Native --query "SELECT * FROM table" < "$out"

echo "-- WITH TOTALS over no rows: only the header"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native" \
    --data-binary "SELECT number % 2 AS k, count() AS c FROM numbers(0) GROUP BY k WITH TOTALS" > "$out"
read_back

echo "-- an exception before any row: only the error"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&default_format=Native" --data-binary "SELECT throwIf(number = 0) AS x FROM numbers(1)" | head -c 5
echo

echo "-- clickhouse-client"
${CLICKHOUSE_CLIENT} --query "$query FORMAT Native" > "$out"
read_back

echo "-- a Native file written without rows"
file="${CLICKHOUSE_DATABASE}_empty.native"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('$file', 'Native', 'x UInt8, s String') SELECT 1, 'a' WHERE 0 SETTINGS engine_file_truncate_on_insert = 1"
${CLICKHOUSE_CLIENT} --query "DESCRIBE file('$file') SETTINGS describe_compact_output = 1"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM file('$file')"

rm -f "$out"
