#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `--server-side-formatting` the server encodes the result in the output format (the `Formatted` data encoding of the
# native protocol), and the client writes the bytes as they are. The output must be the same as when the client encodes it.
function check()
{
    local query="$1"
    shift
    local native server
    native=$($CLICKHOUSE_CLIENT "$@" --query "$query" | md5sum)
    server=$($CLICKHOUSE_CLIENT "$@" --server-side-formatting --query "$query" | md5sum)
    if [ "$native" == "$server" ]; then
        echo "OK"
    else
        echo "DIFF: $query"
    fi
}

echo "--- formats"
for format in TabSeparated TabSeparatedWithNamesAndTypes CSV CSVWithNames JSONEachRow JSONCompactEachRow JSONCompact JSON XML \
              Values Vertical PrettyCompact PrettySpaceNoEscapes Markdown TSKV RowBinaryWithNamesAndTypes Native Null
do
    echo -n "$format: "
    check "SELECT number, toString(number) AS s, [number, 1] AS arr, toDecimal32(number, 2) AS d, if(number % 2, NULL, number) AS n
           FROM numbers(5) FORMAT $format SETTINGS output_format_write_statistics = 0"
done

echo "--- totals, extremes, rows before limit"
for format in JSONCompact PrettyCompact TabSeparatedWithNames
do
    echo -n "$format: "
    check "SELECT number % 3 AS k, count() FROM numbers(10) GROUP BY k WITH TOTALS ORDER BY k
           FORMAT $format SETTINGS extremes = 1, output_format_write_statistics = 0"
done
check "SELECT number FROM numbers(100) WHERE number > 10 LIMIT 3 FORMAT JSON SETTINGS output_format_write_statistics = 0"

echo "--- the statistics of JSON"
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT sum(number) FROM numbers(100000) FORMAT JSON SETTINGS max_block_size = 1000" \
    | grep -o '"rows_read": [0-9]*'

# The progress of a scalar subquery, read before the format is created, is counted once.
for option in "" "--server-side-formatting"
do
    $CLICKHOUSE_CLIENT $option --query "SELECT (SELECT count() FROM numbers(100)) AS n FORMAT JSON" \
        | grep -o '"rows_read": [0-9]*\|"bytes_read": [0-9]*' | tr '\n' ' '
    echo
done

echo "--- a large result"
check "SELECT number, toString(number) FROM numbers(1000000) FORMAT CSV"
check "SELECT number, toString(number) FROM numbers(1000000) FORMAT JSONEachRow" --compression 1

echo "--- the output format"
check "SELECT 1 AS x, 'a' AS y" --format JSONEachRow
check "SELECT 1 AS x, 'a' AS y FORMAT CSV SETTINGS output_format = 'JSONEachRow'"
check "SELECT 1 AS x, 'a' AS y SETTINGS default_format = 'CSVWithNames'"
check "EXPLAIN SELECT 1 FORMAT Null"
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT 1 SETTINGS discard_query_data = 1"
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT 'empty result' WHERE 0 FORMAT JSONEachRow"
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT 'x' AS header_only WHERE 0 FORMAT CSVWithNames"

echo "--- queries without a result"
$CLICKHOUSE_CLIENT --server-side-formatting --query "
    CREATE TABLE ${CLICKHOUSE_DATABASE}.t (x UInt64, s String) ENGINE = MergeTree ORDER BY x;
    INSERT INTO ${CLICKHOUSE_DATABASE}.t SELECT number, toString(number) FROM numbers(3);
    INSERT INTO ${CLICKHOUSE_DATABASE}.t VALUES (10, 'ten');
    SET output_format_csv_crlf_end_of_line = 0;
    SELECT * FROM ${CLICKHOUSE_DATABASE}.t ORDER BY x FORMAT CSV;
    DROP TABLE ${CLICKHOUSE_DATABASE}.t;"

echo "--- external tables are sent in Native blocks"
echo -e "1\n2\n3" | $CLICKHOUSE_CLIENT --server-side-formatting --external --file=- --name=ext --structure='x UInt64' \
    --query "SELECT sum(x) AS s FROM ext FORMAT JSONEachRow"

echo "--- INTO OUTFILE"
out_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv.gz"
rm -f "$out_file"
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT number, 'a' FROM numbers(3) INTO OUTFILE '$out_file'"
$CLICKHOUSE_LOCAL --query "SELECT * FROM file('$out_file') ORDER BY ALL"
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT 42 INTO OUTFILE '$out_file' TRUNCATE"
$CLICKHOUSE_LOCAL --query "SELECT * FROM file('$out_file')"
rm -f "$out_file"
out_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.tsv"
echo "1" > "$out_file"
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT 2 INTO OUTFILE '$out_file' APPEND" 2>&1 | grep -o "CANNOT_APPEND_TO_FILE" | head -1
rm -f "$out_file"

echo "--- errors"
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT throwIf(number = 3, 'boom') FROM numbers(10) FORMAT CSV SETTINGS max_block_size = 1" 2>&1 >/dev/null \
    | grep -o "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" | head -1
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT 1 FORMAT NoSuchFormat" 2>&1 | grep -o "UNKNOWN_FORMAT" | head -1
$CLICKHOUSE_CLIENT --server-side-formatting --stage fetch_columns --query "SELECT 1" 2>&1 | grep -o "BAD_ARGUMENTS" | head -1
# The connection is usable after an error.
$CLICKHOUSE_CLIENT --server-side-formatting --query "SELECT throwIf(1) FORMAT CSV; SELECT 'after error' FORMAT CSV" --ignore-error 2>/dev/null
