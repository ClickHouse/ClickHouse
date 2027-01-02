#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `--server-side-formatting` the client sends the data of an INSERT as is, and the server parses it in the input format
# (the `Formatted` data encoding of the native protocol), as the HTTP interface does.
CLIENT="$CLICKHOUSE_CLIENT --server-side-formatting"

$CLICKHOUSE_CLIENT --query "CREATE TABLE t (x UInt64, s String, d Date DEFAULT '2000-01-01') ENGINE = MergeTree ORDER BY x"

function show()
{
    $CLICKHOUSE_CLIENT --query "SELECT * FROM t ORDER BY x FORMAT CSV"
    $CLICKHOUSE_CLIENT --query "TRUNCATE TABLE t"
}

echo "--- the data from stdin, the defaults of the omitted columns"
printf '1,a\n2,b\n' | $CLIENT --query "INSERT INTO t (x, s) FORMAT CSV"
printf '{"x": 3, "s": "c", "d": "2024-01-02"}\n{"x": 4}\n' | $CLIENT --query "INSERT INTO t FORMAT JSONEachRow"
printf 'x\ts\n5\te\n' | $CLIENT --query "INSERT INTO t (x, s) FORMAT TSVWithNames"
printf "(6, 'f', '2024-01-03')" | $CLIENT --query "INSERT INTO t VALUES"
$CLICKHOUSE_CLIENT --query "SELECT 7::UInt64, 'g', '2024-01-04'::Date FORMAT RowBinary" | $CLIENT --query "INSERT INTO t FORMAT RowBinary"
show

echo "--- the data inlined in the query, then the data from stdin"
$CLIENT --query "INSERT INTO t (x, s) VALUES (1, 'inline')"
printf '3,stdin\n' | $CLIENT --query "INSERT INTO t (x, s) FORMAT CSV
2,inline
"
show

echo "--- the input function"
printf '1,a\n2,b\n' | $CLIENT --query "INSERT INTO t SELECT x * 10, upper(s), '2024-01-05' FROM input('x UInt64, s String') FORMAT CSV"
show

echo "--- a large insert, with and without compression"
$CLICKHOUSE_CLIENT --query "SELECT number, toString(number) FROM numbers(100000) FORMAT TSV" | $CLIENT --query "INSERT INTO t (x, s) FORMAT TSV"
$CLICKHOUSE_CLIENT --query "SELECT number, toString(number) FROM numbers(100000, 100000) FORMAT TSV" | $CLIENT --compression 1 --query "INSERT INTO t (x, s) FORMAT TSV"
$CLICKHOUSE_CLIENT --query "SELECT count(), sum(x), sum(toUInt64(s)) FROM t"
$CLICKHOUSE_CLIENT --query "TRUNCATE TABLE t"

echo "--- asynchronous inserts"
printf '1,a\n2,b\n' | $CLIENT --async_insert 1 --wait_for_async_insert 1 --query "INSERT INTO t (x, s) FORMAT CSV"
printf '3,c\n4,d\n' | $CLIENT --async_insert 1 --wait_for_async_insert 1 --async_insert_max_data_size 2 --query "INSERT INTO t (x, s) FORMAT CSV"
show

echo "--- errors"
# A bad row after many parts of the data: nothing is inserted.
{ $CLICKHOUSE_CLIENT --query "SELECT number, 'a' FROM numbers(100000) FORMAT CSV"; echo 'bad row'; } \
    | $CLIENT --async_insert 0 --max_insert_block_size 1000000 --query "INSERT INTO t (x, s) FORMAT CSV" 2>&1 \
    | grep -o "CANNOT_PARSE_INPUT_ASSERTION_FAILED\|CANNOT_PARSE_TEXT\|CANNOT_PARSE_NUMBER\|INCORRECT_DATA" | head -1
$CLICKHOUSE_CLIENT --query "SELECT count() FROM t"
printf '1,a\n' | $CLIENT --query "INSERT INTO t (x, s) RETURNING (SELECT x) FORMAT CSV" 2>&1 | grep -o "NOT_IMPLEMENTED" | head -1
printf '1\n' | $CLIENT --query "SELECT * FROM input('x UInt64') FORMAT CSV" 2>&1 | grep -o "INVALID_USAGE_OF_INPUT" | head -1
$CLIENT --query "INSERT INTO t FROM INFILE '/dev/null' FORMAT CSV" 2>&1 | grep -o "BAD_ARGUMENTS" | head -1
$CLIENT --query "INSERT INTO t FORMAT CSV" < /dev/null 2>&1 | grep -o "NO_DATA_TO_INSERT" | head -1
printf '1,a\n' | $CLIENT --run_query_in_background 1 --query "INSERT INTO t (x, s) FORMAT CSV" 2>&1 | grep -o "BAD_ARGUMENTS" | head -1
# The server does not know whether the client has more data after the inline data, so the query is not run in the background.
printf '2,stdin\n' | $CLIENT --run_query_in_background 1 --query $'INSERT INTO t (x, s) FORMAT CSV\n1,inline\n' 2>&1 | grep -o "BAD_ARGUMENTS" | head -1
$CLIENT --run_query_in_background 1 --query $'INSERT INTO t (x, s) RETURNING (SELECT x) FORMAT CSV\n1,inline\n' < /dev/null 2>&1 | grep -o "NOT_IMPLEMENTED" | head -1
printf '1,a\n' | $CLIENT --query "INSERT INTO no_such_table FORMAT CSV" 2>&1 | grep -o "UNKNOWN_TABLE" | head -1
# A query that does not read data does not get the data from stdin.
echo 'not the data of the query' | $CLIENT --query "SELECT 'stdin is ignored'"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM t"

echo "--- a local error reading the data keeps the session"
# A decompression error of stdin happens in the client: the INSERT is cancelled, and the next queries
# run in the same session (the temporary table is still there).
BAD_GZ="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv.gz"
printf 'not a gzip stream\n' > "$BAD_GZ"
$CLIENT --ignore-error \
    --query "CREATE TEMPORARY TABLE t_recovery (x UInt64) ENGINE = Memory" \
    --query "INSERT INTO t_recovery FORMAT CSV" \
    --query "SELECT 42" \
    --query "SELECT count() FROM t_recovery" < "$BAD_GZ" 2>&1 | grep -o "CANNOT_DECOMPRESS\|^[0-9]*$" | uniq
# The same with `partial_result_on_first_cancel`: the only `Cancel` of the client ends the upload.
$CLIENT --ignore-error --partial_result_on_first_cancel 1 \
    --query "CREATE TEMPORARY TABLE t_recovery (x UInt64) ENGINE = Memory" \
    --query "INSERT INTO t_recovery FORMAT CSV" \
    --query "SELECT 42" \
    --query "SELECT count() FROM t_recovery" < "$BAD_GZ" 2>&1 | grep -o "CANNOT_DECOMPRESS\|^[0-9]*$" | uniq
rm -f "$BAD_GZ"

echo "--- an INSERT that finishes before reading all the data keeps the session"
# `LIMIT` stops reading the data: the server discards the rest of it, and the temporary table is still there.
printf '1\n2\n3\n' | $CLIENT \
    --query "CREATE TEMPORARY TABLE t_limit (x UInt64) ENGINE = Memory" \
    --query "INSERT INTO t_limit SELECT * FROM input('x UInt64') LIMIT 1
             SETTINGS input_format_parallel_parsing = 0, input_format_csv_detect_header = 0,
                      max_insert_block_size = 1, min_insert_block_size_rows = 0
             FORMAT CSV" \
    --query "SELECT count() FROM t_limit"
# The query finishes while the client still sends the data: the client sees `EndOfStream` before the end of stdin.
{ printf '1\n2\n'; sleep 0.5; printf '3\n'; } | $CLIENT \
    --query "CREATE TEMPORARY TABLE t_limit (x UInt64) ENGINE = Memory" \
    --query "INSERT INTO t_limit SELECT * FROM input('x UInt64') LIMIT 1
             SETTINGS input_format_parallel_parsing = 0, input_format_csv_detect_header = 0,
                      max_insert_block_size = 1, min_insert_block_size_rows = 0
             FORMAT CSV" \
    --query "SELECT count() FROM t_limit"

$CLICKHOUSE_CLIENT --query "DROP TABLE t"
