#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An exception while the Parquet writer encodes row groups in several threads must fail the query with that exception.
# It must not crash the process, must not hang, and must not leave a file that looks complete.

STDERR_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.stderr"
PARQUET_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
trap 'rm -f "$STDERR_FILE" "$PARQUET_FILE"' EXIT

# Every row is a row group of 21 columns, so the queue of the encoder threads is never empty for long.
WRITER_SETTINGS=(--max_block_size=1 --output_format_parquet_parallel_encoding=1 --output_format_parquet_row_group_size=1)
MORE_COLUMNS=$(printf ', number AS c%d' {1..20})

# The row number $1 is out of range for Parquet.
function timestamps()
{
    echo "if(number = $1, '2263-01-01 00:00:00', '2020-01-01 00:00:00')::DateTime64(7) AS t"
}

# Which thread meets the exception depends on timing, so run the query up to $1 times, but not longer than $2 seconds.
function check_reports_error()
{
    local runs=$1 deadline=$((SECONDS + $2)) error=$3 reached=0 i code
    shift 3
    for ((i = 0; i < runs && SECONDS < deadline; ++i)); do
        timeout 120 $CLICKHOUSE_LOCAL "${WRITER_SETTINGS[@]}" "$@" > /dev/null 2> "$STDERR_FILE"
        code=$?
        # 124 is the timeout, 128 + N is the signal N. The code of MEMORY_LIMIT_EXCEEDED is 241.
        if ((code >= 124 && code < 160)); then
            echo "$error: exit code $code"
            head -c 2000 "$STDERR_FILE"
            echo
            return
        fi
        grep -q -F "($error)" "$STDERR_FILE" && reached=1
    done
    ((reached)) && echo "$error: OK" || echo "$error: not reached"
}

# The exception comes from any allocation, also from one between two columns of a row group.
check_reports_error 30 30 MEMORY_LIMIT_EXCEEDED \
    --max_threads=4 --max_untracked_memory=0 --memory_tracker_fault_probability=0.0001 \
    -q "SELECT number $MORE_COLUMNS FROM numbers(2000) FORMAT Parquet"

# The exception comes from the encoding of one column, in an encoder thread or in the thread that writes.
check_reports_error 20 20 VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE \
    --max_threads=2 \
    -q "SELECT $(timestamps 100) $MORE_COLUMNS FROM numbers(200) FORMAT Parquet"

# The first row group is written, the second one fails. The file must not get a footer, which ends with `PAR1`.
$CLICKHOUSE_LOCAL "${WRITER_SETTINGS[@]}" --max_threads=1 \
    -q "SELECT $(timestamps 1) FROM numbers(3) INTO OUTFILE '$PARQUET_FILE' FORMAT Parquet" 2> "$STDERR_FILE"
grep -c -m1 -F '(VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE)' "$STDERR_FILE"
[[ $(tail -c 4 "$PARQUET_FILE" | tr -d '\0') == PAR1 ]] && echo "footer after an error" || echo "no footer"

# A block with columns and without rows is not a row group.
$CLICKHOUSE_CURL "$CLICKHOUSE_URL" -d "
    SELECT arrayJoin(emptyArrayUInt8()) AS x FROM numbers(5) FORMAT Parquet
    SETTINGS max_threads = 4, output_format_parquet_parallel_encoding = 1, output_format_parquet_row_group_size_bytes = 0" > "$PARQUET_FILE"
$CLICKHOUSE_LOCAL -q "SELECT num_rows, num_row_groups FROM file('$PARQUET_FILE', ParquetMetadata)"
