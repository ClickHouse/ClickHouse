#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: enables a server-global failpoint
# Tag no-fasttest: tests that enable a failpoint are kept out of the fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Over the native protocol the result is pulled from a `LazyOutputFormat` by the connection thread, chunk by chunk.
# When the time limit was exceeded before the next pull, the rows that the pipeline had already put into the
# format were dropped, and the end of the data was reported without them: with `timeout_overflow_mode = 'break'`
# the client got a truncated partial result, and with 'throw' it got a successful, empty result instead of
# `TIMEOUT_EXCEEDED`.
#
# The failpoint delays the first pull of a query whose id starts with the prefix by two seconds, which is longer
# than `max_execution_time`; the query itself finishes at once, so the whole result is sitting in the format when
# the connection thread finally pulls it. Small blocks can wait beyond the first two, so all of them are returned.

FP=pulling_async_pipeline_executor_delay_first_pull
QID_PREFIX=pulling_async_pipeline_executor_delay_first_pull_

trap '${CLICKHOUSE_CLIENT} --query "SYSTEM DISABLE FAILPOINT $FP"' EXIT
${CLICKHOUSE_CLIENT} --query "SYSTEM ENABLE FAILPOINT $FP"

echo "-- break: the rows that were already produced are returned"
${CLICKHOUSE_CLIENT} --query_id "${QID_PREFIX}${CLICKHOUSE_TEST_UNIQUE_NAME}_break" \
    --max_execution_time 1 --timeout_overflow_mode break --max_block_size 2 \
    --query "SELECT number FROM numbers(5)"

echo "-- throw: the time limit is reported"
${CLICKHOUSE_CLIENT} --query_id "${QID_PREFIX}${CLICKHOUSE_TEST_UNIQUE_NAME}_throw" \
    --max_execution_time 1 --timeout_overflow_mode throw --max_block_size 2 \
    --query "SELECT number FROM numbers(5)" 2>&1 | grep -o -m1 "TIMEOUT_EXCEEDED"

# The remaining queries only wait for the failpoint, so they run at the same time.
OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
function count_rows_on_break() # <name> <client options>
{
    ${CLICKHOUSE_CLIENT} --query_id "${QID_PREFIX}${CLICKHOUSE_TEST_UNIQUE_NAME}_break_$1" \
        --max_execution_time 1 --timeout_overflow_mode break "${@:2}" | wc -l > "${OUT}_$1"
}

# Each block of this file carries a mask of 65409 bytes for `_row_number`, and has 65 or 66 rows.
MASK_FILE="${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
${CLICKHOUSE_CLIENT} --query "INSERT INTO FUNCTION file('$MASK_FILE', Parquet, 'n UInt8') SELECT number % 1000 = 0 FROM numbers(1000000)
    SETTINGS engine_file_truncate_on_insert = 1, output_format_parquet_compression_method = 'none', output_format_parquet_row_group_size = 1000000"
MASK_QUERY="SELECT _row_number FROM file('$MASK_FILE', Parquet, 'n UInt8') WHERE n = 1"

count_rows_on_break small_blocks --max_block_size 100 --query "SELECT number FROM numbers(10000)" &
count_rows_on_break total_bytes --max_block_size 1 --query "SELECT repeat(toString(number % 10), 1000000) FROM numbers(100)" &
count_rows_on_break total_blocks --max_block_size 1 --query "SELECT number FROM numbers(5000)" &
count_rows_on_break row_mask --max_threads 1 --input_format_parquet_max_block_size 65409 --input_format_parquet_prefer_block_bytes 0 \
    --optimize_move_to_prewhere 1 \
    --query "$MASK_QUERY $(printf "UNION ALL $MASK_QUERY %.0s" {2..20})" &
count_rows_on_break large_blocks --max_block_size 10 --query "SELECT repeat(toString(number % 10), 1000000) FROM numbers(100)" &
count_rows_on_break aggregate_states --max_block_size 10 --query "SELECT arrayReduce('uniqExactState', [number]) FROM numbers(100)" &
count_rows_on_break json --max_block_size 10 --query "SELECT ('{\"a\" : ' || number || '}')::JSON FROM numbers(100)" &
${CLICKHOUSE_CLIENT} --query_id "${QID_PREFIX}${CLICKHOUSE_TEST_UNIQUE_NAME}_exception" --max_block_size 1 \
    --query "SELECT throwIf(number = 999) FROM numbers(1000)" 2>&1 \
    | grep -o -E "^0$|FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" | sort | uniq -c > "${OUT}_exception" &
wait

echo "-- break: all the small blocks that were already produced are returned"
cat "${OUT}_small_blocks"
# The exact numbers depend on the allocated size of a block and on how many blocks a slow build makes in time.
echo "-- break: more than two blocks of 1 MB wait, but no more than 8 MiB together"
awk '{ print ($1 > 3 && $1 < 20) }' "${OUT}_total_bytes"
echo "-- break: no more than 1024 blocks wait"
awk '{ print ($1 > 3 && $1 < 1100) }' "${OUT}_total_blocks"
# No lower limit: a slow machine may read nothing from the file before the time limit.
echo "-- break: the row mask that a block carries for _row_number counts too"
awk '{ print ($1 < 9000) }' "${OUT}_row_mask"
echo "-- break: blocks larger than 8 MiB still wait two at a time"
cat "${OUT}_large_blocks"
echo "-- break: blocks with aggregate function states or JSON still wait two at a time"
cat "${OUT}_aggregate_states" "${OUT}_json"
# The last block may not have reached the queue when the next one throws.
echo "-- exception: the blocks that were produced before it are returned"
awk '{ print ($2 == "0" ? $1 > 990 : $2) }' "${OUT}_exception"

rm -f "${OUT}"_* "${USER_FILES_PATH:?}/$MASK_FILE"
