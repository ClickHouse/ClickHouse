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

echo "-- break: all the small blocks that were already produced are returned"
${CLICKHOUSE_CLIENT} --query_id "${QID_PREFIX}${CLICKHOUSE_TEST_UNIQUE_NAME}_break_small_blocks" \
    --max_execution_time 1 --timeout_overflow_mode break --max_block_size 100 \
    --query "SELECT number FROM numbers(10000)" | wc -l

echo "-- break: blocks larger than 8 MiB still wait two at a time"
${CLICKHOUSE_CLIENT} --query_id "${QID_PREFIX}${CLICKHOUSE_TEST_UNIQUE_NAME}_break_large_blocks" \
    --max_execution_time 1 --timeout_overflow_mode break --max_block_size 10 \
    --query "SELECT repeat(toString(number % 10), 1000000) FROM numbers(100)" | wc -l

echo "-- break: blocks with aggregate function states still wait two at a time"
${CLICKHOUSE_CLIENT} --query_id "${QID_PREFIX}${CLICKHOUSE_TEST_UNIQUE_NAME}_break_aggregate_states" \
    --max_execution_time 1 --timeout_overflow_mode break --max_block_size 10 \
    --query "SELECT arrayReduce('uniqExactState', [number]) FROM numbers(100)" | wc -l

# A secondary query on a compressed connection gets its result blocks serialized in the pipeline (`ColumnBLOB`).
# The client cannot print those, so the number of rows is read from the query log.
echo "-- break: also inside Dynamic, when the blocks are serialized for the initiator of a distributed query"
MARSHALLED_QID="${QID_PREFIX}${CLICKHOUSE_TEST_UNIQUE_NAME}_break_aggregate_states_marshalled_$(random_str 10)"
${CLICKHOUSE_CLIENT} --query_id "$MARSHALLED_QID" \
    --query_kind secondary_query --stage with_mergeable_state --compression 1 --enable_parallel_blocks_marshalling 1 \
    --max_execution_time 1 --timeout_overflow_mode break --max_block_size 10 \
    --query "SELECT arrayReduce('uniqExactState', [number])::Dynamic FROM numbers(100) FORMAT Null"
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "
    SELECT result_rows FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type = 'QueryFinish'
        AND query_id = '$MARSHALLED_QID'"
