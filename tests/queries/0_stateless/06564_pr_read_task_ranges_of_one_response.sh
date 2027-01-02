#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: the failpoints are global, and the test clears the query condition cache.
# Tag no-fasttest: a test that has to run alone is kept out of the fast test.

# The marks that the query condition cache of a replica drops do not count towards the size of a read task, so a thread
# takes more marks for the task. If another thread got the next response of the coordinator in between, the task had
# ranges of two responses, not sorted. Skip indexes evaluated over them lost marks, or failed an assertion.
# https://github.com/ClickHouse/ClickHouse/issues/148235

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        SYSTEM DISABLE FAILPOINT tcp_handler_pause_before_query_plan_deserialization;
        SYSTEM DISABLE FAILPOINT slowdown_parallel_replicas_local_plan_read;
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_pr_one_response;
    CREATE TABLE t_pr_one_response (k UInt64, v UInt64, s String, INDEX v_idx v TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 64, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
    INSERT INTO t_pr_one_response SELECT number, number % 1000, if(number % 256 = 100, 'needle', 'hay') FROM numbers(256000)
    SETTINGS max_insert_threads = 1, max_block_size = 1000000, min_insert_block_size_rows = 1000000, min_insert_block_size_bytes = 0;
"

filter="v < 100000 AND s LIKE '%needle%'"

# The remote replicas read ahead of the initiator and take its marks: these come from the end of the part to its start.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT slowdown_parallel_replicas_local_plan_read"

for _ in {1..3}
do
    $CLICKHOUSE_CLIENT -q "SYSTEM CLEAR QUERY CONDITION CACHE"
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT tcp_handler_pause_before_query_plan_deserialization"

    $CLICKHOUSE_CLIENT -q "
        SELECT count(), sum(k) FROM t_pr_one_response WHERE $filter
        SETTINGS enable_parallel_replicas = 1, parallel_replicas_plan_based = 1, max_parallel_replicas = 3,
            cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
            parallel_replicas_for_non_replicated_merge_tree = 1, automatic_parallel_replicas_mode = 0,
            parallel_replicas_local_plan = 1, parallel_replicas_min_bytes_per_task = 0, max_threads = 8,
            merge_tree_min_read_task_size = 16, merge_tree_min_rows_for_concurrent_read = 1024,
            merge_tree_min_bytes_for_concurrent_read = 0, use_query_condition_cache = 1, max_rows_to_read = 0,
            use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, use_indexes_refiner_in_read_pools = 0
    " &
    select_pid=$!

    # The initiator has analyzed the table with an empty cache, the remote replicas do it with a filled one.
    $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT tcp_handler_pause_before_query_plan_deserialization PAUSE"
    $CLICKHOUSE_CLIENT -q "
        SELECT count() FROM t_pr_one_response WHERE $filter FORMAT Null
        SETTINGS enable_parallel_replicas = 0, use_query_condition_cache = 1, use_skip_indexes = 0, max_block_size = 64
    "
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT tcp_handler_pause_before_query_plan_deserialization"

    wait $select_pid
done

$CLICKHOUSE_CLIENT -q "DROP TABLE t_pr_one_response"
