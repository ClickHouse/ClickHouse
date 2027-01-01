#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: the singleton `MEMORY RESERVATION` resource is system-global state shared with the other workload tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# A workload asks an operator to free at least `min_bytes_to_spill` bytes, or the bytes it is over its
# `max_memory_before_spill` soft limit, whichever is larger (`min_bytes_to_spill`: "the minimum amount of bytes to
# spill", `src/Core/Settings.cpp`). An adaptive producer (`enable_adaptive_aggregator`) answers such a request from
# its staged records first and writes out its own hash table only when those records stay below the request. Both
# answers must leave the result of the aggregation unchanged, which is what the two queries below check.
# The first query freezes at its first thousand keys (`adaptive_aggregator_freeze_threshold`), so nearly all of its
# memory is staged records and they alone cover a request that is just over the soft limit the query crossed. The
# second query is still learning when it crosses its soft limit, so it has staged no record at all and the same kind
# of request is answered by its table.

workload_staged=wstaged_$CLICKHOUSE_TEST_UNIQUE_NAME
workload_table=wtable_$CLICKHOUSE_TEST_UNIQUE_NAME
resource=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.resources WHERE unit = 'MemoryByte'")
created_resource=
function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload_staged" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload_table" >/dev/null 2>&1 || :
    if [[ -n $created_resource ]]; then
        $CLICKHOUSE_CLIENT -q "DROP RESOURCE $resource" >/dev/null 2>&1 || :
    fi
}
trap cleanup EXIT

if [[ -z $resource ]]; then
    resource=memory_$CLICKHOUSE_TEST_UNIQUE_NAME
    $CLICKHOUSE_CLIENT -q "CREATE RESOURCE $resource (MEMORY RESERVATION)"
    created_resource=1
fi
$CLICKHOUSE_CLIENT -q "CREATE WORKLOAD $workload_staged SETTINGS max_memory = '1Gi', max_memory_before_spill = '4Mi'"
$CLICKHOUSE_CLIENT -q "CREATE WORKLOAD $workload_table SETTINGS max_memory = '1Gi', max_memory_before_spill = '16Mi'"

settings=(
    --enable_adaptive_aggregator 1
    --adaptive_aggregator_freeze_threshold_bytes 0
    --adaptive_aggregator_disable_thaw 1
    --collect_hash_table_stats_during_aggregation 0
    --use_aggregation_memory_tracker 1
    --max_bytes_before_external_group_by 0
    --max_bytes_ratio_before_external_group_by 0
    --min_bytes_to_spill 1Mi
    --max_threads 1
    --max_threads_min_free_memory_per_thread 0
    --max_block_size 8192
    --max_untracked_memory 0
    --enable_parallel_replicas 0
    --compile_aggregate_expressions 0
    --optimize_aggregation_in_order 0
    --group_by_two_level_threshold 0
    --group_by_two_level_threshold_bytes 0
    --log_queries 1
    --log_profile_events 1
)

# The table freezes at its first thousand keys, so every later key is staged. The query crosses the soft limit of
# 4 MiB while it stages, and the records it holds then are more than the bytes it is over the limit.
$CLICKHOUSE_CLIENT "${settings[@]}" --workload "$workload_staged" \
    --adaptive_aggregator_freeze_threshold 1000 --log_comment '06589 staged' -q "
SELECT count(), sum(c) FROM (SELECT number AS k, count() AS c FROM numbers(600000) GROUP BY k)
"

# The table would freeze only at 262144 keys, which is more keys than fit under the soft limit of 16 MiB: the query
# crosses the limit while the table is still learning, so the producer has staged no record and answers with the table.
$CLICKHOUSE_CLIENT "${settings[@]}" --workload "$workload_table" \
    --adaptive_aggregator_freeze_threshold 262144 --log_comment '06589 table' -q "
SELECT count(), sum(c) FROM (
    SELECT if(number < 262144, number, 1000000 + number) AS k, count() AS c
    FROM numbers(262144 + 12 * 8192) GROUP BY k)
"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT log_comment,
    ProfileEvents['MemoryReservationSpilledBytes'] > 0,
    ProfileEvents['AdaptiveAggregationStagedRecords'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND is_initial_query AND startsWith(log_comment, '06589 ')
ORDER BY log_comment
"
