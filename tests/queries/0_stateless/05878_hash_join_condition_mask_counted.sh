#!/usr/bin/env bash

# A hash join build counts the mask of a `Nullable` `ON` condition on right-side columns in the bytes it holds.
# Both queries have `NULL` keys, so they hold the same key null map.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE VIEW right_rows AS
    SELECT if(number % 100 = 0, NULL, toUInt32(number)) AS k, toNullable(toUInt8(number < 1000000)) AS flag
    FROM numbers(200000)"
$CLICKHOUSE_CLIENT -q "CREATE VIEW left_keys AS SELECT toUInt32(number * 2) AS k FROM numbers(100000)"

settings="join_algorithm = 'hash', hash_join_layout = 'parallel', max_bytes_before_external_join = 1000000000,
    max_bytes_ratio_before_external_join = 0, max_threads = 4, max_threads_min_free_memory_per_thread = 0,
    max_block_size = 8000, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    parallel_hash_join_threshold = 0, max_rows_in_join = 0, max_bytes_in_join = 0, enable_robin_hood_hash_for_joins = 0,
    join_use_nulls = 0, collect_hash_table_stats_during_joins = 0, query_plan_join_swap_table = false,
    query_plan_optimize_join_order_randomize = 0"

held_bytes()
{
    $CLICKHOUSE_CLIENT --send_logs_level=trace -q "
        SELECT count(), sum(r.k), sum(r.flag) FROM left_keys AS l FULL ALL JOIN right_rows AS r ON $1
        SETTINGS $settings FORMAT Null" 2>&1 | grep -oE 'Build fit: held = [0-9]+' | grep -oE '[0-9]+$'
}

without_condition=$(held_bytes "l.k = r.k")
with_condition=$(held_bytes "l.k = r.k AND r.flag")
echo $(( with_condition - without_condition >= 200000 ))

$CLICKHOUSE_CLIENT -q "DROP VIEW left_keys"
$CLICKHOUSE_CLIENT -q "DROP VIEW right_rows"
