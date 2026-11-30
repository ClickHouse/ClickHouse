#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `enable_robin_hood_hash_under_memory_pressure = 0` the hash tables of a hash join stay out of the Robin Hood mode.
# A join that stays in memory with the default `1` then spills, and returns the same result. `compatibility` below 26.12
# turns the setting off.

# Prints whether the query with that label switched to `GraceHashJoin`, switched its hash tables to the Robin Hood mode,
# and halved them.
events()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT --query "SELECT 'spilled ' || toString(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'])
        || ', switched ' || toString(ProfileEvents['JoinRobinHoodSwitchesOnMemoryPressure'] > 0)
        || ', halved ' || toString(ProfileEvents['JoinRobinHoodHalvedBuckets'] > 0)
        FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1'
        AND type = 'QueryFinish'"
}

# All the 1.5 million keys of the right side come in its first quarter, so the hash tables stop growing there. The rows
# after that take the join over the threshold, and with `1` it halves its hash tables there. One build thread keeps the
# bytes of the join the same in every run.
QUERY="SELECT count(), sum(r.v) FROM (SELECT intHash64(number) AS k FROM numbers(100000)) AS l
    INNER JOIN (SELECT intHash64(number % 1500000) AS k, number AS v FROM numbers(6000000)) AS r ON l.k = r.k"
SETTINGS="join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', parallel_hash_join_threshold = 0,
    query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, enable_hash_join_row_store = 0, max_threads = 1,
    max_block_size = 65409, max_joined_block_size_rows = 65409, collect_hash_table_stats_during_joins = 0,
    max_bytes_ratio_before_external_join = 0, max_memory_usage = 0, max_bytes_in_join = 0, max_rows_in_join = 0,
    grace_hash_join_initial_buckets = 1, enable_parallel_replicas = 0, query_plan_optimize_join_order_randomize = 0,
    enable_robin_hood_hash_for_joins = 0"

# `SpillingHashJoin` logs the bytes of the join when they fit in memory.
EXPECTED=$($CLICKHOUSE_CLIENT --query "$QUERY SETTINGS $SETTINGS, enable_robin_hood_hash_under_memory_pressure = 0,
    max_bytes_before_external_join = 100000000000, send_logs_level = 'debug'" 2>"$CLICKHOUSE_TMP/full.log") \
    || cat "$CLICKHOUSE_TMP/full.log" >&2
FULL=$(grep -oE 'All blocks fit in memory \([0-9]+ bytes' "$CLICKHOUSE_TMP/full.log" | grep -oE '[0-9]+' | head -n 1)
# Before a block, the join spills once its bytes reach half of the threshold, here 0.93 of the bytes it ends with.
for setting in 0 1
do
    result=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_$setting" --query "$QUERY SETTINGS $SETTINGS,
        enable_robin_hood_hash_under_memory_pressure = $setting, max_bytes_before_external_join = $((FULL * 2 * 93 / 100))")
    echo "$setting: $([ "$result" = "$EXPECTED" ] && echo 'the same result' || echo "$result"), $(events "$setting")"
done

$CLICKHOUSE_CLIENT --compatibility 26.11 --query "SELECT 'compatibility 26.11', getSetting('enable_robin_hood_hash_under_memory_pressure')"
