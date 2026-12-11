#!/usr/bin/env bash
# Tags: long
# - long: takes about 3 minutes under sanitizers in the flaky check.
# Random settings limits: enable_robin_hood_hash_under_memory_pressure=(1, 1)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# By default a hash join that reaches the spill threshold rebuilds its hash tables in the Robin Hood mode in half their cells
# when that is enough to stay in memory.
# `enable_robin_hood_hash_for_joins = 1` does not halve, and switches only hash tables much larger than these, so a join
# with `1` spills. So does a join with `enable_robin_hood_hash_under_memory_pressure = 0`, which `compatibility` below
# 26.12 sets.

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

echo "--- the rows after the last growth take the join over the spill threshold"
# All the 1.5 million keys of the right side come in its first quarter, so the hash tables stop growing there, and the rows
# after that take the join over the threshold with no growth step to switch at. One build thread keeps the bytes of the join
# the same in every run.
QUERY="SELECT count(), sum(r.v) FROM (SELECT intHash64(number) AS k FROM numbers(100000)) AS l
    INNER JOIN (SELECT intHash64(number % 1500000) AS k, number AS v FROM numbers(6000000)) AS r ON l.k = r.k"
SETTINGS="join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', parallel_hash_join_threshold = 0,
    query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, enable_hash_join_row_store = 0, max_threads = 1,
    max_block_size = 65409, max_joined_block_size_rows = 65409, collect_hash_table_stats_during_joins = 0,
    max_bytes_ratio_before_external_join = 0, max_memory_usage = 0, max_bytes_in_join = 0, max_rows_in_join = 0,
    grace_hash_join_initial_buckets = 1, enable_parallel_replicas = 0, query_plan_optimize_join_order_randomize = 0"

# `SpillingHashJoin` logs the bytes of the join when they fit in memory.
EXPECTED=$($CLICKHOUSE_CLIENT --query "$QUERY SETTINGS $SETTINGS, enable_robin_hood_hash_for_joins = 1,
    max_bytes_before_external_join = 100000000000, send_logs_level = 'debug'" 2>"$CLICKHOUSE_TMP/full.log") \
    || cat "$CLICKHOUSE_TMP/full.log" >&2
echo "result: $EXPECTED"
FULL=$(grep -oE 'All blocks fit in memory \([0-9]+ bytes' "$CLICKHOUSE_TMP/full.log" | grep -oE '[0-9]+' | head -n 1)
# Before a block, the join spills once its bytes reach half of the threshold, here 0.93 of the bytes it ends with.
# Halving frees more than the remaining 7%.
THRESHOLD=$((FULL * 2 * 93 / 100))
for mode in 1 0
do
    result=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_threshold_$mode" \
        --query "$QUERY SETTINGS $SETTINGS, enable_robin_hood_hash_for_joins = $mode, max_bytes_before_external_join = $THRESHOLD")
    echo "mode $mode: $([ "$result" = "$EXPECTED" ] && echo 'the same result' || echo "$result")"
    echo "mode $mode: $(events "threshold_$mode")"
done
result=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_threshold_off" --query "$QUERY SETTINGS $SETTINGS,
    enable_robin_hood_hash_for_joins = 0, enable_robin_hood_hash_under_memory_pressure = 0,
    max_bytes_before_external_join = $THRESHOLD")
echo "enable_robin_hood_hash_under_memory_pressure = 0: $([ "$result" = "$EXPECTED" ] && echo 'the same result' || echo "$result")"
echo "enable_robin_hood_hash_under_memory_pressure = 0: $(events threshold_off)"
# The setting is reset first: CI passes it explicitly, and an explicit value is not changed by `compatibility`.
$CLICKHOUSE_CLIENT --compatibility 26.11 --query "SET enable_robin_hood_hash_under_memory_pressure = DEFAULT;
    SELECT 'compatibility 26.11', getSetting('enable_robin_hood_hash_under_memory_pressure')"

echo "--- the last block takes the join over the spill threshold"
# The right table has two blocks: 1.5 million keys, then the same keys with long strings. The hash tables stop growing in
# the first block, and the join stays below half of the threshold until the second, so only the check after the last block,
# at the full threshold, sees the bytes of the join.
$CLICKHOUSE_CLIENT --query "CREATE TABLE right_blocks (k UInt64, v UInt64, s String) ENGINE = Memory"
$CLICKHOUSE_CLIENT --query "INSERT INTO right_blocks SELECT intHash64(number), number, '' FROM numbers(1500000)
    SETTINGS max_block_size = 2000000, max_insert_block_size = 2000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0"
$CLICKHOUSE_CLIENT --query "INSERT INTO right_blocks SELECT intHash64(number), number, repeat('x', 130) FROM numbers(1500000)
    SETTINGS max_block_size = 2000000, max_insert_block_size = 2000000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0"
LAST_BLOCK_QUERY="SELECT count(), sum(r.v), sum(length(r.s)) FROM (SELECT intHash64(number) AS k FROM numbers(100000)) AS l
    INNER JOIN right_blocks AS r ON l.k = r.k"
LAST_BLOCK_SETTINGS="$SETTINGS, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0"
LAST_BLOCK_EXPECTED=$($CLICKHOUSE_CLIENT --query "$LAST_BLOCK_QUERY SETTINGS $LAST_BLOCK_SETTINGS, enable_robin_hood_hash_for_joins = 1,
    max_bytes_before_external_join = 100000000000, send_logs_level = 'debug'" 2>"$CLICKHOUSE_TMP/last_block_full.log") \
    || cat "$CLICKHOUSE_TMP/last_block_full.log" >&2
FULL=$(grep -oE 'All blocks fit in memory \([0-9]+ bytes' "$CLICKHOUSE_TMP/last_block_full.log" | grep -oE '[0-9]+' | head -n 1)
# Halving frees about 11% of the bytes of the join.
for mode in 1 0
do
    result=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_last_block_$mode" --query "$LAST_BLOCK_QUERY SETTINGS
        $LAST_BLOCK_SETTINGS, enable_robin_hood_hash_for_joins = $mode, max_bytes_before_external_join = $((FULL * 95 / 100))")
    echo "mode $mode: $([ "$result" = "$LAST_BLOCK_EXPECTED" ] && echo 'the same result' || echo "$result")"
    echo "mode $mode: $(events "last_block_$mode")"
done
