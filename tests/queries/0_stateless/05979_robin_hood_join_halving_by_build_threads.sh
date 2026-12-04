#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A hash join built by 8 threads halves its hash tables instead of spilling, and returns the same result.
# The 1.5 million keys come first, so the hash tables stop growing before the join reaches half of the spill threshold.
# The join then halves them instead of switching them to the Robin Hood mode at a growth step. The other rows have a
# NULL key: the join stores them but leaves them out of the hash tables, so its bytes grow evenly and end nearly the
# same in every run. The blocks are small, so many more than the 8 blocks that the build threads insert at once are still
# to come when the join reaches half of the threshold.
QUERY="SELECT count(), sum(r.v) FROM (SELECT intHash64(number) AS k FROM numbers(100000)) AS l
    INNER JOIN (SELECT if(number < 1500000, intHash64(number), NULL) AS k, number AS v FROM numbers(4000000)) AS r ON l.k = r.k"
SETTINGS="join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', parallel_hash_join_threshold = 0,
    query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, enable_hash_join_row_store = 0, max_threads = 8,
    max_block_size = 8192, max_joined_block_size_rows = 8192, collect_hash_table_stats_during_joins = 0,
    max_bytes_ratio_before_external_join = 0, max_memory_usage = 0, max_bytes_in_join = 0, max_rows_in_join = 0,
    grace_hash_join_initial_buckets = 1, enable_parallel_replicas = 0, query_plan_optimize_join_order_randomize = 0,
    enable_robin_hood_hash_for_joins = 0, enable_robin_hood_hash_under_memory_pressure = 1"

# `SpillingHashJoin` logs the bytes of the join when they fit in memory.
EXPECTED=$($CLICKHOUSE_CLIENT --query "$QUERY SETTINGS $SETTINGS, max_bytes_before_external_join = 100000000000,
    send_logs_level = 'debug'" 2>"$CLICKHOUSE_TMP/full.log") || cat "$CLICKHOUSE_TMP/full.log" >&2
FULL=$(grep -oE 'All blocks fit in memory \([0-9]+ bytes' "$CLICKHOUSE_TMP/full.log" | grep -oE '[0-9]+' | head -n 1)
# Before a block, the join spills once its bytes reach half of the threshold, here 0.88 of the bytes it ends with.
# Halving frees more than the remaining 12%, so the join stays below that until the end.
result=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_halving" \
    --query "$QUERY SETTINGS $SETTINGS, max_bytes_before_external_join = $((FULL * 2 * 88 / 100))")
[ "$result" = "$EXPECTED" ] && echo 'the same result' || echo "$result"

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "SELECT 'spilled ' || toString(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'])
    || ', halved ' || toString(ProfileEvents['JoinRobinHoodHalvedBuckets'] > 0)
    FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_halving'
    AND type = 'QueryFinish'"
