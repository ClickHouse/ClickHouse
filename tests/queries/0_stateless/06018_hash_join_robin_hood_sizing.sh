#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A hash join sizes its hash tables in a round before it inserts the keys. When the tables of the round do not
# fit under the spill threshold, but the keys fit in half the cells in the Robin Hood mode, the round takes that mode instead
# of spilling, and the join returns the same result. `enable_robin_hood_hash_for_joins = 1` puts only much larger buckets in
# that mode, so a join with it spills, as a join with `enable_robin_hood_hash_under_memory_pressure = 0` does.
#
# 1.7 million keys are about 6,600 in each of the 256 buckets. A round sizes a bucket to 16,384 cells. In 8,192 cells the keys
# fill 81% of it, above the 75% at which a bucket grows, and below the 90% of the Robin Hood mode.

SETTINGS="join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', parallel_hash_join_threshold = 0,
    query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, enable_hash_join_row_store = 0, max_threads = 1,
    max_block_size = 65409, max_joined_block_size_rows = 65409, collect_hash_table_stats_during_joins = 0,
    max_bytes_ratio_before_external_join = 0, max_memory_usage = 0, max_bytes_in_join = 0, max_rows_in_join = 0,
    grace_hash_join_initial_buckets = 1, enable_parallel_replicas = 0, query_plan_optimize_join_order_randomize = 0,
    join_use_nulls = 0"

LEFT="(SELECT intHash64(number) AS k, toString(number) AS s FROM numbers(1600000, 200000))"
RIGHT="(SELECT intHash64(number) AS k, toString(number) AS s, number AS v FROM numbers(1700000))"

# Prints whether the query with that label spilled and switched to the Robin Hood mode.
events()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT --query "SELECT 'spilled ' || toString(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'])
        || ', switched ' || toString(ProfileEvents['JoinRobinHoodSwitchesOnMemoryPressure'] > 0)
        FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1'
        AND type = 'QueryFinish'"
}

# Runs a query once with each of the settings after its first three arguments, at a spill threshold of `PERCENT` of the bytes
# that the join ends with when it fits, and prints whether each run returns the result of the join that fits.
# The server logs the bytes of a join that fits in memory.
PERCENT=80
check()
{
    local label=$1 query=$2 extra=${3:+, $3}
    shift 3
    local expected full
    expected=$($CLICKHOUSE_CLIENT --query "$query SETTINGS $SETTINGS$extra, max_bytes_before_external_join = 100000000000,
        send_logs_level = 'debug'" 2>"$CLICKHOUSE_TMP/${label}.log") || cat "$CLICKHOUSE_TMP/${label}.log" >&2
    full=$(grep -oE 'All blocks fit in memory \([0-9]+ bytes' "$CLICKHOUSE_TMP/${label}.log" | grep -oE '[0-9]+' | head -n 1)
    local mode=0 settings result
    for settings in "$@"
    do
        mode=$((mode + 1))
        result=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${label}_${mode}" --query "$query SETTINGS
            $SETTINGS$extra, $settings, max_bytes_before_external_join = $((full * PERCENT / 100))")
        echo "$label, $settings: $([ "$result" = "$expected" ] && echo 'the same result' || echo "$result instead of $expected"), $(events "${label}_${mode}")"
    done
}

DEFAULT="enable_robin_hood_hash_for_joins = 0, enable_robin_hood_hash_under_memory_pressure = 1"
check inner "SELECT count(), sum(r.v) FROM $LEFT AS l INNER JOIN $RIGHT AS r ON l.k = r.k" "" "$DEFAULT" \
    "enable_robin_hood_hash_for_joins = 1, enable_robin_hood_hash_under_memory_pressure = 1" \
    "enable_robin_hood_hash_for_joins = 0, enable_robin_hood_hash_under_memory_pressure = 0"
$CLICKHOUSE_CLIENT --compatibility 26.11 --query "SELECT 'compatibility 26.11', getSetting('enable_robin_hood_hash_under_memory_pressure')"
# Several build threads insert into the buckets that the round sized.
check build_threads "SELECT count(), sum(r.v) FROM $LEFT AS l INNER JOIN $RIGHT AS r ON l.k = r.k" "max_threads = 8" "$DEFAULT"
# `RIGHT` keeps a used flag per cell.
check right "SELECT count(), sum(cityHash64(l.k, r.v)) FROM $LEFT AS l RIGHT JOIN $RIGHT AS r ON l.k = r.k" "" "$DEFAULT"
STRING_QUERY="SELECT count(), sum(cityHash64(l.s, r.v)) FROM $LEFT AS l INNER JOIN $RIGHT AS r ON l.s = r.s"
check packed_string "$STRING_QUERY" "enable_packed_string_keys_in_hash_join = 1" "$DEFAULT"
# Without packing, the hash tables store the strings with their hashes.
check string "$STRING_QUERY" "enable_packed_string_keys_in_hash_join = 0" "$DEFAULT"
# The map of a `LEFT ANTI` join holds only the keys.
check left_anti "SELECT count() FROM $LEFT AS l LEFT ANTI JOIN $RIGHT AS r ON l.k = r.k" "" "$DEFAULT"
# With room for the usual tables of the round, the join neither spills nor switches.
PERCENT=120 check room "SELECT count(), sum(r.v) FROM $LEFT AS l INNER JOIN $RIGHT AS r ON l.k = r.k" "" "$DEFAULT"
