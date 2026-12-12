#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# By default, when the hash tables that a hash join with the parallel layout sizes for its keys would take it over
# `max_memory_usage`, the join takes half the cells in the Robin Hood mode, and stays in memory where it would fail.
#
# 6.8 million keys are about 26,600 in each of the 256 buckets, below the 32768 keys at which a bucket switches with
# `enable_robin_hood_hash_for_joins = 1`. A bucket gets 65,536 cells. In 32,768 cells the keys fill 81% of it, above the 75% at
# which a bucket grows, and below the 90% of the Robin Hood mode, so only a join with `0` fits in half the cells.
# The limits come from the peak memory of the join with `1`, because the sizes of the tables differ between builds.
KEYS=6800000

# The settings that the sizes depend on. The test runner randomizes some of them, and a `SETTINGS` clause overrides the session.
declare -A BASE_SETTINGS=(
    [join_algorithm]="'parallel_hash'"
    [hash_join_layout]="'parallel'"
    [parallel_hash_join_threshold]=0
    [query_plan_join_swap_table]=0
    [query_plan_optimize_join_order_randomize]=0
    [enable_join_runtime_filters]=0
    [max_threads]=4
    [max_block_size]=65409
    [max_joined_block_size_rows]=65409
    [join_output_by_rowlist_perkey_rows_threshold]=5
    [max_bytes_before_external_join]=0
    [max_bytes_ratio_before_external_join]=0
    [max_memory_usage]=0
    [collect_hash_table_stats_during_joins]=0
)

QUERY="SELECT count(), sum(r.v) FROM (SELECT intHash64(intHash64(number) % $KEYS) AS k FROM numbers(1000000)) AS l
    INNER JOIN (SELECT intHash64(number) AS k, number AS v FROM numbers($KEYS)) AS r ON l.k = r.k"

# Runs the query under the base settings changed by the arguments `name=value`, and prints its result, or the name of the exception
# for a memory limit. The label names the query in the query log.
run()
{
    local label=$1
    shift
    local -A settings
    local key override clause=""
    for key in "${!BASE_SETTINGS[@]}"; do settings[$key]=${BASE_SETTINGS[$key]}; done
    for override in "$@"; do settings[${override%%=*}]=${override#*=}; done
    for key in "${!settings[@]}"; do clause+="${clause:+, }$key = ${settings[$key]}"; done

    local output
    output=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${label}" --query "$QUERY SETTINGS $clause" 2>&1)
    if [[ "$output" == *MEMORY_LIMIT_EXCEEDED* ]]; then echo "MEMORY_LIMIT_EXCEEDED"; else echo "$output"; fi
}

# Prints the value of the expression `$2` for the query of `run` with that label, from the query log. Call `flush_logs` first.
logged()
{
    $CLICKHOUSE_CLIENT --query "SELECT $2 FROM system.query_log WHERE current_database = currentDatabase()
        AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1' AND type != 'QueryStart' ORDER BY event_time_microseconds DESC LIMIT 1"
}

flush_logs()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
}

compare()
{
    if [ "$1" = "$EXPECTED" ]; then echo "the same result"; else echo "$1"; fi
}

EXPECTED=$(run peak enable_robin_hood_hash_for_joins=1)
echo "result: $EXPECTED"
flush_logs
PEAK=$(logged peak memory_usage)
LIMIT=$((PEAK * 8 / 10))

echo "--- max_memory_usage is at 0.8 of the peak memory"
for mode in 1 0
do
    echo "mode $mode: $(compare "$(run "memory_$mode" enable_robin_hood_hash_for_joins="$mode" max_memory_usage=$LIMIT)")"
done
flush_logs
echo "mode 0: switched $(logged memory_0 "ProfileEvents['JoinRobinHoodSwitchesOnMemoryPressure'] > 0")"

# With room for its tables the join must not switch.
echo "--- max_memory_usage is at 1.15 of the peak memory"
echo "mode 0: $(compare "$(run headroom enable_robin_hood_hash_for_joins=0 max_memory_usage=$((PEAK * 115 / 100)))")"
flush_logs
echo "mode 0: switched $(logged headroom "ProfileEvents['JoinRobinHoodSwitchesOnMemoryPressure'] > 0")"
