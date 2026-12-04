#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# By default, a bucket of the hash tables of a hash join switches to the Robin Hood mode in place when growing would take the
# join over the memory limit. That moves the cells of the bucket, so the join must return the result of the same join without
# that pressure. A join with `OR` does not spill, so it grows its hash tables as the keys come, and several of them at once.
# `06018_spilling_hash_join_robin_hood_round` covers the join kinds of a join that can spill.

SETTINGS="join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', parallel_hash_join_threshold = 0,
    query_plan_join_swap_table = 0, enable_join_runtime_filters = 0, enable_hash_join_row_store = 0, max_threads = 1,
    max_block_size = 65409, max_joined_block_size_rows = 65409, collect_hash_table_stats_during_joins = 0,
    max_bytes_ratio_before_external_join = 0, max_memory_usage = 0, max_bytes_in_join = 0, max_rows_in_join = 0,
    grace_hash_join_initial_buckets = 1, enable_parallel_replicas = 0, query_plan_optimize_join_order_randomize = 0,
    join_use_nulls = 0"

# Prints the right side: `rows` rows with `keys` distinct keys, which all come in its first `keys` rows.
right()
{
    local keys=$1 rows=$2
    echo "(SELECT intHash64(number % $keys) AS k, number % $keys AS k2, toString(number % $keys) AS s, number AS v FROM numbers($rows))"
}

# Prints whether the query with that label spilled and switched in place.
events()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    $CLICKHOUSE_CLIENT --query "SELECT 'spilled ' || toString(ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'])
        || ', switched ' || toString(ProfileEvents['JoinRobinHoodSwitchesOnMemoryPressure'] > 0)
        FROM system.query_log WHERE current_database = currentDatabase() AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_$1'
        AND type = 'QueryFinish'"
}

# Runs a query at a memory limit of `percent` of its peak memory when nothing switches, and prints whether it returns the
# result of the query without a limit.
with_memory_limit()
{
    local label=$1 percent=$2 query=$3
    local settings="$SETTINGS, max_bytes_before_external_join = 0, max_memory_usage_for_user = 0"
    local expected peak result
    expected=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${label}_peak" --query "$query SETTINGS $settings,
        enable_robin_hood_hash_for_joins = 1")
    $CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
    peak=$($CLICKHOUSE_CLIENT --query "SELECT memory_usage FROM system.query_log WHERE current_database = currentDatabase()
        AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${label}_peak' AND type = 'QueryFinish'")
    result=$($CLICKHOUSE_CLIENT --query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${label}" --query "$query SETTINGS $settings,
        enable_robin_hood_hash_for_joins = 0, max_memory_usage = $((peak * percent / 100))" 2>&1 \
        | grep -oE 'MEMORY_LIMIT_EXCEEDED|^[0-9]+\s+[0-9]+')
    echo "$label: $([ "$result" = "$expected" ] && echo 'the same result' || echo "$result"), $(events "$label")"
}

echo "--- two disjuncts, so two hash tables that grow together, at a memory limit of 0.75 of the peak memory"
with_memory_limit or 75 "SELECT count(), sum(cityHash64(l.k, r.v))
    FROM (SELECT intHash64(number) AS k, number AS k2 FROM numbers(75000, 2000)) AS l
    INNER JOIN $(right 300000 300000) AS r ON l.k = r.k OR l.k2 = r.k2 + 7"

echo "--- two disjuncts, one with 10 keys, at a memory limit of 1.25 of the peak memory"
# Only the hash table of `k` grows, and it fits: the hash table of `k2` must not be counted as growing with it.
with_memory_limit or_few_keys 125 "SELECT count(), sum(cityHash64(l.k, r.v))
    FROM (SELECT intHash64(number) AS k, number % 10 + 100 AS k2 FROM numbers(75000, 2000)) AS l
    INNER JOIN (SELECT intHash64(number) AS k, number % 10 AS k2, number AS v FROM numbers(300000)) AS r
    ON l.k = r.k OR l.k2 = r.k2"
