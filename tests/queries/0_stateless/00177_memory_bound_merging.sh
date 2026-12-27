#!/usr/bin/env bash
# Tags: stateful, no-object-storage

# shellcheck disable=SC2154

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Plan-based parallel replicas does not use the memory-bound merging of aggregation results yet: https://github.com/ClickHouse/ClickHouse/issues/136065
CLICKHOUSE_CLIENT="$CLICKHOUSE_CLIENT --explain_query_plan_default=legacy --parallel_replicas_plan_based 0"
check_replicas_read_in_order() {
    # NOTE: lack of "current_database = '$CLICKHOUSE_DATABASE'" filter is made on purpose
    # Secondary parallel-replica queries push their query_log/text_log rows asynchronously
    # after the initiator has already returned, so retry until they become visible.
    local result="0"
    for _ in $(seq 1 60); do
        result=$($CLICKHOUSE_CLIENT -q "
            SYSTEM FLUSH LOGS query_log, text_log;

            SELECT COUNT() > 0
            FROM system.text_log
            WHERE query_id IN (SELECT query_id FROM system.query_log WHERE query_id != '$1' AND initial_query_id = '$1' AND event_date >= yesterday() AND event_time >= now() - 600)
                AND event_date >= yesterday() AND event_time >= now() - 600 AND message ILIKE '%Reading%ranges in order%'
            SETTINGS max_rows_to_read=0")
        [ "$result" = "1" ] && break
        sleep 0.5
    done
    echo "$result"
}

# replicas should use reading in order following initiator's decision to execute aggregation in order.
# at some point we had a bug in this logic (see https://github.com/ClickHouse/ClickHouse/pull/45892#issue-1566140414)
test1() {
    query_id="query_id_memory_bound_merging_$RANDOM$RANDOM"
    $CLICKHOUSE_CLIENT --query_id="$query_id" -q "
        SELECT URL, EventDate, max(URL)
        FROM remote(test_cluster_one_shard_three_replicas_localhost, test.hits)
        WHERE CounterID = 1704509 AND UserID = 4322253409885123546
        GROUP BY CounterID, URL, EventDate
        ORDER BY URL, EventDate
        LIMIT 5 OFFSET 10
        SETTINGS optimize_aggregation_in_order = 1, enable_memory_bound_merging_of_aggregation_results = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0,
            parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3, optimize_read_in_order = 1, optimize_group_by_constant_keys = 1, max_rows_to_read = 0"
    check_replicas_read_in_order $query_id
}

# replicas should use reading in order following initiator's decision to execute aggregation in order.
# at some point we had a bug in this logic (see https://github.com/ClickHouse/ClickHouse/pull/45892#issue-1566140414)
test2() {
    query_id="query_id_memory_bound_merging_$RANDOM$RANDOM"
    $CLICKHOUSE_CLIENT --query_id="$query_id" -q "
        SELECT URL, EventDate, max(URL)
        FROM remote(test_cluster_one_shard_three_replicas_localhost, test.hits)
        WHERE CounterID = 1704509 AND UserID = 4322253409885123546
        GROUP BY URL, EventDate
        ORDER BY URL, EventDate
        LIMIT 5 OFFSET 10
        SETTINGS optimize_aggregation_in_order = 1, enable_memory_bound_merging_of_aggregation_results = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0,
            parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3, optimize_read_in_order = 1, max_rows_to_read = 0"
    check_replicas_read_in_order $query_id
}

test3() {
    $CLICKHOUSE_CLIENT -q "
        SET cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
        SET max_threads = 16, read_in_order_two_level_merge_threshold = 1000, distributed_aggregation_memory_efficient = 1;

        SELECT replaceRegexpOne(explain, '^ *(\w+).*', '\\1')
        FROM (
            EXPLAIN PIPELINE
            SELECT URL, EventDate, max(URL)
            FROM test.hits
            WHERE CounterID = 1704509 AND UserID = 4322253409885123546
            GROUP BY URL, EventDate
            SETTINGS optimize_aggregation_in_order = 1, enable_memory_bound_merging_of_aggregation_results = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0,
                parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3, parallel_replicas_local_plan=1, optimize_read_in_order = 1
        )
        WHERE explain LIKE '%Aggr%Transform%' OR explain LIKE '%InOrder%'"
}

test4() {
    expected=$($CLICKHOUSE_CLIENT -q "
        SELECT URL, EventDate, count()
        FROM test.hits
        WHERE CounterID = 1704509 AND UserID = 4322253409885123546
        GROUP BY URL, EventDate
        ORDER BY URL, EventDate")

    actual=$($CLICKHOUSE_CLIENT -q "
        SELECT URL, EventDate, count()
        FROM remote(test_cluster_one_shard_three_replicas_localhost, test.hits)
        WHERE CounterID = 1704509 AND UserID = 4322253409885123546
        GROUP BY URL, EventDate
        ORDER BY URL, EventDate
        SETTINGS max_threads = 16, optimize_aggregation_in_order = 1, enable_memory_bound_merging_of_aggregation_results = 1, enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0,
            parallel_replicas_for_non_replicated_merge_tree = 1, max_parallel_replicas = 3, parallel_replicas_local_plan = 1, optimize_read_in_order = 1, max_rows_to_read = 0")

    if [ "$expected" = "$actual" ]; then
        echo OK
    else
        diff <(echo "$expected") <(echo "$actual") | head -20
    fi
}

test1
test2
test3
test4
