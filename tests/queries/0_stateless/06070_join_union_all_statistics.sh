#!/usr/bin/env bash
# Tags: no-random-settings

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

TABLES=(t_06070_customer t_06070_left t_06070_right)

cleanup()
{
    local table
    for table in "${TABLES[@]}"; do
        $CLICKHOUSE_CLIENT -nq "DROP TABLE IF EXISTS $table SYNC"
    done
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -nq "
    CREATE TABLE t_06070_customer (id UInt64, nation String)
    ENGINE = MergeTree ORDER BY id;

    CREATE TABLE t_06070_left (customer UInt64, revenue UInt64)
    ENGINE = MergeTree ORDER BY customer;

    CREATE TABLE t_06070_right (customer UInt64, revenue UInt64)
    ENGINE = MergeTree ORDER BY customer;

    INSERT INTO t_06070_customer VALUES (1, 'CHINA');
    INSERT INTO t_06070_left VALUES (1, 10), (1, 20), (2, 30), (2, 40);
    INSERT INTO t_06070_right VALUES (1, 50), (2, 60);
"

# Parallel replicas are not what this test is about, and they change what it reads: the join step of their plan
# carries no input labels, so the union is shown as `R<n>` instead of its alias, and every replica runs the join
# over its own share of the two `MergeTree` tables, so the build and probe row counts of the query need not be
# `1` and `6`. The query therefore runs without them.
query="
    SELECT nation, sum(revenue)
    FROM t_06070_customer
    JOIN
    (
        SELECT customer, revenue FROM t_06070_left
        UNION ALL
        SELECT customer, revenue FROM t_06070_right
    ) AS union_input ON t_06070_customer.id = union_input.customer
    WHERE nation = 'CHINA'
    GROUP BY nation
    SETTINGS enable_parallel_replicas = 0,
        collect_hash_table_stats_during_joins = 1,
        use_hash_table_stats_for_join_reordering = 1
"

# The union is the only relation with six rows, so its estimate is matched without its label.
cold_plan=$($CLICKHOUSE_CLIENT -nq "EXPLAIN PLAN $query")
if ! grep -Eq '[A-Za-z0-9_]+\[(no_stats~)?6\]' <<< "$cold_plan"; then
    echo "UNION ALL inputs were not summed"
    echo "$cold_plan"
    exit 1
fi
if grep -Eq '[A-Za-z0-9_]+\[cache~6\]' <<< "$cold_plan"; then
    echo "Cold UNION ALL unexpectedly used runtime cache statistics"
    echo "$cold_plan"
    exit 1
fi
echo "cold UNION ALL statistics OK"

query_id="06070_join_union_all_statistics_optimized_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -nq "$query" > /dev/null
$CLICKHOUSE_CLIENT --query_id="$query_id" -nq "$query" > /dev/null

hot_plan=$($CLICKHOUSE_CLIENT -nq "EXPLAIN PLAN $query")
if ! grep -Eq '[A-Za-z0-9_]+\[((no_stats|cache)~)?6\]' <<< "$hot_plan"; then
    echo "Hot UNION ALL changed the expected row estimate"
    echo "$hot_plan"
    exit 1
fi
echo "hot UNION ALL statistics OK"

# Without Union statistics, the unknown right side stays as the build table.
# With the summed estimate, the optimizer builds the one-row customer table instead.
$CLICKHOUSE_CLIENT -nq "SYSTEM FLUSH LOGS query_log"
build_probe_rows=$($CLICKHOUSE_CLIENT -nq "
    SELECT ProfileEvents['JoinBuildTableRowCount'], ProfileEvents['JoinProbeTableRowCount']
    FROM system.query_log
    WHERE query_id = '$query_id' AND type = 'QueryFinish'
        AND current_database = currentDatabase()
    ORDER BY event_time_microseconds DESC
    LIMIT 1
")
if [[ "$build_probe_rows" != $'1\t6' ]]; then
    echo "JOIN did not use the small table as build side: $build_probe_rows"
    echo "$hot_plan"
    exit 1
fi
echo "optimized JOIN build/probe rows OK"
