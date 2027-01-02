#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

cleanup()
{
    $CLICKHOUSE_CLIENT -nq "DROP TABLE IF EXISTS t_06071_dim SYNC"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -nq "
    CREATE TABLE t_06071_dim (k UInt64) ENGINE = Memory;
    INSERT INTO t_06071_dim VALUES (0);
"

# A limit above an otherwise unknown source is estimated at its limit, so the inputs of the union add up to more
# than `UInt64` holds. The estimate must not wrap around to a small number, which would make the optimizer build
# the million-row union instead of the one-row table.
query="
    SELECT count()
    FROM
    (
        SELECT number AS k FROM numbers(1000000) LIMIT 18446744073709551615
        UNION ALL
        SELECT toUInt64(0) AS k
    ) AS u
    INNER JOIN t_06071_dim AS d ON u.k = d.k
    SETTINGS enable_join_runtime_filters = 0,
        collect_hash_table_stats_during_joins = 0,
        use_hash_table_stats_for_join_reordering = 0,
        query_plan_optimize_join_order_algorithm = 'greedy',
        query_plan_optimize_join_order_limit = 10,
        query_plan_optimize_join_order_randomize = 0,
        query_plan_join_swap_table = 'auto',
        join_algorithm = 'hash'
"

query_id="06071_join_union_all_statistics_overflow_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query_id="$query_id" -nq "$query" > /dev/null

$CLICKHOUSE_CLIENT -nq "SYSTEM FLUSH LOGS query_log"
build_probe_rows=$($CLICKHOUSE_CLIENT -nq "
    SELECT ProfileEvents['JoinBuildTableRowCount'], ProfileEvents['JoinProbeTableRowCount']
    FROM system.query_log
    WHERE query_id = '$query_id' AND type = 'QueryFinish'
        AND current_database = currentDatabase()
    ORDER BY event_time_microseconds DESC
    LIMIT 1
")
if [[ "$build_probe_rows" != $'1\t1000001' ]]; then
    echo "JOIN did not use the one-row table as build side: $build_probe_rows"
    exit 1
fi
echo "overflowing UNION ALL estimate keeps the small table as build side OK"
