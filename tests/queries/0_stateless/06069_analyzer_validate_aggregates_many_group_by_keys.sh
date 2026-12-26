#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each expression of the result is looked up among the 10000 GROUP BY keys. Comparing it with each key made the analysis
# of the second query more than 100 times slower than of the first one; now GROUP BY ALL adds about as much as the rest.
# EXPLAIN QUERY TREE analyzes the query without planning it. CPU time does not grow while the query waits for other tests,
# and the 1 s floor is for the builds where both queries take milliseconds.

COLS=$(seq 1 10000 | sed 's/.*/c& UInt8/' | paste -sd, -)
ORDER_BY_QUERY_ID="${CLICKHOUSE_DATABASE}_order_by_all_$(random_str 10)"
GROUP_BY_QUERY_ID="${CLICKHOUSE_DATABASE}_group_by_all_$(random_str 10)"

echo "CREATE TABLE wide ($COLS) ENGINE = Memory" | $CLICKHOUSE_CLIENT

$CLICKHOUSE_CLIENT --log_queries 1 --query_id "$ORDER_BY_QUERY_ID" \
    -q "EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT * FROM wide ORDER BY ALL" > /dev/null
$CLICKHOUSE_CLIENT --log_queries 1 --query_id "$GROUP_BY_QUERY_ID" \
    -q "EXPLAIN QUERY TREE dump_tree = 0, dump_ast = 1 SELECT * FROM wide GROUP BY ALL ORDER BY ALL" > /dev/null

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT count(),
        sumIf(ProfileEvents['UserTimeMicroseconds'], query_id = '$GROUP_BY_QUERY_ID')
            < greatest(20 * sumIf(ProfileEvents['UserTimeMicroseconds'], query_id = '$ORDER_BY_QUERY_ID'), 1000000)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND query_id IN ('$ORDER_BY_QUERY_ID', '$GROUP_BY_QUERY_ID')"

$CLICKHOUSE_CLIENT -q "DROP TABLE wide"
