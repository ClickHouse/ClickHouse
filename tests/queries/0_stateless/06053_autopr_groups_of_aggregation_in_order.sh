#!/usr/bin/env bash
# The cost model of automatic parallel replicas estimates the groups every replica sends from the rows the aggregation
# consumed and the groups it made. An aggregation in order must count both right: with one stream, where a chunk is
# consumed in pieces when a block of the output fills, and with several streams, whose results are merged afterwards.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CLICKHOUSE_CLIENT_TRACE=${CLICKHOUSE_CLIENT/"--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}"/"--send_logs_level=trace"}

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS t_groups_in_order_unique;
DROP TABLE IF EXISTS t_groups_in_order_spread;

-- Every row is a group.
CREATE TABLE t_groups_in_order_unique (g UInt64, v UInt64) ENGINE = MergeTree ORDER BY g
SETTINGS index_granularity = 1024, index_granularity_bytes = '10M';
INSERT INTO t_groups_in_order_unique SELECT number, cityHash64(number, 1) FROM numbers(100000);
OPTIMIZE TABLE t_groups_in_order_unique FINAL;

-- 8 rows in a group, spread over the rows of one value of p.
CREATE TABLE t_groups_in_order_spread (p UInt8, key UInt64, g UInt64, v UInt64) ENGINE = MergeTree ORDER BY (p, key)
SETTINGS index_granularity = 1024, index_granularity_bytes = '10M';
INSERT INTO t_groups_in_order_spread SELECT number % 2, number, cityHash64(cityHash64(number) % 62500), cityHash64(number, 1) FROM numbers(1000000);
OPTIMIZE TABLE t_groups_in_order_spread FINAL;
"

settings="
SET enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 1, parallel_replicas_local_plan = 1,
    parallel_replicas_index_analysis_only_on_coordinator = 1, parallel_replicas_for_non_replicated_merge_tree = 1,
    max_parallel_replicas = 3, cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost';
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;
SET automatic_parallel_replicas_min_bytes_per_replica = 1, automatic_parallel_replicas_ignore_thresholds = 0;
SET merge_tree_min_read_task_size = 8;
SET merge_tree_min_rows_for_concurrent_read = 8192, merge_tree_min_bytes_for_concurrent_read = 0;
SET merge_tree_min_rows_for_concurrent_read_for_remote_filesystem = 8192, merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem = 0;
SET optimize_aggregation_in_order = 1;
"

# The first run collects statistics, the second one decides from them and logs what the aggregation was taken to do.
function groups_and_rows()
{
    $CLICKHOUSE_CLIENT -q "$settings SET $1; $2 FORMAT Null"
    $CLICKHOUSE_CLIENT_TRACE -q "$settings SET $1; $2 FORMAT Null" 2>&1 \
        | sed -nE 's/.*AutoParallelReplicas.*The aggregation makes ([0-9]+) groups of ([0-9]+) rows.*/\1 groups of \2 rows/p'
}

# One stream, and a block of the output fills after a few groups.
groups_and_rows "max_threads = 1, aggregation_in_order_max_block_bytes = 10000" "SELECT g, sum(v) FROM t_groups_in_order_unique GROUP BY g"

# Several streams, aggregated in order of p only.
groups_and_rows "max_threads = 4" "SELECT p, g, sum(v) FROM t_groups_in_order_spread GROUP BY p, g"

$CLICKHOUSE_CLIENT -q "
DROP TABLE t_groups_in_order_unique;
DROP TABLE t_groups_in_order_spread;
"
