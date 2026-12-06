#!/usr/bin/env bash
# The cost model of automatic parallel replicas estimates the groups every replica sends from the number of blocks of
# the read a group has rows in. An aggregation in order reads every part with its own stream, so a group whose rows are
# next to each other in one part has one block, whatever the number of parts. Only when the read merges the parts
# before the aggregation a group can have a block in every part.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CLICKHOUSE_CLIENT_TRACE=${CLICKHOUSE_CLIENT/"--send_logs_level=${CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL}"/"--send_logs_level=trace"}

# 4 parts, 2 rows in a group, next to each other. No group has rows in two parts.
$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS t_groups_in_order_parts;
CREATE TABLE t_groups_in_order_parts (g UInt64, v UInt64) ENGINE = MergeTree ORDER BY g
SETTINGS index_granularity = 1024, index_granularity_bytes = '10M';
SYSTEM STOP MERGES t_groups_in_order_parts;
INSERT INTO t_groups_in_order_parts SELECT intDiv(number, 2), cityHash64(number, 1) FROM numbers(200000);
INSERT INTO t_groups_in_order_parts SELECT intDiv(number, 2) + 100000, cityHash64(number, 1) FROM numbers(200000);
INSERT INTO t_groups_in_order_parts SELECT intDiv(number, 2) + 200000, cityHash64(number, 1) FROM numbers(200000);
INSERT INTO t_groups_in_order_parts SELECT intDiv(number, 2) + 300000, cityHash64(number, 1) FROM numbers(200000);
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
SET optimize_aggregation_in_order = 1, max_threads = 4, read_in_order_use_virtual_row_per_block = 0;
"

# The first run collects statistics, the second one decides from them and logs what the aggregation was taken to do.
function blocks_with_group()
{
    $CLICKHOUSE_CLIENT -q "$settings SET $1; $2 FORMAT Null"
    $CLICKHOUSE_CLIENT_TRACE -q "$settings SET $1; $2 FORMAT Null" 2>&1 \
        | sed -nE 's/.*AutoParallelReplicas.*The aggregation makes ([0-9]+) groups of ([0-9]+) rows, a group has rows in ([0-9.]+) blocks.*/\1 \2 \3/p' \
        | awk '{ printf "%d groups of %d rows, %.1f blocks\n", $1, $2, $3 }'
}

# A stream for every part.
blocks_with_group "read_in_order_two_level_merge_threshold = 100" "SELECT g, sum(v) FROM t_groups_in_order_parts GROUP BY g"

# Every stream merges its parts. A group could have a block in each of the 4 parts, but it has only 2 rows.
blocks_with_group "read_in_order_two_level_merge_threshold = 2" "SELECT g, max(v) FROM t_groups_in_order_parts GROUP BY g"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_groups_in_order_parts"
