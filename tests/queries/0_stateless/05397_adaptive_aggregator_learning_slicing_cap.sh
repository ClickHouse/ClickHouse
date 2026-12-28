#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each stream sees only ten keys in its first four blocks. By then it has processed more than
# 16 times the key threshold in rows, so it checks the threshold only between blocks.
# The next two blocks have distinct new keys. The first must fit entirely in the table before it
# freezes, so only the second is staged. A longer stream of misses could trigger relearning.
#
# Keep both threads even when free memory is low, so each stream has its own table. Pin the
# thresholds the test runner randomizes and use a separate `clickhouse-local` process so the
# counters in `system.events` belong to this query alone.
query="SELECT count(), sum(c) FROM (
    SELECT if(number < 4 * 8192, number % 10, number) AS k, count() AS c
    FROM (SELECT number FROM numbers(6 * 8192) UNION ALL SELECT number FROM numbers(6 * 8192))
    GROUP BY k SETTINGS __SETTINGS__)"
off=${query//__SETTINGS__/enable_adaptive_aggregator = 0}
on=${query//__SETTINGS__/enable_adaptive_aggregator = 1}

$CLICKHOUSE_LOCAL --query "
SET max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_block_size = 8192;
SET adaptive_aggregator_freeze_threshold = 1000, adaptive_aggregator_freeze_threshold_bytes = 0;
SET group_by_two_level_threshold = 100000000, group_by_two_level_threshold_bytes = 0;
SET collect_hash_table_stats_during_aggregation = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

SELECT 'matches the baseline', (${off}) = (${on});
SELECT 'tables froze at a block boundary',
    (SELECT sum(value) FROM system.events WHERE event = 'AdaptiveAggregationStagedRecords') = 2 * 8192;
"
