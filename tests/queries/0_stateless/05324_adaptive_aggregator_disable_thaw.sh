#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each of two streams repeats 10,000 keys 40 times. Both producers stage enough repeated keys to
# thaw, but the whole input is too small to activate shared counting, which could absorb the repeats.
# Compare each result with ordinary aggregation and check that the tables stage records in both
# modes but thaw only when `adaptive_aggregator_disable_thaw` is off.
#
# Each check has its own `clickhouse-local` process so its `system.events` counters are isolated.
# Only the last check remembers the thaw verdict across runs. At least half the frozen tables must
# thaw to record it, so two `UNION ALL` streams give both producers the same work regardless of
# scheduling. The second run starts thawed. The third disables thawing, so it freezes anyway and
# leaves the verdict intact for the fourth run.

INPUT="SELECT number FROM numbers(0, 400000) UNION ALL SELECT number FROM numbers(400000, 400000)"
QUERY="SELECT toUInt64(number % 10000) AS k, count() AS c FROM ($INPUT) GROUP BY k"
SETTINGS="SET max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_block_size = 4096;
SET adaptive_aggregator_freeze_threshold = 128, enable_adaptive_aggregator = 1;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0, optimize_injective_functions_in_group_by = 0;"

function check()
{
    local label=$1 disable_thaw=$2 query=$3
    $CLICKHOUSE_LOCAL --query "
    $SETTINGS
    SET collect_hash_table_stats_during_aggregation = 0, adaptive_aggregator_disable_thaw = $disable_thaw;

    SELECT '$label', $disable_thaw,
        (SELECT sum(cityHash64(*)) FROM ($query)) = (SELECT sum(cityHash64(*)) FROM ($query SETTINGS enable_adaptive_aggregator = 0));
    SELECT (SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'AdaptiveAggregationThaws') > 0,
        (SELECT coalesce(sum(value), 0) FROM system.events WHERE event = 'AdaptiveAggregationStagedRecords') > 0;
    " | paste -sd '\t'
}

for disable_thaw in 0 1
do
    check 'Count' $disable_thaw "$QUERY"
    check 'Sum' $disable_thaw "SELECT toUInt64(number % 10000) AS k, sum(number) AS s FROM ($INPUT) GROUP BY k"
    check 'String key and state' $disable_thaw \
        "SELECT toString(number % 10000) AS k, min(toString(number)) AS s FROM ($INPUT) GROUP BY k"
done

COUNTERS="SELECT groupArray(value) FROM (SELECT event, coalesce(sum(value), 0) AS value FROM system.events
    WHERE event IN ('AdaptiveAggregationLocalFreezes', 'AdaptiveAggregationThaws') GROUP BY event ORDER BY event)"
$CLICKHOUSE_LOCAL --query "
$SETTINGS
SET collect_hash_table_stats_during_aggregation = 1;

$QUERY FORMAT Null;
CREATE TEMPORARY TABLE after_first ENGINE = Memory AS $COUNTERS;
$QUERY FORMAT Null;
CREATE TEMPORARY TABLE after_second ENGINE = Memory AS $COUNTERS;
$QUERY SETTINGS adaptive_aggregator_disable_thaw = 1 FORMAT Null;
CREATE TEMPORARY TABLE after_third ENGINE = Memory AS $COUNTERS;
$QUERY FORMAT Null;
CREATE TEMPORARY TABLE after_fourth ENGINE = Memory AS $COUNTERS;

-- Each array is [local freezes, thaws].
SELECT 'Remembered verdict',
    (SELECT * FROM after_first)[1] > 0 AND (SELECT * FROM after_first)[2] > 0,
    (SELECT * FROM after_second) = (SELECT * FROM after_first),
    (SELECT * FROM after_third)[1] > (SELECT * FROM after_second)[1] AND (SELECT * FROM after_third)[2] = (SELECT * FROM after_second)[2],
    (SELECT * FROM after_fourth) = (SELECT * FROM after_third);
"
