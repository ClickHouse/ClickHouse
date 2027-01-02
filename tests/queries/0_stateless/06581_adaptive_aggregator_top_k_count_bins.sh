#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The top-K pruning by `count` bounds the rows of a group by the rows of its bin, which the producer keeps in a
# one-byte and a two-byte counter. A bin that reads below the rows added to it drops a group of the top, and one
# that reads above them makes the merge read a bucket for nothing. The eight top keys have row counts around the
# limits of both counters. They are staged, because the first block fills the table with other keys and freezes it.
# The records of `count()` stand for several rows, those of `sum` for one row each, and those of `max` replace
# earlier records, whose rows leave the bins. The last query also prunes the key of 65400 rows, so its bin may not
# read 65534 rows, the count of the fourth key.
# The queries run in one process of their own, because their counters come from `system.events`.

# Selects the top `$2` of the aggregates `$1`, and whether the merge pruned records and read at most one unit per group.
function top()
{
    echo "TRUNCATE TABLE before;"
    echo "INSERT INTO before SELECT event, toInt64(value) FROM system.events WHERE event LIKE 'AdaptiveAggregation%';"
    echo "SELECT k, $1 FROM t GROUP BY k ORDER BY count() DESC LIMIT $2;"
    echo "SELECT 'pruned', sumIf(value, event = 'AdaptiveAggregationPrunedRecords') > 0,
        sumIf(value, event = 'AdaptiveAggregationMergeUnits') <= $2
        FROM (SELECT event, toInt64(value) AS value FROM system.events UNION ALL SELECT event, -value FROM before);"
}

$CLICKHOUSE_LOCAL -q "
    SET max_threads = 1, max_block_size = 8192, enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 128;
    SET adaptive_aggregator_disable_thaw = 1, adaptive_aggregator_combine_rows = 1, query_plan_enable_optimizations = 1;
    SET query_plan_aggregation_bucket_top_k = 1, collect_hash_table_stats_during_aggregation = 0;
    SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

    CREATE TABLE before (event String, value Int64) ENGINE = Memory;
    CREATE TABLE t (k UInt64, n UInt64) ENGINE = Memory;
    INSERT INTO t SELECT number + 1000000, number FROM numbers(8192);
    INSERT INTO t SELECT * FROM
    (
        SELECT c AS k, arrayJoin(range(c)) AS n
        FROM (SELECT arrayJoin([255, 256, 257, 65400, 65534, 65535, 65536, 65791])::UInt64 AS c)
        UNION ALL SELECT 100 + number % 20, number FROM numbers(4000)
        UNION ALL SELECT 2000000 + number, number FROM numbers(50000)
    )
    ORDER BY cityHash64(k, n);

    $(top 'count()' 8)
    $(top 'count(), sum(n) = k * (k - 1) / 2' 8)
    $(top 'count(), max(n)' 8)
    $(top 'count(), max(n)' 4)
"
