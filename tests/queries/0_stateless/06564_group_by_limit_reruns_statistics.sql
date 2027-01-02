-- Tags: no-parallel-replicas
-- no-parallel-replicas: the top-K heap needs `LimitStep` directly above `AggregatingStep` in a single-stage plan.

-- The boundary of the top-K heap of `GROUP BY ... LIMIT` filters the read, so the aggregation sees only some of the groups.
-- The next runs must not take their number for the number of groups in the table, drop the heap and read the whole table.

-- The largest keys first would make every boundary useless.
SET force_primary_key_reverse_order = 0;

-- Settings the CI randomizes or sets in the profile that would disable the heap or its filter.
SET serialize_query_plan = 0;
SET enable_parallel_replicas = 0;
SET max_rows_to_group_by = 0;
SET query_plan_max_limit_for_top_k_optimization = 1000;
SET enable_group_by_top_k_optimization = 1;
SET enable_group_by_top_k_dynamic_filtering = 1;
SET use_top_k_dynamic_filtering = 1;
SET use_skip_indexes_on_data_read = 1;
SET optimize_aggregation_in_order = 0;
SET optimize_trivial_group_by_limit_query = 0;
SET collect_hash_table_stats_during_aggregation = 1;
-- An aggregation that spills does not record its sizes.
SET max_bytes_before_external_group_by = 0;
SET max_bytes_ratio_before_external_group_by = 0;
SET max_threads = 1;
-- Blocks of few groups: the heap rejects nothing itself.
SET max_block_size = 1000;
SET log_queries = 1;

DROP TABLE IF EXISTS t_group_by_limit_reruns;
DROP TABLE IF EXISTS t_group_by_limit_reruns_ties;
CREATE TABLE t_group_by_limit_reruns (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_group_by_limit_reruns SELECT intDiv(number, 1000) FROM numbers(600000);
OPTIMIZE TABLE t_group_by_limit_reruns FINAL;

SELECT k, count() FROM t_group_by_limit_reruns GROUP BY k LIMIT 10 FORMAT Null;
SELECT k, count() FROM t_group_by_limit_reruns GROUP BY k LIMIT 10 FORMAT Null;
SELECT k, count() FROM t_group_by_limit_reruns GROUP BY k LIMIT 100 FORMAT Null;

-- The smallest first key has more than 10 groups, so the heap rejects nothing. The adaptive aggregator freezes its table and
-- then finds that the staged keys repeat. The second run must start without the freeze and still have the heap in its plan.
CREATE TABLE t_group_by_limit_reruns_ties (k1 UInt64, k2 UInt64, v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO t_group_by_limit_reruns_ties SELECT 0, if(number < 10000, number % 10, number % 100), number FROM numbers(600000);
OPTIMIZE TABLE t_group_by_limit_reruns_ties FINAL;

SELECT k1, k2, count(), sum(v) FROM t_group_by_limit_reruns_ties GROUP BY k1, k2 ORDER BY k1 LIMIT 10 FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 10, adaptive_aggregator_disable_thaw = 0;
SELECT k1, k2, count(), sum(v) FROM t_group_by_limit_reruns_ties GROUP BY k1, k2 ORDER BY k1 LIMIT 10 FORMAT Null
SETTINGS enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 10, adaptive_aggregator_disable_thaw = 0;

SET max_block_size = DEFAULT;
SYSTEM FLUSH LOGS query_log;

SELECT extract(query, 'LIMIT \\d+') AS limit, count(), countIf(read_rows < 300000)
FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
    AND query LIKE 'SELECT k, count() FROM t_group_by_limit_reruns%'
GROUP BY limit ORDER BY limit;

SELECT groupArray((freezes, heaps_frozen))
FROM
(
    SELECT ProfileEvents['AdaptiveAggregationLocalFreezes'] AS freezes, ProfileEvents['AggregationTopKHeapsFrozen'] AS heaps_frozen
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()
        AND query LIKE 'SELECT k1, k2, count(), sum(v) FROM t_group_by_limit_reruns_ties%'
    ORDER BY event_time_microseconds
);

DROP TABLE t_group_by_limit_reruns;
DROP TABLE t_group_by_limit_reruns_ties;
