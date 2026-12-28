SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0;
SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 16, adaptive_aggregator_disable_thaw = 1;
SET max_threads = 1, max_block_size = 4096, enable_parallel_replicas = 0;
SET collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- After the table freezes, key '0' hits once per eight positions but accounts for 128 of every
-- 142 rows. The other seven positions miss. The sample needs 65536 rows to decide whether to
-- stop probing, and the hit rate must count each lookup once, regardless of how many rows it covers.
SELECT count(), sum(c), max(c)
FROM
(
    SELECT k, count() AS c
    FROM (SELECT toString(if(number % 8 = 0, 0, number)) AS k, number FROM numbers(4608))
    ARRAY JOIN range(if(number % 8 = 0, 128, 2)) AS r
    GROUP BY k
)
SETTINGS log_comment = '06503_probe_counts';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['AdaptiveAggregationProbeBypasses'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish'
    AND is_initial_query AND log_comment = '06503_probe_counts';
