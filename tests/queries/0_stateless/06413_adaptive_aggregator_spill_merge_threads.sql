-- A single input stream can feed several adaptive merge workers. The external merge limit applies when
-- the table or its staged records go to disk. A merge entirely in memory can use all four query threads.

SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 1024,
    enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold_bytes = 0,
    collect_hash_table_stats_during_aggregation = 0, optimize_aggregation_in_order = 0,
    group_by_two_level_threshold = 100000, group_by_two_level_threshold_bytes = 0,
    min_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    enable_parallel_replicas = 0, log_processors_profiles = 1;

SELECT number, count() FROM numbers(8192) GROUP BY number
SETTINGS adaptive_aggregator_freeze_threshold = 100000, max_bytes_before_external_group_by = 1,
    aggregation_memory_efficient_merge_threads = 1, log_comment = '06413 table'
FORMAT Null;

SELECT number, count() FROM numbers(8192) GROUP BY number
SETTINGS adaptive_aggregator_freeze_threshold = 256, max_bytes_before_external_group_by = 1,
    aggregation_memory_efficient_merge_threads = 2, log_comment = '06413 staged'
FORMAT Null;

SELECT number, count() FROM numbers(8192) GROUP BY number
SETTINGS adaptive_aggregator_freeze_threshold = 256, max_bytes_before_external_group_by = 0,
    aggregation_memory_efficient_merge_threads = 1, log_comment = '06413 memory'
FORMAT Null;

SYSTEM FLUSH LOGS query_log, processors_profile_log;

SELECT log_comment, spilled_tables, spilled_records, count() AS merge_workers
FROM system.processors_profile_log AS processors
INNER JOIN
(
    SELECT query_id, log_comment,
        ProfileEvents['AdaptiveAggregationTableSpills'] > 0 AS spilled_tables,
        ProfileEvents['AdaptiveAggregationSpilledRecords'] > 0 AS spilled_records
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday()
        AND type = 'QueryFinish' AND log_comment LIKE '06413 %'
) AS queries USING (query_id)
WHERE processors.event_date >= yesterday() AND processors.name = 'AdaptiveBucketMergingSource'
    AND processors.event_time >= (SELECT min(query_start_time) FROM system.query_log WHERE event_date >= yesterday() AND current_database = currentDatabase())
GROUP BY log_comment, spilled_tables, spilled_records
ORDER BY log_comment;
