-- Once the adaptive aggregation has written to disk, a thread writes the table that it holds at its finish as
-- well if that frees enough memory, so the merge has less in memory. The only thread of the query writes its
-- first table at 524288 keys, where the hash table grows from 16 MiB to 64 MiB and exceeds the
-- external-aggregation threshold. The second table takes 16 MiB, which is under the threshold but over half
-- of it, the least that a write should free. So it goes to disk only at the finish, and every group is
-- written once.

SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 1000000, adaptive_aggregator_freeze_threshold_bytes = 0;
SET max_threads = 1, max_block_size = 8192, collect_hash_table_stats_during_aggregation = 0;
SET max_bytes_before_external_group_by = 32000000, min_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- The profile events of the query are checked below.
SET enable_parallel_replicas = 0;

SELECT count(), sum(k), sum(c) FROM (SELECT number AS k, count() AS c FROM numbers(800000) GROUP BY k)
SETTINGS log_comment = '06330_at_finish';

SYSTEM FLUSH LOGS query_log;

SELECT ProfileEvents['AdaptiveAggregationTableSpills'], ProfileEvents['AdaptiveAggregationSpilledGroups']
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment = '06330_at_finish';
