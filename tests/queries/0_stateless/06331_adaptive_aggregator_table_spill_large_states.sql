-- A one-byte threshold forces a table spill after each block. Even the smallest group has 4096 distinct
-- values per full block, so its serialized `uniqExact` state exceeds 16 KiB. The `NULL` group holds 11/16 of
-- the rows, so its partition has enough work to deserialize large states in parallel.

SET enable_adaptive_aggregator = 1, adaptive_aggregator_freeze_threshold = 1000000, adaptive_aggregator_freeze_threshold_bytes = 0;
SET max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 32768, collect_hash_table_stats_during_aggregation = 0;
SET group_by_two_level_threshold = 1000000, group_by_two_level_threshold_bytes = 1000000000;
SET max_bytes_before_external_group_by = 1, min_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

-- The profile events of the queries are checked below.
SET enable_parallel_replicas = 0;

SELECT multiIf(number % 16 < 11, NULL, number % 16 < 14, 0, 1)::Nullable(UInt64) AS k, count(), uniqExact(number), arraySum(groupArray(number)) = sum(number)
FROM numbers_mt(262144) GROUP BY k ORDER BY k
SETTINGS log_comment = '06331 all groups';

-- The merge uses the stored counts to select the top groups before merging their `uniqExact` states.
SELECT multiIf(number % 16 < 11, NULL, number % 16 < 14, 0, 1)::Nullable(UInt64) AS k, uniqExact(number), count() AS c
FROM numbers_mt(262144) GROUP BY k ORDER BY c DESC LIMIT 2
SETTINGS log_comment = '06331 top';

SYSTEM FLUSH LOGS query_log;

SELECT log_comment, ProfileEvents['AdaptiveAggregationSpilledGroups'] >= 12
FROM system.query_log
WHERE current_database = currentDatabase() AND event_date >= yesterday() AND type = 'QueryFinish' AND log_comment LIKE '06331 %'
ORDER BY log_comment;
