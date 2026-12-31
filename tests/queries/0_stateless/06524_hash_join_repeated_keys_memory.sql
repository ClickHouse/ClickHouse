-- The right rows repeat their keys. A round frees the blocks that only repeat keys, so it must not wait for a million rows when
-- the join passes the spill threshold or `max_bytes_in_join`.
SET max_threads = 1, max_block_size = 5000, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, grace_hash_join_initial_buckets = 1,
    max_bytes_ratio_before_external_join = 0;

-- Past the spill threshold. The right rows take 400 MB and have one key, so no split can divide the bucket.
SELECT 'one key', count(), sum(r.v) FROM (SELECT repeat('x', 4000) AS k) AS l ANY LEFT JOIN
(
    SELECT repeat('x', 4000) AS k, 1 AS v FROM numbers(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 40000000, max_memory_usage = 0,
    log_comment = '06524_past_spill_threshold';

SYSTEM FLUSH LOGS query_log;
SELECT 'one key, memory', memory_usage < 200000000 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06524_past_spill_threshold' AND type = 'QueryFinish';

-- `max_bytes_in_join` makes the join split its buckets. The files of too many buckets take more than the memory limit.
SELECT 'size limit that spills', count(), sum(l.k) FROM (SELECT number AS k FROM numbers(10)) AS l LEFT SEMI JOIN
(
    SELECT number % 1000 AS k FROM numbers(1000000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', legacy_join_size_limits_trigger_spilling = 1, max_bytes_in_join = 100000,
    max_memory_usage = 200000000, max_bytes_before_external_join = 1000000000;
