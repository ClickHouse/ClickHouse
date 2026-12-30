-- The right rows take 400 MB and repeat their keys. A round frees the blocks that only repeat keys, so it must not wait for a
-- million rows when the join passes the spill threshold or could take the memory that the query has left.
SET max_threads = 1, max_block_size = 5000, min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0,
    query_plan_join_swap_table = 'false', enable_join_runtime_filters = 0, grace_hash_join_initial_buckets = 1,
    max_bytes_ratio_before_external_join = 0;

-- Past the spill threshold. All rows have one key, so no split can divide the bucket.
SELECT count(), sum(r.v) FROM (SELECT repeat('x', 4000) AS k) AS l ANY LEFT JOIN
(
    SELECT repeat('x', 4000) AS k, 1 AS v FROM numbers(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 40000000, max_memory_usage = 0,
    log_comment = '06524_past_spill_threshold';

SYSTEM FLUSH LOGS query_log;
SELECT memory_usage < 200000000 FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '06524_past_spill_threshold' AND type = 'QueryFinish';

-- The spill threshold is above the memory limit or absent.
SET max_memory_usage = 200000000;

SELECT count(), sum(r.v) FROM (SELECT repeat('x', 4000) AS k) AS l ANY LEFT JOIN
(
    SELECT repeat('x', 4000) AS k, 1 AS v FROM numbers(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', max_bytes_before_external_join = 1000000000;

SELECT count(), sum(r.v) FROM (SELECT repeat('x', 4000) AS k) AS l ANY LEFT JOIN
(
    SELECT repeat('x', 4000) AS k, 1 AS v FROM numbers(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_bytes_before_external_join = 1000000000;

-- Wide values and several build streams.
SELECT count(), sum(length(r.v)) FROM (SELECT 0 AS k) AS l ANY LEFT JOIN
(
    SELECT number % 10 AS k, repeat('x', 4000) AS v FROM numbers_mt(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', max_bytes_before_external_join = 1000000000,
    max_threads = 4, max_block_size = 500;

SELECT count(), sum(length(r.v)) FROM (SELECT 0 AS k) AS l ANY LEFT JOIN
(
    SELECT number % 10 AS k, repeat('x', 4000) AS v FROM numbers_mt(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'parallel_hash', hash_join_layout = 'parallel', max_bytes_before_external_join = 0,
    max_threads = 4, max_block_size = 500;

-- The rows with distinct keys take 120 MB, so memory runs low after few repeated keys.
SELECT count(), sum(length(r.v)) FROM (SELECT 0 AS k) AS l ANY LEFT JOIN
(
    SELECT number % 30000 AS k, repeat('x', 4000) AS v FROM numbers(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'hash', hash_join_layout = 'serial', max_bytes_before_external_join = 1000000000, max_block_size = 1000;
