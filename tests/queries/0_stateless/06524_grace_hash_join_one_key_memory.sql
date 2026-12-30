-- All right rows have one key, so no split can divide the bucket. They take 400 MB, and the memory limit is lower.
-- A round frees the blocks that only repeat the key, so it must not wait for a million rows.
SELECT count(), sum(r.v) FROM (SELECT repeat('x', 4000) AS k) AS l ANY LEFT JOIN
(
    SELECT repeat('x', 4000) AS k, 1 AS v FROM numbers(100000)
) AS r ON l.k = r.k
SETTINGS join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 1, max_threads = 1, max_block_size = 5000,
    min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0, query_plan_join_swap_table = 'false',
    enable_join_runtime_filters = 0, max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = 40000000,
    max_memory_usage = 200000000;
