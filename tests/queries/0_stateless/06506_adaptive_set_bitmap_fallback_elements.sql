-- The streams estimate 4,608 keys, enough for a bitmap. The bitmap counts only 4,400 keys spaced 64.1
-- values apart, so the build moves them to a hash table. The primary index needs all the keys from the
-- bitmap to find every matching row.

SET enable_adaptive_set = 1, max_threads = 4, max_threads_min_free_memory_per_thread = 0, max_block_size = 65536;
SET max_bytes_before_external_set = 0, max_bytes_ratio_before_external_set = 0;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS numbers_by_key;
CREATE TABLE numbers_by_key (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64;
INSERT INTO numbers_by_key SELECT number FROM numbers(300000);

SELECT count() FROM numbers_by_key WHERE k IN (SELECT intDiv(number % 4400 * 641, 10) FROM numbers_mt(400000))
SETTINGS force_primary_key = 1, use_index_for_in_with_subqueries = 1, enable_add_distinct_to_in_subqueries = 0;

DROP TABLE numbers_by_key;
