SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'hash', hash_join_layout = 'serial';
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET max_threads = 2, max_threads_min_free_memory_per_thread = 0, max_streams_to_max_threads_ratio = 1;
SET optimize_read_in_order = 1, max_block_size = 65536, use_query_cache = 0, explain_query_plan_default = 'legacy';
SET max_rows_to_read = 20000000, read_overflow_mode = 'throw';

DROP TABLE IF EXISTS fp_explain_pk_probe;
DROP TABLE IF EXISTS fp_explain_pk_build;
CREATE TABLE fp_explain_pk_probe (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
CREATE TABLE fp_explain_pk_build (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1024;
INSERT INTO fp_explain_pk_probe SELECT number * 2 + 1 FROM numbers(1600000);
INSERT INTO fp_explain_pk_build SELECT number * 20, number FROM numbers(160000);

SET query_plan_join_shard_by_pk_ranges = 1, experimental_join_fingerprint_mode = 2;
-- Each of the two primary-key ranges has its own serial hash table.
SELECT
    position(explain, 'fingerprints forced') > 0 AND countSubstrings(explain, 'indexed buckets ') = 2,
    extract(explain, 'indexed buckets ([0-9]+)'),
    extract(explain, 'active indexed buckets ([0-9]+)')
FROM (EXPLAIN ANALYZE SELECT count(), sum(b.v) FROM fp_explain_pk_probe AS p ALL INNER JOIN fp_explain_pk_build AS b USING (k))
WHERE explain LIKE '%Hash table:%';

SET experimental_join_fingerprint_mode = 0;
SELECT position(explain, 'fingerprints') = 0 AND position(explain, 'indexed buckets') = 0
FROM (EXPLAIN ANALYZE SELECT count(), sum(b.v) FROM fp_explain_pk_probe AS p ALL INNER JOIN fp_explain_pk_build AS b USING (k))
WHERE explain LIKE '%Hash table:%';

DROP TABLE fp_explain_pk_probe;
DROP TABLE fp_explain_pk_build;
