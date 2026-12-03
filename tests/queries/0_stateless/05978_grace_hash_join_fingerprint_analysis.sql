SET enable_parallel_replicas = 0, serialize_query_plan = 0;
SET join_algorithm = 'grace_hash', grace_hash_join_initial_buckets = 2, grace_hash_join_max_buckets = 2;
SET max_bytes_before_external_join = 67108864, max_bytes_ratio_before_external_join = 0, legacy_join_size_limits_trigger_spilling = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0;
SET query_plan_convert_join_to_in = 0, enable_join_runtime_filters = 0, enable_join_fixed_hash_table_conversion = 0;
SET max_threads = 1, max_block_size = 65536, preferred_block_size_bytes = 0, use_query_cache = 0;

DROP TABLE IF EXISTS fp_grace_analysis_probe;
DROP TABLE IF EXISTS fp_grace_analysis_build;
CREATE TABLE fp_grace_analysis_probe (k UInt64) ENGINE = Memory;
CREATE TABLE fp_grace_analysis_build (k UInt64, v UInt64) ENGINE = Memory;
INSERT INTO fp_grace_analysis_probe SELECT intHash64(if(number = 262143, 4, 2 * number + 1)) FROM numbers(262144);
INSERT INTO fp_grace_analysis_build SELECT intHash64(2 * number), number + 1 FROM numbers(2048);

-- The initial in-memory bucket and the replayed disk bucket each prepare one index.
-- Verify their combined counts on the join node after both have been consumed.
SET experimental_join_fingerprint_mode = 2;
SELECT countIf(explain LIKE '%Hash table:%' AND position(explain, 'fingerprints forced') > 0
               AND countSubstrings(explain, 'indexed buckets ') = 2
               AND extract(explain, 'indexed buckets ([0-9]+)') = '2'
               AND extract(explain, 'active indexed buckets ([0-9]+)') = '2')
FROM (EXPLAIN ANALYZE SELECT count(), sum(b.v) FROM fp_grace_analysis_probe AS p ALL INNER JOIN fp_grace_analysis_build AS b USING (k));

SET experimental_join_fingerprint_mode = 4;
WITH (SELECT lower(value) IN ('aarch64', 'arm64') FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR') AS arm
SELECT countIf(explain LIKE '%Hash table:%' AND if(arm,
    position(explain, 'fingerprints selected') > 0 AND countSubstrings(explain, 'indexed buckets ') = 2
        AND extract(explain, 'indexed buckets ([0-9]+)') = '2' AND extract(explain, 'active indexed buckets ([0-9]+)') = '2',
    position(explain, 'fingerprints no native performance calibration') > 0 AND position(explain, 'indexed buckets ') = 0))
FROM (EXPLAIN ANALYZE SELECT count(), sum(b.v) FROM fp_grace_analysis_probe AS p ALL INNER JOIN fp_grace_analysis_build AS b USING (k));

DROP TABLE fp_grace_analysis_probe;
DROP TABLE fp_grace_analysis_build;
