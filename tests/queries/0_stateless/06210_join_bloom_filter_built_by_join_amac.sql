-- The join decides whether to build the runtime Bloom filter from the probe rows that the AMAC lookup reports.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7;
SET join_runtime_filter_exact_values_limit = 1000;
SET join_runtime_filter_size_from_hash_table_stats = 0;
SET join_runtime_bloom_filter_bytes = 4096;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_algorithm = 'hash', enable_amac_in_hash_join = 'on';
SET enable_parallel_replicas = 0;
SET max_threads = 4, max_block_size = 8192;

DROP TABLE IF EXISTS join_bloom_amac_probe;
DROP TABLE IF EXISTS join_bloom_amac_build;

-- Every probe row matches, so `auto` declines the filter and `forced` builds it.
CREATE TABLE join_bloom_amac_probe (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_amac_probe SELECT (198000 + (number * 7919) % 20000) * 1013 FROM numbers(200000);

-- 20,000 keys overflow the exact set and the 4 KiB stream filter, so the stream leaves the filter to the join.
-- Multiplying by 1013 keeps them sparse: the join builds no filter for a direct-addressed hash table.
CREATE TABLE join_bloom_amac_build (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_amac_build SELECT (198000 + number) * 1013, number FROM numbers(20000);

SELECT 'INNER auto', count(), sum(b.v) FROM join_bloom_amac_probe AS p INNER JOIN join_bloom_amac_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_built_by_join = 'auto', log_comment = 'join_bloom_amac_inner_auto';
SELECT 'INNER forced', count(), sum(b.v) FROM join_bloom_amac_probe AS p INNER JOIN join_bloom_amac_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_built_by_join = 'forced', log_comment = 'join_bloom_amac_inner_forced';
SELECT 'RIGHT forced', count(), sum(b.v) FROM join_bloom_amac_probe AS p RIGHT JOIN join_bloom_amac_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_built_by_join = 'forced', log_comment = 'join_bloom_amac_right_forced';
SELECT 'LEFT SEMI forced', count(), sum(p.k) FROM join_bloom_amac_probe AS p LEFT SEMI JOIN join_bloom_amac_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_built_by_join = 'forced', log_comment = 'join_bloom_amac_left_semi_forced';
SELECT 'RIGHT ANTI forced', count(), sum(b.v) FROM join_bloom_amac_probe AS p RIGHT ANTI JOIN join_bloom_amac_build AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_built_by_join = 'forced', log_comment = 'join_bloom_amac_right_anti_forced';

SELECT '-- profile events: AMAC used, left to the join, built, declined';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['JoinProbeAmacRows'] > 0, ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0,
    ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt'], ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByCost'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_amac_%'
ORDER BY log_comment;

DROP TABLE join_bloom_amac_probe;
DROP TABLE join_bloom_amac_build;
