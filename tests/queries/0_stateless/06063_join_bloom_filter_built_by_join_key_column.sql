-- Among the keys whose exact sets overflow, the join builds the Bloom filter for the one with the lowest estimated pass ratio.
-- If any estimate is missing, it takes the first eligible key in `ON` order.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- With a limit of 1.0 the stream filter always fits, so the join never takes it over.
-- A pass-ratio threshold of 0.0 disables the stream filter after its first block.
SET join_runtime_bloom_filter_max_ratio_of_set_bits = 0.7, join_runtime_filter_pass_ratio_threshold_for_disabling = 0.7;
SET join_runtime_filter_exact_values_limit = 10000;
-- The 20,000 build keys exceed the capacity of the 4 KiB stream filter.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0, collect_hash_table_stats_during_joins = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
-- With one thread, nothing is probed while the join decides on and builds its filter.
SET max_threads = 1;
-- Small blocks and granules leave most probe rows for the filter to check.
SET max_block_size = 8192;
-- The test runner may add statistics to the tables. The distinct counts come from the hints below.
SET use_statistics = 0;

DROP TABLE IF EXISTS join_bloom_key_probe;
DROP TABLE IF EXISTS join_bloom_key_build;

-- Every probe value of `a`, `c` and `d` occurs on the build side. Only 1% of `b` values do.
-- The ten values of `d` fit in its exact set.
CREATE TABLE join_bloom_key_probe (a UInt64, b UInt64, c UInt64, d UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO join_bloom_key_probe SELECT m % 20000, m, (m % 20000) * 3, m % 10 FROM (SELECT (number * 7919) % 2000000 AS m FROM numbers(2000000));

CREATE TABLE join_bloom_key_build (a UInt64, b UInt64, c UInt64, d UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_key_build SELECT m % 20000, m, (m % 20000) * 3, m % 10 FROM (SELECT 1980000 + number AS m FROM numbers(20000));

SELECT 'first key keeps its exact set', count() FROM join_bloom_key_probe AS p INNER JOIN join_bloom_key_build AS b ON p.d = b.d AND p.b = b.b SETTINGS log_comment = 'join_bloom_key_exact_first';

SET param__internal_join_table_stat_hints = '{"join_bloom_key_probe": {"cardinality": 2000000, "distinct_keys": {"a": 20000, "b": 2000000, "c": 20000}}, "join_bloom_key_build": {"cardinality": 20000, "distinct_keys": {"a": 20000, "b": 20000, "c": 20000}}}';
SELECT 'complete distinct counts choose the most selective key', count() FROM join_bloom_key_probe AS p INNER JOIN join_bloom_key_build AS b ON p.d = b.d AND p.a = b.a AND p.b = b.b AND p.c = b.c SETTINGS log_comment = 'join_bloom_key_four_keys';

-- Without a count for `a`, the join takes `a`, although the counts of `b` alone point to `b`.
SET param__internal_join_table_stat_hints = '{"join_bloom_key_probe": {"cardinality": 2000000, "distinct_keys": {"b": 2000000}}, "join_bloom_key_build": {"cardinality": 20000, "distinct_keys": {"a": 20000, "b": 20000}}}';
SELECT 'no distinct count for a', count() FROM join_bloom_key_probe AS p INNER JOIN join_bloom_key_build AS b ON p.a = b.a AND p.b = b.b SETTINGS log_comment = 'join_bloom_key_partial_counts';

SELECT '-- profile events: queries, built, the filter drops most probe rows';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), sum(ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt']), sum(ProfileEvents['JoinProbeTableRowCount']) < 1000000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_key_%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE join_bloom_key_probe;
DROP TABLE join_bloom_key_build;
