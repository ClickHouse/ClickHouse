-- A join on several keys builds a Bloom filter for one key column, among those whose exact set overflowed. With distinct
-- counts of every such column on both sides, it takes the column with the lowest estimated share of probe rows whose value
-- is on the build side. Otherwise it takes the first such column.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
-- The 20,000 build keys exceed the capacity of the 4 KiB stream filter.
SET join_runtime_bloom_filter_bytes = 4096;
SET join_runtime_filter_size_from_hash_table_stats = 0, collect_hash_table_stats_during_joins = 0;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
SET join_algorithm = 'hash';
SET enable_parallel_replicas = 0;
SET max_threads = 4;
-- Small blocks, and granules no larger than them, let the join decide after a few probe rows, so most rows are left to filter.
SET max_block_size = 8192;
-- The test runner may add statistics to the tables. The distinct counts come from the hints below.
SET use_statistics = 0;

DROP TABLE IF EXISTS lazy_key_probe;
DROP TABLE IF EXISTS lazy_key_build;

-- Every value of `a`, `c` and `d` is on the build side, while only 1% of the values of `b` are. The 10 values of `d` fit
-- in its exact set. The probe side is large, so the rows that pass before the join publishes the filter are a small share of it.
CREATE TABLE lazy_key_probe (a UInt64, b UInt64, c UInt64, d UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO lazy_key_probe SELECT m % 20000, m, (m % 20000) * 3, m % 10 FROM (SELECT (number * 7919) % 2000000 AS m FROM numbers(2000000));

CREATE TABLE lazy_key_build (a UInt64, b UInt64, c UInt64, d UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_key_build SELECT m % 20000, m, (m % 20000) * 3, m % 10 FROM (SELECT 1980000 + number AS m FROM numbers(20000));

SELECT 'no distinct counts', count() FROM lazy_key_probe AS p INNER JOIN lazy_key_build AS b ON p.a = b.a AND p.b = b.b SETTINGS log_comment = 'lazy_key_no_counts';
SELECT 'first key keeps its exact set', count() FROM lazy_key_probe AS p INNER JOIN lazy_key_build AS b ON p.d = b.d AND p.b = b.b SETTINGS log_comment = 'lazy_key_exact_first';

SET param__internal_join_table_stat_hints = '{"lazy_key_probe": {"cardinality": 2000000, "distinct_keys": {"a": 20000, "b": 2000000, "c": 20000}}, "lazy_key_build": {"cardinality": 20000, "distinct_keys": {"a": 20000, "b": 20000, "c": 20000}}}';
SELECT 'four keys, first keeps its exact set', count() FROM lazy_key_probe AS p INNER JOIN lazy_key_build AS b ON p.d = b.d AND p.a = b.a AND p.b = b.b AND p.c = b.c SETTINGS log_comment = 'lazy_key_four_keys';

-- Without a count for `a`, the join takes `a`, although the counts of `b` alone point to `b`.
SET param__internal_join_table_stat_hints = '{"lazy_key_probe": {"cardinality": 2000000, "distinct_keys": {"b": 2000000}}, "lazy_key_build": {"cardinality": 20000, "distinct_keys": {"a": 20000, "b": 20000}}}';
SELECT 'no distinct count for a', count() FROM lazy_key_probe AS p INNER JOIN lazy_key_build AS b ON p.a = b.a AND p.b = b.b SETTINGS log_comment = 'lazy_key_partial_counts';

SELECT '-- profile events: queries, built, the filter drops most probe rows';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, count(), sum(ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']), sum(ProfileEvents['JoinProbeTableRowCount']) < 1000000
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_key_%'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE lazy_key_probe;
DROP TABLE lazy_key_build;
