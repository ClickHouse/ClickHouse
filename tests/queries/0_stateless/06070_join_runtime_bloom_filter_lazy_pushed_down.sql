-- A join defers its runtime Bloom filter only when the filter checks the rows that the join probes.
-- A filter pushed below another join or an aggregation stays in the build streams.

SET enable_analyzer = 1;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_runtime_filter_exact_values_limit = 10000;
SET join_runtime_filter_size_from_hash_table_stats = 0;
-- Keep the joins in the written order and without row estimates. An estimate of the 20,000 build rows would keep the filter in the build streams.
SET query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 0;
SET join_algorithm = 'hash', join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4, max_block_size = 8192;

DROP TABLE IF EXISTS lazy_pushed_probe;
DROP TABLE IF EXISTS lazy_pushed_build;
DROP TABLE IF EXISTS lazy_pushed_ids;

-- 0.1% of the 2,000,000 probe rows match the 20,000 build keys. With fewer probe rows, the filter would not pay for its build.
CREATE TABLE lazy_pushed_probe (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO lazy_pushed_probe SELECT number, ((number * 7919) % 2000000) * 1013 FROM numbers(2000000);

CREATE TABLE lazy_pushed_build (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_pushed_build SELECT (1998000 + number) * 1013 FROM numbers(20000);

-- The ids of the matching probe rows: every row that reaches the second join matches.
CREATE TABLE lazy_pushed_ids (id UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO lazy_pushed_ids SELECT number FROM numbers(2000000) WHERE (number * 7919) % 2000000 >= 1998000;

SELECT 'at the join input', count()
FROM lazy_pushed_probe AS p INNER JOIN lazy_pushed_build AS b ON p.k = b.k
SETTINGS log_comment = 'lazy_pushed_at_input';

SELECT 'through a union', count()
FROM (SELECT k FROM lazy_pushed_probe UNION ALL SELECT k FROM lazy_pushed_probe) AS u INNER JOIN lazy_pushed_build AS b ON u.k = b.k
SETTINGS log_comment = 'lazy_pushed_union';

SELECT 'below another join', count()
FROM lazy_pushed_probe AS p INNER JOIN lazy_pushed_ids AS i ON p.id = i.id INNER JOIN lazy_pushed_build AS b ON p.k = b.k
SETTINGS log_comment = 'lazy_pushed_below_join';

SELECT 'below an aggregation', count()
FROM (SELECT k FROM lazy_pushed_probe GROUP BY k) AS a INNER JOIN lazy_pushed_build AS b ON a.k = b.k
SETTINGS log_comment = 'lazy_pushed_below_aggregation';

SELECT '-- profile events: deferred, built from the hash table';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['RuntimeFilterBloomFiltersDeferredToHashTable'] > 0, ProfileEvents['RuntimeFilterHashTableBloomFiltersBuilt']
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'lazy_pushed%'
ORDER BY log_comment;

DROP TABLE lazy_pushed_probe;
DROP TABLE lazy_pushed_build;
DROP TABLE lazy_pushed_ids;
