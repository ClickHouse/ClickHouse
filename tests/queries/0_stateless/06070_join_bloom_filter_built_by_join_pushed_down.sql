-- A `hash` join takes over the Bloom filter only when the filter checks the rows the join probes.
-- A filter pushed below another join or an aggregation stays in the build streams.

SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
-- Pin (randomized in CI):
-- A 1 KiB stream filter no longer fits the keys, so the join takes it over.
SET join_runtime_bloom_filter_bytes = 524288;
SET join_runtime_filter_exact_values_limit = 10000;
SET join_runtime_filter_size_from_hash_table_stats = 0;
-- Omit row estimates so each probe plan reaches the decision to leave the filter to the join.
SET query_plan_optimize_join_order_limit = 0, query_plan_optimize_join_order_randomize = 0, query_plan_join_swap_table = 0;
SET join_algorithm = 'hash', join_use_nulls = 0;
SET enable_parallel_replicas = 0;
SET max_threads = 4, max_block_size = 8192;

DROP TABLE IF EXISTS join_bloom_pushed_probe;
DROP TABLE IF EXISTS join_bloom_pushed_build;
DROP TABLE IF EXISTS join_bloom_pushed_ids;

-- 0.1% of the 2,000,000 probe rows match the 20,000 build keys. With far fewer probe rows, the filter would not pay for its build.
CREATE TABLE join_bloom_pushed_probe (id UInt64, k UInt64) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 8192;
INSERT INTO join_bloom_pushed_probe SELECT number, ((number * 7919) % 2000000) * 1013 FROM numbers(2000000);

CREATE TABLE join_bloom_pushed_build (k UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_pushed_build SELECT (1998000 + number) * 1013 FROM numbers(20000);

-- Every row that reaches the second join matches.
CREATE TABLE join_bloom_pushed_ids (id UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO join_bloom_pushed_ids SELECT id FROM join_bloom_pushed_probe WHERE k IN (SELECT k FROM join_bloom_pushed_build);

-- With one probe thread, the first decision sees one batch and declines the filter. A later decision builds it.
SELECT 'at the join input', count()
FROM join_bloom_pushed_probe AS p INNER JOIN join_bloom_pushed_build AS b ON p.k = b.k
SETTINGS max_threads = 1, log_comment = 'join_bloom_pushed_at_input';

SELECT 'through a union', count()
FROM (SELECT k FROM join_bloom_pushed_probe UNION ALL SELECT k FROM join_bloom_pushed_probe) AS u INNER JOIN join_bloom_pushed_build AS b ON u.k = b.k
SETTINGS log_comment = 'join_bloom_pushed_union';

-- One branch of the union aggregates, so the filter stays in the build streams.
SELECT 'through a union with an aggregation', count()
FROM (SELECT k FROM join_bloom_pushed_probe UNION ALL SELECT k FROM join_bloom_pushed_build GROUP BY k) AS u INNER JOIN join_bloom_pushed_build AS b ON u.k = b.k
SETTINGS log_comment = 'join_bloom_pushed_union_aggregation';

SELECT 'below another join', count()
FROM join_bloom_pushed_probe AS p INNER JOIN join_bloom_pushed_ids AS i ON p.id = i.id INNER JOIN join_bloom_pushed_build AS b ON p.k = b.k
SETTINGS log_comment = 'join_bloom_pushed_below_join';

SELECT 'below an aggregation', count()
FROM (SELECT k FROM join_bloom_pushed_probe GROUP BY k) AS a INNER JOIN join_bloom_pushed_build AS b ON a.k = b.k
SETTINGS log_comment = 'join_bloom_pushed_below_aggregation';

SELECT '-- profile events: registered, left to the join, built from the hash table, initial decline at the join input';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['RuntimeFiltersCreated'],
    ProfileEvents['RuntimeFiltersLeftToJoinBloomFilter'] > 0,
    ProfileEvents['RuntimeFilterJoinBloomFiltersBuilt'],
    if(log_comment = 'join_bloom_pushed_at_input', ProfileEvents['RuntimeFilterJoinBloomFiltersDeclinedByCost'], NULL)
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday() AND log_comment LIKE 'join_bloom_pushed%'
ORDER BY log_comment;

DROP TABLE join_bloom_pushed_probe;
DROP TABLE join_bloom_pushed_build;
DROP TABLE join_bloom_pushed_ids;
