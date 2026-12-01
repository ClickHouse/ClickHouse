-- Without hash table statistics from an earlier run, the JOIN runtime Bloom filter is sized from the query planner's
-- estimate of the build side rows. The set bits are not checked.

-- EXPLAIN ANALYZE rejects distributed plans.
SET enable_parallel_replicas = 0;
SET enable_join_runtime_filters = 1, join_runtime_filter_min_probe_rows = 0;
SET join_algorithm = 'hash', query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0;
-- The row estimates come from the join order optimization.
SET query_plan_optimize_join_order_limit = 10;
SET join_runtime_filter_from_fixed_hash_table = 0;
SET join_runtime_filter_exact_values_limit = 10000, join_runtime_filter_pass_ratio_threshold_for_disabling = 1;
-- No statistics from an earlier run: every run is a cold run.
SET collect_hash_table_stats_during_joins = 0;
SET join_runtime_bloom_filter_bytes = 256;
SET max_threads = 2;

DROP TABLE IF EXISTS t_probe;
DROP TABLE IF EXISTS t_build;
DROP TABLE IF EXISTS t_build_dup;

CREATE TABLE t_probe (k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_build (k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_build_dup (k UInt64) ENGINE = MergeTree ORDER BY tuple();

-- The probe side has more rows than t_build and fewer than t_build_dup, so the estimate of the wrong side gives another size.
INSERT INTO t_probe SELECT number + 45000 FROM numbers(100000);
INSERT INTO t_build SELECT number FROM numbers(50000);
-- 1000000 rows, 20000 distinct keys.
INSERT INTO t_build_dup SELECT number % 20000 FROM numbers(1000000);

SELECT 'planner estimate';
SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', set bits [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k)
WHERE explain LIKE '%Runtime filter (%';

SELECT 'sizing disabled';
SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', set bits [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k
    SETTINGS join_runtime_filter_size_from_hash_table_stats = 0)
WHERE explain LIKE '%Runtime filter (%';

-- Without the join order optimization, there is no estimate.
SELECT 'no planner estimate';
SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', set bits [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM t_probe AS p INNER JOIN t_build AS b ON p.k = b.k
    SETTINGS query_plan_optimize_join_order_limit = 0)
WHERE explain LIKE '%Runtime filter (%';

-- The rows only bound the distinct keys from above, so they never predict that the filter saturates:
-- the 1000000 rows would predict a saturated filter, the 20000 distinct keys do not fill it.
SELECT 'estimate does not predict the fill';
SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', set bits [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM t_probe AS p INNER JOIN t_build_dup AS b ON p.k = b.k
    SETTINGS join_runtime_bloom_filter_max_ratio_of_set_bits = 0.001)
WHERE explain LIKE '%Runtime filter (%';

SELECT count() FROM t_probe AS p INNER JOIN t_build_dup AS b ON p.k = b.k
SETTINGS join_runtime_bloom_filter_max_ratio_of_set_bits = 0.001, log_comment = '05979_estimate_does_not_predict_the_fill'
FORMAT Null;

SYSTEM FLUSH LOGS query_log;
SELECT ProfileEvents['RuntimeFilterBloomFilterBuildsSkipped']
FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05979_estimate_does_not_predict_the_fill' AND type = 'QueryFinish';

-- Statistics from an earlier run count the 20000 distinct keys, and are used before the estimate of 1000000 rows.
SELECT 'statistics before the estimate';
SELECT count() FROM t_probe AS p INNER JOIN t_build_dup AS b ON p.k = b.k
SETTINGS collect_hash_table_stats_during_joins = 1, join_algorithm = 'parallel_hash'
FORMAT Null;
SELECT replaceRegexpAll(replaceRegexpOne(explain, '^[│└├─ ]+', ''), ', set bits [^,)]+', '')
FROM (EXPLAIN ANALYZE SELECT count() FROM t_probe AS p INNER JOIN t_build_dup AS b ON p.k = b.k
    SETTINGS collect_hash_table_stats_during_joins = 1, join_algorithm = 'parallel_hash')
WHERE explain LIKE '%Runtime filter (%';

DROP TABLE t_probe;
DROP TABLE t_build;
DROP TABLE t_build_dup;
