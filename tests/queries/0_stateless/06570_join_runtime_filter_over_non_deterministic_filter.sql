-- The runtime filter of a join reaches the read of the probe table through a filter that must not be evaluated on other rows.

DROP TABLE IF EXISTS t_probe_rand;
DROP TABLE IF EXISTS t_build_rand;

CREATE TABLE t_probe_rand (k UInt64, w UInt64, v String) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 128, auto_statistics_types = '';
INSERT INTO t_probe_rand SELECT number, number, 'v' FROM numbers(10000);
CREATE TABLE t_build_rand (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO t_build_rand SELECT 5000 + number FROM numbers(10);

SET enable_analyzer = 1, enable_parallel_replicas = 0;
SET query_plan_merge_filters = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET enable_join_runtime_filters = 1, enable_join_runtime_filters_index_analysis = 1, join_runtime_filter_min_probe_rows = 0, enable_join_seal_gated_reading = 1;
SET query_plan_join_swap_table = 'false', query_plan_optimize_join_order_randomize = 0, query_plan_join_shard_by_pk_ranges = 0, join_algorithm = 'hash';

-- A condition is moved to PREWHERE only if the read has another column to save, hence `v`.
SELECT 'PREWHERE: key column, with a filter pushed through the join, not a key column';
SELECT count() > 0 FROM (EXPLAIN actions = 1
    SELECT any(v) FROM (SELECT k, v FROM t_probe_rand WHERE rand() % 2 < 5) AS p JOIN t_build_rand AS b ON p.k = b.k)
WHERE explain LIKE '%Runtime filters: RF%';
SELECT count() > 0 FROM (EXPLAIN actions = 1
    SELECT any(v) FROM (SELECT k, w, v FROM t_probe_rand WHERE rand() % 2 < 5) AS p JOIN t_build_rand AS b ON p.k = b.k WHERE p.w > 5)
WHERE explain LIKE '%Runtime filters: RF%';
SELECT count() > 0 FROM (EXPLAIN actions = 1
    SELECT any(v) FROM (SELECT w, v FROM t_probe_rand WHERE rand() % 2 < 5) AS p JOIN t_build_rand AS b ON p.w = b.k)
WHERE explain LIKE '%Runtime filters: RF%';

SELECT 'Index analysis: the key is found through two filters that are kept apart';
SELECT count() > 0 FROM (EXPLAIN PIPELINE
    SELECT count() FROM (SELECT k FROM (SELECT k, w FROM t_probe_rand WHERE w > 5) WHERE rand() % 2 < 5) AS p JOIN t_build_rand AS b ON p.k = b.k)
WHERE explain LIKE '%SealGatedRead%';

SELECT 'A stateful function still sees every row';
SELECT count() FROM (SELECT k FROM t_probe_rand WHERE rowNumberInAllBlocks() < 1000) AS p JOIN t_build_rand AS b ON p.k = b.k SETTINGS max_threads = 1;

SELECT 'Results';
SELECT count(), sum(p.k) FROM (SELECT k FROM t_probe_rand WHERE rand() % 2 < 5) AS p JOIN t_build_rand AS b ON p.k = b.k;
SELECT count(), sum(p.k) FROM (SELECT k, w FROM t_probe_rand WHERE rand() % 2 < 5) AS p JOIN t_build_rand AS b ON p.k = b.k WHERE p.w > 5;
SELECT count(), sum(p.k) FROM (SELECT k FROM (SELECT k, w FROM t_probe_rand WHERE w > 5) WHERE rand() % 2 < 5) AS p JOIN t_build_rand AS b ON p.k = b.k;

DROP TABLE t_probe_rand;
DROP TABLE t_build_rand;
