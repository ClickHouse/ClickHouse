-- A cached hash join entry is replaced when the build input grows, even with the same distinct keys.
SET enable_parallel_replicas = 0; -- the join order is not optimized with parallel replicas
SET explain_query_plan_default = 'legacy';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_join_shard_by_pk_ranges = 0;
SET join_algorithm = 'hash';
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET collect_hash_table_stats_during_joins = 1, use_hash_table_stats_for_join_reordering = 1;
SET use_statistics = 1;

CREATE TABLE t_dim (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_fact (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_dim SELECT number FROM numbers(8000);
INSERT INTO t_fact SELECT number % 100, number FROM numbers(6000);

-- 6000 rows of t_fact against 8000 of t_dim: t_fact is the build side, and its entry stores 6000 rows of 100 keys.
SELECT count(), sum(v) FROM t_dim JOIN t_fact ON t_dim.k = t_fact.k;

INSERT INTO t_fact SELECT number % 100, number FROM numbers(5000);

SELECT 'grown to 11000 rows, before a run: the stored 6000 rows';
SELECT countIf(explain LIKE '%t_fact[cache~6000]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count(), sum(v) FROM t_dim JOIN t_fact ON t_dim.k = t_fact.k);

SELECT count(), sum(v) FROM t_dim JOIN t_fact ON t_dim.k = t_fact.k;

SELECT 'after a run: the 11000 rows, so t_dim is the build side';
SELECT countIf(explain LIKE '%t_fact[cache~6000]%'), countIf(explain LIKE '%⋈ t_dim[%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count(), sum(v) FROM t_dim JOIN t_fact ON t_dim.k = t_fact.k);

INSERT INTO t_fact SELECT number % 100, number FROM numbers(9000);

SELECT 'grown to 20000 rows, no run: the stored 11000 rows, below the table estimate';
SELECT countIf(explain LIKE '%t_fact[cache~11000]%')
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1 SELECT count(), sum(v) FROM t_dim JOIN t_fact ON t_dim.k = t_fact.k);

DROP TABLE t_dim;
DROP TABLE t_fact;
