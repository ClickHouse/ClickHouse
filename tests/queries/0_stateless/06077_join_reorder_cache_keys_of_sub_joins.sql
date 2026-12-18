-- Join reordering builds new join steps, and the planner gives the build side of each the key under which
-- the hash join stores its size. The next planning looks a table up under its key in the join order as written, so a build
-- table whose size was stored shows `[cache~N]` in `EXPLAIN` once the table has grown past that size.
-- The three tables are joined in a chain. The reordering joins `b` with `c` first, `c` as the build side, and builds the
-- join of `a` with that join on top: neither join is in the written order. `c` is on the right in the written order of the
-- first query, and on the left in the second.
SET enable_parallel_replicas = 0; -- the join order is not optimized with parallel replicas
SET explain_query_plan_default = 'legacy';
SET query_plan_optimize_join_order_limit = 10;
SET query_plan_optimize_join_order_algorithm = 'dpsub,greedy';
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 'auto';
SET query_plan_join_shard_by_pk_ranges = 0;
SET enable_join_runtime_filters = 0;
SET join_algorithm = 'hash';
SET max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0;
SET collect_hash_table_stats_during_joins = 1, use_hash_table_stats_for_join_reordering = 1;
SET use_statistics = 1;

-- `b` has 5000 rows and 100 values of `b`: joined with the 100 rows of `c` it has 5000 rows, with the 20000 rows of `a` 20000.
CREATE TABLE t_a1 (k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_b1 (k UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_c1 (b UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_a1 SELECT number % 5000 FROM numbers(20000);
INSERT INTO t_b1 SELECT number, number % 100 FROM numbers(5000);
INSERT INTO t_c1 SELECT number FROM numbers(100);

SELECT 'plan', countIf(explain LIKE '%t_b1[%] ⋈ t_c1[%') > 0, countIf(explain LIKE '%t_a1[%] ⋈ (t_b1[%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_a1 JOIN t_b1 ON t_a1.k = t_b1.k JOIN t_c1 ON t_b1.b = t_c1.b);

SELECT count() FROM t_a1 JOIN t_b1 ON t_a1.k = t_b1.k JOIN t_c1 ON t_b1.b = t_c1.b;

INSERT INTO t_c1 SELECT number + 100 FROM numbers(100);

SELECT 'c on the right as written', countIf(explain LIKE '%t_c1[cache~100]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_a1 JOIN t_b1 ON t_a1.k = t_b1.k JOIN t_c1 ON t_b1.b = t_c1.b);

CREATE TABLE t_a2 (k UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_b2 (k UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE t_c2 (b UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_a2 SELECT number % 5000 FROM numbers(20000);
INSERT INTO t_b2 SELECT number, number % 100 FROM numbers(5000);
INSERT INTO t_c2 SELECT number FROM numbers(100);

SELECT 'plan', countIf(explain LIKE '%t_b2[%] ⋈ t_c2[%') > 0, countIf(explain LIKE '%t_a2[%] ⋈ (t_b2[%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_c2 JOIN t_b2 ON t_b2.b = t_c2.b JOIN t_a2 ON t_a2.k = t_b2.k);

SELECT count() FROM t_c2 JOIN t_b2 ON t_b2.b = t_c2.b JOIN t_a2 ON t_a2.k = t_b2.k;

INSERT INTO t_c2 SELECT number + 100 FROM numbers(100);

SELECT 'c on the left as written', countIf(explain LIKE '%t_c2[cache~100]%') > 0
FROM (EXPLAIN PLAN actions = 1, compact = 1, pretty = 1
    SELECT count() FROM t_c2 JOIN t_b2 ON t_b2.b = t_c2.b JOIN t_a2 ON t_a2.k = t_b2.k);

DROP TABLE t_a1;
DROP TABLE t_b1;
DROP TABLE t_c1;
DROP TABLE t_a2;
DROP TABLE t_b2;
DROP TABLE t_c2;
