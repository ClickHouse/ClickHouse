-- a filter above an inner any join must not convert an outer join below it

SET explain_query_plan_default = 'legacy';
SET query_plan_optimize_join_order_randomize = 0;
SET query_plan_join_swap_table = 0;
SET query_plan_optimize_join_order_limit = 0;
SET enable_parallel_replicas = 0;
SET query_plan_convert_outer_join_to_inner_join = 1;
SET query_plan_convert_outer_join_to_inner_join_transitively = 1;

CREATE TABLE a (k Int32, x Int32) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t1 (k Int32, id Int32) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t2 (id Int32, v Nullable(Int32)) ENGINE = MergeTree ORDER BY id;

SELECT '-- outer join on the right side';
SELECT trim(explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT a.k, b.v FROM a
    INNER ANY JOIN (SELECT t1.k AS k, t2.v AS v FROM t1 LEFT JOIN t2 ON t1.id = t2.id) AS b ON a.k = b.k
    WHERE a.x + b.v > 0
) WHERE trim(explain) IN ('Type: INNER', 'Type: LEFT');

SELECT '-- outer join on the left side';
SELECT trim(explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT a.k, b.v FROM (SELECT t1.k AS k, t2.v AS v FROM t1 LEFT JOIN t2 ON t1.id = t2.id) AS b
    INNER ANY JOIN a ON a.k = b.k
    WHERE a.x + b.v > 0
) WHERE trim(explain) IN ('Type: INNER', 'Type: LEFT');

SELECT '-- the key of the any join still converts';
SELECT trim(explain) FROM (
    EXPLAIN PLAN actions = 1
    SELECT count() FROM t1 LEFT JOIN t2 ON t1.id = t2.id INNER ANY JOIN a ON t2.v = a.x
) WHERE trim(explain) IN ('Type: INNER', 'Type: LEFT');
