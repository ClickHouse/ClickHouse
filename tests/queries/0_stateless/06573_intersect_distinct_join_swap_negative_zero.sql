-- `-0.` and `0.` match in `INTERSECT DISTINCT`, and the result has the value of the first query,
-- also when the join that executes it swaps its inputs.

SET rewrite_intersect_except_distinct_to_join = 1, query_plan_join_swap_table = 'true';
SET query_plan_optimize_join_order_limit = 10, query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_first;
DROP TABLE IF EXISTS t_second;
CREATE TABLE t_first (k String, x Float64) ENGINE = Memory;
CREATE TABLE t_second (k String, x Float64) ENGINE = Memory;
INSERT INTO t_first VALUES ('a', -0.), ('b', 0.), ('c', 1.), ('d', 2.);
INSERT INTO t_second VALUES ('a', 0.), ('b', -0.), ('c', 1.), ('e', 3.);

SELECT 'The first query is on the build side';
SELECT max(explain LIKE '%Input (right): __set_operation_0_%') FROM (EXPLAIN actions = 1 SELECT k, x FROM t_first INTERSECT DISTINCT SELECT k, x FROM t_second);

SELECT 'The sign of zero';
SELECT k, x, 1 / x FROM (SELECT k, x FROM t_first INTERSECT DISTINCT SELECT k, x FROM t_second) ORDER BY k;

SELECT 'Parallel hash table';
SELECT k, x, 1 / x FROM (SELECT k, x FROM t_first INTERSECT DISTINCT SELECT k, x FROM t_second) ORDER BY k SETTINGS hash_join_layout = 'parallel';

SELECT 'A filter that reads the sign';
SELECT k, x, 1 / x FROM (SELECT k, x FROM t_first INTERSECT DISTINCT SELECT k, x FROM t_second) WHERE 1 / x < 0 SETTINGS query_plan_filter_push_down = 1;
SELECT k, x, 1 / x FROM (SELECT k, x FROM t_first INTERSECT DISTINCT SELECT k, x FROM t_second) WHERE 1 / x < 0 SETTINGS query_plan_filter_push_down = 0;

SELECT 'Types that contain a float';
SELECT * FROM
(
    SELECT toFloat32(x), toNullable(x), [x], (x, k), map(k, x), x::Variant(Float64, String) FROM t_first WHERE k = 'a'
    INTERSECT DISTINCT
    SELECT toFloat32(x), toNullable(x), [x], (x, k), map(k, x), x::Variant(Float64, String) FROM t_second WHERE k = 'a'
);

SELECT 'Duplicates';
SELECT count(), sum(x) FROM (SELECT toFloat64(number % 10) AS x FROM numbers(1000) INTERSECT DISTINCT SELECT toFloat64(number % 5) FROM numbers(1000));

DROP TABLE t_first;
DROP TABLE t_second;
