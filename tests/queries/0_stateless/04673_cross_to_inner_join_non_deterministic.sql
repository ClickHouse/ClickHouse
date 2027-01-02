SET query_plan_merge_filter_into_join_condition = 0;

DROP TABLE IF EXISTS l;
DROP TABLE IF EXISTS r;

CREATE TABLE l (a UInt64) ENGINE = Log;
CREATE TABLE r (a UInt64) ENGINE = Log;

INSERT INTO l SELECT number % 16 FROM numbers(500);
INSERT INTO r SELECT number % 16 FROM numbers(500);

-- A comma join with `rand` must keep the equality in `WHERE`.
-- Before this fix, the rewrite moved it into the join key, where `rand` was evaluated again
-- per row of each side, so the query returned rows with `r.a` other than 3.
SELECT uniqExact(r.a) = 1 AND min(r.a) = 3 AND max(r.a) = 3 AND count() > 0
FROM l, r WHERE rand(l.a) % 16 = r.a AND rand(l.a) % 16 = 3
SETTINGS cross_to_inner_join_rewrite = 1;

-- An explicit `CROSS` join must keep the equality in `WHERE` too; it went wrong the same way.
SELECT uniqExact(r.a) = 1 AND min(r.a) = 3 AND max(r.a) = 3 AND count() > 0
FROM l CROSS JOIN r WHERE rand(l.a) % 16 = r.a AND rand(l.a) % 16 = 3
SETTINGS cross_to_inner_join_rewrite = 1;

DROP TABLE l;
DROP TABLE r;

-- A JOIN key is computed on every row of its table, so an equality that can throw
-- stays in `WHERE` behind the conditions written before it.
DROP TABLE IF EXISTS t_guard_l;
DROP TABLE IF EXISTS t_guard_r;

CREATE TABLE t_guard_l (k UInt32, x Int32, d Decimal64(0), t DateTime) ENGINE = Memory;
CREATE TABLE t_guard_r (k UInt32, y Int32, d Decimal64(0), t Date) ENGINE = Memory;

INSERT INTO t_guard_l VALUES (1, 0, 100000000000000000, 0), (1, 1, 1, 0);
INSERT INTO t_guard_r VALUES (1, 1, 100, 0);

SELECT l.x, r.y FROM t_guard_l AS l CROSS JOIN t_guard_r AS r WHERE l.x + r.y > 1 AND intDiv(1, l.x) = r.y ORDER BY ALL
SETTINGS cross_to_inner_join_rewrite = 1;

SELECT l.x, r.y FROM t_guard_l AS l, t_guard_r AS r WHERE l.x + r.y > 1 AND intDiv(1, l.x) = r.y ORDER BY ALL
SETTINGS cross_to_inner_join_rewrite = 1;

SELECT l.x, r.y FROM t_guard_l AS l, t_guard_r AS r WHERE l.x + r.y > 1 AND l.k = r.k AND intDiv(1, l.x) = r.y ORDER BY ALL
SETTINGS cross_to_inner_join_rewrite = 1;

SELECT l.x, r.y FROM t_guard_l AS l, t_guard_r AS r WHERE l.k = r.k AND l.x = 1 AND intDiv(1, l.x) = r.y ORDER BY ALL
SETTINGS cross_to_inner_join_rewrite = 1, query_plan_filter_push_down = 0, short_circuit_function_evaluation_reorder_arguments = 0;

SELECT l.x, r.y FROM t_guard_l AS l, t_guard_r AS r WHERE l.x + r.y > 1 AND l.d * 100 = r.d ORDER BY ALL
SETTINGS cross_to_inner_join_rewrite = 1, query_plan_merge_filters = 1;

SELECT position(explain, 'INNER JOIN') > 0
    AND position(explain, 'intDiv(') > position(explain, 'WHERE')
    AND position(explain, 'intDiv(') < position(explain, 'less(')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    SELECT l.x FROM t_guard_l AS l, t_guard_r AS r WHERE l.x + r.y > 1 AND l.k = r.k AND intDiv(1, l.x) = r.y AND l.x < 10
    SETTINGS cross_to_inner_join_rewrite = 1);

SELECT position(explain, 'INNER JOIN') > 0
    AND position(explain, 'intDiv(') BETWEEN 1 AND position(explain, 'WHERE')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    SELECT l.x FROM t_guard_l AS l, t_guard_r AS r WHERE intDiv(1, l.x) = r.y AND l.x + r.y > 1
    SETTINGS cross_to_inner_join_rewrite = 1);

SELECT position(explain, 'INNER JOIN') > 0
    AND position(explain, 'intDiv(') BETWEEN 1 AND position(explain, 'WHERE')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    SELECT l.x FROM t_guard_l AS l, t_guard_r AS r WHERE 1 AND intDiv(1, l.x) = r.y AND l.x + r.y > 1
    SETTINGS cross_to_inner_join_rewrite = 1);

SELECT position(explain, 'WHERE') > 0
    AND position(explain, 'multiply(') > position(explain, 'WHERE')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    SELECT l.x FROM t_guard_l AS l, t_guard_r AS r WHERE l.x + r.y > 1 AND l.d * 100 = r.d
    SETTINGS cross_to_inner_join_rewrite = 1);

SELECT position(explain, 'INNER JOIN') > 0
    AND position(explain, 'WHERE') > 0
    AND position(explain, 'equals(__table1.t, __table2.t)') > position(explain, 'WHERE')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    SELECT l.x FROM t_guard_l AS l, t_guard_r AS r WHERE l.k = r.k AND l.x + r.y > 1 AND l.t = r.t
    SETTINGS cross_to_inner_join_rewrite = 1);

SELECT l.x, r.y FROM t_guard_l AS l CROSS JOIN t_guard_r AS r WHERE l.x + r.k = 2 AND l.d * 100 >= r.d AND l.k = r.k ORDER BY ALL
SETTINGS cross_to_inner_join_rewrite = 1, query_plan_merge_filters = 1;

SELECT position(explain, 'INNER JOIN') > 0
    AND position(explain, 'WHERE') > 0
    AND position(explain, 'WHERE') < position(explain, 'equals(plus(__table1.x, __table2.k), 2)')
    AND position(explain, 'equals(plus(__table1.x, __table2.k), 2)') < position(explain, 'greaterOrEquals(multiply(__table1.d, 100), __table2.d)')
FROM (EXPLAIN SYNTAX run_query_tree_passes = 1
    SELECT l.x FROM t_guard_l AS l, t_guard_r AS r WHERE l.x + r.k = 2 AND l.d * 100 >= r.d AND l.k = r.k
    SETTINGS cross_to_inner_join_rewrite = 1);

DROP TABLE t_guard_l;
DROP TABLE t_guard_r;
