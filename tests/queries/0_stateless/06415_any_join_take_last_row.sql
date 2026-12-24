SET max_threads = 1;
SET query_plan_join_swap_table = 'auto';
SET any_join_distinct_right_table_keys = 0;
SET join_algorithm = 'hash';
SET query_plan_convert_any_join_to_semi_or_anti_join = 1;

CREATE TABLE t1 (a Int32) ENGINE = Memory;
CREATE TABLE t2 (a Int32, b Int32) ENGINE = Memory;
INSERT INTO t1 VALUES (1), (2);
INSERT INTO t2 VALUES (1, 10), (1, 20), (2, 30);

-- The filter must see the same last match with and without the rewrite.
SELECT t1.a, t2.b FROM t1 ANY LEFT JOIN t2 ON t1.a = t2.a WHERE t2.b = 20
SETTINGS join_any_take_last_row = 1;
SELECT t1.a, t2.b FROM t1 ANY LEFT JOIN t2 ON t1.a = t2.a WHERE t2.b = 20
SETTINGS join_any_take_last_row = 1, query_plan_convert_any_join_to_semi_or_anti_join = 0;
SELECT t1.a, t2.b FROM t1 ANY LEFT JOIN t2 ON t1.a = t2.a WHERE t2.b = 10
SETTINGS join_any_take_last_row = 0;

DROP TABLE t1;
DROP TABLE t2;
