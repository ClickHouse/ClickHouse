-- The subquery returns two columns named `a` with different values. Each of them must keep its value.
-- The analyzer gives the second one a different name; lazy materialization must not mix them up when the names are equal.

DROP TABLE IF EXISTS t_lazy_repeated_name;
CREATE TABLE t_lazy_repeated_name (a UInt32, b UInt32, c String) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_lazy_repeated_name SELECT number, number % 5, toString(number) FROM numbers(200);

SET prefer_column_name_to_alias = 1;
SET query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;

SELECT * FROM (SELECT a, b AS a, c FROM t_lazy_repeated_name) WHERE c = '7' ORDER BY 1, 2 LIMIT 5
SETTINGS query_plan_enable_optimizations = 0, query_plan_optimize_lazy_materialization = 0;

SELECT * FROM (SELECT a, b AS a, c FROM t_lazy_repeated_name) WHERE c = '7' ORDER BY 1, 2 LIMIT 5
SETTINGS query_plan_enable_optimizations = 0;

SELECT * FROM (SELECT a, b AS a, c FROM t_lazy_repeated_name) WHERE c = '7' ORDER BY 1, 2 LIMIT 5
SETTINGS query_plan_merge_expressions = 0, query_plan_remove_unused_columns = 0;

DROP TABLE t_lazy_repeated_name;
