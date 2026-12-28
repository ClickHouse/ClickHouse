-- The export of a plan document plans the query without the optimizations that have no form in a document. A `SETTINGS`
-- clause that turns one of them on does not change this, and does not prevent the export.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;
SET query_plan_join_swap_table = 0, query_plan_optimize_join_order_randomize = 0, join_algorithm = DEFAULT;

DROP TABLE IF EXISTS t_sales;
DROP TABLE IF EXISTS t_days;
CREATE TABLE t_sales (day UInt32, amount UInt64) ENGINE = MergeTree ORDER BY day;
CREATE TABLE t_days (d UInt32) ENGINE = MergeTree ORDER BY d;
INSERT INTO t_sales VALUES (1, 10);
INSERT INTO t_days VALUES (1);

SELECT '-- the clause of the query';
EXPLAIN plan_document = 1
SELECT day, amount FROM t_sales JOIN t_days ON day = d SETTINGS enable_join_runtime_filters = 1, query_plan_optimize_lazy_materialization = 1;

SELECT '-- the clause of a subquery';
EXPLAIN plan_document = 1
SELECT day, amount FROM (SELECT * FROM t_sales SETTINGS optimize_use_projections = 1) AS sales JOIN t_days ON day = d;

SELECT '-- another setting of a subquery';
EXPLAIN plan_document = 1
SELECT day, amount FROM (SELECT * FROM t_sales SETTINGS join_use_nulls = 1) AS sales JOIN t_days ON day = d
SETTINGS join_use_nulls = 0; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_sales;
DROP TABLE t_days;
