-- optimize_arithmetic_operations_in_aggregate_functions moves an operation out of `min` and `max`, so a projection with
-- `min(x)` can answer `min(x + 1)`. If this could change the result over no rows, the projection also needs `count()`, or
-- the operation is not moved.

SET optimize_arithmetic_operations_in_aggregate_functions = 1, optimize_use_projections = 1;
-- Without a local plan, parallel replicas do not use projections.
SET parallel_replicas_local_plan = 1, parallel_replicas_support_projection = 1;
-- With 1, `min` becomes `minOrNull`, which the optimization does not rewrite.
SET aggregate_functions_null_for_empty = 0;
-- With 1, the key of the totals row is NULL.
SET group_by_use_nulls = 0;

DROP TABLE IF EXISTS t_min_max;
DROP TABLE IF EXISTS t_min_max_count;
CREATE TABLE t_min_max (d UInt8, x Int32, PROJECTION p (SELECT d, min(x), max(x) GROUP BY d))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 100;
CREATE TABLE t_min_max_count (d UInt8, x Int32, PROJECTION p (SELECT d, min(x), max(x), count() GROUP BY d))
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 100;
INSERT INTO t_min_max SELECT number % 10, number FROM numbers(10000);
INSERT INTO t_min_max_count SELECT number % 10, number FROM numbers(10000);

SET force_optimize_projection = 1;

SELECT 'without GROUP BY';
SELECT min(x + 1) FROM t_min_max WHERE d = 3; -- { serverError PROJECTION_NOT_USED }
SELECT min(x + 1) FROM t_min_max_count WHERE d = 3;
SELECT min(x) + 1 FROM t_min_max WHERE d = 3;
SELECT min(x + 0), max(x - 0), min(0 - x), min(x * 3) FROM t_min_max WHERE d = 3;

SELECT 'GROUP BY';
SELECT d, min(x + 1) FROM t_min_max WHERE d < 2 GROUP BY d ORDER BY d;

SELECT 'WITH TOTALS';
SELECT d, min(x + 1) FROM t_min_max WHERE d < 2 GROUP BY d WITH TOTALS ORDER BY d; -- { serverError PROJECTION_NOT_USED }
SELECT d, min(x + 1) FROM t_min_max_count WHERE d < 2 GROUP BY d WITH TOTALS ORDER BY d; -- { serverError PROJECTION_NOT_USED }
SELECT d, min(x) + 1 FROM t_min_max WHERE d < 2 GROUP BY d WITH TOTALS ORDER BY d;
SELECT d, min(x + 0), max(x - 0), min(0 - x), min(x * 3) FROM t_min_max WHERE d < 2 GROUP BY d WITH TOTALS ORDER BY d;

DROP TABLE t_min_max;
DROP TABLE t_min_max_count;
