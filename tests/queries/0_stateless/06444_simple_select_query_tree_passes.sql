-- Use `EXPLAIN PLAN` to exercise the passes selected by the `SELECT` interpreter.
-- `EXPLAIN QUERY TREE` registers the full list so it can stop at a numbered pass.
SET explain_query_plan_default = 'legacy', query_plan_enable_optimizations = 0, convert_query_to_cnf = 0;

DROP TABLE IF EXISTS t_simple_passes;
CREATE TABLE t_simple_passes (k UInt64, CONSTRAINT positive CHECK k > 0) ENGINE = Memory;
INSERT INTO t_simple_passes VALUES (1), (2), (3);

-- The final passes can wrap even a constant or a single aggregate in `SHUFFLE`.
SELECT count() FROM
    (EXPLAIN PLAN SELECT 1 SETTINGS inject_random_order_for_select_without_order_by = 1)
WHERE trimLeft(explain) LIKE 'Shuffle%';

SELECT count() FROM
    (EXPLAIN PLAN SELECT count() FROM t_simple_passes WHERE k >= 1 AND k < 3 SETTINGS inject_random_order_for_select_without_order_by = 1)
WHERE trimLeft(explain) LIKE 'Shuffle%';

-- The logical optimizer still folds contradictory comparisons to a constant.
SELECT count() FROM
    (EXPLAIN PLAN actions = 1 SELECT count() FROM t_simple_passes WHERE k = 1 AND k = 3)
WHERE trimLeft(explain) LIKE 'Filter column: 0_UInt8%';

-- With conversion to CNF, a table constraint can eliminate even a single comparison.
SELECT count() FROM
    (EXPLAIN PLAN SELECT k FROM t_simple_passes WHERE k > 0)
WHERE trimLeft(explain) LIKE 'Filter%';

SELECT count() FROM
    (EXPLAIN PLAN SELECT k FROM t_simple_passes WHERE k > 0 SETTINGS convert_query_to_cnf = 1, optimize_using_constraints = 1)
WHERE trimLeft(explain) LIKE 'Filter%';

DROP TABLE t_simple_passes;
