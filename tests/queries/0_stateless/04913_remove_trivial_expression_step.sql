-- https://github.com/ClickHouse/ClickHouse/issues/48749
-- A no-op Expression step (identity Before ORDER BY) should be removed from the plan.

SET query_plan_enable_optimizations = 1;
SET query_plan_merge_expressions = 1;

DROP TABLE IF EXISTS t_trivial_expr;
CREATE TABLE t_trivial_expr (id UInt32, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_trivial_expr VALUES (1, 'a'), (2, 'b');

SELECT * FROM t_trivial_expr ORDER BY id;

-- The identity "Before ORDER BY" Expression should be gone.
-- `compact = 0` shows every step: the compact EXPLAIN hides `Expression` steps anyway.
-- Match the step description, not a generic ORDER BY line (e.g. "Sorting for ORDER BY").
SELECT count() FROM
(
    EXPLAIN PLAN compact = 0, pretty = 0 SELECT * FROM t_trivial_expr ORDER BY id
)
WHERE explain LIKE '%Before ORDER BY%';

-- A real Expression (id + 1) must stay. Check the function in the actions dump so
-- a leftover "Project names" Expression cannot satisfy this on its own.
SELECT count() > 0 FROM
(
    EXPLAIN PLAN compact = 0, pretty = 0, actions = 1 SELECT id + 1 AS x FROM t_trivial_expr ORDER BY x
)
WHERE explain LIKE '%plus%';

-- Identity Expressions that the expression merging cannot absorb (between `Aggregating` and `Filter`,
-- and the top-level one renaming `count()` to itself) leave no `ExpressionTransform` in the pipeline.
-- Before the change, this pipeline had two of them.
SELECT count() FROM
(
    EXPLAIN PIPELINE SELECT count() FROM t_trivial_expr WHERE id > 1 SETTINGS max_threads = 1
)
WHERE explain LIKE '%ExpressionTransform%';

-- Without the identity Expression, the aggregation reads directly from the table.
-- The aggregate projection analysis and the redundant DISTINCT removal must handle this.
SELECT count() FROM t_trivial_expr;
SELECT DISTINCT count() FROM t_trivial_expr WHERE s = materialize('a');

DROP TABLE t_trivial_expr;
