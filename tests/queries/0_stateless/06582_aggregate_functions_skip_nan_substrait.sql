-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

-- Substrait cannot represent the NaN values skipped by `aggregate_functions_skip_nan`, so such a plan is not exported.

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_skip_nan_substrait;
CREATE TABLE t_skip_nan_substrait (id Int64, x Float64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_skip_nan_substrait VALUES (1, 1), (1, nan);

SELECT count() > 0 FROM (EXPLAIN SUBSTRAIT SELECT id, sum(x) FROM t_skip_nan_substrait GROUP BY id SETTINGS aggregate_functions_skip_nan = 0);
EXPLAIN SUBSTRAIT SELECT id, sum(x) FROM t_skip_nan_substrait GROUP BY id SETTINGS aggregate_functions_skip_nan = 1; -- { serverError NOT_IMPLEMENTED }
-- Integer arguments have no NaN values, so they are not affected.
SELECT count() > 0 FROM (EXPLAIN SUBSTRAIT SELECT x, sum(id) FROM t_skip_nan_substrait GROUP BY x SETTINGS aggregate_functions_skip_nan = 1);

DROP TABLE t_skip_nan_substrait;
