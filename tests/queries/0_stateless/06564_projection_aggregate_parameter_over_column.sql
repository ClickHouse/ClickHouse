-- https://github.com/ClickHouse/ClickHouse/issues/148233
-- A parameter of an aggregate function in a projection cannot read a column, also when it folds to a constant.

DROP TABLE IF EXISTS t;

CREATE TABLE t (a String, q UInt64, PROJECTION p (SELECT a, quantiles(0.5, isNull(a))(q) GROUP BY a)) ENGINE = MergeTree ORDER BY a; -- { serverError BAD_ARGUMENTS }

CREATE TABLE t (a String, q UInt64, al String ALIAS concat(a, 'x'), PROJECTION p (SELECT a, quantiles(0.5, 1 - 0.1)(q) GROUP BY a)) ENGINE = MergeTree ORDER BY a;
INSERT INTO t SELECT toString(number % 2), number FROM numbers(1000);

SELECT a, quantiles(0.5, 1 - 0.1)(q) FROM t GROUP BY a ORDER BY a
SETTINGS optimize_use_projections = 1, force_optimize_projection_name = 'p', parallel_replicas_local_plan = 1;

ALTER TABLE t ADD PROJECTION p2 (SELECT a, quantiles(0.5, * APPLY isNull)(q) GROUP BY a); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t ADD PROJECTION p2 (SELECT a, quantiles(0.5, isNull(al))(q) GROUP BY a); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t ADD PROJECTION p2 (SELECT a, 1 + quantile(isNull(q) + 0.1)(q) GROUP BY a); -- { serverError BAD_ARGUMENTS }

DROP TABLE t;
