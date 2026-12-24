-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_date_range;
CREATE TABLE t_substrait_date_range (k Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_date_range VALUES (1);

EXPLAIN SUBSTRAIT SELECT toDate32('0001-01-01') AS d FROM t_substrait_date_range; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT toDate32('0999-12-31') AS d FROM t_substrait_date_range; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT toDate32('9999-12-31') + 1 AS d FROM t_substrait_date_range; -- { serverError NOT_IMPLEMENTED }

SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT toDate32('1000-01-01') AS d FROM t_substrait_date_range);
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT toDate32('9999-12-31') AS d FROM t_substrait_date_range);

DROP TABLE t_substrait_date_range;
