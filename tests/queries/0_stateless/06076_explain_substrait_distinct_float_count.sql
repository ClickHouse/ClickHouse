-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_distinct_float_count;
CREATE TABLE t_substrait_distinct_float_count (k Int64, f Float64, a Array(Float64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_distinct_float_count VALUES (1, 0, [0]), (2, -0., [-0.]);

SELECT uniqExact(f), uniqExact(a) FROM t_substrait_distinct_float_count;

SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT uniqExact(k) FROM t_substrait_distinct_float_count);

EXPLAIN SUBSTRAIT SELECT uniqExact(f) FROM t_substrait_distinct_float_count; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT uniqExact(a) FROM t_substrait_distinct_float_count; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_substrait_distinct_float_count;
