-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_array_equality;
CREATE TABLE t_substrait_array_equality
(
    k Int64,
    a1 Array(Int32), a2 Array(Int32),
    n1 Array(Nullable(Int32)), n2 Array(Nullable(Int32)),
    f1 Array(Float64), f2 Array(Float64),
    ff1 Array(Array(Float64)), ff2 Array(Array(Float64))
)
ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_array_equality VALUES (1, [1], [1], [NULL], [NULL], [nan], [nan], [[nan]], [[nan]]);

SELECT n1 = n2, f1 = f2, ff1 = ff2 FROM t_substrait_array_equality;

SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_array_equality WHERE a1 = a2);
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_array_equality WHERE a1 != a2);

EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_array_equality WHERE n1 = n2; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_array_equality WHERE n1 != n2; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_array_equality WHERE f1 = f2; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_array_equality WHERE ff1 = ff2; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT l.k FROM t_substrait_array_equality AS l JOIN t_substrait_array_equality AS r ON l.f1 = r.f1; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_substrait_array_equality;
