-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_type_order;
CREATE TABLE t_substrait_type_order (k Int64, u UUID, v UUID, a Array(Int64), b Array(Int64)) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_type_order VALUES (1, '00000000-0000-0000-0000-000000000001', '00000000-0000-0001-0000-000000000000', [1], [2]);

-- ClickHouse compares the second half of a UUID first.
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_type_order ORDER BY u; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_type_order WHERE u < v; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_type_order WHERE u > v; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_type_order WHERE u <= v; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_type_order WHERE u >= v; -- { serverError NOT_IMPLEMENTED }

-- An array has no order in the plan.
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_type_order ORDER BY a; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_type_order WHERE a < b; -- { serverError NOT_IMPLEMENTED }

-- Equality needs no order.
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT k FROM t_substrait_type_order WHERE u = v AND a = b ORDER BY k);

DROP TABLE t_substrait_type_order;
