-- `INTERSECT DISTINCT` must return the column types of the first query.
-- The planner casts the second query to these types if `IDataType::equals` says that the types are different,
-- or if they differ only in the time zone of a `DateTime` outside a `Variant`. But `equals` ignores other differences
-- too: a time zone inside a `Variant`, and the parameters of an aggregate function.
-- In these cases, the second query keeps its own type.
-- When the join swaps its inputs, it returns the columns of the second query, so the result gets the wrong type,
-- for example the time zone of the second query.
-- So in these cases, the join keeps the first query on the left side, even with `query_plan_join_swap_table = 'true'`.
-- The `EXPLAIN` checks of `__set_operation_0_` return 1 when the first query is the left side of the join,
-- and those of `__set_operation_1_` when the second query is.

SET rewrite_intersect_except_distinct_to_join = 1, query_plan_optimize_join_order_limit = 10, query_plan_join_swap_table = 'true';
SET query_plan_optimize_join_order_randomize = 0;

DROP TABLE IF EXISTS t_first;
DROP TABLE IF EXISTS t_second;
CREATE TABLE t_first (k UInt64, d DateTime('UTC'), d64 DateTime64(3, 'UTC'), b Bool, s AggregateFunction(quantileExact(0.25), UInt64)) ENGINE = Memory;
CREATE TABLE t_second (k UInt64, d DateTime('Asia/Tokyo'), d64 DateTime64(3, 'Asia/Tokyo'), b UInt8, s AggregateFunction(quantileExact(0.75), UInt64)) ENGINE = Memory;
-- The same values in both tables.
INSERT INTO t_first SELECT 1, '2020-01-01 22:00:00', '2020-01-01 22:00:00.123', true, quantileExactState(0.25)(number) FROM numbers(20);
INSERT INTO t_second SELECT 1, '2020-01-02 07:00:00', '2020-01-02 07:00:00.123', 1, quantileExactState(0.75)(number) FROM numbers(20);

-- The planner casts a time zone, so the join swaps its inputs.
SELECT d, toHour(d), toTypeName(d) FROM (SELECT d FROM t_first INTERSECT DISTINCT SELECT d FROM t_second);
SELECT max(explain LIKE '%Input (left): __set_operation_1_%') FROM (EXPLAIN actions = 1 SELECT d FROM t_first INTERSECT DISTINCT SELECT d FROM t_second);

SELECT d64, toTypeName(d64) FROM (SELECT d64 FROM t_first INTERSECT DISTINCT SELECT d64 FROM t_second);
SELECT max(explain LIKE '%Input (left): __set_operation_1_%') FROM (EXPLAIN actions = 1 SELECT d64 FROM t_first INTERSECT DISTINCT SELECT d64 FROM t_second);

-- The common type of `Bool` and `UInt8` is `UInt8`, so here the planner casts the first query.
SELECT b, toTypeName(b) FROM (SELECT b FROM t_first INTERSECT DISTINCT SELECT b FROM t_second);
SELECT max(explain LIKE '%Input (left): __set_operation_1_%') FROM (EXPLAIN actions = 1 SELECT b FROM t_first INTERSECT DISTINCT SELECT b FROM t_second);

SELECT * FROM (SELECT [d], toNullable(d), (d, b) FROM t_first INTERSECT DISTINCT SELECT [d], toNullable(d), (d, b) FROM t_second);
SELECT max(explain LIKE '%Input (left): __set_operation_1_%') FROM (EXPLAIN actions = 1 SELECT [d], toNullable(d), (d, b) FROM t_first INTERSECT DISTINCT SELECT [d], toNullable(d), (d, b) FROM t_second);

SELECT v, toTypeName(v) FROM (SELECT d::Variant(DateTime('UTC'), String) AS v FROM t_first INTERSECT DISTINCT SELECT d::Variant(DateTime('Asia/Tokyo'), String) FROM t_second);
SELECT max(explain LIKE '%Input (left): __set_operation_0_%') FROM (EXPLAIN actions = 1 SELECT d::Variant(DateTime('UTC'), String) FROM t_first INTERSECT DISTINCT SELECT d::Variant(DateTime('Asia/Tokyo'), String) FROM t_second);

SELECT finalizeAggregation(s), toTypeName(s) FROM (SELECT s FROM t_first INTERSECT DISTINCT SELECT s FROM t_second);
SELECT max(explain LIKE '%Input (left): __set_operation_0_%') FROM (EXPLAIN actions = 1 SELECT s FROM t_first INTERSECT DISTINCT SELECT s FROM t_second);

-- Only the second column differs, in a time zone, which the planner casts: the join swaps its inputs.
SELECT k, d, toTypeName(d) FROM (SELECT k, d FROM t_first INTERSECT DISTINCT SELECT k, d FROM t_second);
SELECT max(explain LIKE '%Input (left): __set_operation_1_%') FROM (EXPLAIN actions = 1 SELECT k, d FROM t_first INTERSECT DISTINCT SELECT k, d FROM t_second);

-- All types are the same: the join still swaps its inputs.
SELECT max(explain LIKE '%Input (left): __set_operation_0_%') FROM (EXPLAIN actions = 1 SELECT k FROM t_first INTERSECT DISTINCT SELECT k FROM t_second);

-- A filter above the set operation sees the values with the types of the first query.
SELECT d FROM (SELECT d FROM t_first INTERSECT DISTINCT SELECT d FROM t_second) WHERE toHour(d) = 22;
SELECT finalizeAggregation(s) FROM (SELECT s FROM t_first INTERSECT DISTINCT SELECT s FROM t_second) WHERE finalizeAggregation(s) = 5;

DROP TABLE t_first;
DROP TABLE t_second;
