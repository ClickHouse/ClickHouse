-- IN over a SimpleAggregateFunction(f, Bool) set matches every nonzero byte, while = and JOIN compare the byte (#132493).
-- So a single-element IN does not fix the column for reading in order, and = or JOIN is not replaced with IN.

DROP TABLE IF EXISTS t_order;
DROP TABLE IF EXISTS t_group;
DROP TABLE IF EXISTS t_saf;
DROP TABLE IF EXISTS t_u8;
DROP TABLE IF EXISTS t_right;

CREATE TABLE t_order (b SimpleAggregateFunction(anyLast, Bool), v UInt64) ENGINE = MergeTree ORDER BY (toUInt8(b), v);
CREATE TABLE t_group (b SimpleAggregateFunction(anyLast, Bool), v UInt64) ENGINE = MergeTree ORDER BY (toUInt8(b), v);
CREATE TABLE t_saf (id UInt8, b SimpleAggregateFunction(anyLast, Bool)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_u8 (id UInt8, b UInt8) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_right (b SimpleAggregateFunction(anyLast, Bool)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_order SELECT toUInt8(number + 1), 2 - number FROM numbers(2);
INSERT INTO t_group SELECT toUInt8(intDiv(number, 2) + 1), number % 2 FROM numbers(4);
INSERT INTO t_saf SELECT number, toUInt8(number) FROM numbers(5);
INSERT INTO t_u8 SELECT number, number FROM numbers(5);
INSERT INTO t_right SELECT toUInt8(1);

SELECT 'read in order';
SELECT v FROM t_order WHERE b IN (1) ORDER BY v LIMIT 1 SETTINGS optimize_read_in_order = 1, use_primary_key = 0;
SELECT v FROM t_order WHERE b IN (1) ORDER BY v LIMIT 1 SETTINGS optimize_read_in_order = 0, use_primary_key = 0;

SELECT 'aggregation in order';
SELECT v, count() FROM t_group WHERE b IN (1) GROUP BY v ORDER BY v SETTINGS optimize_aggregation_in_order = 1, use_primary_key = 0;
SELECT v, count() FROM t_group WHERE b IN (1) GROUP BY v ORDER BY v SETTINGS optimize_aggregation_in_order = 0, use_primary_key = 0;

SELECT 'or';
SELECT arraySort(groupArray(id)) FROM t_saf WHERE b = 0 OR b = 1 OR b = 3 SETTINGS enable_analyzer = 1, optimize_min_equality_disjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_saf WHERE b = 0 OR b = 1 OR b = 3 SETTINGS enable_analyzer = 1, optimize_min_equality_disjunction_chain_length = 100;
SELECT arraySort(groupArray(id)) FROM t_saf WHERE b = 0 OR b = 1 OR b = 3 SETTINGS enable_analyzer = 0, optimize_min_equality_disjunction_chain_length = 3;

SELECT 'and';
SELECT arraySort(groupArray(id)) FROM t_saf WHERE b != 0 AND b != 1 AND b != 3 SETTINGS enable_analyzer = 1, optimize_min_inequality_conjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_saf WHERE b != 0 AND b != 1 AND b != 3 SETTINGS enable_analyzer = 1, optimize_min_inequality_conjunction_chain_length = 100;

SELECT 'join';
SELECT arraySort(groupArray(id)) FROM t_saf INNER JOIN t_right ON t_saf.b = t_right.b SETTINGS query_plan_convert_join_to_in = 1;
SELECT arraySort(groupArray(id)) FROM t_saf INNER JOIN t_right ON t_saf.b = t_right.b SETTINGS query_plan_convert_join_to_in = 0;
SELECT arraySort(groupArray(id)) FROM t_u8 INNER JOIN t_right ON t_u8.b = t_right.b SETTINGS query_plan_convert_join_to_in = 1;

DROP TABLE t_order;
DROP TABLE t_group;
DROP TABLE t_saf;
DROP TABLE t_u8;
DROP TABLE t_right;
