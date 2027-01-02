-- IN over a SimpleAggregateFunction(f, Bool) set matches every nonzero byte, while = and JOIN compare the byte (#132493).
-- So a single-element IN does not fix the column for reading in order, and = or JOIN is not replaced with IN.

DROP TABLE IF EXISTS t_order;
DROP TABLE IF EXISTS t_group;
DROP TABLE IF EXISTS t_saf;
DROP TABLE IF EXISTS t_u8;
DROP TABLE IF EXISTS t_right;
DROP TABLE IF EXISTS t_tuple;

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
CREATE TABLE t_tuple (id UInt8, t Tuple(SimpleAggregateFunction(anyLast, Bool), UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_tuple SELECT id, tuple(b, toUInt8(7)) FROM t_saf;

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

SELECT 'or expression';
SELECT arraySort(groupArray(id)) FROM t_saf WHERE identity(b) = 0 OR identity(b) = 1 OR identity(b) = 3 SETTINGS enable_analyzer = 1, optimize_min_equality_disjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_saf WHERE identity(b) = 0 OR identity(b) = 1 OR identity(b) = 3 SETTINGS enable_analyzer = 0, optimize_min_equality_disjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_tuple WHERE t = (0, 7) OR t = (1, 7) OR t = (3, 7) SETTINGS enable_analyzer = 1, optimize_min_equality_disjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_tuple WHERE t = (0, 7) OR t = (1, 7) OR t = (3, 7) SETTINGS enable_analyzer = 0, optimize_min_equality_disjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_tuple WHERE t.1 = 0 OR t.1 = 1 OR t.1 = 3 SETTINGS enable_analyzer = 1, optimize_min_equality_disjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_tuple WHERE t.1 = 0 OR t.1 = 1 OR t.1 = 3 SETTINGS enable_analyzer = 0, optimize_min_equality_disjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_saf WHERE 0 = b OR 1 = b OR 3 = b SETTINGS enable_analyzer = 1, optimize_min_equality_disjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM (SELECT id, identity(b) AS z FROM t_saf) WHERE z = 0 OR z = 1 OR z = 3 SETTINGS enable_analyzer = 0, optimize_min_equality_disjunction_chain_length = 3;

SELECT 'and';
SELECT arraySort(groupArray(id)) FROM t_saf WHERE b != 0 AND b != 1 AND b != 3 SETTINGS enable_analyzer = 1, optimize_min_inequality_conjunction_chain_length = 3;
SELECT arraySort(groupArray(id)) FROM t_saf WHERE b != 0 AND b != 1 AND b != 3 SETTINGS enable_analyzer = 1, optimize_min_inequality_conjunction_chain_length = 100;
SELECT arraySort(groupArray(id)) FROM t_tuple WHERE t != (0, 7) AND t != (1, 7) AND t != (3, 7) SETTINGS enable_analyzer = 1, optimize_min_inequality_conjunction_chain_length = 3;

SELECT 'join';
SELECT arraySort(groupArray(id)) FROM t_saf INNER JOIN t_right ON t_saf.b = t_right.b SETTINGS query_plan_convert_join_to_in = 1;
SELECT arraySort(groupArray(id)) FROM t_saf INNER JOIN t_right ON t_saf.b = t_right.b SETTINGS query_plan_convert_join_to_in = 0;
SELECT arraySort(groupArray(id)) FROM t_u8 INNER JOIN t_right ON t_u8.b = t_right.b SETTINGS query_plan_convert_join_to_in = 1;
SELECT arraySort(groupArray(id)) FROM t_u8 INNER JOIN t_right ON t_right.b = t_u8.b SETTINGS query_plan_convert_join_to_in = 1, query_plan_join_swap_table = 'false';
SELECT arraySort(groupArray(id)) FROM t_u8 INNER JOIN t_right ON t_right.b = t_u8.b SETTINGS query_plan_convert_join_to_in = 0, query_plan_join_swap_table = 'false';
SELECT arraySort(groupArray(id)) FROM t_u8 INNER JOIN (SELECT b, 1 AS c FROM t_right) AS r ON r.b = t_u8.b AND r.c = t_u8.id SETTINGS query_plan_convert_join_to_in = 1, query_plan_join_swap_table = 'false';

DROP TABLE t_order;
DROP TABLE t_group;
DROP TABLE t_saf;
DROP TABLE t_u8;
DROP TABLE t_right;
DROP TABLE t_tuple;
