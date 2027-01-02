-- https://github.com/ClickHouse/ClickHouse/issues/78795
-- The name of a tuple element can have a dot: `a.b` next to `a` is another element and not a part of `a`, so the check of the keys
-- of AggregatingMergeTree must not take one for the other.

SET allow_suspicious_primary_key = 1;

DROP TABLE IF EXISTS t_unsafe;
DROP TABLE IF EXISTS t_safe;
DROP TABLE IF EXISTS t_safe_subcolumn;
DROP TABLE IF EXISTS t_alter;
DROP TABLE IF EXISTS t_inner;
DROP TABLE IF EXISTS t_nested;
DROP TABLE IF EXISTS t_nested_safe;

-- `a.b` is aggregated, and only `a` is a column of the sorting key.
CREATE TABLE t_unsafe (x Tuple(a SimpleAggregateFunction(max, UInt64), `a.b` SimpleAggregateFunction(sum, UInt64)))
ENGINE = AggregatingMergeTree PARTITION BY x.`a.b` % 2 ORDER BY x.a SETTINGS allow_tuple_element_aggregation = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unsafe (x Tuple(a SimpleAggregateFunction(max, UInt64), `a.b` SimpleAggregateFunction(sum, UInt64)))
ENGINE = AggregatingMergeTree PARTITION BY getSubcolumn(x, 'a.b') % 2 ORDER BY x.a SETTINGS allow_tuple_element_aggregation = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_unsafe (x Tuple(a SimpleAggregateFunction(max, UInt64), `a.b` SimpleAggregateFunction(groupArrayArray, Array(UInt64))))
ENGINE = AggregatingMergeTree PARTITION BY x.`a.b`.size0 % 2 ORDER BY x.a SETTINGS allow_tuple_element_aggregation = 1; -- { serverError BAD_ARGUMENTS }

-- `a.b` is not aggregated, `a` is.
CREATE TABLE t_safe (k UInt64, x Tuple(a SimpleAggregateFunction(sum, UInt64), `a.b` UInt64))
ENGINE = AggregatingMergeTree PARTITION BY x.`a.b` % 2 ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
INSERT INTO t_safe VALUES (1, (1, 3));
INSERT INTO t_safe VALUES (1, (2, 3));
OPTIMIZE TABLE t_safe FINAL;
SELECT 'safe', x FROM t_safe WHERE x.`a.b` % 2 = 1;

CREATE TABLE t_safe_subcolumn (k UInt64, x Tuple(a SimpleAggregateFunction(groupArrayArray, Array(UInt64)), `a.b` UInt64))
ENGINE = AggregatingMergeTree PARTITION BY getSubcolumn(x, 'a.b') % 2 ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
INSERT INTO t_safe_subcolumn VALUES (1, ([1], 3));
INSERT INTO t_safe_subcolumn VALUES (1, ([2], 3));
OPTIMIZE TABLE t_safe_subcolumn FINAL;
SELECT 'safe getSubcolumn', arraySort(x.a), x.`a.b` FROM t_safe_subcolumn WHERE getSubcolumn(x, 'a.b') % 2 = 1;

-- An ALTER makes `a.b` aggregated.
CREATE TABLE t_alter (x Tuple(a SimpleAggregateFunction(max, UInt64), `a.b` UInt64))
ENGINE = AggregatingMergeTree PARTITION BY x.`a.b` % 2 ORDER BY x.a SETTINGS allow_tuple_element_aggregation = 1;
ALTER TABLE t_alter MODIFY COLUMN x Tuple(a SimpleAggregateFunction(max, UInt64), `a.b` SimpleAggregateFunction(sum, UInt64)); -- { serverError BAD_ARGUMENTS }
SELECT 'alter', type FROM system.columns WHERE database = currentDatabase() AND table = 't_alter';

-- The same inside another tuple.
CREATE TABLE t_nested (k UInt64, x Tuple(n Tuple(a UInt64, `a.b` SimpleAggregateFunction(sum, UInt64))))
ENGINE = AggregatingMergeTree PARTITION BY x.n.`a.b` % 2 ORDER BY k SETTINGS allow_tuple_element_aggregation = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_nested (k UInt64, x Tuple(n Tuple(a UInt64, `a.b` SimpleAggregateFunction(sum, UInt64))))
ENGINE = AggregatingMergeTree PARTITION BY getSubcolumn(x.n, 'a.b') % 2 ORDER BY k SETTINGS allow_tuple_element_aggregation = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_nested_safe (k UInt64, x Tuple(n Tuple(a SimpleAggregateFunction(sum, UInt64), `a.b` UInt64)))
ENGINE = AggregatingMergeTree PARTITION BY x.n.`a.b` % 2 ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
SELECT 'nested safe', count() FROM t_nested_safe;

-- A tuple `a` in front of the element `a.c`.
CREATE TABLE t_inner (k UInt64, x Tuple(a Tuple(b UInt64), `a.c` SimpleAggregateFunction(sum, UInt64)))
ENGINE = AggregatingMergeTree PARTITION BY x.`a.c` % 2 ORDER BY k SETTINGS allow_tuple_element_aggregation = 1; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_inner (k UInt64, x Tuple(a Tuple(b UInt64), `a.c` SimpleAggregateFunction(sum, UInt64)))
ENGINE = AggregatingMergeTree PARTITION BY x.a.b % 2 ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
SELECT 'inner', count() FROM t_inner;

DROP TABLE t_safe;
DROP TABLE t_safe_subcolumn;
DROP TABLE t_alter;
DROP TABLE t_inner;
DROP TABLE t_nested_safe;
