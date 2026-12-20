-- https://github.com/ClickHouse/ClickHouse/issues/140533
DROP TABLE IF EXISTS t_saf;
CREATE TABLE t_saf (k UInt8, s SimpleAggregateFunction(sum, UInt64), m SimpleAggregateFunction(max, UInt32),
    b SimpleAggregateFunction(any, UInt8)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO t_saf VALUES (1, 10, 10, 1);
INSERT INTO t_saf VALUES (1, 20, 20, 1);
OPTIMIZE TABLE t_saf FINAL;

-- Another function, the same storage type.
ALTER TABLE t_saf MODIFY COLUMN s SimpleAggregateFunction(max, UInt64); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf MODIFY COLUMN s SimpleAggregateFunction(any, UInt64); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf MODIFY COLUMN s SimpleAggregateFunction(sumWithOverflow, UInt64); -- { serverError CANNOT_CONVERT_TYPE }
-- Another function and another argument type.
ALTER TABLE t_saf MODIFY COLUMN m SimpleAggregateFunction(sum, UInt64); -- { serverError CANNOT_CONVERT_TYPE }

SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_saf' ORDER BY name;
INSERT INTO t_saf VALUES (1, 5, 5, 1);
OPTIMIZE TABLE t_saf FINAL;
SELECT k, s, m FROM t_saf;

-- From and to the plain type, and the same type restated, are still allowed.
ALTER TABLE t_saf MODIFY COLUMN s UInt64;
ALTER TABLE t_saf MODIFY COLUMN s SimpleAggregateFunction(sum, UInt64);
ALTER TABLE t_saf MODIFY COLUMN s SimpleAggregateFunction(sum, UInt64) COMMENT 'sum';
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_saf' ORDER BY name;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_saf';

-- Other argument types are converted as for the plain type.
ALTER TABLE t_saf MODIFY COLUMN s SimpleAggregateFunction(sum, Nullable(UInt64));
ALTER TABLE t_saf MODIFY COLUMN m SimpleAggregateFunction(max, UInt64);
ALTER TABLE t_saf MODIFY COLUMN b SimpleAggregateFunction(any, Bool);
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_saf' ORDER BY name;
INSERT INTO t_saf VALUES (1, 1, 30, 1);
OPTIMIZE TABLE t_saf FINAL;
SELECT k, s, m, b FROM t_saf;
DROP TABLE t_saf;

-- Arrays and parameters.
DROP TABLE IF EXISTS t_saf_array;
CREATE TABLE t_saf_array (k UInt8, a SimpleAggregateFunction(groupArrayArray, Array(UInt64)),
    l SimpleAggregateFunction(groupArrayLastArray(2), Array(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
ALTER TABLE t_saf_array MODIFY COLUMN a SimpleAggregateFunction(groupUniqArrayArray, Array(UInt64)); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf_array MODIFY COLUMN l SimpleAggregateFunction(groupArrayLastArray(3), Array(UInt64)); -- { serverError CANNOT_CONVERT_TYPE }
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_saf_array';
DROP TABLE t_saf_array;

-- Tuple elements, which `allow_tuple_element_aggregation` aggregates one by one.
DROP TABLE IF EXISTS t_saf_tuple;
CREATE TABLE t_saf_tuple (k UInt8, t Tuple(a SimpleAggregateFunction(sum, UInt64), b SimpleAggregateFunction(max, UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
INSERT INTO t_saf_tuple VALUES (1, (10, 10));
INSERT INTO t_saf_tuple VALUES (1, (20, 20));
OPTIMIZE TABLE t_saf_tuple FINAL;
ALTER TABLE t_saf_tuple MODIFY COLUMN t Tuple(a SimpleAggregateFunction(max, UInt64), b SimpleAggregateFunction(max, UInt64)); -- { serverError CANNOT_CONVERT_TYPE }
-- Reordering keeps the functions in the same positions but changes them for both named elements.
ALTER TABLE t_saf_tuple MODIFY COLUMN t Tuple(b SimpleAggregateFunction(sum, UInt64), a SimpleAggregateFunction(max, UInt64)); -- { serverError CANNOT_CONVERT_TYPE }
-- Renamed elements are converted by position.
ALTER TABLE t_saf_tuple MODIFY COLUMN t Tuple(c SimpleAggregateFunction(max, UInt64), d SimpleAggregateFunction(max, UInt64)); -- { serverError CANNOT_CONVERT_TYPE }
INSERT INTO t_saf_tuple VALUES (1, (5, 5));
OPTIMIZE TABLE t_saf_tuple FINAL;
SELECT k, t FROM t_saf_tuple;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_saf_tuple';
DROP TABLE t_saf_tuple;

-- A function of the whole tuple and functions of its elements aggregate differently, in both directions.
DROP TABLE IF EXISTS t_saf_whole_tuple;
CREATE TABLE t_saf_whole_tuple (k UInt8, e Tuple(a SimpleAggregateFunction(sum, UInt64)), w SimpleAggregateFunction(max, Tuple(a UInt64)),
    n Tuple(x Tuple(a SimpleAggregateFunction(sum, UInt64))))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
INSERT INTO t_saf_whole_tuple VALUES (1, (10,), (10,), ((10,),));
INSERT INTO t_saf_whole_tuple VALUES (1, (20,), (20,), ((20,),));
OPTIMIZE TABLE t_saf_whole_tuple FINAL;
ALTER TABLE t_saf_whole_tuple MODIFY COLUMN e SimpleAggregateFunction(max, Tuple(a UInt64)); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf_whole_tuple MODIFY COLUMN w Tuple(a SimpleAggregateFunction(sum, UInt64)); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf_whole_tuple MODIFY COLUMN n SimpleAggregateFunction(max, Tuple(x Tuple(a UInt64))); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf_whole_tuple MODIFY COLUMN n Tuple(x SimpleAggregateFunction(max, Tuple(a UInt64))); -- { serverError CANNOT_CONVERT_TYPE }
INSERT INTO t_saf_whole_tuple VALUES (1, (5,), (5,), ((5,),));
OPTIMIZE TABLE t_saf_whole_tuple FINAL;
SELECT k, e, w, n FROM t_saf_whole_tuple;
-- A plain tuple on the other side is still allowed.
ALTER TABLE t_saf_whole_tuple MODIFY COLUMN w Tuple(a UInt64);
ALTER TABLE t_saf_whole_tuple MODIFY COLUMN w SimpleAggregateFunction(max, Tuple(a UInt64));
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_saf_whole_tuple' ORDER BY name;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_saf_whole_tuple';
DROP TABLE t_saf_whole_tuple;

-- ReplicatedMergeTree goes through the same check.
DROP TABLE IF EXISTS t_saf_replicated;
CREATE TABLE t_saf_replicated (k UInt8, s SimpleAggregateFunction(sum, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/t_saf_replicated', 'r1') ORDER BY k;
ALTER TABLE t_saf_replicated MODIFY COLUMN s SimpleAggregateFunction(max, UInt64); -- { serverError CANNOT_CONVERT_TYPE }
-- So does an ALTER forwarded by an `Alias` table.
DROP TABLE IF EXISTS t_saf_alias;
CREATE TABLE t_saf_alias ENGINE = Alias('t_saf_replicated');
ALTER TABLE t_saf_alias MODIFY COLUMN s SimpleAggregateFunction(max, UInt64); -- { serverError CANNOT_CONVERT_TYPE }
SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 't_saf_replicated' AND name = 's';
DROP TABLE t_saf_alias;
DROP TABLE t_saf_replicated;

-- `ADD ENUM VALUES` would build a plain `Enum`, which drops the function. The full type keeps it.
DROP TABLE IF EXISTS t_saf_enum;
CREATE TABLE t_saf_enum (k UInt8, e SimpleAggregateFunction(min, Enum8('a' = 1, 'b' = 2)),
    n SimpleAggregateFunction(max, Nullable(Enum8('a' = 1, 'b' = 2)))) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO t_saf_enum VALUES (1, 'b', 'a');
ALTER TABLE t_saf_enum MODIFY COLUMN e ADD ENUM VALUES ('c' = 3); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf_enum MODIFY COLUMN e ADD ENUM VALUES ('c' = 3), MODIFY COLUMN e ADD ENUM VALUES ('d' = 4); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf_enum MODIFY COLUMN n ADD ENUM VALUES ('c' = 3); -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_saf_enum MODIFY COLUMN e SimpleAggregateFunction(min, Enum8('a' = 1, 'b' = 2, 'c' = 3));
INSERT INTO t_saf_enum VALUES (1, 'c', 'b');
INSERT INTO t_saf_enum VALUES (1, 'a', 'b');
OPTIMIZE TABLE t_saf_enum FINAL;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_saf_enum' ORDER BY name;
SELECT k, e, n FROM t_saf_enum;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_saf_enum';
DROP TABLE t_saf_enum;
