-- A nested map of SummingMergeTree with several key columns: a NULL value adds nothing,
-- and a map without value columns keeps a key that appears in several rows.

SET optimize_on_insert = 0;

DROP TABLE IF EXISTS t_null_then_value;
DROP TABLE IF EXISTS t_value_then_null;
DROP TABLE IF EXISTS t_null_null;
DROP TABLE IF EXISTS t_zero_sum;
DROP TABLE IF EXISTS t_several_values;
DROP TABLE IF EXISTS t_low_cardinality;
DROP TABLE IF EXISTS t_one_block;
DROP TABLE IF EXISTS t_tuple;
DROP TABLE IF EXISTS t_single_key;
DROP TABLE IF EXISTS t_no_values;

SELECT 'NULL then 5';
CREATE TABLE t_null_then_value (k UInt64, mMap Nested(k1 UInt64, k2ID UInt64, v Nullable(UInt64))) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_null_then_value;
INSERT INTO t_null_then_value VALUES (1, [1], [1], [NULL]);
INSERT INTO t_null_then_value VALUES (1, [1], [1], [5]);
SELECT * FROM t_null_then_value FINAL;
SYSTEM START MERGES t_null_then_value;
OPTIMIZE TABLE t_null_then_value FINAL;
SELECT * FROM t_null_then_value;

SELECT '5 then NULL';
CREATE TABLE t_value_then_null (k UInt64, mMap Nested(k1 UInt64, k2ID UInt64, v Nullable(UInt64))) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_value_then_null;
INSERT INTO t_value_then_null VALUES (1, [1], [1], [5]);
INSERT INTO t_value_then_null VALUES (1, [1], [1], [NULL]);
SELECT * FROM t_value_then_null FINAL;
SYSTEM START MERGES t_value_then_null;
OPTIMIZE TABLE t_value_then_null FINAL;
SELECT * FROM t_value_then_null;

SELECT 'NULL then NULL';
CREATE TABLE t_null_null (k UInt64, mMap Nested(k1 UInt64, k2ID UInt64, v Nullable(UInt64))) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_null_null;
INSERT INTO t_null_null VALUES (1, [1], [1], [NULL]);
INSERT INTO t_null_null VALUES (1, [1], [1], [NULL]);
SELECT * FROM t_null_null FINAL;
SYSTEM START MERGES t_null_null;
OPTIMIZE TABLE t_null_null FINAL;
SELECT * FROM t_null_null;

SELECT '5 then -5';
CREATE TABLE t_zero_sum (k UInt64, mMap Nested(k1 UInt64, k2ID UInt64, v Nullable(Int64))) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_zero_sum;
INSERT INTO t_zero_sum VALUES (1, [1], [1], [5]);
INSERT INTO t_zero_sum VALUES (1, [1], [1], [-5]);
SELECT * FROM t_zero_sum FINAL;
SYSTEM START MERGES t_zero_sum;
OPTIMIZE TABLE t_zero_sum FINAL;
SELECT * FROM t_zero_sum;

SELECT 'several value columns';
CREATE TABLE t_several_values (k UInt64, mMap Nested(k1 UInt64, k2ID String, a Nullable(Int64), b Nullable(Float64), c Nullable(Decimal(9, 2)))) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_several_values;
INSERT INTO t_several_values VALUES (1, [1, 2], ['x', 'y'], [NULL, 3], [1.5, NULL], [NULL, NULL]);
INSERT INTO t_several_values VALUES (1, [1, 2], ['x', 'y'], [4, NULL], [NULL, 2.5], [1.25, NULL]);
SELECT * FROM t_several_values FINAL;
SYSTEM START MERGES t_several_values;
OPTIMIZE TABLE t_several_values FINAL;
SELECT * FROM t_several_values;

SELECT 'LowCardinality(Nullable)';
SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE t_low_cardinality (k UInt64, mMap Nested(k1 UInt64, k2ID UInt64, v LowCardinality(Nullable(UInt64)))) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_low_cardinality;
INSERT INTO t_low_cardinality VALUES (1, [1], [1], [5]);
INSERT INTO t_low_cardinality VALUES (1, [1], [1], [NULL]);
SELECT * FROM t_low_cardinality FINAL;
SYSTEM START MERGES t_low_cardinality;
OPTIMIZE TABLE t_low_cardinality FINAL;
SELECT * FROM t_low_cardinality;

SELECT 'one block, optimize_on_insert';
CREATE TABLE t_one_block (k UInt64, mMap Nested(k1 UInt64, k2ID UInt64, v Nullable(UInt64))) ENGINE = SummingMergeTree ORDER BY k;
INSERT INTO t_one_block SETTINGS optimize_on_insert = 1 VALUES (1, [1], [1], [5]), (1, [1], [1], [NULL]);
SELECT * FROM t_one_block;

SELECT 'Tuple';
CREATE TABLE t_tuple (k UInt64, fooMap Tuple(ID Array(UInt64), Type Array(String), Value Array(Nullable(UInt64)))) ENGINE = SummingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
SYSTEM STOP MERGES t_tuple;
INSERT INTO t_tuple VALUES (1, ([1], ['a'], [NULL]));
INSERT INTO t_tuple VALUES (1, ([1], ['a'], [5]));
SELECT * FROM t_tuple FINAL;
SYSTEM START MERGES t_tuple;
OPTIMIZE TABLE t_tuple FINAL;
SELECT * FROM t_tuple;

SELECT 'single key';
CREATE TABLE t_single_key (k UInt64, mMap Nested(k1 UInt64, v Nullable(UInt64))) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_single_key;
INSERT INTO t_single_key VALUES (1, [1], [NULL]);
INSERT INTO t_single_key VALUES (1, [1], [5]);
SELECT * FROM t_single_key FINAL;
SYSTEM START MERGES t_single_key;
OPTIMIZE TABLE t_single_key FINAL;
SELECT * FROM t_single_key;

SELECT 'no value columns';
CREATE TABLE t_no_values (k UInt64, mMap Nested(k1 UInt64, k2ID String)) ENGINE = SummingMergeTree ORDER BY k;
SYSTEM STOP MERGES t_no_values;
INSERT INTO t_no_values VALUES (1, [1], ['a']);
INSERT INTO t_no_values VALUES (1, [1], ['a']);
INSERT INTO t_no_values VALUES (1, [2], ['b']);
SELECT * FROM t_no_values FINAL;
SYSTEM START MERGES t_no_values;
OPTIMIZE TABLE t_no_values FINAL;
SELECT * FROM t_no_values;

DROP TABLE t_null_then_value;
DROP TABLE t_value_then_null;
DROP TABLE t_null_null;
DROP TABLE t_zero_sum;
DROP TABLE t_several_values;
DROP TABLE t_low_cardinality;
DROP TABLE t_one_block;
DROP TABLE t_tuple;
DROP TABLE t_single_key;
DROP TABLE t_no_values;
