SET use_query_condition_cache = 0;

CREATE TABLE t_tuple_float_decimal_key_condition (p Tuple(Float32, UInt8)) ENGINE = MergeTree ORDER BY p
SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_tuple_float_decimal_key_condition;

INSERT INTO t_tuple_float_decimal_key_condition VALUES ((0.1, 1));
INSERT INTO t_tuple_float_decimal_key_condition VALUES ((5, 1));

SELECT p FROM t_tuple_float_decimal_key_condition
WHERE p != tuple(CAST('0.1' AS Decimal(10, 1)), toUInt8(1))
ORDER BY p;

DROP TABLE t_tuple_float_decimal_key_condition;

CREATE TABLE t_nested_tuple_float_decimal_key_condition (p Tuple(Tuple(Float32, UInt8), UInt8)) ENGINE = MergeTree ORDER BY p
SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_nested_tuple_float_decimal_key_condition;

INSERT INTO t_nested_tuple_float_decimal_key_condition VALUES (((0.1, 1), 1));
INSERT INTO t_nested_tuple_float_decimal_key_condition VALUES (((5, 1), 1));

SELECT p FROM t_nested_tuple_float_decimal_key_condition
WHERE p != tuple(tuple(CAST('0.1' AS Decimal(10, 1)), toUInt8(1)), toUInt8(1))
ORDER BY p;

DROP TABLE t_nested_tuple_float_decimal_key_condition;

-- An exact `Float32` value converted from a `Decimal` still uses the primary key.
SET enable_parallel_replicas = 0;

CREATE TABLE t_tuple_float32_decimal_key_pruning (p Tuple(Float32, UInt8)) ENGINE = MergeTree ORDER BY p
SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_tuple_float32_decimal_key_pruning;

INSERT INTO t_tuple_float32_decimal_key_pruning VALUES ((0.1, 1));
INSERT INTO t_tuple_float32_decimal_key_pruning VALUES ((5, 1));

SELECT count() > 0 FROM
(
    EXPLAIN indexes = 1
    SELECT p FROM t_tuple_float32_decimal_key_pruning WHERE p = tuple(CAST('5' AS Decimal(10, 1)), toUInt8(1))
)
WHERE explain LIKE '%Parts: 1/2%';

SELECT p FROM t_tuple_float32_decimal_key_pruning WHERE p = tuple(CAST('5' AS Decimal(10, 1)), toUInt8(1));
SELECT p FROM t_tuple_float32_decimal_key_pruning WHERE p = tuple(CAST('0.1' AS Decimal(10, 1)), toUInt8(1));

DROP TABLE t_tuple_float32_decimal_key_pruning;

-- A float element compared with a `Decimal` key element uses the key only if it names a single key value.
CREATE TABLE t_tuple_decimal_float_key_condition (p Tuple(Decimal(9, 2), UInt8)) ENGINE = MergeTree ORDER BY p
SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_tuple_decimal_float_key_condition;

INSERT INTO t_tuple_decimal_float_key_condition VALUES ((0.28, 1));
INSERT INTO t_tuple_decimal_float_key_condition VALUES ((20, 1));

SELECT p FROM t_tuple_decimal_float_key_condition WHERE p != tuple(toFloat32(0.29), toUInt8(1)) ORDER BY p;
SELECT p FROM t_tuple_decimal_float_key_condition WHERE p = tuple(toFloat32(20), toUInt8(1));

DROP TABLE t_tuple_decimal_float_key_condition;
