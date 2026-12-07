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
