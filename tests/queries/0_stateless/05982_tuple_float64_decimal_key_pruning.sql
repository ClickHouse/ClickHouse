SET use_query_condition_cache = 0;
SET enable_parallel_replicas = 0;

CREATE TABLE t_tuple_float64_decimal_key_pruning (p Tuple(a Float64, b UInt8)) ENGINE = MergeTree ORDER BY p
SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_tuple_float64_decimal_key_pruning;

INSERT INTO t_tuple_float64_decimal_key_pruning VALUES ((1, 5));
INSERT INTO t_tuple_float64_decimal_key_pruning VALUES ((5, 1));

SELECT count() > 0 FROM
(
    EXPLAIN indexes = 1
    SELECT p FROM t_tuple_float64_decimal_key_pruning WHERE p = tuple(CAST('5' AS Decimal(10, 1)), toUInt8(1))
)
WHERE explain LIKE '%Parts: 1/2%';

SELECT p FROM t_tuple_float64_decimal_key_pruning WHERE p = tuple(CAST('5' AS Decimal(10, 1)), toUInt8(1));

-- Temporal constants also compare in `Float64` and should keep using the primary key.
SELECT p FROM t_tuple_float64_decimal_key_pruning
WHERE p = tuple(toDateTime64('1970-01-01 00:00:05.0', 1, 'UTC'), toUInt8(1))
SETTINGS force_primary_key = 1;

SELECT p FROM t_tuple_float64_decimal_key_pruning
WHERE p = tuple(toTime64('00:00:05.0', 1), toUInt8(1))
SETTINGS force_primary_key = 1;

-- Comparisons use positions even when a cast could reorder named elements.
SELECT p FROM t_tuple_float64_decimal_key_pruning
WHERE p = CAST(tuple(CAST('5' AS Decimal(10, 1)), toUInt8(1)), 'Tuple(b Decimal(10, 1), a UInt8)');

DROP TABLE t_tuple_float64_decimal_key_pruning;

CREATE TABLE t_nested_tuple_float64_decimal_key_pruning (p Tuple(Float64, Tuple(a UInt8, b UInt8))) ENGINE = MergeTree ORDER BY p
SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_nested_tuple_float64_decimal_key_pruning;

INSERT INTO t_nested_tuple_float64_decimal_key_pruning VALUES ((5, (2, 1)));
INSERT INTO t_nested_tuple_float64_decimal_key_pruning VALUES ((5, (1, 2)));

SELECT p FROM t_nested_tuple_float64_decimal_key_pruning
WHERE p = tuple(CAST('5' AS Decimal(10, 1)), CAST(tuple(toUInt8(1), toUInt8(2)), 'Tuple(b UInt8, a UInt8)'));

DROP TABLE t_nested_tuple_float64_decimal_key_pruning;
