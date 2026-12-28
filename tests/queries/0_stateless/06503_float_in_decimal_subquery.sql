SET enable_analyzer = 1, transform_null_in = 0, use_query_condition_cache = 0, rewrite_in_to_join = 0;

DROP TABLE IF EXISTS t_float_in_decimal_set;
CREATE TABLE t_float_in_decimal_set (f Float64) ENGINE = MergeTree ORDER BY f SETTINGS index_granularity = 1;
INSERT INTO t_float_in_decimal_set VALUES (-1.25), (-1.2), (-0.29), (0.29), (1.2), (1.25), (1.29);

SELECT
    arraySort(groupArrayIf(f, f IN (SELECT toDecimal32('1.2', 1)))),
    arraySort(groupArrayIf(f, f = toDecimal32('1.2', 1))),
    arraySort(groupArrayIf(f, f IN (SELECT toDecimal32('-1.2', 1)))),
    arraySort(groupArrayIf(f, f IN (SELECT toDecimal32('-0.29', 2))))
FROM t_float_in_decimal_set;

SELECT count() FROM t_float_in_decimal_set WHERE f IN (SELECT toDecimal32('1.2', 1)) SETTINGS use_primary_key = 1;
SELECT count() FROM t_float_in_decimal_set WHERE f IN (SELECT toDecimal32('1.2', 1)) SETTINGS use_primary_key = 0;
SELECT count() FROM t_float_in_decimal_set WHERE f NOT IN (SELECT toDecimal32('1.2', 1)) SETTINGS use_primary_key = 1;
SELECT count() FROM t_float_in_decimal_set WHERE f NOT IN (SELECT toDecimal32('1.2', 1)) SETTINGS use_primary_key = 0;
SELECT count() FROM t_float_in_decimal_set WHERE f IN (SELECT toDecimal32('0.29', 2)) SETTINGS use_primary_key = 1;
SELECT count() FROM t_float_in_decimal_set WHERE f IN (SELECT toDecimal32('0.29', 2)) SETTINGS use_primary_key = 0;

SELECT
    toFloat64(1.5) IN (SELECT toDateTime64(1, 0, 'UTC')),
    toFloat64(1.5) IN (SELECT toTime64('00:00:01', 0)),
    toFloat32(1.25) IN (SELECT toDecimal32('1.2', 1)),
    toFloat64(0.29) IN (SELECT toDecimal32('0.29', 2));

-- Widening a `Float32` to `Float64` preserves its difference from decimal `1.2`.
SELECT
    toFloat32(1.2) IN (SELECT toDecimal32('1.2', 1)),
    toFloat32(1.2) = toDecimal32('1.2', 1),
    toFloat32(1.25) IN (SELECT toDecimal32('1.25', 2));

SELECT
    toFloat64(1.25) IN (SELECT toDateTime64('1970-01-01 00:00:01.25', 2, 'UTC')),
    toFloat64(1.25) IN (SELECT toTime64('00:00:01.25', 2)),
    toNullable(toFloat64(0.29)) IN (SELECT toNullable(toDecimal32('0.29', 2))),
    CAST(NULL AS Nullable(Float64)) IN (SELECT toDecimal32('0.29', 2));

-- The same subquery needs distinct sets for floating-point and exact decimal probes.
SELECT
    toFloat64(9007199254740992) IN (SELECT toDecimal64('9007199254740993', 0)),
    toFloat64(9007199254740992) = toDecimal64('9007199254740993', 0),
    toDecimal64('9007199254740992', 0) IN (SELECT toDecimal64('9007199254740993', 0));

SET rewrite_in_to_join = 1, use_primary_key = 0;
SELECT arraySort(groupArray(f)) FROM t_float_in_decimal_set WHERE f IN (SELECT toDecimal32('1.2', 1));
SELECT count() FROM t_float_in_decimal_set WHERE f NOT IN (SELECT toDecimal32('-1.2', 1));
SELECT arraySort(groupArray(f)) FROM t_float_in_decimal_set WHERE f IN (SELECT toDecimal32('0.29', 2) UNION ALL SELECT toDecimal32('-0.29', 2));

-- Keep the set lookup for floating-point comparisons even when the join rewrite is enabled.
DROP TABLE IF EXISTS t_float_in_decimal_keys;
CREATE TABLE t_float_in_decimal_keys (d Decimal(9, 2)) ENGINE = Memory;
INSERT INTO t_float_in_decimal_keys VALUES (0.29), (1.20);
SELECT arraySort(groupArray(f)) FROM t_float_in_decimal_set WHERE f IN (SELECT d FROM t_float_in_decimal_keys);
SELECT count() FROM (
    EXPLAIN SELECT f FROM t_float_in_decimal_set WHERE f IN (SELECT d FROM t_float_in_decimal_keys)
) WHERE explain ILIKE '%JOIN%';

-- Verify that the same setting rewrites an eligible integer `IN`.
DROP TABLE IF EXISTS t_float_in_decimal_uint;
CREATE TABLE t_float_in_decimal_uint (x UInt64) ENGINE = Memory;
INSERT INTO t_float_in_decimal_uint VALUES (1);
SELECT count() > 0 FROM (
    EXPLAIN SELECT x FROM t_float_in_decimal_uint WHERE x IN (SELECT x FROM t_float_in_decimal_uint)
) WHERE explain ILIKE '%JOIN%';

-- Converting the set must leave the subquery at depth one.
INSERT INTO t_float_in_decimal_keys VALUES (1);
SELECT toFloat64(x) IN (SELECT d FROM t_float_in_decimal_keys) FROM t_float_in_decimal_uint
SETTINGS max_subquery_depth = 1, rewrite_in_to_join = 0;

DROP TABLE t_float_in_decimal_uint;
DROP TABLE t_float_in_decimal_keys;
DROP TABLE t_float_in_decimal_set;
