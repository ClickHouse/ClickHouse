-- `IN` with a subquery converts the value to the type of the set. A `Decimal` value that this conversion changes is
-- not a member, as with `=` and a literal set: `2` is not `true`, and `1.25` is neither `1` nor `1.2`.

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_decimal_in_minmax;
DROP TABLE IF EXISTS t_decimal_in_key;
DROP TABLE IF EXISTS t_decimal_in_set;
DROP TABLE IF EXISTS t_time64_in_key;

-- The AST fuzzer case: the `minmax` index converts the set to the `Decimal` type, and the result must not depend on it.
CREATE TABLE t_decimal_in_minmax (d Decimal(38, 18), ts UInt32, INDEX i d TYPE minmax) ENGINE = MergeTree ORDER BY ts SETTINGS index_granularity = 1;
INSERT INTO t_decimal_in_minmax VALUES ('1', 20), ('1', 30), ('1.000000000000000001', 10), ('1.000000000000000001', 20), ('2', 5);

SELECT count() FROM t_decimal_in_minmax WHERE d IN (SELECT toBool(1));
SELECT count() FROM t_decimal_in_minmax WHERE d IN (SELECT toBool(1)) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_decimal_in_minmax WHERE d IN (SELECT toBool(1)) SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'i';
SELECT count() FROM t_decimal_in_minmax WHERE d NOT IN (SELECT toBool(1)) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_decimal_in_minmax WHERE d IN (SELECT toUInt8(1)) SETTINGS use_skip_indexes = 0;

CREATE TABLE t_decimal_in_key (d Decimal(18, 2)) ENGINE = MergeTree ORDER BY d SETTINGS index_granularity = 1;
INSERT INTO t_decimal_in_key VALUES (-1.5), (-1), (0), (0.5), (1), (1.2), (1.25), (2);

-- Row by row, without index analysis.
SELECT 'true', arraySort(groupArrayIf(d, d IN (SELECT true))), arraySort(groupArrayIf(d, d NOT IN (SELECT true))) FROM t_decimal_in_key;
SELECT 'false', arraySort(groupArrayIf(d, d IN (SELECT false))) FROM t_decimal_in_key;
SELECT 'SimpleAggregateFunction', arraySort(groupArrayIf(d, d IN (SELECT anySimpleState(true)))) FROM t_decimal_in_key;
SELECT 'Int8 1', arraySort(groupArrayIf(d, d IN (SELECT toInt8(1)))) FROM t_decimal_in_key;
SELECT 'Int8 -1', arraySort(groupArrayIf(d, d IN (SELECT toInt8(-1)))) FROM t_decimal_in_key;
SELECT 'Decimal(9, 1)', arraySort(groupArrayIf(d, d IN (SELECT toDecimal32('1.2', 1)))) FROM t_decimal_in_key;
SELECT 'Decimal(18, 4)', arraySort(groupArrayIf(d, d IN (SELECT toDecimal64('1.25', 4)))) FROM t_decimal_in_key;
SELECT 'transform_null_in', arraySort(groupArrayIf(d, d IN (SELECT toInt8(1)))) FROM t_decimal_in_key SETTINGS transform_null_in = 1;
SELECT 'Nullable', arraySort(groupArrayIf(d, toNullable(d) IN (SELECT toInt8(1)))) FROM t_decimal_in_key;
SELECT 'two columns', arraySort(groupArrayIf(d, (d, 1) IN (SELECT toInt8(1), 1))) FROM t_decimal_in_key;
SELECT 'Tuple', arraySort(groupArrayIf(d, tuple(d) IN (SELECT tuple(toInt8(1))))) FROM t_decimal_in_key;
SELECT 'Array', arraySort(groupArrayIf(d, [d] IN (SELECT [toInt8(1)]))) FROM t_decimal_in_key;
SELECT 'Map', arraySort(groupArrayIf(d, map('a', d) IN (SELECT map('a', toInt8(1))))) FROM t_decimal_in_key;
SELECT 'Variant', arraySort(groupArrayIf(d, CAST(d, 'Variant(Decimal(18, 2), String)') IN (SELECT toInt8(1)))) FROM t_decimal_in_key SETTINGS transform_null_in = 1;

CREATE TABLE t_decimal_in_set (k Int8) ENGINE = Set;
INSERT INTO t_decimal_in_set VALUES (1);
SELECT 'Set', arraySort(groupArrayIf(d, d IN t_decimal_in_set)) FROM t_decimal_in_key;
SELECT 'QBit', arraySort(groupArrayIf(d, [d, 2] IN (SELECT CAST([1, 2], 'QBit(Int8, 2)')))) FROM t_decimal_in_key;

-- With the primary key, which converts the set to the `Decimal` type, and with the rewrite to a join.
SELECT count() FROM t_decimal_in_key WHERE d IN (SELECT true);
SELECT count() FROM t_decimal_in_key WHERE d IN (SELECT toInt8(1));
SELECT count() FROM t_decimal_in_key WHERE d IN (SELECT toDecimal32('1.2', 1));
SELECT count() FROM t_decimal_in_key WHERE d NOT IN (SELECT toInt8(1));
SELECT count() FROM t_decimal_in_key WHERE d IN (SELECT toInt8(1)) SETTINGS rewrite_in_to_join = 1;
SELECT count() FROM t_decimal_in_key WHERE [d, 2] IN (SELECT CAST([1, 2], 'QBit(Int8, 2)')) SETTINGS rewrite_in_to_join = 1;
SELECT 'rewrite Int8', countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t_decimal_in_key WHERE d IN (SELECT toInt8(1)) SETTINGS rewrite_in_to_join = 1, transform_null_in = 0);
SELECT 'rewrite QBit', countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t_decimal_in_key WHERE [d, 2] IN (SELECT CAST([1, 2], 'QBit(Int8, 2)')) SETTINGS rewrite_in_to_join = 1, transform_null_in = 0);
SELECT 'rewrite same type', countIf(explain LIKE '%Join%') > 0
FROM (EXPLAIN SELECT count() FROM t_decimal_in_key WHERE d IN (SELECT toDecimal64(1, 2)) SETTINGS rewrite_in_to_join = 1, transform_null_in = 0);

SELECT 'constants', toDecimal64('2', 2) IN (SELECT true), toDecimal64('1.25', 2) IN (SELECT toUInt8(1)), toDecimal64('1', 2) IN (SELECT true);
SELECT 'UInt256', materialize(toDecimal256('5.5', 2)) IN (SELECT toUInt256(5)), materialize(toDecimal256('5', 2)) IN (SELECT toUInt256(5));
SELECT 'Int512', materialize(CAST('1.5', 'Decimal(100, 1)')) IN (SELECT toInt512(1)), materialize(CAST('1', 'Decimal(100, 1)')) IN (SELECT toInt512(1));
SELECT 'DateTime64', materialize(toDecimal64('1.5', 1)) IN (SELECT toDateTime64(1, 0, 'UTC')), materialize(toDecimal64('1', 1)) IN (SELECT toDateTime64(1, 0, 'UTC'));
-- A float compares with the value as a float, where many `Decimal` values are one float, see 05408_key_condition_decimal_float_constant.
SELECT 'Float32', materialize(toDecimal64('1000000.01', 2)) IN (SELECT toFloat32(1000000));

-- `Time64` is stored like `Decimal64` and takes the same check.
CREATE TABLE t_time64_in_key (t Time64(3)) ENGINE = MergeTree ORDER BY t SETTINGS index_granularity = 1;
INSERT INTO t_time64_in_key VALUES ('-00:00:00.500'), ('00:00:00'), ('00:00:01'), ('00:00:02'), ('10:00:00'), ('10:00:00.500');
SELECT 'Time64 true', arraySort(groupArrayIf(t, t IN (SELECT true))) FROM t_time64_in_key;
SELECT 'Time64 Int32 0', arraySort(groupArrayIf(t, t IN (SELECT toInt32(0)))) FROM t_time64_in_key;
SELECT 'Time64 UInt16', arraySort(groupArrayIf(t, t IN (SELECT toUInt16(36000)))) FROM t_time64_in_key;
SELECT 'Time64 Decimal(9, 0)', arraySort(groupArrayIf(t, t IN (SELECT toDecimal32(36000, 0)))) FROM t_time64_in_key;
SELECT 'Time64 Nullable', arraySort(groupArrayIf(t, toNullable(t) IN (SELECT toUInt16(36000)))) FROM t_time64_in_key;
SELECT 'Time64 Tuple', arraySort(groupArrayIf(t, (t, 1) IN (SELECT toUInt16(36000), 1))) FROM t_time64_in_key;
SELECT count() FROM t_time64_in_key WHERE t IN (SELECT toUInt16(36000));
SELECT count() FROM t_time64_in_key WHERE t IN (SELECT toUInt16(36000)) SETTINGS rewrite_in_to_join = 1;
SELECT 'rewrite Time64', countIf(explain LIKE '%Join%') > 0, countIf(explain LIKE '%Set%') > 0
FROM (EXPLAIN SELECT count() FROM t_time64_in_key WHERE t IN (SELECT toUInt16(36000)) SETTINGS rewrite_in_to_join = 1, transform_null_in = 0);
SELECT 'Time64 constants', toTime64('10:00:00.500', 3) IN (SELECT toUInt16(36000)), toTime64('10:00:00', 3) IN (SELECT toUInt16(36000)), toTime64('10:00:00.000001', 6) IN (SELECT toUInt16(36000));

DROP TABLE t_decimal_in_minmax;
DROP TABLE t_decimal_in_key;
DROP TABLE t_decimal_in_set;
DROP TABLE t_time64_in_key;
