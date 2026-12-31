-- `analyze_index_match_key_by_structure`: the condition matches the key expressions by their structure, not by their names.
-- Each query must return the same result as without the index.

SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;

-- A constant argument of an arithmetic function matches a constant of another integer type with the same value
-- when the result types are equal: with an `Int64` column, `x + 1` and `x + toInt32(1)` are both `Int64`.
DROP TABLE IF EXISTS t_int64;
CREATE TABLE t_int64 (x Int64) ENGINE = MergeTree ORDER BY x + 1 SETTINGS index_granularity = 1;
INSERT INTO t_int64 SELECT number - 500 FROM numbers(1000);

SELECT 'Int64, same constant, by structure', count() FROM t_int64 WHERE x + 1 = 10 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'Int64, same constant, by name', count() FROM t_int64 WHERE x + 1 = 10 SETTINGS analyze_index_match_key_by_structure = 0, force_primary_key = 1;
SELECT 'Int64, Int32 constant, by structure', count() FROM t_int64 WHERE x + toInt32(1) = 10 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
-- By name, the name of a constant has its type when it is not the default type of the literal: `x + toInt32(1)` is named
-- `plus(x, _CAST(1, 'Int32'))`, not like `x + 1`.
SELECT 'Int64, Int32 constant, by name', count() FROM t_int64 WHERE x + toInt32(1) = 10 SETTINGS analyze_index_match_key_by_structure = 0, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT 'Int64, UInt64 constant, by structure', count() FROM t_int64 WHERE x + toUInt64(1) = 10 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'Int64, Int32 constant, range', count() FROM t_int64 WHERE x + toInt32(1) BETWEEN -5 AND 5 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'Int64, Int32 constant, without index', count() FROM t_int64 WHERE x + toInt32(1) BETWEEN -5 AND 5 SETTINGS use_primary_key = 0;
SELECT 'Int64, another value', count() FROM t_int64 WHERE x + toInt32(2) = 10 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
DROP TABLE t_int64;

-- With a `UInt64` column, `x + 1` is `UInt64` and `x + toInt32(1)` is `Int64`. They differ from 2^63 up, so they do not match.
DROP TABLE IF EXISTS t_uint64;
CREATE TABLE t_uint64 (x UInt64) ENGINE = MergeTree ORDER BY x + 1 SETTINGS index_granularity = 1;
INSERT INTO t_uint64 SELECT number FROM numbers(1000);
INSERT INTO t_uint64 SELECT 18446744073709551615 - number FROM numbers(1000);

SELECT 'UInt64, Int32 constant, by structure', count() FROM t_uint64 WHERE x + toInt32(1) < 5 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT 'UInt64, Int32 constant', count() FROM t_uint64 WHERE x + toInt32(1) < 5 SETTINGS analyze_index_match_key_by_structure = 1;
SELECT 'UInt64, Int32 constant, without index', count() FROM t_uint64 WHERE x + toInt32(1) < 5 SETTINGS use_primary_key = 0;
SELECT 'UInt64, UInt16 constant, by structure', count() FROM t_uint64 WHERE x + toUInt16(1) < 5 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'UInt64, UInt16 constant, without index', count() FROM t_uint64 WHERE x + toUInt16(1) < 5 SETTINGS use_primary_key = 0;
DROP TABLE t_uint64;

-- A function that is not arithmetic needs a constant of the same type: `cityHash64` reads the bytes of its arguments.
DROP TABLE IF EXISTS t_hash;
CREATE TABLE t_hash (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, toUInt128(1)) SETTINGS index_granularity = 1;
INSERT INTO t_hash SELECT number FROM numbers(1000);

SELECT 'hash, same type, by structure', count() FROM t_hash WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(7), toUInt128(1)) SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
-- By name, the key expression and the filter are named the same, because both are analyzed with the analyzer.
SELECT 'hash, same type, by name', count() FROM t_hash WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(7), toUInt128(1)) SETTINGS analyze_index_match_key_by_structure = 0, force_primary_key = 1;
SELECT 'hash, UInt8 constant, by structure', count() FROM t_hash WHERE cityHash64(x, toUInt8(1)) = cityHash64(toUInt64(7), toUInt8(1)) SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT 'hash, UInt8 constant', count() FROM t_hash WHERE cityHash64(x, toUInt8(1)) = cityHash64(toUInt64(7), toUInt8(1)) SETTINGS analyze_index_match_key_by_structure = 1;
SELECT 'hash, UInt8 constant, without index', count() FROM t_hash WHERE cityHash64(x, toUInt8(1)) = cityHash64(toUInt64(7), toUInt8(1)) SETTINGS use_primary_key = 0;
DROP TABLE t_hash;

-- A column named like a key expression is another column: it matches only the column with its name.
DROP TABLE IF EXISTS t_named;
CREATE TABLE t_named (x Int64, `plus(x, 1)` Int64) ENGINE = MergeTree ORDER BY x + 1 SETTINGS index_granularity = 1, allow_suspicious_indices = 1;
INSERT INTO t_named SELECT number, 999 - number FROM numbers(1000);

SELECT 'column named like the key, by structure', count() FROM t_named WHERE `plus(x, 1)` = 10 SETTINGS analyze_index_match_key_by_structure = 1;
SELECT 'column named like the key, by name', count() FROM t_named WHERE `plus(x, 1)` = 10 SETTINGS analyze_index_match_key_by_structure = 0;
SELECT 'column named like the key, without index', count() FROM t_named WHERE `plus(x, 1)` = 10 SETTINGS use_primary_key = 0;
SELECT 'key expression, by structure', count() FROM t_named WHERE x + 1 = 10 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
DROP TABLE t_named;

-- A deterministic transform of the key: the constant is pushed through `cityHash64`.
DROP TABLE IF EXISTS t_transform;
CREATE TABLE t_transform (s String) ENGINE = MergeTree ORDER BY cityHash64(s) SETTINGS index_granularity = 1;
INSERT INTO t_transform SELECT toString(number) FROM numbers(1000);

SELECT 'deterministic transform, by structure', count() FROM t_transform WHERE s = '77' SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'deterministic transform, without index', count() FROM t_transform WHERE s = '77' SETTINGS use_primary_key = 0;
DROP TABLE t_transform;

-- A value does not depend on `Nullable` and `LowCardinality`, for a function with the default implementation for them.
DROP TABLE IF EXISTS t_wrappers;
CREATE TABLE t_wrappers (x Int64) ENGINE = MergeTree ORDER BY x + 10 SETTINGS index_granularity = 1;
INSERT INTO t_wrappers SELECT number FROM numbers(1000);

SELECT 'Nullable constant, by structure', count() FROM t_wrappers WHERE x + toNullable(10) = 15 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'Nullable constant, without index', count() FROM t_wrappers WHERE x + toNullable(10) = 15 SETTINGS use_primary_key = 0;
SELECT 'LowCardinality constant, by structure', count() FROM t_wrappers WHERE x + toLowCardinality(10) = 15 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'LowCardinality constant, without index', count() FROM t_wrappers WHERE x + toLowCardinality(10) = 15 SETTINGS use_primary_key = 0;
SELECT 'Nullable constant of another type, by structure', count() FROM t_wrappers WHERE x + toNullable(toUInt16(10)) = 15 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'Nullable constant of another type, without index', count() FROM t_wrappers WHERE x + toNullable(toUInt16(10)) = 15 SETTINGS use_primary_key = 0;
-- A NULL is another value.
SELECT 'NULL constant, by structure', count() FROM t_wrappers WHERE x + CAST(NULL, 'Nullable(UInt8)') IS NULL SETTINGS analyze_index_match_key_by_structure = 1;
SELECT 'NULL constant, without index', count() FROM t_wrappers WHERE x + CAST(NULL, 'Nullable(UInt8)') IS NULL SETTINGS use_primary_key = 0;
DROP TABLE t_wrappers;

-- `intDiv` with a `Nullable` divisor has no default implementation for `Nullable`, because of the division by NULL.
DROP TABLE IF EXISTS t_division;
CREATE TABLE t_division (x Int64) ENGINE = MergeTree ORDER BY intDiv(x, 10) SETTINGS index_granularity = 1;
INSERT INTO t_division SELECT number FROM numbers(1000);
SELECT 'Nullable divisor, by structure', count() FROM t_division WHERE intDiv(x, toNullable(10)) = 5 SETTINGS analyze_index_match_key_by_structure = 1;
SELECT 'Nullable divisor, without index', count() FROM t_division WHERE intDiv(x, toNullable(10)) = 5 SETTINGS use_primary_key = 0;
DROP TABLE t_division;

-- A lambda matches by its body, not by the names of its arguments.
DROP TABLE IF EXISTS t_lambda;
CREATE TABLE t_lambda (arr Array(UInt64), c UInt64) ENGINE = MergeTree ORDER BY (xxHash64(arrayMap(x -> x + 1, arr)), xxHash64(arrayMap(x -> x + c, arr))) SETTINGS index_granularity = 1;
INSERT INTO t_lambda SELECT [number], 1 FROM numbers(1000);

SELECT 'lambda, same names, by structure', count() FROM t_lambda WHERE arrayMap(x -> x + 1, arr) = [8] SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'lambda, other names, by structure', count() FROM t_lambda WHERE arrayMap(y -> y + 1, arr) = [8] SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'lambda, other body, by structure', count() FROM t_lambda WHERE arrayMap(x -> x + 2, arr) = [8] SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT 'lambda, captured column, by structure', count() FROM t_lambda WHERE xxHash64(arrayMap(y -> y + c, arr)) = xxHash64([toUInt64(8)]) SETTINGS analyze_index_match_key_by_structure = 1;
SELECT 'lambda, captured column, without index', count() FROM t_lambda WHERE xxHash64(arrayMap(y -> y + c, arr)) = xxHash64([toUInt64(8)]) SETTINGS use_primary_key = 0;
DROP TABLE t_lambda;

-- The arguments of an inner lambda are other values than the arguments of an outer one.
DROP TABLE IF EXISTS t_nested_lambda;
CREATE TABLE t_nested_lambda (arr Array(UInt64)) ENGINE = MergeTree ORDER BY xxHash64(arrayMap(x -> arrayMap(y -> y + x, arr), arr)) SETTINGS index_granularity = 1;
INSERT INTO t_nested_lambda SELECT [number, number + 1] FROM numbers(1000);

SELECT 'nested lambda, by structure', count() FROM t_nested_lambda WHERE xxHash64(arrayMap(a -> arrayMap(b -> b + a, arr), arr)) = xxHash64(CAST([[14, 15], [15, 16]], 'Array(Array(UInt64))')) SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'nested lambda, without index', count() FROM t_nested_lambda WHERE xxHash64(arrayMap(a -> arrayMap(b -> b + a, arr), arr)) = xxHash64(CAST([[14, 15], [15, 16]], 'Array(Array(UInt64))')) SETTINGS use_primary_key = 0;
SELECT 'nested lambda, other body, by structure', count() FROM t_nested_lambda WHERE xxHash64(arrayMap(a -> arrayMap(b -> b + b, arr), arr)) = xxHash64(CAST([[14, 16], [14, 16]], 'Array(Array(UInt64))')) SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
SELECT 'nested lambda, other body, without index', count() FROM t_nested_lambda WHERE xxHash64(arrayMap(a -> arrayMap(b -> b + b, arr), arr)) = xxHash64(CAST([[14, 16], [14, 16]], 'Array(Array(UInt64))')) SETTINGS use_primary_key = 0;
DROP TABLE t_nested_lambda;

-- The cases below must not match: the expressions give other values. Each count must be 1.
SET optimize_use_implicit_projections = 0;

-- `0.` and `-0.` are other values for `cityHash64`.
DROP TABLE IF EXISTS t_zero;
CREATE TABLE t_zero (x UInt64) ENGINE = MergeTree PARTITION BY cityHash64(x, toFloat64(0)) ORDER BY tuple();
INSERT INTO t_zero VALUES (7);
SELECT 'negative zero', count() FROM t_zero WHERE cityHash64(x, -toFloat64(0)) = cityHash64(toUInt64(7), -toFloat64(0));
DROP TABLE t_zero;

DROP TABLE IF EXISTS t_zero_in_array;
CREATE TABLE t_zero_in_array (x UInt64) ENGINE = MergeTree PARTITION BY cityHash64(x, [toFloat64(0)]) ORDER BY tuple();
INSERT INTO t_zero_in_array VALUES (7);
SELECT 'negative zero in an array', count() FROM t_zero_in_array WHERE cityHash64(x, [-toFloat64(0)]) = cityHash64(toUInt64(7), [-toFloat64(0)]);
DROP TABLE t_zero_in_array;

-- `intDiv` converts the divisor to `Int8` for an `Int8` dividend: `toUInt8(200)` becomes -56, `toUInt16(200)` stays 200.
DROP TABLE IF EXISTS t_int_division;
CREATE TABLE t_int_division (x Int8) ENGINE = MergeTree PARTITION BY intDiv(x, toUInt8(200)) ORDER BY tuple();
INSERT INTO t_int_division VALUES (120);
SELECT 'intDiv, other divisor type', count() FROM t_int_division WHERE intDiv(x, toUInt16(200)) = 0;
DROP TABLE t_int_division;

-- `DateTime` types with other time zones are equal for `IDataType::equals`, but `toString` gives other values.
DROP TABLE IF EXISTS t_time_zone;
-- The text of a `DateTime` depends on `date_time_output_format`, so `toString` of it is allowed in a key only with this setting.
SET allow_unstable_functions_in_keys = 1;
CREATE TABLE t_time_zone (x UInt64) ENGINE = MergeTree PARTITION BY toString(tuple(x, toDateTime(1704067200, 'UTC'))) ORDER BY tuple();
INSERT INTO t_time_zone VALUES (7);
SELECT 'other time zone', count() FROM t_time_zone WHERE toString(tuple(x, toDateTime(1704067200, 'Asia/Tokyo'))) = toString(tuple(toUInt64(7), toDateTime(1704067200, 'Asia/Tokyo')));
DROP TABLE t_time_zone;

-- `Bool` and `UInt8` are equal for `IDataType::equals`, but `toJSONString` gives other values.
DROP TABLE IF EXISTS t_bool;
CREATE TABLE t_bool (x UInt64) ENGINE = MergeTree PARTITION BY toJSONString(tuple(x, true)) ORDER BY tuple();
INSERT INTO t_bool VALUES (7);
SELECT 'Bool and UInt8', count() FROM t_bool WHERE toJSONString(tuple(x, toUInt8(1))) = toJSONString(tuple(toUInt64(7), toUInt8(1)));
DROP TABLE t_bool;

-- `x + 1` and `x + toNullable(1)` are in one class, but the key subexpression has only the nodes of one type.
DROP TABLE IF EXISTS t_nullable_tuple;
CREATE TABLE t_nullable_tuple (x Int64) ENGINE = MergeTree ORDER BY toString(tuple(x + 1, x + toNullable(1)));
INSERT INTO t_nullable_tuple SELECT number FROM numbers(100);
SELECT 'Nullable in one key column', count() FROM t_nullable_tuple WHERE x + 1 = 10;
DROP TABLE t_nullable_tuple;

-- The arguments of a space-filling curve are inputs of the key expression, not key columns.
DROP TABLE IF EXISTS t_curve;
CREATE TABLE t_curve (x UInt32, y UInt32) ENGINE = MergeTree ORDER BY mortonEncode(x, y) SETTINGS index_granularity = 1;
INSERT INTO t_curve SELECT number % 32, intDiv(number, 32) FROM numbers(1024);
SELECT 'curve, by structure', count() FROM t_curve WHERE x = 7 AND y = 7 SETTINGS analyze_index_match_key_by_structure = 1, force_primary_key = 1;
SELECT 'curve, by name', count() FROM t_curve WHERE x = 7 AND y = 7 SETTINGS analyze_index_match_key_by_structure = 0, force_primary_key = 1;
DROP TABLE t_curve;

-- A `Field` of a `Dynamic` or `Variant` value loses its type: `toDateTime(0)` and `toUInt32(0)` are both `UInt64(0)`.
DROP TABLE IF EXISTS t_dynamic;
CREATE TABLE t_dynamic (x UInt64) ENGINE = MergeTree PARTITION BY toJSONString(tuple(x, CAST(toDateTime(0, 'UTC'), 'Dynamic'))) ORDER BY tuple();
INSERT INTO t_dynamic VALUES (7);
SELECT 'Dynamic of other types', count() FROM t_dynamic WHERE toJSONString(tuple(x, CAST(toUInt32(0), 'Dynamic'))) = toJSONString(tuple(toUInt64(7), CAST(toUInt32(0), 'Dynamic')));
DROP TABLE t_dynamic;

DROP TABLE IF EXISTS t_variant;
CREATE TABLE t_variant (x UInt64) ENGINE = MergeTree PARTITION BY toJSONString(tuple(x, [CAST(toDateTime(0, 'UTC'), 'Variant(DateTime(\'UTC\'), UInt32)')])) ORDER BY tuple();
INSERT INTO t_variant VALUES (7);
SELECT 'Variant of other types in an array', count() FROM t_variant WHERE toJSONString(tuple(x, [CAST(toUInt32(0), 'Variant(DateTime(\'UTC\'), UInt32)')])) = toJSONString(tuple(toUInt64(7), [CAST(toUInt32(0), 'Variant(DateTime(\'UTC\'), UInt32)')]));
DROP TABLE t_variant;

-- Each leaf without `ifNull` is in a temporary DAG, and the next one can have the same node addresses.
DROP TABLE IF EXISTS t_temporary_dag;
CREATE TABLE t_temporary_dag (p UInt8, q UInt8) ENGINE = MergeTree PARTITION BY toString(sipHash64(p)) ORDER BY tuple();
INSERT INTO t_temporary_dag VALUES (1, 2), (2, 1);
SELECT 'leaves in temporary DAGs', count() FROM t_temporary_dag
WHERE toString(sipHash64(ifNull(p, 0))) = toString(sipHash64(toUInt8(1)))
   OR toString(sipHash64(ifNull(q, 0))) = toString(sipHash64(toUInt8(1)))
SETTINGS allow_key_condition_coalesce_rewrite = 1;
DROP TABLE t_temporary_dag;
