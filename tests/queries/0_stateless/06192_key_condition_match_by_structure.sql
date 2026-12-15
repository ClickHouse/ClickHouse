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
-- By name, a folded constant is named by its value, so `x + toInt32(1)` is named like `x + 1` too.
SELECT 'Int64, Int32 constant, by name', count() FROM t_int64 WHERE x + toInt32(1) = 10 SETTINGS analyze_index_match_key_by_structure = 0, force_primary_key = 1;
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
SELECT 'hash, same type, by name', count() FROM t_hash WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(7), toUInt128(1)) SETTINGS analyze_index_match_key_by_structure = 0, force_primary_key = 1; -- { serverError INDEX_NOT_USED }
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
