-- A constant in a predicate must not match a key or skip index subexpression with a constant of another type
-- that has the same spelling: `toUInt128(1)` and `'1'` are both spelled `'1'`, and `cityHash64` returns another value for each.
-- Each query must return the same result as without the index.

-- The test is about index analysis, so do not let the random settings split the ranges by the sorting key. The split
-- calculates the key again in the time zone of the query, and it loses rows when it is not the time zone of the `INSERT`.
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
-- A remote replica gets the query as text, which loses the payload of a NaN constant: a NaN is written as `nan`.
SET enable_parallel_replicas = 0;
-- The query without the index must not read the granules that the query with the index skipped from the query condition cache.
SET use_query_condition_cache = 0;
-- The keys write tuples and points in time as text, which depends on the settings and on the time zone.
SET allow_unstable_functions_in_keys = 1;
SET allow_time_zone_dependent_functions_in_keys = 1;

DROP TABLE IF EXISTS t_pk;
DROP TABLE IF EXISTS t_skip;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, '1') SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);

SELECT 'pk UInt128', count() FROM t_pk WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1));
SELECT 'pk Int128', count() FROM t_pk WHERE cityHash64(x, toInt128(1)) = cityHash64(toUInt64(1), toInt128(1));
SELECT 'pk UInt256', count() FROM t_pk WHERE cityHash64(x, toUInt256(1)) = cityHash64(toUInt64(1), toUInt256(1));
SELECT 'pk String', count() FROM t_pk WHERE cityHash64(x, '1') = cityHash64(toUInt64(1), '1');
SELECT 'pk String uses key', count() FROM t_pk WHERE cityHash64(x, '1') = cityHash64(toUInt64(1), '1') SETTINGS force_primary_key = 1;

SELECT 'pk enable_analyzer = 0', count() FROM t_pk WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1)) SETTINGS enable_analyzer = 0;

DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, '00000000-0000-0000-0000-000000000001') SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk UUID', count() FROM t_pk
WHERE cityHash64(x, toUUID('00000000-0000-0000-0000-000000000001')) = cityHash64(toUInt64(1), toUUID('00000000-0000-0000-0000-000000000001'));
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, '1.5') SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Decimal', count() FROM t_pk WHERE cityHash64(x, toDecimal32(1.5, 1)) = cityHash64(toUInt64(1), toDecimal32(1.5, 1));
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, 1.5) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Float32', count() FROM t_pk WHERE cityHash64(x, toFloat32(1.5)) = cityHash64(toUInt64(1), toFloat32(1.5));
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, -1) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Int64', count() FROM t_pk WHERE cityHash64(x, toInt64(-1)) = cityHash64(toUInt64(1), toInt64(-1));
SELECT 'pk Int8 uses key', count() FROM t_pk WHERE cityHash64(x, -1) = cityHash64(toUInt64(1), -1) SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(x, ['1']) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Array(UInt128)', count() FROM t_pk WHERE cityHash64(x, [toUInt128(1)]) = cityHash64(toUInt64(1), [toUInt128(1)]);
SELECT 'pk Array(String) uses key', count() FROM t_pk WHERE cityHash64(x, ['1']) = cityHash64(toUInt64(1), ['1']) SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY transform(x % 3, [0, 1, 2], [10, 20, 30], 0) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk array literal uses key', count() FROM t_pk WHERE transform(x % 3, [0, 1, 2], [10, 20, 30], 0) = 20 SETTINGS force_primary_key = 1;
DROP TABLE t_pk;

CREATE TABLE t_skip
(
    x UInt64,
    INDEX i_set cityHash64(x, '1') TYPE set(0) GRANULARITY 1,
    INDEX i_minmax cityHash64(x, '1') TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_skip SELECT number FROM numbers(1000);

SELECT 'set', count() FROM t_skip WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1)) SETTINGS ignore_data_skipping_indices = 'i_minmax';
SELECT 'minmax', count() FROM t_skip WHERE cityHash64(x, toUInt128(1)) = cityHash64(toUInt64(1), toUInt128(1)) SETTINGS ignore_data_skipping_indices = 'i_set';
SELECT 'set uses index', count() FROM t_skip WHERE cityHash64(x, '1') = cityHash64(toUInt64(1), '1') SETTINGS ignore_data_skipping_indices = 'i_minmax', force_data_skipping_indices = 'i_set';

DROP TABLE t_skip;

-- A `Field` loses the types of `Dynamic` values, so a large array of them is not named by its `Field`.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(cityHash64(x, CAST(arrayWithConstant(101, toUInt8(1)), 'Array(Dynamic)'))) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk large Array(Dynamic)', count() FROM t_pk
WHERE cityHash64(x, CAST(arrayWithConstant(101, toUInt64(1)), 'Array(Dynamic)'))
    = cityHash64(toUInt64(1), CAST(arrayWithConstant(101, toUInt64(1)), 'Array(Dynamic)'));
DROP TABLE t_pk;

-- `SimpleAggregateFunction(any, Bool)` is equal to `UInt8`, but `toString` spells it `true`.
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(toString(tuple(x, 1))) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk SimpleAggregateFunction(any, Bool)', count() FROM t_pk
WHERE toString(tuple(x, CAST(1, 'SimpleAggregateFunction(any, Bool)'))) = '(1,true)' SETTINGS enable_named_columns_in_function_tuple = 0;
DROP TABLE t_pk;

CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(toString(tuple(x, true))) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(1000);
SELECT 'pk Bool uses key', count() FROM t_pk
WHERE toString(tuple(x, true)) = '(1,true)' SETTINGS enable_named_columns_in_function_tuple = 0, force_primary_key = 1;
DROP TABLE t_pk;

-- A `DateTime` without an explicit time zone is written in `session_timezone`, which can differ between the key and the query.
-- https://github.com/ClickHouse/ClickHouse/pull/139025#discussion_r4873280692
SET enable_named_columns_in_function_tuple = 0;
SET session_timezone = 'UTC';
-- The key depends on the time zone of the context that computes it, and a merge computes it in another context: https://github.com/ClickHouse/ClickHouse/issues/138278
CREATE TABLE t_tz(x UInt64) ENGINE = MergeTree ORDER BY cityHash64(toString(tuple(x, toDateTime(0)))) SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_tz;
INSERT INTO t_tz SELECT number FROM numbers(1000);
CREATE TABLE t_tz64 (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(toString(tuple(x, toDateTime64(0, 3)))) SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_tz64;
INSERT INTO t_tz64 SELECT number FROM numbers(1000);
CREATE TABLE t_tz_dynamic (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(toString(tuple(x, CAST(toDateTime(0), 'Dynamic')))) SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_tz_dynamic;
INSERT INTO t_tz_dynamic SELECT number FROM numbers(1000);
CREATE TABLE t_tz_shared (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(toString(tuple(x, CAST(toDateTime(0), 'Dynamic(max_types=0)')))) SETTINGS index_granularity = 1;
INSERT INTO t_tz_shared SELECT number FROM numbers(1000);
CREATE TABLE t_tz_shared_lambda (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(arrayMap(y -> toString(tuple(y, CAST(toDateTime(0), 'Dynamic(max_types=0)'))), [x])) SETTINGS index_granularity = 1;
INSERT INTO t_tz_shared_lambda SELECT number FROM numbers(1000);
CREATE TABLE t_tz_json (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(toString(tuple(x, CAST(map('a', toDateTime(0)), 'JSON')))) SETTINGS index_granularity = 1;
SYSTEM STOP MERGES t_tz_json;
INSERT INTO t_tz_json SELECT number FROM numbers(1000);
SET session_timezone = 'Asia/Kolkata';
-- Compare with the result without the key: the test is about index analysis, not about the formatting of the time.
SELECT 'pk DateTime in Dynamic, other session_timezone', (SELECT count() FROM t_tz_dynamic WHERE toString(tuple(x, CAST(toDateTime(0), 'Dynamic'))) = '(1,\'1970-01-01 05:30:00\')') = (SELECT count() FROM t_tz_dynamic WHERE toString(tuple(x, CAST(toDateTime(0), 'Dynamic'))) = '(1,\'1970-01-01 05:30:00\')' SETTINGS use_primary_key = 0);
SELECT 'pk DateTime in shared variant of Dynamic, other session_timezone', (SELECT count() FROM t_tz_shared WHERE toString(tuple(x, CAST(toDateTime(0), 'Dynamic(max_types=0)'))) = '(1,\'1970-01-01 05:30:00\')') = (SELECT count() FROM t_tz_shared WHERE toString(tuple(x, CAST(toDateTime(0), 'Dynamic(max_types=0)'))) = '(1,\'1970-01-01 05:30:00\')' SETTINGS use_primary_key = 0);
-- The constant is in the body of a lambda of the key.
-- https://github.com/ClickHouse/ClickHouse/pull/140300#discussion_r4891374854
SELECT 'pk DateTime in shared variant of Dynamic in a lambda, other session_timezone', (SELECT count() FROM t_tz_shared_lambda WHERE arrayMap(y -> toString(tuple(y, CAST(toDateTime(0), 'Dynamic(max_types=0)'))), [x]) = ['(1,\'1970-01-01 05:30:00\')']) = (SELECT count() FROM t_tz_shared_lambda WHERE arrayMap(y -> toString(tuple(y, CAST(toDateTime(0), 'Dynamic(max_types=0)'))), [x]) = ['(1,\'1970-01-01 05:30:00\')'] SETTINGS use_primary_key = 0);
SELECT 'pk DateTime in JSON, other session_timezone', (SELECT count() FROM t_tz_json WHERE toString(tuple(x, CAST(map('a', toDateTime(0)), 'JSON'))) = (SELECT toString(tuple(toUInt64(1), CAST(map('a', toDateTime(0)), 'JSON'))))) = (SELECT count() FROM t_tz_json WHERE toString(tuple(x, CAST(map('a', toDateTime(0)), 'JSON'))) = (SELECT toString(tuple(toUInt64(1), CAST(map('a', toDateTime(0)), 'JSON')))) SETTINGS use_primary_key = 0);
SELECT 'pk DateTime, other session_timezone', (SELECT count() FROM t_tz WHERE toString(tuple(x, toDateTime(0))) = '(1,\'1970-01-01 05:30:00\')') = (SELECT count() FROM t_tz WHERE toString(tuple(x, toDateTime(0))) = '(1,\'1970-01-01 05:30:00\')' SETTINGS use_primary_key = 0);
SELECT 'pk DateTime64, other session_timezone', (SELECT count() FROM t_tz64 WHERE toString(tuple(x, toDateTime64(0, 3))) = '(1,\'1970-01-01 05:30:00.000\')') = (SELECT count() FROM t_tz64 WHERE toString(tuple(x, toDateTime64(0, 3))) = '(1,\'1970-01-01 05:30:00.000\')' SETTINGS use_primary_key = 0);
-- INSERTs and merges compute the key in the time zone of merges, the server one here, whatever the `session_timezone` of the INSERT.
SET session_timezone = '';
SELECT 'pk DateTime, same session_timezone uses key', count() FROM t_tz WHERE toString(tuple(x, toDateTime(0))) = (SELECT toString(tuple(toUInt64(1), toDateTime(0)))) SETTINGS force_primary_key = 1;
DROP TABLE t_tz;
DROP TABLE t_tz64;
DROP TABLE t_tz_dynamic;
DROP TABLE t_tz_json;
DROP TABLE t_tz_shared;
DROP TABLE t_tz_shared_lambda;

-- Every NaN is spelled `nan`, but `cityHash64` reads its payload.
-- https://github.com/ClickHouse/ClickHouse/pull/139025#discussion_r4875035018
CREATE TABLE t_nan (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(cityHash64(x, reinterpretAsFloat32(toUInt32(2143289345)))) SETTINGS index_granularity = 1;
INSERT INTO t_nan SELECT number FROM numbers(1000);
SELECT 'pk Float32 NaN payload', count() FROM t_nan
WHERE cityHash64(x, reinterpretAsFloat32(toUInt32(2143289346))) = cityHash64(toUInt64(1), reinterpretAsFloat32(toUInt32(2143289346)));
SELECT 'pk Float32 same NaN uses key', count() FROM t_nan
WHERE cityHash64(x, reinterpretAsFloat32(toUInt32(2143289345))) = cityHash64(toUInt64(1), reinterpretAsFloat32(toUInt32(2143289345))) SETTINGS force_primary_key = 1;
DROP TABLE t_nan;
CREATE TABLE t_nan (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(cityHash64(x, [reinterpretAsFloat64(toUInt64(9221120237041090561))])) SETTINGS index_granularity = 1;
INSERT INTO t_nan SELECT number FROM numbers(1000);
SELECT 'pk Array(Float64) NaN payload', count() FROM t_nan
WHERE cityHash64(x, [reinterpretAsFloat64(toUInt64(9221120237041090562))]) = cityHash64(toUInt64(1), [reinterpretAsFloat64(toUInt64(9221120237041090562))]);
DROP TABLE t_nan;

-- A NaN in a `Map` inside a `Tuple`.
-- https://github.com/ClickHouse/ClickHouse/pull/139025#discussion_r4875575936
CREATE TABLE t_nan (x UInt64) ENGINE = MergeTree ORDER BY cityHash64(cityHash64(x, tuple(map('a', reinterpretAsFloat32(toUInt32(2143289345)))))) SETTINGS index_granularity = 1;
INSERT INTO t_nan SELECT number FROM numbers(1000);
SELECT 'pk Tuple(Map(String, Float32)) NaN payload', count() FROM t_nan
WHERE cityHash64(x, tuple(map('a', reinterpretAsFloat32(toUInt32(2143289346))))) = cityHash64(toUInt64(1), tuple(map('a', reinterpretAsFloat32(toUInt32(2143289346)))))
SETTINGS enable_named_columns_in_function_tuple = 0;
DROP TABLE t_nan;

-- A `LowCardinality(Nullable(Float64))` constant: its dictionary is a `Nullable(Float64)` column.
CREATE TABLE t_nan (f Float64) ENGINE = MergeTree ORDER BY f SETTINGS index_granularity = 1;
INSERT INTO t_nan SELECT number FROM numbers(1000);
SELECT 'pk LowCardinality(Nullable(Float64)) constant', count() FROM t_nan WHERE f = toLowCardinality(toNullable(1.0));
SELECT 'pk LowCardinality(Nullable(Float64)) NaN', count() FROM t_nan WHERE f = toLowCardinality(toNullable(nan));
DROP TABLE t_nan;

-- A `Float64` or `String` constant of a type with a custom name is not a literal, even if the spelling is the same.
-- https://github.com/ClickHouse/ClickHouse/pull/139025#discussion_r4890333954
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(dynamicType(CAST(tuple(x, CAST(1., 'SimpleAggregateFunction(any, Float64)')), 'Dynamic'))) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(10);
SELECT 'pk SimpleAggregateFunction(any, Float64)', count() FROM t_pk
WHERE dynamicType(CAST(tuple(x, 1.), 'Dynamic')) = 'Tuple(UInt64, Float64)' SETTINGS enable_named_columns_in_function_tuple = 0;
DROP TABLE t_pk;
CREATE TABLE t_pk (x UInt64) ENGINE = MergeTree
ORDER BY cityHash64(dynamicType(CAST(tuple(x, CAST('a', 'SimpleAggregateFunction(any, String)')), 'Dynamic'))) SETTINGS index_granularity = 1;
INSERT INTO t_pk SELECT number FROM numbers(10);
SELECT 'pk SimpleAggregateFunction(any, String)', count() FROM t_pk
WHERE dynamicType(CAST(tuple(x, 'a'), 'Dynamic')) = 'Tuple(UInt64, String)' SETTINGS enable_named_columns_in_function_tuple = 0;
DROP TABLE t_pk;
