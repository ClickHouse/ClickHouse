-- The index analysis converts the String elements of IN (subquery) to the type of a float key. With an inexact conversion it skips rows that match.

DROP TABLE IF EXISTS t_order;
DROP TABLE IF EXISTS t_bloom;
DROP TABLE IF EXISTS t_partition;
DROP TABLE IF EXISTS t_many;
DROP TABLE IF EXISTS t_bloom_nullable;
DROP TABLE IF EXISTS t_bloom_low_cardinality;
DROP TABLE IF EXISTS t_bloom_array;
DROP TABLE IF EXISTS t_bloom_map;
DROP TABLE IF EXISTS t_bloom_tuple;
DROP TABLE IF EXISTS t_bloom_low_cardinality_nullable;
DROP TABLE IF EXISTS t_bloom_nan;
DROP TABLE IF EXISTS t_bloom_key;
DROP TABLE IF EXISTS t_bloom_exact;

CREATE TABLE t_order (f Float64) ENGINE = MergeTree ORDER BY f;
INSERT INTO t_order VALUES (1.6725);
SELECT 'primary key', count() FROM t_order WHERE f IN (SELECT '1.6725') SETTINGS force_primary_key = 1;

CREATE TABLE t_bloom (f Float64, INDEX idx f TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom VALUES (1.6725);
SELECT 'bloom_filter', count() FROM t_bloom WHERE f IN (SELECT '1.6725');
SELECT 'bloom_filter, a set of numbers', count() FROM t_bloom WHERE f IN (SELECT toFloat64(1.6725)) SETTINGS force_data_skipping_indices = 'idx';

CREATE TABLE t_partition (f Float64) ENGINE = MergeTree PARTITION BY f ORDER BY tuple() SETTINGS allow_floating_point_partition_key = 1;
INSERT INTO t_partition VALUES (1.6725), (2.5);
SELECT 'partition key', f FROM t_partition WHERE f IN (SELECT '1.6725') SETTINGS force_index_by_date = 1;

SELECT 'float set', '1.6725' IN (SELECT toFloat64('1.6725'));

CREATE TABLE t_many (f Float64) ENGINE = MergeTree ORDER BY f SETTINGS index_granularity = 1;
INSERT INTO t_many SELECT reinterpretAsFloat64(cityHash64(number)) AS f FROM numbers(2000) WHERE isFinite(f);
SELECT 'floats found by their own text', count() FROM t_many WHERE f IN (SELECT toString(reinterpretAsFloat64(cityHash64(number))) FROM numbers(2000)) SETTINGS force_primary_key = 1;
SELECT 'floats found by their own text', count() FROM t_many WHERE f IN (SELECT toString(reinterpretAsFloat64(cityHash64(number))) FROM numbers(2000)) SETTINGS force_primary_key = 1, precise_float_parsing = 0;
SELECT 'floats', count() FROM t_many;

-- A text of the set that is not a number matches no row of a float column and is not an error. The text nan matches every NaN, whatever its bits are.
SELECT 'bloom_filter, not a number', '.', count() FROM t_bloom WHERE f IN (SELECT '.');
SELECT 'bloom_filter, not a number', 'e5', count() FROM t_bloom WHERE f IN (SELECT 'e5');
SELECT 'bloom_filter, not a number', '1e+', count() FROM t_bloom WHERE f IN (SELECT '1e+');
SELECT 'bloom_filter, not a number', 'abc', count() FROM t_bloom WHERE f IN (SELECT 'abc');
SELECT 'bloom_filter, a number and not a number', count() FROM t_bloom WHERE f IN (SELECT arrayJoin(['1.6725', 'e5']));
SELECT 'bloom_filter, a number and not a number', count() FROM t_bloom WHERE f IN (SELECT arrayJoin(['1.6725', 'e5'])) SETTINGS precise_float_parsing = 0;
SELECT 'bloom_filter, not a number in a Variant', count() FROM t_bloom WHERE f IN (SELECT 'e5'::Variant(Float64, String));

CREATE TABLE t_bloom_nullable (f Nullable(Float64), INDEX idx f TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom_nullable VALUES (1.6725);
SELECT 'Nullable, a number and not a number', count() FROM t_bloom_nullable WHERE f IN (SELECT arrayJoin(['1.6725', 'e5']));
SELECT 'Nullable', count() FROM t_bloom_nullable WHERE f IN (SELECT '1.6725');

SET allow_suspicious_low_cardinality_types = 1;
CREATE TABLE t_bloom_low_cardinality (f LowCardinality(Float64), INDEX idx f TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom_low_cardinality VALUES (1.6725);
SELECT 'LowCardinality, a number and not a number', count() FROM t_bloom_low_cardinality WHERE f IN (SELECT arrayJoin(['1.6725', 'e5']));
SELECT 'LowCardinality', count() FROM t_bloom_low_cardinality WHERE f IN (SELECT '1.6725');

CREATE TABLE t_bloom_low_cardinality_nullable (f LowCardinality(Nullable(Float64)), INDEX idx f TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom_low_cardinality_nullable VALUES (1.6725);
SELECT 'LowCardinality(Nullable), a number and not a number', count() FROM t_bloom_low_cardinality_nullable WHERE f IN (SELECT arrayJoin(['1.6725', 'e5']));

CREATE TABLE t_bloom_array (a Array(Float64), INDEX idx a TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom_array VALUES ([1.6725]);
SELECT 'Array, not a number', count() FROM t_bloom_array WHERE a IN (SELECT ['e5']);
SELECT 'Array as a text, not an array', count() FROM t_bloom_array WHERE a IN (SELECT 'abc');
SELECT 'Array as a text', count() FROM t_bloom_array WHERE a IN (SELECT '[1.6725]');

CREATE TABLE t_bloom_map (m Map(String, Float64), INDEX idx mapValues(m) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom_map VALUES ({'k': 1.6725});
SELECT 'mapValues, not a number', count() FROM t_bloom_map WHERE m['k'] IN (SELECT 'e5');
SELECT 'mapValues', count() FROM t_bloom_map WHERE m['k'] IN (SELECT '1.6725');

CREATE TABLE t_bloom_tuple (k UInt64, f Float64, INDEX idx (k, f) TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom_tuple VALUES (1, 1.6725);
SELECT 'tuple, not a number', count() FROM t_bloom_tuple WHERE (k, f) IN (SELECT 1, 'e5');

CREATE TABLE t_bloom_key (k UInt64, f Nullable(Float64), INDEX idx f TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_bloom_key VALUES (1, 1.6725);
SELECT 'FixedString, not a number', count() FROM t_bloom_key WHERE k = 2 AND f IN (SELECT toFixedString('e5', 2));

CREATE TABLE t_bloom_nan
(
    f Float64, f32 Float32, n Nullable(Float64), a Array(Float64), m Map(String, Float64),
    INDEX idx_f f TYPE bloom_filter GRANULARITY 1,
    INDEX idx_f32 f32 TYPE bloom_filter GRANULARITY 1,
    INDEX idx_n n TYPE bloom_filter GRANULARITY 1,
    INDEX idx_a a TYPE bloom_filter GRANULARITY 1,
    INDEX idx_m mapValues(m) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_bloom_nan
WITH reinterpretAsFloat64(9221120237041090561) AS x, reinterpretAsFloat32(toUInt32(2143289345)) AS x32
SELECT x, x32, x, [x], map('k', x);
SELECT 'nan, Float64', count() FROM t_bloom_nan WHERE f IN (SELECT 'nan');
SELECT 'nan, Float32', count() FROM t_bloom_nan WHERE f32 IN (SELECT 'nan');
SELECT 'nan, Nullable', count() FROM t_bloom_nan WHERE n IN (SELECT 'nan');
SELECT 'nan, Array', count() FROM t_bloom_nan WHERE a IN (SELECT ['nan']);
SELECT 'nan, Array as a text', count() FROM t_bloom_nan WHERE a IN (SELECT '[nan]');
SELECT 'nan, mapValues', count() FROM t_bloom_nan WHERE m['k'] IN (SELECT 'nan');

CREATE TABLE t_bloom_exact (f Float64, INDEX idx f TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_bloom_exact VALUES (1), (1.6725), (2.5);
SELECT 'a set of integers', count() FROM t_bloom_exact WHERE f IN (SELECT toUInt8(1)) SETTINGS force_data_skipping_indices = 'idx';
-- Several floats match one value of a set of Decimal or Bool.
SELECT 'Decimal', f FROM t_bloom_exact WHERE f IN (SELECT toDecimal32('1.67', 2));
SELECT 'Decimal, Array', count() FROM t_bloom_array WHERE a IN (SELECT [toDecimal32('1.67', 2)]);
SELECT 'Bool', count() FROM t_bloom_exact WHERE f IN (SELECT true);
SELECT 'SimpleAggregateFunction of Bool', count() FROM t_bloom_exact WHERE f IN (SELECT anySimpleState(true));
SELECT 'SimpleAggregateFunction of Bool, Array', count() FROM t_bloom_array WHERE a IN (SELECT [anySimpleState(true)]);
SELECT 'SimpleAggregateFunction of Bool, mapValues', count() FROM t_bloom_map WHERE m['k'] IN (SELECT anySimpleState(true));

DROP TABLE t_order;
DROP TABLE t_bloom;
DROP TABLE t_partition;
DROP TABLE t_many;
DROP TABLE t_bloom_nullable;
DROP TABLE t_bloom_low_cardinality;
DROP TABLE t_bloom_array;
DROP TABLE t_bloom_map;
DROP TABLE t_bloom_tuple;
DROP TABLE t_bloom_low_cardinality_nullable;
DROP TABLE t_bloom_key;
DROP TABLE t_bloom_nan;
DROP TABLE t_bloom_exact;
