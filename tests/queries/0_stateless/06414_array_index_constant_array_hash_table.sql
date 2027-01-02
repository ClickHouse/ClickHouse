-- indexOf, countEqual and has with a constant array and a non-constant value look the value up in a hash table of the elements.
-- The results must be the same as comparing the value with each element.

SET optimize_rewrite_has_to_in = 0;

DROP TABLE IF EXISTS needles;
CREATE TABLE needles
(
    n UInt8, s String,
    u8 Nullable(UInt8), u16 Nullable(UInt16), u32 Nullable(UInt32), u64 Nullable(UInt64),
    i8 Nullable(Int8), i16 Nullable(Int16), i32 Nullable(Int32), i64 Nullable(Int64),
    f32 Nullable(Float32), f64 Nullable(Float64)
) ENGINE = Memory;

INSERT INTO needles SELECT number, s,
    accurateCastOrNull(s, 'UInt8'), accurateCastOrNull(s, 'UInt16'), accurateCastOrNull(s, 'UInt32'), accurateCastOrNull(s, 'UInt64'),
    accurateCastOrNull(s, 'Int8'), accurateCastOrNull(s, 'Int16'), accurateCastOrNull(s, 'Int32'), accurateCastOrNull(s, 'Int64'),
    accurateCastOrNull(s, 'Float32'), accurateCastOrNull(s, 'Float64')
FROM (SELECT number, ['-inf', '-9223372036854775808', '-129', '-128', '-1.5', '-1', '-0', '0', '0.1', '0.5', '1', '1.5', '2', '127', '128',
    '255', '256', '65535', '16777216', '16777217', '4294967295', '9007199254740992', '9007199254740993', '9223372036854775807',
    '9223372036854775808', '18446744073709551615', '1e30', 'inf', 'nan'][number + 1] AS s FROM numbers(29));

-- Elements of each field type (UInt64, Int64, Float64, and Float32 widened to Float64) searched with every native number type:
-- out of range, inexact, -0, infinities, NaN and duplicates. Values that a type can't hold are replaced by 2, which no array has.
SELECT 'UInt64 elements';
WITH CAST([0, 1, 1, 127, 128, 255, 256, 65535, 4294967295, 9007199254740993, 9223372036854775808, 18446744073709551615] AS Array(UInt64)) AS arr
SELECT s, indexOf(arr, ifNull(u8, 2)), indexOf(arr, ifNull(u16, 2)), indexOf(arr, ifNull(u32, 2)), indexOf(arr, ifNull(u64, 2)),
    indexOf(arr, ifNull(i8, 2)), indexOf(arr, ifNull(i16, 2)), indexOf(arr, ifNull(i32, 2)), indexOf(arr, ifNull(i64, 2)),
    indexOf(arr, ifNull(f32, 2)), indexOf(arr, ifNull(f64, 2)), countEqual(arr, ifNull(u64, 2)), countEqual(arr, ifNull(f64, 2))
FROM needles ORDER BY n;

SELECT 'Int64 elements';
WITH CAST([-9223372036854775808, -129, -128, -1, -1, 0, 127, 16777217, 9007199254740993, 9223372036854775807] AS Array(Int64)) AS arr
SELECT s, indexOf(arr, ifNull(u8, 2)), indexOf(arr, ifNull(u16, 2)), indexOf(arr, ifNull(u32, 2)), indexOf(arr, ifNull(u64, 2)),
    indexOf(arr, ifNull(i8, 2)), indexOf(arr, ifNull(i16, 2)), indexOf(arr, ifNull(i32, 2)), indexOf(arr, ifNull(i64, 2)),
    indexOf(arr, ifNull(f32, 2)), indexOf(arr, ifNull(f64, 2)), countEqual(arr, ifNull(i64, 2)), countEqual(arr, ifNull(f64, 2))
FROM needles ORDER BY n;

SELECT 'Float64 elements';
WITH CAST([-inf, -1.5, -1, -0., 0, 0.1, 0.5, 1, 1, 255, 256, 16777217, 9007199254740992, 9223372036854775807, 1e30, inf, nan] AS Array(Float64)) AS arr
SELECT s, indexOf(arr, ifNull(u8, 2)), indexOf(arr, ifNull(u16, 2)), indexOf(arr, ifNull(u32, 2)), indexOf(arr, ifNull(u64, 2)),
    indexOf(arr, ifNull(i8, 2)), indexOf(arr, ifNull(i16, 2)), indexOf(arr, ifNull(i32, 2)), indexOf(arr, ifNull(i64, 2)),
    indexOf(arr, ifNull(f32, 2)), indexOf(arr, ifNull(f64, 2)), countEqual(arr, ifNull(i64, 2)), countEqual(arr, ifNull(f64, 2))
FROM needles ORDER BY n;

SELECT 'Float32 elements';
WITH CAST([-0., 0.1, 1.5, 16777216, 16777217, nan, inf] AS Array(Float32)) AS arr
SELECT s, indexOf(arr, ifNull(u8, 2)), indexOf(arr, ifNull(u16, 2)), indexOf(arr, ifNull(u32, 2)), indexOf(arr, ifNull(u64, 2)),
    indexOf(arr, ifNull(i8, 2)), indexOf(arr, ifNull(i16, 2)), indexOf(arr, ifNull(i32, 2)), indexOf(arr, ifNull(i64, 2)),
    indexOf(arr, ifNull(f32, 2)), indexOf(arr, ifNull(f64, 2)), countEqual(arr, ifNull(f32, 2)), has(arr, ifNull(f64, 2))
FROM needles ORDER BY n;

-- Nullable values with and without NULL elements.
SELECT 'Nullable';
SELECT s, indexOf([NULL, 1, NULL, 2, 2, 0], u8), countEqual([NULL, 1, NULL, 2, 2, 0], i64), has([NULL, 1., -0.], f32),
    indexOf([1, 2, 0], u64), countEqual([1, 2, 0], f64), has(CAST([NULL] AS Array(Nullable(Int8))), i8), indexOf(CAST([] AS Array(UInt8)), u8)
FROM needles ORDER BY n;

-- Strings, LowCardinality, the empty string and NULL.
SELECT 'String';
SELECT s, indexOf(['1', '', '0', '1', 'nan', '-0'], s), countEqual(['1', '', '0', '1'], s), has(['1', NULL, '0'], nullIf(s, '1')),
    indexOf([NULL, '1', NULL], nullIf(s, '1')), countEqual([NULL, '1', NULL], nullIf(s, '1')), notHas(['0', '1'], toLowCardinality(s)),
    indexOf(['', 'x'], if(n % 2 = 0, s, ''))
FROM needles ORDER BY n;

-- Map functions with a constant map, and a constant array of long strings.
SELECT 'Maps and long strings';
SELECT s, mapContainsKey(map('1', 1, '', 2), s), mapContainsValue(map('a', 1, 'b', 255), ifNull(u8, 2)),
    indexOf(['1', '2', '3', '4', '5', '6', repeat('x', 100)], if(n % 3 = 0, s, repeat('x', 99 + n % 3))), indexOf(['1', repeat('x', 100)], s)
FROM needles ORDER BY n;

-- Arrays that keep comparing each element: FixedString, Enum by name, and String with numbers.
SELECT 'Other types';
SELECT s, indexOf(CAST(['1', '0'] AS Array(FixedString(1))), s), indexOf(CAST(['a', 'b'] AS Array(Enum8('a' = 1, 'b' = 2))), if(n % 2 = 0, 'a', 'b')),
    indexOf(CAST(['1', 1] AS Array(Dynamic)), ifNull(u64, 2)), indexOf(CAST([2, '1'] AS Array(Dynamic)), toString(n % 3)), indexOf(CAST(['a', 0] AS Array(Dynamic)), ifNull(u64, 2))
FROM needles ORDER BY n SETTINGS use_variant_as_common_type = 1;

-- Dates, enums and a short-circuited argument.
SELECT 'Dates and enums';
SELECT n, indexOf([toDate('2024-01-02'), toDate('2024-01-04')], toDate('2024-01-01') + n), indexOf([toDateTime('2024-01-01 00:00:02', 'UTC')], toDateTime('2024-01-01 00:00:00', 'UTC') + n),
    indexOf(CAST(['b', 'a'] AS Array(Enum16('a' = 1, 'b' = 1000))), CAST(if(n % 2 = 0, 'a', 'b') AS Enum16('a' = 1, 'b' = 1000))),
    if(n % 3 = 0, indexOf([3, 6, 9], n), 0)
FROM needles WHERE n < 10 ORDER BY n;

-- Many elements and rows.
SELECT 'Large';
SELECT sum(indexOf(range(0, 7000, 7), number % 10000)), sum(countEqual(arrayMap(x -> x % 100, range(1000)), number % 200)),
    sum(indexOf(arrayMap(x -> toString(x * 7), range(1000)), toString(number % 10000))), sum(has(arrayMap(x -> x / 2, range(1000)), number / 4))
FROM numbers(100000);

DROP TABLE needles;
