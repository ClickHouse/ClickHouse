-- The comparison of arrays of tuples with a `FixedString` field takes a field of the tuples only for the element pairs
-- that the previous fields did not decide: a large field after a deciding one is not copied.

DROP TABLE IF EXISTS t_array_tuple_large;
CREATE TABLE t_array_tuple_large (a Array(Tuple(FixedString(1), String))) ENGINE = Memory;
INSERT INTO t_array_tuple_large
SELECT [tuple(toFixedString(toString(number % 10), 1), concat(toString(number), repeat('x', 1000000)))]
FROM numbers(60)
SETTINGS max_memory_usage = 1000000000, max_block_size = 60;

SELECT countIf(a = [tuple('a', '')]) FROM t_array_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;
SELECT countIf(a < [tuple('a', '')]) FROM t_array_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;
SELECT countIf(a > [tuple('5', '')]) FROM t_array_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;

DROP TABLE t_array_tuple_large;

-- The same for a large field inside a nested tuple of the same type on both sides.
DROP TABLE IF EXISTS t_array_nested_tuple_large;
CREATE TABLE t_array_nested_tuple_large (a Array(Tuple(FixedString(1), Tuple(UInt8, String)))) ENGINE = Memory;
INSERT INTO t_array_nested_tuple_large
SELECT [tuple(toFixedString('a', 1), tuple(toUInt8(number % 2), concat(toString(number), repeat('x', 1000000))))]
FROM numbers(60)
SETTINGS max_memory_usage = 1000000000, max_block_size = 60;

SELECT countIf(a = [tuple('a', tuple(toUInt8(2), ''))]) FROM t_array_nested_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;
SELECT countIf(a < [tuple('a', tuple(toUInt8(1), ''))]) FROM t_array_nested_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;
SELECT countIf(a > [tuple('a', tuple(toUInt8(0), 'zz'))]) FROM t_array_nested_tuple_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;

DROP TABLE t_array_nested_tuple_large;

-- The same for a large nested array of the same type on both sides, which its length alone decides.
DROP TABLE IF EXISTS t_array_nested_array_large;
CREATE TABLE t_array_nested_array_large (a Array(Tuple(FixedString(1), Array(String)))) ENGINE = Memory;
INSERT INTO t_array_nested_array_large
SELECT [tuple(toFixedString('a', 1), [concat(toString(number), repeat('x', 1000000))])]
FROM numbers(60)
SETTINGS max_memory_usage = 1000000000, max_block_size = 60;

SELECT countIf(a = [tuple('a', CAST([], 'Array(String)'))]) FROM t_array_nested_array_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;
SELECT countIf(a < [tuple('a', CAST([], 'Array(String)'))]) FROM t_array_nested_array_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;
SELECT countIf(a > [tuple('a', CAST([], 'Array(String)'))]) FROM t_array_nested_array_large SETTINGS max_memory_usage = 50000000, max_block_size = 60;

DROP TABLE t_array_nested_array_large;

SELECT number,
    [tuple(toFixedString(toString(number % 3), 1), toString(number))] < [tuple('1', 'z')],
    [tuple(toFixedString(toString(number % 3), 1), toString(number))] < materialize([tuple('1', 'z')]),
    [tuple(toLowCardinality(toFixedString(toString(number % 3), 1)), toLowCardinality(toString(number)))] < materialize([tuple('1', 'z')]),
    [tuple(toFixedString(toString(number % 3), 1), toString(number))] = materialize([tuple('1', toString(number))])
FROM numbers(6)
ORDER BY number;

SELECT number,
    [tuple(toFixedString(toString(number % 3), 1), tuple(toUInt8(number % 2), toString(number)))] < [tuple('1', tuple(toUInt8(1), '3'))],
    [tuple(toFixedString(toString(number % 3), 1), tuple(toUInt8(number % 2), toString(number)))] < materialize([tuple('1', tuple(toUInt8(1), '3'))]),
    [tuple(toFixedString(toString(number % 3), 1), tuple(toUInt8(number % 2), toString(number)))] = materialize([tuple('1', tuple(toUInt8(1), toString(number)))])
FROM numbers(6)
ORDER BY number;

SELECT number,
    [tuple(toFixedString(toString(number % 3), 1), [toString(number)])] < [tuple('1', ['3'])],
    [tuple(toFixedString(toString(number % 3), 1), [toString(number)])] < materialize([tuple('1', ['3'])]),
    [tuple(toFixedString(toString(number % 3), 1), [toString(number)])] = materialize([tuple('1', [toString(number)])]),
    [tuple(toFixedString(toString(number % 3), 1), [toString(number)])] < materialize([tuple('1', [toNullable('3')])]),
    [tuple(toFixedString(toString(number % 3), 1), [toLowCardinality(toString(number))])] < materialize([tuple('1', ['3'])])
FROM numbers(6)
ORDER BY number;

-- A nested array of tuples is compared at the positions of its elements: the large second field is not copied
-- when the first field decides.
DROP TABLE IF EXISTS t_array_array_tuple_large;
CREATE TABLE t_array_array_tuple_large (a Array(Array(Tuple(FixedString(1), String)))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_array_array_tuple_large
SELECT [[tuple(toFixedString('a', 1), concat(toString(number), repeat('x', 1000000)))]]
FROM numbers(60)
SETTINGS max_memory_usage = 1000000000, max_block_size = 60;
SELECT countIf(a = [[tuple('b', '')]]), countIf(a < [[tuple('b', '')]]), countIf(a > [[tuple('a', '')]]), countIf(a = materialize([[tuple('b', '')]]))
FROM t_array_array_tuple_large
SETTINGS max_memory_usage = 50000000, max_block_size = 60;
DROP TABLE t_array_array_tuple_large;

SELECT number,
    [[tuple(toFixedString(toString(number % 3), 1), toString(number))], []] < [[tuple('1', '3')], []],
    [[tuple(toFixedString(toString(number % 3), 1), toString(number))], []] < materialize([[tuple('1', '3')]]),
    [[tuple(toFixedString(toString(number % 3), 1), toString(number)), tuple('2', '')]] = materialize([[tuple('1', toString(number)), tuple('2', '')]]),
    [[tuple(toFixedString(toString(number % 3), 1), toString(number))]] > materialize([[tuple('1', '3')], [tuple('0', '')]])
FROM numbers(6)
ORDER BY number;

-- An unchanged nested `Array(String)` compared with an `Array(Nullable(String))` is compared at the positions of its
-- elements, without copying the large strings first.
DROP TABLE IF EXISTS t_array_tuple_nullable_wrapper;
CREATE TABLE t_array_tuple_nullable_wrapper (a Array(Tuple(FixedString(1), Array(String)))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_array_tuple_nullable_wrapper
SELECT [tuple(toFixedString('a', 1), [concat(toString(number), repeat('x', 1000000))])]
FROM numbers(60)
SETTINGS max_memory_usage = 1000000000, max_block_size = 60;
SELECT
    countIf(a = [tuple('a', CAST([NULL], 'Array(Nullable(String))'))]),
    countIf(a < [tuple('a', CAST([NULL], 'Array(Nullable(String))'))]),
    countIf(a > materialize([tuple('a', CAST([NULL], 'Array(Nullable(String))'))])),
    countIf(a < materialize([tuple('a', CAST(['1', NULL], 'Array(Nullable(String))'))]))
FROM t_array_tuple_nullable_wrapper
SETTINGS max_memory_usage = 50000000, max_block_size = 60;
DROP TABLE t_array_tuple_nullable_wrapper;

-- A `UInt8` field compared with a `Bool` field is converted to `Bool`, as in the cast of the whole array.
SELECT
    [tuple(toFixedString('a', 1), true)] = materialize([tuple(CAST('a' AS Enum8('a' = 1)), toUInt8(2))]),
    [tuple(toFixedString('a', 1), [true])] = materialize([tuple(CAST('a' AS Enum8('a' = 1)), [toUInt8(2)])]),
    [tuple(toFixedString('a', 1), true)] = [tuple(CAST('a' AS Enum8('a' = 1)), toUInt8(2))];
