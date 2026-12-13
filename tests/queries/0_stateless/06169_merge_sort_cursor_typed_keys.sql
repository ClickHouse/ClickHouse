-- Merges of sorted streams compare the key columns of integer and floating point types and of `LowCardinality` types
-- directly. Check the order and the grouping of equal keys with signed and unsigned types, NaN, infinities, NULL,
-- `LowCardinality(Nullable(String))` and a descending direction.

SET max_threads = 1;
SET optimize_read_in_order = 1;
SET optimize_on_insert = 1;

DROP TABLE IF EXISTS t_sort_cursor_typed;

CREATE TABLE t_sort_cursor_typed (a Int8, b Float64, c UInt16, d Int64, e Float32, n Nullable(Int32), v UInt64)
    ENGINE = ReplacingMergeTree(v) ORDER BY (a, b, c, d, e, n) SETTINGS allow_nullable_key = 1, index_granularity = 8;

SYSTEM STOP MERGES t_sort_cursor_typed;

INSERT INTO t_sort_cursor_typed SELECT
    toInt8(number % 5) - 2,
    [nan, -inf, -1.5, 0, 2.25, inf][number % 6 + 1],
    toUInt16(intDiv(number, 6) % 3) * 30000,
    if(number % 4 = 0, -9223372036854775807, toInt64(number % 3) - 1),
    [toFloat32(nan), toFloat32(-1), toFloat32(1)][intDiv(number, 18) % 3 + 1],
    if(number % 7 = 0, NULL, toInt32(intDiv(number, 3) % 2) - 1),
    number
FROM numbers(200);

INSERT INTO t_sort_cursor_typed SELECT
    toInt8(number % 5) - 2,
    [nan, -inf, -1.5, 0, 2.25, inf][number % 6 + 1],
    toUInt16(intDiv(number, 6) % 3) * 30000,
    if(number % 4 = 0, -9223372036854775807, toInt64(number % 3) - 1),
    [toFloat32(nan), toFloat32(-1), toFloat32(1)][intDiv(number, 18) % 3 + 1],
    if(number % 7 = 0, NULL, toInt32(intDiv(number, 3) % 2) - 1),
    number + 1000
FROM numbers(50, 200);

INSERT INTO t_sort_cursor_typed SELECT
    toInt8(-128 + number % 2 * 255),
    [-inf, inf][number % 2 + 1],
    toUInt16(65535 * (number % 2)),
    if(number % 2 = 0, -9223372036854775807 - 1, 9223372036854775807),
    toFloat32(number % 2),
    NULL,
    number + 2000
FROM numbers(4);

SELECT 'final', count(), sum(cityHash64(toString((a, b, c, d, e, n, v))))
FROM (SELECT * FROM t_sort_cursor_typed FINAL SETTINGS split_parts_ranges_into_intersecting_and_non_intersecting_final = 0, split_intersecting_parts_ranges_into_layers_final = 0, enable_vertical_final = 0);

SELECT 'final rows';
SELECT a, b, c, d, e, n, v FROM t_sort_cursor_typed FINAL ORDER BY a, b, c, d, e, n LIMIT 12;

SELECT 'in order';
SELECT a, b, c, d, e, n, v FROM t_sort_cursor_typed ORDER BY a, b, c, d, e, n, v LIMIT 10 OFFSET 100;

SELECT 'descending';
SELECT a, b, c, n, v FROM t_sort_cursor_typed ORDER BY a DESC, b DESC, c, n NULLS FIRST, v LIMIT 10 OFFSET 50;

SELECT 'order hash', sum(cityHash64(toString((a, b, c, d, e, n, v))) * (rowNumberInAllBlocks() + 1))
FROM (SELECT * FROM t_sort_cursor_typed ORDER BY a, b, c, d, e, n, v);

DROP TABLE t_sort_cursor_typed;

DROP TABLE IF EXISTS t_sort_cursor_lc;

CREATE TABLE t_sort_cursor_lc (s LowCardinality(String), ns LowCardinality(Nullable(String)), k UInt8, v UInt64)
    ENGINE = ReplacingMergeTree(v) ORDER BY (s, ns, k) SETTINGS allow_nullable_key = 1, index_granularity = 8;

SYSTEM STOP MERGES t_sort_cursor_lc;

INSERT INTO t_sort_cursor_lc SELECT
    ['', 'a', 'ab', 'b', 'zz'][number % 5 + 1],
    if(number % 4 = 0, NULL, ['', 'x', 'y'][number % 3 + 1]),
    number % 3,
    number
FROM numbers(120);

INSERT INTO t_sort_cursor_lc SELECT
    ['a', 'aa', 'b', 'c'][number % 4 + 1],
    if(number % 5 = 0, NULL, ['x', 'z'][number % 2 + 1]),
    number % 2,
    number + 1000
FROM numbers(100);

INSERT INTO t_sort_cursor_lc SELECT
    ['', 'zz'][number % 2 + 1],
    if(number % 2 = 0, NULL, ''),
    0,
    number + 2000
FROM numbers(6);

SELECT 'lc final', count(), sum(cityHash64(toString((s, ns, k, v))))
FROM (SELECT * FROM t_sort_cursor_lc FINAL SETTINGS split_parts_ranges_into_intersecting_and_non_intersecting_final = 0, split_intersecting_parts_ranges_into_layers_final = 0, enable_vertical_final = 0);

SELECT 'lc final rows';
SELECT s, ns, k, v FROM t_sort_cursor_lc FINAL ORDER BY s, ns, k LIMIT 15;

SELECT 'lc in order', sum(cityHash64(toString((s, ns, k, v))) * (rowNumberInAllBlocks() + 1))
FROM (SELECT * FROM t_sort_cursor_lc ORDER BY s, ns, k, v);

SELECT 'lc descending';
SELECT s, ns, k, v FROM t_sort_cursor_lc ORDER BY s DESC, ns DESC NULLS FIRST, k, v LIMIT 12 OFFSET 20;

DROP TABLE t_sort_cursor_lc;
