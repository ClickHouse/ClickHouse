-- https://github.com/ClickHouse/ClickHouse/issues/138610
-- `has` and the other functions of `arrayIndex.h` compare two `DateTime64` of different scales exactly, as `equals` does.
-- The common type of such a pair is the finer scale, and the cast to it saturates a value that the finer scale cannot hold:
-- `2299-12-31` became the largest `DateTime64(9)`, which may be the value searched for.

SET session_timezone = 'UTC';

SELECT 'issue';
WITH
    toDateTime64('2299-12-31 00:00:00', 0, 'UTC') AS a,
    toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC') AS b
SELECT has([a], b), has(materialize([a]), b), a = b,
       has([[a]], [b]), has(materialize([[a]]), [b]);

SELECT 'coarser needle, finer array';
WITH
    toDateTime64('2299-12-31 00:00:00', 0, 'UTC') AS a,
    toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC') AS b
SELECT has([b], a), has(materialize([b]), a), b = a,
       has([[b]], [a]), has(materialize([[b]]), [a]);

SELECT 'equal instants in different scales';
WITH
    toDateTime64('2000-01-01 00:00:01', 0, 'UTC') AS s0,
    toDateTime64('2000-01-01 00:00:01', 9, 'UTC') AS s9,
    toDateTime64('1950-06-15 12:00:00.5', 1, 'UTC') AS p1,
    toDateTime64('1950-06-15 12:00:00.5', 9, 'UTC') AS p9,
    toDateTime64('1950-06-15 12:00:00', 0, 'UTC') AS p0
SELECT has([s0], s9), has(materialize([s0]), s9), has([s9], s0), has(materialize([s9]), s0),
       has([p1], p9), has(materialize([p1]), p9), has([p0], p9), has(materialize([p0]), p9), p0 = p9,
       indexOf(materialize([p0, p1]), p9), indexOf(materialize([p9, p0]), p1);

SELECT 'Nullable';
WITH
    toDateTime64('2299-12-31 00:00:00', 0, 'UTC') AS a,
    toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC') AS b
SELECT has([toNullable(a), NULL], b), has(materialize([toNullable(a), NULL]), b),
       has([a], toNullable(b)), has(materialize([a]), toNullable(b)),
       has([toNullable(a), NULL], toNullable(b)), has(materialize([toNullable(a), NULL]), toNullable(b)),
       indexOf([a, NULL], CAST(NULL, 'Nullable(DateTime64(9, \'UTC\'))')),
       indexOf(materialize([a, NULL]), CAST(NULL, 'Nullable(DateTime64(9, \'UTC\'))'));

SELECT 'Tuple, Array and Map elements';
WITH
    toDateTime64('2299-12-31 00:00:00', 0, 'UTC') AS a,
    toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC') AS b,
    toDateTime64('2000-01-01 00:00:01', 0, 'UTC') AS s0,
    toDateTime64('2000-01-01 00:00:01', 9, 'UTC') AS s9
SELECT has([tuple(a, 1)], tuple(b, 1)), has(materialize([tuple(a, 1)]), tuple(b, 1)),
       has([tuple(s0, 1)], tuple(s9, 1)), has(materialize([tuple(s0, 1)]), tuple(s9, 1)),
       has([[a, s0]], [b, s9]), has(materialize([[a, s0]]), [b, s9]),
       has([[s0]], [s9]), has(materialize([[s0]]), [s9]),
       has([[toNullable(a)]], [b]), has(materialize([[toNullable(a)]]), [b]),
       has([map(1, a)], map(1, b)), has(materialize([map(1, a)]), map(1, b)),
       has([map(a, 1)], map(b, 1)), has(materialize([map(a, 1)]), map(b, 1)),
       has([map(s0, 1)], map(s9, 1)), has(materialize([map(s0, 1)]), map(s9, 1)),
       has([tuple([a], 'x')], tuple([b], 'x')), has(materialize([tuple([a], 'x')]), tuple([b], 'x'));

SELECT 'the other functions';
WITH
    toDateTime64('2299-12-31 00:00:00', 0, 'UTC') AS a,
    toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC') AS b,
    toDateTime64('2000-01-01 00:00:01', 0, 'UTC') AS s0,
    toDateTime64('2000-01-01 00:00:01', 9, 'UTC') AS s9
SELECT notHas([a], b), notHas(materialize([a]), b),
       indexOf([s0, a], b), indexOf(materialize([s0, a]), b), indexOf(materialize([a, s0]), s9),
       countEqual([a, a, s0], b), countEqual(materialize([a, a, s0]), b), countEqual(materialize([s0, a, s0]), s9),
       indexOfAssumeSorted([s0, a], b), indexOfAssumeSorted(materialize([s0, a]), b), indexOfAssumeSorted(materialize([s0, a]), s9),
       mapContainsValue(map(1, a), b), mapContainsValue(materialize(map(1, a)), b), mapContainsValue(materialize(map(1, s0)), s9),
       mapContainsKey(map(a, 1), b), mapContainsKey(materialize(map(a, 1)), b), mapContainsKey(materialize(map(s0, 1)), s9);

SELECT 'arrayExists';
WITH
    toDateTime64('2299-12-31 00:00:00', 0, 'UTC') AS a,
    toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC') AS b
SELECT arrayExists(x -> x = b, [a]), arrayExists(x -> x = b, materialize([a]))
SETTINGS optimize_rewrite_array_exists_to_has = 1;

DROP TABLE IF EXISTS t_has_dt64;
CREATE TABLE t_has_dt64
(
    id UInt8,
    arr Array(DateTime64(0, 'UTC')),
    needle DateTime64(9, 'UTC'),
    arr_n Array(Nullable(DateTime64(0, 'UTC'))),
    needle_n Nullable(DateTime64(9, 'UTC')),
    arr_t Array(Tuple(DateTime64(0, 'UTC'), String)),
    INDEX idx_arr arr TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_has_dt64 VALUES
    (1, ['2299-12-31 00:00:00'], '2262-04-11 23:47:16.854775807', ['2299-12-31 00:00:00'], '2262-04-11 23:47:16.854775807', [('2299-12-31 00:00:00', 'a')]),
    (2, [], '2262-04-11 23:47:16.854775807', [], NULL, []),
    (3, ['2000-01-01 00:00:00', '2299-12-31 00:00:00', '2000-01-01 00:00:00'], '2000-01-01 00:00:00', [NULL, '2000-01-01 00:00:00'], '2000-01-01 00:00:00', [('2000-01-01 00:00:00', 'a')]),
    (4, ['1950-06-15 12:00:00', '2299-12-31 00:00:00'], '1950-06-15 12:00:00.000000001', ['1950-06-15 12:00:00', NULL], NULL, [('1950-06-15 12:00:00', 'a')]),
    (5, ['1950-06-15 12:00:00'], '1950-06-15 12:00:00', ['2299-12-31 00:00:00'], '2262-04-11 23:47:16.854775807', [('2299-12-31 00:00:00', 'a')]);

SELECT 'needle differs per row';
SELECT id, has(arr, needle), notHas(arr, needle), indexOf(arr, needle), countEqual(arr, needle),
       has(arr_n, needle_n), indexOf(arr_n, needle_n),
       has(arr_t, (needle, 'a')),
       has([toDateTime64('2299-12-31 00:00:00', 0, 'UTC'), toDateTime64('1950-06-15 12:00:00', 0, 'UTC')], needle)
FROM t_has_dt64 ORDER BY id;

SELECT 'same as equals';
SELECT id,
       has(arr, needle) = arrayExists(x -> x = needle, arr),
       indexOf(arr, needle) = arrayFirstIndex(x -> x = needle, arr),
       countEqual(arr, needle) = arrayCount(x -> x = needle, arr),
       has(arr_t, (needle, 'a')) = arrayExists(x -> x = (needle, 'a'), arr_t)
FROM t_has_dt64 ORDER BY id
SETTINGS optimize_rewrite_array_exists_to_has = 0;

SELECT 'bloom filter index';
SELECT count() FROM t_has_dt64 WHERE has(arr, toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC'));
SELECT count() FROM t_has_dt64 WHERE has(arr, toDateTime64('2262-04-11 23:47:16.854775807', 9, 'UTC')) SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_has_dt64 WHERE has(arr, toDateTime64('2000-01-01 00:00:00', 9, 'UTC'));
SELECT count() FROM t_has_dt64 WHERE has(arr, toDateTime64('2000-01-01 00:00:00', 9, 'UTC')) SETTINGS use_skip_indexes = 0;

DROP TABLE t_has_dt64;
