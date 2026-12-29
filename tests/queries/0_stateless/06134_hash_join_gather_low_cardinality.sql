-- The hash join gathers the `LowCardinality` columns of the right table by dictionary positions, inserting each value
-- once per run or scope. Each case checks that such a column of the result equals the same values in a plain column.

SET query_plan_join_swap_table = 0;
SET max_joined_block_size_rows = 1000000, max_joined_block_size_bytes = 0; -- More rows than any result.
SET allow_suspicious_low_cardinality_types = 1;

-- Each table is one block. A dictionary numbers its values in order of first appearance.

-- A value for each key, so that a key's dictionary position grows with the key. NULL and '' in between.
CREATE TABLE distinct_right
(
    k UInt64,
    s_plain Nullable(String),
    s LowCardinality(Nullable(String)) DEFAULT s_plain,
    x_plain FixedString(8),
    x LowCardinality(FixedString(8)) DEFAULT x_plain
)
ENGINE = Memory;
INSERT INTO distinct_right (k, s_plain, x_plain)
    SELECT
        number,
        multiIf(number % 50 = 7, NULL, number % 50 = 21, '', toString(number)),
        if(number % 50 = 21, '', toFixedString(hex(number), 8))
    FROM numbers(200000) SETTINGS max_block_size = 200000, max_threads = 1, max_insert_threads = 1;

-- A value for every two keys.
CREATE TABLE pairs_right (k UInt64, s_plain String, s LowCardinality(String) DEFAULT s_plain) ENGINE = Memory;
INSERT INTO pairs_right (k, s_plain) SELECT number, toString(intDiv(number, 2))
    FROM numbers(200000) SETTINGS max_block_size = 200000, max_threads = 1, max_insert_threads = 1;

-- Only NULL and ''.
CREATE TABLE specials_right (k UInt64, s_plain Nullable(String), s LowCardinality(Nullable(String)) DEFAULT s_plain) ENGINE = Memory;
INSERT INTO specials_right (k, s_plain) SELECT number, if(number % 2 = 0, NULL, '')
    FROM numbers(10000) SETTINGS max_block_size = 10000, max_threads = 1, max_insert_threads = 1;

-- 200 values and NaN.
CREATE TABLE floats_right (k UInt64, f_plain Float64, f LowCardinality(Float64) DEFAULT f_plain) ENGINE = Memory;
INSERT INTO floats_right (k, f_plain) SELECT number, if(number % 17 = 0, nan, (number % 200) / 8)
    FROM numbers(50000) SETTINGS max_block_size = 50000, max_threads = 1, max_insert_threads = 1;

-- Scattered keys, keys in pairs of rows, and unmatched keys.
CREATE TABLE scattered_left (k UInt64) ENGINE = Memory;
INSERT INTO scattered_left SELECT if(number % 9 = 4, 1000000 + number, cityHash64(intDiv(number, 2)) % 200000)
    FROM numbers(200000) SETTINGS max_block_size = 200000, max_threads = 1, max_insert_threads = 1;

-- A run of 10000 keys.
CREATE TABLE run_left (k UInt64) ENGINE = Memory;
INSERT INTO run_left SELECT number FROM numbers(10000) SETTINGS max_block_size = 10000, max_threads = 1, max_insert_threads = 1;

-- Short runs from key 100000.
CREATE TABLE short_runs_left (k UInt64) ENGINE = Memory;
INSERT INTO short_runs_left SELECT 100000 + intDiv(number, 100) * 200 + number % 100
    FROM numbers(20000) SETTINGS max_block_size = 20000, max_threads = 1, max_insert_threads = 1;

-- 12 runs of 20000 keys from key 100000. A run is longer than two windows of 8192 elements,
-- so that the elements skipped after a window end inside a run.
CREATE TABLE long_runs_left (k UInt64) ENGINE = Memory;
INSERT INTO long_runs_left SELECT 100000 + number % 20000
    FROM numbers(240000) SETTINGS max_block_size = 240000, max_threads = 1, max_insert_threads = 1;

-- A run of 70000 keys from key 130000, then a run of 20000 keys from key 100000.
-- The first run fills a large map, which the scope of the second run replaces.
CREATE TABLE map_runs_left (k UInt64) ENGINE = Memory;
INSERT INTO map_runs_left SELECT if(number < 70000, 130000 + number, 30000 + number)
    FROM numbers(90000) SETTINGS max_block_size = 90000, max_threads = 1, max_insert_threads = 1;

-- Scattered keys, short runs, then scattered keys.
CREATE TABLE floats_left (k UInt64) ENGINE = Memory;
INSERT INTO floats_left SELECT if(number BETWEEN 10000 AND 29999, intDiv(number - 10000, 100) * 200 + number % 100, cityHash64(number) % 50000)
    FROM numbers(40000) SETTINGS max_block_size = 40000, max_threads = 1, max_insert_threads = 1;

-- Arrays of 2000 keys. Their values come from dictionaries of more than 256 values, which have 2-byte indexes.
CREATE TABLE empty_arrays_right (k UInt64, a_plain Array(String), a Array(LowCardinality(String)) DEFAULT a_plain) ENGINE = Memory;
INSERT INTO empty_arrays_right (k, a_plain) SELECT number, [] FROM numbers(2000) SETTINGS max_block_size = 2000, max_threads = 1, max_insert_threads = 1;

CREATE TABLE short_arrays_right (k UInt64, a_plain Array(String), a Array(LowCardinality(String)) DEFAULT a_plain) ENGINE = Memory;
INSERT INTO short_arrays_right (k, a_plain) SELECT number AS k, arrayMap(i -> concat('x', toString((k + i) % 500)), range(1 + k % 5))
    FROM numbers(2000) SETTINGS max_block_size = 2000, max_threads = 1, max_insert_threads = 1;

-- Two blocks with two dictionaries.
CREATE TABLE long_arrays_right (k UInt64, a_plain Array(String), a Array(LowCardinality(String)) DEFAULT a_plain) ENGINE = Memory;
INSERT INTO long_arrays_right (k, a_plain) SELECT number AS k, arrayMap(i -> concat('x', toString((k + i) % 500)), range(100))
    FROM numbers(1000) SETTINGS max_block_size = 1000, max_threads = 1, max_insert_threads = 1;
INSERT INTO long_arrays_right (k, a_plain) SELECT 1000 + number AS k, arrayMap(i -> concat('y', toString((k + i) % 500)), range(100))
    FROM numbers(1000) SETTINGS max_block_size = 1000, max_threads = 1, max_insert_threads = 1;

-- Longer than the dictionary.
CREATE TABLE table_arrays_right (k UInt64, a_plain Array(String), a Array(LowCardinality(String)) DEFAULT a_plain) ENGINE = Memory;
INSERT INTO table_arrays_right (k, a_plain) SELECT number AS k, arrayMap(i -> concat('x', toString((k + i) % 500)), range(600))
    FROM numbers(2000) SETTINGS max_block_size = 2000, max_threads = 1, max_insert_threads = 1;

-- Scattered keys and unmatched keys.
CREATE TABLE arrays_left (k UInt64) ENGINE = Memory;
INSERT INTO arrays_left SELECT if(number % 10 = 3, 1000000 + number, cityHash64(number) % 2000)
    FROM numbers(5000) SETTINGS max_block_size = 5000, max_threads = 1, max_insert_threads = 1;

-- 100 keys of 60 rows, few enough rows to be reranged by key.
CREATE TABLE rerange_right (k UInt64, s_plain String, s LowCardinality(String) DEFAULT s_plain) ENGINE = Memory;
INSERT INTO rerange_right (k, s_plain) SELECT number % 100, if(number % 41 = 0, '', concat('r', toString(number % 37)))
    FROM numbers(6000) SETTINGS max_block_size = 6000, max_threads = 1, max_insert_threads = 1;
-- Starts with 100 unmatched keys.
CREATE TABLE rerange_left (k UInt64) ENGINE = Memory;
INSERT INTO rerange_left SELECT if(number < 100 OR number % 300 >= 200, 1000 + number, cityHash64(number) % 100)
    FROM numbers(3000) SETTINGS max_block_size = 3000, max_threads = 1, max_insert_threads = 1;

-- Each case: its name, the rows of the result, and the rows where the two columns differ.
SELECT 'rows', count(), countIf(NOT isNotDistinctFrom(r.s, r.s_plain)) FROM scattered_left AS l LEFT JOIN distinct_right AS r ON l.k = r.k;
SELECT 'rows of fixed strings', count(), countIf(r.x != r.x_plain) FROM scattered_left AS l LEFT JOIN distinct_right AS r ON l.k = r.k;
SELECT 'source index table', count(), countIf(NOT isNotDistinctFrom(r.s, r.s_plain)) FROM run_left AS l LEFT JOIN distinct_right AS r ON l.k = r.k;
SELECT 'only NULL and empty strings', count(), countIf(NOT isNotDistinctFrom(r.s, r.s_plain)) FROM run_left AS l LEFT JOIN specials_right AS r ON l.k = r.k;
SELECT 'shared scopes', count(), countIf(NOT isNotDistinctFrom(r.s, r.s_plain)) FROM short_runs_left AS l LEFT JOIN distinct_right AS r ON l.k = r.k;
SELECT 'deduplication switched off', count(), countIf(NOT isNotDistinctFrom(r.s, r.s_plain)) FROM long_runs_left AS l LEFT JOIN distinct_right AS r ON l.k = r.k;
SELECT 'map across scopes', count(), countIf(r.s != r.s_plain) FROM map_runs_left AS l LEFT JOIN pairs_right AS r ON l.k = r.k;
SELECT 'floats', count(), countIf(NOT (r.f = r.f_plain OR isNaN(r.f) AND isNaN(r.f_plain))) FROM floats_left AS l LEFT JOIN floats_right AS r ON l.k = r.k;
SELECT 'empty arrays', count(), countIf(CAST(r.a, 'Array(String)') != r.a_plain) FROM arrays_left AS l LEFT JOIN empty_arrays_right AS r ON l.k = r.k;
SELECT 'short arrays', count(), countIf(CAST(r.a, 'Array(String)') != r.a_plain) FROM arrays_left AS l LEFT JOIN short_arrays_right AS r ON l.k = r.k;
SELECT 'arrays of two dictionaries', count(), countIf(CAST(r.a, 'Array(String)') != r.a_plain) FROM arrays_left AS l LEFT JOIN long_arrays_right AS r ON l.k = r.k;
SELECT 'arrays longer than the dictionary', count(), countIf(CAST(r.a, 'Array(String)') != r.a_plain) FROM arrays_left AS l LEFT JOIN table_arrays_right AS r ON l.k = r.k;
SELECT 'reranged right table', count(), countIf(NOT isNotDistinctFrom(r.s, r.s_plain)) FROM rerange_left AS l LEFT JOIN rerange_right AS r ON l.k = r.k SETTINGS allow_join_right_table_sorting = 1;

DROP TABLE distinct_right, pairs_right, specials_right, floats_right, scattered_left, run_left, short_runs_left, long_runs_left, map_runs_left, floats_left, empty_arrays_right, short_arrays_right, long_arrays_right, table_arrays_right, arrays_left, rerange_right, rerange_left;
