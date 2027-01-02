-- Random settings limits: optimize_move_to_prewhere=(1, 1); allow_reorder_prewhere_conditions=(1, 1); enable_multiple_prewhere_read_steps=(1, 1); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_merge_filters=(1, 1); optimize_empty_string_comparisons=(1, 1)

-- The conditions on the key columns behind a range on an earlier key column are not kept at the end of PREWHERE.
-- They are ordered by cost. If one of them reads a key column with wide values (`String`), all such columns count with their uncompressed size. For equal or unknown sizes, `=` and `IN`
-- on the other columns run first, then `=` and `IN` on the key columns from the last one to the first one, then the rest.

SET explain_query_plan_default = 'legacy';
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET move_primary_key_columns_to_end_of_prewhere = 1, move_all_conditions_to_prewhere = 1;

-- The compressed sizes decide the order, so the tables fix the codec and the serialization, which are random in CI.

DROP TABLE IF EXISTS t_behind_range_wide;
DROP TABLE IF EXISTS t_behind_range_compact;
DROP TABLE IF EXISTS t_behind_range_narrow;
DROP TABLE IF EXISTS t_behind_range_gap;

-- `c2` and `c3` are wide but compress to almost nothing, `c4` and `v` are narrow and compress worse.
CREATE TABLE t_behind_range_wide (c1 DateTime('UTC'), c2 String, c3 String, c4 String, v String, w String)
ENGINE = MergeTree ORDER BY (c1, c2, c3, c4)
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1, default_compression_codec = 'LZ4';

INSERT INTO t_behind_range_wide SELECT
    toDateTime('2020-01-01 00:00:00', 'UTC') + intDiv(number, 100),
    concat(if(number % 10 = 9, 'b', 'a'), repeat('x', 200)),
    concat(if(number % 11 = 10, 'b', 'a'), repeat('y', 200)),
    leftPad(toString(number), 30, '0'),
    concat('k', toString(cityHash64(number) % 10000)),
    randomPrintableASCII(100)
FROM numbers(100000);

-- `=` on the key columns behind the range: the last key column runs first, although it is the largest one on disk.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_wide
    WHERE c2 = concat('a', repeat('x', 200)) AND c3 = concat('a', repeat('y', 200)) AND c4 = '000000000000000000000000050000' AND c1 >= '2020-01-01 00:00:00')
WHERE explain ILIKE '%Prewhere filter column: and(%(%c4, %(%c3, %(%c2, %(%c1, %';

-- `=` on a key column behind the range runs before `LIKE` on a wide key column that compresses well.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_wide
    WHERE c1 >= '2020-01-01 00:00:00' AND c2 LIKE '%ax%' AND c3 = concat('a', repeat('y', 200)) AND c4 = '000000000000000000000000050000')
WHERE explain ILIKE '%Prewhere filter column: and(%(%c4, %(%c3, %like(%c2, %(%c1, %';

-- `=` on a column that is not in the key runs before `IN` on a wide key column behind the range.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_wide
    WHERE v = 'zz' AND c2 IN (concat('a', repeat('x', 200)), concat('b', repeat('x', 200))) AND c1 >= '2020-01-01 00:00:00')
WHERE explain ILIKE '%Prewhere filter column: and(%(%v, %in(%c2, %(%c1, %';

-- `LIKE` on a column that is not in the key runs before `=` and `IN` on the key columns that are wider.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_wide
    WHERE c1 >= '2020-01-01 00:00:00' AND c1 < '2020-01-01 00:10:00' AND w LIKE '%qq%'
        AND c2 IN (concat('a', repeat('x', 200)), concat('b', repeat('x', 200))) AND c3 = concat('a', repeat('y', 200)))
WHERE explain ILIKE '%Prewhere filter column: and(%like(%w, %(%c3, %in(%c2, %(%c1, %';

-- With `=` on the first key column, all key conditions stay at the end, from the last key column to the first one.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_wide
    WHERE c1 = '2020-01-01 00:05:00' AND w LIKE '%qq%' AND v = 'zz'
        AND c2 IN (concat('a', repeat('x', 200)), concat('b', repeat('x', 200))) AND c3 = concat('a', repeat('y', 200)))
WHERE explain ILIKE '%Prewhere filter column: and(%(%v, %like(%w, %(%c3, %in(%c2, %(%c1, %';

-- The order does not change the result.
SELECT count() FROM t_behind_range_wide
WHERE c2 = concat('a', repeat('x', 200)) AND c3 = concat('a', repeat('y', 200)) AND c4 = '000000000000000000000000050000' AND c1 >= '2020-01-01 00:00:00';
SELECT count() FROM t_behind_range_wide
WHERE c1 >= '2020-01-01 00:00:00' AND c2 LIKE '%ax%' AND c3 = concat('a', repeat('y', 200)) AND c4 = '000000000000000000000000050000';
SELECT count() FROM t_behind_range_wide
WHERE v = 'k77' AND c2 IN (concat('a', repeat('x', 200)), concat('b', repeat('x', 200))) AND c1 >= '2020-01-01 00:00:00';

-- A compact part whose columns share compressed blocks has no column sizes, and the table has no statistics.
CREATE TABLE t_behind_range_compact (c1 DateTime('UTC'), c2 LowCardinality(String), c3 UUID, c4 UUID, v String, u String)
ENGINE = MergeTree ORDER BY (c1, c2, c3, c4)
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = '100G', compress_per_column_in_compact_parts = 0, enable_adaptive_codec_selection = 0, auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1, default_compression_codec = 'LZ4';

INSERT INTO t_behind_range_compact SELECT
    toDateTime('2020-01-01 00:00:00', 'UTC') + intDiv(number, 100),
    concat('name', toString(cityHash64(number) % 200)),
    toUUID(concat('00000000-0000-0000-0000-', leftPad(toString(cityHash64(number, 1) % 5000), 12, '0'))),
    toUUID(concat('00000000-0000-0000-0001-', leftPad(toString(intDiv(number, 1000) % 1000), 12, '0'))),
    concat('value ', toString(intDiv(number, 1000) % 1000)),
    concat('other ', toString(number % 1000))
FROM numbers(100000);

SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_behind_range_compact' AND active;

-- The last key column runs first, whatever the written order is.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_compact
    WHERE c1 >= '2020-01-01 00:00:00' AND c3 = '00000000-0000-0000-0000-000000000007' AND c4 = '00000000-0000-0000-0001-999999999999' AND c2 IN ('name1', 'name2', 'name3'))
WHERE explain ILIKE '%Prewhere filter column: and(%(%c4, %(%c3, %in(%c2, %(%c1, %';

-- `=` on a column that is not in the key runs before a range on a key column behind the range.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_compact
    WHERE c1 >= '2020-01-01 00:00:00' AND c1 <= '2020-01-31 00:00:00' AND c2 LIKE 'name1%' AND v = 'missing')
WHERE explain ILIKE '%Prewhere filter column: and(%(%v, %(%c2, %(%c1, %';

-- A tie: two `=` on columns that are not in the key keep the written order, and run before `IN` on the key column.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_compact
    WHERE c1 >= '2020-01-01 00:00:00' AND c2 IN ('name1', 'name2', 'name3') AND v = 'missing' AND u = 'other 1')
WHERE explain ILIKE '%Prewhere filter column: and(%(%v, %(%u, %in(%c2, %(%c1, %';

SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_compact
    WHERE c1 >= '2020-01-01 00:00:00' AND c2 IN ('name1', 'name2', 'name3') AND u = 'other 1' AND v = 'missing')
WHERE explain ILIKE '%Prewhere filter column: and(%(%u, %(%v, %in(%c2, %(%c1, %';

SELECT count() FROM t_behind_range_compact
WHERE c1 >= '2020-01-01 00:00:00' AND c3 != '00000000-0000-0000-0000-000000000007' AND c4 = '00000000-0000-0000-0001-000000000050' AND c2 IN ('name1', 'name2', 'name3');
SELECT count() FROM t_behind_range_compact
WHERE c1 >= '2020-01-01 00:00:00' AND c1 <= '2020-01-31 00:00:00' AND c2 LIKE 'name1%' AND v = 'value 7';

-- `id` is narrow and compresses well, `url` is wide and compresses to almost nothing, `msg` and `status` do not compress.
CREATE TABLE t_behind_range_narrow (c1 DateTime('UTC'), id UInt16, url String, msg String, status UInt8)
ENGINE = MergeTree ORDER BY (c1, id, url)
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1, default_compression_codec = 'LZ4';

INSERT INTO t_behind_range_narrow SELECT
    toDateTime('2020-01-01 00:00:00', 'UTC') + intDiv(number, 100), number % 10, repeat('x', 200), randomPrintableASCII(100), cityHash64(number) % 250
FROM numbers(100000);

-- `=` on a narrow key column and a cheap range on a column that is not in the key run before `=` on a wide key column.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_narrow WHERE c1 >= '2020-01-01 00:00:00' AND id = 7 AND url = repeat('x', 200) AND status >= 200)
WHERE explain ILIKE '%Prewhere filter column: and(%(%id, %(%status, %(%url, %(%c1, %';

-- `=` on a narrow key column runs before `=` on a wide column that is not in the key.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_narrow WHERE c1 >= '2020-01-01 00:00:00' AND msg = 'missing' AND id = 7)
WHERE explain ILIKE '%Prewhere filter column: and(%(%id, %(%msg, %(%c1, %';

-- `=` on a narrow key column behind the range runs before a condition on the column of the range that cannot use the key.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_narrow WHERE c1 >= '2020-01-01 00:00:00' AND (toHour(c1) = 5 OR (toHour(c1) = 0 AND toMinute(c1) >= 10)) AND id = 7)
WHERE explain ILIKE '%Prewhere filter column: and(%(%id, %or(%(%c1, %';

SELECT count() FROM t_behind_range_narrow WHERE c1 >= '2020-01-01 00:00:00' AND id = 7 AND url = repeat('x', 200) AND status < 250;

-- There is no condition on `unused`, a key column between two wide ones. Both compress well, but `wide` is much larger without compression.
CREATE TABLE t_behind_range_gap (c1 DateTime('UTC'), selective String, unused UInt8, wide String)
ENGINE = MergeTree ORDER BY (c1, selective, unused, wide)
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1, default_compression_codec = 'LZ4';

INSERT INTO t_behind_range_gap SELECT
    toDateTime('2020-01-01 00:00:00', 'UTC') + intDiv(number, 100), concat(toString(number % 100), repeat('x', 100)), number % 2, repeat('z', 800)
FROM numbers(50000);

-- The narrower one of the two wide key columns runs first.
SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND wide = repeat('z', 800) AND selective = concat('7', repeat('x', 100)))
WHERE explain ILIKE '%Prewhere filter column: and(%(%selective, %(%wide, %(%c1, %';

SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND wide = repeat('z', 800) AND selective = concat('7', repeat('x', 100));

DROP TABLE t_behind_range_gap;

-- The same without a condition on the key column right behind the range. `selective` does not compress.
CREATE TABLE t_behind_range_gap (c1 DateTime('UTC'), unused UInt8, selective String, wide String)
ENGINE = MergeTree ORDER BY (c1, unused, selective, wide)
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1, default_compression_codec = 'LZ4';

INSERT INTO t_behind_range_gap SELECT
    toDateTime('2020-01-01 00:00:00', 'UTC') + intDiv(number, 100), number % 2, if(number % 100 = 7, repeat('x', 100), randomPrintableASCII(100)), repeat('z', 800)
FROM numbers(50000);

SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND wide = repeat('z', 800) AND selective = repeat('x', 100))
WHERE explain ILIKE '%Prewhere filter column: and(%(%selective, %(%wide, %(%c1, %';

SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND wide = repeat('z', 800) AND selective = repeat('x', 100);

DROP TABLE t_behind_range_gap;

-- The wide column can also be outside the key.
CREATE TABLE t_behind_range_gap (c1 DateTime('UTC'), selective String, wide String)
ENGINE = MergeTree ORDER BY (c1, selective)
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1, default_compression_codec = 'LZ4';

INSERT INTO t_behind_range_gap SELECT
    toDateTime('2020-01-01 00:00:00', 'UTC') + intDiv(number, 100), concat(toString(number % 100), repeat('x', 100)), repeat('z', 800)
FROM numbers(50000);

SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND wide = repeat('z', 800) AND selective = concat('7', repeat('x', 100)))
WHERE explain ILIKE '%Prewhere filter column: and(%(%selective, %(%wide, %(%c1, %';

SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND wide = repeat('z', 800) AND selective = concat('7', repeat('x', 100));

DROP TABLE t_behind_range_gap;

-- Without a condition on a wide key column behind the range, the compressed sizes decide: `=` on `v`, which is wide but compresses well, runs before `LIKE` on `c2`.
CREATE TABLE t_behind_range_gap (c1 DateTime('UTC'), c2 LowCardinality(String), v String)
ENGINE = MergeTree ORDER BY (c1, c2)
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1, default_compression_codec = 'LZ4';

INSERT INTO t_behind_range_gap SELECT
    toDateTime('2020-01-01 00:00:00', 'UTC') + intDiv(number, 100), concat('name', toString(cityHash64(number) % 5000)), concat('value ', toString(intDiv(number, 10000)))
FROM numbers(50000);

SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND c2 LIKE 'name1%' AND v = 'missing')
WHERE explain ILIKE '%Prewhere filter column: and(%(%v, %(%c2, %(%c1, %';

SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND c2 LIKE 'name%' AND v = 'value 3';

DROP TABLE t_behind_range_gap;
-- The conditions on the columns that are not in the key do not count as conditions on key columns behind the range: the written order stays.
CREATE TABLE t_behind_range_gap (c1 DateTime('UTC'), v UInt64, w String)
ENGINE = MergeTree ORDER BY c1
SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760, min_bytes_for_wide_part = '100G', compress_per_column_in_compact_parts = 0, enable_adaptive_codec_selection = 0, auto_statistics_types = '', ratio_of_defaults_for_sparse_serialization = 1, default_compression_codec = 'LZ4';

INSERT INTO t_behind_range_gap SELECT toDateTime('2020-01-01 00:00:00', 'UTC') + intDiv(number, 100), intDiv(number, 100), repeat('z', 200) FROM numbers(50000);

SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND v = 77 AND w LIKE '%z%')
WHERE explain ILIKE '%Prewhere filter column: and(%(%v, %like(%w, %(%c1, %';

SELECT count() FROM (EXPLAIN actions = 1
    SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND w LIKE '%z%' AND v = 77)
WHERE explain ILIKE '%Prewhere filter column: and(%like(%w, %(%v, %(%c1, %';

SELECT count() FROM t_behind_range_gap WHERE c1 >= '2020-01-01 00:00:00' AND v = 77 AND w LIKE '%z%';

DROP TABLE t_behind_range_gap;
DROP TABLE t_behind_range_narrow;
DROP TABLE t_behind_range_wide;
DROP TABLE t_behind_range_compact;
