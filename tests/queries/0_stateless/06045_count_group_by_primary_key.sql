-- Random settings limits: optimize_use_projections=(1, None); optimize_use_implicit_projections=(1, None)

-- `count` grouped by primary key columns is answered from the primary index for the granules in which
-- these columns and the key columns before them do not change. Each query runs with the optimization
-- and without it, and the EXPLAIN checks show whether it is applied.

SET optimize_use_projections = 1, optimize_use_implicit_projections = 1, optimize_aggregation_in_order = 0, enable_parallel_replicas = 0;
-- The tables below are small, so every run of granules is counted, except in the `run length` section.
SET min_rows_to_count_from_primary_key = 0;

DROP TABLE IF EXISTS t_pk_count;

-- (a, b, c) changes every 100 rows.
CREATE TABLE t_pk_count (a LowCardinality(String), b LowCardinality(String), c LowCardinality(String), id UInt64, v UInt32, n Nullable(UInt32))
ENGINE = MergeTree ORDER BY (a, b, c, id)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';

INSERT INTO t_pk_count
SELECT if(g < 5, 'x', 'y'), ['p', 'q', 'r'][g % 3 + 1], ['k0', 'k1', 'k2', 'k3'][g % 4 + 1], number, number % 7, if(number % 5 = 0, NULL, number % 3)
FROM (SELECT number, intDiv(number, 100) AS g FROM numbers(1000));

SELECT '-- applied';
SELECT countIf(explain LIKE '%ReadFromPreparedSource (_primary_key_count_projection)%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count GROUP BY c);
SELECT countIf(explain LIKE '%Count by primary key is applied%') FROM (EXPLAIN projections = 1 SELECT c, count() FROM t_pk_count GROUP BY c);
-- Only the granules in which (a, b, c) changes are read.
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS max_rows_to_read = 200, read_overflow_mode = 'throw';
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS max_rows_to_read = 200, read_overflow_mode = 'throw', use_primary_key_for_group_by_count = 0; -- { serverError TOO_MANY_ROWS }
SELECT c, count() FROM t_pk_count WHERE a = 'x' GROUP BY c ORDER BY c SETTINGS max_rows_to_read = 100, read_overflow_mode = 'throw';
SELECT c, count() FROM t_pk_count WHERE a = 'x' GROUP BY c ORDER BY c SETTINGS max_rows_to_read = 100, read_overflow_mode = 'throw', use_primary_key_for_group_by_count = 0; -- { serverError TOO_MANY_ROWS }

SELECT '-- key shapes';
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, count() FROM t_pk_count GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, count() FROM t_pk_count GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, c, count() FROM t_pk_count GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, a, count() FROM t_pk_count GROUP BY c, a ORDER BY c, a SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, a, count() FROM t_pk_count GROUP BY c, a ORDER BY c, a SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, b, c, count() FROM t_pk_count GROUP BY a, b, c ORDER BY a, b, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, b, c, count() FROM t_pk_count GROUP BY a, b, c ORDER BY a, b, c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT upper(c) AS u, count() FROM t_pk_count GROUP BY u ORDER BY u SETTINGS use_primary_key_for_group_by_count = 1;
SELECT upper(c) AS u, count() FROM t_pk_count GROUP BY u ORDER BY u SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count(*), count(1), count(id) FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count(*), count(1), count(id) FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT upper(c) AS u, count() FROM t_pk_count GROUP BY u);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c FROM t_pk_count GROUP BY c);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count(id) FROM t_pk_count GROUP BY c);

SELECT '-- declined shapes';
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT id, count() FROM t_pk_count GROUP BY id);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT v, count() FROM t_pk_count GROUP BY v);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, v, count() FROM t_pk_count GROUP BY c, v);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count(n) FROM t_pk_count GROUP BY c);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, countIf(v > 3) FROM t_pk_count GROUP BY c);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count(), sum(v) FROM t_pk_count GROUP BY c);
SELECT count(), sum(cnt) FROM (SELECT id, count() AS cnt FROM t_pk_count GROUP BY id) SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count(n), countIf(v > 3), sum(v) FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count(n), countIf(v > 3), sum(v) FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;

SELECT '-- filters';
SELECT c, count() FROM t_pk_count WHERE a = 'x' GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count WHERE a = 'x' GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count WHERE b != 'p' GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count WHERE b != 'p' GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count WHERE a = 'x' AND b IN ('p', 'q') GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count WHERE a = 'x' AND b IN ('p', 'q') GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count WHERE id < 500 GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count WHERE id < 500 GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count WHERE v > 3 GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count WHERE v > 3 GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count WHERE a = 'x' AND v > 3 GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count WHERE a = 'x' AND v > 3 GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count WHERE a = 'zzz' GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count WHERE a = 'zzz' GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count PREWHERE v > 3 GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count PREWHERE v > 3 GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS additional_table_filters = {'t_pk_count': 'v > 3'}, use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS additional_table_filters = {'t_pk_count': 'v > 3'}, use_primary_key_for_group_by_count = 0;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count WHERE a = 'x' GROUP BY c);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count WHERE v > 3 GROUP BY c);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count WHERE a = 'x' AND v > 3 GROUP BY c);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count WHERE a = 'x' AND rand() % 2 = 0 GROUP BY c);

DROP ROW POLICY IF EXISTS pk_count_policy_v ON t_pk_count;
CREATE ROW POLICY pk_count_policy_v ON t_pk_count USING v > 3 TO ALL;
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
DROP ROW POLICY pk_count_policy_v ON t_pk_count;

DROP ROW POLICY IF EXISTS pk_count_policy_a ON t_pk_count;
CREATE ROW POLICY pk_count_policy_a ON t_pk_count USING a = 'y' TO ALL;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count GROUP BY c);
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
DROP ROW POLICY pk_count_policy_a ON t_pk_count;

SELECT '-- query shapes';
SELECT c, count() FROM t_pk_count GROUP BY c WITH TOTALS ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count GROUP BY c WITH TOTALS ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count GROUP BY c HAVING count() > 200 ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count GROUP BY c HAVING count() > 200 ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY count() DESC, c LIMIT 2 SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count GROUP BY c ORDER BY count() DESC, c LIMIT 2 SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, c, count() FROM t_pk_count GROUP BY ROLLUP(a, c) ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count GROUP BY ROLLUP(a, c) ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, c, count() FROM t_pk_count GROUP BY CUBE(a, c) ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count GROUP BY CUBE(a, c) ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, c, count() FROM t_pk_count GROUP BY GROUPING SETS ((a), (c)) ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count GROUP BY GROUPING SETS ((a), (c)) ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, c, count() FROM t_pk_count GROUP BY ROLLUP(a, c) ORDER BY a, c SETTINGS group_by_use_nulls = 1, use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count GROUP BY ROLLUP(a, c) ORDER BY a, c SETTINGS group_by_use_nulls = 1, use_primary_key_for_group_by_count = 0;
SELECT a, b, count() FROM t_pk_count GROUP BY a, b ORDER BY a, b SETTINGS optimize_aggregation_in_order = 1, use_primary_key_for_group_by_count = 1;
SELECT a, b, count() FROM t_pk_count GROUP BY a, b ORDER BY a, b SETTINGS optimize_aggregation_in_order = 1, use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM remote('127.0.0.{1,1}', currentDatabase(), t_pk_count) GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM remote('127.0.0.{1,1}', currentDatabase(), t_pk_count) GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT a, c, count() FROM t_pk_count GROUP BY GROUPING SETS ((a), (c)));
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count GROUP BY c SETTINGS optimize_use_implicit_projections = 0);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count GROUP BY c SETTINGS use_primary_key_for_group_by_count = 0);

SELECT '-- prefix';
DROP TABLE IF EXISTS t_pk_count_prefix;
CREATE TABLE t_pk_count_prefix (a String, c String) ENGINE = MergeTree ORDER BY (a, c)
SETTINGS index_granularity = 4, index_granularity_bytes = '10Mi';
-- The first granule starts and the second one starts with 'k' in `c`, but `a` changes in between.
INSERT INTO t_pk_count_prefix VALUES ('x', 'k'), ('x', 'z'), ('y', 'b'), ('y', 'k'), ('y', 'k'), ('y', 'k'), ('y', 'k'), ('y', 'k');
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_prefix GROUP BY c);
SELECT c, count() FROM t_pk_count_prefix GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count_prefix GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_prefix;

SELECT '-- types';
DROP TABLE IF EXISTS t_pk_count_nullable;
CREATE TABLE t_pk_count_nullable (k Nullable(UInt32), c String) ENGINE = MergeTree ORDER BY (k, c)
SETTINGS allow_nullable_key = 1, index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_nullable SELECT if(number < 96, NULL, intDiv(number, 50)), 'c' FROM numbers(200);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT k, count() FROM t_pk_count_nullable GROUP BY k);
SELECT k, count() FROM t_pk_count_nullable GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 1;
SELECT k, count() FROM t_pk_count_nullable GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_nullable;

-- `compareAt` takes -0 and 0, and all NaN, as equal, so a float key can only be in the prefix.
DROP TABLE IF EXISTS t_pk_count_float;
CREATE TABLE t_pk_count_float (f Float64, c String) ENGINE = MergeTree ORDER BY (f, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_float
SELECT [-0., 0., reinterpretAsFloat64(toUInt64(9221120237041090561)), reinterpretAsFloat64(toUInt64(9221120237041090562))][intDiv(number, 64) + 1],
    if(number < 128, 'm', 'n')
FROM numbers(256);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT f, count() FROM t_pk_count_float GROUP BY f);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_float GROUP BY c);
SELECT count() AS cnt FROM t_pk_count_float GROUP BY f ORDER BY cnt SETTINGS use_primary_key_for_group_by_count = 1;
SELECT count() AS cnt FROM t_pk_count_float GROUP BY f ORDER BY cnt SETTINGS use_primary_key_for_group_by_count = 0;
SELECT c, count() FROM t_pk_count_float GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count_float GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_float;

DROP TABLE IF EXISTS t_pk_count_desc;
CREATE TABLE t_pk_count_desc (a String, c String) ENGINE = MergeTree ORDER BY (a DESC, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_desc SELECT toString(intDiv(number, 100)), toString(intDiv(number, 30) % 3) FROM numbers(500);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT a, count() FROM t_pk_count_desc GROUP BY a);
SELECT a, count() FROM t_pk_count_desc GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, count() FROM t_pk_count_desc GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, c, count() FROM t_pk_count_desc GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count_desc GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_desc;

DROP TABLE IF EXISTS t_pk_count_enum;
CREATE TABLE t_pk_count_enum (e Enum8('a' = 1, 'b' = 2), d Date, v UInt8) ENGINE = MergeTree ORDER BY (e, d)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_enum SELECT if(number < 300, 'a', 'b'), toDate('2026-01-01') + intDiv(number, 100), 0 FROM numbers(500);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT e, d, count() FROM t_pk_count_enum GROUP BY e, d);
SELECT e, d, count() FROM t_pk_count_enum GROUP BY e, d ORDER BY e, d SETTINGS use_primary_key_for_group_by_count = 1;
SELECT e, d, count() FROM t_pk_count_enum GROUP BY e, d ORDER BY e, d SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_enum;

SELECT '-- index';
DROP TABLE IF EXISTS t_pk_count_short_key;
CREATE TABLE t_pk_count_short_key (a String, c String) ENGINE = MergeTree PRIMARY KEY a ORDER BY (a, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_short_key SELECT toString(intDiv(number, 250)), toString(intDiv(number, 50) % 5) FROM numbers(1000);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT a, count() FROM t_pk_count_short_key GROUP BY a);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_short_key GROUP BY c);
SELECT a, count() FROM t_pk_count_short_key GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, count() FROM t_pk_count_short_key GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_short_key;

-- The index keeps only `a` in memory, because `a` changes often enough.
DROP TABLE IF EXISTS t_pk_count_suffix;
CREATE TABLE t_pk_count_suffix (a String, c String) ENGINE = MergeTree ORDER BY (a, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns = 0.001;
INSERT INTO t_pk_count_suffix SELECT toString(intDiv(number, 250)), toString(intDiv(number, 50) % 5) FROM numbers(1000);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT a, count() FROM t_pk_count_suffix GROUP BY a);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_suffix GROUP BY c);
SELECT a, c, count() FROM t_pk_count_suffix GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count_suffix GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_suffix;

-- Without adaptive granularity a part has no final mark, so its last granule is read.
DROP TABLE IF EXISTS t_pk_count_fixed;
CREATE TABLE t_pk_count_fixed (k UInt8) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_pk_count_fixed SELECT 1 FROM numbers(64);
SELECT countIf(explain LIKE '%Count by primary key is applied: 7 granules with 56 rows%') FROM (EXPLAIN projections = 1 SELECT k, count() FROM t_pk_count_fixed GROUP BY k);
SELECT k, count() FROM t_pk_count_fixed GROUP BY k;
DROP TABLE t_pk_count_fixed;

DROP TABLE IF EXISTS t_pk_count_adaptive;
CREATE TABLE t_pk_count_adaptive (k UInt8) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_adaptive SELECT 1 FROM numbers(64);
-- With a final mark every granule is counted, and the table is not read.
SELECT countIf(explain LIKE '%_primary_key_count_projection%'), countIf(explain LIKE '%ReadFromMergeTree%') FROM (EXPLAIN SELECT k, count() FROM t_pk_count_adaptive GROUP BY k);
SELECT k, count() FROM t_pk_count_adaptive GROUP BY k;
DROP TABLE t_pk_count_adaptive;

SELECT '-- parts';
DROP TABLE IF EXISTS t_pk_count_wide;
DROP TABLE IF EXISTS t_pk_count_compact;
CREATE TABLE t_pk_count_wide (a String, c String) ENGINE = MergeTree ORDER BY (a, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = 0;
CREATE TABLE t_pk_count_compact (a String, c String) ENGINE = MergeTree ORDER BY (a, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', min_bytes_for_wide_part = '1G';
SYSTEM STOP MERGES t_pk_count_wide;
SYSTEM STOP MERGES t_pk_count_compact;
INSERT INTO t_pk_count_wide SELECT toString(intDiv(number, 200)), toString(intDiv(number, 40) % 3) FROM numbers(800);
INSERT INTO t_pk_count_wide SELECT toString(intDiv(number, 100)), toString(intDiv(number, 30) % 3) FROM numbers(300);
INSERT INTO t_pk_count_wide SELECT '1', '2' FROM numbers(5);
INSERT INTO t_pk_count_compact SELECT * FROM t_pk_count_wide;
INSERT INTO t_pk_count_compact SELECT * FROM t_pk_count_wide;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_wide GROUP BY c);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_compact GROUP BY c);
SELECT a, c, count() FROM t_pk_count_wide GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count_wide GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 0;
SELECT a, c, count() FROM t_pk_count_compact GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, c, count() FROM t_pk_count_compact GROUP BY a, c ORDER BY a, c SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_wide;
DROP TABLE t_pk_count_compact;

SELECT '-- mutations';
DROP TABLE IF EXISTS t_pk_count_delete;
CREATE TABLE t_pk_count_delete (a String, c String, id UInt64) ENGINE = MergeTree ORDER BY (a, c, id)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_delete SELECT toString(intDiv(number, 250)), toString(intDiv(number, 50) % 5), number FROM numbers(1000);
DELETE FROM t_pk_count_delete WHERE id % 10 = 0;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_delete GROUP BY c);
SELECT c, count() FROM t_pk_count_delete GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count_delete GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_delete;

DROP TABLE IF EXISTS t_pk_count_patch;
CREATE TABLE t_pk_count_patch (a String, c String, id UInt64) ENGINE = MergeTree ORDER BY (a, c, id)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi', enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_pk_count_patch SELECT toString(intDiv(number, 250)), toString(intDiv(number, 50) % 5), number FROM numbers(1000);
DELETE FROM t_pk_count_patch WHERE id % 10 = 0 SETTINGS lightweight_delete_mode = 'lightweight_update', enable_lightweight_update = 1;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_patch GROUP BY c);
SELECT c, count() FROM t_pk_count_patch GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count_patch GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_patch;

DROP TABLE IF EXISTS t_pk_count_alter_delete;
CREATE TABLE t_pk_count_alter_delete (a String, c String, id UInt64) ENGINE = MergeTree ORDER BY (a, c, id)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_alter_delete SELECT toString(intDiv(number, 250)), toString(intDiv(number, 50) % 5), number FROM numbers(1000);
SYSTEM STOP MERGES t_pk_count_alter_delete;
ALTER TABLE t_pk_count_alter_delete DELETE WHERE id % 10 = 0 SETTINGS mutations_sync = 0;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_alter_delete GROUP BY c SETTINGS apply_mutations_on_fly = 1);
SELECT c, count() FROM t_pk_count_alter_delete GROUP BY c ORDER BY c SETTINGS apply_mutations_on_fly = 1, use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count_alter_delete GROUP BY c ORDER BY c SETTINGS apply_mutations_on_fly = 1, use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_alter_delete;

-- While the key column is converted to `LowCardinality`, the part keeps the old index and is read.
DROP TABLE IF EXISTS t_pk_count_alter;
CREATE TABLE t_pk_count_alter (s String, n UInt32) ENGINE = MergeTree ORDER BY s
SETTINGS index_granularity = 4, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_alter SELECT concat('k', leftPad(toString(number % 40), 2, '0')), number FROM numbers(400);
SYSTEM STOP MERGES t_pk_count_alter;
ALTER TABLE t_pk_count_alter MODIFY COLUMN s LowCardinality(String) SETTINGS mutations_sync = 0, alter_sync = 0;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT s, count() FROM t_pk_count_alter GROUP BY s);
SELECT s, count() FROM t_pk_count_alter WHERE s < 'k03' GROUP BY s ORDER BY s SETTINGS use_primary_key_for_group_by_count = 1;
SELECT s, count() FROM t_pk_count_alter WHERE s < 'k03' GROUP BY s ORDER BY s SETTINGS use_primary_key_for_group_by_count = 0;
SYSTEM START MERGES t_pk_count_alter;
ALTER TABLE t_pk_count_alter UPDATE n = n + 1 WHERE 1 SETTINGS mutations_sync = 2;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT s, count() FROM t_pk_count_alter GROUP BY s);
SELECT s, count() FROM t_pk_count_alter WHERE s < 'k03' GROUP BY s ORDER BY s SETTINGS use_primary_key_for_group_by_count = 1;
DROP TABLE t_pk_count_alter;

SELECT '-- engines and projections';
DROP TABLE IF EXISTS t_pk_count_replacing;
CREATE TABLE t_pk_count_replacing (a String, c String) ENGINE = ReplacingMergeTree ORDER BY (a, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
SYSTEM STOP MERGES t_pk_count_replacing;
INSERT INTO t_pk_count_replacing SELECT toString(intDiv(number, 100)), toString(number % 3) FROM numbers(300);
INSERT INTO t_pk_count_replacing SELECT toString(intDiv(number, 100)), toString(number % 3) FROM numbers(300);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT a, count() FROM t_pk_count_replacing FINAL GROUP BY a);
SELECT a, count() FROM t_pk_count_replacing FINAL GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, count() FROM t_pk_count_replacing FINAL GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_replacing;

DROP TABLE IF EXISTS t_pk_count_sample;
CREATE TABLE t_pk_count_sample (a String, h UInt32) ENGINE = MergeTree ORDER BY (a, h) SAMPLE BY h
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_sample SELECT toString(intDiv(number, 250)), intHash32(number) FROM numbers(1000);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT a, count() FROM t_pk_count_sample SAMPLE 1 / 2 GROUP BY a);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT a, count() FROM t_pk_count_sample GROUP BY a);
SELECT a, count() FROM t_pk_count_sample GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 1;
SELECT a, count() FROM t_pk_count_sample GROUP BY a ORDER BY a SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_sample;

DROP TABLE IF EXISTS t_pk_count_partitioned;
CREATE TABLE t_pk_count_partitioned (a String, c String) ENGINE = MergeTree PARTITION BY a ORDER BY (a, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_partitioned SELECT toString(intDiv(number, 250)), toString(intDiv(number, 50) % 5) FROM numbers(1000);
SELECT countIf(explain LIKE '%_minmax_count_projection%') FROM (EXPLAIN SELECT a, count() FROM t_pk_count_partitioned GROUP BY a);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_partitioned GROUP BY c);
SELECT c, count() FROM t_pk_count_partitioned GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 1;
SELECT c, count() FROM t_pk_count_partitioned GROUP BY c ORDER BY c SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_partitioned;

DROP TABLE IF EXISTS t_pk_count_projection;
CREATE TABLE t_pk_count_projection (a String, c String, PROJECTION p (SELECT c, count() GROUP BY c)) ENGINE = MergeTree ORDER BY (a, c)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_projection SELECT toString(intDiv(number, 250)), toString(intDiv(number, 50) % 5) FROM numbers(1000);
SELECT countIf(explain LIKE '%ReadFromMergeTree (p)%'), countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT c, count() FROM t_pk_count_projection GROUP BY c);
SELECT c, count() FROM t_pk_count_projection GROUP BY c ORDER BY c;
DROP TABLE t_pk_count_projection;

SELECT '-- json';
DROP TABLE IF EXISTS t_pk_count_json;
CREATE TABLE t_pk_count_json
(
    data JSON(max_dynamic_paths = 0, kind LowCardinality(String), commit.operation LowCardinality(String), commit.collection LowCardinality(String), did String)
)
ENGINE = MergeTree ORDER BY (data.kind, data.commit.operation, data.commit.collection, data.did)
SETTINGS index_granularity = 16, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_json
SELECT format('{{"kind":"{}","commit":{{"operation":"{}","collection":"{}"}},"did":"did:{}"}}',
    if(number % 20 = 0, 'identity', 'commit'), if(number % 7 = 0, 'delete', 'create'), ['like', 'post', 'repost'][number % 3 + 1], toString(number % 50))
FROM numbers(3000);
SELECT countIf(explain LIKE '%_primary_key_count_projection%')
FROM (EXPLAIN SELECT data.commit.collection AS event, count() AS count FROM t_pk_count_json GROUP BY event ORDER BY count DESC);
SELECT data.commit.collection AS event, count() AS count FROM t_pk_count_json GROUP BY event ORDER BY count DESC, event SETTINGS use_primary_key_for_group_by_count = 1;
SELECT data.commit.collection AS event, count() AS count FROM t_pk_count_json GROUP BY event ORDER BY count DESC, event SETTINGS use_primary_key_for_group_by_count = 0;
SELECT data.commit.collection AS event, count() AS count FROM t_pk_count_json WHERE data.kind = 'commit' AND data.commit.operation = 'create'
GROUP BY event ORDER BY count DESC, event SETTINGS use_primary_key_for_group_by_count = 1;
SELECT data.commit.collection AS event, count() AS count FROM t_pk_count_json WHERE data.kind = 'commit' AND data.commit.operation = 'create'
GROUP BY event ORDER BY count DESC, event SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_json;

SELECT '-- run length';
-- `k` changes every two granules, so each run is one granule of 8192 rows, which is read with the default minimum.
DROP TABLE IF EXISTS t_pk_count_short_runs;
CREATE TABLE t_pk_count_short_runs (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_short_runs SELECT intDiv(number, 16384) FROM numbers(262144);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT k, count() FROM t_pk_count_short_runs GROUP BY k SETTINGS min_rows_to_count_from_primary_key = DEFAULT);
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT k, count() FROM t_pk_count_short_runs GROUP BY k);
SELECT k, count() FROM t_pk_count_short_runs GROUP BY k ORDER BY k SETTINGS min_rows_to_count_from_primary_key = DEFAULT, use_primary_key_for_group_by_count = 1;
SELECT k, count() FROM t_pk_count_short_runs GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 1;
SELECT k, count() FROM t_pk_count_short_runs GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 0;

-- Runs of seven and eight granules are counted with the default minimum, in three parts.
DROP TABLE IF EXISTS t_pk_count_long_runs;
CREATE TABLE t_pk_count_long_runs (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 8192, index_granularity_bytes = '10Mi', use_primary_key_cache = 0;
SYSTEM STOP MERGES t_pk_count_long_runs;
INSERT INTO t_pk_count_long_runs SELECT intDiv(number, 65536) FROM numbers(262144);
INSERT INTO t_pk_count_long_runs SELECT intDiv(number, 65536) + 2 FROM numbers(262144);
INSERT INTO t_pk_count_long_runs SELECT intDiv(number, 65536) + 4 FROM numbers(262144);
SET min_rows_to_count_from_primary_key = DEFAULT;
SELECT countIf(explain LIKE '%Count by primary key is applied: 87 granules with 712704 rows%') FROM (EXPLAIN projections = 1 SELECT k, count() FROM t_pk_count_long_runs GROUP BY k);
SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 1;
SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 0;

SELECT '-- limit';
SELECT k, count() FROM t_pk_count_short_runs GROUP BY k ORDER BY k LIMIT 3 SETTINGS use_primary_key_for_group_by_count = 1;
SELECT k, count() FROM t_pk_count_short_runs GROUP BY k ORDER BY k LIMIT 3 SETTINGS use_primary_key_for_group_by_count = 0;
SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k DESC LIMIT 3 SETTINGS use_primary_key_for_group_by_count = 1;
SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k DESC LIMIT 3 SETTINGS use_primary_key_for_group_by_count = 0;
SELECT k, c FROM (SELECT k, count() AS c FROM t_pk_count_long_runs GROUP BY k LIMIT 10) ORDER BY k SETTINGS use_primary_key_for_group_by_count = 1;
SELECT k, c FROM (SELECT k, count() AS c FROM t_pk_count_long_runs GROUP BY k LIMIT 10) ORDER BY k SETTINGS use_primary_key_for_group_by_count = 0;
-- Read in order, `GROUP BY k ORDER BY k LIMIT n` stops after the first groups, so it is not counted from the index.
SELECT countIf(explain LIKE '%_primary_key_count_projection%')
FROM (EXPLAIN SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k LIMIT 3 SETTINGS optimize_aggregation_in_order = 1, optimize_aggregation_in_order_limit = 1);
SELECT countIf(explain LIKE '%_primary_key_count_projection%')
FROM (EXPLAIN SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY count(), k LIMIT 3 SETTINGS optimize_aggregation_in_order = 1, optimize_aggregation_in_order_limit = 1);
SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k LIMIT 3 SETTINGS optimize_aggregation_in_order = 1, optimize_aggregation_in_order_limit = 1;

SELECT '-- index not in memory';
SYSTEM UNLOAD PRIMARY KEY t_pk_count_long_runs;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT k, count() FROM t_pk_count_long_runs GROUP BY k);
SYSTEM UNLOAD PRIMARY KEY t_pk_count_long_runs;
SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 1;
ALTER TABLE t_pk_count_long_runs MODIFY SETTING use_primary_key_cache = 1;
SYSTEM UNLOAD PRIMARY KEY t_pk_count_long_runs;
SELECT countIf(explain LIKE '%_primary_key_count_projection%') FROM (EXPLAIN SELECT k, count() FROM t_pk_count_long_runs GROUP BY k);
SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 1;
SELECT k, count() FROM t_pk_count_long_runs GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_short_runs;
DROP TABLE t_pk_count_long_runs;
SET min_rows_to_count_from_primary_key = 0;

SELECT '-- lightweight delete in one part';
DROP TABLE IF EXISTS t_pk_count_delete_part;
CREATE TABLE t_pk_count_delete_part (p UInt8, k UInt64, id UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY (k, id)
SETTINGS index_granularity = 8, index_granularity_bytes = '10Mi';
INSERT INTO t_pk_count_delete_part SELECT intDiv(number, 1000), intDiv(number % 1000, 250), number FROM numbers(3000);
DELETE FROM t_pk_count_delete_part IN PARTITION 2 WHERE id % 10 = 0;
SELECT partition, has_lightweight_delete FROM system.parts WHERE database = currentDatabase() AND table = 't_pk_count_delete_part' AND active ORDER BY partition;
SELECT countIf(explain LIKE '%Count by primary key is applied%') FROM (EXPLAIN projections = 1 SELECT k, count() FROM t_pk_count_delete_part GROUP BY k);
SELECT k, count() FROM t_pk_count_delete_part GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 1;
SELECT k, count() FROM t_pk_count_delete_part GROUP BY k ORDER BY k SETTINGS use_primary_key_for_group_by_count = 0;
DROP TABLE t_pk_count_delete_part;

DROP TABLE t_pk_count;
