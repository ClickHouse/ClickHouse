-- Statistics built on INSERT for columns whose rows all hold the type default (and the ones that only look like it)
-- in compact and wide parts, with and without sparse serialization.

DROP TABLE IF EXISTS t_stats_defaults_compact;
DROP TABLE IF EXISTS t_stats_defaults_wide;
DROP TABLE IF EXISTS t_stats_defaults_no_sparse;

SET materialize_statistics_on_insert = 1;
SET materialize_statistics_on_insert_max_table_size = 0;
SET exclude_materialize_statistics_on_insert = '';

CREATE TABLE t_stats_defaults_compact
(
    k UInt64, d_u64 UInt64, d_s String, d_fs FixedString(3), d_dec Decimal(18, 4), d_f64 Float64,
    f_neg Float64, u_last UInt64, n Nullable(UInt32), n_hidden Nullable(UInt32), lc LowCardinality(String)
)
ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = 'basic, uniq_v2', min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000,
    ratio_of_defaults_for_sparse_serialization = 0.9375, enable_block_number_column = 0, enable_block_offset_column = 0;

CREATE TABLE t_stats_defaults_wide AS t_stats_defaults_compact
ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = 'basic, uniq_v2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 0.9375, enable_block_number_column = 0, enable_block_offset_column = 0;

CREATE TABLE t_stats_defaults_no_sparse AS t_stats_defaults_compact
ENGINE = MergeTree ORDER BY k
SETTINGS auto_statistics_types = 'basic, uniq_v2', min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    ratio_of_defaults_for_sparse_serialization = 1, enable_block_number_column = 0, enable_block_offset_column = 0;

-- f_neg is -0.0 (not the default bitwise), u_last is non-zero only in the last row, n_hidden holds NULLs over 1..10000.
-- Each INSERT writes one block, so each table gets one part whose statistics are built from all 10000 rows at once.
INSERT INTO t_stats_defaults_compact (k, f_neg, u_last, n_hidden)
SELECT 10000 - number, -0.0, if(number = 9999, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(10000)
SETTINGS async_insert = 0, max_insert_threads = 1, max_threads = 1, max_block_size = 65536, min_insert_block_size_rows = 0,
    min_insert_block_size_bytes = 0, max_insert_block_size = 1048576;
INSERT INTO t_stats_defaults_wide (k, f_neg, u_last, n_hidden)
SELECT 10000 - number, -0.0, if(number = 9999, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(10000)
SETTINGS async_insert = 0, max_insert_threads = 1, max_threads = 1, max_block_size = 65536, min_insert_block_size_rows = 0,
    min_insert_block_size_bytes = 0, max_insert_block_size = 1048576;
INSERT INTO t_stats_defaults_no_sparse (k, f_neg, u_last, n_hidden)
SELECT 10000 - number, -0.0, if(number = 9999, 42, 0), if(number < 1e9, NULL, number + 1) FROM numbers(10000)
SETTINGS async_insert = 0, max_insert_threads = 1, max_threads = 1, max_block_size = 65536, min_insert_block_size_rows = 0,
    min_insert_block_size_bytes = 0, max_insert_block_size = 1048576;

SELECT table, count() FROM system.parts
WHERE database = currentDatabase() AND table LIKE 't_stats_defaults_%' AND active
GROUP BY table ORDER BY table;

SELECT table, part_type, column, statistics, estimates.cardinality, estimates.min, estimates.max
FROM system.parts_columns
WHERE database = currentDatabase() AND table LIKE 't_stats_defaults_%' AND active
ORDER BY table, column;

-- The estimates are used for filters on these columns.
SELECT count() FROM t_stats_defaults_wide WHERE d_u64 = 0 AND d_s = '' AND n IS NULL;
SELECT count() FROM t_stats_defaults_wide WHERE u_last = 42;

DROP TABLE t_stats_defaults_compact;
DROP TABLE t_stats_defaults_wide;
DROP TABLE t_stats_defaults_no_sparse;

-- A TTL DELETE merge filters whole blocks of expired rows to zero rows and still builds statistics on them.
-- They must add nothing: no remaining row of v or s holds the default, so the cardinality of both stays 5.
DROP TABLE IF EXISTS t_stats_ttl_merge;

CREATE TABLE t_stats_ttl_merge (ts DateTime, v UInt64, s String)
ENGINE = MergeTree ORDER BY ts TTL ts + INTERVAL 1 DAY DELETE
SETTINGS auto_statistics_types = 'basic, uniq_v2', materialize_statistics_on_merge = 1, index_granularity = 128,
    merge_max_block_size = 128, enable_vertical_merge_algorithm = 0, ratio_of_defaults_for_sparse_serialization = 1,
    enable_block_number_column = 0, enable_block_offset_column = 0;

-- One part: 1000 expired rows, then 1000 fresh rows; v and s are 1..5 in both.
INSERT INTO t_stats_ttl_merge
SELECT if(number < 1000, toDateTime('2000-01-01 00:00:00') + number, now() + number), number % 5 + 1, toString(number % 5 + 1)
FROM numbers(2000)
SETTINGS async_insert = 0, max_insert_threads = 1, max_threads = 1, max_block_size = 65536, min_insert_block_size_rows = 0,
    min_insert_block_size_bytes = 0, max_insert_block_size = 1048576;

SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 't_stats_ttl_merge' AND active;

OPTIMIZE TABLE t_stats_ttl_merge FINAL;

SELECT count(), uniqExact(v), min(v), max(v) FROM t_stats_ttl_merge;
SELECT column, statistics, estimates.cardinality, estimates.min, estimates.max
FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_stats_ttl_merge' AND active AND column IN ('v', 's')
ORDER BY column;

DROP TABLE t_stats_ttl_merge;
