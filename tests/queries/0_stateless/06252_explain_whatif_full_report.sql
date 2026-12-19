-- the full report of EXPLAIN WHATIF for each kind of row it has, so that a change of the layout or of any field shows here
-- the elapsed time and numeric byte estimates are normalized; report layout and size units stay checked

SET optimize_use_projections = 1, optimize_use_implicit_projections = 0, prefer_optimize_projection = 0, enable_parallel_replicas = 0;
SET use_skip_indexes = 1, use_skip_indexes_on_data_read = 1, optimize_projection_skip_index_ratio = 0.5, max_rows_to_read = 0;
-- the order of the rows and the parts that an insert writes
SET force_primary_key_reverse_order = 0, max_insert_threads = 1, materialize_statistics_on_insert = 1;

-- est_bytes counts every byte of a part, so each table pins the settings that change the size of a part,
-- among them the default codec, which the server picks at random in CI
-- b follows the order of the table, c is a scattered bijection, d has every value in every granule
CREATE TABLE t_idx (a UInt64, b UInt64, c UInt64, d UInt64) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
        auto_statistics_types = '', default_compression_codec = 'LZ4', min_compress_block_size = 65536, max_compress_block_size = 1048576,
        compress_marks = 1, compress_primary_key = 1, marks_compress_block_size = 65536, primary_key_compress_block_size = 65536,
        ratio_of_defaults_for_sparse_serialization = 0.9375, compute_exact_num_defaults_for_sparse_columns = 1,
        serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream',
        nullable_serialization_version = 'basic', map_serialization_version = 'basic',
        map_serialization_version_for_zero_level_parts = 'basic', propagate_types_serialization_versions_to_nested_types = 1,
        enable_block_number_column = 0, enable_block_offset_column = 0, min_bytes_for_full_part_storage = 0,
        min_columns_to_activate_adaptive_write_buffer = 500;
INSERT INTO t_idx SELECT number, intDiv(number, 100), (number * 7919) % 10000, number % 7 FROM numbers(10000);

-- the data of 06040: 200 marks, and the real skip index of the table for the deferred skip index rule
CREATE TABLE t_proj (a UInt64, b UInt64, c UInt64, INDEX idx_c c TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
        auto_statistics_types = '', default_compression_codec = 'LZ4', min_compress_block_size = 65536, max_compress_block_size = 1048576,
        compress_marks = 1, compress_primary_key = 1, marks_compress_block_size = 65536, primary_key_compress_block_size = 65536,
        ratio_of_defaults_for_sparse_serialization = 0.9375, compute_exact_num_defaults_for_sparse_columns = 1,
        serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream',
        nullable_serialization_version = 'basic', map_serialization_version = 'basic',
        map_serialization_version_for_zero_level_parts = 'basic', propagate_types_serialization_versions_to_nested_types = 1,
        enable_block_number_column = 0, enable_block_offset_column = 0, min_bytes_for_full_part_storage = 0,
        min_columns_to_activate_adaptive_write_buffer = 500, packed_skip_index_max_bytes = 1048576;
INSERT INTO t_proj SELECT number, intHash64(number) % 1000, number FROM numbers(2000);

CREATE TABLE t_stat (a UInt64, b UInt64 STATISTICS(tdigest)) ENGINE = MergeTree ORDER BY a
    SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0,
        auto_statistics_types = '', default_compression_codec = 'LZ4', min_compress_block_size = 65536, max_compress_block_size = 1048576,
        compress_marks = 1, compress_primary_key = 1, marks_compress_block_size = 65536, primary_key_compress_block_size = 65536,
        ratio_of_defaults_for_sparse_serialization = 0.9375, compute_exact_num_defaults_for_sparse_columns = 1,
        serialization_info_version = 'with_types', string_serialization_version = 'with_size_stream',
        nullable_serialization_version = 'basic', map_serialization_version = 'basic',
        map_serialization_version_for_zero_level_parts = 'basic', propagate_types_serialization_versions_to_nested_types = 1,
        enable_block_number_column = 0, enable_block_offset_column = 0, min_bytes_for_full_part_storage = 0,
        min_columns_to_activate_adaptive_write_buffer = 500;
INSERT INTO t_stat SELECT number, number % 100 FROM numbers(2000);

SELECT '-- 1. no hypothetical object on the table';
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT a FROM t_idx WHERE b = 42) FORMAT TSVRaw;

SELECT '-- 2. one minmax index, full scan, the index skips most granules';
CREATE HYPOTHETICAL INDEX idx_b ON t_idx (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT a FROM t_idx WHERE b = 42) FORMAT TSVRaw;
DROP ALL HYPOTHETICAL INDEXES;

SELECT '-- 3. one bloom_filter index that skips nothing';
CREATE HYPOTHETICAL INDEX idx_d ON t_idx (d) TYPE bloom_filter GRANULARITY 1;
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT a FROM t_idx WHERE d = 3) FORMAT TSVRaw;
DROP ALL HYPOTHETICAL INDEXES;

SELECT '-- 4. an index estimate from a sample, with marks_span';
CREATE HYPOTHETICAL INDEX idx_b ON t_idx (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF index_scan_budget_rows = 1000 SELECT a FROM t_idx WHERE b < 60) FORMAT TSVRaw;
DROP ALL HYPOTHETICAL INDEXES;

SELECT '-- 5. two indexes, with the combined row';
CREATE HYPOTHETICAL INDEX idx_b ON t_idx (b) TYPE minmax GRANULARITY 1;
CREATE HYPOTHETICAL INDEX idx_c ON t_idx (c) TYPE bloom_filter GRANULARITY 1;
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT a FROM t_idx WHERE b = 42 AND c = 5000) FORMAT TSVRaw;
DROP ALL HYPOTHETICAL INDEXES;

SELECT '-- 6. an index that the filter cannot use';
CREATE HYPOTHETICAL INDEX idx_d ON t_idx (d) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT a FROM t_idx WHERE b = 42) FORMAT TSVRaw;
DROP ALL HYPOTHETICAL INDEXES;

SELECT '-- 7. empirical = 0 on a table with column statistics';
CREATE HYPOTHETICAL INDEX idx_b ON t_stat (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF empirical = 0 SELECT a FROM t_stat WHERE b < 50) FORMAT TSVRaw;
DROP ALL HYPOTHETICAL INDEXES;

SELECT '-- 8. empirical = 0 on a table without statistics';
CREATE HYPOTHETICAL INDEX idx_b ON t_idx (b) TYPE minmax GRANULARITY 1;
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF empirical = 0 SELECT a FROM t_idx WHERE b = 42) FORMAT TSVRaw;
DROP ALL HYPOTHETICAL INDEXES;

SELECT '-- 9. a normal projection, chosen';
CREATE HYPOTHETICAL PROJECTION p_b ON t_proj (SELECT a, b, c ORDER BY b);
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT a FROM t_proj WHERE b = 3) FORMAT TSVRaw;

SELECT '-- 10. a normal projection, not chosen';
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT a FROM t_proj WHERE a < 100 AND b < 500) FORMAT TSVRaw;

SELECT '-- 11. a normal projection, too close to call';
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF projection_scan_budget_rows = 300 SELECT a FROM t_proj WHERE b < 530 AND c < 10) FORMAT TSVRaw;

SELECT '-- 12. an aggregate projection, chosen';
CREATE HYPOTHETICAL PROJECTION p_agg ON t_idx (SELECT d, count() GROUP BY d);
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT d, count() FROM t_idx GROUP BY d) FORMAT TSVRaw;

SELECT '-- 13. a projection estimate that max_rows_to_read stops';
SELECT replaceRegexpOne(replaceRegexpOne(explain, '^(  elapsed_us: +)[0-9]+$', '\\1<elapsed>'), '^(  est_bytes: +)[0-9.]+ (B|KiB|MiB|GiB)$', '\\1<size> \\2')
FROM (EXPLAIN WHATIF SELECT a FROM t_proj WHERE a < 100 AND b < 500 SETTINGS max_rows_to_read = 200) FORMAT TSVRaw;
