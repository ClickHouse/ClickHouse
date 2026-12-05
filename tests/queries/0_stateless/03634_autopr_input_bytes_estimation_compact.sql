-- Tags: no-random-merge-tree-settings

SET read_in_order_use_sliced_pool = 0; -- this test pins the reading thread per part; the setting is randomized by the test runner
SET use_uncompressed_cache=0;

-- `apply_string_filters_during_scan` materializes the values that do not match a substring condition
-- of PREWHERE as empty strings, so the in-memory size of the read block, which the estimation is based on,
-- becomes much smaller than the amount of data actually read from disk.
SET apply_string_filters_during_scan=0;

-- The columns cache serves repeated reads from memory, which lowers `ReadCompressedBytes` below the
-- estimate for every query after the first one.
SET use_columns_cache=0;

SET enable_parallel_replicas=1, automatic_parallel_replicas_mode=2, parallel_replicas_local_plan=1, parallel_replicas_index_analysis_only_on_coordinator=1,
    parallel_replicas_for_non_replicated_merge_tree=1, max_parallel_replicas=3, cluster_for_parallel_replicas='parallel_replicas';

set max_threads=4, max_block_size=8192;

-- For runs with the old analyzer

-- Reading of aggregation states from disk will affect `ReadCompressedBytes`
SET max_bytes_before_external_group_by=0, max_bytes_ratio_before_external_group_by=0;

DROP TABLE IF EXISTS t;

-- Statistics are disabled to avoid accounting for them in `ReadCompressedBytes`.
-- Pin the codec to `ZSTD(3)` (the server default): the compact-part input-bytes estimate
-- serializes a sample with `getDefaultCodec`, so the actually-read compressed bytes must use the
-- same codec for the estimate to stay within the test's 2x tolerance. Pinning it explicitly also
-- prevents the test harness from injecting `default_compression_codec='LZ4'` for `no-random-*` tests.
-- No implicit min-max index on `a`: it makes `query_8` take the skip-index top-K path even when reading
-- in order, which keeps the read local with plan-based parallel replicas, so no statistics are collected
-- for it: https://github.com/ClickHouse/ClickHouse/issues/131858
CREATE TABLE t(a UInt64, s String, d Date) ENGINE=MergeTree PARTITION BY toYYYYMM(d) ORDER BY a SETTINGS auto_statistics_types='', index_granularity=8192, min_bytes_for_wide_part = 1e18, default_compression_codec='ZSTD(3)', add_minmax_index_for_numeric_columns = 0;

INSERT INTO t SELECT number, toString(number), today() - INTERVAL (number % 30) DAY FROM numbers(1e6);

SELECT a FROM t FORMAT Null SETTINGS log_comment='query_1';

SELECT s FROM t FORMAT Null SETTINGS log_comment='query_2';

SELECT s, d FROM t FORMAT Null SETTINGS log_comment='query_3';

SELECT a, s, d FROM t FORMAT Null SETTINGS log_comment='query_4';

SELECT COUNT(*) FROM t WHERE a % 10 = 0 FORMAT Null SETTINGS log_comment='query_5';

SELECT COUNT(*) FROM t WHERE a > 10101 FORMAT Null SETTINGS log_comment='query_6', allow_experimental_projection_optimization=0, optimize_use_implicit_projections=0;

SELECT COUNT(*) FROM t WHERE a <= 10101 FORMAT Null SETTINGS log_comment='query_7', allow_experimental_projection_optimization=0, optimize_use_implicit_projections=0;

-- Read in order: otherwise Top-K filtering keeps the read local with plan-based parallel replicas, so no
-- statistics are collected for it: https://github.com/ClickHouse/ClickHouse/issues/131858
SELECT a, s FROM t WHERE s LIKE '1%' ORDER BY a DESC LIMIT 10 FORMAT Null SETTINGS log_comment='query_8', optimize_read_in_order=1;

SET enable_parallel_replicas=0, automatic_parallel_replicas_mode=0;

SYSTEM FLUSH LOGS query_log;

-- Just checking that the estimation is not too far off.
-- The estimate serializes a few sampled blocks with the default codec (`ZSTD(3)`), while the actually
-- read bytes are the full column compressed with the same codec. For highly-compressible columns
-- `ZSTD(3)` compresses the full column noticeably better than the small sample predicts, so the
-- estimate can be up to ~2x the actual read size (and the sampled-block set varies with thread
-- scheduling). Use a 4x tolerance so the check still catches gross misestimation without flaking on
-- this inherent sample-vs-full-column compression gap.
SELECT format('{} {} {}', log_comment, compressed_bytes, statistics_input_bytes)
FROM (
    SELECT
        log_comment,
        ProfileEvents['ReadCompressedBytes'] compressed_bytes,
        ProfileEvents['RuntimeDataflowStatisticsInputBytes'] statistics_input_bytes
    FROM system.query_log
    WHERE (event_date >= yesterday()) AND (event_time >= NOW() - INTERVAL '15 MINUTES') AND (current_database = currentDatabase()) AND (log_comment LIKE 'query_%') AND (type = 'QueryFinish')
    ORDER BY event_time_microseconds
)
WHERE greatest(compressed_bytes, statistics_input_bytes) / least(compressed_bytes, statistics_input_bytes) > 4;

DROP TABLE t;
