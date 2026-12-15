-- Tags: no-parallel
-- Tag no-parallel: asserts QueryConditionCacheHits on the instance-wide query condition cache; sibling tests clear it.
-- Exercises FilterSortedStreamByRange single-leading-key endpoint fast-path across
-- window-by-layers, aggregation-in-order, merge-join-by-PK-ranges, FINAL, and query condition cache.

-- Disable force_primary_key_reverse_order: reference pins EXPLAIN PIPELINE for ascending-key layered window read.
SET force_primary_key_reverse_order = 0,
    max_threads = 4,
    enable_parallel_replicas = 0,
    optimize_read_in_order = 1,
    optimize_sorting_by_input_stream_properties = 1,
    query_plan_reuse_storage_ordering_for_window_functions = 1,
    optimize_aggregation_in_order = 1,
    optimize_uniq_exact_radix_partitioning = 0,
    allow_distinct_partitions_independently = 0,
    force_distinct_partitions_independently = 0,
    max_bytes_before_external_sort = 0,
    max_bytes_ratio_before_external_sort = 0,
    max_bytes_before_external_group_by = 0,
    max_bytes_ratio_before_external_group_by = 0,
    max_bytes_before_external_join = 0,
    max_bytes_ratio_before_external_join = 0,
    do_not_merge_across_partitions_select_final = 0;

-- 1. Tuple(UInt64, LowCardinality(UUID)) leading key (TimeSeries id shape) with >256 distinct UUIDs
-- so part chunks carry UInt16 LowCardinality indexes while 1-row border columns carry UInt8 indexes.
DROP TABLE IF EXISTS t_range_tuple_lc;
CREATE TABLE t_range_tuple_lc
(
    id Tuple(UInt64, LowCardinality(UUID)),
    bucket UInt64,
    v UInt64
)
ENGINE = MergeTree
ORDER BY (id, bucket)
SETTINGS index_granularity = 16, index_granularity_bytes = 10485760, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0, auto_statistics_types = '';

SYSTEM STOP MERGES t_range_tuple_lc;

INSERT INTO t_range_tuple_lc
SELECT
    (intDiv(number, 8), toUUID(concat('00000000-0000-0000-0000-', leftPad(toString((number % 300) + 1), 12, '0')))),
    number % 8,
    number + 1
FROM numbers(4000);

INSERT INTO t_range_tuple_lc
SELECT
    (intDiv(number, 8), toUUID(concat('00000000-0000-0000-0000-', leftPad(toString((number % 300) + 1), 12, '0')))),
    (number % 8) + 100,
    number + 10001
FROM numbers(4000);

-- 1a. Window PARTITION BY id (optimizeWindowByLayers -> single-column borders on id -> KeyRange fast-path ON).
SELECT
    countIf(explain LIKE '%FilterSortedStreamByRange%') > 0,
    countIf(explain LIKE '%Description: filter values in%') > 0,
    countIf(explain LIKE '%Description: filter values in%(key range)') = countIf(explain LIKE '%Description: filter values in%')
FROM (
    EXPLAIN PIPELINE
    SELECT id, sum(v) OVER (PARTITION BY id ORDER BY bucket)
    FROM t_range_tuple_lc
    SETTINGS optimize_read_in_window_order = 1
);

SELECT
    (
        SELECT (count(), sum(s), groupBitXor(cityHash64(id.1, toString(id.2), bucket, s)))
        FROM (
            SELECT id, bucket, sum(v) OVER (PARTITION BY id ORDER BY bucket) AS s
            FROM t_range_tuple_lc
            SETTINGS max_threads = 4, max_block_size = 11, optimize_read_in_window_order = 1
        )
    )
    =
    (
        SELECT (count(), sum(s), groupBitXor(cityHash64(id.1, toString(id.2), bucket, s)))
        FROM (
            SELECT id, bucket, sum(v) OVER (PARTITION BY id ORDER BY bucket) AS s
            FROM t_range_tuple_lc
            SETTINGS max_threads = 1, optimize_read_in_window_order = 0, query_plan_reuse_storage_ordering_for_window_functions = 0
        )
    );

-- 1b. Aggregation in order (`count(DISTINCT id)` -> single-column borders -> KeyRange fast-path ON).
SELECT
    countIf(explain LIKE '%FilterSortedStreamByRange%') > 0,
    countIf(explain LIKE '%Description: filter values in%') > 0,
    countIf(explain LIKE '%Description: filter values in%(key range)') = countIf(explain LIKE '%Description: filter values in%')
FROM (
    EXPLAIN PIPELINE
    SELECT count(DISTINCT id)
    FROM t_range_tuple_lc
    SETTINGS optimize_aggregation_in_order = 1, read_in_order_two_level_merge_threshold = 1
);

SELECT
    (SELECT count(DISTINCT id) FROM t_range_tuple_lc SETTINGS max_threads = 4, max_block_size = 11, optimize_aggregation_in_order = 1, read_in_order_two_level_merge_threshold = 1)
    =
    (SELECT count(DISTINCT id) FROM t_range_tuple_lc SETTINGS max_threads = 1, optimize_aggregation_in_order = 0);

-- 1c. Merge join sharded by primary key ranges on `id` -> KeyRange fast-path ON.
SELECT
    countIf(explain LIKE '%FilterSortedStreamByRange%') > 0,
    countIf(explain LIKE '%Description: filter values in%') > 0,
    countIf(explain LIKE '%Description: filter values in%(key range)') = countIf(explain LIKE '%Description: filter values in%')
FROM (
    EXPLAIN PIPELINE
    SELECT count()
    FROM t_range_tuple_lc AS l
    JOIN t_range_tuple_lc AS r ON l.id = r.id
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1
);

SELECT
    (
        SELECT (count(), sum(l.v + r.v))
        FROM t_range_tuple_lc AS l
        JOIN t_range_tuple_lc AS r ON l.id = r.id
        SETTINGS max_threads = 4, max_block_size = 13, join_algorithm = 'full_sorting_merge', query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1
    )
    =
    (
        SELECT (count(), sum(l.v + r.v))
        FROM t_range_tuple_lc AS l
        JOIN t_range_tuple_lc AS r ON l.id = r.id
        SETTINGS max_threads = 1, join_algorithm = 'hash'
    );

DROP TABLE t_range_tuple_lc;

-- 1a-neg. Negative control for window-by-layers: Array(UInt64) leading key uses optimizeWindowByLayers
-- + FilterSortedStreamByRange, while KeyRange fails closed to expression probe (no `(key range)`).
DROP TABLE IF EXISTS t_range_window_array_pk;
CREATE TABLE t_range_window_array_pk
(
    k Array(UInt64),
    bucket UInt64,
    v UInt64
)
ENGINE = MergeTree
ORDER BY (k, bucket)
SETTINGS index_granularity = 16, index_granularity_bytes = 10485760, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_range_window_array_pk;
INSERT INTO t_range_window_array_pk SELECT [intDiv(number, 8), number % 3], number % 8, number + 1 FROM numbers(4000);
INSERT INTO t_range_window_array_pk SELECT [intDiv(number, 8), number % 3], (number % 8) + 100, number + 10001 FROM numbers(4000);

SELECT
    countIf(explain LIKE '%FilterSortedStreamByRange%') > 0,
    countIf(explain LIKE '%Description: filter values in%') > 0,
    countIf(explain LIKE '%(key range)%') = 0
FROM (
    EXPLAIN PIPELINE
    SELECT k, sum(v) OVER (PARTITION BY k ORDER BY bucket)
    FROM t_range_window_array_pk
    SETTINGS optimize_read_in_window_order = 1
);

SELECT
    (
        SELECT (count(), sum(s), groupBitXor(cityHash64(k[1], k[2], bucket, s)))
        FROM (
            SELECT k, bucket, sum(v) OVER (PARTITION BY k ORDER BY bucket) AS s
            FROM t_range_window_array_pk
            SETTINGS max_threads = 4, max_block_size = 11, optimize_read_in_window_order = 1
        )
    )
    =
    (
        SELECT (count(), sum(s), groupBitXor(cityHash64(k[1], k[2], bucket, s)))
        FROM (
            SELECT k, bucket, sum(v) OVER (PARTITION BY k ORDER BY bucket) AS s
            FROM t_range_window_array_pk
            SETTINGS max_threads = 1, optimize_read_in_window_order = 0, query_plan_reuse_storage_ordering_for_window_functions = 0
        )
    );

DROP TABLE t_range_window_array_pk;

-- 1d. Query condition cache safety across layer boundaries when FilterTransform runs ABOVE FilterSortedStreamByRange:
-- - Outer query consumes `sum(s)` so the window step cannot be pruned.
-- - `optimize_move_to_prewhere = 0` keeps `FilterTransform` (`WHERE v = 999999`) above `FilterSortedStreamByRange`.
-- - Single part of 320 rows (20 granules x 16 rows) read across 2 window layers splits at granule 10 (`row 160`):
--   Layer 0 `(-inf, border]` reads granule 10 (`rows 160..175`), keeps `row 160` (`v = 1`), and drops `rows 161..175`
--   (including `row 168`, where `v = 999999` lives!) via `Straddles` (`has_dropped_rows = true`).
--   Meanwhile, the 17 non-matching interior `AllPass` granules populate the query condition cache.
-- - Subsequent cached runs must record `QueryConditionCacheHits > 0`, skip cached marks (`SelectedMarks < 20`),
--   and still preserve all 3 matching rows (including `row 168` on the straddling boundary granule!).
DROP TABLE IF EXISTS t_range_qcc_boundary;
CREATE TABLE t_range_qcc_boundary
(
    id Tuple(UInt64, LowCardinality(UUID)),
    bucket UInt64,
    v UInt64
)
ENGINE = MergeTree
ORDER BY (id, bucket)
SETTINGS index_granularity = 16, index_granularity_bytes = 10485760, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0, auto_statistics_types = '';

SYSTEM STOP MERGES t_range_qcc_boundary;

INSERT INTO t_range_qcc_boundary
SELECT
    (number, toUUID(concat('00000000-0000-0000-0000-', leftPad(toString((number % 300) + 1), 12, '0')))),
    number % 4,
    if(number % 16 = 8 AND number >= 144 AND number < 192, 999999, 1)
FROM numbers(320);

SELECT
    minIf(line_no, explain LIKE '%FilterTransform%') < minIf(line_no, explain LIKE '%FilterSortedStreamByRange%'),
    countIf(explain LIKE '%Description: filter values in%(key range)') = 2
FROM (
    SELECT rowNumberInAllBlocks() AS line_no, explain
    FROM (
        EXPLAIN PIPELINE
        SELECT count(), sum(s)
        FROM (
            SELECT id, sum(v) OVER (PARTITION BY id ORDER BY bucket) AS s
            FROM t_range_qcc_boundary
            WHERE v = 999999
        )
        SETTINGS max_threads = 2, max_block_size = 16, optimize_read_in_window_order = 1, optimize_move_to_prewhere = 0, use_query_condition_cache = 1
    )
);

SELECT count(), sum(s)
FROM (
    SELECT id, sum(v) OVER (PARTITION BY id ORDER BY bucket) AS s
    FROM t_range_qcc_boundary
    WHERE v = 999999
)
SETTINGS max_threads = 2, max_block_size = 16, optimize_read_in_window_order = 1, optimize_move_to_prewhere = 0, use_query_condition_cache = 1, log_comment = '06016_qcc_populate';

SELECT count(), sum(s)
FROM (
    SELECT id, sum(v) OVER (PARTITION BY id ORDER BY bucket) AS s
    FROM t_range_qcc_boundary
    WHERE v = 999999
)
SETTINGS max_threads = 2, max_block_size = 16, optimize_read_in_window_order = 1, optimize_move_to_prewhere = 0, use_query_condition_cache = 1, log_comment = '06016_qcc_reuse_window';

SELECT count(), sum(v)
FROM t_range_qcc_boundary
WHERE v = 999999
SETTINGS max_threads = 1, optimize_move_to_prewhere = 0, use_query_condition_cache = 1, log_comment = '06016_qcc_reuse_plain';

SYSTEM FLUSH LOGS query_log;

SELECT
    log_comment,
    ProfileEvents['QueryConditionCacheHits'] > 0,
    ProfileEvents['SelectedMarks'] < 20
FROM system.query_log
WHERE current_database = currentDatabase()
    AND type = 'QueryFinish'
    AND log_comment IN ('06016_qcc_reuse_window', '06016_qcc_reuse_plain')
ORDER BY log_comment;

DROP TABLE t_range_qcc_boundary;

-- 2. String single-column primary key with ReplacingMergeTree FINAL (positive control).
DROP TABLE IF EXISTS t_range_string_final;
CREATE TABLE t_range_string_final
(
    k String,
    ver UInt64,
    payload UInt64
)
ENGINE = ReplacingMergeTree(ver)
ORDER BY k
SETTINGS index_granularity = 16, index_granularity_bytes = 10485760, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_range_string_final;

INSERT INTO t_range_string_final SELECT concat('key_', leftPad(toString(number), 5, '0')), 1, number FROM numbers(2000);
INSERT INTO t_range_string_final SELECT concat('key_', leftPad(toString(number), 5, '0')), 2, number * 10 FROM numbers(500, 1000);

SELECT
    countIf(explain LIKE '%FilterSortedStreamByRange%') > 0,
    countIf(explain LIKE '%Description: filter values in%') > 0,
    countIf(explain LIKE '%Description: filter values in%(key range)') = countIf(explain LIKE '%Description: filter values in%')
FROM (
    EXPLAIN PIPELINE
    SELECT count(), sum(payload) FROM t_range_string_final FINAL
);

SELECT count(), sum(payload)
FROM t_range_string_final FINAL
SETTINGS max_threads = 4, max_block_size = 11;

-- Reverse-stream read (`ReadType::InReverseOrder`) over an ascending key table with `(key range)` active,
-- crossing layer borders via `OFFSET` (regression check for descending monotonic chunks).
SELECT
    countIf(explain LIKE '%FilterSortedStreamByRange%') > 0,
    countIf(explain LIKE '%Description: filter values in%(key range)') = countIf(explain LIKE '%Description: filter values in%')
FROM (
    EXPLAIN PIPELINE
    SELECT k, payload FROM t_range_string_final FINAL ORDER BY k DESC LIMIT 25 OFFSET 745
    SETTINGS max_threads = 4, max_final_threads = 4, optimize_read_in_order = 1, optimize_read_in_reverse_order_final = 1
);

SELECT
    (SELECT groupArray((k, payload)) FROM (SELECT k, payload FROM t_range_string_final FINAL ORDER BY k DESC LIMIT 25 OFFSET 745 SETTINGS max_threads = 4, max_final_threads = 4, max_block_size = 11, optimize_read_in_order = 1, optimize_read_in_reverse_order_final = 1))
    =
    (SELECT groupArray((k, payload)) FROM (SELECT k, payload FROM t_range_string_final FINAL ORDER BY k DESC LIMIT 25 OFFSET 745 SETTINGS max_threads = 1, optimize_read_in_order = 0, optimize_read_in_reverse_order_final = 0));

DROP TABLE t_range_string_final;

-- 3. Descending leading key (`ORDER BY k DESC`) negative control on ReplacingMergeTree FINAL:
-- FilterSortedStreamByRange is present (`in_reverse_order = true`), `(key range)` is absent.
DROP TABLE IF EXISTS t_range_desc_final;
CREATE TABLE t_range_desc_final
(
    k String,
    ver UInt64,
    payload UInt64
)
ENGINE = ReplacingMergeTree(ver)
ORDER BY k DESC
SETTINGS index_granularity = 16, index_granularity_bytes = 10485760, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_range_desc_final;
INSERT INTO t_range_desc_final SELECT concat('key_', leftPad(toString(number), 5, '0')), 1, number FROM numbers(2000);
INSERT INTO t_range_desc_final SELECT concat('key_', leftPad(toString(number), 5, '0')), 2, number * 10 FROM numbers(500, 1000);

SELECT
    countIf(explain LIKE '%FilterSortedStreamByRange%') > 0,
    countIf(explain LIKE '%Description: filter values in%') > 0,
    countIf(explain LIKE '%(key range)%') = 0
FROM (
    EXPLAIN PIPELINE
    SELECT count(), sum(payload) FROM t_range_desc_final FINAL
);

SELECT count(), sum(payload)
FROM t_range_desc_final FINAL
SETTINGS max_threads = 4, max_block_size = 11;

DROP TABLE t_range_desc_final;
