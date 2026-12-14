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
SETTINGS index_granularity = 16, index_granularity_bytes = 10485760, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0;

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

-- 1a. Window PARTITION BY id (optimizeWindowByLayers -> single-column borders on id).
SELECT count() > 0
FROM (
    EXPLAIN PIPELINE
    SELECT id, sum(v) OVER (PARTITION BY id ORDER BY bucket)
    FROM t_range_tuple_lc
    SETTINGS optimize_read_in_window_order = 1
)
WHERE explain LIKE '%FilterSortedStreamByRange%';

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

-- 1b. Aggregation in order (`count(DISTINCT id)`).
SELECT count() > 0
FROM (
    EXPLAIN PIPELINE
    SELECT count(DISTINCT id)
    FROM t_range_tuple_lc
    SETTINGS optimize_aggregation_in_order = 1, read_in_order_two_level_merge_threshold = 1
)
WHERE explain LIKE '%FilterSortedStreamByRange%';

SELECT
    (SELECT count(DISTINCT id) FROM t_range_tuple_lc SETTINGS max_threads = 4, max_block_size = 11, optimize_aggregation_in_order = 1, read_in_order_two_level_merge_threshold = 1)
    =
    (SELECT count(DISTINCT id) FROM t_range_tuple_lc SETTINGS max_threads = 1, optimize_aggregation_in_order = 0);

-- 1c. Merge join sharded by primary key ranges on `id`.
SELECT count() > 0
FROM (
    EXPLAIN PIPELINE
    SELECT count()
    FROM t_range_tuple_lc AS l
    JOIN t_range_tuple_lc AS r ON l.id = r.id
    SETTINGS join_algorithm = 'full_sorting_merge', query_plan_join_shard_by_pk_ranges = 1, optimize_read_in_order = 1
)
WHERE explain LIKE '%FilterSortedStreamByRange%';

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

-- 1d. Query condition cache safety when FilterSortedStreamByRange drops whole chunks in other layers.
-- First run populates the query condition cache under layered window read with a selective WHERE filter;
-- a subsequent non-layered read must still see all matching rows without false cache hits.
SELECT count()
FROM (
    SELECT id, sum(v) OVER (PARTITION BY id ORDER BY bucket) AS s
    FROM t_range_tuple_lc
    WHERE v = 3999
    SETTINGS max_threads = 4, max_block_size = 16, optimize_read_in_window_order = 1, use_query_condition_cache = 1
);

SELECT count()
FROM t_range_tuple_lc
WHERE v = 3999
SETTINGS max_threads = 1, use_query_condition_cache = 1;

DROP TABLE t_range_tuple_lc;

-- 2. String single-column primary key with ReplacingMergeTree FINAL and reverse-order fallback.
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

SELECT count() > 0
FROM (
    EXPLAIN PIPELINE
    SELECT count(), sum(payload) FROM t_range_string_final FINAL
)
WHERE explain LIKE '%FilterSortedStreamByRange%';

SELECT count(), sum(payload)
FROM t_range_string_final FINAL
SETTINGS max_threads = 4, max_block_size = 11;

-- Reverse-order FINAL read (`ORDER BY k DESC`) exercises the fail-closed expression fallback.
SELECT
    (SELECT groupArray((k, payload)) FROM (SELECT k, payload FROM t_range_string_final FINAL ORDER BY k DESC LIMIT 50 SETTINGS max_threads = 4, max_block_size = 11, optimize_read_in_order = 1))
    =
    (SELECT groupArray((k, payload)) FROM (SELECT k, payload FROM t_range_string_final FINAL ORDER BY k DESC LIMIT 50 SETTINGS max_threads = 1, optimize_read_in_order = 0));

DROP TABLE t_range_string_final;

-- 3. Descending leading key (`k DESC`) fails closed cleanly.
DROP TABLE IF EXISTS t_range_desc_key;
CREATE TABLE t_range_desc_key
(
    k UInt64,
    b UInt64,
    v UInt64
)
ENGINE = MergeTree
ORDER BY (k DESC, b)
SETTINGS index_granularity = 16, index_granularity_bytes = 10485760, use_const_adaptive_granularity = 0, min_bytes_for_wide_part = 0;

SYSTEM STOP MERGES t_range_desc_key;
INSERT INTO t_range_desc_key SELECT number % 300, number, number + 1 FROM numbers(3000);
INSERT INTO t_range_desc_key SELECT number % 300, number + 10000, number + 5 FROM numbers(3000);

SELECT
    (SELECT uniqExact(k) FROM t_range_desc_key SETTINGS max_threads = 4, max_block_size = 9, optimize_aggregation_in_order = 1, read_in_order_two_level_merge_threshold = 1)
    =
    (SELECT uniqExact(k) FROM t_range_desc_key SETTINGS max_threads = 1, optimize_aggregation_in_order = 0);

DROP TABLE t_range_desc_key;
