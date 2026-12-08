-- Tags: no-random-settings, no-random-merge-tree-settings
-- Test that PrefetchingConcatProcessor is used for read-in-order from a single part.
-- When a single part is split into multiple streams for parallel reading,
-- PrefetchingConcat should be used instead of MergingSorted.

-- The presence of PrefetchingConcat in the pipeline depends on many
-- `MergeTree` and query-plan settings (e.g. `read_in_order_use_virtual_row`,
-- `query_plan_optimize_lazy_materialization`, `index_granularity_bytes`,
-- `min_bytes_for_wide_part`) that interact in non-trivial ways with the
-- splitting/prewhere paths. Rather than enumerate every relevant flag,
-- disable randomization entirely so the test is deterministic.
SET read_in_order_two_level_merge_threshold = 100;
SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0;
SET optimize_aggregation_in_order = 0;
SET optimize_move_to_prewhere = 1;
SET parallel_replicas_local_plan = 1;
SET enable_parallel_replicas = 0;
SET max_threads = 4;
SET optimize_read_in_order = 1;
-- The parallel `LIMIT BY` would partition these sortings by the `LIMIT BY` keys instead.
SET allow_parallel_limit_by = 0;

DROP TABLE IF EXISTS t_prefetching_concat;

CREATE TABLE t_prefetching_concat (path String, value UInt64)
ENGINE = MergeTree ORDER BY path
SETTINGS index_granularity = 8192
AS SELECT concat('path/', toString(number % 100000), '/file.log'), number FROM numbers(1000000);

OPTIMIZE TABLE t_prefetching_concat FINAL;

-- Verify PrefetchingConcat appears in the pipeline for a single-part table
-- with read-in-order and multiple threads.
SELECT 'has_prefetching_concat';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE SELECT * FROM t_prefetching_concat
    WHERE path LIKE '%file.log'
    ORDER BY path
) WHERE explain LIKE '%PrefetchingConcat%';

-- Verify correctness: output must be sorted.
-- Check that no adjacent pair violates ordering using lagInFrame() window function.
SELECT 'correctness';
SELECT count(), countIf(path < prev_path) AS violations FROM (
    SELECT path, lagInFrame(path, 1, '') OVER (ORDER BY rowNumberInAllBlocks()) AS prev_path
    FROM (
        SELECT path FROM t_prefetching_concat
        WHERE path LIKE '%file.log'
        ORDER BY path
    )
);

-- Distinct-in-order runs a parallel pre-distinct transform per stream. PrefetchingConcat
-- must NOT collapse those streams into one (it would serialize the deduplication), even when
-- the read order is applied from plan sorting properties (the `applyOrder` path) rather than by
-- `optimizeDistinctInOrder`. Here the prefix for ORDER BY and DISTINCT is the same, so the order
-- is satisfied via `applyOrder`. Expect no PrefetchingConcat, parallel pre-distinct, sorted output.
SELECT 'no_prefetching_distinct_in_order';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE SELECT DISTINCT path FROM t_prefetching_concat
    WHERE path LIKE '%file.log'
    ORDER BY path
) WHERE explain LIKE '%PrefetchingConcat%'
SETTINGS optimize_distinct_in_order = 1;

SELECT 'distinct_correctness';
SELECT arr = arraySort(arr) AS is_sorted, length(arr) AS n FROM (
    SELECT groupArray(path) AS arr FROM (
        SELECT DISTINCT path FROM t_prefetching_concat
        WHERE path LIKE '%file.log'
        ORDER BY path
    )
) SETTINGS optimize_distinct_in_order = 1;

-- The same, but with a set subquery in the filter, so a set-building step joins the plan.
-- `preferMultipleStreamsForReadingBelow` has to follow the main child of such a step (it has one
-- more child per set subquery), the same way `findReadingStep` does, otherwise the parallel
-- pre-distinct transforms below it would be collapsed into one stream by `PrefetchingConcat`.
-- Expect no PrefetchingConcat, a per-stream pre-distinct plus the final one (at least two
-- `DistinctSortedStreamTransform`), and a sorted merge of the streams.
SELECT 'no_prefetching_distinct_in_order_with_set';
SELECT
    countIf(explain LIKE '%PrefetchingConcat%') AS has_prefetching_concat,
    countIf(explain LIKE '%DistinctSortedStreamTransform%') >= 2 AS has_per_stream_pre_distinct,
    countIf(explain LIKE '%MergingSortedTransform%') > 0 AS keeps_multi_stream_merge
FROM (
    EXPLAIN PIPELINE SELECT DISTINCT path FROM t_prefetching_concat
    WHERE path LIKE '%file.log'
      AND path IN (SELECT concat('path/', toString(number), '/file.log') FROM numbers(500))
    ORDER BY path
) SETTINGS optimize_distinct_in_order = 1;

SELECT 'distinct_in_order_with_set_correctness';
SELECT arr = arraySort(arr) AS is_sorted, length(arr) AS n FROM (
    SELECT groupArray(path) AS arr FROM (
        SELECT DISTINCT path FROM t_prefetching_concat
        WHERE path LIKE '%file.log'
          AND path IN (SELECT concat('path/', toString(number), '/file.log') FROM numbers(500))
        ORDER BY path
    )
) SETTINGS optimize_distinct_in_order = 1;

-- A residual `WHERE` (not pushed into `PREWHERE`) is per-row CPU work above the read step.
-- The old multi-stream path runs it in parallel across streams and merges only at the final
-- sort, while PrefetchingConcat would collapse the streams into one and serialize it. So when a
-- residual filter is present, PrefetchingConcat must NOT be used. Use an explicit PREWHERE to
-- satisfy the per-chunk-work gate and disable prewhere movement so the second predicate stays as
-- a residual FilterStep above the read.
SELECT 'no_prefetching_residual_filter';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE
    SELECT * FROM t_prefetching_concat
    PREWHERE path LIKE '%file.log'
    WHERE value % 7 = 0
    ORDER BY path
) WHERE explain LIKE '%PrefetchingConcat%'
SETTINGS optimize_move_to_prewhere = 0;

-- Correctness: output of the mixed PREWHERE + residual WHERE read must still be globally sorted,
-- and the residual filter must keep exactly the rows it should (compared against an independent
-- count). Both columns must be 1.
SELECT 'residual_filter_correctness';
SELECT
    countIf(path < prev_path) = 0 AS is_sorted,
    count() = (SELECT countIf(value % 7 = 0) FROM t_prefetching_concat WHERE path LIKE '%file.log') AS count_matches
FROM (
    SELECT path, lagInFrame(path, 1, '') OVER (ORDER BY rowNumberInAllBlocks()) AS prev_path
    FROM (
        SELECT path FROM t_prefetching_concat
        PREWHERE path LIKE '%file.log'
        WHERE value % 7 = 0
        ORDER BY path
    )
) SETTINGS optimize_move_to_prewhere = 0;

-- A no-`ORDER BY` `LIMIT BY` whose `BY` columns are a prefix of the sorting key drives read-in-order
-- via `optimizeLimitByInOrder`. `LimitByStep` then runs the optimized per-stream
-- `LimitBySortedStreamTransform` pre-filter on each input stream before the final resize/dedup
-- (`LimitByTransform`). PrefetchingConcat must NOT collapse those streams into one (it would serialize
-- the pre-filter), so a single-part filtered `LIMIT BY` keeps multiple streams, just like
-- aggregation-in-order and distinct-in-order. Expect no PrefetchingConcat and the multi-stream
-- LIMIT BY path (per-stream `LimitBySortedStreamTransform` plus the final `LimitByTransform`).
SELECT 'no_prefetching_limit_by_in_order';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE SELECT path FROM t_prefetching_concat
    PREWHERE path LIKE '%file.log'
    LIMIT 1 BY path
) WHERE explain LIKE '%PrefetchingConcat%'
SETTINGS optimize_limit_by_in_order = 1;

SELECT 'limit_by_in_order_multi_stream';
SELECT
    countIf(explain LIKE '%LimitBySortedStreamTransform%') > 0 AS has_per_stream_prefilter,
    countIf(explain LIKE '%LimitByTransform%') > 0 AS has_final_dedup
FROM (
    EXPLAIN PIPELINE SELECT path FROM t_prefetching_concat
    PREWHERE path LIKE '%file.log'
    LIMIT 1 BY path
)
SETTINGS optimize_limit_by_in_order = 1;

SELECT 'limit_by_in_order_correctness';
SELECT count() = (SELECT uniqExact(path) FROM t_prefetching_concat WHERE path LIKE '%file.log') AS ok
FROM (
    SELECT path FROM t_prefetching_concat
    PREWHERE path LIKE '%file.log'
    LIMIT 1 BY path
)
SETTINGS optimize_limit_by_in_order = 1;

-- The `ORDER BY ... LIMIT BY ...` shape (rather than the no-`ORDER BY` `LIMIT BY` above) drives
-- read-in-order through the `SortingStep` and pushes the `LIMIT BY` into the sort via
-- `pushLimitByIntoSort`. That attaches a per-stream `LimitBySortedStreamTransform` pre-filter
-- (`SortingStep::addPerStreamLimitByIfNeeded`) which only runs while the pipeline still has
-- multiple streams. As with the no-`ORDER BY` path, PrefetchingConcat must NOT collapse those
-- streams into one (it would skip the pre-filter and serialize the reduction). Expect no
-- PrefetchingConcat.
SELECT 'no_prefetching_order_by_limit_by';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE SELECT path FROM t_prefetching_concat
    PREWHERE path LIKE '%file.log'
    ORDER BY path
    LIMIT 1 BY path
) WHERE explain LIKE '%PrefetchingConcat%'
SETTINGS query_plan_push_limit_by_into_sort = 1;

-- The streams stay parallel: the per-stream `LimitBySortedStreamTransform` prefilter appears under
-- the read (in addition to the final one above the sort, so at least two occurrences), and the
-- streams are merged by a `MergingSortedTransform` inside the sort. Had PrefetchingConcat collapsed
-- the read to one stream, the prefilter would be skipped (a single occurrence) and there would be
-- no `MergingSortedTransform`.
SELECT 'order_by_limit_by_multi_stream';
SELECT
    countIf(explain LIKE '%LimitBySortedStreamTransform%') >= 2 AS has_per_stream_prefilter,
    countIf(explain LIKE '%MergingSortedTransform%') > 0 AS keeps_multi_stream_merge
FROM (
    EXPLAIN PIPELINE SELECT path FROM t_prefetching_concat
    PREWHERE path LIKE '%file.log'
    ORDER BY path
    LIMIT 1 BY path
)
SETTINGS query_plan_push_limit_by_into_sort = 1;

SELECT 'order_by_limit_by_correctness';
SELECT
    countIf(path < prev_path) = 0 AS is_sorted,
    count() = (SELECT uniqExact(path) FROM t_prefetching_concat WHERE path LIKE '%file.log') AS count_matches
FROM (
    SELECT path, lagInFrame(path, 1, '') OVER (ORDER BY rowNumberInAllBlocks()) AS prev_path
    FROM (
        SELECT path FROM t_prefetching_concat
        PREWHERE path LIKE '%file.log'
        ORDER BY path
        LIMIT 1 BY path
    )
) SETTINGS query_plan_push_limit_by_into_sort = 1;

-- With a `LIMIT`, the later streams are usually never consumed, so prefetching them only
-- competes with the current stream. Expect no PrefetchingConcat and a correct result.
SELECT 'no_prefetching_order_by_limit';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE SELECT * FROM t_prefetching_concat
    WHERE path LIKE '%file.log'
    ORDER BY path
    LIMIT 10
) WHERE explain LIKE '%PrefetchingConcat%';

SELECT 'order_by_limit_correctness';
SELECT arraySort(groupArray(path)) = (SELECT arraySort(groupArray(path)) FROM (SELECT path FROM t_prefetching_concat ORDER BY path LIMIT 10 SETTINGS optimize_read_in_order = 0))
FROM (
    SELECT path FROM t_prefetching_concat
    WHERE path LIKE '%file.log'
    ORDER BY path
    LIMIT 10
);

DROP TABLE t_prefetching_concat;

-- PrefetchingConcat should NOT be used with multiple parts whose ranges
-- are in reverse order after the split (the splitting takes parts from the back).
DROP TABLE IF EXISTS t_prefetching_concat_multi;
CREATE TABLE t_prefetching_concat_multi (key UInt64, value String)
ENGINE = MergeTree ORDER BY key
SETTINGS index_granularity = 8192;
SYSTEM STOP MERGES t_prefetching_concat_multi;
INSERT INTO t_prefetching_concat_multi SELECT number, toString(number) FROM numbers(100000);
INSERT INTO t_prefetching_concat_multi SELECT number + 100000, toString(number) FROM numbers(100000);
INSERT INTO t_prefetching_concat_multi SELECT number + 200000, toString(number) FROM numbers(100000);

SELECT 'no_prefetching_multi_part';
SELECT count() > 0 FROM (
    EXPLAIN PIPELINE SELECT * FROM t_prefetching_concat_multi
    WHERE value LIKE '%5%'
    ORDER BY key
) WHERE explain LIKE '%PrefetchingConcat%';

DROP TABLE t_prefetching_concat_multi;
