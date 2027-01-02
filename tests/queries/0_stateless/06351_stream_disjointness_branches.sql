-- Stream disjointness in the query plan: the fallbacks of `applyStreamDisjointness` that keep a query
-- correct when a per-partition optimization is refused, either by its setting or because the step's keys
-- do not determine the incoming partition key.
-- Expected behaviour: `allow_distinct_partitions_independently`, `allow_window_partitions_independently`,
-- `allow_limit_by_partitions_independently` and `allow_creating_set_partitions_independently`
-- (src/Core/Settings.cpp) only choose how rows are spread over the streams, never the result.
-- Every refused decision is asserted twice: on the pipeline, as a pair that differs only in that
-- decision, so a wrongly taken or wrongly skipped step is visible; and on the result, so the fallback
-- is also correct. The pipeline column `scatters` counts `ScatterByPartitionTransform x 3 1 -> 3`, so
-- the 3-stream layout is part of every assertion.
-- The input has 3 real read streams (`numbers_mt`, `max_threads = 3`, `max_block_size = 1`), so a window
-- `PARTITION BY` sort really redistributes rows. gcd(4, 3) = 1, so each (a, b) pair occurs once, each `a`
-- holds 3 rows, `rank() OVER (PARTITION BY a ORDER BY b)` is 1, 2, 3 inside every `a`, `sum(r1)` over the
-- table is 24, and (a, r1) is unique over the 12 rows.

SET query_plan_enable_multithreading_after_window_functions = 0, allow_parallel_distinct = 1;
SET max_threads = 3, max_block_size = 1;
-- The randomizer of `tests/clickhouse-test` also varies these three. The first two decide the shape of
-- the `DISTINCT` fallback, the third the key columns that `CreatingSetStep` sees.
SET force_distinct_partitions_independently = 0, optimize_distinct_in_order = 1;
SET enable_add_distinct_to_in_subqueries = 0, group_by_two_level_threshold = 0;
-- `tests/config/users.d/limits.yaml` sets `max_rows_to_group_by`, `max_rows_to_sort` and
-- `max_bytes_to_sort` to 10G. Each of them is a second, independent reason to keep a merge
-- (`AggregatingStep` for the first, the window `SortingStep` for the other two), so all three are pinned
-- to 0: the setting named in each case below is then the only reason left.
SET max_rows_to_group_by = 0, max_rows_to_sort = 0, max_bytes_to_sort = 0;

DROP VIEW IF EXISTS sd_window;
CREATE VIEW sd_window AS
SELECT a, b, rank() OVER (PARTITION BY a ORDER BY b) AS r1
FROM (SELECT number % 4 AS a, number % 3 AS b FROM numbers_mt(12));

-- `DISTINCT a, r1`, the keys determine the window partition `a`. Refused by its setting, the step falls
-- back to one merged stream; allowed, it deduplicates the 3 streams in place. Columns: scatters, merges
-- of 3 streams into 1, single-stream `DISTINCT` steps.
SELECT 'distinct-off', countIf(match(explain, 'ScatterByPartitionTransform . 3 1 . 3$')),
       countIf(match(explain, 'Resize 3 . 1$')), countIf(match(explain, 'ExternalDistinctTransform$'))
FROM (EXPLAIN PIPELINE SELECT DISTINCT a, r1 FROM sd_window SETTINGS allow_distinct_partitions_independently = 0);
SELECT 'distinct-on', countIf(match(explain, 'ScatterByPartitionTransform . 3 1 . 3$')),
       countIf(match(explain, 'Resize 3 . 1$')), countIf(match(explain, 'ExternalDistinctTransform$'))
FROM (EXPLAIN PIPELINE SELECT DISTINCT a, r1 FROM sd_window SETTINGS allow_distinct_partitions_independently = 1);
SELECT count() FROM (SELECT DISTINCT a, r1 FROM sd_window) SETTINGS allow_distinct_partitions_independently = 0;
SELECT count() FROM (SELECT DISTINCT a, r1 FROM sd_window) SETTINGS allow_distinct_partitions_independently = 1;

-- `DISTINCT r1` with the optimization allowed: `r1` does not determine the partition key `a`, so the
-- streams are merged and scattered again on `r1`. Deduplicating in place would emit the ranks 1, 2, 3 of
-- every stream, up to 9 rows instead of 3.
SELECT 'distinct-unrelated', countIf(match(explain, 'ScatterByPartitionTransform . 3 1 . 3$')),
       countIf(match(explain, 'Resize 3 . 1$')), countIf(match(explain, 'ExternalDistinctTransform$'))
FROM (EXPLAIN PIPELINE SELECT DISTINCT r1 FROM sd_window SETTINGS allow_distinct_partitions_independently = 1);
SELECT count() FROM (SELECT DISTINCT r1 FROM sd_window) SETTINGS allow_distinct_partitions_independently = 1;

-- Two window sorts on the same `PARTITION BY a`. Refused by its setting, the second sort scatters again;
-- allowed, it reuses the incoming layout. The ranks are per partition either way.
SELECT 'window-off', countIf(match(explain, 'ScatterByPartitionTransform . 3 1 . 3$'))
FROM (EXPLAIN PIPELINE SELECT a, r1, rank() OVER (PARTITION BY a ORDER BY r1 DESC) AS r2
      FROM sd_window SETTINGS allow_window_partitions_independently = 0);
SELECT 'window-on', countIf(match(explain, 'ScatterByPartitionTransform . 3 1 . 3$'))
FROM (EXPLAIN PIPELINE SELECT a, r1, rank() OVER (PARTITION BY a ORDER BY r1 DESC) AS r2
      FROM sd_window SETTINGS allow_window_partitions_independently = 1);
SELECT count(), sum(r1), sum(r2) FROM (SELECT a, r1, rank() OVER (PARTITION BY a ORDER BY r1 DESC) AS r2
    FROM sd_window) SETTINGS allow_window_partitions_independently = 0;
SELECT count(), sum(r1), sum(r2) FROM (SELECT a, r1, rank() OVER (PARTITION BY a ORDER BY r1 DESC) AS r2
    FROM sd_window) SETTINGS allow_window_partitions_independently = 1;

-- `OVER ()` has no sort description: it merges the scattered streams into one, so disjointness stops
-- there and the `DISTINCT` above runs on a single stream even with the optimization allowed. Columns:
-- scatters, single-stream windows, single-stream `DISTINCT` steps. Every row sees the total 24.
SELECT 'window-over-all', countIf(match(explain, 'ScatterByPartitionTransform . 3 1 . 3$')),
       countIf(match(explain, 'WindowTransform$')), countIf(match(explain, 'ExternalDistinctTransform$'))
FROM (EXPLAIN PIPELINE SELECT DISTINCT a, sum(r1) OVER () AS s FROM sd_window
      SETTINGS allow_distinct_partitions_independently = 1);
SELECT count(), sum(s) FROM (SELECT DISTINCT a, sum(r1) OVER () AS s FROM sd_window)
SETTINGS allow_distinct_partitions_independently = 1;

-- `LIMIT 3 BY a` over the disjoint streams. Refused by its setting, `LIMIT BY` merges them into one
-- stream first; allowed, it runs per stream. Columns: single-stream `LIMIT BY` steps, merges into 1.
SELECT 'limit-by-off', countIf(match(explain, 'ExternalLimitByTransform$')),
       countIf(match(explain, 'Resize 3 . 1$'))
FROM (EXPLAIN PIPELINE SELECT a, r1 FROM sd_window LIMIT 3 BY a
      SETTINGS allow_limit_by_partitions_independently = 0);
SELECT 'limit-by-on', countIf(match(explain, 'ExternalLimitByTransform$')),
       countIf(match(explain, 'Resize 3 . 1$'))
FROM (EXPLAIN PIPELINE SELECT a, r1 FROM sd_window LIMIT 3 BY a
      SETTINGS allow_limit_by_partitions_independently = 1);
SELECT count(), sum(r1) FROM (SELECT a, r1 FROM sd_window LIMIT 3 BY a)
SETTINGS allow_limit_by_partitions_independently = 0;

-- `GROUPING SETS` may not skip its merge even when every other condition holds: the keys (a, r1) are
-- non-empty and determine the partition key `a`, and `max_rows_to_group_by` is 0 above, so the
-- grouping-set exclusion is the only reason the per-set hash tables of the 3 streams are still merged
-- (`Resize x 2 3 -> 1`, asserted below). Without that exclusion each stream would emit its own groups and
-- the count would exceed the 4 values of `a` plus the 3 values of `r1`.
SELECT 'grouping-sets', countIf(match(explain, 'ScatterByPartitionTransform . 3 1 . 3$')),
       countIf(match(explain, 'Resize . 2 3 . 1$'))
FROM (EXPLAIN PIPELINE SELECT a, r1, count() FROM sd_window GROUP BY GROUPING SETS ((a), (r1)));
SELECT count() FROM (SELECT a, r1, count() FROM sd_window GROUP BY GROUPING SETS ((a), (r1)));

-- The set of `IN (subquery)`: `enablePreliminaryDistinct` adds a per-stream `DistinctTransform x 3` in
-- front of the set fill. It is absent when the setting refuses it, present when the set keys determine
-- the partition key `a`, and absent again when the set is keyed on `r1`, which does not determine `a`.
-- The set fill deduplicates in any case, so the membership counts stay 4 and 3.
SELECT 'set-off', countIf(match(explain, 'DistinctTransform . 3$'))
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(4) WHERE number IN (SELECT a FROM sd_window WHERE r1 = 1)
      SETTINGS allow_creating_set_partitions_independently = 0);
SELECT 'set-on', countIf(match(explain, 'DistinctTransform . 3$'))
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(4) WHERE number IN (SELECT a FROM sd_window WHERE r1 = 1)
      SETTINGS allow_creating_set_partitions_independently = 1);
SELECT 'set-unrelated', countIf(match(explain, 'DistinctTransform . 3$'))
FROM (EXPLAIN PIPELINE SELECT count() FROM numbers(4) WHERE number IN (SELECT r1 FROM sd_window)
      SETTINGS allow_creating_set_partitions_independently = 1);
SELECT count() FROM numbers(4) WHERE number IN (SELECT a FROM sd_window WHERE r1 = 1)
SETTINGS allow_creating_set_partitions_independently = 0;
SELECT count() FROM numbers(4) WHERE number IN (SELECT r1 FROM sd_window)
SETTINGS allow_creating_set_partitions_independently = 1;

DROP VIEW sd_window;
