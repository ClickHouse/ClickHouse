-- Tags: no-parallel, no-parallel-replicas
-- Tag no-parallel: uses the server-wide part aggregation cache and drops it
-- Tag no-parallel-replicas: the part aggregation cache is intentionally not used for parallel-replica reads

-- `optimizeUsePartAggregationCache` must run the index analysis of `ReadFromMergeTree` before it
-- captures the parts: the populator then reads only the mark ranges selected by the primary key,
-- not whole parts. It also replaces the read step, so it must enforce `max_partitions_to_read` itself
-- on both the cold and the warm cache path.

-- The functional-test config (`tests/config/users.d/limits.yaml`) sets `max_rows_to_group_by` and
-- read limits, on which the optimization fails closed; pin them to 0 so the cache is exercised (as in
-- `04033_part_aggregation_cache`). Disable the other optimizations that would analyze the ranges on
-- their own, so this test checks that the cache optimization does it.
SET allow_experimental_part_aggregation_cache = 1, optimize_aggregation_in_order = 0, enable_memory_bound_merging_of_aggregation_results = 0, max_rows_to_group_by = 0, max_rows_to_read = 0, max_bytes_to_read = 0, max_rows_to_read_leaf = 0, max_bytes_to_read_leaf = 0;
SET optimize_use_projections = 0, optimize_move_to_prewhere = 0, use_query_condition_cache = 0;

SYSTEM DROP PART AGGREGATION CACHE;

-- Selected ranges on a cold cache.
DROP TABLE IF EXISTS t_part_agg_cache_ranges;
CREATE TABLE t_part_agg_cache_ranges (k UInt32, g UInt32, v UInt64) ENGINE = MergeTree ORDER BY k
    SETTINGS index_granularity = 1000, index_granularity_bytes = 0;
SYSTEM STOP MERGES t_part_agg_cache_ranges;
INSERT INTO t_part_agg_cache_ranges SELECT number, number % 3, number FROM numbers(100000);

SELECT g, sum(v) FROM t_part_agg_cache_ranges WHERE k < 1000 GROUP BY g ORDER BY g SETTINGS log_comment = '06016_cold_selective';

-- The optimization was applied: the selected part is cached.
SELECT count() FROM system.part_aggregation_cache
WHERE table_id = toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_part_agg_cache_ranges'));

-- Only the selected granules were read, not the whole part of 100000 rows.
SYSTEM FLUSH LOGS query_log;
SELECT read_rows BETWEEN 1 AND 10000 FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment = '06016_cold_selective';

-- A warm cache returns the same result.
SELECT g, sum(v) FROM t_part_agg_cache_ranges WHERE k < 1000 GROUP BY g ORDER BY g;

DROP TABLE t_part_agg_cache_ranges;

-- `max_partitions_to_read`.
DROP TABLE IF EXISTS t_part_agg_cache_partitions;
CREATE TABLE t_part_agg_cache_partitions (p UInt8, k UInt32, v UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k;
SYSTEM STOP MERGES t_part_agg_cache_partitions;
INSERT INTO t_part_agg_cache_partitions VALUES (1, 1, 10), (1, 2, 20);
INSERT INTO t_part_agg_cache_partitions VALUES (2, 1, 30), (2, 2, 40);

-- Cold cache: the limit is enforced before any warmup, so nothing is cached.
SELECT k, sum(v) FROM t_part_agg_cache_partitions GROUP BY k ORDER BY k SETTINGS max_partitions_to_read = 1; -- { serverError TOO_MANY_PARTITIONS }
SELECT count() FROM system.part_aggregation_cache
WHERE table_id = toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_part_agg_cache_partitions'));

-- Warm the cache without the limit.
SELECT k, sum(v) FROM t_part_agg_cache_partitions GROUP BY k ORDER BY k;
SELECT count() FROM system.part_aggregation_cache
WHERE table_id = toString((SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 't_part_agg_cache_partitions'));

-- Warm cache: the read step would be replaced entirely, but the limit is still enforced.
SELECT k, sum(v) FROM t_part_agg_cache_partitions GROUP BY k ORDER BY k SETTINGS max_partitions_to_read = 1; -- { serverError TOO_MANY_PARTITIONS }

-- The table-level setting is enforced too.
ALTER TABLE t_part_agg_cache_partitions MODIFY SETTING max_partitions_to_read = 1;
SELECT k, sum(v) FROM t_part_agg_cache_partitions GROUP BY k ORDER BY k; -- { serverError TOO_MANY_PARTITIONS }

DROP TABLE t_part_agg_cache_partitions;
