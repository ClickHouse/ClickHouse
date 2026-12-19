-- Tags: no-fasttest, no-parallel, no-random-merge-tree-settings, need-query-parameters
-- Tag no-fasttest: Iceberg needs Avro, and the data file of the Iceberg table is Parquet.
-- Tag no-parallel: the test runs SYSTEM DROP QUERY CONDITION CACHE and counts the entries of the
-- instance-wide query condition cache, which a parallel sibling test can wipe at any moment
-- (see 05243_query_condition_cache_top_k_parquet, which carries the tag for the same reason).
-- Tag no-random-merge-tree-settings: the asserted cache entries name the marks of the table,
-- so the granularity of `t_06290` must be the one its SETTINGS clause pins.
-- Tag need-query-parameters: the path of the Iceberg table is built from {CLICKHOUSE_DATABASE:String}.

-- The query condition cache is an ephemeral index: it may skip granules and row groups, but it must
-- never change the result of a query (`use_query_condition_cache`, `use_query_condition_cache_for_top_k`
-- in `src/Core/Settings.cpp`). For an `ORDER BY ... LIMIT n` (TopK) read its entries depend on the
-- running TopK threshold, so they are keyed by the TopK plan parameters and by the set of parts, files
-- or objects read. A join runtime filter (`__applyFilter`, `enable_join_runtime_filters`) is injected
-- and pushed down after those keys are attached and is not part of them, so a TopK read below such a
-- filter must neither reuse nor write such entries.
--
-- Each leg below runs one query twice: once as it stands, where the runtime filter lands directly
-- above the TopK read, and once with `enable_join_runtime_filters = 0`, where no runtime filter is in
-- the plan, nothing suppresses the keys and the same read populates the cache. Nothing else differs.
-- The entries of the cache are counted after each run, so what each count shows is what the runs so
-- far wrote: a direct observation of the write side.
--
-- The non-determinism comes from the injected runtime filter alone; no `rand()` stands in for it. So
-- the main `updateQueryConditionCache` walk, which runs before the filter is injected, sees only the
-- deterministic `WHERE` and really does attach the `WHERE` cache key, and the entries of the control
-- run of leg 1 show the two keys separately.

SET serialize_query_plan = 0;
SET allow_insert_into_iceberg = 1;
SET use_query_condition_cache = 1;
SET use_query_condition_cache_for_top_k = 1;
SET use_top_k_dynamic_filtering = 1;
SET query_plan_max_limit_for_top_k_optimization = 1000;
SET enable_join_runtime_filters = 1;
SET enable_join_runtime_filters_index_analysis = 1;
SET join_runtime_filter_min_probe_rows = 0;
-- The TopK read must stay on the probe side of the join, so that the runtime filter is pushed down
-- onto it and not onto the build side.
SET query_plan_optimize_join_order_limit = 0;
SET optimize_move_to_prewhere = 0;
SET optimize_read_in_order = 0;
SET enable_parallel_replicas = 0;
SET input_format_parquet_filter_push_down = 1;
SET input_format_parquet_preserve_order = 0;
-- One granule per block: the `WHERE` filter then sees whole granules and records the ones it empties.
SET max_block_size = 64;
SET max_threads = 1;
-- With `use_skip_indexes_on_data_read`, the read pool drops the marks beyond the TopK threshold when it
-- cuts a task (`IndexReadRangesRefiner`), before PREWHERE reads them, so they are never recorded. On a
-- remote disk the part is two tasks of 16 marks, and the TopK entry of leg 1 would keep marks 16 to 31.
SET use_indexes_refiner_in_read_pools = 0;

DROP TABLE IF EXISTS t_06290;
DROP TABLE IF EXISTS u_06290;
DROP TABLE IF EXISTS w_06290;
DROP TABLE IF EXISTS ice_06290;

-- `add_minmax_index_for_numeric_columns = 0`: an implicit minmax index on `v` would skip the first two
-- granules before the `WHERE` filter reads them, and they would never be recorded.
CREATE TABLE t_06290 (k Int64, v Int64) ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 64, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_06290 SELECT number, number FROM numbers(2048);

-- The build sides of the joins. Their keys are a subset of `k`, so each join contributes a runtime
-- filter, which is also what makes the pass run at all (`optimizeTree.cpp` walks the plan for it only
-- when `join_runtime_filters_were_added && use_query_condition_cache`).
CREATE TABLE u_06290 (k Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO u_06290 SELECT toInt64(number * 7) FROM numbers(200);
CREATE TABLE w_06290 (k Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO w_06290 SELECT toInt64(9990 + number) FROM numbers(10);

-- An object storage table takes its format settings from the server and from its own SETTINGS clause,
-- not from the session, so the row group size is pinned here: the Parquet file gets ten row groups,
-- which is what gives the TopN read row groups to exclude and to cache.
CREATE TABLE ice_06290 (k Int64, v Int64) ENGINE = IcebergLocal({CLICKHOUSE_DATABASE:String} || '/ice_06290/', 'Parquet') SETTINGS output_format_parquet_row_group_size = 1000;
INSERT INTO ice_06290 SELECT toInt64(number), toInt64(number) FROM numbers(10000);

-- The cache starts empty and is never emptied again, and each leg runs the suppressed query before
-- its control, so every entry counted after a suppressed run would have to be one it wrote itself.
SYSTEM DROP QUERY CONDITION CACHE;

-- Leg 1, MergeTree (`ReadFromMergeTree`). The ten smallest `k` with `v >= 128` are 128 to 137, and
-- 133 is the only multiple of 7 among them, so both runs must count one row.
--
-- The two entries of the control run are two different keys: `0011...10` is the `WHERE` key (`v >= 128`
-- empties the first two granules, and a plain `SELECT count() FROM t_06290 WHERE v >= 128` records the
-- same marks), `1110...0` is the TopK PREWHERE key of the read (the threshold on `k` empties every
-- granule but the first three). The suppressed run writes neither: dropping the `WHERE` key alone
-- would leave the first entry, disabling the TopK PREWHERE cache alone would leave the second, so each
-- half of the suppression is necessary to the asserted 0.
SELECT 'mt_runtime_filter', count() FROM (SELECT k FROM t_06290 WHERE v >= 128 ORDER BY k ASC LIMIT 10) AS s JOIN u_06290 AS u ON s.k = u.k;
SELECT 'mt_runtime_filter entries', count() FROM system.query_condition_cache;

SELECT 'mt_control', count() FROM (SELECT k FROM t_06290 WHERE v >= 128 ORDER BY k ASC LIMIT 10) AS s JOIN u_06290 AS u ON s.k = u.k SETTINGS enable_join_runtime_filters = 0;
SELECT 'mt_control entries', count(), arraySort(groupArray(matching_marks)) FROM system.query_condition_cache;

-- Leg 2, object storage (`ReadFromObjectStorageStep`), which keeps its TopK key in the step itself.
-- The three largest `k` are 9999, 9998 and 9997, all three are in `w_06290`, so both runs must count
-- three rows. The suppressed run adds nothing to the two entries of leg 1; the control then records
-- the nine row groups that hold no row of the result, as a third entry.
SELECT 'ice_runtime_filter', count() FROM (SELECT k FROM ice_06290 ORDER BY k DESC LIMIT 3) AS s JOIN w_06290 AS w ON s.k = w.k;
SELECT 'ice_runtime_filter entries', count() FROM system.query_condition_cache;

SELECT 'ice_control', count() FROM (SELECT k FROM ice_06290 ORDER BY k DESC LIMIT 3) AS s JOIN w_06290 AS w ON s.k = w.k SETTINGS enable_join_runtime_filters = 0;
SELECT 'ice_control entries', count(), arraySort(groupArray(matching_marks)) FROM system.query_condition_cache;

DROP TABLE t_06290;
DROP TABLE u_06290;
DROP TABLE w_06290;
DROP TABLE ice_06290;
