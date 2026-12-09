-- Tags: no-old-analyzer
-- no-old-analyzer: make_distributed_plan requires the analyzer.

-- How much of the table a query reads with and without a distributed plan, when a normal or an
-- aggregate projection serves it, also when only some parts have the projection.

DROP TABLE IF EXISTS t_dist_plan_projections;
CREATE TABLE t_dist_plan_projections
(
    k UInt64,
    v UInt64,
    g UInt64,
    PROJECTION p_normal (SELECT * ORDER BY v),
    PROJECTION p_aggregate (SELECT g, sum(k), count() GROUP BY g)
)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';

-- `v` is a permutation of 0..100002, so the filter on it matches one row.
INSERT INTO t_dist_plan_projections SELECT number, number * 7 % 100003, number % 10 FROM numbers(100000);

-- Distributed aggregation rejects a nonzero limit (randomized setting).
SET max_rows_to_group_by = 0;

-- The query condition cache, filled by a local run, would shrink the reads of the distributed run.
SET enable_parallel_replicas = 0, distributed_plan_execute_locally = 1, distributed_plan_fallback_to_local_execution = 0,
    optimize_use_projections = 1, force_optimize_projection = 0, use_query_condition_cache = 0;

SELECT count() FROM t_dist_plan_projections WHERE v = 42
SETTINGS make_distributed_plan = 0, log_comment = '06070_normal_local';

SELECT count() FROM t_dist_plan_projections WHERE v = 42
SETTINGS make_distributed_plan = 1, log_comment = '06070_normal_distributed';

SELECT g, sum(k) FROM t_dist_plan_projections GROUP BY g ORDER BY g
SETTINGS make_distributed_plan = 0, log_comment = '06070_aggregate_local';

SELECT g, sum(k) FROM t_dist_plan_projections GROUP BY g ORDER BY g
SETTINGS make_distributed_plan = 1, log_comment = '06070_aggregate_distributed';

-- Parts with and without the projections: the first part was inserted before the projections were added. The parts
-- without them are read from the table, the others from the projection.
DROP TABLE IF EXISTS t_dist_plan_projections_mixed;
CREATE TABLE t_dist_plan_projections_mixed (k UInt64, v UInt64, g UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
SYSTEM STOP MERGES t_dist_plan_projections_mixed;
INSERT INTO t_dist_plan_projections_mixed SELECT number, number * 7 % 100003, number % 10 FROM numbers(50000);
ALTER TABLE t_dist_plan_projections_mixed
    ADD PROJECTION p_normal (SELECT * ORDER BY v),
    ADD PROJECTION p_aggregate (SELECT g, sum(k), count() GROUP BY g);
INSERT INTO t_dist_plan_projections_mixed SELECT number, number * 7 % 100003, number % 10 FROM numbers(50000, 50000);

SELECT count() FROM t_dist_plan_projections_mixed WHERE v IN (42, 350000 % 100003)
SETTINGS make_distributed_plan = 0, log_comment = '06070_mixed_local';

SELECT count() FROM t_dist_plan_projections_mixed WHERE v IN (42, 350000 % 100003)
SETTINGS make_distributed_plan = 1, log_comment = '06070_mixed_distributed';

-- The read of the table and the read of the projection have the same buckets, and one gather above their union.
SELECT replaceRegexpAll(trimLeft(explain), ' \\(.*', '')
FROM
(
    EXPLAIN distributed = 1 SELECT count() FROM t_dist_plan_projections_mixed WHERE v IN (42, 350000 % 100003)
    SETTINGS make_distributed_plan = 1, distributed_plan_default_reader_bucket_count = 3
)
WHERE explain ILIKE '%Exchange%' OR explain ILIKE '%Union%' OR explain ILIKE '%ReadFromMergeTree%';

-- The query condition cache, filled by the local run, makes the read of the table too small to distribute. Its node
-- must not read the parts of the projection read again.
SELECT count() FROM t_dist_plan_projections_mixed WHERE v IN (42, 350000 % 100003)
SETTINGS make_distributed_plan = 0, use_query_condition_cache = 1;
SELECT count() FROM t_dist_plan_projections_mixed WHERE v IN (42, 350000 % 100003)
SETTINGS make_distributed_plan = 1, use_query_condition_cache = 1;

SELECT g, sum(k) FROM t_dist_plan_projections_mixed GROUP BY g ORDER BY g
SETTINGS make_distributed_plan = 0, log_comment = '06070_mixed_aggregate_local';

SELECT g, sum(k) FROM t_dist_plan_projections_mixed GROUP BY g ORDER BY g
SETTINGS make_distributed_plan = 1, log_comment = '06070_mixed_aggregate_distributed';

-- The parts without the aggregate projection are aggregated in the tasks that read them, and their states are merged
-- there with those of the projection, so no exchange is below the union.
SELECT replaceRegexpAll(trimLeft(explain), ' \\(.*', '')
FROM
(
    EXPLAIN distributed = 1 SELECT g, sum(k) FROM t_dist_plan_projections_mixed GROUP BY g ORDER BY g
    SETTINGS make_distributed_plan = 1, distributed_plan_default_reader_bucket_count = 3
)
WHERE explain ILIKE '%Exchange%' OR explain ILIKE '%Union%' OR explain ILIKE '%Aggregating%' OR explain ILIKE '%ReadFromMergeTree%';

-- The projection serves the sort order but selects no granule of its parts, while the parts without it are read from
-- the table. The empty read of the projection must be a step that a distributed plan can ship.
SELECT count() FROM
(
    EXPLAIN SELECT k, v FROM t_dist_plan_projections_mixed WHERE v = 10000000 ORDER BY v LIMIT 3
    SETTINGS make_distributed_plan = 1, optimize_read_in_order = 1, use_statistics_for_part_pruning = 0
)
WHERE explain ILIKE '%ReadNothing%';
SELECT k, v FROM t_dist_plan_projections_mixed WHERE v = 10000000 ORDER BY v LIMIT 3
SETTINGS make_distributed_plan = 1, optimize_read_in_order = 1, use_statistics_for_part_pruning = 0;

-- A read of a projection that selects no granule is still shipped as a read of the projection.
SELECT count() FROM mergeTreeProjection(currentDatabase(), t_dist_plan_projections, p_normal) WHERE v = 10000000
SETTINGS make_distributed_plan = 1;

SYSTEM FLUSH LOGS query_log;

-- A distributed plan logs its tasks under the same `log_comment`. The rows read from the table are the `read_rows` of the
-- entries that select marks; the others only receive rows from exchanges. `SelectedMarks` itself is not summed: a node
-- that reads a part of the table counts the marks of all its parts. Rounded to 10k rows, so that the granules the
-- reads skip do not matter.
SELECT
    log_comment,
    intDiv(sumIf(read_rows, ProfileEvents['SelectedMarks'] > 0), 10000) AS rows_read_10k,
    arrayMap(p -> splitByChar('.', p)[-1], arrayDistinct(flatten(groupArray(projections)))) AS used_projections
FROM system.query_log
WHERE current_database = currentDatabase()
  AND log_comment IN ('06070_normal_local', '06070_normal_distributed', '06070_aggregate_local', '06070_aggregate_distributed',
                      '06070_mixed_local', '06070_mixed_distributed', '06070_mixed_aggregate_local', '06070_mixed_aggregate_distributed')
  AND type = 'QueryFinish'
GROUP BY log_comment
ORDER BY log_comment;

DROP TABLE t_dist_plan_projections;
DROP TABLE t_dist_plan_projections_mixed;
