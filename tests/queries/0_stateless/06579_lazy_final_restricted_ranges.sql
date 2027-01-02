-- Lazy FINAL gives its reads only a part of the marks: index analysis must not bring the other marks (with superseded rows) back

-- Ignore `Cannot connect to {}. It will not participate in distributed index analysis`
SET send_logs_level = 'error';
SET allow_experimental_parallel_reading_from_replicas = 0;
SET cluster_for_parallel_replicas = 'parallel_replicas', max_parallel_replicas = 3;
SET distributed_index_analysis_for_non_shared_merge_tree = 1;
SET explain_query_plan_default = 'legacy';
-- FINAL splits only parts of a level above 0 into intersecting and non-intersecting ranges
SET optimize_on_insert = 1;

DROP TABLE IF EXISTS t_lazy_final_ranges;
CREATE TABLE t_lazy_final_ranges (id UInt64, v UInt64) ENGINE = ReplacingMergeTree ORDER BY id
SETTINGS index_granularity = 1, distributed_index_analysis_min_parts_to_activate = 0, distributed_index_analysis_min_indexes_bytes_to_activate = 0;
SYSTEM STOP MERGES t_lazy_final_ranges;
INSERT INTO t_lazy_final_ranges SELECT number, 1 FROM numbers(30);
INSERT INTO t_lazy_final_ranges SELECT number + 10, 2 FROM numbers(10);

SELECT count(), uniqExact(id), sum(v) FROM t_lazy_final_ranges FINAL WHERE id < 25 OR id = 28
SETTINGS query_plan_optimize_lazy_final = 0;

-- The replicas of distributed index analysis analyze whole parts
SELECT count(), uniqExact(id), sum(v) FROM t_lazy_final_ranges FINAL WHERE id < 25 OR id = 28
SETTINGS query_plan_optimize_lazy_final = 1, distributed_index_analysis = 1;
SELECT count(), uniqExact(id), sum(v) FROM t_lazy_final_ranges FINAL WHERE id < 25 OR id = 28
SETTINGS query_plan_optimize_lazy_final = 1, distributed_index_analysis = 1, min_filtered_ratio_for_lazy_final = 0;

-- Ranges are merged over gaps smaller than the seek threshold
SELECT count(), uniqExact(id), sum(v) FROM t_lazy_final_ranges FINAL WHERE id < 25 OR id = 28
SETTINGS query_plan_optimize_lazy_final = 1, merge_tree_min_rows_for_seek = 1000;

-- Lazy FINAL and distributed index analysis were used
SELECT countIf(explain LIKE '%NonIntersectingSplit%') > 0, countIf(explain LIKE '%Distributed:%') > 0
FROM
(
    EXPLAIN indexes = 1
    SELECT count(), uniqExact(id), sum(v) FROM t_lazy_final_ranges FINAL WHERE id < 25 OR id = 28
    SETTINGS query_plan_optimize_lazy_final = 1, distributed_index_analysis = 1
);

DROP TABLE t_lazy_final_ranges;
