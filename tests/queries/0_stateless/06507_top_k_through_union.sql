-- Tags: no-object-storage
-- Tag no-object-storage: only local reads qualify for lazy materialization through a union.
SET enable_analyzer = 1, enable_parallel_replicas = 0, make_distributed_plan = 0;
SET query_plan_top_k_through_union = 1, query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 10, max_rows_to_sort = 0, max_bytes_to_sort = 0;

CREATE TABLE t (k UInt64, s String) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 1000, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t SELECT number * 4, toString(number) || repeat('x', 1000) FROM numbers(100000);

-- The second branch computes its key. Each branch needs up to five rows before the global offset.
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM
    (EXPLAIN SELECT * FROM (SELECT k, s FROM t UNION ALL SELECT k + 9, s FROM t) ORDER BY k LIMIT 2 OFFSET 3);
SELECT k, left(s, 2) FROM (SELECT k, s FROM t UNION ALL SELECT k + 9, s FROM t) ORDER BY k LIMIT 2 OFFSET 3;

-- With ties a branch can contribute more rows than the limit.
SELECT countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM
    (EXPLAIN SELECT * FROM (SELECT k, s FROM t UNION ALL SELECT k, s FROM t) ORDER BY k LIMIT 1 WITH TIES);

DROP TABLE t;
