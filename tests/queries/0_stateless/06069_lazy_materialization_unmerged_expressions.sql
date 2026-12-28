-- Random settings limits: query_plan_optimize_lazy_materialization=(1, None); query_plan_max_limit_for_lazy_materialization=(10, None)

-- Lazy materialization over Expression steps left unmerged by query_plan_merge_expressions = 0 or
-- query_plan_enable_optimizations = 0: https://github.com/ClickHouse/ClickHouse/issues/138729

DROP TABLE IF EXISTS t_lazy_unmerged;
DROP TABLE IF EXISTS t_lazy_unmerged_memory;
DROP TABLE IF EXISTS t_lazy_unmerged_replacing;

CREATE TABLE t_lazy_unmerged (k Int32, v1 Int64, v2 Int32, acol Int64 ALIAS v1 - v2) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_lazy_unmerged SELECT number, number * 10, number FROM numbers(100);

SELECT k, v1, v2, acol FROM t_lazy_unmerged ORDER BY v2 LIMIT 4 SETTINGS query_plan_merge_expressions = 0;
SELECT k, v1, v2, acol FROM t_lazy_unmerged ORDER BY v2 LIMIT 4 SETTINGS query_plan_enable_optimizations = 0;
SELECT k, v1, v2, acol FROM t_lazy_unmerged WHERE k > 0 ORDER BY v2 LIMIT 4 SETTINGS query_plan_merge_expressions = 0, optimize_move_to_prewhere = 0;
SELECT * FROM (SELECT k, v1, v2, acol FROM t_lazy_unmerged) ORDER BY v2 LIMIT 4 SETTINGS query_plan_merge_expressions = 0;
SELECT * FROM (SELECT k, v1 - v2 AS d, v2 FROM t_lazy_unmerged) ORDER BY v2 LIMIT 4 SETTINGS query_plan_merge_expressions = 0;

-- Lazy materialization is still applied. With parallel replicas, only the local plan has the read.
SELECT count() > 0 FROM (
    EXPLAIN SELECT k, v1, v2, acol FROM t_lazy_unmerged ORDER BY v2 LIMIT 4
    SETTINGS query_plan_merge_expressions = 0, parallel_replicas_local_plan = 1)
WHERE explain ILIKE '%LazilyReadFromMergeTree%';

CREATE TABLE t_lazy_unmerged_memory (k Int32, v1 Int64, v2 Int32, acol Int64 ALIAS v1 - v2) ENGINE = Memory;
INSERT INTO t_lazy_unmerged_memory SELECT number, number * 10, number FROM numbers(100);

SELECT k, v1, v2, acol FROM t_lazy_unmerged_memory ORDER BY v2 LIMIT 4 SETTINGS query_plan_merge_expressions = 0;

CREATE TABLE t_lazy_unmerged_replacing (k Int32, v1 Int64, v2 Int32, acol Int64 ALIAS v1 - v2) ENGINE = ReplacingMergeTree ORDER BY k;
INSERT INTO t_lazy_unmerged_replacing SELECT number, number * 10, number FROM numbers(100);

-- FINAL with a filter and no sorting.
SELECT count(), countIf(acol = v1 - v2) FROM (SELECT k, v1, v2, acol FROM t_lazy_unmerged_replacing FINAL WHERE v1 > 0 LIMIT 4)
SETTINGS query_plan_merge_expressions = 0;

DROP TABLE t_lazy_unmerged;
DROP TABLE t_lazy_unmerged_memory;
DROP TABLE t_lazy_unmerged_replacing;
